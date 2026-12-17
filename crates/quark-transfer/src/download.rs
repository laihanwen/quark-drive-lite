//! Native single-connection Quark download backend.
//!
//! The transfer manager owns task state, scheduling and persistence. This
//! module owns only the HTTP transfer: it resolves a fresh signed URL through
//! `quark-core`, resumes a task-owned partial file with Range, validates the
//! response, applies the per-task rate limit and publishes the completed file
//! without overwriting an existing user file.

use crate::manager::{err, io_err, Result, RunTelemetry, TransferManager};
use crate::protocol::safe_name;
use quark_core::DownloadHandoff;
use reqwest::{
    header::{self, HeaderName, HeaderValue},
    redirect::Policy,
    Client, Response, StatusCode, Url,
};
use serde_json::{json, Value};
use std::{
    future::Future,
    path::{Component, Path, PathBuf},
    time::{Duration, Instant},
};
use tokio::io::AsyncWriteExt;
use tokio_util::sync::CancellationToken;

const CHECKPOINT_KEY: &str = "nativeDownload";
const CHECKPOINT_VERSION: u64 = 1;
const MAX_TRANSFER_ATTEMPTS: usize = 6;
const MAX_REDIRECTS: usize = 5;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const IDLE_READ_TIMEOUT: Duration = Duration::from_secs(60);

#[derive(Clone, Debug)]
struct ResumeState {
    part_file: String,
    final_file: String,
    total: Option<u64>,
    etag: Option<String>,
    last_modified: Option<String>,
    publishing: bool,
}

enum Step {
    Complete,
    Cancelled,
    Retry {
        error: quark_core::Error,
        reset_partial: bool,
    },
}

struct RateLimiter {
    started: Instant,
    bytes: u64,
    bytes_per_second: u64,
}

impl RateLimiter {
    fn new(bytes_per_second: u64) -> Self {
        Self {
            started: Instant::now(),
            bytes: 0,
            bytes_per_second,
        }
    }

    async fn wait(&mut self, bytes: u64, token: &CancellationToken) -> std::result::Result<(), ()> {
        if self.bytes_per_second == 0 {
            return Ok(());
        }
        self.bytes = self.bytes.saturating_add(bytes);
        let target_nanos = (u128::from(self.bytes) * 1_000_000_000u128)
            .checked_div(u128::from(self.bytes_per_second))
            .unwrap_or(u128::MAX)
            .min(u128::from(u64::MAX)) as u64;
        let target = Duration::from_nanos(target_nanos);
        let elapsed = self.started.elapsed();
        if target <= elapsed {
            return Ok(());
        }
        tokio::select! {
            biased;
            _ = token.cancelled() => Err(()),
            _ = tokio::time::sleep(target - elapsed) => Ok(()),
        }
    }
}

struct StreamContext<'a> {
    token: &'a CancellationToken,
    tel: &'a std::sync::Arc<RunTelemetry>,
    limiter: &'a mut RateLimiter,
}

fn stable_hash(input: &str) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in input.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn part_file_for(task_id: &str) -> String {
    format!(".qdl-{:016x}.qdlpart", stable_hash(task_id))
}

fn safe_plain_file_name(name: &str) -> bool {
    let mut components = Path::new(name).components();
    matches!(components.next(), Some(Component::Normal(_)))
        && components.next().is_none()
        && !name.contains(['/', '\\', '\0'])
        && name != "."
        && name != ".."
}

fn valid_owned_path(save_dir: &Path, task_id: &str, name: &str) -> Option<PathBuf> {
    if !safe_plain_file_name(name) || name != part_file_for(task_id) {
        return None;
    }
    let path = save_dir.join(name);
    path.starts_with(save_dir).then_some(path)
}

/// Remove only the partial file owned by this task. In particular, a crafted
/// checkpoint can never turn task deletion into deletion of an arbitrary path.
pub(crate) async fn cleanup_download(task: &crate::manager::Task) -> Result<()> {
    let Some(save_dir) = task
        .local_dir
        .as_deref()
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
    else {
        return Ok(());
    };
    let name = part_file_for(&task.id);
    let Some(path) = valid_owned_path(&save_dir, &task.id, &name) else {
        return Ok(());
    };
    match tokio::fs::remove_file(&path).await {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_err(error)),
    }
}

fn state_from_task(task: &crate::manager::Task) -> Option<ResumeState> {
    let fid = task.fid.as_deref()?;
    let value = task.checkpoint.get(CHECKPOINT_KEY)?.as_object()?;
    if value.get("version")?.as_u64()? != CHECKPOINT_VERSION || value.get("fid")?.as_str()? != fid {
        return None;
    }
    let part_file = value.get("partFile")?.as_str()?.to_owned();
    if part_file != part_file_for(&task.id) {
        return None;
    }
    let final_file = value.get("finalFile")?.as_str()?.to_owned();
    if !safe_plain_file_name(&final_file) {
        return None;
    }
    Some(ResumeState {
        part_file,
        final_file,
        total: value.get("total").and_then(Value::as_u64),
        etag: value
            .get("etag")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_owned),
        last_modified: value
            .get("lastModified")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_owned),
        publishing: value
            .get("publishing")
            .and_then(Value::as_bool)
            .unwrap_or(false),
    })
}

fn checkpoint_value(task: &crate::manager::Task, state: &ResumeState) -> Value {
    let mut inner = json!({
        "version": CHECKPOINT_VERSION,
        "fid": task.fid.as_deref().unwrap_or(""),
        "partFile": state.part_file,
        "finalFile": state.final_file,
        "publishing": state.publishing,
    });
    if let Some(total) = state.total {
        inner["total"] = json!(total);
    }
    if let Some(etag) = state.etag.as_deref() {
        inner["etag"] = json!(etag);
    }
    if let Some(last_modified) = state.last_modified.as_deref() {
        inner["lastModified"] = json!(last_modified);
    }
    json!({ CHECKPOINT_KEY: inner })
}

fn persist_state(
    manager: &TransferManager,
    task: &crate::manager::Task,
    state: &ResumeState,
) -> Result<()> {
    manager.checkpoint(&task.id, checkpoint_value(task, state))
}

fn trim_utf8(value: &str, max_bytes: usize) -> &str {
    let mut end = value.len().min(max_bytes);
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

fn collision_name(desired: &str, index: u64) -> String {
    if index == 0 {
        return desired.to_owned();
    }
    let path = Path::new(desired);
    let extension = path
        .extension()
        .and_then(|value| value.to_str())
        .map(|value| format!(".{}", trim_utf8(value, 19)))
        .unwrap_or_default();
    let stem = if extension.is_empty() {
        desired
    } else {
        desired
            .rsplit_once('.')
            .map(|(stem, _)| stem)
            .unwrap_or(desired)
    };
    let suffix = format!(" ({index})");
    let available = 180usize.saturating_sub(extension.len() + suffix.len());
    let shortened = trim_utf8(stem, available).trim_end_matches(['.', ' ']);
    safe_name(&format!(
        "{}{}{}",
        if shortened.is_empty() {
            "file"
        } else {
            shortened
        },
        suffix,
        extension
    ))
}

fn choose_final_file(save_dir: &Path, task_name: &str) -> Result<String> {
    let desired = safe_name(task_name);
    for index in 0..10_000u64 {
        let candidate = collision_name(&desired, index);
        if !save_dir.join(&candidate).exists() {
            return Ok(candidate);
        }
    }
    Err(err("LOCAL_IO", "下载目录中同名文件过多，请整理后重试"))
}

fn parse_content_range(value: &str) -> Option<(u64, u64, Option<u64>)> {
    let value = value.strip_prefix("bytes ")?;
    let (range, total) = value.split_once('/')?;
    let total = if total == "*" {
        None
    } else {
        Some(total.parse().ok()?)
    };
    if range == "*" {
        return Some((0, 0, total));
    }
    let (start, end) = range.split_once('-')?;
    let start = start.parse().ok()?;
    let end = end.parse().ok()?;
    (end >= start).then_some((start, end, total))
}

fn merge_total(current: Option<u64>, observed: Option<u64>) -> Result<Option<u64>> {
    match (current, observed) {
        (Some(left), Some(right)) if left != right => Err(err(
            "DOWNLOAD_SIZE_MISMATCH",
            "远端文件大小已变化，请重新开始下载",
        )),
        (Some(left), _) => Ok(Some(left)),
        (None, right) => Ok(right),
    }
}

fn make_client(no_proxy: bool) -> Result<Client> {
    let mut builder = Client::builder()
        .redirect(Policy::none())
        .connect_timeout(Duration::from_secs(15))
        .tcp_nodelay(true)
        .tcp_keepalive(Duration::from_secs(30))
        .pool_idle_timeout(Duration::from_secs(90));
    if no_proxy {
        builder = builder.no_proxy();
    }
    builder
        .build()
        .map_err(|_| err("NETWORK", "下载网络客户端初始化失败"))
}

fn request_headers(pairs: &[(String, String)]) -> Result<Vec<(HeaderName, HeaderValue)>> {
    let mut headers = Vec::new();
    for (name, value) in pairs {
        if !name.eq_ignore_ascii_case("cookie")
            && !name.eq_ignore_ascii_case("referer")
            && !name.eq_ignore_ascii_case("user-agent")
        {
            continue;
        }
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| err("DOWNLOAD_HANDSHAKE", "下载请求头名称无效"))?;
        let mut value = HeaderValue::from_str(value)
            .map_err(|_| err("DOWNLOAD_HANDSHAKE", "下载请求头内容无效"))?;
        if name == header::COOKIE {
            value.set_sensitive(true);
        }
        headers.push((name, value));
    }
    headers.push((
        header::ACCEPT_ENCODING,
        HeaderValue::from_static("identity"),
    ));
    Ok(headers)
}

fn same_origin(left: &Url, right: &Url) -> bool {
    left.scheme() == right.scheme()
        && left.host_str() == right.host_str()
        && left.port_or_known_default() == right.port_or_known_default()
}

fn request_builder(
    client: &Client,
    url: &Url,
    origin: &Url,
    headers: &[(HeaderName, HeaderValue)],
    offset: u64,
    if_range: Option<&str>,
) -> Result<reqwest::RequestBuilder> {
    let mut request = client.get(url.clone());
    let keep_cookie = same_origin(origin, url);
    for (name, value) in headers {
        if *name == header::COOKIE && !keep_cookie {
            continue;
        }
        request = request.header(name, value.clone());
    }
    if offset > 0 {
        request = request.header(header::RANGE, format!("bytes={offset}-"));
        if let Some(value) = if_range {
            let value = HeaderValue::from_str(value)
                .map_err(|_| err("DOWNLOAD_HANDSHAKE", "下载校验标识无效"))?;
            request = request.header(header::IF_RANGE, value);
        }
    }
    Ok(request)
}

fn network_error(error: reqwest::Error) -> quark_core::Error {
    if error.is_timeout() {
        err("TIMEOUT", "连接下载服务器超时")
    } else {
        err("NETWORK", "下载连接中断")
    }
}

fn http_error(status: u16, message: &str) -> quark_core::Error {
    let mut error = err("DOWNLOAD_HTTP", message);
    error.http_status = Some(status);
    error
}

fn retry_http(status: u16, message: &str) -> Step {
    Step::Retry {
        error: http_error(status, message),
        reset_partial: false,
    }
}

fn handoff_retryable(error: &quark_core::Error) -> bool {
    matches!(error.code.as_str(), "NETWORK" | "TIMEOUT" | "SERVER")
        || error
            .http_status
            .is_some_and(|status| status == 429 || status >= 500)
}

fn response_validator(
    response: &Response,
    etag: &mut Option<String>,
    last_modified: &mut Option<String>,
) {
    if let Some(value) = response
        .headers()
        .get(header::ETAG)
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty() && !value.starts_with("W/"))
    {
        *etag = Some(value.to_owned());
    }
    if let Some(value) = response
        .headers()
        .get(header::LAST_MODIFIED)
        .and_then(|value| value.to_str().ok())
        .filter(|value| !value.is_empty())
    {
        *last_modified = Some(value.to_owned());
    }
}

fn if_range_value(state: &ResumeState) -> Option<&str> {
    state.etag.as_deref().or(state.last_modified.as_deref())
}

enum FetchResult {
    Response(Response),
    Retry(quark_core::Error),
    Cancelled,
}

async fn send_with_redirects(
    client: &Client,
    handoff: &DownloadHandoff,
    headers: &[(HeaderName, HeaderValue)],
    offset: u64,
    if_range: Option<&str>,
    token: &CancellationToken,
) -> FetchResult {
    let mut current = match Url::parse(&handoff.url) {
        Ok(url)
            if matches!(url.scheme(), "http" | "https")
                && url.username().is_empty()
                && url.password().is_none() =>
        {
            url
        }
        _ => return FetchResult::Retry(err("DOWNLOAD_HANDSHAKE", "下载地址格式无效")),
    };
    let origin = current.clone();
    for redirect in 0..=MAX_REDIRECTS {
        let request = match request_builder(client, &current, &origin, headers, offset, if_range) {
            Ok(request) => request,
            Err(error) => return FetchResult::Retry(error),
        };
        let result = tokio::select! {
            biased;
            _ = token.cancelled() => return FetchResult::Cancelled,
            result = tokio::time::timeout(REQUEST_TIMEOUT, request.send()) => result,
        };
        let response = match result {
            Ok(Ok(response)) => response,
            Ok(Err(error)) => return FetchResult::Retry(network_error(error)),
            Err(_) => {
                return FetchResult::Retry(err("TIMEOUT", "连接下载服务器超时"));
            }
        };
        if !response.status().is_redirection() {
            return FetchResult::Response(response);
        }
        if redirect == MAX_REDIRECTS {
            return FetchResult::Retry(err("DOWNLOAD_REDIRECT", "下载地址重定向次数过多"));
        }
        let Some(location) = response
            .headers()
            .get(header::LOCATION)
            .and_then(|value| value.to_str().ok())
        else {
            return FetchResult::Retry(err("DOWNLOAD_REDIRECT", "下载服务器返回了无目标重定向"));
        };
        let next = match current.join(location) {
            Ok(url)
                if matches!(url.scheme(), "http" | "https")
                    && url.username().is_empty()
                    && url.password().is_none() =>
            {
                url
            }
            _ => return FetchResult::Retry(err("DOWNLOAD_REDIRECT", "下载重定向地址无效")),
        };
        current = next;
    }
    unreachable!("redirect loop returns on its final iteration")
}

async fn stream_once(
    manager: &TransferManager,
    client: &Client,
    task: &crate::manager::Task,
    state: &mut ResumeState,
    handoff: &DownloadHandoff,
    context: &mut StreamContext<'_>,
) -> Result<Step> {
    let save_dir = PathBuf::from(task.local_dir.as_deref().unwrap_or_default());
    let part = save_dir.join(&state.part_file);
    let offset = match tokio::fs::metadata(&part).await {
        Ok(metadata) => metadata.len(),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
        Err(error) => return Err(io_err(error)),
    };
    if context.token.is_cancelled() {
        return Ok(Step::Cancelled);
    }

    let headers = request_headers(&handoff.headers)?;
    let if_range = if_range_value(state);
    let response =
        match send_with_redirects(client, handoff, &headers, offset, if_range, context.token).await
        {
            FetchResult::Response(response) => response,
            FetchResult::Retry(error) => {
                return Ok(Step::Retry {
                    error,
                    reset_partial: false,
                })
            }
            FetchResult::Cancelled => return Ok(Step::Cancelled),
        };

    let status = response.status();
    if status == StatusCode::UNAUTHORIZED
        || status == StatusCode::FORBIDDEN
        || status == StatusCode::NOT_FOUND
        || status == StatusCode::GONE
    {
        return Ok(retry_http(status.as_u16(), "下载地址已失效，请稍后重试"));
    }
    if status == StatusCode::RANGE_NOT_SATISFIABLE {
        if offset > 0 {
            return Ok(Step::Retry {
                error: err("NETWORK", "无法从现有断点继续下载"),
                reset_partial: true,
            });
        }
        return Err(http_error(status.as_u16(), "下载服务器拒绝了文件请求"));
    }
    if status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
        return Ok(retry_http(
            status.as_u16(),
            "下载服务器暂时不可用，请稍后重试",
        ));
    }
    if status != StatusCode::OK && status != StatusCode::PARTIAL_CONTENT {
        return Err(http_error(
            status.as_u16(),
            &format!("下载服务器返回异常状态（{}）", status.as_u16()),
        ));
    }

    let mut response = response;
    let old_etag = state.etag.clone();
    response_validator(&response, &mut state.etag, &mut state.last_modified);
    if status == StatusCode::PARTIAL_CONTENT
        && old_etag.is_some()
        && state.etag.is_some()
        && old_etag != state.etag
    {
        return Ok(Step::Retry {
            error: err("DOWNLOAD_SIZE_MISMATCH", "远端文件已变化，正在重新下载"),
            reset_partial: true,
        });
    }

    let content_length = response.content_length();
    let (write_from, total) = if status == StatusCode::PARTIAL_CONTENT {
        let header = response
            .headers()
            .get(header::CONTENT_RANGE)
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| err("DOWNLOAD_RESPONSE", "下载服务器缺少分段响应信息"))?;
        let (start, end, total) = parse_content_range(header)
            .ok_or_else(|| err("DOWNLOAD_RESPONSE", "下载服务器返回了无效分段信息"))?;
        let total = total.ok_or_else(|| err("DOWNLOAD_RESPONSE", "下载服务器未返回文件总大小"))?;
        if start != offset || end >= total {
            return Ok(Step::Retry {
                error: err("DOWNLOAD_RESPONSE", "下载分段与本地进度不一致，正在恢复"),
                reset_partial: true,
            });
        }
        if content_length.is_some_and(|length| length != end - start + 1) {
            return Err(err("DOWNLOAD_RESPONSE", "下载分段长度无效"));
        }
        let total = match merge_total(state.total, Some(total)) {
            Ok(total) => total,
            Err(error) => {
                return Ok(Step::Retry {
                    error,
                    reset_partial: true,
                })
            }
        };
        state.total = total;
        if let Some(expected) = content_length {
            if expected != end - start + 1 {
                return Err(err("DOWNLOAD_RESPONSE", "下载分段长度无效"));
            }
        }
        (start, total)
    } else {
        let observed = content_length.or(handoff.size).or_else(|| {
            task.size_known
                .then_some(task.size)
                .filter(|size| *size > 0)
        });
        let total = match merge_total(state.total, observed) {
            Ok(total) => total,
            Err(error) => {
                return Ok(Step::Retry {
                    error,
                    reset_partial: true,
                })
            }
        };
        state.total = total;
        (0, total)
    };

    if let Some(total) = total {
        manager.update(
            &task.id,
            |task| {
                task.size = total;
                task.size_known = true;
            },
            false,
        )?;
    }
    state.publishing = false;
    persist_state(manager, task, state)?;

    let mut file = open_partial(&part).await?;
    file.set_len(write_from).await.map_err(io_err)?;
    use tokio::io::AsyncSeekExt;
    file.seek(std::io::SeekFrom::Start(write_from))
        .await
        .map_err(io_err)?;

    let mut written = write_from;
    manager.progress_with_telemetry(&task.id, written, total.unwrap_or(0), Some(context.tel))?;

    loop {
        if context.token.is_cancelled() {
            file.flush().await.map_err(io_err)?;
            return Ok(Step::Cancelled);
        }
        let next = tokio::select! {
            biased;
            _ = context.token.cancelled() => {
                file.flush().await.map_err(io_err)?;
                return Ok(Step::Cancelled);
            }
            next = tokio::time::timeout(IDLE_READ_TIMEOUT, response.chunk()) => next,
        };
        let chunk = match next {
            Err(_) => {
                file.flush().await.map_err(io_err)?;
                return Ok(Step::Retry {
                    error: err("TIMEOUT", "下载数据接收超时"),
                    reset_partial: false,
                });
            }
            Ok(Err(_)) => {
                file.flush().await.map_err(io_err)?;
                return Ok(Step::Retry {
                    error: err("NETWORK", "下载数据连接中断"),
                    reset_partial: false,
                });
            }
            Ok(Ok(None)) => break,
            Ok(Ok(Some(chunk))) => chunk,
        };
        if let Some(total) = total {
            if written.saturating_add(chunk.len() as u64) > total {
                file.set_len(0).await.map_err(io_err)?;
                return Err(err("DOWNLOAD_RESPONSE", "下载服务器发送的数据超过文件大小"));
            }
        }
        file.write_all(&chunk).await.map_err(io_err)?;
        written = written.saturating_add(chunk.len() as u64);
        manager.progress_with_telemetry(
            &task.id,
            written,
            total.unwrap_or(0),
            Some(context.tel),
        )?;
        if context
            .limiter
            .wait(chunk.len() as u64, context.token)
            .await
            .is_err()
        {
            file.flush().await.map_err(io_err)?;
            return Ok(Step::Cancelled);
        }
    }
    file.flush().await.map_err(io_err)?;

    if let Some(total) = total {
        if written != total {
            return Ok(Step::Retry {
                error: err(
                    "NETWORK",
                    format!("下载连接提前结束（已保存 {}/{} 字节）", written, total),
                ),
                reset_partial: false,
            });
        }
    } else {
        state.total = Some(written);
        manager.update(
            &task.id,
            |task| {
                task.size = written;
                task.size_known = true;
            },
            false,
        )?;
        manager.progress_with_telemetry(&task.id, written, written, Some(context.tel))?;
    }
    Ok(Step::Complete)
}

enum PublishResult {
    Published,
    Collision,
}

fn publish_exact_noclobber(part: &Path, final_path: &Path) -> Result<PublishResult> {
    if final_path.exists() {
        return Ok(PublishResult::Collision);
    }
    #[cfg(windows)]
    {
        match std::fs::rename(part, final_path) {
            Ok(()) => Ok(PublishResult::Published),
            Err(error)
                if final_path.exists() || error.kind() == std::io::ErrorKind::AlreadyExists =>
            {
                Ok(PublishResult::Collision)
            }
            Err(error) => Err(io_err(error)),
        }
    }
    #[cfg(not(windows))]
    {
        match std::fs::hard_link(part, final_path) {
            Ok(()) => {
                if let Err(error) = std::fs::remove_file(part) {
                    if error.kind() != std::io::ErrorKind::NotFound {
                        return Err(io_err(error));
                    }
                }
                Ok(PublishResult::Published)
            }
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                Ok(PublishResult::Collision)
            }
            Err(error) => Err(io_err(error)),
        }
    }
}

async fn finish_download(
    manager: &TransferManager,
    task: &crate::manager::Task,
    state: &mut ResumeState,
    final_path: &Path,
    total: u64,
    tel: &std::sync::Arc<RunTelemetry>,
) -> Result<()> {
    manager.progress_with_telemetry(&task.id, total, total, Some(tel))?;
    manager.update(
        &task.id,
        |task| {
            task.local_path = Some(final_path.to_string_lossy().into_owned());
            task.size = total;
            task.size_known = true;
            task.transferred = total;
            task.eta = 0;
        },
        false,
    )?;
    state.publishing = true;
    // Keep the publishing marker until the worker marks the task done and
    // compacts its checkpoint. A crash after publication can then recover.
    let _ = persist_state(manager, task, state);
    Ok(())
}

async fn publish_completed(
    manager: &TransferManager,
    task: &crate::manager::Task,
    state: &mut ResumeState,
    save_dir: &Path,
    part: &Path,
    total: u64,
    tel: &std::sync::Arc<RunTelemetry>,
) -> Result<PathBuf> {
    let desired = safe_name(&state.final_file);
    for index in 0..10_000u64 {
        let candidate = collision_name(&desired, index);
        let final_path = save_dir.join(&candidate);
        if final_path.exists() {
            continue;
        }
        state.final_file = candidate;
        state.publishing = true;
        persist_state(manager, task, state)?;
        manager.check_session()?;
        match publish_exact_noclobber(part, &final_path)? {
            PublishResult::Published => {
                finish_download(manager, task, state, &final_path, total, tel).await?;
                return Ok(final_path);
            }
            PublishResult::Collision => {
                state.publishing = false;
                persist_state(manager, task, state)?;
            }
        }
    }
    Err(err("LOCAL_IO", "下载目录中同名文件过多，请整理后重试"))
}

pub(crate) async fn run_download(
    manager: &TransferManager,
    id: &str,
    token: &CancellationToken,
    tel: &std::sync::Arc<RunTelemetry>,
) -> Result<()> {
    let generation = manager.bound_generation()?;
    let task = manager.task(id)?;
    let fid = task.fid.clone().unwrap_or_default();
    run_download_with_handoff(manager, id, token, tel, || {
        manager.inner.core.download_handoff(generation, &fid)
    })
    .await
}

async fn run_download_with_handoff<F, Fut>(
    manager: &TransferManager,
    id: &str,
    token: &CancellationToken,
    tel: &std::sync::Arc<RunTelemetry>,
    mut handoff_provider: F,
) -> Result<()>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<DownloadHandoff>>,
{
    let task = manager.task(id)?;
    if task.kind != "download" {
        return Err(err("INVALID_ARG", "任务不是下载任务"));
    }
    if task.was_share || task.share_context.is_some() {
        return Err(err(
            "SHARE_DIRECT_UNSUPPORTED",
            "分享直下已移除，请先转存到网盘后再下载",
        ));
    }
    if task.fid.as_deref().is_none_or(str::is_empty) {
        return Err(err("INVALID_ARG", "缺少下载文件标识"));
    }
    let save_dir = task
        .local_dir
        .as_deref()
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .ok_or_else(|| err("INVALID_ARG", "请选择绝对下载目录"))?;
    tokio::fs::create_dir_all(&save_dir).await.map_err(io_err)?;
    manager.check_session()?;

    let part = save_dir.join(part_file_for(&task.id));
    let mut state = match state_from_task(&task) {
        Some(mut state) => {
            let final_path = save_dir.join(&state.final_file);
            if state.publishing && final_path.exists() {
                let final_size = tokio::fs::metadata(&final_path)
                    .await
                    .map_err(io_err)?
                    .len();
                let part_missing = !part.exists();
                if part_missing || part_size(&part).await == Some(final_size) {
                    if !part_missing {
                        let _ = tokio::fs::remove_file(&part).await;
                    }
                    if state.total == Some(final_size) || state.total.is_none() {
                        manager.check_session()?;
                        finish_download(manager, &task, &mut state, &final_path, final_size, tel)
                            .await?;
                        return Ok(());
                    }
                }
            }
            if final_path.exists() {
                let _ = tokio::fs::remove_file(&part).await;
                ResumeState {
                    part_file: part_file_for(&task.id),
                    final_file: choose_final_file(&save_dir, &task.name)?,
                    total: None,
                    etag: None,
                    last_modified: None,
                    publishing: false,
                }
            } else {
                state
            }
        }
        None => {
            let _ = tokio::fs::remove_file(&part).await;
            ResumeState {
                part_file: part_file_for(&task.id),
                final_file: choose_final_file(&save_dir, &task.name)?,
                total: None,
                etag: None,
                last_modified: None,
                publishing: false,
            }
        }
    };
    state.publishing = false;
    state.part_file = part_file_for(&task.id);
    persist_state(manager, &task, &state)?;

    let client = make_client(manager.inner.core.is_no_proxy())?;
    let mut limiter = RateLimiter::new(task.rate_limit_bps);
    let mut attempts = 0usize;
    let mut last_error = None;

    loop {
        if token.is_cancelled() {
            return Err(err("ABORTED", "下载已暂停"));
        }
        let offset = part_size(&part).await.unwrap_or(0);
        if state.total.is_some_and(|total| offset == total) {
            manager.check_session()?;
            let total = offset;
            if total == 0 {
                let _ = open_partial(&part).await?;
            }
            publish_completed(manager, &task, &mut state, &save_dir, &part, total, tel).await?;
            return Ok(());
        }
        if attempts >= MAX_TRANSFER_ATTEMPTS {
            return Err(last_error
                .unwrap_or_else(|| err("NETWORK", "下载多次重试后仍然失败，请检查网络后重试")));
        }
        if attempts > 0 {
            let delay = Duration::from_millis(80u64 << attempts.min(4));
            tokio::select! {
                biased;
                _ = token.cancelled() => return Err(err("ABORTED", "下载已暂停")),
                _ = tokio::time::sleep(delay) => {}
            }
        }

        manager.check_session()?;
        let handoff = match tokio::select! {
            biased;
            _ = token.cancelled() => return Err(err("ABORTED", "下载已暂停")),
            result = handoff_provider() => result,
        } {
            Ok(handoff) => handoff,
            Err(error) if attempts + 1 < MAX_TRANSFER_ATTEMPTS && handoff_retryable(&error) => {
                last_error = Some(error);
                attempts += 1;
                continue;
            }
            Err(error) => return Err(error),
        };
        if let Some(size) = handoff.size.filter(|size| *size > 0) {
            match merge_total(state.total, Some(size)) {
                Ok(total) => state.total = total,
                Err(_) => {
                    match tokio::fs::remove_file(&part).await {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(io_err(error)),
                    }
                    state.total = Some(size);
                    state.etag = None;
                    state.last_modified = None;
                    state.publishing = false;
                }
            }
            manager.update(
                &task.id,
                |task| {
                    task.size = size;
                    task.size_known = true;
                },
                false,
            )?;
        }
        persist_state(manager, &task, &state)?;

        let mut context = StreamContext {
            token,
            tel,
            limiter: &mut limiter,
        };
        match stream_once(manager, &client, &task, &mut state, &handoff, &mut context).await? {
            Step::Complete => {
                manager.check_session()?;
                let total = part_size(&part)
                    .await
                    .ok_or_else(|| err("LOCAL_IO", "下载临时文件在完成前消失"))?;
                if state.total.is_some_and(|expected| expected != total) {
                    return Err(err(
                        "DOWNLOAD_SIZE_MISMATCH",
                        "下载文件大小校验失败，请重新下载",
                    ));
                }
                publish_completed(manager, &task, &mut state, &save_dir, &part, total, tel).await?;
                return Ok(());
            }
            Step::Cancelled => return Err(err("ABORTED", "下载已暂停")),
            Step::Retry {
                error,
                reset_partial,
            } => {
                last_error = Some(error);
                attempts += 1;
                if reset_partial {
                    match tokio::fs::remove_file(&part).await {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(io_err(error)),
                    }
                    state.total = None;
                    state.etag = None;
                    state.last_modified = None;
                    persist_state(manager, &task, &state)?;
                }
            }
        }
    }
}

async fn part_size(path: &Path) -> Option<u64> {
    tokio::fs::metadata(path)
        .await
        .ok()
        .map(|metadata| metadata.len())
}

async fn open_partial(path: &Path) -> Result<tokio::fs::File> {
    if tokio::fs::symlink_metadata(path)
        .await
        .is_ok_and(|metadata| metadata.file_type().is_symlink())
    {
        return Err(err("LOCAL_IO", "下载临时文件不能是符号链接").with_io_kind("InvalidFilename"));
    }
    let mut options = tokio::fs::OpenOptions::new();
    options.write(true).create(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NOFOLLOW);
    #[cfg(windows)]
    options.custom_flags(0x0020_0000); // FILE_FLAG_OPEN_REPARSE_POINT
    options.open(path).await.map_err(io_err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt as AsyncTcpWriteExt},
        net::TcpListener,
    };

    #[derive(Clone)]
    struct Reply {
        status: u16,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
        declared_length: Option<u64>,
        pause_after: Option<(usize, Duration)>,
    }

    impl Reply {
        fn ok(body: impl Into<Vec<u8>>) -> Self {
            Self {
                status: 200,
                headers: Vec::new(),
                body: body.into(),
                declared_length: None,
                pause_after: None,
            }
        }

        fn status(status: u16) -> Self {
            Self {
                status,
                headers: Vec::new(),
                body: Vec::new(),
                declared_length: None,
                pause_after: None,
            }
        }

        fn header(mut self, name: &str, value: &str) -> Self {
            self.headers.push((name.to_owned(), value.to_owned()));
            self
        }

        fn with_status(mut self, status: u16) -> Self {
            self.status = status;
            self
        }

        fn paused(mut self, at: usize, duration: Duration) -> Self {
            self.pause_after = Some((at, duration));
            self
        }
    }

    struct MockServer {
        url: String,
        requests: Arc<Mutex<Vec<String>>>,
        task: tokio::task::JoinHandle<()>,
    }

    impl MockServer {
        async fn start<F>(connections: usize, handler: F) -> Self
        where
            F: Fn(usize, &str) -> Reply + Send + Sync + 'static,
        {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let requests = Arc::new(Mutex::new(Vec::new()));
            let seen = requests.clone();
            let handler = Arc::new(handler);
            let task = tokio::spawn(async move {
                for index in 0..connections {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut buffer = vec![0u8; 8192];
                    let mut request = Vec::new();
                    loop {
                        let read = stream.read(&mut buffer).await.unwrap();
                        if read == 0 {
                            break;
                        }
                        request.extend_from_slice(&buffer[..read]);
                        if request.windows(4).any(|window| window == b"\r\n\r\n") {
                            break;
                        }
                    }
                    let text = String::from_utf8_lossy(&request).into_owned();
                    seen.lock().unwrap().push(text.clone());
                    let reply = handler(index, &text);
                    let reason = match reply.status {
                        200 => "OK",
                        206 => "Partial Content",
                        403 => "Forbidden",
                        416 => "Range Not Satisfiable",
                        500 => "Internal Server Error",
                        _ => "Response",
                    };
                    let length = reply.declared_length.unwrap_or(reply.body.len() as u64);
                    let mut head = format!(
                        "HTTP/1.1 {} {}\r\nContent-Length: {}\r\nConnection: close\r\n",
                        reply.status, reason, length
                    );
                    for (name, value) in &reply.headers {
                        head.push_str(name);
                        head.push_str(": ");
                        head.push_str(value);
                        head.push_str("\r\n");
                    }
                    head.push_str("\r\n");
                    stream.write_all(head.as_bytes()).await.unwrap();
                    if let Some((at, duration)) = reply.pause_after {
                        let at = at.min(reply.body.len());
                        stream.write_all(&reply.body[..at]).await.unwrap();
                        stream.flush().await.unwrap();
                        tokio::time::sleep(duration).await;
                        if at < reply.body.len() {
                            let _ = stream.write_all(&reply.body[at..]).await;
                        }
                    } else {
                        stream.write_all(&reply.body).await.unwrap();
                    }
                    let _ = stream.shutdown().await;
                }
            });
            Self {
                url: format!("http://{address}/file"),
                requests,
                task,
            }
        }

        async fn finish(self) {
            self.task.await.unwrap();
        }
    }

    fn prepare_task(
        manager: &TransferManager,
        id: &str,
        save_dir: &Path,
        name: &str,
        checkpoint: Value,
    ) {
        manager
            .update(
                id,
                |task| {
                    task.fid = Some("fixture-fid".into());
                    task.name = name.into();
                    task.size = 0;
                    task.size_known = false;
                    task.transferred = 0;
                    task.status = "running".into();
                    task.local_dir = Some(save_dir.to_string_lossy().into_owned());
                    task.local_path = None;
                    task.checkpoint = checkpoint;
                },
                true,
            )
            .unwrap();
    }

    fn handoff(url: String) -> DownloadHandoff {
        DownloadHandoff {
            url,
            headers: Vec::new(),
            size: None,
        }
    }

    fn resume_checkpoint(id: &str, final_file: &str, total: Option<u64>) -> Value {
        let mut inner = json!({
            "version": 1,
            "fid": "fixture-fid",
            "partFile": part_file_for(id),
            "finalFile": final_file,
        });
        if let Some(total) = total {
            inner["total"] = json!(total);
        }
        json!({ CHECKPOINT_KEY: inner })
    }

    async fn download(
        manager: &TransferManager,
        id: &str,
        token: CancellationToken,
        url: String,
    ) -> Result<()> {
        let tel = RunTelemetry::new(1, 1, false);
        run_download_with_handoff(manager, id, &token, &tel, || {
            let url = url.clone();
            async move { Ok(handoff(url)) }
        })
        .await
    }

    #[tokio::test]
    async fn fresh_download_publishes_without_overwriting_an_existing_file() {
        let temp = tempfile::tempdir().unwrap();
        let save_dir = temp.path().join("downloads");
        std::fs::create_dir_all(&save_dir).unwrap();
        std::fs::write(save_dir.join("report.bin"), b"keep").unwrap();
        let server = MockServer::start(1, |_, _| Reply::ok(b"new report".to_vec())).await;
        let (manager, id) = crate::manager::fixture(temp.path());
        prepare_task(&manager, &id, &save_dir, "report.bin", json!({}));

        download(&manager, &id, CancellationToken::new(), server.url.clone())
            .await
            .unwrap();

        let task = manager.task(&id).unwrap();
        let final_path = PathBuf::from(task.local_path.unwrap());
        assert_eq!(final_path.file_name().unwrap(), "report (1).bin");
        assert_eq!(std::fs::read(&final_path).unwrap(), b"new report");
        assert_eq!(std::fs::read(save_dir.join("report.bin")).unwrap(), b"keep");
        assert!(!save_dir.join(part_file_for(&id)).exists());
        assert_eq!(task.transferred, 10);
        server.finish().await;
    }

    #[tokio::test]
    async fn range_resume_continues_from_the_existing_partial_file() {
        let temp = tempfile::tempdir().unwrap();
        let save_dir = temp.path().join("downloads");
        std::fs::create_dir_all(&save_dir).unwrap();
        let (manager, id) = crate::manager::fixture(temp.path());
        std::fs::write(save_dir.join(part_file_for(&id)), b"hello").unwrap();
        prepare_task(
            &manager,
            &id,
            &save_dir,
            "resume.bin",
            resume_checkpoint(&id, "resume.bin", Some(11)),
        );
        let server = MockServer::start(1, |_, _| {
            Reply::ok(b" world".to_vec())
                .with_status(206)
                .header("Content-Range", "bytes 5-10/11")
                .header("ETag", "\"fixture-v1\"")
        })
        .await;
        download(&manager, &id, CancellationToken::new(), server.url.clone())
            .await
            .unwrap();
        assert!(server.requests.lock().unwrap()[0]
            .to_ascii_lowercase()
            .contains("range: bytes=5-"));
        let task = manager.task(&id).unwrap();
        assert_eq!(
            std::fs::read(task.local_path.unwrap()).unwrap(),
            b"hello world"
        );
        assert_eq!(task.checkpoint[CHECKPOINT_KEY]["etag"], "\"fixture-v1\"");
        server.finish().await;
    }

    #[tokio::test]
    async fn a_full_response_replaces_a_stale_partial_instead_of_appending_it() {
        let temp = tempfile::tempdir().unwrap();
        let save_dir = temp.path().join("downloads");
        std::fs::create_dir_all(&save_dir).unwrap();
        let (manager, id) = crate::manager::fixture(temp.path());
        std::fs::write(save_dir.join(part_file_for(&id)), b"OLD").unwrap();
        let mut checkpoint = resume_checkpoint(&id, "fresh.bin", None);
        checkpoint[CHECKPOINT_KEY]["etag"] = json!("\"old\"");
        prepare_task(&manager, &id, &save_dir, "fresh.bin", checkpoint);
        let server = MockServer::start(1, |_, request| {
            assert!(request.to_ascii_lowercase().contains("if-range: \"old\""));
            Reply::ok(b"fresh bytes".to_vec()).header("ETag", "\"new\"")
        })
        .await;

        download(&manager, &id, CancellationToken::new(), server.url.clone())
            .await
            .unwrap();

        let task = manager.task(&id).unwrap();
        assert_eq!(
            std::fs::read(task.local_path.unwrap()).unwrap(),
            b"fresh bytes"
        );
        server.finish().await;
    }

    #[tokio::test]
    async fn expired_url_is_refreshed_and_retried() {
        let temp = tempfile::tempdir().unwrap();
        let save_dir = temp.path().join("downloads");
        std::fs::create_dir_all(&save_dir).unwrap();
        let server = MockServer::start(2, |index, _| {
            if index == 0 {
                Reply::status(403)
            } else {
                Reply::ok(b"refreshed".to_vec())
            }
        })
        .await;
        let (manager, id) = crate::manager::fixture(temp.path());
        prepare_task(&manager, &id, &save_dir, "refresh.bin", json!({}));
        let handoffs = Arc::new(AtomicUsize::new(0));
        let calls = handoffs.clone();
        let url = server.url.clone();
        let tel = RunTelemetry::new(1, 1, false);
        run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, move || {
            calls.fetch_add(1, Ordering::SeqCst);
            let url = url.clone();
            async move { Ok(handoff(url)) }
        })
        .await
        .unwrap();

        assert_eq!(handoffs.load(Ordering::SeqCst), 2);
        assert_eq!(
            std::fs::read(manager.task(&id).unwrap().local_path.unwrap()).unwrap(),
            b"refreshed"
        );
        server.finish().await;
    }

    #[tokio::test]
    async fn unsatisfied_range_resets_the_partial_and_downloads_again() {
        let temp = tempfile::tempdir().unwrap();
        let save_dir = temp.path().join("downloads");
        std::fs::create_dir_all(&save_dir).unwrap();
        let (manager, id) = crate::manager::fixture(temp.path());
        std::fs::write(save_dir.join(part_file_for(&id)), b"old").unwrap();
        prepare_task(
            &manager,
            &id,
            &save_dir,
            "range.bin",
            resume_checkpoint(&id, "range.bin", Some(5)),
        );
        let server = MockServer::start(2, |index, request| {
            if index == 0 {
                assert!(request.to_ascii_lowercase().contains("range: bytes=3-"));
                Reply::status(416)
            } else {
                assert!(!request.to_ascii_lowercase().contains("\r\nrange:"));
                Reply::ok(b"12345".to_vec())
            }
        })
        .await;

        download(&manager, &id, CancellationToken::new(), server.url.clone())
            .await
            .unwrap();

        assert_eq!(
            std::fs::read(manager.task(&id).unwrap().local_path.unwrap()).unwrap(),
            b"12345"
        );
        server.finish().await;
    }

    #[tokio::test]
    async fn cancellation_stops_streaming_and_preserves_the_resume_partial() {
        let temp = tempfile::tempdir().unwrap();
        let save_dir = temp.path().join("downloads");
        std::fs::create_dir_all(&save_dir).unwrap();
        let body = vec![b'x'; 64 * 1024];
        let server = MockServer::start(1, move |_, _| {
            Reply::ok(body.clone()).paused(4096, Duration::from_secs(2))
        })
        .await;
        let (manager, id) = crate::manager::fixture(temp.path());
        prepare_task(&manager, &id, &save_dir, "cancel.bin", json!({}));
        let token = CancellationToken::new();
        let running = download(&manager, &id, token.clone(), server.url.clone());
        tokio::pin!(running);
        let mut observed = false;
        for _ in 0..200 {
            tokio::select! {
                result = &mut running => {
                    panic!("download ended before cancellation: {result:?}");
                }
                _ = tokio::time::sleep(Duration::from_millis(10)) => {
                    if manager.task(&id).unwrap().transferred >= 4096 {
                        observed = true;
                        break;
                    }
                }
            }
        }
        assert!(observed, "the stream did not make visible progress");
        token.cancel();
        let error = running.await.unwrap_err();
        assert_eq!(error.code, "ABORTED");
        assert!(save_dir.join(part_file_for(&id)).exists());
        assert!(
            std::fs::metadata(save_dir.join(part_file_for(&id)))
                .unwrap()
                .len()
                >= 4096
        );
        server.task.abort();
    }

    #[tokio::test]
    async fn a_truncated_connection_resumes_at_the_saved_byte_offset() {
        let temp = tempfile::tempdir().unwrap();
        let save_dir = temp.path().join("downloads");
        std::fs::create_dir_all(&save_dir).unwrap();
        let server = MockServer::start(2, |index, request| {
            if index == 0 {
                let mut reply = Reply::ok(b"12345".to_vec());
                reply.declared_length = Some(10);
                reply
            } else {
                assert!(request.to_ascii_lowercase().contains("range: bytes=5-"));
                Reply::ok(b"67890".to_vec())
                    .with_status(206)
                    .header("Content-Range", "bytes 5-9/10")
            }
        })
        .await;
        let (manager, id) = crate::manager::fixture(temp.path());
        prepare_task(&manager, &id, &save_dir, "truncated.bin", json!({}));

        download(&manager, &id, CancellationToken::new(), server.url.clone())
            .await
            .unwrap();

        assert_eq!(
            std::fs::read(manager.task(&id).unwrap().local_path.unwrap()).unwrap(),
            b"1234567890"
        );
        server.finish().await;
    }

    #[tokio::test]
    async fn a_transient_handoff_failure_requests_a_new_url_and_retries() {
        let temp = tempfile::tempdir().unwrap();
        let save_dir = temp.path().join("downloads");
        std::fs::create_dir_all(&save_dir).unwrap();
        let server = MockServer::start(1, |_, _| Reply::ok(b"after retry".to_vec())).await;
        let (manager, id) = crate::manager::fixture(temp.path());
        prepare_task(&manager, &id, &save_dir, "handoff.bin", json!({}));
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let url = server.url.clone();
        let tel = RunTelemetry::new(1, 1, false);
        run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, move || {
            let call = seen.fetch_add(1, Ordering::SeqCst);
            let url = url.clone();
            async move {
                if call == 0 {
                    Err(err("NETWORK", "fixture handoff failure"))
                } else {
                    Ok(handoff(url))
                }
            }
        })
        .await
        .unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            std::fs::read(manager.task(&id).unwrap().local_path.unwrap()).unwrap(),
            b"after retry"
        );
        server.finish().await;
    }

    #[tokio::test]
    async fn cross_origin_redirect_does_not_forward_the_cookie_snapshot() {
        let target = MockServer::start(1, |_, request| {
            assert!(!request.to_ascii_lowercase().contains("\r\ncookie:"));
            Reply::ok(b"redirected".to_vec())
        })
        .await;
        let redirect_url = target.url.clone();
        let source = MockServer::start(1, move |_, request| {
            assert!(request.to_ascii_lowercase().contains("\r\ncookie:"));
            Reply::status(302).header("Location", &redirect_url)
        })
        .await;
        let temp = tempfile::tempdir().unwrap();
        let save_dir = temp.path().join("downloads");
        std::fs::create_dir_all(&save_dir).unwrap();
        let (manager, id) = crate::manager::fixture(temp.path());
        prepare_task(&manager, &id, &save_dir, "redirect.bin", json!({}));
        let url = source.url.clone();
        let tel = RunTelemetry::new(1, 1, false);
        run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, move || {
            let url = url.clone();
            async move {
                Ok(DownloadHandoff {
                    url,
                    headers: vec![("Cookie".into(), "fixture=secret".into())],
                    size: None,
                })
            }
        })
        .await
        .unwrap();

        source.finish().await;
        target.finish().await;
        assert_eq!(
            std::fs::read(manager.task(&id).unwrap().local_path.unwrap()).unwrap(),
            b"redirected"
        );
    }

    #[tokio::test]
    async fn cleanup_only_targets_the_part_file_owned_by_this_task() {
        let temp = tempfile::tempdir().unwrap();
        let save_dir = temp.path().join("downloads");
        std::fs::create_dir_all(&save_dir).unwrap();
        let user_file = save_dir.join("keep.bin");
        std::fs::write(&user_file, b"user").unwrap();
        let (manager, id) = crate::manager::fixture(temp.path());
        let foreign_part = save_dir.join(".qdl-0000000000000000.qdlpart");
        std::fs::write(&foreign_part, b"foreign").unwrap();
        prepare_task(
            &manager,
            &id,
            &save_dir,
            "keep.bin",
            json!({"nativeDownload":{"version":1,"partFile":"keep.bin"}}),
        );

        cleanup_download(&manager.task(&id).unwrap()).await.unwrap();

        assert_eq!(std::fs::read(&user_file).unwrap(), b"user");
        assert_eq!(std::fs::read(&foreign_part).unwrap(), b"foreign");
    }
}
