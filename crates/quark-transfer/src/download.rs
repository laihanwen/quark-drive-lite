//! Native single-connection Quark download backend.
//!
//! The transfer manager owns task state, scheduling and persistence. This
//! module owns only the HTTP transfer: it resolves a fresh signed URL through
//! `quark-core`, resumes a task-owned partial file with Range, validates the
//! response, applies the per-task rate limit and publishes the completed file
//! without overwriting an existing user file.

use crate::manager::{err, io_err, Result, RunTelemetry, TransferManager};
use crate::protocol::safe_name;
use futures_util::future::join_all;
use md5::{Digest, Md5};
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
    sync::{Arc, Mutex as StdMutex},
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
const WRITE_BUFFER_BYTES: usize = 512 * 1024;
const MIN_RATE_BUFFER_BYTES: usize = 4 * 1024;
const CHECKSUM_BUFFER_BYTES: usize = 1024 * 1024;
const BUFFER_FLUSH_INTERVAL: Duration = Duration::from_millis(250);
const MIN_SEGMENTED_SIZE: u64 = 16 * 1024 * 1024;
const MIN_SEGMENT_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Clone, Debug)]
struct SegmentState {
    start: u64,
    end: u64,
    written: u64,
    done: bool,
}

#[derive(Clone, Debug)]
struct ResumeState {
    part_file: String,
    final_file: String,
    total: Option<u64>,
    etag: Option<String>,
    last_modified: Option<String>,
    md5: Option<String>,
    resume_from: u64,
    segments: Vec<SegmentState>,
    publishing: bool,
}

enum Step {
    Complete,
    Cancelled,
    Retry {
        error: quark_core::Error,
        reset_partial: bool,
        retry_after: Option<Duration>,
    },
}

struct RateLimiter {
    started: Instant,
    bytes: u64,
    bytes_per_second: u64,
}

struct VerificationContext<'a> {
    manager: &'a TransferManager,
    id: &'a str,
    tel: &'a std::sync::Arc<RunTelemetry>,
}

struct PrefixScan {
    bytes: u64,
    handle: Option<tokio::task::JoinHandle<Result<Md5>>>,
}

impl PrefixScan {
    fn start(
        manager: TransferManager,
        id: String,
        path: PathBuf,
        total: u64,
        bytes: u64,
        token: CancellationToken,
    ) -> Self {
        Self {
            bytes,
            handle: Some(tokio::task::spawn_blocking(move || {
                scan_prefix_md5_sync(manager, id, path, total, bytes, token)
            })),
        }
    }

    async fn finish(mut self, token: &CancellationToken) -> Result<Option<(Md5, u64)>> {
        let Some(handle) = self.handle.take() else {
            return Ok(None);
        };
        match handle.await {
            Ok(Ok(hasher)) => Ok(Some((hasher, self.bytes))),
            Ok(Err(error)) if token.is_cancelled() && error.code == "ABORTED" => Err(error),
            _ => Ok(None),
        }
    }
}

impl Drop for PrefixScan {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            handle.abort();
        }
    }
}

impl RateLimiter {
    fn new(bytes_per_second: u64) -> Self {
        Self {
            started: Instant::now(),
            bytes: 0,
            bytes_per_second,
        }
    }

    fn reserve_delay(&mut self, bytes: u64) -> Duration {
        if self.bytes_per_second == 0 {
            return Duration::ZERO;
        }
        self.bytes = self.bytes.saturating_add(bytes);
        let target_nanos = (u128::from(self.bytes) * 1_000_000_000u128)
            .checked_div(u128::from(self.bytes_per_second))
            .unwrap_or(u128::MAX)
            .min(u128::from(u64::MAX)) as u64;
        let target = Duration::from_nanos(target_nanos);
        let elapsed = self.started.elapsed();
        if target <= elapsed {
            return Duration::ZERO;
        }
        target - elapsed
    }

    async fn wait(&mut self, bytes: u64, token: &CancellationToken) -> std::result::Result<(), ()> {
        let delay = self.reserve_delay(bytes);
        if delay.is_zero() {
            return Ok(());
        }
        tokio::select! {
            biased;
            _ = token.cancelled() => Err(()),
            _ = tokio::time::sleep(delay) => Ok(()),
        }
    }
}

struct StreamContext<'a> {
    token: &'a CancellationToken,
    tel: &'a std::sync::Arc<RunTelemetry>,
    limiter: &'a mut RateLimiter,
    hasher: &'a mut Option<Md5>,
    hashed_bytes: &'a mut u64,
}

struct FlushTarget<'a> {
    manager: &'a TransferManager,
    task_id: &'a str,
    total: Option<u64>,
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
        md5: value
            .get("md5")
            .and_then(Value::as_str)
            .filter(|value| value.len() == 32 && value.bytes().all(|byte| byte.is_ascii_hexdigit()))
            .map(str::to_ascii_lowercase),
        resume_from: value.get("resumeFrom").and_then(Value::as_u64).unwrap_or(0),
        segments: value
            .get("segments")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(|item| {
                        let start = item.get("start")?.as_u64()?;
                        let end = item.get("end")?.as_u64()?;
                        let written = item.get("written")?.as_u64()?;
                        let done = item.get("done")?.as_bool()?;
                        (end >= start && written <= end.saturating_sub(start).saturating_add(1))
                            .then_some(SegmentState {
                                start,
                                end,
                                written,
                                done,
                            })
                    })
                    .collect()
            })
            .unwrap_or_default(),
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
        "resumeFrom": state.resume_from,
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
    if let Some(md5) = state.md5.as_deref() {
        inner["md5"] = json!(md5);
    }
    if !state.segments.is_empty() {
        inner["segments"] = Value::Array(
            state
                .segments
                .iter()
                .map(|segment| {
                    json!({
                        "start": segment.start,
                        "end": segment.end,
                        "written": segment.written,
                        "done": segment.done,
                    })
                })
                .collect(),
        );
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

fn required_disk_bytes(total: u64, completed: u64) -> u64 {
    let remaining = total.saturating_sub(completed);
    let margin = (remaining / 100).clamp(1024 * 1024, 64 * 1024 * 1024);
    remaining.saturating_add(margin)
}

fn check_disk_capacity(total: u64, completed: u64, available: u64) -> Result<()> {
    let required = required_disk_bytes(total, completed);
    if available >= required {
        return Ok(());
    }
    Err(err("LOCAL_IO", "本地磁盘空间不足，请清理空间后重试").with_io_kind("StorageFull"))
}

fn ensure_disk_capacity(save_dir: &Path, total: u64, completed: u64) -> Result<()> {
    if completed >= total {
        return Ok(());
    }
    match fs2::available_space(save_dir) {
        Ok(available) => check_disk_capacity(total, completed, available),
        Err(error) if error.kind() == std::io::ErrorKind::Unsupported => Ok(()),
        Err(error) => Err(io_err(error)),
    }
}

pub(crate) fn make_client(no_proxy: bool) -> Result<Client> {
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

#[derive(Clone, Copy)]
struct RequestRange {
    start: u64,
    end: Option<u64>,
}

fn request_builder(
    client: &Client,
    url: &Url,
    origin: &Url,
    headers: &[(HeaderName, HeaderValue)],
    range: Option<RequestRange>,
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
    if let Some(range) = range {
        let value = match range.end {
            Some(end) => format!("bytes={}-{end}", range.start),
            None => format!("bytes={}-", range.start),
        };
        request = request.header(header::RANGE, value);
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

fn retry_http(status: u16, message: &str, retry_after: Option<Duration>) -> Step {
    Step::Retry {
        error: http_error(status, message),
        reset_partial: false,
        retry_after,
    }
}

fn parse_retry_after(value: Option<&str>) -> Option<Duration> {
    let seconds = value?.trim().parse::<u64>().ok()?;
    Some(Duration::from_secs(seconds.min(30)))
}

fn retry_delay(attempt: usize, retry_after: Option<Duration>) -> Duration {
    let exponential = Duration::from_millis(80u64 << attempt.min(4));
    let base = retry_after
        .map(|delay| delay.min(Duration::from_secs(30)).max(exponential))
        .unwrap_or(exponential);
    let jitter_ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos()
        % 80_000_000;
    base.saturating_add(Duration::from_nanos(u64::from(jitter_ns)))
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

async fn flush_write_buffer(
    file: &mut tokio::fs::File,
    buffer: &mut Vec<u8>,
    limit: usize,
    target: &FlushTarget<'_>,
    context: &mut StreamContext<'_>,
    written: &mut u64,
) -> Result<bool> {
    if buffer.is_empty() {
        return Ok(true);
    }
    let length = buffer.len().min(limit.max(1));
    let write_started = Instant::now();
    file.write_all(&buffer[..length]).await.map_err(io_err)?;
    context.tel.add_download_write_time(write_started.elapsed());
    if let Some(hasher) = context.hasher.as_mut() {
        let hash_started = Instant::now();
        hasher.update(&buffer[..length]);
        *context.hashed_bytes = context.hashed_bytes.saturating_add(length as u64);
        context.tel.add_download_hash_time(hash_started.elapsed());
    }
    context.tel.add_wire_bytes(length as u64);
    *written = written.saturating_add(length as u64);
    buffer.drain(..length);
    target.manager.progress_with_telemetry(
        target.task_id,
        *written,
        target.total.unwrap_or(0),
        Some(context.tel),
    )?;
    Ok(context
        .limiter
        .wait(length as u64, context.token)
        .await
        .is_ok())
}

async fn send_with_redirects(
    client: &Client,
    handoff: &DownloadHandoff,
    headers: &[(HeaderName, HeaderValue)],
    range: Option<RequestRange>,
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
        let request = match request_builder(client, &current, &origin, headers, range, if_range) {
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
    let range = (offset > 0).then_some(RequestRange {
        start: offset,
        end: None,
    });
    let if_range = range.and_then(|_| if_range_value(state));
    let host = crate::host_scheduler::host_key(&handoff.url);
    let _permit = match manager
        .inner
        .download_scheduler
        .acquire(&host, context.token)
        .await
    {
        Ok(permit) => permit,
        Err(error) if error.code == "ABORTED" => return Ok(Step::Cancelled),
        Err(error) => return Err(error),
    };
    let request_started = Instant::now();
    let fetched =
        send_with_redirects(client, handoff, &headers, range, if_range, context.token).await;
    context
        .tel
        .add_download_request_time(request_started.elapsed());
    let response = match fetched {
        FetchResult::Response(response) => response,
        FetchResult::Retry(error) => {
            return Ok(Step::Retry {
                error,
                reset_partial: false,
                retry_after: None,
            })
        }
        FetchResult::Cancelled => return Ok(Step::Cancelled),
    };
    context.tel.record_download_protocol(response.version());

    let status = response.status();
    if status == StatusCode::UNAUTHORIZED
        || status == StatusCode::FORBIDDEN
        || status == StatusCode::NOT_FOUND
        || status == StatusCode::GONE
    {
        return Ok(retry_http(
            status.as_u16(),
            "下载地址已失效，请稍后重试",
            None,
        ));
    }
    if status == StatusCode::RANGE_NOT_SATISFIABLE {
        if offset > 0 {
            return Ok(Step::Retry {
                error: err("NETWORK", "无法从现有断点继续下载"),
                reset_partial: true,
                retry_after: None,
            });
        }
        return Err(http_error(status.as_u16(), "下载服务器拒绝了文件请求"));
    }
    if status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
        let retry_after = parse_retry_after(
            response
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok()),
        );
        return Ok(retry_http(
            status.as_u16(),
            "下载服务器暂时不可用，请稍后重试",
            retry_after,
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
            retry_after: None,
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
                retry_after: None,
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
                    retry_after: None,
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
                    retry_after: None,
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
    manager.set_download_phase(&task.id, "downloading")?;

    if write_from == 0 {
        *context.hasher = state.md5.as_ref().map(|_| Md5::new());
        *context.hashed_bytes = 0;
    } else if *context.hashed_bytes != write_from {
        *context.hasher = None;
    }
    let mut file = open_partial(&part).await?;
    file.set_len(write_from).await.map_err(io_err)?;
    use tokio::io::AsyncSeekExt;
    file.seek(std::io::SeekFrom::Start(write_from))
        .await
        .map_err(io_err)?;

    let mut written = write_from;
    let buffer_limit = if task.rate_limit_bps == 0 {
        WRITE_BUFFER_BYTES
    } else {
        usize::try_from(task.rate_limit_bps / 4)
            .unwrap_or(WRITE_BUFFER_BYTES)
            .clamp(MIN_RATE_BUFFER_BYTES, WRITE_BUFFER_BYTES)
    };
    let mut buffer = Vec::with_capacity(buffer_limit + 16 * 1024);
    let target = FlushTarget {
        manager,
        task_id: &task.id,
        total,
    };
    manager.progress_with_telemetry(&task.id, written, total.unwrap_or(0), Some(context.tel))?;

    loop {
        if context.token.is_cancelled() {
            flush_write_buffer(
                &mut file,
                &mut buffer,
                usize::MAX,
                &target,
                context,
                &mut written,
            )
            .await?;
            file.flush().await.map_err(io_err)?;
            return Ok(Step::Cancelled);
        }
        let next = {
            let next_chunk = response.chunk();
            tokio::pin!(next_chunk);
            loop {
                let wait = if buffer.is_empty() {
                    IDLE_READ_TIMEOUT
                } else {
                    BUFFER_FLUSH_INTERVAL
                };
                let read_started = Instant::now();
                tokio::select! {
                    biased;
                    _ = context.token.cancelled() => {
                        flush_write_buffer(
                            &mut file,
                            &mut buffer,
                            usize::MAX,
                            &target,
                            context,
                            &mut written,
                        ).await?;
                        file.flush().await.map_err(io_err)?;
                        return Ok(Step::Cancelled);
                    }
                    result = &mut next_chunk => {
                        context.tel.add_download_read_time(read_started.elapsed());
                        break result;
                    }
                    _ = tokio::time::sleep(wait) => {
                        context.tel.add_download_read_time(read_started.elapsed());
                        if !buffer.is_empty() {
                            if !flush_write_buffer(
                                &mut file,
                                &mut buffer,
                                usize::MAX,
                                &target,
                                context,
                                &mut written,
                            ).await? {
                                file.flush().await.map_err(io_err)?;
                                return Ok(Step::Cancelled);
                            }
                            continue;
                        }
                        return Ok(Step::Retry {
                            error: err("TIMEOUT", "下载数据接收超时"),
                            reset_partial: false,
                            retry_after: None,
                        });
                    }
                }
            }
        };
        let chunk = match next {
            Err(_) => {
                flush_write_buffer(
                    &mut file,
                    &mut buffer,
                    usize::MAX,
                    &target,
                    context,
                    &mut written,
                )
                .await?;
                file.flush().await.map_err(io_err)?;
                return Ok(Step::Retry {
                    error: err("NETWORK", "下载数据连接中断"),
                    reset_partial: false,
                    retry_after: None,
                });
            }
            Ok(None) => break,
            Ok(Some(chunk)) => chunk,
        };
        context.tel.observe_download_first_byte();
        if let Some(total) = total {
            if written
                .saturating_add(buffer.len() as u64)
                .saturating_add(chunk.len() as u64)
                > total
            {
                buffer.clear();
                file.set_len(0).await.map_err(io_err)?;
                *context.hasher = None;
                *context.hashed_bytes = 0;
                return Err(err("DOWNLOAD_RESPONSE", "下载服务器发送的数据超过文件大小"));
            }
        }
        buffer.extend_from_slice(&chunk);
        while buffer.len() >= buffer_limit {
            if !flush_write_buffer(
                &mut file,
                &mut buffer,
                buffer_limit,
                &target,
                context,
                &mut written,
            )
            .await?
            {
                file.flush().await.map_err(io_err)?;
                return Ok(Step::Cancelled);
            }
        }
    }
    flush_write_buffer(
        &mut file,
        &mut buffer,
        usize::MAX,
        &target,
        context,
        &mut written,
    )
    .await?;
    file.flush().await.map_err(io_err)?;

    if let Some(total) = total {
        if written != total {
            return Ok(Step::Retry {
                error: err(
                    "NETWORK",
                    format!("下载连接提前结束（已保存 {}/{} 字节）", written, total),
                ),
                reset_partial: false,
                retry_after: None,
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

#[derive(Clone)]
struct SegmentShared {
    part: PathBuf,
    total: u64,
    progress: Arc<StdMutex<Vec<SegmentState>>>,
    limiter: Arc<tokio::sync::Mutex<RateLimiter>>,
}

struct SegmentWorkerContext<'a> {
    manager: &'a TransferManager,
    client: &'a Client,
    task: &'a crate::manager::Task,
    tel: &'a std::sync::Arc<RunTelemetry>,
    if_range: Option<&'a str>,
    shared: Arc<SegmentShared>,
}

enum SegmentStep {
    Complete,
    Retry {
        error: quark_core::Error,
        retry_after: Option<Duration>,
    },
    Cancelled,
    Unsupported,
}

fn update_segment_progress(shared: &SegmentShared, index: usize, written: u64, done: bool) -> u64 {
    let mut progress = shared.progress.lock().unwrap();
    if let Some(segment) = progress.get_mut(index) {
        segment.written = written;
        segment.done = done;
    }
    progress
        .iter()
        .fold(0u64, |total, segment| total.saturating_add(segment.written))
}

async fn flush_segment_buffer(
    file: &mut tokio::fs::File,
    buffer: &mut Vec<u8>,
    limit: usize,
    context: &SegmentWorkerContext<'_>,
    index: usize,
    written: &mut u64,
    token: &CancellationToken,
) -> Result<bool> {
    if buffer.is_empty() {
        return Ok(true);
    }
    let length = buffer.len().min(limit.max(1));
    let started = Instant::now();
    file.write_all(&buffer[..length]).await.map_err(io_err)?;
    context.tel.add_download_write_time(started.elapsed());
    context.tel.add_wire_bytes(length as u64);
    *written = written.saturating_add(length as u64);
    buffer.drain(..length);
    let total_written = update_segment_progress(&context.shared, index, *written, false);
    context.manager.progress_with_telemetry(
        &context.task.id,
        total_written,
        context.shared.total,
        Some(context.tel),
    )?;
    let delay = {
        let mut limiter = context.shared.limiter.lock().await;
        limiter.reserve_delay(length as u64)
    };
    if delay.is_zero() {
        return Ok(true);
    }
    tokio::select! {
        biased;
        _ = token.cancelled() => Ok(false),
        _ = tokio::time::sleep(delay) => Ok(true),
    }
}

async fn download_segment_once(
    context: &SegmentWorkerContext<'_>,
    index: usize,
    handoff: &DownloadHandoff,
    token: &CancellationToken,
) -> Result<SegmentStep> {
    let segment = context.shared.progress.lock().unwrap()[index].clone();
    let requested_start = segment.start.saturating_add(segment.written);
    if requested_start > segment.end {
        update_segment_progress(&context.shared, index, segment.written, true);
        return Ok(SegmentStep::Complete);
    }
    let host = crate::host_scheduler::host_key(&handoff.url);
    let _permit = match context
        .manager
        .inner
        .download_scheduler
        .acquire(&host, token)
        .await
    {
        Ok(permit) => permit,
        Err(error) if error.code == "ABORTED" => return Ok(SegmentStep::Cancelled),
        Err(error) => return Err(error),
    };
    let headers = request_headers(&handoff.headers)?;
    let request_started = Instant::now();
    let fetched = send_with_redirects(
        context.client,
        handoff,
        &headers,
        Some(RequestRange {
            start: requested_start,
            end: Some(segment.end),
        }),
        context.if_range,
        token,
    )
    .await;
    context
        .tel
        .add_download_request_time(request_started.elapsed());
    let response = match fetched {
        FetchResult::Response(response) => response,
        FetchResult::Retry(error) => {
            return Ok(SegmentStep::Retry {
                error,
                retry_after: None,
            })
        }
        FetchResult::Cancelled => return Ok(SegmentStep::Cancelled),
    };
    context.tel.record_download_protocol(response.version());
    let status = response.status();
    if status == StatusCode::OK {
        return Ok(SegmentStep::Unsupported);
    }
    if status == StatusCode::UNAUTHORIZED
        || status == StatusCode::FORBIDDEN
        || status == StatusCode::NOT_FOUND
        || status == StatusCode::GONE
    {
        return Ok(SegmentStep::Retry {
            error: http_error(status.as_u16(), "分片下载地址已失效，请稍后重试"),
            retry_after: None,
        });
    }
    if status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
        let retry_after = parse_retry_after(
            response
                .headers()
                .get(header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok()),
        );
        return Ok(SegmentStep::Retry {
            error: http_error(status.as_u16(), "分片下载服务器暂时不可用，请稍后重试"),
            retry_after,
        });
    }
    if status != StatusCode::PARTIAL_CONTENT {
        return Err(http_error(
            status.as_u16(),
            &format!("分片下载返回异常状态（{}）", status.as_u16()),
        ));
    }
    let (response_start, response_end, response_total) = response
        .headers()
        .get(header::CONTENT_RANGE)
        .and_then(|value| value.to_str().ok())
        .and_then(parse_content_range)
        .ok_or_else(|| err("DOWNLOAD_RESPONSE", "分片下载缺少有效范围响应"))?;
    if response_start == requested_start && response_end > segment.end {
        return Ok(SegmentStep::Unsupported);
    }
    if response_start != requested_start || response_total != Some(context.shared.total) {
        return Ok(SegmentStep::Retry {
            error: err("DOWNLOAD_RESPONSE", "分片范围与本地进度不一致"),
            retry_after: None,
        });
    }
    if response
        .content_length()
        .is_some_and(|length| length != response_end - response_start + 1)
    {
        return Err(err("DOWNLOAD_RESPONSE", "分片响应长度无效"));
    }
    let mut response = response;
    let mut file = open_partial(&context.shared.part).await?;
    use tokio::io::AsyncSeekExt;
    file.seek(std::io::SeekFrom::Start(requested_start))
        .await
        .map_err(io_err)?;
    let mut written = segment.written;
    let buffer_limit = if context.task.rate_limit_bps == 0 {
        WRITE_BUFFER_BYTES
    } else {
        usize::try_from(context.task.rate_limit_bps / 4)
            .unwrap_or(WRITE_BUFFER_BYTES)
            .clamp(MIN_RATE_BUFFER_BYTES, WRITE_BUFFER_BYTES)
    };
    let segment_length = segment.end - segment.start + 1;
    let mut buffer = Vec::with_capacity(buffer_limit + 16 * 1024);

    loop {
        if token.is_cancelled() {
            flush_segment_buffer(
                &mut file,
                &mut buffer,
                usize::MAX,
                context,
                index,
                &mut written,
                token,
            )
            .await?;
            return Ok(SegmentStep::Cancelled);
        }
        let next = {
            let next_chunk = response.chunk();
            tokio::pin!(next_chunk);
            loop {
                let wait = if buffer.is_empty() {
                    IDLE_READ_TIMEOUT
                } else {
                    BUFFER_FLUSH_INTERVAL
                };
                let started = Instant::now();
                tokio::select! {
                    biased;
                    _ = token.cancelled() => {
                        flush_segment_buffer(
                            &mut file,
                            &mut buffer,
                            usize::MAX,
                            context,
                            index,
                            &mut written,
                            token,
                        ).await?;
                        return Ok(SegmentStep::Cancelled);
                    }
                    result = &mut next_chunk => {
                        context.tel.add_download_read_time(started.elapsed());
                        break result;
                    }
                    _ = tokio::time::sleep(wait) => {
                        context.tel.add_download_read_time(started.elapsed());
                        if !buffer.is_empty() {
                            if !flush_segment_buffer(
                                &mut file,
                                &mut buffer,
                                usize::MAX,
                                context,
                                index,
                                &mut written,
                                token,
                            ).await? {
                                return Ok(SegmentStep::Cancelled);
                            }
                            continue;
                        }
                        return Ok(SegmentStep::Retry {
                            error: err("TIMEOUT", "分片下载接收超时"),
                            retry_after: None,
                        });
                    }
                }
            }
        };
        let chunk = match next {
            Err(_) => {
                flush_segment_buffer(
                    &mut file,
                    &mut buffer,
                    usize::MAX,
                    context,
                    index,
                    &mut written,
                    token,
                )
                .await?;
                return Ok(SegmentStep::Retry {
                    error: err("NETWORK", "分片下载连接中断"),
                    retry_after: None,
                });
            }
            Ok(None) => break,
            Ok(Some(chunk)) => chunk,
        };
        context.tel.observe_download_first_byte();
        if written
            .saturating_add(buffer.len() as u64)
            .saturating_add(chunk.len() as u64)
            > segment_length
        {
            buffer.clear();
            return Err(err("DOWNLOAD_RESPONSE", "分片服务器发送了超出范围的数据"));
        }
        buffer.extend_from_slice(&chunk);
        while buffer.len() >= buffer_limit {
            if !flush_segment_buffer(
                &mut file,
                &mut buffer,
                buffer_limit,
                context,
                index,
                &mut written,
                token,
            )
            .await?
            {
                return Ok(SegmentStep::Cancelled);
            }
        }
    }
    flush_segment_buffer(
        &mut file,
        &mut buffer,
        usize::MAX,
        context,
        index,
        &mut written,
        token,
    )
    .await?;
    file.flush().await.map_err(io_err)?;
    if written == segment_length {
        let total_written = update_segment_progress(&context.shared, index, written, true);
        context.manager.progress_with_telemetry(
            &context.task.id,
            total_written,
            context.shared.total,
            Some(context.tel),
        )?;
        Ok(SegmentStep::Complete)
    } else {
        Ok(SegmentStep::Retry {
            error: err("NETWORK", "分片连接提前结束"),
            retry_after: None,
        })
    }
}

enum RangeProbe {
    Supported(u64),
    Unsupported,
    Retry { error: quark_core::Error },
    Cancelled,
}

async fn probe_segment_support(
    manager: &TransferManager,
    client: &Client,
    handoff: &DownloadHandoff,
    token: &CancellationToken,
    tel: &std::sync::Arc<RunTelemetry>,
) -> Result<RangeProbe> {
    let headers = request_headers(&handoff.headers)?;
    let host = crate::host_scheduler::host_key(&handoff.url);
    let _permit = match manager.inner.download_scheduler.acquire(&host, token).await {
        Ok(permit) => permit,
        Err(error) if error.code == "ABORTED" => return Ok(RangeProbe::Cancelled),
        Err(error) => return Err(error),
    };
    let started = Instant::now();
    let fetched = send_with_redirects(
        client,
        handoff,
        &headers,
        Some(RequestRange {
            start: 0,
            end: Some(0),
        }),
        None,
        token,
    )
    .await;
    tel.add_download_request_time(started.elapsed());
    let response = match fetched {
        FetchResult::Response(response) => response,
        FetchResult::Retry(error) => return Ok(RangeProbe::Retry { error }),
        FetchResult::Cancelled => return Ok(RangeProbe::Cancelled),
    };
    if response.status() == StatusCode::OK {
        return Ok(RangeProbe::Unsupported);
    }
    if response.status() == StatusCode::UNAUTHORIZED
        || response.status() == StatusCode::FORBIDDEN
        || response.status() == StatusCode::NOT_FOUND
        || response.status() == StatusCode::GONE
    {
        return Ok(RangeProbe::Retry {
            error: http_error(response.status().as_u16(), "分片探测链接已失效"),
        });
    }
    if response.status() == StatusCode::TOO_MANY_REQUESTS || response.status().is_server_error() {
        return Ok(RangeProbe::Retry {
            error: http_error(response.status().as_u16(), "分片探测暂时失败"),
        });
    }
    if response.status() != StatusCode::PARTIAL_CONTENT {
        return Err(http_error(
            response.status().as_u16(),
            "下载服务器不支持分片探测",
        ));
    }
    let (start, end, total) = response
        .headers()
        .get(header::CONTENT_RANGE)
        .and_then(|value| value.to_str().ok())
        .and_then(parse_content_range)
        .ok_or_else(|| err("DOWNLOAD_RESPONSE", "下载服务器返回了无效分片探测信息"))?;
    let Some(total) = total else {
        return Ok(RangeProbe::Unsupported);
    };
    if start != 0 || end != 0 || total < MIN_SEGMENTED_SIZE {
        return Ok(RangeProbe::Unsupported);
    }
    Ok(RangeProbe::Supported(total))
}

fn make_segments(total: u64, count: usize) -> Vec<SegmentState> {
    if count <= 1 || total < MIN_SEGMENTED_SIZE {
        return Vec::new();
    }
    let count = count
        .min(4)
        .min((total / MIN_SEGMENT_BYTES).max(1) as usize);
    if count <= 1 {
        return Vec::new();
    }
    let chunk = total.div_ceil(count as u64);
    let mut segments = Vec::with_capacity(count);
    let mut start = 0u64;
    while start < total && segments.len() < count {
        let end = (start + chunk - 1).min(total - 1);
        segments.push(SegmentState {
            start,
            end,
            written: 0,
            done: false,
        });
        start = end + 1;
    }
    segments
}

async fn request_handoff<F, Fut>(
    provider: &mut F,
    token: &CancellationToken,
    tel: &std::sync::Arc<RunTelemetry>,
) -> Result<Option<DownloadHandoff>>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<DownloadHandoff>>,
{
    let started = Instant::now();
    let result = tokio::select! {
        biased;
        _ = token.cancelled() => return Ok(None),
        result = provider() => result,
    };
    tel.add_link_ms(started.elapsed().as_millis() as u64);
    result.map(Some)
}

struct SegmentedRunContext<'a> {
    manager: &'a TransferManager,
    id: &'a str,
    token: &'a CancellationToken,
    tel: &'a std::sync::Arc<RunTelemetry>,
    task: &'a crate::manager::Task,
    save_dir: &'a Path,
    part: &'a Path,
    configured_segments: usize,
}

async fn try_run_segmented_download<F, Fut>(
    run: &SegmentedRunContext<'_>,
    state: &mut ResumeState,
    mut handoff_provider: F,
) -> Result<bool>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<DownloadHandoff>>,
{
    let SegmentedRunContext {
        manager,
        id,
        token,
        tel,
        task,
        save_dir,
        part,
        configured_segments,
    } = *run;
    let run_started = Instant::now();
    let wire_bytes_start = tel
        .transferred_bytes
        .load(std::sync::atomic::Ordering::Relaxed);
    let client = manager.download_client_snapshot();
    let completed_total = state.total.filter(|total| {
        !state.segments.is_empty()
            && state
                .segments
                .last()
                .is_some_and(|segment| segment.end + 1 == *total)
            && state
                .segments
                .iter()
                .all(|segment| segment.done && segment.written == segment.end - segment.start + 1)
    });
    if let Some(total) = completed_total {
        if let Some(md5) = state.md5.clone() {
            manager.set_download_phase(id, "verifying")?;
            if !verify_partial_md5(manager, id, tel, part.to_path_buf(), md5, token.clone()).await?
            {
                state.segments.iter_mut().for_each(|segment| {
                    segment.written = 0;
                    segment.done = false;
                });
                if let Ok(file) = open_partial(part).await {
                    let _ = file.set_len(total).await;
                }
                persist_state(manager, task, state)?;
            } else {
                manager.check_session()?;
                publish_completed(manager, task, state, save_dir, part, total, tel).await?;
                return Ok(true);
            }
        } else {
            manager.check_session()?;
            publish_completed(manager, task, state, save_dir, part, total, tel).await?;
            return Ok(true);
        }
    }
    manager.set_download_phase(id, "fetching")?;
    let Some(initial_handoff) = request_handoff(&mut handoff_provider, token, tel).await? else {
        return Err(err("ABORTED", "下载已暂停"));
    };
    let host = crate::host_scheduler::host_key(&initial_handoff.url);
    let cached_range = manager.inner.download_scheduler.range_support(&host);
    let total_hint = state.total.or(initial_handoff.size);
    let selected_segments = if state.segments.is_empty() {
        if cached_range == Some(false) {
            return Ok(false);
        }
        manager.inner.download_scheduler.recommended_segments(
            &host,
            configured_segments,
            total_hint,
        )
    } else {
        state.segments.len()
    };
    if selected_segments <= 1 {
        return Ok(false);
    }
    let probe = if state.segments.is_empty()
        && cached_range == Some(true)
        && total_hint.is_some_and(|total| total >= MIN_SEGMENTED_SIZE)
    {
        RangeProbe::Supported(total_hint.unwrap_or_default())
    } else {
        probe_segment_support(manager, &client, &initial_handoff, token, tel).await?
    };
    let total = match probe {
        RangeProbe::Supported(total) => {
            manager.inner.download_scheduler.record_range(&host, true);
            total
        }
        RangeProbe::Unsupported if state.segments.is_empty() => {
            manager.inner.download_scheduler.record_range(&host, false);
            return Ok(false);
        }
        RangeProbe::Unsupported => {
            return Err(err(
                "DOWNLOAD_RANGE_UNSUPPORTED",
                "下载服务器不再支持 Range 分片",
            ))
        }
        RangeProbe::Cancelled => return Err(err("ABORTED", "下载已暂停")),
        RangeProbe::Retry { .. } if state.segments.is_empty() => return Ok(false),
        RangeProbe::Retry { error } => return Err(error),
    };

    let mut source_changed = state.total.is_some_and(|saved| saved != total);
    if let Some(md5) = initial_handoff.md5.as_deref() {
        if state
            .md5
            .as_deref()
            .is_some_and(|saved| !saved.eq_ignore_ascii_case(md5))
        {
            source_changed = true;
        }
        state.md5 = Some(md5.to_ascii_lowercase());
    }
    if state.segments.is_empty() || source_changed {
        let segments = make_segments(total, selected_segments);
        if segments.is_empty() {
            return Ok(false);
        }
        state.segments = segments;
        state.total = Some(total);
        state.resume_from = 0;
        state.etag = None;
        state.last_modified = None;
    }
    if state
        .segments
        .last()
        .is_none_or(|segment| segment.end + 1 != total)
        || state.segments.iter().any(|segment| {
            segment.start > segment.end
                || segment.end >= total
                || segment.written > segment.end - segment.start + 1
        })
        || state
            .segments
            .windows(2)
            .any(|pair| pair[0].end + 1 != pair[1].start)
    {
        state.segments = make_segments(total, selected_segments);
        if state.segments.is_empty() {
            return Err(err("DOWNLOAD_RESPONSE", "无法建立有效的下载分片"));
        }
        state.total = Some(total);
    }
    if state.segments.is_empty() {
        return Ok(false);
    }
    if state.segments.iter().all(|segment| segment.written == 0) {
        ensure_disk_capacity(save_dir, total, 0)?;
    }
    manager.update(
        id,
        |task| {
            task.size = total;
            task.size_known = true;
        },
        false,
    )?;
    let mut file = open_partial(part).await?;
    file.set_len(total).await.map_err(io_err)?;
    file.flush().await.map_err(io_err)?;
    drop(file);
    manager.set_download_phase(id, "downloading")?;
    persist_state(manager, task, state)?;

    let if_range = if_range_value(state).map(str::to_owned);
    let mut initial_handoff = Some(initial_handoff);
    let mut attempts = 0usize;
    let mut retry_after = None;
    let mut last_error = None;
    let segment_limiter = Arc::new(tokio::sync::Mutex::new(RateLimiter::new(
        task.rate_limit_bps,
    )));

    'segmented_attempts: loop {
        let attempt_network_epoch = manager.network_epoch();
        loop {
            if token.is_cancelled() {
                return Err(err("ABORTED", "下载已暂停"));
            }
            let incomplete: Vec<usize> = state
                .segments
                .iter()
                .enumerate()
                .filter(|(_, segment)| !segment.done)
                .map(|(index, _)| index)
                .collect();
            if incomplete.is_empty() {
                break;
            }
            if attempts >= MAX_TRANSFER_ATTEMPTS {
                return Err(
                    last_error.unwrap_or_else(|| err("NETWORK", "分片下载多次重试后仍然失败"))
                );
            }
            if attempts > 0 {
                let delay = retry_delay(attempts, retry_after.take());
                if !manager
                    .wait_for_network_retry(attempt_network_epoch, delay, token)
                    .await
                {
                    return Err(err("ABORTED", "下载已暂停"));
                }
            }

            let mut handoffs = Vec::with_capacity(incomplete.len());
            let mut handoff_failure = None;
            for index in incomplete {
                let handoff = if let Some(handoff) = initial_handoff.take() {
                    handoff
                } else {
                    match request_handoff(&mut handoff_provider, token, tel).await {
                        Ok(Some(handoff)) => handoff,
                        Ok(None) => return Err(err("ABORTED", "下载已暂停")),
                        Err(error) => {
                            handoff_failure = Some(error);
                            break;
                        }
                    }
                };
                handoffs.push((index, handoff));
            }
            if let Some(error) = handoff_failure {
                if !handoff_retryable(&error) || attempts + 1 >= MAX_TRANSFER_ATTEMPTS {
                    return Err(error);
                }
                last_error = Some(error);
                attempts += 1;
                tel.inc_retry();
                manager.note_download_retry(id)?;
                continue;
            }

            let shared_progress = Arc::new(StdMutex::new(state.segments.clone()));
            let shared = Arc::new(SegmentShared {
                part: part.to_path_buf(),
                total,
                progress: shared_progress,
                limiter: segment_limiter.clone(),
            });
            let context = SegmentWorkerContext {
                manager,
                client: &client,
                task,
                tel,
                if_range: if_range.as_deref(),
                shared: shared.clone(),
            };
            let child = token.child_token();
            let futures = handoffs.into_iter().map(|(index, handoff)| {
                let context = &context;
                let child = &child;
                async move { download_segment_once(context, index, &handoff, child).await }
            });
            let all = join_all(futures);
            tokio::pin!(all);
            let results = loop {
                tokio::select! {
                    biased;
                    results = &mut all => break results,
                    _ = tokio::time::sleep(Duration::from_secs(2)) => {
                        state.segments = shared.progress.lock().unwrap().clone();
                        persist_state(manager, task, state)?;
                    }
                }
            };
            state.segments = shared.progress.lock().unwrap().clone();
            persist_state(manager, task, state)?;

            let mut fatal_error = None;
            let mut round_retry = None;
            let mut round_retry_after = None;
            let mut unsupported = false;
            let mut cancelled = false;
            for result in results {
                match result {
                    Ok(SegmentStep::Complete) => {}
                    Ok(SegmentStep::Retry { error, retry_after }) => {
                        if round_retry.is_none() {
                            round_retry = Some(error);
                            round_retry_after = retry_after;
                        }
                    }
                    Ok(SegmentStep::Cancelled) => cancelled = true,
                    Ok(SegmentStep::Unsupported) => unsupported = true,
                    Err(error) => {
                        if fatal_error.is_none() {
                            fatal_error = Some(error);
                        }
                    }
                }
            }
            if let Some(error) = fatal_error {
                return Err(error);
            }
            if cancelled || token.is_cancelled() {
                return Err(err("ABORTED", "下载已暂停"));
            }
            if unsupported {
                manager.inner.download_scheduler.record_range(&host, false);
                let no_progress = state
                    .segments
                    .iter()
                    .all(|segment| segment.written == 0 && !segment.done);
                if no_progress {
                    let _ = tokio::fs::remove_file(part).await;
                    state.segments.clear();
                    state.total = None;
                    persist_state(manager, task, state)?;
                    return Ok(false);
                }
                return Err(err(
                    "DOWNLOAD_RANGE_UNSUPPORTED",
                    "下载服务器不再支持 Range 分片，请保留进度后重试",
                ));
            }
            if let Some(error) = round_retry {
                attempts += 1;
                tel.inc_retry();
                if matches!(error.http_status, Some(401 | 403 | 404 | 410)) {
                    tel.inc_link_refresh();
                }
                last_error = Some(error);
                retry_after = round_retry_after;
                manager.note_download_retry(id)?;
                continue;
            }
        }

        if state.total != Some(total)
            || state
                .segments
                .iter()
                .any(|segment| !segment.done || segment.written != segment.end - segment.start + 1)
        {
            return Err(err("DOWNLOAD_RESPONSE", "分片下载进度未完整写入"));
        }
        if state.md5.is_some() {
            manager.set_download_phase(id, "verifying")?;
            if !verify_partial_md5(
                manager,
                id,
                tel,
                part.to_path_buf(),
                state.md5.clone().unwrap_or_default(),
                token.clone(),
            )
            .await?
            {
                state.segments.iter_mut().for_each(|segment| {
                    segment.written = 0;
                    segment.done = false;
                });
                let file = open_partial(part).await?;
                file.set_len(total).await.map_err(io_err)?;
                persist_state(manager, task, state)?;
                attempts += 1;
                tel.inc_retry();
                manager.note_download_retry(id)?;
                last_error = Some(err(
                    "CHECKSUM_MISMATCH",
                    "分片下载文件校验失败，正在重新下载",
                ));
                if attempts >= MAX_TRANSFER_ATTEMPTS {
                    return Err(last_error.unwrap());
                }
                continue 'segmented_attempts;
            }
        }
        break 'segmented_attempts;
    }
    manager.check_session()?;
    let elapsed_ms = run_started.elapsed().as_millis().max(1);
    let wire_bytes = tel
        .transferred_bytes
        .load(std::sync::atomic::Ordering::Relaxed)
        .saturating_sub(wire_bytes_start);
    let bps = ((wire_bytes as u128 * 1000) / elapsed_ms).min(u64::MAX as u128) as u64;
    manager
        .inner
        .download_scheduler
        .record_bandwidth(&host, selected_segments, bps);
    publish_completed(manager, task, state, save_dir, part, total, tel).await?;
    Ok(true)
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
    manager.set_download_phase(&task.id, "publishing")?;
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
    manager.set_download_phase(&task.id, "publishing")?;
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
    #[cfg(test)]
    let test_base = { manager.inner.download_handoff_base.lock().unwrap().clone() };
    #[cfg(test)]
    if let Some(base) = test_base {
        return run_download_with_handoff(manager, id, token, tel, || {
            manager
                .inner
                .core
                .download_handoff_for_test(generation, &fid, &base)
        })
        .await;
    }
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
                    md5: None,
                    resume_from: 0,
                    segments: Vec::new(),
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
                md5: None,
                resume_from: 0,
                segments: Vec::new(),
                publishing: false,
            }
        }
    };
    state.publishing = false;
    state.part_file = part_file_for(&task.id);
    persist_state(manager, &task, &state)?;

    let configured_segments = manager
        .inner
        .core
        .settings()
        .get("downloadSegments")
        .and_then(Value::as_u64)
        .unwrap_or(1)
        .clamp(0, 4) as usize;
    let existing_part_bytes = part_size(&part).await.unwrap_or(0);
    let wants_segmented =
        !state.segments.is_empty() || (configured_segments != 1 && existing_part_bytes == 0);
    if wants_segmented {
        let segment_count = if state.segments.is_empty() {
            configured_segments
        } else {
            state.segments.len()
        };
        let run = SegmentedRunContext {
            manager,
            id,
            token,
            tel,
            task: &task,
            save_dir: &save_dir,
            part: &part,
            configured_segments: segment_count,
        };
        if try_run_segmented_download(&run, &mut state, &mut handoff_provider).await? {
            return Ok(());
        }
    }

    let client = manager.download_client_snapshot();
    let mut limiter = RateLimiter::new(task.rate_limit_bps);
    let mut prefix_scan: Option<PrefixScan> = None;
    let verification_context = VerificationContext {
        manager,
        id: &task.id,
        tel,
    };
    let mut attempts = 0usize;
    let mut last_error = None;
    let mut retry_after = None;
    let mut hasher = None;
    let mut hashed_bytes = 0u64;
    if part_size(&part).await.unwrap_or(0) > 0 {
        tel.set_resumed(true);
    }

    loop {
        let attempt_network_epoch = manager.network_epoch();
        if token.is_cancelled() {
            return Err(err("ABORTED", "下载已暂停"));
        }
        let offset = part_size(&part).await.unwrap_or(0);
        if offset > 0 && state.resume_from != offset {
            state.resume_from = offset;
            persist_state(manager, &task, &state)?;
        }
        if let Some(total) = state.total {
            let reserve_started = Instant::now();
            ensure_disk_capacity(&save_dir, total, offset)?;
            tel.add_download_reserve_time(reserve_started.elapsed());
        }
        if state.total.is_some_and(|total| offset == total) {
            manager.check_session()?;
            let total = offset;
            if total == 0 {
                let _ = open_partial(&part).await?;
            }
            if state.md5.is_some() {
                manager.set_download_phase(&task.id, "verifying")?;
            }
            if !content_matches_expected(
                &verification_context,
                &part,
                total,
                &state,
                token,
                &mut hasher,
                hashed_bytes,
            )
            .await?
            {
                match tokio::fs::remove_file(&part).await {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(io_err(error)),
                }
                state.etag = None;
                state.last_modified = None;
                state.total = None;
                state.publishing = false;
                state.resume_from = 0;
                hasher = None;
                hashed_bytes = 0;
                attempts += 1;
                last_error = Some(err("CHECKSUM_MISMATCH", "下载文件校验失败，正在重新下载"));
                retry_after = None;
                tel.inc_retry();
                manager.note_download_retry(&task.id)?;
                persist_state(manager, &task, &state)?;
                continue;
            }
            publish_completed(manager, &task, &mut state, &save_dir, &part, total, tel).await?;
            return Ok(());
        }
        if attempts >= MAX_TRANSFER_ATTEMPTS {
            return Err(last_error
                .unwrap_or_else(|| err("NETWORK", "下载多次重试后仍然失败，请检查网络后重试")));
        }
        if attempts > 0 {
            let delay = retry_delay(attempts, retry_after.take());
            if !manager
                .wait_for_network_retry(attempt_network_epoch, delay, token)
                .await
            {
                return Err(err("ABORTED", "下载已暂停"));
            }
        }

        manager.check_session()?;
        manager.set_download_phase(&task.id, "fetching")?;
        let handoff_started = Instant::now();
        let handoff_result = tokio::select! {
            biased;
            _ = token.cancelled() => return Err(err("ABORTED", "下载已暂停")),
            result = handoff_provider() => result,
        };
        tel.add_link_ms(handoff_started.elapsed().as_millis() as u64);
        let handoff = match handoff_result {
            Ok(handoff) => handoff,
            Err(error) if attempts + 1 < MAX_TRANSFER_ATTEMPTS && handoff_retryable(&error) => {
                last_error = Some(error);
                retry_after = None;
                attempts += 1;
                tel.inc_retry();
                manager.note_download_retry(&task.id)?;
                continue;
            }
            Err(error) => return Err(error),
        };
        let mut source_changed = false;
        if let Some(size) = handoff.size.filter(|size| *size > 0) {
            match merge_total(state.total, Some(size)) {
                Ok(total) => state.total = total,
                Err(_) => {
                    state.total = Some(size);
                    source_changed = true;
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
        if let Some(md5) = handoff.md5.as_deref() {
            if state
                .md5
                .as_deref()
                .is_some_and(|saved| !saved.eq_ignore_ascii_case(md5))
            {
                source_changed = true;
            }
            state.md5 = Some(md5.to_ascii_lowercase());
        }
        if source_changed {
            let _ = prefix_scan.take();
            match tokio::fs::remove_file(&part).await {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(io_err(error)),
            }
            state.etag = None;
            state.last_modified = None;
            state.publishing = false;
            state.resume_from = 0;
            hasher = None;
            hashed_bytes = 0;
        }
        let expected_total = state.total.or_else(|| {
            task.size_known
                .then_some(task.size)
                .filter(|size| *size > 0)
        });
        if let Some(total) = expected_total {
            let completed = part_size(&part).await.unwrap_or(0);
            let reserve_started = Instant::now();
            ensure_disk_capacity(&save_dir, total, completed)?;
            tel.add_download_reserve_time(reserve_started.elapsed());
        }
        persist_state(manager, &task, &state)?;
        manager.set_download_phase(&task.id, "connecting")?;
        if prefix_scan.is_none() && hasher.is_none() && state.md5.is_some() {
            let prefix_bytes = part_size(&part).await.unwrap_or(0);
            if prefix_bytes > 0 {
                prefix_scan = Some(PrefixScan::start(
                    manager.clone(),
                    task.id.clone(),
                    part.clone(),
                    state.total.unwrap_or(prefix_bytes).max(prefix_bytes),
                    prefix_bytes,
                    token.clone(),
                ));
            }
        }

        let mut context = StreamContext {
            token,
            tel,
            limiter: &mut limiter,
            hasher: &mut hasher,
            hashed_bytes: &mut hashed_bytes,
        };
        let transfer_started = Instant::now();
        let wire_bytes_start = tel
            .transferred_bytes
            .load(std::sync::atomic::Ordering::Relaxed);
        match stream_once(manager, &client, &task, &mut state, &handoff, &mut context).await? {
            Step::Complete => {
                if let Some(scan) = prefix_scan.take() {
                    if let Some((prefix_hasher, prefix_bytes)) = scan.finish(token).await? {
                        hasher = Some(prefix_hasher);
                        hashed_bytes = prefix_bytes;
                    }
                }
                manager.check_session()?;
                let elapsed_ms = transfer_started.elapsed().as_millis().max(1);
                let wire_bytes = tel
                    .transferred_bytes
                    .load(std::sync::atomic::Ordering::Relaxed)
                    .saturating_sub(wire_bytes_start);
                let bps = ((wire_bytes as u128 * 1000) / elapsed_ms).min(u64::MAX as u128) as u64;
                manager.inner.download_scheduler.record_bandwidth(
                    &crate::host_scheduler::host_key(&handoff.url),
                    1,
                    bps,
                );
                let total = part_size(&part)
                    .await
                    .ok_or_else(|| err("LOCAL_IO", "下载临时文件在完成前消失"))?;
                if state.total.is_some_and(|expected| expected != total) {
                    return Err(err(
                        "DOWNLOAD_SIZE_MISMATCH",
                        "下载文件大小校验失败，请重新下载",
                    ));
                }
                if state.md5.is_some() {
                    manager.set_download_phase(&task.id, "verifying")?;
                }
                if !content_matches_expected(
                    &verification_context,
                    &part,
                    total,
                    &state,
                    token,
                    &mut hasher,
                    hashed_bytes,
                )
                .await?
                {
                    match tokio::fs::remove_file(&part).await {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(io_err(error)),
                    }
                    state.etag = None;
                    state.last_modified = None;
                    state.total = None;
                    state.publishing = false;
                    state.resume_from = 0;
                    hasher = None;
                    hashed_bytes = 0;
                    attempts += 1;
                    last_error = Some(err("CHECKSUM_MISMATCH", "下载文件校验失败，正在重新下载"));
                    retry_after = None;
                    tel.inc_retry();
                    manager.note_download_retry(&task.id)?;
                    persist_state(manager, &task, &state)?;
                    continue;
                }
                publish_completed(manager, &task, &mut state, &save_dir, &part, total, tel).await?;
                return Ok(());
            }
            Step::Cancelled => return Err(err("ABORTED", "下载已暂停")),
            Step::Retry {
                error,
                reset_partial,
                retry_after: next_retry_after,
            } => {
                last_error = Some(error);
                retry_after = next_retry_after;
                attempts += 1;
                if last_error
                    .as_ref()
                    .is_some_and(|error| matches!(error.http_status, Some(401 | 403 | 404 | 410)))
                {
                    tel.inc_link_refresh();
                }
                tel.inc_retry();
                manager.note_download_retry(&task.id)?;
                if reset_partial {
                    let _ = prefix_scan.take();
                    match tokio::fs::remove_file(&part).await {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(io_err(error)),
                    }
                    state.total = None;
                    state.etag = None;
                    state.last_modified = None;
                    state.resume_from = 0;
                    hasher = None;
                    hashed_bytes = 0;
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

fn scan_prefix_md5_sync(
    manager: TransferManager,
    id: String,
    path: PathBuf,
    total: u64,
    bytes: u64,
    token: CancellationToken,
) -> Result<Md5> {
    use std::io::Read;

    let started = Instant::now();
    let result = (|| {
        let mut file = std::fs::File::open(&path).map_err(io_err)?;
        let mut hasher = Md5::new();
        let mut buffer = vec![0u8; CHECKSUM_BUFFER_BYTES];
        let mut done = 0u64;
        let mut last_emit = Instant::now() - Duration::from_millis(100);
        while done < bytes {
            if token.is_cancelled() {
                return Err(err("ABORTED", "下载校验已取消"));
            }
            let want =
                usize::try_from((bytes - done).min(buffer.len() as u64)).unwrap_or(buffer.len());
            let read = file.read(&mut buffer[..want]).map_err(io_err)?;
            if read == 0 {
                return Err(err("LOCAL_IO", "下载临时文件在校验期间缩短"));
            }
            hasher.update(&buffer[..read]);
            done = done.saturating_add(read as u64);
            let now = Instant::now();
            if done == bytes || now.duration_since(last_emit) >= Duration::from_millis(100) {
                last_emit = now;
                let elapsed_ms = started.elapsed().as_millis().max(1);
                let speed = ((done as u128 * 1000) / elapsed_ms).min(u64::MAX as u128) as u64;
                let remaining = total.saturating_sub(done);
                let eta = if speed > 0 {
                    ((remaining as u128 * 1000) / u128::from(speed)).min(i64::MAX as u128) as i64
                } else {
                    -1
                };
                manager.set_verification_progress(&id, total, done, speed, eta);
            }
        }
        Ok(hasher)
    })();
    if result.is_err() {
        manager.clear_verification_progress(&id);
    }
    result
}

async fn verify_partial_md5(
    manager: &TransferManager,
    id: &str,
    tel: &std::sync::Arc<RunTelemetry>,
    path: PathBuf,
    expected: String,
    token: CancellationToken,
) -> Result<bool> {
    verify_partial_md5_from(manager, id, tel, path, expected, token, None).await
}

async fn verify_partial_md5_from(
    manager: &TransferManager,
    id: &str,
    tel: &std::sync::Arc<RunTelemetry>,
    path: PathBuf,
    expected: String,
    token: CancellationToken,
    starting: Option<(Md5, u64)>,
) -> Result<bool> {
    let total = tokio::fs::metadata(&path)
        .await
        .map(|metadata| metadata.len())
        .unwrap_or(0);
    let (mut hasher, mut done) = starting
        .map(|(hasher, offset)| (hasher, offset.min(total)))
        .unwrap_or_else(|| (Md5::new(), 0));
    manager.set_verification_progress(id, total, done, 0, -1);
    let progress_manager = manager.clone();
    let progress_id = id.to_owned();
    let started = Instant::now();
    let scan = tokio::task::spawn_blocking(move || {
        use std::io::{Read, Seek, SeekFrom};

        let mut file = std::fs::File::open(&path).map_err(io_err)?;
        file.seek(SeekFrom::Start(done)).map_err(io_err)?;
        let mut buffer = vec![0u8; CHECKSUM_BUFFER_BYTES];
        let mut last_emit = Instant::now() - Duration::from_millis(100);
        loop {
            if token.is_cancelled() {
                return Err(err("ABORTED", "下载校验已取消"));
            }
            let read = file.read(&mut buffer).map_err(io_err)?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
            done = done.saturating_add(read as u64);
            let now = Instant::now();
            if done == total || now.duration_since(last_emit) >= Duration::from_millis(100) {
                last_emit = now;
                let elapsed_ms = started.elapsed().as_millis().max(1);
                let speed = ((done as u128 * 1000) / elapsed_ms).min(u64::MAX as u128) as u64;
                let remaining = total.saturating_sub(done);
                let eta = if speed > 0 {
                    ((remaining as u128 * 1000) / u128::from(speed)).min(i64::MAX as u128) as i64
                } else {
                    -1
                };
                progress_manager.set_verification_progress(&progress_id, total, done, speed, eta);
            }
        }
        Ok(hex::encode(hasher.finalize()) == expected)
    })
    .await;
    manager.clear_verification_progress(id);
    let elapsed_ms = started.elapsed().as_millis().max(1) as u64;
    let matched = scan.map_err(|_| err("LOCAL_IO", "下载文件校验线程异常"))??;
    tel.record_download_resume_verification(elapsed_ms, total);
    Ok(matched)
}

async fn content_matches_expected(
    context: &VerificationContext<'_>,
    part: &Path,
    total: u64,
    state: &ResumeState,
    token: &CancellationToken,
    hasher: &mut Option<Md5>,
    hashed_bytes: u64,
) -> Result<bool> {
    let Some(expected) = state.md5.as_deref() else {
        return Ok(true);
    };
    if hasher.is_some() && hashed_bytes == total {
        let digest = hasher.take().expect("checked above").finalize();
        return Ok(hex::encode(digest) == expected);
    }
    let starting = hasher.take().map(|state| (state, hashed_bytes));
    verify_partial_md5_from(
        context.manager,
        context.id,
        context.tel,
        part.to_path_buf(),
        expected.to_owned(),
        token.clone(),
        starting,
    )
    .await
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
#[path = "download_tests.rs"]
mod tests;
