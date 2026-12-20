//! Native single-connection Quark download backend.
//!
//! The transfer manager owns task state, scheduling and persistence. This
//! module owns only the HTTP transfer: it resolves a fresh signed URL through
//! `quark-core`, resumes a task-owned partial file with Range, validates the
//! response, applies the per-task rate limit and publishes the completed file
//! without overwriting an existing user file.

use crate::manager::{err, io_err, Result, RunTelemetry, TransferManager};
use crate::protocol::safe_name;
use crate::rate_limiter::RateLimiter;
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
    Complete {
        retained_prefix: bool,
    },
    Cancelled,
    Retry {
        error: quark_core::Error,
        reset_partial: bool,
        retry_after: Option<Duration>,
    },
}

struct VerificationContext<'a> {
    manager: &'a TransferManager,
    id: &'a str,
    tel: &'a std::sync::Arc<RunTelemetry>,
}

struct PrefixScan {
    bytes: u64,
    token: CancellationToken,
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
        let child = token.child_token();
        let scan_token = child.clone();
        Self {
            bytes,
            token: child,
            handle: Some(tokio::task::spawn_blocking(move || {
                scan_prefix_md5_sync(manager, id, path, total, bytes, scan_token)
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
        self.token.cancel();
        if let Some(handle) = self.handle.take() {
            handle.abort();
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

pub(crate) fn part_file_for(task_id: &str) -> String {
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

fn owned_download_part(task: &crate::manager::Task) -> Option<PathBuf> {
    let save_dir = task
        .local_dir
        .as_deref()
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())?;
    let name = part_file_for(&task.id);
    valid_owned_path(&save_dir, &task.id, &name)
}

/// Positive proof that this task's no-clobber hard-link commit already
/// installed a final name. A publishing checkpoint alone is only intent and
/// never grants ownership of an unrelated file at that name.
pub(crate) fn committed_download_path(task: &crate::manager::Task) -> Option<(PathBuf, u64)> {
    let state = state_from_task(task)?;
    if !state.publishing {
        return None;
    }
    let save_dir = task
        .local_dir
        .as_deref()
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())?;
    let part = save_dir.join(part_file_for(&task.id));
    let final_path = save_dir.join(&state.final_file);
    let final_meta = std::fs::symlink_metadata(&final_path).ok()?;
    let part_meta = std::fs::symlink_metadata(&part).ok()?;
    if final_meta.file_type().is_symlink()
        || part_meta.file_type().is_symlink()
        || !final_meta.is_file()
        || !part_meta.is_file()
        || !same_file::is_same_file(&part, &final_path).ok()?
    {
        return None;
    }
    Some((final_path, final_meta.len()))
}

/// Synchronous cleanup used by the persistence worker after the completed task
/// is durable. It applies the same deterministic ownership rule as cancel.
pub(crate) fn cleanup_download_sync(task: &crate::manager::Task) -> Result<()> {
    let Some(path) = owned_download_part(task) else {
        return Ok(());
    };
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(io_err(error)),
    }
}

/// Remove only the partial file owned by this task. In particular, a crafted
/// checkpoint can never turn task deletion into deletion of an arbitrary path.
pub(crate) async fn cleanup_download(task: &crate::manager::Task) -> Result<()> {
    let Some(path) = owned_download_part(task) else {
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

fn clear_resume_state(state: &mut ResumeState) {
    state.total = None;
    state.etag = None;
    state.last_modified = None;
    state.md5 = None;
    state.resume_from = 0;
    state.segments.clear();
    state.publishing = false;
}

async fn discard_partial_and_reset(
    manager: &TransferManager,
    task: &crate::manager::Task,
    state: &mut ResumeState,
    part: &Path,
) -> Result<()> {
    match tokio::fs::remove_file(part).await {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(io_err(error)),
    }
    clear_resume_state(state);
    persist_state(manager, task, state)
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

#[derive(Clone, Copy)]
struct RequestRange {
    start: u64,
    end: Option<u64>,
}

fn request_builder(
    client: &Client,
    handoff: &DownloadHandoff,
    url: &Url,
    headers: &[(HeaderName, HeaderValue)],
    range: Option<RequestRange>,
    if_range: Option<&str>,
) -> Result<reqwest::RequestBuilder> {
    let mut request = client.get(url.clone());
    for (name, value) in headers {
        if *name == header::COOKIE {
            continue;
        }
        request = request.header(name, value.clone());
    }
    let cookie = handoff.cookie_header_for_url(url);
    if !cookie.is_empty() {
        let mut value = HeaderValue::from_str(&cookie)
            .map_err(|_| err("DOWNLOAD_HANDSHAKE", "下载 Cookie 无效"))?;
        value.set_sensitive(true);
        request = request.header(header::COOKIE, value);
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
    Response(Response, crate::host_scheduler::ConnectionLease),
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
    file.flush().await.map_err(io_err)?;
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
    manager: &TransferManager,
    client: &Client,
    handoff: &DownloadHandoff,
    headers: &[(HeaderName, HeaderValue)],
    range: Option<RequestRange>,
    if_range: Option<&str>,
    token: &CancellationToken,
) -> FetchResult {
    let mut current = match Url::parse(&handoff.url) {
        Ok(url) if quark_core::download_destination_allowed(&url) => url,
        _ => return FetchResult::Retry(err("DOWNLOAD_HANDSHAKE", "下载地址格式无效")),
    };
    for redirect in 0..=MAX_REDIRECTS {
        let host = crate::host_scheduler::host_key(current.as_str());
        let permit = match manager.inner.download_scheduler.acquire(&host, token).await {
            Ok(permit) => permit,
            Err(error) if error.code == "ABORTED" => return FetchResult::Cancelled,
            Err(error) => return FetchResult::Retry(error),
        };
        let request = match request_builder(client, handoff, &current, headers, range, if_range) {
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
            return FetchResult::Response(response, permit);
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
            Ok(url) if quark_core::download_destination_allowed(&url) => url,
            _ => return FetchResult::Retry(err("DOWNLOAD_REDIRECT", "下载重定向地址无效")),
        };
        // The redirect response is complete. Release the current hop before
        // waiting for the destination host's connection budget; the permit
        // returned with the final response belongs to the host actually
        // serving its body.
        drop(permit);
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
    let request_started = Instant::now();
    let fetched = send_with_redirects(
        manager,
        client,
        handoff,
        &headers,
        range,
        if_range,
        context.token,
    )
    .await;
    context
        .tel
        .add_download_request_time(request_started.elapsed());
    let (response, _permit) = match fetched {
        FetchResult::Response(response, permit) => (response, permit),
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
    let mut response_etag = None;
    let mut response_last_modified = None;
    response_validator(&response, &mut response_etag, &mut response_last_modified);
    let old_etag = state.etag.clone();
    if status == StatusCode::PARTIAL_CONTENT
        && old_etag.is_some()
        && response_etag.is_some()
        && old_etag != response_etag
    {
        return Ok(Step::Retry {
            error: err("DOWNLOAD_SIZE_MISMATCH", "远端文件已变化，正在重新下载"),
            reset_partial: true,
            retry_after: None,
        });
    }

    let content_length = response.content_length();
    let (write_from, total, response_end_exclusive) = if status == StatusCode::PARTIAL_CONTENT {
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
        if let Some(expected) = content_length {
            if expected != end - start + 1 {
                return Err(err("DOWNLOAD_RESPONSE", "下载分段长度无效"));
            }
        }
        (
            start,
            total,
            end.checked_add(1)
                .ok_or_else(|| err("DOWNLOAD_RESPONSE", "下载分段范围溢出"))?,
        )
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
        (0, total, total.unwrap_or(u64::MAX))
    };

    let mut file = open_partial(&part).await?;
    if status == StatusCode::OK && offset > 0 {
        file.set_len(0).await.map_err(io_err)?;
        file.flush().await.map_err(io_err)?;
    }

    // Only publish new representation validators after any stale prefix is
    // truncated. A crash during a 200 fallback must never pair old bytes with
    // the new response's ETag.
    if status == StatusCode::OK {
        state.etag = response_etag;
        state.last_modified = response_last_modified;
    } else {
        if response_etag.is_some() {
            state.etag = response_etag;
        }
        if response_last_modified.is_some() {
            state.last_modified = response_last_modified;
        }
    }
    state.total = total;
    state.resume_from = write_from;
    state.publishing = false;
    persist_state(manager, task, state)?;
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
    manager.set_download_phase(&task.id, "downloading")?;

    if write_from == 0 {
        *context.hasher = state.md5.as_ref().map(|_| Md5::new());
        *context.hashed_bytes = 0;
    } else if *context.hashed_bytes != write_from {
        *context.hasher = None;
    }
    if status == StatusCode::PARTIAL_CONTENT {
        file.set_len(write_from).await.map_err(io_err)?;
    }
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
        if written
            .saturating_add(buffer.len() as u64)
            .saturating_add(chunk.len() as u64)
            > response_end_exclusive
        {
            buffer.clear();
            file.set_len(0).await.map_err(io_err)?;
            *context.hasher = None;
            *context.hashed_bytes = 0;
            return Err(err("DOWNLOAD_RESPONSE", "下载服务器发送的数据超过声明范围"));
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
    Ok(Step::Complete {
        retained_prefix: status == StatusCode::PARTIAL_CONTENT,
    })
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
    expected_etag: Option<&'a str>,
    expected_last_modified: Option<&'a str>,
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
    SourceChanged,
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
    file.flush().await.map_err(io_err)?;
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
    let headers = request_headers(&handoff.headers)?;
    let request_started = Instant::now();
    let fetched = send_with_redirects(
        context.manager,
        context.client,
        handoff,
        &headers,
        Some(RequestRange {
            start: requested_start,
            end: Some(segment.end),
        }),
        context.expected_etag.or(context.expected_last_modified),
        token,
    )
    .await;
    context
        .tel
        .add_download_request_time(request_started.elapsed());
    let (response, _permit) = match fetched {
        FetchResult::Response(response, permit) => (response, permit),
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
        if context.expected_etag.is_some() || context.expected_last_modified.is_some() {
            return Ok(SegmentStep::SourceChanged);
        }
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
    let mut response_etag = None;
    let mut response_last_modified = None;
    response_validator(&response, &mut response_etag, &mut response_last_modified);
    if context
        .expected_etag
        .is_some_and(|expected| response_etag.as_deref() != Some(expected))
        || (context.expected_etag.is_none()
            && context.expected_last_modified.is_some()
            && response_last_modified.as_deref() != context.expected_last_modified)
    {
        return Ok(SegmentStep::SourceChanged);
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
    Supported {
        total: u64,
        etag: Option<String>,
        last_modified: Option<String>,
    },
    Unsupported,
    NotEligible,
    VersionChanged,
    Retry {
        error: quark_core::Error,
    },
    Cancelled,
}

async fn probe_segment_support(
    manager: &TransferManager,
    client: &Client,
    handoff: &DownloadHandoff,
    expected_etag: Option<&str>,
    expected_last_modified: Option<&str>,
    token: &CancellationToken,
    tel: &std::sync::Arc<RunTelemetry>,
) -> Result<RangeProbe> {
    let headers = request_headers(&handoff.headers)?;
    let started = Instant::now();
    let fetched = send_with_redirects(
        manager,
        client,
        handoff,
        &headers,
        Some(RequestRange {
            start: 0,
            end: Some(0),
        }),
        expected_etag.or(expected_last_modified),
        token,
    )
    .await;
    tel.add_download_request_time(started.elapsed());
    let (response, _permit) = match fetched {
        FetchResult::Response(response, permit) => (response, permit),
        FetchResult::Retry(error) => return Ok(RangeProbe::Retry { error }),
        FetchResult::Cancelled => return Ok(RangeProbe::Cancelled),
    };
    if response.status() == StatusCode::OK {
        if expected_etag.is_some() || expected_last_modified.is_some() {
            return Ok(RangeProbe::VersionChanged);
        }
        return Ok(RangeProbe::Unsupported);
    }
    if response.status() == StatusCode::RANGE_NOT_SATISFIABLE {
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
    if start != 0 || end != 0 {
        return Ok(RangeProbe::Unsupported);
    }
    if total < MIN_SEGMENTED_SIZE {
        return Ok(RangeProbe::NotEligible);
    }
    let mut etag = None;
    let mut last_modified = None;
    response_validator(&response, &mut etag, &mut last_modified);
    if expected_etag.is_some() && etag.as_deref() != expected_etag {
        return Ok(RangeProbe::VersionChanged);
    }
    if expected_etag.is_none()
        && expected_last_modified.is_some()
        && last_modified.as_deref() != expected_last_modified
    {
        return Ok(RangeProbe::VersionChanged);
    }
    Ok(RangeProbe::Supported {
        total,
        etag,
        last_modified,
    })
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

async fn request_handoff_with_retry<F, Fut>(
    manager: &TransferManager,
    id: &str,
    token: &CancellationToken,
    tel: &std::sync::Arc<RunTelemetry>,
    provider: &mut F,
    retry_state: &mut (usize, Option<quark_core::Error>, Option<Duration>),
    retry_epoch: &mut u64,
) -> Result<DownloadHandoff>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<DownloadHandoff>>,
{
    let (attempts, last_error, retry_after) =
        (&mut retry_state.0, &mut retry_state.1, &mut retry_state.2);
    loop {
        if token.is_cancelled() {
            return Err(err("ABORTED", "下载已暂停"));
        }
        if *attempts >= MAX_TRANSFER_ATTEMPTS {
            return Err(last_error
                .clone()
                .unwrap_or_else(|| err("NETWORK", "下载链接多次刷新后仍然失败")));
        }
        if *attempts > 0 {
            let delay = retry_delay(*attempts, retry_after.take());
            if !manager
                .wait_for_network_retry(*retry_epoch, delay, token)
                .await
            {
                return Err(err("ABORTED", "下载已暂停"));
            }
        }
        *retry_epoch = manager.network_epoch();
        match request_handoff(provider, token, tel).await {
            Ok(Some(handoff)) => return Ok(handoff),
            Ok(None) => return Err(err("ABORTED", "下载已暂停")),
            Err(error) if handoff_retryable(&error) && *attempts + 1 < MAX_TRANSFER_ATTEMPTS => {
                *last_error = Some(error);
                *retry_after = None;
                *attempts += 1;
                tel.inc_retry();
                manager.note_download_retry(id)?;
            }
            Err(error) => return Err(error),
        }
    }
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
    let has_segment_progress = state
        .segments
        .iter()
        .any(|segment| segment.done || segment.written > 0);
    if has_segment_progress && part_size(part).await != state.total {
        discard_partial_and_reset(manager, task, state, part).await?;
    }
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
    if completed_total.is_some() {
        if let Some(md5) = state.md5.clone() {
            manager.set_download_phase(id, "verifying")?;
            if !verify_partial_md5(manager, id, tel, part.to_path_buf(), md5, token.clone()).await?
            {
                discard_partial_and_reset(manager, task, state, part).await?;
                return Ok(false);
            } else {
                manager.check_session()?;
                publish_completed(manager, task, token, state, save_dir, part, tel).await?;
                return Ok(true);
            }
        } else {
            manager.check_session()?;
            publish_completed(manager, task, token, state, save_dir, part, tel).await?;
            return Ok(true);
        }
    }
    manager.set_download_phase(id, "fetching")?;
    if state.segments.is_empty() && configured_segments == 1 {
        return Ok(false);
    }
    let mut retry_state = (0usize, None, None);
    let mut retry_epoch = manager.network_epoch();
    let mut initial_handoff = request_handoff_with_retry(
        manager,
        id,
        token,
        tel,
        &mut handoff_provider,
        &mut retry_state,
        &mut retry_epoch,
    )
    .await?;
    let mut host = crate::host_scheduler::host_key(&initial_handoff.url);
    if state.segments.is_empty()
        && manager.inner.download_scheduler.range_support(&host) == Some(false)
    {
        return Ok(false);
    }
    let probe = loop {
        let probe_epoch = manager.network_epoch();
        let probe_client = manager.download_client_snapshot();
        match probe_segment_support(
            manager,
            &probe_client,
            &initial_handoff,
            state.etag.as_deref(),
            state.last_modified.as_deref(),
            token,
            tel,
        )
        .await?
        {
            RangeProbe::Retry { error } => {
                if retry_state.0 + 1 >= MAX_TRANSFER_ATTEMPTS {
                    return Err(error);
                }
                if matches!(error.http_status, Some(401 | 403 | 404 | 410)) {
                    tel.inc_link_refresh();
                }
                retry_state.1 = Some(error);
                retry_state.2 = None;
                retry_state.0 += 1;
                tel.inc_retry();
                manager.note_download_retry(id)?;
                manager.set_download_phase(id, "fetching")?;
                retry_epoch = probe_epoch;
                initial_handoff = request_handoff_with_retry(
                    manager,
                    id,
                    token,
                    tel,
                    &mut handoff_provider,
                    &mut retry_state,
                    &mut retry_epoch,
                )
                .await?;
                host = crate::host_scheduler::host_key(&initial_handoff.url);
            }
            result => break result,
        }
    };
    let (mut attempts, mut last_error, mut retry_after) = retry_state;
    let (total, probed_etag, probed_last_modified) = match probe {
        RangeProbe::Supported {
            total,
            etag,
            last_modified,
        } => {
            manager.inner.download_scheduler.record_range(&host, true);
            (total, etag, last_modified)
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
        RangeProbe::NotEligible => {
            if state.segments.is_empty() {
                return Ok(false);
            }
            // A resumed representation can shrink below the segmentation
            // threshold. Its preallocated partial still reflects the old
            // layout, so it cannot be reused by the single-stream path.
            discard_partial_and_reset(manager, task, state, part).await?;
            return Ok(false);
        }
        RangeProbe::VersionChanged => {
            discard_partial_and_reset(manager, task, state, part).await?;
            return Ok(false);
        }
        RangeProbe::Cancelled => return Err(err("ABORTED", "下载已暂停")),
        RangeProbe::Retry { error } => return Err(error),
    };
    let selected_segments = if state.segments.is_empty() {
        let recommended = manager.inner.download_scheduler.recommended_segments(
            &host,
            configured_segments,
            Some(total),
        );
        if configured_segments == 0 && recommended <= 1 {
            manager
                .inner
                .download_scheduler
                .automatic_trial_segments(&host, Some(total))
                .unwrap_or(1)
        } else {
            recommended
        }
    } else {
        state.segments.len()
    };
    if selected_segments <= 1 {
        discard_partial_and_reset(manager, task, state, part).await?;
        return Ok(false);
    }
    if probed_etag.is_some() {
        state.etag = probed_etag.clone();
        state.last_modified = probed_last_modified.clone();
    } else if state.etag.is_none() && probed_last_modified.is_some() {
        state.last_modified = probed_last_modified.clone();
    }
    // Independent Range responses may only be assembled when every response
    // can be checked against the same strong representation validator.
    // Last-Modified is retained for single-stream resume but is not strong
    // enough to prove that separately fetched segments belong to one version.
    if state.etag.is_none() {
        discard_partial_and_reset(manager, task, state, part).await?;
        return Ok(false);
    }

    let initial_md5 = initial_handoff
        .md5
        .as_deref()
        .map(|value| value.to_ascii_lowercase());
    let mut source_changed = state.total.is_some_and(|saved| saved != total);
    if let Some(md5) = initial_handoff.md5.as_deref() {
        if state
            .md5
            .as_deref()
            .is_some_and(|saved| !saved.eq_ignore_ascii_case(md5))
        {
            source_changed = true;
        }
    }
    if source_changed {
        discard_partial_and_reset(manager, task, state, part).await?;
    }
    if initial_md5.is_some() {
        state.md5 = initial_md5;
    }
    if state.segments.is_empty() || source_changed {
        let segments = make_segments(total, selected_segments);
        if segments.is_empty() {
            return Ok(false);
        }
        state.segments = segments;
        state.total = Some(total);
        state.resume_from = 0;
        state.etag = probed_etag;
        state.last_modified = probed_last_modified;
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

    let mut initial_handoff = Some(initial_handoff);
    let segment_limiter = Arc::new(tokio::sync::Mutex::new(RateLimiter::new(
        task.rate_limit_bps,
    )));

    'segmented_attempts: loop {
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
                    .wait_for_network_retry(retry_epoch, delay, token)
                    .await
                {
                    return Err(err("ABORTED", "下载已暂停"));
                }
            }

            let mut handoffs = Vec::with_capacity(incomplete.len());
            let mut handoff_failure = None;
            let mut handoff_source_changed = false;
            let mut round_md5 = state.md5.clone();
            let handoff_round_epoch = manager.network_epoch();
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
                if handoff
                    .size
                    .filter(|size| *size > 0)
                    .is_some_and(|size| size != total)
                {
                    handoff_source_changed = true;
                    break;
                }
                if let Some(md5) = handoff.md5.as_deref() {
                    let md5 = md5.to_ascii_lowercase();
                    if round_md5
                        .as_ref()
                        .is_some_and(|known| !known.eq_ignore_ascii_case(&md5))
                    {
                        handoff_source_changed = true;
                        break;
                    }
                    round_md5 = Some(md5);
                }
                handoffs.push((index, handoff));
            }
            if handoff_source_changed {
                discard_partial_and_reset(manager, task, state, part).await?;
                return Ok(false);
            }
            if let Some(error) = handoff_failure {
                if !handoff_retryable(&error) || attempts + 1 >= MAX_TRANSFER_ATTEMPTS {
                    return Err(error);
                }
                last_error = Some(error);
                retry_epoch = handoff_round_epoch;
                attempts += 1;
                tel.inc_retry();
                manager.note_download_retry(id)?;
                continue;
            }
            if state.md5 != round_md5 {
                state.md5 = round_md5;
                persist_state(manager, task, state)?;
            }

            let shared_progress = Arc::new(StdMutex::new(state.segments.clone()));
            let shared = Arc::new(SegmentShared {
                part: part.to_path_buf(),
                total,
                progress: shared_progress,
                limiter: segment_limiter.clone(),
            });
            let expected_etag = state.etag.clone();
            let expected_last_modified = state.last_modified.clone();
            let segment_round_epoch = manager.network_epoch();
            let client = manager.download_client_snapshot();
            let context = SegmentWorkerContext {
                manager,
                client: &client,
                task,
                tel,
                expected_etag: expected_etag.as_deref(),
                expected_last_modified: expected_last_modified.as_deref(),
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
            let mut source_changed = false;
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
                    Ok(SegmentStep::SourceChanged) => source_changed = true,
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
            if source_changed {
                discard_partial_and_reset(manager, task, state, part).await?;
                return Ok(false);
            }
            if unsupported {
                manager.inner.download_scheduler.record_range(&host, false);
                let no_progress = state
                    .segments
                    .iter()
                    .all(|segment| segment.written == 0 && !segment.done);
                if no_progress {
                    discard_partial_and_reset(manager, task, state, part).await?;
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
                retry_epoch = segment_round_epoch;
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
    publish_completed(manager, task, token, state, save_dir, part, tel).await?;
    Ok(true)
}

enum PublishResult {
    Published,
    Collision,
}

fn publish_exact_noclobber(part: &Path, final_path: &Path) -> Result<PublishResult> {
    match std::fs::hard_link(part, final_path) {
        // Creating the hard link is the no-clobber commit point. Removing the
        // partial is cleanup; a transient failure must never turn a published
        // user file back into a failed task.
        Ok(()) => Ok(PublishResult::Published),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            Ok(PublishResult::Collision)
        }
        Err(error) => Err(io_err(error)),
    }
}

fn ensure_noclobber_publish_supported(save_dir: &Path) -> Result<()> {
    let probe = save_dir.join(format!(".qdl-publish-probe-{}", uuid::Uuid::new_v4()));
    let linked = save_dir.join(format!(".qdl-publish-probe-link-{}", uuid::Uuid::new_v4()));
    let result = (|| -> std::io::Result<()> {
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&probe)?;
        std::fs::hard_link(&probe, &linked)?;
        Ok(())
    })();
    let _ = std::fs::remove_file(&linked);
    let _ = std::fs::remove_file(&probe);
    result.map_err(|_| {
        err(
            "LOCAL_IO",
            "下载目录不支持安全的原子无覆盖发布，请选择其他本地目录",
        )
    })
}

async fn finish_download(
    manager: &TransferManager,
    task: &crate::manager::Task,
    token: &CancellationToken,
    state: &mut ResumeState,
    final_path: &Path,
    total: u64,
    tel: &std::sync::Arc<RunTelemetry>,
) -> Result<()> {
    let status = manager.task(&task.id)?.status;
    if status != "running" || token.is_cancelled() {
        return Err(err(
            "ABORTED",
            if status == "canceled" {
                "下载已取消"
            } else {
                "下载已暂停"
            },
        ));
    }
    manager.check_session()?;
    manager.set_download_phase(&task.id, "publishing")?;
    manager.progress_with_telemetry(&task.id, total, total, Some(tel))?;
    manager.update(
        &task.id,
        |task| {
            task.status = "done".into();
            task.local_path = Some(final_path.to_string_lossy().into_owned());
            task.size = total;
            task.size_known = true;
            task.transferred = total;
            task.eta = 0;
            task.error = None;
            task.error_code = None;
            task.phase = None;
            task.cancel_cleanup_pending = false;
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
    token: &CancellationToken,
    state: &mut ResumeState,
    save_dir: &Path,
    part: &Path,
    tel: &std::sync::Arc<RunTelemetry>,
) -> Result<PathBuf> {
    let total = state
        .total
        .ok_or_else(|| err("DOWNLOAD_RESPONSE", "下载文件总大小未知，无法发布"))?;
    let _control = manager.inner.controls.lock().await;
    let status = manager.task(&task.id)?.status;
    if status != "running" || token.is_cancelled() {
        return Err(err(
            "ABORTED",
            if status == "canceled" {
                "下载已取消"
            } else {
                "下载已暂停"
            },
        ));
    }
    manager.check_session()?;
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
                finish_download(manager, task, token, state, &final_path, total, tel).await?;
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
    ensure_noclobber_publish_supported(&save_dir)?;
    manager.check_session()?;

    let part = save_dir.join(part_file_for(&task.id));
    let mut state = match state_from_task(&task) {
        Some(mut state) => {
            let final_path = save_dir.join(&state.final_file);
            if final_path.exists() {
                if let Some((committed_path, total)) = committed_download_path(&task) {
                    // A crash after the no-clobber hard-link commit can leave
                    // both names pointing at the same inode. That is positive
                    // proof of ownership; finish from the committed file. The
                    // durability worker removes the redundant name only after
                    // the completed queue record is persisted.
                    let _control = manager.inner.controls.lock().await;
                    let current = manager.task(&task.id)?;
                    if current.status != "running" || token.is_cancelled() {
                        return Err(err(
                            "ABORTED",
                            if current.status == "canceled" {
                                "下载已取消"
                            } else {
                                "下载已暂停"
                            },
                        ));
                    }
                    manager.check_session()?;
                    finish_download(
                        manager,
                        &current,
                        token,
                        &mut state,
                        &committed_path,
                        total,
                        tel,
                    )
                    .await?;
                    return Ok(());
                }
                // A publishing marker alone records intent, not ownership.
                // Keep both files and publish the task-owned partial under a
                // fresh name if the real file identities do not match.
                state.final_file = choose_final_file(&save_dir, &task.name)?;
                state.publishing = false;
            }
            state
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
    let mut retry_epoch = manager.network_epoch();
    let mut hasher = None;
    let mut hashed_bytes = 0u64;
    if part_size(&part).await.unwrap_or(0) > 0 {
        tel.set_resumed(true);
    }

    loop {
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
            publish_completed(manager, &task, token, &mut state, &save_dir, &part, tel).await?;
            return Ok(());
        }
        if attempts >= MAX_TRANSFER_ATTEMPTS {
            return Err(last_error
                .unwrap_or_else(|| err("NETWORK", "下载多次重试后仍然失败，请检查网络后重试")));
        }
        if attempts > 0 {
            let delay = retry_delay(attempts, retry_after.take());
            if !manager
                .wait_for_network_retry(retry_epoch, delay, token)
                .await
            {
                return Err(err("ABORTED", "下载已暂停"));
            }
        }

        manager.check_session()?;
        manager.set_download_phase(&task.id, "fetching")?;
        let handoff_started = Instant::now();
        let handoff_epoch = manager.network_epoch();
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
                retry_epoch = handoff_epoch;
                attempts += 1;
                tel.inc_retry();
                manager.note_download_retry(&task.id)?;
                continue;
            }
            Err(error) => return Err(error),
        };
        let mut source_changed = false;
        let handoff_md5 = handoff
            .md5
            .as_deref()
            .map(|value| value.to_ascii_lowercase());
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
            state.md5 = handoff_md5.clone();
            state.publishing = false;
            state.resume_from = 0;
            hasher = None;
            hashed_bytes = 0;
        } else if let Some(md5) = handoff_md5 {
            state.md5 = Some(md5);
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
        let stream_epoch = manager.network_epoch();
        let client = manager.download_client_snapshot();
        match stream_once(manager, &client, &task, &mut state, &handoff, &mut context).await? {
            Step::Complete { retained_prefix } => {
                if retained_prefix {
                    if let Some(scan) = prefix_scan.take() {
                        if let Some((prefix_hasher, prefix_bytes)) = scan.finish(token).await? {
                            hasher = Some(prefix_hasher);
                            hashed_bytes = prefix_bytes;
                        }
                    }
                } else {
                    // A 200 fallback replaced the saved prefix. Stop the old
                    // scanner and keep the digest computed from the new body.
                    drop(prefix_scan.take());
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
                publish_completed(manager, &task, token, &mut state, &save_dir, &part, tel).await?;
                return Ok(());
            }
            Step::Cancelled => return Err(err("ABORTED", "下载已暂停")),
            Step::Retry {
                error,
                reset_partial,
                retry_after: next_retry_after,
            } => {
                // A failed attempt may have truncated and replaced the partial
                // with a full 200 response before disconnecting. Never reuse a
                // scan of the previous representation; the next attempt starts
                // a scan from the bytes that are present then.
                let _ = prefix_scan.take();
                retry_epoch = stream_epoch;
                let representation_changed = error.code == "DOWNLOAD_SIZE_MISMATCH";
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
                    match tokio::fs::remove_file(&part).await {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(error) => return Err(io_err(error)),
                    }
                    state.total = None;
                    state.etag = None;
                    state.last_modified = None;
                    if representation_changed {
                        state.md5 = None;
                    }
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
