//! Native Quark Drive upload backend backed by `libquarkpan`.
//!
//! The transfer manager owns public task state, durable checkpoints, cancellation
//! and progress publication. This module adapts those contracts to the
//! `libquarkpan` preflight, rapid-upload and resumable multipart protocol.

use crate::manager::{
    err, file_stamp_from_file, is_upload_checkpoint_fresh, Result, RunTelemetry, TransferManager,
};
use crate::rate_limiter::RateLimiter;
use futures_util::stream::{self, StreamExt};
use libquarkpan::{QuarkPan, QuarkPanError, UploadPrepareResult, UploadResume, UploadResumeState};
use md5::Md5;
use serde_json::{json, Value};
use sha1::{Digest, Sha1};
use std::{fs::File, io::Read, path::Path, sync::Arc};
use tokio::io::AsyncSeekExt;
use tokio_util::{io::ReaderStream, sync::CancellationToken};

const RESUME_KEY: &str = "libquarkpanResume";
const RESUME_STATE_KEY: &str = "libquarkpanResumeState";
const API_BASE_ENV: &str = "QDL_QUARKPAN_API_BASE_URL";
#[cfg(debug_assertions)]
const OSS_BASE_ENV: &str = "QDL_QUARKPAN_OSS_BASE_URL";

#[derive(Debug)]
struct FileHashes {
    size: u64,
    md5: String,
    sha1: String,
}

fn upload_error_code(error: &QuarkPanError) -> &'static str {
    match error {
        QuarkPanError::Cancelled => "ABORTED",
        QuarkPanError::MissingField(_) | QuarkPanError::InvalidArgument(_) => "INVALID_ARG",
        QuarkPanError::Api { status, .. } if matches!(*status, 401 | 31001) => "NEED_LOGIN",
        QuarkPanError::Api { status: 32003, .. } => "NO_SPACE",
        QuarkPanError::Http(_) => "NETWORK",
        QuarkPanError::Io(_) => "LOCAL_IO",
        QuarkPanError::Serde(_) | QuarkPanError::UrlParse(_) => "UPSTREAM",
        QuarkPanError::HeaderValue(_) => "LOCAL_IO",
        _ => "UPLOAD",
    }
}

fn map_upload_error(error: QuarkPanError) -> quark_core::Error {
    let code = upload_error_code(&error);
    let message = match &error {
        QuarkPanError::Cancelled => "上传已取消".to_string(),
        QuarkPanError::Api { status, message } => {
            format!("夸克上传接口失败（{status}）：{message}")
        }
        QuarkPanError::Io(error) => format!(
            "读取本地上传文件失败（{}）",
            error.raw_os_error().unwrap_or_default()
        ),
        QuarkPanError::Http(_) => "夸克上传网络请求失败".to_string(),
        _ => format!("夸克上传失败：{error}"),
    };
    err(code, message)
}

fn hash_open_file_sync(mut file: File, token: CancellationToken) -> Result<(FileHashes, File)> {
    let mut md5 = Md5::new();
    let mut sha1 = Sha1::new();
    let mut buffer = vec![0_u8; 1024 * 1024];
    let mut size = 0_u64;
    loop {
        if token.is_cancelled() {
            return Err(err("ABORTED", "上传已取消"));
        }
        let read = file
            .read(&mut buffer)
            .map_err(|error| err("LOCAL_IO", format!("读取上传文件失败：{error}")))?;
        if read == 0 {
            break;
        }
        size = size.saturating_add(read as u64);
        md5.update(&buffer[..read]);
        sha1.update(&buffer[..read]);
    }
    Ok((
        FileHashes {
            size,
            md5: hex::encode(md5.finalize()),
            sha1: hex::encode(sha1.finalize()),
        },
        file,
    ))
}

#[cfg(test)]
fn hash_file_sync(path: &str, token: CancellationToken) -> Result<FileHashes> {
    let file =
        File::open(path).map_err(|error| err("LOCAL_IO", format!("无法打开上传文件：{error}")))?;
    hash_open_file_sync(file, token).map(|(hashes, _)| hashes)
}

async fn hash_open_file(file: File, token: CancellationToken) -> Result<(FileHashes, File)> {
    tokio::task::spawn_blocking(move || hash_open_file_sync(file, token))
        .await
        .map_err(|_| err("LOCAL_IO", "上传文件校验线程异常"))?
}

fn checkpoint_with_source_stamp(
    task_checkpoint: &Value,
    stamp: &(u64, u128, Option<String>),
) -> Value {
    let mut checkpoint = task_checkpoint.as_object().cloned().unwrap_or_default();
    checkpoint.remove(RESUME_KEY);
    checkpoint.remove(RESUME_STATE_KEY);
    checkpoint.insert("size".into(), json!(stamp.0));
    checkpoint.insert(
        "modified".into(),
        json!(u64::try_from(stamp.1).unwrap_or(u64::MAX)),
    );
    match stamp.2.as_deref() {
        Some(identity) => {
            checkpoint.insert("identity".into(), json!(identity));
        }
        None => {
            checkpoint.remove("identity");
        }
    }
    Value::Object(checkpoint)
}

fn valid_resume_state(size: u64, part_size: u64, state: &UploadResumeState) -> bool {
    if part_size == 0 {
        return false;
    }
    let expected_parts = if size == 0 {
        0
    } else {
        size.div_ceil(part_size)
    };
    let next = state.next_part_number;
    let etags_match = if next == 0 {
        state.part_etags.is_empty()
    } else {
        state.part_etags.len().saturating_add(1) == next as usize
    };
    etags_match
        && u64::from(next) <= expected_parts.saturating_add(1)
        && state.part_etags.len() as u64 <= expected_parts
}

fn resume_byte_offset(part_size: u64, size: u64, next_part_number: u32) -> Option<u64> {
    u64::from(next_part_number.max(1))
        .saturating_sub(1)
        .checked_mul(part_size)
        .map(|offset| offset.min(size))
}

pub(crate) fn make_upload_client(no_proxy: bool) -> Result<reqwest::Client> {
    let mut builder = libquarkpan::http_client_builder();
    if no_proxy {
        builder = builder.no_proxy();
    }
    builder
        .build()
        .map_err(|_| err("NETWORK", "上传网络客户端初始化失败"))
}

fn client_for_cookie<F>(
    cookie_provider: F,
    manager: &TransferManager,
    api_base: Option<&str>,
    oss_base: Option<&str>,
) -> quark_core::Result<QuarkPan>
where
    F: Fn() -> String + Send + Sync + 'static,
{
    let client_manager = manager.clone();
    let mut builder = QuarkPan::builder()
        .cookie_provider(cookie_provider)
        .http_client_provider(move || client_manager.upload_client_snapshot());
    if let Some(api_base) = api_base.map(str::trim).filter(|base| !base.is_empty()) {
        builder = builder.api_base_url(api_base);
    }
    if let Some(oss_base) = oss_base.map(str::trim).filter(|base| !base.is_empty()) {
        builder = builder.oss_base_url(oss_base);
    }
    builder.prepare().map_err(map_upload_error)
}

fn checkpoint_error(error: quark_core::Error) -> QuarkPanError {
    QuarkPanError::InvalidArgument(format!("{}: {}", error.code, error.message))
}

pub(crate) async fn run_upload(
    manager: &TransferManager,
    id: &str,
    token: &CancellationToken,
    tel: &Arc<RunTelemetry>,
) -> Result<()> {
    let api_base = std::env::var(API_BASE_ENV).ok();
    #[cfg(debug_assertions)]
    let oss_base = std::env::var(OSS_BASE_ENV).ok();
    #[cfg(not(debug_assertions))]
    let oss_base: Option<String> = None;
    let part_concurrency = std::env::var("QDL_UPLOAD_PART_CONCURRENCY")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(1)
        .clamp(1, 2);
    run_upload_with_base(
        manager,
        id,
        token,
        tel,
        api_base.as_deref(),
        oss_base.as_deref(),
        part_concurrency,
    )
    .await
}

async fn run_upload_with_base(
    manager: &TransferManager,
    id: &str,
    token: &CancellationToken,
    tel: &Arc<RunTelemetry>,
    api_base: Option<&str>,
    oss_base: Option<&str>,
    part_concurrency: usize,
) -> Result<()> {
    let task = manager.task(id)?;
    if task.kind != "upload" {
        return Err(err("INVALID_ARG", "任务不是上传任务"));
    }
    let local_path = task
        .local_path
        .as_deref()
        .filter(|path| !path.is_empty())
        .ok_or_else(|| err("INVALID_ARG", "缺少本地上传文件"))?;
    let source_path = Path::new(local_path);
    let parent_fid = task.pdir_fid.as_deref().unwrap_or("0");
    let cookie = manager.inner.core.cookie_header();
    if cookie.is_empty() {
        return Err(err("NEED_LOGIN", "请先登录夸克网盘再上传"));
    }
    manager.check_session()?;

    let mut source_file = File::open(source_path)
        .map_err(|error| err("LOCAL_IO", format!("无法打开上传文件：{error}")))?;
    let stamp_before = file_stamp_from_file(&source_file)
        .ok_or_else(|| err("LOCAL_IO", "本地上传路径不是普通文件"))?;
    if stamp_before.0 != task.size {
        return Err(err("SOURCE_CHANGED", "上传文件大小已变化，请重新提交"));
    }
    let resume_fresh = is_upload_checkpoint_fresh(&task, Some(&stamp_before));
    let mut resume = resume_fresh
        .then(|| {
            task.checkpoint
                .get(RESUME_KEY)
                .cloned()
                .and_then(|value| serde_json::from_value::<UploadResume>(value).ok())
        })
        .flatten()
        .filter(|resume| {
            resume.size == stamp_before.0
                && resume.part_size > 0
                && !resume.upload_id.is_empty()
                && !resume.obj_key.is_empty()
                && !resume.task_id.is_empty()
                && !resume.upload_url.is_empty()
                && !resume.bucket.is_empty()
        });
    let mut resume_state = if resume.is_some() {
        task.checkpoint
            .get(RESUME_STATE_KEY)
            .cloned()
            .and_then(|value| serde_json::from_value::<UploadResumeState>(value).ok())
            .unwrap_or_default()
    } else {
        UploadResumeState::default()
    };
    let state_offset_matches = resume
        .as_ref()
        .is_some_and(|resume| valid_resume_state(resume.size, resume.part_size, &resume_state));
    if resume.is_some() && !state_offset_matches {
        resume = None;
        resume_state = UploadResumeState::default();
    }

    let cookie_core = manager.inner.core.clone();
    let client = client_for_cookie(
        move || cookie_core.cookie_header(),
        manager,
        api_base,
        oss_base,
    )?;
    let (session, state, checkpoint, part_size, size) = if let Some(resume) = resume {
        tel.resumed
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let part_size = resume.part_size;
        let size = resume.size;
        let state = resume_state;
        let session = client.upload().resume(resume);
        let mut checkpoint = checkpoint_with_source_stamp(&task.checkpoint, &stamp_before);
        checkpoint[RESUME_KEY] = serde_json::to_value(session.to_resume())
            .map_err(|error| err("LOCAL_IO", format!("保存上传会话失败：{error}")))?;
        checkpoint[RESUME_STATE_KEY] = serde_json::to_value(&state)
            .map_err(|error| err("LOCAL_IO", format!("保存上传断点失败：{error}")))?;
        (session, state, checkpoint, part_size, size)
    } else {
        let (hashes, hashed_file) = hash_open_file(source_file, token.clone()).await?;
        source_file = hashed_file;
        if hashes.size != stamp_before.0 {
            return Err(err("SOURCE_CHANGED", "上传文件在读取期间发生变化"));
        }
        let stamp_after = file_stamp_from_file(&source_file)
            .ok_or_else(|| err("LOCAL_IO", "本地上传路径不是普通文件"))?;
        if stamp_after != stamp_before {
            return Err(err("SOURCE_CHANGED", "上传文件已发生变化"));
        }
        manager.check_session()?;
        tel.size_bytes
            .store(hashes.size, std::sync::atomic::Ordering::Relaxed);
        let prepare = client
            .upload()
            .pdir_fid(parent_fid)
            .file_name(task.name.clone())
            .size(hashes.size)
            .md5(hashes.md5)
            .sha1(hashes.sha1)
            .prepare();
        tokio::pin!(prepare);
        let prepared = tokio::select! {
            biased;
            _ = token.cancelled() => return Err(err("ABORTED", "上传已取消")),
            result = &mut prepare => result.map_err(map_upload_error)?,
        };
        match prepared {
            UploadPrepareResult::RapidUploaded { fid } => {
                manager.checkpoint(
                    id,
                    checkpoint_with_source_stamp(&task.checkpoint, &stamp_before),
                )?;
                manager.check_session()?;
                complete_upload(manager, id, &fid, hashes.size, true, tel)?;
                return Ok(());
            }
            UploadPrepareResult::NeedUpload(session) => {
                let resume = session.to_resume();
                let part_size = resume.part_size;
                let size = resume.size;
                let mut checkpoint = checkpoint_with_source_stamp(&task.checkpoint, &stamp_before);
                checkpoint[RESUME_KEY] = serde_json::to_value(&resume)
                    .map_err(|error| err("LOCAL_IO", format!("保存上传会话失败：{error}")))?;
                let state = UploadResumeState::default();
                checkpoint[RESUME_STATE_KEY] = serde_json::to_value(&state)
                    .map_err(|error| err("LOCAL_IO", format!("保存上传断点失败：{error}")))?;
                (session, state, checkpoint, part_size, size)
            }
        }
    };

    if part_size == 0 || size != stamp_before.0 {
        return Err(err("LOCAL_IO", "上传恢复参数无效"));
    }
    let offset = resume_byte_offset(part_size, size, state.next_part_number)
        .ok_or_else(|| err("LOCAL_IO", "上传恢复位置无效"))?;
    manager.checkpoint(id, checkpoint.clone())?;
    manager.progress_with_telemetry(id, offset, size, Some(tel))?;

    let mut file = tokio::fs::File::from_std(source_file);
    file.seek(std::io::SeekFrom::Start(offset))
        .await
        .map_err(|error| err("LOCAL_IO", format!("无法定位上传断点：{error}")))?;
    let stream = ReaderStream::with_capacity(file, 1024 * 1024);
    let stream_token = token.clone();
    let limiter = RateLimiter::new(task.rate_limit_bps);
    let stream = stream::unfold(
        (stream, limiter, stream_token),
        |(mut stream, mut limiter, token)| async move {
            let chunk = stream.next().await?;
            let chunk = match chunk {
                Ok(chunk) => chunk,
                Err(error) => {
                    return Some((
                        Err::<_, QuarkPanError>(QuarkPanError::from(error)),
                        (stream, limiter, token),
                    ));
                }
            };
            if limiter.wait(chunk.len() as u64, &token).await.is_err() {
                return Some((
                    Err::<_, QuarkPanError>(QuarkPanError::Cancelled),
                    (stream, limiter, token),
                ));
            }
            Some((Ok(chunk), (stream, limiter, token)))
        },
    );
    let progress_manager = manager.clone();
    let checkpoint_manager = manager.clone();
    let checkpoint_id = id.to_owned();
    let progress_id = id.to_owned();
    let progress_tel = tel.clone();
    let upload = session.upload_stream_resumable_with_concurrency(
        stream,
        state,
        part_concurrency.clamp(1, 2),
        move |part_state| {
            checkpoint_manager
                .check_session()
                .map_err(checkpoint_error)?;
            let uploaded = (part_state.next_part_number.saturating_sub(1) as u64)
                .saturating_mul(part_size)
                .min(size);
            let mut next = checkpoint.clone();
            next[RESUME_STATE_KEY] = serde_json::to_value(part_state)
                .map_err(|error| QuarkPanError::invalid_argument(error.to_string()))?;
            checkpoint_manager
                .checkpoint(&checkpoint_id, next)
                .map_err(checkpoint_error)?;
            progress_manager
                .progress_with_telemetry(&progress_id, uploaded, size, Some(&progress_tel))
                .map_err(checkpoint_error)?;
            Ok(())
        },
    );
    tokio::pin!(upload);
    let completed = tokio::select! {
        biased;
        _ = token.cancelled() => return Err(err("ABORTED", "上传已取消")),
        result = &mut upload => result.map_err(map_upload_error)?,
    };
    manager.check_session()?;
    complete_upload(
        manager,
        id,
        &completed.fid,
        size,
        completed.rapid_upload,
        tel,
    )
}

fn complete_upload(
    manager: &TransferManager,
    id: &str,
    fid: &str,
    size: u64,
    rapid_upload: bool,
    tel: &Arc<RunTelemetry>,
) -> Result<()> {
    tel.rapid_upload
        .store(rapid_upload, std::sync::atomic::Ordering::Relaxed);
    tel.size_bytes
        .store(size, std::sync::atomic::Ordering::Relaxed);
    manager.update(
        id,
        |task| {
            task.fid = Some(fid.to_owned());
        },
        false,
    )?;
    manager.progress_with_telemetry(id, size, size, Some(tel))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manager::{fixture, now};
    use serde_json::json;
    use std::{
        collections::BTreeMap,
        io::Write as _,
        net::{TcpListener, TcpStream},
        sync::{Arc, Mutex},
        thread,
        time::Duration,
    };

    #[test]
    fn hashes_are_computed_in_one_pass() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sample.bin");
        std::fs::write(&path, b"abc").unwrap();
        let hashes = hash_file_sync(path.to_str().unwrap(), CancellationToken::new()).unwrap();
        assert_eq!(hashes.size, 3);
        assert_eq!(hashes.md5, "900150983cd24fb0d6963f7d28e17f72");
        assert_eq!(hashes.sha1, "a9993e364706816aba3e25717850c26c9cd0d89d");
    }

    #[test]
    fn upload_hash_stays_bound_to_the_open_file_handle() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("source.bin");
        std::fs::write(&path, b"original").unwrap();
        let opened = File::open(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        std::fs::write(&path, b"replacement").unwrap();

        let (hashes, _opened) = hash_open_file_sync(opened, CancellationToken::new()).unwrap();

        assert_eq!(hashes.size, 8);
        let mut expected = Md5::new();
        expected.update(b"original");
        assert_eq!(hashes.md5, hex::encode(expected.finalize()));
    }

    #[test]
    fn source_stamp_survives_checkpoint_updates() {
        let stamp = (3, 123_u128, Some("device:1".into()));
        let checkpoint = checkpoint_with_source_stamp(
            &json!({
                RESUME_KEY: {"stale": true},
                RESUME_STATE_KEY: {"next_part_number": 2},
                "attribution": "keep"
            }),
            &stamp,
        );
        assert_eq!(checkpoint["size"], 3);
        assert_eq!(checkpoint["modified"], 123);
        assert_eq!(checkpoint["identity"], "device:1");
        assert_eq!(checkpoint["attribution"], "keep");
        assert!(checkpoint.get(RESUME_KEY).is_none());
        assert!(checkpoint.get(RESUME_STATE_KEY).is_none());
    }

    #[test]
    fn quota_api_error_maps_to_no_space() {
        let error = QuarkPanError::Api {
            status: 32003,
            message: "capacity".into(),
        };
        assert_eq!(upload_error_code(&error), "NO_SPACE");
    }

    #[test]
    fn final_short_part_checkpoint_remains_resumable() {
        let state = UploadResumeState {
            next_part_number: 3,
            part_etags: vec!["etag-1".into(), "etag-2".into()],
        };
        assert!(valid_resume_state(3, 2, &state));
        assert_eq!(resume_byte_offset(2, 3, 3), Some(3));
        assert!(!valid_resume_state(
            3,
            2,
            &UploadResumeState {
                next_part_number: 8,
                part_etags: vec!["etag-1".into(), "etag-2".into()],
            }
        ));
    }

    #[tokio::test]
    async fn rapid_upload_updates_task_without_uploading_file_bytes() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut bytes = vec![0_u8; 16 * 1024];
            let read = stream.read(&mut bytes).unwrap();
            let request = String::from_utf8_lossy(&bytes[..read]);
            assert!(request.starts_with("POST /1/clouddrive/file/upload/pre"));
            let response = json!({
                "status": 200,
                "code": 0,
                "message": "ok",
                "timestamp": 0,
                "data": {
                    "finish": true,
                    "task_id": "",
                    "upload_id": null,
                    "auth_info": "",
                    "upload_url": "",
                    "obj_key": "",
                    "fid": "fid-rapid",
                    "bucket": "",
                    "format_type": "",
                    "auth_info_expried": 0,
                    "callback": {"callbackUrl": "", "callbackBody": ""}
                },
                "metadata": {"part_size": 0, "part_thread": 0}
            })
            .to_string();
            write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                response.len(),
                response
            )
            .unwrap();
        });

        let dir = tempfile::tempdir().unwrap();
        let (manager, id) = fixture(dir.path());
        let source = dir.path().join("rapid.bin");
        std::fs::write(&source, b"abc").unwrap();
        let account = manager.inner.core.account_key();
        manager
            .update(
                &id,
                |task| {
                    task.kind = "upload".into();
                    task.name = "rapid.bin".into();
                    task.size = 3;
                    task.size_known = true;
                    task.status = "running".into();
                    task.local_path = Some(source.to_string_lossy().into_owned());
                    task.pdir_fid = Some("parent-fid".into());
                    task.account_key = account;
                    task.created_at = now();
                    task.updated_at = now();
                },
                true,
            )
            .unwrap();
        let telemetry = RunTelemetry::new(1, 1, false);
        run_upload_with_base(
            &manager,
            &id,
            &CancellationToken::new(),
            &telemetry,
            Some(&format!("http://{address}")),
            None,
            1,
        )
        .await
        .unwrap();
        server.join().unwrap();

        let task = manager.task(&id).unwrap();
        assert_eq!(task.fid.as_deref(), Some("fid-rapid"));
        assert_eq!(task.checkpoint["size"], 3);
        assert!(task.checkpoint["modified"].as_u64().is_some());
        assert!(
            task.checkpoint
                .get("identity")
                .is_some_and(|value| value.is_string()),
            "rapid uploads must retain a source identity when the platform provides one"
        );
        manager
            .update(
                &id,
                |task| {
                    task.status = "done".into();
                    task.transferred = task.size;
                    task.eta = 0;
                },
                true,
            )
            .unwrap();
        assert_eq!(
            manager
                .attributable_upload(&source.to_string_lossy(), "parent-fid", "fid-rapid")
                .as_deref(),
            Some(id.as_str())
        );
        assert!(telemetry
            .rapid_upload
            .load(std::sync::atomic::Ordering::Relaxed));
    }

    #[tokio::test]
    async fn two_part_upload_uses_local_quark_protocol_and_preserves_all_bytes() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let base = format!("http://{address}");
        let active_parts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let peak_parts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let received_parts = Arc::new(Mutex::new(BTreeMap::<u32, Vec<u8>>::new()));
        let commit_had_cookie = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let server_active = active_parts.clone();
        let server_peak = peak_parts.clone();
        let server_parts = received_parts.clone();
        let server_commit_had_cookie = commit_had_cookie.clone();

        let server = thread::spawn(move || {
            let mut handlers = Vec::new();
            for _ in 0..11 {
                let (stream, _) = listener.accept().unwrap();
                let active = server_active.clone();
                let peak = server_peak.clone();
                let parts = server_parts.clone();
                let commit_cookie = server_commit_had_cookie.clone();
                handlers.push(thread::spawn(move || {
                    handle_protocol_request(stream, &active, &peak, &parts, &commit_cookie);
                }));
            }
            for handler in handlers {
                handler.join().unwrap();
            }
        });

        let dir = tempfile::tempdir().unwrap();
        let (manager, id) = fixture(dir.path());
        let source = dir.path().join("parts.bin");
        let original = b"abcdefghijkl";
        std::fs::write(&source, original).unwrap();
        manager
            .update(
                &id,
                |task| {
                    task.kind = "upload".into();
                    task.name = "parts.bin".into();
                    task.size = original.len() as u64;
                    task.size_known = true;
                    task.status = "running".into();
                    task.local_path = Some(source.to_string_lossy().into_owned());
                    task.pdir_fid = Some("parent-fid".into());
                    task.created_at = now();
                    task.updated_at = now();
                },
                true,
            )
            .unwrap();

        let telemetry = RunTelemetry::new(1, 1, false);
        run_upload_with_base(
            &manager,
            &id,
            &CancellationToken::new(),
            &telemetry,
            Some(&base),
            Some(&base),
            2,
        )
        .await
        .unwrap();
        server.join().unwrap();

        assert_eq!(
            peak_parts.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "the mock protocol server must observe both part PUTs in flight"
        );
        assert!(
            !commit_had_cookie.load(std::sync::atomic::Ordering::SeqCst),
            "the OSS multipart completion request must not receive the Quark login Cookie"
        );
        let parts = received_parts.lock().unwrap();
        let uploaded: Vec<u8> = parts
            .values()
            .flat_map(|bytes| bytes.iter().copied())
            .collect();
        assert_eq!(uploaded, original);
        let task = manager.task(&id).unwrap();
        assert_eq!(task.fid.as_deref(), Some("fid-upload"));
    }

    fn handle_protocol_request(
        mut stream: TcpStream,
        active_parts: &std::sync::atomic::AtomicUsize,
        peak_parts: &std::sync::atomic::AtomicUsize,
        received_parts: &Mutex<BTreeMap<u32, Vec<u8>>>,
        commit_had_cookie: &std::sync::atomic::AtomicBool,
    ) {
        use std::sync::atomic::Ordering as AtomicOrdering;

        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut request = Vec::new();
        let mut buffer = [0_u8; 16 * 1024];
        let header_end = loop {
            let read = stream.read(&mut buffer).unwrap();
            assert!(read > 0, "request ended before headers");
            request.extend_from_slice(&buffer[..read]);
            if let Some(offset) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                break offset + 4;
            }
        };
        let headers = String::from_utf8_lossy(&request[..header_end]).into_owned();
        let content_length = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().ok())
                    .flatten()
            })
            .unwrap_or(0);
        while request.len() < header_end + content_length {
            let read = stream.read(&mut buffer).unwrap();
            assert!(read > 0, "request ended before body");
            request.extend_from_slice(&buffer[..read]);
        }
        let body = &request[header_end..header_end + content_length];
        let request_line = headers.lines().next().unwrap();
        let path = request_line.split_whitespace().nth(1).unwrap();

        let (status, content_type, response_body) =
            if path.starts_with("/1/clouddrive/file/upload/pre") {
                (
                    "200 OK",
                    "application/json",
                    json!({
                        "status": 200, "code": 0, "message": "ok", "timestamp": 0,
                        "data": {
                            "finish": false, "task_id": "task-1",
                            "upload_id": "upload-1", "auth_info": "auth-info",
                            "upload_url": "unused.invalid", "obj_key": "obj/key.bin",
                            "fid": "fid-upload", "bucket": "bucket",
                            "format_type": "application/octet-stream",
                            "auth_info_expried": 0,
                            "callback": {"callbackUrl": "", "callbackBody": ""}
                        },
                        "metadata": {"part_size": 4, "part_thread": 2}
                    })
                    .to_string(),
                )
            } else if path.starts_with("/1/clouddrive/file/update/hash") {
                (
                    "200 OK",
                    "application/json",
                    json!({
                        "status": 200, "code": 0, "message": "ok", "timestamp": 0,
                        "data": {"finish": false}, "metadata": {}
                    })
                    .to_string(),
                )
            } else if path.starts_with("/1/clouddrive/file/upload/auth") {
                (
                    "200 OK",
                    "application/json",
                    json!({
                        "status": 200, "code": 0, "message": "ok", "timestamp": 0,
                        "data": {"auth_key": "authorization"}, "metadata": {}
                    })
                    .to_string(),
                )
            } else if path.starts_with("/1/clouddrive/file/upload/finish") {
                (
                    "200 OK",
                    "application/json",
                    json!({
                        "status": 200, "code": 0, "message": "ok", "timestamp": 0,
                        "data": {}, "metadata": {}
                    })
                    .to_string(),
                )
            } else if path.contains("partNumber=") {
                let now_active = active_parts.fetch_add(1, AtomicOrdering::SeqCst) + 1;
                peak_parts.fetch_max(now_active, AtomicOrdering::SeqCst);
                thread::sleep(Duration::from_millis(120));
                let part = path
                    .split("partNumber=")
                    .nth(1)
                    .and_then(|value| value.split('&').next())
                    .unwrap()
                    .parse::<u32>()
                    .unwrap();
                received_parts.lock().unwrap().insert(part, body.to_vec());
                active_parts.fetch_sub(1, AtomicOrdering::SeqCst);
                ("200 OK", "application/octet-stream", String::new())
            } else {
                assert!(
                    path.starts_with("/bucket/obj/key.bin?uploadId="),
                    "unexpected request path: {path}"
                );
                commit_had_cookie.store(
                    headers.lines().skip(1).any(|line| {
                        line.split_once(':')
                            .is_some_and(|(name, _)| name.eq_ignore_ascii_case("cookie"))
                    }),
                    AtomicOrdering::SeqCst,
                );
                ("200 OK", "application/xml", String::new())
            };

        let extra = if path.contains("partNumber=") {
            let part = path
                .split("partNumber=")
                .nth(1)
                .and_then(|value| value.split('&').next())
                .unwrap();
            format!("Etag: etag-{part}\r\n")
        } else {
            String::new()
        };
        write!(
            stream,
            "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{response_body}",
            response_body.len()
        )
        .unwrap();
    }
}
