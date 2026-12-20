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
    shared_body: Option<Arc<Vec<u8>>>,
    declared_length: Option<u64>,
    pause_after: Option<(usize, Duration)>,
}

impl Reply {
    fn ok(body: impl Into<Vec<u8>>) -> Self {
        Self {
            status: 200,
            headers: Vec::new(),
            body: body.into(),
            shared_body: None,
            declared_length: None,
            pause_after: None,
        }
    }

    fn shared(body: Arc<Vec<u8>>) -> Self {
        Self {
            status: 200,
            headers: Vec::new(),
            body: Vec::new(),
            shared_body: Some(body),
            declared_length: None,
            pause_after: None,
        }
    }

    fn status(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: Vec::new(),
            shared_body: None,
            declared_length: None,
            pause_after: None,
        }
    }

    fn header(mut self, name: &str, value: &str) -> Self {
        self.headers
            .retain(|(existing, _)| !existing.eq_ignore_ascii_case(name));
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

    fn declare_length(mut self, length: u64) -> Self {
        self.declared_length = Some(length);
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
                let body_len = reply
                    .shared_body
                    .as_ref()
                    .map_or(reply.body.len(), |body| body.len());
                let length = reply.declared_length.unwrap_or(body_len as u64);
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
                let _ = stream.write_all(head.as_bytes()).await;
                if let Some((at, duration)) = reply.pause_after {
                    let at = at.min(body_len);
                    let (first, rest) = if let Some(body) = reply.shared_body.as_deref() {
                        (&body[..at], &body[at..])
                    } else {
                        (&reply.body[..at], &reply.body[at..])
                    };
                    let _ = stream.write_all(first).await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(duration).await;
                    if at < body_len {
                        let _ = stream.write_all(rest).await;
                    }
                } else if let Some(body) = reply.shared_body.as_deref() {
                    let _ = stream.write_all(body).await;
                } else {
                    let _ = stream.write_all(&reply.body).await;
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
    DownloadHandoff::new(url, Vec::new(), None, None)
}

fn md5_hex(bytes: &[u8]) -> String {
    let mut hasher = Md5::new();
    hasher.update(bytes);
    hex::encode(hasher.finalize())
}

fn request_range(request: &str) -> Option<(u64, u64)> {
    request.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        if !name.eq_ignore_ascii_case("range") {
            return None;
        }
        let value = value.trim().strip_prefix("bytes=")?;
        let (start, end) = value.split_once('-')?;
        Some((start.parse().ok()?, end.parse().ok()?))
    })
}

fn ranged_reply(body: &Arc<Vec<u8>>, request: &str) -> Reply {
    let (start, end) = request_range(request).expect("range header");
    let start = start as usize;
    let end = end as usize;
    Reply::ok(body[start..=end].to_vec())
        .with_status(206)
        .header(
            "Content-Range",
            &format!("bytes {start}-{end}/{}", body.len()),
        )
        .header("ETag", "\"fixture-v1\"")
}

#[test]
fn disk_capacity_uses_remaining_bytes_and_a_bounded_margin() {
    let total = 100 * 1024 * 1024u64;
    let completed = 40 * 1024 * 1024u64;
    let required = required_disk_bytes(total, completed);
    assert_eq!(required, 61 * 1024 * 1024);
    assert!(check_disk_capacity(total, completed, required).is_ok());
    let error = check_disk_capacity(total, completed, required - 1).unwrap_err();
    assert_eq!(error.code, "LOCAL_IO");
    assert_eq!(error.io_kind.as_deref(), Some("StorageFull"));
}

#[test]
fn retry_after_is_bounded_and_adds_small_jitter() {
    assert_eq!(parse_retry_after(Some("2")), Some(Duration::from_secs(2)));
    assert_eq!(
        parse_retry_after(Some("999")),
        Some(Duration::from_secs(30))
    );
    assert_eq!(parse_retry_after(Some("later")), None);
    let delay = retry_delay(1, Some(Duration::from_secs(2)));
    assert!(delay >= Duration::from_secs(2));
    assert!(delay < Duration::from_millis(2080));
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
    let result = run_download_with_handoff(manager, id, &token, &tel, || {
        let url = url.clone();
        async move { Ok(handoff(url)) }
    })
    .await;
    if result.is_ok() {
        manager.flush_pending().await?;
        cleanup_download(&manager.task(id)?).await?;
    }
    result
}

#[tokio::test]
async fn fresh_download_publishes_without_overwriting_an_existing_file() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    std::fs::write(save_dir.join("report.bin"), b"keep").unwrap();
    let existing = std::fs::File::open(save_dir.join("report.bin")).unwrap();
    fs2::FileExt::lock_exclusive(&existing).unwrap();
    let server = MockServer::start(1, |_, _| Reply::ok(b"new report".to_vec())).await;
    let (manager, id) = crate::manager::fixture(temp.path());
    prepare_task(&manager, &id, &save_dir, "report.bin", json!({}));

    download(&manager, &id, CancellationToken::new(), server.url.clone())
        .await
        .unwrap();

    let task = manager.task(&id).unwrap();
    let final_path = PathBuf::from(task.local_path.unwrap());
    assert_eq!(final_path.file_name().unwrap(), "report (1).bin");
    fs2::FileExt::unlock(&existing).unwrap();
    assert_eq!(std::fs::read(&final_path).unwrap(), b"new report");
    assert_eq!(std::fs::read(save_dir.join("report.bin")).unwrap(), b"keep");
    assert!(!save_dir.join(part_file_for(&id)).exists());
    assert_eq!(task.transferred, 10);
    server.finish().await;
}

#[tokio::test]
async fn windows_safe_long_name_is_published_without_path_traversal() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let server = MockServer::start(1, |_, _| Reply::ok(b"long name".to_vec())).await;
    let (manager, id) = crate::manager::fixture(temp.path());
    let requested = format!("CON.{}.txt", "a".repeat(300));
    prepare_task(&manager, &id, &save_dir, &requested, json!({}));

    download(&manager, &id, CancellationToken::new(), server.url.clone())
        .await
        .unwrap();

    let path = PathBuf::from(manager.task(&id).unwrap().local_path.unwrap());
    let name = path.file_name().unwrap().to_string_lossy();
    assert!(name.starts_with("_CON."));
    assert!(name.len() <= 180);
    assert_eq!(path.parent(), Some(save_dir.as_path()));
    assert_eq!(std::fs::read(path).unwrap(), b"long name");
    server.finish().await;
}

#[tokio::test]
async fn invalid_destination_fails_before_requesting_a_download_url() {
    let temp = tempfile::tempdir().unwrap();
    let not_a_directory = temp.path().join("occupied");
    std::fs::write(&not_a_directory, b"file").unwrap();
    let (manager, id) = crate::manager::fixture(temp.path());
    prepare_task(
        &manager,
        &id,
        &not_a_directory,
        "unreachable.bin",
        json!({}),
    );
    let tel = RunTelemetry::new(1, 1, false);
    let error =
        run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, || async {
            Err(err("INVALID_ARG", "handoff should not run"))
        })
        .await
        .unwrap_err();
    assert_eq!(error.code, "LOCAL_IO");
}

#[cfg(windows)]
#[tokio::test]
async fn windows_read_only_directory_reports_a_local_permission_error() {
    struct ReadOnlyAclGuard(PathBuf);
    impl Drop for ReadOnlyAclGuard {
        fn drop(&mut self) {
            let _ = std::process::Command::new("icacls")
                .arg(&self.0)
                .args(["/remove:d", "*S-1-1-0"])
                .output();
        }
    }

    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("readonly-downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let output = std::process::Command::new("icacls")
        .arg(&save_dir)
        .args(["/deny", "*S-1-1-0:(OI)(CI)(WD,AD)"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "failed to apply test ACL: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let _guard = ReadOnlyAclGuard(save_dir.clone());
    // The publish-support preflight must reject this directory before a
    // download request is made, so this mock must not wait for a connection.
    let server = MockServer::start(0, |_, _| Reply::ok(Vec::new())).await;
    let (manager, id) = crate::manager::fixture(temp.path());
    prepare_task(&manager, &id, &save_dir, "readonly.bin", json!({}));
    let error = download(&manager, &id, CancellationToken::new(), server.url.clone())
        .await
        .unwrap_err();
    assert_eq!(error.code, "LOCAL_IO");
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
    assert_eq!(task.checkpoint[CHECKPOINT_KEY]["etag"], "\"new\"");
    assert_eq!(task.checkpoint[CHECKPOINT_KEY]["resumeFrom"], 0);
    server.finish().await;
}

#[tokio::test]
async fn a_full_response_rebuilds_the_digest_instead_of_merging_the_stale_prefix() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let (manager, id) = crate::manager::fixture(temp.path());
    std::fs::write(save_dir.join(part_file_for(&id)), b"OLD!").unwrap();
    let body = b"fresh bytes";
    let mut checkpoint = resume_checkpoint(&id, "fresh-digest.bin", Some(body.len() as u64));
    checkpoint[CHECKPOINT_KEY]["etag"] = json!("\"old\"");
    checkpoint[CHECKPOINT_KEY]["md5"] = json!(md5_hex(body));
    prepare_task(&manager, &id, &save_dir, "fresh-digest.bin", checkpoint);
    let server = MockServer::start(1, |_, _| Reply::ok(body.to_vec())).await;

    download(&manager, &id, CancellationToken::new(), server.url.clone())
        .await
        .unwrap();

    let task = manager.task(&id).unwrap();
    assert_eq!(std::fs::read(task.local_path.unwrap()).unwrap(), body);
    assert_eq!(server.requests.lock().unwrap().len(), 1);
    server.finish().await;
}

#[tokio::test]
async fn a_failed_full_response_invalidates_the_previous_prefix_scan() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let server = MockServer::start(2, move |index, _| {
        if index == 0 {
            Reply::ok(b"new".to_vec())
                .header("ETag", "\"fixture-v1\"")
                .declare_length(7)
        } else {
            Reply::ok(b"data".to_vec())
                .with_status(206)
                .header("Content-Range", "bytes 3-6/7")
                .header("ETag", "\"fixture-v1\"")
        }
    })
    .await;
    let (manager, id) = crate::manager::fixture(temp.path());
    let checkpoint = resume_checkpoint(&id, "replaced-prefix.bin", None);
    prepare_task(&manager, &id, &save_dir, "replaced-prefix.bin", checkpoint);
    std::fs::write(save_dir.join(part_file_for(&id)), b"old").unwrap();
    let url = server.url.clone();
    let md5 = md5_hex(b"newdata");
    let tel = RunTelemetry::new(1, 1, false);
    run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, move || {
        let url = url.clone();
        let md5 = md5.clone();
        async move { Ok(DownloadHandoff::new(url, Vec::new(), Some(7), Some(md5))) }
    })
    .await
    .unwrap();

    let task = manager.task(&id).unwrap();
    assert_eq!(std::fs::read(task.local_path.unwrap()).unwrap(), b"newdata");
    assert_eq!(server.requests.lock().unwrap().len(), 2);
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
async fn paused_partial_continues_after_manager_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let body = vec![b'r'; 128 * 1024];
    let total = body.len() as u64;
    let first_body = body.clone();
    let first = MockServer::start(1, move |_, _| {
        Reply::ok(first_body.clone()).paused(4096, Duration::from_secs(2))
    })
    .await;
    let (manager, id) = crate::manager::fixture(temp.path());
    prepare_task(&manager, &id, &save_dir, "restart.bin", json!({}));
    let token = CancellationToken::new();
    let running = download(&manager, &id, token.clone(), first.url.clone());
    tokio::pin!(running);
    let mut observed = false;
    for _ in 0..200 {
        tokio::select! {
            result = &mut running => panic!("download ended before pause: {result:?}"),
            _ = tokio::time::sleep(Duration::from_millis(10)) => {
                if manager.task(&id).unwrap().transferred >= 4096 {
                    observed = true;
                    break;
                }
            }
        }
    }
    assert!(observed);
    token.cancel();
    assert_eq!(running.await.unwrap_err().code, "ABORTED");
    first.task.abort();
    manager
        .update(&id, |task| task.status = "paused".into(), true)
        .unwrap();

    let resumed_from = part_size(&save_dir.join(part_file_for(&id))).await.unwrap();
    assert!(resumed_from >= 4096 && resumed_from < total);
    let tail = body[resumed_from as usize..].to_vec();
    let second = MockServer::start(1, move |_, request| {
        assert!(request
            .to_ascii_lowercase()
            .contains(&format!("range: bytes={resumed_from}-")));
        Reply::ok(tail.clone()).with_status(206).header(
            "Content-Range",
            &format!("bytes {}-{}/{}", resumed_from, total - 1, total),
        )
    })
    .await;
    let reopened = TransferManager::open(manager.inner.core.clone()).unwrap();
    reopened
        .update(&id, |task| task.status = "running".into(), true)
        .unwrap();
    let url = second.url.clone();
    let tel = RunTelemetry::new(1, 1, false);
    run_download_with_handoff(&reopened, &id, &CancellationToken::new(), &tel, move || {
        let url = url.clone();
        async move { Ok(DownloadHandoff::new(url, Vec::new(), Some(total), None)) }
    })
    .await
    .unwrap();

    let final_path = reopened.task(&id).unwrap().local_path.unwrap();
    assert_eq!(std::fs::read(final_path).unwrap(), body);
    second.finish().await;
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
async fn checksum_mismatch_discards_bad_bytes_and_downloads_again() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let good = b"correct-body".to_vec();
    let bad = b"corrupt-data".to_vec();
    assert_eq!(good.len(), bad.len());
    let expected = md5_hex(&good);
    let first_good = good.clone();
    let second_good = good.clone();
    let server = MockServer::start(2, move |index, _| {
        Reply::ok(if index == 0 {
            bad.clone()
        } else {
            second_good.clone()
        })
    })
    .await;
    let (manager, id) = crate::manager::fixture(temp.path());
    prepare_task(&manager, &id, &save_dir, "checksum.bin", json!({}));
    let url = server.url.clone();
    let size = good.len() as u64;
    let tel = RunTelemetry::new(1, 1, false);
    run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, move || {
        let url = url.clone();
        let expected = expected.clone();
        async move {
            Ok(DownloadHandoff::new(
                url,
                Vec::new(),
                Some(size),
                Some(expected),
            ))
        }
    })
    .await
    .unwrap();

    let task = manager.task(&id).unwrap();
    assert_eq!(std::fs::read(task.local_path.unwrap()).unwrap(), first_good);
    assert_eq!(server.requests.lock().unwrap().len(), 2);
    server.finish().await;
}

#[tokio::test]
async fn resumed_partial_is_fully_checked_before_publication() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let good = b"0123456789ab".to_vec();
    let expected = md5_hex(&good);
    let good_tail = good[5..].to_vec();
    let good_full = good.clone();
    let server = MockServer::start(2, move |index, request| {
        if index == 0 {
            assert!(request.to_ascii_lowercase().contains("range: bytes=5-"));
            Reply::ok(good_tail.clone())
                .with_status(206)
                .header("Content-Range", "bytes 5-11/12")
        } else {
            Reply::ok(good_full.clone())
        }
    })
    .await;
    let (manager, id) = crate::manager::fixture(temp.path());
    std::fs::write(save_dir.join(part_file_for(&id)), b"xxxxx").unwrap();
    let mut checkpoint = resume_checkpoint(&id, "resume-check.bin", Some(12));
    checkpoint[CHECKPOINT_KEY]["md5"] = json!(expected);
    prepare_task(&manager, &id, &save_dir, "resume-check.bin", checkpoint);
    let url = server.url.clone();
    let md5 = md5_hex(&good);
    let tel = RunTelemetry::new(1, 1, false);
    run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, move || {
        let url = url.clone();
        let md5 = md5.clone();
        async move { Ok(DownloadHandoff::new(url, Vec::new(), Some(12), Some(md5))) }
    })
    .await
    .unwrap();

    let task = manager.task(&id).unwrap();
    assert_eq!(std::fs::read(task.local_path.unwrap()).unwrap(), good);
    assert_eq!(server.requests.lock().unwrap().len(), 2);
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segmented_download_uses_ranges_and_verifies_the_assembled_file() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let body = Arc::new(
        (0..16 * 1024 * 1024)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let content = body.clone();
    let server = MockServer::start(5, move |_, request| ranged_reply(&content, request)).await;
    let (manager, id) = crate::manager::fixture(temp.path());
    manager
        .inner
        .core
        .call("settings.set", json!({"downloadSegments": 4}))
        .await
        .unwrap();
    prepare_task(&manager, &id, &save_dir, "segmented.bin", json!({}));
    let url = server.url.clone();
    let size = body.len() as u64;
    let md5 = md5_hex(body.as_slice());
    let tel = RunTelemetry::new(1, 4, false);
    run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, move || {
        let url = url.clone();
        let md5 = md5.clone();
        async move { Ok(DownloadHandoff::new(url, Vec::new(), Some(size), Some(md5))) }
    })
    .await
    .unwrap();

    let task = manager.task(&id).unwrap();
    assert_eq!(std::fs::read(task.local_path.unwrap()).unwrap(), *body);
    {
        let requests = server.requests.lock().unwrap();
        assert_eq!(requests.len(), 5, "one probe and four segment requests");
        assert!(requests
            .iter()
            .skip(1)
            .all(|request| request_range(request).is_some()));
    }
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn automatic_segments_collect_a_bounded_trial_after_the_single_stream_baseline() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let body = Arc::new(vec![b'a'; 16 * 1024 * 1024]);
    let content = body.clone();
    let server = MockServer::start(3, move |_, request| ranged_reply(&content, request)).await;
    let (manager, id) = crate::manager::fixture(temp.path());
    manager
        .inner
        .core
        .call("settings.set", json!({"downloadSegments": 0}))
        .await
        .unwrap();
    let host = crate::host_scheduler::host_key(&server.url);
    manager
        .inner
        .download_scheduler
        .record_bandwidth(&host, 1, 10_000_000);
    manager
        .inner
        .download_scheduler
        .record_bandwidth(&host, 1, 10_000_000);
    prepare_task(&manager, &id, &save_dir, "automatic.bin", json!({}));
    let url = server.url.clone();
    let size = body.len() as u64;
    let md5 = md5_hex(body.as_slice());
    let tel = RunTelemetry::new(1, 2, false);
    run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, move || {
        let url = url.clone();
        let md5 = md5.clone();
        async move { Ok(DownloadHandoff::new(url, Vec::new(), Some(size), Some(md5))) }
    })
    .await
    .unwrap();

    assert_eq!(
        std::fs::read(manager.task(&id).unwrap().local_path.unwrap()).unwrap(),
        *body
    );
    {
        let requests = server.requests.lock().unwrap();
        assert_eq!(requests.len(), 3, "one probe and two automatic segments");
    }
    server.finish().await;
}

#[tokio::test]
async fn segmentation_without_a_strong_validator_uses_a_single_stream() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let body = Arc::new(vec![b'v'; 16 * 1024 * 1024]);
    let content = body.clone();
    let server = MockServer::start(2, move |index, request| {
        if index == 0 {
            let mut reply = ranged_reply(&content, request);
            reply
                .headers
                .retain(|(name, _)| !name.eq_ignore_ascii_case("etag"));
            reply
        } else {
            Reply::shared(content.clone())
        }
    })
    .await;
    let (manager, id) = crate::manager::fixture(temp.path());
    manager
        .inner
        .core
        .call("settings.set", json!({"downloadSegments": 4}))
        .await
        .unwrap();
    prepare_task(&manager, &id, &save_dir, "no-validator.bin", json!({}));
    let url = server.url.clone();
    let size = body.len() as u64;
    let tel = RunTelemetry::new(1, 4, false);
    run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, move || {
        let url = url.clone();
        async move { Ok(DownloadHandoff::new(url, Vec::new(), Some(size), None)) }
    })
    .await
    .unwrap();

    let task = manager.task(&id).unwrap();
    assert_eq!(std::fs::read(task.local_path.unwrap()).unwrap(), *body);
    assert_eq!(server.requests.lock().unwrap().len(), 2);
    server.finish().await;
}

#[tokio::test]
async fn a_small_file_probe_does_not_poison_the_host_range_cache() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let body = b"small";
    let reply_body = body.to_vec();
    let server = MockServer::start(2, move |index, _| {
        if index == 0 {
            Reply::ok(vec![body[0]])
                .with_status(206)
                .header("Content-Range", "bytes 0-0/5")
        } else {
            Reply::ok(reply_body.clone())
        }
    })
    .await;
    let (manager, id) = crate::manager::fixture(temp.path());
    manager
        .inner
        .core
        .call("settings.set", json!({"downloadSegments": 0}))
        .await
        .unwrap();
    prepare_task(&manager, &id, &save_dir, "small.bin", json!({}));
    let url = server.url.clone();
    let host = crate::host_scheduler::host_key(&url);
    let tel = RunTelemetry::new(1, 1, false);
    run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, move || {
        let url = url.clone();
        async move { Ok(DownloadHandoff::new(url, Vec::new(), Some(5), None)) }
    })
    .await
    .unwrap();

    assert_eq!(
        std::fs::read(manager.task(&id).unwrap().local_path.unwrap()).unwrap(),
        body
    );
    assert_ne!(
        manager.inner.download_scheduler.range_support(&host),
        Some(false)
    );
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resumed_small_file_discards_incompatible_segment_state() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let old_total = 16 * 1024 * 1024u64;
    let body = b"small".to_vec();
    let content = body.clone();
    let server = MockServer::start(2, move |index, _| {
        if index == 0 {
            Reply::ok(vec![content[0]])
                .with_status(206)
                .header("Content-Range", "bytes 0-0/5")
                .header("ETag", "\"fixture-v1\"")
        } else {
            Reply::ok(content.clone()).header("ETag", "\"fixture-v1\"")
        }
    })
    .await;
    let (manager, id) = crate::manager::fixture(temp.path());
    manager
        .inner
        .core
        .call("settings.set", json!({"downloadSegments": 4}))
        .await
        .unwrap();
    let mut checkpoint = resume_checkpoint(&id, "shrunk.bin", Some(old_total));
    checkpoint[CHECKPOINT_KEY]["segments"] = Value::Array(
        make_segments(old_total, 4)
            .iter()
            .map(|segment| {
                json!({
                    "start": segment.start,
                    "end": segment.end,
                    "written": segment.written,
                    "done": segment.done
                })
            })
            .collect(),
    );
    prepare_task(&manager, &id, &save_dir, "shrunk.bin", checkpoint);
    let part = save_dir.join(part_file_for(&id));
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&part)
        .unwrap();
    file.set_len(old_total).unwrap();
    drop(file);

    let url = server.url.clone();
    let tel = RunTelemetry::new(1, 4, false);
    run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, move || {
        let url = url.clone();
        async move { Ok(DownloadHandoff::new(url, Vec::new(), Some(5), None)) }
    })
    .await
    .unwrap();

    let task = manager.task(&id).unwrap();
    assert_eq!(std::fs::read(task.local_path.unwrap()).unwrap(), body);
    server.finish().await;
}

#[tokio::test]
async fn segmented_download_falls_back_when_range_is_not_supported() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let body = vec![b'f'; 16 * 1024 * 1024];
    let content = body.clone();
    let server = MockServer::start(2, move |_, _| Reply::ok(content.clone())).await;
    let (manager, id) = crate::manager::fixture(temp.path());
    manager
        .inner
        .core
        .call("settings.set", json!({"downloadSegments": 4}))
        .await
        .unwrap();
    prepare_task(&manager, &id, &save_dir, "fallback.bin", json!({}));
    let url = server.url.clone();
    let size = body.len() as u64;
    let tel = RunTelemetry::new(1, 4, false);
    run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, move || {
        let url = url.clone();
        async move { Ok(DownloadHandoff::new(url, Vec::new(), Some(size), None)) }
    })
    .await
    .unwrap();

    let task = manager.task(&id).unwrap();
    let bytes = std::fs::read(task.local_path.unwrap()).unwrap();
    assert_eq!(bytes.len(), body.len());
    assert!(bytes.iter().all(|byte| *byte == b'f'));
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segmented_download_resumes_from_persisted_segment_lengths() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let body = Arc::new(
        (0..16 * 1024 * 1024)
            .map(|index| ((index * 7) % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let content = body.clone();
    let server = MockServer::start(5, move |_, request| ranged_reply(&content, request)).await;
    let (manager, id) = crate::manager::fixture(temp.path());
    manager
        .inner
        .core
        .call("settings.set", json!({"downloadSegments": 4}))
        .await
        .unwrap();
    let mut segments = make_segments(body.len() as u64, 4);
    let resumed_bytes = 1024 * 1024u64;
    segments[0].written = resumed_bytes;
    let encoded_segments = Value::Array(
        segments
            .iter()
            .map(|segment| {
                json!({
                    "start": segment.start,
                    "end": segment.end,
                    "written": segment.written,
                    "done": segment.done
                })
            })
            .collect(),
    );
    let mut checkpoint = resume_checkpoint(&id, "resume-segments.bin", Some(body.len() as u64));
    checkpoint[CHECKPOINT_KEY]["segments"] = encoded_segments;
    let md5 = md5_hex(body.as_slice());
    checkpoint[CHECKPOINT_KEY]["md5"] = json!(md5.clone());
    prepare_task(&manager, &id, &save_dir, "resume-segments.bin", checkpoint);
    let part = save_dir.join(part_file_for(&id));
    let mut existing = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .read(true)
        .write(true)
        .open(&part)
        .unwrap();
    existing.set_len(body.len() as u64).unwrap();
    use std::io::{Seek, SeekFrom, Write};
    existing.seek(SeekFrom::Start(0)).unwrap();
    existing.write_all(&body[..resumed_bytes as usize]).unwrap();
    existing.flush().unwrap();
    drop(existing);
    let url = server.url.clone();
    let size = body.len() as u64;
    let md5 = md5.clone();
    let tel = RunTelemetry::new(1, 4, false);
    run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, move || {
        let url = url.clone();
        let md5 = md5.clone();
        async move { Ok(DownloadHandoff::new(url, Vec::new(), Some(size), Some(md5))) }
    })
    .await
    .unwrap();

    let task = manager.task(&id).unwrap();
    assert_eq!(std::fs::read(task.local_path.unwrap()).unwrap(), *body);
    {
        let requests = server.requests.lock().unwrap();
        assert!(requests
            .iter()
            .skip(1)
            .filter_map(|request| request_range(request))
            .any(|(start, _)| start == resumed_bytes));
    }
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segmented_resume_discards_progress_when_the_partial_file_is_missing() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let body = Arc::new(
        (0..16 * 1024 * 1024)
            .map(|index| ((index * 5) % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let content = body.clone();
    let server = MockServer::start(5, move |_, request| ranged_reply(&content, request)).await;
    let (manager, id) = crate::manager::fixture(temp.path());
    manager
        .inner
        .core
        .call("settings.set", json!({"downloadSegments": 4}))
        .await
        .unwrap();
    let mut segments = make_segments(body.len() as u64, 4);
    segments[0].written = segments[0].end - segments[0].start + 1;
    segments[0].done = true;
    let mut checkpoint = resume_checkpoint(&id, "missing-partial.bin", Some(body.len() as u64));
    checkpoint[CHECKPOINT_KEY]["segments"] = Value::Array(
        segments
            .iter()
            .map(|segment| {
                json!({
                    "start": segment.start,
                    "end": segment.end,
                    "written": segment.written,
                    "done": segment.done
                })
            })
            .collect(),
    );
    checkpoint[CHECKPOINT_KEY]["md5"] = json!(md5_hex(body.as_slice()));
    prepare_task(&manager, &id, &save_dir, "missing-partial.bin", checkpoint);

    let url = server.url.clone();
    let size = body.len() as u64;
    let md5 = md5_hex(body.as_slice());
    let tel = RunTelemetry::new(1, 4, false);
    run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, move || {
        let url = url.clone();
        let md5 = md5.clone();
        async move { Ok(DownloadHandoff::new(url, Vec::new(), Some(size), Some(md5))) }
    })
    .await
    .unwrap();

    let task = manager.task(&id).unwrap();
    assert_eq!(std::fs::read(task.local_path.unwrap()).unwrap(), *body);
    let ranges: Vec<_> = server
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter_map(|request| request_range(request))
        .collect();
    assert_eq!(ranges.len(), 5);
    assert!(ranges.iter().any(|(start, end)| *start == 0 && *end > 0));
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segmented_source_change_resets_progress_and_falls_back_to_one_complete_stream() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let old_body = Arc::new(vec![b'O'; 16 * 1024 * 1024]);
    let new_body = Arc::new(vec![b'N'; 16 * 1024 * 1024]);
    let old_content = old_body.clone();
    let new_content = new_body.clone();
    let server = MockServer::start(6, move |index, request| {
        if index <= 4 {
            let reply = ranged_reply(&old_content, request);
            if index == 0 {
                reply.header("ETag", "\"version-1\"")
            } else {
                reply.header("ETag", "\"version-2\"")
            }
        } else {
            Reply::ok(new_content.as_ref().clone()).header("ETag", "\"version-2\"")
        }
    })
    .await;
    let (manager, id) = crate::manager::fixture(temp.path());
    manager
        .inner
        .core
        .call("settings.set", json!({"downloadSegments": 4}))
        .await
        .unwrap();
    prepare_task(&manager, &id, &save_dir, "source-changed.bin", json!({}));

    let url = server.url.clone();
    let size = old_body.len() as u64;
    let tel = RunTelemetry::new(1, 4, false);
    run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, move || {
        let url = url.clone();
        async move { Ok(DownloadHandoff::new(url, Vec::new(), Some(size), None)) }
    })
    .await
    .unwrap();

    let task = manager.task(&id).unwrap();
    assert_eq!(std::fs::read(task.local_path.unwrap()).unwrap(), *new_body);
    assert_eq!(server.requests.lock().unwrap().len(), 6);
    server.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn segmented_checksum_failure_reassembles_from_a_clean_slate() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let body = Arc::new(
        (0..16 * 1024 * 1024)
            .map(|index| ((index * 13) % 251) as u8)
            .collect::<Vec<_>>(),
    );
    let content = body.clone();
    let server = MockServer::start(9, move |index, request| {
        let mut reply = ranged_reply(&content, request);
        if (1..=4).contains(&index) {
            reply.body[0] ^= 0xff;
        }
        reply
    })
    .await;
    let (manager, id) = crate::manager::fixture(temp.path());
    manager
        .inner
        .core
        .call("settings.set", json!({"downloadSegments": 4}))
        .await
        .unwrap();
    prepare_task(&manager, &id, &save_dir, "checksum-segments.bin", json!({}));
    let url = server.url.clone();
    let size = body.len() as u64;
    let md5 = md5_hex(body.as_slice());
    let tel = RunTelemetry::new(1, 4, false);
    run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, move || {
        let url = url.clone();
        let md5 = md5.clone();
        async move { Ok(DownloadHandoff::new(url, Vec::new(), Some(size), Some(md5))) }
    })
    .await
    .unwrap();

    let task = manager.task(&id).unwrap();
    assert_eq!(std::fs::read(task.local_path.unwrap()).unwrap(), *body);
    assert_eq!(server.requests.lock().unwrap().len(), 9);
    server.finish().await;
}

#[tokio::test]
async fn insecure_download_never_forwards_an_injected_cookie() {
    let target = MockServer::start(1, |_, request| {
        assert!(!request.to_ascii_lowercase().contains("\r\ncookie:"));
        Reply::ok(b"redirected".to_vec())
    })
    .await;
    let redirect_url = target.url.clone();
    let source = MockServer::start(1, move |_, request| {
        assert!(!request.to_ascii_lowercase().contains("\r\ncookie:"));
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
            Ok(DownloadHandoff::new(
                url,
                vec![("Cookie".into(), "fixture=secret".into())],
                None,
                None,
            ))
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
async fn remote_plaintext_handoff_and_redirect_are_rejected_before_contact() {
    let temp = tempfile::tempdir().unwrap();
    let (manager, _) = crate::manager::fixture(temp.path());
    let client = make_client(true).unwrap();
    let token = CancellationToken::new();

    let initial = send_with_redirects(
        &manager,
        &client,
        &handoff("http://example.invalid/file".into()),
        &[],
        None,
        None,
        &token,
    )
    .await;
    match initial {
        FetchResult::Retry(error) => assert_eq!(error.code, "DOWNLOAD_HANDSHAKE"),
        _ => panic!("remote plaintext handoff must be rejected"),
    }

    let source = MockServer::start(1, |_, _| {
        Reply::status(302).header("Location", "http://example.invalid/file")
    })
    .await;
    let redirect = send_with_redirects(
        &manager,
        &client,
        &handoff(source.url.clone()),
        &[],
        None,
        None,
        &token,
    )
    .await;
    match redirect {
        FetchResult::Retry(error) => assert_eq!(error.code, "DOWNLOAD_REDIRECT"),
        _ => panic!("remote plaintext redirect must be rejected"),
    }
    source.finish().await;
}

#[tokio::test]
async fn real_manager_worker_completes_the_core_handoff_flow() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let body = b"scheduled native download".to_vec();
    let body_size = body.len();
    let expected_md5 = md5_hex(&body);
    let file = MockServer::start(1, move |_, request| {
        assert!(request.starts_with("GET /file "));
        Reply::ok(body.clone()).paused(4, Duration::from_millis(120))
    })
    .await;
    let download_url = file.url.clone();
    let api_body = json!({
        "status": 200,
        "code": 0,
        "data": [{
            "download_url": download_url,
            "size": body_size.to_string(),
            "md5": expected_md5,
        }]
    })
    .to_string();
    let api = MockServer::start(1, move |_, request| {
        assert!(request.starts_with("POST /1/clouddrive/file/download "));
        Reply::ok(api_body.clone().into_bytes()).header("Content-Type", "application/json")
    })
    .await;
    let core = quark_core::Core::open_no_proxy(temp.path().join("profile")).unwrap();
    core.replace_cookies(json!([{
        "name": "fixture",
        "value": "synthetic",
        "domain": "quark.cn"
    }]))
    .unwrap();
    let manager = TransferManager::open(core).unwrap();
    manager.set_download_handoff_base(Some(api.url.clone()));

    let ids = manager
        .call(
            "transfer.download",
            json!({
                "fids": ["fid-e2e"],
                "localDir": save_dir,
                "names": ["scheduled.bin"],
                "sizes": [body_size]
            }),
        )
        .await
        .unwrap();
    let id = ids[0].as_str().unwrap();
    let mut finished = false;
    let mut saw_downloading_phase = false;
    for _ in 0..500 {
        let task = manager.task(id).unwrap();
        saw_downloading_phase |= task.phase.as_deref() == Some("downloading");
        if task.status == "done" {
            assert_eq!(task.phase, None);
            assert!(task.local_path.is_some());
            finished = true;
            break;
        }
        if task.status == "error" {
            panic!("scheduled download failed: {:?}", task.error);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(finished, "scheduled download did not finish");
    assert!(saw_downloading_phase, "worker phase was not published");
    assert_eq!(
        std::fs::read(manager.task(id).unwrap().local_path.unwrap()).unwrap(),
        b"scheduled native download"
    );
    api.finish().await;
    file.finish().await;
}

async fn benchmark_concurrency(concurrency: usize, body_mib: usize) -> (Duration, u64) {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let body = Arc::new(vec![b'x'; body_mib * 1024 * 1024]);
    let body_size = body.len() as u64;
    let md5 = md5_hex(body.as_slice());
    let mut files = Vec::new();
    for index in 0..concurrency {
        let content = body.clone();
        files.push(
            MockServer::start(1, move |_, _| {
                let _ = index;
                Reply::shared(content.clone())
            })
            .await,
        );
    }
    let urls: Vec<String> = files.iter().map(|server| server.url.clone()).collect();
    let api_index = Arc::new(AtomicUsize::new(0));
    let api_seen = api_index.clone();
    let api = MockServer::start(concurrency, move |_, _| {
        let index = api_seen.fetch_add(1, Ordering::SeqCst);
        let payload = json!({
            "status": 200,
            "code": 0,
            "data": [{
                "download_url": urls[index].clone(),
                "size": body_size.to_string(),
                "md5": md5.clone(),
            }]
        });
        Reply::ok(payload.to_string().into_bytes()).header("Content-Type", "application/json")
    })
    .await;
    let core = quark_core::Core::open_no_proxy(temp.path().join("profile")).unwrap();
    core.replace_cookies(json!([{
        "name": "fixture",
        "value": "synthetic",
        "domain": "quark.cn"
    }]))
    .unwrap();
    let manager = TransferManager::open(core).unwrap();
    manager.set_download_handoff_base(Some(api.url.clone()));
    manager
        .inner
        .core
        .call("settings.set", json!({"downloadConcurrency": concurrency}))
        .await
        .unwrap();
    let fids: Vec<String> = (0..concurrency)
        .map(|index| format!("bench-{index}"))
        .collect();
    let names: Vec<String> = (0..concurrency)
        .map(|index| format!("bench-{index}.bin"))
        .collect();
    let sizes = vec![body_size; concurrency];
    let started = Instant::now();
    let ids = manager
        .call(
            "transfer.download",
            json!({
                "fids": fids,
                "localDir": save_dir,
                "names": names,
                "sizes": sizes
            }),
        )
        .await
        .unwrap();
    let ids = ids.as_array().unwrap();
    loop {
        let tasks: Vec<_> = ids
            .iter()
            .map(|id| manager.task(id.as_str().unwrap()).unwrap())
            .collect();
        if tasks.iter().any(|task| task.status == "error") {
            panic!("benchmark task failed");
        }
        if tasks.iter().all(|task| task.status == "done") {
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(60));
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let elapsed = started.elapsed();
    api.finish().await;
    for server in files {
        server.finish().await;
    }
    (elapsed, body_size * concurrency as u64)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "local performance baseline; run explicitly with --ignored"]
async fn benchmark_local_download_concurrency() {
    let body_mib = std::env::var("QDL_BENCH_MIB")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(16)
        .clamp(1, 1024);
    let repeat = std::env::var("QDL_BENCH_REPEAT")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(1)
        .clamp(1, 20);
    let selected = std::env::var("QDL_BENCH_CONCURRENCY")
        .ok()
        .and_then(|value| value.parse::<usize>().ok());
    let levels: Vec<usize> = selected
        .map(|value| vec![value.clamp(1, 8)])
        .unwrap_or_else(|| vec![1, 2, 4]);
    for concurrency in levels {
        for run in 0..repeat {
            let (elapsed, bytes) = benchmark_concurrency(concurrency, body_mib).await;
            let mib_s = bytes as f64 / 1024.0 / 1024.0 / elapsed.as_secs_f64();
            eprintln!(
                    "download-bench run={run} concurrency={concurrency} bytes={bytes} elapsedMs={} throughputMiB/s={mib_s:.1}",
                    elapsed.as_millis()
                );
        }
    }
}

#[tokio::test]
async fn legacy_external_backend_checkpoint_is_ignored_without_touching_its_files() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let legacy_partial = save_dir.join("legacy.bin.aria2");
    std::fs::write(&legacy_partial, b"external backend data").unwrap();
    let server = MockServer::start(1, |_, _| Reply::ok(b"native body".to_vec())).await;
    let (manager, id) = crate::manager::fixture(temp.path());
    prepare_task(
        &manager,
        &id,
        &save_dir,
        "legacy.bin",
        json!({
            "motrixTaskId": "old-task",
            "motrixIdempotencyKey": "old-key"
        }),
    );

    download(&manager, &id, CancellationToken::new(), server.url.clone())
        .await
        .unwrap();

    assert_eq!(
        std::fs::read(&legacy_partial).unwrap(),
        b"external backend data"
    );
    assert_eq!(
        std::fs::read(manager.task(&id).unwrap().local_path.unwrap()).unwrap(),
        b"native body"
    );
    server.finish().await;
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

#[test]
fn hard_link_creation_is_the_publication_commit_point() {
    let temp = tempfile::tempdir().unwrap();
    let part = temp.path().join("owned.part");
    let final_path = temp.path().join("published.bin");
    std::fs::write(&part, b"complete").unwrap();

    assert!(matches!(
        publish_exact_noclobber(&part, &final_path).unwrap(),
        PublishResult::Published
    ));
    assert!(part.exists());
    assert!(final_path.exists());
    assert!(same_file::is_same_file(&part, &final_path).unwrap());
}

#[tokio::test]
async fn publishing_recovery_recognizes_the_committed_hard_link() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let (manager, id) = crate::manager::fixture(temp.path());
    let body = b"already published";
    let part = save_dir.join(part_file_for(&id));
    let final_path = save_dir.join("recovered.bin");
    std::fs::write(&part, body).unwrap();
    std::fs::hard_link(&part, &final_path).unwrap();
    let mut checkpoint = resume_checkpoint(&id, "recovered.bin", Some(body.len() as u64));
    checkpoint[CHECKPOINT_KEY]["publishing"] = json!(true);
    prepare_task(&manager, &id, &save_dir, "recovered.bin", checkpoint);
    let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen = called.clone();
    let tel = RunTelemetry::new(1, 1, false);

    run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, move || {
        seen.store(true, Ordering::SeqCst);
        async { Ok(handoff("http://127.0.0.1:9/file".into())) }
    })
    .await
    .unwrap();

    assert!(!called.load(Ordering::SeqCst));
    let task = manager.task(&id).unwrap();
    assert_eq!(task.status, "done");
    assert_eq!(
        task.local_path.as_deref(),
        Some(final_path.to_string_lossy().as_ref())
    );
    assert!(part.exists());
    assert!(same_file::is_same_file(&part, &final_path).unwrap());
}

#[tokio::test]
async fn publishing_recovery_does_not_override_cancellation() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let (manager, id) = crate::manager::fixture(temp.path());
    let body = b"already published";
    let part = save_dir.join(part_file_for(&id));
    let final_path = save_dir.join("recovered.bin");
    std::fs::write(&part, body).unwrap();
    std::fs::hard_link(&part, &final_path).unwrap();
    let mut checkpoint = resume_checkpoint(&id, "recovered.bin", Some(body.len() as u64));
    checkpoint[CHECKPOINT_KEY]["publishing"] = json!(true);
    prepare_task(&manager, &id, &save_dir, "recovered.bin", checkpoint);
    manager
        .update(&id, |task| task.status = "canceled".into(), true)
        .unwrap();
    let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen = called.clone();
    let tel = RunTelemetry::new(1, 1, false);

    let error =
        run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, move || {
            seen.store(true, Ordering::SeqCst);
            async { Ok(handoff("http://127.0.0.1:9/file".into())) }
        })
        .await
        .unwrap_err();

    assert_eq!(error.code, "ABORTED");
    assert!(!called.load(Ordering::SeqCst));
    let task = manager.task(&id).unwrap();
    assert_eq!(task.status, "canceled");
    assert!(task.local_path.is_none());
    assert!(same_file::is_same_file(&part, &final_path).unwrap());
}

#[cfg(unix)]
#[tokio::test]
async fn publishing_recovery_rejects_a_symlink_at_the_final_name() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let (manager, id) = crate::manager::fixture(temp.path());
    let body = b"already published";
    let part = save_dir.join(part_file_for(&id));
    let final_path = save_dir.join("recovered.bin");
    std::fs::write(&part, body).unwrap();
    std::os::unix::fs::symlink(&part, &final_path).unwrap();
    let mut checkpoint = resume_checkpoint(&id, "recovered.bin", Some(body.len() as u64));
    checkpoint[CHECKPOINT_KEY]["publishing"] = json!(true);
    prepare_task(&manager, &id, &save_dir, "recovered.bin", checkpoint);
    let called = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen = called.clone();
    let tel = RunTelemetry::new(1, 1, false);

    run_download_with_handoff(&manager, &id, &CancellationToken::new(), &tel, move || {
        seen.store(true, Ordering::SeqCst);
        async { Ok(handoff("http://127.0.0.1:9/file".into())) }
    })
    .await
    .unwrap();

    assert!(!called.load(Ordering::SeqCst));
    assert_eq!(
        std::fs::read(manager.task(&id).unwrap().local_path.unwrap()).unwrap(),
        body
    );
    assert!(std::fs::symlink_metadata(&final_path)
        .unwrap()
        .file_type()
        .is_symlink());
}

#[tokio::test]
async fn pause_blocks_publication_at_the_control_commit_boundary() {
    let temp = tempfile::tempdir().unwrap();
    let save_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let (manager, id) = crate::manager::fixture(temp.path());
    prepare_task(&manager, &id, &save_dir, "paused.bin", json!({}));
    manager
        .update(&id, |task| task.status = "paused".into(), false)
        .unwrap();
    let part = save_dir.join(part_file_for(&id));
    std::fs::write(&part, b"complete").unwrap();
    let mut state = ResumeState {
        part_file: part_file_for(&id),
        final_file: "paused.bin".into(),
        total: Some(8),
        etag: None,
        last_modified: None,
        md5: None,
        resume_from: 0,
        segments: Vec::new(),
        publishing: false,
    };
    let tel = RunTelemetry::new(1, 1, false);
    let error = publish_completed(
        &manager,
        &manager.task(&id).unwrap(),
        &CancellationToken::new(),
        &mut state,
        &save_dir,
        &part,
        &tel,
    )
    .await
    .unwrap_err();

    assert_eq!(error.code, "ABORTED");
    assert!(!save_dir.join("paused.bin").exists());
}

#[tokio::test]
async fn resumed_verification_continues_from_the_checked_prefix() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("resumed-verify.bin");
    let body: Vec<u8> = (0..2 * 1024 * 1024)
        .map(|index| (index % 251) as u8)
        .collect();
    std::fs::write(&path, &body).unwrap();
    let (manager, id) = crate::manager::fixture(temp.path());
    let telemetry = RunTelemetry::new(1, 1, false);
    let prefix_len = body.len() / 2;
    let mut full = Md5::new();
    full.update(&body);
    let mut prefix = Md5::new();
    prefix.update(&body[..prefix_len]);
    let matched = verify_partial_md5_from(
        &manager,
        &id,
        &telemetry,
        path,
        hex::encode(full.finalize()),
        CancellationToken::new(),
        Some((prefix, prefix_len as u64)),
    )
    .await
    .unwrap();
    assert!(matched);
    let snapshot = manager.task_status(&id).unwrap();
    assert!(snapshot.get("verifyTotal").is_none());
}

#[tokio::test]
async fn prefix_scan_honours_cancellation() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("cancelled-prefix.bin");
    std::fs::write(&path, vec![7u8; 1024 * 1024]).unwrap();
    let (manager, id) = crate::manager::fixture(temp.path());
    let token = CancellationToken::new();
    token.cancel();
    let scan = PrefixScan::start(
        manager.clone(),
        id.clone(),
        path,
        1024 * 1024,
        1024 * 1024,
        token.clone(),
    );
    let error = scan.finish(&token).await.unwrap_err();
    assert_eq!(error.code, "ABORTED");
    let snapshot = manager.task_status(&id).unwrap();
    assert!(snapshot.get("verifyTotal").is_none());
}

#[tokio::test]
async fn dropping_a_prefix_scan_cancels_its_child_token() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("dropped-prefix.bin");
    std::fs::write(&path, b"prefix").unwrap();
    let (manager, id) = crate::manager::fixture(temp.path());
    let token = CancellationToken::new();
    let scan = PrefixScan::start(manager, id, path, 6, 6, token);
    let child = scan.token.clone();

    drop(scan);

    assert!(child.is_cancelled());
}

#[test]
#[ignore = "large synthetic resume-verification benchmark; run explicitly with --ignored"]
fn benchmark_resume_verification_large_file() {
    use std::io::{Seek, SeekFrom, Write};

    let mib = std::env::var("QDL_BENCH_VERIFY_MIB")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(4096)
        .clamp(64, 16384);
    let total = mib * 1024 * 1024;
    let prefix = total.saturating_mul(3) / 4;
    let chunk = vec![0u8; 1024 * 1024];
    let mut digest = Md5::new();
    let mut remaining = total;
    while remaining > 0 {
        let count = usize::try_from(remaining.min(chunk.len() as u64)).unwrap_or(chunk.len());
        digest.update(&chunk[..count]);
        remaining -= count as u64;
    }
    let expected = hex::encode(digest.finalize());

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let baseline_dir = tempfile::tempdir().unwrap();
    let baseline_path = baseline_dir.path().join("verify-full.bin");
    let baseline_file = std::fs::File::create(&baseline_path).unwrap();
    baseline_file.set_len(total).unwrap();
    let (baseline_manager, baseline_id) = crate::manager::fixture(baseline_dir.path());
    let baseline_tel = RunTelemetry::new(1, 1, false);
    let baseline_started = std::time::Instant::now();
    assert!(runtime
        .block_on(verify_partial_md5(
            &baseline_manager,
            &baseline_id,
            &baseline_tel,
            baseline_path,
            expected.clone(),
            CancellationToken::new(),
        ))
        .unwrap());
    let baseline_ms = baseline_started.elapsed().as_millis() as u64;

    let overlap_dir = tempfile::tempdir().unwrap();
    let overlap_path = overlap_dir.path().join("verify-overlap.bin");
    let overlap_file = std::fs::File::create(&overlap_path).unwrap();
    overlap_file.set_len(total).unwrap();
    let (overlap_manager, overlap_id) = crate::manager::fixture(overlap_dir.path());
    let overlap_tel = RunTelemetry::new(1, 1, false);
    let overlap_started = std::time::Instant::now();
    runtime.block_on(async {
        let token = CancellationToken::new();
        let scan = PrefixScan::start(
            overlap_manager.clone(),
            overlap_id.clone(),
            overlap_path.clone(),
            total,
            prefix,
            token.clone(),
        );
        let writer_path = overlap_path.clone();
        let write_bytes = total - prefix;
        let writer = tokio::task::spawn_blocking(move || {
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .open(writer_path)
                .unwrap();
            file.seek(SeekFrom::Start(prefix)).unwrap();
            let mut left = write_bytes;
            while left > 0 {
                let count = usize::try_from(left.min(chunk.len() as u64)).unwrap_or(chunk.len());
                file.write_all(&chunk[..count]).unwrap();
                left -= count as u64;
            }
        });
        let (prefix_hasher, prefix_bytes) = scan.finish(&token).await.unwrap().unwrap();
        writer.await.unwrap();
        assert!(verify_partial_md5_from(
            &overlap_manager,
            &overlap_id,
            &overlap_tel,
            overlap_path,
            expected,
            token,
            Some((prefix_hasher, prefix_bytes)),
        )
        .await
        .unwrap());
    });
    let overlapped_ms = overlap_started.elapsed().as_millis() as u64;
    println!(
        "RESUME_VERIFY_BENCH {}",
        json!({
            "fileMiB": mib,
            "baselineFullScanMs": baseline_ms,
            "overlappedPrefixAndWriteMs": overlapped_ms,
            "verifiedBytes": total,
            "fullAlgorithm": "md5"
        })
    );
}
