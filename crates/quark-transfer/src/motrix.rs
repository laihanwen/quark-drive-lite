//! Experimental Motrix 2 download backend (MDXP over loopback HTTP).

use crate::manager::{err, Result, RunTelemetry, Task, TransferManager};
use serde_json::{json, Value};
use std::{
    env, fs,
    future::Future,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio_util::sync::CancellationToken;

const POLL_INTERVAL: Duration = Duration::from_millis(600);

pub(crate) fn is_motrix_task(task: &Task) -> bool {
    task.kind == "download"
}

struct MotrixClient {
    base_url: String,
    token: String,
    client: reqwest::Client,
    version: Option<String>,
}

impl MotrixClient {
    fn discover() -> Result<Self> {
        let root = motrix_user_data_dir()?;
        Self::from_endpoint_file(&root.join("bridge").join("endpoint.json"))
    }

    fn from_endpoint_file(path: &Path) -> Result<Self> {
        let metadata = fs::symlink_metadata(path)
            .map_err(|_| err("MOTRIX_NOT_FOUND", "未发现正在运行的 Motrix 2"))?;
        if !metadata.is_file() || metadata.file_type().is_symlink() || metadata.len() > 32 * 1024 {
            return Err(err("MOTRIX_NOT_FOUND", "Motrix 桥接信息无效"));
        }
        let value: Value = serde_json::from_slice(
            &fs::read(path).map_err(|_| err("MOTRIX_NOT_FOUND", "无法读取 Motrix 桥接信息"))?,
        )
        .map_err(|_| err("MOTRIX_NOT_FOUND", "Motrix 桥接信息损坏"))?;
        let port = value["port"]
            .as_u64()
            .filter(|port| (1..=65535).contains(port))
            .ok_or_else(|| err("MOTRIX_NOT_FOUND", "Motrix 桥接端口无效"))?;
        let token = value["localToken"]
            .as_str()
            .filter(|token| !token.is_empty())
            .ok_or_else(|| err("MOTRIX_NOT_FOUND", "Motrix 本机访问令牌缺失"))?;
        let version = value["version"]
            .as_str()
            .filter(|version| !version.is_empty() && version.len() <= 64)
            .map(str::to_owned);
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|_| err("MOTRIX_UNAVAILABLE", "无法初始化 Motrix 连接"))?;
        Ok(Self {
            base_url: format!("http://127.0.0.1:{port}"),
            token: token.to_owned(),
            client,
            version,
        })
    }

    async fn probe(&self) -> Result<()> {
        let response = self
            .client
            .post(format!("{}/mdxp", self.base_url))
            .bearer_auth(&self.token)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "task/get",
                "params": {"taskId": "qdl-status-probe-does-not-exist"},
            }))
            .send()
            .await
            .map_err(|_| err("MOTRIX_UNAVAILABLE", "无法连接本机 Motrix"))?;
        let status = response.status();
        if matches!(
            status,
            reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
        ) {
            return Err(err("MOTRIX_AUTH", "Motrix 本机桥接认证失败"));
        }
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err(err(
                "MOTRIX_UNSUPPORTED",
                "当前 Motrix 不支持 MDXP 桥接，请升级 Motrix",
            ));
        }
        if !status.is_success() {
            return Err(err("MOTRIX_RPC", "Motrix 桥接返回异常状态"));
        }
        let envelope: Value = response
            .json()
            .await
            .map_err(|_| err("MOTRIX_PROTOCOL", "Motrix 返回了无效响应"))?;
        if envelope.get("result").is_none()
            && envelope
                .get("error")
                .and_then(|error| error.get("code"))
                .and_then(Value::as_i64)
                == Some(-32601)
        {
            return Err(err(
                "MOTRIX_UNSUPPORTED",
                "当前 Motrix 不支持 MDXP task/get，请升级 Motrix",
            ));
        }
        if envelope.get("result").is_none() && envelope.get("error").is_none() {
            return Err(err("MOTRIX_PROTOCOL", "Motrix 返回了无效响应"));
        }
        Ok(())
    }

    async fn rpc(&self, method: &str, params: Value) -> Result<Value> {
        let response = self
            .client
            .post(format!("{}/mdxp", self.base_url))
            .bearer_auth(&self.token)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": method,
                "params": params,
            }))
            .send()
            .await
            .map_err(|_| err("MOTRIX_UNAVAILABLE", "无法连接本机 Motrix"))?;
        let status = response.status();
        if matches!(
            status,
            reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
        ) {
            return Err(err("MOTRIX_AUTH", "Motrix 本机桥接认证失败"));
        }
        if status == reqwest::StatusCode::NOT_FOUND {
            return Err(err(
                "MOTRIX_UNSUPPORTED",
                format!("当前 Motrix 不支持 MDXP 方法 {method}，请升级 Motrix"),
            ));
        }
        if !status.is_success() {
            return Err(err("MOTRIX_RPC", "Motrix 桥接返回异常状态"));
        }
        let envelope: Value = response
            .json()
            .await
            .map_err(|_| err("MOTRIX_PROTOCOL", "Motrix 返回了无效响应"))?;
        if let Some(error) = envelope.get("error").filter(|error| !error.is_null()) {
            let code = error["code"].as_i64().unwrap_or_default();
            return Err(err(
                if code == -32601 {
                    "MOTRIX_UNSUPPORTED"
                } else {
                    "MOTRIX_RPC"
                },
                format!("Motrix 拒绝了 {method} 请求（{code}）"),
            ));
        }
        Ok(envelope.get("result").cloned().unwrap_or(Value::Null))
    }

    async fn download_add(&self, params: Value) -> Result<Value> {
        self.rpc("download/add", params).await
    }

    async fn task_get(&self, task_id: &str) -> Result<Option<Value>> {
        let result = self.rpc("task/get", json!({"taskId": task_id})).await?;
        Ok(result.get("task").filter(|task| !task.is_null()).cloned())
    }

    async fn task_pause(&self, task_id: &str) -> Result<()> {
        self.rpc("task/pause", json!({"taskId": task_id}))
            .await
            .map(|_| ())
    }

    async fn task_resume(&self, task_id: &str) -> Result<()> {
        self.rpc("task/resume", json!({"taskId": task_id}))
            .await
            .map(|_| ())
    }

    async fn task_remove(&self, task_id: &str, delete_files: bool) -> Result<()> {
        self.rpc(
            "task/remove",
            json!({"taskId": task_id, "deleteFiles": delete_files}),
        )
        .await
        .map(|_| ())
    }
}

pub(crate) async fn status() -> Value {
    let checked_at = crate::manager::now();
    let client = match MotrixClient::discover() {
        Ok(client) => client,
        Err(error) => {
            return json!({
                "available": false,
                "state": "unavailable",
                "code": error.code,
                "message": error.message,
                "endpoint": null,
                "version": null,
                "checkedAt": checked_at,
            });
        }
    };
    let endpoint = client.base_url.clone();
    let version = client.version.clone();
    match client.probe().await {
        Ok(()) => json!({
            "available": true,
            "state": "ready",
            "code": "",
            "message": "Motrix 2 已连接，可以接收下载任务",
            "endpoint": endpoint,
            "version": version,
            "checkedAt": checked_at,
        }),
        Err(error) => json!({
            "available": false,
            "state": "unavailable",
            "code": error.code,
            "message": error.message,
            "endpoint": endpoint,
            "version": version,
            "checkedAt": checked_at,
        }),
    }
}

fn motrix_user_data_dir() -> Result<PathBuf> {
    if let Some(path) = env::var_os("QDL_MOTRIX_USER_DATA_DIR").filter(|path| !path.is_empty()) {
        return Ok(PathBuf::from(path));
    }
    #[cfg(windows)]
    {
        return env::var_os("APPDATA")
            .map(PathBuf::from)
            .map(|path| path.join("Motrix"))
            .ok_or_else(|| err("MOTRIX_NOT_FOUND", "无法定位 Motrix 2 数据目录"));
    }
    #[cfg(target_os = "macos")]
    {
        return env::var_os("HOME")
            .map(PathBuf::from)
            .map(|path| {
                path.join("Library")
                    .join("Application Support")
                    .join("Motrix")
            })
            .ok_or_else(|| err("MOTRIX_NOT_FOUND", "无法定位 Motrix 2 数据目录"));
    }
    #[cfg(all(unix, not(target_os = "macos")))]
    {
        return env::var_os("XDG_CONFIG_HOME")
            .map(PathBuf::from)
            .or_else(|| env::var_os("HOME").map(|path| PathBuf::from(path).join(".config")))
            .map(|path| path.join("Motrix"))
            .ok_or_else(|| err("MOTRIX_NOT_FOUND", "无法定位 Motrix 2 数据目录"));
    }
}

fn download_add_params(
    task: &Task,
    save_dir: &Path,
    filename: &str,
    handoff: &quark_core::DownloadHandoff,
    connections: u64,
    idempotency_key: String,
) -> Value {
    let headers: Vec<Value> = handoff
        .headers
        .iter()
        .map(|(name, value)| json!({"name": name, "value": value}))
        .collect();
    json!({
        "kind": "url",
        "saveDir": save_dir.to_string_lossy(),
        "uris": [handoff.url],
        "filename": filename,
        "headers": headers,
        "connections": connections.clamp(1, 128),
        "idempotencyKey": format!("qdl-{}-{}", task.id, idempotency_key),
    })
}

async fn unless_cancelled<F, T>(
    future: F,
    token: &CancellationToken,
) -> Option<Result<T>>
where
    F: Future<Output = Result<T>>,
{
    tokio::select! {
        biased;
        _ = token.cancelled() => None,
        output = future => Some(output),
    }
}

async fn stop_download(
    client: &MotrixClient,
    manager: &TransferManager,
    id: &str,
    remote_id: Option<&str>,
) -> Result<()> {
    if manager
        .task(id)
        .ok()
        .is_some_and(|task| task.status == "paused")
    {
        if let Some(remote_id) = remote_id {
            client.task_pause(remote_id).await?;
        }
    }
    Err(err("MOTRIX_STOPPED", "Motrix 下载已停止"))
}

pub(crate) async fn run_download(
    manager: &TransferManager,
    id: &str,
    token: &CancellationToken,
    tel: &std::sync::Arc<RunTelemetry>,
) -> Result<()> {
    let task = manager.task(id)?;
    if task.was_share || task.share_context.is_some() {
        return Err(err(
            "SHARE_DIRECT_UNSUPPORTED",
            "分享直下已移除，请先转存到网盘后再通过 Motrix 下载",
        ));
    }
    let fid = task
        .fid
        .as_deref()
        .filter(|fid| !fid.is_empty())
        .ok_or_else(|| err("INVALID_ARG", "缺少下载文件标识"))?;
    let save_dir = task
        .local_dir
        .as_deref()
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .ok_or_else(|| err("INVALID_ARG", "请选择绝对下载目录"))?;
    fs::create_dir_all(&save_dir).map_err(|e| {
        err(
            "MOTRIX_IO",
            format!(
                "无法创建下载目录（{}）",
                e.raw_os_error().unwrap_or_default()
            ),
        )
    })?;
    let filename = crate::protocol::safe_name(&task.name);
    let client = MotrixClient::discover()?;
    let generation = manager.bound_generation()?;
    let settings = manager.inner.core.settings();
    let connections = if settings["downloadStrategy"].as_str() == Some("sequential") {
        1
    } else {
        settings["downloadParallel"].as_u64().unwrap_or(16)
    };

    let mut checkpoint = task.checkpoint.as_object().cloned().unwrap_or_default();
    if checkpoint
        .get("motrixIdempotencyKey")
        .and_then(Value::as_str)
        .is_none()
    {
        checkpoint.insert(
            "motrixIdempotencyKey".into(),
            json!(uuid::Uuid::new_v4().to_string()),
        );
    }
    let existing_id = checkpoint
        .get("motrixTaskId")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let mut snapshot = None;
    let mut remote_id = existing_id.clone();
    if let Some(existing) = existing_id.as_deref() {
        let current = match unless_cancelled(client.task_get(existing), token).await {
            Some(result) => result?,
            None => return stop_download(&client, manager, id, Some(existing)).await,
        };
        match current {
            Some(current)
                if current["status"].as_str() != Some("error")
                    && current["status"].as_str() != Some("completed") =>
            {
                let mut current = current;
                if current["status"].as_str() == Some("paused") {
                    client.task_resume(existing).await?;
                    current["status"] = json!("queued");
                }
                tel.set_resumed(true);
                snapshot = Some(current);
            }
            Some(current) if current["status"].as_str() == Some("completed") => {
                snapshot = Some(current);
            }
            _ => {
                let _ = client.task_remove(existing, false).await;
                remote_id = None;
                checkpoint.remove("motrixTaskId");
                checkpoint.insert(
                    "motrixIdempotencyKey".into(),
                    json!(uuid::Uuid::new_v4().to_string()),
                );
            }
        }
    }

    if snapshot.is_none() {
        manager.checkpoint(id, Value::Object(checkpoint.clone()))?;
        let handoff = match unless_cancelled(
            manager.inner.core.download_handoff(generation, fid),
            token,
        )
        .await
        {
            Some(result) => result?,
            None => return stop_download(&client, manager, id, None).await,
        };
        if let Some(size) = handoff.size {
            manager.update(
                id,
                |task| {
                    task.size = size;
                    task.size_known = true;
                },
                false,
            )?;
        }
        let params = download_add_params(
            &task,
            &save_dir,
            &filename,
            &handoff,
            connections,
            checkpoint
                .get("motrixIdempotencyKey")
                .and_then(Value::as_str)
                .ok_or_else(|| err("MOTRIX_PROTOCOL", "Motrix 幂等键缺失"))?
                .to_owned(),
        );
        let added = client.download_add(params).await?;
        let motrix_id = added["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or_else(|| err("MOTRIX_PROTOCOL", "Motrix 未返回任务标识"))?
            .to_owned();
        checkpoint.insert("motrixTaskId".into(), json!(motrix_id));
        manager.checkpoint(id, Value::Object(checkpoint.clone()))?;
        remote_id = Some(motrix_id);
        snapshot = Some(added);
    }

    let remote_id = remote_id.ok_or_else(|| err("MOTRIX_PROTOCOL", "Motrix 任务标识缺失"))?;
    let mut snapshot = snapshot.ok_or_else(|| err("MOTRIX_PROTOCOL", "Motrix 任务快照缺失"))?;
    loop {
        if token.is_cancelled() {
            return stop_download(&client, manager, id, Some(&remote_id)).await;
        }
        update_progress(manager, id, tel, &snapshot)?;
        match snapshot["status"].as_str().unwrap_or("") {
            "completed" => {
                let final_path = snapshot["finalPath"]
                    .as_str()
                    .filter(|path| !path.is_empty())
                    .ok_or_else(|| err("MOTRIX_PROTOCOL", "Motrix 未返回最终文件路径"))?;
                let final_path = verified_final_path(&save_dir, final_path)?;
                manager.update(
                    id,
                    |task| {
                        task.local_path = Some(final_path.to_string_lossy().into_owned());
                    },
                    false,
                )?;
                return Ok(());
            }
            "error" => {
                let code = snapshot["errorCode"]
                    .as_str()
                    .filter(|code| !code.is_empty())
                    .unwrap_or("unknown");
                return Err(err("MOTRIX_DOWNLOAD", format!("Motrix 下载失败（{code}）")));
            }
            "paused" => {
                manager.update(
                    id,
                    |task| {
                        task.status = "paused".into();
                        task.error = None;
                        task.error_code = None;
                        task.speed = 0;
                        task.eta = -1;
                    },
                    false,
                )?;
                return Err(err("MOTRIX_PAUSED", "Motrix 任务已暂停"));
            }
            "queued" | "fetching_metadata" | "downloading" | "finalizing" | "seeding" => {}
            _ => return Err(err("MOTRIX_PROTOCOL", "Motrix 返回了未知任务状态")),
        }
        tokio::select! {
            biased;
            _ = token.cancelled() => continue,
            _ = tokio::time::sleep(POLL_INTERVAL) => {}
        }
        snapshot = match unless_cancelled(client.task_get(&remote_id), token).await {
            Some(result) => result?
                .ok_or_else(|| err("MOTRIX_NOT_FOUND", "Motrix 中的下载任务已不存在"))?,
            None => continue,
        };
    }
}

fn update_progress(
    manager: &TransferManager,
    id: &str,
    tel: &std::sync::Arc<RunTelemetry>,
    snapshot: &Value,
) -> Result<()> {
    let bytes = snapshot["bytesDone"].as_u64().unwrap_or(0);
    if let Some(total) = snapshot["bytesTotal"].as_u64().filter(|total| *total > 0) {
        manager.progress_with_telemetry(id, bytes.min(total), total, Some(tel))?;
    } else if bytes > 0 {
        manager.update(id, |task| task.transferred = bytes, false)?;
    }
    Ok(())
}

fn verified_final_path(save_dir: &Path, final_path: &str) -> Result<PathBuf> {
    let original = PathBuf::from(final_path);
    if !original.is_absolute() {
        return Err(err("MOTRIX_PATH", "Motrix 返回了非绝对下载路径"));
    }
    let root =
        fs::canonicalize(save_dir).map_err(|_| err("MOTRIX_PATH", "无法验证 Motrix 下载目录"))?;
    let path =
        fs::canonicalize(&original).map_err(|_| err("MOTRIX_PATH", "Motrix 下载文件不存在"))?;
    if !path.starts_with(&root) {
        return Err(err("MOTRIX_PATH", "Motrix 返回了下载目录之外的文件"));
    }
    Ok(original)
}

pub(crate) async fn cleanup_download(task: &Task) -> Result<()> {
    if !is_motrix_task(task) {
        return Ok(());
    }
    let Some(task_id) = task
        .checkpoint
        .get("motrixTaskId")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
    else {
        return Ok(());
    };
    let client = match MotrixClient::discover() {
        Ok(client) => client,
        Err(error) if error.code == "MOTRIX_NOT_FOUND" => return Ok(()),
        Err(error) => return Err(error),
    };
    match client.task_remove(task_id, task.status == "canceled").await {
        Ok(()) => Ok(()),
        Err(error)
            if matches!(
                error.code.as_str(),
                "MOTRIX_NOT_FOUND" | "MOTRIX_UNAVAILABLE"
            ) =>
        {
            Ok(())
        }
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{Read, Write},
        net::TcpListener,
        sync::mpsc,
        thread,
    };

    fn fixture_task() -> Task {
        serde_json::from_value(json!({
            "id": "task-123456",
            "kind": "download",
            "name": "folder/report.txt",
            "size": 4096,
            "sizeKnown": true,
            "transferred": 0,
            "status": "running",
            "attempts": 2,
            "createdAt": 1,
            "updatedAt": 2,
            "localDir": "C:\\Downloads",
            "checkpoint": {}
        }))
        .unwrap()
    }

    #[test]
    fn add_params_preserve_headers_and_bound_connections() {
        let task = fixture_task();
        let handoff = quark_core::DownloadHandoff {
            url: "https://download.example.test/file".into(),
            headers: vec![
                ("Cookie".into(), "session=synthetic".into()),
                ("Referer".into(), "https://pan.quark.cn/".into()),
            ],
            size: Some(4096),
        };
        let params = download_add_params(
            &task,
            Path::new("C:\\Downloads"),
            "report.txt",
            &handoff,
            999,
            "2-account".into(),
        );
        assert_eq!(params["kind"], "url");
        assert_eq!(params["saveDir"], "C:\\Downloads");
        assert_eq!(params["filename"], "report.txt");
        assert_eq!(params["uris"][0], handoff.url);
        assert_eq!(params["connections"], 128);
        assert_eq!(params["headers"][0]["name"], "Cookie");
        assert_eq!(params["headers"][0]["value"], "session=synthetic");
        assert!(params["idempotencyKey"]
            .as_str()
            .unwrap()
            .starts_with("qdl-task-123456-"));
    }

    #[test]
    fn endpoint_file_requires_loopback_compatible_fields() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("endpoint.json");
        fs::write(
            &path,
            br#"{"port":16802,"pid":42,"version":"2.0.0","localToken":"synthetic-local-token"}"#,
        )
        .unwrap();
        let client = MotrixClient::from_endpoint_file(&path).unwrap();
        assert_eq!(client.base_url, "http://127.0.0.1:16802");
        assert_eq!(client.token, "synthetic-local-token");
        assert_eq!(client.version.as_deref(), Some("2.0.0"));

        fs::write(&path, br#"{"port":0,"localToken":""}"#).unwrap();
        assert_eq!(
            MotrixClient::from_endpoint_file(&path).err().unwrap().code,
            "MOTRIX_NOT_FOUND"
        );
    }

    #[test]
    fn final_path_must_stay_inside_the_requested_directory() {
        let dir = tempfile::tempdir().unwrap();
        let inside = dir.path().join("inside.bin");
        let outside_dir = tempfile::tempdir().unwrap();
        let outside = outside_dir.path().join("outside.bin");
        fs::write(&inside, b"inside").unwrap();
        fs::write(&outside, b"outside").unwrap();
        assert_eq!(
            verified_final_path(dir.path(), inside.to_str().unwrap()).unwrap(),
            inside
        );
        assert_eq!(
            verified_final_path(dir.path(), outside.to_str().unwrap())
                .err()
                .unwrap()
                .code,
            "MOTRIX_PATH"
        );
    }

    #[tokio::test]
    async fn probe_distinguishes_connected_bridge_from_unsupported_protocol() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let worker = thread::spawn(move || {
            for code in [-32602, -32601] {
                let (mut stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let (_, authorization, body) = read_request(&mut stream);
                assert_eq!(authorization, "Bearer synthetic-local-token");
                assert_eq!(body["method"], "task/get");
                let response = json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "error": {"code": code, "message": "synthetic"}
                })
                .to_string();
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    response.len(),
                    response
                )
                .unwrap();
            }
        });
        let client = MotrixClient {
            base_url,
            token: "synthetic-local-token".into(),
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap(),
            version: Some("2.0.0".into()),
        };
        assert!(client.probe().await.is_ok());
        assert_eq!(client.probe().await.unwrap_err().code, "MOTRIX_UNSUPPORTED");
        worker.join().unwrap();
    }

    fn read_request(stream: &mut std::net::TcpStream) -> (String, String, Value) {
        let mut bytes = Vec::new();
        let mut chunk = [0u8; 4096];
        let header_end = loop {
            let read = stream.read(&mut chunk).unwrap();
            assert!(read > 0, "unexpected EOF before HTTP headers");
            bytes.extend_from_slice(&chunk[..read]);
            if let Some(index) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
                break index + 4;
            }
        };
        let headers = String::from_utf8_lossy(&bytes[..header_end]).to_string();
        let length = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().ok())
                    .flatten()
            })
            .unwrap_or(0);
        while bytes.len() < header_end + length {
            let read = stream.read(&mut chunk).unwrap();
            assert!(read > 0, "unexpected EOF in HTTP body");
            bytes.extend_from_slice(&chunk[..read]);
        }
        let authorization = headers
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("authorization")
                    .then(|| value.trim().to_owned())
            })
            .unwrap_or_default();
        let body = serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap();
        (headers, authorization, body)
    }

    #[tokio::test]
    async fn mdxp_client_authenticates_and_tracks_task_snapshots() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base_url = format!("http://{}", listener.local_addr().unwrap());
        let (tx, rx) = mpsc::channel();
        let worker = thread::spawn(move || {
            for request_number in 0..3 {
                let (mut stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let (_, authorization, body) = read_request(&mut stream);
                let method = body["method"].as_str().unwrap().to_owned();
                tx.send((method.clone(), authorization, body)).unwrap();
                let result = match (method.as_str(), request_number) {
                    ("download/add", 0) => json!({
                        "id":"motrix-1",
                        "status":"queued"
                    }),
                    ("task/get", 1) => json!({
                        "task":{
                            "id":"motrix-1",
                            "status":"downloading",
                            "bytesDone":1024,
                            "bytesTotal":4096,
                            "finalPath":null
                        }
                    }),
                    ("task/get", 2) => json!({
                        "task":{
                            "id":"motrix-1",
                            "status":"completed",
                            "bytesDone":4096,
                            "bytesTotal":4096,
                            "finalPath":"C:\\Downloads\\report.txt"
                        }
                    }),
                    other => panic!("unexpected request {other:?} #{request_number}"),
                };
                let response = json!({"jsonrpc":"2.0","id":1,"result":result}).to_string();
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    response.len(),
                    response
                )
                .unwrap();
            }
        });
        let client = MotrixClient {
            base_url,
            token: "synthetic-local-token".into(),
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .unwrap(),
            version: Some("2.0.0".into()),
        };
        let task = client
            .download_add(json!({"kind":"url","saveDir":"C:\\Downloads","uris":["https://example.test/file"]}))
            .await
            .unwrap();
        assert_eq!(task["id"], "motrix-1");
        let downloading = client.task_get("motrix-1").await.unwrap().unwrap();
        assert_eq!(downloading["status"], "downloading");
        let completed = client.task_get("motrix-1").await.unwrap().unwrap();
        assert_eq!(completed["status"], "completed");
        worker.join().unwrap();
        for _ in 0..3 {
            let (_, authorization, _) = rx.recv().unwrap();
            assert_eq!(authorization, "Bearer synthetic-local-token");
        }
    }

    #[tokio::test]
    async fn cancellation_interrupts_a_pending_mdxp_future_immediately() {
        let token = CancellationToken::new();
        token.cancel();
        let result = tokio::time::timeout(
            Duration::from_millis(100),
            unless_cancelled(std::future::pending::<Result<()>>(), &token),
        )
        .await
        .expect("cancellation must not wait for an outstanding MDXP request");
        assert!(result.is_none());
    }
}
