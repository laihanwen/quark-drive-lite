use futures_util::TryStreamExt;
use http_body_util::{combinators::UnsyncBoxBody, BodyExt, Full, Limited, StreamBody};
use hyper::header::HeaderValue;
use hyper::{
    body::{Bytes, Frame, Incoming},
    header,
    server::conn::http1,
    service::service_fn,
    Method, Request, Response, StatusCode,
};
use hyper_util::rt::{TokioIo, TokioTimer};
use quark_app::{agent::AgentModule, settings::FeatureSettings};
use quark_core::{
    hub::{HubClient, HubConfig},
    Core, Error,
};
use quark_transfer::TransferManager;
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    convert::Infallible,
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::io::AsyncWriteExt;
use tokio_util::io::ReaderStream;

const VERSION: &str = env!("CARGO_PKG_VERSION");
const INDEX: &str = include_str!("../../../src/renderer/index.html");
const COOKIE: &str = "qdl_web";
type Body = UnsyncBoxBody<Bytes, io::Error>;
type Reply = Response<Body>;
type HostResult<T> = Result<T, Box<dyn std::error::Error>>;

struct State {
    core: Core,
    transfers: TransferManager,
    hub: HubClient,
    agent: Arc<AgentModule>,
    features: Arc<FeatureSettings>,
    key: String,
    session: String,
    uploads: PathBuf,
    downloads: PathBuf,
    events: Mutex<(u64, VecDeque<(u64, Value)>)>,
    account: tokio::sync::RwLock<()>,
    _lock: std::fs::File,
}

fn private_options() -> std::fs::OpenOptions {
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut options = std::fs::OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
}

#[cfg(unix)]
fn enforce_dir_0700(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
}

#[cfg(not(unix))]
fn enforce_dir_0700(_path: &Path) -> io::Result<()> {
    Ok(())
}

fn ensure_private_dir_all(base: &Path, parts: &[String]) -> quark_core::Result<PathBuf> {
    let mut cur = base.to_path_buf();
    for seg in parts {
        cur.push(seg);
        if let Ok(meta) = std::fs::symlink_metadata(&cur) {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err(Error::new("FORBIDDEN", "上传目录包含无效路径或符号链接"));
            }
            enforce_dir_0700(&cur).map_err(|e| Error::new("LOCAL_IO", e.to_string()))?;
        } else {
            #[cfg_attr(not(unix), allow(unused_mut))]
            let mut builder = std::fs::DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            builder
                .create(&cur)
                .map_err(|e| Error::new("LOCAL_IO", e.to_string()))?;
            enforce_dir_0700(&cur).map_err(|e| Error::new("LOCAL_IO", e.to_string()))?;
        }
    }
    Ok(cur)
}

fn read_or_create_key(path: &Path) -> HostResult<String> {
    use std::io::{Read, Write};
    match private_options().write(true).create_new(true).open(path) {
        Ok(mut file) => {
            let key = new_secret()?;
            writeln!(file, "{key}")?;
            Ok(key)
        }
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            let mut open = std::fs::OpenOptions::new();
            open.read(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                open.custom_flags(libc::O_NOFOLLOW);
            }
            let mut file = open.open(path)?;
            let meta = file.metadata()?;
            if !meta.is_file() {
                return Err("访问密钥文件必须是普通文件".into());
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if meta.permissions().mode() & 0o077 != 0 {
                    return Err("请将 Web 密钥文件权限设为 0600".into());
                }
            }
            let mut raw = String::new();
            file.read_to_string(&mut raw)?;
            let key = raw.trim().to_owned();
            if key.len() != 64 || !key.bytes().all(|c| c.is_ascii_hexdigit()) {
                return Err("访问密钥文件格式无效".into());
            }
            Ok(key)
        }
        Err(e) => Err(e.into()),
    }
}

fn new_secret() -> HostResult<String> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(io::Error::other)?;
    Ok(hex::encode(bytes))
}

fn collect_active_transfer_hints(transfers: &TransferManager) -> Vec<Value> {
    transfers
        .snapshot()
        .as_array()
        .into_iter()
        .flatten()
        .filter(|t| matches!(t["status"].as_str(), Some("running" | "pending")))
        .take(6)
        .map(|t| {
            json!({
                "kind": t["kind"],
                "sizeBytes": t["size"],
                "transferredBytes": t["transferred"],
                "speedBps": t["speed"],
            })
        })
        .collect()
}

fn dir_newest_mtime(dir: &Path) -> Option<std::time::SystemTime> {
    let mut newest = std::fs::symlink_metadata(dir).ok()?.modified().ok();
    let entries = std::fs::read_dir(dir).ok()?;
    for entry in entries.flatten() {
        let Ok(meta) = std::fs::symlink_metadata(entry.path()) else {
            continue;
        };
        if meta.file_type().is_symlink() {
            continue;
        }
        let child_time = if meta.is_dir() {
            dir_newest_mtime(&entry.path())
        } else {
            meta.modified().ok()
        };
        if let Some(t) = child_time {
            newest = Some(match newest {
                Some(cur) if cur >= t => cur,
                _ => t,
            });
        }
    }
    newest
}

fn cleanup_orphan_web_uploads_sync(
    uploads: &Path,
    referenced: &std::collections::HashSet<PathBuf>,
    min_age: Duration,
) {
    let Ok(entries) = std::fs::read_dir(uploads) else {
        return;
    };
    for entry in entries.flatten() {
        let batch_dir = entry.path();
        let Ok(meta) = std::fs::symlink_metadata(&batch_dir) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_dir() {
            continue;
        }
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if uuid::Uuid::parse_str(&name).is_err() {
            continue;
        }
        if referenced.iter().any(|p| p.starts_with(&batch_dir)) {
            continue;
        }
        if !min_age.is_zero() {
            if let Some(newest) = dir_newest_mtime(&batch_dir) {
                if newest.elapsed().unwrap_or_default() < min_age {
                    continue;
                }
            }
        }
        let _ = std::fs::remove_dir_all(&batch_dir);
    }
}

#[tokio::main]
async fn main() -> HostResult<()> {
    let begun = std::time::Instant::now();
    let profile = std::env::var_os("QK_PROFILE_DIR")
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("XDG_DATA_HOME").map(|p| PathBuf::from(p).join("quark-drive-lite-web"))
        })
        .or_else(|| {
            std::env::var_os("HOME")
                .map(|p| PathBuf::from(p).join(".local/share/quark-drive-lite-web"))
        })
        .filter(|path| path.is_absolute())
        .ok_or("请通过 QK_PROFILE_DIR 指定绝对资料目录")?;
    let port = std::env::var("QDL_WEB_PORT").map_or(Ok(8787), |value| value.parse::<u16>())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        if let Ok(meta) = std::fs::symlink_metadata(&profile) {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err("资料目录路径无效".into());
            }
        } else {
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&profile)?;
        }
        enforce_dir_0700(&profile)?;
    }
    #[cfg(not(unix))]
    std::fs::create_dir_all(&profile)?;
    let uploads = profile.join("web-uploads");
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        if let Ok(meta) = std::fs::symlink_metadata(&uploads) {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err("上传暂存目录路径无效".into());
            }
        } else {
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&uploads)?;
        }
        enforce_dir_0700(&uploads)?;
    }
    #[cfg(not(unix))]
    std::fs::create_dir_all(&uploads)?;
    let downloads = profile.join("web-downloads");
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        if let Ok(meta) = std::fs::symlink_metadata(&downloads) {
            if meta.file_type().is_symlink() || !meta.is_dir() {
                return Err("下载目录路径无效".into());
            }
        } else {
            std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&downloads)?;
        }
        enforce_dir_0700(&downloads)?;
    }
    #[cfg(not(unix))]
    std::fs::create_dir_all(&downloads)?;
    let lock = private_options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(profile.join("app.lock"))?;
    fs2::FileExt::try_lock_exclusive(&lock).map_err(|_| "资料目录正在使用")?;
    quark_core::diagnostics::install_panic_breadcrumb(profile.clone());
    let key_path = profile.join("web-access.key");
    let key = read_or_create_key(&key_path)?;
    let core = Core::open(&profile)?;
    let transfers = TransferManager::open(core.clone())?;
    let hub = HubClient::new_for_surface(
        core.clone(),
        HubConfig::from_env_or_default(),
        quark_core::diagnostics::Surface::Web,
    )?;
    let observer = hub.clone();
    transfers.set_observer(Arc::new(move |sample| {
        observer.record_transfer_sample(sample)
    }));
    tokio::spawn(hub.clone().run_telemetry_flusher_loop(VERSION));
    transfers.call("transfer.list", Value::Null).await?;
    let uploads_gc = uploads.clone();
    let _ = transfers
        .with_confirmed_upload_references(move |referenced| {
            cleanup_orphan_web_uploads_sync(&uploads_gc, referenced, Duration::from_secs(0));
        })
        .await;
    {
        let uploads_gc = uploads.clone();
        let transfers_gc = transfers.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(30 * 60));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            interval.tick().await;
            loop {
                interval.tick().await;
                let dir = uploads_gc.clone();
                let _ = transfers_gc
                    .with_confirmed_upload_references(move |referenced| {
                        cleanup_orphan_web_uploads_sync(
                            &dir,
                            referenced,
                            Duration::from_secs(6 * 3600),
                        );
                    })
                    .await;
            }
        });
    }
    let agent = AgentModule::new(core.clone(), transfers.clone());
    let features = FeatureSettings::new(
        core.clone(),
        agent.clone(),
        quark_core::diagnostics::Surface::Web,
    );
    features.restore().await;
    let _ = agent.restore().await;
    let state = Arc::new(State {
        core,
        transfers,
        hub,
        agent,
        features,
        key,
        session: new_secret()?,
        uploads,
        downloads,
        events: Mutex::new((0, VecDeque::new())),
        account: tokio::sync::RwLock::new(()),
        _lock: lock,
    });
    let socket = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, port)).await?;
    let addr = socket.local_addr()?;
    let init_ms = begun.elapsed().as_millis() as u64;
    state.hub.record_event_rich(
        if init_ms >= 4000 { "warn" } else { "info" },
        "startup",
        Some("NATIVE_INIT"),
        "",
        None,
        None,
        Some(init_ms),
        Some(json!({"surface":"web","nativeInitMs":init_ms})),
    );
    println!("Quark Drive Lite Web http://{addr}/");
    println!("访问密钥文件 {}", key_path.display());
    let stop = async {
        #[cfg(unix)]
        {
            if let Ok(mut terminate) =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            {
                tokio::select! { _ = tokio::signal::ctrl_c() => (), _ = terminate.recv() => () }
                return;
            }
        }
        let _ = tokio::signal::ctrl_c().await;
    };
    tokio::pin!(stop);
    loop {
        let (stream, _) =
            tokio::select! { _ = &mut stop => break, result = socket.accept() => result? };
        let state = state.clone();
        tokio::spawn(async move {
            let service = service_fn(move |request| {
                let state = state.clone();
                async move { Ok::<_, Infallible>(route(state, request).await) }
            });
            let _ = http1::Builder::new()
                .timer(TokioTimer::new())
                .header_read_timeout(Duration::from_secs(10))
                .serve_connection(TokioIo::new(stream), service)
                .await;
        });
    }
    let _ = tokio::time::timeout(Duration::from_secs(8), state.transfers.pause_all()).await;
    let _ = tokio::time::timeout(Duration::from_secs(2), state.transfers.flush_pending()).await;
    if state.hub.is_opted_in() && state.hub.pending_sample_count() > 0 {
        let _ = tokio::time::timeout(
            Duration::from_secs(2),
            state.hub.flush_transfer_telemetry(VERSION),
        )
        .await;
    }
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        state.features.shutdown().await;
        state.agent.stop().await;
    })
    .await;
    Ok(())
}

fn response(status: StatusCode, content_type: &'static str, body: Body) -> Reply {
    Response::builder().status(status)
        .header(header::CONTENT_TYPE, content_type)
        .header(header::CACHE_CONTROL, "no-store")
        .header("x-content-type-options", "nosniff")
        .header("referrer-policy", "no-referrer")
        .header("content-security-policy", "default-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; media-src 'self' blob:; font-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
        .body(body)
        .unwrap_or_else(|_| {
            let mut fallback = Response::new(bytes("内部错误"));
            *fallback.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
            fallback
        })
}

fn bytes(body: impl Into<Bytes>) -> Body {
    Full::new(body.into())
        .map_err(|e| match e {})
        .boxed_unsync()
}

fn reply(status: StatusCode, body: Value) -> Reply {
    response(
        status,
        "application/json; charset=utf-8",
        bytes(body.to_string()),
    )
}

fn failure(status: StatusCode, code: &str, message: &str) -> Reply {
    reply(
        status,
        json!({ "error": { "code": code, "message": message } }),
    )
}

async fn input(request: Request<Incoming>, max_bytes: usize) -> Result<Value, StatusCode> {
    let collected = Limited::new(request.into_body(), max_bytes)
        .collect()
        .await
        .map_err(|err| {
            if err
                .downcast_ref::<http_body_util::LengthLimitError>()
                .is_some()
            {
                StatusCode::PAYLOAD_TOO_LARGE
            } else {
                StatusCode::BAD_REQUEST
            }
        })?;
    serde_json::from_slice(&collected.to_bytes()).map_err(|_| StatusCode::BAD_REQUEST)
}

fn allowed_host(request: &Request<Incoming>) -> Option<String> {
    let host = request.headers().get(header::HOST)?.to_str().ok()?;
    let parsed = host.parse::<hyper::http::uri::Authority>().ok()?;
    if parsed.host() != "127.0.0.1" && parsed.host() != "localhost" {
        return None;
    }
    Some(format!("http://{host}"))
}

fn authorized(request: &Request<Incoming>, session: &str) -> bool {
    request
        .headers()
        .get(header::COOKIE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(';').any(|part| {
                part.trim().split_once('=').is_some_and(|(name, token)| {
                    name == COOKIE && bool::from(token.as_bytes().ct_eq(session.as_bytes()))
                })
            })
        })
}

async fn route(state: Arc<State>, request: Request<Incoming>) -> Reply {
    let Some(origin) = allowed_host(&request) else {
        return failure(
            StatusCode::FORBIDDEN,
            "FORBIDDEN",
            "请使用服务器本地地址访问",
        );
    };
    let path = request.uri().path();
    let method = request.method();
    if method == Method::GET {
        let asset = match path {
            "/" | "/index.html" => return response(
                StatusCode::OK,
                "text/html; charset=utf-8",
                bytes(INDEX.lines()
                    .filter(|line| !line.starts_with("<meta http-equiv=\"Content-Security-Policy\""))
                    .collect::<Vec<_>>()
                    .join("\n")
                    .replace(
                    "<script src=\"tauri-bridge.js\"",
                    "<script src=\"web-bridge.js\" defer></script><script src=\"tauri-bridge.js\"",
                )),
            ),
            "/styles.css" => Some((
                "text/css; charset=utf-8",
                include_str!("../../../src/renderer/styles.css"),
            )),
            "/ui-refactor.css" => Some((
                "text/css; charset=utf-8",
                include_str!("../../../src/renderer/ui-refactor.css"),
            )),
            "/theme-init.js" => Some((
                "text/javascript; charset=utf-8",
                include_str!("../../../src/renderer/theme-init.js"),
            )),
            "/web-bridge.js" => Some((
                "text/javascript; charset=utf-8",
                include_str!("../../../src/renderer/web-bridge.js"),
            )),
            "/tauri-bridge.js" => Some((
                "text/javascript; charset=utf-8",
                include_str!("../../../src/renderer/tauri-bridge.js"),
            )),
            "/api.js" => Some((
                "text/javascript; charset=utf-8",
                include_str!("../../../src/renderer/api.js"),
            )),
            "/virtual-list.js" => Some((
                "text/javascript; charset=utf-8",
                include_str!("../../../src/renderer/virtual-list.js"),
            )),
            "/snapshot-store.js" => Some((
                "text/javascript; charset=utf-8",
                include_str!("../../../src/renderer/snapshot-store.js"),
            )),
            "/dialog-components.js" => Some((
                "text/javascript; charset=utf-8",
                include_str!("../../../src/renderer/dialog-components.js"),
            )),
            "/transfer-center.js" => Some((
                "text/javascript; charset=utf-8",
                include_str!("../../../src/renderer/transfer-center.js"),
            )),
            "/settings-center.js" => Some((
                "text/javascript; charset=utf-8",
                include_str!("../../../src/renderer/settings-center.js"),
            )),
            "/feature-ai.js" => Some(("text/javascript; charset=utf-8", include_str!("../../../src/renderer/feature-ai.js"))),
            "/feature-archive.js" => Some(("text/javascript; charset=utf-8", include_str!("../../../src/renderer/feature-archive.js"))),
            "/feature-author.js" => Some(("text/javascript; charset=utf-8", include_str!("../../../src/renderer/feature-author.js"))),
            "/feature-share.js" => Some(("text/javascript; charset=utf-8", include_str!("../../../src/renderer/feature-share.js"))),
            "/feature-preview.js" => Some(("text/javascript; charset=utf-8", include_str!("../../../src/renderer/feature-preview.js"))),
            "/feature-library.js" => Some(("text/javascript; charset=utf-8", include_str!("../../../src/renderer/feature-library.js"))),
            "/hls.light.min.js" => Some(("text/javascript; charset=utf-8", include_str!("../../../src/renderer/hls.light.min.js"))),
            "/app.js" => Some((
                "text/javascript; charset=utf-8",
                include_str!("../../../src/renderer/app.js"),
            )),
            _ => None,
        };
        if let Some((kind, contents)) = asset {
            return response(StatusCode::OK, kind, bytes(contents));
        }
    }
    if method == Method::POST
        && request
            .headers()
            .get(header::ORIGIN)
            .and_then(|v| v.to_str().ok())
            != Some(&origin)
    {
        return failure(StatusCode::FORBIDDEN, "FORBIDDEN", "仅接受同源请求");
    }
    if method == Method::POST && path == "/api/access" {
        let key = input(request, 64 * 1024)
            .await
            .ok()
            .and_then(|v| v["key"].as_str().map(ToOwned::to_owned));
        if !key.is_some_and(|key| bool::from(key.as_bytes().ct_eq(state.key.as_bytes()))) {
            return failure(StatusCode::UNAUTHORIZED, "WEB_ACCESS", "访问密钥无效");
        }
        let mut reply = reply(StatusCode::OK, json!({"ok":true}));
        reply.headers_mut().insert(
            header::SET_COOKIE,
            format!(
                "{COOKIE}={}; Path=/api; HttpOnly; SameSite=Strict",
                state.session
            )
            .parse()
            .unwrap_or_else(|_| HeaderValue::from_static("")),
        );
        return reply;
    }
    if !authorized(&request, &state.session) {
        return failure(
            StatusCode::UNAUTHORIZED,
            "WEB_ACCESS",
            "请输入 Web 访问密钥",
        );
    }
    if method == Method::GET || method == Method::HEAD {
        if let Some(id) = path.strip_prefix("/api/preview/") {
            let range = request
                .headers()
                .get(header::RANGE)
                .and_then(|h| h.to_str().ok());
            let part = state
                .core
                .preview_part(id, range, method == Method::HEAD)
                .await;
            let mut reply = response(
                StatusCode::from_u16(part.status).unwrap_or(StatusCode::BAD_REQUEST),
                part.mime,
                bytes(part.bytes),
            );
            let headers = reply.headers_mut();
            headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
            headers.insert(header::CONTENT_LENGTH, part.length.into());
            if let Some(v) = part.content_range.and_then(|r| r.parse().ok()) {
                headers.insert(header::CONTENT_RANGE, v);
            }
            return reply;
        }
    }
    match (method, path) {
        (&Method::POST, "/api/rpc") => {
            let body = match input(request, 4 * 1024 * 1024).await {
                Ok(v) => v,
                Err(StatusCode::PAYLOAD_TOO_LARGE) => {
                    return failure(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "PAYLOAD_TOO_LARGE",
                        "请求体超出上限",
                    );
                }
                Err(_) => return failure(StatusCode::BAD_REQUEST, "INVALID_ARG", "请求格式无效"),
            };
            let method = body["method"].as_str().unwrap_or("");
            match state.clone().call(method, body["params"].clone()).await {
                Ok(result) => reply(StatusCode::OK, json!({ "result": result })),
                Err(error) => reply(StatusCode::OK, json!({ "error": error })),
            }
        }
        (&Method::POST, "/api/upload") => match upload(&state, request).await {
            Ok((path, root_dir)) => reply(
                StatusCode::OK,
                if let Some(root_dir) = root_dir {
                    json!({ "path": path, "rootDir": root_dir })
                } else {
                    json!({ "path": path })
                },
            ),
            Err(error) => reply(StatusCode::BAD_REQUEST, json!({"error":error})),
        },
        (&Method::POST, "/api/upload/mkdir") => match upload_mkdir(&state, request).await {
            Ok((path, root_dir)) => {
                reply(StatusCode::OK, json!({ "path": path, "rootDir": root_dir }))
            }
            Err(error) => reply(StatusCode::BAD_REQUEST, json!({ "error": error })),
        },
        (&Method::POST, "/api/upload/abort") => {
            let Ok(body) = input(request, 64 * 1024).await else {
                return failure(StatusCode::BAD_REQUEST, "INVALID_ARG", "请求格式无效");
            };
            let Some(batch_id) = body["batchId"]
                .as_str()
                .map(str::trim)
                .filter(|s| uuid::Uuid::parse_str(s).is_ok())
            else {
                return failure(StatusCode::BAD_REQUEST, "INVALID_ARG", "上传批次标识无效");
            };
            let _guard = state.account.write().await;
            let batch_dir = state.uploads.join(batch_id);
            let mut removed = false;
            if tokio::fs::symlink_metadata(&batch_dir)
                .await
                .is_ok_and(|meta| !meta.file_type().is_symlink() && meta.is_dir())
            {
                let target = batch_dir.clone();
                removed = state
                    .transfers
                    .with_confirmed_upload_references(move |referenced| {
                        if referenced.iter().any(|path| path.starts_with(&target)) {
                            return false;
                        }
                        std::fs::remove_dir_all(&target).is_ok()
                    })
                    .await
                    .unwrap_or(false);
            }
            reply(StatusCode::OK, json!({ "ok": true, "removed": removed }))
        }
        (&Method::GET, "/api/events") => {
            let query = request.uri().query().unwrap_or("");
            let is_init = query.split('&').any(|part| part == "init=1");
            let after_opt = query
                .split('&')
                .find_map(|part| part.strip_prefix("after="))
                .and_then(|value| value.parse::<u64>().ok());
            let mut result = {
                let events = state
                    .events
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let chat = if is_init || after_opt.is_none() {
                    Vec::new()
                } else {
                    let after = after_opt.unwrap_or(0);
                    events
                        .1
                        .iter()
                        .filter(|(index, _)| *index > after)
                        .map(|(_, event)| event.clone())
                        .collect::<Vec<_>>()
                };
                json!({
                    "after": events.0,
                    "chat": chat,
                })
            };
            result["sessionGeneration"] = json!(state.core.session_generation());
            result["featureRevision"] = json!(state.core.feature_revision());
            if query.split('&').any(|part| part == "transfers=revision") {
                result["transferRevision"] = json!(state.transfers.revision());
            } else {
                result["transfers"] = state.transfers.snapshot();
            }
            reply(StatusCode::OK, result)
        }
        (&Method::GET | &Method::HEAD, "/api/file")
            if request
                .headers()
                .get("sec-fetch-site")
                .is_none_or(|value| value == "same-origin") =>
        {
            download(
                &state,
                request.uri().query().unwrap_or(""),
                *method == Method::HEAD,
            )
            .await
        }
        _ => failure(StatusCode::NOT_FOUND, "NOT_FOUND", "没有这个页面"),
    }
}

impl State {
    fn clear_chat_events(&self) {
        let mut events = self
            .events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        events.1.clear();
    }

    async fn call(self: Arc<Self>, method: &str, params: Value) -> quark_core::Result<Value> {
        let started = std::time::Instant::now();
        let background = params["background"] == true;
        let result = self.clone().call_inner(method, params).await;
        quark_core::diagnostics::record_rpc(
            &self.hub,
            method,
            background,
            started.elapsed(),
            &result,
        );
        result
    }

    async fn call_inner(self: Arc<Self>, method: &str, params: Value) -> quark_core::Result<Value> {
        match method {
            "app.info" => Ok(json!({
                "version": VERSION, "runtime": "Web + Rust", "platform": std::env::consts::OS,
                "arch": std::env::consts::ARCH, "engineKind": self.transfers.engine_kind(),
            })),
            "app.profileInfo" => {
                let active = self.core.profile_dir();
                let default_dir = std::env::var_os("XDG_DATA_HOME")
                    .map(|p| PathBuf::from(p).join("quark-drive-lite-web"))
                    .or_else(|| {
                        std::env::var_os("HOME")
                            .map(|p| PathBuf::from(p).join(".local/share/quark-drive-lite-web"))
                    })
                    .unwrap_or_else(|| active.clone());
                Ok(json!({
                    "active": active,
                    "default": default_dir,
                    "path": active,
                    "managed": false,
                    "pending": Value::Null,
                    "warning": Value::Null,
                }))
            }
            "dialog.saveDir" => {
                validate_download_root(&self.downloads).await?;
                Ok(json!(self.downloads.to_string_lossy()))
            }
            "auth.qrPoll" => {
                let result = self.core.call(method, params).await?;
                if result["state"].as_str() == Some("ok") {
                    let _guard = self.account.write().await;
                    let _ = self.transfers.pause_all().await;
                    self.agent.reset_for_account_change().await;
                    self.clear_chat_events();
                    self.transfers.notify_change();
                }
                Ok(result)
            }
            "auth.login" | "auth.logout" => {
                if method == "auth.logout" {
                    let _guard = self.account.write().await;
                    self.transfers.pause_all().await?;
                    let result = self.core.call(method, params).await?;
                    self.agent.reset_for_account_change().await;
                    self.clear_chat_events();
                    self.transfers.notify_change();
                    return Ok(result);
                }
                let raw = params["cookie"].as_str().unwrap_or("").trim();
                let cookies = if raw.starts_with('[') {
                    serde_json::from_str(raw)
                        .map_err(|_| Error::new("INVALID_ARG", "无法读取 Cookie JSON 数组"))?
                } else {
                    Value::Array(raw.split(';').filter_map(|pair| {
                        let (name, value) = pair.trim().split_once('=')?;
                        Some(json!({"name": name, "value": value, "domain":"drive-pc.quark.cn", "path":"/", "secure":true}))
                    }).collect())
                };
                let _guard = self.account.write().await;
                let paused_ids = self.transfers.pause_all_returning_ids().await?;
                if let Err(e) = self.core.verify_and_replace_cookies(cookies).await {
                    let _ = self.transfers.resume_ids(&paused_ids).await;
                    self.transfers.notify_change();
                    return Err(e);
                }
                self.agent.reset_for_account_change().await;
                self.clear_chat_events();
                self.transfers.notify_change();
                self.core.call("auth.status", Value::Null).await
            }
            "settings.set" | "features.applyPreset" => {
                let saved = self.features.apply(method, params).await?;
                self.transfers.notify_scheduler();
                if saved["aiBetaEnabled"] != true {
                    self.clear_chat_events();
                }
                Ok(saved)
            }
            "transfer.upload" => {
                let _guard = self.account.read().await;
                let params = validate_staged_upload_paths(&self.uploads, params).await?;
                quark_app::transfer_call(&self.core, &self.transfers, method, params).await
            }
            "transfer.download" => {
                let _guard = self.account.read().await;
                validate_download_local_dir(&self.downloads, &params).await?;
                quark_app::transfer_call(&self.core, &self.transfers, method, params).await
            }
            "transfer.resume"
            | "transfer.retry"
            | "transfer.resumeAll"
            | "transfer.retryFailed" => {
                let _guard = self.account.read().await;
                validate_requeue_upload_paths(&self.transfers, &self.uploads, method, &params)
                    .await?;
                validate_requeue_download_paths(&self.transfers, &self.downloads, method, &params)
                    .await?;
                quark_app::transfer_call(&self.core, &self.transfers, method, params).await
            }
            "transfer.list" | "transfer.sync" | "transfer.activity" | "transfer.pause"
            | "transfer.pauseAll" | "transfer.cancel" => {
                quark_app::transfer_call(&self.core, &self.transfers, method, params).await
            }
            "transfer.flush" => {
                self.transfers.flush_pending().await?;
                Ok(json!({ "ok": true }))
            }
            "transfer.clear" | "transfer.remove" => {
                let _guard = self.account.write().await;
                let mut result = self
                    .transfers
                    .remove_records(&params, method == "transfer.remove")
                    .await?;
                for source in std::mem::take(&mut result.unreferenced_uploads) {
                    let path = Path::new(&source);
                    let Ok(rel) = path.strip_prefix(&self.uploads) else {
                        continue;
                    };
                    let mut comps = rel.components();
                    let Some(std::path::Component::Normal(batch_os)) = comps.next() else {
                        continue;
                    };
                    let Some(batch_name) = batch_os.to_str() else {
                        continue;
                    };
                    if uuid::Uuid::parse_str(batch_name).is_err() || comps.clone().next().is_none()
                    {
                        continue;
                    }
                    if !comps.all(|c| matches!(c, std::path::Component::Normal(_))) {
                        continue;
                    }
                    let batch_dir = self.uploads.join(batch_name);
                    if !tokio::fs::symlink_metadata(&batch_dir)
                        .await
                        .is_ok_and(|meta| meta.is_dir())
                    {
                        continue;
                    }
                    match tokio::fs::remove_file(path).await {
                        Ok(()) => {
                            let mut cur = path.parent();
                            while let Some(dir) = cur {
                                if !dir.starts_with(&batch_dir) {
                                    break;
                                }
                                if tokio::fs::remove_dir(dir).await.is_err() {
                                    break;
                                }
                                if dir == batch_dir {
                                    break;
                                }
                                cur = dir.parent();
                            }
                        }
                        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                        Err(_) => result.cleanup_failed += 1,
                    }
                }
                Ok(result.report())
            }
            "hub.config" => Ok(self.hub.config_info(VERSION)),
            "hub.setOptIn" => self.hub.set_opt_in(
                params["optIn"].as_bool().unwrap_or(false),
                params["includeTelemetry"] == true,
                VERSION,
            ),
            "hub.checkUpdate" => {
                let mut result = self.hub.check_update(VERSION).await?;
                result["recommendedAsset"] = Value::Null;
                result["recommendedAssetKey"] = Value::Null;
                result["hasUiHotfix"] = Value::Bool(false); // The Web UI is embedded in the server binary.
                Ok(result)
            }
            "hub.uiReady" => Ok(json!({"ok":true, "tuning":self.core.tuning().to_value()})),
            "hub.sendTelemetry" => self.hub.send_telemetry(VERSION, params).await,
            "hub.submitFeedback" => {
                let mut payload = params;
                if payload["includeLogs"].as_bool() == Some(true) {
                    if let Some(obj) = payload.as_object_mut() {
                        let active = collect_active_transfer_hints(&self.transfers);
                        if !active.is_empty() {
                            obj.insert("activeTransfers".into(), Value::Array(active));
                        }
                    }
                }
                self.hub.submit_feedback(VERSION, payload).await
            }
            "hub.listFeedback" => self.hub.list_feedback_paged(params).await,
            "hub.replyFeedback" => self.hub.reply_feedback(params).await,
            "hub.logPreview" => {
                let active = collect_active_transfer_hints(&self.transfers);
                let slice = (!active.is_empty()).then_some(active.as_slice());
                Ok(
                    json!({ "logs": self.hub.feedback_log_preview(slice), "calls": self.hub.call_summary() }),
                )
            }
            "hub.recordEvent" => {
                quark_core::diagnostics::record_renderer_event(&self.hub, &params);
                Ok(json!({"ok":true}))
            }
            _ if method.starts_with("agent.") || method.starts_with("chat.") => {
                if method == "agent.enable"
                    && self.core.settings()["aiBetaEnabled"].as_bool() != Some(true)
                {
                    return Err(Error::new(
                        "FORBIDDEN",
                        "请先在设置中开启「AI 实验室（Beta）」",
                    ));
                }
                let state = self.clone();
                let record = Arc::new(move |event| {
                    let mut events = state
                        .events
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    events.0 += 1;
                    let index = events.0;
                    events.1.push_back((index, event));
                    if events.1.len() > 256 {
                        events.1.pop_front();
                    }
                });
                let out = self.agent.call(method, params, Some(record)).await?;
                if method == "chat.clear" {
                    self.clear_chat_events();
                }
                Ok(out)
            }
            _ if matches!(
                method,
                "preview.open"
                    | "preview.close"
                    | "auth.status"
                    | "auth.verify"
                    | "auth.quota"
                    | "auth.getUserInfo"
                    | "auth.qrStart"
                    | "auth.qrCancel"
                    | "auth.keepalive"
                    | "coupon.check"
                    | "coupon.consume"
                    | "settings.get"
            ) || method.starts_with("fs.")
                || method.starts_with("archive.")
                || method.starts_with("recycle.")
                || method.starts_with("share.") =>
            {
                let _guard = self.account.read().await;
                let mut res = self.core.call(method, params).await?;
                if method == "settings.get" {
                    // The browser cannot safely choose an arbitrary host path.
                    // Present the service-owned directory on every load so old
                    // settings from an earlier Web build cannot keep routing a
                    // download at a rejected location.
                    res["downloadDir"] = json!(self.downloads.to_string_lossy());
                }
                if method == "coupon.consume" && res["effective"] == true {
                    let ratio = res["accelRatio"]
                        .as_f64()
                        .filter(|r| *r > 0.0)
                        .unwrap_or(2.0);
                    self.transfers
                        .mark_active_downloads_coupon(res["taskId"].as_str(), ratio);
                }
                Ok(res)
            }
            _ => Err(Error::new("UNAVAILABLE", "这个操作需要桌面客户端")),
        }
    }
}

fn valid_upload_segment(segment: &str) -> bool {
    !segment.is_empty()
        && segment != "."
        && segment != ".."
        && !segment
            .chars()
            .any(|c| c.is_control() || matches!(c, '/' | '\\'))
}

async fn upload(
    state: &State,
    request: Request<Incoming>,
) -> quark_core::Result<(PathBuf, Option<PathBuf>)> {
    let error = |e: io::Error| Error::new("LOCAL_IO", e.to_string());
    let batch_id = match request.headers().get("x-qdl-batch") {
        Some(raw) => {
            let text = raw
                .to_str()
                .ok()
                .map(str::trim)
                .filter(|s| uuid::Uuid::parse_str(s).is_ok())
                .ok_or_else(|| Error::new("INVALID_ARG", "上传批次标识无效"))?;
            text.to_owned()
        }
        None => uuid::Uuid::new_v4().to_string(),
    };
    let rel_segments: Option<Vec<String>> = match request.headers().get("x-qdl-relpath") {
        Some(raw) => {
            let decoded = raw
                .to_str()
                .ok()
                .and_then(|v| percent_encoding::percent_decode_str(v).decode_utf8().ok())
                .ok_or_else(|| Error::new("INVALID_ARG", "相对路径无效"))?;
            if decoded.contains('\\') || decoded.starts_with('/') || decoded.ends_with('/') {
                return Err(Error::new("INVALID_ARG", "相对路径无效"));
            }
            let parts: Vec<String> = decoded.split('/').map(|s| s.to_owned()).collect();
            if parts.len() < 2
                || parts.len() > 64
                || parts.iter().any(|part| !valid_upload_segment(part))
            {
                return Err(Error::new("INVALID_ARG", "相对路径无效"));
            }
            Some(parts)
        }
        None => None,
    };
    let fallback_name = request
        .headers()
        .get("x-qdl-filename")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| percent_encoding::percent_decode_str(v).decode_utf8().ok())
        .map(|v| v.into_owned())
        .filter(|v| valid_upload_segment(v));
    if rel_segments.is_none() && fallback_name.is_none() {
        return Err(Error::new("INVALID_ARG", "文件名无效"));
    }
    if state.core.account_key().is_none() {
        return Err(Error::new("NEED_LOGIN", "请先登录夸克"));
    }
    let dir = ensure_private_dir_all(&state.uploads, std::slice::from_ref(&batch_id))?;
    let (path, root_dir) = if let Some(parts) = rel_segments {
        let root_dir = dir.join(&parts[0]);
        let target = ensure_private_dir_all(&dir, &parts[..parts.len() - 1])?;
        (target.join(&parts[parts.len() - 1]), Some(root_dir))
    } else {
        (
            dir.join(fallback_name.as_deref().expect("checked above")),
            None,
        )
    };
    let result = async {
        let output = private_options()
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(error)?;
        let mut output = tokio::fs::File::from_std(output);
        let mut upload = request.into_body();
        while let Some(frame) = upload.frame().await {
            let frame = frame.map_err(|_| Error::new("NETWORK", "浏览器上传已中断"))?;
            if let Ok(data) = frame.into_data() {
                output.write_all(&data).await.map_err(error)?;
            }
        }
        output.flush().await.map_err(error)
    }
    .await;
    if let Err(e) = result {
        let _ = tokio::fs::remove_file(&path).await;
        let mut cur = path.parent();
        while let Some(parent) = cur {
            if !parent.starts_with(&dir) || tokio::fs::remove_dir(parent).await.is_err() {
                break;
            }
            if parent == dir {
                break;
            }
            cur = parent.parent();
        }
        return Err(e);
    }
    Ok((path, root_dir))
}

async fn upload_mkdir(
    state: &State,
    request: Request<Incoming>,
) -> quark_core::Result<(PathBuf, PathBuf)> {
    let batch_id = match request.headers().get("x-qdl-batch") {
        Some(raw) => raw
            .to_str()
            .ok()
            .map(str::trim)
            .filter(|s| uuid::Uuid::parse_str(s).is_ok())
            .ok_or_else(|| Error::new("INVALID_ARG", "上传批次标识无效"))?
            .to_owned(),
        None => return Err(Error::new("INVALID_ARG", "缺少上传批次标识")),
    };
    let rel = request
        .headers()
        .get("x-qdl-relpath")
        .and_then(|raw| raw.to_str().ok())
        .and_then(|v| percent_encoding::percent_decode_str(v).decode_utf8().ok())
        .ok_or_else(|| Error::new("INVALID_ARG", "目录相对路径无效"))?;
    let trimmed = rel.trim_end_matches('/');
    if trimmed.is_empty() || trimmed.contains('\\') || trimmed.starts_with('/') {
        return Err(Error::new("INVALID_ARG", "目录相对路径无效"));
    }
    let parts: Vec<String> = trimmed.split('/').map(|s| s.to_owned()).collect();
    if parts.is_empty() || parts.len() > 64 || parts.iter().any(|p| !valid_upload_segment(p)) {
        return Err(Error::new("INVALID_ARG", "目录相对路径无效"));
    }
    if state.core.account_key().is_none() {
        return Err(Error::new("NEED_LOGIN", "请先登录夸克"));
    }
    let batch_dir = ensure_private_dir_all(&state.uploads, std::slice::from_ref(&batch_id))?;
    let root_dir = batch_dir.join(&parts[0]);
    let target = ensure_private_dir_all(&batch_dir, &parts)?;
    Ok((target, root_dir))
}

async fn validate_staged_upload_paths(
    upload_root: &Path,
    params: Value,
) -> quark_core::Result<Value> {
    let paths = params
        .get("localPaths")
        .and_then(Value::as_array)
        .ok_or_else(|| Error::new("INVALID_ARG", "缺少本地上传文件列表"))?;
    let canonical_root = tokio::fs::canonicalize(upload_root)
        .await
        .map_err(|_| Error::new("INVALID_ARG", "Web 上传暂存目录不可用"))?;
    for raw in paths {
        let text = raw
            .as_str()
            .filter(|text| !text.trim().is_empty())
            .ok_or_else(|| Error::new("INVALID_ARG", "本地上传文件路径无效"))?;
        let path = Path::new(text);
        if !path.is_absolute() {
            return Err(Error::new(
                "UPLOAD_PATH_NOT_ALLOWED",
                "Web 上传只能读取本服务创建的暂存文件",
            ));
        }
        let relative = path.strip_prefix(upload_root).map_err(|_| {
            Error::new(
                "UPLOAD_PATH_NOT_ALLOWED",
                "Web 上传只能读取本服务创建的暂存文件",
            )
        })?;
        let mut components = relative.components();
        let Some(std::path::Component::Normal(batch)) = components.next() else {
            return Err(Error::new("UPLOAD_PATH_NOT_ALLOWED", "Web 上传批次无效"));
        };
        if uuid::Uuid::parse_str(&batch.to_string_lossy()).is_err()
            || components.clone().next().is_none()
            || !components.all(|component| matches!(component, std::path::Component::Normal(_)))
        {
            return Err(Error::new(
                "UPLOAD_PATH_NOT_ALLOWED",
                "Web 上传只能读取本服务创建的暂存文件",
            ));
        }
        validate_staged_upload_entry(path, &canonical_root).await?;
    }
    Ok(params)
}

async fn validate_download_root(download_root: &Path) -> quark_core::Result<()> {
    if !download_root.is_absolute() {
        return Err(Error::new(
            "DOWNLOAD_PATH_NOT_ALLOWED",
            "Web 下载目录不可用",
        ));
    }
    let metadata = tokio::fs::symlink_metadata(download_root)
        .await
        .map_err(|_| Error::new("DOWNLOAD_PATH_NOT_ALLOWED", "Web 下载目录不可用"))?;
    if metadata.file_type().is_symlink() || !metadata.is_dir() {
        return Err(Error::new(
            "DOWNLOAD_PATH_NOT_ALLOWED",
            "Web 下载目录不可用",
        ));
    }
    Ok(())
}

async fn validate_download_local_dir(
    download_root: &Path,
    params: &Value,
) -> quark_core::Result<()> {
    validate_download_root(download_root).await?;
    let raw = params
        .get("localDir")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| Error::new("INVALID_ARG", "缺少下载目录"))?;
    let requested = Path::new(raw);
    if !requested.is_absolute() || requested != download_root {
        return Err(Error::new(
            "DOWNLOAD_PATH_NOT_ALLOWED",
            "Web 下载只能写入本服务创建的专用目录",
        ));
    }
    Ok(())
}

async fn validate_requeue_upload_paths(
    transfers: &TransferManager,
    upload_root: &Path,
    method: &str,
    params: &Value,
) -> quark_core::Result<()> {
    let requested_id = params
        .as_str()
        .or_else(|| params.get("id").and_then(Value::as_str));
    let snapshot = transfers.snapshot();
    let Some(tasks) = snapshot.as_array() else {
        return Ok(());
    };
    for task in tasks {
        if task["kind"] != "upload" || task["accountMatch"] != true {
            continue;
        }
        let status = task["status"].as_str().unwrap_or_default();
        let targeted = if matches!(method, "transfer.resumeAll" | "transfer.retryFailed") {
            match method {
                "transfer.resumeAll" => status == "paused",
                "transfer.retryFailed" => status == "error",
                _ => false,
            }
        } else if requested_id.is_some_and(|id| task["id"].as_str() == Some(id)) {
            match method {
                "transfer.resume" => matches!(status, "pending" | "paused"),
                "transfer.retry" => {
                    matches!(status, "pending" | "paused" | "error" | "canceled")
                }
                _ => false,
            }
        } else {
            false
        };
        if !targeted {
            continue;
        }
        let raw = task
            .get("localPath")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                Error::new(
                    "UPLOAD_PATH_NOT_ALLOWED",
                    "Web 模式检测到无法授权读取的旧上传任务，请先从任务列表移除",
                )
            })?;
        validate_staged_upload_paths(upload_root, json!({ "localPaths": [raw] }))
            .await
            .map_err(|_| {
                Error::new(
                    "UPLOAD_PATH_NOT_ALLOWED",
                    "Web 模式检测到无法授权读取的旧上传任务，请先从任务列表移除",
                )
            })?;
    }
    Ok(())
}

async fn validate_requeue_download_paths(
    transfers: &TransferManager,
    download_root: &Path,
    method: &str,
    params: &Value,
) -> quark_core::Result<()> {
    let requested_id = params
        .as_str()
        .or_else(|| params.get("id").and_then(Value::as_str));
    let snapshot = transfers.snapshot();
    let Some(tasks) = snapshot.as_array() else {
        return Ok(());
    };
    for task in tasks {
        if task["kind"] != "download" {
            continue;
        }
        let status = task["status"].as_str().unwrap_or_default();
        let targeted = if matches!(method, "transfer.resumeAll" | "transfer.retryFailed") {
            match method {
                "transfer.resumeAll" => status == "paused",
                "transfer.retryFailed" => status == "error",
                _ => false,
            }
        } else if requested_id.is_some_and(|id| task["id"].as_str() == Some(id)) {
            match method {
                "transfer.resume" => matches!(status, "pending" | "paused"),
                "transfer.retry" => {
                    matches!(status, "pending" | "paused" | "error" | "canceled")
                }
                _ => false,
            }
        } else {
            false
        };
        if !targeted {
            continue;
        }
        let raw = task
            .get("localDir")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                Error::new(
                    "DOWNLOAD_PATH_NOT_ALLOWED",
                    "Web 模式检测到不在专用下载目录内的旧任务，请移除后重新下载",
                )
            })?;
        let requested = json!({ "localDir": raw });
        if validate_download_local_dir(download_root, &requested)
            .await
            .is_err()
        {
            return Err(Error::new(
                "DOWNLOAD_PATH_NOT_ALLOWED",
                "Web 模式检测到不在专用下载目录内的旧任务，请移除后重新下载",
            ));
        }
    }
    Ok(())
}

async fn validate_staged_upload_entry(
    entry: &Path,
    canonical_root: &Path,
) -> quark_core::Result<()> {
    let mut pending = vec![entry.to_path_buf()];
    while let Some(path) = pending.pop() {
        let metadata = tokio::fs::symlink_metadata(&path)
            .await
            .map_err(|_| Error::new("NOT_FOUND", "Web 上传暂存项不存在"))?;
        let file_type = metadata.file_type();
        if !file_type.is_file() && !file_type.is_dir() {
            return Err(Error::new(
                "UPLOAD_PATH_NOT_ALLOWED",
                "Web 上传暂存项必须是普通文件或目录",
            ));
        }
        let canonical = tokio::fs::canonicalize(&path)
            .await
            .map_err(|_| Error::new("NOT_FOUND", "Web 上传暂存项不存在"))?;
        if !canonical.starts_with(canonical_root) {
            return Err(Error::new(
                "UPLOAD_PATH_NOT_ALLOWED",
                "Web 上传暂存项越出授权目录",
            ));
        }
        if file_type.is_dir() {
            let mut children = tokio::fs::read_dir(&path)
                .await
                .map_err(|_| Error::new("NOT_FOUND", "Web 上传暂存目录不可读取"))?;
            while let Some(child) = children
                .next_entry()
                .await
                .map_err(|_| Error::new("NOT_FOUND", "Web 上传暂存目录不可读取"))?
            {
                pending.push(child.path());
            }
        }
    }
    Ok(())
}

async fn download(state: &State, query: &str, head_only: bool) -> Reply {
    let not_found = || failure(StatusCode::NOT_FOUND, "NOT_FOUND", "下载文件不可用");
    let Some(id) = query
        .strip_prefix("task=")
        .filter(|v| uuid::Uuid::parse_str(v).is_ok())
    else {
        return not_found();
    };
    let path = match state.transfers.completed_download_path(id) {
        Ok(p) => p,
        Err(_) => {
            if let Ok(task) = state.transfers.task_status(id) {
                if task["kind"] == "download"
                    && task["status"] == "done"
                    && task["accountMatch"] == false
                {
                    return failure(
                        StatusCode::FORBIDDEN,
                        "ACCOUNT_MISMATCH",
                        "该文件属于之前的登录会话，无法在当前会话导出",
                    );
                }
            }
            return not_found();
        }
    };
    let mut open = tokio::fs::OpenOptions::new();
    open.read(true);
    #[cfg(unix)]
    open.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    let Ok(file) = open.open(&path).await else {
        return not_found();
    };
    let Ok(meta) = file.metadata().await else {
        return not_found();
    };
    if !meta.is_file() {
        return not_found();
    }
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("download");
    let name = percent_encoding::utf8_percent_encode(name, percent_encoding::NON_ALPHANUMERIC);
    let body = if head_only {
        drop(file);
        bytes(Vec::new())
    } else {
        StreamBody::new(ReaderStream::new(file).map_ok(Frame::data)).boxed_unsync()
    };
    let mut response = response(StatusCode::OK, "application/octet-stream", body);
    response
        .headers_mut()
        .insert(header::CONTENT_LENGTH, meta.len().into());
    response.headers_mut().insert(
        header::CONTENT_DISPOSITION,
        // A crafted file name can make the header value invalid; fall back to a plain
        // ASCII attachment disposition instead of panicking the response path.
        format!("attachment; filename*=UTF-8''{name}")
            .parse()
            .unwrap_or_else(|_| HeaderValue::from_static("attachment")),
    );
    response
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TempDir(PathBuf);
    impl TempDir {
        fn new() -> Self {
            let p = std::env::temp_dir().join(format!("qdl-web-test-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&p).unwrap();
            Self(p)
        }
        fn path(&self) -> &Path {
            &self.0
        }
    }
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn test_state(dir: &Path) -> Arc<State> {
        test_state_with_upload_tasks(dir, &[])
    }

    fn test_state_with_upload_tasks(dir: &Path, tasks: &[(&str, &str, &Path)]) -> Arc<State> {
        let core = Core::open_no_proxy(dir).unwrap();
        let uploads = dir.join("uploads");
        let downloads = dir.join("downloads");
        std::fs::create_dir_all(&downloads).unwrap();
        if !tasks.is_empty() {
            core.replace_cookies(json!([{
                "name": "fixture",
                "value": "synthetic",
                "domain": "quark.cn"
            }]))
            .unwrap();
            let account = core.account_key().unwrap();
            let records: Vec<Value> = tasks
                .iter()
                .map(|(id, status, local_path)| {
                    json!({
                        "id": id,
                        "kind": "upload",
                        "name": format!("{id}.bin"),
                        "size": 3,
                        "transferred": 0,
                        "status": status,
                        "attempts": 0,
                        "createdAt": 1,
                        "updatedAt": 1,
                        "localPath": local_path,
                        "pdirFid": "0",
                        "accountKey": account,
                        "checkpoint": {}
                    })
                })
                .collect();
            std::fs::write(
                dir.join("transfer-tasks.json"),
                serde_json::to_vec(&records).unwrap(),
            )
            .unwrap();
        }
        let transfers = TransferManager::open(core.clone()).unwrap();
        #[allow(clippy::default_constructed_unit_structs)]
        let hub = HubClient::new(core.clone(), HubConfig::from_env_or_default()).unwrap();
        let agent = AgentModule::new(core.clone(), transfers.clone());
        let features = FeatureSettings::new(
            core.clone(),
            agent.clone(),
            quark_core::diagnostics::Surface::Web,
        );
        let lock_path = dir.join("test.lock");
        let lock = std::fs::File::create(lock_path).unwrap();
        Arc::new(State {
            core,
            transfers,
            hub,
            agent,
            features,
            key: "0".repeat(64),
            session: "1".repeat(64),
            uploads,
            downloads,
            events: Mutex::new((0, VecDeque::new())),
            account: tokio::sync::RwLock::new(()),
            _lock: lock,
        })
    }

    #[tokio::test]
    async fn web_rpc_exposes_dec13_settings_defaults() {
        let dir = TempDir::new();
        let state = test_state(dir.path());
        let s = state
            .clone()
            .call("settings.get", Value::Null)
            .await
            .unwrap();
        assert!(s.get("downloadChannel").is_none());
        assert_eq!(s["uploadConcurrency"], 3);
        assert_eq!(s["uploadPartConcurrency"], 4);
        assert_eq!(
            s["downloadDir"].as_str().unwrap(),
            state.downloads.to_string_lossy().as_ref()
        );
    }

    #[tokio::test]
    async fn web_downloads_are_restricted_to_the_service_owned_directory() {
        let dir = TempDir::new();
        let state = test_state(dir.path());
        let selected = state
            .clone()
            .call("dialog.saveDir", Value::Null)
            .await
            .unwrap();
        assert_eq!(
            selected.as_str().unwrap(),
            state.downloads.to_string_lossy().as_ref()
        );

        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&outside).unwrap();
        let error = state
            .clone()
            .call(
                "transfer.download",
                json!({
                    "fids": ["fixture"],
                    "localDir": outside,
                    "names": ["fixture.bin"],
                    "sizes": [1]
                }),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "DOWNLOAD_PATH_NOT_ALLOWED");

        validate_download_local_dir(&state.downloads, &json!({ "localDir": state.downloads }))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn web_rpc_keepalive_reports_not_refreshed_when_logged_out() {
        let dir = TempDir::new();
        let state = test_state(dir.path());
        let out = state.call("auth.keepalive", Value::Null).await.unwrap();
        assert_eq!(out["ok"], false);
        assert_eq!(out["refreshed"], false);
    }

    #[tokio::test]
    async fn web_rpc_qr_poll_rejects_missing_token() {
        let dir = TempDir::new();
        let state = test_state(dir.path());
        let err = state.call("auth.qrPoll", json!({})).await.unwrap_err();
        assert_eq!(err.code, "INVALID_ARG");
    }

    #[tokio::test]
    async fn web_upload_rpc_only_accepts_files_staged_by_the_service() {
        let dir = TempDir::new();
        let uploads = dir.path().join("uploads");
        let batch = uuid::Uuid::new_v4().to_string();
        let nested = uploads.join(&batch).join("folder");
        std::fs::create_dir_all(&nested).unwrap();
        let staged = nested.join("staged.bin");
        std::fs::write(&staged, b"staged").unwrap();
        let empty = uploads.join(&batch).join("empty");
        std::fs::create_dir(&empty).unwrap();

        let accepted = validate_staged_upload_paths(
            &uploads,
            json!({
                "localPaths": [
                    staged.to_string_lossy(),
                    nested.to_string_lossy(),
                    empty.to_string_lossy()
                ]
            }),
        )
        .await
        .unwrap();
        assert_eq!(accepted["localPaths"][0], staged.to_string_lossy().as_ref());

        let outside = dir.path().join("outside.bin");
        std::fs::write(&outside, b"outside").unwrap();
        let error = validate_staged_upload_paths(
            &uploads,
            json!({ "localPaths": [outside.to_string_lossy()] }),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "UPLOAD_PATH_NOT_ALLOWED");

        let invalid_batch = uploads.join("not-a-batch").join("staged.bin");
        std::fs::create_dir_all(invalid_batch.parent().unwrap()).unwrap();
        std::fs::write(&invalid_batch, b"invalid").unwrap();
        let error = validate_staged_upload_paths(
            &uploads,
            json!({ "localPaths": [invalid_batch.to_string_lossy()] }),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, "UPLOAD_PATH_NOT_ALLOWED");

        #[cfg(unix)]
        {
            let link = uploads.join(&batch).join("outside-link");
            std::os::unix::fs::symlink(&outside, &link).unwrap();
            let error = validate_staged_upload_paths(
                &uploads,
                json!({ "localPaths": [link.to_string_lossy()] }),
            )
            .await
            .unwrap_err();
            assert_eq!(error.code, "UPLOAD_PATH_NOT_ALLOWED");

            let nested_link = nested.join("outside-link");
            std::os::unix::fs::symlink(&outside, &nested_link).unwrap();
            let error = validate_staged_upload_paths(
                &uploads,
                json!({ "localPaths": [nested.to_string_lossy()] }),
            )
            .await
            .unwrap_err();
            assert_eq!(error.code, "UPLOAD_PATH_NOT_ALLOWED");
        }
    }

    #[tokio::test]
    async fn web_restore_rechecks_upload_paths_for_single_and_batch_commands() {
        let dir = TempDir::new();
        let outside = dir.path().join("legacy-source.bin");
        std::fs::write(&outside, b"legacy").unwrap();
        let state = test_state_with_upload_tasks(
            dir.path(),
            &[
                ("legacy-paused", "paused", &outside),
                ("legacy-error", "error", &outside),
                ("legacy-pending", "pending", &outside),
            ],
        );
        assert!(state
            .transfers
            .snapshot()
            .as_array()
            .unwrap()
            .iter()
            .all(|task| task["accountMatch"] == true));

        for (method, params) in [
            ("transfer.resume", json!({ "id": "legacy-paused" })),
            ("transfer.resume", json!({ "id": "legacy-pending" })),
            ("transfer.retry", json!({ "id": "legacy-error" })),
            ("transfer.retry", json!({ "id": "legacy-pending" })),
            ("transfer.resumeAll", json!({})),
            ("transfer.retryFailed", json!({})),
        ] {
            let error = state.clone().call(method, params).await.unwrap_err();
            assert_eq!(
                error.code, "UPLOAD_PATH_NOT_ALLOWED",
                "{method} must reject host paths from restored records"
            );
        }
    }

    #[tokio::test]
    async fn web_restore_accepts_service_staged_upload_paths() {
        let dir = TempDir::new();
        let uploads = dir.path().join("uploads");
        let batch = uuid::Uuid::new_v4().to_string();
        let batch_dir = uploads.join(&batch);
        std::fs::create_dir_all(&batch_dir).unwrap();
        let staged = batch_dir.join("staged.bin");
        std::fs::write(&staged, b"staged").unwrap();
        let state = test_state_with_upload_tasks(
            dir.path(),
            &[
                ("staged-paused", "paused", &staged),
                ("staged-error", "error", &staged),
                ("staged-pending", "pending", &staged),
            ],
        );

        for (method, params) in [
            ("transfer.resume", json!({ "id": "staged-paused" })),
            ("transfer.resume", json!({ "id": "staged-pending" })),
            ("transfer.retry", json!({ "id": "staged-error" })),
            ("transfer.retry", json!({ "id": "staged-pending" })),
            ("transfer.resumeAll", json!({})),
            ("transfer.retryFailed", json!({})),
        ] {
            validate_requeue_upload_paths(&state.transfers, &state.uploads, method, &params)
                .await
                .unwrap_or_else(|error| panic!("{method} rejected staged path: {error}"));
        }
    }

    #[tokio::test]
    async fn web_profile_info_ai_lifecycle_and_error_hints_work() {
        let dir = TempDir::new();
        let state = test_state(dir.path());
        let info = state
            .clone()
            .call("app.profileInfo", Value::Null)
            .await
            .unwrap();
        assert_eq!(info["active"], dir.path().to_string_lossy().as_ref());
        assert_eq!(info["path"], dir.path().to_string_lossy().as_ref());
        assert_eq!(info["managed"], false);

        let blocked = state
            .clone()
            .call("agent.enable", Value::Null)
            .await
            .unwrap_err();
        assert_eq!(blocked.code, "FORBIDDEN");
        let inactive = state
            .clone()
            .call("chat.send", json!({"text":"hi"}))
            .await
            .unwrap_err();
        assert_eq!(inactive.code, "FEATURE_DISABLED");
        state
            .clone()
            .call("settings.set", json!({"aiBetaEnabled": true}))
            .await
            .unwrap();

        let err = state
            .clone()
            .call("chat.send", json!({ "text": "hi" }))
            .await
            .unwrap_err();
        assert!(
            err.message.contains("提示："),
            "S11: Web 端不得丢失 hint: {}",
            err.message
        );

        let orphan = state.uploads.join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&orphan).unwrap();
        std::fs::write(orphan.join("stale.bin"), b"123").unwrap();
        cleanup_orphan_web_uploads_sync(
            &state.uploads,
            &state.transfers.referenced_upload_paths(),
            Duration::from_secs(0),
        );
        assert!(!orphan.exists());
    }
}
