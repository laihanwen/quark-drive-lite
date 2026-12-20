#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use quark_app::{agent::AgentModule, settings::FeatureSettings};
use quark_core::{
    hub::{HubClient, HubConfig},
    Core, Error, Result,
};
use quark_transfer::TransferManager;
use serde_json::{json, Value};
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Condvar, Mutex,
    },
    time::Duration,
};
use tauri::{Emitter, Manager};

#[macro_use]
mod ipc_and_updates;
#[cfg(debug_assertions)]
use ipc_and_updates::login;
use ipc_and_updates::{
    apply_native_theme, preview_bytes, qk_call, show_startup_notice, smoke_report,
};

mod window_lifecycle;
#[cfg(debug_assertions)]
use window_lifecycle::spawn_background_release_self_test;
#[cfg(test)]
use window_lifecycle::CloseDisposition;
use window_lifecycle::{
    attach_main_window_handlers, hide_main_to_tray, request_show_or_create_main, setup_tray,
};

mod desktop_locale;
mod profile_location;
mod update_receipt;
mod webview_metrics;
#[cfg(target_os = "windows")]
mod windows_session;
use desktop_locale::text as native_text;

#[cfg(target_os = "linux")]
mod linux_desktop;

type BackgroundReleaseAck = Arc<Mutex<Option<(u64, Option<bool>)>>>;

#[derive(Clone)]
struct State {
    core: Core,
    transfers: TransferManager,
    /// Agent 子系统（工具层 + 网关 + 内置对话）。
    agent: Arc<AgentModule>,
    features: Arc<FeatureSettings>,
    /// 可选作者服务器客户端（默认关闭，未开启时零外传）。
    hub: HubClient,
    /// L2 前端签名热更新状态与看门狗确认标记。
    hot_ui_confirmed: Arc<AtomicBool>,
    hot_ui_active: Arc<AtomicBool>,
    hot_ui_generation: Arc<AtomicU64>,
    shutting_down: Arc<AtomicBool>,
    main_released: Arc<AtomicBool>,
    main_release_generation: Arc<AtomicU64>,
    explicit_exit_requested: Arc<AtomicBool>,
    expected_background_release_exits: Arc<AtomicU64>,
    background_release_exit_notify: Arc<tokio::sync::Notify>,
    window_restore_scheduled: Arc<AtomicBool>,
    window_restore_requested: Arc<AtomicBool>,
    main_ui_ready: Arc<AtomicBool>,
    pending_open_view: Arc<Mutex<Option<Value>>>,
    pending_close_request: Arc<Mutex<Option<Value>>>,
    window_ops: Arc<tokio::sync::Mutex<()>>,
    background_release_ack: BackgroundReleaseAck,
    background_release_notify: Arc<tokio::sync::Notify>,
    tray_available: Arc<AtomicBool>,
    system_shutdown: Arc<AtomicBool>,
    shutdown: ShutdownCoordinator,
    lifecycle_metrics: Arc<webview_metrics::LifecycleMetrics>,
    login: Arc<AtomicBool>,
    logging_out: Arc<AtomicBool>,
    login_generation: Arc<AtomicU64>,
    account_control: Arc<tokio::sync::Mutex<()>>,
    last_unarchive: Arc<std::sync::Mutex<Option<(u64, Value)>>>,
    profile_location: Arc<profile_location::ProfileLocation>,
    managed_update_package: Arc<tokio::sync::Mutex<Option<tempfile::TempDir>>>,
    #[cfg(target_os = "linux")]
    linux_runtime: Value,
    _profile_lock: Arc<std::fs::File>,
}

pub(crate) fn request_explicit_exit(app: &tauri::AppHandle) {
    if let Some(state) = app.try_state::<State>() {
        state.explicit_exit_requested.store(true, Ordering::SeqCst);
    }
    app.exit(0);
}

fn consume_expected_background_release_exit(
    code: Option<i32>,
    explicit: bool,
    expected: &AtomicU64,
) -> bool {
    if code.is_some() || explicit {
        return false;
    }
    expected
        .try_update(Ordering::AcqRel, Ordering::Acquire, |count| {
            count.checked_sub(1)
        })
        .is_ok()
}

#[derive(Clone)]
struct ShutdownCoordinator(Arc<ShutdownCoordinatorInner>);

struct ShutdownCoordinatorInner {
    started: AtomicBool,
    done: AtomicBool,
    wait_lock: Mutex<()>,
    wait_cv: Condvar,
    session_report: Mutex<Option<Value>>,
}

impl Default for ShutdownCoordinator {
    fn default() -> Self {
        Self(Arc::new(ShutdownCoordinatorInner {
            started: AtomicBool::new(false),
            done: AtomicBool::new(false),
            wait_lock: Mutex::new(()),
            wait_cv: Condvar::new(),
            session_report: Mutex::new(None),
        }))
    }
}

impl ShutdownCoordinator {
    fn is_done(&self) -> bool {
        self.0.done.load(Ordering::SeqCst)
    }

    fn wait_for(&self, timeout: Duration) -> bool {
        let deadline = std::time::Instant::now() + timeout;
        let mut ready = self
            .0
            .wait_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            if self.is_done() {
                return true;
            }
            let Some(remaining) = deadline.checked_duration_since(std::time::Instant::now()) else {
                return false;
            };
            if remaining.is_zero() {
                return false;
            }
            let (next, _) = self
                .0
                .wait_cv
                .wait_timeout(ready, remaining)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ready = next;
        }
    }

    fn begin(&self, app: &tauri::AppHandle, system_shutdown: bool) {
        if self.0.started.swap(true, Ordering::SeqCst) {
            return;
        }
        let Some(state) = app.try_state::<State>() else {
            self.finish();
            return;
        };
        state.shutting_down.store(true, Ordering::SeqCst);
        if system_shutdown {
            state.system_shutdown.store(true, Ordering::SeqCst);
        }
        if let Some(main) = app.get_webview_window("main") {
            let _ = main.hide();
        }
        sync_floating_window(app, "float-ball", false);
        sync_floating_window(app, "float-unarchive", false);
        let coordinator = self.clone();
        let handle = app.clone();
        let manager = state.transfers.clone();
        let agent = state.agent.clone();
        let features = state.features.clone();
        let hub = state.hub.clone();
        tauri::async_runtime::spawn(async move {
            let started = std::time::Instant::now();
            let (pause_limit, flush_limit, service_limit) = if system_shutdown {
                (
                    Duration::from_millis(1_500),
                    Duration::from_millis(900),
                    Duration::from_millis(250),
                )
            } else {
                (
                    Duration::from_secs(8),
                    Duration::from_secs(2),
                    Duration::from_secs(2),
                )
            };
            let pause_status = match tokio::time::timeout(pause_limit, manager.pause_all()).await {
                Ok(Ok(())) => "ok",
                Ok(Err(_)) => "error",
                Err(_) => "timeout",
            };
            let flush_status =
                match tokio::time::timeout(flush_limit, manager.flush_pending()).await {
                    Ok(Ok(())) => "ok",
                    Ok(Err(_)) => "error",
                    Err(_) => "timeout",
                };
            if !system_shutdown && hub.is_opted_in() && hub.pending_sample_count() > 0 {
                let _ = tokio::time::timeout(
                    Duration::from_secs(2),
                    hub.flush_transfer_telemetry(env!("CARGO_PKG_VERSION")),
                )
                .await;
            }
            let service_status = match tokio::time::timeout(service_limit, async {
                features.shutdown().await;
                agent.stop().await;
            })
            .await
            {
                Ok(_) => "ok",
                Err(_) => "timeout",
            };
            if system_shutdown {
                if let Ok(mut report) = coordinator.0.session_report.lock() {
                    *report = Some(json!({
                        "event": "session_end",
                        "pauseStatus": pause_status,
                        "flushStatus": flush_status,
                        "serviceStatus": service_status,
                        "elapsedMs": started.elapsed().as_millis() as u64
                    }));
                }
            }
            coordinator.finish();
            if !system_shutdown {
                handle.exit(0);
            }
        });
    }

    fn finish(&self) {
        self.0.done.store(true, Ordering::SeqCst);
        let _guard = self
            .0
            .wait_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.0.wait_cv.notify_all();
    }

    fn write_session_report(&self, path: &std::ffi::OsStr, coordinator_completed: bool) {
        let mut report = self
            .0
            .session_report
            .lock()
            .ok()
            .and_then(|mut report| report.take())
            .unwrap_or_else(|| json!({ "event": "session_end", "elapsedMs": null }));
        report["coordinatorCompleted"] = json!(coordinator_completed);
        let _ = std::fs::write(path, serde_json::to_vec(&report).unwrap_or_default());
    }
}

const HOT_UI_CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' qdl-media: http://qdl-media.localhost https://qdl-media.localhost data:; media-src 'self' blob: qdl-media: http://qdl-media.localhost https://qdl-media.localhost; connect-src ipc: http://ipc.localhost https://ipc.localhost; object-src 'none'; frame-src 'none'; base-uri 'none'; form-action 'none'";

fn hot_ui_entry_url() -> tauri::Url {
    #[cfg(target_os = "windows")]
    let raw = "http://qdl-ui.localhost/index.html";
    #[cfg(not(target_os = "windows"))]
    let raw = "qdl-ui://localhost/index.html";
    tauri::Url::parse(raw).expect("valid hot-ui url")
}

fn builtin_ui_entry_url() -> tauri::Url {
    #[cfg(target_os = "windows")]
    let raw = "http://tauri.localhost/index.html";
    #[cfg(not(target_os = "windows"))]
    let raw = "tauri://localhost/index.html";
    tauri::Url::parse(raw).expect("valid builtin url")
}

fn ui_url_for_page(page: &str, hot_active: bool) -> tauri::WebviewUrl {
    if hot_active {
        #[cfg(target_os = "windows")]
        let raw = format!("http://qdl-ui.localhost/{page}");
        #[cfg(not(target_os = "windows"))]
        let raw = format!("qdl-ui://localhost/{page}");
        tauri::WebviewUrl::External(tauri::Url::parse(&raw).expect("valid hot-ui page url"))
    } else {
        tauri::WebviewUrl::App(page.into())
    }
}

fn floating_page_for_label(label: &str) -> Option<&'static str> {
    match label {
        "float-ball" => Some("float-ball.html"),
        "float-unarchive" => Some("float-unarchive.html"),
        _ => None,
    }
}

fn floating_uses_hot_ui(app: &tauri::AppHandle, page: &str, hot_active: bool) -> bool {
    hot_active
        && app.try_state::<State>().is_some_and(|st| {
            quark_core::hot_ui::read_verified_asset(&st.core.profile_dir(), page).is_some()
        })
}

fn sync_floating_windows_ui_origin(app: &tauri::AppHandle, hot_active: bool) {
    for label in ["float-ball", "float-unarchive"] {
        let Some(page) = floating_page_for_label(label) else {
            continue;
        };
        let Some(win) = app.get_webview_window(label) else {
            continue;
        };
        let use_hot = floating_uses_hot_ui(app, page, hot_active);
        let url_str = if use_hot {
            #[cfg(target_os = "windows")]
            {
                format!("http://qdl-ui.localhost/{page}")
            }
            #[cfg(not(target_os = "windows"))]
            {
                format!("qdl-ui://localhost/{page}")
            }
        } else {
            #[cfg(target_os = "windows")]
            {
                format!("http://tauri.localhost/{page}")
            }
            #[cfg(not(target_os = "windows"))]
            {
                format!("tauri://localhost/{page}")
            }
        };
        if let Ok(url) = tauri::Url::parse(&url_str) {
            let _ = win.navigate(url);
        }
    }
}

fn arm_hot_ui_watchdog(
    app: tauri::AppHandle,
    window: tauri::WebviewWindow,
    profile: PathBuf,
    confirmed: Arc<AtomicBool>,
    active: Arc<AtomicBool>,
    generation: Arc<AtomicU64>,
    hub: HubClient,
) {
    let expected_gen = generation.fetch_add(1, Ordering::SeqCst) + 1;
    confirmed.store(false, Ordering::SeqCst);
    active.store(true, Ordering::SeqCst);
    tauri::async_runtime::spawn(async move {
        tokio::time::sleep(Duration::from_secs(8)).await;
        if generation.load(Ordering::SeqCst) == expected_gen
            && active.load(Ordering::SeqCst)
            && !confirmed.load(Ordering::SeqCst)
        {
            quark_core::hot_ui::rollback(&profile, env!("CARGO_PKG_VERSION"), true);
            active.store(false, Ordering::SeqCst);
            hub.record_event(
                "warn",
                "hot_ui",
                Some("HOT_UI_ROLLBACK"),
                "hot UI boot watchdog timed out; rolled back to built-in UI",
            );
            let _ = window.navigate(builtin_ui_entry_url());
            sync_floating_windows_ui_origin(&app, false);
        }
    });
}

fn shell_error(e: impl std::fmt::Display) -> Error {
    Error::new("SYSTEM", e.to_string())
}

fn file_action_error(action: &str, error: &std::io::Error) -> Error {
    use std::io::ErrorKind;
    let reason = match error.kind() {
        ErrorKind::NotFound => native_text("not_found"),
        ErrorKind::PermissionDenied => native_text("denied"),
        ErrorKind::AlreadyExists => native_text("exists"),
        ErrorKind::InvalidInput => native_text("invalid"),
        _ => native_text("other"),
    };
    let message = match error.raw_os_error() {
        Some(code) => format!("{action}: {reason} ({code})"),
        None => format!("{action}: {reason}"),
    };
    Error::new("SYSTEM", message)
}

fn is_local_origin(window: &tauri::WebviewWindow) -> bool {
    window.url().is_ok_and(|u| {
        u.scheme() == "tauri"
            || u.scheme() == "qdl-ui"
            || ((u.scheme() == "http" || u.scheme() == "https")
                && matches!(u.host_str(), Some("tauri.localhost" | "qdl-ui.localhost")))
    })
}

fn trusted(window: &tauri::WebviewWindow) -> bool {
    window.label() == "main" && is_local_origin(window)
}

fn trusted_floating(window: &tauri::WebviewWindow, method: &str) -> bool {
    matches!(window.label(), "float-ball" | "float-unarchive")
        && is_local_origin(window)
        && matches!(
            method,
            "app.openView"
                | "float.close"
                | "float.unarchiveState"
                | "settings.get"
                | "transfer.list"
                | "transfer.activity"
        )
}

fn sync_floating_window(app: &tauri::AppHandle, label: &str, enabled: bool) {
    if !enabled {
        if let Some(w) = app.get_webview_window(label) {
            let _ = w.close();
        }
        return;
    }
    if let Some(w) = app.get_webview_window(label) {
        let _ = w.show();
        return;
    }
    let (page, title, width, height, setting_key) = match label {
        "float-ball" => (
            "float-ball.html",
            "传输悬浮球",
            242.0,
            62.0,
            "floatingTransferBall",
        ),
        "float-unarchive" => (
            "float-unarchive.html",
            "云解压悬浮窗",
            328.0,
            172.0,
            "floatingUnarchiveWindow",
        ),
        _ => return,
    };
    let use_hot = app
        .try_state::<State>()
        .is_some_and(|st| floating_uses_hot_ui(app, page, st.hot_ui_active.load(Ordering::SeqCst)));
    if let Ok(win) = tauri::WebviewWindowBuilder::new(app, label, ui_url_for_page(page, use_hot))
        .title(title)
        .inner_size(width, height)
        .resizable(false)
        .decorations(false)
        .always_on_top(true)
        .skip_taskbar(true)
        .build()
    {
        let close_app = app.clone();
        win.on_window_event(move |event| {
            if let tauri::WindowEvent::CloseRequested { .. } = event {
                if let Some(st) = close_app.try_state::<State>() {
                    if st.shutting_down.load(Ordering::SeqCst) {
                        return;
                    }
                    if st
                        .core
                        .settings()
                        .get(setting_key)
                        .and_then(|v| v.as_bool())
                        == Some(true)
                    {
                        let _ = st.core.set_settings(json!({ setting_key: false }));
                        let _ = close_app.emit_to("main", "qk:settings-sync", st.core.settings());
                    }
                }
            }
        });
    }
}

fn exit_startup_gracefully(app: &tauri::App, already_running: bool, message: &str) -> ! {
    if let Some(main_win) = app.get_webview_window("main") {
        let _ = main_win.hide();
    }
    show_startup_notice(
        native_text(if already_running {
            "running_title"
        } else {
            "error_title"
        }),
        message,
        !already_running,
    );
    std::process::exit(if already_running { 0 } else { 1 });
}

fn main() {
    let begun = std::time::Instant::now();
    #[cfg(target_os = "linux")]
    linux_desktop::configure_rendering();
    let context = tauri::generate_context!();
    #[cfg(debug_assertions)]
    let context = {
        let mut context = context;
        if std::env::var_os("QK_SMOKE_REPORT").is_some()
            && std::env::var_os("QK_SMOKE_DESKTOP").is_none()
            && std::env::var_os("QK_SMOKE_VISIBLE").is_none()
        {
            for window in &mut context.config_mut().app.windows {
                window.visible = false;
                window.focus = false;
            }
        }
        context
    };
    let mut app_builder = tauri::Builder::default();
    // Smoke runs against an isolated profile and must not hand off to a
    // developer's already-running installed instance.
    if std::env::var_os("QK_SMOKE_REPORT").is_none() {
        app_builder = app_builder.plugin(tauri_plugin_single_instance::init(|app, _args, _cwd| {
            request_show_or_create_main(app);
        }));
    }
    let app = app_builder
        .plugin(tauri_plugin_notification::init())
        .register_asynchronous_uri_scheme_protocol("qdl-media", |ctx, request, responder| {
            let core = ctx
                .app_handle()
                .try_state::<State>()
                .map(|s| s.core.clone());
            let trusted_view = ctx.webview_label() == "main";
            tauri::async_runtime::spawn(async move {
                let part = match core {
                    Some(core)
                        if trusted_view && matches!(request.method().as_str(), "GET" | "HEAD") =>
                    {
                        let range = request.headers().get("range").and_then(|v| v.to_str().ok());
                        core.preview_part(
                            request.uri().path().trim_start_matches('/'),
                            range,
                            request.method() == "HEAD",
                        )
                        .await
                    }
                    _ => quark_core::preview::Part::error(403),
                };
                let mut response = tauri::http::Response::builder()
                    .status(part.status)
                    .header("Content-Type", part.mime)
                    .header("Accept-Ranges", "bytes")
                    .header("Content-Length", part.length)
                    .header("Cache-Control", "no-store")
                    .header("X-Content-Type-Options", "nosniff");
                if let Some(range) = part.content_range {
                    response = response.header("Content-Range", range);
                }
                responder.respond(response.body(part.bytes).unwrap_or_default());
            });
        })
        .register_uri_scheme_protocol("qdl-ui", |ctx, request| {
            let profile = ctx
                .app_handle()
                .try_state::<State>()
                .map(|s| s.core.profile_dir());
            if let Some(dir) = profile {
                if let Some((bytes, mime)) =
                    quark_core::hot_ui::read_verified_asset(&dir, request.uri().path())
                {
                    if let Ok(resp) = tauri::http::Response::builder()
                        .status(200)
                        .header("Content-Type", mime)
                        .header("Cache-Control", "no-store")
                        .header("X-Content-Type-Options", "nosniff")
                        .header("Content-Security-Policy", HOT_UI_CSP)
                        .body(bytes)
                    {
                        return resp;
                    }
                }
            }
            tauri::http::Response::builder()
                .status(404)
                .header("Content-Type", "text/plain; charset=utf-8")
                .body(b"hot-ui asset not found".to_vec())
                .unwrap()
        })
        .invoke_handler(tauri::generate_handler![
            qk_call,
            preview_bytes,
            smoke_report
        ])
        .setup(move |app| {
            #[cfg(not(target_os = "windows"))]
            let install_menu = || -> tauri::Result<()> {
                #[cfg(target_os = "macos")]
                let file_label =
                    desktop_locale::macos_text("MenuCommands", "File", native_text("file"));
                #[cfg(not(target_os = "macos"))]
                let file_label = native_text("file");
                let quit_item =
                    tauri::menu::MenuItemBuilder::with_id("app-menu-quit", native_text("quit"))
                        .build(app)?;
                let file_menu = tauri::menu::SubmenuBuilder::new(app, file_label)
                    .item(&quit_item)
                    .build()?;
                #[cfg(target_os = "macos")]
                let app_menu = {
                    let menu_text = |key, fallback| {
                        desktop_locale::macos_text("MenuCommands", key, native_text(fallback))
                    };
                    let edit_menu = tauri::menu::SubmenuBuilder::new(app, native_text("edit"))
                        .undo_with_text(native_text("undo"))
                        .redo_with_text(native_text("redo"))
                        .separator()
                        .cut_with_text(menu_text("Cut", "cut"))
                        .copy_with_text(menu_text("Copy", "copy"))
                        .paste_with_text(menu_text("Paste", "paste"))
                        .select_all_with_text(menu_text("Select All", "select_all"))
                        .build()?;
                    tauri::menu::MenuBuilder::new(app)
                        .item(&file_menu)
                        .item(&edit_menu)
                        .build()?
                };
                #[cfg(not(target_os = "macos"))]
                let app_menu = tauri::menu::MenuBuilder::new(app)
                    .item(&file_menu)
                    .build()?;
                app.set_menu(app_menu)?;
                app.on_menu_event(|app, event| {
                    if event.id().as_ref() == "app-menu-quit" {
                        request_explicit_exit(app);
                    }
                });
                Ok(())
            };
            #[cfg(not(target_os = "windows"))]
            if install_menu().is_err() {
                exit_startup_gracefully(app, false, native_text("desktop_init"));
            }
            let profile_start = std::time::Instant::now();
            let override_path = std::env::var_os("QK_PROFILE_DIR").map(PathBuf::from);
            let default = app.path().app_data_dir().unwrap_or_else(|_| {
                exit_startup_gracefully(app, false, native_text("profile_path"));
            });
            let config = app.path().app_config_dir().unwrap_or_else(|_| {
                exit_startup_gracefully(app, false, native_text("profile_path"));
            });
            let mut profile_location =
                profile_location::ProfileLocation::open(default, config, override_path)
                    .unwrap_or_else(|err| {
                        if err.code == "PROFILE_IN_USE" {
                            exit_startup_gracefully(app, true, native_text("running_body"));
                        }
                        exit_startup_gracefully(app, false, &err.message);
                    });
            let profile = profile_location.path().to_owned();
            if let Ok(meta) = std::fs::symlink_metadata(&profile) {
                if !meta.file_type().is_dir() {
                    exit_startup_gracefully(app, false, native_text("profile_type"));
                }
            }
            if let Err(e) = std::fs::create_dir_all(&profile) {
                exit_startup_gracefully(
                    app,
                    false,
                    &file_action_error(native_text("profile_create"), &e).message,
                );
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if let Err(e) =
                    std::fs::set_permissions(&profile, std::fs::Permissions::from_mode(0o700))
                {
                    exit_startup_gracefully(
                        app,
                        false,
                        &file_action_error(native_text("profile_permissions"), &e).message,
                    );
                }
            }
            let profile_lock =
                profile_location::lock(&profile.join("app.lock")).unwrap_or_else(|err| {
                    if err.code == "PROFILE_IN_USE" {
                        exit_startup_gracefully(app, true, native_text("running_body"));
                    }
                    exit_startup_gracefully(app, false, &err.message);
                });
            let is_replacement_boot = std::env::var_os("QDL_REPLACEMENT_STAGE").is_some()
                || std::env::var_os("QDL_MAC_UPDATE_STAGE").is_some();
            let profile_lock = if is_replacement_boot && profile_location.has_pending() {
                profile_location.defer_pending("系统更新完成后的下次重启将执行资料目录迁移");
                profile_lock
            } else {
                profile_location.apply_pending(profile_lock)
            };
            let profile = profile_location.path().to_owned();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if let Err(e) =
                    std::fs::set_permissions(&profile, std::fs::Permissions::from_mode(0o700))
                {
                    exit_startup_gracefully(
                        app,
                        false,
                        &file_action_error(native_text("profile_permissions"), &e).message,
                    );
                }
            }
            quark_core::diagnostics::install_panic_breadcrumb(profile.clone());
            let core_start = std::time::Instant::now();
            let core = match Core::open(profile.clone()) {
                Ok(c) => c,
                Err(e) => exit_startup_gracefully(
                    app,
                    false,
                    &format!("{} ({})", native_text("core_init"), e.code),
                ),
            };
            let initial_theme = core
                .settings()
                .get("theme")
                .and_then(Value::as_str)
                .unwrap_or("system")
                .to_owned();
            let queue_start = std::time::Instant::now();
            let transfers = match TransferManager::open(core.clone()) {
                Ok(t) => t,
                Err(e) => exit_startup_gracefully(
                    app,
                    false,
                    &format!("{} ({})", native_text("transfer_init"), e.code),
                ),
            };
            let hub_start = std::time::Instant::now();
            let hub = match HubClient::new(core.clone(), HubConfig::from_env_or_default()) {
                Ok(h) => h,
                Err(e) => exit_startup_gracefully(
                    app,
                    false,
                    &format!("{} ({})", native_text("hub_init"), e.code),
                ),
            };
            {
                let hub_obs = hub.clone();
                transfers.set_observer(Arc::new(move |sample| {
                    hub_obs.record_transfer_sample(sample);
                }));
                let hub_flusher = hub.clone();
                tauri::async_runtime::spawn(async move {
                    hub_flusher
                        .run_telemetry_flusher_loop(env!("CARGO_PKG_VERSION"))
                        .await;
                });
            }
            let agent_start = std::time::Instant::now();
            let agent = AgentModule::new(core.clone(), transfers.clone());
            let features = FeatureSettings::new(
                core.clone(),
                agent.clone(),
                quark_core::diagnostics::Surface::Desktop,
            );
            let init_ms = begun.elapsed().as_millis() as u64;
            hub.record_event_rich(
                if init_ms >= 4000 { "warn" } else { "info" },
                "startup",
                Some("NATIVE_INIT"),
                "",
                None,
                None,
                Some(init_ms),
                Some(json!({
                    "surface": "desktop",
                    "nativeInitMs": init_ms,
                    "profileMs": core_start.duration_since(profile_start).as_millis() as u64,
                    "coreMs": queue_start.duration_since(core_start).as_millis() as u64,
                    "queueOpenMs": hub_start.duration_since(queue_start).as_millis() as u64,
                    "hubInitMs": agent_start.duration_since(hub_start).as_millis() as u64,
                    "agentInitMs": agent_start.elapsed().as_millis() as u64,
                })),
            );
            let state = State {
                core,
                transfers: transfers.clone(),
                agent: agent.clone(),
                features: features.clone(),
                hub,
                hot_ui_confirmed: Arc::new(AtomicBool::new(false)),
                hot_ui_active: Arc::new(AtomicBool::new(false)),
                hot_ui_generation: Arc::new(AtomicU64::new(0)),
                shutting_down: Arc::new(AtomicBool::new(false)),
                main_released: Arc::new(AtomicBool::new(false)),
                main_release_generation: Arc::new(AtomicU64::new(0)),
                explicit_exit_requested: Arc::new(AtomicBool::new(false)),
                expected_background_release_exits: Arc::new(AtomicU64::new(0)),
                background_release_exit_notify: Arc::new(tokio::sync::Notify::new()),
                window_restore_scheduled: Arc::new(AtomicBool::new(false)),
                window_restore_requested: Arc::new(AtomicBool::new(false)),
                main_ui_ready: Arc::new(AtomicBool::new(false)),
                pending_open_view: Arc::new(Mutex::new(None)),
                pending_close_request: Arc::new(Mutex::new(None)),
                window_ops: Arc::new(tokio::sync::Mutex::new(())),
                background_release_ack: Arc::new(Mutex::new(None)),
                background_release_notify: Arc::new(tokio::sync::Notify::new()),
                tray_available: Arc::new(AtomicBool::new(false)),
                system_shutdown: Arc::new(AtomicBool::new(false)),
                shutdown: ShutdownCoordinator::default(),
                lifecycle_metrics: Arc::new(webview_metrics::LifecycleMetrics::default()),
                login: Arc::new(AtomicBool::new(false)),
                logging_out: Arc::new(AtomicBool::new(false)),
                login_generation: Arc::new(AtomicU64::new(0)),
                account_control: Arc::new(tokio::sync::Mutex::new(())),
                last_unarchive: Arc::new(std::sync::Mutex::new(None)),
                profile_location: Arc::new(profile_location),
                managed_update_package: Arc::new(tokio::sync::Mutex::new(None)),
                #[cfg(target_os = "linux")]
                linux_runtime: linux_desktop::runtime_info(),
                _profile_lock: Arc::new(profile_lock),
            };
            let main_window = app.get_webview_window("main").unwrap_or_else(|| {
                exit_startup_gracefully(app, false, native_text("desktop_init"))
            });
            apply_native_theme(app.handle(), &initial_theme);
            attach_main_window_handlers(&main_window, app.handle());
            app.manage(state.clone());
            #[cfg(target_os = "windows")]
            {
                windows_session::install_anchor(app.handle()).unwrap_or_else(|_| {
                    exit_startup_gracefully(app, false, native_text("desktop_init"))
                });
                // While the main window exists it should intercept session
                // messages before tao can call process::exit. The hidden anchor
                // continues doing that after background WebView release.
                windows_session::install(&main_window, app.handle());
            }
            if setup_tray(app.handle()).is_ok() {
                state.tray_available.store(true, Ordering::SeqCst);
            }
            #[cfg(debug_assertions)]
            spawn_background_release_self_test(app.handle());
            // L2: activate Ed25519+SHA-256 verified hot-UI bundle if staged & compatible, guarded by 8s watchdog.
            if std::env::var_os("QK_SMOKE_REPORT").is_none() {
                if let Some(hot_ver) =
                    quark_core::hot_ui::prepare_boot(&profile, env!("CARGO_PKG_VERSION"))
                {
                    state.hub.record_event(
                        "info",
                        "hot_ui",
                        Some("HOT_UI_BOOT"),
                        &format!("activating verified UI hotfix {hot_ver}"),
                    );
                    arm_hot_ui_watchdog(
                        app.handle().clone(),
                        main_window.clone(),
                        profile.clone(),
                        state.hot_ui_confirmed.clone(),
                        state.hot_ui_active.clone(),
                        state.hot_ui_generation.clone(),
                        state.hub.clone(),
                    );
                    let _ = main_window.navigate(hot_ui_entry_url());
                }
            }
            let init_settings = state.core.settings();
            if init_settings["floatingTransferBall"].as_bool() == Some(true) {
                sync_floating_window(app.handle(), "float-ball", true);
            }
            if quark_core::features::Feature::ArchiveFloat.enabled(&init_settings) {
                sync_floating_window(app.handle(), "float-unarchive", true);
            }
            tauri::async_runtime::spawn(async move {
                features.restore().await;
                let _ = agent.restore().await;
            });
            let hot_ui_active = state.hot_ui_active.clone();
            #[cfg(debug_assertions)]
            if std::env::var_os("QK_LOGIN_ON_START").is_some() {
                let login_handle = app.handle().clone();
                tauri::async_runtime::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    if let Err(e) = login(login_handle.clone(), state).await {
                        let _ = login_handle.emit_to(
                            "main",
                            "qk:toast",
                            json!({"level":"error","message":e.message}),
                        );
                    }
                });
            }
            let handle = app.handle().clone();
            tauri::async_runtime::spawn(async move {
                let mut last_rev = transfers.revision();
                let mut last_emit = tokio::time::Instant::now()
                    .checked_sub(Duration::from_secs(1))
                    .unwrap_or_else(tokio::time::Instant::now);
                loop {
                    let next_rev = transfers.wait_change(last_rev).await;
                    let elapsed = last_emit.elapsed();
                    if elapsed < Duration::from_millis(150) {
                        tokio::time::sleep(Duration::from_millis(150) - elapsed).await;
                    }
                    last_rev = transfers.revision().max(next_rev);
                    let _ = handle.emit_to("main", "qk:transfer-revision", last_rev);
                    if hot_ui_active.load(Ordering::SeqCst) {
                        // Previously signed UI bundles may still consume the legacy array.
                        let _ = handle.emit_to("main", "qk:transfer-update", transfers.snapshot());
                    }
                    if handle.get_webview_window("float-ball").is_some() {
                        let _ = handle.emit_to(
                            "float-ball",
                            "qk:transfer-activity",
                            transfers.activity(),
                        );
                    }
                    last_emit = tokio::time::Instant::now();
                }
            });
            #[cfg(debug_assertions)]
            if std::env::var_os("QK_SMOKE_REPORT").is_some() {
                if let Some(w) = app.get_webview_window("main") {
                    tauri::async_runtime::spawn(async move {
                        tokio::time::sleep(Duration::from_secs(3)).await;
                        let source = std::env::var("QK_SMOKE_SOURCE").unwrap_or_default();
                        let desktop = std::env::var_os("QK_SMOKE_DESKTOP").is_some();
                        let _ = w.eval(format!(
                            "window.__qkSmokeRoot={}; window.__qkSmokeDesktop={desktop};\n{}",
                            json!(source),
                            include_str!("smoke.js")
                        ));
                    });
                }
            }
            Ok(())
        })
        .build(context);
    let app = match app {
        Ok(app) => app,
        Err(_) => {
            show_startup_notice(
                native_text("error_title"),
                native_text("desktop_init"),
                true,
            );
            std::process::exit(1);
        }
    };
    app.run(move |app, event| {
        if let tauri::RunEvent::ExitRequested { code, api, .. } = event {
            let Some(state) = app.try_state::<State>() else {
                api.prevent_exit();
                return;
            };
            if state.system_shutdown.load(Ordering::SeqCst) {
                if !state.shutdown.is_done() {
                    api.prevent_exit();
                }
                return;
            }
            let explicit_exit = state.explicit_exit_requested.swap(false, Ordering::SeqCst);
            if consume_expected_background_release_exit(
                code,
                explicit_exit,
                &state.expected_background_release_exits,
            ) {
                api.prevent_exit();
                state.background_release_exit_notify.notify_waiters();
                return;
            }
            if state.shutdown.is_done() {
                return;
            }
            api.prevent_exit();
            state.shutdown.begin(app, false);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::{consume_expected_background_release_exit, CloseDisposition};
    #[cfg(unix)]
    use crate::ipc_and_updates::{create_private_update_stage, report_update_ready};
    use crate::ipc_and_updates::{windows_explorer_exit_ok, windows_explorer_select_arg};
    use serde_json::json;
    use std::path::Path;
    use std::sync::atomic::{AtomicU64, Ordering};

    #[test]
    fn background_release_exit_is_distinct_from_explicit_quit() {
        let expected = AtomicU64::new(1);
        assert!(consume_expected_background_release_exit(
            None, false, &expected
        ));
        assert_eq!(expected.load(Ordering::SeqCst), 0);

        let expected = AtomicU64::new(1);
        assert!(!consume_expected_background_release_exit(
            Some(0),
            false,
            &expected
        ));
        assert!(!consume_expected_background_release_exit(
            None, true, &expected
        ));
        assert_eq!(expected.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn close_disposition_defaults_to_asking_and_only_accepts_known_actions() {
        assert_eq!(
            CloseDisposition::from_settings(&json!({})),
            CloseDisposition::Ask
        );
        assert_eq!(
            CloseDisposition::from_settings(&json!({"closeAction": "unknown"})),
            CloseDisposition::Ask
        );
        assert_eq!(
            CloseDisposition::from_settings(&json!({"closeAction": "tray"})),
            CloseDisposition::Tray
        );
        assert_eq!(
            CloseDisposition::from_settings(&json!({"closeAction": "quit"})),
            CloseDisposition::Quit
        );
    }

    #[test]
    fn explorer_select_arg_handles_spaces_commas_trailing_slashes_roots_and_rejects_bad_chars() {
        let with_space_comma = Path::new(r"C:\Users\Alice Smith\Docs,2026\report 1.pdf");
        assert_eq!(
            windows_explorer_select_arg(with_space_comma).unwrap(),
            r#"/select,"C:\Users\Alice Smith\Docs,2026\report 1.pdf""#
        );
        // 尾随反斜杠应被剥离，避免触发 CommandLineToArgvW 引号转义
        assert_eq!(
            windows_explorer_select_arg(Path::new(r"C:\Users\")).unwrap(),
            r#"/select,"C:\Users""#
        );
        assert_eq!(
            windows_explorer_select_arg(Path::new(r"C:\Users\Alice Smith\\\")).unwrap(),
            r#"/select,"C:\Users\Alice Smith""#
        );
        // 盘符根目录不使用尾部裸 \"
        assert_eq!(
            windows_explorer_select_arg(Path::new(r"C:\")).unwrap(),
            r"/select,C:\"
        );
        // 拒绝内嵌引号、换行、回车与 NUL
        for bad in [
            r#"C:\Users\bad"name.txt"#,
            "C:\\Users\\bad\nname.txt",
            "C:\\Users\\bad\rname.txt",
            "C:\\Users\\bad\0name.txt",
        ] {
            assert!(
                windows_explorer_select_arg(Path::new(bad)).is_err(),
                "must reject {bad:?}"
            );
        }
        // Windows explorer.exe 退出码 0 与 1 均视为成功，其余失败
        assert!(windows_explorer_exit_ok(Some(0)));
        assert!(windows_explorer_exit_ok(Some(1)));
        assert!(!windows_explorer_exit_ok(Some(2)));
        assert!(!windows_explorer_exit_ok(None));
    }

    #[cfg(unix)]
    #[test]
    fn x01_stage_dir_is_0700_under_umask_022_and_report_update_ready_succeeds() {
        use std::os::unix::fs::PermissionsExt;
        struct UmaskGuard(libc::mode_t);
        impl Drop for UmaskGuard {
            fn drop(&mut self) {
                unsafe {
                    libc::umask(self.0);
                }
            }
        }
        let prev = unsafe { libc::umask(0o022) };
        let _umask_guard = UmaskGuard(prev);
        let parent = tempfile::tempdir().unwrap();
        let stage = create_private_update_stage(parent.path()).unwrap();
        let mode = std::fs::metadata(stage.path())
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o700, "暂存目录在 umask 022 下仍必须是 0700");

        let prev_env = std::env::var_os("QDL_REPLACEMENT_STAGE");
        unsafe {
            std::env::set_var("QDL_REPLACEMENT_STAGE", stage.path());
        }
        let ok = report_update_ready();
        match prev_env {
            Some(v) => unsafe {
                std::env::set_var("QDL_REPLACEMENT_STAGE", v);
            },
            None => unsafe {
                std::env::remove_var("QDL_REPLACEMENT_STAGE");
            },
        }
        assert!(ok, "0700 暂存目录必须能写入 ready 标记");
        let pid_str = std::fs::read_to_string(stage.path().join("ready")).unwrap();
        assert_eq!(pid_str.trim(), std::process::id().to_string());
    }
}
