#![allow(dead_code)]

use super::*;
use tauri_plugin_notification::NotificationExt;

pub(super) fn background_release_enabled(app: &tauri::AppHandle) -> bool {
    app.try_state::<State>().is_some_and(|state| {
        state.tray_available.load(Ordering::SeqCst)
            && !state.shutting_down.load(Ordering::SeqCst)
            && state
                .core
                .settings()
                .get("releaseWebViewInBackground")
                .and_then(Value::as_bool)
                .unwrap_or(false)
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CloseDisposition {
    Ask,
    Quit,
    Tray,
}

impl CloseDisposition {
    pub(super) fn from_settings(settings: &Value) -> Self {
        match settings.get("closeAction").and_then(Value::as_str) {
            Some("tray") => Self::Tray,
            Some("quit") => Self::Quit,
            _ => Self::Ask,
        }
    }
}

fn destroy_floating_windows(app: &tauri::AppHandle) {
    for label in ["float-ball", "float-unarchive"] {
        if let Some(window) = app.get_webview_window(label) {
            let _ = window.destroy();
        }
    }
}

pub(super) fn hide_main_to_tray(app: &tauri::AppHandle, window: &tauri::WebviewWindow) {
    show_first_tray_hint(app);
    let _ = window.hide();
    if background_release_enabled(app) {
        schedule_main_release(app, Duration::from_millis(160), false);
    }
}

fn show_first_tray_hint(app: &tauri::AppHandle) {
    let Some(state) = app.try_state::<State>() else {
        return;
    };
    let settings = state.core.settings();
    if settings["trayHintShown"].as_bool() == Some(true) {
        return;
    }
    let sent = app
        .notification()
        .builder()
        .title("夸克网盘极简版仍在后台运行")
        .body("下载、上传和账号会话会继续运行。单击系统托盘图标可重新打开主窗口。")
        .show()
        .is_ok();
    if sent {
        let _ = state.core.set_settings(json!({ "trayHintShown": true }));
    }
}

pub(super) fn attach_main_window_handlers(window: &tauri::WebviewWindow, app: &tauri::AppHandle) {
    let close_app = app.clone();
    let resize_app = app.clone();
    let resize_window = window.clone();
    window.on_window_event(move |event| match event {
        tauri::WindowEvent::CloseRequested { api, .. } => {
            if close_app.try_state::<State>().is_some_and(|state| {
                state.shutting_down.load(Ordering::SeqCst)
                    || state.system_shutdown.load(Ordering::SeqCst)
            }) {
                return;
            }
            api.prevent_close();
            let Some(state) = close_app.try_state::<State>() else {
                close_app.exit(0);
                return;
            };
            let tray_available = state.tray_available.load(Ordering::SeqCst);
            let settings = state.core.settings();
            let disposition = if tray_available {
                CloseDisposition::from_settings(&settings)
            } else {
                CloseDisposition::Quit
            };
            match disposition {
                CloseDisposition::Quit => close_app.exit(0),
                CloseDisposition::Tray => hide_main_to_tray(&close_app, &resize_window),
                CloseDisposition::Ask => {
                    let _ = close_app.emit_to(
                        "main",
                        "qk:close-requested",
                        json!({
                            "trayAvailable": tray_available,
                            "backgroundRelease": settings["releaseWebViewInBackground"]
                                .as_bool()
                                .unwrap_or(false)
                        }),
                    );
                }
            }
        }
        tauri::WindowEvent::Resized(_)
            if background_release_enabled(&resize_app)
                && resize_window.is_minimized().unwrap_or(false) =>
        {
            schedule_main_release(&resize_app, Duration::from_secs(3), true);
        }
        _ => {}
    });
}

fn create_main_window(app: &tauri::AppHandle) -> tauri::Result<tauri::WebviewWindow> {
    let hot_active = app
        .try_state::<State>()
        .is_some_and(|state| state.hot_ui_active.load(Ordering::SeqCst));
    let window =
        tauri::WebviewWindowBuilder::new(app, "main", ui_url_for_page("index.html", hot_active))
            .title("夸克网盘 · 极简版")
            .inner_size(1200.0, 780.0)
            .min_inner_size(760.0, 520.0)
            .build()?;
    attach_main_window_handlers(&window, app);
    #[cfg(target_os = "windows")]
    windows_session::install(&window, app);
    let settings = app
        .try_state::<State>()
        .map(|state| state.core.settings())
        .unwrap_or(Value::Null);
    if settings["floatingTransferBall"].as_bool() == Some(true) {
        sync_floating_window(app, "float-ball", true);
    }
    if quark_core::features::Feature::ArchiveFloat.enabled(&settings) {
        sync_floating_window(app, "float-unarchive", true);
    }
    let _ = window.unminimize();
    let _ = window.show();
    let _ = window.set_focus();
    Ok(window)
}

pub(super) fn show_or_create_main(app: &tauri::AppHandle) {
    let started = std::time::Instant::now();
    let mut restore_relevant = false;
    if let Some(state) = app.try_state::<State>() {
        state.main_release_generation.fetch_add(1, Ordering::SeqCst);
        restore_relevant = state.main_released.swap(false, Ordering::SeqCst);
    }
    if let Some(window) = app.get_webview_window("main") {
        restore_relevant |=
            window.is_minimized().unwrap_or(false) || !window.is_visible().unwrap_or(true);
        let _ = window.unminimize();
        let _ = window.show();
        let _ = window.set_focus();
        let settings = app
            .try_state::<State>()
            .map(|state| state.core.settings())
            .unwrap_or(Value::Null);
        if settings["floatingTransferBall"].as_bool() == Some(true) {
            sync_floating_window(app, "float-ball", true);
        }
        if quark_core::features::Feature::ArchiveFloat.enabled(&settings) {
            sync_floating_window(app, "float-unarchive", true);
        }
        if restore_relevant {
            if let Some(state) = app.try_state::<State>() {
                state
                    .lifecycle_metrics
                    .finish_restore(started.elapsed().as_millis() as u64, true);
            }
        }
    } else if let Err(error) = create_main_window(app) {
        if let Some(state) = app.try_state::<State>() {
            state.main_released.store(false, Ordering::SeqCst);
            state
                .lifecycle_metrics
                .finish_restore(started.elapsed().as_millis() as u64, false);
        }
        let _ = error;
    } else if let Some(state) = app.try_state::<State>() {
        state
            .lifecycle_metrics
            .finish_restore(started.elapsed().as_millis() as u64, true);
    }
}

fn schedule_main_release(app: &tauri::AppHandle, delay: Duration, require_minimized: bool) {
    let Some(state) = app.try_state::<State>() else {
        return;
    };
    let generation = state.main_release_generation.fetch_add(1, Ordering::SeqCst) + 1;
    state.lifecycle_metrics.begin_release();
    let state_handle = state.inner().clone();
    let handle = app.clone();
    tauri::async_runtime::spawn(async move {
        tokio::time::sleep(delay).await;
        if state_handle.main_release_generation.load(Ordering::SeqCst) != generation
            || !background_release_enabled(&handle)
        {
            return;
        }
        let Some(window) = handle.get_webview_window("main") else {
            return;
        };
        if require_minimized && !window.is_minimized().unwrap_or(false) {
            return;
        }
        let _ = window.eval("window.__qdlPrepareBackground && window.__qdlPrepareBackground()");
        tokio::time::sleep(Duration::from_millis(260)).await;
        if state_handle.main_release_generation.load(Ordering::SeqCst) != generation
            || !background_release_enabled(&handle)
        {
            return;
        }
        destroy_floating_windows(&handle);
        let _ = window.hide();
        let released = window.destroy().is_ok();
        state_handle.main_released.store(released, Ordering::SeqCst);
        state_handle.lifecycle_metrics.finish_release(released);
    });
}

pub(super) fn setup_tray(app: &tauri::AppHandle) -> tauri::Result<()> {
    let show = tauri::menu::MenuItemBuilder::with_id("tray-show", "显示主窗口").build(app)?;
    let quit = tauri::menu::MenuItemBuilder::with_id("tray-quit", "退出").build(app)?;
    let menu = tauri::menu::MenuBuilder::new(app)
        .items(&[&show, &quit])
        .build()?;
    let mut builder = tauri::tray::TrayIconBuilder::with_id("main-tray")
        .menu(&menu)
        .tooltip("夸克网盘极简版")
        .show_menu_on_left_click(false)
        .on_menu_event(|app, event| match event.id().as_ref() {
            "tray-show" => show_or_create_main(app),
            "tray-quit" => {
                if let Some(state) = app.try_state::<State>() {
                    state.shutting_down.store(true, Ordering::SeqCst);
                    state.main_released.store(false, Ordering::SeqCst);
                    state.main_release_generation.fetch_add(1, Ordering::SeqCst);
                }
                app.exit(0);
            }
            _ => {}
        })
        .on_tray_icon_event(|tray, event| {
            if matches!(
                event,
                tauri::tray::TrayIconEvent::Click {
                    button: tauri::tray::MouseButton::Left,
                    button_state: tauri::tray::MouseButtonState::Up,
                    ..
                } | tauri::tray::TrayIconEvent::DoubleClick {
                    button: tauri::tray::MouseButton::Left,
                    ..
                }
            ) {
                show_or_create_main(tray.app_handle());
            }
        });
    if let Some(icon) = app.default_window_icon().cloned() {
        builder = builder.icon(icon);
    }
    builder.build(app)?;
    Ok(())
}

#[cfg(debug_assertions)]
pub(super) fn spawn_background_release_self_test(app: &tauri::AppHandle) {
    let Some(report_path) = std::env::var_os("QDL_TEST_BACKGROUND_RELEASE_REPORT") else {
        return;
    };
    let handle = app.clone();
    if let Some(state) = handle.try_state::<State>() {
        let _ = state
            .core
            .set_settings(json!({ "releaseWebViewInBackground": true }));
    }
    tauri::async_runtime::spawn(async move {
        let profile_dir = handle
            .try_state::<State>()
            .map(|state| state.core.profile_dir());
        tokio::time::sleep(Duration::from_secs(1)).await;
        let processes_before = profile_dir
            .as_deref()
            .map(webview_metrics::webview_processes)
            .unwrap_or(Value::Null);
        schedule_main_release(&handle, Duration::ZERO, false);
        tokio::time::sleep(Duration::from_secs(1)).await;
        let released = handle.get_webview_window("main").is_none();
        let mut processes_after_release = Value::Null;
        if let Some(profile_dir) = profile_dir.as_deref() {
            for _ in 0..20 {
                processes_after_release = webview_metrics::webview_processes(profile_dir);
                if processes_after_release["count"].as_u64() == Some(0) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }
        show_or_create_main(&handle);
        tokio::time::sleep(Duration::from_secs(2)).await;
        let restored = handle.get_webview_window("main").is_some();
        let processes_after_restore = profile_dir
            .as_deref()
            .map(webview_metrics::webview_processes)
            .unwrap_or(Value::Null);
        let lifecycle = handle
            .try_state::<State>()
            .map(|state| state.lifecycle_metrics.snapshot())
            .unwrap_or(Value::Null);
        let report = json!({
            "released": released,
            "restored": restored,
            "processesBefore": processes_before,
            "processesAfterRelease": processes_after_release,
            "processesAfterRestore": processes_after_restore,
            "lifecycle": lifecycle
        });
        let _ = std::fs::write(report_path, serde_json::to_vec(&report).unwrap_or_default());
        if let Some(state) = handle.try_state::<State>() {
            state.shutting_down.store(true, Ordering::SeqCst);
            state.main_released.store(false, Ordering::SeqCst);
            state.main_release_generation.fetch_add(1, Ordering::SeqCst);
        }
        handle.exit(0);
    });
}
