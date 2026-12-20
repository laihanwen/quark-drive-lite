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
    #[cfg(target_os = "linux")]
    let body = "下载、上传和账号会话会继续运行。右键系统托盘图标并选择“显示主窗口”可重新打开。";
    #[cfg(not(target_os = "linux"))]
    let body = "下载、上传和账号会话会继续运行。单击系统托盘图标可重新打开主窗口。";
    let sent = app
        .notification()
        .builder()
        .title("夸克网盘极简版仍在后台运行")
        .body(body)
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
                CloseDisposition::Quit => request_explicit_exit(&close_app),
                CloseDisposition::Tray => hide_main_to_tray(&close_app, &resize_window),
                CloseDisposition::Ask => {
                    let request = json!({
                        "trayAvailable": tray_available,
                        "backgroundRelease": settings["releaseWebViewInBackground"]
                            .as_bool()
                            .unwrap_or(false)
                    });
                    if let Ok(mut pending) = state.pending_close_request.lock() {
                        *pending = Some(request.clone());
                    }
                    let _ = close_app.emit_to("main", "qk:close-requested", request);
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
    if let Some(theme) = settings.get("theme").and_then(Value::as_str) {
        apply_native_theme(app, theme);
    }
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

fn create_fallback_main_window(app: &tauri::AppHandle) -> tauri::Result<tauri::WebviewWindow> {
    let window =
        tauri::WebviewWindowBuilder::new(app, "main", ui_url_for_page("index.html", false))
            .title("夸克网盘 · 极简版")
            .inner_size(1200.0, 780.0)
            .min_inner_size(760.0, 520.0)
            .build()?;
    attach_main_window_handlers(&window, app);
    #[cfg(target_os = "windows")]
    windows_session::install(&window, app);
    if let Some(theme) = app.try_state::<State>().and_then(|state| {
        state
            .core
            .settings()
            .get("theme")
            .and_then(Value::as_str)
            .map(str::to_owned)
    }) {
        apply_native_theme(app, &theme);
    }
    let _ = window.unminimize();
    let _ = window.show();
    let _ = window.set_focus();
    Ok(window)
}

pub(super) fn request_show_or_create_main(app: &tauri::AppHandle) {
    let Some(state) = app.try_state::<State>() else {
        let handle = app.clone();
        tauri::async_runtime::spawn(async move {
            let _ = show_or_create_main(&handle).await;
        });
        return;
    };
    // Mark intent before claiming the scheduler slot. A concurrent request can
    // otherwise arrive between the CAS and this store and be lost.
    state.window_restore_requested.store(true, Ordering::SeqCst);
    if state
        .window_restore_scheduled
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_err()
    {
        return;
    }
    let handle = app.clone();
    tauri::async_runtime::spawn(async move {
        while let Some(state) = handle.try_state::<State>() {
            while state.window_restore_requested.swap(false, Ordering::SeqCst) {
                let _ = show_or_create_main(&handle).await;
                if handle.try_state::<State>().is_none() {
                    return;
                }
            }
            state
                .window_restore_scheduled
                .store(false, Ordering::SeqCst);
            if state.window_restore_requested.load(Ordering::SeqCst)
                && state
                    .window_restore_scheduled
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
            {
                continue;
            }
            break;
        }
    });
}

pub(super) async fn show_or_create_main(app: &tauri::AppHandle) -> Result<()> {
    let started = std::time::Instant::now();
    let _window_guard = if let Some(state) = app.try_state::<State>() {
        Some(state.window_ops.clone().lock_owned().await)
    } else {
        None
    };
    let mut restore_relevant = false;
    let mut previous_generation = 0u64;
    let mut was_released = false;
    if let Some(state) = app.try_state::<State>() {
        previous_generation = state.main_release_generation.fetch_add(1, Ordering::SeqCst);
        restore_relevant = state.main_released.swap(false, Ordering::SeqCst);
        was_released = restore_relevant;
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
        if previous_generation > 0 && !was_released {
            let script = format!(
                "window.__qdlCancelBackgroundRelease && window.__qdlCancelBackgroundRelease({previous_generation})"
            );
            let _ = window.eval(script);
        }
        if restore_relevant {
            if let Some(state) = app.try_state::<State>() {
                state
                    .lifecycle_metrics
                    .finish_restore(started.elapsed().as_millis() as u64, true);
            }
        }
    } else {
        if let Some(state) = app.try_state::<State>() {
            state.main_ui_ready.store(false, Ordering::SeqCst);
        }
        let created = create_main_window(app)
            .or_else(|_| create_fallback_main_window(app))
            .map(|_| ());
        if let Some(state) = app.try_state::<State>() {
            state
                .lifecycle_metrics
                .finish_restore(started.elapsed().as_millis() as u64, created.is_ok());
            if created.is_err() && was_released {
                state.main_released.store(true, Ordering::SeqCst);
            }
        }
        created.map_err(shell_error)?;
        if let Some(state) = app.try_state::<State>() {
            state.main_released.store(false, Ordering::SeqCst);
        }
    }
    Ok(())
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
        let Some(state) = handle.try_state::<State>() else {
            return;
        };
        let _window_guard = state.window_ops.clone().lock_owned().await;
        if state_handle.main_release_generation.load(Ordering::SeqCst) != generation
            || !background_release_enabled(&handle)
        {
            state_handle.lifecycle_metrics.finish_release(false);
            return;
        }
        let Some(window) = handle.get_webview_window("main") else {
            state_handle.lifecycle_metrics.finish_release(false);
            return;
        };
        if require_minimized && !window.is_minimized().unwrap_or(false) {
            state_handle.lifecycle_metrics.finish_release(false);
            return;
        }
        if let Ok(mut ack) = state_handle.background_release_ack.lock() {
            *ack = Some((generation, None));
        }
        let notified = state_handle.background_release_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let script =
            format!("window.__qdlPrepareBackground && window.__qdlPrepareBackground({generation})");
        if window.eval(script).is_err() {
            state_handle.lifecycle_metrics.finish_release(false);
            return;
        }
        if tokio::time::timeout(Duration::from_millis(900), notified)
            .await
            .is_err()
        {
            let script = format!(
                "window.__qdlCancelBackgroundRelease && window.__qdlCancelBackgroundRelease({generation})"
            );
            let _ = window.eval(script);
            state_handle.lifecycle_metrics.finish_release(false);
            return;
        }
        let acknowledged = state_handle
            .background_release_ack
            .lock()
            .ok()
            .and_then(|ack| *ack)
            .is_some_and(|(expected, ok)| expected == generation && ok == Some(true));
        if !acknowledged {
            let script = format!(
                "window.__qdlCancelBackgroundRelease && window.__qdlCancelBackgroundRelease({generation})"
            );
            let _ = window.eval(script);
            state_handle.lifecycle_metrics.finish_release(false);
            return;
        }
        let _unarchive_guard = state_handle.account_control.lock().await;
        let Some(window) = handle.get_webview_window("main") else {
            state_handle.lifecycle_metrics.finish_release(false);
            return;
        };
        if state_handle.main_release_generation.load(Ordering::SeqCst) != generation
            || !background_release_enabled(&handle)
            || (require_minimized && !window.is_minimized().unwrap_or(false))
        {
            let script = format!(
                "window.__qdlCancelBackgroundRelease && window.__qdlCancelBackgroundRelease({generation})"
            );
            let _ = window.eval(script);
            state_handle.lifecycle_metrics.finish_release(false);
            return;
        }
        let destroyed = Arc::new(AtomicBool::new(false));
        let destroyed_notify = Arc::new(tokio::sync::Notify::new());
        let destroyed_signal = destroyed.clone();
        let destroyed_wake = destroyed_notify.clone();
        window.on_window_event(move |event| {
            if matches!(event, tauri::WindowEvent::Destroyed) {
                destroyed_signal.store(true, Ordering::SeqCst);
                destroyed_wake.notify_waiters();
            }
        });
        let destroyed_wait = destroyed_notify.notified();
        tokio::pin!(destroyed_wait);
        destroyed_wait.as_mut().enable();
        let exit_wait = state_handle.background_release_exit_notify.notified();
        tokio::pin!(exit_wait);
        exit_wait.as_mut().enable();
        let expected_release_exit = state_handle
            .expected_background_release_exits
            .fetch_add(1, Ordering::SeqCst)
            + 1;
        state_handle.main_ui_ready.store(false, Ordering::SeqCst);
        state_handle.main_released.store(true, Ordering::SeqCst);
        if let Ok(mut cached) = state_handle.last_unarchive.lock() {
            if cached
                .as_ref()
                .is_some_and(|(_, progress)| progress["state"].as_str() == Some("running"))
            {
                *cached = None;
            }
        }
        destroy_floating_windows(&handle);
        let _ = window.hide();
        let destroy_started = window.destroy();
        let released = if destroy_started.is_err() {
            state_handle
                .expected_background_release_exits
                .fetch_sub(1, Ordering::SeqCst);
            false
        } else {
            if !destroyed.load(Ordering::SeqCst) {
                let _ = tokio::time::timeout(Duration::from_secs(2), destroyed_wait.as_mut()).await;
            }
            if state_handle
                .expected_background_release_exits
                .load(Ordering::SeqCst)
                >= expected_release_exit
            {
                let _ = tokio::time::timeout(Duration::from_secs(2), exit_wait.as_mut()).await;
            }
            if state_handle
                .expected_background_release_exits
                .load(Ordering::SeqCst)
                >= expected_release_exit
            {
                let _ = state_handle.expected_background_release_exits.try_update(
                    Ordering::AcqRel,
                    Ordering::Acquire,
                    |count| count.checked_sub(1),
                );
            }
            destroyed.load(Ordering::SeqCst) || handle.get_webview_window("main").is_none()
        };
        state_handle.main_released.store(released, Ordering::SeqCst);
        if !released {
            state_handle.main_ui_ready.store(true, Ordering::SeqCst);
            let script = format!(
                "window.__qdlCancelBackgroundRelease && window.__qdlCancelBackgroundRelease({generation})"
            );
            let _ = window.eval(script);
        }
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
            "tray-show" => request_show_or_create_main(app),
            "tray-quit" => {
                if let Some(state) = app.try_state::<State>() {
                    state.shutting_down.store(true, Ordering::SeqCst);
                    state.main_released.store(false, Ordering::SeqCst);
                    state.main_release_generation.fetch_add(1, Ordering::SeqCst);
                }
                request_explicit_exit(app);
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
                request_show_or_create_main(tray.app_handle());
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
        let _ = show_or_create_main(&handle).await;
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
