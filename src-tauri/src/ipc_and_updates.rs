use super::*;

#[tauri::command]
pub(super) async fn preview_bytes(
    window: tauri::WebviewWindow,
    state: tauri::State<'_, State>,
    id: String,
) -> Result<tauri::ipc::Response> {
    if !trusted(&window) {
        return Err(Error::new("FORBIDDEN", "仅限主窗口使用"));
    }
    let part = state.core.preview_part(&id, None, false).await;
    if part.status != 200 {
        return Err(Error::new("PREVIEW", "播放片段请求失败"));
    }
    Ok(tauri::ipc::Response::new(part.bytes))
}

#[tauri::command]
pub(super) async fn qk_call(
    window: tauri::WebviewWindow,
    app: tauri::AppHandle,
    state: tauri::State<'_, State>,
    method: String,
    params: Value,
) -> Result<Value> {
    if !trusted(&window) && !trusted_floating(&window, &method) {
        return Err(Error::new("FORBIDDEN", "只允许应用主界面调用"));
    }
    let started = std::time::Instant::now();
    let background = params["background"] == true;
    let result = qk_call_inner(&window, &app, &state, &method, params).await;
    quark_core::diagnostics::record_rpc(
        &state.hub,
        &method,
        background,
        started.elapsed(),
        &result,
    );
    result
}

#[cfg(unix)]
fn read_clipboard_command(bin: &str, args: &[&str]) -> Option<String> {
    use std::io::Read;
    use std::process::{Command, Stdio};
    let mut child = Command::new(bin)
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let deadline = std::time::Instant::now() + Duration::from_millis(500);
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                if !status.success() {
                    return None;
                }
                let mut buf = Vec::new();
                if let Some(stdout) = child.stdout.take() {
                    let _ = stdout.take(16 * 1024).read_to_end(&mut buf);
                }
                return Some(String::from_utf8_lossy(&buf).chars().take(4096).collect());
            }
            Ok(None) => {
                if std::time::Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return None;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
}

#[cfg(target_os = "macos")]
fn read_clipboard_text_native() -> String {
    read_clipboard_command("/usr/bin/pbpaste", &[]).unwrap_or_default()
}

#[cfg(target_os = "windows")]
fn read_clipboard_text_native() -> String {
    const CF_UNICODETEXT: u32 = 13;
    const MAX_WCHARS: usize = 8192;
    extern "system" {
        fn OpenClipboard(hwnd_new_owner: *mut std::ffi::c_void) -> i32;
        fn CloseClipboard() -> i32;
        fn GetClipboardData(format: u32) -> *mut std::ffi::c_void;
        fn GlobalLock(hmem: *mut std::ffi::c_void) -> *const u16;
        fn GlobalSize(hmem: *mut std::ffi::c_void) -> usize;
        fn GlobalUnlock(hmem: *mut std::ffi::c_void) -> i32;
    }
    struct ClipboardGuard;
    impl Drop for ClipboardGuard {
        fn drop(&mut self) {
            unsafe {
                CloseClipboard();
            }
        }
    }
    unsafe {
        if OpenClipboard(std::ptr::null_mut()) == 0 {
            return String::new();
        }
        let _guard = ClipboardGuard;
        let handle = GetClipboardData(CF_UNICODETEXT);
        if handle.is_null() {
            return String::new();
        }
        let byte_size = GlobalSize(handle);
        let max_len = (byte_size / std::mem::size_of::<u16>()).min(MAX_WCHARS);
        if max_len == 0 {
            return String::new();
        }
        let ptr = GlobalLock(handle);
        if ptr.is_null() {
            return String::new();
        }
        let mut len = 0usize;
        while len < max_len && *ptr.add(len) != 0 {
            len += 1;
        }
        let slice = std::slice::from_raw_parts(ptr, len);
        let text = String::from_utf16_lossy(slice).chars().take(4096).collect();
        GlobalUnlock(handle);
        text
    }
}

#[cfg(not(any(target_os = "macos", target_os = "windows")))]
fn read_clipboard_text_native() -> String {
    if std::env::var_os("WAYLAND_DISPLAY").is_some_and(|v| !v.is_empty()) {
        if let Some(text) =
            read_clipboard_command("wl-paste", &["--no-newline", "--type", "text/plain"])
        {
            return text;
        }
    }
    read_clipboard_command("xclip", &["-o", "-selection", "clipboard"])
        .or_else(|| read_clipboard_command("xsel", &["-ob"]))
        .unwrap_or_default()
}

pub(super) fn apply_native_theme(app: &tauri::AppHandle, theme: &str) {
    let requested = match theme {
        "dark" => Some(tauri::Theme::Dark),
        "light" => Some(tauri::Theme::Light),
        _ => None,
    };
    if let Some(window) = app.get_webview_window("main") {
        let _ = window.set_theme(requested);
    }
}

async fn qk_call_inner(
    window: &tauri::WebviewWindow,
    app: &tauri::AppHandle,
    state: &tauri::State<'_, State>,
    method: &str,
    params: Value,
) -> Result<Value> {
    if method == "app.quit" {
        request_explicit_exit(app);
        return Ok(Value::Null);
    }
    if method == "app.closeChoice" {
        let action = params
            .get("action")
            .and_then(Value::as_str)
            .filter(|action| matches!(*action, "quit" | "tray"))
            .ok_or_else(|| Error::new("INVALID_ARG", "请选择退出应用或保留在托盘"))?;
        let remember = params
            .get("remember")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if action == "tray" && !state.tray_available.load(Ordering::SeqCst) {
            return Err(Error::new("TRAY_UNAVAILABLE", "系统托盘当前不可用"));
        }
        let mut settings = Value::Null;
        if remember {
            settings = state.core.set_settings(json!({ "closeAction": action }))?;
        }
        if action == "quit" {
            request_explicit_exit(app);
            return Ok(json!({ "ok": true, "settings": settings }));
        }
        let Some(window) = app.get_webview_window("main") else {
            return Err(Error::new("WINDOW_UNAVAILABLE", "主窗口当前不可用"));
        };
        hide_main_to_tray(app, &window);
        return Ok(json!({ "ok": true, "settings": settings }));
    }
    if method == "clipboard.readText" {
        if !state
            .core
            .feature_enabled(quark_core::features::Feature::Clipboard)
        {
            return Err(quark_core::features::disabled());
        }
        let text = tokio::time::timeout(
            Duration::from_millis(600),
            tokio::task::spawn_blocking(read_clipboard_text_native),
        )
        .await
        .ok()
        .and_then(|res| res.ok())
        .unwrap_or_default();
        return Ok(json!({ "text": text }));
    }
    if method == "app.openView" {
        queue_pending_open_view(&state.pending_open_view, params);
        super::window_lifecycle::show_or_create_main(app).await?;
        if let Some(payload) =
            take_pending_open_view_if_ready(&state.main_ui_ready, &state.pending_open_view)
        {
            let _ = app.emit_to("main", "qk:open-view", payload);
        }
        return Ok(json!({ "ok": true }));
    }
    if method == "app.rendererReady" {
        state.main_ui_ready.store(true, Ordering::SeqCst);
        return Ok(take_pending_open_view(&state.pending_open_view));
    }
    if method == "app.backgroundReleaseReady" {
        let generation = params["generation"]
            .as_u64()
            .filter(|generation| *generation > 0)
            .ok_or_else(|| Error::new("INVALID_ARG", "后台释放代次无效"))?;
        let ok = params["ok"] == true;
        if let Ok(mut ack) = state.background_release_ack.lock() {
            if ack
                .as_ref()
                .is_some_and(|(expected, _)| *expected == generation)
            {
                *ack = Some((generation, Some(ok)));
                state.background_release_notify.notify_waiters();
            }
        }
        return Ok(Value::Null);
    }
    if method == "app.consumeCloseRequest" {
        return Ok(state
            .pending_close_request
            .lock()
            .ok()
            .and_then(|mut pending| pending.take())
            .unwrap_or(Value::Null));
    }
    if method == "float.close" {
        let target = params["target"].as_str().unwrap_or("");
        let (label, setting_key) = match target {
            "ball" => ("float-ball", "floatingTransferBall"),
            "unarchive" => ("float-unarchive", "floatingUnarchiveWindow"),
            _ => return Err(Error::new("INVALID_ARG", "未知悬浮窗标识")),
        };
        let _account_guard = state.account_control.lock().await;
        let _ = state.core.set_settings(json!({ setting_key: false }));
        if target == "unarchive" {
            reset_unarchive_progress(app, state);
        }
        sync_floating_window(app, label, false);
        let _ = app.emit_to("main", "qk:settings-sync", state.core.settings());
        return Ok(json!({ "ok": true }));
    }
    if matches!(
        method,
        "float.unarchiveSession" | "float.unarchiveProgress" | "float.unarchiveState"
    ) {
        let _account_guard = state.account_control.lock().await;
        if state.main_released.load(Ordering::SeqCst) {
            return Ok(Value::Null);
        }
        if state.login.load(Ordering::SeqCst)
            || state.logging_out.load(Ordering::SeqCst)
            || state.core.account_key().is_none()
        {
            return Ok(Value::Null);
        }
        let generation = state.core.session_generation();
        if method == "float.unarchiveSession" {
            return Ok(json!(generation));
        }
        if method == "float.unarchiveState" {
            let cached = state.last_unarchive.lock().ok();
            return Ok(cached
                .as_deref()
                .and_then(Option::as_ref)
                .filter(|(owner, _)| *owner == generation)
                .map_or(Value::Null, |(_, progress)| progress.clone()));
        }
        let progress = &params["progress"];
        let state_name = progress["state"].as_str();
        if params["generation"].as_u64() != Some(generation)
            || !matches!(state_name, Some("running" | "done" | "error"))
        {
            return Ok(Value::Null);
        }
        let enabled = state
            .core
            .settings()
            .get("floatingUnarchiveWindow")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        if enabled {
            if let Ok(mut guard) = state.last_unarchive.lock() {
                *guard = (state_name == Some("running")).then(|| (generation, progress.clone()));
            }
            sync_floating_window(app, "float-unarchive", true);
            let _ = app.emit_to("float-unarchive", "qk:unarchive-progress", progress);
        }
        return Ok(json!({ "ok": true }));
    }
    if method == "app.diagnostics" {
        return Ok(json!({
            "webviewMemory": webview_metrics::webview_processes(&state.core.profile_dir()),
            "lifecycle": state.lifecycle_metrics.snapshot()
        }));
    }
    if method == "app.info" {
        #[cfg(target_os = "linux")]
        let linux_runtime = &state.linux_runtime;
        #[cfg(not(target_os = "linux"))]
        let linux_runtime = &Value::Null;
        let profile = state.core.profile_dir();
        let update_status = take_update_status(&profile);
        if let Some(status) = update_status {
            update_receipt::clear(&profile);
            record_update_phase(
                &state.hub,
                if status == "restored" {
                    "rollback"
                } else {
                    "failed"
                },
                None,
            );
        }
        return Ok(json!({
            "version": env!("CARGO_PKG_VERSION"),
            "updateRestored": update_status == Some("restored"),
            "updateFailed": update_status == Some("failed"),
            "runtime": "Tauri 2 + Rust",
            "platform": std::env::consts::OS,
            "arch": std::env::consts::ARCH,
            "engineKind": state.transfers.engine_kind(),
            "trayAvailable": state.tray_available.load(Ordering::SeqCst),
            "linuxRuntime": linux_runtime,
        }));
    }
    if method == "app.profileInfo" {
        return Ok(state.profile_location.info());
    }
    if method == "app.scheduleProfileMove" {
        let target = match params.get("target") {
            Some(Value::Null) => None,
            Some(Value::String(path)) => Some(PathBuf::from(path)),
            _ => return Err(Error::new("INVALID_ARG", "请选择资料目录或取消迁移")),
        };
        let profile = state.profile_location.clone();
        return tauri::async_runtime::spawn_blocking(move || {
            profile.schedule(target.as_deref())?;
            Ok(profile.info())
        })
        .await
        .map_err(shell_error)?;
    }
    if method == "settings.set"
        && (params.get("telemetryOptIn").is_some() || params.get("serverOptIn").is_some())
    {
        return Err(Error::new("INVALID_ARG", "请使用「作者服务器连接」设置"));
    }
    if method == "auth.login" {
        let res = login(app.clone(), state.inner().clone()).await;
        if res.is_ok() {
            state.transfers.notify_change();
        }
        return res;
    }
    if (state.login.load(Ordering::SeqCst) || state.logging_out.load(Ordering::SeqCst))
        && matches!(
            method,
            "transfer.upload"
                | "transfer.download"
                | "transfer.resume"
                | "transfer.retry"
                | "transfer.resumeAll"
                | "transfer.retryFailed"
        )
    {
        return Err(Error::new("CONFLICT", "账号状态切换中，请稍后再启动传输"));
    }
    if method.starts_with("dialog.") {
        return dialog(app, window, method, params).await;
    }
    if method.starts_with("hub.") {
        let ver = env!("CARGO_PKG_VERSION");
        return match method {
            "hub.config" => Ok(state.hub.config_info(ver)),
            "hub.setOptIn" => {
                let opt_in = params["optIn"].as_bool().unwrap_or(false);
                state
                    .hub
                    .set_opt_in(opt_in, params["includeTelemetry"] == true, ver)
            }
            "hub.setTelemetryOptIn" => {
                let opt_in = params["optIn"]
                    .as_bool()
                    .ok_or_else(|| Error::new("INVALID_ARG", "请选择是否授权遥测"))?;
                state.hub.set_telemetry_opt_in(opt_in, ver)
            }
            "hub.checkUpdate" => {
                let started = std::time::Instant::now();
                let result = state.hub.check_update(ver).await;
                if result.is_ok() {
                    record_update_phase(&state.hub, "check", Some(started.elapsed()));
                }
                result
            }
            "hub.downloadUpdate" => {
                let asset_key = params["assetKey"].as_str();
                let mut managed_package = state.managed_update_package.lock().await;
                let cache = if params["managed"].as_bool() == Some(true) {
                    let mut builder = tempfile::Builder::new();
                    builder.prefix("qdl-package-");
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::PermissionsExt;
                        builder.permissions(std::fs::Permissions::from_mode(0o700));
                    }
                    let dir = builder
                        .tempdir_in(state.core.profile_dir())
                        .map_err(shell_error)?;
                    #[cfg(unix)]
                    {
                        use std::os::unix::fs::PermissionsExt;
                        std::fs::set_permissions(
                            dir.path(),
                            std::fs::Permissions::from_mode(0o700),
                        )
                        .map_err(shell_error)?;
                    }
                    Some(dir)
                } else {
                    None
                };
                let local_dir = match &cache {
                    Some(dir) => Some(dir.path().to_str().ok_or_else(|| {
                        Error::new("INVALID_ARG", "更新暂存目录无法以 UTF-8 表示")
                    })?),
                    None => params["localDir"].as_str(),
                };
                let ev_handle = app.clone();
                let started = std::time::Instant::now();
                let result = state
                    .hub
                    .download_update(ver, asset_key, local_dir, move |prog| {
                        let _ = ev_handle.emit_to("main", "qk:update-progress", prog);
                    })
                    .await;
                if result.is_ok() {
                    *managed_package = cache;
                    record_update_phase(&state.hub, "verified", Some(started.elapsed()));
                }
                result
            }
            "hub.installUpdate" => {
                let requested_path = params["path"].as_str().filter(|path| !path.is_empty());
                let update = state.hub.verified_update_for_install(requested_path)?;
                let target = update.version().to_owned();
                let started = std::time::Instant::now();
                let silent = params["silent"] == true;
                let result = install_verified_update(state, update, silent).await;
                if let Ok(status) = &result {
                    let restarting = status["restarting"] == true;
                    let installer_opened = status["mode"] == "installer_opened";
                    if restarting || installer_opened {
                        if !target.is_empty() && target != ver {
                            let _ = update_receipt::write(&state.core.profile_dir(), ver, &target);
                        }
                        record_update_phase(
                            &state.hub,
                            if restarting {
                                "install_started"
                            } else {
                                "installer_opened"
                            },
                            Some(started.elapsed()),
                        );
                    }
                    if restarting {
                        exit_for_update(app);
                    }
                }
                result
            }
            "hub.openReleasePage" => {
                open::that(quark_core::hub::GITHUB_RELEASES_URL)
                    .map_err(|e| file_action_error(native_text("browser"), &e))?;
                Ok(json!({ "ok": true, "url": quark_core::hub::GITHUB_RELEASES_URL }))
            }
            "hub.openExternalUrl" => {
                let raw = params["url"].as_str().unwrap_or("").trim();
                let parsed = tauri::Url::parse(raw)
                    .map_err(|_| Error::new("INVALID_ARG", "链接地址格式无效"))?;
                if parsed.scheme() != "https"
                    || !parsed.username().is_empty()
                    || parsed.password().is_some()
                {
                    return Err(Error::new("FORBIDDEN", "安全策略仅允许打开 HTTPS 外部链接"));
                }
                open::that(parsed.as_str())
                    .map_err(|e| file_action_error(native_text("browser"), &e))?;
                Ok(json!({ "ok": true }))
            }
            "hub.runtimeStatus" => Ok(state.hub.runtime_status(ver)),
            "hub.applyUiHotfix" => state.hub.apply_ui_hotfix(ver).await,
            "hub.reloadUi" => {
                let profile = state.core.profile_dir();
                if let Some(active_ver) = quark_core::hot_ui::prepare_boot(&profile, ver) {
                    arm_hot_ui_watchdog(
                        app.clone(),
                        window.clone(),
                        profile,
                        state.hot_ui_confirmed.clone(),
                        state.hot_ui_active.clone(),
                        state.hot_ui_generation.clone(),
                        state.hub.clone(),
                    );
                    window.navigate(hot_ui_entry_url()).map_err(shell_error)?;
                    sync_floating_windows_ui_origin(app, true);
                    Ok(json!({ "ok": true, "mode": "hot-ui", "version": active_ver }))
                } else {
                    state.hot_ui_generation.fetch_add(1, Ordering::SeqCst);
                    state.hot_ui_active.store(false, Ordering::SeqCst);
                    window
                        .navigate(builtin_ui_entry_url())
                        .map_err(shell_error)?;
                    sync_floating_windows_ui_origin(app, false);
                    Ok(json!({ "ok": true, "mode": "builtin", "version": ver }))
                }
            }
            "hub.uiReady" => {
                if window.label() == "main" {
                    let helper_confirmed = report_update_ready();
                    let version_confirmed = update_receipt::confirm(&state.core.profile_dir(), ver);
                    if helper_confirmed || version_confirmed {
                        record_update_phase(&state.hub, "restart_ready", None);
                    }
                }
                state.hot_ui_generation.fetch_add(1, Ordering::SeqCst);
                state.hot_ui_confirmed.store(true, Ordering::SeqCst);
                let st = quark_core::hot_ui::mark_boot_ready(&state.core.profile_dir(), ver);
                Ok(json!({
                    "ok": true,
                    "activeVersion": st.active_version,
                    "tuning": state.core.tuning().to_value()
                }))
            }
            "hub.rollbackUi" => {
                let blacklist = params["blacklist"].as_bool().unwrap_or(false);
                quark_core::hot_ui::rollback(&state.core.profile_dir(), ver, blacklist);
                state.hot_ui_generation.fetch_add(1, Ordering::SeqCst);
                state.hot_ui_active.store(false, Ordering::SeqCst);
                window
                    .navigate(builtin_ui_entry_url())
                    .map_err(shell_error)?;
                sync_floating_windows_ui_origin(app, false);
                Ok(json!({ "ok": true, "rolledBack": true }))
            }
            "hub.sendTelemetry" => state.hub.send_telemetry(ver, params).await,
            "hub.flushTelemetry" => state.hub.flush_transfer_telemetry(ver).await,
            "hub.submitFeedback" => {
                let mut payload = params;
                if payload["includeLogs"].as_bool() == Some(true) {
                    if let Some(obj) = payload.as_object_mut() {
                        let active = collect_active_transfer_hints(&state.transfers);
                        if !active.is_empty() {
                            obj.insert("activeTransfers".into(), Value::Array(active));
                        }
                    }
                }
                state.hub.submit_feedback(ver, payload).await
            }
            "hub.listFeedback" => state.hub.list_feedback_paged(params).await,
            "hub.replyFeedback" => state.hub.reply_feedback(params).await,
            "hub.logPreview" => {
                let active = collect_active_transfer_hints(&state.transfers);
                let slice = (!active.is_empty()).then_some(active.as_slice());
                Ok(
                    json!({ "logs": state.hub.feedback_log_preview(slice), "calls": state.hub.call_summary() }),
                )
            }
            "hub.recordEvent" => {
                quark_core::diagnostics::record_renderer_event(&state.hub, &params);
                Ok(json!({ "ok": true }))
            }
            _ => Err(Error::new("INVALID_ARG", "未知服务接口")),
        };
    }
    if method == "transfer.openItem" {
        let id = params["id"].as_str().unwrap_or_default();
        let task = state.transfers.task_status(id)?;
        let local_path = task["localPath"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);
        let local_dir = task["localDir"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);
        let path = match (local_path, local_dir) {
            (Some(p), _) if p.exists() => p,
            (_, Some(d)) if d.exists() => d,
            (Some(p), _) => p,
            (None, Some(d)) => d,
            (None, None) => return Err(Error::new("NOT_FOUND", "本地路径不存在")),
        };
        return open_local(path, true).await;
    }
    struct LogoutGuard(Arc<AtomicBool>);
    impl Drop for LogoutGuard {
        fn drop(&mut self) {
            self.0.store(false, Ordering::SeqCst);
        }
    }
    let (_account_guard, _logout_guard) = if method == "auth.logout" {
        state.logging_out.store(true, Ordering::SeqCst);
        let guard = LogoutGuard(state.logging_out.clone());
        state.login_generation.fetch_add(1, Ordering::SeqCst);
        (Some(state.account_control.lock().await), Some(guard))
    } else if method == "settings.set" && params.get("floatingUnarchiveWindow").is_some() {
        (Some(state.account_control.lock().await), None)
    } else {
        (None, None)
    };
    if method == "auth.logout" {
        reset_unarchive_progress(app, state);
        if let Some(login) = app.get_webview_window("login") {
            let _ = login.clear_all_browsing_data();
            let _ = login.close();
        }
        state.transfers.pause_all().await?;
    }
    let mut result = if method.starts_with("agent.") || method.starts_with("chat.") {
        // 事件回调：对话过程中的工具进度实时推送到界面（事件不含凭据）。
        let event_handle = app.clone();
        let event: quark_agent::chat::EventCallback = Arc::new(move |ev: Value| {
            let _ = event_handle.emit_to("main", "qk:chat-event", ev);
        });
        state.agent.call(method, params, Some(event)).await
    } else if matches!(method, "settings.set" | "features.applyPreset") {
        state.features.apply(method, params).await
    } else if method.starts_with("transfer.") {
        quark_app::transfer_call(&state.core, &state.transfers, method, params).await
    } else {
        state.core.call(method, params).await
    };
    if method == "auth.logout" && result.is_ok() {
        // 必须在 state.core.call("auth.logout") 递增 session_generation 之后再清空 Agent 内存态，
        // 消除在途 chat.send() 在登出窗口内回写旧账号消息的竞态。
        state.agent.reset_for_account_change().await;
        state.transfers.notify_change();
    }
    if method == "auth.qrPoll"
        && result
            .as_ref()
            .is_ok_and(|v| v["state"].as_str() == Some("ok"))
    {
        let _account_guard = state.account_control.lock().await;
        let _ = state.transfers.pause_all().await;
        reset_unarchive_progress(app, state);
        state.agent.reset_for_account_change().await;
        let _ = state.core.call("auth.getUserInfo", Value::Null).await;
        if let Ok(auth) = state.core.call("auth.status", Value::Null).await {
            if let Ok(ref mut val) = result {
                val["account"] = auth.clone();
            }
            let _ = app.emit_to("main", "qk:auth-changed", &auth);
        }
        state.transfers.notify_change();
    }
    if method == "coupon.consume" {
        if let Ok(ref res) = result {
            if res["effective"] == true {
                let ratio = res["accelRatio"]
                    .as_f64()
                    .filter(|r| *r > 0.0)
                    .unwrap_or(2.0);
                let task_id = res["taskId"].as_str();
                state.transfers.mark_active_downloads_coupon(task_id, ratio);
            }
        }
    }
    if matches!(method, "settings.set" | "features.applyPreset") {
        if let Ok(ref saved) = result {
            state.transfers.notify_scheduler();
            if let Some(ball) = saved.get("floatingTransferBall").and_then(|v| v.as_bool()) {
                sync_floating_window(app, "float-ball", ball);
            }
            if let Some(unarch) = saved
                .get("floatingUnarchiveWindow")
                .and_then(|v| v.as_bool())
            {
                let unarch = unarch && saved["cloudArchiveEnabled"] == true;
                if !unarch {
                    reset_unarchive_progress(app, state);
                }
                sync_floating_window(app, "float-unarchive", unarch);
            }
            if let Some(theme) = saved.get("theme").and_then(|v| v.as_str()) {
                apply_native_theme(app, theme);
                let _ = app.emit_to("float-ball", "qk:theme-changed", theme);
                let _ = app.emit_to("float-unarchive", "qk:theme-changed", theme);
            }
        }
    }
    if method.starts_with("auth.")
        || result
            .as_ref()
            .err()
            .is_some_and(|e| e.code == "NEED_LOGIN")
    {
        if let Ok(auth) = state.core.call("auth.status", Value::Null).await {
            let _ = app.emit_to("main", "qk:auth-changed", auth);
        }
    }
    result
}

fn queue_pending_open_view(pending: &Mutex<Option<Value>>, payload: Value) {
    *pending
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(payload);
}

fn take_pending_open_view(pending: &Mutex<Option<Value>>) -> Value {
    pending
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
        .unwrap_or(Value::Null)
}

fn take_pending_open_view_if_ready(
    ready: &AtomicBool,
    pending: &Mutex<Option<Value>>,
) -> Option<Value> {
    ready
        .load(Ordering::SeqCst)
        .then(|| take_pending_open_view(pending))
        .filter(|payload| !payload.is_null())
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

fn reset_unarchive_progress(app: &tauri::AppHandle, state: &State) {
    if let Ok(mut cached) = state.last_unarchive.lock() {
        *cached = None;
    }
    let _ = app.emit_to("float-unarchive", "qk:unarchive-progress", Value::Null);
}

pub(super) async fn login(app: tauri::AppHandle, state: State) -> Result<Value> {
    if state.login.swap(true, Ordering::SeqCst) {
        if let Some(window) = app.get_webview_window("login") {
            let _ = window.unminimize();
            let _ = window.show();
            let _ = window.set_focus();
        }
        let mut auth = state.core.call("auth.status", Value::Null).await?;
        auth["loginPending"] = json!(true);
        return Ok(auth);
    }
    struct Reset(Arc<AtomicBool>);
    impl Drop for Reset {
        fn drop(&mut self) {
            self.0.store(false, Ordering::SeqCst);
        }
    }
    let _reset = Reset(state.login.clone());
    let session = state.core.session_generation();
    let generation = state.login_generation.fetch_add(1, Ordering::SeqCst) + 1;
    let window = tauri::WebviewWindowBuilder::new(
        &app,
        "login",
        tauri::WebviewUrl::External("https://pan.quark.cn/".parse().unwrap()),
    )
    .title(native_text("login"))
    .inner_size(1000., 760.)
    .incognito(true)
    .on_navigation(|url| {
        url.scheme() == "https"
            && url.host_str().is_some_and(|h| {
                h == "quark.cn" || h.ends_with(".quark.cn") || h == "uc.cn" || h.ends_with(".uc.cn")
            })
    })
    .build()
    .map_err(shell_error)?;
    let is_current_login = || {
        app.get_webview_window("login").is_some()
            && state.login_generation.load(Ordering::SeqCst) == generation
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(300);
    let result=async {
        let mut last=String::new();
        while tokio::time::Instant::now()<deadline {
            if !is_current_login() { return Err(Error::new("ABORTED", "登录已取消")); }
            tokio::time::sleep(Duration::from_millis(1500)).await;
            if !is_current_login() { return Err(Error::new("ABORTED", "登录已取消")); }
            let w = window.clone();
            // Cookie APIs may block on WebView2; never call them on the UI thread.
            let cookies = tauri::async_runtime::spawn_blocking(move || w.cookies())
                .await
                .map_err(shell_error)?;
            if !is_current_login() { return Err(Error::new("ABORTED", "登录已取消")); }
            let cookies = cookies.map_err(shell_error)?;
            let items:Vec<Value>=cookies.iter().filter(|c|{
                let d=c.domain().unwrap_or("").trim_start_matches('.').to_ascii_lowercase();
                d=="quark.cn"||d.ends_with(".quark.cn")
            }).map(|c|json!({"name":c.name(),"value":c.value(),"domain":c.domain(),"path":c.path().unwrap_or("/"),"httpOnly":c.http_only().unwrap_or(false),"secure":c.secure().unwrap_or(false),"expires":c.expires_datetime().map(|t|t.unix_timestamp())})).collect();
            let header=Core::cookies_for_api(Value::Array(items.clone()))?;
            if header.is_empty()||header==last {continue;}
            let candidate = match state.core.verify_login(Value::Array(items)).await {
                Ok(login) => login,
                Err(e) if e.code == "NEED_LOGIN" || e.http_status == Some(401) => {
                    last = header;
                    continue;
                }
                Err(e) if e.code == "NETWORK" || e.http_status.is_some_and(|s| s >= 500) => continue,
                Err(e) => return Err(e),
            };
            let _account_guard = state.account_control.lock().await;
            state.core.ensure_session(session)?;
            if !is_current_login() { return Err(Error::new("ABORTED", "登录已取消")); }
            // Keep the previous account running until the candidate has been verified.
            let paused = state.transfers.pause_all_returning_ids().await?;
            let committed = if is_current_login() {
                state.core.commit_login(candidate)
            } else {
                Err(Error::new("ABORTED", "登录已取消"))
            };
            if let Err(err) = committed {
                if !state.logging_out.load(Ordering::SeqCst) && state.core.ensure_session(session).is_ok() {
                    let _ = state.transfers.resume_ids(&paused).await;
                    state.transfers.notify_change();
                }
                return Err(err);
            }
            reset_unarchive_progress(&app, &state);
            state.agent.reset_for_account_change().await;
            let _ = state.core.call("auth.getUserInfo", Value::Null).await;
            let auth = state.core.call("auth.status", Value::Null).await?;
            if state.login_generation.load(Ordering::SeqCst) != generation {
                return Err(Error::new("ABORTED", "登录已取消"));
            }
            let _ = app.emit_to("main", "qk:auth-changed", &auth);
            #[cfg(debug_assertions)]
            if let Some(path) = std::env::var_os("QK_AUTH_REPORT") {
                let _ = std::fs::write(path, serde_json::to_vec(&json!({"loggedIn":auth["loggedIn"],"identified":state.core.account_key().is_some()})).unwrap_or_default());
            }
            return Ok(auth);
        }
        Err(Error::new("TIMEOUT","登录超时，请重新登录"))
    }.await;
    let _ = window.clear_all_browsing_data();
    let _ = window.close();
    result
}

#[cfg(any(target_os = "windows", test))]
pub(super) fn windows_explorer_select_arg(path: &std::path::Path) -> Result<String> {
    let raw_cow = path.to_string_lossy();
    let normalized = if let Some(rest) = raw_cow.strip_prefix(r"\\?\UNC\") {
        format!(r"\\{rest}")
    } else if let Some(rest) = raw_cow.strip_prefix(r"\\?\") {
        rest.to_string()
    } else {
        raw_cow.into_owned()
    };
    let raw = normalized.as_str();
    if raw.is_empty()
        || raw.contains('"')
        || raw.contains('\0')
        || raw.contains('\r')
        || raw.contains('\n')
    {
        return Err(Error::new(
            "INVALID_ARG",
            "路径包含非法字符，无法在资源管理器中定位",
        ));
    }
    // 剥离非根路径的尾随反斜杠/斜杠，避免 `...\"` 触发 Windows CommandLineToArgvW 引号转义。
    let trimmed = raw.trim_end_matches(['\\', '/']);
    let bytes = trimmed.as_bytes();
    if bytes.len() == 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        // 盘符根（如 C:\）不含空格/逗号，直接不加引号传 /select,C:\ 避免尾部裸 \" 转义。
        return Ok(format!("/select,{trimmed}\\"));
    }
    if trimmed.is_empty() {
        return Err(Error::new(
            "INVALID_ARG",
            "路径无效，无法在资源管理器中定位",
        ));
    }
    Ok(format!("/select,\"{trimmed}\""))
}

#[cfg(any(target_os = "windows", test))]
pub(super) fn windows_explorer_exit_ok(code: Option<i32>) -> bool {
    // Windows explorer.exe 委派给已运行外壳进程时正常返回退出码 1。
    matches!(code, Some(0) | Some(1))
}

pub(super) fn create_private_update_stage(parent: &std::path::Path) -> Result<tempfile::TempDir> {
    let mut builder = tempfile::Builder::new();
    builder.prefix("qdl-update-");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    let staging = builder
        .tempdir_in(parent)
        .map_err(|e| Error::new("IO", format!("无法创建安装暂存目录：{e}")))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(staging.path(), std::fs::Permissions::from_mode(0o700))
            .map_err(|e| Error::new("IO", format!("无法设置安装暂存目录权限：{e}")))?;
    }
    Ok(staging)
}

async fn stage_verified_update(
    update: &quark_core::hub::VerifiedUpdate,
    parent: &std::path::Path,
) -> Result<(tempfile::TempDir, PathBuf)> {
    let staging = create_private_update_stage(parent)?;
    let filename = update
        .path()
        .file_name()
        .ok_or_else(|| Error::new("FORBIDDEN", "更新包缺少有效文件名"))?;
    let staged_path = staging.path().join(filename);
    let output = std::fs::File::create_new(&staged_path)
        .map_err(|e| Error::new("IO", format!("无法创建安装暂存文件：{e}")))?;
    update.copy_verified_to(output).await?;
    Ok((staging, staged_path))
}

#[cfg(target_os = "windows")]
fn prune_windows_update_stages(profile: &std::path::Path) {
    let Ok(entries) = std::fs::read_dir(profile) else {
        return;
    };
    for entry in entries.flatten() {
        if !entry
            .file_name()
            .to_string_lossy()
            .starts_with("qdl-update-")
            || !entry.file_type().is_ok_and(|kind| kind.is_dir())
        {
            continue;
        }
        let stale = entry
            .metadata()
            .and_then(|m| m.modified())
            .ok()
            .and_then(|time| time.elapsed().ok())
            .is_some_and(|age| age >= Duration::from_secs(7 * 24 * 3600));
        if stale {
            let _ = std::fs::remove_dir_all(entry.path());
        }
    }
}

fn take_update_status(profile: &std::path::Path) -> Option<&'static str> {
    let path = profile.join("update-result.txt");
    if !std::fs::symlink_metadata(&path).is_ok_and(|meta| meta.is_file() && meta.len() <= 16) {
        return None;
    }
    let status = match std::fs::read_to_string(&path).ok()?.trim() {
        "restored" => "restored",
        "failed" => "failed",
        _ => return None,
    };
    let _ = std::fs::remove_file(path);
    Some(status)
}

pub(super) fn report_update_ready() -> bool {
    use std::io::Write;
    let Some(stage) = std::env::var_os("QDL_REPLACEMENT_STAGE")
        .or_else(|| std::env::var_os("QDL_MAC_UPDATE_STAGE"))
        .map(PathBuf::from)
    else {
        return false;
    };
    if !stage.is_absolute()
        || !stage
            .file_name()
            .is_some_and(|name| name.to_string_lossy().starts_with("qdl-update-"))
    {
        return false;
    }
    let Ok(meta) = std::fs::symlink_metadata(&stage) else {
        return false;
    };
    if !meta.is_dir() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.uid() != unsafe { libc::geteuid() } || meta.mode() & 0o077 != 0 {
            return false;
        }
    }
    #[cfg(target_os = "windows")]
    {
        use std::os::windows::fs::MetadataExt;
        if meta.file_attributes() & 0x400 != 0 {
            return false;
        }
    }
    let tmp = stage.join("ready.tmp");
    let dst = stage.join("ready");
    let written = (|| -> std::io::Result<()> {
        let mut marker = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)?;
        writeln!(marker, "{}", std::process::id())?;
        marker.sync_all()?;
        std::fs::rename(&tmp, &dst)?;
        Ok(())
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    written.is_ok()
}

#[cfg(target_os = "macos")]
fn is_readonly_mount(path: &std::path::Path) -> bool {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let Ok(cpath) = CString::new(path.as_os_str().as_bytes()) else {
        return false;
    };
    unsafe {
        let mut st: libc::statfs = std::mem::zeroed();
        if libc::statfs(cpath.as_ptr(), &mut st) != 0 {
            return false;
        }
        (st.f_flags & libc::MNT_RDONLY as u32) != 0
    }
}

#[cfg(target_os = "linux")]
fn linux_relaunch_flags() -> (bool, Vec<String>) {
    let mut extract_and_run = std::env::var_os("APPIMAGE_EXTRACT_AND_RUN")
        .is_some_and(|v| v == "1")
        || std::env::var_os("APPDIR")
            .and_then(|v| v.into_string().ok())
            .is_some_and(|s| s.contains("appimage_extracted_"));
    let mut flags = Vec::new();
    for arg in std::env::args_os().skip(1) {
        if let Some(s) = arg.to_str() {
            match s {
                "--appimage-extract-and-run" => extract_and_run = true,
                "--linux-x11" | "--linux-software-rendering" if !flags.iter().any(|x| x == s) => {
                    flags.push(s.to_string());
                }
                _ => {}
            }
        }
    }
    (extract_and_run, flags)
}

fn record_update_phase(hub: &HubClient, phase: &str, elapsed: Option<Duration>) {
    let level = if matches!(phase, "rollback" | "failed") {
        "warn"
    } else {
        "info"
    };
    hub.record_event_rich(
        level,
        "hub",
        Some("UPDATE_FLOW"),
        "",
        None,
        None,
        elapsed.map(|duration| duration.as_millis() as u64),
        Some(json!({"phase":phase})),
    );
}

fn exit_for_update(app: &tauri::AppHandle) {
    let exit_handle = app.clone();
    tauri::async_runtime::spawn(async move {
        tokio::time::sleep(Duration::from_millis(350)).await;
        request_explicit_exit(&exit_handle);
    });
}

async fn discard_managed_update(state: &State, path: &std::path::Path) {
    let mut package = state.managed_update_package.lock().await;
    if package
        .as_ref()
        .is_some_and(|dir| Some(dir.path()) == path.parent())
    {
        *package = None;
    }
}

async fn install_verified_update(
    state: &tauri::State<'_, State>,
    update: quark_core::hub::VerifiedUpdate,
    silent_install: bool,
) -> Result<Value> {
    #[cfg(target_os = "macos")]
    let _ = silent_install;
    let filename = update
        .path()
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();

    #[cfg(target_os = "windows")]
    {
        use base64::{engine::general_purpose::STANDARD, Engine};
        use std::os::windows::{fs::MetadataExt, process::CommandExt};

        const CREATE_NO_WINDOW: u32 = 0x08000000;
        let profile = state.core.profile_dir();
        let target = std::env::current_exe().map_err(shell_error)?;
        let silent = silent_install;
        let portable = filename.ends_with("-windows-x64-portable.zip")
            && state.hub.config_info(env!("CARGO_PKG_VERSION"))["recommendedAssetKey"]
                == "windows-x64-portable"
            && std::fs::symlink_metadata(&target)
                .is_ok_and(|meta| meta.is_file() && meta.file_attributes() & 0x400 == 0);
        if filename.ends_with(".exe") || portable {
            let parent = if portable {
                target
                    .parent()
                    .ok_or_else(|| Error::new("SYSTEM", "无法定位便携版所在目录"))?
            } else {
                prune_windows_update_stages(&profile);
                &profile
            };
            let (staging, staged_path) = stage_verified_update(&update, parent).await?;
            let paused_ids = state.transfers.pause_all_returning_ids().await?;
            let use_helper = silent || portable;
            let mut cmd;
            if use_helper {
                let system_root = std::env::var_os("SystemRoot")
                    .filter(|path| std::path::Path::new(path).is_absolute())
                    .ok_or_else(|| Error::new("SYSTEM", "无法定位 Windows 系统目录"))?;
                let powershell = PathBuf::from(system_root)
                    .join("System32")
                    .join("WindowsPowerShell")
                    .join("v1.0")
                    .join("powershell.exe");
                let script = include_str!("windows_update.ps1")
                    .encode_utf16()
                    .flat_map(u16::to_le_bytes)
                    .collect::<Vec<_>>();
                cmd = std::process::Command::new(powershell);
                cmd.args([
                    "-NoProfile",
                    "-NonInteractive",
                    "-EncodedCommand",
                    &STANDARD.encode(script),
                ])
                .creation_flags(CREATE_NO_WINDOW)
                .env(
                    "QDL_UPDATE_KIND",
                    if portable { "portable" } else { "setup" },
                )
                .env("QDL_UPDATE_STAGE", staging.path())
                .env("QDL_UPDATE_SETUP", &staged_path)
                .env("QDL_UPDATE_APP", &target)
                .env("QDL_UPDATE_PARENT", std::process::id().to_string())
                .env("QDL_UPDATE_STATUS", profile.join("update-result.txt"));
            } else {
                cmd = std::process::Command::new(&staged_path);
                cmd.current_dir(staging.path());
            }
            if let Err(e) = cmd.spawn() {
                let _ = state.transfers.resume_ids(&paused_ids).await;
                state.transfers.notify_change();
                return Err(Error::new("SYSTEM", format!("无法启动 Windows 更新：{e}")));
            }
            let _ = staging.keep();
            discard_managed_update(state, update.path()).await;
            return Ok(json!({
                "ok": true,
                "mode": if portable { "inplace_swap" } else { "installer_launched" },
                "restarting": true,
                "message": if use_helper { "正在退出当前版本，更新完成后会重新打开" } else { "已启动安装程序并正在退出当前版本，请按提示完成升级" }
            }));
        }
    }

    #[cfg(target_os = "macos")]
    if filename.ends_with(".zip") {
        let app_bundle = std::env::current_exe().ok().and_then(|exe| {
            exe.ancestors()
                .find(|p| p.extension().and_then(|e| e.to_str()) == Some("app"))
                .map(PathBuf::from)
        });
        if let Some(app_bundle) = app_bundle {
            let bundle_str = app_bundle.to_string_lossy();
            if bundle_str.contains("/AppTranslocation/") || is_readonly_mount(&app_bundle) {
                let revealed = open_local(update.path().to_path_buf(), true).await.is_ok();
                return Ok(json!({
                    "ok": true,
                    "mode": "reveal_translocated",
                    "restarting": false,
                    "revealed": revealed,
                    "message": if revealed {
                        "当前应用位于只读磁盘映像或临时隔离路径，无法原地覆盖升级。已打开下载目录，请先将新版拖入「应用程序」文件夹后再运行。"
                    } else {
                        "当前应用位于只读磁盘映像或临时隔离路径，无法原地覆盖升级；且自动打开下载目录失败，请手动查看更新包后拖入「应用程序」文件夹。"
                    }
                }));
            }
            if let Some(parent) = app_bundle.parent() {
                match stage_verified_update(&update, parent).await {
                    Ok((staging, staged_path)) => {
                        let paused_ids = state.transfers.pause_all_returning_ids().await?;
                        if let Err(e) = std::process::Command::new("/bin/sh")
                            .arg("-c")
                            .arg(include_str!("macos_update.sh"))
                            .arg("qdl-updater")
                            .arg(std::process::id().to_string())
                            .arg(staged_path)
                            .arg(staging.path())
                            .arg(app_bundle)
                            .arg(state.core.profile_dir().join("update-result.txt"))
                            .spawn()
                        {
                            let _ = state.transfers.resume_ids(&paused_ids).await;
                            state.transfers.notify_change();
                            return Err(Error::new("SYSTEM", format!("无法启动应用原位升级：{e}")));
                        }
                        let _ = staging.keep();
                        discard_managed_update(state, update.path()).await;
                        return Ok(json!({
                            "ok": true,
                            "mode": "inplace_swap",
                            "restarting": true,
                            "message": "正在自动替换应用并重启至新版本…"
                        }));
                    }
                    Err(error) if error.code != "IO" => return Err(error),
                    Err(_) => {}
                }
            }
        }
    }

    #[cfg(target_os = "linux")]
    if filename.ends_with(".appimage") {
        if let Some(target) = std::env::var_os("APPIMAGE")
            .map(PathBuf::from)
            .filter(|p| p.is_absolute() && std::fs::symlink_metadata(p).is_ok_and(|m| m.is_file()))
        {
            let parent = target
                .parent()
                .ok_or_else(|| Error::new("SYSTEM", "无法定位 AppImage 所在目录"))?;
            match stage_verified_update(&update, parent).await {
                Ok((staging, staged_path)) => {
                    let paused_ids = state.transfers.pause_all_returning_ids().await?;
                    // Start outside the FUSE mount and give the helper its own process group.
                    use std::os::unix::process::CommandExt;
                    let (extract_and_run, extra_flags) = linux_relaunch_flags();
                    let mut cmd = std::process::Command::new("/bin/sh");
                    cmd.arg("-c")
                        .arg(include_str!("linux_appimage_update.sh"))
                        .arg("qdl-appimage-update")
                        .arg(std::process::id().to_string())
                        .arg(staged_path)
                        .arg(staging.path())
                        .arg(&target)
                        .arg(state.core.profile_dir().join("update-result.txt"))
                        .args(&extra_flags)
                        .env_remove("LD_LIBRARY_PATH")
                        .current_dir(parent)
                        .process_group(0);
                    if extract_and_run {
                        cmd.env("APPIMAGE_EXTRACT_AND_RUN", "1");
                    }
                    if let Err(e) = cmd.spawn() {
                        let _ = state.transfers.resume_ids(&paused_ids).await;
                        state.transfers.notify_change();
                        return Err(Error::new("SYSTEM", format!("无法启动 AppImage 更新：{e}")));
                    }
                    let _ = staging.keep();
                    discard_managed_update(state, update.path()).await;
                    return Ok(json!({
                        "ok": true,
                        "mode": "inplace_swap",
                        "restarting": true,
                        "message": "正在自动替换 AppImage 并打开新版本…"
                    }));
                }
                Err(error) if error.code != "IO" => return Err(error),
                Err(_) => {}
            }
        }
    }

    #[cfg(target_os = "linux")]
    if filename.ends_with(".deb") {
        let target = std::env::current_exe().map_err(shell_error)?;
        if silent_install
            && target == std::path::Path::new("/usr/bin/quark-drive-lite-tauri")
            && std::path::Path::new("/usr/bin/pkcon").is_file()
        {
            let (staging, staged_path) =
                stage_verified_update(&update, &state.core.profile_dir()).await?;
            let paused_ids = state.transfers.pause_all_returning_ids().await?;
            // PackageKit handles dependency resolution and the desktop authorization dialog.
            // Keep the current client open until the system confirms the new package is installed.
            let joined = tauri::async_runtime::spawn_blocking(move || {
                let result = install_deb_with_packagekit(&staged_path);
                drop(staging);
                result
            })
            .await
            .map_err(shell_error);
            let installed = match joined {
                Ok(Ok(ok)) => ok,
                Ok(Err(e)) => {
                    let _ = state.transfers.resume_ids(&paused_ids).await;
                    state.transfers.notify_change();
                    return Err(e);
                }
                Err(e) => {
                    let _ = state.transfers.resume_ids(&paused_ids).await;
                    state.transfers.notify_change();
                    return Err(e);
                }
            };
            if !installed {
                let _ = state.transfers.resume_ids(&paused_ids).await;
                state.transfers.notify_change();
                return Err(Error::new(
                    "INSTALL_FAILED",
                    "系统未完成安装，当前应用仍可使用。可重试或选择「立即打开安装包」。",
                ));
            }
            discard_managed_update(state, update.path()).await;
            use std::os::unix::process::CommandExt;
            let (_extract_and_run, extra_flags) = linux_relaunch_flags();
            std::process::Command::new("/bin/sh")
                .args([
                    "-c",
                    r#"pid=$1; target=$2; shift 2
for i in $(/usr/bin/seq 1 120); do
    if ! kill -0 "$pid" 2>/dev/null; then exec "$target" "$@"; fi
    /bin/sleep 0.25
done"#,
                    "qdl-deb-relaunch",
                ])
                .arg(std::process::id().to_string())
                .arg(target)
                .args(&extra_flags)
                .process_group(0)
                .spawn()
                .map_err(|e| {
                    Error::new("SYSTEM", format!("系统安装已完成，请重新打开应用：{e}"))
                })?;
            return Ok(json!({
                "ok": true, "mode": "installer_launched", "restarting": true,
                "message": "系统安装已完成，正在打开新版本…"
            }));
        }

        update.verify().await?;
        if open_local(update.path().to_path_buf(), false).await.is_ok() {
            return Ok(json!({
                "ok": true, "mode": "installer_opened", "restarting": false,
                "message": "已将安装包交给系统，请完成系统确认后重新打开应用"
            }));
        }
    }

    update.verify().await?;
    open_local(update.path().to_path_buf(), true).await?;
    #[cfg(target_os = "windows")]
    let message = "已在资源管理器中定位便携版压缩包，解压覆盖即可完成升级";
    #[cfg(target_os = "macos")]
    let message = "已在访达中定位更新包，解压替换即可升级";
    #[cfg(not(any(target_os = "windows", target_os = "macos")))]
    let message = "已在文件管理器中定位更新包，请安装升级";
    Ok(json!({
        "ok": true,
        "mode": "revealed",
        "restarting": false,
        "message": message
    }))
}

#[cfg(target_os = "linux")]
fn install_deb_with_packagekit(path: &std::path::Path) -> Result<bool> {
    const PACKAGE: &str = "quark-drive-lite";
    let control = |field: &str| {
        std::process::Command::new("/usr/bin/dpkg-deb")
            .arg("-f")
            .arg(path)
            .arg(field)
            .output()
            .ok()
            .filter(|output| output.status.success())
            .and_then(|output| String::from_utf8(output.stdout).ok())
            .map(|value| value.trim().to_owned())
    };
    let version = control("Version")
        .filter(|version| quark_core::hub::version_is_newer(version, env!("CARGO_PKG_VERSION")))
        .ok_or_else(|| Error::new("INVALID_MANIFEST", "更新包版本与当前版本不匹配"))?;
    if control("Package").as_deref() != Some(PACKAGE) {
        return Err(Error::new(
            "INVALID_MANIFEST",
            "更新包与系统已安装的软件不一致",
        ));
    }
    let mut command = std::process::Command::new("/usr/bin/pkcon");
    command.args(["--noninteractive", "--allow-untrusted"]);
    // Debian treats a dash as a packaging revision. A newer stable app can sort before
    // its Beta in dpkg. The signed package version must already be newer as an app.
    if !version.contains('-') && env!("CARGO_PKG_VERSION").starts_with(&format!("{version}-")) {
        command.arg("--allow-downgrade");
    }
    let status = command
        .arg("install-local")
        .arg(path)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map_err(shell_error)?;
    if !status.success() {
        return Ok(false);
    }
    let installed = std::process::Command::new("/usr/bin/dpkg-query")
        .args(["-W", "-f=${Status}\n${Version}\n", PACKAGE])
        .output()
        .map_err(shell_error)?;
    let expected = format!("install ok installed\n{version}");
    Ok(installed.status.success()
        && String::from_utf8_lossy(&installed.stdout).trim_end() == expected)
}

async fn open_local(path: PathBuf, reveal: bool) -> Result<Value> {
    let action = native_text(if reveal { "reveal" } else { "open" });
    if !path.is_absolute()
        || !path
            .try_exists()
            .map_err(|e| file_action_error(action, &e))?
    {
        return Err(Error::new("NOT_FOUND", native_text("not_found")));
    }
    #[cfg(target_os = "linux")]
    if reveal && linux_desktop::show_item(&path).await.is_ok() {
        return Ok(Value::Null);
    }
    tauri::async_runtime::spawn_blocking(move || {
        if reveal {
            #[cfg(target_os = "macos")]
            {
                let status = std::process::Command::new("/usr/bin/open")
                    .arg("-R")
                    .arg(&path)
                    .status()
                    .map_err(|e| file_action_error(action, &e))?;
                if !status.success() {
                    return Err(Error::new(
                        "SYSTEM",
                        status.code().map_or_else(
                            || action.to_string(),
                            |code| format!("{action} ({code})"),
                        ),
                    ));
                }
                return Ok(());
            }
            #[cfg(target_os = "windows")]
            {
                use std::os::windows::process::CommandExt;
                let explorer = std::env::var_os("SystemRoot")
                    .filter(|p| std::path::Path::new(p).is_absolute())
                    .map(|p| PathBuf::from(p).join("explorer.exe"))
                    .filter(|p| p.is_file())
                    .unwrap_or_else(|| PathBuf::from("explorer.exe"));
                let arg = windows_explorer_select_arg(&path)?;
                let status = std::process::Command::new(explorer)
                    .raw_arg(&arg)
                    .status()
                    .map_err(|e| file_action_error(action, &e))?;
                if !(status.success() || windows_explorer_exit_ok(status.code())) {
                    return Err(Error::new(
                        "SYSTEM",
                        status.code().map_or_else(
                            || action.to_string(),
                            |code| format!("{action} ({code})"),
                        ),
                    ));
                }
                return Ok(());
            }
            #[cfg(not(any(target_os = "macos", target_os = "windows")))]
            {
                let folder = if path.is_dir() {
                    path.as_path()
                } else {
                    path.parent().unwrap_or(&path)
                };
                return open::that(folder).map_err(|e| file_action_error(action, &e));
            }
        }
        open::that(path).map_err(|e| file_action_error(action, &e))
    })
    .await
    .map_err(|_| Error::new("SYSTEM", action))??;
    Ok(Value::Null)
}

async fn dialog(
    app: &tauri::AppHandle,
    window: &tauri::WebviewWindow,
    method: &str,
    params: Value,
) -> Result<Value> {
    if matches!(method, "dialog.openPath" | "dialog.showInFolder") {
        return open_local(
            PathBuf::from(params["path"].as_str().unwrap_or("")),
            method == "dialog.showInFolder",
        )
        .await;
    }
    #[cfg(target_os = "linux")]
    {
        let _ = window;
        return linux_desktop::dialog(app, method, params).await;
    }

    #[cfg(not(target_os = "linux"))]
    {
        let _ = app;
        platform_dialog(window, method, params).await
    }
}

#[cfg(not(target_os = "linux"))]
async fn platform_dialog(
    window: &tauri::WebviewWindow,
    method: &str,
    params: Value,
) -> Result<Value> {
    let picker = |title| {
        let mut picker = rfd::AsyncFileDialog::new()
            .set_parent(window)
            .set_title(title);
        if let Some(p) = params["defaultPath"].as_str().filter(|s| !s.is_empty()) {
            picker = picker.set_directory(p);
        }
        picker
    };
    match method {
        "dialog.pickFiles" => Ok(json!(picker(native_text("pick_files"))
            .pick_files()
            .await
            .unwrap_or_default()
            .iter()
            .map(|h| h.path().to_string_lossy().to_string())
            .collect::<Vec<_>>())),
        "dialog.pickDirs" => Ok(json!(picker(desktop_locale::pick_dirs_title(&params))
            .pick_folders()
            .await
            .unwrap_or_default()
            .iter()
            .map(|h| h.path().to_string_lossy().to_string())
            .collect::<Vec<_>>())),
        "dialog.saveDir" => Ok(json!(picker(desktop_locale::directory_picker_title(
            &params
        ))
        .pick_folder()
        .await
        .map(|h| h.path().to_string_lossy().to_string()))),
        "dialog.confirm" => {
            let (title, message, detail) = desktop_locale::confirmation(&params);
            #[cfg(target_os = "macos")]
            let ok = desktop_locale::macos_text("Common", "OK", native_text("ok"));
            #[cfg(target_os = "macos")]
            let buttons = rfd::MessageButtons::OkCancelCustom(
                ok.clone(),
                desktop_locale::macos_text("Common", "Cancel", native_text("cancel")),
            );
            #[cfg(not(target_os = "macos"))]
            let buttons = rfd::MessageButtons::OkCancel;
            let result = rfd::AsyncMessageDialog::new()
                .set_parent(window)
                .set_title(title)
                .set_description(if detail.is_empty() {
                    message.to_owned()
                } else {
                    format!("{message}\n{detail}")
                })
                .set_buttons(buttons)
                .show()
                .await;
            #[cfg(target_os = "macos")]
            let confirmed =
                matches!(result, rfd::MessageDialogResult::Custom(label) if label == ok);
            #[cfg(not(target_os = "macos"))]
            let confirmed = result == rfd::MessageDialogResult::Ok;
            Ok(json!(confirmed))
        }
        _ => Err(Error::new("INVALID_ARG", "未知系统操作")),
    }
}

#[tauri::command]
pub(super) async fn smoke_report(
    window: tauri::WebviewWindow,
    app: tauri::AppHandle,
    report: Value,
) -> Result<()> {
    if !cfg!(debug_assertions) || !trusted(&window) {
        return Err(Error::new("FORBIDDEN", "仅开发验收可用"));
    }
    if let Some(path) = std::env::var_os("QK_SMOKE_REPORT") {
        std::fs::write(
            path,
            serde_json::to_vec_pretty(&report).map_err(shell_error)?,
        )
        .map_err(shell_error)?;
        if std::env::var_os("QK_SMOKE_EXIT").is_some() {
            app.exit(0);
        }
    }
    Ok(())
}

pub(super) fn show_startup_notice(title: &str, message: &str, is_error: bool) {
    eprintln!("[quark-drive-lite] {title}: {message}");
    if std::env::var_os("QK_SMOKE_REPORT").is_some() {
        return;
    }
    #[cfg(not(target_os = "linux"))]
    {
        #[cfg(target_os = "macos")]
        let buttons = rfd::MessageButtons::OkCustom(desktop_locale::macos_text(
            "Common",
            "OK",
            native_text("ok"),
        ));
        #[cfg(not(target_os = "macos"))]
        let buttons = rfd::MessageButtons::Ok;
        rfd::MessageDialog::new()
            .set_title(title)
            .set_description(message)
            .set_level(if is_error {
                rfd::MessageLevel::Error
            } else {
                rfd::MessageLevel::Info
            })
            .set_buttons(buttons)
            .show();
    }
    #[cfg(target_os = "linux")]
    {
        let _ = is_error;
        let _ = std::process::Command::new("notify-send")
            .args(["--app-name", "Quark Drive Lite"])
            .arg(title)
            .arg(message)
            .status();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pending_open_view_is_consumed_only_after_the_renderer_is_ready() {
        let ready = AtomicBool::new(false);
        let pending = Mutex::new(None);
        let request = json!({ "view": "transfers" });

        queue_pending_open_view(&pending, request.clone());
        assert_eq!(
            take_pending_open_view_if_ready(&ready, &pending),
            None,
            "a request must stay queued while the WebView is loading"
        );

        ready.store(true, Ordering::SeqCst);
        assert_eq!(
            take_pending_open_view_if_ready(&ready, &pending),
            Some(request)
        );
        assert_eq!(
            take_pending_open_view(&pending),
            Value::Null,
            "a queued request must be delivered at most once"
        );
    }
}
