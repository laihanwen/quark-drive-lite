//! Intercepts Windows session-end notifications before tao exits the process.
//!
//! `tao` handles `WM_ENDSESSION` by calling `std::process::exit`, which skips
//! Tauri's normal shutdown path. This focused subclass hook lets the existing
//! bounded checkpoint coordinator run before tao receives the message.

use crate::State;
use std::ffi::c_void;
use tauri::{AppHandle, Manager};
use windows_sys::Win32::{
    Foundation::{HWND, LPARAM, LRESULT, WPARAM},
    UI::{
        Shell::{DefSubclassProc, RemoveWindowSubclass, SetWindowSubclass},
        WindowsAndMessaging::{WM_ENDSESSION, WM_NCDESTROY, WM_QUERYENDSESSION},
    },
};

const SUBCLASS_ID: usize = 0x5144_4c53;

struct Hook {
    app: AppHandle,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SessionMessage {
    Query,
    EndAccepted,
    EndCancelled,
    WindowDestroyed,
    Other,
}

fn classify(msg: u32, wparam: WPARAM) -> SessionMessage {
    match msg {
        WM_QUERYENDSESSION => SessionMessage::Query,
        WM_ENDSESSION if wparam == 0 => SessionMessage::EndCancelled,
        WM_ENDSESSION => SessionMessage::EndAccepted,
        WM_NCDESTROY => SessionMessage::WindowDestroyed,
        _ => SessionMessage::Other,
    }
}

pub(super) fn install(window: &tauri::WebviewWindow, app: &AppHandle) {
    let Ok(hwnd) = window.hwnd() else {
        return;
    };
    let raw: *mut c_void = hwnd.0;
    let data = Box::into_raw(Box::new(Hook { app: app.clone() })) as usize;
    // SAFETY: `raw` is the live HWND owned by this window and the callback
    // remains installed until the corresponding WM_NCDESTROY removes it.
    // `data` owns one Box<Hook> and is reclaimed exactly once on destruction.
    let installed = unsafe { SetWindowSubclass(raw, Some(subclass_proc), SUBCLASS_ID, data) } != 0;
    if !installed {
        // SAFETY: installation failed, so the callback can never observe
        // `data`; reclaim the allocation created immediately above.
        unsafe {
            drop(Box::from_raw(data as *mut Hook));
        }
    }
}

/// Receives the window's session-end messages before tao's window procedure.
///
/// # Safety
///
/// Windows invokes this callback with the `dwRefData` pointer supplied to
/// `SetWindowSubclass`. `install` guarantees it points to one live `Box<Hook>`,
/// and this function reclaims it only on `WM_NCDESTROY`. The HWND and message
/// parameters follow the Win32 `SUBCLASSPROC` contract.
unsafe extern "system" fn subclass_proc(
    hwnd: HWND,
    msg: u32,
    wparam: WPARAM,
    lparam: LPARAM,
    _id: usize,
    data: usize,
) -> LRESULT {
    let hook = unsafe { &*(data as *const Hook) };
    match classify(msg, wparam) {
        SessionMessage::Query => {
            if let Some(state) = hook.app.try_state::<State>() {
                state
                    .system_shutdown
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        SessionMessage::EndCancelled => {
            if let Some(state) = hook.app.try_state::<State>() {
                state
                    .system_shutdown
                    .store(false, std::sync::atomic::Ordering::SeqCst);
            }
        }
        SessionMessage::EndAccepted => {
            let mut coordinator_completed = false;
            if let Some(state) = hook.app.try_state::<State>() {
                state.shutdown.begin(&hook.app, true);
                coordinator_completed = state
                    .shutdown
                    .wait_for(std::time::Duration::from_millis(3_500));
                if let Some(path) = std::env::var_os("QDL_TEST_SESSION_SHUTDOWN_REPORT") {
                    state
                        .shutdown
                        .write_session_report(&path, coordinator_completed);
                }
            }
            // Windows has already committed to ending the session. Do not rely
            // on tao's `WM_ENDSESSION` branch to return control after our
            // subclass; exit only after the bounded checkpoint coordinator ran.
            std::process::exit(if coordinator_completed { 0 } else { 1 });
        }
        SessionMessage::WindowDestroyed => {
            // SAFETY: the subclass is still installed while this callback is
            // running; remove it before allowing the final message to continue.
            unsafe {
                RemoveWindowSubclass(hwnd, Some(subclass_proc), SUBCLASS_ID);
            }
            // SAFETY: the subclass is removed and no further callback can use
            // `data`; reclaim the single Box allocated by `install`.
            unsafe {
                drop(Box::from_raw(data as *mut Hook));
            }
        }
        SessionMessage::Other => {}
    }
    // SAFETY: forwarding the original arguments to the next subclass or the
    // original window procedure preserves normal tao/Win32 message handling.
    unsafe { DefSubclassProc(hwnd, msg, wparam, lparam) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_messages_are_classified_before_tao_handles_them() {
        assert_eq!(classify(WM_QUERYENDSESSION, 0), SessionMessage::Query);
        assert_eq!(classify(WM_ENDSESSION, 0), SessionMessage::EndCancelled);
        assert_eq!(classify(WM_ENDSESSION, 1), SessionMessage::EndAccepted);
        assert_eq!(classify(WM_NCDESTROY, 0), SessionMessage::WindowDestroyed);
        assert_eq!(classify(0, 0), SessionMessage::Other);
    }
}
