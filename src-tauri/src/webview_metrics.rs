//! Local-only WebView process and lifecycle diagnostics.

use serde_json::{json, Value};
use std::{
    path::Path,
    sync::atomic::{AtomicU64, Ordering},
};

#[derive(Default)]
pub(super) struct LifecycleMetrics {
    release_requested_at_ms: AtomicU64,
    last_release_ms: AtomicU64,
    last_restore_ms: AtomicU64,
    release_count: AtomicU64,
    restore_count: AtomicU64,
    release_failures: AtomicU64,
    restore_failures: AtomicU64,
}

impl LifecycleMetrics {
    pub(super) fn begin_release(&self) {
        self.release_requested_at_ms
            .store(unix_ms(), Ordering::Relaxed);
    }

    pub(super) fn finish_release(&self, succeeded: bool) {
        let requested = self.release_requested_at_ms.load(Ordering::Relaxed);
        if succeeded {
            let elapsed = unix_ms().saturating_sub(requested);
            self.last_release_ms.store(elapsed, Ordering::Relaxed);
            self.release_count.fetch_add(1, Ordering::Relaxed);
        } else {
            self.release_failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(super) fn finish_restore(&self, elapsed_ms: u64, succeeded: bool) {
        if succeeded {
            self.last_restore_ms.store(elapsed_ms, Ordering::Relaxed);
            self.restore_count.fetch_add(1, Ordering::Relaxed);
        } else {
            self.restore_failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(super) fn snapshot(&self) -> Value {
        json!({
            "lastReleaseMs": self.last_release_ms.load(Ordering::Relaxed),
            "lastRestoreMs": self.last_restore_ms.load(Ordering::Relaxed),
            "releaseCount": self.release_count.load(Ordering::Relaxed),
            "restoreCount": self.restore_count.load(Ordering::Relaxed),
            "releaseFailures": self.release_failures.load(Ordering::Relaxed),
            "restoreFailures": self.restore_failures.load(Ordering::Relaxed)
        })
    }
}

fn unix_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

#[cfg(target_os = "windows")]
pub(super) fn webview_processes(profile_dir: &Path) -> Value {
    use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System, UpdateKind};

    let marker = profile_dir
        .join("webview")
        .to_string_lossy()
        .replace("\\\\?\\", "")
        .to_ascii_lowercase();
    let mut system = match System::new() {
        Ok(system) => system,
        Err(_) => return summarize(Vec::new()),
    };
    system.refresh_processes_specifics(
        ProcessesToUpdate::All,
        true,
        ProcessRefreshKind::nothing()
            .with_memory()
            .with_cmd(UpdateKind::Always)
            .with_exe(UpdateKind::OnlyIfNotSet),
    );
    let mut processes = Vec::new();
    for process in system.processes().values() {
        let name = process.name().to_string_lossy().to_ascii_lowercase();
        if !name.contains("msedgewebview2") {
            continue;
        }
        let cmdline = process
            .cmd()
            .iter()
            .map(|part| part.to_string_lossy())
            .collect::<Vec<_>>()
            .join(" ")
            .to_ascii_lowercase();
        let owned = (!marker.is_empty() && cmdline.contains(&marker))
            || cmdline.contains("--webview-exe-name=quark-drive-lite-tauri.exe");
        if !owned {
            continue;
        }
        let kind = if cmdline.contains("--type=renderer") {
            "renderer"
        } else if cmdline.contains("--type=gpu-process") {
            "gpu"
        } else if cmdline.contains("--type=utility") {
            "utility"
        } else {
            "browser"
        };
        processes.push((kind, process.memory(), process.virtual_memory()));
    }
    summarize(processes)
}

#[cfg(not(target_os = "windows"))]
pub(super) fn webview_processes(_profile_dir: &Path) -> Value {
    json!({
        "supported": false,
        "count": 0,
        "browser": 0,
        "renderer": 0,
        "gpu": 0,
        "utility": 0,
        "workingSetBytes": 0,
        "privateBytes": 0
    })
}

#[cfg(target_os = "windows")]
fn summarize(processes: Vec<(&'static str, u64, u64)>) -> Value {
    let count = processes.len();
    let mut browser = 0;
    let mut renderer = 0;
    let mut gpu = 0;
    let mut utility = 0;
    let mut working_set = 0u64;
    let mut private = 0u64;
    for (kind, memory, virtual_memory) in processes {
        match kind {
            "renderer" => renderer += 1,
            "gpu" => gpu += 1,
            "utility" => utility += 1,
            _ => browser += 1,
        }
        working_set = working_set.saturating_add(memory);
        private = private.saturating_add(virtual_memory);
    }
    json!({
        "supported": true,
        "count": count,
        "browser": browser,
        "renderer": renderer,
        "gpu": gpu,
        "utility": utility,
        "workingSetBytes": working_set,
        "privateBytes": private
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifecycle_metrics_record_only_aggregates() {
        let metrics = LifecycleMetrics::default();
        metrics.begin_release();
        metrics.finish_release(true);
        metrics.finish_release(false);
        metrics.finish_restore(42, true);
        metrics.finish_restore(10, false);
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot["releaseCount"], 1);
        assert_eq!(snapshot["releaseFailures"], 1);
        assert_eq!(snapshot["restoreCount"], 1);
        assert_eq!(snapshot["lastRestoreMs"], 42);
        assert_eq!(snapshot["restoreFailures"], 1);
        assert!(snapshot.get("path").is_none());
    }
}
