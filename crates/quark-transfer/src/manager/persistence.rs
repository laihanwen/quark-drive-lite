use quark_core::Result;
use serde::Serialize;
use serde_json::{json, Value};
use std::{path::Path, sync::atomic::Ordering, sync::Arc};
use uuid::Uuid;

use super::{err, io_err, TransferManager};

pub(super) fn flush_coalesce_delay_ms(task_count: usize) -> u64 {
    if task_count >= 20_000 {
        4_000
    } else if task_count >= 5_000 {
        2_000
    } else if task_count >= 1_000 {
        800
    } else {
        300
    }
}

pub(super) fn safe_sidecar_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

/// Strip heavy multipart/baseline state once an upload completes while keeping
/// the stamp fields needed by `attributable_upload()`.
pub(super) fn compact_completed_checkpoint(kind: &str, checkpoint: &Value) -> Value {
    if kind != "upload" {
        return json!({});
    }
    let Some(obj) = checkpoint.as_object() else {
        return json!({});
    };
    let mut compact = serde_json::Map::new();
    for key in ["size", "modified", "identity"] {
        if let Some(val) = obj.get(key) {
            if !val.is_null() {
                compact.insert(key.to_owned(), val.clone());
            }
        }
    }
    Value::Object(compact)
}

pub(crate) fn atomic_json(path: &Path, value: &impl Serialize) -> Result<()> {
    use std::io::{BufWriter, Write};
    let parent = path
        .parent()
        .ok_or_else(|| err("INVALID_ARG", "无效的存储目录"))?;
    std::fs::create_dir_all(parent).map_err(io_err)?;
    let temporary = parent.join(format!(".qk-{}.tmp", Uuid::new_v4()));
    let write = (|| {
        {
            let mut opts = std::fs::OpenOptions::new();
            opts.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            let mut writer =
                BufWriter::with_capacity(64 * 1024, opts.open(&temporary).map_err(io_err)?);
            serde_json::to_writer(&mut writer, value).map_err(|error| {
                error.io_error_kind().map_or_else(
                    || err("LOCAL_IO", "任务进度序列化失败"),
                    |kind| io_err(std::io::Error::new(kind, error.to_string())),
                )
            })?;
            writer.flush().map_err(io_err)?;
            writer.get_ref().sync_all().map_err(io_err)?;
            // The writer and file must close before the Windows rename.
        }
        let mut last_err = None;
        for attempt in 0..5u64 {
            match std::fs::rename(&temporary, path) {
                Ok(()) => {
                    last_err = None;
                    break;
                }
                Err(e) => {
                    #[cfg(windows)]
                    let retryable = e.kind() == std::io::ErrorKind::PermissionDenied
                        || matches!(e.raw_os_error(), Some(5 | 32));
                    #[cfg(not(windows))]
                    let retryable = false;
                    if retryable && attempt < 4 {
                        last_err = Some(e);
                        std::thread::sleep(std::time::Duration::from_millis(15 * (attempt + 1)));
                        continue;
                    }
                    last_err = Some(e);
                    break;
                }
            }
        }
        if let Some(e) = last_err {
            return Err(io_err(e));
        }
        #[cfg(unix)]
        if let Err(e) = std::fs::File::open(parent).and_then(|d| d.sync_all()) {
            let ignorable = matches!(
                e.kind(),
                std::io::ErrorKind::Unsupported | std::io::ErrorKind::PermissionDenied
            ) || matches!(e.raw_os_error(), Some(1 | 9 | 22 | 45 | 95 | 102));
            if !ignorable {
                let mut error = io_err(e);
                error.code = "PERSIST_REPLACED_UNCERTAIN".into();
                error.message = "任务记录已替换，但目录持久化状态未确认".into();
                return Err(error);
            }
        }
        Ok(())
    })();
    if write.is_err() {
        let _ = std::fs::remove_file(temporary);
    }
    write
}

impl TransferManager {
    pub(super) fn mark_dirty(&self) -> u64 {
        self.inner.persist_seq.fetch_add(1, Ordering::AcqRel) + 1
    }

    pub(super) fn mark_persisted(&self, seq: u64) {
        self.inner.persisted_seq.fetch_max(seq, Ordering::Release);
        if self.confirm_dispatches_through(seq) {
            self.notify_scheduler();
        }
    }

    fn confirm_dispatches_through(&self, seq: u64) -> bool {
        let mut pending = self
            .inner
            .pending_dispatch_confirmation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let before = pending.len();
        pending.retain(|_, required_seq| *required_seq > seq);
        before != pending.len()
    }

    pub(super) fn mark_dispatch_pending_confirmation(&self, id: &str, seq: u64) {
        self.inner
            .pending_dispatch_confirmation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(id.to_owned(), seq);
    }

    pub(super) fn dispatch_awaits_confirmation(&self, id: &str) -> bool {
        self.inner
            .pending_dispatch_confirmation
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains_key(id)
    }

    pub(super) fn checkpoint_sidecar_path(&self, id: &str) -> Option<std::path::PathBuf> {
        safe_sidecar_id(id).then(|| self.inner.checkpoint_dir.join(format!("{id}.json")))
    }

    pub(super) fn write_checkpoint_sidecar(&self, id: &str, checkpoint: &Value) -> Result<()> {
        if checkpoint.is_null()
            || checkpoint
                .as_object()
                .is_some_and(serde_json::Map::is_empty)
        {
            self.remove_checkpoint_sidecar(id);
            return Ok(());
        }
        let Some(path) = self.checkpoint_sidecar_path(id) else {
            return Ok(());
        };
        atomic_json(&path, checkpoint)
    }

    pub(crate) fn remove_checkpoint_sidecar(&self, id: &str) {
        if let Some(path) = self.checkpoint_sidecar_path(id) {
            let _ = std::fs::remove_file(path);
        }
    }

    fn has_pending_or_active_work(&self) -> bool {
        let active_any = !self.inner.active.lock().unwrap().is_empty();
        if active_any {
            return true;
        }
        self.inner
            .tasks
            .lock()
            .unwrap()
            .iter()
            .any(|t| t.status == "pending")
    }

    fn drain_flushed_sidecars(&self) {
        let flushed_seq = self.inner.persisted_seq.load(Ordering::Acquire);
        let to_clean = {
            let mut pending = self.inner.pending_sidecar_cleanups.lock().unwrap();
            if pending.is_empty() {
                return;
            }
            let mut ready = Vec::new();
            let mut keep = Vec::new();
            for (seq, id, finished_task) in pending.drain(..) {
                if seq <= flushed_seq {
                    ready.push((id, finished_task));
                } else {
                    keep.push((seq, id, finished_task));
                }
            }
            *pending = keep;
            ready
        };
        for (id, finished_task) in to_clean {
            if let Some(task) = finished_task {
                if task.kind == "download" && task.status == "done" {
                    // Queue state is durable at this point. Removing the
                    // task-owned hard-link name is now best-effort cleanup.
                    let _ = crate::download::cleanup_download_sync(&task);
                }
            }
            self.remove_checkpoint_sidecar(&id);
        }
    }

    pub(super) fn flush_dirty_sync(&self) -> Result<()> {
        self.persist_group(false)?;
        self.drain_flushed_sidecars();
        Ok(())
    }

    pub async fn flush_pending(&self) -> Result<()> {
        let mgr = self.clone();
        tokio::task::spawn_blocking(move || mgr.flush_dirty_sync())
            .await
            .map_err(|_| err("LOCAL_IO", "无法刷盘任务队列"))?
    }

    pub(super) fn start_flusher(&self) {
        if self.inner.flusher_started.swap(true, Ordering::SeqCst) {
            return;
        }
        let weak = Arc::downgrade(&self.inner);
        tokio::spawn(async move {
            loop {
                let Some(inner) = weak.upgrade() else {
                    break;
                };
                let notify = inner.flush_notify.clone();
                let notified = notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if inner.persist_seq.load(Ordering::Acquire)
                    <= inner.persisted_seq.load(Ordering::Acquire)
                {
                    drop(inner);
                    notified.await;
                    continue;
                }
                let manager = Self {
                    inner,
                    expected_generation: None,
                };
                if manager.has_pending_or_active_work() {
                    let task_count = manager.inner.tasks.lock().unwrap().len();
                    tokio::time::sleep(std::time::Duration::from_millis(flush_coalesce_delay_ms(
                        task_count,
                    )))
                    .await;
                }
                let flush_mgr = manager.clone();
                if !matches!(
                    tokio::task::spawn_blocking(move || flush_mgr.flush_dirty_sync()).await,
                    Ok(Ok(()))
                ) {
                    // A full or read-only disk leaves the queue dirty. Retry without
                    // spinning on an atomic rename that cannot yet succeed.
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                }
            }
        });
    }

    pub(super) fn persist(&self) -> Result<()> {
        self.persist_group(true)
    }

    pub(super) fn persist_group(&self, force: bool) -> Result<()> {
        let target = if force {
            self.mark_dirty()
        } else {
            self.inner.persist_seq.load(Ordering::Acquire)
        };
        self.persist_group_at(target)
    }

    pub(super) fn persist_group_at(&self, target: u64) -> Result<()> {
        let _disk = self.inner.disk.lock().unwrap();
        if target > 0 && self.inner.persisted_seq.load(Ordering::Acquire) >= target {
            let persisted = self.inner.persisted_seq.load(Ordering::Acquire);
            if self.confirm_dispatches_through(persisted) {
                self.notify_scheduler();
            }
            return Ok(());
        }
        let (captured, snapshot) = {
            let tasks = self.inner.tasks.lock().unwrap();
            (
                self.inner.persist_seq.load(Ordering::Acquire),
                tasks.clone(),
            )
        };
        atomic_json(&self.inner.path, &snapshot)?;
        self.mark_persisted(captured);
        Ok(())
    }
}
