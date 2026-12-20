use quark_core::Result;
use serde_json::json;
use std::{
    collections::HashSet,
    sync::{atomic::Ordering, Arc},
};
use tokio::sync::Notify;

use super::{
    atomic_json, cleanup_download_backend, err, now, reset_download_checkpoint,
    task_matches_account, Task, TransferManager,
};

impl TransferManager {
    pub(super) fn cancel_worker(&self, id: &str) -> Option<Arc<Notify>> {
        self.inner.active.lock().unwrap().get(id).map(|worker| {
            worker.token.cancel();
            worker.done.clone()
        })
    }
    pub(super) async fn wait_for_worker(&self, id: &str, done: Arc<Notify>) {
        let notified = done.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let still_active = self
            .inner
            .active
            .lock()
            .unwrap()
            .get(id)
            .is_some_and(|worker| Arc::ptr_eq(&worker.done, &done));
        if still_active {
            notified.await;
        }
    }
    pub(super) async fn wait_stop(&self, id: &str) {
        if let Some(done) = self.cancel_worker(id) {
            self.wait_for_worker(id, done).await;
        }
    }
    pub(super) async fn flush_control_change(&self) -> Result<()> {
        self.mark_dirty();
        self.inner.changed.notify_waiters();
        let persisted = self.flush_pending().await;
        if persisted.is_err() {
            self.inner.flush_notify.notify_one();
        }
        persisted
    }
    pub(super) async fn commit_tasks_checked(
        &self,
        expected_gen: u64,
        account_key: &str,
        batch: &mut Vec<Task>,
    ) -> Result<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let _control = self.inner.controls.lock().await;
        self.inner.core.ensure_session(expected_gen)?;
        let cur_key = self
            .inner
            .core
            .account_key()
            .ok_or_else(|| err("NEED_LOGIN", "请先登录并验证账号，再创建传输任务"))?;
        if cur_key != account_key {
            return Err(err("STALE_SESSION", "登录状态已变化，请重试"));
        }
        let manager = self.clone();
        let mut moved = std::mem::take(batch);
        tokio::task::spawn_blocking(move || {
            manager.append_and_persist_tasks_inner(&mut moved, false)
        })
        .await
        .map_err(|_| err("LOCAL_IO", "保存传输任务失败"))??;
        self.notify_scheduler();
        Ok(())
    }
    pub(super) async fn stop_task(&self, id: &str, cancel: bool) -> Result<()> {
        let control = self.inner.controls.lock().await;
        let (kind, should_stop_worker, return_after_persist) = {
            let mut tasks = self.inner.tasks.lock().unwrap();
            let Some(t) = tasks.iter_mut().find(|t| t.id == id) else {
                return Ok(());
            };
            if t.status == "done" {
                if self.inner.persisted_seq.load(Ordering::Acquire)
                    >= self.inner.persist_seq.load(Ordering::Acquire)
                {
                    return Ok(());
                }
                // `done` won the publication race but its queue update may
                // still be only in memory. A repeated cancel must act as a
                // durability barrier instead of returning success and then
                // allowing cleanup based on an unconfirmed completion.
                (t.kind.clone(), false, true)
            } else {
                let committed = if cancel && t.kind == "download" {
                    crate::download::committed_download_path(t)
                } else {
                    None
                };
                if let Some((final_path, total)) = committed {
                    // The hard-link commit won before a crash, but the `done`
                    // record was not durable yet. Claim the positively identified
                    // result instead of deleting the task-owned name and leaving
                    // an unexportable orphan final file.
                    t.status = "done".into();
                    t.local_path = Some(final_path.to_string_lossy().into_owned());
                    t.size = total;
                    t.size_known = true;
                    t.transferred = total;
                    t.speed = 0;
                    t.eta = 0;
                    t.error = None;
                    t.error_code = None;
                    t.phase = None;
                    t.cancel_cleanup_pending = false;
                    t.updated_at = now();
                    t.view_revision = self.next_revision();
                    (t.kind.clone(), false, true)
                } else {
                    let target = if cancel { "canceled" } else { "paused" };
                    if (!cancel && t.status == "canceled")
                        || (cancel && t.status == "canceled" && !t.cancel_cleanup_pending)
                    {
                        return Ok(());
                    }
                    if !cancel
                        && t.status == "paused"
                        && self.inner.persisted_seq.load(Ordering::Acquire)
                            >= self.inner.persist_seq.load(Ordering::Acquire)
                    {
                        return Ok(());
                    }
                    t.status = target.into();
                    if cancel {
                        t.share_context = None;
                        t.cancel_cleanup_pending = true;
                    }
                    t.speed = 0;
                    t.eta = -1;
                    t.phase = None;
                    t.updated_at = now();
                    t.view_revision = self.next_revision();
                    (t.kind.clone(), true, false)
                }
            }
        };
        if return_after_persist {
            return self.flush_control_change().await;
        }
        let worker = if should_stop_worker {
            self.cancel_worker(id)
        } else {
            None
        };

        if !cancel {
            // Pause persists immediately, then lets the worker observe the
            // cancellation token and shut down. Other controls remain serialized.
            let persisted = self.flush_control_change().await;
            drop(control);
            if let Some(done) = worker {
                self.wait_for_worker(id, done).await;
            }
            return persisted;
        }

        // Persist the canceled state before deleting task-owned data. If cleanup
        // or the second durable update fails, the pending marker lets a later
        // cancel call resume without treating missing progress as resumable.
        let persisted = self.flush_control_change().await;
        if let Err(error) = persisted {
            drop(control);
            return Err(error);
        }
        // The worker may need the same control lock to commit publication.
        // Dropping it before waiting lets publication either observe `canceled`
        // and abort, or finish first so the cancel call sees `done`.
        drop(control);
        if let Some(done) = worker {
            self.wait_for_worker(id, done).await;
        }
        let control = self.inner.controls.lock().await;
        let task = self.task(id)?;
        if task.status != "canceled" {
            return Ok(());
        }
        if !task.cancel_cleanup_pending {
            return Ok(());
        }
        if kind == "download" {
            cleanup_download_backend(&task).await?;
        }
        let manager = self.clone();
        let task_id = id.to_owned();
        tokio::task::spawn_blocking(move || {
            manager.update_durable(&task_id, |task| {
                reset_download_checkpoint(task);
                task.cancel_cleanup_pending = false;
            })
        })
        .await
        .map_err(|_| err("LOCAL_IO", "保存已取消任务状态失败"))??;
        self.remove_checkpoint_sidecar(id);
        drop(control);
        Ok(())
    }
    pub(super) async fn requeue_task(
        &self,
        id: &str,
        retry: bool,
        rate_limit_bps: Option<u64>,
    ) -> Result<()> {
        let generation = self.bound_generation()?;
        let can_resume = |t: &Task| {
            matches!(t.status.as_str(), "paused" | "error") || (retry && t.status == "canceled")
        };
        let worker = {
            let _control = self.inner.controls.lock().await;
            self.inner.core.ensure_session(generation)?;
            let t = self.task(id)?;
            if !self.task_belongs_to_current_account(&t) {
                return Err(err(
                    "ACCOUNT_MISMATCH",
                    "请登录创建此任务的账号后继续；旧版未绑定任务请重新创建",
                ));
            }
            if t.was_share && t.share_context.is_none() {
                return Err(err(
                    "SHARE_EXPIRED",
                    "分享下载任务已取消或凭证已清理，请重新导入分享链接",
                ));
            }
            if t.removal_cleanup_pending {
                return Err(err(
                    "REMOVAL_CLEANUP_PENDING",
                    "任务正在移除，不能恢复；请再次从列表移除",
                ));
            }
            if t.status == "canceled" && t.cancel_cleanup_pending {
                return Err(err(
                    "CANCEL_PENDING",
                    "上次取消的临时文件尚未清理，请先再次取消任务",
                ));
            }
            if t.status == "pending" && self.dispatch_awaits_confirmation(id) {
                let manager = self.clone();
                tokio::task::spawn_blocking(move || manager.persist_group(false))
                    .await
                    .map_err(|_| err("LOCAL_IO", "无法确认恢复后的任务列表"))??;
                return Ok(());
            }
            if !can_resume(&t) {
                return Ok(());
            }
            self.cancel_worker(id)
        };
        if let Some(done) = worker {
            self.wait_for_worker(id, done).await;
        }
        {
            let _control = self.inner.controls.lock().await;
            self.inner.core.ensure_session(generation)?;
            let latest = self.task(id)?;
            if latest.was_share && latest.share_context.is_none() {
                return Err(err(
                    "SHARE_EXPIRED",
                    "分享下载任务已取消或凭证已清理，请重新导入分享链接",
                ));
            }
            if latest.removal_cleanup_pending {
                return Err(err(
                    "REMOVAL_CLEANUP_PENDING",
                    "任务正在移除，不能恢复；请再次从列表移除",
                ));
            }
            if latest.status == "canceled" && latest.cancel_cleanup_pending {
                return Err(err(
                    "CANCEL_PENDING",
                    "上次取消的临时文件尚未清理，请先再次取消任务",
                ));
            }
            if !can_resume(&latest) {
                return Ok(());
            }
            let manager = self.clone();
            let task_id = id.to_owned();
            let cur_account = self.inner.core.account_key();
            let cur_uid = self.inner.core.account_user_id();
            tokio::task::spawn_blocking(move || {
                manager.inner.core.ensure_session(generation)?;
                manager.update_durable(&task_id, |t| {
                    if t.status == "canceled" && t.kind == "download" {
                        reset_download_checkpoint(t);
                        t.local_path = None;
                        t.transferred = 0;
                        t.size = 0;
                        t.size_known = false;
                    }
                    if let Some(rate) = rate_limit_bps {
                        t.rate_limit_bps = if rate == 0 {
                            0
                        } else {
                            rate.clamp(16 * 1024, 1_099_511_627_776)
                        };
                    }
                    if cur_account.is_some() && t.account_key != cur_account {
                        t.account_key = cur_account;
                    }
                    if t.account_uid.is_none() {
                        t.account_uid = cur_uid;
                    }
                    t.status = "pending".into();
                    t.error = None;
                    t.error_code = None;
                    t.channel = None;
                    t.fallback_reason = None;
                    t.phase = None;
                    t.sample = None;
                })
            })
            .await
            .map_err(|_| err("LOCAL_IO", "无法保存恢复后的任务列表"))??;
            if self
                .task(id)
                .ok()
                .is_some_and(|t| t.checkpoint == json!({}))
            {
                self.remove_checkpoint_sidecar(id);
            }
        }
        self.notify_scheduler();
        Ok(())
    }
    /// Batched version of `requeue_task` for `transfer.resumeAll` / `transfer.retryFailed`:
    /// mutates a cloned snapshot, atomically persists before committing in-memory state,
    /// and notifies the scheduler once.
    pub(super) async fn requeue_batch(&self, from_status: &str) -> Result<(usize, usize)> {
        let generation = self.inner.core.session_generation();
        let account = self.inner.core.account_key();
        let account_uid = self.inner.core.account_user_id();
        if account.is_none() {
            return Ok((0, 0));
        }
        let workers: Vec<_> = {
            let _control = self.inner.controls.lock().await;
            let active = self.inner.active.lock().unwrap();
            let tasks = self.inner.tasks.lock().unwrap();
            tasks
                .iter()
                .filter(|t| {
                    t.status == from_status
                        && task_matches_account(t, account.as_deref(), account_uid.as_deref())
                        && !(t.was_share && t.share_context.is_none())
                        && !t.removal_cleanup_pending
                })
                .filter_map(|t| {
                    active.get(&t.id).map(|worker| {
                        worker.token.cancel();
                        (t.id.clone(), worker.done.clone())
                    })
                })
                .collect()
        };
        futures_util::future::join_all(workers.into_iter().map(|(id, done)| async move {
            self.wait_for_worker(&id, done).await;
        }))
        .await;
        let (count, skipped_mismatch) = {
            let _control = self.inner.controls.lock().await;
            self.inner.core.ensure_session(generation)?;
            // Workers also publish while a batch resumes. Serialize the read, edit
            // and durable write with worker checkpoints, including unrelated tasks.
            let manager = self.clone();
            let from_status = from_status.to_owned();
            tokio::task::spawn_blocking(move || -> Result<(usize, usize)> {
                let _disk = manager.inner.disk.lock().unwrap();
                manager.inner.core.ensure_session(generation)?;
                let mut tasks = manager.inner.tasks.lock().unwrap();
                let mut candidate = tasks.clone();
                let mut changed = Vec::new();
                let mut skipped = 0;
                let ts = now();
                for (index, t) in candidate.iter_mut().enumerate() {
                    if t.status != from_status {
                        continue;
                    }
                    if t.removal_cleanup_pending {
                        continue;
                    }
                    if !task_matches_account(t, account.as_deref(), account_uid.as_deref()) {
                        skipped += 1;
                        continue;
                    }
                    if t.was_share && t.share_context.is_none() {
                        continue;
                    }
                    t.account_key.clone_from(&account);
                    if t.account_uid.is_none() {
                        t.account_uid.clone_from(&account_uid);
                    }
                    t.status = "pending".into();
                    t.error = None;
                    t.error_code = None;
                    t.channel = None;
                    t.fallback_reason = None;
                    t.sample = None;
                    t.updated_at = ts;
                    changed.push(index);
                }
                if !changed.is_empty() {
                    let seq = manager.mark_dirty();
                    atomic_json(&manager.inner.path, &candidate)?;
                    manager.mark_persisted(seq);
                    for &i in &changed {
                        candidate[i].view_revision = manager.next_revision();
                    }
                    *tasks = candidate;
                    drop(tasks);
                    manager.inner.changed.notify_waiters();
                }
                Ok((changed.len(), skipped))
            })
            .await
            .map_err(|_| err("LOCAL_IO", "无法保存批量恢复的任务列表"))??
        };
        if count > 0 {
            self.notify_scheduler();
        }
        Ok((count, skipped_mismatch))
    }
    pub async fn pause_all(&self) -> Result<()> {
        let _ = self.pause_all_returning_ids().await?;
        Ok(())
    }
    pub async fn pause_all_returning_ids(&self) -> Result<Vec<String>> {
        let (paused_ids, workers, persisted) = {
            let _control = self.inner.controls.lock().await;
            let paused_ids = {
                let mut tasks = self.inner.tasks.lock().unwrap();
                let mut ids = Vec::new();
                for t in tasks.iter_mut() {
                    if t.status == "pending" || t.status == "running" {
                        t.status = "paused".into();
                        t.speed = 0;
                        t.eta = -1;
                        t.updated_at = now();
                        t.view_revision = self.next_revision();
                        ids.push(t.id.clone());
                    }
                }
                ids
            };
            let workers: Vec<_> = {
                let active = self.inner.active.lock().unwrap();
                active
                    .iter()
                    .map(|(id, worker)| {
                        worker.token.cancel();
                        (id.clone(), worker.done.clone())
                    })
                    .collect()
            };
            let persisted = if !paused_ids.is_empty() {
                self.flush_control_change().await
            } else {
                Ok(())
            };
            (paused_ids, workers, persisted)
        };
        futures_util::future::join_all(workers.into_iter().map(|(id, done)| async move {
            self.wait_for_worker(&id, done).await;
        }))
        .await;
        persisted?;
        Ok(paused_ids)
    }
    pub async fn resume_ids(&self, ids: &[String]) -> Result<usize> {
        if ids.is_empty() {
            return Ok(0);
        }
        let target_set: HashSet<String> = ids.iter().cloned().collect();
        let generation = self.inner.core.session_generation();
        let account = self.inner.core.account_key();
        let account_uid = self.inner.core.account_user_id();
        if account.is_none() {
            return Ok(0);
        }
        let count = {
            let _control = self.inner.controls.lock().await;
            self.inner.core.ensure_session(generation)?;
            let manager = self.clone();
            tokio::task::spawn_blocking(move || -> Result<usize> {
                if target_set
                    .iter()
                    .any(|id| manager.dispatch_awaits_confirmation(id))
                {
                    manager.persist_group(false)?;
                }
                let _disk = manager.inner.disk.lock().unwrap();
                let mut tasks = manager.inner.tasks.lock().unwrap();
                let ts = now();
                let mut candidate = tasks.clone();
                let mut n = 0usize;
                let base_rev = manager.inner.revision.load(Ordering::Acquire);
                let mut rev_bump = 0u64;
                for t in candidate.iter_mut() {
                    if target_set.contains(&t.id)
                        && t.status == "paused"
                        && !t.removal_cleanup_pending
                        && task_matches_account(t, account.as_deref(), account_uid.as_deref())
                        && !(t.was_share && t.share_context.is_none())
                    {
                        rev_bump += 1;
                        t.status = "pending".into();
                        t.error = None;
                        t.error_code = None;
                        t.channel = None;
                        t.fallback_reason = None;
                        t.sample = None;
                        t.updated_at = ts;
                        t.view_revision = base_rev + rev_bump;
                        n += 1;
                    }
                }
                if n > 0 {
                    let seq = manager.mark_dirty();
                    atomic_json(&manager.inner.path, &candidate)?;
                    manager.mark_persisted(seq);
                    manager.inner.revision.fetch_add(rev_bump, Ordering::AcqRel);
                    *tasks = candidate;
                    drop(tasks);
                    manager.inner.changed.notify_waiters();
                }
                Ok(n)
            })
            .await
            .map_err(|_| err("LOCAL_IO", "无法恢复暂挂的传输任务"))??
        };
        if count > 0 {
            self.notify_scheduler();
        }
        Ok(count)
    }
}
