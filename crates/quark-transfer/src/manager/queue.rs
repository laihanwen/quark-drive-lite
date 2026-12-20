use quark_core::Result;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::HashSet, path::PathBuf, sync::atomic::Ordering};

use super::{
    atomic_json, checkpoint_u128, current_file_stamp, err, is_upload_checkpoint_fresh, now,
    task_matches_account, TransferManager, VerificationProgress,
};

pub(super) const SMALL_UPLOAD_CONCURRENCY_THRESHOLD_BYTES: u64 = 256 * 1024;
pub(crate) const SMALL_DOWNLOAD_CONCURRENCY_THRESHOLD_BYTES: u64 = 2 * 1024 * 1024;

pub(super) fn small_upload_concurrency_limit(base_limit: usize) -> usize {
    if base_limit >= 2 {
        base_limit.max(base_limit.saturating_mul(3).min(16))
    } else {
        1
    }
}

pub(super) fn small_download_concurrency_limit(base_limit: usize) -> usize {
    if base_limit >= 2 {
        base_limit.max(base_limit.saturating_mul(3).min(8))
    } else {
        1
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ShareDownloadContext {
    pub(crate) pwd_id: String,
    pub(crate) stoken: String,
    pub(crate) share_fid_token: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) passcode: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Task {
    pub(crate) id: String,
    pub(crate) kind: String,
    pub(crate) name: String,
    pub(crate) size: u64,
    #[serde(default)]
    pub(crate) size_known: bool,
    pub(crate) transferred: u64,
    pub(crate) status: String,
    pub(crate) attempts: u32,
    pub(crate) created_at: u64,
    pub(crate) updated_at: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) local_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) local_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) fid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) pdir_fid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) error_code: Option<String>,
    #[serde(default)]
    pub(crate) speed: u64,
    #[serde(default = "unknown_eta")]
    pub(crate) eta: i64,
    #[serde(default)]
    pub(crate) checkpoint: Value,
    #[serde(default)]
    pub(crate) account_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) account_uid: Option<String>,
    #[serde(default)]
    pub(crate) rate_limit_bps: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) share_context: Option<ShareDownloadContext>,
    #[serde(default)]
    pub(crate) was_share: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) channel: Option<String>,
    /// None for standard/legacy tasks. "new" can be claimed exactly once,
    /// "pending" may already have been sent. A receipt allows link renewal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) self_delivery: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) fallback_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) phase: Option<String>,
    #[serde(skip)]
    pub(crate) sample: Option<(std::time::Instant, u64)>,
    #[serde(skip)]
    pub(crate) view_revision: u64,
    #[serde(skip)]
    pub(crate) persistence_warning: bool,
    #[serde(default)]
    pub(crate) cancel_cleanup_pending: bool,
    #[serde(default)]
    pub(crate) removal_cleanup_pending: bool,
}

fn unknown_eta() -> i64 {
    -1
}

pub(super) fn compute_transfer_summary(tasks: &[Task]) -> Value {
    let (mut running, mut pending, mut paused, mut failed, mut finished) =
        (0_u64, 0_u64, 0_u64, 0_u64, 0_u64);
    let (mut down_speed, mut up_speed) = (0_u64, 0_u64);
    for t in tasks {
        match t.status.as_str() {
            "running" => {
                running += 1;
                if t.speed > 0 {
                    if t.kind == "upload" {
                        up_speed = up_speed.saturating_add(t.speed);
                    } else {
                        down_speed = down_speed.saturating_add(t.speed);
                    }
                }
            }
            "pending" => pending += 1,
            "paused" => paused += 1,
            "error" => failed += 1,
            "done" | "canceled" => finished += 1,
            _ => {}
        }
    }
    json!({
        "total": tasks.len(),
        "active": running + pending,
        "running": running,
        "pending": pending,
        "paused": paused,
        "failed": failed,
        "finished": finished,
        "downSpeed": down_speed,
        "upSpeed": up_speed,
    })
}

pub(super) fn eligible_task(
    task: &Task,
    requested: &HashSet<String>,
    all_finished: bool,
    include_paused: bool,
) -> bool {
    (all_finished || requested.contains(&task.id))
        && (matches!(task.status.as_str(), "done" | "error" | "canceled")
            || (include_paused && task.status == "paused"))
}

pub(super) fn public_task(
    task: &Task,
    account_match: bool,
    verification: Option<&VerificationProgress>,
) -> Value {
    let mut value = json!({
        "id": task.id, "kind": task.kind, "name": task.name, "size": task.size,
        "transferred": task.transferred, "status": task.status, "attempts": task.attempts,
        "createdAt": task.created_at, "updatedAt": task.updated_at,
        "speed": task.speed, "eta": task.eta, "rateLimitBps": task.rate_limit_bps,
        "accountMatch": account_match,
        "isShare": task.was_share || task.share_context.is_some(),
        "canSaveShare": task.share_context.is_some(),
    });
    if let Some(progress) = verification {
        value["verifyTotal"] = json!(progress.total);
        value["verifyDone"] = json!(progress.done);
        value["verifyBps"] = json!(progress.speed);
        value["verifyEta"] = json!(progress.eta);
    }
    for (key, text) in [
        ("localPath", &task.local_path),
        ("localDir", &task.local_dir),
        ("fid", &task.fid),
        ("pdirFid", &task.pdir_fid),
        ("error", &task.error),
        ("errorCode", &task.error_code),
        ("channel", &task.channel),
        ("fallbackReason", &task.fallback_reason),
        ("phase", &task.phase),
    ] {
        if let Some(text) = text {
            value[key] = json!(text);
        }
    }
    if task.kind == "download" {
        if let Some(resume_from) = task
            .checkpoint
            .get("nativeDownload")
            .and_then(|state| state.get("resumeFrom"))
            .and_then(Value::as_u64)
            .filter(|bytes| *bytes > 0)
        {
            value["resumedFrom"] = json!(resume_from);
        }
    }
    if task.persistence_warning {
        value["persistenceWarning"] = json!(true);
    }
    value
}

pub(super) fn param_id(params: &Value) -> Result<String> {
    params
        .as_str()
        .or_else(|| params["id"].as_str())
        .map(str::to_owned)
        .ok_or_else(|| err("INVALID_ARG", "缺少任务 id"))
}

impl TransferManager {
    pub(super) fn next_revision(&self) -> u64 {
        self.inner.revision.fetch_add(1, Ordering::AcqRel) + 1
    }
    pub(super) fn reset_view(&self) {
        self.inner
            .reset_revision
            .store(self.next_revision(), Ordering::Release);
    }
    pub fn revision(&self) -> u64 {
        self.inner.revision.load(Ordering::Acquire)
    }
    pub async fn wait_change(&self, seen: u64) -> u64 {
        loop {
            let notified = self.inner.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let current = self.revision();
            if current != seen {
                return current;
            }
            notified.await;
        }
    }
    pub(crate) fn bound_generation(&self) -> Result<u64> {
        let generation = self
            .expected_generation
            .unwrap_or_else(|| self.inner.core.session_generation());
        self.inner.core.ensure_session(generation)?;
        Ok(generation)
    }
    pub(crate) fn check_session(&self) -> Result<()> {
        self.bound_generation().map(|_| ())
    }
    pub fn snapshot(&self) -> Value {
        let key = self.inner.core.account_key();
        let uid = self.inner.core.account_user_id();
        let tasks = self.inner.tasks.lock().unwrap();
        let verification = self.inner.verification.lock().unwrap();
        Value::Array(
            tasks
                .iter()
                .map(|t| {
                    public_task(
                        t,
                        task_matches_account(t, key.as_deref(), uid.as_deref()),
                        verification.get(&t.id),
                    )
                })
                .collect(),
        )
    }

    pub fn snapshot_since(&self, after: Option<u64>) -> Value {
        let key = self.inner.core.account_key();
        let uid = self.inner.core.account_user_id();
        let tasks = self.inner.tasks.lock().unwrap();
        let revision = self.revision();
        if after == Some(revision) {
            return json!({ "revision": revision });
        }
        let summary = compute_transfer_summary(&tasks);
        let reset = self.inner.reset_revision.load(Ordering::Acquire);
        let full = after.is_none_or(|after| after < reset || after > revision);
        let verification = self.inner.verification.lock().unwrap();
        let tasks: Vec<_> = tasks
            .iter()
            .filter(|task| full || task.view_revision > after.unwrap_or_default())
            .map(|t| {
                public_task(
                    t,
                    task_matches_account(t, key.as_deref(), uid.as_deref()),
                    verification.get(&t.id),
                )
            })
            .collect();
        json!({ "revision": revision, "full": full, "summary": summary, "tasks": tasks })
    }

    pub fn activity(&self) -> Value {
        let tasks = self.inner.tasks.lock().unwrap();
        let (mut running, mut pending, mut done) = (0_u64, 0_u64, 0_u64);
        let (mut total, mut transferred, mut down, mut up) = (0_u64, 0_u64, 0_u64, 0_u64);
        for task in tasks.iter() {
            match task.status.as_str() {
                "running" => {
                    running += 1;
                    if task.kind == "upload" {
                        up = up.saturating_add(task.speed);
                    } else {
                        down = down.saturating_add(task.speed);
                    }
                }
                "pending" => pending += 1,
                "done" => {
                    done += 1;
                    continue;
                }
                _ => continue,
            }
            total = total.saturating_add(task.size);
            transferred = transferred.saturating_add(task.transferred);
        }
        drop(tasks);
        let prep = self
            .inner
            .upload_prep
            .lock()
            .map(|p| p.clone())
            .unwrap_or_default();
        json!({
            "running": running,
            "pending": pending,
            "done": done,
            "total": total,
            "transferred": transferred,
            "downloadSpeed": down,
            "uploadSpeed": up,
            "uploadPrep": {
                "active": prep.active,
                "phase": prep.phase,
                "doneDirs": prep.done_dirs,
                "totalDirs": prep.total_dirs,
                "totalFiles": prep.total_files,
            }
        })
    }

    /// Single-task snapshots avoid serializing the entire GUI queue for every backup poll.
    pub fn task_status(&self, id: &str) -> Result<Value> {
        let t = self.task(id)?;
        let account_match = self.task_belongs_to_current_account(&t);
        let verification = self.inner.verification.lock().unwrap();
        Ok(public_task(&t, account_match, verification.get(id)))
    }
    pub fn completed_download_path(&self, id: &str) -> Result<PathBuf> {
        let task = self.task(id)?;
        if !self.task_belongs_to_current_account(&task)
            || task.kind != "download"
            || task.status != "done"
        {
            return Err(err("NOT_FOUND", "下载文件不可用"));
        }
        task.local_path
            .map(PathBuf::from)
            .ok_or_else(|| err("NOT_FOUND", "下载文件不可用"))
    }
    /// All local upload source paths still referenced by tasks in the queue (W02 GC guard).
    pub fn referenced_upload_paths(&self) -> HashSet<PathBuf> {
        let tasks = self.inner.tasks.lock().unwrap();
        // Until the current in-memory state is durably installed, a visible
        // `done` record must not retire its retry source: a crash could restore
        // the previous resumable record. Retaining every upload path while any
        // task update is dirty is a deliberately conservative GC barrier.
        let state_is_durable = self.inner.persisted_seq.load(Ordering::Acquire)
            >= self.inner.persist_seq.load(Ordering::Acquire);
        tasks
            .iter()
            // Completed Web uploads no longer need the staged source. Retain
            // paused, failed and canceled tasks because they support retry.
            .filter(|t| t.kind == "upload" && (t.status != "done" || !state_is_durable))
            .filter_map(|t| t.local_path.as_deref())
            .map(PathBuf::from)
            .collect()
    }
    /// Run an orphan-staging cleanup against a fixed, durably confirmed
    /// reference snapshot. Holding the control lock prevents a task from being
    /// enqueued or requeued after the snapshot but before deletion, while a
    /// worker completing during cleanup was already represented by its source
    /// path in the snapshot.
    pub async fn with_confirmed_upload_references<T, F>(&self, cleanup: F) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(&HashSet<PathBuf>) -> T + Send + 'static,
    {
        let _control = self.inner.controls.lock().await;
        self.flush_pending().await?;
        let referenced = self.referenced_upload_paths();
        tokio::task::spawn_blocking(move || cleanup(&referenced))
            .await
            .map_err(|_| err("LOCAL_IO", "清理 Web 上传暂存目录失败"))
    }
    pub fn resumable_upload(&self, path: &str, parent: &str) -> Option<String> {
        let account = self.inner.core.account_key();
        let account_uid = self.inner.core.account_user_id();
        let current = current_file_stamp(path);
        let (found, stale_ids) = {
            let _disk = self.inner.disk.lock().unwrap();
            let active = self.inner.active.lock().unwrap();
            let mut tasks = self.inner.tasks.lock().unwrap();
            let mut found = None;
            let mut stale_ids = Vec::new();
            for t in tasks.iter() {
                if !(t.kind == "upload"
                    && t.local_path.as_deref() == Some(path)
                    && t.pdir_fid.as_deref() == Some(parent)
                    && task_matches_account(t, account.as_deref(), account_uid.as_deref())
                    && matches!(t.status.as_str(), "paused" | "error"))
                {
                    continue;
                }
                if is_upload_checkpoint_fresh(t, current.as_ref()) {
                    if found.is_none() {
                        found = Some(t.id.clone());
                    }
                } else if !active.contains_key(&t.id) {
                    stale_ids.push(t.id.clone());
                }
            }
            if !stale_ids.is_empty() {
                let candidate: Vec<Task> = tasks
                    .iter()
                    .filter(|t| !stale_ids.contains(&t.id))
                    .cloned()
                    .collect();
                let seq = self.mark_dirty();
                if atomic_json(&self.inner.path, &candidate).is_ok() {
                    *tasks = candidate;
                    self.mark_persisted(seq);
                    self.reset_view();
                } else {
                    stale_ids.clear();
                }
            }
            (found, stale_ids)
        };
        if !stale_ids.is_empty() {
            for id in &stale_ids {
                self.remove_checkpoint_sidecar(id);
            }
            self.inner.changed.notify_waiters();
        }
        found
    }
    pub fn attributable_upload(&self, path: &str, parent: &str, fid: &str) -> Option<String> {
        let (size, modified, identity) = current_file_stamp(path)?;
        let account = self.inner.core.account_key();
        let account_uid = self.inner.core.account_user_id();
        self.inner
            .tasks
            .lock()
            .unwrap()
            .iter()
            .find(|t| {
                t.kind == "upload"
                    && t.local_path.as_deref() == Some(path)
                    && t.pdir_fid.as_deref() == Some(parent)
                    && t.fid.as_deref() == Some(fid)
                    && task_matches_account(t, account.as_deref(), account_uid.as_deref())
                    && t.checkpoint["size"].as_u64() == Some(size)
                    && checkpoint_u128(&t.checkpoint["modified"]) == Some(modified)
                    && t.checkpoint
                        .get("identity")
                        .and_then(Value::as_str)
                        .is_none_or(|saved| identity.as_deref() == Some(saved))
                    && matches!(t.status.as_str(), "done" | "paused" | "error")
            })
            .map(|t| t.id.clone())
    }
    pub fn active_uploads(&self, paths: &[String]) -> Vec<Value> {
        self.inner.tasks.lock().unwrap().iter().filter(|t|t.kind=="upload" && matches!(t.status.as_str(),"pending"|"running") && t.local_path.as_ref().is_some_and(|p|paths.contains(p))).map(|t|serde_json::json!({"name":t.name,"size":t.size,"transferred":t.transferred,"speed":t.speed})).collect()
    }
    pub(crate) fn task(&self, id: &str) -> Result<Task> {
        self.inner
            .tasks
            .lock()
            .unwrap()
            .iter()
            .find(|t| t.id == id)
            .cloned()
            .ok_or_else(|| err("NOT_FOUND", "任务不存在"))
    }
    pub(super) fn update_returning_seq(&self, id: &str, f: impl FnOnce(&mut Task)) -> Result<u64> {
        // Publish the dirty sequence while the task record is still exclusively
        // owned by this update. A concurrent flush must never be able to
        // snapshot the new status while observing the old persistence epoch.
        let seq = {
            let mut tasks = self.inner.tasks.lock().unwrap();
            let t = tasks
                .iter_mut()
                .find(|t| t.id == id)
                .ok_or_else(|| err("NOT_FOUND", "任务不存在"))?;
            f(t);
            t.updated_at = now();
            t.view_revision = self.next_revision();
            self.mark_dirty()
        };
        self.inner.changed.notify_waiters();
        Ok(seq)
    }
    pub(crate) fn update(&self, id: &str, f: impl FnOnce(&mut Task), persist: bool) -> Result<()> {
        let seq = self.update_returning_seq(id, f)?;
        if persist {
            self.persist_group_at(seq)
        } else {
            Ok(())
        }
    }
    pub(super) fn append_and_persist_tasks_inner(
        &self,
        additions: &mut Vec<Task>,
        notify: bool,
    ) -> Result<()> {
        if additions.is_empty() {
            return Ok(());
        }
        let _disk = self.inner.disk.lock().unwrap();
        let mut tasks = self.inner.tasks.lock().unwrap();
        let previous_len = tasks.len();
        tasks.append(additions);
        let seq = self.mark_dirty();
        if let Err(error) = atomic_json(&self.inner.path, &*tasks) {
            tasks.truncate(previous_len);
            return Err(error);
        }
        self.mark_persisted(seq);
        let revision = self.next_revision();
        for task in &mut tasks[previous_len..] {
            task.view_revision = revision;
        }
        self.inner.changed.notify_waiters();
        if notify {
            self.notify_scheduler();
        }
        Ok(())
    }
    /// Publish a new ownership checkpoint only after it is durable.
    pub(crate) fn update_durable(&self, id: &str, update: impl FnOnce(&mut Task)) -> Result<()> {
        let _disk = self.inner.disk.lock().unwrap();
        let mut tasks = self.inner.tasks.lock().unwrap();
        let index = tasks
            .iter()
            .position(|task| task.id == id)
            .ok_or_else(|| err("NOT_FOUND", "任务不存在"))?;
        let mut changed = tasks[index].clone();
        update(&mut changed);
        changed.updated_at = now();
        let original = std::mem::replace(&mut tasks[index], changed);
        let seq = self.mark_dirty();
        if let Err(error) = atomic_json(&self.inner.path, &*tasks) {
            if error.code == "PERSIST_REPLACED_UNCERTAIN" {
                // The rename already replaced the durable queue file. Keep the
                // in-memory replacement and retry directory durability later
                // instead of rolling memory back to stale contents.
                tasks[index].persistence_warning = true;
                tasks[index].view_revision = self.next_revision();
                self.inner.changed.notify_waiters();
                self.mark_dispatch_pending_confirmation(id, seq);
                self.inner.flush_notify.notify_one();
                return Err(error);
            }
            tasks[index] = original;
            return Err(error);
        }
        self.mark_persisted(seq);
        tasks[index].view_revision = self.next_revision();
        self.inner.changed.notify_waiters();
        Ok(())
    }

    // A cloud quota failure must not burn through a whole queue of uploads.
    // Keep other accounts, the opposite direction and running tasks untouched.
    pub(super) fn pause_pending_for_capacity(&self, kind: &str, account: Option<&str>) -> usize {
        let mut paused = 0usize;
        {
            let mut tasks = self
                .inner
                .tasks
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let ts = now();
            let rev = self.next_revision();
            for t in tasks.iter_mut() {
                if t.kind == kind && t.status == "pending" && t.account_key.as_deref() == account {
                    t.status = "paused".into();
                    t.error = Some(
                        if kind == "upload" {
                            "网盘空间不足，已暂停等待上传的任务"
                        } else {
                            "本地磁盘空间不足，已暂停等待下载的任务"
                        }
                        .into(),
                    );
                    t.updated_at = ts;
                    t.view_revision = rev;
                    paused += 1;
                }
            }
        }
        if paused > 0 {
            let seq = self.mark_dirty();
            self.inner.changed.notify_waiters();
            let _ = self.persist_group_at(seq);
        }
        paused
    }
}
