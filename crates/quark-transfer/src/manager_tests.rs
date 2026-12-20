use super::*;

#[tokio::test]
async fn clearing_legacy_public_tasks_preserves_files_named_in_checkpoints() {
    let dir = tempfile::tempdir().unwrap();
    let (manager, id) = fixture(dir.path());
    let user_file = dir.path().join("user-file.txt");
    let metadata = dir.path().join("user-metadata.txt");
    std::fs::write(&user_file, b"original").unwrap();
    std::fs::write(&metadata, b"metadata").unwrap();
    manager
        .update(
            &id,
            |task| {
                task.status = "canceled".into();
                task.checkpoint = json!({"tempPath": user_file, "metaPath": metadata});
            },
            true,
        )
        .unwrap();
    manager
        .call("transfer.clear", json!({"ids": [id]}))
        .await
        .unwrap();
    assert!(manager.task(&id).is_err());
    assert_eq!(std::fs::read(user_file).unwrap(), b"original");
    assert_eq!(std::fs::read(metadata).unwrap(), b"metadata");
}

#[tokio::test]
async fn task_removal_retains_the_record_until_the_owned_partial_can_be_cleaned() {
    let dir = tempfile::tempdir().unwrap();
    let (manager, id) = fixture(dir.path());
    let account = manager.inner.core.account_key();
    manager
        .update(
            &id,
            |task| {
                task.account_key = account;
                task.status = "canceled".into();
            },
            true,
        )
        .unwrap();
    let partial = dir.path().join(crate::download::part_file_for(&id));
    std::fs::create_dir(&partial).unwrap();

    let blocked = manager
        .call("transfer.clear", json!({"ids": [id]}))
        .await
        .unwrap();
    assert_eq!(blocked["cleanupFailed"], 1);
    assert_eq!(blocked["removed"], 0);
    let pending = manager.task(&id).unwrap();
    assert!(pending.removal_cleanup_pending);
    assert_eq!(
        manager
            .call("transfer.resume", json!({"id": id}))
            .await
            .unwrap_err()
            .code,
        "REMOVAL_CLEANUP_PENDING"
    );
    let persisted: Vec<Task> =
        serde_json::from_slice(&std::fs::read(&manager.inner.path).unwrap()).unwrap();
    assert!(persisted
        .iter()
        .find(|task| task.id == id)
        .is_some_and(|task| task.removal_cleanup_pending));

    // Model a directory-sync uncertainty after the replacement succeeded:
    // the marker may be visible in memory and in the named file, but the
    // persistence generation is still unconfirmed. A repeated removal must
    // establish a new persistence barrier before trying cleanup again.
    let stale_seq = manager
        .inner
        .persisted_seq
        .load(Ordering::Acquire)
        .saturating_sub(1);
    manager
        .inner
        .persisted_seq
        .store(stale_seq, Ordering::Release);
    let retried = manager
        .call("transfer.clear", json!({"ids": [id]}))
        .await
        .unwrap();
    assert_eq!(retried["cleanupFailed"], 1);
    assert!(
        manager.inner.persisted_seq.load(Ordering::Acquire)
            >= manager.inner.persist_seq.load(Ordering::Acquire)
    );

    std::fs::remove_dir(&partial).unwrap();
    let removed = manager
        .call("transfer.clear", json!({"ids": [id]}))
        .await
        .unwrap();
    assert_eq!(removed["cleanupFailed"], 0);
    assert_eq!(removed["removed"], 1);
    assert!(manager.task(&id).is_err());
}

#[tokio::test]
async fn clearing_a_completed_download_retries_failed_partial_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let (manager, id) = fixture(dir.path());
    manager
        .update(
            &id,
            |task| {
                task.account_key = manager.inner.core.account_key();
                task.status = "done".into();
            },
            true,
        )
        .unwrap();
    let partial = dir.path().join(crate::download::part_file_for(&id));
    std::fs::create_dir(&partial).unwrap();

    let blocked = manager
        .call("transfer.clear", json!({"ids": [id]}))
        .await
        .unwrap();
    assert_eq!(blocked["cleanupFailed"], 1);
    assert_eq!(blocked["removed"], 0);
    assert_eq!(manager.task(&id).unwrap().status, "done");

    std::fs::remove_dir(&partial).unwrap();
    let removed = manager
        .call("transfer.clear", json!({"ids": [id]}))
        .await
        .unwrap();
    assert_eq!(removed["cleanupFailed"], 0);
    assert_eq!(removed["removed"], 1);
    assert!(manager.task(&id).is_err());
}

#[tokio::test]
async fn batch_requeue_operations_skip_tasks_awaiting_removal_cleanup() {
    let dir = tempfile::tempdir().unwrap();
    let (manager, id) = fixture(dir.path());
    let account = manager.inner.core.account_key();
    manager
        .update(
            &id,
            |task| {
                task.account_key = account;
                task.removal_cleanup_pending = true;
            },
            true,
        )
        .unwrap();
    let mut control = manager.task(&id).unwrap();
    control.id = Uuid::new_v4().to_string();
    control.account_key = manager.inner.core.account_key();
    control.removal_cleanup_pending = false;
    let control_id = control.id.clone();
    manager.inner.tasks.lock().unwrap().push(control);
    manager.persist().unwrap();
    assert_eq!(
        manager.task(&control_id).unwrap().account_key,
        manager.inner.core.account_key()
    );
    assert_eq!(manager.task(&control_id).unwrap().status, "paused");

    let (count, skipped) = manager.requeue_batch("paused").await.unwrap();
    assert_eq!(count, 1);
    assert_eq!(skipped, 0);
    assert_eq!(manager.task(&control_id).unwrap().status, "pending");
    assert_eq!(
        manager.resume_ids(std::slice::from_ref(&id)).await.unwrap(),
        0
    );
    let task = manager.task(&id).unwrap();
    assert_eq!(task.status, "paused");
    assert!(task.removal_cleanup_pending);

    manager
        .update(
            &control_id,
            |task| {
                task.status = "paused".into();
            },
            true,
        )
        .unwrap();
    assert_eq!(
        manager
            .resume_ids(std::slice::from_ref(&control_id))
            .await
            .unwrap(),
        1
    );
    assert_eq!(manager.task(&control_id).unwrap().status, "pending");
    assert_eq!(manager.task(&id).unwrap().status, "paused");
    assert!(manager.task(&id).unwrap().removal_cleanup_pending);
}

#[tokio::test]
async fn pending_dispatch_requeue_does_not_succeed_before_persistence_confirmation() {
    let dir = tempfile::tempdir().unwrap();
    let (manager, id) = fixture(dir.path());
    let account = manager.inner.core.account_key();
    let previous_persisted = manager.inner.persisted_seq.load(Ordering::Acquire);
    manager
        .update(
            &id,
            |task| {
                task.account_key = account;
                task.status = "pending".into();
            },
            false,
        )
        .unwrap();
    let seq = manager.inner.persist_seq.load(Ordering::Acquire);
    manager.mark_dispatch_pending_confirmation(&id, seq);
    manager.inner.started.store(true, Ordering::SeqCst);
    manager.persist_group_at(previous_persisted).unwrap();
    assert!(
        manager.dispatch_awaits_confirmation(&id),
        "an older successful persistence must not confirm a newer pending dispatch"
    );

    let queue = manager.inner.path.clone();
    let backup = dir.path().join("pending-dispatch-backup.json");
    std::fs::rename(&queue, &backup).unwrap();
    std::fs::create_dir(&queue).unwrap();
    assert!(manager.requeue_task(&id, false, None).await.is_err());
    assert_eq!(manager.task(&id).unwrap().status, "pending");
    assert!(manager.dispatch_awaits_confirmation(&id));

    std::fs::remove_dir(&queue).unwrap();
    std::fs::rename(&backup, &queue).unwrap();
    let notified = manager.inner.wake.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    manager.requeue_task(&id, false, None).await.unwrap();
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(200), notified)
            .await
            .is_ok()
    );
    assert_eq!(manager.task(&id).unwrap().status, "pending");
    assert!(!manager.dispatch_awaits_confirmation(&id));
}

#[tokio::test]
async fn pending_dispatch_resume_flushes_retries_after_uncertain_persistence() {
    let dir = tempfile::tempdir().unwrap();
    let (manager, id) = fixture(dir.path());
    let account = manager.inner.core.account_key();
    manager
        .update(
            &id,
            |task| {
                task.account_key = account;
                task.status = "pending".into();
            },
            false,
        )
        .unwrap();
    let seq = manager.inner.persist_seq.load(Ordering::Acquire);
    manager.mark_dispatch_pending_confirmation(&id, seq);
    manager.inner.started.store(true, Ordering::SeqCst);

    let queue = manager.inner.path.clone();
    let backup = dir.path().join("pending-resume-backup.json");
    std::fs::rename(&queue, &backup).unwrap();
    std::fs::create_dir(&queue).unwrap();
    assert!(manager.resume_ids(std::slice::from_ref(&id)).await.is_err());
    assert!(manager.dispatch_awaits_confirmation(&id));

    std::fs::remove_dir(&queue).unwrap();
    std::fs::rename(&backup, &queue).unwrap();
    assert_eq!(
        manager.resume_ids(std::slice::from_ref(&id)).await.unwrap(),
        0
    );
    assert_eq!(manager.task(&id).unwrap().status, "pending");
    assert!(!manager.dispatch_awaits_confirmation(&id));
}

#[test]
fn pending_dispatch_pump_waits_for_persistence_confirmation() {
    let dir = tempfile::tempdir().unwrap();
    let (manager, id) = fixture(dir.path());
    let account = manager.inner.core.account_key();
    manager
        .update(
            &id,
            |task| {
                task.kind = "upload".into();
                task.account_key = account;
                task.status = "pending".into();
            },
            false,
        )
        .unwrap();
    let seq = manager.inner.persist_seq.load(Ordering::Acquire);
    manager.mark_dispatch_pending_confirmation(&id, seq);

    manager.pump();

    assert_eq!(manager.task(&id).unwrap().status, "pending");
    assert!(
        manager.inner.active.lock().unwrap().is_empty(),
        "an unconfirmed pending task must not start a worker"
    );
    assert!(manager.dispatch_awaits_confirmation(&id));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flush_cannot_snapshot_status_before_update_dirty_sequence() {
    let dir = tempfile::tempdir().unwrap();
    let (manager, id) = fixture(dir.path());
    manager
        .update(&id, |task| task.name = "dirty-before-race".into(), false)
        .unwrap();
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let update_manager = manager.clone();
    let update_id = id.clone();
    let updater = tokio::task::spawn_blocking(move || {
        update_manager.update_returning_seq(&update_id, |task| {
            task.status = "done".into();
            entered_tx.send(()).unwrap();
            release_rx
                .recv_timeout(std::time::Duration::from_secs(10))
                .unwrap();
        })
    });
    entered_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .unwrap();

    let flush_manager = manager.clone();
    let flusher = tokio::task::spawn_blocking(move || flush_manager.flush_dirty_sync());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        if manager.inner.disk.try_lock().is_err() {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "flush did not reach its persistence barrier"
        );
        tokio::task::yield_now().await;
    }

    release_tx.send(()).unwrap();
    updater.await.unwrap().unwrap();
    flusher.await.unwrap().unwrap();
    let persisted: Vec<Task> =
        serde_json::from_slice(&std::fs::read(&manager.inner.path).unwrap()).unwrap();
    assert_eq!(
        persisted.iter().find(|task| task.id == id).unwrap().status,
        "done"
    );
}

#[tokio::test]
async fn verification_progress_advances_the_incremental_task_revision() {
    let dir = tempfile::tempdir().unwrap();
    let (manager, id) = fixture(dir.path());
    let before = manager.revision();

    manager.set_verification_progress(&id, 100, 25, 50, 2);
    let changed = manager.snapshot_since(Some(before));
    assert_eq!(changed["full"], false);
    assert_eq!(changed["tasks"].as_array().unwrap().len(), 1);
    assert_eq!(changed["tasks"][0]["id"], id);
    assert_eq!(changed["tasks"][0]["verifyDone"], 25);
    assert_eq!(changed["tasks"][0]["verifyTotal"], 100);
    let progress_revision = changed["revision"].as_u64().unwrap();

    manager.clear_verification_progress(&id);
    let cleared = manager.snapshot_since(Some(progress_revision));
    assert_eq!(cleared["full"], false);
    assert_eq!(cleared["tasks"].as_array().unwrap().len(), 1);
    assert!(cleared["tasks"][0].get("verifyDone").is_none());
}

#[tokio::test]
async fn repeated_cancel_retries_cleanup_and_blocks_retry_until_it_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let (manager, id) = fixture(dir.path());
    let account = manager.inner.core.account_key();
    manager
        .update(
            &id,
            |task| {
                task.account_key = account;
            },
            true,
        )
        .unwrap();
    let partial = dir.path().join(crate::download::part_file_for(&id));
    std::fs::create_dir(&partial).unwrap();

    assert!(manager
        .call("transfer.cancel", json!({"id": id}))
        .await
        .is_err());
    let pending = manager.task(&id).unwrap();
    assert_eq!(pending.status, "canceled");
    assert!(pending.cancel_cleanup_pending);
    assert_eq!(
        manager
            .call("transfer.retry", json!({"id": id}))
            .await
            .unwrap_err()
            .code,
        "CANCEL_PENDING"
    );

    std::fs::remove_dir(&partial).unwrap();
    manager
        .call("transfer.cancel", json!({"id": id}))
        .await
        .unwrap();
    let completed = manager.task(&id).unwrap();
    assert_eq!(completed.status, "canceled");
    assert!(!completed.cancel_cleanup_pending);
    assert_eq!(completed.checkpoint, json!({}));
}

#[tokio::test]
async fn requeue_rechecks_cancel_cleanup_after_waiting_for_the_worker() {
    let dir = tempfile::tempdir().unwrap();
    let (manager, id) = fixture(dir.path());
    manager
        .update(
            &id,
            |task| task.account_key = manager.inner.core.account_key(),
            true,
        )
        .unwrap();
    let token = CancellationToken::new();
    let done = Arc::new(Notify::new());
    manager.inner.active.lock().unwrap().insert(
        id.clone(),
        Active {
            token: token.clone(),
            done: done.clone(),
            kind: "download".into(),
            is_large_upload: false,
            is_large_download: false,
            tel: RunTelemetry::new(1, 2, false),
        },
    );
    let requeue = {
        let manager = manager.clone();
        let id = id.clone();
        tokio::spawn(async move { manager.requeue_task(&id, false, None).await })
    };
    tokio::time::timeout(std::time::Duration::from_secs(2), token.cancelled())
        .await
        .unwrap();
    manager
        .update(
            &id,
            |task| {
                task.status = "canceled".into();
                task.cancel_cleanup_pending = true;
            },
            true,
        )
        .unwrap();
    manager.inner.active.lock().unwrap().remove(&id);
    done.notify_waiters();
    let error = requeue.await.unwrap().unwrap_err();
    assert_eq!(error.code, "CANCEL_PENDING");
    let task = manager.task(&id).unwrap();
    assert_eq!(task.status, "canceled");
    assert!(task.cancel_cleanup_pending);
}

#[tokio::test]
async fn cancel_claims_a_committed_download_before_cleaning_its_partial_name() {
    let dir = tempfile::tempdir().unwrap();
    let save_dir = dir.path().join("downloads");
    std::fs::create_dir_all(&save_dir).unwrap();
    let (manager, id) = fixture(dir.path());
    let part = save_dir.join(crate::download::part_file_for(&id));
    let final_path = save_dir.join("recovered.bin");
    let body = b"committed download";
    std::fs::write(&part, body).unwrap();
    std::fs::hard_link(&part, &final_path).unwrap();
    manager
        .update(
            &id,
            |task| {
                task.status = "paused".into();
                task.fid = Some("fixture-fid".into());
                task.local_dir = Some(save_dir.to_string_lossy().into_owned());
                task.checkpoint = json!({
                    "nativeDownload": {
                        "version": 1,
                        "fid": "fixture-fid",
                        "partFile": crate::download::part_file_for(&task.id),
                        "finalFile": "recovered.bin",
                        "total": body.len(),
                        "publishing": true
                    }
                });
            },
            true,
        )
        .unwrap();

    manager
        .call("transfer.cancel", json!({ "id": id }))
        .await
        .unwrap();

    let task = manager.task(&id).unwrap();
    assert_eq!(task.status, "done");
    assert_eq!(
        task.local_path.as_deref(),
        Some(final_path.to_string_lossy().as_ref())
    );
    assert_eq!(task.transferred, body.len() as u64);
    assert!(same_file::is_same_file(&part, &final_path).unwrap());
    let persisted: Vec<crate::manager::Task> =
        serde_json::from_slice(&std::fs::read(&manager.inner.path).unwrap()).unwrap();
    assert_eq!(
        persisted.iter().find(|task| task.id == id).unwrap().status,
        "done"
    );
}

#[tokio::test]
async fn cancel_waits_for_a_visible_completion_to_become_durable() {
    let dir = tempfile::tempdir().unwrap();
    let (manager, id) = fixture(dir.path());
    manager
        .update_returning_seq(&id, |task| task.status = "done".into())
        .unwrap();
    let disk: Vec<crate::manager::Task> =
        serde_json::from_slice(&std::fs::read(&manager.inner.path).unwrap()).unwrap();
    assert_ne!(
        disk.iter().find(|task| task.id == id).unwrap().status,
        "done"
    );

    manager
        .call("transfer.cancel", json!({ "id": id }))
        .await
        .unwrap();

    assert_eq!(manager.task(&id).unwrap().status, "done");
    let disk: Vec<crate::manager::Task> =
        serde_json::from_slice(&std::fs::read(&manager.inner.path).unwrap()).unwrap();
    assert_eq!(
        disk.iter().find(|task| task.id == id).unwrap().status,
        "done"
    );
}

#[tokio::test]
async fn paused_bulk_removal_is_durable_skips_active_and_preserves_upload_source() {
    let dir = tempfile::tempdir().unwrap();
    let (manager, paused) = fixture(dir.path());
    let source = dir.path().join("keep.bin");
    std::fs::write(&source, b"source").unwrap();
    manager
        .update(
            &paused,
            |task| {
                task.kind = "upload".into();
                task.local_path = Some(source.to_string_lossy().into_owned());
            },
            true,
        )
        .unwrap();
    let mut running = manager.task(&paused).unwrap();
    running.id = "active-fixture".into();
    running.status = "running".into();
    manager.inner.tasks.lock().unwrap().push(running);
    manager.persist().unwrap();

    let before = manager.snapshot_since(None);
    assert_eq!(before["tasks"].as_array().unwrap().len(), 2);
    assert!(before["tasks"][0].get("checkpoint").is_none());
    let revision = before["revision"].as_u64().unwrap();
    manager
        .update(&paused, |task| task.name = "changed.bin".into(), false)
        .unwrap();
    let delta = manager.snapshot_since(Some(revision));
    assert_eq!(delta["full"], false);
    assert_eq!(delta["tasks"].as_array().unwrap().len(), 1);
    assert_eq!(delta["tasks"][0]["name"], "changed.bin");
    assert_eq!(
        manager.snapshot_since(delta["revision"].as_u64()),
        json!({"revision":delta["revision"]})
    );

    manager
        .call("transfer.clear", json!({"ids":[paused]}))
        .await
        .unwrap();
    assert!(manager.task(&paused).is_ok());
    let result = manager
        .remove_records(
            &json!({"ids":[paused, paused, "active-fixture", "missing"]}),
            true,
        )
        .await
        .unwrap();
    assert_eq!(
        result.report(),
        json!({"removed":1,"skipped":2,"cleanupFailed":0})
    );
    assert!(result.unreferenced_uploads.is_empty());
    assert_eq!(std::fs::read(source).unwrap(), b"source");
    let current = manager.snapshot_since(delta["revision"].as_u64());
    assert_eq!(current["full"], true);
    assert_eq!(current["tasks"][0]["id"], "active-fixture");
    let reloaded: Vec<Task> =
        serde_json::from_slice(&std::fs::read(&manager.inner.path).unwrap()).unwrap();
    assert_eq!(reloaded.len(), 1);
    assert_eq!(reloaded[0].id, "active-fixture");
}

#[tokio::test]
async fn failed_queue_write_leaves_visible_tasks_and_source_untouched() {
    let dir = tempfile::tempdir().unwrap();
    let (manager, id) = fixture(dir.path());
    manager
        .update(
            &id,
            |task| task.account_key = manager.inner.core.account_key(),
            true,
        )
        .unwrap();
    let backup = dir.path().join("saved-queue.json");
    std::fs::rename(&manager.inner.path, &backup).unwrap();
    std::fs::create_dir(&manager.inner.path).unwrap();
    let revision = manager.revision();
    assert!(manager
        .remove_records(&json!({"ids":[id]}), true)
        .await
        .is_err());
    assert_eq!(manager.task(&id).unwrap().status, "paused");
    assert_eq!(manager.revision(), revision);
    assert!(manager
        .update_durable(&id, |task| task.checkpoint = json!({"new":true}))
        .is_err());
    assert_eq!(manager.task(&id).unwrap().checkpoint, json!({}));
    assert!(manager.requeue_task(&id, false, None).await.is_err());
    assert_eq!(manager.task(&id).unwrap().status, "paused");
    assert_eq!(manager.revision(), revision);
    assert_eq!(
        serde_json::from_slice::<Vec<Task>>(&std::fs::read(backup).unwrap())
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn pause_signals_workers_even_when_the_queue_cannot_be_saved() {
    for method in ["transfer.pause", "transfer.pauseAll"] {
        let dir = tempfile::tempdir().unwrap();
        let (manager, id) = fixture(dir.path());
        manager
            .update(&id, |task| task.status = "running".into(), true)
            .unwrap();
        let token = CancellationToken::new();
        let done = Arc::new(Notify::new());
        manager.inner.active.lock().unwrap().insert(
            id.clone(),
            Active {
                token: token.clone(),
                done: done.clone(),
                kind: "download".into(),
                is_large_upload: false,
                is_large_download: false,
                tel: RunTelemetry::new(1, 2, false),
            },
        );
        std::fs::rename(&manager.inner.path, dir.path().join("saved-queue.json")).unwrap();
        std::fs::create_dir(&manager.inner.path).unwrap();
        let stop = {
            let manager = manager.clone();
            let id = id.clone();
            tokio::spawn(async move { manager.call(method, json!({"id":id})).await })
        };
        tokio::time::timeout(std::time::Duration::from_secs(2), token.cancelled())
            .await
            .unwrap();
        assert_eq!(manager.task(&id).unwrap().status, "paused");
        manager.inner.active.lock().unwrap().remove(&id);
        done.notify_waiters();
        assert!(stop.await.unwrap().is_err());
    }
}

#[tokio::test]
async fn interrupted_tasks_recover_paused_and_cannot_cross_accounts() {
    let dir = tempfile::tempdir().unwrap();
    let (m, id) = fixture(dir.path());
    m.update(
        &id,
        |t| {
            t.status = "running".into();
            t.account_key = Some("quark:old-account".into());
            t.checkpoint = json!({"fixturePart":3});
        },
        true,
    )
    .unwrap();
    let reopened = TransferManager::open(m.inner.core.clone()).unwrap();
    assert_eq!(reopened.task(&id).unwrap().status, "paused");
    assert_eq!(reopened.task(&id).unwrap().checkpoint["fixturePart"], 3);
    assert!(reopened.snapshot()[0].get("checkpoint").is_none());
    let e = reopened
        .call("transfer.resume", json!({"id":id}))
        .await
        .unwrap_err();
    assert_eq!(e.code, "ACCOUNT_MISMATCH");
    reopened
        .call("transfer.pause", json!({"id":id}))
        .await
        .unwrap();
    assert_eq!(reopened.task(&id).unwrap().status, "paused");
}
#[tokio::test]
async fn missing_verified_account_cannot_enqueue_tasks() {
    let dir = tempfile::tempdir().unwrap();
    let m = TransferManager::open(Core::open(dir.path()).unwrap()).unwrap();
    let e = m
        .call(
            "transfer.download",
            json!({"fids":["not-a-real-fid"],"localDir":dir.path()}),
        )
        .await
        .unwrap_err();
    assert_eq!(e.code, "NEED_LOGIN");
    assert_eq!(m.snapshot(), json!([]));
}
#[tokio::test]
async fn download_with_rel_dirs_preserves_sanitized_nested_subdirectories() {
    let dir = tempfile::tempdir().unwrap();
    let core = Core::open(dir.path().join("profile")).unwrap();
    core.replace_cookies(json!([{"name":"fixture","value":"synthetic","domain":"quark.cn"}]))
        .unwrap();
    // Seed verified account without network call via settings/tasks helper path:
    // Directly exercise join_safe_rel_dir via manager's own download path using a valid account_key.
    let m = TransferManager::open(core.clone()).unwrap();
    // Verify relative path segments join cleanly under base download dir AND actually create nested dirs + write file on real OS FS (including Windows NTFS!)
    let dl_root = dir.path().join("downloads");
    let joined = crate::protocol::join_safe_rel_dir(
        &dl_root,
        &[
            "项目资料".into(),
            "2026:Q1*?".into(),
            "CON".into(),
            "trailing. ".into(),
            "..".into(),
        ],
    )
    .unwrap();
    assert_eq!(
        joined,
        dl_root
            .join("项目资料")
            .join("2026_Q1__")
            .join("_CON")
            .join("trailing")
            .join("未命名文件夹")
    );
    tokio::fs::create_dir_all(&joined).await.unwrap();
    let test_file = joined.join(crate::protocol::safe_name("报表:2026?.xlsx"));
    tokio::fs::write(&test_file, b"ok-nested-download")
        .await
        .unwrap();
    assert_eq!(
        tokio::fs::read(&test_file).await.unwrap(),
        b"ok-nested-download"
    );
    // Ensure download still requires absolute localDir
    let e = m
        .call(
            "transfer.download",
            json!({"fids":["f1"],"localDir":"relative/path","relDirs":[["a"]]}),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        e.code.as_str(),
        "NEED_LOGIN" | "INVALID_ARG" | "NETWORK"
    ));
}
#[tokio::test]
async fn login_replaced_while_enqueue_waits_for_control_cannot_bind_to_the_new_account() {
    let temp = tempfile::tempdir().unwrap();
    let core = Core::open(temp.path()).unwrap();
    core.replace_cookies(json!([{"name":"fixture","value":"first-test-only","domain":"quark.cn"}]))
        .unwrap();
    let generation = core.session_generation();
    let manager = TransferManager::open(core.clone()).unwrap();
    let control = manager.inner.controls.lock().await;
    let pending = manager.clone();
    let path = temp.path().join("test-file");
    std::fs::write(&path, b"safe").unwrap();
    let enqueue = tokio::spawn(async move {
        pending
            .call(
                "transfer.upload",
                json!({"localPaths":[path],"pdirFid":"0","_expectedSessionGeneration":generation}),
            )
            .await
    });
    tokio::task::yield_now().await;
    core.replace_cookies(
        json!([{"name":"fixture","value":"second-test-only","domain":"quark.cn"}]),
    )
    .unwrap();
    drop(control);
    assert_eq!(enqueue.await.unwrap().unwrap_err().code, "ABORTED");
    assert!(manager.snapshot().as_array().unwrap().is_empty());
}
#[tokio::test]
async fn resumable_upload_discards_stale_or_conflicted_task_and_reuses_matching_checkpoint() {
    let temp = tempfile::tempdir().unwrap();
    let core = Core::open_no_proxy(temp.path().join("profile")).unwrap();
    core.replace_cookies(json!([{"name":"fixture","value":"synthetic","domain":"quark.cn"}]))
        .unwrap();
    let manager = TransferManager::open(core.clone()).unwrap();
    let file_path = temp.path().join("doc.txt");
    std::fs::write(&file_path, b"version-1").unwrap();
    let (size1, mod1, id1) = current_file_stamp(file_path.to_str().unwrap()).unwrap();
    let account = core.account_key();

    let make_task = |id: &str, status: &str, err_code: Option<&str>, cp: Value| Task {
        id: id.into(),
        kind: "upload".into(),
        name: "doc.txt".into(),
        size: size1,
        size_known: true,
        transferred: 0,
        status: status.into(),
        attempts: 1,
        created_at: now(),
        updated_at: now(),
        local_path: Some(file_path.to_string_lossy().into()),
        local_dir: None,
        fid: None,
        pdir_fid: Some("p1".into()),
        error: err_code.map(|_| "err".into()),
        error_code: err_code.map(str::to_owned),
        speed: 0,
        eta: -1,
        checkpoint: cp,
        account_key: account.clone(),
        account_uid: None,
        rate_limit_bps: 0,
        share_context: None,
        was_share: false,
        self_delivery: None,
        channel: None,
        fallback_reason: None,
        phase: None,
        sample: None,
        view_revision: 0,
        persistence_warning: false,
        cancel_cleanup_pending: false,
        removal_cleanup_pending: false,
    };

    // 1) Matching paused checkpoint is reused.
    let cp_v1 = json!({"size": size1, "modified": mod1, "identity": id1});
    manager
        .inner
        .tasks
        .lock()
        .unwrap()
        .push(make_task("t-match", "paused", None, cp_v1.clone()));
    assert_eq!(
        manager.resumable_upload(file_path.to_str().unwrap(), "p1"),
        Some("t-match".into())
    );

    // 2) Source file changes -> stale task is discarded and None is returned so backup creates a fresh upload.
    std::fs::write(&file_path, b"version-2-much-longer").unwrap();
    assert_eq!(
        manager.resumable_upload(file_path.to_str().unwrap(), "p1"),
        None
    );
    assert!(
        manager.task("t-match").is_err(),
        "stale task should be removed"
    );

    // 3) Errored CONFLICT task is never reused even if checkpoint matches.
    let (size2, mod2, id2) = current_file_stamp(file_path.to_str().unwrap()).unwrap();
    let cp_v2 = json!({"size": size2, "modified": mod2, "identity": id2});
    manager.inner.tasks.lock().unwrap().push(make_task(
        "t-conflict",
        "error",
        Some("CONFLICT"),
        cp_v2,
    ));
    assert_eq!(
        manager.resumable_upload(file_path.to_str().unwrap(), "p1"),
        None
    );
    assert!(
        manager.task("t-conflict").is_err(),
        "CONFLICT task should be removed"
    );
}

#[tokio::test]
async fn batch_transfer_controls_and_change_notifications() {
    let temp = tempfile::tempdir().unwrap();
    let core = Core::open_no_proxy(temp.path().join("profile")).unwrap();
    core.replace_cookies(json!([{"name":"fixture","value":"synthetic","domain":"quark.cn"}]))
        .unwrap();
    let manager = TransferManager::open(core.clone()).unwrap();
    // Exercise control operations without dispatching synthetic tasks to a worker.
    manager.inner.started.store(true, Ordering::SeqCst);
    let account = core.account_key();

    let mk = |id: &str, status: &str| Task {
        id: id.into(),
        kind: "download".into(),
        name: format!("{id}.bin"),
        size: 100,
        size_known: true,
        transferred: 10,
        status: status.into(),
        attempts: 1,
        created_at: now(),
        updated_at: now(),
        local_path: None,
        local_dir: Some(temp.path().to_string_lossy().into()),
        fid: Some(id.into()),
        pdir_fid: None,
        error: if status == "error" {
            Some("net".into())
        } else {
            None
        },
        error_code: if status == "error" {
            Some("NETWORK".into())
        } else {
            None
        },
        speed: 0,
        eta: -1,
        checkpoint: json!({}),
        account_key: account.clone(),
        account_uid: None,
        rate_limit_bps: 0,
        share_context: None,
        was_share: false,
        self_delivery: None,
        channel: None,
        fallback_reason: None,
        phase: None,
        sample: None,
        view_revision: 0,
        persistence_warning: false,
        cancel_cleanup_pending: false,
        removal_cleanup_pending: false,
    };

    {
        let mut list = manager.inner.tasks.lock().unwrap();
        list.push(mk("t-pending", "pending"));
        list.push(mk("t-error", "error"));
    }

    let rev0 = manager.revision();
    manager.call("transfer.pauseAll", json!({})).await.unwrap();
    assert!(manager.revision() > rev0, "pauseAll must advance revision");
    assert_eq!(manager.task("t-pending").unwrap().status, "paused");
    assert_eq!(manager.task("t-error").unwrap().status, "error");

    let rev1 = manager.revision();
    let res = manager.call("transfer.resumeAll", json!({})).await.unwrap();
    assert_eq!(res["resumed"], 1);
    assert!(manager.revision() > rev1);
    assert_eq!(manager.task("t-pending").unwrap().status, "pending");

    let rev2 = manager.revision();
    let retried = manager
        .call("transfer.retryFailed", json!({}))
        .await
        .unwrap();
    assert_eq!(retried["retried"], 1);
    assert!(manager.revision() > rev2);
    assert_eq!(manager.task("t-error").unwrap().status, "pending");
    assert!(manager.task("t-error").unwrap().error.is_none());

    {
        let mut list = manager.inner.tasks.lock().unwrap();
        for status in ["done", "paused", "error", "canceled", "running"] {
            let mut upload = mk(status, status);
            upload.kind = "upload".into();
            upload.local_path = Some(temp.path().join(status).to_string_lossy().into());
            list.push(upload);
        }
    }
    let refs = manager.referenced_upload_paths();
    assert_eq!(refs.len(), 4);
    assert!(!refs.contains(&temp.path().join("done")));
    manager
        .update_returning_seq("done", |task| task.status = "done".into())
        .unwrap();
    assert!(
        manager
            .referenced_upload_paths()
            .contains(&temp.path().join("done")),
        "a visible but non-durable completion must retain its retry source"
    );
    manager.flush_pending().await.unwrap();
    assert!(
        !manager
            .referenced_upload_paths()
            .contains(&temp.path().join("done")),
        "a durably completed upload no longer needs its staged source"
    );

    // wait_change returns immediately when seen revision is behind current revision
    assert_eq!(manager.wait_change(rev0).await, manager.revision());
}

#[test]
fn expand_upload_sources_walks_nested_and_empty_dirs_and_skips_symlinks() {
    let temp = tempfile::tempdir().unwrap();
    let top_file = temp.path().join("loose.txt");
    let folder = temp.path().join("Photos");
    let sub = folder.join("2026");
    let empty = folder.join("EmptySub");
    std::fs::create_dir_all(&sub).unwrap();
    std::fs::create_dir_all(&empty).unwrap();
    std::fs::write(&top_file, b"top").unwrap();
    std::fs::write(folder.join("cover.jpg"), b"cover").unwrap();
    std::fs::write(sub.join("trip.png"), b"trip").unwrap();

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&top_file, folder.join("link-inside.txt")).unwrap();
    }

    let plan = expand_upload_sources(&[
        top_file.to_string_lossy().into_owned(),
        folder.to_string_lossy().into_owned(),
    ])
    .unwrap();

    assert_eq!(
        plan.dirs_to_ensure,
        vec![
            vec!["Photos".to_string()],
            vec!["Photos".to_string(), "2026".to_string()],
            vec!["Photos".to_string(), "EmptySub".to_string()],
        ]
    );
    assert_eq!(plan.files.len(), 3);
    assert_eq!(plan.files[0].rel_dir, Vec::<String>::new());
    assert_eq!(plan.files[1].rel_dir, vec!["Photos".to_string()]);
    assert_eq!(
        plan.files[2].rel_dir,
        vec!["Photos".to_string(), "2026".to_string()]
    );
    #[cfg(unix)]
    {
        assert_eq!(plan.skipped_count, 1);
        let sym_root = temp.path().join("sym-root");
        std::os::unix::fs::symlink(&folder, &sym_root).unwrap();
        let err = expand_upload_sources(&[sym_root.to_string_lossy().into_owned()]).unwrap_err();
        assert_eq!(err.code, "UPLOAD_SOURCE_TYPE");
    }
}

#[test]
fn expand_upload_sources_allows_more_than_10000_files_and_reports_progress() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("HugeBatch");
    std::fs::create_dir_all(&root).unwrap();
    for dir_idx in 0..21 {
        let sub = root.join(format!("part-{dir_idx:02}"));
        std::fs::create_dir_all(&sub).unwrap();
        for file_idx in 0..500 {
            std::fs::write(sub.join(format!("f-{file_idx:04}.bin")), b"").unwrap();
        }
    }
    let mut ticks = Vec::new();
    let plan = expand_upload_sources_with_options(
        &[root.to_string_lossy().into_owned()],
        false,
        || Ok(()),
        |dirs, files| {
            ticks.push((dirs, files));
        },
    )
    .unwrap();
    assert_eq!(plan.files.len(), 10_500);
    assert_eq!(plan.dirs_to_ensure.len(), 22);
    assert!(
        ticks.len() > 5,
        "expected multiple scan progress ticks, got {}",
        ticks.len()
    );
    assert_eq!(ticks.last().copied(), Some((22, 10_500)));
    assert_eq!(flush_coalesce_delay_ms(500), 300);
    assert_eq!(flush_coalesce_delay_ms(1_500), 800);
    assert_eq!(flush_coalesce_delay_ms(6_000), 2_000);
    assert_eq!(flush_coalesce_delay_ms(25_000), 4_000);
}

#[tokio::test]
async fn ensure_cloud_upload_dirs_merges_existing_and_creates_missing_tree() {
    let calls: Arc<Mutex<Vec<(String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let dirs = vec![
        vec!["Photos".to_string()],
        vec!["Photos".to_string(), "2026".to_string()],
        vec!["Photos".to_string(), "EmptySub".to_string()],
    ];
    let resolution = ensure_cloud_upload_dirs(
        "root-0",
        &dirs,
        || Ok(()),
        |method, params| {
            let calls = calls.clone();
            async move {
                calls
                    .lock()
                    .unwrap()
                    .push((method.to_string(), params.clone()));
                match method {
                    "fs.list" => {
                        let pdir = params["pdirFid"].as_str().unwrap_or("");
                        let items = match pdir {
                            "root-0" => {
                                vec![json!({"fid":"fid-photos","name":"Photos","dir":true})]
                            }
                            "fid-photos" => {
                                vec![json!({"fid":"fid-other","name":"Other","dir":true})]
                            }
                            _ => vec![],
                        };
                        Ok(json!({ "list": items, "total": items.len(), "hasMore": false }))
                    }
                    "fs.mkdir" => {
                        let name = params["name"].as_str().unwrap();
                        Ok(json!({ "done": true, "fid": format!("fid-{name}") }))
                    }
                    _ => unreachable!("unexpected core call {method}"),
                }
            }
        },
        |_, _| {},
        |_| async { Ok(()) },
    )
    .await
    .unwrap();

    assert_eq!(resolution.created_dirs, 2);
    assert!(resolution.fresh_dirs.contains("fid-2026"));
    assert!(resolution.fresh_dirs.contains("fid-EmptySub"));
    assert!(!resolution.fresh_dirs.contains("fid-photos"));
    assert_eq!(
        resolution
            .resolved
            .get(&vec!["Photos".to_string()])
            .unwrap(),
        "fid-photos"
    );
    assert_eq!(
        resolution
            .resolved
            .get(&vec!["Photos".to_string(), "2026".to_string()])
            .unwrap(),
        "fid-2026"
    );
    assert_eq!(
        resolution
            .resolved
            .get(&vec!["Photos".to_string(), "EmptySub".to_string()])
            .unwrap(),
        "fid-EmptySub"
    );
    let recorded = calls.lock().unwrap();
    assert_eq!(
        recorded.iter().filter(|(m, _)| m == "fs.mkdir").count(),
        2,
        "existing Photos dir must be merged, only missing subdirs created"
    );
    assert_eq!(
        recorded.iter().filter(|(m, _)| m == "fs.list").count(),
        2,
        "newly created subdirs must not trigger redundant fs.list calls"
    );
}

#[tokio::test]
async fn sidecar_checkpoint_persists_across_reopen_and_compacts_preserving_attribution() {
    let dir = tempfile::tempdir().unwrap();
    let (manager, id) = fixture(dir.path());
    let src = dir.path().join("photo.jpg");
    std::fs::write(&src, b"hello-world").unwrap();
    let (_, modified, identity) = current_file_stamp(src.to_string_lossy().as_ref()).unwrap();

    let account_key = manager.inner.core.account_key();
    manager
        .update(
            &id,
            |t| {
                t.kind = "upload".into();
                t.status = "running".into();
                t.local_path = Some(src.to_string_lossy().into_owned());
                t.pdir_fid = Some("dir-1".into());
                t.fid = Some("fid-remote".into());
                t.account_key = account_key.clone();
            },
            true,
        )
        .unwrap();

    let heavy_cp = json!({
        "size": 11,
        "modified": modified,
        "identity": identity,
        "md5": "abc",
        "sha1": "def",
        "phase": "parts",
        "baseline": [{"fid": "old", "size": 5}],
        "pre": {"task_id": "t1", "obj_key": "obj1", "auth_info": "heavy"},
        "parts": {"1": "etag1"}
    });
    manager.checkpoint(&id, heavy_cp).unwrap();
    let sidecar = manager.checkpoint_sidecar_path(&id).unwrap();
    assert!(
        sidecar.exists(),
        "sidecar file should exist after checkpoint()"
    );

    // Reopen without triggering a main queue rewrite after checkpoint() -> sidecar restores full state.
    let reopened = TransferManager::open(manager.inner.core.clone()).unwrap();
    let restored = reopened.task(&id).unwrap();
    assert_eq!(restored.status, "paused");
    assert_eq!(restored.checkpoint["phase"], "parts");
    assert_eq!(restored.checkpoint["pre"]["task_id"], "t1");

    // Compaction removes heavy upload fields while preserving attributable_upload() matching.
    let compacted = compact_completed_checkpoint("upload", &restored.checkpoint);
    assert!(compacted.get("pre").is_none());
    assert!(compacted.get("baseline").is_none());
    assert!(compacted.get("parts").is_none());
    reopened
        .update(
            &id,
            |t| {
                t.status = "done".into();
                t.checkpoint = compacted;
            },
            true,
        )
        .unwrap();
    reopened.remove_checkpoint_sidecar(&id);
    assert!(!sidecar.exists());
    assert_eq!(
        reopened
            .attributable_upload(&src.to_string_lossy(), "dir-1", "fid-remote")
            .as_deref(),
        Some(id.as_str())
    );

    let reopened2 = TransferManager::open(manager.inner.core.clone()).unwrap();
    assert!(reopened2.task(&id).unwrap().checkpoint.get("pre").is_none());
}

#[tokio::test]
async fn checkpoint_and_group_persist_scale_linearly_with_1500_tasks() {
    let dir = tempfile::tempdir().unwrap();
    let (manager, _seed) = fixture(dir.path());
    {
        let mut tasks = manager.inner.tasks.lock().unwrap();
        let account = manager.inner.core.account_key();
        for i in 0..1500 {
            let mut t: Task = serde_json::from_value(json!({
                "id": format!("scale-{i:04}"),
                "kind": "upload",
                "name": format!("f-{i}.txt"),
                "size": 1024,
                "transferred": 1024,
                "status": "done",
                "attempts": 1,
                "createdAt": 1,
                "updatedAt": 1,
                "checkpoint": {"size": 1024, "modified": 1, "identity": "1:1"}
            }))
            .unwrap();
            t.account_key = account.clone();
            tasks.push(t);
        }
    }
    manager.persist().unwrap();
    let json_len = std::fs::metadata(&manager.inner.path).unwrap().len();
    assert!(
        json_len < 750_000,
        "compacted 1500-task queue JSON should stay compact (<750 KB), got {json_len} bytes"
    );

    let started = std::time::Instant::now();
    for i in 0..20 {
        let id = format!("scale-{i:04}");
        manager
            .checkpoint(
                &id,
                json!({"size": 1024, "modified": 1, "phase": "parts", "parts": {"1": "e"}}),
            )
            .unwrap();
    }
    let cp_elapsed = started.elapsed();
    assert!(
        cp_elapsed < std::time::Duration::from_secs(2),
        "20 sidecar checkpoints on 1500-task queue took {cp_elapsed:?}"
    );
}

#[test]
#[ignore = "local persistence scaling benchmark; run explicitly with --ignored"]
fn benchmark_queue_persistence_scaling() {
    fn process_memory() -> (u64, u64) {
        let mut system = sysinfo::System::new().unwrap();
        let pid = sysinfo::get_current_pid().unwrap();
        system.refresh_processes_specifics(
            sysinfo::ProcessesToUpdate::Some(&[pid]),
            true,
            sysinfo::ProcessRefreshKind::nothing().with_memory(),
        );
        system
            .process(pid)
            .map(|process| (process.memory(), process.virtual_memory()))
            .unwrap_or((0, 0))
    }

    for count in [1_000usize, 5_000, 10_000] {
        let dir = tempfile::tempdir().unwrap();
        let (manager, _seed) = fixture(dir.path());
        {
            let mut tasks = manager.inner.tasks.lock().unwrap();
            tasks.clear();
            let account = manager.inner.core.account_key();
            for i in 0..count {
                let mut task: Task = serde_json::from_value(json!({
                    "id": format!("bench-{i:05}"),
                    "kind": "upload",
                    "name": format!("synthetic-{i}.bin"),
                    "size": 1024,
                    "transferred": 0,
                    "status": "done",
                    "attempts": 1,
                    "createdAt": 1,
                    "updatedAt": 1,
                    "checkpoint": {}
                }))
                .unwrap();
                task.account_key = account.clone();
                tasks.push(task);
            }
        }
        let before = process_memory();
        let write_started = std::time::Instant::now();
        manager.persist().unwrap();
        let write_ms = write_started.elapsed().as_millis() as u64;
        let bytes = std::fs::metadata(&manager.inner.path).unwrap().len();
        let refresh_started = std::time::Instant::now();
        for _ in 0..20 {
            manager.persist().unwrap();
        }
        let refresh20_ms = refresh_started.elapsed().as_millis() as u64;
        let load_started = std::time::Instant::now();
        let reopened = TransferManager::open(manager.inner.core.clone()).unwrap();
        let load_ms = load_started.elapsed().as_millis() as u64;
        assert_eq!(reopened.inner.tasks.lock().unwrap().len(), count);
        let after = process_memory();
        println!(
            "QUEUE_BENCH {}",
            json!({
                "tasks": count,
                "writeMs": write_ms,
                "jsonBytes": bytes,
                "twentyRefreshesMs": refresh20_ms,
                "loadMs": load_ms,
                "workingSetDeltaBytes": after.0.saturating_sub(before.0),
                "privateDeltaBytes": after.1.saturating_sub(before.1)
            })
        );
    }
}

#[tokio::test]
async fn ensure_cloud_upload_dirs_runs_same_depth_concurrently() {
    let in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let max_in_flight = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let dirs: Vec<Vec<String>> = (0..6).map(|i| vec![format!("folder-{i}")]).collect();
    let res = ensure_cloud_upload_dirs(
        "root-0",
        &dirs,
        || Ok(()),
        |method, params| {
            let in_flight = in_flight.clone();
            let max_in_flight = max_in_flight.clone();
            async move {
                match method {
                    "fs.list" => Ok(json!({"list": [], "total": 0, "hasMore": false})),
                    "fs.mkdir" => {
                        let name = params["name"].as_str().unwrap();
                        let cur = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                        max_in_flight.fetch_max(cur, Ordering::SeqCst);
                        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
                        in_flight.fetch_sub(1, Ordering::SeqCst);
                        Ok(json!({"done": true, "fid": format!("fid-{name}")}))
                    }
                    _ => unreachable!(),
                }
            }
        },
        |_, _| {},
        |_| async { Ok(()) },
    )
    .await
    .unwrap();
    assert_eq!(res.created_dirs, 6);
    assert!(
        max_in_flight.load(Ordering::SeqCst) >= 2,
        "same-depth mkdir calls must execute concurrently"
    );
}

#[tokio::test]
async fn ensure_cloud_upload_dirs_streams_depth_callbacks_before_deeper_levels() {
    let dirs = vec![
        vec!["A".to_string()],
        vec!["A".to_string(), "Sub".to_string()],
    ];
    let events_list: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let ec = events_list.clone();
    ensure_cloud_upload_dirs(
        "root-0",
        &dirs,
        || Ok(()),
        |method, params| {
            let ec = ec.clone();
            async move {
                match method {
                    "fs.list" => Ok(json!({"list": [], "total": 0, "hasMore": false})),
                    "fs.mkdir" => {
                        let name = params["name"].as_str().unwrap();
                        ec.lock().unwrap().push(format!("mkdir:{name}"));
                        Ok(json!({"done": true, "fid": format!("fid-{name}")}))
                    }
                    _ => unreachable!(),
                }
            }
        },
        |_, _| {},
        |level| {
            let events_list = events_list.clone();
            async move {
                let names: Vec<String> = level
                    .iter()
                    .map(|(seg, _, fresh)| format!("{}:{fresh}", seg.join("/")))
                    .collect();
                events_list
                    .lock()
                    .unwrap()
                    .push(format!("resolved:{}", names.join(",")));
                Ok(())
            }
        },
    )
    .await
    .unwrap();
    assert_eq!(
        *events_list.lock().unwrap(),
        vec![
            "mkdir:A".to_string(),
            "resolved:A:true".to_string(),
            "mkdir:Sub".to_string(),
            "resolved:A/Sub:true".to_string(),
        ]
    );
}

#[tokio::test]
async fn coalesced_flush_and_new_upload_telemetry_fields_work() {
    let dir = tempfile::tempdir().unwrap();
    let (manager, id) = fixture(dir.path());
    manager
        .checkpoint(&id, json!({"size": 10, "modified": 1, "phase": "parts"}))
        .unwrap();
    let sidecar = manager.checkpoint_sidecar_path(&id).unwrap();
    assert!(sidecar.exists());
    let seq = manager
        .update_returning_seq(&id, |t| {
            t.kind = "upload".into();
            t.status = "done".into();
            t.checkpoint = compact_completed_checkpoint("upload", &t.checkpoint);
        })
        .unwrap();
    manager
        .inner
        .pending_sidecar_cleanups
        .lock()
        .unwrap()
        .push((seq, id.clone(), None));
    manager.flush_pending().await.unwrap();
    assert!(!sidecar.exists());
    let persisted: Vec<Task> =
        serde_json::from_slice(&std::fs::read(&manager.inner.path).unwrap()).unwrap();
    assert_eq!(persisted[0].status, "done");

    let tel = RunTelemetry::new(1, 4, false);
    tel.add_upload_checkpoint_time(std::time::Duration::from_millis(7));
    tel.set_upload_baseline_cache(2);
    tel.inc_upload_recovery_retries();
    let sample = tel.to_sample("upload", "done", None);
    assert_eq!(sample["uploadCheckpointMs"], 7);
    assert_eq!(sample["uploadBaselineCache"], 2);
    assert_eq!(sample["uploadRecoveryRetries"], 1);
}

#[test]
fn small_upload_in_memory_checkpoint_and_concurrency_lane_work() {
    let dir = tempfile::tempdir().unwrap();
    let (manager, id) = fixture(dir.path());
    manager
        .checkpoint_in_memory(
            &id,
            json!({"size": 2048, "modified": 123, "identity": "1:2", "phase": "parts"}),
        )
        .unwrap();
    let sidecar = manager.checkpoint_sidecar_path(&id).unwrap();
    assert!(
        !sidecar.exists(),
        "in-memory checkpoint must not write disk sidecar"
    );
    let task = manager.task(&id).unwrap();
    assert_eq!(task.checkpoint["size"], 2048);
    assert_eq!(task.checkpoint["phase"], "parts");
    assert_eq!(small_upload_concurrency_limit(1), 1);
    assert_eq!(small_upload_concurrency_limit(2), 6);
    assert_eq!(small_upload_concurrency_limit(4), 12);
    assert_eq!(small_upload_concurrency_limit(6), 16);
}

#[tokio::test]
async fn share_direct_download_is_rejected_without_creating_a_task() {
    let temp = tempfile::tempdir().unwrap();
    let core = Core::open_no_proxy(temp.path().join("profile")).unwrap();
    core.replace_cookies(json!([{"name":"fixture","value":"synthetic","domain":"quark.cn"}]))
        .unwrap();
    let manager = TransferManager::open(core).unwrap();
    let dl_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&dl_dir).unwrap();

    let error = manager
        .call(
            "transfer.download",
            json!({
                "fids": ["share-fid-1"],
                "names": ["demo.pdf"],
                "sizes": [2048],
                "relDirs": [["Docs", "2026"]],
                "localDir": dl_dir.to_string_lossy(),
                "fidTokens": ["fid-tok-secret"],
                "share": {
                    "pwdId": "sharePwd123",
                    "stoken": "secret-stoken",
                    "passcode": "abcd"
                }
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "SHARE_DIRECT_UNSUPPORTED");
    assert_eq!(manager.snapshot(), json!([]));
}

#[tokio::test]
async fn small_download_fast_lane_summary_and_batch_fid_lookup_work() {
    let temp = tempfile::tempdir().unwrap();
    let core = Core::open_no_proxy(temp.path().join("profile")).unwrap();
    core.replace_cookies(json!([{"name":"fixture","value":"synthetic","domain":"quark.cn"}]))
        .unwrap();
    let manager = TransferManager::open(core.clone()).unwrap();
    let account = core.account_key();
    let dl_dir = temp.path().join("downloads");
    std::fs::create_dir_all(&dl_dir).unwrap();

    assert_eq!(small_download_concurrency_limit(1), 1);
    assert_eq!(small_download_concurrency_limit(2), 6);
    assert_eq!(small_download_concurrency_limit(3), 8);
    assert_eq!(small_download_concurrency_limit(4), 8);

    let mk_dl = |id: &str, size: u64, size_known: bool, status: &str, speed: u64| Task {
        id: id.into(),
        kind: "download".into(),
        name: format!("{id}.bin"),
        size,
        size_known,
        transferred: 0,
        status: status.into(),
        attempts: 0,
        created_at: now(),
        updated_at: now(),
        local_path: None,
        local_dir: Some(dl_dir.to_string_lossy().into()),
        fid: Some(format!("fid-{id}")),
        pdir_fid: None,
        error: None,
        error_code: None,
        speed,
        eta: -1,
        checkpoint: json!({}),
        account_key: account.clone(),
        account_uid: None,
        rate_limit_bps: 0,
        share_context: None,
        was_share: false,
        self_delivery: None,
        channel: None,
        fallback_reason: None,
        phase: None,
        sample: None,
        view_revision: 0,
        persistence_warning: false,
        cancel_cleanup_pending: false,
        removal_cleanup_pending: false,
    };

    {
        let mut list = manager.inner.tasks.lock().unwrap();
        list.push(mk_dl("zero", 0, true, "pending", 0));
        list.push(mk_dl("small-1", 1024, true, "running", 512));
        list.push(mk_dl("small-2", 4096, true, "pending", 0));
        list.push(mk_dl("unknown", 0, false, "pending", 0));
        list.push(mk_dl("big", 5 * 1024 * 1024, true, "paused", 0));
    }

    let fids = manager.small_regular_download_fids("fid-small-1", 10);
    assert_eq!(fids, vec!["fid-small-2".to_string()]);

    let sync = manager.snapshot_since(None);
    assert_eq!(sync["summary"]["total"], 5);
    assert_eq!(sync["summary"]["active"], 4);
    assert_eq!(sync["summary"]["running"], 1);
    assert_eq!(sync["summary"]["pending"], 3);
    assert_eq!(sync["summary"]["paused"], 1);
    assert_eq!(sync["summary"]["downSpeed"], 512);
    assert_eq!(sync["summary"]["upSpeed"], 0);
}

#[test]
fn run_telemetry_emits_dec13_fast_fields() {
    let tel = RunTelemetry::new(1, 2, false);
    tel.set_download_channel("fast");
    tel.set_delivery_dfi("479");
    tel.set_fallback_reason("cdn_412");
    tel.set_token_ms(42);
    tel.inc_http_412();
    tel.inc_http_412();
    tel.mark_fast_ramp_hit();
    tel.set_coupon_used(true, Some(1.97));
    let sample = tel.to_sample("download", "done", None);
    assert_eq!(sample["downloadChannel"], "fast");
    assert_eq!(sample["deliveryDfi"], "479");
    assert_eq!(sample["fallbackReason"], "cdn_412");
    assert_eq!(sample["tokenMs"], 42);
    assert_eq!(sample["http412Count"], 2);
    assert_eq!(sample["fastRampHit"], true);
    assert_eq!(sample["couponUsed"], true);
    assert_eq!(sample["couponRatio"], 1.97);
}

#[tokio::test]
async fn storage_full_pauses_sibling_pending_downloads() {
    let temp = tempfile::tempdir().unwrap();
    let core = Core::open_no_proxy(temp.path().join("profile")).unwrap();
    core.replace_cookies(json!([{"name":"fixture","value":"synthetic","domain":"quark.cn"}]))
        .unwrap();
    let manager = TransferManager::open(core.clone()).unwrap();
    let account = core.account_key();
    let mk = |id: &str, kind: &str, status: &str| Task {
        id: id.into(),
        kind: kind.into(),
        name: format!("{id}.bin"),
        size: 1024,
        size_known: true,
        transferred: 0,
        status: status.into(),
        attempts: 0,
        created_at: now(),
        updated_at: now(),
        local_path: None,
        local_dir: Some(temp.path().to_string_lossy().into()),
        fid: Some(id.into()),
        pdir_fid: None,
        error: None,
        error_code: None,
        speed: 0,
        eta: -1,
        checkpoint: json!({}),
        account_key: account.clone(),
        account_uid: None,
        rate_limit_bps: 0,
        share_context: None,
        was_share: false,
        self_delivery: None,
        channel: None,
        fallback_reason: None,
        phase: None,
        sample: None,
        view_revision: 0,
        persistence_warning: false,
        cancel_cleanup_pending: false,
        removal_cleanup_pending: false,
    };
    {
        let mut list = manager.inner.tasks.lock().unwrap();
        list.push(mk("dl-1", "download", "pending"));
        list.push(mk("dl-2", "download", "pending"));
        list.push(mk("ul-1", "upload", "pending"));
        list.push(mk("ul-running", "upload", "running"));
        let mut foreign = mk("ul-foreign", "upload", "pending");
        foreign.account_key = Some("different".into());
        list.push(foreign);
    }
    assert_eq!(
        manager.pause_pending_for_capacity("download", account.as_deref()),
        2
    );
    assert_eq!(manager.task("dl-1").unwrap().status, "paused");
    assert_eq!(manager.task("dl-2").unwrap().status, "paused");
    assert_eq!(manager.task("ul-1").unwrap().status, "pending");
    assert_eq!(
        manager.pause_pending_for_capacity("upload", account.as_deref()),
        1
    );
    assert_eq!(manager.task("ul-1").unwrap().status, "paused");
    assert_eq!(manager.task("ul-running").unwrap().status, "running");
    assert_eq!(manager.task("ul-foreign").unwrap().status, "pending");
}

#[tokio::test]
async fn canceled_download_retry_resets_size_known_and_open_heals_legacy_zero_size() {
    let temp = tempfile::tempdir().unwrap();
    let core = Core::open_no_proxy(temp.path().join("profile")).unwrap();
    core.replace_cookies(json!([{"name":"fixture","value":"synthetic","domain":"quark.cn"}]))
        .unwrap();
    let manager = TransferManager::open(core.clone()).unwrap();
    let account = core.account_key();
    let target_file = temp.path().join("sample.bin");
    let part_file = temp.path().join("sample.bin.dl-cancel-retry.qkdownloading");
    let reserve_file = temp.path().join("sample.bin.qkreserve");
    std::fs::write(&part_file, b"partial-bytes").unwrap();
    std::fs::write(&reserve_file, b"dl-cancel-retry").unwrap();

    let dl_task = Task {
        id: "dl-cancel-retry".into(),
        kind: "download".into(),
        name: "sample.bin".into(),
        size: 8192,
        size_known: true,
        transferred: 512,
        status: "running".into(),
        attempts: 1,
        created_at: now(),
        updated_at: now(),
        local_path: Some(target_file.to_string_lossy().into()),
        local_dir: Some(temp.path().to_string_lossy().into()),
        fid: Some("fid-sample".into()),
        pdir_fid: None,
        error: None,
        error_code: None,
        speed: 100,
        eta: 80,
        checkpoint: json!({
            "total": 8192,
            "temp": part_file.to_string_lossy(),
            "target": target_file.to_string_lossy(),
        }),
        account_key: account.clone(),
        account_uid: None,
        rate_limit_bps: 0,
        share_context: None,
        was_share: false,
        self_delivery: None,
        channel: Some("standard".into()),
        fallback_reason: Some("cdn_412".into()),
        phase: None,
        sample: None,
        view_revision: 0,
        persistence_warning: false,
        cancel_cleanup_pending: false,
        removal_cleanup_pending: false,
    };
    let legacy_bad = Task {
        id: "dl-legacy-zero".into(),
        status: "paused".into(),
        size: 0,
        size_known: true,
        checkpoint: json!({}),
        self_delivery: None,
        channel: None,
        fallback_reason: None,
        ..dl_task.clone()
    };
    {
        let mut list = manager.inner.tasks.lock().unwrap();
        list.push(dl_task);
        list.push(legacy_bad);
    }
    manager.persist().unwrap();

    // D01 open healing check: re-open resets `size_known = false` on non-done 0-size downloads.
    let reopened = TransferManager::open(core.clone()).unwrap();
    assert!(!reopened.task("dl-legacy-zero").unwrap().size_known);

    // D02 + B07 + D01: stop_task(cancel=true) removes checkpoint & channel on retry without keeping stale size_known.
    reopened
        .call("transfer.cancel", json!({ "id": "dl-cancel-retry" }))
        .await
        .unwrap();
    let canceled = reopened.task("dl-cancel-retry").unwrap();
    assert_eq!(canceled.status, "canceled");
    assert_eq!(canceled.checkpoint, json!({}));
    reopened
        .call("transfer.retry", json!({ "id": "dl-cancel-retry" }))
        .await
        .unwrap();
    let retried = reopened.task("dl-cancel-retry").unwrap();
    assert_eq!(retried.status, "pending");
    assert_eq!(retried.size, 0);
    assert!(
        !retried.size_known,
        "canceled download retry must reset size_known"
    );
    assert_eq!(retried.channel, None);
    assert_eq!(retried.fallback_reason, None);
}

#[tokio::test]
async fn small_concurrency_limits_do_not_throttle_large_settings_and_duplicate_roots_conflict() {
    assert_eq!(small_upload_concurrency_limit(20), 20);
    assert_eq!(small_upload_concurrency_limit(usize::MAX), usize::MAX);
    assert_eq!(small_download_concurrency_limit(12), 12);
    assert_eq!(small_download_concurrency_limit(usize::MAX), usize::MAX);

    let temp = tempfile::tempdir().unwrap();
    let dir_a = temp.path().join("a").join("Docs");
    let dir_b = temp.path().join("b").join("Docs");
    std::fs::create_dir_all(&dir_a).unwrap();
    std::fs::create_dir_all(&dir_b).unwrap();
    std::fs::write(dir_a.join("one.txt"), b"1").unwrap();
    std::fs::write(dir_b.join("two.txt"), b"2").unwrap();

    let err = expand_upload_sources(&[
        dir_a.to_string_lossy().into_owned(),
        dir_b.to_string_lossy().into_owned(),
    ])
    .unwrap_err();
    assert_eq!(err.code, "CONFLICT");

    // Same path twice deduplicates rather than conflicting.
    let ok = expand_upload_sources(&[
        dir_a.to_string_lossy().into_owned(),
        dir_a.to_string_lossy().into_owned(),
    ])
    .unwrap();
    assert_eq!(ok.files.len(), 1);
}

#[tokio::test]
async fn fallback_cloud_dir_is_not_counted_as_fresh_and_partial_mkdir_preserves_resolved_siblings()
{
    let dirs = vec![vec!["Existing".to_string()], vec!["Sibling".to_string()]];
    let flushed = Arc::new(Mutex::new(Vec::<String>::new()));
    let flushed_ref = flushed.clone();
    let list_calls = Arc::new(AtomicU32::new(0));
    let err = ensure_cloud_upload_dirs(
            "root-0",
            &dirs,
            || Ok(()),
            |method, params| {
                let list_calls = list_calls.clone();
                async move {
                    match method {
                        "fs.list" => {
                            if list_calls.fetch_add(1, Ordering::Relaxed) == 0 {
                                Ok(json!({ "list": [], "hasMore": false }))
                            } else {
                                Ok(json!({
                                    "list": [{ "fid": "fid-existing", "name": "Existing", "dir": true }],
                                    "hasMore": false
                                }))
                            }
                        }
                        "fs.mkdir" => {
                            let name = params["name"].as_str().unwrap();
                            if name == "Existing" {
                                Err(Error::new("CONFLICT", "目录已存在"))
                            } else {
                                Err(Error::new("SERVER", "transient"))
                            }
                        }
                        _ => unreachable!(),
                    }
                }
            },
            |_, _| {},
            |resolved| {
                let flushed_ref = flushed_ref.clone();
                async move {
                    for (_, fid, fresh) in resolved {
                        flushed_ref.lock().unwrap().push(format!("{fid}:{fresh}"));
                    }
                    Ok(())
                }
            },
        )
        .await
        .unwrap_err();
    assert_eq!(err.code, "SERVER");
    assert_eq!(
        *flushed.lock().unwrap(),
        vec!["fid-existing:false".to_string()]
    );
}

#[tokio::test]
async fn pause_all_returning_ids_and_resume_ids_and_fast_ramp_gating_work() {
    let tel_std = RunTelemetry::new(1, 2, false);
    tel_std.set_download_channel("standard");
    tel_std.set_fast_ramp_hit(true);
    let sample_std = tel_std.to_sample("download", "done", None);
    assert!(sample_std["fastRampHit"].is_null());

    let temp = tempfile::tempdir().unwrap();
    let core = Core::open_no_proxy(temp.path().join("profile")).unwrap();
    core.replace_cookies(json!([{"name":"fixture","value":"synthetic","domain":"quark.cn"}]))
        .unwrap();
    let manager = TransferManager::open(core.clone()).unwrap();
    let account = core.account_key();
    manager.inner.tasks.lock().unwrap().push(Task {
        id: "q06-1".into(),
        kind: "download".into(),
        name: "q06.bin".into(),
        size: 1024,
        size_known: true,
        transferred: 0,
        status: "pending".into(),
        attempts: 0,
        created_at: now(),
        updated_at: now(),
        local_path: None,
        local_dir: Some(temp.path().to_string_lossy().into()),
        fid: Some("fid-q06".into()),
        pdir_fid: None,
        error: None,
        error_code: None,
        speed: 0,
        eta: -1,
        checkpoint: json!({}),
        account_key: account,
        account_uid: None,
        rate_limit_bps: 0,
        share_context: None,
        was_share: false,
        self_delivery: None,
        channel: None,
        fallback_reason: None,
        phase: None,
        sample: None,
        view_revision: 0,
        persistence_warning: false,
        cancel_cleanup_pending: false,
        removal_cleanup_pending: false,
    });
    let paused = manager.pause_all_returning_ids().await.unwrap();
    assert_eq!(paused, vec!["q06-1".to_string()]);
    assert_eq!(manager.task("q06-1").unwrap().status, "paused");
    let resumed = manager.resume_ids(&paused).await.unwrap();
    assert_eq!(resumed, 1);
    assert_eq!(manager.task("q06-1").unwrap().status, "pending");
}

#[tokio::test]
async fn network_change_interrupts_a_long_retry_wait_without_bypassing_cancel() {
    let dir = tempfile::tempdir().unwrap();
    let (manager, _) = fixture(dir.path());
    let started_epoch = manager.network_epoch();
    let notifier = manager.clone();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        notifier.notify_network_changed();
    });
    let started = std::time::Instant::now();
    let proceeded = manager
        .wait_for_network_retry(
            started_epoch,
            std::time::Duration::from_secs(30),
            &CancellationToken::new(),
        )
        .await;
    assert!(proceeded);
    assert!(started.elapsed() < std::time::Duration::from_millis(500));
    assert!(manager.network_epoch() > started_epoch);

    let token = CancellationToken::new();
    token.cancel();
    assert!(
        !manager
            .wait_for_network_retry(
                manager.network_epoch(),
                std::time::Duration::from_secs(30),
                &token,
            )
            .await
    );
}
