use futures_util::stream::{self, StreamExt};
use quark_core::{Error, Result};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    future::Future,
    path::{Path, PathBuf},
};

use super::{err, io_kind_label};

const MAX_UPLOAD_DIR_DEPTH: usize = 64;
const CLOUD_DIR_PREP_CONCURRENCY: usize = 6;
const MAX_SKIPPED_SAMPLES: usize = 20;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct UploadItem {
    pub(super) local_path: String,
    pub(super) rel_dir: Vec<String>,
    pub(super) size: u64,
}

#[derive(Debug, Default)]
pub(super) struct ExpandedUploadPlan {
    pub(super) files: Vec<UploadItem>,
    pub(super) dirs_to_ensure: Vec<Vec<String>>,
    pub(super) skipped_count: usize,
    pub(super) skipped_symlinks: usize,
    pub(super) skipped_unreadable: usize,
    pub(super) skipped_special: usize,
    pub(super) skipped_samples: Vec<Value>,
}

#[derive(Debug, Default)]
pub(super) struct CloudDirResolution {
    pub(super) resolved: HashMap<Vec<String>, String>,
    pub(super) created_dirs: usize,
    pub(super) fresh_dirs: HashSet<String>,
}

fn push_skipped_sample(
    plan: &mut ExpandedUploadPlan,
    name: &str,
    reason: &'static str,
    detail: Option<&str>,
) {
    if plan.skipped_samples.len() >= MAX_SKIPPED_SAMPLES {
        return;
    }
    let mut entry = json!({ "name": name, "reason": reason });
    if let Some(d) = detail.filter(|s| !s.is_empty()) {
        entry["detail"] = json!(d);
    }
    plan.skipped_samples.push(entry);
}

#[cfg(test)]
pub(super) fn expand_upload_sources(raw_paths: &[String]) -> Result<ExpandedUploadPlan> {
    expand_upload_sources_with_options(raw_paths, false, || Ok(()), |_, _| {})
}

pub(super) fn expand_upload_sources_with_options<C, F>(
    raw_paths: &[String],
    merge_duplicate_root_dirs: bool,
    mut check_cancel: C,
    mut on_progress: F,
) -> Result<ExpandedUploadPlan>
where
    C: FnMut() -> Result<()>,
    F: FnMut(usize, usize),
{
    let mut plan = ExpandedUploadPlan::default();
    let mut seen_dirs: HashSet<Vec<String>> = HashSet::new();
    let mut seen_raw_sources: HashSet<PathBuf> = HashSet::new();
    let mut used_root_dirs: HashMap<String, PathBuf> = HashMap::new();
    let mut queue: VecDeque<(PathBuf, Vec<String>, usize)> = VecDeque::new();

    for raw in raw_paths {
        check_cancel()?;
        let path = Path::new(raw);
        let Some(os_name) = path.file_name() else {
            return Err(err(
                "UPLOAD_SOURCE_PATH",
                "请选择需要上传的本地文件或文件夹",
            ));
        };
        if !path.is_absolute() {
            return Err(err(
                "UPLOAD_SOURCE_PATH",
                "请选择需要上传的本地文件或文件夹",
            ));
        }
        let dedup_key = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        if !seen_raw_sources.insert(dedup_key.clone()) {
            continue;
        }
        match std::fs::symlink_metadata(path) {
            Err(_) => {
                plan.files.push(UploadItem {
                    local_path: raw.clone(),
                    rel_dir: Vec::new(),
                    size: 0,
                });
                if plan.files.len() % 256 == 0 {
                    on_progress(plan.dirs_to_ensure.len(), plan.files.len());
                }
            }
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(err(
                        "UPLOAD_SOURCE_TYPE",
                        "暂不支持直接上传符号链接，请选择普通文件或文件夹",
                    ));
                }
                if meta.is_file() {
                    plan.files.push(UploadItem {
                        local_path: raw.clone(),
                        rel_dir: Vec::new(),
                        size: meta.len(),
                    });
                    if plan.files.len() % 256 == 0 {
                        on_progress(plan.dirs_to_ensure.len(), plan.files.len());
                    }
                } else if meta.is_dir() {
                    let dir_name = crate::protocol::safe_name(&os_name.to_string_lossy());
                    if dir_name.is_empty() {
                        return Err(err("UPLOAD_SOURCE_PATH", "文件夹名称无效"));
                    }
                    if let Some(prev) = used_root_dirs.get(&dir_name) {
                        if prev != &dedup_key && !merge_duplicate_root_dirs {
                            return Err(err(
                                "CONFLICT",
                                format!("同时选择了多个同名顶层文件夹「{dir_name}」，请分批上传或重命名后重试"),
                            ));
                        }
                    } else {
                        used_root_dirs.insert(dir_name.clone(), dedup_key);
                    }
                    queue.push_back((path.to_path_buf(), vec![dir_name], 1));
                } else {
                    return Err(err(
                        "UPLOAD_SOURCE_TYPE",
                        "请选择普通文件或文件夹上传，当前路径类型不支持",
                    ));
                }
            }
        }
    }

    while let Some((dir_path, rel_segments, depth)) = queue.pop_front() {
        check_cancel()?;
        if seen_dirs.insert(rel_segments.clone()) {
            plan.dirs_to_ensure.push(rel_segments.clone());
            if plan.dirs_to_ensure.len() % 64 == 0 {
                on_progress(plan.dirs_to_ensure.len(), plan.files.len());
            }
        }

        let entries = std::fs::read_dir(&dir_path).map_err(|e| {
            err(
                "LOCAL_IO",
                format!("无法读取文件夹 {}: {e}", dir_path.display()),
            )
        })?;
        let mut sorted: Vec<(String, PathBuf)> = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|e| {
                err(
                    "LOCAL_IO",
                    format!("无法遍历文件夹 {}: {e}", dir_path.display()),
                )
            })?;
            let child_name = entry.file_name().to_string_lossy().into_owned();
            sorted.push((child_name, entry.path()));
        }
        sorted.sort_by(|a, b| a.0.cmp(&b.0));

        for (raw_child_name, child_path) in sorted {
            let child_meta = match std::fs::symlink_metadata(&child_path) {
                Ok(meta) => meta,
                Err(e) => {
                    plan.skipped_count += 1;
                    plan.skipped_unreadable += 1;
                    push_skipped_sample(
                        &mut plan,
                        &raw_child_name,
                        "unreadable",
                        Some(io_kind_label(&e)),
                    );
                    continue;
                }
            };
            if child_meta.file_type().is_symlink() {
                plan.skipped_count += 1;
                plan.skipped_symlinks += 1;
                push_skipped_sample(&mut plan, &raw_child_name, "symlink", None);
                continue;
            }
            if child_meta.is_file() {
                plan.files.push(UploadItem {
                    local_path: child_path.to_string_lossy().into_owned(),
                    rel_dir: rel_segments.clone(),
                    size: child_meta.len(),
                });
                if plan.files.len() % 256 == 0 {
                    check_cancel()?;
                    on_progress(plan.dirs_to_ensure.len(), plan.files.len());
                }
            } else if child_meta.is_dir() {
                if depth >= MAX_UPLOAD_DIR_DEPTH {
                    return Err(err(
                        "INVALID_ARG",
                        format!("文件夹层级超过 {MAX_UPLOAD_DIR_DEPTH} 层限制"),
                    ));
                }
                let child_name = crate::protocol::safe_name(&raw_child_name);
                if child_name.is_empty() {
                    plan.skipped_count += 1;
                    plan.skipped_special += 1;
                    push_skipped_sample(&mut plan, &raw_child_name, "invalid_name", None);
                    continue;
                }
                let mut child_segments = rel_segments.clone();
                child_segments.push(child_name);
                queue.push_back((child_path, child_segments, depth + 1));
            } else {
                plan.skipped_count += 1;
                plan.skipped_special += 1;
                push_skipped_sample(&mut plan, &raw_child_name, "unsupported_type", None);
            }
        }
    }

    on_progress(plan.dirs_to_ensure.len(), plan.files.len());
    Ok(plan)
}

async fn list_child_dirs<F, Fut>(parent_fid: &str, core_call: &F) -> Result<HashMap<String, String>>
where
    F: Fn(&'static str, Value) -> Fut,
    Fut: Future<Output = Result<Value>>,
{
    let mut dirs = HashMap::new();
    let mut page = 1_u64;
    loop {
        let res = core_call(
            "fs.list",
            json!({
                "pdirFid": parent_fid,
                "page": page,
                "size": 100,
                "sort": "file_type:asc,file_name:asc"
            }),
        )
        .await?;
        let Some(items) = res["list"].as_array().or_else(|| res["items"].as_array()) else {
            break;
        };
        for item in items {
            if item["dir"].as_bool() == Some(true) {
                let fid = item["fid"].as_str().unwrap_or("");
                let name = item["name"].as_str().unwrap_or("");
                if !fid.is_empty() && !name.is_empty() {
                    dirs.entry(name.to_owned())
                        .or_insert_with(|| fid.to_owned());
                }
            }
        }
        let has_more = res["hasMore"].as_bool();
        let known_total = res["total"].as_i64().unwrap_or(-1);
        let exhausted = items.is_empty()
            || match has_more {
                Some(false) => true,
                Some(true) => false,
                None => {
                    (known_total >= 0 && (page * 100) >= known_total as u64) || items.len() < 100
                }
            };
        if exhausted || page >= 500 {
            break;
        }
        page += 1;
    }
    Ok(dirs)
}

async fn find_child_dir_fid<F, Fut>(
    parent_fid: &str,
    dir_name: &str,
    attempts: usize,
    core_call: &F,
) -> Result<(Option<String>, HashMap<String, String>)>
where
    F: Fn(&'static str, Value) -> Fut,
    Fut: Future<Output = Result<Value>>,
{
    let mut last_map = HashMap::new();
    let mut delay_ms = 150_u64;
    for attempt in 0..attempts.max(1) {
        if attempt > 0 {
            tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
            delay_ms = (delay_ms * 2).min(600);
        }
        let map = list_child_dirs(parent_fid, core_call).await?;
        if let Some(fid) = map.get(dir_name) {
            return Ok((Some(fid.clone()), map));
        }
        last_map = map;
    }
    Ok((None, last_map))
}

async fn create_cloud_dir<F, Fut>(
    parent_fid: &str,
    dir_name: &str,
    core_call: &F,
) -> Result<(String, bool, Option<HashMap<String, String>>)>
where
    F: Fn(&'static str, Value) -> Fut,
    Fut: Future<Output = Result<Value>>,
{
    let mkdir_res = core_call(
        "fs.mkdir",
        json!({ "pdirFid": parent_fid, "name": dir_name }),
    )
    .await;

    match mkdir_res {
        Ok(res) => {
            if let Some(fid) = res["fid"].as_str().filter(|s| !s.is_empty()) {
                return Ok((fid.to_owned(), true, None));
            }
            if res["done"].as_bool() != Some(true) {
                if let Some(task_id) = res["taskId"].as_str().filter(|s| !s.is_empty()) {
                    let _ = core_call(
                        "fs.waitTask",
                        json!({ "taskIds": [task_id], "timeout": 30000, "interval": 400 }),
                    )
                    .await;
                }
            }
            let (found, refreshed) = find_child_dir_fid(parent_fid, dir_name, 4, core_call).await?;
            let fid = found.ok_or_else(|| {
                err(
                    "STORAGE",
                    format!("已在云端提交创建「{dir_name}」，但暂未获取到目录标识，请稍后重试"),
                )
            })?;
            Ok((fid, true, Some(refreshed)))
        }
        Err(e) => {
            if matches!(e.code.as_str(), "NEED_LOGIN" | "ABORTED") {
                return Err(e);
            }
            let (found, refreshed) = find_child_dir_fid(parent_fid, dir_name, 2, core_call).await?;
            match found {
                Some(fid) => Ok((fid, false, Some(refreshed))),
                None => Err(e),
            }
        }
    }
}

pub(super) async fn ensure_cloud_upload_dirs<F, Fut, C, P, L, FutL>(
    base_pdir_fid: &str,
    dirs_to_ensure: &[Vec<String>],
    mut check_session: C,
    core_call: F,
    mut on_progress: P,
    mut on_level_resolved: L,
) -> Result<CloudDirResolution>
where
    F: Fn(&'static str, Value) -> Fut,
    Fut: Future<Output = Result<Value>>,
    C: FnMut() -> Result<()>,
    P: FnMut(usize, usize),
    L: FnMut(Vec<(Vec<String>, String, bool)>) -> FutL,
    FutL: Future<Output = Result<()>>,
{
    let mut out = CloudDirResolution::default();
    out.resolved.insert(Vec::new(), base_pdir_fid.to_owned());
    let total_dirs = dirs_to_ensure.len();
    on_progress(0, total_dirs);
    if dirs_to_ensure.is_empty() {
        return Ok(out);
    }

    let mut by_depth: std::collections::BTreeMap<usize, Vec<Vec<String>>> =
        std::collections::BTreeMap::new();
    for rel_segments in dirs_to_ensure {
        by_depth
            .entry(rel_segments.len())
            .or_default()
            .push(rel_segments.clone());
    }

    let mut existing_children: HashMap<String, HashMap<String, String>> = HashMap::new();
    let mut done_dirs = 0_usize;

    for (_depth, level_dirs) in by_depth {
        check_session()?;
        let mut needed_parents: Vec<String> = Vec::new();
        let mut seen_parents: HashSet<String> = HashSet::new();
        let mut level_entries: Vec<(Vec<String>, String, String)> =
            Vec::with_capacity(level_dirs.len());
        for rel_segments in level_dirs {
            let parent_segments = &rel_segments[..rel_segments.len() - 1];
            let dir_name = rel_segments.last().expect("non-empty dir segments").clone();
            let parent_fid = out
                .resolved
                .get(parent_segments)
                .cloned()
                .ok_or_else(|| err("STORAGE", "云端父目录解析失败"))?;
            if !existing_children.contains_key(&parent_fid)
                && seen_parents.insert(parent_fid.clone())
            {
                needed_parents.push(parent_fid.clone());
            }
            level_entries.push((rel_segments, parent_fid, dir_name));
        }

        if !needed_parents.is_empty() {
            let core_ref = &core_call;
            let fetched: Vec<(String, Result<HashMap<String, String>>)> =
                stream::iter(needed_parents.into_iter().map(|pfid| async move {
                    let res = list_child_dirs(&pfid, core_ref).await;
                    (pfid, res)
                }))
                .buffer_unordered(CLOUD_DIR_PREP_CONCURRENCY)
                .collect()
                .await;
            for (pfid, res) in fetched {
                existing_children.insert(pfid, res?);
            }
        }

        let mut to_create: Vec<(Vec<String>, String, String)> = Vec::new();
        let mut level_resolved: Vec<(Vec<String>, String, bool)> =
            Vec::with_capacity(level_entries.len());
        for (rel_segments, parent_fid, dir_name) in level_entries {
            if let Some(existing_fid) = existing_children
                .get(&parent_fid)
                .and_then(|children| children.get(&dir_name))
                .cloned()
            {
                out.resolved
                    .insert(rel_segments.clone(), existing_fid.clone());
                level_resolved.push((rel_segments, existing_fid, false));
                done_dirs += 1;
            } else {
                to_create.push((rel_segments, parent_fid, dir_name));
            }
        }
        on_progress(done_dirs, total_dirs);

        if !to_create.is_empty() {
            check_session()?;
            let core_ref = &core_call;
            let mut stream = stream::iter(to_create.into_iter().map(
                |(rel_segments, parent_fid, dir_name)| async move {
                    let res = create_cloud_dir(&parent_fid, &dir_name, core_ref).await;
                    (rel_segments, parent_fid, dir_name, res)
                },
            ))
            .buffer_unordered(CLOUD_DIR_PREP_CONCURRENCY);

            let mut first_err: Option<Error> = None;
            while let Some((rel_segments, parent_fid, dir_name, res)) = stream.next().await {
                match res {
                    Ok((child_fid, created, refreshed)) => {
                        if let Some(map) = refreshed {
                            existing_children
                                .entry(parent_fid.clone())
                                .or_default()
                                .extend(map);
                        }
                        if created {
                            out.created_dirs += 1;
                            out.fresh_dirs.insert(child_fid.clone());
                        }
                        existing_children
                            .entry(parent_fid)
                            .or_default()
                            .insert(dir_name, child_fid.clone());
                        existing_children.entry(child_fid.clone()).or_default();
                        out.resolved.insert(rel_segments.clone(), child_fid.clone());
                        level_resolved.push((rel_segments, child_fid, created));
                        done_dirs += 1;
                        on_progress(done_dirs, total_dirs);
                    }
                    Err(e) => {
                        if first_err.is_none() {
                            first_err = Some(e);
                        }
                    }
                }
            }
            if let Some(err) = first_err {
                if !level_resolved.is_empty() {
                    let _ = on_level_resolved(level_resolved).await;
                }
                return Err(err);
            }
        }
        if !level_resolved.is_empty() {
            on_level_resolved(level_resolved).await?;
        }
    }

    Ok(out)
}
