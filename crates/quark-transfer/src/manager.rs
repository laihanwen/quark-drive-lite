pub(crate) use quark_core::Result;
use quark_core::{Core, Error};
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicU8, Ordering},
        Arc, Mutex, RwLock,
    },
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

mod persistence;
mod queue;
mod scan;
mod task_control;
use persistence::*;
pub(crate) use queue::Task;
use queue::{
    eligible_task, param_id, small_download_concurrency_limit, small_upload_concurrency_limit,
    SMALL_DOWNLOAD_CONCURRENCY_THRESHOLD_BYTES, SMALL_UPLOAD_CONCURRENCY_THRESHOLD_BYTES,
};
use scan::*;

pub(crate) fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn network_fingerprint() -> String {
    let mut parts = Vec::new();
    if let Ok(interfaces) = if_addrs::get_if_addrs() {
        for interface in interfaces {
            let address = match interface.addr {
                if_addrs::IfAddr::V4(addr) => format!("{}:{}", addr.ip, addr.netmask),
                if_addrs::IfAddr::V6(addr) => format!("{}:{}", addr.ip, addr.prefixlen),
            };
            parts.push(format!("{}:{address}", interface.name));
        }
    }
    for key in [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "NO_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
        "no_proxy",
    ] {
        if let Some(value) = std::env::var_os(key) {
            parts.push(format!("{key}={}", value.to_string_lossy()));
        }
    }
    parts.sort_unstable();
    parts.join("\n")
}
pub(crate) fn err(code: &str, message: impl Into<String>) -> Error {
    Error::new(code, message.into())
}
pub(crate) fn io_kind_label(e: &std::io::Error) -> &'static str {
    use std::io::ErrorKind;
    #[cfg(unix)]
    if let Some(raw) = e.raw_os_error() {
        match raw {
            libc::EXDEV => return "CrossesDevices",
            libc::ENOSPC => return "StorageFull",
            libc::EBUSY | libc::ETXTBSY => return "ResourceBusy",
            libc::ENAMETOOLONG => return "InvalidFilename",
            libc::EROFS => return "ReadOnlyFilesystem",
            _ => {}
        }
    }
    #[cfg(windows)]
    if let Some(raw) = e.raw_os_error() {
        match raw {
            17 => return "CrossesDevices",
            39 | 112 => return "StorageFull",
            32 | 33 => return "ResourceBusy",
            123 | 206 => return "InvalidFilename",
            19 => return "ReadOnlyFilesystem",
            _ => {}
        }
    }
    match e.kind() {
        ErrorKind::NotFound => "NotFound",
        ErrorKind::PermissionDenied => "PermissionDenied",
        ErrorKind::AlreadyExists => "AlreadyExists",
        ErrorKind::TimedOut => "TimedOut",
        ErrorKind::Interrupted => "Interrupted",
        ErrorKind::WriteZero => "WriteZero",
        ErrorKind::Unsupported => "Unsupported",
        ErrorKind::InvalidInput | ErrorKind::InvalidData => "InvalidInput",
        _ => "Other",
    }
}

pub(crate) fn io_err(e: std::io::Error) -> Error {
    let raw_errno = e.raw_os_error();
    let kind = io_kind_label(&e);
    let msg = match kind {
        "StorageFull" => "本地磁盘空间不足，请清理空间后重试",
        "PermissionDenied" => "本地目录无写入权限，请更换保存目录或检查权限",
        "CrossesDevices" => "跨文件系统发布失败，请检查目标目录挂载状态",
        "ResourceBusy" => "目标文件正被其他程序占用，请稍后重试",
        "InvalidFilename" => "本地路径或文件名过长/非法，请缩短保存目录层级",
        "ReadOnlyFilesystem" => "目标磁盘处于只读状态，请更换保存目录",
        _ => "本地文件访问失败，请检查目录权限和磁盘空间",
    };
    let mut out = err("LOCAL_IO", msg).with_io_kind(kind);
    if let Some(code) = raw_errno {
        out = out.with_os_errno(code);
    }
    out
}
#[allow(dead_code)]
pub(crate) struct RunTelemetry {
    pub started_at: std::time::Instant,
    pub transferred_bytes: AtomicU64,
    pub peak_bps: AtomicU64,
    pub link_ms: AtomicU64,
    pub probe_ms: AtomicU64,
    download_probe_attempts: AtomicU64,
    download_probe_response_us: AtomicU64,
    pub transfer_ms: AtomicU64,
    download_protocols: AtomicU64,
    download_read_wait_us: AtomicU64,
    download_write_wait_us: AtomicU64,
    download_hash_work_us: AtomicU64,
    download_active_responses: AtomicU64,
    download_peak_responses: AtomicU64,
    download_response_us: AtomicU64,
    download_requests: AtomicU64,
    download_header_wait_us: AtomicU64,
    download_checkpoint_us: AtomicU64,
    download_resume_verify_ms: AtomicU64,
    download_resume_verified_bytes: AtomicU64,
    download_reserve_us: AtomicU64,
    download_first_byte_us: AtomicU64,
    peak_parallel: AtomicU64,
    upload_source_check_us: AtomicU64,
    upload_baseline_ms: AtomicU64,
    queue_depth: AtomicU64,
    queue_wait_ms: AtomicU64,
    queue_persist_us: AtomicU64,
    queue_persisted: AtomicU64,
    cdn_cache_flags: AtomicU64,
    stall_restarts: AtomicU64,
    cdn_node_switches: AtomicU64,
    upload_part_read_us: AtomicU64,
    upload_part_auth_us: AtomicU64,
    upload_put_us: AtomicU64,
    upload_put_requests: AtomicU64,
    upload_checkpoint_us: AtomicU64,
    upload_baseline_cache: AtomicU8,
    upload_recovery_retries: AtomicU32,
    pub hash_ms: AtomicU64,
    pub publish_ms: AtomicU64,
    pub chunk_size: AtomicU64,
    pub parallel: AtomicU64,
    pub min_parallel: AtomicU64,
    pub aimd_downshifts: AtomicU64,
    pub size_bytes: AtomicU64,
    pub part_retries: AtomicU64,
    pub link_refreshes: AtomicU64,
    pub http_status: AtomicU64,
    pub rapid_upload: AtomicBool,
    pub resumed: AtomicBool,
    pub rate_limited: bool,
    pub concurrency: u16,
    pub attempts: u32,
    pub meta: Mutex<(&'static str, &'static str)>,
    pub member_tier: Mutex<String>,
    pub cdn_host_class: Mutex<Option<String>>,
    pub io_kind: Mutex<Option<String>>,
    pub os_errno: Mutex<Option<i32>>,
    upstream_biz_code: Mutex<Option<i64>>,
    download_channel: Mutex<Option<&'static str>>,
    delivery_dfi: Mutex<Option<String>>,
    fallback_reason: Mutex<Option<String>>,
    token_ms: AtomicU64,
    http_412_count: AtomicU64,
    fast_ramp_hit: AtomicBool,
    coupon_used: AtomicBool,
    coupon_ratio_milli: AtomicU64,
}

#[allow(dead_code)]
impl RunTelemetry {
    pub(crate) fn new(attempts: u32, concurrency: u16, rate_limited: bool) -> Arc<Self> {
        Arc::new(Self {
            started_at: std::time::Instant::now(),
            transferred_bytes: AtomicU64::new(0),
            peak_bps: AtomicU64::new(0),
            link_ms: AtomicU64::new(0),
            probe_ms: AtomicU64::new(0),
            download_probe_attempts: AtomicU64::new(0),
            download_probe_response_us: AtomicU64::new(0),
            transfer_ms: AtomicU64::new(0),
            download_protocols: AtomicU64::new(0),
            download_read_wait_us: AtomicU64::new(0),
            download_write_wait_us: AtomicU64::new(0),
            download_hash_work_us: AtomicU64::new(0),
            download_active_responses: AtomicU64::new(0),
            download_peak_responses: AtomicU64::new(0),
            download_response_us: AtomicU64::new(0),
            download_requests: AtomicU64::new(0),
            download_header_wait_us: AtomicU64::new(0),
            download_checkpoint_us: AtomicU64::new(0),
            download_resume_verify_ms: AtomicU64::new(u64::MAX),
            download_resume_verified_bytes: AtomicU64::new(0),
            download_reserve_us: AtomicU64::new(0),
            download_first_byte_us: AtomicU64::new(u64::MAX),
            peak_parallel: AtomicU64::new(1),
            upload_source_check_us: AtomicU64::new(0),
            upload_baseline_ms: AtomicU64::new(u64::MAX),
            queue_depth: AtomicU64::new(0),
            queue_wait_ms: AtomicU64::new(0),
            queue_persist_us: AtomicU64::new(0),
            queue_persisted: AtomicU64::new(0),
            cdn_cache_flags: AtomicU64::new(0),
            stall_restarts: AtomicU64::new(0),
            cdn_node_switches: AtomicU64::new(0),
            upload_part_read_us: AtomicU64::new(0),
            upload_part_auth_us: AtomicU64::new(0),
            upload_put_us: AtomicU64::new(0),
            upload_put_requests: AtomicU64::new(0),
            upload_checkpoint_us: AtomicU64::new(0),
            upload_baseline_cache: AtomicU8::new(0),
            upload_recovery_retries: AtomicU32::new(0),
            hash_ms: AtomicU64::new(0),
            publish_ms: AtomicU64::new(0),
            chunk_size: AtomicU64::new(0),
            parallel: AtomicU64::new(1),
            min_parallel: AtomicU64::new(0),
            aimd_downshifts: AtomicU64::new(0),
            size_bytes: AtomicU64::new(0),
            part_retries: AtomicU64::new(0),
            link_refreshes: AtomicU64::new(0),
            http_status: AtomicU64::new(0),
            rapid_upload: AtomicBool::new(false),
            resumed: AtomicBool::new(false),
            rate_limited,
            concurrency,
            attempts,
            meta: Mutex::new(("unknown", "init")),
            member_tier: Mutex::new("UNKNOWN".into()),
            cdn_host_class: Mutex::new(None),
            io_kind: Mutex::new(None),
            os_errno: Mutex::new(None),
            upstream_biz_code: Mutex::new(None),
            download_channel: Mutex::new(None),
            delivery_dfi: Mutex::new(None),
            fallback_reason: Mutex::new(None),
            token_ms: AtomicU64::new(0),
            http_412_count: AtomicU64::new(0),
            fast_ramp_hit: AtomicBool::new(false),
            coupon_used: AtomicBool::new(false),
            coupon_ratio_milli: AtomicU64::new(0),
        })
    }
    pub(crate) fn set_download_channel(&self, channel: &'static str) {
        if let Ok(mut g) = self.download_channel.lock() {
            *g = Some(channel);
        }
    }
    pub(crate) fn set_delivery_dfi(&self, dfi: &str) {
        if dfi.is_empty() {
            return;
        }
        if let Ok(mut g) = self.delivery_dfi.lock() {
            *g = Some(dfi.to_string());
        }
    }
    pub(crate) fn set_fallback_reason(&self, reason: &str) {
        if reason.is_empty() {
            return;
        }
        if let Ok(mut g) = self.fallback_reason.lock() {
            *g = Some(reason.to_string());
        }
    }
    pub(crate) fn set_token_ms(&self, ms: u64) {
        self.token_ms.store(ms, Ordering::Relaxed);
    }
    pub(crate) fn inc_http_412(&self) {
        self.http_412_count.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn set_fast_ramp_hit(&self, hit: bool) {
        self.fast_ramp_hit.store(hit, Ordering::Relaxed);
    }
    #[cfg(test)]
    pub(crate) fn mark_fast_ramp_hit(&self) {
        self.set_fast_ramp_hit(true);
    }
    pub(crate) fn set_coupon_used(&self, used: bool, ratio: Option<f64>) {
        self.coupon_used.store(used, Ordering::Relaxed);
        if let Some(r) = ratio.filter(|v| v.is_finite() && *v > 0.0) {
            self.coupon_ratio_milli
                .store((r * 1000.0).round() as u64, Ordering::Relaxed);
        } else if !used {
            self.coupon_ratio_milli.store(0, Ordering::Relaxed);
        }
    }
    pub(crate) fn set_member_tier(&self, tier: &str) {
        if let Ok(mut g) = self.member_tier.lock() {
            *g = tier.to_string();
        }
    }
    pub(crate) fn set_cdn_host_class(&self, host_class: &str) {
        if host_class.is_empty() {
            return;
        }
        if let Ok(mut g) = self.cdn_host_class.lock() {
            *g = Some(host_class.to_string());
        }
    }
    pub(crate) fn record_cdn_cache(&self, status: &str) {
        let bit = match status {
            "HIT" => 1,
            "MISS" => 2,
            "BYPASS" => 4,
            _ => 0,
        };
        if bit != 0 {
            self.cdn_cache_flags.fetch_or(bit, Ordering::Relaxed);
        }
    }
    pub(crate) fn inc_stall_restart(&self) {
        self.stall_restarts.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn inc_cdn_node_switch(&self) {
        self.cdn_node_switches.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn set_io_kind(&self, kind: &str) {
        if let Ok(mut g) = self.io_kind.lock() {
            *g = Some(kind.to_string());
        }
    }
    pub(crate) fn set_os_errno(&self, errno: i32) {
        if let Ok(mut g) = self.os_errno.lock() {
            *g = Some(errno);
        }
    }
    pub(crate) fn add_link_ms(&self, ms: u64) {
        self.link_ms.fetch_add(ms, Ordering::Relaxed);
    }
    pub(crate) fn add_probe_ms(&self, ms: u64) {
        self.probe_ms.fetch_add(ms, Ordering::Relaxed);
    }
    pub(crate) fn add_transfer_ms(&self, ms: u64) {
        self.transfer_ms.fetch_add(ms, Ordering::Relaxed);
    }
    pub(crate) fn add_download_request_time(&self, elapsed: std::time::Duration) {
        self.download_requests.fetch_add(1, Ordering::Relaxed);
        self.download_header_wait_us
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
    }
    pub(crate) fn add_download_read_time(&self, elapsed: std::time::Duration) {
        self.download_read_wait_us
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
    }
    pub(crate) fn add_download_write_time(&self, elapsed: std::time::Duration) {
        self.download_write_wait_us
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
    }
    pub(crate) fn add_download_hash_time(&self, elapsed: std::time::Duration) {
        self.download_hash_work_us
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
    }
    pub(crate) fn record_download_protocol(&self, version: reqwest::Version) {
        let flag = match version {
            reqwest::Version::HTTP_10 => 1,
            reqwest::Version::HTTP_11 => 2,
            reqwest::Version::HTTP_2 => 4,
            reqwest::Version::HTTP_3 => 8,
            _ => 16,
        };
        self.download_protocols.fetch_or(flag, Ordering::Relaxed);
    }
    pub(crate) fn add_download_checkpoint_time(&self, elapsed: std::time::Duration) {
        self.download_checkpoint_us
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
    }
    pub(crate) fn record_download_resume_verification(&self, ms: u64, verified_bytes: u64) {
        self.download_resume_verify_ms.store(ms, Ordering::Relaxed);
        self.download_resume_verified_bytes
            .store(verified_bytes, Ordering::Relaxed);
    }
    pub(crate) fn add_download_reserve_time(&self, elapsed: std::time::Duration) {
        self.download_reserve_us
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
    }
    pub(crate) fn observe_download_first_byte(&self) {
        self.download_first_byte_us.fetch_min(
            self.started_at.elapsed().as_micros() as u64,
            Ordering::Relaxed,
        );
    }
    pub(crate) fn add_upload_source_check_time(&self, elapsed: std::time::Duration) {
        self.upload_source_check_us
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
    }
    pub(crate) fn record_upload_baseline_time(&self, elapsed: std::time::Duration) {
        self.upload_baseline_ms
            .store(elapsed.as_millis() as u64, Ordering::Relaxed);
    }
    fn record_queue_dispatch(&self, depth: usize, wait_ms: u64) {
        self.queue_depth.store(depth as u64, Ordering::Relaxed);
        self.queue_wait_ms.store(wait_ms, Ordering::Relaxed);
    }
    fn record_queue_persistence(&self, elapsed: std::time::Duration, persisted: bool) {
        self.queue_persist_us
            .store(elapsed.as_micros() as u64, Ordering::Relaxed);
        self.queue_persisted
            .store(if persisted { 1 } else { 2 }, Ordering::Relaxed);
    }
    pub(crate) fn add_upload_part_read_time(&self, elapsed: std::time::Duration) {
        self.upload_part_read_us
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
    }
    pub(crate) fn add_upload_part_auth_time(&self, elapsed: std::time::Duration) {
        self.upload_part_auth_us
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
    }
    pub(crate) fn add_upload_put_time(&self, elapsed: std::time::Duration) {
        self.upload_put_requests.fetch_add(1, Ordering::Relaxed);
        self.upload_put_us
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
    }
    pub(crate) fn add_upload_checkpoint_time(&self, elapsed: std::time::Duration) {
        self.upload_checkpoint_us
            .fetch_add(elapsed.as_micros() as u64, Ordering::Relaxed);
    }
    pub(crate) fn set_upload_baseline_cache(&self, mode: u8) {
        self.upload_baseline_cache.store(mode, Ordering::Relaxed);
    }
    pub(crate) fn inc_upload_recovery_retries(&self) {
        self.upload_recovery_retries.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn add_download_body_metrics(
        &self,
        version: reqwest::Version,
        read_wait: std::time::Duration,
        write_wait: std::time::Duration,
        hash_work: std::time::Duration,
    ) {
        self.record_download_protocol(version);
        self.add_download_read_time(read_wait);
        self.add_download_write_time(write_wait);
        self.add_download_hash_time(hash_work);
    }
    pub(crate) fn add_publish_ms(&self, ms: u64) {
        self.publish_ms.fetch_add(ms, Ordering::Relaxed);
    }
    pub(crate) fn record_aimd_downshift(&self, next_parallel: usize) {
        self.aimd_downshifts.fetch_add(1, Ordering::Relaxed);
        let next = next_parallel as u64;
        let prev = self.min_parallel.load(Ordering::Relaxed);
        if prev == 0 || next < prev {
            self.min_parallel.store(next, Ordering::Relaxed);
        }
    }
    pub(crate) fn set_strategy(&self, s: &'static str) {
        if let Ok(mut m) = self.meta.lock() {
            m.0 = s;
        }
    }
    pub(crate) fn set_stage(&self, s: &'static str) {
        if let Ok(mut m) = self.meta.lock() {
            m.1 = s;
        }
    }
    pub(crate) fn set_size(&self, n: u64) {
        self.size_bytes.store(n, Ordering::Relaxed);
    }
    pub(crate) fn set_chunk_size(&self, n: u64) {
        self.chunk_size.store(n, Ordering::Relaxed);
    }
    pub(crate) fn set_parallel(&self, n: usize) {
        self.parallel.store(n as u64, Ordering::Relaxed);
        self.peak_parallel.fetch_max(n as u64, Ordering::Relaxed);
    }
    pub(crate) fn set_resumed(&self, v: bool) {
        self.resumed.store(v, Ordering::Relaxed);
    }
    pub(crate) fn set_rapid(&self, v: bool) {
        self.rapid_upload.store(v, Ordering::Relaxed);
    }
    pub(crate) fn add_hash_ms(&self, ms: u64) {
        self.hash_ms.fetch_add(ms, Ordering::Relaxed);
    }
    pub(crate) fn inc_retry(&self) {
        self.part_retries.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn inc_link_refresh(&self) {
        self.link_refreshes.fetch_add(1, Ordering::Relaxed);
    }
    pub(crate) fn set_http_status(&self, status: u16) {
        self.http_status.store(status as u64, Ordering::Relaxed);
    }
    pub(crate) fn add_wire_bytes(&self, n: u64) {
        if n > 0 {
            self.transferred_bytes.fetch_add(n, Ordering::Relaxed);
        }
    }
    pub(crate) fn update_peak_bps(&self, bps: u64) {
        if bps > 0 {
            self.peak_bps.fetch_max(bps, Ordering::Relaxed);
        }
    }
    pub(crate) fn to_sample(&self, kind: &str, outcome: &str, error_code: Option<&str>) -> Value {
        let dur_ms = self.started_at.elapsed().as_millis().max(1) as u64;
        let transferred = self.transferred_bytes.load(Ordering::Relaxed);
        let size = self.size_bytes.load(Ordering::Relaxed);
        let avg_bps = if transferred > 0 {
            transferred.saturating_mul(1000) / dur_ms
        } else {
            0
        };
        let peak_bps = self.peak_bps.load(Ordering::Relaxed).max(avg_bps);
        let (strategy, stage) = self
            .meta
            .lock()
            .map(|m| *m)
            .unwrap_or(("unknown", "unknown"));
        let io_kind = self.io_kind.lock().ok().and_then(|g| g.clone());
        let os_errno = self.os_errno.lock().ok().and_then(|g| *g);
        let biz_code = self.upstream_biz_code.lock().ok().and_then(|g| *g);
        let http = self.http_status.load(Ordering::Relaxed);
        let init_parallel = self.parallel.load(Ordering::Relaxed);
        let min_p = self.min_parallel.load(Ordering::Relaxed);
        let download_protocol = match self.download_protocols.load(Ordering::Relaxed) {
            0 => None,
            1 => Some("http/1.0"),
            2 => Some("http/1.1"),
            4 => Some("h2"),
            8 => Some("h3"),
            16 => Some("other"),
            _ => Some("mixed"),
        };
        let requests = self.download_requests.load(Ordering::Relaxed);
        let put_requests = self.upload_put_requests.load(Ordering::Relaxed);
        let member_tier = self
            .member_tier
            .lock()
            .map(|g| g.clone())
            .unwrap_or_else(|_| "UNKNOWN".into());
        let cdn_host_class = self.cdn_host_class.lock().ok().and_then(|g| g.clone());
        let cdn_cache_status =
            (kind == "download").then(|| match self.cdn_cache_flags.load(Ordering::Relaxed) {
                0 => "UNREPORTED",
                1 => "HIT",
                2 => "MISS",
                4 => "BYPASS",
                _ => "MIXED",
            });
        let download_channel = self.download_channel.lock().ok().and_then(|g| *g);
        let delivery_dfi = self.delivery_dfi.lock().ok().and_then(|g| g.clone());
        let fallback_reason = self.fallback_reason.lock().ok().and_then(|g| g.clone());
        let token_ms = self.token_ms.load(Ordering::Relaxed);
        let http_412_count = self.http_412_count.load(Ordering::Relaxed);
        let fast_ramp_hit = self.fast_ramp_hit.load(Ordering::Relaxed);
        let coupon_used = self.coupon_used.load(Ordering::Relaxed);
        let coupon_ratio_milli = self.coupon_ratio_milli.load(Ordering::Relaxed);
        let diag_extra = json!({
            "memberTier": member_tier,
            "cdnHostClass": (kind == "download").then_some(cdn_host_class).flatten(),
            "cdnCacheStatus": cdn_cache_status,
            "stallRestarts": (kind == "download").then(|| self.stall_restarts.load(Ordering::Relaxed)),
            "cdnNodeSwitches": (kind == "download").then(|| self.cdn_node_switches.load(Ordering::Relaxed)),
            "downloadChannel": (kind == "download").then_some(download_channel).flatten(),
            "deliveryDfi": (kind == "download").then_some(delivery_dfi).flatten(),
            "fallbackReason": (kind == "download").then_some(fallback_reason).flatten(),
            "tokenMs": (kind == "download" && token_ms > 0).then_some(token_ms),
            "http412Count": (kind == "download").then_some(http_412_count),
            "fastRampHit": (kind == "download" && download_channel == Some("fast")).then_some(fast_ramp_hit),
            "couponUsed": (kind == "download").then_some(coupon_used),
            "couponRatio": (kind == "download" && coupon_ratio_milli > 0)
                .then(|| (coupon_ratio_milli as f64) / 1000.0),
        });
        let first_byte = self.download_first_byte_us.load(Ordering::Relaxed);
        let probe_attempts = self.download_probe_attempts.load(Ordering::Relaxed);
        let resume_verify_ms = self.download_resume_verify_ms.load(Ordering::Relaxed);
        let persisted = self.queue_persisted.load(Ordering::Relaxed);
        let upload_baseline_ms = self.upload_baseline_ms.load(Ordering::Relaxed);
        let timing = json!({
            "downloadHttpVersion": download_protocol,
            "downloadReadWaitMs": download_protocol.map(|_| self.download_read_wait_us.load(Ordering::Relaxed) / 1000),
            "downloadWriteWaitMs": download_protocol.map(|_| self.download_write_wait_us.load(Ordering::Relaxed) / 1000),
            "downloadHashWorkMs": download_protocol.map(|_| self.download_hash_work_us.load(Ordering::Relaxed) / 1000),
            "downloadPeakResponses": download_protocol.map(|_| self.download_peak_responses.load(Ordering::Relaxed)),
            "downloadResponseWorkerMs": download_protocol.map(|_| self.download_response_us.load(Ordering::Relaxed) / 1000),
            "downloadRequests": (requests > 0).then_some(requests),
            "downloadHeaderWaitMs": (requests > 0).then(|| self.download_header_wait_us.load(Ordering::Relaxed) / 1000),
            "downloadProbeRetries": (probe_attempts > 0).then(|| probe_attempts - 1),
            "downloadProbeResponseMs": (probe_attempts > 0)
                .then(|| self.download_probe_response_us.load(Ordering::Relaxed) / 1000),
            "downloadCheckpointMs": download_protocol.map(|_| self.download_checkpoint_us.load(Ordering::Relaxed) / 1000),
            "downloadResumeVerifyMs": (resume_verify_ms != u64::MAX).then_some(resume_verify_ms),
            "downloadResumeVerifiedBytes": (resume_verify_ms != u64::MAX)
                .then(|| self.download_resume_verified_bytes.load(Ordering::Relaxed)),
            "downloadReserveMs": (kind == "download").then(|| self.download_reserve_us.load(Ordering::Relaxed) / 1000),
            "downloadFirstByteMs": (first_byte != u64::MAX).then_some(first_byte / 1000),
            "downloadPeakParallel": (kind == "download").then(|| self.peak_parallel.load(Ordering::Relaxed)),
            "queueDepth": self.queue_depth.load(Ordering::Relaxed),
            "queueWaitMs": self.queue_wait_ms.load(Ordering::Relaxed),
            "queuePersistMs": (persisted > 0).then(|| self.queue_persist_us.load(Ordering::Relaxed) / 1000),
            "queuePersisted": (persisted > 0).then_some(persisted == 1),
            "uploadSourceCheckMs": (kind == "upload").then(|| self.upload_source_check_us.load(Ordering::Relaxed) / 1000),
            "uploadBaselineMs": (upload_baseline_ms != u64::MAX).then_some(upload_baseline_ms),
            "uploadPartReadMs": (kind == "upload").then(|| self.upload_part_read_us.load(Ordering::Relaxed) / 1000),
            "uploadPartAuthMs": (kind == "upload").then(|| self.upload_part_auth_us.load(Ordering::Relaxed) / 1000),
            "uploadPutMs": (kind == "upload").then(|| self.upload_put_us.load(Ordering::Relaxed) / 1000),
            "uploadPutRequests": (kind == "upload").then_some(put_requests),
            "uploadCheckpointMs": (kind == "upload").then(|| self.upload_checkpoint_us.load(Ordering::Relaxed) / 1000),
            "uploadBaselineCache": (kind == "upload").then(|| self.upload_baseline_cache.load(Ordering::Relaxed)),
            "uploadRecoveryRetries": (kind == "upload").then(|| self.upload_recovery_retries.load(Ordering::Relaxed)),
        });
        let mut sample = json!({
            "ts": now() as i64,
            "kind": kind,
            "outcome": outcome,
            "sizeBytes": size,
            "transferredBytes": transferred,
            "durationMs": dur_ms,
            "linkMs": self.link_ms.load(Ordering::Relaxed),
            "probeMs": self.probe_ms.load(Ordering::Relaxed),
            "transferMs": self.transfer_ms.load(Ordering::Relaxed),
            "hashMs": self.hash_ms.load(Ordering::Relaxed),
            "publishMs": self.publish_ms.load(Ordering::Relaxed),
            "avgBps": avg_bps,
            "peakBps": peak_bps,
            "chunkSize": self.chunk_size.load(Ordering::Relaxed),
            "parallel": init_parallel,
            "minParallel": if min_p > 0 { min_p } else { init_parallel },
            "aimdDownshifts": self.aimd_downshifts.load(Ordering::Relaxed),
            "concurrency": self.concurrency,
            "strategy": strategy,
            "attempts": self.attempts,
            "partRetries": self.part_retries.load(Ordering::Relaxed),
            "linkRefreshes": self.link_refreshes.load(Ordering::Relaxed),
            "rapidUpload": self.rapid_upload.load(Ordering::Relaxed),
            "resumed": self.resumed.load(Ordering::Relaxed),
            "rateLimited": self.rate_limited,
            "errorCode": error_code,
            "bizCode": biz_code,
            "httpStatus": if (100..=599).contains(&http) { Some(http) } else { None },
            "stage": stage,
            "ioKind": io_kind,
            "osErrno": os_errno,
        });
        if let (Value::Object(sample), Value::Object(timing)) = (&mut sample, timing) {
            sample.extend(timing);
        }
        if let (Value::Object(sample), Value::Object(extra)) = (&mut sample, diag_extra) {
            sample.extend(extra);
        }
        sample
    }
}

struct Active {
    token: CancellationToken,
    done: Arc<Notify>,
    kind: String,
    is_large_upload: bool,
    is_large_download: bool,
    tel: Arc<RunTelemetry>,
}
#[derive(Clone, Default)]
struct UploadPrepState {
    prep_id: u64,
    active: bool,
    phase: &'static str,
    done_dirs: usize,
    total_dirs: usize,
    total_files: usize,
}
struct UploadPrepGuard {
    inner: Arc<Inner>,
    prep_id: u64,
}
impl Drop for UploadPrepGuard {
    fn drop(&mut self) {
        if let Ok(mut prep) = self.inner.upload_prep.lock() {
            if prep.prep_id == self.prep_id {
                *prep = UploadPrepState::default();
            }
        }
    }
}

fn task_matches_account(t: &Task, current_key: Option<&str>, current_uid: Option<&str>) -> bool {
    let Some(cur_key) = current_key else {
        return false;
    };
    t.account_key.as_deref() == Some(cur_key)
        || (current_uid.is_some() && t.account_uid.as_deref() == current_uid)
}

struct WorkerCleanupGuard {
    manager: TransferManager,
    id: String,
    done: Arc<Notify>,
}

impl Drop for WorkerCleanupGuard {
    fn drop(&mut self) {
        if let Ok(mut active) = self.manager.inner.active.lock() {
            active.remove(&self.id);
        }
        if let Ok(mut verification) = self.manager.inner.verification.lock() {
            verification.remove(&self.id);
        }
        self.done.notify_waiters();
        self.manager.notify_scheduler();
    }
}
type TelemetryObserver = Arc<dyn Fn(Value) + Send + Sync>;
pub(crate) struct Inner {
    pub core: Core,
    pub(crate) download_client: RwLock<reqwest::Client>,
    pub(crate) upload_client: RwLock<reqwest::Client>,
    pub(crate) download_scheduler: crate::host_scheduler::HostScheduler,
    network_epoch: AtomicU64,
    network_notify: Notify,
    network_monitor_started: AtomicBool,
    #[cfg(test)]
    pub(crate) download_handoff_base: Mutex<Option<String>>,
    tasks: Mutex<Vec<Task>>,
    active: Mutex<HashMap<String, Active>>,
    verification: Mutex<HashMap<String, VerificationProgress>>,
    pub(crate) controls: AsyncMutex<()>,
    disk: Mutex<()>,
    path: PathBuf,
    checkpoint_dir: PathBuf,
    persist_seq: AtomicU64,
    persisted_seq: AtomicU64,
    pending_dispatch_confirmation: Mutex<HashMap<String, u64>>,
    pending_sidecar_cleanups: Mutex<Vec<(u64, String, Option<Task>)>>,
    fresh_upload_dirs: Mutex<HashMap<(u64, String), HashSet<String>>>,
    next_prep_id: AtomicU64,
    upload_prep: Mutex<UploadPrepState>,
    started: AtomicBool,
    flusher_started: AtomicBool,
    wake: Arc<Notify>,
    flush_notify: Arc<Notify>,
    changed: Arc<Notify>,
    revision: AtomicU64,
    reset_revision: AtomicU64,
    last_progress_notify: AtomicU64,
    observer: Mutex<Option<TelemetryObserver>>,
}

#[derive(Clone, Copy)]
struct VerificationProgress {
    total: u64,
    done: u64,
    speed: u64,
    eta: i64,
}

#[derive(Clone)]
pub struct TransferManager {
    pub(crate) inner: Arc<Inner>,
    expected_generation: Option<u64>,
}

async fn cleanup_download_backend(task: &Task) -> Result<()> {
    crate::download::cleanup_download(task).await
}

/// Clear transient download state after the task-owned partial file has been
/// removed. A canceled task can then start a clean transfer when retried.
fn reset_download_checkpoint(task: &mut Task) {
    task.checkpoint = json!({});
}

impl TransferManager {
    pub fn open(core: Core) -> Result<Self> {
        let path = core.profile_dir().join("transfer-tasks.json");
        let checkpoint_dir = core.profile_dir().join("transfer-checkpoints");
        let (mut tasks, mut changed): (Vec<Task>, bool) = match std::fs::read(&path) {
            Ok(bytes) => (
                serde_json::from_slice(&bytes)
                    .map_err(|_| err("LOCAL_IO", "任务记录损坏，原文件已保留"))?,
                false,
            ),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (Vec::new(), true),
            Err(e) => return Err(io_err(e)),
        };
        let current_key = core.account_key();
        let current_uid = core.account_user_id();
        let open_ts = now();
        let mut resumable_ids = HashSet::new();
        for t in &mut tasks {
            if t.share_context.is_some() && !t.was_share {
                t.was_share = true;
                changed = true;
            }
            if t.kind == "download" && t.status != "done" && t.size == 0 && t.size_known {
                t.size_known = false;
                changed = true;
            }
            if t.share_context.is_some() {
                let expired_err = t.status == "error"
                    && (open_ts.saturating_sub(t.updated_at) > 86_400_000
                        || !task_matches_account(
                            t,
                            current_key.as_deref(),
                            current_uid.as_deref(),
                        ));
                if matches!(t.status.as_str(), "done" | "canceled") || expired_err {
                    t.share_context = None;
                    changed = true;
                }
            }
            if !matches!(t.status.as_str(), "done" | "canceled") && safe_sidecar_id(&t.id) {
                let sidecar = checkpoint_dir.join(format!("{}.json", t.id));
                if let Ok(bytes) = std::fs::read(&sidecar) {
                    if let Ok(cp) = serde_json::from_slice::<Value>(&bytes) {
                        if !cp.is_null() {
                            t.checkpoint = cp;
                        }
                    }
                }
                resumable_ids.insert(t.id.clone());
            }
            if t.status == "running" || t.status == "pending" {
                t.status = "paused".into();
                t.error = Some("应用曾中断，可继续任务".into());
                changed = true;
            }
            // Sent rates are ephemeral. Keep a valid saved queue on disk as-is
            // when only the in-memory display needs clearing.
            t.speed = 0;
            t.eta = -1;
            if t.kind == "download" && t.status == "done" {
                // A previous process may have exited after persisting `done`
                // but before removing the redundant hard-link name.
                let _ = crate::download::cleanup_download_sync(t);
            }
        }
        if let Ok(entries) = std::fs::read_dir(&checkpoint_dir) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.extension().and_then(|s| s.to_str()) == Some("json") {
                    let keep = p
                        .file_stem()
                        .and_then(|s| s.to_str())
                        .is_some_and(|stem| resumable_ids.contains(stem));
                    if !keep {
                        let _ = std::fs::remove_file(p);
                    }
                }
            }
        }
        let initial_seq = u64::from(changed);
        let download_client = crate::download::make_client(core.is_no_proxy())?;
        let upload_client = crate::upload::make_upload_client(core.is_no_proxy())?;
        let result = Self {
            expected_generation: None,
            inner: Arc::new(Inner {
                core,
                download_client: RwLock::new(download_client),
                upload_client: RwLock::new(upload_client),
                download_scheduler: crate::host_scheduler::HostScheduler::default(),
                network_epoch: AtomicU64::new(0),
                network_notify: Notify::new(),
                network_monitor_started: AtomicBool::new(false),
                #[cfg(test)]
                download_handoff_base: Mutex::new(None),
                tasks: Mutex::new(tasks),
                active: Mutex::new(HashMap::new()),
                verification: Mutex::new(HashMap::new()),
                controls: AsyncMutex::new(()),
                disk: Mutex::new(()),
                path,
                checkpoint_dir,
                persist_seq: AtomicU64::new(initial_seq),
                persisted_seq: AtomicU64::new(0),
                pending_dispatch_confirmation: Mutex::new(HashMap::new()),
                pending_sidecar_cleanups: Mutex::new(Vec::new()),
                fresh_upload_dirs: Mutex::new(HashMap::new()),
                next_prep_id: AtomicU64::new(0),
                upload_prep: Mutex::new(UploadPrepState::default()),
                started: AtomicBool::new(false),
                flusher_started: AtomicBool::new(false),
                wake: Arc::new(Notify::new()),
                flush_notify: Arc::new(Notify::new()),
                changed: Arc::new(Notify::new()),
                revision: AtomicU64::new(1),
                reset_revision: AtomicU64::new(1),
                last_progress_notify: AtomicU64::new(0),
                observer: Mutex::new(None),
            }),
        };
        if changed {
            result.persist()?;
        }
        Ok(result)
    }
    pub(crate) fn register_fresh_upload_dirs(&self, generation: u64, dirs: &HashSet<String>) {
        if dirs.is_empty() {
            return;
        }
        if let Ok(mut map) = self.inner.fresh_upload_dirs.lock() {
            map.retain(|(gen, _), _| *gen == generation);
            for fid in dirs {
                map.entry((generation, fid.clone())).or_default();
            }
        }
    }
    #[allow(dead_code)]
    pub(crate) fn claim_fresh_upload_baseline(
        &self,
        generation: u64,
        parent: &str,
        normalized_name: &str,
    ) -> bool {
        let Ok(mut map) = self.inner.fresh_upload_dirs.lock() else {
            return false;
        };
        let Some(claimed) = map.get_mut(&(generation, parent.to_owned())) else {
            return false;
        };
        claimed.insert(normalized_name.to_owned())
    }
    fn begin_upload_prep(&self) -> UploadPrepGuard {
        let prep_id = self.inner.next_prep_id.fetch_add(1, Ordering::AcqRel) + 1;
        UploadPrepGuard {
            inner: self.inner.clone(),
            prep_id,
        }
    }
    fn set_upload_prep(
        &self,
        prep_id: u64,
        active: bool,
        phase: &'static str,
        done_dirs: usize,
        total_dirs: usize,
        total_files: usize,
    ) {
        if let Ok(mut prep) = self.inner.upload_prep.lock() {
            if prep.prep_id <= prep_id {
                *prep = UploadPrepState {
                    prep_id,
                    active,
                    phase,
                    done_dirs,
                    total_dirs,
                    total_files,
                };
            }
        }
    }
    pub fn mark_active_downloads_coupon(&self, task_id: Option<&str>, ratio: f64) {
        if !ratio.is_finite() || ratio <= 0.0 {
            return;
        }
        let active = self.inner.active.lock().unwrap();
        for (id, worker) in active.iter() {
            if worker.kind == "download" && task_id.is_none_or(|tid| tid == id) {
                worker.tel.set_coupon_used(true, Some(ratio));
            }
        }
    }
    pub(crate) fn task_belongs_to_current_account(&self, task: &Task) -> bool {
        let key = self.inner.core.account_key();
        let uid = self.inner.core.account_user_id();
        task_matches_account(task, key.as_deref(), uid.as_deref())
    }
    pub fn engine_kind(&self) -> &'static str {
        "native+libquarkpan"
    }
    #[cfg(test)]
    pub(crate) fn set_download_handoff_base(&self, base: Option<String>) {
        *self.inner.download_handoff_base.lock().unwrap() = base;
    }
    pub fn set_observer(&self, observer: Arc<dyn Fn(Value) + Send + Sync>) {
        if let Ok(mut guard) = self.inner.observer.lock() {
            *guard = Some(observer);
        }
    }
    #[allow(dead_code)]
    pub(crate) fn active_large_download_count(&self) -> usize {
        self.inner
            .active
            .lock()
            .unwrap()
            .values()
            .filter(|a| a.kind == "download" && a.is_large_download)
            .count()
            .max(1)
    }
    #[allow(dead_code)]
    pub(crate) fn small_regular_download_fids(
        &self,
        exclude_fid: &str,
        limit: usize,
    ) -> Vec<String> {
        if limit == 0 {
            return Vec::new();
        }
        let account = self.inner.core.account_key();
        let account_uid = self.inner.core.account_user_id();
        let tasks = self.inner.tasks.lock().unwrap();
        let mut seen = HashSet::with_capacity(limit + 1);
        seen.insert(exclude_fid.to_owned());
        let mut out = Vec::with_capacity(limit);
        let is_eligible = |t: &Task| {
            t.kind == "download"
                && t.share_context.is_none()
                && task_matches_account(t, account.as_deref(), account_uid.as_deref())
                && t.size_known
                && t.size > 0
                && t.size <= SMALL_DOWNLOAD_CONCURRENCY_THRESHOLD_BYTES
                && t.checkpoint.as_object().is_none_or(|m| m.is_empty())
        };
        // Prioritize already-dispatched peers waiting on the batch lock, then pending head items.
        for status_target in ["running", "pending"] {
            for t in tasks
                .iter()
                .filter(|t| t.status == status_target && is_eligible(t))
            {
                if let Some(fid) = t.fid.as_deref().filter(|s| !s.is_empty()) {
                    if seen.insert(fid.to_owned()) {
                        out.push(fid.to_owned());
                        if out.len() >= limit {
                            return out;
                        }
                    }
                }
            }
        }
        out
    }
    pub(crate) fn emit_telemetry(&self, sample: Value) {
        let cb = self.inner.observer.lock().ok().and_then(|g| g.clone());
        if let Some(cb) = cb {
            cb(sample);
        }
    }
    fn start_scheduler(&self) {
        self.start_flusher();
        if self.inner.started.swap(true, Ordering::SeqCst) {
            return;
        }
        self.start_network_monitor();
        let weak = Arc::downgrade(&self.inner);
        tokio::spawn(async move {
            let mut wait_first = true;
            loop {
                let Some(inner) = weak.upgrade() else {
                    break;
                };
                let wake = inner.wake.clone();
                let notified = wake.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if wait_first {
                    wait_first = false;
                    drop(inner);
                    notified.await;
                    continue;
                }
                let manager = Self {
                    inner,
                    expected_generation: None,
                };
                manager.pump();
                drop(manager);
                notified.await;
            }
        });
    }
    fn start_network_monitor(&self) {
        if self
            .inner
            .network_monitor_started
            .swap(true, Ordering::SeqCst)
        {
            return;
        }
        let weak = Arc::downgrade(&self.inner);
        tokio::spawn(async move {
            let mut fingerprint = network_fingerprint();
            let mut wall = SystemTime::now();
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                let Some(inner) = weak.upgrade() else {
                    break;
                };
                let manager = Self {
                    inner,
                    expected_generation: None,
                };
                let next_fingerprint = network_fingerprint();
                let next_wall = SystemTime::now();
                let wall_jump = next_wall.duration_since(wall).unwrap_or_default()
                    > std::time::Duration::from_secs(15);
                if next_fingerprint != fingerprint || wall_jump {
                    manager.notify_network_changed();
                    fingerprint = next_fingerprint;
                }
                wall = next_wall;
            }
        });
    }
    pub(crate) fn download_client_snapshot(&self) -> reqwest::Client {
        self.inner
            .download_client
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
    pub(crate) fn upload_client_snapshot(&self) -> reqwest::Client {
        self.inner
            .upload_client
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
    pub(crate) fn network_epoch(&self) -> u64 {
        self.inner.network_epoch.load(Ordering::Acquire)
    }
    pub fn notify_network_changed(&self) {
        let download_client = crate::download::make_client(self.inner.core.is_no_proxy());
        let upload_client = crate::upload::make_upload_client(self.inner.core.is_no_proxy());
        if let Ok(client) = download_client {
            *self
                .inner
                .download_client
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = client;
        }
        if let Ok(client) = upload_client {
            *self
                .inner
                .upload_client
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner) = client;
        }
        // Wake consumers only after replacement clients are visible. A worker
        // that snapshots a client after observing the new epoch can therefore
        // never fall back to the pre-change connection pool.
        self.inner.network_epoch.fetch_add(1, Ordering::AcqRel);
        self.inner.network_notify.notify_waiters();
        self.inner.wake.notify_one();
    }
    pub(crate) async fn wait_for_network_retry(
        &self,
        started_epoch: u64,
        delay: std::time::Duration,
        token: &CancellationToken,
    ) -> bool {
        let notified = self.inner.network_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let changed = self.network_epoch() != started_epoch;
        let delay = if changed {
            delay.min(std::time::Duration::from_millis(80))
        } else {
            delay
        };
        tokio::select! {
            biased;
            _ = token.cancelled() => false,
            _ = tokio::time::sleep(delay) => !token.is_cancelled(),
            _ = &mut notified, if !changed => !token.is_cancelled(),
        }
    }
    pub fn notify_scheduler(&self) {
        self.inner.wake.notify_one();
    }
    pub fn notify_change(&self) {
        {
            let _tasks = self.inner.tasks.lock().unwrap();
            self.reset_view();
        }
        self.inner.changed.notify_waiters();
    }
    // Called with the tasks mutex held, so a revision and its contents are read together.
    pub(crate) fn progress_with_telemetry(
        &self,
        id: &str,
        bytes: u64,
        total: u64,
        tel: Option<&RunTelemetry>,
    ) -> Result<()> {
        let mut computed_bps = 0u64;
        {
            let mut tasks = self.inner.tasks.lock().unwrap();
            let t = tasks
                .iter_mut()
                .find(|t| t.id == id)
                .ok_or_else(|| err("NOT_FOUND", "任务不存在"))?;
            let inst = std::time::Instant::now();
            if let Some((at, old)) = t.sample {
                let elapsed_ms = inst.duration_since(at).as_millis() as u64;
                if elapsed_ms >= 250 {
                    if bytes >= old {
                        let bps =
                            bytes.saturating_sub(old).saturating_mul(1000) / elapsed_ms.max(1);
                        t.speed = bps;
                        computed_bps = bps;
                    }
                    t.sample = Some((inst, bytes));
                }
            } else {
                t.sample = Some((inst, bytes));
            }
            t.size = total;
            t.transferred = bytes;
            t.eta = if total == 0 {
                -1
            } else if t.speed > 0 {
                // `checked_div` keeps the guard and the division in one expression, which
                // is also what makes the intent obvious to a reader.
                total
                    .saturating_sub(bytes)
                    .checked_div(t.speed)
                    .unwrap_or(0) as i64
            } else {
                -1
            };
            t.updated_at = now();
            t.view_revision = self.next_revision();
        }
        if let Some(tel) = tel {
            if computed_bps > 0 {
                tel.update_peak_bps(computed_bps);
            }
        }
        let now_ms = now();
        let prev = self.inner.last_progress_notify.load(Ordering::Relaxed);
        if bytes == 0 || (total > 0 && bytes >= total) || now_ms.saturating_sub(prev) >= 80 {
            self.inner
                .last_progress_notify
                .store(now_ms, Ordering::Relaxed);
            self.inner.changed.notify_waiters();
        }
        Ok(())
    }
    pub(crate) fn set_download_phase(&self, id: &str, phase: &'static str) -> Result<()> {
        self.update(
            id,
            |task| {
                if task.kind == "download" {
                    task.phase = Some(phase.to_owned());
                }
            },
            false,
        )
    }
    pub(crate) fn set_verification_progress(
        &self,
        id: &str,
        total: u64,
        done: u64,
        speed: u64,
        eta: i64,
    ) {
        {
            // Snapshot readers lock tasks before verification. Publish both the
            // per-task revision and progress under that same lock order.
            let mut tasks = self.inner.tasks.lock().unwrap();
            let mut progress = self.inner.verification.lock().unwrap();
            progress.insert(
                id.to_owned(),
                VerificationProgress {
                    total,
                    done,
                    speed,
                    eta,
                },
            );
            if let Some(task) = tasks.iter_mut().find(|task| task.id == id) {
                task.view_revision = self.next_revision();
            }
        }
        self.inner.changed.notify_waiters();
    }
    pub(crate) fn clear_verification_progress(&self, id: &str) {
        let changed = {
            let mut tasks = self.inner.tasks.lock().unwrap();
            let mut progress = self.inner.verification.lock().unwrap();
            let changed = progress.remove(id).is_some();
            if changed {
                if let Some(task) = tasks.iter_mut().find(|task| task.id == id) {
                    task.view_revision = self.next_revision();
                }
            }
            changed
        };
        if changed {
            self.inner.changed.notify_waiters();
        }
    }
    pub(crate) fn note_download_retry(&self, id: &str) -> Result<()> {
        self.update(
            id,
            |task| {
                if task.kind == "download" {
                    task.phase = Some("retrying".into());
                    task.attempts = task.attempts.saturating_add(1);
                }
            },
            false,
        )
    }
    /// Persist per-task crash-recovery checkpoint to its own sidecar file so ongoing
    /// transfers avoid O(N^2) rewrites of the full queue file while staying crash-safe.
    pub(crate) fn checkpoint(&self, id: &str, checkpoint: Value) -> Result<()> {
        self.write_checkpoint_sidecar(id, &checkpoint)?;
        self.checkpoint_in_memory(id, checkpoint)
    }
    /// Update in-memory task checkpoint without writing a disk sidecar file.
    /// Used for small single-part uploads (<4 MiB) to eliminate per-stage atomic FS writes
    /// while keeping `t.checkpoint` (including `attributable_upload` file stamps) intact.
    pub(crate) fn checkpoint_in_memory(&self, id: &str, checkpoint: Value) -> Result<()> {
        {
            let mut tasks = self.inner.tasks.lock().unwrap();
            let t = tasks
                .iter_mut()
                .find(|t| t.id == id)
                .ok_or_else(|| err("NOT_FOUND", "任务不存在"))?;
            t.checkpoint = checkpoint;
            t.updated_at = now();
            t.view_revision = self.next_revision();
        }
        self.inner.changed.notify_waiters();
        Ok(())
    }
    fn pump(&self) {
        let settings = self.inner.core.settings();
        let account = self.inner.core.account_key();
        let account_uid = self.inner.core.account_user_id();
        let active_coupon = self.inner.core.active_coupon_info();
        let mut active = self.inner.active.lock().unwrap();
        let mut tasks = self.inner.tasks.lock().unwrap();
        let mut mutated = false;
        let mut account_changes = false;
        let mut active_uploads = active
            .values()
            .filter(|worker| worker.kind == "upload")
            .count();
        let mut active_large_uploads = active
            .values()
            .filter(|worker| worker.kind == "upload" && worker.is_large_upload)
            .count();
        let mut active_downloads = active.len() - active_uploads;
        let mut active_large_downloads = active
            .values()
            .filter(|worker| worker.kind == "download" && worker.is_large_download)
            .count();
        let queue_depth = tasks.len();
        let upload_base_limit = settings["uploadConcurrency"].as_u64().unwrap_or(2).max(1) as usize;
        let upload_small_limit = small_upload_concurrency_limit(upload_base_limit);
        let download_limit = settings["downloadConcurrency"].as_u64().unwrap_or(2).max(1) as usize;
        let download_small_limit = small_download_concurrency_limit(download_limit);
        for task in tasks.iter_mut().filter(|t| t.status == "pending") {
            if self.dispatch_awaits_confirmation(&task.id) {
                continue;
            }
            if !task_matches_account(task, account.as_deref(), account_uid.as_deref()) {
                task.status = "paused".into();
                task.error_code = Some("ACCOUNT_MISMATCH".into());
                task.error = Some("请登录创建此任务的账号后继续；旧版未绑定任务请重新创建".into());
                task.view_revision = self.next_revision();
                mutated = true;
                account_changes = true;
                continue;
            }
            if task.account_key != account {
                task.account_key = account.clone();
                if task.account_uid.is_none() {
                    task.account_uid = account_uid.clone();
                }
                account_changes = true;
            }
            if active.contains_key(&task.id) {
                continue;
            }
            let (limit, is_large_upload, is_large_download) = if task.kind == "upload" {
                let is_large = task.size > SMALL_UPLOAD_CONCURRENCY_THRESHOLD_BYTES;
                if active_uploads >= upload_small_limit
                    || (is_large && active_large_uploads >= upload_base_limit)
                {
                    continue;
                }
                active_uploads += 1;
                if is_large {
                    active_large_uploads += 1;
                }
                (upload_base_limit, is_large, false)
            } else {
                let is_large =
                    !task.size_known || task.size > SMALL_DOWNLOAD_CONCURRENCY_THRESHOLD_BYTES;
                if active_downloads >= download_small_limit
                    || (is_large && active_large_downloads >= download_limit)
                {
                    continue;
                }
                active_downloads += 1;
                if is_large {
                    active_large_downloads += 1;
                }
                (download_limit, false, is_large)
            };
            let dispatch_at = now();
            let wait_ms = dispatch_at.saturating_sub(task.updated_at);
            task.status = "running".into();
            task.updated_at = dispatch_at;
            task.persistence_warning = false;
            task.error = None;
            task.error_code = None;
            task.phase = None;
            task.attempts += 1;
            task.sample = None;
            task.view_revision = self.next_revision();
            mutated = true;
            let token = CancellationToken::new();
            let done = Arc::new(Notify::new());
            let tel = RunTelemetry::new(
                task.attempts,
                limit.min(u16::MAX as usize) as u16,
                task.rate_limit_bps > 0,
            );
            tel.set_member_tier(&self.inner.core.member_tier());
            tel.record_queue_dispatch(queue_depth, wait_ms);
            if task.kind == "download" {
                if let Some((ratio, target_task_id)) = &active_coupon {
                    if target_task_id.as_deref().is_none_or(|tid| tid == task.id) {
                        tel.set_coupon_used(true, Some(*ratio));
                    }
                }
            }
            active.insert(
                task.id.clone(),
                Active {
                    token: token.clone(),
                    done: done.clone(),
                    kind: task.kind.clone(),
                    is_large_upload,
                    is_large_download,
                    tel: tel.clone(),
                },
            );
            let manager = Self {
                inner: self.inner.clone(),
                expected_generation: Some(self.inner.core.session_generation()),
            };
            let id = task.id.clone();
            let kind = task.kind.clone();
            tokio::spawn(async move {
                let _worker_guard = WorkerCleanupGuard {
                    manager: manager.clone(),
                    id: id.clone(),
                    done,
                };
                let result = if kind == "upload" {
                    crate::upload::run_upload(&manager, &id, &token, &tel).await
                } else {
                    crate::download::run_download(&manager, &id, &token, &tel).await
                };
                let state_for_disk = manager.clone();
                let task_to_save = id.clone();
                let timing = tel.clone();
                let outcome = tokio::task::spawn_blocking(move || {
                    let manager = state_for_disk;
                    let id = task_to_save;
                    let tel = timing;
                    let started = std::time::Instant::now();
                    let mut outcome_opt: Option<(&'static str, Option<String>)> = None;
                    let disk_full_download = matches!(
                        &result,
                        Err(e) if e.io_kind.as_deref() == Some("StorageFull")
                    );
                    let quota_full = matches!(&result, Err(e) if e.code == "NO_SPACE");
                    let mut blocked = None;
                    let saved_seq = manager.update_returning_seq(&id, |t| {
                        if t.status == "running"
                            && ((t.kind == "download" && disk_full_download)
                                || (t.kind == "upload" && quota_full))
                        {
                            blocked = Some((t.kind.clone(), t.account_key.clone()));
                        }
                        match &result {
                            Ok(()) => {
                                // Even if pause raced right after final publication, never lose a completed transfer.
                                if t.status == "running" || t.status == "paused" {
                                    t.status = "done".into();
                                    t.transferred = t.size;
                                    t.eta = 0;
                                    t.checkpoint =
                                        compact_completed_checkpoint(&t.kind, &t.checkpoint);
                                    t.share_context = None;
                                    t.self_delivery = None;
                                    t.phase = None;
                                    outcome_opt = Some(("done", None));
                                } else if t.status == "done" {
                                    t.checkpoint =
                                        compact_completed_checkpoint(&t.kind, &t.checkpoint);
                                    t.share_context = None;
                                    t.self_delivery = None;
                                    t.phase = None;
                                    outcome_opt = Some(("done", None));
                                }
                            }
                            Err(e) => {
                                if let Some(st) = e.http_status {
                                    tel.set_http_status(st);
                                }
                                if let Some(ref ik) = e.io_kind {
                                    tel.set_io_kind(ik);
                                }
                                if let Some(eno) = e.os_errno {
                                    tel.set_os_errno(eno);
                                }
                                if let Some(code) = e.biz_code.filter(|&code| {
                                    (-1_000_000_000..=1_000_000_000).contains(&code)
                                }) {
                                    if let Ok(mut value) = tel.upstream_biz_code.lock() {
                                        *value = Some(code);
                                    }
                                }
                                if t.status == "running" {
                                    t.status = "error".into();
                                    t.error = Some(e.message.clone());
                                    t.error_code = Some(e.code.clone());
                                    t.phase = None;
                                    if matches!(
                                        e.code.as_str(),
                                        "SHARE_EXPIRED"
                                            | "SHARE_ILLEGAL"
                                            | "SHARE_NOT_FOUND"
                                            | "SHARE_FORBIDDEN"
                                            | "SHARE_STOKEN_EXPIRED"
                                            | "SHARE_READER_LIMIT"
                                    ) {
                                        t.share_context = None;
                                    }
                                    outcome_opt = Some(("error", Some(e.code.clone())));
                                } else if t.status == "canceled" {
                                    outcome_opt = Some(("canceled", None));
                                }
                            }
                        }
                        t.speed = 0;
                    });
                    if let Some((kind, account)) = blocked {
                        manager.pause_pending_for_capacity(&kind, account.as_deref());
                    }
                    let has_more_work = {
                        let active_cnt = manager.inner.active.lock().unwrap().len();
                        let pending_cnt = manager
                            .inner
                            .tasks
                            .lock()
                            .unwrap()
                            .iter()
                            .filter(|t| t.status == "pending")
                            .count();
                        active_cnt > 1 || pending_cnt > 0
                    };
                    let terminal = matches!(outcome_opt, Some(("done", _)));
                    if let Ok(seq) = saved_seq {
                        if terminal {
                            let finished_task = manager.task(&id).ok();
                            manager
                                .inner
                                .pending_sidecar_cleanups
                                .lock()
                                .unwrap()
                                .push((seq, id.clone(), finished_task));
                        }
                        if has_more_work {
                            manager.inner.flush_notify.notify_one();
                            tel.record_queue_persistence(started.elapsed(), true);
                        } else {
                            let mut persisted = manager.flush_dirty_sync().is_ok();
                            if !persisted && outcome_opt.is_some() {
                                for delay in [20, 80] {
                                    std::thread::sleep(std::time::Duration::from_millis(delay));
                                    persisted = manager.flush_dirty_sync().is_ok();
                                    if persisted {
                                        break;
                                    }
                                }
                                if !persisted {
                                    let _ = manager.update(
                                        &id,
                                        |task| task.persistence_warning = true,
                                        false,
                                    );
                                }
                            }
                            tel.record_queue_persistence(started.elapsed(), persisted);
                        }
                    } else {
                        tel.record_queue_persistence(started.elapsed(), false);
                    }
                    outcome_opt
                })
                .await
                .ok()
                .flatten();
                if let Some((outcome, err_code)) = outcome {
                    let sample = tel.to_sample(&kind, outcome, err_code.as_deref());
                    manager.emit_telemetry(sample);
                }
            });
        }
        drop(tasks);
        drop(active);
        // Both pending and running recover paused on restart. Engine checkpoints
        // independently persist before taking ownership of any remote/local file.
        if account_changes {
            self.mark_dirty();
            self.inner.flush_notify.notify_one();
        }
        if mutated {
            self.inner.changed.notify_waiters();
        }
    }
    pub async fn call(&self, method: &str, params: Value) -> Result<Value> {
        self.start_scheduler();
        match method {
            "transfer.flush" => {
                self.flush_pending().await?;
                Ok(json!({ "ok": true }))
            }
            "transfer.list" => Ok(self.snapshot()),
            "transfer.sync" => Ok(self.snapshot_since(params["after"].as_u64())),
            "transfer.activity" => Ok(self.activity()),
            "transfer.upload" | "transfer.download" => {
                let expected_gen = match params.get("_expectedSessionGeneration") {
                    Some(value) => value
                        .as_u64()
                        .ok_or_else(|| err("INVALID_ARG", "账号会话参数无效"))?,
                    None => self.inner.core.session_generation(),
                };
                self.inner.core.ensure_session(expected_gen)?;
                if self.inner.core.account_key().is_none()
                    && !self.inner.core.cookie_header().is_empty()
                {
                    self.inner
                        .core
                        .call("auth.getUserInfo", Value::Null)
                        .await?;
                }
                let account_key = self
                    .inner
                    .core
                    .account_key()
                    .ok_or_else(|| err("NEED_LOGIN", "请先登录并验证账号，再创建传输任务"))?;
                let account_uid = self.inner.core.account_user_id();
                self.inner.core.ensure_session(expected_gen)?;
                let upload = method == "transfer.upload";
                let key = if upload { "localPaths" } else { "fids" };
                let items = params[key]
                    .as_array()
                    .ok_or_else(|| err("INVALID_ARG", "缺少传输文件列表"))?;
                let settings = self.inner.core.settings();
                let default_dl_dir = settings["downloadDir"].as_str().unwrap_or("").to_string();
                let rate_limit = params["rateLimitBps"]
                    .as_u64()
                    .map(|v| {
                        if v == 0 {
                            0
                        } else {
                            v.clamp(16 * 1024, 1_099_511_627_776)
                        }
                    })
                    .unwrap_or(0);
                let detailed = params["detailed"].as_bool() == Some(true);
                let merge_duplicate_root_dirs =
                    params["mergeDuplicateRootDirs"].as_bool() == Some(true);

                let mut streamed_ids: Vec<String> = Vec::new();
                let mut additions = Vec::new();
                let mut created_dirs = 0_usize;
                let mut total_dirs = 0_usize;
                let mut skipped_count = 0_usize;
                let mut skipped_breakdown = json!({
                    "symlinks": 0,
                    "unreadable": 0,
                    "special": 0,
                });
                let mut skipped_items: Vec<Value> = Vec::new();
                let mut base_pdir_fid = String::new();

                if upload {
                    let mut raw_paths = Vec::with_capacity(items.len());
                    for item in items {
                        let value = item
                            .as_str()
                            .filter(|s| !s.is_empty())
                            .ok_or_else(|| err("INVALID_ARG", "文件参数无效"))?;
                        raw_paths.push(value.to_owned());
                    }
                    let prep_guard = self.begin_upload_prep();
                    let prep_id = prep_guard.prep_id;
                    self.set_upload_prep(prep_id, true, "scanning", 0, 0, 0);
                    let scan_mgr = self.clone();
                    let scan_core = self.inner.core.clone();
                    let plan = tokio::task::spawn_blocking(move || {
                        expand_upload_sources_with_options(
                            &raw_paths,
                            merge_duplicate_root_dirs,
                            || scan_core.ensure_session(expected_gen),
                            |dirs, files| {
                                scan_mgr.set_upload_prep(prep_id, true, "scanning", 0, dirs, files);
                            },
                        )
                    })
                    .await
                    .map_err(|e| err("LOCAL_IO", format!("扫描本地上传目录失败：{e}")))??;
                    total_dirs = plan.dirs_to_ensure.len();
                    let total_files = plan.files.len();
                    skipped_count = plan.skipped_count;
                    skipped_breakdown = json!({
                        "symlinks": plan.skipped_symlinks,
                        "unreadable": plan.skipped_unreadable,
                        "special": plan.skipped_special,
                    });
                    skipped_items = plan.skipped_samples;
                    self.set_upload_prep(prep_id, true, "mkdir", 0, total_dirs, total_files);

                    let mut files_by_dir: HashMap<Vec<String>, Vec<UploadItem>> = HashMap::new();
                    for entry in plan.files {
                        files_by_dir
                            .entry(entry.rel_dir.clone())
                            .or_default()
                            .push(entry);
                    }

                    let make_upload_task =
                        |entry: UploadItem, target_fid: String, ids_out: &mut Vec<String>| {
                            let ts = now();
                            let id = Uuid::new_v4().to_string();
                            let name = Path::new(&entry.local_path)
                                .file_name()
                                .unwrap_or_default()
                                .to_string_lossy()
                                .into_owned();
                            ids_out.push(id.clone());
                            Task {
                                id,
                                kind: "upload".into(),
                                name,
                                size: entry.size,
                                size_known: true,
                                transferred: 0,
                                status: "pending".into(),
                                attempts: 0,
                                created_at: ts,
                                updated_at: ts,
                                local_path: Some(entry.local_path),
                                local_dir: None,
                                fid: None,
                                pdir_fid: Some(target_fid),
                                error: None,
                                error_code: None,
                                speed: 0,
                                eta: -1,
                                checkpoint: json!({}),
                                account_key: Some(account_key.clone()),
                                account_uid: account_uid.clone(),
                                rate_limit_bps: rate_limit,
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
                            }
                        };

                    base_pdir_fid = params["pdirFid"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .unwrap_or("0")
                        .to_owned();

                    if let Some(root_files) = files_by_dir.remove(&Vec::new()) {
                        let mut batch = Vec::with_capacity(root_files.len());
                        for entry in root_files {
                            batch.push(make_upload_task(
                                entry,
                                base_pdir_fid.clone(),
                                &mut streamed_ids,
                            ));
                        }
                        self.commit_tasks_checked(expected_gen, &account_key, &mut batch)
                            .await?;
                    }

                    let core = self.inner.core.clone();
                    let prep_mgr = self.clone();
                    let partial_created = std::sync::atomic::AtomicUsize::new(0);
                    let files_by_dir_cell = tokio::sync::Mutex::new(files_by_dir);
                    let streamed_ids_cell = tokio::sync::Mutex::new(streamed_ids);
                    let dir_res = ensure_cloud_upload_dirs(
                        &base_pdir_fid,
                        &plan.dirs_to_ensure,
                        || core.ensure_session(expected_gen),
                        |m, p| {
                            let core = core.clone();
                            async move { core.call(m, p).await }
                        },
                        |done_dirs, total_dirs| {
                            prep_mgr.set_upload_prep(
                                prep_id,
                                true,
                                "mkdir",
                                done_dirs,
                                total_dirs,
                                total_files,
                            );
                        },
                        |level_resolved| {
                            let prep_mgr = prep_mgr.clone();
                            let account_key = account_key.clone();
                            let files_by_dir_cell = &files_by_dir_cell;
                            let streamed_ids_cell = &streamed_ids_cell;
                            let partial_created = &partial_created;
                            async move {
                                let fresh: HashSet<String> = level_resolved
                                    .iter()
                                    .filter(|(_, _, is_fresh)| *is_fresh)
                                    .map(|(_, fid, _)| fid.clone())
                                    .collect();
                                if !fresh.is_empty() {
                                    partial_created.fetch_add(fresh.len(), Ordering::Relaxed);
                                }
                                prep_mgr.register_fresh_upload_dirs(expected_gen, &fresh);

                                let mut level_batch = Vec::new();
                                {
                                    let mut map = files_by_dir_cell.lock().await;
                                    let mut ids_out = streamed_ids_cell.lock().await;
                                    for (rel_dir, target_fid, _) in level_resolved {
                                        if let Some(dir_files) = map.remove(&rel_dir) {
                                            for entry in dir_files {
                                                level_batch.push(make_upload_task(
                                                    entry,
                                                    target_fid.clone(),
                                                    &mut ids_out,
                                                ));
                                            }
                                        }
                                    }
                                }
                                prep_mgr
                                    .commit_tasks_checked(
                                        expected_gen,
                                        &account_key,
                                        &mut level_batch,
                                    )
                                    .await
                            }
                        },
                    )
                    .await;
                    let mut files_by_dir = files_by_dir_cell.into_inner();
                    streamed_ids = streamed_ids_cell.into_inner();
                    let dir_resolution = match dir_res {
                        Ok(res) => res,
                        Err(e) => {
                            if !streamed_ids.is_empty() {
                                let remaining_files: usize =
                                    files_by_dir.values().map(Vec::len).sum();
                                let partial_dirs = partial_created.load(Ordering::Relaxed);
                                if detailed {
                                    return Ok(json!({
                                        "taskIds": streamed_ids,
                                        "createdDirs": partial_dirs,
                                        "reusedDirs": total_dirs.saturating_sub(partial_dirs),
                                        "totalDirs": total_dirs,
                                        "pdirFid": base_pdir_fid,
                                        "fileCount": streamed_ids.len(),
                                        "skippedCount": skipped_count,
                                        "skippedBreakdown": skipped_breakdown,
                                        "skippedItems": skipped_items,
                                        "partial": true,
                                        "failedCount": remaining_files,
                                        "error": { "code": e.code, "message": e.message },
                                    }));
                                }
                                return Err(Error::new(
                                    &e.code,
                                    format!(
                                        "{}（已有 {} 个文件加入上传队列）",
                                        e.message,
                                        streamed_ids.len()
                                    ),
                                ));
                            }
                            return Err(e);
                        }
                    };
                    created_dirs = dir_resolution.created_dirs;

                    for (rel_dir, remaining_files) in files_by_dir.drain() {
                        let target_fid = dir_resolution
                            .resolved
                            .get(&rel_dir)
                            .cloned()
                            .unwrap_or_else(|| base_pdir_fid.clone());
                        for entry in remaining_files {
                            additions.push(make_upload_task(
                                entry,
                                target_fid.clone(),
                                &mut streamed_ids,
                            ));
                        }
                    }
                } else {
                    if params.get("share").is_some_and(Value::is_object) {
                        return Err(err(
                            "SHARE_DIRECT_UNSUPPORTED",
                            "分享直下已移除，请先转存到网盘后再下载",
                        ));
                    }
                    for (index, item) in items.iter().enumerate() {
                        let value = item
                            .as_str()
                            .filter(|s| !s.is_empty())
                            .ok_or_else(|| err("INVALID_ARG", "文件参数无效"))?;
                        let ts = now();
                        let id = Uuid::new_v4().to_string();
                        let base_local_dir = params["localDir"]
                            .as_str()
                            .filter(|s| !s.is_empty())
                            .unwrap_or(default_dl_dir.as_str())
                            .to_string();
                        if !Path::new(&base_local_dir).is_absolute() {
                            return Err(err("INVALID_ARG", "请选择下载目录"));
                        }
                        let local_dir = {
                            let rel_entry = &params["relDirs"][index];
                            let segments: Vec<String> = if let Some(arr) = rel_entry.as_array() {
                                arr.iter()
                                    .filter_map(|v| v.as_str())
                                    .map(|s| s.to_owned())
                                    .collect()
                            } else if let Some(s) = rel_entry.as_str() {
                                s.split(['/', '\\'])
                                    .filter(|part| !part.trim().is_empty())
                                    .map(|part| part.to_owned())
                                    .collect()
                            } else {
                                Vec::new()
                            };
                            if segments.is_empty() {
                                base_local_dir
                            } else {
                                crate::protocol::join_safe_rel_dir(
                                    Path::new(&base_local_dir),
                                    &segments,
                                )?
                                .to_string_lossy()
                                .into_owned()
                            }
                        };
                        let name = crate::protocol::safe_name(
                            params["names"][index].as_str().unwrap_or(value),
                        );
                        let seeded_size_opt = params["sizes"].get(index).and_then(Value::as_u64);
                        let explicit_known =
                            params["sizeKnowns"].get(index).and_then(Value::as_bool);
                        let seeded_size = seeded_size_opt.unwrap_or(0);
                        let size_known = match explicit_known {
                            Some(known) => known && seeded_size_opt.is_some(),
                            None => seeded_size_opt.is_some_and(|s| s > 0),
                        };
                        additions.push(Task {
                            id,
                            kind: "download".into(),
                            name,
                            size: seeded_size,
                            size_known,
                            transferred: 0,
                            status: "pending".into(),
                            attempts: 0,
                            created_at: ts,
                            updated_at: ts,
                            local_path: None,
                            local_dir: Some(local_dir),
                            fid: Some(value.into()),
                            pdir_fid: None,
                            error: None,
                            error_code: None,
                            speed: 0,
                            eta: -1,
                            checkpoint: json!({}),
                            account_key: Some(account_key.clone()),
                            account_uid: account_uid.clone(),
                            rate_limit_bps: rate_limit,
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
                    }
                }
                let ids: Vec<_> = if upload {
                    streamed_ids
                } else {
                    additions.iter().map(|t| t.id.clone()).collect()
                };
                self.commit_tasks_checked(expected_gen, &account_key, &mut additions)
                    .await?;
                if upload && detailed {
                    Ok(json!({
                        "taskIds": ids,
                        "createdDirs": created_dirs,
                        "reusedDirs": total_dirs.saturating_sub(created_dirs),
                        "totalDirs": total_dirs,
                        "pdirFid": base_pdir_fid,
                        "fileCount": ids.len(),
                        "skippedCount": skipped_count,
                        "skippedBreakdown": skipped_breakdown,
                        "skippedItems": skipped_items,
                    }))
                } else {
                    Ok(json!(ids))
                }
            }
            "transfer.saveShare" => {
                let id = param_id(&params)?;
                let to_pdir_fid = params["toPdirFid"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("0")
                    .to_owned();
                self.check_session()?;
                let t = self.task(&id)?;
                if !self.task_belongs_to_current_account(&t) {
                    return Err(err("ACCOUNT_MISMATCH", "请登录创建此任务的账号后继续"));
                }
                let sc = t.share_context.clone().ok_or_else(|| {
                    err(
                        "SHARE_EXPIRED",
                        "当前任务缺少分享转存凭证，请重新导入分享链接",
                    )
                })?;
                let fid = t
                    .fid
                    .clone()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| err("INVALID_ARG", "分享文件标识无效"))?;
                let saved = self
                    .inner
                    .core
                    .call(
                        "share.save",
                        json!({
                            "pwdId": sc.pwd_id,
                            "stoken": sc.stoken,
                            "fidList": [fid],
                            "fidTokenList": [sc.share_fid_token],
                            "toPdirFid": to_pdir_fid,
                            "pdirSaveAll": false,
                        }),
                    )
                    .await?;
                Ok(json!({
                    "saved": true,
                    "toPdirFid": to_pdir_fid,
                    "taskId": saved.get("taskId").cloned().unwrap_or(Value::Null),
                    "done": saved.get("done").and_then(Value::as_bool).unwrap_or(false),
                }))
            }
            "transfer.pause" | "transfer.cancel" => {
                let id = param_id(&params)?;
                self.stop_task(&id, method == "transfer.cancel").await?;
                Ok(Value::Null)
            }
            "transfer.resume" | "transfer.retry" => {
                let id = param_id(&params)?;
                self.requeue_task(
                    &id,
                    method == "transfer.retry",
                    params["rateLimitBps"].as_u64(),
                )
                .await?;
                Ok(Value::Null)
            }
            "transfer.pauseAll" => {
                self.pause_all().await?;
                Ok(Value::Null)
            }
            "transfer.resumeAll" => {
                let (count, skipped) = self.requeue_batch("paused").await?;
                Ok(json!({ "resumed": count, "skippedAccountMismatch": skipped }))
            }
            "transfer.retryFailed" => {
                let (count, skipped) = self.requeue_batch("error").await?;
                Ok(json!({ "retried": count, "skippedAccountMismatch": skipped }))
            }
            "transfer.clear" => Ok(self.remove_records(&params, false).await?.report()),
            "transfer.remove" => Ok(self.remove_records(&params, true).await?.report()),
            _ => Err(err("INVALID_ARG", "未知的传输命令")),
        }
    }

    /// Persist non-resumable removal intent before cleaning task-owned partials,
    /// then commit queue removal only after the required cleanup succeeds.
    pub async fn remove_records(
        &self,
        params: &Value,
        include_paused: bool,
    ) -> Result<RemovedTransfers> {
        let all_finished = params["allFinished"].as_bool() == Some(true) && !include_paused;
        let requested: HashSet<String> = if all_finished {
            HashSet::new()
        } else {
            params
                .as_array()
                .or_else(|| params["ids"].as_array())
                .ok_or_else(|| err("INVALID_ARG", "缺少任务列表"))?
                .iter()
                .map(|id| {
                    id.as_str()
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned)
                        .ok_or_else(|| err("INVALID_ARG", "任务标识无效"))
                })
                .collect::<Result<_>>()?
        };
        let stopping_ids: Vec<_> = {
            let _control = self.inner.controls.lock().await;
            let active = self.inner.active.lock().unwrap();
            let tasks = self.inner.tasks.lock().unwrap();
            tasks
                .iter()
                .filter(|t| {
                    eligible_task(t, &requested, all_finished, include_paused)
                        && active.contains_key(&t.id)
                })
                .map(|task| task.id.clone())
                .collect()
        };
        futures_util::future::join_all(stopping_ids.iter().map(|id| self.wait_stop(id))).await;
        let _control = self.inner.controls.lock().await;

        // Record removal intent durably before touching resumable bytes. A
        // failed cleanup or queue write can then leave a visible task that can
        // never be resumed, while a successful retry remains idempotent.
        let cleanup_ids: HashSet<String> = {
            let active = self.inner.active.lock().unwrap();
            let tasks = self.inner.tasks.lock().unwrap();
            tasks
                .iter()
                .filter(|task| {
                    !active.contains_key(&task.id)
                        && eligible_task(task, &requested, all_finished, include_paused)
                        && task.kind == "download"
                        && task.status != "done"
                })
                .map(|task| task.id.clone())
                .collect()
        };
        if !cleanup_ids.is_empty() {
            let manager = self.clone();
            tokio::task::spawn_blocking(move || {
                let _disk = manager.inner.disk.lock().unwrap();
                let active = manager.inner.active.lock().unwrap();
                let mut tasks = manager.inner.tasks.lock().unwrap();
                let mut candidate = tasks.clone();
                let mut changed = HashSet::new();
                for task in &mut candidate {
                    if !active.contains_key(&task.id) && cleanup_ids.contains(&task.id) {
                        if !task.removal_cleanup_pending {
                            changed.insert(task.id.clone());
                        }
                        task.removal_cleanup_pending = true;
                    }
                }
                // Always install the current marker state before cleanup.
                // A previous PERSIST_REPLACED_UNCERTAIN result can leave the
                // marker visible in memory (and perhaps on disk) without a
                // durable persistence sequence. Reusing that boolean to skip
                // this write would let the next remove call delete the partial
                // without ever confirming the non-resumable intent.
                let seq = manager.mark_dirty();
                if let Err(error) = atomic_json(&manager.inner.path, &candidate) {
                    if error.code == "PERSIST_REPLACED_UNCERTAIN" {
                        // The rename already installed the removal marker in
                        // the queue file. Keep the matching in-memory intent so
                        // a later resume cannot race ahead of the next reopen.
                        *tasks = candidate;
                    }
                    return Err(error);
                }
                manager.mark_persisted(seq);
                *tasks = candidate;
                for task in tasks.iter_mut() {
                    if changed.contains(task.id.as_str()) {
                        task.view_revision = manager.next_revision();
                    }
                }
                manager.inner.changed.notify_waiters();
                Ok(())
            })
            .await
            .map_err(|_| err("LOCAL_IO", "无法保存待移除任务状态"))??;
        }

        // Cleanup only tasks whose non-resumable intent is durable. If cleanup
        // fails, the task and marker remain for a later removal attempt.
        let cleanup_candidates: Vec<Task> = {
            let active = self.inner.active.lock().unwrap();
            let tasks = self.inner.tasks.lock().unwrap();
            tasks
                .iter()
                .filter(|task| {
                    !active.contains_key(&task.id)
                        && eligible_task(task, &requested, all_finished, include_paused)
                        && task.kind == "download"
                        && (task.status == "done" || task.removal_cleanup_pending)
                })
                .cloned()
                .collect()
        };
        let mut cleanup_blocked = HashSet::new();
        let mut cleanup_succeeded = HashSet::new();
        for task in cleanup_candidates {
            if cleanup_download_backend(&task).await.is_ok() {
                cleanup_succeeded.insert(task.id);
            } else {
                cleanup_blocked.insert(task.id);
            }
        }

        let manager = self.clone();
        let requested_count = requested.len();
        let cleanup_blocked_for_remove = cleanup_blocked.clone();
        let cleanup_succeeded_for_remove = cleanup_succeeded.clone();
        let (removed, unreferenced_uploads) = tokio::task::spawn_blocking(move || {
            let _disk = manager.inner.disk.lock().unwrap();
            let active = manager.inner.active.lock().unwrap();
            let mut tasks = manager.inner.tasks.lock().unwrap();
            let remove = |task: &Task| {
                !active.contains_key(&task.id)
                    && !cleanup_blocked_for_remove.contains(&task.id)
                    && eligible_task(task, &requested, all_finished, include_paused)
                    && (task.kind != "download"
                        || task.status == "done"
                        || (task.removal_cleanup_pending
                            && cleanup_succeeded_for_remove.contains(&task.id)))
            };
            let mut removed = Vec::new();
            let remaining: Vec<_> = tasks
                .iter()
                .filter(|t| {
                    if remove(t) {
                        removed.push((*t).clone());
                        false
                    } else {
                        true
                    }
                })
                .collect();
            if removed.is_empty() {
                return Ok::<_, Error>((removed, Vec::new()));
            }
            let retained_paths: HashSet<_> = remaining
                .iter()
                .filter_map(|t| t.local_path.as_deref())
                .collect();
            let unreferenced_uploads = removed
                .iter()
                .filter(|t| t.kind == "upload")
                .filter_map(|t| t.local_path.as_deref())
                .filter(|path| !retained_paths.contains(path))
                .map(str::to_owned)
                .collect();
            let seq = manager.mark_dirty();
            atomic_json(&manager.inner.path, &remaining)?;
            manager.mark_persisted(seq);
            tasks.retain(|t| !remove(t));
            manager.reset_view();
            manager.inner.changed.notify_waiters();
            Ok((removed, unreferenced_uploads))
        })
        .await
        .map_err(|_| err("LOCAL_IO", "无法保存任务列表"))??;

        for task in &removed {
            self.remove_checkpoint_sidecar(&task.id);
        }
        Ok(RemovedTransfers {
            removed: removed.len(),
            skipped: requested_count.saturating_sub(removed.len()),
            cleanup_failed: cleanup_blocked.len(),
            unreferenced_uploads,
        })
    }
}
pub struct RemovedTransfers {
    removed: usize,
    skipped: usize,
    pub cleanup_failed: usize,
    pub unreferenced_uploads: Vec<String>,
}
impl RemovedTransfers {
    pub fn report(&self) -> Value {
        json!({ "removed": self.removed, "skipped": self.skipped, "cleanupFailed": self.cleanup_failed })
    }
}

fn checkpoint_u128(v: &Value) -> Option<u128> {
    v.as_u64()
        .map(u128::from)
        .or_else(|| serde_json::from_value::<u128>(v.clone()).ok())
}
pub(crate) fn file_stamp_from_file(file: &std::fs::File) -> Option<(u64, u128, Option<String>)> {
    let metadata = file.metadata().ok()?;
    if !metadata.is_file() {
        return None;
    }
    let modified = metadata
        .modified()
        .ok()?
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    #[cfg(unix)]
    let identity = {
        use std::os::unix::fs::MetadataExt;
        Some(format!("{}:{}", metadata.dev(), metadata.ino()))
    };
    #[cfg(windows)]
    let identity = winapi_util::file::information(file)
        .ok()
        .map(|info| format!("win:{}:{}", info.volume_serial_number(), info.file_index()));
    #[cfg(not(unix))]
    #[cfg(not(windows))]
    let identity = None;
    Some((metadata.len(), modified, identity))
}
pub(crate) fn current_file_stamp(path: &str) -> Option<(u64, u128, Option<String>)> {
    file_stamp_from_file(&std::fs::File::open(path).ok()?)
}
pub(crate) fn is_upload_checkpoint_fresh(
    task: &Task,
    current: Option<&(u64, u128, Option<String>)>,
) -> bool {
    if task.error_code.as_deref() == Some("CONFLICT") {
        return false;
    }
    let has_stamp = task.checkpoint.get("size").is_some()
        || task.checkpoint.get("modified").is_some()
        || task.checkpoint.get("identity").is_some();
    if !has_stamp {
        return true;
    }
    let Some((size, modified, identity)) = current else {
        return false;
    };
    let size_ok = task.checkpoint["size"].as_u64() == Some(*size);
    let modified_ok = checkpoint_u128(&task.checkpoint["modified"]) == Some(*modified);
    let identity_ok = task
        .checkpoint
        .get("identity")
        .and_then(Value::as_str)
        .is_none_or(|saved| identity.as_deref() == Some(saved));
    size_ok && modified_ok && identity_ok
}
#[cfg(test)]
pub(crate) fn fixture(dir: &Path) -> (TransferManager, String) {
    let core = Core::open_no_proxy(dir.join("profile")).unwrap();
    // Synthetic local-only cookies must never be sent to the loopback download host.
    core.replace_cookies(json!([{"name":"fixture","value":"synthetic","domain":"quark.cn"}]))
        .unwrap();
    let m = TransferManager::open(core).unwrap();
    let id = Uuid::new_v4().to_string();
    let task: Task = serde_json::from_value(json!({
        "id":id,"kind":"download","name":"fixture.bin","size":0,"transferred":0,
        "status":"paused","attempts":0,"createdAt":now(),"updatedAt":now(),
        "localDir":dir.to_string_lossy(),"checkpoint":{}
    }))
    .unwrap();
    m.inner.tasks.lock().unwrap().push(task);
    m.persist().unwrap();
    (m, id)
}

#[cfg(test)]
#[path = "manager_tests.rs"]
mod tests;

#[cfg(test)]
#[test]
fn audit_bulk_preserves_concurrent_publication() {
    use std::sync::mpsc;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let temp = tempfile::tempdir().unwrap();
        let core = Core::open_no_proxy(temp.path().join("fixture")).unwrap();
        core.replace_cookies(json!([{"name":"fixture","value":"test","domain":"quark.cn"}]))
            .unwrap();
        let manager = TransferManager::open(core).unwrap();
        // Exercise control operations without dispatching synthetic tasks to a worker.
        manager.inner.started.store(true, Ordering::SeqCst);
        let ids = manager
            .call(
                "transfer.download",
                json!({"fids":["a","b"],"localDir":temp.path(),"sizes":[2048,1024]}),
            )
            .await
            .unwrap();
        let a = ids[0].as_str().unwrap();
        let b = ids[1].as_str().unwrap();
        manager
            .update_durable(a, |t| t.status = "paused".into())
            .unwrap();
        manager
            .update_durable(b, |t| t.status = "running".into())
            .unwrap();
        let (tx, rx) = mpsc::channel();
        let (entered, ready) = tokio::sync::oneshot::channel();
        let gate = tokio::task::spawn_blocking(move || {
            entered.send(()).unwrap();
            rx.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
        });
        ready.await.unwrap();
        // Poll the resume future right up to its queued blocking write.
        let mut action = Box::pin(manager.call("transfer.resumeAll", json!({})));
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(action.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        manager
            .update_durable(b, |t| {
                t.status = "done".into();
                t.transferred = 1024;
            })
            .unwrap();
        tx.send(()).unwrap();
        gate.await.unwrap();
        assert_eq!(action.await.unwrap()["resumed"], 1);
        manager.flush_pending().await.unwrap();
        assert_eq!(manager.task(b).unwrap().status, "done");
        let disk: Vec<Task> =
            serde_json::from_slice(&std::fs::read(&manager.inner.path).unwrap()).unwrap();
        assert_eq!(
            disk.iter().find(|t| t.id == b).unwrap().status,
            "done",
            "other completed task on disk"
        );
    });
}

#[tokio::test]
async fn bulk_write_failure_keeps_paused_and_failed_records() {
    let dir = tempfile::tempdir().unwrap();
    let core = Core::open_no_proxy(dir.path().join("profile")).unwrap();
    core.replace_cookies(json!([{"name":"fixture","value":"test","domain":"quark.cn"}]))
        .unwrap();
    let manager = TransferManager::open(core).unwrap();
    manager.inner.started.store(true, Ordering::SeqCst);
    let ids = manager
        .call(
            "transfer.download",
            json!({
                "fids":["first", "second"], "localDir": dir.path(), "sizes":[42, 43]
            }),
        )
        .await
        .unwrap();
    let a = ids[0].as_str().unwrap();
    let b = ids[1].as_str().unwrap();
    manager
        .update_durable(a, |t| t.status = "paused".into())
        .unwrap();
    manager
        .update_durable(b, |t| {
            t.status = "error".into();
            t.error_code = Some("NETWORK".into());
        })
        .unwrap();
    let revision = manager.revision();
    let path = &manager.inner.path;
    let saved = path.with_extension("fixture");
    std::fs::rename(path, &saved).unwrap();
    std::fs::create_dir(path).unwrap();
    for method in ["transfer.resumeAll", "transfer.retryFailed"] {
        assert!(manager.call(method, json!({})).await.is_err());
        assert_eq!(manager.revision(), revision);
        assert_eq!(manager.task(a).unwrap().status, "paused");
        assert_eq!(manager.task(b).unwrap().status, "error");
        assert_eq!(
            manager.task(b).unwrap().error_code.as_deref(),
            Some("NETWORK")
        );
    }
    std::fs::remove_dir(path).unwrap();
    std::fs::rename(saved, path).unwrap();
    assert_eq!(
        manager
            .call("transfer.retryFailed", json!({}))
            .await
            .unwrap()["retried"],
        1
    );
    let records: Vec<Task> = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(
        records.iter().find(|t| t.id == b).unwrap().status,
        "pending"
    );
    assert_eq!(records.iter().find(|t| t.id == a).unwrap().status, "paused");
}

#[tokio::test]
async fn downloads_use_native_backend_and_share_direct_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let core = Core::open_no_proxy(dir.path().join("profile")).unwrap();
    core.replace_cookies(json!([{
        "name": "fixture",
        "value": "synthetic",
        "domain": "quark.cn"
    }]))
    .unwrap();
    let manager = TransferManager::open(core).unwrap();
    manager.inner.started.store(true, Ordering::SeqCst);

    let ids = manager
        .call(
            "transfer.download",
            json!({
                "fids": ["personal"],
                "localDir": dir.path(),
                "names": ["personal.bin"],
                "sizes": [12]
            }),
        )
        .await
        .unwrap();
    let personal = manager.task(ids[0].as_str().unwrap()).unwrap();
    assert_eq!(personal.checkpoint, json!({}));
    assert!(personal.self_delivery.is_none());
    assert_eq!(manager.engine_kind(), "native+libquarkpan");

    let error = manager
        .call(
            "transfer.download",
            json!({
                "fids": ["shared"],
                "fidTokens": ["share-token"],
                "share": {"pwdId":"pwd", "stoken":"share"},
                "localDir": dir.path(),
                "names": ["shared.bin"],
                "sizes": [12]
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "SHARE_DIRECT_UNSUPPORTED");
    let error = manager
        .call(
            "transfer.download",
            json!({
                "fids": ["shared"],
                "share": {},
                "localDir": dir.path()
            }),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "SHARE_DIRECT_UNSUPPORTED");
}

#[tokio::test]
async fn canceled_download_starts_clean_when_retried() {
    let dir = tempfile::tempdir().unwrap();
    let core = Core::open_no_proxy(dir.path().join("profile")).unwrap();
    core.replace_cookies(json!([{
        "name": "fixture",
        "value": "synthetic",
        "domain": "quark.cn"
    }]))
    .unwrap();
    let manager = TransferManager::open(core).unwrap();
    manager.inner.started.store(true, Ordering::SeqCst);

    let ids = manager
        .call(
            "transfer.download",
            json!({
                "fids": ["personal"],
                "localDir": dir.path(),
                "names": ["personal.bin"],
                "sizes": [12]
            }),
        )
        .await
        .unwrap();
    let id = ids[0].as_str().unwrap().to_owned();

    manager
        .call("transfer.cancel", json!({"id": id}))
        .await
        .unwrap();
    let canceled = manager.task(&id).unwrap();
    assert_eq!(canceled.status, "canceled");
    assert_eq!(canceled.checkpoint, json!({}));
    assert!(canceled.local_path.is_none());

    manager
        .call("transfer.retry", json!({"id": id}))
        .await
        .unwrap();
    let retried = manager.task(&id).unwrap();
    assert_eq!(retried.status, "pending");
    assert_eq!(retried.checkpoint, json!({}));
    assert_eq!(retried.transferred, 0);
    assert!(!retried.size_known);
}
