//! Application services shared by the desktop and standalone Web hosts.
pub mod agent;
pub mod settings;

use quark_core::{Core, Result};
use quark_transfer::TransferManager;
use serde_json::Value;

pub fn scheduler_settings_changed(before: &Value, after: &Value) -> bool {
    ["uploadConcurrency", "downloadConcurrency"]
        .iter()
        .any(|key| before[*key] != after[*key])
}

/// Apply feature policy at task admission. Existing queue entries belong to the transfer engine.
pub async fn transfer_call(
    _core: &Core,
    transfers: &TransferManager,
    method: &str,
    params: Value,
) -> Result<Value> {
    if method == "transfer.download" && params.get("share").is_some_and(Value::is_object) {
        return Err(quark_core::Error::new(
            "SHARE_DIRECT_UNSUPPORTED",
            "分享直下已移除，请先转存到网盘后再下载",
        ));
    }
    transfers.call(method, params).await
}
