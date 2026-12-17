//! Shell-independent transfer queue, persistence, and engine adapter boundary (AGPL-3.0-only).
//!
//! Downloads use the native Rust HTTP backend and uploads use `libquarkpan`.

mod download;
mod host_scheduler;
mod manager;
mod protocol;
mod rate_limiter;
mod upload;

pub use manager::TransferManager;
