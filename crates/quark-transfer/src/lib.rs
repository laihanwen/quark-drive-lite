//! Shell-independent transfer queue, persistence, and engine adapter boundary (AGPL-3.0-only).
//!
//! Downloads use the local Motrix 2 backend and uploads use `libquarkpan`.

mod manager;
mod motrix;
mod protocol;
mod upload;

pub use manager::TransferManager;
