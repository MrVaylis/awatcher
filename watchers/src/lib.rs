#![cfg(target_os = "linux")]

#[macro_use]
extern crate log;

pub mod config;
mod native_transport;
mod outbox;
mod report_client;
mod watchers;

pub use crate::report_client::ReportClient;
pub use crate::watchers::run_first_supported;
pub use crate::watchers::{CollectorExit, WatcherType};
