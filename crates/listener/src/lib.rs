#![doc = include_str!("../README.md")]

mod conf;
mod drain;
mod serve;
pub mod systemd;
#[cfg(any(test, feature = "testing"))]
pub mod testing;

pub use drain::{Drain, Drainer};
pub use serve::{
    Accept, AfterFirstRequest, DriveHttpArgs, FirstRequest, HttpConnection, HttpOutcome, Protocol,
    TlsFailure, WaitForConnections, accept, accept_tls, drive_http,
};

#[cfg(test)]
mod tests;
