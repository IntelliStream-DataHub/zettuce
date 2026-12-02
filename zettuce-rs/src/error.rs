//! Error and Result types for `valkey-rdma`.

use std::fmt;

/// Errors returned by RDMA transport, protocol, or Valkey server execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// Transport, connection, timeout, or RDMA verbs error.
    Rdma(String),
    /// RESP error reply returned by the Valkey server (e.g. `-ERR`, `-WRONGTYPE`).
    Server(String),
    /// Invalid client argument or UTF-8 conversion failure.
    InvalidArg(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Rdma(msg) => write!(f, "RDMA error: {msg}"),
            Error::Server(msg) => write!(f, "Valkey server error: {msg}"),
            Error::InvalidArg(msg) => write!(f, "Invalid argument: {msg}"),
        }
    }
}

impl std::error::Error for Error {}

pub type Result<T> = std::result::Result<T, Error>;
