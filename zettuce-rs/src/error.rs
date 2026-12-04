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

/// Maximum single argument byte length accepted across the C FFI boundary (SE-3).
pub(crate) fn checked_arg_len(len: usize) -> Result<u32> {
    u32::try_from(len).map_err(|_| {
        Error::InvalidArg(format!("argument length {len} exceeds 32-bit FFI maximum"))
    })
}

/// Checked conversion of argument count to C `int32_t` (SE-3).
pub(crate) fn checked_argc(len: usize) -> Result<i32> {
    i32::try_from(len).map_err(|_| {
        Error::InvalidArg(format!("argument count {len} exceeds 32-bit FFI maximum"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn se3_checked_lengths_reject_overflow() {
        assert_eq!(checked_arg_len(0).unwrap(), 0);
        assert_eq!(checked_arg_len(u32::MAX as usize).unwrap(), u32::MAX);
        #[cfg(target_pointer_width = "64")]
        {
            assert!(matches!(
                checked_arg_len((u32::MAX as usize) + 1),
                Err(Error::InvalidArg(_))
            ));
            assert!(matches!(
                checked_argc((i32::MAX as usize) + 1),
                Err(Error::InvalidArg(_))
            ));
        }
    }
}
