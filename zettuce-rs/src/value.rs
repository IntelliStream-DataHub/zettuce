//! Dynamic RESP2/RESP3 reply value representation.

use crate::error::{Error, Result};
use crate::ffi;

/// Any RESP2 or RESP3 value returned by Valkey.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Nil,
    Bytes(Vec<u8>),
    Int(i64),
    Float(f64),
    Bool(bool),
    /// Nested RESP server error value (returned inside `EXEC` arrays and `Batch::execute` results, CB-4).
    Error(String),
    Array(Vec<Value>),
    Map(Vec<(Value, Value)>),
    Push(Vec<Value>),
}

impl Value {
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Value::Bytes(b) => Some(b.as_slice()),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        self.as_bytes().and_then(|b| std::str::from_utf8(b).ok())
    }

    pub fn into_string(self) -> Result<String> {
        match self {
            Value::Bytes(b) => String::from_utf8(b)
                .map_err(|e| Error::InvalidArg(format!("invalid UTF-8 reply: {e}"))),
            Value::Int(n) => Ok(n.to_string()),
            other => Err(Error::InvalidArg(format!("expected string reply, got {other:?}"))),
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int(n) => Some(*n),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::Float(v) => Some(*v),
            Value::Int(n) => Some(*n as f64),
            Value::Bytes(b) => std::str::from_utf8(b).ok().and_then(|s| s.parse().ok()),
            _ => None,
        }
    }

    pub fn as_error(&self) -> Option<&str> {
        match self {
            Value::Error(s) => Some(s.as_str()),
            _ => None,
        }
    }

    pub fn into_array(self) -> Result<Vec<Value>> {
        match self {
            Value::Array(items) | Value::Push(items) => Ok(items),
            other => Err(Error::InvalidArg(format!("expected array reply, got {other:?}"))),
        }
    }
}

/// Decode a C `valkey_rdma_reply_t` into an owned Rust `Value`.
///
/// # Safety
/// `reply` must have been populated by a successful call to `valkey_rdma_cmd_exec`,
/// `valkey_rdma_batch_exec`, or `valkey_rdma_cluster_exec`. For single-connection
/// engine calls (`cmd_exec` / `batch_exec`), no subsequent engine call may have
/// invalidated the engine arena pointers yet. For `valkey_rdma_cluster_exec`, the
/// reply is caller-owned until released via `valkey_rdma_reply_free`.
pub(crate) unsafe fn decode_reply(reply: &ffi::ValkeyRdmaReply) -> Result<Value> {
    decode_reply_inner(reply, true)
}

/// Decode a C `valkey_rdma_reply_t` into an owned Rust `Value`, returning `VK_REPLY_ERROR`
/// as `Ok(Value::Error(msg))` rather than `Err(Error::Server(msg))` (used for batch items
/// and nested `EXEC` array/map elements, CB-4).
pub(crate) unsafe fn decode_reply_value(reply: &ffi::ValkeyRdmaReply) -> Result<Value> {
    decode_reply_inner(reply, false)
}

unsafe fn decode_reply_inner(reply: &ffi::ValkeyRdmaReply, err_on_error: bool) -> Result<Value> {
    match reply.r#type {
        ffi::VK_REPLY_NIL => Ok(Value::Nil),
        ffi::VK_REPLY_STRING => {
            if reply.str_len == 0 || reply.ptr.is_null() {
                Ok(Value::Bytes(Vec::new()))
            } else {
                let slice = std::slice::from_raw_parts(reply.ptr as *const u8, reply.str_len as usize);
                Ok(Value::Bytes(slice.to_vec()))
            }
        }
        ffi::VK_REPLY_INTEGER => Ok(Value::Int(reply.integer)),
        ffi::VK_REPLY_DOUBLE => Ok(Value::Float(reply.dbl)),
        ffi::VK_REPLY_BOOL => Ok(Value::Bool(reply.integer != 0)),
        ffi::VK_REPLY_ERROR => {
            let msg = if reply.str_len == 0 || reply.ptr.is_null() {
                String::from("Valkey error")
            } else {
                let slice = std::slice::from_raw_parts(reply.ptr as *const u8, reply.str_len as usize);
                String::from_utf8_lossy(slice).into_owned()
            };
            if err_on_error {
                Err(Error::Server(msg))
            } else {
                Ok(Value::Error(msg))
            }
        }
        ffi::VK_REPLY_ARRAY | ffi::VK_REPLY_PUSH => {
            let n = reply.str_len as usize;
            let mut items = Vec::with_capacity(n);
            if n > 0 && !reply.ptr.is_null() {
                let elems = std::slice::from_raw_parts(reply.ptr as *const ffi::ValkeyRdmaReply, n);
                for elem in elems {
                    items.push(decode_reply_inner(elem, false)?);
                }
            }
            if reply.r#type == ffi::VK_REPLY_PUSH {
                Ok(Value::Push(items))
            } else {
                Ok(Value::Array(items))
            }
        }
        ffi::VK_REPLY_MAP => {
            let pairs = reply.str_len as usize;
            let mut entries = Vec::with_capacity(pairs);
            if pairs > 0 && !reply.ptr.is_null() {
                let elems =
                    std::slice::from_raw_parts(reply.ptr as *const ffi::ValkeyRdmaReply, pairs * 2);
                for i in 0..pairs {
                    let k = decode_reply_inner(&elems[i * 2], false)?;
                    let v = decode_reply_inner(&elems[i * 2 + 1], false)?;
                    entries.push((k, v));
                }
            }
            Ok(Value::Map(entries))
        }
        other => Err(Error::Rdma(format!("unknown RESP reply type tag: {other}"))),
    }
}
