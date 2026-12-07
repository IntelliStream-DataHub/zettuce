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
    #[inline]
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Value::Bytes(b) => Some(b.as_slice()),
            _ => None,
        }
    }

    #[inline]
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

    #[inline]
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int(n) => Some(*n),
            _ => None,
        }
    }

    #[inline]
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Value::Float(v) => Some(*v),
            Value::Int(n) => Some(*n as f64),
            Value::Bytes(b) => std::str::from_utf8(b).ok().and_then(|s| s.parse().ok()),
            _ => None,
        }
    }

    #[inline]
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

/// Zero-copy borrowed view over a C RESP2/RESP3 reply slot.
///
/// Yielded by [`crate::Batch::execute_for_each`] and [`crate::ClusterBatch::execute_for_each`]
/// with zero heap allocations and zero payload copies.
#[derive(Clone, Copy)]
pub struct ReplyRef<'a> {
    raw: &'a ffi::ValkeyRdmaReply,
}

impl<'a> ReplyRef<'a> {
    /// Wrap a valid C reply slot for the lifetime `'a`.
    #[inline]
    pub(crate) unsafe fn from_raw(raw: &'a ffi::ValkeyRdmaReply) -> Self {
        Self { raw }
    }

    #[inline]
    pub fn is_nil(&self) -> bool {
        self.raw.r#type == ffi::VK_REPLY_NIL
    }

    #[inline]
    pub fn is_error(&self) -> bool {
        self.raw.r#type == ffi::VK_REPLY_ERROR
    }

    #[inline]
    pub fn as_bytes(&self) -> Option<&'a [u8]> {
        if self.raw.r#type != ffi::VK_REPLY_STRING {
            return None;
        }
        if self.raw.str_len == 0 || self.raw.ptr.is_null() {
            Some(&[])
        } else {
            Some(unsafe {
                std::slice::from_raw_parts(self.raw.ptr as *const u8, self.raw.str_len as usize)
            })
        }
    }

    #[inline]
    pub fn as_str(&self) -> Option<&'a str> {
        self.as_bytes().and_then(|b| std::str::from_utf8(b).ok())
    }

    #[inline]
    pub fn as_i64(&self) -> Option<i64> {
        if self.raw.r#type == ffi::VK_REPLY_INTEGER {
            Some(self.raw.integer)
        } else {
            None
        }
    }

    #[inline]
    pub fn as_f64(&self) -> Option<f64> {
        match self.raw.r#type {
            ffi::VK_REPLY_DOUBLE => Some(self.raw.dbl),
            ffi::VK_REPLY_INTEGER => Some(self.raw.integer as f64),
            ffi::VK_REPLY_STRING => self.as_str().and_then(|s| s.parse().ok()),
            _ => None,
        }
    }

    #[inline]
    pub fn as_bool(&self) -> Option<bool> {
        if self.raw.r#type == ffi::VK_REPLY_BOOL {
            Some(self.raw.integer != 0)
        } else {
            None
        }
    }

    #[inline]
    pub fn as_error_bytes(&self) -> Option<&'a [u8]> {
        if self.raw.r#type != ffi::VK_REPLY_ERROR {
            return None;
        }
        if self.raw.str_len == 0 || self.raw.ptr.is_null() {
            Some(&[])
        } else {
            Some(unsafe {
                std::slice::from_raw_parts(self.raw.ptr as *const u8, self.raw.str_len as usize)
            })
        }
    }

    #[inline]
    pub fn as_error(&self) -> Option<&'a str> {
        self.as_error_bytes().and_then(|b| std::str::from_utf8(b).ok())
    }

    #[inline]
    pub fn array_len(&self) -> Option<usize> {
        match self.raw.r#type {
            ffi::VK_REPLY_ARRAY | ffi::VK_REPLY_PUSH => Some(self.raw.str_len as usize),
            _ => None,
        }
    }

    #[inline]
    pub fn array_get(&self, index: usize) -> Option<ReplyRef<'a>> {
        let len = self.array_len()?;
        if index >= len || self.raw.ptr.is_null() {
            return None;
        }
        let elems = unsafe {
            std::slice::from_raw_parts(self.raw.ptr as *const ffi::ValkeyRdmaReply, len)
        };
        Some(ReplyRef { raw: &elems[index] })
    }

    #[inline]
    pub fn map_len(&self) -> Option<usize> {
        if self.raw.r#type == ffi::VK_REPLY_MAP {
            Some(self.raw.str_len as usize)
        } else {
            None
        }
    }

    #[inline]
    pub fn map_get(&self, pair_index: usize) -> Option<(ReplyRef<'a>, ReplyRef<'a>)> {
        let pairs = self.map_len()?;
        if pair_index >= pairs || self.raw.ptr.is_null() {
            return None;
        }
        let elems = unsafe {
            std::slice::from_raw_parts(self.raw.ptr as *const ffi::ValkeyRdmaReply, pairs * 2)
        };
        Some((
            ReplyRef { raw: &elems[pair_index * 2] },
            ReplyRef { raw: &elems[pair_index * 2 + 1] },
        ))
    }

    /// Materialize this borrowed reply into an owned [`Value`].
    pub fn to_owned_value(&self) -> Result<Value> {
        unsafe { decode_reply_value(self.raw) }
    }
}

impl std::fmt::Debug for ReplyRef<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.raw.r#type {
            ffi::VK_REPLY_NIL => f.write_str("ReplyRef::Nil"),
            ffi::VK_REPLY_STRING => f.debug_tuple("ReplyRef::Bytes").field(&self.as_bytes()).finish(),
            ffi::VK_REPLY_INTEGER => f.debug_tuple("ReplyRef::Int").field(&self.raw.integer).finish(),
            ffi::VK_REPLY_DOUBLE => f.debug_tuple("ReplyRef::Float").field(&self.raw.dbl).finish(),
            ffi::VK_REPLY_BOOL => f.debug_tuple("ReplyRef::Bool").field(&(self.raw.integer != 0)).finish(),
            ffi::VK_REPLY_ERROR => f.debug_tuple("ReplyRef::Error").field(&self.as_error()).finish(),
            ffi::VK_REPLY_ARRAY => f.debug_tuple("ReplyRef::Array").field(&self.raw.str_len).finish(),
            ffi::VK_REPLY_MAP => f.debug_tuple("ReplyRef::Map").field(&self.raw.str_len).finish(),
            ffi::VK_REPLY_PUSH => f.debug_tuple("ReplyRef::Push").field(&self.raw.str_len).finish(),
            other => f.debug_tuple("ReplyRef::Unknown").field(&other).finish(),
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
