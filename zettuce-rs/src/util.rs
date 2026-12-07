//! Zero-allocation stack helpers for C FFI argument marshaling and integer formatting.

use std::ffi::c_void;
use std::ptr;

use crate::error::{checked_arg_len, checked_argc, Result};

/// Inline stack capacity for RESP command arguments (covers >99.9% of Valkey commands with zero heap allocations).
pub(crate) const STACK_ARGS: usize = 16;

/// Stack-allocated decimal integer formatter (zero heap allocation replacement for `n.to_string()`).
pub(crate) struct IntBuf {
    buf: [u8; 24],
}

impl IntBuf {
    #[inline]
    pub(crate) const fn new() -> Self {
        Self { buf: [0u8; 24] }
    }

    #[inline]
    pub(crate) fn fmt_u64(&mut self, mut v: u64) -> &str {
        let mut idx = self.buf.len();
        loop {
            idx -= 1;
            self.buf[idx] = b'0' + (v % 10) as u8;
            v /= 10;
            if v == 0 {
                break;
            }
        }
        // SAFETY: all written bytes are ASCII digits '0'..='9'.
        unsafe { std::str::from_utf8_unchecked(&self.buf[idx..]) }
    }

    #[inline]
    pub(crate) fn fmt_i64(&mut self, v: i64) -> &str {
        let neg = v < 0;
        let mut u = v.unsigned_abs();
        let mut idx = self.buf.len();
        loop {
            idx -= 1;
            self.buf[idx] = b'0' + (u % 10) as u8;
            u /= 10;
            if u == 0 {
                break;
            }
        }
        if neg {
            idx -= 1;
            self.buf[idx] = b'-';
        }
        // SAFETY: all written bytes are ASCII digits or leading '-'.
        unsafe { std::str::from_utf8_unchecked(&self.buf[idx..]) }
    }

    #[inline]
    pub(crate) fn fmt_usize(&mut self, v: usize) -> &str {
        self.fmt_u64(v as u64)
    }
}

/// Marshal `&[&str]` into `(argc, argv, argv_lens)` on the stack for `<= 16` args, spilling to `Vec` otherwise.
#[inline]
pub(crate) fn with_str_args<R, F>(args: &[&str], f: F) -> Result<R>
where
    F: FnOnce(i32, *const *const c_void, *const u32) -> Result<R>,
{
    let n = args.len();
    let argc = checked_argc(n)?;
    if n <= STACK_ARGS {
        let mut ptrs = [ptr::null::<c_void>(); STACK_ARGS];
        let mut lens = [0u32; STACK_ARGS];
        for (i, s) in args.iter().enumerate() {
            ptrs[i] = s.as_ptr() as *const c_void;
            lens[i] = checked_arg_len(s.len())?;
        }
        f(argc, ptrs.as_ptr(), lens.as_ptr())
    } else {
        with_str_args_heap(args, argc, f)
    }
}

#[cold]
#[inline(never)]
fn with_str_args_heap<R, F>(args: &[&str], argc: i32, f: F) -> Result<R>
where
    F: FnOnce(i32, *const *const c_void, *const u32) -> Result<R>,
{
    let mut ptrs = Vec::with_capacity(args.len());
    let mut lens = Vec::with_capacity(args.len());
    for s in args {
        ptrs.push(s.as_ptr() as *const c_void);
        lens.push(checked_arg_len(s.len())?);
    }
    f(argc, ptrs.as_ptr(), lens.as_ptr())
}

/// Marshal `&[&[u8]]` into `(argc, argv, argv_lens)` on the stack for `<= 16` args, spilling to `Vec` otherwise.
#[inline]
pub(crate) fn with_byte_args<R, F>(args: &[&[u8]], f: F) -> Result<R>
where
    F: FnOnce(i32, *const *const c_void, *const u32) -> Result<R>,
{
    let n = args.len();
    let argc = checked_argc(n)?;
    if n <= STACK_ARGS {
        let mut ptrs = [ptr::null::<c_void>(); STACK_ARGS];
        let mut lens = [0u32; STACK_ARGS];
        for (i, b) in args.iter().enumerate() {
            ptrs[i] = b.as_ptr() as *const c_void;
            lens[i] = checked_arg_len(b.len())?;
        }
        f(argc, ptrs.as_ptr(), lens.as_ptr())
    } else {
        with_byte_args_heap(args, argc, f)
    }
}

#[cold]
#[inline(never)]
fn with_byte_args_heap<R, F>(args: &[&[u8]], argc: i32, f: F) -> Result<R>
where
    F: FnOnce(i32, *const *const c_void, *const u32) -> Result<R>,
{
    let mut ptrs = Vec::with_capacity(args.len());
    let mut lens = Vec::with_capacity(args.len());
    for b in args {
        ptrs.push(b.as_ptr() as *const c_void);
        lens.push(checked_arg_len(b.len())?);
    }
    f(argc, ptrs.as_ptr(), lens.as_ptr())
}

/// Marshal `prefix` followed by `rest` (`&[&str]`) on the stack for `<= 16` total args.
#[inline]
pub(crate) fn with_prefixed_str_args<R, F>(prefix: &[&[u8]], rest: &[&str], f: F) -> Result<R>
where
    F: FnOnce(i32, *const *const c_void, *const u32) -> Result<R>,
{
    let total = prefix.len().saturating_add(rest.len());
    let argc = checked_argc(total)?;
    if total <= STACK_ARGS {
        let mut ptrs = [ptr::null::<c_void>(); STACK_ARGS];
        let mut lens = [0u32; STACK_ARGS];
        let mut idx = 0;
        for p in prefix {
            ptrs[idx] = p.as_ptr() as *const c_void;
            lens[idx] = checked_arg_len(p.len())?;
            idx += 1;
        }
        for s in rest {
            ptrs[idx] = s.as_ptr() as *const c_void;
            lens[idx] = checked_arg_len(s.len())?;
            idx += 1;
        }
        f(argc, ptrs.as_ptr(), lens.as_ptr())
    } else {
        with_prefixed_str_args_heap(prefix, rest, argc, f)
    }
}

#[cold]
#[inline(never)]
fn with_prefixed_str_args_heap<R, F>(
    prefix: &[&[u8]],
    rest: &[&str],
    argc: i32,
    f: F,
) -> Result<R>
where
    F: FnOnce(i32, *const *const c_void, *const u32) -> Result<R>,
{
    let mut ptrs = Vec::with_capacity(prefix.len() + rest.len());
    let mut lens = Vec::with_capacity(prefix.len() + rest.len());
    for p in prefix {
        ptrs.push(p.as_ptr() as *const c_void);
        lens.push(checked_arg_len(p.len())?);
    }
    for s in rest {
        ptrs.push(s.as_ptr() as *const c_void);
        lens.push(checked_arg_len(s.len())?);
    }
    f(argc, ptrs.as_ptr(), lens.as_ptr())
}

/// Marshal `prefix` followed by key-value `pairs` on the stack for `<= 16` total args.
#[inline]
pub(crate) fn with_prefixed_pair_args<R, F>(
    prefix: &[&[u8]],
    pairs: &[(&str, &str)],
    f: F,
) -> Result<R>
where
    F: FnOnce(i32, *const *const c_void, *const u32) -> Result<R>,
{
    let total = prefix.len().saturating_add(pairs.len().saturating_mul(2));
    let argc = checked_argc(total)?;
    if total <= STACK_ARGS {
        let mut ptrs = [ptr::null::<c_void>(); STACK_ARGS];
        let mut lens = [0u32; STACK_ARGS];
        let mut idx = 0;
        for p in prefix {
            ptrs[idx] = p.as_ptr() as *const c_void;
            lens[idx] = checked_arg_len(p.len())?;
            idx += 1;
        }
        for (k, v) in pairs {
            ptrs[idx] = k.as_ptr() as *const c_void;
            lens[idx] = checked_arg_len(k.len())?;
            idx += 1;
            ptrs[idx] = v.as_ptr() as *const c_void;
            lens[idx] = checked_arg_len(v.len())?;
            idx += 1;
        }
        f(argc, ptrs.as_ptr(), lens.as_ptr())
    } else {
        with_prefixed_pair_args_heap(prefix, pairs, argc, f)
    }
}

#[cold]
#[inline(never)]
fn with_prefixed_pair_args_heap<R, F>(
    prefix: &[&[u8]],
    pairs: &[(&str, &str)],
    argc: i32,
    f: F,
) -> Result<R>
where
    F: FnOnce(i32, *const *const c_void, *const u32) -> Result<R>,
{
    let mut ptrs = Vec::with_capacity(prefix.len() + pairs.len() * 2);
    let mut lens = Vec::with_capacity(prefix.len() + pairs.len() * 2);
    for p in prefix {
        ptrs.push(p.as_ptr() as *const c_void);
        lens.push(checked_arg_len(p.len())?);
    }
    for (k, v) in pairs {
        ptrs.push(k.as_ptr() as *const c_void);
        lens.push(checked_arg_len(k.len())?);
        ptrs.push(v.as_ptr() as *const c_void);
        lens.push(checked_arg_len(v.len())?);
    }
    f(argc, ptrs.as_ptr(), lens.as_ptr())
}

/// Marshal `prefix`, `keys`, and `script_args` on the stack for `<= 16` total args.
#[inline]
pub(crate) fn with_prefixed_two_slices<R, F>(
    prefix: &[&[u8]],
    a: &[&str],
    b: &[&str],
    f: F,
) -> Result<R>
where
    F: FnOnce(i32, *const *const c_void, *const u32) -> Result<R>,
{
    let total = prefix.len().saturating_add(a.len()).saturating_add(b.len());
    let argc = checked_argc(total)?;
    if total <= STACK_ARGS {
        let mut ptrs = [ptr::null::<c_void>(); STACK_ARGS];
        let mut lens = [0u32; STACK_ARGS];
        let mut idx = 0;
        for p in prefix {
            ptrs[idx] = p.as_ptr() as *const c_void;
            lens[idx] = checked_arg_len(p.len())?;
            idx += 1;
        }
        for s in a {
            ptrs[idx] = s.as_ptr() as *const c_void;
            lens[idx] = checked_arg_len(s.len())?;
            idx += 1;
        }
        for s in b {
            ptrs[idx] = s.as_ptr() as *const c_void;
            lens[idx] = checked_arg_len(s.len())?;
            idx += 1;
        }
        f(argc, ptrs.as_ptr(), lens.as_ptr())
    } else {
        with_prefixed_two_slices_heap(prefix, a, b, argc, f)
    }
}

#[cold]
#[inline(never)]
fn with_prefixed_two_slices_heap<R, F>(
    prefix: &[&[u8]],
    a: &[&str],
    b: &[&str],
    argc: i32,
    f: F,
) -> Result<R>
where
    F: FnOnce(i32, *const *const c_void, *const u32) -> Result<R>,
{
    let mut ptrs = Vec::with_capacity(prefix.len() + a.len() + b.len());
    let mut lens = Vec::with_capacity(prefix.len() + a.len() + b.len());
    for p in prefix {
        ptrs.push(p.as_ptr() as *const c_void);
        lens.push(checked_arg_len(p.len())?);
    }
    for s in a {
        ptrs.push(s.as_ptr() as *const c_void);
        lens.push(checked_arg_len(s.len())?);
    }
    for s in b {
        ptrs.push(s.as_ptr() as *const c_void);
        lens.push(checked_arg_len(s.len())?);
    }
    f(argc, ptrs.as_ptr(), lens.as_ptr())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn int_buf_formats_boundary_values() {
        let mut b = IntBuf::new();
        assert_eq!(b.fmt_i64(0), "0");
        assert_eq!(b.fmt_i64(1), "1");
        assert_eq!(b.fmt_i64(-1), "-1");
        assert_eq!(b.fmt_i64(i64::MAX), i64::MAX.to_string());
        assert_eq!(b.fmt_i64(i64::MIN), i64::MIN.to_string());
        assert_eq!(b.fmt_u64(0), "0");
        assert_eq!(b.fmt_u64(u64::MAX), u64::MAX.to_string());
        assert_eq!(b.fmt_usize(123_456), "123456");
    }

    #[test]
    fn stack_and_heap_spill_arg_marshaling() {
        for n in [1usize, 16, 17, 40] {
            let owned: Vec<String> = (0..n).map(|i| format!("arg{i}")).collect();
            let strs: Vec<&str> = owned.iter().map(String::as_str).collect();
            let got = with_str_args(&strs, |argc, ptrs, lens| {
                assert_eq!(argc as usize, n);
                let mut out = Vec::with_capacity(n);
                for i in 0..n {
                    let p = unsafe { *ptrs.add(i) } as *const u8;
                    let l = unsafe { *lens.add(i) } as usize;
                    out.push(unsafe { std::slice::from_raw_parts(p, l) }.to_vec());
                }
                Ok(out)
            })
            .unwrap();
            for (i, b) in got.iter().enumerate() {
                assert_eq!(b.as_slice(), owned[i].as_bytes());
            }
        }
    }
}
