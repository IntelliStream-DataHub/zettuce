//! Rust Valkey-over-RDMA / TCP latency & throughput benchmark.
//!
//! Usage:
//!   cargo run --release --example bench -- <host> <port> [iters=50000] [tcp_port] [--tcp]

use std::env;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::thread;
use std::time::Instant;

use zettuce::{Client, RdmaOptions};

fn report(label: &str, ops: usize, total_ns: u128, mut lats_ns: Vec<u64>) {
    lats_ns.sort_unstable();
    let n = lats_ns.len();
    let ops_sec = (ops as f64) * 1e9 / (total_ns as f64);
    let p50 = lats_ns[n / 2] as f64 / 1000.0;
    let p99 = lats_ns[(n * 99) / 100] as f64 / 1000.0;
    let p999 = lats_ns[(n * 999) / 1000] as f64 / 1000.0;
    let max = lats_ns[n - 1] as f64 / 1000.0;
    println!(
        "{label:<40} | {ops_sec:>10.0} ops/s | p50={p50:>6.2} us | p99={p99:>6.2} us | p99.9={p999:>6.2} us | max={max:>7.2} us"
    );
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let use_tcp = args.iter().any(|a| a == "--tcp");
    let positional: Vec<&str> = args[1..]
        .iter()
        .filter(|a| *a != "--tcp")
        .map(String::as_str)
        .collect();
    if positional.len() < 2 {
        eprintln!(
            "Usage: {} <host> <port> [iters=50000] [raw_tcp_port] [--tcp]",
            args[0]
        );
        std::process::exit(1);
    }
    let host = positional[0];
    let port: u16 = positional[1].parse().expect("port");
    let iters: usize = positional.get(2).and_then(|s| s.parse().ok()).unwrap_or(50_000);
    let tcp_port: Option<u16> = positional.get(3).and_then(|s| s.parse().ok());

    let mode = if use_tcp { "TCP" } else { "RDMA" };
    let opts = if use_tcp {
        RdmaOptions::tcp()
    } else {
        RdmaOptions::low_latency()
    };
    let client = Client::with_options(host, port, opts);
    let mut conn = client.connect().expect("connect");

    // 1. PING pipe=1
    for _ in 0..5_000 {
        conn.ping().unwrap();
    }
    let mut lats = Vec::with_capacity(iters);
    let t0 = Instant::now();
    for _ in 0..iters {
        let s = Instant::now();
        conn.ping().unwrap();
        lats.push(s.elapsed().as_nanos() as u64);
    }
    report(&format!("Rust {mode} PING (pipe=1)"), iters, t0.elapsed().as_nanos(), lats);

    // 2. GET 64B zero-copy (get_ref) pipe=1
    let val64 = "V".repeat(64);
    conn.set("bench:rs:64", &val64).unwrap();
    for _ in 0..5_000 {
        let v = conn.get_ref(b"bench:rs:64").unwrap().unwrap();
        std::hint::black_box(v);
    }
    let mut lats = Vec::with_capacity(iters);
    let t0 = Instant::now();
    for _ in 0..iters {
        let s = Instant::now();
        let v = conn.get_ref(b"bench:rs:64").unwrap().unwrap();
        std::hint::black_box(v);
        lats.push(s.elapsed().as_nanos() as u64);
    }
    report(
        &format!("Rust {mode} GET 64B get_ref (pipe=1)"),
        iters,
        t0.elapsed().as_nanos(),
        lats,
    );

    // 3. GET 64B allocating (get_bytes) pipe=1
    for _ in 0..5_000 {
        let v = conn.get_bytes(b"bench:rs:64").unwrap().unwrap();
        std::hint::black_box(&v);
    }
    let mut lats = Vec::with_capacity(iters);
    let t0 = Instant::now();
    for _ in 0..iters {
        let s = Instant::now();
        let v = conn.get_bytes(b"bench:rs:64").unwrap().unwrap();
        std::hint::black_box(&v);
        lats.push(s.elapsed().as_nanos() as u64);
    }
    report(
        &format!("Rust {mode} GET 64B get_bytes (pipe=1)"),
        iters,
        t0.elapsed().as_nanos(),
        lats,
    );

    // 4. SET 64B pipe=1
    for _ in 0..5_000 {
        conn.set_bytes(b"bench:rs:64", val64.as_bytes()).unwrap();
    }
    let mut lats = Vec::with_capacity(iters);
    let t0 = Instant::now();
    for _ in 0..iters {
        let s = Instant::now();
        conn.set_bytes(b"bench:rs:64", val64.as_bytes()).unwrap();
        lats.push(s.elapsed().as_nanos() as u64);
    }
    report(
        &format!("Rust {mode} SET 64B (pipe=1)"),
        iters,
        t0.elapsed().as_nanos(),
        lats,
    );

    // 5. Pipelined Batch GET 64B zero-alloc (execute_for_each, pipe=64)
    let pipe = 64usize;
    let bursts = (iters / pipe).max(1000);
    for _ in 0..500 {
        let mut b = conn.batch().unwrap();
        for _ in 0..pipe {
            b.get_bytes(b"bench:rs:64").unwrap();
        }
        b.execute_for_each(|r| {
            std::hint::black_box(r.as_bytes());
        })
        .unwrap();
    }
    let mut blats = Vec::with_capacity(bursts);
    let t0 = Instant::now();
    for _ in 0..bursts {
        let s = Instant::now();
        let mut b = conn.batch().unwrap();
        for _ in 0..pipe {
            b.get_bytes(b"bench:rs:64").unwrap();
        }
        b.execute_for_each(|r| {
            std::hint::black_box(r.as_bytes());
        })
        .unwrap();
        blats.push(s.elapsed().as_nanos() as u64);
    }
    report(
        &format!("Rust {mode} Batch GET 64B zero-copy (p=64)"),
        bursts * pipe,
        t0.elapsed().as_nanos(),
        blats,
    );

    // 6. ping_burst pipe=16 and pipe=64
    for &p in &[16usize, 64usize] {
        let nbursts = (iters / p).max(1000);
        for _ in 0..500 {
            conn.ping_burst(p).unwrap();
        }
        let mut blats = Vec::with_capacity(nbursts);
        let t0 = Instant::now();
        for _ in 0..nbursts {
            let s = Instant::now();
            conn.ping_burst(p).unwrap();
            blats.push(s.elapsed().as_nanos() as u64);
        }
        report(
            &format!("Rust {mode} ping_burst (pipe={p})"),
            nbursts * p,
            t0.elapsed().as_nanos(),
            blats,
        );
    }

    // 7. 8-Thread Pool GET 64B (get_ref)
    let pool = Arc::new(client.create_pool(8).unwrap());
    let per_t = (iters / 2).max(5_000);
    let mut handles = Vec::with_capacity(8);
    let t0 = Instant::now();
    for _ in 0..8 {
        let p = Arc::clone(&pool);
        handles.push(thread::spawn(move || {
            for _ in 0..per_t {
                p.execute(|c| {
                    let v = c.get_ref(b"bench:rs:64")?;
                    std::hint::black_box(v);
                    Ok(())
                })
                .unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let total_ns = t0.elapsed().as_nanos();
    let total_ops = per_t * 8;
    let ops_sec = (total_ops as f64) * 1e9 / (total_ns as f64);
    println!(
        "{:<40} | {:>10.0} ops/s | (8 threads)",
        format!("Rust {mode} Pool GET 64B (8t)"),
        ops_sec
    );

    // 8. Optional raw Rust TCP comparison
    if let Some(tp) = tcp_port {
        let mut sock = TcpStream::connect((host, tp)).expect("TCP connect");
        sock.set_nodelay(true).unwrap();
        let req = b"*1\r\n$4\r\nPING\r\n";
        let mut rx = [0u8; 64];
        for _ in 0..2_000 {
            sock.write_all(req).unwrap();
            let mut got = 0;
            while got < 7 {
                got += sock.read(&mut rx[got..7]).unwrap();
            }
        }
        let mut tlats = Vec::with_capacity(iters);
        let t0 = Instant::now();
        for _ in 0..iters {
            let s = Instant::now();
            sock.write_all(req).unwrap();
            let mut got = 0;
            while got < 7 {
                got += sock.read(&mut rx[got..7]).unwrap();
            }
            tlats.push(s.elapsed().as_nanos() as u64);
        }
        report("Rust raw TcpStream PING (pipe=1)", iters, t0.elapsed().as_nanos(), tlats);
    }
}
