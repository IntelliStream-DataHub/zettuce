//! Rust Valkey-over-RDMA vs TCP latency & throughput benchmark.
//!
//! Usage:
//!   cargo run --release --example bench -- <host> <rdma_port> [iters] [tcp_port]

use std::env;
use std::io::{Read, Write};
use std::net::TcpStream;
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
        "{label:<36} | {ops_sec:>10.0} ops/s | p50={p50:>6.2} us | p99={p99:>6.2} us | p99.9={p999:>6.2} us | max={max:>7.2} us"
    );
}

fn main() {
    let args: Vec<String> = env::args().collect();
    if args.len() < 3 {
        eprintln!("Usage: {} <host> <rdma_port> [iters=50000] [tcp_port]", args[0]);
        std::process::exit(1);
    }
    let host = &args[1];
    let rdma_port: u16 = args[2].parse().expect("rdma_port");
    let iters: usize = args.get(3).and_then(|s| s.parse().ok()).unwrap_or(50_000);
    let tcp_port: Option<u16> = args.get(4).and_then(|s| s.parse().ok());

    let client = Client::with_options(host, rdma_port, RdmaOptions::low_latency());
    let mut conn = client.connect().expect("RDMA connect");

    // 1. Rust RDMA PING pipe=1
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
    report("Rust RDMA PING (pipe=1)", iters, t0.elapsed().as_nanos(), lats);

    // 2. Rust RDMA GET (64B) pipe=1
    let val64 = "V".repeat(64);
    conn.set("bench:rs:64", &val64).unwrap();
    for _ in 0..5_000 {
        let _ = conn.get_bytes(b"bench:rs:64").unwrap();
    }
    let mut lats = Vec::with_capacity(iters);
    let t0 = Instant::now();
    for _ in 0..iters {
        let s = Instant::now();
        let _ = conn.get_bytes(b"bench:rs:64").unwrap();
        lats.push(s.elapsed().as_nanos() as u64);
    }
    report("Rust RDMA GET 64B (pipe=1)", iters, t0.elapsed().as_nanos(), lats);

    // 3. Rust RDMA ping_burst pipe=16
    let pipe = 16usize;
    let bursts = (iters / pipe).max(1000);
    for _ in 0..1_000 {
        conn.ping_burst(pipe).unwrap();
    }
    let mut blats = Vec::with_capacity(bursts);
    let t0 = Instant::now();
    for _ in 0..bursts {
        let s = Instant::now();
        conn.ping_burst(pipe).unwrap();
        blats.push(s.elapsed().as_nanos() as u64);
    }
    report(
        "Rust RDMA ping_burst (pipe=16)",
        bursts * pipe,
        t0.elapsed().as_nanos(),
        blats,
    );

    // 4. Optional Rust TCP comparison
    if let Some(tp) = tcp_port {
        let mut sock = TcpStream::connect((host.as_str(), tp)).expect("TCP connect");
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
        report("Rust TCP  PING (pipe=1)", iters, t0.elapsed().as_nanos(), tlats);
    }
}
