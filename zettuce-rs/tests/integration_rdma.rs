//! Live end-to-end Rust RDMA integration tests over real RDMA hardware (`mlx4_0` / SoftRoCE).

use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::Duration;

use zettuce::{
    key_slot, Client, ClusterClient, PubSub, PubSubKind, RdmaOptions, Sentinel, Value,
};

struct MockServer {
    child: Child,
}

impl Drop for MockServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn find_mock_server_bin() -> Option<PathBuf> {
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let bin = manifest.join("../zettuce-c/build/rdma_mock_valkey_server");
    if bin.exists() {
        Some(bin)
    } else {
        None
    }
}

fn detect_active_rdma_ip() -> Option<String> {
    if let Ok(skip) = std::env::var("VALKEY_RDMA_SKIP") {
        let s = skip.trim();
        if !s.is_empty() && s != "0" {
            return None;
        }
    }
    if let Ok(host) = std::env::var("VALKEY_RDMA_HOST") {
        let h = host.trim();
        if !h.is_empty() {
            if h.eq_ignore_ascii_case("none") || h.eq_ignore_ascii_case("skip") {
                return None;
            }
            return Some(h.to_string());
        }
    }
    if !Path::new("/dev/infiniband/rdma_cm").exists() {
        return None;
    }
    let ib_dir = Path::new("/sys/class/infiniband");
    let entries = fs::read_dir(ib_dir).ok()?;
    for dev in entries.flatten() {
        let state_path = dev.path().join("ports/1/state");
        let Ok(state) = fs::read_to_string(&state_path) else {
            continue;
        };
        if !state.trim().starts_with("4:") {
            continue;
        }
        let ndevs = dev.path().join("ports/1/gid_attrs/ndevs");
        let Ok(gids) = fs::read_dir(&ndevs) else {
            continue;
        };
        for gid in gids.flatten() {
            let Ok(iface) = fs::read_to_string(gid.path()) else {
                continue;
            };
            let iface = iface.trim();
            if iface.is_empty() {
                continue;
            }
            // Query IPv4 address via `ip -4 -o addr show dev <iface>`
            if let Ok(out) = Command::new("ip")
                .args(["-4", "-o", "addr", "show", "dev", iface])
                .output()
            {
                let stdout = String::from_utf8_lossy(&out.stdout);
                for token in stdout.split_whitespace() {
                    if let Some((ip, _prefix)) = token.split_once('/') {
                        if ip.split('.').count() == 4 {
                            return Some(ip.to_string());
                        }
                    }
                }
            }
        }
    }
    None
}

fn start_mock_server(bin: &Path, host: &str, port: u16, extra: &[&str]) -> MockServer {
    let mut cmd = Command::new(bin);
    cmd.arg(host).arg(port.to_string()).args(extra);
    cmd.stdout(Stdio::piped()).stderr(Stdio::inherit());
    let mut child = cmd.spawn().expect("spawn rdma_mock_valkey_server");
    let stdout = child.stdout.take().expect("stdout piped");
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    reader.read_line(&mut line).expect("read server ready line");
    assert!(
        line.contains("RDMA_VALKEY_SERVER_READY"),
        "unexpected mock server output on port {port}: {line}"
    );
    MockServer { child }
}

#[test]
fn end_to_end_rust_rdma_client_pool_reconnect_pubsub_sentinel_and_cluster() {
    if !zettuce::is_available() {
        eprintln!("SKIP: RDMA runtime not available");
        return;
    }
    let Some(host) = detect_active_rdma_ip() else {
        eprintln!("SKIP: no active RDMA interface found");
        return;
    };
    let Some(bin) = find_mock_server_bin() else {
        eprintln!("SKIP: rdma_mock_valkey_server not built");
        return;
    };

    let base_port: u16 = 16510;
    let _srv = start_mock_server(&bin, &host, base_port, &[]);

    // 1. Single connection: Strings, Binary, Hashes, Batch, ping_burst, Auto-Reconnect
    let client = Client::with_options(&host, base_port, RdmaOptions::low_latency());
    {
        let mut conn = client.connect().expect("connect");
        assert!(conn.is_connected());
        conn.ping().expect("ping");
        assert_eq!(conn.echo("rust-rdma").unwrap(), "rust-rdma");

        conn.set("rs:k1", "v1").unwrap();
        assert_eq!(conn.get("rs:k1").unwrap().as_deref(), Some("v1"));
        assert_eq!(conn.get("rs:missing").unwrap(), None);
        assert!(!conn.set_nx("rs:k1", "nope").unwrap());
        assert!(conn.set_xx("rs:k1", "v2").unwrap());
        assert_eq!(conn.get("rs:k1").unwrap().as_deref(), Some("v2"));

        let bin_val: Vec<u8> = (0..4096).map(|i| (i & 0xFF) as u8).collect();
        conn.set_bytes(b"rs:bin", &bin_val).unwrap();
        assert_eq!(conn.get_bytes(b"rs:bin").unwrap().as_deref(), Some(bin_val.as_slice()));

        let _ = conn.del("rs:cnt").unwrap();
        assert_eq!(conn.incr("rs:cnt").unwrap(), 1);
        assert_eq!(conn.incr_by("rs:cnt", 9).unwrap(), 10);
        assert_eq!(conn.decr("rs:cnt").unwrap(), 9);

        assert_eq!(conn.hset("rs:h", "f1", "hv1").unwrap(), 1);
        assert_eq!(conn.hget("rs:h", "f1").unwrap().as_deref(), Some("hv1"));
        assert_eq!(conn.hdel("rs:h", &["f1"]).unwrap(), 1);
        assert_eq!(conn.hget("rs:h", "f1").unwrap(), None);

        // C-side zero-copy batch + ping_burst
        let mut batch = conn.batch().unwrap();
        batch.ping().unwrap().set("rs:b1", "bv1").unwrap().get("rs:b1").unwrap();
        let replies = batch.execute().unwrap();
        assert_eq!(
            replies,
            vec![
                Value::Bytes(b"PONG".to_vec()),
                Value::Bytes(b"OK".to_vec()),
                Value::Bytes(b"bv1".to_vec()),
            ]
        );
        assert_eq!(conn.ping_burst(16).unwrap(), 16);

        // Transparent auto-reconnect after server-side QUIT
        assert_eq!(conn.execute(&["QUIT"]).unwrap().as_str(), Some("OK"));
        thread::sleep(Duration::from_millis(50));
        conn.ping().expect("auto-reconnect ping");
        assert_eq!(conn.get("rs:k1").unwrap().as_deref(), Some("v2"));
    }

    // 2. Multi-threaded Send + Sync Pool
    {
        let pool = client.create_pool(4).expect("pool");
        let handles: Vec<_> = (0..4)
            .map(|t| {
                let p = pool.clone();
                thread::spawn(move || {
                    for i in 0..50 {
                        let k = format!("rs:pool:{t}:{i}");
                        p.execute(|c| {
                            c.set(&k, "ok")?;
                            assert_eq!(c.get(&k)?.as_deref(), Some("ok"));
                            Ok(())
                        })
                        .unwrap();
                    }
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
    }

    // 3. Pub/Sub across 2 RDMA connections
    {
        let mut sub = PubSub::connect(&host, base_port).unwrap();
        let mut pubc = PubSub::connect(&host, base_port).unwrap();
        sub.subscribe("rs:chan").unwrap();
        let delivered = pubc.publish("rs:chan", b"hello-rust-pubsub").unwrap();
        assert!(delivered >= 1);
        let msg = sub.poll(2000).unwrap().expect("expected message");
        assert_eq!(msg.kind, PubSubKind::Message);
        assert_eq!(msg.channel, "rs:chan");
        assert_eq!(msg.payload_str(), Some("hello-rust-pubsub"));
    }

    // 4. Sentinel master resolution
    {
        let master = Sentinel::resolve_master(&host, base_port, "mymaster", 5000).unwrap();
        assert_eq!(master.host, host);
        assert_eq!(master.port, base_port);
        let mut mc = Sentinel::connect_master(
            &[(&host, base_port)],
            "mymaster",
            RdmaOptions::defaults(),
        )
        .unwrap();
        mc.ping().unwrap();
    }

    // 5. Live 2-node Cluster MOVED and ASK redirects
    {
        let node_b_port = base_port + 1;
        let node_a_port = base_port + 2;
        let target_b = format!("{host}:{node_b_port}");
        let _node_b = start_mock_server(&bin, &host, node_b_port, &[]);
        let _node_a = start_mock_server(
            &bin,
            &host,
            node_a_port,
            &["--moved-target", &target_b, "--ask-target", &target_b],
        );

        assert_eq!(key_slot(b"foo"), 12182);
        let mut cluster = ClusterClient::connect(&host, node_a_port).unwrap();
        assert_eq!(cluster.node_count(), 1);

        cluster.set("local:rs", "on-a").unwrap();
        assert_eq!(cluster.get("local:rs").unwrap().as_deref(), Some("on-a"));
        assert_eq!(cluster.node_count(), 1);

        // MOVED -> discovers Node B, updates slot table, writes to Node B
        cluster.set("moved:rs_key", "on-b-moved").unwrap();
        assert_eq!(cluster.node_count(), 2);
        assert_eq!(cluster.get("moved:rs_key").unwrap().as_deref(), Some("on-b-moved"));

        // ASK -> sends ASKING + command to Node B
        cluster.set("ask:rs_key", "on-b-ask").unwrap();
        assert_eq!(cluster.get("ask:rs_key").unwrap().as_deref(), Some("on-b-ask"));

        // Confirm keys landed directly on Node B
        let mut direct_b = Client::new(&host, node_b_port).connect().unwrap();
        assert_eq!(direct_b.get("moved:rs_key").unwrap().as_deref(), Some("on-b-moved"));
        assert_eq!(direct_b.get("ask:rs_key").unwrap().as_deref(), Some("on-b-ask"));
        assert_eq!(direct_b.get("local:rs").unwrap(), None);
    }
}

#[test]
fn chaos_fragmentation_boundaries_binary_and_abrupt_qp_drop() {
    if !zettuce::is_available() {
        return;
    }
    let Some(host) = detect_active_rdma_ip() else {
        return;
    };
    let Some(bin) = find_mock_server_bin() else {
        return;
    };

    let port: u16 = 16515;
    let _srv = start_mock_server(&bin, &host, port, &[]);

    // 1. Tiny 16 KiB RX MR wrap-around + 1B/3B fragmented RDMA replies + binary safety
    let tiny = RdmaOptions::defaults().rx_buffer_size(16 * 1024);
    let mut conn = Client::with_options(&host, port, tiny).connect().unwrap();

    // Empty string vs None distinction
    conn.set("rs:empty", "").unwrap();
    assert_eq!(conn.get("rs:empty").unwrap().as_deref(), Some(""));
    assert_eq!(conn.get("rs:never_set").unwrap(), None);

    // Binary + embedded NUL + CRLF + fake RESP payload
    let mut poison: Vec<u8> = (0u8..=255u8).collect();
    poison.extend_from_slice(b"\r\n-ERR fake\r\n$-1\r\n+PONG\r\n");
    conn.set_bytes(b"rs:k\0\r\n", &poison).unwrap();
    assert_eq!(conn.get_bytes(b"rs:k\0\r\n").unwrap().as_deref(), Some(poison.as_slice()));

    // Boundary sizes around 16 KiB RX MR wrap
    for sz in [0usize, 1, 7, 256, 4096, 16375, 16383, 16384, 16385, 40000] {
        let payload = "R".repeat(sz);
        conn.set("rs:bnd", &payload).unwrap();
        assert_eq!(conn.get("rs:bnd").unwrap().as_deref(), Some(payload.as_str()));
    }

    // 1-byte fragmented RDMA replies splitting every byte of CRLF and bulk headers
    conn.execute(&["NEMESIS", "FRAGMENT", "1"]).unwrap();
    for i in 0..15 {
        let val = format!("rust-frag1-iter-{i}");
        conn.set("rs:f1", &val).unwrap();
        assert_eq!(conn.get("rs:f1").unwrap().as_deref(), Some(val.as_str()));
    }
    conn.execute(&["NEMESIS", "FRAGMENT", "0"]).unwrap();

    // 2. Abrupt mid-flight QP sever WITHOUT reply -> transparent auto-reconnect!
    conn.execute(&["NEMESIS", "DROP_NEXT", "1"]).unwrap();
    conn.ping().expect("auto-reconnect after abrupt mid-flight QP sever");
    conn.set("rs:after_drop", "alive").unwrap();
    assert_eq!(conn.get("rs:after_drop").unwrap().as_deref(), Some("alive"));
}
