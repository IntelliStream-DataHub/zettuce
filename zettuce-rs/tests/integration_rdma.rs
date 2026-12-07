//! Live end-to-end Rust RDMA integration tests over real RDMA hardware (`mlx4_0` / SoftRoCE).

use std::fs;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use zettuce::{
    key_slot, Client, ClusterClient, Credentials, CredentialsProvider, Error, MasterReplicaPool,
    PubSub, PubSubKind, RdmaOptions, ReadFrom, Sentinel, SentinelPool, TlsOptions, TlsVerifyMode,
    TlsVersion, Transport, Value,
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

fn start_fake_resp_server() -> (MockServer, u16) {
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let script = manifest.join("../tests/fake_resp_server.py");
    let mut cmd = Command::new("python3");
    cmd.arg(&script).args(["--host", "127.0.0.1", "--port", "0"]);
    cmd.stdout(Stdio::piped()).stderr(Stdio::inherit());
    let mut child = cmd.spawn().expect("spawn fake_resp_server.py");
    let stdout = child.stdout.take().expect("stdout piped");
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    reader.read_line(&mut line).expect("read fake ready line");
    let parts: Vec<&str> = line.split_whitespace().collect();
    assert!(
        parts.len() >= 3 && parts[0] == "FAKE_RESP_SERVER_READY",
        "unexpected fake_resp_server output: {line}"
    );
    let port: u16 = parts[2].parse().expect("parse fake server port");
    (MockServer { child }, port)
}

#[test]
fn phase2_retries_cluster_and_transactions() {
    use zettuce::{RetryPolicy, Transport};

    let (_srv, port) = start_fake_resp_server();
    let ctl_opts = RdmaOptions {
        transport: Transport::Tcp,
        io_timeout_ms: 3000,
        ..RdmaOptions::defaults()
    };
    let mut ctl = Client::with_options("127.0.0.1", port, ctl_opts).connect().expect("connect ctl");

    // RT-1: SAFE_ONLY and NONE must not duplicate INCR, LPUSH, or HSET on drop or late reply.
    for pol in [RetryPolicy::SafeOnly, RetryPolicy::None] {
        ctl.execute(&["FAKE", "RESET"]).expect("reset");
        let opts = RdmaOptions {
            transport: Transport::Tcp,
            retry_policy: pol,
            io_timeout_ms: 250,
            ..RdmaOptions::defaults()
        };
        let mut c = Client::with_options("127.0.0.1", port, opts).connect().expect("connect c");

        let k_incr = format!("rt1:incr:{pol:?}");
        ctl.execute(&["FAKE", "APPLY_AND_DROP", "INCR"]).unwrap();
        assert!(c.incr(&k_incr).is_err(), "INCR must fail on drop ({pol:?})");
        assert_eq!(ctl.get(&k_incr).unwrap().as_deref(), Some("1"));

        let k_list = format!("rt1:list:{pol:?}");
        ctl.execute(&["FAKE", "APPLY_AND_DROP", "LPUSH"]).unwrap();
        assert!(c.lpush(&k_list, &["a"]).is_err(), "LPUSH must fail on drop ({pol:?})");
        assert_eq!(ctl.execute(&["LLEN", &k_list]).unwrap().as_i64(), Some(1));

        let k_hash = format!("rt1:h:{pol:?}");
        ctl.execute(&["FAKE", "APPLY_AND_DROP", "HSET"]).unwrap();
        assert!(c.hset(&k_hash, "f", "v").is_err(), "HSET must fail on drop ({pol:?})");
        assert_eq!(ctl.execute(&["FAKE", "COUNT", "HSET"]).unwrap().as_i64(), Some(1));

        // Late reply after timeout
        let k_late = format!("rt1:late:{pol:?}");
        ctl.execute(&["FAKE", "DELAY_REPLY", "600", "LPUSH"]).unwrap();
        assert!(c.lpush(&k_late, &["x"]).is_err(), "late LPUSH must time out ({pol:?})");
        assert_eq!(ctl.execute(&["LLEN", &k_late]).unwrap().as_i64(), Some(1));

        if matches!(pol, RetryPolicy::None) {
            ctl.execute(&["FAKE", "APPLY_AND_DROP", "PING"]).unwrap();
            assert!(c.ping().is_err(), "PING must not retry under None");
            ctl.execute(&["FAKE", "APPLY_AND_DROP", "HGET"]).unwrap();
            assert!(c.hget(&k_hash, "f").is_err(), "HGET must not retry under None");
            ctl.execute(&["FAKE", "APPLY_AND_DROP", "PING"]).unwrap();
            assert!(c.ping_burst(1).is_err(), "ping_burst must not retry under None");
        }
    }

    // RT-2: ClusterClient honours retry_policy.
    ctl.execute(&["FAKE", "RESET"]).unwrap();
    let cl_opts = RdmaOptions {
        transport: Transport::Tcp,
        retry_policy: RetryPolicy::SafeOnly,
        io_timeout_ms: 2000,
        ..RdmaOptions::defaults()
    };
    let cl = ClusterClient::connect_with_options("127.0.0.1", port, cl_opts).expect("cluster connect");
    ctl.execute(&["FAKE", "APPLY_AND_DROP", "INCRBY"]).unwrap();
    assert!(cl.incr_by("rt2:rcnt", 1).is_err(), "cluster INCRBY must fail on drop under SafeOnly");
    assert_eq!(ctl.get("rt2:rcnt").unwrap().as_deref(), Some("1"));

    // RT-3 (D2): Never continue MULTI or WATCH on a new connection.
    ctl.execute(&["FAKE", "RESET"]).unwrap();
    let tx_opts = RdmaOptions {
        transport: Transport::Tcp,
        retry_policy: RetryPolicy::Always,
        io_timeout_ms: 2000,
        ..RdmaOptions::defaults()
    };
    let mut c = Client::with_options("127.0.0.1", port, tx_opts).connect().expect("connect tx");
    c.multi().unwrap();
    ctl.execute(&["FAKE", "DROP_NEXT", "SET"]).unwrap();
    assert!(c.set("rt3:a", "1").is_err());
    assert!(c.set("rt3:b", "2").is_err());
    assert_eq!(ctl.get("rt3:a").unwrap(), None);
    assert_eq!(ctl.get("rt3:b").unwrap(), None);
    assert!(c.discard().is_err());
    c.set("rt3:c", "3").unwrap();
    assert_eq!(ctl.get("rt3:c").unwrap().as_deref(), Some("3"));

    // Repeat with WATCH and no MULTI.
    c.execute(&["WATCH", "rt3:c"]).unwrap();
    ctl.execute(&["FAKE", "DROP_NEXT", "GET"]).unwrap();
    assert!(c.get("rt3:c").is_err());
    assert!(c.set("rt3:after_watch", "bad").is_err());
    assert_eq!(ctl.get("rt3:after_watch").unwrap(), None);
    assert!(c.discard().is_err());
    c.set("rt3:ok", "yes").unwrap();
    assert_eq!(ctl.get("rt3:ok").unwrap().as_deref(), Some("yes"));

    // Dropped EXEC under Always must NOT retry EXEC on a fresh connection.
    ctl.execute(&["FAKE", "CLEAR_LOG"]).unwrap();
    c.multi().unwrap();
    c.set("rt3:exec_k", "exec_v").unwrap();
    ctl.execute(&["FAKE", "APPLY_AND_DROP", "EXEC"]).unwrap();
    assert!(c.exec().is_err(), "dropped EXEC must fail with transport error under Always");
    assert_eq!(ctl.execute(&["FAKE", "COUNT", "EXEC"]).unwrap().as_i64(), Some(1));
    c.set("rt3:after_exec", "ok").unwrap();
}

#[test]
fn phase3_cluster_thread_safety_cl1() {
    let (_srv, port) = start_fake_resp_server();
    let opts = RdmaOptions::tcp().io_timeout_ms(5000);
    let cluster = Arc::new(ClusterClient::connect_with_options("127.0.0.1", port, opts).unwrap());

    let mut keys = Vec::new();
    let mut vals = Vec::new();
    for t in 0..8usize {
        let key = format!("rscl1:k{t}");
        let sz = if t % 2 == 0 { 3 * 1024 } else { 900 * 1024 };
        let val: String = (0..sz)
            .map(|i| (b'A' + ((t * 5 + i) % 26) as u8) as char)
            .collect();
        cluster.set(&key, &val).unwrap();
        keys.push(key);
        vals.push(val);
    }
    cluster
        .execute("rscl1:list", &["LPUSH", "rscl1:list", "x3", "x2", "x1"])
        .unwrap();

    let mut handles = Vec::new();
    for t in 0..8usize {
        let cl = Arc::clone(&cluster);
        let key = keys[t].clone();
        let expected = vals[t].clone();
        let iters = if expected.len() > 100_000 { 20 } else { 80 };
        handles.push(thread::spawn(move || {
            for i in 0..iters {
                let got = cl.get(&key).unwrap();
                assert_eq!(got.as_deref(), Some(expected.as_str()));
                if (i & 7) == 0 {
                    let arr = cl
                        .execute("rscl1:list", &["LRANGE", "rscl1:list", "0", "-1"])
                        .unwrap();
                    assert_eq!(
                        arr,
                        Value::Array(vec![
                            Value::Bytes(b"x1".to_vec()),
                            Value::Bytes(b"x2".to_vec()),
                            Value::Bytes(b"x3".to_vec()),
                        ])
                    );
                }
            }
        }));
    }
    for h in handles {
        h.join().expect("CL-1 worker thread panicked");
    }

    // Verify rc < 0 transport error text is populated from caller-owned ReplyGuard and freed cleanly.
    let mut ctl = Client::with_options("127.0.0.1", port, RdmaOptions::tcp()).connect().unwrap();
    let cl_no_retry = ClusterClient::connect_with_options(
        "127.0.0.1",
        port,
        RdmaOptions::tcp().retry_policy(zettuce::RetryPolicy::None).io_timeout_ms(2000),
    )
    .unwrap();
    ctl.execute(&["FAKE", "APPLY_AND_DROP", "GET"]).unwrap();
    let err = cl_no_retry.execute("rscl1:err", &["GET", "rscl1:err"]).unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("cluster exec failed: ") && msg.len() > "cluster exec failed: ".len() + 5,
        "expected non-empty error detail, got: {msg}"
    );
}

#[test]
fn phase4_abandoned_batch_drop_lc4() {
    let (_srv, port) = start_fake_resp_server();
    let mut conn = Client::with_options("127.0.0.1", port, RdmaOptions::tcp())
        .connect()
        .unwrap();

    // Queue commands into a Batch and drop it without calling execute().
    {
        let mut batch = conn.batch().unwrap();
        batch.set("lc4:rs_abandoned", "never").unwrap();
        batch.ping().unwrap();
    } // Drop resets the C batch buffer.

    conn.ping().unwrap();
    assert_eq!(conn.get("lc4:rs_abandoned").unwrap(), None);

    // Subsequent batch on the same connection contains ONLY its own command.
    let mut b2 = conn.batch().unwrap();
    b2.ping().unwrap();
    let replies = b2.execute().unwrap();
    assert_eq!(replies, vec![Value::Bytes(b"PONG".to_vec())]);
}

#[test]
fn phase5_security_se4_se6() {
    let (_srv, port) = start_fake_resp_server();

    // SE-6: Password must be redacted in Debug output for RdmaOptions and Client.
    let secret = "s3cr3t-p@ssword-do-not-log";
    let opts = RdmaOptions::tcp().auth(Some("alice".into()), secret);
    let opts_dbg = format!("{opts:?}");
    assert!(
        !opts_dbg.contains(secret),
        "RdmaOptions Debug leaked password: {opts_dbg}"
    );
    assert!(
        opts_dbg.contains("[REDACTED]"),
        "RdmaOptions Debug missing [REDACTED]: {opts_dbg}"
    );
    let client = Client::with_options("127.0.0.1", port, opts.clone());
    let client_dbg = format!("{client:?}");
    assert!(
        !client_dbg.contains(secret),
        "Client Debug leaked password: {client_dbg}"
    );
    assert!(client_dbg.contains("[REDACTED]"));

    // SE-6: NUL byte in credentials must return Error::InvalidArg (no panic, no silent unauth).
    let nul_pass = RdmaOptions::tcp().auth(Some("alice".into()), "abc\0def");
    assert!(matches!(
        Client::with_options("127.0.0.1", port, nul_pass.clone()).connect(),
        Err(Error::InvalidArg(_))
    ));
    assert!(matches!(
        ClusterClient::connect_with_options("127.0.0.1", port, nul_pass),
        Err(Error::InvalidArg(_))
    ));
    let nul_user = RdmaOptions::tcp().auth(Some("al\0ice".into()), "secret");
    assert!(matches!(
        Client::with_options("127.0.0.1", port, nul_user.clone()).connect(),
        Err(Error::InvalidArg(_))
    ));
    assert!(matches!(
        ClusterClient::connect_with_options("127.0.0.1", port, nul_user),
        Err(Error::InvalidArg(_))
    ));

    // SE-4: Reject 0, negative, and overflowing expiries without storing the key.
    let mut conn = Client::with_options("127.0.0.1", port, RdmaOptions::tcp())
        .connect()
        .unwrap();
    for bad_sec in [0i64, -1, i64::MIN, i64::MAX / 2] {
        assert!(
            matches!(conn.set_ex("se4:rs_ex", bad_sec, "nope"), Err(Error::InvalidArg(_))),
            "set_ex({bad_sec}) should fail with InvalidArg"
        );
    }
    for bad_ms in [0i64, -1, i64::MIN] {
        assert!(
            matches!(conn.set_px("se4:rs_px", bad_ms, "nope"), Err(Error::InvalidArg(_))),
            "set_px({bad_ms}) should fail with InvalidArg"
        );
    }
    assert_eq!(conn.get("se4:rs_ex").unwrap(), None);
    assert_eq!(conn.get("se4:rs_px").unwrap(), None);
    conn.set_px("se4:rs_good", 60_000, "ok").unwrap();
    assert!(conn.ttl("se4:rs_good").unwrap() > 0);

    // SE-6: Sentinel authentication via resolve_master_with_auth and connect_master_with_auth.
    let (_sent_srv, sent_port) = start_fake_resp_server();
    {
        let mut sctl = Client::with_options("127.0.0.1", sent_port, RdmaOptions::tcp())
            .connect()
            .unwrap();
        let port_s = port.to_string();
        sctl.execute(&["FAKE", "SET_SENTINEL_MASTER", "mymaster", "127.0.0.1", &port_s])
            .unwrap();
        sctl.execute(&["FAKE", "REQUIRE_AUTH", "suser", "spass"])
            .unwrap();
    }
    assert!(Sentinel::resolve_master_with_auth(
        "127.0.0.1",
        sent_port,
        "mymaster",
        2000,
        Transport::Tcp,
        None,
        None,
    )
    .is_err());
    let hp = Sentinel::resolve_master_with_auth(
        "127.0.0.1",
        sent_port,
        "mymaster",
        2000,
        Transport::Tcp,
        Some("suser"),
        Some("spass"),
    )
    .unwrap();
    assert_eq!(hp.host, "127.0.0.1");
    assert_eq!(hp.port, port);

    let mut mc = Sentinel::connect_master_with_auth(
        &[("127.0.0.1", sent_port)],
        "mymaster",
        RdmaOptions::tcp(),
        Some("suser"),
        Some("spass"),
    )
    .unwrap();
    mc.ping().unwrap();
}

#[test]
fn phase6_pool_session_eviction_pl1() {
    let (_srv, port) = start_fake_resp_server();
    let client = Client::with_options("127.0.0.1", port, RdmaOptions::tcp());
    let pool = client.create_pool(1).unwrap();

    // Clean connection reused (same CLIENT ID)
    let clean_id1 = {
        let mut c = pool.get().unwrap();
        c.execute(&["CLIENT", "ID"]).unwrap().as_i64().unwrap()
    };
    let clean_id2 = {
        let mut c = pool.get().unwrap();
        c.execute(&["CLIENT", "ID"]).unwrap().as_i64().unwrap()
    };
    assert_eq!(clean_id1, clean_id2, "clean connection should be reused");

    // Cleanly completed MULTI..SET..EXEC without session mutations must also reuse the same connection.
    {
        let mut c = pool.get().unwrap();
        c.execute(&["MULTI"]).unwrap();
        c.set("pl1:rs_clean_tx", "v").unwrap();
        c.execute(&["EXEC"]).unwrap();
    }
    let clean_id3 = {
        let mut c = pool.get().unwrap();
        c.execute(&["CLIENT", "ID"]).unwrap().as_i64().unwrap()
    };
    assert_eq!(clean_id2, clean_id3, "clean MULTI..EXEC should reuse connection");

    let mut prev_id = clean_id3;

    // 1. SELECT db mutation
    {
        let mut c = pool.get().unwrap();
        c.execute(&["SELECT", "2"]).unwrap();
        c.set("pl1:rs_db2", "in_db2").unwrap();
    }
    {
        let mut c = pool.get().unwrap();
        let id = c.execute(&["CLIENT", "ID"]).unwrap().as_i64().unwrap();
        assert_ne!(id, prev_id, "SELECT must evict dirty connection");
        assert_eq!(c.get("pl1:rs_db2").unwrap(), None, "next borrower back on DB 0");
        prev_id = id;
    }

    // 2. WATCH mutation
    {
        let mut c = pool.get().unwrap();
        c.execute(&["WATCH", "pl1:rs_w"]).unwrap();
    }
    {
        let mut c = pool.get().unwrap();
        let id = c.execute(&["CLIENT", "ID"]).unwrap().as_i64().unwrap();
        assert_ne!(id, prev_id, "WATCH must evict dirty connection");
        assert!(!c.has_watch());
        prev_id = id;
    }

    // 3. MULTI mutation (batched)
    {
        let mut c = pool.get().unwrap();
        let mut b = c.batch().unwrap();
        b.command(&["MULTI"]).unwrap().set("pl1:rs_tx", "1").unwrap();
        b.execute().unwrap();
    }
    {
        let mut c = pool.get().unwrap();
        let id = c.execute(&["CLIENT", "ID"]).unwrap().as_i64().unwrap();
        assert_ne!(id, prev_id, "MULTI must evict dirty connection");
        assert!(!c.in_transaction());
        c.ping().unwrap();
        prev_id = id;
    }

    // 4. AUTH mutation
    {
        let mut c = pool.get().unwrap();
        c.execute(&["AUTH", "otherpass"]).unwrap();
    }
    {
        let mut c = pool.get().unwrap();
        let id = c.execute(&["CLIENT", "ID"]).unwrap().as_i64().unwrap();
        assert_ne!(id, prev_id, "AUTH must evict dirty connection");
        prev_id = id;
    }

    // 5. SUBSCRIBE mutation
    {
        let mut c = pool.get().unwrap();
        c.execute(&["SUBSCRIBE", "pl1:rs_ch"]).unwrap();
    }
    {
        let mut c = pool.get().unwrap();
        let id = c.execute(&["CLIENT", "ID"]).unwrap().as_i64().unwrap();
        assert_ne!(id, prev_id, "SUBSCRIBE must evict dirty connection");
        assert!(!c.is_subscribed());
        c.ping().unwrap();
        prev_id = id;
    }

    // 6. CLIENT SETNAME mutation
    {
        let mut c = pool.get().unwrap();
        c.execute(&["CLIENT", "SETNAME", "dirty-rs"]).unwrap();
    }
    {
        let mut c = pool.get().unwrap();
        let id = c.execute(&["CLIENT", "ID"]).unwrap().as_i64().unwrap();
        assert_ne!(id, prev_id, "CLIENT SETNAME must evict dirty connection");
        assert_eq!(c.execute(&["CLIENT", "GETNAME"]).unwrap(), Value::Nil);
    }

    // Pool configured with database=1 + client_name reuses clean connections without false eviction
    let db1_opts = RdmaOptions::tcp().database(1).client_name("rs-base");
    let db1_pool = Client::with_options("127.0.0.1", port, db1_opts)
        .create_pool(1)
        .unwrap();
    let base_id1 = {
        let mut c = db1_pool.get().unwrap();
        assert_eq!(
            c.execute(&["CLIENT", "GETNAME"]).unwrap().into_string().unwrap(),
            "rs-base"
        );
        c.execute(&["CLIENT", "ID"]).unwrap().as_i64().unwrap()
    };
    let base_id2 = {
        let mut c = db1_pool.get().unwrap();
        c.execute(&["CLIENT", "ID"]).unwrap().as_i64().unwrap()
    };
    assert_eq!(base_id1, base_id2, "configured baseline should be reused");
}

#[test]
fn phase7_client_bugs_cb1_cb2_cb3_cb4() {
    let (_srv, port) = start_fake_resp_server();
    let opts = RdmaOptions::tcp().io_timeout_ms(2000);

    // CB-1 & CB-2: Pub/Sub pre-ack message is buffered and returned by poll(0);
    // subsequent empty poll(0) returns Ok(None) promptly.
    {
        let mut ctl = Client::with_options("127.0.0.1", port, opts.clone())
            .connect()
            .unwrap();
        ctl.execute(&["FAKE", "PUBSUB_MSG_BEFORE_ACK", "rcb1:ch", "rs-pre-ack"])
            .unwrap();
    }
    {
        let mut ps = PubSub::connect_with_options("127.0.0.1", port, opts.clone()).unwrap();
        ps.subscribe("rcb1:ch").unwrap();
        let msg = ps.poll(0).unwrap().expect("CB-1 buffered pre-ack message");
        assert_eq!(msg.kind, PubSubKind::Message);
        assert_eq!(msg.channel, "rcb1:ch");
        assert_eq!(msg.payload, b"rs-pre-ack");

        let t0 = std::time::Instant::now();
        let empty = ps.poll(0).unwrap();
        assert!(empty.is_none(), "CB-2 empty poll(0) must return None");
        assert!(
            t0.elapsed() < Duration::from_millis(200),
            "CB-2 poll(0) must not spin for io_timeout ({:?})",
            t0.elapsed()
        );
    }

    // CB-3 & CB-4: WRONGTYPE returns Error::Server on typed commands, and Value::Error inside Batch/EXEC.
    let mut conn = Client::with_options("127.0.0.1", port, opts.clone())
        .connect()
        .unwrap();
    conn.execute(&["LPUSH", "rcb3:list", "elem"]).unwrap();

    match conn.get("rcb3:list") {
        Err(Error::Server(m)) => assert!(m.contains("WRONGTYPE"), "got: {m}"),
        other => panic!("CB-3 get(list) expected Error::Server, got {other:?}"),
    }
    match conn.incr("rcb3:list") {
        Err(Error::Server(m)) => assert!(m.contains("WRONGTYPE"), "got: {m}"),
        other => panic!("CB-3 incr(list) expected Error::Server, got {other:?}"),
    }
    match conn.hget("rcb3:list", "f") {
        Err(Error::Server(m)) => assert!(m.contains("WRONGTYPE"), "got: {m}"),
        other => panic!("CB-3 hget(list) expected Error::Server, got {other:?}"),
    }
    conn.ping().expect("CB-3 connection stays healthy after Error::Server");

    // Cluster typed wrappers also return Error::Server on WRONGTYPE
    let cluster = ClusterClient::connect_with_options("127.0.0.1", port, opts.clone()).unwrap();
    match cluster.get("rcb3:list") {
        Err(Error::Server(m)) => assert!(m.contains("WRONGTYPE"), "got: {m}"),
        other => panic!("CB-3 cluster.get expected Error::Server, got {other:?}"),
    }
    match cluster.incr_by("rcb3:list", 1) {
        Err(Error::Server(m)) => assert!(m.contains("WRONGTYPE"), "got: {m}"),
        other => panic!("CB-3 cluster.incr_by expected Error::Server, got {other:?}"),
    }

    // CB-4: Batch preserves all sibling replies when one command fails with WRONGTYPE
    let mut batch = conn.batch().unwrap();
    batch
        .set("rcb4:k1", "v1")
        .unwrap()
        .command(&["INCR", "rcb3:list"])
        .unwrap()
        .get("rcb4:k1")
        .unwrap();
    let res = batch.execute().unwrap();
    assert_eq!(res.len(), 3);
    assert_eq!(res[0], Value::Bytes(b"OK".to_vec()));
    assert!(
        res[1].as_error().map(|e| e.contains("WRONGTYPE")).unwrap_or(false),
        "CB-4 batch[1] expected Value::Error(WRONGTYPE), got {:?}",
        res[1]
    );
    assert_eq!(res[2], Value::Bytes(b"v1".to_vec()));

    // CB-4: MULTI/EXEC preserves all sibling replies when one command fails with WRONGTYPE
    conn.execute(&["MULTI"]).unwrap();
    conn.execute(&["SET", "rcb4:txk", "txv"]).unwrap();
    conn.execute(&["INCR", "rcb3:list"]).unwrap();
    conn.execute(&["GET", "rcb4:txk"]).unwrap();
    let exec_val = conn.execute(&["EXEC"]).unwrap();
    let Value::Array(items) = exec_val else {
        panic!("expected EXEC array, got {exec_val:?}");
    };
    assert_eq!(items.len(), 3);
    assert_eq!(items[0], Value::Bytes(b"OK".to_vec()));
    assert!(
        items[1].as_error().map(|e| e.contains("WRONGTYPE")).unwrap_or(false),
        "CB-4 EXEC[1] expected Value::Error(WRONGTYPE), got {:?}",
        items[1]
    );
    assert_eq!(items[2], Value::Bytes(b"txv".to_vec()));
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
        let cluster = ClusterClient::connect(&host, node_a_port).unwrap();
        assert_eq!(cluster.node_count(), 1);

        cluster.set("local:rs", "on-a").unwrap();
        assert_eq!(cluster.get("local:rs").unwrap().as_deref(), Some("on-a"));
        assert_eq!(cluster.node_count(), 1);

        // ASK -> sends ASKING + command to Node B (one-shot redirect; Node A remains in slot table)
        cluster.set("ask:rs_key", "on-b-ask").unwrap();
        assert_eq!(cluster.node_count(), 2);
        assert_eq!(cluster.get("ask:rs_key").unwrap().as_deref(), Some("on-b-ask"));

        // MOVED -> discovers Node B, refreshes full topology from Node B (pruning Node A), writes to Node B
        cluster.set("moved:rs_key", "on-b-moved").unwrap();
        assert_eq!(cluster.node_count(), 1);
        assert_eq!(cluster.get("moved:rs_key").unwrap().as_deref(), Some("on-b-moved"));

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

fn start_fake_resp_server_tls(
    tls_cert: Option<&str>,
    tls_key: Option<&str>,
    tls_ca: Option<&str>,
    require_auth: Option<&str>,
) -> (MockServer, u16) {
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let script = manifest.join("../tests/fake_resp_server.py");
    let mut cmd = Command::new("python3");
    cmd.arg(&script)
        .args(["--host", "127.0.0.1", "--port", "0"])
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    if let (Some(cert), Some(key)) = (tls_cert, tls_key) {
        cmd.args(["--tls-cert", cert, "--tls-key", key]);
    }
    if let Some(ca) = tls_ca {
        cmd.args(["--tls-ca", ca]);
    }
    if let Some(auth) = require_auth {
        cmd.args(["--require-auth", auth]);
    }
    let mut child = cmd.spawn().expect("spawn fake_resp_server.py");
    let stdout = child.stdout.take().unwrap();
    let mut line = String::new();
    BufReader::new(stdout).read_line(&mut line).unwrap();
    assert!(
        line.starts_with("FAKE_RESP_SERVER_READY "),
        "fake_resp_server failed to start: {line}"
    );
    let port: u16 = line.split_whitespace().nth(2).unwrap().parse().unwrap();
    (MockServer { child }, port)
}

#[test]
fn tls_mtls_and_credential_rotation() {
    assert!(zettuce::is_tls_available(), "OpenSSL runtime must be available");

    let cert_dir = std::env::temp_dir().join(format!("zettuce_rs_tls_{}", std::process::id()));
    let _ = fs::remove_dir_all(&cert_dir);
    let manifest = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let gen_script = manifest.join("../tests/gen_test_certs.py");
    let status = Command::new("python3")
        .arg(&gen_script)
        .arg(&cert_dir)
        .status()
        .expect("run gen_test_certs.py");
    assert!(status.success(), "gen_test_certs.py failed");

    let ca_crt = cert_dir.join("ca.crt").to_string_lossy().into_owned();
    let other_ca = cert_dir.join("other_ca.crt").to_string_lossy().into_owned();
    let srv_crt = cert_dir.join("server.crt").to_string_lossy().into_owned();
    let srv_key = cert_dir.join("server.key").to_string_lossy().into_owned();
    let cli_crt = cert_dir.join("client.crt").to_string_lossy().into_owned();
    let cli_key = cert_dir.join("client.key").to_string_lossy().into_owned();

    let (_tls_srv, tls_port) =
        start_fake_resp_server_tls(Some(&srv_crt), Some(&srv_key), None, None);
    let (_mtls_srv, mtls_port) = start_fake_resp_server_tls(
        Some(&srv_crt),
        Some(&srv_key),
        Some(&ca_crt),
        Some("rsrot:pw-1"),
    );

    let full_tls = TlsOptions::defaults()
        .ca_cert_file(&ca_crt)
        .verify_mode(TlsVerifyMode::Full)
        .min_version(TlsVersion::Tls12);

    // 1. Refuse RDMA when TLS is enabled
    assert!(Client::with_options(
        "127.0.0.1",
        tls_port,
        RdmaOptions::defaults().tls(full_tls.clone()),
    )
    .connect()
    .is_err());

    // 2. IP SAN + AUTO routes to TLS-TCP on tcp_fallback_port (even when primary RDMA port is closed)
    let dead_port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let mut conn = Client::with_options(
        "127.0.0.1",
        dead_port,
        RdmaOptions::auto(tls_port).tls(full_tls.clone()),
    )
    .connect()
    .unwrap();
    assert!(conn.is_tls());
    conn.set("rstls:k", "v-tls").unwrap();
    conn.reconnect().unwrap();
    assert_eq!(conn.get("rstls:k").unwrap().as_deref(), Some("v-tls"));
    drop(conn);

    // 3. TLS 1.3 + DNS SNI ("localhost")
    let sni_tls = TlsOptions::defaults()
        .ca_cert_file(&ca_crt)
        .sni_host("localhost")
        .min_version(TlsVersion::Tls13);
    let mut c_sni = Client::with_options(
        "127.0.0.1",
        tls_port,
        RdmaOptions::tcp().tls(sni_tls),
    )
    .connect()
    .unwrap();
    c_sni.ping().unwrap();
    drop(c_sni);

    // 4. Wrong SNI fails Full, passes CaOnly
    let wrong_sni = TlsOptions::defaults()
        .ca_cert_file(&ca_crt)
        .sni_host("wrong.example.com");
    assert!(Client::with_options(
        "127.0.0.1",
        tls_port,
        RdmaOptions::tcp().tls(wrong_sni.clone()),
    )
    .connect()
    .is_err());
    let mut c_ca = Client::with_options(
        "127.0.0.1",
        tls_port,
        RdmaOptions::tcp().tls(wrong_sni.verify_mode(TlsVerifyMode::CaOnly)),
    )
    .connect()
    .unwrap();
    c_ca.ping().unwrap();
    drop(c_ca);

    // 5. Untrusted CA fails Full, passes None
    assert!(Client::with_options(
        "127.0.0.1",
        tls_port,
        RdmaOptions::tcp().tls(TlsOptions::defaults().ca_cert_file(&other_ca)),
    )
    .connect()
    .is_err());
    let mut c_none = Client::with_options(
        "127.0.0.1",
        tls_port,
        RdmaOptions::tcp().tls(
            TlsOptions::defaults()
                .ca_cert_file(&other_ca)
                .verify_mode(TlsVerifyMode::None),
        ),
    )
    .connect()
    .unwrap();
    c_none.ping().unwrap();
    drop(c_none);

    // 6. mTLS + dynamic CredentialsProvider rotation across reconnect, Cluster, Sentinel, and panic safety
    let mtls = TlsOptions::defaults()
        .ca_cert_file(&ca_crt)
        .client_cert(&cli_crt, &cli_key);
    let active_pass = Arc::new(std::sync::Mutex::new("pw-1".to_string()));
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let pass_c = Arc::clone(&active_pass);
    let calls_c = Arc::clone(&calls);
    let provider: CredentialsProvider = Arc::new(move || {
        calls_c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let p = pass_c.lock().unwrap().clone();
        Ok(Credentials::new(Some("rsrot".to_string()), p))
    });
    let mut rot_opts = RdmaOptions::tcp().tls(mtls.clone());
    rot_opts.credentials_provider = Some(Arc::clone(&provider));

    let mut mc = Client::with_options("127.0.0.1", mtls_port, rot_opts.clone())
        .connect()
        .unwrap();
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    mc.set("rsrot:k", "v1").unwrap();

    mc.execute(&["FAKE", "REQUIRE_AUTH", "rsrot", "pw-2"]).unwrap();
    *active_pass.lock().unwrap() = "pw-2".to_string();
    mc.reconnect().unwrap();
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    assert_eq!(mc.get("rsrot:k").unwrap().as_deref(), Some("v1"));

    // Cluster & Sentinel over mTLS + CredentialsProvider
    let mp_s = mtls_port.to_string();
    mc.execute(&["FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", &mp_s])
        .unwrap();
    mc.execute(&["FAKE", "SET_SENTINEL_MASTER", "rs-tls-m", "127.0.0.1", &mp_s])
        .unwrap();

    let cl = ClusterClient::connect_with_options("127.0.0.1", mtls_port, rot_opts).unwrap();
    cl.set("rscl:tls", "ok-cl").unwrap();
    assert_eq!(cl.get("rscl:tls").unwrap().as_deref(), Some("ok-cl"));
    drop(cl);

    let hp = Sentinel::resolve_master_tls(
        "127.0.0.1",
        mtls_port,
        "rs-tls-m",
        3000,
        Transport::Tcp,
        None,
        None,
        Some(&mtls),
        Some(&provider),
    )
    .unwrap();
    assert_eq!(hp.host, "127.0.0.1");
    assert_eq!(hp.port, mtls_port);

    // Panicking provider must fail cleanly without aborting the process
    let panic_opts = RdmaOptions::tcp()
        .tls(mtls)
        .credentials_provider(|| -> zettuce::Result<Credentials> { panic!("boom in cred provider") });
    assert!(Client::with_options("127.0.0.1", mtls_port, panic_opts)
        .connect()
        .is_err());

    drop(mc);
    let _ = fs::remove_dir_all(&cert_dir);
}

#[test]
fn phase2_read_from_and_live_sentinel_failover() {
    let (_sm1, pm1) = start_fake_resp_server_tls(None, None, None, None);
    let (_sm2, pm2) = start_fake_resp_server_tls(None, None, None, None);
    let (_sr1, pr1) = start_fake_resp_server_tls(None, None, None, None);
    let (_sr2, pr2) = start_fake_resp_server_tls(None, None, None, None);
    let (_ss, ps) = start_fake_resp_server_tls(None, None, None, None);

    let tcp = RdmaOptions::tcp();
    let mut ctl_m1 = Client::with_options("127.0.0.1", pm1, tcp.clone()).connect().unwrap();
    let mut ctl_m2 = Client::with_options("127.0.0.1", pm2, tcp.clone()).connect().unwrap();
    let mut ctl_r1 = Client::with_options("127.0.0.1", pr1, tcp.clone()).connect().unwrap();
    let mut ctl_r2 = Client::with_options("127.0.0.1", pr2, tcp.clone()).connect().unwrap();
    let mut ctl_s = Client::with_options("127.0.0.1", ps, tcp.clone()).connect().unwrap();

    ctl_m1.set("rf:k", "from-m1").unwrap();
    ctl_m2.set("rf:k", "from-m2").unwrap();
    ctl_r1.set("rf:k", "from-r1").unwrap();
    ctl_r2.set("rf:k", "from-r2").unwrap();

    let pm1_s = pm1.to_string();
    let pm2_s = pm2.to_string();
    let pr1_s = pr1.to_string();
    let pr2_s = pr2.to_string();

    // 1. Standalone MasterReplicaPool via INFO REPLICATION discovery
    ctl_m1
        .execute(&["FAKE", "SET_INFO_REPLICAS", "127.0.0.1", &pr1_s, "127.0.0.1", &pr2_s])
        .unwrap();
    let mr_opts = RdmaOptions::tcp().read_from(ReadFrom::ReplicaPreferred);
    let mr = MasterReplicaPool::discover_from_master("127.0.0.1", pm1, mr_opts.clone(), 2).unwrap();
    assert_eq!(mr.replicas().len(), 2);
    let (mut saw_r1, mut saw_r2) = (0, 0);
    for _ in 0..6 {
        match mr.get("rf:k").unwrap().as_deref() {
            Some("from-r1") => saw_r1 += 1,
            Some("from-r2") => saw_r2 += 1,
            other => panic!("unexpected mr read: {other:?}"),
        }
    }
    assert!(saw_r1 >= 2 && saw_r2 >= 2);
    mr.set("rsmr:w", "on-m1").unwrap();
    assert_eq!(ctl_m1.get("rsmr:w").unwrap().as_deref(), Some("on-m1"));
    drop(mr);

    // Regression: strict ReadFrom::Replica with 1 dead + 1 live replica fails over to live replica (never master)
    let dead_rep_port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let strict_rep_opts = RdmaOptions::tcp()
        .read_from(ReadFrom::Replica)
        .connect_timeout_ms(500);
    let strict_mr = MasterReplicaPool::new(
        zettuce::HostPort { host: "127.0.0.1".into(), port: pm1 },
        vec![
            zettuce::HostPort { host: "127.0.0.1".into(), port: dead_rep_port },
            zettuce::HostPort { host: "127.0.0.1".into(), port: pr1 },
        ],
        strict_rep_opts,
        2,
    )
    .unwrap();
    for _ in 0..6 {
        assert_eq!(strict_mr.get("rf:k").unwrap().as_deref(), Some("from-r1"));
    }
    drop(strict_mr);

    // 2. Cluster ReadFrom with READONLY enforcement
    ctl_m1
        .execute(&["FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", &pm1_s])
        .unwrap();
    ctl_m1
        .execute(&[
            "FAKE",
            "SET_CLUSTER_SLOT_REPLICAS",
            "0",
            "16383",
            "127.0.0.1",
            &pr1_s,
            "127.0.0.1",
            &pr2_s,
        ])
        .unwrap();
    ctl_r1.execute(&["FAKE", "SET_REPLICA", "127.0.0.1", &pm1_s]).unwrap();
    ctl_r2.execute(&["FAKE", "SET_REPLICA", "127.0.0.1", &pm1_s]).unwrap();

    let cl = ClusterClient::connect_with_options("127.0.0.1", pm1, mr_opts.clone()).unwrap();
    assert_eq!(cl.read_from(), ReadFrom::ReplicaPreferred);
    let (mut c_r1, mut c_r2) = (0, 0);
    for _ in 0..6 {
        match cl.get("rf:k").unwrap().as_deref() {
            Some("from-r1") => c_r1 += 1,
            Some("from-r2") => c_r2 += 1,
            other => panic!("unexpected cluster read: {other:?}"),
        }
    }
    assert!(c_r1 >= 2 && c_r2 >= 2);
    cl.set("rscl:w", "ok-m1").unwrap();
    assert_eq!(ctl_m1.get("rscl:w").unwrap().as_deref(), Some("ok-m1"));
    cl.set_read_from(ReadFrom::Master).unwrap();
    assert_eq!(cl.get("rf:k").unwrap().as_deref(), Some("from-m1"));
    drop(cl);

    // 3. Live SentinelPool failover (+switch-master) + replica reads
    ctl_r1.execute(&["FAKE", "SET_REPLICA", "OFF"]).unwrap();
    ctl_s
        .execute(&["FAKE", "SET_SENTINEL_MASTER", "rsmaster", "127.0.0.1", &pm1_s])
        .unwrap();
    ctl_s
        .execute(&[
            "FAKE",
            "SET_SENTINEL_REPLICAS",
            "rsmaster",
            "127.0.0.1",
            &pr1_s,
            "slave",
            "127.0.0.1",
            "6397",
            "slave,s_down",
        ])
        .unwrap();

    let sp = SentinelPool::new(
        &[("127.0.0.1", ps)],
        "rsmaster",
        500,
        mr_opts,
        2,
        None,
        None,
        None,
        None,
    )
    .unwrap();
    assert_eq!(sp.current_master().port, pm1);
    assert_eq!(sp.replicas().len(), 1);
    assert_eq!(sp.replicas()[0].port, pr1);
    assert_eq!(sp.get("rf:k").unwrap().as_deref(), Some("from-r1"));
    sp.set("rssp:before", "v1").unwrap();
    assert_eq!(ctl_m1.get("rssp:before").unwrap().as_deref(), Some("v1"));

    thread::sleep(Duration::from_millis(80));
    ctl_s
        .execute(&["FAKE", "SWITCH_MASTER", "rsmaster", "127.0.0.1", &pm2_s])
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while std::time::Instant::now() < deadline && sp.current_master().port != pm2 {
        thread::sleep(Duration::from_millis(15));
    }
    assert_eq!(sp.current_master().port, pm2);
    sp.set("rssp:after", "v2").unwrap();
    assert_eq!(ctl_m2.get("rssp:after").unwrap().as_deref(), Some("v2"));

    // READONLY refresh-and-retry during silent master demotion
    ctl_m2.execute(&["FAKE", "SET_REPLICA", "127.0.0.1", &pm1_s]).unwrap();
    ctl_s
        .execute(&["FAKE", "SET_SENTINEL_MASTER", "rsmaster", "127.0.0.1", &pm1_s])
        .unwrap();
    sp.set("rssp:ro-retry", "v3").unwrap();
    assert_eq!(ctl_m1.get("rssp:ro-retry").unwrap().as_deref(), Some("v3"));
    ctl_m2.execute(&["FAKE", "SET_REPLICA", "OFF"]).unwrap();

    // LOADING on replica falls back to master in SentinelPool
    ctl_r1
        .execute(&["FAKE", "REDIRECT", "LOADING Valkey is loading the dataset", "GET", "1"])
        .unwrap();
    assert_eq!(sp.get("rf:k").unwrap().as_deref(), Some("from-m1"));
}

#[test]
fn phase3_cluster_scaling() {
    let (_sa, pa) = start_fake_resp_server_tls(None, None, None, None);
    let (_sb, pb) = start_fake_resp_server_tls(None, None, None, None);
    let (_sc, pc) = start_fake_resp_server_tls(None, None, None, None);

    let mut ctl_a = Client::with_options("127.0.0.1", pa, RdmaOptions::tcp()).connect().unwrap();
    let mut ctl_b = Client::with_options("127.0.0.1", pb, RdmaOptions::tcp()).connect().unwrap();
    let mut ctl_c = Client::with_options("127.0.0.1", pc, RdmaOptions::tcp()).connect().unwrap();

    let (mut ka1, mut ka2, mut ka_list, mut kb1, mut kb2) =
        (String::new(), String::new(), String::new(), String::new(), String::new());
    for i in 0..1000 {
        let cand = format!("rsp3:k:{i}");
        let s = zettuce::key_slot(cand.as_bytes());
        if s <= 8191 {
            if ka1.is_empty() {
                ka1 = cand;
            } else if ka2.is_empty() {
                ka2 = cand;
            } else if ka_list.is_empty() {
                ka_list = cand;
            }
        } else if kb1.is_empty() {
            kb1 = cand;
        } else if kb2.is_empty() {
            kb2 = cand;
        }
        if !ka_list.is_empty() && !kb2.is_empty() {
            break;
        }
    }

    let (pa_s, pb_s, pc_s) = (pa.to_string(), pb.to_string(), pc.to_string());
    let slots_ab = [
        "FAKE", "SET_CLUSTER_SLOTS", "0", "8191", "127.0.0.1", &pa_s, "8192", "16383", "127.0.0.1", &pb_s,
    ];
    ctl_a.execute(&slots_ab).unwrap();
    ctl_b.execute(&slots_ab).unwrap();
    ctl_c.execute(&slots_ab).unwrap();

    let cl = Arc::new(
        ClusterClient::connect_with_options(
            "127.0.0.1",
            pa,
            RdmaOptions::tcp().connections_per_node(4),
        )
        .unwrap(),
    );
    assert_eq!(cl.connections_per_node(), 4);

    // CLU-1: Same-shard 2-thread parallelism
    cl.set(&ka1, "hotval").unwrap();
    ctl_a.execute(&["FAKE", "DELAY_REPLY", "200", "GET", "2"]).unwrap();
    let t0 = std::time::Instant::now();
    let (cl1, k1) = (Arc::clone(&cl), ka1.clone());
    let (cl2, k2) = (Arc::clone(&cl), ka1.clone());
    let h1 = thread::spawn(move || cl1.get(&k1).unwrap());
    let h2 = thread::spawn(move || cl2.get(&k2).unwrap());
    assert_eq!(h1.join().unwrap().as_deref(), Some("hotval"));
    assert_eq!(h2.join().unwrap().as_deref(), Some("hotval"));
    assert!(
        t0.elapsed() < Duration::from_millis(360),
        "CLU-1 same-shard GETs serialized: {:?}",
        t0.elapsed()
    );

    // CLU-3: Cross-slot MSET / MGET
    cl.mset(&[(&ka1, "va1"), (&kb1, "vb1"), (&ka2, "va2"), (&kb2, "vb2")]).unwrap();
    let got = cl.mget(&[&kb2, &ka1, "rsp3:missing", &kb1, &ka2]).unwrap();
    assert_eq!(
        got,
        vec![
            Some("vb2".into()),
            Some("va1".into()),
            None,
            Some("vb1".into()),
            Some("va2".into()),
        ]
    );

    // CLU-2: Cluster batch with WRONGTYPE + mid-batch ASK redirect
    cl.execute(&ka_list, &["LPUSH", &ka_list, "elem"]).unwrap();
    ctl_c.set(&kb1, "ask-rs-c").unwrap();
    let ask_err = format!("ASK {} 127.0.0.1:{pc}", zettuce::key_slot(kb1.as_bytes()));
    ctl_b.execute(&["FAKE", "REDIRECT", &ask_err, "GET", "1"]).unwrap();

    let mut b = cl.batch().unwrap();
    b.get(&ka1).unwrap().get(&kb1).unwrap().get(&ka_list).unwrap().get(&kb2).unwrap();
    let breps = b.execute().unwrap();
    assert_eq!(breps.len(), 4);
    assert_eq!(breps[0].as_str(), Some("va1"));
    assert_eq!(breps[1].as_str(), Some("ask-rs-c"));
    assert!(matches!(&breps[2], Value::Error(m) if m.contains("WRONGTYPE")));
    assert_eq!(breps[3].as_str(), Some("vb2"));

    // CLU-3: Cross-slot del_multi
    assert_eq!(cl.del_multi(&[&ka1, &kb1, &ka2, &kb2]).unwrap(), 4);

    // Regression: mid-batch MOVED + MULTI rejected + APPLY_AND_DROP INCRBY surfaces Error::Rdma without replay
    ctl_c.set(&kb2, "moved-rs-c").unwrap();
    let moved_err = format!("MOVED {} 127.0.0.1:{pc}", zettuce::key_slot(kb2.as_bytes()));
    ctl_b.execute(&["FAKE", "REDIRECT", &moved_err, "GET", "1"]).unwrap();
    let mut mb = cl.batch().unwrap();
    mb.get(&kb2).unwrap();
    let mreps = mb.execute().unwrap();
    assert_eq!(mreps.len(), 1);
    assert_eq!(mreps[0].as_str(), Some("moved-rs-c"));

    let mut txb = cl.batch().unwrap();
    assert!(txb.command(ka1.as_bytes(), &[b"MULTI"]).is_err());

    ctl_a.execute(&["FAKE", "APPLY_AND_DROP", "INCRBY", "1"]).unwrap();
    let mut ib = cl.batch().unwrap();
    ib.incr_by(&ka2, 1).unwrap();
    let ires = ib.execute_results().unwrap();
    assert_eq!(ires.len(), 1);
    assert!(matches!(&ires[0], Err(zettuce::Error::Rdma(_))));
    assert_eq!(ctl_a.get(&ka2).unwrap().as_deref(), Some("1"));

    // CLU-4: Background topology refresh discovers 3rd shard automatically
    cl.refresh_slots().unwrap();
    assert_eq!(cl.node_count(), 2);
    let slots_abc = [
        "FAKE", "SET_CLUSTER_SLOTS",
        "0", "5460", "127.0.0.1", &pa_s,
        "5461", "10922", "127.0.0.1", &pb_s,
        "10923", "16383", "127.0.0.1", &pc_s,
    ];
    ctl_a.execute(&slots_abc).unwrap();
    ctl_b.execute(&slots_abc).unwrap();
    cl.set_topology_refresh_ms(80).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while std::time::Instant::now() < deadline && cl.node_count() != 3 {
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(cl.node_count(), 3);
    cl.set_topology_refresh_ms(0).unwrap();
}

#[test]
fn phase4_histogram_and_client_cache() {
    use zettuce::{ClientCache, ClientCacheConfig, LatencyHistogram};

    // 1. OBS-1: Lock-free LatencyHistogram accuracy + 4-thread contention
    let hist = Arc::new(LatencyHistogram::new());
    for us in 1u64..=10_000u64 {
        hist.record_nanos(us * 1_000);
    }
    let snap = hist.snapshot();
    assert_eq!(snap.count, 10_000);
    assert_eq!(snap.min_nanos, 1_000);
    assert_eq!(snap.max_nanos, 10_000_000);
    assert!((snap.p50_nanos as f64 - 5_000_000.0).abs() <= 200_000.0);
    assert!((snap.p99_nanos as f64 - 9_900_000.0).abs() <= 400_000.0);
    hist.reset();
    assert_eq!(hist.snapshot().count, 0);

    let threads: Vec<_> = (0..4u64)
        .map(|t| {
            let h = Arc::clone(&hist);
            thread::spawn(move || {
                for i in 1..=10_000u64 {
                    h.record_nanos((i + t * 5) * 100);
                }
            })
        })
        .collect();
    for th in threads {
        th.join().unwrap();
    }
    let csnap = hist.snapshot();
    assert_eq!(csnap.count, 40_000);
    assert!(csnap.p50_nanos <= csnap.p99_nanos && csnap.p99_nanos <= csnap.max_nanos);

    // MUST-FIX #2 regression: concurrent record_nanos + snapshot + reset must NEVER panic!
    {
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let h_rec = Arc::clone(&hist);
        let s_rec = Arc::clone(&stop);
        let t_rec = thread::spawn(move || {
            let mut v = 100u64;
            while !s_rec.load(std::sync::atomic::Ordering::Relaxed) {
                h_rec.record_nanos(v);
                v = (v.wrapping_add(373)) % 50_000 + 100;
            }
        });
        let h_rst = Arc::clone(&hist);
        let s_rst = Arc::clone(&stop);
        let t_rst = thread::spawn(move || {
            while !s_rst.load(std::sync::atomic::Ordering::Relaxed) {
                h_rst.reset();
            }
        });
        for _ in 0..5_000 {
            let sp = hist.snapshot();
            assert!(sp.min_nanos <= sp.max_nanos);
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        t_rec.join().unwrap();
        t_rst.join().unwrap();
    }

    // 2. CSC-1: Live RESP3 CLIENT TRACKING ClientCache + invalidation + disconnect-flush invariant
    let (_srv, port) = start_fake_resp_server_tls(None, None, None, None);
    let opts = RdmaOptions::tcp().connect_timeout_ms(2000).io_timeout_ms(2000);
    let mut ctl = Client::with_options("127.0.0.1", port, opts.clone()).connect().unwrap();
    ctl.set("app:k1", "v1").unwrap();
    ctl.set("other:x", "ox1").unwrap();

    let pool = Arc::new(
        Client::with_options("127.0.0.1", port, opts.clone())
            .create_pool(4)
            .unwrap(),
    );
    let cfg = ClientCacheConfig {
        max_entries: 16,
        ttl: None,
        prefixes: vec!["app:".to_string()],
        cache_nulls: false,
        reconnect_delay: Duration::from_millis(40),
        heartbeat_interval: Some(Duration::from_secs(5)),
        heartbeat_timeout: Duration::from_secs(2),
    };
    let cache = ClientCache::connect(Arc::clone(&pool), "127.0.0.1", port, opts, cfg).unwrap();
    assert!(cache.is_tracking_active());
    ctl.execute(&["FAKE", "CLEAR_LOG"]).unwrap();

    // First GET loads from server; second GET is a local cache hit (0 extra server GETs!)
    assert_eq!(cache.get("app:k1").unwrap().as_deref(), Some("v1"));
    assert_eq!(cache.get("app:k1").unwrap().as_deref(), Some("v1"));
    assert_eq!(cache.stats().hits, 1);
    assert_eq!(ctl.execute(&["FAKE", "COUNT", "GET"]).unwrap().as_i64(), Some(1));

    // Untracked prefix never caches stale values
    assert_eq!(cache.get("other:x").unwrap().as_deref(), Some("ox1"));
    ctl.set("other:x", "ox2").unwrap();
    assert_eq!(cache.get("other:x").unwrap().as_deref(), Some("ox2"));

    // Server SET pushes RESP3 invalidate -> cache reloads fresh value
    ctl.set("app:k1", "v2").unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while std::time::Instant::now() < deadline && cache.stats().invalidations == 0 {
        thread::sleep(Duration::from_millis(15));
    }
    assert!(cache.stats().invalidations >= 1);
    assert_eq!(cache.get("app:k1").unwrap().as_deref(), Some("v2"));

    // Disconnect-flush safety invariant
    ctl.execute(&["FAKE", "DROP_TRACKING"]).unwrap();
    let d_deadline = std::time::Instant::now() + Duration::from_secs(2);
    while std::time::Instant::now() < d_deadline && cache.stats().disconnect_flushes == 0 {
        thread::sleep(Duration::from_millis(15));
    }
    assert!(cache.stats().disconnect_flushes >= 1);
    ctl.set("app:k1", "v3-after-drop").unwrap();
    let r_deadline = std::time::Instant::now() + Duration::from_secs(2);
    while std::time::Instant::now() < r_deadline && !cache.is_tracking_active() {
        thread::sleep(Duration::from_millis(15));
    }
    assert!(cache.is_tracking_active());
    assert_eq!(cache.get("app:k1").unwrap().as_deref(), Some("v3-after-drop"));

    // MUST-FIX #1 regression: 200 invalidate/reload cycles on 1 key keep order_len bounded!
    for _ in 0..200 {
        cache.invalidate("app:k1");
        assert_eq!(cache.get("app:k1").unwrap().as_deref(), Some("v3-after-drop"));
    }
    assert!(cache.order_len() <= 32, "order_len grew unbounded: {}", cache.order_len());

    // SHOULD-FIX #4 regression: mid-load invalidate & flush race guard in Rust ClientCache
    assert_eq!(
        cache
            .get_with_loader("app:race", || {
                cache.invalidate("app:race");
                Ok(Some("stale-rs".to_string()))
            })
            .unwrap()
            .as_deref(),
        Some("stale-rs")
    );
    let hits_before_race = cache.stats().hits;
    // Must miss because stale value was NOT cached!
    assert_eq!(cache.get("app:race").unwrap(), None);
    assert_eq!(cache.stats().hits, hits_before_race);

    assert_eq!(
        cache
            .get_with_loader("app:race2", || {
                cache.invalidate_all();
                Ok(Some("stale-rs2".to_string()))
            })
            .unwrap()
            .as_deref(),
        Some("stale-rs2")
    );
    assert_eq!(cache.stats().size, 0);
    drop(cache);

    // TTL + cache_nulls + silent-peer heartbeat blackhole test
    let hb_opts = RdmaOptions::tcp().connect_timeout_ms(2000).io_timeout_ms(2000);
    ctl.set("ttl:rs", "t1").unwrap();
    ctl.del("null:rs").unwrap();
    let hb_cfg = ClientCacheConfig {
        max_entries: 16,
        ttl: Some(Duration::from_millis(70)),
        prefixes: Vec::new(),
        cache_nulls: true,
        reconnect_delay: Duration::from_millis(40),
        heartbeat_interval: Some(Duration::from_millis(60)),
        heartbeat_timeout: Duration::from_millis(80),
    };
    let hb_cache =
        ClientCache::connect(Arc::clone(&pool), "127.0.0.1", port, hb_opts, hb_cfg).unwrap();
    assert_eq!(hb_cache.get("null:rs").unwrap(), None);
    assert_eq!(hb_cache.get("null:rs").unwrap(), None);
    assert_eq!(hb_cache.stats().hits, 1);

    assert_eq!(hb_cache.get("ttl:rs").unwrap().as_deref(), Some("t1"));
    thread::sleep(Duration::from_millis(110));
    let m_before = hb_cache.stats().misses;
    assert_eq!(hb_cache.get("ttl:rs").unwrap().as_deref(), Some("t1"));
    assert_eq!(hb_cache.stats().misses, m_before + 1);

    // Verify healthy heartbeat PING/PONG cycles do NOT flush the cache before injecting fault
    ctl.execute(&["FAKE", "CLEAR_LOG"]).unwrap();
    let healthy_deadline = std::time::Instant::now() + Duration::from_millis(1500);
    while std::time::Instant::now() < healthy_deadline
        && ctl.execute(&["FAKE", "COUNT", "PING"]).unwrap().as_i64().unwrap_or(0) < 2
    {
        thread::sleep(Duration::from_millis(20));
    }
    assert!(ctl.execute(&["FAKE", "COUNT", "PING"]).unwrap().as_i64().unwrap_or(0) >= 2);
    assert_eq!(hb_cache.stats().disconnect_flushes, 0);
    assert!(hb_cache.is_tracking_active());

    // Silent peer (delayed PING, no FIN/RST) triggers heartbeat disconnect-flush!
    ctl.execute(&["FAKE", "DELAY_REPLY", "2000", "PING", "1"]).unwrap();
    let hb_deadline = std::time::Instant::now() + Duration::from_secs(2);
    while std::time::Instant::now() < hb_deadline && hb_cache.stats().disconnect_flushes == 0 {
        thread::sleep(Duration::from_millis(15));
    }
    assert!(hb_cache.stats().disconnect_flushes >= 1);
    ctl.execute(&["FAKE", "CLEAR_FAULTS"]).unwrap();
    drop(hb_cache);
}

#[test]
fn phase5_expanded_commands() {
    let (_srv, port) = start_fake_resp_server_tls(None, None, None, None);
    let opts = RdmaOptions::tcp().connect_timeout_ms(2000).io_timeout_ms(2000);
    let mut c = Client::with_options("127.0.0.1", port, opts).connect().unwrap();

    // Strings & Keys
    assert_eq!(c.set_get("rs5:sg", "v1").unwrap(), None);
    assert_eq!(c.set_get("rs5:sg", "v2").unwrap().as_deref(), Some("v1"));
    assert_eq!(c.get_ex("rs5:sg", Some(30), None, false).unwrap().as_deref(), Some("v2"));
    assert!(c.pttl("rs5:sg").unwrap() > 0);
    assert_eq!(c.get_ex("rs5:sg", None, None, true).unwrap().as_deref(), Some("v2"));
    assert_eq!(c.pttl("rs5:sg").unwrap(), -1);
    assert!(c.pexpire("rs5:sg", 20_000).unwrap());
    assert!(c.persist("rs5:sg").unwrap());
    assert!(c.copy("rs5:sg", "rs5:sg2", false).unwrap());
    assert!(!c.copy("rs5:sg", "rs5:sg2", false).unwrap());
    assert!(c.copy("rs5:sg", "rs5:sg2", true).unwrap());
    assert_eq!(c.get_del("rs5:sg").unwrap().as_deref(), Some("v2"));
    assert_eq!(c.get("rs5:sg").unwrap(), None);
    assert_eq!(c.unlink(&["rs5:sg2"]).unwrap(), 1);

    // Hashes, Scans, Hash Expiry
    c.hset("rs5:h", "f1", "a").unwrap();
    c.hset("rs5:h", "f2", "b").unwrap();
    let hsr = c.hscan("rs5:h", "0", Some("f*"), Some(10)).unwrap();
    assert_eq!(hsr.cursor, "0");
    assert_eq!(hsr.entries.len(), 2);
    assert_eq!(c.hexpire("rs5:h", 60, &["f1", "missing"]).unwrap(), vec![1, -2]);
    let httls = c.httl("rs5:h", &["f1", "f2", "missing"]).unwrap();
    assert!(httls[0] > 0 && httls[1] == -1 && httls[2] == -2);

    c.sadd("rs5:s", &["alpha", "apricot", "banana"]).unwrap();
    assert_eq!(c.sscan("rs5:s", "0", Some("a*"), Some(10)).unwrap().keys.len(), 2);
    c.zadd("rs5:z", 1.5, "m1").unwrap();
    c.zadd("rs5:z", 2.5, "m2").unwrap();
    let zsr = c.zscan("rs5:z", "0", Some("m*"), Some(10)).unwrap();
    assert_eq!(zsr.entries.len(), 2);
    assert_eq!(c.zrem("rs5:z", &["m1"]).unwrap(), 1);

    // Geo
    assert_eq!(c.geoadd("rs5:geo", 10.7522, 59.9139, "oslo").unwrap(), 1);
    assert_eq!(c.geoadd("rs5:geo", 5.3221, 60.3913, "bergen").unwrap(), 1);
    let pos = c.geopos("rs5:geo", &["oslo", "missing"]).unwrap();
    assert_eq!(pos.len(), 2);
    assert!(pos[0].is_some() && pos[1].is_none());
    let dist = c.geodist("rs5:geo", "oslo", "bergen", "km").unwrap().unwrap();
    assert!(dist > 280.0 && dist < 330.0);
    assert_eq!(c.geosearch("rs5:geo", 10.75, 59.91, 50.0, "km").unwrap(), vec!["oslo"]);

    // HyperLogLog
    assert!(c.pfadd("rs5:hll1", &["a", "b", "c"]).unwrap());
    assert!(c.pfadd("rs5:hll2", &["c", "d"]).unwrap());
    assert_eq!(c.pfcount(&["rs5:hll1", "rs5:hll2"]).unwrap(), 4);
    c.pfmerge("rs5:hll3", &["rs5:hll1", "rs5:hll2"]).unwrap();
    assert_eq!(c.pfcount(&["rs5:hll3"]).unwrap(), 4);

    // Bitmaps
    assert!(!c.setbit("rs5:b1", 7, true).unwrap());
    assert!(c.getbit("rs5:b1", 7).unwrap());
    assert_eq!(c.bitcount("rs5:b1", None).unwrap(), 1);
    assert_eq!(c.bitpos("rs5:b1", true).unwrap(), 7);
    c.setbit("rs5:b2", 6, true).unwrap();
    assert_eq!(c.bitop("OR", "rs5:bor", &["rs5:b1", "rs5:b2"]).unwrap(), 1);
    assert_eq!(c.bitcount("rs5:bor", None).unwrap(), 2);

    // Functions & Scripting
    let sha = c.script_load("return KEYS[1]").unwrap();
    assert_eq!(sha.len(), 40);
    assert_eq!(c.evalsha(&sha, &["rk1"], &[]).unwrap().as_str(), Some("rk1"));
    assert_eq!(c.function_load("#!lua name=rslib\n", true).unwrap(), "rslib");
    assert!(!c.function_list().unwrap().into_array().unwrap().is_empty());
    assert_eq!(c.fcall("fn", &[], &["hi"]).unwrap().as_str(), Some("hi"));
    assert_eq!(c.fcall_ro("fn", &[], &["ro"]).unwrap().as_str(), Some("ro"));
    c.function_delete("rslib").unwrap();

    // Streams Consumer Groups & ACL
    let sid = c.xadd("rs5:st", "*", &[("evt", "ok")]).unwrap();
    c.xgroup_create("rs5:st", "g1", "0", true).unwrap();
    let xrg = c.xreadgroup("g1", "c1", "rs5:st", ">", Some(10)).unwrap().into_array().unwrap();
    assert_eq!(xrg.len(), 1);
    let stream_row = xrg[0].clone().into_array().unwrap();
    assert_eq!(stream_row[0].as_str(), Some("rs5:st"));
    let entries = stream_row[1].clone().into_array().unwrap();
    assert_eq!(entries.len(), 1);
    let entry0 = entries[0].clone().into_array().unwrap();
    assert_eq!(entry0[0].as_str(), Some(sid.as_str()));
    let fields = entry0[1].clone().into_array().unwrap();
    assert_eq!(fields[0].as_str(), Some("evt"));
    assert_eq!(fields[1].as_str(), Some("ok"));

    let xpend = c.xpending("rs5:st", "g1").unwrap().into_array().unwrap();
    assert_eq!(xpend[0].as_i64(), Some(1));
    assert_eq!(xpend[1].as_str(), Some(sid.as_str()));
    assert_eq!(xpend[2].as_str(), Some(sid.as_str()));

    let xclaim = c.xautoclaim("rs5:st", "g1", "c2", 0, "0-0", Some(10)).unwrap().into_array().unwrap();
    let claimed = xclaim[1].clone().into_array().unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].clone().into_array().unwrap()[0].as_str(), Some(sid.as_str()));
    assert_eq!(c.xack("rs5:st", "g1", &[&sid]).unwrap(), 1);
    assert_eq!(c.acl_whoami().unwrap(), "default");
    assert!(!c.acl_list().unwrap().is_empty());

    // Conflicting get_ex options must return InvalidArg
    assert!(matches!(c.get_ex("rs5:st", Some(10), None, true), Err(zettuce::Error::InvalidArg(_))));
    assert!(matches!(c.get_ex("rs5:st", Some(10), Some(1000), false), Err(zettuce::Error::InvalidArg(_))));
}

#[test]
fn server_operational_errors_and_tls_faults() {
    let (_srv, port) = start_fake_resp_server();
    let opts = RdmaOptions::tcp().io_timeout_ms(2000);
    let mut c = Client::with_options("127.0.0.1", port, opts.clone()).connect().unwrap();
    let mut ctl = Client::with_options("127.0.0.1", port, opts.clone()).connect().unwrap();

    // 1. Typical operational Valkey/Redis server errors surface as Error::Server and keep connection synchronized
    let cases = [
        ("OOM command not allowed when used memory > 'maxmemory'.", "OOM"),
        ("MISCONF Valkey is configured to save RDB snapshots, but cannot persist.", "MISCONF"),
        ("BUSY Valkey is busy running a script.", "BUSY"),
        ("ERR max number of clients reached", "max number of clients"),
        ("MASTERDOWN Link with MASTER is down.", "MASTERDOWN"),
        ("CROSSSLOT Keys in request don't hash to the same slot", "CROSSSLOT"),
    ];
    for (err_msg, tok) in cases {
        ctl.execute(&["FAKE", "REDIRECT", err_msg, "SET", "1"]).unwrap();
        let res = c.set("rsop:k", "v");
        match res {
            Err(zettuce::Error::Server(msg)) => assert!(msg.contains(tok), "expected {tok} in {msg}"),
            other => panic!("expected Error::Server containing {tok}, got {other:?}"),
        }
        assert!(c.is_connected());
        c.ping().unwrap();
    }

    // 2. CLUSTERDOWN transient recovery and permanent exhaustion on ClusterClient
    let port_s = port.to_string();
    ctl.execute(&["FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", &port_s]).unwrap();
    ctl.set("rscd:k", "ok-cd").unwrap();
    let cl_opts = RdmaOptions::tcp()
        .io_timeout_ms(2000)
        .retry_policy(zettuce::RetryPolicy::SafeOnly);
    let cl = ClusterClient::connect_with_options("127.0.0.1", port, cl_opts).unwrap();
    ctl.execute(&["FAKE", "REDIRECT", "CLUSTERDOWN The cluster is down", "GET", "2"]).unwrap();
    assert_eq!(cl.get("rscd:k").unwrap().as_deref(), Some("ok-cd"));
    ctl.execute(&["FAKE", "REDIRECT", "CLUSTERDOWN Hash slot not served", "GET", "20"]).unwrap();
    assert!(cl.get("rscd:k").is_err());
    ctl.execute(&["FAKE", "CLEAR_FAULTS"]).unwrap();
    drop(cl);

    // 3. TLS mid-stream delay timeout + clean reconnect
    let cert_dir = std::env::temp_dir().join(format!("zettuce_rs_tlsfault_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&cert_dir);
    std::fs::create_dir_all(&cert_dir).unwrap();
    let manifest = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let status = Command::new("python3")
        .arg(manifest.join("../tests/gen_test_certs.py"))
        .arg(&cert_dir)
        .status()
        .expect("run gen_test_certs.py");
    assert!(status.success());
    let ca_crt = cert_dir.join("ca.crt").to_string_lossy().into_owned();
    let srv_crt = cert_dir.join("server.crt").to_string_lossy().into_owned();
    let srv_key = cert_dir.join("server.key").to_string_lossy().into_owned();
    let (_tls_srv, tls_port) = start_fake_resp_server_tls(Some(&srv_crt), Some(&srv_key), None, None);

    let tls = TlsOptions::defaults()
        .ca_cert_file(&ca_crt)
        .verify_mode(TlsVerifyMode::Full);
    let fast_opts = RdmaOptions::tcp()
        .tls(tls.clone())
        .io_timeout_ms(180);
    let ctl_opts = RdmaOptions::tcp()
        .tls(tls)
        .io_timeout_ms(2000);
    let mut tc = Client::with_options("127.0.0.1", tls_port, fast_opts).connect().unwrap();
    let mut tctl = Client::with_options("127.0.0.1", tls_port, ctl_opts).connect().unwrap();
    tctl.set("rstls:k", "v-tls").unwrap();
    tctl.execute(&["FAKE", "DELAY_REPLY", "1500", "GET", "5"]).unwrap();
    let t0 = std::time::Instant::now();
    assert!(tc.get("rstls:k").is_err());
    assert!(t0.elapsed() < Duration::from_millis(1200));
    tctl.execute(&["FAKE", "CLEAR_FAULTS"]).unwrap();
    tc.reconnect().unwrap();
    assert_eq!(tc.get("rstls:k").unwrap().as_deref(), Some("v-tls"));
    // 4. Generic execute() read-only SAFE_ONLY classification vs NONE / WATCH / write guards
    ctl.set("rsro:k1", "v1").unwrap();
    ctl.set("rsro:k2", "v2").unwrap();
    let safe_opts = RdmaOptions::tcp()
        .io_timeout_ms(2000)
        .retry_policy(zettuce::RetryPolicy::SafeOnly);
    let none_opts = RdmaOptions::tcp()
        .io_timeout_ms(2000)
        .retry_policy(zettuce::RetryPolicy::None);
    let mut c_safe = Client::with_options("127.0.0.1", port, safe_opts).connect().unwrap();
    let mut c_none = Client::with_options("127.0.0.1", port, none_opts).connect().unwrap();
    ctl.execute(&["FAKE", "DROP_NEXT", "MGET", "1"]).unwrap();
    let mres = c_safe.execute(&["MGET", "rsro:k1", "rsro:k2"]).unwrap().into_array().unwrap();
    assert_eq!(mres[0].as_str(), Some("v1"));
    assert_eq!(mres[1].as_str(), Some("v2"));

    ctl.execute(&["FAKE", "DROP_NEXT", "MGET", "1"]).unwrap();
    assert!(c_none.execute(&["MGET", "rsro:k1", "rsro:k2"]).is_err());

    c_safe.execute(&["WATCH", "rsro:k1"]).unwrap();
    ctl.execute(&["FAKE", "DROP_NEXT", "MGET", "1"]).unwrap();
    assert!(c_safe.execute(&["MGET", "rsro:k1", "rsro:k2"]).is_err());
    c_safe.reconnect().unwrap();

    ctl.execute(&["FAKE", "APPLY_AND_DROP", "INCR", "1"]).unwrap();
    assert!(c_safe.execute(&["INCR", "rsro:cnt"]).is_err());
    assert_eq!(ctl.get("rsro:cnt").unwrap().as_deref(), Some("1"));

    let _ = std::fs::remove_dir_all(&cert_dir);
}

#[test]
fn zero_copy_and_fast_path_optimizations() {
    let (_srv, port) = start_fake_resp_server();
    let opts = RdmaOptions::tcp().io_timeout_ms(2000);
    let client = Client::with_options("127.0.0.1", port, opts.clone());
    let mut c = client.connect().unwrap();

    // 1. Zero-copy Connection::get_ref, get_str_ref, get_into, hget_ref, hget_str_ref
    c.set_bytes(b"zc:bin", b"\x00\xff\xfehello").unwrap();
    c.set("zc:empty", "").unwrap();
    c.set("zc:str", "world-zero-copy").unwrap();
    assert_eq!(c.get_ref(b"zc:bin").unwrap(), Some(b"\x00\xff\xfehello".as_slice()));
    assert_eq!(c.get_ref(b"zc:empty").unwrap(), Some(b"".as_slice()));
    assert_eq!(c.get_ref(b"zc:missing").unwrap(), None);
    assert_eq!(c.get_str_ref("zc:str").unwrap(), Some("world-zero-copy"));
    assert_eq!(c.get_str_ref("zc:missing").unwrap(), None);
    assert!(matches!(c.get_str_ref("zc:bin"), Err(Error::InvalidArg(_))));

    let mut reuse_buf = Vec::with_capacity(64);
    let orig_ptr = reuse_buf.as_ptr();
    assert!(c.get_into(b"zc:str", &mut reuse_buf).unwrap());
    assert_eq!(reuse_buf.as_slice(), b"world-zero-copy");
    assert_eq!(reuse_buf.as_ptr(), orig_ptr, "get_into should reuse capacity");
    assert!(!c.get_into(b"zc:missing", &mut reuse_buf).unwrap());
    assert!(reuse_buf.is_empty());

    c.hset("zc:hash", "f1", "v1").unwrap();
    assert_eq!(c.hget_ref(b"zc:hash", b"f1").unwrap(), Some(b"v1".as_slice()));
    assert_eq!(c.hget_str_ref("zc:hash", "f1").unwrap(), Some("v1"));
    assert_eq!(c.hget_ref(b"zc:hash", b"missing").unwrap(), None);

    // WRONGTYPE on get_ref returns Error::Server without disconnecting
    c.lpush("zc:list", &["item"]).unwrap();
    assert!(matches!(c.get_ref(b"zc:list"), Err(Error::Server(_))));
    assert!(c.is_connected());
    assert_eq!(c.get_str_ref("zc:str").unwrap(), Some("world-zero-copy"));

    // 2. Stack-spill (>16 args) on execute, mset, mget, and Batch::command
    let big_keys: Vec<String> = (0..22).map(|i| format!("zc:big:{i}")).collect();
    let big_vals: Vec<String> = (0..22).map(|i| format!("val-{i}")).collect();
    let pairs: Vec<(&str, &str)> = big_keys
        .iter()
        .zip(big_vals.iter())
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    c.mset(&pairs).unwrap();
    let key_refs: Vec<&str> = big_keys.iter().map(String::as_str).collect();
    let got_mget = c.mget(&key_refs).unwrap();
    assert_eq!(got_mget.len(), 22);
    for (i, v) in got_mget.iter().enumerate() {
        assert_eq!(v.as_deref(), Some(big_vals[i].as_str()));
    }

    // 3. Batch::execute_for_each (both <=64 stack path and >64 heap spill path) + ReplyRef
    {
        let mut b = c.batch().unwrap();
        b.set_bytes(b"zc:b1", b"one")
            .unwrap()
            .get_bytes(b"zc:b1")
            .unwrap()
            .get_bytes(b"zc:missing")
            .unwrap()
            .command_bytes(&[b"INCR", b"zc:cnt"])
            .unwrap()
            .command(&["GET", "zc:list"])
            .unwrap();
        let mut seen = Vec::new();
        let n = b
            .execute_for_each(|r| {
                if r.is_nil() {
                    seen.push("NIL".to_string());
                } else if let Some(err) = r.as_error() {
                    seen.push(format!("ERR:{err}"));
                } else if let Some(i) = r.as_i64() {
                    seen.push(format!("INT:{i}"));
                } else if let Some(s) = r.as_str() {
                    seen.push(format!("STR:{s}"));
                }
            })
            .unwrap();
        assert_eq!(n, 5);
        assert_eq!(seen[0], "STR:OK");
        assert_eq!(seen[1], "STR:one");
        assert_eq!(seen[2], "NIL");
        assert_eq!(seen[3], "INT:1");
        assert!(seen[4].starts_with("ERR:"), "expected WRONGTYPE error, got {}", seen[4]);
    }

    // Large batch (>64 commands) exercises heap-spill path in both execute and execute_for_each
    {
        let mut b = c.batch().unwrap();
        for i in 0..80 {
            b.get_bytes(big_keys[i % 22].as_bytes()).unwrap();
        }
        let mut count = 0usize;
        let n = b
            .execute_for_each(|r| {
                assert_eq!(r.as_str(), Some(big_vals[count % 22].as_str()));
                count += 1;
            })
            .unwrap();
        assert_eq!(n, 80);
        assert_eq!(count, 80);
    }

    // 4. Cached maybe_in_tx stays accurate when MULTI is sent via Batch::command
    {
        let mut b = c.batch().unwrap();
        b.command(&["MULTI"]).unwrap().set("zc:tx", "42").unwrap();
        let _ = b.execute().unwrap();
        assert!(c.in_transaction());
        let exec_res = c.exec().unwrap();
        assert_eq!(exec_res.len(), 1);
        assert!(!c.in_transaction());
        assert_eq!(c.get_str_ref("zc:tx").unwrap(), Some("42"));
    }

    // 5. Pool optimizations: zero idle timeout, waiter wakeup under contention, idle eviction
    let pool_zero_idle = zettuce::Pool::with_timeouts(
        client.clone(),
        1,
        Duration::from_secs(2),
        Duration::ZERO,
    )
    .unwrap();
    assert_eq!(
        pool_zero_idle
            .execute(|conn| Ok(conn.get_str_ref("zc:str")?.map(str::to_owned)))
            .unwrap()
            .as_deref(),
        Some("world-zero-copy")
    );
    // Contention test on max_size=1 verifies waiters > 0 wakes blocked thread promptly
    let p_arc = std::sync::Arc::new(pool_zero_idle);
    let held = p_arc.get().unwrap();
    let p_bg = std::sync::Arc::clone(&p_arc);
    let (tx_ready, rx_ready) = std::sync::mpsc::channel();
    let waiter = std::thread::spawn(move || {
        tx_ready.send(()).unwrap();
        p_bg.execute(|conn| conn.ping()).unwrap();
    });
    rx_ready.recv().unwrap();
    std::thread::sleep(Duration::from_millis(30));
    drop(held);
    waiter.join().unwrap();

    // Idle eviction test: verify the expired connection is actually replaced (fresh commands_total == 1)
    let pool_short_idle = zettuce::Pool::with_timeouts(
        client.clone(),
        1,
        Duration::from_secs(2),
        Duration::from_millis(25),
    )
    .unwrap();
    let c1 = pool_short_idle
        .execute(|conn| {
            conn.ping()?;
            conn.ping()?;
            Ok(conn.metrics()?.commands_total)
        })
        .unwrap();
    assert_eq!(c1, 2);
    std::thread::sleep(Duration::from_millis(45));
    let c2 = pool_short_idle
        .execute(|conn| {
            conn.ping()?;
            Ok(conn.metrics()?.commands_total)
        })
        .unwrap();
    assert_eq!(c2, 1, "expired idle connection should have been evicted and replaced");

    // 6. ClusterClient fast C entry points + ClusterBytes + ClusterBatch::execute_for_each
    let port_s = port.to_string();
    c.execute(&["FAKE", "SET_CLUSTER_SLOTS", "0", "16383", "127.0.0.1", &port_s]).unwrap();
    let cl = ClusterClient::connect_with_options("127.0.0.1", port, opts.clone()).unwrap();
    cl.set_bytes(b"zc:cl:k", b"cluster-fast").unwrap();
    cl.set_bytes(b"zc:cl:empty", b"").unwrap();
    let raw = cl.get_raw(b"zc:cl:k").unwrap().unwrap();
    assert_eq!(raw.as_slice(), b"cluster-fast");
    assert_eq!(raw.as_str().unwrap(), "cluster-fast");
    assert_eq!(&*raw, b"cluster-fast");
    let raw_empty = cl.get_raw(b"zc:cl:empty").unwrap().unwrap();
    assert!(raw_empty.is_empty());
    assert_eq!(raw_empty.as_slice(), b"");
    assert!(cl.get_raw(b"zc:cl:missing").unwrap().is_none());

    let mut cl_buf = Vec::with_capacity(64);
    let cl_ptr = cl_buf.as_ptr();
    assert!(cl.get_into(b"zc:cl:k", &mut cl_buf).unwrap());
    assert_eq!(cl_buf.as_slice(), b"cluster-fast");
    assert_eq!(cl_buf.as_ptr(), cl_ptr);
    assert!(!cl.get_into(b"zc:cl:missing", &mut cl_buf).unwrap());
    assert!(cl_buf.is_empty());

    assert_eq!(cl.incr_by("zc:cl:num", 5).unwrap(), 5);
    assert_eq!(cl.incr_by("zc:cl:num", -2).unwrap(), 3);
    assert_eq!(cl.del("zc:cl:num").unwrap(), 1);
    assert_eq!(cl.del("zc:cl:num").unwrap(), 0);
    // WRONGTYPE on fast ClusterClient paths must return Error::Server
    assert!(matches!(cl.get_raw(b"zc:list"), Err(Error::Server(_))));
    assert!(matches!(cl.incr_by("zc:cl:k", 1), Err(Error::Server(_))));
    assert_eq!(
        cl.execute_bytes(b"zc:cl:k", &[b"GET", b"zc:cl:k"])
            .unwrap()
            .as_str(),
        Some("cluster-fast")
    );

    // ClusterBatch::execute_for_each (both <=64 and >64)
    let mut cb = cl.batch().unwrap();
    cb.get_bytes(b"zc:cl:k")
        .unwrap()
        .get_bytes(b"zc:list")
        .unwrap()
        .get_bytes(b"zc:cl:missing")
        .unwrap();
    let mut cb_seen = Vec::new();
    let cb_n = cb
        .execute_for_each(|r| {
            if r.is_nil() {
                cb_seen.push("NIL".to_string());
            } else if r.is_error() {
                cb_seen.push("ERR".to_string());
            } else if let Some(s) = r.as_str() {
                cb_seen.push(format!("STR:{s}"));
            }
        })
        .unwrap();
    assert_eq!(cb_n, 3);
    assert_eq!(cb_seen, vec!["STR:cluster-fast", "ERR", "NIL"]);

    for _ in 0..72 {
        cb.get_bytes(b"zc:cl:k").unwrap();
    }
    let mut cb_big = 0usize;
    assert_eq!(
        cb.execute_for_each(|r| {
            assert_eq!(r.as_str(), Some("cluster-fast"));
            cb_big += 1;
        })
        .unwrap(),
        72
    );
    assert_eq!(cb_big, 72);

    // 7. ClientCache::get_with zero-alloc cache hit
    let cache = zettuce::ClientCache::connect(
        p_arc,
        "127.0.0.1",
        port,
        opts,
        zettuce::ClientCacheConfig::default(),
    )
    .unwrap();
    assert_eq!(cache.get_with("zc:str", |s| s.len()).unwrap(), Some(15));
    assert_eq!(cache.stats().misses, 1);
    assert_eq!(cache.get_with("zc:str", |s| s.starts_with("world")).unwrap(), Some(true));
    assert_eq!(cache.stats().hits, 1);
    // Verify closure runs AFTER releasing the read lock (re-entrant invalidate cannot deadlock)
    assert_eq!(
        cache
            .get_with("zc:str", |s| {
                cache.invalidate("zc:str");
                s.len()
            })
            .unwrap(),
        Some(15)
    );
    assert_eq!(cache.get_with("zc:missing", |s| s.len()).unwrap(), None);
}
