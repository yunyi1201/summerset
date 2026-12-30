//! MC-3 reproduction: MultiPaxos leader broadcasts `Prepare` and reaches
//! Phase-1 quorum / broadcasts `Accept` before its local `PrepareBal` entry is
//! durable. After a crash-restart from the still-empty WAL it regenerates the
//! exact same ballot and commits a conflicting value in the same log slot.
//!
//! Escalation level: Level 1 (real, unmodified `summerset_server` processes
//! driven through the public client API plus the built-in fault-injection /
//! crash-restart control requests; no source patches, no timing hooks).

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command as OsCommand, Stdio};
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use summerset::{
    ApiReply, ApiRequest, Command, CommandResult, CtrlReply, CtrlRequest, Faults, GenericEndpoint,
    ReplicaId, RequestId, ServerInfo, SmrProtocol,
};
use tempfile::TempDir;
use tokio::net::TcpSocket;
use tokio::sync::watch;
use tokio::time;

/// Generous bound for operations that must complete.
const TIMEOUT: Duration = Duration::from_secs(20);

/// Seed used for every injected `Faults` value.
const SEED: u64 = 0x4d_43_33;

/// Returns an unused local address, from a port range distinct from the other
/// test suites, probing without SO_REUSEADDR so no TIME_WAIT socket matches.
fn free_addr() -> SocketAddr {
    static START: LazyLock<u32> = LazyLock::new(|| {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        now.subsec_nanos() ^ std::process::id()
    });
    static NEXT: AtomicU32 = AtomicU32::new(0);
    for _ in 0..12000 {
        let n = START.wrapping_add(NEXT.fetch_add(1, Ordering::Relaxed));
        let port = u16::try_from(36000 + n % 12000).unwrap();
        if TcpSocket::new_v4()
            .unwrap()
            .bind(([0, 0, 0, 0], port).into())
            .is_ok()
        {
            return ([127, 0, 0, 1], port).into();
        }
    }
    panic!("no free port");
}

#[track_caller]
fn within<T>(fut: impl Future<Output = T>) -> impl Future<Output = T> {
    let caller = std::panic::Location::caller();
    async move {
        time::timeout(TIMEOUT, fut)
            .await
            .unwrap_or_else(|_| panic!("timed out at {caller}"))
    }
}

fn server_bin() -> PathBuf {
    if let Ok(path) = std::env::var("SUMMERSET_SERVER_BIN") {
        return PathBuf::from(path);
    }
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/debug/summerset_server")
}

struct ProcCluster {
    cli_addr: SocketAddr,
    dir: TempDir,
    children: Vec<Child>,
    tx_term: watch::Sender<bool>,
}

impl Drop for ProcCluster {
    fn drop(&mut self) {
        let _ = self.tx_term.send(true);
        for child in &mut self.children {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl ProcCluster {
    /// Spawns a manager plus one `summerset_server` process per given
    /// per-server config string and waits until all have joined.
    async fn start(per_server_cfg: &[&str]) -> Self {
        let population = u8::try_from(per_server_cfg.len()).unwrap();
        let bin = server_bin();
        assert!(
            bin.exists(),
            "summerset_server binary missing at {}; run `cargo build -p summerset_server`",
            bin.display()
        );
        let (srv_addr, cli_addr) = (free_addr(), free_addr());
        let mut manager = within(SmrProtocol::MultiPaxos.new_cluster_manager_setup(
            srv_addr, cli_addr, population,
        ))
        .await
        .unwrap();
        let (tx_term, rx_term) = watch::channel(false);
        tokio::spawn(async move { manager.run(rx_term).await });

        let dir = TempDir::new().unwrap();
        let mut children = Vec::with_capacity(usize::from(population));
        for (id, cfg) in per_server_cfg.iter().enumerate() {
            let api_addr = free_addr();
            let p2p_addr = free_addr();
            let wal = dir.path().join(format!("{id}.wal")).display().to_string();
            let snap = dir.path().join(format!("{id}.snap")).display().to_string();
            let raw_cfg = format!("backer_path='{wal}'\nsnapshot_path='{snap}'\n{cfg}");
            let cfg_arg = raw_cfg.replace('\n', "+");
            let diag_dir = std::env::var("MC3_DIAG_DIR").ok().map(|d| {
                std::fs::create_dir_all(&d).unwrap();
                d
            });
            let stderr = match diag_dir {
                Some(ref d) => Stdio::from(
                    std::fs::File::create(format!("{d}/server-{id}.log")).unwrap(),
                ),
                None => Stdio::null(),
            };
            let child = OsCommand::new(&bin)
                .args([
                    "--protocol",
                    "MultiPaxos",
                    "--bind-ip",
                    "127.0.0.1",
                    "--api-port",
                    &api_addr.port().to_string(),
                    "--p2p-port",
                    &p2p_addr.port().to_string(),
                    "--manager",
                    &srv_addr.to_string(),
                    "--id",
                    &id.to_string(),
                    "--threads",
                    "2",
                    "--config",
                    &cfg_arg,
                ])
                .stdout(Stdio::null())
                .stderr(stderr)
                .spawn()
                .expect("failed to spawn summerset_server");
            children.push(child);
        }

        let cluster = ProcCluster {
            cli_addr,
            dir,
            children,
            tx_term,
        };
        let mut ep = cluster.ctrl_client().await;
        wait_servers(ep.as_mut(), |s| s.len() == usize::from(population)).await;
        println!("[init] {population} servers joined");
        cluster
    }

    fn wal_path(&self, id: ReplicaId) -> PathBuf {
        self.dir.path().join(format!("{id}.wal"))
    }

    fn wal_size(&self, id: ReplicaId) -> u64 {
        std::fs::metadata(self.wal_path(id)).map_or(0, |m| m.len())
    }

    async fn ctrl_client(&self) -> Box<dyn GenericEndpoint> {
        within(SmrProtocol::MultiPaxos.new_client_endpoint(self.cli_addr, None))
            .await
            .unwrap()
    }

    async fn client_with(&self, config: Option<&str>) -> ClientSession {
        let mut ep = within(SmrProtocol::MultiPaxos.new_client_endpoint(self.cli_addr, config))
            .await
            .unwrap();
        within(ep.connect()).await.unwrap();
        ClientSession { ep, next_req_id: 1 }
    }

    fn shutdown_cleanly(&mut self) {
        let _ = self.tx_term.send(true);
        for child in &mut self.children {
            let _ = child.kill();
            let _ = child.wait();
        }
        self.children.clear();
    }
}

struct ClientSession {
    ep: Box<dyn GenericEndpoint>,
    next_req_id: RequestId,
}

impl ClientSession {
    async fn call(&mut self, cmd: Command, timeout: Duration) -> Option<CommandResult> {
        let id = self.next_req_id;
        self.next_req_id += 1;
        call_with_id(self.ep.as_mut(), id, cmd, timeout).await
    }

    async fn put(&mut self, key: &str, value: &str) -> Option<String> {
        let cmd = Command::Put {
            key: key.into(),
            value: value.into(),
        };
        match self.call(cmd, TIMEOUT).await {
            Some(CommandResult::Put { old_value }) => old_value,
            res => panic!("unexpected put result {res:?}"),
        }
    }

    async fn get(&mut self, key: &str) -> Option<String> {
        let cmd = Command::Get { key: key.into() };
        match self.call(cmd, TIMEOUT).await {
            Some(CommandResult::Get { value }) => value,
            res => panic!("unexpected get result {res:?}"),
        }
    }

    /// Sends a request once without waiting for any reply.
    fn send_once(&mut self, cmd: Command) -> RequestId {
        let id = self.next_req_id;
        self.next_req_id += 1;
        let req = ApiRequest::Req { id, cmd };
        let mut sent = self.ep.send_req(Some(&req)).unwrap();
        while !sent {
            std::thread::yield_now();
            sent = self.ep.send_req(None).unwrap();
        }
        id
    }
}

async fn call_with_id(
    ep: &mut dyn GenericEndpoint,
    id: RequestId,
    cmd: Command,
    timeout: Duration,
) -> Option<CommandResult> {
    time::timeout(timeout, async {
        loop {
            let req = ApiRequest::Req {
                id,
                cmd: cmd.clone(),
            };
            let mut sent = ep.send_req(Some(&req)).unwrap();
            while !sent {
                tokio::task::yield_now().await;
                sent = ep.send_req(None).unwrap();
            }
            loop {
                if let ApiReply::Reply {
                    id: reply_id,
                    result,
                    ..
                } = ep.recv_reply().await.unwrap()
                    && reply_id == id
                {
                    match result {
                        Some(result) => return result,
                        None => break, // redirect or failure: retry
                    }
                }
            }
            time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .ok()
}

async fn ctrl(ep: &mut dyn GenericEndpoint, req: CtrlRequest) -> CtrlReply {
    ep.ctrl_stub().send_req_insist(&req).await.unwrap();
    within(ep.ctrl_stub().recv_reply()).await.unwrap()
}

async fn servers(ep: &mut dyn GenericEndpoint) -> HashMap<ReplicaId, ServerInfo> {
    match ctrl(ep, CtrlRequest::QueryInfo).await {
        CtrlReply::QueryInfo { servers_info, .. } => servers_info,
        reply => panic!("unexpected reply {reply:?}"),
    }
}

async fn wait_servers(
    ep: &mut dyn GenericEndpoint,
    pred: impl Fn(&HashMap<ReplicaId, ServerInfo>) -> bool,
) -> HashMap<ReplicaId, ServerInfo> {
    within(async {
        loop {
            let info = servers(ep).await;
            if pred(&info) {
                return info;
            }
            time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
}

/// Waits until `path` grows strictly beyond `over` bytes, returning its size.
async fn wait_wal_over(path: &Path, over: u64, timeout: Duration) -> u64 {
    let deadline = time::Instant::now() + timeout;
    loop {
        let sz = std::fs::metadata(path).map_or(0, |m| m.len());
        if sz > over {
            return sz;
        }
        assert!(
            time::Instant::now() < deadline,
            "timed out waiting for {} to grow over {} bytes (now {} bytes)",
            path.display(),
            over,
            sz
        );
        time::sleep(Duration::from_millis(2)).await;
    }
}

/// Runs the MC-3 scenario with the given WAL-write fault on server 0.
///
/// `disk_fault` injects either WAL write failures (`disk_fail_pct=100`,
/// matching the model's `MCFailWalEntry`) or a pure slow disk
/// (`disk_delay_ms`, zero errors) on the prospective leader, then clears it on
/// crash-restart so the recovered replica has a healthy (still empty) WAL.
async fn run_mc3_scenario(disk_fault: Faults, label: &str) {
    println!("=== MC-3 reproduction ({label}) ===");

    // Server 0 elects itself quickly (short hear timeout); peers 1 and 2 have
    // long, ordered hear timeouts so server 0 is the first leader, server 1 is
    // the failover leader, and server 2 never steps up.
    let mut cluster = ProcCluster::start(&[
        "logger_sync=true\nbatch_interval_ms=1\nmax_batch_size=1\nlease_expire_ms=10000\n\
         hb_hear_timeout_min=1600\nhb_hear_timeout_max=1800\nhb_send_interval_ms=100",
        "logger_sync=true\nbatch_interval_ms=1\nmax_batch_size=1\nlease_expire_ms=10000\n\
         hb_hear_timeout_min=6500\nhb_hear_timeout_max=7000\nhb_send_interval_ms=100",
        "logger_sync=true\nbatch_interval_ms=1\nmax_batch_size=1\nlease_expire_ms=10000\n\
         hb_hear_timeout_min=10000\nhb_hear_timeout_max=10500\nhb_send_interval_ms=100",
    ])
    .await;
    let mut ctrl_ep = cluster.ctrl_client().await;

    // Step 1: server 0's local WAL writes ALL fail (disk_fail_pct=100), so its
    // PrepareBal(0, 257) never becomes durable; server 2's outgoing messages
    // are delayed by 500ms so its PrepareReply stays in flight long enough for
    // a one-way partition 0 -> 2 to be installed after peer 2 receives Prepare.
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::InjectFaults {
            servers: HashSet::from([0]),
            faults: disk_fault.clone(),
        },
    )
    .await;
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::InjectFaults {
            servers: HashSet::from([2]),
            faults: Faults {
                seed: SEED + 1,
                msg_delay_ms: 500,
                ..Faults::default()
            },
        },
    )
    .await;

    // Step 2: server 0 times out with bal_max_seen = 0, becomes leader and
    // allocates ballot 257 = ((0 >> 8) + 1) << 8 | (0 + 1) via
    // make_greater_ballot(0), submits PrepareBal asynchronously (fails on
    // disk) and immediately broadcasts Prepare(trigger_slot=0, ballot=257).
    wait_servers(ctrl_ep.as_mut(), |s| {
        s.get(&0).is_some_and(|i| i.is_leader)
            && s.values().filter(|i| i.is_leader).count() == 1
    })
    .await;
    println!("[Step 2] server 0 stepped up as leader at ballot 257 while its local WAL fails");

    // Step 3: both peers persist PrepareBal(0, 257). As soon as peer 2's WAL
    // records it (before its delayed PrepareReply reaches server 0), cut 0 -> 2.
    wait_wal_over(&cluster.wal_path(2), 8, Duration::from_secs(5)).await;
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::InjectFaults {
            servers: HashSet::from([0]),
            faults: Faults {
                cut_peers: HashSet::from([2]),
                ..disk_fault.clone()
            },
        },
    )
    .await;
    let w1_after_prep = wait_wal_over(&cluster.wal_path(1), 8, Duration::from_secs(5)).await;

    // Step 4: peer 2's in-flight PrepareReply(0, 257) still reaches server 0.
    // prepare_acks = {1, 2} reaches quorum_cnt = 2 WITHOUT server 0's own
    // PrepareBal being durable: 0 sets bal_prepared = 257 and broadcasts
    // Accept(0, 257, []) to peer 1 only (0 -> 2 is cut).
    let w1_after_acc0 =
        wait_wal_over(&cluster.wal_path(1), w1_after_prep, Duration::from_secs(6)).await;
    assert_eq!(
        cluster.wal_size(0),
        8,
        "server 0's WAL must still be header-only (PrepareBal/AcceptData never durable)"
    );

    // Step 5: a client write to leader 0 is accepted at ballot 257: slot 1 is
    // assigned VALUE_A, AcceptData(1, 257, VALUE_A) fails on server 0's disk,
    // and Accept(1, 257, VALUE_A) reaches peer 1 only (peer 2 is cut).
    let mut cli1 = cluster.client_with(Some("init_server_id=0")).await;
    let _rid_a = cli1.send_once(Command::Put {
        key: "k".into(),
        value: "VALUE_A".into(),
    });
    let w1_after_acc1 =
        wait_wal_over(&cluster.wal_path(1), w1_after_acc0, Duration::from_secs(6)).await;
    assert_eq!(
        cluster.wal_size(0),
        8,
        "server 0's WAL must still be header-only after Accept(1, 257, VALUE_A)"
    );
    println!(
        "[Step 5] peer 1 persisted uncommitted AcceptData(slot 1, bal 257, VALUE_A) \
         (wal1={w1_after_acc1} bytes); leader 0 WAL is 8 bytes (header-only)"
    );
    drop(cli1);

    // Step 6: isolate server 0 from both peers and clear its disk fault so the
    // restarted replica has a healthy (still empty) WAL but hears no peers.
    // `cut_peers` is one-way (outgoing only), so also cut 1 -> 0 and 2 -> 0 to
    // stop peers' Heartbeat(ballot=257) from raising the recovered replica's
    // bal_max_seen before it times out on its own.
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::InjectFaults {
            servers: HashSet::from([0]),
            faults: Faults {
                seed: SEED,
                cut_peers: HashSet::from([1, 2]),
                ..Faults::default()
            },
        },
    )
    .await;
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::InjectFaults {
            servers: HashSet::from([1]),
            faults: Faults {
                seed: SEED + 2,
                cut_peers: HashSet::from([0]),
                ..Faults::default()
            },
        },
    )
    .await;
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::InjectFaults {
            servers: HashSet::from([2]),
            faults: Faults {
                seed: SEED + 1,
                cut_peers: HashSet::from([0]),
                ..Faults::default()
            },
        },
    )
    .await;
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::CrashServers {
            servers: HashSet::from([0]),
            power_loss: false,
        },
    )
    .await;
    assert_eq!(
        cluster.wal_size(0),
        8,
        "recovered WAL is header-only, so recover_from_wal yields bal_max_seen = 0"
    );
    wait_servers(ctrl_ep.as_mut(), |s| {
        s.get(&0).is_some_and(|i| i.is_leader)
    })
    .await;
    println!(
        "[Step 6] server 0 crashed+restarted from empty WAL, recovered bal_max_seen = 0, \
         and stepped up AGAIN with ballot 257 (exact ballot reuse)"
    );
    time::sleep(Duration::from_millis(150)).await;

    // Step 7: re-open 0 -> 2 only; 0 -> 1 stays cut so peer 1's uncommitted
    // VALUE_A is not overwritten. Peer 1 skips the reused-ballot Prepare (its
    // slots are Accepting at ballot 257), while peer 2 (still Preparing) replies.
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::InjectFaults {
            servers: HashSet::from([0]),
            faults: Faults {
                seed: SEED,
                cut_peers: HashSet::from([1]),
                ..Faults::default()
            },
        },
    )
    .await;
    // Let peer 2 answer the restarted leader again (both directions open).
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::InjectFaults {
            servers: HashSet::from([2]),
            faults: Faults::default(),
        },
    )
    .await;

    // Client 2 commits a conflicting value VALUE_B in slot 1 at the REUSED
    // ballot 257 with quorum {0, 2}, and reads it back from leader 0.
    let mut cli2 = cluster.client_with(Some("init_server_id=0")).await;
    let old = cli2.put("k", "VALUE_B").await;
    assert_eq!(old, None, "Put(k, VALUE_B) must commit as the first write");
    let got0 = cli2.get("k").await;
    assert_eq!(
        got0.as_deref(),
        Some("VALUE_B"),
        "leader 0 must read back the committed VALUE_B"
    );
    println!(
        "[Step 7] client 2 committed Put(k, VALUE_B) in slot 1 at reused ballot 257 \
         (quorum {{0, 2}}); leader 0 Get(k) -> Some(\"VALUE_B\")"
    );

    // Step 8: heal the network. Leader 0's Heartbeat(ballot=257, commit_bar>=2)
    // reaches peer 1, whose slot 1 still holds VALUE_A at ballot 257, so
    // advance_commit_bar() durably commits and executes VALUE_A there.
    for s in [0u8, 1, 2] {
        ctrl(
            ctrl_ep.as_mut(),
            CtrlRequest::InjectFaults {
                servers: HashSet::from([s]),
                faults: Faults::default(),
            },
        )
        .await;
    }
    time::sleep(Duration::from_millis(500)).await;

    // Step 9: pause server 0; peer 1 times out and gets elected at a higher
    // ballot. A normal client reading through leader 1 observes VALUE_A.
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::PauseServers {
            servers: HashSet::from([0]),
        },
    )
    .await;
    wait_servers(ctrl_ep.as_mut(), |s| {
        s.get(&1).is_some_and(|i| i.is_leader)
    })
    .await;
    println!("[Step 9] server 0 paused; server 1 elected as the new leader");

    let mut value_from_1: Option<Option<String>> = None;
    for _ in 0..20 {
        let mut cli3 = cluster.client_with(Some("init_server_id=1")).await;
        let reply = time::timeout(Duration::from_millis(1500), async {
            cli3.call(Command::Get { key: "k".into() }, Duration::from_millis(1200))
                .await
        })
        .await;
        if let Ok(Some(CommandResult::Get { value })) = reply {
            value_from_1 = Some(value);
            break;
        }
        time::sleep(Duration::from_millis(50)).await;
    }
    let value_from_1 = value_from_1.expect("never received a Get reply from new leader 1");
    println!("[Step 9] after failover, client Get(k) through leader 1 -> {value_from_1:?}");

    assert_eq!(
        value_from_1.as_deref(),
        Some("VALUE_A"),
        "peer 1 permanently committed/executed the never-acknowledged VALUE_A in slot 1"
    );
    assert_ne!(
        value_from_1, got0,
        "replicas permanently diverged in slot 1: leader 0/2 hold VALUE_B, leader 1 holds VALUE_A"
    );

    println!(
        "BUG MC-3 REPRODUCED: committed Put(k, VALUE_B) in slot 1 at ballot 257 \
         (quorum {{0, 2}}) while leader 1 permanently returns VALUE_A from the same slot"
    );

    cluster.shutdown_cleanly();
}

/// Variant A: the leader's local WAL write fails with an I/O error (matches
/// the model's `MCFailWalEntry` transition in `MC_hunt_wal_sim_promise.out`).
#[tokio::test]
async fn repro_mc3_wal_write_failure_ballot_reuse() {
    run_mc3_scenario(
        Faults {
            seed: SEED,
            disk_fail_pct: 100,
            ..Faults::default()
        },
        "disk_fail_pct=100 matching MCFailWalEntry",
    )
    .await;
}

/// Variant B: the leader's local WAL write is merely slow (no disk errors);
/// the crash arrives before the asynchronous append completes.
#[tokio::test]
async fn repro_mc3_slow_disk_crash_ballot_reuse() {
    run_mc3_scenario(
        Faults {
            seed: SEED,
            disk_delay_ms: 1500,
            ..Faults::default()
        },
        "disk_delay_ms=1500 pure slow disk + crash",
    )
    .await;
}
