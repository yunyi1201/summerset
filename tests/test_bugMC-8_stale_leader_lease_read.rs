//! MC-8 reproduction: 0-RTT LeaderLeaseRead served from a stale state after a
//! failover because `peer_accept_max` is computed from contiguous `accept_bar`s.
//!
//! Spawns three real `summerset_server` processes (MultiPaxos, 3 replicas) and
//! drives them only through the public client / control APIs.
//!
//! Escalation:
//! - Level 0: no fault injection at all. Log gaps are produced by pausing a
//!   replica, committing a slot on the remaining majority, then crash-resetting
//!   the paused replica so its replayed WAL never includes the missed slot.
//! - Level 1: identical, plus a built-in `InjectFaults` disk delay of 800 ms on
//!   the gapped follower to widen the Accept -> AcceptReply race window.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command as OsCommand, Stdio};
use std::sync::LazyLock;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use summerset::{
    ApiReply, ApiRequest, Command, CommandResult, CtrlReply, CtrlRequest, Faults,
    GenericEndpoint, ReplicaId, RequestId, ServerInfo, SmrProtocol,
};
use tempfile::TempDir;
use tokio::net::TcpSocket;
use tokio::sync::watch;
use tokio::time;

const TIMEOUT: Duration = Duration::from_secs(20);

const COMMON_CFG: &str = "lease_expire_ms=1200\nenable_leader_leases=true\n\
                          urgent_commit_notice=true\nhb_send_interval_ms=20\nmax_batch_size=1";

fn free_addr() -> SocketAddr {
    static START: LazyLock<u32> = LazyLock::new(|| {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        now.subsec_nanos() ^ std::process::id()
    });
    static NEXT: AtomicU32 = AtomicU32::new(0);
    for _ in 0..12000 {
        let n = START.wrapping_add(NEXT.fetch_add(1, Ordering::Relaxed));
        let port = u16::try_from(40000 + n % 9000).unwrap();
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
    async fn start(extra_cfgs: [&str; 3]) -> Self {
        let bin = server_bin();
        assert!(
            bin.exists(),
            "summerset_server binary missing at {}; build it first",
            bin.display()
        );

        let (srv_addr, cli_addr) = (free_addr(), free_addr());
        let mut manager = within(SmrProtocol::MultiPaxos.new_cluster_manager_setup(
            srv_addr, cli_addr, 3,
        ))
        .await
        .unwrap();
        let (tx_term, rx_term) = watch::channel(false);
        tokio::spawn(async move { manager.run(rx_term).await });

        let dir = TempDir::new().unwrap();
        let mut children = Vec::with_capacity(3);
        for id in 0..3u8 {
            let api_addr = free_addr();
            let p2p_addr = free_addr();
            let wal = dir.path().join(format!("{id}.wal")).display().to_string();
            let snap = dir.path().join(format!("{id}.snap")).display().to_string();
            let raw_cfg = format!(
                "backer_path='{wal}'\nsnapshot_path='{snap}'\n{COMMON_CFG}\n{}",
                extra_cfgs[id as usize]
            );
            let cfg_arg = raw_cfg.replace('\n', "+");
            let log_file = File::create(dir.path().join(format!("server-{id}.log"))).unwrap();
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
                .env("RUST_LOG", "debug")
                .stdout(Stdio::null())
                .stderr(Stdio::from(log_file))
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
        wait_servers(ep.as_mut(), |s| s.len() == 3).await;
        cluster
    }

    /// Control endpoint (talks only to the cluster manager).
    async fn ctrl_client(&self) -> Box<dyn GenericEndpoint> {
        SmrProtocol::MultiPaxos
            .new_client_endpoint(self.cli_addr, None)
            .await
            .unwrap()
    }

    async fn client_with(&self, config: &str) -> Box<dyn GenericEndpoint> {
        let mut ep = SmrProtocol::MultiPaxos
            .new_client_endpoint(self.cli_addr, Some(config))
            .await
            .unwrap();
        ep.connect().await.unwrap();
        ep
    }

    fn server_log(&self, id: ReplicaId) -> String {
        std::fs::read_to_string(self.dir.path().join(format!("server-{id}.log")))
            .unwrap_or_default()
    }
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

struct Client {
    ep: Box<dyn GenericEndpoint>,
    next_req_id: RequestId,
}

enum GetAttempt {
    Value(Option<String>),
    Redirect(Option<ReplicaId>),
    Timeout,
}

impl Client {
    async fn connect(cluster: &ProcCluster, server: ReplicaId) -> Self {
        let ep = cluster
            .client_with(&format!("init_server_id={server}"))
            .await;
        Client {
            ep,
            next_req_id: 1,
        }
    }

    fn next_id(&mut self) -> RequestId {
        let id = self.next_req_id;
        self.next_req_id += 1;
        id
    }

    /// Sends one request (retrying redirects) until a result reply arrives.
    async fn call_with_id(
        &mut self,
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
                let mut sent = self.ep.send_req(Some(&req)).unwrap();
                while !sent {
                    tokio::task::yield_now().await;
                    sent = self.ep.send_req(None).unwrap();
                }
                loop {
                    if let ApiReply::Reply {
                        id: rid, result, ..
                    } = self.ep.recv_reply().await.unwrap()
                        && rid == id
                    {
                        match result {
                            Some(r) => return r,
                            None => break,
                        }
                    }
                }
                time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .ok()
    }

    async fn put(&mut self, key: &str, value: &str) -> Option<String> {
        let id = self.next_id();
        let cmd = Command::Put {
            key: key.into(),
            value: value.into(),
        };
        match self.call_with_id(id, cmd, TIMEOUT).await {
            Some(CommandResult::Put { old_value }) => old_value,
            result => panic!("unexpected put result {result:?}"),
        }
    }

    /// Sends one Get and reports whether it was answered (Value), redirected,
    /// or timed out.
    async fn try_get(&mut self, key: &str, wait: Duration) -> GetAttempt {
        let id = self.next_id();
        let req = ApiRequest::Req {
            id,
            cmd: Command::Get { key: key.into() },
        };
        let mut sent = self.ep.send_req(Some(&req)).unwrap();
        while !sent {
            tokio::task::yield_now().await;
            sent = self.ep.send_req(None).unwrap();
        }
        let deadline = time::Instant::now() + wait;
        loop {
            match time::timeout_at(deadline, self.ep.recv_reply()).await {
                Err(_) => return GetAttempt::Timeout,
                Ok(Ok(ApiReply::Reply {
                    id: rid,
                    result,
                    redirect,
                    ..
                })) => {
                    if rid != id {
                        continue;
                    }
                    return match result {
                        Some(CommandResult::Get { value }) => GetAttempt::Value(value),
                        Some(other) => panic!("unexpected Get result {other:?}"),
                        None => GetAttempt::Redirect(redirect),
                    };
                }
                Ok(Ok(_)) => continue,
                Ok(Err(e)) => panic!("recv_reply failed: {e}"),
            }
        }
    }
}

/// Polls `key` on `leader` until some Get receives a normal command result and
/// returns that value (the first read answered without going through
/// redirection).
async fn first_served_get(
    cluster: &ProcCluster,
    leader: ReplicaId,
    key: &str,
    overall: Duration,
) -> Option<String> {
    let mut cli = Client::connect(cluster, leader).await;
    let deadline = time::Instant::now() + overall;
    loop {
        if time::Instant::now() >= deadline {
            panic!("no Get({key}) reply from server {leader} within {overall:?}");
        }
        match cli.try_get(key, Duration::from_millis(150)).await {
            GetAttempt::Value(v) => return v,
            GetAttempt::Timeout => time::sleep(Duration::from_millis(2)).await,
            GetAttempt::Redirect(Some(r)) if r == leader => {
                time::sleep(Duration::from_millis(2)).await;
            }
            GetAttempt::Redirect(_) => {
                // Redirected to some other replica: drop this connection and
                // start a fresh client pinned to `leader`.
                let _ = cli.ep.leave(false).await;
                cli = Client::connect(cluster, leader).await;
                time::sleep(Duration::from_millis(5)).await;
            }
        }
    }
}

async fn wait_get_value(
    cli: &mut Client,
    key: &str,
    expected: &str,
    timeout: Duration,
) -> Option<String> {
    let deadline = time::Instant::now() + timeout;
    loop {
        if time::Instant::now() >= deadline {
            panic!("Get({key}) did not reach {expected:?} within {timeout:?}");
        }
        let id = cli.next_id();
        let cmd = Command::Get { key: key.into() };
        if let Some(CommandResult::Get { value }) =
            cli.call_with_id(id, cmd, Duration::from_millis(300)).await
            && value.as_deref() == Some(expected)
        {
            return value;
        }
        time::sleep(Duration::from_millis(10)).await;
    }
}

fn dump_log_excerpt(cluster: &ProcCluster, tag: &str, id: ReplicaId) {
    let log = cluster.server_log(id);
    let needles = [
        "becoming a leader",
        "enter Prepare phase",
        "peer_accept_max updated",
        "enter Accept phase for slot",
        "committed instance at slot",
        "lease promise held",
        "recovered from wal log",
    ];
    let lines: Vec<&str> = log
        .lines()
        .filter(|l| needles.iter().any(|n| l.contains(n)))
        .collect();
    println!("[{tag}] Relevant server {id} debug log lines ({}):", lines.len());
    for l in lines.iter().take(24) {
        println!("  {l}");
    }
    if std::env::var_os("MC8_FULL_LOG").is_some() {
        for sid in 0..3u8 {
            let log = cluster.server_log(sid);
            let all: Vec<&str> = log.lines().collect();
            println!("[{tag}] FULL server {sid} log ({} lines):", all.len());
            for l in all {
                println!("  [{sid}] {l}");
            }
        }
    }
}

/// Shared reproduction flow. Returns `(first_get, post_commit_get, cluster)`.
/// `disk_delay_ms > 0` injects a timing-only disk delay on the gapped follower
/// to widen the stale-read window (Level 1).
async fn run_lease_read_scenario(
    tag: &str,
    disk_delay_ms: u64,
) -> (Option<String>, Option<String>, ProcCluster) {
    // Server 2 has the shortest hear timeout -> initial leader.
    // Server 1 may never step up -> gapped follower F.
    // Server 0 has the longest hear timeout -> successor leader A.
    let cfg_a = "hb_hear_timeout_min=420\nhb_hear_timeout_max=540";
    let cfg_f = "hb_hear_timeout_min=300\nhb_hear_timeout_max=420\ndisallow_step_up=true";
    let cfg_l = "hb_hear_timeout_min=150\nhb_hear_timeout_max=250";
    let cluster = ProcCluster::start([cfg_a, cfg_f, cfg_l]).await;

    let mut ctrl_ep = cluster.ctrl_client().await;
    let info = wait_servers(ctrl_ep.as_mut(), |s| {
        s.len() == 3 && s.values().filter(|v| v.is_leader).count() == 1
    })
    .await;
    let leader = info
        .iter()
        .find(|(_, v)| v.is_leader)
        .map(|(&id, _)| id)
        .unwrap();
    assert_ne!(leader, 1, "disallow_step_up replica must not be leader");
    let new_leader: ReplicaId = if leader == 2 { 0 } else { 2 };
    let follower: ReplicaId = 1;
    println!(
        "[{tag}] Server {leader} elected initial leader (new_leader={new_leader}, follower={follower})"
    );

    // Let the leader lease and heartbeats settle.
    time::sleep(Duration::from_millis(400)).await;

    let mut cli_l = Client::connect(&cluster, leader).await;
    assert_eq!(cli_l.put("a", "1").await, None);
    assert_eq!(cli_l.put("b", "2").await, None);
    println!("[{tag}] Baseline slots 0-1 committed on leader {leader}");
    // Let the follower learn commits and both followers build leases.
    time::sleep(Duration::from_millis(300)).await;

    // --- Create a log gap at slot 3 on follower: it is paused while
    // Put("gap","g") commits on {leader, new_leader}, then crash-reset from
    // its WAL (which never saw slot 3). Note slot 0 is the empty trigger
    // instance committed by the initial leader's Prepare, slots 1-2 are the
    // baseline puts, so the gap put lands in slot 3.
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::PauseServers {
            servers: HashSet::from([follower]),
        },
    )
    .await;
    assert_eq!(cli_l.put("gap", "g").await, None);
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::CrashServers {
            servers: HashSet::from([follower]),
            power_loss: false,
        },
    )
    .await;
    println!(
        "[{tag}] Committed Put(gap, g) at slot 3 on quorum {{{leader}, {new_leader}}}; \
         follower {follower} was paused and reset without slot 3"
    );
    time::sleep(Duration::from_millis(250)).await;

    // --- Put("k1","v1") at slot 4 while new_leader is paused, so it is
    // committed on {leader, follower} and acknowledged, but new_leader misses
    // slot 4. Follower accepted slot 4 yet its contiguous accept_bar stays 3
    // because it has a Null hole at slot 3.
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::PauseServers {
            servers: HashSet::from([new_leader]),
        },
    )
    .await;
    assert_eq!(cli_l.put("k1", "v1").await, None);
    println!(
        "[{tag}] Put(k1, v1) COMMITTED and ACKNOWLEDGED to client by leader {leader} \
         (quorum {{{leader}, {follower}}})"
    );
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::CrashServers {
            servers: HashSet::from([new_leader]),
            power_loss: false,
        },
    )
    .await;
    println!(
        "[{tag}] Reset new_leader {new_leader} while paused so it misses slot 4 \
         (WAL only has slots 0-3)"
    );
    time::sleep(Duration::from_millis(100)).await;

    if disk_delay_ms > 0 {
        // Timing assistance only: delay WAL writes on the gapped follower so
        // the window between Accept(3) and AcceptReply(3) is ~800 ms.
        ctrl(
            ctrl_ep.as_mut(),
            CtrlRequest::InjectFaults {
                servers: HashSet::from([follower]),
                faults: Faults {
                    disk_delay_ms,
                    ..Faults::default()
                },
            },
        )
        .await;
    }

    // --- Take the old leader down; new_leader times out and becomes the new
    // leader while the gapped follower cannot step up.
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::PauseServers {
            servers: HashSet::from([leader]),
        },
    )
    .await;
    println!("[{tag}] Paused old leader {leader}; waiting for server {new_leader} to step up");

    wait_servers(ctrl_ep.as_mut(), |s| {
        s.get(&new_leader).is_some_and(|v| v.is_leader)
    })
    .await;
    println!("[{tag}] Server {new_leader} stepped up; polling Get(k1) on server {new_leader}");

    let first = first_served_get(&cluster, new_leader, "k1", Duration::from_secs(15)).await;
    println!("[{tag}] First Get(k1) served by new leader {new_leader} returned: {first:?}");

    let mut cli_a = Client::connect(&cluster, new_leader).await;
    let post = wait_get_value(&mut cli_a, "k1", "v1", Duration::from_secs(8)).await;
    println!("[{tag}] Post-commit Get(k1) served by leader {new_leader} returned: {post:?}");

    dump_log_excerpt(&cluster, tag, new_leader);
    (first, post, cluster)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn level0_stale_leader_lease_read_no_faults() {
    let (first, post, _cluster) =
        run_lease_read_scenario("Level 0", 0).await;
    let stale_seen = first.is_none() && post.as_deref() == Some("v1");
    println!("[Level 0] stale_seen = {stale_seen}");
    assert_eq!(post.as_deref(), Some("v1"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn level1_stale_leader_lease_read_with_timing_assist() {
    let (first, post, _cluster) =
        run_lease_read_scenario("Level 1", 800).await;
    assert_eq!(
        post.as_deref(),
        Some("v1"),
        "post-commit Get(k1) should observe the acknowledged write"
    );
    assert_eq!(
        first, None,
        "expected stale Get(k1)=None before slot 4 was committed on the new leader"
    );
    println!(
        "[Level 1] LINEARIZABILITY VIOLATION REPRODUCED: Get(k1) returned None after \
         Put(k1, v1) was acknowledged, then Some(\"v1\") after slot 4 committed!"
    );
}
