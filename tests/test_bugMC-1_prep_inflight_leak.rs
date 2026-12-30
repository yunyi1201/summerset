//! Level-0 black-box reproduction test for MC-1.
//! A failed async PrepareBal WAL append is silently dropped by StorageHub, permanently
//! leaking inst.prep_inflight and wedging a healthy 2-of-3 MultiPaxos quorum.
//!
//! Uses only public Summerset APIs (`SmrProtocol::MultiPaxos`, real `summerset_server`
//! processes, `CtrlRequest::PauseServers` / `ResumeServers` / `InjectFaults` /
//! `CrashServers`, and normal client `Command::Put`). No source modifications or
//! state injection are used.
//!
//! Three tests: a healthy-quorum control, the MC-1 leader path (matches the
//! `MCBecomeLeader(0, 0)` -> `MCFailWalEntry(0)` counterexample), and the follower
//! path (failed PrepareBal in `handle_msg_prepare`).

use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use summerset::{
    ApiReply, ApiRequest, Command, CommandResult, CtrlReply, CtrlRequest, Faults, GenericEndpoint,
    ReplicaId, ServerInfo, SmrProtocol,
};
use tempfile::TempDir;
use tokio::io::AsyncReadExt;
use tokio::net::TcpSocket;
use tokio::process::{self, Child};
use tokio::sync::watch;
use tokio::time;

const EXE: &str = env!("CARGO_BIN_EXE_summerset_server");
const TIMEOUT: Duration = Duration::from_secs(15);

/// Held while probing ports or spawning processes: as sockets cannot be made
/// close-on-exec atomically on macOS, a probe socket open during a spawn could
/// leak into the child and keep its port taken.
static SPAWNING: Mutex<()> = Mutex::new(());

/// Returns an unused local address. Ports are taken in turn, from a random
/// start, below the OS ephemeral range, so none can be grabbed by other tests'
/// connections before the node under test binds it.
fn free_addr() -> SocketAddr {
    static START: LazyLock<u32> = LazyLock::new(|| {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        now.subsec_nanos() ^ std::process::id()
    });
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let _spawning = SPAWNING.lock().unwrap_or_else(PoisonError::into_inner);
    for _ in 0..12000 {
        let n = START.wrapping_add(NEXT.fetch_add(1, Ordering::Relaxed));
        let port = u16::try_from(20000 + n % 12000).unwrap();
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

/// Awaits a future, failing the test if it takes longer than `TIMEOUT`, so
/// that no test can hang (and linger around) forever.
#[track_caller]
fn within<T>(fut: impl Future<Output = T>) -> impl Future<Output = T> {
    let caller = std::panic::Location::caller();
    async move {
        time::timeout(TIMEOUT, fut)
            .await
            .unwrap_or_else(|_| panic!("timed out at {caller}"))
    }
}

fn spawn(cmd: &mut process::Command) -> Child {
    let _spawning = SPAWNING.lock().unwrap_or_else(PoisonError::into_inner);
    cmd.spawn().unwrap()
}

/// Prepares the server executable with given whitespace-separated args.
fn exe(args: &str) -> process::Command {
    let mut cmd = process::Command::new(EXE);
    cmd.args(args.split_whitespace())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .env("SUMMERSET_EXIT_WITH_PARENT", std::process::id().to_string())
        .kill_on_drop(true);
    cmd
}

/// Spawns the server executable, capturing its stderr into `log` so the test
/// can observe the failed WAL append being logged. With `trace`, also enables
/// protocol trace logging (via `RUST_LOG`).
fn spawn_logged(args: &str, trace: bool) -> (Child, Arc<Mutex<Vec<u8>>>) {
    let mut cmd = process::Command::new(EXE);
    cmd.args(args.split_whitespace())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .env("SUMMERSET_EXIT_WITH_PARENT", std::process::id().to_string())
        .kill_on_drop(true);
    if trace {
        cmd.env("RUST_LOG", "summerset=trace");
    }
    let mut child = spawn(&mut cmd);
    let stderr = child.stderr.take().unwrap();
    let log: Arc<Mutex<Vec<u8>>> = Arc::new(Mutex::new(Vec::new()));
    let log2 = log.clone();
    tokio::spawn(async move {
        let mut reader = tokio::io::BufReader::new(stderr);
        let mut chunk = [0u8; 4096];
        loop {
            match reader.read(&mut chunk).await {
                Ok(0) | Err(_) => break,
                Ok(n) => log2.lock().unwrap().extend_from_slice(&chunk[..n]),
            }
        }
    });
    (child, log)
}

/// Awaits until the captured server log shows a failed WAL append, returning
/// whether it appeared within `dur`.
async fn wait_wal_error(log: &Arc<Mutex<Vec<u8>>>, dur: Duration) -> bool {
    let begin = Instant::now();
    loop {
        if String::from_utf8_lossy(&log.lock().unwrap())
            .contains("error during logging: injected disk failure")
        {
            return true;
        }
        if begin.elapsed() >= dur {
            return false;
        }
        time::sleep(Duration::from_millis(50)).await;
    }
}

/// Awaits until the count of `marker` in the captured server log rises above
/// `min_count`, returning whether it did within `dur`.
async fn wait_log_marker(
    log: &Arc<Mutex<Vec<u8>>>,
    marker: &str,
    min_count: usize,
    dur: Duration,
) -> bool {
    let begin = Instant::now();
    loop {
        let count = String::from_utf8_lossy(&log.lock().unwrap())
            .matches(marker)
            .count();
        if count > min_count {
            return true;
        }
        if begin.elapsed() >= dur {
            return false;
        }
        time::sleep(Duration::from_millis(50)).await;
    }
}

/// Sends a control request to the manager and returns its reply.
async fn ctrl(ep: &mut dyn GenericEndpoint, req: CtrlRequest) -> CtrlReply {
    ep.ctrl_stub().send_req_insist(&req).await.unwrap();
    within(ep.ctrl_stub().recv_reply()).await.unwrap()
}

/// Queries the servers known to the manager.
async fn servers(ep: &mut dyn GenericEndpoint) -> HashMap<ReplicaId, ServerInfo> {
    match ctrl(ep, CtrlRequest::QueryInfo).await {
        CtrlReply::QueryInfo { servers_info, .. } => servers_info,
        reply => panic!("unexpected reply {reply:?}"),
    }
}

/// Polls the manager until `pred` holds over the servers info.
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
            time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
}

/// Starts an in-process manager of a cluster of `population` servers,
/// returning its server-facing and client-facing addresses.
async fn start_manager(protocol: SmrProtocol, population: u8) -> (SocketAddr, SocketAddr) {
    let (srv_addr, cli_addr) = (free_addr(), free_addr());
    let mut manager = within(protocol.new_cluster_manager_setup(srv_addr, cli_addr, population))
        .await
        .unwrap();
    let (tx_term, rx_term) = watch::channel(false);
    tokio::spawn(async move {
        let _tx_term = tx_term; // run until the test ends
        manager.run(rx_term).await
    });
    (srv_addr, cli_addr)
}

/// Composes args for the server executable to join the manager at `srv_addr`
/// as server `id`, with fresh ports, its WAL file under `dir`, and given extra
/// config (`+`-prefixed).
fn server_args(dir: &Path, srv_addr: SocketAddr, id: u8, extra_config: &str) -> String {
    format!(
        "-p MultiPaxos -b 127.0.0.1 -a {} -i {} -m {srv_addr} --id {id} --threads 2 --config backer_path='{}'+snapshot_path='{}'+max_batch_size=1+hb_hear_timeout_min=150+hb_hear_timeout_max=250+hb_send_interval_ms=20{extra_config}",
        free_addr().port(),
        free_addr().port(),
        dir.join(format!("wal{id}")).display(),
        dir.join(format!("snap{id}")).display(),
    )
}

/// Returns a client endpoint of the manager at `cli_addr`, connected to the
/// servers once all `population` of them have joined.
async fn connect_client(
    protocol: SmrProtocol,
    cli_addr: SocketAddr,
    population: usize,
) -> Box<dyn GenericEndpoint> {
    let mut ep = within(protocol.new_client_endpoint(cli_addr, None))
        .await
        .unwrap();
    within(async {
        while matches!(ctrl(ep.as_mut(), CtrlRequest::QueryInfo).await,
            CtrlReply::QueryInfo { servers_info, .. } if servers_info.len() < population)
        {
            time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    within(ep.connect()).await.unwrap();
    ep
}

/// Returns a client endpoint connected directly to server `id`.
async fn connect_to(
    protocol: SmrProtocol,
    cli_addr: SocketAddr,
    id: u8,
) -> Box<dyn GenericEndpoint> {
    let mut ep = within(
        protocol.new_client_endpoint(cli_addr, Some(&format!("init_server_id={id}"))),
    )
    .await
    .unwrap();
    within(ep.connect()).await.unwrap();
    ep
}

/// Sends one Put and re-sends it on every redirect for up to `dur`, returning
/// the first real result (if any), the total number of redirect replies, and
/// how many redirects pointed at each replica.
async fn put_counting_redirects(
    ep: &mut dyn GenericEndpoint,
    id: u64,
    dur: Duration,
) -> (Option<CommandResult>, u32, HashMap<ReplicaId, u32>) {
    let mut redirects = 0u32;
    let mut by_target: HashMap<ReplicaId, u32> = HashMap::new();
    let begin = Instant::now();
    let req = ApiRequest::Req {
        id,
        cmd: Command::Put {
            key: "k".into(),
            value: "v".into(),
        },
    };
    loop {
        let mut sent = ep.send_req(Some(&req)).unwrap();
        while !sent {
            tokio::task::yield_now().await;
            sent = ep.send_req(None).unwrap();
        }
        match time::timeout(Duration::from_millis(800), ep.recv_reply()).await {
            Ok(Ok(ApiReply::Reply {
                result: Some(result),
                ..
            })) => return (Some(result), redirects, by_target),
            Ok(Ok(ApiReply::Reply {
                result: None,
                redirect: Some(target),
                ..
            })) => {
                redirects += 1;
                *by_target.entry(target).or_insert(0) += 1;
            }
            Ok(Ok(_)) | Ok(Err(_)) | Err(_) => {}
        }
        if begin.elapsed() >= dur {
            break;
        }
        time::sleep(Duration::from_millis(20)).await;
    }
    (None, redirects, by_target)
}

/// Asserts a transient disk write fault cleared and both live replicas healthy
/// still leave the 2-of-3 quorum wedged: every Put is redirected forever.
fn assert_wedged(
    label: &str,
    res: &Option<CommandResult>,
    redirects: u32,
    by_target: &HashMap<ReplicaId, u32>,
    self_target: ReplicaId,
) {
    assert_eq!(
        res, &None,
        "[{label}] expected NO result (wedged), got {res:?}"
    );
    assert!(
        redirects > 0,
        "[{label}] expected redirect replies, got 0 (no request was processed?)"
    );
    assert!(
        by_target.get(&self_target).copied().unwrap_or(0) > 0,
        "[{label}] expected self-redirects to replica {self_target}, got {by_target:?}"
    );
}

/// A healthy 2-of-3 quorum (server 2 paused) commits a Put immediately with
/// zero redirects — the negative control for both fault tests.
#[tokio::test]
async fn mc1_control_healthy_two_of_three_quorum_commits_immediately() {
    let dir = TempDir::new().unwrap();
    let protocol = SmrProtocol::MultiPaxos;
    let (srv_addr, cli_addr) = start_manager(protocol, 3).await;
    let _servers: Vec<_> = (0..3u8)
        .map(|id| spawn(&mut exe(&server_args(dir.path(), srv_addr, id, ""))))
        .collect();
    let mut ctrl_ep = connect_client(protocol, cli_addr, 3).await;

    // normal f = 1 fault: server 2 paused, {0, 1} still a majority quorum
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::PauseServers {
            servers: HashSet::from([2]),
        },
    )
    .await;
    let info = wait_servers(ctrl_ep.as_mut(), |s| {
        s.values().filter(|v| v.is_leader).count() == 1
    })
    .await;
    let leader = info
        .iter()
        .find(|(_, v)| v.is_leader)
        .map(|(&id, _)| id)
        .unwrap();
    let mut ep = connect_to(protocol, cli_addr, leader).await;

    let (res, redirects, _) = put_counting_redirects(ep.as_mut(), 1, Duration::from_secs(3)).await;
    println!(
        "[MC-1 Control] Client Put on healthy 2/3 quorum: result={res:?}, redirects={redirects}"
    );
    assert_eq!(redirects, 0);
    assert!(matches!(
        res,
        Some(CommandResult::Put { old_value: None })
    ));
}

/// MC-1 leader path: replica 0's own PrepareBal append fails while stepping up
/// (`become_a_leader`), leaking its `prep_inflight`, and the healthy 2-of-3
/// quorum {0, 1} stays wedged across retrigger cycles AND across a leadership
/// change to replica 1 at a higher ballot — until replica 0 alone is restarted.
#[tokio::test]
async fn mc1_leader_prepare_bal_disk_error_permanently_wedges_quorum() {
    let dir = TempDir::new().unwrap();
    let protocol = SmrProtocol::MultiPaxos;
    let (srv_addr, cli_addr) = start_manager(protocol, 3).await;
    let (mut _c0, log0) = spawn_logged(&server_args(dir.path(), srv_addr, 0, ""), false);
    let _c1 = spawn(&mut exe(&server_args(dir.path(), srv_addr, 1, "")));
    let _c2 = spawn(&mut exe(&server_args(dir.path(), srv_addr, 2, "")));
    let mut ctrl_ep = connect_client(protocol, cli_addr, 3).await;

    // f = 1: only {0, 1} will be live; replica 2 stays paused
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::PauseServers {
            servers: HashSet::from([1, 2]),
        },
    )
    .await;
    // force replica 0 through a fresh election with healthy disks first: a
    // crash under an active disk fault would also fail recovery's WAL
    // truncate, so restart clean and inject the fault right after recovery,
    // well inside the 150-250ms heartbeat-timeout window before step-up
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::CrashServers {
            servers: HashSet::from([0]),
            power_loss: false,
        },
    )
    .await;
    // transient 100% disk write failure on replica 0 only, injected after
    // recovery but before its next become_a_leader PrepareBal append
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::InjectFaults {
            servers: HashSet::from([0]),
            faults: Faults {
                seed: 42,
                disk_fail_pct: 100,
                ..Faults::default()
            },
        },
    )
    .await;
    // replica 0's become_a_leader PrepareBal append now fails and is silently
    // skipped by StorageHub (MCBecomeLeader(0,0) -> MCFailWalEntry(0))
    assert!(
        wait_wal_error(&log0, Duration::from_secs(15)).await,
        "never observed replica 0's failed WAL append"
    );
    println!(
        "[MC-1 Leader Path] Observed server 0 WAL error: [ERROR] (0) error during logging: injected disk failure"
    );

    // clear ALL faults: both live replicas {0, 1} now have healthy disks
    time::sleep(Duration::from_secs(1)).await;
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::InjectFaults {
            servers: HashSet::new(),
            faults: Faults::default(),
        },
    )
    .await;
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::ResumeServers {
            servers: HashSet::from([1]),
        },
    )
    .await;
    time::sleep(Duration::from_secs(1)).await;
    println!(
        "[MC-1 Leader Path] QueryInfo: {:?}",
        servers(ctrl_ep.as_mut()).await
    );

    // the healthy quorum {0, 1} is wedged: leader 0 redirects every Put to
    // itself forever (bal_prepared stays 0)
    let mut ep0 = connect_to(protocol, cli_addr, 0).await;
    let (res, redirects, by_target) =
        put_counting_redirects(ep0.as_mut(), 1, Duration::from_secs(3)).await;
    println!(
        "[MC-1 Leader Path] Client Put over 3s on healthy 2/3 quorum after transient fault cleared: result={res:?}, total_redirects={redirects}, self_redirects_to_0={}",
        by_target.get(&0).copied().unwrap_or(0)
    );
    assert_wedged("MC-1 Leader Path", &res, redirects, &by_target, 0);

    // force a leadership change to replica 1 at a higher ballot b2 > b1: it
    // too gets wedged, because replica 0's leaked prep_inflight keeps the
    // newer PrepareBal completion from ever replying
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::PauseServers {
            servers: HashSet::from([0]),
        },
    )
    .await;
    wait_servers(ctrl_ep.as_mut(), |s| s.get(&1).is_some_and(|v| v.is_leader)).await;
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::ResumeServers {
            servers: HashSet::from([0]),
        },
    )
    .await;
    time::sleep(Duration::from_secs(1)).await;

    let mut ep1 = connect_to(protocol, cli_addr, 1).await;
    let (res, redirects, by_target) =
        put_counting_redirects(ep1.as_mut(), 2, Duration::from_secs(2)).await;
    println!(
        "[MC-1 Leader Path] Client Put over 2s AFTER server 1 stepped up at higher ballot b2: result={res:?}, total_redirects={redirects}, self_redirects_to_1={}",
        by_target.get(&1).copied().unwrap_or(0)
    );
    assert_wedged("MC-1 Leader Path", &res, redirects, &by_target, 1);

    // restarting ONLY the affected replica 0 immediately recovers the same
    // 2-of-3 quorum (server 2 still paused)
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::CrashServers {
            servers: HashSet::from([0]),
            power_loss: false,
        },
    )
    .await;
    time::sleep(Duration::from_millis(500)).await;
    let mut ep1 = connect_to(protocol, cli_addr, 1).await;
    let (res, _, _) = put_counting_redirects(ep1.as_mut(), 3, Duration::from_secs(5)).await;
    println!(
        "[MC-1 Leader Path] Client Put AFTER restarting server 0 (server 2 still paused): {res:?}"
    );
    assert!(matches!(
        res,
        Some(CommandResult::Put { old_value: None })
    ));
}

/// MC-1 follower path: follower replica 1's PrepareBal append fails while
/// handling the leader's Prepare (`handle_msg_prepare`), leaking its
/// `prep_inflight`, and the healthy 2-of-3 quorum {0, 1} stays wedged until
/// replica 1 alone is restarted.
#[tokio::test]
async fn mc1_follower_prepare_bal_disk_error_permanently_wedges_quorum() {
    let dir = TempDir::new().unwrap();
    let protocol = SmrProtocol::MultiPaxos;
    let (srv_addr, cli_addr) = start_manager(protocol, 3).await;
    let (mut _c0, log0) = spawn_logged(&server_args(dir.path(), srv_addr, 0, ""), false);
    // replica 1 can never step up, so it only ever handles Prepare as follower
    let (mut _c1, log1) =
        spawn_logged(&server_args(dir.path(), srv_addr, 1, "+disallow_step_up=true"), false);
    let _c2 = spawn(&mut exe(&server_args(dir.path(), srv_addr, 2, "")));
    let mut ctrl_ep = connect_client(protocol, cli_addr, 3).await;

    // f = 1: server 2 paused; wait for replica 0 to be the leader
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::PauseServers {
            servers: HashSet::from([2]),
        },
    )
    .await;
    wait_servers(ctrl_ep.as_mut(), |s| s.get(&0).is_some_and(|v| v.is_leader)).await;
    let mut ep0 = connect_to(protocol, cli_addr, 0).await;

    // commit one request so slot 0 is committed on both live replicas
    let (res, _, _) = put_counting_redirects(ep0.as_mut(), 1, Duration::from_secs(5)).await;
    assert!(matches!(
        res,
        Some(CommandResult::Put { old_value: None })
    ));
    // let replica 1's trailing CommitSlot append drain so the injected fault
    // below cannot race with it and trip the observation early
    time::sleep(Duration::from_millis(500)).await;
    let leader_steps = String::from_utf8_lossy(&log0.lock().unwrap())
        .matches("becoming a leader")
        .count();

    // transient 100% disk write failure on follower replica 1 only
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::InjectFaults {
            servers: HashSet::from([1]),
            faults: Faults {
                seed: 42,
                disk_fail_pct: 100,
                ..Faults::default()
            },
        },
    )
    .await;
    // restart leader 0: after recovery it re-Prepares at a higher ballot b2,
    // and follower 1's PrepareBal append for that Prepare fails
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::CrashServers {
            servers: HashSet::from([0]),
            power_loss: false,
        },
    )
    .await;
    assert!(
        wait_log_marker(&log0, "becoming a leader", leader_steps, Duration::from_secs(15))
            .await,
        "replica 0 never stepped up after recovery"
    );
    assert!(
        wait_wal_error(&log1, Duration::from_secs(15)).await,
        "never observed replica 1's failed WAL append"
    );
    println!(
        "[MC-1 Follower Path] Observed server 1 WAL error: [ERROR] (1) error during logging: injected disk failure"
    );

    // clear ALL faults: both live replicas {0, 1} now have healthy disks
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::InjectFaults {
            servers: HashSet::new(),
            faults: Faults::default(),
        },
    )
    .await;
    time::sleep(Duration::from_secs(1)).await;

    // the healthy quorum {0, 1} is wedged: leader 0 never gets replica 1's
    // PrepareReply and redirects every Put to itself forever
    let mut ep0 = connect_to(protocol, cli_addr, 0).await;
    let (res, redirects, by_target) =
        put_counting_redirects(ep0.as_mut(), 2, Duration::from_secs(3)).await;
    println!(
        "[MC-1 Follower Path] Client Put over 3s on healthy 2/3 quorum after transient fault cleared: result={res:?}, total_redirects={redirects}, self_redirects_to_0={}",
        by_target.get(&0).copied().unwrap_or(0)
    );
    assert_wedged("MC-1 Follower Path", &res, redirects, &by_target, 0);

    // restarting ONLY the affected follower 1 immediately recovers the same
    // 2-of-3 quorum (server 2 still paused)
    ctrl(
        ctrl_ep.as_mut(),
        CtrlRequest::CrashServers {
            servers: HashSet::from([1]),
            power_loss: false,
        },
    )
    .await;
    time::sleep(Duration::from_millis(500)).await;
    let (res, _, _) = put_counting_redirects(ep0.as_mut(), 3, Duration::from_secs(5)).await;
    println!(
        "[MC-1 Follower Path] Client Put AFTER restarting server 1 (server 2 still paused): {res:?}"
    );
    // key "k" was committed by the very first Put, so this Put succeeds and
    // reports the previous value
    assert!(matches!(
        res,
        Some(CommandResult::Put { old_value: Some(_) })
    ));
}
