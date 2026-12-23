//! Handler-test harness: a real `AppState` over an UNINITIALISED single-node
//! Raft (so it is never leader: leader-gated handlers must refuse, and
//! `client_write` fails) plus an in-memory state machine the test can seed.

use super::*;

pub(crate) struct Harness {
    pub state: Arc<AppState>,
    _dir: tempfile::TempDir,
}

pub(crate) async fn harness() -> Harness {
    harness_node(1).await
}

pub(crate) async fn harness_node(id: u64) -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let mut config: ManagerConfig = toml::from_str(include_str!("../../../../deploy/examples/manager.toml"))
        .expect("example manager.toml parses");
    config.cluster.shared_secret = String::new();
    config.audit.replicate_via_raft = false; // read the local ring
    config.node.data_dir = dir.path().to_path_buf();

    let log_store = dtfs_raft::log_store::LogStore::new_with_opts(
        dir.path().join("raft-log"),
        dtfs_raft::log_store::RocksDbLogOpts::default(),
    )
    .unwrap();
    let sm = dtfs_raft::state_machine::StateMachineStore::open_at(&dir.path().join("raft-sm")).unwrap();
    let sm_data = sm.data().clone();
    let tls = dtfs_common::tls::TlsContext::from_config(&config.tls).unwrap();
    let raft_cfg = Arc::new(openraft::Config::default().validate().unwrap());
    let raft = Arc::new(
        openraft::Raft::new(
            id,
            raft_cfg,
            dtfs_raft::network::NetworkFactory { tls: tls.clone(), shared_secret: String::new(), self_id: id },
            log_store,
            sm,
        )
        .await
        .unwrap(),
    );
    let audit_log = Arc::new(AuditLog::new(1000));
    let scheduler = Arc::new(TaskScheduler::new(
        raft.clone(),
        sm_data.clone(),
        audit_log.clone(),
        60,
        60,
        tls,
        config.placement.clone(),
    ));
    let state = Arc::new(AppState {
        config,
        raft,
        sm_data,
        audit_log,
        scheduler,
        io_rate: Arc::new(parking_lot::RwLock::new(IoRateTracker::default())),
        memory: None,
        row_aggregates: Default::default(),
        remove_dead_job: Default::default(),
        tiering: None,
    });
    Harness { state, _dir: dir }
}

/// `harness()` bootstrapped as a single-voter cluster and waited until it is
/// leader, so handlers that propose really apply to `state.sm_data`.
pub(crate) async fn leader_harness() -> Harness {
    use openraft::async_runtime::watch::WatchReceiver;
    let h = harness().await;
    let node = dtfs_raft::DtfsNode { addr: "127.0.0.1:1".into(), hostname: "mgr-test".into() };
    h.state.raft.initialize(std::collections::BTreeMap::from([(1u64, node)])).await.unwrap();
    for _ in 0..200 {
        if h.state.raft.metrics().borrow_watched().current_leader == Some(1) {
            return h;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("single-voter test raft never became leader");
}

/// Fail the next snapshot write (ENOSPC or a read-only partition in real
/// life; here the directory is gone) and wait until the core has stopped.
pub(crate) async fn kill_core(st: Arc<AppState>) {
    use openraft::async_runtime::watch::WatchReceiver;
    std::fs::remove_dir_all(st.config.node.data_dir.join("raft-sm")).unwrap();
    st.raft.trigger().snapshot().await.unwrap();
    for _ in 0..500 {
        if st.raft.metrics().borrow_watched().running_state.is_err() {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    panic!("the snapshot failure did not stop the Raft core");
}
