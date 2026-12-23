//! A manager whose Raft core died, or that no quorum acknowledges any more,
//! must not act as leader: real single-node Raft plus a mock data node that
//! records every DeleteChunk.

use super::*;
use crate::api::test_support::{harness_node, kill_core, leader_harness, Harness};
use crate::api::AppState;
use dtfs_proto::dtfs::data::data_service_server::{DataService, DataServiceServer};
use dtfs_proto::dtfs::data::*;
use futures::future::BoxFuture;
use openraft::async_runtime::watch::WatchReceiver;
use openraft::Instant as _;
use tonic::{Request, Response, Status, Streaming};

/// Referenced by `/known` on node 7.
const KNOWN: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
/// On node 7's disk, in no file this manager knows: an orphan to a healthy
/// leader, a newer leader's file to a dead one.
const UNKNOWN: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const SIX_HOURS: u64 = 6 * 3600;

type During = Arc<parking_lot::Mutex<Option<BoxFuture<'static, ()>>>>;

#[derive(Clone, Default)]
struct MockData {
    deleted: Arc<parking_lot::Mutex<Vec<String>>>,
    /// Runs once inside ListChunks, i.e. after the sweep-start and node gates.
    during_list: During,
}

type Stream<T> = std::pin::Pin<Box<dyn futures::Stream<Item = Result<T, Status>> + Send>>;

#[tonic::async_trait]
impl DataService for MockData {
    type GetChunkStream = Stream<GetChunkResponse>;
    async fn put_chunk(&self, _: Request<Streaming<PutChunkRequest>>) -> Result<Response<PutChunkResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn get_chunk(&self, _: Request<GetChunkRequest>) -> Result<Response<Self::GetChunkStream>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn delete_chunk(&self, r: Request<DeleteChunkRequest>) -> Result<Response<DeleteChunkResponse>, Status> {
        self.deleted.lock().push(r.into_inner().chunk_id);
        Ok(Response::new(DeleteChunkResponse { success: true, was_present: true, freed_bytes: 1, ..Default::default() }))
    }
    async fn replicate_chunk(&self, _: Request<ReplicateChunkRequest>) -> Result<Response<ReplicateChunkResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn verify_chunk(&self, _: Request<VerifyChunkRequest>) -> Result<Response<VerifyChunkResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn get_disk_status(&self, _: Request<DiskStatusRequest>) -> Result<Response<DiskStatusResponse>, Status> {
        Ok(Response::new(DiskStatusResponse { hostname: "data01".into(), disks: vec![] }))
    }
    async fn report_stats(&self, _: Request<StatsRequest>) -> Result<Response<StatsResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn record_cache_hit(&self, _: Request<RecordCacheHitRequest>) -> Result<Response<RecordCacheHitResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn list_oldest_chunks(&self, _: Request<ListOldestChunksRequest>) -> Result<Response<ListOldestChunksResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn list_chunks(&self, _: Request<ListChunksRequest>) -> Result<Response<ListChunksResponse>, Status> {
        let during = self.during_list.lock().take();
        if let Some(f) = during {
            f.await;
        }
        let mtime = now_millis() - 7 * 3600 * 1000;
        Ok(Response::new(ListChunksResponse {
            chunk_ids: vec![KNOWN.into(), UNKNOWN.into()],
            chunk_mtimes_ms: vec![mtime, mtime],
            chunk_disk_ids: vec![0, 0],
            chunk_sizes: vec![1, 1],
            ..Default::default()
        }))
    }
}

/// A write lease taken at time 1.
fn lease(path: &str, lease_ms: u64) -> ClientRequest {
    ClientRequest::AcquireWriteLease {
        path: path.into(),
        owner_id: "h:1:1".into(),
        lease_ms,
        now_ms: 1,
        proposed_lease_id: format!("L{path}"),
    }
}

/// Healthy single-voter leader that knows data node 7 (the mock) and `/known`.
async fn leader_with_data_node() -> (Harness, MockData) {
    let mock = MockData::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(DataServiceServer::new(mock.clone()))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );

    let h = leader_harness().await;
    let info: dtfs_raft::NodeInfo = serde_json::from_value(serde_json::json!({
        "role": "data", "hostname": "data01", "grpc_addr": addr,
        "location": {"region": "r", "datacenter": "dc", "rack": "k", "host": "data01"},
        "disks": [], "total_capacity": 0, "used_capacity": 0, "health": "healthy"
    }))
    .unwrap();
    for req in [
        ClientRequest::RegisterNode { node_id: 7, info, now_ms: 1 },
        ClientRequest::CreateFile { path: "/known".into(), volume_id: "default".into(), chunk_size: 1 << 20, now_ms: 1 },
        lease("/known", 9_000_000_000_000),
        ClientRequest::UpdateChunkLocations {
            path: "/known".into(),
            chunks: vec![ChunkLocationEntry { chunk_index: 0, chunk_hash: KNOWN.into(), node_id: "7".into(), disk_id: 0, size_bytes: 1 }],
            lease_id: "L/known".into(),
            now_ms: 1,
            extent_from_request: false,
        },
    ] {
        h.state.scheduler.raft_write_checked(req).await.unwrap();
    }
    (h, mock)
}

/// The core stops reporting and `by` passes, like a leader cut off from its
/// peers: it still names itself leader, only the acknowledgement ages.
async fn age_quorum_ack(raft: Arc<DtfsRaft>, by: Duration) {
    raft.runtime_config().tick(false);
    tokio::time::sleep(Duration::from_millis(200)).await;
    tokio::time::pause();
    tokio::time::advance(by).await;
    tokio::time::resume();
}

fn quorum_ack_age(raft: &DtfsRaft) -> Option<Duration> {
    raft.metrics().borrow_watched().last_quorum_acked.map(|t| t.elapsed())
}

async fn reap(st: &AppState) -> OrphanRunRecord {
    let guard = st.scheduler.try_begin_orphan_run().unwrap();
    st.scheduler.run_orphan_reap(guard, "timer", SIX_HOURS, false).await
}

#[tokio::test]
async fn healthy_leader_reaps_only_the_orphan() {
    let (h, mock) = leader_with_data_node().await;
    let rec = reap(&h.state).await;
    assert_eq!(rec.error, None);
    assert_eq!(*mock.deleted.lock(), [UNKNOWN]);
}

#[tokio::test]
async fn dead_core_does_not_reap() {
    let (h, mock) = leader_with_data_node().await;
    kill_core(h.state.clone()).await;
    // What made it dangerous: the frozen metrics look like a caught-up leader.
    let m = h.state.raft.metrics().borrow_watched().clone();
    assert_eq!((m.current_leader, m.last_applied.map(|l| l.index)), (Some(1), m.last_log_index));

    let rec = reap(&h.state).await;
    assert_eq!(*mock.deleted.lock(), [""; 0], "a dead core deleted chunks");
    assert_eq!(rec.error.as_deref(), Some("sweep skipped: not leader"));
    assert!(!h.state.scheduler.is_leader());
}

#[tokio::test]
async fn core_dying_during_a_sweep_stops_it_before_the_next_delete() {
    let (h, mock) = leader_with_data_node().await;
    *mock.during_list.lock() = Some(Box::pin(kill_core(h.state.clone())));
    let rec = reap(&h.state).await;
    assert_eq!(*mock.deleted.lock(), [""; 0]);
    assert_eq!(rec.error.as_deref(), Some("aborted: not leader after reaping 0"));
}

#[tokio::test]
async fn sweep_needs_a_recent_quorum_ack() {
    let (h, mock) = leader_with_data_node().await;
    age_quorum_ack(h.state.raft.clone(), MAX_QUORUM_ACK_AGE + Duration::from_secs(1)).await;
    assert!(h.state.scheduler.is_leader(), "only the acknowledgement is stale");
    let rec = reap(&h.state).await;
    assert_eq!(*mock.deleted.lock(), [""; 0], "deleted without a recent quorum acknowledgement");
    assert_eq!(rec.error.as_deref(), Some("sweep skipped: no recent quorum acknowledgement"));

    // The next acknowledgement opens the gate again.
    h.state.raft.runtime_config().tick(true);
    for _ in 0..200 {
        if quorum_ack_age(&h.state.raft).is_some_and(|age| age < Duration::from_secs(5)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(reap(&h.state).await.error, None);
    assert_eq!(*mock.deleted.lock(), [UNKNOWN]);
}

#[tokio::test]
async fn sweep_runs_with_a_quorum_ack_inside_the_bound() {
    let (h, mock) = leader_with_data_node().await;
    age_quorum_ack(h.state.raft.clone(), MAX_QUORUM_ACK_AGE - Duration::from_secs(20)).await;
    assert_eq!(reap(&h.state).await.error, None);
    assert_eq!(*mock.deleted.lock(), [UNKNOWN]);
}

#[tokio::test]
async fn quorum_ack_going_stale_during_a_sweep_stops_it_before_the_next_delete() {
    let (h, mock) = leader_with_data_node().await;
    let stale = MAX_QUORUM_ACK_AGE + Duration::from_secs(1);
    *mock.during_list.lock() = Some(Box::pin(age_quorum_ack(h.state.raft.clone(), stale)));
    let rec = reap(&h.state).await;
    assert_eq!(*mock.deleted.lock(), [""; 0]);
    assert_eq!(rec.error.as_deref(), Some("aborted: no recent quorum acknowledgement after reaping 0"));
}

/// Wait for an acknowledgement newer than the current one, without a write.
async fn idle_ack_advances(raft: &DtfsRaft) -> bool {
    let at = || {
        let m = raft.metrics().borrow_watched().clone();
        (m.last_quorum_acked, m.last_log_index)
    };
    let before = at();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let after = at();
    assert_eq!(before.1, after.1, "the cluster must be idle");
    after.0 > before.0
}

#[tokio::test]
async fn idle_single_voter_keeps_a_fresh_quorum_ack() {
    let h = leader_harness().await;
    assert!(idle_ack_advances(&h.state.raft).await);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_two_voters_keep_a_fresh_quorum_ack_until_the_peer_is_gone() {
    let (a, b) = (harness_node(1).await, harness_node(2).await);
    b.state.raft.runtime_config().elect(false); // node 1 stays the leader
    let mut members = std::collections::BTreeMap::new();
    for (id, h) in [(1u64, &a), (2, &b)] {
        let addr = crate::server::serve_raft_transport_for_test(h.state.raft.clone(), &h.state.config).await;
        members.insert(id, dtfs_raft::DtfsNode { addr, hostname: format!("mgr{id}") });
    }
    a.state.raft.initialize(members).await.unwrap();
    let raft = &a.state.raft;
    for _ in 0..500 {
        if quorum_ack_age(raft).is_some() && a.state.scheduler.is_leader() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(a.state.scheduler.is_leader());
    assert!(idle_ack_advances(raft).await);

    // Cut off: openraft keeps the leader role, only the acknowledgement stops.
    b.state.raft.shutdown().await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(a.state.scheduler.is_leader());
    assert!(!idle_ack_advances(raft).await);
}

#[tokio::test]
async fn lease_gc_proposes_only_with_a_live_core() {
    let (h, _mock) = leader_with_data_node().await;
    let st = &h.state;
    st.scheduler.raft_write_checked(lease("/a", 1)).await.unwrap();
    assert!(TaskScheduler::lease_gc_tick(&st.raft, &st.sm_data).await);
    assert!(!st.sm_data.read().await.write_leases.contains_key("/a"));

    st.scheduler.raft_write_checked(lease("/b", 1)).await.unwrap();
    kill_core(st.clone()).await;
    assert!(!TaskScheduler::lease_gc_tick(&st.raft, &st.sm_data).await);
}

#[tokio::test]
async fn exit_watch_fires_only_when_the_core_stops() {
    let (h, _mock) = leader_with_data_node().await;
    let watch = crate::shutdown::raft_core_stopped(&h.state.raft);
    tokio::pin!(watch);
    let healthy = tokio::time::timeout(Duration::from_millis(500), &mut watch).await;
    assert!(healthy.is_err(), "fired on a healthy core: {healthy:?}");

    kill_core(h.state.clone()).await;
    let reason = tokio::time::timeout(Duration::from_secs(5), &mut watch).await.expect("a dead core must end the process");
    assert!(reason.contains("raft-sm") || reason.contains("No such file"), "{reason}");

    // Already dead when the watch starts.
    tokio::time::timeout(Duration::from_secs(5), crate::shutdown::raft_core_stopped(&h.state.raft)).await.unwrap();
}

#[tokio::test]
async fn exit_watch_fires_when_the_core_panics() {
    let h = leader_harness().await;
    h.state.raft.external_request(|_| panic!("injected core panic")).await.unwrap();
    let watch = crate::shutdown::raft_core_stopped(&h.state.raft);
    let reason = tokio::time::timeout(Duration::from_secs(5), watch).await.expect("a panicked core must end the process");
    // A panic never reaches `running_state`; the closed channel is the only sign.
    assert_eq!(reason, "metrics channel closed");
    assert!(h.state.raft.metrics().borrow_watched().running_state.is_ok());
}
