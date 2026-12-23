//! The orphan reaper must not delete the last copy of a chunk a file still
//! uses, whatever name the data node runs under. Whole sweeps of a real
//! single-node Raft leader against mock data nodes that keep chunks in memory.

use super::*;
use crate::api::test_support::{leader_harness, Harness};
use crate::audit::{AuditEntry, AuditFilter};
use dtfs_common::types::DiskInfo;
use dtfs_proto::dtfs::data::data_service_server::{DataService, DataServiceServer};
use dtfs_proto::dtfs::data::*;
use dtfs_raft::state_machine::FileMetadata;
use dtfs_raft::NodeInfo;
use futures::future::BoxFuture;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use tonic::{Request, Response, Status, Streaming};

const GRACE: u64 = 6 * 3600;
const DEAD_ADDR: &str = "http://127.0.0.1:1";
const NONE: [&str; 0] = [];

/// One machine with data disks. ListChunks, VerifyChunk and the DeleteChunk
/// guards behave like the real data node.
#[derive(Clone, Default)]
struct Machine {
    addr: String,
    /// Hostname the data node runs under; empty = GetDiskStatus fails.
    name: Arc<parking_lot::Mutex<String>>,
    /// chunk -> (`.dat` mtime, disk)
    chunks: Arc<parking_lot::Mutex<BTreeMap<String, (u64, u32)>>>,
    /// Chunks whose bytes no longer hash to their id.
    rotten: Arc<parking_lot::Mutex<HashSet<String>>>,
    /// VerifyChunk calls as `chunk@disk`.
    verified: Arc<parking_lot::Mutex<Vec<String>>>,
    verify_fails: Arc<std::sync::atomic::AtomicBool>,
    /// Runs once inside the next VerifyChunk.
    during_verify: During,
    /// Runs once inside the next ListChunks.
    during_list: During,
}

type During = Arc<parking_lot::Mutex<Option<BoxFuture<'static, ()>>>>;

type Stream<T> = std::pin::Pin<Box<dyn futures::Stream<Item = Result<T, Status>> + Send>>;

#[tonic::async_trait]
impl DataService for Machine {
    type GetChunkStream = Stream<GetChunkResponse>;
    async fn put_chunk(&self, _: Request<Streaming<PutChunkRequest>>) -> Result<Response<PutChunkResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn get_chunk(&self, _: Request<GetChunkRequest>) -> Result<Response<Self::GetChunkStream>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn delete_chunk(&self, r: Request<DeleteChunkRequest>) -> Result<Response<DeleteChunkResponse>, Status> {
        let r = r.into_inner();
        let mut chunks = self.chunks.lock();
        let hit = chunks.get(&r.chunk_id).is_some_and(|(mtime, disk)| {
            r.disk_id.is_none_or(|d| d == *disk) && r.if_mtime_le_ms.is_none_or(|g| *mtime <= g)
        });
        if hit {
            chunks.remove(&r.chunk_id);
        }
        Ok(Response::new(DeleteChunkResponse { success: true, was_present: hit, ..Default::default() }))
    }
    async fn replicate_chunk(&self, _: Request<ReplicateChunkRequest>) -> Result<Response<ReplicateChunkResponse>, Status> {
        Err(Status::unimplemented(""))
    }
    async fn verify_chunk(&self, r: Request<VerifyChunkRequest>) -> Result<Response<VerifyChunkResponse>, Status> {
        let r = r.into_inner();
        self.verified.lock().push(format!("{}@{:?}", r.chunk_id, r.disk_id));
        let during = self.during_verify.lock().take();
        if let Some(f) = during {
            f.await;
        }
        if self.verify_fails.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(Status::unavailable("no answer"));
        }
        let on_disk = self.chunks.lock().get(&r.chunk_id).map(|c| c.1);
        let valid = on_disk.is_some_and(|d| r.disk_id.is_none_or(|want| want == d)) && !self.rotten.lock().contains(&r.chunk_id);
        Ok(Response::new(VerifyChunkResponse { valid, error: String::new() }))
    }
    async fn get_disk_status(&self, _: Request<DiskStatusRequest>) -> Result<Response<DiskStatusResponse>, Status> {
        let hostname = self.name.lock().clone();
        if hostname.is_empty() {
            return Err(Status::unavailable("no answer"));
        }
        Ok(Response::new(DiskStatusResponse { hostname, disks: vec![] }))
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
        let c = self.chunks.lock();
        Ok(Response::new(ListChunksResponse {
            chunk_ids: c.keys().cloned().collect(),
            chunk_mtimes_ms: c.values().map(|v| v.0).collect(),
            chunk_disk_ids: c.values().map(|v| v.1).collect(),
            chunk_sizes: c.values().map(|_| 10).collect(),
            ..Default::default()
        }))
    }
}

impl Machine {
    async fn start(name: &str) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let m = Machine { addr, name: Arc::new(parking_lot::Mutex::new(name.into())), ..Default::default() };
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(DataServiceServer::new(m.clone()))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        m
    }

    /// A machine that holds `chunks` on disk 0, all past the grace.
    async fn with(name: &str, chunks: &[&str]) -> Self {
        let m = Self::start(name).await;
        for c in chunks {
            m.put(c, old(), 0);
        }
        m
    }

    fn put(&self, chunk: &str, mtime: u64, disk: u32) {
        self.chunks.lock().insert(chunk.into(), (mtime, disk));
    }

    fn holds(&self) -> Vec<String> {
        self.chunks.lock().keys().cloned().collect()
    }
}

fn old() -> u64 {
    now_millis() - 48 * 3_600_000
}

/// A cold data node with one disk per uuid (disk ids in order).
fn node(host: &str, addr: &str, health: HealthStatus, uuids: &[&str]) -> NodeInfo {
    let disks: Vec<DiskInfo> = uuids
        .iter()
        .enumerate()
        .map(|(i, u)| DiskInfo {
            disk_id: i as u32,
            uuid: u.to_string(),
            mount_path: format!("/d{i}"),
            tier: DiskTier::Cold,
            total_bytes: 1 << 40,
            used_bytes: 0,
            status: DiskStatus::Healthy,
        })
        .collect();
    let mut n: NodeInfo = serde_json::from_value(serde_json::json!({
        "role": "data", "hostname": host, "grpc_addr": addr,
        "location": {"region": "r", "datacenter": "dc", "rack": "k", "host": host},
        "disks": [], "total_capacity": 0, "used_capacity": 0, "health": "healthy"
    }))
    .unwrap();
    n.disks = disks;
    n.health = health;
    n
}

/// A file whose chunk `i` is `rows[i].0`, recorded on `(node, disk)` of
/// `rows[i].1`.
fn file(path: &str, rows: &[(&str, &[(u64, u32)])]) -> (String, FileMetadata) {
    let rows: Vec<ChunkLocationEntry> = rows
        .iter()
        .enumerate()
        .flat_map(|(i, (hash, at))| {
            at.iter().map(move |(node, disk)| ChunkLocationEntry {
                chunk_index: i as u64,
                chunk_hash: hash.to_string(),
                node_id: node.to_string(),
                disk_id: *disk,
                size_bytes: 10,
            })
        })
        .collect();
    let f = serde_json::from_value(serde_json::json!({
        "path": path, "volume_id": "default", "chunk_size": 10,
        "chunks": rows, "created_at_ms": 1, "updated_at_ms": 1
    }))
    .unwrap();
    (path.to_string(), f)
}

async fn cluster(nodes: Vec<(u64, NodeInfo)>, files: Vec<(String, FileMetadata)>) -> Harness {
    let h = leader_harness().await;
    {
        let mut sm = h.state.sm_data.write().await;
        sm.nodes = nodes.into_iter().collect();
        sm.files = files.into_iter().collect();
    }
    h
}

async fn sweep(h: &Harness, dry_run: bool) -> OrphanRunRecord {
    let s = &h.state.scheduler;
    let rec = s.run_orphan_reap(s.try_begin_orphan_run().unwrap(), "timer", GRACE, dry_run).await;
    assert_eq!(rec.error, None);
    rec
}

fn audited(h: &Harness, action: &str) -> Vec<AuditEntry> {
    h.state.audit_log.query(&AuditFilter { action: Some(action.into()), ..Default::default() })
}

/// `(candidates, reaped, kept_referenced)` of one node.
fn counts(rec: &OrphanRunRecord, node: u64) -> (usize, usize, usize) {
    let n = &rec.nodes[&node.to_string()];
    (n.candidates, n.reaped, n.kept_referenced)
}

fn node_error(rec: &OrphanRunRecord, node: u64) -> &str {
    rec.nodes[&node.to_string()].error.as_deref().unwrap_or("")
}

use HealthStatus::*;

/// The data node came back under a new hostname (= new node id) with its
/// disks; every row still names the old id. More chunks than one lookup batch.
#[tokio::test]
async fn renamed_node_keeps_the_only_copies() {
    let names: Vec<String> = (0..10).map(|i| format!("c{i}")).collect();
    let mut on_disk: Vec<&str> = names.iter().map(String::as_str).collect();
    let rows: Vec<(&str, &[(u64, u32)])> = on_disk.iter().map(|c| (*c, &[(10, 0)][..])).collect();
    let movie = file("/movie", &rows);
    on_disk.push("gone");
    let m = Machine::with("new-name", &on_disk).await;
    let h = cluster(
        vec![(10, node("old-name", DEAD_ADDR, Down, &[""])), (20, node("new-name", &m.addr, Healthy, &[""]))],
        vec![movie],
    )
    .await;

    let rec = sweep(&h, false).await;
    assert_eq!(m.holds(), names, "the only copies of referenced chunks were reaped");
    assert_eq!(counts(&rec, 20), (1, 1, 10));
    let audit = audited(&h, "orphan.kept_referenced");
    assert_eq!(audit.len(), 1, "one entry per node and sweep");
    assert_eq!((audit[0].target.as_str(), audit[0].result.as_str()), ("node=20 chunks=10", "kept"));
}

/// Rename with persisted disk uuids: old and new entry are one machine, even
/// while the old one is not marked Down yet. Neither is swept.
#[tokio::test]
async fn nodes_sharing_a_disk_uuid_are_not_swept() {
    let m = Machine::with("new-name", &["c1", "gone"]).await;
    let h = cluster(
        vec![
            (10, node("old-name", DEAD_ADDR, Healthy, &["u0", "u1"])),
            (20, node("new-name", &m.addr, Healthy, &["u9", "u1"])),
        ],
        vec![file("/movie", &[("c1", &[(10, 0)])])],
    )
    .await;
    let rec = sweep(&h, false).await;
    assert_eq!(m.holds(), ["c1", "gone"]);
    assert_eq!(node_error(&rec, 10), "not swept: shares disk uuid u1 with data node new-name (20)");
    assert_eq!(node_error(&rec, 20), "not swept: shares disk uuid u1 with data node old-name (10)");
}

/// A dead node is still registered while its replacement (new hostname, new
/// disks) answers on the same address. The old entry's sweep must neither
/// delete the replacement's chunks nor turn the dead entry into a live one,
/// and the replacement itself is swept like any other node.
#[tokio::test]
async fn a_replacement_on_the_same_address_is_swept_under_its_own_name_only() {
    let lost: Vec<String> = (0..9).map(|i| format!("cold{i}")).collect();
    let mut rows: Vec<(&str, &[(u64, u32)])> = lost.iter().map(|c| (c.as_str(), &[(10, 0)][..])).collect();
    // On the replacement's disk, but recorded on the dead entry only.
    rows.push(("misfiled", &[(10, 0)]));
    for old_health in [Down, Failed, Healthy, Draining, Quarantined] {
        let m = Machine::with("replacement", &["cnew", "gone", "misfiled"]).await;
        let with_scheme = format!("http://{}", m.addr);
        let h = cluster(
            vec![(10, node("dead", &with_scheme, old_health, &["u0"])), (20, node("replacement", &m.addr, Healthy, &["u1"]))],
            vec![file("/new", &[("cnew", &[(20, 0)])]), file("/old", &rows)],
        )
        .await;
        let rec = sweep(&h, false).await;
        assert_eq!(m.holds(), ["cnew", "misfiled"], "{old_health:?}: files use these two, nothing uses \"gone\"");
        assert_eq!(h.state.sm_data.read().await.nodes[&10].health, old_health, "the old entry's health changed");
        let why = match old_health {
            Down | Failed => format!("not swept: node is {old_health:?}"),
            _ => format!("not swept: {with_scheme} leads to data node \"replacement\""),
        };
        assert_eq!(node_error(&rec, 10), why);
        assert_eq!((node_error(&rec, 20), counts(&rec, 20)), ("", (1, 1, 1)), "{old_health:?}");
    }
}

/// An entry whose data node is gone, but whose old address leads to a machine
/// known under another name, address and other disks. Nothing in the state
/// connects the two, and a recent heartbeat proves nothing: only the hostname
/// the machine answers with does. Neither may that machine be swept as the old
/// entry, nor may its copy vouch for deleting itself.
#[tokio::test]
async fn an_entry_whose_address_leads_to_another_machine_counts_for_nothing() {
    for health in [Healthy, Suspect, Maintenance, Draining, Quarantined] {
        // One chunk recorded on each entry; the machine has both.
        let m = Machine::with("new-name", &["cnew", "cold"]).await;
        let mut stale = node("old-name", &m.addr.replace("127.0.0.1", "localhost"), health, &["u0"]);
        stale.last_seen_ms = now_millis() - 60_000;
        let h = cluster(
            vec![(10, stale), (20, node("new-name", &m.addr, Healthy, &["u1"]))],
            vec![file("/new", &[("cnew", &[(20, 0)])]), file("/old", &[("cold", &[(10, 0)])])],
        )
        .await;
        let rec = sweep(&h, false).await;
        assert_eq!(m.holds(), ["cnew", "cold"], "{health:?}: an only copy verified itself and was reaped");
        assert_eq!(*m.verified.lock(), NONE, "{health:?}: the wrong machine was asked to verify");
        let why = node_error(&rec, 10);
        assert!(why.starts_with("not swept: ") && why.ends_with("leads to data node \"new-name\""), "{why}");
        assert_eq!((node_error(&rec, 20), counts(&rec, 20)), ("", (0, 0, 1)), "{health:?}");
    }
}

/// Maintenance, Draining and Quarantined never turn Down, however long the
/// node is silent. The machine that answers under the right name is swept.
#[tokio::test]
async fn a_node_that_answers_under_its_name_is_swept_whatever_its_state() {
    for health in [Maintenance, Draining, Quarantined] {
        let m = Machine::with("n", &["gone"]).await;
        let mut n = node("n", &m.addr, health, &["u0"]);
        n.last_seen_ms = now_millis() - 11 * 60_000;
        let h = cluster(vec![(10, n)], vec![file("/f", &[("x", &[(7, 0)])])]).await;
        sweep(&h, false).await;
        assert_eq!(m.holds(), NONE, "{health:?}");
    }
}

/// No name, no sweep.
#[tokio::test]
async fn a_node_that_does_not_name_itself_is_not_swept() {
    let m = Machine::with("", &["gone"]).await;
    let h = cluster(vec![(10, node("n", &m.addr, Healthy, &["u0"]))], vec![file("/f", &[("x", &[(7, 0)])])]).await;
    let rec = sweep(&h, false).await;
    assert_eq!(m.holds(), ["gone"]);
    assert!(node_error(&rec, 10).starts_with("not swept: GetDiskStatus "), "{}", node_error(&rec, 10));
}

/// A listing takes minutes on a big node. When the entry went dead or another
/// machine took its address meanwhile, the listing is not acted on.
#[tokio::test]
async fn node_replaced_during_its_listing_is_left_alone() {
    let lost: Vec<String> = (0..9).map(|i| format!("cold{i}")).collect();
    let lost: Vec<(&str, &[(u64, u32)])> = lost.iter().map(|c| (c.as_str(), &[(10, 0)][..])).collect();
    for replaced in [true, false] {
        let m = Machine::with("old", &["gone"]).await;
        let h = cluster(vec![(10, node("old", &m.addr, Healthy, &["u0"]))], vec![file("/old", &lost)]).await;
        let (sm, name) = (h.state.sm_data.clone(), m.name.clone());
        *m.during_list.lock() = Some(Box::pin(async move {
            if replaced {
                *name.lock() = "new".into();
            } else {
                sm.write().await.nodes.get_mut(&10).unwrap().health = Down;
            }
        }));
        let rec = sweep(&h, false).await;
        assert_eq!(m.holds(), ["gone"], "replaced: {replaced}");
        let want = if replaced { Healthy } else { Down };
        assert_eq!(h.state.sm_data.read().await.nodes[&10].health, want, "blamed for another machine's listing");
        assert!(node_error(&rec, 10).starts_with("not swept: "), "{}", node_error(&rec, 10));
        assert_eq!(rec.nodes["10"].candidate_bytes, None);
    }
}

/// Nothing shared (an empty uuid is not an identity): both are swept.
#[tokio::test]
async fn nodes_that_share_nothing_are_both_swept() {
    for (ua, ub) in [("", ""), ("u0", "u1")] {
        let (a, b) = (Machine::with("a", &["ca", "gone"]).await, Machine::with("b", &["cb", "gone"]).await);
        let h = cluster(
            vec![(10, node("a", &a.addr, Healthy, &[ua])), (20, node("b", &b.addr, Healthy, &[ub]))],
            vec![file("/f", &[("ca", &[(10, 0)]), ("cb", &[(20, 0)])])],
        )
        .await;
        let rec = sweep(&h, false).await;
        assert_eq!((a.holds(), b.holds()), (vec!["ca".to_string()], vec!["cb".to_string()]));
        assert_eq!((counts(&rec, 10), counts(&rec, 20)), ((1, 1, 0), (1, 1, 0)));
        assert!(audited(&h, "orphan.kept_referenced").is_empty());
    }
}

#[tokio::test]
async fn down_and_failed_nodes_are_not_swept_quarantined_ones_are() {
    for (health, swept) in [(Down, false), (Failed, false), (Quarantined, true), (Suspect, true)] {
        let m = Machine::with("n", &["gone"]).await;
        let h = cluster(
            vec![(10, node("n", &m.addr, health, &[""])), (20, node("other", DEAD_ADDR, Healthy, &[""]))],
            vec![file("/f", &[("c1", &[(20, 0)])])],
        )
        .await;
        let rec = sweep(&h, false).await;
        assert_eq!(m.holds().is_empty(), swept, "{health:?}");
        let want = if swept { String::new() } else { format!("not swept: node is {health:?}") };
        assert_eq!(node_error(&rec, 10), want);
    }
}

/// Node 20 holds an unrecorded copy of `c1`; the row names (30, 1).
async fn leftover(survivor: &Machine, prepare: impl FnOnce(&mut NodeInfo)) -> (Harness, Machine) {
    let left = Machine::with("left", &["c1"]).await;
    let mut s = node("survivor", &survivor.addr, Healthy, &["", ""]);
    prepare(&mut s);
    let h = cluster(
        vec![(20, node("left", &left.addr, Healthy, &[""])), (30, s)],
        // `/other` keeps the file table non-empty when a test deletes `/f`.
        vec![file("/f", &[("c1", &[(30, 1)])]), file("/other", &[("x", &[(7, 0)])])],
    )
    .await;
    (h, left)
}

async fn survivor_with(chunk: &str, disk: u32) -> Machine {
    let m = Machine::start("survivor").await;
    m.put(chunk, old(), disk);
    m
}

/// A de-located leftover goes once the recorded copy has verified.
#[tokio::test]
async fn leftover_with_a_verified_other_copy_is_reaped() {
    let survivor = survivor_with("c1", 1).await;
    let (h, left) = leftover(&survivor, |_| {}).await;
    let rec = sweep(&h, false).await;
    assert_eq!(left.holds(), NONE);
    assert_eq!(survivor.holds(), ["c1"]);
    assert_eq!(*survivor.verified.lock(), ["c1@Some(1)"], "deleted without verifying the other copy");
    assert_eq!(counts(&rec, 20), (1, 1, 0));
    let audit = audited(&h, "orphan.reaped");
    assert!(audit[0].target.contains("cause=delocated"), "{}", audit[0].target);
}

/// Every reason the recorded copy does not count keeps the leftover.
#[tokio::test]
async fn leftover_without_a_verified_other_copy_is_kept() {
    let fine = survivor_with("c1", 1).await;
    for health in [Down, Failed, Maintenance, Quarantined] {
        let (h, left) = leftover(&fine, |n| n.health = health).await;
        let rec = sweep(&h, false).await;
        assert_eq!(left.holds(), ["c1"], "survivor {health:?}");
        assert_eq!(counts(&rec, 20), (0, 0, 1), "survivor {health:?}");
    }
    for status in [DiskStatus::Failed, DiskStatus::Removed] {
        let (h, left) = leftover(&fine, |n| n.disks[1].status = status).await;
        let rec = sweep(&h, false).await;
        assert_eq!((left.holds(), counts(&rec, 20)), (vec!["c1".to_string()], (0, 0, 1)), "disk {status:?}");
    }
    // The row names a disk the node does not have.
    let (h, left) = leftover(&fine, |n| n.disks.truncate(1)).await;
    let rec = sweep(&h, false).await;
    assert_eq!((left.holds(), counts(&rec, 20)), (vec!["c1".to_string()], (0, 0, 1)), "unknown disk");
    assert_eq!(*fine.verified.lock(), NONE, "a copy that cannot count needs no verify");

    // The state is fine, the bytes are not.
    let rotten = survivor_with("c1", 1).await;
    rotten.rotten.lock().insert("c1".into());
    let silent = survivor_with("c1", 1).await;
    silent.verify_fails.store(true, std::sync::atomic::Ordering::Relaxed);
    let wrong_disk = survivor_with("c1", 0).await;
    let nameless = survivor_with("c1", 1).await;
    nameless.name.lock().clear();
    for (what, m) in [("rotten", &rotten), ("no answer", &silent), ("wrong disk", &wrong_disk), ("no name", &nameless)] {
        let (h, left) = leftover(m, |_| {}).await;
        let rec = sweep(&h, false).await;
        assert_eq!((left.holds(), counts(&rec, 20)), (vec!["c1".to_string()], (0, 0, 1)), "{what}");
        assert_eq!(audited(&h, "orphan.kept_referenced").len(), 1, "{what}");
    }
}

/// Any verified copy is enough; a copy another file records counts too.
#[tokio::test]
async fn a_bad_other_copy_does_not_hide_a_good_one() {
    let (bad, good, left) =
        (Machine::with("bad", &["c1"]).await, Machine::with("good", &["c1"]).await, Machine::with("left", &["c1"]).await);
    bad.rotten.lock().insert("c1".into());
    let h = cluster(
        vec![
            (20, node("left", &left.addr, Healthy, &[""])),
            (30, node("bad", &bad.addr, Healthy, &[""])),
            (40, node("good", &good.addr, Healthy, &[""])),
        ],
        vec![file("/a", &[("c1", &[(30, 0)])]), file("/b", &[("x", &[(40, 0)]), ("c1", &[(40, 0)])])],
    )
    .await;
    sweep(&h, false).await;
    assert_eq!((left.holds(), good.holds()), (vec![], vec!["c1".to_string()]));
}

/// Hashing the other copy takes a while; what happens meanwhile counts.
#[tokio::test]
async fn other_copy_lost_during_its_verify_keeps_the_leftover() {
    for what in ["node down", "row removed", "file deleted"] {
        let survivor = survivor_with("c1", 1).await;
        let (h, left) = leftover(&survivor, |_| {}).await;
        let sm = h.state.sm_data.clone();
        *survivor.during_verify.lock() = Some(Box::pin(async move {
            let mut sm = sm.write().await;
            match what {
                "node down" => sm.nodes.get_mut(&30).unwrap().health = Down,
                "row removed" => sm.files.get_mut("/f").unwrap().chunks[0].node_id = "31".into(),
                _ => drop(sm.files.remove("/f")),
            }
        }));
        let rec = sweep(&h, false).await;
        assert_eq!(survivor.verified.lock().len(), 1, "{what}: deleted without verifying the other copy");
        assert_eq!((left.holds(), counts(&rec, 20)), (vec!["c1".to_string()], (0, 0, 1)), "{what}");
    }
}

/// A verify can take a minute to time out: a silent node is asked once per
/// swept node, not once per chunk. Unreferenced chunks go regardless.
#[tokio::test]
async fn a_silent_survivor_is_asked_once() {
    let survivor = Machine::with("silent", &["c1", "c2", "c3"]).await;
    survivor.verify_fails.store(true, std::sync::atomic::Ordering::Relaxed);
    let left = Machine::with("left", &["a-gone", "c1", "c2", "c3", "z-gone"]).await;
    let h = cluster(
        vec![(20, node("left", &left.addr, Healthy, &[""])), (30, node("silent", &survivor.addr, Healthy, &[""]))],
        vec![file("/f", &[("c1", &[(30, 0)]), ("c2", &[(30, 0)]), ("c3", &[(30, 0)])])],
    )
    .await;
    let rec = sweep(&h, false).await;
    assert_eq!(left.holds(), ["c1", "c2", "c3"]);
    assert_eq!(survivor.verified.lock().len(), 1);
    assert_eq!(counts(&rec, 20), (2, 2, 3));
}

/// Every verify makes the survivor read and hash a whole chunk. One sweep asks
/// for `VERIFY_BYTES_PER_NODE` (five 10-byte chunks in tests) and leaves the
/// other leftovers to the next; what needs no verify is not held up.
#[tokio::test]
async fn a_sweep_verifies_a_bounded_amount_and_the_next_one_goes_on() {
    let names: Vec<String> = (0..7).map(|i| format!("c{i}")).collect();
    let hashes: Vec<&str> = names.iter().map(String::as_str).collect();
    let rows: Vec<(&str, &[(u64, u32)])> = hashes.iter().map(|c| (*c, &[(30, 0)][..])).collect();
    let (survivor, left) = (Machine::with("survivor", &hashes).await, Machine::with("left", &hashes).await);
    left.put("gone", old(), 0);
    let h = cluster(
        vec![(20, node("left", &left.addr, Healthy, &[""])), (30, node("survivor", &survivor.addr, Healthy, &[""]))],
        vec![file("/f", &rows)],
    )
    .await;
    let rec = sweep(&h, false).await;
    assert_eq!(survivor.verified.lock().len(), 5, "one sweep read more than its share from the survivor");
    assert_eq!(counts(&rec, 20), (8, 6, 0), "reaped: five leftovers and the orphan");
    assert_eq!(left.holds().len(), 2, "left to the next sweep");
    assert!(audited(&h, "orphan.kept_referenced").is_empty(), "not verified yet is not \"no other copy\"");

    let rec = sweep(&h, false).await;
    assert_eq!((left.holds(), counts(&rec, 20)), (vec![], (2, 2, 0)));
    assert_eq!(survivor.holds(), names);
}

/// A dry run judges by the rows alone, deletes nothing and logs no kept
/// chunks; a chunk that will never be reaped is neither candidate nor waiting.
#[tokio::test]
async fn dry_run_counts_only_what_a_run_would_delete() {
    let survivor = Machine::with("survivor", &["other", "young-other"]).await;
    let left = Machine::with("left", &["gone", "only", "other"]).await;
    let young = now_millis() - 3_600_000;
    for c in ["young-gone", "young-only", "young-other"] {
        left.put(c, young, 0);
    }
    let h = cluster(
        vec![
            (10, node("old-name", DEAD_ADDR, Down, &[""])),
            (20, node("left", &left.addr, Healthy, &[""])),
            (30, node("survivor", &survivor.addr, Healthy, &[""])),
        ],
        vec![file("/f", &[
            ("only", &[(10, 0)]),
            ("young-only", &[(10, 0)]),
            ("other", &[(30, 0)]),
            ("young-other", &[(30, 0)]),
        ])],
    )
    .await;
    let rec = sweep(&h, true).await;
    let n = &rec.nodes["20"];
    assert_eq!((n.candidates, n.candidate_bytes), (2, Some(20)), "gone, other");
    assert_eq!((n.waiting, n.waiting_bytes), (2, Some(20)), "young-gone, young-other");
    assert_eq!(n.kept_referenced, 1, "only");
    assert_eq!(left.holds().len(), 6);
    assert_eq!(*survivor.verified.lock(), NONE);
    assert!(audited(&h, "orphan.kept_referenced").is_empty());

    let rec = sweep(&h, false).await;
    assert_eq!(counts(&rec, 20), (2, 2, 1));
    assert_eq!(rec.nodes["20"].waiting, 2);
    assert_eq!(left.holds(), ["only", "young-gone", "young-only", "young-other"]);
}

/// The backup-restore workaround (a grace of many years) keeps everything.
#[test]
fn a_huge_grace_reaps_nothing_and_does_not_overflow() {
    let now = now_millis();
    let ten_years = 10 * 365 * 86_400;
    for grace in [ten_years, i64::MAX as u64, u64::MAX] {
        assert!(!orphan_reap_due(true, now - 5 * 365 * 86_400_000, now, grace), "{grace}");
    }
    let c = dtfs_common::config::ClusterScrubConfig { orphan_grace_secs: ten_years, ..Default::default() };
    assert_eq!(c.validate(), Ok(()));
}

struct Rng(u64);
impl Rng {
    fn next(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
    fn pick<T: Copy>(&mut self, of: &[T]) -> T {
        of[self.next(of.len() as u64) as usize]
    }
}

/// Four machines, two to six registry entries that may lead to one machine
/// (same or another address, its disks' uuids or others; it runs under the name
/// of one of them or of none), random health, disk status, rot, chunk ages and
/// rows, hashes shared by two files. A sweep never removes the last good copy
/// of a referenced chunk, touches nothing on a machine whose own entry is
/// exempt, and leaves no unreferenced past-grace chunk on a swept one.
#[tokio::test]
async fn property_sweep_keeps_a_good_copy_of_every_referenced_chunk() {
    let mut machines = Vec::new();
    for _ in 0..4 {
        machines.push(Machine::start("").await);
    }
    let hashes: Vec<String> = (0..8).map(|i| format!("h{i}")).collect();
    let h = leader_harness().await;
    let (mut orphans_reaped, mut leftovers_reaped, mut kept, mut exempt_seen) = (0, 0, 0, 0);

    for seed in 1..=500u64 {
        let mut r = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        // node id -> the machine its address reaches
        let mut reaches: BTreeMap<u64, usize> = BTreeMap::new();
        let mut nodes = BTreeMap::new();
        for id in 1..=2 + r.next(5) {
            let m = r.next(4) as usize;
            let of = if r.next(3) == 0 { format!("m{m}") } else { format!("n{id}") };
            let uuids = [format!("{of}d0"), format!("{of}d1")];
            let addr = match r.next(6) {
                0 => format!("http://127.0.0.1:{id}"), // nobody there
                1 => format!("http://{}", machines[m].addr),
                2 => machines[m].addr.replace("127.0.0.1", "localhost"),
                _ => machines[m].addr.clone(),
            };
            if !addr.ends_with(&format!(":{id}")) {
                reaches.insert(id, m);
            }
            let health = match r.next(2) {
                0 => Healthy,
                _ => r.pick(&[Suspect, Degraded, Draining, Maintenance, Quarantined, Down, Failed]),
            };
            let mut n = node(&format!("n{id}"), &addr, health, &[&uuids[0], &uuids[1]]);
            for d in &mut n.disks {
                if r.next(6) == 0 {
                    d.status = r.pick(&[DiskStatus::Failed, DiskStatus::Removed]);
                }
            }
            nodes.insert(id, n);
        }
        for (i, m) in machines.iter().enumerate() {
            let mut ids: Vec<u64> = reaches.iter().filter(|(_, at)| **at == i).map(|(id, _)| *id).collect();
            if ids.is_empty() || r.next(8) == 0 {
                ids = vec![99];
            }
            *m.name.lock() = format!("n{}", r.pick(&ids));
            m.chunks.lock().clear();
            m.rotten.lock().clear();
            for c in &hashes {
                if r.next(2) == 0 {
                    let mtime = if r.next(4) == 0 { r.pick(&[0, now_millis() - 3_600_000]) } else { old() };
                    m.put(c, mtime, r.next(2) as u32);
                    if r.next(5) == 0 {
                        m.rotten.lock().insert(c.clone());
                    }
                }
            }
        }
        let mut files = Vec::new();
        for path in ["/a", "/b"] {
            // Node 7 is never registered: keeps the file table non-empty.
            let mut rows: Vec<(&str, Vec<(u64, u32)>)> = vec![("always", vec![(7, 0)])];
            for c in &hashes {
                if r.next(3) == 0 {
                    // Mostly where the bytes are, sometimes stale (node 7 and disk 2 do not exist).
                    let at = (0..1 + r.next(3)).map(|_| (1 + r.next(7), r.next(3) as u32));
                    let true_rows = reaches.iter().filter_map(|(id, m)| Some((*id, machines[*m].chunks.lock().get(c)?.1)));
                    let mut at: BTreeSet<(u64, u32)> = at.collect();
                    at.extend(true_rows.filter(|_| r.next(2) == 0));
                    rows.push((c, at.into_iter().collect()));
                }
            }
            let rows: Vec<(&str, &[(u64, u32)])> = rows.iter().map(|(c, at)| (*c, at.as_slice())).collect();
            files.push(file(path, &rows));
        }

        // Expectations from the state before the sweep.
        let same_disk = |a: &NodeInfo, b: &NodeInfo| a.disks.iter().any(|d| b.disks.iter().any(|e| d.uuid == e.uuid));
        let exempt = |id: &u64| {
            matches!(nodes[id].health, Down | Failed)
                || nodes.iter().any(|(o, n)| o != id && same_disk(n, &nodes[id]))
                || reaches.get(id).is_none_or(|m| *machines[*m].name.lock() != nodes[id].hostname)
        };
        let swept: BTreeMap<usize, u64> = reaches.iter().filter(|(id, _)| !exempt(id)).map(|(id, m)| (*m, *id)).collect();
        exempt_seen += nodes.keys().filter(|id| exempt(id)).count();
        let referenced: BTreeSet<String> = files.iter().flat_map(|(_, f)| f.chunks.iter().map(|c| c.chunk_hash.clone())).collect();
        let recorded: BTreeSet<(u64, String)> = files
            .iter()
            .flat_map(|(_, f)| f.chunks.iter().map(|c| (c.node_id.parse().unwrap(), c.chunk_hash.clone())))
            .collect();
        let before: Vec<BTreeMap<String, (u64, u32)>> = machines.iter().map(|m| m.chunks.lock().clone()).collect();
        let good = |c: &String| machines.iter().filter(|m| m.chunks.lock().contains_key(c) && !m.rotten.lock().contains(c)).count();
        let good_before: BTreeMap<&String, usize> = referenced.iter().map(|c| (c, good(c))).collect();

        {
            let mut sm = h.state.sm_data.write().await;
            sm.nodes = nodes.clone();
            sm.files = files.into_iter().collect();
        }
        let rec = sweep(&h, false).await;

        for c in &referenced {
            assert!(good_before[c] == 0 || good(c) > 0, "seed {seed}: last good copy of {c} deleted\n{nodes:#?}");
        }
        for (i, m) in machines.iter().enumerate() {
            let after = m.chunks.lock().clone();
            for (c, (mtime, _)) in &before[i] {
                let there = after.contains_key(c);
                let Some(id) = swept.get(&i) else {
                    assert!(there, "seed {seed}: {c} deleted from exempt machine {i}");
                    continue;
                };
                let due = *mtime != 0 && *mtime < now_millis() - GRACE * 1000;
                if !due || recorded.contains(&(*id, c.clone())) {
                    assert!(there, "seed {seed}: {c} deleted from node {id} (due: {due})");
                } else if !referenced.contains(c) {
                    assert!(!there, "seed {seed}: orphan {c} left on node {id}");
                    orphans_reaped += 1;
                } else if !there {
                    leftovers_reaped += 1;
                }
            }
        }
        kept += rec.nodes.values().map(|n| n.kept_referenced).sum::<usize>();
    }
    let seen = [orphans_reaped, leftovers_reaped, kept, exempt_seen];
    assert!(seen.iter().all(|n| *n > 50), "the random states miss a case: {seen:?}");
}
