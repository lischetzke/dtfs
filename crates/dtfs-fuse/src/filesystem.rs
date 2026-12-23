// Core FUSE filesystem abstraction — Phase 2 (FUSE Client).
//
// Implements a `DtfsFilesystem` struct with async methods that mirror
// POSIX filesystem operations. This is not yet a fuse3 trait impl (fuse3
// is Linux-only) but provides the complete abstraction layer that will
// plug into fuse3 on Linux.
//
// All cluster communication goes through `DtfsClient`. Metadata is cached
// with configurable TTL. Read-ahead and write buffering are handled by
// the companion `ReadAheadEngine` and `WriteBuffer`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result, bail};
use bytes::Bytes;
use dashmap::DashMap;
use tracing::{debug, error, info, instrument, warn};

use dtfs_client::client::DtfsClient;
use dtfs_proto::dtfs::manager::ChunkLocationCommit;
use dtfs_common::config::FuseConfig;
use dtfs_common::topology::Location;

use crate::readahead::{ReadAheadEngine, ReadAheadMode};
use crate::writebuf::{rekey_path, WriteBuffer};

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

/// Cached file location metadata returned by the manager.
#[derive(Debug, Clone)]
pub struct FileLocations {
    /// Total file size in bytes.
    pub total_size: u64,
    /// Per-chunk info: (chunk_id, size, node_addresses).
    pub chunks: Vec<ChunkInfo>,
    /// Volume ID this file belongs to.
    pub volume_id: String,
    /// Logical chunk size for this file in bytes.
    ///
    /// Used to map byte offsets to chunk indices. Populated from the manager's
    /// `GetFileLocationsResponse.chunk_size` field (fix for issue #13).
    pub chunk_size: u64,
    /// File creation time, epoch milliseconds. Comes from the manager's
    /// `FileMetadata.created_at_ms` (fix for F-014).
    pub created_at_ms: i64,
    /// File last-modified time, epoch milliseconds (fix for F-014).
    pub modified_at_ms: i64,
    /// True iff this path is a directory (explicit mkdir or synthetic).
    /// Set by the manager's `GetFileLocationsResponse.is_directory`. Fixes
    /// the SOAK-RECOVERY-2026-05-18 bugs A & B where `getattr` on a
    /// freshly-mkdir'd folder returned ENOENT.
    pub is_directory: bool,
    /// Path is a symlink (manager `is_symlink`; false from old managers).
    pub is_symlink: bool,
    /// Fill on read: where this client copies a chunk it fetched from
    /// another DC (manager `fill_node_*`). None = no fill.
    pub fill: Option<FillTarget>,
}

/// GetFileLocations fill-on-read target: a data node in this client's DC.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillTarget {
    pub node_id: u64,
    pub addr: String,
    /// Lowercase tier for PutChunk.
    pub tier: String,
}

impl FileLocations {
    /// REV-2-1 — true when the manager labelled its chunk entries, so the
    /// index carried by each entry can be trusted.
    ///
    /// A manager that predates `ChunkLocationInfo.chunk_index` sends 0 for
    /// every entry, which is indistinguishable from a real index 0. Treat the
    /// labels as authoritative only when at least one is non-zero, or when
    /// there is at most one chunk (where labelled and positional lookup agree
    /// anyway). O(1): `chunks` is sorted by label (`sort_chunks_by_index`), so
    /// "some label non-zero" is "the last label non-zero".
    fn indices_are_authoritative(&self) -> bool {
        self.chunks.len() <= 1 || self.chunks.last().is_some_and(|c| chunk_label(c) != 0)
    }

    /// Number of chunk slots: highest index + 1 (labelled), else the entry
    /// count (positional). O(1).
    fn chunk_count(&self) -> u64 {
        if self.indices_are_authoritative() {
            self.chunks.last().map_or(0, |c| chunk_label(c) + 1)
        } else {
            self.chunks.len() as u64
        }
    }

    /// Entries with index in `from..=to`, ascending, with their index.
    /// O(log n + entries returned).
    fn chunks_in(&self, from: u64, to: u64) -> impl Iterator<Item = (u64, &ChunkInfo)> {
        let labelled = self.indices_are_authoritative();
        let start = if labelled {
            self.chunks.partition_point(|c| chunk_label(c) < from)
        } else {
            (from as usize).min(self.chunks.len())
        };
        self.chunks[start..]
            .iter()
            .enumerate()
            .map(move |(i, c)| (if labelled { chunk_label(c) } else { (start + i) as u64 }, c))
            .take_while(move |(idx, _)| *idx <= to)
    }

    /// REV-2-1 — the chunk covering file offset `index * chunk_size`.
    ///
    /// The manager builds its response from a `BTreeMap<chunk_index, _>` and
    /// emits only the VALUES, so the array is DENSE while a file's index space
    /// may be sparse (a truncate followed by a tail write, a partial
    /// multi-chunk commit, a location row removed for a whole index). Indexing
    /// that array by position therefore returned a DIFFERENT chunk's bytes at
    /// a valid offset — silently, with a valid checksum. Resolve by index
    /// instead, and report a genuine hole as absent rather than serving a
    /// neighbour. Binary search over the index-sorted `chunks`: O(log n).
    pub fn chunk_at(&self, index: u64) -> Option<&ChunkInfo> {
        if self.indices_are_authoritative() {
            let pos = self.chunks.partition_point(|c| chunk_label(c) < index);
            self.chunks.get(pos).filter(|c| chunk_label(c) == index)
        } else {
            self.chunks.get(index as usize)
        }
    }
}

/// A chunk entry's index label (`None`, synthesised locally, counts as 0).
fn chunk_label(c: &ChunkInfo) -> u64 {
    c.chunk_index.unwrap_or(0)
}

/// Invariant behind the O(log n) lookups: `FileLocations.chunks` is sorted
/// ascending by label. Stable, so an older manager's all-zero labels keep
/// their positional order; already-sorted input (the manager's BTreeMap
/// order) costs one linear pass. The post-commit merge keeps it sorted.
fn sort_chunks_by_index(chunks: &mut [ChunkInfo]) {
    chunks.sort_by_key(chunk_label);
}

/// Information about a single chunk within a file.
#[derive(Debug, Clone)]
pub struct ChunkInfo {
    pub chunk_id: String,
    pub size: u64,
    pub node_addresses: Vec<String>,
    /// U4 read-locality: per-replica storage tier (lowercase string),
    /// positionally aligned 1:1 with `node_addresses`. Comes from the
    /// manager's `ChunkLocationInfo.node_tiers`. Used as a distance tie-break
    /// in read replica selection (prefer warm over the cold anchor HDD). An
    /// older manager leaves this empty (or shorter); missing entries are
    /// treated as unknown tier, falling back to pure distance.
    pub node_tiers: Vec<String>,
    /// REV-2-1: this entry's chunk index within the file, straight from the
    /// manager's `ChunkLocationInfo.chunk_index`. `None` means the entry was
    /// synthesised locally; an older manager sends 0 for every entry, which
    /// `FileLocations::indices_are_authoritative` detects so the caller falls
    /// back to positional lookup.
    pub chunk_index: Option<u64>,
}

impl ChunkInfo {
    /// Pair each replica address with its tier string for read selection.
    /// Tolerates a shorter/absent `node_tiers` (older manager) by treating
    /// the missing positions as unknown (`""`).
    fn replicas_with_tiers(&self) -> Vec<(String, String)> {
        self.node_addresses
            .iter()
            .enumerate()
            .map(|(i, addr)| {
                let tier = self.node_tiers.get(i).cloned().unwrap_or_default();
                (addr.clone(), tier)
            })
            .collect()
    }
}

/// CO-3-10: a Location is "known" only if at least one field is non-empty.
/// An all-empty Location is the manager's placeholder for an unknown replica
/// node (or an older manager that sent nothing), so it must NOT be learned
/// into `known_locations` — leaving it absent keeps the pre-CO-3-10
/// arbitrary/pure-distance fallback for that replica.
fn location_is_known(loc: &Location) -> bool {
    !(loc.region.is_empty()
        && loc.datacenter.is_empty()
        && loc.rack.is_empty()
        && loc.host.is_empty())
}

/// CO-3-10: learn each replica's Location (positionally aligned with
/// `addrs`) into `known_locations`, keyed by node address. Skips any
/// all-empty Location (unknown node / older manager) so the read path keeps
/// its arbitrary/pure-distance fallback for that replica. `addrs` and `locs`
/// may differ in length (older manager sends fewer/zero locations); `zip`
/// stops at the shorter, leaving the surplus replicas unknown.
fn learn_locations(known: &DashMap<String, Location>, addrs: &[String], locs: &[Location]) {
    for (addr, loc) in addrs.iter().zip(locs.iter()) {
        if location_is_known(loc) {
            known.insert(addr.clone(), loc.clone());
        }
    }
}

/// CR-6-5 (FUSE-5) — default bound on `metadata_cache` entries.
pub const METADATA_CACHE_MAX_ENTRIES: usize = 4096;

/// CR-6-6 (FUSE-8) — bound on in-flight `record_cache_hit` notify tasks.
pub const CACHE_HIT_NOTIFY_MAX_INFLIGHT: usize = 8;

/// Bound on background disk-cache puts after foreground misses; each holds
/// one chunk's `Bytes` (refcounted, usually shared with the readahead cache).
pub const LOCAL_CACHE_PUT_MAX_INFLIGHT: usize = 2;

/// Workers for background fill-on-read copies (PutChunk + CommitCacheFill);
/// each holds one chunk's `Bytes`.
pub const CACHE_FILL_MAX_INFLIGHT: usize = 2;

/// Queued fill bytes in front of the workers; full = the fill is dropped.
/// The bytes are mostly shared with readahead; this bounds burst memory.
pub const CACHE_FILL_QUEUE_BYTES: u64 = 64 * 1024 * 1024;

/// Chunk ids remembered as filled (or tried), so a re-read does not refill.
const RECENTLY_FILLED_MAX: usize = 4096;

/// Fill on read: a viewer transition (tracked, not scanner) of a chunk with a
/// fill target, no replica in this client's DC, not filled recently.
fn fill_wanted(viewer: bool, has_target: bool, any_replica_in_dc: bool, recently_filled: bool) -> bool {
    viewer && has_target && !any_replica_in_dc && !recently_filled
}

/// Fill on read for the fh's previous chunk: on its FIRST viewer transition,
/// the chunk read before it (chunk 0 or the resume chunk, a scanner
/// transition because the fh had read < 1 MiB) was never filled.
fn prev_chunk_to_fill(viewer_transition: bool, first_viewer: bool, prev: Option<u32>, current: u32) -> Option<u32> {
    match prev {
        Some(p) if viewer_transition && first_viewer && p != current => Some(p),
        _ => None,
    }
}

/// A chunk's bytes if the readahead memory cache holds them under any
/// candidate; never waits (no disk or network read).
fn cached_bytes(readahead: &crate::readahead::ReadAheadEngine, candidates: &[String], chunk_id: &str) -> Option<Bytes> {
    candidates.iter().find_map(|c| readahead.get_cached(c, chunk_id))
}

/// Bounded set of chunk ids, oldest evicted first.
#[derive(Default)]
struct RecentIds {
    set: std::collections::HashSet<String>,
    order: std::collections::VecDeque<String>,
}

impl RecentIds {
    fn contains(&self, id: &str) -> bool {
        self.set.contains(id)
    }

    fn remove(&mut self, id: &str) {
        if self.set.remove(id) {
            self.order.retain(|x| x != id);
        }
    }

    /// Insert; at `cap` the oldest id is dropped.
    fn insert(&mut self, id: &str, cap: usize) {
        if !self.set.insert(id.to_string()) {
            return;
        }
        self.order.push_back(id.to_string());
        while self.order.len() > cap {
            if let Some(old) = self.order.pop_front() {
                self.set.remove(&old);
            }
        }
    }
}

/// At most one warn per fill failure kind per minute (`last` = epoch secs).
fn fill_warn_due(last: &AtomicU64, now_secs: u64) -> bool {
    let prev = last.load(Ordering::Relaxed);
    now_secs >= prev.saturating_add(60)
        && last.compare_exchange(prev, now_secs, Ordering::Relaxed, Ordering::Relaxed).is_ok()
}

/// Readahead hit/join/miss metrics count a forward chunk transition only:
/// concurrent kernel READs on one fh near a boundary (N, N+1, N) would
/// otherwise count the flip back as another transition.
fn forward_transition(last: Option<u32>, current: u32) -> bool {
    last.map_or(true, |l| current > l)
}

/// Foreground-fetch Owner prelude: drop the chunk's still-queued prefetch
/// (keyed under the first candidate, as `on_chunk_read` queues it) so it
/// does not fetch the same bytes again. True if one was cancelled.
fn cancel_owner_prefetch(readahead: &ReadAheadEngine, candidates: &[String], chunk_id: &str) -> bool {
    candidates
        .first()
        .is_some_and(|cand| readahead.cancel_queued_prefetch(cand, chunk_id))
}

static FILL_PUT_WARNED: AtomicU64 = AtomicU64::new(0);
static FILL_COMMIT_WARNED: AtomicU64 = AtomicU64::new(0);

/// CR-6-6 (FUSE-8 / FUSE-10) — true iff `current` is a genuinely new
/// chunk index for this fh (never seen, or different from the last one),
/// i.e. a transition. Pure decision boundary shared by the cache-hit
/// notify dedup (fire at most once per transition) and the
/// `readahead.on_chunk_read` call (fire on every transition, hit or
/// miss) — both care about the exact same event, just gate different
/// actions on it.
fn should_notify(last: Option<u32>, current: u32) -> bool {
    last != Some(current)
}

/// `record_cache_hit` fires on a chunk transition of a tracked fh only.
fn cache_hit_notify_wanted(is_new_chunk: bool, untracked: bool) -> bool {
    is_new_chunk && !untracked
}

/// `untracked_read_processes` match: exact, after trimming the trailing
/// newline of `/proc/<pid>/comm`. A partial name never matches.
pub(crate) fn comm_matches(comm: &str, untracked: &[String]) -> bool {
    let comm = comm.trim();
    !comm.is_empty() && untracked.iter().any(|p| p == comm)
}

/// Thread-group id from the text of `/proc/<tid>/status` (the FUSE request pid
/// is the calling thread id, whose `comm` is the thread name, not the process name).
pub(crate) fn tgid_from_status(status: &str) -> Option<u32> {
    status.lines().find_map(|l| l.strip_prefix("Tgid:"))?.trim().parse().ok()
}

/// Per-fh only (no mount-wide readahead term): scanner reads are reported to
/// the data node as `scanner = true` and not counted as cache demand.
/// `bytes_on_fh` is the fh total BEFORE the current read.
pub(crate) fn report_as_scanner(bytes_on_fh: u64) -> bool {
    bytes_on_fh < crate::local_cache::ATIME_UPDATE_MIN_BYTES as u64
}

/// CR2-8-3 (FUSE-11) — decide whether a read looks like a viewer
/// (playback) rather than a scanner (stat + header read) for the disk
/// cache's atime hint.
///
/// The kernel hands FUSE reads in ~128 KB pieces (no `max_read`/
/// `max_pages` configured), well under
/// `local_cache::ATIME_UPDATE_MIN_BYTES` (1 MiB) — passing that per-call
/// length straight to the cache meant every playback read was
/// misclassified as a scanner, so the LRU degraded to put-order and
/// watched chunks got evicted like scanned ones. Instead we look at
/// cumulative consumption on THIS fh (`bytes_on_fh`, updated after each
/// read — so it crosses the threshold after a handful of 128 KB pieces,
/// same as one contiguous >=1 MiB read would) OR whether readahead is
/// actively prefetching for this mount (a scanner's stat+header access
/// never drives sequential prefetch, so an active readahead engine is
/// itself a viewer signal).
pub(crate) fn is_viewer_read(bytes_on_fh: u64, readahead_active: bool) -> bool {
    bytes_on_fh >= crate::local_cache::ATIME_UPDATE_MIN_BYTES as u64 || readahead_active
}

/// A local disk-cache hit goes into the readahead memory cache too, so the
/// ~1000 following 128 KB kernel reads of the same chunk hit memory instead
/// of re-reading and re-hashing the whole chunk from disk each time.
fn promote_disk_hit(
    readahead: &crate::readahead::ReadAheadEngine,
    candidates: &[String],
    chunk_id: &str,
    data: &bytes::Bytes,
) {
    if let Some(cand) = candidates.first() {
        readahead.insert_cached(cand, chunk_id, data.clone());
    }
}

/// CR-6-6 (FUSE-9) — outcome of trying to claim ownership of a
/// foreground chunk fetch. `Owner` must perform the real fetch and
/// resolve it via `complete_foreground_fetch`; `Waiter` should await the
/// receiver instead of fetching.
enum ForegroundFetchClaim {
    Owner(tokio::sync::watch::Sender<Option<bytes::Bytes>>),
    Waiter(tokio::sync::watch::Receiver<Option<bytes::Bytes>>),
}

/// CR-6-6 (FUSE-9) — single-flight claim: the first caller for a given
/// `chunk_id` becomes the `Owner` (and is responsible for calling
/// `complete_foreground_fetch` exactly once when done); every concurrent
/// caller for the SAME `chunk_id` before that becomes a `Waiter` holding
/// a receiver that resolves to the Owner's result (or `None` if the
/// Owner's fetch failed).
fn claim_foreground_fetch(
    inflight: &DashMap<String, tokio::sync::watch::Receiver<Option<bytes::Bytes>>>,
    chunk_id: &str,
) -> ForegroundFetchClaim {
    use dashmap::mapref::entry::Entry;
    match inflight.entry(chunk_id.to_string()) {
        Entry::Occupied(e) => ForegroundFetchClaim::Waiter(e.get().clone()),
        Entry::Vacant(e) => {
            let (tx, rx) = tokio::sync::watch::channel(None);
            e.insert(rx);
            ForegroundFetchClaim::Owner(tx)
        }
    }
}

/// CR-6-6 (FUSE-9) — the Owner calls this exactly once when its fetch is
/// done (success or failure) to publish the result to any Waiters and
/// remove the in-flight entry so the next miss of this chunk_id starts a
/// fresh fetch instead of joining a stale one.
fn complete_foreground_fetch(
    inflight: &DashMap<String, tokio::sync::watch::Receiver<Option<bytes::Bytes>>>,
    chunk_id: &str,
    tx: tokio::sync::watch::Sender<Option<bytes::Bytes>>,
    result: Option<bytes::Bytes>,
) {
    let _ = tx.send(result);
    inflight.remove(chunk_id);
}

/// CR-6-5 (FUSE-5) — evict the oldest-inserted entries from
/// `metadata_cache` until it is at or under `max_entries`. `order` is the
/// insertion-order queue (may contain a path more than once, from
/// repeated re-caches); a popped key that is already absent, or that no
/// longer names the entry it was pushed for, is simply a no-op removal
/// (lazy stale-key skip) — cheap and correct without extra per-entry
/// bookkeeping. Also drains far-stale queue entries once `order` itself
/// grows well past the bound, so a long-lived process re-caching the same
/// hot paths forever doesn't leak the queue itself.
fn evict_metadata_cache(
    cache: &DashMap<String, (Arc<FileLocations>, Instant)>,
    order: &mut std::collections::VecDeque<String>,
    max_entries: usize,
) {
    while cache.len() > max_entries {
        match order.pop_front() {
            Some(k) => {
                cache.remove(&k);
            }
            None => break,
        }
    }
    let order_cap = max_entries.saturating_mul(4);
    while order.len() > order_cap {
        match order.pop_front() {
            Some(k) => {
                cache.remove(&k);
            }
            None => break,
        }
    }
}

/// CR-6-5 (FUSE-5) — remove every entry whose TTL has elapsed. Pure over
/// the cache handle so it's directly testable without a full
/// `DtfsFilesystem`.
fn sweep_expired_metadata_cache_entries(
    cache: &DashMap<String, (Arc<FileLocations>, Instant)>,
    ttl: Duration,
) {
    cache.retain(|_, (_, cached_at)| cached_at.elapsed() < ttl);
}

/// CR-6-4 (FUSE-6) — resolve the volume_id to store after a
/// `GetFileLocationsResponse` refresh. A non-empty response value (a
/// manager on this build or newer) always wins. An empty response value
/// (an older manager, field absent) means "keep whatever this client
/// already believes" rather than falling back to the default volume,
/// which would silently apply the wrong RF/tier/anchor to every later
/// write of a non-default-volume file. Only a path with no prior cached
/// value (never seen before) falls back to `"default"`.
fn resolve_refreshed_volume_id(response_volume_id: &str, cached_volume_id: Option<&str>) -> String {
    if !response_volume_id.is_empty() {
        return response_volume_id.to_string();
    }
    cached_volume_id
        .map(|v| v.to_string())
        .unwrap_or_else(|| "default".to_string())
}

/// File attributes (stat-like information).
#[derive(Debug, Clone)]
pub struct FileAttr {
    pub size: u64,
    pub is_directory: bool,
    pub is_symlink: bool,
    pub created_at: SystemTime,
    pub modified_at: SystemTime,
}

/// A directory entry returned by readdir.
#[derive(Debug, Clone)]
pub struct DirEntry {
    pub name: String,
    pub size: u64,
    pub is_directory: bool,
    pub is_symlink: bool,
    pub created_at: SystemTime,
    pub modified_at: SystemTime,
}

/// O_RDONLY / O_WRONLY / O_RDWR flags (simplified).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenFlags {
    ReadOnly,
    WriteOnly,
    ReadWrite,
}

impl OpenFlags {
    /// Whether this open mode permits writes (and therefore needs a
    /// single-writer lease — P0-1).
    pub fn is_writable(self) -> bool {
        matches!(self, Self::WriteOnly | Self::ReadWrite)
    }
}

/// Sentinel error returned when an open-for-write fails because another
/// process already holds the write lease on the same path. The fuse adapter
/// downcasts this to libc::EBUSY so applications see `Resource busy` rather
/// than a generic I/O error.
#[derive(Debug)]
pub struct LeaseBusy {
    pub path: String,
    pub conflict_owner: String,
    pub expires_at_ms: u64,
}

impl std::fmt::Display for LeaseBusy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "write lease busy for {} (owner={}, expires_at_ms={})",
            self.path, self.conflict_owner, self.expires_at_ms
        )
    }
}

impl std::error::Error for LeaseBusy {}

/// Lease parameters (P0-1).
///
/// 15s was too tight in practice: a multi-GB streaming write through FUSE
/// only renews the lease on `flush`, so the lease expires mid-flush on
/// files larger than ~1 GB at ~100 MB/s. We bump to 120s so a single
/// chunk write (128 MB) plus any FUSE buffering latency can never burn the
/// whole budget. Renewal at half-life (60s) gives ample headroom even with
/// network jitter and slow data nodes. P2-x: replace this with a per-fh
/// background renewer task so the lease is held as long as the handle is
/// open, regardless of write tempo.
pub(crate) const WRITE_LEASE_MS: u64 = 120_000;
pub(crate) const WRITE_LEASE_RENEW_AFTER_MS: u64 = 60_000;

/// Per-path `(commits_in_flight, generation, fetches_in_flight)`. There is no
/// per-path commit serialization, so a post-commit merge is only order-safe
/// when no other commit on the path overlapped this one
/// (`CommitToken::exclusive`), and a full fetch may only be installed when
/// no commit overlapped the fetch (`FetchToken::may_install`). The entry
/// lives while any commit or fetch is in flight, so generations compare.
/// The `Notify` wakes `wait_quiet` callers when a path's commits reach 0.
/// The 4th field lists the in-flight commits `(generation, sorted chunk
/// indices, conflicted)`: `None` indices (SetFileSize, any `begin`) conflict
/// with every commit; two chunk sets conflict when they intersect. Disjoint
/// overlapping commits stay mergeable (`CommitToken::may_merge`).
#[derive(Default)]
struct CommitTracker(DashMap<String, (u32, u64, u32, Vec<InFlightCommit>)>, tokio::sync::Notify);

/// `(generation, sorted chunk indices or None = whole file, conflicted)`.
type InFlightCommit = (u64, Option<Vec<u32>>, bool);

/// Do two in-flight commits touch a common chunk? `None` = whole file.
fn commit_sets_conflict(a: Option<&[u32]>, b: Option<&[u32]>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => a.iter().any(|x| b.binary_search(x).is_ok()),
        _ => true,
    }
}

/// Upper bound for waiting out in-flight commits before a locations fetch:
/// a commit cannot legitimately outlive the write lease it runs under.
const QUIET_WAIT: Duration = Duration::from_millis(WRITE_LEASE_MS);

/// read() passes at most: a pass is repeated when the handle's snapshot
/// changed under it (a commit retired between snapshot and overlay).
const READ_SNAPSHOT_TRIES: usize = 3;

/// What `refetch_locations` does with a fetch result.
#[derive(Debug, PartialEq)]
enum FetchStep {
    /// No commit overlapped the fetch: install it and use it.
    Install,
    /// Overlapped: wait for the path to go quiet, then fetch again.
    WaitQuiet,
    /// Overlapped and out of time: fail (EIO), never use a maybe-stale list.
    TimedOut,
}

fn next_fetch_step(may_install: bool, now: Instant, deadline: Instant) -> FetchStep {
    if may_install {
        FetchStep::Install
    } else if now >= deadline {
        FetchStep::TimedOut
    } else {
        FetchStep::WaitQuiet
    }
}

/// One full locations fetch's tracker slot (dropped = fetch over).
struct FetchToken<'a> {
    tracker: &'a CommitTracker,
    path: String,
    generation: u64,
    quiet_at_start: bool,
}

impl FetchToken<'_> {
    /// True iff no commit on the path was in flight at the fetch's start or
    /// end and none started in between: the result is not older than any
    /// commit applied meanwhile, so it may be installed on the handles.
    fn may_install(&self) -> bool {
        self.quiet_at_start
            && self
                .tracker
                .0
                .get(&self.path)
                .is_some_and(|e| (e.0, e.1) == (0, self.generation))
    }
}

impl Drop for FetchToken<'_> {
    fn drop(&mut self) {
        self.tracker.0.remove_if_mut(&self.path, |_, e| {
            e.2 -= 1;
            e.0 == 0 && e.2 == 0
        });
    }
}

/// One commit's tracker slot; dropping it (success or any error path) ends
/// the commit and removes the path's entry at zero.
struct CommitToken<'a> {
    tracker: &'a CommitTracker,
    path: String,
    generation: u64,
    overlapped: bool,
}

impl CommitTracker {
    /// A whole-file commit slot (SetFileSize): conflicts with every other.
    fn begin(&self, path: &str) -> CommitToken<'_> {
        self.begin_chunks(path, None)
    }

    /// A commit of `chunks` (sorted chunk indices; `None` = whole file).
    /// Marks itself and every in-flight commit it conflicts with.
    fn begin_chunks(&self, path: &str, chunks: Option<Vec<u32>>) -> CommitToken<'_> {
        let (in_flight, generation) = {
            let mut e = self.0.entry(path.to_string()).or_default();
            e.0 += 1;
            e.1 += 1;
            let generation = e.1;
            let mut conflicted = false;
            for c in e.3.iter_mut() {
                if commit_sets_conflict(c.1.as_deref(), chunks.as_deref()) {
                    c.2 = true;
                    conflicted = true;
                }
            }
            e.3.push((generation, chunks, conflicted));
            (e.0, generation)
        };
        CommitToken { tracker: self, path: path.to_string(), generation, overlapped: in_flight > 1 }
    }

    /// #134 review: the chunk indices of the commits on `path` in flight now
    /// (sorted, deduped; empty = none), `None` if one is whole-file.
    fn in_flight_chunks(&self, path: &str) -> Option<Vec<u32>> {
        let Some(e) = self.0.get(path) else { return Some(Vec::new()) };
        let mut all = Vec::new();
        for c in &e.3 {
            all.extend_from_slice(c.1.as_deref()?);
        }
        all.sort_unstable();
        all.dedup();
        Some(all)
    }

    fn begin_fetch(&self, path: &str) -> FetchToken<'_> {
        let (in_flight, generation) = {
            let mut e = self.0.entry(path.to_string()).or_default();
            e.2 += 1;
            (e.0, e.1)
        };
        FetchToken { tracker: self, path: path.to_string(), generation, quiet_at_start: in_flight == 0 }
    }

    /// Wait (woken by the last commit's drop, no polling) until no commit on
    /// `path` is in flight. Err after `timeout`; it maps to EIO.
    async fn wait_quiet(&self, path: &str, timeout: Duration) -> Result<()> {
        let wait = async {
            loop {
                // Register before checking so a drop in between is not missed.
                let notified = self.1.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.0.get(path).map_or(true, |e| e.0 == 0) {
                    return;
                }
                notified.await;
            }
        };
        tokio::time::timeout(timeout, wait).await.map_err(|_| {
            warn!(path, ?timeout, "a commit stayed in flight; locations not refreshed");
            anyhow::anyhow!("{path}: a commit stayed in flight for {timeout:?}; locations not refreshed")
        })
    }
}

/// Snapshot to store on a new handle / in the cache from an unguarded-path
/// fetch: only when no commit overlapped it (`FetchToken::may_install`),
/// else `None` (stale; the handle re-fetches through the guarded path).
fn gated_snapshot(snapshot: Arc<FileLocations>, may_install: bool) -> Option<Arc<FileLocations>> {
    may_install.then_some(snapshot)
}

/// May a writer seed (RMW / O_APPEND tail) from this snapshot? Only one
/// fetched after the write lease was granted (the previous writer, on any
/// host, has finished committing) that no local commit overlapped.
fn seed_snapshot_usable(fetched_after_lease: bool, may_install: bool) -> bool {
    fetched_after_lease && may_install
}

/// #134: did someone else change the file between `snap` (the handle's,
/// read after the fetch) and `fresh` (fetched after a fresh lease grant)? A
/// different `created_at_ms` = deleted and re-created or renamed over. Also
/// any fresh chunk id the snapshot does not hold at that index, except the
/// indices of local commits in flight (`in_flight`; `None` = a whole-file
/// one, then no chunk is compared): those may be ours. With `quiet` (no
/// local commit overlapped the fetch) also a different `total_size` or an
/// index the snapshot has and fresh lacks (a shrink).
fn file_changed_under_lease(snap: &FileLocations, fresh: &FileLocations, in_flight: Option<&[u32]>, quiet: bool) -> bool {
    if snap.created_at_ms != fresh.created_at_ms {
        return true;
    }
    let Some(skip) = in_flight else { return false };
    let ours = |i: u64| u32::try_from(i).is_ok_and(|i| skip.binary_search(&i).is_ok());
    let differs = fresh.chunks.iter().any(|c| {
        c.chunk_index.is_some_and(|i| {
            !ours(i) && snap.chunk_at(i).map(|s| s.chunk_id.as_str()) != Some(c.chunk_id.as_str())
        })
    });
    differs
        || (quiet
            && (snap.total_size != fresh.total_size
                || snap.chunks.iter().any(|c| c.chunk_index.is_some_and(|i| fresh.chunk_at(i).is_none()))))
}

/// #124: a read-only handle re-fetches a file another client may be growing
/// at most this often, and only when a read reaches its snapshot's EOF.
const EOF_REFRESH_INTERVAL: Duration = Duration::from_secs(2);

/// #124: is an EOF refresh due, given the last one?
fn eof_refresh_due(last: Option<Instant>, now: Instant) -> bool {
    last.is_none_or(|t| now.saturating_duration_since(t) >= EOF_REFRESH_INTERVAL)
}

/// #149: how long a replica that failed a chunk fetch is tried last.
const FAILED_REPLICA_DEMOTE: Duration = Duration::from_secs(30);

/// #149: `ordered` with the replicas that failed a fetch less than
/// `FAILED_REPLICA_DEMOTE` ago moved to the end (both parts keep their
/// order), so the next chunk (and its prefetch) does not try a dead node first.
fn demote_failed(ordered: Vec<String>, failed: &DashMap<String, Instant>, now: Instant) -> Vec<String> {
    let (recent, mut rest): (Vec<String>, Vec<String>) = ordered.into_iter().partition(|a| {
        failed.get(a).is_some_and(|t| now.saturating_duration_since(*t) < FAILED_REPLICA_DEMOTE)
    });
    rest.extend(recent);
    rest
}

/// #149: whether a failed fetch says the NODE is unreachable (demote it for
/// every chunk), not just this chunk.
fn fetch_error_demotes_node(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        c.downcast_ref::<tonic::transport::Error>().is_some()
            || c.downcast_ref::<tonic::Status>().is_some_and(|s| {
                matches!(s.code(), tonic::Code::Unavailable | tonic::Code::DeadlineExceeded)
            })
    })
}

/// read(): a missing chunk entry below the snapshot's size may be a chunk
/// the snapshot missed (not a hole). Re-fetch once before serving zeros,
/// unless this snapshot already came from such a re-fetch (`confirmed`).
fn gap_needs_refetch(missing: bool, idx: u64, total_size: u64, chunk_size: u64, confirmed: bool) -> bool {
    missing && !confirmed && chunk_size > 0 && idx.saturating_mul(chunk_size) < total_size
}

impl CommitToken<'_> {
    /// True iff this was the only commit on the path for its whole window.
    fn exclusive(&self) -> bool {
        !self.overlapped
            && self
                .tracker
                .0
                .get(&self.path)
                .is_some_and(|e| (e.0, e.1) == (1, self.generation))
    }

    /// True iff no commit whose chunk set intersects this one's (or a
    /// whole-file one) overlapped it so far. Disjoint commits replace
    /// different indices and only grow the size (max), so their merges
    /// commute: applying them in any order gives the same snapshot.
    fn may_merge(&self) -> bool {
        self.tracker
            .0
            .get(&self.path)
            .is_some_and(|e| e.3.iter().any(|c| c.0 == self.generation && !c.2))
    }
}

impl Drop for CommitToken<'_> {
    fn drop(&mut self) {
        // Generations only compare overlapping windows, so resetting at zero is safe.
        let mut quiet = false;
        let generation = self.generation;
        self.tracker.0.remove_if_mut(&self.path, |_, e| {
            e.3.retain(|c| c.0 != generation);
            e.0 -= 1;
            quiet = e.0 == 0;
            e.0 == 0 && e.2 == 0
        });
        if quiet {
            self.tracker.1.notify_waiters();
        }
    }
}

/// The chunks a commit registered plus its tracker slot (`None` chunks = a
/// lease-less commit, which the manager unions: re-fetch instead).
struct Committed<'a> {
    chunks: Option<Vec<ChunkInfo>>,
    token: Option<CommitToken<'a>>,
}

/// Post-commit: may the committed chunks be merged locally? Only for a
/// commit no conflicting commit overlapped (`CommitToken::may_merge`) whose
/// fh is still open on the same path (a detached handle or a file
/// re-created under the path must re-fetch).
fn merge_allowed(may_merge: bool, fh_path: Option<&str>, path: &str) -> bool {
    may_merge && fh_path == Some(path)
}

/// An open file handle with its associated state.
struct OpenFile {
    path: String,
    flags: OpenFlags,
    /// Cached locations (refreshed on open). `Arc` so read()/write() share
    /// the snapshot instead of cloning the chunk list per kernel call.
    locations: Option<Arc<FileLocations>>,
    /// Chunk size in bytes for this file's volume.
    chunk_size: u64,
    /// P0-1: write lease token for this file handle. None for read-only opens.
    lease_id: Option<String>,
    /// P0-1: LOCAL monotonic deadline of the lease (grant/renew instant +
    /// lease duration). The leader's absolute `expires_at_ms` is never
    /// compared with this host's wall clock: a client clock skewed by more
    /// than the lease duration would never (or always) renew.
    lease_deadline: Option<Instant>,
    /// P0-1: owner_id used to acquire the lease (for renew/release).
    lease_owner_id: Option<String>,
    /// CR-1-4 (FUSE-3): true once `flush_segments_to_cluster` has
    /// successfully committed at least one chunk for this path, ever. Set
    /// on EVERY `OpenFile` sharing the path (mirrors the F-029 locations
    /// refresh), so a stale per-fh snapshot can never wrongly report
    /// "nothing committed yet" for a file another fh already flushed.
    /// `release()` uses `!committed_any` (never the transient per-flush
    /// `locations` snapshot) to decide whether a flush failure may
    /// ghost-unlink the file — a file with any committed chunk must never
    /// be unlinked, and its drained-but-unsent segments must always be
    /// restored instead. Starts `true` for a file opened (it already
    /// exists); only a file this process `create()`d starts `false`.
    /// Set on every handle of the path after ANY successful commit,
    /// including write()-driven batch/cap flushes.
    committed_any: bool,
    /// CR-6-6 (FUSE-8/FUSE-10) — the last chunk index `read()` touched on
    /// THIS fh. Gates both: (a) `record_cache_hit` fires only on the
    /// first read of a new chunk index, not once per 128 KB kernel read
    /// (pre-fix: ~32 RPCs per 4 MB chunk); (b) `readahead.on_chunk_read`
    /// fires on every genuine chunk-index transition (hit or miss), not
    /// only on a miss, so the prefetch window advances continuously
    /// instead of stalling every `prefetch_chunks+1` chunks.
    last_read_chunk: Option<u32>,
    /// A viewer transition (tracked, not scanner) happened on this fh; the
    /// first one also fills the previous chunk (`prev_chunk_to_fill`).
    viewer_transition_seen: bool,
    /// CR2-8-3 (FUSE-11) — cumulative bytes served by `read()` on THIS fh.
    /// Feeds `is_viewer_read` so the disk-cache atime hint reflects actual
    /// consumption on this handle rather than one kernel call's (~128 KB)
    /// length.
    bytes_read_on_fh: u64,
    /// The snapshot read() last re-fetched (gap below EOF or a failed fetch):
    /// its missing entries are confirmed holes and a failed read on it is not
    /// re-fetched again (until the snapshot changes).
    holes_confirmed: Option<Weak<FileLocations>>,
    /// #124: when read() last re-fetched because it read at or past the
    /// snapshot's EOF (read-only handles; at most once per
    /// `EOF_REFRESH_INTERVAL`).
    eof_refetch_at: Option<Instant>,
    /// `write.async_commit`: a failed background commit of this path,
    /// reported once by the next fsync/flush/release on this fh (EIO).
    write_error: Option<String>,
    /// `write.async_commit`: chunk indices of failed background batches not
    /// committed since; `write_error` is cleared by a batch success only
    /// once this is empty (`record_bg_batch`).
    failed_chunks: Vec<u32>,
    /// `write.async_commit`: a flush (close) of this fh has run. Such an fh
    /// no longer counts as another writer for `defer_close_commit`. Sticky:
    /// a dup'd fd closing early only makes other closes commit more.
    close_seen: bool,
    /// Opened by a process in `untracked_read_processes`: reads through this
    /// fh (and the readahead they start) carry no requester DC and send no
    /// `record_cache_hit`; bytes are verified as usual.
    untracked: bool,
}

// ---------------------------------------------------------------------------
// Default metadata cache TTL
// ---------------------------------------------------------------------------

/// Default metadata cache TTL: 5 seconds.
const DEFAULT_METADATA_TTL: Duration = Duration::from_secs(5);

/// How long `recent_writes` keeps a path; an older directory listing is not
/// trusted for any file's size.
pub(crate) const RECENT_WRITES_KEEP: Duration = Duration::from_secs(60);

/// `write.async_commit`: max paths the age timer commits per tick.
const AGED_COMMITS_PER_TICK: usize = 8;

// ---------------------------------------------------------------------------
// DtfsFilesystem
// ---------------------------------------------------------------------------

/// Core filesystem abstraction for the DTFS FUSE client.
///
/// Provides async methods corresponding to POSIX filesystem operations.
/// Internally communicates with the DTFS cluster via `DtfsClient` and
/// caches metadata to reduce round-trips.
pub struct DtfsFilesystem {
    /// gRPC client for cluster communication.
    client: DtfsClient,
    /// This client's location in the topology.
    client_location: Location,
    /// FUSE configuration.
    config: FuseConfig,
    /// Metadata cache: path -> (FileLocations, cached_at).
    metadata_cache: DashMap<String, (Arc<FileLocations>, Instant)>,
    /// CR-6-5 (FUSE-5) — insertion-order queue backing bounded eviction of
    /// `metadata_cache`. A path can appear more than once (re-cached); a
    /// popped entry whose key is no longer the live one is a harmless
    /// no-op remove (lazy stale-key skip) — see `evict_metadata_cache`.
    metadata_cache_order: std::sync::Mutex<std::collections::VecDeque<String>>,
    /// Metadata TTL.
    metadata_ttl: Duration,
    /// Open file handles: fh -> OpenFile.
    open_files: DashMap<u64, OpenFile>,
    /// path -> when this mount last closed a writer of it, truncated it, or
    /// created, linked or renamed a file at that name (`written_since`; also
    /// after a failed request, it may have been applied); swept after
    /// `RECENT_WRITES_KEEP`. A directory rename adds the new names.
    recent_writes: DashMap<String, Instant>,
    /// Next file handle counter.
    next_fh: AtomicU64,
    /// Read-ahead engine for prefetching.
    readahead: ReadAheadEngine,
    /// Write buffer for coalescing writes.
    write_buffer: WriteBuffer,
    /// Migration trigger for requesting closer replicas. WI-09 — held as an
    /// `Arc` so `read()` can spawn the advisory RPC (`spawn_on_remote_read`)
    /// instead of awaiting it inline while holding a `known_locations`
    /// DashMap guard (CO-3-12 anti-pattern).
    /// CR-6-6 (FUSE-8) — bounds the number of in-flight `record_cache_hit`
    /// notify RPCs (fire-and-forget metrics pings). Without a bound, a
    /// slow data node could accumulate unbounded outstanding notify
    /// tasks; a permit-less notify is simply skipped (a missed metrics
    /// ping is acceptable, per the existing comment on this call site).
    cache_hit_notify_permits: std::sync::Arc<tokio::sync::Semaphore>,
    /// Bounds background disk-cache puts after a foreground miss
    /// (`LOCAL_CACHE_PUT_MAX_INFLIGHT`); a put without a permit is dropped.
    cache_put_permits: std::sync::Arc<tokio::sync::Semaphore>,
    /// Background fill-on-read copies: `CACHE_FILL_QUEUE_BYTES` queued in
    /// front of `CACHE_FILL_MAX_INFLIGHT` workers.
    cache_fills: Arc<FillQueue>,
    /// Chunks filled or with a fill queued/in flight (`RECENTLY_FILLED_MAX`);
    /// a dropped or failed fill is unmarked (`FillQueue`).
    recently_filled: Arc<parking_lot::Mutex<RecentIds>>,
    /// CR-6-6 (FUSE-9) — single-flights foreground chunk-miss fetches by
    /// chunk_id (content-addressed, so any candidate node's fetch is
    /// interchangeable). The first reader to miss becomes the Owner and
    /// does the real `GetChunk`; concurrent readers of the SAME chunk
    /// (e.g. two kernel 128 KB reads that both land on the same cold
    /// chunk before the first one completes) become Waiters and receive
    /// the Owner's result instead of each issuing their own fetch.
    foreground_inflight: DashMap<String, tokio::sync::watch::Receiver<Option<bytes::Bytes>>>,
    /// Known node locations for nearest-node selection.
    /// Populated as we discover node addresses from metadata responses.
    known_locations: DashMap<String, Location>,
    /// #149: replica address -> when a chunk fetch from it last failed;
    /// `read_candidates` tries it last for `FAILED_REPLICA_DEMOTE`.
    failed_replicas: DashMap<String, Instant>,
    /// In-flight commits per path; gates the post-commit incremental merge.
    commit_tracker: CommitTracker,
    /// `write.async_commit` only: serialises the background age commit with
    /// write(), a writer's truncate and release on the same path
    /// (`path_guard`); unused (empty) when async_commit is off.
    path_locks: DashMap<String, Arc<tokio::sync::Mutex<()>>>,
    /// `write.async_commit` only: path -> `(overlay id, sorted chunk
    /// indices, bytes)` of each batch write() uploads in the background
    /// (`spawn_bg_upload`, up to `write.max_inflight_batches`, pairwise
    /// disjoint chunk sets); an entry stays until its restore/merge is done.
    bg_uploads: DashMap<String, Vec<(u64, Vec<u32>, usize)>>,
    /// path -> `(failed id, boundary)` per failed background batch: ids
    /// strictly between them were drained before its restore and must not
    /// commit (`fail_bg_batch`, `bg_is_doomed`). Ids never repeat, so a stale
    /// range dooms nothing new; write() (`bg_may_start`), commit_all, unlink
    /// and rename drop the entry once the path has no batch in flight.
    bg_doom: DashMap<String, Vec<(u64, u64)>>,
    /// Woken whenever a background upload ends (`wait_bg_uploads`).
    bg_done: tokio::sync::Notify,
    /// Paths with a `spawn_stale_commit` task running.
    stale_commits: DashMap<String, ()>,
    /// Global write-buffer budget (`write_budget_bytes`, `bg_backpressure`).
    write_budget: Option<usize>,
    /// Test hook run by write_inner right after it read the handle: models a
    /// commit retiring during the awaits that follow.
    #[cfg(test)]
    write_race_hook: std::sync::Mutex<Option<Box<dyn FnOnce(&DtfsFilesystem) + Send>>>,
    /// Test hook run by read() right before its overlay: models a commit
    /// retiring during the chunk fetch awaits.
    #[cfg(test)]
    read_race_hook: std::sync::Mutex<Option<Box<dyn FnOnce(&DtfsFilesystem) + Send>>>,
    /// Test stand-in for the manager's GetFileLocations.
    #[cfg(test)]
    locations_fetch_hook: std::sync::Mutex<Option<Box<dyn Fn(&str) -> FileLocations + Send>>>,
    #[cfg(test)]
    attr_only_fetches: AtomicU64,
    /// Test stand-in for the manager's AcquireWriteLease (re-acquire only).
    #[cfg(test)]
    lease_acquire_hook: std::sync::Mutex<
        Option<Box<dyn Fn() -> dtfs_proto::dtfs::manager::AcquireWriteLeaseResponse + Send>>,
    >,
    /// Test hook run by open_with_append right before it inserts the handle.
    #[cfg(test)]
    open_race_hook: std::sync::Mutex<Option<Box<dyn FnOnce(&DtfsFilesystem) + Send>>>,
    /// Test hook run by release() right after its release_write_lease RPC.
    #[cfg(test)]
    release_race_hook: std::sync::Mutex<Option<Box<dyn FnOnce(&DtfsFilesystem) + Send>>>,
    /// P0-1: prefix used for write-lease `owner_id` values. Format:
    /// `<hostname>:<pid>:`. The per-open `:<fh>` suffix is appended at
    /// open-time to make each owner_id unique within the process.
    lease_owner_prefix: String,
    /// P0-11: disk-backed chunk cache. Sits between the in-memory readahead
    /// and the network. None when `local_cache_dir` is not configured.
    pub(crate) local_cache: Option<std::sync::Arc<crate::local_cache::LocalChunkCache>>,
}

impl DtfsFilesystem {
    /// Create a new `DtfsFilesystem`.
    pub fn new(
        client: DtfsClient,
        client_location: Location,
        config: FuseConfig,
    ) -> Self {
        let readahead_mode = ReadAheadMode::from_config(
            &config.readahead.mode,
            config.readahead.prefetch_chunks,
        );

        // Bug BW — the write buffer MUST split files at the same chunk size
        // the volume uses (recorded in file metadata, default 4 MB), because
        // reads derive chunk offsets from that metadata. The client used to
        // hardcode 128 MB here, so a >4 MB file was stored as one oversized
        // chunk while metadata said 4 MB and reads past the first 4 MB
        // returned garbage. Driven from config now (must match the volume's
        // chunk_size_bytes).
        let chunk_size_bytes = (config.client.chunk_size_mb.max(1) as usize) * 1024 * 1024;

        let readahead = ReadAheadEngine::new(
            readahead_mode,
            client.clone(),
            // FUSE-2 — same per-fetch bound the foreground read uses.
            config.client.chunk_read_timeout_secs,
            // Bug CE — byte budget, not entry count. 256 entries x whole
            // chunks OOM-killed the 1 GB client; bound by config bytes now.
            (config.readahead.cache_mb.max(1) as usize) * 1024 * 1024,
            // WI-05 — cap on concurrent prefetch GetChunk streams so the
            // near chunk isn't starved by an uncapped fan-out on a slow
            // link (e.g. the 40 Mbps LELI path).
            config.readahead.prefetch_max_inflight.max(1) as usize,
        );

        // WI-01 — hold back complete chunks until `flush_batch_chunks` of
        // them exist, amortizing the allocate+commit round trip over a
        // batch instead of firing once per chunk (default 4).
        let write_buffer = WriteBuffer::new_with_batch_inflight(
            chunk_size_bytes,
            config.write.flush_batch_chunks as usize,
            config.write.async_commit.then(|| config.write.effective_max_inflight_batches()).unwrap_or(1),
        );

        // P0-1: lease owner = "<topology host>:<pid>:". Using the topology
        // host (set via fuse.toml) keeps the identity stable across PID
        // changes and avoids a new system-dep on the `hostname` crate.
        let lease_owner_prefix = format!(
            "{}:{}:",
            client_location.host, std::process::id()
        );
        let write_budget = write_budget_bytes(config.memory.hard_cap_mb, config.readahead.cache_mb);
        let recently_filled = Arc::new(parking_lot::Mutex::new(RecentIds::default()));

        Self {
            client,
            client_location,
            config,
            metadata_cache: DashMap::new(),
            metadata_cache_order: std::sync::Mutex::new(std::collections::VecDeque::new()),
            metadata_ttl: DEFAULT_METADATA_TTL,
            open_files: DashMap::new(),
            recent_writes: DashMap::new(),
            next_fh: AtomicU64::new(1),
            readahead,
            write_buffer,
            cache_hit_notify_permits: std::sync::Arc::new(tokio::sync::Semaphore::new(
                CACHE_HIT_NOTIFY_MAX_INFLIGHT,
            )),
            cache_put_permits: std::sync::Arc::new(tokio::sync::Semaphore::new(
                LOCAL_CACHE_PUT_MAX_INFLIGHT,
            )),
            cache_fills: FillQueue::new(recently_filled.clone(), CACHE_FILL_MAX_INFLIGHT, CACHE_FILL_QUEUE_BYTES),
            recently_filled,
            foreground_inflight: DashMap::new(),
            known_locations: DashMap::new(),
            failed_replicas: DashMap::new(),
            commit_tracker: CommitTracker::default(),
            path_locks: DashMap::new(),
            bg_uploads: DashMap::new(),
            bg_doom: DashMap::new(),
            bg_done: tokio::sync::Notify::new(),
            stale_commits: DashMap::new(),
            write_budget,
            #[cfg(test)]
            write_race_hook: std::sync::Mutex::new(None),
            #[cfg(test)]
            read_race_hook: std::sync::Mutex::new(None),
            #[cfg(test)]
            locations_fetch_hook: std::sync::Mutex::new(None),
            #[cfg(test)]
            attr_only_fetches: AtomicU64::new(0),
            #[cfg(test)]
            lease_acquire_hook: std::sync::Mutex::new(None),
            #[cfg(test)]
            open_race_hook: std::sync::Mutex::new(None),
            #[cfg(test)]
            release_race_hook: std::sync::Mutex::new(None),
            lease_owner_prefix,
            local_cache: None,
        }
    }

    /// P0-11: install the disk-backed local chunk cache. Called from fuse
    /// main.rs after building the filesystem when `local_cache_dir` is set.
    pub fn set_local_cache(
        &mut self,
        cache: std::sync::Arc<crate::local_cache::LocalChunkCache>,
    ) {
        // Also wire the disk cache into the readahead engine so its
        // prefetched chunks (e.g. next-episode warm-up in folder mode)
        // mirror into persistent storage. Without this, the prefetch's
        // benefit dies the moment the in-memory ring evicts the entry.
        self.readahead.set_local_cache(cache.clone());
        self.local_cache = Some(cache);
    }

    /// CF-5 — cheap clonable handle to the readahead cache, captured before
    /// the filesystem is moved into the fuse adapter so the memory-pressure
    /// ladder task can shrink/clear the prefetch cache under RSS pressure.
    pub fn readahead_controller(&self) -> crate::readahead::ReadAheadCacheController {
        self.readahead.cache_controller()
    }

    // -----------------------------------------------------------------------
    // Filesystem operations
    // -----------------------------------------------------------------------

    /// Stat a file — look up its attributes.
    ///
    /// First checks the metadata cache, then falls back to the manager.
    #[instrument(skip(self), fields(path = %path))]
    pub async fn lookup(&self, path: &str) -> Result<FileAttr> {
        // The manager has no metadata entry for "/" — files are stored at
        // "/foo", "/bar", etc. Return a synthetic directory attribute for the
        // root so getattr(ino=1) succeeds. Without this, every `ls`/`stat` on
        // the mount returns ENOENT even though writes through paths like
        // "/mnt/dtfs/foo" still succeed. (Fix for the ls/stat regression
        // surfaced after the F-001..F-016 rebuild.)
        if path == "/" {
            // F-023: return SystemTime::now() as mtime so the kernel
            // treats the root directory as freshly modified after every
            // lookup. Combined with a sub-second ENTRY_TTL this prevents
            // the kernel from serving stale getdents() out of its dcache
            // immediately after a bulk file-creation loop.
            let now = SystemTime::now();
            return Ok(FileAttr {
                size: 4096,
                is_directory: true,
                is_symlink: false,
                created_at: now,
                modified_at: now,
            });
        }

        // F-029: a local writer's end of file wins over the manager's (which
        // misses buffered bytes, and predates a commit or truncate the fetch
        // overlapped). Without one it can trust: the buffered end read BEFORE
        // the cache/fetch, so a commit retiring meanwhile is in one of them.
        let buffered = self.write_eof(path);
        let size = |manager: u64| self.writer_eof(path).unwrap_or(manager.max(buffered.unwrap_or(0)));

        // Try the metadata cache first.
        if let Some(cached) = self.get_cached_metadata(path) {
            let mut attr = file_attr_from_locations(&cached);
            attr.size = size(attr.size);
            return Ok(attr);
        }

        // Fetch from the manager.
        let fetch = self.commit_tracker.begin_fetch(path);
        let locations = self.fetch_file_attrs(path).await?;
        let mut attr = file_attr_from_locations(&locations);
        attr.size = size(attr.size);
        if let Some(l) = gated_snapshot(Arc::new(locations), fetch.may_install()) {
            self.cache_metadata(path, l);
        }
        Ok(attr)
    }

    /// List directory entries.
    #[instrument(skip(self), fields(path = %path))]
    pub async fn readdir(&self, path: &str) -> Result<Vec<DirEntry>> {
        let response = self
            .client
            .list_directory(path)
            .await
            .with_context(|| format!("readdir failed for {path}"))?;

        let proto_entries = response.entries;
        let count = proto_entries.len();

        // NB: the manager's ListDirectory handler populates `created_at` /
        // `modified_at` with FileMetadata's millisecond values (despite the
        // proto field names not having `_ms`). Convert as milliseconds so ls
        // doesn't show year 58344. (Aligned with F-014's _ms convention.)
        let entries = proto_entries
            .into_iter()
            .map(|e| {
                DirEntry {
                    name: e.name,
                    size: e.size,
                    is_directory: e.is_directory,
                    is_symlink: e.is_symlink,
                    created_at: system_time_from_epoch_ms(e.created_at),
                    modified_at: system_time_from_epoch_ms(e.modified_at),
                }
            })
            .collect();

        debug!(path, count, "readdir complete");
        Ok(entries)
    }

    /// Mark `fh` untracked when the opening process is in `untracked_read_processes`.
    /// The request pid is the calling thread id: both the thread's `comm` and the
    /// process's (`Tgid` from `/proc/<pid>/status`) are matched. Unreadable /proc
    /// entries (process gone, no /proc) leave the fh tracked.
    pub fn mark_untracked_by_pid(&self, fh: u64, pid: u32) {
        let list = &self.config.client.untracked_read_processes;
        if list.is_empty() {
            return;
        }
        let comm_of = |p: u32| std::fs::read_to_string(format!("/proc/{p}/comm")).ok();
        let proc_comm = std::fs::read_to_string(format!("/proc/{pid}/status"))
            .ok()
            .and_then(|s| tgid_from_status(&s))
            .filter(|t| *t != pid)
            .and_then(comm_of);
        let Some(comm) = [comm_of(pid), proc_comm].into_iter().flatten().find(|c| comm_matches(c, list)) else {
            return;
        };
        {
            if let Some(mut f) = self.open_files.get_mut(&fh) {
                f.untracked = true;
            }
            debug!(fh, pid, comm = comm.trim(), "open by an untracked read process");
        }
    }

    /// Open a file and return a file handle; `append` = opened with `O_APPEND`:
    /// pre-seeds the tail chunk the first write will extend. Where a write
    /// lands is decided per WRITE (`write_at`).
    #[instrument(skip(self), fields(path = %path, ?flags))]
    pub async fn open_with_append(
        &self,
        path: &str,
        flags: OpenFlags,
        append: bool,
    ) -> Result<u64> {
        // Fetch (or refresh) file locations from the manager.
        let mut fetch = self.commit_tracker.begin_fetch(path);
        // knfsd opens a file per NFS COMMIT: a writable reopen of a path with
        // an open leased writer takes its lease and snapshot, no manager RPC.
        let reused = if flags.is_writable() { self.shared_writer(path) } else { None };
        let mut locations = match &reused {
            Some((_, _, _, l)) => l.clone(),
            None => Arc::new(self.fetch_file_locations(path).await?),
        };
        let chunk_size = self.resolve_chunk_size(&locations);

        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);

        // P0-1: for writable opens, acquire the single-writer lease BEFORE
        // inserting the OpenFile entry, so a busy condition leaves no
        // dangling fh. A returned LeaseBusy error surfaces as EBUSY to the
        // caller via the fuse adapter's downcast.
        if flags.is_writable() {
            if let Err(msg) =
                check_chunk_size_matches(locations.chunk_size, self.write_buffer.chunk_size())
            {
                tracing::error!(path, error = %msg, "refusing writable open");
                bail!(msg);
            }
        }
        // Owner whose lease this handle shares (reuse or same-owner fetch).
        let mut lent_owner: Option<String> = reused.as_ref().map(|r| r.0.clone());
        let (lease_id, lease_deadline, lease_owner_id) = if let Some((o, id, dl, _)) = &reused {
            debug!(path, owner = %o, "writable reopen shares the open writer's lease and snapshot");
            (Some(id.clone()), *dl, Some(o.clone()))
        } else if flags.is_writable() {
            // Bug X — append the client's DC as a 4th field. Existing
            // parsers (starts_with("host:"), split(':').next()) ignore
            // trailing fields, so this is backward-compatible. The
            // manager API uses the DC to render the right location for
            // this client in the topology view.
            let owner_id = if let Some(o) = shared_lease_owner(&self.open_lease_owners(), path) {
                lent_owner = Some(o.clone());
                o
            } else if self.client_location.datacenter.is_empty() {
                format!("{}{}", self.lease_owner_prefix, fh)
            } else {
                format!(
                    "{}{}:{}",
                    self.lease_owner_prefix, fh, self.client_location.datacenter
                )
            };
            let sent = Instant::now();
            let resp = self
                .client
                .acquire_write_lease(path, &owner_id, WRITE_LEASE_MS)
                .await
                .with_context(|| format!("acquire_write_lease({path})"))?;
            if !resp.granted {
                return Err(anyhow::Error::new(LeaseBusy {
                    path: path.to_string(),
                    conflict_owner: resp.conflict_owner,
                    expires_at_ms: resp.conflict_expires_at_ms,
                }));
            }
            (
                Some(resp.lease_id),
                Some(lease_deadline_from(sent)),
                Some(owner_id),
            )
        } else {
            (None, None, None)
        };

        // A writer seeds from this snapshot (O_APPEND tail below, write()'s
        // RMW): the pre-lease fetch can predate the previous writer's last
        // commit, so re-fetch after the grant through the guarded path. On
        // failure skip the open-time seed; the handle then stays stale (or
        // the fetch below is still current) and write() re-fetches guarded.
        // A reused snapshot is the lease holder's own, kept current by merges.
        let mut seed_ok = reused.is_none() || fetch.may_install();
        if flags.is_writable() && reused.is_none() && !seed_snapshot_usable(false, fetch.may_install()) {
            match self.quiet_fetch(path).await {
                Ok((l, f)) => {
                    locations = l;
                    fetch = f;
                }
                Err(e) => {
                    warn!(path, error = %e, "post-lease locations fetch failed; open-time seed skipped");
                    seed_ok = false;
                }
            }
        }

        // F-021 / CR-1-2 (FUSE-7): when opened with O_APPEND, pre-seed the
        // write buffer with the file's existing tail chunk so the
        // subsequent write(s) extend it instead of replacing the chunk
        // wholesale. Without this, the next flush emits a chunk segment
        // containing ONLY the appended bytes, which silently truncates the
        // file at the append offset. Runs AFTER the write lease is
        // acquired, so a losing racer never seeds a buffer it will not be
        // allowed to write through; resolves the tail chunk by its real
        // index (`chunk_at(max index)`), never by array position, since the
        // manager's array is dense while the file's index space may be
        // sparse (REV-2-1).
        // Sole writer only: with another writable handle open (a reused
        // snapshot or not) the tail chunk may be buffered or in a background
        // batch (no path_guard / bg wait here; a stale partial seed would
        // truncate it at commit). write()'s RMW seeds it under the guard.
        let sole_writer = reused.is_none() && !self.has_writable_handle(path);
        if append && flags.is_writable() && seed_ok && sole_writer {
            let max_idx = locations
                .chunk_count()
                .checked_sub(1)
                .filter(|&i| self.write_buffer.chunk_needs_seed(path, i as u32));
            if let Some(last_idx) = max_idx {
                match self
                    .read_seed_bytes(path, &locations, last_idx, chunk_size, locations.total_size)
                    .await
                {
                    Ok(Some(existing)) => {
                        self.write_buffer.seed_chunk(path, last_idx as u32, &existing);
                        debug!(
                            path,
                            last_idx,
                            len = existing.len(),
                            "O_APPEND: pre-seeded tail chunk into write buffer"
                        );
                    }
                    Ok(None) => {}
                    Err(e) => {
                        warn!(
                            path,
                            error = %e,
                            "O_APPEND: failed to pre-seed tail chunk; append may truncate"
                        );
                    }
                }
            }
        }

        #[cfg(test)]
        if let Some(hook) = self.open_race_hook.lock().unwrap().take() {
            hook(self);
        }
        self.open_files.insert(
            fh,
            OpenFile {
                path: path.to_string(),
                flags,
                locations: Some(locations.clone()),
                chunk_size,
                lease_id,
                lease_deadline,
                lease_owner_id,
                committed_any: committed_any_on_open(false),
                last_read_chunk: None,
                viewer_transition_seen: false,
                bytes_read_on_fh: 0,
                holes_confirmed: None,
                eof_refetch_at: None,
                write_error: None,
                failed_chunks: Vec::new(),
                close_seen: false,
                untracked: false,
            },
        );
        self.inherit_bg_failure(fh);

        // Checked after the insert: a commit starting later sees this handle
        // in its merge loop; one that overlapped the fetch changed the
        // generation, so the snapshot may miss its chunk (lazy refetch).
        // A reused snapshot was not fetched: never cached, stale if a commit
        // was in flight at the copy (it may merge into the lender before
        // this insert) or started/ended since.
        if reused.is_some() {
            if !fetch.may_install() {
                self.invalidate_fh_locations(fh);
            }
        } else {
            match gated_snapshot(locations, fetch.may_install()) {
                Some(l) => self.cache_metadata(path, l),
                None => self.invalidate_fh_locations(fh),
            }
        }

        // The lender may have closed between the copy/acquire and the
        // insert: its release saw no other owner and released the lease
        // (the same id a same-owner acquire got). Re-acquire then.
        if let Some(owner) = &lent_owner {
            self.reacquire_if_lender_gone(fh, path, owner).await?;
        }

        debug!(path, fh, append, "file opened");
        Ok(fh)
    }

    /// Read data from an open file at the given offset.
    ///
    /// Translates the byte offset+size into chunk reads, fetching data from
    /// the nearest available data node. Uses the read-ahead cache when
    /// available.
    #[instrument(skip(self), fields(fh, offset, size))]
    pub async fn read(&self, fh: u64, offset: u64, size: u32) -> Result<Bytes> {
        // #133: a commit merges into the handles before it drops its overlay,
        // so if the handle's snapshot changed during a pass, that pass may
        // have missed the committed bytes in both. Repeat it (bounded).
        let mut pass = 1;
        let mut refetched = false;
        loop {
            let (bytes, used) = match self.read_pass(fh, offset, size).await {
                Ok(v) => v,
                Err(e) => {
                    // #124: a snapshot taken while a replica was down lists
                    // only the others; once per snapshot, re-fetch (lists
                    // the live replicas) and retry before failing.
                    let Some(path) = self.open_files.get(&fh).and_then(|f| {
                        let refreshed = f.holes_confirmed.as_ref().is_some_and(|w| {
                            f.locations.as_ref().is_some_and(|l| w.ptr_eq(&Arc::downgrade(l)))
                        });
                        (!refreshed && !refetched).then(|| f.path.clone())
                    }) else {
                        return Err(e);
                    };
                    refetched = true;
                    warn!(path = %path, error = %format!("{e:#}"), "read failed on the handle's snapshot; re-fetching locations once");
                    let Ok(fresh) = self.refetch_locations(&path).await else {
                        return Err(e);
                    };
                    if let Some(mut f) = self.open_files.get_mut(&fh) {
                        f.holes_confirmed = Some(Arc::downgrade(&fresh));
                    }
                    continue;
                }
            };
            let changed = self.open_files.get(&fh).is_some_and(|f| {
                !f.locations.as_ref().is_some_and(|l| Arc::ptr_eq(l, &used))
            });
            if !changed || pass >= READ_SNAPSHOT_TRIES {
                return Ok(bytes);
            }
            debug!(fh, offset, pass, "handle snapshot changed during read; reading again");
            pass += 1;
        }
    }

    /// Fill on read: copy a viewer's verified chunk bytes to the snapshot's
    /// fill target when no replica is in this client's DC, then register the
    /// copy (`CommitCacheFill`). Background, bounded, dropped when full; never
    /// awaited on the read path. A refused commit leaves an orphan for the reaper.
    fn maybe_fill_on_read(&self, locations: &FileLocations, chunk: &ChunkInfo, chunk_index: u64, path: &str, bytes: &Bytes, viewer: bool) {
        let dc = &self.client_location.datacenter;
        let any_in_dc = chunk.node_addresses.iter().any(|a| {
            self.known_locations
                .get(a)
                .is_some_and(|l| l.datacenter.eq_ignore_ascii_case(dc))
        });
        // Check and mark under one lock so two readers of a chunk fill it once.
        let wanted = {
            let mut recent = self.recently_filled.lock();
            let w = fill_wanted(viewer, locations.fill.is_some() && !dc.is_empty(), any_in_dc, recent.contains(&chunk.chunk_id));
            if w {
                recent.insert(&chunk.chunk_id, RECENTLY_FILLED_MAX);
            }
            w
        };
        if !wanted {
            return;
        }
        let Some(target) = locations.fill.clone() else { return };
        let client = self.client.clone();
        let (chunk_id, volume_id, path, client_dc, bytes) =
            (chunk.chunk_id.clone(), locations.volume_id.clone(), path.to_string(), dc.clone(), bytes.clone());
        let len = bytes.len() as u64;
        let queued = self.cache_fills.enqueue(&chunk.chunk_id, len, Box::pin(async move {
            let now = || SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).map_or(0, |d| d.as_secs());
            crate::metrics::fm().fill_issued.inc();
            let put = match client.write_chunk_bytes(&target.addr, &chunk_id, &volume_id, &target.tier, bytes).await {
                Ok(p) => p,
                Err(e) => {
                    if fill_warn_due(&FILL_PUT_WARNED, now()) {
                        warn!(chunk_id = %chunk_id, node = %target.addr, error = %format!("{e:#}"), "cache fill put failed (further failures this minute at debug)");
                    } else {
                        debug!(chunk_id = %chunk_id, node = %target.addr, error = %format!("{e:#}"), "cache fill put failed");
                    }
                    crate::metrics::fm().fill_failed.inc();
                    return false;
                }
            };
            let req = dtfs_proto::dtfs::manager::CommitCacheFillRequest {
                path,
                chunk_index,
                chunk_id: chunk_id.clone(),
                node_id: target.node_id,
                disk_id: put.disk_id,
                client_dc,
            };
            match client.commit_cache_fill(req).await {
                Ok(()) => {
                    debug!(chunk_id = %chunk_id, node = %target.addr, "cache fill registered");
                    return true;
                }
                Err(e) if fill_warn_due(&FILL_COMMIT_WARNED, now()) => {
                    warn!(chunk_id = %chunk_id, node = %target.addr, error = %format!("{e:#}"), "cache fill commit failed (further failures this minute at debug)")
                }
                Err(e) => debug!(chunk_id = %chunk_id, node = %target.addr, error = %format!("{e:#}"), "cache fill commit failed"),
            }
            crate::metrics::fm().fill_failed.inc();
            false
        }));
        if !queued {
            debug!(chunk_id = %chunk.chunk_id, "cache fill skipped, queue full");
        }
    }

    /// One read() pass; returns the bytes and the snapshot it read from.
    async fn read_pass(&self, fh: u64, offset: u64, size: u32) -> Result<(Bytes, Arc<FileLocations>)> {
        // CO-3-12: clone everything the chunk loop needs out of the DashMap
        // entry, then DROP the guard before the per-chunk network loop. A
        // stalled chunk fetch must not hold the open_files entry guard, or it
        // serializes / deadlocks concurrent opens of the same file. Mirrors
        // the write()/flush() idiom.
        let (cached, chunk_size, file_path, untracked) = {
            let file = self
                .open_files
                .get(&fh)
                .context("invalid file handle")?;
            (file.locations.clone(), file.chunk_size, file.path.clone(), file.untracked)
        }; // guard dropped here, before the await loop below
        // `None` = a post-commit refresh failed and marked the snapshot stale.
        let locations = match cached {
            Some(l) => l,
            None => self.refetch_locations(&file_path).await?,
        };

        // F-029: effective file size = max(persisted size, buffered logical
        // size). Without this, every read of bytes that have only been
        // *buffered* (not yet flushed to a chunk) returns Bytes::new() and
        // SQLite / any DB engine sees an empty database after `CREATE TABLE`.
        // Includes drained segments whose commit is still in flight.
        let buffered_eof = self.write_buffer.visible_size(&file_path).unwrap_or(0);
        let file_size = locations.total_size.max(buffered_eof);
        if offset >= file_size {
            // #124: another client may have grown the file since this
            // read-only handle's snapshot. Re-fetch (rate-limited); the new
            // snapshot makes read() run another pass. Not with a local
            // writer: its commits merge into the handles, and the guarded
            // fetch would wait for its batches to go quiet.
            let local_writer = self.has_writable_handle(&file_path);
            let due = !local_writer && self.open_files.get_mut(&fh).is_some_and(|mut f| {
                let now = Instant::now();
                let due = eof_refresh_due(f.eof_refetch_at, now);
                if due {
                    f.eof_refetch_at = Some(now);
                }
                due
            });
            if due {
                if let Err(e) = self.refetch_locations(&file_path).await {
                    debug!(path = %file_path, error = %format!("{e:#}"), "EOF refresh failed; serving EOF");
                }
            }
            return Ok((Bytes::new(), locations));
        }
        let actual_size = effective_read_len(file_size, offset, size);

        // CR2-8-3 (FUSE-11) — accumulate this fh's cumulative consumption
        // and combine it with whether readahead is actively prefetching to
        // decide the disk-cache viewer/scanner hint for every chunk this
        // call touches. No `.await` between the DashMap lookup and the
        // update (CO-3-12).
        let mut report_scanner = true;
        let is_viewer = {
            match self.open_files.get_mut(&fh) {
                Some(mut of) => {
                    report_scanner = report_as_scanner(of.bytes_read_on_fh);
                    of.bytes_read_on_fh =
                        of.bytes_read_on_fh.saturating_add(actual_size as u64);
                    is_viewer_read(of.bytes_read_on_fh, self.readahead.is_active())
                }
                // fh closed concurrently mid-read — be conservative and
                // treat it as a scanner (never touch atime).
                None => false,
            }
        };

        // Determine which chunks we need to read.
        let start_chunk = (offset / chunk_size) as usize;
        let end_offset = offset + actual_size as u64;
        let end_chunk = ((end_offset + chunk_size - 1) / chunk_size) as usize;

        // REV-2-1 — the buffer is pre-zeroed and each chunk is copied to its
        // OWN offset within the read, not appended. A sparse file may have a
        // hole in the middle of the requested range; appending would slide
        // every later chunk's bytes down into the hole.
        let mut result = vec![0u8; actual_size as usize];

        // REV-2-3 — readahead needs each chunk's REAL index (the manager's
        // array is dense, the index space may be sparse — REV-2-1) plus a
        // candidate list in the same order the foreground read uses. Both are
        // built lazily at the cache-miss point below: `chunk_locs` is only
        // consumed there, and `read_candidates` sorts per chunk, so building
        // it for every chunk of the file on every 128 KB read would be pure
        // waste on the (common) cache-hit path.
        // Safety net: an entry missing below the snapshot's size may be a
        // chunk the snapshot missed rather than a hole. One guarded re-fetch
        // per snapshot before serving zeros; its own gaps are confirmed holes.
        let confirmed = self.open_files.get(&fh).is_some_and(|f| {
            f.holes_confirmed
                .as_ref()
                .is_some_and(|w| w.ptr_eq(&Arc::downgrade(&locations)))
        });
        let gap = (start_chunk..end_chunk).any(|i| {
            gap_needs_refetch(
                locations.chunk_at(i as u64).is_none(),
                i as u64,
                locations.total_size,
                chunk_size,
                confirmed,
            )
        });
        let locations = if gap {
            debug!(path = %file_path, "chunk entry missing below EOF; re-fetching before serving zeros");
            let fresh = self.refetch_locations(&file_path).await?;
            if let Some(mut f) = self.open_files.get_mut(&fh) {
                f.holes_confirmed = Some(Arc::downgrade(&fresh));
            }
            fresh
        } else {
            locations
        };

        let total_chunks = locations.chunk_count() as u32;

        for chunk_idx in start_chunk..end_chunk {
            // REV-2-1 — resolve by chunk index, never by array position. The
            // manager's array is dense while the file's index space may be
            // sparse, so positional lookup served a different chunk's bytes.
            let Some(chunk) = locations.chunk_at(chunk_idx as u64) else {
                // A genuine hole. Sparse regions read as zeros: `result` is
                // resized to `actual_size` below, so skipping leaves this
                // chunk's span zero-filled rather than shifting a later
                // chunk's bytes into it.
                debug!(
                    path = %file_path,
                    chunk_idx,
                    "REV-2-1: no chunk entry for this index; serving zeros for the hole"
                );
                continue;
            };
            if chunk.node_addresses.is_empty() {
                bail!("no data nodes available for chunk {}", chunk.chunk_id);
            }

            // P0-2 + U4: build the candidate list with the U4-preferred
            // replica first (read_location_priority -> distance -> warm tie-
            // break), then distance-ordered fallback. Try each on failure
            // until one succeeds. Single-replica clusters and single-address
            // chunks degenerate to one attempt.
            let candidates = self.read_candidates(chunk);

            // CR-6-6 (FUSE-8/FUSE-10): decide (and record) whether this is
            // a genuinely new chunk index for THIS fh, before touching any
            // cache. Gates the cache-hit notify dedup below and the
            // prefetch-window advance after chunk_data is resolved.
            let (is_new_chunk_for_fh, fill_prev, ra_forward) = match self.open_files.get_mut(&fh) {
                Some(mut of) => {
                    let is_new = should_notify(of.last_read_chunk, chunk_idx as u32);
                    let ra_forward = forward_transition(of.last_read_chunk, chunk_idx as u32);
                    let viewer_transition = is_new && !report_scanner && !untracked;
                    let fill_prev = prev_chunk_to_fill(
                        viewer_transition,
                        !of.viewer_transition_seen,
                        of.last_read_chunk,
                        chunk_idx as u32,
                    );
                    of.viewer_transition_seen |= viewer_transition;
                    of.last_read_chunk = Some(chunk_idx as u32);
                    (is_new, fill_prev, ra_forward)
                }
                // fh closed concurrently mid-read — be conservative.
                None => (true, None, true),
            };

            // Try read-ahead in-memory cache first: any candidate's cache
            // key works because chunks are content-addressed by chunk_id.
            let mut chunk_data: Option<bytes::Bytes> = None;
            let mut cache_hit_notify_addr: Option<String> = None;
            // Hit-bytes counter of the layer that served, added after the copy.
            let mut hit_bytes = None;
            for cand in &candidates {
                if let Some(cached) = self.readahead.get_cached(cand, &chunk.chunk_id) {
                    debug!(chunk_id = %chunk.chunk_id, node = %cand, "readahead cache hit");
                    let m = crate::metrics::fm();
                    m.cache_hit_mem.inc();
                    hit_bytes = Some(&m.cache_hit_mem_bytes);
                    if ra_forward {
                        m.ra_hits.inc();
                    }
                    chunk_data = Some(cached);
                    // Bug AV (AV-4-1c) — notify the data-node so its
                    // per-DC counter reflects this read even though we
                    // didn't traverse the network. Without this the
                    // tiering engine never sees the demand that drives
                    // cache promotion.
                    cache_hit_notify_addr = Some(cand.clone());
                    break;
                }
            }

            // P0-11: fall through to the disk-backed local cache. This
            // survives FUSE restarts and is governed by `max_age_days` for
            // per-DC retention policies (the warm DC keeps only files
            // accessed in the last 90 days).
            if chunk_data.is_none() {
                if let Some(lc) = &self.local_cache {
                    // CR2-8-3 (FUSE-11) — `is_viewer` reflects cumulative
                    // consumption on this fh (plus active readahead), not
                    // this single kernel call's ~128 KB length, so the
                    // cache can actually distinguish viewer reads (refresh
                    // atime) from scanner reads (preserve last-viewer
                    // atime for LRU).
                    if let Some(cached) =
                        lc.get_with_hint(&chunk.chunk_id, is_viewer).await
                    {
                        debug!(chunk_id = %chunk.chunk_id, "local-disk cache hit");
                        let m = crate::metrics::fm();
                        m.cache_hit_disk.inc();
                        hit_bytes = Some(&m.cache_hit_disk_bytes);
                        promote_disk_hit(&self.readahead, &candidates, &chunk.chunk_id, &cached);
                        chunk_data = Some(cached);
                        // AV-4-1c — pick any candidate (the disk cache
                        // is content-addressed; the bytes are
                        // identical regardless of which node we
                        // notify). First candidate is the nearest
                        // healthy replica per `read_candidates`.
                        if cache_hit_notify_addr.is_none() {
                            cache_hit_notify_addr =
                                candidates.first().cloned();
                        }
                    }
                }
            }

            // WI-05 (Step 4) + B2 — a chunk already ON THE WIRE as a
            // prefetch is JOINED, not duplicated. Only the FIRST candidate
            // is tried: prefetch targets `read_candidates`' head (REV-2-3),
            // the same replica this read would pick, so no other key can
            // hold a pending entry for this chunk — and trying only one
            // candidate keeps the worst case at exactly one
            // `readahead::PREFETCH_JOIN_TIMEOUT` per chunk. `join_pending`
            // returns `None` immediately for a queued-but-not-started
            // prefetch, and after 2s for a stalled one, so the
            // unconditional fall-through below always runs the ordinary
            // candidate loop (P0-2 replica fallback stays reachable) well
            // inside case 69's `ELAPSED <= TMO*3` budget.
            if chunk_data.is_none() {
                if let Some(cand) = candidates.first() {
                    if let Some(joined) = self
                        .readahead
                        .join_pending(cand, &chunk.chunk_id, crate::readahead::PREFETCH_JOIN_TIMEOUT)
                        .await
                    {
                        debug!(
                            chunk_id = %chunk.chunk_id,
                            node = %cand,
                            "readahead prefetch join hit"
                        );
                        crate::metrics::fm().ra_join.inc();
                        if ra_forward {
                            crate::metrics::fm().ra_joins.inc();
                        }
                        chunk_data = Some(joined);
                        if cache_hit_notify_addr.is_none() {
                            cache_hit_notify_addr = Some(cand.clone());
                        }
                    }
                }
            }

            // Bug AV (AV-4-1c) — fire-and-forget notification so the
            // data-node's per-DC counter sees this read. The actual
            // I/O completed via the cache; the RPC is purely metrics.
            // Errors are logged but never propagated (a missed
            // metrics ping is acceptable; an aborted user read is
            // not).
            //
            // CR-6-6 (FUSE-8): only on a genuine chunk-index transition
            // for this fh — a 4 MB chunk read in 128 KB kernel pieces
            // used to fire ~32 of these RPCs per chunk. Also bounded by
            // a semaphore: a permit-less notify is simply skipped (a
            // missed metrics ping is acceptable, unlike a stalled read).
            if cache_hit_notify_wanted(is_new_chunk_for_fh, untracked) {
                if let Some(notify_addr) = cache_hit_notify_addr.clone() {
                    match self.cache_hit_notify_permits.clone().try_acquire_owned() {
                        Ok(permit) => {
                            let client = self.client.clone();
                            let chunk_id_clone = chunk.chunk_id.clone();
                            tokio::spawn(async move {
                                let _permit = permit;
                                if let Err(e) = client
                                    .record_cache_hit(&notify_addr, &chunk_id_clone, report_scanner)
                                    .await
                                {
                                    debug!(
                                        chunk_id = %chunk_id_clone,
                                        node = %notify_addr,
                                        error = %e,
                                        "record_cache_hit notify failed (non-fatal)"
                                    );
                                }
                            });
                        }
                        Err(_) => {
                            debug!(
                                chunk_id = %chunk.chunk_id,
                                "CR-6-6: cache-hit notify skipped, no permit available"
                            );
                        }
                    }
                }
            }

            let chunk_data = if let Some(d) = chunk_data {
                d
            } else {
                // Cache miss: fetch from data node, falling back through
                // candidates on transport / not-found errors.
                //
                // CR-6-6 (FUSE-9): single-flight this chunk_id so
                // concurrent kernel reads racing into the same cold chunk
                // (content-addressed, so any candidate is interchangeable)
                // fetch it exactly once, not N times over the (possibly
                // 40 Mbps) link.
                crate::metrics::fm().cache_miss.inc();
                if ra_forward {
                    crate::metrics::fm().ra_misses.inc();
                }
                let replicas = chunk.replicas_with_tiers();
                match claim_foreground_fetch(&self.foreground_inflight, &chunk.chunk_id) {
                    ForegroundFetchClaim::Waiter(mut rx) => {
                        let joined = if rx.changed().await.is_ok() {
                            rx.borrow().clone()
                        } else {
                            None
                        };
                        match joined {
                            Some(d) => {
                                debug!(
                                    chunk_id = %chunk.chunk_id,
                                    "foreground fetch single-flight join hit"
                                );
                                crate::metrics::fm().sf_fg_join.inc();
                                d
                            }
                            None => {
                                crate::metrics::fm().sf_fg_owner_failed.inc();
                                // Owner's fetch failed (or its entry was
                                // dropped before publishing a result) —
                                // fetch it ourselves rather than failing
                                // this read outright.
                                let (_, d) = self
                                    .fetch_chunk_from_candidates(&candidates, &replicas, &chunk.chunk_id, !untracked, report_scanner)
                                    .await?;
                                d
                            }
                        }
                    }
                    ForegroundFetchClaim::Owner(tx) => {
                        // A prefetch of this chunk still queued for a slot
                        // would fetch the same bytes again once it runs.
                        if cancel_owner_prefetch(&self.readahead, &candidates, &chunk.chunk_id) {
                            debug!(chunk_id = %chunk.chunk_id, "cancelled queued prefetch of a foreground-fetched chunk");
                        }
                        let fetch_result = self
                            .fetch_chunk_from_candidates(&candidates, &replicas, &chunk.chunk_id, !untracked, report_scanner)
                            .await;
                        let (node_addr, data) = match fetch_result {
                            Ok(v) => v,
                            Err(e) => {
                                complete_foreground_fetch(
                                    &self.foreground_inflight,
                                    &chunk.chunk_id,
                                    tx,
                                    None,
                                );
                                return Err(e);
                            }
                        };
                        complete_foreground_fetch(
                            &self.foreground_inflight,
                            &chunk.chunk_id,
                            tx,
                            Some(data.clone()),
                        );
                        debug!(
                            chunk_id = %chunk.chunk_id,
                            node = %node_addr,
                            size = data.len(),
                            "chunk fetch complete (foreground miss)"
                        );

                        // CRITICAL: store the just-fetched chunk in the cache so
                        // subsequent FUSE reads (which arrive in 128 KB pieces
                        // for a 128 MB chunk = ~1024 reads per chunk) hit the
                        // cache instead of re-issuing the full fetch. Without
                        // this the readahead cache only ever contained chunks
                        // fetched by `on_chunk_read` prefetch, and cold reads
                        // ran at ~1.2 MB/s because every kernel page read
                        // triggered a fresh 128 MB chunk fetch.
                        self.readahead
                            .insert_cached(&node_addr, &chunk.chunk_id, data.clone());

                        // P0-11: also write to the disk cache so the chunk
                        // survives readahead-cache eviction + FUSE restarts.
                        // Off the foreground path, bounded; a dropped or torn
                        // put is just a later miss (entries verify on read).
                        if let Some(lc) = self.local_cache.clone() {
                            let (id, bytes) = (chunk.chunk_id.clone(), data.clone());
                            let spawned = spawn_bounded(&self.cache_put_permits, async move {
                                if let Err(e) = lc.put(&id, &bytes).await {
                                    tracing::warn!(
                                        chunk_id = %id,
                                        error = %e,
                                        "local disk cache put failed"
                                    );
                                }
                            });
                            if !spawned {
                                debug!(chunk_id = %chunk.chunk_id, "local disk cache put skipped, bound full");
                            }
                        }

                        // FUSE-5 — the former "migration trigger" fired one
                        // full `AllocateChunks` RPC per cross-DC miss and
                        // discarded the reply; the manager rebuilt its
                        // placement ring per call and nothing was ever
                        // migrated. Demand reaches the tiering engine through
                        // the data node's per-DC read counters and
                        // `RecordCacheHit` instead. Removed.

                        data
                    }
                }
            };

            // CR-6-6 (FUSE-10): advance the prefetch window on every
            // genuine chunk-index transition for this fh, whether this
            // chunk was a hit or a miss — previously this only fired on a
            // miss, so a synchronous foreground fetch (~0.8s at 40 Mbps)
            // sat between two runs of already-prefetched chunks instead
            // of a continuously sliding window, stalling playback every
            // `prefetch_chunks+1` chunks. `pending`/cache dedup inside
            // `on_chunk_read` is unchanged.
            if is_new_chunk_for_fh {
                // REV-2-3 — label each entry with its real index and
                // pre-order its replicas with `read_candidates`, so the
                // prefetch hits the same replica the foreground read
                // would pick and caches under the key that read looks up.
                // Only the prefetch window is built: on_chunk_read looks at
                // no chunk beyond chunk_idx + prefetch_chunks.
                let window = self.readahead.prefetch_window();
                // Exactly `in_prefetch_window`: chunk_idx+1 ..= chunk_idx+window.
                let first = chunk_idx as u64 + 1;
                let chunk_locs: Vec<(u64, String, Vec<String>)> = locations
                    .chunks_in(first, chunk_idx as u64 + window as u64)
                    .map(|(idx, c)| (idx, c.chunk_id.clone(), self.read_candidates(c)))
                    .collect();
                self.readahead.on_chunk_read_as(
                    &file_path,
                    chunk_idx as u32,
                    total_chunks,
                    &chunk_locs,
                    !untracked,
                );
                self.maybe_fill_on_read(&locations, chunk, chunk_idx as u64, &file_path, &chunk_data, !report_scanner && !untracked);
                // The chunk read before this fh's first viewer transition was
                // a scanner transition: fill it now if its bytes are in memory.
                if let Some((p, prev_chunk)) = fill_prev.and_then(|p| locations.chunk_at(p as u64).map(|c| (p, c))) {
                    if let Some(b) = cached_bytes(&self.readahead, &self.read_candidates(prev_chunk), &prev_chunk.chunk_id) {
                        self.maybe_fill_on_read(&locations, prev_chunk, p as u64, &file_path, &b, true);
                    }
                }
            }

            // Extract the relevant byte range from this chunk.
            let chunk_start_byte = chunk_idx as u64 * chunk_size;
            let slice_start = if offset > chunk_start_byte {
                (offset - chunk_start_byte) as usize
            } else {
                0
            };
            let slice_end = if end_offset < chunk_start_byte + chunk_size {
                (end_offset - chunk_start_byte) as usize
            } else {
                chunk_data.len()
            }
            .min(chunk_data.len());

            if slice_start < slice_end {
                // Destination is this chunk's position within the read, so a
                // skipped hole stays zero-filled instead of shifting bytes.
                let dest_start =
                    (chunk_start_byte + slice_start as u64).saturating_sub(offset) as usize;
                let dest_end = (dest_start + (slice_end - slice_start)).min(result.len());
                if dest_start < dest_end {
                    let take = dest_end - dest_start;
                    result[dest_start..dest_end]
                        .copy_from_slice(&chunk_data[slice_start..slice_start + take]);
                    if let Some(c) = hit_bytes {
                        c.add(take as u64);
                    }
                }
            }
        }

        // F-029: overlay any buffered (not-yet-flushed) writes for this
        // path on top of the cluster-fetched bytes. The buffer may also
        // extend beyond the cluster-known size, so first pad `result` up to
        // the read's actual_size so the overlay has somewhere to land.
        if (result.len() as u32) < actual_size {
            result.resize(actual_size as usize, 0);
        }
        #[cfg(test)]
        {
            let hook = self.read_race_hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook(self);
            }
        }
        let overlaid = self.write_buffer.overlay(&file_path, offset, &mut result);
        if overlaid > 0 {
            debug!(
                path = %file_path,
                offset,
                size = actual_size,
                overlaid,
                "overlaid buffered writes on read"
            );
        }

        Ok((Bytes::from(result), locations))
    }

    /// Buffer a write for an open file.
    ///
    /// Data is accumulated in the write buffer. Complete chunks are flushed
    /// to data nodes automatically. Returns the number of bytes written.
    /// `append` = this WRITE carries `O_APPEND`: it goes to the current end
    /// of file, whatever `offset` the kernel derived from its cached size.
    #[instrument(skip(self, data), fields(fh, offset, len = data.len()))]
    pub async fn write_at(self: &Arc<Self>, fh: u64, offset: u64, data: &[u8], append: bool) -> Result<u32> {
        let (path, guard) = self.fh_path_guard(fh).await;
        // A chunk of a background batch must not be re-seeded from the
        // pre-commit snapshot or later clobbered by its restore: wait for
        // the batches holding it (others keep uploading).
        if let Some(p) = path.as_deref() {
            self.wait_bg(|| !self.write_hits_bg_upload(p, offset, data.len())).await;
        }
        let res = self.write_inner(fh, offset, data, append).await;
        if let Some(p) = path {
            self.drop_path_guard(&p, guard);
        }
        res
    }

    #[cfg(test)]
    pub async fn write(self: &Arc<Self>, fh: u64, offset: u64, data: &[u8]) -> Result<u32> {
        self.write_at(fh, offset, data, false).await
    }

    async fn write_inner(self: &Arc<Self>, fh: u64, offset: u64, data: &[u8], append: bool) -> Result<u32> {
        let file = self
            .open_files
            .get(&fh)
            .context("invalid file handle")?;

        if file.flags == OpenFlags::ReadOnly {
            bail!("file opened read-only, cannot write");
        }

        let path = file.path.clone();
        let chunk_size = file.chunk_size;
        drop(file); // Release the lock before writing.
        #[cfg(test)]
        if let Some(hook) = self.write_race_hook.lock().unwrap().take() {
            hook(self);
        }
        // P0-1 follow-up: renew BEFORE any commit (top of write, before each
        // hole-fill drain and the final drain), not after: a long hole fill
        // or slow commit must not outlive the lease it runs under.
        self.renew_if_due(fh, &path).await?;
        // EOF (append offset, tail seed) and the seed snapshot, read only now
        // (a commit may have retired during the awaits above).
        let (eof_now, snapshot) = self.eof_after(fh, &path, self.write_eof(&path)).await?;
        let locations_snapshot = Some(snapshot);

        // A write buffer split at a different chunk size than the file's own
        // would silently corrupt it (reads use the file's chunk size).
        let file_chunk_size = locations_snapshot.as_ref().map(|l| l.chunk_size).unwrap_or(0);
        if let Err(msg) = check_chunk_size_matches(file_chunk_size, self.write_buffer.chunk_size())
        {
            tracing::error!(path = %path, error = %msg, "refusing write");
            bail!(msg);
        }

        let effective_offset = if append { eof_now } else { offset };

        // Read-modify-write for partial-chunk writes (F-021).
        //
        // If the existing chunk at the write's offset has earlier bytes that
        // we don't have in the local write buffer, the subsequent flush would
        // emit a partial chunk segment and the data node would *replace* the
        // whole chunk — silently dropping the earlier content (bash
        // `echo line1 > f; echo line2 >> f`).
        //
        // To prevent that, seed the buffer with the existing chunk content
        // for EVERY chunk this write touches (including index 0 — CR-1-2
        // drops the old `effective_offset > 0` gate, which left chunk 0
        // truncated on a header-patch write such as `dd conv=notrunc` or
        // `mkvpropedit`) that isn't already fully covered by buffered data.
        // A seed read failure is fatal (`?` -> EIO) rather than a warning:
        // continuing would let `write()` merge the caller's bytes into a
        // chunk buffer that still doesn't cover the whole chunk, which the
        // next flush would then commit as the chunk's complete (truncated)
        // content — silent data loss, not just a truncated append.
        // Chunks this write seeded that held no bytes before: on a failed cap
        // drain they hold nothing the caller was promised, so they are
        // dropped (else retried failing writes grow the buffer unbounded).
        // The hole tail seed is kept: hole zeros above it must keep masking
        // the stale bytes a shrink left in that chunk, and it is seeded once.
        let mut fresh_seeds: Vec<u32> = Vec::new();
        let mut tail_seed = None;
        if chunk_size > 0 && !data.is_empty() {
            let mut seed_list =
                chunks_needing_seed(&self.write_buffer, &path, chunk_size, effective_offset, data.len());
            // A write past EOF hole-fills the existing partial tail chunk
            // with zeros; it must be seeded first or the zero-padded tail
            // replaces its real bytes at commit.
            if let Some(t) = hole_tail_chunk(eof_now, effective_offset, chunk_size) {
                if !seed_list.contains(&t) && self.write_buffer.chunk_needs_seed(&path, t as u32) {
                    seed_list.insert(0, t);
                    tail_seed = Some(t);
                }
            }
            for chunk_idx in seed_list {
                // R2 (FUSE-7(c)) — skipping the seed is only safe when the
                // chunk genuinely isn't on the cluster yet; otherwise the
                // still-partial ChunkBuf is caught at commit time by
                // `segments_committable` (EIO, bytes kept for retry).
                let Some(loc) = &locations_snapshot else {
                    warn!(
                        path = %path,
                        chunk_idx,
                        "RMW: no cached locations snapshot; seed skipped, relying on the commit-time partial-segment guard"
                    );
                    continue;
                };
                // Seed bytes are clamped to the file's logical EOF, so stale
                // bytes left in a chunk by a shrinking truncate never come back.
                // A missing index (zeros) also counts the buffered end: the
                // skipped chunks of a sparse write lie above the cluster EOF.
                let seed_eof = if loc.chunk_at(chunk_idx).is_none() { eof_now } else { loc.total_size };
                if let Some(existing) = self
                    .read_seed_bytes(&path, loc, chunk_idx, chunk_size, seed_eof)
                    .await?
                {
                    if tail_seed != Some(chunk_idx) && !self.write_buffer.has_chunk(&path, chunk_idx as u32) {
                        fresh_seeds.push(chunk_idx as u32);
                    }
                    if loc.chunk_at(chunk_idx).is_none() {
                        // Zeros of a missing index were never written: gap.
                        self.write_buffer.seed_hole(&path, chunk_idx as u32, &existing);
                    } else {
                        self.write_buffer.seed_chunk(&path, chunk_idx as u32, &existing);
                    }
                    debug!(
                        path = %path,
                        chunk_idx,
                        len = existing.len(),
                        "RMW: seeded existing chunk before partial write"
                    );
                }
            }
        }

        // Sparse-file semantics (F-022): a write past the logical end
        // zero-fills only the edge chunks of the hole (`hole_fill_ranges`):
        // the old partial tail and the write's own chunk below the offset.
        // Chunk indices entirely inside the hole stay unbuffered and are
        // never uploaded: a missing index below EOF reads as zeros.
        // `write_eof` also counts a batch uploading in the background.
        // Re-read after the seed awaits (same order as above).
        let (logical_size, _) = self.eof_after(fh, &path, self.write_eof(&path)).await?;
        let fill = crate::writebuf::hole_fill_ranges(logical_size, effective_offset, chunk_size);
        if fill[1].start > fill[0].end {
            // Whole chunks skipped: pin the manager's size before any chunk
            // above the hole commits, and before any padding (a failed pin
            // leaves the buffer as it was). A file without one (never
            // truncated) reports the sum of its chunk sizes, which a hole
            // makes too small; once set, commits grow it to their extent.
            // At least every committed, in-flight and buffered end: a
            // SetFileSize drops the chunks above it.
            let pinned = match self.eof_after(fh, &path, self.write_buffer.visible_size(&path)).await {
                Ok((end, _)) => {
                    let pin = logical_size.max(end);
                    self.set_size(fh, pin).await.map(|()| pin)
                }
                Err(e) => Err(e),
            };
            match pinned {
                Ok(pin) => debug!(path = %path, size = pin, "pinned size before a sparse write"),
                Err(e) => {
                    // As a failed cap drain: drop the write's own fresh seeds,
                    // else retried failing writes grow the buffer unbounded
                    // (the hole tail seed stays).
                    self.write_buffer.remove_chunks(&path, &fresh_seeds);
                    return Err(e);
                }
            }
        }
        for r in fill.iter() {
            // Cap the zero-fill at 64 MiB per step to keep memory bounded.
            const FILL_CHUNK: usize = 64 * 1024 * 1024;
            let mut remaining = (r.end - r.start) as usize;
            let mut at = r.start;
            while remaining > 0 {
                let n = remaining.min(FILL_CHUNK);
                // R1 (FUSE-1 memory half) — a torrent client writing its
                // first piece at, say, offset 100 MB used to materialise
                // the WHOLE hole into the write buffer (64 MiB at a time,
                // uncapped in total) before the caller's actual bytes ever
                // landed. Check the cap BEFORE adding this slice and, if
                // it would be met or exceeded, force-drain whatever is
                // already flushable (every all-zero chunk this hole fill
                // has already completed) to the cluster right now instead
                // of accumulating further.
                self.bg_backpressure(&path, n).await;
                if dirty_cap_exceeded(self.write_buffer.dirty_bytes(&path), n, self.write_buffer.dirty_cap()) {
                    self.renew_if_due(fh, &path).await?;
                    let (segs, _inflight) = self.cap_drain(&path, at, n);
                    if !segs.is_empty() {
                        let committed = match self.flush_segments_to_cluster(fh, &path, &segs, None).await {
                            Ok(c) => c,
                            Err(e) => {
                                self.write_buffer.restore_segments(&path, &segs);
                                self.write_buffer.remove_chunks(&path, &fresh_seeds);
                                return Err(e);
                            }
                        };
                        self.mark_committed_and_refresh(&path, fh, committed).await;
                        self.record_drain_commit(&path, &segs);
                    }
                }
                self.write_buffer.write_hole(&path, at, n);
                at += n as u64;
                remaining -= n;
            }
        }

        // R1 — one more check before merging the caller's own bytes: a hole
        // fill that landed exactly at the cap boundary, or a write with no
        // hole at all into an already-near-cap buffer, must not be allowed
        // to push it further over.
        self.bg_backpressure(&path, data.len()).await;
        if dirty_cap_exceeded(self.write_buffer.dirty_bytes(&path), data.len(), self.write_buffer.dirty_cap()) {
            self.renew_if_due(fh, &path).await?;
            let (segs, _inflight) = self.cap_drain(&path, effective_offset, data.len());
            if !segs.is_empty() {
                let committed = match self.flush_segments_to_cluster(fh, &path, &segs, None).await {
                    Ok(c) => c,
                    Err(e) => {
                        self.write_buffer.restore_segments(&path, &segs);
                        self.write_buffer.remove_chunks(&path, &fresh_seeds);
                        return Err(e);
                    }
                };
                self.mark_committed_and_refresh(&path, fh, committed).await;
                self.record_drain_commit(&path, &segs);
            }
        }

        let written = self.write_buffer.write(&path, effective_offset, data);

        // async_commit: the batch uploads in the background (write() returns
        // now; knfsd's single thread keeps receiving). While
        // `max_inflight_batches` are in flight, complete chunks stay
        // buffered (bounded by the cap above). A new batch never holds a
        // chunk of an in-flight one: those left the buffer, and writes into
        // them waited above.
        if self.config.write.async_commit {
            if self.bg_may_start(&path) {
                // Overlay registered with the drain: the batch is visible
                // (reads, the next write's EOF) the moment write() returns.
                if let (segments, Some(g)) = self.write_buffer.flush_inflight(&path) {
                    self.spawn_bg_upload(fh, path.clone(), segments, g.into_id());
                }
            }
            return Ok(written as u32);
        }

        // Check if any complete chunks are ready to flush.
        let (segments, _inflight) = self.write_buffer.flush_inflight(&path);
        if !segments.is_empty() {
            if let Err(e) = self.renew_if_due(fh, &path).await {
                self.write_buffer.restore_segments(&path, &segments);
                return Err(e);
            }
            let committed = match self.flush_segments_to_cluster(fh, &path, &segments, None).await {
                Ok(c) => c,
                Err(e) => {
                    // CO-1-8 (a): `flush` already drained these complete chunks out
                    // of the buffer. Restore them on a cluster-write error so the
                    // bytes survive for the next flush instead of being dropped
                    // while the write call reports failure upstream.
                    self.write_buffer.restore_segments(&path, &segments);
                    return Err(e);
                }
            };
            self.mark_committed_and_refresh(&path, fh, committed).await;
        }

        debug!(
            path = %path,
            written,
            offset = effective_offset,
            append,
            "write buffered"
        );
        Ok(written as u32)
    }

    /// Renew the fh's write lease once less than half remains (at most once
    /// per half-life window; the manager dedups same-token renewals). A swept
    /// lease is re-acquired once under the fh's own owner id (FUSE-1); only a
    /// lease held by another writer (or a detached handle) errors. A manager
    /// that is unreachable is non-fatal until the lease actually expires.
    async fn renew_if_due(&self, fh: u64, path: &str) -> Result<()> {
        let (lease_id, deadline, owner) = match self.open_files.get(&fh) {
            Some(f) => (f.lease_id.clone(), f.lease_deadline, f.lease_owner_id.clone()),
            None => return Ok(()),
        };
        let (Some(lease_id), Some(deadline)) = (lease_id, deadline) else {
            return Ok(());
        };
        let sent = Instant::now();
        if !lease_renew_due(deadline, sent) {
            return Ok(());
        }
        match self.client.renew_write_lease(path, &lease_id, WRITE_LEASE_MS).await {
            Ok(resp) if resp.granted => {
                if let Some(mut entry) = self.open_files.get_mut(&fh) {
                    entry.value_mut().lease_deadline = Some(lease_deadline_from(sent));
                }
            }
            Ok(_) => {
                self.reacquire_write_lease(fh, path, owner.as_deref())
                    .await
                    .with_context(|| format!("write lease lost for {path}"))?;
            }
            Err(e) => {
                tracing::debug!(path = %path, error = %e, "lease renew failed (non-fatal until expiry)");
            }
        }
        Ok(())
    }

    /// Count a close-triggered commit (`fuse_commits{trigger=close}`) of a writable fh.
    fn count_close_commit(&self, fh: u64) {
        if self.open_files.get(&fh).is_some_and(|f| f.flags.is_writable()) {
            crate::metrics::fm().trig_close.inc();
        }
    }

    /// FUSE flush (every close(2)): always commit everything (`commit_all`),
    /// then report a pending background commit error once. close(2) returns
    /// this result; RELEASE is async and its reply is ignored, so committing
    /// only there would let close() return with the bytes in memory.
    /// With `write.async_commit`, a close while another writer of the path
    /// stays open commits nothing (`defer_close_commit`).
    pub async fn flush(&self, fh: u64) -> Result<()> {
        let (path, guard) = self.writer_path_guard(fh).await;
        let commit = if self.defer_close_commit(fh) {
            Ok(())
        } else {
            self.count_close_commit(fh);
            self.commit_all(fh).await
        };
        let res = commit.and_then(|()| {
            match self.open_files.get_mut(&fh).and_then(|mut f| f.write_error.take()) {
                Some(msg) => Err(anyhow::anyhow!(msg)),
                None => Ok(()),
            }
        });
        if let Some(p) = path {
            self.drop_path_guard(&p, guard);
        }
        res
    }

    /// FUSE fsync. Default: commit everything (`commit_all`). With
    /// `write.async_commit`: commit nothing extra (partial chunks wait for the
    /// age timer, the dirty cap or close) and report a pending background
    /// commit error once.
    pub async fn fsync(&self, fh: u64) -> Result<()> {
        if !self.config.write.async_commit {
            let (path, guard) = self.writer_path_guard(fh).await;
            let res = self.commit_all(fh).await;
            if let Some(p) = path {
                self.drop_path_guard(&p, guard);
            }
            return res;
        }
        // No `wait_bg_uploads`: knfsd fsyncs per NFS COMMIT and waiting
        // serialised its one thread on every batch; close/timer still wait.
        let err = self
            .open_files
            .get_mut(&fh)
            .context("invalid file handle")?
            .write_error
            .take();
        match err {
            Some(msg) => Err(anyhow::anyhow!(msg)),
            None => Ok(()),
        }
    }

    /// Dirty-cap (`WriteBuffer::dirty_cap`) drain before buffering `len` bytes at `at`: complete
    /// chunks; with async_commit also partial chunks outside `at..at+len`
    /// (those were just seeded for this write and must stay seeded).
    /// Returns the drained segments with their in-flight overlay.
    fn cap_drain(
        &self,
        path: &str,
        at: u64,
        len: usize,
    ) -> (Vec<crate::writebuf::ChunkSegment>, Option<crate::writebuf::InflightGuard<'_>>) {
        let cs = self.write_buffer.chunk_size().max(1) as u64;
        let keep = (at / cs) as u32..=((at + len.max(1) as u64 - 1) / cs) as u32;
        crate::metrics::fm().trig_dirty_cap.inc();
        self.write_buffer.cap_drain_inflight(
            path,
            len,
            self.write_buffer.dirty_cap(),
            self.config.write.async_commit,
            keep,
        )
    }

    /// `write.async_commit` only: should `fh`'s flush/release skip its
    /// commit because another writable, non-detached, not-closing fh of the
    /// same path is open? knfsd opens and closes a separate file per NFS
    /// COMMIT; committing there re-uploaded every partial chunk. Callers hold
    /// `fh`'s `path_guard` and `fh` gets `close_seen` under it, so of two
    /// racing closes the later one sees no other writer and commits.
    fn defer_close_commit(&self, fh: u64) -> bool {
        if !self.config.write.async_commit {
            return false;
        }
        let Some(mut f) = self.open_files.get_mut(&fh) else { return false };
        if !f.flags.is_writable() || is_detached_path(&f.path) {
            return false;
        }
        f.close_seen = true;
        let path = f.path.clone();
        drop(f);
        let others: Vec<(String, OpenFlags)> = self
            .open_files
            .iter()
            .filter(|e| *e.key() != fh && !e.value().close_seen)
            .map(|e| (e.value().path.clone(), e.value().flags))
            .collect();
        other_writer_open(&others, &path)
    }

    /// `write.async_commit`: hand write()'s batch to a background upload of
    /// `path` (up to `write.max_inflight_batches` per path; callers hold
    /// `path_guard` and checked `bg_batches`). Batches of a path have
    /// disjoint chunk sets, so their overlapping commits still merge
    /// (`CommitToken::may_merge`); each keeps `upload_concurrency` puts busy.
    /// Uploads run in parallel, commits in start order (`wait_commit_turn`).
    /// `inflight`: the batch's overlay id (`flush_inflight`), adopted by the task.
    fn spawn_bg_upload(self: &Arc<Self>, fh: u64, path: String, segs: Vec<crate::writebuf::ChunkSegment>, inflight: u64) {
        let mut chunks: Vec<u32> = segs.iter().map(|s| s.chunk_index).collect();
        chunks.sort_unstable();
        let bytes = segs.iter().map(|s| s.data.len()).sum();
        self.bg_uploads.entry(path.clone()).or_default().push((inflight, chunks, bytes));
        let m = crate::metrics::fm();
        m.trig_full.inc();
        m.bg_inflight.add(1);
        let this = Arc::clone(self);
        tokio::spawn(async move { this.bg_upload(fh, path, segs, inflight).await });
    }

    /// The background half of write()'s batch flush. Holds no `path_guard`
    /// (writes would block on it again): nobody else touches these chunk
    /// indices meanwhile (overlapping writes, cap drains, commit_all,
    /// truncate, rename and unlink wait in `wait_bg`), so the
    /// restore cannot clobber newer bytes. The overlay stays until the
    /// restore/merge is done; its `bg_uploads` entry is cleared after that.
    async fn bg_upload(&self, fh: u64, path: String, segs: Vec<crate::writebuf::ChunkSegment>, inflight: u64) {
        let _slot = BgSlot { fs: self, path: path.clone(), id: inflight };
        let t0 = Instant::now();
        let chunks: Vec<u32> = segs.iter().map(|s| s.chunk_index).collect();
        let _inflight = self.write_buffer.adopt_inflight(inflight);
        let res = match self.renew_if_due(fh, &path).await {
            // The fh's current path: a detached fh's commit must fail, never
            // land in a file re-created at `path`.
            Ok(()) => {
                let cur = self.open_files.get(&fh).map(|f| f.path.clone()).unwrap_or_else(|| path.clone());
                self.flush_segments_to_cluster(fh, &cur, &segs, Some((&path, inflight))).await
            }
            Err(e) => Err(e),
        };
        crate::metrics::fm().bg_commit_us.observe_duration(t0.elapsed());
        match res {
            Ok(committed) => {
                self.mark_committed_and_refresh(&path, fh, committed).await;
                self.record_bg_batch(&path, &chunks, Ok(()));
            }
            Err(e) => self.fail_bg_batch(fh, &path, inflight, &segs, &chunks, e),
        }
    }

    /// Background batch `id` of `key` failed: restore its segments and arm
    /// the writers' error. FUSE-1: every later batch of the path still in
    /// flight must then not commit either (`wait_commit_turn` -> false), else
    /// committed data sits above the uncommitted hole and an old manager's
    /// summed size + a sparse-write pin drops it. They restore too; the next
    /// flush/commit_all retries all of them in order. Doom goes by drain
    /// order, not by `bg_uploads` membership: write() may have drained a
    /// batch before the restore and not pushed it yet.
    fn fail_bg_batch(
        &self,
        fh: u64,
        key: &str,
        id: u64,
        segs: &[crate::writebuf::ChunkSegment],
        chunks: &[u32],
        e: anyhow::Error,
    ) {
        // unlink may have detached the fh meanwhile: restore under
        // its current path, never into a replacement at `path`.
        let cur = self.open_files.get(&fh).map(|f| f.path.clone()).unwrap_or_else(|| key.to_string());
        self.write_buffer.restore_segments(&cur, segs);
        // After the restore (`next_inflight_id`), before BgSlot wakes the
        // next batch: it must see the range.
        let end = self.write_buffer.next_inflight_id();
        self.bg_doom.entry(key.to_string()).or_default().push((id, end));
        self.record_bg_batch(&cur, chunks, Err(e));
    }

    /// Batch `id` of `path` was drained after a failed batch of the path and
    /// before its restore (`fail_bg_batch`): it must not commit.
    fn bg_is_doomed(&self, path: &str, id: u64) -> bool {
        self.bg_doom.get(path).is_some_and(|v| v.iter().any(|&(f, end)| f < id && id < end))
    }

    /// write() (under `path_guard`) may start a background batch of `path`:
    /// fewer than `max_inflight_batches` in flight and none doomed. A new
    /// batch next to a doomed one would take the restored chunks and be
    /// doomed in turn (re-uploading them each time); doomed batches bail
    /// before allocate/put, so the wait is short. With none in flight no
    /// doomed id can still be pending a push (only write() pushes, under
    /// the guard): drop the path's ranges.
    fn bg_may_start(&self, path: &str) -> bool {
        let Some(v) = self.bg_uploads.get(path) else {
            self.bg_doom.remove(path);
            return true;
        };
        v.len() < self.config.write.effective_max_inflight_batches() && !v.iter().any(|b| self.bg_is_doomed(path, b.0))
    }

    /// Background batch result: a failure arms every writer's error
    /// (`record_aged_commit`) and remembers the batch's chunks on those
    /// handles (`failed_chunks`); a success forgets its chunks and clears the
    /// error only on handles with no failed chunk left. A failed batch is
    /// "retried" once all its chunks were committed again, so a later,
    /// disjoint batch's success never hides an earlier failure. A full
    /// `commit_all` success clears everything (`record_aged_commit`).
    fn record_bg_batch(&self, path: &str, chunks: &[u32], result: Result<()>) {
        let failed = result.is_err();
        if failed {
            self.record_aged_commit(path, result);
        }
        for mut f in self.open_files.iter_mut() {
            if f.path != path {
                continue;
            }
            if failed {
                if f.flags.is_writable() {
                    for c in chunks {
                        if !f.failed_chunks.contains(c) {
                            f.failed_chunks.push(*c);
                        }
                    }
                }
            } else {
                f.failed_chunks.retain(|c| !chunks.contains(c));
                if f.failed_chunks.is_empty() {
                    f.write_error = None;
                }
            }
        }
    }

    /// async_commit: a new writable `fh` takes over the failed chunks of the
    /// path's other writable handles and, if any, a pending error (reported
    /// once on this fh; cleared like theirs by `record_bg_batch` /
    /// `record_aged_commit`). knfsd opens a fresh fh per NFS COMMIT: without
    /// this its fsync returned Ok after a failed batch and the NFS client
    /// dropped its pages. Detached handles have another path.
    fn inherit_bg_failure(&self, fh: u64) {
        if !self.config.write.async_commit {
            return;
        }
        let Some((path, true)) = self.open_files.get(&fh).map(|f| (f.path.clone(), f.flags.is_writable())) else {
            return;
        };
        let mut failed: Vec<u32> = self
            .open_files
            .iter()
            .filter(|e| *e.key() != fh && e.path == path && e.flags.is_writable())
            .flat_map(|e| e.failed_chunks.clone())
            .collect();
        failed.sort_unstable();
        failed.dedup();
        if failed.is_empty() {
            return;
        }
        if let Some(mut f) = self.open_files.get_mut(&fh) {
            f.write_error = Some(format!("async commit of {path} failed earlier; chunks {failed:?} not committed yet"));
            f.failed_chunks = failed;
        }
    }

    /// A cap drain in write() committed `segs`: in async mode they may hold
    /// chunks of a failed batch or timer commit, now committed again.
    fn record_drain_commit(&self, path: &str, segs: &[crate::writebuf::ChunkSegment]) {
        if self.config.write.async_commit {
            let idx: Vec<u32> = segs.iter().map(|s| s.chunk_index).collect();
            self.record_bg_batch(path, &idx, Ok(()));
        }
    }

    /// Truncate to `new_size`: failed chunks at or above it no longer exist;
    /// a handle whose failed chunks are all gone drops its pending error
    /// (an O_TRUNC reopen inherited it for data the truncate discarded).
    fn clip_failed_chunks(&self, path: &str, new_size: u64) {
        let cs = self.write_buffer.chunk_size() as u64;
        for mut f in self.open_files.iter_mut() {
            if f.path == path && !f.failed_chunks.is_empty() {
                f.failed_chunks.retain(|&c| (c as u64) * cs < new_size);
                if f.failed_chunks.is_empty() {
                    f.write_error = None;
                }
            }
        }
    }

    /// Wait (woken per finished background batch, no polling) until
    /// `done()`; it is re-checked after every batch end.
    async fn wait_bg(&self, done: impl Fn() -> bool) {
        loop {
            let ended = self.bg_done.notified();
            tokio::pin!(ended);
            ended.as_mut().enable();
            if done() {
                return;
            }
            ended.await;
        }
    }

    /// Wait until `path` has no background batch in flight (no-op when
    /// async_commit is off: nothing is ever spawned).
    async fn wait_bg_uploads(&self, path: &str) {
        self.wait_bg(|| !self.bg_uploads.contains_key(path)).await;
    }

    /// Background batches of `path` commit in start order (FUSE-1): batch
    /// `id` waits until no batch started before it is in `bg_uploads` (the
    /// entry is pushed in start order and leaves via `BgSlot` after its
    /// commit + merge or restore, also on panic). Else a later batch could
    /// commit first and the manager size cover a hole below it. Returns
    /// false when an earlier batch failed (`fail_bg_batch`): do not commit.
    async fn wait_commit_turn(&self, path: &str, id: u64) -> bool {
        self.wait_bg(|| self.bg_uploads.get(path).is_none_or(|v| v.first().is_none_or(|b| b.0 == id)))
            .await;
        !self.bg_is_doomed(path, id)
    }

    /// Background batches of `path` in flight.
    fn bg_batches(&self, path: &str) -> usize {
        self.bg_uploads.get(path).map_or(0, |e| e.len())
    }

    /// True iff a background batch of `path` holds a chunk `offset..+len` touches.
    fn write_hits_bg_upload(&self, path: &str, offset: u64, len: usize) -> bool {
        let cs = self.write_buffer.chunk_size() as u64;
        self.bg_uploads
            .get(path)
            .is_some_and(|e| e.iter().any(|b| range_hits_upload(&b.1, offset, len, cs)))
    }

    /// Bytes of all background batches of `path` in flight.
    fn bg_inflight_bytes(&self, path: &str) -> usize {
        self.bg_uploads.get(path).map_or(0, |e| e.iter().map(|b| b.2).sum())
    }

    /// async_commit backpressure: while buffered plus in-flight bytes of
    /// `path` (all batches) would meet the dirty cap with `incoming` more,
    /// wait for batches to finish. It returns under the cap or with none in
    /// flight, so the cap drain that may follow never overlaps a batch (it
    /// then sees any restored bytes). Also waits while all files' write
    /// buffers exceed the global `[memory]` budget and any batch is in
    /// flight (`global_write_wait`). Sync mode starts no batch: never waits.
    async fn bg_backpressure(&self, path: &str, incoming: usize) {
        let cap = self.write_buffer.dirty_cap();
        let global = || {
            let bg: usize = self.bg_uploads.iter().map(|e| e.value().iter().map(|b| b.2).sum::<usize>()).sum();
            global_write_wait(self.write_buffer.total_bytes(), incoming, self.write_budget, bg)
        };
        if global() {
            debug!(path = %path, incoming, budget = ?self.write_budget, "write waits for the global write budget");
        }
        let waited = std::sync::atomic::AtomicBool::new(false);
        let t0 = Instant::now();
        self.wait_bg(|| {
            let inflight = self.bg_inflight_bytes(path);
            let ok = (inflight == 0
                || !dirty_cap_exceeded(self.write_buffer.dirty_bytes(path) + inflight, incoming, cap))
                && !global();
            if !ok {
                waited.store(true, Ordering::Relaxed);
            }
            ok
        })
        .await;
        if waited.load(Ordering::Relaxed) {
            let m = crate::metrics::fm();
            m.cap_waits.inc();
            m.cap_wait_us.observe_duration(t0.elapsed());
        }
    }

    /// Write-side EOF of the buffer, in-flight drains included (a background
    /// batch or another fd's close commit; else the next append or hole
    /// fill zero-fills over them).
    fn write_eof(&self, path: &str) -> Option<u64> {
        self.write_buffer.visible_size(path)
    }

    /// Write-side EOF of `fh`'s file: `buffered` (buffer [+ in-flight],
    /// evaluated by the caller FIRST), then the handle's CURRENT snapshot
    /// (refetched when stale), max. A commit merges into the handles before
    /// it drops its overlay, so this order always counts its bytes (FUSE-1).
    /// Returns that snapshot too: seeds must use it.
    async fn eof_after(&self, fh: u64, path: &str, buffered: Option<u64>) -> Result<(u64, Arc<FileLocations>)> {
        let cur = self.open_files.get(&fh).and_then(|f| f.locations.clone());
        // `None` = stale (a post-commit refresh failed): seeding from it would
        // zero-seed over committed chunks.
        let loc = match cur {
            Some(l) => l,
            None => self.refetch_locations(path).await?,
        };
        Ok((buffered.unwrap_or(0).max(loc.total_size), loc))
    }

    /// The size to give the kernel for a file this mount is writing: the
    /// buffer first, then the writable handles' current snapshots, max (order
    /// as in `eof_after`). No RPC. `None` without a writable handle, or when
    /// their snapshots are stale or their leases ran out (idle writer: another
    /// client may have written since).
    pub fn writer_eof(&self, path: &str) -> Option<u64> {
        let buffered = self.write_eof(path);
        let now = Instant::now();
        self.open_files
            .iter()
            .filter(|e| e.value().path == path && e.value().flags.is_writable())
            .filter(|e| e.value().lease_deadline.is_none_or(|d| now < d))
            .filter_map(|e| e.value().locations.as_ref().map(|l| l.total_size))
            .max()
            .map(|s| s.max(buffered.unwrap_or(0)))
    }

    /// Paths whose size in a directory listing requested at `since` may be
    /// older than what this mount wrote: a writable handle is open, or the
    /// path changed since (`recent_writes`). `None` = every path, the listing
    /// is older than what `recent_writes` keeps.
    pub fn written_since(&self, since: Instant) -> Option<std::collections::HashSet<String>> {
        // Handles first: release() records the path before it drops the handle.
        let mut paths: std::collections::HashSet<String> = self
            .open_files
            .iter()
            .filter(|e| e.value().flags.is_writable())
            .map(|e| e.value().path.clone())
            .collect();
        paths.extend(self.recent_writes.iter().filter(|e| *e.value() >= since).map(|e| e.key().clone()));
        // Age last: no sweep up to here dropped a path changed after `since`.
        (since.elapsed() < RECENT_WRITES_KEEP).then_some(paths)
    }

    /// Per-path serialisation of write(), flush, fsync, release, truncate,
    /// unlink, rename and the async timer, in BOTH modes: the kernel sends
    /// FLUSH without the inode lock, so another fd's close commit otherwise
    /// ran beside a write (R3-1). Always `Some`.
    async fn path_guard(&self, path: &str) -> Option<tokio::sync::OwnedMutexGuard<()>> {
        let lock = self.path_locks.entry(path.to_string()).or_default().clone();
        Some(lock.lock_owned().await)
    }

    /// `path_guard` of `fh`'s current path, plus that path (for
    /// `drop_path_guard`); `(None, None)` for an unknown fh. A rename can
    /// re-key the handle while we wait: re-check and retry on the new path.
    async fn fh_path_guard(
        &self,
        fh: u64,
    ) -> (Option<String>, Option<tokio::sync::OwnedMutexGuard<()>>) {
        loop {
            let Some(p) = self.open_files.get(&fh).map(|f| f.path.clone()) else {
                return (None, None);
            };
            let g = self.path_guard(&p).await;
            let moved = self.open_files.get(&fh).is_some_and(|f| f.path != p);
            if !moved || g.is_none() {
                return (Some(p), g);
            }
            self.drop_path_guard(&p, g);
        }
    }

    /// `fh_path_guard` for a writable fh only: a reader's flush/fsync/release
    /// commits nothing, so it must not queue behind a writer's batch upload
    /// (up to the 60 s put deadline) just to close (a Plex scan closing a
    /// file that is being downloaded).
    async fn writer_path_guard(
        &self,
        fh: u64,
    ) -> (Option<String>, Option<tokio::sync::OwnedMutexGuard<()>>) {
        match self.open_files.get(&fh).map(|f| (f.flags.is_writable(), f.path.clone())) {
            Some((true, _)) => self.fh_path_guard(fh).await,
            Some((false, p)) => (Some(p), None),
            None => (None, None),
        }
    }

    /// Unlock and forget `path`'s lock once nobody holds or awaits it, so
    /// `path_locks` only holds paths in use.
    fn drop_path_guard(&self, path: &str, guard: Option<tokio::sync::OwnedMutexGuard<()>>) {
        if guard.is_some() {
            drop(guard);
            self.path_locks.remove_if(path, |_, m| Arc::strong_count(m) == 1);
        }
    }

    /// Flush all buffered writes for an open file to the cluster.
    ///
    /// On failure (e.g. a chunk write fails because a target node is down),
    /// a brand-new file — one that has never had any chunks committed — is
    /// unlinked from the manager so it doesn't survive as a 0-byte ghost.
    /// Returning the error to the caller is necessary but not sufficient: the
    /// Linux kernel may suppress close()-time errors, so leaving an orphan
    /// metadata entry creates the appearance of silent data loss. (Fix for
    /// F-013.)
    #[instrument(skip(self), fields(fh))]
    async fn commit_all(&self, fh: u64) -> Result<()> {
        let file = self
            .open_files
            .get(&fh)
            .context("invalid file handle")?;

        // CR-1-3 (FUSE-2): the kernel issues FUSE flush on every close(2),
        // including a read-only open. A reader closing a file a writer is
        // still streaming into must never touch the writer's path-keyed
        // write buffer — that forced a mid-stream partial commit of the
        // writer's tail and could drop bytes the writer buffered in the
        // meantime. Bail out before doing anything for a non-writable fh.
        if !file.flags.is_writable() {
            return Ok(());
        }

        let path = file.path.clone();
        // P0-1: capture lease state for renewal-before-flush.
        let lease_id = file.lease_id.clone();
        let lease_deadline = file.lease_deadline;
        let lease_owner_id = file.lease_owner_id.clone();
        drop(file);
        // async_commit: the last writer's close / the timer commit only after
        // ALL of write()'s background batches are committed or restored (an
        // error is then pending on the fh). Callers hold `path_guard`: no new one starts.
        self.wait_bg_uploads(&path).await;
        // Nothing in flight under the guard: no doomed id can still be pushed.
        self.bg_doom.remove(&path);

        // P0-1: if a lease is held and is past the renewal threshold,
        // renew BEFORE issuing the cluster writes. Otherwise a large flush
        // could exceed the lease lifetime and another writer would acquire
        // the path mid-flush.
        if let (Some(lease_id), Some(deadline)) = (lease_id.as_ref(), lease_deadline) {
            let sent = Instant::now();
            // If less than half the lease remains, refresh proactively.
            if lease_renew_due(deadline, sent) {
                match self
                    .client
                    .renew_write_lease(&path, lease_id, WRITE_LEASE_MS)
                    .await
                {
                    Ok(resp) if resp.granted => {
                        if let Some(mut entry) = self.open_files.get_mut(&fh) {
                            entry.value_mut().lease_deadline = Some(lease_deadline_from(sent));
                        }
                    }
                    Ok(_) => {
                        // FUSE-1 — see write(): re-acquire under our owner
                        // id first; abort only if another writer holds it.
                        self.reacquire_write_lease(fh, &path, lease_owner_id.as_deref())
                            .await
                            .with_context(|| {
                                format!("write lease lost for {path} during flush - aborting")
                            })?;
                    }
                    Err(e) => {
                        // Manager unreachable. Continue best-effort: the
                        // existing lease may still be valid until GC.
                        tracing::warn!(
                            path = %path,
                            error = %e,
                            "lease renew failed; proceeding with existing lease until expiry"
                        );
                    }
                }
            }
        }

        // Visible to readers until restored or merged (dropped at return).
        let (segments, _inflight) = self.write_buffer.flush_all_inflight(&path);
        let had_segments = !segments.is_empty();
        let mut committed = None;
        if had_segments {
            match self.flush_segments_to_cluster(fh, &path, &segments, None).await {
                Ok(c) => committed = Some(c),
                Err(e) => {
                // CR-1-4 (FUSE-3): ALWAYS restore the drained segments on a
                // cluster-write failure, regardless of whether this file
                // has ever committed anything before. `flush_all` already
                // drained these bytes out of the buffer; without restoring
                // them here, a file that already had chunks committed
                // would silently lose its newest (uncommitted) tail on a
                // transient failure (e.g. an election taking longer than
                // the manager-walk deadline) — the ghost-unlink decision
                // belongs to `release()`, not here, and must never run
                // instead of this restore.
                // Re-read the path: a concurrent rename may have re-keyed the
                // handle (and its buffer) while the commit was in flight.
                let cur = self
                    .open_files
                    .get(&fh)
                    .map(|f| f.path.clone())
                    .unwrap_or_else(|| path.clone());
                self.write_buffer.restore_segments(&cur, &segments);
                return Err(e);
                }
            }
        }

        // Invalidate metadata cache since the file may have changed.
        self.metadata_cache.remove(&path);

        // CR-1-4 + F-029: mark every handle of the path committed and refresh
        // their locations so reads on the same fd see the new chunks.
        if let Some(committed) = committed {
            self.mark_committed_and_refresh(&path, fh, committed).await;
        }
        // Everything buffered (incl. a failed batch's restored bytes) is
        // committed now: a pending background error is stale.
        if self.config.write.async_commit {
            self.record_aged_commit(&path, Ok(()));
        }

        debug!(path = %path, "flush complete");
        Ok(())
    }

    /// `write.async_commit` timer tick: commit (flush_all, through
    /// `commit_all`) up to `AGED_COMMITS_PER_TICK` paths whose oldest buffered
    /// byte is `async_commit_secs` old at `now`. Skips detached paths and
    /// paths without a writable handle. A failure keeps the bytes (restored,
    /// age kept, retried next tick) and arms each writer's sticky error.
    /// Skipped busy paths do not count toward the limit; one busy for 2 x
    /// `async_commit_secs` gets a task that waits for it (`spawn_stale_commit`).
    pub async fn commit_aged(self: &Arc<Self>, now: Instant) {
        let max_age = Duration::from_secs(self.config.write.async_commit_secs);
        let mut committed = 0;
        for (oldest, path) in self.write_buffer.aged_paths(now, max_age) {
            if committed == AGED_COMMITS_PER_TICK {
                break;
            }
            if is_detached_path(&path) {
                continue;
            }
            let Some(fh) = self.writable_fh(&path) else { continue };
            // Skip a busy path (guard held, e.g. a write under backpressure)
            // or one with batches in flight (commit_all would wait for them):
            // waiting stalled every other path's age commit. Next tick retries.
            let stale = now.saturating_duration_since(oldest) >= 2 * max_age;
            let lock = self.path_locks.entry(path.clone()).or_default().clone();
            let Ok(g) = lock.try_lock_owned() else {
                if stale {
                    self.spawn_stale_commit(path);
                }
                continue;
            };
            let guard = Some(g);
            if self.bg_batches(&path) > 0 {
                self.drop_path_guard(&path, guard);
                if stale {
                    self.spawn_stale_commit(path);
                }
                continue;
            }
            committed += 1;
            // Re-check under the lock: release or rename may have won.
            let still_open = self.open_files.get(&fh).map(|f| f.path == path) == Some(true);
            if still_open {
                crate::metrics::fm().trig_timer.inc();
                let result = self.commit_all(fh).await;
                self.record_aged_commit(&path, result);
            }
            self.drop_path_guard(&path, guard);
        }
    }

    /// Age commit of a path the tick keeps finding busy (one knfsd stream
    /// always has a batch in flight): a task waits for its `path_guard`
    /// (no new batch starts meanwhile) and runs `commit_all`, which waits
    /// for the batches in flight. At most one per path (`stale_commits`).
    fn spawn_stale_commit(self: &Arc<Self>, path: String) {
        if self.stale_commits.insert(path.clone(), ()).is_some() {
            return;
        }
        let this = self.clone();
        tokio::spawn(async move {
            // Clears the entry even if commit_all panics.
            let _slot = StaleCommitSlot { fs: &this, path: path.clone() };
            let guard = this.path_guard(&path).await;
            if let Some(fh) = this.writable_fh(&path) {
                crate::metrics::fm().trig_timer.inc();
                let result = this.commit_all(fh).await;
                this.record_aged_commit(&path, result);
            }
            this.drop_path_guard(&path, guard);
        });
    }

    /// Timer commit result for `path`: a failure is logged and arms every
    /// writer's sticky error and `failed_chunks` with the pending chunks
    /// (bytes restored, retried next tick); a success
    /// clears it and the failed batches' chunks (the bytes it reported are
    /// committed now).
    fn record_aged_commit(&self, path: &str, result: Result<()>) {
        let Err(e) = result else {
            for mut f in self.open_files.iter_mut() {
                if f.path == path {
                    f.write_error = None;
                    f.failed_chunks.clear();
                }
            }
            return;
        };
        let (idx, bytes) = self.write_buffer.pending_summary(path);
        error!(
            path = %path,
            chunk_indices = ?idx,
            bytes,
            error = %format!("{e:#}"),
            "async commit failed; bytes kept for retry, next fsync/close returns EIO"
        );
        let msg = format!("async commit of {path} failed: {e:#}");
        for mut f in self.open_files.iter_mut() {
            if f.path == path && f.flags.is_writable() {
                f.write_error = Some(msg.clone());
                // Else a later disjoint batch success clears this failure.
                for c in &idx {
                    if !f.failed_chunks.contains(c) {
                        f.failed_chunks.push(*c);
                    }
                }
            }
        }
    }

    /// Shutdown: commit every path that still has an open writable,
    /// non-detached handle (one commit per path, under its `path_guard`;
    /// `commit_all` waits for every background batch first), bounded by
    /// `budget` in total, THEN run `then` (the lease release). A failed or
    /// timed-out unmount (busy mount: knfsd or a process holding a file)
    /// never releases those handles, so with `write.async_commit`
    /// fsync-acknowledged bytes were dropped. Returns the bytes not confirmed
    /// committed (each such path logged at error).
    pub async fn commit_open_writers_then<F: std::future::Future>(&self, budget: Duration, then: F) -> (usize, F::Output) {
        let mut paths: Vec<(String, u64)> = Vec::new();
        for e in self.open_files.iter() {
            let p = &e.value().path;
            if e.value().flags.is_writable() && !is_detached_path(p) && !paths.iter().any(|(q, _)| q == p) {
                paths.push((p.clone(), *e.key()));
            }
        }
        // Pre-commit view: a commit cut off by the budget may hold its bytes in flight.
        let pending: Vec<(Vec<u32>, usize)> = paths
            .iter()
            .map(|(p, _)| {
                let (idx, bytes) = self.write_buffer.pending_summary(p);
                (idx, bytes + self.bg_inflight_bytes(p))
            })
            .collect();
        let mut committed: Vec<bool> = pending.iter().map(|(_, b)| *b == 0).collect();
        let work = async {
            for (i, (path, fh)) in paths.iter().enumerate() {
                if committed[i] {
                    continue;
                }
                let guard = self.path_guard(path).await;
                // Re-check under the lock: a late release or rename may have won.
                let still_open = self.open_files.get(fh).map(|f| f.path == *path) == Some(true);
                let result = if still_open { self.commit_all(*fh).await } else { Ok(()) };
                committed[i] = result.is_ok();
                self.record_aged_commit(path, result);
                self.drop_path_guard(path, guard);
            }
        };
        if tokio::time::timeout(budget, work).await.is_err() {
            error!(budget_secs = budget.as_secs(), "shutdown commit of open writers timed out");
        }
        let mut lost = 0;
        for (i, (path, _)) in paths.iter().enumerate() {
            if !committed[i] {
                error!(path = %path, chunk_indices = ?pending[i].0, bytes = pending[i].1, "shutdown: buffered writes NOT committed, lost on exit");
                lost += pending[i].1;
            }
        }
        (lost, then.await)
    }

    /// Stop: `(path, lease_id)` of every lease an open, non-detached handle
    /// still holds, once per lease id (handles of one owner share it).
    fn open_leases(&self) -> Vec<(String, String)> {
        let mut out: Vec<(String, String)> = Vec::new();
        for e in self.open_files.iter() {
            let f = e.value();
            if let Some(id) = &f.lease_id {
                if !is_detached_path(&f.path) && !out.iter().any(|(_, i)| i == id) {
                    out.push((f.path.clone(), id.clone()));
                }
            }
        }
        out
    }

    /// Stop (#136): release every lease an open writer still holds, after
    /// the shutdown commit, so a restarted process (new pid, new owner) can
    /// write those paths at once. Returns how many releases succeeded.
    pub async fn release_open_leases(&self) -> usize {
        let leases = self.open_leases();
        let results = futures_util::future::join_all(
            leases.iter().map(|(path, id)| self.client.release_write_lease(path, id)),
        )
        .await;
        let mut released = 0;
        for ((path, _), r) in leases.iter().zip(results) {
            match r {
                Ok(()) => released += 1,
                Err(e) => warn!(path = %path, error = %format!("{e:#}"), "exit-time lease release failed; it expires"),
            }
        }
        released
    }

    /// Any writable, open handle of `path` (lease info for a commit).
    fn writable_fh(&self, path: &str) -> Option<u64> {
        self.open_files
            .iter()
            .find(|e| e.value().path == path && e.value().flags.is_writable())
            .map(|e| *e.key())
    }

    /// Release (close) an open file handle.
    ///
    /// Flushes any remaining buffered writes, then removes the handle.
    #[instrument(skip(self), fields(fh))]
    pub async fn release(&self, fh: u64) -> Result<()> {
        // CO-1-8 (c): flush before closing, but DO NOT early-return on a flush
        // error. The kernel closes the fd regardless, so we must always tear
        // down the handle, its write lease, and its write buffer; otherwise the
        // fh leaks and the stale buffer overlays (incorrectly) future reads of
        // the same path. Capture the error and surface it AFTER cleanup.
        let (guard_path, guard) = self.writer_path_guard(fh).await;
        // A skipped commit (async_commit, another writer open) is Ok: no
        // buffer drop (that writer remains) and no ghost unlink.
        let commit_result = if self.open_files.contains_key(&fh) && !self.defer_close_commit(fh) {
            self.count_close_commit(fh);
            self.commit_all(fh).await
        } else {
            Ok(())
        };
        // Release commits everything (unless deferred above); a pending async_commit error
        // (never set when off) is reported if the commit succeeds, but only
        // the commit itself decides the buffer drop and the ghost unlink.
        let commit_failed = commit_result.is_err();
        let flush_result = commit_result.and_then(|()| {
            match self.open_files.get_mut(&fh).and_then(|mut f| f.write_error.take()) {
                Some(msg) => Err(anyhow::anyhow!(msg)),
                None => Ok(()),
            }
        });

        // Before the handle goes, so `written_since` sees one of the two
        // (only a writable fh holds a guard).
        if let Some(p) = guard_path.as_ref().filter(|_| guard.is_some()) {
            self.recent_writes.insert(p.clone(), Instant::now());
        }
        if let Some((_, file)) = self.open_files.remove(&fh) {
            // P0-1: release the write lease (if held). Best-effort: a
            // network error here is logged, not propagated, since the lease
            // GC will reap it on expiry anyway.
            let shared = file.lease_owner_id.as_deref().is_some_and(|owner| {
                let remaining: Vec<Option<String>> = self
                    .open_files
                    .iter()
                    .map(|e| e.value().lease_owner_id.clone())
                    .collect();
                lease_owner_still_open(&remaining, owner)
            });
            if let Some(lease_id) = file.lease_id.as_ref().filter(|_| !shared) {
                if let Err(e) = self
                    .client
                    .release_write_lease(&file.path, lease_id)
                    .await
                {
                    tracing::warn!(
                        path = %file.path,
                        error = %e,
                        "release_write_lease failed; lease will expire naturally"
                    );
                }
                #[cfg(test)]
                if let Some(hook) = self.release_race_hook.lock().unwrap().take() {
                    hook(self);
                }
                if let Some(owner) = file.lease_owner_id.as_deref() {
                    self.reacquire_for_reopened_owner(owner).await;
                }
            }
            // CR-1-3 (FUSE-2): only a writable fh may drop the path-keyed
            // write buffer, and only when no OTHER writable fh on the same
            // path remains open. Without this, a reader's release() (e.g.
            // a Plex scanner closing a file a downloader is still
            // streaming into) drained the writer's buffer — bytes the
            // writer had buffered, or that CO-1-8's `restore_segments` had
            // just put back, vanished with no error surfaced to the
            // writer. `file` (this fh) has already been removed from
            // `open_files` above, so the scan below only sees OTHER fhs.
            if file.flags.is_writable() {
                let remaining: Vec<(String, OpenFlags)> = self
                    .open_files
                    .iter()
                    .map(|e| (e.value().path.clone(), e.value().flags))
                    .collect();
                if !other_writer_open(&remaining, &file.path) {
                    // On a flush failure the un-flushed bytes are dropped
                    // here (the data is lost on the cluster too) but the
                    // error is propagated below so the caller sees the
                    // failure rather than a silent success.
                    if commit_failed {
                        let (idx, bytes) = self.write_buffer.pending_summary(&file.path);
                        if bytes > 0 {
                            error!(
                                path = %file.path,
                                chunk_indices = ?idx,
                                bytes_lost = bytes,
                                "release: commit refused, dropping unflushed write buffer (data loss)"
                            );
                        }
                    }
                    self.write_buffer.remove(&file.path);
                }
            }

            // CR-1-4 (FUSE-3): the ghost-unlink lives here, not in flush(),
            // and fires ONLY for a file this process create()d that has not
            // committed a single chunk (`!committed_any`): opened files start
            // `true`, and every successful commit (flush() or write()-driven
            // batch/cap flush) sets it on all handles of the path. `flush()`
            // always restores drained segments on failure so a retry works.
            if should_ghost_unlink(commit_failed, file.committed_any) {
                warn!(
                    path = %file.path,
                    "flush of never-committed file failed at release; unlinking ghost entry",
                );
                if let Err(unlink_err) = self.client.delete_file(&file.path).await {
                    warn!(
                        path = %file.path,
                        error = %unlink_err,
                        "failed to unlink ghost file after flush failure",
                    );
                }
                self.metadata_cache.remove(&file.path);
            }

            debug!(path = %file.path, fh, "file released");
        }
        if let Some(p) = guard_path {
            self.drop_path_guard(&p, guard);
        }

        flush_result
    }

    /// Create a new file in the DTFS namespace and return a file handle.
    #[instrument(skip(self), fields(path = %path))]
    pub async fn create(&self, path: &str, _mode: u32) -> Result<u64> {
        let response = self.create_entry(path).await?;

        // Open the newly created file for read-write. P0-1: acquire the
        // single-writer lease so a second create() against the same path
        // (race between two clients) returns EBUSY.
        self.open_created(path, response).await
    }

    /// Namespace half of `create`: the manager entry only, no lease and no
    /// fh. Shared with FUSE_MKNOD (NFS re-export), whose follow-up OPEN takes
    /// the lease like any writable open.
    pub async fn create_entry(
        &self,
        path: &str,
    ) -> Result<dtfs_proto::dtfs::manager::CreateFileResponse> {
        let response = self.client.create_file(path, self.config.client.create_volume()).await;
        // An older listing may have a deleted file's size under this name.
        self.recent_writes.insert(path.to_string(), Instant::now());
        let response = response.with_context(|| format!("create_file failed for {path}"))?;

        if !response.success {
            bail!("manager rejected file creation for {path}");
        }

        info!(
            path,
            chunk_size = response.chunk_size,
            volume_id = %response.volume_id,
            "file created"
        );
        Ok(response)
    }

    async fn open_created(
        &self,
        path: &str,
        response: dtfs_proto::dtfs::manager::CreateFileResponse,
    ) -> Result<u64> {
        let fh = self.next_fh.fetch_add(1, Ordering::Relaxed);
        // Bug X — owner_id carries DC as a 4th field for the topology view.
        let owner_id = if let Some(o) = shared_lease_owner(&self.open_lease_owners(), path) {
            o
        } else if self.client_location.datacenter.is_empty() {
            format!("{}{}", self.lease_owner_prefix, fh)
        } else {
            format!(
                "{}{}:{}",
                self.lease_owner_prefix, fh, self.client_location.datacenter
            )
        };
        let sent = Instant::now();
        let lease_resp = self
            .client
            .acquire_write_lease(path, &owner_id, WRITE_LEASE_MS)
            .await
            .with_context(|| format!("acquire_write_lease({path}) on create"))?;
        if !lease_resp.granted {
            return Err(anyhow::Error::new(LeaseBusy {
                path: path.to_string(),
                conflict_owner: lease_resp.conflict_owner,
                expires_at_ms: lease_resp.conflict_expires_at_ms,
            }));
        }

        // The manager keeps a populated file another client just created and
        // filled: seed from its real snapshot so a partial write RMWs it.
        let fetch = self.commit_tracker.begin_fetch(path);
        let fetched = self.fetch_file_locations(path).await.ok().filter(|l| !l.chunks.is_empty());
        let committed_any = fetched
            .as_ref()
            .map(|l| committed_any_from_created_snapshot(l.chunks.len()))
            .unwrap_or_else(|| committed_any_on_open(true));
        let snapshot = fetched.unwrap_or_else(|| FileLocations {
            total_size: 0,
            chunks: Vec::new(),
            volume_id: response.volume_id,
            chunk_size: response.chunk_size,
            // Newly-created file: timestamps will be filled in on the
            // next getattr/lookup once metadata round-trips back from
            // the manager. 0 means "use UNIX_EPOCH for now".
            created_at_ms: 0,
            modified_at_ms: 0,
            is_directory: false,
            is_symlink: false,
            fill: None,
        });
        self.open_files.insert(
            fh,
            OpenFile {
                path: path.to_string(),
                flags: OpenFlags::ReadWrite,
                locations: Some(Arc::new(snapshot)),
                chunk_size: response.chunk_size,
                lease_id: Some(lease_resp.lease_id),
                lease_deadline: Some(lease_deadline_from(sent)),
                lease_owner_id: Some(owner_id),
                committed_any,
                last_read_chunk: None,
                viewer_transition_seen: false,
                bytes_read_on_fh: 0,
                holes_confirmed: None,
                eof_refetch_at: None,
                write_error: None,
                failed_chunks: Vec::new(),
                close_seen: false,
                untracked: false,
            },
        );
        self.inherit_bg_failure(fh);
        // Checked after the insert: a later commit sees this handle in its
        // merge loop; an earlier one changed the generation.
        if !fetch.may_install() {
            self.invalidate_fh_locations(fh);
        }

        Ok(fh)
    }

    /// Delete a file from the DTFS namespace.
    #[instrument(skip(self), fields(path = %path))]
    pub async fn unlink(&self, path: &str) -> Result<()> {
        // Held across the bg wait, delete and detach: no write on a still
        // attached fh can start a new batch meanwhile (as in truncate).
        let guard = self.path_guard(path).await;
        let res = self.unlink_inner(path).await;
        self.drop_path_guard(path, guard);
        res
    }

    async fn unlink_inner(&self, path: &str) -> Result<()> {
        // A background batch commits by path: let it land in the old file
        // before the name can be deleted and re-created.
        self.wait_bg_uploads(path).await;
        self.bg_doom.remove(path);
        let response = self
            .client
            .delete_file(path)
            .await
            .with_context(|| format!("delete_file failed for {path}"))?;

        if !response.success {
            bail!("manager rejected file deletion for {path}");
        }

        // Invalidate caches.
        self.metadata_cache.remove(path);
        self.write_buffer.remove(path);
        self.detach_handles(path);

        info!(path, "file deleted");
        Ok(())
    }

    /// Create a directory in the DTFS namespace.
    ///
    /// Directories in DTFS are implicit (path-prefix based), but we still
    /// notify the manager to create the directory entry for listing purposes.
    #[instrument(skip(self), fields(path = %path))]
    pub async fn mkdir(&self, path: &str) -> Result<()> {
        // Ensure the path ends with "/" to signal directory semantics.
        let dir_path = if path.ends_with('/') {
            path.to_string()
        } else {
            format!("{path}/")
        };

        // Use create_file with a directory marker. The manager interprets
        // paths ending in "/" as directory entries.
        let response = self
            .client
            .create_file(&dir_path, self.config.client.create_volume())
            .await
            .with_context(|| format!("mkdir failed for {path}"))?;

        if !response.success {
            bail!("manager rejected directory creation for {path}");
        }

        info!(path, "directory created");
        Ok(())
    }

    /// Return cluster-wide (total_bytes, used_bytes, file_count) for
    /// `statvfs` (F-038). Falls back to an error if the manager is down.
    pub async fn cluster_capacity(&self) -> Result<(u64, u64, u64)> {
        self.client.cluster_capacity().await
    }

    /// Logical size of the file behind `fh`: manager size or buffered end,
    /// whichever is larger (fallocate must only ever grow from this).
    pub async fn logical_size(&self, fh: u64) -> Result<u64> {
        let path = self
            .open_files
            .get(&fh)
            .map(|f| f.path.clone())
            .context("invalid fh")?;
        // Fresh manager fetch (never the metadata cache); a failure is an
        // error, not a guess, since a too-small size would shrink the file.
        self.metadata_cache.remove(&path);
        self.size_floor(&path, async { Ok::<_, anyhow::Error>(self.fetch_file_attrs(&path).await?.total_size) })
            .await
    }

    /// max(manager size from `manager`, buffered end, handle sizes) of `path`.
    /// Buffer + in-flight are read BEFORE the fetch and the handles: a batch
    /// that retires meanwhile is in the fetch (committed) or the handles
    /// (merged before the overlay drops).
    async fn size_floor(&self, path: &str, manager: impl std::future::Future<Output = Result<u64>>) -> Result<u64> {
        let buffered = self.write_buffer.visible_size(path);
        let manager = manager.await?;
        let handle_sizes: Vec<u64> = self
            .open_files
            .iter()
            .filter(|e| e.value().path == path)
            .filter_map(|e| e.value().locations.as_ref().map(|l| l.total_size))
            .collect();
        Ok(authoritative_size(manager, buffered, &handle_sizes))
    }

    /// Update the manager-side logical size (F-033 fallocate / F-037
    /// truncate-grow helper). Drops the on-disk write buffer if the new
    /// size shrinks below buffered EOF.
    pub async fn set_size(&self, fh: u64, new_size: u64) -> Result<()> {
        let path = self
            .open_files
            .get(&fh)
            .map(|f| f.path.clone())
            .context("invalid fh")?;
        // Counts as a commit (as in truncate), so a fetch overlapping the
        // size change is never installed with the old size.
        let commit = self.commit_tracker.begin(&path);
        self.client
            .set_file_size(&path, new_size)
            .await
            .inspect_err(|e| self.stale_if_maybe_applied(&path, e))
            .with_context(|| format!("set_size {new_size} failed for {path}"))?;
        self.metadata_cache.remove(&path);
        self.apply_size_change(&path, new_size, commit.exclusive());
        Ok(())
    }

    /// Handle snapshots after a SetFileSize of `path` to `new_size`. A grow
    /// (at or above every handle's size) under an exclusive commit slot
    /// drops no chunks: the snapshots only take the new size, copy-on-write
    /// (holders of one Arc keep sharing one). Otherwise (shrink, overlapped)
    /// `None`: the next write()/read() refetches.
    fn apply_size_change(&self, path: &str, new_size: u64, exclusive: bool) {
        let grow = exclusive
            && self.open_files.iter().all(|e| {
                e.value().path != path || e.value().locations.as_ref().map_or(true, |l| l.total_size <= new_size)
            });
        if !grow {
            self.invalidate_handle_locations(path);
            return;
        }
        let mut done: Vec<(Weak<FileLocations>, Arc<FileLocations>)> = Vec::new();
        for mut e in self.open_files.iter_mut() {
            if e.value().path != path {
                continue;
            }
            let Some(cur) = e.value_mut().locations.as_mut() else { continue };
            if let Some(new) = merged_of(&done, &Arc::downgrade(cur)) {
                *cur = new;
                continue;
            }
            let old = Arc::downgrade(cur);
            let l = Arc::make_mut(cur);
            // max: a commit merged meanwhile never shrinks back.
            l.total_size = l.total_size.max(new_size);
            done.push((old, cur.clone()));
        }
    }

    /// F-037 — truncate. `new_size = 0` is the SQLite journal-recycle case.
    /// Shrink drops trailing chunks; grow extends sparsely.
    #[instrument(skip(self), fields(path = %path, new_size))]
    pub async fn truncate(
        &self,
        path: &str,
        _fh: Option<u64>,
        new_size: u64,
    ) -> Result<()> {
        // A bare path truncate (no writable handle) of an unaligned shrink
        // opens a temporary internal writer so the tail chunk is rewritten
        // through the normal lease + commit path, then released.
        let writer = self.has_writable_handle(path);
        let mut temp_fh = None;
        if !writer {
            // Decides the tail rewrite from the size: guarded like the seed.
            let (before, _fetch) = self
                .quiet_fetch(path)
                .await
                .with_context(|| format!("truncate: locations for {path}"))?;
            let cs = self.resolve_chunk_size(&before);
            if truncate_needs_temp_writer(false, before.total_size, new_size, cs) {
                temp_fh = Some(
                    self.open_with_append(path, OpenFlags::ReadWrite, false)
                        .await
                        .with_context(|| format!("truncate: temp writer for {path}"))?,
                );
            }
        }
        let guard = self.path_guard(path).await;
        self.wait_bg_uploads(path).await;
        let res = self.truncate_inner(path, new_size, writer || temp_fh.is_some()).await;
        self.recent_writes.insert(path.to_string(), Instant::now());
        self.drop_path_guard(path, guard);
        if let Some(fh) = temp_fh {
            let rel = self.release(fh).await;
            res?;
            return rel;
        }
        res
    }

    async fn truncate_inner(&self, path: &str, new_size: u64, writer: bool) -> Result<()> {
        // A shrink to a non-chunk-aligned size leaves the old tail bytes in
        // the cluster's tail chunk. Read that chunk (clamped to the new EOF)
        // BEFORE mutating the manager, so a read failure leaves the file
        // untouched, and re-buffer it below so the normal commit path
        // rewrites it zero-trimmed. Only with a writable handle: the buffer
        // is flushed by a writable fh's flush/release, and without one the
        // seeded bytes would be stranded (`truncate` supplies a temporary
        // writer for the bare-path case).
        let mut tail_seed: Option<(u64, Bytes, bool)> = None;
        if writer {
            // Seeds the tail chunk: guarded fetch (waits out in-flight
            // commits), never a snapshot older than one of them.
            let (before, _fetch) = self
                .quiet_fetch(path)
                .await
                .with_context(|| format!("truncate: locations for {path}"))?;
            let chunk_size = self.resolve_chunk_size(&before);
            if let Some((idx, _keep)) = tail_rewrite_target(before.total_size, new_size, chunk_size)
            {
                if self.write_buffer.chunk_needs_seed(path, idx as u32) {
                    if let Some(b) = self
                        .read_seed_bytes(path, &before, idx, chunk_size, new_size)
                        .await?
                    {
                        tail_seed = Some((idx, b, before.chunk_at(idx).is_none()));
                    }
                }
            }
        }
        {
            // Counts as a commit, so a fetch overlapping the size change is
            // never installed (it would resurrect truncated bytes).
            let _commit = self.commit_tracker.begin(path);
            self.client
                .set_file_size(path, new_size)
                .await
                .inspect_err(|e| self.stale_if_maybe_applied(path, e))
                .with_context(|| format!("truncate failed for {path}"))?;
        }
        // CO-1-8 (b): clear buffered writes AT OR ABOVE the new EOF but keep
        // buffered bytes below it. Removing the whole buffer (the old
        // behaviour) lost un-flushed writes that the truncation never deleted.
        self.write_buffer.truncate(path, new_size);
        self.clip_failed_chunks(path, new_size);
        match tail_seed {
            Some((idx, bytes, true)) => self.write_buffer.seed_hole(path, idx as u32, &bytes),
            Some((idx, bytes, false)) => self.write_buffer.seed_chunk(path, idx as u32, &bytes),
            None => {}
        }
        // Refresh cached locations on every handle of the path (seed reads
        // clamp to `locations.total_size`, so a stale size would resurrect
        // truncated bytes). Same overlap guard as any re-fetch.
        match self.refetch_locations(path).await {
            Ok(_) => {}
            Err(e) => {
                // A stale larger snapshot would resurrect truncated bytes;
                // None makes write()/read() refetch first.
                error!(path, error = %e, "post-truncate locations refresh failed; marking handle locations stale");
                self.invalidate_handle_locations(path);
            }
        }
        Ok(())
    }

    /// F-034 — rename a file (atomic) in the manager namespace.
    #[instrument(skip(self), fields(from = %from, to = %to))]
    pub async fn rename(&self, from: &str, to: &str) -> Result<()> {
        // Close commits (another fd's FLUSH) and the async timer are not
        // serialised with rename by the kernel. Hold the guard of `from` and
        // of every open writer at or below `from` or `to` (sorted: one global
        // order, no deadlock) so no commit runs across the rename and the
        // buffer/handle re-key.
        let mut guards = Vec::new();
        let open: Vec<(String, OpenFlags)> = self
            .open_files
            .iter()
            .map(|e| (e.value().path.clone(), e.value().flags))
            .collect();
        for p in rename_lock_paths(&open, from, to) {
            let g = self.path_guard(&p).await;
            guards.push((p, g));
        }
        // No background upload may commit or restore across the re-key.
        for (p, _) in &guards {
            self.wait_bg_uploads(p).await;
            self.bg_doom.remove(p);
        }
        let res = self.rename_inner(from, to).await;
        for (p, g) in guards {
            self.drop_path_guard(&p, g);
        }
        res
    }

    async fn rename_inner(&self, from: &str, to: &str) -> Result<()> {
        let res = self.client.rename_file(from, to).await;
        // An older listing has the replaced file's size under `to`, and
        // (directory rename) is read on under the new names below it.
        let below: Vec<(String, Instant)> = self
            .recent_writes
            .iter()
            .filter_map(|e| Some((rekey_path(e.key(), from, to)?, *e.value())))
            .collect();
        for (p, at) in below {
            self.recent_writes.insert(p, at);
        }
        self.recent_writes.insert(to.to_string(), Instant::now());
        res.with_context(|| format!("rename {from} -> {to}"))?;
        // Invalidate the cache for the exact paths and (directory rename)
        // everything below either prefix.
        self.metadata_cache
            .retain(|k, _| rekey_path(k, from, "").is_none() && rekey_path(k, to, "").is_none());
        // Writers open on the replaced destination must never commit into
        // the replacement: detach them (their unflushed bytes are dropped).
        self.write_buffer.remove(to);
        self.detach_handles(to);
        // Move unflushed bytes with the file (a.part -> a keeps its data).
        self.write_buffer.rename(from, to);
        // Re-key open files at or below the old path.
        for mut entry in self.open_files.iter_mut() {
            if let Some(np) = rekey_path(&entry.value().path, from, to) {
                entry.value_mut().path = np;
            }
        }
        Ok(())
    }

    /// Move every handle at or under `target` to a detached path (see
    /// `detached_handle_path`); their commits then fail instead of landing
    /// in whatever now lives at `target`.
    fn detach_handles(&self, target: &str) {
        let tag = self.next_fh.fetch_add(1, Ordering::Relaxed);
        for mut entry in self.open_files.iter_mut() {
            if let Some(np) = detached_handle_path(&entry.value().path, target, tag) {
                warn!(path = %entry.value().path, "open handle detached: its path was replaced or deleted");
                entry.value_mut().path = np;
            }
        }
    }

    /// F-035 — create a symbolic link.
    pub async fn symlink(&self, path: &str, target: &str) -> Result<()> {
        self.client.symlink(path, target).await
            .with_context(|| format!("symlink {path} -> {target}"))?;
        Ok(())
    }

    /// F-035 — read a symbolic link's target.
    pub async fn readlink(&self, path: &str) -> Result<String> {
        self.client.readlink(path).await
            .with_context(|| format!("readlink {path}"))
    }

    /// F-036 — create a hard link from src to dst.
    pub async fn link(&self, src: &str, dst: &str) -> Result<FileAttr> {
        let res = self.client.link_file(src, dst).await;
        // As in create_entry.
        self.recent_writes.insert(dst.to_string(), Instant::now());
        res.with_context(|| format!("link {src} -> {dst}"))?;
        let fetch = self.commit_tracker.begin_fetch(dst);
        let locs = self.fetch_file_attrs(dst).await?;
        let attr = file_attr_from_locations(&locs);
        if let Some(l) = gated_snapshot(Arc::new(locs), fetch.may_install()) {
            self.cache_metadata(dst, l);
        }
        Ok(attr)
    }

    // -----------------------------------------------------------------------
    // Internal helpers
    // -----------------------------------------------------------------------

    /// Fetch file locations from the manager (no caching).
    async fn fetch_file_locations(&self, path: &str) -> Result<FileLocations> {
        self.fetch_locations(path, false).await
    }

    /// #135: attributes only (size, times, kind, volume); `chunks` is empty
    /// (or whatever an older manager sends). Never install it on a handle.
    async fn fetch_file_attrs(&self, path: &str) -> Result<FileLocations> {
        self.fetch_locations(path, true).await
    }

    async fn fetch_locations(&self, path: &str, omit_chunks: bool) -> Result<FileLocations> {
        #[cfg(test)]
        if let Some(hook) = self.locations_fetch_hook.lock().unwrap().as_ref() {
            if omit_chunks {
                self.attr_only_fetches.fetch_add(1, Ordering::Relaxed);
            }
            return Ok(hook(path));
        }
        let response = self
            .client
            .get_file_locations_opt(path, omit_chunks)
            .await
            .with_context(|| format!("get_file_locations failed for {path}"))?;

        let chunks: Vec<ChunkInfo> = response
            .chunks
            .into_iter()
            .map(|c| {
                // CO-3-10: convert the manager's per-replica proto Locations
                // (positionally aligned with node_addresses) into topology
                // Locations and learn them into known_locations so read
                // selection can rank by distance + read_location_priority.
                // An older manager sends no node_locations (or fewer than
                // node_addresses); a missing/all-empty entry is skipped, so
                // that replica's location stays unknown (pre-CO-3-10 order).
                let node_locations: Vec<Location> = c
                    .node_locations
                    .into_iter()
                    .map(|l| Location::new(&l.region, &l.datacenter, &l.rack, &l.host))
                    .collect();
                learn_locations(&self.known_locations, &c.node_addresses, &node_locations);
                ChunkInfo {
                    chunk_id: c.chunk_id,
                    size: c.size,
                    node_addresses: c.node_addresses,
                    node_tiers: c.node_tiers,
                    // REV-2-1 — carry the manager's label. An older manager
                    // sends 0 for every entry; `indices_are_authoritative`
                    // spots that and keeps the positional fallback.
                    chunk_index: Some(c.chunk_index),
                }
            })
            .collect();
        let mut chunks = chunks;
        sort_chunks_by_index(&mut chunks);

        // Use the chunk_size the manager returned; fall back to 128 MiB only
        // when the field is absent (e.g. talking to an older manager build).
        let chunk_size = if response.chunk_size > 0 {
            response.chunk_size
        } else {
            128 * 1024 * 1024
        };

        // CR-6-4 (FUSE-6) — the manager now returns the file's actual
        // volume_id (proto field 8). An older manager sends "" (field
        // absent); in that case, KEEP whatever volume_id this path
        // already believes rather than silently falling back to
        // "default", which would apply the wrong volume's RF/tier/
        // anchor on every subsequent write. The refresh call sites in
        // `flush()`/`truncate()` invalidate `metadata_cache` BEFORE
        // calling this, so the fallback checks any still-open
        // `OpenFile` for this path first (its `locations` isn't
        // cleared by that invalidation) and only then the metadata
        // cache; a path never seen before falls back to "default".
        let existing_volume_id = self
            .open_files
            .iter()
            .find_map(|e| {
                if e.value().path == path {
                    e.value().locations.as_ref().map(|l| l.volume_id.clone())
                } else {
                    None
                }
            })
            .or_else(|| self.get_cached_metadata(path).map(|loc| loc.volume_id.clone()));
        let volume_id =
            resolve_refreshed_volume_id(&response.volume_id, existing_volume_id.as_deref());

        Ok(FileLocations {
            total_size: response.total_size,
            chunks,
            volume_id,
            chunk_size,
            created_at_ms: response.created_at_ms,
            modified_at_ms: response.modified_at_ms,
            is_directory: response.is_directory,
            is_symlink: response.is_symlink,
            fill: (!response.fill_node_addr.is_empty() && !response.fill_tier.is_empty()).then(|| FillTarget {
                node_id: response.fill_node_id,
                addr: response.fill_node_addr,
                tier: response.fill_tier,
            }),
        })
    }

    /// Get cached metadata if it exists and hasn't expired.
    fn get_cached_metadata(&self, path: &str) -> Option<Arc<FileLocations>> {
        let m = crate::metrics::fm();
        let Some(entry) = self.metadata_cache.get(path) else {
            m.meta_miss.inc();
            return None;
        };
        let (locations, cached_at) = entry.value();
        if cached_at.elapsed() < self.metadata_ttl {
            m.meta_hit.inc();
            Some(locations.clone())
        } else {
            // Expired — remove from cache.
            drop(entry);
            self.metadata_cache.remove(path);
            m.meta_miss.inc();
            None
        }
    }

    /// Store metadata in the cache. CR-6-5 (FUSE-5): bounds the cache at
    /// `METADATA_CACHE_MAX_ENTRIES` by evicting the oldest-inserted paths
    /// first (FIFO, not strict LRU — simplest correct structure for a
    /// getattr-heavy scan workload, per CLAUDE.md § B.1's "smallest fix").
    /// Before this, a Plex library scan pinned one full chunk-location list
    /// per path ever stat'ed, unboundedly.
    fn cache_metadata(&self, path: &str, locations: Arc<FileLocations>) {
        self.metadata_cache
            .insert(path.to_string(), (Arc::new(without_chunks(&locations)), Instant::now()));
        let mut order = self.metadata_cache_order.lock().unwrap();
        order.push_back(path.to_string());
        evict_metadata_cache(&self.metadata_cache, &mut order, METADATA_CACHE_MAX_ENTRIES);
    }

    /// CR-6-5 (FUSE-5) — return this client's configured metadata TTL, so
    /// the sweep task in `main.rs` can run on the same cadence entries
    /// naturally expire.
    pub fn metadata_ttl(&self) -> Duration {
        self.metadata_ttl
    }

    /// Per-file dirty cap derived from `write.flush_batch_chunks` (startup warn).
    pub fn dirty_cap(&self) -> usize {
        self.write_buffer.dirty_cap()
    }

    /// Gauge: write-buffer bytes of the process, buffered + in flight
    /// (`WriteBuffer::total_bytes`; memory ladder log).
    pub fn write_buffer_bytes(&self) -> usize {
        self.write_buffer.total_bytes()
    }

    /// Global write budget (`write_budget_bytes`), `None` without a `[memory]` cap.
    pub fn write_budget(&self) -> Option<usize> {
        self.write_budget
    }

    /// CR-6-5 (FUSE-5) — remove every `metadata_cache` entry whose TTL has
    /// elapsed. `get_cached_metadata` already does this lazily per-path on
    /// read, but a path that stops being read (e.g. Plex finished scanning
    /// it) would otherwise pin its full chunk-location list forever;
    /// called periodically from `main.rs` on the `metadata_ttl` cadence.
    pub fn sweep_expired_metadata_cache(&self) {
        sweep_expired_metadata_cache_entries(&self.metadata_cache, self.metadata_ttl);
        self.recent_writes.retain(|_, at| at.elapsed() < RECENT_WRITES_KEEP);
        self.sample_gauges();
    }

    /// Cache and write-buffer sizes against their bounds, at most once a
    /// second (piggybacks on the metadata sweep tick).
    fn sample_gauges(&self) {
        if !crate::metrics::gauges_due() {
            return;
        }
        let m = crate::metrics::fm();
        m.meta_entries.set(self.metadata_cache.len() as i64);
        m.dirty_bytes.set(self.write_buffer.total_bytes() as i64);
        m.dirty_cap_bytes.set(self.write_buffer.dirty_cap() as i64);
        let ra = self.readahead.cache_controller();
        m.ra_cache_bytes.set(ra.cache_bytes() as i64);
        m.ra_budget_bytes.set(ra.current_budget() as i64);
        m.ra_pending.set(ra.pending_len() as i64);
        if let Some(lc) = &self.local_cache {
            m.disk_cache_bytes.set(lc.current_bytes() as i64);
            m.disk_cache_max_bytes.set(lc.max_bytes() as i64);
        }
    }

    /// Resolve the logical chunk size for a file.
    ///
    /// Uses the value returned by the manager in `GetFileLocationsResponse`
    /// (now stored in `FileLocations.chunk_size`). Falls back to 128 MiB only
    /// when the field was absent (fix for issue #13 — previously always
    /// returned 128 MiB, making byte-offset → chunk-index mapping wrong for
    /// any volume configured with a different chunk size).
    fn resolve_chunk_size(&self, locations: &FileLocations) -> u64 {
        if locations.chunk_size > 0 {
            locations.chunk_size
        } else {
            128 * 1024 * 1024
        }
    }

    /// CR-6-6 (FUSE-9) — extracted foreground fetch loop: try each
    /// candidate node in order, bounded per-replica by
    /// `client.chunk_read_timeout_secs` (0 = unbounded, FUSE-HOL),
    /// returning the serving node's address + bytes on the first success.
    /// Shared by the single-flight Owner and by a Waiter whose Owner's
    /// fetch failed (fallback: fetch it ourselves rather than fail the
    /// read outright).
    /// FUSE-1 — take the write lease on `path` back under this handle's
    /// own `owner_id` after a renewal reported it gone. The manager grants
    /// a fresh lease when nobody else holds one (or re-issues ours when
    /// the same owner still does), and we store the new token/expiry on
    /// the fh so subsequent renewals validate. `Err` only when another
    /// writer holds the path (`LeaseBusy`) or the manager is unreachable.
    async fn reacquire_write_lease(
        &self,
        fh: u64,
        path: &str,
        owner_id: Option<&str>,
    ) -> Result<()> {
        if is_detached_path(path) {
            bail!("handle {fh} was detached (its path was replaced or deleted); not re-acquiring a lease");
        }
        let owner_id = owner_id
            .ok_or_else(|| anyhow::anyhow!("no lease owner recorded for fh {fh}"))?;
        let sent = Instant::now();
        #[cfg(test)]
        let hooked = self.lease_acquire_hook.lock().unwrap().as_ref().map(|h| h());
        #[cfg(not(test))]
        let hooked = None;
        let resp = match hooked {
            Some(r) => r,
            None => self
                .client
                .acquire_write_lease(path, owner_id, WRITE_LEASE_MS)
                .await
                .with_context(|| format!("re-acquire write lease for {path}"))?,
        };
        if !resp.granted {
            return Err(anyhow::Error::new(LeaseBusy {
                path: path.to_string(),
                conflict_owner: resp.conflict_owner,
                expires_at_ms: resp.conflict_expires_at_ms,
            }));
        }
        // #134: a new lease id means ours was gone (expiry, delete, rename
        // over the path) and another client may have written in between.
        // Writing on from this handle's snapshot would overwrite that.
        let old_id = self.open_files.get(&fh).and_then(|f| f.lease_id.clone());
        if old_id.as_deref() != Some(resp.lease_id.as_str()) {
            if let Err(e) = self.check_unchanged_since_snapshot(fh, path).await {
                if let Err(re) = self.client.release_write_lease(path, &resp.lease_id).await {
                    debug!(path, error = %re, "releasing the refused re-acquired lease failed; it expires");
                }
                return Err(e);
            }
        }
        self.adopt_reacquired_lease(owner_id, &resp.lease_id, lease_deadline_from(sent));
        tracing::warn!(
            path = %path,
            owner = %owner_id,
            "FUSE-1: write lease had lapsed; re-acquired under the same owner"
        );
        Ok(())
    }

    /// After a fresh lease grant: Err if the file on the manager is not the
    /// one `fh`'s snapshot shows (`file_changed_under_lease`). No snapshot:
    /// nothing to compare, Ok.
    async fn check_unchanged_since_snapshot(&self, fh: u64, path: &str) -> Result<()> {
        // Before any snapshot read: a commit that merges after it is seen.
        // Not quiet_fetch: the caller may hold its own commit slot.
        let fetch = self.commit_tracker.begin_fetch(path);
        if self.open_files.get(&fh).is_none_or(|f| f.locations.is_none()) {
            debug!(path, fh, "fresh lease grant on a handle without snapshot; not compared");
            return Ok(());
        }
        let fresh = self.fetch_file_locations(path).await?;
        // In-flight set first, then the snapshot: a commit gone from the set
        // merged into the handles (or set them None) before it ended.
        let in_flight = self.commit_tracker.in_flight_chunks(path);
        let Some(snap) = self.open_files.get(&fh).and_then(|f| f.locations.clone()) else {
            debug!(path, fh, "handle snapshot went stale during the check; not compared");
            return Ok(());
        };
        if file_changed_under_lease(&snap, &fresh, in_flight.as_deref(), fetch.may_install()) {
            warn!(path, fh, "file changed while the write lease was lost; refusing to write on from a stale snapshot");
            bail!("{path}: file changed while the write lease was lost; not writing on top of it");
        }
        Ok(())
    }

    /// Per-(tier, DC) metric handles for the replica at `addr`.
    fn src_metrics(&self, addr: &str, replicas: &[(String, String)]) -> Arc<crate::metrics::SrcMetrics> {
        let tier = replicas.iter().find(|(a, _)| a == addr).map_or("", |(_, t)| t.as_str());
        let dc = self.known_locations.get(addr).map(|l| l.datacenter.clone()).unwrap_or_default();
        crate::metrics::fm().src(tier, &dc)
    }

    async fn fetch_chunk_from_candidates(
        &self,
        candidates: &[String],
        replicas: &[(String, String)],
        chunk_id: &str,
        track: bool,
        scanner: bool,
    ) -> Result<(String, bytes::Bytes)> {
        let fetch_timeout_secs = self.config.client.chunk_read_timeout_secs;
        let mut last_err: Option<anyhow::Error> = None;
        let fm = crate::metrics::fm();
        for (i, cand) in candidates.iter().enumerate() {
            let src = self.src_metrics(cand, replicas);
            if i == 0 {
                src.chosen.inc(); // the replica select_read_replica ranked first
            }
            let t0 = Instant::now();
            let fetch = self.client.read_chunk_as(cand, chunk_id, track, scanner);
            let result = if fetch_timeout_secs == 0 {
                fetch.await
            } else {
                match tokio::time::timeout(
                    std::time::Duration::from_secs(fetch_timeout_secs),
                    fetch,
                )
                .await
                {
                    Ok(r) => r,
                    Err(_) => {
                        tracing::warn!(
                            chunk_id = %chunk_id,
                            node = %cand,
                            timeout_secs = fetch_timeout_secs,
                            "FUSE-HOL: chunk fetch timed out, failing over to next replica"
                        );
                        last_err = Some(anyhow::anyhow!(
                            "chunk fetch from {cand} timed out after {fetch_timeout_secs}s"
                        ));
                        self.failed_replicas.insert(cand.clone(), Instant::now());
                        src.get_fail.inc();
                        fm.failover_timeout.inc();
                        continue;
                    }
                }
            };
            match result {
                Ok(d) => {
                    self.failed_replicas.remove(cand);
                    src.get_us.observe_duration(t0.elapsed());
                    src.get_bytes.add(d.len() as u64);
                    return Ok((cand.clone(), d));
                }
                Err(e) => {
                    src.get_fail.inc();
                    if e.downcast_ref::<dtfs_client::client::IntegrityFaultError>().is_some() {
                        fm.verify_fail.inc();
                        fm.failover_integrity.inc();
                    } else {
                        fm.failover_error.inc();
                    }
                    if fetch_error_demotes_node(&e) {
                        self.failed_replicas.insert(cand.clone(), Instant::now());
                    }
                    // Bug BC-9 — distinguish a verify_on_read integrity
                    // fault from a transport error so operators see
                    // corruption fail-over clearly.
                    if e.downcast_ref::<dtfs_client::client::IntegrityFaultError>()
                        .is_some()
                    {
                        tracing::warn!(
                            chunk_id = %chunk_id,
                            node = %cand,
                            error = %e,
                            "Bug BC-9: integrity fault on replica, failing over to next"
                        );
                    } else {
                        tracing::warn!(
                            chunk_id = %chunk_id,
                            node = %cand,
                            error = %e,
                            "replica read failed, trying next"
                        );
                    }
                    last_err = Some(e);
                }
            }
        }
        Err(last_err.unwrap_or_else(|| {
            anyhow::anyhow!(
                "no replicas available for chunk {} (candidates exhausted)",
                chunk_id
            )
        }))
    }

    /// U4: ordered read candidates for one chunk. The first element is the
    /// U4-preferred replica (configured `read_location_priority` -> physical
    /// distance -> warm-over-cold tier tie-break); the remaining elements are
    /// distance-ordered fallback (P0-2), so a read that fails the preferred
    /// replica still walks the rest nearest-first.
    fn read_candidates(&self, chunk: &ChunkInfo) -> Vec<String> {
        let addresses = &chunk.node_addresses;
        if addresses.len() <= 1 {
            return addresses.to_vec();
        }

        let known: HashMap<String, Location> = addresses
            .iter()
            .filter_map(|addr| {
                self.known_locations
                    .get(addr)
                    .map(|loc| (addr.clone(), loc.clone()))
            })
            .collect();

        let replicas = chunk.replicas_with_tiers();
        let preferred = dtfs_client::location::select_read_replica(
            Some(&self.client_location),
            &replicas,
            &known,
            &self.config.read_location_priority,
        );

        // Distance-ordered fallback for the remaining replicas.
        let mut ordered = dtfs_client::location::sort_nodes_by_distance(
            Some(&self.client_location),
            addresses,
            &known,
        );
        if let Some(winner) = preferred {
            // Hoist the U4 winner to the front, keeping the rest's order.
            ordered.retain(|a| a != &winner);
            ordered.insert(0, winner);
        }
        demote_failed(ordered, &self.failed_replicas, Instant::now())
    }

    /// Flush chunk segments to the cluster.
    ///
    /// Allocates placements from the manager and writes each segment to
    /// the assigned data node. On success returns the committed chunks as
    /// `ChunkInfo`s for `mark_committed_and_refresh` (`None` when the commit
    /// was lease-less) plus the commit's tracker slot, held until the merge.
    /// `turn`: a background batch `(bg_uploads key, id)` uploads at once but
    /// commits only in its turn (`wait_commit_turn`).
    async fn flush_segments_to_cluster(
        &self,
        fh: u64,
        path: &str,
        segments: &[crate::writebuf::ChunkSegment],
        turn: Option<(&str, u64)>,
    ) -> Result<Committed<'_>> {
        if segments.is_empty() {
            return Ok(Committed { chunks: Some(Vec::new()), token: None });
        }

        // R2 (FUSE-7(c)) — refuse up front to commit a segment that starts
        // mid-chunk (`offset_in_chunk > 0`, or equivalently `needs_seed`):
        // the data node stores whatever bytes it's handed as the chunk's
        // WHOLE content starting at byte 0, so a segment that only covers
        // a sub-range would land shifted by `offset_in_chunk` — this is
        // reachable whenever `write()`'s RMW seed was skipped (no cached
        // `locations_snapshot`, no `chunk_at(idx)` entry, or an empty
        // `node_addresses` list), not just on a seed I/O error. Every
        // caller of this method already `restore_segments`s on `Err`, so
        // refusing here trades silent corruption for EIO with the bytes
        // intact for a retry.
        if let Err(msg) = segments_committable(segments, |i| self.chunk_exists_on_cluster(path, i)) {
            warn!(path, error = %msg, "refusing to commit a partial (needs_seed) segment");
            return Err(anyhow::anyhow!(msg));
        }
        // FUSE-1: a doomed batch must not commit; do not upload it either
        // (up to a whole batch of orphans, over the anchor link).
        let doomed = || turn.is_some_and(|(key, id)| self.bg_is_doomed(key, id));
        if doomed() {
            return Err(doomed_batch_err(path, turn, true));
        }

        // Determine the volume_id. Check if we have it cached from an
        // open file handle, otherwise default.
        let volume_id = self
            .find_volume_id_for_path(path)
            .unwrap_or_else(|| "default".to_string());

        // Bug AV (AV-3-2) — translate the FUSE write config to a
        // proto-friendly tier hint. `Cold` keeps the legacy
        // behaviour (empty string = "no preference, use volume
        // default"); `NearestWarm` sends `"warm"` so the manager
        // honours the hint if a healthy warm node exists in the
        // client's DC.
        let preferred_tier: &str = match self.config.write.effective_first_write_tier() {
            dtfs_common::config::FirstWriteTier::Cold => "",
            dtfs_common::config::FirstWriteTier::NearestWarm => "warm",
        };

        // Request placements from the manager.
        let alloc_response = self
            .client
            .allocate_chunks_with_hint(
                path,
                segments.len() as u32,
                &volume_id,
                preferred_tier,
            )
            .await
            .with_context(|| format!("allocate_chunks failed for {path}"))?;

        if alloc_response.placements.len() < segments.len() {
            bail!(
                "manager returned fewer placements than requested ({} < {})",
                alloc_response.placements.len(),
                segments.len()
            );
        }
        let placements = &alloc_response.placements;
        let first_ack_floor = alloc_response.ack_floor;
        let first_anchor_addrs = &alloc_response.anchor_addresses;
        let volume_id = volume_id.as_str();

        // For each segment: write the chunk to the primary AND every replica
        // target the manager assigned. Wait for all writes in parallel; require
        // at least quorum (ceil(N/2)) to succeed before acking.  Each
        // successful target produces a `ChunkLocationCommit` so the manager
        // ends up with N location entries — that's what actually makes
        // replication-factor=N real (fix for F-010). The segments of the
        // batch upload concurrently; any failed segment fails the batch
        // before the single commit below.
        let concurrency = self.config.write.effective_upload_concurrency();
        let uploaded = upload_segments(segments.len(), concurrency, |i| async move {
            // Doomed mid-upload: skip the remaining puts (one warn at the turn).
            if doomed() {
                return Err(doomed_batch_err(path, turn, false));
            }
            let segment = &segments[i];
            let mut placement = placements[i].clone();
            let mut ack_floor = first_ack_floor;
            let mut anchor_addrs = first_anchor_addrs.clone();

            // Bug BU-2 — bounded reroute. If the assigned placement can't
            // accept the write because its target-tier disk is full
            // (put_chunk returns RESOURCE_EXHAUSTED), re-allocate this chunk
            // with the full node excluded and retry on a node with room,
            // instead of failing the write and unlinking the file. BU-1
            // already keeps full disks out of the ring, so this only fires
            // on the fill-mid-write race.
            const MAX_REROUTES: usize = 3;
            let mut excluded: Vec<String> = Vec::new();
            let mut reroute = 0usize;

            // CR-1-5 (DATA-5 FUSE half) — hash the segment once and send the
            // hex digest as the declared `chunk_id` on the wire, so the
            // data node's PutChunk handler (Group 4's server-side half) can
            // reject a bit-flip between this buffer and its own
            // incremental hasher instead of silently committing whatever
            // bytes arrived under a self-consistent id. Computed once per
            // segment — identical across every reroute attempt below.
            let expected_chunk_id = blake3_hex(segment.data.as_ref());

            let (successes, tier) = loop {
                let mut targets: Vec<String> =
                    Vec::with_capacity(1 + placement.replica_addresses.len());
                targets.push(placement.primary_address.clone());
                for r in &placement.replica_addresses {
                    if !targets.contains(r) {
                        targets.push(r.clone());
                    }
                }
                let rf = targets.len();
                let min_ok = put_quorum(rf, ack_floor);
                // Bug AV (AV-4-1d) — pass the manager-resolved tier through to
                // the data-node so it lands the chunk on the right tier.
                let tier = fuse_tier_for_placement(&placement.tier).to_string();

                // Issue writes in parallel — Bytes is refcounted so cloning is
                // cheap (zero-copy), so the buffer is shared across replicas.
                // #150: an unreachable target is re-put while the chunk is
                // short of quorum; `put_targets` stops waiting on a target
                // in its retry ladder once the quorum acked.
                let put = |addr: String| {
                    let client = self.client.clone();
                    let data = segment.data.clone();
                    let tier = tier.clone();
                    let expected_chunk_id = expected_chunk_id.clone();
                    let chunk_index = segment.chunk_index;
                    let src = self.src_metrics(&addr, &[(addr.clone(), tier.clone())]);
                    let len = data.len() as u64;
                    async move {
                        let t0 = Instant::now();
                        let put_resp = client
                            .write_chunk_bytes(&addr, &expected_chunk_id, volume_id, &tier, data)
                            .await
                            .inspect_err(|_| src.put_fail.inc())?;
                        src.put_us.observe_duration(t0.elapsed());
                        src.put_bytes.add(len);
                        // CR-1-5 — a data node that returns a DIFFERENT
                        // chunk_id than what we declared and hashed
                        // ourselves means the bytes it stored don't match
                        // what we sent (or it silently ignored our
                        // declared id). Never commit a location under
                        // that mismatch: treat it exactly like a failed
                        // replica so this node is excluded from `successes`
                        // and the quorum check below can still succeed on
                        // the other replicas, or fail the whole segment.
                        // Logged once by the caller ("write_chunk failed on replica").
                        if put_resp.chunk_id != expected_chunk_id {
                            bail!(
                                "chunk_id mismatch for chunk_index {} on {}: expected {}, got {}",
                                chunk_index,
                                addr,
                                expected_chunk_id,
                                put_resp.chunk_id
                            );
                        }
                        Ok(put_resp)
                    }
                };
                let anchor: Vec<bool> = targets.iter().map(|t| anchor_addrs.contains(t)).collect();
                let results = put_targets(&targets, &anchor, min_ok, PUT_RETRY_DEADLINE, put).await;
                let acked: Vec<bool> = results.iter().map(|(_, r)| r.is_ok()).collect();

                let mut successes: Vec<(String, _)> = Vec::with_capacity(rf);
                let mut last_err: Option<anyhow::Error> = None;
                let mut exhausted_addrs: Vec<String> = Vec::new();
                for (addr, res) in results {
                    match res {
                        Ok(put_resp) => successes.push((addr, put_resp)),
                        Err(e) => {
                            if is_resource_exhausted(&e) {
                                exhausted_addrs.push(addr.clone());
                            }
                            warn!(
                                chunk_index = segment.chunk_index,
                                node = %addr,
                                error = %e,
                                "write_chunk failed on replica",
                            );
                            last_err = Some(e);
                        }
                    }
                }

                if chunk_acks_ok(&acked, &anchor, min_ok) {
                    break (successes, tier);
                }
                let need_anchor = if anchor.contains(&true) { " incl. an anchor-DC target" } else { "" };

                // Shortfall — reroute only if a target was full AND we have
                // retry budget; otherwise surface the original error.
                if reroute >= MAX_REROUTES || exhausted_addrs.is_empty() {
                    return Err(last_err.unwrap_or_else(|| {
                        anyhow::anyhow!(
                            "write_chunk failed for chunk_index {}: 0/{} replicas succeeded",
                            segment.chunk_index,
                            rf
                        )
                    })
                    .context(format!(
                        "write_chunk failed for chunk_index {}: only {}/{} replicas succeeded (need {}{})",
                        segment.chunk_index,
                        successes.len(),
                        rf,
                        min_ok,
                        need_anchor
                    )));
                }

                reroute += 1;
                for a in &exhausted_addrs {
                    if !excluded.contains(a) {
                        excluded.push(a.clone());
                    }
                }
                warn!(
                    chunk_index = segment.chunk_index,
                    reroute,
                    excluded = ?excluded,
                    "Bug BU-2 rerouting chunk around full disk(s)"
                );
                let realloc = self
                    .client
                    .allocate_chunks_excluding(path, 1, &volume_id, preferred_tier, &excluded)
                    .await
                    .with_context(|| format!("BU-2 reroute allocate failed for {path}"))?;
                ack_floor = realloc.ack_floor;
                anchor_addrs = realloc.anchor_addresses;
                placement = realloc.placements.into_iter().next().with_context(|| {
                    format!(
                        "BU-2 reroute for {path} chunk {}: no eligible placement (tier exhausted)",
                        segment.chunk_index
                    )
                })?;
            };

            let info = committed_chunk_info(
                segment.chunk_index,
                &expected_chunk_id,
                successes[0].1.size,
                successes.iter().map(|(a, _)| a.clone()).collect(),
                &tier,
            );
            let mut seg_commits = Vec::with_capacity(successes.len());
            for (addr, put_resp) in successes {
                seg_commits.push(ChunkLocationCommit {
                    chunk_index: segment.chunk_index,
                    chunk_id: put_resp.chunk_id.clone(),
                    primary_address: addr,
                    size_bytes: put_resp.size,
                    // AV-4-8 — propagate the data-node's actual chosen disk_id
                    // so the manager's tiering engine resolves tier correctly.
                    disk_id: put_resp.disk_id,
                });
            }

            debug!(
                path,
                chunk_index = segment.chunk_index,
                "chunk written to cluster",
            );
            Ok((info, seg_commits))
        })
        .await?;

        let mut commits: Vec<ChunkLocationCommit> = Vec::with_capacity(segments.len());
        let mut committed: Vec<ChunkInfo> = Vec::with_capacity(segments.len());
        for (info, seg_commits) in uploaded {
            committed.push(info);
            commits.extend(seg_commits);
        }

        if let Some((key, id)) = turn {
            if !self.wait_commit_turn(key, id).await {
                return Err(doomed_batch_err(path, turn, true));
            }
        }

        // Bug P — find the lease_id for this path so the manager can
        // verify it before applying the commit. If no open file handle
        // has a lease (system flow, e.g. read-only path), an empty
        // string preserves the legacy no-verification behaviour.
        let lease_id = self.commit_lease_id(fh, path);

        // Dropped on the `?` below, so a failed commit ends its slot too.
        let mut indices: Vec<u32> = segments.iter().map(|s| s.chunk_index).collect();
        indices.sort_unstable();
        let token = self.commit_tracker.begin_chunks(path, Some(indices));
        let res = self.client.commit_chunk_locations(path, &volume_id, commits.clone(), &lease_id).await;
        let res = match res {
            // A lender's release can delete the lease this fh shares (same
            // owner, same id) before renew_if_due notices: re-acquire once
            // under the fh's own owner (refused if another owner holds it)
            // and retry the commit the manager did not apply.
            Err(e) if !lease_id.is_empty() && is_lease_conflict(&e) => {
                let owner = self.open_files.get(&fh).and_then(|f| f.lease_owner_id.clone());
                warn!(path, fh, error = %format!("{e:#}"), "commit rejected for a lost lease; re-acquiring once and retrying");
                self.reacquire_write_lease(fh, path, owner.as_deref())
                    .await
                    .with_context(|| format!("commit_chunk_locations for {path}: lease lost"))?;
                let lease_id = self.commit_lease_id(fh, path);
                self.client.commit_chunk_locations(path, &volume_id, commits, &lease_id).await
            }
            r => r,
        };
        // #134 review: our snapshot may lack our own chunk ids, and a
        // re-acquire would then refuse forever (EIO).
        let res = res.inspect_err(|e| self.stale_if_maybe_applied(path, e));
        res.with_context(|| format!("commit_chunk_locations failed for {path}"))?;

        // A lease-less commit is union-merged by the manager, so the local
        // replace-merge would not match it: make the caller re-fetch.
        Ok(Committed { chunks: (!lease_id.is_empty()).then_some(committed), token: Some(token) })
    }

    /// True iff some open handle on `path` is writable.
    fn has_writable_handle(&self, path: &str) -> bool {
        self.open_files
            .iter()
            .any(|e| e.value().path == path && e.value().flags.is_writable())
    }

    /// True iff any open handle's locations snapshot has chunk `idx` of `path`.
    fn chunk_exists_on_cluster(&self, path: &str, idx: u32) -> bool {
        self.open_files.iter().any(|e| {
            e.value().path == path
                && e.value()
                    .locations
                    .as_ref()
                    .is_some_and(|l| l.chunk_at(idx as u64).is_some())
        })
    }

    /// After a successful commit of `path`'s segments (from flush() or a
    /// write()-driven batch/cap flush): mark every handle of the path
    /// committed (so release() never ghost-unlinks it) and bring their
    /// locations up to date (so a later header rewrite seeds from the
    /// committed chunks instead of committing a partial segment as the whole
    /// chunk). `committed` is merged into each snapshot in place; the whole
    /// file is re-fetched only when some handle cannot take the merge
    /// (`merge_into_snapshot`), since a per-batch full re-fetch is quadratic
    /// in file size.
    async fn mark_committed_and_refresh(&self, path: &str, fh: u64, committed: Committed<'_>) {
        // `_token` stays alive through any re-fetch below, so a commit that
        // starts meanwhile sees the overlap and re-fetches after this one.
        let Committed { chunks, token: _token } = committed;
        let exclusive = _token.as_ref().is_some_and(|t| t.exclusive());
        let may_merge = _token.as_ref().is_some_and(|t| t.may_merge());
        let fh_path = self.open_files.get(&fh).map(|f| f.path.clone());
        let committed = chunks
            .as_deref()
            .filter(|_| merge_allowed(may_merge, fh_path.as_deref(), path));
        let now_ms = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        // Take the cache's copy out first, held only weakly when a handle
        // shares it, so a sole-writer handle merges in place without a copy.
        let cached = self.metadata_cache.remove(path).map(|(_, (arc, at))| {
            if Arc::strong_count(&arc) > 1 {
                (Err(Arc::downgrade(&arc)), at)
            } else {
                (Ok(arc), at)
            }
        });
        let mut done = Vec::new();
        let mut refetch = false;
        for mut entry in self.open_files.iter_mut() {
            if entry.value().path == path {
                let f = entry.value_mut();
                f.committed_any = true;
                refetch |= !merge_shared(&mut f.locations, committed, now_ms, &mut done);
            }
        }
        if !refetch {
            // A disjoint commit overlapped: the handles took both merges, but
            // its refresh may hold (and re-insert) the cache copy without
            // ours. Leave the cache entry dropped.
            if !exclusive {
                return;
            }
            let restored = match cached {
                Some((Ok(arc), at)) => {
                    let mut slot = Some(arc);
                    merge_shared(&mut slot, committed, now_ms, &mut done).then(|| (slot, at))
                }
                Some((Err(weak), at)) => {
                    merged_of(&done, &weak).map(|arc| (Some(arc), at))
                }
                None => None,
            };
            if let Some((Some(arc), at)) = restored {
                self.metadata_cache.insert(path.to_string(), (Arc::new(without_chunks(&arc)), at));
            }
            return;
        }
        // No eager re-fetch: with overlapping commits a fetch result can land
        // after a newer one and hide a committed chunk. Mark the handles
        // stale (cache entry already dropped); read()/write() re-fetch
        // lazily through `refetch_locations`, which installs only a result
        // no commit overlapped.
        debug!(path, "post-commit merge not applicable; marking handle locations stale");
        self.invalidate_handle_locations(path);
    }

    /// Mark one handle stale (`locations = None`).
    fn invalidate_fh_locations(&self, fh: u64) {
        if let Some(mut f) = self.open_files.get_mut(&fh) {
            f.locations = None;
        }
    }

    /// A commit or SetFileSize of `path` failed with `e`: if the manager may
    /// have applied it, neither the handles' snapshots nor the cached
    /// metadata can be trusted.
    fn stale_if_maybe_applied(&self, path: &str, e: &anyhow::Error) {
        if commit_outcome_unknown(e) {
            warn!(path, error = %format!("{e:#}"), "outcome unknown; marking handle locations stale");
            self.metadata_cache.remove(path);
            self.invalidate_handle_locations(path);
        }
    }

    /// Mark every handle of `path` stale (`locations = None`); the next
    /// write()/read() refetches before using a snapshot.
    fn invalidate_handle_locations(&self, path: &str) {
        for mut entry in self.open_files.iter_mut() {
            if entry.value().path == path {
                entry.value_mut().locations = None;
            }
        }
    }

    /// Re-fetch `path`'s locations and install them on every handle of it.
    /// Only a fetch no commit on the path overlapped is used (an older result
    /// could hide a committed chunk: a write would seed zeros over it, a read
    /// would return a hole); otherwise wait for the path to go quiet and
    /// fetch again, failing (EIO) after `QUIET_WAIT`.
    async fn refetch_locations(&self, path: &str) -> Result<Arc<FileLocations>> {
        self.metadata_cache.remove(path);
        let (fresh, _fetch) = self.quiet_fetch(path).await?;
        // No await since `may_install` held: install right away.
        for mut entry in self.open_files.iter_mut() {
            if entry.value().path == path {
                entry.value_mut().locations = Some(fresh.clone());
            }
        }
        Ok(fresh)
    }

    /// Fetch `path`'s locations until a fetch no commit on the path overlapped
    /// succeeds (waiting for quiet in between), failing (EIO) after
    /// `QUIET_WAIT`. Returns the snapshot and its still-open fetch slot, so a
    /// caller that stores it later can re-check `may_install` at that point.
    async fn quiet_fetch(&self, path: &str) -> Result<(Arc<FileLocations>, FetchToken<'_>)> {
        let deadline = Instant::now() + QUIET_WAIT;
        loop {
            let fetch = self.commit_tracker.begin_fetch(path);
            let fresh = Arc::new(
                self.fetch_file_locations(path)
                    .await
                    .with_context(|| format!("stale locations for {path} and re-fetch failed"))?,
            );
            match next_fetch_step(fetch.may_install(), Instant::now(), deadline) {
                FetchStep::Install => return Ok((fresh, fetch)),
                FetchStep::WaitQuiet => {
                    drop(fetch);
                    debug!(path, "locations fetch overlapped a commit; waiting for it");
                    self.commit_tracker
                        .wait_quiet(path, deadline.saturating_duration_since(Instant::now()))
                        .await?;
                }
                FetchStep::TimedOut => {
                    warn!(path, "locations fetch kept overlapping commits; failing the call");
                    bail!("{path}: locations kept changing under in-flight commits");
                }
            }
        }
    }

    /// Read chunk `chunk_idx` of `locations` for an RMW seed, walking the
    /// same ordered, timeout-bounded candidate list as foreground reads, and
    /// clamp it to `eof` (bytes at or beyond the logical EOF are stale).
    /// `Ok(None)`: nothing to seed from (not on the cluster / no replica).
    async fn read_seed_bytes(
        &self,
        path: &str,
        locations: &FileLocations,
        chunk_idx: u64,
        chunk_size: u64,
        eof: u64,
    ) -> Result<Option<Bytes>> {
        let Some(chunk) = locations.chunk_at(chunk_idx) else {
            // A hole below EOF reads as zeros: seed zeros so a partial write
            // into it commits as one zero-padded chunk (guard would refuse).
            let n = seed_len_within_eof(chunk_size as usize, chunk_idx * chunk_size, eof);
            debug!(path, chunk_idx, n, "RMW: no cluster chunk at index; zero-seeding hole");
            return Ok(Some(Bytes::from(vec![0u8; n])));
        };
        if chunk.node_addresses.is_empty() {
            warn!(path, chunk_idx, "RMW: chunk has no live replica address; seed skipped, relying on the commit-time partial-segment guard");
            return Ok(None);
        }
        let candidates = self.read_candidates(chunk);
        let (_, existing) = self
            .fetch_chunk_from_candidates(&candidates, &chunk.replicas_with_tiers(), &chunk.chunk_id, true, false)
            .await
            .with_context(|| format!("RMW seed read failed for {path} chunk {chunk_idx}"))?;
        let keep = seed_len_within_eof(existing.len(), chunk_idx * chunk_size, eof);
        Ok(Some(existing.slice(0..keep)))
    }

    /// Look up the volume_id for a path from any open file handle.
    fn find_volume_id_for_path(&self, path: &str) -> Option<String> {
        for entry in self.open_files.iter() {
            let file = entry.value();
            if file.path == path {
                if let Some(loc) = &file.locations {
                    return Some(loc.volume_id.clone());
                }
            }
        }
        None
    }

    /// After release() released `owner`'s lease: a reopen of the same owner
    /// inserted meanwhile shares that lease id (the manager keeps one per
    /// owner), so the release deleted its lease too. Re-acquire for it
    /// (`adopt_reacquired_lease` reaches every handle of the owner).
    async fn reacquire_for_reopened_owner(&self, owner: &str) {
        let Some((fh, path)) = self
            .open_files
            .iter()
            .find(|e| e.value().lease_owner_id.as_deref() == Some(owner))
            .map(|e| (*e.key(), e.value().path.clone()))
        else {
            return;
        };
        warn!(path = %path, owner, fh, "a reopen raced release_write_lease; re-acquiring the released lease");
        if let Err(e) = self.reacquire_write_lease(fh, &path, Some(owner)).await {
            warn!(path = %path, owner, error = %format!("{e:#}"), "re-acquire after release failed; the next commit re-acquires");
        }
    }

    /// Open-path check after inserting `fh` that shares `owner`'s lease
    /// (reused or same-owner fetch): if no other handle of the owner remains,
    /// the lender closed meanwhile and its release may have deleted the
    /// lease; re-acquire. Err = the fh was removed, fail the open.
    async fn reacquire_if_lender_gone(&self, fh: u64, path: &str, owner: &str) -> Result<()> {
        let lender_open = self
            .open_files
            .iter()
            .any(|e| *e.key() != fh && e.value().lease_owner_id.as_deref() == Some(owner));
        if lender_open {
            return Ok(());
        }
        if let Err(e) = self.reacquire_write_lease(fh, path, Some(owner)).await {
            self.open_files.remove(&fh);
            warn!(path, error = %e, "reopen: lender closed and the lease could not be re-acquired");
            return Err(e);
        }
        Ok(())
    }

    /// Lease a commit by `fh` of `path` sends.
    /// The committing fh's own lease (a path lookup could pick a writer of a
    /// file re-created at the path); a closed fh falls back to the path.
    fn commit_lease_id(&self, fh: u64, path: &str) -> String {
        match self.open_files.get(&fh) {
            Some(f) => f.lease_id.clone().unwrap_or_default(),
            None => self.find_lease_id_for_path(path).unwrap_or_default(),
        }
    }

    /// Bug P — find the current write-lease id for an open file handle
    /// on `path`. Returns the first matching writer's lease_id; empty
    /// `None` if no writer holds a lease.
    fn find_lease_id_for_path(&self, path: &str) -> Option<String> {
        for entry in self.open_files.iter() {
            let file = entry.value();
            if file.path == path {
                if let Some(lid) = &file.lease_id {
                    return Some(lid.clone());
                }
            }
        }
        None
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Convert epoch seconds (i64) to `SystemTime`.
#[cfg(test)]
fn system_time_from_epoch_secs(secs: i64) -> SystemTime {
    if secs >= 0 {
        SystemTime::UNIX_EPOCH + Duration::from_secs(secs as u64)
    } else {
        SystemTime::UNIX_EPOCH
    }
}

/// Build a `FileAttr` from `FileLocations`. Timestamps come from the manager's
/// `FileMetadata` and are exposed to the FUSE kernel via getattr (fix for F-014).
/// `is_directory` is propagated from the manager so empty-mkdir directories
/// and synthetic ones (implied by child paths) both report as directories —
/// SOAK-RECOVERY-2026-05-18 bugs A & B.
/// #135: the metadata cache's copy of a snapshot: everything but the chunk
/// list. The cache serves attributes and the volume_id only; a full list
/// per stat'ed path (one entry per 4 MiB chunk) pinned megabytes per entry.
fn without_chunks(l: &FileLocations) -> FileLocations {
    FileLocations {
        total_size: l.total_size,
        chunks: Vec::new(),
        volume_id: l.volume_id.clone(),
        chunk_size: l.chunk_size,
        created_at_ms: l.created_at_ms,
        modified_at_ms: l.modified_at_ms,
        is_directory: l.is_directory,
        is_symlink: l.is_symlink,
        fill: None,
    }
}

fn file_attr_from_locations(locations: &FileLocations) -> FileAttr {
    FileAttr {
        size: if locations.is_directory { 4096 } else { locations.total_size },
        is_directory: locations.is_directory,
        is_symlink: locations.is_symlink,
        created_at: system_time_from_epoch_ms(locations.created_at_ms),
        modified_at: system_time_from_epoch_ms(locations.modified_at_ms),
    }
}

/// Bug AV (AV-4-1d) — returns the tier string FUSE will pass to the
/// data-node `put_chunk` RPC for the given manager-resolved placement
/// tier. Pre-AV-4-1d FUSE hardcoded `"hot"` here regardless of what
/// the manager resolved, which made the data-node's
/// `select_disk_for_tier(Hot)` fall back to "any healthy disk by free
/// capacity" (`disk.rs:106`) and silently land the chunk on the wrong
/// tier. Empty string is preserved verbatim — pre-AV-4-1d managers
/// don't populate `placement.tier`, and the data-node's legacy "any
/// healthy disk" fallback matches the old behaviour for that case.
fn fuse_tier_for_placement(placement_tier: &str) -> &str {
    placement_tier
}

/// CO-1-6 — clamp a read length to the bytes actually available without
/// the `(file_size - offset) as u32` mod-2^32 truncation that broke reads
/// of files >= 4 GiB. `(file_size - offset)` can exceed `u32::MAX` for a
/// large file read near its start; casting that straight to `u32` wraps
/// (e.g. exactly 4 GiB -> 0), so the kernel saw a premature EOF and
/// large-remux playback truncated ~4 GiB early. Clamp the available byte
/// count to `u32::MAX` BEFORE the cast, then `min` with the requested size.
/// Callers must guarantee `offset < file_size` (read() returns empty
/// otherwise), so `file_size - offset` never underflows here.
fn effective_read_len(file_size: u64, offset: u64, size: u32) -> u32 {
    size.min((file_size - offset).min(u32::MAX as u64) as u32)
}

/// True iff the write `offset..offset+len` touches a chunk index of the
/// background batch (`batch` sorted).
fn range_hits_upload(batch: &[u32], offset: u64, len: usize, chunk_size: u64) -> bool {
    if len == 0 || chunk_size == 0 {
        return false;
    }
    let first = offset / chunk_size;
    let last = (offset + len as u64 - 1) / chunk_size;
    let i = batch.partition_point(|&c| (c as u64) < first);
    batch.get(i).is_some_and(|&c| c as u64 <= last)
}

/// The error of a background batch that must not commit above an earlier
/// failed batch's hole (`bg_is_doomed`); `log` once per batch.
fn doomed_batch_err(path: &str, turn: Option<(&str, u64)>, log: bool) -> anyhow::Error {
    let batch = turn.map_or(0, |t| t.1);
    if log {
        warn!(path, batch, "earlier batch of the path failed: not uploading/committing this one above the hole");
    }
    anyhow::anyhow!("an earlier batch of {path} failed: batch not committed (retried by the next flush)")
}

/// Removes the path's `stale_commits` entry when the stale-commit task ends,
/// also if it panics (else the path is never stale-committed again).
struct StaleCommitSlot<'a> {
    fs: &'a DtfsFilesystem,
    path: String,
}

impl Drop for StaleCommitSlot<'_> {
    fn drop(&mut self) {
        self.fs.stale_commits.remove(&self.path);
    }
}

/// Clears its batch from the path's `bg_uploads` entry (the entry with the
/// last batch) and wakes waiters when the background upload ends, also if
/// its task panics or is dropped at runtime shutdown.
struct BgSlot<'a> {
    fs: &'a DtfsFilesystem,
    path: String,
    id: u64,
}

impl Drop for BgSlot<'_> {
    fn drop(&mut self) {
        crate::metrics::fm().bg_inflight.add(-1);
        self.fs.bg_uploads.remove_if_mut(&self.path, |_, v| {
            v.retain(|b| b.0 != self.id);
            v.is_empty()
        });
        self.fs.bg_done.notify_waiters();
    }
}

/// R1 (FUSE-1 memory half) — true when a buffer already holding `dirty`
/// bytes would meet or exceed `cap` (`WriteBuffer::dirty_cap`) after `incoming`
/// more bytes are added. Extracted as a pure predicate so the cap check in
/// `write()`'s hole-fill loop (and the one guarding the caller's own
/// bytes) is directly testable without a live `WriteBuffer`/network call.
fn dirty_cap_exceeded(dirty: usize, incoming: usize, cap: usize) -> bool {
    dirty.saturating_add(incoming) >= cap
}

/// Startup warn (async_commit): a global budget below one file's dirty cap
/// (0 included) makes writes wait on any batch long before the per-file cap.
pub(crate) fn write_budget_too_small(budget: Option<usize>, dirty_cap: usize) -> bool {
    budget.is_some_and(|b| b < dirty_cap)
}

/// Global write-buffer budget (all files, buffered + in flight) from
/// `[memory]`: `hard_cap_mb - readahead.cache_mb - hard_cap_mb / 4` (the
/// quarter is the margin for put buffers, metadata and the process itself).
/// `None` without a cap (`hard_cap_mb = 0`).
pub(crate) fn write_budget_bytes(hard_cap_mb: u64, cache_mb: u64) -> Option<usize> {
    (hard_cap_mb > 0).then(|| {
        let mb = hard_cap_mb.saturating_sub(cache_mb).saturating_sub(hard_cap_mb / 4);
        (mb as usize).saturating_mul(1024 * 1024)
    })
}

/// async_commit: a write must wait for background batches while all write
/// buffers (`total`) plus `incoming` exceed the global budget. Only while
/// some batch is in flight (`bg_inflight`, any path): those end on their own
/// (they take no `path_guard`), so a sole writer always progresses and the
/// budget never deadlocks; with nothing in flight the per-file cap rules.
fn global_write_wait(total: usize, incoming: usize, budget: Option<usize>, bg_inflight: usize) -> bool {
    budget.is_some_and(|b| bg_inflight > 0 && total.saturating_add(incoming) > b)
}

/// CR-1-2 (FUSE-7) — chunk indices a write of `len` bytes at `offset`
/// touches that are NOT already fully covered by buffered data, and
/// therefore need an RMW seed read before the write proceeds. Pure w.r.t.
/// the network: the caller still needs the manager's existing chunk
/// metadata to know whether there is anything to seed FROM (a brand-new
/// chunk the cluster has never seen has nothing to seed).
///
/// Deliberately includes chunk index 0 — the pre-CR-1-2 code gated this on
/// `effective_offset > 0`, which left chunk 0 unseeded on a header-patch
/// write (`dd conv=notrunc`, `mkvpropedit`) starting at offset 0.
fn chunks_needing_seed(
    write_buffer: &WriteBuffer,
    path: &str,
    chunk_size: u64,
    offset: u64,
    len: usize,
) -> Vec<u64> {
    if chunk_size == 0 || len == 0 {
        return Vec::new();
    }
    let start_chunk = offset / chunk_size;
    let end_chunk = (offset + len as u64 - 1) / chunk_size;
    (start_chunk..=end_chunk)
        .filter(|&idx| write_buffer.chunk_needs_seed(path, idx as u32))
        .collect()
}

/// R2 (FUSE-7(c)) — refuse to commit any segment that starts mid-chunk.
/// The data node stores `PutChunkRequest` bytes as the chunk's WHOLE
/// content starting at offset 0, so a segment whose `offset_in_chunk > 0`
/// would be stored shifted. Likewise a `needs_seed` segment (partial and
/// never seeded) for a chunk that already exists on the cluster
/// (`exists_on_cluster`) would replace it wholesale with the partial bytes.
/// Returns the first offending chunk's error message.
fn segments_committable(
    segments: &[crate::writebuf::ChunkSegment],
    exists_on_cluster: impl Fn(u32) -> bool,
) -> Result<(), String> {
    for seg in segments {
        if seg.offset_in_chunk > 0 {
            return Err(format!(
                "segment for chunk {} starts at offset {} — cannot commit a partial chunk without seeding",
                seg.chunk_index, seg.offset_in_chunk
            ));
        }
        if seg.needs_seed && exists_on_cluster(seg.chunk_index) {
            return Err(format!(
                "segment for chunk {} is partial and unseeded but the chunk exists on the cluster — cannot commit without seeding",
                seg.chunk_index
            ));
        }
    }
    Ok(())
}

/// The `ChunkInfo` a successful commit registered for one segment: the
/// replicas that acked the put, all at the placement's tier. Locations stay
/// empty (as from an old manager); `known_locations` already ranks them.
fn committed_chunk_info(
    chunk_index: u32,
    chunk_id: &str,
    size: u64,
    node_addresses: Vec<String>,
    tier: &str,
) -> ChunkInfo {
    let node_tiers = vec![tier.to_string(); node_addresses.len()];
    ChunkInfo {
        chunk_id: chunk_id.to_string(),
        size,
        node_addresses,
        node_tiers,
        chunk_index: Some(chunk_index as u64),
    }
}

/// Post-commit: merge `committed` into a handle's `snapshot` the way the
/// manager's leased merge applies it (each committed index's entry replaced,
/// size grown to the committed extent). Returns false (snapshot untouched)
/// when the handle needs the whole-file re-fetch instead: no snapshot, a
/// lease-less commit (`None`), positional old-manager indices, or an unknown
/// chunk size.
fn merge_into_snapshot(
    snapshot: Option<&mut FileLocations>,
    committed: Option<&[ChunkInfo]>,
    now_ms: i64,
) -> bool {
    let (Some(loc), Some(committed)) = (snapshot, committed) else {
        return false;
    };
    if !can_merge(loc, Some(committed)) {
        return false;
    }
    for c in committed {
        let idx = c.chunk_index.unwrap_or(0);
        // Manager snapshots are sorted by index; merges keep them sorted.
        let pos = loc.chunks.partition_point(|e| e.chunk_index.unwrap_or(0) < idx);
        if loc.chunks.get(pos).is_some_and(|e| e.chunk_index.unwrap_or(0) == idx) {
            loc.chunks[pos] = c.clone();
        } else {
            loc.chunks.insert(pos, c.clone());
        }
        loc.total_size = loc.total_size.max(idx * loc.chunk_size + c.size);
    }
    loc.modified_at_ms = loc.modified_at_ms.max(now_ms);
    true
}

/// Whether `merge_into_snapshot` would apply `committed` to `loc`.
fn can_merge(loc: &FileLocations, committed: Option<&[ChunkInfo]>) -> bool {
    committed.is_some_and(|c| c.iter().all(|c| c.chunk_index.is_some()))
        && loc.chunk_size != 0
        && loc.indices_are_authoritative()
}

/// Copy-on-write `merge_into_snapshot` for one shared holder. A holder whose
/// snapshot was already merged this round (`done`) takes that result, so
/// holders that shared one `Arc` still share one; a sole owner is merged in
/// place without copying the chunk list. Other holders (an in-flight read)
/// keep the old snapshot. False (slot untouched) = needs the full re-fetch.
fn merge_shared(
    slot: &mut Option<Arc<FileLocations>>,
    committed: Option<&[ChunkInfo]>,
    now_ms: i64,
    done: &mut Vec<(Weak<FileLocations>, Arc<FileLocations>)>,
) -> bool {
    let Some(cur) = slot.as_mut() else {
        return false;
    };
    if let Some(new) = merged_of(done, &Arc::downgrade(cur)) {
        *cur = new;
        return true;
    }
    // Check before make_mut so a refused merge never copies.
    if !can_merge(cur, committed) {
        return false;
    }
    // The Weak keeps the old allocation's address from being reused while
    // `done` still compares against it.
    let old = Arc::downgrade(cur);
    merge_into_snapshot(Some(Arc::make_mut(cur)), committed, now_ms);
    done.push((old, cur.clone()));
    true
}

/// The merged snapshot recorded in `done` for the pre-merge `old`.
fn merged_of(
    done: &[(Weak<FileLocations>, Arc<FileLocations>)],
    old: &Weak<FileLocations>,
) -> Option<Arc<FileLocations>> {
    done.iter().find(|(o, _)| o.ptr_eq(old)).map(|(_, new)| new.clone())
}

/// Largest size any source knows; fallocate grows from this so a stale
/// manager/cache view can never make it shrink the file.
fn authoritative_size(manager: u64, buffered_end: Option<u64>, handle_sizes: &[u64]) -> u64 {
    handle_sizes
        .iter()
        .copied()
        .chain(buffered_end)
        .fold(manager, u64::max)
}

/// Chunk index holding the existing partial tail when a write at
/// `write_offset` lands past `eof` (the hole fill rewrites that chunk with
/// zeros after `eof`, so it needs a seed first); `None` otherwise.
fn hole_tail_chunk(eof: u64, write_offset: u64, chunk_size: u64) -> Option<u64> {
    if chunk_size == 0 || write_offset <= eof || eof % chunk_size == 0 {
        None
    } else {
        Some(eof / chunk_size)
    }
}

/// Bytes of a cluster chunk (`existing_len` long, starting at file offset
/// `chunk_start`) that lie below the file's logical `eof`; the rest is stale.
fn seed_len_within_eof(existing_len: usize, chunk_start: u64, eof: u64) -> usize {
    eof.saturating_sub(chunk_start).min(existing_len as u64) as usize
}

/// Shrinking `old_size` -> `new_size` to a non-chunk-aligned size leaves the
/// old tail bytes in chunk `new_size / chunk_size`; returns that chunk index
/// and how many leading bytes survive, or `None` when no rewrite is needed.
fn tail_rewrite_target(old_size: u64, new_size: u64, chunk_size: u64) -> Option<(u64, u64)> {
    if chunk_size == 0 || new_size >= old_size || new_size % chunk_size == 0 {
        None
    } else {
        Some((new_size / chunk_size, new_size % chunk_size))
    }
}

/// A path truncate with no writable handle needs a temporary internal writer
/// exactly when it is an unaligned shrink (stale tail bytes must be rewritten).
fn truncate_needs_temp_writer(has_writer: bool, old_size: u64, new_size: u64, chunk_size: u64) -> bool {
    !has_writer && tail_rewrite_target(old_size, new_size, chunk_size).is_some()
}

/// A write buffer sized for a different chunk size than the file's own
/// would corrupt it. `file_chunk_size == 0` means the manager did not say.
fn check_chunk_size_matches(file_chunk_size: u64, buffer_chunk_size: usize) -> Result<(), String> {
    if file_chunk_size == 0 || file_chunk_size == buffer_chunk_size as u64 {
        Ok(())
    } else {
        Err(format!(
            "file chunk size {file_chunk_size} differs from the write buffer's {buffer_chunk_size}; set [client].chunk_size_mb to the volume's chunk size"
        ))
    }
}

/// Initial `OpenFile.committed_any`: a file opened (not created here) already
/// exists, so a failed flush must never ghost-unlink it.
fn committed_any_on_open(created_here: bool) -> bool {
    !created_here
}

/// create() landed on a file another client already filled (the manager kept
/// the populated entry): committed iff the fetched snapshot has chunks.
fn committed_any_from_created_snapshot(chunk_count: usize) -> bool {
    chunk_count > 0
}

/// Key a handle is moved to when a rename/unlink replaces its path. The NUL
/// byte can never be a manager path, so later commits fail (ENOENT/EIO)
/// instead of writing into the replacement. `tag` makes each detach unique.
fn detached_handle_path(path: &str, target: &str, tag: u64) -> Option<String> {
    rekey_path(path, target, &format!("{target}\0detached-{tag}"))
}

fn is_detached_path(path: &str) -> bool {
    path.contains('\0')
}

/// Local deadline of a lease requested at `sent` for `WRITE_LEASE_MS`.
fn lease_deadline_from(sent: Instant) -> Instant {
    sent + Duration::from_millis(WRITE_LEASE_MS)
}

/// True when less than half the lease remains before the local `deadline`.
fn lease_renew_due(deadline: Instant, now: Instant) -> bool {
    deadline.saturating_duration_since(now)
        < Duration::from_millis(WRITE_LEASE_MS - WRITE_LEASE_RENEW_AFTER_MS)
}

/// CR-1-5 (DATA-5 FUSE half) — hex BLAKE3 digest of `data`, in the same
/// form the data node's own incremental hasher produces as
/// `ChunkMeta.checksum` / the committed `ChunkId`. Extracted so the exact
/// hashing code `flush_segments_to_cluster` sends on the wire as the
/// declared `chunk_id` is directly unit-testable.
fn blake3_hex(data: &[u8]) -> String {
    dtfs_common::types::ChunkId::from_bytes(dtfs_common::checksum::compute(data)).as_hex()
}

/// CR-1-4 (FUSE-3) — should `release()` ghost-unlink the path after a
/// failed flush? Only when the flush actually failed AND the path has
/// NEVER committed a single chunk. A file with any committed chunk must
/// never be unlinked; `flush()` always restores its drained segments on
/// failure instead, regardless of this decision.
fn should_ghost_unlink(flush_failed: bool, committed_any: bool) -> bool {
    flush_failed && !committed_any
}

/// CR-1-3 (FUSE-2) — true iff `remaining` (the OTHER open file handles,
/// i.e. with the fh being released already excluded) contains a writable
/// handle on `path`. Extracted so `release()`'s "who owns the write
/// buffer" decision is testable without a live `DtfsFilesystem`/
/// `DtfsClient`.
fn other_writer_open(remaining: &[(String, OpenFlags)], path: &str) -> bool {
    remaining
        .iter()
        .any(|(p, flags)| p == path && flags.is_writable())
}

/// knfsd reopens a file this process already holds open for write: the new
/// writable fh joins the existing lease (same owner = manager re-acquire)
/// instead of conflicting with ourselves (EBUSY). `others` = `(path,
/// lease_owner_id)` of the other open handles; detached paths never match.
fn shared_lease_owner(others: &[(String, Option<String>)], path: &str) -> Option<String> {
    others
        .iter()
        .find(|(p, o)| p == path && o.is_some())
        .and_then(|(_, o)| o.clone())
}

/// `release()` keeps the lease while another remaining handle shares its
/// owner (`shared_lease_owner`); the last one releases it.
fn lease_owner_still_open(remaining: &[Option<String>], owner: &str) -> bool {
    remaining.iter().any(|o| o.as_deref() == Some(owner))
}

impl DtfsFilesystem {
    /// Every handle sharing `owner_id` (knfsd reopen) takes the re-acquired
    /// lease id, so whichever closes last releases the live lease, not a
    /// stale one that lingers until expiry.
    fn adopt_reacquired_lease(&self, owner_id: &str, lease_id: &str, deadline: Instant) {
        for mut entry in self.open_files.iter_mut() {
            let f = entry.value_mut();
            if f.lease_owner_id.as_deref() == Some(owner_id) {
                f.lease_id = Some(lease_id.to_string());
                f.lease_deadline = Some(deadline);
            }
        }
    }

    /// `(owner, lease_id, deadline, snapshot)` of an open writable handle of
    /// `path` holding a lease and a current snapshot (detached handles have
    /// another path). `None` = no such handle, or its snapshot is stale.
    fn shared_writer(&self, path: &str) -> Option<(String, String, Option<Instant>, Arc<FileLocations>)> {
        self.open_files.iter().find_map(|e| {
            let f = e.value();
            if f.path != path || !f.flags.is_writable() {
                return None;
            }
            Some((f.lease_owner_id.clone()?, f.lease_id.clone()?, f.lease_deadline, f.locations.clone()?))
        })
    }

    fn open_lease_owners(&self) -> Vec<(String, Option<String>)> {
        self.open_files
            .iter()
            .map(|e| (e.value().path.clone(), e.value().lease_owner_id.clone()))
            .collect()
    }
}

/// `write.async_commit` rename: the paths whose `path_guard` rename holds,
/// sorted and unique: `from`, plus every writable handle at or below `from`
/// (re-keyed) or `to` (detached). Only those can have a timer commit.
fn rename_lock_paths(open: &[(String, OpenFlags)], from: &str, to: &str) -> Vec<String> {
    let mut paths: std::collections::BTreeSet<String> = open
        .iter()
        .filter(|(p, f)| {
            f.is_writable() && (rekey_path(p, from, to).is_some() || rekey_path(p, to, to).is_some())
        })
        .map(|(p, _)| p.clone())
        .collect();
    paths.insert(from.to_string());
    paths.into_iter().collect()
}

/// Bug BU-2 — did this write error originate from a data-node out-of-space
/// (ENOSPC)? `client::write_chunk_bytes` surfaces the gRPC status code in
/// its error message (`code=ResourceExhausted`) after exhausting the Bug G
/// memory-shed retries, so a disk-full put is reroute-able while a genuine
/// internal fault is not. Matching on the rendered chain keeps this
/// independent of the error's concrete type.
fn is_resource_exhausted(e: &anyhow::Error) -> bool {
    format!("{e:#}").contains("ResourceExhausted")
}

/// A commit the manager refused because the write lease is gone or not
/// ours (`lease_conflict`; message from `DtfsClient::commit_chunk_locations`).
fn is_lease_conflict(e: &anyhow::Error) -> bool {
    format!("{e:#}").contains("commit_chunk_locations rejected: write lease no longer held")
}

/// #134 review: a commit or SetFileSize error after which the manager may
/// still have applied it (timeout, transport, unknown), as opposed to a
/// definite refusal (rejected response, Raft apply error, auth).
fn commit_outcome_unknown(e: &anyhow::Error) -> bool {
    let msg = format!("{e:#}");
    if msg.contains("commit_chunk_locations rejected") || msg.contains("SetFileSize failed: ") {
        return false;
    }
    match e.chain().find_map(|c| c.downcast_ref::<tonic::Status>()) {
        Some(s) => matches!(
            s.code(),
            tonic::Code::DeadlineExceeded
                | tonic::Code::Unknown
                | tonic::Code::Cancelled
                | tonic::Code::Unavailable
                | tonic::Code::Internal
        ),
        // No status: transport / pool errors, nothing proves it was not applied.
        None => true,
    }
}

/// #150: how long one chunk keeps re-putting to an unreachable target while
/// it is short of quorum (the channel's per-RPC timeout).
const PUT_RETRY_DEADLINE: Duration = Duration::from_secs(60);

/// #150: the acks a chunk needs: the manager's ack floor capped at the
/// target count, at least ceil(rf/2). An older manager sends 0: assume the
/// default `write_safety.min_replicas_before_ack` (2).
fn put_quorum(rf: usize, ack_floor: u32) -> usize {
    let floor = if ack_floor == 0 { 2 } else { ack_floor as usize };
    floor.min(rf).max(rf.div_ceil(2)).max(1)
}

/// Whether a chunk's put results (`acked[i]` per target) may be committed:
/// `min_ok` acks and, when a target is an anchor-DC node (`anchor[i]`,
/// manager-sent only with `anchor_sync` on), at least one anchor ack.
fn chunk_acks_ok(acked: &[bool], anchor: &[bool], min_ok: usize) -> bool {
    let anchor_ok = !anchor.contains(&true) || acked.iter().zip(anchor).any(|(a, x)| *a && *x);
    acked.iter().filter(|a| **a).count() >= min_ok && anchor_ok
}

/// #150: a put failure saying the target node is unreachable or restarting
/// (connect error, dropped channel), worth re-putting to the same node.
fn put_err_node_unavailable(e: &anyhow::Error) -> bool {
    format!("{e:#}").contains("code=Unavailable")
}

/// One put attempt of `put_targets`, after `delay`. A single fn so every
/// attempt has the same future type.
async fn put_attempt<T, F, Fut>(put: &F, i: usize, addr: String, n: u32, delay: Duration) -> (usize, u32, Result<T>)
where
    F: Fn(String) -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    if !delay.is_zero() {
        tokio::time::sleep(delay).await;
    }
    (i, n, put(addr).await)
}

/// #150: puts one chunk to every target and returns each target's last
/// result, in target order. A target failing with Unavailable is re-put on
/// the put ladder while fewer than `quorum` acked (an anchor target, `anchor[i]`:
/// while no anchor target acked) and the next try starts before `deadline`.
/// Returns once every attempt ended, or once `quorum` acked, every target's
/// FIRST attempt ended and an anchor target acked (if any is flagged; or no
/// anchor attempt is left): a target in its retry ladder is dropped then (a
/// copy it lands later is never committed and is reaped as an orphan). A
/// first attempt is always awaited (an older manager flags no anchor).
async fn put_targets<T, F, Fut>(
    targets: &[String],
    anchor: &[bool],
    quorum: usize,
    deadline: Duration,
    put: F,
) -> Vec<(String, Result<T>)>
where
    F: Fn(String) -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    use futures_util::StreamExt;
    let start = tokio::time::Instant::now();
    let mut inflight: futures_util::stream::FuturesUnordered<_> = targets
        .iter()
        .enumerate()
        .map(|(i, a)| put_attempt(&put, i, a.clone(), 0, Duration::ZERO))
        .collect();
    let mut out: Vec<Option<Result<T>>> = targets.iter().map(|_| None).collect();
    let (mut first_pending, mut acked) = (targets.len(), 0usize);
    let need_anchor = anchor.contains(&true);
    let (mut anchor_acked, mut anchor_pending) = (false, anchor.iter().filter(|x| **x).count());
    while let Some((i, n, res)) = inflight.next().await {
        if n == 0 {
            first_pending -= 1;
        }
        if anchor[i] {
            anchor_pending -= 1;
        }
        match res {
            Ok(v) => {
                acked += 1;
                anchor_acked |= anchor[i];
                out[i] = Some(Ok(v));
            }
            Err(e) => {
                let wanted = acked < quorum || (anchor[i] && !anchor_acked);
                let retry = (wanted && put_err_node_unavailable(&e))
                    .then(|| dtfs_client::client::put_retry_ladder(n))
                    .flatten()
                    .filter(|d| start.elapsed() + *d < deadline);
                if let Some(d) = retry {
                    crate::metrics::fm().put_ladder_retries.inc();
                    debug!(node = %targets[i], attempt = n + 1, backoff_ms = d.as_millis() as u64,
                        "put target unavailable while short of quorum or anchor; retrying");
                    inflight.push(put_attempt(&put, i, targets[i].clone(), n + 1, d));
                    anchor_pending += anchor[i] as usize;
                }
                out[i] = Some(Err(e));
            }
        }
        let anchor_done = !need_anchor || anchor_acked || anchor_pending == 0;
        if acked >= quorum && first_pending == 0 && anchor_done {
            break;
        }
    }
    targets
        .iter()
        .cloned()
        .zip(out)
        .map(|(a, r)| (a, r.expect("every target's first attempt ended")))
        .collect()
}

/// Runs `upload(i)` for every segment index of a flush batch and returns the
/// results in index order, or the lowest-index error. At most `concurrency`
/// uploads run at once (`1` = sequential); after the first error in index
/// order no further segment starts and the other in-flight puts are dropped.
async fn upload_segments<T, F, Fut>(n: usize, concurrency: usize, upload: F) -> Result<Vec<T>>
where
    F: FnMut(usize) -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    use futures_util::{StreamExt, TryStreamExt};
    futures_util::stream::iter((0..n).map(upload))
        .buffered(concurrency.max(1))
        .try_collect()
        .await
}

type FillFut = std::pin::Pin<Box<dyn std::future::Future<Output = bool> + Send>>;

/// Fill-on-read FIFO in front of at most `workers` (`CACHE_FILL_MAX_INFLIGHT`)
/// background tasks, bounded by queued bytes. Each id is already marked in
/// `recent`; a fill dropped (queue full) or failed (`fut` -> false) is
/// unmarked so a later viewer read retries it. Never awaits on enqueue; no
/// lock is held across an await.
struct FillQueue {
    recent: Arc<parking_lot::Mutex<RecentIds>>,
    permits: Arc<tokio::sync::Semaphore>,
    max_bytes: u64,
    /// Pending (id, bytes, fill) and the queued byte total.
    pending: parking_lot::Mutex<(std::collections::VecDeque<(String, u64, FillFut)>, u64)>,
}

impl FillQueue {
    fn new(recent: Arc<parking_lot::Mutex<RecentIds>>, workers: usize, max_bytes: u64) -> Arc<Self> {
        Arc::new(Self {
            recent,
            permits: Arc::new(tokio::sync::Semaphore::new(workers)),
            max_bytes,
            pending: parking_lot::Mutex::new((std::collections::VecDeque::new(), 0)),
        })
    }

    /// Queue a fill of `len` bytes; `false` = queue full, dropped and unmarked.
    /// An empty queue always admits one entry, even one larger than the cap.
    fn enqueue(self: &Arc<Self>, id: &str, len: u64, fut: FillFut) -> bool {
        {
            let mut p = self.pending.lock();
            if !p.0.is_empty() && p.1.saturating_add(len) > self.max_bytes {
                drop(p);
                self.recent.lock().remove(id);
                return false;
            }
            p.0.push_back((id.to_string(), len, fut));
            p.1 += len;
        }
        self.start_worker();
        true
    }

    fn pop(&self) -> Option<(String, FillFut)> {
        let mut p = self.pending.lock();
        let (id, len, fut) = p.0.pop_front()?;
        p.1 -= len;
        Some((id, fut))
    }

    /// Start a worker if one is free. A worker drains the queue, releases
    /// its permit and re-checks: an enqueue that found no free permit pushed
    /// before that release, so its entry is never stranded.
    fn start_worker(self: &Arc<Self>) {
        let Ok(permit) = self.permits.clone().try_acquire_owned() else { return };
        let q = self.clone();
        tokio::spawn(async move {
            let mut permit = Some(permit);
            loop {
                if let Some((id, fut)) = q.pop() {
                    if !fut.await {
                        q.recent.lock().remove(&id);
                    }
                    continue;
                }
                drop(permit.take());
                if q.pending.lock().0.is_empty() {
                    return;
                }
                match q.permits.clone().try_acquire_owned() {
                    Ok(p) => permit = Some(p),
                    Err(_) => return,
                }
            }
        });
    }
}

/// Spawns `fut` only if `permits` has a free permit (held until `fut` ends);
/// returns false and drops `fut` when the bound is full, never waiting.
fn spawn_bounded<F>(permits: &Arc<tokio::sync::Semaphore>, fut: F) -> bool
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    match permits.clone().try_acquire_owned() {
        Ok(permit) => {
            tokio::spawn(async move {
                let _permit = permit;
                fut.await;
            });
            true
        }
        Err(_) => false,
    }
}

#[cfg(test)]
mod fill_on_read_tests {
    use super::*;

    /// Fill only a viewer read with a target, no local replica, not filled yet.
    #[test]
    fn fill_wanted_needs_viewer_target_no_local_replica_not_recent() {
        assert!(fill_wanted(true, true, false, false));
        assert!(!fill_wanted(false, true, false, false), "scanner / untracked read");
        assert!(!fill_wanted(true, false, false, false), "no fill target");
        assert!(!fill_wanted(true, true, true, false), "a replica is already in the DC");
        assert!(!fill_wanted(true, true, false, true), "filled recently");
    }

    /// The recently-filled set holds at most `cap` ids, dropping the oldest.
    #[test]
    fn recent_ids_bounded_oldest_evicted() {
        let mut r = RecentIds::default();
        for i in 0..5 {
            r.insert(&format!("c{i}"), 3);
        }
        assert_eq!((r.set.len(), r.order.len()), (3, 3));
        assert!(!r.contains("c1") && r.contains("c2") && r.contains("c4"));
        r.insert("c4", 3); // repeat: no growth, no eviction
        assert_eq!(r.order.len(), 3);
        assert!(r.contains("c2"));
    }

    use std::sync::atomic::AtomicUsize;

    fn job(done: &Arc<AtomicUsize>, ok: bool) -> FillFut {
        let d = done.clone();
        Box::pin(async move {
            d.fetch_add(1, Ordering::SeqCst);
            ok
        })
    }

    async fn wait_done(done: &Arc<AtomicUsize>, n: usize) {
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while done.load(Ordering::SeqCst) < n {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all queued fills processed");
    }

    /// A burst under the byte cap is queued in front of 2 workers and every
    /// fill runs (a failed one is unmarked); the over-cap one is dropped and
    /// unmarked.
    #[tokio::test]
    async fn fill_queue_runs_burst_under_cap_drops_over_cap() {
        let recent = Arc::new(parking_lot::Mutex::new(RecentIds::default()));
        for i in 0..6 {
            recent.lock().insert(&format!("c{i}"), RECENTLY_FILLED_MAX);
        }
        let q = FillQueue::new(recent.clone(), 2, 50);
        let done = Arc::new(AtomicUsize::new(0));
        // No await in between: the workers have not popped anything yet.
        for i in 0..5 {
            assert!(q.enqueue(&format!("c{i}"), 10, job(&done, i != 3)), "c{i} under the cap");
        }
        assert!(!q.enqueue("c5", 10, job(&done, true)), "over the byte cap");
        assert!(!recent.lock().contains("c5"), "dropped fill still marked");
        wait_done(&done, 5).await;
        tokio::task::yield_now().await;
        let r = recent.lock();
        assert!(r.contains("c0") && r.contains("c4"));
        assert!(!r.contains("c3"), "failed fill still marked");
    }

    /// One chunk larger than the cap is admitted when the queue is empty.
    #[tokio::test]
    async fn fill_queue_admits_one_oversized_when_empty() {
        let recent = Arc::new(parking_lot::Mutex::new(RecentIds::default()));
        let q = FillQueue::new(recent, 2, 10);
        let done = Arc::new(AtomicUsize::new(0));
        assert!(q.enqueue("big", 100, job(&done, true)));
        assert!(!q.enqueue("next", 1, job(&done, true)), "queue holds the oversized one");
        wait_done(&done, 1).await;
    }

    /// First viewer transition after a scanner one fills the previous chunk;
    /// later transitions do not; an already-filled or in-DC previous chunk is
    /// then refused by `fill_wanted`.
    #[test]
    fn prev_chunk_filled_only_on_first_viewer_transition() {
        assert_eq!(prev_chunk_to_fill(true, true, Some(0), 1), Some(0), "chunk 0 after the first 1 MiB");
        assert_eq!(prev_chunk_to_fill(true, true, Some(7), 8), Some(7), "resume chunk");
        assert_eq!(prev_chunk_to_fill(true, false, Some(1), 2), None, "later transition");
        assert_eq!(prev_chunk_to_fill(false, true, Some(0), 1), None, "scanner transition");
        assert_eq!(prev_chunk_to_fill(true, true, None, 0), None, "first read of the fh");
        assert_eq!(prev_chunk_to_fill(true, true, Some(3), 3), None, "same chunk");
        // The previous chunk then goes through the same filter as any fill.
        assert!(!fill_wanted(true, true, false, true), "previous chunk already filled");
        assert!(!fill_wanted(true, true, true, false), "previous chunk has an in-DC replica");
    }

    /// The previous chunk's bytes come from the readahead memory cache only
    /// (sync, never a fetch); missing = skipped.
    #[test]
    fn prev_chunk_bytes_from_memory_cache_only() {
        use crate::readahead::{ReadAheadEngine, ReadAheadMode};
        let engine = ReadAheadEngine::new(ReadAheadMode::Disabled, dtfs_client::client::DtfsClient::new(), 60, 1 << 20, 2);
        let data = Bytes::from_static(b"chunk bytes");
        engine.insert_cached("n:2", "cid", data.clone());
        let cands = ["n:1".to_string(), "n:2".to_string()];
        assert_eq!(cached_bytes(&engine, &cands, "cid"), Some(data), "found under any candidate");
        assert_eq!(cached_bytes(&engine, &cands, "other"), None, "missing: skipped, not fetched");
    }

    /// `remove` drops the id from both the set and the eviction order.
    #[test]
    fn recent_ids_remove() {
        let mut r = RecentIds::default();
        r.insert("a", 2);
        r.insert("b", 2);
        r.remove("a");
        r.remove("missing");
        assert!(!r.contains("a"), "removed id still marked");
        assert_eq!(r.order.len(), 1);
        r.insert("c", 2);
        assert!(!r.contains("a") && r.contains("b") && r.contains("c"));
        assert_eq!(r.order.len(), 2);
    }

    /// One warn per kind per minute: due at 60 s after the last, not before.
    #[test]
    fn fill_warn_due_once_per_minute() {
        let last = AtomicU64::new(0);
        assert!(fill_warn_due(&last, 1_000));
        assert!(!fill_warn_due(&last, 1_059));
        assert!(fill_warn_due(&last, 1_060));
    }
}

#[cfg(test)]
mod commit_outcome_tests {
    use super::*;

    /// #134 review: only a definite refusal keeps the handle's snapshot.
    #[test]
    fn timeouts_and_transport_errors_are_unknown_refusals_are_not() {
        let st = |s: tonic::Status| anyhow::Error::new(s).context("commit_chunk_locations RPC failed");
        assert!(commit_outcome_unknown(&st(tonic::Status::deadline_exceeded("timeout"))));
        assert!(commit_outcome_unknown(&st(tonic::Status::unknown("h2 reset"))));
        assert!(commit_outcome_unknown(&st(tonic::Status::unavailable("forward failed"))));
        assert!(commit_outcome_unknown(&anyhow::anyhow!("commit_chunk_locations: no managers reachable")));
        assert!(!commit_outcome_unknown(&st(tonic::Status::failed_precondition("apply error"))));
        assert!(!commit_outcome_unknown(&st(tonic::Status::permission_denied("hmac"))));
        assert!(!commit_outcome_unknown(&anyhow::anyhow!(
            "commit_chunk_locations rejected: write lease no longer held (x)"
        )));
        assert!(!commit_outcome_unknown(&anyhow::anyhow!("commit_chunk_locations rejected: below floor")));
    }
}

#[cfg(test)]
mod put_quorum_tests {
    use super::*;
    use std::sync::atomic::AtomicU32;

    const UNAVAILABLE: &str = "put_chunk RPC failed (code=Unavailable, attempts=1): connect: refused";

    #[derive(Clone, Copy)]
    enum Target {
        Ok,
        /// Fails Unavailable this many times, then acks.
        Restarting(u32),
        /// Fails Unavailable once, then every retry hangs.
        FailThenHang,
        Dead,
        Refuses,
    }

    /// Runs `put_targets` over `targets` (address = index) and returns the
    /// per-target results plus attempt counts.
    async fn run_anchor(targets: &[Target], anchor: &[bool], quorum: usize, deadline: Duration) -> (Vec<Result<()>>, Vec<u32>) {
        let addrs: Vec<String> = (0..targets.len()).map(|i| i.to_string()).collect();
        let tries: Vec<Arc<AtomicU32>> = targets.iter().map(|_| Arc::new(AtomicU32::new(0))).collect();
        let put = |addr: String| {
            let i: usize = addr.parse().unwrap();
            let (kind, n) = (targets[i], tries[i].fetch_add(1, Ordering::SeqCst));
            async move {
                match kind {
                    Target::Ok => Ok(()),
                    Target::Restarting(k) if n >= k => Ok(()),
                    Target::FailThenHang if n > 0 => std::future::pending().await,
                    Target::Refuses => bail!("put_chunk RPC failed (code=InvalidArgument, attempts=1): bad"),
                    _ => bail!(UNAVAILABLE),
                }
            }
        };
        let res = put_targets(&addrs, anchor, quorum, deadline, put).await;
        assert_eq!(res.iter().map(|(a, _)| a.clone()).collect::<Vec<_>>(), addrs);
        (res.into_iter().map(|(_, r)| r).collect(), tries.iter().map(|t| t.load(Ordering::SeqCst)).collect())
    }

    async fn run(targets: &[Target], quorum: usize, deadline: Duration) -> (Vec<Result<()>>, Vec<u32>) {
        run_anchor(targets, &vec![false; targets.len()], quorum, deadline).await
    }

    fn acked(res: &[Result<()>]) -> Vec<bool> {
        res.iter().map(|r| r.is_ok()).collect()
    }

    /// anchor_sync on, rf=3, floor 2: the anchor (target 2) is restarting;
    /// the other two reach quorum first, the anchor is still re-put until
    /// it acks, and the chunk commits with it.
    #[tokio::test(start_paused = true)]
    async fn anchor_target_is_retried_past_quorum_until_it_acks() {
        let anchor = [false, false, true];
        let (res, tries) =
            run_anchor(&[Target::Ok, Target::Ok, Target::Restarting(3)], &anchor, 2, PUT_RETRY_DEADLINE).await;
        assert!(res[2].is_ok(), "anchor must land: {:?}", res[2]);
        assert_eq!(tries, [1, 1, 4]);
        assert!(chunk_acks_ok(&acked(&res), &anchor, 2));
    }

    /// anchor_sync on: the anchor never comes back within the deadline, so
    /// the chunk fails although the quorum acked.
    #[tokio::test(start_paused = true)]
    async fn anchor_that_never_acks_fails_the_chunk() {
        let anchor = [false, false, true];
        let (res, tries) =
            run_anchor(&[Target::Ok, Target::Ok, Target::Dead], &anchor, 2, Duration::from_secs(1)).await;
        assert_eq!(format!("{:#}", res[2].as_ref().unwrap_err()), UNAVAILABLE);
        assert_eq!(tries, [1, 1, 3], "boundary: anchor re-put until the deadline");
        assert!(!chunk_acks_ok(&acked(&res), &anchor, 2), "quorum without the anchor must not commit");
        // Negative boundary: the anchor alone acked is still short of quorum.
        assert!(!chunk_acks_ok(&[false, false, true], &anchor, 2));
        assert!(chunk_acks_ok(&[true, false, true], &anchor, 2));
    }

    /// anchor_sync off (manager sends no anchor addresses) and an old
    /// manager (no field): quorum behaviour as before, a restarting target
    /// is dropped once the quorum acked and the chunk commits.
    #[tokio::test(start_paused = true)]
    async fn no_anchor_flags_keep_the_quorum_behaviour() {
        let none = [false, false, false];
        let (res, _) =
            run_anchor(&[Target::Ok, Target::Ok, Target::FailThenHang], &none, 2, PUT_RETRY_DEADLINE).await;
        assert!(res[2].is_err(), "returned without waiting for the retrying target");
        assert!(chunk_acks_ok(&acked(&res), &none, 2));
        assert!(!chunk_acks_ok(&[true, false, false], &none, 2));
    }

    #[test]
    fn quorum_is_the_ack_floor_capped_at_the_targets() {
        assert_eq!(put_quorum(2, 2), 2, "default floor 2 over two targets");
        assert_eq!(put_quorum(3, 2), 2);
        assert_eq!(put_quorum(3, 1), 2, "at least ceil(rf/2)");
        assert_eq!(put_quorum(1, 2), 1, "capped at the target count");
        assert_eq!(put_quorum(3, 0), 2, "older manager: the default floor 2");
        assert_eq!(put_quorum(1, 0), 1);
    }

    /// #150: quorum met; a target in its retry ladder is not waited for.
    /// Short of quorum, the same target is still waited for.
    #[tokio::test(start_paused = true)]
    async fn quorum_met_does_not_wait_for_a_retrying_target() {
        let within = |q| tokio::time::timeout(Duration::from_secs(1), run(&[Target::Ok, Target::FailThenHang], q, PUT_RETRY_DEADLINE));
        let (res, _) = within(1).await.expect("returned once the quorum acked");
        assert!(res[0].is_ok());
        assert!(format!("{:#}", res[1].as_ref().unwrap_err()).contains("code=Unavailable"));
        assert!(within(2).await.is_err(), "short quorum keeps waiting on the retry");
    }

    /// #150: a target restarting (Unavailable twice) is re-put while the
    /// chunk is short of quorum, and acks.
    #[tokio::test(start_paused = true)]
    async fn short_quorum_retries_a_restarting_target() {
        let (res, tries) = run(&[Target::Ok, Target::Restarting(2)], 2, PUT_RETRY_DEADLINE).await;
        assert!(res[1].is_ok(), "{:?}", res[1]);
        assert_eq!(tries, [1, 3]);
    }

    /// #150: a target that never comes back fails with its own error once
    /// the next backoff would cross the deadline; a refusal is not retried.
    #[tokio::test(start_paused = true)]
    async fn short_quorum_gives_up_at_the_deadline() {
        // 0 + 0.25 + 0.5 s retries fit in 1 s, the next 1 s backoff does not.
        let (res, tries) = run(&[Target::Ok, Target::Dead, Target::Refuses], 3, Duration::from_secs(1)).await;
        assert_eq!(format!("{:#}", res[1].as_ref().unwrap_err()), UNAVAILABLE);
        assert_eq!(tries, [1, 3, 1], "boundary: 3 attempts in 1 s, refusal once");
    }
}

#[cfg(test)]
mod perf_io_concurrency_tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[tokio::test]
    async fn upload_segments_keeps_at_most_n_in_flight_in_order() {
        for n in [1usize, 2, 4] {
            let inflight = Arc::new(AtomicUsize::new(0));
            let peak = Arc::new(AtomicUsize::new(0));
            let res = upload_segments(6, n, |i| {
                let (inflight, peak) = (inflight.clone(), peak.clone());
                async move {
                    let now = inflight.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    // Later segments finish first: order must still hold.
                    tokio::time::sleep(Duration::from_millis(30 - 4 * i as u64)).await;
                    inflight.fetch_sub(1, Ordering::SeqCst);
                    Ok(i * 10)
                }
            })
            .await
            .unwrap();
            assert_eq!(peak.load(Ordering::SeqCst), n, "concurrency {n}");
            assert_eq!(res, vec![0, 10, 20, 30, 40, 50]);
        }
    }

    #[tokio::test]
    async fn upload_segments_n1_is_sequential_and_stops_at_first_error() {
        let started = Arc::new(AtomicUsize::new(0));
        let res: Result<Vec<usize>> = upload_segments(4, 1, |i| {
            let started = started.clone();
            async move {
                started.fetch_add(1, Ordering::SeqCst);
                if i == 1 { bail!("segment {i} failed") } else { Ok(i) }
            }
        })
        .await;
        assert_eq!(res.unwrap_err().to_string(), "segment 1 failed");
        assert_eq!(started.load(Ordering::SeqCst), 2, "no segment starts after the failure");
    }

    #[tokio::test]
    async fn upload_segments_returns_lowest_index_error() {
        let started = Arc::new(AtomicUsize::new(0));
        let res: Result<Vec<usize>> = upload_segments(6, 2, |i| {
            let started = started.clone();
            async move {
                started.fetch_add(1, Ordering::SeqCst);
                match i {
                    // Segment 1 fails after segment 2 already failed.
                    1 => {
                        tokio::time::sleep(Duration::from_millis(30)).await;
                        bail!("segment 1 failed")
                    }
                    2 => bail!("segment 2 failed"),
                    _ => Ok(i),
                }
            }
        })
        .await;
        assert_eq!(res.unwrap_err().to_string(), "segment 1 failed");
        assert_eq!(started.load(Ordering::SeqCst), 3, "only segments 0..=2 started");
    }

    #[tokio::test]
    async fn spawn_bounded_drops_when_full_and_never_blocks() {
        let permits = Arc::new(tokio::sync::Semaphore::new(1));
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        assert!(spawn_bounded(&permits, async move {
            let _ = rx.await;
        }));
        // Bound full: dropped immediately, not queued.
        let ran = Arc::new(AtomicUsize::new(0));
        let r = ran.clone();
        assert!(!spawn_bounded(&permits, async move {
            r.fetch_add(1, Ordering::SeqCst);
        }));
        tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while permits.available_permits() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("permit released when the task ends");
        assert!(spawn_bounded(&permits, async {}));
        tokio::task::yield_now().await;
        assert_eq!(ran.load(Ordering::SeqCst), 0, "dropped put never ran");
    }
}

#[cfg(test)]
mod cr_6_6_should_notify_tests {
    use super::should_notify;

    #[test]
    fn first_read_of_any_chunk_notifies() {
        assert!(should_notify(None, 0));
        assert!(should_notify(None, 7));
    }

    #[test]
    fn sequential_hits_on_the_same_chunk_notify_once() {
        // 32 sequential 128 KB reads of one 4 MB chunk: only the FIRST
        // transition into chunk 0 should notify.
        let mut last: Option<u32> = None;
        let mut notify_count = 0;
        for _ in 0..32 {
            if should_notify(last, 0) {
                notify_count += 1;
            }
            last = Some(0);
        }
        assert_eq!(notify_count, 1);
    }

    #[test]
    fn a_new_chunk_index_notifies_again() {
        assert!(!should_notify(Some(3), 3));
        assert!(should_notify(Some(3), 4));
    }
}

#[cfg(test)]
mod report_as_scanner_tests {
    use super::report_as_scanner;
    use crate::local_cache::ATIME_UPDATE_MIN_BYTES;

    #[test]
    fn scanner_below_one_mib_viewer_at_or_above() {
        assert!(report_as_scanner(0), "fresh fh (tail probe)");
        assert!(report_as_scanner(128 * 1024), "header probe");
        assert!(report_as_scanner(ATIME_UPDATE_MIN_BYTES as u64 - 1));
        assert!(!report_as_scanner(ATIME_UPDATE_MIN_BYTES as u64));
    }
}

#[cfg(test)]
mod cr2_8_3_is_viewer_read_tests {
    use super::is_viewer_read;
    use crate::local_cache::ATIME_UPDATE_MIN_BYTES;

    #[test]
    fn disk_hit_is_promoted_into_readahead_memory_cache() {
        use crate::readahead::{ReadAheadEngine, ReadAheadMode};
        let engine = ReadAheadEngine::new(
            ReadAheadMode::Disabled,
            dtfs_client::client::DtfsClient::new(),
            60,
            1 << 20,
            2,
        );
        let data = bytes::Bytes::from_static(b"chunk bytes");
        super::promote_disk_hit(&engine, &["n:1".to_string(), "n:2".to_string()], "cid", &data);
        // Looked up via any candidate key; the first candidate holds it.
        assert_eq!(engine.get_cached("n:1", "cid"), Some(data.clone()));
        // Negative: no candidates -> nothing stored, no panic.
        super::promote_disk_hit(&engine, &[], "other", &data);
        assert_eq!(engine.cache_len(), 1);
    }

    #[test]
    fn below_threshold_and_no_readahead_is_scanner() {
        assert!(!is_viewer_read(0, false));
        assert!(!is_viewer_read((ATIME_UPDATE_MIN_BYTES - 1) as u64, false));
    }

    #[test]
    fn cumulative_bytes_crossing_the_threshold_is_viewer() {
        // A handful of 128 KB kernel reads accumulating past 1 MiB on one
        // fh must be classified as a viewer even though no single call
        // ever reached the threshold (the FUSE-11 bug: the old code
        // passed only the per-call length).
        assert!(is_viewer_read(ATIME_UPDATE_MIN_BYTES as u64, false));
        assert!(is_viewer_read(ATIME_UPDATE_MIN_BYTES as u64 + 1, false));
    }

    #[test]
    fn active_readahead_is_viewer_regardless_of_bytes_so_far() {
        assert!(is_viewer_read(0, true));
        assert!(is_viewer_read(128 * 1024, true));
    }
}

#[cfg(test)]
mod cr_6_6_foreground_single_flight_tests {
    use super::{claim_foreground_fetch, complete_foreground_fetch, ForegroundFetchClaim};
    use dashmap::DashMap;

    /// Two concurrent misses on the SAME chunk_id: the first claim must be
    /// the Owner, the second (before the Owner completes) must be a
    /// Waiter — i.e. only one caller is ever responsible for the real
    /// fetch, which is the property that keeps a single `GetChunk` in
    /// flight for the chunk regardless of how many kernel reads race
    /// into it.
    #[test]
    fn second_concurrent_claim_is_a_waiter_not_a_second_owner() {
        let inflight: DashMap<String, tokio::sync::watch::Receiver<Option<bytes::Bytes>>> =
            DashMap::new();

        let first = claim_foreground_fetch(&inflight, "chunk-a");
        assert!(matches!(first, ForegroundFetchClaim::Owner(_)));

        let second = claim_foreground_fetch(&inflight, "chunk-a");
        assert!(matches!(second, ForegroundFetchClaim::Waiter(_)));

        // A different chunk_id is unaffected — its own Owner.
        let other = claim_foreground_fetch(&inflight, "chunk-b");
        assert!(matches!(other, ForegroundFetchClaim::Owner(_)));
    }

    /// The Waiter's receiver resolves to the Owner's published bytes, and
    /// `complete_foreground_fetch` removes the entry so the NEXT miss of
    /// this chunk_id starts a fresh single-flight round rather than
    /// joining a stale, already-resolved one.
    #[tokio::test]
    async fn waiter_receives_owners_result_and_entry_is_cleared() {
        let inflight: DashMap<String, tokio::sync::watch::Receiver<Option<bytes::Bytes>>> =
            DashMap::new();

        let owner_tx = match claim_foreground_fetch(&inflight, "chunk-a") {
            ForegroundFetchClaim::Owner(tx) => tx,
            ForegroundFetchClaim::Waiter(_) => panic!("first claim must be Owner"),
        };
        let mut waiter_rx = match claim_foreground_fetch(&inflight, "chunk-a") {
            ForegroundFetchClaim::Waiter(rx) => rx,
            ForegroundFetchClaim::Owner(_) => panic!("second claim must be Waiter"),
        };

        let payload = bytes::Bytes::from_static(b"chunk bytes");
        complete_foreground_fetch(&inflight, "chunk-a", owner_tx, Some(payload.clone()));

        waiter_rx.changed().await.expect("owner published a result");
        assert_eq!(waiter_rx.borrow().as_ref(), Some(&payload));

        // Entry cleared: the next claim for this chunk_id is a fresh Owner.
        assert!(!inflight.contains_key("chunk-a"));
        let next = claim_foreground_fetch(&inflight, "chunk-a");
        assert!(matches!(next, ForegroundFetchClaim::Owner(_)));
    }

    /// The Owner's fetch failing (published as `None`) must let the
    /// Waiter distinguish "no bytes" from "still fetching" so it falls
    /// back to its own fetch instead of returning zero-length data.
    #[tokio::test]
    async fn waiter_sees_none_when_owners_fetch_failed() {
        let inflight: DashMap<String, tokio::sync::watch::Receiver<Option<bytes::Bytes>>> =
            DashMap::new();

        let owner_tx = match claim_foreground_fetch(&inflight, "chunk-a") {
            ForegroundFetchClaim::Owner(tx) => tx,
            ForegroundFetchClaim::Waiter(_) => panic!("first claim must be Owner"),
        };
        let mut waiter_rx = match claim_foreground_fetch(&inflight, "chunk-a") {
            ForegroundFetchClaim::Waiter(rx) => rx,
            ForegroundFetchClaim::Owner(_) => panic!("second claim must be Waiter"),
        };

        complete_foreground_fetch(&inflight, "chunk-a", owner_tx, None);

        waiter_rx.changed().await.expect("owner published a (failure) result");
        assert_eq!(waiter_rx.borrow().as_ref(), None);
    }
}

#[cfg(test)]
mod cr_6_5_metadata_cache_bound_tests {
    use super::{evict_metadata_cache, sweep_expired_metadata_cache_entries, FileLocations};
    use dashmap::DashMap;
    use std::collections::VecDeque;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    /// Built through a free function on purpose (same rustc 1.94 struct-
    /// literal ICE workaround as `rev_2_1_chunk_index_tests::locs`).
    fn empty_locations(_path: &str) -> FileLocations {
        FileLocations {
            total_size: 0,
            chunks: Vec::new(),
            volume_id: "default".to_string(),
            chunk_size: 4 * 1024 * 1024,
            created_at_ms: 0,
            modified_at_ms: 0,
            is_directory: false,
            is_symlink: false,
            fill: None,
        }
    }

    #[test]
    fn symlink_bit_propagates_into_attrs() {
        let mut loc = empty_locations("/l");
        assert!(!super::file_attr_from_locations(&loc).is_symlink);
        loc.is_symlink = true;
        assert!(super::file_attr_from_locations(&loc).is_symlink);
    }

    #[test]
    fn insert_5000_stays_bounded() {
        let cache: DashMap<String, (Arc<FileLocations>, Instant)> = DashMap::new();
        let mut order: VecDeque<String> = VecDeque::new();
        for i in 0..5000 {
            let path = format!("/movies/{i}.mkv");
            cache.insert(path.clone(), (Arc::new(empty_locations(&path)), Instant::now()));
            order.push_back(path);
            evict_metadata_cache(&cache, &mut order, 4096);
        }
        assert!(cache.len() <= 4096, "cache grew past the bound: {}", cache.len());
        // The most recently inserted path must still be present (FIFO
        // evicts the oldest, never the newest).
        assert!(cache.contains_key("/movies/4999.mkv"));
        // An early path must have been evicted.
        assert!(!cache.contains_key("/movies/0.mkv"));
    }

    #[test]
    fn expired_entry_gone_after_sweep() {
        let cache: DashMap<String, (Arc<FileLocations>, Instant)> = DashMap::new();
        cache.insert(
            "/stale.mkv".to_string(),
            (Arc::new(empty_locations("/stale.mkv")), Instant::now() - Duration::from_secs(120)),
        );
        cache.insert(
            "/fresh.mkv".to_string(),
            (Arc::new(empty_locations("/fresh.mkv")), Instant::now()),
        );
        sweep_expired_metadata_cache_entries(&cache, Duration::from_secs(60));
        assert!(!cache.contains_key("/stale.mkv"), "expired entry must be swept");
        assert!(cache.contains_key("/fresh.mkv"), "fresh entry must survive the sweep");
    }
}

#[cfg(test)]
mod cr_6_4_resolve_refreshed_volume_id_tests {
    use super::resolve_refreshed_volume_id;

    #[test]
    fn nonempty_response_wins() {
        assert_eq!(resolve_refreshed_volume_id("strict", Some("default")), "strict");
        assert_eq!(resolve_refreshed_volume_id("strict", None), "strict");
    }

    #[test]
    fn empty_response_keeps_cached_value() {
        // an older manager sends "" — never silently downgrade to "default"
        // when this client already believes the file is on "strict".
        assert_eq!(resolve_refreshed_volume_id("", Some("strict")), "strict");
    }

    #[test]
    fn empty_response_and_no_cache_falls_back_to_default() {
        assert_eq!(resolve_refreshed_volume_id("", None), "default");
    }
}

#[cfg(test)]
mod r1_dirty_cap_tests {
    use super::dirty_cap_exceeded;
    use crate::writebuf::DIRTY_BYTES_CAP;

    #[test]
    fn under_cap_is_not_exceeded() {
        assert!(!dirty_cap_exceeded(0, 100, DIRTY_BYTES_CAP));
        assert!(!dirty_cap_exceeded(DIRTY_BYTES_CAP - 1024, 100, DIRTY_BYTES_CAP));
    }

    #[test]
    fn meeting_or_crossing_cap_is_exceeded() {
        let cap = DIRTY_BYTES_CAP;
        assert!(dirty_cap_exceeded(cap, 1, cap));
        assert!(dirty_cap_exceeded(cap - 10, 10, cap), "meeting the cap exactly counts");
        assert!(dirty_cap_exceeded(cap, 0, cap), "already at the cap with nothing incoming");
    }

    #[test]
    fn saturates_instead_of_overflowing() {
        assert!(dirty_cap_exceeded(usize::MAX, usize::MAX, DIRTY_BYTES_CAP));
    }
}

#[cfg(test)]
mod cr_1_2_seed_tests {
    use super::{chunks_needing_seed, WriteBuffer};

    // (a) CR-1-2 drops the old `effective_offset > 0` gate: a write at
    // offset 0 of an as-yet-unbuffered chunk must still be flagged for
    // seeding, not skipped just because it starts at the beginning.
    #[test]
    fn offset_zero_is_flagged_for_seeding() {
        let wb = WriteBuffer::new(4096);
        let touched = chunks_needing_seed(&wb, "/f", 4096, 0, 100);
        assert_eq!(touched, vec![0], "chunk 0 must be seeded, not skipped");
    }

    // (b) a write straddling two chunks must flag BOTH for seeding when
    // neither is already fully buffered.
    #[test]
    fn straddling_write_flags_both_chunks() {
        let wb = WriteBuffer::new(4096);
        let touched = chunks_needing_seed(&wb, "/f", 4096, 4096 - 50, 100);
        assert_eq!(touched, vec![0, 1], "both straddled chunks need seeding");
    }

    // A chunk that is already fully buffered (e.g. a previous seed + write
    // already completed it) must NOT be flagged again.
    #[test]
    fn fully_buffered_chunk_is_not_flagged() {
        let wb = WriteBuffer::new(4096);
        wb.write("/f", 0, &vec![0u8; 4096]); // fully covers chunk 0
        let touched = chunks_needing_seed(&wb, "/f", 4096, 0, 100);
        assert!(touched.is_empty(), "already-complete chunk needs no seed");
    }

    // A write spanning three chunks where only the middle one is already
    // resident-and-complete must flag exactly the other two.
    #[test]
    fn only_incomplete_chunks_are_flagged() {
        let wb = WriteBuffer::new(4096);
        wb.write("/f", 4096, &vec![0u8; 4096]); // chunk 1 fully buffered
        let touched = chunks_needing_seed(&wb, "/f", 4096, 0, 4096 * 3);
        assert_eq!(touched, vec![0, 2]);
    }
}

#[cfg(test)]
mod r2_segments_committable_tests {
    use super::segments_committable;
    use crate::writebuf::ChunkSegment;

    fn seg(chunk_index: u32, offset_in_chunk: usize, needs_seed: bool) -> ChunkSegment {
        ChunkSegment {
            chunk_index,
            data: bytes::Bytes::from_static(b"x"),
            offset_in_chunk,
            needs_seed,
            since: None,
            gaps: Vec::new(),
        }
    }

    #[test]
    fn all_aligned_segments_are_committable() {
        let segs = vec![seg(0, 0, false), seg(1, 0, false), seg(2, 0, false)];
        assert!(segments_committable(&segs, |_| false).is_ok());
    }

    #[test]
    fn a_single_mid_chunk_segment_is_refused() {
        let segs = vec![seg(0, 0, false), seg(1, 4096, true), seg(2, 0, false)];
        let err = segments_committable(&segs, |_| false).unwrap_err();
        assert!(err.contains("chunk 1"), "error must name the offending chunk: {err}");
        assert!(err.contains("4096"));
    }

    #[test]
    fn empty_segments_are_committable() {
        assert!(segments_committable(&[], |_| true).is_ok());
    }
}

#[cfg(test)]
mod cr_1_5_chunk_id_tests {
    use super::blake3_hex;

    #[test]
    fn is_deterministic_and_64_hex_chars() {
        let a = blake3_hex(b"hello world");
        let b = blake3_hex(b"hello world");
        assert_eq!(a, b, "same bytes must hash to the same id every time");
        assert_eq!(a.len(), 64, "BLAKE3 hex digest is 64 chars");
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[test]
    fn differs_for_different_content() {
        assert_ne!(blake3_hex(b"hello world"), blake3_hex(b"hello world!"));
    }

    // The core CR-1-5 contract: a data node that returns a chunk_id other
    // than the one this segment actually hashes to must be rejected — the
    // comparison `write_chunk_bytes` result feeds is exactly `blake3_hex(data)
    // != put_resp.chunk_id`.
    #[test]
    fn mismatch_against_declared_id_is_detectable() {
        let data = b"segment bytes";
        let declared = blake3_hex(data);
        let node_returned = blake3_hex(b"different bytes entirely");
        assert_ne!(
            declared, node_returned,
            "a tampered/mismatched response must not equal what we declared and hashed"
        );
    }
}

#[cfg(test)]
mod cr_1_4_ghost_unlink_tests {
    use super::should_ghost_unlink;

    // A file that already committed at least one chunk must NEVER be
    // ghost-unlinked, no matter how the flush fails — this is the FUSE-3
    // regression: a 20 MB file with 4 chunks already committed via
    // write()-driven batch flushes was unlinked (tail dropped) because a
    // stale per-fh `was_fresh` snapshot said "fresh".
    #[test]
    fn never_unlinks_a_file_with_any_committed_chunk() {
        assert!(!should_ghost_unlink(true, true), "committed_any must veto the unlink");
        assert!(!should_ghost_unlink(false, true));
    }

    // A brand-new file (create()'d, never committed) whose only flush
    // attempt fails is the one case the ghost-unlink exists for.
    #[test]
    fn unlinks_only_a_never_committed_file_on_flush_failure() {
        assert!(should_ghost_unlink(true, false));
        assert!(!should_ghost_unlink(false, false), "a successful flush is never unlinked");
    }
}

#[cfg(test)]
mod cr_1_3_flush_release_gating_tests {
    use super::{other_writer_open, OpenFlags};

    // open RO + RW on the same path: releasing the RO fh must NOT drop the
    // write buffer while the RW fh (a writer still mid-stream) is open.
    #[test]
    fn ro_release_must_not_win_when_a_writer_is_still_open() {
        let remaining_after_ro_removed =
            vec![("/f".to_string(), OpenFlags::ReadWrite)];
        assert!(
            other_writer_open(&remaining_after_ro_removed, "/f"),
            "the RW fh is still open, so the RO release must not drop the buffer"
        );
    }

    // Releasing the RW fh (the last writer) with no other writable fh left
    // open must clear the way to drop the write buffer.
    #[test]
    fn rw_release_with_no_other_writer_frees_the_buffer() {
        let remaining_after_rw_removed: Vec<(String, OpenFlags)> = vec![];
        assert!(!other_writer_open(&remaining_after_rw_removed, "/f"));

        // A remaining READ-ONLY fh on the same path must not count as a
        // writer either.
        let remaining_with_only_a_reader =
            vec![("/f".to_string(), OpenFlags::ReadOnly)];
        assert!(!other_writer_open(&remaining_with_only_a_reader, "/f"));
    }

    // A writable fh on a DIFFERENT path must never block this path's
    // buffer from being dropped.
    #[test]
    fn other_path_writer_is_irrelevant() {
        let remaining = vec![("/other".to_string(), OpenFlags::ReadWrite)];
        assert!(!other_writer_open(&remaining, "/f"));
    }

    /// knfsd reopen: a second writable open on the same path joins the
    /// first handle's lease owner; other paths, readers and detached
    /// handles never lend theirs.
    #[test]
    fn writable_reopen_shares_the_same_path_lease_owner() {
        use super::shared_lease_owner;
        let o = |p: &str, owner: Option<&str>| (p.to_string(), owner.map(str::to_string));
        let others = vec![o("/f", None), o("/g", Some("h:1")), o("/f", Some("h:2"))];
        assert_eq!(shared_lease_owner(&others, "/f").as_deref(), Some("h:2"));
        assert_eq!(shared_lease_owner(&[o("/g", Some("h:1"))], "/f"), None);
        assert_eq!(shared_lease_owner(&[o("/f", None)], "/f"), None);
        assert_eq!(shared_lease_owner(&[o("/f\0detached-1", Some("h:1"))], "/f"), None);
        assert_eq!(shared_lease_owner(&[], "/f"), None);
    }

    /// release() keeps a shared lease while another handle still uses its
    /// owner; the last handle (or a different owner) releases.
    #[test]
    fn release_keeps_lease_while_owner_still_open() {
        use super::lease_owner_still_open;
        assert!(lease_owner_still_open(&[None, Some("h:2".into())], "h:2"));
        assert!(!lease_owner_still_open(&[], "h:2"));
        assert!(!lease_owner_still_open(&[None, Some("h:3".into())], "h:2"));
    }
}

#[cfg(test)]
mod bu2_reroute_tests {
    use super::is_resource_exhausted;

    #[test]
    fn classifies_resource_exhausted_vs_other() {
        let exhausted = anyhow::anyhow!(
            "put_chunk RPC failed (code=ResourceExhausted, attempts=3): disk full (ENOSPC)"
        );
        assert!(is_resource_exhausted(&exhausted));

        let internal = anyhow::anyhow!(
            "put_chunk RPC failed (code=Internal, attempts=1): write tmp: broken pipe"
        );
        assert!(!is_resource_exhausted(&internal));

        // Context-wrapped chain still matches.
        let wrapped = exhausted_chain();
        assert!(is_resource_exhausted(&wrapped));
    }

    fn exhausted_chain() -> anyhow::Error {
        let base = anyhow::anyhow!("put_chunk RPC failed (code=ResourceExhausted): full");
        base.context("write_chunk failed on replica data01:9500")
    }
}

#[cfg(test)]
mod rev_2_1_chunk_index_tests {
    use super::{ChunkInfo, FileLocations};

    /// Built through a free function on purpose: an inline struct literal in
    /// each test tripped a rustc 1.94 typeck ICE.
    fn locs(entries: &[(u64, &str)]) -> FileLocations {
        let chunks = entries
            .iter()
            .map(|(idx, id)| ChunkInfo {
                chunk_id: (*id).to_string(),
                size: 4 * 1024 * 1024,
                node_addresses: vec!["http://n1:9500".to_string()],
                node_tiers: vec!["cold".to_string()],
                chunk_index: Some(*idx),
            })
            .collect();
        FileLocations {
            total_size: 0,
            chunks,
            volume_id: "default".to_string(),
            chunk_size: 4 * 1024 * 1024,
            created_at_ms: 0,
            modified_at_ms: 0,
            is_directory: false,
            is_symlink: false,
            fill: None,
        }
    }

    /// REV-2-1: a truncate followed by a tail write leaves a single entry at a
    /// high index. Positional lookup handed that entry back for offset 0.
    #[test]
    fn rev_2_1_sparse_file_never_serves_a_neighbouring_chunk() {
        let l = locs(&[(25, "h25")]);
        assert_eq!(l.chunk_at(25).unwrap().chunk_id, "h25");
        assert!(
            l.chunk_at(0).is_none(),
            "offset 0 has no chunk; positional indexing used to hand back h25"
        );
    }

    /// REV-2-1: a gap in the index space must not shift later chunks.
    #[test]
    fn rev_2_1_a_gap_does_not_shift_later_chunks() {
        let l = locs(&[(0, "h0"), (2, "h2"), (3, "h3")]);
        assert_eq!(l.chunk_at(0).unwrap().chunk_id, "h0");
        assert!(l.chunk_at(1).is_none(), "index 1 is a hole");
        assert_eq!(
            l.chunk_at(2).unwrap().chunk_id,
            "h2",
            "positional lookup would have returned h2 for index 1 and h3 for 2"
        );
        assert_eq!(l.chunk_at(3).unwrap().chunk_id, "h3");
    }

    /// The common dense case must behave exactly as before.
    #[test]
    fn rev_2_1_dense_files_are_unaffected() {
        let l = locs(&[(0, "h0"), (1, "h1"), (2, "h2")]);
        for (i, id) in [(0u64, "h0"), (1, "h1"), (2, "h2")] {
            assert_eq!(l.chunk_at(i).unwrap().chunk_id, id);
        }
    }

    /// Back-compat: an older manager sends 0 for EVERY entry, which is
    /// indistinguishable from a real index 0. Those labels must not be
    /// trusted, or a multi-chunk file would resolve every index to entry 0.
    #[test]
    fn rev_2_1_an_older_manager_falls_back_to_positional() {
        let mut l = locs(&[(0, "h0"), (0, "h1"), (0, "h2")]);
        for c in &mut l.chunks {
            c.chunk_index = Some(0);
        }
        assert_eq!(l.chunk_at(1).unwrap().chunk_id, "h1");
        assert_eq!(l.chunk_at(2).unwrap().chunk_id, "h2");
        assert!(l.chunk_at(3).is_none(), "past the end is still absent");
    }

    /// Unsorted labelled input (an older manager, or any non-BTreeMap order)
    /// is sorted at construction so the binary-search lookups are correct.
    #[test]
    fn unsorted_manager_input_is_sorted_for_lookup() {
        let mut l = locs(&[(3, "h3"), (0, "h0"), (7, "h7"), (1, "h1")]);
        super::sort_chunks_by_index(&mut l.chunks);
        for (i, id) in [(0u64, "h0"), (1, "h1"), (3, "h3"), (7, "h7")] {
            assert_eq!(l.chunk_at(i).map(|c| c.chunk_id.as_str()), Some(id), "index {i}");
        }
        assert!(l.chunk_at(2).is_none() && l.chunk_at(8).is_none(), "holes stay holes");
        assert_eq!(l.chunk_count(), 8);
    }

    /// All-zero labels (positional, older manager) keep their order.
    #[test]
    fn positional_labels_keep_order_after_sort() {
        let mut l = locs(&[(0, "a"), (0, "b"), (0, "c")]);
        super::sort_chunks_by_index(&mut l.chunks);
        assert_eq!(l.chunk_at(1).unwrap().chunk_id, "b");
        assert_eq!(l.chunk_count(), 3);
        let w: Vec<(u64, &str)> = l.chunks_in(1, 5).map(|(i, c)| (i, c.chunk_id.as_str())).collect();
        assert_eq!(w, [(1, "b"), (2, "c")]);
    }

    /// `chunks_in` returns exactly the labelled entries in range, skipping
    /// holes; `chunk_count` is max index + 1 even with holes.
    #[test]
    fn chunks_in_respects_holes_and_bounds() {
        let l = locs(&[(0, "h0"), (2, "h2"), (3, "h3"), (9, "h9")]);
        let w: Vec<u64> = l.chunks_in(1, 3).map(|(i, _)| i).collect();
        assert_eq!(w, [2, 3]);
        assert_eq!(l.chunks_in(4, 8).count(), 0);
        assert_eq!(l.chunks_in(10, 20).count(), 0);
        assert_eq!(l.chunk_count(), 10);
        assert_eq!(locs(&[]).chunk_count(), 0);
    }

    /// The post-commit merge keeps `chunks` sorted (lookup invariant).
    #[test]
    fn merge_keeps_chunks_sorted() {
        let mut l = locs(&[(0, "h0"), (5, "h5")]);
        let c = [committed(9, "n9", 1), committed(2, "n2", 1), committed(5, "n5", 1)];
        assert!(super::merge_into_snapshot(Some(&mut l), Some(&c), 1));
        let idx: Vec<u64> = l.chunks.iter().map(super::chunk_label).collect();
        assert_eq!(idx, [0, 2, 5, 9]);
        assert_eq!(l.chunk_at(2).unwrap().chunk_id, "n2");
        assert_eq!(l.chunk_at(5).unwrap().chunk_id, "n5");
    }

    const CS: u64 = 4 * 1024 * 1024;

    fn committed(idx: u32, id: &str, size: u64) -> ChunkInfo {
        super::committed_chunk_info(idx, id, size, vec!["http://w1:9500".to_string()], "warm")
    }

    /// Post-commit merge replaces the committed index, inserts new ones in
    /// index order, grows size to the committed end and leaves others alone.
    #[test]
    fn merge_replaces_and_inserts_committed_chunks_and_grows_size() {
        let mut l = locs(&[(0, "h0"), (1, "h1"), (3, "h3")]);
        l.total_size = 4 * CS;
        let c = [committed(1, "n1", CS), committed(2, "n2", CS), committed(4, "n4", 100)];
        assert!(super::merge_into_snapshot(Some(&mut l), Some(&c), 7), "merge must apply");
        let ids: Vec<&str> = l.chunks.iter().map(|c| c.chunk_id.as_str()).collect();
        assert_eq!(ids, ["h0", "n1", "n2", "h3", "n4"]);
        assert_eq!(l.chunk_at(1).unwrap().node_addresses, ["http://w1:9500"]);
        assert_eq!(l.chunk_at(1).unwrap().node_tiers, ["warm"]);
        assert_eq!(l.chunk_at(0).unwrap().node_addresses, ["http://n1:9500"], "untouched");
        assert_eq!(l.total_size, 4 * CS + 100);
        assert_eq!(l.modified_at_ms, 7);
        // A rewrite below EOF never shrinks the size.
        assert!(super::merge_into_snapshot(Some(&mut l), Some(&[committed(0, "x", 1)]), 8));
        assert_eq!(l.total_size, 4 * CS + 100);
    }

    /// A handle with no snapshot, or a lease-less commit (`None`), takes the
    /// whole-file re-fetch; a snapshot plus committed chunks does not.
    #[test]
    fn full_refetch_only_without_snapshot_or_for_leaseless_commit() {
        let mut l = locs(&[(0, "h0")]);
        assert!(super::merge_into_snapshot(Some(&mut l), Some(&[committed(1, "n1", CS)]), 1));
        assert!(!super::merge_into_snapshot(None, Some(&[committed(1, "n1", CS)]), 1));
        let before = format!("{l:?}");
        assert!(!super::merge_into_snapshot(Some(&mut l), None, 1));
        assert_eq!(format!("{l:?}"), before, "refused merge leaves the snapshot untouched");
    }

    /// Old-manager positional labels (all 0) or an unknown chunk size cannot
    /// be merged by index: refuse without touching the snapshot.
    #[test]
    fn merge_refuses_positional_or_sizeless_snapshots_untouched() {
        let mut old = locs(&[(0, "h0"), (0, "h1")]);
        let before = format!("{old:?}");
        assert!(!super::merge_into_snapshot(Some(&mut old), Some(&[committed(2, "n2", CS)]), 1));
        assert_eq!(format!("{old:?}"), before);
        let mut sizeless = locs(&[]);
        sizeless.chunk_size = 0;
        assert!(!super::merge_into_snapshot(Some(&mut sizeless), Some(&[committed(0, "n0", 1)]), 1));
        assert!(sizeless.chunks.is_empty());
    }

    /// After a batch commit of chunk 0 into a freshly created file, a header
    /// rewrite of chunk 0 must seed from the cluster: the chunk is found with
    /// a replica, and an unseeded partial segment for it is refused.
    #[test]
    fn header_rewrite_after_merge_seeds_from_committed_chunk() {
        let mut l = locs(&[]);
        assert!(super::merge_into_snapshot(Some(&mut l), Some(&[committed(0, "n0", CS)]), 1));
        assert!(!l.chunk_at(0).unwrap().node_addresses.is_empty(), "seed source exists");
        let wb = crate::writebuf::WriteBuffer::new(CS as usize);
        wb.write("/f", 0, b"hdr");
        assert_eq!(super::chunks_needing_seed(&wb, "/f", CS, 0, 3), [0]);
        let segs = wb.flush_all("/f");
        assert!(super::segments_committable(&segs, |i| l.chunk_at(i as u64).is_some()).is_err());
    }

    /// Copy-on-write: merging one holder of a shared snapshot never changes
    /// what another holder (an in-flight read) sees; a second holder of the
    /// same snapshot takes the same merged Arc; a sole owner merges in place.
    #[test]
    fn shared_snapshot_merge_is_copy_on_write() {
        use std::sync::Arc;
        let original = Arc::new(locs(&[(0, "h0")]));
        let reader = original.clone();
        let mut h1 = Some(original.clone());
        let mut h2 = Some(original);
        let mut done = Vec::new();
        let c = [committed(1, "n1", CS)];
        assert!(super::merge_shared(&mut h1, Some(&c), 1, &mut done));
        assert!(super::merge_shared(&mut h2, Some(&c), 1, &mut done));
        assert_eq!(reader.chunks.len(), 1, "another holder's snapshot must not change");
        assert!(reader.chunk_at(1).is_none());
        let (h1, h2) = (h1.unwrap(), h2.unwrap());
        assert_eq!(h1.chunk_at(1).unwrap().chunk_id, "n1");
        assert!(Arc::ptr_eq(&h1, &h2), "holders that shared one snapshot share the merge");
        // Refused merge (lease-less commit) leaves the slot untouched.
        let mut h3 = Some(reader.clone());
        assert!(!super::merge_shared(&mut h3, None, 1, &mut Vec::new()));
        assert!(Arc::ptr_eq(h3.as_ref().unwrap(), &reader));
        // Sole owner: no chunk-list copy (same Vec buffer after the merge).
        drop((h1, h2, h3));
        let mut sole = Some(Arc::new(locs(&[(0, "h0"), (1, "h1")])));
        let buf = sole.as_ref().unwrap().chunks.as_ptr();
        assert!(super::merge_shared(&mut sole, Some(&[committed(1, "n1", CS)]), 1, &mut Vec::new()));
        assert_eq!(sole.as_ref().unwrap().chunks.as_ptr(), buf, "sole owner merges in place");
    }
}

/// Convert epoch milliseconds (i64) to `SystemTime`. Returns `UNIX_EPOCH` when
/// the input is zero or negative — those are sentinels for "not known yet".
fn system_time_from_epoch_ms(ms: i64) -> SystemTime {
    if ms > 0 {
        SystemTime::UNIX_EPOCH + Duration::from_millis(ms as u64)
    } else {
        SystemTime::UNIX_EPOCH
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Bug AV (AV-4-1d) regression #1: the writer used to hardcode
    /// `"hot"` regardless of what the manager resolved. Pinning the
    /// contract so a future refactor can't silently regress.
    #[test]
    fn bug_av_4_1d_fuse_uses_placement_tier_not_hardcoded() {
        assert_eq!(
            fuse_tier_for_placement("cold"),
            "cold",
            "FUSE must propagate the manager-resolved tier, not hardcode 'hot'"
        );
        assert_eq!(fuse_tier_for_placement("warm"), "warm");
        assert_eq!(fuse_tier_for_placement("tape"), "tape");
        assert_eq!(fuse_tier_for_placement("hot"), "hot");
    }

    /// Bug AV (AV-4-1d) regression #2: old managers don't populate
    /// `placement.tier`. FUSE passes empty through so the data-node
    /// uses its legacy "any healthy disk" fallback (matches pre-fix
    /// behaviour for older clusters).
    #[test]
    fn bug_av_4_1d_fuse_empty_tier_preserves_legacy_fallback() {
        assert_eq!(fuse_tier_for_placement(""), "");
    }

    #[test]
    fn test_system_time_from_epoch_positive() {
        let t = system_time_from_epoch_secs(1_000_000);
        let elapsed = t.duration_since(SystemTime::UNIX_EPOCH).unwrap();
        assert_eq!(elapsed.as_secs(), 1_000_000);
    }

    #[test]
    fn test_system_time_from_epoch_zero() {
        let t = system_time_from_epoch_secs(0);
        assert_eq!(t, SystemTime::UNIX_EPOCH);
    }

    #[test]
    fn test_system_time_from_epoch_negative() {
        let t = system_time_from_epoch_secs(-1);
        assert_eq!(t, SystemTime::UNIX_EPOCH);
    }

    #[test]
    fn test_file_attr_from_locations() {
        let loc = FileLocations {
            total_size: 42,
            chunks: Vec::new(),
            volume_id: "default".to_string(),
            chunk_size: 128 * 1024 * 1024,
            created_at_ms: 0,
            modified_at_ms: 0,
            is_directory: false,
            is_symlink: false,
            fill: None,
        };
        let attr = file_attr_from_locations(&loc);
        assert_eq!(attr.size, 42);
        assert!(!attr.is_directory);
    }

    /// SOAK-RECOVERY-2026-05-18 bugs A+B (FUSE side): when the manager
    /// reports `is_directory=true` (either an explicit mkdir entry or a
    /// synthetic directory implied by a child file path), `file_attr_from_
    /// locations` must propagate that flag through to the FUSE FileAttr.
    /// Before the fix, `is_directory` was hardcoded `false`, so every
    /// `getattr` returned "regular file" and `ls`/`stat` lost the
    /// directory-ness.
    #[test]
    fn bug_a_b_directory_is_directory_propagates_through_attrs() {
        let loc = FileLocations {
            total_size: 0,
            chunks: Vec::new(),
            volume_id: "default".to_string(),
            chunk_size: 0,
            created_at_ms: 1,
            modified_at_ms: 1,
            is_directory: true,
            is_symlink: false,
            fill: None,
        };
        let attr = file_attr_from_locations(&loc);
        assert!(attr.is_directory, "directory bit must round-trip into FileAttr");
        // A directory's logical size is moot — we report a placeholder
        // (4096 — one filesystem block) so `stat` doesn't say 0 bytes.
        assert_eq!(attr.size, 4096);
    }

    /// CO-1-6: the old `(file_size - offset) as u32` truncated mod 2^32, so a
    /// read at the start of a >= 4 GiB file clamped to 0 (premature EOF). The
    /// helper must clamp the available byte count to u32::MAX before the cast.
    #[test]
    fn co_1_6_effective_read_len_is_u32_safe() {
        const GIB: u64 = 1024 * 1024 * 1024;
        // Exactly 4 GiB available, 128 KiB requested. Naive `(4*GIB) as u32`
        // == 0, so the read returned nothing; the helper must return 131072.
        assert_eq!(
            effective_read_len(4 * GIB, 0, 131072),
            131072,
            "4 GiB available must not wrap to 0"
        );
        // 5 GiB file, read 128 KiB starting 64 bytes before the 4 GiB mark:
        // available = 5 GiB - (4 GiB - 64) = 1 GiB + 64, still > u32::MAX, so
        // the request size wins.
        assert_eq!(
            effective_read_len(5 * GIB, 4 * GIB - 64, 131072),
            131072,
            "available far exceeds the request; request size governs"
        );
        // Tail of a small file: only 10 bytes remain, request 4096 -> 10.
        assert_eq!(
            effective_read_len(100, 90, 4096),
            10,
            "near EOF the available remainder clamps the request"
        );
        // Available exactly u32::MAX is representable and must not wrap.
        assert_eq!(
            effective_read_len(u32::MAX as u64, 0, u32::MAX),
            u32::MAX,
            "u32::MAX bytes available is exact, not a wrap"
        );
    }

    // CO-3-10 helpers: mirror exactly how `read_candidates` builds the
    // per-chunk `known_locations` HashMap from the populated DashMap, then
    // drive `select_read_replica` through it. This is the populate-then-select
    // path the bug killed (the map was never populated).
    fn known_for(map: &DashMap<String, Location>, addrs: &[String]) -> HashMap<String, Location> {
        addrs
            .iter()
            .filter_map(|a| map.get(a).map(|l| (a.clone(), l.clone())))
            .collect()
    }

    /// CO-3-10: with the map populated from the manager's per-replica
    /// locations, a NON-first replica that matches `read_location_priority`
    /// is selected (operator intent beats list order). Before the fix the
    /// map was empty, so every replica looked CrossRegion and the first one
    /// won regardless of priority.
    #[test]
    fn co_3_10_populated_locations_select_priority_replica() {
        let known: DashMap<String, Location> = DashMap::new();
        let addrs = vec!["node-a:9500".to_string(), "node-b:9500".to_string()];
        // Manager-sent locations, positionally aligned: node-a is far
        // (us/east), node-b is in the operator-preferred datacenter.
        let locs = vec![
            Location::new("us", "east", "rack-1", "host-a"),
            Location::new("eu", "fra", "rack-2", "host-b"),
        ];
        learn_locations(&known, &addrs, &locs);
        assert_eq!(known.len(), 2, "both replica locations must be learned");

        // Client far from both; only the priority list distinguishes them.
        let client = Location::new("us", "west", "rack-9", "host-z");
        let replicas: Vec<(String, String)> =
            addrs.iter().map(|a| (a.clone(), String::new())).collect();
        let priority = vec!["fra".to_string()];
        let picked = dtfs_client::location::select_read_replica(
            Some(&client),
            &replicas,
            &known_for(&known, &addrs),
            &priority,
        );
        assert_eq!(
            picked.as_deref(),
            Some("node-b:9500"),
            "the non-first replica matching read_location_priority must win"
        );
    }

    /// CO-3-10: with the map populated, a strictly-nearer NON-first replica
    /// wins on pure distance (no priority configured).
    #[test]
    fn co_3_10_populated_locations_select_nearer_replica() {
        let known: DashMap<String, Location> = DashMap::new();
        let addrs = vec!["far:9500".to_string(), "near:9500".to_string()];
        let locs = vec![
            Location::new("us", "east", "rack-1", "host-a"),
            Location::new("eu", "fra", "rack-2", "host-b"),
        ];
        learn_locations(&known, &addrs, &locs);
        let client = Location::new("eu", "fra", "rack-2", "host-c"); // same rack as "near"
        let replicas: Vec<(String, String)> =
            addrs.iter().map(|a| (a.clone(), String::new())).collect();
        let picked = dtfs_client::location::select_read_replica(
            Some(&client),
            &replicas,
            &known_for(&known, &addrs),
            &[],
        );
        assert_eq!(
            picked.as_deref(),
            Some("near:9500"),
            "the strictly-nearer non-first replica must win on distance"
        );
    }

    /// CO-3-10: an older manager sends no node_locations (or all-empty
    /// placeholders). `learn_locations` must insert nothing, and selection
    /// must fall back to the first replica without panicking.
    #[test]
    fn co_3_10_older_manager_empty_locations_falls_back() {
        let known: DashMap<String, Location> = DashMap::new();
        let addrs = vec!["node-a:9500".to_string(), "node-b:9500".to_string()];

        // Case 1: no locations at all (shorter vec).
        learn_locations(&known, &addrs, &[]);
        assert_eq!(known.len(), 0, "no locations -> nothing learned");

        // Case 2: all-empty placeholders (manager has the addr but no
        // registered Location for the node).
        let empties = vec![Location::new("", "", "", ""), Location::new("", "", "", "")];
        learn_locations(&known, &addrs, &empties);
        assert_eq!(known.len(), 0, "all-empty locations must not be learned");

        let client = Location::new("eu", "fra", "rack-1", "host-z");
        let replicas: Vec<(String, String)> =
            addrs.iter().map(|a| (a.clone(), String::new())).collect();
        let picked = dtfs_client::location::select_read_replica(
            Some(&client),
            &replicas,
            &known_for(&known, &addrs),
            &["fra".to_string()],
        );
        assert_eq!(
            picked.as_deref(),
            Some("node-a:9500"),
            "empty known_locations must fall back to the first replica"
        );
    }
}

#[cfg(test)]
mod audit_write_path_tests {
    use super::*;
    use crate::writebuf::ChunkSegment;

    fn seg(chunk_index: u32, needs_seed: bool) -> ChunkSegment {
        ChunkSegment {
            chunk_index,
            data: Bytes::from_static(b"x"),
            offset_in_chunk: 0,
            needs_seed,
            since: None,
            gaps: Vec::new(),
        }
    }

    // Ghost-unlink: an opened (pre-existing) file starts committed, so a
    // failed final flush never deletes it.
    #[test]
    fn opened_existing_file_is_never_ghost_unlinked() {
        assert!(!should_ghost_unlink(true, committed_any_on_open(false)));
    }

    // A batch-committed file (mark_committed_and_refresh set committed_any)
    // survives a failed final flush; a fresh create with a failed first
    // flush is the one case that is unlinked.
    #[test]
    fn fresh_create_failed_first_flush_unlinks_but_committed_does_not() {
        assert!(should_ghost_unlink(true, committed_any_on_open(true)));
        let after_batch_commit = true;
        assert!(!should_ghost_unlink(true, after_batch_commit));
    }

    #[test]
    fn unseeded_partial_segment_for_existing_chunk_is_refused() {
        let err = segments_committable(&[seg(0, true)], |i| i == 0).unwrap_err();
        assert!(err.contains("chunk 0") && err.contains("exists on the cluster"), "{err}");
    }

    #[test]
    fn unseeded_partial_segment_for_new_chunk_is_committable() {
        assert!(segments_committable(&[seg(3, true)], |i| i == 0).is_ok());
    }

    #[test]
    fn seeded_or_complete_segment_for_existing_chunk_is_committable() {
        assert!(segments_committable(&[seg(0, false)], |_| true).is_ok());
    }

    #[test]
    fn seed_is_clamped_to_logical_eof() {
        // chunk 1 of 100-byte chunks, cluster holds 100 bytes, EOF at 130.
        assert_eq!(seed_len_within_eof(100, 100, 130), 30);
        assert_eq!(seed_len_within_eof(100, 100, 100), 0, "EOF at chunk start: nothing live");
        assert_eq!(seed_len_within_eof(100, 100, 50), 0, "EOF before chunk: nothing live");
        assert_eq!(seed_len_within_eof(40, 100, 500), 40, "never longer than the chunk");
    }

    #[test]
    fn temp_writer_only_for_bare_unaligned_shrink() {
        let cs = 100;
        assert!(truncate_needs_temp_writer(false, 250, 150, cs));
        assert!(!truncate_needs_temp_writer(true, 250, 150, cs), "writer already open");
        assert!(!truncate_needs_temp_writer(false, 250, 200, cs), "aligned shrink");
        assert!(!truncate_needs_temp_writer(false, 250, 300, cs), "grow");
        assert!(!truncate_needs_temp_writer(false, 250, 250, cs), "no-op");
    }

    #[test]
    fn tail_rewrite_only_for_unaligned_shrink() {
        assert_eq!(tail_rewrite_target(1000, 250, 100), Some((2, 50)));
        assert_eq!(tail_rewrite_target(1000, 300, 100), None, "aligned");
        assert_eq!(tail_rewrite_target(1000, 0, 100), None, "to zero");
        assert_eq!(tail_rewrite_target(100, 250, 100), None, "grow");
        assert_eq!(tail_rewrite_target(250, 250, 100), None, "same size");
        assert_eq!(tail_rewrite_target(1000, 250, 0), None, "unknown chunk size");
    }

    #[test]
    fn chunk_size_mismatch_is_refused() {
        assert!(check_chunk_size_matches(4 << 20, 4 << 20).is_ok());
        assert!(check_chunk_size_matches(0, 4 << 20).is_ok(), "unknown size accepted");
        let err = check_chunk_size_matches(128 << 20, 4 << 20).unwrap_err();
        assert!(err.contains("134217728") && err.contains("4194304"), "{err}");
    }

    // The deadline is a local Instant: renewal depends only on elapsed
    // local time, never on the leader's wall clock.
    #[test]
    fn lease_renews_in_the_last_half_only() {
        let t0 = Instant::now();
        let deadline = lease_deadline_from(t0);
        assert!(!lease_renew_due(deadline, t0));
        assert!(!lease_renew_due(deadline, t0 + Duration::from_millis(WRITE_LEASE_RENEW_AFTER_MS)));
        assert!(lease_renew_due(
            deadline,
            t0 + Duration::from_millis(WRITE_LEASE_RENEW_AFTER_MS + 1)
        ));
        assert!(lease_renew_due(deadline, t0 + Duration::from_millis(WRITE_LEASE_MS * 2)));
    }

    #[test]
    fn a_seeded_partial_chunk_is_not_flagged_again() {
        let wb = WriteBuffer::new(4096);
        wb.seed_chunk("/f", 0, &[1u8; 100]);
        assert!(chunks_needing_seed(&wb, "/f", 4096, 0, 10).is_empty());
    }
}

#[cfg(test)]
mod w3_write_hole_tests {
    use super::*;

    /// Stale view (manager/cache says 0) must not win over the buffered end
    /// or a handle's known size, else fallocate(0, 1M) would shrink to 1M.
    #[test]
    fn authoritative_size_takes_max_of_all_sources() {
        let g = 1u64 << 30;
        assert_eq!(authoritative_size(0, Some(g), &[]), g);
        assert_eq!(authoritative_size(0, None, &[g, 5]), g);
        assert_eq!(authoritative_size(10, None, &[]), 10);
        assert_eq!(authoritative_size(0, None, &[]), 0);
        assert_eq!(crate::fuse_adapter::fallocate_target_size(0, 1 << 20, 0, g).unwrap(), None);
    }

    #[test]
    fn hole_tail_chunk_only_for_unaligned_eof_and_write_past_it() {
        assert_eq!(hole_tail_chunk(10, 100, 8), Some(1));
        assert_eq!(hole_tail_chunk(10, 10, 8), None, "write at EOF is not past it");
        assert_eq!(hole_tail_chunk(16, 100, 8), None, "aligned EOF has no partial tail");
        assert_eq!(hole_tail_chunk(0, 100, 8), None);
        assert_eq!(hole_tail_chunk(10, 100, 0), None);
    }

    /// Byte outcome of a partial write into a hole chunk below EOF
    /// (`truncate -s 1G; dd seek=5 conv=notrunc`): zero base from
    /// `seed_len_within_eof`, then the write -> one committable zero-padded chunk.
    #[test]
    fn write_into_hole_below_eof_commits_zero_padded_chunk() {
        let cs = 8u64;
        let eof = 100u64;
        let wb = WriteBuffer::new(cs as usize);
        wb.write("/f", 5 * cs + 2, b"xy");
        let n = seed_len_within_eof(cs as usize, 5 * cs, eof);
        assert_eq!(n, 8, "hole chunk below EOF seeds a full chunk");
        wb.seed_chunk("/f", 5, &vec![0u8; n]);
        let segs = wb.flush_all("/f");
        assert!(segments_committable(&segs, |_| false).is_ok());
        assert_eq!(segs[0].data.as_ref(), &[0, 0, b'x', b'y', 0, 0, 0, 0]);
        // Last chunk is bounded by EOF.
        assert_eq!(seed_len_within_eof(cs as usize, 12 * cs, eof), 4);
    }

    /// Without a zero seed the same write is refused by the commit guard.
    #[test]
    fn unseeded_hole_write_is_refused_by_guard() {
        let wb = WriteBuffer::new(8);
        wb.write("/f", 5 * 8 + 2, b"xy");
        let segs = wb.flush_all("/f");
        assert!(segments_committable(&segs, |_| false).is_err(), "offset_in_chunk > 0");
    }

    // Finding 1: a writer at a path that a rename/unlink replaces is detached
    // to a key the manager can never resolve.
    #[test]
    fn detached_handle_path_exact_child_and_sibling() {
        let d = detached_handle_path("/a", "/a", 7).unwrap();
        assert!(is_detached_path(&d));
        assert_ne!(d, "/a");
        let c = detached_handle_path("/a/x", "/a", 7).unwrap();
        assert!(is_detached_path(&c) && c.ends_with("/x"));
        // Negative: sibling with a shared prefix and unrelated paths stay put.
        assert_eq!(detached_handle_path("/ab", "/a", 7), None);
        assert_eq!(detached_handle_path("/b", "/a", 7), None);
        assert!(!is_detached_path("/a"));
    }

    // Detached writer bytes never merge into the replacement's buffer.
    #[test]
    fn detached_writer_bytes_do_not_reach_replacement() {
        let wb = WriteBuffer::new(16);
        wb.write("/a.part", 0, b"new");
        let det = detached_handle_path("/a", "/a", 1).unwrap();
        wb.write(&det, 0, b"old-writer");
        wb.rename("/a.part", "/a");
        let segs = wb.flush_all("/a");
        assert_eq!(segs[0].data.as_ref(), b"new");
        assert_eq!(wb.flush_all(&det)[0].data.as_ref(), b"old-writer");
    }

    // Finding 6: a create() that landed on a populated file is committed.
    #[test]
    fn created_file_committed_any_follows_chunks() {
        assert!(!committed_any_from_created_snapshot(0));
        assert!(committed_any_from_created_snapshot(1));
    }
}

#[cfg(test)]
mod commit_tracker_tests {
    use super::{merge_allowed, CommitTracker};

    /// Back-to-back commits on one path are each exclusive (merge allowed).
    #[test]
    fn sequential_commits_are_exclusive() {
        let t = CommitTracker::default();
        let a = t.begin("/f");
        assert!(a.exclusive());
        drop(a);
        let b = t.begin("/f");
        assert!(b.exclusive());
        // Another path never interferes.
        let other = t.begin("/g");
        assert!(b.exclusive() && other.exclusive());
    }

    /// Overlapping commits X, Y on one path: neither may merge (manager
    /// apply order is unknown), even after the other one finished.
    #[test]
    fn overlapping_commits_force_full_refetch() {
        let t = CommitTracker::default();
        let x = t.begin("/f");
        let y = t.begin("/f");
        assert!(!x.exclusive(), "a later commit started inside X's window");
        assert!(!y.exclusive(), "Y started while X was in flight");
        drop(x);
        assert!(!y.exclusive(), "Y overlapped X even though X has finished");
        drop(y);
        assert!(t.begin("/f").exclusive(), "a fresh commit after both is exclusive");
    }

    /// multibatch: overlapping commits with disjoint chunk sets (background
    /// batches of one path) both stay mergeable, though not exclusive; one
    /// shared chunk, or a whole-file slot (SetFileSize), makes both refetch.
    #[test]
    fn disjoint_overlapping_commits_may_merge_intersecting_do_not() {
        let t = CommitTracker::default();
        let a = t.begin_chunks("/f", Some(vec![0, 1, 2, 3]));
        let b = t.begin_chunks("/f", Some(vec![4, 5, 6, 7]));
        assert!(!a.exclusive() && !b.exclusive());
        assert!(a.may_merge() && b.may_merge(), "disjoint batches must merge");
        drop(a);
        // Boundary: one shared chunk (7) conflicts, both ways.
        let c = t.begin_chunks("/f", Some(vec![7, 8]));
        assert!(!b.may_merge(), "b overlapped c on chunk 7");
        assert!(!c.may_merge(), "c overlapped b on chunk 7");
        drop((b, c));
        // A whole-file slot conflicts with any chunk set, either order.
        let d = t.begin_chunks("/f", Some(vec![9]));
        let size = t.begin("/f");
        let e = t.begin_chunks("/f", Some(vec![10]));
        assert!(!d.may_merge() && !size.may_merge() && !e.may_merge());
        drop((d, size, e));
        let f = t.begin_chunks("/f", Some(vec![1]));
        assert!(f.may_merge() && f.exclusive(), "conflict marks die with their commits");
        // Another path never conflicts.
        let g = t.begin_chunks("/g", Some(vec![1]));
        assert!(f.may_merge() && g.may_merge() && f.exclusive());
    }

    /// The slot is released on an error return (drop guard) and the path's
    /// entry is removed at zero.
    #[test]
    fn tracker_entry_cleaned_up_on_error_path() {
        let t = CommitTracker::default();
        let failing = || -> Result<(), &'static str> {
            let _token = t.begin("/f");
            Err("commit_chunk_locations failed")?;
            Ok(())
        };
        assert_eq!(failing(), Err("commit_chunk_locations failed"));
        assert!(t.0.is_empty(), "entry must be removed when no commit is in flight");
        let a = t.begin("/f");
        let b = t.begin("/f");
        drop(a);
        assert_eq!(t.0.get("/f").map(|e| e.0), Some(1));
        drop(b);
        assert!(t.0.is_empty());
    }

    /// Simulated reorder: a fetch taken before a concurrent commit (started
    /// and even finished during the fetch) must not be installed; neither may
    /// one started while a commit was in flight. A quiet fetch may.
    #[test]
    fn fetch_overlapping_a_commit_is_not_installed() {
        let t = CommitTracker::default();
        let f = t.begin_fetch("/f");
        drop(t.begin("/f"));
        assert!(!f.may_install(), "a commit applied during the fetch makes it stale");
        drop(f);
        let c = t.begin("/f");
        let f = t.begin_fetch("/f");
        drop(c);
        assert!(!f.may_install(), "fetch started while a commit was in flight");
        drop(f);
        assert!(t.0.is_empty(), "entry removed once no commit or fetch is in flight");
        let f = t.begin_fetch("/f");
        let _other_path = t.begin("/g");
        assert!(f.may_install(), "quiet fetch (other paths do not count) is installed");
        let c = t.begin("/f");
        assert!(!f.may_install(), "a commit in flight at the fetch's end blocks install");
        assert!(c.exclusive(), "a fetch does not make a commit non-exclusive");
    }

    /// An overlapped fetch waits for the path to go quiet (it is never used),
    /// a quiet one installs, and only an overlapped one past the deadline
    /// fails. Fake clock: plain `Instant`s.
    #[test]
    fn overlapped_fetch_waits_instead_of_being_used() {
        use super::{next_fetch_step, FetchStep};
        let t0 = std::time::Instant::now();
        let later = t0 + std::time::Duration::from_secs(1);
        assert_eq!(next_fetch_step(false, t0, later), FetchStep::WaitQuiet);
        assert_eq!(next_fetch_step(true, t0, later), FetchStep::Install);
        assert_eq!(next_fetch_step(true, later, later), FetchStep::Install);
        assert_eq!(next_fetch_step(false, later, later), FetchStep::TimedOut, "deadline reached");
    }

    /// A writer's re-fetch waits for the in-flight commit to end (woken, not
    /// polled), and the fetch it then takes is installable.
    #[tokio::test]
    async fn writer_refetch_waits_for_in_flight_commit_then_installs() {
        use std::time::Duration;
        let t = CommitTracker::default();
        let commit = t.begin("/f");
        let start = std::time::Instant::now();
        let (_, (waited, took)) = tokio::join!(
            async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                drop(commit);
            },
            async { (t.wait_quiet("/f", Duration::from_secs(10)).await, start.elapsed()) },
        );
        assert!(waited.is_ok());
        assert!(took >= Duration::from_millis(50), "must wait for the commit to end");
        assert!(t.begin_fetch("/f").may_install(), "fetch after the commit is installable");
    }

    /// A commit that never ends: the wait times out with an error that the
    /// adapter maps to EIO (never a guessed snapshot).
    #[tokio::test]
    async fn quiet_wait_timeout_is_eio() {
        use std::time::Duration;
        let t = CommitTracker::default();
        let _commit = t.begin("/f");
        let err = t.wait_quiet("/f", Duration::from_millis(30)).await.unwrap_err();
        assert_eq!(
            crate::fuse_adapter::cluster_err_to_errno(&err),
            fuse3::Errno::from(libc::EIO)
        );
        // No commit in flight: returns at once.
        assert!(t.wait_quiet("/g", Duration::from_millis(1)).await.is_ok());
    }

    /// truncate holds a commit slot around SetFileSize: a refresh fetch that
    /// overlapped it is not installed.
    #[test]
    fn truncate_size_change_blocks_overlapping_fetch_install() {
        let t = CommitTracker::default();
        let fetch = t.begin_fetch("/f");
        drop(t.begin("/f")); // truncate_inner's slot around set_file_size
        assert!(!fetch.may_install());
    }

    /// open() vs a local commit: open's fetch ran before a commit applied
    /// (commit started and ended during the fetch, before the handle was
    /// inserted). The snapshot must not be stored on the handle or cached.
    #[test]
    fn open_snapshot_fetched_before_commit_is_not_installed() {
        use super::{gated_snapshot, FileLocations};
        use std::sync::Arc;
        let t = CommitTracker::default();
        let snap = |_p: &str| Arc::new(FileLocations {
            total_size: 0,
            chunks: Vec::new(),
            volume_id: "default".to_string(),
            chunk_size: 4,
            created_at_ms: 0,
            modified_at_ms: 0,
            is_directory: false,
            is_symlink: false,
            fill: None,
        });
        let fetch = t.begin_fetch("/f");
        drop(t.begin("/f")); // writer's commit lands, merge loop runs
        assert!(gated_snapshot(snap("/f"), fetch.may_install()).is_none());
        drop(fetch);
        let fetch = t.begin_fetch("/f");
        assert!(gated_snapshot(snap("/f"), fetch.may_install()).is_some(), "quiet open installs");
    }

    /// A writer seeds (O_APPEND tail, RMW, truncate tail) only from a
    /// snapshot fetched after its lease was granted and not overlapped by a
    /// local commit. A pre-lease fetch is never enough, even when quiet: the
    /// previous writer may be on another host (not tracked locally).
    #[test]
    fn seed_needs_post_lease_quiet_snapshot() {
        use super::seed_snapshot_usable;
        assert!(!seed_snapshot_usable(false, true), "pre-lease fetch, even if quiet");
        assert!(!seed_snapshot_usable(true, false), "post-lease but overlapped a commit");
        assert!(!seed_snapshot_usable(false, false));
        assert!(seed_snapshot_usable(true, true));
    }

    /// read(): a missing entry below EOF triggers one re-fetch; a missing
    /// entry at/after EOF, a present entry, or a snapshot that already came
    /// from such a re-fetch serve zeros directly.
    #[test]
    fn read_gap_below_size_refetches_before_zeros() {
        use super::gap_needs_refetch;
        assert!(gap_needs_refetch(true, 2, 12, 4, false), "chunk 2 starts below EOF 12");
        assert!(!gap_needs_refetch(true, 3, 12, 4, false), "chunk 3 starts at EOF");
        assert!(!gap_needs_refetch(false, 2, 12, 4, false), "entry present");
        assert!(!gap_needs_refetch(true, 2, 12, 4, true), "hole already confirmed");
        assert!(!gap_needs_refetch(true, 0, 12, 0, false), "unknown chunk size");
    }

    /// A detached fh (unlink/rename moved it) or a closed fh must not merge
    /// into whatever now lives under the path; same path + exclusive may.
    #[test]
    fn detached_or_closed_fh_never_merges() {
        assert!(merge_allowed(true, Some("/f"), "/f"));
        assert!(!merge_allowed(true, Some("/f\0detached-3"), "/f"));
        assert!(!merge_allowed(true, None, "/f"));
        assert!(!merge_allowed(false, Some("/f"), "/f"));
    }
}

#[cfg(test)]
mod untracked_read_process_tests {
    use super::*;

    fn fs_with(list: &[&str]) -> DtfsFilesystem {
        let mut cfg: FuseConfig =
            toml::from_str(include_str!("../../../deploy/examples/fuse.toml")).unwrap();
        cfg.client.untracked_read_processes = list.iter().map(|s| s.to_string()).collect();
        DtfsFilesystem::new(DtfsClient::new(), cfg.location.clone(), cfg)
    }

    fn insert_fh(fs: &DtfsFilesystem) -> u64 {
        let fh = fs.next_fh.fetch_add(1, Ordering::Relaxed);
        fs.open_files.insert(
            fh,
            OpenFile {
                path: "/f".to_string(),
                flags: OpenFlags::ReadOnly,
                locations: None,
                chunk_size: 4 << 20,
                lease_id: None,
                lease_deadline: None,
                lease_owner_id: None,
                committed_any: true,
                last_read_chunk: None,
                viewer_transition_seen: false,
                bytes_read_on_fh: 0,
                holes_confirmed: None,
                eof_refetch_at: None,
                write_error: None,
                failed_chunks: Vec::new(),
                close_seen: false,
                untracked: false,
            },
        );
        fh
    }

    #[test]
    fn comm_matches_is_exact() {
        let l = vec!["Plex Media Scan".to_string()];
        assert!(comm_matches("Plex Media Scan\n", &l));
        assert!(!comm_matches("Plex Media Scanner\n", &l), "longer name");
        assert!(!comm_matches("Plex Media", &l), "partial name");
        assert!(!comm_matches("\n", &[String::new()]), "empty comm never matches");
        assert!(!comm_matches("Plex Media Scan", &[]));
    }

    #[test]
    fn tgid_from_status_parses_the_tgid_line() {
        let s = "Name:\tPlex Scan Thr\nUmask:\t0022\nState:\tS (sleeping)\nTgid:\t4242\nNgid:\t0\nPid:\t4250\n";
        assert_eq!(tgid_from_status(s), Some(4242));
        assert_eq!(tgid_from_status("Name:\tx\nPid:\t7\n"), None, "no Tgid line");
        assert_eq!(tgid_from_status("Tgid:\tabc\n"), None, "non-numeric");
        assert_eq!(tgid_from_status("NotTgid:\t5\n"), None, "prefix must be exact");
    }

    #[test]
    fn untracked_fh_sends_no_cache_hit_notify() {
        assert!(cache_hit_notify_wanted(true, false));
        assert!(!cache_hit_notify_wanted(true, true), "untracked fh must not notify");
        assert!(!cache_hit_notify_wanted(false, false), "no transition, no notify");
    }

    /// Opening process = this test binary: its comm decides the fh's flag.
    #[test]
    fn open_by_listed_process_marks_fh_untracked() {
        let me = std::fs::read_to_string("/proc/self/comm").unwrap();
        let pid = std::process::id();
        let fs = fs_with(&[me.trim()]);
        let fh = insert_fh(&fs);
        fs.mark_untracked_by_pid(fh, pid);
        assert!(fs.open_files.get(&fh).unwrap().untracked);

        let fs = fs_with(&["no-such-process"]);
        let fh = insert_fh(&fs);
        fs.mark_untracked_by_pid(fh, pid);
        assert!(!fs.open_files.get(&fh).unwrap().untracked, "unlisted process stays tracked");
        let fs = fs_with(&[]);
        let fh = insert_fh(&fs);
        fs.mark_untracked_by_pid(fh, pid);
        assert!(!fs.open_files.get(&fh).unwrap().untracked, "empty list tracks everything");
    }
}

/// `write.async_commit` on a filesystem whose client has no manager: every
/// upload attempt fails fast ("no managers configured"), so an `Err` proves
/// an upload was attempted and `Ok` with the bytes still buffered proves none was.
#[cfg(test)]
pub(crate) mod async_commit_fs_tests {
    use super::*;

    const AGE: Duration = Duration::from_secs(30);

    pub(crate) fn fs(async_on: bool) -> DtfsFilesystem {
        let mut cfg: FuseConfig =
            toml::from_str(include_str!("../../../deploy/examples/fuse.toml")).unwrap();
        cfg.write.async_commit = async_on;
        DtfsFilesystem::new(DtfsClient::new(), cfg.location.clone(), cfg)
    }

    fn open(fs: &DtfsFilesystem, path: &str, flags: OpenFlags) -> u64 {
        let fh = fs.next_fh.fetch_add(1, Ordering::Relaxed);
        fs.open_files.insert(
            fh,
            OpenFile {
                path: path.to_string(),
                flags,
                locations: None,
                chunk_size: fs.write_buffer.chunk_size() as u64,
                lease_id: None,
                lease_deadline: None,
                lease_owner_id: None,
                committed_any: true,
                last_read_chunk: None,
                viewer_transition_seen: false,
                bytes_read_on_fh: 0,
                holes_confirmed: None,
                eof_refetch_at: None,
                write_error: None,
                failed_chunks: Vec::new(),
                close_seen: false,
                untracked: false,
            },
        );
        fh
    }

    /// `open` with a chunkless snapshot of `size` bytes (`None` = stale).
    pub(crate) fn open_sized(fs: &DtfsFilesystem, path: &str, flags: OpenFlags, size: Option<u64>) -> u64 {
        let fh = open(fs, path, flags);
        set_snapshot(fs, fh, size);
        fh
    }

    pub(crate) fn set_snapshot(fs: &DtfsFilesystem, fh: u64, size: Option<u64>) {
        let cs = fs.write_buffer.chunk_size() as u64;
        fs.open_files.get_mut(&fh).unwrap().locations = size.map(|s| Arc::new(holes("", s, cs)));
    }

    pub(crate) fn buffer(fs: &DtfsFilesystem) -> &WriteBuffer {
        &fs.write_buffer
    }

    /// Any locations fetch from now on fails the test.
    pub(crate) fn forbid_fetches(fs: &DtfsFilesystem) {
        *fs.locations_fetch_hook.lock().unwrap() = Some(Box::new(|p| panic!("RPC for {p}")));
    }

    fn set_lease(fs: &DtfsFilesystem, fh: u64, owner: &str, id: &str) {
        let mut f = fs.open_files.get_mut(&fh).unwrap();
        f.lease_owner_id = Some(owner.to_string());
        f.lease_id = Some(id.to_string());
    }

    fn lease_id(fs: &DtfsFilesystem, fh: u64) -> Option<String> {
        fs.open_files.get(&fh).unwrap().lease_id.clone()
    }

    /// Lease lapse mid-write with a shared owner (knfsd reopen): the handle
    /// that re-acquires gets a new lease id, and so must every other handle
    /// of that owner, else the one closing last releases a stale id and the
    /// lease lingers until expiry. Other owners and readers keep theirs.
    #[test]
    fn reacquired_lease_reaches_every_handle_of_the_owner() {
        let fs = fs(false);
        let a = open(&fs, "/f", OpenFlags::ReadWrite);
        let b = open(&fs, "/f", OpenFlags::ReadWrite);
        let other = open(&fs, "/g", OpenFlags::ReadWrite);
        let reader = open(&fs, "/f", OpenFlags::ReadOnly);
        set_lease(&fs, a, "h:1", "old");
        set_lease(&fs, b, "h:1", "old");
        set_lease(&fs, other, "h:2", "g-lease");

        let deadline = Instant::now() + Duration::from_secs(60);
        fs.adopt_reacquired_lease("h:1", "new", deadline);

        assert_eq!(lease_id(&fs, a).as_deref(), Some("new"));
        assert_eq!(lease_id(&fs, b).as_deref(), Some("new"), "sibling of the re-acquirer");
        assert_eq!(fs.open_files.get(&b).unwrap().lease_deadline, Some(deadline));
        assert_eq!(lease_id(&fs, other).as_deref(), Some("g-lease"), "other owner untouched");
        assert_eq!(lease_id(&fs, reader), None, "reader holds no lease");
    }

    /// Chunkless snapshot of `size` bytes: every seed is a zero seed, no I/O
    /// (free function: rustc 1.94 struct-literal ICE workaround).
    fn holes(_path: &str, size: u64, chunk_size: u64) -> FileLocations {
        FileLocations {
            total_size: size,
            chunks: Vec::new(),
            volume_id: "default".to_string(),
            chunk_size,
            created_at_ms: 0,
            modified_at_ms: 0,
            is_directory: false,
            is_symlink: false,
            fill: None,
        }
    }

    /// bigbatch — write()'s cap drain uses the cap derived from
    /// `flush_batch_chunks` (64 x 4 MiB -> 512 MiB), not the fixed 128 MiB;
    /// the default batch still drains at 128 MiB. `incoming` stands in for
    /// the buffered bytes so the test needs no 512 MiB buffer.
    #[test]
    fn cap_drain_uses_the_cap_derived_from_the_configured_batch() {
        let mib = 1usize << 20;
        for async_on in [false, true] {
            for (batch, cap) in [(4u32, 128 * mib), (64, 512 * mib)] {
                let mut cfg: FuseConfig =
                    toml::from_str(include_str!("../../../deploy/examples/fuse.toml")).unwrap();
                cfg.write.async_commit = async_on;
                cfg.write.flush_batch_chunks = batch;
                let fs = DtfsFilesystem::new(DtfsClient::new(), cfg.location.clone(), cfg);
                let cs = fs.write_buffer.chunk_size();
                assert_eq!((cs, fs.dirty_cap()), (4 * mib, cap));
                fs.write_buffer.write("/f", 0, &vec![1; cs]);
                let at = 1000 * cs as u64;
                let (segs, _g) = fs.cap_drain("/f", at, cap - cs - 1);
                assert!(segs.is_empty(), "async={async_on} batch={batch}: drained below the cap");
                let (segs, _g) = fs.cap_drain("/f", at, cap - cs);
                assert_eq!(segs.len(), 1, "async={async_on} batch={batch}: no drain at the cap");
            }
        }
    }

    /// A write whose cap drain fails returns EIO and must not leave the seeds
    /// it just added: retried writes would otherwise grow the buffer past
    /// `DIRTY_BYTES_CAP` without bound while uploads fail. Final drain: the
    /// in-range seed is dropped. Hole-fill drain: the tail seed (100 bytes)
    /// stays, once, so the buffer does not grow across retries.
    #[tokio::test]
    async fn failed_cap_drain_drops_the_writes_own_seeds() {
        let cap = crate::writebuf::DIRTY_BYTES_CAP;
        for async_on in [false, true] {
            let fs = Arc::new(fs(async_on));
            let cs = fs.write_buffer.chunk_size() as u64;
            let full = (cap as u64 / cs) as u32;
            // Hole-fill case: the write lands in the chunk right after the
            // tail (no whole chunk skipped, so no size pin runs first);
            // retries move by one byte to stay there.
            for (eof, offset, step) in [(64 * cs, 40 * cs + 10, cs), (full as u64 * cs + 100, (full as u64 + 1) * cs + 10, 1)] {
                let fh = open(&fs, "/f", OpenFlags::ReadWrite);
                fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(holes("/f", eof, cs)));
                for i in 0..full {
                    fs.write_buffer.write("/f", i as u64 * cs, &vec![1; cs as usize]);
                }
                assert_eq!(fs.write_buffer.dirty_bytes("/f"), cap);
                let tail = (eof % cs) as usize * usize::from(offset > eof);
                for k in 0..3u64 {
                    let err = fs.write(fh, offset + k * step, &[2; 10]).await.unwrap_err();
                    assert!(format!("{err:#}").contains("allocate_chunks failed for /f"), "{err:#}");
                    assert_eq!(
                        fs.write_buffer.dirty_bytes("/f"),
                        cap + tail,
                        "async={async_on} eof={eof} try {k}: seeds left behind"
                    );
                }
                fs.write_buffer.remove("/f");
                fs.open_files.remove(&fh);
            }
        }
    }

    #[tokio::test]
    async fn async_fsync_on_partial_tail_uploads_nothing() {
        let fs = fs(true);
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.write_buffer.write("/f", 0, &[7; 100]);
        fs.fsync(fh).await.expect("async fsync must not upload the partial tail");
        assert_eq!(fs.write_buffer.dirty_bytes("/f"), 100);
    }

    /// close(2) sends FUSE_FLUSH and returns its result; RELEASE is async and
    /// its reply ignored, so flush must commit even in async mode.
    #[tokio::test]
    async fn async_flush_on_close_commits_the_partial_tail() {
        let fs = fs(true);
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.write_buffer.write("/f", 0, &[7; 100]);
        let err = fs.flush(fh).await.unwrap_err();
        assert!(format!("{err:#}").contains("allocate_chunks failed for /f"), "{err:#}");
        assert_eq!(fs.write_buffer.dirty_bytes("/f"), 100, "restored after the failed upload");
    }

    /// knfsd opens, fsyncs and closes a separate file for every NFS COMMIT
    /// while the NFSv4 open-state file stays open: that close must not
    /// upload the partial chunks (prod: x6.9 chunk bytes per byte received).
    #[tokio::test]
    async fn async_close_of_a_second_writer_uploads_nothing() {
        let fs = fs(true);
        let fh1 = open(&fs, "/f", OpenFlags::ReadWrite);
        let fh2 = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.write_buffer.write("/f", 0, &[7; 100]);
        fs.flush(fh2).await.expect("another writer is open: flush uploads nothing");
        fs.release(fh2).await.expect("another writer is open: release uploads nothing");
        assert_eq!(fs.write_buffer.dirty_bytes("/f"), 100, "buffer kept for the last writer");
        let err = fs.flush(fh1).await.unwrap_err();
        assert!(format!("{err:#}").contains("allocate_chunks failed for /f"), "{err:#}");
    }

    /// Two closes racing: the handle whose flush already ran (skipped) no
    /// longer counts as "another writer", so the second flush commits.
    #[tokio::test]
    async fn async_two_flushes_cannot_both_skip() {
        let fs = fs(true);
        let fh1 = open(&fs, "/f", OpenFlags::ReadWrite);
        let fh2 = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.write_buffer.write("/f", 0, &[7; 100]);
        fs.flush(fh2).await.expect("fh1 still open and not closing");
        assert!(fs.flush(fh1).await.is_err(), "fh2 is closing: fh1 is the last writer");
        assert!(fs.release(fh2).await.is_err(), "fh1 closing too: release commits");
    }

    /// The pending background error is still reported by a skipped flush.
    #[tokio::test]
    async fn async_skipped_flush_reports_the_pending_error() {
        let fs = fs(true);
        let _fh1 = open(&fs, "/f", OpenFlags::ReadWrite);
        let fh2 = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.open_files.get_mut(&fh2).unwrap().write_error = Some("bg failed".into());
        let err = fs.flush(fh2).await.unwrap_err();
        assert_eq!(format!("{err:#}"), "bg failed");
    }

    /// FUSE-4: a transient background failure armed the sticky error; the
    /// last writer's close then commits everything (here: nothing left) and
    /// must return Ok, not the stale EIO. A reader's close commits nothing
    /// and must not clear the writer's error.
    #[tokio::test]
    async fn async_last_writer_close_after_transient_bg_failure_is_ok() {
        let fs = fs(true);
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        let r = open(&fs, "/f", OpenFlags::ReadOnly);
        fs.record_aged_commit("/f", Err(anyhow::anyhow!("put failed")));
        fs.flush(r).await.expect("reader close");
        assert!(fs.open_files.get(&fh).unwrap().write_error.is_some(), "reader close cleared it");
        fs.flush(fh).await.expect("commit_all succeeded: the stale error must not fail close");
        fs.record_aged_commit("/f", Err(anyhow::anyhow!("put failed")));
        fs.release(fh).await.expect("release: same");
    }

    #[tokio::test]
    async fn sync_close_of_a_second_writer_still_commits() {
        let fs = fs(false);
        let _fh1 = open(&fs, "/f", OpenFlags::ReadWrite);
        let fh2 = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.write_buffer.write("/f", 0, &[7; 100]);
        assert!(fs.flush(fh2).await.is_err(), "async off: every close commits");
    }

    #[tokio::test]
    async fn async_reader_or_detached_writer_is_not_another_writer() {
        let fs = fs(true);
        let _r = open(&fs, "/f", OpenFlags::ReadOnly);
        let det = detached_handle_path("/f", "/f", 1).unwrap();
        let _d = open(&fs, &det, OpenFlags::ReadWrite);
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.write_buffer.write("/f", 0, &[7; 100]);
        let err = fs.flush(fh).await.unwrap_err();
        assert!(format!("{err:#}").contains("allocate_chunks failed for /f"), "{err:#}");
    }

    #[tokio::test]
    async fn sync_fsync_still_uploads_partial_tail() {
        let fs = fs(false);
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.write_buffer.write("/f", 0, &[7; 100]);
        let err = fs.fsync(fh).await.unwrap_err();
        assert!(format!("{err:#}").contains("allocate_chunks failed for /f"), "{err:#}");
        assert_eq!(fs.write_buffer.dirty_bytes("/f"), 100, "restored after the failed upload");
    }

    /// Audit 9: one busy path (its `path_guard` held, e.g. a write under
    /// backpressure) or one with batches in flight must not stall the age
    /// timer for every other path: the tick skips them, the next retries.
    #[tokio::test]
    async fn timer_skips_a_busy_path_and_commits_the_others() {
        let fs = Arc::new(fs(true));
        let armed = |fs: &DtfsFilesystem, fh: u64| fs.open_files.get(&fh).unwrap().write_error.is_some();
        let (a, b, c) = (open(&fs, "/a", OpenFlags::ReadWrite), open(&fs, "/b", OpenFlags::ReadWrite), open(&fs, "/c", OpenFlags::ReadWrite));
        for p in ["/a", "/c", "/b"] {
            fs.write_buffer.write(p, 0, &[7; 100]);
        }
        fs.bg_uploads.insert("/c".to_string(), vec![(99, vec![5], 1)]);
        let busy = fs.path_guard("/a").await;
        let tick = tokio::time::timeout(Duration::from_secs(2), fs.commit_aged(Instant::now() + AGE)).await;
        tick.expect("the timer stalled behind /a's path_guard or /c's batch");
        assert!(armed(&fs, b), "/b attempted (no manager: armed)");
        assert!(!armed(&fs, a) && !armed(&fs, c), "busy paths skipped");
        fs.drop_path_guard("/a", busy);
        fs.bg_uploads.remove("/c");
        fs.commit_aged(Instant::now() + AGE).await;
        assert!(armed(&fs, a) && armed(&fs, c), "next tick retries them");
    }

    /// Review FUSE-1 (B): skipped busy paths do not use up the per-tick
    /// limit, so an idle aged path behind 8 busy older ones is committed.
    #[tokio::test]
    async fn timer_reaches_an_idle_path_behind_eight_busy_ones() {
        let fs = Arc::new(fs(true));
        let mut busy = Vec::new();
        for i in 0..AGED_COMMITS_PER_TICK {
            let p = format!("/busy{i}");
            open(&fs, &p, OpenFlags::ReadWrite);
            fs.write_buffer.write(&p, 0, &[7; 100]);
            busy.push((p.clone(), fs.path_guard(&p).await));
        }
        let idle = open(&fs, "/idle", OpenFlags::ReadWrite);
        fs.write_buffer.write("/idle", 0, &[7; 100]);
        fs.commit_aged(Instant::now() + AGE).await;
        assert!(fs.open_files.get(&idle).unwrap().write_error.is_some(), "idle aged path never reached");
        for (p, g) in busy {
            fs.drop_path_guard(&p, g);
        }
    }

    /// Review FUSE-1 (A): a path that is always busy (a batch in flight, one
    /// knfsd stream) is committed once its oldest byte is 2 x
    /// `async_commit_secs` old: the tick spawns one task that waits for the
    /// path instead of skipping it forever. Below that bound it is skipped.
    #[tokio::test]
    async fn timer_commits_a_continuously_busy_path_past_twice_the_age() {
        let fs = Arc::new(fs(true));
        let fh = open(&fs, "/s", OpenFlags::ReadWrite);
        let armed = || fs.open_files.get(&fh).unwrap().write_error.is_some();
        fs.write_buffer.write("/s", 0, &[7; 100]);
        fs.bg_uploads.insert("/s".to_string(), vec![(99, vec![5], 1)]);
        fs.commit_aged(Instant::now() + 2 * AGE - Duration::from_secs(1)).await;
        fs.bg_uploads.remove("/s");
        fs.bg_done.notify_waiters();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!armed(), "boundary: below 2 x age a busy path is only skipped");
        fs.bg_uploads.insert("/s".to_string(), vec![(99, vec![5], 1)]);
        let tick = tokio::time::timeout(Duration::from_secs(2), fs.commit_aged(Instant::now() + 2 * AGE)).await;
        tick.expect("the tick itself must not wait for the busy path");
        assert!(!armed(), "the batch is still in flight");
        fs.commit_aged(Instant::now() + 2 * AGE).await;
        assert_eq!(fs.stale_commits.len(), 1, "one task per path, not one per tick");
        fs.bg_uploads.remove("/s");
        fs.bg_done.notify_waiters();
        tokio::time::timeout(Duration::from_secs(2), async {
            while !armed() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("stale busy path never committed");
    }

    /// A stale path that is busy because its `path_guard` is held (the
    /// try_lock branch, no bg batch) also gets one task, which commits once
    /// the guard is released and then clears its `stale_commits` entry.
    #[tokio::test]
    async fn timer_commits_a_path_busy_on_its_guard_past_twice_the_age() {
        let fs = Arc::new(fs(true));
        let fh = open(&fs, "/g", OpenFlags::ReadWrite);
        fs.write_buffer.write("/g", 0, &[7; 100]);
        let held = fs.path_guard("/g").await;
        fs.commit_aged(Instant::now() + 2 * AGE).await;
        assert_eq!(fs.stale_commits.len(), 1, "task spawned on the try_lock failure");
        assert!(fs.open_files.get(&fh).unwrap().write_error.is_none(), "guard still held");
        fs.drop_path_guard("/g", held);
        tokio::time::timeout(Duration::from_secs(2), async {
            while !fs.stale_commits.is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("stale_commits entry never cleared");
        assert!(fs.open_files.get(&fh).unwrap().write_error.is_some(), "commit attempted");
    }

    /// The slot clears the entry when its task panics.
    #[tokio::test]
    async fn stale_commit_slot_clears_the_entry_on_panic() {
        let fs = Arc::new(fs(true));
        fs.stale_commits.insert("/p".to_string(), ());
        let this = fs.clone();
        let h = tokio::spawn(async move {
            let _slot = StaleCommitSlot { fs: &this, path: "/p".to_string() };
            panic!("commit_all panicked");
        });
        assert!(h.await.unwrap_err().is_panic());
        assert!(fs.stale_commits.is_empty());
    }

    #[tokio::test]
    async fn timer_commits_after_the_age_and_failure_is_reported_once() {
        let fs = Arc::new(fs(true));
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.write_buffer.write("/f", 0, &[7; 100]);
        fs.commit_aged(Instant::now() + AGE - Duration::from_secs(1)).await;
        fs.fsync(fh).await.expect("younger than the age: no commit attempted");
        fs.commit_aged(Instant::now() + AGE).await;
        assert_eq!(fs.write_buffer.dirty_bytes("/f"), 100, "failed commit keeps the bytes");
        let err = fs.fsync(fh).await.unwrap_err();
        assert!(format!("{err:#}").contains("async commit of /f failed"), "{err:#}");
        fs.fsync(fh).await.expect("the sticky error is reported once");
        // Retried on the next tick (age kept), reported again once.
        fs.commit_aged(Instant::now() + AGE).await;
        assert!(fs.fsync(fh).await.is_err());
    }

    #[tokio::test]
    async fn timer_never_commits_detached_or_reader_only_paths() {
        let fs = Arc::new(fs(true));
        let det = detached_handle_path("/d", "/d", 1).unwrap();
        let dfh = open(&fs, &det, OpenFlags::ReadWrite);
        fs.write_buffer.write(&det, 0, b"old-writer");
        let rfh = open(&fs, "/r", OpenFlags::ReadOnly);
        fs.write_buffer.write("/r", 0, b"orphan");
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.write_buffer.write("/f", 0, b"live");
        fs.commit_aged(Instant::now() + AGE).await;
        assert!(fs.fsync(fh).await.is_err(), "the live path was attempted");
        assert!(fs.open_files.get(&dfh).unwrap().write_error.is_none(), "detached: not attempted");
        assert!(fs.open_files.get(&rfh).unwrap().write_error.is_none());
        assert_eq!(fs.write_buffer.dirty_bytes(&det), 10);
        assert_eq!(fs.write_buffer.dirty_bytes("/r"), 6);
    }

    /// Stop with a busy mount (unmount failed, handles still open): the
    /// buffered bytes of an open writer are committed BEFORE the leases are
    /// released; an unconfirmed commit is reported as lost.
    #[tokio::test]
    async fn shutdown_commits_open_writers_before_releasing_leases() {
        let fs = fs(true);
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        let _fh2 = open(&fs, "/f", OpenFlags::ReadWrite); // knfsd reopen: same path, one commit
        fs.write_buffer.write("/f", 0, &[7; 100]);
        let release = async { fs.open_files.get(&fh).unwrap().write_error.clone() };
        let (lost, seen) = fs.commit_open_writers_then(Duration::from_secs(5), release).await;
        let seen = seen.expect("commit must be attempted before the lease release");
        assert!(seen.contains("async commit of /f failed"), "{seen}");
        assert_eq!(lost, 100, "the failed commit is reported as lost");
    }

    /// A commit stuck on an unresponsive manager is cut off at the budget;
    /// the lease release still runs and the bytes are reported lost.
    #[tokio::test]
    async fn shutdown_commit_is_bounded() {
        let (client, hole) = black_hole_client().await;
        let (fs, _fh, cs) = writer_fs(&client, true, 0, 0, 1);
        let t0 = Instant::now();
        let (lost, ran) = fs.commit_open_writers_then(Duration::from_millis(300), async { true }).await;
        assert!(t0.elapsed() < Duration::from_secs(5), "not bounded: {:?}", t0.elapsed());
        assert!(ran);
        assert_eq!(lost, cs as usize, "the cut-off commit's bytes are reported lost");
        hole.abort();
    }

    /// #135: a metadata cache entry holds no chunk list (stat of a big file
    /// pinned megabytes for the TTL), keeps the attributes and volume_id,
    /// and a commit merge into it does not add chunks either.
    #[tokio::test]
    async fn metadata_cache_entry_does_not_grow_with_the_chunk_count() {
        let fs = fs(false);
        let cs = fs.write_buffer.chunk_size() as u64;
        let mut big = holes("/f", 1000 * cs, cs);
        big.volume_id = "media".to_string();
        big.chunks = (0..1000u32)
            .map(|i| committed_chunk_info(i, &format!("{i:064}"), cs, vec!["n:1".to_string()], "warm"))
            .collect();
        fs.cache_metadata("/f", Arc::new(big));
        let c = fs.get_cached_metadata("/f").expect("cached");
        assert_eq!((c.chunks.len(), c.total_size, c.volume_id.as_str()), (0, 1000 * cs, "media"));
        drop(c);
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(holes("/f", 1000 * cs, cs)));
        let ci = committed_chunk_info(1000, &"e".repeat(64), 10, vec![], "warm");
        let token = fs.commit_tracker.begin_chunks("/f", Some(vec![1000]));
        fs.mark_committed_and_refresh("/f", fh, Committed { chunks: Some(vec![ci]), token: Some(token) }).await;
        let c = fs.get_cached_metadata("/f").expect("merged entry kept");
        assert_eq!((c.chunks.len(), c.total_size), (0, 1000 * cs + 10), "merge grew the cached chunk list");
    }

    /// #136: the stop releases each lease an open writer still holds by its
    /// id (release_leases_by_host spared this pid's leases), once per id;
    /// readers, lease-less and detached handles have none to release.
    #[test]
    fn shutdown_releases_each_open_lease_once() {
        let fs = fs(false);
        let a = open(&fs, "/f", OpenFlags::ReadWrite);
        let b = open(&fs, "/f", OpenFlags::ReadWrite);
        let g = open(&fs, "/g", OpenFlags::ReadWrite);
        set_lease(&fs, a, "h:1", "L1");
        set_lease(&fs, b, "h:1", "L1");
        set_lease(&fs, g, "h:2", "L2");
        let det = open(&fs, &detached_handle_path("/d", "/d", 1).unwrap(), OpenFlags::ReadWrite);
        set_lease(&fs, det, "h:3", "L3");
        open(&fs, "/r", OpenFlags::ReadOnly);
        open(&fs, "/n", OpenFlags::ReadWrite);
        let mut got = fs.open_leases();
        got.sort();
        assert_eq!(got, [("/f".to_string(), "L1".to_string()), ("/g".to_string(), "L2".to_string())]);
    }

    /// Shutdown commit skips readers and detached handles (their bytes are
    /// neither attempted nor counted) but commits the live writer.
    #[tokio::test]
    async fn shutdown_commit_skips_readers_and_detached_handles() {
        let fs = fs(true);
        let det = detached_handle_path("/d", "/d", 1).unwrap();
        let dfh = open(&fs, &det, OpenFlags::ReadWrite);
        fs.write_buffer.write(&det, 0, b"old-writer");
        let rfh = open(&fs, "/r", OpenFlags::ReadOnly);
        fs.write_buffer.write("/r", 0, b"orphan");
        let _fh = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.write_buffer.write("/f", 0, b"live");
        let (lost, ()) = fs.commit_open_writers_then(Duration::from_secs(5), async {}).await;
        assert_eq!(lost, 4, "only the live writer's bytes were attempted");
        assert!(fs.open_files.get(&dfh).unwrap().write_error.is_none(), "detached: not attempted");
        assert!(fs.open_files.get(&rfh).unwrap().write_error.is_none());
        assert_eq!(fs.write_buffer.dirty_bytes(&det), 10);
        assert_eq!(fs.write_buffer.dirty_bytes("/r"), 6);
    }

    /// A reader's close and fsync never queue behind a writer holding the
    /// path guard (a sync-mode batch upload: up to the 60 s put deadline);
    /// the writer's own flush still waits.
    #[tokio::test]
    async fn reader_close_does_not_wait_for_the_writers_path_guard() {
        for async_on in [false, true] {
            let fs = fs(async_on);
            let w = open(&fs, "/f", OpenFlags::ReadWrite);
            let r = open(&fs, "/f", OpenFlags::ReadOnly);
            let held = fs.path_guard("/f").await;
            async fn quick<T>(op: impl std::future::Future<Output = T>) -> bool {
                tokio::time::timeout(Duration::from_millis(300), op).await.is_ok()
            }
            assert!(quick(fs.flush(r)).await, "async={async_on}: reader flush waited");
            if !async_on {
                assert!(quick(fs.fsync(r)).await, "reader fsync waited");
            }
            assert!(quick(fs.release(r)).await, "async={async_on}: reader release waited");
            assert!(!quick(fs.flush(w)).await, "async={async_on}: writer flush must wait");
            fs.drop_path_guard("/f", held);
        }
    }

    /// R3-1 (async off): the kernel sends FLUSH without the inode lock, so
    /// fd B's close commit (drained [0,100) of chunk 0, stuck on the black
    /// hole) runs while fd A writes into chunk 0 above it. A must wait for
    /// it: else it zero-seeds/fills [0,100) on top of the in-flight bytes
    /// and its next commit of chunk 0 zeroes them.
    #[tokio::test]
    async fn sync_write_waits_for_another_fds_close_commit() {
        let (client, hole) = black_hole_client().await;
        let (fs, a, _cs) = writer_fs(&client, false, 0, 0, 0);
        let b = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.write_buffer.write("/f", 0, &[7; 100]);
        let f2 = fs.clone();
        let close = tokio::spawn(async move { f2.flush(b).await });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!close.is_finished(), "the close commit must be in flight");
        let f3 = fs.clone();
        let w = tokio::spawn(async move { f3.write(a, 200, &[9; 10]).await });
        tokio::time::sleep(Duration::from_millis(300)).await;
        let mut got = vec![0u8; 100];
        fs.write_buffer.overlay("/f", 0, &mut got);
        assert_eq!(got, vec![7u8; 100], "write zero-filled over the in-flight close commit");
        assert!(!w.is_finished(), "write ran during another fd's close commit");
        close.abort();
        w.abort();
        hole.abort();
    }

    /// R3-3: the sparse-write size pin runs before any hole padding, so a
    /// failed pin (EIO) leaves the buffer as it was.
    #[tokio::test]
    async fn failed_size_pin_leaves_the_buffer_unchanged() {
        let fs = Arc::new(fs(true));
        let cs = fs.write_buffer.chunk_size() as u64;
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(holes("/f", 0, cs)));
        fs.write_buffer.write("/f", 0, &[1; 100]);
        let err = fs.write(fh, 10 * cs + 5, &[2; 10]).await.unwrap_err();
        assert!(format!("{err:#}").contains("set_size"), "{err:#}");
        assert_eq!(fs.write_buffer.dirty_bytes("/f"), 100, "tail padded although the pin failed");
        assert_eq!(fs.write_buffer.logical_size("/f"), Some(100));
        assert_eq!(fs.write_buffer.pending_summary("/f").0, vec![0], "a fresh seed left behind");
    }

    /// R2-4: a grow under an exclusive commit slot drops no chunks: the
    /// handles keep their snapshots with the new size (shared Arcs stay
    /// shared, chunks kept) instead of an O(file) refetch per sparse write.
    /// A shrink, a handle above the new size or an overlapped size change
    /// invalidates.
    #[test]
    fn size_grow_keeps_handle_snapshots_shrink_invalidates() {
        let fs = fs(false);
        let cs = fs.write_buffer.chunk_size() as u64;
        let a = open(&fs, "/f", OpenFlags::ReadWrite);
        let b = open(&fs, "/f", OpenFlags::ReadOnly);
        let g = open(&fs, "/g", OpenFlags::ReadWrite);
        let mut snap = holes("/f", 10, cs);
        snap.chunks.push(committed_chunk_info(0, &"a".repeat(64), 10, vec![], "warm"));
        let snap = Arc::new(snap);
        for fh in [a, b] {
            fs.open_files.get_mut(&fh).unwrap().locations = Some(snap.clone());
        }
        fs.open_files.get_mut(&g).unwrap().locations = Some(Arc::new(holes("/g", 7, cs)));
        let loc = |fh: u64| fs.open_files.get(&fh).unwrap().locations.clone();
        fs.apply_size_change("/f", 100 * cs, true);
        let (la, lb) = (loc(a).expect("grow invalidated a"), loc(b).expect("grow invalidated b"));
        assert_eq!(la.total_size, 100 * cs);
        assert!(Arc::ptr_eq(&la, &lb), "shared snapshot split");
        assert!(la.chunk_at(0).is_some(), "chunks lost");
        assert_eq!(snap.total_size, 10, "copy-on-write: an in-flight reader's Arc changed");
        assert_eq!(loc(g).unwrap().total_size, 7, "other path touched");
        fs.apply_size_change("/f", 200 * cs, false);
        assert!(loc(a).is_none() && loc(b).is_none(), "overlapped size change kept snapshots");
        for fh in [a, b] {
            fs.open_files.get_mut(&fh).unwrap().locations = Some(snap.clone());
        }
        fs.apply_size_change("/f", 5, true);
        assert!(loc(a).is_none() && loc(b).is_none(), "shrink kept snapshots");
    }

    /// R2-3: unlink holds `path_guard` across the bg wait, delete and
    /// detach, so a write cannot start a new batch meanwhile: with the guard
    /// held elsewhere it must wait (then fails: no managers).
    #[tokio::test]
    async fn async_unlink_waits_for_the_path_guard() {
        let fs = fs(true);
        open(&fs, "/f", OpenFlags::ReadWrite);
        let g = fs.path_guard("/f").await;
        assert!(pending(fs.unlink("/f")).await, "unlink ran without the path guard");
        fs.drop_path_guard("/f", g);
        assert!(fs.unlink("/f").await.is_err(), "no managers");
    }

    /// Audit 17: `bg_doom` must not only grow. Once a path has no batch in
    /// flight under its guard (commit_all, unlink, rename), its ranges are
    /// dropped; a path whose guard is not held keeps its ranges.
    #[tokio::test]
    async fn bg_doom_dropped_once_nothing_is_in_flight() {
        let fs = fs(true);
        for p in ["/f", "/u", "/a", "/b", "/g"] {
            fs.bg_doom.insert(p.to_string(), vec![(1, 3)]);
        }
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        let _ = fs.commit_all(fh).await;
        assert!(!fs.bg_doom.contains_key("/f"), "commit_all kept /f's doom ranges");
        assert!(fs.unlink("/u").await.is_err(), "no managers");
        assert!(!fs.bg_doom.contains_key("/u"), "unlink kept /u's doom ranges");
        assert!(fs.rename("/a", "/b").await.is_err(), "no managers");
        assert!(!fs.bg_doom.contains_key("/a"), "rename kept from's doom ranges");
        // Unguarded paths keep theirs: `to` without an open writer, any other.
        assert!(fs.bg_doom.contains_key("/b") && fs.bg_doom.contains_key("/g"));
    }

    /// R2-3: a commit sends the committing fh's own lease, not the first
    /// lease found at the path (a writer of a file re-created there).
    #[test]
    fn commit_uses_the_committing_handles_lease() {
        let fs = fs(true);
        let det = detached_handle_path("/f", "/f", 1).unwrap();
        let old = open(&fs, &det, OpenFlags::ReadWrite);
        let new = open(&fs, "/f", OpenFlags::ReadWrite);
        set_lease(&fs, old, "h:1", "LA");
        set_lease(&fs, new, "h:2", "LB");
        assert_eq!(fs.commit_lease_id(old, "/f"), "LA", "took the re-created file's lease");
        assert_eq!(fs.commit_lease_id(new, "/f"), "LB");
        let reader = open(&fs, "/f", OpenFlags::ReadOnly);
        assert_eq!(fs.commit_lease_id(reader, "/f"), "", "a handle without a lease sends none");
        assert_eq!(fs.commit_lease_id(999, "/f"), "LB", "closed fh: path lookup (legacy)");
    }

    /// A held `path_guard` stands for the timer's in-flight commit: rename
    /// must wait for it on the source, a destination with an open writer, and
    /// an open writer below a renamed directory.
    #[tokio::test]
    async fn async_rename_waits_for_commits_on_source_destination_and_children() {
        for (writer, held, from, to) in [
            ("/a", "/a", "/a", "/b"),
            ("/b", "/b", "/a", "/b"),
            ("/d/x", "/d/x", "/d", "/e"),
        ] {
            let fs = fs(true);
            open(&fs, writer, OpenFlags::ReadWrite);
            let g = fs.path_guard(held).await;
            let r = tokio::time::timeout(Duration::from_millis(200), fs.rename(from, to)).await;
            assert!(r.is_err(), "rename {from} -> {to} must wait for the commit on {held}");
            fs.drop_path_guard(held, g);
            let err = fs.rename(from, to).await.unwrap_err();
            assert!(format!("{err:#}").contains(&format!("rename {from} -> {to}")), "{err:#}");
        }
    }

    /// write/flush/release read the fh's path, then wait for its guard; a
    /// directory rename can re-key the handle meanwhile. They must end up
    /// holding the guard of the path the handle has now (the one
    /// `commit_aged` locks), not the old one.
    #[tokio::test]
    async fn fh_path_guard_follows_a_rename_while_waiting() {
        let fs = Arc::new(fs(true));
        let fh = open(&fs, "/d/f", OpenFlags::ReadWrite);
        let held = fs.path_guard("/d/f").await; // rename holds it while re-keying
        let f2 = fs.clone();
        let waiter = tokio::spawn(async move { f2.fh_path_guard(fh).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        fs.open_files.get_mut(&fh).unwrap().path = "/e/f".to_string();
        fs.drop_path_guard("/d/f", held);
        let (p, g) = waiter.await.unwrap();
        assert_eq!(p.as_deref(), Some("/e/f"), "guard taken on the pre-rename path");
        let timer = tokio::time::timeout(Duration::from_millis(100), fs.path_guard("/e/f")).await;
        assert!(timer.is_err(), "commit_aged on /e/f must wait for the writer");
        fs.drop_path_guard("/e/f", g);
        assert_eq!(fs.fh_path_guard(999).await.0, None, "unknown fh");
    }

    /// Client connected to a manager that accepts and never answers: a
    /// commit through it stays in flight until aborted.
    async fn black_hole_client() -> (DtfsClient, tokio::task::JoinHandle<()>) {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let hole = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((s, _)) = l.accept().await {
                held.push(s);
            }
        });
        let client = DtfsClient::new();
        client.connect(&addr).await.expect("black-hole manager accepts");
        (client, hole)
    }

    /// Writer fs over `client` with a chunkless snapshot of `eof` bytes on
    /// `/f` (zero seeds, no I/O); `fill` complete chunks of 1s buffered.
    fn writer_fs(client: &DtfsClient, async_on: bool, eof_chunks: u64, eof_extra: u64, fill: u32) -> (Arc<DtfsFilesystem>, u64, u64) {
        let mut cfg: FuseConfig =
            toml::from_str(include_str!("../../../deploy/examples/fuse.toml")).unwrap();
        cfg.write.async_commit = async_on;
        let fs = Arc::new(DtfsFilesystem::new(client.clone(), cfg.location.clone(), cfg));
        let cs = fs.write_buffer.chunk_size() as u64;
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        let eof = eof_chunks * cs + eof_extra;
        fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(holes("/f", eof, cs)));
        for i in 0..fill {
            fs.write_buffer.write("/f", i as u64 * cs, &vec![1; cs as usize]);
        }
        (fs, fh, cs)
    }

    /// Start `fs.write(fh, offset, data)` and wait until its commit is
    /// stuck on the black-hole manager.
    async fn stuck_write(fs: &Arc<DtfsFilesystem>, fh: u64, offset: u64, data: Vec<u8>) -> tokio::task::JoinHandle<Result<u32>> {
        let f2 = fs.clone();
        let w = tokio::spawn(async move { f2.write(fh, offset, &data).await });
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!w.is_finished(), "the commit must still be in flight");
        w
    }

    fn overlay_len(fs: &DtfsFilesystem, at: u64, len: usize) -> usize {
        fs.write_buffer.overlay("/f", at, &mut vec![0u8; len])
    }

    /// The final cap drain of a write into a zero-seeded chunk below EOF
    /// drains the other complete chunks but not the write's own (`keep`):
    /// drained, it would take the seed and leave the write's bytes in a
    /// fresh unseeded chunk. The drained chunks stay visible in flight.
    #[tokio::test]
    async fn cap_drain_keeps_the_pending_writes_seeded_chunk_and_stays_visible() {
        let (client, hole) = black_hole_client().await;
        let full = (crate::writebuf::DIRTY_BYTES_CAP / (4 << 20)) as u32;
        for async_on in [false, true] {
            let (fs, fh, cs) = writer_fs(&client, async_on, 64, 0, full);
            assert_eq!(full as u64 * cs, crate::writebuf::DIRTY_BYTES_CAP as u64);
            let w = stuck_write(&fs, fh, 40 * cs + 10, vec![2; 10]).await;
            assert!(fs.write_buffer.has_chunk("/f", 40), "async={async_on}: the write's seeded chunk was drained");
            assert_eq!(fs.write_buffer.dirty_bytes("/f"), cs as usize, "only chunk 40 left");
            assert_eq!(overlay_len(&fs, 0, cs as usize), cs as usize, "async={async_on}: drained chunk 0 invisible");
            w.abort();
            let _ = w.await;
            assert_eq!(overlay_len(&fs, 0, cs as usize), 0, "overlay ends with the commit");
        }
        hole.abort();
    }

    /// The hole-fill cap drain keeps the drained chunks visible in flight.
    #[tokio::test]
    async fn hole_fill_cap_drain_stays_visible_in_flight() {
        let (client, hole) = black_hole_client().await;
        let full = (crate::writebuf::DIRTY_BYTES_CAP / (4 << 20)) as u32;
        for async_on in [false, true] {
            let (fs, fh, cs) = writer_fs(&client, async_on, full as u64, 100, full);
            // In the chunk after the tail: no whole chunk skipped, no pin first.
            let w = stuck_write(&fs, fh, (full as u64 + 1) * cs + 10, vec![2; 10]).await;
            assert!(!fs.write_buffer.has_chunk("/f", 0), "chunk 0 drained by the hole-fill cap drain");
            assert_eq!(overlay_len(&fs, 0, cs as usize), cs as usize, "async={async_on}: drained chunk 0 invisible");
            w.abort();
            let _ = w.await;
        }
        hole.abort();
    }

    /// A write 200 MiB past the end pins the manager size (stuck on the
    /// black hole) before any padding or upload: the chunks inside the hole
    /// are never materialised (prod: 213 MB hole fills drained gappy zero
    /// chunks on every write, x1.6); the tail chunk is padded only after.
    #[tokio::test]
    async fn sparse_write_pads_only_the_tail_chunk_and_pins_the_size() {
        let (client, hole) = black_hole_client().await;
        for async_on in [false, true] {
            let (fs, fh, cs) = writer_fs(&client, async_on, 0, 0, 0);
            fs.write_buffer.write("/f", 0, &[1; 100]);
            let w = stuck_write(&fs, fh, 200 << 20, vec![2; 10]).await;
            assert_eq!(fs.write_buffer.dirty_bytes("/f"), 100, "async={async_on}: padded before the pin");
            assert_eq!(overlay_len(&fs, 0, 8 * cs as usize), 100, "nothing drained or in flight");
            let _ = cs;
            w.abort();
            let _ = w.await;
        }
        hole.abort();
    }

    /// write()'s batch flush keeps the drained batch visible in flight
    /// (async_commit: `async_write_returns_while_the_batch_uploads`).
    #[tokio::test]
    async fn write_batch_flush_stays_visible_in_flight() {
        let (client, hole) = black_hole_client().await;
        for async_on in [false] {
            let (fs, fh, cs) = writer_fs(&client, async_on, 0, 0, 0);
            let w = stuck_write(&fs, fh, 0, vec![3; 4 * cs as usize]).await;
            assert_eq!(fs.write_buffer.dirty_bytes("/f"), 0, "batch drained");
            assert_eq!(fs.write_buffer.visible_size("/f"), Some(4 * cs), "async={async_on}: drained batch invisible");
            assert_eq!(overlay_len(&fs, 0, 4 * cs as usize), 4 * cs as usize);
            w.abort();
            let _ = w.await;
        }
        hole.abort();
    }

    /// Async fs on a black-hole manager with write()'s 4-chunk batch of `/f`
    /// uploading in the background (stuck): write() must have returned.
    async fn bg_batch_in_flight(client: &DtfsClient) -> (Arc<DtfsFilesystem>, u64, u64) {
        let (fs, fh, cs) = writer_fs(client, true, 0, 0, 0);
        let w = tokio::time::timeout(Duration::from_secs(2), fs.write(fh, 0, &vec![3; 4 * cs as usize])).await;
        assert_eq!(w.expect("write must return before the upload finishes").unwrap(), 4 * cs as u32);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(fs.bg_uploads.contains_key("/f"), "batch uploads in the background");
        (fs, fh, cs)
    }

    /// The handed-off batch is visible the moment write() returns, before the
    /// upload task ever runs: else the next write's EOF (`write_eof` =
    /// visible size) is too low and its hole fill pads zeros into chunks
    /// that are still uploading (and a reader sees the file short).
    #[tokio::test]
    async fn async_batch_is_visible_before_the_upload_task_runs() {
        let (client, hole) = black_hole_client().await;
        let (fs, fh, cs) = writer_fs(&client, true, 0, 0, 0);
        assert_eq!(fs.write(fh, 0, &vec![3; 4 * cs as usize]).await.unwrap(), 4 * cs as u32);
        // No await since write() returned: the spawned task has not run.
        assert!(fs.bg_uploads.contains_key("/f"), "batch handed off");
        assert_eq!(fs.write_buffer.dirty_bytes("/f"), 0, "batch drained");
        assert_eq!(fs.write_buffer.visible_size("/f"), Some(4 * cs), "drained batch invisible");
        assert_eq!(overlay_len(&fs, 0, 4 * cs as usize), 4 * cs as usize);
        hole.abort();
    }

    /// `op` must still be pending after 300 ms (it waits for the upload).
    async fn pending<T>(op: impl std::future::Future<Output = T>) -> bool {
        tokio::time::timeout(Duration::from_millis(300), op).await.is_err()
    }

    /// Prod (NFS re-export, one knfsd thread): write() awaiting each batch
    /// upload capped a 70 GB copy at 9-20 MiB/s. async_commit: write() hands
    /// the batch off and returns; the bytes stay visible in flight.
    #[tokio::test]
    async fn async_write_returns_while_the_batch_uploads() {
        let (client, hole) = black_hole_client().await;
        let (fs, fh, cs) = bg_batch_in_flight(&client).await;
        assert_eq!(fs.write_buffer.dirty_bytes("/f"), 0, "batch drained");
        assert_eq!(fs.write_buffer.visible_size("/f"), Some(4 * cs));
        assert_eq!(overlay_len(&fs, 0, 4 * cs as usize), 4 * cs as usize);
        // Appending after the in-flight batch neither waits nor zero-fills it.
        let w = tokio::time::timeout(Duration::from_secs(2), fs.write(fh, 4 * cs, &[5; 10])).await;
        assert_eq!(w.expect("a write above the in-flight batch must not wait").unwrap(), 10);
        assert_eq!(fs.write_buffer.dirty_bytes("/f"), 10, "no hole fill over the in-flight chunks");
        hole.abort();
    }

    /// The last writer's close (flush/release) and a write into an in-flight
    /// chunk wait for the background upload; fsync does not (prod: knfsd's
    /// per-COMMIT fsync waited on every batch, 29 -> 20 MiB/s). (truncate,
    /// rename, unlink and the timer issue RPCs the black hole also stalls,
    /// so this harness cannot tell their wait apart; same `wait_bg_uploads`.)
    #[tokio::test]
    async fn async_close_and_overlapping_write_wait_for_the_upload_fsync_does_not() {
        let (client, hole) = black_hole_client().await;
        let (fs, fh, cs) = bg_batch_in_flight(&client).await;
        assert!(!pending(fs.fsync(fh)).await, "async fsync must not wait for the upload");
        assert!(fs.bg_uploads.contains_key("/f"), "upload still in flight");
        assert!(pending(fs.flush(fh)).await, "last writer's flush must wait");
        assert!(pending(fs.release(fh)).await, "last writer's release must wait");
        assert!(pending(fs.write(fh, 10, &[1; 10])).await, "write into in-flight chunk 0 must wait");
        assert!(pending(fs.write(fh, 3 * cs + 1, &[1; 10])).await, "chunk 3 (last in flight) too");
        assert_eq!(fs.write_buffer.dirty_bytes("/f"), 0, "nothing buffered over in-flight chunks");
        // A non-last writer's close commits nothing and does not wait.
        // (fh's flush above set its `close_seen`; fh3 stays open.)
        let fh2 = open(&fs, "/f", OpenFlags::ReadWrite);
        let _fh3 = open(&fs, "/f", OpenFlags::ReadWrite);
        assert!(!pending(fs.flush(fh2)).await, "deferred close must not wait");
        hole.abort();
    }

    /// Writer `fh` on `/f` holding lease "L1" of owner "h:1" (black hole: any
    /// manager RPC hangs).
    async fn leased_writer(client: &DtfsClient) -> (Arc<DtfsFilesystem>, u64) {
        let (fs, fh, _) = writer_fs(client, true, 3, 5, 0);
        set_lease(&fs, fh, "h:1", "L1");
        fs.open_files.get_mut(&fh).unwrap().lease_deadline = Some(Instant::now() + AGE);
        (fs, fh)
    }

    /// knfsd opens a struct file per NFS COMMIT (prod: 13/20 knfsd stack
    /// samples in fuse_send_open, 29 -> 20 MiB/s as the file grew): a second
    /// writable open of a leased path sends no RPC (no O(file) fetch, no
    /// Raft lease write) and shares the lease and the snapshot Arc.
    #[tokio::test]
    async fn writable_reopen_of_a_leased_path_reuses_lease_and_snapshot() {
        let (client, hole) = black_hole_client().await;
        let (fs, fh) = leased_writer(&client).await;
        let open2 = tokio::time::timeout(Duration::from_secs(2), fs.open_with_append("/f", OpenFlags::WriteOnly, false)).await;
        let fh2 = open2.expect("reopen must not issue a manager RPC").unwrap();
        let (a, b) = (fs.open_files.get(&fh).unwrap(), fs.open_files.get(&fh2).unwrap());
        assert_eq!(b.lease_id.as_deref(), Some("L1"));
        assert_eq!(b.lease_owner_id.as_deref(), Some("h:1"));
        assert_eq!(b.lease_deadline, a.lease_deadline);
        assert!(Arc::ptr_eq(a.locations.as_ref().unwrap(), b.locations.as_ref().unwrap()), "snapshot not shared");
        drop((a, b));
        assert!(fs.metadata_cache.get("/f").is_none(), "a reused snapshot is not a fetch: not cached");
        // Not the last handle of the owner: no commit, no lease release RPC.
        let r = tokio::time::timeout(Duration::from_secs(2), fs.release(fh2)).await;
        r.expect("release of a shared-owner handle must not call the manager").unwrap();
        assert_eq!(lease_id(&fs, fh).as_deref(), Some("L1"));
        hole.abort();
    }

    /// Audit 2: knfsd opens a fresh fh per NFS COMMIT. After a background
    /// batch failed, that fh's fsync must fail too (else COMMIT got Ok and
    /// the NFS client dropped its pages), once per fh; after the retry
    /// committed the chunks, a new fh's fsync is Ok again.
    #[tokio::test]
    async fn async_reopen_after_a_failed_batch_fsync_reports_it() {
        let (client, hole) = black_hole_client().await;
        let (fs, fh) = leased_writer(&client).await;
        fs.record_bg_batch("/f", &[0, 1], Err(anyhow::anyhow!("put failed")));
        assert!(fs.fsync(fh).await.is_err());
        fs.fsync(fh).await.expect("reported once on that fh");
        let reopen = || async { fs.open_with_append("/f", OpenFlags::WriteOnly, false).await.unwrap() };
        let fh2 = reopen().await;
        assert!(fs.fsync(fh2).await.is_err(), "COMMIT on a fresh fh got Ok after a failed batch");
        fs.fsync(fh2).await.expect("once per fh");
        fs.record_bg_batch("/f", &[0], Ok(()));
        let fh3 = reopen().await;
        assert!(fs.fsync(fh3).await.is_err(), "boundary: chunk 1 still not committed");
        fs.record_bg_batch("/f", &[1], Ok(()));
        let fh4 = reopen().await;
        fs.fsync(fh4).await.expect("retry committed every failed chunk");
        hole.abort();
    }

    /// R2-1: an O_APPEND reopen while a writer is open must not seed the tail
    /// chunk at open (no path_guard, no bg wait: the chunk may sit in an
    /// in-flight batch and the stale seed later truncates it). The tail
    /// chunk's replica is a black hole: a seed read would hang.
    #[tokio::test]
    async fn append_reopen_with_an_open_writer_does_not_seed_the_tail() {
        let (client, hole) = black_hole_client().await;
        let (fs, fh) = leased_writer(&client).await;
        let data = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", data.local_addr().unwrap());
        let cs = fs.write_buffer.chunk_size() as u64;
        let mut snap = holes("/f", 3 * cs + 5, cs);
        snap.chunks.push(committed_chunk_info(3, &"a".repeat(64), 5, vec![addr], "warm"));
        fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(snap));
        let open2 = tokio::time::timeout(Duration::from_secs(2), fs.open_with_append("/f", OpenFlags::WriteOnly, true)).await;
        open2.expect("append reopen must not read the tail chunk").unwrap();
        assert!(!fs.write_buffer.has_chunk("/f", 3), "tail seeded at open");
        drop(data);
        hole.abort();
    }

    /// R2-2: a commit in flight while the reopen copies the lender's snapshot
    /// may merge into the lender before the new fh is inserted (its token
    /// still alive, so the old `unchanged()` held): the copy must not be kept.
    #[tokio::test]
    async fn reopen_during_an_in_flight_commit_keeps_no_snapshot() {
        let (client, hole) = black_hole_client().await;
        let (fs, _fh) = leased_writer(&client).await;
        let commit = fs.commit_tracker.begin("/f");
        let open2 = tokio::time::timeout(Duration::from_secs(2), fs.open_with_append("/f", OpenFlags::WriteOnly, false)).await;
        let fh2 = open2.expect("reopen must not issue a manager RPC").unwrap();
        assert!(fs.open_files.get(&fh2).unwrap().locations.is_none(), "kept a snapshot copied under an in-flight commit");
        drop(commit);
        hole.abort();
    }

    /// R2-5: the lender closes between the reopen's lease copy and its
    /// insert; its release saw no other owner and released the lease. The
    /// reopen must re-acquire it (hangs on the black hole), not keep a dead
    /// lease id. With the lender still open: no RPC (test above).
    #[tokio::test]
    async fn reopen_reacquires_when_the_lender_closed_before_the_insert() {
        let (client, hole) = black_hole_client().await;
        let (fs, fh) = leased_writer(&client).await;
        *fs.open_race_hook.lock().unwrap() = Some(Box::new(move |fs: &DtfsFilesystem| {
            fs.open_files.remove(&fh);
        }));
        assert!(pending(fs.open_with_append("/f", OpenFlags::WriteOnly, false)).await, "kept the released lease");
        hole.abort();
    }

    /// The first handle's snapshot is stale (None): the reopen falls back to
    /// the fetch (hangs on the black hole). Readers always fetch.
    #[tokio::test]
    async fn reopen_falls_back_to_fetch_when_stale_and_readers_still_fetch() {
        let (client, hole) = black_hole_client().await;
        let (fs, fh) = leased_writer(&client).await;
        assert!(pending(fs.open_with_append("/f", OpenFlags::ReadOnly, false)).await, "reader must fetch");
        fs.invalidate_fh_locations(fh);
        assert!(pending(fs.open_with_append("/f", OpenFlags::WriteOnly, false)).await, "stale snapshot must fetch");
        hole.abort();
    }

    /// Backpressure: dirty + in-flight bytes count against DIRTY_BYTES_CAP.
    /// Just under the cap the write returns; meeting it waits for the upload.
    #[tokio::test]
    async fn async_write_at_the_cap_waits_for_the_in_flight_upload() {
        let (client, hole) = black_hole_client().await;
        let (fs, fh, cs) = bg_batch_in_flight(&client).await;
        let cap_chunks = (crate::writebuf::DIRTY_BYTES_CAP as u64 / cs) as u32;
        for i in 4..cap_chunks - 1 {
            fs.write_buffer.write("/f", i as u64 * cs, &vec![1; cs as usize]);
        }
        let last = (cap_chunks - 1) as u64 * cs;
        let w = tokio::time::timeout(Duration::from_secs(2), fs.write(fh, last, &vec![2; cs as usize - 1])).await;
        assert_eq!(w.expect("cap - 1: must not wait").unwrap(), cs as u32 - 1);
        assert!(pending(fs.write(fh, last + cs - 1, &[2; 1])).await, "dirty + in-flight at the cap must wait");
        hole.abort();
    }

    /// Async fs on `client` with `[memory] hard_cap_mb = cap_mb` and a 64 MB
    /// readahead cache.
    fn budget_fs(client: &DtfsClient, cap_mb: u64) -> Arc<DtfsFilesystem> {
        let mut cfg: FuseConfig =
            toml::from_str(include_str!("../../../deploy/examples/fuse.toml")).unwrap();
        cfg.write.async_commit = true;
        cfg.memory.hard_cap_mb = cap_mb;
        cfg.readahead.cache_mb = 64;
        Arc::new(DtfsFilesystem::new(client.clone(), cfg.location.clone(), cfg))
    }

    /// Writable fh on an empty `path` with `chunks` complete chunks buffered.
    fn filled(fs: &DtfsFilesystem, path: &str, chunks: u32) -> u64 {
        let cs = fs.write_buffer.chunk_size() as u64;
        let fh = open(fs, path, OpenFlags::ReadWrite);
        fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(holes(path, 0, cs)));
        for i in 0..chunks {
            fs.write_buffer.write(path, i as u64 * cs, &vec![1; cs as usize]);
        }
        fh
    }

    /// Audit 1 (prod: 3 writers held 1.6-1.8 GB of a 2 GB cap, the ladder
    /// hit Shed): all files' buffered + in-flight bytes are bounded by the
    /// `[memory]` budget, not only per file. Over it a write waits for the
    /// other file's batch; exactly at it it does not.
    #[tokio::test]
    async fn async_write_over_the_global_budget_waits_for_other_batches() {
        let (client, hole) = black_hole_client().await;
        let fs = budget_fs(&client, 256);
        let mib = 1 << 20;
        assert_eq!(fs.write_budget(), Some(128 * mib), "256 - 64 cache - 64 margin");
        let cs = fs.write_buffer.chunk_size() as u64;
        let f = filled(&fs, "/f", 0);
        fs.write(f, 0, &vec![3; 4 * cs as usize]).await.unwrap();
        assert_eq!(fs.bg_batches("/f"), 1, "16 MiB of /f in flight");
        let g = filled(&fs, "/g", 27);
        let w = tokio::time::timeout(Duration::from_secs(2), fs.write(g, 27 * cs, &vec![2; cs as usize])).await;
        assert_eq!(w.expect("boundary: total + incoming == budget must not wait").unwrap(), cs as u32);
        assert_eq!(fs.write_buffer_bytes(), 128 * mib as usize);
        assert!(pending(fs.write(g, 28 * cs, &[2; 1])).await, "over the global budget with batches in flight must wait");
        hole.abort();
    }

    /// Audit 1 no-deadlock rule: over the global budget with nothing in
    /// flight a write proceeds (it would wait forever); once its own batch
    /// flies the next write waits for it. No `[memory]` cap: no budget.
    #[tokio::test]
    async fn async_global_budget_never_blocks_with_nothing_in_flight() {
        let (client, hole) = black_hole_client().await;
        let fs = budget_fs(&client, 200);
        let mib = 1 << 20;
        assert_eq!(fs.write_budget(), Some(86 * mib), "200 - 64 - 50");
        let cs = fs.write_buffer.chunk_size() as u64;
        let g = filled(&fs, "/g", 25);
        let w = tokio::time::timeout(Duration::from_secs(2), fs.write(g, 25 * cs, &[2; 1])).await;
        assert_eq!(w.expect("100 MiB > 86 MiB budget, nothing in flight: must not wait").unwrap(), 1);
        assert_eq!(fs.bg_batches("/g"), 1, "its batch started");
        assert!(pending(fs.write(g, 25 * cs + 1, &[2; 1])).await, "now its own batch flies: waits");
        let free = budget_fs(&client, 0);
        assert_eq!(free.write_budget(), None);
        let g = filled(&free, "/g", 25);
        free.write(g, 25 * cs, &[2; 1]).await.unwrap();
        let w = tokio::time::timeout(Duration::from_secs(2), free.write(g, 25 * cs + 1, &[2; 1])).await;
        assert_eq!(w.expect("no cap: per-file rules only").unwrap(), 1);
        hole.abort();
    }

    #[test]
    fn write_budget_and_global_wait_bounds() {
        let mib = 1 << 20;
        assert_eq!(write_budget_bytes(0, 64), None);
        assert_eq!(write_budget_bytes(2048, 192), Some(1344 * mib));
        assert_eq!(write_budget_bytes(128, 512), Some(0), "saturates");
        assert!(!global_write_wait(100, 28, Some(128), 1), "at the budget");
        assert!(global_write_wait(100, 29, Some(128), 1));
        assert!(!global_write_wait(100, 29, Some(128), 0), "nothing in flight: never waits");
        assert!(!global_write_wait(usize::MAX, 1, None, 1), "no budget");
    }

    /// Review FUSE-5: a budget below one file's dirty cap (0 included) is
    /// flagged for the startup warn; exactly the cap or no cap is not.
    #[test]
    fn write_budget_below_one_dirty_cap_is_flagged() {
        let cap = 128 << 20;
        assert!(write_budget_too_small(Some(0), cap), "zero budget");
        assert!(write_budget_too_small(Some(cap - 1), cap), "boundary: one byte short");
        assert!(!write_budget_too_small(Some(cap), cap));
        assert!(!write_budget_too_small(None, cap), "no [memory] cap: no budget");
    }

    /// No managers (fail fast): the background failure restores the batch,
    /// arms every writer's sticky error (EIO once), and the last writer's
    /// close waits for it and returns an error instead of success.
    #[tokio::test]
    async fn async_failed_background_upload_restores_and_is_reported() {
        let fs = Arc::new(fs(true));
        let cs = fs.write_buffer.chunk_size() as u64;
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        let fh2 = open(&fs, "/f", OpenFlags::WriteOnly);
        fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(holes("/f", 0, cs)));
        assert_eq!(fs.write(fh, 0, &vec![3; 4 * cs as usize]).await.unwrap(), 4 * cs as u32);
        fs.wait_bg_uploads("/f").await;
        assert_eq!(fs.write_buffer.dirty_bytes("/f"), 4 * cs as usize, "restored");
        let err = fs.fsync(fh).await.unwrap_err();
        assert!(format!("{err:#}").contains("async commit of /f failed"), "{err:#}");
        fs.fsync(fh).await.expect("reported once");
        assert!(fs.open_files.get(&fh2).unwrap().write_error.is_some(), "every writer armed");
        // Retried by the next write's flush; close waits for it and fails.
        fs.write(fh, 4 * cs, &[1; 10]).await.unwrap();
        let _ = fs.release(fh2).await; // not the last writer: commits nothing
        let err = fs.flush(fh).await.unwrap_err();
        assert!(format!("{err:#}").contains("allocate_chunks failed for /f"), "{err:#}");
        assert_eq!(fs.write_buffer.dirty_bytes("/f"), 4 * cs as usize + 10, "kept for retry");
    }

    /// async_commit off: write() still uploads its batch inline and returns
    /// the error (bytes restored, nothing in the background).
    #[tokio::test]
    async fn sync_write_still_uploads_the_batch_inline() {
        let fs = Arc::new(fs(false));
        let cs = fs.write_buffer.chunk_size() as u64;
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(holes("/f", 0, cs)));
        let err = fs.write(fh, 0, &vec![3; 4 * cs as usize]).await.unwrap_err();
        assert!(format!("{err:#}").contains("allocate_chunks failed for /f"), "{err:#}");
        assert!(fs.bg_uploads.is_empty());
        assert_eq!(fs.write_buffer.dirty_bytes("/f"), 4 * cs as usize);
    }

    #[test]
    fn write_range_hits_upload_bounds() {
        let cs = 4u64 << 20;
        let up = &[2, 3];
        assert!(!range_hits_upload(up, 0, (2 * cs) as usize, cs), "ends right below chunk 2");
        assert!(range_hits_upload(up, 0, (2 * cs) as usize + 1, cs));
        assert!(range_hits_upload(up, 4 * cs - 1, 1, cs), "last byte of chunk 3");
        assert!(!range_hits_upload(up, 4 * cs, 100, cs), "above the batch");
        assert!(!range_hits_upload(up, 2 * cs, 0, cs), "empty write");
        // Interleaved NFS streams: the batch is a sparse set, not a range.
        let sparse = &[2, 19, 36];
        assert!(!range_hits_upload(sparse, 3 * cs, (16 * cs) as usize, cs), "chunks 3..=18 between");
        assert!(range_hits_upload(sparse, 3 * cs, (16 * cs) as usize + 1, cs), "reaches chunk 19");
        assert!(range_hits_upload(sparse, 36 * cs, 1, cs), "first byte of chunk 36");
        assert!(!range_hits_upload(&[], 0, 100, cs), "no batch");
    }

    /// FUSE-3: a write into a chunk between two chunks of the in-flight
    /// batch must not wait for the upload; one into a batch chunk must.
    #[tokio::test]
    async fn async_write_between_batch_chunks_does_not_wait() {
        let fs = Arc::new(fs(true));
        let cs = fs.write_buffer.chunk_size() as u64;
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(holes("/f", 40 * cs, cs)));
        fs.bg_uploads.insert("/f".to_string(), vec![(0, vec![2, 19], 2 * cs as usize)]);
        let w = tokio::time::timeout(Duration::from_secs(2), fs.write(fh, 10 * cs + 1, &[5; 10])).await;
        assert_eq!(w.expect("chunk 10 is not in the batch {2, 19}: must not wait").unwrap(), 10);
        assert!(pending(fs.write(fh, 19 * cs + 1, &[5; 10])).await, "chunk 19 is in the batch");
        assert!(pending(fs.write(fh, 19 * cs - 1, &[5; 2])).await, "straddles 18/19");
    }

    /// Async fs (black-hole manager when `client` is one) with
    /// `write.max_inflight_batches = n` and a writer on an empty `/f`.
    fn multi_batch_fs(client: &DtfsClient, n: u32) -> (Arc<DtfsFilesystem>, u64, u64) {
        let mut cfg: FuseConfig =
            toml::from_str(include_str!("../../../deploy/examples/fuse.toml")).unwrap();
        cfg.write.async_commit = true;
        cfg.write.max_inflight_batches = n;
        let fs = Arc::new(DtfsFilesystem::new(client.clone(), cfg.location.clone(), cfg));
        let cs = fs.write_buffer.chunk_size() as u64;
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(holes("/f", 0, cs)));
        (fs, fh, cs)
    }

    /// Write three 4-chunk batches back to back; none may wait (far below
    /// the cap, never into an in-flight chunk).
    async fn three_batches(fs: &Arc<DtfsFilesystem>, fh: u64, cs: u64) {
        let batch = 4 * cs as usize;
        for i in 0..3u64 {
            let w = tokio::time::timeout(Duration::from_secs(2), fs.write(fh, i * 4 * cs, &vec![3; batch])).await;
            assert_eq!(w.expect("batch write must not wait").unwrap(), batch as u32);
        }
    }

    /// multibatch (prod: one 256 MiB batch per path, the pipeline drained at
    /// every batch end, 59 MiB/s): with `max_inflight_batches = 2` a second
    /// full batch starts while the first uploads; a third stays buffered.
    /// Default 1: one batch, the rest buffered (unchanged).
    #[tokio::test]
    async fn multibatch_second_batch_starts_while_the_first_uploads() {
        let (client, hole) = black_hole_client().await;
        for (n, in_flight) in [(1u32, 1usize), (2, 2)] {
            let (fs, fh, cs) = multi_batch_fs(&client, n);
            three_batches(&fs, fh, cs).await;
            assert_eq!(fs.bg_batches("/f"), in_flight, "n={n}: batches in flight");
            let buffered = (3 - in_flight) * 4 * cs as usize;
            assert_eq!(fs.write_buffer.dirty_bytes("/f"), buffered, "n={n}: the rest stays buffered");
            assert_eq!(fs.write_buffer.visible_size("/f"), Some(12 * cs), "n={n}");
        }
        hole.abort();
    }

    /// multibatch: a write into a chunk of either in-flight batch waits; one
    /// into a buffered chunk (third batch) does not.
    #[tokio::test]
    async fn multibatch_write_into_either_batch_waits_elsewhere_does_not() {
        let (client, hole) = black_hole_client().await;
        let (fs, fh, cs) = multi_batch_fs(&client, 2);
        three_batches(&fs, fh, cs).await;
        assert!(pending(fs.write(fh, cs + 1, &[1; 10])).await, "chunk 1 is in batch 1");
        assert!(pending(fs.write(fh, 5 * cs + 1, &[1; 10])).await, "chunk 5 is in batch 2");
        let w = tokio::time::timeout(Duration::from_secs(2), fs.write(fh, 9 * cs + 1, &[1; 10])).await;
        assert_eq!(w.expect("chunk 9 is buffered, not uploading: must not wait").unwrap(), 10);
        hole.abort();
    }

    /// multibatch: the last writer's close waits for EVERY batch of the path,
    /// not just the first one to end.
    #[tokio::test]
    async fn multibatch_last_writer_flush_waits_for_all_batches() {
        let fs = Arc::new(fs(true));
        let cs = fs.write_buffer.chunk_size();
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.bg_uploads.insert("/f".to_string(), vec![(1, vec![0], cs), (2, vec![1], cs)]);
        let f2 = fs.clone();
        let mut flush = tokio::spawn(async move { f2.flush(fh).await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        drop(BgSlot { fs: &fs, path: "/f".into(), id: 1 });
        assert!(tokio::time::timeout(Duration::from_millis(300), &mut flush).await.is_err(), "batch 2 still in flight");
        assert_eq!(fs.bg_batches("/f"), 1);
        drop(BgSlot { fs: &fs, path: "/f".into(), id: 2 });
        let done = tokio::time::timeout(Duration::from_secs(2), flush).await;
        done.expect("all batches ended: flush must finish").unwrap().unwrap();
        assert!(fs.bg_uploads.is_empty());
    }

    /// FUSE-1: batches of a path commit in start order. Batch 2's commit
    /// waits until batch 1 ended (committed + merged, or restored); the
    /// first batch never waits; a later batch ending does not release one
    /// still behind an earlier batch.
    #[tokio::test]
    async fn multibatch_commits_wait_for_every_earlier_batch() {
        let fs = Arc::new(fs(true));
        let cs = fs.write_buffer.chunk_size();
        fs.bg_uploads.insert("/f".to_string(), vec![(1, vec![0], cs), (2, vec![1], cs), (3, vec![2], cs)]);
        assert!(!pending(fs.wait_commit_turn("/f", 1)).await, "the first batch commits at once");
        let f2 = fs.clone();
        let mut b2 = tokio::spawn(async move { f2.wait_commit_turn("/f", 2).await });
        let f3 = fs.clone();
        let mut b3 = tokio::spawn(async move { f3.wait_commit_turn("/f", 3).await });
        assert!(tokio::time::timeout(Duration::from_millis(300), &mut b2).await.is_err(), "batch 2 must wait for batch 1");
        drop(BgSlot { fs: &fs, path: "/f".into(), id: 1 });
        tokio::time::timeout(Duration::from_secs(2), b2).await.expect("batch 1 ended: batch 2 commits").unwrap();
        assert!(tokio::time::timeout(Duration::from_millis(300), &mut b3).await.is_err(), "batch 3 still behind 2");
        drop(BgSlot { fs: &fs, path: "/f".into(), id: 2 });
        tokio::time::timeout(Duration::from_secs(2), b3).await.expect("batch 2 ended: batch 3 commits").unwrap();
        // Other paths are independent.
        fs.bg_uploads.insert("/g".to_string(), vec![(7, vec![0], cs)]);
        assert!(!pending(fs.wait_commit_turn("/f", 3)).await, "/g's batch does not order /f");
    }

    /// Gate FUSE-1: batch 1 fails while batches 2 and 3 (uploaded) wait for
    /// their turn. Neither may commit above batch 1's hole: they restore,
    /// their bytes stay readable and their chunks are recorded failed for
    /// the retry. A batch started after the failure, or behind a batch that
    /// succeeded, commits normally.
    #[tokio::test]
    async fn multibatch_failed_earlier_batch_stops_later_commits() {
        let fs = Arc::new(fs(true));
        let cs = fs.write_buffer.chunk_size();
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        let (segs, ids): (Vec<_>, Vec<_>) = (0..3u8).map(|i| drain_batch(&fs, i as u32, i + 1)).unzip();
        let [b1, b2, b3] = ids[..] else { unreachable!() };
        assert_eq!(fs.write_buffer.dirty_bytes("/f"), 0);
        fs.bg_uploads.insert("/f".to_string(), vec![(b1, vec![0], cs), (b2, vec![1], cs), (b3, vec![2], cs)]);
        let f2 = fs.clone();
        let w2 = tokio::spawn(async move { f2.wait_commit_turn("/f", b2).await });
        fs.fail_bg_batch(fh, "/f", b1, &segs[0], &[0], anyhow::anyhow!("put failed"));
        drop(BgSlot { fs: &fs, path: "/f".into(), id: b1 });
        let may_commit = tokio::time::timeout(Duration::from_secs(2), w2).await.expect("batch 1 ended").unwrap();
        assert!(!may_commit, "batch 2 committed above batch 1's uncommitted hole");
        // Batch 2's task bails before the commit and restores.
        fs.fail_bg_batch(fh, "/f", b2, &segs[1], &[1], anyhow::anyhow!("earlier batch failed"));
        drop(BgSlot { fs: &fs, path: "/f".into(), id: b2 });
        let may_commit = tokio::time::timeout(Duration::from_secs(2), fs.wait_commit_turn("/f", b3)).await.unwrap();
        assert!(!may_commit, "batch 3 committed above the hole");
        fs.fail_bg_batch(fh, "/f", b3, &segs[2], &[2], anyhow::anyhow!("earlier batch failed"));
        drop(BgSlot { fs: &fs, path: "/f".into(), id: b3 });
        assert!(fs.bg_uploads.is_empty());
        assert!(fs.bg_may_start("/f") && fs.bg_doom.is_empty(), "no batch in flight: ranges dropped");
        // Every byte is back in the buffer (readable, retried in order).
        assert_eq!(fs.write_buffer.dirty_bytes("/f"), 3 * cs);
        let mut buf = vec![0u8; cs];
        assert_eq!(fs.write_buffer.overlay("/f", cs as u64, &mut buf), cs);
        assert!(buf.iter().all(|&b| b == 2), "batch 2's bytes not readable");
        let failed = fs.open_files.get(&fh).unwrap().failed_chunks.clone();
        assert_eq!(failed, vec![0, 1, 2]);
        assert!(fs.open_files.get(&fh).unwrap().write_error.is_some());
        // A batch started after the failure is not doomed.
        fs.bg_uploads.insert("/f".to_string(), vec![(4, vec![0, 1, 2], 3 * cs)]);
        assert!(tokio::time::timeout(Duration::from_secs(2), fs.wait_commit_turn("/f", 4)).await.unwrap());
        drop(BgSlot { fs: &fs, path: "/f".into(), id: 4 });
        // Behind a batch that ended without failing: commits.
        fs.bg_uploads.insert("/f".to_string(), vec![(5, vec![0], cs), (6, vec![1], cs)]);
        drop(BgSlot { fs: &fs, path: "/f".into(), id: 5 });
        assert!(tokio::time::timeout(Duration::from_secs(2), fs.wait_commit_turn("/f", 6)).await.unwrap());
    }

    /// FUSE-1: an earlier batch whose task panics still releases the next
    /// one (BgSlot's drop removes it and wakes waiters).
    #[tokio::test]
    async fn multibatch_panicked_earlier_batch_releases_the_next() {
        let fs = Arc::new(fs(true));
        let cs = fs.write_buffer.chunk_size();
        fs.bg_uploads.insert("/f".to_string(), vec![(1, vec![0], cs), (2, vec![1], cs)]);
        let f2 = fs.clone();
        let mut b2 = tokio::spawn(async move { f2.wait_commit_turn("/f", 2).await });
        assert!(tokio::time::timeout(Duration::from_millis(300), &mut b2).await.is_err(), "batch 2 must wait");
        let f1 = fs.clone();
        let b1 = tokio::spawn(async move {
            let _slot = BgSlot { fs: &f1, path: "/f".into(), id: 1 };
            panic!("batch 1 task panics");
        });
        assert!(b1.await.is_err());
        tokio::time::timeout(Duration::from_secs(2), b2).await.expect("panicked batch 1 released batch 2").unwrap();
    }

    /// Buffer one full chunk `chunk` of `/f` and drain it as a batch with a
    /// real overlay id (as write()'s `flush_inflight`); the overlay itself is
    /// dropped (these tests drive the task's restore by hand).
    fn drain_batch(fs: &DtfsFilesystem, chunk: u32, fill: u8) -> (Vec<crate::writebuf::ChunkSegment>, u64) {
        let cs = fs.write_buffer.chunk_size();
        fs.write_buffer.write("/f", chunk as u64 * cs as u64, &vec![fill; cs]);
        let (segs, g) = fs.write_buffer.flush_all_inflight("/f");
        let id = g.unwrap().into_id();
        drop(fs.write_buffer.adopt_inflight(id));
        (segs, id)
    }

    /// FUSE-1 race: write() drains batch D before failed batch A's restore
    /// but pushes it into `bg_uploads` only after A's marking. D must still
    /// not commit above A's hole; a batch drained after the restores does.
    #[tokio::test]
    async fn multibatch_batch_drained_before_restore_registered_after_marking_is_doomed() {
        let fs = Arc::new(fs(true));
        let cs = fs.write_buffer.chunk_size();
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        let (a_segs, a) = drain_batch(&fs, 0, 1);
        fs.bg_uploads.insert("/f".to_string(), vec![(a, vec![0], cs)]);
        let (d_segs, d) = drain_batch(&fs, 1, 2);
        fs.fail_bg_batch(fh, "/f", a, &a_segs, &[0], anyhow::anyhow!("put failed"));
        fs.bg_uploads.get_mut("/f").unwrap().push((d, vec![1], cs));
        drop(BgSlot { fs: &fs, path: "/f".into(), id: a });
        let may_commit = tokio::time::timeout(Duration::from_secs(2), fs.wait_commit_turn("/f", d)).await.unwrap();
        assert!(!may_commit, "batch D, drained before batch A's restore, committed above A's hole");
        fs.fail_bg_batch(fh, "/f", d, &d_segs, &[1], anyhow::anyhow!("earlier batch failed"));
        drop(BgSlot { fs: &fs, path: "/f".into(), id: d });
        // The retry batch, drained after both restores, commits.
        let (segs, g) = fs.write_buffer.flush_all_inflight("/f");
        assert_eq!(segs.len(), 2);
        let e = g.unwrap().into_id();
        fs.bg_uploads.insert("/f".to_string(), vec![(e, vec![0, 1], 2 * cs)]);
        assert!(tokio::time::timeout(Duration::from_secs(2), fs.wait_commit_turn("/f", e)).await.unwrap());
    }

    /// FUSE-1 waste: a doomed batch bails before allocate_chunks (no
    /// allocation, no put); a batch that is not doomed does allocate.
    #[tokio::test]
    async fn multibatch_doomed_batch_does_not_allocate_or_put() {
        let fs = Arc::new(fs(true));
        let cs = fs.write_buffer.chunk_size();
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        let (a_segs, a) = drain_batch(&fs, 0, 1);
        let (b_segs, b) = drain_batch(&fs, 1, 2);
        fs.bg_uploads.insert("/f".to_string(), vec![(a, vec![0], cs), (b, vec![1], cs)]);
        fs.fail_bg_batch(fh, "/f", a, &a_segs, &[0], anyhow::anyhow!("put failed"));
        drop(BgSlot { fs: &fs, path: "/f".into(), id: a });
        let flush = fs.flush_segments_to_cluster(fh, "/f", &b_segs, Some(("/f", b)));
        let Err(err) = tokio::time::timeout(Duration::from_secs(2), flush).await.unwrap() else { panic!("doomed batch committed") };
        assert!(format!("{err:#}").contains("an earlier batch of /f failed"), "doomed batch reached the cluster: {err:#}");
        drop(BgSlot { fs: &fs, path: "/f".into(), id: b });
        // Not doomed: goes to the manager (unreachable here).
        let (c_segs, c) = drain_batch(&fs, 2, 3);
        fs.bg_uploads.insert("/f".to_string(), vec![(c, vec![2], cs)]);
        let flush = fs.flush_segments_to_cluster(fh, "/f", &c_segs, Some(("/f", c)));
        let Err(err) = tokio::time::timeout(Duration::from_secs(5), flush).await.unwrap() else { panic!("no manager") };
        assert!(format!("{err:#}").contains("allocate_chunks failed for /f"), "{err:#}");
    }

    /// FUSE-1 doom chain: while a batch of the path is doomed, write() starts
    /// no new batch (it would pick up the restored chunks and be doomed in
    /// turn); once the doomed batches ended, batches start again, lowest
    /// chunks first and one batch size each, and may commit.
    #[tokio::test]
    async fn multibatch_write_starts_no_batch_while_one_is_doomed() {
        let (client, hole) = black_hole_client().await;
        let (fs, fh, cs) = multi_batch_fs(&client, 2);
        let (a_segs, a) = drain_batch(&fs, 20, 1);
        let (b_segs, b) = drain_batch(&fs, 21, 2);
        let c = cs as usize;
        fs.bg_uploads.insert("/f".to_string(), vec![(a, vec![20], c), (b, vec![21], c)]);
        fs.fail_bg_batch(fh, "/f", a, &a_segs, &[20], anyhow::anyhow!("put failed"));
        drop(BgSlot { fs: &fs, path: "/f".into(), id: a });
        let batch = 4 * c;
        let w = tokio::time::timeout(Duration::from_secs(2), fs.write(fh, 0, &vec![3; batch])).await;
        assert_eq!(w.expect("must not wait").unwrap(), batch as u32);
        assert_eq!(fs.bg_batches("/f"), 1, "write() started a batch while batch {b} is doomed");
        assert_eq!(fs.write_buffer.dirty_bytes("/f"), 5 * c, "chunks 0..4 + restored 20 stay buffered");
        // The doomed batch bails and restores; the next write starts one
        // batch of the batch size, lowest indices first (audit 8).
        fs.fail_bg_batch(fh, "/f", b, &b_segs, &[21], anyhow::anyhow!("earlier batch failed"));
        drop(BgSlot { fs: &fs, path: "/f".into(), id: b });
        let w = tokio::time::timeout(Duration::from_secs(2), fs.write(fh, 4 * cs, &vec![3; batch])).await;
        assert_eq!(w.expect("must not wait").unwrap(), batch as u32);
        let (id, chunks) = fs.bg_uploads.get("/f").map(|v| (v[0].0, v[0].1.clone())).unwrap();
        assert_eq!(fs.bg_batches("/f"), 1);
        assert_eq!(chunks, vec![0, 1, 2, 3]);
        assert_eq!(fs.write_buffer.dirty_bytes("/f"), 6 * c, "4..=7, 20, 21 wait for the next batches");
        assert!(tokio::time::timeout(Duration::from_secs(2), fs.wait_commit_turn("/f", id)).await.unwrap());
        hole.abort();
    }

    /// multibatch: batch 1 fails, disjoint batch 2 succeeds: the error stays
    /// armed until batch 1's chunks commit (retry) or a full commit_all
    /// succeeds.
    #[test]
    fn multibatch_later_success_keeps_an_earlier_failure_armed() {
        let fs = fs(true);
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        let armed = |fs: &DtfsFilesystem| fs.open_files.get(&fh).unwrap().write_error.is_some();
        fs.record_bg_batch("/f", &[0, 1, 2, 3], Err(anyhow::anyhow!("put failed")));
        assert!(armed(&fs));
        fs.record_bg_batch("/f", &[4, 5, 6, 7], Ok(()));
        assert!(armed(&fs), "a disjoint later success cleared batch 1's failure");
        // Boundary: a retry covering only part of the failed chunks.
        fs.record_bg_batch("/f", &[0, 1, 2], Ok(()));
        assert!(armed(&fs), "chunk 3 not retried yet");
        fs.record_bg_batch("/f", &[3], Ok(()));
        assert!(!armed(&fs), "every failed chunk committed again");
        // A full commit_all success clears a pending failure outright.
        fs.record_bg_batch("/f", &[8], Err(anyhow::anyhow!("put failed")));
        fs.record_aged_commit("/f", Ok(()));
        assert!(!armed(&fs));
        fs.record_bg_batch("/f", &[9], Ok(()));
        assert!(!armed(&fs));
    }

    /// FUSE-2: a timer (commit_all) failure records its pending chunks as
    /// failed, so a later disjoint batch success does not clear it; the
    /// error clears once those chunks commit. A reader handle gets nothing.
    #[test]
    fn timer_failure_survives_a_disjoint_batch_success() {
        let fs = fs(true);
        let cs = fs.write_buffer.chunk_size() as u64;
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        let rd = open(&fs, "/f", OpenFlags::ReadOnly);
        let armed = |fs: &DtfsFilesystem| fs.open_files.get(&fh).unwrap().write_error.is_some();
        fs.write_buffer.write("/f", 0, &[1; 10]);
        fs.write_buffer.write("/f", 2 * cs, &[1; 10]);
        fs.record_aged_commit("/f", Err(anyhow::anyhow!("commit failed")));
        assert!(armed(&fs));
        fs.record_bg_batch("/f", &[4, 5, 6, 7], Ok(()));
        assert!(armed(&fs), "a disjoint batch success cleared the timer failure");
        fs.record_bg_batch("/f", &[0], Ok(()));
        assert!(armed(&fs), "boundary: chunk 2 not committed yet");
        fs.record_bg_batch("/f", &[2], Ok(()));
        assert!(!armed(&fs), "every pending chunk committed again");
        assert!(fs.open_files.get(&rd).unwrap().failed_chunks.is_empty(), "reader handle untouched");
    }

    fn drained(idx: &[u32]) -> Vec<crate::writebuf::ChunkSegment> {
        idx.iter()
            .map(|&chunk_index| crate::writebuf::ChunkSegment {
                chunk_index,
                data: bytes::Bytes::from_static(b"x"),
                offset_in_chunk: 0,
                needs_seed: false,
                since: None,
                gaps: Vec::new(),
            })
            .collect()
    }

    /// FUSE-3: a cap drain in write() that commits a failed batch's chunks
    /// again clears them (async mode), so the next fsync gets no stale EIO;
    /// a drain of other chunks keeps the failure armed.
    #[test]
    fn cap_drain_commit_clears_recommitted_failed_chunks() {
        let fs = fs(true);
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        let armed = |fs: &DtfsFilesystem| fs.open_files.get(&fh).unwrap().write_error.is_some();
        fs.record_bg_batch("/f", &[0, 1], Err(anyhow::anyhow!("put failed")));
        fs.record_drain_commit("/f", &drained(&[5]));
        assert!(armed(&fs), "drain of other chunks must not clear the failure");
        fs.record_drain_commit("/f", &drained(&[0, 1, 2]));
        assert!(!armed(&fs), "failed chunks committed again by the cap drain");
        assert!(fs.open_files.get(&fh).unwrap().failed_chunks.is_empty());
    }

    /// FUSE-3: truncate drops failed chunks at or above the new EOF (they no
    /// longer exist); the chunk holding the new EOF stays failed.
    #[test]
    fn truncate_clips_failed_chunks_above_the_new_eof() {
        let fs = fs(true);
        let cs = fs.write_buffer.chunk_size() as u64;
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.record_bg_batch("/f", &[1, 2, 3], Err(anyhow::anyhow!("put failed")));
        fs.clip_failed_chunks("/f", 2 * cs + 1);
        assert_eq!(fs.open_files.get(&fh).unwrap().failed_chunks, vec![1, 2], "boundary: chunk 2 holds the new EOF");
        fs.clip_failed_chunks("/f", 2 * cs);
        assert_eq!(fs.open_files.get(&fh).unwrap().failed_chunks, vec![1]);
        fs.record_bg_batch("/f", &[1], Ok(()));
        assert!(fs.open_files.get(&fh).unwrap().write_error.is_none(), "remaining failed chunk retried");
    }

    /// Review FUSE-4: an O_TRUNC reopen inherits the failed batch, then its
    /// truncate to 0 discards those chunks: no handle may still report EIO
    /// for them. A truncate that keeps a failed chunk keeps the error.
    #[tokio::test]
    async fn o_trunc_reopen_after_a_failed_batch_fsyncs_ok() {
        let fs = fs(true);
        let cs = fs.write_buffer.chunk_size() as u64;
        let old = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.record_bg_batch("/f", &[0, 1], Err(anyhow::anyhow!("put failed")));
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.inherit_bg_failure(fh);
        fs.clip_failed_chunks("/f", cs + 1);
        assert!(fs.fsync(fh).await.is_err(), "boundary: chunk 1 still holds data, its failure stays");
        fs.record_bg_batch("/f", &[0, 1], Err(anyhow::anyhow!("put failed")));
        fs.inherit_bg_failure(fh);
        fs.clip_failed_chunks("/f", 0);
        fs.fsync(fh).await.expect("O_TRUNC discarded the failed chunks: no stale EIO");
        fs.fsync(old).await.expect("same for the older writer");
    }

    /// multibatch: two overlapping commits of disjoint chunk sets both merge
    /// into the handle's snapshot (no `locations = None`, no O(file)
    /// refetch); an overlapping one sharing a chunk falls back.
    #[tokio::test]
    async fn multibatch_disjoint_overlapping_commits_merge_intersecting_fall_back() {
        let fs = fs(true);
        let cs = fs.write_buffer.chunk_size() as u64;
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(holes("/f", 0, cs)));
        let ci = |i: u32, size: u64| committed_chunk_info(i, &"a".repeat(64), size, vec![], "warm");
        let a = fs.commit_tracker.begin_chunks("/f", Some(vec![0]));
        let b = fs.commit_tracker.begin_chunks("/f", Some(vec![1]));
        // b applied first on the manager, merged last here: order-free.
        fs.mark_committed_and_refresh("/f", fh, Committed { chunks: Some(vec![ci(1, 10)]), token: Some(b) }).await;
        fs.mark_committed_and_refresh("/f", fh, Committed { chunks: Some(vec![ci(0, cs)]), token: Some(a) }).await;
        let loc = fs.open_files.get(&fh).unwrap().locations.clone().expect("disjoint merge fell back to None");
        let idx: Vec<_> = loc.chunks.iter().map(|c| c.chunk_index).collect();
        assert_eq!((idx, loc.total_size), (vec![Some(0), Some(1)], cs + 10));
        let c = fs.commit_tracker.begin_chunks("/f", Some(vec![2]));
        let d = fs.commit_tracker.begin_chunks("/f", Some(vec![2, 3]));
        fs.mark_committed_and_refresh("/f", fh, Committed { chunks: Some(vec![ci(2, cs)]), token: Some(c) }).await;
        assert!(fs.open_files.get(&fh).unwrap().locations.is_none(), "chunk 2 shared: must refetch");
        drop(d);
    }

    /// `/f` with a 4-chunk batch in flight (overlay only). The returned hook
    /// retires it like `bg_upload`/`commit_all` do: merge into every handle
    /// (size 4 chunks), then drop the overlay.
    fn retiring_batch(fs: &DtfsFilesystem, cs: u64) -> Box<dyn FnOnce(&DtfsFilesystem) + Send> {
        fs.write_buffer.write("/f", 0, &vec![3; 4 * cs as usize]);
        let segs = fs.write_buffer.flush_all("/f");
        let id = fs.write_buffer.begin_inflight("/f", &segs).into_id();
        Box::new(move |fs: &DtfsFilesystem| {
            for mut f in fs.open_files.iter_mut() {
                if f.path == "/f" {
                    f.locations = Some(Arc::new(holes("/f", 4 * cs, cs)));
                }
            }
            drop(fs.write_buffer.adopt_inflight(id));
        })
    }

    /// FUSE-1: a batch commits and retires between write()'s snapshot read
    /// and its EOF uses (renew/refetch/seed awaits). Its bytes are then in
    /// none of buffer, overlay or the stale clone: O_APPEND must still land
    /// at its end and the sparse-write size pin must not drop it.
    #[tokio::test]
    async fn write_eof_counts_a_batch_that_retired_after_the_snapshot_read() {
        for async_on in [true, false] {
            let fs = Arc::new(fs(async_on));
            let cs = fs.write_buffer.chunk_size() as u64;
            for append in [false, true] {
                let fh = open(&fs, "/f", OpenFlags::ReadWrite);
                set_snapshot(&fs, fh, Some(0));
                *fs.write_race_hook.lock().unwrap() = Some(retiring_batch(&fs, cs));
                if append {
                    assert_eq!(fs.write_at(fh, 0, &[5; 10], true).await.unwrap(), 10);
                    assert!(!fs.write_buffer.has_chunk("/f", 0), "async={async_on}: O_APPEND landed over the batch");
                    assert!(fs.write_buffer.has_chunk("/f", 4), "async={async_on}: append not at the batch end");
                } else {
                    let err = fs.write(fh, 10 * cs + 5, &[5; 10]).await.unwrap_err();
                    let want = format!("set_size {} failed", 4 * cs);
                    assert!(format!("{err:#}").contains(&want), "async={async_on}: pin below the batch: {err:#}");
                }
                fs.write_buffer.remove("/f");
                fs.open_files.remove(&fh);
            }
        }
    }

    /// One-chunk 10-byte snapshot of `/f` whose chunk 0 is `id` on `n:1`.
    fn one_chunk(id: &str, cs: u64) -> Arc<FileLocations> {
        let mut l = holes("/f", 10, cs);
        l.chunks = vec![committed_chunk_info(0, id, 10, vec!["n:1".to_string()], "warm")];
        Arc::new(l)
    }

    /// Hook that swaps every `/f` handle to a fresh `snap` (a commit merge)
    /// and re-arms itself `left` more times, counting its runs in `runs`.
    fn churn(snap: Arc<FileLocations>, left: usize, runs: Arc<AtomicU64>) -> Box<dyn FnOnce(&DtfsFilesystem) + Send> {
        Box::new(move |fs: &DtfsFilesystem| {
            runs.fetch_add(1, Ordering::Relaxed);
            for mut f in fs.open_files.iter_mut() {
                if f.path == "/f" {
                    f.locations = Some(Arc::new((*snap).clone()));
                }
            }
            if left > 0 {
                *fs.read_race_hook.lock().unwrap() = Some(churn(snap, left - 1, runs));
            }
        })
    }

    /// #159: a readahead-cache read counts a hit and its bytes; a read whose
    /// only replica is dead counts a miss, a failed GetChunk and a failover.
    /// Counters are process-global and tests run in parallel, so each is
    /// asserted to have grown by at least this test's own increment.
    #[tokio::test]
    async fn read_counts_cache_hit_and_miss_with_failover() {
        let m = crate::metrics::fm();
        let fs = fs(false);
        let cs = fs.write_buffer.chunk_size() as u64;
        let hit_id = "d".repeat(64);
        fs.readahead.insert_cached("n:1", &hit_id, Bytes::from(vec![3u8; 10]));
        let fh = open(&fs, "/f", OpenFlags::ReadOnly);
        let mut l = holes("/f", 10, cs);
        l.chunks = vec![committed_chunk_info(0, &hit_id, 10, vec!["n:1".to_string()], "warm")];
        fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(l));
        let (h, hb) = (m.cache_hit_mem.get(), m.cache_hit_mem_bytes.get());
        assert_eq!(&fs.read(fh, 0, 10).await.unwrap()[..], &[3u8; 10]);
        assert!(m.cache_hit_mem.get() > h, "hit not counted");
        assert!(m.cache_hit_mem_bytes.get() >= hb + 10, "hit bytes not counted");

        let miss_id = "e".repeat(64);
        let mut dead = holes("/g", 10, cs);
        dead.chunks = vec![committed_chunk_info(0, &miss_id, 10, vec!["127.0.0.1:1".to_string()], "warm")];
        let fh2 = open(&fs, "/g", OpenFlags::ReadOnly);
        let dead = Arc::new(dead);
        fs.open_files.get_mut(&fh2).unwrap().locations = Some(dead);
        let (mi, fo) = (m.cache_miss.get(), m.failover_error.get());
        assert!(fs.read(fh2, 0, 10).await.is_err(), "dead replica must fail the read");
        assert!(m.cache_miss.get() > mi, "miss not counted");
        assert!(m.failover_error.get() > fo, "failed replica attempt not counted");
    }

    /// Hit bytes are what the read copied, not the chunk length. The counter
    /// is process-global, so the delta is bounded by the chunk length
    /// instead of asserted exactly.
    #[tokio::test]
    async fn cache_hit_bytes_counts_only_served_bytes_readahead() {
        let m = crate::metrics::fm();
        let fs = fs(false);
        let cs = fs.write_buffer.chunk_size() as u64;
        let ids = ["a".repeat(64), "b".repeat(64)];
        let mut l = holes("/f", 2 * cs, cs);
        for (i, id) in ids.iter().enumerate() {
            fs.readahead.insert_cached("n:1", id, Bytes::from(vec![3u8; cs as usize]));
            l.chunks.push(committed_chunk_info(i as u32, id, cs, vec!["n:1".to_string()], "warm"));
        }
        let fh = open(&fs, "/f", OpenFlags::ReadOnly);
        fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(l));

        // Inside one chunk, then across the boundary (both parts counted).
        for (offset, len) in [(4096, 100), (cs - 100, 200)] {
            let before = m.cache_hit_mem_bytes.get();
            assert_eq!(&fs.read(fh, offset, len).await.unwrap()[..], &vec![3u8; len as usize][..]);
            let delta = m.cache_hit_mem_bytes.get() - before;
            assert!(delta >= len as u64 && delta < cs, "read of {len} at {offset} counted {delta}");
        }
    }

    /// Same for the local-disk layer.
    #[tokio::test]
    async fn cache_hit_bytes_counts_only_served_bytes_disk() {
        let m = crate::metrics::fm();
        let mut fs = fs(false);
        let cs = fs.write_buffer.chunk_size() as u64;
        let data = vec![5u8; cs as usize];
        let id: String = dtfs_common::checksum::compute(&data).iter().map(|b| format!("{b:02x}")).collect();
        let tmp = tempfile::tempdir().unwrap();
        let lc = crate::local_cache::LocalChunkCache::new(tmp.path().to_path_buf(), 4 * cs, None)
            .await
            .unwrap();
        lc.put(&id, &data).await.unwrap();
        fs.set_local_cache(Arc::new(lc));
        let mut l = holes("/f", cs, cs);
        l.chunks = vec![committed_chunk_info(0, &id, cs, vec!["n:1".to_string()], "warm")];
        let fh = open(&fs, "/f", OpenFlags::ReadOnly);
        fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(l));

        let before = m.cache_hit_disk_bytes.get();
        assert_eq!(&fs.read(fh, 4096, 100).await.unwrap()[..], &[5u8; 100]);
        let delta = m.cache_hit_disk_bytes.get() - before;
        assert!(delta >= 100 && delta < cs, "read of 100 counted {delta}");
    }

    /// #159: the metadata cache counts a miss for an unknown or expired
    /// path and a hit for a fresh entry.
    #[test]
    fn metadata_cache_counts_hit_and_miss() {
        let m = crate::metrics::fm();
        let fs = fs(false);
        let (h, mi) = (m.meta_hit.get(), m.meta_miss.get());
        assert!(fs.get_cached_metadata("/never").is_none());
        assert!(m.meta_miss.get() > mi, "miss not counted");
        fs.cache_metadata("/m", Arc::new(holes("/m", 1, 4096)));
        assert!(fs.get_cached_metadata("/m").is_some());
        assert!(m.meta_hit.get() > h, "hit not counted");
    }

    /// #133: a commit merges a rewritten chunk into the handle and drops its
    /// overlay while read() is past its snapshot clone: the read must return
    /// the committed bytes, not the old chunk version.
    #[tokio::test]
    async fn read_returns_a_commit_that_retired_during_the_fetch() {
        let fs = fs(false);
        let cs = fs.write_buffer.chunk_size() as u64;
        let (old, new) = ("a".repeat(64), "b".repeat(64));
        fs.readahead.insert_cached("n:1", &old, Bytes::from(vec![1u8; 10]));
        fs.readahead.insert_cached("n:1", &new, Bytes::from(vec![2u8; 10]));
        let fh = open(&fs, "/f", OpenFlags::ReadOnly);
        fs.open_files.get_mut(&fh).unwrap().locations = Some(one_chunk(&old, cs));
        let runs = Arc::new(AtomicU64::new(0));
        *fs.read_race_hook.lock().unwrap() = Some(churn(one_chunk(&new, cs), 0, runs.clone()));
        assert_eq!(&fs.read(fh, 0, 10).await.unwrap()[..], &[2u8; 10], "stale chunk served");
        assert_eq!(runs.load(Ordering::Relaxed), 1);
        // Unchanged snapshot: served once, no retry.
        assert_eq!(&fs.read(fh, 0, 10).await.unwrap()[..], &[2u8; 10]);
        // Boundary: a snapshot that changes on every pass is retried at most
        // READ_SNAPSHOT_TRIES times, then the last pass is served.
        *fs.read_race_hook.lock().unwrap() = Some(churn(one_chunk(&new, cs), 10, runs.clone()));
        runs.store(0, Ordering::Relaxed);
        assert_eq!(&fs.read(fh, 0, 10).await.unwrap()[..], &[2u8; 10]);
        assert_eq!(runs.load(Ordering::Relaxed), READ_SNAPSHOT_TRIES as u64);
        fs.read_race_hook.lock().unwrap().take();
    }

    /// #124: every replica of the open-time snapshot fails and a re-fetch
    /// lists a live one: the read succeeds. A snapshot that already came
    /// from that re-fetch fails without fetching again.
    #[tokio::test]
    async fn read_refetches_locations_once_when_every_replica_fails() {
        let fs = fs(false);
        let cs = fs.write_buffer.chunk_size() as u64;
        let id = "c".repeat(64);
        fs.readahead.insert_cached("n:1", &id, Bytes::from(vec![7u8; 10]));
        let dead = {
            let mut l = holes("/f", 10, cs);
            l.chunks = vec![committed_chunk_info(0, &id, 10, vec!["127.0.0.1:1".to_string()], "warm")];
            l
        };
        let fh = open(&fs, "/f", OpenFlags::ReadOnly);
        fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(dead.clone()));
        let fetches = Arc::new(AtomicU64::new(0));
        let (n, live) = (fetches.clone(), (*one_chunk(&id, cs)).clone());
        *fs.locations_fetch_hook.lock().unwrap() = Some(Box::new(move |_| {
            n.fetch_add(1, Ordering::Relaxed);
            live.clone()
        }));
        assert_eq!(&fs.read(fh, 0, 10).await.unwrap()[..], &[7u8; 10], "no re-fetch after the replica failed");
        assert_eq!(fetches.load(Ordering::Relaxed), 1);

        // The re-fetch lists the dead replica again: fail, and the next read
        // on that confirmed snapshot does not fetch again.
        fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(dead.clone()));
        let n = fetches.clone();
        *fs.locations_fetch_hook.lock().unwrap() = Some(Box::new(move |_| {
            n.fetch_add(1, Ordering::Relaxed);
            dead.clone()
        }));
        let err = fs.read(fh, 0, 10).await.unwrap_err();
        assert!(format!("{err:#}").contains("127.0.0.1:1"), "{err:#}");
        assert_eq!(fetches.load(Ordering::Relaxed), 2, "one re-fetch per snapshot");
        assert!(fs.read(fh, 0, 10).await.is_err());
        assert_eq!(fetches.load(Ordering::Relaxed), 2, "confirmed snapshot re-fetched again");
    }

    /// #149: after chunk 0's fetch fails on node A, chunk 1 tries the next
    /// replica first; a failure older than FAILED_REPLICA_DEMOTE no longer
    /// demotes.
    #[tokio::test]
    async fn failed_read_replica_is_tried_last_for_the_next_chunk() {
        let fs = fs(false);
        let (a, b) = ("127.0.0.1:1".to_string(), "127.0.0.1:2".to_string());
        let chunk1 = committed_chunk_info(1, &"d".repeat(64), 10, vec![a.clone(), b.clone()], "warm");
        assert_eq!(fs.read_candidates(&chunk1), [a.clone(), b.clone()]);
        assert!(fs.fetch_chunk_from_candidates(&[a.clone()], &[], &"c".repeat(64), true, false).await.is_err());
        assert_eq!(fs.read_candidates(&chunk1), [b.clone(), a.clone()], "dead replica still first");
        let now = Instant::now();
        let order = vec![a.clone(), b.clone()];
        let at = |d: Duration| demote_failed(order.clone(), &fs.failed_replicas, now + d);
        assert_eq!(at(FAILED_REPLICA_DEMOTE - Duration::from_secs(1)), [b.clone(), a.clone()]);
        assert_eq!(at(FAILED_REPLICA_DEMOTE), [a.clone(), b.clone()], "boundary: expired");
    }

    /// #149 review: a per-chunk failure (NotFound: a cache replica tiering
    /// evicted; an integrity fault) does not demote the whole node; an
    /// unreachable node (Unavailable, DeadlineExceeded, connect) does.
    #[test]
    fn only_node_level_fetch_errors_demote_the_replica() {
        let st = |s: tonic::Status| anyhow::Error::new(s).context("error reading chunk stream");
        assert!(!fetch_error_demotes_node(&st(tonic::Status::not_found("chunk"))));
        let fault = anyhow::Error::new(dtfs_client::client::IntegrityFaultError {
            chunk_id: "c".into(),
            node: "n".into(),
            detail: "x".into(),
        });
        assert!(!fetch_error_demotes_node(&fault));
        assert!(!fetch_error_demotes_node(&st(tonic::Status::permission_denied("hmac"))));
        assert!(fetch_error_demotes_node(&st(tonic::Status::unavailable("restarting"))));
        assert!(fetch_error_demotes_node(&st(tonic::Status::deadline_exceeded("slow"))));
    }

    /// #134: a lapsed lease comes back as a FRESH grant (new id) while
    /// another client changed or re-created the file: the re-acquire fails
    /// and the handle keeps its old lease (nothing can commit). Unchanged
    /// file, or a re-issue of our own id, re-acquires as before.
    #[tokio::test]
    async fn reacquire_refuses_a_fresh_grant_on_a_changed_file() {
        let fs = fs(false);
        let cs = fs.write_buffer.chunk_size() as u64;
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        set_lease(&fs, fh, "h:1", "old");
        let grant = |id: &'static str| -> Box<dyn Fn() -> dtfs_proto::dtfs::manager::AcquireWriteLeaseResponse + Send> {
            Box::new(move || dtfs_proto::dtfs::manager::AcquireWriteLeaseResponse {
                granted: true,
                lease_id: id.to_string(),
                ..Default::default()
            })
        };
        let serve = |l: FileLocations| -> Box<dyn Fn(&str) -> FileLocations + Send> { Box::new(move |_| l.clone()) };
        let mine = (*one_chunk(&"a".repeat(64), cs)).clone();
        let mut appended = mine.clone();
        appended.chunks[0].chunk_id = "b".repeat(64);
        let mut recreated = mine.clone();
        recreated.created_at_ms = 7;
        // A local commit in flight may explain a new chunk id, not a new file.
        assert!(!file_changed_under_lease(&mine, &appended, Some(&[0]), false));
        assert!(file_changed_under_lease(&mine, &recreated, None, false));
        assert!(!file_changed_under_lease(&mine, &mine, Some(&[]), true));
        for (other, what) in [(appended, "another client rewrote chunk 0"), (recreated, "file re-created")] {
            fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(mine.clone()));
            *fs.lease_acquire_hook.lock().unwrap() = Some(grant("fresh"));
            *fs.locations_fetch_hook.lock().unwrap() = Some(serve(other.clone()));
            let err = fs.reacquire_write_lease(fh, "/f", Some("h:1")).await.expect_err(what);
            assert!(format!("{err:#}").contains("changed while the write lease was lost"), "{what}: {err:#}");
            assert_eq!(lease_id(&fs, fh).as_deref(), Some("old"), "{what}: fresh lease adopted");
            // A re-issue of our own id: the lease never lapsed, no check.
            *fs.lease_acquire_hook.lock().unwrap() = Some(grant("old"));
            fs.reacquire_write_lease(fh, "/f", Some("h:1")).await.expect("re-issue");
        }
        *fs.lease_acquire_hook.lock().unwrap() = Some(grant("fresh"));
        *fs.locations_fetch_hook.lock().unwrap() = Some(serve(mine.clone()));
        fs.reacquire_write_lease(fh, "/f", Some("h:1")).await.expect("unchanged file");
        assert_eq!(lease_id(&fs, fh).as_deref(), Some("fresh"));
    }

    /// #134 review: with a local commit in flight only ITS indices are
    /// skipped; a whole-file commit skips the chunk compare. With nothing in
    /// flight a shrink (missing index, smaller size) is a change too.
    #[test]
    fn changed_under_lease_skips_only_in_flight_indices() {
        let cs = 4u64;
        let mut snap = holes("/f", 2 * cs, cs);
        snap.chunks = (0..2).map(|i| committed_chunk_info(i, &format!("{i}").repeat(64), cs, vec!["n:1".into()], "warm")).collect();
        let mut other_at_1 = snap.clone();
        other_at_1.chunks[1].chunk_id = "b".repeat(64);
        let mut ours_at_0 = snap.clone();
        ours_at_0.chunks[0].chunk_id = "a".repeat(64);
        assert!(file_changed_under_lease(&snap, &other_at_1, Some(&[0]), false), "index 1 not in flight");
        assert!(!file_changed_under_lease(&snap, &ours_at_0, Some(&[0]), false), "own in-flight index");
        assert!(!file_changed_under_lease(&snap, &other_at_1, None, false), "whole-file commit in flight");
        let mut shrunk = snap.clone();
        shrunk.chunks.pop();
        shrunk.total_size = cs;
        assert!(file_changed_under_lease(&snap, &shrunk, Some(&[]), true), "shrink");
        assert!(!file_changed_under_lease(&snap, &shrunk, Some(&[1]), false), "shrink under an in-flight commit");
        let mut resized = snap.clone();
        resized.total_size = 2 * cs - 1;
        assert!(file_changed_under_lease(&snap, &resized, Some(&[]), true), "boundary: size off by one");
        assert!(!file_changed_under_lease(&snap, &snap, Some(&[]), true));
    }

    /// #124: a read-only handle reading at its snapshot's EOF re-fetches
    /// (the file grew on another client) at most once per
    /// EOF_REFRESH_INTERVAL; not while a local writer of the path is open.
    #[tokio::test]
    async fn reader_at_eof_refetches_a_growing_file_rate_limited() {
        let fs = fs(false);
        let cs = fs.write_buffer.chunk_size() as u64;
        let fetches = Arc::new(AtomicU64::new(0));
        let n = fetches.clone();
        *fs.locations_fetch_hook.lock().unwrap() = Some(Box::new(move |_| {
            n.fetch_add(1, Ordering::Relaxed);
            holes("/f", 2 * cs, cs)
        }));
        let fh = open(&fs, "/f", OpenFlags::ReadOnly);
        fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(holes("/f", cs, cs)));
        let got = fs.read(fh, cs, 4).await.unwrap();
        assert_eq!(got.len(), 4, "grown region (a hole) served, not EOF");
        let before = fetches.load(Ordering::Relaxed);
        assert!(before >= 1);
        assert!(fs.read(fh, 2 * cs, 4).await.unwrap().is_empty());
        assert_eq!(fetches.load(Ordering::Relaxed), before, "boundary: within the interval, no fetch");
        let w = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.open_files.get_mut(&w).unwrap().locations = Some(Arc::new(holes("/f", cs, cs)));
        fs.open_files.get_mut(&fh).unwrap().eof_refetch_at = None;
        assert!(fs.read(w, 2 * cs, 4).await.unwrap().is_empty());
        assert!(fs.read(fh, 2 * cs, 4).await.unwrap().is_empty());
        assert_eq!(fetches.load(Ordering::Relaxed), before, "local writer open: no EOF refresh");
    }

    #[test]
    fn eof_refresh_is_due_once_per_interval() {
        let t = Instant::now();
        assert!(eof_refresh_due(None, t));
        assert!(!eof_refresh_due(Some(t), t + EOF_REFRESH_INTERVAL - Duration::from_millis(1)));
        assert!(eof_refresh_due(Some(t), t + EOF_REFRESH_INTERVAL), "boundary");
    }

    /// #135: stat (lookup, link, logical_size) asks the manager for
    /// attributes only; a handle refetch still gets the chunk list.
    #[tokio::test]
    async fn stat_paths_fetch_attributes_only() {
        let fs = fs(false);
        *fs.locations_fetch_hook.lock().unwrap() = Some(Box::new(|_| holes("/f", 10, 4)));
        assert_eq!(fs.lookup("/f").await.unwrap().size, 10);
        assert_eq!(fs.attr_only_fetches.load(Ordering::Relaxed), 1, "lookup");
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        assert_eq!(fs.logical_size(fh).await.unwrap(), 10);
        assert_eq!(fs.attr_only_fetches.load(Ordering::Relaxed), 2, "logical_size");
        fs.fetch_file_locations("/f").await.unwrap();
        assert_eq!(fs.attr_only_fetches.load(Ordering::Relaxed), 2, "full fetch keeps chunks");
    }

    /// A commit that retires while lookup() fetches: the reply predates it
    /// and its bytes left the overlay, so only the buffer end read before the
    /// fetch (stale handle) or the handle's merged snapshot still has them.
    #[tokio::test]
    async fn lookup_counts_a_commit_that_retires_during_its_fetch() {
        for stale in [false, true] {
            let fs = Arc::new(fs(true));
            let cs = fs.write_buffer.chunk_size() as u64;
            let fh = open_sized(&fs, "/f", OpenFlags::ReadWrite, Some(0));
            let retire = std::sync::Mutex::new(Some(retiring_batch(&fs, cs)));
            let f2 = fs.clone();
            *fs.locations_fetch_hook.lock().unwrap() = Some(Box::new(move |_| {
                retire.lock().unwrap().take().unwrap()(&f2);
                if stale {
                    set_snapshot(&f2, fh, None);
                }
                holes("/f", 0, cs)
            }));
            assert_eq!(fs.lookup("/f").await.unwrap().size, 4 * cs, "stale handle={stale}");
        }
    }

    /// A writer's own end of file wins over an older manager size, from the
    /// cache or a fetch that a truncate overlapped; without a writer (none, or
    /// a reader with another snapshot) the manager's size stands.
    #[tokio::test]
    async fn lookup_reports_the_writers_size_after_a_shrink() {
        let fs = fs(false);
        *fs.locations_fetch_hook.lock().unwrap() = Some(Box::new(|_| holes("/f", 100, 4)));
        let w = open_sized(&fs, "/f", OpenFlags::ReadWrite, Some(10));
        assert_eq!(fs.lookup("/f").await.unwrap().size, 10, "fetched");
        assert_eq!(fs.lookup("/f").await.unwrap().size, 10, "cached");
        assert_eq!(fs.attr_only_fetches.load(Ordering::Relaxed), 1, "second one was cached");
        fs.write_buffer.write("/f", 10, &[1; 5]);
        assert_eq!(fs.lookup("/f").await.unwrap().size, 15, "buffered bytes on top");
        fs.write_buffer.remove("/f");
        fs.open_files.remove(&w);
        open_sized(&fs, "/f", OpenFlags::ReadOnly, Some(7));
        assert_eq!(fs.lookup("/f").await.unwrap().size, 100, "a reader's snapshot is no writer's EOF");
    }

    /// Another client can take the file once an idle writer's lease ran out.
    #[tokio::test]
    async fn a_writer_without_a_lease_does_not_hide_the_managers_size() {
        let fs = fs(false);
        let w = open_sized(&fs, "/f", OpenFlags::ReadWrite, Some(100));
        *fs.locations_fetch_hook.lock().unwrap() = Some(Box::new(|_| holes("/f", 200, 4)));
        let lease_until = |at| fs.open_files.get_mut(&w).unwrap().lease_deadline = Some(at);
        lease_until(Instant::now() + AGE);
        assert_eq!(fs.lookup("/f").await.unwrap().size, 100, "lease held: nobody else wrote");
        lease_until(Instant::now());
        assert_eq!(fs.lookup("/f").await.unwrap().size, 200, "another client's append is hidden");
        assert_eq!(fs.writer_eof("/f"), None, "readdirplus withholds the attributes");
    }

    /// The reply of a SetFileSize that the manager applied is lost (here: no
    /// manager answers at all), so the size is the manager's to tell.
    #[tokio::test]
    async fn a_size_change_with_unknown_outcome_drops_the_writers_size() {
        for truncate in [false, true] {
            let fs = fs(false);
            let cs = fs.write_buffer.chunk_size() as u64;
            *fs.locations_fetch_hook.lock().unwrap() = Some(Box::new(move |_| holes("/f", 1000, cs)));
            let w = open_sized(&fs, "/f", OpenFlags::ReadWrite, Some(1000));
            assert_eq!(fs.lookup("/f").await.unwrap().size, 1000, "cached now");
            let res = if truncate { fs.truncate("/f", Some(w), 0).await } else { fs.set_size(w, 0).await };
            assert!(format!("{:#}", res.unwrap_err()).contains("set_file_size: no managers configured"));
            *fs.locations_fetch_hook.lock().unwrap() = Some(Box::new(move |_| holes("/f", 0, cs)));
            assert_eq!(fs.lookup("/f").await.unwrap().size, 0, "size before the change, truncate={truncate}");
        }
    }

    /// Nothing was applied: the snapshot stays, a re-acquired lease is still
    /// checked against it (#134).
    #[test]
    fn a_refused_size_change_keeps_the_snapshot() {
        let fs = fs(false);
        open_sized(&fs, "/f", OpenFlags::ReadWrite, Some(1000));
        fs.stale_if_maybe_applied("/f", &anyhow::anyhow!("SetFileSize failed: SetFileSize: '/f' not found"));
        assert_eq!(fs.writer_eof("/f"), Some(1000));
    }

    /// Every way a listed name gets another size with no writable handle left
    /// on it. Recorded whatever the manager answered: an error can hide an
    /// applied request (here none is applied, there is no manager).
    #[tokio::test]
    async fn written_since_has_names_truncated_created_linked_or_renamed() {
        let fs = fs(false);
        let cs = fs.write_buffer.chunk_size() as u64;
        *fs.locations_fetch_hook.lock().unwrap() = Some(Box::new(move |_| holes("", 100, cs)));
        let before = Instant::now();
        let has = |p: &str| fs.written_since(before).unwrap().contains(p);
        assert!(fs.truncate("/t", None, 0).await.is_err());
        assert!(has("/t"), "truncate");
        assert!(fs.create_entry("/c").await.is_err());
        assert!(has("/c"), "create, mknod");
        assert!(fs.link("/src", "/l").await.is_err());
        assert!(has("/l"), "link");
        let w = open_sized(&fs, "/d/x", OpenFlags::ReadWrite, Some(100));
        fs.release(w).await.unwrap();
        let closed = Instant::now();
        assert!(fs.rename("/d", "/e").await.is_err());
        assert!(has("/e"), "rename onto the name");
        assert!(has("/e/x"), "file closed below a directory renamed since");
        assert!(!has("/src"), "a link leaves its source alone");
        let later = fs.written_since(closed).unwrap();
        assert!(later.contains("/e") && !later.contains("/e/x"), "a listing taken after the close has its size");
    }

    /// Only paths kept long enough for a trusted listing to ask for them.
    #[test]
    fn sweep_drops_recent_writes_no_trusted_listing_can_need() {
        let fs = fs(false);
        let now = Instant::now();
        fs.recent_writes.insert("/new".to_string(), now);
        fs.recent_writes.insert("/old".to_string(), now - RECENT_WRITES_KEEP);
        fs.sweep_expired_metadata_cache();
        let kept: Vec<_> = fs.recent_writes.iter().map(|e| e.key().clone()).collect();
        assert_eq!(kept, ["/new"]);
    }

    #[test]
    fn in_flight_chunks_unions_and_whole_file_is_none() {
        let t = CommitTracker::default();
        assert_eq!(t.in_flight_chunks("/f"), Some(vec![]));
        let _a = t.begin_chunks("/f", Some(vec![0, 2]));
        let _b = t.begin_chunks("/f", Some(vec![2, 5]));
        assert_eq!(t.in_flight_chunks("/f"), Some(vec![0, 2, 5]));
        assert_eq!(t.in_flight_chunks("/g"), Some(vec![]));
        let _c = t.begin("/f");
        assert_eq!(t.in_flight_chunks("/f"), None);
    }

    /// #134 review: our own commit of chunk 0 in flight explains a new id at
    /// 0 (re-acquire OK), not another client's new id at 1 (refused).
    #[tokio::test]
    async fn reacquire_with_own_commit_in_flight_compares_other_indices() {
        let fs = fs(false);
        let cs = fs.write_buffer.chunk_size() as u64;
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        let mut mine = holes("/f", 2 * cs, cs);
        mine.chunks = (0..2).map(|i| committed_chunk_info(i, &format!("{i}").repeat(64), cs, vec!["n:1".into()], "warm")).collect();
        let grant = || dtfs_proto::dtfs::manager::AcquireWriteLeaseResponse {
            granted: true,
            lease_id: "fresh".to_string(),
            ..Default::default()
        };
        let _own = fs.commit_tracker.begin_chunks("/f", Some(vec![0]));
        for (idx, refused) in [(0usize, false), (1, true)] {
            set_lease(&fs, fh, "h:1", "old");
            fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(mine.clone()));
            let mut fresh = mine.clone();
            fresh.chunks[idx].chunk_id = "e".repeat(64);
            *fs.lease_acquire_hook.lock().unwrap() = Some(Box::new(grant));
            *fs.locations_fetch_hook.lock().unwrap() = Some(Box::new(move |_| fresh.clone()));
            let res = fs.reacquire_write_lease(fh, "/f", Some("h:1")).await;
            assert_eq!(res.is_err(), refused, "new id at {idx}: {res:?}");
        }
    }

    /// FUSE-2: fallocate's size floor counts in-flight bytes, also when the
    /// batch retires during the manager fetch; else the manager size wins.
    #[tokio::test]
    async fn fallocate_size_floor_counts_in_flight_bytes() {
        let fs = fs(true);
        let cs = fs.write_buffer.chunk_size() as u64;
        let _fh = open(&fs, "/f", OpenFlags::ReadWrite);
        let hook = retiring_batch(&fs, cs);
        let floor = fs.size_floor("/f", async { Ok::<u64, anyhow::Error>(0) }).await.unwrap();
        assert_eq!(floor, 4 * cs, "in-flight batch not counted");
        let fsr = &fs;
        let floor = fs.size_floor("/f", async move { hook(fsr); Ok::<u64, anyhow::Error>(0) }).await.unwrap();
        assert_eq!(floor, 4 * cs, "batch retired during the fetch");
        let _g = open(&fs, "/g", OpenFlags::ReadWrite);
        assert_eq!(fs.size_floor("/g", async { Ok::<u64, anyhow::Error>(100) }).await.unwrap(), 100);
    }

    /// The config bound must stay at half the write lease (renewed only by
    /// write() and commits, not by the timer's wait).
    #[test]
    fn async_commit_secs_bound_is_half_the_write_lease() {
        let mut w = dtfs_common::config::FuseWriteConfig::default();
        w.async_commit = true;
        w.async_commit_secs = WRITE_LEASE_MS / 2000;
        assert!(w.validate().is_ok());
        w.async_commit_secs += 1;
        assert!(w.validate().is_err());
    }

    #[test]
    fn rename_lock_paths_sorted_unique_writers_only() {
        let w = OpenFlags::ReadWrite;
        let open = vec![
            ("/e/z".to_string(), w),
            ("/d/y".to_string(), w),
            ("/d/x".to_string(), w),
            ("/d/x".to_string(), w),
            ("/d/r".to_string(), OpenFlags::ReadOnly),
            ("/dd".to_string(), w),
            ("/e".to_string(), OpenFlags::ReadOnly),
        ];
        assert_eq!(rename_lock_paths(&open, "/d", "/e"), ["/d", "/d/x", "/d/y", "/e/z"]);
        assert_eq!(rename_lock_paths(&[], "/a", "/b"), ["/a"]);
    }

    #[tokio::test]
    async fn async_rename_does_not_wait_on_unrelated_or_reader_only_paths() {
        let fs = fs(true);
        open(&fs, "/c", OpenFlags::ReadWrite);
        open(&fs, "/b", OpenFlags::ReadOnly);
        open(&fs, "/ab", OpenFlags::ReadWrite);
        let gc = fs.path_guard("/c").await;
        let gb = fs.path_guard("/b").await;
        let gab = fs.path_guard("/ab").await;
        let r = tokio::time::timeout(Duration::from_secs(5), fs.rename("/a", "/b")).await;
        assert!(r.expect("must not wait").is_err(), "no managers: the rename RPC fails");
        fs.drop_path_guard("/c", gc);
        fs.drop_path_guard("/b", gb);
        fs.drop_path_guard("/ab", gab);
    }

    /// A later timer retry that succeeds clears the sticky error: the bytes
    /// it reported are committed now.
    #[tokio::test]
    async fn successful_timer_retry_clears_the_sticky_error() {
        let fs = fs(true);
        let a = open(&fs, "/f", OpenFlags::ReadWrite);
        let b = open(&fs, "/f", OpenFlags::WriteOnly);
        fs.record_aged_commit("/f", Err(anyhow::anyhow!("put failed")));
        assert!(fs.open_files.get(&a).unwrap().write_error.is_some());
        fs.record_aged_commit("/f", Ok(()));
        assert!(fs.open_files.get(&a).unwrap().write_error.is_none(), "retry succeeded");
        assert!(fs.open_files.get(&b).unwrap().write_error.is_none());
        fs.fsync(a).await.expect("nothing pending after a successful retry");
    }

    #[derive(Clone, Default)]
    struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for Logs {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Ghost unlink of a never-committed file follows release's own commit
    /// result only, not a stale background error the commit already fixed.
    #[tokio::test]
    async fn release_ghost_unlink_ignores_a_pending_background_error() {
        let logs = Logs::default();
        let w = logs.clone();
        let sub = tracing_subscriber::fmt().with_writer(move || w.clone()).with_ansi(false).finish();
        let _g = tracing::subscriber::set_default(sub);
        let ghost = "unlinking ghost entry";
        for (buffered, pending, expect_unlink) in [(false, true, false), (true, false, true)] {
            logs.0.lock().unwrap().clear();
            let fs = fs(true);
            let fh = open(&fs, "/g", OpenFlags::ReadWrite);
            fs.open_files.get_mut(&fh).unwrap().committed_any = false;
            if pending {
                fs.open_files.get_mut(&fh).unwrap().write_error = Some("old timer failure".into());
            }
            if buffered {
                fs.write_buffer.write("/g", 0, b"new");
            }
            // A pending error the successful commit superseded is cleared (FUSE-4).
            assert_eq!(fs.release(fh).await.is_err(), buffered, "only the failed commit is reported");
            let out = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
            assert_eq!(out.contains(ghost), expect_unlink, "buffered={buffered}: {out}");
        }
    }

    /// R3-2: a reopen of the same owner inserted while release()'s
    /// release_write_lease RPC ran (the manager keeps one lease id per owner,
    /// so that release deleted the reopen's lease too). release() must
    /// re-acquire for it; with no such reopen it must not.
    #[tokio::test]
    async fn release_reacquires_for_a_reopen_that_raced_the_lease_release() {
        let logs = Logs::default();
        let w = logs.clone();
        let sub = tracing_subscriber::fmt().with_writer(move || w.clone()).with_ansi(false).finish();
        let _g = tracing::subscriber::set_default(sub);
        let msg = "re-acquiring the released lease";
        for raced in [false, true] {
            logs.0.lock().unwrap().clear();
            let fs = fs(true);
            let fh = open(&fs, "/f", OpenFlags::ReadWrite);
            set_lease(&fs, fh, "h:1", "L1");
            if raced {
                *fs.release_race_hook.lock().unwrap() = Some(Box::new(|fs: &DtfsFilesystem| {
                    let re = open(fs, "/f", OpenFlags::WriteOnly);
                    set_lease(fs, re, "h:1", "L1");
                }));
            }
            fs.release(fh).await.expect("nothing buffered");
            let out = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
            assert_eq!(out.contains(msg), raced, "raced={raced}: {out}");
        }
    }

    /// Only the client's lease-conflict rejection triggers the commit's
    /// re-acquire + retry; an ack-floor rejection or a transport error never.
    #[test]
    fn lease_conflict_is_classified_from_the_client_error() {
        let lost = anyhow::anyhow!("commit_chunk_locations rejected: write lease no longer held (x)");
        assert!(is_lease_conflict(&lost.context("commit_chunk_locations failed for /f")));
        assert!(!is_lease_conflict(&anyhow::anyhow!("commit_chunk_locations rejected: manager declined the commit")));
        assert!(!is_lease_conflict(&anyhow::anyhow!("commit_chunk_locations: no managers configured")));
    }

    #[tokio::test]
    async fn async_release_still_commits_the_partial_tail() {
        let fs = fs(true);
        let fh = open(&fs, "/f", OpenFlags::ReadWrite);
        fs.write_buffer.write("/f", 0, &[7; 100]);
        let err = fs.release(fh).await.unwrap_err();
        assert!(format!("{err:#}").contains("allocate_chunks failed for /f"), "{err:#}");
        assert!(!fs.open_files.contains_key(&fh));
    }

    /// Dev-cluster repro: knfsd's close drained the buffer (flush_all) and a
    /// reader that opened the file before the upload finished saw size 0 /
    /// EOF. A manager that accepts but never answers keeps the commit in
    /// flight; the drained bytes must stay visible to lookup() and read().
    #[tokio::test]
    async fn drained_bytes_stay_visible_while_the_commit_is_in_flight() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let hole = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((s, _)) = l.accept().await {
                held.push(s);
            }
        });
        let client = DtfsClient::new();
        client.connect(&addr).await.expect("black-hole manager accepts");
        for async_on in [false, true] {
            let mut cfg: FuseConfig =
                toml::from_str(include_str!("../../../deploy/examples/fuse.toml")).unwrap();
            cfg.write.async_commit = async_on;
            let fs = Arc::new(DtfsFilesystem::new(client.clone(), cfg.location.clone(), cfg));
            let cs = fs.write_buffer.chunk_size() as u64;
            let w = open(&fs, "/v", OpenFlags::ReadWrite);
            let r = open(&fs, "/v", OpenFlags::ReadOnly);
            for fh in [w, r] {
                fs.open_files.get_mut(&fh).unwrap().locations = Some(Arc::new(holes("/v", 0, cs)));
            }
            fs.cache_metadata("/v", Arc::new(holes("/v", 0, cs)));
            fs.write_buffer.write("/v", 0, b"visible");
            let f2 = fs.clone();
            let commit = tokio::spawn(async move { f2.flush(w).await });
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert!(!commit.is_finished(), "the commit must still be in flight");
            assert_eq!(fs.write_buffer.dirty_bytes("/v"), 0, "drained by flush_all");
            assert_eq!(fs.lookup("/v").await.unwrap().size, 7, "async={async_on}");
            assert_eq!(&fs.read(r, 0, 100).await.unwrap()[..], b"visible", "async={async_on}");
            commit.abort();
            let _ = commit.await;
            assert_eq!(fs.lookup("/v").await.unwrap().size, 0, "overlay ends with the commit");
        }
        hole.abort();
    }
}

#[cfg(test)]
mod fuse_1_owner_prefetch_cancel_tests {
    use super::cancel_owner_prefetch;
    use crate::readahead::wi_05_prefetch_cap_tests::{queued_engine, scan_locs};

    /// The Owner arm cancels the queued prefetch keyed under the first
    /// candidate; with no candidates it does nothing.
    #[tokio::test]
    async fn owner_cancels_prefetch_under_first_candidate() {
        let (engine, _slot) = queued_engine();
        engine.on_chunk_read("/f0", 0, 100, &scan_locs(0, 100));
        tokio::task::yield_now().await;
        let cands = vec!["127.0.0.1:1".to_string(), "other:2".to_string()];
        assert!(engine.is_pending("127.0.0.1:1", "f0c1"));
        assert!(cancel_owner_prefetch(&engine, &cands, "f0c1"));
        assert!(!engine.is_pending("127.0.0.1:1", "f0c1"));
        assert!(engine.is_pending("127.0.0.1:1", "f0c2"), "other chunks untouched");
        assert!(!cancel_owner_prefetch(&engine, &cands, "f0c1"), "already cancelled");
        assert!(!cancel_owner_prefetch(&engine, &[], "f0c2"), "no candidates: nothing");
        assert!(engine.is_pending("127.0.0.1:1", "f0c2"));
    }
}

#[cfg(test)]
mod fuse_2_forward_transition_tests {
    use super::forward_transition;

    #[test]
    fn counts_first_read_and_forward_only() {
        assert!(forward_transition(None, 0), "first read of a handle");
        assert!(forward_transition(Some(3), 4), "forward");
        assert!(forward_transition(Some(3), 9), "forward skip");
    }

    #[test]
    fn back_flip_and_same_index_are_not_counted() {
        assert!(!forward_transition(Some(4), 3), "N+1 then N (boundary race)");
        assert!(!forward_transition(Some(3), 3), "same index");
        assert!(!forward_transition(Some(u32::MAX), 0));
    }
}
