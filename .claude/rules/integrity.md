---
paths:
  - "crates/dtfs-data/**"
  - "crates/dtfs-manager/src/scheduler.rs"
  - "crates/dtfs-manager/src/scheduler/**"
  - "crates/dtfs-raft/**"
---

# Data-integrity checklist (CLAUDE.md § A.3.3 / § A.6)

Check every item that applies to the path you touch. Narrative and bug
history: `docs/src/internals/invariants.md` § A.6 and the archived rule
text there.

## Bytes on disk

1. BLAKE3 via `IncrementalHasher`; final hash lands in `ChunkMeta.checksum`.
2. `.dat`: write `tmp/<uuid>.dat.tmp`, `sync_all()`, atomic rename to
   `chunks/<aa>/<bb>/<id>.dat`.
3. `.meta`: only via `write_meta_atomic` (tmp, `sync_all`, rename, dir
   fsync). Never `File::create` at the final path. An unparseable `.meta`
   is treated as missing. The put commit alone uses
   `write_meta_atomic_no_dir_sync` and fsyncs the chunk dir ONCE after
   both the `.dat` and `.meta` renames, before the ack (3 syncs per new
   chunk, no put WAL; a commit that creates its `<aa>/<bb>` bucket also
   fsyncs each parent that gained a directory). A crash before that fsync leaves a subset of the
   renames: a `.dat` without `.meta` is rebuilt on read/scrub from the id
   (quarantined on mismatch); a `.meta` without `.dat` is inert (nothing
   treats a `.meta` alone as a copy: listing, counters, reads and
   replication key on the `.dat`).
4. Counters (`bytes_stored`, `chunk_count`) update only after `.meta` is
   durable, and only for a genuinely new chunk: no `.dat` before the
   rename (the startup rescan counts `.dat` files, `.meta` or not).
5. Any put error removes the tmp; an error AFTER the `.dat` rename removes
   `.dat` and `.meta` (`cleanup_after_failed_commit`), except a `.dat`
   that existed before the rename (kept). The put writes no WAL;
   `<id>.put.wal.json` files of older builds are still replayed at boot
   (rebuild a missing/torn `.meta` from a `.dat` that hashes to its id,
   roll back only a mismatch, remove a `.meta` whose `.dat` is missing,
   no-op for a complete chunk). Commit stamps the `.dat` mtime
   to commit time (the `if_mtime_le_ms` delete guard reads it).
   Put, delete, quarantine and every `.meta` repair (read and scrub) of
   the same id serialize on the 256-way striped chunk lock, so scrub never
   repairs mid-commit; scrub skips a chunk only for a delete WAL
   (`.delete.wal.json`, legacy `.wal.json`).
   The PutChunk commit and the DeleteChunk unlink run in a spawned task
   (`server::detached`): a cancelled RPC cannot stop them midway. A panic
   in the put commit task removes only the tmp (`detached_commit`).

## Replica lifecycle

6. Migration marks Done only after `VerifyChunk` on the target (disk-targeted
   via the landed disk id). The two removal guards count differently (do not
   change either without a mixed-version plan):
   `RemoveCorruptChunkReplicas` counts ROWS, live or not: when every row of a
   (file, chunk_index) is a corrupt match it keeps them all (Success + audit),
   otherwise it drops the corrupt rows even if every survivor is dead.
   `RemoveChunkLocation` (`apply_remove_chunk_location`) counts LIVE rows
   (node not Down/Failed, disk not Failed/Removed): removing a live row with
   no other live row of the index is refused (Error); a dead row is always
   removable, even the last one. Every
   de-location goes through `scheduler::delocate_replica`: Raft
   `RemoveChunkLocation` FIRST, byte delete AFTER; a failed OR
   state-machine-refused Raft remove (`raft_write_checked` /
   `client_response_ok`, the one Raft-response checker) issues no byte
   delete; a failed byte delete is never rolled back (the orphan reaper
   reclaims it). After the remove it re-reads the state and skips the byte
   delete while any file still has a row with that hash on the same
   (node, disk) (content-addressed sharing), and the delete carries
   `if_mtime_le_ms` taken before that re-read (a concurrent same-hash put
   stamps a newer mtime at commit; known limit: manager vs data-node clock
   skew). Registration of a finished copy uses the disk id the
   target reported (`ReplicateChunkResponse.disk_id`) and sends only the
   new row (apply is a union for lease-less writes). Data disk ids persist
   in `.dtfs-disk-id`.
7. Scrub hashes `.dat` vs `checksum`; on a `.meta` mismatch it re-hashes vs the
   chunk id and repairs `.meta` (only an id mismatch is corruption;
   `verify_on_read` also compares to the id and rebuilds a missing or
   unreadable `.meta` from a `.dat` that hashes to its id, no fault). Quarantine runs per bucket under
   the chunk lock after a fresh re-hash (`confirm_and_quarantine`). Missing/unparseable `.meta` is first
   repaired from the `.dat` when the re-hash matches the id; only a
   digest mismatch or unreadable `.dat` quarantines, by RENAMING to
   `.dtfs/quarantine/<id>.dat.bad`, never `remove_file`.
8. Unlink removes `FileMetadata` first and does NOT fan out deletes; the
   orphan reaper reclaims bytes, passing the listed `.dat` mtime as
   `DeleteChunkRequest.if_mtime_le_ms` (data node skips a newer, re-uploaded copy). The reaper re-reads the node view after
   `ListChunks` and never de-locates a chunk recorded under another disk
   of the same node. Orphan/de-located reap grace is measured on the on-disk `.dat` mtime; the unrecorded verdict is
   node-wide (no row names the node on any disk), the delete carries the
   reported disk id; unknown mtime defers the reap. Unrecorded is not
   enough to delete: a chunk any file references goes only when a row for
   the hash on another node passes `survivor_replica_tier`, the machine at
   that node's address gives that node's hostname (`answering_address`,
   `GetDiskStatus`: else the swept machine could vouch for its own copy),
   that copy answers `VerifyChunk`, and the row, that node and the swept
   node still qualify when re-read after the verify (`other_copy_verified`).
   Everything else keeps it: counted per node as `kept_referenced`, one
   warn and one `orphan.kept_referenced` audit entry per node and sweep.
   At most `VERIFY_BYTES_PER_NODE` (64 GiB) are verified per swept node and
   sweep, the rest stays a candidate for the next one. The anchor is not
   considered: a verified copy outside the anchor DC is enough to delete an
   unrecorded one inside it (no row is removed; anchor-lag copies it back).
   Not swept at all, in-state-missing check included (checked before and
   after the listing): Down/Failed nodes, every entry that shares a disk
   uuid with another data node entry (`sweep_address`), and every address
   where the machine does not give the entry's hostname
   (`answering_address`). Not covered: metadata restored from
   an older backup (chunks it does not know are unreferenced). Grace floors:
   config `orphan_grace_secs` >= 6 h, one-shot manual reap
   (`POST /api/v1/scrub/orphans`) >= `MANUAL_ORPHAN_GRACE_FLOOR_SECS`
   (1 h); timer and manual share one single-flight token, and a dry run
   issues no delete and changes no file, row or node (audit entries are
   still written). The reaper is the only loop that
   deletes bytes with no Raft write in front, so leadership alone does not
   authorise it: at sweep start, per node and before each delete
   `orphan_delete_refusal` also needs a quorum acknowledgement
   (`last_quorum_acked`) at most `MAX_QUORUM_ACK_AGE` (60 s) old. Keep that
   bound far below the grace floors: the mtime grace is what protects files
   a newer leader committed inside it. Every leader check that authorises
   work goes through `leader_gate_open` (closed once `running_state` is an
   error); the `is_leader` flag in `/api/v1/nodes` is display only.
9. Rename is one Raft command; chunk_id bindings unchanged.
10. Reads fall back replica by replica; fail only after all candidates.
    On one node, GetChunk/ReplicateChunk try every local copy; there only a
    confirmed digest mismatch quarantines (disk-keyed report, no node-wide
    IntegrityFault), a read error skips the copy (INTERNAL if no copy
    serves). Same when no disk has a readable `.meta`.

## Replica classes (Bug AV)

- `mandatory_replicas.<tier>`: only `check_under_replicated` maintains
  them, counting only LIVE replicas (`live_replica_tier`).
- `cache_replicas.<tier>.{min,max}`: only the tiering engine creates them,
  plus fill on read via `CommitCacheFill` (validated in
  `metadata/cache_fill.rs`: cache tier only, reader's DC, survivor disk,
  below cache max); the under-replication scheduler never backfills them. Pre-cache copies
  (`precache.rs`, driven by `TieringEngine::run_precache`) are cache replicas
  made via `schedule_replications`; pre-cache never removes them, only the
  idle demote does (skipping protected ones; `flush_cache` overrides),
  retention demotion (`tiering/evict.rs`, skips protected and pins) and
  capacity eviction (`tiering/evict.rs`: cursor-protected only in its second
  pass, pins never).
- `register_replica_location` adds the new row to every file that references
  the hash, so a copy can count as mandatory in another volume that shares the
  chunk (pre-existing for all cache promotions).
- Write ack floor counts only distinct (node_id, disk_id) replicas on RF>0
  tiers; allocation fills it across maintained tiers; the only lowering is
  the capacity clamp (healthy maintained nodes, same eligibility rule as the
  fill, never 0, warn + audit `write_safety.floor_clamped`).
- A survivor that authorises dropping another replica must pass
  `survivor_replica_tier` (live, node not Maintenance/Quarantined, no
  quarantine record); `apply_remove_chunk_location` refuses to remove the last live replica
  (live rows; `RemoveCorruptChunkReplicas` counts rows instead, see item 6).
- Every promote/demote/flush checks the anchor against the destination
  (`would_violate_anchor_for`, `demote_preserves_anchor`, `enforce_anchor` on
  apply). Anchor DC compares case-insensitively.
- Anchor-pending (FUSE write.anchor_sync=false, writer outside the anchor
  DC): acked on the unchanged ack floor without an anchor copy;
  check_anchor_lag repairs it. Until the anchor copy is live, every removal
  path refuses (goal_met / demote_preserves_anchor / enforce_anchor),
  including dead or stale rows.
- Presence and removal keyed by `(node_id, disk_id)`; removals carry the
  disk id. The orphan reaper is disk-keyed: it never removes a row
  recorded under a different disk of the same node.

## RPC auth

- Data plane (`shared_secret` set): every RPC incl. `RecordCacheHit`
  needs `x-dtfs-rpc-ts` + `x-dtfs-rpc-mac` = HMAC-SHA256 over
  `dtfs-data-rpc\nv1\n{method}\n{ts}\n{binding}\n` (bindings:
  chunk_id; ReplicateChunk `chunk_id|target_address`; DeleteChunk
  `chunk_id|disk_id|if_mtime_le_ms` via `data_rpc_delete_binding`, legacy
  chunk_id-only only while data-node `require_delete_binding=false`;
  PutChunk/ListChunks empty). Empty secret = legacy skip.
- Manager plane: mutating ManagerService RPCs incl. `Heartbeat` and
  `ReportChunkStatus` need the same shape over `dtfs-mgr-rpc`.
  `PushMetrics` binding = hex BLAKE3 of the payload as sent
  (`metrics::proxy_binding`, compressed bytes when gzip).
- Follower forwards: `forward_secret_ok` checks who, `forwardable()`
  allow-lists what; `write_via_leader` must read
  `ForwardWriteResponse.success`.

New code that creates or removes replicas names the class explicitly.
