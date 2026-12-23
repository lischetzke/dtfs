# Orphan-chunk cleanup runbook (Bug BC / BF-13)

Deleting a file (`unlink`/`rm` through FUSE, or the delete RPC) removes only its
metadata. DTFS deliberately has no immediate chunk delete: a content-identical
re-upload can land its bytes before its metadata commit, so an eager "nobody
references this chunk" check would race it. The orphan reaper below is therefore
the only thing that frees the space of deleted files, once each chunk's on-disk
`.dat` is older than `orphan_grace_secs`. Expect space to come back one to two
days after a bulk delete with the default cadence (Option C runs a reap now).
Until then the chunks of deleted files are still on disk: after each reaper
run the dashboard (Orphan reaper card) and `dtfs-cli scrub orphans-status`
show them as "waiting" (count and bytes) next to the past-grace candidates.
This is not the placement bucket "Dangling replica" (location rows of existing
files whose node or disk is gone).

`orphan_scrub` (Bug BC-7) reaps chunks that are on a data node's disk but
that no metadata row records on that node: chunks no file references, and
leftover copies of chunks that have another verified copy (see
[What the reaper keeps](#what-the-reaper-keeps)). Default cadence is conservative
(`orphan_interval_secs = 86400` = 1 d, `orphan_grace_secs = 86400` =
1 d more before reap). On a freshly-upgraded cluster you may have
weeks of accumulated orphans (in the lab: 24+ GB of 128 MB chunks
from prior test campaigns). Three paths to drain them; Option C needs
no config change or restart.

Every sweep (timer or manual) first waits up to 30 s for the leader to
apply everything that was in its Raft log when the sweep started; under
steady writes that is reached even though `last_applied` trails the
moving log tail. If it is not reached, or this manager is not the leader,
or no quorum acknowledged it as leader within the last 60 s, or its file
view is empty, the sweep is skipped with a warn log
(`orphan reap did not complete`) and the reason in
`GET /api/v1/scrub/orphans` `last_run.error`. All but the first condition
are checked again before every delete; a sweep stopped there reports
`aborted: <reason> after reaping N`.

## What the reaper keeps

**A chunk that files still use** but that no row records on this node is
deleted only when another node has a recorded copy that is live (node not
Down, Failed, Maintenance or Quarantined, disk not failed), that node answers
under its own hostname, and the copy just passed `VerifyChunk`. Otherwise it
stays, whatever its age, and is counted as `kept_referenced` (column KEPT in
`dtfs-cli scrub orphans-status`, "Kept" on the dashboard), with one warn line
and one `orphan.kept_referenced` audit entry per node and sweep. It is neither
a candidate nor waiting. A dry run judges by the rows alone and does not verify
copies. Usual causes:

- The node with the other copy is down, in maintenance or does not answer. The
  count falls again once it is back.
- Nearly all listed chunks are kept: the data node runs under a new hostname,
  see
  [A data node under a new hostname](../deployment/decommission-replace.md#a-data-node-under-a-new-hostname).

A sweep has at most 64 GiB of other copies verified per swept node, since each
one is read in full from the other node's disk. Leftovers beyond that stay
candidates (`candidates` is then larger than `reaped`) and go in the next
sweeps. To go on sooner, start a manual run (Option C) again.

**A whole node** is not swept, and its `error` in the run record says why:

| `error` | Meaning |
|---|---|
| `not swept: node is Down` / `Failed` | It is swept again once it sends heartbeats. |
| `not swept: <address> leads to data node "X"` | The machine on the entry's address runs under another hostname: the entry's own node is gone or was renamed. X is swept under its own entry. If the old machine is gone, remove its entry. |
| `not swept: GetDiskStatus from <address>: ...` | The node did not say who it is: unreachable, or a TLS or shared secret mismatch. |
| `not swept: shares disk uuid ... with data node X` | Two registry entries for the same disks. Neither is swept until one of them is gone; one warn line per pair and sweep names both. If the disks moved to a new hostname, give the node its old hostname back. If two real machines have a cloned disk, delete `<mount>/.dtfs-disk-uuid` on one of them and restart its `dtfs-data`; it writes a new one. |

The gauge `orphan_reap_nodes_not_swept` counts these nodes and failed listings.

**Not protected:** the reaper trusts the metadata. If the managers run on
metadata restored from an older backup, chunks written after that backup are
referenced by no file it knows and are deleted once they are past the grace.
See [Restoring an older backup](./backup-recovery.md#restoring-an-older-backup).

## Option C: reap now (manual, one-time grace)

1. Dry run first (deletes nothing, counts candidates per node):
   ```
   dtfs-cli scrub orphans --grace-secs 21600 --dry-run --wait
   ```
   WebUI: Integrity card "Orphan reaper", keep "Dry run" ticked, "Reap
   now". MCP: `op_reap_orphans(grace_secs=21600)`.
2. Real run with the same grace:
   ```
   dtfs-cli scrub orphans --grace-secs 21600 --wait
   ```
   MCP: `op_reap_orphans(grace_secs=21600, confirm=True)`.

The grace is one-time; the configured `orphan_grace_secs` is not
changed. The manual floor is 3600 s, far above any put-to-commit window
(write lease 120 s, `async_commit_secs` <= 60 s); prefer 6 h or more on a
cluster that is writing. The grace compares each data node's `.dat` mtime
with the leader's clock, so a data node whose clock runs behind makes
chunks look older: with a short grace, check clock sync first
(`host_status` clock section, `timedatectl`). One reap runs at a time (`409` otherwise) and
the timer skips its tick while a manual run is active. Large nodes take
as long as their `ListChunks` (minutes on 50 TB); poll
`dtfs-cli scrub orphans-status`.

## Option A: wait

Do nothing. `orphan_scrub` ticks every `orphan_interval_secs`.
After two intervals (≈ 48 h on defaults) the orphans have been
seen + reaped. Audit `/api/v1/integrity/faults` filters this.

```
curl -s http://mgr01:9402/api/v1/audit?action=orphan.reaped&limit=200 \
  | python3 -m json.tool
```

## Option B: accelerate

Temporarily lower the cadence + grace through the cluster config
override, restart the managers so it takes effect, observe the reap
audit lines, then restore defaults.

1. **Snapshot current `[scrub]` values** before changing anything:
   ```
   curl -s http://mgr01:9402/api/v1/config/effective \
     | python3 -c "import json,sys; print({e['name']: e['current']
       for e in json.load(sys.stdin)['entries']
       if e['name'].startswith('manager.scrub.')})"
   ```

2. **POST a temporary lower cadence**. `config_json` is a JSON
   string holding only the keys to change (a sparse override). The
   manager validates it merged onto its startup config, then deep-merges
   it onto the cluster override already stored in Raft, so earlier
   overrides survive; an empty `config_json` resets the stored override.
   ```
   curl -s -X POST http://mgr01:9402/api/v1/config \
     -H 'content-type: application/json' \
     -d '{"config_json":"{\"scrub\":{\"orphan_interval_secs\":300,\"orphan_grace_secs\":21600}}",
          "write_to_disk":true,"acknowledge_cluster_wide":true}'
   ```
   The two fields to lower:
   - `scrub.orphan_interval_secs = 300` (5 min tick)
   - `scrub.orphan_grace_secs    = 21600`  (6 h, the enforced minimum)

   The POST stores the override cluster-wide in Raft and the response
   says `"status":"stored"`; nothing reloads it live, and a running
   daemon only changes behaviour after a restart. The daemon reads its
   own `/etc/dtfs/manager.toml` at startup, and `write_to_disk:true`
   (which requires `acknowledge_cluster_wide:true`) rewrites that file
   on the manager that served the POST only. Repeat the POST against
   each manager (the stored override is merged, so repeating is safe),
   then restart the managers one at a time, leader last. The scrub
   policy reaches the data nodes in heartbeat responses from the
   managers' `[scrub]` block, so no data node restart is needed.

3. **Watch the reaps stream**:
   ```
   watch -n 30 'curl -s "http://mgr01:9402/api/v1/audit?action=orphan.reaped&limit=20" \
     | python3 -c "import json,sys; ts=json.load(sys.stdin); print(len(ts),
       \"reaped, latest:\", ts[0][\"summary\"] if ts else None)"'
   ```

4. **Verify disk usage matches expectations**:
   ```
   ssh root@<data-node> "du -sh <mount>/chunks"   # one per [[disks]] path
   ```
   Compare against `logical_bytes × replication_factor` from
   `/api/v1/stats`. After full drain, on-disk should be within
   ~5 % of expected.

5. **Restore defaults**. POST again with the original values from
   step 1 (same `write_to_disk` and ack flags, on every manager) and
   restart the managers again. Restarting alone does not revert
   anything: the file and the stored override both keep the lowered
   values.

## Safety notes

- The reaper does not look at the volume's anchor policy. What protects a
  copy in the anchor datacenter is its metadata row: a chunk recorded on a
  node is never reaped there. An unrecorded one follows the rules in
  [What the reaper keeps](#what-the-reaper-keeps), in every datacenter.
- Bug CB — the reap grace is measured against each chunk's durable
  on-disk `.dat` mtime (`scheduler.rs::orphan_reap_due`), reported by
  `ListChunks`, NOT a manager-local "first observed orphan" clock.
  A chunk is reaped only when it is unreferenced (or a verified copy
  replaces it) AND its mtime is at least `orphan_grace_secs` old. This survives manager restarts and
  leadership changes, so an accelerated drain still completes even if a
  manager bounces mid-drain. A chunk re-attached (re-referenced by a
  file) before the reap is preserved by the orphan check.
- A data node that does not report chunk mtimes (pre-Bug-CB binary)
  makes the manager DEFER reaping — `orphan.reaped` will not advance
  until the data nodes are upgraded. If a drain stalls with zero reaps,
  confirm the data-node build carries Bug CB (`dtfs-data --version`).
- Lowering `orphan_grace_secs` below 21600 s (6 h) is rejected at startup because it risks reaping
  in-flight writes (commit-to-raft-apply window). Don't go lower.
- This is a CLUSTER-WIDE knob. Every data node will run the
  same accelerated cadence while the override is live.

## When to repeat

After every multi-week pause in cluster maintenance, OR after a
data-node disk wipe + bootstrap (mgr state retained, but the new
disk holds none of the chunk_ids it used to). The wipe path
specifically generates a large in-state-not-on-disk delta that
Bug BF-8 escalates to `Quarantined`; in that case Drain Option B
should be paired with operator-driven unquarantine via
`/ui/integrity`.
