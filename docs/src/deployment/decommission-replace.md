# Decommission and Replace

Sources: `crates/dtfs-data/src/disk.rs`, `crates/dtfs-manager/src/api/nodes.rs`,
`crates/dtfs-manager/src/scheduler/{repair,orphan}.rs`,
`crates/dtfs-manager/src/membership.rs`, `crates/dtfs-manager/src/monitor.rs`,
[Disk Management](../operations/disk-management.md),
[Cluster Management](../operations/cluster-management.md).

All procedures here are drain-then-replace: capacity is added or content is
verified elsewhere first, and only then is something removed. The anchor
invariant applies throughout: every chunk keeps at least one replica on the
anchor datacenter's data node. Never decommission, wipe or replace the only
anchor holder as a side effect of an automation run.

## What exists and what does not

| Capability | State |
|---|---|
| Maintenance mode (`POST /api/v1/nodes/{id}/maintenance`) | Exists. Excludes the node from new placement and from automatic `Down` marking; sticky until disabled. It does **not** move or re-replicate any chunk. |
| Node decommission (`POST /api/v1/nodes/{id}/decommission`, `dtfs-cli decommission`) | Exists. Removes the node from the registry. Refused with HTTP 409 while any file's chunk list still has a replica on that node. |
| Remove dead node (`POST /api/v1/nodes/{id}/remove-dead`, `dtfs-cli nodes remove-dead`) | Exists. For a permanently dead node: clears its rows (guarded by live replicas and the anchor; lost chunks only with `--accept-data-loss`), then deregisters. See below. |
| Disk "drain" operation | Does not exist. No API sets a disk to draining. Content leaves a disk only through the mechanisms below. |
| Additive migration (`dtfs-cli migrations create <prefix> --target-tier T [--target-dc DC]`) | Exists. Adds replicas; never removes the source. |
| Automatic repair | The manager scheduler is the sole owner of replica repair: it re-creates missing mandatory replicas on healthy targets, and removes only replicas in excess of the goal. |
| Stale-row reconciliation | When a live data node reports (via chunk listing) that chunks the manager believes it holds are missing from its disks, the scheduler drops those rows if another live copy exists elsewhere. If the missing copy was the last live one it does not drop it; it escalates and quarantines the node. |

Consequence: the reliable preconditions for removing content are (a) every
chunk on the disk or node has another live replica on a different
`(node_id, disk_id)`, and (b) the manager shows `files_missing_chunks == 0`
afterwards. Anything that violates (a) is data loss, not a drain.

## Disk identity rules (data node)

- A disk's replica identity is `(node_id, disk_id)`, where `disk_id` is its
  0-based position in `[[disks]]`.
- On first start the daemon writes the position to `<mount>/.dtfs-disk-id` and a
  UUID to `<mount>/.dtfs-disk-uuid`. On every later start a disk whose stored id
  differs from its current position makes `dtfs-data` **refuse to start**:
  `disk <path> was disk_id N but is now at [[disks]] position M`.
- A non-numeric `.dtfs-disk-id` also fails the start.
- Therefore the `[[disks]]` list is **append-only**. Adding a disk: append a new
  entry. Retiring or replacing: keep the entry (same position) and change what is
  mounted behind that path. Never remove an entry from the middle, never reorder,
  never swap two mount paths. A role that renders `[[disks]]` must keep the order
  in persistent inventory data (a list variable), not derive it from a dictionary
  or a sorted set.
- Mount by `UUID=`/`LABEL=` so device renames cannot swap disks (see
  [Host Prerequisites](./host-prerequisites.md#disks-data-role)); and use
  `RequiresMountsFor=` so a missing mount fails the start.
- Do not edit or copy `.dtfs-disk-id` to silence the refusal; fix the order.

## Add a disk

1. Format, mount (by UUID) and `chown dtfs:dtfs` the new filesystem.
2. Append `[[disks]] path = ..., tier = ...` at the end of the list in the
   template; add the path to `disks.conf` (`ReadWritePaths=`, `RequiresMountsFor=`)
   and run `systemctl daemon-reload`.
3. Restart `dtfs-data` (one node at a time, with the
   [update health gate](./rolling-update.md#per-node-procedure)).
4. Assert: the node's `disk_count` in `GET /api/v1/nodes` increased by one, the
   new mount contains `.dtfs-disk-id` equal to its position, `GET
   /api/v1/nodes/{id}` shows the disk healthy. Existing data is not rebalanced;
   new writes prefer emptier disks.

Changing only the tier of an existing entry is safe (position unchanged); the
existing chunks stay and the tiering engine adjusts over time.

## Replace a healthy disk (planned swap, same position)

Use a copy so that nothing has to be evacuated:

1. Optionally enable maintenance for the node if the work may exceed 30 s
   ([Rolling Update, maintenance mode](./rolling-update.md#additions-a-role-should-make)).
2. `systemctl stop dtfs-data` (it drains in-flight writes for up to 30 s).
3. Format the new disk, mount it temporarily elsewhere, and copy the entire
   filesystem including hidden files and all attributes
   (`rsync -aHAXx --numeric-ids old/ new/`, or `xfs_copy`/`dd` for like-for-like
   disks). The copy carries `.dtfs-disk-id` and `.dtfs-disk-uuid`, so the new
   disk keeps its identity and position.
4. Unmount both, mount the new disk at the **same path**, keep the same
   `[[disks]]` entry.
5. Start `dtfs-data`; pass the node health gate; disable maintenance.
6. Verification: trigger a deep scrub (`dtfs-cli scrub --level deep`; scrubs are
   cluster-wide, targeted scrubs are not supported) and require
   `files_missing_chunks == 0` in `GET /api/v1/cluster/status`. Chunks are checksummed on every read and by
   scrub, so a bad copy is detected, quarantined (renamed, never deleted) and
   repaired from another replica.

This path is the one the identity rules are designed for; it has not been
exercised in a lab (none exists), so treat the first run as supervised.

## Replace a failed or unreadable disk

1. Do not stop the cluster. On the first EIO or EROFS from a chunk write (put
   or commit) the data node marks the disk `Failed` locally (one error log line)
   and places new chunks on its other disks; a node whose only disk failed
   refuses puts, so writers move to other nodes. A restart clears the flag.
   The manager is not told (heartbeats carry usage only), so its rows for the
   disk stay live: reads of those chunks fail over on the client, and scrub
   reports unreadable chunks as corrupt, which drives their repair. Check the
   data node log and `GetDiskStatus` for the disk.
2. Wait until nothing is waiting for repair:
   `GET /api/v1/chunks?state=undergoal` and `?state=missing` return no rows and
   `files_missing_chunks == 0`. If a chunk has no replica left on any other
   `(node, disk)`, the content of that disk was the only copy: stop and escalate,
   do not wipe anything.
3. Stop `dtfs-data`, swap and format the disk, mount it at the **same path** at
   the **same `[[disks]]` position**, start `dtfs-data`. The empty disk gets the
   position written as a new `.dtfs-disk-id` plus a new UUID.
4. The manager's rows for the old disk's chunks are stale. The scheduler's
   reconciliation drops them where a live copy exists elsewhere and repair then
   re-populates the new disk toward the policy goal. A node that reports missing
   chunks whose last live copy was on the old disk is quarantined; that is the
   loud signal for case 2 having been skipped. Unquarantine only after the root
   cause is understood (`dtfs-cli unquarantine`, requires a written reason).
5. Assert: node `Healthy`, disk healthy, `files_missing_chunks == 0`.

Replacing a populated disk with an empty one while the old content is still the
only copy is the data-loss case; for the anchor node with replication 1 on its
tier there is no second copy to repair from, so use the copy procedure above or
first create a second replica on another disk or node.

## Retire a disk permanently

The entry cannot be deleted from the middle. Options, in order of preference:
replace it in place with a different filesystem (it keeps its position and takes
new writes), or, only if it is the **last** entry, remove the entry after its
chunks have been moved off by the migration and repair mechanisms and the
manager shows no replica on it. The last-entry removal changes no other disk's
position. A role must refuse to render a `[[disks]]` list that is not an
extension of the previously rendered one (prefix check against saved state).

## Replace a data node

Choose by what is retained:

| Case | Procedure |
|---|---|
| Same hostname, disks kept (OS reinstall, new motherboard) | Stop the unit, move or reuse the disks with their original mount paths, run the role with the **same** `node.hostname`, secret, and `[[disks]]` order, start. The node id derives from the hostname and the disk identities travel with the disks, so nothing is re-replicated. |
| New hostname, empty disks (new hardware) | Install the new node as in [Fresh Install, Step 3](./fresh-install.md#step-3-data-nodes) and wait until it is `Healthy`. Add capacity before removing: let writes and repair fill it, or add replicas with `dtfs-cli migrations create <prefix> --target-tier T --target-dc DC`. Then follow "Remove a data node". Give it its own IP address; do not reuse the old node's address before the old entry is removed (see below). |
| New hostname, disks kept | Not supported. Keep the old `node.hostname` (first row). See below for a node that already started under a new name. |

### A data node under a new hostname

The node id is a hash of `node.hostname`. A data node that starts under a new
hostname with its old disks registers as a new, empty node: every metadata row
still names the old id. `dtfs-install.sh --reconfigure` without `--hostname`
takes `hostname -f` and can cause this by accident.

- The bytes stay. The orphan reaper keeps a chunk that files use and that has
  no other verified copy, and it does not sweep two entries that share a disk
  uuid (warn line `two data node entries look like one machine`).
- The files recorded on the old id are unavailable (`Input/output error`) as
  soon as the old address does not answer any more. If the node kept its
  address they stay readable, but the old entry turns `Down`: its copies no
  longer count, and repair cannot use them.
- Do not run `remove-dead` for the old entry. Its rows are the only link between
  the files and those chunks; with `--accept-data-loss` the files move to
  `/.dtfs-lost/` and the reaper then deletes the chunks as unreferenced.

Fix:

1. Files written while the new name is in use are recorded on the new id. Copy
   them to a place outside DTFS first; after step 2 they may be unreadable.
2. Stop `dtfs-data`, set `node.hostname` (and the address, if it changed) back,
   start it. The old entry turns `Healthy` and the old files are back.
3. Delete the files from step 1 in DTFS and copy them back in.
4. Remove the entry of the new name; until then the reaper sweeps neither entry.
   `decommission` can answer `409` although every file from step 1 is gone: while
   the old entry was `Down`, repair may have recorded copies of old files on the
   new id too. Wait until the new name is `Down` and run
   `dtfs-cli nodes remove-dead <new-id> --dry-run`. `data_loss_candidates` must
   be 0; if not, a file from step 1 is left (the output names some). Then run it
   with `--operator-id <who>` and **without** `--accept-data-loss`.

### An address that is used again

As long as a dead node is registered, a replacement with a new hostname on the
same IP and port shares its address. New commits are recorded on the entry
that is alive. The orphan reaper asks the machine for its hostname: it sweeps
the replacement under its own name and leaves the dead entry out, so deleted
files free space on the replacement as usual. Remove the dead entry
(`remove-dead`, below) as soon as its rows are no longer needed.

## Remove a data node

1. Confirm the removal does not break the anchor invariant: no chunk may lose its
   only anchor-datacenter replica. Removing the anchor data node is not a routine
   operation; replace it with a node in the same datacenter first.
2. Enable maintenance on the node (no new placements, no automatic `Down`).
3. Make sure every chunk it holds has replicas elsewhere (replication and
   migration as above). Maintenance does not do this for you.
4. Stop and disable the unit.
5. `dtfs-cli decommission <node-id> --operator-id <who> --reason "<why>"`
   (REST: `POST /api/v1/nodes/{id}/decommission`
   `{"operator_id": "...", "reason": "..."}`). A 409
   `node N still holds chunk replicas` means step 3 is incomplete: do not force
   anything, finish step 3.
6. Remove the host from the inventory, keep its `/etc/dtfs` and disks until the
   cluster has been healthy for a while, then purge.

### A node that is permanently dead

`decommission` refuses while any chunk row still points at the node, and the
reconciliation above only runs against live nodes. For a node that will never
come back use remove-dead (leader only, node must be `Down`/`Failed` and silent
for at least the Down threshold, `down_after_missed * heartbeat_interval_secs`):

```bash
dtfs-cli nodes remove-dead <node-id> --dry-run          # plan only
dtfs-cli nodes remove-dead <node-id> --operator-id <who> --reason "<why>"
dtfs-cli nodes remove-dead <node-id> --operator-id <who> --accept-data-loss
```

REST: `POST /api/v1/nodes/{id}/remove-dead`. For every row on the node:

- another live replica of the same chunk exists: the row is removed through the
  normal guarded `RemoveChunkLocation` (the volume anchor applies). If the dead
  node held the only anchor-datacenter copy, the row is left and counted as
  `anchor_pending`; anchor-lag repair copies from a live non-anchor replica,
  then re-run the command.
- no other live replica: the chunk is lost. It is listed as a
  `data_loss_candidate` and removed only with `--accept-data-loss`
  (`RemoveDeadNodeReplica`, one audit row per chunk). A file that loses the
  last row of a chunk index this way is moved whole to
  `/.dtfs-lost/<original path>` (a numeric suffix is added if that path is
  taken) with its surviving chunks kept, and a `file.moved_to_lost` audit row
  names both paths and the lost chunk indices. Exclude `/.dtfs-lost/` from the
  Plex library scan; restore the file from backup or delete it.

When no rows remain the node is deregistered. The command is idempotent; re-run
until `anchor_pending` is 0. Without `--accept-data-loss` a node that holds
data-loss candidates stays registered.

## Replace or remove a manager

Membership is changed only through the leader and never below a majority.

Replace (new hardware, new hostname):

1. Bring up the new manager as in
   [Fresh Install, Step 2](./fresh-install.md#step-2-add-the-remaining-managers):
   `add-learner`, wait for `applied_log_lag == 0`, `promote`.
2. Verify `voters` on every manager lists the new node and the cluster agrees on
   a leader.
3. Make sure the manager to remove is not the leader (restart it so another voter
   wins), then `dtfs-cli --manager $LEADER raft remove <old-hostname> --secret
   "$SECRET"`. The server refuses when a majority would not remain reachable and
   caught up.
4. Stop and disable the old manager; remove its `initial_voters` entry from the
   remaining managers' configs (applied at their next restart, one at a time).

Same hostname, state intact: run the role and restart. Same hostname, state lost
while still in the membership: stop it, move aside `raft-log/` and `raft-sm/`,
start; it reinstalls a snapshot from the leader. If it was already removed, it
must be re-added with `add-learner`; never set `bootstrap = true`.

## Replace a client

Stop and disable `dtfs-fuse@<mount>.service`, install the new host with its own
unique `location.host`, mount it. The old registry row stays in the registry and reports stale health once
the client stops heartbeating; remove the old host from the inventory.
