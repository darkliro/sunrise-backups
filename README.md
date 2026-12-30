# sunrise-backups

Scheduled world backup and snapshot orchestration for
[Sunrise](https://playsunrise.net/docs/modding) servers, built for modded and
nightly server deployments.

## Clean-room notice

This project is an independent clean-room Rust implementation targeting the
Sunrise SDK 8.2.0 API. It contains zero upstream Java code and does not copy,
link, or depend on any upstream Java plugin or Bukkit/Paper classes.

## What it does

- Periodic snapshots driven by Folia's `GlobalRegionScheduler::run_at_fixed_rate`.
- Configurable `BackupConfig { interval_ticks, max_backups, broadcast_alerts,
  worlds, backup_label_prefix }`, persisted through `ConfigStore`.
- Real quiesced `.tar.gz` world snapshots through the SDK 8.2
  `WorldSnapshotHost` capability. Each backup queues one `SnapshotRequest` per
  target world and polls `take_snapshot_results` on a 20-tick cadence and from
  command handlers.
- Snapshot artifacts are verified before being recorded: the host SHA-256
  checksum must be present and valid, and the archive is re-hashed when it is
  visible under the server data directory.
- Save-epoch busy results (`SnapshotError::Busy`) are retried up to three times
  before the backup is marked failed. Queue, I/O, corruption, cancellation and
  retry failures are recorded on the backup record and broadcast when alerts are
  enabled.
- A `ManifestLedger` v2 (stored as `manifest.json` through
  `ConfigStore::save_raw`) tracks `Pending`, `Completed` and `Failed` records,
  per-world archive paths, sizes, SHA-256 checksums and host job ids. Existing
  v1 manifests are upgraded on load, and pending records left by a crash are
  marked failed on reload.
- Retention/rotation: oldest unpinned completed/failed backups are pruned beyond
  `max_backups`, removing their host archives through
  `WorldSnapshotHost::remove_snapshot_archive`. Pending backups are never pruned;
  pinning protects a backup from automatic rotation.
- Pre- and post-backup `server.broadcast(...)` alerts.
- Confined restore and rollback: completed tar.gz archives are checksum-verified,
  safely extracted into `sunrise-backups/restore/<id>/<world>` with traversal and
  link rejection, `exclude_paths` glob exclusions, staged swaps and a rollback
  copy. `world_schedules` overrides the global interval per world, and
  `exclude_worlds` removes worlds from every backup.
- `BackupService` is registered in the host `ServiceRegistry` for other plugins
  to inspect and trigger backups, and exposes a `sunrise-backups` admin console
  `PanelDescriptor` (`panel_descriptor`) with status metrics, history table,
  recent log lines and declared panel actions.

## Commands

Requires the `sunrise.backups.admin` permission; alias `/backups`.

| Command | Description |
| --- | --- |
| `/backup now [label]` | Queue a snapshot immediately, optionally named. |
| `/backup list` | List stored snapshots with status, archive count and pin markers. |
| `/backup pin <id>` | Protect a backup from rotation. |
| `/backup unpin <id>` | Remove rotation protection. |
| `/backup delete <id>` | Delete an unpinned backup and its host archives. |
| `/backup status` | Show schedule, retention, pending state and latest snapshot. |
| `/backup restore <id>` | Restore a completed backup into the confined restore directory. |
| `/backup rollback <id>` | Roll back the most recent restore of a backup. |
| `/backup reload` | Reload `config.json` and reschedule the periodic task. |

Command usage strings follow the SDK `<name:kind>` / `[name:kind]` convention.

## Configuration

On first enable the plugin writes `config.json` in its data directory:

```json
{
  "interval_ticks": 36000,
  "max_backups": 12,
  "broadcast_alerts": true,
  "worlds": [],
  "backup_label_prefix": "backup-",
  "exclude_worlds": [],
  "exclude_paths": [],
  "world_schedules": {}
}
```

`interval_ticks` must be at least `1200` (60 seconds). An empty `worlds` list
snapshots every world reported by the server, falling back to `world` when the
host reports none.

## Quick start

```sh
cargo test --locked --all-targets
sunrise-plugin check .
sunrise-plugin sim . --scenario sim.toml
sunrise-plugin bench . --ticks 5 --events-per-tick 4
sunrise-plugin pack . sunrise-backups.smod --release --locked
```

## License

[PolyForm Shield License 1.0.0](https://polyformproject.org/licenses/shield/1.0.0/), as
declared in `Cargo.toml`.
