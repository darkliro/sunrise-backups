# sunrise-backups

Scheduled world backup and snapshot orchestration for
[Sunrise](https://playsunrise.net/docs/modding) servers, built for modded and
nightly server deployments.

## Clean-room notice

This project is an independent clean-room Rust implementation targeting the
Sunrise SDK 8.1.2 API. It contains zero upstream Java code and does not copy,
link, or depend on any upstream Java plugin or Bukkit/Paper classes.

## What it does

- Periodic snapshots driven by Folia's `GlobalRegionScheduler::run_at_fixed_rate`.
- Configurable `BackupConfig { interval_ticks, max_backups, broadcast_alerts,
  worlds, backup_label_prefix }`, persisted through `ConfigStore`.
- Real per-snapshot bundles written through `ConfigStore::save_raw` at
  `snapshots/<id>.json`: each bundle embeds world metadata, the active
  `BackupConfig`, the serialized payload byte length and its SHA-256 digest.
  `size_bytes` is the actual written bundle length, and write failures are
  recorded as `failed` instead of fabricating an estimate. Because the SDK does
  not expose raw world-region filesystem paths to plugins, the bundle is a
  `ConfigStore`-backed snapshot record rather than a tar/zip of region files.
- A manifest ledger (`BackupRecord { id, label, created_at_ms, worlds,
  size_bytes, status }`) stored as `manifest.json` through
  `ConfigStore::save_raw`, with wall-clock UNIX epoch timestamps that stay
  monotonic across restarts. Scheduled archival and manifest persistence run
  off the Folia tick thread via the async scheduler.
- `/backup` requires the `sunrise.backups.admin` permission.
- Retention/rotation: oldest unpinned snapshots are pruned beyond
  `max_backups`; pinning protects a snapshot from automatic rotation.
- Pre- and post-backup `server.broadcast(...)` alerts.
- `BackupService` is registered in the host `ServiceRegistry` for other plugins
  to inspect and trigger backups.

## Commands

| Command | Description |
| --- | --- |
| `/backup now [label]` | Create a snapshot immediately, optionally named. |
| `/backup list` | List stored snapshots with pin markers. |
| `/backup pin <id>` | Protect a snapshot from rotation. |
| `/backup unpin <id>` | Remove rotation protection. |
| `/backup delete <id>` | Delete an unpinned snapshot. |
| `/backup status` | Show schedule, retention, pin and latest-snapshot status. |
| `/backup reload` | Reload `config.json` and reschedule the periodic task. |

`/backup` has the alias `/backups`.

## Configuration

On first enable the plugin writes `config.json` in its data directory:

```json
{
  "interval_ticks": 36000,
  "max_backups": 12,
  "broadcast_alerts": true,
  "worlds": [],
  "backup_label_prefix": "backup-"
}
```

`interval_ticks` must be at least `1200` (60 seconds). An empty `worlds` list
snapshots every world reported by the server, falling back to `world` when the
host reports none. The manifest ledger is persisted as `manifest.json`.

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
