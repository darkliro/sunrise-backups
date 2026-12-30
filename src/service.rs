use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use sunrise_plugin_sdk::admin_panel::{EvidenceRef, PanelAction, PanelDescriptor, PanelWidget};
use sunrise_plugin_sdk::component::Component;
use sunrise_plugin_sdk::config::{ConfigStore, ScopedConfigStore};
use sunrise_plugin_sdk::error::{SdkError, SdkResult};
use sunrise_plugin_sdk::folia::{FoliaOwner, FoliaTaskId};
use sunrise_plugin_sdk::identity::WorldId;
use sunrise_plugin_sdk::server::ServerContext;
use sunrise_plugin_sdk::world_snapshot::{
    SnapshotError, SnapshotFormat, SnapshotJobId, SnapshotOutcome, SnapshotOwner, SnapshotRequest,
    SnapshotResult, WorldSnapshotHost,
};

use crate::config::{BackupConfig, CONFIG_PATH, MANIFEST_PATH, MIN_INTERVAL_TICKS};
use crate::model::{BackupRecord, BackupStatus, ManifestLedger, SnapshotArchive};
use crate::restore::{RestoreOutcome, restore_record, rollback_restore};
use crate::snapshot::{SNAPSHOT_FORMAT, archive_path, verify_artifact};

pub const PANEL_ID: &str = "sunrise-backups";
pub const POLL_INTERVAL_TICKS: u64 = 20;
pub const MAX_BUSY_RETRIES: u32 = 3;
pub const MAX_PANEL_ROWS: usize = 50;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PanelActionSpec {
    pub action: &'static str,
    pub description: &'static str,
    pub payload: &'static str,
}

pub const PANEL_ACTIONS: [PanelActionSpec; 7] = [
    PanelActionSpec {
        action: "refresh",
        description: "Refresh the backup status and history panel",
        payload: "",
    },
    PanelActionSpec {
        action: "now",
        description: "Queue a backup immediately (optional label payload)",
        payload: "label",
    },
    PanelActionSpec {
        action: "pin",
        description: "Pin a backup so retention does not prune it",
        payload: "backup_id",
    },
    PanelActionSpec {
        action: "unpin",
        description: "Remove pin protection from a backup",
        payload: "backup_id",
    },
    PanelActionSpec {
        action: "delete",
        description: "Delete an unpinned backup record and its archives",
        payload: "backup_id",
    },
    PanelActionSpec {
        action: "restore",
        description: "Restore a completed backup into the confined restore directory",
        payload: "backup_id",
    },
    PanelActionSpec {
        action: "rollback",
        description: "Roll back the most recent restore of a backup",
        payload: "backup_id",
    },
];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackupOutcome {
    pub record: BackupRecord,
    pub pruned: Vec<BackupRecord>,
    pub total_records: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PinOutcome {
    Pinned,
    AlreadyPinned,
    NotFound,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnpinOutcome {
    Unpinned,
    NotPinned,
    NotFound,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeleteOutcome {
    Deleted(BackupRecord),
    Pinned,
    NotFound,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RestoreResult {
    Restored(RestoreOutcome),
    NotFound,
    NotCompleted,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RollbackResult {
    RolledBack(Vec<String>),
    NotFound,
    Unavailable,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackupStatusSummary {
    pub config: BackupConfig,
    pub total_records: usize,
    pub pinned_records: usize,
    pub pending_records: usize,
    pub latest: Option<BackupRecord>,
    pub scheduled: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PollReport {
    pub processed: usize,
    pub messages: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PendingJob {
    backup_id: String,
    world: String,
    path: String,
    attempts: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum HostOp {
    Cancel(SnapshotJobId),
    Remove(SnapshotJobId),
}

struct ServiceState {
    config: BackupConfig,
    ledger: ManifestLedger,
    owner: Option<FoliaOwner>,
    task: Option<FoliaTaskId>,
    poll_task: Option<FoliaTaskId>,
    snapshot_owner: Option<SnapshotOwner>,
    last_timestamp_ms: u64,
    pending: BTreeMap<SnapshotJobId, PendingJob>,
    panel_revision: u64,
    schedule_period: u64,
    schedule_elapsed_ticks: u64,
    next_global_due: u64,
    next_world_due: BTreeMap<String, u64>,
}

pub struct BackupService {
    inner: Mutex<ServiceState>,
}

impl Default for BackupService {
    fn default() -> Self {
        Self::new()
    }
}

impl BackupService {
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(ServiceState {
                config: BackupConfig::default(),
                ledger: ManifestLedger::default(),
                owner: None,
                task: None,
                poll_task: None,
                snapshot_owner: None,
                last_timestamp_ms: 0,
                pending: BTreeMap::new(),
                panel_revision: 0,
                schedule_period: 0,
                schedule_elapsed_ticks: 0,
                next_global_due: 0,
                next_world_due: BTreeMap::new(),
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, ServiceState> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn schedule_period(config: &BackupConfig) -> u64 {
        config
            .world_schedules
            .values()
            .copied()
            .fold(config.interval_ticks.max(1), u64::min)
    }

    fn reset_schedule_locked(state: &mut ServiceState) {
        state.schedule_period = Self::schedule_period(&state.config);
        state.schedule_elapsed_ticks = 0;
        state.next_global_due = state.config.interval_ticks.max(1);
        state.next_world_due = state
            .config
            .world_schedules
            .iter()
            .map(|(world, interval)| (world.clone(), (*interval).max(MIN_INTERVAL_TICKS)))
            .collect();
    }

    #[must_use]
    pub fn config(&self) -> BackupConfig {
        self.lock().config.clone()
    }

    #[must_use]
    pub fn records(&self) -> Vec<BackupRecord> {
        self.lock().ledger.records.clone()
    }

    #[must_use]
    pub fn pinned_ids(&self) -> BTreeSet<String> {
        self.lock().ledger.pinned.clone()
    }

    #[must_use]
    pub fn pending_job_count(&self) -> usize {
        self.lock().pending.len()
    }

    #[must_use]
    pub fn status(&self) -> BackupStatusSummary {
        let state = self.lock();
        BackupStatusSummary {
            config: state.config.clone(),
            total_records: state.ledger.len(),
            pinned_records: state.ledger.pinned_count(),
            pending_records: state.ledger.pending_count(),
            latest: state.ledger.latest().cloned(),
            scheduled: state.task.is_some(),
        }
    }

    /// Admin console panel descriptor for backup status and history.
    #[must_use]
    pub fn panel_descriptor(&self) -> PanelDescriptor {
        let state = self.lock();
        let records = &state.ledger.records;
        let mut rows: Vec<Vec<String>> = records
            .iter()
            .rev()
            .take(MAX_PANEL_ROWS)
            .map(|record| {
                vec![
                    record.id.clone(),
                    record.label.clone(),
                    record.status.to_string(),
                    record.created_at_ms.to_string(),
                    record.size_bytes.to_string(),
                    record.worlds.join(","),
                    truncate_text(&record.checksum_summary(), 256),
                ]
            })
            .collect();
        if rows.is_empty() {
            rows.push(vec![
                "-".to_owned(),
                "no backups".to_owned(),
                "-".to_owned(),
                "0".to_owned(),
                "0".to_owned(),
                "-".to_owned(),
                "-".to_owned(),
            ]);
        }
        let log_lines: Vec<String> = records
            .iter()
            .rev()
            .take(MAX_PANEL_ROWS)
            .map(|record| {
                let error = record
                    .error
                    .as_deref()
                    .map(|err| format!(" error={err}"))
                    .unwrap_or_default();
                format!(
                    "{} {} {} {} bytes worlds={}{}",
                    record.id,
                    record.label,
                    record.status,
                    record.size_bytes,
                    record.worlds.join(","),
                    error
                )
            })
            .collect();
        PanelDescriptor::new(PANEL_ID, Component::text("Sunrise Backups"))
            .with_revision(state.panel_revision)
            .with_widget(PanelWidget::metric(
                "stored",
                count_to_f64(state.ledger.len()),
            ))
            .with_widget(PanelWidget::metric(
                "pinned",
                count_to_f64(state.ledger.pinned_count()),
            ))
            .with_widget(PanelWidget::metric(
                "pending",
                count_to_f64(state.ledger.pending_count()),
            ))
            .with_widget(PanelWidget::new(Component::text(format!(
                "max_backups={} interval_ticks={} alerts={}",
                state.config.max_backups,
                state.config.interval_ticks,
                state.config.broadcast_alerts
            ))))
            .with_widget(PanelWidget::Table {
                columns: vec![
                    "id".to_owned(),
                    "label".to_owned(),
                    "status".to_owned(),
                    "created_at_ms".to_owned(),
                    "size_bytes".to_owned(),
                    "worlds".to_owned(),
                    "sha256".to_owned(),
                ],
                rows,
            })
            .with_widget(PanelWidget::log(log_lines))
            .with_evidence(
                EvidenceRef::new("manifest", MANIFEST_PATH).with_label("Backup manifest ledger"),
            )
    }

    #[must_use]
    pub fn panel_actions() -> &'static [PanelActionSpec] {
        &PANEL_ACTIONS
    }

    /// Executes a panel action submitted by the admin console.
    pub fn apply_panel_action(
        &self,
        server: &mut dyn ServerContext,
        plugin_name: &str,
        action: &PanelAction,
    ) -> SdkResult<String> {
        match action.action.as_str() {
            "refresh" | "status" => {
                let status = self.status();
                Ok(format!(
                    "{} stored, {} pinned, {} pending, scheduled={}",
                    status.total_records,
                    status.pinned_records,
                    status.pending_records,
                    status.scheduled
                ))
            }
            "now" => {
                let label = action.payload.get("label").cloned();
                let outcome = self.trigger_backup(server, plugin_name, label)?;
                Ok(format!("queued backup {}", outcome.record.id))
            }
            "pin" | "unpin" | "delete" | "restore" | "rollback" => {
                let Some(id) = action.payload.get("backup_id") else {
                    return Err(SdkError::InvalidArgument(format!(
                        "panel action '{}' requires backup_id",
                        action.action
                    )));
                };
                match action.action.as_str() {
                    "pin" => {
                        let store = ScopedConfigStore::new(server.config(), plugin_name);
                        match self.pin(&store, id)? {
                            PinOutcome::Pinned => Ok(format!("pinned {id}")),
                            PinOutcome::AlreadyPinned => Ok(format!("{id} already pinned")),
                            PinOutcome::NotFound => Err(SdkError::InvalidArgument(format!(
                                "backup '{id}' not found"
                            ))),
                        }
                    }
                    "unpin" => {
                        let store = ScopedConfigStore::new(server.config(), plugin_name);
                        match self.unpin(&store, id)? {
                            UnpinOutcome::Unpinned => Ok(format!("unpinned {id}")),
                            UnpinOutcome::NotPinned => Ok(format!("{id} not pinned")),
                            UnpinOutcome::NotFound => Err(SdkError::InvalidArgument(format!(
                                "backup '{id}' not found"
                            ))),
                        }
                    }
                    "delete" => match self.delete(server, id, plugin_name)? {
                        DeleteOutcome::Deleted(record) => Ok(format!("deleted {}", record.id)),
                        DeleteOutcome::Pinned => Err(SdkError::PermissionDenied {
                            node: format!("backup {id} is pinned"),
                        }),
                        DeleteOutcome::NotFound => Err(SdkError::InvalidArgument(format!(
                            "backup '{id}' not found"
                        ))),
                    },
                    "restore" => match self.restore(server, id)? {
                        RestoreResult::Restored(outcome) => Ok(format!(
                            "restored {} world(s), {} file(s), skipped {}",
                            outcome.worlds.len(),
                            outcome.files,
                            outcome.skipped
                        )),
                        RestoreResult::NotFound => Err(SdkError::InvalidArgument(format!(
                            "backup '{id}' not found"
                        ))),
                        RestoreResult::NotCompleted => Err(SdkError::InvalidArgument(format!(
                            "backup '{id}' is not completed"
                        ))),
                    },
                    "rollback" => match self.rollback(server, id)? {
                        RollbackResult::RolledBack(worlds) => {
                            Ok(format!("rolled back {} world(s)", worlds.len()))
                        }
                        RollbackResult::NotFound => Err(SdkError::InvalidArgument(format!(
                            "backup '{id}' not found"
                        ))),
                        RollbackResult::Unavailable => Err(SdkError::InvalidArgument(format!(
                            "no rollback is available for '{id}'"
                        ))),
                    },
                    _ => unreachable!(),
                }
            }
            other => Err(SdkError::InvalidArgument(format!(
                "unsupported panel action '{other}'"
            ))),
        }
    }

    pub fn set_snapshot_owner(&self, owner: SnapshotOwner) {
        self.lock().snapshot_owner = Some(owner);
    }

    pub fn load(&self, store: &dyn ConfigStore) -> SdkResult<()> {
        let config = read_config(store)?;
        let ledger = match store.load_raw(MANIFEST_PATH)? {
            Some(raw) => {
                let mut ledger = serde_json::from_str::<ManifestLedger>(&raw).map_err(|err| {
                    SdkError::ConfigError(format!("invalid {MANIFEST_PATH}: {err}"))
                })?;
                let upgraded = ledger.validate().map_err(SdkError::ConfigError)?;
                let mut changed = upgraded;
                for record in &mut ledger.records {
                    if record.status == BackupStatus::Pending {
                        record.status = BackupStatus::Failed;
                        record.size_bytes = 0;
                        record.error = Some("interrupted before snapshot completion".to_owned());
                        record.archives.clear();
                        changed = true;
                    }
                }
                if changed {
                    write_ledger(store, &ledger)?;
                }
                ledger
            }
            None => {
                let ledger = ManifestLedger::default();
                write_ledger(store, &ledger)?;
                ledger
            }
        };
        let last_timestamp_ms = ledger
            .records
            .iter()
            .map(|record| record.created_at_ms)
            .max()
            .unwrap_or(0);
        let mut state = self.lock();
        state.config = config;
        state.ledger = ledger;
        state.last_timestamp_ms = last_timestamp_ms;
        state.pending.clear();
        state.panel_revision = state.panel_revision.saturating_add(1);
        Self::reset_schedule_locked(&mut state);
        Ok(())
    }

    pub fn flush(&self, store: &dyn ConfigStore) -> SdkResult<()> {
        let payload = {
            let state = self.lock();
            serialize_ledger(&state.ledger)?
        };
        store.save_raw(MANIFEST_PATH, &payload)
    }

    pub fn reload_config(&self, store: &dyn ConfigStore) -> SdkResult<BackupConfig> {
        let config = read_config(store)?;
        let mut state = self.lock();
        state.config = config.clone();
        state.panel_revision = state.panel_revision.saturating_add(1);
        Self::reset_schedule_locked(&mut state);
        Ok(config)
    }

    pub fn start_scheduler(
        self: &Arc<Self>,
        owner: FoliaOwner,
        server: &mut dyn ServerContext,
        plugin_name: &str,
    ) -> SdkResult<()> {
        let period = {
            let mut state = self.lock();
            Self::reset_schedule_locked(&mut state);
            state.schedule_period.max(1)
        };
        let service = Arc::clone(self);
        let plugin = plugin_name.to_owned();
        let task = server.global_scheduler_mut().run_at_fixed_rate(
            &owner,
            period,
            period,
            Box::new(move |server, _handle| {
                service.run_scheduled_tick(server, &plugin);
            }),
        )?;
        let poll_service = Arc::clone(self);
        let poll_plugin = plugin_name.to_owned();
        let poll_task = match server.global_scheduler_mut().run_at_fixed_rate(
            &owner,
            POLL_INTERVAL_TICKS,
            POLL_INTERVAL_TICKS,
            Box::new(move |server, _handle| {
                if let Err(err) = poll_service.poll_snapshots(server, &poll_plugin) {
                    server.logger().warn(
                        crate::PLUGIN_NAME,
                        &format!("snapshot result polling failed: {err}"),
                    );
                }
            }),
        ) {
            Ok(poll_task) => poll_task,
            Err(err) => {
                let _ = server.global_scheduler_mut().cancel(&owner, task);
                return Err(err);
            }
        };
        let mut state = self.lock();
        state.owner = Some(owner);
        state.task = Some(task);
        state.poll_task = Some(poll_task);
        Ok(())
    }

    pub fn stop_scheduler(&self, server: &mut dyn ServerContext) -> SdkResult<()> {
        let (owner, task, poll_task) = {
            let mut state = self.lock();
            (
                state.owner.take(),
                state.task.take(),
                state.poll_task.take(),
            )
        };
        let Some(owner) = owner else {
            return Ok(());
        };
        let mut result = Ok(());
        if let Some(task) = task {
            result = server.global_scheduler_mut().cancel(&owner, task);
        }
        if let Some(poll_task) = poll_task {
            let poll_result = server.global_scheduler_mut().cancel(&owner, poll_task);
            if result.is_ok() {
                result = poll_result;
            }
        }
        result
    }

    pub fn reschedule(
        self: &Arc<Self>,
        server: &mut dyn ServerContext,
        plugin_name: &str,
    ) -> SdkResult<()> {
        let period = {
            let mut state = self.lock();
            Self::reset_schedule_locked(&mut state);
            state.schedule_period.max(1)
        };
        let (owner, old_task) = {
            let state = self.lock();
            (state.owner.clone(), state.task)
        };
        let Some(owner) = owner else {
            return Ok(());
        };
        if let Some(task) = old_task {
            server.global_scheduler_mut().cancel(&owner, task)?;
            let mut state = self.lock();
            if state.task == Some(task) {
                state.task = None;
            }
        }
        let service = Arc::clone(self);
        let plugin = plugin_name.to_owned();
        let task = server.global_scheduler_mut().run_at_fixed_rate(
            &owner,
            period,
            period,
            Box::new(move |server, _handle| {
                service.run_scheduled_tick(server, &plugin);
            }),
        )?;
        self.lock().task = Some(task);
        Ok(())
    }

    fn run_scheduled_tick(self: &Arc<Self>, server: &mut dyn ServerContext, plugin_name: &str) {
        let (global_due, due_worlds) = {
            let mut state = self.lock();
            let period = state.schedule_period.max(1);
            state.schedule_elapsed_ticks = state.schedule_elapsed_ticks.saturating_add(period);
            let elapsed = state.schedule_elapsed_ticks;
            let global_due = elapsed >= state.next_global_due;
            if global_due {
                state.next_global_due = state
                    .next_global_due
                    .saturating_add(state.config.interval_ticks.max(1));
            }
            let keys: Vec<String> = state.config.world_schedules.keys().cloned().collect();
            let mut due_worlds = Vec::new();
            for world in keys {
                let interval = state
                    .config
                    .world_schedules
                    .get(&world)
                    .copied()
                    .unwrap_or(MIN_INTERVAL_TICKS)
                    .max(MIN_INTERVAL_TICKS);
                let due = state
                    .next_world_due
                    .get(&world)
                    .copied()
                    .unwrap_or(interval);
                if elapsed >= due {
                    state
                        .next_world_due
                        .insert(world.clone(), due.saturating_add(interval));
                    due_worlds.push(world);
                }
            }
            (global_due, due_worlds)
        };
        let config = self.config();
        let available: Vec<String> = server
            .world_ids()
            .into_iter()
            .map(|world| world.as_str().to_owned())
            .collect();
        if global_due {
            let mut worlds = resolve_worlds(&config.worlds, &available);
            worlds.retain(|world| {
                !world_excluded(&config, world) && !config.world_schedules.contains_key(world)
            });
            if !worlds.is_empty()
                && let Err(err) = self.trigger_backup_worlds(server, plugin_name, None, worlds)
            {
                server.logger().warn(
                    crate::PLUGIN_NAME,
                    &format!("scheduled backup failed: {err}"),
                );
            }
        }
        for world in due_worlds {
            if world_excluded(&config, &world) {
                continue;
            }
            if let Err(err) = self.trigger_backup_worlds(server, plugin_name, None, vec![world]) {
                server.logger().warn(
                    crate::PLUGIN_NAME,
                    &format!("scheduled world backup failed: {err}"),
                );
            }
        }
        if let Err(err) = self.poll_snapshots(server, plugin_name) {
            server.logger().warn(
                crate::PLUGIN_NAME,
                &format!("scheduled snapshot polling failed: {err}"),
            );
        }
    }

    pub fn trigger_backup(
        &self,
        server: &mut dyn ServerContext,
        plugin_name: &str,
        label: Option<String>,
    ) -> SdkResult<BackupOutcome> {
        let config = self.config();
        let available: Vec<String> = server
            .world_ids()
            .into_iter()
            .map(|world| world.as_str().to_owned())
            .collect();
        let mut worlds = resolve_worlds(&config.worlds, &available);
        worlds.retain(|world| !world_excluded(&config, world));
        if worlds.is_empty() {
            return Err(SdkError::InvalidArgument(
                "no worlds remain to back up after exclusions".to_owned(),
            ));
        }
        self.trigger_backup_worlds(server, plugin_name, label, worlds)
    }

    /// Queues a backup for an explicit world list (already resolved and filtered).
    pub fn trigger_backup_worlds(
        &self,
        server: &mut dyn ServerContext,
        plugin_name: &str,
        label: Option<String>,
        worlds: Vec<String>,
    ) -> SdkResult<BackupOutcome> {
        let config = self.config();
        let owner = self.snapshot_owner()?;
        if config.broadcast_alerts {
            server.broadcast(&Component::text(format!(
                "[Backups] Starting snapshot of {}...",
                worlds.join(", ")
            )));
        }
        let reserved = self.reserve_backup(&config, &worlds, wall_clock_ms(), label);
        let queued = {
            let Some(host) = server.world_snapshot_host() else {
                self.rollback_reservation(&reserved);
                return Err(SdkError::PluginError(
                    "world snapshot host is unavailable".to_owned(),
                ));
            };
            submit_requests(host, &owner, &reserved, &worlds)
        };
        let (queued, failure) = match queued {
            Ok(queued) => (queued, None),
            Err(reason) => (Vec::new(), Some(reason)),
        };
        let job_ids: Vec<SnapshotJobId> = queued.iter().map(|(job, _)| *job).collect();
        let commit_result = {
            let store = ScopedConfigStore::new(server.config(), plugin_name);
            if let Some(reason) = failure {
                self.finish_queue_failure(&store, &reserved, reason)
            } else {
                self.commit_queued(&store, &reserved, queued)
            }
        };
        let outcome = match commit_result {
            Ok(outcome) => outcome,
            Err(err) => {
                for job in job_ids {
                    if let Some(host) = server.world_snapshot_host() {
                        let _ = host.cancel_snapshot(&owner, job);
                    }
                }
                return Err(err);
            }
        };
        if config.broadcast_alerts {
            match outcome.record.status {
                BackupStatus::Pending => {
                    server.broadcast(&Component::text(format!(
                        "[Backups] Snapshot {} queued for {} world(s).",
                        outcome.record.id,
                        outcome.record.worlds.len()
                    )));
                }
                BackupStatus::Completed => {
                    server.broadcast(&Component::text(format!(
                        "[Backups] Snapshot {} completed ({} bytes, {} records tracked).",
                        outcome.record.id, outcome.record.size_bytes, outcome.total_records
                    )));
                }
                BackupStatus::Failed => {
                    server.broadcast(&Component::text(format!(
                        "[Backups] Snapshot {} failed ({}).",
                        outcome.record.id,
                        outcome.record.error.as_deref().unwrap_or("failed")
                    )));
                }
            }
        }
        Ok(outcome)
    }

    fn snapshot_owner(&self) -> SdkResult<SnapshotOwner> {
        self.lock()
            .snapshot_owner
            .clone()
            .ok_or_else(|| SdkError::PluginError("snapshot owner is not configured".to_owned()))
    }

    fn reserve_backup(
        &self,
        config: &BackupConfig,
        worlds: &[String],
        now_ms: u64,
        label: Option<String>,
    ) -> ReservedBackup {
        let mut state = self.lock();
        let previous_ledger = state.ledger.clone();
        let created_at_ms = now_ms.max(state.last_timestamp_ms.saturating_add(1));
        state.last_timestamp_ms = created_at_ms;
        let (sequence, id) = state.ledger.allocate_id();
        let label =
            label.unwrap_or_else(|| format!("{}{:06}", config.backup_label_prefix, sequence));
        let record = BackupRecord {
            id: id.clone(),
            label: label.clone(),
            created_at_ms,
            worlds: worlds.to_vec(),
            size_bytes: 0,
            status: BackupStatus::Pending,
            archives: Vec::new(),
            error: None,
        };
        state.ledger.records.push(record);
        state.panel_revision = state.panel_revision.saturating_add(1);
        ReservedBackup {
            id,
            label,
            created_at_ms,
            previous_ledger,
        }
    }

    fn rollback_reservation(&self, reserved: &ReservedBackup) {
        let mut state = self.lock();
        state.ledger = reserved.previous_ledger.clone();
        state.panel_revision = state.panel_revision.saturating_add(1);
    }

    fn finish_queue_failure(
        &self,
        store: &dyn ConfigStore,
        reserved: &ReservedBackup,
        reason: String,
    ) -> SdkResult<BackupOutcome> {
        let (record, ledger, total) = {
            let mut state = self.lock();
            let record = match state.ledger.find_mut(&reserved.id) {
                Some(record) => {
                    record.status = BackupStatus::Failed;
                    record.size_bytes = 0;
                    record.error = Some(reason);
                    record.clone()
                }
                None => BackupRecord {
                    id: reserved.id.clone(),
                    label: reserved.label.clone(),
                    created_at_ms: reserved.created_at_ms,
                    worlds: Vec::new(),
                    size_bytes: 0,
                    status: BackupStatus::Failed,
                    archives: Vec::new(),
                    error: Some("backup record missing".to_owned()),
                },
            };
            state.panel_revision = state.panel_revision.saturating_add(1);
            (record, state.ledger.clone(), state.ledger.len())
        };
        if let Err(err) = write_ledger(store, &ledger) {
            self.rollback_reservation(reserved);
            return Err(err);
        }
        Ok(BackupOutcome {
            record,
            pruned: Vec::new(),
            total_records: total,
        })
    }

    fn commit_queued(
        &self,
        store: &dyn ConfigStore,
        reserved: &ReservedBackup,
        queued: Vec<(SnapshotJobId, PendingJob)>,
    ) -> SdkResult<BackupOutcome> {
        let (record, total, ledger) = {
            let mut state = self.lock();
            for (job, pending) in queued {
                state.pending.insert(job, pending);
            }
            let Some(record) = state.ledger.find(&reserved.id).cloned() else {
                state.ledger = reserved.previous_ledger.clone();
                return Err(SdkError::PluginError(
                    "reserved backup record disappeared".to_owned(),
                ));
            };
            (record, state.ledger.len(), state.ledger.clone())
        };
        if let Err(err) = write_ledger(store, &ledger) {
            let mut state = self.lock();
            state
                .pending
                .retain(|_, pending| pending.backup_id != reserved.id);
            state.ledger = reserved.previous_ledger.clone();
            state.panel_revision = state.panel_revision.saturating_add(1);
            return Err(err);
        }
        Ok(BackupOutcome {
            record,
            pruned: Vec::new(),
            total_records: total,
        })
    }

    pub fn poll_snapshots(
        &self,
        server: &mut dyn ServerContext,
        plugin_name: &str,
    ) -> SdkResult<usize> {
        let owner = self.snapshot_owner()?;
        let results = {
            let Some(host) = server.world_snapshot_host() else {
                return Ok(0);
            };
            host.take_snapshot_results(&owner)
        };
        if results.is_empty() {
            return Ok(0);
        }
        let data_dir = server.data_dir().to_path_buf();
        let mut processed = 0_usize;
        let mut messages = Vec::new();
        for result in results {
            let effect = {
                let Some(host) = server.world_snapshot_host() else {
                    break;
                };
                self.apply_snapshot_result(host, &owner, result, Some(&data_dir))?
            };
            if !effect.processed {
                continue;
            }
            processed += 1;
            if let Some(ledger) = effect.ledger {
                let store = ScopedConfigStore::new(server.config(), plugin_name);
                write_ledger(&store, &ledger)?;
            }
            if !effect.ops.is_empty()
                && let Some(host) = server.world_snapshot_host()
            {
                execute_host_ops(host, &owner, &effect.ops);
            }
            messages.extend(effect.messages);
        }
        if self.config().broadcast_alerts {
            for message in messages {
                server.broadcast(&Component::text(message));
            }
        }
        Ok(processed)
    }

    fn apply_snapshot_result(
        &self,
        host: &mut dyn WorldSnapshotHost,
        owner: &SnapshotOwner,
        result: SnapshotResult,
        data_dir: Option<&Path>,
    ) -> SdkResult<PollEffect> {
        let Some(pending) = self.lock().pending.get(&result.job).cloned() else {
            return Ok(PollEffect::default());
        };
        match result.outcome {
            SnapshotOutcome::Completed(artifact) => match verify_artifact(&artifact, data_dir) {
                Ok(checksum) => {
                    Ok(self.complete_artifact(result.job, &pending, artifact, checksum))
                }
                Err(reason) => {
                    let mut ops = vec![HostOp::Remove(result.job)];
                    let effect = self.fail_backup(&pending.backup_id, reason, &mut ops);
                    Ok(effect.with_ops(ops))
                }
            },
            SnapshotOutcome::Failed(error) => match error {
                SnapshotError::Busy(message) if pending.attempts < MAX_BUSY_RETRIES => {
                    self.retry_busy(host, owner, result.job, pending, &message)
                }
                SnapshotError::Busy(message) => {
                    let reason = format!(
                        "snapshot busy after {} attempts: {message}",
                        pending.attempts
                    );
                    let mut ops = Vec::new();
                    let effect = self.fail_backup(&pending.backup_id, reason, &mut ops);
                    Ok(effect.with_ops(ops))
                }
                other => {
                    let reason = other.to_string();
                    let mut ops = Vec::new();
                    let effect = self.fail_backup(&pending.backup_id, reason, &mut ops);
                    Ok(effect.with_ops(ops))
                }
            },
            SnapshotOutcome::Cancelled => {
                let mut ops = Vec::new();
                let effect = self.fail_backup(
                    &pending.backup_id,
                    "snapshot cancelled".to_owned(),
                    &mut ops,
                );
                Ok(effect.with_ops(ops))
            }
            _ => Ok(PollEffect::default()),
        }
    }

    fn retry_busy(
        &self,
        host: &mut dyn WorldSnapshotHost,
        owner: &SnapshotOwner,
        old_job: SnapshotJobId,
        pending: PendingJob,
        message: &str,
    ) -> SdkResult<PollEffect> {
        let request = match WorldId::new(pending.world.clone())
            .and_then(|world| SnapshotRequest::new(world, pending.path.clone(), SNAPSHOT_FORMAT))
        {
            Ok(request) => request,
            Err(err) => {
                let mut ops = Vec::new();
                let effect = self.fail_backup(
                    &pending.backup_id,
                    format!("busy retry request failed: {err}"),
                    &mut ops,
                );
                return Ok(effect.with_ops(ops));
            }
        };
        match host.snapshot_world(owner, request) {
            Ok(new_job) => {
                let mut state = self.lock();
                state.pending.remove(&old_job);
                let mut retried = pending;
                retried.attempts = retried.attempts.saturating_add(1);
                state.pending.insert(new_job, retried);
                Ok(PollEffect::default())
            }
            Err(err) => {
                let mut ops = Vec::new();
                let reason = format!("busy retry after '{message}' failed: {err}");
                let effect = self.fail_backup(&pending.backup_id, reason, &mut ops);
                Ok(effect.with_ops(ops))
            }
        }
    }

    fn complete_artifact(
        &self,
        job: SnapshotJobId,
        pending: &PendingJob,
        artifact: sunrise_plugin_sdk::world_snapshot::SnapshotArtifact,
        checksum: String,
    ) -> PollEffect {
        let mut state = self.lock();
        state.pending.remove(&job);
        let archive = SnapshotArchive {
            world: pending.world.clone(),
            path: artifact.path.to_string_lossy().into_owned(),
            size_bytes: artifact.size_bytes,
            sha256: checksum,
            job_id: Some(job.0),
        };
        let remaining = state
            .pending
            .values()
            .any(|pending_job| pending_job.backup_id == pending.backup_id);
        let mut finalized: Option<BackupOutcome> = None;
        if let Some(record) = state.ledger.find_mut(&pending.backup_id) {
            record.archives.push(archive);
            record.size_bytes = record
                .archives
                .iter()
                .map(|archive| archive.size_bytes)
                .sum();
            if !remaining {
                record.status = BackupStatus::Completed;
                record.error = None;
                let record = record.clone();
                finalized = Some(BackupOutcome {
                    record,
                    pruned: Vec::new(),
                    total_records: state.ledger.len(),
                });
            }
        }
        let mut ops = Vec::new();
        let mut messages = Vec::new();
        let pruned = if finalized.is_some() {
            let max_backups = state.config.max_backups;
            let removed = state.ledger.prune(max_backups);
            if let Some(outcome) = finalized.as_mut() {
                outcome.total_records = state.ledger.len();
                outcome.pruned = removed.clone();
                messages.push(format!(
                    "[Backups] Snapshot {} completed ({} bytes, {} records tracked).",
                    outcome.record.id, outcome.record.size_bytes, outcome.total_records
                ));
            }
            removed
        } else {
            Vec::new()
        };
        for pruned_record in &pruned {
            for archive in &pruned_record.archives {
                if let Some(job_id) = archive.job_id {
                    ops.push(HostOp::Remove(SnapshotJobId::new(job_id)));
                }
            }
        }
        state.panel_revision = state.panel_revision.saturating_add(1);
        let ledger = state.ledger.clone();
        drop(state);
        PollEffect {
            processed: true,
            ledger: Some(ledger),
            ops,
            messages,
        }
    }

    fn fail_backup(&self, backup_id: &str, reason: String, ops: &mut Vec<HostOp>) -> PollEffect {
        let mut state = self.lock();
        let pending_jobs: Vec<SnapshotJobId> = state
            .pending
            .iter()
            .filter(|(_, pending)| pending.backup_id == backup_id)
            .map(|(job, _)| *job)
            .collect();
        for job in &pending_jobs {
            state.pending.remove(job);
            ops.push(HostOp::Cancel(*job));
        }
        let mut record_id = None;
        if let Some(record) = state.ledger.find_mut(backup_id) {
            for archive in &record.archives {
                if let Some(job_id) = archive.job_id {
                    ops.push(HostOp::Remove(SnapshotJobId::new(job_id)));
                }
            }
            record.status = BackupStatus::Failed;
            record.size_bytes = 0;
            record.archives.clear();
            record.error = Some(reason.clone());
            record_id = Some(record.id.clone());
        }
        state.panel_revision = state.panel_revision.saturating_add(1);
        let ledger = state.ledger.clone();
        drop(state);
        let message = record_id.map(|id| format!("[Backups] Snapshot {id} failed ({reason})."));
        PollEffect {
            processed: true,
            ledger: Some(ledger),
            ops: Vec::new(),
            messages: message.into_iter().collect(),
        }
    }

    pub fn pin(&self, store: &dyn ConfigStore, id: &str) -> SdkResult<PinOutcome> {
        let (previous, ledger) = {
            let mut state = self.lock();
            if state.ledger.find(id).is_none() {
                return Ok(PinOutcome::NotFound);
            }
            if state.ledger.pinned.contains(id) {
                return Ok(PinOutcome::AlreadyPinned);
            }
            let previous = state.ledger.clone();
            state.ledger.pinned.insert(id.to_owned());
            state.panel_revision = state.panel_revision.saturating_add(1);
            (previous, state.ledger.clone())
        };
        if let Err(err) = write_ledger(store, &ledger) {
            self.lock().ledger = previous;
            return Err(err);
        }
        Ok(PinOutcome::Pinned)
    }

    pub fn unpin(&self, store: &dyn ConfigStore, id: &str) -> SdkResult<UnpinOutcome> {
        let (previous, ledger) = {
            let mut state = self.lock();
            if state.ledger.find(id).is_none() {
                return Ok(UnpinOutcome::NotFound);
            }
            if !state.ledger.pinned.contains(id) {
                return Ok(UnpinOutcome::NotPinned);
            }
            let previous = state.ledger.clone();
            state.ledger.pinned.remove(id);
            state.panel_revision = state.panel_revision.saturating_add(1);
            (previous, state.ledger.clone())
        };
        if let Err(err) = write_ledger(store, &ledger) {
            self.lock().ledger = previous;
            return Err(err);
        }
        Ok(UnpinOutcome::Unpinned)
    }

    /// Restores a completed backup into the confined restore directory.
    pub fn restore(&self, server: &mut dyn ServerContext, id: &str) -> SdkResult<RestoreResult> {
        let record = self.lock().ledger.find(id).cloned();
        let Some(record) = record else {
            return Ok(RestoreResult::NotFound);
        };
        if record.status != BackupStatus::Completed || record.archives.is_empty() {
            return Ok(RestoreResult::NotCompleted);
        }
        let exclude_paths = self.config().exclude_paths;
        let data_dir = server.data_dir().to_path_buf();
        match restore_record(&data_dir, &record, &exclude_paths) {
            Ok(outcome) => {
                let mut state = self.lock();
                state.panel_revision = state.panel_revision.saturating_add(1);
                drop(state);
                Ok(RestoreResult::Restored(outcome))
            }
            Err(err) => Err(SdkError::PluginError(err)),
        }
    }

    /// Rolls back the most recent restore of `id`.
    pub fn rollback(&self, server: &mut dyn ServerContext, id: &str) -> SdkResult<RollbackResult> {
        if self.lock().ledger.find(id).is_none() {
            return Ok(RollbackResult::NotFound);
        }
        let data_dir = server.data_dir().to_path_buf();
        match rollback_restore(&data_dir, id) {
            Ok(worlds) => Ok(RollbackResult::RolledBack(worlds)),
            Err(_) => Ok(RollbackResult::Unavailable),
        }
    }

    pub fn delete(
        &self,
        server: &mut dyn ServerContext,
        id: &str,
        plugin_name: &str,
    ) -> SdkResult<DeleteOutcome> {
        let (outcome, ops) = {
            let store = ScopedConfigStore::new(server.config(), plugin_name);
            self.delete_record(&store, id)?
        };
        let owner = self.lock().snapshot_owner.clone();
        if let Some(owner) = owner
            && let Some(host) = server.world_snapshot_host()
        {
            execute_host_ops(host, &owner, &ops);
        }
        Ok(outcome)
    }

    fn delete_record(
        &self,
        store: &dyn ConfigStore,
        id: &str,
    ) -> SdkResult<(DeleteOutcome, Vec<HostOp>)> {
        let (previous, ledger, removed, ops) = {
            let mut state = self.lock();
            if state.ledger.find(id).is_none() {
                return Ok((DeleteOutcome::NotFound, Vec::new()));
            }
            if state.ledger.pinned.contains(id) {
                return Ok((DeleteOutcome::Pinned, Vec::new()));
            }
            let Some(position) = state
                .ledger
                .records
                .iter()
                .position(|record| record.id == id)
            else {
                return Ok((DeleteOutcome::NotFound, Vec::new()));
            };
            let previous = state.ledger.clone();
            let removed = state.ledger.records.remove(position);
            let pending_jobs: Vec<SnapshotJobId> = state
                .pending
                .iter()
                .filter(|(_, pending)| pending.backup_id == id)
                .map(|(job, _)| *job)
                .collect();
            for job in &pending_jobs {
                state.pending.remove(job);
            }
            let mut ops: Vec<HostOp> = pending_jobs.into_iter().map(HostOp::Cancel).collect();
            for archive in &removed.archives {
                if let Some(job_id) = archive.job_id {
                    ops.push(HostOp::Remove(SnapshotJobId::new(job_id)));
                }
            }
            state.panel_revision = state.panel_revision.saturating_add(1);
            (previous, state.ledger.clone(), removed, ops)
        };
        if let Err(err) = write_ledger(store, &ledger) {
            self.lock().ledger = previous;
            return Err(err);
        }
        let _ = store.delete(&format!("snapshots/{id}.json"));
        Ok((DeleteOutcome::Deleted(removed), ops))
    }
}

struct ReservedBackup {
    id: String,
    label: String,
    created_at_ms: u64,
    previous_ledger: ManifestLedger,
}

#[derive(Default)]
struct PollEffect {
    processed: bool,
    ledger: Option<ManifestLedger>,
    ops: Vec<HostOp>,
    messages: Vec<String>,
}

impl PollEffect {
    fn with_ops(mut self, mut ops: Vec<HostOp>) -> Self {
        self.ops.append(&mut ops);
        self
    }
}

fn submit_requests(
    host: &mut dyn WorldSnapshotHost,
    owner: &SnapshotOwner,
    reserved: &ReservedBackup,
    worlds: &[String],
) -> Result<Vec<(SnapshotJobId, PendingJob)>, String> {
    let mut queued = Vec::new();
    for (index, world) in worlds.iter().enumerate() {
        let path = archive_path(&reserved.id, index, world);
        let request = WorldId::new(world.clone())
            .map_err(|err| format!("invalid world '{world}': {err}"))
            .and_then(|world_id| {
                SnapshotRequest::new(world_id, path.clone(), SnapshotFormat::TarGz)
                    .map_err(|err| format!("invalid snapshot request for '{world}': {err}"))
            });
        let request = match request {
            Ok(request) => request,
            Err(reason) => {
                for (job, _) in &queued {
                    let _ = host.cancel_snapshot(owner, *job);
                }
                return Err(reason);
            }
        };
        match host.snapshot_world(owner, request) {
            Ok(job) => queued.push((
                job,
                PendingJob {
                    backup_id: reserved.id.clone(),
                    world: world.clone(),
                    path,
                    attempts: 1,
                },
            )),
            Err(err) => {
                for (job, _) in &queued {
                    let _ = host.cancel_snapshot(owner, *job);
                }
                return Err(format!("failed to queue snapshot for '{world}': {err}"));
            }
        }
    }
    Ok(queued)
}

fn execute_host_ops(host: &mut dyn WorldSnapshotHost, owner: &SnapshotOwner, ops: &[HostOp]) {
    for op in ops {
        match op {
            HostOp::Cancel(job) => {
                let _ = host.cancel_snapshot(owner, *job);
            }
            HostOp::Remove(job) => {
                let _ = host.remove_snapshot_archive(owner, *job);
            }
        }
    }
}

fn wall_clock_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn count_to_f64(count: usize) -> f64 {
    f64::from(u32::try_from(count).unwrap_or(u32::MAX))
}

fn truncate_text(text: &str, max_chars: usize) -> String {
    if text.chars().count() <= max_chars {
        return text.to_owned();
    }
    let mut truncated: String = text.chars().take(max_chars).collect();
    truncated.push_str("...");
    truncated
}

fn read_config(store: &dyn ConfigStore) -> SdkResult<BackupConfig> {
    match store.load_raw(CONFIG_PATH)? {
        Some(raw) => {
            let config = serde_json::from_str::<BackupConfig>(&raw)
                .map_err(|err| SdkError::ConfigError(format!("invalid {CONFIG_PATH}: {err}")))?;
            config.validate()?;
            Ok(config)
        }
        None => {
            let config = BackupConfig::default();
            let payload = serde_json::to_string_pretty(&config)
                .map_err(|err| SdkError::ConfigError(err.to_string()))?;
            store.save_raw(CONFIG_PATH, &payload)?;
            Ok(config)
        }
    }
}

fn serialize_ledger(ledger: &ManifestLedger) -> SdkResult<String> {
    serde_json::to_string_pretty(ledger).map_err(|err| SdkError::ConfigError(err.to_string()))
}

fn write_ledger(store: &dyn ConfigStore, ledger: &ManifestLedger) -> SdkResult<()> {
    store.save_raw(MANIFEST_PATH, &serialize_ledger(ledger)?)
}

fn world_excluded(config: &BackupConfig, world: &str) -> bool {
    config
        .exclude_worlds
        .iter()
        .any(|excluded| excluded.eq_ignore_ascii_case(world))
}

fn resolve_worlds(configured: &[String], available: &[String]) -> Vec<String> {
    if !configured.is_empty() {
        return configured.to_vec();
    }
    let mut names: Vec<String> = available
        .iter()
        .map(|name| name.trim())
        .filter(|name| !name.is_empty())
        .map(str::to_owned)
        .collect();
    names.sort();
    names.dedup();
    if names.is_empty() {
        vec!["world".to_owned()]
    } else {
        names
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, VecDeque};

    use sunrise_plugin_sdk::config::MemoryConfigStore;
    use sunrise_plugin_sdk::error::SdkError;
    use sunrise_plugin_sdk::identity::WorldId;
    use sunrise_plugin_sdk::world_snapshot::{
        SnapshotArtifact, SnapshotError, SnapshotFormat, SnapshotJobId, SnapshotOutcome,
        SnapshotRequest, SnapshotResult,
    };

    use super::*;

    struct FakeSnapshotHost {
        next_job: u64,
        requests: Vec<SnapshotRequest>,
        queued_by_world: BTreeMap<String, Vec<SnapshotJobId>>,
        results: VecDeque<SnapshotResult>,
        cancelled: Vec<SnapshotJobId>,
        removed: Vec<SnapshotJobId>,
        reject_world: Option<String>,
        requeue_jobs: VecDeque<SnapshotJobId>,
    }

    impl FakeSnapshotHost {
        fn new() -> Self {
            Self {
                next_job: 1,
                requests: Vec::new(),
                queued_by_world: BTreeMap::new(),
                results: VecDeque::new(),
                cancelled: Vec::new(),
                removed: Vec::new(),
                reject_world: None,
                requeue_jobs: VecDeque::new(),
            }
        }

        fn next_requeued_job(&mut self) -> SnapshotJobId {
            if let Some(job) = self.requeue_jobs.pop_front() {
                return job;
            }
            let job = SnapshotJobId::new(self.next_job);
            self.next_job = self.next_job.saturating_add(1);
            job
        }
    }

    impl WorldSnapshotHost for FakeSnapshotHost {
        fn snapshot_world(
            &mut self,
            _owner: &SnapshotOwner,
            mut request: SnapshotRequest,
        ) -> SdkResult<SnapshotJobId> {
            if let Some(reject) = &self.reject_world
                && request.world.as_str() == reject
            {
                return Err(SdkError::PluginError("simulated queue failure".to_owned()));
            }
            let job = self.next_requeued_job();
            request.path = std::path::PathBuf::from("sunrise-backups").join(&request.path);
            self.requests.push(request.clone());
            self.queued_by_world
                .entry(request.world.as_str().to_owned())
                .or_default()
                .push(job);
            Ok(job)
        }

        fn take_snapshot_results(&mut self, _owner: &SnapshotOwner) -> Vec<SnapshotResult> {
            self.results.drain(..).collect()
        }

        fn cancel_snapshot(
            &mut self,
            _owner: &SnapshotOwner,
            job: SnapshotJobId,
        ) -> SdkResult<bool> {
            self.cancelled.push(job);
            Ok(true)
        }

        fn remove_snapshot_archive(
            &mut self,
            _owner: &SnapshotOwner,
            job: SnapshotJobId,
        ) -> SdkResult<bool> {
            self.removed.push(job);
            Ok(true)
        }
    }

    fn owner() -> Option<SnapshotOwner> {
        let mut host = sunrise_plugin_sdk::live_host::LiveServerHost::new();
        let ctx = host.plugin_context(crate::PLUGIN_NAME);
        Some(ctx.snapshot_owner())
    }

    fn artifact(
        job: SnapshotJobId,
        world: &str,
        size: u64,
        checksum: Option<&str>,
    ) -> Option<SnapshotArtifact> {
        let world_id = WorldId::new(world).ok()?;
        let mut artifact = SnapshotArtifact::new(
            job,
            world_id,
            format!("sunrise-backups/bk-000001/01-{world}.tar.gz"),
            SnapshotFormat::TarGz,
            size,
        );
        if let Some(checksum) = checksum {
            artifact = artifact.with_checksum(checksum);
        }
        Some(artifact)
    }

    fn service_with_config(config: &BackupConfig) -> (BackupService, MemoryConfigStore) {
        let store = MemoryConfigStore::new();
        let _ = store.save_raw(
            CONFIG_PATH,
            &serde_json::to_string(config).unwrap_or_default(),
        );
        let service = BackupService::new();
        assert!(service.load(&store).is_ok());
        if let Some(owner) = owner() {
            service.set_snapshot_owner(owner);
        }
        (service, store)
    }

    fn queue(
        service: &BackupService,
        store: &MemoryConfigStore,
        host: &mut FakeSnapshotHost,
        worlds: &[String],
    ) -> Option<BackupOutcome> {
        let owner = service.lock().snapshot_owner.clone()?;
        let config = service.config();
        let reserved = service.reserve_backup(&config, worlds, 100, None);
        match submit_requests(host, &owner, &reserved, worlds) {
            Ok(queued) => service.commit_queued(store, &reserved, queued).ok(),
            Err(reason) => service.finish_queue_failure(store, &reserved, reason).ok(),
        }
    }

    fn poll(
        service: &BackupService,
        store: &MemoryConfigStore,
        host: &mut FakeSnapshotHost,
    ) -> Vec<PollReport> {
        let owner = match service.lock().snapshot_owner.clone() {
            Some(owner) => owner,
            None => return Vec::new(),
        };
        let results = host.take_snapshot_results(&owner);
        let mut reports = Vec::new();
        for result in results {
            if let Ok(effect) = service.apply_snapshot_result(host, &owner, result, None) {
                if let Some(ledger) = &effect.ledger {
                    let _ = write_ledger(store, ledger);
                }
                execute_host_ops(host, &owner, &effect.ops);
                reports.push(PollReport {
                    processed: usize::from(effect.processed),
                    messages: effect.messages,
                });
            }
        }
        reports
    }

    #[test]
    fn resolve_worlds_prefers_configured_then_server_worlds() {
        assert_eq!(
            resolve_worlds(&["custom".to_owned()], &["world".to_owned()]),
            vec!["custom".to_owned()]
        );
        assert_eq!(
            resolve_worlds(
                &[],
                &["nether".to_owned(), "world".to_owned(), "world".to_owned()]
            ),
            vec!["nether".to_owned(), "world".to_owned()]
        );
        assert_eq!(resolve_worlds(&[], &[]), vec!["world".to_owned()]);
    }

    #[test]
    fn queue_creates_pending_record_and_poll_completes_with_archive() {
        let config = BackupConfig {
            broadcast_alerts: false,
            ..BackupConfig::default()
        };
        let (service, store) = service_with_config(&config);
        let mut host = FakeSnapshotHost::new();
        let worlds = vec!["world".to_owned(), "nether".to_owned()];
        let outcome = queue(&service, &store, &mut host, &worlds);
        let Some(outcome) = outcome else {
            panic!("queue should succeed");
        };
        assert_eq!(outcome.record.status, BackupStatus::Pending);
        assert_eq!(host.requests.len(), 2);
        assert_eq!(host.requests[0].format, SnapshotFormat::TarGz);
        assert!(
            host.requests[0]
                .path
                .to_string_lossy()
                .ends_with("bk-000001/01-world.tar.gz")
        );

        let digest = "a".repeat(64);
        let Some(job_world) = host
            .queued_by_world
            .get("world")
            .and_then(|jobs| jobs.first())
            .copied()
        else {
            panic!("world job should exist");
        };
        let Some(art_world) = artifact(job_world, "world", 10, Some(&digest)) else {
            panic!("artifact should build");
        };
        host.results.push_back(SnapshotResult::new(
            job_world,
            SnapshotOutcome::Completed(art_world),
        ));
        let reports = poll(&service, &store, &mut host);
        assert_eq!(reports.len(), 1);
        assert_eq!(service.records()[0].status, BackupStatus::Pending);

        let Some(job_nether) = host
            .queued_by_world
            .get("nether")
            .and_then(|jobs| jobs.first())
            .copied()
        else {
            panic!("nether job should exist");
        };
        let Some(art_nether) = artifact(job_nether, "nether", 20, Some(&digest)) else {
            panic!("artifact should build");
        };
        host.results.push_back(SnapshotResult::new(
            job_nether,
            SnapshotOutcome::Completed(art_nether),
        ));
        let reports = poll(&service, &store, &mut host);
        assert_eq!(reports.len(), 1);
        let records = service.records();
        assert_eq!(records[0].status, BackupStatus::Completed);
        assert_eq!(records[0].size_bytes, 30);
        assert_eq!(records[0].archives.len(), 2);
        assert_eq!(service.pending_job_count(), 0);
    }

    #[test]
    fn busy_results_retry_then_complete() {
        let config = BackupConfig {
            broadcast_alerts: false,
            ..BackupConfig::default()
        };
        let (service, store) = service_with_config(&config);
        let mut host = FakeSnapshotHost::new();
        let worlds = vec!["world".to_owned()];
        assert!(queue(&service, &store, &mut host, &worlds).is_some());
        let Some(job) = host
            .queued_by_world
            .get("world")
            .and_then(|jobs| jobs.first())
            .copied()
        else {
            panic!("job should exist");
        };
        let retry_job = SnapshotJobId::new(99);
        host.requeue_jobs.push_back(retry_job);
        host.results.push_back(SnapshotResult::new(
            job,
            SnapshotOutcome::Failed(SnapshotError::Busy("save overlapped".to_owned())),
        ));
        let _ = poll(&service, &store, &mut host);
        assert_eq!(host.requests.len(), 2);
        assert_eq!(service.records()[0].status, BackupStatus::Pending);
        assert_eq!(
            service.lock().pending.get(&retry_job).map(|p| p.attempts),
            Some(2)
        );

        let digest = "b".repeat(64);
        let Some(art) = artifact(retry_job, "world", 8, Some(&digest)) else {
            panic!("artifact should build");
        };
        host.results.push_back(SnapshotResult::new(
            retry_job,
            SnapshotOutcome::Completed(art),
        ));
        let _ = poll(&service, &store, &mut host);
        assert_eq!(service.records()[0].status, BackupStatus::Completed);
    }

    #[test]
    fn busy_retries_are_bounded_and_failure_marks_record() {
        let config = BackupConfig {
            broadcast_alerts: false,
            ..BackupConfig::default()
        };
        let (service, store) = service_with_config(&config);
        let mut host = FakeSnapshotHost::new();
        let worlds = vec!["world".to_owned()];
        assert!(queue(&service, &store, &mut host, &worlds).is_some());
        let Some(mut job) = host
            .queued_by_world
            .get("world")
            .and_then(|jobs| jobs.first())
            .copied()
        else {
            panic!("job should exist");
        };
        for attempt in 0..MAX_BUSY_RETRIES {
            let next = SnapshotJobId::new(100 + u64::from(attempt));
            host.requeue_jobs.push_back(next);
            host.results.push_back(SnapshotResult::new(
                job,
                SnapshotOutcome::Failed(SnapshotError::Busy("save overlapped".to_owned())),
            ));
            let _ = poll(&service, &store, &mut host);
            job = next;
        }
        host.results.push_back(SnapshotResult::new(
            job,
            SnapshotOutcome::Failed(SnapshotError::Busy("save overlapped".to_owned())),
        ));
        let _ = poll(&service, &store, &mut host);
        let records = service.records();
        assert_eq!(records[0].status, BackupStatus::Failed);
        assert!(
            records[0]
                .error
                .as_deref()
                .is_some_and(|err| err.contains("busy"))
        );
    }

    #[test]
    fn failed_and_corrupt_snapshots_mark_backup_failed() {
        let config = BackupConfig {
            broadcast_alerts: false,
            ..BackupConfig::default()
        };
        let (service, store) = service_with_config(&config);
        let mut host = FakeSnapshotHost::new();
        let worlds = vec!["world".to_owned()];
        assert!(queue(&service, &store, &mut host, &worlds).is_some());
        let Some(job) = host
            .queued_by_world
            .get("world")
            .and_then(|jobs| jobs.first())
            .copied()
        else {
            panic!("job should exist");
        };
        host.results.push_back(SnapshotResult::new(
            job,
            SnapshotOutcome::Failed(SnapshotError::Io("disk full".to_owned())),
        ));
        let _ = poll(&service, &store, &mut host);
        assert_eq!(service.records()[0].status, BackupStatus::Failed);
        assert!(host.cancelled.contains(&job));

        assert!(queue(&service, &store, &mut host, &worlds).is_some());
        let Some(job) = host
            .queued_by_world
            .get("world")
            .and_then(|jobs| jobs.last())
            .copied()
        else {
            panic!("second job should exist");
        };
        let Some(corrupt) = artifact(job, "world", 12, Some("not-a-sha")) else {
            panic!("artifact should build");
        };
        host.results.push_back(SnapshotResult::new(
            job,
            SnapshotOutcome::Completed(corrupt),
        ));
        let _ = poll(&service, &store, &mut host);
        let records = service.records();
        assert_eq!(records[1].status, BackupStatus::Failed);
        assert!(records[1].archives.is_empty());
        assert!(host.removed.contains(&job));
    }

    #[test]
    fn queue_failure_cancels_partial_requests() {
        let config = BackupConfig {
            broadcast_alerts: false,
            ..BackupConfig::default()
        };
        let (service, store) = service_with_config(&config);
        let mut host = FakeSnapshotHost::new();
        host.reject_world = Some("nether".to_owned());
        let worlds = vec!["world".to_owned(), "nether".to_owned()];
        let outcome = queue(&service, &store, &mut host, &worlds);
        let Some(outcome) = outcome else {
            panic!("queue failure should record outcome");
        };
        assert_eq!(outcome.record.status, BackupStatus::Failed);
        assert_eq!(host.cancelled.len(), 1);
        assert_eq!(service.pending_job_count(), 0);
    }

    #[test]
    fn retention_prunes_oldest_unpinned_and_removes_archives() {
        let config = BackupConfig {
            max_backups: 1,
            broadcast_alerts: false,
            ..BackupConfig::default()
        };
        let (service, store) = service_with_config(&config);
        let mut host = FakeSnapshotHost::new();
        let worlds = vec!["world".to_owned()];
        let digest = "c".repeat(64);

        assert!(queue(&service, &store, &mut host, &worlds).is_some());
        let Some(first_job) = host
            .queued_by_world
            .get("world")
            .and_then(|jobs| jobs.first())
            .copied()
        else {
            panic!("first job should exist");
        };
        let Some(first_art) = artifact(first_job, "world", 10, Some(&digest)) else {
            panic!("artifact should build");
        };
        host.results.push_back(SnapshotResult::new(
            first_job,
            SnapshotOutcome::Completed(first_art),
        ));
        let _ = poll(&service, &store, &mut host);
        assert!(matches!(
            service.pin(&store, "bk-000001"),
            Ok(PinOutcome::Pinned)
        ));

        assert!(queue(&service, &store, &mut host, &worlds).is_some());
        let Some(second_job) = host
            .queued_by_world
            .get("world")
            .and_then(|jobs| jobs.get(1))
            .copied()
        else {
            panic!("second job should exist");
        };
        let Some(second_art) = artifact(second_job, "world", 10, Some(&digest)) else {
            panic!("artifact should build");
        };
        host.results.push_back(SnapshotResult::new(
            second_job,
            SnapshotOutcome::Completed(second_art),
        ));
        let _ = poll(&service, &store, &mut host);
        assert_eq!(service.records().len(), 2);

        assert!(queue(&service, &store, &mut host, &worlds).is_some());
        let Some(third_job) = host
            .queued_by_world
            .get("world")
            .and_then(|jobs| jobs.get(2))
            .copied()
        else {
            panic!("third job should exist");
        };
        let Some(third_art) = artifact(third_job, "world", 10, Some(&digest)) else {
            panic!("artifact should build");
        };
        host.results.push_back(SnapshotResult::new(
            third_job,
            SnapshotOutcome::Completed(third_art),
        ));
        let _ = poll(&service, &store, &mut host);
        let records = service.records();
        assert_eq!(records.len(), 2);
        assert!(records.iter().any(|record| record.id == "bk-000001"));
        assert!(records.iter().any(|record| record.id == "bk-000003"));
        assert!(records.iter().all(|record| record.id != "bk-000002"));
        assert!(host.removed.contains(&second_job));
    }

    #[test]
    fn delete_removes_archives_and_legacy_bundle() {
        let config = BackupConfig {
            broadcast_alerts: false,
            ..BackupConfig::default()
        };
        let (service, store) = service_with_config(&config);
        let mut host = FakeSnapshotHost::new();
        let worlds = vec!["world".to_owned()];
        assert!(queue(&service, &store, &mut host, &worlds).is_some());
        let Some(job) = host
            .queued_by_world
            .get("world")
            .and_then(|jobs| jobs.first())
            .copied()
        else {
            panic!("job should exist");
        };
        let digest = "d".repeat(64);
        let Some(art) = artifact(job, "world", 10, Some(&digest)) else {
            panic!("artifact should build");
        };
        host.results
            .push_back(SnapshotResult::new(job, SnapshotOutcome::Completed(art)));
        let _ = poll(&service, &store, &mut host);
        let _ = store.save_raw("snapshots/bk-000001.json", "legacy");
        let (outcome, ops) = match service.delete_record(&store, "bk-000001") {
            Ok(value) => value,
            Err(_) => panic!("delete should succeed"),
        };
        assert!(matches!(outcome, DeleteOutcome::Deleted(_)));
        if let Some(owner) = service.lock().snapshot_owner.clone() {
            execute_host_ops(&mut host, &owner, &ops);
        }
        assert!(host.removed.contains(&job));
        assert!(!store.exists("snapshots/bk-000001.json"));
    }

    #[test]
    fn admin_panel_descriptor_reports_status_history_and_actions() {
        let config = BackupConfig {
            broadcast_alerts: false,
            ..BackupConfig::default()
        };
        let (service, store) = service_with_config(&config);
        let mut host = FakeSnapshotHost::new();
        let worlds = vec!["world".to_owned()];
        assert!(queue(&service, &store, &mut host, &worlds).is_some());
        let Some(job) = host
            .queued_by_world
            .get("world")
            .and_then(|jobs| jobs.first())
            .copied()
        else {
            panic!("job should exist");
        };
        let digest = "e".repeat(64);
        let Some(art) = artifact(job, "world", 16, Some(&digest)) else {
            panic!("artifact should build");
        };
        host.results
            .push_back(SnapshotResult::new(job, SnapshotOutcome::Completed(art)));
        let _ = poll(&service, &store, &mut host);

        let panel = service.panel_descriptor();
        assert_eq!(panel.id, PANEL_ID);
        assert!(panel.widgets.iter().any(|widget| matches!(
            widget,
            PanelWidget::Table { rows, .. } if rows.iter().any(|row| row.contains(&"bk-000001".to_owned()))
        )));
        assert!(panel.widgets.iter().any(|widget| matches!(
            widget,
            PanelWidget::Metric { label, value, .. } if label == "stored" && *value == 1.0
        )));
        assert!(
            panel
                .evidence
                .iter()
                .any(|evidence| evidence.kind == "manifest")
        );
        let actions = BackupService::panel_actions();
        assert!(actions.iter().any(|spec| spec.action == "refresh"));
        assert!(
            actions
                .iter()
                .any(|spec| spec.action == "pin" && spec.payload == "backup_id")
        );
        assert!(
            actions
                .iter()
                .any(|spec| spec.action == "delete" && spec.payload == "backup_id")
        );
    }

    #[test]
    fn interrupted_pending_records_fail_on_reload() {
        let config = BackupConfig {
            broadcast_alerts: false,
            ..BackupConfig::default()
        };
        let (service, store) = service_with_config(&config);
        let mut host = FakeSnapshotHost::new();
        let worlds = vec!["world".to_owned()];
        assert!(queue(&service, &store, &mut host, &worlds).is_some());
        let reloaded = BackupService::new();
        assert!(reloaded.load(&store).is_ok());
        let records = reloaded.records();
        assert_eq!(records[0].status, BackupStatus::Failed);
        assert!(
            records[0]
                .error
                .as_deref()
                .is_some_and(|err| err.contains("interrupted"))
        );
    }

    #[test]
    fn manifest_failure_rolls_back_queued_backup() {
        struct FailingManifestStore {
            inner: MemoryConfigStore,
        }
        impl ConfigStore for FailingManifestStore {
            fn load_raw(&self, path: &str) -> SdkResult<Option<String>> {
                self.inner.load_raw(path)
            }
            fn save_raw(&self, path: &str, contents: &str) -> SdkResult<()> {
                if path == MANIFEST_PATH {
                    return Err(SdkError::ConfigError("manifest write failed".to_owned()));
                }
                self.inner.save_raw(path, contents)
            }
            fn exists(&self, path: &str) -> bool {
                self.inner.exists(path)
            }
            fn delete(&self, path: &str) -> SdkResult<bool> {
                self.inner.delete(path)
            }
        }
        let inner = MemoryConfigStore::new();
        let store = FailingManifestStore { inner };
        let service = BackupService::new();
        assert!(service.load(&store).is_err());
        service.lock().config = BackupConfig::default();
        service.lock().ledger = ManifestLedger::default();
        if let Some(owner) = owner() {
            service.set_snapshot_owner(owner);
        }
        let mut host = FakeSnapshotHost::new();
        let worlds = vec!["world".to_owned()];
        let owner = match service.lock().snapshot_owner.clone() {
            Some(owner) => owner,
            None => panic!("owner should exist"),
        };
        let config = service.config();
        let reserved = service.reserve_backup(&config, &worlds, 10, None);
        let Some(queued) = submit_requests(&mut host, &owner, &reserved, &worlds).ok() else {
            panic!("requests should queue");
        };
        assert!(service.commit_queued(&store, &reserved, queued).is_err());
        assert!(service.records().is_empty());
        assert_eq!(service.pending_job_count(), 0);
    }
}
