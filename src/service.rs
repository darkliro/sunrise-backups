use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use sunrise_plugin_sdk::component::Component;
use sunrise_plugin_sdk::config::{ConfigStore, FileConfigStore, ScopedConfigStore};
use sunrise_plugin_sdk::error::{SdkError, SdkResult};
use sunrise_plugin_sdk::folia::{FoliaOwner, FoliaSchedulerHandle, FoliaTaskId, FoliaTaskTarget};
use sunrise_plugin_sdk::server::ServerContext;

use crate::config::{BackupConfig, CONFIG_PATH, MANIFEST_PATH};
use crate::model::{BackupRecord, BackupStatus, LEDGER_VERSION, ManifestLedger};
use crate::snapshot::{build_snapshot_bundle, snapshot_path};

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
pub struct BackupStatusSummary {
    pub config: BackupConfig,
    pub total_records: usize,
    pub pinned_records: usize,
    pub latest: Option<BackupRecord>,
    pub scheduled: bool,
}

struct ServiceState {
    config: BackupConfig,
    ledger: ManifestLedger,
    owner: Option<FoliaOwner>,
    task: Option<FoliaTaskId>,
    last_timestamp_ms: u64,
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
                last_timestamp_ms: 0,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, ServiceState> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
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
    pub fn status(&self) -> BackupStatusSummary {
        let state = self.lock();
        BackupStatusSummary {
            config: state.config.clone(),
            total_records: state.ledger.len(),
            pinned_records: state.ledger.pinned_count(),
            latest: state.ledger.latest().cloned(),
            scheduled: state.task.is_some(),
        }
    }

    pub fn load(&self, store: &dyn ConfigStore) -> SdkResult<()> {
        let config = read_config(store)?;
        let ledger = match store.load_raw(MANIFEST_PATH)? {
            Some(raw) => {
                let mut ledger = serde_json::from_str::<ManifestLedger>(&raw).map_err(|err| {
                    SdkError::ConfigError(format!("invalid {MANIFEST_PATH}: {err}"))
                })?;
                if ledger.version != LEDGER_VERSION {
                    return Err(SdkError::ConfigError(format!(
                        "unsupported manifest version {} (expected {LEDGER_VERSION})",
                        ledger.version
                    )));
                }
                ledger.validate().map_err(SdkError::ConfigError)?;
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
        self.lock().config = config.clone();
        Ok(config)
    }

    pub fn start_scheduler(
        self: &Arc<Self>,
        owner: FoliaOwner,
        server: &mut dyn ServerContext,
        plugin_name: &str,
    ) -> SdkResult<()> {
        let interval = self.lock().config.interval_ticks;
        let service = Arc::clone(self);
        let plugin = plugin_name.to_owned();
        let task_owner = owner.clone();
        let task = server.global_scheduler_mut().run_at_fixed_rate(
            &owner,
            interval,
            interval,
            Box::new(move |server, _handle| {
                if let Err(err) = service.schedule_backup(server, &task_owner, &plugin, None) {
                    server.logger().warn(
                        crate::PLUGIN_NAME,
                        &format!("scheduled backup failed: {err}"),
                    );
                }
            }),
        )?;
        let mut state = self.lock();
        state.owner = Some(owner);
        state.task = Some(task);
        Ok(())
    }

    pub fn stop_scheduler(&self, server: &mut dyn ServerContext) -> SdkResult<()> {
        let (owner, task) = {
            let mut state = self.lock();
            (state.owner.take(), state.task.take())
        };
        let (Some(owner), Some(task)) = (owner, task) else {
            return Ok(());
        };
        server.global_scheduler_mut().cancel(&owner, task)
    }

    pub fn reschedule(
        self: &Arc<Self>,
        server: &mut dyn ServerContext,
        plugin_name: &str,
    ) -> SdkResult<()> {
        let interval = self.lock().config.interval_ticks;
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
        let task_owner = owner.clone();
        let task = server.global_scheduler_mut().run_at_fixed_rate(
            &owner,
            interval,
            interval,
            Box::new(move |server, _handle| {
                if let Err(err) = service.schedule_backup(server, &task_owner, &plugin, None) {
                    server.logger().warn(
                        crate::PLUGIN_NAME,
                        &format!("scheduled backup failed: {err}"),
                    );
                }
            }),
        )?;
        self.lock().task = Some(task);
        Ok(())
    }

    fn schedule_backup(
        self: &Arc<Self>,
        server: &mut dyn ServerContext,
        owner: &FoliaOwner,
        plugin_name: &str,
        label: Option<String>,
    ) -> SdkResult<()> {
        let config = self.config();
        let available: Vec<String> = server
            .world_ids()
            .into_iter()
            .map(|world| world.as_str().to_owned())
            .collect();
        let worlds = resolve_worlds(&config.worlds, &available);
        let explicit_label = normalize_label(label);
        if config.broadcast_alerts {
            server.broadcast(&Component::text(format!(
                "[Backups] Starting snapshot of {}...",
                worlds.join(", ")
            )));
        }
        let service = Arc::clone(self);
        let plugin = plugin_name.to_owned();
        let data_dir = server.data_dir().to_path_buf();
        server.async_scheduler_mut().run_now(
            owner,
            Box::new(move |handle: &FoliaSchedulerHandle| {
                run_scheduled_backup(
                    service,
                    handle,
                    data_dir,
                    plugin,
                    config,
                    worlds,
                    explicit_label,
                );
            }),
        )?;
        Ok(())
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
        let worlds = resolve_worlds(&config.worlds, &available);
        let now_ms = wall_clock_ms();
        let explicit_label = normalize_label(label);
        if config.broadcast_alerts {
            server.broadcast(&Component::text(format!(
                "[Backups] Starting snapshot of {}...",
                worlds.join(", ")
            )));
        }
        let result = {
            let store = ScopedConfigStore::new(server.config(), plugin_name);
            self.perform_backup_inner(&store, &config, worlds, now_ms, explicit_label)
                .map(|(outcome, _bundle)| outcome)
        };
        match result {
            Ok(outcome) if outcome.record.status == BackupStatus::Completed => {
                if config.broadcast_alerts {
                    server.broadcast(&Component::text(format!(
                        "[Backups] Snapshot {} completed ({} bytes, {} records tracked).",
                        outcome.record.id, outcome.record.size_bytes, outcome.total_records
                    )));
                }
                Ok(outcome)
            }
            Ok(outcome) => {
                if config.broadcast_alerts {
                    server.broadcast(&Component::text(format!(
                        "[Backups] Snapshot {} failed ({}).",
                        outcome.record.id, outcome.record.status
                    )));
                }
                Ok(outcome)
            }
            Err(err) => {
                if config.broadcast_alerts {
                    server.broadcast(&Component::text(format!(
                        "[Backups] Snapshot failed: {err}"
                    )));
                }
                Err(err)
            }
        }
    }

    pub fn perform_backup(
        &self,
        store: &dyn ConfigStore,
        config: &BackupConfig,
        worlds: Vec<String>,
        now_ms: u64,
        label: Option<String>,
    ) -> SdkResult<BackupOutcome> {
        self.perform_backup_inner(store, config, worlds, now_ms, label)
            .map(|(outcome, _bundle)| outcome)
    }

    fn perform_backup_inner(
        &self,
        store: &dyn ConfigStore,
        config: &BackupConfig,
        worlds: Vec<String>,
        now_ms: u64,
        label: Option<String>,
    ) -> SdkResult<(BackupOutcome, Option<String>)> {
        let reserved = {
            let mut state = self.lock();
            let previous = state.ledger.clone();
            let created_at_ms = now_ms.max(state.last_timestamp_ms.saturating_add(1));
            state.last_timestamp_ms = created_at_ms;
            let (sequence, id) = state.ledger.allocate_id();
            let label =
                label.unwrap_or_else(|| format!("{}{:06}", config.backup_label_prefix, sequence));
            let record = BackupRecord {
                id: id.clone(),
                label: label.clone(),
                created_at_ms,
                worlds: worlds.clone(),
                size_bytes: 0,
                status: BackupStatus::Completed,
            };
            state.ledger.records.push(record);
            let pruned = state.ledger.prune(config.max_backups);
            ReservedBackup {
                id,
                label,
                created_at_ms,
                previous_ledger: previous,
                pruned,
            }
        };

        let built = build_snapshot_bundle(
            &reserved.id,
            &reserved.label,
            reserved.created_at_ms,
            &worlds,
            config,
        );
        let (status, size_bytes, bundle_json) = match built {
            Ok(json) => match store.save_raw(&snapshot_path(&reserved.id), &json) {
                Ok(()) => {
                    let size = u64::try_from(json.len()).unwrap_or(u64::MAX);
                    (BackupStatus::Completed, size, Some(json))
                }
                Err(_) => (BackupStatus::Failed, 0, None),
            },
            Err(_) => (BackupStatus::Failed, 0, None),
        };

        let (record, ledger, total_records) = {
            let mut state = self.lock();
            let record = match state
                .ledger
                .records
                .iter_mut()
                .find(|record| record.id == reserved.id)
            {
                Some(record) => {
                    record.status = status;
                    record.size_bytes = size_bytes;
                    record.clone()
                }
                None => BackupRecord {
                    id: reserved.id.clone(),
                    label: reserved.label.clone(),
                    created_at_ms: reserved.created_at_ms,
                    worlds: worlds.clone(),
                    size_bytes,
                    status,
                },
            };
            let total = state.ledger.len();
            (record, state.ledger.clone(), total)
        };

        if let Err(err) = write_ledger(store, &ledger) {
            let mut state = self.lock();
            state.ledger = reserved.previous_ledger;
            if bundle_json.is_some() {
                let _ = store.delete(&snapshot_path(&reserved.id));
            }
            return Err(err);
        }
        for pruned in &reserved.pruned {
            let _ = store.delete(&snapshot_path(&pruned.id));
        }
        Ok((
            BackupOutcome {
                record,
                pruned: reserved.pruned,
                total_records,
            },
            bundle_json,
        ))
    }

    fn mark_failed(&self, store: &dyn ConfigStore, id: &str) -> SdkResult<()> {
        let (changed, ledger) = {
            let mut state = self.lock();
            let changed = match state
                .ledger
                .records
                .iter_mut()
                .find(|record| record.id == id)
            {
                Some(record) if record.status != BackupStatus::Failed => {
                    record.status = BackupStatus::Failed;
                    record.size_bytes = 0;
                    true
                }
                _ => false,
            };
            (changed, state.ledger.clone())
        };
        if changed {
            write_ledger(store, &ledger)?;
        }
        Ok(())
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
            (previous, state.ledger.clone())
        };
        if let Err(err) = write_ledger(store, &ledger) {
            self.lock().ledger = previous;
            return Err(err);
        }
        Ok(UnpinOutcome::Unpinned)
    }

    pub fn delete(&self, store: &dyn ConfigStore, id: &str) -> SdkResult<DeleteOutcome> {
        let (previous, ledger, removed) = {
            let mut state = self.lock();
            if state.ledger.find(id).is_none() {
                return Ok(DeleteOutcome::NotFound);
            }
            if state.ledger.pinned.contains(id) {
                return Ok(DeleteOutcome::Pinned);
            }
            let Some(position) = state
                .ledger
                .records
                .iter()
                .position(|record| record.id == id)
            else {
                return Ok(DeleteOutcome::NotFound);
            };
            let previous = state.ledger.clone();
            let removed = state.ledger.records.remove(position);
            (previous, state.ledger.clone(), removed)
        };
        if let Err(err) = store.delete(&snapshot_path(&removed.id)) {
            self.lock().ledger = previous;
            return Err(err);
        }
        if let Err(err) = write_ledger(store, &ledger) {
            self.lock().ledger = previous;
            return Err(err);
        }
        Ok(DeleteOutcome::Deleted(removed))
    }
}

struct ReservedBackup {
    id: String,
    label: String,
    created_at_ms: u64,
    previous_ledger: ManifestLedger,
    pruned: Vec<BackupRecord>,
}

fn run_scheduled_backup(
    service: Arc<BackupService>,
    handle: &FoliaSchedulerHandle,
    data_dir: std::path::PathBuf,
    plugin: String,
    config: BackupConfig,
    worlds: Vec<String>,
    label: Option<String>,
) {
    let file_store = FileConfigStore::new(data_dir);
    let store = ScopedConfigStore::new(&file_store, &plugin);
    let now_ms = wall_clock_ms();
    let result = service.perform_backup_inner(&store, &config, worlds, now_ms, label);
    match result {
        Ok((outcome, bundle_json)) => {
            let pruned_ids: Vec<String> = outcome
                .pruned
                .iter()
                .map(|record| record.id.clone())
                .collect();
            let continuation_service = Arc::clone(&service);
            let continuation_plugin = plugin.clone();
            let alerts = config.broadcast_alerts;
            let _ = handle.submit(
                FoliaTaskTarget::Global,
                Box::new(move |server| {
                    let host_store =
                        ScopedConfigStore::new(server.config(), &continuation_plugin);
                    if let Some(bundle) = bundle_json.as_deref()
                        && let Err(err) =
                            host_store.save_raw(&snapshot_path(&outcome.record.id), bundle)
                    {
                        if let Err(mark_err) =
                            continuation_service.mark_failed(&host_store, &outcome.record.id)
                        {
                            server.logger().warn(
                                crate::PLUGIN_NAME,
                                &format!("failed to persist failed backup state: {mark_err}"),
                            );
                        }
                        server.logger().warn(
                            crate::PLUGIN_NAME,
                            &format!("failed to persist snapshot archive: {err}"),
                        );
                    }
                    for id in &pruned_ids {
                        let _ = host_store.delete(&snapshot_path(id));
                    }
                    if let Err(err) = continuation_service.flush(&host_store) {
                        server.logger().warn(
                            crate::PLUGIN_NAME,
                            &format!("failed to persist backup manifest: {err}"),
                        );
                    }
                    if alerts {
                        let final_record = continuation_service
                            .records()
                            .into_iter()
                            .find(|record| record.id == outcome.record.id);
                        match final_record {
                            Some(record) if record.status == BackupStatus::Completed => {
                                server.broadcast(&Component::text(format!(
                                    "[Backups] Snapshot {} completed ({} bytes, {} records tracked).",
                                    record.id, record.size_bytes, outcome.total_records
                                )));
                            }
                            Some(record) => {
                                server.broadcast(&Component::text(format!(
                                    "[Backups] Snapshot {} failed ({}).",
                                    record.id, record.status
                                )));
                            }
                            None => {}
                        }
                    }
                }),
            );
        }
        Err(err) => {
            let alerts = config.broadcast_alerts;
            let _ = handle.submit(
                FoliaTaskTarget::Global,
                Box::new(move |server| {
                    if alerts {
                        server.broadcast(&Component::text(format!(
                            "[Backups] Snapshot failed: {err}"
                        )));
                    }
                    server.logger().warn(
                        crate::PLUGIN_NAME,
                        &format!("scheduled backup failed: {err}"),
                    );
                }),
            );
        }
    }
}

fn wall_clock_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

fn normalize_label(label: Option<String>) -> Option<String> {
    label.and_then(|value| {
        let trimmed = value.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_owned())
        }
    })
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
    use std::collections::BTreeMap;

    use sunrise_plugin_sdk::config::MemoryConfigStore;
    use sunrise_plugin_sdk::error::SdkError;

    use super::*;

    struct FailingSnapshotStore {
        inner: MemoryConfigStore,
    }

    impl ConfigStore for FailingSnapshotStore {
        fn load_raw(&self, path: &str) -> SdkResult<Option<String>> {
            self.inner.load_raw(path)
        }

        fn save_raw(&self, path: &str, contents: &str) -> SdkResult<()> {
            if path.starts_with("snapshots/") {
                return Err(SdkError::ConfigError(
                    "simulated archive failure".to_owned(),
                ));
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
    fn backup_writes_real_snapshot_bundle_and_delete_removes_it() {
        let store = MemoryConfigStore::new();
        let service = BackupService::new();
        assert!(service.load(&store).is_ok());
        let config = BackupConfig::default();
        let outcome = service
            .perform_backup(&store, &config, vec!["world".to_owned()], 10, None)
            .ok();
        let Some(outcome) = outcome else {
            panic!("backup should succeed");
        };
        assert_eq!(outcome.record.status, BackupStatus::Completed);
        let Some(raw) = store.load_raw("snapshots/bk-000001.json").ok().flatten() else {
            panic!("snapshot bundle should exist");
        };
        assert_eq!(outcome.record.size_bytes, raw.len() as u64);
        let parsed = serde_json::from_str::<crate::snapshot::SnapshotBundle>(&raw).ok();
        let Some(bundle) = parsed else {
            panic!("snapshot bundle should parse");
        };
        assert_eq!(bundle.id, "bk-000001");
        assert_eq!(bundle.payload.worlds.len(), 1);
        assert_eq!(bundle.payload.config, config);
        assert!(matches!(
            service.delete(&store, "bk-000001"),
            Ok(DeleteOutcome::Deleted(_))
        ));
        assert!(!store.exists("snapshots/bk-000001.json"));
    }

    #[test]
    fn snapshot_write_failure_records_failed_status() {
        let store = FailingSnapshotStore {
            inner: MemoryConfigStore::new(),
        };
        let service = BackupService::new();
        assert!(service.load(&store).is_ok());
        let config = BackupConfig::default();
        let outcome = service
            .perform_backup(&store, &config, vec!["world".to_owned()], 10, None)
            .ok();
        let Some(outcome) = outcome else {
            panic!("failure should still produce a record");
        };
        assert_eq!(outcome.record.status, BackupStatus::Failed);
        assert_eq!(outcome.record.size_bytes, 0);
        let records = service.records();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].status, BackupStatus::Failed);
        let raw = store.load_raw(MANIFEST_PATH).ok().flatten();
        let Some(raw) = raw else {
            panic!("manifest should be persisted");
        };
        let parsed = serde_json::from_str::<ManifestLedger>(&raw).ok();
        let Some(ledger) = parsed else {
            panic!("manifest should parse");
        };
        assert_eq!(ledger.records[0].status, BackupStatus::Failed);
    }

    #[test]
    fn timestamps_are_monotonic_across_restart_even_with_earlier_clock() {
        let store = MemoryConfigStore::new();
        let config = BackupConfig::default();
        let worlds = vec!["world".to_owned()];
        let first_service = BackupService::new();
        assert!(first_service.load(&store).is_ok());
        let first = first_service
            .perform_backup(&store, &config, worlds.clone(), 5_000, None)
            .ok();
        let Some(first) = first else {
            panic!("first backup should succeed");
        };
        assert_eq!(first.record.created_at_ms, 5_000);

        let restarted = BackupService::new();
        assert!(restarted.load(&store).is_ok());
        let second = restarted
            .perform_backup(&store, &config, worlds, 1_000, None)
            .ok();
        let Some(second) = second else {
            panic!("second backup should succeed");
        };
        assert_eq!(second.record.created_at_ms, 5_001);
        let latest = restarted.status().latest;
        assert_eq!(
            latest.as_ref().map(|record| record.id.as_str()),
            Some("bk-000002")
        );
    }

    #[test]
    fn manifest_failure_rolls_back_and_removes_snapshot() {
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
        let mut entries = BTreeMap::new();
        entries.insert(
            CONFIG_PATH.to_owned(),
            serde_json::to_string(&BackupConfig::default()).unwrap_or_default(),
        );
        let inner = MemoryConfigStore::with_entries(entries);
        let store = FailingManifestStore { inner };
        let service = BackupService::new();
        // load writes no manifest because the entry is absent; emulate already-loaded state.
        assert!(service.load(&store).is_err());
        service.lock().config = BackupConfig::default();
        service.lock().ledger = ManifestLedger::default();
        let result = service.perform_backup(
            &store,
            &BackupConfig::default(),
            vec!["world".to_owned()],
            10,
            None,
        );
        assert!(result.is_err());
        assert!(service.records().is_empty());
        assert!(!store.exists("snapshots/bk-000001.json"));
    }
}
