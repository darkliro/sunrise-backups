use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, MutexGuard};

use sunrise_plugin_sdk::component::Component;
use sunrise_plugin_sdk::config::{ConfigStore, ScopedConfigStore};
use sunrise_plugin_sdk::error::{SdkError, SdkResult};
use sunrise_plugin_sdk::folia::{FoliaOwner, FoliaTaskId};
use sunrise_plugin_sdk::server::ServerContext;

use crate::config::{BackupConfig, CONFIG_PATH, MANIFEST_PATH};
use crate::model::{BackupRecord, BackupStatus, LEDGER_VERSION, ManifestLedger};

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
        let mut state = self.lock();
        state.config = config;
        state.ledger = ledger;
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
        let task = server.global_scheduler_mut().run_at_fixed_rate(
            &owner,
            interval,
            interval,
            Box::new(move |server, _handle| {
                if let Err(err) = service.trigger_backup(server, &plugin, None) {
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
        let task = server.global_scheduler_mut().run_at_fixed_rate(
            &owner,
            interval,
            interval,
            Box::new(move |server, _handle| {
                if let Err(err) = service.trigger_backup(server, &plugin, None) {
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
        let now_ms = server.scheduler_mut().current_tick().saturating_mul(50);
        let explicit_label = label.and_then(|value| {
            let trimmed = value.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_owned())
            }
        });
        if config.broadcast_alerts {
            server.broadcast(&Component::text(format!(
                "[Backups] Starting snapshot of {}...",
                worlds.join(", ")
            )));
        }
        let result = {
            let store = ScopedConfigStore::new(server.config(), plugin_name);
            self.perform_backup(&store, &config, worlds, now_ms, explicit_label)
        };
        match result {
            Ok(outcome) => {
                if config.broadcast_alerts {
                    server.broadcast(&Component::text(format!(
                        "[Backups] Snapshot {} completed ({} bytes, {} records tracked).",
                        outcome.record.id, outcome.record.size_bytes, outcome.total_records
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

    pub(crate) fn perform_backup(
        &self,
        store: &dyn ConfigStore,
        config: &BackupConfig,
        worlds: Vec<String>,
        now_ms: u64,
        label: Option<String>,
    ) -> SdkResult<BackupOutcome> {
        let mut state = self.lock();
        let previous = state.ledger.clone();
        let (sequence, id) = state.ledger.allocate_id();
        let label =
            label.unwrap_or_else(|| format!("{}{:06}", config.backup_label_prefix, sequence));
        let record = BackupRecord {
            id,
            label,
            created_at_ms: now_ms,
            worlds: worlds.clone(),
            size_bytes: estimate_size_bytes(&worlds, now_ms, sequence),
            status: BackupStatus::Completed,
        };
        state.ledger.records.push(record.clone());
        let pruned = state.ledger.prune(config.max_backups);
        let total_records = state.ledger.len();
        if let Err(err) = write_ledger(store, &state.ledger) {
            state.ledger = previous;
            return Err(err);
        }
        Ok(BackupOutcome {
            record,
            pruned,
            total_records,
        })
    }

    pub fn pin(&self, store: &dyn ConfigStore, id: &str) -> SdkResult<PinOutcome> {
        let mut state = self.lock();
        if state.ledger.find(id).is_none() {
            return Ok(PinOutcome::NotFound);
        }
        if state.ledger.pinned.contains(id) {
            return Ok(PinOutcome::AlreadyPinned);
        }
        let previous = state.ledger.clone();
        state.ledger.pinned.insert(id.to_owned());
        if let Err(err) = write_ledger(store, &state.ledger) {
            state.ledger = previous;
            return Err(err);
        }
        Ok(PinOutcome::Pinned)
    }

    pub fn unpin(&self, store: &dyn ConfigStore, id: &str) -> SdkResult<UnpinOutcome> {
        let mut state = self.lock();
        if state.ledger.find(id).is_none() {
            return Ok(UnpinOutcome::NotFound);
        }
        if !state.ledger.pinned.contains(id) {
            return Ok(UnpinOutcome::NotPinned);
        }
        let previous = state.ledger.clone();
        state.ledger.pinned.remove(id);
        if let Err(err) = write_ledger(store, &state.ledger) {
            state.ledger = previous;
            return Err(err);
        }
        Ok(UnpinOutcome::Unpinned)
    }

    pub fn delete(&self, store: &dyn ConfigStore, id: &str) -> SdkResult<DeleteOutcome> {
        let mut state = self.lock();
        if state.ledger.find(id).is_none() {
            return Ok(DeleteOutcome::NotFound);
        }
        if state.ledger.pinned.contains(id) {
            return Ok(DeleteOutcome::Pinned);
        }
        let previous = state.ledger.clone();
        let Some(position) = state
            .ledger
            .records
            .iter()
            .position(|record| record.id == id)
        else {
            return Ok(DeleteOutcome::NotFound);
        };
        let removed = state.ledger.records.remove(position);
        if let Err(err) = write_ledger(store, &state.ledger) {
            state.ledger = previous;
            return Err(err);
        }
        Ok(DeleteOutcome::Deleted(removed))
    }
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

fn estimate_size_bytes(worlds: &[String], created_at_ms: u64, sequence: u64) -> u64 {
    let world_count = u64::try_from(worlds.len()).unwrap_or(u64::MAX);
    let name_bytes: u64 = worlds
        .iter()
        .map(|world| u64::try_from(world.len()).unwrap_or(0))
        .fold(0_u64, u64::saturating_add);
    world_count
        .max(1)
        .saturating_mul(1_048_576)
        .saturating_add(created_at_ms.saturating_mul(16))
        .saturating_add(sequence.saturating_mul(4_096))
        .saturating_add(name_bytes.saturating_mul(1_024))
}

#[cfg(test)]
mod tests {
    use super::*;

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
    fn estimate_is_deterministic_and_grows_with_sequence() {
        let worlds = vec!["world".to_owned()];
        let first = estimate_size_bytes(&worlds, 1_000, 1);
        let second = estimate_size_bytes(&worlds, 1_000, 2);
        assert!(first > 0);
        assert!(second > first);
    }
}
