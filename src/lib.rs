#![forbid(unsafe_code)]
//! sunrise-backups - scheduled world backup and snapshot orchestration for Sunrise.

pub mod commands;
pub mod config;
pub mod model;
pub mod service;
pub mod sha256;
pub mod snapshot;

use std::sync::Arc;

use sunrise_plugin_sdk::error::SdkResult;
use sunrise_plugin_sdk::manager::{Plugin, PluginContext};
use sunrise_plugin_sdk::plugin::{ApiVersion, PluginMeta};

pub use commands::{ADMIN_PERMISSION, COMMAND_NAME};
pub use config::BackupConfig;
pub use model::{BackupRecord, BackupStatus, ManifestLedger};
pub use service::{
    BackupOutcome, BackupService, BackupStatusSummary, DeleteOutcome, PinOutcome, UnpinOutcome,
};
pub use snapshot::{SnapshotBundle, SnapshotPayload, WorldMetadata};

pub const PLUGIN_NAME: &str = "sunrise-backups";

#[must_use]
pub fn plugin_meta() -> PluginMeta {
    PluginMeta::new(PLUGIN_NAME, env!("CARGO_PKG_VERSION")).with_api_version(ApiVersion::new(8, 0))
}

pub struct SunriseBackupsPlugin {
    meta: PluginMeta,
    service: Arc<BackupService>,
}

impl SunriseBackupsPlugin {
    #[must_use]
    pub fn new() -> Self {
        Self {
            meta: plugin_meta(),
            service: Arc::new(BackupService::new()),
        }
    }

    #[must_use]
    pub fn service(&self) -> Arc<BackupService> {
        Arc::clone(&self.service)
    }
}

impl Default for SunriseBackupsPlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl Plugin for SunriseBackupsPlugin {
    fn meta(&self) -> &PluginMeta {
        &self.meta
    }

    fn on_enable(&mut self, ctx: &mut PluginContext<'_>) -> SdkResult<()> {
        {
            let config = ctx.config();
            self.service.load(&config)?;
        }
        ctx.register_service(Arc::clone(&self.service))?;
        commands::register_commands(ctx, Arc::clone(&self.service))?;
        let owner = ctx.folia_owner();
        let plugin = ctx.plugin_name().to_owned();
        Arc::clone(&self.service).start_scheduler(owner, ctx.server(), &plugin)?;
        ctx.logger().info(PLUGIN_NAME, "enabled");
        Ok(())
    }

    fn on_disable(&mut self, ctx: &mut PluginContext<'_>) -> SdkResult<()> {
        if let Err(err) = self.service.stop_scheduler(ctx.server()) {
            ctx.logger()
                .warn(PLUGIN_NAME, &format!("failed to cancel backup task: {err}"));
        }
        let flush_result = {
            let config = ctx.config();
            self.service.flush(&config)
        };
        ctx.logger().info(PLUGIN_NAME, "disabled");
        flush_result
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use sunrise_plugin_sdk::config::{ConfigStore, MemoryConfigStore};
    use sunrise_plugin_sdk::error::SdkError;
    use sunrise_plugin_sdk::live_host::LiveServerHost;
    use sunrise_plugin_sdk::manager::PluginManager;
    use sunrise_plugin_sdk::manager::PluginState;
    use sunrise_plugin_sdk::plugin::CURRENT_API_VERSION;

    use super::*;

    #[test]
    fn plugin_meta_negotiates_api_version() {
        let meta = plugin_meta();
        assert_eq!(meta.name, PLUGIN_NAME);
        assert_eq!(meta.version, env!("CARGO_PKG_VERSION"));
        assert_eq!(meta.api_version, Some(ApiVersion::new(8, 0)));
        assert!(ApiVersion::new(8, 0).is_compatible_with(CURRENT_API_VERSION));
    }

    #[test]
    fn enable_and_disable_round_trip() {
        let mut host = LiveServerHost::new();
        let mut manager = PluginManager::new();
        assert!(
            manager
                .register(Box::new(SunriseBackupsPlugin::new()))
                .is_ok()
        );
        assert!(manager.enable_plugin(PLUGIN_NAME, &mut host).is_ok());
        assert_eq!(manager.state(PLUGIN_NAME), Some(&PluginState::Enabled));
        assert!(host.services().contains::<BackupService>());
        assert!(manager.disable_plugin(PLUGIN_NAME, &mut host).is_ok());
        assert_eq!(manager.state(PLUGIN_NAME), Some(&PluginState::Disabled));
    }

    #[test]
    fn config_defaults_are_written_on_load() {
        let store = MemoryConfigStore::new();
        let service = BackupService::new();
        assert!(service.load(&store).is_ok());
        assert!(store.exists("config.json"));
        assert!(store.exists("manifest.json"));
        assert_eq!(service.config(), BackupConfig::default());
    }

    #[test]
    fn invalid_config_is_rejected() {
        let mut entries = BTreeMap::new();
        entries.insert(
            "config.json".to_owned(),
            "{\"interval_ticks\":0,\"max_backups\":5,\"broadcast_alerts\":true,\"worlds\":[],\"backup_label_prefix\":\"backup-\"}".to_owned(),
        );
        let store = MemoryConfigStore::with_entries(entries);
        let service = BackupService::new();
        assert!(matches!(
            service.load(&store),
            Err(SdkError::ConfigError(_))
        ));
    }

    #[test]
    fn rotation_prunes_oldest_unpinned_records_only() {
        let store = MemoryConfigStore::new();
        let config = BackupConfig {
            max_backups: 2,
            broadcast_alerts: false,
            ..BackupConfig::default()
        };
        assert!(
            store
                .save_raw(
                    "config.json",
                    &serde_json::to_string(&config).unwrap_or_default()
                )
                .is_ok()
        );
        let service = BackupService::new();
        assert!(service.load(&store).is_ok());
        let worlds = vec!["world".to_owned()];
        let first = service
            .perform_backup(&store, &config, worlds.clone(), 100, None)
            .ok()
            .map(|outcome| outcome.record.id);
        assert_eq!(first.as_deref(), Some("bk-000001"));
        assert!(matches!(
            service.pin(&store, "bk-000001"),
            Ok(PinOutcome::Pinned)
        ));
        for tick in [200, 300, 400] {
            let outcome = service
                .perform_backup(&store, &config, worlds.clone(), tick, None)
                .ok();
            assert!(outcome.is_some());
        }
        let records = service.records();
        assert_eq!(records.len(), 3);
        assert!(records.iter().any(|record| record.id == "bk-000001"));
        assert!(records.iter().any(|record| record.id == "bk-000004"));
        assert!(records.iter().all(|record| record.id != "bk-000002"));
        assert!(matches!(
            service.delete(&store, "bk-000001"),
            Ok(DeleteOutcome::Pinned)
        ));
        assert!(matches!(
            service.unpin(&store, "bk-000001"),
            Ok(UnpinOutcome::Unpinned)
        ));
        assert!(matches!(
            service.delete(&store, "bk-000001"),
            Ok(DeleteOutcome::Deleted(_))
        ));
    }
}
