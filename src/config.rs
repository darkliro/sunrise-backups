use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use sunrise_plugin_sdk::error::{SdkError, SdkResult};

pub const CONFIG_PATH: &str = "config.json";
pub const MANIFEST_PATH: &str = "manifest.json";
pub const MIN_INTERVAL_TICKS: u64 = 1_200;
pub const DEFAULT_INTERVAL_TICKS: u64 = 36_000;
pub const DEFAULT_MAX_BACKUPS: usize = 12;
pub const DEFAULT_LABEL_PREFIX: &str = "backup-";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct BackupConfig {
    pub interval_ticks: u64,
    pub max_backups: usize,
    pub broadcast_alerts: bool,
    pub worlds: Vec<String>,
    pub backup_label_prefix: String,
    /// Worlds excluded from every backup (global and per-world schedules).
    #[serde(default)]
    pub exclude_worlds: Vec<String>,
    /// Relative path glob patterns skipped during restore extraction.
    #[serde(default)]
    pub exclude_paths: Vec<String>,
    /// Per-world schedule overrides in ticks; these worlds no longer follow the global interval.
    #[serde(default)]
    pub world_schedules: BTreeMap<String, u64>,
}

impl Default for BackupConfig {
    fn default() -> Self {
        Self {
            interval_ticks: DEFAULT_INTERVAL_TICKS,
            max_backups: DEFAULT_MAX_BACKUPS,
            broadcast_alerts: true,
            worlds: Vec::new(),
            backup_label_prefix: DEFAULT_LABEL_PREFIX.to_owned(),
            exclude_worlds: Vec::new(),
            exclude_paths: Vec::new(),
            world_schedules: BTreeMap::new(),
        }
    }
}

impl BackupConfig {
    pub fn validate(&self) -> SdkResult<()> {
        if self.interval_ticks < MIN_INTERVAL_TICKS {
            return Err(SdkError::ConfigError(format!(
                "interval_ticks must be at least {MIN_INTERVAL_TICKS} (60 seconds)"
            )));
        }
        if self.max_backups == 0 {
            return Err(SdkError::ConfigError(
                "max_backups must be greater than zero".to_owned(),
            ));
        }
        if self.backup_label_prefix.trim().is_empty() {
            return Err(SdkError::ConfigError(
                "backup_label_prefix must not be empty".to_owned(),
            ));
        }
        if self.worlds.iter().any(|world| world.trim().is_empty()) {
            return Err(SdkError::ConfigError(
                "worlds must not contain empty names".to_owned(),
            ));
        }
        if self
            .exclude_worlds
            .iter()
            .any(|world| world.trim().is_empty())
        {
            return Err(SdkError::ConfigError(
                "exclude_worlds must not contain empty names".to_owned(),
            ));
        }
        if self.exclude_paths.iter().any(|path| path.trim().is_empty()) {
            return Err(SdkError::ConfigError(
                "exclude_paths must not contain empty patterns".to_owned(),
            ));
        }
        for (world, interval) in &self.world_schedules {
            if world.trim().is_empty() {
                return Err(SdkError::ConfigError(
                    "world_schedules must not contain empty world names".to_owned(),
                ));
            }
            if *interval < MIN_INTERVAL_TICKS {
                return Err(SdkError::ConfigError(format!(
                    "world_schedules[{world}] must be at least {MIN_INTERVAL_TICKS} (60 seconds)"
                )));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interval_below_minimum_is_rejected() {
        let config = BackupConfig {
            interval_ticks: MIN_INTERVAL_TICKS - 1,
            ..BackupConfig::default()
        };
        assert!(matches!(config.validate(), Err(SdkError::ConfigError(_))));
    }

    #[test]
    fn interval_at_minimum_and_defaults_are_accepted() {
        let minimum = BackupConfig {
            interval_ticks: MIN_INTERVAL_TICKS,
            ..BackupConfig::default()
        };
        assert!(minimum.validate().is_ok());
        assert!(BackupConfig::default().validate().is_ok());
        assert_eq!(BackupConfig::default().interval_ticks, 36_000);
        assert_eq!(BackupConfig::default().max_backups, 12);
    }
}
