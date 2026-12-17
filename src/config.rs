use serde::{Deserialize, Serialize};
use sunrise_plugin_sdk::error::{SdkError, SdkResult};

pub const CONFIG_PATH: &str = "config.json";
pub const MANIFEST_PATH: &str = "manifest.json";
pub const DEFAULT_INTERVAL_TICKS: u64 = 6_000;
pub const DEFAULT_MAX_BACKUPS: usize = 5;
pub const DEFAULT_LABEL_PREFIX: &str = "backup-";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct BackupConfig {
    pub interval_ticks: u64,
    pub max_backups: usize,
    pub broadcast_alerts: bool,
    pub worlds: Vec<String>,
    pub backup_label_prefix: String,
}

impl Default for BackupConfig {
    fn default() -> Self {
        Self {
            interval_ticks: DEFAULT_INTERVAL_TICKS,
            max_backups: DEFAULT_MAX_BACKUPS,
            broadcast_alerts: true,
            worlds: Vec::new(),
            backup_label_prefix: DEFAULT_LABEL_PREFIX.to_owned(),
        }
    }
}

impl BackupConfig {
    pub fn validate(&self) -> SdkResult<()> {
        if self.interval_ticks == 0 {
            return Err(SdkError::ConfigError(
                "interval_ticks must be greater than zero".to_owned(),
            ));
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
        Ok(())
    }
}
