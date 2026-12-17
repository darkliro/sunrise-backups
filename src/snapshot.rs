use serde::{Deserialize, Serialize};
use sunrise_plugin_sdk::error::{SdkError, SdkResult};

use crate::config::BackupConfig;
use crate::sha256::sha256_hex;

pub const SNAPSHOT_VERSION: u32 = 1;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorldMetadata {
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotPayload {
    pub version: u32,
    pub world_count: usize,
    pub worlds: Vec<WorldMetadata>,
    pub config: BackupConfig,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotBundle {
    pub version: u32,
    pub id: String,
    pub label: String,
    pub created_at_ms: u64,
    pub sha256: String,
    pub payload_bytes: u64,
    pub payload: SnapshotPayload,
}

#[must_use]
pub fn snapshot_path(id: &str) -> String {
    format!("snapshots/{id}.json")
}

pub fn build_snapshot_bundle(
    id: &str,
    label: &str,
    created_at_ms: u64,
    worlds: &[String],
    config: &BackupConfig,
) -> SdkResult<String> {
    let payload = SnapshotPayload {
        version: SNAPSHOT_VERSION,
        world_count: worlds.len(),
        worlds: worlds
            .iter()
            .map(|name| WorldMetadata { name: name.clone() })
            .collect(),
        config: config.clone(),
    };
    let payload_json = serde_json::to_vec(&payload).map_err(|err| {
        SdkError::ConfigError(format!("failed to serialize snapshot payload: {err}"))
    })?;
    let sha256 = sha256_hex(&payload_json);
    let payload_bytes = u64::try_from(payload_json.len()).unwrap_or(u64::MAX);
    let bundle = SnapshotBundle {
        version: SNAPSHOT_VERSION,
        id: id.to_owned(),
        label: label.to_owned(),
        created_at_ms,
        sha256,
        payload_bytes,
        payload,
    };
    serde_json::to_string_pretty(&bundle)
        .map_err(|err| SdkError::ConfigError(format!("failed to serialize snapshot bundle: {err}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bundle_hashes_the_serialized_payload() {
        let config = BackupConfig::default();
        let worlds = vec!["world".to_owned(), "nether".to_owned()];
        let raw = build_snapshot_bundle("bk-000001", "test", 1234, &worlds, &config);
        let Ok(raw) = raw else {
            panic!("bundle should serialize");
        };
        let parsed = serde_json::from_str::<SnapshotBundle>(&raw);
        let Ok(bundle) = parsed else {
            panic!("bundle should parse");
        };
        let payload_json = serde_json::to_vec(&bundle.payload).unwrap_or_default();
        assert_eq!(bundle.sha256, sha256_hex(&payload_json));
        assert_eq!(bundle.payload_bytes, payload_json.len() as u64);
        assert_eq!(bundle.payload.world_count, 2);
        assert_eq!(bundle.payload.worlds[0].name, "world");
        assert_eq!(bundle.payload.config, config);
        assert_eq!(snapshot_path("bk-000001"), "snapshots/bk-000001.json");
    }
}
