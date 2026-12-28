use std::path::Path;

use sunrise_plugin_sdk::world_snapshot::{SnapshotArtifact, SnapshotFormat};

use crate::sha256::sha256_hex;

pub const SNAPSHOT_FORMAT: SnapshotFormat = SnapshotFormat::TarGz;

#[must_use]
pub fn archive_path(backup_id: &str, index: usize, world: &str) -> String {
    format!(
        "{backup_id}/{:02}-{}.tar.gz",
        index + 1,
        sanitize_component(world)
    )
}

#[must_use]
pub fn sanitize_component(world: &str) -> String {
    let cleaned: String = world
        .trim()
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_') {
                ch
            } else {
                '_'
            }
        })
        .collect();
    if cleaned.is_empty() {
        "world".to_owned()
    } else {
        cleaned
    }
}

#[must_use]
pub fn is_sha256_hex(checksum: &str) -> bool {
    checksum.len() == 64 && checksum.chars().all(|ch| ch.is_ascii_hexdigit())
}

/// Validates the host-reported SHA-256 and re-hashes the archive when it is visible under `data_dir`.
pub fn verify_artifact(
    artifact: &SnapshotArtifact,
    data_dir: Option<&Path>,
) -> Result<String, String> {
    let checksum = artifact
        .checksum
        .as_deref()
        .ok_or_else(|| "snapshot artifact is missing a SHA-256 checksum".to_owned())?;
    if !is_sha256_hex(checksum) {
        return Err(format!(
            "snapshot artifact checksum is not SHA-256 hex: {checksum}"
        ));
    }
    if artifact.size_bytes == 0 {
        return Err("snapshot artifact is empty".to_owned());
    }
    if let Some(root) = data_dir {
        let candidate = root.join("snapshots").join(&artifact.path);
        if candidate.is_file() {
            let bytes = std::fs::read(&candidate)
                .map_err(|err| format!("failed to read snapshot archive: {err}"))?;
            let actual = sha256_hex(&bytes);
            if !actual.eq_ignore_ascii_case(checksum) {
                return Err(format!(
                    "snapshot checksum mismatch: expected {checksum}, got {actual}"
                ));
            }
            let actual_size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            if actual_size != artifact.size_bytes {
                return Err(format!(
                    "snapshot size mismatch: expected {}, got {actual_size}",
                    artifact.size_bytes
                ));
            }
        }
    }
    Ok(checksum.to_ascii_lowercase())
}

#[cfg(test)]
mod tests {
    use super::*;
    use sunrise_plugin_sdk::identity::WorldId;
    use sunrise_plugin_sdk::world_snapshot::SnapshotJobId;

    fn artifact(path: &str, size: u64, checksum: Option<&str>) -> Option<SnapshotArtifact> {
        let world = WorldId::new("world").ok()?;
        let mut artifact = SnapshotArtifact::new(
            SnapshotJobId::new(1),
            world,
            path,
            SnapshotFormat::TarGz,
            size,
        );
        if let Some(checksum) = checksum {
            artifact = artifact.with_checksum(checksum);
        }
        Some(artifact)
    }

    #[test]
    fn archive_paths_are_bounded_per_backup_and_world() {
        assert_eq!(
            archive_path("bk-000001", 0, "world"),
            "bk-000001/01-world.tar.gz"
        );
        assert_eq!(
            archive_path("bk-000002", 1, "../nether"),
            "bk-000002/02-___nether.tar.gz"
        );
    }

    #[test]
    fn checksum_shape_and_size_are_enforced() {
        let valid = "a".repeat(64);
        let Some(ok) = artifact("bk/01-world.tar.gz", 12, Some(&valid)) else {
            panic!("artifact should build");
        };
        assert_eq!(verify_artifact(&ok, None), Ok(valid));
        let Some(missing) = artifact("bk/01-world.tar.gz", 12, None) else {
            panic!("artifact should build");
        };
        assert!(verify_artifact(&missing, None).is_err());
        let Some(empty) = artifact("bk/01-world.tar.gz", 0, Some(&"a".repeat(64))) else {
            panic!("artifact should build");
        };
        assert!(verify_artifact(&empty, None).is_err());
    }

    #[test]
    fn on_disk_checksum_mismatch_is_rejected() {
        let dir = std::env::temp_dir().join(format!(
            "sunrise-backups-verify-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or_default()
        ));
        let target = dir.join("snapshots").join("bk").join("01-world.tar.gz");
        if let Some(parent) = target.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let _ = std::fs::write(&target, b"real bytes");
        let Some(mismatch) = artifact("bk/01-world.tar.gz", 10, Some(&"0".repeat(64))) else {
            panic!("artifact should build");
        };
        assert!(verify_artifact(&mismatch, Some(&dir)).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
