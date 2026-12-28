use std::collections::BTreeSet;
use std::fmt;

use serde::{Deserialize, Serialize};

pub const LEDGER_VERSION: u32 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackupStatus {
    Pending,
    Completed,
    Failed,
}

impl BackupStatus {
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        !matches!(self, Self::Pending)
    }
}

impl fmt::Display for BackupStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pending => f.write_str("pending"),
            Self::Completed => f.write_str("completed"),
            Self::Failed => f.write_str("failed"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotArchive {
    pub world: String,
    pub path: String,
    pub size_bytes: u64,
    pub sha256: String,
    #[serde(default)]
    pub job_id: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupRecord {
    pub id: String,
    pub label: String,
    pub created_at_ms: u64,
    pub worlds: Vec<String>,
    pub size_bytes: u64,
    pub status: BackupStatus,
    #[serde(default)]
    pub archives: Vec<SnapshotArchive>,
    #[serde(default)]
    pub error: Option<String>,
}

impl BackupRecord {
    #[must_use]
    pub fn checksum_summary(&self) -> String {
        self.archives
            .iter()
            .map(|archive| archive.sha256.as_str())
            .collect::<Vec<_>>()
            .join(",")
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestLedger {
    #[serde(default = "default_version")]
    pub version: u32,
    #[serde(default = "default_next_sequence")]
    pub next_sequence: u64,
    #[serde(default)]
    pub records: Vec<BackupRecord>,
    #[serde(default)]
    pub pinned: BTreeSet<String>,
}

const fn default_version() -> u32 {
    LEDGER_VERSION
}

const fn default_next_sequence() -> u64 {
    1
}

impl Default for ManifestLedger {
    fn default() -> Self {
        Self {
            version: LEDGER_VERSION,
            next_sequence: 1,
            records: Vec::new(),
            pinned: BTreeSet::new(),
        }
    }
}

impl ManifestLedger {
    /// Accepts v1 and v2 manifests, upgrading v1 in place to v2.
    pub fn validate(&mut self) -> Result<bool, String> {
        let upgraded = match self.version {
            1 => {
                self.version = LEDGER_VERSION;
                true
            }
            2 => false,
            other => {
                return Err(format!(
                    "unsupported manifest version {other} (expected 1 or {LEDGER_VERSION})"
                ));
            }
        };
        let mut highest = 0_u64;
        for record in &mut self.records {
            if let Some(sequence) = parse_sequence(&record.id) {
                highest = highest.max(sequence);
            }
            record.archives.retain(|archive| !archive.sha256.is_empty());
        }
        self.next_sequence = self.next_sequence.max(highest.saturating_add(1));
        self.pinned
            .retain(|id| self.records.iter().any(|record| record.id == *id));
        Ok(upgraded)
    }

    #[must_use]
    pub fn find(&self, id: &str) -> Option<&BackupRecord> {
        self.records.iter().find(|record| record.id == id)
    }

    #[must_use]
    pub fn find_mut(&mut self, id: &str) -> Option<&mut BackupRecord> {
        self.records.iter_mut().find(|record| record.id == id)
    }

    #[must_use]
    pub fn is_pinned(&self, id: &str) -> bool {
        self.pinned.contains(id)
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.records.len()
    }

    #[must_use]
    pub fn pinned_count(&self) -> usize {
        self.pinned.len()
    }

    #[must_use]
    pub fn pending_count(&self) -> usize {
        self.records
            .iter()
            .filter(|record| record.status == BackupStatus::Pending)
            .count()
    }

    #[must_use]
    pub fn latest(&self) -> Option<&BackupRecord> {
        self.records.iter().max_by(|left, right| {
            left.created_at_ms
                .cmp(&right.created_at_ms)
                .then_with(|| left.id.cmp(&right.id))
        })
    }

    pub fn allocate_id(&mut self) -> (u64, String) {
        let sequence = self.next_sequence.max(1);
        self.next_sequence = sequence.saturating_add(1);
        (sequence, format!("bk-{sequence:06}"))
    }

    pub fn prune(&mut self, max_backups: usize) -> Vec<BackupRecord> {
        let candidates: Vec<(String, u64)> = self
            .records
            .iter()
            .filter(|record| {
                !self.pinned.contains(&record.id) && record.status != BackupStatus::Pending
            })
            .map(|record| (record.id.clone(), record.created_at_ms))
            .collect();
        if candidates.len() <= max_backups {
            return Vec::new();
        }
        let remove_count = candidates.len() - max_backups;
        let mut sorted = candidates;
        sorted.sort_by(|left, right| left.1.cmp(&right.1).then_with(|| left.0.cmp(&right.0)));
        let remove_ids: BTreeSet<String> = sorted
            .into_iter()
            .take(remove_count)
            .map(|(id, _)| id)
            .collect();
        let mut removed = Vec::new();
        self.records.retain(|record| {
            if remove_ids.contains(&record.id) {
                removed.push(record.clone());
                false
            } else {
                true
            }
        });
        removed
    }
}

fn parse_sequence(id: &str) -> Option<u64> {
    id.strip_prefix("bk-")?.parse::<u64>().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(id: &str, created_at_ms: u64, status: BackupStatus) -> BackupRecord {
        BackupRecord {
            id: id.to_owned(),
            label: id.to_owned(),
            created_at_ms,
            worlds: vec!["world".to_owned()],
            size_bytes: 10,
            status,
            archives: Vec::new(),
            error: None,
        }
    }

    #[test]
    fn v1_manifest_upgrades_to_v2() {
        let raw = r#"{
            "version": 1,
            "next_sequence": 2,
            "records": [{
                "id": "bk-000001",
                "label": "legacy",
                "created_at_ms": 42,
                "worlds": ["world"],
                "size_bytes": 12,
                "status": "completed"
            }],
            "pinned": ["bk-000001"]
        }"#;
        let mut ledger = serde_json::from_str::<ManifestLedger>(raw).unwrap_or_default();
        assert_eq!(ledger.validate(), Ok(true));
        assert_eq!(ledger.version, LEDGER_VERSION);
        assert_eq!(ledger.records[0].archives, Vec::new());
        assert_eq!(ledger.records[0].error, None);
        assert!(ledger.is_pinned("bk-000001"));
    }

    #[test]
    fn unknown_manifest_version_is_rejected() {
        let mut ledger = ManifestLedger {
            version: 99,
            ..ManifestLedger::default()
        };
        assert!(ledger.validate().is_err());
    }

    #[test]
    fn prune_skips_pinned_and_pending_records() {
        let mut ledger = ManifestLedger::default();
        ledger
            .records
            .push(record("bk-000001", 100, BackupStatus::Completed));
        ledger
            .records
            .push(record("bk-000002", 200, BackupStatus::Completed));
        ledger
            .records
            .push(record("bk-000003", 300, BackupStatus::Completed));
        ledger
            .records
            .push(record("bk-000004", 400, BackupStatus::Pending));
        ledger.pinned.insert("bk-000001".to_owned());
        let removed = ledger.prune(1);
        assert_eq!(removed.len(), 1);
        assert_eq!(removed[0].id, "bk-000002");
        assert!(ledger.find("bk-000001").is_some());
        assert!(ledger.find("bk-000003").is_some());
        assert!(ledger.find("bk-000004").is_some());
    }
}
