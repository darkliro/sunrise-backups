use std::collections::BTreeSet;
use std::fmt;

use serde::{Deserialize, Serialize};

pub const LEDGER_VERSION: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackupStatus {
    Completed,
    Failed,
}

impl fmt::Display for BackupStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Completed => f.write_str("completed"),
            Self::Failed => f.write_str("failed"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackupRecord {
    pub id: String,
    pub label: String,
    pub created_at_ms: u64,
    pub worlds: Vec<String>,
    pub size_bytes: u64,
    pub status: BackupStatus,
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
    pub fn validate(&mut self) -> Result<(), String> {
        let mut highest = 0_u64;
        for record in &self.records {
            if let Some(sequence) = parse_sequence(&record.id) {
                highest = highest.max(sequence);
            }
        }
        self.next_sequence = self.next_sequence.max(highest.saturating_add(1));
        self.pinned
            .retain(|id| self.records.iter().any(|record| record.id == *id));
        Ok(())
    }

    pub fn find(&self, id: &str) -> Option<&BackupRecord> {
        self.records.iter().find(|record| record.id == id)
    }

    pub fn is_pinned(&self, id: &str) -> bool {
        self.pinned.contains(id)
    }

    pub fn is_empty(&self) -> bool {
        self.records.is_empty()
    }

    pub fn len(&self) -> usize {
        self.records.len()
    }

    pub fn pinned_count(&self) -> usize {
        self.pinned.len()
    }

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
        let unpinned_count = self
            .records
            .iter()
            .filter(|record| !self.pinned.contains(&record.id))
            .count();
        if unpinned_count <= max_backups {
            return Vec::new();
        }
        let remove_count = unpinned_count - max_backups;
        let mut candidates: Vec<(String, u64)> = self
            .records
            .iter()
            .filter(|record| !self.pinned.contains(&record.id))
            .map(|record| (record.id.clone(), record.created_at_ms))
            .collect();
        candidates.sort_by(|left, right| left.1.cmp(&right.1).then_with(|| left.0.cmp(&right.0)));
        let remove_ids: BTreeSet<String> = candidates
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
