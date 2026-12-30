//! Confined restore and rollback of completed backup archives.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read};
use std::path::{Component, Path, PathBuf};

use flate2::read::GzDecoder;

use crate::model::BackupRecord;
use crate::sha256::sha256_hex;
use crate::snapshot::sanitize_component;

const HEADER_BLOCK: usize = 512;
const MAX_ENTRIES: usize = 200_000;
const MAX_RESTORE_BYTES: u64 = 8 * 1024 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestoreOutcome {
    pub backup_id: String,
    pub worlds: Vec<String>,
    pub files: usize,
    pub skipped: usize,
    pub bytes: u64,
}

fn restore_root(data_dir: &Path, backup_id: &str) -> PathBuf {
    data_dir
        .join("sunrise-backups")
        .join("restore")
        .join(backup_id)
}

fn rollback_root(data_dir: &Path, backup_id: &str) -> PathBuf {
    data_dir
        .join("sunrise-backups")
        .join("rollback")
        .join(backup_id)
}

fn is_safe_component(value: &str) -> bool {
    !value.is_empty()
        && value != "."
        && value != ".."
        && value
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_'))
}

fn safe_relative(path: &Path) -> Result<PathBuf, String> {
    if path.is_absolute() {
        return Err(format!(
            "absolute archive path is not allowed: {}",
            path.display()
        ));
    }
    let mut clean = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => clean.push(part),
            Component::CurDir => {}
            _ => {
                return Err(format!("archive path escapes its root: {}", path.display()));
            }
        }
    }
    if clean.as_os_str().is_empty() {
        return Err("archive path is empty".to_owned());
    }
    Ok(clean)
}

fn confined_join(root: &Path, relative: &Path) -> Result<PathBuf, String> {
    let relative = safe_relative(relative)?;
    let root_canonical = if root.exists() {
        fs::canonicalize(root)
            .map_err(|err| format!("could not resolve {}: {err}", root.display()))?
    } else {
        fs::create_dir_all(root)
            .map_err(|err| format!("could not create {}: {err}", root.display()))?;
        fs::canonicalize(root)
            .map_err(|err| format!("could not resolve {}: {err}", root.display()))?
    };
    let candidate = root_canonical.join(&relative);
    if !candidate.starts_with(&root_canonical) {
        return Err(format!(
            "path {} escapes confined root {}",
            relative.display(),
            root_canonical.display()
        ));
    }
    Ok(candidate)
}

/// Matches a relative path against simple glob patterns (`*` and `?`).
pub fn path_excluded(relative: &Path, patterns: &[String]) -> bool {
    let text = relative.to_string_lossy().replace('\\', "/");
    patterns
        .iter()
        .map(|pattern| pattern.trim().replace('\\', "/"))
        .filter(|pattern| !pattern.is_empty())
        .any(|pattern| glob_match(&pattern, &text) || glob_match(&pattern, &format!("/{text}")))
}

fn glob_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let mut dp = vec![vec![false; t.len() + 1]; p.len() + 1];
    dp[0][0] = true;
    for i in 1..=p.len() {
        if p[i - 1] == '*' {
            dp[i][0] = dp[i - 1][0];
        }
    }
    for i in 1..=p.len() {
        for j in 1..=t.len() {
            dp[i][j] = match p[i - 1] {
                '*' => dp[i - 1][j] || dp[i][j - 1],
                '?' => dp[i - 1][j - 1],
                ch => ch == t[j - 1] && dp[i - 1][j - 1],
            };
        }
    }
    dp[p.len()][t.len()]
}

#[derive(Default)]
struct ExtractStats {
    files: usize,
    skipped: usize,
    bytes: u64,
}

fn parse_octal(field: &[u8]) -> Result<u64, String> {
    let text = String::from_utf8_lossy(field);
    let trimmed = text.trim_matches(|ch: char| ch == '\0' || ch == ' ');
    if trimmed.is_empty() {
        return Ok(0);
    }
    u64::from_str_radix(trimmed, 8).map_err(|_| format!("invalid tar numeric field '{trimmed}'"))
}

fn verify_header_checksum(header: &[u8]) -> Result<(), String> {
    let recorded = parse_octal(&header[148..156])?;
    let mut sum = 0u64;
    for (index, byte) in header.iter().enumerate() {
        sum += if (148..156).contains(&index) {
            u64::from(b' ')
        } else {
            u64::from(*byte)
        };
    }
    if sum != recorded {
        return Err("tar header checksum mismatch".to_owned());
    }
    Ok(())
}

fn header_path(header: &[u8]) -> Result<PathBuf, String> {
    let name_field = &header[0..100];
    let name_end = name_field
        .iter()
        .position(|byte| *byte == 0)
        .unwrap_or(name_field.len());
    let name = String::from_utf8_lossy(&name_field[..name_end]).into_owned();
    let prefix_field = &header[345..500];
    let prefix_end = prefix_field
        .iter()
        .position(|byte| *byte == 0)
        .unwrap_or(prefix_field.len());
    let prefix = String::from_utf8_lossy(&prefix_field[..prefix_end]).into_owned();
    let full = if prefix.is_empty() {
        name
    } else {
        format!("{prefix}/{name}")
    };
    Ok(PathBuf::from(full))
}

fn read_block(reader: &mut impl Read) -> io::Result<Option<[u8; HEADER_BLOCK]>> {
    let mut block = [0u8; HEADER_BLOCK];
    let mut filled = 0;
    while filled < HEADER_BLOCK {
        let read = reader.read(&mut block[filled..])?;
        if read == 0 {
            if filled == 0 {
                return Ok(None);
            }
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated tar header",
            ));
        }
        filled += read;
    }
    Ok(Some(block))
}

fn skip_bytes(reader: &mut impl Read, mut count: u64) -> io::Result<()> {
    let mut buffer = [0u8; 8192];
    while count > 0 {
        let want = usize::try_from(count.min(buffer.len() as u64)).unwrap_or(buffer.len());
        let read = reader.read(&mut buffer[..want])?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated tar data",
            ));
        }
        count -= read as u64;
    }
    Ok(())
}

fn extract_archive(
    archive_path: &Path,
    staging_root: &Path,
    exclude_paths: &[String],
) -> Result<ExtractStats, String> {
    let file = File::open(archive_path)
        .map_err(|err| format!("could not open archive {}: {err}", archive_path.display()))?;
    let mut decoder = GzDecoder::new(file);
    let mut stats = ExtractStats::default();
    let mut entries = 0usize;
    let mut pending_long_name: Option<PathBuf> = None;
    while let Some(header) = read_block(&mut decoder).map_err(|err| {
        format!(
            "could not read tar header in {}: {err}",
            archive_path.display()
        )
    })? {
        if header.iter().all(|byte| *byte == 0) {
            break;
        }
        entries += 1;
        if entries > MAX_ENTRIES {
            return Err("archive exceeds the maximum entry count".to_owned());
        }
        verify_header_checksum(&header)?;
        let size = parse_octal(&header[124..136])?;
        let padded = size
            .checked_add((HEADER_BLOCK as u64).saturating_sub(1))
            .map(|value| (value / HEADER_BLOCK as u64) * HEADER_BLOCK as u64)
            .ok_or_else(|| "tar entry size overflow".to_owned())?;
        let padding = padded - size;
        let typeflag = header[156];
        if typeflag == b'L' {
            if size > 64 * 1024 {
                return Err("GNU longname entry is too large".to_owned());
            }
            let mut name = vec![0u8; usize::try_from(size).map_err(|_| "longname too large")?];
            decoder
                .read_exact(&mut name)
                .map_err(|err| format!("could not read GNU longname: {err}"))?;
            skip_bytes(&mut decoder, padding)
                .map_err(|err| format!("could not skip tar padding: {err}"))?;
            let end = name
                .iter()
                .position(|byte| *byte == 0)
                .unwrap_or(name.len());
            pending_long_name = Some(PathBuf::from(
                String::from_utf8_lossy(&name[..end]).into_owned(),
            ));
            continue;
        }
        if matches!(typeflag, b'x' | b'g') {
            skip_bytes(&mut decoder, size + padding)
                .map_err(|err| format!("could not skip pax header: {err}"))?;
            continue;
        }
        let raw_path = pending_long_name.take().unwrap_or(header_path(&header)?);
        let relative = safe_relative(&raw_path)?;
        let excluded = path_excluded(&relative, exclude_paths);
        match typeflag {
            b'5' => {
                skip_bytes(&mut decoder, size + padding)
                    .map_err(|err| format!("could not skip directory payload: {err}"))?;
                if excluded {
                    stats.skipped += 1;
                } else {
                    let target = confined_join(staging_root, &relative)?;
                    fs::create_dir_all(&target).map_err(|err| {
                        format!("could not create directory {}: {err}", target.display())
                    })?;
                }
            }
            b'0' | 0 => {
                if excluded {
                    skip_bytes(&mut decoder, size + padding)
                        .map_err(|err| format!("could not skip excluded entry: {err}"))?;
                    stats.skipped += 1;
                    continue;
                }
                stats.bytes = stats
                    .bytes
                    .checked_add(size)
                    .ok_or_else(|| "restore byte count overflow".to_owned())?;
                if stats.bytes > MAX_RESTORE_BYTES {
                    return Err("archive exceeds the maximum restore size".to_owned());
                }
                let target = confined_join(staging_root, &relative)?;
                if let Some(parent) = target.parent() {
                    fs::create_dir_all(parent)
                        .map_err(|err| format!("could not create {}: {err}", parent.display()))?;
                }
                let mut output = OpenOptions::new()
                    .create(true)
                    .truncate(true)
                    .write(true)
                    .open(&target)
                    .map_err(|err| format!("could not create {}: {err}", target.display()))?;
                let mut limited = (&mut decoder).take(size);
                io::copy(&mut limited, &mut output)
                    .map_err(|err| format!("could not extract {}: {err}", target.display()))?;
                output
                    .sync_all()
                    .map_err(|err| format!("could not sync {}: {err}", target.display()))?;
                skip_bytes(&mut decoder, padding)
                    .map_err(|err| format!("could not skip tar padding: {err}"))?;
                stats.files += 1;
            }
            b'1' | b'2' => {
                return Err(format!(
                    "archive entry {} is a link; links are not allowed in restores",
                    relative.display()
                ));
            }
            other => {
                return Err(format!(
                    "archive entry {} has unsupported type '{}'",
                    relative.display(),
                    char::from(other)
                ));
            }
        }
    }
    Ok(stats)
}

fn verify_archive_file(
    archive: &crate::model::SnapshotArchive,
    data_dir: &Path,
) -> Result<PathBuf, String> {
    let snapshots_root = data_dir.join("snapshots");
    let candidate = confined_join(&snapshots_root, Path::new(&archive.path))?;
    if !candidate.is_file() {
        return Err(format!(
            "snapshot archive is missing: {}",
            candidate.display()
        ));
    }
    let canonical_root = fs::canonicalize(&snapshots_root)
        .map_err(|err| format!("could not resolve snapshots root: {err}"))?;
    let canonical = fs::canonicalize(&candidate)
        .map_err(|err| format!("could not resolve archive path: {err}"))?;
    if !canonical.starts_with(&canonical_root) {
        return Err("snapshot archive resolves outside the snapshots directory".to_owned());
    }
    let bytes = fs::read(&canonical)
        .map_err(|err| format!("could not read archive {}: {err}", canonical.display()))?;
    let actual = sha256_hex(&bytes);
    if !actual.eq_ignore_ascii_case(&archive.sha256) {
        return Err(format!(
            "snapshot checksum mismatch for {}: expected {}, got {actual}",
            archive.world, archive.sha256
        ));
    }
    let actual_size = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    if actual_size != archive.size_bytes {
        return Err(format!(
            "snapshot size mismatch for {}: expected {}, got {actual_size}",
            archive.world, archive.size_bytes
        ));
    }
    Ok(canonical)
}

fn remove_dir_if_exists(path: &Path) {
    let _ = fs::remove_dir_all(path);
}

/// Restores every archive of a completed backup into a confined restore directory,
/// staging all worlds before swapping them in and keeping a rollback copy.
pub fn restore_record(
    data_dir: &Path,
    record: &BackupRecord,
    exclude_paths: &[String],
) -> Result<RestoreOutcome, String> {
    if !is_safe_component(&record.id) {
        return Err(format!("unsafe backup id '{}'", record.id));
    }
    if record.archives.is_empty() {
        return Err("backup has no archives to restore".to_owned());
    }
    let restore_dir = restore_root(data_dir, &record.id);
    let rollback_dir = rollback_root(data_dir, &record.id);
    fs::create_dir_all(&restore_dir)
        .map_err(|err| format!("could not create {}: {err}", restore_dir.display()))?;
    let mut staged: Vec<(String, PathBuf, String)> = Vec::new();
    let mut total_files = 0usize;
    let mut total_skipped = 0usize;
    let mut total_bytes = 0u64;
    for archive in &record.archives {
        let world_name = sanitize_component(&archive.world);
        if !is_safe_component(&world_name) {
            return Err(format!("unsafe world name '{}'", archive.world));
        }
        let archive_file = verify_archive_file(archive, data_dir)?;
        let staging = restore_dir.join(format!(".staging-{world_name}"));
        remove_dir_if_exists(&staging);
        fs::create_dir_all(&staging)
            .map_err(|err| format!("could not create {}: {err}", staging.display()))?;
        let stats = match extract_archive(&archive_file, &staging, exclude_paths) {
            Ok(stats) => stats,
            Err(err) => {
                remove_dir_if_exists(&staging);
                for (_, other, _) in &staged {
                    remove_dir_if_exists(other);
                }
                return Err(err);
            }
        };
        total_files += stats.files;
        total_skipped += stats.skipped;
        total_bytes = total_bytes.saturating_add(stats.bytes);
        staged.push((archive.world.clone(), staging, world_name));
    }
    let mut outcome = RestoreOutcome {
        backup_id: record.id.clone(),
        worlds: Vec::new(),
        files: total_files,
        skipped: total_skipped,
        bytes: total_bytes,
    };
    // Swap staged directories into their final confined locations.
    for (world, staging, world_name) in &staged {
        let final_dir = restore_dir.join(world_name);
        let rollback_target = rollback_dir.join(world_name);
        let had_existing = final_dir.exists();
        if had_existing {
            if let Some(parent) = rollback_target.parent() {
                fs::create_dir_all(parent)
                    .map_err(|err| format!("could not create {}: {err}", parent.display()))?;
            }
            remove_dir_if_exists(&rollback_target);
            fs::rename(&final_dir, &rollback_target).map_err(|err| {
                format!(
                    "could not move previous restore {} to rollback: {err}",
                    final_dir.display()
                )
            })?;
        }
        if let Err(err) = fs::rename(staging, &final_dir) {
            if had_existing {
                let _ = fs::rename(&rollback_target, &final_dir);
            }
            return Err(format!(
                "could not publish restored world {}: {err}",
                final_dir.display()
            ));
        }
        outcome.worlds.push(world.clone());
    }
    Ok(outcome)
}

/// Reverts the most recent restore of `backup_id` by swapping rollback copies back in.
pub fn rollback_restore(data_dir: &Path, backup_id: &str) -> Result<Vec<String>, String> {
    if !is_safe_component(backup_id) {
        return Err(format!("unsafe backup id '{backup_id}'"));
    }
    let backup_rollback = rollback_root(data_dir, backup_id);
    if !backup_rollback.is_dir() {
        return Err(format!("no rollback is available for backup '{backup_id}'"));
    }
    let restore_dir = restore_root(data_dir, backup_id);
    let mut worlds = Vec::new();
    let entries = fs::read_dir(&backup_rollback)
        .map_err(|err| format!("could not list {}: {err}", backup_rollback.display()))?;
    for entry in entries {
        let entry = entry.map_err(|err| format!("could not read rollback entry: {err}"))?;
        let name = entry.file_name();
        let name_text = name.to_string_lossy().into_owned();
        if !is_safe_component(&name_text) {
            return Err(format!("unsafe rollback entry '{name_text}'"));
        }
        let source = entry.path();
        let target = restore_dir.join(&name_text);
        remove_dir_if_exists(&target);
        fs::rename(&source, &target)
            .map_err(|err| format!("could not roll back {}: {err}", target.display()))?;
        worlds.push(name_text);
    }
    remove_dir_if_exists(&backup_rollback);
    Ok(worlds)
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use super::*;
    use crate::model::{BackupRecord, BackupStatus, SnapshotArchive};

    fn ok<T, E: std::fmt::Display>(result: Result<T, E>) -> T {
        match result {
            Ok(value) => value,
            Err(err) => panic!("unexpected error: {err}"),
        }
    }

    fn data_dir(label: &str) -> PathBuf {
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_nanos());
        std::env::temp_dir().join(format!(
            "sunrise-backups-restore-{label}-{}-{stamp}",
            std::process::id()
        ))
    }

    fn archive_entry(name: &str, data: &[u8], typeflag: u8) -> Vec<u8> {
        let mut header = [0u8; 512];
        let name_bytes = name.as_bytes();
        header[..name_bytes.len()].copy_from_slice(name_bytes);
        let mode = if typeflag == b'5' {
            b"0000755\0"
        } else {
            b"0000644\0"
        };
        header[100..108].copy_from_slice(mode);
        header[108..116].copy_from_slice(b"0000000\0");
        header[116..124].copy_from_slice(b"0000000\0");
        let size = format!("{:011o}\0", data.len());
        header[124..136].copy_from_slice(size.as_bytes());
        header[136..148].copy_from_slice(b"00000000000\0");
        header[156] = typeflag;
        header[257..263].copy_from_slice(b"ustar\0");
        header[263..265].copy_from_slice(b"00");
        header[148..156].copy_from_slice(b"        ");
        let sum: u32 = header.iter().map(|byte| u32::from(*byte)).sum();
        let checksum = format!("{sum:06o}\0 ");
        header[148..156].copy_from_slice(checksum.as_bytes());
        let mut out = header.to_vec();
        out.extend_from_slice(data);
        let padding = (512 - (data.len() % 512)) % 512;
        out.extend(std::iter::repeat_n(0u8, padding));
        out
    }

    fn write_snapshot(data_dir: &Path, id: &str, world: &str, tar: &[u8]) -> BackupRecord {
        let snapshots = data_dir.join("snapshots").join(id);
        ok(fs::create_dir_all(&snapshots));
        let relative = format!("{id}/01-{world}.tar.gz");
        let path = data_dir.join("snapshots").join(&relative);
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        ok(encoder.write_all(tar));
        let bytes = ok(encoder.finish());
        ok(fs::write(&path, &bytes));
        let checksum = sha256_hex(&bytes);
        BackupRecord {
            id: id.to_owned(),
            label: id.to_owned(),
            created_at_ms: 1,
            worlds: vec![world.to_owned()],
            size_bytes: bytes.len() as u64,
            status: BackupStatus::Completed,
            archives: vec![SnapshotArchive {
                world: world.to_owned(),
                path: relative,
                size_bytes: bytes.len() as u64,
                sha256: checksum,
                job_id: Some(1),
            }],
            error: None,
        }
    }

    #[test]
    fn restore_extracts_confined_files_excludes_patterns_and_rolls_back() {
        let dir = data_dir("confined");
        let mut tar = archive_entry("region/r.0.0.mca", b"world-data", b'0');
        tar.extend(archive_entry("session.lock", b"lock", b'0'));
        tar.extend(archive_entry("level.dat", b"level", b'0'));
        tar.extend([0u8; 1024]);
        let record = write_snapshot(&dir, "bk-000001", "world", &tar);

        let outcome = ok(restore_record(&dir, &record, &["session.lock".to_owned()]));
        assert_eq!(outcome.worlds, vec!["world".to_owned()]);
        let restored = dir.join("sunrise-backups/restore/bk-000001/world");
        assert_eq!(ok(fs::read(restored.join("level.dat"))), b"level");
        assert_eq!(
            ok(fs::read(restored.join("region/r.0.0.mca"))),
            b"world-data"
        );
        assert!(
            !restored.join("session.lock").exists(),
            "excluded path kept"
        );

        // Restore a second archive over the existing restore and roll it back.
        ok(fs::write(restored.join("level.dat"), b"new-level"));
        let outcome2 = ok(restore_record(&dir, &record, &[]));
        assert_eq!(outcome2.worlds, vec!["world".to_owned()]);
        assert_eq!(ok(fs::read(restored.join("level.dat"))), b"level");
        let rolled = ok(rollback_restore(&dir, "bk-000001"));
        assert_eq!(rolled, vec!["world".to_owned()]);
        assert_eq!(ok(fs::read(restored.join("level.dat"))), b"new-level");
        assert!(rollback_restore(&dir, "bk-000001").is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn restore_rejects_traversal_links_and_bad_checksums() {
        let dir = data_dir("reject");
        let tar = archive_entry("../escape.txt", b"no", b'0');
        let record = write_snapshot(&dir, "bk-000002", "world", &tar);
        assert!(restore_record(&dir, &record, &[]).is_err());

        let link_tar = archive_entry("link", b"target", b'2');
        let record = write_snapshot(&dir, "bk-000003", "world", &link_tar);
        assert!(restore_record(&dir, &record, &[]).is_err());

        let mut record = record;
        record.archives[0].sha256 = "0".repeat(64);
        assert!(restore_record(&dir, &record, &[]).is_err());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn glob_exclusions_match_paths() {
        assert!(path_excluded(
            Path::new("session.lock"),
            &["session.lock".to_owned()]
        ));
        assert!(path_excluded(
            Path::new("region/r.0.0.mca"),
            &["*.mca".to_owned()]
        ));
        assert!(path_excluded(
            Path::new("data/a.txt"),
            &["data/*".to_owned()]
        ));
        assert!(!path_excluded(
            Path::new("level.dat"),
            &["*.mca".to_owned()]
        ));
    }
}
