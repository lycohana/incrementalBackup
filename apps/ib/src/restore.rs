//! 恢复模块 - 恢复引擎实现

use anyhow::{Context, Result};
use chrono::Utc;
use filetime::{set_file_mtime, FileTime};
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashSet};
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use uuid::Uuid;
use walkdir::WalkDir;
use zstd::stream::read::Decoder as ZstdDecoder;

use crate::backup;
use crate::local_state::{resolve_path, LocalState};
use crate::models::FileChunkManifest;
use crate::repository::Repository;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RestoreJournal {
    restore_id: String,
    snapshot_id: String,
    target_path: String,
    created_at: String,
    status: String,
    safety_snapshot_id: Option<String>,
    operations: Vec<RestoreOperation>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum RestoreOperation {
    WriteFile {
        path: String,
        backup_path: Option<String>,
    },
    DeleteFile {
        path: String,
        backup_path: String,
    },
}

#[derive(Debug, Clone)]
struct SnapshotInfo {
    source_id: String,
}

#[derive(Debug, Clone)]
struct EntryInfo {
    entry_type: String,
    path: String,
    mtime: Option<i64>,
    mode: Option<i64>,
    content_ref: Option<String>,
    is_deleted: bool,
}

/// 恢复整个快照
pub async fn restore_snapshot(snapshot_id: &str, target: Option<&str>) -> Result<()> {
    let state = LocalState::load()?;
    let repo_path = state
        .opened_repo_path
        .ok_or_else(|| anyhow::anyhow!("没有打开的仓库，请先执行 repo open"))?;
    let conn = Repository::open_db(&repo_path)?;
    let snapshot = get_snapshot_info(&conn, snapshot_id)?;

    let source_path = resolve_path(&get_source_path(&conn, &snapshot.source_id)?)?;
    let target_path = match target {
        Some(value) => resolve_path(value)?,
        None => source_path.clone(),
    };

    let safety_snapshot_id = if target_path == source_path {
        Some(backup::create_safety_snapshot(&snapshot.source_id, &target_path)?)
    } else {
        None
    };

    let mut journal = RestoreJournal {
        restore_id: Uuid::new_v4().to_string(),
        snapshot_id: snapshot_id.to_string(),
        target_path: target_path.to_string_lossy().to_string(),
        created_at: Utc::now().to_rfc3339(),
        status: "running".to_string(),
        safety_snapshot_id,
        operations: Vec::new(),
    };

    persist_journal(&repo_path, &journal)?;
    println!("开始恢复快照 {} 到 {}", snapshot_id, target_path.display());
    if let Some(safety_snapshot_id) = journal.safety_snapshot_id.as_deref() {
        println!("已创建安全快照：{}", safety_snapshot_id);
    }

    if let Err(error) = apply_snapshot_restore(&conn, &repo_path, snapshot_id, &target_path, &mut journal) {
        journal.status = "failed".to_string();
        let rollback_result = rollback_restore(&target_path, &journal);
        journal.status = if rollback_result.is_ok() {
            "rolled_back".to_string()
        } else {
            "rollback_failed".to_string()
        };
        persist_journal(&repo_path, &journal)?;

        if let Err(rollback_error) = rollback_result {
            return Err(error.context(format!("恢复失败，且回滚失败：{}", rollback_error)));
        }
        return Err(error);
    }

    journal.status = "completed".to_string();
    persist_journal(&repo_path, &journal)?;
    println!("快照恢复完成");
    Ok(())
}

/// 恢复指定文件
pub async fn restore_files(snapshot_id: &str, target: &str, entries: &[String]) -> Result<()> {
    let state = LocalState::load()?;
    let repo_path = state
        .opened_repo_path
        .ok_or_else(|| anyhow::anyhow!("没有打开的仓库，请先执行 repo open"))?;
    let conn = Repository::open_db(&repo_path)?;
    let target_path = resolve_path(target)?;

    println!("开始恢复快照 {} 的文件到 {}", snapshot_id, target_path.display());

    for entry_path in entries {
        let entry = get_entry(&conn, snapshot_id, entry_path)?;
        if entry.is_deleted {
            continue;
        }
        write_entry_file(&conn, &repo_path, &target_path, &entry, None)?;
    }

    println!("文件恢复完成");
    Ok(())
}

fn apply_snapshot_restore(
    conn: &Connection,
    repo_path: &str,
    snapshot_id: &str,
    target_path: &Path,
    journal: &mut RestoreJournal,
) -> Result<()> {
    let entries = get_snapshot_entries(conn, snapshot_id)?;
    let active_entries: Vec<EntryInfo> = entries
        .iter()
        .filter(|entry| !entry.is_deleted)
        .cloned()
        .collect();

    let mut allowed_paths = HashSet::new();
    let mut ordered_dirs = BTreeSet::new();

    for entry in &active_entries {
        if entry.path.is_empty() {
            continue;
        }

        allowed_paths.insert(entry.path.clone());
        if entry.entry_type == "dir" {
            ordered_dirs.insert(entry.path.clone());
        } else {
            let mut cursor = PathBuf::from(&entry.path);
            while let Some(parent) = cursor.parent() {
                let parent_path = parent.to_path_buf();
                let parent = parent_path.to_string_lossy().to_string();
                if parent.is_empty() {
                    break;
                }
                ordered_dirs.insert(parent.clone());
                cursor = parent_path;
            }
        }
    }

    fs::create_dir_all(target_path)
        .with_context(|| format!("无法创建目标目录：{}", target_path.display()))?;

    for dir in &ordered_dirs {
        fs::create_dir_all(target_path.join(dir))
            .with_context(|| format!("无法创建目录：{}", target_path.join(dir).display()))?;
    }

    for entry in active_entries.iter().filter(|entry| entry.entry_type == "file") {
        write_entry_file(conn, repo_path, target_path, entry, Some(journal))?;
    }

    cleanup_extra_files(repo_path, target_path, &allowed_paths, journal)?;

    let mut dir_entries: Vec<&EntryInfo> = active_entries
        .iter()
        .filter(|entry| entry.entry_type == "dir")
        .collect();
    dir_entries.sort_by(|left, right| right.path.len().cmp(&left.path.len()));
    for entry in dir_entries {
        apply_entry_metadata(&target_path.join(&entry.path), entry)?;
    }

    Ok(())
}

fn write_entry_file(
    conn: &Connection,
    repo_path: &str,
    target_path: &Path,
    entry: &EntryInfo,
    journal: Option<&mut RestoreJournal>,
) -> Result<()> {
    let content_ref = entry
        .content_ref
        .as_deref()
        .with_context(|| format!("文件 {} 缺少 content_ref", entry.path))?;
    let dest_path = target_path.join(&entry.path);

    if let Some(parent) = dest_path.parent() {
        fs::create_dir_all(parent)?;
    }

    let backup_path = if dest_path.exists() {
        if dest_path.is_dir() {
            anyhow::bail!("目标路径已是目录，无法覆盖文件：{}", dest_path.display());
        }
        Some(backup_existing_file(
            repo_path,
            target_path,
            &dest_path,
            journal.as_ref().map(|value| &**value),
        )?)
    } else {
        None
    };

    let temp_path = temp_output_path(&dest_path);
    write_object_to_path(conn, repo_path, content_ref, &temp_path)?;
    if dest_path.exists() {
        fs::remove_file(&dest_path)
            .with_context(|| format!("无法覆盖目标文件：{}", dest_path.display()))?;
    }
    fs::rename(&temp_path, &dest_path)
        .with_context(|| format!("无法写入目标文件：{}", dest_path.display()))?;
    apply_entry_metadata(&dest_path, entry)?;

    if let Some(journal) = journal {
        journal.operations.push(RestoreOperation::WriteFile {
            path: entry.path.clone(),
            backup_path: backup_path.as_ref().map(|value| value.to_string_lossy().to_string()),
        });
        persist_journal(repo_path, journal)?;
    }

    println!("  恢复：{}", entry.path);
    Ok(())
}

fn cleanup_extra_files(
    repo_path: &str,
    target_path: &Path,
    allowed_paths: &HashSet<String>,
    journal: &mut RestoreJournal,
) -> Result<()> {
    let mut existing_paths = HashSet::new();
    for entry in WalkDir::new(target_path).into_iter().filter_map(|item| item.ok()) {
        let path = entry.path();
        if let Ok(relative) = path.strip_prefix(target_path) {
            let relative = relative.to_string_lossy().to_string();
            if !relative.is_empty() {
                existing_paths.insert(relative);
            }
        }
    }

    let mut to_delete: Vec<String> = existing_paths
        .difference(allowed_paths)
        .cloned()
        .collect();
    to_delete.sort_by(|left, right| right.len().cmp(&left.len()));

    for relative_path in &to_delete {
        let full_path = target_path.join(relative_path);
        if full_path.is_file() {
            let backup_path = backup_existing_file(repo_path, target_path, &full_path, Some(journal))?;
            fs::remove_file(&full_path)
                .with_context(|| format!("无法删除文件：{}", full_path.display()))?;
            journal.operations.push(RestoreOperation::DeleteFile {
                path: relative_path.clone(),
                backup_path: backup_path.to_string_lossy().to_string(),
            });
            println!("  删除：{}", relative_path);
        } else if full_path.is_dir() {
            let _ = fs::remove_dir(&full_path);
        }
    }

    persist_journal(repo_path, journal)?;
    Ok(())
}

fn backup_existing_file(
    repo_path: &str,
    target_root: &Path,
    file_path: &Path,
    journal: Option<&RestoreJournal>,
) -> Result<PathBuf> {
    let Some(journal) = journal else {
        return Ok(PathBuf::new());
    };

    let relative = file_path
        .strip_prefix(target_root)
        .unwrap_or(file_path)
        .to_string_lossy()
        .replace(['\\', '/'], "__");
    let rollback_root = journal_backup_root(repo_path, &journal.restore_id);
    fs::create_dir_all(&rollback_root)?;

    let backup_path = rollback_root.join(format!("{}-{}", Uuid::new_v4(), relative));
    fs::copy(file_path, &backup_path)
        .with_context(|| format!("无法备份原文件：{}", file_path.display()))?;
    Ok(backup_path)
}

fn rollback_restore(target_path: &Path, journal: &RestoreJournal) -> Result<()> {
    for operation in journal.operations.iter().rev() {
        match operation {
            RestoreOperation::WriteFile { path, backup_path } => {
                let dest_path = target_path.join(path);
                if let Some(backup_path) = backup_path {
                    if let Some(parent) = dest_path.parent() {
                        fs::create_dir_all(parent)?;
                    }
                    fs::copy(backup_path, &dest_path)
                        .with_context(|| format!("无法回滚文件：{}", dest_path.display()))?;
                } else if dest_path.exists() {
                    fs::remove_file(&dest_path)
                        .with_context(|| format!("无法移除新建文件：{}", dest_path.display()))?;
                }
            }
            RestoreOperation::DeleteFile { path, backup_path } => {
                let dest_path = target_path.join(path);
                if let Some(parent) = dest_path.parent() {
                    fs::create_dir_all(parent)?;
                }
                fs::copy(backup_path, &dest_path)
                    .with_context(|| format!("无法恢复已删除文件：{}", dest_path.display()))?;
            }
        }
    }

    Ok(())
}

fn temp_output_path(dest_path: &Path) -> PathBuf {
    let filename = dest_path
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("restore");
    dest_path.with_file_name(format!("{}.{}.tmp", filename, Uuid::new_v4()))
}

fn apply_entry_metadata(path: &Path, entry: &EntryInfo) -> Result<()> {
    if let Some(mode) = entry.mode {
        set_permissions(path, mode)?;
    }

    if let Some(mtime) = entry.mtime {
        set_file_mtime(path, FileTime::from_unix_time(mtime, 0))
            .with_context(|| format!("无法设置修改时间：{}", path.display()))?;
    }

    Ok(())
}

fn set_permissions(path: &Path, mode: i64) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(mode as u32))
            .with_context(|| format!("无法设置权限：{}", path.display()))?;
    }

    #[cfg(not(unix))]
    {
        let mut permissions = fs::metadata(path)?.permissions();
        permissions.set_readonly(mode & 0o200 == 0);
        fs::set_permissions(path, permissions)
            .with_context(|| format!("无法设置权限：{}", path.display()))?;
    }

    Ok(())
}

fn persist_journal(repo_path: &str, journal: &RestoreJournal) -> Result<()> {
    let journal_path = Path::new(repo_path)
        .join("journal")
        .join(format!("restore-{}.json", journal.restore_id));
    fs::write(&journal_path, serde_json::to_string_pretty(journal)?)
        .with_context(|| format!("无法写入恢复日志：{}", journal_path.display()))?;
    Ok(())
}

fn journal_backup_root(repo_path: &str, restore_id: &str) -> PathBuf {
    Path::new(repo_path)
        .join("journal")
        .join(restore_id)
        .join("backup")
}

fn get_snapshot_info(conn: &Connection, snapshot_id: &str) -> Result<SnapshotInfo> {
    conn.query_row(
        "SELECT source_id FROM snapshots WHERE snapshot_id = ?",
        [snapshot_id],
        |row| Ok(SnapshotInfo { source_id: row.get(0)? }),
    )
    .with_context(|| format!("快照不存在：{}", snapshot_id))
}

fn get_source_path(conn: &Connection, source_id: &str) -> Result<String> {
    conn.query_row(
        "SELECT root_path FROM sources WHERE source_id = ?",
        [source_id],
        |row| row.get(0),
    )
    .with_context(|| format!("源不存在：{}", source_id))
}

fn get_snapshot_entries(conn: &Connection, snapshot_id: &str) -> Result<Vec<EntryInfo>> {
    let mut stmt = conn.prepare(
        "SELECT entry_type, path, mtime, mode, content_ref, is_deleted
         FROM entries WHERE snapshot_id = ? ORDER BY path",
    )?;

    let rows = stmt
        .query_map([snapshot_id], |row| {
            Ok(EntryInfo {
                entry_type: row.get(0)?,
                path: row.get(1)?,
                mtime: row.get(2)?,
                mode: row.get(3)?,
                content_ref: row.get(4)?,
                is_deleted: row.get::<_, i32>(5)? != 0,
            })
        })?
        .filter_map(|row| row.ok())
        .collect();

    Ok(rows)
}

fn get_entry(conn: &Connection, snapshot_id: &str, path: &str) -> Result<EntryInfo> {
    conn.query_row(
        "SELECT entry_type, path, mtime, mode, content_ref, is_deleted
         FROM entries WHERE snapshot_id = ? AND path = ?",
        params![snapshot_id, path],
        |row| {
            Ok(EntryInfo {
                entry_type: row.get(0)?,
                path: row.get(1)?,
                mtime: row.get(2)?,
                mode: row.get(3)?,
                content_ref: row.get(4)?,
                is_deleted: row.get::<_, i32>(5)? != 0,
            })
        },
    )
    .with_context(|| format!("条目不存在：{} (快照：{})", path, snapshot_id))
}

fn write_object_to_path(
    conn: &Connection,
    repo_path: &str,
    object_id: &str,
    dest_path: &Path,
) -> Result<()> {
    let object_type = get_object_type(conn, object_id)?;
    let bytes = read_object_bytes(conn, repo_path, object_id)?;

    if object_type == "file_manifest" {
        let manifest: FileChunkManifest = serde_json::from_slice(&bytes)
            .with_context(|| format!("无法解析文件清单对象：{}", object_id))?;
        let mut dest_file = File::create(dest_path)
            .with_context(|| format!("无法创建目标文件：{}", dest_path.display()))?;

        for chunk in manifest.chunks {
            let chunk_bytes = read_object_bytes(conn, repo_path, &chunk.object_id)?;
            dest_file.write_all(&chunk_bytes)?;
        }
        return Ok(());
    }

    let mut dest_file = File::create(dest_path)
        .with_context(|| format!("无法创建目标文件：{}", dest_path.display()))?;
    dest_file.write_all(&bytes)?;
    Ok(())
}

fn get_object_type(conn: &Connection, object_id: &str) -> Result<String> {
    conn.query_row(
        "SELECT object_type FROM objects WHERE object_id = ?",
        [object_id],
        |row| row.get(0),
    )
    .with_context(|| format!("对象不存在：{}", object_id))
}

fn read_object_bytes(conn: &Connection, repo_path: &str, object_id: &str) -> Result<Vec<u8>> {
    let (volume_id, offset, stored_size, compression): (String, i64, i64, String) = conn.query_row(
        "SELECT volume_id, offset, stored_size, compression FROM objects WHERE object_id = ?",
        [object_id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
    )?;

    let filename: String = conn.query_row(
        "SELECT filename FROM volumes WHERE volume_id = ?",
        [volume_id],
        |row| row.get(0),
    )?;

    let volume_path = Path::new(repo_path).join("volumes").join(filename);
    let mut volume_file = File::open(&volume_path)
        .with_context(|| format!("无法打开卷文件：{}", volume_path.display()))?;
    volume_file.seek(SeekFrom::Start(offset as u64))?;

    let mut compressed = vec![0u8; stored_size as usize];
    volume_file.read_exact(&mut compressed)?;

    if compression == "zstd" {
        let mut decoder = ZstdDecoder::new(&compressed[..])?;
        let mut bytes = Vec::new();
        decoder.read_to_end(&mut bytes)?;
        Ok(bytes)
    } else {
        Ok(compressed)
    }
}
