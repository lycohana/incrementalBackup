//! 备份模块 - 备份引擎实现

use anyhow::{Context, Result};
use blake3::Hasher;
use chrono::Utc;
use rusqlite::{params, Connection, OptionalExtension};
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{BufReader, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::time::UNIX_EPOCH;
use uuid::Uuid;
use walkdir::WalkDir;
use zstd::stream::write::Encoder as ZstdEncoder;

use crate::local_state::LocalState;
use crate::models::{ChunkRef, FileChunkManifest, RepositoryConfig};
use crate::repository::Repository;

const SAMPLE_WINDOW_BYTES: usize = 64 * 1024;
const STREAM_BUFFER_BYTES: usize = 256 * 1024;

/// 备份统计
#[derive(Debug, Default)]
pub struct BackupStats {
    pub scanned_files: i64,
    pub unchanged_files: i64,
    pub new_objects: i64,
    pub bytes_read: i64,
    pub bytes_written: i64,
    pub deleted_files: i64,
}

struct SourceInfo {
    name: String,
    root_path: String,
    last_snapshot_id: Option<String>,
}

struct ExistingEntry {
    content_ref: String,
    fingerprint: Option<String>,
}

struct StoredContent {
    content_ref: String,
    fingerprint: String,
}

struct Chunker {
    buffer: Vec<u8>,
    rolling_hash: u64,
    min_size: usize,
    target_size: usize,
    max_size: usize,
}

impl Chunker {
    fn new(config: &RepositoryConfig) -> Self {
        Self {
            buffer: Vec::with_capacity(config.chunk_target_bytes as usize),
            rolling_hash: 0,
            min_size: config.chunk_min_bytes as usize,
            target_size: config.chunk_target_bytes as usize,
            max_size: config.chunk_max_bytes as usize,
        }
    }

    fn push(&mut self, byte: u8) -> Option<Vec<u8>> {
        self.buffer.push(byte);
        self.rolling_hash = self
            .rolling_hash
            .rotate_left(1)
            .wrapping_add((byte as u64).wrapping_mul(0x9E37_79B1));

        if self.should_cut() {
            return Some(self.take_chunk());
        }

        None
    }

    fn finish(&mut self) -> Option<Vec<u8>> {
        if self.buffer.is_empty() {
            None
        } else {
            Some(self.take_chunk())
        }
    }

    fn should_cut(&self) -> bool {
        let len = self.buffer.len();
        if len < self.min_size {
            return false;
        }

        len >= self.max_size || (len >= self.target_size && (self.rolling_hash & 0x0fff) == 0)
    }

    fn take_chunk(&mut self) -> Vec<u8> {
        self.rolling_hash = 0;
        std::mem::take(&mut self.buffer)
    }
}

/// 运行备份作业
pub async fn run_backup(source_id: &str, mode: &str) -> Result<()> {
    let state = LocalState::load()?;
    let repo_path = state
        .opened_repo_path
        .ok_or_else(|| anyhow::anyhow!("没有打开的仓库，请先执行 repo open"))?;

    let conn = Repository::open_db(&repo_path)?;
    let config = Repository::load_config(&conn)?;
    let source_info = get_source_info(&conn, source_id)?;
    let source_path = Path::new(&source_info.root_path);

    if !source_path.exists() {
        anyhow::bail!("源路径不存在：{}", source_path.display());
    }

    let repo_path_buf = Path::new(&repo_path).canonicalize()?;
    let source_path_buf = source_path.canonicalize()?;
    if source_path_buf.starts_with(&repo_path_buf) {
        anyhow::bail!("不能备份仓库自身路径：源路径包含仓库路径");
    }

    println!("开始备份源：{} ({})", source_info.name, source_info.root_path);

    let snapshot_id = Uuid::new_v4().to_string();
    let snapshot_kind = resolve_snapshot_kind(mode, source_info.last_snapshot_id.is_some());
    let parent_snapshot_id = if snapshot_kind == "incremental" {
        source_info.last_snapshot_id.as_deref()
    } else {
        None
    };

    create_snapshot(&conn, &snapshot_id, source_id, snapshot_kind, parent_snapshot_id)?;
    let stats = perform_backup(&conn, &repo_path, &snapshot_id, source_path, &config)?;
    update_snapshot_stats(&conn, &snapshot_id, &stats)?;

    conn.execute(
        "UPDATE sources SET last_snapshot_id = ? WHERE source_id = ?",
        params![snapshot_id, source_id],
    )?;

    write_manifest_summary(&repo_path, &snapshot_id, snapshot_kind, &stats)?;

    println!("备份完成：");
    println!("  快照 ID: {}", snapshot_id);
    println!("  扫描文件数：{}", stats.scanned_files);
    println!("  未变化文件数：{}", stats.unchanged_files);
    println!("  新对象数：{}", stats.new_objects);
    println!("  读取字节数：{}", stats.bytes_read);
    println!("  写入字节数：{}", stats.bytes_written);
    println!("  删除文件数：{}", stats.deleted_files);

    Ok(())
}

pub fn create_safety_snapshot(source_id: &str, source_root: &Path) -> Result<String> {
    let state = LocalState::load()?;
    let repo_path = state
        .opened_repo_path
        .ok_or_else(|| anyhow::anyhow!("没有打开的仓库，请先执行 repo open"))?;
    let conn = Repository::open_db(&repo_path)?;
    let config = Repository::load_config(&conn)?;
    let source_info = get_source_info(&conn, source_id)?;

    let snapshot_id = Uuid::new_v4().to_string();
    create_snapshot(
        &conn,
        &snapshot_id,
        source_id,
        "safety",
        source_info.last_snapshot_id.as_deref(),
    )?;

    let stats = perform_backup(&conn, &repo_path, &snapshot_id, source_root, &config)?;
    update_snapshot_stats(&conn, &snapshot_id, &stats)?;
    write_manifest_summary(&repo_path, &snapshot_id, "safety", &stats)?;

    Ok(snapshot_id)
}

fn resolve_snapshot_kind(mode: &str, has_previous_snapshot: bool) -> &'static str {
    match mode {
        "full" => "full",
        "incremental" if has_previous_snapshot => "incremental",
        "auto" if has_previous_snapshot => "incremental",
        _ => "full",
    }
}

fn get_source_info(conn: &Connection, source_id: &str) -> Result<SourceInfo> {
    conn.query_row(
        "SELECT name, root_path, last_snapshot_id FROM sources WHERE source_id = ?",
        [source_id],
        |row| {
            Ok(SourceInfo {
                name: row.get(0)?,
                root_path: row.get(1)?,
                last_snapshot_id: row.get(2)?,
            })
        },
    )
    .with_context(|| format!("源不存在：{}", source_id))
}

fn create_snapshot(
    conn: &Connection,
    snapshot_id: &str,
    source_id: &str,
    kind: &str,
    parent_snapshot_id: Option<&str>,
) -> Result<()> {
    conn.execute(
        "INSERT INTO snapshots (snapshot_id, source_id, kind, created_at, parent_snapshot_id, status)
         VALUES (?, ?, ?, ?, ?, 'running')",
        params![
            snapshot_id,
            source_id,
            kind,
            Utc::now().to_rfc3339(),
            parent_snapshot_id
        ],
    )?;

    Ok(())
}

fn update_snapshot_stats(conn: &Connection, snapshot_id: &str, stats: &BackupStats) -> Result<()> {
    conn.execute(
        "UPDATE snapshots SET
            status = 'completed',
            scanned_files = ?,
            unchanged_files = ?,
            new_objects = ?,
            bytes_read = ?,
            bytes_written = ?,
            deleted_files = ?
         WHERE snapshot_id = ?",
        params![
            stats.scanned_files,
            stats.unchanged_files,
            stats.new_objects,
            stats.bytes_read,
            stats.bytes_written,
            stats.deleted_files,
            snapshot_id
        ],
    )?;

    Ok(())
}

fn perform_backup(
    conn: &Connection,
    repo_path: &str,
    snapshot_id: &str,
    source_path: &Path,
    config: &RepositoryConfig,
) -> Result<BackupStats> {
    let mut stats = BackupStats::default();
    let mut current_paths = HashSet::new();

    for entry in WalkDir::new(source_path).into_iter().filter_map(|item| item.ok()) {
        let path = entry.path();
        let relative_path = path
            .strip_prefix(source_path)
            .map(|value| value.to_string_lossy().to_string())
            .unwrap_or_default();

        current_paths.insert(relative_path.clone());
        let metadata = entry.metadata()?;
        let mtime = Some(metadata_mtime(&metadata)?);
        let mode = metadata_mode(&metadata);

        if entry.file_type().is_dir() {
            insert_entry(
                conn,
                snapshot_id,
                &relative_path,
                "dir",
                0,
                mtime,
                mode,
                None,
                None,
                false,
            )?;
            stats.scanned_files += 1;
            continue;
        }

        if !entry.file_type().is_file() {
            continue;
        }

        stats.scanned_files += 1;
        let file_size = metadata.len() as i64;

        if let Some(existing) = check_file_unchanged(
            conn,
            snapshot_id,
            &relative_path,
            path,
            file_size,
            mtime,
            &mut stats,
        )? {
            stats.unchanged_files += 1;
            insert_entry(
                conn,
                snapshot_id,
                &relative_path,
                "file",
                file_size,
                mtime,
                mode,
                existing.fingerprint.as_deref(),
                Some(existing.content_ref.as_str()),
                false,
            )?;
            continue;
        }

        let stored = if file_size as u64 <= config.small_file_threshold_bytes as u64 {
            process_small_file(conn, repo_path, path, &mut stats)?
        } else {
            process_large_file(conn, repo_path, path, file_size, config, &mut stats)?
        };

        insert_entry(
            conn,
            snapshot_id,
            &relative_path,
            "file",
            file_size,
            mtime,
            mode,
            Some(stored.fingerprint.as_str()),
            Some(stored.content_ref.as_str()),
            false,
        )?;
    }

    detect_deleted_files(conn, snapshot_id, &current_paths, &mut stats)?;
    Ok(stats)
}

fn insert_entry(
    conn: &Connection,
    snapshot_id: &str,
    relative_path: &str,
    entry_type: &str,
    size: i64,
    mtime: Option<i64>,
    mode: Option<i64>,
    fingerprint: Option<&str>,
    content_ref: Option<&str>,
    is_deleted: bool,
) -> Result<()> {
    conn.execute(
        "INSERT INTO entries (entry_id, snapshot_id, path, entry_type, size, mtime, mode, fingerprint, content_ref, is_deleted)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        params![
            Uuid::new_v4().to_string(),
            snapshot_id,
            relative_path,
            entry_type,
            size,
            mtime,
            mode,
            fingerprint,
            content_ref,
            if is_deleted { 1 } else { 0 }
        ],
    )?;

    Ok(())
}

fn metadata_mtime(metadata: &fs::Metadata) -> Result<i64> {
    Ok(metadata
        .modified()?
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64)
}

fn metadata_mode(metadata: &fs::Metadata) -> Option<i64> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        Some(metadata.permissions().mode() as i64)
    }

    #[cfg(not(unix))]
    {
        if metadata.permissions().readonly() {
            Some(0o444)
        } else {
            Some(0o644)
        }
    }
}

fn detect_deleted_files(
    conn: &Connection,
    current_snapshot_id: &str,
    current_paths: &HashSet<String>,
    stats: &mut BackupStats,
) -> Result<()> {
    let source_id: String = conn.query_row(
        "SELECT source_id FROM snapshots WHERE snapshot_id = ?",
        [current_snapshot_id],
        |row| row.get(0),
    )?;

    if let Some(prev_id) = last_completed_snapshot(conn, &source_id, current_snapshot_id)? {
        let mut stmt = conn.prepare(
            "SELECT path FROM entries WHERE snapshot_id = ? AND entry_type = 'file' AND is_deleted = 0",
        )?;

        let prev_paths: Vec<String> = stmt
            .query_map([prev_id], |row| row.get(0))?
            .filter_map(|row| row.ok())
            .collect();

        for prev_path in prev_paths {
            if !current_paths.contains(&prev_path) {
                insert_entry(
                    conn,
                    current_snapshot_id,
                    &prev_path,
                    "file",
                    0,
                    None,
                    None,
                    None,
                    None,
                    true,
                )?;
                stats.deleted_files += 1;
            }
        }
    }

    Ok(())
}

fn check_file_unchanged(
    conn: &Connection,
    current_snapshot_id: &str,
    relative_path: &str,
    path: &Path,
    size: i64,
    mtime: Option<i64>,
    stats: &mut BackupStats,
) -> Result<Option<ExistingEntry>> {
    let source_id: String = conn.query_row(
        "SELECT source_id FROM snapshots WHERE snapshot_id = ?",
        [current_snapshot_id],
        |row| row.get(0),
    )?;

    let Some(prev_id) = last_completed_snapshot(conn, &source_id, current_snapshot_id)? else {
        return Ok(None);
    };

    let entry: Option<(String, i64, Option<i64>, Option<String>)> = conn
        .query_row(
            "SELECT content_ref, size, mtime, fingerprint FROM entries
             WHERE snapshot_id = ? AND path = ? AND entry_type = 'file' AND is_deleted = 0",
            params![prev_id, relative_path],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;

    let Some((content_ref, prev_size, prev_mtime, prev_fingerprint)) = entry else {
        return Ok(None);
    };

    if prev_size == size && prev_mtime == mtime {
        return Ok(Some(ExistingEntry {
            content_ref,
            fingerprint: prev_fingerprint,
        }));
    }

    if prev_size == size {
        let (current_fingerprint, sampled_bytes) = compute_sample_fingerprint(path, size as u64)?;
        stats.bytes_read += sampled_bytes;
        if prev_fingerprint.as_deref() == Some(current_fingerprint.as_str()) {
            return Ok(Some(ExistingEntry {
                content_ref,
                fingerprint: Some(current_fingerprint),
            }));
        }
    }

    Ok(None)
}

fn last_completed_snapshot(
    conn: &Connection,
    source_id: &str,
    current_snapshot_id: &str,
) -> Result<Option<String>> {
    conn.query_row(
        "SELECT snapshot_id FROM snapshots
         WHERE source_id = ? AND status = 'completed' AND snapshot_id != ?
         ORDER BY created_at DESC LIMIT 1",
        params![source_id, current_snapshot_id],
        |row| row.get(0),
    )
    .optional()
    .map_err(Into::into)
}

fn process_small_file(
    conn: &Connection,
    repo_path: &str,
    path: &Path,
    stats: &mut BackupStats,
) -> Result<StoredContent> {
    let content = fs::read(path).with_context(|| format!("无法读取文件：{}", path.display()))?;
    stats.bytes_read += content.len() as i64;

    let checksum = checksum_hex(&content);
    let object_id = store_object(conn, repo_path, "file_blob", &content, stats)?;

    Ok(StoredContent {
        content_ref: object_id,
        fingerprint: checksum,
    })
}

fn process_large_file(
    conn: &Connection,
    repo_path: &str,
    path: &Path,
    file_size: i64,
    config: &RepositoryConfig,
    stats: &mut BackupStats,
) -> Result<StoredContent> {
    let (fingerprint, sampled_bytes) = compute_sample_fingerprint(path, file_size as u64)?;
    stats.bytes_read += sampled_bytes;

    let file = File::open(path).with_context(|| format!("无法打开文件：{}", path.display()))?;
    let mut reader = BufReader::with_capacity(STREAM_BUFFER_BYTES, file);
    let mut read_buffer = [0u8; STREAM_BUFFER_BYTES];
    let mut chunker = Chunker::new(config);
    let mut chunks = Vec::new();

    loop {
        let read_len = reader.read(&mut read_buffer)?;
        if read_len == 0 {
            break;
        }
        stats.bytes_read += read_len as i64;

        for byte in &read_buffer[..read_len] {
            if let Some(chunk) = chunker.push(*byte) {
                chunks.push(store_chunk(conn, repo_path, &chunk, stats)?);
            }
        }
    }

    if let Some(chunk) = chunker.finish() {
        chunks.push(store_chunk(conn, repo_path, &chunk, stats)?);
    }

    let manifest = FileChunkManifest {
        version: 1,
        file_size,
        chunks,
    };

    let manifest_bytes = serde_json::to_vec(&manifest)?;
    let manifest_id = store_object(conn, repo_path, "file_manifest", &manifest_bytes, stats)?;
    ensure_file_manifest_rows(conn, &manifest_id, &manifest)?;

    Ok(StoredContent {
        content_ref: manifest_id,
        fingerprint,
    })
}

fn store_chunk(
    conn: &Connection,
    repo_path: &str,
    chunk: &[u8],
    stats: &mut BackupStats,
) -> Result<ChunkRef> {
    let object_id = store_object(conn, repo_path, "chunk_blob", chunk, stats)?;
    Ok(ChunkRef {
        object_id,
        raw_size: chunk.len() as i64,
    })
}

fn ensure_file_manifest_rows(
    conn: &Connection,
    manifest_id: &str,
    manifest: &FileChunkManifest,
) -> Result<()> {
    let existing_rows: i64 = conn.query_row(
        "SELECT COUNT(1) FROM file_manifests WHERE file_object_id = ?",
        [manifest_id],
        |row| row.get(0),
    )?;

    if existing_rows > 0 {
        return Ok(());
    }

    for (index, chunk) in manifest.chunks.iter().enumerate() {
        conn.execute(
            "INSERT INTO file_manifests (manifest_id, file_object_id, chunk_index, chunk_object_id, chunk_raw_size)
             VALUES (?, ?, ?, ?, ?)",
            params![
                Uuid::new_v4().to_string(),
                manifest_id,
                index as i64,
                chunk.object_id,
                chunk.raw_size
            ],
        )?;
    }

    Ok(())
}

fn store_object(
    conn: &Connection,
    repo_path: &str,
    object_type: &str,
    raw_bytes: &[u8],
    stats: &mut BackupStats,
) -> Result<String> {
    let checksum = checksum_hex(raw_bytes);
    if let Some(existing_id) = find_existing_object(conn, object_type, &checksum)? {
        return Ok(existing_id);
    }

    let compressed = compress_data(raw_bytes)?;
    stats.bytes_written += compressed.len() as i64;

    let object_id = Uuid::new_v4().to_string();
    let (volume_id, offset) = get_or_create_volume(conn, repo_path, compressed.len() as u64)?;
    append_to_volume(conn, repo_path, &volume_id, &compressed)?;

    let new_size = offset + compressed.len() as u64;
    conn.execute(
        "UPDATE volumes SET size_bytes = ? WHERE volume_id = ?",
        params![new_size as i64, volume_id],
    )?;

    conn.execute(
        "INSERT INTO objects (object_id, object_type, raw_size, stored_size, checksum, volume_id, offset, compression, encryption, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, 'zstd', 'none', ?)",
        params![
            object_id,
            object_type,
            raw_bytes.len() as i64,
            compressed.len() as i64,
            checksum,
            volume_id,
            offset as i64,
            Utc::now().to_rfc3339()
        ],
    )?;

    stats.new_objects += 1;
    Ok(object_id)
}

fn find_existing_object(conn: &Connection, object_type: &str, checksum: &str) -> Result<Option<String>> {
    conn.query_row(
        "SELECT object_id FROM objects WHERE checksum = ? AND object_type = ?",
        params![checksum, object_type],
        |row| row.get(0),
    )
    .optional()
    .map_err(Into::into)
}

fn compute_sample_fingerprint(path: &Path, file_size: u64) -> Result<(String, i64)> {
    let mut file = File::open(path).with_context(|| format!("无法打开文件：{}", path.display()))?;
    let mut hasher = Hasher::new();
    hasher.update(&file_size.to_le_bytes());

    if file_size == 0 {
        return Ok((hasher.finalize().to_hex().to_string(), 0));
    }

    let mut sampled_bytes = 0i64;
    if file_size <= (SAMPLE_WINDOW_BYTES as u64 * 3) {
        let mut bytes = Vec::with_capacity(file_size as usize);
        file.read_to_end(&mut bytes)?;
        hasher.update(&bytes);
        sampled_bytes += bytes.len() as i64;
        return Ok((hasher.finalize().to_hex().to_string(), sampled_bytes));
    }

    let positions = [
        0,
        (file_size / 2).saturating_sub((SAMPLE_WINDOW_BYTES / 2) as u64),
        file_size.saturating_sub(SAMPLE_WINDOW_BYTES as u64),
    ];

    let mut sample = vec![0u8; SAMPLE_WINDOW_BYTES];
    for position in positions {
        file.seek(SeekFrom::Start(position))?;
        file.read_exact(&mut sample)?;
        hasher.update(&sample);
        sampled_bytes += SAMPLE_WINDOW_BYTES as i64;
    }

    Ok((hasher.finalize().to_hex().to_string(), sampled_bytes))
}

fn checksum_hex(data: &[u8]) -> String {
    let mut hasher = Hasher::new();
    hasher.update(data);
    hasher.finalize().to_hex().to_string()
}

fn compress_data(data: &[u8]) -> Result<Vec<u8>> {
    let mut encoder = ZstdEncoder::new(Vec::new(), 3)?;
    encoder.write_all(data)?;
    Ok(encoder.finish()?)
}

fn get_or_create_volume(conn: &Connection, repo_path: &str, needed_size: u64) -> Result<(String, u64)> {
    let active_volume: Option<(String, u64)> = conn
        .query_row(
            "SELECT volume_id, size_bytes FROM volumes WHERE status = 'active' ORDER BY created_at DESC LIMIT 1",
            [],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)? as u64)),
        )
        .optional()?;

    let config = Repository::load_config(conn)?;
    let volume_size = config.volume_size_bytes as u64;

    if let Some((volume_id, current_size)) = active_volume {
        if current_size + needed_size <= volume_size {
            return Ok((volume_id, current_size));
        }
    }

    let volume_id = Uuid::new_v4().to_string();
    let filename = format!("segment-{}.bin", volume_id);

    conn.execute(
        "INSERT INTO volumes (volume_id, filename, size_bytes, status, created_at) VALUES (?, ?, 0, 'active', ?)",
        params![volume_id, filename, Utc::now().to_rfc3339()],
    )?;

    let volume_path = Path::new(repo_path).join("volumes").join(&filename);
    File::create(&volume_path)
        .with_context(|| format!("无法创建卷文件：{}", volume_path.display()))?;

    Ok((volume_id, 0))
}

fn append_to_volume(conn: &Connection, repo_path: &str, volume_id: &str, data: &[u8]) -> Result<()> {
    let filename: String = conn.query_row(
        "SELECT filename FROM volumes WHERE volume_id = ?",
        [volume_id],
        |row| row.get(0),
    )?;

    let volume_path = Path::new(repo_path).join("volumes").join(filename);
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(&volume_path)
        .with_context(|| format!("无法打开卷文件：{}", volume_path.display()))?;
    file.write_all(data)?;
    Ok(())
}

fn write_manifest_summary(
    repo_path: &str,
    snapshot_id: &str,
    snapshot_kind: &str,
    stats: &BackupStats,
) -> Result<()> {
    let manifest_path = Path::new(repo_path)
        .join("manifests")
        .join(format!("snapshot-{}.json", snapshot_id));

    let summary = serde_json::json!({
        "snapshot_id": snapshot_id,
        "snapshot_kind": snapshot_kind,
        "created_at": Utc::now().to_rfc3339(),
        "stats": {
            "scanned_files": stats.scanned_files,
            "unchanged_files": stats.unchanged_files,
            "new_objects": stats.new_objects,
            "bytes_read": stats.bytes_read,
            "bytes_written": stats.bytes_written,
            "deleted_files": stats.deleted_files,
        }
    });

    fs::write(&manifest_path, serde_json::to_string_pretty(&summary)?)
        .with_context(|| format!("无法写入 manifest：{}", manifest_path.display()))?;

    Ok(())
}
