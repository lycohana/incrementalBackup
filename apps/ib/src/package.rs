//! 便携快照包模块 - 对外可携带的 .ibk 快照包

use anyhow::{Context, Result};
use blake3::Hasher;
use chrono::Utc;
use filetime::{set_file_mtime, FileTime};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use uuid::Uuid;
use zstd::stream::read::Decoder as ZstdDecoder;

use crate::local_state::{path_to_string, resolve_existing_path, resolve_path, LocalState};
use crate::models::FileChunkManifest;
use crate::repository::Repository;

const PACKAGE_MAGIC: &[u8; 8] = b"IBKPKG01";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PortablePackageType {
    Full,
    Incremental,
}

impl PortablePackageType {
    pub fn from_str(value: &str) -> Result<Self> {
        match value {
            "full" => Ok(Self::Full),
            "incremental" => Ok(Self::Incremental),
            other => anyhow::bail!("不支持的包模式：{}，仅支持 full/incremental", other),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::Incremental => "incremental",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PortableEntry {
    pub path: String,
    pub entry_type: String,
    pub size: i64,
    pub mtime: Option<i64>,
    pub mode: Option<i64>,
    pub content_ref: Option<String>,
    pub is_deleted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PortableObjectIndex {
    pub object_id: String,
    pub object_type: String,
    pub checksum: String,
    pub compression: String,
    pub raw_size: i64,
    pub stored_size: i64,
    pub payload_offset: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PortablePackageManifest {
    pub version: u32,
    pub package_id: String,
    pub package_type: PortablePackageType,
    pub snapshot_id: String,
    pub source_id: String,
    pub source_root: String,
    pub created_at: String,
    pub parent_snapshot_id: Option<String>,
    pub base_full_snapshot_id: Option<String>,
    pub entry_count: usize,
    pub object_count: usize,
    pub entries: Vec<PortableEntry>,
    pub objects: Vec<PortableObjectIndex>,
}

#[derive(Debug, Clone)]
pub struct PackageRecord {
    pub id: String,
    pub snapshot_id: String,
    pub package_type: String,
    pub package_format: String,
    pub output_path: String,
    pub created_at: String,
    pub entry_count: i64,
    pub object_count: i64,
}

#[derive(Debug, Clone)]
pub struct PackageExportResult {
    pub manifest: PortablePackageManifest,
    pub output_path: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PackageVerificationResult {
    pub path: String,
    pub package_type: Option<String>,
    pub package_format: String,
    pub entry_count: usize,
    pub object_count: usize,
    pub verified_objects: usize,
    pub status: String,
    pub details: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExportFormat {
    Ibk,
    SevenZip,
}

impl ExportFormat {
    pub fn from_str(value: &str) -> Result<Self> {
        match value {
            "ibk" => Ok(Self::Ibk),
            "7z" => Ok(Self::SevenZip),
            other => anyhow::bail!("不支持的导出格式：{}，仅支持 ibk/7z", other),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Ibk => "ibk",
            Self::SevenZip => "7z",
        }
    }
}

#[derive(Debug)]
struct SnapshotContext {
    snapshot_id: String,
    source_id: String,
    source_root: String,
    parent_snapshot_id: Option<String>,
}

#[derive(Debug)]
struct StoredObjectMeta {
    object_id: String,
    object_type: String,
    checksum: String,
    compression: String,
    raw_size: i64,
    stored_size: i64,
    volume_id: String,
    offset: i64,
}

pub async fn export_snapshot_package(
    snapshot_id: &str,
    mode: &str,
    format: &str,
    output: &str,
) -> Result<PackageExportResult> {
    let repo_path = opened_repository_path()?;
    let conn = Repository::open_db(&repo_path)?;
    let snapshot = load_snapshot_context(&conn, snapshot_id)?;
    let package_type = PortablePackageType::from_str(mode)?;
    let export_format = ExportFormat::from_str(format)?;

    let entries = load_snapshot_entries(&conn, snapshot_id)?;
    let portable_entries = match package_type {
        PortablePackageType::Full => build_full_entries(entries),
        PortablePackageType::Incremental => build_incremental_entries(&conn, &snapshot, &entries)?,
    };

    let object_ids = referenced_object_ids(&conn, &portable_entries)?;
    let stored_objects = load_stored_objects(&conn, &object_ids)?;
    let object_indexes = build_object_index(&stored_objects);
    let package_id = Uuid::new_v4().to_string();
    let created_at = Utc::now().to_rfc3339();
    let output_path = resolve_export_output_path(output, snapshot_id, &package_type, export_format)?;

    if let Some(parent) = output_path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("无法创建导出目录：{}", parent.display()))?;
    }

    let manifest = PortablePackageManifest {
        version: 1,
        package_id: package_id.clone(),
        package_type: package_type.clone(),
        snapshot_id: snapshot.snapshot_id.clone(),
        source_id: snapshot.source_id.clone(),
        source_root: snapshot.source_root.clone(),
        created_at: created_at.clone(),
        parent_snapshot_id: snapshot.parent_snapshot_id.clone(),
        base_full_snapshot_id: resolve_base_full_snapshot_id(&conn, &snapshot)?,
        entry_count: portable_entries.len(),
        object_count: object_indexes.len(),
        entries: portable_entries,
        objects: object_indexes,
    };

    match export_format {
        ExportFormat::Ibk => {
            write_package_file(&repo_path, &conn, &manifest, &stored_objects, &output_path)?;
        }
        ExportFormat::SevenZip => {
            if package_type != PortablePackageType::Full {
                anyhow::bail!("7z 导出仅支持 full 快照包");
            }
            export_full_snapshot_as_7z(&repo_path, &conn, &manifest, &output_path)?;
        }
    }
    record_package_export(&conn, &manifest, export_format, &output_path)?;

    Ok(PackageExportResult {
        manifest,
        output_path,
    })
}

fn resolve_export_output_path(
    output: &str,
    snapshot_id: &str,
    package_type: &PortablePackageType,
    export_format: ExportFormat,
) -> Result<PathBuf> {
    let candidate = resolve_path(output)?;

    if is_directory_like_output(&candidate) {
        let extension = match export_format {
            ExportFormat::Ibk => "ibk",
            ExportFormat::SevenZip => "7z",
        };
        let filename = format!(
            "snapshot-{}-{}.{}",
            snapshot_id,
            package_type.as_str(),
            extension
        );
        return Ok(candidate.join(filename));
    }

    if candidate.file_name().is_none() {
        anyhow::bail!(
            "无效的输出路径：{}。请提供文件路径，或提供一个已存在的目录路径",
            candidate.display()
        );
    }

    Ok(candidate)
}

fn is_directory_like_output(path: &Path) -> bool {
    if path.is_dir() {
        return true;
    }

    let raw = path.as_os_str().to_string_lossy();
    if raw.ends_with('/') || raw.ends_with('\\') {
        return true;
    }

    if path.parent().is_none() {
        return true;
    }

    false
}

pub async fn inspect_package(path: &str) -> Result<PortablePackageManifest> {
    let package_path = resolve_existing_path(path)?;
    let (manifest, _) = load_package_manifest(&package_path)?;
    Ok(manifest)
}

pub async fn verify_package(path: &str) -> Result<PackageVerificationResult> {
    let package_path = resolve_existing_path(path)?;
    let extension = package_path
        .extension()
        .and_then(|value| value.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();

    match extension.as_str() {
        "7z" => verify_7z_package(&package_path),
        _ => verify_ibk_package(&package_path),
    }
}

pub async fn list_packages() -> Result<Vec<PackageRecord>> {
    let repo_path = opened_repository_path()?;
    let conn = Repository::open_db(&repo_path)?;

    let mut stmt = conn.prepare(
        "SELECT package_id, snapshot_id, package_type, package_format, output_path, created_at, entry_count, object_count
         FROM packages
         ORDER BY created_at DESC",
    )?;

    let packages = stmt
        .query_map([], |row| {
            Ok(PackageRecord {
                id: row.get(0)?,
                snapshot_id: row.get(1)?,
                package_type: row.get(2)?,
                package_format: row.get(3)?,
                output_path: row.get(4)?,
                created_at: row.get(5)?,
                entry_count: row.get(6)?,
                object_count: row.get(7)?,
            })
        })?
        .filter_map(|row| row.ok())
        .collect();

    Ok(packages)
}

pub async fn extract_full_package(path: &str, target: &str) -> Result<()> {
    let package_path = resolve_existing_path(path)?;
    let (manifest, payload_start) = load_package_manifest(&package_path)?;

    if manifest.package_type != PortablePackageType::Full {
        anyhow::bail!("{} 是增量包，请使用 package apply", package_path.display());
    }

    let target_path = resolve_path(target)?;
    materialize_entries(
        &target_path,
        &manifest.entries,
        &mut |object_id, dest_path| {
            write_object_from_package_to_path(
                &package_path,
                payload_start,
                &manifest,
                object_id,
                dest_path,
            )
        },
    )
}

pub async fn apply_incremental_packages(
    base_package: &str,
    incrementals: &[String],
    target: &str,
) -> Result<()> {
    let base_path = resolve_existing_path(base_package)?;
    let (base_manifest, base_payload_start) = load_package_manifest(&base_path)?;

    if base_manifest.package_type != PortablePackageType::Full {
        anyhow::bail!("基础包必须是 full package");
    }

    let mut state: BTreeMap<String, PortableEntry> = BTreeMap::new();
    for entry in &base_manifest.entries {
        if !entry.is_deleted && !entry.path.is_empty() {
            state.insert(entry.path.clone(), entry.clone());
        }
    }

    let mut object_sources: HashMap<String, (PathBuf, u64, PortablePackageManifest)> = HashMap::new();
    for object in &base_manifest.objects {
        object_sources.insert(
            object.object_id.clone(),
            (base_path.clone(), base_payload_start, base_manifest.clone()),
        );
    }

    for incremental in incrementals {
        let path = resolve_existing_path(incremental)?;
        let (manifest, payload_start) = load_package_manifest(&path)?;
        if manifest.package_type != PortablePackageType::Incremental {
            anyhow::bail!("{} 不是增量包", path.display());
        }

        for object in &manifest.objects {
            object_sources.insert(
                object.object_id.clone(),
                (path.clone(), payload_start, manifest.clone()),
            );
        }

        for entry in &manifest.entries {
            if entry.path.is_empty() {
                continue;
            }
            if entry.is_deleted {
                state.remove(&entry.path);
            } else {
                state.insert(entry.path.clone(), entry.clone());
            }
        }
    }

    let active_entries: Vec<PortableEntry> = state.into_values().collect();
    let target_path = resolve_path(target)?;

    materialize_entries(&target_path, &active_entries, &mut |object_id, dest_path| {
        let (package_path, payload_start, manifest) = object_sources
            .get(object_id)
            .with_context(|| format!("对象 {} 不在提供的包链中", object_id))?;
        write_object_from_package_to_path(package_path, *payload_start, manifest, object_id, dest_path)
    })
}

fn opened_repository_path() -> Result<String> {
    let state = LocalState::load()?;
    state
        .opened_repo_path
        .ok_or_else(|| anyhow::anyhow!("没有打开的仓库，请先执行 repo open"))
}

fn load_snapshot_context(conn: &Connection, snapshot_id: &str) -> Result<SnapshotContext> {
    conn.query_row(
        "SELECT s.snapshot_id, s.source_id, src.root_path, s.parent_snapshot_id
         FROM snapshots s
         JOIN sources src ON src.source_id = s.source_id
         WHERE s.snapshot_id = ?",
        [snapshot_id],
        |row| {
            Ok(SnapshotContext {
                snapshot_id: row.get(0)?,
                source_id: row.get(1)?,
                source_root: row.get(2)?,
                parent_snapshot_id: row.get(3)?,
            })
        },
    )
    .with_context(|| format!("快照不存在：{}", snapshot_id))
}

fn load_snapshot_entries(conn: &Connection, snapshot_id: &str) -> Result<Vec<PortableEntry>> {
    let mut stmt = conn.prepare(
        "SELECT path, entry_type, size, mtime, mode, content_ref, is_deleted
         FROM entries
         WHERE snapshot_id = ?
         ORDER BY path",
    )?;

    let entries = stmt
        .query_map([snapshot_id], |row| {
            Ok(PortableEntry {
                path: row.get(0)?,
                entry_type: row.get(1)?,
                size: row.get(2)?,
                mtime: row.get(3)?,
                mode: row.get(4)?,
                content_ref: row.get(5)?,
                is_deleted: row.get::<_, i32>(6)? != 0,
            })
        })?
        .filter_map(|row| row.ok())
        .collect();

    Ok(entries)
}

fn build_full_entries(entries: Vec<PortableEntry>) -> Vec<PortableEntry> {
    entries
        .into_iter()
        .filter(|entry| !entry.is_deleted && !entry.path.is_empty())
        .collect()
}

fn build_incremental_entries(
    conn: &Connection,
    snapshot: &SnapshotContext,
    current_entries: &[PortableEntry],
) -> Result<Vec<PortableEntry>> {
    let parent_snapshot_id = snapshot
        .parent_snapshot_id
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("快照 {} 没有父快照，无法导出增量包", snapshot.snapshot_id))?;
    let parent_entries = load_snapshot_entries(conn, parent_snapshot_id)?;
    let parent_map: HashMap<String, PortableEntry> = parent_entries
        .into_iter()
        .filter(|entry| !entry.path.is_empty())
        .map(|entry| (entry.path.clone(), entry))
        .collect();

    let mut deltas = Vec::new();
    for entry in current_entries {
        if entry.path.is_empty() {
            continue;
        }
        match parent_map.get(&entry.path) {
            Some(previous) if previous == entry => {}
            _ => deltas.push(entry.clone()),
        }
    }

    Ok(deltas)
}

fn referenced_object_ids(conn: &Connection, entries: &[PortableEntry]) -> Result<Vec<String>> {
    let mut seen = HashSet::new();
    let mut object_ids = Vec::new();

    for entry in entries {
        if entry.is_deleted {
            continue;
        }
        if let Some(object_id) = &entry.content_ref {
            expand_object_ids(conn, object_id, &mut seen, &mut object_ids)?;
        }
    }

    Ok(object_ids)
}

fn expand_object_ids(
    conn: &Connection,
    object_id: &str,
    seen: &mut HashSet<String>,
    object_ids: &mut Vec<String>,
) -> Result<()> {
    if !seen.insert(object_id.to_string()) {
        return Ok(());
    }
    object_ids.push(object_id.to_string());

    let object_type: String = conn.query_row(
        "SELECT object_type FROM objects WHERE object_id = ?",
        [object_id],
        |row| row.get(0),
    )?;

    if object_type == "file_manifest" {
        let mut stmt = conn.prepare(
            "SELECT chunk_object_id FROM file_manifests WHERE file_object_id = ? ORDER BY chunk_index",
        )?;
        let chunk_ids: Vec<String> = stmt
            .query_map([object_id], |row| row.get(0))?
            .filter_map(|row| row.ok())
            .collect();

        for chunk_id in chunk_ids {
            expand_object_ids(conn, &chunk_id, seen, object_ids)?;
        }
    }

    Ok(())
}

fn load_stored_objects(conn: &Connection, object_ids: &[String]) -> Result<Vec<StoredObjectMeta>> {
    let mut objects = Vec::with_capacity(object_ids.len());

    for object_id in object_ids {
        let object = conn.query_row(
            "SELECT object_id, object_type, checksum, compression, raw_size, stored_size, volume_id, offset
             FROM objects
             WHERE object_id = ?",
            [object_id],
            |row| {
                Ok(StoredObjectMeta {
                    object_id: row.get(0)?,
                    object_type: row.get(1)?,
                    checksum: row.get(2)?,
                    compression: row.get(3)?,
                    raw_size: row.get(4)?,
                    stored_size: row.get(5)?,
                    volume_id: row.get(6)?,
                    offset: row.get(7)?,
                })
            },
        )?;
        objects.push(object);
    }

    Ok(objects)
}

fn build_object_index(objects: &[StoredObjectMeta]) -> Vec<PortableObjectIndex> {
    let mut offset = 0u64;

    objects
        .iter()
        .map(|object| {
            let index = PortableObjectIndex {
                object_id: object.object_id.clone(),
                object_type: object.object_type.clone(),
                checksum: object.checksum.clone(),
                compression: object.compression.clone(),
                raw_size: object.raw_size,
                stored_size: object.stored_size,
                payload_offset: offset,
            };
            offset += object.stored_size as u64;
            index
        })
        .collect()
}

fn write_package_file(
    repo_path: &str,
    conn: &Connection,
    manifest: &PortablePackageManifest,
    objects: &[StoredObjectMeta],
    output_path: &Path,
) -> Result<()> {
    let manifest_bytes = serde_json::to_vec_pretty(manifest)?;
    let mut file = File::create(output_path)
        .with_context(|| format!("无法创建包文件：{}", output_path.display()))?;

    file.write_all(PACKAGE_MAGIC)?;
    file.write_all(&(manifest_bytes.len() as u64).to_le_bytes())?;
    file.write_all(&manifest_bytes)?;

    for object in objects {
        let payload = read_stored_object_bytes(repo_path, conn, object)?;
        file.write_all(&payload)?;
    }

    Ok(())
}

fn export_full_snapshot_as_7z(
    repo_path: &str,
    conn: &Connection,
    manifest: &PortablePackageManifest,
    output_path: &Path,
) -> Result<()> {
    let seven_zip = find_seven_zip()?;
    let stage_root = std::env::temp_dir().join(format!("ib-7z-export-{}", Uuid::new_v4()));
    let payload_root = stage_root.join("snapshot");
    let meta_root = stage_root.join("_ibmeta");
    fs::create_dir_all(&payload_root)?;
    fs::create_dir_all(&meta_root)?;

    let write_result = materialize_entries(&payload_root, &manifest.entries, &mut |object_id, dest_path| {
        write_object_from_repo_to_path(repo_path, conn, object_id, dest_path)
    });

    if let Err(error) = write_result {
        let _ = fs::remove_dir_all(&stage_root);
        return Err(error);
    }

    let package_manifest_path = meta_root.join("package.json");
    let package_manifest = serde_json::to_string_pretty(manifest)?;
    fs::write(&package_manifest_path, package_manifest)?;

    let command_result = Command::new(&seven_zip)
        .current_dir(&stage_root)
        .arg("a")
        .arg("-t7z")
        .arg(output_path)
        .arg(".")
        .output()
        .with_context(|| format!("无法启动 7z 命令：{}", seven_zip))?;

    let _ = fs::remove_dir_all(&stage_root);

    if !command_result.status.success() {
        let stderr = String::from_utf8_lossy(&command_result.stderr);
        let stdout = String::from_utf8_lossy(&command_result.stdout);
        anyhow::bail!(
            "7z 导出失败。\nstdout:\n{}\nstderr:\n{}",
            stdout.trim(),
            stderr.trim()
        );
    }

    Ok(())
}

fn read_stored_object_bytes(
    repo_path: &str,
    conn: &Connection,
    object: &StoredObjectMeta,
) -> Result<Vec<u8>> {
    let filename: String = conn.query_row(
        "SELECT filename FROM volumes WHERE volume_id = ?",
        [&object.volume_id],
        |row| row.get(0),
    )?;

    let volume_path = Path::new(repo_path).join("volumes").join(filename);
    let mut volume_file = File::open(&volume_path)
        .with_context(|| format!("无法打开内部卷文件：{}", volume_path.display()))?;
    volume_file.seek(SeekFrom::Start(object.offset as u64))?;

    let mut bytes = vec![0u8; object.stored_size as usize];
    volume_file.read_exact(&mut bytes)?;
    Ok(bytes)
}

fn read_object_from_repo(repo_path: &str, conn: &Connection, object_id: &str) -> Result<Vec<u8>> {
    let object = conn.query_row(
        "SELECT object_id, object_type, checksum, compression, raw_size, stored_size, volume_id, offset
         FROM objects
         WHERE object_id = ?",
        [object_id],
        |row| {
            Ok(StoredObjectMeta {
                object_id: row.get(0)?,
                object_type: row.get(1)?,
                checksum: row.get(2)?,
                compression: row.get(3)?,
                raw_size: row.get(4)?,
                stored_size: row.get(5)?,
                volume_id: row.get(6)?,
                offset: row.get(7)?,
            })
        },
    )?;

    let compressed = read_stored_object_bytes(repo_path, conn, &object)?;
    decompress_payload(&object.compression, &compressed)
}

fn write_object_from_repo_to_path(
    repo_path: &str,
    conn: &Connection,
    object_id: &str,
    dest_path: &Path,
) -> Result<()> {
    let object_type: String = conn.query_row(
        "SELECT object_type FROM objects WHERE object_id = ?",
        [object_id],
        |row| row.get(0),
    )?;

    if object_type == "file_manifest" {
        let manifest_bytes = read_object_from_repo(repo_path, conn, object_id)?;
        let manifest: FileChunkManifest = serde_json::from_slice(&manifest_bytes)
            .with_context(|| format!("无法解析文件清单对象：{}", object_id))?;
        write_manifest_file(dest_path, &manifest, &mut |chunk_id| {
            read_object_from_repo(repo_path, conn, chunk_id)
        })?;
        return Ok(());
    }

    let bytes = read_object_from_repo(repo_path, conn, object_id)?;
    write_bytes_to_path(dest_path, &bytes)
}

fn record_package_export(
    conn: &Connection,
    manifest: &PortablePackageManifest,
    package_format: ExportFormat,
    output_path: &Path,
) -> Result<()> {
    conn.execute(
        "INSERT OR REPLACE INTO packages
         (package_id, snapshot_id, package_type, package_format, output_path, created_at, entry_count, object_count)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        params![
            manifest.package_id,
            manifest.snapshot_id,
            manifest.package_type.as_str(),
            package_format.as_str(),
            output_path.to_string_lossy().to_string(),
            manifest.created_at,
            manifest.entry_count as i64,
            manifest.object_count as i64,
        ],
    )?;

    Ok(())
}

fn find_seven_zip() -> Result<String> {
    let candidates = ["7z", "7za", "7zr"];

    for candidate in candidates {
        let result = Command::new(candidate).arg("--help").output();
        if let Ok(output) = result {
            if output.status.success() || output.status.code().is_some() {
                return Ok(candidate.to_string());
            }
        }
    }

    anyhow::bail!("未找到 7z 可执行文件。请安装 7-Zip，并确保 `7z`、`7za` 或 `7zr` 在 PATH 中");
}

fn resolve_base_full_snapshot_id(
    conn: &Connection,
    snapshot: &SnapshotContext,
) -> Result<Option<String>> {
    conn.query_row(
        "SELECT snapshot_id
         FROM snapshots
         WHERE source_id = ?
           AND status = 'completed'
           AND kind = 'full'
           AND created_at <= (SELECT created_at FROM snapshots WHERE snapshot_id = ?)
         ORDER BY created_at DESC
         LIMIT 1",
        params![snapshot.source_id, snapshot.snapshot_id],
        |row| row.get(0),
    )
    .optional()
    .map_err(Into::into)
}

fn load_package_manifest(path: &Path) -> Result<(PortablePackageManifest, u64)> {
    let mut file = File::open(path)
        .with_context(|| format!("无法打开包文件：{}", path.display()))?;
    let mut magic = [0u8; 8];
    file.read_exact(&mut magic)?;
    if &magic != PACKAGE_MAGIC {
        anyhow::bail!("{} 不是合法的 .ibk 包", path.display());
    }

    let mut len_buf = [0u8; 8];
    file.read_exact(&mut len_buf)?;
    let manifest_len = u64::from_le_bytes(len_buf);
    let mut manifest_bytes = vec![0u8; manifest_len as usize];
    file.read_exact(&mut manifest_bytes)?;

    let manifest: PortablePackageManifest = serde_json::from_slice(&manifest_bytes)
        .with_context(|| format!("无法解析包 manifest：{}", path.display()))?;

    Ok((manifest, 16 + manifest_len))
}

fn verify_ibk_package(path: &Path) -> Result<PackageVerificationResult> {
    let (manifest, payload_start) = load_package_manifest(path)?;
    let metadata = fs::metadata(path)
        .with_context(|| format!("无法读取包文件元数据：{}", path.display()))?;
    let payload_bytes = metadata.len().saturating_sub(payload_start);
    let indexed_payload_bytes: u64 = manifest
        .objects
        .iter()
        .map(|object| object.stored_size as u64)
        .sum();

    if payload_bytes < indexed_payload_bytes {
        anyhow::bail!(
            "包文件 payload 长度不足：实际 {}，索引声明 {}",
            payload_bytes,
            indexed_payload_bytes
        );
    }

    let object_map: HashMap<&str, &PortableObjectIndex> = manifest
        .objects
        .iter()
        .map(|object| (object.object_id.as_str(), object))
        .collect();

    let mut details = Vec::new();
    let mut verified_chunk_refs = 0usize;

    for entry in manifest.entries.iter().filter(|entry| !entry.is_deleted) {
        if let Some(content_ref) = entry.content_ref.as_deref() {
            let object = object_map
                .get(content_ref)
                .with_context(|| format!("条目 {} 引用了缺失对象 {}", entry.path, content_ref))?;
            if object.object_type == "file_manifest" {
                let manifest_bytes = read_object_from_package(path, payload_start, &manifest, content_ref)?;
                let file_manifest: FileChunkManifest = serde_json::from_slice(&manifest_bytes)
                    .with_context(|| format!("对象 {} 不是合法的文件清单", content_ref))?;
                let total_size: i64 = file_manifest.chunks.iter().map(|chunk| chunk.raw_size).sum();
                if total_size != file_manifest.file_size {
                    anyhow::bail!(
                        "文件清单 {} 大小不匹配：chunks={}, file_size={}",
                        content_ref,
                        total_size,
                        file_manifest.file_size
                    );
                }
                if entry.size != file_manifest.file_size {
                    anyhow::bail!(
                        "条目 {} 大小与清单不匹配：entry={}, manifest={}",
                        entry.path,
                        entry.size,
                        file_manifest.file_size
                    );
                }
                for chunk in &file_manifest.chunks {
                    let chunk_object = object_map
                        .get(chunk.object_id.as_str())
                        .with_context(|| format!("文件清单 {} 缺少 chunk {}", content_ref, chunk.object_id))?;
                    if chunk_object.raw_size != chunk.raw_size {
                        anyhow::bail!(
                            "chunk {} 大小不匹配：manifest={}, object={}",
                            chunk.object_id,
                            chunk.raw_size,
                            chunk_object.raw_size
                        );
                    }
                    verified_chunk_refs += 1;
                }
            }
        }
    }

    for object in &manifest.objects {
        let decompressed = read_object_from_package(path, payload_start, &manifest, &object.object_id)?;
        if decompressed.len() as i64 != object.raw_size {
            anyhow::bail!(
                "对象 {} 原始大小不匹配：实际 {}，索引 {}",
                object.object_id,
                decompressed.len(),
                object.raw_size
            );
        }

        let mut hasher = Hasher::new();
        hasher.update(&decompressed);
        let checksum = hasher.finalize().to_hex().to_string();
        if checksum != object.checksum {
            anyhow::bail!(
                "对象 {} 校验和不匹配：实际 {}，索引 {}",
                object.object_id,
                checksum,
                object.checksum
            );
        }
    }

    details.push(format!(
        "payload={} bytes, indexed_payload={} bytes",
        payload_bytes, indexed_payload_bytes
    ));
    details.push(format!(
        "entry_refs={} chunk_refs={}",
        manifest.entries.iter().filter(|entry| entry.content_ref.is_some() && !entry.is_deleted).count(),
        verified_chunk_refs
    ));

    Ok(PackageVerificationResult {
        path: path_to_string(path),
        package_type: Some(manifest.package_type.as_str().to_string()),
        package_format: "ibk".to_string(),
        entry_count: manifest.entry_count,
        object_count: manifest.object_count,
        verified_objects: manifest.objects.len(),
        status: "ok".to_string(),
        details,
    })
}

fn verify_7z_package(path: &Path) -> Result<PackageVerificationResult> {
    let seven_zip = find_seven_zip()?;
    let output = Command::new(&seven_zip)
        .arg("t")
        .arg(path)
        .output()
        .with_context(|| format!("无法启动 7z 命令：{}", seven_zip))?;

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        anyhow::bail!(
            "7z 包校验失败。\nstdout:\n{}\nstderr:\n{}",
            stdout.trim(),
            stderr.trim()
        );
    }

    Ok(PackageVerificationResult {
        path: path_to_string(path),
        package_type: Some("full".to_string()),
        package_format: "7z".to_string(),
        entry_count: 0,
        object_count: 0,
        verified_objects: 0,
        status: "ok".to_string(),
        details: vec!["7z test passed".to_string()],
    })
}

fn read_object_from_package(
    package_path: &Path,
    payload_start: u64,
    manifest: &PortablePackageManifest,
    object_id: &str,
) -> Result<Vec<u8>> {
    let object = manifest
        .objects
        .iter()
        .find(|item| item.object_id == object_id)
        .with_context(|| format!("对象 {} 不在包 {} 中", object_id, package_path.display()))?;

    let mut file = File::open(package_path)
        .with_context(|| format!("无法打开包文件：{}", package_path.display()))?;
    file.seek(SeekFrom::Start(payload_start + object.payload_offset))?;

    let mut compressed = vec![0u8; object.stored_size as usize];
    file.read_exact(&mut compressed)?;
    decompress_payload(&object.compression, &compressed)
}

fn write_object_from_package_to_path(
    package_path: &Path,
    payload_start: u64,
    manifest: &PortablePackageManifest,
    object_id: &str,
    dest_path: &Path,
) -> Result<()> {
    let object = manifest
        .objects
        .iter()
        .find(|item| item.object_id == object_id)
        .with_context(|| format!("对象 {} 不在包 {} 中", object_id, package_path.display()))?;

    if object.object_type == "file_manifest" {
        let manifest_bytes = read_object_from_package(package_path, payload_start, manifest, object_id)?;
        let file_manifest: FileChunkManifest = serde_json::from_slice(&manifest_bytes)
            .with_context(|| format!("无法解析文件清单对象：{}", object_id))?;
        write_manifest_file(dest_path, &file_manifest, &mut |chunk_id| {
            read_object_from_package(package_path, payload_start, manifest, chunk_id)
        })?;
        return Ok(());
    }

    let bytes = read_object_from_package(package_path, payload_start, manifest, object_id)?;
    write_bytes_to_path(dest_path, &bytes)
}

fn decompress_payload(compression: &str, payload: &[u8]) -> Result<Vec<u8>> {
    match compression {
        "zstd" => {
            let mut decoder = ZstdDecoder::new(payload)?;
            let mut bytes = Vec::new();
            decoder.read_to_end(&mut bytes)?;
            Ok(bytes)
        }
        "none" => Ok(payload.to_vec()),
        other => anyhow::bail!("不支持的压缩类型：{}", other),
    }
}

fn materialize_entries<F>(
    target: &Path,
    entries: &[PortableEntry],
    write_object: &mut F,
) -> Result<()>
where
    F: FnMut(&str, &Path) -> Result<()>,
{
    fs::create_dir_all(target)
        .with_context(|| format!("无法创建目标目录：{}", target.display()))?;

    let active_entries: Vec<PortableEntry> = entries
        .iter()
        .filter(|entry| !entry.is_deleted)
        .cloned()
        .collect();

    let mut tracked_paths = HashSet::new();
    let mut directories = HashSet::new();

    for entry in &active_entries {
        if entry.path.is_empty() {
            continue;
        }
        tracked_paths.insert(entry.path.clone());

        if entry.entry_type == "dir" {
            directories.insert(entry.path.clone());
        } else {
            let mut cursor = Path::new(&entry.path);
            while let Some(parent) = cursor.parent() {
                let parent_str = parent.to_string_lossy().to_string();
                if parent_str.is_empty() || !directories.insert(parent_str.clone()) {
                    break;
                }
                cursor = parent;
            }
        }
    }

    let mut ordered_dirs: Vec<String> = directories.into_iter().collect();
    ordered_dirs.sort();
    for dir in ordered_dirs {
        fs::create_dir_all(target.join(&dir))?;
    }

    for entry in active_entries.iter().filter(|entry| entry.entry_type == "file") {
        let content_ref = entry
            .content_ref
            .as_deref()
            .with_context(|| format!("文件 {} 缺少 content_ref", entry.path))?;
        let dest = target.join(&entry.path);
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        write_object(content_ref, &dest)?;
        apply_portable_metadata(&dest, entry)?;
    }

    let mut dir_entries: Vec<&PortableEntry> = active_entries
        .iter()
        .filter(|entry| entry.entry_type == "dir")
        .collect();
    dir_entries.sort_by(|left, right| right.path.len().cmp(&left.path.len()));
    for entry in dir_entries {
        apply_portable_metadata(&target.join(&entry.path), entry)?;
    }

    cleanup_extra_files(target, &tracked_paths)
}

fn write_manifest_file<F>(dest_path: &Path, manifest: &FileChunkManifest, read_chunk: &mut F) -> Result<()>
where
    F: FnMut(&str) -> Result<Vec<u8>>,
{
    let mut output = File::create(dest_path)
        .with_context(|| format!("无法创建目标文件：{}", dest_path.display()))?;

    for chunk in &manifest.chunks {
        let bytes = read_chunk(&chunk.object_id)?;
        output.write_all(&bytes)?;
    }

    Ok(())
}

fn write_bytes_to_path(dest_path: &Path, bytes: &[u8]) -> Result<()> {
    let mut output = File::create(dest_path)
        .with_context(|| format!("无法创建目标文件：{}", dest_path.display()))?;
    output.write_all(bytes)?;
    Ok(())
}

fn apply_portable_metadata(path: &Path, entry: &PortableEntry) -> Result<()> {
    if let Some(mode) = entry.mode {
        set_portable_permissions(path, mode)?;
    }

    if let Some(mtime) = entry.mtime {
        set_file_mtime(path, FileTime::from_unix_time(mtime, 0))
            .with_context(|| format!("无法设置修改时间：{}", path.display()))?;
    }

    Ok(())
}

fn set_portable_permissions(path: &Path, mode: i64) -> Result<()> {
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

fn cleanup_extra_files(target_path: &Path, allowed_paths: &HashSet<String>) -> Result<()> {
    let mut existing_paths = HashSet::new();
    for entry in walkdir::WalkDir::new(target_path)
        .into_iter()
        .filter_map(|item| item.ok())
    {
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

    for path in &to_delete {
        let full_path = target_path.join(path);
        if full_path.is_file() {
            fs::remove_file(&full_path)
                .with_context(|| format!("无法删除多余文件：{}", full_path.display()))?;
        } else if full_path.is_dir() {
            let _ = fs::remove_dir(&full_path);
        }
    }

    Ok(())
}
