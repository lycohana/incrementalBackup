//! 仓库模块 - 仓库管理和数据库操作

use anyhow::{Context, Result};
use chrono::Utc;
use rusqlite::{Connection, params};
use std::fs;
use std::path::{Path, PathBuf};
use uuid::Uuid;

use crate::local_state::{path_to_string, resolve_existing_path, resolve_path, LocalState};
use crate::models::{Snapshot, Schedule, RepositoryConfig};

/// 仓库工具入口
pub struct Repository;

impl Repository {
    /// 获取数据库路径
    fn db_path(path: &str) -> PathBuf {
        Path::new(path).join("repo.db")
    }

    /// 打开数据库连接
    pub fn open_db(path: &str) -> Result<Connection> {
        let db_path = Self::db_path(path);
        let conn = Connection::open(&db_path)
            .with_context(|| format!("无法打开数据库：{}", db_path.display()))?;
        Ok(conn)
    }

    /// 从数据库加载配置
    pub fn load_config(conn: &Connection) -> Result<RepositoryConfig> {
        let mut stmt = conn.prepare("SELECT key, value FROM config")?;
        let config_map: std::collections::HashMap<String, String> = stmt
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .filter_map(|r| r.ok())
            .collect();

        Ok(RepositoryConfig {
            repo_id: config_map.get("repo_id").cloned().unwrap_or_default(),
            repo_version: config_map.get("repo_version").cloned().unwrap_or_default(),
            created_at: config_map.get("created_at").cloned().unwrap_or_default(),
            volume_size_bytes: config_map.get("volume_size_bytes")
                .and_then(|s| s.parse().ok()).unwrap_or(512 * 1024 * 1024),
            small_file_threshold_bytes: config_map.get("small_file_threshold_bytes")
                .and_then(|s| s.parse().ok()).unwrap_or(16 * 1024 * 1024),
            chunk_target_bytes: config_map.get("chunk_target_bytes")
                .and_then(|s| s.parse().ok()).unwrap_or(4 * 1024 * 1024),
            chunk_min_bytes: config_map.get("chunk_min_bytes")
                .and_then(|s| s.parse().ok()).unwrap_or(1 * 1024 * 1024),
            chunk_max_bytes: config_map.get("chunk_max_bytes")
                .and_then(|s| s.parse().ok()).unwrap_or(8 * 1024 * 1024),
            encryption_mode: config_map.get("encryption_mode").cloned().unwrap_or("none".to_string()),
        })
    }
}

fn ensure_repository_dirs(path: &Path) -> Result<()> {
    for dir in ["volumes", "manifests", "journal", "packages"] {
        fs::create_dir_all(path.join(dir))
            .with_context(|| format!("无法创建 {} 目录：{}", dir, path.display()))?;
    }

    Ok(())
}

/// 初始化新仓库
pub async fn init_repository(path: &str) -> Result<()> {
    let repo_path_buf = resolve_path(path)?;
    let repo_path = repo_path_buf.as_path();
    
    // 检查路径是否已存在
    if repo_path.exists() {
        let db_path = repo_path.join("repo.db");
        if db_path.exists() {
            anyhow::bail!("仓库已存在：{}", repo_path.display());
        }
    }

    println!("正在创建仓库目录结构...");
    
    // 创建目录结构
    ensure_repository_dirs(repo_path)?;

    // 创建数据库
    let db_path = repo_path.join("repo.db");
    let conn = Connection::open(&db_path)
        .with_context(|| format!("无法创建数据库：{}", db_path.display()))?;

    println!("正在初始化数据库 schema...");
    
    // 初始化 schema
    init_schema(&conn)?;

    // 生成仓库配置
    let repo_id = Uuid::new_v4().to_string();
    let config = RepositoryConfig {
        repo_id: repo_id.clone(),
        repo_version: "1.0".to_string(),
        created_at: Utc::now().to_rfc3339(),
        volume_size_bytes: 512 * 1024 * 1024, // 512 MiB
        small_file_threshold_bytes: 16 * 1024 * 1024, // 16 MiB
        chunk_target_bytes: 4 * 1024 * 1024, // 4 MiB
        chunk_min_bytes: 1 * 1024 * 1024, // 1 MiB
        chunk_max_bytes: 8 * 1024 * 1024, // 8 MiB
        encryption_mode: "none".to_string(),
    };

    // 保存配置
    save_config(&conn, &config)?;

    println!("仓库初始化完成：{}", repo_path.display());
    println!("  仓库 ID: {}", repo_id);
    println!("  版本：{}", config.repo_version);
    println!("  卷大小：{} MiB", config.volume_size_bytes / 1024 / 1024);
    println!("  小文件阈值：{} MiB", config.small_file_threshold_bytes / 1024 / 1024);

    Ok(())
}

/// 初始化数据库 schema
fn init_schema(conn: &Connection) -> Result<()> {
    conn.execute_batch(
        "
        -- 仓库配置表
        CREATE TABLE IF NOT EXISTS config (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL
        );

        -- 源目录表
        CREATE TABLE IF NOT EXISTS sources (
            source_id TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            root_path TEXT NOT NULL UNIQUE,
            os_type TEXT DEFAULT 'auto',
            is_active INTEGER DEFAULT 1,
            created_at TEXT NOT NULL,
            last_snapshot_id TEXT
        );

        -- 快照表
        CREATE TABLE IF NOT EXISTS snapshots (
            snapshot_id TEXT PRIMARY KEY,
            source_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            created_at TEXT NOT NULL,
            parent_snapshot_id TEXT,
            status TEXT NOT NULL DEFAULT 'pending',
            scanned_files INTEGER DEFAULT 0,
            unchanged_files INTEGER DEFAULT 0,
            new_objects INTEGER DEFAULT 0,
            bytes_read INTEGER DEFAULT 0,
            bytes_written INTEGER DEFAULT 0,
            deleted_files INTEGER DEFAULT 0,
            FOREIGN KEY (source_id) REFERENCES sources(source_id)
        );

        -- 目录树条目标
        CREATE TABLE IF NOT EXISTS entries (
            entry_id TEXT PRIMARY KEY,
            snapshot_id TEXT NOT NULL,
            path TEXT NOT NULL,
            entry_type TEXT NOT NULL,
            size INTEGER DEFAULT 0,
            mtime INTEGER,
            mode INTEGER,
            fingerprint TEXT,
            content_ref TEXT,
            is_deleted INTEGER DEFAULT 0,
            FOREIGN KEY (snapshot_id) REFERENCES snapshots(snapshot_id)
        );

        -- 对象表
        CREATE TABLE IF NOT EXISTS objects (
            object_id TEXT PRIMARY KEY,
            object_type TEXT NOT NULL,
            raw_size INTEGER NOT NULL,
            stored_size INTEGER NOT NULL,
            checksum TEXT NOT NULL,
            volume_id TEXT,
            offset INTEGER,
            compression TEXT DEFAULT 'zstd',
            encryption TEXT DEFAULT 'none',
            created_at TEXT NOT NULL
        );

        -- 大文件 chunk 清单
        CREATE TABLE IF NOT EXISTS file_manifests (
            manifest_id TEXT PRIMARY KEY,
            file_object_id TEXT NOT NULL,
            chunk_index INTEGER NOT NULL,
            chunk_object_id TEXT NOT NULL,
            chunk_raw_size INTEGER NOT NULL,
            FOREIGN KEY (file_object_id) REFERENCES objects(object_id),
            FOREIGN KEY (chunk_object_id) REFERENCES objects(object_id)
        );

        -- 卷索引表
        CREATE TABLE IF NOT EXISTS volumes (
            volume_id TEXT PRIMARY KEY,
            filename TEXT NOT NULL UNIQUE,
            size_bytes INTEGER DEFAULT 0,
            status TEXT NOT NULL DEFAULT 'active',
            created_at TEXT NOT NULL,
            verified_at TEXT
        );

        -- 作业记录表
        CREATE TABLE IF NOT EXISTS jobs (
            job_id TEXT PRIMARY KEY,
            job_type TEXT NOT NULL,
            source_id TEXT,
            snapshot_id TEXT,
            status TEXT NOT NULL DEFAULT 'pending',
            started_at TEXT,
            finished_at TEXT,
            error_message TEXT,
            FOREIGN KEY (source_id) REFERENCES sources(source_id),
            FOREIGN KEY (snapshot_id) REFERENCES snapshots(snapshot_id)
        );

        -- 调度任务表
        CREATE TABLE IF NOT EXISTS schedules (
            schedule_id TEXT PRIMARY KEY,
            source_id TEXT NOT NULL,
            cron_expr TEXT NOT NULL,
            enabled INTEGER DEFAULT 1,
            last_run_at TEXT,
            next_run_at TEXT,
            FOREIGN KEY (source_id) REFERENCES sources(source_id)
        );

        -- 可移植包导出记录
        CREATE TABLE IF NOT EXISTS packages (
            package_id TEXT PRIMARY KEY,
            snapshot_id TEXT NOT NULL,
            package_type TEXT NOT NULL,
            package_format TEXT NOT NULL DEFAULT 'ibk',
            output_path TEXT NOT NULL,
            created_at TEXT NOT NULL,
            entry_count INTEGER DEFAULT 0,
            object_count INTEGER DEFAULT 0,
            FOREIGN KEY (snapshot_id) REFERENCES snapshots(snapshot_id)
        );

        -- 创建索引加速查询
        CREATE INDEX IF NOT EXISTS idx_entries_snapshot ON entries(snapshot_id);
        CREATE INDEX IF NOT EXISTS idx_entries_path ON entries(snapshot_id, path);
        CREATE INDEX IF NOT EXISTS idx_objects_volume ON objects(volume_id);
        CREATE INDEX IF NOT EXISTS idx_snapshots_source ON snapshots(source_id);
        CREATE INDEX IF NOT EXISTS idx_file_manifests_file ON file_manifests(file_object_id);
        CREATE INDEX IF NOT EXISTS idx_jobs_status ON jobs(status);
        CREATE INDEX IF NOT EXISTS idx_schedules_enabled ON schedules(enabled);
        CREATE INDEX IF NOT EXISTS idx_packages_snapshot ON packages(snapshot_id);
        "
    )?;

    ensure_column_exists(
        conn,
        "packages",
        "package_format",
        "ALTER TABLE packages ADD COLUMN package_format TEXT NOT NULL DEFAULT 'ibk'",
    )?;
    ensure_column_exists(
        conn,
        "entries",
        "fingerprint",
        "ALTER TABLE entries ADD COLUMN fingerprint TEXT",
    )?;

    Ok(())
}

fn ensure_column_exists(
    conn: &Connection,
    table: &str,
    column: &str,
    alter_sql: &str,
) -> Result<()> {
    let pragma = format!("PRAGMA table_info({})", table);
    let mut stmt = conn.prepare(&pragma)?;
    let columns: Vec<String> = stmt
        .query_map([], |row| row.get(1))?
        .filter_map(|row| row.ok())
        .collect();

    if !columns.iter().any(|existing| existing == column) {
        conn.execute(alter_sql, [])?;
    }

    Ok(())
}

/// 保存仓库配置
fn save_config(conn: &Connection, config: &RepositoryConfig) -> Result<()> {
    let mut stmt = conn.prepare(
        "INSERT OR REPLACE INTO config (key, value) VALUES (?, ?)"
    )?;

    stmt.execute(params!["repo_id", config.repo_id])?;
    stmt.execute(params!["repo_version", config.repo_version])?;
    stmt.execute(params!["created_at", config.created_at])?;
    stmt.execute(params!["volume_size_bytes", config.volume_size_bytes])?;
    stmt.execute(params!["small_file_threshold_bytes", config.small_file_threshold_bytes])?;
    stmt.execute(params!["chunk_target_bytes", config.chunk_target_bytes])?;
    stmt.execute(params!["chunk_min_bytes", config.chunk_min_bytes])?;
    stmt.execute(params!["chunk_max_bytes", config.chunk_max_bytes])?;
    stmt.execute(params!["encryption_mode", config.encryption_mode])?;

    Ok(())
}


/// 打开已有仓库
pub async fn open_repository(path: &str) -> Result<()> {
    let repo_path_buf = resolve_existing_path(path)?;
    let repo_path = repo_path_buf.as_path();

    // 验证仓库目录存在
    if !repo_path.exists() {
        anyhow::bail!("仓库路径不存在：{}", repo_path.display());
    }

    // 验证数据库存在
    let db_path = repo_path.join("repo.db");
    if !db_path.exists() {
        anyhow::bail!("仓库数据库不存在：{}", db_path.display());
    }

    // 打开数据库
    let repo_path_str = path_to_string(repo_path);
    let conn = Repository::open_db(&repo_path_str)?;
    init_schema(&conn)?;
    ensure_repository_dirs(repo_path)?;
    
    // 加载配置
    let config = Repository::load_config(&conn)?;

    // 保存到本地状态
    let state = LocalState {
        opened_repo_path: Some(repo_path_str.clone()),
        token: None,
    };
    state.save()?;

    println!("仓库已打开：{}", repo_path.display());
    println!("  仓库 ID: {}", config.repo_id);
    println!("  版本：{}", config.repo_version);
    println!("  加密模式：{}", config.encryption_mode);

    Ok(())
}

/// 解锁加密仓库
pub async fn unlock_repository(path: &str) -> Result<()> {
    // 验证仓库存在
    let repo_path_buf = resolve_existing_path(path)?;
    let repo_path = repo_path_buf.as_path();
    if !repo_path.exists() {
        anyhow::bail!("仓库路径不存在：{}", repo_path.display());
    }

    let db_path = repo_path.join("repo.db");
    if !db_path.exists() {
        anyhow::bail!("仓库数据库不存在：{}", db_path.display());
    }

    let conn = Repository::open_db(&path_to_string(repo_path))?;
    let config = Repository::load_config(&conn)?;

    if config.encryption_mode == "none" {
        println!("仓库未加密，无需解锁");
        return Ok(());
    }

    // TODO: 实现密码验证和密钥派生
    println!("仓库使用加密模式：{}", config.encryption_mode);
    println!("请输入密码解锁仓库...");

    Ok(())
}

/// 验证仓库完整性
pub async fn verify_repository(path: &str) -> Result<()> {
    let repo_path_buf = resolve_existing_path(path)?;
    let repo_path = repo_path_buf.as_path();
    let mut errors = Vec::new();
    let mut warnings = Vec::new();

    println!("验证仓库：{}", repo_path.display());

    // 检查数据库存在
    let db_path = repo_path.join("repo.db");
    if !db_path.exists() {
        errors.push("数据库文件不存在".to_string());
    } else {
        println!("  [✓] 数据库文件存在");
    }

    // 检查必要目录
    let required_dirs = ["volumes", "manifests", "journal", "packages"];
    for dir in required_dirs {
        let dir_path = repo_path.join(dir);
        if !dir_path.exists() {
            errors.push(format!("必要目录不存在：{}", dir));
        } else {
            println!("  [✓] 目录存在：{}", dir);
        }
    }

    // 打开数据库验证 schema
    if db_path.exists() {
        let conn = Repository::open_db(&path_to_string(repo_path))?;
        
        // 验证必要表存在
        let required_tables = [
            "config", "sources", "snapshots", "entries", 
            "objects", "file_manifests", "volumes", "jobs", "schedules", "packages"
        ];
        
        for table in required_tables {
            let exists: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?)",
                [table],
                |row| row.get(0)
            )?;
            
            if !exists {
                errors.push(format!("必要表不存在：{}", table));
            } else {
                println!("  [✓] 表存在：{}", table);
            }
        }

        // 验证卷文件索引
        let mut stmt = conn.prepare("SELECT volume_id, filename, size_bytes FROM volumes WHERE status='active'")?;
        let volumes: Vec<(String, String, i64)> = stmt
            .query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .filter_map(|r| r.ok())
            .collect();

        for (volume_id, filename, expected_size) in volumes {
            let volume_path = repo_path.join("volumes").join(&filename);
            if !volume_path.exists() {
                errors.push(format!("卷文件不存在：{} ({})", filename, volume_id));
            } else {
                match fs::metadata(&volume_path) {
                    Ok(meta) => {
                        let actual_size = meta.len() as i64;
                        if actual_size != expected_size {
                            warnings.push(format!(
                                "卷大小不匹配：{} (期望：{}, 实际：{})",
                                filename, expected_size, actual_size
                            ));
                        }
                    }
                    Err(e) => {
                        warnings.push(format!("无法读取卷元数据：{} - {}", filename, e));
                    }
                }
            }
        }

        // 验证对象偏移量
        let mut stmt = conn.prepare(
            "SELECT o.object_id, o.volume_id, o.offset, o.stored_size, v.size_bytes 
             FROM objects o 
             LEFT JOIN volumes v ON o.volume_id = v.volume_id 
             WHERE o.volume_id IS NOT NULL"
        )?;
        
        let objects: Vec<(String, String, i64, i64, Option<i64>)> = stmt
            .query_map([], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?))
            })?
            .filter_map(|r| r.ok())
            .collect();

        for (object_id, volume_id, offset, stored_size, volume_size) in objects {
            if let Some(vol_size) = volume_size {
                if offset < 0 || offset >= vol_size {
                    errors.push(format!(
                        "对象偏移量超出范围：{} (卷：{}, 偏移：{}, 卷大小：{})",
                        object_id, volume_id, offset, vol_size
                    ));
                }
                if offset + stored_size > vol_size {
                    errors.push(format!(
                        "对象大小超出范围：{} (卷：{}, 偏移：{}, 大小：{}, 卷大小：{})",
                        object_id, volume_id, offset, stored_size, vol_size
                    ));
                }
            }
        }
    }

    // 输出结果
    println!();
    if errors.is_empty() && warnings.is_empty() {
        println!("验证通过：仓库状态正常");
    } else {
        if !errors.is_empty() {
            println!("错误 ({}):", errors.len());
            for err in &errors {
                println!("  [✗] {}", err);
            }
        }
        if !warnings.is_empty() {
            println!("警告 ({}):", warnings.len());
            for warn in &warnings {
                println!("  [!] {}", warn);
            }
        }
    }

    if !errors.is_empty() {
        anyhow::bail!("仓库验证失败，发现 {} 个错误", errors.len());
    }

    Ok(())
}

/// 源信息
pub struct SourceInfo {
    pub id: String,
    pub name: String,
    pub root_path: String,
}

/// 添加源目录
pub async fn add_source(path: &str, name: Option<&str>) -> Result<()> {
    // 获取当前打开的仓库
    let state = LocalState::load()?;
    let repo_path = state.opened_repo_path
        .ok_or_else(|| anyhow::anyhow!("没有打开的仓库，请先执行 repo open"))?;
    let source_path = resolve_existing_path(path)?;
    let source_path_str = path_to_string(&source_path);

    let conn = Repository::open_db(&repo_path)?;
    
    let source_id = Uuid::new_v4().to_string();
    let source_name = name.unwrap_or("unnamed").to_string();

    conn.execute(
        "INSERT INTO sources (source_id, name, root_path, created_at) VALUES (?, ?, ?, ?)",
        params![source_id, source_name, source_path_str, Utc::now().to_rfc3339()],
    )?;

    println!("源目录已添加：");
    println!("  ID: {}", source_id);
    println!("  名称：{}", source_name);
    println!("  路径：{}", source_path.display());

    Ok(())
}

/// 列出源目录
pub async fn list_sources() -> Result<Vec<SourceInfo>> {
    let state = LocalState::load()?;
    let repo_path = state.opened_repo_path
        .ok_or_else(|| anyhow::anyhow!("没有打开的仓库，请先执行 repo open"))?;

    let conn = Repository::open_db(&repo_path)?;

    let mut stmt = conn.prepare(
        "SELECT source_id, name, root_path FROM sources ORDER BY created_at"
    )?;

    let sources: Vec<SourceInfo> = stmt
        .query_map([], |row| {
            Ok(SourceInfo {
                id: row.get(0)?,
                name: row.get(1)?,
                root_path: row.get(2)?,
            })
        })?
        .filter_map(|r| r.ok())
        .collect();

    Ok(sources)
}

/// 重新映射源路径
pub async fn remap_source(source_id: &str, new_path: &str) -> Result<()> {
    let state = LocalState::load()?;
    let repo_path = state.opened_repo_path
        .ok_or_else(|| anyhow::anyhow!("没有打开的仓库，请先执行 repo open"))?;
    let new_path = resolve_existing_path(new_path)?;
    let new_path_str = path_to_string(&new_path);

    let conn = Repository::open_db(&repo_path)?;

    // 验证源存在
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sources WHERE source_id = ?)",
        [source_id],
        |row| row.get(0)
    )?;

    if !exists {
        anyhow::bail!("源不存在：{}", source_id);
    }

    conn.execute(
        "UPDATE sources SET root_path = ? WHERE source_id = ?",
        params![new_path_str, source_id],
    )?;

    println!("源路径已更新：");
    println!("  ID: {}", source_id);
    println!("  新路径：{}", new_path.display());

    Ok(())
}

/// 列出快照
pub async fn list_snapshots(source_id: Option<&str>) -> Result<Vec<Snapshot>> {
    let state = LocalState::load()?;
    let repo_path = state.opened_repo_path
        .ok_or_else(|| anyhow::anyhow!("没有打开的仓库，请先执行 repo open"))?;

    let conn = Repository::open_db(&repo_path)?;

    let snapshots: Vec<Snapshot> = match source_id {
        Some(sid) => {
            let query = "SELECT snapshot_id, source_id, kind, status, created_at,
                        parent_snapshot_id, scanned_files, unchanged_files,
                        new_objects, bytes_read, bytes_written, deleted_files
                 FROM snapshots WHERE source_id = ? ORDER BY created_at DESC";
            conn.prepare(query)?
                .query_map([sid], |row| {
                    Ok(Snapshot {
                        id: row.get(0)?,
                        source_id: row.get(1)?,
                        kind: row.get(2)?,
                        status: row.get(3)?,
                        created_at: row.get(4)?,
                        parent_snapshot_id: row.get(5)?,
                        scanned_files: row.get(6)?,
                        unchanged_files: row.get(7)?,
                        new_objects: row.get(8)?,
                        bytes_read: row.get(9)?,
                        bytes_written: row.get(10)?,
                        deleted_files: row.get(11)?,
                    })
                })?
                .filter_map(|r| r.ok())
                .collect()
        }
        None => {
            let query = "SELECT snapshot_id, source_id, kind, status, created_at,
                        parent_snapshot_id, scanned_files, unchanged_files,
                        new_objects, bytes_read, bytes_written, deleted_files
                 FROM snapshots ORDER BY created_at DESC";
            conn.prepare(query)?
                .query_map([], |row| {
                    Ok(Snapshot {
                        id: row.get(0)?,
                        source_id: row.get(1)?,
                        kind: row.get(2)?,
                        status: row.get(3)?,
                        created_at: row.get(4)?,
                        parent_snapshot_id: row.get(5)?,
                        scanned_files: row.get(6)?,
                        unchanged_files: row.get(7)?,
                        new_objects: row.get(8)?,
                        bytes_read: row.get(9)?,
                        bytes_written: row.get(10)?,
                        deleted_files: row.get(11)?,
                    })
                })?
                .filter_map(|r| r.ok())
                .collect()
        }
    };

    Ok(snapshots)
}

/// 获取快照详情
pub async fn get_snapshot(snapshot_id: &str) -> Result<Snapshot> {
    let state = LocalState::load()?;
    let repo_path = state.opened_repo_path
        .ok_or_else(|| anyhow::anyhow!("没有打开的仓库，请先执行 repo open"))?;

    let conn = Repository::open_db(&repo_path)?;

    let snapshot = conn.query_row(
        "SELECT snapshot_id, source_id, kind, status, created_at, 
                parent_snapshot_id, scanned_files, unchanged_files, 
                new_objects, bytes_read, bytes_written, deleted_files
         FROM snapshots WHERE snapshot_id = ?",
        [snapshot_id],
        |row| {
            Ok(Snapshot {
                id: row.get(0)?,
                source_id: row.get(1)?,
                kind: row.get(2)?,
                status: row.get(3)?,
                created_at: row.get(4)?,
                parent_snapshot_id: row.get(5)?,
                scanned_files: row.get(6)?,
                unchanged_files: row.get(7)?,
                new_objects: row.get(8)?,
                bytes_read: row.get(9)?,
                bytes_written: row.get(10)?,
                deleted_files: row.get(11)?,
            })
        }
    ).with_context(|| format!("快照不存在：{}", snapshot_id))?;

    Ok(snapshot)
}

/// 添加调度任务
pub async fn add_schedule(source_id: &str, cron: &str) -> Result<()> {
    let state = LocalState::load()?;
    let repo_path = state.opened_repo_path
        .ok_or_else(|| anyhow::anyhow!("没有打开的仓库，请先执行 repo open"))?;

    let conn = Repository::open_db(&repo_path)?;

    // 验证源存在
    let exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sources WHERE source_id = ?)",
        [source_id],
        |row| row.get(0)
    )?;

    if !exists {
        anyhow::bail!("源不存在：{}", source_id);
    }

    let schedule_id = Uuid::new_v4().to_string();
    
    conn.execute(
        "INSERT INTO schedules (schedule_id, source_id, cron_expr, enabled) VALUES (?, ?, ?, 1)",
        params![schedule_id, source_id, cron],
    )?;

    println!("调度任务已添加：");
    println!("  ID: {}", schedule_id);
    println!("  源 ID: {}", source_id);
    println!("  Cron: {}", cron);

    Ok(())
}

/// 列出调度任务
pub async fn list_schedules() -> Result<Vec<Schedule>> {
    let state = LocalState::load()?;
    let repo_path = state.opened_repo_path
        .ok_or_else(|| anyhow::anyhow!("没有打开的仓库，请先执行 repo open"))?;

    let conn = Repository::open_db(&repo_path)?;

    let mut stmt = conn.prepare(
        "SELECT schedule_id, source_id, cron_expr, enabled, last_run_at, next_run_at
         FROM schedules ORDER BY schedule_id"
    )?;

    let schedules: Vec<Schedule> = stmt
        .query_map([], |row| {
            Ok(Schedule {
                id: row.get(0)?,
                source_id: row.get(1)?,
                cron_expr: row.get(2)?,
                enabled: row.get::<_, i32>(3)? != 0,
                last_run_at: row.get(4)?,
                next_run_at: row.get(5)?,
            })
        })?
        .filter_map(|r| r.ok())
        .collect();

    Ok(schedules)
}
