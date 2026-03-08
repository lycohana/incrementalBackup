//! 模型模块 - 数据模型定义

use serde::{Deserialize, Serialize};

/// 快照信息
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Snapshot {
    pub id: String,
    pub source_id: String,
    pub kind: String,
    pub status: String,
    pub created_at: String,
    pub parent_snapshot_id: Option<String>,
    pub scanned_files: i64,
    pub unchanged_files: i64,
    pub new_objects: i64,
    pub bytes_read: i64,
    pub bytes_written: i64,
    pub deleted_files: i64,
}

/// 调度任务
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Schedule {
    pub id: String,
    pub source_id: String,
    pub cron_expr: String,
    pub enabled: bool,
    pub last_run_at: Option<String>,
    pub next_run_at: Option<String>,
}

/// 仓库配置
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RepositoryConfig {
    pub repo_id: String,
    pub repo_version: String,
    pub created_at: String,
    pub volume_size_bytes: i64,
    pub small_file_threshold_bytes: i64,
    pub chunk_target_bytes: i64,
    pub chunk_min_bytes: i64,
    pub chunk_max_bytes: i64,
    pub encryption_mode: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkRef {
    pub object_id: String,
    pub raw_size: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileChunkManifest {
    pub version: u32,
    pub file_size: i64,
    pub chunks: Vec<ChunkRef>,
}
