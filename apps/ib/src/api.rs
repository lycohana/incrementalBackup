//! API 模块 - HTTP API 端点定义

use anyhow::Result;
use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::Json,
    routing::{get, post},
    Router,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio::sync::Mutex;

use crate::backup;
use crate::local_state::LocalState;
use crate::package;
use crate::repository;
use crate::restore;

/// API 状态
#[derive(Clone)]
pub struct ApiState {
    pub repo_path: Arc<Mutex<Option<String>>>,
}

/// 统一响应格式
#[derive(Serialize)]
struct ApiResponse<T> {
    ok: bool,
    data: Option<T>,
    error: Option<String>,
}

impl<T: Serialize> ApiResponse<T> {
    fn success(data: T) -> Self {
        Self {
            ok: true,
            data: Some(data),
            error: None,
        }
    }

    fn failure(error: String) -> Self {
        Self {
            ok: false,
            data: None,
            error: Some(error),
        }
    }
}

pub async fn run_service() -> Result<()> {
    let state = ApiState {
        repo_path: Arc::new(Mutex::new(None)),
    };

    let app = Router::new()
        .route("/api/health", get(health_check))
        .route("/api/repo/init", post(repo_init))
        .route("/api/repo/open", post(repo_open))
        .route("/api/repo/verify", post(repo_verify))
        .route("/api/repo", get(repo_get))
        .route("/api/sources", get(list_sources))
        .route("/api/sources", post(add_source))
        .route("/api/sources/{id}/remap", post(remap_source))
        .route("/api/backups/run", post(run_backup))
        .route("/api/snapshots", get(list_snapshots))
        .route("/api/snapshots/{id}", get(get_snapshot))
        .route("/api/packages", get(list_packages))
        .route("/api/packages/export", post(export_package))
        .route("/api/packages/verify", post(verify_package))
        .route("/api/packages/extract", post(extract_package))
        .route("/api/packages/apply", post(apply_packages))
        .route("/api/restores/snapshot", post(restore_snapshot))
        .route("/api/restores/files", post(restore_files))
        .with_state(state);

    let addr = "127.0.0.1:8080";
    println!("服务运行在 http://{}", addr);

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;

    Ok(())
}

async fn health_check() -> Json<ApiResponse<serde_json::Value>> {
    Json(ApiResponse::success(serde_json::json!({
        "status": "ok",
        "version": "0.1.0"
    })))
}

#[derive(Deserialize)]
struct RepoInitRequest {
    path: String,
}

#[derive(Deserialize)]
struct RepoOpenRequest {
    path: String,
}

#[derive(Deserialize)]
struct RepoVerifyRequest {
    path: String,
}

#[derive(Deserialize)]
struct AddSourceRequest {
    path: String,
    name: Option<String>,
}

#[derive(Deserialize)]
struct RemapSourceRequest {
    new_path: String,
}

#[derive(Deserialize)]
struct RunBackupRequest {
    source_id: String,
    mode: Option<String>,
}

#[derive(Deserialize)]
struct ListSnapshotsQuery {
    source_id: Option<String>,
}

#[derive(Deserialize)]
struct RestoreSnapshotRequest {
    snapshot_id: String,
    target: Option<String>,
}

#[derive(Deserialize)]
struct RestoreFilesRequest {
    snapshot_id: String,
    target: String,
    entries: Vec<String>,
}

#[derive(Deserialize)]
struct ExportPackageRequest {
    snapshot_id: String,
    mode: String,
    format: Option<String>,
    output: String,
}

#[derive(Deserialize)]
struct VerifyPackageRequest {
    path: String,
}

#[derive(Deserialize)]
struct ExtractPackageRequest {
    path: String,
    target: String,
}

#[derive(Deserialize)]
struct ApplyPackagesRequest {
    base: String,
    incrementals: Vec<String>,
    target: String,
}

async fn repo_init(
    Json(req): Json<RepoInitRequest>,
) -> (StatusCode, Json<ApiResponse<serde_json::Value>>) {
    match repository::init_repository(&req.path).await {
        Ok(_) => (
            StatusCode::OK,
            Json(ApiResponse::success(serde_json::json!({
                "message": "仓库初始化成功",
                "path": req.path
            }))),
        ),
        Err(e) => (StatusCode::BAD_REQUEST, Json(ApiResponse::failure(e.to_string()))),
    }
}

async fn repo_open(
    State(state): State<ApiState>,
    Json(req): Json<RepoOpenRequest>,
) -> (StatusCode, Json<ApiResponse<serde_json::Value>>) {
    match repository::open_repository(&req.path).await {
        Ok(_) => {
            let mut repo_path = state.repo_path.lock().await;
            *repo_path = Some(req.path.clone());
            (
                StatusCode::OK,
                Json(ApiResponse::success(serde_json::json!({
                    "message": "仓库已打开",
                    "path": req.path
                }))),
            )
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(ApiResponse::failure(e.to_string()))),
    }
}

async fn repo_verify(
    Json(req): Json<RepoVerifyRequest>,
) -> (StatusCode, Json<ApiResponse<serde_json::Value>>) {
    match repository::verify_repository(&req.path).await {
        Ok(_) => (
            StatusCode::OK,
            Json(ApiResponse::success(serde_json::json!({
                "message": "仓库验证通过",
                "path": req.path
            }))),
        ),
        Err(e) => (StatusCode::BAD_REQUEST, Json(ApiResponse::failure(e.to_string()))),
    }
}

async fn repo_get(
    State(state): State<ApiState>,
) -> (StatusCode, Json<ApiResponse<serde_json::Value>>) {
    let local_state = LocalState::load().ok();
    let persisted_path = local_state.and_then(|item| item.opened_repo_path);
    let repo_path = state.repo_path.lock().await;
    let effective_path = repo_path.clone().or(persisted_path);

    match effective_path {
        Some(path) => (
            StatusCode::OK,
            Json(ApiResponse::success(serde_json::json!({
                "opened": true,
                "path": path
            }))),
        ),
        None => (
            StatusCode::OK,
            Json(ApiResponse::success(serde_json::json!({
                "opened": false
            }))),
        ),
    }
}

async fn list_sources() -> (StatusCode, Json<ApiResponse<serde_json::Value>>) {
    match repository::list_sources().await {
        Ok(sources) => {
            let source_list: Vec<serde_json::Value> = sources
                .iter()
                .map(|source| {
                    serde_json::json!({
                        "id": source.id,
                        "name": source.name,
                        "root_path": source.root_path
                    })
                })
                .collect();

            (
                StatusCode::OK,
                Json(ApiResponse::success(serde_json::json!({
                    "sources": source_list
                }))),
            )
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(ApiResponse::failure(e.to_string()))),
    }
}

async fn add_source(
    Json(req): Json<AddSourceRequest>,
) -> (StatusCode, Json<ApiResponse<serde_json::Value>>) {
    match repository::add_source(&req.path, req.name.as_deref()).await {
        Ok(_) => (
            StatusCode::OK,
            Json(ApiResponse::success(serde_json::json!({
                "message": "源目录已添加",
                "path": req.path,
                "name": req.name
            }))),
        ),
        Err(e) => (StatusCode::BAD_REQUEST, Json(ApiResponse::failure(e.to_string()))),
    }
}

async fn remap_source(
    Path(id): Path<String>,
    Json(req): Json<RemapSourceRequest>,
) -> (StatusCode, Json<ApiResponse<serde_json::Value>>) {
    match repository::remap_source(&id, &req.new_path).await {
        Ok(_) => (
            StatusCode::OK,
            Json(ApiResponse::success(serde_json::json!({
                "message": "源路径已更新",
                "source_id": id,
                "new_path": req.new_path
            }))),
        ),
        Err(e) => (StatusCode::BAD_REQUEST, Json(ApiResponse::failure(e.to_string()))),
    }
}

async fn run_backup(
    Json(req): Json<RunBackupRequest>,
) -> (StatusCode, Json<ApiResponse<serde_json::Value>>) {
    let mode = req.mode.as_deref().unwrap_or("auto");
    match backup::run_backup(&req.source_id, mode).await {
        Ok(_) => (
            StatusCode::OK,
            Json(ApiResponse::success(serde_json::json!({
                "message": "备份完成",
                "source_id": req.source_id,
                "mode": mode
            }))),
        ),
        Err(e) => (StatusCode::BAD_REQUEST, Json(ApiResponse::failure(e.to_string()))),
    }
}

async fn list_snapshots(
    Query(req): Query<ListSnapshotsQuery>,
) -> (StatusCode, Json<ApiResponse<serde_json::Value>>) {
    match repository::list_snapshots(req.source_id.as_deref()).await {
        Ok(snapshots) => {
            let snapshot_list: Vec<serde_json::Value> = snapshots
                .iter()
                .map(|snapshot| {
                    serde_json::json!({
                        "id": snapshot.id,
                        "source_id": snapshot.source_id,
                        "kind": snapshot.kind,
                        "status": snapshot.status,
                        "created_at": snapshot.created_at,
                        "parent_snapshot_id": snapshot.parent_snapshot_id,
                        "scanned_files": snapshot.scanned_files,
                        "unchanged_files": snapshot.unchanged_files,
                        "new_objects": snapshot.new_objects,
                        "bytes_read": snapshot.bytes_read,
                        "bytes_written": snapshot.bytes_written,
                        "deleted_files": snapshot.deleted_files
                    })
                })
                .collect();

            (
                StatusCode::OK,
                Json(ApiResponse::success(serde_json::json!({
                    "snapshots": snapshot_list
                }))),
            )
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(ApiResponse::failure(e.to_string()))),
    }
}

async fn get_snapshot(
    Path(id): Path<String>,
) -> (StatusCode, Json<ApiResponse<serde_json::Value>>) {
    match repository::get_snapshot(&id).await {
        Ok(snapshot) => (
            StatusCode::OK,
            Json(ApiResponse::success(serde_json::json!({
                "id": snapshot.id,
                "source_id": snapshot.source_id,
                "kind": snapshot.kind,
                "status": snapshot.status,
                "created_at": snapshot.created_at,
                "parent_snapshot_id": snapshot.parent_snapshot_id,
                "scanned_files": snapshot.scanned_files,
                "unchanged_files": snapshot.unchanged_files,
                "new_objects": snapshot.new_objects,
                "bytes_read": snapshot.bytes_read,
                "bytes_written": snapshot.bytes_written,
                "deleted_files": snapshot.deleted_files
            }))),
        ),
        Err(e) => (StatusCode::NOT_FOUND, Json(ApiResponse::failure(e.to_string()))),
    }
}

async fn list_packages() -> (StatusCode, Json<ApiResponse<serde_json::Value>>) {
    match package::list_packages().await {
        Ok(packages) => {
            let package_list: Vec<serde_json::Value> = packages
                .iter()
                .map(|item| {
                    serde_json::json!({
                        "id": item.id,
                        "snapshot_id": item.snapshot_id,
                        "package_type": item.package_type,
                        "package_format": item.package_format,
                        "output_path": item.output_path,
                        "created_at": item.created_at,
                        "entry_count": item.entry_count,
                        "object_count": item.object_count
                    })
                })
                .collect();

            (
                StatusCode::OK,
                Json(ApiResponse::success(serde_json::json!({
                    "packages": package_list
                }))),
            )
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(ApiResponse::failure(e.to_string()))),
    }
}

async fn export_package(
    Json(req): Json<ExportPackageRequest>,
) -> (StatusCode, Json<ApiResponse<serde_json::Value>>) {
    let format = req.format.as_deref().unwrap_or("ibk");
    match package::export_snapshot_package(&req.snapshot_id, &req.mode, format, &req.output).await {
        Ok(export) => (
            StatusCode::OK,
            Json(ApiResponse::success(serde_json::json!({
                "package_id": export.manifest.package_id,
                "snapshot_id": export.manifest.snapshot_id,
                "package_type": export.manifest.package_type.as_str(),
                "package_format": format,
                "entry_count": export.manifest.entry_count,
                "object_count": export.manifest.object_count,
                "output": export.output_path.to_string_lossy().to_string()
            }))),
        ),
        Err(e) => (StatusCode::BAD_REQUEST, Json(ApiResponse::failure(e.to_string()))),
    }
}

async fn verify_package(
    Json(req): Json<VerifyPackageRequest>,
) -> (StatusCode, Json<ApiResponse<serde_json::Value>>) {
    match package::verify_package(&req.path).await {
        Ok(result) => (
            StatusCode::OK,
            Json(ApiResponse::success(serde_json::json!({
                "path": result.path,
                "package_type": result.package_type,
                "package_format": result.package_format,
                "entry_count": result.entry_count,
                "object_count": result.object_count,
                "verified_objects": result.verified_objects,
                "status": result.status,
                "details": result.details
            }))),
        ),
        Err(e) => (StatusCode::BAD_REQUEST, Json(ApiResponse::failure(e.to_string()))),
    }
}

async fn extract_package(
    Json(req): Json<ExtractPackageRequest>,
) -> (StatusCode, Json<ApiResponse<serde_json::Value>>) {
    match package::extract_full_package(&req.path, &req.target).await {
        Ok(_) => (
            StatusCode::OK,
            Json(ApiResponse::success(serde_json::json!({
                "message": "包已解压",
                "path": req.path,
                "target": req.target
            }))),
        ),
        Err(e) => (StatusCode::BAD_REQUEST, Json(ApiResponse::failure(e.to_string()))),
    }
}

async fn apply_packages(
    Json(req): Json<ApplyPackagesRequest>,
) -> (StatusCode, Json<ApiResponse<serde_json::Value>>) {
    match package::apply_incremental_packages(&req.base, &req.incrementals, &req.target).await {
        Ok(_) => (
            StatusCode::OK,
            Json(ApiResponse::success(serde_json::json!({
                "message": "包链已应用",
                "base": req.base,
                "incrementals": req.incrementals,
                "target": req.target
            }))),
        ),
        Err(e) => (StatusCode::BAD_REQUEST, Json(ApiResponse::failure(e.to_string()))),
    }
}

async fn restore_snapshot(
    Json(req): Json<RestoreSnapshotRequest>,
) -> (StatusCode, Json<ApiResponse<serde_json::Value>>) {
    match restore::restore_snapshot(&req.snapshot_id, req.target.as_deref()).await {
        Ok(_) => (
            StatusCode::OK,
            Json(ApiResponse::success(serde_json::json!({
                "message": "恢复完成",
                "snapshot_id": req.snapshot_id,
                "target": req.target
            }))),
        ),
        Err(e) => (StatusCode::BAD_REQUEST, Json(ApiResponse::failure(e.to_string()))),
    }
}

async fn restore_files(
    Json(req): Json<RestoreFilesRequest>,
) -> (StatusCode, Json<ApiResponse<serde_json::Value>>) {
    match restore::restore_files(&req.snapshot_id, &req.target, &req.entries).await {
        Ok(_) => (
            StatusCode::OK,
            Json(ApiResponse::success(serde_json::json!({
                "message": "文件恢复完成",
                "snapshot_id": req.snapshot_id,
                "target": req.target,
                "entries": req.entries
            }))),
        ),
        Err(e) => (StatusCode::BAD_REQUEST, Json(ApiResponse::failure(e.to_string()))),
    }
}
