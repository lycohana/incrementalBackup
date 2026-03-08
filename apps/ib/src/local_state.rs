//! 本地状态模块 - 管理本机非权威状态

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};

/// 本地状态结构
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LocalState {
    pub opened_repo_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
}

impl LocalState {
    /// 获取本地状态文件路径
    fn state_path() -> Result<PathBuf> {
        let base_dir = user_state_dir()
            .or_else(legacy_state_dir)
            .context("无法确定状态目录")?;

        fs::create_dir_all(&base_dir)
            .with_context(|| format!("无法创建状态目录：{}", base_dir.display()))?;

        Ok(base_dir.join("state.json"))
    }

    fn legacy_state_path() -> Result<PathBuf> {
        Ok(std::env::current_dir()
            .context("无法获取当前目录")?
            .join(".ib_state.json"))
    }

    /// 加载本地状态
    pub fn load() -> Result<Self> {
        let path = Self::state_path()?;
        let legacy_path = Self::legacy_state_path()?;
        let read_path = if path.exists() {
            path.clone()
        } else if legacy_path.exists() {
            legacy_path.clone()
        } else {
            path.clone()
        };

        if !read_path.exists() {
            return Ok(LocalState {
                opened_repo_path: None,
                token: None,
            });
        }

        let content = fs::read_to_string(&read_path)
            .with_context(|| format!("无法读取状态文件：{}", read_path.display()))?;

        let mut state: LocalState = serde_json::from_str(&content)
            .with_context(|| "无法解析状态文件")?;

        if let Some(repo_path) = state.opened_repo_path.as_deref() {
            let repo_path = resolve_path(repo_path)?;
            if !repo_path.exists() || !repo_path.join("repo.db").exists() {
                state.opened_repo_path = None;
                state.save()?;
            }
        }

        if read_path != path {
            state.save()?;
        }

        Ok(state)
    }

    /// 保存本地状态
    pub fn save(&self) -> Result<()> {
        let path = Self::state_path()?;

        let content = serde_json::to_string_pretty(self)
            .context("无法序列化状态")?;

        fs::write(&path, content)
            .with_context(|| format!("无法写入状态文件：{}", path.display()))?;

        Ok(())
    }
}

fn user_state_dir() -> Option<PathBuf> {
    if cfg!(windows) {
        std::env::var_os("LOCALAPPDATA")
            .map(PathBuf::from)
            .map(|dir| dir.join("incrementalBackup"))
    } else {
        std::env::var_os("XDG_STATE_HOME")
            .map(PathBuf::from)
            .or_else(|| {
                std::env::var_os("HOME")
                    .map(PathBuf::from)
                    .map(|dir| dir.join(".local").join("state"))
            })
            .map(|dir| dir.join("incrementalBackup"))
    }
}

fn legacy_state_dir() -> Option<PathBuf> {
    std::env::current_dir().ok()
}

pub fn resolve_path(path: &str) -> Result<PathBuf> {
    let candidate = PathBuf::from(path);
    if candidate.is_absolute() {
        return Ok(candidate);
    }

    Ok(std::env::current_dir()
        .context("无法获取当前目录")?
        .join(candidate))
}

pub fn resolve_existing_path(path: &str) -> Result<PathBuf> {
    let absolute = resolve_path(path)?;
    absolute
        .canonicalize()
        .with_context(|| format!("路径不存在或无法访问：{}", absolute.display()))
}

pub fn path_to_string(path: &Path) -> String {
    path.to_string_lossy().to_string()
}
