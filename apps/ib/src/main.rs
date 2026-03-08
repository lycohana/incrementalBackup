mod api;
mod backup;
mod local_state;
mod models;
mod package;
mod repository;
mod restore;
mod web;

use anyhow::Result;
use clap::{Parser, Subcommand};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

#[derive(Parser)]
#[command(name = "ib")]
#[command(author = "incrementalBackup")]
#[command(version = "0.1.0")]
#[command(about = "增量备份系统 - Incremental Backup System", long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// 仓库管理命令
    Repo {
        #[command(subcommand)]
        subcommand: RepoCommands,
    },

    /// 源目录管理命令
    Source {
        #[command(subcommand)]
        subcommand: SourceCommands,
    },

    /// 备份相关命令
    Backup {
        #[command(subcommand)]
        subcommand: BackupCommands,
    },

    /// 快照相关命令
    Snapshot {
        #[command(subcommand)]
        subcommand: SnapshotCommands,
    },

    /// 便携快照包命令
    Package {
        #[command(subcommand)]
        subcommand: PackageCommands,
    },

    /// 恢复相关命令
    Restore {
        #[command(subcommand)]
        subcommand: RestoreCommands,
    },

    /// 调度相关命令
    Schedule {
        #[command(subcommand)]
        subcommand: ScheduleCommands,
    },

    /// 服务相关命令
    Service {
        #[command(subcommand)]
        subcommand: ServiceCommands,
    },
}

#[derive(Subcommand)]
enum RepoCommands {
    /// 初始化新仓库
    Init {
        /// 仓库路径
        #[arg(long)]
        path: String,
    },

    /// 打开已有仓库
    Open {
        /// 仓库路径
        #[arg(long)]
        path: String,
    },

    /// 解锁加密仓库
    Unlock {
        /// 仓库路径
        #[arg(long)]
        path: String,
    },

    /// 验证仓库完整性
    Verify {
        /// 仓库路径
        #[arg(long)]
        path: String,
    },
}

#[derive(Subcommand)]
enum SourceCommands {
    /// 添加源目录
    Add {
        /// 源目录路径
        #[arg(long)]
        path: String,

        /// 可选的名称
        #[arg(long)]
        name: Option<String>,
    },

    /// 重新映射源路径
    Remap {
        /// 源 ID
        #[arg(long)]
        source_id: String,

        /// 新路径
        #[arg(long)]
        new_path: String,
    },

    /// 列出源目录
    List,
}

#[derive(Subcommand)]
enum BackupCommands {
    /// 运行备份
    Run {
        /// 源 ID
        #[arg(long)]
        source_id: String,

        /// 逻辑快照模式: auto/full/incremental
        #[arg(long, default_value = "auto", value_parser = ["auto", "full", "incremental"])]
        mode: String,
    },
}

#[derive(Subcommand)]
enum SnapshotCommands {
    /// 列出快照
    List {
        /// 源 ID
        #[arg(long)]
        source_id: Option<String>,
    },

    /// 显示快照详情
    Show {
        /// 快照 ID
        #[arg(long)]
        snapshot_id: String,
    },
}

#[derive(Subcommand)]
enum PackageCommands {
    /// 列出当前仓库导出过的包
    List,

    /// 导出某个快照为便携包
    Export {
        /// 快照 ID
        #[arg(long)]
        snapshot_id: String,

        /// 导出模式: full/incremental
        #[arg(long, default_value = "full", value_parser = ["full", "incremental"])]
        mode: String,

        /// 导出格式: ibk/7z
        #[arg(long, default_value = "ibk", value_parser = ["ibk", "7z"])]
        format: String,

        /// 输出 .ibk 路径
        #[arg(long)]
        output: String,
    },

    /// 查看包信息
    Show {
        /// 包路径
        #[arg(long)]
        path: String,
    },

    /// 校验包完整性
    Verify {
        /// 包路径
        #[arg(long)]
        path: String,
    },

    /// 从 full 包直接解压恢复
    Extract {
        /// full 包路径
        #[arg(long)]
        path: String,

        /// 目标目录
        #[arg(long)]
        target: String,
    },

    /// 将一个 full 包和一组增量包应用到目标目录
    Apply {
        /// full 基础包路径
        #[arg(long)]
        base: String,

        /// 增量包路径，可重复指定
        #[arg(long = "incremental")]
        incrementals: Vec<String>,

        /// 目标目录
        #[arg(long)]
        target: String,
    },
}

#[derive(Subcommand)]
enum RestoreCommands {
    /// 恢复整个快照
    Snapshot {
        /// 快照 ID
        #[arg(long)]
        snapshot_id: String,

        /// 目标路径
        #[arg(long)]
        target: Option<String>,
    },

    /// 恢复指定文件
    Files {
        /// 快照 ID
        #[arg(long)]
        snapshot_id: String,

        /// 目标路径
        #[arg(long)]
        target: String,

        /// 要恢复的文件路径列表
        #[arg(required = true)]
        entries: Vec<String>,
    },
}

#[derive(Subcommand)]
enum ScheduleCommands {
    /// 添加调度任务
    Add {
        /// 源 ID
        #[arg(long)]
        source_id: String,

        /// Cron 表达式
        #[arg(long)]
        cron: String,
    },

    /// 列出调度任务
    List,
}

#[derive(Subcommand)]
enum ServiceCommands {
    /// 运行本地守护进程
    Run,
}

#[tokio::main]
async fn main() -> Result<()> {
    // 初始化日志
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "ib=debug".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let cli = Cli::parse();

    match cli.command {
        Commands::Repo { subcommand } => handle_repo_commands(subcommand).await?,
        Commands::Source { subcommand } => handle_source_commands(subcommand).await?,
        Commands::Backup { subcommand } => handle_backup_commands(subcommand).await?,
        Commands::Snapshot { subcommand } => handle_snapshot_commands(subcommand).await?,
        Commands::Package { subcommand } => handle_package_commands(subcommand).await?,
        Commands::Restore { subcommand } => handle_restore_commands(subcommand).await?,
        Commands::Schedule { subcommand } => handle_schedule_commands(subcommand).await?,
        Commands::Service { subcommand } => handle_service_commands(subcommand).await?,
    }

    Ok(())
}

async fn handle_repo_commands(cmd: RepoCommands) -> Result<()> {
    match cmd {
        RepoCommands::Init { path } => {
            println!("初始化仓库：{}", path);
            repository::init_repository(&path).await?;
            println!("仓库初始化成功：{}", path);
        }
        RepoCommands::Open { path } => {
            println!("打开仓库：{}", path);
            repository::open_repository(&path).await?;
            println!("仓库已打开：{}", path);
        }
        RepoCommands::Unlock { path } => {
            println!("解锁仓库：{}", path);
            repository::unlock_repository(&path).await?;
            println!("仓库已解锁：{}", path);
        }
        RepoCommands::Verify { path } => {
            println!("验证仓库：{}", path);
            repository::verify_repository(&path).await?;
            println!("仓库验证通过：{}", path);
        }
    }
    Ok(())
}

async fn handle_source_commands(cmd: SourceCommands) -> Result<()> {
    match cmd {
        SourceCommands::Add { path, name } => {
            println!("添加源目录：{} (名称：{:?})", path, name);
            repository::add_source(&path, name.as_deref()).await?;
            println!("源目录已添加");
        }
        SourceCommands::Remap { source_id, new_path } => {
            println!("重新映射源 {} 到新路径：{}", source_id, new_path);
            repository::remap_source(&source_id, &new_path).await?;
            println!("源路径已更新");
        }
        SourceCommands::List => {
            println!("列出源目录：");
            let sources = repository::list_sources().await?;
            if sources.is_empty() {
                println!("  没有源目录");
            } else {
                for src in sources {
                    println!("  - {} (ID: {}, 路径：{})", src.name, src.id, src.root_path);
                }
            }
        }
    }
    Ok(())
}

async fn handle_backup_commands(cmd: BackupCommands) -> Result<()> {
    match cmd {
        BackupCommands::Run { source_id, mode } => {
            println!("运行备份，源 ID: {}，模式：{}", source_id, mode);
            backup::run_backup(&source_id, &mode).await?;
            println!("备份完成");
        }
    }
    Ok(())
}

async fn handle_snapshot_commands(cmd: SnapshotCommands) -> Result<()> {
    match cmd {
        SnapshotCommands::List { source_id } => {
            println!("列出快照，源 ID: {:?}", source_id);
            let snapshots = repository::list_snapshots(source_id.as_deref()).await?;
            if snapshots.is_empty() {
                println!("没有找到快照");
            } else {
                for snap in snapshots {
                    println!("  - {} (状态：{}, 时间：{})", snap.id, snap.status, snap.created_at);
                }
            }
        }
        SnapshotCommands::Show { snapshot_id } => {
            println!("显示快照详情：{}", snapshot_id);
            let snapshot = repository::get_snapshot(&snapshot_id).await?;
            println!("{:#?}", snapshot);
        }
    }
    Ok(())
}

async fn handle_package_commands(cmd: PackageCommands) -> Result<()> {
    match cmd {
        PackageCommands::List => {
            let packages = package::list_packages().await?;
            if packages.is_empty() {
                println!("没有导出记录");
            } else {
                for item in packages {
                    println!(
                        "  - {} [{}:{}] snapshot={} entries={} objects={} output={}",
                        item.id,
                        item.package_type,
                        item.package_format,
                        item.snapshot_id,
                        item.entry_count,
                        item.object_count,
                        item.output_path
                    );
                }
            }
        }
        PackageCommands::Export {
            snapshot_id,
            mode,
            format,
            output,
        } => {
            let export =
                package::export_snapshot_package(&snapshot_id, &mode, &format, &output).await?;
            let manifest = export.manifest;
            println!(
                "包已导出：{} [{}:{}] entries={} objects={} -> {}",
                manifest.package_id,
                manifest.package_type.as_str(),
                format,
                manifest.entry_count,
                manifest.object_count,
                export.output_path.display()
            );
        }
        PackageCommands::Show { path } => {
            let manifest = package::inspect_package(&path).await?;
            println!("包 ID: {}", manifest.package_id);
            println!("类型: {}", manifest.package_type.as_str());
            println!("快照: {}", manifest.snapshot_id);
            println!("源 ID: {}", manifest.source_id);
            println!("创建时间: {}", manifest.created_at);
            println!("条目数: {}", manifest.entry_count);
            println!("对象数: {}", manifest.object_count);
            println!("父快照: {:?}", manifest.parent_snapshot_id);
            println!("全量基线: {:?}", manifest.base_full_snapshot_id);
        }
        PackageCommands::Verify { path } => {
            let result = package::verify_package(&path).await?;
            println!("校验状态: {}", result.status);
            println!("格式: {}", result.package_format);
            println!("类型: {:?}", result.package_type);
            println!("条目数: {}", result.entry_count);
            println!("对象数: {}", result.object_count);
            println!("已校验对象: {}", result.verified_objects);
            for detail in result.details {
                println!("  - {}", detail);
            }
        }
        PackageCommands::Extract { path, target } => {
            package::extract_full_package(&path, &target).await?;
            println!("full package 已解压到 {}", target);
        }
        PackageCommands::Apply {
            base,
            incrementals,
            target,
        } => {
            package::apply_incremental_packages(&base, &incrementals, &target).await?;
            println!("包链已应用到 {}", target);
        }
    }

    Ok(())
}

async fn handle_restore_commands(cmd: RestoreCommands) -> Result<()> {
    match cmd {
        RestoreCommands::Snapshot { snapshot_id, target } => {
            println!("恢复快照 {} 到 {:?}", snapshot_id, target);
            restore::restore_snapshot(&snapshot_id, target.as_deref()).await?;
            println!("恢复完成");
        }
        RestoreCommands::Files { snapshot_id, target, entries } => {
            println!("恢复快照 {} 的文件到 {}：{:?}", snapshot_id, target, entries);
            restore::restore_files(&snapshot_id, &target, &entries).await?;
            println!("文件恢复完成");
        }
    }
    Ok(())
}

async fn handle_schedule_commands(cmd: ScheduleCommands) -> Result<()> {
    match cmd {
        ScheduleCommands::Add { source_id, cron } => {
            println!("添加调度任务，源 ID: {}, cron: {}", source_id, cron);
            repository::add_schedule(&source_id, &cron).await?;
            println!("调度任务已添加");
        }
        ScheduleCommands::List => {
            println!("列出调度任务");
            let schedules = repository::list_schedules().await?;
            for sched in schedules {
                println!("  - {} (源：{}, cron: {}, 启用：{})", 
                    sched.id, sched.source_id, sched.cron_expr, sched.enabled);
            }
        }
    }
    Ok(())
}

async fn handle_service_commands(cmd: ServiceCommands) -> Result<()> {
    match cmd {
        ServiceCommands::Run => {
            println!("启动本地守护进程...");
            api::run_service().await?;
        }
    }
    Ok(())
}
