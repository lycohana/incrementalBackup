# incrementalBackup

一个面向本机文件系统的跨平台增量备份系统，首版支持 Windows 和 Linux。

## 现在的核心模型

这次重构后，系统明确拆成了三层：

- `Repository`
  - 本地长期仓库
  - 保存 `repo.db`、内部卷文件、快照索引
- `Snapshot`
  - 某一时刻的逻辑文件视图
  - 可标记为 `full` 或 `incremental`
- `Package (.ibk)`
  - 对外可携带的便携快照包
  - 分为 `full package` 和 `incremental package`

重要变化：

- 仓库内部卷文件不再被视为对外可用的 `.ibk`
- 内部卷仍存放在 `volumes/`，但新文件名改为 `segment-<uuid>.bin`
- 真正用于异地携带、异地恢复的是 `package export` 生成的 `.ibk`

## 特性

- **仓库内增量备份**: 基于已有快照检测变化，复用未变内容
- **大文件增量**: 大文件走 CDC 分块和流式写入，减少重复写入
- **便携快照包**: 支持导出 `full package` 和 `incremental package`
- **异地恢复更清晰**:
  - `full package` 可直接解压恢复
  - `full + incremental packages` 可链式应用恢复
- **内容去重**: 使用 blake3 进行对象级去重
- **压缩存储**: 使用 zstd 压缩对象数据
- **分卷存储**: 内部卷达到阈值自动滚动
- **快照管理**: 支持快照列表、详情查看、仓库内恢复
- **恢复安全**: 原位 `restore snapshot` 会先创建 safety snapshot，并写入 restore journal
- **CLI + HTTP API**: 提供命令行和 HTTP API

## 快速开始

### 编译

```bash
cargo build --release
cargo test
```

### 1. 初始化并打开仓库

```bash
ib repo init --path /path/to/repo
ib repo open --path /path/to/repo
```

### 2. 添加源目录

```bash
ib source add --path /path/to/source --name "My Documents"
ib source list
```

### 3. 运行备份

```bash
# 可选模式: auto / full / incremental
ib backup run --source-id <source-id> --mode auto
```

说明：

- `full` 表示将该次快照标记为全量基线
- `incremental` 表示该次快照带父快照关系
- 仓库内部仍会尽量复用未变化对象，不会因为 `full` 就盲目重写全部数据
- 大文件默认走 chunk manifest + chunk blob；增量包只会携带本次快照实际引用到的新 manifest / chunk

### 4. 浏览和恢复仓库内快照

```bash
ib snapshot list
ib snapshot show --snapshot-id <snapshot-id>

ib restore snapshot --snapshot-id <snapshot-id>
ib restore snapshot --snapshot-id <snapshot-id> --target /path/to/restore
ib restore files --snapshot-id <snapshot-id> --target /path/to/restore file1.txt dir/file2.txt
```

说明：

- 对源目录原位执行 `restore snapshot` 时，会自动先创建一个 `safety` 快照
- 恢复过程会把 journal 写入仓库 `journal/restore-<id>.json`
- 如果恢复中途失败，会按 journal 回滚已覆盖或已删除的文件

### 5. 导出便携包用于异地使用

#### 导出 full package

```bash
ib package export \
  --snapshot-id <snapshot-id> \
  --mode full \
  --format ibk \
  --output /path/to/full-backup.ibk
```

#### 导出 incremental package

```bash
ib package export \
  --snapshot-id <snapshot-id> \
  --mode incremental \
  --format ibk \
  --output /path/to/inc-backup.ibk
```

#### 导出 full 7z

```bash
ib package export \
  --snapshot-id <snapshot-id> \
  --mode full \
  --format 7z \
  --output /path/to/full-backup.7z
```

说明：

- `--format 7z` 目前只支持 `--mode full`
- 导出时会把快照内容和 `_ibmeta/package.json` 一起打进 7z
- 运行该命令要求系统已安装 `7z`、`7za` 或 `7zr`，并在 `PATH` 中可调用
- `--output` 可以是文件路径，也可以是目录路径；传目录时会自动生成默认文件名
- package 相关命令现在同时支持相对路径和绝对路径

#### 查看包信息

```bash
ib package show --path /path/to/full-backup.ibk
ib package list
ib package verify --path /path/to/full-backup.ibk
```

### 6. 异地恢复

#### 直接从 full package 解压

```bash
ib package extract \
  --path /path/to/full-backup.ibk \
  --target /path/to/restore
```

#### 应用 full + incremental 包链

```bash
ib package apply \
  --base /path/to/full-backup.ibk \
  --incremental /path/to/inc-1.ibk \
  --incremental /path/to/inc-2.ibk \
  --target /path/to/restore
```

## HTTP API

当前已提供基础 API：

### 健康检查

```bash
curl http://127.0.0.1:8080/api/health
```

### 仓库

```bash
curl -X POST http://127.0.0.1:8080/api/repo/init \
  -H "Content-Type: application/json" \
  -d '{"path": "/path/to/repo"}'

curl -X POST http://127.0.0.1:8080/api/repo/open \
  -H "Content-Type: application/json" \
  -d '{"path": "/path/to/repo"}'
```

### 源目录

```bash
curl http://127.0.0.1:8080/api/sources

curl -X POST http://127.0.0.1:8080/api/sources \
  -H "Content-Type: application/json" \
  -d '{"path": "/path/to/source", "name": "My Documents"}'
```

### 备份

```bash
curl -X POST http://127.0.0.1:8080/api/backups/run \
  -H "Content-Type: application/json" \
  -d '{"source_id": "your-source-id", "mode": "auto"}'
```

### 快照包

```bash
curl http://127.0.0.1:8080/api/packages

curl -X POST http://127.0.0.1:8080/api/packages/export \
  -H "Content-Type: application/json" \
  -d '{"snapshot_id": "snapshot-id", "mode": "full", "format": "ibk", "output": "/path/to/full.ibk"}'

curl -X POST http://127.0.0.1:8080/api/packages/verify \
  -H "Content-Type: application/json" \
  -d '{"path": "/path/to/full.ibk"}'

curl -X POST http://127.0.0.1:8080/api/packages/extract \
  -H "Content-Type: application/json" \
  -d '{"path": "/path/to/full.ibk", "target": "/path/to/restore"}'

curl -X POST http://127.0.0.1:8080/api/packages/apply \
  -H "Content-Type: application/json" \
  -d '{"base": "/path/to/full.ibk", "incrementals": ["/path/to/inc-1.ibk"], "target": "/path/to/restore"}'
```

## 仓库结构

```text
repo-root/
  repo.db
  volumes/
    segment-<uuid>.bin
  manifests/
    snapshot-<id>.json
  journal/
  packages/
```

说明：

- `volumes/segment-*.bin` 是仓库内部对象卷
- 大文件内容会拆成 chunk blob，并通过 `file_manifest` 对象重组
- 对外可携带包是单独导出的 `.ibk`
- 不应再把内部卷文件当成可直接异地恢复的“快照包”
- 本地状态文件会写到稳定用户目录：
  - Windows: `%LOCALAPPDATA%\\incrementalBackup\\state.json`
  - Linux: `$XDG_STATE_HOME/incrementalBackup/state.json` 或 `~/.local/state/incrementalBackup/state.json`

## 当前实现状态

### 已完成

- [x] 仓库初始化 / 打开 / 校验
- [x] 源目录添加 / 列表 / 重映射
- [x] 仓库内快照备份与恢复
- [x] 删除文件检测
- [x] 大文件 CDC 分块和流式写入
- [x] full package 导出
- [x] incremental package 导出
- [x] full 7z 导出选项
- [x] full package 异地直接解压
- [x] `full + incremental` 包链应用恢复
- [x] restore safety snapshot / journal / rollback
- [x] API 基础端点

### 已验证

- [x] 从已有仓库导出 `full package` 并直接解压成功
- [x] 新建临时仓库后完成：
  - 一次 `full` 备份
  - 一次 `incremental` 备份
  - 导出 `full + incremental` 包
  - 在新目录成功应用包链恢复

### 仍待完成

- [ ] 加密
- [ ] 调度执行器
- [ ] 真实 Web 控制台
- [ ] 自动化测试覆盖

## 项目结构

```text
incrementalBackup/
├── Cargo.toml
├── apps/ib/
│   ├── Cargo.toml
│   └── src/
│       ├── api.rs
│       ├── backup.rs
│       ├── local_state.rs
│       ├── main.rs
│       ├── models.rs
│       ├── package.rs
│       ├── repository.rs
│       ├── restore.rs
│       └── web.rs
├── docs/
└── web/
```
