# incrementalBackup 架构设计

## 1. 设计目标

`incrementalBackup` 是一个本机文件系统备份工具，首版同时面向 Windows 和 Linux。

这次重构后的核心目标有两个：

1. 仓库内增量存储要高效
2. 异地使用要清晰且可操作

为了解决原来 `.ibk` 既像“内部卷”又像“便携包”的混淆，系统现在明确拆成三层：

- `Repository`
- `Snapshot`
- `Package`

## 2. 三层模型

### 2.1 Repository

`Repository` 是长期仓库，负责：

- 保存权威索引 `repo.db`
- 保存内部对象卷
- 保存源目录、快照、对象、卷、调度等元数据
- 支撑本机持续增量备份和仓库内恢复

它是“长期工作仓库”，不是直接给用户异地携带的最终物。

### 2.2 Snapshot

`Snapshot` 是某一时刻的逻辑文件视图。

快照记录：

- 源目录 ID
- 父快照关系
- 当前目录树
- 文件条目和对象引用
- 删除标记
- 统计信息

快照可以标记为：

- `full`
- `incremental`

这里的 `full/incremental` 是逻辑语义，不代表仓库内部一定重新写入所有数据。仓库内部仍可继续复用旧对象。

### 2.3 Package

`Package` 是对外可携带的便携快照包，文件扩展名为 `.ibk`。

包分两类：

- `full package`
  - 自包含
  - 可直接异地解压恢复
- `incremental package`
  - 只包含相对父快照的变化
  - 需要和一个 full package 组合使用

这是本次重构最重要的变化：

- 仓库内部卷文件不再等同于 `.ibk`
- `.ibk` 现在专指可移植的快照包

另外，`full package` 现在支持一种附加导出格式：

- `7z`

这里的 `7z` 不是仓库内部格式，而是从 full 快照导出的额外交付物，便于异地直接使用通用解压工具。

## 3. 仓库布局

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

- `volumes/segment-*.bin`
  - 仓库内部对象卷
  - append-only
  - 仅供仓库内部索引使用
- `packages/`
  - 记录导出过的便携包元数据
  - 不是必须保存包文件本体

本机还会保留一个非权威状态文件 `.ib_state.json`：

- 只保存“当前打开的仓库路径”等本地会话状态
- 不参与跨机器迁移
- 如果其中记录的仓库路径已经失效，读取时会自动清理

## 4. repo.db 数据模型

当前关键表：

- `config`
- `sources`
- `snapshots`
- `entries`
- `objects`
- `file_manifests`
- `volumes`
- `jobs`
- `schedules`
- `packages`

### 4.1 `snapshots`

记录：

- `snapshot_id`
- `source_id`
- `kind`
- `parent_snapshot_id`
- `status`
- `created_at`
- 统计信息

### 4.2 `entries`

记录快照目录树：

- `path`
- `entry_type`
- `size`
- `mtime`
- `content_ref`
- `is_deleted`

### 4.3 `objects`

记录对象定位信息：

- `object_id`
- `checksum`
- `compression`
- `raw_size`
- `stored_size`
- `volume_id`
- `offset`

### 4.4 `packages`

记录导出过的便携包：

- `package_id`
- `snapshot_id`
- `package_type`
- `output_path`
- `created_at`
- `entry_count`
- `object_count`

## 5. 备份模型

### 5.1 仓库内备份

当前流程：

1. 扫描源目录
2. 生成逻辑快照
3. 用 `mtime + size + 局部摘要` 做分层变化检测
4. 小文件整文件入库，大文件按 CDC chunk + manifest 入库
5. 目录树和对象引用写入数据库

当前实现已经补齐第二层局部摘要：

- 第一层：`mtime + size`
- 第二层：首/中/尾窗口的 sample fingerprint
- 第三层：确认变化后再进入对象写入或 chunk 写入

### 5.2 full / incremental 快照

`backup run --mode full`

- 快照被标记为 `full`
- 用作后续增量包链的基线

`backup run --mode incremental`

- 快照被标记为 `incremental`
- 记录 `parent_snapshot_id`

`backup run --mode auto`

- 若无历史快照则生成 `full`
- 有历史快照则生成 `incremental`

注意：

- 这里的 `full/incremental` 是快照级语义
- 仓库内部仍会复用未变化对象，不会因为 full 就强制重写全部对象

## 6. 包模型

### 6.1 包文件格式

当前 `.ibk` 使用简单自描述格式：

```text
[magic][manifest_len][manifest_json][payload...]
```

其中：

- `magic`
  - 固定标识 `IBKPKG01`
- `manifest_json`
  - 包类型、快照信息、条目列表、对象索引
- `payload`
  - 从仓库内部卷复制出的对象压缩字节

对象在包内通过 `payload_offset` 定位。

### 6.2 full package

full package 包含：

- 该快照下所有有效条目
- 恢复这些条目所需的全部对象
- 若文件是大文件，则包含 file manifest 和其引用的 chunk blob

因此它可以单独异地恢复。

full package 当前支持两种导出格式：

- `ibk`
  - 系统自描述便携包
  - 可用 `ib package extract`
- `7z`
  - 通用 7z 压缩包
  - 包内包含快照文件树和 `_ibmeta/package.json`
  - 导出时依赖系统存在 `7z/7za/7zr`

### 6.3 incremental package

incremental package 包含：

- 相对父快照的差异条目
- 本次差异涉及的新对象
- 对大文件来说，是 manifest + 实际变化后被引用到的 chunk
- 父快照 ID
- full 基线 ID

它不能单独恢复，必须叠加在 full package 之上。

## 7. 恢复模型

### 7.1 仓库内恢复

命令：

- `restore snapshot`
- `restore files`

依赖：

- `repo.db`
- 仓库内部卷

用途：

- 本机长期仓库内恢复
- 适合日常备份后的恢复流程
- 原位 `restore snapshot` 时会先创建一个 `safety` 快照
- 恢复过程写入 `journal/restore-<id>.json`
- 若恢复失败，会按 journal 回滚已覆盖和已删除的文件

### 7.2 full package 解压

命令：

- `package extract --path full.ibk --target <dir>`

特点：

- 不依赖 `repo.db`
- 不依赖仓库目录
- 适合异地单包恢复

### 7.3 full + incremental 包链应用

命令：

- `package apply --base full.ibk --incremental inc1.ibk --incremental inc2.ibk --target <dir>`

流程：

1. 加载 full package 的逻辑状态
2. 依次应用 incremental delta
3. 聚合对象来源
4. 最终重建目标目录树

## 8. 当前实现状态

### 已完成

- 仓库与便携包语义拆分
- 内部卷文件改为 `segment-*.bin`
- full / incremental 快照标记
- full package 导出
- incremental package 导出
- full package 直接解压
- full + incremental 包链应用
- package 导出记录入库

### 已验证

- 旧仓库可继续打开
- 可从旧仓库导出 full package
- full package 可在新目录解压成功
- 新建仓库下可跑通：
  - full 备份
  - incremental 备份
  - full 导出
  - incremental 导出
  - 包链应用恢复

### 仍待实现

- journal 中断恢复器
- 更强的 CDC 算法（目前是轻量 rolling chunker）
- 加密
- 调度执行器
- 真实 Web 控制台

## 9. CLI 设计

当前关键命令：

- `ib repo init`
- `ib repo open`
- `ib repo verify`
- `ib source add`
- `ib source list`
- `ib source remap`
- `ib backup run --mode auto|full|incremental`
- `ib snapshot list`
- `ib snapshot show`
- `ib restore snapshot`
- `ib restore files`
- `ib package list`
- `ib package export --format ibk|7z`
- `ib package show`
- `ib package extract`
- `ib package apply`
- `ib service run`

## 10. 后续方向

### 优先级最高

- 把当前大文件路径升级为 CDC
- 给仓库内恢复增加 safety snapshot
- 引入 journal 和失败回滚

### 第二优先级

- 让 Web 控制台理解 `snapshot/package/repository` 三层模型
- 增加包校验与包链完整性校验
- 增加自动化测试

### 第三优先级

- 加密
- 调度执行器
- 打包与发布
