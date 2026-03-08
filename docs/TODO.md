# incrementalBackup TODO / Progress

最后核对时间：基于当前代码、CLI smoke test、package smoke test。

## 已完成

### 基础骨架
- [x] Rust workspace
- [x] `ib` CLI 主程序
- [x] 仓库级 `.gitignore`
- [x] 基础 HTTP API

### 仓库层
- [x] `repo init`
- [x] `repo open`
- [x] `repo verify`
- [x] `repo.db` schema
- [x] `volumes/`
- [x] `manifests/`
- [x] `journal/`
- [x] `packages/`

### 源目录层
- [x] `source add`
- [x] `source list`
- [x] `source remap`
- [x] 源目录与仓库目录解耦
- [x] 防止递归自备份

### 快照层
- [x] `backup run --mode auto|full|incremental`
- [x] `snapshot list`
- [x] `snapshot show`
- [x] `snapshots.kind`
- [x] `parent_snapshot_id`
- [x] 仓库内整快照恢复
- [x] 仓库内单文件恢复

### 包层
- [x] 新增 `package` 模块
- [x] `.ibk` 重新定义为“便携快照包”
- [x] full package 导出
- [x] incremental package 导出
- [x] full package 的 `7z` 导出选项
- [x] `package list`
- [x] `package show`
- [x] `package verify`
- [x] `package extract`
- [x] `package apply`
- [x] 导出记录写入 `packages` 表
- [x] package 输入路径规范化
- [x] `--output` 支持目录路径并自动生成默认文件名

### 语义重构
- [x] 内部卷与外部 `.ibk` 彻底拆开
- [x] 内部卷文件名改为 `segment-*.bin`
- [x] README 已改为 `repository / snapshot / package` 三层模型
- [x] 架构文档已同步

## 已验证

- [x] 旧仓库可打开并自动补齐新 schema / 新目录
- [x] 从旧仓库导出 full package 成功
- [x] full package 可直接解压到新目录
- [x] 新临时仓库可跑通：
  - [x] full 备份
  - [x] incremental 备份
  - [x] full package 导出
  - [x] incremental package 导出
  - [x] `package apply` 包链恢复

## 当前已知问题

- [ ] `cargo test` 能过，但仍然是 `0 tests`
- [ ] Web 控制台还是 placeholder
- [ ] 调度只有表和 CLI，没有执行器
- [ ] 加密仍未实现
- [ ] 恢复 journal 已写入仓库，但还没有“启动时自动发现并继续/回滚未完成恢复”的恢复器
- [ ] CDC 目前是自实现的轻量 rolling chunker，还不是 FastCDC 级别
- [ ] `restore files` 走的是安全覆盖，但没有为单文件恢复额外生成 safety snapshot

## 下一优先级

### P0.0 可用性收尾
- [x] `.ib_state.json` 指向已不存在仓库时自动清理失效路径
- [x] `cargo run` 场景下相对 package 路径可正常校验
- [x] 统一 source / restore / package / repo 的输入路径回显格式
- [x] 将 `.ib_state.json` 从当前工作目录迁移到稳定用户目录
- [x] `GET /api/repo` 读取本地状态文件并回显当前打开仓库

### P0.1 性能和正确性
- [x] 用局部摘要补齐第二层变化检测
- [x] 引入 CDC 分块
- [x] 大文件流式分块与流式压缩
- [x] 增量包只携带真正变化的 chunk，而不是整文件对象
- [x] 给 `verify` 增加 package / manifest / object 交叉校验

### P0.2 恢复安全
- [x] pre-restore safety snapshot
- [x] restore journal
- [x] restore 失败回滚
- [x] 权限、时间戳恢复

### P1 Package 体验
- [ ] 包链一致性检查
- [ ] 可选输出分卷 package
- [ ] full package 合成导出优化
- [ ] 将 package metadata 也写成可读 manifest 文件
- [ ] 如果要长期支持 7z，考虑内置 7z writer 或更稳定的外部依赖探测策略

### P1 API 对齐
- [x] `POST /api/repo/verify`
- [x] `POST /api/sources/:id/remap`
- [x] `GET /api/snapshots/:id`
- [x] `POST /api/restores/files`
- [ ] `GET /api/jobs`
- [x] `POST /api/packages/apply`
- [x] `POST /api/packages/verify`

### P1 Web
- [ ] 真实 React/Vite 控制台
- [ ] Dashboard
- [ ] Sources
- [ ] Snapshots
- [ ] Restore Center
- [ ] Packages 视图

### P1 Scheduling And Encryption
- [ ] scheduler loop
- [ ] cron 解析
- [ ] 加密仓库初始化
- [ ] unlock 真实逻辑
- [ ] 对象/manifest 加密

## 需要修正的语义

已经修正：

- [x] `.ibk` 不再指仓库内部卷
- [x] `.ibk` 现在只指 portable package

还需继续收敛：

- [ ] `Snapshot kind` 和 `Package type` 在 UI/API 上继续显式区分
- [ ] README 中继续补“何时用 restore，何时用 package extract/apply”

## 新发现的问题

- [ ] `7z` 依赖外部可执行文件，Windows 下还没做常见安装路径自动探测
- [ ] `package verify` 对 `.7z` 目前只能委托 `7z t`，还不能读取 `_ibmeta/package.json` 做语义级校验
- [ ] `safety` 快照目前会参与“最近完成快照”查询，后续可以再细化调度和比较策略

## Definition Of Done for 当前阶段

- [x] 仓库内备份和恢复可用
- [x] full package 可异地直接解压
- [x] incremental package 可叠加到 full package
- [x] 仓库内部卷和外部便携包语义已分离
- [x] 大文件增量已进入 chunk + stream 主路径
- [ ] Web 和调度仍未完成
