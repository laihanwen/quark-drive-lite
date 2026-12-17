# 参与贡献

欢迎修复 Bug、补充测试、改进 Windows/macOS/Linux 兼容、提升可访问性，或完善文档和打包流程。

## 开始之前

先确认问题属于当前代码：

1. 阅读 [`README.md`](README.md) 与 [`docs/PRODUCT.md`](docs/PRODUCT.md)，避免依据旧版快传或外部下载器文档判断现状。
2. 搜索现有 Issues 和 Pull Requests。
3. 复现问题时使用隔离资料目录与合成文件，不要提交 Cookie、Token、真实账号响应、设备标识或签名下载链接。
4. 提交日志前删除本机路径、用户名和账号信息。

安全边界见 [`docs/TAURI_ARCHITECTURE.md`](docs/TAURI_ARCHITECTURE.md) 与 [`LICENSING.md`](LICENSING.md)。

## 开发环境

需要：

- Rust stable
- Node.js 24+
- 当前平台的 [Tauri 2 构建依赖](https://v2.tauri.app/start/prerequisites/)

```sh
npm ci --ignore-scripts
npm start
```

Windows MSVC 工具链和用户级 `cargo-xwin` 的配置方法见 [`docs/DEVELOPMENT.md`](docs/DEVELOPMENT.md#windows-msvc-构建)。

## 修改原则

### 传输与网络

- 每个网络操作必须有超时、取消、有限重试和可脱敏追踪。
- 线程调度、随机数、时钟、存储和网络客户端应便于注入或确定性测试。
- 下载与上传的测试必须使用环回服务、合成文件或独立 mock。
- 不得在默认测试、示例或提交中联系真实账号或真实网盘服务。
- 不得添加认证、设备校验、限速、权益或签名控制的绕过。

### 桌面与平台

- 仓库脚本需兼容 Windows PowerShell 5.1 与 PowerShell 7。
- 涉及路径、文件锁、托盘、对话框或系统调用的改动，应在对应平台验证。
- `unsafe` 必须有明确 ADR、局部安全说明和测试。
- 背景任务退出、系统关机、换号和网络切换不得产生悬挂任务或跨账号写入。

### 前端与可访问性

- 保持 `textContent`/DOM 节点渲染，不把云端文件名或远程字段拼入 `innerHTML`。
- 新交互需要键盘路径、可读标签、可见焦点、加载/错误/空状态。
- 动画遵守 `prefers-reduced-motion`；不能让动画结束事件决定状态正确性。
- 设置、传输和对话框模块保持依赖注入边界，避免重新集中到单一 `app.js`。

### 依赖与许可

- 新增 Rust 或 Node 依赖前先核对与 `AGPL-3.0-only` 及 `GPL-3.0-only` 的兼容性。
- 更新依赖后运行许可证同步检查并提交锁文件。
- 修改 `vendor/libquarkpan/` 时必须保留上游许可证、版权声明和完整对应源码。
- 不得复制上游或原客户端的专有代码、密钥、证书、图标、字体或品牌资产。

## 本地检查

提交 Pull Request 前至少运行：

```sh
npm run check
npm run test:rust
npm test
node scripts/check.js
```

桌面相关修改运行：

```sh
npm run verify:native
```

完整门禁：

```sh
npm run verify:all
cargo clippy --workspace --all-targets --locked -- -D warnings
```

Windows Release 改动运行：

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/build-windows-msvc.ps1
```

真实账号验收不属于默认贡献流程，只能在明确 opt-in、专用账号、合成文件和脱敏日志条件下单独执行。

## Pull Request 要求

PR 描述应包含：

- 改变的行为与影响范围；
- 主要实现方式及权衡；
- 已运行的命令和结果；
- 未验证的平台、真实账号或发布门禁；
- 安全、许可或数据迁移影响。

请保持一个 PR 解决一组相关问题。纯重构不要顺带改变无关 UI 行为；协议变更应先更新文档和 fixtures。

## 提交信息

推荐使用清晰的动词开头，例如：

```text
feat: add resumable native upload checkpoints
fix: prevent stale workers from writing after account switch
docs: clarify public and upstream licensing boundaries
```

## 许可与 CLA

项目自有代码采用 `AGPL-3.0-only`，第三方依赖保留各自许可证。向本仓库或上游提交贡献前，请阅读 [`CLA.md`](CLA.md) 与 [`LICENSING.md`](LICENSING.md)。CLA 用于保留将贡献纳入上游官方发行流程所需的授权；不希望授予额外发行许可时，可以依据 AGPL-3.0-only 独立维护自己的 Fork。

请勿在贡献中附带无法说明来源或许可的代码和素材。

## 沟通渠道

- GitHub Issues：报告可复现问题、兼容性结果和功能建议
- Pull Requests：讨论实现、测试和迁移细节

报告问题时不要附上账号 Cookie、私密文件内容、签名下载链接、真实用户目录或未脱敏日志。
