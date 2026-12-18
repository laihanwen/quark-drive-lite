<div align="center">

<img src="docs/assets/app-icon.png" alt="夸克网盘极简版图标" width="96" height="96" />

# 夸克网盘极简版 · Quark Drive Lite

**基于 Tauri 2 与 Rust 的轻量夸克网盘客户端，独立维护分支**<br>
聚焦原生传输、Windows 桌面可靠性、资源占用与可重复验证

[![Tauri](https://img.shields.io/badge/Tauri-2-24C8DB?style=flat-square&logo=tauri&logoColor=white)](https://v2.tauri.app/)
[![Rust](https://img.shields.io/badge/Core-Rust-orange?style=flat-square&logo=rust&logoColor=white)](Cargo.toml)
[![Platforms](https://img.shields.io/badge/Targets-Windows%20%7C%20macOS%20%7C%20Linux-0ea5e9?style=flat-square)](docs/PLATFORM_SUPPORT.md)
[![License](https://img.shields.io/badge/License-AGPL--3.0--only-2563eb?style=flat-square)](LICENSE)

[项目定位](#项目定位) · [核心能力](#核心能力) · [界面预览](#界面预览) · [构建](#从源码构建) · [架构](#架构概览) · [文档](#文档导航) · [参与贡献](CONTRIBUTING.md)

</div>

---

> [!IMPORTANT]
> 本项目是 [`xiaodianshiuwu/quark-drive-lite`](https://github.com/xiaodianshiuwu/quark-drive-lite) 的独立开发分支，不是夸克网盘官方客户端，也不代表上游项目或其预编译发行版的官方立场。
>
> 当前分支移除了 Motrix、Aria2 和原有专有传输引擎依赖：个人网盘下载由公开 Rust 代码直接执行，上传基于仓库内构建的 `libquarkpan`。本分支尚未发布签名安装包；需要现成稳定版时，请前往上游发布页并确认其许可范围。

## 项目定位

Quark Drive Lite 以系统 WebView 代替 Electron，并把文件浏览、传输调度、会话存储和桌面集成集中在一个较小的 Rust/Tauri 工程中。本分支重点解决三个问题：

- **可公开构建**：公开源码即可构建下载、上传、文件管理和桌面功能，不依赖闭源传输引擎或外部下载器。
- **传输可靠**：下载支持 Range 续传、完整 MD5、响应校验和同名文件保护；上传支持哈希预检、分片检查点与 Cookie 轮换。
- **桌面可维护**：补齐 Windows 托盘、单实例、系统关机安全退出、后台 WebView 释放、MSVC 构建和专项回归测试。

项目不提供登录绕过、设备校验绕过、付费权益绕过或额度的非授权获取。使用时应仅操作本人拥有或已获授权的账号与数据。

## 核心能力

| 模块 | 当前能力 |
|---|---|
| 文件管理 | 分页浏览、面包屑、前进后退、搜索、筛选排序、网格/列表视图、新建、重命名、移动、复制、回收站与属性检查 |
| 原生下载 | 单文件 Range 续传、ETag/大小/Content-Range 校验、服务端 MD5 校验、磁盘余量检查、重试退避、限速、任务暂停/取消/恢复 |
| 智能分片 | 默认单连接；支持 2–4 路分片和实测自动分档，受全局 16 连接、单主机 8 连接预算约束，慢分片自动冷却回退 |
| 原生上传 | 基于 `libquarkpan` 的秒传、分片上传、本地文件指纹校验、durable checkpoint、动态 Cookie 与共享 HTTP 客户端；默认顺序上传 |
| 分享导入 | 本地解析夸克分享链接与提取码，可浏览目录并保存到个人网盘；不提供绕过服务端限制的分享直下 |
| 在线预览 | 按需启用音视频、图片、文本和文档预览；视频使用系统 WebView 与本地重写的受支持 HLS 列表 |
| 云工具 | 云解压、空间占用分析、历史版本、回收站、全盘分类和常用文件夹等可选模块 |
| 桌面体验 | 跟随系统主题、键盘操作、通知中心、关闭到托盘、记住关闭选择、可选后台销毁 WebView，以及恢复目录快照 |
| Windows 加固 | 单实例激活、Explorer 托盘重建、系统注销/关机时分阶段暂停并落盘、WebView2 进程级诊断、NSIS/便携版打包脚本 |

功能入口位于侧栏 **功能管理**。新资料默认使用“极简”预设，可切换标准、高级或自定义；关闭入口会停止新增相关请求，不删除用户文件。

## 传输实现边界

- **下载**：`crates/quark-transfer/src/download.rs`，由 Rust 进程直接发起请求、写入任务自有 `.qdlpart` 文件并完成校验后无覆盖发布。
- **上传**：`crates/quark-transfer/src/upload.rs` 与 `vendor/libquarkpan/`，要求 `GPL-3.0-only` 上游源码和许可文件随分发保留。
- **调度与恢复**：`crates/quark-transfer/src/manager/` 分为 `queue`、`scan`、`task_control`、`persistence`，与网络协议实现分离。
- **默认安全值**：单文件下载默认单连接，上传默认顺序；两路上传仅保留在显式实验入口，等待专用账号的真实协议验收。
- **网络变化**：下载与上传都会在睡眠唤醒、接口或代理变化后重建客户端并重新取链/检查会话。
- **凭据**：Cookie、签名下载地址和请求头不写入任务队列、检查点、遥测或日志。

## 界面预览

> 以下截图使用合成演示数据，实际入口和样式以当前构建为准。

| 浅色工作台 | 深色工作台 |
|---|---|
| ![浅色文件工作台](docs/assets/workspace-light.png) | ![深色文件工作台](docs/assets/workspace-dark.png) |

| 按需功能与预览 | 云解压 |
|---|---|
| ![按需功能与预览](docs/assets/modules-preview.png) | ![云解压](docs/assets/cloud-archive.png) |

更多截图位于 [`docs/assets/`](docs/assets/)。

## 从源码构建

### 环境要求

- Rust stable；Windows 推荐 `x86_64-pc-windows-msvc` 工具链
- Node.js 24 或更高版本
- 对应平台的 [Tauri 2 构建依赖](https://v2.tauri.app/start/prerequisites/)
- Windows 可安装 Visual Studio Build Tools；无管理员环境可按 [`docs/DEVELOPMENT.md`](docs/DEVELOPMENT.md) 使用用户级 LLVM 与 `cargo-xwin`

### 启动开发版

```sh
git clone https://github.com/laihanwen/quark-drive-lite.git
cd quark-drive-lite
npm ci --ignore-scripts
npm start
```

### 构建与验证

```sh
npm run check                  # JavaScript/JSON 与 Rust workspace 静态检查
npm run test:rust              # Rust workspace 测试
npm test                       # 桥接、契约和无头浏览器回归
npm run verify:native          # 系统 WebView 原生冒烟
npm run verify:all             # 组合执行主要质量门禁
npm run build                  # 构建当前平台安装包
```

Windows MSVC 便携版本：

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/build-windows-msvc.ps1

# 已有 MSVC Release 二进制后生成 NSIS 安装包
node scripts/tauri.js bundle --bundles nsis --target x86_64-pc-windows-msvc --no-sign --ci
```

发布构建的具体依赖、兼容参数、签名和升级验证步骤见 [`docs/DEVELOPMENT.md`](docs/DEVELOPMENT.md) 与 [`docs/PLATFORM_SUPPORT.md`](docs/PLATFORM_SUPPORT.md)。

## 架构概览

```text
src/renderer/                无框架本地界面、虚拟列表、设置中心、传输中心与对话框
src-tauri/                   Tauri 窗口、托盘、受限 IPC、更新、系统会话与平台生命周期
crates/quark-core/           夸克接口、Cookie/会话轮换、加密资料存储与云工具
crates/quark-transfer/       队列、下载、上传、主机调度、检查点与恢复
crates/quark-agent/          授权目录、MCP/Agent 网关、计划审计与可选对话
crates/quark-app/            桌面与 Web 共用的应用服务边界
crates/quark-web/            内嵌同一界面与核心的无桌面 Linux Web 服务
vendor/libquarkpan/          带本地网络/Cookie 增强的 GPL-3.0-only 修改副本
```

公开构建包含离线 `hub.rs` 空桩，不携带私有服务器地址或运营凭据。数据库、任务 sidecar、Cookie、设备标识、签名 URL 和真实账号响应不应进入 Git、问题附件或日志。

## 验证现状

2026-12-17 本地验收记录：

| 检查 | 结果 |
|---|---|
| `cargo fmt --all -- --check` | 通过 |
| `cargo clippy --workspace --all-targets --locked -- -D warnings` | 通过 |
| Rust workspace 测试 | 255 项通过，3 项本地基准默认忽略 |
| Node/Tauri 回归 | 108/108 通过，含真实无头浏览器 DOM 场景 |
| 原生 WebView 冒烟 | 43/43 通过 |
| Windows MSVC Release | 构建成功，NSIS 安装包生成成功 |
| 许可证同步检查 | 576 个 Rust Crate、13 个 Node 包与锁文件一致 |

验证使用隔离的临时资料目录、环回模拟服务和合成文件。真实账号登录、服务端限额和两路上传协议验证仍属于发布前人工验收，不应在普通贡献或自动测试中执行。完整清单见 [`docs/TODO.md`](docs/TODO.md) 和 [`docs/WINDOWS_QA_CHECKLIST.md`](docs/WINDOWS_QA_CHECKLIST.md)。

## 当前限制

- 上游发布页的正式版与预发布包不由本分支制作，不能假定其包含这里的原生后端、Windows 生命周期和界面修复。
- 本分支尚未配置受信任的 Windows Authenticode 证书或公开签名 Release；本地自签名产物只适合测试。
- 两路上传、真实账号长会话、服务端限速和多平台安装包仍需在发布前逐项验证。
- Ubuntu、macOS 目标与 CI 配置存在，但本轮未替代各平台实机验收；Windows GNU 测试链接器仍可能打印 Tauri 资源清单提示，MSVC Release 不出现该问题。

## 文档导航

- [产品定义](docs/PRODUCT.md)：当前能力、状态和明确不做的事项
- [平台支持](docs/PLATFORM_SUPPORT.md)：Windows、macOS、Linux 与无桌面 Web
- [开发说明](docs/DEVELOPMENT.md)：环境、模块、测试、MSVC 和发布流程
- [Tauri 与 Rust 架构](docs/TAURI_ARCHITECTURE.md)
- [下载后端](docs/DOWNLOAD_BACKEND.md) · [上传后端](docs/UPLOAD_BACKEND.md)
- [IPC 契约](docs/IPC_CONTRACT.md) · [Windows QA 清单](docs/WINDOWS_QA_CHECKLIST.md)
- [优化与验收记录](docs/TODO.md) · [性能基准](docs/DOWNLOAD_BENCHMARKS.md)
- [完整更新日志](CHANGELOG.md) · [历史更新日志](docs/CHANGELOG.md)
- [授权边界](LICENSING.md) · [第三方许可证](THIRD_PARTY_LICENSES.md)
- [贡献指南](CONTRIBUTING.md) · [贡献者许可协议](CLA.md)

## 参与贡献

Bug 修复、Windows/macOS/Linux 兼容、测试、文档和性能改进都欢迎提交。开始前请阅读 [`CONTRIBUTING.md`](CONTRIBUTING.md)，并确保提交中不含 Cookie、Token、签名链接、个人资料目录或真实账号响应。

本仓库修改了 `vendor/libquarkpan/` 下的 GPL-3.0-only 代码。提交相关改动时需同步保留版权、源码和许可证，不将第三方代码改写为项目专有代码。

## 许可与致谢

- 本项目自有代码采用 [`AGPL-3.0-only`](LICENSE)。
- `vendor/libquarkpan/` 源于 `GPL-3.0-only` 的上游项目，完整修改源码与许可证随仓库保留。
- 其它依赖遵循各自许可证，清单由 [`THIRD_PARTY_LICENSES.md`](THIRD_PARTY_LICENSES.md) 记录。
- 上游项目与历史授权说明见 [`LICENSING.md`](LICENSING.md)。

本项目是独立的第三方客户端，与夸克官方无隶属、合作或背书关系。项目文档结构参考了 LocalSend、Spacedrive、RustDesk 与 Clash Verge Rev 等成熟开源桌面项目的常见组织方式，但文案、结构与技术实现均按本项目实际情况独立编写。
