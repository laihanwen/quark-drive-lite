# 开发说明

本仓库是 Quark Drive Lite 的 Tauri 2 + Rust 独立开发分支。目标是让公开源码可独立构建、测试和审计，不依赖外部下载器或闭源传输引擎。

## 快速开始

需要：

- Rust stable
- Node.js 24 或更高版本
- 当前平台的 [Tauri 2 构建依赖](https://v2.tauri.app/start/prerequisites/)

```sh
npm ci --ignore-scripts
npm start
```

`npm start` 使用内置静态资源启动 Tauri，不启动额外 Web 开发服务器。`package-lock.json` 与 `Cargo.lock` 必须保留。

## 工作区结构

| 路径 | 责任 |
|---|---|
| `crates/quark-core` | API、账号会话、Cookie 轮换、加密资料、文件与云工具；公开构建使用离线 `hub.rs` 空桩 |
| `crates/quark-transfer` | 下载、上传、主机调度、任务队列、扫描、任务控制与持久化 |
| `crates/quark-agent` | 目录授权、MCP/Agent 网关、计划、审计与内置对话 |
| `crates/quark-app` | 桌面与 Web 共用的应用服务与功能生命周期 |
| `crates/quark-web` | 内嵌渲染资源的回环 Web 服务 |
| `src-tauri` | Tauri 窗口、托盘、IPC、更新、系统会话和平台适配 |
| `src/renderer` | 无框架界面、虚拟列表、设置中心、传输中心、对话框和功能模块 |
| `vendor/libquarkpan` | `GPL-3.0-only` 修改副本，保留完整源码与许可证 |

`quark-core` 与 `quark-transfer` 不依赖 Tauri。平台目录设置、文件选择和窗口生命周期留在桌面壳；协议定义不依赖 UI。

## 常用命令

```sh
npm run check                  # JS/JSON 检查 + Rust workspace check
npm run test:rust              # Rust workspace 全量测试
npm test                       # 桥接、契约与无头浏览器 DOM 回归
npm run verify:native          # 原生 WebView 冒烟
npm run verify:all             # 组合执行主要门禁
npm run build                  # 构建当前平台包
node scripts/check.js          # 单独运行 JS 语法、配置与许可证检查
```

Rust 质量检查：

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```

`scripts/build-env.js` 默认把构建缓存放在用户缓存目录，可通过 `CARGO_TARGET_DIR` 覆盖。不要把本机缓存路径写入提交。

## Windows MSVC 构建

显式选择 `x86_64-pc-windows-msvc` 工具链后运行：

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/build-windows-msvc.ps1
```

Windows 构建脚本会从 `scripts/build-env.js` 解析同一个 `CARGO_TARGET_DIR`，并显式传入
`x86_64-pc-windows-msvc`。因此既不放宽默认目标目录，也不依赖主机上 Cargo 是否自动省略
target 子目录；二进制与 bundle 都位于
`<CARGO_TARGET_DIR>/x86_64-pc-windows-msvc/release/`。后续生成 NSIS 时仍使用同一份
`scripts/build-env.js` 目标目录和显式 target。

脚本优先使用 Visual Studio Build Tools；没有管理员级安装时，可使用用户级 LLVM 与 `cargo-xwin`：

```powershell
cargo install cargo-xwin --locked
[Environment]::SetEnvironmentVariable('XWIN_CACHE_DIR', 'E:\rust\cache\cargo-xwin', 'User')
```

把 LLVM 的 `bin` 加入用户 `PATH`，然后执行一次：

```powershell
cargo xwin build --cross-compiler clang --target x86_64-pc-windows-msvc
```

这一步把微软 CRT/SDK 下载到用户缓存。后续构建由脚本自动定位 `clang-cl`、`lld-link`、`llvm-ar`、`llvm-rc` 和 sysroot，并通过 `scripts/llvm-rc-utf8.cmd` 以 UTF-8 编译包含中文产品名的资源。工具链版本和路径写入 `.work/windows-msvc-toolchain.json`。

没有签名证书时可以采用本地验证构建：

```powershell
node scripts/tauri.js bundle --bundles nsis --target x86_64-pc-windows-msvc --no-sign --ci
```

日志出现 `__TAURI_BUNDLE_TYPE` 警告不影响项目自有的安装器升级流程；本项目没有使用 `tauri-plugin-updater`。正式发布若改用官方 updater 插件，必须在同一流程中消除该警告并验证替换。

## 传输模块边界

### 下载

- HTTP 客户端、Range、响应校验、续传扫描、MD5、限速与发布在 `download.rs`。
- 主机 Range 能力、吞吐样本、1/2/4 路分档和冷却在 `host_scheduler.rs`。
- 下载临时文件由任务 ID 确定性命名，不把 checkpoint 路径当作任意删除目标。

### 上传

- `upload.rs` 在 `TransferManager` 与 `vendor/libquarkpan` 之间适配任务状态。
- 本地文件大小、修改时间与文件系统身份绑定上传 checkpoint。
- 每个请求从 Core 获取最新 Cookie；网络变化后替换共享客户端。
- 默认顺序上传；`QDL_UPLOAD_PART_CONCURRENCY=2` 是开发期实验开关，不应在普通 CI 中启用真实账号。

### 管理器

`crates/quark-transfer/src/manager/`：

- `queue.rs`：任务结构、快照、更新、持久化和配额队列控制；
- `scan.rs`：本地文件夹递归扫描与云端目录树准备；
- `task_control.rs`：暂停、取消、恢复、批处理和 worker 等待；
- `persistence.rs`：原子 JSON、checkpoint sidecar、顺序号与后台刷盘。

新增传输能力时优先作为独立模块或适配器加入，不要把协议、平台 I/O 和 UI 状态重新塞回单一入口文件。

## 前端模块

`src/renderer/app.js` 负责主文件工作台、导航、账号状态与事件协调。以下职责已拆为本地工厂模块：

- `dialog-components.js`：遮罩栈、焦点锁定、确认框、输入框、目录选择与右键菜单；
- `transfer-center.js`：传输列表、分批刷新、筛选、选择与任务操作；
- `settings-center.js`：设置分类、懒挂载、搜索、关闭策略与设置保存；
- `snapshot-store.js`：受限目录元数据和后台恢复快照；
- `virtual-list.js`：虚拟滚动范围计算；
- `feature-*.js`：预览、分享、云解压、作者能力和 AI 等按需模块。

新增前端代码不得直接访问 `window.qk`，不得把云端字段写入 `innerHTML`。桌面和 `quark-web` 都必须能提供新增加载的静态文件。

## 桌面生命周期不变量

- 第二次启动只能激活现有实例，不能创建第二套队列或 WebView 环境。
- 用户关闭、最小化到托盘、系统注销和系统关机必须走不同路径。
- 系统会话结束时不得显示确认框；协调器在有限时间内暂停并写检查点。
- 后台释放 WebView 后，Rust 的账号、队列、下载和上传继续运行。
- 托盘恢复只创建一个主 Renderer；创建失败要回退为可见窗口或安全退出。
- 释放与恢复诊断只保存聚合进程、内存和耗时，不保存命令行、路径或标题。

## 测试策略

### 单元与契约测试

- 不访问真实网盘或账号；
- 使用合成文件、临时目录、环回 HTTP 服务、假时钟和可控网络；
- 建立数据模型、请求/响应解析或调度策略时，先补 fixture 和测试；
- 下载、上传、取消和重启必须经过真实 worker 状态机，不直接注入完成态。

### 浏览器与原生测试

- `test/renderer-harness.js` 在 Node 中执行真实渲染脚本与受控 DOM；
- `test/tauri-renderer.test.js` 启动隔离的无头 Chrome 资料目录；
- `scripts/native-smoke.js` 启动隐藏的真实 Tauri WebView；
- 它们不能读取用户日常浏览器或应用资料。

### 本地基准

性能门槛使用固定输入、合成文件和本地服务。可运行：

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/bench-download.ps1 -MiB 16 -Repeat 1
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/bench-queue-persistence.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/bench-resume-verification.ps1 -MiB 4096
```

公网瞬时速度不能作为 CI 通过条件。

## 真实账号测试政策

默认测试禁止连接真实账号。单独命名的 live test 必须满足：

1. 由显式 opt-in 环境变量开启；
2. 只读取专用测试账号或未跟踪凭据文件；
3. 只操作专用目录中的合成文件；
4. 输出脱敏请求/响应摘要；
5. 不得覆盖普通单元测试或 CI 的默认执行。

两路上传、服务端限额、真实登录和长会话恢复只能在这类测试或发布前人工验收中执行。当前验证状态见 [`TODO.md`](TODO.md)。

## 发布工程

本 fork 尚无签名发布通道。准备正式发布前：

1. 在对应的 Windows/macOS/Linux 原生系统完成构建和冒烟；
2. 运行完整 `verify:all`、Clippy 和真实账号专项验收；
3. 生成 EXE、安装包、便携包和更新包 SHA-256 清单；
4. 使用受信任证书签名并验证时间戳；
5. 覆盖旧版升级、失败回滚、资料迁移和卸载残留；
6. 确认发布说明、许可证清单和第三方源码义务一致。

发布脚本：

- `scripts/build-windows-msvc.ps1`：MSVC Release；
- `scripts/verify-windows-session-lifecycle.ps1`：系统会话结束协调；
- `scripts/verify-windows-single-instance.ps1`：单实例激活；
- `scripts/verify-windows-upgrade.ps1`：升级与回滚；
- `scripts/sign-windows-artifacts.ps1`：Authenticode；
- `scripts/generate-windows-manifest.ps1`：SHA-256 与签名清单。

上游历史 release workflow 与私有 Hub 覆盖层不属于本 fork 的公开运行依赖；不要从本仓库文档推断上游资产已被本分支重新验证。

## 文档同步

改变以下内容时应同步更新相关文档：

| 变化 | 文档 |
|---|---|
| 用户可见能力或限制 | `README.md`、`docs/PRODUCT.md` |
| 平台支持或打包方式 | `docs/PLATFORM_SUPPORT.md`、`docs/DEVELOPMENT.md` |
| 下载/上传协议 | `docs/DOWNLOAD_BACKEND.md`、`docs/UPLOAD_BACKEND.md` |
| IPC 命令或事件 | `docs/IPC_CONTRACT.md` |
| 模块边界或安全假设 | `docs/TAURI_ARCHITECTURE.md`、`docs/decisions/` |
| 依赖、许可证或 vendoring | `LICENSING.md`、`THIRD_PARTY_LICENSES.md` |
