# 平台支持与发布状态

本项目使用 Tauri 2 和系统 WebView。代码中的目标平台、CI 配置和一次构建成功必须分开记录；存在 target 不代表该平台已经发布或完成实机验收。

## 当前状态

| 平台 | 目标产物 | 本轮可确认状态 |
|---|---|---|
| Windows 10/11 x64 | NSIS 安装包、便携 EXE | 2026-12-17 使用 Rust 1.100.1 `x86_64-pc-windows-msvc`、LLVM 23.1.7 与 `cargo-xwin` 完成 Release 构建并生成 NSIS；原生 WebView 冒烟通过 |
| macOS 11+ Apple Silicon | `.app` / 分发包 | 代码和 Tauri target 存在；本轮未据此声明新的实机发布验收 |
| macOS 11+ Intel | `.app` / 分发包 | 代码和 Tauri target 存在；本轮未据此声明新的实机发布验收 |
| Linux x64 桌面 | DEB、AppImage | GTK/WebKitGTK 目标存在；发布前需在 Ubuntu 22.04/24.04 重新构建和运行验收 |
| Linux x64 无桌面 | `quark-web` | 同一 Rust Core、渲染资源和回环服务；本轮已补齐设置/传输/对话框等静态资源路由与 Rust 测试 |
| Windows ARM64 | 未提供 | 未验证，不在当前支持声明内 |

具体 CI 结果应以当前 Pull Request 和每次 Release workflow 的实际记录为准。本 fork 目前没有签名公开 Release；上游页面的安装包不属于本 fork 的构建产物。

## Windows

### 运行要求

- Windows 10 或 Windows 11 x64
- Microsoft Edge WebView2 Runtime
- 安装包使用 NSIS current-user 模式，不需要机器级安装权限
- 构建脚本兼容 Windows PowerShell 5.1 和 PowerShell 7

### MSVC 构建

脚本优先查找 Visual Studio C++ Build Tools 和 Windows SDK。没有管理员安装时，也可使用用户级 LLVM 与 `cargo-xwin`，具体步骤见 [`DEVELOPMENT.md`](DEVELOPMENT.md#windows-msvc-构建)。

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/build-windows-msvc.ps1
node scripts/tauri.js bundle --bundles nsis --target x86_64-pc-windows-msvc --no-sign --ci
```

第一条命令生成 MSVC Release EXE 并记录工具链；第二条命令复用已构建二进制生成 NSIS。安装包未配置受信任证书时，SmartScreen 可能显示未知发布者。

两条命令共同使用 `scripts/build-env.js` 解析的 `CARGO_TARGET_DIR`，并显式指定
`x86_64-pc-windows-msvc`；Release 二进制、NSIS 和交叉编译产物都位于该目录下的
`x86_64-pc-windows-msvc/release/`，避免 Windows 原生构建与 cargo-xwin 构建各自落到不同位置。

### Windows 专项验收

- 真实 Windows 会话中的托盘单击、双击、右键、最小化和恢复；
- 系统注销、关机与重启时在限定时间内暂停并写检查点；
- 主 WebView 释放后本应用 WebView2 进程为 0，托盘恢复只创建一个主 Renderer；
- 第二次启动激活已有窗口，或从托盘重建已释放的主窗口；
- 文件被占用、只读目录、长路径、保留文件名、同名碰撞和磁盘空间不足；
- NSIS 当前用户安装、升级、回滚、卸载与资料目录迁移。

自动脚本只覆盖可由隔离环境驱动的部分；完整清单见 [`WINDOWS_QA_CHECKLIST.md`](WINDOWS_QA_CHECKLIST.md)。

## macOS

macOS 使用系统 WKWebView、Unix socket Agent 网关与本机文件选择器。代码保留 Apple Silicon 和 Intel 两个 `x86_64`/`arm64` 目标以及最小系统版本配置，但这些配置不能替代在对应架构上的原生构建、启动、对话框和更新验收。

当前分支没有可信 Developer ID 签名与 Apple 公证配置。若开发者自行构建未签名产物，不应把它描述为上游官方发行版。

## Linux 桌面

Linux 桌面目标使用 GTK 3 与 WebKitGTK 4.1。Ubuntu 22.04 是兼容性基线，发布前应在 Ubuntu 22.04 与 24.04 的 X11 和兼容 Wayland 环境验证。

- DEB 由 APT 安装；
- AppImage 需要 FUSE 2，无法使用 FUSE 时可加 `--appimage-extract-and-run`；
- 图形兼容问题可排查 `--linux-software-rendering` 参数；
- 存在 X11/XWayland 时可使用 `--linux-x11`；
- 文件、目录与归档对话框由平台原生能力提供，文件管理器选中行为遵循 `org.freedesktop.FileManager1`。

## Linux 无桌面 Web 服务

`quark-web` 将同一套 Core、传输层和渲染资源编译进单一 Rust 二进制，不依赖 Node.js 运行时，也不需要 X11、Wayland、GTK 或 WebKitGTK。

```sh
cargo build --locked --release -p quark-web
./target/release/quark-web
```

默认行为：

- 仅监听 `127.0.0.1:8787`，可用 `QDL_WEB_PORT` 修改端口；
- 使用独立 Web 资料目录，也可通过 `QK_PROFILE_DIR` 指定绝对路径；
- 首次启动生成访问密钥，浏览器输入密钥后访问；
- 远程使用通过 SSH 端口转发，不直接监听公网；
- 上传文件由浏览器选择或拖拽，下载完成后可再由浏览器保存到本机。

Web 访问密钥只保护本机回环服务，不等于浏览器文件系统授权。不要将服务端口直接暴露到不可信网络，也不要让其他用户或不受信客户端共用同一登录资料目录。

## 自动化验证命令

```sh
npm run check
npm run test:rust
npm test
npm run verify:native
```

`npm test` 在可用时启动隔离的无头 Chrome；没有浏览器时会明确跳过浏览器套件。`verify:native` 使用临时资料目录与隐藏窗口，验证真实 Tauri IPC，不读取日常账号数据。

## 平台问题报告

提交兼容性问题时请包含：

- 操作系统版本、CPU 架构和 WebView/WebKit 版本；
- 使用的构建提交或产物 SHA-256；
- 能否稳定复现及最小操作步骤；
- 已脱敏的日志片段和截图。

不要附上 Cookie、Token、签名下载 URL、真实账号信息、私密文件名或未脱敏的资料目录路径。
