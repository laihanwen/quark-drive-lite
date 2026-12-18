# Tauri 2 + Rust 架构

Quark Drive Lite 使用系统 WebView 和 Rust 原生进程，不包含 Electron、Node 运行时侧车或常驻外部下载器。

## 分层

| 层 | 路径 | 责任 |
|---|---|---|
| 渲染层 | `src/renderer` | DOM、虚拟列表、交互、预览、设置/传输/对话框模块与 `window.QKAPI` 调用方 |
| 桌面壳 | `src-tauri` | 窗口、托盘、系统对话框、单实例、受限 IPC、更新、系统会话和平台生命周期 |
| 应用服务 | `crates/quark-app` | 桌面与 Web 共用的功能生命周期、配置与运行状态 |
| 网盘核心 | `crates/quark-core` | API、会话、Cookie 轮换、加密存储、文件、分享、云工具与预览授权 |
| 传输核心 | `crates/quark-transfer` | 任务队列、下载、上传、主机调度、检查点与恢复 |
| Agent | `crates/quark-agent` | 目录策略、工具、计划、审计、本机 MCP 网关和可选对话 |
| Web 运行端 | `crates/quark-web` | 静态资源服务、回环 RPC、访问密钥及跨启动清理 |

`quark-core`、`quark-transfer` 和 `quark-agent` 不依赖 Tauri。用户界面只调用经过白名单登记的桥接方法，不直接取得 Cookie 或访问网络。

## 传输数据流

### 下载

1. 渲染层提交文件 ID、目标目录和公开文件信息。
2. `TransferManager` 验证账号代次、入队条件与本地容量。
3. Core 为当前账号取得签名下载地址和匹配的请求头快照。
4. `download.rs` 创建任务自有的 `.qdlpart` 文件，按 Range 续传并按需分片。
5. 写入完成后验证大小、响应边界、校验器和服务端 MD5。
6. 以不覆盖现有文件的方式发布；发生冲突时生成安全的新编号。

签名地址、Cookie 与临时请求头只保存在内存中。下载器不通过外部进程、回环控制端口或 Node 完成传输。

### 上传

1. `scan.rs` 枚举源文件并准备云端目录。
2. `upload.rs` 计算哈希、调用预检，并在恢复前核对本地文件指纹。
3. `vendor/libquarkpan` 完成秒传或分片 PUT；每个请求从 Core 获取最新 Cookie。
4. 上传适配器只在连续分片完成后把 ETag 写入任务检查点。
5. 网络或代理变化后替换共享客户端，并在后续请求中重新检查会话。

默认上传并发为 1。两路分片只通过显式开发设置开启，其真实账号验收是发布门槛。

### 调度与持久化

`crates/quark-transfer/src/manager/` 将职责分开：

- `queue.rs`：任务模型、快照、增量更新、入队和配额暂停；
- `scan.rs`：本地源扫描与云端目录确保；
- `task_control.rs`：暂停、取消、恢复、批处理与 worker 收敛；
- `persistence.rs`：原子 JSON、checkpoint sidecar、顺序号与后台刷盘。

队列使用有界内存与原子替换文件，`TransferManager` 只保存明确的任务状态和恢复所需元数据。默认不自动续跑重启前正在进行的任务。

## IPC 边界

- `qk_call` 只对受信任主窗口开放。
- 悬浮窗仅能调用只读或窗口置顶等最小方法。
- 远程登录窗口没有本地系统命令、文件或传输权限。
- 预览资源通过本地受控协议或 Web 同源路由提供，并按模块、账号与会话代次签发短期票据。
- Web 运行端使用访问密钥、同源校验和请求源校验，服务只绑定回环地址。

IPC 命令和事件字段以 [`IPC_CONTRACT.md`](IPC_CONTRACT.md) 为准。

## 加密与隐私

- Cookie、会话、设置、Agent 配置和对话密钥使用本机密钥加密；资料目录与密钥分离于浏览器页面。
- 同目录密钥不能防御拥有相同文件权限的本地进程，因此资料目录本身也必须限制访问。
- 公开构建的 `hub.rs` 是离线空桩。任何可选在线集成都必须由单独发布流程明确注入，并拥有独立许可与隐私说明。
- 日志、错误和遥测不得包含 Cookie、Token、签名 URL、文件内容、真实路径或账号标识。

## 桌面生命周期

### 关闭与托盘

点击关闭按钮后，桌面壳按 `closeAction` 执行“询问 / 退出 / 保留托盘”。确认框支持焦点锁定、Esc、取消和记住选择。

可选后台释放会在宽限期后保存受限界面快照、销毁悬浮窗与主 WebView，只保留 Rust 进程。托盘恢复时通过统一窗口创建路径重建主窗口；重建失败会清除 released 状态并回退。

### 系统会话结束

Windows 使用 `WM_QUERYENDSESSION` / `WM_ENDSESSION` 子类钩子区分注销、关机和重启：

- 不显示用户确认框；
- 限制暂停与 checkpoint 落盘总时间；
- 协调器只执行一次；
- 被取消的关闭恢复普通语义。

相关决定见 [`decisions/0002-windows-session-shutdown.md`](decisions/0002-windows-session-shutdown.md)。

### 单实例与 Explorer 重启

官方单实例插件负责激活已有实例。`tray-icon 0.25.1` 处理 `TaskbarCreated`，Explorer 重启后重新注册托盘。资料目录锁仍是多进程写入的最后保护。

## WebView 内存

- 目录缓存同时限制目录数与文件条数，大目录不占满缓存预算；
- 低频设置和反馈内容按需挂载；
- 关闭视频预览时销毁 HLS 与媒体节点；
- 隐藏窗口暂停纯界面轮询和统计；
- 启用后台释放后，Rust 的账号、下载、上传和持久化继续工作；
- 诊断只记录本应用进程数、工作集、私有提交、释放/恢复耗时和失败次数。

不采用 `--single-process`、默认关闭 GPU 或强制清空工作集。相关实现和回归入口见 [`WINDOWS_QA_CHECKLIST.md`](WINDOWS_QA_CHECKLIST.md) 与 [`TODO.md`](TODO.md)。

## Web 运行端

`quark-web` 编译同一套 Rust 核心和静态渲染资源。它不需要桌面 WebView，默认只监听回环地址，并在首次启动生成访问密钥。远程访问应使用 SSH 转发。

Web 访问密钥提供本机服务访问控制，不是浏览器文件系统授权。服务端在目标线程中执行文件 I/O，因此部署者仍需限制可信用户、资料目录权限和网络暴露范围。

## 参考文档

- [`PRODUCT.md`](PRODUCT.md)
- [`DOWNLOAD_BACKEND.md`](DOWNLOAD_BACKEND.md)
- [`UPLOAD_BACKEND.md`](UPLOAD_BACKEND.md)
- [`IPC_CONTRACT.md`](IPC_CONTRACT.md)
- [`DEVELOPMENT.md`](DEVELOPMENT.md)
