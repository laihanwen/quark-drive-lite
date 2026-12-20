# 许可与来源说明

Copyright © 2026 xiaodianshiuwu 及项目贡献者

Quark Drive Lite 的公开源码采用 **`AGPL-3.0-only`**。本仓库是基于 [`xiaodianshiuwu/quark-drive-lite`](https://github.com/xiaodianshiuwu/quark-drive-lite) 的独立开发分支；上游历史授权、本分支新增代码和第三方依赖需要分别看待。

本文件是便于理解的汇总说明，不替代根目录 [`LICENSE`](LICENSE)、第三方许可证原文或贡献者许可协议。

## 当前分支包含什么

| 内容 | 来源 | 适用许可 |
|---|---|---|
| 本项目自有源码 | `src/`、`src-tauri/`、`crates/`、`scripts/`、测试与文档 | `AGPL-3.0-only` |
| 修改后的 `libquarkpan` | `vendor/libquarkpan/`，基于上游 `0.4.0` 并增加共享客户端与 Cookie 提供器 | `GPL-3.0-only`，保留上游 `LICENSE` |
| Rust 与 Node 依赖 | 锁文件列出的第三方 Crate 和开发期包 | 各依赖原始许可证 |
| 上游发布流程中的可选 Hub 覆盖层 | 不在本分支公开源码中 | 由对应上游发布方单独说明 |

本分支已经删除外部下载器桥接和旧专有传输引擎：

- 个人网盘下载位于 `crates/quark-transfer/src/download.rs`；
- 上传适配器位于 `crates/quark-transfer/src/upload.rs`；
- 文件扫描、任务调度、检查点与恢复位于 `crates/quark-transfer/src/manager/`；
- `crates/quark-core/src/hub.rs` 的公开版本是离线空桩，不包含私有服务器地址或运营凭据。

因此，从本分支公开源码构建的下载、上传和队列能力不依赖闭源传输引擎。任何文档、脚本或历史说明仍提到“私有传输引擎”，均应视为上游历史状态，而不是当前分支行为。

## AGPL-3.0-only 义务

对项目自有代码，您可以依 AGPL-3.0-only 使用、复制、修改、分发，包括商业用途，但需要遵守相应义务，包括：

1. 保留原版权与许可证声明；
2. 分发修改版本时提供对应源码；
3. 修改后的衍生作品继续按 AGPL-3.0-only 提供；
4. 通过网络向用户提供修改版本交互服务时，按 AGPL 第 13 条提供对应源码；
5. 不附加额外技术措施限制许可证赋予用户的合法权利。

## `libquarkpan` 修改副本

`vendor/libquarkpan/` 基于上游 `libquarkpan 0.4.0`，原项目适用 `GPL-3.0-only`。本分支在该副本中增加了：

- 可注入、可重建的共享 HTTP 客户端；
- 每请求动态 Cookie 提供器与 `Set-Cookie` 轮换叠加；
- 本地协议测试可注入的 OSS origin；
- 有界并发分片上传与按连续分片提交 checkpoint。

分发包含该修改副本的源码或二进制时，必须：

- 保留上游版权与 `vendor/libquarkpan/LICENSE`；
- 明确标注这是修改版本；
- 随分发提供完整对应源码和适用的 GPLv3 文本；
- 不删减或改写上游许可证声明。

该目录的许可证不改变项目自有源码的 AGPL-3.0-only 许可。

## 第三方依赖

运行时 Rust Crate 与 Node 开发依赖的版本、许可证和来源记录在 [`THIRD_PARTY_LICENSES.md`](THIRD_PARTY_LICENSES.md)。新增依赖时应在同类发布物中保留其版权声明、许可证和相关通知。

## 上游历史与官方发行物

本仓库继承的早期提交中可能存在与上游专有发行版有关的说明。需要注意：

- [`docs/OFFICIAL_RELEASE_EULA.md`](docs/OFFICIAL_RELEASE_EULA.md) 仅描述由上游维护者通过其发布渠道提供的预编译物；
- 它不自动适用于本分支、本 fork 的构建产物或任何第三方自行编译版本；
- 当前分支不再包含该历史 EULA 所述的专有传输引擎；
- 如果您分发本分支的二进制，应明确标识来源为对应 fork，不应冒充上游“官方完整发行版”。

上游 `v1.3.6` 及更早公开版本曾以 MIT 发布。已经合法取得的 MIT 许可不会被后续变更追溯撤销；本仓库后续新增与修改内容按 AGPL-3.0-only 提供。

## CLA

[`CLA.md`](CLA.md) 保留贡献者将原创贡献授权给上游项目用于其发布流程的条款。贡献到本 fork 时，项目自有代码同样按 AGPL-3.0-only 接收；如计划把修改提交给上游或纳入上游官方发布流程，请遵循上游 CLA 要求。第三方代码不会被项目 CLA 重新许可。

## 非官方关系

本项目是独立的第三方客户端，与夸克官方无隶属、合作或背书关系。“夸克”“Quark”等名称仅用于说明兼容服务与项目用途，相关商标归其权利人所有。
