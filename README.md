# CTD-space (CTDS) · Community Trusted Data Space (`v0.2.0` Rust Workspace)

[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/Rust-1.85+-DEA584?logo=rust&logoColor=black)](Cargo.toml)
[![SQLite](https://img.shields.io/badge/SQLite-WAL_Append_Only-003B57?logo=sqlite&logoColor=white)](crates/ctds-storage/)
[![CI](https://img.shields.io/badge/Zero_Unsafe-100%25_Safe_Rust-2EA44F)](.github/workflows/rust-ci.yml)

**English** | [中文](#中文说明)

---

## English

**CTD-space (CTDS)** is a local-first, sovereign **spatial and microenvironment trusted data infrastructure** co-evolving with **PTDS**.

The `feat/c01-rust-workspace-v0.2.0` branch delivers a full **8-crate, 5-tier acyclic Rust Cargo Workspace** compiling to a single self-contained binary (`ctds`, ~12 MB, zero external runtime dependencies, zero `unsafe`, zero `openssl-sys`), while preserving 100% backward compatibility with existing `ctds.c01.store/0.1.0` SQLite ledgers and legacy Python fallback tooling.

### Key Architecture & Engineering Highlights

- **Strict 5-Tier Acyclic Cargo Workspace**:
  - **Tier 0**: `ctds-types` — domain newtypes (`FiniteF64`, `UtcTimestamp`, `ValueReading`, `ObservationTime`, `ZeroizeOnDrop` secrets, non-biometric metric catalog).
  - **Tier 1**: `ctds-ledger` (RFC 8785 JCS canonical JSON, deterministic 64-hex natural-key `EventId`, SHA-256 hash-chained `evidence_chain` + optional Ed25519 signatures) & `ctds-governance` (unforgeable `ReadAccessCap` / `LoopbackAdminCap` capability tokens, compile-time read-only `ReadOnlyMqttOutbound`, `AuthPaused` / `RateLimited` anti-429 state machine).
  - **Tier 2**: `ctds-core` — transport-agnostic query & zero-interpolation projection engine, Min-Max peak-preserving downsampling, PTDS P0 `/api/v1/environment/window` half-open window aggregator, and `SharedNodeConfig` hot-reload snapshots.
  - **Tier 3 (Peer-Isolated Adapters)**: `ctds-storage` (single-writer SQLite WAL actor + `APPEND_ONLY` triggers + composite covering indexes + `ImmutableSnapshot` reader pool), `ctds-connectors` (isolated AirGradient HTTP/MQTT/Cloud backfill + feature-gated non-biometric bed microenvironment supervisor + TUN/VPN-safe RFC 1918 route discovery), and `ctds-http` (Axum northbound server with `spawn_blocking` isolation, strict CSP without `unsafe-inline`, and compile-time embedded 4SEAS cockpit UI).
  - **Tier 4**: `ctds-cli` — unified single-binary CLI, detached background daemon (`ctds service start|stop|restart|status`), `verify-ledger`, `self-test`, and redacted diagnostics (`ctds diag lan|eight-sleep`).
- **Measured Production Performance (350,000+ Real Observations)**:
  - Composite covering indexes + `spawn_blocking` isolation keep `GET /api/v1/rooms/demo-room-01/display` at **~1.4 ms** (down from 961 ms), `/api/v1/rooms/.../timeline?hours=24` at **~4.0 ms**, and 4-year `range=all` queries at **~28 ms**.
- **Privacy & Read-Only Sovereignty**:
  - Strictly read-only toward all sensors and cloud APIs — outbound MQTT `PUBLISH` is physically absent from `ReadOnlyMqttOutbound`.
  - Biometric fields (heart rate, HRV, respiratory rate), hardware MAC/serial numbers, SSIDs, and GPS coordinates are stripped before ingestion and excluded from both the 4SEAS cockpit and AI snapshot exports.
  - All runtime configs, credentials, logs, and SQLite databases live exclusively under `var/ctds-c01/` (`0600` permissions, git-ignored).

### Quick Start (Build & Run)

```bash
# 1. Build the single-file Rust release binary (pure-Rust rustls, zero OpenSSL C dependency)
cargo build --release -p ctds-cli --features eight-sleep

# 2. Initialize private 0600 config and start the detached background daemon
./target/release/ctds service start
# Dashboard: http://127.0.0.1:8765/   |   Loopback Admin: http://127.0.0.1:8765/admin

# 3. Verify cryptographic evidence chain & run isolated full-stack self-test
./target/release/ctds verify-ledger
./target/release/ctds self-test
```

On **macOS**, double-clicking `启动CTDS.command` (or `启动StarMap.command`) automatically prefers `./target/release/ctds` / `./bin/ctds` and falls back seamlessly to Python 3.9+ if no binary is present.

### Container Deployment (Docker Compose)

```bash
# Uses Dockerfile.rust (single-binary multi-stage build) by default
docker compose up -d --build
```

### Verification Gates

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features
cargo test --workspace --all-features

# Legacy Python fallback regression suite (136 tests, zero warnings)
CTDS_TEST_SANDBOX=1 CTDS_SKIP_BUNDLE_TEST=1 PYTHONPATH=development/ctds \
  python3 -B -W error -m unittest discover -s development/ctds/tests/room_display
```

---

## 中文说明

**CTD-space (CTDS)** 是与 **PTDS** 协同演进的本地优先、主权边界显式化的**空间与微环境可信数据底座（Data Infra）**。

本分支（`feat/c01-rust-workspace-v0.2.0`）完成了全量 **8-Crate 严格 5 层无环 Rust Cargo Workspace 架构规整**：编译为单个约 12 MB 自包含二进制 `ctds`（零外部运行时依赖、全仓 `#![deny(unsafe_code)]`、零 `.unwrap()/.expect()/panic!()`、零 `openssl-sys`），同时 100% 向下兼容既有 `ctds.c01.store/0.1.0` SQLite 运行库及原 Python 兼容回退套件。

### 核心架构与升级亮点

- **严格五层无环架构（5-Tier DAG）**：
  - **Tier 0 (`ctds-types`)**：强类型领域原语（`FiniteF64`、五态 `ValueReading`、双时间戳 `ObservationTime`、`ZeroizeOnDrop` 内存擦除私密类型、编译期剔除生理指标的环境目录）。
  - **Tier 1 (`ctds-ledger` / `ctds-governance`)**：RFC 8785 JCS 规范化序列化、64-hex 自然键 `EventId`、SHA-256 哈希链 `evidence_chain`（支持 Ed25519 签名与验签）；不可伪造能力令牌 `ReadAccessCap` / `LoopbackAdminCap`、物理不含 `PUBLISH` 的只读 MQTT 帧类型及 `AuthPaused` / `RateLimited` 防 429 熔断状态机。
  - **Tier 2 (`ctds-core`)**：零插值房间驾驶舱投影、保极值 Min-Max 多跨度抽稀、PTDS P0 `/api/v1/environment/window` 跨空间半开窗口聚合与原子热重载快照 `SharedNodeConfig`。
  - **Tier 3（同层隔离适配器）**：
    - `ctds-storage`：单写者 SQLite WAL 写入通道、6 个 `APPEND_ONLY` 防篡改触发器、复合覆盖索引与零触碰 `ImmutableSnapshot` 只读连接池；
    - `ctds-connectors`：三路故障隔离异步监督器（AirGradient 本地 HTTP / 内建只读 MQTT `:1883` / 官方云端全量历史与断档自愈回填 + 可选 `--features eight-sleep` 床体非生理微环境接入）及支持 macOS `utun` 代理路由的零发包 RFC 1918 网段探测；
    - `ctds-http`：Axum 北向服务，`tokio::task::spawn_blocking` 异步阻塞隔离、无 `unsafe-inline` 严格 CSP 与编译期内嵌 4SEAS 双主题单页驾驶舱。
  - **Tier 4 (`ctds-cli`)**：单二进制命令行与脱离终端后台常驻控制器（`ctds service start|stop|restart|status`）、`verify-ledger`、`self-test` 及脱敏网络诊断（`ctds diag lan|eight-sleep`）。
- **真库实测性能（35 万+ 真实观测行）**：
  - 复合覆盖索引叠加异步阻塞隔离后，大屏首屏 `/api/v1/rooms/demo-room-01/display` 延迟由 **`960.9 ms` 降至 `1.34 ms`**（提速逾 600 倍），24 小时时间轴约 `4.0 ms`，4 年全量历史曲线约 `28 ms`。
- **双引擎平滑过渡与一键工具箱（macOS）**：
  - 根目录 `启动CTDS.command`、`启动StarMap.command`、`一键部署_StarMap.command`、`检测_EightSleep连通性.command`、`检测_局域网共享连通性.command`、一键打包器、`launchd` 模板与 `docker-compose.yml` 均已升级为 **Rust 单文件引擎优先 + Python 自动回退**。
  - 运行期配置、凭据、日志与 SQLite 数据库仅保存于本地 `var/ctds-c01/`（自动锁定 `0600` 权限，严禁入库）。

### 快速体验（macOS / Linux）

```bash
# 1. 编译原生 Rust 单文件引擎
cargo build --release -p ctds-cli --features eight-sleep

# 2. 启动后台静默常驻服务并自动打开大屏（关闭网页或终端不中断采集）
bash 启动CTDS.command start

# 3. 校验不可变证据账本与全链路沙箱自检
./target/release/ctds verify-ledger
./target/release/ctds self-test
```

详细现场部署与排障手册请参阅 [`docs/operations/DEPLOYMENT_AND_RUNBOOK_ZH.md`](docs/operations/DEPLOYMENT_AND_RUNBOOK_ZH.md)。

---

## License

Licensed under the **Apache License, Version 2.0** ([`LICENSE`](LICENSE)).
