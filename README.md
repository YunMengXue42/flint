<div align="center">

**English** · [中文](README.zh-CN.md) · [日本語](README.ja.md)

<br />

<img src="assets/brand/exports/flint-app-icon.svg" alt="Flint Desktop" width="84" height="84" />

# 燧石 · Flint Desktop

**A local-first AI coding & multi-agent desktop workbench powered by Electron + Rust `flint-daemon`.**

[![CI](https://github.com/YunMengXue42/flint/actions/workflows/ci.yml/badge.svg)](https://github.com/YunMengXue42/flint/actions/workflows/ci.yml)
[![Privacy Guard](https://github.com/YunMengXue42/flint/actions/workflows/privacy.yml/badge.svg)](https://github.com/YunMengXue42/flint/actions/workflows/privacy.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow?style=flat-square)](./LICENSE)
[![Platform](https://img.shields.io/badge/Platform-Windows%20%7C%20macOS%20%7C%20Linux-2563eb?style=flat-square)](https://github.com/YunMengXue42/flint)

[Architecture](docs/architecture/FLINT_ARCHITECTURE.md) · [Desktop Runtime](docs/architecture/desktop-runtime.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

</div>

---

**Flint Desktop** is a local-first workbench for building software alongside AI agents—without requiring a Flint cloud account. Open a local or SSH remote project, collaborate in persistent resumable sessions, orchestrate parallel multi-agent worktrees, inspect Git diffs, and run tests in an integrated terminal.

## Visual Preview (`web-ui-next`)

> The next-generation renderer (`src/web-ui-next`) ships a **20-Role `flint.skin` v1** theme engine crafted around two flagship themes: an airy, layered **Light** surface and a focused, high-contrast **Dark** surface.

| Light Mode — Arc-Inspired Layered Canvas | Dark Mode — Cursor-Inspired Focus Craft |
| :---: | :---: |
| <!-- Replace with: ![Flint Desktop Light Theme](docs/images/flint-next-light.png) --> *Preview slot reserved (`docs/images/flint-next-light.png`)*<br/>Soft layered sidebar, recessed rounded main canvas, crisp hairline depth, and spring motion. | <!-- Replace with: ![Flint Desktop Dark Theme](docs/images/flint-next-dark.png) --> *Preview slot reserved (`docs/images/flint-next-dark.png`)*<br/>Deep obsidian surfaces, balanced CJK/Latin typography weights, and distraction-free code & diff focus. |

---

## Key Capabilities

- **Electron + Rust `flint-daemon` Architecture** — A sandboxed Chromium desktop host (`src/apps/electron`) paired with a standalone, host-agnostic Rust daemon (`flint-daemon`) over newline-delimited JSON-RPC 2.0 (`stdio`). Fast cold startup, isolated processes, and clean host/runtime boundaries.
- **Multi-Engine Execution (Native + ACP)** — Run turns on Flint's native Rust engine (`flint-kernel` + `flint-harness` + `flint-freehand`) with built-in tool presets and permission prompts, or connect external agents through the **Agent Client Protocol (ACP)** bridge: **Antigravity (`agy acp`), Codex, Claude Code, OMP, OpenCode, Cursor**, and custom ACP servers.
- **Super-Agent L2 / L1 / L0 Orchestration** — Plan and supervise complex engineering work across three tiers: an **L2 Chief-of-Staff** (proactive patrol, unified approval gate, serial merge queue), persistent **L1 Assistants** with their own persona & isolated memory, and stateless **L0 Workers** (`researcher`, `coder`, `frontend`, `verifier`) running in isolated Git worktrees, backed by the durable **Items** work ledger.
- **Memory 2.0 (Markdown-First Persistent Memory)** — Stores durable facts as human-readable, crash-safe Markdown across four scopes (`global`, `project`, `assistant`, `session`), indexed by a rebuildable local SQLite FTS5 engine with opt-in hybrid RRF vector search (disabled by default).
- **Desktop-Native & Remote Workbench** — Non-focus-stealing **Passive Desktop Cards**, sandboxed **Spark** mini-apps with scoped permission policies, **Voice Input** (offline `sherpa-onnx` + OpenAI-compatible / Gemini cloud STT), **SSH Remote Workspaces & Direct-TCPIP Port Forwarding**, integrated **Git / Diff / PTY Terminal**, Skills, and MCP tooling.
- **Dual Frontend Tracks (`web-ui` & `web-ui-next`)** — Run the production workbench (`src/web-ui`) or opt into the clean-slate next-generation UI (`src/web-ui-next`, built on React 19, Tailwind CSS v4, Base UI, and Zustand v5) via `--ui-next` / `--ui-legacy` without switching agent engines or losing session state.

---

## System Architecture

```mermaid
flowchart TB
    subgraph Renderers["Sandboxed Renderers (Dual Track)"]
        Next["web-ui-next (--ui-next)<br/>React 19 · Tailwind v4 · Base UI · Zustand v5"]
        Legacy["web-ui (default)<br/>Production Workbench"]
        Aux["Passive Desktop Cards &amp; Spark Surfaces"]
    end

    subgraph Electron["Electron Desktop Shell (src/apps/electron)"]
        Preload["Isolated Preload<br/>window.__FLINT_DESKTOP_HOST__"]
        Main["Electron Main<br/>Window Manager · IPC · Tray · Overlays"]
    end

    subgraph Daemon["Rust Core Sidecar — flint-daemon (src/crates/flint/daemon-rpc)"]
        RPC["NDJSON JSON-RPC 2.0 Router &amp; Event Bus"]
        Native["Native Engine<br/>flint-kernel · flint-harness · flint-freehand"]
        ACP["ACP Bridge (openbitfun-acp)<br/>Antigravity · Codex · Claude · OMP · OpenCode"]
        Orch["Super-Agent (L2 → L1 → L0)<br/>Items Ledger · MCP Orchestration"]
        Mem["Memory 2.0<br/>Markdown Truth + SQLite FTS5 / Optional Vector"]
        Caps["Desktop &amp; Remote Services<br/>Spark · Voice (sherpa-onnx/Cloud) · SSH · Git · PTY"]
    end

    Next <--> Preload
    Legacy <--> Preload
    Aux <--> Main
    Preload <-->|"Electron IPC"| Main
    Main <-->|"stdio · NDJSON JSON-RPC 2.0"| RPC

    RPC --> Native
    RPC --> ACP
    RPC --> Orch
    RPC --> Mem
    RPC --> Caps
```

For sequence diagrams, protocol details, Super-Agent topology rules, and Memory 2.0 internals, see **[Flint Desktop Architecture](docs/architecture/FLINT_ARCHITECTURE.md)** and the **[Desktop Runtime Map](docs/architecture/desktop-runtime.md)**.

---

## Quick Start (Develop from Source)

### Prerequisites

- **Node.js 24 LTS** (workspace minimum: `22.12.0`; Node 24 is recommended for the Electron Node unit test runner)
- **pnpm 10.15.0** (managed via Corepack)
- **Stable Rust toolchain** (`rustup`) with your platform's native C/C++ linker (MSVC on Windows, Xcode Command Line Tools on macOS, `build-essential` + `cmake` + `pkg-config` on Linux)

### 1. Install dependencies & build `flint-daemon`

Run from the repository root:

```sh
corepack enable
pnpm install --frozen-lockfile
npm --prefix src/apps/electron install --no-package-lock
node src/crates/flint/spark-runtime/src/builtin/assets/ppt-live/build-openbitfun.mjs
cargo build --locked -p flint-daemon-rpc --bin flint-daemon
```

> `src/apps/electron` is a standalone Electron package; the root `pnpm install` does not install Electron itself. You can also run `node src/apps/electron/build-daemon.mjs --stage` to generate embedded Spark assets and build/stage the release daemon in one step.

### 2. Launch the desktop in development mode

Use two terminals at the repository root—keep Vite running in Terminal 1 and launch Electron in Terminal 2:

#### Next-Generation UI (`web-ui-next`)

```sh
# Terminal 1: start web-ui-next Vite dev server (http://localhost:1423)
pnpm run dev:web-next

# Terminal 2: build & start Electron pointing at web-ui-next
pnpm run electron:dev:next
```

#### Default UI (`web-ui`)

```sh
# Terminal 1: generate dev version metadata and start web-ui Vite dev server
pnpm run generate-version:dev
pnpm run dev:web

# Terminal 2: start Electron pointing at the Vite origin printed in Terminal 1
pnpm exec cross-env FLINT_RENDERER_URL=http://localhost:1422 pnpm --dir src/apps/electron run dev --ui-legacy
```

- Set `FLINT_DAEMON_BIN` if your compiled `flint-daemon` binary lives outside the standard Cargo target directory.
- To test the standalone native CLI/ACP adapter: `cargo run -p flint-freehand -- --help`.
- For legacy Tauri host maintenance (`src/apps/desktop` + `src/web-ui`): install the [Tauri v2 prerequisites](https://v2.tauri.app/start/prerequisites/) and run `pnpm run desktop:dev`.

---

## Testing & Quality Checks

Run focused checks matching the layer you changed:

```sh
# web-ui-next (type-check, Vitest, production build)
pnpm --dir src/web-ui-next run type-check
pnpm --dir src/web-ui-next run test
pnpm --dir src/web-ui-next run build

# Electron shell (TypeScript check, esbuild bundle, Node unit tests)
npm --prefix src/apps/electron run type-check
npm --prefix src/apps/electron run build
npm --prefix src/apps/electron test

# End-to-end Electron + web-ui-next smoke check
pnpm run electron:smoke:next

# Rust flint-daemon & Flint core crates
cargo check --locked -p flint-daemon-rpc --bin flint-daemon
cargo test --locked -p flint-daemon-rpc
cargo test --locked -p flint-kernel -p flint-harness -p flint-memory2 -p flint-super-agent

# Default web-ui
pnpm --dir src/web-ui run type-check
pnpm --dir src/web-ui run test:run src/infrastructure/desktop-host/desktopHost.test.ts

# Product contracts, privacy & brand guardrails
pnpm run product:check
node scripts/check-repo-hygiene.mjs
node scripts/qa/outbound-allowlist-check.mjs
node scripts/qa/brand-scan.mjs
```

---

## Privacy, Security & Sanitization Commitment

- **Local-First Storage:** Settings, session history, Items ledgers, and Memory 2.0 Markdown files live under Flint's own local storage roots (including `.flint`). Opening Flint never requires signing into a Flint cloud account.
- **Transparent External Traffic:** Local storage does not make every turn offline. Hosted LLM providers, external ACP agents, MCP servers, and optional cloud STT or embedding models receive the prompts, code, or audio you explicitly configure them to process. Memory 2.0 cloud embeddings are **off by default**, and API keys live in the OS credential vault rather than plain JSON config files.
- **Sandboxed Execution Surface:** Electron workbench windows run with Chromium sandboxing, `contextIsolation: true`, and `nodeIntegration: false`. Spark mini-apps run behind dedicated origins, strict CSP, and explicit permission policies.
- **Automated Hygiene & Redline CI:** Every pull request is guarded by [Privacy Guard](.github/workflows/privacy.yml) and [Repository Object Sizes](.github/workflows/repository-size.yml)—checking repository hygiene (`scripts/check-repo-hygiene.mjs`), static outbound allowlists (`scripts/qa/outbound-allowlist-check.mjs`), user-visible brand compliance (`scripts/qa/brand-scan.mjs`), and public-example sanitization (`.github/workflows/checks/public_examples.py`, blocking personal paths, private IPs, and internal host aliases).
- **Reporting Issues:** Please scrub credentials, tokens, private paths, and session content from public issues and screenshots. Report security vulnerabilities privately via [SECURITY.md](SECURITY.md).

---

## Documentation & Contributing

- **[Flint Desktop Architecture](docs/architecture/FLINT_ARCHITECTURE.md)** — Full system overview, IPC protocol, Super-Agent L2/L1/L0, and Memory 2.0 design
- **[Desktop Runtime Map](docs/architecture/desktop-runtime.md)** — Process boundaries and code entry points
- **[Contributing Guide](CONTRIBUTING.md)** ([中文贡献指南](CONTRIBUTING_CN.md)) — Setup, directory layout, local testing, and PR workflow
- **[Repository Engineering Rules](AGENTS.md)** ([中文](AGENTS-CN.md)) — Layering conventions and verification discipline

---

## Attribution & License

Flint is derived from [OpenBitFun](https://github.com/openBitFun/OpenBitFun) and distributed under the [MIT License](LICENSE), retaining copyright notices for CWing and the Flint contributors. Third-party dependencies and bundled assets remain under their [respective licenses](THIRD_PARTY_NOTICES.md).
