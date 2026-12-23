# ThebCC.network — bitconnectNode PeerFinder Distributor Widget

> **A zero-RPC, RAM-only, watch-only dual-chain Python light-node and desktop `addnode=` distributor for BitConnect (`BCC`) and BitConnectX (`BCCX`).**

[![Architecture](https://img.shields.io/badge/Architecture-RAM--Only%20Light--Node-f38b1c?style=for-the-badge)](#architecture) [![RPC](https://img.shields.io/badge/RPC-Zero-090a0d?style=for-the-badge)](#security--isolation-model) [![Disk Footprint](https://img.shields.io/badge/Disk%20State-Volatile%20Only-3f3f3f?style=for-the-badge)](#security--isolation-model) [![Chains](https://img.shields.io/badge/Chains-BCC%20%7C%20BCCX-2dd4bf?style=for-the-badge)](#protocol-specifications)

![Live Desktop Widget](screenshots/dashboard-live.PNG)

---

## Executive Overview

**ThebCC.network — bitconnectNode PeerFinder Distributor Widget** pairs a disciplined, obsidian-and-charcoal desktop interface with a ground-up Python dual-chain P2P light-node engine. Rather than forcing operators to maintain an RPC-exposed daemon, scrape third-party trackers, or hand-edit peer lists after network churn, the application speaks the raw wire protocol directly, maintains a persistent watch ring alongside a bounded scout pool, computes quorum-anchored block heights, and copies verified `addnode=` lines to the clipboard in a single gesture.

Positioning it accurately matters for both operators and reviewers: underneath the widget is a **custom Python dual-chain P2P light-node and mesh telemetry engine** (`src/light_headers_probe.py` and `src/active_mesh_crawler.py`), not a full validating wallet or an offline `blk0001.dat` forensic scanner. It observes live network state without touching wallets, configuration files, or consensus rules.

---

## Architecture

```text
+-----------------------------------------------------------------------+
|              AddnodeWidgetApp (src/addnode_widget.py)                |
|  50/50 #f38b1c -> #2dd4bf border · Unified hover · 1-click clipboard  |
+-----------------------------------+-----------------------------------+
                                    | ReadOnlyTelemetryFacade
+-----------------------------------v-----------------------------------+
|             ActiveMeshWatcher (src/active_mesh_crawler.py)            |
|  Persistent Watch Ring (IPv4/IPv6)  |  Bounded Scout Pool & Quorum    |
|  Heartbeat/pong · blake2b jitter    |  Prefix backoff · Hysteresis      |
+-----------------------------------+-----------------------------------+
                                    | Raw TCP Wire Frames
+-----------------------------------v-----------------------------------+
|            Light Headers Probe (src/light_headers_probe.py)           |
|  version/verack · getaddr/addr · inv · getheaders/headers · Scrypt    |
+-----------------------------------------------------------------------+
```

### Core Modules

| Module | Responsibility | Key Invariants |
| :--- | :--- | :--- |
| `src/addnode_widget.py` | Fixed-geometry Tkinter desktop widget, 50/50 orange-to-teal canvas border, unified hover states, clipboard copy | Zero extra controls; normal window layering; icon fallback (`bX.ico` / `bX.png`) |
| `src/active_mesh_crawler.py` | Threaded dual-chain watch ring, scout scheduler, reputation scoring, quorum hysteresis, `ReadOnlyTelemetryFacade` | In-memory queues; outbound buffer cap; thread-safe snapshot & ring reads |
| `src/light_headers_probe.py` | Wire framing, cached DNS resolution, `version`/`verack` handshakes, `addr`/`inv` parsing, header-chain checks | Protocol `60013`; zero RPC; no wallet or datadir access |
| `src/export_peers.py` | One-shot CLI exporter for `addnode=` lines, JSON telemetry, or count-only summaries | Read-only facade consumption; IPv4/IPv6 and height-lag filtering |
| `src/soak_check.py` | Headless soak harness emitting NDJSON or optional atomic web/peer snapshots | Bounded intervals; clean watch-ring teardown on exit |
| `tests/test_lightnode.py` | Offline unit verification for framing, formatting, and light-node contracts | Deterministic, network-free regression checks |

---

## Protocol Specifications

| Parameter | BitConnect (`BCC`) | BitConnectX (`BCCX`) |
| :--- | :--- | :--- |
| **Default P2P Port** | `9239` | `33089` |
| **Wire Magic (hex)** | `325e6f86` | `b8087209` |
| **Protocol Version** | `60013` | `60013` |
| **Minimum Live Timestamp** | `1451606400` | `1546300800` |
| **Clipboard Format** | `addnode=<ip>` / `addnode=[<ipv6>]` | `addnode=<ip>` / `addnode=[<ipv6>]` |

---

## Mesh Resilience & Telemetry Engineering

* **Persistent Watch Ring & Parallel Backfill:** Holds long-lived TCP connections with periodic `ping`/`pong` heartbeats, per-peer `blake2b`-derived `getaddr` jitter, and concurrent backfill across `IPv4` and `IPv6` candidates while guarding socket ownership so failed handshakes never leak descriptors.
* **Quorum Hysteresis & Lag Damping:** Combines live scout heights and watch-ring heights with anchor-aware inlier filtering so a single lagging, stale, or forked peer does not violently yank the displayed block number.
* **Prefix-Aware Reputation & Backpressure:** Scores peers by handshake streaks, RTT, quorum proximity, and `/24` (`IPv4`) or `/48` (`IPv6`) prefix diversity, applies temporary backoff to dead prefixes, caps `_WatchSocket` outbound buffers, and prunes aged zero-streak entries.
* **Starvation-Safe `Ready` Readouts:** Evaluates snapshot quorum, reputation, and watch-ring `pong` freshness together so temporary scout stalls do not needlessly zero out `addnode=` readiness.

---

## Security & Isolation Model

* **Consensus & Fork Neutrality:** Performs zero block relay/validation mutations, zero consensus overrides, and zero hard-fork logic.
* **Zero-RPC & Zero-Wallet Touch:** Never requires `server=1`, RPC credentials, or localhost listeners, and never reads `wallet.dat`, `peers.dat`, or node config files.
* **Volatile Memory Posture:** Keeps peer queues, reputation tables, and snapshots in RAM; external browser links trigger only on explicit user clicks.
* **Honest Scope Boundary:** Because peer discovery and liveness verification require outbound P2P TCP sockets, this widget is **not** an air-gapped or socket-free binary—and desktop Tkinter packaging targets Windows, macOS, and Linux/Ubuntu rather than native iOS/Android widgets.

---

## Repository Layout

```text
ThebCC.network - bitconnectNode PeerFinder Distributor Widget/
├── .github/workflows/Release ThebCC Peerfinder.yml
├── assets/
│   ├── BC1.png, BC2.png, BCC.png, BCCX.png
│   ├── bX.ico, bX.png
│   └── README.txt
├── screenshots/
│   └── dashboard-live.PNG
├── src/
│   ├── active_mesh_crawler.py
│   ├── addnode_widget.py
│   ├── export_peers.py
│   ├── light_headers_probe.py
│   └── soak_check.py
├── tests/
│   └── test_lightnode.py
├── .gitignore
├── build_unix.sh
├── build_windows.ps1
└── README.md
```

---

## Quick Start & Packaging

```bash
# 1. Boot the desktop widget (zero flags)
python src/addnode_widget.py

# 2. Run offline unit tests & bytecode checks
python -m py_compile src/*.py
python -m unittest discover -s tests -v

# 3. One-shot CLI peer export (counts-only or addnode= lines)
python src/export_peers.py --counts
python src/export_peers.py --chain both --limit 8
```

* **Windows:** Run `.\build_windows.ps1` in PowerShell to compile sources and package a single-file windowed executable with `assets\bX.ico` when PyInstaller is available.
* **Linux / macOS:** Run `./build_unix.sh` to verify compilation and build a native bundle where supported.
* **Releases:** Tagging `v*` (or dispatching `Release ThebCC Peerfinder.yml`) runs compile/test gates and packages release artifacts.