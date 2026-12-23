# bitconnectPython Dual-Chain Light-Node

A buttonless, RAM-only, watch-only, zero-RPC dual-chain P2P telemetry base for **BitConnect (`BCC`)** and **BitConnectX (`BCCX`)** under `ThebCC.network`.

## Screenshots

| Dashboard Live |
| :---: |
| ![ Dashboard Live](screenshots/dashboard-live.PNG) |

## Overview

`bitconnectPython Dual-Chain Light-Node` is a low-footprint, in-process peer-to-peer observer built to sit underneath desktop explorers, overlays, and interactive software. Rather than replicating full-node storage or exposing local RPC surfaces, it speaks the wire framing of both networks in volatile memory—maintaining a persistent watch ring, scouting candidate peers in parallel, checking Scrypt header linkage where headers are retrieved, and publishing immutable snapshots through a read-only facade.

Its UI layer is intentionally locked and minimal: a buttonless dual-column Tkinter monitor (`#090a0d` ground, `#111318` cards, `#2b303b` borders, `#f38b1c` BitConnect amber, `#2dd4bf` BitConnectX teal, and a single rounded-pill footer) fitted to its content while background threads handle network I/O.

## Why This Architecture Matters

Most blockchain tooling forces an asymmetric trade-off: either run a heavy, disk-bound daemon with local control surfaces, or depend on external HTTP/RPC APIs that introduce third-party trust, rate limits, and availability coupling. A watch-only, RAM-only base targets a different set of constraints:

* **Lower operational footprint:** Removing local chainstate persistence, wallet databases, and peer caches eliminates disk-wear and state-corruption modes from observer workloads.
* **Smaller blast radius:** Zero RPC endpoints, zero listening server sockets, and zero wallet/key handling prevent a compromised UI or downstream consumer from triggering signing or mutating node actions.
* **Predictable teardown and portability:** Sockets, reputation tables, locator histories, and bounded block-announcement rings stay in memory and close on shutdown.
* **Clean consumer boundary:** Downstream software can read snapshots through a read-only facade without scraping Tkinter widgets or coupling frame loops to raw `socket` or `select` state.
* **Permissive embedding:** MIT licensing at the `ThebCC.network` root lets open-source tools and proprietary builds embed the telemetry substrate without copyleft spillover.

## Technical Specifics

### Dual-Chain Wire Profiles

| Parameter | BitConnect (`bcc`) | BitConnectX (`bccx`) |
| :--- | :--- | :--- |
| Default TCP Port | `9239` | `33089` |
| Network Magic | `325e6f86` | `b8087209` |
| Protocol Version | `60013` | `60013` |
| Minimum Live Timestamp | `1451606400` | `1546300800` |
| Accent Token | `#f38b1c` | `#2dd4bf` |

Both chains share a single-source release and user-agent identity (`RELEASE_VERSION`, `SCHEMA_VERSION`, `USER_AGENT`) and bootstrap from `BOOTSTRAP_HOSTS` (`chainconnect.network`, `198.211.115.116`, `159.65.9.178`) using TTL-cached DNS resolution.

### Protocol Framing and Verification

* **Header and checksum checks:** Wire frames use the 24-byte `<I12sI4s` header (`magic`, ASCII command, payload length up to `4 MiB`, and 4-byte `double_sha256` checksum) with `encode_varint` and `read_varint` bounds checks.
* **Handshake and gossip:** Executes `version` and `verack` negotiation, answers `ping` with `pong`, requests `addr` entries, and filters `inv` items to block announcements (`item_type == 2`).
* **Header linkage and digests:** Uses `scrypt_digest` (`n=1024, r=1, p=1, dklen=32`) and adjacent `headers[i][4:36] == digests[i - 1]` checks alongside `minimum_live_timestamp` gating.

### Persistent Watch Ring and Scout Pool

* **Watch ring:** Keeps up to `watch_ring_target` (default `4`) non-blocking sockets per chain, flushes outbound buffers, services `select()` reads and writes, sends heartbeats (`HEARTBEAT_INTERVAL_S = 15.0`), and drops sockets past `STALE_PONG_TIMEOUT_S = 150.0`.
* **Scout pool and reputation:** Runs bounded parallel probes (`ThreadPoolExecutor`, default `pool_size=12`), ranks peers by handshake streak, RTT, height proximity to quorum, `/24` or `/48` prefix diversity, and failure counts, and applies temporary prefix backoff (`PREFIX_BACKOFF_S = 180.0`) after pruning expired entries.
* **Bounded memory and snapshots:** Caps locator history (`MAX_LOCATORS = 16`), deduplicated block hashes (`MAX_UNIQUE_BLOCKS = 256`), and per-cycle gossip ingestion (`MAX_GOSSIP_PER_CYCLE = 512`), publishing frozen `ChainSnapshot` records with `freshness` (`live_sample`, `held_in_memory`, `degraded`).

### Core Architectural Invariants

* **Volatile RAM only:** Zero disk writes and zero `.conf`, `wallet.dat`, or `peers.dat` access.
* **Watch-only and zero-RPC:** No transaction relay, no key material, and no RPC server.
* **Buttonless UI contract:** Zero interactive controls in `poc_app.py`, with locked geometry fitted to content.
* **Headless core modules:** `light_headers_probe.py` and `active_mesh_crawler.py` have no `tkinter` dependency.

## Repository Layout

```text
bitconnectPython Dual-Chain Light-Node/
├── assets/
│   └── README.txt                # Asset placement notes (bX.ico / bX.png, BC1.png, BC2.png, BCC.png, BCCX.png)
├── screenshots/                  # Local capture output directory
├── src/
│   ├── light_headers_probe.py    # Wire framing, Scrypt digest, DNS cache, parallel pool probe
│   ├── active_mesh_crawler.py    # Watch ring, reputation scorer, snapshots, ReadOnlyTelemetryFacade
│   ├── poc_app.py                # Buttonless dual-chain Tkinter monitor and rounded-pill footer
│   └── soak_check.py             # Headless CLI telemetry soak runner
├── tests/
│   └── test_lightnode.py         # Offline unit and invariant tests
├── build_exe.ps1                 # Compile, test, PyInstaller single-file build, and SHA-256 output
├── EMBEDDING.md                  # In-process consumer contract
└── README.md
```

## Quick Start and Verification

Run commands from the `bitconnectPython Dual-Chain Light-Node` directory:

```powershell
python -W error -m py_compile .\src\light_headers_probe.py .\srcctive_mesh_crawler.py .\src\poc_app.py .\src\soak_check.py
$env:PYTHONPATH = ".\src"
python -B -m unittest discover -s .	ests -v
```

* **Headless soak check:** `python .\src\soak_check.py --seconds 25 --interval 5`
* **Desktop monitor:** `python .\src\poc_app.py`
* **Packaged build (Windows):** `.uild_exe.ps1` (place `assetsX.ico` for the `.exe` icon; the runtime window falls back to `assetsX.png`)

### Embedding Example

```python
import active_mesh_crawler as mesh

watcher = mesh.ActiveMeshWatcher(poll_interval=20.0)
facade = mesh.ReadOnlyTelemetryFacade(watcher)
watcher.start()
try:
    bcc_ready = facade.is_chain_ready("bcc", min_samples=1)
    telemetry = facade.as_dict()
finally:
    watcher.stop()
```

## Potential Applications

Because the watcher exposes a thread-safe, read-only snapshot contract without owning keys or disk state, the same substrate can back several workloads:

* **Game and simulation telemetry:** Driving world-state hooks, HUD indicators, safe-house gates, or timers from `sequence`, `height_quorum`, and `fresh_block_announced` (such as in `HASHLINE`).
* **Desktop and stream overlays:** Displaying live peer counts, IPv4/IPv6 mix, RTT medians, and watch-ring uptime without exposing local node internals.
* **Network health and reachability probes:** Monitoring prefix diversity, reconnect churn, and `degraded` grace transitions from edge vantage points.
* **Full-node companion sidecars:** Running an independent P2P liveness check beside a local full node to catch isolation or stalled gossip early.
* **CI and protocol regression harnesses:** Verifying framing, checksum rejection, varint decoding, and bounded-memory soak runs offline or against staging peers.
* **Protocol inspection and education:** Observing `version`/`verack`, `ping`/`pong`, `addr`, and `inv` behavior across both Scrypt networks side by side.

## Limitations and Scope

* **Observation, not full validation:** Watch-only P2P telemetry reflects peer advertisements and gossip rather than full-node UTXO or consensus verification.
* **Retrieval-dependent header linkage:** `headers_linked` and `verified_tip_hash` only populate when header batches are fetched and linked; otherwise `block_hash` reflects gossiped announcements or `awaiting next block`.
* **Vantage-point bias:** Peer counts, RTTs, and prefix concentrations reflect this client's active sockets, not a global network census.

## License

Released under the **MIT License** (see the `ThebCC.network` root `LICENSE`).
