# ThebCC.network

Multi-role P2P networking, node tooling, wallet/daemon infrastructure, and telemetry for **BitConnect (`BCC`)** and **BitConnectX (`BCCX`)**.

## Node & Tooling Spectrum

* **Light & Watch-Only Nodes** (e.g. `bitconnectPython Dual-Chain Light-Node`) — Volatile RAM-only, zero-RPC peer observers, watch rings, and read-only facades for UIs, overlays, and downstream apps.
* **Full Nodes, Crawlers & Explorers** (e.g. `chainConnect.network`) — Persistent mesh crawlers, quorum verifiers, header/block indexers, and archival/edge vantage points.
* **Wallet & Staking Nodes** — Full-protocol clients where key management, signing, or Proof-of-Stake participation are isolated in dedicated, explicitly scoped builds rather than mixed into passive telemetry layers.

## Architectural Principles

* **Explicit trust boundaries:** Separate watch-only/RAM-only observers from full-node and wallet builds so overlays and games never require RPC or key access.
* **Protocol fidelity:** Preserve wire framing, magic bytes, port identities (`9239` / `33089`), and Scrypt header-linkage verification across components.
* **Embeddable contracts:** Favor versioned snapshots and clear interfaces over UI scraping.

## License

MIT — see [LICENSE](./LICENSE).
