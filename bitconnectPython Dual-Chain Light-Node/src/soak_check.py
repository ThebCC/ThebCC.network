#!/usr/bin/env python3
"""Headless in-process soak & telemetry check for bitconnectPython Dual-Chain Light-Node."""

from __future__ import annotations

import argparse
import time

import active_mesh_crawler as mesh


def main() -> None:
    parser = argparse.ArgumentParser(description="Headless RAM-only telemetry soak check")
    parser.add_argument("--seconds", type=float, default=25.0)
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--poll-interval", type=float, default=10.0)
    args = parser.parse_args()

    watcher = mesh.ActiveMeshWatcher(poll_interval=args.poll_interval)
    facade = mesh.ReadOnlyTelemetryFacade(watcher)
    watcher.start()
    deadline = time.monotonic() + max(1.0, args.seconds)
    try:
        while time.monotonic() < deadline:
            data = facade.as_dict()
            for chain in ("bcc", "bccx"):
                snap = data.get(chain, {})
                print(
                    f"[{chain}] seq={snap.get('sequence')} phase={snap.get('phase')} "
                    f"freshness={snap.get('freshness')} peers={snap.get('peers_connected')} "
                    f"ring={snap.get('watch_ring_active')} height={snap.get('height_quorum')} "
                    f"unique_inv={snap.get('unique_blocks_announced')} fresh_inv={snap.get('fresh_block_announced')}"
                )
            time.sleep(max(0.5, args.interval))
    finally:
        watcher.stop()


if __name__ == "__main__":
    main()
