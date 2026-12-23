#!/usr/bin/env python3
"""Headless in-process soak, NDJSON telemetry stream, and optional read-only web feed."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import time

import active_mesh_crawler as mesh


def _atomic_write_text(path: Path, text: str) -> None:
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    tmp.replace(path)


def main() -> None:
    parser = argparse.ArgumentParser(description="Headless RAM-only telemetry soak & feed runner")
    parser.add_argument("--seconds", type=float, default=25.0, help="Run duration (0 = run forever)")
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--poll-interval", type=float, default=10.0)
    parser.add_argument("--json", action="store_true", help="Print one NDJSON line per interval")
    parser.add_argument("--peer-limit", type=int, default=8)
    parser.add_argument("--web-dir", type=str, default=None, help="Optional dir to write status.json and peers_*.txt")
    args = parser.parse_args()

    web_dir = Path(args.web_dir) if args.web_dir else None
    if web_dir:
        web_dir.mkdir(parents=True, exist_ok=True)

    watcher = mesh.ActiveMeshWatcher(poll_interval=args.poll_interval)
    facade = mesh.ReadOnlyTelemetryFacade(watcher)
    watcher.start()
    deadline = None if args.seconds <= 0 else (time.monotonic() + max(1.0, args.seconds))
    try:
        while deadline is None or time.monotonic() < deadline:
            data = facade.as_dict()
            peers_by_chain = {
                c: facade.top_peers(c, limit=args.peer_limit) for c in ("bcc", "bccx")
            }
            payload = {
                "ts": int(time.time()),
                "chains": data,
                "top_peers": peers_by_chain,
            }

            if web_dir:
                _atomic_write_text(web_dir / "status.json", json.dumps(payload, indent=2) + "\n")
                for c in ("bcc", "bccx"):
                    lines = [str(p["addnode"]) for p in peers_by_chain[c]]
                    _atomic_write_text(web_dir / f"peers_{c}.txt", "\n".join(lines) + ("\n" if lines else ""))

            if args.json:
                print(json.dumps(payload), flush=True)
            else:
                for chain in ("bcc", "bccx"):
                    snap = data.get(chain, {})
                    print(
                        f"[{chain}] seq={snap.get('sequence')} phase={snap.get('phase')} "
                        f"freshness={snap.get('freshness')} peers={snap.get('peers_connected')} "
                        f"ring={snap.get('watch_ring_active')} height={snap.get('height_quorum')} "
                        f"top_peers={len(peers_by_chain[chain])} "
                        f"unique_inv={snap.get('unique_blocks_announced')} "
                        f"fresh_inv={snap.get('fresh_block_announced')}"
                    )
            time.sleep(max(0.5, args.interval))
    finally:
        watcher.stop()


if __name__ == "__main__":
    main()
