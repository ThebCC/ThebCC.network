#!/usr/bin/env python3
"""
One-shot read-only peer exporter for BCC / BCCX miners and wallets.
Outputs filtered addnode=<ip>:<port> lines using ReadOnlyTelemetryFacade.
"""

from __future__ import annotations

import argparse
import json
import time

import active_mesh_crawler as mesh


def main() -> None:
    parser = argparse.ArgumentParser(description="Export verified on-tip addnode= peers")
    parser.add_argument("--chain", choices=("bcc", "bccx", "both"), default="both")
    parser.add_argument("--limit", type=int, default=8)
    parser.add_argument("--family", choices=("all", "ipv4", "ipv6"), default="all")
    parser.add_argument("--wait", type=float, default=12.0, help="Seconds to collect live peer samples")
    parser.add_argument("--json", action="store_true", help="Emit structured JSON instead of addnode= lines")
    parser.add_argument("--counts", action="store_true", help="Emit privacy-preserving count-only summary (no IPs)")
    parser.add_argument("--max-height-lag", type=int, default=mesh.PEER_MAX_HEIGHT_LAG)
    parser.add_argument("--max-age", type=float, default=mesh.PEER_MAX_AGE_S)
    args = parser.parse_args()

    chains = ("bcc", "bccx") if args.chain == "both" else (args.chain,)
    watcher = mesh.ActiveMeshWatcher(poll_interval=max(5.0, args.wait))
    facade = mesh.ReadOnlyTelemetryFacade(watcher)
    watcher.start()
    try:
        time.sleep(max(2.0, args.wait))
        if args.counts:
            print(facade.count_summary_line())
            return
        if args.json:
            payload = {
                c: facade.top_peers(
                    c,
                    limit=args.limit,
                    max_height_lag=args.max_height_lag,
                    max_age_s=args.max_age,
                    family=args.family,
                )
                for c in chains
            }
            print(json.dumps(payload, indent=2))
            return

        for c in chains:
            lines = facade.format_addnode_lines(
                c,
                limit=args.limit,
                max_height_lag=args.max_height_lag,
                max_age_s=args.max_age,
                family=args.family,
            )
            print(f"# {c.upper()} ({len(lines)} verified on-tip peers)")
            for line in lines:
                print(line)
            if not lines:
                print("# (no fresh on-tip peers matched filters yet; try increasing --wait)")
    finally:
        watcher.stop()


if __name__ == "__main__":
    main()
