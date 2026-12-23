#!/usr/bin/env python3
"""Offline unit & stability checks for bitconnectPython Dual-Chain Light-Node v2.4."""

from __future__ import annotations

from pathlib import Path
import struct
import sys
import time
import unittest

SRC_DIR = Path(__file__).resolve().parent.parent / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

import active_mesh_crawler as mesh
import light_headers_probe as probe


class WireAndCrawlerTests(unittest.TestCase):
    def test_version_and_user_agent_single_source(self) -> None:
        self.assertEqual(probe.RELEASE_VERSION, "1.0")
        self.assertEqual(probe.CHAINS["bcc"]["user_agent"], probe.USER_AGENT)
        self.assertEqual(probe.CHAINS["bccx"]["user_agent"], probe.USER_AGENT)
        self.assertEqual(mesh.SCHEMA_VERSION, probe.SCHEMA_VERSION)

    def test_heartbeat_timeout_guards_against_thrashing(self) -> None:
        self.assertGreaterEqual(mesh.STALE_PONG_TIMEOUT_S, 120.0)
        self.assertGreater(mesh.STALE_PONG_TIMEOUT_S, mesh.HEARTBEAT_INTERVAL_S * 4)

    def test_varint_roundtrip(self) -> None:
        for val in (0, 252, 253, 0xFFFF, 0x10000, 0xFFFFFFFF):
            enc = probe.encode_varint(val)
            dec, off = probe.read_varint(memoryview(enc), 0)
            self.assertEqual(dec, val)
            self.assertEqual(off, len(enc))

    def test_inv_parsing_filters_blocks(self) -> None:
        h_block = bytes.fromhex("11" * 32)
        h_tx = bytes.fromhex("22" * 32)
        payload = (
            probe.encode_varint(2)
            + struct.pack("<I", 2) + h_block[::-1]
            + struct.pack("<I", 1) + h_tx[::-1]
        )
        blocks = probe.parse_inv_blocks(payload)
        self.assertEqual(blocks, ["11" * 32])

    def test_checksum_mismatch_rejected(self) -> None:
        magic = probe.CHAINS["bcc"]["magic"]
        frame = bytearray(probe.build_message(magic, "ping", b"12345678"))
        frame[-1] ^= 0xFF

        class DummySock:
            def __init__(self, data: bytes) -> None:
                self._buf = memoryview(data)
                self._pos = 0

            def recv(self, n: int) -> bytes:
                chunk = self._buf[self._pos : self._pos + n]
                self._pos += len(chunk)
                return bytes(chunk)

        with self.assertRaises(ValueError):
            probe.read_message(DummySock(bytes(frame)), magic)  # type: ignore[arg-type]

    def test_unique_block_dedup_and_bounded_cap(self) -> None:
        watcher = mesh.ActiveMeshWatcher(poll_interval=20.0, degraded_grace_cycles=2)
        h = "aa" * 32
        self.assertEqual(watcher._record_unique_blocks("bccx", [h, h]), 1)
        self.assertEqual(watcher._record_unique_blocks("bccx", [h]), 0)
        batch = [f"{i:064x}" for i in range(mesh.MAX_UNIQUE_BLOCKS + 32)]
        watcher._record_unique_blocks("bccx", batch)
        self.assertEqual(len(watcher._unique_blocks["bccx"]), mesh.MAX_UNIQUE_BLOCKS)
        self.assertEqual(len(watcher._unique_block_set["bccx"]), mesh.MAX_UNIQUE_BLOCKS)

    def test_backoff_pruning_and_facade_readiness(self) -> None:
        watcher = mesh.ActiveMeshWatcher(poll_interval=20.0, degraded_grace_cycles=2)
        now_m = time.monotonic()
        watcher._prefix_backoff["10.0.0.0/24"] = now_m - 1.0
        watcher._prefix_backoff["10.1.0.0/24"] = now_m + 60.0
        with watcher._lock:
            watcher._prune_backoff(now_m)
        self.assertNotIn("10.0.0.0/24", watcher._prefix_backoff)
        self.assertIn("10.1.0.0/24", watcher._prefix_backoff)

        facade = mesh.ReadOnlyTelemetryFacade(watcher)
        self.assertFalse(facade.is_chain_ready("bcc"))
        rep_a = mesh.PeerReputation("1.2.3.4", 9239, False, handshake_streak=5, rtt_ms=10.0, height=100)
        rep_b = mesh.PeerReputation("1.2.3.4", 9239, False, handshake_streak=5, failures=2, rtt_ms=10.0, height=100)
        self.assertGreater(rep_a.score(100, 1), rep_b.score(100, 1))


if __name__ == "__main__":
    unittest.main()
