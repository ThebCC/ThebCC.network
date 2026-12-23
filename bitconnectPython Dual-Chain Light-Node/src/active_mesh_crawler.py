#!/usr/bin/env python3
"""
bitconnectPython Dual-Chain Light-Node — Persistent Watch Ring & Scout Pool Engine
Strictly in-process, memory-only, watch-only, zero remote calls, zero disk writes.
"""

from __future__ import annotations

from collections import Counter, deque
from dataclasses import dataclass
import ipaddress
import os
import select
import socket
import statistics
import struct
import threading
import time

import light_headers_probe as probe

SCHEMA_VERSION = probe.SCHEMA_VERSION
MAX_LOCATORS = 16
MAX_UNIQUE_BLOCKS = 256
MAX_GOSSIP_PER_CYCLE = 512
HEARTBEAT_INTERVAL_S = 15.0
STALE_PONG_TIMEOUT_S = 150.0
PREFIX_BACKOFF_S = 180.0


def network_prefix(ip_text: str) -> str | None:
    try:
        addr = ipaddress.ip_address(ip_text)
    except ValueError:
        return None
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped:
        addr = addr.ipv4_mapped
    if (
        addr.is_loopback
        or addr.is_private
        or addr.is_link_local
        or addr.is_multicast
        or addr.is_unspecified
        or addr.is_reserved
    ):
        return None
    if isinstance(addr, ipaddress.IPv4Address):
        return str(ipaddress.ip_network(f"{addr}/24", strict=False))
    return str(ipaddress.ip_network(f"{addr}/48", strict=False))


@dataclass
class PeerReputation:
    ip: str
    port: int
    is_ipv6: bool
    handshake_streak: int = 0
    failures: int = 0
    rtt_ms: float = 999.0
    height: int | None = None
    clock_skew_s: int | None = None
    protocol_version: int | None = None
    last_seen_monotonic: float = 0.0

    def score(self, quorum_height: int | None, prefix_peer_count: int) -> float:
        streak_pts = min(self.handshake_streak, 12) * 15.0
        rtt_pts = max(0.0, 40.0 - (self.rtt_ms / 15.0))
        height_pts = 0.0
        if quorum_height is not None and self.height is not None:
            diff = abs(self.height - quorum_height)
            height_pts = 30.0 if diff == 0 else max(0.0, 20.0 - diff)
        diversity_bonus = 18.0 if prefix_peer_count <= 1 else max(0.0, 12.0 - (prefix_peer_count * 4.0))
        penalty = self.failures * 30.0
        return streak_pts + rtt_pts + height_pts + diversity_bonus - penalty


@dataclass
class _WatchSocket:
    ip: str
    port: int
    is_ipv6: bool
    sock: socket.socket
    connected_at: float
    buf: bytearray = None  # type: ignore[assignment]
    out_buf: bytearray = None  # type: ignore[assignment]
    height: int | None = None
    clock_skew_s: int | None = None
    protocol_version: int | None = None
    rtt_ms: float = 0.0
    last_ping_sent: float = 0.0
    last_pong_at: float = 0.0
    missed_heartbeats: int = 0

    def __post_init__(self) -> None:
        if self.buf is None:
            self.buf = bytearray()
        if self.out_buf is None:
            self.out_buf = bytearray()


def _flush_socket_out(ws: _WatchSocket) -> None:
    while ws.out_buf:
        try:
            sent = ws.sock.send(ws.out_buf)
            if sent <= 0:
                raise EOFError("socket closed on write")
            del ws.out_buf[:sent]
        except BlockingIOError:
            break


class ActiveMeshWatcher:
    def __init__(
        self,
        poll_interval: float = 20.0,
        pool_size: int = 12,
        max_known_peers: int = 512,
        watch_ring_target: int = 4,
        degraded_grace_cycles: int = 3,
    ) -> None:
        self.poll_interval = poll_interval
        self.pool_size = pool_size
        self.max_known_peers = max_known_peers
        self.watch_ring_target = watch_ring_target
        self.degraded_grace_cycles = degraded_grace_cycles

        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._peer_queue: dict[str, deque[tuple[str, int]]] = {"bcc": deque(), "bccx": deque()}
        self._seen_peers: dict[str, set[tuple[str, int]]] = {"bcc": set(), "bccx": set()}
        self._reputation: dict[str, dict[tuple[str, int], PeerReputation]] = {"bcc": {}, "bccx": {}}
        self._watch_ring: dict[str, list[_WatchSocket]] = {"bcc": [], "bccx": []}
        self._watch_reconnects: dict[str, int] = {"bcc": 0, "bccx": 0}
        self._prefix_backoff: dict[str, float] = {}
        self._locator_history: dict[str, list[str]] = {"bcc": [], "bccx": []}
        self._unique_blocks: dict[str, deque[str]] = {
            "bcc": deque(maxlen=MAX_UNIQUE_BLOCKS),
            "bccx": deque(maxlen=MAX_UNIQUE_BLOCKS),
        }
        self._unique_block_set: dict[str, set[str]] = {"bcc": set(), "bccx": set()}
        self._last_block_inv_monotonic: dict[str, float | None] = {"bcc": None, "bccx": None}
        self._fail_streaks: dict[str, int] = {"bcc": 0, "bccx": 0}
        self._threads: list[threading.Thread] = []

        now = time.time()
        self._snapshots: dict[str, probe.ChainSnapshot] = {
            chain: probe.ChainSnapshot(
                schema_version=SCHEMA_VERSION,
                chain=chain,
                sequence=0,
                phase="crawling",
                freshness="held_in_memory",
                port=probe.CHAINS[chain]["port"],
                protocols=[probe.CHAINS[chain]["protocol_version"]],
                observed_at=now,
            )
            for chain in ("bcc", "bccx")
        }

    def _prune_backoff(self, now_monotonic: float) -> None:
        expired = [prefix for prefix, until in self._prefix_backoff.items() if until <= now_monotonic]
        for prefix in expired:
            del self._prefix_backoff[prefix]

    def _record_unique_blocks(self, chain: str, hashes: list[str]) -> int:
        added = 0
        now_m = time.monotonic()
        with self._lock:
            dq = self._unique_blocks[chain]
            seen = self._unique_block_set[chain]
            for h in hashes:
                if h and len(h) == 64 and h not in seen:
                    if len(dq) == dq.maxlen:
                        evicted = dq[0]
                        seen.discard(evicted)
                    dq.append(h)
                    seen.add(h)
                    added += 1
            if added > 0:
                self._last_block_inv_monotonic[chain] = now_m
        return added

    def _ranked_reputations(self, chain: str) -> list[PeerReputation]:
        with self._lock:
            reps = list(self._reputation[chain].values())
            quorum = self._snapshots[chain].height_quorum
        prefix_counts = Counter(network_prefix(r.ip) or r.ip for r in reps if r.handshake_streak > 0)
        return sorted(
            reps,
            key=lambda r: r.score(quorum, prefix_counts.get(network_prefix(r.ip) or r.ip, 1)),
            reverse=True,
        )

    def _enqueue_peers(self, chain: str, entries: list[tuple[str, int]], default_port: int) -> None:
        with self._lock:
            seen = self._seen_peers[chain]
            queue = self._peer_queue[chain]
            for ip, port in entries[:MAX_GOSSIP_PER_CYCLE]:
                resolved_port = port if 0 < port <= 65535 else default_port
                if resolved_port != default_port:
                    continue
                key = (ip, resolved_port)
                if key not in seen and len(seen) < self.max_known_peers:
                    seen.add(key)
                    queue.append(key)

    def _build_scout_candidates(self, chain: str, port: int) -> list[tuple[str, int, int, int, tuple]]:
        now_monotonic = time.monotonic()
        combined: list[tuple[str, int, int, int, tuple]] = []
        seen: set[tuple] = set()

        ranked = self._ranked_reputations(chain)
        with self._lock:
            self._prune_backoff(now_monotonic)
            queued = list(self._peer_queue[chain])
            backoff_snapshot = dict(self._prefix_backoff)

        ordered_keys = [(r.ip, r.port) for r in ranked[:6]] + queued[:16] + [(r.ip, r.port) for r in ranked[6:10]]
        for ip, p in ordered_keys:
            prefix = network_prefix(ip)
            if prefix and backoff_snapshot.get(prefix, 0.0) > now_monotonic:
                continue
            family = socket.AF_INET6 if ":" in ip else socket.AF_INET
            sockaddr = (ip, p, 0, 0) if family == socket.AF_INET6 else (ip, p)
            key = (family, ip, p)
            if key not in seen:
                seen.add(key)
                combined.append((ip, family, socket.SOCK_STREAM, socket.IPPROTO_TCP, sockaddr))

        if len(combined) < self.pool_size:
            bootstrap = probe.resolve_hosts_cached(probe.BOOTSTRAP_HOSTS, port)
            for ip, family, socktype, proto_num, sockaddr in bootstrap:
                prefix = network_prefix(ip)
                if prefix and backoff_snapshot.get(prefix, 0.0) > now_monotonic:
                    continue
                key = (family, ip, port)
                if key not in seen:
                    seen.add(key)
                    combined.append((ip, family, socktype, proto_num, sockaddr))

        return combined

    def _open_watch_socket(self, chain: str, ip: str, port: int) -> _WatchSocket | None:
        cfg = probe.CHAINS[chain]
        magic = cfg["magic"]
        proto = cfg["protocol_version"]
        ua = cfg["user_agent"]
        family = socket.AF_INET6 if ":" in ip else socket.AF_INET
        sockaddr = (ip, port, 0, 0) if family == socket.AF_INET6 else (ip, port)
        try:
            sock, rtt_ms = probe.connect_socket(family, socket.SOCK_STREAM, socket.IPPROTO_TCP, sockaddr, timeout=3.5)
            sock.sendall(probe.build_message(magic, "version", probe.build_version_payload(proto, ua)))
            sock.settimeout(3.0)
            got_ver = got_ack = False
            height = skew = pver = None
            now_epoch = int(time.time())
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline and not (got_ver and got_ack):
                cmd, payload = probe.read_message(sock, magic)
                if cmd == "version":
                    got_ver = True
                    if len(payload) >= 84:
                        pver = struct.unpack_from("<i", payload, 0)[0]
                        raw_ts = struct.unpack_from("<q", payload, 12)[0]
                        skew = int(raw_ts - now_epoch)
                        ua_len, pos = probe.read_varint(memoryview(payload), 80)
                        if pos + ua_len + 4 <= len(payload):
                            height = struct.unpack_from("<i", payload, pos + ua_len)[0]
                    sock.sendall(probe.build_message(magic, "verack", b""))
                elif cmd == "verack":
                    got_ack = True
            if not got_ver:
                sock.close()
                return None
            sock.sendall(probe.build_message(magic, "getaddr", b""))
            sock.setblocking(False)
            now_m = time.monotonic()
            return _WatchSocket(
                ip=ip,
                port=port,
                is_ipv6=(family == socket.AF_INET6),
                sock=sock,
                connected_at=now_m,
                height=height,
                clock_skew_s=skew,
                protocol_version=pver,
                rtt_ms=rtt_ms,
                last_ping_sent=now_m,
                last_pong_at=now_m,
            )
        except Exception:
            return None

    def _service_watch_ring(self, chain: str) -> list[str]:
        cfg = probe.CHAINS[chain]
        magic = cfg["magic"]
        port = cfg["port"]
        announced: list[str] = []
        discovered: list[tuple[str, int]] = []

        with self._lock:
            ring = list(self._watch_ring[chain])

        alive: list[_WatchSocket] = []
        now_m = time.monotonic()
        for ws in ring:
            try:
                if (now_m - ws.last_pong_at) > STALE_PONG_TIMEOUT_S:
                    raise TimeoutError("stale pong heartbeat")
                if now_m - ws.last_ping_sent >= HEARTBEAT_INTERVAL_S:
                    nonce = struct.pack("<Q", int(now_m * 1000) & 0xFFFFFFFFFFFFFFFF)
                    ws.out_buf.extend(probe.build_message(magic, "ping", nonce))
                    ws.last_ping_sent = now_m
                _flush_socket_out(ws)
                want_write = [ws.sock] if ws.out_buf else []
                readable, writable, _ = select.select([ws.sock], want_write, [], 0.05)
                if writable:
                    _flush_socket_out(ws)
                if readable:
                    chunk = ws.sock.recv(65536)
                    if not chunk:
                        raise EOFError("closed")
                    ws.buf.extend(chunk)
                    while len(ws.buf) >= probe.MSG_HDR_STRUCT.size:
                        magic_int, cmd_raw, length, checksum = probe.MSG_HDR_STRUCT.unpack_from(ws.buf, 0)
                        if struct.pack("<I", magic_int) != magic or length > 4 * 1024 * 1024:
                            raise ValueError("bad frame")
                        total = probe.MSG_HDR_STRUCT.size + length
                        if len(ws.buf) < total:
                            break
                        payload = bytes(ws.buf[probe.MSG_HDR_STRUCT.size : total])
                        del ws.buf[:total]
                        if probe.double_sha256(payload)[:4] != checksum:
                            continue
                        cmd = cmd_raw.split(b"\x00", 1)[0].decode("ascii", errors="replace")
                        if cmd == "ping" and len(payload) >= 8:
                            ws.out_buf.extend(probe.build_message(magic, "pong", payload[:8]))
                            _flush_socket_out(ws)
                        elif cmd == "pong":
                            ws.last_pong_at = now_m
                        elif cmd == "addr":
                            discovered.extend(probe.parse_addr_entries(payload, port)[:MAX_GOSSIP_PER_CYCLE])
                        elif cmd == "inv":
                            announced.extend(probe.parse_inv_blocks(payload))
                ws.missed_heartbeats = 0
                alive.append(ws)
            except BlockingIOError:
                alive.append(ws)
            except Exception:
                ws.missed_heartbeats += 1
                try:
                    ws.sock.close()
                except Exception:
                    pass
                with self._lock:
                    self._watch_reconnects[chain] += 1
                    rep = self._reputation[chain].get((ws.ip, ws.port))
                    if rep:
                        rep.failures += 1
                        rep.handshake_streak = max(0, rep.handshake_streak - 2)

        if discovered:
            self._enqueue_peers(chain, discovered, port)

        if len(alive) < self.watch_ring_target:
            existing = {(w.ip, w.port) for w in alive}
            used_prefixes = {network_prefix(w.ip) for w in alive if network_prefix(w.ip)}
            candidates = self._ranked_reputations(chain)
            for rep in candidates:
                if len(alive) >= self.watch_ring_target:
                    break
                key = (rep.ip, rep.port)
                pref = network_prefix(rep.ip)
                if key in existing or (pref and pref in used_prefixes):
                    continue
                ws = self._open_watch_socket(chain, rep.ip, rep.port)
                if ws:
                    alive.append(ws)
                    existing.add(key)
                    if pref:
                        used_prefixes.add(pref)
            for rep in candidates:
                if len(alive) >= self.watch_ring_target:
                    break
                key = (rep.ip, rep.port)
                if key in existing:
                    continue
                ws = self._open_watch_socket(chain, rep.ip, rep.port)
                if ws:
                    alive.append(ws)
                    existing.add(key)

        with self._lock:
            self._watch_ring[chain] = alive

        return announced

    def _record_locators(self, chain: str, hashes: list[str]) -> None:
        with self._lock:
            history = self._locator_history[chain]
            for h in reversed(hashes):
                if h and len(h) == 64:
                    if h in history:
                        history.remove(h)
                    history.insert(0, h)
            del history[MAX_LOCATORS:]

    def _publish(self, chain: str, snap: probe.ChainSnapshot) -> None:
        now = time.time()
        with self._lock:
            prev = self._snapshots[chain]
            seq = prev.sequence + 1
            known_count = max(snap.peers_known, len(self._seen_peers[chain]), prev.peers_known)

            if snap.freshness == "held_in_memory" and snap.phase == "crawling":
                connected = prev.peers_connected
                ipv4 = prev.ipv4_connected
                ipv6 = prev.ipv6_connected
                ring_active = len(self._watch_ring[chain])
            elif snap.phase == "degraded":
                connected = 0
                ipv4 = ipv6 = 0
                ring_active = len(self._watch_ring[chain])
            else:
                connected = snap.peers_connected
                ipv4 = snap.ipv4_connected
                ipv6 = snap.ipv6_connected
                ring_active = snap.watch_ring_active

            protocols = sorted(set(prev.protocols) | set(snap.protocols))
            height_quorum = snap.height_quorum if snap.height_quorum is not None else prev.height_quorum
            height_spread = snap.height_spread if snap.height_quorum is not None else prev.height_spread
            quorum_samples = snap.quorum_samples if snap.height_quorum is not None else prev.quorum_samples
            prefixes = snap.unique_prefixes if snap.unique_prefixes > 0 else prev.unique_prefixes
            concentration = snap.prefix_concentration if snap.unique_prefixes > 0 else prev.prefix_concentration
            rtt = snap.round_trip_median_ms if snap.round_trip_median_ms is not None else prev.round_trip_median_ms
            skew = snap.max_clock_skew_seconds if snap.max_clock_skew_seconds is not None else prev.max_clock_skew_seconds
            announced_hash = snap.announced_block_hash or prev.announced_block_hash

            if snap.headers_linked and snap.total_header_pairs > 0:
                linked_pairs = snap.anchored_header_pairs
                total_pairs = snap.total_header_pairs
                headers_linked = True
                verified_tip = snap.verified_tip_hash
            else:
                linked_pairs = prev.anchored_header_pairs
                total_pairs = prev.total_header_pairs
                headers_linked = prev.headers_linked
                verified_tip = prev.verified_tip_hash

            self._snapshots[chain] = probe.ChainSnapshot(
                schema_version=SCHEMA_VERSION,
                chain=chain,
                sequence=seq,
                phase=snap.phase,
                freshness=snap.freshness,
                port=prev.port,
                protocols=protocols,
                peers_known=known_count,
                peers_connected=connected,
                watch_ring_active=ring_active,
                watch_ring_uptime_median_s=snap.watch_ring_uptime_median_s,
                watch_ring_reconnects=self._watch_reconnects[chain],
                ipv4_connected=ipv4,
                ipv6_connected=ipv6,
                unique_prefixes=prefixes,
                prefix_concentration=concentration,
                height_quorum=height_quorum,
                height_spread=height_spread,
                quorum_samples=quorum_samples,
                round_trip_median_ms=rtt,
                max_clock_skew_seconds=skew,
                unique_blocks_announced=len(self._unique_block_set[chain]),
                fresh_block_announced=snap.fresh_block_announced,
                last_block_inv_age_s=snap.last_block_inv_age_s,
                anchored_header_pairs=linked_pairs,
                total_header_pairs=total_pairs,
                headers_linked=headers_linked,
                verified_tip_hash=verified_tip,
                announced_block_hash=announced_hash,
                observed_at=now,
                last_error=snap.last_error,
            )

    def _run_chain(self, chain: str) -> None:
        cfg = probe.CHAINS[chain]
        port = cfg["port"]
        protocol_version = cfg["protocol_version"]
        magic = cfg["magic"]
        user_agent = cfg["user_agent"]
        min_timestamp = int(cfg["minimum_live_timestamp"])
        workers = min(8, max(2, os.cpu_count() or 4))

        while not self._stop.is_set():
            ring_announced = self._service_watch_ring(chain)
            added_ring = self._record_unique_blocks(chain, ring_announced) if ring_announced else 0
            if ring_announced:
                self._record_locators(chain, ring_announced)

            candidates = self._build_scout_candidates(chain, port)
            with self._lock:
                known_now = len(self._seen_peers[chain])
                locators = list(self._locator_history[chain][:8])

            self._publish(
                chain,
                probe.ChainSnapshot(
                    schema_version=SCHEMA_VERSION,
                    chain=chain,
                    sequence=0,
                    phase="crawling",
                    freshness="held_in_memory",
                    port=port,
                    protocols=[protocol_version],
                    peers_known=known_now,
                ),
            )

            samples, headers, digests = probe.run_parallel_peer_pool(
                candidates=candidates,
                port=port,
                magic=magic,
                protocol_version=protocol_version,
                user_agent=user_agent,
                pool_size=self.pool_size,
                timeout=3.8,
                locators_hex=locators or None,
                workers=workers,
            )

            discovered: list[tuple[str, int]] = []
            scout_blocks: list[str] = []
            live_samples: list[probe.PeerSample] = []
            now_m = time.monotonic()

            for sample in samples:
                if sample.gossip_peers:
                    discovered.extend(sample.gossip_peers[:MAX_GOSSIP_PER_CYCLE])
                if sample.announced_blocks:
                    scout_blocks.extend(sample.announced_blocks)
                key = (sample.ip, sample.port)
                with self._lock:
                    rep = self._reputation[chain].get(key)
                    if rep is None:
                        rep = PeerReputation(ip=sample.ip, port=sample.port, is_ipv6=sample.is_ipv6)
                        self._reputation[chain][key] = rep
                    if sample.handshake_ok:
                        rep.handshake_streak += 1
                        rep.failures = 0
                        rep.rtt_ms = sample.round_trip_ms or rep.rtt_ms
                        rep.height = sample.height or rep.height
                        rep.clock_skew_s = sample.clock_skew_seconds
                        rep.protocol_version = sample.protocol_version or rep.protocol_version
                        rep.last_seen_monotonic = now_m
                        live_samples.append(sample)
                    else:
                        rep.failures += 1
                        if sample.error and not sample.tcp_ok:
                            prefix = network_prefix(sample.ip)
                            if prefix:
                                self._prefix_backoff[prefix] = now_m + PREFIX_BACKOFF_S

            if discovered:
                self._enqueue_peers(chain, discovered, port)

            added_scout = self._record_unique_blocks(chain, scout_blocks)
            fresh_block_seen = (added_ring + added_scout) > 0
            all_hashes = list(ring_announced) + scout_blocks
            if all_hashes:
                self._record_locators(chain, all_hashes)

            with self._lock:
                ring_peers = list(self._watch_ring[chain])
                last_inv_m = self._last_block_inv_monotonic[chain]
            last_inv_age = round(now_m - last_inv_m, 1) if last_inv_m is not None else None
            uptimes = [max(0.0, now_m - w.connected_at) for w in ring_peers]
            uptime_med = round(statistics.median(uptimes), 1) if uptimes else None

            combined_heights = [s.height for s in live_samples if isinstance(s.height, int) and s.height > 0]
            combined_heights += [w.height for w in ring_peers if isinstance(w.height, int) and w.height > 0]
            rtts = [s.round_trip_ms for s in live_samples if isinstance(s.round_trip_ms, (int, float))]
            rtts += [w.rtt_ms for w in ring_peers if w.rtt_ms > 0]
            skews = [abs(s.clock_skew_seconds) for s in live_samples if isinstance(s.clock_skew_seconds, int)]
            skews += [abs(w.clock_skew_s) for w in ring_peers if isinstance(w.clock_skew_s, int)]

            unique_live_keys = {(s.ip, s.port) for s in live_samples} | {(w.ip, w.port) for w in ring_peers}
            ipv4_conn = sum(1 for ip, _p in unique_live_keys if ":" not in ip)
            ipv6_conn = sum(1 for ip, _p in unique_live_keys if ":" in ip)
            prefix_counts = Counter(p for ip, _p in unique_live_keys for p in (network_prefix(ip),) if p)
            prefixes_total = len(prefix_counts)
            concentration = (
                round(max(prefix_counts.values()) / max(1, len(unique_live_keys)), 2)
                if prefix_counts
                else 0.0
            )
            protocols = sorted(
                {protocol_version}
                | {s.protocol_version for s in live_samples if isinstance(s.protocol_version, int)}
                | {w.protocol_version for w in ring_peers if isinstance(w.protocol_version, int)}
            )

            linked_pairs = sum(1 for i in range(1, len(headers)) if headers[i][4:36] == digests[i - 1])
            total_pairs = max(0, len(headers) - 1)
            timestamps = [struct.unpack_from("<I", h, 68)[0] for h in headers if struct.unpack_from("<I", h, 68)[0] > 0]
            max_ts = max(timestamps) if timestamps else None
            tip_hash = digests[-1][::-1].hex() if digests else None

            if locators and headers and max_ts and max_ts >= min_timestamp and total_pairs > 0 and linked_pairs == total_pairs:
                headers_linked = True
                if tip_hash:
                    self._record_locators(chain, [tip_hash])
            else:
                linked_pairs = total_pairs = 0
                headers_linked = False
                tip_hash = None

            announced_hash = (all_hashes[-1] if all_hashes else None)

            if not unique_live_keys:
                self._fail_streaks[chain] += 1
                err = next((s.error for s in samples if s.error), "No handshaked peers")
                phase = "degraded" if self._fail_streaks[chain] >= self.degraded_grace_cycles else "crawling"
                freshness = "degraded" if phase == "degraded" else "held_in_memory"
                self._publish(
                    chain,
                    probe.ChainSnapshot(
                        schema_version=SCHEMA_VERSION,
                        chain=chain,
                        sequence=0,
                        phase=phase,
                        freshness=freshness,
                        port=port,
                        protocols=protocols,
                        peers_known=len(self._seen_peers[chain]),
                        peers_connected=0,
                        watch_ring_active=len(ring_peers),
                        watch_ring_uptime_median_s=uptime_med,
                        unique_prefixes=prefixes_total,
                        prefix_concentration=concentration,
                        fresh_block_announced=fresh_block_seen,
                        last_block_inv_age_s=last_inv_age,
                        announced_block_hash=announced_hash,
                        last_error=err,
                    ),
                )
            else:
                self._fail_streaks[chain] = 0
                self._publish(
                    chain,
                    probe.ChainSnapshot(
                        schema_version=SCHEMA_VERSION,
                        chain=chain,
                        sequence=0,
                        phase="live",
                        freshness="live_sample",
                        port=port,
                        protocols=protocols,
                        peers_known=len(self._seen_peers[chain]),
                        peers_connected=len(unique_live_keys),
                        watch_ring_active=len(ring_peers),
                        watch_ring_uptime_median_s=uptime_med,
                        ipv4_connected=ipv4_conn,
                        ipv6_connected=ipv6_conn,
                        unique_prefixes=prefixes_total,
                        prefix_concentration=concentration,
                        height_quorum=int(statistics.median(combined_heights)) if combined_heights else None,
                        height_spread=(max(combined_heights) - min(combined_heights)) if len(combined_heights) >= 2 else 0,
                        quorum_samples=len(combined_heights),
                        round_trip_median_ms=round(statistics.median(rtts), 1) if rtts else None,
                        max_clock_skew_seconds=max(skews) if skews else None,
                        fresh_block_announced=fresh_block_seen,
                        last_block_inv_age_s=last_inv_age,
                        anchored_header_pairs=linked_pairs,
                        total_header_pairs=total_pairs,
                        headers_linked=headers_linked,
                        verified_tip_hash=tip_hash,
                        announced_block_hash=announced_hash,
                        observed_at=time.time(),
                    ),
                )

            if self._stop.wait(self.poll_interval):
                break

    def start(self) -> None:
        self._stop.clear()
        self._threads = [
            threading.Thread(target=self._run_chain, args=(chain,), name=f"mesh-{chain}", daemon=True)
            for chain in ("bcc", "bccx")
        ]
        for thread in self._threads:
            thread.start()

    def stop(self) -> None:
        self._stop.set()
        for chain in ("bcc", "bccx"):
            with self._lock:
                ring = list(self._watch_ring[chain])
                self._watch_ring[chain] = []
            for ws in ring:
                try:
                    ws.sock.close()
                except Exception:
                    pass
        for thread in self._threads:
            thread.join(timeout=2.0)

    def snapshots(self) -> dict[str, probe.ChainSnapshot]:
        with self._lock:
            return dict(self._snapshots)


class ReadOnlyTelemetryFacade:
    """Minimal, read-only in-process facade for downstream games and apps."""

    def __init__(self, watcher: ActiveMeshWatcher) -> None:
        self._watcher = watcher

    def snapshot(self, chain: str) -> probe.ChainSnapshot | None:
        return self._watcher.snapshots().get(chain)

    def is_chain_ready(self, chain: str, min_samples: int = 1) -> bool:
        snap = self.snapshot(chain)
        if snap is None:
            return False
        return (
            snap.phase == "live"
            and snap.freshness == "live_sample"
            and snap.quorum_samples >= min_samples
            and snap.height_quorum is not None
        )

    def as_dict(self) -> dict[str, dict[str, object]]:
        out: dict[str, dict[str, object]] = {}
        for chain, snap in self._watcher.snapshots().items():
            out[chain] = {
                "schema_version": snap.schema_version,
                "release_version": probe.RELEASE_VERSION,
                "chain": snap.chain,
                "sequence": snap.sequence,
                "phase": snap.phase,
                "freshness": snap.freshness,
                "peers_connected": snap.peers_connected,
                "watch_ring_active": snap.watch_ring_active,
                "quorum_samples": snap.quorum_samples,
                "height_quorum": snap.height_quorum,
                "height_spread": snap.height_spread,
                "unique_blocks_announced": snap.unique_blocks_announced,
                "fresh_block_announced": snap.fresh_block_announced,
                "last_block_inv_age_s": snap.last_block_inv_age_s,
                "headers_linked": snap.headers_linked,
                "verified_tip_hash": snap.verified_tip_hash,
                "announced_block_hash": snap.announced_block_hash,
            }
        return out
