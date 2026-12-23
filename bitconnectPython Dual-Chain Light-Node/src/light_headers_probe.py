#!/usr/bin/env python3
"""
bitconnectPython Dual-Chain Light-Node
RAM-only, watch-only, zero remote calls, zero disk writes.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
import hashlib
import socket
import struct
import threading
import time

RELEASE_VERSION = "2.4"
SCHEMA_VERSION = 2
USER_AGENT = f"/bitconnectPython-LightNode:{RELEASE_VERSION}/"

HEADER_LEN = 80
MSG_HDR_STRUCT = struct.Struct("<I12sI4s")

CHAINS = {
    "bcc": {
        "label": "BitConnect BCC",
        "port": 9239,
        "magic": bytes.fromhex("325e6f86"),
        "protocol_version": 60013,
        "user_agent": USER_AGENT,
        "minimum_live_timestamp": 1451606400,
    },
    "bccx": {
        "label": "BitConnectX BCCX",
        "port": 33089,
        "magic": bytes.fromhex("b8087209"),
        "protocol_version": 60013,
        "user_agent": USER_AGENT,
        "minimum_live_timestamp": 1546300800,
    },
}

BOOTSTRAP_HOSTS = ["chainconnect.network", "198.211.115.116", "159.65.9.178"]

_DNS_CACHE: dict[tuple[str, int], tuple[float, list[tuple[str, int, int, int, tuple]]]] = {}
_DNS_LOCK = threading.Lock()


def double_sha256(data: bytes) -> bytes:
    return hashlib.sha256(hashlib.sha256(data).digest()).digest()


def scrypt_digest(data: bytes) -> bytes:
    return hashlib.scrypt(data, salt=data, n=1024, r=1, p=1, dklen=32)


def encode_varint(value: int) -> bytes:
    if value < 0xFD:
        return struct.pack("<B", value)
    if value <= 0xFFFF:
        return b"\xfd" + struct.pack("<H", value)
    if value <= 0xFFFFFFFF:
        return b"\xfe" + struct.pack("<I", value)
    return b"\xff" + struct.pack("<Q", value)


def read_varint(buf: memoryview, offset: int) -> tuple[int, int]:
    if offset >= len(buf):
        raise ValueError("Varint out of bounds")
    first = buf[offset]
    offset += 1
    if first < 0xFD:
        return first, offset
    if first == 0xFD and offset + 2 <= len(buf):
        return struct.unpack_from("<H", buf, offset)[0], offset + 2
    if first == 0xFE and offset + 4 <= len(buf):
        return struct.unpack_from("<I", buf, offset)[0], offset + 4
    if first == 0xFF and offset + 8 <= len(buf):
        return struct.unpack_from("<Q", buf, offset)[0], offset + 8
    raise ValueError("Truncated varint")


def build_message(magic: bytes, command: str, payload: bytes) -> bytes:
    cmd = command.encode("ascii").ljust(12, b"\x00")[:12]
    checksum = double_sha256(payload)[:4]
    return MSG_HDR_STRUCT.pack(struct.unpack("<I", magic)[0], cmd, len(payload), checksum) + payload


def recv_exact(sock: socket.socket, length: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < length:
        chunk = sock.recv(length - len(chunks))
        if not chunk:
            raise EOFError("Peer closed connection")
        chunks.extend(chunk)
    return bytes(chunks)


def read_message(sock: socket.socket, expected_magic: bytes) -> tuple[str, bytes]:
    hdr = recv_exact(sock, MSG_HDR_STRUCT.size)
    magic_int, cmd_raw, length, checksum = MSG_HDR_STRUCT.unpack(hdr)
    if struct.pack("<I", magic_int) != expected_magic:
        raise ValueError("Magic mismatch")
    if length > 4 * 1024 * 1024:
        raise ValueError("Payload too large")
    payload = recv_exact(sock, length) if length else b""
    if double_sha256(payload)[:4] != checksum:
        raise ValueError("Checksum mismatch")
    return cmd_raw.split(b"\x00", 1)[0].decode("ascii", errors="replace"), payload


def resolve_hosts_cached(hosts: list[str], port: int, ttl_seconds: float = 120.0) -> list[tuple[str, int, int, int, tuple]]:
    results: list[tuple[str, int, int, int, tuple]] = []
    seen: set[tuple] = set()
    now = time.monotonic()
    for host in hosts:
        key = (host, port)
        with _DNS_LOCK:
            cached = _DNS_CACHE.get(key)
        if cached and (now - cached[0]) < ttl_seconds:
            entries = cached[1]
        else:
            try:
                infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
            except OSError:
                continue
            entries = []
            for family, socktype, proto, _canon, sockaddr in infos:
                ip = sockaddr[0].split("%", 1)[0]
                entries.append((ip, family, socktype, proto, sockaddr))
            with _DNS_LOCK:
                _DNS_CACHE[key] = (now, entries)
        for ip, family, socktype, proto, sockaddr in entries:
            dedup_key = (family, ip, port)
            if dedup_key not in seen:
                seen.add(dedup_key)
                results.append((ip, family, socktype, proto, sockaddr))
    return results


def connect_socket(family: int, socktype: int, proto: int, sockaddr: tuple, timeout: float) -> tuple[socket.socket, float]:
    started = time.monotonic()
    sock = socket.socket(family, socktype, proto)
    sock.settimeout(timeout)
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except OSError:
        pass
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
    except OSError:
        pass
    try:
        sock.connect(sockaddr)
        return sock, round((time.monotonic() - started) * 1000.0, 1)
    except Exception:
        sock.close()
        raise


def build_version_payload(protocol_version: int, user_agent: str) -> bytes:
    now = int(time.time())
    empty_netaddr = struct.pack("<Q16sH", 0, b"\x00" * 16, 0)
    ua = user_agent.encode("utf-8")
    return (
        struct.pack("<iQQ", protocol_version, 0, now)
        + empty_netaddr
        + empty_netaddr
        + struct.pack("<Q", int.from_bytes(b"BCPYLT\x00\x00", "little"))
        + encode_varint(len(ua))
        + ua
        + struct.pack("<iB", 0, 0)
    )


def build_getheaders_payload(protocol_version: int, locators_hex: list[str]) -> bytes:
    locs = locators_hex or ["00" * 32]
    body = struct.pack("<I", protocol_version) + encode_varint(len(locs))
    for h in locs:
        body += bytes.fromhex(h)[::-1]
    body += b"\x00" * 32
    return body


def parse_addr_entries(payload: bytes, default_port: int) -> list[tuple[str, int]]:
    if not payload:
        return []
    view = memoryview(payload)
    try:
        count, off = read_varint(view, 0)
    except Exception:
        return []
    entries: list[tuple[str, int]] = []
    limit = min(int(count), 512)
    for _ in range(limit):
        if off + 30 > len(view):
            break
        raw_ip = bytes(view[off + 12 : off + 28])
        raw_port = struct.unpack_from(">H", view, off + 28)[0]
        off += 30
        port = raw_port if 0 < raw_port <= 65535 else default_port
        try:
            if raw_ip.startswith(b"\x00" * 10 + b"\xff\xff"):
                ip = socket.inet_ntoa(raw_ip[12:16])
            else:
                ip = socket.inet_ntop(socket.AF_INET6, raw_ip)
            entries.append((ip, port))
        except OSError:
            continue
    return entries


def parse_inv_blocks(payload: bytes, max_items: int = 64) -> list[str]:
    if not payload:
        return []
    view = memoryview(payload)
    blocks: list[str] = []
    try:
        count, off = read_varint(view, 0)
        for _ in range(min(int(count), max_items)):
            if off + 36 > len(view):
                break
            item_type = struct.unpack_from("<I", view, off)[0]
            item_hash = bytes(view[off + 4 : off + 36])[::-1].hex()
            off += 36
            if item_type == 2:
                blocks.append(item_hash)
    except Exception:
        return []
    return blocks


def parse_headers_raw(payload: bytes, max_headers: int) -> list[bytes]:
    view = memoryview(payload)
    try:
        count, offset = read_varint(view, 0)
    except Exception:
        return []
    if count <= 0:
        return []
    remaining = len(view) - offset
    stride = (
        (remaining // count)
        if (remaining % count == 0 and remaining // count == HEADER_LEN + 2)
        else 0
    )
    headers: list[bytes] = []
    cur = offset
    for _ in range(min(count, max_headers)):
        if cur + HEADER_LEN > len(view):
            break
        headers.append(bytes(view[cur : cur + HEADER_LEN]))
        if stride:
            cur += stride
        else:
            cur += HEADER_LEN
            if cur >= len(view):
                break
            try:
                _tx, cur = read_varint(view, cur)
            except Exception:
                break
    return headers


@dataclass
class PeerSample:
    ip: str
    port: int
    is_ipv6: bool = False
    tcp_ok: bool = False
    handshake_ok: bool = False
    protocol_version: int | None = None
    height: int | None = None
    clock_skew_seconds: int | None = None
    round_trip_ms: float | None = None
    gossip_peers: list[tuple[str, int]] = field(default_factory=list)
    announced_blocks: list[str] = field(default_factory=list)
    error: str | None = None


@dataclass(frozen=True)
class ChainSnapshot:
    schema_version: int
    chain: str
    sequence: int
    phase: str
    freshness: str  # live_sample | held_in_memory | degraded
    port: int
    protocols: list[int] = field(default_factory=list)
    peers_known: int = 0
    peers_connected: int = 0
    watch_ring_active: int = 0
    watch_ring_uptime_median_s: float | None = None
    watch_ring_reconnects: int = 0
    ipv4_connected: int = 0
    ipv6_connected: int = 0
    unique_prefixes: int = 0
    prefix_concentration: float = 0.0
    height_quorum: int | None = None
    height_spread: int = 0
    quorum_samples: int = 0
    round_trip_median_ms: float | None = None
    max_clock_skew_seconds: int | None = None
    unique_blocks_announced: int = 0
    fresh_block_announced: bool = False
    last_block_inv_age_s: float | None = None
    anchored_header_pairs: int = 0
    total_header_pairs: int = 0
    headers_linked: bool = False
    verified_tip_hash: str | None = None
    announced_block_hash: str | None = None
    observed_at: float = 0.0
    last_error: str | None = None


def probe_peer_sample(
    ip: str,
    family: int,
    socktype: int,
    proto_num: int,
    sockaddr: tuple,
    port: int,
    magic: bytes,
    protocol_version: int,
    user_agent: str,
    timeout: float = 5.0,
    fetch_headers: bool = False,
    locators_hex: list[str] | None = None,
    workers: int = 4,
) -> tuple[PeerSample, list[bytes], list[bytes]]:
    sample = PeerSample(ip=ip, port=port, is_ipv6=(family == socket.AF_INET6 or ":" in ip))
    headers_raw: list[bytes] = []
    digests_memory: list[bytes] = []
    try:
        sock, conn_ms = connect_socket(family, socktype, proto_num, sockaddr, timeout)
        sample.tcp_ok = True
        sample.round_trip_ms = conn_ms
    except Exception as exc:
        sample.error = str(exc)
        return sample, headers_raw, digests_memory

    now_epoch = int(time.time())
    try:
        with sock:
            sock.sendall(build_message(magic, "version", build_version_payload(protocol_version, user_agent)))
            deadline = time.monotonic() + timeout
            got_version = got_ack = False
            while time.monotonic() < deadline and not (got_version and got_ack):
                cmd, payload = read_message(sock, magic)
                if cmd == "version":
                    got_version = True
                    if len(payload) >= 84:
                        sample.protocol_version = struct.unpack_from("<i", payload, 0)[0]
                        peer_ts = struct.unpack_from("<q", payload, 12)[0]
                        sample.clock_skew_seconds = int(peer_ts - now_epoch)
                        ua_len, pos = read_varint(memoryview(payload), 80)
                        if pos + ua_len + 4 <= len(payload):
                            sample.height = struct.unpack_from("<i", payload, pos + ua_len)[0]
                    sock.sendall(build_message(magic, "verack", b""))
                elif cmd == "verack":
                    got_ack = True
            sample.handshake_ok = got_version

            sock.sendall(build_message(magic, "getaddr", b""))
            if fetch_headers and locators_hex:
                sock.sendall(build_message(magic, "getheaders", build_getheaders_payload(protocol_version, locators_hex)))

            gossip_deadline = time.monotonic() + min(timeout, 5.5)
            while time.monotonic() < gossip_deadline:
                try:
                    cmd, payload = read_message(sock, magic)
                except TimeoutError:
                    break
                if cmd == "ping" and len(payload) >= 8:
                    sock.sendall(build_message(magic, "pong", payload[:8]))
                elif cmd == "addr":
                    sample.gossip_peers.extend(parse_addr_entries(payload, port))
                elif cmd == "inv":
                    sample.announced_blocks.extend(parse_inv_blocks(payload))
                elif cmd == "headers" and fetch_headers and locators_hex:
                    batch = parse_headers_raw(payload, 500)
                    if batch:
                        with ThreadPoolExecutor(max_workers=max(1, min(workers, 4))) as pool:
                            digests = list(pool.map(scrypt_digest, batch, chunksize=16))
                        headers_raw.extend(batch)
                        digests_memory.extend(digests)
                        break
    except Exception as exc:
        sample.error = str(exc)
    return sample, headers_raw, digests_memory


def run_parallel_peer_pool(
    candidates: list[tuple[str, int, int, int, tuple]],
    port: int,
    magic: bytes,
    protocol_version: int,
    user_agent: str,
    pool_size: int = 12,
    timeout: float = 5.0,
    locators_hex: list[str] | None = None,
    workers: int = 4,
) -> tuple[list[PeerSample], list[bytes], list[bytes]]:
    selected = candidates[: max(1, pool_size)]
    samples: list[PeerSample] = []
    best_headers: list[bytes] = []
    best_digests: list[bytes] = []

    with ThreadPoolExecutor(max_workers=min(len(selected), 12)) as pool:
        futures = {
            pool.submit(
                probe_peer_sample,
                ip,
                family,
                socktype,
                proto_num,
                sockaddr,
                port,
                magic,
                protocol_version,
                user_agent,
                timeout,
                fetch_headers=(idx < 4 and bool(locators_hex)),
                locators_hex=locators_hex,
                workers=workers,
            ): ip
            for idx, (ip, family, socktype, proto_num, sockaddr) in enumerate(selected)
        }
        for future in as_completed(futures):
            try:
                sample, headers, digests = future.result()
            except Exception as exc:
                sample = PeerSample(ip=futures[future], port=port, error=str(exc))
                headers, digests = [], []
            samples.append(sample)
            if len(headers) > len(best_headers):
                best_headers, best_digests = headers, digests

    return samples, best_headers, best_digests
