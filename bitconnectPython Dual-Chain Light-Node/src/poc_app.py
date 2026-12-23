#!/usr/bin/env python3
"""
bitconnectPython Dual-Chain Light-Node
RAM-Only · Watch-Only · Zero-RPC
"""

from __future__ import annotations

from pathlib import Path
import tkinter as tk
from tkinter import ttk

import active_mesh_crawler as mesh
import light_headers_probe as probe

APP_TITLE = "bitconnectPython Dual-Chain Light-Node"

BG_MAIN = "#090a0d"
BG_CARD = "#111318"
BG_BORDER = "#2b303b"
FG_TEXT = "#eef2f7"
FG_MUTED = "#9aa4b2"
ACCENT_BCC = "#f38b1c"
ACCENT_BCCX = "#2dd4bf"
ACCENT_WARN = "#f59e0b"

PHASE_TEXT = {
    "crawling": "Crawling network",
    "live": "Live",
    "degraded": "Degraded (holding memory)",
}


def _rounded_rect_points(x1: float, y1: float, x2: float, y2: float, r: float) -> list[float]:
    r = max(0.0, min(r, (x2 - x1) / 2.0, (y2 - y1) / 2.0))
    return [
        x1 + r, y1,
        x2 - r, y1,
        x2, y1,
        x2, y1 + r,
        x2, y2 - r,
        x2, y2,
        x2 - r, y2,
        x1 + r, y2,
        x1, y2,
        x1, y2 - r,
        x1, y1 + r,
        x1, y1,
    ]


class LightNodeApp:
    def __init__(self, root: tk.Tk) -> None:
        self.root = root
        self.root.title(APP_TITLE)
        self.root.configure(bg=BG_MAIN)

        self._assets_dir = self._resolve_assets_dir()
        self._photo_refs: list[tk.PhotoImage] = []
        self._icon_ref: tk.PhotoImage | None = None
        self._apply_app_icon()

        self.watcher = mesh.ActiveMeshWatcher(
            poll_interval=20.0,
            pool_size=12,
            max_known_peers=512,
            watch_ring_target=4,
            degraded_grace_cycles=3,
        )
        self.telemetry = mesh.ReadOnlyTelemetryFacade(self.watcher)
        self.bars: dict[str, ttk.Progressbar] = {}
        self.rows: dict[str, dict[str, tk.Label]] = {}
        self._last_label: dict[tuple[str, str], tuple[str, str]] = {}
        self._last_bar: dict[str, int] = {}

        self._build_ui()
        self._fit_and_lock()
        self.watcher.start()
        self.root.protocol("WM_DELETE_WINDOW", self.on_close)
        self._tick()

    def _resolve_assets_dir(self) -> Path:
        here = Path(__file__).resolve()
        for candidate in (here.parent.parent / "assets", here.parent / "assets", Path.cwd() / "assets"):
            if candidate.exists():
                return candidate
        return here.parent.parent / "assets"

    def _load_icon_photo(self, name: str, size: int = 20) -> tk.PhotoImage | None:
        path = self._assets_dir / name
        if not path.exists():
            return None
        try:
            img = tk.PhotoImage(file=str(path))
            w, h = img.width(), img.height()
            if size > 0 and max(w, h) > size:
                # Floor-based subsample avoids shrinking small badges down to unreadable 10px icons
                factor = max(1, max(w, h) // size)
                if factor > 1:
                    img = img.subsample(factor, factor)
            self._photo_refs.append(img)
            return img
        except Exception:
            return None

    def _apply_app_icon(self) -> None:
        ico_path = self._assets_dir / "bX.ico"
        png_path = self._assets_dir / "bX.png"
        if ico_path.exists():
            try:
                self.root.iconbitmap(default=str(ico_path))
                return
            except Exception:
                pass
        if png_path.exists():
            try:
                photo = tk.PhotoImage(file=str(png_path))
                self._icon_ref = photo
                self.root.iconphoto(True, photo)
            except Exception:
                pass

    def _build_ui(self) -> None:
        style = ttk.Style(self.root)
        try:
            style.theme_use("clam")
        except Exception:
            pass
        style.configure("BCC.Horizontal.TProgressbar", troughcolor=BG_MAIN, background=ACCENT_BCC, bordercolor=BG_BORDER)
        style.configure("BCCX.Horizontal.TProgressbar", troughcolor=BG_MAIN, background=ACCENT_BCCX, bordercolor=BG_BORDER)

        top = tk.Frame(self.root, bg=BG_MAIN, padx=18, pady=12)
        top.pack(fill=tk.X)
        tk.Label(top, text="bitconnectPython Dual-Chain Light-Node", bg=BG_MAIN, fg=FG_TEXT, font=("Segoe UI", 17, "bold italic")).pack(side=tk.LEFT)
        tk.Label(top, text="RAM-Only · Watch-Only · Zero-RPC", bg=BG_CARD, fg=FG_TEXT, font=("Consolas", 9), padx=10, pady=4).pack(side=tk.RIGHT)

        progress_frame = tk.Frame(self.root, bg=BG_CARD, highlightbackground=BG_BORDER, highlightthickness=1, padx=14, pady=10)
        progress_frame.pack(fill=tk.X, padx=18, pady=(0, 12))
        progress_frame.columnconfigure(1, weight=1, uniform="p")
        progress_frame.columnconfigure(3, weight=1, uniform="p")
        for idx, chain in enumerate(("bcc", "bccx")):
            label_name = probe.CHAINS[chain]["label"]
            color = ACCENT_BCC if chain == "bcc" else ACCENT_BCCX
            pstyle = "BCC.Horizontal.TProgressbar" if chain == "bcc" else "BCCX.Horizontal.TProgressbar"
            tk.Label(progress_frame, text=f"{label_name} Network", bg=BG_CARD, fg=color, font=("Segoe UI", 9, "bold")).grid(row=0, column=idx * 2, sticky="w", padx=(0, 8))
            bar = ttk.Progressbar(progress_frame, style=pstyle, maximum=100, value=15)
            bar.grid(row=0, column=idx * 2 + 1, sticky="ew", padx=(0, 16 if idx == 0 else 0))
            self.bars[chain] = bar

        columns = tk.Frame(self.root, bg=BG_MAIN, padx=18)
        columns.pack(fill=tk.X, pady=(0, 12))
        columns.columnconfigure(0, weight=1, uniform="c")
        columns.columnconfigure(1, weight=1, uniform="c")

        for idx, chain in enumerate(("bcc", "bccx")):
            cfg = probe.CHAINS[chain]
            accent = ACCENT_BCC if chain == "bcc" else ACCENT_BCCX
            card = tk.Frame(columns, bg=BG_CARD, highlightbackground=BG_BORDER, highlightthickness=1, padx=16, pady=14)
            card.grid(row=0, column=idx, sticky="nsew", padx=(0 if idx == 0 else 8, 8 if idx == 0 else 0))

            tk.Label(card, text=cfg["label"], bg=BG_CARD, fg=accent, font=("Segoe UI", 13, "bold")).pack(anchor="w")
            tk.Label(card, text=f"Port {cfg['port']} · Signature {cfg['magic'].hex()}", bg=BG_CARD, fg=FG_MUTED, font=("Consolas", 9)).pack(anchor="w", pady=(0, 10))

            grid = tk.Frame(card, bg=BG_CARD)
            grid.pack(fill=tk.X)
            grid.columnconfigure(1, weight=1)

            field_map: dict[str, tk.Label] = {}
            spec = [
                ("Status", "status"),
                ("Peers", "peers"),
                ("Watch Ring", "watch_ring"),
                ("Address Families", "families"),
                ("Protocol Versions", "protocols"),
                ("Blockchain Height", "height"),
                ("Network Timing", "timing"),
                ("Block Announcements", "announcements"),
                ("Latest Block Hash", "block_hash"),
            ]
            for row, (label, key) in enumerate(spec):
                tk.Label(grid, text=label, bg=BG_CARD, fg=FG_MUTED, font=("Segoe UI", 9)).grid(row=row, column=0, sticky="nw", pady=2)
                lbl = tk.Label(grid, text="Crawling network...", bg=BG_CARD, fg=FG_TEXT, font=("Consolas", 8), justify=tk.RIGHT, wraplength=560)
                lbl.grid(row=row, column=1, sticky="ne", pady=2)
                field_map[key] = lbl
            self.rows[chain] = field_map

        self._build_footer_pill()

    def _build_footer_pill(self) -> None:
        footer = tk.Frame(self.root, bg=BG_MAIN, padx=18)
        footer.pack(fill=tk.X, pady=(0, 14))

        canvas = tk.Canvas(footer, height=40, bg=BG_MAIN, highlightthickness=0, bd=0)
        canvas.pack(anchor="center")

        bc1 = self._load_icon_photo("BC1.png", size=20)
        bc2 = self._load_icon_photo("BC2.png", size=20)
        bcc_ico = self._load_icon_photo("BCC.png", size=20)
        bccx_ico = self._load_icon_photo("BCCX.png", size=20)

        segments: list[tuple[str, object, str | None]] = [
            ("text", "Compatible With & Powered By", FG_TEXT),
            ("icon", bc1, None),
            ("text", "BCC", ACCENT_BCC),
            ("icon", bc2, None),
            ("text", "BCC", ACCENT_BCC),
            ("icon", bcc_ico, None),
            ("text", "BCC", ACCENT_BCC),
            ("text", "&", FG_TEXT),
            ("icon", bccx_ico, None),
            ("text", "BCCX", ACCENT_BCCX),
        ]

        measure = tk.Canvas(self.root, width=10, height=10)
        x = 18
        items: list[tuple[str, object, str | None, int, int]] = []
        for kind, val, color in segments:
            if kind == "icon":
                if val is not None:
                    w = val.width()  # type: ignore[attr-defined]
                    items.append((kind, val, color, x, x + w))
                    x += w + 6
                else:
                    items.append(("text", "[img]", color or FG_MUTED, x, x + 34))
                    x += 40
            else:
                tid = measure.create_text(0, 0, text=str(val), font=("Consolas", 9, "bold"), anchor="w")
                bbox = measure.bbox(tid)
                w = max(12, bbox[2] - bbox[0])
                items.append((kind, str(val), color, x, x + w))
                x += w + (5 if val != "and" else 5)
        measure.destroy()

        total_w = x + 13
        canvas.configure(width=total_w)
        pts = _rounded_rect_points(1, 3, total_w - 1, 37, 14)
        canvas.create_polygon(pts, smooth=True, fill=BG_CARD, outline=BG_BORDER, width=1)

        for kind, val, color, x0, _x1 in items:
            if kind == "icon" and val is not None:
                canvas.create_image(x0, 20, image=val, anchor="w")  # type: ignore[arg-type]
            else:
                canvas.create_text(x0, 20, text=str(val), fill=color or FG_TEXT, font=("Consolas", 9, "bold"), anchor="w")

    def _fit_and_lock(self) -> None:
        self.root.update_idletasks()
        width = max(1280, self.root.winfo_reqwidth() + 12)
        height = max(505, self.root.winfo_reqheight() + 12)
        self.root.geometry(f"{width}x{height}")
        self.root.minsize(width, height)
        self.root.maxsize(width, height)
        self.root.resizable(False, False)

    def _set_label(self, chain: str, key: str, text: str, fg: str) -> None:
        if self._last_label.get((chain, key)) == (text, fg):
            return
        self._last_label[(chain, key)] = (text, fg)
        self.rows[chain][key].configure(text=text, fg=fg)

    def _set_bar(self, chain: str, value: int) -> None:
        if self._last_bar.get(chain) == value:
            return
        self._last_bar[chain] = value
        self.bars[chain].configure(value=value)

    def _tick(self) -> None:
        snapshots = self.watcher.snapshots()
        for chain in ("bcc", "bccx"):
            snap = snapshots.get(chain)
            if snap is None:
                continue
            accent = ACCENT_BCCX if chain == "bccx" else ACCENT_BCC
            fg = ACCENT_WARN if snap.phase == "degraded" else accent

            status_text = PHASE_TEXT.get(snap.phase, snap.phase)
            if snap.headers_linked and snap.total_header_pairs > 0:
                status_text = f"{status_text} · {snap.anchored_header_pairs}/{snap.total_header_pairs} linked"
            elif snap.fresh_block_announced:
                status_text = f"{status_text} · fresh announcement"
            if snap.phase == "degraded" and snap.last_error:
                status_text = f"{status_text} ({snap.last_error})"

            peers_text = (
                f"{snap.peers_connected} connected · {snap.peers_known} known · "
                f"{snap.unique_prefixes} prefixes (top {int(round(snap.prefix_concentration * 100))}%)"
            )
            uptime_text = (
                f"{snap.watch_ring_uptime_median_s} seconds median"
                if snap.watch_ring_uptime_median_s is not None
                else "starting"
            )
            ring_text = f"{snap.watch_ring_active} persistent sockets · {uptime_text} · {snap.watch_ring_reconnects} reconnects"
            families_text = f"Internet Protocol Version 4: {snap.ipv4_connected}  ·  Internet Protocol Version 6: {snap.ipv6_connected}"
            protocols_text = ", ".join(str(p) for p in snap.protocols) if snap.protocols else "unavailable"
            height_text = (
                f"{snap.height_quorum} (spread {snap.height_spread} across {snap.quorum_samples} peers)"
                if snap.height_quorum is not None
                else "awaiting next block"
            )
            rtt_text = f"{snap.round_trip_median_ms} milliseconds" if snap.round_trip_median_ms is not None else "unavailable"
            skew_text = f"{snap.max_clock_skew_seconds} seconds" if snap.max_clock_skew_seconds is not None else "unavailable"
            timing_text = f"Round Trip Time {rtt_text} · clock drift {skew_text}"

            if snap.last_block_inv_age_s is not None:
                age_txt = f"{snap.last_block_inv_age_s} seconds ago"
                state_txt = "fresh" if snap.fresh_block_announced else "held in memory"
                ann_text = f"{snap.unique_blocks_announced} unique · {state_txt} ({age_txt})"
            else:
                ann_text = "0 unique · awaiting next block"

            block_hash_text = snap.verified_tip_hash or snap.announced_block_hash or "awaiting next block"

            if snap.peers_connected == 0 and snap.watch_ring_active == 0:
                bar_value = 35
            elif snap.headers_linked:
                bar_value = 100
            elif snap.watch_ring_active > 0 and snap.fresh_block_announced:
                bar_value = 90
            elif snap.watch_ring_active > 0:
                bar_value = 75
            else:
                bar_value = 60

            self._set_bar(chain, bar_value)
            self._set_label(chain, "status", status_text, fg)
            self._set_label(chain, "peers", peers_text, FG_TEXT)
            self._set_label(chain, "watch_ring", ring_text, FG_MUTED)
            self._set_label(chain, "families", families_text, FG_MUTED)
            self._set_label(chain, "protocols", protocols_text, FG_MUTED)
            self._set_label(chain, "height", height_text, FG_TEXT)
            self._set_label(chain, "timing", timing_text, FG_MUTED)
            self._set_label(chain, "announcements", ann_text, FG_MUTED)
            self._set_label(chain, "block_hash", block_hash_text, FG_MUTED)

        self.root.after(600, self._tick)

    def on_close(self) -> None:
        self.watcher.stop()
        self.root.destroy()


def main() -> None:
    root = tk.Tk()
    LightNodeApp(root)
    root.mainloop()


if __name__ == "__main__":
    main()
