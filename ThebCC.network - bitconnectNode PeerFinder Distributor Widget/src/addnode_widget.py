#!/usr/bin/env python3
"""
ThebCC.network - bitconnectNode Peerfinder Distributor Widget
RAM-only, watch-only, zero-RPC desktop copy widget.
- Pure black (#000000) background with @thebcc matte charcoal/slate surfaces (#3f3f3f / #111318)
- 50/50 split vertical gradient border: warm amber-orange (#f38b1c / #ffa938) top 50% grading to teal (#2dd4bf) bottom 50%
- Clickable title -> https://github.com/thebcc/ThebCC.network
- Hover readout directly below title
- Left flanking pill: Blockchain / Source / GitHub -> https://github.com/bitconnectCoin
- Center stacked main pills: "BCC <N> Ready - Block <H>" and "BCCX <N> Ready - Block <H>"
- Right flanking pill: Copy Both
- Non-clickable "Compatible With & Powered By" footer pill
"""

from __future__ import annotations

import os
from pathlib import Path
import sys
import platform
import tkinter as tk
from tkinter import font as tkfont
import webbrowser

import active_mesh_crawler as mesh

APP_TITLE = "ThebCC.network - bitconnectNode Peerfinder Distributor Widget"
REPO_URL = "https://github.com/ThebCC/ThebCC.network"
SOURCE_GITHUB_URL = "https://github.com/bitconnectCoin"

BG_BLACK = "#000000"
BG_OBSIDIAN = "#090a0d"
BG_CARD = "#111318"
BG_CHARCOAL = "#3f3f3f"
BG_BORDER = "#4a505c"
FG_TEXT = "#ffffff"
FG_MUTED = "#b0b7c3"
ACCENT_ORANGE = "#f38b1c"
ACCENT_TEAL = "#2dd4bf"


def _hex_to_rgb(hex_color: str) -> tuple[int, int, int]:
    h = hex_color.lstrip("#")
    return int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16)


def _lerp_color(c1: str, c2: str, t: float) -> str:
    t = max(0.0, min(1.0, t))
    r1, g1, b1 = _hex_to_rgb(c1)
    r2, g2, b2 = _hex_to_rgb(c2)
    r = int(round(r1 + (r2 - r1) * t))
    g = int(round(g1 + (g2 - g1) * t))
    b = int(round(b1 + (b2 - b1) * t))
    return f"#{r:02x}{g:02x}{b:02x}"


def _gradient_50_50_color(y: int, height: int) -> str:
    """Orange top 50% (with amber highlight) grading through the midpoint into teal bottom 50%."""
    if height <= 1:
        return ACCENT_ORANGE
    half = height * 0.5
    if y < half * 0.7:
        return ACCENT_ORANGE
    if y <= half:
        return _lerp_color(ACCENT_ORANGE, "#8f8e6c", (y - half * 0.7) / max(1.0, half * 0.3))
    return _lerp_color("#8f8e6c", ACCENT_TEAL, (y - half) / max(1.0, height - half))


def _pick_mono_font(root: tk.Tk) -> str:
    try:
        available = set(tkfont.families(root))
    except Exception:
        return "TkFixedFont"
    for name in ("Ubuntu Mono", "Consolas", "DejaVu Sans Mono", "Menlo", "Liberation Mono", "Courier New", "TkFixedFont"):
        if name in available:
            return name
    return "TkFixedFont"


def _pick_heading_font(root: tk.Tk) -> str:
    try:
        available = set(tkfont.families(root))
    except Exception:
        return "TkDefaultFont"
    for name in ("Ubuntu", "Segoe UI", "DejaVu Sans", "Helvetica", "Arial", "TkDefaultFont"):
        if name in available:
            return name
    return "TkDefaultFont"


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


class AddnodeWidgetApp:
    """Symmetrical dual-chain addnode= distributor widget styled with @thebcc."""

    MAIN_PILL_H = 42
    MAIN_PILL_W = 360
    SIDE_PILL_W = 176
    SIDE_PILL_H = 96

    def __init__(self, root: tk.Tk) -> None:
        self.root = root
        self.root.title(APP_TITLE)
        self.root.configure(bg=BG_BLACK)
        # Normal lightweight desktop window (not pinned on top)
        self.root.resizable(False, False)

        self._assets_dir = self._resolve_assets_dir()
        self._photo_refs: list[tk.PhotoImage] = []
        self._icon_ref: tk.PhotoImage | None = None
        self._apply_app_icon()

        self._heading_family = _pick_heading_font(root)
        self._mono_family = _pick_mono_font(root)
        self._pill_font = (self._mono_family, 10, "bold")
        self._side_font = (self._mono_family, 9, "bold")
        self._is_macos = platform.system() == "Darwin"

        self.watcher = mesh.ActiveMeshWatcher(
            poll_interval=20.0,
            pool_size=12,
            max_known_peers=512,
            watch_ring_target=4,
            degraded_grace_cycles=3,
        )
        self.telemetry = mesh.ReadOnlyTelemetryFacade(self.watcher)
        self._last_addnodes: dict[str, list[str]] = {"bcc": [], "bccx": []}
        self._flash_text: dict[str, str | None] = {"bcc": None, "bccx": None}
        self._reset_jobs: dict[str, str | None] = {"bcc": None, "bccx": None}
        self._both_flash: str | None = None
        self._both_reset_job: str | None = None
        self._canvases: dict[str, tk.Canvas] = {}
        self._bg_ids: dict[str, int] = {}
        self._text_ids: dict[str, int] = {}

        self._default_hover = "Hover to inspect · Click to copy addnode="
        self._hover_var = tk.StringVar(value=self._default_hover)

        probe_font = tkfont.Font(root=root, family=self._mono_family, size=10, weight="bold")
        self.main_pill_w = max(
            360,
            probe_font.measure("BitConnectX BCCX 99 Ready - Block 99999999") + 72,
        )

        self._build_ui()
        self._fit_and_lock()

        self.watcher.start()
        self.root.protocol("WM_DELETE_WINDOW", self.on_close)
        self._tick()

    def _resolve_assets_dir(self) -> Path:
        meipass = getattr(sys, "_MEIPASS", None)
        if meipass:
            bundled = Path(meipass) / "assets"
            if bundled.exists():
                return bundled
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

    def _draw_50_50_gradient_border(self, canvas: tk.Canvas, w: int, h: int, border_px: int = 4) -> None:
        canvas.delete("grad_border")
        for y in range(max(1, h)):
            col = _gradient_50_50_color(y, h)
            canvas.create_line(0, y, w, y, fill=col, tags="grad_border")
        canvas.create_rectangle(
            border_px,
            border_px,
            max(border_px + 1, w - border_px),
            max(border_px + 1, h - border_px),
            fill=BG_BLACK,
            outline=BG_CHARCOAL,
            width=1,
            tags="grad_border",
        )
        canvas.tag_lower("grad_border")

    def _set_hover_readout(self, text: str, fg: str = FG_MUTED) -> None:
        self._hover_var.set(text)
        if hasattr(self, "_hover_lbl"):
            self._hover_lbl.configure(fg=fg)

    def _build_ui(self) -> None:
        self._bg_canvas = tk.Canvas(self.root, highlightthickness=0, bd=0, bg=BG_BLACK)
        self._bg_canvas.place(x=0, y=0, relwidth=1, relheight=1)

        container = tk.Frame(self.root, bg=BG_BLACK, padx=16, pady=12)
        container.pack(fill=tk.BOTH, expand=True)
        self._container = container

        title_lbl = tk.Label(
            container,
            text=APP_TITLE,
            bg=BG_BLACK,
            fg=FG_TEXT,
            font=(self._heading_family, 12, "bold italic"),
            cursor="hand2",
            anchor="center",
        )
        title_lbl.pack(fill=tk.X)
        title_lbl.bind("<Button-1>", lambda _e: self._open_url(REPO_URL, "thebcc/thebcc.network"))
        title_lbl.bind(
            "<Enter>",
            lambda _e: (
                title_lbl.configure(fg=FG_TEXT),
                self._set_hover_readout("Open github.com/ThebCC/ThebCC.network", FG_TEXT),
            ),
        )
        title_lbl.bind(
            "<Leave>",
            lambda _e: (
                title_lbl.configure(fg=FG_TEXT),
                self._set_hover_readout(self._default_hover, FG_MUTED),
            ),
        )

        self._hover_lbl = tk.Label(
            container,
            textvariable=self._hover_var,
            bg=BG_BLACK,
            fg=FG_MUTED,
            font=(self._mono_family, 9),
            anchor="center",
        )
        self._hover_lbl.pack(fill=tk.X, pady=(3, 10))

        row = tk.Frame(container, bg=BG_BLACK)
        row.pack(anchor="center")

        # Left flanking pill: Blockchain / Source / GitHub -> https://github.com/bitconnectCoin
        left_canvas = tk.Canvas(
            row,
            width=self.SIDE_PILL_W,
            height=self.SIDE_PILL_H,
            bg=BG_BLACK,
            highlightthickness=0,
            bd=0,
            cursor="hand2",
        )
        left_canvas.pack(side=tk.LEFT, padx=(0, 10))
        l_pts = _rounded_rect_points(1, 1, self.SIDE_PILL_W - 1, self.SIDE_PILL_H - 1, 12)
        left_bg = left_canvas.create_polygon(l_pts, smooth=True, fill=BG_CHARCOAL, outline=ACCENT_ORANGE, width=1)
        left_canvas.create_text(
            self.SIDE_PILL_W / 2.0,
            self.SIDE_PILL_H / 2.0,
            text="Layer-1\nBlockchain\nOpen-Source Code\nGithub",
            fill=FG_TEXT,
            font=self._side_font,
            justify=tk.CENTER,
            anchor="center",
        )
        left_canvas.bind("<Button-1>", lambda _e: self._open_url(SOURCE_GITHUB_URL, "bitconnectCoin"))
        left_canvas.bind(
            "<Enter>",
            lambda _e: (
                left_canvas.itemconfigure(left_bg, outline=FG_TEXT),
                self._set_hover_readout("Open github.com/bitconnectCoin", FG_TEXT),
            ),
        )
        left_canvas.bind(
            "<Leave>",
            lambda _e: (
                left_canvas.itemconfigure(left_bg, outline=ACCENT_ORANGE),
                self._set_hover_readout(self._default_hover, FG_MUTED),
            ),
        )

        # Center stacked main pills with live block height
        pills_wrap = tk.Frame(row, bg=BG_BLACK)
        pills_wrap.pack(side=tk.LEFT)

        for idx, (chain, label, accent) in enumerate(
            (("bcc", "BitConnect BCC", ACCENT_ORANGE), ("bccx", "BitConnectX BCCX", ACCENT_TEAL))
        ):
            canvas = tk.Canvas(
                pills_wrap,
                width=self.main_pill_w,
                height=self.MAIN_PILL_H,
                bg=BG_BLACK,
                highlightthickness=0,
                bd=0,
                cursor="hand2",
            )
            canvas.pack(pady=(0 if idx == 0 else 6, 0))
            pts = _rounded_rect_points(1, 1, self.main_pill_w - 1, self.MAIN_PILL_H - 1, 12)
            bg_id = canvas.create_polygon(pts, smooth=True, fill=BG_CHARCOAL, outline=accent, width=1)
            tid = canvas.create_text(
                self.main_pill_w / 2.0,
                self.MAIN_PILL_H / 2.0,
                text=f"{label} 0 Ready - Block -",
                fill=FG_TEXT,
                font=self._pill_font,
                anchor="center",
            )
            canvas.bind("<Button-1>", lambda _e, c=chain: self._copy_chain(c))
            canvas.bind("<Enter>", lambda _e, c=chain, a=accent: self._on_pill_enter(c, a))
            canvas.bind("<Leave>", lambda _e, c=chain, a=accent: self._on_pill_leave(c, a))
            self._canvases[chain] = canvas
            self._bg_ids[chain] = bg_id
            self._text_ids[chain] = tid

        # Right flanking pill: Copy Both
        right_canvas = tk.Canvas(
            row,
            width=self.SIDE_PILL_W,
            height=self.SIDE_PILL_H,
            bg=BG_BLACK,
            highlightthickness=0,
            bd=0,
            cursor="hand2",
        )
        right_canvas.pack(side=tk.LEFT, padx=(10, 0))
        r_pts = _rounded_rect_points(1, 1, self.SIDE_PILL_W - 1, self.SIDE_PILL_H - 1, 12)
        right_bg = right_canvas.create_polygon(r_pts, smooth=True, fill=BG_CHARCOAL, outline=ACCENT_TEAL, width=1)
        right_text = right_canvas.create_text(
            self.SIDE_PILL_W / 2.0,
            self.SIDE_PILL_H / 2.0,
            text="Copy Both",
            fill=FG_TEXT,
            font=self._pill_font,
            justify=tk.CENTER,
            anchor="center",
        )
        self._right_canvas = right_canvas
        self._right_bg = right_bg
        self._right_text = right_text
        right_canvas.bind("<Button-1>", self._copy_both_addnodes)
        right_canvas.bind(
            "<Enter>",
            lambda _e: (
                right_canvas.itemconfigure(right_bg, outline=FG_TEXT),
                self._set_hover_readout(self._both_hover_summary(), FG_TEXT),
            ),
        )
        right_canvas.bind(
            "<Leave>",
            lambda _e: (
                right_canvas.itemconfigure(right_bg, outline=ACCENT_TEAL),
                self._set_hover_readout(self._default_hover, FG_MUTED),
            ),
        )

        # Non-clickable footer badge strip
        self._build_footer_pill(container)

    def _build_footer_pill(self, parent: tk.Frame) -> None:
        footer = tk.Frame(parent, bg=BG_BLACK)
        footer.pack(fill=tk.X, pady=(10, 0))

        canvas = tk.Canvas(footer, height=36, bg=BG_BLACK, highlightthickness=0, bd=0)
        canvas.pack(fill=tk.X, expand=True)

        bc1 = self._load_icon_photo("BC1.png", size=20)
        bc2 = self._load_icon_photo("BC2.png", size=20)
        bcc_ico = self._load_icon_photo("BCC.png", size=20)
        bccx_ico = self._load_icon_photo("BCCX.png", size=20)

        segments: list[tuple[str, object, str | None]] = [
            ("text", "Compatible With & Powered By", FG_TEXT),
            ("icon", bc1, None),
            ("text", "BCC", ACCENT_ORANGE),
            ("icon", bc2, None),
            ("text", "BCC", ACCENT_ORANGE),
            ("icon", bcc_ico, None),
            ("text", "BCC", ACCENT_ORANGE),
            ("text", "&", FG_TEXT),
            ("icon", bccx_ico, None),
            ("text", "BCCX", ACCENT_TEAL),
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
                x += w + 5
        measure.destroy()

        content_w = x + 13
        canvas.configure(width=content_w)
        self._footer_content_w = content_w
        self._footer_items_layout = items

        def _redraw_footer(event: tk.Event[tk.Canvas] | None = None) -> None:
            cw = max(content_w, int(canvas.winfo_width() or content_w))
            canvas.delete("footer_bg")
            canvas.delete("footer_fg")
            r_pts = _rounded_rect_points(1, 2, cw - 1, 34, 12)
            canvas.create_polygon(r_pts, smooth=True, fill=BG_CHARCOAL, outline=BG_BORDER, width=1, tags="footer_bg")
            offset_x = max(18, (cw - content_w) // 2 + 18)
            delta_x = offset_x - 18
            for k, v, col, x0, _x1 in items:
                if k == "icon" and v is not None:
                    canvas.create_image(x0 + delta_x, 18, image=v, anchor="w", tags="footer_fg")  # type: ignore[arg-type]
                else:
                    canvas.create_text(x0 + delta_x, 18, text=str(v), fill=col or FG_TEXT, font=("Consolas", 9, "bold"), anchor="w", tags="footer_fg")

        canvas.bind("<Configure>", _redraw_footer)
        _redraw_footer()



    def _open_url(self, url: str, label: str) -> None:
        opened = False
        try:
            opened = bool(webbrowser.open(url, new=2))
        except Exception:
            opened = False
        if not opened and platform.system() == "Windows":
            try:
                os.startfile(url)  # type: ignore[attr-defined]
                opened = True
            except Exception:
                opened = False
        if opened:
            self._set_hover_readout(f"Opened github.com/{label}", ACCENT_ORANGE)
        else:
            self._write_clipboard(url)
            self._set_hover_readout(f"Copied github.com/{label}", ACCENT_ORANGE)

    def _chain_block_label(self, chain: str) -> str:
        snap = self.telemetry.snapshot(chain)
        if snap is not None and snap.height_quorum is not None:
            return str(snap.height_quorum)
        return "-"

    def _both_hover_summary(self) -> str:
        bcc_lines, _ = self._collect_addnodes("bcc", limit=8)
        bccx_lines, _ = self._collect_addnodes("bccx", limit=8)
        total = len(bcc_lines) + len(bccx_lines)
        if total == 0:
            return "Copy BCC + BCCX addnode= lines"
        return f"Copy {total} addnode= (BCC {len(bcc_lines)} + BCCX {len(bccx_lines)})"

    def _on_pill_enter(self, chain: str, accent: str) -> None:
        _ = accent
        try:
            self._canvases[chain].itemconfigure(self._bg_ids[chain], outline=FG_TEXT)
        except Exception:
            pass
        lines, is_fresh = self._collect_addnodes(chain, limit=8)
        block = self._chain_block_label(chain)
        if lines:
            tag = "fresh" if is_fresh else "cached"
            self._set_hover_readout(f"{chain.upper()}: {len(lines)} {tag} addnode= - Block {block}", FG_TEXT)
        else:
            self._set_hover_readout(f"{chain.upper()}: scouting peers - Block {block}", FG_TEXT)

    def _on_pill_leave(self, chain: str, accent: str) -> None:
        try:
            self._canvases[chain].itemconfigure(self._bg_ids[chain], outline=accent)
        except Exception:
            pass
        self._set_hover_readout(self._default_hover, FG_MUTED)

    def _collect_addnodes(self, chain: str, limit: int = 8) -> tuple[list[str], bool]:
        fresh = self.telemetry.format_addnode_lines(chain, limit=limit)
        if fresh:
            self._last_addnodes[chain] = list(fresh)
            return fresh, True
        cached = self._last_addnodes.get(chain) or []
        if cached:
            return list(cached), False
        ranked = self.watcher._ranked_reputations(chain)
        fallback: list[str] = []
        for rep in ranked:
            if rep.handshake_streak > 0:
                line = mesh.format_addnode(rep.ip)
                if line not in fallback:
                    fallback.append(line)
            if len(fallback) >= limit:
                break
        if fallback:
            self._last_addnodes[chain] = list(fallback)
            return fallback, False
        return [], False

    def _write_clipboard(self, payload: str) -> bool:
        try:
            self.root.clipboard_clear()
            self.root.clipboard_append(payload)
            if not self._is_macos:
                self.root.update()
            return True
        except Exception:
            return False

    def _copy_chain(self, chain: str) -> None:
        lines, is_fresh = self._collect_addnodes(chain, limit=8)
        if lines:
            payload = "\n".join(lines)
            msg = f"Copied {len(lines)}" if is_fresh else f"Copied {len(lines)} (cached)"
        else:
            payload = f"# {chain.upper()}: no peers yet"
            msg = "No peers yet"

        if not self._write_clipboard(payload):
            self._flash_text[chain] = "Clipboard busy"
            self._render_pill(chain)
            return

        self._flash_text[chain] = msg
        self._render_pill(chain)
        self._set_hover_readout(f"{chain.upper()}: {msg}", ACCENT_TEAL if chain == "bccx" else ACCENT_ORANGE)

        old_job = self._reset_jobs.get(chain)
        if old_job is not None:
            try:
                self.root.after_cancel(old_job)
            except Exception:
                pass
        self._reset_jobs[chain] = self.root.after(1500, lambda c=chain: self._clear_flash(c))

    def _copy_both_addnodes(self, _event: object = None) -> None:
        per_chain: dict[str, list[str]] = {}
        lines: list[str] = []
        for chain in ("bcc", "bccx"):
            chain_lines, _ = self._collect_addnodes(chain, limit=8)
            deduped: list[str] = []
            for line in chain_lines:
                if line not in deduped:
                    deduped.append(line)
            per_chain[chain] = deduped
            lines.extend(deduped)
        payload = "\n".join(lines) if lines else "# no peers yet"
        bcc_n = len(per_chain.get("bcc", ()))
        bccx_n = len(per_chain.get("bccx", ()))
        if not self._write_clipboard(payload):
            self._both_flash = "Clipboard\nbusy"
            self._set_hover_readout("Clipboard busy", ACCENT_TEAL)
        else:
            self._both_flash = f"✓ Copied\n{len(lines)}" if lines else "No peers"
            self._set_hover_readout(
                f"Copied {len(lines)} addnode= (BCC {bcc_n} + BCCX {bccx_n})" if lines else "No peers yet",
                ACCENT_TEAL,
            )
        self._right_canvas.itemconfigure(self._right_text, text=self._both_flash, fill=FG_TEXT)

        if self._both_reset_job is not None:
            try:
                self.root.after_cancel(self._both_reset_job)
            except Exception:
                pass
        self._both_reset_job = self.root.after(1500, self._clear_both_flash)

    def _clear_both_flash(self) -> None:
        self._both_reset_job = None
        self._both_flash = None
        self._right_canvas.itemconfigure(self._right_text, text="Copy Both", fill=FG_TEXT)

    def _clear_flash(self, chain: str) -> None:
        self._reset_jobs[chain] = None
        self._flash_text[chain] = None
        self._render_pill(chain)

    def _render_pill(self, chain: str) -> None:
        label = "BitConnect BCC" if chain == "bcc" else "BitConnectX BCCX"
        accent = ACCENT_ORANGE if chain == "bcc" else ACCENT_TEAL
        flash = self._flash_text.get(chain)
        if flash is not None:
            text = f"✓ {flash}" if flash.startswith("Copied") else flash
            fill = FG_TEXT
        else:
            lines, _ = self._collect_addnodes(chain, limit=8)
            block = self._chain_block_label(chain)
            ready_count = len(lines)
            text = f"{label} {ready_count} Ready - Block {block}"
            fill = accent if ready_count > 0 else FG_MUTED
        self._canvases[chain].itemconfigure(self._text_ids[chain], text=text, fill=fill)

    def _tick(self) -> None:
        for chain in ("bcc", "bccx"):
            self._render_pill(chain)
        self.root.after(1000, self._tick)

    def _fit_and_lock(self) -> None:
        self.root.update_idletasks()
        w = max(720, self.root.winfo_reqwidth() + 16)
        h = self.root.winfo_reqheight() + 16
        self.root.geometry(f"{w}x{h}")
        self.root.minsize(w, h)
        self.root.maxsize(w, h)
        self._bg_canvas.configure(width=w, height=h)
        self._draw_50_50_gradient_border(self._bg_canvas, w, h, border_px=4)
        self._container.pack_forget()
        self._container.place(x=4, y=4, width=w - 8, height=h - 8)
        self._container.lift()

    def on_close(self) -> None:
        self.watcher.stop()
        self.root.destroy()


def main() -> None:
    root = tk.Tk()
    AddnodeWidgetApp(root)
    root.mainloop()


if __name__ == "__main__":
    main()
