
"""
PyChat P2P — Full-Duplex TCP Chat (Refactored)
================================================
Fixes applied:
  1. Message framing   — 4-byte big-endian length prefix + recvall()
  2. Username support  — entered at config stage, sent in every frame
  3. History safety    — all history.append() via ui_queue (main thread only)
  4. UI structure      — single root window with Frame-swapping pages
  5. Logging           — stdlib logging replaces silent except-pass
  6. Port validation   — numeric guard + range 1-65535 before connect
  7. Heartbeat         — periodic PING/PONG keeps dead peers detectable
"""

import logging
import queue
import socket
import struct
import threading
import time
import tkinter as tk
from tkinter import font as tkfont
from tkinter import messagebox

# ─────────────────────────────────────────────
# LOGGING
# ─────────────────────────────────────────────

logging.basicConfig(
    level=logging.DEBUG,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    handlers=[
        logging.FileHandler("pychat_debug.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
log = logging.getLogger("pychat")


# ─────────────────────────────────────────────
# DESIGN TOKENS
# ─────────────────────────────────────────────

C = {
    # Layout surfaces
    "bg":        "#1E1F22",
    "sidebar":   "#2B2D31",
    "surface":   "#313338",
    "input_bg":  "#383A40",
    "border":    "#1A1B1E",
    # Text
    "text":      "#DBDEE1",
    "subtext":   "#80848E",
    "sys_fg":    "#4E5058",
    # Bubbles
    "me_bg":     "#5865F2",
    "me_fg":     "#FFFFFF",
    "peer_bg":   "#2B2D31",
    "peer_fg":   "#DBDEE1",
    "peer_name": "#00B0F4",
    # Accents
    "accent":    "#5865F2",
    "accent_h":  "#4752C4",
    "ok":        "#23A55A",
    "err":       "#F23F43",
    "warn":      "#FCC419",
    # Buttons
    "btn_fg":    "#FFFFFF",
    "btn2_bg":   "#4E5058",
    "btn2_fg":   "#DBDEE1",
    "btn2_hbg":  "#6D6F78",
    # Legacy alias
    "entry_bg":  "#383A40",
}

HEARTBEAT_INTERVAL = 10   # seconds between PING frames
HEARTBEAT_TIMEOUT  = 30   # seconds before considering peer dead


# ─────────────────────────────────────────────
# WIRE PROTOCOL
# ─────────────────────────────────────────────
# Frame layout:  [4-byte big-endian payload length] [payload UTF-8]
# Payload:       "<type>|<username>|<body>"
# Types:         MSG  — normal chat message
#                PING — heartbeat request
#                PONG — heartbeat reply
#                QUIT — graceful disconnect

DELIM = "|"
T_MSG  = "MSG"
T_PING = "PING"
T_PONG = "PONG"
T_QUIT = "QUIT"


def encode_frame(msg_type: str, username: str, body: str) -> bytes:
    payload = f"{msg_type}{DELIM}{username}{DELIM}{body}".encode("utf-8")
    return struct.pack(">I", len(payload)) + payload


def decode_frame(payload: bytes) -> tuple[str, str, str]:
    """Returns (type, username, body). Raises ValueError on bad frame."""
    text = payload.decode("utf-8")
    parts = text.split(DELIM, 2)
    if len(parts) != 3:
        raise ValueError(f"Malformed frame: {text!r}")
    return parts[0], parts[1], parts[2]


def recvall(sock: socket.socket, n: int) -> bytes:
    """Read exactly n bytes, handling partial reads. Returns b'' on close."""
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            return b""
        buf.extend(chunk)
    return bytes(buf)


# ─────────────────────────────────────────────
# NETWORK MANAGER
# ─────────────────────────────────────────────

class NetworkManager:
    """Single TCP connection with framed I/O and TCP keepalives."""

    def __init__(self, mode: str, ip: str, port: int):
        self.mode         = mode   # 'host' | 'client'
        self.ip           = ip
        self.port         = port
        self._server_sock = None
        self._sock        = None
        self.peer_addr    = None
        self.connected    = False

    # ── Connection ────────────────────────────

    def connect(self):
        if self.mode == "host":
            info = socket.getaddrinfo(
                None, self.port,
                socket.AF_UNSPEC, socket.SOCK_STREAM,
                0, socket.AI_PASSIVE,
            )[0]
            self._server_sock = socket.socket(info[0], info[1])
            self._server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            if info[0] == socket.AF_INET6:
                self._server_sock.setsockopt(
                    socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
            self._server_sock.bind(info[4])
            self._server_sock.listen(1)
            log.info("Listening on port %d …", self.port)
            self._sock, self.peer_addr = self._server_sock.accept()
        else:
            info = socket.getaddrinfo(
                self.ip, self.port,
                socket.AF_UNSPEC, socket.SOCK_STREAM,
            )[0]
            self._sock = socket.socket(info[0], info[1])
            self._sock.connect(info[4])
            self.peer_addr = info[4]

        self._apply_keepalive(self._sock)
        self.connected = True
        log.info("Connected to %s", self.peer_addr)

    @staticmethod
    def _apply_keepalive(sock: socket.socket):
        """Enable TCP keepalives so the OS detects dead peers."""
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
            if hasattr(socket, "TCP_KEEPIDLE"):
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE,  10)
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 5)
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT,   3)
        except OSError:
            log.warning("TCP keepalive not fully supported on this platform.")

    # ── Framed send / recv ────────────────────

    def send_frame(self, msg_type: str, username: str, body: str = ""):
        frame = encode_frame(msg_type, username, body)
        try:
            self._sock.sendall(frame)
            log.debug("→ %s [%s] %r", msg_type, username, body[:80])
        except OSError as exc:
            log.error("send_frame failed: %s", exc)
            raise

    def recv_frame(self) -> tuple[str, str, str] | None:
        """Block until a complete frame arrives. Returns None on disconnect."""
        hdr = recvall(self._sock, 4)
        if not hdr:
            log.info("Peer closed connection (header EOF).")
            return None
        length = struct.unpack(">I", hdr)[0]
        if length == 0 or length > 10 * 1024 * 1024:   # sanity: max 10 MiB
            log.error("Suspicious frame length %d — dropping.", length)
            return None
        payload = recvall(self._sock, length)
        if not payload:
            log.info("Peer closed connection (payload EOF).")
            return None
        try:
            frame = decode_frame(payload)
            log.debug("← %s [%s] %r", frame[0], frame[1], frame[2][:80])
            return frame
        except ValueError as exc:
            log.error("decode_frame: %s", exc)
            return None

    # ── Teardown ──────────────────────────────

    def close(self):
        self.connected = False
        for s in (self._sock, self._server_sock):
            if s:
                try:
                    s.close()
                except OSError:
                    pass
        self._sock = self._server_sock = None
        log.info("Sockets closed.")


# ─────────────────────────────────────────────
# WIDGET HELPERS
# ─────────────────────────────────────────────

# ── Font resolution ───────────────────────────────────────────────────────────
def _pick_font():
    families = tkfont.families()
    for f in ("Segoe UI", "SF Pro Text", "Helvetica Neue", "Ubuntu", "TkDefaultFont"):
        if f in families:
            return f
    return "TkDefaultFont"


_FONT_FAMILY = None   # resolved lazily after Tk() is created


def FF():
    global _FONT_FAMILY
    if _FONT_FAMILY is None:
        _FONT_FAMILY = _pick_font()
    return _FONT_FAMILY


def label(parent, text, size=10, bold=False, colour=None, **kw) -> tk.Label:
    weight = "bold" if bold else "normal"
    return tk.Label(
        parent, text=text,
        font=(FF(), size, weight),
        fg=colour or C["text"],
        bg=parent.cget("bg"),
        **kw,
    )


def styled_entry(parent, **kw) -> tk.Entry:
    defaults = dict(
        bg=C["input_bg"], fg=C["text"],
        insertbackground=C["text"],
        relief=tk.FLAT, bd=0,
        highlightthickness=0,
    )
    defaults.update(kw)
    return tk.Entry(parent, **defaults)


def styled_btn(parent, text, command, primary=True, **kw) -> tk.Button:
    if primary:
        bg, fg, hbg = C["accent"], C["btn_fg"], C["accent_h"]
    else:
        bg, fg, hbg = C["btn2_bg"], C["btn2_fg"], C["btn2_hbg"]

    btn = tk.Button(
        parent, text=text, command=command,
        bg=bg, fg=fg,
        activebackground=hbg, activeforeground=fg,
        relief=tk.FLAT, bd=0, cursor="hand2",
        **kw,
    )
    btn.bind("<Enter>", lambda _: btn.config(bg=hbg))
    btn.bind("<Leave>", lambda _: btn.config(bg=bg))
    return btn


def avatar_canvas(parent, letter: str, bg_color: str, size=32) -> tk.Canvas:
    """Draw a circular avatar with an initial letter."""
    c = tk.Canvas(parent, width=size, height=size,
                  bg=parent.cget("bg"), highlightthickness=0)
    r = size // 2
    c.create_oval(2, 2, size-2, size-2, fill=bg_color, outline="")
    c.create_text(r, r, text=letter.upper(),
                  font=(FF(), int(size * 0.38), "bold"),
                  fill="#FFFFFF")
    return c


# ─────────────────────────────────────────────
# PAGE: CONFIG
# ─────────────────────────────────────────────

class ConfigPage(tk.Frame):
    """Connection configuration UI — first screen shown."""

    def __init__(self, master, on_connect):
        super().__init__(master, bg=C["bg"])
        self._on_connect = on_connect
        self._build()

    def _build(self):
        # ── Centered card layout ──────────────
        self.columnconfigure(0, weight=1)
        self.rowconfigure(0, weight=1)

        card = tk.Frame(self, bg=C["surface"],
                        highlightthickness=1,
                        highlightbackground=C["border"])
        card.place(relx=0.5, rely=0.5, anchor="center", width=380)

        # ── Logo row ─────────────────────────
        logo = tk.Frame(card, bg=C["accent"], height=6)
        logo.pack(fill=tk.X)

        head = tk.Frame(card, bg=C["surface"])
        head.pack(fill=tk.X, padx=32, pady=(28, 0))

        # Chat bubble icon (canvas)
        icon_c = tk.Canvas(head, width=40, height=40,
                           bg=C["surface"], highlightthickness=0)
        icon_c.pack(side=tk.LEFT, padx=(0, 12))
        icon_c.create_oval(2, 2, 38, 38, fill=C["accent"], outline="")
        icon_c.create_text(20, 19, text="💬", font=(FF(), 16))

        titbox = tk.Frame(head, bg=C["surface"])
        titbox.pack(side=tk.LEFT)
        label(titbox, "PyChat P2P", size=16, bold=True, colour=C["text"]).pack(anchor="w")
        label(titbox, "peer-to-peer TCP chat", size=9, colour=C["subtext"]).pack(anchor="w")

        form = tk.Frame(card, bg=C["surface"])
        form.pack(fill=tk.X, padx=32, pady=(20, 28))

        def lbl(text):
            label(form, text, size=8, bold=True, colour=C["subtext"]).pack(
                anchor="w", pady=(12, 3))

        def entry_field(default, disabled=False):
            wrap = tk.Frame(form, bg=C["input_bg"],
                            highlightthickness=1,
                            highlightbackground=C["border"])
            wrap.pack(fill=tk.X)
            e = styled_entry(wrap, font=(FF(), 10))
            e.insert(0, default)
            e.pack(fill=tk.X, padx=10, ipady=7)
            if disabled:
                e.config(state="disabled", fg=C["subtext"])
            return e

        # Mode toggle
        lbl("MODE")
        mode_row = tk.Frame(form, bg=C["surface"])
        mode_row.pack(fill=tk.X)
        self._mode = tk.StringVar(value="host")

        self._rb_frames = {}
        for txt, val, icon in [("🖥  Host", "host", ""), ("💻  Client", "client", "")]:
            rb_wrap = tk.Frame(mode_row, bg=C["sidebar"],
                               highlightthickness=1,
                               highlightbackground=C["border"],
                               cursor="hand2")
            rb_wrap.pack(side=tk.LEFT, fill=tk.X, expand=True, padx=(0, 6 if val=="host" else 0))
            self._rb_frames[val] = rb_wrap

            rb = tk.Radiobutton(
                rb_wrap, text=f" {txt}", variable=self._mode, value=val,
                command=self._on_mode,
                bg=C["sidebar"], fg=C["text"],
                selectcolor=C["sidebar"],
                activebackground=C["sidebar"], activeforeground=C["text"],
                font=(FF(), 10), relief=tk.FLAT, bd=0,
                indicatoron=True,
            )
            rb.pack(padx=10, pady=8)

        # Username
        lbl("YOUR NAME")
        self._e_user = entry_field("Alice")

        # IP
        lbl("HOST IP")
        self._e_ip = entry_field("127.0.0.1")

        # Port
        lbl("PORT")
        self._e_port = entry_field("50000")

        # Status
        self._lbl_status = label(form, "", size=9, colour=C["warn"])
        self._lbl_status.pack(pady=(10, 0))

        # Connect button
        self._btn = tk.Button(
            form, text="Connect  →",
            bg=C["accent"], fg=C["btn_fg"],
            activebackground=C["accent_h"], activeforeground=C["btn_fg"],
            font=(FF(), 11, "bold"), relief=tk.FLAT, bd=0,
            cursor="hand2", command=self._attempt,
        )
        self._btn.pack(fill=tk.X, ipady=11, pady=(14, 0))
        self._btn.bind("<Enter>", lambda _: self._btn.config(bg=C["accent_h"]))
        self._btn.bind("<Leave>", lambda _: self._btn.config(bg=C["accent"]))

        self._on_mode()

    def _on_mode(self):
        is_host = self._mode.get() == "host"
        self._e_ip.config(
            state="disabled" if is_host else "normal",
            fg=C["subtext"] if is_host else C["text"],
        )
        # Highlight selected radio frame
        for val, frm in self._rb_frames.items():
            selected = (val == self._mode.get())
            frm.config(
                bg=C["accent"] if selected else C["sidebar"],
                highlightbackground=C["accent"] if selected else C["border"],
            )
            for child in frm.winfo_children():
                child.config(
                    bg=C["accent"] if selected else C["sidebar"],
                    fg=C["btn_fg"] if selected else C["text"],
                    selectcolor=C["accent"] if selected else C["sidebar"],
                    activebackground=C["accent"] if selected else C["sidebar"],
                )

    def set_status(self, text, colour=C["warn"]):
        self._lbl_status.config(text=text, fg=colour)

    def set_busy(self, busy: bool):
        self._btn.config(state="disabled" if busy else "normal")

    def _attempt(self):
        username = self._e_user.get().strip() or "Anonymous"
        mode = self._mode.get()
        ip = self._e_ip.get().strip() if mode == "client" else "0.0.0.0"

        # ── Port validation (fix #6) ──────────
        raw_port = self._e_port.get().strip()
        if not raw_port.isdigit():
            self.set_status("Port must be a number.", C["err"])
            return
        port = int(raw_port)
        if not (1 <= port <= 65535):
            self.set_status("Port must be between 1 and 65535.", C["err"])
            return

        self.set_busy(True)
        self.set_status(
            "Waiting for client…" if mode == "host" else "Connecting…",
        )
        self._on_connect(mode, ip, port, username)


# ─────────────────────────────────────────────
# PAGE: CHAT
# ─────────────────────────────────────────────

class ChatPage(tk.Frame):
    """Full-duplex chat view."""

    def __init__(self, master, on_disconnect):
        super().__init__(master, bg=C["bg"])
        self._on_disconnect = on_disconnect
        self._build()

    def _build(self):
        # ── Header bar ───────────────────────
        hdr = tk.Frame(self, bg=C["surface"])
        hdr.pack(fill=tk.X)

        # Thin accent line at top
        tk.Frame(hdr, bg=C["accent"], height=3).pack(fill=tk.X)

        inner_hdr = tk.Frame(hdr, bg=C["surface"])
        inner_hdr.pack(fill=tk.X, padx=18, pady=10)

        # Status dot + label cluster
        status_row = tk.Frame(inner_hdr, bg=C["surface"])
        status_row.pack(side=tk.LEFT)

        self._dot = tk.Canvas(status_row, width=10, height=10,
                              bg=C["surface"], highlightthickness=0)
        self._dot.pack(side=tk.LEFT, padx=(0, 8), pady=2)
        self._dot_oval = self._dot.create_oval(1, 1, 9, 9,
                                               fill=C["ok"], outline="")

        title_col = tk.Frame(status_row, bg=C["surface"])
        title_col.pack(side=tk.LEFT)
        self._lbl_title = label(title_col, "Connecting…", size=11, bold=True,
                                colour=C["text"])
        self._lbl_title.pack(anchor="w")
        self._lbl_sub = label(title_col, "", size=8, colour=C["subtext"])
        self._lbl_sub.pack(anchor="w")

        styled_btn(
            inner_hdr, "Disconnect", self._on_disconnect,
            primary=False, font=(FF(), 9),
        ).pack(side=tk.RIGHT, ipadx=12, ipady=5)

        # ── Message scroll area ───────────────
        msg_outer = tk.Frame(self, bg=C["bg"])
        msg_outer.pack(fill=tk.BOTH, expand=True)

        self._canvas = tk.Canvas(msg_outer, bg=C["bg"],
                                 highlightthickness=0, bd=0)
        sb = tk.Scrollbar(msg_outer, orient=tk.VERTICAL,
                          command=self._canvas.yview,
                          bg=C["sidebar"], troughcolor=C["bg"],
                          relief=tk.FLAT, bd=0)
        self._canvas.configure(yscrollcommand=sb.set)
        sb.pack(side=tk.RIGHT, fill=tk.Y)
        self._canvas.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)

        self._msg_frame = tk.Frame(self._canvas, bg=C["bg"])
        self._cw = self._canvas.create_window(
            (0, 0), window=self._msg_frame, anchor="nw")

        self._msg_frame.bind("<Configure>", self._scroll_bottom)
        self._canvas.bind(
            "<Configure>",
            lambda e: self._canvas.itemconfig(self._cw, width=e.width),
        )

        # ── Input area ───────────────────────
        self._inp_frame = tk.Frame(self, bg=C["surface"])
        self._inp_frame.pack(fill=tk.X, side=tk.BOTTOM)

        inp_inner = tk.Frame(self._inp_frame, bg=C["surface"])
        inp_inner.pack(fill=tk.X, padx=14, pady=12)

        # Entry with rounded-ish wrap
        entry_wrap = tk.Frame(inp_inner, bg=C["input_bg"],
                              highlightthickness=1,
                              highlightbackground=C["border"])
        entry_wrap.pack(side=tk.LEFT, fill=tk.X, expand=True, padx=(0, 10))

        self._entry = styled_entry(entry_wrap, font=(FF(), 10))
        self._entry.pack(fill=tk.X, padx=12, ipady=9)

        send_btn = tk.Button(
            inp_inner, text="➤",
            bg=C["accent"], fg=C["btn_fg"],
            activebackground=C["accent_h"], activeforeground=C["btn_fg"],
            font=(FF(), 13), relief=tk.FLAT, bd=0,
            cursor="hand2", command=self._do_send,
            width=3,
        )
        send_btn.pack(side=tk.LEFT, ipady=7)
        send_btn.bind("<Enter>", lambda _: send_btn.config(bg=C["accent_h"]))
        send_btn.bind("<Leave>", lambda _: send_btn.config(bg=C["accent"]))

        self._entry.bind("<Return>", self._do_send)
        self._entry.focus()

        # ── Disconnected banner (hidden until needed) ─
        self._disc_frame = tk.Frame(self, bg=C["surface"])
        disc_inner = tk.Frame(self._disc_frame, bg=C["surface"])
        disc_inner.pack(fill=tk.X, padx=16, pady=14)

        # Error icon + message
        left = tk.Frame(disc_inner, bg=C["surface"])
        left.pack(side=tk.LEFT, expand=True, fill=tk.X)
        label(left, "⚠", size=14, colour=C["err"]).pack(side=tk.LEFT, padx=(0, 8))
        self._disc_label = label(left, "", size=10, colour=C["text"])
        self._disc_label.pack(side=tk.LEFT)

        self._btn_back = tk.Button(
            disc_inner, text="← Back",
            bg=C["btn2_bg"], fg=C["btn2_fg"],
            activebackground=C["btn2_hbg"], activeforeground=C["btn2_fg"],
            font=(FF(), 10, "bold"), relief=tk.FLAT, bd=0,
            cursor="hand2",
        )
        self._btn_back.pack(side=tk.RIGHT, ipadx=14, ipady=7)
        self._btn_back.bind("<Enter>", lambda _: self._btn_back.config(bg=C["btn2_hbg"]))
        self._btn_back.bind("<Leave>", lambda _: self._btn_back.config(bg=C["btn2_bg"]))

        self._send_callback = None
        self._back_callback = None

    # ── Public setters ────────────────────────

    def set_header(self, title: str, online: bool = True, subtitle: str = ""):
        self._lbl_title.config(text=title)
        self._lbl_sub.config(text=subtitle)
        colour = C["ok"] if online else C["err"]
        self._dot.itemconfig(self._dot_oval, fill=colour)

    def set_send_callback(self, cb):
        self._send_callback = cb

    def set_back_callback(self, cb):
        self._back_callback = cb
        self._btn_back.config(command=cb)

    def set_disconnected(self, reason: str):
        """Swap input bar → disconnected banner."""
        self._inp_frame.pack_forget()
        self._disc_label.config(text=reason)
        self._disc_frame.pack(fill=tk.X, side=tk.BOTTOM)
        # Red accent line at top of banner
        tk.Frame(self._disc_frame, bg=C["err"], height=2).place(
            relx=0, rely=0, relwidth=1)

    # ── Bubble rendering ──────────────────────

    # Avatar color pool — cycles through distinct hues per sender name
    _AVATAR_COLORS = [
        "#5865F2", "#EB459E", "#57F287", "#FEE75C",
        "#00B0F4", "#ED4245", "#FF7B54", "#9B59B6",
    ]
    _sender_colors: dict = {}

    def _avatar_color(self, name: str) -> str:
        if name not in self._sender_colors:
            idx = len(self._sender_colors) % len(self._AVATAR_COLORS)
            self._sender_colors[name] = self._AVATAR_COLORS[idx]
        return self._sender_colors[name]

    def add_bubble(self, sender: str, text: str, is_mine: bool, ts: str):
        # ── Row container ─────────────────────
        row = tk.Frame(self._msg_frame, bg=C["bg"])
        row.pack(fill=tk.X, padx=14, pady=(2, 2))

        if is_mine:
            # Self: bubble on the right, no avatar
            right_col = tk.Frame(row, bg=C["bg"])
            right_col.pack(side=tk.RIGHT)

            # Timestamp above-right
            label(right_col, ts, size=8, colour=C["subtext"]).pack(
                anchor="e", pady=(0, 2))

            bubble = tk.Frame(right_col, bg=C["me_bg"])
            bubble.pack(anchor="e")

            label(bubble, text, size=10, colour=C["me_fg"],
                  wraplength=320, justify=tk.LEFT).pack(
                padx=14, pady=(9, 9))

        else:
            # Peer: avatar on left + bubble + name + ts
            av_color = self._avatar_color(sender)
            av = avatar_canvas(row, sender[0] if sender else "?",
                               av_color, size=34)
            av.pack(side=tk.LEFT, anchor="n", padx=(0, 10), pady=(4, 0))

            left_col = tk.Frame(row, bg=C["bg"])
            left_col.pack(side=tk.LEFT, fill=tk.X, expand=True)

            # Name + timestamp on same line
            meta = tk.Frame(left_col, bg=C["bg"])
            meta.pack(anchor="w", pady=(0, 2))
            label(meta, sender, size=9, bold=True,
                  colour=av_color).pack(side=tk.LEFT)
            label(meta, f"  {ts}", size=8,
                  colour=C["subtext"]).pack(side=tk.LEFT)

            bubble = tk.Frame(left_col, bg=C["peer_bg"])
            bubble.pack(anchor="w")

            label(bubble, text, size=10, colour=C["peer_fg"],
                  wraplength=320, justify=tk.LEFT).pack(
                padx=14, pady=(9, 9))

        self.after(30, self._scroll_bottom)

    def add_system(self, text: str):
        row = tk.Frame(self._msg_frame, bg=C["bg"])
        row.pack(fill=tk.X, pady=6, padx=14)
        # Divider line + centered text
        line_l = tk.Frame(row, bg=C["border"], height=1)
        line_l.pack(side=tk.LEFT, fill=tk.X, expand=True, pady=6)
        label(row, f"  {text}  ", size=8, colour=C["sys_fg"]).pack(side=tk.LEFT)
        line_r = tk.Frame(row, bg=C["border"], height=1)
        line_r.pack(side=tk.LEFT, fill=tk.X, expand=True, pady=6)
        self.after(30, self._scroll_bottom)

    # ── Internal ──────────────────────────────

    def _scroll_bottom(self, _=None):
        self._canvas.configure(scrollregion=self._canvas.bbox("all"))
        self._canvas.yview_moveto(1.0)

    def _do_send(self, _event=None):
        text = self._entry.get().strip()
        if not text:
            return
        self._entry.delete(0, tk.END)
        if self._send_callback:
            self._send_callback(text)

    def get_entry_widget(self):
        return self._entry


# ─────────────────────────────────────────────
# CHAT APPLICATION  (single-root frame switcher)
# ─────────────────────────────────────────────

class ChatApp:

    def __init__(self):
        self.net:     NetworkManager = None
        self.running  = False
        self.username = "Me"
        self.ui_queue = queue.Queue()
        self.history  = []          # written ONLY from main thread (fix #3)

        self._last_pong = 0.0       # epoch seconds of last PONG received

        self._build_root()
        self._show_config()
        self.root.mainloop()

    # ══════════════════════════════════════════
    # ROOT WINDOW  (fix #4: single root)
    # ══════════════════════════════════════════

    def _build_root(self):
        self.root = tk.Tk()
        self.root.title("PyChat P2P")
        self.root.geometry("560x660")
        self.root.minsize(440, 520)
        self.root.configure(bg=C["bg"])
        self.root.protocol("WM_DELETE_WINDOW", self._on_app_close)

    def _show_config(self):
        if hasattr(self, "_chat_page"):
            self._chat_page.pack_forget()
        self._cfg_page = ConfigPage(self.root, on_connect=self._start_connect)
        self._cfg_page.pack(fill=tk.BOTH, expand=True)

    def _show_chat(self):
        self._cfg_page.pack_forget()
        self._chat_page = ChatPage(self.root, on_disconnect=self._on_disconnect)
        self._chat_page.set_send_callback(self._send)
        self._chat_page.set_back_callback(self._on_back_to_menu)
        peer = self.net.peer_addr
        mode_label = "Hosting" if self.net.mode == "host" else "Connected"
        self._chat_page.set_header(
            f"{mode_label} as {self.username}",
            online=True,
            subtitle=f"Peer: {peer}",
        )
        self._chat_page.pack(fill=tk.BOTH, expand=True)

    # ══════════════════════════════════════════
    # CONNECTION
    # ══════════════════════════════════════════

    def _start_connect(self, mode, ip, port, username):
        self.username = username
        self.net = NetworkManager(mode, ip, port)
        threading.Thread(target=self._do_connect, daemon=True).start()

    def _do_connect(self):
        try:
            self.net.connect()
            self.root.after(0, self._connected)
        except Exception as exc:
            log.exception("Connection failed")
            self.root.after(0, lambda: self._connect_failed(str(exc)))

    def _connected(self):
        self.running = True
        self._last_pong = time.monotonic()
        self._show_chat()
        self._chat_page.add_system(
            f"Connected · you are '{self.username}'")
        self._poll_queue()
        threading.Thread(target=self._recv_loop,       daemon=True).start()
        threading.Thread(target=self._heartbeat_loop,  daemon=True).start()

    def _connect_failed(self, msg):
        self._cfg_page.set_status(f"✗  {msg}", C["err"])
        self._cfg_page.set_busy(False)

    # ══════════════════════════════════════════
    # SEND
    # ══════════════════════════════════════════

    def _send(self, text: str):
        if not self.net or not self.net.connected:
            return

        if text.lower() == "/quit":
            self._on_disconnect()
            return

        try:
            self.net.send_frame(T_MSG, self.username, text)
        except OSError as exc:
            log.error("Send failed: %s", exc)
            messagebox.showerror("Send Error", str(exc))
            return

        # Fix #3: add_bubble also appends to history (main thread only)
        self._append_bubble("You", text, is_mine=True)

    # ══════════════════════════════════════════
    # RECEIVE LOOP  (background thread)
    # ══════════════════════════════════════════

    def _recv_loop(self):
        while self.running:
            try:
                frame = self.net.recv_frame()
            except OSError as exc:
                if self.running:
                    self.ui_queue.put(("disconnect", f"Connection error: {exc}"))
                break

            if frame is None:
                if self.running:
                    self.ui_queue.put(("disconnect", "Peer disconnected."))
                break

            ftype, uname, body = frame

            if ftype == T_PING:
                # Reply immediately
                try:
                    self.net.send_frame(T_PONG, self.username)
                except OSError:
                    pass
            elif ftype == T_PONG:
                self._last_pong = time.monotonic()
            elif ftype == T_MSG:
                self.ui_queue.put(("bubble", uname, body))
            elif ftype == T_QUIT:
                self.ui_queue.put(("disconnect", f"{uname} left the chat."))
                break

    # ══════════════════════════════════════════
    # HEARTBEAT LOOP  (fix #7)
    # ══════════════════════════════════════════

    def _heartbeat_loop(self):
        while self.running:
            time.sleep(HEARTBEAT_INTERVAL)
            if not self.running:
                break
            # Check timeout
            if time.monotonic() - self._last_pong > HEARTBEAT_TIMEOUT:
                log.warning("Heartbeat timeout — peer assumed dead.")
                self.ui_queue.put(("disconnect", "Peer timed out (no heartbeat)."))
                break
            try:
                self.net.send_frame(T_PING, self.username)
            except OSError as exc:
                if self.running:
                    log.error("Heartbeat send failed: %s", exc)
                    self.ui_queue.put(("disconnect", f"Connection lost: {exc}"))
                break

    # ══════════════════════════════════════════
    # UI QUEUE POLLING  (fix #3: history written here = main thread)
    # ══════════════════════════════════════════

    def _poll_queue(self):
        try:
            while True:
                item = self.ui_queue.get_nowait()
                kind = item[0]
                if kind == "bubble":
                    _, sender, body = item
                    self._append_bubble(sender, body, is_mine=False)
                elif kind == "disconnect":
                    self._handle_peer_disconnect(item[1])
        except queue.Empty:
            pass

        if self.running:
            self.root.after(50, self._poll_queue)

    # ── History-safe helpers (main thread only) ──────────

    def _append_bubble(self, sender: str, text: str, is_mine: bool):
        """Add bubble to UI and append to history — called on main thread."""
        ts = time.strftime("%H:%M")
        self._chat_page.add_bubble(sender, text, is_mine, ts)
        self.history.append((ts, sender, text))   # fix #3: main thread only

    def _handle_peer_disconnect(self, reason: str):
        self.running = False
        if hasattr(self, "_chat_page"):
            self._chat_page.add_system(reason)
            self._chat_page.set_header("Disconnected", online=False)
            self._chat_page.set_disconnected(reason)
        self.net.close()
        self._save_history()

    def _on_back_to_menu(self):
        self.history.clear()
        self._show_config()
        self._cfg_page.set_status("Disconnected. Ready to reconnect.", C["warn"])
        self._cfg_page.set_busy(False)

    # ══════════════════════════════════════════
    # DISCONNECT / CLOSE
    # ══════════════════════════════════════════

    def _on_disconnect(self):
        self.running = False
        try:
            self.net.send_frame(T_QUIT, self.username)
        except OSError:
            pass
        self.net.close()
        self._save_history()
        self.history.clear()
        self._show_config()
        self._cfg_page.set_status("Disconnected. Ready to reconnect.", C["warn"])
        self._cfg_page.set_busy(False)

    def _on_app_close(self):
        self.running = False
        if self.net and self.net.connected:
            try:
                self.net.send_frame(T_QUIT, self.username)
            except Exception:
                pass
            self.net.close()
        self._save_history()
        self.root.destroy()

    # ══════════════════════════════════════════
    # HISTORY SAVING  (fix #5: proper logging)
    # ══════════════════════════════════════════

    def _save_history(self):
        if not self.history:
            return
        fname = f"chat_history_{time.strftime('%Y%m%d_%H%M%S')}.txt"
        try:
            with open(fname, "w", encoding="utf-8") as f:
                f.write("PyChat P2P — Chat History\n" + "=" * 40 + "\n")
                for ts, sender, msg in self.history:
                    f.write(f"[{ts}] {sender}: {msg}\n")
            log.info("History saved to %s", fname)
        except OSError as exc:
            log.error("Failed to save chat history to %s: %s", fname, exc)
            messagebox.showwarning(
                "History Save Failed",
                f"Could not save chat history:\n{exc}",
            )


# ─────────────────────────────────────────────
if __name__ == "__main__":
    ChatApp()
