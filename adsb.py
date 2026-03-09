import tkinter as tk
from tkinter import messagebox
import threading
import queue
import socket
import json
import csv
import os
import time
import logging
from datetime import datetime
from pathlib import Path
from collections import defaultdict


CONFIG_FILE     = "config.json"
DATA_DIR        = Path("data")
LOG_DIR         = Path("logs")
BATCH_SIZE      = 500
BATCH_INTERVAL  = 2.0
QUEUE_MAXSIZE   = 20_000
RECONNECT_DELAY = 5.0

# ── All 22 raw SBS-1 fields  (indices 0-21 of the CSV line) ──────────────────
SBS_FIELDS = [
    "message_type", "transmission_type", "session_id", "aircraft_id",
    "icao", "flight_id",
    "date_generated", "time_generated", "date_logged", "time_logged",
    "callsign", "altitude", "ground_speed", "track",
    "latitude", "longitude", "vertical_rate", "squawk",
    "alert", "emergency", "spi", "on_ground",
]

EXTRA_FIELDS = ["ship_name", "logged_at"]
CSV_HEADER   = SBS_FIELDS + EXTRA_FIELDS

LOG_DIR.mkdir(exist_ok=True)
DATA_DIR.mkdir(exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  [%(levelname)-8s]  %(message)s",
    handlers=[
        logging.FileHandler(LOG_DIR / "adsb_logger.log"),
        logging.StreamHandler(),
    ],
)
log = logging.getLogger("adsb")


# ── Config ────────────────────────────────────────────────────────────────────
def load_config() -> dict:
    if os.path.exists(CONFIG_FILE):
        with open(CONFIG_FILE, "r") as f:
            return json.load(f)
    return {}

def save_config(data: dict):
    with open(CONFIG_FILE, "w") as f:
        json.dump(data, f, indent=2)


# ── SBS-1 Parser ──────────────────────────────────────────────────────────────
def parse_sbs_line(line: str, ship_name: str) -> dict | None:
    try:
        parts = line.strip().split(",")
        if not parts or parts[0] != "MSG":
            return None
        while len(parts) < 22:
            parts.append("")
        row = {field: parts[i].strip() for i, field in enumerate(SBS_FIELDS)}
        row["ship_name"] = ship_name
        row["logged_at"] = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        return row
    except Exception:
        return None


# ── Aircraft State Cache ──────────────────────────────────────────────────────
class AircraftCache:
    def __init__(self):
        self._state: dict[str, dict] = defaultdict(dict)

    def update_and_get(self, row: dict) -> dict:
        icao = row.get("icao", "")
        if not icao:
            return row
        cached = self._state[icao]
        merged = dict(cached)
        for k, v in row.items():
            if v not in ("", None):
                merged[k] = v
        for meta in ("message_type", "transmission_type", "session_id",
                     "aircraft_id", "flight_id", "date_generated",
                     "time_generated", "date_logged", "time_logged",
                     "ship_name", "logged_at"):
            merged[meta] = row.get(meta, "")
        self._state[icao] = merged
        return merged


# ── TCP Listener ──────────────────────────────────────────────────────────────
class TCPListener(threading.Thread):
    def __init__(self, host, port, ship_name, data_queue, stop_event, on_stats):
        super().__init__(daemon=True, name="TCPListener")
        self.host       = host
        self.port       = port
        self.ship_name  = ship_name
        self.data_queue = data_queue
        self.stop_event = stop_event
        self.on_stats   = on_stats
        self.cache      = AircraftCache()

    def run(self):
        buf = ""
        while not self.stop_event.is_set():
            try:
                log.info(f"Connecting  {self.host}:{self.port}")
                with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                    s.settimeout(10.0)
                    s.connect((self.host, self.port))
                    s.settimeout(2.0)
                    log.info("TCP connected")
                    while not self.stop_event.is_set():
                        try:
                            chunk = s.recv(4096).decode("utf-8", errors="ignore")
                            if not chunk:
                                break
                            buf += chunk
                            lines = buf.split("\n")
                            buf = lines[-1]
                            for line in lines[:-1]:
                                row = parse_sbs_line(line, self.ship_name)
                                if row:
                                    merged = self.cache.update_and_get(row)
                                    try:
                                        self.data_queue.put_nowait(merged)
                                        self.on_stats("rx")
                                    except queue.Full:
                                        log.warning("Queue full — row dropped")
                        except socket.timeout:
                            continue
                        except Exception as exc:
                            log.error(f"Recv error: {exc}")
                            break
            except Exception as exc:
                if not self.stop_event.is_set():
                    log.error(f"TCP error: {exc}  — retry in {RECONNECT_DELAY}s")
                    time.sleep(RECONNECT_DELAY)


# ── Batch CSV Writer ───────────────────────────────────────────────────────────
class BatchWriter(threading.Thread):
    def __init__(self, data_queue, stop_event, csv_path, on_stats):
        super().__init__(daemon=True, name="BatchWriter")
        self.data_queue   = data_queue
        self.stop_event   = stop_event
        self.csv_path     = csv_path
        self.on_stats     = on_stats
        self.rows_written = 0

    def _flush(self, writer, file_obj, batch):
        writer.writerows(batch)
        file_obj.flush()
        self.rows_written += len(batch)
        self.on_stats("write", len(batch))

    def run(self):
        with open(self.csv_path, "a", newline="", encoding="utf-8") as f:
            writer     = csv.DictWriter(f, fieldnames=CSV_HEADER, extrasaction="ignore")
            last_flush = time.monotonic()
            while not self.stop_event.is_set() or not self.data_queue.empty():
                batch = []
                try:
                    while len(batch) < BATCH_SIZE:
                        batch.append(self.data_queue.get_nowait())
                except queue.Empty:
                    pass
                now = time.monotonic()
                if batch and (len(batch) >= BATCH_SIZE or now - last_flush >= BATCH_INTERVAL):
                    self._flush(writer, f, batch)
                    last_flush = now
                elif not batch:
                    time.sleep(0.1)
            tail = []
            while not self.data_queue.empty():
                try:
                    tail.append(self.data_queue.get_nowait())
                except queue.Empty:
                    break
            if tail:
                self._flush(writer, f, tail)
        log.info(f"Writer closed  total_rows={self.rows_written:,}")


# ── Session ───────────────────────────────────────────────────────────────────
class Session:
    def __init__(self, ship_name: str):
        self.ship_name = ship_name
        self.start_ts  = datetime.now()
        self.stop_ts   = None
        self._running  = DATA_DIR / f"{ship_name}_{self.start_ts.strftime('%Y%m%d_%H%M%S')}_RUNNING.csv"
        self._final    = None

    def init_csv(self):
        with open(self._running, "w", newline="", encoding="utf-8") as f:
            csv.DictWriter(f, fieldnames=CSV_HEADER).writeheader()
        log.info(f"Session started  {self._running.name}")

    def finalize(self) -> Path:
        self.stop_ts = datetime.now()
        name = (
            f"{self.ship_name}"
            f"_{self.start_ts.strftime('%Y%m%d_%H%M%S')}"
            f"_TO_{self.stop_ts.strftime('%Y%m%d_%H%M%S')}.csv"
        )
        self._final = DATA_DIR / name
        if self._running.exists():
            self._running.rename(self._final)
        log.info(f"Session saved  {self._final.name}")
        return self._final

    def mark_incomplete(self):
        if self._running.exists():
            inc = Path(str(self._running).replace("_RUNNING.csv", "_INCOMPLETE.csv"))
            self._running.rename(inc)
            log.warning(f"Session incomplete  {inc.name}")

    @property
    def csv_path(self) -> Path:
        return self._running

    @property
    def final_path(self) -> Path | None:
        return self._final



def export_to_excel(csv_path: Path) -> Path:
    try:
        from openpyxl import Workbook
        from openpyxl.styles import Font, PatternFill, Alignment
        from openpyxl.cell import WriteOnlyCell
    except ImportError:
        raise RuntimeError("openpyxl not installed.  Run:  pip install openpyxl")

    xlsx_path = csv_path.with_suffix(".xlsx")
    wb = Workbook(write_only=True)
    ws = wb.create_sheet("ADS-B Data")

    hdr_font  = Font(bold=True, color="F5F5F0", name="Courier New")
    hdr_fill  = PatternFill("solid", fgColor="0D0D0D")
    hdr_align = Alignment(horizontal="center")

    with open(csv_path, "r", encoding="utf-8", newline="") as f:
        for i, row in enumerate(csv.reader(f)):
            cells = []
            for val in row:
                c = WriteOnlyCell(ws, value=val)
                if i == 0:
                    c.font      = hdr_font
                    c.fill      = hdr_fill
                    c.alignment = hdr_align
                cells.append(c)
            ws.append(cells)

    wb.save(xlsx_path)
    log.info(f"Excel exported  {xlsx_path.name}")
    return xlsx_path


# ── Color Palette ─────────────────────────────────────────────────────────────
C = {
    "bg":          "#080C0F",
    "surface":     "#0E1419",
    "border":      "#1C2730",
    "border_hi":   "#2A3D50",
    "text":        "#D4D8DC",
    "text_dim":    "#4A5668",
    "text_accent": "#7EC8E3",
    "green":       "#2EC27E",
    "green_dim":   "#1A7A4A",
    "red":         "#C0392B",
    "amber":       "#E0A030",
    "mono":        "Courier New",
    "ui":          "Helvetica",
}


# ── Widgets ───────────────────────────────────────────────────────────────────
class ShipNameDialog(tk.Toplevel):
    def __init__(self, parent, callback):
        super().__init__(parent)
        self.title("Ship Name")
        self.configure(bg=C["bg"])
        self.resizable(False, False)
        self.grab_set()
        self.callback = callback
        self._build()
        self.transient(parent)
        self.geometry("360x220")

    def _build(self):
        tk.Frame(self, height=8, bg=C["bg"]).pack()
        tk.Label(self, text="SHIP NAME", bg=C["bg"], fg=C["text_dim"],
                 font=(C["mono"], 8, "bold")).pack(pady=(14, 2))
        tk.Label(self, text="Enter Ship Name", bg=C["bg"], fg=C["text"],
                 font=(C["ui"], 11)).pack(pady=(0, 14))
        self._entry = tk.Entry(
            self, font=(C["mono"], 13), width=22,
            bg=C["surface"], fg=C["text"],
            insertbackground=C["text_accent"],
            relief="flat", bd=0,
            highlightthickness=1,
            highlightbackground=C["border_hi"],
            highlightcolor=C["text_accent"],
        )
        self._entry.pack(ipady=6, padx=40)
        self._entry.focus()
        tk.Frame(self, height=16, bg=C["bg"]).pack()
        tk.Button(
            self, text="CONFIRM", command=self._confirm,
            bg=C["green"], fg=C["bg"],
            font=(C["mono"], 10, "bold"),
            relief="flat", cursor="hand2",
            activebackground=C["green_dim"],
            activeforeground=C["text"],
            padx=20, pady=6,
        ).pack()
        self.bind("<Return>", lambda _: self._confirm())

    def _confirm(self):
        name = self._entry.get().strip()
        if not name:
            self._entry.config(highlightbackground=C["red"])
            return
        self.callback(name)
        self.destroy()


class StatTile(tk.Frame):
    def __init__(self, parent, label: str, **kw):
        super().__init__(parent, bg=C["surface"],
                         highlightthickness=1,
                         highlightbackground=C["border"], **kw)
        tk.Label(self, text=label.upper(), bg=C["surface"], fg=C["text_dim"],
                 font=(C["mono"], 7, "bold")).pack(pady=(10, 0))
        self._val = tk.Label(self, text="0", bg=C["surface"], fg=C["text"],
                             font=(C["mono"], 20, "bold"))
        self._val.pack(pady=(2, 10))

    def set(self, value: str):
        self._val.config(text=value)

    def set_color(self, color: str):
        self._val.config(fg=color)


# ── Main App ──────────────────────────────────────────────────────────────────
class App(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title("ADS-B TCP LOGGER  //  FULL COLUMN")
        self.resizable(False, False)
        self.configure(bg=C["bg"])

        self._cfg         = load_config()
        self._ship_name   = self._cfg.get("ship_name", "")
        self._session     = None
        self._listener    = None
        self._writer      = None
        self._stop_event  = None
        self._data_queue  = None
        self._rx_count    = 0
        self._write_count = 0
        self._running     = False
        self._start_time  = None
        self._blink       = True

        self._build_ui()

        if not self._ship_name:
            self.after(120, self._ask_ship_name)
        else:
            self._lbl_ship.config(text=self._ship_name.upper())
            self._check_orphans()

    def _ask_ship_name(self):
        def on_confirm(name):
            self._ship_name = name
            self._cfg["ship_name"] = name
            save_config(self._cfg)
            self._lbl_ship.config(text=name.upper())
            self._check_orphans()
        ShipNameDialog(self, on_confirm)

    def _check_orphans(self):
        for f in DATA_DIR.glob("*_RUNNING.csv"):
            target = Path(str(f).replace("_RUNNING.csv", "_INCOMPLETE.csv"))
            f.rename(target)
            log.warning(f"Orphan renamed: {target.name}")

    # ── UI ────────────────────────────────────────────────────────────────
    def _build_ui(self):
        W = 640

        # Title bar
        title_bar = tk.Frame(self, bg=C["bg"])
        title_bar.pack(fill="x", padx=20, pady=(18, 0))

        # Centred title
        tk.Label(title_bar, text="ADS-B TCP LOGGER",
                 bg=C["bg"], fg=C["text"],
                 font=(C["mono"], 15, "bold")).pack(side="left", expand=True)

        ship_col = tk.Frame(title_bar, bg=C["bg"])
        ship_col.pack(side="right")
        tk.Label(ship_col, text="SHIP NAME", bg=C["bg"], fg=C["text_dim"],
                 font=(C["mono"], 7, "bold")).pack(anchor="e")
        self._lbl_ship = tk.Label(ship_col, text="—",
                                   bg=C["bg"], fg=C["text_accent"],
                                   font=(C["mono"], 11, "bold"))
        self._lbl_ship.pack(anchor="e")

        tk.Frame(self, height=1, bg=C["border"]).pack(fill="x", pady=(12, 0))

        # Connection row
        conn = tk.Frame(self, bg=C["bg"])
        conn.pack(fill="x", padx=20, pady=(14, 0))

        def field(parent, label_text, default, width):
            col = tk.Frame(parent, bg=C["bg"])
            col.pack(side="left", padx=(0, 18))
            tk.Label(col, text=label_text, bg=C["bg"], fg=C["text_dim"],
                     font=(C["mono"], 7, "bold")).pack(anchor="w")
            e = tk.Entry(col, width=width, font=(C["mono"], 11),
                         bg=C["surface"], fg=C["text"],
                         insertbackground=C["text_accent"],
                         relief="flat", bd=0,
                         highlightthickness=1,
                         highlightbackground=C["border"],
                         highlightcolor=C["text_accent"])
            e.insert(0, default)
            e.pack(ipady=5, pady=(3, 0))
            return e

        self._ent_host = field(conn, "SOURCE HOST", "127.0.0.1", 18)
        self._ent_port = field(conn, "SOURCE PORT", "30003", 7)

        # Live indicator (right-aligned)
        right = tk.Frame(conn, bg=C["bg"])
        right.pack(side="right", pady=(12, 0))

        ind_row = tk.Frame(right, bg=C["bg"])
        ind_row.pack(anchor="e")
        self._live_canvas = tk.Canvas(ind_row, width=10, height=10,
                                      bg=C["bg"], highlightthickness=0)
        self._live_canvas.pack(side="left", padx=(0, 5))
        self._live_dot = self._live_canvas.create_oval(1, 1, 9, 9,
                                                       fill=C["border"], outline="")
        self._lbl_live = tk.Label(ind_row, text="IDLE",
                                  bg=C["bg"], fg=C["text_dim"],
                                  font=(C["mono"], 8, "bold"))
        self._lbl_live.pack(side="left")

        tk.Frame(self, height=1, bg=C["border"]).pack(fill="x", pady=(14, 0))

        # Buttons
        ctrl = tk.Frame(self, bg=C["bg"])
        ctrl.pack(fill="x", padx=20, pady=14)

        def btn(parent, text, cmd, bg, fg, state="normal"):
            return tk.Button(parent, text=text, command=cmd,
                             bg=bg, fg=fg,
                             font=(C["mono"], 10, "bold"),
                             relief="flat", cursor="hand2",
                             activebackground=C["border_hi"],
                             activeforeground=C["text"],
                             padx=18, pady=7, state=state)

        self._btn_start      = btn(ctrl, "START",           self._start_session, C["green"],     C["bg"])
        self._btn_stop       = btn(ctrl, "STOP",            self._stop_session,  C["border"],    C["text_dim"], "disabled")
        self._btn_ship_name  = btn(ctrl, "CHANGE SHIP NAME",self._ask_ship_name, C["border_hi"], C["text"])

        # Left-aligned: START / STOP
        self._btn_start.pack(side="left", padx=(0, 8))
        self._btn_stop.pack(side="left", padx=(0, 8))

        # Right-aligned: CHANGE SHIP NAME  |  EXPORT EXCEL
        self._btn_export = btn(ctrl, "EXPORT EXCEL", self._export_excel, C["border"], C["text_dim"], "disabled")
        self._btn_export.pack(side="right")
        self._btn_ship_name.pack(side="right", padx=(0, 8))

        tk.Frame(self, height=1, bg=C["border"]).pack(fill="x")

        # Stats tiles — Written, Duration only
        tiles = tk.Frame(self, bg=C["bg"])
        tiles.pack(fill="x", padx=20, pady=14)
        tiles.grid_columnconfigure((0, 1), weight=1)

        def tile(label, col):
            t = StatTile(tiles, label)
            t.grid(row=0, column=col, sticky="ew", padx=(0 if col == 0 else 5, 0))
            return t

        self._tile_wr  = tile("Written",  0)
        self._tile_dur = tile("Duration", 1)

        tk.Frame(self, height=1, bg=C["border"]).pack(fill="x")

        # Status bar
        status_bar = tk.Frame(self, bg=C["bg"])
        status_bar.pack(fill="x")
        self._lbl_status = tk.Label(status_bar, text="  Ready",
                                    bg=C["bg"], fg=C["text_dim"],
                                    font=(C["mono"], 8), anchor="w")
        self._lbl_status.pack(side="left", fill="x", expand=True, ipady=4, padx=4)

        file_row = tk.Frame(self, bg=C["bg"])
        file_row.pack(fill="x", padx=20, pady=(6, 14))
        tk.Label(file_row, text="SAVED FILE", bg=C["bg"], fg=C["text_dim"],
                 font=(C["mono"], 7, "bold")).pack(anchor="w")
        self._lbl_file = tk.Label(file_row, text="—",
                                  bg=C["bg"], fg=C["text_accent"],
                                  font=(C["mono"], 8), anchor="w",
                                  wraplength=W - 40)
        self._lbl_file.pack(anchor="w")

        self.geometry(f"{W}x370")
        self._tick()

    # ── Start ─────────────────────────────────────────────────────────────
    def _start_session(self):
        host     = self._ent_host.get().strip()
        port_str = self._ent_port.get().strip()

        if not port_str.isdigit():
            messagebox.showerror("Error", "Source port must be a number.")
            return
        if not self._ship_name:
            messagebox.showerror("Error", "No ship name configured.")
            return

        port = int(port_str)

        self._rx_count    = 0
        self._write_count = 0
        self._stop_event  = threading.Event()
        self._data_queue  = queue.Queue(maxsize=QUEUE_MAXSIZE)

        self._session = Session(self._ship_name)
        self._session.init_csv()

        self._listener = TCPListener(
            host, port, self._ship_name,
            self._data_queue, self._stop_event, self._on_stats,
        )
        self._writer = BatchWriter(
            self._data_queue, self._stop_event,
            self._session.csv_path, self._on_stats,
        )

        self._listener.start()
        self._writer.start()
        self._start_time = datetime.now()
        self._running    = True

        self._btn_start.config(state="disabled",  bg=C["border"],  fg=C["text_dim"])
        self._btn_stop.config(state="normal",      bg=C["red"],     fg=C["text"])
        self._btn_export.config(state="disabled",  bg=C["border"],  fg=C["text_dim"])
        self._btn_ship_name.config(state="disabled")
        for e in (self._ent_host, self._ent_port):
            e.config(state="disabled")

        self._set_status(f"LIVE  {self._ship_name}  {host}:{port}")
        self._lbl_live.config(text="LIVE", fg=C["green"])

    # ── Stop ──────────────────────────────────────────────────────────────
    def _stop_session(self):
        if not self._running:
            return
        self._running = False
        self._stop_event.set()
        self._set_status("Flushing buffers...")
        self.update()

        if self._writer:
            self._writer.join(timeout=12)

        final = self._session.finalize()

        self._btn_start.config(state="normal",    bg=C["green"],     fg=C["bg"])
        self._btn_stop.config(state="disabled",   bg=C["border"],    fg=C["text_dim"])
        self._btn_export.config(state="normal",   bg=C["border_hi"], fg=C["text"])
        self._btn_ship_name.config(state="normal")
        for e in (self._ent_host, self._ent_port):
            e.config(state="normal")

        self._lbl_live.config(text="IDLE", fg=C["text_dim"])
        self._live_canvas.itemconfig(self._live_dot, fill=C["border"])
        self._set_status(f"Saved  {final.name}")
        self._lbl_file.config(text=str(final.resolve()))

    # ── Export ────────────────────────────────────────────────────────────
    def _export_excel(self):
        if not self._session or not self._session.final_path:
            messagebox.showwarning("Warning", "No completed session available.")
            return
        self._set_status("Exporting to Excel...")
        self._btn_export.config(state="disabled")
        self.update()
        csv_path = self._session.final_path

        def run():
            try:
                xlsx = export_to_excel(csv_path)
                self.after(0, lambda: self._set_status(f"Exported  {xlsx.name}"))
                self.after(0, lambda: self._btn_export.config(state="normal"))
                self.after(0, lambda: messagebox.showinfo("Export Complete", str(xlsx.resolve())))
            except Exception as exc:
                self.after(0, lambda: messagebox.showerror("Export Error", str(exc)))
                self.after(0, lambda: self._set_status("Export failed"))
                self.after(0, lambda: self._btn_export.config(state="normal"))

        threading.Thread(target=run, daemon=True).start()

    # ── Stats ─────────────────────────────────────────────────────────────
    def _on_stats(self, event: str, count: int = 1):
        if event == "rx":
            self._rx_count += count
        elif event == "write":
            self._write_count += count

    # ── 1 Hz tick ─────────────────────────────────────────────────────────
    def _tick(self):
        self._tile_wr.set(f"{self._write_count:,}")

        if self._running and self._start_time:
            elapsed = datetime.now() - self._start_time
            h, rem  = divmod(int(elapsed.total_seconds()), 3600)
            m, s    = divmod(rem, 60)
            self._tile_dur.set(f"{h:02d}:{m:02d}:{s:02d}")
            self._blink = not self._blink
            self._live_canvas.itemconfig(
                self._live_dot,
                fill=C["green"] if self._blink else C["bg"]
            )

        self.after(1000, self._tick)

    def _set_status(self, msg: str):
        self._lbl_status.config(text=f"  {msg}")

    # ── Close ─────────────────────────────────────────────────────────────
    def on_close(self):
        if self._running:
            if messagebox.askyesno("Quit", "Session is active. Stop and save before quitting?"):
                self._stop_session()
            else:
                return
        if self._session and not self._session.final_path:
            self._session.mark_incomplete()
        self.destroy()


# ── Entry Point ───────────────────────────────────────────────────────────────
if __name__ == "__main__":
    app = App()
    app.protocol("WM_DELETE_WINDOW", app.on_close)
    app.mainloop()
