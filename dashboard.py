"""
dashboard.py — ArbitrageX Command Center
==============================================
A professional sidebar-driven Streamlit dashboard.
"""

import contextlib
import json
import os
import queue
import sqlite3
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse

import pandas as pd
import streamlit as st

# ── PATH SETUP ────────────────────────────────────────────────────────────────
_ROOT = Path(__file__).resolve().parent
_CORE = _ROOT / "core"
_DATA = _ROOT / "data"
for _p in [str(_ROOT), str(_CORE)]:
    if _p not in sys.path:
        sys.path.insert(0, _p)

DB_FILE    = _DATA / "arbitrage_data.db"
SITES_JSON = _DATA / "sites.json"

# ── NAMED CONSTANTS ───────────────────────────────────────────────────────────
SCRAPER_ACTIVE_MINUTES = 15   
MAX_LOG_LINES          = 500  
LOG_TAIL_MAIN          = 120  
LOG_TAIL_STATUS        = 50   
MAX_DEALS_DISPLAY      = 500  
AUTO_REFRESH_SLEEP_S   = 1.5  
MAX_RUN_HISTORY        = 200  
DEFAULT_RETRY_ATTEMPTS = 2    
DEFAULT_RETRY_DELAY_S  = 5    


# ── PROCESS MANAGER ───────────────────────────────────────────────────────────
class ProcessManager:
    def __init__(self, label: str = "process") -> None:
        self.label = label
        self._proc: subprocess.Popen | None = None
        self._lock = threading.Lock()
        self._queue: queue.Queue[str] = queue.Queue()
        self._reader_thread: threading.Thread | None = None
        self.log: list[str] = []
        self.run_id: int | None = None          
        self.started_at: float | None = None    
        self.finished_at: float | None = None   
        self.attempt: int = 0                   
        self.max_attempts: int = 1              
        self.retry_delay: float = DEFAULT_RETRY_DELAY_S
        self._cmd: list[str] = []
        self._cwd: str = ""

    @property
    def is_running(self) -> bool:
        with self._lock:
            return self._proc is not None and self._proc.poll() is None

    @property
    def pid(self) -> int | None:
        with self._lock:
            return self._proc.pid if self._proc else None

    def poll(self) -> int | None:
        with self._lock:
            return self._proc.poll() if self._proc else None

    def start(self, cmd: list[str], cwd: str) -> bool:
        with self._lock:
            if self._proc and self._proc.poll() is None:
                return False
            self.log.clear()
            self._cmd = cmd
            self._cwd = cwd
            self.attempt += 1
            self.started_at = time.time()
            self.finished_at = None
            self._proc = subprocess.Popen(
                cmd, cwd=cwd,
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                text=True, bufsize=1,
            )
            self._reader_thread = threading.Thread(
                target=self._reader,
                args=(self._proc.stdout,),
                daemon=True,
            )
            self._reader_thread.start()
            return True

    def start_fresh(self, cmd: list[str], cwd: str, max_attempts: int = 1, retry_delay: float = DEFAULT_RETRY_DELAY_S) -> bool:
        self.attempt = 0
        self.max_attempts = max_attempts
        self.retry_delay = retry_delay
        self.run_id = None
        return self.start(cmd, cwd)

    def should_retry(self) -> bool:
        rc = self.poll()
        return rc is not None and rc != 0 and self.attempt < self.max_attempts

    def stop(self) -> bool:
        with self._lock:
            if not self._proc:
                return False
            try:
                self._proc.terminate()
                try:
                    self._proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    self._proc.kill()
                    self._proc.wait()
                self._append_log("⏹ Stopped by user.")
                return True
            except Exception as e:
                self._append_log(f"❌ Stop error: {e}")
                return False
            finally:
                self._proc = None

    def _append_log(self, msg: str) -> None:
        self.log.append(f"[{datetime.now():%H:%M:%S}] {msg}")
        if len(self.log) > MAX_LOG_LINES:
            self.log = self.log[-MAX_LOG_LINES:]

    def _reader(self, pipe) -> None:
        try:
            for line in pipe:
                stripped = line.rstrip()
                if stripped:
                    self._queue.put(f"[{datetime.now():%H:%M:%S}] {stripped}")
        except Exception:
            pass

    def drain(self) -> list[str]:
        lines: list[str] = []
        try:
            while True:
                lines.append(self._queue.get_nowait())
        except queue.Empty:
            pass
        if lines:
            self.log.extend(lines)
            if len(self.log) > MAX_LOG_LINES:
                self.log = self.log[-MAX_LOG_LINES:]
        if self._proc is not None and self._proc.poll() is not None and self.finished_at is None:
            self.finished_at = time.time()
        return lines

    def exit_status(self) -> str | None:
        rc = self.poll()
        if rc is None:
            return None
        suffix = f" (attempt {self.attempt}/{self.max_attempts})" if self.max_attempts > 1 else ""
        return "✅ Completed successfully" + suffix if rc == 0 else f"⚠️ Exited with code {rc}" + suffix


# ── SINGLETON MANAGERS ────────────────────────────────────────────────────────
if "scraper_pool" not in st.session_state:
    st.session_state.scraper_pool = {}
if "brain_manager" not in st.session_state:
    st.session_state.brain_manager = ProcessManager(label="resell_brain")
if "loop_mode" not in st.session_state:
    st.session_state.loop_mode = False
if "loop_cooldown_s" not in st.session_state:
    st.session_state.loop_cooldown_s = 60
if "slot_jobs" not in st.session_state:
    st.session_state.slot_jobs = {}

_pool:  dict[str, ProcessManager] = st.session_state.scraper_pool
_brain: ProcessManager             = st.session_state.brain_manager


def _any_scraper_running() -> bool:
    return any(pm.is_running for pm in _pool.values())


def _active_count() -> int:
    return sum(1 for pm in _pool.values() if pm.is_running)


# ── BRAIN LAUNCHER ────────────────────────────────────────────────────────────
def _launch_brain() -> None:
    brain_path = _ROOT / "resell_brain.py"
    if not brain_path.exists():
        brain_path = _CORE / "resell_brain.py"
    if not brain_path.exists():
        st.error(
            f"❌ resell_brain.py not found.\n"
            f"Searched:\n• {_ROOT / 'resell_brain.py'}\n• {_CORE / 'resell_brain.py'}"
        )
        return

    if _brain.is_running:
        st.warning(f"🧠 Brain is already running (PID {_brain.pid})")
        return

    cmd = [sys.executable, str(brain_path)]
    if not _brain.start(cmd, str(_ROOT)):
        st.error("❌ Failed to start Resell Brain — process manager reported failure.")
        return

    _brain._append_log(f"🧠 Launching Resell Brain…")
    _brain._append_log(f"   Script: {brain_path}")

    time.sleep(0.4)
    _brain.drain()

    rc = _brain.poll()
    if rc is not None:
        st.error(
            f"❌ Resell Brain exited immediately (code {rc}). "
            "Check the log below for the error."
        )
    else:
        st.success("🧠 Resell Brain started!")

    st.rerun()


# ── DB HELPERS ────────────────────────────────────────────────────────────────
@contextlib.contextmanager
def _get_conn():
    if not DB_FILE.exists():
        yield None
        return
    conn = sqlite3.connect(DB_FILE, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        yield conn
    finally:
        conn.close()


def _setting_get(conn: sqlite3.Connection, key: str, fallback: str = "") -> str:
    try:
        row = conn.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
        return row["value"] if row else fallback
    except sqlite3.Error:
        return fallback


def _setting_set(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        "INSERT INTO settings (key, value) VALUES (?,?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, value),
    )
    conn.commit()


def _ensure_db() -> bool:
    try:
        from core.shared import init_db_file
        init_db_file(DB_FILE, _DATA)
        _ensure_extra_tables()
        return True
    except Exception as e:
        st.error(f"❌ DB init failed: {e}")
        return False


def _ensure_extra_tables() -> None:
    if not DB_FILE.exists():
        return
    with sqlite3.connect(DB_FILE, check_same_thread=False) as conn:
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS scraper_runs (
                id          INTEGER PRIMARY KEY AUTOINCREMENT,
                slot        TEXT    NOT NULL,
                url         TEXT    NOT NULL,
                goal        TEXT    NOT NULL,
                attempt     INTEGER NOT NULL DEFAULT 1,
                max_attempts INTEGER NOT NULL DEFAULT 1,
                started_at  REAL    NOT NULL,
                finished_at REAL,
                exit_code   INTEGER,
                products    INTEGER,
                status      TEXT    NOT NULL DEFAULT 'running'
            );
            CREATE INDEX IF NOT EXISTS idx_runs_slot ON scraper_runs(slot);
            CREATE INDEX IF NOT EXISTS idx_runs_started ON scraper_runs(started_at DESC);

            CREATE TABLE IF NOT EXISTS site_overrides (
                domain      TEXT PRIMARY KEY,
                proxy_url   TEXT,
                extra_cookies TEXT,
                notes       TEXT
            );
        """)


def _run_insert(conn: sqlite3.Connection, slot: str, url: str, goal: str, attempt: int, max_attempts: int, started_at: float) -> int:
    cur = conn.execute(
        "INSERT INTO scraper_runs (slot,url,goal,attempt,max_attempts,started_at,status) "
        "VALUES (?,?,?,?,?,?,'running')",
        (slot, url, goal, attempt, max_attempts, started_at),
    )
    conn.commit()
    return cur.lastrowid


def _run_finish(run_id: int, exit_code: int, products: int | None = None) -> None:
    if not DB_FILE.exists() or run_id is None:
        return
    try:
        with sqlite3.connect(DB_FILE, check_same_thread=False) as conn:
            status = "success" if exit_code == 0 else "failed"
            conn.execute(
                "UPDATE scraper_runs SET finished_at=?,exit_code=?,products=?,status=? WHERE id=?",
                (time.time(), exit_code, products, status, run_id),
            )
            conn.commit()
    except Exception:
        pass


def _run_count_products(slot: str, since: float) -> int | None:
    if not DB_FILE.exists():
        return None
    try:
        with sqlite3.connect(DB_FILE, check_same_thread=False) as conn:
            row = conn.execute(
                "SELECT COUNT(*) FROM listings WHERE platform=? AND timestamp>=?",
                (slot, since),
            ).fetchone()
            return int(row[0]) if row else 0
    except Exception:
        return None


# ── PER-DOMAIN OVERRIDE HELPERS ───────────────────────────────────────────────
def _get_site_override(conn: sqlite3.Connection, domain: str) -> dict:
    try:
        row = conn.execute(
            "SELECT proxy_url, extra_cookies, notes FROM site_overrides WHERE domain=?",
            (domain,),
        ).fetchone()
        if row:
            return {"proxy_url": row[0] or "", "extra_cookies": row[1] or "", "notes": row[2] or ""}
    except sqlite3.Error:
        pass
    return {"proxy_url": "", "extra_cookies": "", "notes": ""}


def _set_site_override(conn: sqlite3.Connection, domain: str, proxy_url: str, extra_cookies: str, notes: str) -> None:
    conn.execute(
        "INSERT INTO site_overrides (domain,proxy_url,extra_cookies,notes) VALUES (?,?,?,?) "
        "ON CONFLICT(domain) DO UPDATE SET proxy_url=excluded.proxy_url, "
        "extra_cookies=excluded.extra_cookies, notes=excluded.notes",
        (domain, proxy_url, extra_cookies, notes),
    )
    conn.commit()


# ── SITES.JSON HELPERS ────────────────────────────────────────────────────────
def load_sites() -> dict[str, dict]:
    if not SITES_JSON.exists():
        return {}
    with open(SITES_JSON, "r", encoding="utf-8") as f:
        return json.load(f)


def save_sites(data: dict[str, dict]) -> None:
    SITES_JSON.parent.mkdir(parents=True, exist_ok=True)
    with open(SITES_JSON, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)


def domain_from_url(url: str) -> str:
    host = urlparse(url).hostname or ""
    if host.startswith("www."):
        host = host[4:]
    return host


def _auto_register(url: str, sites: dict[str, dict]) -> bool:
    dom = domain_from_url(url)
    if not dom or dom in sites:
        return False
    parsed = urlparse(url)
    base = f"{parsed.scheme}://{parsed.netloc}"
    sites[dom] = {
        "name": dom.split(".")[0].capitalize(),
        "currency": "USD",
        "price_regex": r"[\$€£]|\d+[.,]\d{2}",
        "search_templates": [f"{base}/search?q={{query}}", f"{base}/s?k={{query}}"],
        "cookie_terms": ["accept", "agree", "allow", "ok"],
    }
    save_sites(sites)
    return True


# ── TAB: SCRAPER ──────────────────────────────────────────────────────────────
def render_tab_scraper() -> None:
    sites = load_sites()

    if sites:
        with st.expander("⚡ Quick Launch (registered sites)", expanded=True):
            cols = st.columns(min(len(sites), 4))
            for i, (domain, cfg) in enumerate(sites.items()):
                with cols[i % 4]:
                    if st.button(cfg["name"], key=f"ql_{domain}", use_container_width=True):
                        url = f"https://www.{domain}"
                        if st.session_state.scraper_queue:
                            st.session_state.scraper_queue[0]["url"] = url
                        st.session_state["q_url_0"] = url
                        st.rerun()

    st.divider()

    st.markdown("### ➕ Scraper Queue")
    st.caption("Add one or more URL + goal pairs, then launch all at once.")

    if "scraper_queue" not in st.session_state:
        st.session_state.scraper_queue = [{"url": "", "goal": "gaming laptop", "depth": 7}]
    queue_list: list[dict] = st.session_state.scraper_queue

    to_remove: list[int] = []
    for idx, job in enumerate(queue_list):
        c_url, c_goal, c_depth, c_del = st.columns([3, 2, 1, 0.4])
        with c_url:
            job["url"] = st.text_input(
                f"URL #{idx+1}", value=job.get("url", ""),
                placeholder="https://www.emag.ro", key=f"q_url_{idx}",
                label_visibility="collapsed" if idx > 0 else "visible",
            )
        with c_goal:
            job["goal"] = st.text_input(
                f"Goal #{idx+1}", value=job.get("goal", "gaming laptop"),
                placeholder="gaming laptop", key=f"q_goal_{idx}",
                label_visibility="collapsed" if idx > 0 else "visible",
            )
        with c_depth:
            job["depth"] = st.number_input(
                f"Depth #{idx+1}", min_value=1, max_value=15,
                value=job.get("depth", 7), key=f"q_depth_{idx}",
                label_visibility="collapsed" if idx > 0 else "visible",
            )
        with c_del:
            st.markdown("<br>" if idx == 0 else "", unsafe_allow_html=True)
            if len(queue_list) > 1 and st.button("✕", key=f"q_del_{idx}", help="Remove this job"):
                to_remove.append(idx)

    for idx in reversed(to_remove):
        queue_list.pop(idx)
        st.rerun()

    col_add, _ = st.columns([1, 5])
    with col_add:
        if st.button("➕ Add another site", use_container_width=True):
            queue_list.append({"url": "", "goal": queue_list[-1].get("goal", "gaming laptop"), "depth": 7})
            st.rerun()

    if _any_scraper_running():
        st.info(f"🟢 **{_active_count()} scraper(s) running**", icon="🤖")

    with st.expander("🔁 Retry Settings", expanded=False):
        rc1, rc2 = st.columns(2)
        with rc1:
            retry_attempts = st.number_input(
                "Max attempts per scraper", min_value=1, max_value=10,
                value=st.session_state.get("retry_attempts", DEFAULT_RETRY_ATTEMPTS),
                help="1 = no retry. On non-zero exit the scraper relaunches automatically.",
                key="retry_attempts",
            )
        with rc2:
            retry_delay = st.number_input(
                "Delay between retries (s)", min_value=1, max_value=120,
                value=st.session_state.get("retry_delay_s", DEFAULT_RETRY_DELAY_S),
                key="retry_delay_s",
            )

    st.divider()
    launch_col, stop_col, brain_col, _ = st.columns([2, 1, 2, 2])

    with launch_col:
        launch_all = st.button(
            "▶️ Launch All Scrapers", type="primary",
            use_container_width=True, disabled=_any_scraper_running(),
        )
    with stop_col:
        stop_all = st.button(
            "⏹ Stop All", use_container_width=True,
            disabled=not _any_scraper_running(),
        )
    with brain_col:
        brain_running = _brain.is_running
        run_brain = st.button(
            "🧠 Run Resell Brain" if not brain_running else "🧠 Brain Running…",
            type="primary" if not brain_running else "secondary",
            use_container_width=True, disabled=brain_running,
            help="Analyse all unanalyzed listings and flag arbitrage deals",
        )

    if stop_all:
        stopped = sum(1 for pm in _pool.values() if pm.is_running and pm.stop())
        st.warning(f"⏹ Stopped {stopped} scraper(s).")
        st.rerun()

    if launch_all:
        valid_jobs = [
            j for j in queue_list
            if j.get("url", "").startswith("http") and j.get("goal", "").strip()
        ]
        if not valid_jobs:
            st.error("Add at least one valid URL (must start with http) and goal.")
        elif _ensure_db():
            launched = 0
            current_sites = load_sites()
            r_attempts = int(st.session_state.get("retry_attempts", DEFAULT_RETRY_ATTEMPTS))
            r_delay    = float(st.session_state.get("retry_delay_s", DEFAULT_RETRY_DELAY_S))
            for job in valid_jobs:
                url   = job["url"].strip()
                goal  = job["goal"].strip()
                depth = int(job["depth"])
                slot  = f"{domain_from_url(url)}_{goal[:20]}"

                if _auto_register(url, current_sites):
                    st.toast(f"Auto-registered {domain_from_url(url)}")

                if slot not in _pool:
                    _pool[slot] = ProcessManager(label=slot)
                pm = _pool[slot]

                if pm.is_running:
                    st.warning(f"⚠️ Already running: {slot}")
                    continue

                scraper_path = _CORE / "universal_scraper.py"
                cmd = [sys.executable, str(scraper_path), url, "--goal", goal, "--depth", str(depth)]
                if pm.start_fresh(cmd, str(_ROOT), max_attempts=r_attempts, retry_delay=r_delay):
                    pm._append_log("🚀 Launching scraper…")
                    pm._append_log(f"   URL:  {url}")
                    pm._append_log(f"   Goal: {goal}")
                    st.session_state.slot_jobs[slot] = {"url": url, "goal": goal, "depth": depth}
                    try:
                        with sqlite3.connect(DB_FILE, check_same_thread=False) as _c:
                            pm.run_id = _run_insert(_c, slot, url, goal, pm.attempt, r_attempts, pm.started_at)
                    except Exception:
                        pass
                    launched += 1

            if launched:
                st.success(f"✅ Launched {launched} scraper(s)!")
                st.rerun()

    if run_brain:
        _launch_brain()

    st.divider()

    any_running = False
    for pm in list(_pool.values()) + [_brain]:
        pm.drain()
        if pm.is_running:
            any_running = True

    for slot, pm in list(_pool.items()):
        if pm.should_retry():
            rc = pm.poll()
            if pm.run_id is not None and pm.started_at is not None:
                products = _run_count_products(slot, pm.started_at)
                _run_finish(pm.run_id, rc, products)
            time.sleep(pm.retry_delay)
            pm._append_log(f"🔁 Auto-retry {pm.attempt + 1}/{pm.max_attempts} after exit {rc}…")
            if pm.start(pm._cmd, pm._cwd):
                any_running = True
                try:
                    with sqlite3.connect(DB_FILE, check_same_thread=False) as _c:
                        pm.run_id = _run_insert(
                            _c, slot,
                            next((j["url"] for j in st.session_state.get("scraper_queue", [])
                                  if domain_from_url(j.get("url", "")) in slot), slot),
                            slot, pm.attempt, pm.max_attempts, pm.started_at,
                        )
                except Exception:
                    pass
        elif not pm.is_running and pm.run_id is not None and pm.started_at is not None:
            rc = pm.poll()
            if rc is not None:
                products = _run_count_products(slot, pm.started_at)
                _run_finish(pm.run_id, rc, products)
                pm.run_id = None 

    if st.session_state.get("loop_mode"):
        cooldown = int(st.session_state.get("loop_cooldown_s", 60))
        for slot, pm in list(_pool.items()):
            if pm.is_running or pm.run_id is not None:
                continue 
            job = st.session_state.slot_jobs.get(slot)
            if not job:
                continue
            if pm.started_at is None:
                continue
            finish_ts = pm.finished_at or pm.started_at or 0
            elapsed = time.time() - finish_ts
            if elapsed < cooldown:
                any_running = True  
                continue
            url   = job["url"]
            goal  = job["goal"]
            depth = job["depth"]
            r_attempts = int(st.session_state.get("retry_attempts", DEFAULT_RETRY_ATTEMPTS))
            r_delay    = float(st.session_state.get("retry_delay_s", DEFAULT_RETRY_DELAY_S))
            scraper_path = _CORE / "universal_scraper.py"
            cmd = [sys.executable, str(scraper_path), url, "--goal", goal, "--depth", str(depth)]
            if pm.start_fresh(cmd, str(_ROOT), max_attempts=r_attempts, retry_delay=r_delay):
                pm._append_log(f"♾️  Loop relaunch #{pm.attempt} — cooldown {cooldown}s elapsed")
                pm._append_log(f"   URL:  {url}")
                pm._append_log(f"   Goal: {goal}")
                any_running = True
                try:
                    with sqlite3.connect(DB_FILE, check_same_thread=False) as _c:
                        pm.run_id = _run_insert(_c, slot, url, goal, pm.attempt, r_attempts, pm.started_at)
                except Exception:
                    pass

    active_slots = [slot for slot, pm in _pool.items() if pm.log or pm.is_running]
    if active_slots:
        st.markdown("### 📋 Scraper Logs")

        completed_slots = [s for s in active_slots if not _pool[s].is_running]
        if completed_slots:
            if st.button(f"🗑️ Clear {len(completed_slots)} completed", key="clear_all_done"):
                for s in completed_slots:
                    del st.session_state.scraper_pool[s]
                st.rerun()

        if len(active_slots) == 1:
            _render_log_panel(active_slots[0], _pool[active_slots[0]])
        else:
            log_tabs = st.tabs([f"🕷️ {s}" for s in active_slots])
            for tab, slot in zip(log_tabs, active_slots):
                with tab:
                    _render_log_panel(slot, _pool[slot])
    else:
        st.info("Launch scrapers above to see live output here.")

    if _brain.log:
        st.markdown("### 🧠 Resell Brain Log")
        _render_log_panel("resell_brain", _brain)

    ctrl1, ctrl2, ctrl3, _ = st.columns([1, 1, 1, 3])
    with ctrl1:
        auto_refresh = st.toggle("Auto-refresh", value=any_running)
    with ctrl2:
        loop_mode = st.toggle(
            "♾️ Loop mode",
            value=st.session_state.loop_mode,
            help="Automatically relaunch each scraper after it finishes.",
        )
        st.session_state.loop_mode = loop_mode
    with ctrl3:
        if loop_mode:
            cooldown_val = st.number_input(
                "Cooldown between runs (s)",
                min_value=5, max_value=3600,
                value=st.session_state.loop_cooldown_s,
                step=5,
                label_visibility="visible",
            )
            st.session_state.loop_cooldown_s = int(cooldown_val)

    if loop_mode and _pool:
        running_n  = _active_count()
        idle_slots = [s for s, p in _pool.items() if not p.is_running and s in st.session_state.slot_jobs]
        if idle_slots:
            first_pm = _pool[idle_slots[0]]
            finish_ts = first_pm.finished_at or first_pm.started_at or time.time()
            cooldown_left = max(0, int(st.session_state.loop_cooldown_s - (time.time() - finish_ts)))
            st.info(
                f"♾️ Loop active — {running_n} running, "
                f"{len(idle_slots)} cooling down (~{cooldown_left}s remaining)",
                icon="♾️",
            )

    if auto_refresh and (any_running or (loop_mode and bool(_pool))):
        time.sleep(AUTO_REFRESH_SLEEP_S)
        st.rerun()


def _render_log_panel(label: str, pm: ProcessManager) -> None:
    col_lbl, col_badge = st.columns([4, 1])
    with col_lbl:
        status_text = (
            f"🟢 Running (PID {pm.pid})" if pm.is_running
            else (pm.exit_status() or ("🔵 Idle" if not pm.log else "⚫ Complete"))
        )
        st.caption(f"**{label}** — {status_text}")
    with col_badge:
        if pm.is_running:
            if st.button("⏹ Stop", key=f"stop_{label}", use_container_width=True):
                pm.stop()
                st.rerun()
        else:
            if st.button("🗑️ Clear", key=f"clear_{label}", use_container_width=True,
                         help="Remove this completed log"):
                if label in st.session_state.scraper_pool:
                    del st.session_state.scraper_pool[label]
                elif label == "resell_brain":
                    st.session_state.brain_manager.log.clear()
                st.rerun()

    if pm.log:
        st.code("\n".join(pm.log[-LOG_TAIL_MAIN:]), language="bash")


# ── TAB: DEALS ────────────────────────────────────────────────────────────────
def render_tab_deals(conn: sqlite3.Connection) -> None:
    brain_col, _ = st.columns([2, 6])
    with brain_col:
        if _brain.is_running:
            st.info("🧠 Brain is running…")
        else:
            if st.button("🧠 Run Resell Brain now", use_container_width=True, type="primary"):
                _launch_brain()

    st.divider()

    try:
        platforms = [r[0] for r in conn.execute(
            "SELECT DISTINCT platform FROM listings ORDER BY platform").fetchall()]
    except sqlite3.Error:
        platforms = []

    col1, col2, col3 = st.columns([2, 2, 1])
    with col1:
        platform_filter = st.multiselect("Platform", options=platforms, default=platforms)
    with col2:
        try:
            cats = [r[0] for r in conn.execute(
                "SELECT DISTINCT category FROM listings WHERE is_deal=1 ORDER BY category"
            ).fetchall()]
        except sqlite3.Error:
            cats = []
        cat_filter = st.multiselect("Category", options=cats, default=cats)
    with col3:
        hide_defects = st.checkbox("Hide defects", value=True)

    try:
        _existing_cols = {
            row[1] for row in conn.execute("PRAGMA table_info(listings)").fetchall()
        }
        _extra = ""
        if "profit_score" in _existing_cols:
            _extra += ", profit_score"
        if "market_price" in _existing_cols:
            _extra += ", market_price"

        sql = (
            f"SELECT title, price, category, platform, scraped_at, "
            f"has_defect, is_suspect, url{_extra} "
            "FROM listings WHERE is_deal=1"
        )
        params: list = []
        if platform_filter:
            sql += f" AND platform IN ({','.join('?'*len(platform_filter))})"
            params.extend(platform_filter)
        if cat_filter:
            sql += f" AND category IN ({','.join('?'*len(cat_filter))})"
            params.extend(cat_filter)
        if hide_defects:
            sql += " AND has_defect=0"
        sql += f" ORDER BY scraped_at DESC LIMIT {MAX_DEALS_DISPLAY}"
        df = pd.read_sql_query(sql, conn, params=params)
    except Exception as e:
        st.error(f"DB error: {e}")
        return

    if df.empty:
        st.info("No deals found yet. Run the scraper then click **Run Resell Brain** to analyse listings.")
        return

    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Total Deals", len(df))
    m2.metric("Platforms", df["platform"].nunique())
    m3.metric("Categories", df["category"].nunique())
    m4.metric("⚠️ Suspect", int(df.get("is_suspect", pd.Series([0])).sum()))

    price_col = pd.to_numeric(df.get("price", pd.Series(dtype=float)), errors="coerce")

    has_market = "market_price" in df.columns and df["market_price"].notna().any()
    has_score  = "profit_score" in df.columns and df["profit_score"].notna().any()

    if has_market:
        market_col = pd.to_numeric(df["market_price"], errors="coerce")
        df["margin_%"] = ((market_col - price_col) / market_col.replace(0, float("nan")) * 100).round(1)
        df["profit_ron"] = (market_col - price_col).round(0)
    elif has_score:
        score_col = pd.to_numeric(df["profit_score"], errors="coerce")
        df["score"] = score_col.round(2)
    else:
        df["price_num"] = price_col.fillna(0)
        cat_max = df.groupby("category")["price_num"].transform("max").replace(0, 1)
        df["score"] = (1 - df["price_num"] / cat_max).round(2)
        df.drop(columns=["price_num"], inplace=True)

    st.download_button(
        "⬇️ Export CSV",
        data=df.to_csv(index=False),
        file_name=f"deals_{datetime.now():%Y%m%d_%H%M}.csv",
        mime="text/csv",
    )

    st.divider()

    display = df.copy()
    if "has_defect" in display.columns:
        display["has_defect"] = display["has_defect"].apply(lambda x: "⚠️ YES" if x else "✅ NO")
    if "is_suspect" in display.columns:
        display["is_suspect"] = display["is_suspect"].apply(lambda x: "🔴 YES" if x else "🟢 NO")
    try:
        display["price"] = pd.to_numeric(display["price"], errors="coerce").fillna(0).round(2)
    except Exception:
        pass

    col_rename = {
        "title": "Title", "price": "Price", "category": "Category",
        "platform": "Platform", "scraped_at": "Scraped At",
        "has_defect": "Defect", "is_suspect": "Suspect", "url": "URL",
    }
    
    if "margin_%" in display.columns:
        col_rename["margin_%"] = "Margin %"
    if "profit_ron" in display.columns:
        col_rename["profit_ron"] = "Est. Profit"
    if "score" in display.columns:
        col_rename["score"] = "Score"
        
    for _drop in ["profit_score", "market_price"]:
        display.drop(columns=[_drop], inplace=True, errors="ignore")

    display.rename(columns=col_rename, inplace=True)

    col_config: dict = {
        "URL":   st.column_config.LinkColumn("URL", display_text="🔗 Link"),
        "Price": st.column_config.NumberColumn("Price", format="%.2f"),
    }
    
    if "Margin %" in display.columns:
        col_config["Margin %"] = st.column_config.NumberColumn("Margin %", format="%.1f %%")
    if "Est. Profit" in display.columns:
        col_config["Est. Profit"] = st.column_config.NumberColumn("Est. Profit", format="+%d RON")
    if "Score" in display.columns:
        col_config["Score"] = st.column_config.ProgressColumn(
            "Score", min_value=0, max_value=1, format="%.2f"
        )

    # 🛑 WARNING FIX: use width="stretch"
    st.dataframe(
        display,
        width="stretch",
        hide_index=True,
        column_config=col_config,
    )

    st.divider()
    st.markdown("#### Deals by Platform")
    counts = df["platform"].value_counts().reset_index()
    counts.columns = ["Platform", "Deals"]
    st.bar_chart(counts.set_index("Platform"))


# ── TAB: STATUS ───────────────────────────────────────────────────────────────
def render_tab_status(conn: sqlite3.Connection) -> None:
    active = [(slot, pm) for slot, pm in _pool.items() if pm.is_running]
    if active:
        st.success(f"🟢 **{len(active)} scraper(s) live:** {', '.join(s for s, _ in active)}")
    else:
        st.info("⚫ No scrapers running.")

    if _brain.is_running:
        st.info(f"🧠 Resell Brain running (PID {_brain.pid})")

    now_ts       = time.time()
    threshold_ts = now_ts - SCRAPER_ACTIVE_MINUTES * 60

    try:
        df_plat = pd.read_sql_query(
            "SELECT platform, MAX(timestamp) AS last_ts, "
            "COUNT(*) AS total, SUM(is_deal) AS deals "
            "FROM listings GROUP BY platform ORDER BY platform",
            conn,
        )
    except Exception:
        df_plat = pd.DataFrame(columns=["platform", "last_ts", "total", "deals"])

    rows = []
    for _, row in df_plat.iterrows():
        last_ts = row["last_ts"]
        total   = int(row["total"] or 0)
        deals   = int(row["deals"] or 0)

        if last_ts and last_ts >= threshold_ts:
            status = "🟢 ACTIVE"
        elif last_ts:
            status = "🟡 IDLE"
        else:
            status = "⚫ NEVER"

        if last_ts:
            delta = int(now_ts - last_ts)
            last_seen = (
                f"{delta}s ago"       if delta < 60
                else f"{delta//60}m ago"   if delta < 3600
                else f"{delta//3600}h ago"
            )
        else:
            last_seen = "—"

        rows.append({
            "Platform": row["platform"], "Status": status,
            "Last Write": last_seen, "Total Listings": total, "Deals": deals,
        })

    if rows:
        # 🛑 WARNING FIX: use width="stretch"
        st.dataframe(pd.DataFrame(rows), width="stretch", hide_index=True)
    else:
        st.info("No data yet — run the scraper first.")

    st.divider()
    st.markdown("#### 📊 Database Overview")
    try:
        stats = conn.execute(
            "SELECT COUNT(*) AS total, SUM(is_analyzed) AS analyzed, "
            "SUM(is_deal) AS deals, SUM(is_suspect) AS suspect, "
            "SUM(has_defect) AS defects, MIN(scraped_at) AS first, MAX(scraped_at) AS last "
            "FROM listings"
        ).fetchone()
    except sqlite3.Error:
        stats = None

    if stats:
        c1, c2, c3, c4, c5 = st.columns(5)
        c1.metric("Total",    stats["total"]    or 0)
        c2.metric("Analyzed", stats["analyzed"] or 0)
        c3.metric("Deals",    stats["deals"]    or 0)
        c4.metric("Suspect",  stats["suspect"]  or 0)
        c5.metric("Defects",  stats["defects"]  or 0)
        if stats["first"]:
            st.caption(f"Data from **{stats['first']}** to **{stats['last']}**")

    st.divider()
    st.markdown("#### 📈 Listings Added (Last 24h by Hour)")
    cutoff = datetime.now() - timedelta(hours=24)
    try:
        df_h = pd.read_sql_query(
            "SELECT strftime('%H:00', scraped_at) AS hour, platform, COUNT(*) AS count "
            "FROM listings WHERE scraped_at>=? GROUP BY hour, platform ORDER BY hour",
            conn, params=(cutoff.strftime("%Y-%m-%d %H:%M:%S"),),
        )
    except Exception:
        df_h = pd.DataFrame()

    if not df_h.empty:
        pivot = df_h.pivot_table(index="hour", columns="platform", values="count", fill_value=0)
        st.bar_chart(pivot)
    else:
        st.info("No activity in the last 24 hours.")

    running_slots = [slot for slot, pm in _pool.items() if pm.is_running]
    if running_slots:
        st.divider()
        st.markdown("#### 🔴 Live Process Output")
        for slot in running_slots:
            with st.expander(f"🕷️ {slot}", expanded=True):
                pm = _pool[slot]
                if pm.log:
                    st.code("\n".join(pm.log[-LOG_TAIL_STATUS:]), language="bash")

    st.divider()
    st.markdown("#### 🗂️ Scraper Run History")

    try:
        df_runs = pd.read_sql_query(
            f"""
            SELECT id, slot, url, goal, attempt, max_attempts,
                   datetime(started_at,'unixepoch','localtime') AS started,
                   CASE WHEN finished_at IS NULL THEN '—'
                        ELSE CAST(ROUND(finished_at - started_at) AS TEXT) || 's'
                   END AS duration,
                   COALESCE(CAST(products AS TEXT), '—') AS products,
                   status, exit_code
            FROM scraper_runs
            ORDER BY started_at DESC
            LIMIT {MAX_RUN_HISTORY}
            """,
            conn,
        )
    except Exception:
        df_runs = pd.DataFrame()

    if df_runs.empty:
        st.info("No runs recorded yet — launch the scraper to start tracking history.")
    else:
        def _status_icon(s):
            return {"success": "✅ success", "failed": "❌ failed", "running": "🟢 running"}.get(s, s)
        df_runs["status"] = df_runs["status"].apply(_status_icon)
        df_runs["attempt"] = df_runs.apply(
            lambda r: f"{r['attempt']}/{r['max_attempts']}", axis=1
        )
        df_runs.drop(columns=["max_attempts", "id"], inplace=True, errors="ignore")
        df_runs.rename(columns={
            "slot": "Slot", "url": "URL", "goal": "Goal",
            "attempt": "Attempt", "started": "Started",
            "duration": "Duration", "products": "Products",
            "status": "Status", "exit_code": "Exit",
        }, inplace=True)

        rh1, rh2, rh3 = st.columns(3)
        total_runs = len(df_runs)
        ok_runs    = (df_runs["Status"] == "✅ success").sum()
        fail_runs  = (df_runs["Status"] == "❌ failed").sum()
        rh1.metric("Total Runs",   total_runs)
        rh2.metric("✅ Successful", ok_runs)
        rh3.metric("❌ Failed",     fail_runs)

        # 🛑 WARNING FIX: use width="stretch"
        st.dataframe(
            df_runs,
            width="stretch",
            hide_index=True,
            column_config={"URL": st.column_config.LinkColumn("URL", display_text="🔗 Link")},
        )

        col_exp, _ = st.columns([1, 4])
        with col_exp:
            st.download_button(
                "⬇️ Export history CSV",
                data=df_runs.to_csv(index=False),
                file_name=f"run_history_{datetime.now():%Y%m%d}.csv",
                mime="text/csv",
            )


# ── TAB: SETTINGS ─────────────────────────────────────────────────────────────
def render_tab_settings(conn: sqlite3.Connection) -> None:
    st.markdown("### 📬 Telegram Bot")
    current_token = os.environ.get("TG_BOT_TOKEN") or _setting_get(conn, "telegram_bot_token")
    current_chat  = os.environ.get("TG_CHAT_ID")   or _setting_get(conn, "telegram_chat_id")
    src_token = "env" if os.environ.get("TG_BOT_TOKEN") else "db"
    src_chat  = "env" if os.environ.get("TG_CHAT_ID")  else "db"

    if "env" in (src_token, src_chat):
        st.success("Token/Chat ID loaded from environment variables.", icon="🔒")

    with st.form("form_tg"):
        tg_token = st.text_input("Bot Token", value=current_token or "", type="password",
                                  disabled=(src_token == "env"))
        tg_chat  = st.text_input("Chat ID",   value=current_chat  or "",
                                  disabled=(src_chat  == "env"))
        save_tg = st.form_submit_button("💾 Save Telegram",
                                         disabled=(src_token == "env" and src_chat == "env"))
    if save_tg:
        if tg_token:
            _setting_set(conn, "telegram_bot_token", tg_token)
            _setting_set(conn, "telegram_chat_id",   tg_chat)
            st.success("Telegram credentials saved.")
        else:
            st.warning("Token cannot be empty.")

    st.divider()
    st.markdown("### 🕷️ Scraping Parameters")
    with st.form("form_scraping"):
        c1, c2, c3 = st.columns(3)
        with c1:
            page_delay = st.number_input(
                "Base delay between pages (s)", min_value=0.5, max_value=30.0, step=0.5,
                value=float(_setting_get(conn, "page_delay", "2.0")))
            interval = st.number_input(
                "Full cycle interval (min)", min_value=1, max_value=120,
                value=int(float(_setting_get(conn, "scraping_interval", "5"))))
        with c2:
            budget = st.number_input(
                "Max budget per listing", min_value=10, max_value=1_000_000, step=100,
                value=int(float(_setting_get(conn, "max_budget", "10000"))))
            delay_jitter = st.number_input(
                "Delay jitter ± (s)", min_value=0.0, max_value=10.0, step=0.5,
                value=float(_setting_get(conn, "delay_jitter", "1.5")),
                help="Extra random delay added per request for natural pacing")
        with c3:
            headless = st.selectbox(
                "Browser mode", options=["headless", "visible"],
                index=0 if _setting_get(conn, "headless", "true") == "true" else 1,
                help="'visible' opens real browser window — useful for debugging")
            scroll_passes = st.slider(
                "Scroll depth passes", min_value=1, max_value=8, value=3,
                help="More passes = more lazy-loaded content, but slower")
        save_scraping = st.form_submit_button("💾 Save Parameters")

    if save_scraping:
        _setting_set(conn, "page_delay",        str(page_delay))
        _setting_set(conn, "scraping_interval", str(interval))
        _setting_set(conn, "max_budget",        str(budget))
        _setting_set(conn, "delay_jitter",      str(delay_jitter))
        _setting_set(conn, "headless",          "true" if headless == "headless" else "false")
        _setting_set(conn, "scroll_passes",     str(scroll_passes))
        st.success("Parameters saved.")

    st.divider()
    st.markdown("### 🌐 Registered Sites (sites.json)")
    st.caption("Sites here get optimized scrapers. Any URL works even without registration.")

    sites = load_sites()
    if sites:
        col_tbl, col_del = st.columns([4, 1])
        with col_tbl:
            site_df = pd.DataFrame([
                {"Domain": d, "Name": v["name"], "Currency": v["currency"],
                 "Templates": len(v.get("search_templates", []))}
                for d, v in sites.items()
            ])
            # 🛑 WARNING FIX: use width="stretch"
            st.dataframe(site_df, width="stretch", hide_index=True)
        with col_del:
            del_domain = st.selectbox("Remove site", options=["—"] + list(sites.keys()))
            if st.button("🗑️ Delete", disabled=(del_domain == "—"), use_container_width=True):
                del sites[del_domain]
                save_sites(sites)
                st.success(f"Removed {del_domain}")
                st.rerun()

    st.markdown("**Add a New Site**")
    with st.form("form_add_site"):
        new_url   = st.text_input("Site URL", placeholder="https://www.example.com")
        new_name  = st.text_input("Display Name", placeholder="Example Shop")
        new_curr  = st.selectbox("Currency", ["EUR", "USD", "RON", "GBP", "PLN", "HUF", "CZK"])
        new_templ = st.text_area(
            "Search URL templates (one per line, {query} placeholder)",
            placeholder="https://www.example.com/search?q={query}",
        )
        new_terms = st.text_input("Cookie accept terms (comma separated)", value="accept, agree, allow, ok")
        add_site  = st.form_submit_button("➕ Add Site")

    if add_site:
        if new_url and new_name:
            dom = domain_from_url(new_url)
            templates = [t.strip() for t in new_templ.splitlines() if "{query}" in t]
            if not templates:
                parsed = urlparse(new_url)
                base = f"{parsed.scheme}://{parsed.netloc}"
                templates = [f"{base}/search?q={{query}}"]
            sites[dom] = {
                "name": new_name, "currency": new_curr,
                "price_regex": r"[\$€£]|\d+[.,]\d{2}",
                "search_templates": templates,
                "cookie_terms": [t.strip() for t in new_terms.split(",") if t.strip()],
            }
            save_sites(sites)
            st.success(f"✅ Added {new_name} ({dom})")
            st.rerun()
        else:
            st.warning("URL and name are required.")

    st.divider()
    st.markdown("### 🔧 Per-Domain Proxy & Cookie Overrides")
    st.caption("Override proxy or inject extra cookies for specific domains that block scraping.")

    try:
        override_rows = conn.execute(
            "SELECT domain, proxy_url, extra_cookies, notes FROM site_overrides ORDER BY domain"
        ).fetchall()
    except sqlite3.Error:
        override_rows = []

    if override_rows:
        ov_df = pd.DataFrame(override_rows, columns=["Domain", "Proxy URL", "Extra Cookies", "Notes"])
        # 🛑 WARNING FIX: use width="stretch"
        st.dataframe(ov_df, width="stretch", hide_index=True)

    all_domains = list(load_sites().keys())
    st.markdown("**Edit / Add Override**")
    with st.form("form_override"):
        ov_domain = st.selectbox("Domain", options=["— custom —"] + all_domains, key="ov_domain_sel")
        ov_custom  = st.text_input("Custom domain (if not in list above)", placeholder="altex.ro")
        ov_proxy   = st.text_input("Proxy URL", placeholder="http://user:pass@host:port")
        ov_cookies = st.text_area(
            "Extra cookies (JSON object)",
            placeholder='{"cookie_name": "value", "session": "abc123"}',
            height=80,
        )
        ov_notes   = st.text_input("Notes", placeholder="Needs residential proxy")
        save_ov    = st.form_submit_button("💾 Save Override")

    if save_ov:
        target = ov_custom.strip() if ov_domain == "— custom —" else ov_domain
        if not target:
            st.warning("Select or enter a domain.")
        else:
            if ov_cookies.strip():
                try:
                    json.loads(ov_cookies)
                except json.JSONDecodeError:
                    st.error("Extra cookies must be valid JSON.")
                    target = ""
            if target:
                try:
                    _set_site_override(conn, target, ov_proxy.strip(), ov_cookies.strip(), ov_notes.strip())
                    st.success(f"✅ Override saved for {target}")
                    st.rerun()
                except Exception as e:
                    st.error(str(e))

    st.divider()
    st.markdown("### 🗄️ Database Actions")
    ca, cb, cc = st.columns(3)
    with ca:
        if st.button("🔄 Reset analysis flags", use_container_width=True):
            try:
                conn.execute("UPDATE listings SET is_analyzed=0, is_deal=0, is_suspect=0")
                conn.commit()
                st.success("Flags reset. Re-run Resell Brain to re-analyze.")
            except sqlite3.Error as e:
                st.error(str(e))
    with cb:
        try:
            count = conn.execute("SELECT COUNT(*) FROM listings").fetchone()[0]
        except sqlite3.Error:
            count = 0
        st.metric("Listings in DB", count)
    with cc:
        if st.button("📤 Export all to CSV", use_container_width=True):
            try:
                df_all = pd.read_sql_query("SELECT * FROM listings ORDER BY scraped_at DESC", conn)
                st.download_button(
                    "⬇️ Download",
                    data=df_all.to_csv(index=False),
                    file_name=f"all_listings_{datetime.now():%Y%m%d}.csv",
                    mime="text/csv",
                )
            except Exception as e:
                st.error(str(e))

    with st.expander("🗑️ Danger Zone", expanded=False):
        col_d1, col_d2 = st.columns(2)
        with col_d1:
            if st.button("❌ Delete ALL listings", type="secondary", use_container_width=True):
                try:
                    conn.execute("DELETE FROM listings")
                    conn.commit()
                    st.warning("All listings deleted.")
                except sqlite3.Error as e:
                    st.error(str(e))
        with col_d2:
            if st.button("🧹 Delete unanalyzed only", type="secondary", use_container_width=True):
                try:
                    conn.execute("DELETE FROM listings WHERE is_analyzed=0")
                    conn.commit()
                    st.info("Unanalyzed listings deleted.")
                except sqlite3.Error as e:
                    st.error(str(e))


# ── MAIN ──────────────────────────────────────────────────────────────────────
def main() -> None:
    st.set_page_config(
        page_title="ArbitrageX",
        page_icon="⚡",
        layout="wide",
        initial_sidebar_state="expanded", # 🛑 Force sidebar open
    )

    # --- ARBITRAGEX UI THEME ---
    st.markdown("""
    <style>
        @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap');

        html, body, [class*="css"] { 
            font-family: 'Inter', sans-serif !important; 
        }
        .stApp {
            background-color: #09090b !important; 
        }
        
        header[data-testid="stHeader"] {
            background-color: transparent !important;
        }

        /* Sidebar Styling */
        [data-testid="stSidebar"] {
            background-color: #0c0c0e !important;
            border-right: 1px solid #27272a !important;
        }
        
        /* Make Sidebar Radio buttons look like React Navigation Links */
        .stRadio > div {
            gap: 0.5rem;
        }
        .stRadio label {
            background-color: transparent;
            padding: 10px 15px;
            border-radius: 8px;
            cursor: pointer;
            transition: all 0.2s ease;
        }
        .stRadio label:hover {
            background-color: #18181b;
        }

        /* Hide the little radio circles to make them look like pure buttons */
        div[role="radiogroup"] circle {
            display: none !important;
        }

        h1, h2, h3 { 
            color: #ffffff !important;
            font-weight: 600 !important;
            letter-spacing: -0.02em;
        }
        p, div, span {
            color: #a1a1aa;
        }

        div[data-testid="metric-container"] { 
            background-color: #121214 !important;
            border: 1px solid #27272a !important; 
            border-radius: 12px !important; 
            padding: 20px 24px !important; 
            box-shadow: 0 4px 6px -1px rgba(0, 0, 0, 0.1);
        }
        [data-testid="stMetricValue"] {
            color: #ffffff !important; 
            font-size: 2rem !important;
            font-weight: 700 !important;
        }
        [data-testid="stMetricLabel"] {
            color: #a1a1aa !important;
            font-size: 0.8rem !important;
            text-transform: uppercase;
            letter-spacing: 0.05em;
            margin-bottom: 8px;
        }

        .stButton > button[kind="primary"] { 
            background: linear-gradient(to right, #9333ea, #a855f7);
            border: none; 
            border-radius: 8px;
            color: white !important;
            font-weight: 600; 
            padding: 8px 16px;
            transition: all 0.2s ease; 
        }
        .stButton > button[kind="primary"]:hover { 
            box-shadow: 0 0 20px rgba(168, 85, 247, 0.4);
        }
        
        .stButton > button[kind="secondary"] {
            background-color: #18181b !important;
            color: #e4e4e7 !important;
            border: 1px solid #27272a !important;
            border-radius: 8px;
            font-weight: 500;
        }

        [data-testid="stDataFrame"] {
            background-color: #121214 !important;
            border: 1px solid #27272a !important;
            border-radius: 12px;
            padding: 12px;
        }
        th { background-color: #121214 !important; color: #a1a1aa !important; border-bottom: 1px solid #27272a !important; }
        td { color: #e4e4e7 !important; border-bottom: 1px solid #27272a !important; }

        .stTextInput>div>div>input, .stSelectbox>div>div>div {
            background-color: #18181b !important;
            border: 1px solid #27272a !important;
            color: #ffffff !important;
            border-radius: 6px;
        }

        #MainMenu {visibility: hidden;}
        footer {visibility: hidden;}
        hr { border-color: #27272a !important; margin: 2rem 0; }
        
        /* Pulsing indicator */
        @keyframes pulseGlow {
            0% { text-shadow: 0 0 5px #10b981; }
            50% { text-shadow: 0 0 15px #10b981, 0 0 25px #10b981; }
            100% { text-shadow: 0 0 5px #10b981; }
        }
        .live-pulse {
            color: #10b981;
            animation: pulseGlow 2s infinite;
            font-weight: 800;
        }
    </style>
    """, unsafe_allow_html=True)

    # 🛑 NEW: SIDEBAR NAVIGATION (Matches Vercel Dashboard)
    with st.sidebar:
        # Title and logo
        st.markdown("""
            <div style='display: flex; align-items: center; gap: 10px;'>
                <div style='background: linear-gradient(135deg, #a855f7, #3b82f6); padding: 8px; border-radius: 8px;'>
                    <span style='font-size: 1.2rem;'>⚡</span>
                </div>
                <div>
                    <h2 style='margin: 0; font-size: 1.2rem;'>ArbitrageX</h2>
                    <p style='margin: 0; font-size: 0.8rem;'>Electronics Hunter</p>
                </div>
            </div>
            <br>
        """, unsafe_allow_html=True)

        # Main Navigation using Radio buttons styled via CSS
        nav_choice = st.radio(
            "Navigation",
            ["((o)) Live Scrapers", "🎯 Deal Hunter", "🗄️ Database Explorer", "⚙️ Settings"],
            label_visibility="collapsed"
        )

        st.divider()
        
        # System Status at bottom of sidebar
        st.markdown("<br><br><br>", unsafe_allow_html=True)
        active_n = _active_count()
        if active_n:
            st.markdown(f"""
                <div style='border: 1px solid #27272a; padding: 10px; border-radius: 8px; background: #121214;'>
                    <span class='live-pulse'>🟢 System Online</span><br>
                    <span style='font-size: 0.8rem; color: #a1a1aa;'>{active_n} active scrapers</span>
                </div>
            """, unsafe_allow_html=True)
        else:
            st.markdown("""
                <div style='border: 1px solid #27272a; padding: 10px; border-radius: 8px; background: #121214;'>
                    <span style='color: #a1a1aa;'>⚫ System Idle</span><br>
                    <span style='font-size: 0.8rem; color: #a1a1aa;'>Ready</span>
                </div>
            """, unsafe_allow_html=True)

    # ── HEADER ROW ────────────────────────────────────────────────────────
    col_h1, col_h2 = st.columns([5, 1])
    with col_h1:
        if nav_choice == "((o)) Live Scrapers":
            st.title("Live Scrapers")
            st.caption("Manage and monitor your active web scrapers")
        elif nav_choice == "🎯 Deal Hunter":
            st.title("Deal Hunter")
            st.caption("Monitor real-time arbitrage opportunities across platforms")
        elif nav_choice == "🗄️ Database Explorer":
            st.title("Database Explorer")
            st.caption("Explore and manage your scraped data")
        elif nav_choice == "⚙️ Settings":
            st.title("Settings")
            st.caption("Configure your arbitrage system preferences")
            
    with col_h2:
        st.markdown("<br>", unsafe_allow_html=True)
        if st.button("🔁 Refresh", use_container_width=True):
            st.rerun()

    _DATA.mkdir(parents=True, exist_ok=True)
    _ensure_extra_tables()  

    # ── ROUTING LOGIC ─────────────────────────────────────────────────────
    if nav_choice == "((o)) Live Scrapers":
        render_tab_scraper()
    else:
        with _get_conn() as conn:
            if conn is None:
                st.info("Database not found. Launch the scraper first.")
                return

            if nav_choice == "🎯 Deal Hunter":
                render_tab_deals(conn)
            elif nav_choice == "🗄️ Database Explorer":
                render_tab_status(conn)
            elif nav_choice == "⚙️ Settings":
                render_tab_settings(conn)

if __name__ == "__main__":
    main()