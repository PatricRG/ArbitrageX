"""
shared.py — Shared utilities for the arbitrage scraper suite
=============================================================
This single module replaces three separate files that the scrapers
previously depended on:
  - scrape_config.py   → Platform base URLs
  - db_listings.py     → SQLite database helpers
  - ai_defect_detector → Keyword-based defect / accessory detection

Every other script in this project (scraper_olx, scraper_flip,
scraper_publi24, scraper_vinted, resell_brain) imports ONLY from
this file plus the Python standard library and 'requests'.

Install requirements:
    pip install requests beautifulsoup4 lxml fake-useragent
"""

import sqlite3
import time
import re
from pathlib import Path


# ── PLATFORM BASE URLs ────────────────────────────────────────────────────────
# These are the canonical roots for each marketplace.
# All scrapers build their search/API URLs from these constants so that
# switching a domain (e.g. staging vs production) requires one edit here.

OLX_WWW          = "https://www.olx.ro"
FLIP_WWW         = "https://www.flip.ro"
FLIP_MAGAZIN_URL = "https://www.flip.ro/magazin"   # Shop search endpoint
VINTED_WWW       = "https://www.vinted.ro"
PUBLI24_WWW      = "https://www.publi24.ro"


# ── DATABASE CONSTANTS ────────────────────────────────────────────────────────

# When scraping page-by-page, stop fetching further pages for a category
# once this many consecutive listings already exist in the DB.
# This avoids hammering the server for data we've already seen ("delta mode").
DELTA_CONSECUTIVE_IN_DB: int = 5


# ── DATABASE HELPERS ──────────────────────────────────────────────────────────

def init_db_file(db_path: Path, data_dir: Path) -> None:
    """
    Create the data directory and database file if they don't exist yet,
    then ensure the schema is up to date.

    Args:
        db_path:  Full path to the SQLite file (e.g. data/arbitrage_data.db).
        data_dir: Directory that should contain the DB file.
    """
    data_dir.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(db_path)
    try:
        conn.execute("PRAGMA journal_mode=WAL")   # Write-Ahead Log → faster concurrent writes
        ensure_listings_schema(conn)
        ensure_settings_schema(conn)
        ensure_notifications_schema(conn)
    finally:
        conn.close()


def ensure_listings_schema(conn: sqlite3.Connection) -> None:
    """
    Create (or migrate) the 'listings' table.
    Safe to call repeatedly — uses CREATE TABLE IF NOT EXISTS.

    Columns:
        url         — canonical listing URL (primary key / dedup key)
        title       — listing headline, max 200 chars
        price       — normalised price string (integer RON as text)
        category    — scraper category label (e.g. "GPU", "IPHONE")
        platform    — source site ("OLX", "FLIP", "VINTED", "PUBLI24")
        timestamp   — Unix epoch when scraped
        scraped_at  — Human-readable timestamp (YYYY-MM-DD HH:MM:SS)
        description — Listing body text, max 2000 chars
        is_analyzed — 0/1 flag: has resell_brain processed this row?
        is_deal     — 0/1 flag: does this listing represent an arbitrage deal?
        is_suspect  — 0/1 flag: does something look wrong (too cheap, etc.)?
        has_defect  — 0/1 flag: did the AI spot a defect keyword?
    """
    conn.execute("""
        CREATE TABLE IF NOT EXISTS listings (
            url         TEXT PRIMARY KEY,
            title       TEXT,
            price       TEXT,
            category    TEXT,
            platform    TEXT,
            timestamp   REAL,
            scraped_at  TEXT,
            description TEXT,
            is_analyzed INTEGER DEFAULT 0,
            is_deal     INTEGER DEFAULT 0,
            is_suspect  INTEGER DEFAULT 0,
            has_defect  INTEGER DEFAULT 0
        )
    """)

    # Add new columns to existing DBs without breaking old ones
    _add_column_if_missing(conn, "listings", "description", "TEXT DEFAULT ''")
    _add_column_if_missing(conn, "listings", "is_suspect",  "INTEGER DEFAULT 0")
    _add_column_if_missing(conn, "listings", "has_defect",  "INTEGER DEFAULT 0")

    conn.commit()


def ensure_settings_schema(conn: sqlite3.Connection) -> None:
    """
    Create the 'settings' key-value table used by SettingsManager.
    Also seeds default values if the table is empty.
    """
    conn.execute("""
        CREATE TABLE IF NOT EXISTS settings (
            key   TEXT PRIMARY KEY,
            value TEXT
        )
    """)
    conn.commit()

    # Seed defaults only when the table is brand-new
    existing = conn.execute("SELECT COUNT(*) FROM settings").fetchone()[0]
    if existing == 0:
        defaults = [
            ("page_delay",         "2.0"),
            ("scraping_interval",  "5"),    # minutes between full cycles
            ("max_budget",         "10000.0"),
            ("enabled_cats_olx",   ""),     # empty = all categories enabled
            ("enabled_cats_flip",  ""),
            ("enabled_cats_vinted",""),
            ("enabled_cats_publi24",""),
            ("keywords_olx",       ""),     # comma-separated extra keywords
            ("keywords_flip",      ""),
            ("keywords_vinted",    ""),
            ("keywords_publi24",   ""),
        ]
        conn.executemany(
            "INSERT OR IGNORE INTO settings (key, value) VALUES (?, ?)",
            defaults,
        )
        conn.commit()


def ensure_notifications_schema(conn: sqlite3.Connection) -> None:
    """
    Create the 'notification_log' table used by resell_brain to track
    which deals have already triggered a Telegram alert.
    Safe to call repeatedly — uses CREATE TABLE IF NOT EXISTS.
    """
    conn.execute("""
        CREATE TABLE IF NOT EXISTS notification_log (
            url     TEXT PRIMARY KEY,
            sent_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
    """)
    conn.commit()


def _add_column_if_missing(
    conn: sqlite3.Connection, table: str, col: str, definition: str
) -> None:
    """Silently add a column to an existing table (migration helper)."""
    existing = {
        row[1]
        for row in conn.execute(f"PRAGMA table_info({table})").fetchall()
    }
    if col not in existing:
        conn.execute(f"ALTER TABLE {table} ADD COLUMN {col} {definition}")
        conn.commit()


def listing_url_exists(conn: sqlite3.Connection, url: str) -> bool:
    """
    Check whether a listing URL is already in the database.
    Used to skip duplicate inserts and to implement delta-stop logic.
    """
    row = conn.execute(
        "SELECT 1 FROM listings WHERE url = ? LIMIT 1", (url,)
    ).fetchone()
    return row is not None


def save_listings(conn: sqlite3.Connection, records: list[dict]) -> int:
    """
    Bulk-insert new listings, skipping any URL that already exists.

    Args:
        conn:    Open SQLite connection with WAL mode enabled.
        records: List of dicts, each with keys matching the listings schema.

    Returns:
        Number of rows actually inserted (0 if all were duplicates).
    """
    if not records:
        return 0

    inserted = 0
    for rec in records:
        try:
            conn.execute(
                """
                INSERT OR IGNORE INTO listings
                    (url, title, price, category, platform,
                     timestamp, scraped_at, description,
                     is_analyzed, is_deal, is_suspect, has_defect)
                VALUES
                    (:url, :title, :price, :category, :platform,
                     :timestamp, :scraped_at, :description,
                     0, 0, 0, :has_defect)
                """,
                {
                    "url":         rec.get("url", ""),
                    "title":       rec.get("title", ""),
                    "price":       rec.get("price", ""),
                    "category":    rec.get("category", ""),
                    "platform":    rec.get("platform", ""),
                    "timestamp":   rec.get("timestamp", time.time()),
                    "scraped_at":  rec.get("scraped_at", time.strftime("%Y-%m-%d %H:%M:%S")),
                    "description": rec.get("description", ""),
                    "has_defect":  rec.get("has_defect", 0),
                },
            )
            if conn.execute("SELECT changes()").fetchone()[0] > 0:
                inserted += 1
        except sqlite3.Error:
            continue   # Skip malformed records silently

    conn.commit()
    return inserted


# ── SETTINGS MANAGER ─────────────────────────────────────────────────────────

class SettingsManager:
    """
    Thin wrapper around the 'settings' key-value table.
    Provides typed getters with sensible defaults so the scrapers
    can read runtime configuration without hardcoding values.

    Usage:
        sm = SettingsManager(DB_FILE)
        delay = sm.get_page_delay()   # → float
        sm.close()
    """

    def __init__(self, db_path: Path) -> None:
        self._conn = sqlite3.connect(db_path)
        self._conn.row_factory = sqlite3.Row
        ensure_settings_schema(self._conn)

    def _get(self, key: str, fallback: str = "") -> str:
        row = self._conn.execute(
            "SELECT value FROM settings WHERE key = ?", (key,)
        ).fetchone()
        return row["value"] if row else fallback

    def get_page_delay(self) -> float:
        """Seconds to wait between page requests (anti-ban throttle)."""
        try:
            return float(self._get("page_delay", "2.0"))
        except ValueError:
            return 2.0

    def get_scraping_interval(self) -> int:
        """Minutes between full scraping cycles."""
        try:
            return int(self._get("scraping_interval", "5"))
        except ValueError:
            return 5

    def get_max_budget(self) -> float:
        """Maximum listing price (RON) to consider."""
        try:
            return float(self._get("max_budget", "10000.0"))
        except ValueError:
            return 10_000.0

    def get_keywords_for_platform(self, platform: str) -> list[str]:
        """
        Return extra search keywords for the given platform.
        Stored as a comma-separated string; empty list means 'no extras'.
        """
        raw = self._get(f"keywords_{platform.lower()}", "")
        return [k.strip() for k in raw.split(",") if k.strip()]

    def get_enabled_categories(self, platform: str) -> list[str]:
        """
        Return the subset of category keys that are enabled for this platform.
        An empty list means *all* categories are active.
        """
        raw = self._get(f"enabled_cats_{platform.lower()}", "")
        return [c.strip() for c in raw.split(",") if c.strip()]

    def close(self) -> None:
        """Close the underlying DB connection."""
        try:
            self._conn.close()
        except Exception:
            pass


# ── AI / RULE-BASED DEFECT & ACCESSORY DETECTION ─────────────────────────────
#
# These functions replace ai_defect_detector.py.
# They use keyword matching rather than a language model so there are
# zero extra dependencies and they run instantly.
#
# If you want real LLM analysis, replace the body of
# analyze_listing_with_ai() with an Ollama / OpenAI call and keep the
# same return shape: {"is_accessory_only": bool, "is_broken_or_locked": bool}.

# Keywords that indicate the listing is for an *accessory*, not the device.
_ACCESSORY_KEYWORDS: set[str] = {
    "husa", "husă", "folie", "sticla", "sticlă", "cablu", "incarcator",
    "încărcător", "piese", "cutie", "carcasa", "carcasă", "protectie",
    "protecție", "silicon", "adaptor", "geam", "toc", "cabluri",
    "incarcatoare", "încărcătoare", "folii", "geamuri", "husi", "huși",
    "carcase", "siliconi", "charger", "cable", "case", "cover", "pad",
    "strap", "band", "stand", "dock", "adapter",
}

# Keywords that indicate the device has a hardware defect or is locked.
_DEFECT_KEYWORDS: set[str] = {
    "defect", "nefunctional", "nefuncțional", "spart", "crapat", "crăpat",
    "blocat", "icloud", "bypass", "fake", "replica", "reparat", "ars",
    "pocnit", "broken", "cracked", "locked", "faulty", "damaged",
    "not working", "for parts",
}


def analyze_listing_with_ai(title: str, description: str = "") -> dict:
    """
    Analyse a listing title + description for red flags.

    Returns a dict with two boolean flags:
        is_accessory_only  — True if the listing appears to sell accessories
                             (cases, cables, chargers …) rather than the device.
        is_broken_or_locked — True if the listing mentions a defect or
                              iCloud / network lock.

    The caller should skip the listing if either flag is True.
    """
    text = (title + " " + description).lower()

    is_accessory  = any(kw in text for kw in _ACCESSORY_KEYWORDS)
    is_defective  = any(kw in text for kw in _DEFECT_KEYWORDS)

    # Extra heuristic: a title that lists 3+ different iPhone model numbers
    # (e.g. "Compatible iPhone 11/12/13/14") is almost certainly an accessory.
    iphone_models_found = re.findall(r"iphone\s*(11|12|13|14|15|16)", text)
    if len(set(iphone_models_found)) >= 3:
        is_accessory = True

    return {
        "is_accessory_only":    is_accessory,
        "is_broken_or_locked":  is_defective,
    }


def detect_defects(description: str, title: str = "") -> str:
    """
    Lightweight defect detector used by scraper_publi24.
    Returns "DEFECT" if any defect keyword is found, otherwise "OK".
    """
    text = (title + " " + description).lower()
    if any(kw in text for kw in _DEFECT_KEYWORDS):
        return "DEFECT"
    return "OK"