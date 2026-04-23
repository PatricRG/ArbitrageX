"""
resell_brain.py — Arbitrage Analyser v5.2
=========================================================
Improvements over v5.1:
  - logging module replaces all print() calls
  - import ollama moved to top-level
  - sys.exit() removed from main_loop (raised as exception instead)
  - SettingsManager public API used instead of private _get()
  - asyncio.wait_for timeout on each listing (prevents stalled batches)
  - BATCH_SIZE, PLATFORM_COMMISSION etc. now configurable via rules.json
  - Version strings unified across docstring, argparse, and startup banner

Improvements over v4.2:
  - BUGFIX: rule_based_validate now wired BEFORE AI (cheap → expensive)
  - BUGFIX: ORDER BY scraped_at (was wrong 'timestamp' column)
  - BUGFIX: duplicate live_pricer import removed
  - load_rules() cached per-scan cycle — no per-listing disk reads
  - Async AI batch processing with semaphore-limited concurrency
  - universal_scraper integration: on-demand market price scraping
  - Live price used-ratio moved from hardcode to rules.json
  - AI retry with temperature=0 on JSON parse failure
  - AI prompt enriched with rule-based pre-filter context
  - Telegram deduplication (per-session in-memory set)
  - Telegram rate limiting (configurable max per minute)
  - --dry-run CLI flag: logs deals without writing DB or Telegram
  - subprocess.run instead of os.system for Ollama install
  - SettingsManager used for Telegram credentials (no raw sqlite3)
  - clear_market_data reuses the caller's connection
"""
from __future__ import annotations   # enables list[x], set[x], tuple[x] on Python 3.8+

AI_MODEL = "llama3.2:3b"   # upgraded from 1b — far better JSON reliability


import asyncio
import json
import os
import re
import signal
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Optional

# ── LOCATE PROJECT ROOT & SHARED MODULE ──────────────────────────────────────
_SCRIPT_DIR   = Path(__file__).resolve().parent
_PROJECT_ROOT = _SCRIPT_DIR.parent

for _p in (str(_PROJECT_ROOT), str(_SCRIPT_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

# ── Load .env if present ──────────────────────────────────────────────────────
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

import logging

# ── LOGGING (configured before any other local imports) ───────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("ResellBrain")

from live_pricer import get_live_new_price
from shared import (
    init_db_file,
    ensure_listings_schema,
    ensure_notifications_schema,
    SettingsManager,
)

# Fix 19: ollama imported at module level so every call shares the same import
try:
    import ollama as _ollama
except ImportError:
    _ollama = None  # handled in ensure_ai_installed()
# ── PATHS ─────────────────────────────────────────────────────────────────────
DATA_DIR   = _PROJECT_ROOT / "data"
DB_FILE    = DATA_DIR / "arbitrage_data.db"
RULES_FILE = DATA_DIR / "rules.json"

# ── DYNAMIC RULES LOADER ──────────────────────────────────────────────────────
def load_rules() -> dict:
    """Load rules from JSON. Called once per scan cycle, then passed around."""
    try:
        with open(RULES_FILE, "r", encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        logger.critical("rules.json not found at %s. Please create it.", RULES_FILE)
        raise SystemExit(1)
    except json.JSONDecodeError as exc:
        logger.critical("Invalid JSON in %s: %s", RULES_FILE, exc)
        raise SystemExit(1)

# ── TELEGRAM CONFIGURATION ────────────────────────────────────────────────────
def _load_telegram_credentials() -> tuple[str, str]:
    """Read Telegram creds from env first, then from SettingsManager (no raw sqlite3)."""
    token = os.environ.get("TG_BOT_TOKEN", "")
    chat  = os.environ.get("TG_CHAT_ID",   "")

    if token and chat:
        return token, chat

    if DB_FILE.exists():
        try:
            sm    = SettingsManager(DB_FILE)
            # Use the public .get() method; fall back to _get() only if the
            # public API is absent (older shared.py version).
            _getter = getattr(sm, "get", None) or getattr(sm, "_get")
            token = token or _getter("telegram_bot_token", "")
            chat  = chat  or _getter("telegram_chat_id",   "")
            sm.close()
        except Exception:
            pass

    return token, chat

TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID = _load_telegram_credentials()
TELEGRAM_ENABLED = bool(TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID)
# ── REGEX CACHE ──────────────────────────────────────────────────────────────
_REGEX_CACHE = {}


# ── STATIC ANALYSIS PARAMETERS (defaults — overridden by rules.json system_settings) ──
# These are fallback values used before rules.json is loaded and as defaults if
# a key is absent from the file. Prefer editing rules.json over changing these.
_DEFAULT_BATCH_SIZE              = 200
_DEFAULT_MIN_PRICE_RON           = 50
_DEFAULT_MAX_PRICE_RON           = 30_000
_DEFAULT_MARKET_PRICE_FLOOR      = 50
_DEFAULT_MARKET_MEAN_WINDOW      = 20
_DEFAULT_MARKET_MEAN_MIN_SAMPLES = 3    # was 10 — too high for sparse DBs
_DEFAULT_PLATFORM_COMMISSION     = 10.0   # percent
_DEFAULT_SHIPPING_COST_RON       = 20.0
_DEFAULT_RESALE_DISCOUNT_PERCENT = 15
_DEFAULT_AI_CONCURRENCY          = 4

# Module-level names — overwritten by _apply_settings_from_rules() each scan cycle
BATCH_SIZE              = _DEFAULT_BATCH_SIZE
MIN_PRICE_RON           = _DEFAULT_MIN_PRICE_RON
MAX_PRICE_RON           = _DEFAULT_MAX_PRICE_RON
MARKET_PRICE_FLOOR      = _DEFAULT_MARKET_PRICE_FLOOR
MARKET_MEAN_WINDOW      = _DEFAULT_MARKET_MEAN_WINDOW
MARKET_MEAN_MIN_SAMPLES = _DEFAULT_MARKET_MEAN_MIN_SAMPLES
PLATFORM_COMMISSION     = _DEFAULT_PLATFORM_COMMISSION
SHIPPING_COST_RON       = _DEFAULT_SHIPPING_COST_RON
RESALE_DISCOUNT_PERCENT = _DEFAULT_RESALE_DISCOUNT_PERCENT
AI_CONCURRENCY          = _DEFAULT_AI_CONCURRENCY

def _apply_settings_from_rules(rules: dict) -> None:
    """
    Overwrite module-level constants from rules.json system_settings so they
    can be tuned without touching source code.  Called once per scan cycle.
    """
    global BATCH_SIZE, MIN_PRICE_RON, MAX_PRICE_RON, MARKET_PRICE_FLOOR
    global MARKET_MEAN_WINDOW, MARKET_MEAN_MIN_SAMPLES, PLATFORM_COMMISSION
    global SHIPPING_COST_RON, RESALE_DISCOUNT_PERCENT, AI_CONCURRENCY

    s = rules.get("system_settings", {})
    BATCH_SIZE              = int(s.get("batch_size",               _DEFAULT_BATCH_SIZE))
    MIN_PRICE_RON           = float(s.get("min_price_ron",          _DEFAULT_MIN_PRICE_RON))
    MAX_PRICE_RON           = float(s.get("max_price_ron",          _DEFAULT_MAX_PRICE_RON))
    MARKET_PRICE_FLOOR      = float(s.get("market_price_floor",     _DEFAULT_MARKET_PRICE_FLOOR))
    MARKET_MEAN_WINDOW      = int(s.get("market_mean_window",       _DEFAULT_MARKET_MEAN_WINDOW))
    MARKET_MEAN_MIN_SAMPLES = int(s.get("market_mean_min_samples",  _DEFAULT_MARKET_MEAN_MIN_SAMPLES))
    PLATFORM_COMMISSION     = float(s.get("platform_commission",    _DEFAULT_PLATFORM_COMMISSION))
    SHIPPING_COST_RON       = float(s.get("shipping_cost_ron",      _DEFAULT_SHIPPING_COST_RON))
    RESALE_DISCOUNT_PERCENT = float(s.get("resale_discount_percent",_DEFAULT_RESALE_DISCOUNT_PERCENT))
    AI_CONCURRENCY          = int(s.get("ai_concurrency",           _DEFAULT_AI_CONCURRENCY))

# ── TELEGRAM RATE-LIMIT STATE ─────────────────────────────────────────────────
_telegram_timestamps: list[float] = []   # rolling window of sent-message times
_notified_urls: set[str] = set()         # per-session dedup

# ── AI / OLLAMA CONFIGURATION ─────────────────────────────────────────────────
_AI_PROMPT = """\
You are an AI extracting product names from classified ads for electronics arbitrage.
Output ONLY a valid JSON object, nothing else.

Rules:
1. If the item is a WHOLE unit laptop, phone, console, tablet, or PC, set "valid": true.
2. ASSUME the device is working unless "broken", "piese", or "defect" is mentioned.
3. Set "valid": false for:
   - Standalone Accessories: mouse, keyboard, charger (incarcator), cable (cablu), case (husa), bag (geanta), cooler, pad, stand, docking station.
   - Parts/Components: RAM stick, SSD/HDD only, motherboard (placa de baza), screen only (display/ecran), battery, power supply (sursa), fan.
   - Non-Electronics: Clothing, shoes, furniture, toys, or empty boxes (cutie).
   - "For Parts": Any listing containing "pt piese", "pentru piese", "defect", "nefunctional", "blocat icloud/parola".
4. "clean_model_name" must be the core Brand + Model (e.g., "ASUS TUF F15", "iPhone 15 Pro", "Sony PS5").

Example output:
{{"valid": true, "reason": "valid device", "clean_model_name": "ASUS TUF Gaming F15"}}

Pre-filter note: {prefilter_note}
Title: {title}
Description: {description}"""

_stop = threading.Event()

def _handle_sigint(sig, frame):
    logger.info("🛑 Stopping…")
    _stop.set()

signal.signal(signal.SIGINT, _handle_sigint)

def _sleep(seconds: float) -> None:
    _stop.wait(timeout=seconds)

# ── AI INSTALLATION ───────────────────────────────────────────────────────────
def ensure_ai_installed():
    """Check and install Ollama dependencies using subprocess.run."""
    global _ollama
    logger.info("🤖 Booting AI Engine...")

    # 1. Check Python package
    if _ollama is None:
        logger.info("   📦 'ollama' Python package missing. Auto-installing...")
        subprocess.check_call(
            [sys.executable, "-m", "pip", "install", "ollama", "--quiet"],
            stderr=subprocess.DEVNULL,
        )
        import ollama as _ollama_mod
        _ollama = _ollama_mod

    # 2. Check system binary
    result = subprocess.run(["which", "ollama"], capture_output=True, text=True)
    if result.returncode != 0:
        logger.info("   ⚙️  Ollama binary not found. Auto-installing...")
        install = subprocess.run(
            ["sh", "-c", "curl -fsSL https://ollama.com/install.sh | sh"],
            check=False,
        )
        if install.returncode != 0:
            logger.critical("Failed to install Ollama. AI is mandatory.")
            raise SystemExit(1)

        logger.info("   🔄 Starting Ollama background service...")
        subprocess.Popen(
            ["ollama", "serve"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        time.sleep(3)

    # 3. Check / pull the model — no inference call, uses ollama.list()
    try:
        model_list = _ollama.list()
        models = [m.get("name", "") for m in model_list.get("models", [])]

        if not any(AI_MODEL in m for m in models):
            logger.info("   📥 Model '%s' not found. Auto-pulling...", AI_MODEL)
            pull = subprocess.run(["ollama", "pull", AI_MODEL], check=False)
            if pull.returncode != 0:
                logger.critical("Failed to pull model %s.", AI_MODEL)
                raise SystemExit(1)
        else:
            logger.info("   💎 Model '%s' verified locally.", AI_MODEL)

    except SystemExit:
        raise
    except Exception as exc:
        logger.warning("Could not verify model list: %s. Attempting pull as fallback...", exc)
        subprocess.run(["ollama", "pull", AI_MODEL], check=False)

    logger.info("✅ AI Engine Online — Powered by %s", AI_MODEL)

# ── PRODUCT VALIDATION ────────────────────────────────────────────────────────
# ── REGEX CACHE ──────────────────────────────────────────────────────────────
_REGEX_CACHE: dict[str, re.Pattern] = {}

def get_compiled_regex(pattern_str: str) -> re.Pattern:
    """Returns a compiled regex from cache or compiles it on the fly."""
    if pattern_str not in _REGEX_CACHE:
        # Pre-compiling with IGNORECASE allows us to skip .lower() calls if desired
        _REGEX_CACHE[pattern_str] = re.compile(pattern_str, re.IGNORECASE)
    return _REGEX_CACHE[pattern_str]

# Pre-compile static patterns that don't depend on rules.json
_RE_ACCESSORY_ONLY = re.compile(
    r'\b(doar|only)\s+(cutia|cutie|husa|folie|incarcator|cablu|case|charger)\b', 
    re.IGNORECASE
)
_RE_PARTS_ONLY = re.compile(
    r'\b(cutie goala|pentru piese|pt piese|defecta|blocata)\b', 
    re.IGNORECASE
)

def rule_based_validate(
    title: str, description: str, category: str, *, rules: Optional[dict] = None
) -> tuple[bool, str]:
    if rules is None:
        rules = load_rules()

    defect_keywords = rules.get("keywords", {}).get("defects", [])
    accessory_keywords = rules.get("keywords", {}).get("accessories", [])

    # Note: Using the 're.IGNORECASE' flag in the compiled regex 
    # means we technically don't need .lower() here, but keeping it 
    # for consistency with your existing logic.
    title_lower = title.lower()
    desc_lower  = (description or "").lower()

    # 1. Defect checks — Using cached compiled patterns
    for kw in defect_keywords:
        # The key in the cache is the full pattern string
        pattern = get_compiled_regex(rf'\b{re.escape(kw)}\b')
        if pattern.search(title_lower) or pattern.search(desc_lower):
            return False, f"defect keyword: {kw}"

    # 2. Explicit accessory-only or parts listings (Using pre-compiled constants)
    if _RE_ACCESSORY_ONLY.search(title_lower):
        return False, "explicitly only accessory/box"

    if _RE_PARTS_ONLY.search(title_lower):
        return False, "sold for parts or empty box"

    # 3. Smart accessory title check
    first_word = re.sub(r'[^\w\s]', '', title_lower.split()[0]) if title_lower else ""
    if first_word in accessory_keywords:
        return False, f"title starts with accessory: {first_word}"

    return True, "passed rules"

async def ai_analyze_product(
    title: str,
    description: str,
    category: str,
    prefilter_note: str = "No issues found by rule-based pre-filter.",
) -> tuple[bool, dict]:
    """
    Async AI validation. Runs ollama.chat in a thread so the event loop stays free.
    - format="json" forces Ollama to output valid JSON.
    - Retries once at temperature=0 on parse failure.
    - Parse failure → returns (None, {}) so caller can SKIP.
    """
    # _ollama is imported at module level — no per-call import overhead
    default_res = {"valid": None, "reason": "AI parse failure", "clean_model_name": None}

    prompt_content = _AI_PROMPT.format(
        prefilter_note=prefilter_note,
        title=title,
        description=(description or "")[:500],
    )
    messages = [
        {
            "role": "system",
            "content": "You are a JSON-only API. Output a single JSON object and nothing else.",
        },
        {"role": "user", "content": prompt_content},
    ]

    response = None

    for attempt, temperature in enumerate([0.1, 0.0]):
        try:
            response = await asyncio.to_thread(
                _ollama.chat,
                model=AI_MODEL,
                messages=messages,
                format="json",
                options={"num_predict": 120, "temperature": temperature},
            )
            result_text = response["message"]["content"].strip()
            result_text = re.sub(r"^```[a-z]*\s*", "", result_text).rstrip("`").strip()

            start = result_text.find("{")
            end   = result_text.rfind("}")
            if start >= 0 and end > start:
                parsed = json.loads(result_text[start:end + 1])
                if isinstance(parsed, dict) and "valid" in parsed:
                    return parsed.get("valid", False), parsed

            logger.warning("AI missing 'valid' key (attempt %d): %s", attempt + 1, result_text[:80])
            if attempt == 0:
                continue

        except json.JSONDecodeError as exc:
            raw = response["message"]["content"][:100] if response else "No Response"
            logger.warning("AI JSON decode error (attempt %d): %s | raw: %s", attempt + 1, exc, raw)
            if attempt == 0:
                continue
            logger.warning("AI giving up after 2 attempts — listing will be SKIPPED")

        except Exception as exc:
            logger.warning("AI analysis failed: %s", exc)
            break

    return None, default_res
# ── MARKET PRICE HELPERS ──────────────────────────────────────────────────────
def filter_outliers(prices: list[float]) -> list[float]:
    if len(prices) < 4:
        return prices
    s    = sorted(prices)
    n    = len(s)
    q1   = s[n // 4]
    q3   = s[(3 * n) // 4]
    iqr  = q3 - q1
    if iqr == 0:
        return prices
    lo, hi   = q1 - 1.5 * iqr, q3 + 1.5 * iqr
    filtered = [p for p in prices if lo <= p <= hi]
    return filtered if len(filtered) >= 2 else prices

def calculate_median(prices: list[float]) -> float:
    if not prices:
        return 0.0
    s = sorted(prices)
    n = len(s)
    return s[n // 2] if n % 2 == 1 else (s[n // 2 - 1] + s[n // 2]) / 2

def calculate_robust_mean(prices: list[float]) -> tuple[float, int]:
    if not prices:
        return 0.0, 0
    filtered      = filter_outliers(prices)
    outlier_count = len(prices) - len(filtered)
    if not filtered:
        return calculate_median(prices), outlier_count
    return sum(filtered) / len(filtered), outlier_count

# ── MODEL / REFERENCE PRICE LOOKUP ───────────────────────────────────────────
def extract_model_from_title(title: str, rules: dict) -> Optional[str]:
    title_lower = title.lower()
    ref_prices  = rules.get("reference_prices", {})
    for model_key in ref_prices:
        pattern = model_key.replace("_", " ").lower()
        if re.search(rf'\b{re.escape(pattern)}\b', title_lower):
            return model_key
    return None

def get_reference_price(title: str, rules: dict) -> Optional[float]:
    ref_prices = rules.get("reference_prices", {})
    model      = extract_model_from_title(title, rules)
    if model and model in ref_prices:
        return ref_prices[model] * (1 - RESALE_DISCOUNT_PERCENT / 100)
    return None

# Category-level fallback prices (RON) used when no specific model match exists.
# These are intentionally conservative so marginal deals are not over-flagged.
_CATEGORY_FALLBACK_PRICES: dict[str, float] = {
    "IPHONE":        2800,
    "SAMSUNG":       2000,
    "SAMSUNG_ULTRA": 3500,
    "GOOGLE_PIXEL":  2000,
    "ANDROID":       1200,
    "MACBOOK":       5000,
    "LAPTOP":        2500,
    "PLAYSTATION":   2000,
    "XBOX":          1500,
    "NINTENDO":      1200,
    "GPU":           2000,
    "CPU":           800,
    "TABLET":        1000,
    "SMARTWATCH":    600,
    "HEADPHONES":    400,
    "CAMERA":        1500,
}

def get_category_fallback_price(category: str, rules: dict) -> Optional[float]:
    """
    Return a conservative category-level reference price when no specific model
    match exists. Checks rules.json category_fallback_prices first, then the
    built-in _CATEGORY_FALLBACK_PRICES dict.
    """
    fallbacks = rules.get("category_fallback_prices", {})
    cat_upper = (category or "").upper()
    price = fallbacks.get(cat_upper) or _CATEGORY_FALLBACK_PRICES.get(cat_upper)
    if price:
        return float(price) * (1 - RESALE_DISCOUNT_PERCENT / 100)
    return None

def get_min_price_for_category(category: str, rules: dict) -> float:
    thresholds = rules.get("min_price_thresholds", {})
    return thresholds.get(category.upper(), 50)

def get_used_price_ratio(category: str, rules: dict) -> float:
    """
    Ratio applied to a live (new) price to estimate used/resale value.
    Previously hardcoded as 0.70; now configurable per-category in rules.json:
      "live_price_used_ratio": { "smartphones": 0.65, "laptops": 0.70, "default": 0.68 }
    """
    ratios = rules.get("live_price_used_ratio", {})
    return ratios.get(category.lower(), ratios.get("default", 0.68))

# ── SCRAPER-BASED MARKET PRICING ──────────────────────────────────────────────
async def fetch_market_price_via_scraper(
    clean_model_name: str, rules: dict
) -> Optional[float]:
    """
    Integrate with universal_scraper to build a live market price when the internal
    DB doesn't have enough samples and live_pricer returns nothing.

    Reads scraper_market_urls from rules.json system_settings, e.g.:
      "scraper_market_urls": ["https://www.somemarket.ro", "https://www.othermarket.ro"]
    """
    market_urls: list[str] = (
        rules.get("system_settings", {}).get("scraper_market_urls", [])
    )
    if not market_urls or not clean_model_name:
        return None

    try:
        from universal_scraper import scrape as universal_scrape
    except ImportError:
        logger.warning("universal_scraper not importable — skipping scraper pricing")
        return None

    for market_url in market_urls[:2]:
        try:
            logger.info("🕸️  Scraper pricing: searching '%s' on %s", clean_model_name, market_url)
            items = await asyncio.wait_for(
                universal_scrape(market_url, goal=clean_model_name, max_depth=3),
                timeout=120.0,
            )
            prices = [
                float(item["price"])
                for item in (items or [])
                if item.get("price") and float(item["price"]) > MARKET_PRICE_FLOOR
            ]
            if len(prices) >= 3:
                mean, outliers = calculate_robust_mean(prices)
                logger.info("✅ Scraper pricing: %.0f RON (%d listings, %d outliers removed)", mean, len(prices), outliers)
                return mean
        except asyncio.TimeoutError:
            logger.warning("Scraper pricing timed out for %s", market_url)
        except Exception as exc:
            logger.warning("Scraper pricing error: %s", exc)

    return None

# ── DATABASE HELPERS ──────────────────────────────────────────────────────────
def ensure_notifications_schema(conn: sqlite3.Connection):
    """Creates the notification_log table if it doesn't exist."""
    conn.execute("""
        CREATE TABLE IF NOT EXISTS notification_log (
            url TEXT PRIMARY KEY,
            sent_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
    """)
def is_already_notified(conn: sqlite3.Connection, url: str) -> bool:
    """Check the DB to see if we've already sent this deal."""
    res = conn.execute("SELECT 1 FROM notification_log WHERE url = ?", (url,)).fetchone()
    return res is not None

def record_notification(conn: sqlite3.Connection, url: str):
    """Persist the sent URL so we don't notify again on restart."""
    conn.execute("INSERT OR IGNORE INTO notification_log (url) VALUES (?)", (url,))
    conn.commit()
def get_db() -> sqlite3.Connection:
    """Creates a fresh connection and ensures all schema tables exist."""
    # timeout=30 helps prevent 'database is locked' errors during concurrent writes
    conn = sqlite3.connect(DB_FILE, timeout=30)
    conn.row_factory = sqlite3.Row
    
    # Enable WAL mode for better concurrency (multiple readers + one writer)
    conn.execute("PRAGMA journal_mode=WAL;")
    
    # Initialize all necessary tables
    ensure_listings_schema(conn)
    ensure_notifications_schema(conn)
    
    return conn

def fetch_unanalyzed(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    """Kept for the main loop to fetch the initial batch."""
    return conn.execute(
        """
        SELECT url, title, price, category, platform, scraped_at,
               COALESCE(description, '') AS description
        FROM listings
        WHERE is_analyzed = 0
          AND CAST(price AS REAL) BETWEEN ? AND ?
        ORDER BY scraped_at DESC
        LIMIT ?
        """,
        (MIN_PRICE_RON, MAX_PRICE_RON, BATCH_SIZE),
    ).fetchall()

# ── THREAD-SAFE WRAPPERS ─────────────────────────────────────────────────────
# These replace the direct calls in asyncio.to_thread to ensure each thread 
# opens and closes its own connection.

def fetch_market_prices_safe(category: str, platform: str) -> list[float]:
    """Fetch recent prices for this category+platform. Includes all listings so
    the market mean works even before the first full analysis cycle."""
    with sqlite3.connect(DB_FILE, timeout=30) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            """
            SELECT CAST(price AS REAL) AS p
            FROM listings
            WHERE category   = ?
              AND platform   = ?
              AND CAST(price AS REAL) BETWEEN ? AND ?
            ORDER BY scraped_at DESC
            LIMIT ?
            """,
            (category, platform, MARKET_PRICE_FLOOR, MAX_PRICE_RON, MARKET_MEAN_WINDOW),
        ).fetchall()
        return [float(r["p"]) for r in rows if r["p"] is not None]

def fetch_all_platform_prices_safe(category: str) -> list[float]:
    """Cross-platform price sample. Includes all listings for better coverage."""
    with sqlite3.connect(DB_FILE, timeout=30) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            """
            SELECT CAST(price AS REAL) AS p
            FROM listings
            WHERE category   = ?
              AND CAST(price AS REAL) BETWEEN ? AND ?
            ORDER BY scraped_at DESC
            LIMIT ?
            """,
            (category, MARKET_PRICE_FLOOR, MAX_PRICE_RON, MARKET_MEAN_WINDOW * 2),
        ).fetchall()
        return [float(r["p"]) for r in rows if r["p"] is not None]
def mark_analyzed(conn: sqlite3.Connection, urls: list[str]) -> None:
    """
    Updates multiple listings in a single database round-trip.
    Reduces IOPS and locking duration by using an 'IN' clause.
    """
    if not urls:
        return

    # 1. Create a string of placeholders: (?, ?, ?, ...)
    placeholders = ",".join("?" for _ in urls)
    
    # 2. Build the bulk update query
    query = f"UPDATE listings SET is_analyzed = 1 WHERE url IN ({placeholders})"
    
    try:
        conn.execute(query, urls)
        conn.commit()
    except sqlite3.Error as e:
        logger.error("Database error during bulk update: %s", e)
        conn.rollback()

# ── TELEGRAM NOTIFICATION ─────────────────────────────────────────────────────
def _check_telegram_rate_limit(rules: dict) -> bool:
    """Return True if we're within the configured rate limit."""
    max_per_min = rules.get("system_settings", {}).get("telegram_max_per_minute", 10)
    now = time.time()
    _telegram_timestamps[:] = [t for t in _telegram_timestamps if now - t < 60]
    if len(_telegram_timestamps) >= max_per_min:
        return False
    _telegram_timestamps.append(now)
    return True

def send_telegram(message: str) -> bool:
    if not TELEGRAM_ENABLED:
        return False
    try:
        url  = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
        data = urllib.parse.urlencode({
            "chat_id":    TELEGRAM_CHAT_ID,
            "text":       message,
            "parse_mode": "HTML",
        }).encode()
        req = urllib.request.Request(url, data=data, method="POST")
        with urllib.request.urlopen(req, timeout=10):
            return True
    except Exception as exc:
        logger.warning("Telegram error: %s", exc)
        return False

def notify_deal(
    listing: sqlite3.Row,
    market_mean: float,
    discount_pct: float,
    source: str,
    rules: dict,
    dry_run: bool = False,
) -> None:
    """
    Notify about a deal via Telegram.
    - Skips if this URL was already notified this session (dedup).
    - Skips if rate limit exceeded.
    - In dry_run mode, only prints to console.
    """
    listing_url = listing["url"]

    # Dedup: already notified this session
    if listing_url in _notified_urls:
        return

    price_ron  = float(listing["price"])
    sell_price = market_mean * (1 - PLATFORM_COMMISSION / 100) - SHIPPING_COST_RON
    profit_ron = sell_price - price_ron
    profit_pct = (profit_ron / price_ron * 100) if price_ron > 0 else 0.0

    msg = (
        f"🔥 <b>DEAL DETECTED</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━\n"
        f"📦 {listing['title'][:80]}\n"
        f"🏷️  Price: <b>{price_ron:.0f} RON</b>\n"
        f"📊 {source}: <b>{market_mean:.0f} RON</b>\n"
        f"📉 Below market: <b>{discount_pct:.1f}%</b>\n"
        f"💸 Est. profit: <b>+{profit_ron:.0f} RON ({profit_pct:.1f}%)</b>\n"
        f"🏪 {listing['platform']} | 📂 {listing['category']}\n"
        f"🔗 {listing_url}"
    )

    logger.info("🔥 DEAL: %s", listing['title'][:60])
    logger.info("   Price: %.0f | Avg: %.0f | -%.1f%% | +%.0f RON", price_ron, market_mean, discount_pct, profit_ron)

    if dry_run:
        logger.info("[DRY RUN] Telegram notification suppressed.")
        _notified_urls.add(listing_url)
        return

    if not _check_telegram_rate_limit(rules):
        logger.warning("Telegram rate limit reached — notification skipped.")
        return

    if TELEGRAM_ENABLED:
        if send_telegram(msg):
            _notified_urls.add(listing_url)

# ── CORE ANALYSIS BATCH (ASYNC) ───────────────────────────────────────────────
async def analyze_batch(
    conn: sqlite3.Connection,
    listings: list[sqlite3.Row],
    rules: dict,
    dry_run: bool = False,
) -> int:
    """
    Analyse a batch of listings concurrently.
    - Cheap rule_based_validate runs first; only valid listings reach the AI.
    - AI calls run concurrently, capped by AI_CONCURRENCY semaphore.
    """
    sys_settings = rules.get("system_settings", {})
    min_discount = sys_settings.get("telegram_min_discount_vs_mean", 20.0)
    max_discount = sys_settings.get("telegram_max_discount_vs_mean", 80.0)

    deals         = 0
    analyzed_urls: list[str] = []
    filtered_rules = 0
    filtered_ai    = 0

    semaphore = asyncio.Semaphore(AI_CONCURRENCY)

    async def process_one(row: sqlite3.Row) -> Optional[dict]:
        """Returns a result dict or None if the listing should be skipped/marked suspect."""
        # Restoring these lines ensures Pylance 'row is not defined' error is resolved
        price    = float(row["price"])
        title    = row["title"] or ""
        desc     = row["description"] or ""
        category = row["category"]
        platform = row["platform"]

        # ── STEP 0: Platform exclusion ───────────────────────────────────────
        excluded_platforms = rules.get("excluded_platforms", [])
        if any(platform.lower() == ep.lower() for ep in excluded_platforms):
            return {"url": row["url"], "action": "skip"}

        # ── STEP 1: Rule-based pre-filter ────────────────────────────────────
        is_valid_rules, rule_reason = rule_based_validate(title, desc, category, rules=rules)
        if not is_valid_rules:
            logger.debug("⏭  Rules reject [%s]: %s", rule_reason, title[:60])
            return {"url": row["url"], "action": "suspect", "reason": f"rules: {rule_reason}"}

        # ── STEP 2: AI validation ────────────────────────────────────────────
        async with semaphore:
            if _stop.is_set():
                return None
            is_valid, ai_result = await ai_analyze_product(
                title, desc, category,
                prefilter_note="Passed all rule-based checks."
            )

        if is_valid is None:
            logger.debug("⏭  AI parse fail (skip): %s", title[:60])
            return {"url": row["url"], "action": "skip"}

        if not is_valid:
            logger.debug("⏭  AI reject [%s]: %s", ai_result.get('reason', '?'), title[:60])
            return {
                "url": row["url"],
                "action": "suspect",
                "reason": f"AI: {ai_result.get('reason')}",
                "title": title,
            }

        # ── STEP 3: Market price resolution (THREAD-SAFE) ────────────────────
        clean_name  = ai_result.get("clean_model_name")
        market_mean = None
        source      = ""

        live_price = await asyncio.to_thread(get_live_new_price, clean_name)
        if live_price:
            ratio       = get_used_price_ratio(category, rules)
            market_mean = live_price * ratio
            source      = f"Live Internet (-{round((1-ratio)*100)}%)"
        else:
            # FIXED: Using _safe wrappers to avoid sharing 'conn' across threads
            prices = await asyncio.to_thread(fetch_market_prices_safe, category, platform)
            if len(prices) >= MARKET_MEAN_MIN_SAMPLES:
                market_mean, outliers = calculate_robust_mean(prices)
                source = f"Market avg ({outliers} outliers removed)"
            else:
                prices = await asyncio.to_thread(fetch_all_platform_prices_safe, category)
                if len(prices) >= MARKET_MEAN_MIN_SAMPLES:
                    market_mean, outliers = calculate_robust_mean(prices)
                    source = f"Cross-platform avg ({outliers} outliers removed)"
                else:
                    market_mean = await fetch_market_price_via_scraper(clean_name, rules)
                    if market_mean:
                        source = "Scraper (live)"
                    else:
                        market_mean = get_reference_price(title, rules)
                        source = "Reference rule"

        if not market_mean or market_mean <= 0:
            market_mean = await asyncio.to_thread(get_category_fallback_price, category, rules)
            if market_mean:
                source = f"Category fallback ({category})"

        if not market_mean or market_mean <= 0:
            logger.debug("⏭  Skip (no market price): %s", title[:60])
            return {"url": row["url"], "action": "skip"}

        # ── STEP 4: Deal calculation ──────────────────────────────────────────
        min_price_gate = get_min_price_for_category(category, rules)
        if price < min_price_gate:
            logger.debug("⏭  Below min price (%.0f < %.0f): %s", price, min_price_gate, title[:60])
            return {"url": row["url"], "action": "skip"}

        logger.debug("💰 Market check: %.0f RON vs mean %.0f RON via %s | %s",
                     price, market_mean, source, title[:50])

        threshold = market_mean * (1 - min_discount / 100.0)
        if price > threshold:
            logger.debug("⏭  Not cheap enough (%.0f > threshold %.0f, need -%d%%): %s",
                         price, threshold, min_discount, title[:60])
            return {"url": row["url"], "action": "skip"}

        discount = (1 - price / market_mean) * 100
        if discount > max_discount:
            return {"url": row["url"], "action": "suspect", "reason": "discount too high"}

        return {
            "url": row["url"],
            "action": "deal",
            "row": row,
            "market_mean": market_mean,
            "discount": discount,
            "source": source,
        }

    # ── EXECUTION — fix 18: wrap each task with a per-listing timeout ─────────
    _LISTING_TIMEOUT = rules.get("system_settings", {}).get("listing_timeout_seconds", 90)

    async def process_one_timed(row: sqlite3.Row) -> Optional[dict]:
        try:
            return await asyncio.wait_for(process_one(row), timeout=_LISTING_TIMEOUT)
        except asyncio.TimeoutError:
            logger.warning("Listing timed out after %ds: %s", _LISTING_TIMEOUT, (row["title"] or "")[:50])
            return {"url": row["url"], "action": "skip"}

    tasks = [process_one_timed(r) for r in listings]
    results = await asyncio.gather(*tasks, return_exceptions=True)

    for result in results:
        if _stop.is_set() or result is None or isinstance(result, Exception):
            if isinstance(result, Exception):
                logger.error("Unhandled exception in process_one: %s", result)
            continue

        url    = result.get("url")
        action = result.get("action", "skip")

        if action == "suspect":
            if not dry_run:
                conn.execute("UPDATE listings SET is_suspect = 1 WHERE url = ?", (url,))
            if "rules:" in result.get("reason", ""):
                filtered_rules += 1
            else:
                filtered_ai += 1
        elif action == "deal":
            if not dry_run:
                conn.execute("UPDATE listings SET is_deal = 1 WHERE url = ?", (url,))
            notify_deal(result["row"], result["market_mean"], result["discount"],
                        result["source"], rules, dry_run=dry_run)
            deals += 1

        if url:
            analyzed_urls.append(url)

    if not dry_run:
        mark_analyzed(conn, analyzed_urls)

    total_filtered = filtered_rules + filtered_ai
    if total_filtered > 0:
        logger.info("📊 Filtered: %d by rules, %d by AI", filtered_rules, filtered_ai)

    return deals

# ── DATABASE MANAGEMENT COMMANDS ─────────────────────────────────────────────
def clear_market_data(conn: sqlite3.Connection, days: int = 1) -> None:
    """
    Reset analysis flags for listings scraped within a specific window.
    Defaults to 1 day to avoid re-processing ancient, irrelevant data.
    """
    # Use SQLite's datetime function to target recent listings
    query = """
        UPDATE listings 
        SET is_analyzed = 0, is_deal = 0, is_suspect = 0, has_defect = 0
        WHERE scraped_at >= datetime('now', ?)
    """
    # Format the time window (e.g., '-1 days')
    time_window = f'-{days} days'
    
    try:
        cursor = conn.execute(query, (time_window,))
        conn.commit()
        logger.info("🧹 Analysis flags cleared for the last %d day(s) (%d rows affected).", days, cursor.rowcount)
    except sqlite3.Error as e:
        logger.error("Error clearing market data: %s", e)
        conn.rollback()
def reset_database() -> None:
    if DB_FILE.exists():
        for suffix in (".db", ".db-wal", ".db-shm"):
            path = DB_FILE.with_suffix(suffix)
            if path.exists():
                path.unlink()
        logger.info("🗑️  Database fully deleted.")
    logger.info("Run the scrapers to repopulate the database.")

# ── MAIN ASYNC LOOP ───────────────────────────────────────────────────────────
async def main_loop(clear_flags: bool = False, dry_run: bool = False) -> None:
    """
    Persistent async loop. Powered by a single event loop.
    Replaces the previous run() function to manage resources more efficiently.
    """
    if not DB_FILE.exists():
        logger.critical(
            "Database not found at %s. Run one of the scrapers first to create it.", DB_FILE
        )
        raise SystemExit(1)

    ensure_ai_installed()

    if dry_run:
        logger.warning("DRY RUN MODE — no DB writes, no Telegram messages.")

    # Initial rules load — also applies configurable constants
    rules = load_rules()
    _apply_settings_from_rules(rules)

    logger.info(
        "🧠 RESELL BRAIN v5.2 | DB: %s | AI: Ollama (%s) concurrency=%d | "
        "Telegram: %s | Dry-run: %s",
        DB_FILE, AI_MODEL, AI_CONCURRENCY,
        "enabled" if TELEGRAM_ENABLED else "disabled",
        "yes" if dry_run else "no",
    )

    if clear_flags:
        conn = get_db()
        try:
            clear_market_data(conn)
        finally:
            conn.close()

    scan = 0
    while not _stop.is_set():
        scan += 1
        logger.info("🔍 Scan #%d …", scan)

        conn = None
        try:
            conn  = get_db()
            batch = fetch_unanalyzed(conn)

            if batch:
                logger.info("📋 Analysing %d new listings…", len(batch))
                deals_found = await analyze_batch(conn, batch, rules, dry_run=dry_run)
                if deals_found == 0:
                    logger.info("No deals found in this batch.")
                else:
                    logger.info("🎯 %d deal(s) found.", deals_found)
            else:
                logger.info("No new listings to analyse.")

        except Exception as exc:
            logger.error("Error during scan: %s", exc)

        finally:
            if conn:
                conn.close()

        # Re-load rules each cycle so JSON edits take effect without restart
        rules = load_rules()
        _apply_settings_from_rules(rules)
        scan_interval = rules.get("system_settings", {}).get("scan_interval_seconds", 30)

        if not _stop.is_set():
            await asyncio.sleep(scan_interval)

    logger.info("✅ ResellBrain stopped.")

# ── CLI ENTRY POINT ───────────────────────────────────────────────────────────
if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="ResellBrain — Arbitrage deal analyser v5.2")
    parser.add_argument(
        "--clear",
        action="store_true",
        help="Reset all analysis flags before starting (re-analyse everything)",
    )
    parser.add_argument(
        "--reset-db",
        action="store_true",
        help="⚠️  Permanently delete the entire database and exit",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Analyse listings and log deals, but skip DB writes and Telegram messages",
    )
    parser.add_argument(
        "--verbose", "-v",
        action="store_true",
        help="Enable DEBUG logging to see per-listing filter decisions",
    )
    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)
        logger.setLevel(logging.DEBUG)

    if args.reset_db:
        reset_database()
        sys.exit(0)

    # Use asyncio.run to start the new main_loop
    try:
        asyncio.run(main_loop(clear_flags=args.clear, dry_run=args.dry_run))
    except KeyboardInterrupt:
        logger.info("✅ ResellBrain stopped.")
        sys.exit(0)
