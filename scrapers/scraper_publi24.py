"""
scraper_publi24.py — Publi24 Arbitrage Scraper v2.1
====================================================
Scrapes Publi24.ro for electronics listings via JSON-LD structured data.

Fixes vs v2.0:
  - Fixed sys.path so `from core.shared import` resolves from project root
  - DATA_DIR / DB_FILE now correctly point to project_root/data/

Dependencies:
    pip install requests beautifulsoup4 lxml fake-useragent
"""

from __future__ import annotations
from stealth_requests import StealthSession   # curl_cffi Chrome-136 TLS impersonation

import html as _html_module
import json
import re
import sqlite3
import sys
import time
import random
import signal
import threading
from pathlib import Path
from stealth_requests import StealthSession  # stealth HTTP session
from urllib.parse import urlparse, parse_qs, urlencode, urlunparse, quote

try:
    from bs4 import BeautifulSoup  # noqa: F401
except ImportError:
    print("❌  Missing: beautifulsoup4.  Run: pip install beautifulsoup4 lxml")
    sys.exit(1)

try:
    from fake_useragent import UserAgent as _FakeUA
    _ua_gen = _FakeUA(
        fallback="Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                 "AppleWebKit/537.36 (KHTML, like Gecko) "
                 "Chrome/124.0.0.0 Safari/537.36"
    )
    def get_random_ua() -> str:
        try:
            return _ua_gen.random
        except Exception:
            return _ua_gen.fallback
except ImportError:
    print("⚠️  fake-useragent not found — using static User-Agent list.")
    _ua_gen = None
    def get_random_ua() -> str:
        return ""

# ── LOCATE PROJECT ROOT & SHARED MODULE ──────────────────────────────────────
_SCRIPT_DIR   = Path(__file__).resolve().parent   # …/scrapers/
_PROJECT_ROOT = _SCRIPT_DIR.parent                 # …/arbitrage_scraper/
for _p in (str(_PROJECT_ROOT), str(_SCRIPT_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from core.shared import (        # noqa: E402
    PUBLI24_WWW,
    init_db_file,
    ensure_listings_schema,
    listing_url_exists,
    save_listings,
    SettingsManager,
    DELTA_CONSECUTIVE_IN_DB,
    detect_defects,
)

# ── PATHS ─────────────────────────────────────────────────────────────────────
DATA_DIR = _PROJECT_ROOT / "data"
DB_FILE  = DATA_DIR / "arbitrage_data.db"

# ── SCRAPER TUNING ────────────────────────────────────────────────────────────
CYCLE_PAUSE_SECONDS = 120
PAGES_TO_SCRAPE     = 3
MAX_RETRIES         = 4
RETRY_BACKOFF       = 3.0
EMPTY_PAGES_GIVE_UP = 2
HUMAN_DELAY_MIN     = 2.0
HUMAN_DELAY_MAX     = 6.0

# ── USER-AGENT POOL ───────────────────────────────────────────────────────────
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) Gecko/20100101 Firefox/125.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_5) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
]

if _ua_gen is None:
    def get_random_ua() -> str:  # type: ignore[misc]
        return random.choice(USER_AGENTS)

# ── CATEGORY URLs ─────────────────────────────────────────────────────────────
BASE_CATEGORIES: dict[str, str] = {
    "electronice_telefoane":   f"{PUBLI24_WWW}/anunturi/electronice/telefoane-mobile/",
    "electronice_calculatoare":f"{PUBLI24_WWW}/anunturi/electronice/calculatoare/",
    "electronice_laptop":      f"{PUBLI24_WWW}/anunturi/electronice/laptopuri/",
    "electronice_tablete":     f"{PUBLI24_WWW}/anunturi/electronice/tablete/",
    "electronice_console":     f"{PUBLI24_WWW}/anunturi/electronice/console-jocuri/",
    "electronice_audio":       f"{PUBLI24_WWW}/anunturi/electronice/audio-hi-fi/",
    "electronice_foto":        f"{PUBLI24_WWW}/anunturi/electronice/foto-video/",
    "electronice_smartwatch":  f"{PUBLI24_WWW}/anunturi/electronice/smartwatch-bratari-fitness/",
}

CATEGORIES_MAP: dict[str, dict[str, str]] = {
    "GPU":           {"base": "electronice_calculatoare", "search": "rtx 4090 4080 4070 rx 7900"},
    "CPU":           {"base": "electronice_calculatoare", "search": "ryzen i9 i7 14900 13700"},
    "MOTHERBOARD":   {"base": "electronice_calculatoare", "search": "z790 x670 b650 placa baza"},
    "RAM":           {"base": "electronice_calculatoare", "search": "ddr5 ddr4 32gb 64gb"},
    "SSD":           {"base": "electronice_calculatoare", "search": "ssd nvme 2tb"},
    "PC_DESKTOP":    {"base": "electronice_calculatoare", "search": "pc gaming rtx"},
    "LAPTOP_GAMING": {"base": "electronice_laptop",       "search": "laptop gaming rtx 4070 4080"},
    "LAPTOP_PRO":    {"base": "electronice_laptop",       "search": "macbook dell xps thinkpad"},
    "MONITOR":       {"base": "electronice_calculatoare", "search": "monitor 4k 144hz oled"},
    "PLAYSTATION":   {"base": "electronice_console",      "search": "ps5 playstation 5"},
    "XBOX":          {"base": "electronice_console",      "search": "xbox series x"},
    "NINTENDO":      {"base": "electronice_console",      "search": "nintendo switch oled"},
    "STEAM_DECK":    {"base": "electronice_console",      "search": "steam deck"},
    "IPHONE":        {"base": "electronice_telefoane",    "search": "iphone 15 16 pro max"},
    "SAMSUNG_ULTRA": {"base": "electronice_telefoane",    "search": "samsung galaxy s24 s25 ultra"},
    "GOOGLE_PIXEL":  {"base": "electronice_telefoane",    "search": "google pixel 8 9"},
    "APPLE_WATCH":   {"base": "electronice_smartwatch",   "search": "apple watch ultra"},
    "SMARTWATCH":    {"base": "electronice_smartwatch",   "search": "garmin samsung watch"},
    "AIRPODS":       {"base": "electronice_audio",        "search": "airpods pro"},
    "SONY_AUDIO":    {"base": "electronice_audio",        "search": "sony wh-1000xm5 bose"},
    "IPAD":          {"base": "electronice_tablete",      "search": "ipad pro air m2"},
    "CAMERA":        {"base": "electronice_foto",         "search": "sony canon nikon mirrorless"},
    "DJI_DRONE":     {"base": "electronice_foto",         "search": "dji drone mini mavic"},
}

# ── GRACEFUL SHUTDOWN ─────────────────────────────────────────────────────────
_stop = threading.Event()


def _handle_sigint(sig, frame):
    print("\n🛑  Stopping safely …")
    _stop.set()


signal.signal(signal.SIGINT, _handle_sigint)


def _sleep(seconds: float) -> None:
    _stop.wait(timeout=seconds)


# ── UTILITY FUNCTIONS ─────────────────────────────────────────────────────────

def _init_db() -> None:
    init_db_file(DB_FILE, DATA_DIR)


def _build_headers(referer: str | None = None) -> dict:
    ref = referer if referer is not None else f"{PUBLI24_WWW}/"
    return {
        "User-Agent":               get_random_ua(),
        "Accept":                   "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Language":          "ro-RO,ro;q=0.9,en-US;q=0.7,en;q=0.3",
        "Referer":                  ref,
        "DNT":                      "1",
        "Connection":               "keep-alive",
        "Upgrade-Insecure-Requests":"1",
    }


def human_delay() -> None:
    _sleep(random.uniform(HUMAN_DELAY_MIN, HUMAN_DELAY_MAX))


def validate_url(url: str) -> bool:
    try:
        parsed = urlparse(url)
        return all([parsed.scheme in ("http", "https"), parsed.netloc, parsed.path])
    except Exception:
        return False


def build_search_url(base_category: str, search_term: str, page: int = 1) -> str:
    base           = BASE_CATEGORIES.get(base_category, f"{PUBLI24_WWW}/anunturi/")
    search_encoded = quote(search_term.replace(" ", "+"), safe="+")
    if page <= 1:
        return f"{base}?search={search_encoded}"
    return f"{base}?search={search_encoded}&p={page}"


def clean_title(title: str) -> str:
    text = _html_module.unescape(title)
    return re.sub(r"\s+", " ", text).strip()[:200]


def canonical_url(url: str) -> str:
    try:
        parsed = urlparse(url)
        clean  = {
            k: v
            for k, v in parse_qs(parsed.query).items()
            if not k.startswith(("utm_", "ref", "source", "campaign", "fbclid"))
        }
        return urlunparse(parsed._replace(query=urlencode(clean, doseq=True)))
    except Exception:
        return url


def normalize_price(raw) -> str:
    try:
        if raw is None:
            return ""
        s = (
            str(raw)
            .replace(" ", "")
            .replace(",", ".")
            .replace("RON", "")
            .replace("lei", "")
            .strip()
        )
        value = int(float(s))
        return str(value) if value > 0 else ""
    except Exception:
        return ""


# ── JSON-LD PARSING ───────────────────────────────────────────────────────────

def extract_jsonld_data(html: str) -> list[dict]:
    items: list[dict] = []
    pattern = r'<script[^>]*type="application/ld\+json"[^>]*>(.*?)</script>'
    matches = re.findall(pattern, html, re.DOTALL)

    for match in matches:
        cleaned = re.sub(r"[\x00-\x1F\x7F]", "", match)
        try:
            data = json.loads(cleaned)
            if data.get("@type") == "ItemList":
                items.extend(data.get("itemListElement", []))
            elif isinstance(data, list):
                for item in data:
                    if isinstance(item, dict) and item.get("@type") == "Product":
                        items.append(item)
        except (json.JSONDecodeError, KeyError):
            continue

    return items


def extract_listings_from_jsonld(items: list[dict], cat: str) -> list[dict]:
    records: list[dict] = []

    for item in items:
        try:
            name = item.get("name", "")
            if not name:
                continue

            url = item.get("url", "")
            if not url:
                continue

            if not url.startswith("http"):
                url = f"{PUBLI24_WWW}/{url.lstrip('/')}"

            offer = item.get("offers", {}) or {}
            if isinstance(offer, list):
                offer = offer[0] if offer else {}

            price_raw = offer.get("price") if isinstance(offer, dict) else None
            price_str = normalize_price(price_raw)
            if not price_str:
                continue

            description = (
                item.get("description", "")[:2000] if item.get("description") else ""
            )

            records.append({
                "url":        canonical_url(url),
                "title":      clean_title(name),
                "price":      price_str,
                "category":   cat,
                "platform":   "PUBLI24",
                "timestamp":  time.time(),
                "scraped_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                "description": description,
            })

        except Exception:
            continue

    return records


# ── HTTP FETCH ────────────────────────────────────────────────────────────────

def fetch_page(session: StealthSession, url: str) -> str | None:
    """
    Fetch one Publi24 listing page as HTML.

    StealthSession (curl_cffi) sends the real Chrome 136 TLS fingerprint,
    which passes Cloudflare's browser integrity check transparently.
    """
    for attempt in range(1, MAX_RETRIES + 1):
        if _stop.is_set():
            return None

        if not validate_url(url):
            print(f"  ⚠️  Invalid URL: {url[:60]}")
            return None

        try:
            response = session.get(
                url,
                timeout=20,
                retry=1,
                headers={
                    "Accept":                    "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                    "Accept-Language":           "ro-RO,ro;q=0.9,en-US;q=0.7,en;q=0.3",
                    "DNT":                       "1",
                    "Upgrade-Insecure-Requests": "1",
                },
            )

            if response.status_code == 429:
                wait = RETRY_BACKOFF * (2 ** attempt)
                print(f"  ⏳ Rate-limited (429). Waiting {wait:.0f}s …")
                _sleep(wait)
                continue

            if response.status_code == 403:
                print("  ⚠️  403 Forbidden — rotating fingerprint …")
                _sleep(RETRY_BACKOFF * attempt)
                continue

            if response.status_code == 404:
                return None

            if response.status_code != 200:
                print(f"  ⚠️  HTTP {response.status_code}")
                return None

            return response.text

        except Exception as exc:
            print(f"  ❌ Error: {exc}")
            _sleep(RETRY_BACKOFF)

    return None

def load_config() -> dict:
    settings = SettingsManager(DB_FILE)
    try:
        return {
            "keywords":     settings.get_keywords_for_platform("publi24"),
            "enabled_cats": settings.get_enabled_categories("publi24"),
            "interval":     settings.get_scraping_interval() * 60,
            "page_delay":   settings.get_page_delay(),
            "max_budget":   settings.get_max_budget(),
        }
    finally:
        settings.close()


# ── MAIN SCRAPING LOOP ────────────────────────────────────────────────────────

def run() -> None:
    _init_db()

    config     = load_config()
    categories = {
        k: v
        for k, v in CATEGORIES_MAP.items()
        if not config["enabled_cats"] or k in config["enabled_cats"]
    }
    page_delay = config.get("page_delay", 2.0)

    print(
        f"🚀 PUBLI24 SCRAPER v2.1\n"
        f"   Categories: {len(categories)}\n"
        f"   Page delay: {page_delay}s\n"
        f"   DB: {DB_FILE}\n"
    )

    session = StealthSession()  # replaces requests.Session() — stealth UA, auto-retry on 429/503
    cycle   = 0

    while not _stop.is_set():
        cycle      += 1
        cycle_start = time.time()
        total_items = 0
        total_new   = 0
        cats_with_new: list[str] = []

        print(f"🔄  [{time.strftime('%H:%M:%S')}]  PUBLI24 Cycle #{cycle} …")

        for cat, cfg in categories.items():
            if _stop.is_set():
                break

            conn = sqlite3.connect(DB_FILE)
            conn.execute("PRAGMA journal_mode=WAL")
            ensure_listings_schema(conn)

            cat_new      = 0
            empty_streak = 0

            for page_num in range(1, PAGES_TO_SCRAPE + 1):
                if _stop.is_set():
                    break

                url = build_search_url(cfg["base"], cfg["search"], page_num)

                if page_num == 1:
                    print(f"  📍 {cat}: {url[:80]}…")

                html = fetch_page(session, url)

                if not html:
                    empty_streak += 1
                    if empty_streak >= EMPTY_PAGES_GIVE_UP:
                        break
                    continue

                items = extract_jsonld_data(html)

                if not items:
                    empty_streak += 1
                    if empty_streak >= EMPTY_PAGES_GIVE_UP:
                        break
                    human_delay()
                    continue

                empty_streak = 0
                records      = extract_listings_from_jsonld(items, cat)

                if not records:
                    continue

                defects_found   = 0
                to_save: list[dict] = []
                consec_existing = 0

                for rec in records:
                    if listing_url_exists(conn, rec["url"]):
                        consec_existing += 1
                        if consec_existing >= DELTA_CONSECUTIVE_IN_DB:
                            break
                    else:
                        consec_existing = 0

                    if rec.get("description"):
                        defect_result = detect_defects(rec["description"], rec.get("title", ""))
                        if defect_result == "DEFECT":
                            defects_found   += 1
                            rec["has_defect"] = 1
                        else:
                            rec["has_defect"] = 0
                    else:
                        rec["has_defect"] = 0

                    to_save.append(rec)

                if defects_found > 0:
                    print(f"  ⚠️  {defects_found} listings with possible defects detected")

                total_items += len(records)
                new_in_page  = save_listings(conn, to_save)
                cat_new     += new_in_page
                total_new   += new_in_page

                status = f"+{new_in_page}" if new_in_page > 0 else "─"
                print(
                    f"  {'✅' if new_in_page else '  '} "
                    f"{cat:<16} | p{page_num} | {len(records):>3} | {status}"
                )

                human_delay()

            conn.close()

            if cat_new > 0:
                cats_with_new.append(f"{cat}(+{cat_new})")

        elapsed = time.time() - cycle_start
        ts      = time.strftime("%H:%M:%S")

        print(
            f"\n📊  [{ts}] PUBLI24 cycle #{cycle}: "
            f"{total_items} items | +{total_new} new | {elapsed:.0f}s"
        )
        if cats_with_new:
            print(f"   ✅ New: {', '.join(cats_with_new)}")

        if _stop.is_set():
            break

        wait_left = max(0, CYCLE_PAUSE_SECONDS - elapsed)
        print(f"⏳  Waiting {wait_left:.0f}s … (CTRL+C stops instantly)\n")
        _sleep(wait_left)

    print("✅  PUBLI24 Scraper stopped.")
    sys.exit(0)


if __name__ == "__main__":
    run()
