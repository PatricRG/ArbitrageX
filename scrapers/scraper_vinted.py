"""
scraper_vinted.py — Vinted Arbitrage Scraper v1.1
==================================================
Scrapes Vinted.ro's internal REST API (v2) for second-hand electronics.

Fixes vs v1.0:
  - Fixed normalize_price(): "150.00" was parsed as 15000 because dots were
    stripped before the comma→dot replacement. Now correctly parses Vinted's
    float strings like "150.00" → 150.
  - Fixed sys.path so `from core.shared import` resolves from project root
  - DATA_DIR / DB_FILE now correctly point to project_root/data/

Dependencies:
    pip install requests urllib3 fake-useragent
"""

import requests
from stealth_requests import StealthSession   # curl_cffi Chrome-136 TLS impersonation
from stealth_requests import StealthSession  # stealth HTTP session
import sqlite3
import time
import random
import signal
import sys
import threading
from pathlib import Path
from urllib.parse import urlparse, parse_qs, urlencode, urlunparse
from urllib3.exceptions import MaxRetryError, NewConnectionError

try:
    from fake_useragent import UserAgent as _FakeUA
    _FAKE_UA_AVAILABLE = True
except ImportError:
    _FAKE_UA_AVAILABLE = False

# ── LOCATE PROJECT ROOT & SHARED MODULE ──────────────────────────────────────
_SCRIPT_DIR   = Path(__file__).resolve().parent   # …/scrapers/
_PROJECT_ROOT = _SCRIPT_DIR.parent                 # …/arbitrage_scraper/
for _p in (str(_PROJECT_ROOT), str(_SCRIPT_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from core.shared import (        # noqa: E402
    VINTED_WWW,
    init_db_file,
    ensure_listings_schema,
    listing_url_exists,
    save_listings,
    SettingsManager,
    DELTA_CONSECUTIVE_IN_DB,
    analyze_listing_with_ai,
)

# ── PATHS ─────────────────────────────────────────────────────────────────────
DATA_DIR = _PROJECT_ROOT / "data"
DB_FILE  = DATA_DIR / "arbitrage_data.db"

# ── SCRAPER TUNING ────────────────────────────────────────────────────────────
CYCLE_PAUSE_SECONDS = 90
PAGES_TO_SCRAPE     = 5
PER_PAGE            = 96
MAX_RETRIES         = 4
RETRY_BACKOFF       = 3.0
EMPTY_PAGES_GIVE_UP = 2

VINTED_API = f"{VINTED_WWW}/api/v2/catalog/items"

# ── USER-AGENT POOL ───────────────────────────────────────────────────────────
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) Gecko/20100101 Firefox/125.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_5) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
]


def get_random_user_agent() -> str:
    if _FAKE_UA_AVAILABLE:
        try:
            return _FakeUA().random
        except Exception:
            pass
    return random.choice(USER_AGENTS)


# ── SEARCH CATEGORIES ─────────────────────────────────────────────────────────
CATEGORIES: dict[str, dict] = {
    "GPU": {
        "search_text": "rtx 4090 4080 4070 rx 7900",
        "catalog_ids": "2356",
        "order":       "newest_first",
    },
    "CPU": {
        "search_text": "ryzen 7950x 7800x3d i9 14900k i7 13700k",
        "catalog_ids": "2356",
        "order":       "newest_first",
    },
    "RAM_DDR5": {
        "search_text": "ddr5 32gb 64gb 6000mhz corsair trident",
        "catalog_ids": "2356",
        "order":       "newest_first",
    },
    "SSD_NVME": {
        "search_text": "ssd nvme 2tb 990 pro sn850 firecuda",
        "catalog_ids": "2356",
        "order":       "newest_first",
    },
    "MOTHERBOARD": {
        "search_text": "placa baza z790 x670 b650 asus rog gigabyte",
        "catalog_ids": "2356",
        "order":       "newest_first",
    },
    "IPHONE": {
        "search_text": "iphone 15 16 pro max 256gb 512gb",
        "catalog_ids": "2352",
        "order":       "newest_first",
    },
    "SAMSUNG_ULTRA": {
        "search_text": "samsung galaxy s24 s25 ultra fold flip",
        "catalog_ids": "2352",
        "order":       "newest_first",
    },
    "GOOGLE_PIXEL": {
        "search_text": "google pixel 8 9 pro fold",
        "catalog_ids": "2352",
        "order":       "newest_first",
    },
    "LAPTOP_GAMING": {
        "search_text": "laptop gaming rtx 4070 4080 rog zephyrus razer",
        "catalog_ids": "2353",
        "order":       "newest_first",
    },
    "MACBOOK": {
        "search_text": "macbook pro air m3 m4 14 16 inch",
        "catalog_ids": "2353",
        "order":       "newest_first",
    },
    "PLAYSTATION_5": {
        "search_text": "ps5 playstation 5 slim pro bundle",
        "catalog_ids": "2355",
        "order":       "newest_first",
    },
    "XBOX_SERIES": {
        "search_text": "xbox series x s console bundle",
        "catalog_ids": "2355",
        "order":       "newest_first",
    },
    "NINTENDO_SWITCH": {
        "search_text": "nintendo switch oled lite bundle",
        "catalog_ids": "2355",
        "order":       "newest_first",
    },
    "STEAM_DECK": {
        "search_text": "steam deck oled 512gb 1tb",
        "catalog_ids": "2355",
        "order":       "newest_first",
    },
    "IPAD_PRO": {
        "search_text": "ipad pro m4 m2 air 11 13 inch",
        "catalog_ids": "2354",
        "order":       "newest_first",
    },
    "SAMSUNG_TAB": {
        "search_text": "samsung galaxy tab s9 s8 ultra",
        "catalog_ids": "2354",
        "order":       "newest_first",
    },
    "AIRPODS": {
        "search_text": "airpods pro 2 max",
        "catalog_ids": "2357",
        "order":       "newest_first",
    },
    "SONY_AUDIO": {
        "search_text": "sony wh-1000xm5 wf-1000xm5 bose qc45",
        "catalog_ids": "2357",
        "order":       "newest_first",
    },
    "APPLE_WATCH": {
        "search_text": "apple watch ultra 2 series 9 10",
        "catalog_ids": "2094",
        "order":       "newest_first",
    },
    "GARMIN": {
        "search_text": "garmin fenix 7 epix forerunner",
        "catalog_ids": "2094",
        "order":       "newest_first",
    },
    "DJI_DRONE": {
        "search_text": "dji mini 4 pro air 3 mavic",
        "catalog_ids": "2358",
        "order":       "newest_first",
    },
    "MIRRORLESS": {
        "search_text": "sony a7iv a7rv canon r5 r6 nikon z6 z8",
        "catalog_ids": "2358",
        "order":       "newest_first",
    },
    "VR_HEADSET": {
        "search_text": "meta quest 3 psvr2 vr headset",
        "catalog_ids": "2094",
        "order":       "newest_first",
    },
    "MONITOR": {
        "search_text": "monitor 4k oled 144hz 27 32 inch asus lg",
        "catalog_ids": "2094",
        "order":       "newest_first",
    },
}

# ── GRACEFUL SHUTDOWN ─────────────────────────────────────────────────────────
_stop = threading.Event()


def _handle_sigint(sig, frame):
    print("\n🛑  Stopping safely …")
    _stop.set()


signal.signal(signal.SIGINT, _handle_sigint)


def _sleep(seconds: float) -> None:
    _stop.wait(timeout=seconds)


# ── DATABASE ──────────────────────────────────────────────────────────────────

def init_db() -> None:
    init_db_file(DB_FILE, DATA_DIR)


def _load_config() -> dict:
    settings = SettingsManager(DB_FILE)
    try:
        return {
            "page_delay":         settings.get_page_delay(),
            "keywords":           settings.get_keywords_for_platform("vinted"),
            "enabled_categories": settings.get_enabled_categories("vinted"),
        }
    finally:
        settings.close()


# ── UTILITY FUNCTIONS ─────────────────────────────────────────────────────────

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
    """
    Normalise a Vinted price value to a plain integer string.

    Vinted returns prices as float strings like "150.00" or plain ints.
    The original code stripped dots before replacing comma→dot which
    turned "150.00" into "15000". Fixed by treating the value as a float
    directly when it matches the decimal-dot pattern.
    """
    try:
        if raw is None or raw == "":
            return ""
        if isinstance(raw, (int, float)):
            value = int(round(float(raw)))
            return str(value) if value > 0 else ""
        s = str(raw).strip().replace(" ", "")
        # Vinted format: "150.00" (decimal dot) — safe to parse directly
        # Romanian format: "1.500" (thousands dot) — strip the dot
        # Detect by checking if there are at most 2 digits after the last dot
        import re
        if re.match(r"^\d+\.\d{1,2}$", s):
            # e.g. "150.00", "1500.5" — genuine decimal
            value = int(round(float(s)))
        else:
            # e.g. "1.500" — thousands separator, strip dots
            s = s.replace(".", "").replace(",", "")
            value = int(s)
        return str(value) if value > 0 else ""
    except Exception:
        return ""


def build_headers(csrf: str = "") -> dict:
    headers = {
        "User-Agent":      get_random_user_agent(),
        "Accept":          "application/json, text/plain, */*",
        "Accept-Language": "ro-RO,ro;q=0.9,en-US;q=0.7,en;q=0.5",
        "Accept-Encoding": "gzip, deflate",   # No brotli — requests can't decompress it
        "Referer":         f"{VINTED_WWW}/catalog",
        "Origin":          VINTED_WWW,
        "DNT":             "1",
        "Connection":      "keep-alive",
        "Sec-Fetch-Dest":  "empty",
        "Sec-Fetch-Mode":  "cors",
        "Sec-Fetch-Site":  "same-origin",
    }
    if csrf:
        headers["X-CSRF-Token"] = csrf
    return headers


def reset_session(session) -> requests.Session:
    session.cookies.clear()
    session.headers.update({"User-Agent": get_random_user_agent()})
    print("  🔄 Session reset (cookies cleared, UA rotated)")
    return session


def init_vinted_session(session: StealthSession) -> str:
    """
    Warm up the StealthSession on Vinted's homepage to acquire session
    cookies and the CSRF token.  curl_cffi's Chrome-136 impersonation
    makes this indistinguishable from a real browser visit.
    """
    try:
        resp = session.get(VINTED_WWW, timeout=15, headers={"Accept": "text/html"})
        csrf = (
            resp.cookies.get("XSRF-TOKEN")
            or resp.cookies.get("csrf_token")
            or ""
        )
        print(
            f"  🍪  Vinted session initialised "
            f"(cookies: {len(resp.cookies)}, "
            f"Chrome-136 TLS fingerprint active)"
        )
        return csrf
    except Exception as exc:
        print(f"  ⚠️  Could not initialise Vinted session: {exc}")
        return ""

def parse_item(item: dict, cat: str) -> dict | None:
    raw_price = (
        (item.get("price") or {}).get("amount")
        or item.get("price_numeric")
        or (item.get("total_item_price") or {}).get("amount")
    )
    price_str = normalize_price(raw_price)
    if not price_str:
        return None

    url = item.get("url", "")
    if not url:
        item_id = item.get("id")
        slug    = item.get("slug", "")
        if item_id and slug:
            url = f"{VINTED_WWW}/items/{item_id}-{slug}"
        elif item_id:
            url = f"{VINTED_WWW}/items/{item_id}"
        else:
            return None

    title = (item.get("title") or "")[:200]
    desc  = (
        item.get("description")
        or item.get("content")
        or item.get("subtitle")
        or ""
    )[:2000]

    return {
        "url":        canonical_url(url),
        "title":      title,
        "price":      price_str,
        "category":   cat,
        "platform":   "VINTED",
        "timestamp":  time.time(),
        "scraped_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "description": desc,
    }


# ── HTTP FETCH WITH RETRY ─────────────────────────────────────────────────────

def fetch_page(session: StealthSession, params: dict, csrf: str) -> list:
    """
    Fetch one page of Vinted API results.

    StealthSession sends the Chrome 136 TLS fingerprint that Vinted's
    bot-detection checks. The CSRF token is passed as a header.
    Built-in retry handles 429 / 401 / 403 transparently.
    """
    for attempt in range(1, MAX_RETRIES + 1):
        if _stop.is_set():
            return []

        try:
            headers = {
                "Accept":          "application/json, text/plain, */*",
                "Accept-Language": "ro-RO,ro;q=0.9,en-US;q=0.7,en;q=0.5",
                "Sec-Fetch-Dest":  "empty",
                "Sec-Fetch-Mode":  "cors",
                "Sec-Fetch-Site":  "same-origin",
            }
            if csrf:
                headers["X-CSRF-Token"] = csrf

            response = session.get(
                VINTED_API,
                params=params,
                timeout=15,
                retry=1,
                headers=headers,
            )

            if response.status_code == 429:
                wait = RETRY_BACKOFF * (2 ** attempt)
                print(f"  ⏳ Rate-limited (429). Waiting {wait:.0f}s …")
                _sleep(wait)
                continue

            if response.status_code in (401, 403):
                print(f"  ⚠️  {response.status_code} — resetting session…")
                session = reset_session(session)
                csrf    = init_vinted_session(session)
                _sleep(RETRY_BACKOFF * attempt)
                continue

            if response.status_code != 200:
                print(f"  ⚠️  HTTP {response.status_code}")
                return []

            payload = response.json()
            return payload.get("items") or []

        except Exception as exc:
            print(f"  ❌ Fetch error (attempt {attempt}): {exc}")
            _sleep(RETRY_BACKOFF)

    return []

def run() -> None:
    init_db()
    config = _load_config()

    print(
        f"🚀 VINTED SCRAPER v1.1 — {PAGES_TO_SCRAPE} pages/category, "
        f"{len(CATEGORIES)} categories | DB: {DB_FILE}\n"
        f"   Page delay: {config['page_delay']}s"
    )

    session = StealthSession()  # replaces requests.Session() — stealth UA, auto-retry on 429/503
    csrf    = init_vinted_session(session)
    cycle   = 0

    while not _stop.is_set():
        cycle      += 1
        cycle_start = time.time()
        total_api_items = 0
        total_new       = 0
        cats_with_new: list[str] = []

        config     = _load_config()
        page_delay = config["page_delay"]

        print(f"🔄  [{time.strftime('%H:%M:%S')}]  VINTED Cycle #{cycle} …")

        if cycle % 3 == 0:
            csrf = init_vinted_session(session)
            _sleep(2)

        for cat, cfg in CATEGORIES.items():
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

                params = {
                    "search_text": cfg["search_text"],
                    "catalog_ids": cfg["catalog_ids"],
                    "order":       cfg["order"],
                    "per_page":    PER_PAGE,
                    "page":        page_num,
                }

                data = fetch_page(session, params, csrf)

                if not data:
                    empty_streak += 1
                    if empty_streak >= EMPTY_PAGES_GIVE_UP:
                        break
                    continue
                else:
                    empty_streak = 0

                total_api_items      += len(data)
                records: list[dict]   = []
                consec_existing       = 0
                stop_pages            = False

                for item in data:
                    rec = parse_item(item, cat)
                    if not rec:
                        continue

                    try:
                        ai = analyze_listing_with_ai(
                            rec.get("title", ""), rec.get("description", "")
                        )
                        if ai.get("is_accessory_only") or ai.get("is_broken_or_locked"):
                            continue
                    except Exception:
                        pass

                    if listing_url_exists(conn, rec["url"]):
                        consec_existing += 1
                        if consec_existing >= DELTA_CONSECUTIVE_IN_DB:
                            stop_pages = True
                            break
                    else:
                        consec_existing = 0

                    records.append(rec)

                new_in_page  = save_listings(conn, records)
                cat_new     += new_in_page
                total_new   += new_in_page

                status = f"+{new_in_page}" if new_in_page > 0 else "─"
                note   = " [delta: stop]" if stop_pages else ""
                print(
                    f"  {'✅' if new_in_page else '  '} "
                    f"{cat:<20} | p{page_num} | {len(records):>3} found | {status} new{note}"
                )

                _sleep(page_delay + random.uniform(-0.5, 0.5))

                if stop_pages:
                    break

            conn.close()

            if cat_new > 0:
                cats_with_new.append(f"{cat}(+{cat_new})")

        elapsed = time.time() - cycle_start
        ts      = time.strftime("%H:%M:%S")

        print(
            f"\n📊  [{ts}] VINTED cycle #{cycle}: "
            f"{total_api_items} items | +{total_new} new | {elapsed:.0f}s"
        )
        if cats_with_new:
            print(f"   ✅ New: {', '.join(cats_with_new)}")

        if _stop.is_set():
            break

        wait_left = max(0, CYCLE_PAUSE_SECONDS - elapsed)
        print(f"⏳  Waiting {wait_left:.0f}s … (CTRL+C stops instantly)\n")
        _sleep(wait_left)

    print("✅  VINTED Scraper stopped.")
    sys.exit(0)


if __name__ == "__main__":
    run()
