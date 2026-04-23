"""
scraper_olx.py — OLX Arbitrage Scraper v3.1
============================================
Scrapes OLX.ro's internal JSON API for second-hand electronics listings
and stores new entries in a shared SQLite database for later analysis.

Key features:
  - Instant CTRL+C shutdown via threading.Event (no blocked sleeps)
  - Full header rotation (Accept, Referer, Sec-Fetch, randomised UA)
  - Adaptive rate limiting: stops a category after N consecutive empty pages
  - SQLite WAL mode for faster concurrent writes from multiple scrapers
  - URL canonicalisation: strips tracking params before inserting
  - Price normalisation: any float / comma format → plain integer string
  - Delta-stop: skips pages once we hit already-seen listings in a row
  - Graceful shutdown: no dangling open transactions

Dependencies:
    pip install requests
"""

import requests
from stealth_requests import StealthSession  # stealth HTTP session
import sqlite3
import time
import random
import signal
import sys
import threading
import re
from pathlib import Path
from urllib.parse import urlparse, parse_qs, urlencode, urlunparse

# ── LOCATE PROJECT ROOT & SHARED MODULE ──────────────────────────────────────
# scrapers/ lives one level below the project root; add the root so that
# "from core.shared import ..." resolves correctly.
_SCRIPT_DIR  = Path(__file__).resolve().parent          # …/scrapers/
_PROJECT_ROOT = _SCRIPT_DIR.parent                       # …/arbitrage_scraper/
for _p in (str(_PROJECT_ROOT), str(_SCRIPT_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from core.shared import (        # noqa: E402
    OLX_WWW,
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
CYCLE_PAUSE_SECONDS  = 60
PAGES_TO_SCRAPE      = 5
MAX_RETRIES          = 4
RETRY_BACKOFF        = 2.5
EMPTY_PAGES_GIVE_UP  = 2

# ── USER-AGENT POOL ───────────────────────────────────────────────────────────
USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/123.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) Gecko/20100101 Firefox/125.0",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_5) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.4 Safari/605.1.15",
]

# ── SEARCH CATEGORIES ─────────────────────────────────────────────────────────
CATEGORIES: dict[str, str] = {
    "GPU":            f"{OLX_WWW}/api/v1/offers/?offset=0&limit=50&query=rtx+4090+4080+4070",
    "CPU":            f"{OLX_WWW}/api/v1/offers/?offset=0&limit=50&query=ryzen+7+7800x3d+i9+14900k",
    "MOTHERBOARDS":   f"{OLX_WWW}/api/v1/offers/?offset=0&limit=40&query=placa+baza+z790+x670e+b650",
    "RAM_MEMORY":     f"{OLX_WWW}/api/v1/offers/?offset=0&limit=40&query=ddr5+64gb+32gb",
    "STORAGE_SSD":    f"{OLX_WWW}/api/v1/offers/?offset=0&limit=40&query=ssd+2tb+990+pro+sn850",
    "POWER_SUPPLY":   f"{OLX_WWW}/api/v1/offers/?offset=0&limit=40&query=sursa+corsair+rm+seasonic",
    "PLAYSTATION":    f"{OLX_WWW}/api/v1/offers/?offset=0&limit=50&query=ps5+slim+pro",
    "XBOX_SERIES_X":  f"{OLX_WWW}/api/v1/offers/?offset=0&limit=40&query=xbox+series+x",
    "NINTENDO_SWITCH":f"{OLX_WWW}/api/v1/offers/?offset=0&limit=40&query=nintendo+switch+oled",
    "STEAM_DECK":     f"{OLX_WWW}/api/v1/offers/?offset=0&limit=40&query=steam+deck+oled",
    "DUALSENSE":      f"{OLX_WWW}/api/v1/offers/?offset=0&limit=40&query=dualsense+edge",
    "IPHONE":         f"{OLX_WWW}/api/v1/offers/?offset=0&limit=50&query=iphone+15+16+pro+max",
    "SAMSUNG_ULTRA":  f"{OLX_WWW}/api/v1/offers/?offset=0&limit=40&query=samsung+s24+s23+ultra",
    "GOOGLE_PIXEL":   f"{OLX_WWW}/api/v1/offers/?offset=0&limit=40&query=pixel+8+9+pro",
    "APPLE_WATCH":    f"{OLX_WWW}/api/v1/offers/?offset=0&limit=40&query=apple+watch+ultra+2",
    "AIRPODS_PRO":    f"{OLX_WWW}/api/v1/offers/?offset=0&limit=40&query=airpods+pro+2+max",
    "SONY_AUDIO":     f"{OLX_WWW}/api/v1/offers/?offset=0&limit=40&query=sony+wh+1000xm5",
    "IPAD_PRO":       f"{OLX_WWW}/api/v1/offers/?offset=0&limit=40&query=ipad+pro+m2+m4",
    "DJI_DRONE":      f"{OLX_WWW}/api/v1/offers/?offset=0&limit=40&query=dji+mini+4+pro+air+3",
    "LAPTOP_GAMING":  f"{OLX_WWW}/api/v1/offers/?offset=0&limit=40&query=laptop+rtx+4070+4080+rog",
}

# ── GRACEFUL SHUTDOWN ─────────────────────────────────────────────────────────
_stop = threading.Event()


def _handle_sigint(sig, frame):
    print("\n🛑  Stopping safely …")
    _stop.set()


signal.signal(signal.SIGINT, _handle_sigint)


def _sleep(seconds: float) -> None:
    """Interruptible sleep: returns early when CTRL+C is pressed."""
    _stop.wait(timeout=seconds)


# ── CONFIG LOADER ─────────────────────────────────────────────────────────────

def _load_config() -> dict:
    settings = SettingsManager(DB_FILE)
    try:
        return {
            "page_delay":         settings.get_page_delay(),
            "keywords":           settings.get_keywords_for_platform("olx"),
            "enabled_categories": settings.get_enabled_categories("olx"),
        }
    finally:
        settings.close()


# ── UTILITY FUNCTIONS ─────────────────────────────────────────────────────────

def canonical_url(url: str) -> str:
    try:
        parsed = urlparse(url)
        clean_params = {
            k: v
            for k, v in parse_qs(parsed.query).items()
            if not k.startswith(("utm_", "ref", "source", "campaign"))
        }
        return urlunparse(parsed._replace(query=urlencode(clean_params, doseq=True)))
    except Exception:
        return url


def normalize_price(raw) -> str:
    """
    Accept int, float, or string price and return a plain integer string.
    Handles Romanian format (1.500,00) and international (1,500.00).
    """
    try:
        if raw is None or raw == "":
            return ""
        s = str(raw).strip()
        # Strip currency labels
        s = re.sub(r"[^\d.,]", "", s)
        # Detect format: if there's a comma followed by exactly 2 digits at end → decimal comma
        if re.search(r",\d{2}$", s):
            s = s.replace(".", "").replace(",", ".")
        else:
            # Treat dots as thousands separators
            s = s.replace(".", "").replace(",", "")
        value = int(float(s))
        return str(value) if value > 0 else ""
    except Exception:
        return ""


def clean_description(raw) -> str:
    if not raw:
        return ""
    text = re.sub(r"<[^>]+>", " ", str(raw))
    return re.sub(r"\s+", " ", text).strip()[:2000]


def build_headers(referer: str | None = None) -> dict:
    ref = referer if referer is not None else f"{OLX_WWW}/"
    return {
        "User-Agent":      random.choice(USER_AGENTS),
        "Accept":          "application/json",
        "Accept-Language": "ro-RO,ro;q=0.9,en-US;q=0.7,en;q=0.5",
        "Accept-Encoding": "gzip, deflate, br",
        "Referer":         ref,
        "Origin":          OLX_WWW,
        "DNT":             "1",
        "Connection":      "keep-alive",
        "Sec-Fetch-Dest":  "empty",
        "Sec-Fetch-Mode":  "cors",
        "Sec-Fetch-Site":  "same-origin",
    }


# ── HTTP FETCH WITH RETRY ─────────────────────────────────────────────────────

def fetch_page(session: StealthSession, url: str) -> list:
    """
    Fetch one page of OLX API results.

    StealthSession (curl_cffi) impersonates Chrome 136 TLS fingerprint:
      - JA3/JA4 hash matches a real Chrome install
      - HTTP/2 with correct ALPN, cipher ordering, and extension list
      - Auto Referer header from previous request
      - Built-in retry on 429/503/Cloudflare 5xx (via retry= param)
    """
    for attempt in range(1, MAX_RETRIES + 1):
        if _stop.is_set():
            return []

        try:
            response = session.get(
                url,
                timeout=15,
                retry=1,
                headers={
                    "Accept":          "application/json",
                    "Accept-Language": "ro-RO,ro;q=0.9,en-US;q=0.7,en;q=0.5",
                    "Origin":          OLX_WWW,
                    "Sec-Fetch-Dest":  "empty",
                    "Sec-Fetch-Mode":  "cors",
                    "Sec-Fetch-Site":  "same-origin",
                },
            )

            if response.status_code == 429:
                wait = RETRY_BACKOFF * (2 ** attempt)
                print(f"  ⏳ Rate-limited (429). Waiting {wait:.0f}s …")
                _sleep(wait)
                continue

            if response.status_code == 403:
                print(f"  ⚠️  403 Forbidden on attempt {attempt}")
                _sleep(RETRY_BACKOFF * attempt)
                continue

            if response.status_code != 200:
                print(f"  ⚠️  HTTP {response.status_code} for {url[:80]}")
                return []

            return response.json().get("data", [])

        except Exception as exc:
            print(f"  ❌ Fetch error (attempt {attempt}): {exc}")
            _sleep(RETRY_BACKOFF)

    return []

def run() -> None:
    init_db_file(DB_FILE, DATA_DIR)
    config = _load_config()

    print(
        f"🚀 OLX SCRAPER v3.1 — {PAGES_TO_SCRAPE} pages/category, "
        f"{len(CATEGORIES)} categories | DB: {DB_FILE}\n"
        f"   Page delay: {config['page_delay']}s"
    )

    session = StealthSession()  # replaces requests.Session() — stealth UA, auto-retry on 429/503
    cycle   = 0

    while not _stop.is_set():
        cycle += 1
        cycle_start      = time.time()
        total_api_items  = 0
        total_new        = 0
        cats_with_new: list[str] = []

        config     = _load_config()
        page_delay = config["page_delay"]

        print(f"🔄  [{time.strftime('%H:%M:%S')}]  OLX Cycle #{cycle} …")

        for cat, base_url in CATEGORIES.items():
            if _stop.is_set():
                break

            conn = sqlite3.connect(DB_FILE)
            conn.execute("PRAGMA journal_mode=WAL")
            ensure_listings_schema(conn)

            limit        = 50 if "limit=50" in base_url else 40
            cat_new      = 0
            empty_streak = 0

            for page in range(PAGES_TO_SCRAPE):
                if _stop.is_set():
                    break

                offset = page * limit
                url    = base_url.replace("offset=0", f"offset={offset}")
                data   = fetch_page(session, url)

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
                stop_category_pages   = False

                for item in data:
                    raw_price = None
                    for param in item.get("params", []):
                        if param.get("key") == "price":
                            raw_price = param.get("value", {}).get("value")
                            break

                    if raw_price is None:
                        continue

                    price_str = normalize_price(raw_price)
                    if not price_str:
                        continue

                    raw_url = item.get("url", "")
                    if not raw_url:
                        continue

                    title       = (item.get("title") or "")[:200]
                    description = clean_description(item.get("description"))

                    rec = {
                        "url":         canonical_url(raw_url),
                        "title":       title,
                        "price":       price_str,
                        "category":    cat,
                        "platform":    "OLX",
                        "timestamp":   time.time(),
                        "scraped_at":  time.strftime("%Y-%m-%d %H:%M:%S"),
                        "description": description,
                    }

                    try:
                        ai = analyze_listing_with_ai(title, description)
                        if ai.get("is_accessory_only") or ai.get("is_broken_or_locked"):
                            continue
                    except Exception:
                        pass

                    if listing_url_exists(conn, rec["url"]):
                        consec_existing += 1
                        if consec_existing >= DELTA_CONSECUTIVE_IN_DB:
                            stop_category_pages = True
                            break
                    else:
                        consec_existing = 0

                    records.append(rec)

                new_in_page  = save_listings(conn, records)
                cat_new     += new_in_page
                total_new   += new_in_page

                status     = f"+{new_in_page}" if new_in_page > 0 else "─"
                delta_note = " [delta: stop]" if stop_category_pages else ""
                print(
                    f"  {'✅' if new_in_page else '  '} "
                    f"{cat:<16} | p{page + 1} | {len(records):>3} found | {status} new{delta_note}"
                )

                _sleep(page_delay + random.uniform(-0.5, 0.5))

                if stop_category_pages:
                    break

            conn.close()

            if cat_new > 0:
                cats_with_new.append(f"{cat}(+{cat_new})")

        elapsed = time.time() - cycle_start
        ts      = time.strftime("%H:%M:%S")

        print(
            f"\n📊  [{ts}] OLX cycle #{cycle}: "
            f"{total_api_items} API items | +{total_new} new | {elapsed:.0f}s"
        )
        if cats_with_new:
            print(f"   ✅ New: {', '.join(cats_with_new)}")

        if _stop.is_set():
            break

        wait_left = max(0, CYCLE_PAUSE_SECONDS - elapsed)
        print(f"⏳  Waiting {wait_left:.0f}s … (CTRL+C stops instantly)\n")
        _sleep(wait_left)

    print("✅  OLX Scraper stopped.")
    sys.exit(0)


if __name__ == "__main__":
    run()
