"""
scraper_flip.py — Flip.ro Arbitrage Scraper v3.1
=================================================
Scrapes Flip.ro (a Romanian refurbished electronics marketplace) for
listings and stores new entries in the shared SQLite database.

Fixes vs v3.0:
  - Added missing `import os` (was causing NameError on startup)
  - Replaced broken os.path-based DB_PATH with Path-based DATA_DIR/DB_FILE
    consistent with all other scrapers
  - Fixed sys.path so `from core.shared import` resolves from project root
  - Added missing `settings.close()` in load_config()

Dependencies:
    pip install requests fake-useragent
    pip install undetected-chromedriver  # optional — used as 403 fallback
"""

from __future__ import annotations
from stealth_requests import StealthSession   # curl_cffi Chrome-136 TLS impersonation

import json
import os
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

# ── User-Agent library (optional) ────────────────────────────────────────────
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
    FLIP_WWW,
    FLIP_MAGAZIN_URL,
    init_db_file,
    ensure_listings_schema,
    listing_url_exists,
    save_listings,
    SettingsManager,
    DELTA_CONSECUTIVE_IN_DB,
)

# ── PATHS ─────────────────────────────────────────────────────────────────────
DATA_DIR = _PROJECT_ROOT / "data"
DB_FILE  = DATA_DIR / "arbitrage_data.db"

# ── SCRAPER TUNING ────────────────────────────────────────────────────────────
CYCLE_PAUSE_SECONDS = 90
MAX_RETRIES         = 4
RETRY_BACKOFF       = 3.0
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

LANGUAGES = [
    "ro-RO,ro;q=0.9,en-US;q=0.8,en;q=0.7",
    "en-US,en;q=0.9,ro;q=0.8",
    "ro,en;q=0.9",
]

# ── SEARCH CATEGORIES ─────────────────────────────────────────────────────────
CATEGORIES: dict[str, str] = {
    "GPU":             "nvidia rtx",
    "CPU":             "ryzen 7800x3d",
    "MOTHERBOARD":     "placa baza z790",
    "RAM_DDR5":        "ddr5 32gb",
    "RAM_DDR4":        "ddr4 32gb",
    "SSD_NVME":        "ssd nvme 2tb",
    "PC_GAMING":       "pc gaming",
    "LAPTOP_GAMING":   "laptop gaming",
    "LAPTOP_PRO":      "macbook pro m3",
    "PLAYSTATION_5":   "ps5 slim",
    "XBOX_SERIES":     "xbox series x",
    "NINTENDO_SWITCH": "nintendo switch oled",
    "STEAM_DECK":      "steam deck oled",
    "IPHONE":          "iphone 15 pro",
    "SAMSUNG_ULTRA":   "samsung s24 ultra",
    "GOOGLE_PIXEL":    "google pixel 9",
    "MACBOOK_AIR":     "macbook air m3",
    "APPLE_WATCH":     "apple watch ultra",
    "AIRPODS":         "airpods pro",
    "IPAD_PRO":        "ipad pro m4",
    "MONITOR_4K":      "monitor 4k 144hz",
    "SONY_HEADPHONES": "sony wh-1000xm5",
    "CAMERA_MIRRORLESS":"sony a7",
    "DJI_DRONE":       "dji mini 4",
    "POWER_SUPPLY":    "sursa corsair rm850",
    "CPU_COOLER":      "cooler aio corsair",
    "VR_HEADSET":      "meta quest 3",
    "SMARTWATCH":      "garmin fenix",
    "TABLET_ANDROID":  "samsung tab s9",
    "GAMING_CHAIR":    "scaun gaming",
}

# ── FILTER KEYWORDS ───────────────────────────────────────────────────────────
NEGATIVE_KEYWORDS = [
    "husa", "folie", "sticla", "cablu", "incarcator", "piese", "cutie",
    "carcasa", "protectie", "silicon", "adaptor", "geam", "toc", "cabluri",
    "incarcatoare", "folii", "geamuri", "husi", "carcase", "siliconi",
    "adapter", "dock", "stand", "base", "charger", "cable", "case", "cover",
]

MIN_PRICE_THRESHOLD: dict[str, int] = {
    "IPHONE":          150,
    "SAMSUNG_ULTRA":   150,
    "GOOGLE_PIXEL":    150,
    "MACBOOK_AIR":     300,
    "MACBOOK_PRO":     500,
    "LAPTOP_GAMING":   400,
    "LAPTOP_PRO":      400,
    "PLAYSTATION_5":   300,
    "XBOX_SERIES":     300,
    "NINTENDO_SWITCH": 200,
    "IPAD_PRO":        300,
    "IPAD":            200,
    "AIRPODS":         50,
    "APPLE_WATCH":     100,
    "GPU":             200,
    "CPU":             100,
}

MODEL_DENSITY_PATTERN = re.compile(
    r"(iphone\s*(?:11|12|13|14|15|16)\s*(?:pro|pro max|max|plus)?)\s*/\s*"
    r"(?:iphone\s*)?(11|12|13|14|15|16)\s*(?:pro|pro max|max|plus)?",
    re.IGNORECASE,
)

# ── GRACEFUL SHUTDOWN ─────────────────────────────────────────────────────────
_stop       = threading.Event()
_use_uc     = False
_uc_driver  = None


def _handle_sigint(sig, frame):
    print("\n🛑  Stopping safely …")
    _stop.set()


signal.signal(signal.SIGINT, _handle_sigint)


def _sleep(seconds: float) -> None:
    _stop.wait(timeout=seconds)


# ── UTILITY FUNCTIONS ─────────────────────────────────────────────────────────

def _init_db() -> None:
    init_db_file(DB_FILE, DATA_DIR)


def validate_url(url: str) -> bool:
    try:
        parsed = urlparse(url)
        return parsed.scheme in ("http", "https") and bool(parsed.netloc)
    except Exception:
        return False


def build_flip_url(search_term: str) -> str:
    term = quote(search_term.replace(" ", "+"), safe="+")
    return f"{FLIP_MAGAZIN_URL}?search={term}"


def build_headers() -> dict:
    return {
        "User-Agent":               get_random_ua(),
        "Accept":                   "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8",
        "Accept-Language":          random.choice(LANGUAGES),
        "Accept-Encoding":          "gzip, deflate, br",
        "Referer":                  FLIP_WWW,
        "DNT":                      "1",
        "Connection":               "keep-alive",
        "Upgrade-Insecure-Requests":"1",
        "Sec-Fetch-Dest":           "document",
        "Sec-Fetch-Mode":           "navigate",
        "Sec-Fetch-Site":           "same-origin",
        "Sec-Fetch-User":           "?1",
        "Cache-Control":            "max-age=0",
        "sec-ch-ua":                '"Chromium";v="124", "Google Chrome";v="124", "Not-A.Brand";v="99"',
        "sec-ch-ua-mobile":         "?0",
        "sec-ch-ua-platform":       '"Windows"',
    }


def human_delay() -> None:
    _sleep(random.uniform(HUMAN_DELAY_MIN, HUMAN_DELAY_MAX))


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
        if raw is None or raw == "":
            return ""
        if isinstance(raw, bool):
            return ""
        if isinstance(raw, (int, float)):
            value = int(round(float(raw)))
            return str(value) if value > 0 else ""
        s = str(raw).replace("lei", "").strip().replace(" ", "")
        # Romanian decimal comma: "1.500,00" → strip dots, replace comma with dot
        if "," in s:
            s = s.replace(".", "").replace(",", ".")
        else:
            # Dot as thousands separator only if not a decimal (e.g. 1.500 not 1.5)
            parts = s.split(".")
            if not (len(parts) > 1 and len(parts[-1]) <= 2):
                s = s.replace(".", "")
        value = int(round(float(s)))
        return str(value) if value > 0 else ""
    except Exception:
        return ""


# ── PRODUCT FILTERS ───────────────────────────────────────────────────────────

def has_negative_keyword(title: str) -> tuple[bool, str]:
    title_lower = title.lower()
    for kw in NEGATIVE_KEYWORDS:
        if kw in title_lower:
            return True, kw
    return False, ""


def check_min_price(title: str, price: int, category: str) -> tuple[bool, str]:
    min_price = MIN_PRICE_THRESHOLD.get(category.upper(), 100)
    if price < min_price:
        return True, f"price {price} < min {min_price}"
    return False, ""


def check_model_density(title: str) -> tuple[bool, str]:
    title_lower   = title.lower()
    iphone_models = re.findall(r"iphone\s*(11|12|13|14|15|16)", title_lower)
    if len(iphone_models) >= 3:
        return True, f"too many models: {iphone_models}"
    if MODEL_DENSITY_PATTERN.search(title):
        return True, "multiple iPhone model pattern detected"
    return False, ""


def filter_product(title: str, price: int, category: str) -> tuple[bool, str]:
    should_skip, reason = has_negative_keyword(title)
    if should_skip:
        return True, f"negative keyword: {reason}"
    should_skip, reason = check_min_price(title, price, category)
    if should_skip:
        return True, reason
    should_skip, reason = check_model_density(title)
    if should_skip:
        return True, reason
    return False, ""


# ── HTML / JSON PARSING ───────────────────────────────────────────────────────

def extract_products_from_html(html: str) -> list[dict]:
    products: list[dict] = []

    next_data_match = re.search(
        r'<script id="__NEXT_DATA__" type="application/json">(.+?)</script>',
        html,
        re.DOTALL,
    )
    if next_data_match:
        try:
            payload = json.loads(next_data_match.group(1))
            queries = (
                payload.get("props", {})
                       .get("pageProps", {})
                       .get("dehydratedState", {})
                       .get("queries", [])
            )
            for query in queries:
                state = query.get("state") or {}
                if state.get("status") != "success":
                    continue
                data  = state.get("data") or {}
                inner = data.get("data")
                if isinstance(inner, dict):
                    page_products = inner.get("productsPage")
                    if isinstance(page_products, list) and len(page_products) > len(products):
                        products = page_products
        except (json.JSONDecodeError, KeyError):
            pass

    if not products:
        jsonld_pattern = (
            r'<script[^>]*type=["\']application/ld\+json["\'][^>]*>(.*?)</script>'
        )
        matches = re.findall(jsonld_pattern, html, re.DOTALL)
        for match in matches:
            try:
                data = json.loads(match)
                if isinstance(data, dict) and data.get("@type") == "ItemList":
                    for item in data.get("itemListElement", []):
                        if isinstance(item, dict):
                            products.append({
                                "name":    item.get("name", ""),
                                "pdpUrl":  item.get("url", ""),
                                "price":   (item.get("offers", {}) or {}).get("price")
                                           if isinstance(item.get("offers"), dict)
                                           else None,
                            })
            except (json.JSONDecodeError, KeyError, TypeError):
                continue

    return products


def parse_item(item: dict, cat: str) -> dict | None:
    naming = item.get("naming") if isinstance(item.get("naming"), dict) else {}
    title  = (
        naming.get("shortTitleWithBrand")
        or naming.get("title")
        or item.get("name")
        or ""
    )[:200]

    raw_price = (
        item.get("price")
        or item.get("price_ron")
        or item.get("sale_price")
        or item.get("current_price")
    )
    price_str = normalize_price(raw_price)
    if not price_str:
        return None

    price_int = int(price_str)

    should_skip, reason = filter_product(title, price_int, cat)
    if should_skip:
        return None

    url = (item.get("pdpUrl") or "").strip()
    if not url:
        slug = item.get("slug") or item.get("url") or item.get("link") or ""
        if slug:
            url = slug if slug.startswith("http") else f"{FLIP_WWW}/produs/{slug}"
    if not url:
        return None

    desc = ""
    if isinstance(naming.get("configSummary"), str):
        desc = naming["configSummary"][:2000]

    return {
        "url":        canonical_url(url),
        "title":      title,
        "price":      price_str,
        "category":   cat,
        "platform":   "FLIP",
        "timestamp":  time.time(),
        "scraped_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "description": desc,
    }


# ── UNDETECTED CHROMEDRIVER FALLBACK ─────────────────────────────────────────

def _try_undetected_chromedriver(url: str) -> str | None:
    global _use_uc, _uc_driver

    if not _use_uc:
        try:
            import undetected_chromedriver as uc  # type: ignore
            _use_uc = True
            print("  🤖 Using undetected-chromedriver (403 fallback)")
        except ImportError:
            print("  ⚠️  undetected-chromedriver not installed — skipping.")
            return None

    try:
        if _uc_driver is None:
            import undetected_chromedriver as uc  # type: ignore
            options = uc.ChromeOptions()
            options.add_argument("--headless")
            options.add_argument("--no-sandbox")
            options.add_argument("--disable-dev-shm-usage")
            options.add_argument("--disable-gpu")
            options.add_argument(f"--user-agent={get_random_ua()}")
            _uc_driver = uc.Chrome(options=options, version_main=123)

        _uc_driver.get(url)
        time.sleep(3)
        return _uc_driver.page_source

    except Exception as exc:
        print(f"  ❌ UC error: {exc}")
        return None


# ── HTTP FETCH ────────────────────────────────────────────────────────────────

def fetch_magazin_products(session: StealthSession, search_term: str) -> list[dict]:
    """
    Fetch Flip.ro product listing using StealthSession.

    curl_cffi impersonates Chrome 136 TLS fingerprint so Flip's
    Cloudflare protection sees a genuine browser connection.
    The session auto-tracks Referer between calls and retries on
    429 / 503 / Cloudflare 52x errors.
    """
    term = (search_term or "").strip()

    if not validate_url(FLIP_MAGAZIN_URL):
        print(f"  ⚠️  Invalid URL: {FLIP_MAGAZIN_URL}")
        return []

    for attempt in range(1, MAX_RETRIES + 1):
        if _stop.is_set():
            return []

        url = build_flip_url(term)

        try:
            # Minimal headers — StealthSession handles UA, TLS fingerprint, Referer
            response = session.get(
                url,
                timeout=30,
                retry=1,
                headers={
                    "Accept":                    "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
                    "Accept-Language":           random.choice(LANGUAGES),
                    "DNT":                       "1",
                    "Upgrade-Insecure-Requests": "1",
                    "Sec-Fetch-Dest":            "document",
                    "Sec-Fetch-Mode":            "navigate",
                    "Sec-Fetch-Site":            "same-origin",
                    "Sec-Fetch-User":            "?1",
                    "Cache-Control":             "max-age=0",
                },
            )

            if response.status_code == 429:
                wait = RETRY_BACKOFF * (2 ** attempt)
                print(f"  ⏳ Rate-limited (429). Waiting {wait:.0f}s …")
                _sleep(wait)
                continue

            if response.status_code == 403:
                print("  ⚠️  403 Forbidden — trying undetected-chromedriver …")
                html = _try_undetected_chromedriver(url)
                if html:
                    return extract_products_from_html(html)
                _sleep(RETRY_BACKOFF * attempt)
                continue

            if response.status_code != 200:
                print(f"  ⚠️  HTTP {response.status_code}")
                return []

            # StealthResponse.text works identically to requests.Response.text
            return extract_products_from_html(response.text)

        except Exception as exc:
            print(f"  ❌ Error: {exc}")
            _sleep(RETRY_BACKOFF)

    return []

def load_config() -> dict:
    settings = SettingsManager(DB_FILE)
    try:
        return {
            "keywords":     settings.get_keywords_for_platform("flip"),
            "enabled_cats": settings.get_enabled_categories("flip"),
            "interval":     settings.get_scraping_interval() * 60,
            "page_delay":   settings.get_page_delay(),
        }
    finally:
        settings.close()


# ── MAIN SCRAPING LOOP ────────────────────────────────────────────────────────

def run() -> None:
    _init_db()

    config     = load_config()
    categories = {
        k: v
        for k, v in CATEGORIES.items()
        if not config["enabled_cats"] or k in config["enabled_cats"]
    }
    page_delay = config.get("page_delay", 2.0)

    print(
        f"🚀 FLIP SCRAPER v3.1\n"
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

        print(f"🔄  [{time.strftime('%H:%M:%S')}]  FLIP Cycle #{cycle} …")

        conn = sqlite3.connect(DB_FILE)
        conn.execute("PRAGMA journal_mode=WAL")
        ensure_listings_schema(conn)

        for cat, search_term in categories.items():
            if _stop.is_set():
                break

            data = fetch_magazin_products(session, search_term)

            if not data:
                print(f"  [-] {cat:<20} | 0 products")
                human_delay()
                continue

            total_items    += len(data)
            records: list[dict] = []
            filtered_count  = 0
            consec_existing = 0

            for item in data:
                rec = parse_item(item, cat)
                if not rec:
                    filtered_count += 1
                    continue

                if listing_url_exists(conn, rec["url"]):
                    consec_existing += 1
                    if consec_existing >= DELTA_CONSECUTIVE_IN_DB:
                        break
                else:
                    consec_existing = 0

                records.append(rec)

            new_count  = save_listings(conn, records)
            total_new += new_count

            status       = f"+{new_count}" if new_count > 0 else "─"
            delta_note   = " [delta]" if consec_existing >= DELTA_CONSECUTIVE_IN_DB else ""
            filter_note  = f" [-{filtered_count}]" if filtered_count > 0 else ""
            print(
                f"  {'✅' if new_count else ' '} {cat:<20} | "
                f"{len(records):>3} | {status}{delta_note}{filter_note}"
            )

            if new_count > 0:
                cats_with_new.append(f"{cat}(+{new_count})")

            human_delay()

        conn.close()

        elapsed = time.time() - cycle_start
        ts      = time.strftime("%H:%M:%S")

        print(
            f"\n📊  [{ts}] FLIP cycle #{cycle}: "
            f"{total_items} items | +{total_new} new | {elapsed:.0f}s"
        )
        if cats_with_new:
            print(f"   ✅ New: {', '.join(cats_with_new)}")

        if _stop.is_set():
            break

        wait_left = max(0, CYCLE_PAUSE_SECONDS - elapsed)
        print(f"⏳  Waiting {wait_left:.0f}s …\n")
        _sleep(wait_left)

    if _uc_driver:
        try:
            _uc_driver.quit()
        except Exception:
            pass

    print("✅  FLIP Scraper stopped.")
    sys.exit(0)


if __name__ == "__main__":
    run()
