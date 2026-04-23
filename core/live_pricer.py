"""
live_pricer.py — Live Market Price Fetcher
==========================================
Uses the bundled stealth_requests (curl_cffi Chrome-136 impersonation)
to fetch real-time prices from Compari.ro without bot detection.

Key upgrade over bare requests:
  - curl_cffi sends the EXACT TLS fingerprint of Chrome 136 (JA3/JA4 match)
  - Cloudflare and anti-bot checks pass as if a real browser is making the call
  - Auto Referer tracking between calls
  - Built-in retry on 429 / 503 / Cloudflare 5xx errors
"""

import re
import sys
import urllib.parse
from pathlib import Path

# ── Ensure project root is on sys.path so stealth_requests can be found ───────
_CORE_DIR     = Path(__file__).resolve().parent   # …/core/
_PROJECT_ROOT = _CORE_DIR.parent                   # …/arbitrage_scraper_v3/
for _p in (str(_PROJECT_ROOT), str(_CORE_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

# ── Bundled stealth_requests (curl_cffi Chrome-136 impersonation) ─────────────
from stealth_requests import StealthSession
from bs4 import BeautifulSoup


def get_live_new_price(clean_model_name: str) -> float | None:
    """
    Searches Compari.ro and returns the lowest listed price (RON).

    Uses StealthSession so the request looks identical to Chrome 136:
      • TLS fingerprint (JA3/JA4) matches a real Chrome install
      • HTTP/2 with correct ALPN negotiation
      • Proper cipher-suite ordering
      • Auto Referer header set from the previous request
    No manual User-Agent or header spoofing needed.
    """
    query = urllib.parse.quote(clean_model_name)
    url   = f"https://www.compari.ro/CategorySearch.php?st={query}"

    try:
        with StealthSession() as session:
            # retry=2 → StealthSession retries automatically on 429/503/Cloudflare errors
            response = session.get(url, timeout=10, retry=2)

        if response.status_code != 200:
            return None

        # resp.soup() is a StealthResponse feature — returns a BeautifulSoup object
        soup = response.soup()

        price_element = soup.select_one(".price")
        if not price_element:
            return None

        price_text  = price_element.get_text()
        clean_price = re.sub(r"[^\d.,]", "", price_text).strip()

        # Romanian format: "4.500,00" → 4500.00
        if "," in clean_price and "." in clean_price:
            clean_price = clean_price.replace(".", "").replace(",", ".")
        elif "," in clean_price:
            clean_price = clean_price.replace(",", ".")

        clean_price = clean_price.strip(".")
        if not clean_price:
            return None

        return float(clean_price)

    except Exception as e:
        print(f"  ⚠️ Live pricer error for '{clean_model_name}': {e}")
        return None


# ── Quick test ────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    test_model = "iPhone 15 Pro 128GB"
    print(f"Searching internet for: {test_model}")
    price = get_live_new_price(test_model)
    if price:
        print(f"✅ Lowest New Price Found: {price} RON")
        print(f"📉 Estimated Resale Value (-30%): {price * 0.70:.2f} RON")
    else:
        print("❌ Could not find price.")
