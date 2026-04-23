⚡ ArbitrageX Command Center
ArbitrageX is a universal, automated e-commerce web scraper and deal-detection engine. It allows you to scrape virtually any e-commerce website for products, calculate market averages, and detect profitable arbitrage opportunities in real-time.

All controlled from a heavily customized, Cyberpunk-style Sidebar Dashboard built purely in Python.

✨ Key Features
🌐 Universal Scraping Engine: Paste any URL to launch a scraper without hardcoded HTML classes.

📱 Sidebar-Driven UI: A modern, fixed-sidebar navigation system that mimics high-end SaaS products.

📊 Animated Analytics: Real-time system monitoring with emerald-neon metrics and interactive area charts for deal flow.

🧠 Local AI Fallback (Ollama): A 4-tier pipeline that uses local LLMs to extract data if traditional DOM scraping fails.

🤖 Resell Brain: Automated deal analysis comparing listings against market data to assign "Deal Scores".

🚀 Multi-Process Architecture: Launch and monitor multiple scraper loops simultaneously with live log output.

🛡️ Stealth & Stability: Support for per-domain proxy overrides and PyArrow-optimized data handling to prevent crashes.

🏗️ The 4-Tier Extraction Pipeline
Scraping sites frequently change their layouts. ArbitrageX survives updates by cascading through four extraction methods:

Tier 0 (SSR State): Intercepts Next.js/React embedded JSON states.

Tier 1 (Network Cache): Catches raw JSON API responses during page loads.

Tier 2 (API Probing): Probes common backend API patterns.

Tier 3 (LLM Fallback): Renders the page as Markdown for local AI extraction.

🚀 Quick Start
1. Prerequisites
Python 3.10+

Ollama (Required for AI extraction and Resell Brain)

2. Installation
Bash
git clone https://github.com/YOUR_USERNAME/ArbitrageX.git
cd ArbitrageX

# Create virtual environment
python3 -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate

# Install dependencies
pip install -r requirements.txt
playwright install chromium
3. Setup AI Models
Pull the required model locally to avoid API costs:

Bash
ollama pull llama3.2:1b
4. Launch the Command Center
Bash
streamlit run dashboard.py
🛠️ Project Structure
Plaintext
ArbitrageX/
├── dashboard.py          # Main UI / Sidebar Navigation
├── core/
│   ├── universal_scraper.py  # 4-Tier extraction engine
│   ├── shared.py             # DB helpers & defect detection
│   ├── resell_brain.py       # Deal scoring engine
│   └── live_pricer.py        # Market comparison module
└── data/
    ├── sites.json            # Pre-configured site templates
    └── arbitrage_data.db     # SQLite database (Mixed-type compatible)
⚙️ Adding Custom Sites
Register sites via the Settings tab in the UI or modify data/sites.json:

JSON
{
  "example.com": {
    "name": "Example Shop",
    "currency": "RON",
    "price_regex": "lei|\\d+[.,]\\d{2}",
    "search_templates": ["https://www.example.com/search?q={query}"],
    "cookie_terms": ["accept", "agree", "allow"]
  }
}
⚠️ Disclaimer
This tool is built for educational purposes. Web scraping may violate site Terms of Service. Ensure you respect robots.txt, utilize appropriate delays, and adhere to local laws. The creator is not responsible for misuse or account bans.
# ArbitrageX
