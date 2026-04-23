#!/usr/bin/env bash
# setup.sh — One-shot setup for Arbitrage Scraper v2
# Works on Debian/Ubuntu with externally-managed Python (PEP 668)
#
# Usage:
#   chmod +x setup.sh
#   ./setup.sh

set -e

VENV_DIR=".venv"
PYTHON=$(which python3)

echo ""
echo "╔══════════════════════════════════════════╗"
echo "║   Arbitrage Scraper v2 — Setup Script   ║"
echo "╚══════════════════════════════════════════╝"
echo ""

# ── 1. Create virtual environment ─────────────────────────────────────────────
if [ ! -d "$VENV_DIR" ]; then
    echo "📦 Creating virtual environment..."
    $PYTHON -m venv "$VENV_DIR"
    echo "   ✅ .venv created"
else
    echo "   ✅ .venv already exists — skipping creation"
fi

# Activate venv
source "$VENV_DIR/bin/activate"
echo "   ✅ Virtual environment activated"

# ── 2. Upgrade pip silently ────────────────────────────────────────────────────
echo ""
echo "⬆️  Upgrading pip..."
pip install --upgrade pip --quiet

# ── 3. Install Python dependencies ────────────────────────────────────────────
echo ""
echo "📥 Installing Python packages..."
pip install -r requirements.txt --quiet
echo "   ✅ Python packages installed"

# ── 4. Install Playwright Chromium browser ────────────────────────────────────
echo ""
echo "🌐 Installing Playwright Chromium browser..."
playwright install chromium
echo "   ✅ Chromium installed"

# ── 5. Run crawl4ai post-install setup (if needed) ───────────────────────────
echo ""
echo "🤖 Running crawl4ai setup..."
python -c "import crawl4ai; print('   ✅ crawl4ai ready')" 2>/dev/null || true

# ── 6. Check Ollama ───────────────────────────────────────────────────────────
echo ""
echo "🧠 Checking Ollama..."
if command -v ollama &>/dev/null; then
    if ollama list 2>/dev/null | grep -q "llama3.2:1b"; then
        echo "   ✅ llama3.2:1b already downloaded"
    else
        echo "   📥 Pulling llama3.2:1b (1.3 GB)..."
        ollama pull llama3.2:1b
        echo "   ✅ llama3.2:1b ready"
    fi
else
    echo "   ⚠️  Ollama not found. Install it from: https://ollama.com/download"
    echo "      Then run: ollama pull llama3.2:1b"
fi

# ── 7. Copy env example ───────────────────────────────────────────────────────
if [ ! -f ".env" ] && [ -f ".env.example" ]; then
    cp .env.example .env
    echo ""
    echo "📝 Created .env from .env.example (edit it to add Telegram tokens)"
fi

# ── 8. Done ───────────────────────────────────────────────────────────────────
echo ""
echo "╔══════════════════════════════════════════╗"
echo "║              ✅  Setup Done!             ║"
echo "╚══════════════════════════════════════════╝"
echo ""
echo "To start the dashboard, run:"
echo ""
echo "   source .venv/bin/activate"
echo "   streamlit run dashboard.py"
echo ""
echo "Or just use the run.sh shortcut:"
echo ""
echo "   ./run.sh"
echo ""
