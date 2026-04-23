#!/usr/bin/env bash
# run.sh — Launch the Arbitrage Scraper dashboard
#
# Usage:
#   ./run.sh              # launch dashboard (default)
#   ./run.sh scrape URL   # run scraper directly from terminal

set -e

VENV_DIR=".venv"

# Check venv exists
if [ ! -d "$VENV_DIR" ]; then
    echo "❌ Virtual environment not found. Run setup first:"
    echo ""
    echo "   chmod +x setup.sh && ./setup.sh"
    echo ""
    exit 1
fi

# Activate
source "$VENV_DIR/bin/activate"

if [ "$1" = "scrape" ]; then
    # Direct scraper mode: ./run.sh scrape https://www.emag.ro "gaming laptop"
    URL="${2:-}"
    GOAL="${3:-products}"
    DEPTH="${4:-7}"

    if [ -z "$URL" ]; then
        echo "Usage: ./run.sh scrape <URL> [goal] [depth]"
        echo "Example: ./run.sh scrape https://www.emag.ro 'gaming laptop' 7"
        exit 1
    fi

    echo "🕸️  Starting scraper..."
    echo "   URL:   $URL"
    echo "   Goal:  $GOAL"
    echo "   Depth: $DEPTH"
    echo ""
    python core/universal_scraper.py "$URL" --goal "$GOAL" --depth "$DEPTH"

else
    # Dashboard mode
    echo "🚀 Launching Arbitrage Scraper Dashboard..."
    echo "   Open your browser at: http://localhost:8501"
    echo "   Press Ctrl+C to stop."
    echo ""
    streamlit run dashboard.py \
        --server.port 8501 \
        --server.headless true \
        --browser.gatherUsageStats false
fi
