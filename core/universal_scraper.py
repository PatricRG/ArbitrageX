from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
import sqlite3
import pandas as pd
import subprocess
import os
import signal
from pathlib import Path

app = FastAPI()

# Enable CORS for Next.js
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

DB_PATH = Path("data/arbitrage_data.db")
processes = {"scraper": None, "brain": None}

@app.get("/api/deals")
def get_deals():
    if not DB_PATH.exists(): return []
    conn = sqlite3.connect(DB_PATH)
    
    try:
        # Safely select all columns so it doesn't crash if one is missing
        df = pd.read_sql_query("SELECT * FROM listings WHERE is_deal=1 ORDER BY scraped_at DESC LIMIT 50", conn)
    except Exception as e:
        conn.close()
        return []
        
    conn.close()
    
    if df.empty:
        return []

    # Map the columns to what the React frontend expects using safe .get()
    df['productName'] = df.get('title', 'Unknown')
    df['productUrl'] = df.get('url', '#')
    df['listingPrice'] = df.get('price', 0)
    df['platform'] = df.get('platform', 'Unknown')
    
    # If market_price isn't in the DB yet, fallback to the listing price safely
    df['marketAvg'] = pd.to_numeric(df.get('market_price', df['listingPrice']), errors='coerce').fillna(df['listingPrice'])
    
    df['id'] = df['productUrl'] 
    
    # Math for UI
    df['marginPercent'] = ((df['marketAvg'] - df['listingPrice']) / df['marketAvg'].replace(0, float('nan')) * 100).fillna(0).round(1)
    df['estProfit'] = (df['marketAvg'] - df['listingPrice']).fillna(0).round(0)
    
    # Send only the columns Next.js expects
    result = df[['id', 'productName', 'productUrl', 'platform', 'listingPrice', 'marketAvg', 'marginPercent', 'estProfit']]
    return result.to_dict(orient="records")

@app.get("/api/status")
def get_status():
    if not DB_PATH.exists():
        return {"scraperRunning": False, "brainRunning": False, "totalListings": 0, "detectedDeals": 0}
        
    conn = sqlite3.connect(DB_PATH)
    try:
        total = conn.execute("SELECT COUNT(*) FROM listings").fetchone()[0]
        deals = conn.execute("SELECT COUNT(*) FROM listings WHERE is_deal=1").fetchone()[0]
    except:
        total = 0
        deals = 0
    conn.close()
    
    return {
        "scraperRunning": processes["scraper"] is not None and processes["scraper"].poll() is None,
        "brainRunning": processes["brain"] is not None and processes["brain"].poll() is None,
        "totalListings": total,
        "detectedDeals": deals
    }

@app.post("/api/toggle/{service}")
def toggle_service(service: str):
    if service == "scraper":
        if processes["scraper"] and processes["scraper"].poll() is None:
            os.kill(processes["scraper"].pid, signal.SIGTERM)
            processes["scraper"] = None
        else:
            processes["scraper"] = subprocess.Popen(["python3", "universal_scraper.py", "https://www.olx.ro", "--goal", "gaming laptop"])
    elif service == "brain":
        if processes["brain"] and processes["brain"].poll() is None:
            os.kill(processes["brain"].pid, signal.SIGTERM)
            processes["brain"] = None
        else:
            processes["brain"] = subprocess.Popen(["python3", "resell_brain.py", "--verbose"])
    return {"status": "ok"}

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)