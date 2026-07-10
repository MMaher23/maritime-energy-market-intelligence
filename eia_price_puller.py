"""
EIA Energy Price Puller for Maritime Energy Market Intelligence pipeline.

Pulls daily spot prices for Brent crude, WTI crude, and Henry Hub natural gas
from the EIA v2 API and writes a bronze-layer JSON file. Run daily (cron, or
later as a Databricks Job) to build up a time series alongside vessel traffic.

Setup:
    pip install requests

Usage:
    export EIA_API_KEY="your_key_here"
    python eia_price_puller.py
"""

import json
import os
import requests
from datetime import datetime, timezone
from pathlib import Path

API_KEY = os.environ.get("EIA_API_KEY")
if not API_KEY:
    raise SystemExit("Set EIA_API_KEY environment variable first.")

LANDING_DIR = Path("./landing/energy_prices")
LANDING_DIR.mkdir(parents=True, exist_ok=True)

BASE_URL = "https://api.eia.gov/v2/petroleum/pri/spt/data/"

# Series IDs for daily spot prices (EIA petroleum spot price dataset)
SERIES = {
    "brent_crude": "RBRTE",     # Europe Brent Spot Price FOB, $/bbl
    "wti_crude": "RWTC",        # Cushing OK WTI Spot Price FOB, $/bbl
}

NATGAS_URL = "https://api.eia.gov/v2/natural-gas/pri/fut/data/"
NATGAS_SERIES = {
    "henry_hub_natgas": "RNGWHHD",  # Henry Hub Natural Gas Spot Price, $/MMBtu
}


def fetch_series(base_url: str, series_dict: dict) -> list:
    records = []
    for label, series_id in series_dict.items():
        params = {
            "api_key": API_KEY,
            "frequency": "daily",
            "data[0]": "value",
            "facets[series][]": series_id,
            "sort[0][column]": "period",
            "sort[0][direction]": "desc",
            "length": 30,  # last 30 daily observations per pull
        }
        resp = requests.get(base_url, params=params, timeout=30)
        resp.raise_for_status()
        payload = resp.json()
        rows = payload.get("response", {}).get("data", [])
        for row in rows:
            records.append({
                "commodity": label,
                "series_id": series_id,
                "period": row.get("period"),
                "value": row.get("value"),
                "units": row.get("units"),
                "ingested_at": datetime.now(timezone.utc).isoformat(),
            })
    return records


def main():
    all_records = []
    all_records += fetch_series(BASE_URL, SERIES)
    all_records += fetch_series(NATGAS_URL, NATGAS_SERIES)

    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    out_path = LANDING_DIR / f"energy_prices_{ts}.json"
    with open(out_path, "w") as f:
        for rec in all_records:
            f.write(json.dumps(rec) + "\n")

    print(f"Wrote {len(all_records)} price records -> {out_path}")


if __name__ == "__main__":
    main()
