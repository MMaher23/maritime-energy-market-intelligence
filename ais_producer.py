"""
AIS Producer for Maritime Energy Market Intelligence pipeline.

Connects to AISstream.io's free WebSocket feed, filters to tanker/LNG carrier
position reports near key energy shipping chokepoints, and writes them as
micro-batch JSON-lines files to a local landing folder. Point Databricks
Auto Loader at this folder (or sync it to ADLS Gen2) to ingest into bronze.

Setup:
    pip install websockets

Usage:
    export AISSTREAM_API_KEY="your_key_here"
    python ais_producer.py

Vessel type filtering happens client-side after receiving ShipStaticData,
since AISstream sends PositionReport and ShipStaticData as separate message
types keyed by MMSI.
"""

import asyncio
import json
import os
import time
import websockets
from datetime import datetime, timezone
from pathlib import Path

API_KEY = os.environ.get("AISSTREAM_API_KEY")
if not API_KEY:
    raise SystemExit("Set AISSTREAM_API_KEY environment variable first.")

LANDING_DIR = Path("./landing/vessel_positions")
LANDING_DIR.mkdir(parents=True, exist_ok=True)

# AIS ship type codes: 80-89 = Tanker, 30-39 subset includes some LNG-related
# but LNG carriers are typically coded under Tanker (80-89) with cargo type
# hazard flags. We keep the broad Tanker range plus fetch static data to
# confirm cargo when available. Broaden/narrow this list as you inspect data.
TANKER_TYPE_CODES = set(range(80, 90))

# Bounding boxes: [[lat_min, lon_min], [lat_max, lon_max]]
# Covers three major energy shipping chokepoints.
CHOKEPOINTS = {
    "strait_of_hormuz": [[24.5, 55.0], [27.0, 57.5]],
    "suez_canal": [[29.5, 32.0], [31.5, 33.0]],
    "strait_of_malacca": [[1.0, 100.0], [6.5, 104.0]],
}

BATCH_INTERVAL_SECONDS = 60  # micro-batch file rotation


class BatchWriter:
    """Buffers incoming messages and flushes to a new JSON-lines file every
    BATCH_INTERVAL_SECONDS, simulating a realistic micro-batch drop for
    Auto Loader to pick up."""

    def __init__(self):
        self.buffer = []
        self.last_flush = time.time()

    def add(self, record: dict):
        self.buffer.append(record)
        if time.time() - self.last_flush >= BATCH_INTERVAL_SECONDS:
            self.flush()

    def flush(self):
        if not self.buffer:
            self.last_flush = time.time()
            return
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        out_path = LANDING_DIR / f"vessel_positions_{ts}.json"
        with open(out_path, "w") as f:
            for rec in self.buffer:
                f.write(json.dumps(rec) + "\n")
        print(f"[{ts}] wrote {len(self.buffer)} records -> {out_path}")
        self.buffer = []
        self.last_flush = time.time()


async def stream_chokepoint(name: str, bbox: list, writer: BatchWriter):
    uri = "wss://stream.aisstream.io/v0/stream"
    subscribe_message = {
        "APIKey": API_KEY,
        "BoundingBoxes": [bbox],
        "FilterMessageTypes": ["PositionReport", "ShipStaticData"],
    }

    # cache of MMSI -> ship type, populated as ShipStaticData arrives
    ship_types: dict[int, int] = {}

    while True:  # auto-reconnect loop
        try:
            async with websockets.connect(uri) as ws:
                await ws.send(json.dumps(subscribe_message))
                print(f"Subscribed to {name}")
                async for raw in ws:
                    message = json.loads(raw)
                    mtype = message.get("MessageType")
                    meta = message.get("MetaData", {})
                    mmsi = meta.get("MMSI")

                    if mtype == "ShipStaticData":
                        ship_data = message["Message"]["ShipStaticData"]
                        ship_types[mmsi] = ship_data.get("Type")

                    elif mtype == "PositionReport":
                        ship_type = ship_types.get(mmsi)
                        # Keep unknown types too (static data may arrive later);
                        # filter more strictly downstream in silver if needed.
                        if ship_type is not None and ship_type not in TANKER_TYPE_CODES:
                            continue
                        pos = message["Message"]["PositionReport"]
                        record = {
                            "chokepoint": name,
                            "mmsi": mmsi,
                            "ship_type_code": ship_type,
                            "lat": pos.get("Latitude"),
                            "lon": pos.get("Longitude"),
                            "sog": pos.get("Sog"),
                            "cog": pos.get("Cog"),
                            "true_heading": pos.get("TrueHeading"),
                            "nav_status": pos.get("NavigationalStatus"),
                            "timestamp_utc": meta.get("time_utc"),
                            "ingested_at": datetime.now(timezone.utc).isoformat(),
                        }
                        writer.add(record)

        except (websockets.ConnectionClosed, OSError) as e:
            print(f"[{name}] connection dropped ({e}), reconnecting in 5s...")
            await asyncio.sleep(5)


async def main():
    writer = BatchWriter()
    tasks = [
        stream_chokepoint(name, bbox, writer)
        for name, bbox in CHOKEPOINTS.items()
    ]
    try:
        await asyncio.gather(*tasks)
    finally:
        writer.flush()


if __name__ == "__main__":
    asyncio.run(main())
