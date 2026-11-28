import json
import uuid
import datetime
import warnings
import yfinance as yf
from google.cloud import pubsub_v1

warnings.filterwarnings("ignore", category=DeprecationWarning)

PROJECT_ID = "finance-manager-515911"
TOPIC_ID = "stock-ticks-raw"

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)

def on_tick(message):
    if "price" not in message:
        return

    raw_time = message.get("time")
    event_ts = (
        datetime.datetime.fromtimestamp(
            float(raw_time) / 1000.0, tz=datetime.timezone.utc
        ).isoformat()
        if raw_time
        else datetime.datetime.now(datetime.timezone.utc).isoformat()
    )

    payload = {
        "tick_id": f"{message['id']}-{raw_time or uuid.uuid4()}",
        "symbol": message["id"],
        "price": float(message["price"]),
        "day_volume": int(float(message.get("day_volume", 0))),
        "change_pct": float(message.get("change_percent", 0.0)),
        "event_ts": event_ts,
        "ingested_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    }

    publisher.publish(topic_path, json.dumps(payload).encode("utf-8"))
    print(f"Published: {payload['symbol']} @ {payload['price']}")

print(f"Streaming ticks to {topic_path}... Press Ctrl+C to stop.")
with yf.WebSocket() as ws:
    ws.subscribe(["AAPL", "NVDA", "MSFT", "GOOGL", "BTC-USD"])
    ws.listen(on_tick)
