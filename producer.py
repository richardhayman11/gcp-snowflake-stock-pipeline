"""Real-time market tick streaming producer for Google Cloud Pub/Sub.

Connects to Yahoo Finance's WebSocket stream (`yfinance`), normalizes incoming
equity and cryptocurrency tick events into a standardized JSON schema, and
publishes messages to a Google Cloud Pub/Sub topic. Also runs a lightweight
HTTP health-check server in a background daemon thread so the service meets
Google Cloud Run container readiness requirements.

Environment Variables:
    GCP_PROJECT: Google Cloud project ID hosting the target Pub/Sub topic.
        Defaults to "finance-manager-515911".
    PUBSUB_TOPIC: Target Pub/Sub topic name. Defaults to "stock-ticks-raw".
    PORT: TCP port for the Cloud Run HTTP health check. Defaults to 8080.
"""

import datetime
import json
import os
import threading
import uuid
import warnings
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

import yfinance as yf
from google.cloud import pubsub_v1

# Suppress internal library deprecation noise from yfinance's websocket wrapper.
warnings.filterwarnings("ignore", category=DeprecationWarning)

PROJECT_ID: str = os.environ.get("GCP_PROJECT", "finance-manager-515911")
TOPIC_ID: str = os.environ.get("PUBSUB_TOPIC", "stock-ticks-raw")
SYMBOLS: list[str] = ["AAPL", "NVDA", "MSFT", "GOOGL", "BTC-USD"]

publisher = pubsub_v1.PublisherClient()
topic_path: str = publisher.topic_path(PROJECT_ID, TOPIC_ID)


class HealthHandler(BaseHTTPRequestHandler):
    """Minimal HTTP request handler for Cloud Run liveness/startup probes."""

    def do_GET(self) -> None:
        """Respond with HTTP 200 OK to confirm the container is healthy."""
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"OK")

    def log_message(self, format: str, *args: Any) -> None:
        """Suppress per-request HTTP access logs to keep Cloud Logging clean."""
        pass


def start_health_server() -> None:
    """Start the background HTTP health-check server on the configured port."""
    port = int(os.environ.get("PORT", 8080))
    server = HTTPServer(("0.0.0.0", port), HealthHandler)
    server.serve_forever()


def on_tick(message: dict[str, Any]) -> None:
    """Normalize a raw WebSocket tick event and publish it to Cloud Pub/Sub.

    Filters out non-price heartbeat/metadata frames, casts string-encoded
    epoch timestamps from yfinance into ISO-8601 UTC strings, attaches an
    ingestion timestamp for downstream latency and deduplication tracking, and
    asynchronously publishes the serialized JSON payload.

    Args:
        message: Decoded tick dictionary emitted by `yfinance.WebSocket`.
    """
    if "price" not in message:
        return

    # yfinance decodes Protobuf int64 epoch milliseconds as strings; cast to
    # float before dividing so datetime conversion does not raise a TypeError.
    raw_time = message.get("time")
    event_ts = (
        datetime.datetime.fromtimestamp(
            float(raw_time) / 1000.0, tz=datetime.timezone.utc
        ).isoformat()
        if raw_time
        else datetime.datetime.now(datetime.timezone.utc).isoformat()
    )

    payload: dict[str, Any] = {
        "tick_id": f"{message['id']}-{raw_time or uuid.uuid4()}",
        "symbol": message["id"],
        "price": float(message["price"]),
        "day_volume": int(float(message.get("day_volume", 0))),
        "change_pct": float(message.get("change_percent", 0.0)),
        "event_ts": event_ts,
        "ingested_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    }

    encoded_data = json.dumps(payload).encode("utf-8")
    publisher.publish(topic_path, encoded_data)

    # Flush stdout immediately so Cloud Run / Cloud Logging captures ticks in real time.
    print(f"Published: {payload['symbol']} @ {payload['price']}", flush=True)


def main() -> None:
    """Launch the health-check thread and open the blocking WebSocket stream."""
    # Run as a daemon thread so Ctrl+C or container SIGTERM exits cleanly.
    threading.Thread(target=start_health_server, daemon=True).start()
    print(f"Streaming ticks for {SYMBOLS} to {topic_path}...", flush=True)

    with yf.WebSocket() as ws:
        ws.subscribe(SYMBOLS)
        ws.listen(on_tick)


if __name__ == "__main__":
    main()
