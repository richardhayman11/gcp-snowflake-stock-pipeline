# Real-Time Stock & Crypto Streaming ELT Pipeline (GCP + Snowflake + dbt)

An end-to-end streaming data engineering pipeline that ingests live market ticks over WebSockets, buffers events in **Google Cloud Pub/Sub**, lands micro-batched JSON files into **Google Cloud Storage (GCS)**, and prepares data for **Snowpipe**, **dbt**, and **Looker Studio / Snowsight**.

## Architecture

    Yahoo Finance WebSocket --> Python Producer --> Cloud Pub/Sub --> GCS Landing Bucket --> Snowpipe + dbt --> BI Dashboard

### Phase 1: GCP Streaming Ingestion (Implemented)
* **Producer (`producer.py`):** Connects to Yahoo Finance real-time WebSocket stream (`yfinance`), normalizes incoming tick payloads, and publishes JSON events to Google Cloud Pub/Sub.
* **Message Bus (`stock-ticks-raw`):** Decouples ingestion from storage and absorbs burst traffic.
* **Storage Sink (`stock-ticks-to-gcs`):** A Pub/Sub Cloud Storage subscription that batches ticks on a 1-minute window and writes newline-delimited `.json` files into `gs://stock-ticks-landing-515911/ticks/`.

### Phase 2: Warehouse, Transformations & Visualization (Planned)
* **Snowflake & Snowpipe:** Event-driven auto-ingest from GCS into a `VARIANT` landing table (`STOCK_TICKS_RAW`).
* **dbt (`dbt-snowflake`):** Incremental modeling with `QUALIFY` deduplication to build 1-minute OHLC candlestick marts (`fct_stock_ohlc_1m`).
* **Visualization:** Live dashboards in Snowsight / Looker Studio.

## Event Schema

    {
      "tick_id": "BTC-USD-1732791960000",
      "symbol": "BTC-USD",
      "price": 59164.02,
      "day_volume": 28450120,
      "change_pct": 1.42,
      "event_ts": "2026-11-28T11:06:00+00:00",
      "ingested_at": "2026-11-28T11:06:00.412000+00:00"
    }

## Quickstart (Phase 1)

### 1. Provision GCP Infrastructure

    gcloud services enable pubsub.googleapis.com storage.googleapis.com
    gcloud pubsub topics create stock-ticks-raw
    gcloud storage buckets create gs://stock-ticks-landing-515911 --location=us-central1

    PROJECT_NUMBER=$(gcloud projects describe finance-manager-515911 --format="value(projectNumber)")

    gcloud storage buckets add-iam-policy-binding gs://stock-ticks-landing-515911 \
      --member="serviceAccount:service-${PROJECT_NUMBER}@gcp-sa-pubsub.iam.gserviceaccount.com" \
      --role="roles/storage.objectCreator"

    gcloud storage buckets add-iam-policy-binding gs://stock-ticks-landing-515911 \
      --member="serviceAccount:service-${PROJECT_NUMBER}@gcp-sa-pubsub.iam.gserviceaccount.com" \
      --role="roles/storage.legacyBucketReader"

    gcloud pubsub subscriptions create stock-ticks-to-gcs \
      --topic=stock-ticks-raw \
      --cloud-storage-bucket=stock-ticks-landing-515911 \
      --cloud-storage-file-prefix=ticks/ \
      --cloud-storage-file-suffix=.json \
      --cloud-storage-max-duration=1m

### 2. Run the Streaming Producer

    python3 -m venv venv
    source venv/bin/activate
    pip install -r requirements.txt
    python producer.py

### 3. Verify Landed Files in GCS

    gcloud storage ls -l gs://stock-ticks-landing-515911/ticks/
