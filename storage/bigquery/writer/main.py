import base64
import json
import os
from datetime import datetime, timezone

from flask import Flask, request, jsonify
from google.cloud import bigquery

app = Flask(__name__)

PROJECT_ID = os.environ["GCP_PROJECT"]
DATASET = os.environ.get("BQ_DATASET", "crypto")
TABLE = os.environ.get("BQ_TABLE", "prices_raw")

bq = bigquery.Client(project=PROJECT_ID)
table_id = f"{PROJECT_ID}.{DATASET}.{TABLE}"


def _parse_pubsub_push(envelope: dict) -> dict:
    message = envelope.get("message", {})
    data_b64 = message.get("data")
    if not data_b64:
        raise ValueError("Missing message.data")

    raw = base64.b64decode(data_b64).decode("utf-8")
    return json.loads(raw)


@app.route("/pubsub", methods=["POST"])
def pubsub_handler():
    envelope = request.get_json(silent=True) or {}
    row = _parse_pubsub_push(envelope)

    required = ["symbol", "price", "source", "event_time", "ingest_time"]
    for k in required:
        if k not in row:
            return jsonify(error=f"Missing field: {k}"), 400

    row_out = {
        "symbol": str(row["symbol"]),
        "price": float(row["price"]),
        "source": str(row["source"]),
        "evnet_time": str(row["event_time"]),  
        "ingest_time": str(row["ingest_time"]),
    }


    errors = bq.insert_rows_json(table_id, [row_out])
    if errors:
        return jsonify(error="BigQuery insert failed", details=errors), 500

    return jsonify(status="ok"), 200


@app.route("/health", methods=["GET"])
def health():
    return jsonify(status="ok", ts=datetime.now(timezone.utc).isoformat())
