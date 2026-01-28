import json
import os
from datetime import datetime, timezone

import requests
from flask import Flask, jsonify
from google.cloud import pubsub_v1

app = Flask(__name__)

PROJECT_ID = os.environ.get("GCP_PROJECT")
TOPIC_ID = os.environ.get("PUBSUB_TOPIC", "crypto-prices-raw")

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT_ID, TOPIC_ID)

COINBASE_URL = "https://api.exchange.coinbase.com/products/{}/ticker"
SYMBOLS = [
    "BTC-USD", 
    "ETH-USD",
    "SOL-USD",
    "ICP-USD",
    "XRP-USD",
    "LINK-USD",
    "SUI-USD",
    "ONDO-USD",
]


@app.route("/ingest", methods=["POST", "GET"])
def ingest():
    published = []

    for symbol in SYMBOLS:
        response = requests.get(COINBASE_URL.format(symbol), timeout=5)
        response.raise_for_status()
        data = response.json()

        message = {
            "symbol": symbol,
            "price": float(data["price"]),
            "source": "coinbase",
            "event_time": data["time"],
            "ingest_time": datetime.now(timezone.utc).isoformat()
        }

        publisher.publish(
            topic_path,
            json.dumps(message).encode("utf-8")
        )

        published.append(message)

    return jsonify(
        status="ok",
        messages_published=len(published),
        symbols=SYMBOLS,
        messages=published
    )
