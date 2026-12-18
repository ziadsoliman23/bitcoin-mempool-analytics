 
import json
from datetime import datetime, timezone

import websocket
from kafka import KafkaProducer
from kafka.errors import KafkaError


# ==============================
# Configuration
# ==============================

WS_URL = "wss://mempool.space/api/v1/ws"

KAFKA_SERVERS = [
    "localhost:9092",
    "localhost:9093"
]

KAFKA_TOPIC = "bitcoin-mempool-transactions"

producer = None


# ==============================
# Kafka Producer
# ==============================

def create_kafka_producer():

    return KafkaProducer(
        bootstrap_servers=KAFKA_SERVERS,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
        retries=5
    )


# ==============================
# WebSocket Callbacks
# ==============================

def on_open(ws):

    print("Connected to Bitcoin Mempool!")
    
    subscription = {
        "track-mempool-txids": True
    }

    ws.send(json.dumps(subscription))

    print("Subscribed to Mempool events.")
    print("Forwarding events to Kafka...")
    print("--------------------------------")





def on_message(ws, message):

    try:
        data = json.loads(message)

        if not isinstance(data, dict):
            print("Invalid message format:", type(data))
            return

        if "mempool-txids" not in data:
            return

        mempool_data = data["mempool-txids"]

        if not isinstance(mempool_data, dict):
            print("Invalid mempool data:", type(mempool_data))
            return

        sequence = mempool_data.get("sequence")

        event_types = ["added", "removed", "mined", "replaced"]

        for event_type in event_types:

            txids = mempool_data.get(event_type, [])

            if not isinstance(txids, list):
                continue

            for txid in txids:

                if not isinstance(txid, str):
                    print("Skipping invalid TXID:", type(txid), txid)
                    continue

                event = {
                    "txid": txid,
                    "event_type": event_type,
                    "sequence": sequence,
                    "network": "bitcoin-mainnet",
                    "source": "mempool.space",
                    "received_at": datetime.now(
                        timezone.utc
                    ).isoformat()
                }

                future = producer.send(
                    KAFKA_TOPIC,
                    key=txid,
                    value=event
                )

                metadata = future.get(timeout=10)

                print(
                    "Kafka:",
                    event_type,
                    "| TXID:",
                    txid[:16],
                    "...",
                    "| Partition:",
                    metadata.partition,
                    "| Offset:",
                    metadata.offset
                )

    except Exception as error:
        print("Message processing error:", repr(error))


def on_error(ws, error):

    print("WebSocket Error:", error)


def on_close(ws, close_status_code, close_msg):

    print("WebSocket connection closed.")
    print("Status:", close_status_code)
    print("Message:", close_msg)


# ==============================
# Main
# ==============================

if __name__ == "__main__":

    try:

        print("Starting Kafka Producer...")

        producer = create_kafka_producer()

        print("Kafka Producer initialized successfully.")

        ws = websocket.WebSocketApp(
            WS_URL,
            on_open=on_open,
            on_message=on_message,
            on_error=on_error,
            on_close=on_close
        )

        ws.run_forever(
            ping_interval=30,
            ping_timeout=10
        )

    except KeyboardInterrupt:

        print("\nStopping Blockchain Stream...")

    except KafkaError as error:

        print("Kafka Error:", error)

    except Exception as error:

        print("Unexpected Error:", error)

    finally:

        if producer is not None:
            producer.flush()
            producer.close()

        print("Kafka Producer stopped.")

