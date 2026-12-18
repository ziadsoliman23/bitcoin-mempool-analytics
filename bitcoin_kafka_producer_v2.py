import json
import time
from datetime import datetime, timezone

import websocket
from kafka import KafkaProducer


WS_URL = "wss://mempool.space/api/v1/ws"

KAFKA_SERVERS = [
    "localhost:9092",
    "localhost:9093"
]

KAFKA_TOPIC = "bitcoin-mempool-transactions"

producer = None
connection_state = {"opened_at": None}


def create_kafka_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_SERVERS,
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
        retries=5,
        max_block_ms=10000,
        request_timeout_ms=30000,
        linger_ms=20,
        batch_size=32768
    )


def on_kafka_error(error, txid, event_type):
    print(
        "Kafka delivery failed:",
        event_type,
        txid[:16],
        repr(error)
    )


def publish_event(txid, event_type, sequence, extra=None):

    if not isinstance(txid, str):
        return False

    txid = txid.lower()

    if len(txid) != 64 or any(
        char not in "0123456789abcdef" for char in txid
    ):
        print("Skipping invalid TXID:", txid)
        return False

    event = {
        "txid": txid,
        "event_type": event_type,
        "sequence": sequence,
        "network": "bitcoin-mainnet",
        "source": "mempool.space",
        "received_at": datetime.now(timezone.utc).isoformat()
    }

    if extra:
        event.update(extra)

    try:
        future = producer.send(
            KAFKA_TOPIC,
            key=txid,
            value=event
        )

        # Do not wait for Kafka inside the WebSocket callback
        future.add_errback(
            lambda error, t=txid, e=event_type:
                on_kafka_error(error, t, e)
        )

        return True

    except Exception as error:
        print("Kafka send exception:", repr(error))
        return False


def normalize_items(value):

    if value is None:
        return []

    if isinstance(value, (str, dict)):
        return [value]

    if isinstance(value, list):
        return value

    return []


def on_open(ws):

    connection_state["opened_at"] = time.monotonic()

    print("Connected to Bitcoin Mempool!")

    ws.send(json.dumps({
        "track-mempool-txids": True
    }))

    print("Subscribed to Mempool events.")
    print("Forwarding events to Kafka...")


def on_message(ws, message):

    try:
        data = json.loads(message)

        if not isinstance(data, dict):
            return

        mempool_data = data.get("mempool-txids")

        if not isinstance(mempool_data, dict):
            return

        sequence = mempool_data.get("sequence")
        counts = {
            "added": 0,
            "removed": 0,
            "mined": 0,
            "replaced": 0
        }

        # Normal TXID events
        for event_type in ("added", "removed", "mined"):

            items = normalize_items(
                mempool_data.get(event_type)
            )

            for item in items:

                if isinstance(item, dict):
                    txid = item.get("txid")
                else:
                    txid = item

                if publish_event(txid, event_type, sequence):
                    counts[event_type] += 1

        # Handle replacement relationships
        replacements = normalize_items(
            mempool_data.get("replaced")
        )

        for item in replacements:

            if isinstance(item, dict):

                old_txid = item.get("replaced")
                new_txid = item.get("by")

                if not old_txid or not new_txid:
                    print("Invalid replacement payload:", item)
                    continue

                # Record the transaction that was replaced
                old_ok = publish_event(
                    old_txid,
                    "replaced",
                    sequence,
                    {"replaced_by": new_txid}
                )

                # Enrich the replacement transaction as a new addition
                new_ok = publish_event(
                    new_txid,
                    "added",
                    sequence,
                    {
                        "replaces_txid": old_txid,
                        "is_replacement": True
                    }
                )

                if old_ok:
                    counts["replaced"] += 1

                if new_ok:
                    counts["added"] += 1

            elif isinstance(item, str):

                if publish_event(item, "replaced", sequence):
                    counts["replaced"] += 1

            else:
                print("Unknown replacement format:", type(item))

        total = sum(counts.values())

        if total:
            print(
                "Sequence:", sequence,
                "| Published:", total,
                "| Added:", counts["added"],
                "| Removed:", counts["removed"],
                "| Mined:", counts["mined"],
                "| Replaced:", counts["replaced"]
            )

    except Exception as error:
        print("Message processing error:", repr(error))


def on_error(ws, error):
    print("WebSocket Error:", repr(error))


def on_close(ws, close_status_code, close_msg):

    print("WebSocket connection closed.")
    print("Status:", close_status_code)
    print("Message:", close_msg)


def main():

    global producer

    producer = create_kafka_producer()

    print("Kafka Producer initialized successfully.")

    reconnect_delay = 1

    while True:

        connection_state["opened_at"] = None

        ws = websocket.WebSocketApp(
            WS_URL,
            on_open=on_open,
            on_message=on_message,
            on_error=on_error,
            on_close=on_close
        )

        try:
            print("Connecting to Bitcoin Mempool...")

            ws.run_forever(
                ping_interval=25,
                ping_timeout=10
            )

        except KeyboardInterrupt:
            raise

        except Exception as error:
            print("WebSocket runtime error:", repr(error))

     
        try:
            producer.flush(timeout=10)
        except Exception as error:
            print("Kafka flush warning:", repr(error))

        opened_at = connection_state["opened_at"]

        if opened_at is not None:
            uptime = time.monotonic() - opened_at

            if uptime >= 60:
                reconnect_delay = 1

        print(
            "Reconnecting in",
            reconnect_delay,
            "seconds..."
        )

        time.sleep(reconnect_delay)
        reconnect_delay = min(reconnect_delay * 2, 60)


if __name__ == "__main__":

    try:
        print("Starting Bitcoin Kafka Producer...")
        main()

    except KeyboardInterrupt:
        print("\nStopping Bitcoin Kafka Producer...")

    finally:

        if producer is not None:
            try:
                producer.flush(timeout=15)
                producer.close(timeout=15)
            except Exception as error:
                print("Producer shutdown warning:", repr(error))

        print("Bitcoin Kafka Producer stopped.")
