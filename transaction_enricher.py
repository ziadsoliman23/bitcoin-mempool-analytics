
import json
import time
import requests

from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.errors import CommitFailedError
from kafka.structs import OffsetAndMetadata


# =====================================
# CONFIGURATION
# =====================================

KAFKA_SERVERS = [
    "localhost:9092",
    "localhost:9093"
]

INPUT_TOPIC = "bitcoin-mempool-transactions"
OUTPUT_TOPIC = "bitcoin-transaction-details"

GROUP_ID = "bitcoin-enrichment-group"

API_URL = "https://mempool.space/api/tx/"


# =====================================
# KAFKA CONSUMER
# =====================================

consumer = KafkaConsumer(
    INPUT_TOPIC,
    bootstrap_servers=KAFKA_SERVERS,
    group_id=GROUP_ID,
    auto_offset_reset="latest",
    enable_auto_commit=False,
    max_poll_interval_ms=1800000,
    max_poll_records=1,
    session_timeout_ms=30000,
    heartbeat_interval_ms=10000,
    key_deserializer=lambda x: x.decode("utf-8") if x else None,
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

# =====================================
# KAFKA PRODUCER
# =====================================

producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVERS,
    key_serializer=lambda x: x.encode("utf-8"),
    value_serializer=lambda x: json.dumps(x).encode("utf-8"),
    acks="all",
    retries=5
)


# =====================================
# HTTP SESSION
# =====================================

session = requests.Session()
session.headers.update({
    "User-Agent": "Bitcoin-Analytics-Project/1.0"
})


# =====================================
# FETCH TRANSACTION DETAILS
# =====================================


class TransactionNotFound(Exception):
    pass


class EnrichmentRetryExhausted(Exception):
    pass


def fetch_transaction(txid):

    url = API_URL + txid

    for attempt in range(3):
        response = None

        try:
            response = session.get(url, timeout=(5, 15))

            if response.status_code == 404:
                raise TransactionNotFound(
                    "Transaction unavailable: " + txid
                )

            if response.status_code == 429:

                if attempt == 2:
                    raise EnrichmentRetryExhausted(
                        "API rate limit persisted after 3 attempts"
                    )

                try:
                    wait_time = int(float(
                        response.headers.get("Retry-After", 5)
                    ))
                except (TypeError, ValueError):
                    wait_time = 5

                wait_time = max(1, min(wait_time, 30))
                print("API rate limited. Waiting:", wait_time)
                time.sleep(wait_time)
                continue

            response.raise_for_status()
            return response.json()

        except (TransactionNotFound, EnrichmentRetryExhausted):
            raise

        except (requests.RequestException, ValueError) as error:

            print("API request failed:", error)

            if attempt < 2:
                time.sleep(2 ** attempt)

        finally:
            if response is not None:
                response.close()

    raise EnrichmentRetryExhausted(
        "API failed after 3 attempts: " + txid
    )


def enrich_transaction(raw, event):

    txid = raw["txid"]

    fee_sat = raw.get("fee", 0)
    size = raw.get("size", 0)
    weight = raw.get("weight", 0)

    virtual_size = (weight + 3) // 4

    inputs = raw.get("vin", [])
    outputs = raw.get("vout", [])

    total_input_sat = sum(
        item.get("prevout", {}).get("value", 0)
        for item in inputs
    )

    total_output_sat = sum(
        item.get("value", 0)
        for item in outputs
    )

    fee_rate = (
        float(fee_sat) / virtual_size
        if virtual_size > 0 else None
    )

    return {
        "txid": txid,
        "network": "bitcoin-mainnet",

        "event_type": event.get("event_type"),
        "event_sequence": event.get("sequence"),

        "fee_sat": fee_sat,
        "fee_btc": fee_sat / 100000000.0,
        "fee_rate_sat_vbyte": fee_rate,

        "size_bytes": size,
        "weight": weight,
        "virtual_size_vbytes": virtual_size,

        "input_count": len(inputs),
        "output_count": len(outputs),

        "total_input_sat": total_input_sat,
        "total_output_sat": total_output_sat,

        "confirmed": raw.get(
            "status", {}
        ).get("confirmed", False),

        "block_height": raw.get(
            "status", {}
        ).get("block_height"),

        "received_at": event.get("received_at")
    }


# =====================================
# MAIN PROCESSING
# =====================================

print("Starting Bitcoin Enrichment Consumer...")
print("Input Topic:", INPUT_TOPIC)
print("Output Topic:", OUTPUT_TOPIC)
print("Waiting for new transactions...")



def commit_message(message):

    tp = TopicPartition(message.topic, message.partition)

    consumer.commit({
        tp: OffsetAndMetadata(message.offset + 1, "")
    })


try:

    for message in consumer:

        event = message.value
        event_type = event.get("event_type")
        txid = event.get("txid")

        # No API lookup is required for other event types
        if event_type != "added":
            commit_message(message)
            continue

        if not txid:
            print("Skipping event with missing TXID.")
            commit_message(message)
            continue

        print("\\nFetching transaction:", txid)

        try:
            raw_transaction = fetch_transaction(txid)

        except TransactionNotFound as error:

            # Permanent 404: record the reason and move on
            print("Transaction unavailable:", error)
            commit_message(message)
            continue

        except EnrichmentRetryExhausted as error:

            # Temporary failure: preserve the input offset
            print("API temporarily unavailable:", error)
            print("Offset NOT committed. Stopping safely.")
            break

        # A transform or Kafka send failure must not be committed
        enriched = enrich_transaction(raw_transaction, event)

        metadata = producer.send(
            OUTPUT_TOPIC,
            key=txid,
            value=enriched
        ).get(timeout=30)

        # Commit only after succ
        commit_message(message)

        print("Transaction enriched successfully!")
        print("Fee:", enriched["fee_sat"], "sat")
        print("Inputs:", enriched["input_count"])
        print("Outputs:", enriched["output_count"])
        print("Partition:", metadata.partition)
        print("Offset:", metadata.offset)


except KeyboardInterrupt:

    print("\nStopping Enrichment Consumer...")

except CommitFailedError as error:

    print("\nKafka offset commit failed:", error)
    print("Stopping safely. No further messages will be processed.")

finally:

    producer.flush()
    producer.close()
    consumer.close()
    session.close()

    print("Enrichment Consumer stopped.")

