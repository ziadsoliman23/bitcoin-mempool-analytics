
import websocket
import json

WS_URL = "wss://mempool.space/api/v1/ws"

def on_open(ws):
    print("Connected to Bitcoin Mempool!")
    subscription = {
        "track-mempool-txids": True
    }
    ws.send(json.dumps(subscription))
    print("Subscribed to new Bitcoin transactions.")
    print("Waiting for live transactions...\n")

def on_message(ws, message):
    data = json.loads(message)

    if "mempool-txids" in data:
        events = data["mempool-txids"]

        for txid in events.get("added", []):
            print("NEW BITCOIN TRANSACTION:", txid)

        for txid in events.get("removed", []):
            print("REMOVED:", txid)

        for txid in events.get("mined", []):
            print("MINED:", txid)

def on_error(ws, error):
    print("WebSocket Error:", error)

def on_close(ws, close_status_code, close_msg):
    print("Connection closed:", close_status_code, close_msg)

ws = websocket.WebSocketApp(
    WS_URL,
    on_open=on_open,
    on_message=on_message,
    on_error=on_error,
    on_close=on_close
)

ws.run_forever()

