import json
import time
from websockets.sync.client import connect


def test_websocket_client(url="ws://localhost:6465"):
    print(f"Verbinde zu {url} ...")

    with connect(url) as websocket:
        print("Verbunden!")

        # Test 1: Einfacher Request
        request = {
            "type": "test",
            "message": "Hallo Server"
        }

        print("\nSende:")
        print(json.dumps(request, indent=2))

        websocket.send(json.dumps(request))

        # Antwort empfangen
        response = websocket.recv()

        print("\nAntwort:")
        print(json.dumps(json.loads(response), indent=2))


        # Test 2: Mehrere Requests hintereinander
        for i in range(5):
            request = {
                "type": "counter_test",
                "number": i
            }

            print(f"\nRequest {i} senden...")
            websocket.send(json.dumps(request))

            response = websocket.recv()

            print("Response:")
            print(response)

            time.sleep(1)


        # Test 3: Ungültiges JSON
        print("\nTeste ungültiges JSON...")
        websocket.send("{invalid json")

        response = websocket.recv()

        print("Serverantwort:")
        print(response)


if __name__ == "__main__":
    test_websocket_client("ws://127.0.0.1:6463/?v=1&client_id=383226320970055681&encoding=json")