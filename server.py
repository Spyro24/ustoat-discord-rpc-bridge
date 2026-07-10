import json
import uuid
import threading
import time
from queue import Queue, Empty
from websockets.sync.server import serve

class WebSocketServerWithQueueThreading:
    def __init__(self, host='localhost', port=8000, response_timeout=30):
        self.host = host
        self.port = port
        self.response_timeout = response_timeout
        self.request_queue = Queue()
        self.response_dict = {}
        self.lock = threading.Lock()
        self.connections = {}
        self.server = None
        self.server_thread = threading.Thread(
            target=self._run_server,
            daemon=True
        )
        self.server_thread.start()
        print(f'WebSocket Server runs on ws://{self.host}:{self.port}')
    
    def _run_server(self):
        """Startet den WebSocket-Server"""
        def handler(websocket):
            client_id = str(uuid.uuid4())
            self.connections[client_id] = websocket
            
            try:
                for message in websocket:
                    self._handle_message(client_id, message, websocket)
            except Exception as e:
                print(f"Fehler in Client {client_id}: {e}")
            finally:
                del self.connections[client_id]
        
        with serve(handler, self.host, self.port) as server:
            self.server = server
            server.serve_forever()
    
    def _handle_message(self, client_id, message, websocket):
        """Verarbeitet eingehende Nachrichten"""
        try:
            data = json.loads(message)
        except json.JSONDecodeError:
            websocket.send(json.dumps({
                'status': 'error',
                'message': 'Invalid JSON'
            }))
            return
        
        # Erstelle Request-Dict
        rid = str(uuid.uuid4())
        request_dict = {
            'rid': rid,
            'client_id': client_id,
            'type': data.get('type', 'unknown'),
            'data': data,
        }
        
        self.request_queue.put(request_dict)
        
        # Warte auf Response mit Timeout
        start_time = time.time()
        while True:
            with self.lock:
                if rid in self.response_dict:
                    response_data = self.response_dict.pop(rid)
                    break
            
            if time.time() - start_time > self.response_timeout:
                websocket.send(json.dumps({
                    'rid': rid,
                    'status': 'error',
                    'message': 'Response timeout'
                }))
                return
            
            time.sleep(0.01)
        
        # Sende Response zurück
        try:
            websocket.send(json.dumps(response_data))
        except Exception as e:
            print(f"Fehler beim Senden: {e}")
    
    def get_requests(self):
        """Hole alle ausstehenden Requests"""
        requests = []
        while True:
            try:
                requests.append(self.request_queue.get_nowait())
            except Empty:
                break
        return requests if requests else None
    
    def response(self, rid, data, status='success'):
        """Sende Response für einen Request"""
        with self.lock:
            self.response_dict[rid] = {
                'rid': rid,
                'status': status,
                'data': data
            }
    
    def broadcast(self, data):
        """Sende Message an alle verbundenen Clients"""
        message = json.dumps(data)
        with self.lock:
            for ws in list(self.connections.values()):
                try:
                    ws.send(message)
                except Exception as e:
                    print(f"Broadcast-Fehler: {e}")
    
    def stop(self):
        """Fahre den Server herunter"""
        if self.server:
            self.server.shutdown()
        self.server_thread.join(timeout=5)