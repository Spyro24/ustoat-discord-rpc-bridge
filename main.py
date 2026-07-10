import server
import requests

server = server.WebSocketServerWithQueueThreading(port=6463, host="127.0.0.1")

while True:
    reqs = server.get_requests()
    if reqs:
        print(reqs)
