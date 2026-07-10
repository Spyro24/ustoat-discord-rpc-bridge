#!/usr/bin/env python3
"""Tiny local Discord RPC mock server for this repository's client examples.

It accepts the two transports implemented by the library:
- WebSocket on 127.0.0.1:6463
- Unix IPC socket at /tmp/discord-ipc-0 by default
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import queue
import socket
import struct
import threading
from typing import Any


IPC_HANDSHAKE = 0
IPC_FRAME = 1
IPC_CLOSE = 2
IPC_PING = 3
IPC_PONG = 4

WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def ready_payload(client_id: str | None = None) -> dict[str, Any]:
    print("ready payload called")
    return {
        "cmd": "DISPATCH",
        "evt": "READY",
        "nonce": None,
        "data": {
            "v": 1,
            "config": {"cdn_host": "https://cdn.discordapp.com"},
            "user": {
                "id": "123456789012345678",
                "username": "MockUser",
                "discriminator": "0000",
                "avatar": None,
                "bot": False,
            },
            "application": {
                "id": client_id or "123456789012345678",
                "name": "Mock RPC App",
            },
        },
    }


def response_for(message: dict[str, Any]) -> dict[str, Any]:
    cmd = message.get("cmd")
    args = message.get("args") or {}

    if cmd == "SET_ACTIVITY":
        data: Any = {"activity": args.get("activity"), "pid": args.get("pid")}
    elif cmd == "SUBSCRIBE":
        data = {"evt": message.get("evt")}
    elif cmd == "UNSUBSCRIBE":
        data = {"evt": message.get("evt")}
    elif cmd == "AUTHENTICATE":
        data = {
            "user": ready_payload()["data"]["user"],
            "application": ready_payload()["data"]["application"],
        }
    elif cmd == "AUTHORIZE":
        data = {"code": "mock_authorization_code"}
    else:
        data = args

    return {
        "cmd": cmd,
        "evt": None,
        "nonce": message.get("nonce"),
        "data": data,
    }


def send_ipc(conn: socket.socket, op: int, payload: Any = None) -> None:
    body = b"" if payload is None else json.dumps(payload).encode("utf-8")
    conn.sendall(struct.pack("<II", op, len(body)) + body)


def recv_exact(conn: socket.socket, size: int) -> bytes | None:
    chunks = bytearray()
    while len(chunks) < size:
        chunk = conn.recv(size - len(chunks))
        if not chunk:
            return None
        chunks.extend(chunk)
    return bytes(chunks)


def handle_ipc(conn: socket.socket, address: object) -> None:
    print(f"[ipc] client connected: {address}")
    try:
        while True:
            header = recv_exact(conn, 8)
            if header is None:
                break

            op, length = struct.unpack("<II", header)
            body = recv_exact(conn, length) if length else b""
            if body is None:
                break

            payload = json.loads(body.decode("utf-8")) if body else None
            print(f"[ipc] op={op} payload={payload}")

            if op == IPC_HANDSHAKE:
                send_ipc(conn, IPC_FRAME, ready_payload((payload or {}).get("client_id")))
            elif op == IPC_FRAME and isinstance(payload, dict):
                send_ipc(conn, IPC_FRAME, response_for(payload))
            elif op == IPC_PING:
                send_ipc(conn, IPC_PONG, payload)
            elif op == IPC_CLOSE:
                break
    except (ConnectionError, json.JSONDecodeError, OSError) as exc:
        print(f"[ipc] closed with error: {exc}")
    finally:
        conn.close()
        print("[ipc] client disconnected")


def run_ipc(path: str, started: queue.Queue[tuple[str, Exception | None]] | None = None) -> None:
    if os.path.exists(path):
        os.unlink(path)

    server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        server.bind(path)
        server.listen()
    except Exception as exc:
        if started:
            started.put(("ipc", exc))
        raise

    if started:
        started.put(("ipc", None))
    print(f"[ipc] listening on {path}")

    try:
        while True:
            conn, address = server.accept()
            threading.Thread(target=handle_ipc, args=(conn, address), daemon=True).start()
    finally:
        server.close()
        if os.path.exists(path):
            os.unlink(path)


def read_http_headers(conn: socket.socket) -> dict[str, str] | None:
    data = bytearray()
    while b"\r\n\r\n" not in data:
        chunk = conn.recv(4096)
        if not chunk:
            return None
        data.extend(chunk)

    lines = data.decode("utf-8", errors="replace").split("\r\n")
    headers: dict[str, str] = {}
    for line in lines[1:]:
        if ":" in line:
            key, value = line.split(":", 1)
            headers[key.strip().lower()] = value.strip()
    return headers


def websocket_accept(conn: socket.socket) -> bool:
    print("Upgrade to websocket")
    headers = read_http_headers(conn)
    if not headers or "sec-websocket-key" not in headers:
        return False

    accept = base64.b64encode(
        hashlib.sha1((headers["sec-websocket-key"] + WS_GUID).encode("ascii")).digest()
    ).decode("ascii")
    response = (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {accept}\r\n"
        "\r\n"
    )
    conn.sendall(response.encode("ascii"))
    return True


def recv_ws(conn: socket.socket) -> str | None:
    header = recv_exact(conn, 2)
    if header is None:
        return None

    first, second = header
    opcode = first & 0x0F
    masked = second & 0x80
    length = second & 0x7F

    if length == 126:
        extended = recv_exact(conn, 2)
        if extended is None:
            return None
        length = struct.unpack("!H", extended)[0]
    elif length == 127:
        extended = recv_exact(conn, 8)
        if extended is None:
            return None
        length = struct.unpack("!Q", extended)[0]

    mask = recv_exact(conn, 4) if masked else b""
    payload = recv_exact(conn, length) if length else b""
    if payload is None:
        return None

    if opcode == 8:
        return None
    if masked:
        payload = bytes(byte ^ mask[index % 4] for index, byte in enumerate(payload))
    return payload.decode("utf-8")


def send_ws(conn: socket.socket, payload: Any) -> None:
    body = json.dumps(payload).encode("utf-8")
    header = bytearray([0x81])
    if len(body) < 126:
        header.append(len(body))
    elif len(body) <= 0xFFFF:
        header.extend([126])
        header.extend(struct.pack("!H", len(body)))
    else:
        header.extend([127])
        header.extend(struct.pack("!Q", len(body)))
    conn.sendall(bytes(header) + body)


def handle_websocket(conn: socket.socket, address: tuple[str, int]) -> None:
    print(f"[ws] client connected: {address}")
    try:
        if not websocket_accept(conn):
            return

        send_ws(conn, ready_payload())
        while True:
            raw = recv_ws(conn)
            if raw is None:
                break
            payload = json.loads(raw)
            print(f"[ws] payload={payload}")
            if isinstance(payload, dict):
                send_ws(conn, response_for(payload))
    except (ConnectionError, json.JSONDecodeError, OSError) as exc:
        print(f"[ws] closed with error: {exc}")
    finally:
        conn.close()
        print("[ws] client disconnected")


def run_websocket(
    host: str, port: int, started: queue.Queue[tuple[str, Exception | None]] | None = None
) -> None:
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        server.bind((host, port))
        server.listen()
    except Exception as exc:
        if started:
            started.put(("websocket", exc))
        raise

    if started:
        started.put(("websocket", None))
    print(f"[ws] listening on ws://{host}:{port}")
    print(server.proto)

    while True:
        conn, address = server.accept()
        threading.Thread(target=handle_websocket, args=(conn, address), daemon=True).start()


def main() -> None:
    parser = argparse.ArgumentParser(description="Simple local Discord RPC mock server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6463)
    parser.add_argument("--ipc-path", default="/tmp/discord-ipc-0")
    parser.add_argument("--no-ipc", action="store_true")
    parser.add_argument("--no-websocket", action="store_true")
    args = parser.parse_args()

    if args.no_ipc and args.no_websocket:
        raise SystemExit("nothing to run: both transports are disabled")

    threads: list[threading.Thread] = []
    started: queue.Queue[tuple[str, Exception | None]] = queue.Queue()
    if not args.no_ipc:
        threads.append(threading.Thread(target=run_ipc, args=(args.ipc_path, started), daemon=True))
    if not args.no_websocket:
        threads.append(threading.Thread(target=run_websocket, args=(args.host, args.port, started), daemon=True))

    for thread in threads:
        thread.start()

    for _ in threads:
        name, error = started.get()
        if error is not None:
            raise SystemExit(f"{name} failed to start: {error}")

    try:
        for thread in threads:
            thread.join()
    except KeyboardInterrupt:
        print("\nbye")


if __name__ == "__main__":
    main()
