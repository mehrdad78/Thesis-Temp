"""
noop_agent.py — Frozen no-migration baseline agent.

Listens on TCP port 5000 (same as ppo.py) but always responds with action=NOOP
(empty migrations list). Used to produce the correct no-migration control run
that shares the exact same Go-side code path as AERO-Plus.

Launch before the Go supervisor, just like ppo.py:
    python supervisor/noop_agent.py

The agent handles multiple sequential emulator connections so one process can
serve repeated seed runs without restart.

Environment variables honoured:
    AERO_NOOP_PORT  — override listen port (default 5000)
"""

import json
import os
import socket
import sys
import time

HOST = "127.0.0.1"
PORT = int(os.environ.get("AERO_NOOP_PORT", "5000"))

NOOP_REPLY = json.dumps({"type": "action", "epoch": 0, "migrations": []}) + "\n"


def serve_one(conn: socket.socket) -> None:
    """Handle a single emulator connection until it closes."""
    reader = conn.makefile("rb")
    epoch = 0
    try:
        while True:
            line = reader.readline()
            if not line:
                print(f"[noop] connection closed after {epoch} epochs")
                break
            try:
                msg = json.loads(line.decode("utf-8").strip())
            except json.JSONDecodeError:
                print(f"[noop] bad JSON, skipping")
                continue

            msg_type = msg.get("type", "")
            if msg_type == "done":
                print(f"[noop] received 'done' after {epoch} epochs")
                break
            if msg_type != "state":
                print(f"[noop] unexpected message type={msg_type!r}")
                continue

            epoch += 1
            u_t = msg.get("u_t", 0.0)
            total_tx = msg.get("total_tx", 0)
            phase = msg.get("phase", "?")
            print(f"[noop] epoch={epoch} u_t={u_t:.4f} total_tx={total_tx} phase={phase} -> NOOP")

            reply = json.dumps({
                "type": "action",
                "epoch": epoch,
                "migrations": [],
            }) + "\n"
            conn.sendall(reply.encode("utf-8"))
    except (ConnectionResetError, BrokenPipeError, OSError) as exc:
        print(f"[noop] connection error: {exc}")
    finally:
        reader.close()
        conn.close()


def main() -> None:
    print(f"[noop] AERO no-migration baseline agent listening on {HOST}:{PORT}")
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((HOST, PORT))
    srv.listen(1)

    connection_count = 0
    try:
        while True:
            print(f"[noop] waiting for supervisor connection #{connection_count + 1}…")
            conn, addr = srv.accept()
            connection_count += 1
            print(f"[noop] supervisor connected from {addr}")
            serve_one(conn)
            print(f"[noop] connection #{connection_count} finished; total epochs served so far")
    except KeyboardInterrupt:
        print("[noop] shutting down")
    finally:
        srv.close()


if __name__ == "__main__":
    main()
