#!/usr/bin/env python3
"""Transport stress helper for the Sprint 5 degraded-link capture.

Normal turn-based play puts only ONE small TCP segment in flight at a time,
so a single loss can only ever cause a timeout retransmission, never
duplicate ACKs. Duplicate ACKs need several segments in flight when one is
lost. This tool speaks the real game protocol (CONNECT, then a stream of
MOVE messages) at a fast, steady rate. The server answers each one with an
ERROR (e.g. "Game is not in progress."), producing a stream of small
segments in both directions.

Run it while the lobby is empty (before/after your normal game):
    python3 burst_test.py -i server.vencill.edu -p 8080 -n 200 -d 0.02
"""
import argparse
import json
import socket
import time


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("-i", "--hostname", required=True)
    ap.add_argument("-p", "--port", type=int, required=True)
    ap.add_argument("-n", "--count", type=int, default=200,
                    help="MOVE messages to send (default 200)")
    ap.add_argument("-d", "--delay", type=float, default=0.02,
                    help="seconds between messages (default 0.02)")
    ap.add_argument("-a", "--alias", default="BurstTest")
    args = ap.parse_args()

    ip = socket.gethostbyname(args.hostname)          # uses DNS
    sock = socket.create_connection((ip, args.port), timeout=5)
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    sock.sendall((json.dumps({"msg_type": "CONNECT",
                              "player_name": args.alias}) + "\n").encode())
    print(f"Connected to {args.hostname} ({ip}); sending {args.count} MOVEs")
    sock.settimeout(0.001)
    received = 0
    start = time.time()
    for i in range(args.count):
        msg = {"msg_type": "MOVE", "role": "X", "row": i % 3, "col": i % 3}
        sock.sendall((json.dumps(msg) + "\n").encode())
        time.sleep(args.delay)
        try:                                # drain replies as they arrive
            received += sock.recv(65536).count(b"\n")
        except (socket.timeout, BlockingIOError):
            pass
    sock.settimeout(3)                      # let late replies finish
    try:
        while True:
            chunk = sock.recv(65536)
            if not chunk:
                break
            received += chunk.count(b"\n")
    except socket.timeout:
        pass
    print(f"Done in {time.time() - start:.1f}s; server replies counted: "
          f"{received}")
    sock.close()


if __name__ == "__main__":
    main()
