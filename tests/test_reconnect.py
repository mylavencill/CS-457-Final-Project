#!/usr/bin/env python3
"""Automated check of stateful reconnection (CS 457 Sprint 5).

Starts server.py locally with a short grace period and drives it with raw
sockets. Usage: python3 test_reconnect.py
"""
import json
import socket
import struct
import subprocess
import sys
import time

PORT = 5077
GRACE = 3


def send(s, msg):
    s.sendall((json.dumps(msg) + "\n").encode())


class Conn:
    def __init__(self, name):
        self.sock = socket.create_connection(("127.0.0.1", PORT), timeout=3)
        self.buf = b""
        send(self.sock, {"msg_type": "CONNECT", "player_name": name})

    def read(self):
        while b"\n" not in self.buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                return None
            self.buf += chunk
        line, self.buf = self.buf.split(b"\n", 1)
        return json.loads(line)

    def read_until(self, msg_type):
        while True:
            m = self.read()
            if m is None or m["msg_type"] == msg_type:
                return m

    def move(self, role, r, c):
        send(self.sock, {"msg_type": "MOVE", "role": role, "row": r, "col": c})

    def reset_close(self):  # abrupt drop: TCP RST
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER,
                             struct.pack("ii", 1, 0))
        self.sock.close()


def check(label, cond):
    print(("PASS  " if cond else "FAIL  ") + label)
    if not cond:
        check.failed = True
check.failed = False


srv = subprocess.Popen([sys.executable, "server.py", "-p", str(PORT),
                        "-g", str(GRACE)], stdout=subprocess.PIPE, text=True)
time.sleep(1)
try:
    x = Conn("Alice"); x.read_until("LOBBY_WAIT")
    o = Conn("Bob");   o.read_until("GAME_START")
    x.read_until("GAME_START")
    x.read_until("STATE_UPDATE"); o.read_until("STATE_UPDATE")

    x.move("X", 1, 1); o.read_until("STATE_UPDATE"); x.read_until("STATE_UPDATE")
    o.move("O", 0, 0); st = x.read_until("STATE_UPDATE"); o.read_until("STATE_UPDATE")
    x.move("X", 2, 2); o.read_until("STATE_UPDATE"); x.read_until("STATE_UPDATE")
    # Board now: O at 0,0 ; X at 1,1 and 2,2 ; turn = O
    x.reset_close()
    note = o.read_until("STATE_UPDATE")
    check("opponent notified of disconnect (paused STATE_UPDATE)",
          note and note.get("paused") and "disconnected" in note["notice"])
    check("board preserved while held",
          note["board"][1][1] == "X" and note["board"][0][0] == "O")

    o.move("O", 0, 1)
    err = o.read_until("ERROR")
    check("moves rejected while paused", err and "paused" in err["error_message"])

    c = Conn("Carol")
    err = c.read_until("ERROR")
    check("third client cannot take the reserved seat", err is not None)

    h = Conn("Bob")
    err = h.read_until("ERROR")
    check("live alias cannot be hijacked", err and "in use" in err["error_message"])

    x2 = Conn("Alice")
    r = x2.read_until("STATE_RESUME")
    check("returning player gets STATE_RESUME", r is not None)
    check("resume role is X", r["assigned_role"] == "X")
    check("resume board identical", r["board"] == note["board"])
    check("resume turn identical", r["active_turn"] == note["active_turn"])
    r2 = o.read_until("STATE_RESUME")
    check("opponent also receives STATE_RESUME", r2 and r2["board"] == r["board"])

    o.move("O", 0, 1)
    u = x2.read_until("STATE_UPDATE")
    check("gameplay continues after resume", u and u["board"][0][1] == "O")

    # Grace expiry
    x2.reset_close()
    o.read_until("STATE_UPDATE")
    time.sleep(GRACE + 1.5)
    go = o.read_until("GAME_OVER")
    check("grace expiry -> FORFEIT for remaining player",
          go and go["reason"] == "FORFEIT" and go["winner"] == "O")
finally:
    srv.terminate()
    out = srv.communicate()[0]
    print("\n--- server log ---\n" + out)
sys.exit(1 if check.failed else 0)

