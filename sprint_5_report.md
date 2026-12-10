# Sprint 5 Report: Link Degradation Testing, Stateful Reconnection & Architectural Retrospective

**Course:** CS 457 – Computer Networks
**Author:** Myla Vencill
**Date:** December 2026
**Repository:** https://github.com/mylavencill/CS-457-Final-Project

---

## Part A: Impairment & Stateful Reconnection Testing

### 1. CML Link Condition Parameters

Impairment was applied to the **R1 `Gi0/3` ↔ `mv-Server` `eth0`** link, so all client-server game traffic crossing R1 experiences it.

1. Latency: 150 ms
2. Jitter: 20 ms
3. Packet Loss Rate = 7%

![CML link condition](screenshots/cml_link_condition.png)


### 2. Wireshark Link Degradation Analysis

#### TCP Retransmissions (`tcp.analysis.retransmission`)

![Retransmissions](screenshots/wireshark_retransmissions.png)


#### Duplicate ACKs and Out-of-Order Delivery 

![Duplicate ACKs](screenshots/wireshark_dupacks.png)



#### Timeouts and RTT / Delay Analysis

![RTT graph](screenshots/wireshark_rtt_delay.png)


### 3. Stateful Disconnect & Reconnect Testing

#### Design

1. **Detection:** Each client handler catches `ConnectionResetError`, `BrokenPipeError`, and a zero-byte `recv()` (clean close). It never lets these propagate to the main server loop.
2. **State preservation:** The player is marked `TEMPORARILY_DISCONNECTED`. The game room is **not** destroyed. The board grid, scores, and active turn stay in server memory, protected by a lock.
3. **Grace timer:** A 60-second timer starts. If it expires with no reconnect, the game is ended and the room cleaned up, and the opponent is notified.
4. **Opponent notification:** The remaining player receives a `STATE_UPDATE` such as `"Player X disconnected. Waiting for reconnect..."`.
5. **Reconnection handshake:** A client started with the same alias sends `CONNECT`. The server finds the alias in a disconnected session, rebinds the new socket to that player, cancels the grace timer, and sends `STATE_RESUME` (board, scores, turn) to both players.
6. **Anti-hijack check:** A reconnect is only accepted if that alias is currently in the `TEMPORARILY_DISCONNECTED` state. If the alias is held by a live connection, the server rejects it with an error message. An alias that belongs to a live connection is rejected ("name already in use"), and while a seat is held, any other alias is rejected too. Limitation: the alias is the only credential, so someone who knows it could claim the seat during the grace window. A per-session token would fix this.

State machine addition:

```
IN_GAME --(socket error)--> TEMPORARILY_DISCONNECTED --(CONNECT same alias)--> IN_GAME
                                         |
                                  (60 s timeout)
                                         v
                                  GAME_ABANDONED
```

#### Console Logs

**Server console, disconnect detected and state preserved:**

```text
[SERVER] Connection error on 192.168.10.2:51554: ConnectionResetError: [Errno 104] Connection reset by peer
[SERVER] 'Alice' (X) connection lost (ConnectionResetError) -> TEMPORARILY_DISCONNECTED; holding game state for 60s
[SERVER] State held in memory: board=[['', '', ''], ['', '', ''], ['', '', '']] scores={'X': 0, 'O': 0} turn=X
```

**Client 2 console, opponent notified:**

```text
[NOTICE] Alice (X) disconnected. Waiting up to 60s for reconnect...
```

**Client 1 console, reconnect and `STATE_RESUME`:**

```text
Enter your player name: Alice
Connected to server.vencill.edu (192.168.20.100:5000)

=== Game Resumed ===
You are X. Opponent: Bob
[NOTICE] Alice (X) reconnected. Game resumed.
```

**Server console, re-attachment:**

```text
[SERVER] Connection error on 192.168.10.2:47598: ConnectionResetError: [Errno 104] Connection reset by peer
[SERVER] 'Alice' (X) connection lost (ConnectionResetError) -> TEMPORARILY_DISCONNECTED; holding game state for 60s
[SERVER] State held in memory: board=[['', '', ''], ['', '', ''], ['', '', '']] scores={'X': 1, 'O': 0} turn=X
[SERVER] Connection from 192.168.10.2:57966
[SERVER] 'Alice' (X) reconnected; new socket re-bound to the active session; grace timer cancelled
```

#### Succesful State Resumption

![Succesful State Resumption](screenshots/state_comparison.png)

---

## Part B: Architectural Choices & Project Retrospective

### B.1 Concurrency Model: Threads vs. Selectors

**Choice:** One thread per client connection (`threading.Thread`), with a single `threading.Lock` (`game_state_lock`) around all shared game state.

**Rationale:**
- The game is turn-based with 2 players per match. Blocking `recv()` in a thread per client makes each handler's code linear and easy to read: receive, validate, update, respond.
- Python's GIL doesn't matter here because the workload is I/O-bound, not CPU-bound. Threads spend nearly all their time blocked on sockets.
- Per-connection threads isolate failures. An exception in one handler (such as a `ConnectionResetError`) is caught in that thread and doesn't stall the others.
- Per-connection state (alias, socket, buffer) lives naturally in the handler's local scope.
- The grace-period reconnect timer is naturally expressed as a `threading.Timer` or a timestamp checked by a cleanup thread.

**Trade-offs evaluated:**

| Criterion | Threads (`threading`) | Selectors (`selectors`) |
|---|---|---|
| Resource overhead | Each thread has its own stack (typically ~8 MB virtual). Fine for dozens of clients, costly for thousands. | A single thread. Very low overhead per connection. |
| Context switching | OS-scheduled, with some cost under many threads. | None between connections. The event loop is cooperative. |
| Synchronization | Needs locks (`threading.Lock`) around the shared board, scores, and turn to prevent races. Risk of deadlock if lock order is inconsistent. | Single-threaded, so there are no data races by design. |
| State isolation | Per-thread locals are easy, but shared game state needs care. | Per-connection state must be explicitly stored (for example in `key.data`). |
| Code complexity | Simple, sequential handler logic. | State-machine style code. Partial reads and writes must be handled explicitly. |
| Blocking behaviour | One slow client blocks only its own thread. | One blocking call stalls everybody, so everything must be non-blocking. |
| Scalability | Limited by thread count. | Scales to many more idle connections. |

**Why it fits this project:** The scale is small (2 players per game, a handful of games). Threading's simplicity and failure isolation outweighed the scalability benefits of selectors. The cost was explicit locking on the shared session table. The one lock guards the board, active turn, scores, connected sockets, player names, the FSM state, and the held (disconnected) seats. All socket sends happen while it is held, so two threads can never interleave bytes on one socket.

**If a larger player base were required**, I would move to `selectors` (or `asyncio`) to avoid the per-thread memory cost and remove lock contention.

*Note if you used selectors:* Reverse the rationale. Argue for a single-threaded event loop (no locks, low overhead, deterministic state updates), and list the cost as harder-to-read, state-machine-style code and the need for non-blocking sockets and per-connection buffers.

### B.2 Library Choices & Rationale

> Matches the imports in `server.py` and `client.py`.

| Library | Purpose in this project | Why chosen |
|---|---|---|
| `socket` | TCP endpoints: `bind`/`listen`/`accept`/`connect`, `gethostbyname` for DNS resolution, `SO_REUSEADDR`, `SO_LINGER` (client reset on Ctrl+C) | Standard low-level API required by the assignment |
| `argparse` | CLI flags: server `-p` (and optional `-g` grace seconds), client `-i` hostname and `-p` port, with port-range validation | Self-documenting CLI with automatic `-h` and validation |
| `threading` | One thread per client, a single `Lock` guarding all game state, and `Timer` for the 60 s reconnect grace period | Simple concurrency for I/O-bound work; `Timer` gives a non-blocking countdown |
| `json` | Encoding and decoding newline-delimited protocol messages | Human-readable in Wireshark, easy to validate |
| `struct` | Packs the `SO_LINGER` option on the client so Ctrl+C sends a TCP RST | Needed to mimic an abrupt link drop |
| `sys` | Exit codes on DNS/connect/bind failure | Clean failure handling |

**Message framing note:** TCP is a byte stream, so one `send()` doesn't equal one `recv()`. Each message is one JSON object terminated by `\n`; a `LineReader` buffers `recv()` chunks and splits on newlines. This matters especially under packet loss and retransmission, where segments arrive late and merged.

### B.3 Project Retrospective

#### What Went Right
- **Protocol clarity:** A small, well-defined message set with clear types: CONNECT, MOVE, STATE_UPDATE, STATE_RESUME, ERROR.
- **Network design:** One-router, three-subnet topology with DHCP and DNS on R1 worked as designed, and name-based discovery via `server.vencill.edu` kept hardcoded IPs out of the client.
- **Resilience:** The server survives abrupt disconnects, holds state, and resumes play. TCP reliability masked 5–10% loss from the game logic.
- **Layered verification:** Wireshark traces at each sprint (DHCP DORA, DNS, application protocol, degradation) gave evidence for each layer.

#### What Could Be Improved
- **Roadblocks:** Getting code onto CML nodes, getting nodes set up exactly right.
- **Alternative designs considered:** `selectors`/`asyncio`, UDP with custom reliability, or a database for persistent state.
- **Performance:** Under impairment, each lost segment costs an RTO wait. Options include `TCP_NODELAY` to avoid Nagle delay on tiny messages, application-level heartbeats for faster dead-peer detection, and smaller messages.
- **Security:** The alias alone identifies a returning player, so anyone who knows it can take the seat during the grace period. A per-session token issued at join time and presented at reconnect would fix this.
- **Persistence:** State lives only in RAM, so a server restart loses all games. Fix by serializing sessions to disk.
- **Testing:** Add automated tests with simulated disconnects instead of manual-only testing.

---

