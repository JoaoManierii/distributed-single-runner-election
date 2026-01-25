# Distributed Single Runner Election

A distributed leader election system implementing the **Bully Algorithm** in pure Python.
Only the elected leader executes a periodic job ("single runner" pattern).

## Features

- **Bully Leader Election**: Nodes elect a leader using the classic Bully algorithm
- **Heartbeat-based Failure Detection**: Leader sends periodic heartbeats; followers detect failure via timeout
- **Single Runner Job Coordination**: Only the leader executes the periodic job
- **Pure Python**: Uses only Python 3.11+ standard library (no external dependencies)
- **Thread-based Concurrency**: Uses threading for concurrent operations

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                         Node                                │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────────────┐  │
│  │ TCP Server  │  │   Bully     │  │   Job Runner        │  │
│  │ (inbound)   │──│  Election   │──│   (leader only)     │  │
│  └─────────────┘  └─────────────┘  └─────────────────────┘  │
│         │               │                    │              │
│         │         ┌─────────────┐            │              │
│         └─────────│  Heartbeat  │────────────┘              │
│                   │  Monitor    │                           │
│                   └─────────────┘                           │
└─────────────────────────────────────────────────────────────┘
```

## Message Types (NDJSON Protocol)

Each message is a JSON object followed by `\n`:

| Type | Description |
|------|-------------|
| `HEARTBEAT` | Leader → Followers: "I'm alive" |
| `ELECTION` | Candidate → Higher nodes: "I'm starting election" |
| `OK` | Higher node → Candidate: "I'm alive, wait for me" |
| `COORDINATOR` | New leader → All: "I'm the new leader" |
| `PING` | Health check (reserved for future use) |

## Bully Algorithm (Step by Step)

Core rule: the highest `node_id` wins.

### When an election starts
- Startup (after a short jitter), or
- Heartbeat timeout (leader suspected down)

### Candidate flow (local node)
1. Send `ELECTION` to all higher-id peers.
2. If no `OK` arrives within `election_timeout`: become leader and broadcast `COORDINATOR`.
3. If an `OK` arrives: wait for `COORDINATOR`. If it never arrives within `election_timeout`, restart the election.

### Incoming message handling
| Incoming message | Condition | Local action |
|------------------|-----------|--------------|
| `ELECTION` | `sender_id < my_id` | Reply `OK` and start my own election |
| `OK` | `sender_id > my_id` | Mark higher node alive; keep waiting for `COORDINATOR` |
| `COORDINATOR` | any | Accept `leader_id` and become `FOLLOWER` |

### State transitions (simplified)
```
FOLLOWER  --heartbeat timeout--> CANDIDATE
CANDIDATE --no OK--> LEADER
CANDIDATE --OK received--> CANDIDATE (wait COORDINATOR)
CANDIDATE --COORDINATOR--> FOLLOWER
LEADER    --ELECTION from lower--> send OK + start election
```

Note: In this implementation, receiving `OK` resets the election timer while waiting for `COORDINATOR`.

## Requirements

- Python 3.11+
- No external dependencies (standard library only)

## Project Structure

```
src/
├── __init__.py
├── main.py              # CLI entry point and orchestration
├── config.py            # Configuration parsing
├── models.py            # Data classes (Peer, NodeConfig, Message, NodeState)
├── protocol.py          # NDJSON message serialization
├── networking/
│   ├── __init__.py
│   ├── server.py        # TCP server for incoming connections
│   └── client.py        # TCP client for outgoing messages
├── election/
│   ├── __init__.py
│   ├── bully.py         # Bully election algorithm
│   └── heartbeat.py     # Heartbeat sender and monitor
├── job/
│   ├── __init__.py
│   └── single_runner.py # Leader-only job execution
└── utils/
    ├── __init__.py
    ├── log.py           # Logging configuration
    └── time.py          # Time utilities
```

## Running Multiple Nodes Locally

### Example: 3-Node Cluster

Open 3 terminals and run:

**Terminal 1 (Node 1):**
```bash
python -m src.main \
    --node-id 1 \
    --host 127.0.0.1 \
    --port 5001 \
    --peers "2:127.0.0.1:5002,3:127.0.0.1:5003" \
    --heartbeat-interval 2.0 \
    --heartbeat-timeout 6.0 \
    --election-timeout 5.0 \
    --job-interval 3.0
```

**Terminal 2 (Node 2):**
```bash
python -m src.main \
    --node-id 2 \
    --host 127.0.0.1 \
    --port 5002 \
    --peers "1:127.0.0.1:5001,3:127.0.0.1:5003" \
    --heartbeat-interval 2.0 \
    --heartbeat-timeout 6.0 \
    --election-timeout 5.0 \
    --job-interval 3.0
```

**Terminal 3 (Node 3):**
```bash
python -m src.main \
    --node-id 3 \
    --host 127.0.0.1 \
    --port 5003 \
    --peers "1:127.0.0.1:5001,2:127.0.0.1:5002" \
    --heartbeat-interval 2.0 \
    --heartbeat-timeout 6.0 \
    --election-timeout 5.0 \
    --job-interval 3.0
```

### Windows PowerShell (single line):

```powershell
# Node 1
python -m src.main --node-id 1 --host 127.0.0.1 --port 5001 --peers "2:127.0.0.1:5002,3:127.0.0.1:5003"

# Node 2
python -m src.main --node-id 2 --host 127.0.0.1 --port 5002 --peers "1:127.0.0.1:5001,3:127.0.0.1:5003"

# Node 3
python -m src.main --node-id 3 --host 127.0.0.1 --port 5003 --peers "1:127.0.0.1:5001,2:127.0.0.1:5002"
```

## Behavior

1. **Startup**: Each node starts and waits a random delay (0-0.5s jitter) before triggering an election
2. **Election**: Nodes use Bully algorithm; highest node_id wins
3. **Leader Role**: The leader:
   - Sends heartbeats to all followers every `heartbeat_interval` seconds
   - Runs the periodic job every `job_interval` seconds
4. **Failure Detection**: If a follower doesn't receive a heartbeat within `heartbeat_timeout`, it starts a new election
5. **Graceful Shutdown**: Press Ctrl+C to stop a node cleanly

## Configuration Options

| Flag | Default | Description |
|------|---------|-------------|
| `--node-id` | (required) | Unique integer ID for this node |
| `--host` | `127.0.0.1` | Host to bind the TCP server |
| `--port` | (required) | Port to bind the TCP server |
| `--peers` | (required) | Comma-separated peer list: `id:host:port,...` |
| `--heartbeat-interval` | `2.0` | Seconds between leader heartbeats |
| `--heartbeat-timeout` | `6.0` | Seconds before follower suspects leader down |
| `--election-timeout` | `5.0` | Seconds to wait for OK/COORDINATOR during election |
| `--job-interval` | `5.0` | Seconds between job executions (leader only) |

## TODOs / Future Improvements

- [ ] Persistent TCP connections (connection pooling)
- [ ] Handle network partitions gracefully
- [ ] Implement better failure detector (phi accrual, etc.)
- [ ] Add terms/epochs for consistency
- [ ] Add message acknowledgments
- [ ] Implement graceful leadership transfer
- [ ] Add metrics and health endpoints
- [ ] Docker/containerization support
- [ ] Unit and integration tests

## License

See LICENSE file.
