# SDLE (Sistemas Distribuídos de Larga Escala) 2025/2026

> This repository contains the practical assignment for the **`Large Scale Distributed Systems`** course in the **`Master's in Informatics and Computing Engineering (MEIC)`** at **`FEUP (Faculdade de Engenharia da Universidade do Porto)`**, academic year 2025/2026.
>
> The project implements a **distributed shopping list** system where multiple clients can concurrently read and update shared lists with **eventual consistency**. Lists are partitioned across a cluster of servers using **consistent hashing** (SHA-256) and replicated to the next nodes on the ring. Concurrency is handled with a **CRDT** based on **Last-Writer-Wins (LWW) registers** organized in an **LWW-Map**, so that concurrent updates from different clients converge deterministically without coordination. The system is built on **ZeroMQ** (ROUTER/DEALER/REQ/REP/PUB/SUB sockets) for message passing, **SQLite** for local persistence on both clients and servers, and an additional **FastAPI** web frontend for interacting with lists. A proxy routes client requests to the primary server for a given list and performs a **fan-out/fan-in** read to gather and merge replicas, while servers exchange **gossip** messages for failure detection and topology reconciliation, and a background worker handles replication handoff.

**Final Grade:** ~17/20

## Group members:
1. Alexandre Santos
2. Francisco Mendonça
3. Isabel Silva

---

## SDLE Second Assignment - Distributed Shopping List with Consistent Hashing

### Quick Start (3 Terminals)

#### Terminal 1: Start Proxy
```bash
cd src
python proxy.py
```

Expected: Shows "Proxy running"

#### Terminal 2: Start Server 
```bash
cd src
python server.py <port>
```

Expected: Starts a new server and registers in the hashring

#### Terminal 3: Start Client
```bash
cd src
python client.py <client_id> test
```
Expected: Just for testing some hard-coded requests
---

### Complete start
To facilitate setup, we have a `Makefile` to begin the default operations

#### Terminal 1: Start Proxy
Start primary proxy
```bash
cd src
make run-proxy
```
#### Terminal 2: Start Servers
Start 5 servers in different terminal windows (ports 3500..3504)
```bash
cd src
make launch_servers
```
You can also use: (does exactly the same thing)
```bash
cd src
./launch_servers.bat
```
**NOTE**: This is a script for Windows, for other OS might be necessary creating all servers manually

#### Terminal 3: Start Client
Start the Client UI of a specific client_id and specific port
```bash
cd src
make run-client CLIENT_ID=<client_id=1> PORT=<port=8000>
```
**NOTE**: Requires fastapi, pydantic and uvicorn. To install run:
```bash
cd src
pip install -r requirements.txt
```

### Architecture

```
CLIENT 
    ↓ (sends list_id + CRDT)
PROXY (5559 or 5558-backup)
    ↓ (routes based on SHA-256 hash)
SERVERS (3500-3504, connected to 5561)
```
![Model](./doc/sdle_model.png)
---

### Database Structure

Each server and client has its own SQLite database:
```
data/
├── client/
    ├── client_1.db
    ├── client_2.db
    ├── client_3.db
├── server/
    ├── server_3500.db    # Lists routed to 3500
    ├── server_3501.db    # Lists routed to 3501
    ├── server_3502.db    # Lists routed to 3502
...
```