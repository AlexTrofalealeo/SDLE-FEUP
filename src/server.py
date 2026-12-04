#
#   Server that registers with HashRing and stores shopping lists
#   Binds to port tcp://*:xxxx and Proxy connects
#
import copy
import zmq
import json
import sys
import os
import sqlite3
import time
from crdt import LWWMap, LWWRegister, Item, ShopList
from server_background import BackgroundWorker

REGISTER_PORT = "tcp://localhost:5560"
PUB_PORT = "tcp://localhost:5561"
DEAD_THRESHOLD = 20  # Reduced from 5 to 3 seconds for faster detection

class ShoppingListServer:
    def __init__(self, port=None):
        self.port = port
        self.context = zmq.Context()
        
        # Socket to receive messages from Proxy
        self.socket = self.context.socket(zmq.REP)

        # Socket to receive replication messages from other Servers
        self.rep_socket = self.context.socket(zmq.ROUTER)

        # Socket to receive topology updates from the Proxy
        self.sub = self.context.socket(zmq.SUB)
        self.sub.connect(PUB_PORT)
        self.sub.setsockopt(zmq.SUBSCRIBE, b"")

        try:
            # Bind to the server's assigned port so Proxy can connect directly
            self.socket.bind(f"tcp://*:{self.port}")

            # Bind to the server's assigned port + 1000 so other Servers can connect directly
            self.rep_socket.bind(f"tcp://*:{self.port+1000}")

            print(f"✓ Server bound to specified port {port}")
        except zmq.ZMQError as e:
            self.socket.close()
            self.rep_socket.close()
            if e.errno == 100:
                if port > 3500 and port < 3510: # Just to try to keep some sequence on the server ports
                    print(f"✗ Port {port} in use — trying {port+1}")
                    self.socket, self.rep_socket, self.port = find_available_port(self.context, port+1)
                else:
                    print(f"✗ Port {port} in use — trying {3500}")
                    self.socket, self.rep_socket, self.port = find_available_port(self.context)
            else:
                raise e        
            
        # Socket to register with hashring (created but not connected yet)
        self.reg_socket = None
        
        # Gossip infrastructure
        self.server_view = {}  # {port: {"last_seen": timestamp, "alive": bool, "gossip_requested_at": timestamp or None}}

        # Info received upon Registration
        self.ring: tuple = None # Hashring
        self.hash = None # Server Hash
        self.num_replicas = None # Number of servers to send replicas (each list should be in num_replicas+1 servers)
        
        # Background worker for replication and gossip
        self.background = None
        
        # Initialize database
        self.init_database()
    
    def init_database(self):
        db_dir = f"data/server"
        os.makedirs(db_dir, exist_ok=True)
        
        # Initialize SQLite db
        db_path = f"{db_dir}/server_{self.port}.db"
        self.db_path = db_path
        
        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.cursor = self.conn.cursor()

        if os.stat(db_path).st_size == 0:
            schema_file = "data/database_schema.sql"
            if not os.path.exists(schema_file):
                raise FileNotFoundError(f"{schema_file} not found")

            with open(schema_file, "r", encoding="utf-8") as f:
                schema_sql = f.read()

            self.cursor.executescript(schema_sql)
            self.conn.commit()

            print(f"✓ Server {self.port}: Initialized SQLite DB at {db_path}")
        else:
            print(f"✓ Server {self.port}: Connected to existing SQLite DB at {db_path}")

    # Inspired in ZeroMQ's guide: "Getting an Out-of-Band Snapshot" 
    # https://zguide.zeromq.org/docs/chapter5/#Getting-an-Out-of-Band-Snapshot
    def register_with_hashring(self, retry: bool = False):
        try:
            # Create and connect socket
            if not retry:
                self.reg_socket = self.context.socket(zmq.DEALER)
                self.reg_socket.setsockopt(zmq.LINGER, 0)
                self.reg_socket.setsockopt(zmq.RCVTIMEO, 5000)
                self.reg_socket.connect(REGISTER_PORT)
            
            # Send registration message
            self.reg_socket.send_json({
                "action": "REGISTER",
                "port": str(self.port)
            })
            
            # Receive response
            response = self.reg_socket.recv_json()
            
            if response.get("status") == "OK":
                self.hash = response.get("hash")
                self.ring = tuple(response.get("ring", []))
                self.num_replicas = response.get("num_replicas")
                print(f"[SERVER {self.port}] ✓ Successfully registered with HashRing")
                print(f"[SERVER {self.port}] ✓ Hash = {self.hash}")
                print(f"[SERVER {self.port}] ✓ HashRing rebalancing complete - topology now has {len(self.ring)} servers\n")
                print(f"[SERVER {self.port}] All servers in ring: {self.ring}")
                for server in self.ring:
                    self.server_view[server["port"]] = {"last_seen": time.time(), "alive": True, "gossip_requested_at": None}
                print(f"[SERVER {self.port}] Server view initialized: {self.server_view}")

                # Start background worker
                if not retry:
                    self.background = BackgroundWorker(
                        port=self.port,
                        ring=self.ring,
                        num_replicas=self.num_replicas,
                        server_view=self.server_view.copy()
                    )
                    self.background.start()

                return True
            else:
                print(f"✗ Server {self.port}: Registration failed - {response}")
                return False
        
        except Exception as e:
            print(f"✗ Server {self.port}: Cannot connect to Proxy at {REGISTER_PORT}")
            print(f"  Error: {e}")
            return False
    
    def deregister_from_hashring(self):
        """Notify HashRing that this server is leaving"""
        try:
            # Create and connect socket
            reg_socket = self.context.socket(zmq.DEALER)
            reg_socket.setsockopt(zmq.LINGER, 0)
            reg_socket.setsockopt(zmq.RCVTIMEO, 5000)
            reg_socket.connect(REGISTER_PORT)
            
            # Send deregistration message
            reg_socket.send_json({
                "action": "DEREGISTER",
                "port": str(self.port)
            })
            
            # Receive response
            response = reg_socket.recv_json()
            
            if response.get("status") == "OK":
                self.background.stop() # Stop background worker
                print(f"\n✓ Server {self.port}: Successfully deregistered from HashRing")
                print(f"✓ HashRing rebalancing complete - topology now has {len(response.get('ring', []))} servers")
                return True
            else:
                print(f"✗ Server {self.port}: Deregistration failed - {response}")
                return False
        
        except Exception as e:
            print(f"✗ Server {self.port}: Cannot connect to Proxy for deregistration")
            print(f"  Error: {e}")
            return False
        
        finally:
            # Always close the socket
            try:
                reg_socket.close()
            except:
                pass
    
    def handle_topology_update(self, payload):
        """Handle topology update from Proxy"""
        event = payload.get("event")
        total_servers = payload.get("total_servers")
        port = payload.get("port")
        self.ring = tuple(payload.get("ring", []))
        
        print(f"\n[SERVER {self.port}] ← TOPOLOGY_UPDATE received: event={event}, port={port}, total_servers={total_servers}", flush=True)
        
        # Initialize all new servers as alive
        server_ports = []
        for server in self.ring:
            server_ports.append(server["port"])
            if server["port"] not in self.server_view:
                self.server_view[server["port"]] = {"last_seen": time.time(), "alive": True, "gossip_requested_at": None}
            else:
                # Keep existing state for servers that were already tracked
                self.server_view[server["port"]]["alive"] = True
                if "gossip_requested_at" not in self.server_view[server["port"]]:
                    self.server_view[server["port"]]["gossip_requested_at"] = None
        
        # Remove servers that are no longer in the ring
        servers_to_remove = [s for s in self.server_view.keys() if s not in server_ports]
        for s in servers_to_remove:
            print(f"[SERVER {self.port}] ✓ Removing deregistered server from view: {s}", flush=True)
            del self.server_view[s]

        # Update background worker ring
        self.background.enqueue_action({
            "action": "TOPOLOGY",
            "ring": self.ring,
            "server_view": self.server_view.copy(),
        })
        
        update_msg = f"\r\033[K✓ HashRing rebalancing complete - topology now has {total_servers} servers"
        print(update_msg, end='\n', flush=True)
        print(f"[SERVER {self.port}] Updated server list: {self.ring}\n", flush=True)
    
    def handle_request(self, payload):
        action = payload.get("action")

        if action == "UPSERT":
            list_id = payload.get("list_id") or payload.get("id")
            list_name = payload.get("crdt").get("list_name")
            incoming_map_dict = payload.get("crdt").get("list") or {}
            
            if not list_id:
                print(f"\n[SERVER {self.port}] ✓ UPSERT failed: missing list_id...\n")
                return {"status": "ERROR", "message": "Missing list_id"}

            # Deserialize incoming CRDT map
            try:
                incoming_map = LWWMap.from_dict(incoming_map_dict) if isinstance(incoming_map_dict, dict) else LWWMap()
            except Exception as e:
                print(f"\n[SERVER {self.port}] ✓ UPSERT failed: Invalid CRDT payload: {e}...\n")
                return {"status": "ERROR", "message": f"Invalid CRDT payload: {e}"}

            existing_map = self.get_local_list(list_id)
            if existing_map is None:
                existing_map = LWWMap()

            existing_map.merge(incoming_map)

            shop_list = ShopList(list_id, existing_map, list_name)
            # Persist merged map
            self.persist_map(shop_list)

            self.replicate(shop_list)

            print(f"\n[SERVER {self.port}] ✓ UPSERT merged and stored: list_id={list_id[:8]}...")
            return {"status": "OK", "action": "UPSERT", "list_id": list_id, "data": shop_list.to_dict()}

        elif action == "GET":
            list_id = payload.get("list_id") or payload.get("id")
            if not list_id:
                return {"status": "ERROR", "message": "Missing list_id"}
            
            self.cursor.execute("SELECT id, name FROM List WHERE id = ?", (list_id,))
            row = self.cursor.fetchone()
            
            if row:
                list_id, list_name = row

                # Reconstruct map from Item rows
                self.cursor.execute("SELECT name, target_qty, acquired_qty, timestamp, client_id, deleted FROM Item WHERE list_id = ?", (list_id,))
                rows = self.cursor.fetchall()

                crdt_map = LWWMap()
                for name, target_qty, acquired_qty, timestamp, client_id_db, deleted in rows:
                    crdt_map.state[name] = LWWRegister(Item(name, target_qty, acquired_qty), timestamp, client_id_db, deleted)

                shop_list = ShopList(list_id, crdt_map, list_name)

                print(f"\n[SERVER {self.port}] ✓ GET received: list_id={list_id[:8]}...\n")
                return {
                    "status": "OK", 
                    "action": "GET", 
                    "readquest_id": payload.get("readquest_id"), 
                    "list_id": list_id, 
                    "data": shop_list.to_dict()
                    }
                

            print(f"\n[SERVER {self.port}] ✗ GET: list_id={list_id}... NOT FOUND\n")
            return {"status": "NOT_FOUND", "list_id": list_id}

        else:
            return {"status": "ERROR", "message": "Unknown action"}

    def get_local_list(self, list_id):
        # Try to load from local DB
        self.cursor.execute("SELECT id FROM List WHERE id = ?", 
                            (list_id,))
        row = self.cursor.fetchone()
        if not row:
            return None

        crdt_map = LWWMap()
        self.cursor.execute(
            "SELECT name, target_qty, acquired_qty, timestamp, client_id, deleted FROM Item WHERE list_id = ?",
            (list_id,)
        )
        for name, target_qty, acquired_qty, timestamp, client_id_db, deleted in self.cursor.fetchall():
            crdt_map.state[name] = LWWRegister(Item(name, target_qty, acquired_qty), timestamp, client_id_db, deleted)

        return crdt_map

    def persist_map(self, shop_list: ShopList):

        # Ensure List exists
        self.cursor.execute(
            """
            INSERT OR IGNORE INTO List (id, name)
            VALUES (?, ?)
            """,
            (shop_list.id, shop_list.name),
        )
        
        # Get all item names currently in the DB for this list
        self.cursor.execute("SELECT name FROM Item WHERE list_id = ?", (shop_list.id,))
        db_items = {row[0] for row in self.cursor.fetchall()}
        # Delete items in DB that are no longer in the CRDT
        crdt_items = set(shop_list.list.state.keys())
        to_delete = db_items - crdt_items
        for name in to_delete:
            self.cursor.execute("DELETE FROM Item WHERE list_id = ? AND name = ?", (shop_list.id, name))

        # Persist Items
        params = []
        for name, reg in shop_list.list.state.items():
            ts = reg.state.get("timestamp")
            peer = reg.state.get("peer_id")
            val = reg.state.get("value")
            deleted = reg.state.get("deleted")

            if hasattr(val, "to_dict"):
                item_obj = val
            elif isinstance(val, dict):
                item_obj = Item.from_dict(val)
            else:
                continue

            params.append((item_obj.name, shop_list.id, item_obj.target_qty, item_obj.acquired_qty, ts, peer, deleted))

        if params:
            self.cursor.executemany(
                "INSERT OR REPLACE INTO Item (name, list_id, target_qty, acquired_qty, timestamp, client_id, deleted) VALUES (?, ?, ?, ?, ?, ?, ?)",
                params
            )
        self.conn.commit()

    def replicate(self, shop_list: ShopList):
        if not self.ring:
            return
        
        self.background.enqueue_action({
            "action": "REPLICATE",
            "list": shop_list.to_dict(),
        })

    def handle_gossip_message(self, payload):
        sender = payload.get("sender")
        timestamp = payload.get("timestamp")
        
        if sender:
            if sender in self.server_view:
                print(f"[SERVER {self.port}] [GOSSIP] Received. Server {sender} is alive", flush=True)
                self.server_view[sender]["last_seen"] = time.time()
                self.server_view[sender]["alive"] = True
                self.server_view[sender]["gossip_requested_at"] = None
            else: 
                ring_ports = {n["port"] for n in self.ring}
                if sender not in ring_ports: # Received GOSSIP from unregistered server (probably due to temporary unavailability)
                    print(f"[SERVER {self.port}] Gossip from unknown server {sender}",flush=True)

                    # Enqueue a reminder / reconciliation request
                    self.background.enqueue_action({
                        "action": "TOPOLOGY_RECONCILIATION",
                        "target": sender,
                        "reason": "GOSSIP_FROM_UNKNOWN_SERVER"
                    })
                else:
                    self.server_view[sender] = {"last_seen": time.time(), "alive": True, "gossip_requested_at": None}

        self.detect_dead_servers()
    
    def detect_dead_servers(self):
        current_time = time.time()
        
        for port, info in list(self.server_view.items()):
            if str(port) == str(self.port):
                continue
            time_since_seen = current_time - info["last_seen"]
            
            # At halfway point (DEAD_THRESHOLD/2), send a GOSSIP_REQUEST to verify server is still alive
            if time_since_seen > DEAD_THRESHOLD / 2 and time_since_seen <= DEAD_THRESHOLD and info["alive"]:
                # Only send one gossip request per server (avoid spam)
                if info.get("gossip_requested_at") is None:
                    print(f"\n[SERVER {self.port}] GOSSIP_REQUEST: Suspicious server {port} (no gossip for {time_since_seen:.1f}s). Sending verification request...", flush=True)
                    self.send_gossip_request(port)
                    info["gossip_requested_at"] = current_time
            
            # Only mark as dead if full threshold is exceeded and no gossip response was received
            if time_since_seen > DEAD_THRESHOLD and info["alive"]:
                info["alive"] = False
                print(f"\n[SERVER {self.port}] ✗ Dead server detected: Port {port} (no gossip for {time_since_seen:.1f}s)", flush=True)
                self.notify_proxy_dead_server(port)
    
    def send_gossip_request(self, target_port):
        """Send a GOSSIP_REQUEST to a target server to verify it's still alive"""
        self.background.enqueue_action({
            "action": "GOSSIP_REQUEST",
            "target": target_port,
        })
    
    def notify_proxy_dead_server(self, dead_port):
        try:
            notify_socket = self.context.socket(zmq.DEALER)
            notify_socket.setsockopt(zmq.LINGER, 0)
            notify_socket.setsockopt(zmq.RCVTIMEO, 3000)
            notify_socket.connect(REGISTER_PORT)
            
            print(f"[SERVER {self.port}] → Sending DEREGISTER to proxy for server {dead_port}...", flush=True)
            notify_socket.send_json({
                "action": "DEREGISTER",
                "port": str(dead_port)
            })
            
            response = notify_socket.recv_json()
            if response.get("status") == "OK":
                print(f"[SERVER {self.port}] ✓ Proxy acknowledged DEREGISTER for server {dead_port}", flush=True)
            else:
                print(f"[SERVER {self.port}] ✗ Proxy rejected DEREGISTER for server {dead_port}: {response}", flush=True)
            
            notify_socket.close()
        except Exception as e:
            print(f"[SERVER {self.port}] ✗ Failed to notify proxy about dead server {dead_port}: {e}", flush=True)

    
    def run(self):
        print(f"\n✓ Server {self.port} listening on tcp://localhost:{self.port}")
        print(f"✓ Ready to receive requests\n")
        
        poller = zmq.Poller()
        poller.register(self.socket, zmq.POLLIN)
        poller.register(self.rep_socket, zmq.POLLIN)
        poller.register(self.sub, zmq.POLLIN)

        last_detection = time.time()
        last_heartbeat = time.time()
        
        try:
            while True:
                socks = dict(poller.poll(1000))
                
                # Check for messages (topology updates)
                if self.sub in socks and socks[self.sub] == zmq.POLLIN:
                    message = None
                    try:
                        message = self.sub.recv_multipart()
                        payload = json.loads(message[-1].decode("utf-8"))

                        # Check message action
                        if payload.get("action") == "TOPOLOGY_UPDATE":
                            # Handle topology update (don't send reply)
                            self.handle_topology_update(payload)
                    except Exception as e:
                        print(f"[SERVER {self.port}] Error handling message: {e}")
                # Check for messages (client requests)
                if self.socket in socks and socks[self.socket] == zmq.POLLIN:
                    message = None
                    try:
                        message = self.socket.recv_multipart()
                        payload = json.loads(message[-1].decode("utf-8"))
                        
                        # Handle client request
                        reply = self.handle_request(payload)
                        self.socket.send_multipart(message[:-1] + [json.dumps(reply).encode("utf-8")])
                    
                    except Exception as e:
                        print(f"[SERVER {self.port}] Error handling message: {e}")
                        if message is not None:
                            try:
                                self.socket.send_multipart(message[:-1] + [json.dumps({"status": "ERROR", "message": "Internal Server Error"}).encode("utf-8")])
                            except:
                                pass
                # Check for replication messages (from other servers)
                if self.rep_socket in socks and socks[self.rep_socket] == zmq.POLLIN:
                    message = None
                    try:
                        message = self.rep_socket.recv_multipart()
                        payload = json.loads(message[-1].decode("utf-8"))
                        
                        # Check message action
                        if payload.get("action") == "WRITE":
                            print(f"\n[SERVER {self.port}] Received replica of list {payload.get("id")}")
                            # Write replica (try to return to intended owner - handoff)
                            if not payload["crdt"]:
                                self.rep_socket.send_multipart(message[:-1] + [json.dumps({"status": "ERROR", "message": "Missing ShopList"}).encode("utf-8")])
                            
                            else:
                                #if int(payload["intended_owner"]) == self.port: # TODO: deal with handoffs
                                shop_list = ShopList.from_dict(payload["crdt"])
                                self.persist_map(shop_list)
                                self.rep_socket.send_multipart(message[:-1] + [json.dumps({"status": "OK"}).encode("utf-8")])
                                print(f"[SERVER {self.port}] Replica of list {payload.get("id")} stored successfully\n")
                        
                        if payload.get("action") == "GOSSIP":
                            self.handle_gossip_message(payload)
                        
                        if payload.get("action") == "GOSSIP_REQUEST":
                            # Another server is requesting to verify we're alive
                            # Respond with nothing (just an ACK), the background worker will send the actual GOSSIP
                            sender = payload.get("sender")
                            print(f"[SERVER {self.port}] ← Received GOSSIP_REQUEST from {sender}. Scheduling GOSSIP response...", flush=True)
                            # Enqueue the GOSSIP to be sent by background worker back to the requester
                            self.background.enqueue_action({
                                "action": "GOSSIP_RESPONSE",
                                "target": sender,
                            })
                    
                        if payload.get("action") == "TOPOLOGY_RECONCILIATION":
                            ring_ports = {n["port"] for n in self.ring}
                            if str(self.port) not in ring_ports: # Was unregistered
                                print(f"\n\n[SERVER {self.port}] [TOPOLOGY_RECONCILIATION] Try to reconnect to the Proxy...\n\n",flush=True)
                                if not self.register_with_hashring(retry=True):
                                    return
                    except Exception as e:
                        print(f"[SERVER {self.port}] Error handling message: {e}")
                        if message is not None:
                            try:
                                self.rep_socket.send_multipart(message[:-1] + [json.dumps({"status": "ERROR"}).encode("utf-8")])
                            except:
                                pass
                
                current_time = time.time()
                if current_time - last_detection >= 2:
                    self.detect_dead_servers()
                    last_detection = current_time
                
                # Periodic heartbeat every 5 seconds to show server is alive
                if current_time - last_heartbeat >= 5:
                    server_status = ", ".join([f"{p["port"]}:{'✓' if self.server_view.get(p["port"], {}).get('alive', False) else '✗'}" for p in self.ring])
                    print(f"[SERVER {self.port}] [HEARTBEAT] Ring: {server_status}", flush=True)
                    last_heartbeat = current_time
                    if len(self.ring) == 0:
                        print(f"\n\n[SERVER {self.port}] Ring is empty. Try to reconnect to the Proxy...\n\n",flush=True)
                        if not self.register_with_hashring(retry=True):
                            return 
                    else:
                        ring_ports = {n["port"] for n in self.ring}
                        if str(self.port) not in ring_ports: # Was unregistered
                            print(f"\n\n[SERVER {self.port}] Try to reconnect to the Proxy...\n\n",flush=True)
                            if not self.register_with_hashring(retry=True):
                                return 
                        elif len(self.ring) == 1: # Gossip doesn't work with single server. Send heartbeat instead
                            print(f"\n\n[SERVER {self.port}] [HEARTBEAT] Lonely... Sending heartbeat to proxy...\n\n",flush=True)
                            self.reg_socket.send_json({
                                "action": "HEARTBEAT",
                                "port": str(self.port)
                            })
        
        except KeyboardInterrupt:
            print(f"\n\nServer {self.port} interrupted, shutting down...")
        finally:
            # Notify HashRing before shutting down
            #self.deregister_from_hashring()
            try:
                poller.unregister(self.socket)
                poller.unregister(self.rep_socket)
                poller.unregister(self.sub)
            except Exception:
                pass
            self.background.stop()
            self.socket.close()
            self.rep_socket.close()
            self.reg_socket.close()
            self.sub.close()
            self.conn.close()
            self.context.term() 
            print(f"✓ Server {self.port} shutdown complete")


def find_available_port(context, start_port=3500, max_attempts=500) -> tuple[zmq.Socket, zmq.Socket, int]:
    port = start_port
    while port <= max_attempts:
        sock = context.socket(zmq.REP)
        rep_sock = context.socket(zmq.ROUTER)
        try:
            sock.bind(f"tcp://*:{port}")
            rep_sock.bind(f"tcp://*:{port+1000}")
            print(f"✓ Server bound to port {port}")
            return sock, rep_sock, port
        except zmq.ZMQError as e:
            sock.close()
            rep_sock.close()
            if e.errno == 100:
                print(f"✗ Port {port} in use — trying {port+1}")
                port += 1
            else:
                raise e

    raise RuntimeError(f"No free ports in range {start_port}-{max_attempts}")

if __name__ == '__main__':
    # Get port from command line or find next available
    port = sys.argv[1]

    server = ShoppingListServer(int(port))

    # Register with HashRing and then start serving requests
    if server.register_with_hashring():
        print(f"✓ Server registration complete. Starting server loop.\n")
        try:
            server.run()
        except KeyboardInterrupt:
            # graceful shutdown handled by server.run
            pass
        sys.exit(0)
    else:
        print(f"✗ Server registration failed. Exiting.\n")
        sys.exit(1)
