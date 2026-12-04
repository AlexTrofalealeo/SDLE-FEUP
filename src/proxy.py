import time
import uuid
import zmq
import json
from crdt import ShopList
from hashring import HashRing

CLIENT_BIND = "tcp://*:5559"    # clients (REQ) -> proxy (ROUTER)
CONTROL_BIND = "tcp://*:5560"   # servers (DEALER) -> proxy control (ROUTER) for REGISTER/DEREGISTER
PUB_BIND = "tcp://*:5561"   # proxy publisher (PUB) -> servers (SUB) for TOPOLOGY_UPDATE
NUM_OF_REPLICAS = 2
FAN_IN_TIMEOUT = 3
HEARTBEAT_TIMEOUT = 20
class Proxy:
    def __init__(self):
        self.context = zmq.Context()
        
        # Frontend: receives from clients
        self.frontend = self.context.socket(zmq.ROUTER)
        self.frontend.bind(CLIENT_BIND)

        # Control: receives from servers trying to register
        self.control = self.context.socket(zmq.ROUTER)
        self.control.bind(CONTROL_BIND)

        # Publisher: used to send topology updates
        self.pub = self.context.socket(zmq.PUB)
        self.pub.bind(PUB_BIND)

        self.ring = HashRing()

        self.poller = zmq.Poller()
        self.poller.register(self.frontend, zmq.POLLIN)
        self.poller.register(self.control, zmq.POLLIN)

        # server_port -> DEALER socket (connected to server request port)
        self.server_sockets = {}
        # DEALER socket -> server_id (for poller lookup)
        self.socket_to_server = {}

        # When single server, checks the last time he sent a HEARTBEAT
        self.waiting_for_heartbeat = None

        # To store GET requests (to multiple servers -> fan-out) that are waiting for responses 
        """ Ex.:
        {
            "readquest_id": {
                "list_id": list_id,
                "responses": [],
                "started_at": NOW,
            }
        }
        """
        self.pending_reads = {}
    
    # Connect Proxy to a server
    def connect_to_server(self, server_port: str):
        if server_port in self.server_sockets:
            return self.server_sockets[server_port]
 
        sock = self.context.socket(zmq.DEALER)
        sock.connect(f"tcp://localhost:{server_port}")
        self.server_sockets[server_port] = sock
        self.socket_to_server[sock] = server_port
        self.poller.register(sock, zmq.POLLIN)
        print(f"[PROXY] connected to server {server_port}")
        return sock
    
    def deregister(self, port, msg_frames, normal_mode=True):
        # Remove from ring and disconnect
        self.ring.remove_server(port)
        
        # Close the connection to the deregistered server
        if port in self.server_sockets:
            sock = self.server_sockets[port]
            try:
                self.poller.unregister(sock)
            except Exception:
                pass
            sock.close()
            del self.server_sockets[port]
            if sock in self.socket_to_server:
                del self.socket_to_server[sock]
        
        print(f"[PROXY] DEREGISTER processed for server {port}")
        print(f"[PROXY] [DEREGISTER] Ring now has {len(self.ring.nodes)} servers: {[n['port'] for n in self.ring.nodes]}")
        
        response = {
            "status": "OK",
            "action": "DEREGISTER",
            "port": port,
            "ring": self.ring.nodes
        }
        if normal_mode:
            self.control.send_multipart(msg_frames[:-1] + [json.dumps(response).encode("utf-8")])

        # Broadcast topology update to all remaining servers
        self.send_topology_update_to_all("SERVER_LEFT", len(self.ring.nodes), port) 
    
    # Inspired in ZeroMQ's guide: "Getting an Out-of-Band Snapshot "
    # https://zguide.zeromq.org/docs/chapter5/#Getting-an-Out-of-Band-Snapshot
    # Registration handler
    def handle_control(self):
        try:
            msg_frames = self.control.recv_multipart() 
            msg = json.loads(msg_frames[-1].decode('utf-8')) # Ex.: { "action": "REGISTER", "port": "6001" }
        except zmq.ZMQError:
            return

        action = msg.get("action")
        port = msg.get("port")
        if action == "REGISTER" and port:
            # add to ring and connect
            self.connect_to_server(port)
            server_hash = self.ring.add_server(port)
            
            print(f"[PROXY] REGISTER processed for server {port}")
            print(f"[PROXY] [REGISTER] Ring now has {len(self.ring.nodes)} servers: {[n['port'] for n in self.ring.nodes]}")
            
            response = {
                "status": "OK", 
                "action": "REGISTER", 
                "port": port,
                "hash": server_hash,
                "ring": self.ring.nodes,
                "num_replicas": NUM_OF_REPLICAS,
            }
            self.control.send_multipart(msg_frames[:-1] + [json.dumps(response).encode("utf-8")]) 
            
            # Broadcast topology update to ALL servers (including the newly joined one)
            self.send_topology_update_to_all("SERVER_JOINED", len(self.ring.nodes), port)
            
        elif action == "DEREGISTER" and port:          
            self.deregister(port, msg_frames)
        elif action == "HEARTBEAT" and port: 
            print(f"[PROXY] [HEARTBEAT] Received from server {port}")
            self.waiting_for_heartbeat = time.monotonic()
        else:
            self.control.send_multipart(msg_frames[:-1] + [json.dumps({"status": "ERROR", "message": "bad request"}).encode("utf-8")])

    def send_topology_update_to_all(self, event, total_servers, port):
        """Send topology update to all subscribed servers"""
        topology_msg = [
            b"TOPOLOGY",
            json.dumps({
                "action": "TOPOLOGY_UPDATE",
                "event": event,
                "total_servers": total_servers,
                "port": port,
                "ring": self.ring.nodes,
            }).encode('utf-8')
        ]
        
        # Publish topology update to all subscribed servers
        try:
            self.pub.send_multipart(topology_msg)
        except Exception as e:
            print(f"[PROXY] Error sending topology update: {e}")
        
        if event == "SERVER_JOINED":
            print(f"[PROXY] [TOPOLOGY UPDATE] ✓ New server joined: Port {port}", flush=True)
        elif event == "SERVER_LEFT":
            print(f"[PROXY] [TOPOLOGY UPDATE] ✓ Server left: Port {port}", flush=True)
        if total_servers == 1:
            self.waiting_for_heartbeat = time.monotonic()
            print(f"[PROXY] [HEARTBEAT] Listening for heartbeats of server {self.ring.nodes[0]["port"]}")

    # Client -> Server forwarding
    def handle_client(self):
        try:
            message = self.frontend.recv_multipart()
            
            # Extract payload to get list_id
            try:
                payload = json.loads(message[-1].decode('utf-8'))
                action = payload.get("action")

                list_id = payload.get("list_id")
                if list_id is None:
                    return
                
                server_port = self.ring.get_port(list_id)
                if not server_port:
                    return
                
                if server_port not in self.server_sockets:
                    return
                
                print(f"\n\n[PROXY] Received {action}")
                print(f"        List ID: {list_id}")
                print(f"        Main Server: {server_port}")

                if action == "UPSERT":
                    # Forward to the right server
                    self.server_sockets[server_port].send_multipart(message)
                elif action == "GET":
                    self.send_get_fan_out(message, list_id, server_port)
                else: 
                    raise

            except:
                pass
        
        except zmq.ZMQError as e:
            print(f"Proxy: ZMQ error on frontend: {e}")

    def send_get_fan_out(self, msg_frames, list_id, primary_port):
        # Find candidate servers with list_id
        candidates = []
        for i, srv in enumerate(self.ring.nodes):
            if srv["port"] == primary_port:
                candidates.append(srv["port"])
                for j in range(1, NUM_OF_REPLICAS+1):
                    candidates.append(self.ring.nodes[(i+j) % len(self.ring.nodes)]["port"])
                break
        if candidates == []:
            print(f"\n[PROXY] No candidates for getting {list_id}")
            return
        
        readquest_id = str(uuid.uuid4())
        self.pending_reads[readquest_id] = {
            "list_id": list_id,
            "envelope": msg_frames,
            "responses": [],
            "started_at": time.monotonic(),
        }
        # Add readquest_id to msg_frames
        envelope = msg_frames[:-1]
        payload = json.loads(msg_frames[-1].decode("utf-8"))
        payload["readquest_id"] = readquest_id
        new_msg = envelope + [json.dumps(payload).encode("utf-8")]

        for port in candidates:
            sock = self.server_sockets[port]
            if sock:
                print(f"[PROXY] Getting {list_id} from server {port}")
                # Send GET to candidate
                sock.send_multipart(new_msg)

    def merge_get_fan_in(self, readquest_id):
        readquest = self.pending_reads.get(readquest_id)

        merged_list = None

        if readquest and readquest["responses"]:
            for message in readquest["responses"]:
                payload = json.loads(message[-1].decode('utf-8'))

                if payload.get("status") != "OK":
                    continue
                if not payload.get("data"):
                    continue

                shop_list = ShopList.from_dict(payload["data"])

                if merged_list is None:
                    merged_list = shop_list
                else:
                    merged_list.list.merge(shop_list.list)

                    # Name resolution policy (pick newest if timestamped)
                    if shop_list.name:
                        merged_list.name = shop_list.name

        if merged_list is None:
            return {
                "status": "NOT_FOUND",
                "action": "GET",
                "list_id": readquest["list_id"],
            }

        return {
            "status": "OK",
            "action": "GET",
            "list_id": merged_list.id,
            "data": merged_list.to_dict(),
        }

    
    def run(self):
        """Main proxy loop"""
        print("✓ Proxy running [client port (bind) -> 5559, control port (bind) -> 5560]\n")
        
        try:
            while True:
                socks = dict(self.poller.poll(1000))
                
                # control (server registration)
                if self.control in socks and socks[self.control] == zmq.POLLIN:
                    self.handle_control()

                # client requests
                if self.frontend in socks and socks[self.frontend] == zmq.POLLIN:
                    self.handle_client()

                # server replies
                for sock in list(self.server_sockets.values()):
                    if sock in socks and socks[sock] == zmq.POLLIN:
                        try:
                            message = sock.recv_multipart()
                            payload = json.loads(message[-1].decode('utf-8'))
                            if payload.get("action") == "GET":
                                readquest = self.pending_reads[payload["readquest_id"]]
                                if readquest:
                                    if readquest["list_id"] == payload["list_id"]: # Just a ultimate check
                                        readquest["responses"].append(message)
                                        if len(readquest["responses"])<NUM_OF_REPLICAS+1:
                                            continue
                                        else:
                                            new_payload = self.merge_get_fan_in(payload["readquest_id"])
                                            envelope = message[:-1]
                                            new_message = envelope + [json.dumps(new_payload).encode("utf-8")]
                                            self.frontend.send_multipart(new_message)
                                            del self.pending_reads[payload["readquest_id"]]

                                            print(f"\n[PROXY] Received from Server: {self.socket_to_server[sock]}")
                                            print(f"        Message: {new_message}")
                            else:
                                self.frontend.send_multipart(message)

                                print(f"\n[PROXY] Received from Server: {self.socket_to_server[sock]}")
                                print(f"        Message: {message}")
                        
                        except zmq.ZMQError as e:
                            print(f"Proxy: ZMQ error on backend: {e}")

                now = time.monotonic()
                if len(self.ring.nodes) == 1:
                    if now - self.waiting_for_heartbeat > HEARTBEAT_TIMEOUT:
                        port = self.ring.nodes[0]["port"]
                        print(f"[PROXY] [HEARTBEAT] No heartbeats received from server {port} in {self.waiting_for_heartbeat}s. Unregistering...")
                        self.deregister(port, None, False)
                expired = []

                for readquest_id, rq in self.pending_reads.items():
                    if now - rq["started_at"] >= FAN_IN_TIMEOUT:
                        expired.append(readquest_id)

                for readquest_id in expired:
                    rq = self.pending_reads[readquest_id]
                    new_payload = self.merge_get_fan_in(readquest_id)

                    # Rebuild envelope from any stored response
                    envelope = rq["envelope"][:-1]
                    new_message = envelope + [json.dumps(new_payload).encode("utf-8")]

                    print(f"\n[PROXY] Readquest expired. Merging anyway. Number of responses gathered: {len(rq["responses"])}")
                    print(f"        Message: {new_message}\n")
                    self.frontend.send_multipart(new_message)
                    del self.pending_reads[readquest_id]
        
        except KeyboardInterrupt:
            print("\n\nProxy interrupted, shutting down...")
        
        finally:
            for s in list(self.server_sockets.values()):
                try:
                    self.poller.unregister(s)
                except Exception:
                    pass
                s.close()
            try:
                self.poller.unregister(self.frontend)
                self.poller.unregister(self.control)
            except Exception:
                pass
            self.frontend.close()
            self.control.close()
            self.pub.close()
            self.context.term()
            print("✓ Proxy shutdown complete")


if __name__ == "__main__":
    proxy = Proxy()
    proxy.run()