import random
import time
import zmq
import threading
from queue import Empty, Queue

from crdt import ShopList

class BackgroundWorker:
    def __init__(self, port, ring, num_replicas, server_view):
        self.context = zmq.Context()
        self.running = False
        self.port = port
        self.ring: tuple = ring
        self.server_view = server_view
        self.num_replicas = num_replicas

        self.gossip_sockets: dict[str, zmq.Socket] = {}
        self.queue = Queue()
        self.thread = threading.Thread(
            target=self.run,
            daemon=True
        )

    def start(self):
        self.thread.start()
        self.running = True

    def stop(self):
        for s in list(self.gossip_sockets.values()):
            s.close()
        self.context.term()
        self.running = False
        self.thread.join(timeout=1)

    def enqueue_action(self, shop_list):
        self.queue.put(shop_list)

    def send_replica(self, server_port, payload):
        sock: zmq.Socket = self.context.socket(zmq.REQ)
        sock.setsockopt(zmq.LINGER, 0)
        sock.connect(f"tcp://localhost:{server_port}")

        sock.send_json(payload)

        try:
            if (sock.poll(5000) & zmq.POLLIN) != 0:
                reply = sock.recv_json()
                if reply:
                    if reply["status"] == "OK":
                        return True
        except zmq.ZMQError:
            pass
        finally:
            sock.close()
        return False

    def _replicate_job(self, shop_list_dict):
        shop_list = ShopList.from_dict(shop_list_dict)
        if not shop_list:
            return
        # Find current server index in the ring
        index = None
        for i, srv in enumerate(self.ring):
            if int(srv["port"]) == self.port:
                index = i
                break
        if index is None:
            raise RuntimeError(f"Server port {self.port} not found in ring")

        payload = {
            "action": "WRITE",
            "id": shop_list.id,
            "crdt": shop_list.to_dict(),
        }

        # Send replica to next N servers (if fails, send to next one with handoff)
        replicas_to_send = self.num_replicas
        failed_owners = []
        for i in range(1, len(self.ring)):
            if replicas_to_send == 0:
                break

            next_index = (index + i) % len(self.ring)
            if next_index == index:
                break
            
            next_port = self.ring[next_index]["port"]
            if int(next_port) == self.port:
                continue
            if i > self.num_replicas: # handoff
                payload["intended_owner"] = failed_owners.pop(0)
            else:
                payload["intended_owner"] = next_port

            if self.send_replica(int(next_port)+1000, payload):
                replicas_to_send-=1
                print(f"✓ [WORKER] Sent replica to server {next_port}(+1000)")
            elif i <= self.num_replicas:
                failed_owners.append(next_port)
        print("\n")
        return replicas_to_send == 0    

    def run(self):
        print(f"✓ [WORKER] Server worker started")

        while self.running:
            try:
                job = self.queue.get_nowait()
            except Empty:
                job = None
            if job:
                if job.get("action") == "REPLICATE":
                    self._replicate_job(job["list"])
                elif job.get("action") == "GOSSIP_REQUEST":
                    # Send GOSSIP_REQUEST to target server to verify it's alive
                    target = job["target"]
                    gossip_req_msg = {
                        "action": "GOSSIP_REQUEST",
                        "sender": str(self.port),
                    }
                    gossip_req_socket = None
                    try:
                        if target in self.gossip_sockets:
                            self.gossip_sockets[target].send_json(gossip_req_msg)
                        else:
                            gossip_req_socket = self.context.socket(zmq.DEALER)
                            gossip_req_socket.setsockopt(zmq.LINGER, 0)
                            gossip_req_socket.setsockopt(zmq.RCVTIMEO, 2000)
                            gossip_req_socket.connect(f"tcp://localhost:{int(target)+1000}")
                            gossip_req_socket.send_json(gossip_req_msg)
                        print(f"✓ [WORKER] [GOSSIP_REQUEST] Sent verification request to server {target}", flush=True)
                    except zmq.ZMQError as e:
                        print(f"✗ [WORKER] ZMQError sending GOSSIP_REQUEST: {e}")
                    finally:
                        if gossip_req_socket is not None:
                            gossip_req_socket.close()
                
                elif job.get("action") == "GOSSIP_RESPONSE":
                    # Send GOSSIP back to the server that requested verification
                    target = job["target"]
                    gossip_response_msg = {
                        "action": "GOSSIP",
                        "sender": str(self.port),
                        "timestamp": time.time(),
                        "view": list(self.server_view.keys())
                    }
                    gossip_resp_socket = None
                    try:
                        if target in self.gossip_sockets:
                            self.gossip_sockets[target].send_json(gossip_response_msg)
                        else:
                            gossip_resp_socket = self.context.socket(zmq.DEALER)
                            gossip_resp_socket.setsockopt(zmq.LINGER, 0)
                            gossip_resp_socket.setsockopt(zmq.RCVTIMEO, 2000)
                            gossip_resp_socket.connect(f"tcp://localhost:{int(target)+1000}")
                            gossip_resp_socket.send_json(gossip_response_msg)
                        print(f"✓ [WORKER] [GOSSIP_RESPONSE] Sent gossip to {target} in response to verification request", flush=True)
                    except zmq.ZMQError as e:
                        print(f"✗ [WORKER] ZMQError sending GOSSIP_RESPONSE: {e}")
                    finally:
                        if gossip_resp_socket is not None:
                            gossip_resp_socket.close()
                
                elif job.get("action") == "TOPOLOGY":
                    self.ring = job["ring"]
                    self.server_view = job["server_view"]

                    server_ports = []
                    for server in self.ring:
                        server_ports.append(server["port"])
                        if server["port"] not in self.gossip_sockets:
                            gossip_socket = self.context.socket(zmq.DEALER)
                            gossip_socket.setsockopt(zmq.LINGER, 0)
                            gossip_socket.setsockopt(zmq.RCVTIMEO, 2000)
                            gossip_socket.connect(f"tcp://localhost:{int(server["port"]) + 1000}")
                            self.gossip_sockets[server["port"]] = gossip_socket
                    
                     # Remove servers that are no longer in the ring
                    servers_to_remove = [s for s in self.gossip_sockets.keys() if s not in server_ports]
                    for s in servers_to_remove:
                        self.gossip_sockets[s].close()
                        del self.gossip_sockets[s]

                    print(f"✓ [WORKER] topology update. New ring: ", self.ring)

                elif job.get("action") == "TOPOLOGY_RECONCILIATION":
                    target = job["target"]
                    rec_msg = {
                        "action": job["action"],
                    }
                    try:
                        rec_socket = self.context.socket(zmq.DEALER)
                        rec_socket.setsockopt(zmq.LINGER, 0)
                        rec_socket.setsockopt(zmq.RCVTIMEO, 2000)
                        rec_socket.connect(f"tcp://localhost:{int(target)+1000}")
                        rec_socket.send_json(rec_msg)
                    except zmq.ZMQError as e:
                        pass
                    finally:
                        rec_socket.close()

            # GOSSIP loop
            try:
                # Filter out self, dead servers (blacklist), and servers not in view
                alive_servers = [
                    p["port"] for p in self.ring 
                    if int(p["port"]) != self.port 
                    and p["port"] in self.server_view  
                    and self.server_view[p["port"]].get("alive", False)
                ]
                
                if len(alive_servers) > 0:
                    target_port = random.choice(alive_servers)
                    gossip_msg = {
                        "action": "GOSSIP",
                        "sender": str(self.port),
                        "timestamp": time.time(),
                        "view": list(self.server_view.keys())
                    }
                    
                    try:
                        if self.gossip_sockets[target_port]:
                            self.gossip_sockets[target_port].send_json(gossip_msg)
                            print(f"✓ [WORKER] [GOSSIP] Sending gossip to server {target_port}", flush=True)
    
                    except zmq.ZMQError as e:
                        print(f"✗ [WORKER] ZMQError sending Gossip: {e}")
                        pass
                
                time.sleep(1)
            except Exception as e:
                print(f"✗ [WORKER] Error sending Gossip: {e}")
                pass
