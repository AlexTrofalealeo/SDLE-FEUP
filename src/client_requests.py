

import zmq
import time
from crdt import LWWMap, LWWRegister, Item, ShopList
from request_queue import RequestQueue

PROXY_PORT = "tcp://localhost:5559"
BACKUP_PROXY_PORT = "tcp://localhost:5558"
REQUEST_TIMEOUT = 2500
REQUEST_RETRIES = 3

class RequestProcessor:
    def __init__(self, request_queue, callbacks, lock):
        self.running = True

        self.requests: RequestQueue = request_queue
        self.get_active_list=  callbacks["get_active_list"]
        self.get_active_list_id = callbacks["get_active_list_id"]
        self.get_local_list = callbacks["get_local_list"]
        self.persist_to_db = callbacks["persist_to_db"]
        self.lock = lock

        #  Prepare our context and sockets
        self.context = zmq.Context()
        self.socket = self.context.socket(zmq.REQ)
        self.socket.connect(PROXY_PORT)

        # TODO: future SUB socket
        self.sub_socket = None

    def reset_socket(self, backup: bool = False):
        with self.lock:
            # Socket is confused. Close and remove it.
            self.socket.setsockopt(zmq.LINGER, 0)
            self.socket.close()

            self.socket = self.context.socket(zmq.REQ)
            if backup:
                # TODO: try backup proxy

                print("[CLIENT] Trying backup proxy...")
                # Create new connection
                self.socket.connect(BACKUP_PROXY_PORT)
            else:
                print("[CLIENT] Trying primary proxy...")
                # Create new connection
                self.socket.connect(PROXY_PORT)

    def build_message(self, req):
        if req["action"] == "UPSERT":
            if req["list_id"] == self.get_active_list_id():
                crdt = self.get_active_list()
            else:
                crdt = self.get_local_list(req["list_id"])    
            return {
                "action": "UPSERT",
                "list_id": req["list_id"],
                "crdt": crdt.to_dict()
            }

        elif req["action"] == "GET":
            return {
                "action": "GET",
                "list_id": req["list_id"]
            }
        
        #elif req["action"] == "CREATE":
            #return {
                #"action": "CREATE",
                #"list_id": req["list_id"]
            #}
        
    def reply_handler(self, request, reply):
        if not reply.get("list_id"):
            print("[CLIENT] Missing list_id: ", reply)
            return False
        
        if reply.get("status") != "OK":
            if reply.get("status") == "NOT_FOUND":
                if reply["list_id"] == self.get_active_list_id():
                    active_list = self.get_active_list()
                    active_list = None
                return True
            print("[CLIENT] Request failed: ", reply)
            return False

        if reply.get("list_id") != request["list_id"]:
            print(f"[CLIENT] Incorrect list_id ({request["list_id"]}): ", reply)
            return False

        # UPSERT and GET logic
        if request["action"] == "UPSERT" or request["action"] == "GET":
            if not reply.get("data"):
                print("[CLIENT] Missing data: ", reply)
                return False
            
            with self.lock:
                remote_map = LWWMap.from_dict(reply["data"]["list"])

                if reply["list_id"] == self.get_active_list_id():
                    active_list = self.get_active_list()
                    active_list.list.merge(remote_map)
                    active_list.name = reply["data"]["list_name"]
                    self.persist_to_db(active_list)
                else:
                    local_list = self.get_local_list(reply["list_id"])
                    local_list.list.merge(remote_map)
                    local_list.name = reply["data"]["list_name"]
                    self.persist_to_db(local_list)
            return True
        
        # CREATE logic
        #elif request["action"] == "CREATE":
            #return True

        print(f"[CLIENT] Incorrect request action ({request["action"]}): ", reply)
        return False

    def request_handler(self):
        backup_active = False # Flag to indicate if the backup Proxy is being used
        retries = 0 # Number of retries tried (should be blow REQUEST_RETRIES)
        while self.running:
            time.sleep(0.2)

            # Using ZMQ Lazy Pirate Pattern 
            # https://zguide.zeromq.org/docs/chapter4/#Client-Side-Reliability-Lazy-Pirate-Pattern
            

            req = self.requests.next()
            if not req:
                retries = 0
                continue

            with self.lock:
                msg = self.build_message(req)

            # Send request
            self.socket.send_json(msg)
            try:
                # Poll to receive response within a REQUEST_TIMEOUT
                if (self.socket.poll(REQUEST_TIMEOUT) & zmq.POLLIN) != 0:
                    reply = self.socket.recv_json()
                    if reply:
                        if self.reply_handler(req, reply):
                            self.requests.remove_first()

                            print("[CLIENT] Synced with server:", reply)

                            if backup_active:
                                print("[CLIENT] Trying to go back to primary proxy...")
                                self.reset_socket()
                                backup_active = False
                                retries = 3

                        retries = 0
                        continue
            except zmq.ZMQError as e:
                print(f"[CLIENT] ZMQError during poll/recv: {e}")
                self.close()
        
            # No message received back -> Retry
            print("[CLIENT] Sync failed (offline?). Retrying...")
            retries += 1

            if retries >= REQUEST_RETRIES: # Exceeded number of retries -> try other proxy
                if not backup_active: # Try backup proxy
                    self.reset_socket(True)
                    backup_active = True
                else: # Try primary proxy
                    self.reset_socket()
                    backup_active = False
                retries = 0
            else:
                if not backup_active: # Keep trying with primary proxy
                    self.reset_socket()
                else: # Keep trying with backup proxy
                    self.reset_socket(True)

    def close(self):
        self.running = False
        self.socket.close()
        self.context.term()