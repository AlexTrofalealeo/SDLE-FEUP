#
#   Request-reply client in Python
#   Connects REQ socket to tcp://localhost:5559
#
import time
import sys
import uuid
import sqlite3
import os
import threading
from crdt import LWWMap, LWWRegister, Item, ShopList
from request_queue import RequestQueue
from client_requests import RequestProcessor

class Client:

    def __init__(self, client_id: str):
        self.client_id = client_id

        # Initialize SQLite db
        self.init_database()

        # Active ShopList
        self.shop_list: ShopList | None = None

        # Request Queue
        self.requests = RequestQueue(self.conn, self.cursor)

        self.lock = threading.Lock()

        self.processor = RequestProcessor(
            request_queue=self.requests,
            callbacks={
                "get_active_list": lambda: self.shop_list,
                "get_active_list_id": lambda: self.shop_list.id if self.shop_list else None,
                "get_local_list": self.get_local_list,
                "persist_to_db": self.persist_to_db
            },
            lock=self.lock
        )

        # Start background thread
        self.network_thread = threading.Thread(target=self.processor.request_handler, daemon=True)
        self.network_thread.start()

    def init_database(self):
        db_path = f"data/client/client_{self.client_id}.db"
        os.makedirs("data/client", exist_ok=True)

        self.conn = sqlite3.connect(db_path, check_same_thread=False)
        self.cursor = self.conn.cursor()

        if os.stat(db_path).st_size == 0:
            schema_file = "data/database_schema.sql"
            if not os.path.exists(schema_file):
                raise FileNotFoundError(f"{schema_file} not found")

            with open(schema_file, "r", encoding="utf-8") as f:
                schema_sql = f.read()

            self.cursor.executescript(schema_sql)

            # Add Requests Queue table
            self.cursor.execute("""
                CREATE TABLE IF NOT EXISTS RequestQueue (
                    action TEXT NOT NULL,
                    list_id TEXT NOT NULL,
                    PRIMARY KEY("action","list_id")
                )
            """)
            self.conn.commit()

            print(f"Initialized SQLite DB for client {self.client_id} at {db_path}")
        else:
            print(f"Connected to existing SQLite DB for client {self.client_id}")

    def delete_list(self):
        with self.lock:
            if self.shop_list is None:
                raise RuntimeError("No active list to DELETE")

            # Delete all items belonging to this list
            self.cursor.execute(
                "DELETE FROM Item WHERE list_id = ?",
                (self.shop_list.id,)
            )

            # Delete the list entry itself
            self.cursor.execute(
                "DELETE FROM List WHERE id = ?",
                (self.shop_list.id,)
            )

            self.conn.commit()

            self.shop_list = None
            
    def get_list(self, list_id: str):
        with self.lock:
            self.shop_list = self.get_local_list(list_id) or ShopList(list_id, LWWMap())

            if self.shop_list is None:
                raise RuntimeError("No active list to GET")
            
            # Push to the Request Queue
            self.requests.push("GET", self.shop_list.id)

    def create_list(self, name=None):

        # create a ShopList with an id and an empty LWWMap
        list_id = str(uuid.uuid4())
        crdt_list = LWWMap()
        with self.lock:
            self.shop_list = ShopList(id=list_id, list=crdt_list)

            # insert the list in the DB (if it doesn't exist)
            self.cursor.execute(
                "INSERT OR IGNORE INTO List (id, name) VALUES (?, ?)",
                (list_id, name)
            )
            self.conn.commit()

            # Push to the Request Queue
            self.requests.push("UPSERT", self.shop_list.id)
        
    def add_item(self, name: str, target_qty: int, acquired_qty: int):
        with self.lock:
            self.shop_list.list.state[name] = LWWRegister(Item(name, target_qty, acquired_qty), 1, self.client_id)

            # Persist in database
            self.cursor.execute(
                """
                INSERT OR REPLACE INTO Item 
                (name, list_id, target_qty, acquired_qty, client_id)
                VALUES (?, ?, ?, ?, ?)
                """,
                (name, self.shop_list.id, target_qty, acquired_qty, self.client_id)
            )
            self.conn.commit()

            # Push to the Request Queue
            self.requests.push("UPSERT", self.shop_list.id)

    def delete_item(self, name: str):
        with self.lock:
            self.shop_list.list.state[name].state["deleted"] = True
            self.shop_list.list.state[name].state["timestamp"]+=1
            self.shop_list.list.state[name].state["client_id"] = self.client_id

            self.cursor.execute(
                """
                UPDATE Item
                SET deleted = ?, timestamp = ?, client_id = ?
                WHERE name = ? AND list_id = ?
                """,
                (self.shop_list.list.state[name].state["deleted"], self.shop_list.list.state[name].state["timestamp"], self.shop_list.list.state[name].state["client_id"], name, self.shop_list.id)
            )
            self.conn.commit()

            # Push to the Request Queue
            self.requests.push("UPSERT", self.shop_list.id) 
        

    def update_item_target(self, name: str, new_target: int):
        with self.lock:
            self.shop_list.list.state[name].state["value"].target_qty = new_target
            self.shop_list.list.state[name].state["timestamp"]+=1
            self.shop_list.list.state[name].state["client_id"] = self.client_id

            # Update database
            self.cursor.execute(
                """
                UPDATE Item
                SET target_qty = ?, timestamp = ?, client_id = ?
                WHERE name = ? AND list_id = ?
                """,
                (new_target, self.shop_list.list.state[name].state["timestamp"], self.client_id, name, self.shop_list.id)
            )
            self.conn.commit()

            # Push to the Request Queue
            self.requests.push("UPSERT", self.shop_list.id)

    def update_item_acquired(self, name: str, new_acquired: int):
        with self.lock:
            self.shop_list.list.state[name].state["value"].acquired_qty = new_acquired
            self.shop_list.list.state[name].state["timestamp"]+=1
            self.shop_list.list.state[name].state["client_id"] = self.client_id

            # Update database
            self.cursor.execute(
                """
                UPDATE Item
                SET acquired_qty = ?, timestamp = ?, client_id = ?
                WHERE name = ? AND list_id = ?
                """,
                (new_acquired, self.shop_list.list.state[name].state["timestamp"], self.client_id, name, self.shop_list.id)
            )
            self.conn.commit()

            # Push to the Request Queue
            self.requests.push("UPSERT", self.shop_list.id)
    
    def persist_to_db(self, list: ShopList):
        # insert the list in the DB (if it doesn't exist)
        self.cursor.execute(
            "INSERT OR IGNORE INTO List (id, name) VALUES (?, ?)",
            (list.id, list.name)
        )
        self.conn.commit()

        # Get all item names currently in the DB for this list
        self.cursor.execute("SELECT name FROM Item WHERE list_id = ?", (list.id,))
        db_items = {row[0] for row in self.cursor.fetchall()}
        # Delete items in DB that are no longer in the CRDT
        crdt_items = set(list.list.state.keys())
        to_delete = db_items - crdt_items
        for name in to_delete:
            self.cursor.execute("DELETE FROM Item WHERE list_id = ? AND name = ?", (list.id, name))
        
        # insert items in the DB (or replace)
        params = []
        for name, reg in list.list.state.items():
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

            params.append((item_obj.name, list.id, item_obj.target_qty, item_obj.acquired_qty, ts, peer, deleted))
        
        if params:
            self.cursor.executemany(
                "INSERT OR REPLACE INTO Item (name, list_id, target_qty, acquired_qty, timestamp, client_id, deleted) VALUES (?, ?, ?, ?, ?, ?, ?)",
                params
            )
            self.conn.commit()

    def get_local_list(self, list_id: str):

        # Try to load from local DB
        self.cursor.execute("SELECT id FROM List WHERE id = ?", (list_id,))
        row = self.cursor.fetchone()

        if row:  # List exists locally
            crdt_map = LWWMap()
            self.cursor.execute(
                "SELECT name, target_qty, acquired_qty, timestamp, client_id, deleted FROM Item WHERE list_id = ?",
                (list_id,)
            )
            for name, target_qty, acquired_qty, timestamp, client_id_db, deleted in self.cursor.fetchall():
                crdt_map.state[name] = LWWRegister(Item(name, target_qty, acquired_qty), timestamp, client_id_db, deleted)

            print(f"Loaded list {list_id} from local DB: {crdt_map.to_dict()}")
            return ShopList(list_id, crdt_map)
        return None
      
    def run(self):
        print("Sending test request to broker...\n")

        print("\n[CLIENT] Getting shopping list 80c9358c-4bc1-4a21-b17a-dad7212135e6...")
        self.get_list("80c9358c-4bc1-4a21-b17a-dad7212135e6")
        print(f"         ✓ List retrieved (ID: {self.shop_list.id}...)")
        """ print("\n[CLIENT] Creating new shopping list...")
        self.create_list()
        print(f"         ✓ List created (ID: {self.shop_list.id[:12]}...)") """
        time.sleep(3)

        print("\n[CLIENT] Adding item: queijo (target: 5, acquired: 0)...")
        self.add_item("queijo", 50, 0)
        print(f"         ✓ Item added")
        time.sleep(1)

        print("\n[CLIENT] Adding item: rissois (target: 15, acquired: 0)...")
        self.add_item("bagaço", 999, 0)
        print(f"         ✓ Item added")
        time.sleep(1)

        print("\n[CLIENT] Updating acquired quantity: rissois (acquired: 12)...")
        self.update_item_acquired("queijo", 37)
        print(f"         ✓ Item updated")
        time.sleep(1)
        
        print("\n[CLIENT] Test complete!")

        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            client.stop()

    def stop(self):
        self.processor.close()
        self.network_thread.join(timeout=1)
        self.conn.close()

if __name__ == '__main__':
    client_id = sys.argv[1] 

    client = Client(client_id)

    # Quick test mode: send a simple JSON ping to verify client->proxy->server
    if len(sys.argv) > 2 and sys.argv[2] == "test":
        client.run()
        
    sys.exit(0)

