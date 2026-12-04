import threading


class RequestQueue:
    def __init__(self, db_conn, db_cursor):
        self.db_conn = db_conn
        self.db_cursor = db_cursor
        self.lock = threading.Lock()
        self.queue: list[dict] = self.db_load()

    def push(self, action, list_id):
        with self.lock:

            # remove previous GET operation
            old_gets = [r for r in self.queue if r["action"] == "GET"]
            for r in old_gets:
                self.queue.remove(r)
            if old_gets:
                self.db_delete(action)

            if action == "GET":
                self.queue.append({"action": action, "list_id": list_id})
                self.db_insert(action, list_id)
                
            elif action == "UPSERT":
                # Remove existing UPSERT for list_id. 
                old = [r for r in self.queue if r["action"] == "UPSERT" and r["list_id"] == list_id]
                for r in old:
                    self.queue.remove(r)
                if old:
                    self.db_delete(action, list_id)

                # Add again in a different position
                self.queue.append({"action": action, "list_id": list_id})
                self.db_insert(action, list_id)

            elif action == "CREATE":
                # Search for a previous action on list_id. If exists returns None.
                if any(r["list_id"] == list_id for r in self.queue):
                    return
                
                self.queue.append({"action": action, "list_id": list_id})
                self.db_insert(action, list_id)

    def next(self):
        with self.lock:
            if not self.queue:
                return
            return self.queue[0]

    def remove_first(self):
        with self.lock:
            if not self.queue:
                return
            first = self.queue.pop(0)
            self.db_delete(first["action"], first["list_id"])

    ##### DB management functions #####
    def db_insert(self, action, list_id):
        try:
            self.db_cursor.execute(
                "INSERT INTO RequestQueue (action, list_id) VALUES (?, ?)",
                (action, list_id)
            )
            self.db_conn.commit()
        except Exception as e:
            print("[DB] Insert failed:", e)


    def db_delete(self, action, list_id=None):
        try:
            if list_id is None:
                # Delete all rows with this action
                self.db_cursor.execute(
                    "DELETE FROM RequestQueue WHERE action = ?",
                    (action,)
                )
            else:
                # Delete specific (action, list_id)
                self.db_cursor.execute(
                    "DELETE FROM RequestQueue WHERE action = ? AND list_id = ?",
                    (action, list_id)
                )
            self.db_conn.commit()
        except Exception as e:
            print("[DB] Delete failed:", e)


    def db_load(self):
        try:
            self.db_cursor.execute(
                "SELECT action, list_id FROM RequestQueue ORDER BY rowid ASC"
            )
            rows = self.db_cursor.fetchall()
    
            return [{"action": r[0], "list_id": r[1]} for r in rows]
        except Exception as e:
            print("[DB] Load failed:", e)
            return []

            
