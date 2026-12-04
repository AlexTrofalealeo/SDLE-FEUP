"""
HashRing Orchestrator
Manages the consistent hash ring and handles server registration/rebalancing.
"""

import hashlib
import json
import zmq
import threading
import time
import os
from collections import defaultdict

class HashRing:
    def __init__(self, num_servers=6):
        self.num_servers = num_servers
        self.nodes = []  # [{"port": "3500", "hash": int}, ...]
        self.lock = threading.Lock()
        
    def add_server(self, port):
        """Add a server to the ring"""
        with self.lock:
            node_hash = self._hash(port)
            self.nodes.append({"port": port, "hash": node_hash})
            self.nodes.sort(key=lambda x: x["hash"])
            return node_hash
    
    def remove_server(self, port):
        """Remove a server from the ring"""
        with self.lock:
            self.nodes = [n for n in self.nodes if n["port"] != port]
    
    def _hash(self, key: str) -> int:
        """SHA-256 hash"""
        hash_obj = hashlib.sha256(key.encode('utf-8'))
        return int(hash_obj.hexdigest(), 16)
    
    def get_port(self, list_id: str) -> str:
        """Get the responsible server port for a list ID"""
        with self.lock:
            if not self.nodes:
                return None
            key_hash = self._hash(list_id)
            for node in self.nodes:
                if key_hash <= node["hash"]:
                    return node["port"]
            return self.nodes[0]["port"]
    
    def get_ranges(self):
        """Get the hash ranges for each server"""
        with self.lock:
            ranges = []
            for i, node in enumerate(self.nodes):
                prev_hash = self.nodes[i-1]["hash"]
                curr_hash = node["hash"]
                ranges.append({
                    "port": node["port"],
                    "hash": curr_hash,
                    "range": f"({prev_hash}, {curr_hash}]"
                })
            return ranges
