from dataclasses import dataclass


# -------------------------
# Data type stored in registers
# -------------------------
@dataclass
class Item:
    name: str
    target_qty: int
    acquired_qty: int

    def to_dict(self):
        return {
            "name": self.name,
            "target_qty": self.target_qty,
            "acquired_qty": self.acquired_qty
        }

    @staticmethod
    def from_dict(d):
        return Item(
            name=d["name"],
            target_qty=d["target_qty"],
            acquired_qty=d["acquired_qty"]
        )


# -------------------------
# LWW Register
# -------------------------
class LWWRegister:
    # state: { timestamp, peer_id, value }
    state: dict
    
    def __init__(self, value: Item, timestamp: int, peer_id: int, deleted: bool=False):
        self.state = {
            "timestamp": int(timestamp),
            "peer_id": str(peer_id),
            "value": value,
            "deleted": deleted,
        }

    def value(self):
        return self.state["value"]

    def merge(self, other: "LWWRegister") -> "LWWRegister":
        a = self.state
        b = other.state

        if a["timestamp"] > b["timestamp"]:
            return self
        if a["timestamp"] == b["timestamp"] and a["peer_id"] > b["peer_id"]: # tie-breaker -> by client id
            return self
        return other
    
    def to_dict(self):
        return {
            "timestamp": self.state["timestamp"],
            "peer_id": self.state["peer_id"],
            "value": self.state["value"].to_dict(),
            "deleted": self.state["deleted"],
        }

    @staticmethod
    def from_dict(d):
        return LWWRegister(Item.from_dict(d["value"]), d["timestamp"], d["peer_id"], d["deleted"])


# -------------------------
# LWW Map
# -------------------------
class LWWMap:
    # state: { key -> LWWRegister }
    state: dict

    def __init__(self):
        self.state = {}

    def value(self):
        return {k: reg.value() for k, reg in self.state.items()}

    def merge(self, other: "LWWMap"):
        for k, reg_remote in other.state.items():
            if k in self.state:
                self.state[k] = self.state[k].merge(reg_remote)
            else:
                self.state[k] = reg_remote
            if self.state[k].state["deleted"]:
                del self.state[k]
        if not other.state:
            keys_to_delete = [ k for k, reg in self.state.items() if reg.state.get("deleted", False) ]
            for k in keys_to_delete:
                del self.state[k]
    
    def to_dict(self):
        return {k: reg.to_dict() for k, reg in self.state.items()}

    @staticmethod
    def from_dict(d):
        m = LWWMap()
        for k, reg_dict in d.items():
            m.state[k] = LWWRegister.from_dict(reg_dict)
        return m


# -------------------------
# ShopList
# -------------------------
@dataclass
class ShopList:
    id: str
    list: LWWMap
    name: str = None

    def to_dict(self):
        return {
            "list_id": self.id,
            "list_name": self.name,
            "list": self.list.to_dict(),
        }
    
    @staticmethod
    def from_dict(d):
        return ShopList(d["list_id"], LWWMap.from_dict(d["list"]), d["list_name"])

