# Core key-value engine supporting strings, hashes, lists, TTLs, and transactions
# bm0842

import time

from kvstore.index import CustomIndex, Entry
from kvstore.storage import AppendOnlyLog


class KVEngine:
    def __init__(self, db_path: str = "data.db") -> None:
        self.index = CustomIndex()
        self.log = AppendOnlyLog(db_path)
        self._in_tx = False
        self._tx_queue: list[list[str]] = []
        self._replay_log()

    def _replay_log(self) -> None:
        for record in self.log.replay():
            op = record.get("op")
            if op == "SET":
                key = record.get("key")
                val = record.get("value")
                expires_at = record.get("expires_at")
                if isinstance(key, str) and isinstance(val, str):
                    exp = float(expires_at) if isinstance(expires_at, (int, float)) else None
                    self.index.set_string(key, val, expires_at=exp)
            elif op == "DEL":
                key = record.get("key")
                if isinstance(key, str):
                    self.index.delete(key)
            elif op == "FLUSHDB":
                self.index.clear()
            elif op == "EXPIRE":
                key = record.get("key")
                expires_at = record.get("expires_at")
                if isinstance(key, str) and isinstance(expires_at, (int, float)):
                    entry = self.index.get_entry(key)
                    if entry is not None:
                        entry.expires_at = float(expires_at)
            elif op == "HSET":
                key = record.get("key")
                field = record.get("field")
                val = record.get("value")
                if isinstance(key, str) and isinstance(field, str) and isinstance(val, str):
                    self._apply_hset(key, field, val)
            elif op == "HDEL":
                key = record.get("key")
                field = record.get("field")
                if isinstance(key, str) and isinstance(field, str):
                    self._apply_hdel(key, field)
            elif op == "LPUSH":
                key = record.get("key")
                val = record.get("value")
                if isinstance(key, str) and isinstance(val, str):
                    self._apply_lpush(key, val)
            elif op == "RPUSH":
                key = record.get("key")
                val = record.get("value")
                if isinstance(key, str) and isinstance(val, str):
                    self._apply_rpush(key, val)
            elif op == "LPOP":
                key = record.get("key")
                if isinstance(key, str):
                    self._apply_lpop(key)
            elif op == "RPOP":
                key = record.get("key")
                if isinstance(key, str):
                    self._apply_rpop(key)

    def _get_or_init_hash(self, key: str) -> tuple[Entry | None, list[list[str]] | None]:
        entry = self.index.get_entry(key)
        if entry is None:
            pairs: list[list[str]] = []
            created = Entry(key=key, kind="hash", value=pairs, expires_at=None)
            self.index._entries.append(created)
            return created, pairs
        if entry.kind != "hash" or not isinstance(entry.value, list):
            return None, None
        return entry, entry.value

    def _apply_hset(self, key: str, field: str, value: str) -> int:
        _, pairs = self._get_or_init_hash(key)
        if pairs is None:
            raise TypeError("WRONGTYPE")
        for pair in pairs:
            if pair[0] == field:
                pair[1] = value
                return 0
        pairs.append([field, value])
        return 1

    def _apply_hdel(self, key: str, field: str) -> int:
        entry = self.index.get_entry(key)
        if entry is None:
            return 0
        if entry.kind != "hash" or not isinstance(entry.value, list):
            raise TypeError("WRONGTYPE")
        for idx, pair in enumerate(entry.value):
            if pair[0] == field:
                entry.value.pop(idx)
                return 1
        return 0

    def _get_or_init_list(self, key: str) -> list[str] | None:
        entry = self.index.get_entry(key)
        if entry is None:
            items: list[str] = []
            created = Entry(key=key, kind="list", value=items, expires_at=None)
            self.index._entries.append(created)
            return items
        if entry.kind != "list" or not isinstance(entry.value, list):
            return None
        return entry.value

    def _apply_lpush(self, key: str, value: str) -> int:
        items = self._get_or_init_list(key)
        if items is None:
            raise TypeError("WRONGTYPE")
        items.insert(0, value)
        return len(items)

    def _apply_rpush(self, key: str, value: str) -> int:
        items = self._get_or_init_list(key)
        if items is None:
            raise TypeError("WRONGTYPE")
        items.append(value)
        return len(items)

    def _apply_lpop(self, key: str) -> str | None:
        entry = self.index.get_entry(key)
        if entry is None:
            return None
        if entry.kind != "list" or not isinstance(entry.value, list):
            raise TypeError("WRONGTYPE")
        if not entry.value:
            return None
        return entry.value.pop(0)

    def _apply_rpop(self, key: str) -> str | None:
        entry = self.index.get_entry(key)
        if entry is None:
            return None
        if entry.kind != "list" or not isinstance(entry.value, list):
            raise TypeError("WRONGTYPE")
        if not entry.value:
            return None
        return entry.value.pop()

    def _tx_preview_engine(self) -> "KVEngine":
        preview = KVEngine.__new__(KVEngine)
        preview.index = CustomIndex()
        preview.index.restore_entries(self.index.snapshot_entries())
        preview.log = self.log
        preview._in_tx = False
        preview._tx_queue = []
        for item in self._tx_queue:
            preview._run_command(item)
        return preview

    def execute(self, tokens: list[str]) -> str:
        if not tokens:
            return ""
        cmd = tokens[0].upper()

        if cmd in ("MULTI", "BEGIN"):
            if self._in_tx:
                return f"ERR nested {cmd} is not allowed"
            self._in_tx = True
            self._tx_queue = []
            return "OK"

        if cmd in ("DISCARD", "ABORT"):
            if not self._in_tx:
                return f"ERR {cmd} without transaction"
            self._in_tx = False
            self._tx_queue = []
            return "OK"

        if cmd in ("EXEC", "COMMIT"):
            if not self._in_tx:
                return f"ERR {cmd} without transaction"
            queued = list(self._tx_queue)
            self._in_tx = False
            self._tx_queue = []
            results = [self._run_command(item) for item in queued]
            return "\n".join(results)

        if self._in_tx:
            if cmd == "GET":
                return self._tx_preview_engine()._run_command(tokens)
            self._tx_queue.append(tokens)
            return "QUEUED"

        return self._run_command(tokens)

    def _run_command(self, tokens: list[str]) -> str:
        cmd = tokens[0].upper()
        args = tokens[1:]

        if cmd == "PING":
            return "PONG"

        if cmd == "SET":
            if len(args) < 2:
                return "ERR wrong number of arguments for 'SET'"
            key, value = args[0], args[1]
            expires_at: float | None = None
            if len(args) == 4 and args[2].upper() == "EX":
                try:
                    ttl_sec = int(args[3])
                except ValueError:
                    return "ERR value is not an integer or out of range"
                expires_at = time.time() + ttl_sec
            elif len(args) != 2:
                return "ERR syntax error"
            self.index.set_string(key, value, expires_at=expires_at)
            self.log.append({"op": "SET", "key": key, "value": value, "expires_at": expires_at})
            return "OK"

        if cmd == "GET":
            if len(args) != 1:
                return "ERR wrong number of arguments for 'GET'"
            entry = self.index.get_entry(args[0])
            if entry is None:
                return ""
            if entry.kind != "string":
                return "ERR Operation against a key holding the wrong kind of value"
            return str(entry.value)

        if cmd == "MSET":
            if len(args) < 2 or len(args) % 2 != 0:
                return "ERR wrong number of arguments for 'MSET'"
            for i in range(0, len(args), 2):
                key, value = args[i], args[i + 1]
                self.index.set_string(key, value, expires_at=None)
                self.log.append({"op": "SET", "key": key, "value": value, "expires_at": None})
            return "OK"

        if cmd == "MGET":
            if len(args) < 1:
                return "ERR wrong number of arguments for 'MGET'"
            values: list[str] = []
            for key in args:
                entry = self.index.get_entry(key)
                if entry is None:
                    values.append("")
                elif entry.kind != "string":
                    values.append("ERR")
                else:
                    values.append(str(entry.value))
            return "\n".join(values)

        if cmd == "DEL":
            if len(args) < 1:
                return "ERR wrong number of arguments for 'DEL'"
            removed = 0
            for key in args:
                if self.index.delete(key):
                    removed += 1
                    self.log.append({"op": "DEL", "key": key})
            return str(removed)

        if cmd == "EXISTS":
            if len(args) != 1:
                return "ERR wrong number of arguments for 'EXISTS'"
            return "1" if self.index.exists(args[0]) else "0"

        if cmd == "FLUSHDB":
            if len(args) != 0:
                return "ERR wrong number of arguments for 'FLUSHDB'"
            self.index.clear()
            self.log.rewrite([])
            return "OK"

        if cmd == "EXPIRE":
            if len(args) != 2:
                return "ERR wrong number of arguments for 'EXPIRE'"
            try:
                seconds = int(args[1])
            except ValueError:
                return "ERR value is not an integer or out of range"
            if not self.index.expire(args[0], seconds):
                return "0"
            entry = self.index.get_entry(args[0])
            exp_val = entry.expires_at if entry is not None else None
            self.log.append({"op": "EXPIRE", "key": args[0], "expires_at": exp_val})
            return "1"

        if cmd == "TTL":
            if len(args) != 1:
                return "ERR wrong number of arguments for 'TTL'"
            return str(self.index.ttl(args[0]))

        if cmd in ("INCR", "DECR"):
            if len(args) != 1:
                return f"ERR wrong number of arguments for '{cmd}'"
            delta = 1 if cmd == "INCR" else -1
            entry = self.index.get_entry(args[0])
            if entry is None:
                current = 0
                exp = None
            else:
                if entry.kind != "string":
                    return "ERR Operation against a key holding the wrong kind of value"
                try:
                    current = int(str(entry.value))
                except ValueError:
                    return "ERR value is not an integer or out of range"
                exp = entry.expires_at
            updated = current + delta
            self.index.set_string(args[0], str(updated), expires_at=exp)
            self.log.append({"op": "SET", "key": args[0], "value": str(updated), "expires_at": exp})
            return str(updated)

        if cmd == "HSET":
            if len(args) != 3:
                return "ERR wrong number of arguments for 'HSET'"
            try:
                created = self._apply_hset(args[0], args[1], args[2])
            except TypeError:
                return "ERR Operation against a key holding the wrong kind of value"
            self.log.append({"op": "HSET", "key": args[0], "field": args[1], "value": args[2]})
            return str(created)

        if cmd == "HGET":
            if len(args) != 2:
                return "ERR wrong number of arguments for 'HGET'"
            entry = self.index.get_entry(args[0])
            if entry is None:
                return ""
            if entry.kind != "hash" or not isinstance(entry.value, list):
                return "ERR Operation against a key holding the wrong kind of value"
            for pair in entry.value:
                if pair[0] == args[1]:
                    return str(pair[1])
            return ""

        if cmd == "HDEL":
            if len(args) != 2:
                return "ERR wrong number of arguments for 'HDEL'"
            try:
                deleted = self._apply_hdel(args[0], args[1])
            except TypeError:
                return "ERR Operation against a key holding the wrong kind of value"
            if deleted:
                self.log.append({"op": "HDEL", "key": args[0], "field": args[1]})
            return str(deleted)

        if cmd == "HGETALL":
            if len(args) != 1:
                return "ERR wrong number of arguments for 'HGETALL'"
            entry = self.index.get_entry(args[0])
            if entry is None:
                return ""
            if entry.kind != "hash" or not isinstance(entry.value, list):
                return "ERR Operation against a key holding the wrong kind of value"
            flat: list[str] = []
            for pair in entry.value:
                flat.append(str(pair[0]))
                flat.append(str(pair[1]))
            return "\n".join(flat)

        if cmd in ("LPUSH", "RPUSH"):
            if len(args) != 2:
                return f"ERR wrong number of arguments for '{cmd}'"
            try:
                size = (
                    self._apply_lpush(args[0], args[1])
                    if cmd == "LPUSH"
                    else self._apply_rpush(args[0], args[1])
                )
            except TypeError:
                return "ERR Operation against a key holding the wrong kind of value"
            self.log.append({"op": cmd, "key": args[0], "value": args[1]})
            return str(size)

        if cmd in ("LPOP", "RPOP"):
            if len(args) != 1:
                return f"ERR wrong number of arguments for '{cmd}'"
            try:
                popped = (
                    self._apply_lpop(args[0])
                    if cmd == "LPOP"
                    else self._apply_rpop(args[0])
                )
            except TypeError:
                return "ERR Operation against a key holding the wrong kind of value"
            if popped is None:
                return ""
            self.log.append({"op": cmd, "key": args[0]})
            return popped

        if cmd == "LRANGE":
            if len(args) != 3:
                return "ERR wrong number of arguments for 'LRANGE'"
            try:
                start = int(args[1])
                stop = int(args[2])
            except ValueError:
                return "ERR value is not an integer or out of range"
            entry = self.index.get_entry(args[0])
            if entry is None:
                return ""
            if entry.kind != "list" or not isinstance(entry.value, list):
                return "ERR Operation against a key holding the wrong kind of value"
            length = len(entry.value)
            if length == 0:
                return ""
            if start < 0:
                start = max(0, length + start)
            if stop < 0:
                stop = length + stop
            if start > stop or start >= length:
                return ""
            stop = min(stop, length - 1)
            return "\n".join(str(x) for x in entry.value[start : stop + 1])

        if cmd == "RANGE":
            if len(args) != 2:
                return "ERR wrong number of arguments for 'RANGE'"
            keys = self.index.keys_in_range(args[0], args[1])
            if not keys:
                return "[]"
            return "[" + " ".join(keys) + " END]"

        return f"ERR unknown command '{cmd}'"
