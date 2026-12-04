# Custom in-memory key-value index without built-in dict/map
# bm0842

from dataclasses import dataclass, field
import time


@dataclass
class Entry:
    key: str
    kind: str
    value: object
    expires_at: float | None = None


@dataclass
class CustomIndex:
    _entries: list[Entry] = field(default_factory=list)

    def _is_expired(self, entry: Entry, now: float | None = None) -> bool:
        if entry.expires_at is None:
            return False
        current = time.time() if now is None else now
        return current >= entry.expires_at

    def _find_index(self, key: str, purge_expired: bool = True) -> int:
        now = time.time()
        for idx, entry in enumerate(self._entries):
            if entry.key == key:
                if purge_expired and self._is_expired(entry, now):
                    self._entries.pop(idx)
                    return -1
                return idx
        return -1

    def purge_all_expired(self) -> None:
        now = time.time()
        self._entries = [e for e in self._entries if not self._is_expired(e, now)]

    def get_entry(self, key: str) -> Entry | None:
        idx = self._find_index(key, purge_expired=True)
        if idx == -1:
            return None
        return self._entries[idx]

    def set_string(self, key: str, value: str, expires_at: float | None = None) -> None:
        idx = self._find_index(key, purge_expired=True)
        entry = Entry(key=key, kind="string", value=value, expires_at=expires_at)
        if idx != -1:
            self._entries[idx] = entry
        else:
            self._entries.append(entry)

    def delete(self, key: str) -> bool:
        idx = self._find_index(key, purge_expired=False)
        if idx == -1:
            return False
        self._entries.pop(idx)
        return True

    def exists(self, key: str) -> bool:
        return self._find_index(key, purge_expired=True) != -1

    def expire(self, key: str, seconds: int) -> bool:
        idx = self._find_index(key, purge_expired=True)
        if idx == -1:
            return False
        self._entries[idx].expires_at = time.time() + seconds
        return True

    def ttl(self, key: str) -> int:
        idx = self._find_index(key, purge_expired=True)
        if idx == -1:
            return -2
        entry = self._entries[idx]
        if entry.expires_at is None:
            return -1
        return max(0, int(entry.expires_at - time.time()))

    def keys_in_range(self, start: str, end: str) -> list[str]:
        self.purge_all_expired()
        matched = [e.key for e in self._entries if start <= e.key <= end]
        matched.sort()
        return matched

    def clear(self) -> None:
        self._entries.clear()

    def snapshot_entries(self) -> list[Entry]:
        self.purge_all_expired()
        copied: list[Entry] = []
        for e in self._entries:
            if e.kind == "hash" and isinstance(e.value, list):
                val_copy: object = [[pair[0], pair[1]] for pair in e.value]
            elif e.kind == "list" and isinstance(e.value, list):
                val_copy = list(e.value)
            else:
                val_copy = e.value
            copied.append(Entry(key=e.key, kind=e.kind, value=val_copy, expires_at=e.expires_at))
        return copied

    def restore_entries(self, entries: list[Entry]) -> None:
        self._entries = entries
