"""Durable outbox: messages the server has not acknowledged yet survive a
restart. The in-memory queue is the working copy; this only mirrors it."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import List, Optional, Tuple, Union

from ._codec import V5, Publish, decode, encode_publish


class Store:
    def __init__(self, path: Union[str, Path]):
        p = Path(path)
        if p.parent and not p.parent.exists():
            p.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(str(p), isolation_level=None)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("CREATE TABLE IF NOT EXISTS outbox (id INTEGER PRIMARY KEY AUTOINCREMENT, packet BLOB NOT NULL)")

    def load(self) -> List[Tuple[int, Publish]]:
        out = []
        for rowid, blob in self.db.execute("SELECT id, packet FROM outbox ORDER BY id"):
            pkt, _ = decode(bytearray(blob), V5, 1 << 30)
            if isinstance(pkt, Publish):
                out.append((rowid, pkt))
        return out

    def put(self, p: Publish) -> Optional[int]:
        q = Publish(p.topic, p.payload, p.qos, p.retain, False, 1 if p.qos else 0, p.props)
        try:
            return self.db.execute("INSERT INTO outbox (packet) VALUES (?)", (encode_publish(q, V5),)).lastrowid
        except sqlite3.Error:
            return None

    def remove(self, rowid: int) -> None:
        try:
            self.db.execute("DELETE FROM outbox WHERE id = ?", (rowid,))
        except sqlite3.Error:
            pass

    def close(self) -> None:
        self.db.close()
