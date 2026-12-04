"""SQLite storage for wallets, schedules and the charge history."""

import sqlite3
from datetime import datetime
from zoneinfo import ZoneInfo

FAILED_STATUSES = ("failed",)

SCHEMA = """
CREATE TABLE IF NOT EXISTS wallets (
    name       TEXT PRIMARY KEY,
    network    TEXT NOT NULL,
    phone      TEXT NOT NULL,
    created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS schedules (
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    amount_pesewas INTEGER NOT NULL,
    target         TEXT NOT NULL,
    freq           TEXT NOT NULL,
    day            INTEGER,
    at             TEXT NOT NULL,
    chat_id        INTEGER NOT NULL,
    active         INTEGER NOT NULL DEFAULT 1,
    created_at     TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS charges (
    reference      TEXT PRIMARY KEY,
    wallet         TEXT NOT NULL,
    network        TEXT NOT NULL,
    phone          TEXT NOT NULL,
    amount_pesewas INTEGER NOT NULL,
    status         TEXT NOT NULL,
    message        TEXT,
    source         TEXT NOT NULL,
    created_at     TEXT NOT NULL,
    updated_at     TEXT NOT NULL
);
"""


class Store:
    def __init__(self, path: str, tz: ZoneInfo):
        self.tz = tz
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.executescript(SCHEMA)
        self.db.commit()

    def _now(self) -> str:
        return datetime.now(self.tz).isoformat(timespec="seconds")

    # wallets ---------------------------------------------------------------
    def save_wallet(self, name: str, network: str, phone: str) -> None:
        self.db.execute(
            "INSERT INTO wallets(name, network, phone, created_at) VALUES (?,?,?,?) "
            "ON CONFLICT(name) DO UPDATE SET network=excluded.network, phone=excluded.phone",
            (name, network, phone, self._now()),
        )
        self.db.commit()

    def wallets(self) -> list[sqlite3.Row]:
        return self.db.execute("SELECT * FROM wallets ORDER BY created_at, name").fetchall()

    def wallet(self, name: str) -> sqlite3.Row | None:
        return self.db.execute("SELECT * FROM wallets WHERE name = ?", (name,)).fetchone()

    def remove_wallet(self, name: str) -> bool:
        cur = self.db.execute("DELETE FROM wallets WHERE name = ?", (name,))
        self.db.commit()
        return cur.rowcount > 0

    # schedules -------------------------------------------------------------
    def add_schedule(self, amount_pesewas: int, target: str, freq: str, day: int | None,
                     at: str, chat_id: int) -> int:
        cur = self.db.execute(
            "INSERT INTO schedules(amount_pesewas, target, freq, day, at, chat_id, created_at) "
            "VALUES (?,?,?,?,?,?,?)",
            (amount_pesewas, target, freq, day, at, chat_id, self._now()),
        )
        self.db.commit()
        return cur.lastrowid

    def schedules(self) -> list[sqlite3.Row]:
        return self.db.execute("SELECT * FROM schedules WHERE active = 1 ORDER BY id").fetchall()

    def schedule(self, schedule_id: int) -> sqlite3.Row | None:
        return self.db.execute(
            "SELECT * FROM schedules WHERE id = ? AND active = 1", (schedule_id,)
        ).fetchone()

    def deactivate_schedule(self, schedule_id: int) -> bool:
        cur = self.db.execute(
            "UPDATE schedules SET active = 0 WHERE id = ? AND active = 1", (schedule_id,)
        )
        self.db.commit()
        return cur.rowcount > 0

    # charges ---------------------------------------------------------------
    def add_charge(self, reference: str, wallet: sqlite3.Row, amount_pesewas: int,
                   status: str, source: str) -> None:
        now = self._now()
        self.db.execute(
            "INSERT INTO charges(reference, wallet, network, phone, amount_pesewas, status, "
            "source, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
            (reference, wallet["name"], wallet["network"], wallet["phone"], amount_pesewas,
             status, source, now, now),
        )
        self.db.commit()

    def update_charge(self, reference: str, status: str, message: str | None = None) -> None:
        self.db.execute(
            "UPDATE charges SET status = ?, message = COALESCE(?, message), updated_at = ? "
            "WHERE reference = ?",
            (status, message, self._now(), reference),
        )
        self.db.commit()

    def charge(self, reference: str) -> sqlite3.Row | None:
        return self.db.execute("SELECT * FROM charges WHERE reference = ?", (reference,)).fetchone()

    def recent_charges(self, limit: int = 10) -> list[sqlite3.Row]:
        return self.db.execute(
            "SELECT * FROM charges ORDER BY created_at DESC, rowid DESC LIMIT ?", (limit,)
        ).fetchall()

    def total_today(self) -> int:
        """Pesewas charged today, counting successful and still-pending charges."""
        today = datetime.now(self.tz).date().isoformat()
        row = self.db.execute(
            "SELECT COALESCE(SUM(amount_pesewas), 0) FROM charges "
            "WHERE substr(created_at, 1, 10) = ? AND status NOT IN (%s)"
            % ",".join("?" * len(FAILED_STATUSES)),
            (today, *FAILED_STATUSES),
        ).fetchone()
        return int(row[0])
