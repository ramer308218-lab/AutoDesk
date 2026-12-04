"""SQLite storage for bulk debit batches.

Item statuses
  queued     waiting its turn
  sending    request going to Paystack right now
  prompted   prompt is on the customer's phone; being tracked
  action     card charge waiting for the customer to pass their bank's check (a link)
  paid       money received
  failed     declined, insufficient funds, invalid number...
  expired    customer didn't approve in time
  skipped    not charged (already paid recently)
  cancelled  batch was cancelled before this number's turn
"""

import json
import secrets
import sqlite3
import time
from collections import namedtuple
from datetime import datetime
from zoneinfo import ZoneInfo

OPEN = ("sending", "prompted", "action")    # a number with one of these never gets another charge
RETRYABLE = ("failed", "expired")
CHARGE_BY_ALIASES = {"card_first": "saved_first", "card_only": "saved_only"}

# How one customer in a new collection will be charged
Plan = namedtuple("Plan", "status method card_id mandate_id message")
FINAL = ("paid", "failed", "expired", "skipped", "cancelled")

SCHEMA = """
CREATE TABLE IF NOT EXISTS batches (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    name        TEXT NOT NULL,
    status      TEXT NOT NULL,              -- running | paused | done | cancelled
    created_at  TEXT NOT NULL,
    finished_at TEXT
);
CREATE TABLE IF NOT EXISTS items (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id        INTEGER NOT NULL REFERENCES batches(id),
    line            INTEGER,
    phone           TEXT NOT NULL,
    network         TEXT NOT NULL,
    amount_pesewas  INTEGER NOT NULL,
    email           TEXT,
    name            TEXT,
    status          TEXT NOT NULL,
    reference       TEXT NOT NULL UNIQUE,
    prev_reference  TEXT,
    paid_reference  TEXT,
    attempt         INTEGER NOT NULL DEFAULT 1,
    message         TEXT,
    sent_at         REAL,
    next_check_at   REAL,
    done_at         REAL,
    updated_at      TEXT NOT NULL,
    UNIQUE (batch_id, phone)                -- the same number can't be in a batch twice
);
CREATE INDEX IF NOT EXISTS items_by_status ON items(status, batch_id, id);
CREATE INDEX IF NOT EXISTS items_by_phone  ON items(phone, status);
CREATE TABLE IF NOT EXISTS refs (           -- every reference ever sent, for webhooks
    reference TEXT PRIMARY KEY,
    item_id   INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS cards (
    id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    phone              TEXT NOT NULL,
    email              TEXT NOT NULL,          -- must stay the same: Paystack only charges with it
    name               TEXT,
    authorization_code TEXT NOT NULL,
    signature          TEXT,                   -- identifies the physical card
    card_type          TEXT,
    last4              TEXT,
    bank               TEXT,
    exp_month          TEXT,
    exp_year           TEXT,
    source             TEXT NOT NULL,          -- signup | import
    consent_text       TEXT,
    consented_at       TEXT,
    active             INTEGER NOT NULL DEFAULT 1,
    created_at         TEXT NOT NULL,
    updated_at         TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS cards_by_phone ON cards(phone, active);
CREATE TABLE IF NOT EXISTS mandates (       -- MoMo auto-debit approvals (Hubtel Direct Debit)
    id                INTEGER PRIMARY KEY AUTOINCREMENT,
    phone             TEXT NOT NULL,
    network           TEXT NOT NULL,
    name              TEXT,
    provider          TEXT NOT NULL DEFAULT 'hubtel',
    status            TEXT NOT NULL,           -- pending | approved | failed | cancelled
    reference         TEXT NOT NULL UNIQUE,    -- clientReferenceId sent to Hubtel
    preapproval_id    TEXT,
    verification_type TEXT,                    -- USSD | OTP
    otp_prefix        TEXT,
    message           TEXT,
    consent_text      TEXT,
    ip                TEXT,
    created_at        TEXT NOT NULL,
    created_ts        REAL NOT NULL,
    updated_at        TEXT NOT NULL,
    approved_at       TEXT
);
CREATE INDEX IF NOT EXISTS mandates_by_phone ON mandates(phone, status);
CREATE TABLE IF NOT EXISTS card_signups (
    reference    TEXT PRIMARY KEY,
    phone        TEXT NOT NULL,
    email        TEXT NOT NULL,
    name         TEXT,
    consent_text TEXT,
    status       TEXT NOT NULL,                -- started | saved | failed
    message      TEXT,
    refunded     INTEGER NOT NULL DEFAULT 0,
    created_at   TEXT NOT NULL,
    updated_at   TEXT NOT NULL
);
"""

ITEM_COLUMNS_ADDED_LATER = {
    "method": "TEXT NOT NULL DEFAULT 'momo'",   # momo (PIN prompt) | card | mandate (MoMo auto-debit)
    "card_id": "INTEGER",
    "auth_url": "TEXT",
    "mandate_id": "INTEGER",
    "provider": "TEXT",                         # paystack | hubtel: who handled the current attempt
    "prev_provider": "TEXT",                    # who handled the previous attempt (for safe retries)
    "hint": "TEXT",                             # unverified news from a provider callback
}


def new_reference(batch_id: int, line: int, attempt: int) -> str:
    """Letters and digits only, under 36 characters: accepted by both Paystack and Hubtel."""
    return f"BK{batch_id}L{line}A{attempt}X{secrets.token_hex(4)}"


class BulkStore:
    def __init__(self, path: str, tz: ZoneInfo):
        self.tz = tz
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript(SCHEMA)
        existing = {r["name"] for r in self.db.execute("PRAGMA table_info(items)")}
        for column, kind in ITEM_COLUMNS_ADDED_LATER.items():
            if column not in existing:
                self.db.execute(f"ALTER TABLE items ADD COLUMN {column} {kind}")
        self.db.commit()

    def _now_text(self) -> str:
        return datetime.now(self.tz).isoformat(timespec="seconds")

    # batches -----------------------------------------------------------------------------
    def recently_paid(self, phones: list[str], hours: float) -> dict:
        """phone -> batch id, for numbers paid within the last `hours` (any batch)."""
        if hours <= 0 or not phones:
            return {}
        since = time.time() - hours * 3600
        found = {}
        for start in range(0, len(phones), 500):
            chunk = phones[start:start + 500]
            rows = self.db.execute(
                f"SELECT phone, batch_id FROM items WHERE status = 'paid' AND done_at >= ? "
                f"AND phone IN ({','.join('?' * len(chunk))})", (since, *chunk)).fetchall()
            found.update({r["phone"]: r["batch_id"] for r in rows})
        return found

    def plan(self, rows: list, skip_paid_hours: float, charge_by: str, use_mandates: bool = False) -> list:
        """How each row will be charged. charge_by: momo | saved_first | saved_only.
        Saved payments are a card (Paystack) first, then a MoMo auto-debit approval (Hubtel)."""
        charge_by = CHARGE_BY_ALIASES.get(charge_by, charge_by)
        phones = [r.phone for r in rows]
        recent = self.recently_paid(phones, skip_paid_hours)
        cards = self.active_cards_for(phones) if charge_by != "momo" else {}
        mandates = self.approved_mandates_for(phones) if charge_by != "momo" and use_mandates else {}
        plan = []
        for r in rows:
            if r.phone in recent:
                plan.append(Plan("skipped", "momo", None, None, f"Already paid in batch #{recent[r.phone]}"))
            elif r.phone in cards:
                plan.append(Plan("queued", "card", cards[r.phone]["id"], None, None))
            elif r.phone in mandates:
                plan.append(Plan("queued", "mandate", None, mandates[r.phone]["id"], None))
            elif charge_by == "saved_only":
                plan.append(Plan("skipped", "momo", None, None, "No saved payment"))
            else:
                plan.append(Plan("queued", "momo", None, None, None))
        return plan

    def create_batch(self, name: str, rows: list, skip_paid_hours: float, start: bool,
                     charge_by: str = "momo", use_mandates: bool = False) -> int:
        plan = self.plan(rows, skip_paid_hours, charge_by, use_mandates)
        now = self._now_text()
        with self.db:
            cur = self.db.execute("INSERT INTO batches(name, status, created_at) VALUES (?,?,?)",
                                  (name, "running" if start else "paused", now))
            batch_id = cur.lastrowid
            for r, pl in zip(rows, plan):
                reference = new_reference(batch_id, r.line, 1)
                cur = self.db.execute(
                    "INSERT INTO items(batch_id, line, phone, network, amount_pesewas, email, name, "
                    "status, reference, message, method, card_id, mandate_id, updated_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (batch_id, r.line, r.phone, r.network, r.amount_pesewas, r.email, r.name,
                     pl.status, reference, pl.message, pl.method, pl.card_id, pl.mandate_id, now))
                self.db.execute("INSERT INTO refs(reference, item_id) VALUES (?,?)",
                                (reference, cur.lastrowid))
        return batch_id

    def set_batch_status(self, batch_id: int, status: str) -> bool:
        finished = self._now_text() if status in ("done", "cancelled") else None
        with self.db:
            cur = self.db.execute(
                "UPDATE batches SET status = ?, finished_at = COALESCE(?, finished_at) "
                "WHERE id = ? AND status NOT IN ('cancelled')", (status, finished, batch_id))
            if status == "cancelled":
                self.db.execute(
                    "UPDATE items SET status = 'cancelled', message = 'Batch cancelled', updated_at = ? "
                    "WHERE batch_id = ? AND status = 'queued'", (self._now_text(), batch_id))
        return cur.rowcount > 0

    def batch(self, batch_id: int) -> sqlite3.Row | None:
        return self.db.execute("SELECT * FROM batches WHERE id = ?", (batch_id,)).fetchone()

    def batch_summaries(self, batch_id: int | None = None) -> list[dict]:
        where = "WHERE b.id = ?" if batch_id else ""
        params = (batch_id,) if batch_id else ()
        batches = self.db.execute(
            f"SELECT b.* FROM batches b {where} ORDER BY b.id DESC LIMIT 100", params).fetchall()
        out = []
        for b in batches:
            counts = {r["status"]: (r["n"], r["amount"]) for r in self.db.execute(
                "SELECT status, COUNT(*) n, SUM(amount_pesewas) amount FROM items "
                "WHERE batch_id = ? GROUP BY status", (b["id"],))}
            total = sum(n for n, _ in counts.values())
            out.append({
                "id": b["id"], "name": b["name"], "status": b["status"],
                "created_at": b["created_at"], "finished_at": b["finished_at"],
                "total": total,
                "total_pesewas": sum(a or 0 for _, a in counts.values()),
                "counts": {s: n for s, (n, _) in counts.items()},
                "paid_pesewas": (counts.get("paid", (0, 0))[1] or 0),
                "done": sum(n for s, (n, _) in counts.items() if s in FINAL),
            })
        return out

    def close_finished_batches(self) -> None:
        with self.db:
            self.db.execute(
                "UPDATE batches SET status = 'done', finished_at = ? WHERE status = 'running' "
                "AND NOT EXISTS (SELECT 1 FROM items i WHERE i.batch_id = batches.id "
                "AND i.status IN ('queued', 'sending', 'prompted', 'action'))", (self._now_text(),))

    def retry_batch(self, batch_id: int) -> int:
        """Re-queues failed/expired numbers with a fresh reference. Paid numbers are never touched."""
        rows = self.db.execute(
            "SELECT id, line, attempt, reference FROM items WHERE batch_id = ? AND status IN (?, ?)",
            (batch_id, *RETRYABLE)).fetchall()
        now = self._now_text()
        with self.db:
            for r in rows:
                attempt = r["attempt"] + 1
                reference = new_reference(batch_id, r["line"], attempt)
                self.db.execute(
                    "UPDATE items SET status = 'queued', attempt = ?, prev_reference = ?, reference = ?, "
                    "prev_provider = provider, provider = NULL, hint = NULL, "
                    "message = 'Retry queued', sent_at = NULL, next_check_at = NULL, auth_url = NULL, "
                    "updated_at = ? "
                    "WHERE id = ?", (attempt, r["reference"], reference, now, r["id"]))
                self.db.execute("INSERT INTO refs(reference, item_id) VALUES (?,?)", (reference, r["id"]))
            if rows:
                self.db.execute("UPDATE batches SET status = 'running', finished_at = NULL "
                                "WHERE id = ? AND status != 'cancelled'", (batch_id,))
        return len(rows)

    # items -------------------------------------------------------------------------------
    def item(self, item_id: int) -> sqlite3.Row | None:
        return self.db.execute("SELECT * FROM items WHERE id = ?", (item_id,)).fetchone()

    def item_by_reference(self, reference: str) -> sqlite3.Row | None:
        return self.db.execute(
            "SELECT i.* FROM refs r JOIN items i ON i.id = r.item_id WHERE r.reference = ?",
            (reference,)).fetchone()

    def items(self, batch_id: int, status: str | None, query: str | None,
              page: int, per_page: int = 100) -> tuple[list[sqlite3.Row], int]:
        where, params = ["batch_id = ?"], [batch_id]
        if status == "open":
            where.append("status IN ('sending', 'prompted', 'action')")
        elif status == "problem":
            where.append("status IN ('failed', 'expired')")
        elif status:
            where.append("status = ?")
            params.append(status)
        if query:
            where.append("(phone LIKE ? OR name LIKE ? OR reference LIKE ?)")
            like = f"%{query.strip()}%"
            params += [like, like, like]
        clause = " AND ".join(where)
        total = self.db.execute(f"SELECT COUNT(*) FROM items WHERE {clause}", params).fetchone()[0]
        rows = self.db.execute(
            f"SELECT * FROM items WHERE {clause} ORDER BY id LIMIT ? OFFSET ?",
            (*params, per_page, max(page - 1, 0) * per_page)).fetchall()
        return rows, total

    def all_items(self, batch_id: int) -> list[sqlite3.Row]:
        return self.db.execute("SELECT * FROM items WHERE batch_id = ? ORDER BY id", (batch_id,)).fetchall()

    def open_count(self) -> int:
        return self.db.execute(
            "SELECT COUNT(*) FROM items WHERE status IN ('sending', 'prompted')").fetchone()[0]

    def next_queued(self) -> sqlite3.Row | None:
        """Next number to charge, skipping any number that already has an open prompt anywhere."""
        return self.db.execute(
            "SELECT i.* FROM items i JOIN batches b ON b.id = i.batch_id "
            "WHERE b.status = 'running' AND i.status = 'queued' "
            "AND NOT EXISTS (SELECT 1 FROM items o WHERE o.phone = i.phone "
            "                AND o.status IN ('sending', 'prompted', 'action')) "
            "ORDER BY i.batch_id, i.id LIMIT 1").fetchone()

    def items_in(self, status: str) -> list[sqlite3.Row]:
        return self.db.execute("SELECT * FROM items WHERE status = ?", (status,)).fetchall()

    def due_checks(self, now: float, limit: int) -> list[sqlite3.Row]:
        return self.db.execute(
            "SELECT * FROM items WHERE status IN ('prompted', 'action') AND next_check_at <= ? "
            "ORDER BY next_check_at LIMIT ?", (now, limit)).fetchall()

    def _update(self, item_id: int, **fields) -> None:
        fields["updated_at"] = self._now_text()
        cols = ", ".join(f"{k} = ?" for k in fields)
        with self.db:
            self.db.execute(f"UPDATE items SET {cols} WHERE id = ?", (*fields.values(), item_id))

    def mark_sending(self, item_id: int, now: float, provider: str = "paystack") -> None:
        self._update(item_id, status="sending", sent_at=now, message=None, provider=provider, hint=None)

    def set_hint(self, item_id: int, hint: str, next_check_at: float) -> None:
        """Records unverified callback news and asks the queue to check the item right away."""
        with self.db:
            self.db.execute("UPDATE items SET hint = ?, next_check_at = ? WHERE id = ? AND status IN ('prompted', 'sending')",
                            (hint, next_check_at, item_id))

    def mark_prompted(self, item_id: int, message: str, next_check_at: float) -> None:
        self._update(item_id, status="prompted", message=message, next_check_at=next_check_at)

    def mark_action(self, item_id: int, auth_url: str | None, message: str, next_check_at: float) -> None:
        fields = {"status": "action", "message": message, "next_check_at": next_check_at}
        if auth_url:
            fields["auth_url"] = auth_url
        self._update(item_id, **fields)

    def requeue(self, item_id: int, message: str) -> None:
        self._update(item_id, status="queued", message=message, sent_at=None, next_check_at=None)

    def finish(self, item_id: int, status: str, message: str) -> None:
        self._update(item_id, status=status, message=message, done_at=time.time())

    def mark_paid(self, item_id: int, reference: str, message: str) -> str:
        """Records a payment. Returns 'paid', 'already' (same reference again) or 'double'."""
        item = self.item(item_id)
        if item["status"] == "paid":
            if item["paid_reference"] == reference:
                return "already"
            self._update(item_id, message=(f"⚠ Paid twice ({item['paid_reference']} and {reference}). "
                                           "Refund one in your Paystack dashboard."))
            return "double"
        self._update(item_id, status="paid", paid_reference=reference, message=message,
                     done_at=time.time())
        return "paid"

    # saved cards -------------------------------------------------------------------------
    def save_card(self, phone: str, email: str, name: str, auth: dict, source: str,
                  consent_text: str | None, consented_at: str | None) -> int:
        """Stores a reusable card for a number. A number has one active card; a new one replaces it."""
        now = self._now_text()
        signature = auth.get("signature")
        with self.db:
            same = None
            if signature:
                same = self.db.execute(
                    "SELECT id FROM cards WHERE phone = ? AND signature = ? AND active = 1",
                    (phone, signature)).fetchone()
            if same:   # same physical card saved again: refresh its details
                self.db.execute(
                    "UPDATE cards SET email = ?, name = COALESCE(NULLIF(?, ''), name), "
                    "authorization_code = ?, exp_month = ?, exp_year = ?, consent_text = COALESCE(?, consent_text), "
                    "consented_at = COALESCE(?, consented_at), updated_at = ? WHERE id = ?",
                    (email, name, auth["authorization_code"], auth.get("exp_month"), auth.get("exp_year"),
                     consent_text, consented_at, now, same["id"]))
                return same["id"]
            self.db.execute("UPDATE cards SET active = 0, updated_at = ? WHERE phone = ? AND active = 1",
                            (now, phone))
            cur = self.db.execute(
                "INSERT INTO cards(phone, email, name, authorization_code, signature, card_type, last4, "
                "bank, exp_month, exp_year, source, consent_text, consented_at, created_at, updated_at) "
                "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (phone, email, name, auth["authorization_code"], signature,
                 (auth.get("card_type") or "").strip() or None, auth.get("last4"), auth.get("bank"),
                 auth.get("exp_month"), auth.get("exp_year"), source, consent_text, consented_at, now, now))
            return cur.lastrowid

    def card(self, card_id: int) -> sqlite3.Row | None:
        return self.db.execute("SELECT * FROM cards WHERE id = ?", (card_id,)).fetchone()

    def active_card(self, phone: str) -> sqlite3.Row | None:
        return self.db.execute("SELECT * FROM cards WHERE phone = ? AND active = 1 "
                               "ORDER BY id DESC LIMIT 1", (phone,)).fetchone()

    def active_cards_for(self, phones: list[str]) -> dict:
        found = {}
        for start in range(0, len(phones), 500):
            chunk = phones[start:start + 500]
            for r in self.db.execute(
                    f"SELECT * FROM cards WHERE active = 1 AND phone IN ({','.join('?' * len(chunk))}) "
                    f"ORDER BY id", chunk):
                found[r["phone"]] = r
        return found

    def card_for_item(self, item) -> sqlite3.Row | None:
        """The card planned for this item, or the number's current card if it was replaced."""
        card = self.card(item["card_id"]) if item["card_id"] else None
        if card and card["active"]:
            return card
        return self.active_card(item["phone"])

    def cards(self, query: str | None, page: int, per_page: int = 100) -> tuple[list, int]:
        where, params = "active = 1", []
        if query:
            where += " AND (phone LIKE ? OR name LIKE ? OR email LIKE ? OR last4 LIKE ?)"
            like = f"%{query.strip()}%"
            params = [like] * 4
        total = self.db.execute(f"SELECT COUNT(*) FROM cards WHERE {where}", params).fetchone()[0]
        rows = self.db.execute(f"SELECT * FROM cards WHERE {where} ORDER BY id DESC LIMIT ? OFFSET ?",
                               (*params, per_page, max(page - 1, 0) * per_page)).fetchall()
        return rows, total

    def remove_card(self, card_id: int) -> bool:
        with self.db:
            cur = self.db.execute("UPDATE cards SET active = 0, updated_at = ? WHERE id = ? AND active = 1",
                                  (self._now_text(), card_id))
        return cur.rowcount > 0

    # MoMo auto-debit approvals -----------------------------------------------------------
    def create_mandate(self, phone: str, network: str, name: str, reference: str, consent_text: str,
                       ip: str) -> int:
        now = self._now_text()
        with self.db:
            cur = self.db.execute(
                "INSERT INTO mandates(phone, network, name, status, reference, consent_text, ip, created_at, "
                "created_ts, updated_at) VALUES (?,?,?,'pending',?,?,?,?,?,?)",
                (phone, network, name, reference, consent_text, ip, now, time.time(), now))
        return cur.lastrowid

    def mandate(self, mandate_id: int) -> sqlite3.Row | None:
        return self.db.execute("SELECT * FROM mandates WHERE id = ?", (mandate_id,)).fetchone()

    def mandate_by_reference(self, reference: str) -> sqlite3.Row | None:
        return self.db.execute("SELECT * FROM mandates WHERE reference = ?", (reference,)).fetchone()

    def update_mandate(self, mandate_id: int, **fields) -> None:
        fields["updated_at"] = self._now_text()
        if fields.get("status") == "approved":
            fields.setdefault("approved_at", fields["updated_at"])
        cols = ", ".join(f"{k} = ?" for k in fields)
        with self.db:
            if fields.get("status") == "approved":   # one approved mandate per number: the newest wins
                row = self.mandate(mandate_id)
                self.db.execute("UPDATE mandates SET status = 'cancelled', message = 'Replaced by a newer approval', "
                                "updated_at = ? WHERE phone = ? AND status = 'approved' AND id != ?",
                                (fields["updated_at"], row["phone"], mandate_id))
            self.db.execute(f"UPDATE mandates SET {cols} WHERE id = ?", (*fields.values(), mandate_id))

    def approved_mandate(self, phone: str) -> sqlite3.Row | None:
        return self.db.execute("SELECT * FROM mandates WHERE phone = ? AND status = 'approved' "
                               "ORDER BY id DESC LIMIT 1", (phone,)).fetchone()

    def approved_mandates_for(self, phones: list[str]) -> dict:
        found = {}
        for start in range(0, len(phones), 500):
            chunk = phones[start:start + 500]
            for r in self.db.execute(
                    f"SELECT * FROM mandates WHERE status = 'approved' AND phone IN ({','.join('?' * len(chunk))}) "
                    f"ORDER BY id", chunk):
                found[r["phone"]] = r
        return found

    def mandates(self, query: str | None, page: int, per_page: int = 100) -> tuple[list, int]:
        where, params = "status IN ('approved', 'pending')", []
        if query:
            where += " AND (phone LIKE ? OR name LIKE ?)"
            like = f"%{query.strip()}%"
            params = [like, like]
        total = self.db.execute(f"SELECT COUNT(*) FROM mandates WHERE {where}", params).fetchone()[0]
        rows = self.db.execute(f"SELECT * FROM mandates WHERE {where} ORDER BY id DESC LIMIT ? OFFSET ?",
                               (*params, per_page, max(page - 1, 0) * per_page)).fetchall()
        return rows, total

    def pending_mandates(self, older_than_ts: float, limit: int = 20) -> list:
        return self.db.execute("SELECT * FROM mandates WHERE status = 'pending' AND created_ts <= ? "
                               "ORDER BY id LIMIT ?", (older_than_ts, limit)).fetchall()

    def recent_mandate_attempts(self, phone: str | None, ip: str | None, since_ts: float) -> int:
        clause, params = [], []
        if phone:
            clause.append("phone = ?"); params.append(phone)
        if ip:
            clause.append("ip = ?"); params.append(ip)
        return self.db.execute(f"SELECT COUNT(*) FROM mandates WHERE created_ts >= ? AND ({' OR '.join(clause)})",
                               (since_ts, *params)).fetchone()[0]

    # settings ----------------------------------------------------------------------------
    def settings(self, defaults: dict) -> dict:
        raw = self.get_meta("settings")
        saved = {}
        if raw:
            try:
                saved = json.loads(raw)
            except ValueError:
                saved = {}
        return {**defaults, **{k: v for k, v in saved.items() if k in defaults}}

    def save_settings(self, values: dict) -> None:
        self.set_meta("settings", json.dumps(values))

    # card sign-ups -----------------------------------------------------------------------
    def create_signup(self, reference: str, phone: str, email: str, name: str, consent_text: str) -> None:
        now = self._now_text()
        with self.db:
            self.db.execute(
                "INSERT INTO card_signups(reference, phone, email, name, consent_text, status, created_at, "
                "updated_at) VALUES (?,?,?,?,?,'started',?,?)", (reference, phone, email, name, consent_text, now, now))

    def signup(self, reference: str) -> sqlite3.Row | None:
        return self.db.execute("SELECT * FROM card_signups WHERE reference = ?", (reference,)).fetchone()

    def update_signup(self, reference: str, status: str, message: str | None = None,
                      refunded: bool | None = None) -> None:
        with self.db:
            self.db.execute(
                "UPDATE card_signups SET status = ?, message = COALESCE(?, message), "
                "refunded = COALESCE(?, refunded), updated_at = ? WHERE reference = ?",
                (status, message, None if refunded is None else int(refunded), self._now_text(), reference))

    # meta --------------------------------------------------------------------------------
    def set_meta(self, key: str, value: str) -> None:
        with self.db:
            self.db.execute("INSERT INTO meta(key, value) VALUES (?, ?) "
                            "ON CONFLICT(key) DO UPDATE SET value = excluded.value", (key, value))

    def get_meta(self, key: str) -> str | None:
        row = self.db.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
        return row["value"] if row else None
