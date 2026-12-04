"""MongoDB storage for AutoDesk.

Everything lives in one database (DATABASE_NAME, "AutoDesk" unless you change it):

  batches       one document per collection run
  items         one document per customer in a batch (the charge and its history)
  cards         saved cards (Paystack authorizations)
  mandates      MoMo auto-debit approvals (Hubtel Direct Debit)
  card_signups  customers saving a card through the sign-up link
  meta          settings, the sign-up link's secret, last webhook time
  counters      the next number for batches, items, cards and mandates
  locks         which running copy of the app sends charges (see BulkStore.lead)

Because the database is outside Render, nothing is lost when Render redeploys or restarts the app.

Item statuses
  queued     waiting its turn
  sending    request going to the provider right now
  prompted   prompt is on the customer's phone; being tracked
  action     card charge waiting for the customer to pass their bank's check (a link)
  paid       money received
  failed     declined, insufficient funds, invalid number...
  expired    customer didn't approve in time
  skipped    not charged (already paid recently)
  cancelled  batch was cancelled before this number's turn
"""

import logging
import re
import secrets
import time
from collections import namedtuple
from datetime import datetime
from zoneinfo import ZoneInfo

from pymongo import ReturnDocument
from pymongo.errors import DuplicateKeyError

OPEN = ("sending", "prompted", "action")    # a number with one of these never gets another charge
UNFINISHED = ("queued",) + OPEN
RETRYABLE = ("failed", "expired")
FINAL = ("paid", "failed", "expired", "skipped", "cancelled")
CHARGE_BY_ALIASES = {"card_first": "saved_first", "card_only": "saved_only"}
AFTER = ReturnDocument.AFTER
log = logging.getLogger("bulk")

# How one customer in a new collection will be charged
Plan = namedtuple("Plan", "status method card_id mandate_id message")


class Row(dict):
    """A stored record. A field that isn't there reads as None, like an empty column."""

    def __missing__(self, key):
        return None


def _row(doc) -> Row | None:
    if doc is None:
        return None
    row = Row(doc)
    row["id"] = doc["_id"]
    return row


async def _rows(cursor) -> list[Row]:
    return [_row(d) for d in await cursor.to_list(None)]


def _search(fields: tuple, query: str) -> dict:
    """Case-insensitive 'contains' search over several fields (the text is matched literally)."""
    pattern = {"$regex": re.escape(query.strip()), "$options": "i"}
    return {"$or": [{f: pattern} for f in fields]}


def _chunks(values: list, size: int = 500):
    for start in range(0, len(values), size):
        yield values[start:start + size]


def new_reference(batch_id: int, line: int, attempt: int) -> str:
    """Letters and digits only, under 36 characters: accepted by both Paystack and Hubtel."""
    return f"BK{batch_id}L{line}A{attempt}X{secrets.token_hex(4)}"


class BulkStore:
    def __init__(self, db, tz: ZoneInfo):
        self.db = db
        self.tz = tz
        self._batches = db["batches"]
        self._items = db["items"]
        self._cards = db["cards"]
        self._mandates = db["mandates"]
        self._signups = db["card_signups"]
        self._meta = db["meta"]
        self._counters = db["counters"]
        self._locks = db["locks"]

    async def init(self) -> None:
        """Checks the connection and creates the indexes (safe to run on every start)."""
        await self.db.command("ping")
        await self._items.create_index([("batch_id", 1), ("phone", 1)], unique=True)  # once per batch
        await self._items.create_index([("status", 1), ("batch_id", 1), ("_id", 1)])
        await self._items.create_index([("phone", 1), ("status", 1)])
        await self._items.create_index([("status", 1), ("next_check_at", 1)])
        await self._items.create_index([("status", 1), ("done_at", 1)])
        await self._items.create_index("refs")             # every reference ever sent, for webhooks
        await self._cards.create_index([("phone", 1), ("active", 1)])
        await self._mandates.create_index([("phone", 1), ("status", 1)])
        await self._mandates.create_index("reference", unique=True)
        await self._mandates.create_index("created_ts")

    def _now_text(self) -> str:
        return datetime.now(self.tz).isoformat(timespec="seconds")

    async def _next_ids(self, name: str, count: int = 1) -> int:
        """Reserves `count` new numbers for `name` and returns the first."""
        doc = await self._counters.find_one_and_update(
            {"_id": name}, {"$inc": {"seq": count}}, upsert=True, return_document=AFTER)
        return doc["seq"] - count + 1

    # which copy of the app sends charges --------------------------------------------------
    async def lead(self, name: str, owner: str, ttl_s: float) -> bool:
        """Takes or renews a short lease. During a deploy Render runs the old and new app side by
        side for a moment; only the lease holder sends charges, so nobody is charged twice."""
        now = time.time()
        try:
            await self._locks.find_one_and_update(
                {"_id": name, "$or": [{"owner": owner}, {"until": {"$lt": now}}]},
                {"$set": {"owner": owner, "until": now + ttl_s}}, upsert=True, return_document=AFTER)
            return True
        except DuplicateKeyError:
            return False                 # someone else holds it and it hasn't run out

    async def release(self, name: str, owner: str) -> None:
        await self._locks.delete_one({"_id": name, "owner": owner})

    # batches -----------------------------------------------------------------------------
    async def recently_paid(self, phones: list[str], hours: float) -> dict:
        """phone -> batch id, for numbers paid within the last `hours` (any batch)."""
        if hours <= 0 or not phones:
            return {}
        since = time.time() - hours * 3600
        found = {}
        for chunk in _chunks(phones):
            cursor = self._items.find({"status": "paid", "done_at": {"$gte": since}, "phone": {"$in": chunk}},
                                      {"phone": 1, "batch_id": 1})
            found.update({d["phone"]: d["batch_id"] for d in await cursor.to_list(None)})
        return found

    async def plan(self, rows: list, skip_paid_hours: float, charge_by: str, use_mandates: bool = False) -> list:
        """How each row will be charged. charge_by: momo | saved_first | saved_only.
        Saved payments are a card (Paystack) first, then a MoMo auto-debit approval (Hubtel)."""
        charge_by = CHARGE_BY_ALIASES.get(charge_by, charge_by)
        phones = [r.phone for r in rows]
        recent = await self.recently_paid(phones, skip_paid_hours)
        cards = await self.active_cards_for(phones) if charge_by != "momo" else {}
        mandates = await self.approved_mandates_for(phones) if charge_by != "momo" and use_mandates else {}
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

    async def create_batch(self, name: str, rows: list, skip_paid_hours: float, start: bool,
                           charge_by: str = "momo", use_mandates: bool = False) -> int:
        plan = await self.plan(rows, skip_paid_hours, charge_by, use_mandates)
        now = self._now_text()
        batch_id = await self._next_ids("batches")
        # The batch stays 'creating' (never charged, not listed) until every customer is saved.
        await self._batches.insert_one({"_id": batch_id, "name": name, "status": "creating",
                                        "created_at": now, "finished_at": None})
        first = await self._next_ids("items", len(rows)) if rows else 0
        docs = []
        for offset, (r, pl) in enumerate(zip(rows, plan)):
            reference = new_reference(batch_id, r.line, 1)
            docs.append({
                "_id": first + offset, "batch_id": batch_id, "line": r.line, "phone": r.phone,
                "network": r.network, "amount_pesewas": r.amount_pesewas, "email": r.email, "name": r.name,
                "status": pl.status, "reference": reference, "refs": [reference], "prev_reference": None,
                "paid_reference": None, "attempt": 1, "message": pl.message, "sent_at": None,
                "next_check_at": None, "done_at": None, "updated_at": now, "method": pl.method,
                "card_id": pl.card_id, "auth_url": None, "mandate_id": pl.mandate_id, "provider": None,
                "prev_provider": None, "hint": None, "late_checks": 0,
            })
        for chunk in _chunks(docs, 1000):
            await self._items.insert_many(chunk)
        await self._batches.update_one({"_id": batch_id}, {"$set": {"status": "running" if start else "paused"}})
        return batch_id

    async def set_batch_status(self, batch_id: int, status: str) -> bool:
        now = self._now_text()
        fields = {"status": status}
        if status in ("done", "cancelled"):
            fields["finished_at"] = now
        result = await self._batches.update_one(
            {"_id": batch_id, "status": {"$nin": ["cancelled", "creating"]}}, {"$set": fields})
        if status == "cancelled":
            await self._items.update_many({"batch_id": batch_id, "status": "queued"},
                                          {"$set": {"status": "cancelled", "message": "Batch cancelled",
                                                    "updated_at": now}})
        return result.matched_count > 0

    async def batch(self, batch_id: int) -> Row | None:
        return _row(await self._batches.find_one({"_id": batch_id, "status": {"$ne": "creating"}}))

    async def batch_summaries(self, batch_id: int | None = None) -> list[dict]:
        where = {"_id": batch_id} if batch_id else {"status": {"$ne": "creating"}}
        batches = await self._batches.find(where).sort("_id", -1).limit(100).to_list(None)
        ids = [b["_id"] for b in batches]
        counts: dict = {i: {} for i in ids}
        if ids:
            cursor = await self._items.aggregate([
                {"$match": {"batch_id": {"$in": ids}}},
                {"$group": {"_id": {"batch": "$batch_id", "status": "$status"},
                            "n": {"$sum": 1}, "amount": {"$sum": "$amount_pesewas"}}},
            ])
            for g in await cursor.to_list(None):
                counts[g["_id"]["batch"]][g["_id"]["status"]] = (g["n"], g["amount"] or 0)
        out = []
        for b in batches:
            c = counts[b["_id"]]
            out.append({
                "id": b["_id"], "name": b["name"], "status": b["status"],
                "created_at": b["created_at"], "finished_at": b.get("finished_at"),
                "total": sum(n for n, _ in c.values()),
                "total_pesewas": sum(a for _, a in c.values()),
                "counts": {s: n for s, (n, _) in c.items()},
                "paid_pesewas": c.get("paid", (0, 0))[1],
                "done": sum(n for s, (n, _) in c.items() if s in FINAL),
            })
        return out

    async def close_finished_batches(self) -> None:
        running = await self._batches.find({"status": "running"}, {"_id": 1}).to_list(None)
        for b in running:
            busy = await self._items.find_one({"batch_id": b["_id"], "status": {"$in": list(UNFINISHED)}},
                                              {"_id": 1})
            if busy is None:
                await self._batches.update_one({"_id": b["_id"], "status": "running"},
                                               {"$set": {"status": "done", "finished_at": self._now_text()}})

    async def retry_batch(self, batch_id: int) -> int:
        """Re-queues failed/expired numbers with a fresh reference. Paid numbers are never touched."""
        rows = await self._items.find({"batch_id": batch_id, "status": {"$in": list(RETRYABLE)}}).to_list(None)
        now = self._now_text()
        count = 0
        for r in rows:
            attempt = r["attempt"] + 1
            reference = new_reference(batch_id, r["line"], attempt)
            result = await self._items.update_one(
                {"_id": r["_id"], "status": {"$in": list(RETRYABLE)}},
                {"$set": {"status": "queued", "attempt": attempt, "prev_reference": r["reference"],
                          "reference": reference, "prev_provider": r.get("provider"), "provider": None,
                          "hint": None, "message": "Retry queued", "sent_at": None, "next_check_at": None,
                          "auth_url": None, "done_at": None, "late_checks": 0, "updated_at": now},
                 "$push": {"refs": reference}})
            count += result.modified_count
        if count:
            await self._batches.update_one({"_id": batch_id, "status": {"$nin": ["cancelled", "creating"]}},
                                           {"$set": {"status": "running", "finished_at": None}})
        return count

    # items -------------------------------------------------------------------------------
    async def item(self, item_id: int) -> Row | None:
        return _row(await self._items.find_one({"_id": item_id}))

    async def item_by_reference(self, reference: str) -> Row | None:
        if not reference:
            return None
        return _row(await self._items.find_one({"refs": reference}))

    async def items(self, batch_id: int, status: str | None, query: str | None,
                    page: int, per_page: int = 100) -> tuple[list[Row], int]:
        where: dict = {"batch_id": batch_id}
        if status == "open":
            where["status"] = {"$in": list(OPEN)}
        elif status == "problem":
            where["status"] = {"$in": list(RETRYABLE)}
        elif status:
            where["status"] = status
        if query and query.strip():
            where.update(_search(("phone", "name", "reference"), query))
        total = await self._items.count_documents(where)
        cursor = self._items.find(where).sort("_id", 1).skip(max(page - 1, 0) * per_page).limit(per_page)
        return await _rows(cursor), total

    async def all_items(self, batch_id: int) -> list[Row]:
        return await _rows(self._items.find({"batch_id": batch_id}).sort("_id", 1))

    async def open_count(self) -> int:
        return await self._items.count_documents({"status": {"$in": ["sending", "prompted"]}})

    async def next_queued(self) -> Row | None:
        """Next number to charge, skipping any number that already has an open charge anywhere."""
        running = [b["_id"] for b in await self._batches.find({"status": "running"}, {"_id": 1}).to_list(None)]
        if not running:
            return None
        busy = await self._items.distinct("phone", {"status": {"$in": list(OPEN)}})
        return _row(await self._items.find_one(
            {"batch_id": {"$in": running}, "status": "queued", "phone": {"$nin": busy}},
            sort=[("batch_id", 1), ("_id", 1)]))

    async def items_in(self, status: str) -> list[Row]:
        return await _rows(self._items.find({"status": status}))

    async def due_checks(self, now: float, limit: int) -> list[Row]:
        return await _rows(self._items.find({"status": {"$in": ["prompted", "action"]},
                                             "next_check_at": {"$lte": now}}).sort("next_check_at", 1).limit(limit))

    async def _update(self, item_id: int, **fields) -> Row | None:
        fields["updated_at"] = self._now_text()
        return _row(await self._items.find_one_and_update({"_id": item_id}, {"$set": fields}, return_document=AFTER))

    async def mark_sending(self, item_id: int, now: float, provider: str = "paystack") -> bool:
        """Claims a queued item for sending. False if it isn't queued any more (then don't send)."""
        row = _row(await self._items.find_one_and_update(
            {"_id": item_id, "status": "queued"},
            {"$set": {"status": "sending", "sent_at": now, "message": None, "provider": provider, "hint": None,
                      "updated_at": self._now_text()}}, return_document=AFTER))
        if row is None:
            log.warning("item %s not sent: it is no longer waiting in the queue", item_id)
            return False
        log.info("charge %s sent via %s (%s, %s)", row["reference"], provider, row["method"], row["network"])
        return True

    async def late_due(self, now: float, after: tuple, limit: int) -> list[Row]:
        return await _rows(self._items.find({
            "status": "expired", "sent_at": {"$ne": None},
            "$or": [{"late_checks": 0, "done_at": {"$lte": now - after[0]}},
                    {"late_checks": 1, "done_at": {"$lte": now - after[1]}}],
        }).sort("done_at", 1).limit(limit))

    async def bump_late_check(self, item_id: int) -> None:
        await self._items.update_one({"_id": item_id}, {"$inc": {"late_checks": 1}})

    async def set_hint(self, item_id: int, hint: str, next_check_at: float) -> None:
        """Records unverified callback news and asks the queue to check the item right away."""
        await self._items.update_one({"_id": item_id, "status": {"$in": ["prompted", "sending"]}},
                                     {"$set": {"hint": hint, "next_check_at": next_check_at}})

    async def mark_prompted(self, item_id: int, message: str, next_check_at: float) -> None:
        await self._update(item_id, status="prompted", message=message, next_check_at=next_check_at)

    async def mark_action(self, item_id: int, auth_url: str | None, message: str, next_check_at: float) -> None:
        fields = {"status": "action", "message": message, "next_check_at": next_check_at}
        if auth_url:
            fields["auth_url"] = auth_url
        await self._update(item_id, **fields)

    async def requeue(self, item_id: int, message: str) -> None:
        await self._update(item_id, status="queued", message=message, sent_at=None, next_check_at=None)

    async def finish(self, item_id: int, status: str, message: str) -> None:
        row = await self._update(item_id, status=status, message=message, done_at=time.time())
        if row:
            log.info("charge %s %s via %s: %s", row["reference"], status, row["provider"] or "-", message)

    async def mark_paid(self, item_id: int, reference: str, message: str) -> str:
        """Records a payment. Returns 'paid', 'already' (same reference again) or 'double'."""
        row = _row(await self._items.find_one_and_update(
            {"_id": item_id, "status": {"$ne": "paid"}},
            {"$set": {"status": "paid", "paid_reference": reference, "message": message, "done_at": time.time(),
                      "updated_at": self._now_text()}}, return_document=AFTER))
        if row:
            log.info("charge %s paid via %s: %s", reference, row["provider"] or "-", message)
            return "paid"
        item = await self.item(item_id)
        if item is None:
            return "not ours"
        if item["paid_reference"] == reference:
            return "already"
        await self._update(item_id, message=(f"⚠ Paid twice ({item['paid_reference']} and {reference}). "
                                             "Refund one in your Paystack dashboard."))
        return "double"

    # saved cards -------------------------------------------------------------------------
    async def save_card(self, phone: str, email: str, name: str, auth: dict, source: str,
                        consent_text: str | None, consented_at: str | None) -> int:
        """Stores a reusable card for a number. A number has one active card; a new one replaces it."""
        now = self._now_text()
        signature = auth.get("signature")
        same = None
        if signature:
            same = await self._cards.find_one({"phone": phone, "signature": signature, "active": 1})
        if same:   # same physical card saved again: refresh its details
            fields = {"email": email, "authorization_code": auth["authorization_code"],
                      "exp_month": auth.get("exp_month"), "exp_year": auth.get("exp_year"), "updated_at": now}
            if name:
                fields["name"] = name
            if consent_text is not None:
                fields["consent_text"] = consent_text
            if consented_at is not None:
                fields["consented_at"] = consented_at
            await self._cards.update_one({"_id": same["_id"]}, {"$set": fields})
            return same["_id"]
        await self._cards.update_many({"phone": phone, "active": 1}, {"$set": {"active": 0, "updated_at": now}})
        card_id = await self._next_ids("cards")
        await self._cards.insert_one({
            "_id": card_id, "phone": phone, "email": email, "name": name,
            "authorization_code": auth["authorization_code"], "signature": signature,
            "card_type": (auth.get("card_type") or "").strip() or None, "last4": auth.get("last4"),
            "bank": auth.get("bank"), "exp_month": auth.get("exp_month"), "exp_year": auth.get("exp_year"),
            "source": source, "consent_text": consent_text, "consented_at": consented_at, "active": 1,
            "created_at": now, "updated_at": now})
        return card_id

    async def card(self, card_id: int) -> Row | None:
        return _row(await self._cards.find_one({"_id": card_id}))

    async def active_card(self, phone: str) -> Row | None:
        return _row(await self._cards.find_one({"phone": phone, "active": 1}, sort=[("_id", -1)]))

    async def active_cards_for(self, phones: list[str]) -> dict:
        found = {}
        for chunk in _chunks(phones):
            for r in await _rows(self._cards.find({"active": 1, "phone": {"$in": chunk}}).sort("_id", 1)):
                found[r["phone"]] = r
        return found

    async def card_for_item(self, item) -> Row | None:
        """The card planned for this item, or the number's current card if it was replaced."""
        card = await self.card(item["card_id"]) if item["card_id"] else None
        if card and card["active"]:
            return card
        return await self.active_card(item["phone"])

    async def cards(self, query: str | None, page: int, per_page: int = 100) -> tuple[list, int]:
        where: dict = {"active": 1}
        if query and query.strip():
            where.update(_search(("phone", "name", "email", "last4"), query))
        total = await self._cards.count_documents(where)
        cursor = self._cards.find(where).sort("_id", -1).skip(max(page - 1, 0) * per_page).limit(per_page)
        return await _rows(cursor), total

    async def remove_card(self, card_id: int) -> bool:
        result = await self._cards.update_one({"_id": card_id, "active": 1},
                                              {"$set": {"active": 0, "updated_at": self._now_text()}})
        return result.modified_count > 0

    # MoMo auto-debit approvals -----------------------------------------------------------
    async def create_mandate(self, phone: str, network: str, name: str, reference: str, consent_text: str,
                             ip: str) -> int:
        now = self._now_text()
        mandate_id = await self._next_ids("mandates")
        await self._mandates.insert_one({
            "_id": mandate_id, "phone": phone, "network": network, "name": name, "provider": "hubtel",
            "status": "pending", "reference": reference, "preapproval_id": None, "verification_type": None,
            "otp_prefix": None, "message": None, "consent_text": consent_text, "ip": ip, "created_at": now,
            "created_ts": time.time(), "updated_at": now, "approved_at": None})
        return mandate_id

    async def mandate(self, mandate_id: int) -> Row | None:
        return _row(await self._mandates.find_one({"_id": mandate_id}))

    async def mandate_by_reference(self, reference: str) -> Row | None:
        if not reference:
            return None
        return _row(await self._mandates.find_one({"reference": reference}))

    async def update_mandate(self, mandate_id: int, **fields) -> None:
        fields["updated_at"] = self._now_text()
        if fields.get("status") == "approved":
            fields.setdefault("approved_at", fields["updated_at"])
            row = await self.mandate(mandate_id)
            if row:   # one approved mandate per number: the newest wins
                await self._mandates.update_many(
                    {"phone": row["phone"], "status": "approved", "_id": {"$ne": mandate_id}},
                    {"$set": {"status": "cancelled", "message": "Replaced by a newer approval",
                              "updated_at": fields["updated_at"]}})
        await self._mandates.update_one({"_id": mandate_id}, {"$set": fields})

    async def approved_mandate(self, phone: str) -> Row | None:
        return _row(await self._mandates.find_one({"phone": phone, "status": "approved"}, sort=[("_id", -1)]))

    async def approved_mandates_for(self, phones: list[str]) -> dict:
        found = {}
        for chunk in _chunks(phones):
            for r in await _rows(self._mandates.find({"status": "approved", "phone": {"$in": chunk}}).sort("_id", 1)):
                found[r["phone"]] = r
        return found

    async def mandates(self, query: str | None, page: int, per_page: int = 100) -> tuple[list, int]:
        where: dict = {"status": {"$in": ["approved", "pending"]}}
        if query and query.strip():
            where.update(_search(("phone", "name"), query))
        total = await self._mandates.count_documents(where)
        cursor = self._mandates.find(where).sort("_id", -1).skip(max(page - 1, 0) * per_page).limit(per_page)
        return await _rows(cursor), total

    async def pending_mandates(self, older_than_ts: float, limit: int = 20) -> list[Row]:
        return await _rows(self._mandates.find({"status": "pending", "created_ts": {"$lte": older_than_ts}})
                           .sort("_id", 1).limit(limit))

    async def recent_mandate_attempts(self, phone: str | None, ip: str | None, since_ts: float) -> int:
        either = ([{"phone": phone}] if phone else []) + ([{"ip": ip}] if ip else [])
        if not either:
            return 0
        return await self._mandates.count_documents({"created_ts": {"$gte": since_ts}, "$or": either})

    # settings ----------------------------------------------------------------------------
    async def settings(self, defaults: dict) -> dict:
        saved = await self.get_meta("settings")
        saved = saved if isinstance(saved, dict) else {}
        return {**defaults, **{k: v for k, v in saved.items() if k in defaults}}

    async def save_settings(self, values: dict) -> None:
        await self.set_meta("settings", dict(values))

    # card sign-ups -----------------------------------------------------------------------
    async def create_signup(self, reference: str, phone: str, email: str, name: str, consent_text: str) -> None:
        now = self._now_text()
        await self._signups.insert_one({
            "_id": reference, "reference": reference, "phone": phone, "email": email, "name": name,
            "consent_text": consent_text, "status": "started", "message": None, "refunded": 0,
            "created_at": now, "updated_at": now})

    async def signup(self, reference: str) -> Row | None:
        return _row(await self._signups.find_one({"_id": reference}))

    async def update_signup(self, reference: str, status: str, message: str | None = None,
                            refunded: bool | None = None) -> None:
        fields = {"status": status, "updated_at": self._now_text()}
        if message is not None:
            fields["message"] = message
        if refunded is not None:
            fields["refunded"] = int(refunded)
        await self._signups.update_one({"_id": reference}, {"$set": fields})

    # meta --------------------------------------------------------------------------------
    async def set_meta(self, key: str, value) -> None:
        await self._meta.update_one({"_id": key}, {"$set": {"value": value}}, upsert=True)

    async def get_meta(self, key: str):
        doc = await self._meta.find_one({"_id": key})
        return doc.get("value") if doc else None

    async def meta_default(self, key: str, value):
        """Returns the stored value, storing `value` first if there is none yet (one winner)."""
        doc = await self._meta.find_one_and_update({"_id": key}, {"$setOnInsert": {"value": value}},
                                                   upsert=True, return_document=AFTER)
        return doc["value"]
