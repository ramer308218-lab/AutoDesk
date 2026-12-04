"""Offline tests for saved cards: sign-up link, import, card batches. Run: python -m pytest -q"""

import asyncio
import hashlib
import hmac
import json
import sqlite3
import sys
from pathlib import Path

from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from bulk_store import BulkStore  # noqa: E402
from card_signup import CardSignups, SignupError, parse_card_import  # noqa: E402
from parsing import parse_bulk_list  # noqa: E402
from test_bulk import AUTH, Clock, FakePaystack, make_config, statuses  # noqa: E402
from web import create_app  # noqa: E402
from bulk_queue import BulkQueue  # noqa: E402

import pytest  # noqa: E402

AUTH_OBJ = {"authorization_code": "AUTH_abc123", "signature": "SIG_1", "reusable": True,
            "card_type": "visa ", "last4": "4081", "bank": "TEST BANK", "exp_month": "12", "exp_year": "2030"}


def run(coro):
    return asyncio.run(coro)


class CardPaystack(FakePaystack):
    def __init__(self):
        super().__init__()
        self.inits, self.card_charges, self.refunds = [], [], []
        self.card_answer = {}            # authorization_code -> charge response dict

    async def initialize_transaction(self, **kw):
        self.inits.append(kw)
        return {"authorization_url": f"https://checkout.paystack.com/{kw['reference']}",
                "reference": kw["reference"], "access_code": "x"}

    async def charge_authorization(self, **kw):
        self.card_charges.append(kw)
        answer = dict(self.card_answer.get(kw["authorization_code"], {"status": "success",
                                                                       "gateway_response": "Approved"}))
        answer["reference"] = kw["reference"]
        return answer

    async def refund(self, reference):
        self.refunds.append(reference)
        return {"status": "pending"}

    async def verify(self, reference):
        answers = self.verify_answer.get(reference)
        if answers and isinstance(answers[0], dict):
            return answers[0]
        return await super().verify(reference)


def make(tmp_path, **cfg):
    cfg.setdefault("public_base_url", "https://pay.example.com")
    config = make_config(tmp_path, **cfg)
    store = BulkStore(config.db_path, config.tz)
    fake, clock = CardPaystack(), Clock()
    queue = BulkQueue(store, fake, config, clock=clock, idle_sleep=0.001)
    signups = CardSignups(store, fake, config)
    return config, store, fake, clock, queue, signups


async def drain(store, queue):
    while (item := store.next_queued()) is not None:
        await queue.send(item)


# --- sign-up ---------------------------------------------------------------------------

def test_signup_saves_card_once_and_refunds_once(tmp_path):
    config, store, fake, clock, queue, signups = make(tmp_path)

    async def go():
        url = await signups.start("Ama Mensah", "+233 24 123 4567", "ama@example.com", consent=True)
        ref = fake.inits[0]["reference"]
        assert url.endswith(ref)
        fake.verify_answer[ref] = [{"status": "success", "authorization": AUTH_OBJ}]
        first = await signups.complete(ref)
        second = await signups.complete(ref, {"status": "success", "authorization": AUTH_OBJ})   # webhook later
        return ref, first, second

    ref, first, second = run(go())
    init = fake.inits[0]
    assert init["channels"] == ["card"] and init["amount_pesewas"] == 10
    assert init["callback_url"] == "https://pay.example.com/card/callback"
    assert init["metadata"]["purpose"] == "save-card"
    assert first == (True, "Your card is saved.") and second[0] is True
    card = store.active_card("0241234567")
    assert card["authorization_code"] == "AUTH_abc123" and card["email"] == "ama@example.com"
    assert card["consent_text"].startswith("I authorise") and card["name"] == "Ama Mensah"
    assert fake.refunds == [ref]


def test_signup_rejections(tmp_path):
    config, store, fake, clock, queue, signups = make(tmp_path)

    async def go():
        with pytest.raises(SignupError, match="tick the box"):
            await signups.start("A", "0241234567", "a@b.co", consent=False)
        with pytest.raises(SignupError, match="email"):
            await signups.start("A", "0241234567", "not-an-email", consent=True)
        await signups.start("A", "0241234567", "a@b.co", consent=True)
        ref = fake.inits[0]["reference"]
        fake.verify_answer[ref] = [{"status": "success", "authorization": {**AUTH_OBJ, "reusable": False}}]
        result = await signups.complete(ref)
        missing = await signups.complete("card-doesnotexist")
        return ref, result, missing

    ref, result, missing = run(go())
    assert result[0] is False and "can't be used" in result[1]
    assert store.active_card("0241234567") is None and fake.refunds == [ref]
    assert missing == (False, "We couldn't find this card sign-up.")


def test_same_card_updates_new_card_replaces(tmp_path):
    config, store, *_ = make(tmp_path)
    a = store.save_card("0241234567", "a@x.com", "A", AUTH_OBJ, "signup", "c", "t")
    b = store.save_card("0241234567", "a@x.com", "", {**AUTH_OBJ, "authorization_code": "AUTH_new"}, "signup", None, None)
    assert a == b and store.active_card("0241234567")["authorization_code"] == "AUTH_new"
    c = store.save_card("0241234567", "a@x.com", "A", {**AUTH_OBJ, "signature": "SIG_2", "last4": "1111"},
                        "signup", "c", "t")
    assert c != a and store.active_card("0241234567")["last4"] == "1111"
    assert store.cards(None, 1)[1] == 1


def test_parse_card_import():
    rows, errors = parse_card_import(
        "phone,email,code,name\n"
        "0241234567, ama@x.com, AUTH_aaa, Ama Mensah\n"
        "AUTH_bbb; kofi@x.com; 233201234567\n"
        "0261234567, AUTH_ccc\n")
    assert [(r["phone"], r["code"]) for r in rows] == [("0241234567", "AUTH_aaa"), ("0201234567", "AUTH_bbb")]
    assert rows[0]["name"] == "Ama Mensah"
    assert errors == [{"line": 4, "text": "0261234567, AUTH_ccc", "reason": "Missing email"}]


# --- card batches ------------------------------------------------------------------------

def test_card_first_batch_charges_cards_and_prompts_the_rest(tmp_path):
    config, store, fake, clock, queue, signups = make(tmp_path)
    store.save_card("0241234567", "ama@x.com", "Ama", AUTH_OBJ, "signup", "c", "t")
    rows = parse_bulk_list("0241234567, 40\n0201234567\n0261234567", 3000, 50000).rows

    plan = [p[:2] for p in store.plan(rows, 24, "card_only")]
    assert plan == [("queued", "card"), ("skipped", "momo"), ("skipped", "momo")]

    bid = store.create_batch("mixed", rows, 24, True, "card_first")
    run(drain(store, queue))
    items = {r["phone"]: r for r in store.all_items(bid)}
    assert items["0241234567"]["status"] == "paid" and items["0241234567"]["method"] == "card"
    charge = fake.card_charges[0]
    assert charge["email"] == "ama@x.com" and charge["authorization_code"] == "AUTH_abc123"
    assert charge["amount_pesewas"] == 4000 and charge["metadata"]["method"] == "card"
    assert [c["phone"] for c in fake.charges] == ["0201234567", "0261234567"]     # MoMo prompts
    assert items["0201234567"]["status"] == "prompted"


def test_bank_check_link_then_paid_or_expired(tmp_path):
    config, store, fake, clock, queue, signups = make(tmp_path)
    store.save_card("0241234567", "ama@x.com", "Ama", AUTH_OBJ, "signup", "c", "t")
    store.save_card("0201234567", "kofi@x.com", "Kofi", {**AUTH_OBJ, "authorization_code": "AUTH_k", "signature": "S2"},
                    "signup", "c", "t")
    paused = {"status": "send_otp", "paused": True, "authorization_url": "https://checkout.paystack.com/abc"}
    fake.card_answer = {"AUTH_abc123": paused, "AUTH_k": paused}
    rows = parse_bulk_list("0241234567\n0201234567", 3000, 50000).rows
    bid = store.create_batch("cards", rows, 0, True, "card_only")

    async def go():
        await drain(store, queue)
        items = store.all_items(bid)
        assert {i["status"] for i in items} == {"action"}
        assert items[0]["auth_url"] == "https://checkout.paystack.com/abc"
        # while a bank check is open, the same number is not charged again from another batch
        store.create_batch("again", rows[:1], 0, True, "card_only")
        assert store.next_queued() is None
        # 5 minutes later: first customer completed the check, second hasn't
        fake.verify_answer[items[0]["reference"]] = ["success"]
        fake.verify_answer[items[1]["reference"]] = ["ongoing"]
        clock.t += 301
        for it in store.due_checks(clock(), 10):
            await queue.check(it)
        assert statuses(store, bid) == {"0241234567": "paid", "0201234567": "action"}
        clock.t += 86400
        for it in store.due_checks(clock(), 10):
            await queue.check(it)

    run(go())
    assert statuses(store, bid) == {"0241234567": "paid", "0201234567": "expired"}


def test_card_removed_or_replaced_before_its_turn(tmp_path):
    config, store, fake, clock, queue, signups = make(tmp_path)
    old = store.save_card("0241234567", "a@x.com", "A", AUTH_OBJ, "signup", "c", "t")
    store.save_card("0201234567", "k@x.com", "K", {**AUTH_OBJ, "signature": "S9", "authorization_code": "AUTH_k"},
                    "signup", "c", "t")
    rows = parse_bulk_list("0241234567\n0201234567", 3000, 50000).rows
    bid = store.create_batch("x", rows, 0, True, "card_only")
    store.save_card("0241234567", "a@x.com", "A", {**AUTH_OBJ, "signature": "SIG_NEW", "authorization_code": "AUTH_new"},
                    "signup", "c", "t")
    store.remove_card(store.active_card("0201234567")["id"])
    run(drain(store, queue))
    assert fake.card_charges[0]["authorization_code"] == "AUTH_new" and len(fake.card_charges) == 1
    items = {r["phone"]: r for r in store.all_items(bid)}
    assert items["0241234567"]["card_id"] == old and items["0241234567"]["status"] == "paid"
    assert items["0201234567"]["status"] == "failed" and "No saved card" in items["0201234567"]["message"]


def test_old_database_is_upgraded(tmp_path):
    path = tmp_path / "old.db"
    db = sqlite3.connect(path)
    db.executescript("""CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, batch_id INTEGER NOT NULL,
        line INTEGER, phone TEXT NOT NULL, network TEXT NOT NULL, amount_pesewas INTEGER NOT NULL, email TEXT,
        name TEXT, status TEXT NOT NULL, reference TEXT NOT NULL UNIQUE, prev_reference TEXT, paid_reference TEXT,
        attempt INTEGER NOT NULL DEFAULT 1, message TEXT, sent_at REAL, next_check_at REAL, done_at REAL,
        updated_at TEXT NOT NULL, UNIQUE (batch_id, phone));
        INSERT INTO items(batch_id, line, phone, network, amount_pesewas, status, reference, updated_at)
        VALUES (1, 1, '0241234567', 'mtn', 3000, 'paid', 'r1', 'x');""")
    db.commit()
    db.close()
    store = BulkStore(str(path), make_config(tmp_path).tz)
    assert store.item(1)["method"] == "momo"


# --- web ---------------------------------------------------------------------------------

def test_cards_api_signup_page_and_callback(tmp_path):
    config = make_config(tmp_path, public_base_url="https://pay.example.com", business_name="Mensah Stores")
    fake = CardPaystack()
    app = create_app(config, paystack=fake, run_queue=False)
    client = TestClient(app)
    with client:
        data = client.get("/api/cards", auth=AUTH).json()
        link = data["signup_link"]
        assert link.startswith("https://pay.example.com/save-card/") and data["total"] == 0
        token = link.rsplit("/", 1)[1]

        assert client.get("/save-card/wrong").status_code == 400
        page = client.get(f"/save-card/{token}")
        assert page.status_code == 200 and "Save your card" in page.text
        info = client.get(f"/api/public/save-card/{token}").json()
        assert info["business"] == "Mensah Stores" and "Mensah Stores" in info["consent"]

        bad = client.post(f"/api/public/save-card/{token}", json={"name": "A", "phone": "0241234567",
                                                                  "email": "a@b.co", "consent": False})
        assert bad.status_code == 400
        ok = client.post(f"/api/public/save-card/{token}", json={"name": "Ama", "phone": "0241234567",
                                                                 "email": "ama@x.com", "consent": True}).json()
        ref = fake.inits[0]["reference"]
        assert ok["authorization_url"].endswith(ref)

        fake.verify_answer[ref] = [{"status": "success", "authorization": AUTH_OBJ}]
        done = client.get(f"/card/callback?reference={ref}&trxref={ref}")
        assert done.status_code == 200 and "Card saved" in done.text

        cards = client.get("/api/cards", auth=AUTH).json()
        assert cards["total"] == 1 and cards["cards"][0]["card"] == "Visa •••• 4081"
        assert cards["cards"][0]["expiry"] == "12/30"

        # preview with card_first counts the saved card separately
        p = client.post("/api/batches/preview", auth=AUTH, json={
            "text": "0241234567\n0201234567", "default_amount": "30", "charge_by": "card_first"}).json()
        assert p["by_card"] == 1 and p["by_momo"] == 1 and p["networks"] == {"Telecel Cash": 1}

        imp = client.post("/api/cards/import", auth=AUTH, json={
            "text": "0201234567, kofi@x.com, AUTH_k1\n0261234567, AUTH_x"}).json()
        assert imp["imported"] == 1 and imp["error_count"] == 1

        # rotate link: old one stops working
        new_link = client.post("/api/cards/rotate-link", auth=AUTH).json()["signup_link"]
        assert new_link != link
        assert client.get(f"/api/public/save-card/{token}").status_code == 404

        card_id = client.get("/api/cards", auth=AUTH).json()["cards"][0]["id"]
        assert client.post(f"/api/cards/{card_id}/remove", auth=AUTH).json() == {"ok": True}
        assert client.get("/api/status", auth=AUTH).json()["saved_cards"] == 1
        assert client.get("/api/cards", auth=AUTH).status_code == 200
        assert client.get("/api/cards").status_code == 401


def test_webhook_saves_card_and_signup_disabled_without_public_url(tmp_path):
    config = make_config(tmp_path, public_base_url="https://pay.example.com")
    fake = CardPaystack()
    app = create_app(config, paystack=fake, run_queue=False)
    signups = app.state.signups
    with TestClient(app) as client:
        run_ref = run(signups.start("Ama", "0241234567", "ama@x.com", True))
        ref = fake.inits[0]["reference"]
        body = json.dumps({"event": "charge.success", "data": {
            "reference": ref, "status": "success", "authorization": AUTH_OBJ,
            "metadata": {"purpose": "save-card"}}}).encode()
        sig = hmac.new(b"sk_test_secret", body, hashlib.sha512).hexdigest()
        r = client.post("/paystack/webhook", content=body, headers={"x-paystack-signature": sig})
        assert r.json()["outcome"] == "card saved" and run_ref
        assert app.state.store.active_card("0241234567")

    (tmp_path / "other").mkdir()
    config2 = make_config(tmp_path / "other")          # no PUBLIC_BASE_URL
    app2 = create_app(config2, paystack=CardPaystack(), run_queue=False)
    with TestClient(app2) as client:
        assert client.get("/api/cards", auth=AUTH).json()["signup_link"] is None
        assert client.post("/api/cards/rotate-link", auth=AUTH).status_code == 400
        token = app2.state.signups.link_token()
        assert client.get(f"/api/public/save-card/{token}").status_code == 404
