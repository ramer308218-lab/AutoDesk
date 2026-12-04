"""Offline tests for the bulk queue and web dashboard. Run: python -m pytest -q"""

import asyncio
import hashlib
import hmac
import json
import sys
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from bulk_queue import BulkQueue  # noqa: E402
from bulk_store import BulkStore  # noqa: E402
from config import WebConfig  # noqa: E402
from parsing import parse_bulk_list  # noqa: E402
from paystack import PaystackError  # noqa: E402
from web import create_app  # noqa: E402

AUTH = ("admin", "a-long-password")


def run(coro):
    return asyncio.run(coro)


def make_config(tmp_path, **kw) -> WebConfig:
    values = dict(paystack_secret="sk_test_secret", dashboard_user="admin",
                  dashboard_password="a-long-password", charge_email="biz@example.com",
                  customer_email_domain=None, max_charge_pesewas=50000, send_per_minute=600,
                  max_open_prompts=150, prompt_timeout_s=300, tz=ZoneInfo("Africa/Accra"),
                  db_path=str(tmp_path / "bulk.db"), host="127.0.0.1", port=8000)
    values.update(kw)
    return WebConfig(**values)


class Clock:
    def __init__(self):
        self.t = 1_000_000.0

    def __call__(self):
        return self.t


class FakePaystack:
    """charge: dict phone -> status or exception; verify: dict reference-prefix/phone -> list of answers."""

    def __init__(self):
        self.charge_answer = {}
        self.verify_answer = {}
        self.charges = []
        self.verifies = []

    async def charge_mobile_money(self, **kw):
        self.charges.append(kw)
        answer = self.charge_answer.get(kw["phone"], "pay_offline")
        if isinstance(answer, Exception):
            raise answer
        return {"reference": kw["reference"], "status": answer, "display_text": "Approve on phone"}

    async def verify(self, reference):
        self.verifies.append(reference)
        answers = self.verify_answer.get(reference) or self.verify_answer.get("*") or ["ongoing"]
        answer = answers.pop(0) if len(answers) > 1 else answers[0]
        if isinstance(answer, Exception):
            raise answer
        return {"status": answer, "gateway_response": f"gw:{answer}"}

    async def submit_otp(self, reference, otp):
        raise AssertionError("not used")

    async def aclose(self):
        pass


def setup(tmp_path, text, skip_hours=24, **cfg):
    config = make_config(tmp_path, **cfg)
    store = BulkStore(config.db_path, config.tz)
    fake, clock = FakePaystack(), Clock()
    queue = BulkQueue(store, fake, config, clock=clock, idle_sleep=0.001)
    parsed = parse_bulk_list(text, 3000, config.max_charge_pesewas)
    batch_id = store.create_batch("test", parsed.rows, skip_hours, start=True)
    return store, queue, fake, clock, batch_id


async def drain_sends(store, queue):
    while (item := store.next_queued()) is not None:
        await queue.send(item)


def statuses(store, batch_id):
    return {r["phone"]: r["status"] for r in store.all_items(batch_id)}


# --- parsing --------------------------------------------------------------------------

def test_parse_bulk_list():
    text = """phone,amount,name
0241234567
0241234567, 40
233201234567, 50, Ama Mensah
0551234987; 30; ama@example.com
0311234567
0311234567, telecel
0261234567, 999
0241234568, 12.345
"""
    p = parse_bulk_list(text, 3000, 50000)
    assert p.header_skipped
    assert [(r.phone, r.network, r.amount_pesewas) for r in p.rows] == [
        ("0241234567", "mtn", 3000), ("0201234567", "telecel", 5000),
        ("0551234987", "mtn", 3000), ("0311234567", "telecel", 3000)]
    assert p.rows[1].name == "Ama Mensah" and p.rows[2].email == "ama@example.com"
    assert p.duplicates == [(3, "0241234567")]
    reasons = {line: reason for line, _, reason in p.errors}
    assert "network" in reasons[6]
    assert "above the per-debit limit" in reasons[8]
    assert "not a valid amount" in reasons[9]


def test_parse_needs_amount():
    p = parse_bulk_list("0241234567\n0201234567, 20", None, 50000)
    assert len(p.rows) == 1 and "No amount" in p.errors[0][2]


# --- queue ----------------------------------------------------------------------------

def test_happy_path_and_batch_done(tmp_path):
    store, queue, fake, clock, bid = setup(tmp_path, "0241234567\n0201234567\n0261234567, 45")
    fake.verify_answer["*"] = ["success"]

    async def go():
        await drain_sends(store, queue)
        assert set(statuses(store, bid).values()) == {"prompted"}
        clock.t += 30
        for item in store.due_checks(clock(), 10):
            await queue.check(item)
        store.close_finished_batches()

    run(go())
    assert set(statuses(store, bid).values()) == {"paid"}
    assert [c["provider"] for c in fake.charges] == ["mtn", "vod", "atl"]
    assert fake.charges[2]["amount_pesewas"] == 4500
    assert fake.charges[0]["metadata"]["source"] == "bulk-debit"
    assert fake.charges[0]["email"] == "biz@example.com"
    assert store.batch(bid)["status"] == "done"


def test_no_second_prompt_while_one_is_open_in_another_batch(tmp_path):
    store, queue, fake, clock, b1 = setup(tmp_path, "0241234567")
    run(drain_sends(store, queue))                      # prompt open for 0241234567
    rows = parse_bulk_list("0241234567\n0201234567", 3000, 50000).rows
    b2 = store.create_batch("second", rows, 0, start=True)
    run(drain_sends(store, queue))
    assert statuses(store, b2) == {"0241234567": "queued", "0201234567": "prompted"}
    assert len(fake.charges) == 2                        # the open number was NOT charged again


def test_recently_paid_numbers_are_skipped(tmp_path):
    store, queue, fake, clock, b1 = setup(tmp_path, "0241234567")
    fake.charge_answer["0241234567"] = "success"
    run(drain_sends(store, queue))
    rows = parse_bulk_list("0241234567\n0201234567", 3000, 50000).rows
    b2 = store.create_batch("again", rows, 24, start=True)
    assert statuses(store, b2) == {"0241234567": "skipped", "0201234567": "queued"}
    b3 = store.create_batch("no skip", rows, 0, start=True)
    assert statuses(store, b3)["0241234567"] == "queued"


def test_network_drop_is_checked_not_resent(tmp_path):
    store, queue, fake, clock, bid = setup(tmp_path, "0241234567")
    fake.charge_answer["0241234567"] = PaystackError("Could not reach Paystack", uncertain=True)
    fake.verify_answer["*"] = ["success"]

    async def go():
        await drain_sends(store, queue)
        assert statuses(store, bid)["0241234567"] == "prompted"
        assert store.next_queued() is None               # not re-sent
        clock.t += 30
        for item in store.due_checks(clock(), 10):
            await queue.check(item)

    run(go())
    assert statuses(store, bid)["0241234567"] == "paid" and len(fake.charges) == 1


def test_failures_expiry_and_safe_retry(tmp_path):
    store, queue, fake, clock, bid = setup(tmp_path, "0241234567\n0201234567\n0261234567")
    fake.charge_answer["0241234567"] = PaystackError("Invalid phone number")   # definite failure
    fake.verify_answer["*"] = ["ongoing"]

    async def go():
        await drain_sends(store, queue)
        clock.t += 400                                    # past PROMPT_TIMEOUT_SECONDS
        for item in store.due_checks(clock(), 10):
            await queue.check(item)
        assert statuses(store, bid) == {"0241234567": "failed", "0201234567": "expired",
                                        "0261234567": "expired"}
        old_ref = store.all_items(bid)[1]["reference"]
        # 0201234567 approved late: its old reference now shows success
        fake.verify_answer[old_ref] = ["success"]
        fake.verify_answer["*"] = ["failed"]
        assert store.retry_batch(bid) == 3
        await drain_sends(store, queue)
        return old_ref

    old_ref = run(go())
    items = {r["phone"]: r for r in store.all_items(bid)}
    assert items["0201234567"]["status"] == "paid"
    assert items["0201234567"]["paid_reference"] == old_ref
    sent_phones = [c["phone"] for c in fake.charges]
    assert sent_phones.count("0201234567") == 1           # late payer was NOT prompted again
    assert sent_phones.count("0261234567") == 2           # genuinely unpaid one was retried
    assert items["0261234567"]["attempt"] == 2 and items["0261234567"]["reference"] != old_ref


def test_double_payment_flagged_and_restart_recovery(tmp_path):
    store, queue, fake, clock, bid = setup(tmp_path, "0241234567\n0201234567")
    run(drain_sends(store, queue))
    a, b = store.all_items(bid)
    assert queue.on_charge_success({"reference": a["reference"], "amount": 3000}) == "paid"
    assert queue.on_charge_success({"reference": a["reference"], "amount": 3000}) == "already"
    assert queue.on_charge_success({"reference": "someone-else", "amount": 3000}) == "not ours"
    store.mark_paid(b["id"], "ref-one", "ok")
    assert store.mark_paid(b["id"], "ref-two", "ok") == "double"
    assert "Paid twice" in store.item(b["id"])["message"]

    # an item stuck in 'sending' (process killed mid-request) gets checked on restart
    rows = parse_bulk_list("0551234987", 3000, 50000).rows
    b2 = store.create_batch("x", rows, 0, start=True)
    store.mark_sending(store.all_items(b2)[0]["id"], clock())
    run(queue.recover())
    assert statuses(store, b2)["0551234987"] == "prompted"


def test_send_otp_and_cancel_and_pause(tmp_path):
    store, queue, fake, clock, bid = setup(tmp_path, "0241234567\n0201234567\n0261234567")
    fake.charge_answer["0241234567"] = "send_otp"
    run(queue.send(store.next_queued()))
    assert statuses(store, bid)["0241234567"] == "failed"
    store.set_batch_status(bid, "paused")
    assert store.next_queued() is None
    store.set_batch_status(bid, "cancelled")
    assert statuses(store, bid) == {"0241234567": "failed", "0201234567": "cancelled",
                                    "0261234567": "cancelled"}
    assert not store.set_batch_status(bid, "running")     # a cancelled batch stays cancelled


def test_loops_respect_open_prompt_cap(tmp_path):
    text = "\n".join(f"02412345{i:02d}" for i in range(10))
    store, queue, fake, clock, bid = setup(tmp_path, text, max_open_prompts=4)
    queue.send_interval = 0.005        # speed up pacing for the test

    async def go():
        task = asyncio.create_task(queue.run())
        await asyncio.sleep(0.3)
        queue.stop()
        await task

    run(go())
    assert len(fake.charges) == 4 and store.open_count() == 4


# --- web api --------------------------------------------------------------------------

def client_for(tmp_path, fake=None):
    config = make_config(tmp_path)
    app = create_app(config, paystack=fake or FakePaystack(), run_queue=False)
    return TestClient(app), app, config


def test_api_requires_password(tmp_path):
    client, _, _ = client_for(tmp_path)
    with client:
        assert client.get("/").status_code == 401
        assert client.get("/api/batches", auth=("admin", "wrong")).status_code == 401
        page = client.get("/", auth=AUTH)
        assert page.status_code == 200 and "Auto-debit" in page.text


def test_api_preview_create_and_manage(tmp_path):
    client, app, config = client_for(tmp_path)
    text = "0241234567\n0241234567\n0201234567, 50\nbad line"
    with client:
        p = client.post("/api/batches/preview", auth=AUTH,
                        json={"text": text, "default_amount": "30", "skip_paid_hours": 24}).json()
        assert p["to_charge"] == 2 and p["total_text"] == "GH₵80.00"
        assert p["duplicates"] == 1 and p["error_count"] == 1
        assert p["networks"] == {"MTN MoMo": 1, "Telecel Cash": 1}

        bad = client.post("/api/batches/preview", auth=AUTH, json={"text": text, "default_amount": "x"})
        assert bad.status_code == 400 and "Default amount" in bad.json()["detail"]

        b = client.post("/api/batches", auth=AUTH,
                        json={"text": text, "default_amount": "30", "name": "Dues", "start": False}).json()
        assert b["status"] == "paused" and b["total"] == 2
        bid = b["id"]
        assert client.post(f"/api/batches/{bid}/resume", auth=AUTH).json()["batch"]["status"] == "running"

        detail = client.get(f"/api/batches/{bid}?status=queued", auth=AUTH).json()
        assert detail["matching"] == 2 and detail["items"][1]["amount_text"] == "GH₵50.00"
        assert client.get(f"/api/batches/{bid}?q=0201", auth=AUTH).json()["matching"] == 1

        csv_text = client.get(f"/api/batches/{bid}/export.csv", auth=AUTH).text
        assert csv_text.splitlines()[0].startswith("phone,network") and "0201234567" in csv_text

        assert client.post(f"/api/batches/{bid}/cancel", auth=AUTH).json()["batch"]["status"] == "cancelled"
        assert client.post(f"/api/batches/{bid}/explode", auth=AUTH).status_code == 404
        assert client.get("/api/batches/999", auth=AUTH).status_code == 404
        empty = client.post("/api/batches", auth=AUTH, json={"text": "nonsense", "default_amount": "30"})
        assert empty.status_code == 400


def test_webhook_signature_and_payment(tmp_path):
    client, app, config = client_for(tmp_path)
    store = app.state.store
    with client:
        b = client.post("/api/batches", auth=AUTH, json={"text": "0241234567", "default_amount": "30"}).json()
        ref = store.all_items(b["id"])[0]["reference"]
        body = json.dumps({"event": "charge.success", "data": {"reference": ref, "amount": 3000}}).encode()
        good = hmac.new(b"sk_test_secret", body, hashlib.sha512).hexdigest()
        assert client.post("/paystack/webhook", content=body,
                           headers={"x-paystack-signature": "nope"}).status_code == 401
        r = client.post("/paystack/webhook", content=body, headers={"x-paystack-signature": good})
        assert r.json() == {"ok": True, "outcome": "paid"}
        assert store.all_items(b["id"])[0]["status"] == "paid"
        assert client.get("/api/status", auth=AUTH).json()["last_webhook"]
