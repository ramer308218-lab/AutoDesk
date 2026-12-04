"""Late approvals, the payment details check, and the Pay-Now tag. Run: python -m pytest -q"""

import asyncio
import sys
from pathlib import Path

from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from bulk_queue import BulkQueue  # noqa: E402
from parsing import parse_bulk_list  # noqa: E402
from paystack import PaystackError  # noqa: E402
from mongo_fake import SyncStore  # noqa: E402
from test_bulk import Clock, FakePaystack, make_config, make_store, sign_in, statuses  # noqa: E402
from web import create_app  # noqa: E402


def run(coro):
    return asyncio.run(coro)


class DictPaystack(FakePaystack):
    """FakePaystack whose verify answers can also be full Paystack payloads (dicts)."""

    async def verify(self, reference):
        answers = self.verify_answer.get(reference)
        if answers and isinstance(answers[0], dict):
            return answers[0]
        return await FakePaystack.verify(self, reference)


def setup(tmp_path):
    config = make_config(tmp_path)
    store = make_store(config)
    fake, clock = DictPaystack(), Clock()
    queue = BulkQueue(store.inner, fake, config, clock=clock, idle_sleep=0.001)
    rows = parse_bulk_list("0241234567\n0201234567", 1000, 50000).rows
    bid = store.create_batch("t", rows, 0, True)
    return store, fake, clock, queue, bid


def test_charges_are_tagged_for_pay_now(tmp_path):
    store, fake, clock, queue, bid = setup(tmp_path)
    run(queue.send(store.next_queued()))
    meta = fake.charges[0]["metadata"]
    assert meta["application"] == "autodesk" and meta["source"] == "bulk-debit"


def test_late_approval_is_picked_up_after_expiry(tmp_path):
    store, fake, clock, queue, bid = setup(tmp_path)
    fake.verify_answer["*"] = ["ongoing"]

    async def go():
        while (item := store.next_queued()) is not None:
            await queue.send(item)
        clock.t += 400
        for item in store.due_checks(clock(), 10):
            await queue.check(item)
        assert set(statuses(store, bid).values()) == {"expired"}
        a, b = store.all_items(bid)
        # the first customer approved late; the second never did
        fake.verify_answer[a["reference"]] = ["success"]
        import time
        real_done = time.time()
        assert store.late_due(real_done + 1, (600, 3600), 10) == []          # too early
        for item in store.late_due(real_done + 601, (600, 3600), 10):
            await queue.late_check(item)
        assert statuses(store, bid) == {"0241234567": "paid", "0201234567": "expired"}
        assert "after the prompt window" in store.item(a["id"])["message"]
        assert store.item(b["id"])["late_checks"] == 1
        assert store.late_due(real_done + 601, (600, 3600), 10) == []        # waits for the 60-minute look
        for item in store.late_due(real_done + 3601, (600, 3600), 10):
            await queue.late_check(item)
        assert store.item(b["id"])["late_checks"] == 2
        assert store.late_due(real_done + 99999, (600, 3600), 10) == []      # then stops

    run(go())


def test_details_check_endpoint(tmp_path):
    config = make_config(tmp_path, paystack_secret="sk_live_abcd1234")
    fake = DictPaystack()
    app = create_app(config, paystack=fake, run_queue=False)
    store, queue = SyncStore(app.state.store), app.state.queue
    with TestClient(app) as client:
        sign_in(client)
        b = client.post("/api/batches", json={"text": "0241234567\n0201234567\n0551234987", "default_amount": "10"}).json()
        a, c, q = store.all_items(b["id"])
        fake.verify_answer["*"] = ["ongoing"]
        run(queue.send(a))
        run(queue.send(store.item(c["id"])))
        store.finish(a["id"], "expired", "Not approved in time")

        # not sent yet
        r = client.post(f"/api/items/{q['id']}/check").json()
        assert r["found"] is False and "Not sent" in r["error"]

        # Paystack says success: the record is corrected
        fake.verify_answer[a["reference"]] = [{"status": "success", "gateway_response": "Approved", "amount": 1000,
                                               "paid_at": "2026-12-04T10:31:02Z", "channel": "mobile_money", "id": 555,
                                               "customer": {"email": "biz@example.com"}}]
        r = client.post(f"/api/items/{a['id']}/check").json()
        assert r["found"] and r["paid"] and r["corrected"] and r["amount"] == 10.0
        assert r["key_hint"] == "1234" and r["live"] is True and r["item"]["status"] == "paid"
        assert r["transaction_id"] == 555 and r["email"] == "biz@example.com"

        # Paystack has never heard of it (e.g. a different Paystack business)
        fake.verify_answer[c["reference"]] = [PaystackError("Transaction reference not found")]
        r = client.post(f"/api/items/{c['id']}/check").json()
        assert r["found"] is False and "not found" in r["error"]
        assert client.post("/api/items/9999/check").status_code == 404

        s = client.get("/api/settings").json()
        assert s["paystack"]["key_hint"] == "1234" and s["paystack"]["live"] is True


def test_settings_values_tolerate_notes(tmp_path, monkeypatch):
    import config as config_module
    monkeypatch.setattr(config_module, "load_dotenv", lambda: None)
    for key, value in {"PAYSTACK_SECRET_KEY": "sk_test_x", "DASHBOARD_PASSWORD": "a-long-password",
                       "CHARGE_EMAIL": "b@x.com", "PROMPT_PROVIDER": "Paystack   # who sends prompts",
                       "DEFAULT_CHARGE_BY": "saved_first # comment", "MOMO_AUTODEBIT": "false  # note"}.items():
        monkeypatch.setenv(key, value)
    c = config_module.load_web_config()
    assert c.default_prompt_provider == "paystack" and c.default_charge_by == "saved_first"
    assert c.default_autodebit is False
