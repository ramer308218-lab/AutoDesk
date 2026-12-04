"""Offline tests for Hubtel prompts, MoMo auto-debit and the Settings page. Run: python -m pytest -q"""

import asyncio
import base64
import json
import sys
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from bulk_queue import BulkQueue  # noqa: E402
from hubtel import Hubtel, HubtelError  # noqa: E402
from momo_signup import MomoSignupError, MomoSignups  # noqa: E402
from parsing import parse_bulk_list  # noqa: E402
from mongo_fake import SyncStore  # noqa: E402
from test_bulk import Clock, FakePaystack, make_config, make_store, sign_in, statuses  # noqa: E402
from web import create_app  # noqa: E402


def run(coro):
    return asyncio.run(coro)


def hub_config(tmp_path, **kw):
    kw.setdefault("public_base_url", "https://desk.example.com")
    kw.setdefault("hubtel_api_id", "id123")
    kw.setdefault("hubtel_api_key", "key456")
    kw.setdefault("hubtel_account", "11684")
    return make_config(tmp_path, **kw)


class FakeHubtel:
    """Scripted Hubtel. status_answer: reference -> 'Paid' | 'Unpaid' | 'Refunded' | Exception."""

    def __init__(self):
        self.prompts, self.debits, self.status_calls, self.cancels = [], [], [], []
        self.send_error = None
        self.status_answer = {}
        self.default_status = "Unpaid"
        self.pre_initiate = {"verificationType": "USSD", "preapprovalStatus": "PENDING", "hubtelPreApprovalId": "pre1"}
        self.pre_status = {}
        self.otps = []

    async def prompt(self, **kw):
        if self.send_error:
            raise self.send_error
        self.prompts.append(kw)
        return {"code": "0001", "message": "Transaction pending", "data": {}}

    async def direct_debit(self, **kw):
        if kw["network"] not in ("mtn", "telecel"):
            raise HubtelError("Hubtel auto-debit only supports MTN and Telecel numbers")
        self.debits.append(kw)
        return {"code": "0001", "message": "Transaction pending", "data": {}}

    async def status(self, reference):
        self.status_calls.append(reference)
        answer = self.status_answer.get(reference, self.default_status)
        if isinstance(answer, Exception):
            raise answer
        return {"status": answer, "amount": None}

    async def preapproval_initiate(self, **kw):
        self.last_initiate = kw
        return dict(self.pre_initiate, clientReferenceId=kw["reference"])

    async def preapproval_verify_otp(self, **kw):
        self.otps.append(kw)
        return {"hubtelPreApprovalId": kw["preapproval_id"], "preapprovalStatus": "PENDING"}

    async def preapproval_status(self, reference):
        return self.pre_status.get(reference, {"preapprovalStatus": "PENDING"})

    async def preapproval_cancel(self, phone):
        self.cancels.append(phone)
        return True

    async def aclose(self):
        pass


def make(tmp_path, provider="hubtel", autodebit=False, **cfg):
    config = hub_config(tmp_path, **cfg)
    store = make_store(config)
    fake_ps, fake_hub, clock = FakePaystack(), FakeHubtel(), Clock()
    settings = {"prompt_provider": provider, "autodebit": autodebit, "default_charge_by": "momo"}
    queue = BulkQueue(store.inner, fake_ps, config, hubtel=fake_hub, settings=lambda: settings, clock=clock, idle_sleep=0.001)
    return config, store, fake_ps, fake_hub, clock, queue, settings


async def drain(store, queue):
    while (item := store.next_queued()) is not None:
        await queue.send(item)


async def check_due(store, queue, clock):
    for item in store.due_checks(clock(), 50):
        await queue.check(item)


def batch(store, text, charge_by="momo", use_mandates=False):
    rows = parse_bulk_list(text, 3000, 50000).rows
    return store.create_batch("t", rows, 0, True, charge_by, use_mandates)


# --- Hubtel client ----------------------------------------------------------------------

def test_hubtel_client_requests():
    seen = []

    def handler(request: httpx.Request):
        seen.append(request)
        if "status" in request.url.path and "preapproval" not in request.url.host + request.url.path:
            return httpx.Response(200, json={"responseCode": "0000", "data": {"status": "Paid", "amount": 30.0}})
        if request.url.path.endswith("/initiate"):
            return httpx.Response(200, json={"responseCode": "2000", "data": {
                "hubtelPreApprovalId": "p1", "verificationType": "OTP", "otpPrefix": "HNRM", "preapprovalStatus": "PENDING"}})
        if request.url.path.endswith("/cancel"):
            return httpx.Response(200, json={"code": "2000", "data": True})
        return httpx.Response(200, json={"ResponseCode": "0001", "Message": "Transaction pending", "Data": {"TransactionId": "t1"}})

    async def go():
        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        hub = Hubtel("id123", "key456", "11684", client=client)
        r = await hub.prompt(network="telecel", phone="0201234567", amount_pesewas=3050, reference="BK1L1A1X00",
                             callback_url="https://x/cb", description="Shop payment", name="Ama")
        d = await hub.direct_debit(network="mtn", phone="0241234567", amount_pesewas=3000, reference="BK1L2A1X00",
                                   callback_url="https://x/cb", description="Shop payment")
        st = await hub.status("BK1L1A1X00")
        pre = await hub.preapproval_initiate(network="mtn", phone="0241234567", reference="MD1", callback_url="https://x/p")
        cancelled = await hub.preapproval_cancel("0241234567")
        with pytest.raises(HubtelError, match="MTN and Telecel"):
            await hub.direct_debit(network="airteltigo", phone="0261234567", amount_pesewas=1, reference="r",
                                   callback_url="c", description="d")
        sandbox = Hubtel("a", "b", "11684", sandbox=True, client=client)
        return r, d, st, pre, cancelled, sandbox.url("rmp", "/merchantaccount/x")

    r, d, st, pre, cancelled, sandbox_url = run(go())
    first = seen[0]
    assert str(first.url) == "https://rmp.hubtel.com/merchantaccount/merchants/11684/receive/mobilemoney"
    assert first.headers["authorization"] == "Basic " + base64.b64encode(b"id123:key456").decode()
    body = json.loads(first.content)
    assert body == {"CustomerName": "Ama", "CustomerMsisdn": "233201234567", "Channel": "vodafone-gh", "Amount": 30.5,
                    "PrimaryCallbackUrl": "https://x/cb", "Description": "Shop payment", "ClientReference": "BK1L1A1X00"}
    assert r["code"] == "0001"
    assert json.loads(seen[1].content)["Channel"] == "mtn-gh-direct-debit"
    assert str(seen[2].url) == "https://api-txnstatus.hubtel.com/transactions/11684/status?clientReference=BK1L1A1X00"
    assert st["status"] == "Paid"
    assert str(seen[3].url) == "https://preapproval.hubtel.com/api/v2/merchant/11684/preapproval/initiate"
    assert json.loads(seen[3].content) == {"clientReferenceId": "MD1", "customerMsisdn": "233241234567",
                                           "channel": "mtn-gh-direct-debit", "callbackUrl": "https://x/p"}
    assert pre["otpPrefix"] == "HNRM" and cancelled is True
    assert str(seen[4].url).endswith("/preapproval/233241234567/cancel")
    assert sandbox_url == "https://developers.hubtel.com/sandbox/v1/rmp/merchantaccount/x"


def test_hubtel_client_errors():
    answers = iter([
        httpx.Response(403, text="Forbidden"),
        httpx.Response(200, json={"ResponseCode": "4101", "Message": "nope"}),
        httpx.Response(200, json={"ResponseCode": "2001", "Message": "failed"}),
        httpx.Response(502, text="bad gateway"),
    ])

    async def go():
        client = httpx.AsyncClient(transport=httpx.MockTransport(lambda r: next(answers)))
        hub = Hubtel("a", "b", "1", client=client)
        kw = dict(network="mtn", phone="0241234567", amount_pesewas=100, reference="r", callback_url="c", description="d")
        errors = []
        for _ in range(4):
            try:
                await hub.prompt(**kw)
            except HubtelError as exc:
                errors.append(exc)
        return errors

    e403, e4101, e2001, e502 = run(go())
    assert "allowlist" in str(e403) and not e403.uncertain
    assert "API keys" in str(e4101) and e4101.code == "4101"
    assert e2001.code == "2001" and not e2001.uncertain
    assert e502.uncertain


# --- queue with Hubtel ------------------------------------------------------------------

def test_hubtel_prompt_callback_then_status_check(tmp_path):
    config, store, ps, hub, clock, queue, _ = make(tmp_path)
    bid = batch(store, "0241234567\n0201234567\n0261234567")

    async def go():
        await drain(store, queue)
        items = {r["phone"]: r for r in store.all_items(bid)}
        assert {r["provider"] for r in items.values()} == {"hubtel"} and not ps.charges
        assert [p["network"] for p in hub.prompts] == ["mtn", "telecel", "airteltigo"]
        assert hub.prompts[0]["callback_url"] == "https://desk.example.com/hubtel/callback"
        ref_ok, ref_bad = items["0241234567"]["reference"], items["0201234567"]["reference"]
        # callbacks are only hints: paid needs Hubtel's status check to agree
        assert await queue.on_hubtel_callback({"ResponseCode": "0000", "Data": {"ClientReference": ref_ok}}) == "noted"
        assert await queue.on_hubtel_callback({"ResponseCode": "2001", "Message": "failed",
                                         "Data": {"ClientReference": ref_bad, "Description": "Insufficient funds"}}) == "noted"
        assert await queue.on_hubtel_callback({"ResponseCode": "0000", "Data": {"ClientReference": "someone-else"}}) == "not ours"
        hub.status_answer[ref_ok] = "Paid"
        await check_due(store, queue, clock)
        mid = statuses(store, bid)
        assert mid == {"0241234567": "paid", "0201234567": "failed", "0261234567": "prompted"}
        assert store.item_by_reference(ref_bad)["message"] == "Insufficient funds"
        # the third never answers: expires after Hubtel's ~5 minute window
        clock.t += 400
        await check_due(store, queue, clock)

    run(go())
    assert statuses(store, bid)["0261234567"] == "expired"


def test_forged_success_callback_does_not_mark_paid(tmp_path):
    config, store, ps, hub, clock, queue, _ = make(tmp_path)
    bid = batch(store, "0241234567")

    async def go():
        await drain(store, queue)
        ref = store.all_items(bid)[0]["reference"]
        await queue.on_hubtel_callback({"ResponseCode": "0000", "Data": {"ClientReference": ref}})
        await check_due(store, queue, clock)    # Hubtel's status check still says Unpaid

    run(go())
    assert statuses(store, bid)["0241234567"] == "prompted"


def test_hubtel_uncertain_send_is_checked_not_resent_and_retry_is_safe(tmp_path):
    config, store, ps, hub, clock, queue, _ = make(tmp_path)
    hub.send_error = HubtelError("Could not reach Hubtel", uncertain=True)
    bid = batch(store, "0241234567\n0201234567")

    async def go():
        await drain(store, queue)
        assert set(statuses(store, bid).values()) == {"prompted"} and store.next_queued() is None
        a, b = store.all_items(bid)
        hub.status_answer[a["reference"]] = "Paid"
        clock.t += 60
        await check_due(store, queue, clock)
        clock.t += 400
        await check_due(store, queue, clock)
        assert statuses(store, bid) == {"0241234567": "paid", "0201234567": "expired"}
        # the expired one was approved late; a retry asks Hubtel about the old reference first
        hub.status_answer[b["reference"]] = "Paid"
        hub.send_error = None
        assert store.retry_batch(bid) == 1
        await drain(store, queue)

    run(go())
    assert statuses(store, bid) == {"0241234567": "paid", "0201234567": "paid"}
    assert hub.prompts == []          # nobody was prompted twice


def test_paystack_still_used_when_chosen(tmp_path):
    config, store, ps, hub, clock, queue, settings = make(tmp_path, provider="paystack")
    bid = batch(store, "0241234567")
    run(drain(store, queue))
    assert len(ps.charges) == 1 and not hub.prompts
    assert store.all_items(bid)[0]["provider"] == "paystack"
    settings["prompt_provider"] = "hubtel"           # switching applies to the next customer
    bid2 = batch(store, "0201234567")
    run(drain(store, queue))
    assert len(hub.prompts) == 1 and store.all_items(bid2)[0]["provider"] == "hubtel"


def test_autodebit_mandates_in_collections(tmp_path):
    config, store, ps, hub, clock, queue, settings = make(tmp_path, autodebit=True)
    m = store.create_mandate("0241234567", "mtn", "Ama", "MDa", "consent", "1.1.1.1")
    store.update_mandate(m, status="approved")
    rows = parse_bulk_list("0241234567, 40\n0201234567\n0261234567", 3000, 50000).rows
    plan = store.plan(rows, 0, "saved_first", use_mandates=True)
    assert [(p.status, p.method) for p in plan] == [("queued", "mandate"), ("queued", "momo"), ("queued", "momo")]
    only = store.plan(rows, 0, "saved_only", use_mandates=True)
    assert [p.status for p in only] == ["queued", "skipped", "skipped"]
    assert [p.method for p in store.plan(rows, 0, "saved_first", use_mandates=False)] == ["momo"] * 3
    bid = store.create_batch("x", rows, 0, True, "saved_first", True)

    async def go():
        await drain(store, queue)
        debit = hub.debits[0]
        assert debit["phone"] == "0241234567" and debit["network"] == "mtn" and debit["amount_pesewas"] == 4000
        assert len(hub.prompts) == 2
        ref = store.all_items(bid)[0]["reference"]
        hub.status_answer[ref] = "Paid"
        clock.t += 60
        await check_due(store, queue, clock)

    run(go())
    assert statuses(store, bid)["0241234567"] == "paid"
    # auto-debit switched off, or approval cancelled: no silent debit
    settings["autodebit"] = False
    b2 = store.create_batch("y", rows[:1], 0, True, "saved_first", True)
    run(drain(store, queue))
    assert "turned off" in store.all_items(b2)[0]["message"] and len(hub.debits) == 1


# --- MoMo auto-debit sign-up ------------------------------------------------------------

def test_momo_signup_ussd_and_otp(tmp_path):
    config, store, ps, hub, clock, queue, _ = make(tmp_path)
    momo = MomoSignups(store.inner, hub, config)

    async def go():
        state = await momo.start("Ama Mensah", "024 123 4567", "", True, "1.1.1.1")   # network detected
        assert state["status"] == "pending" and state["verification"] == "USSD"
        assert hub.last_initiate["network"] == "mtn"
        assert hub.last_initiate["callback_url"] == "https://desk.example.com/hubtel/preapproval-callback"
        ref = state["reference"]
        hub.pre_status[ref] = {"preapprovalStatus": "APPROVED"}
        assert (await momo.refresh(ref))["status"] == "approved"
        assert store.approved_mandate("0241234567")["name"] == "Ama Mensah"

        hub.pre_initiate = {"verificationType": "OTP", "otpPrefix": "HNRM", "preapprovalStatus": "PENDING",
                            "hubtelPreApprovalId": "pre2"}
        state = await momo.start("Kofi", "0201234567", "telecel", True, "1.1.1.1")
        assert state["verification"] == "OTP" and state["otp_prefix"] == "HNRM"
        with pytest.raises(MomoSignupError, match="4-digit"):
            await momo.verify_otp(state["reference"], "12")
        await momo.verify_otp(state["reference"], "8852")
        assert hub.otps[0]["otp_code"] == "HNRM-8852" and hub.otps[0]["preapproval_id"] == "pre2"

        with pytest.raises(MomoSignupError, match="MTN MoMo and Telecel"):
            await momo.start("X", "0261234567", "airteltigo", True, "1.1.1.1")
        with pytest.raises(MomoSignupError, match="agree"):
            await momo.start("X", "0241234567", "mtn", False, "1.1.1.1")
        for _ in range(2):
            await momo.start("Ama", "0241234567", "mtn", True, "2.2.2.2")
        with pytest.raises(MomoSignupError, match="Too many attempts for this number"):
            await momo.start("Ama", "0241234567", "mtn", True, "3.3.3.3")

        # a newer approval replaces the older one; removing cancels at Hubtel
        newest = store.mandate_by_reference(state["reference"])
        store.update_mandate(newest["id"], status="approved")
        note = await momo.cancel(newest["id"])
        return note

    note = run(go())
    assert note == "Removed" and hub.cancels == ["0201234567"]


# --- web: settings + public pages + callbacks ----------------------------------------------

def test_settings_api_without_hubtel(tmp_path):
    config = make_config(tmp_path, public_base_url="https://desk.example.com")
    app = create_app(config, paystack=FakePaystack(), run_queue=False)
    with TestClient(app) as client:
        sign_in(client)
        s = client.get("/api/settings").json()
        assert s["settings"] == {"prompt_provider": "paystack", "autodebit": False, "default_charge_by": "momo"}
        assert s["hubtel"]["ready"] is False and "HUBTEL_API_ID" in s["hubtel"]["missing"]
        assert s["urls"]["hubtel_callback"] == "https://desk.example.com/hubtel/callback"
        bad = client.post("/api/settings", json={"prompt_provider": "hubtel", "autodebit": False, "default_charge_by": "momo"})
        assert bad.status_code == 400 and "HUBTEL_API_ID" in bad.json()["detail"]
        ok = client.post("/api/settings", json={"prompt_provider": "paystack", "autodebit": False,
                                                "default_charge_by": "saved_first"}).json()
        assert ok["settings"]["default_charge_by"] == "saved_first"
        assert client.get("/api/status").json()["default_charge_by"] == "saved_first"
        assert client.get("/api/mandates").json()["available"] is False
        assert client.get("/api/settings").status_code == 200
        client.cookies.clear()
        assert client.get("/api/settings").status_code == 401


def test_settings_and_public_momo_flow_with_hubtel(tmp_path):
    config = hub_config(tmp_path)
    hub = FakeHubtel()
    app = create_app(config, paystack=FakePaystack(), hubtel=hub, run_queue=False)
    store = SyncStore(app.state.store)
    with TestClient(app) as client:
        sign_in(client)
        assert client.get("/api/mandates").json()["link"] is None or not client.get("/api/mandates").json()["enabled"]
        r = client.post("/api/settings", json={"prompt_provider": "hubtel", "autodebit": True, "default_charge_by": "saved_first"})
        assert r.status_code == 200 and r.json()["effective"] == {"prompt_provider": "hubtel", "autodebit": True}
        status = client.get("/api/status").json()
        assert status["prompt_provider"] == "hubtel" and status["autodebit"] is True
        link = client.get("/api/mandates").json()["link"]
        token = link.rsplit("/", 1)[1]
        assert link.startswith("https://desk.example.com/save-momo/")

        # customer side
        page = client.get(f"/save-momo/{token}")
        assert page.status_code == 200 and "Turn on MoMo auto-debit" in page.text
        assert client.get("/save-momo/nope").status_code == 400
        info = client.get(f"/api/public/save-momo/{token}").json()
        assert "without asking for my PIN" in info["consent"]
        started = client.post(f"/api/public/save-momo/{token}", json={"name": "Ama", "phone": "0241234567",
                                                                     "network": "mtn", "consent": True}).json()
        ref = started["reference"]
        assert started["status"] == "pending"
        # Hubtel's callback is checked against its status API before anything changes
        hub.pre_status[ref] = {"preapprovalStatus": "APPROVED"}
        cb = client.post("/hubtel/preapproval-callback", json={"ClientReferenceId": ref, "PreapprovalStatus": "APPROVED"})
        assert cb.json()["outcome"] == "checking"
        assert client.get(f"/api/public/save-momo/{token}/{ref}").json()["status"] == "approved"
        listed = client.get("/api/mandates").json()
        assert listed["total"] == 1 and listed["mandates"][0]["status"] == "approved"

        # preview counts the auto-debit customer separately; prompts go via Hubtel
        p = client.post("/api/batches/preview", json={"text": "0241234567\n0201234567", "default_amount": "30",
                                                      "charge_by": "saved_first"}).json()
        assert p["by_mandate"] == 1 and p["by_momo"] == 1 and p["prompt_provider"] == "hubtel"

        # payment callback endpoint
        b = client.post("/api/batches", json={"text": "0201234567", "default_amount": "30"}).json()
        item = store.all_items(b["id"])[0]
        item_ref = item["reference"]
        r = client.post("/hubtel/callback", json={"ResponseCode": "0000", "Data": {"ClientReference": item_ref}})
        assert r.json()["outcome"] == "noted"   # item still queued (queue not running), so nothing to hint
        assert client.post("/hubtel/callback", content=b"not json").status_code == 200

        mid = listed["mandates"][0]["id"]
        assert client.post(f"/api/mandates/{mid}/remove").json()["ok"] is True
        assert hub.cancels == ["0241234567"]
        # turning auto-debit off disables the public link
        client.post("/api/settings", json={"prompt_provider": "hubtel", "autodebit": False, "default_charge_by": "momo"})
        assert client.get(f"/api/public/save-momo/{token}").status_code == 404


def test_config_reads_hubtel_settings(tmp_path, monkeypatch):
    import config as config_module
    monkeypatch.setattr(config_module, "load_dotenv", lambda: None)
    for key, value in {"PAYSTACK_SECRET_KEY": "sk_test_x", "DASHBOARD_PASSWORD": "a-long-password",
                       "CHARGE_EMAIL": "b@x.com", "HUBTEL_API_ID": "id", "HUBTEL_API_KEY": "key",
                       "HUBTEL_ACCOUNT_NUMBER": "11684", "HUBTEL_SANDBOX": "true", "PROMPT_PROVIDER": "hubtel",
                       "MOMO_AUTODEBIT": "yes", "DEFAULT_CHARGE_BY": "saved_first",
                       "PUBLIC_BASE_URL": "https://desk.example.com"}.items():
        monkeypatch.setenv(key, value)
    c = config_module.load_web_config()
    assert c.hubtel_ready and c.hubtel_sandbox and c.default_prompt_provider == "hubtel"
    assert c.default_autodebit and c.default_charge_by == "saved_first" and c.hubtel_missing == []
    monkeypatch.setenv("PROMPT_PROVIDER", "mtn")
    with pytest.raises(SystemExit):
        config_module.load_web_config()
