"""Offline tests: Paystack and Telegram are replaced by fakes. Run: python -m pytest -q"""

import asyncio
import json
import sys
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import httpx
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import bot  # noqa: E402
from charges import ChargeService  # noqa: E402
from config import Config  # noqa: E402
from parsing import (ParseError, format_ghs, normalize_phone, parse_amount,  # noqa: E402
                     parse_network, parse_schedule, prefix_warning)
from paystack import Paystack, PaystackError  # noqa: E402
from storage import Store  # noqa: E402

OWNER = 111


def run(coro):
    return asyncio.run(coro)


def make_config(tmp_path, **overrides) -> Config:
    values = dict(telegram_token="123456:TESTTOKEN", paystack_secret="sk_test_x",
                  owner_ids=frozenset({OWNER}), charge_email="me@example.com",
                  max_charge_pesewas=50000, daily_limit_pesewas=100000,
                  tz=ZoneInfo("Africa/Accra"), db_path=str(tmp_path / "t.db"))
    values.update(overrides)
    return Config(**values)


class FakePaystack:
    """Scripted Paystack: charge_status per phone, then verify answers in order."""

    def __init__(self, charge_status="pay_offline", verify=("success",), otp_status="success"):
        self.charge_status = charge_status
        self.verify_answers = list(verify)
        self.otp_status = otp_status
        self.charges = []
        self.otps = []

    async def charge_mobile_money(self, **kw):
        self.charges.append(kw)
        if self.charge_status == "error":
            raise PaystackError("Invalid phone number")
        status = self.charge_status[kw["phone"]] if isinstance(self.charge_status, dict) else self.charge_status
        return {"reference": kw["reference"], "status": status,
                "display_text": "Please complete authorization process on your mobile phone"}

    async def submit_otp(self, reference, otp):
        self.otps.append((reference, otp))
        return {"reference": reference, "status": self.otp_status, "display_text": "Approve on phone"}

    async def verify(self, reference):
        answer = self.verify_answers.pop(0) if self.verify_answers else "ongoing"
        if answer == "error":
            raise PaystackError("Transaction reference not found")
        return {"status": answer, "gateway_response": f"gw:{answer}"}

    async def aclose(self):
        pass


# --- parsing --------------------------------------------------------------------------

def test_parse_amount_forms():
    assert parse_amount("30") == 3000
    assert parse_amount("GHS 30") == 3000
    assert parse_amount("GH₵30.50") == 3050
    assert parse_amount("30 cedis") == 3000
    assert parse_amount("1,200") == 120000
    for bad in ("abc", "0.50", "30.555", "-5", ""):
        with pytest.raises(ParseError):
            parse_amount(bad)


def test_phone_and_network():
    assert normalize_phone("+233 24 123 4567") == "0241234567"
    assert normalize_phone("233201234567") == "0201234567"
    assert normalize_phone("241234567") == "0241234567"
    with pytest.raises(ParseError):
        normalize_phone("12345")
    assert parse_network("Vodafone") == "telecel"
    assert parse_network("momo") == "mtn"
    assert prefix_warning("mtn", "0241234567") is None
    assert prefix_warning("telecel", "0241234567")


def test_parse_schedule():
    s = parse_schedule(["weekly", "Monday", "08:00"])
    assert (s.freq, s.day, s.at.hour) == ("weekly", 1, 8)
    assert parse_schedule(["monthly", "last", "9:30"]).day == -1
    assert "every day at 08:00" == parse_schedule(["daily", "08:00"]).describe()
    for bad in (["hourly", "08:00"], ["daily", "25:00"], ["monthly", "32", "08:00"], ["weekly", "xyz", "08:00"]):
        with pytest.raises(ParseError):
            parse_schedule(bad)


# --- paystack client ------------------------------------------------------------------

def test_paystack_client_sends_correct_charge():
    seen = {}

    def handler(request: httpx.Request):
        seen["url"] = str(request.url)
        seen["auth"] = request.headers["authorization"]
        seen["body"] = json.loads(request.content)
        return httpx.Response(200, json={"status": True, "message": "Charge attempted",
                                         "data": {"status": "pay_offline", "reference": "r1"}})

    async def go():
        client = httpx.AsyncClient(base_url="https://api.paystack.co", transport=httpx.MockTransport(handler))
        ps = Paystack("sk_test_abc", client)
        data = await ps.charge_mobile_money(email="a@b.c", amount_pesewas=3000, phone="0201234567",
                                            provider="vod", reference="r1")
        await ps.aclose()
        return data

    data = run(go())
    assert data["status"] == "pay_offline"
    assert seen["url"] == "https://api.paystack.co/charge"
    assert seen["auth"] == "Bearer sk_test_abc"
    assert seen["body"]["amount"] == 3000 and seen["body"]["currency"] == "GHS"
    assert seen["body"]["mobile_money"] == {"phone": "0201234567", "provider": "vod"}


def test_paystack_client_errors():
    def handler(request):
        return httpx.Response(400, json={"status": False, "message": "Invalid key"})

    async def go():
        client = httpx.AsyncClient(base_url="https://api.paystack.co", transport=httpx.MockTransport(handler))
        with pytest.raises(PaystackError, match="Invalid key"):
            await Paystack("sk_test_x", client).verify("r1")

    run(go())


# --- charge service -------------------------------------------------------------------

def make_service(tmp_path, fake, **cfg):
    config = make_config(tmp_path, **cfg)
    store = Store(config.db_path, config.tz)
    store.save_wallet("momo", "mtn", "0241234567")
    store.save_wallet("tcash", "telecel", "0201234567")
    return ChargeService(config, store, fake, poll_interval=0, poll_timeout=0.05), store


def test_prompt_then_success(tmp_path):
    fake = FakePaystack("pay_offline", verify=("error", "ongoing", "success"))
    service, store = make_service(tmp_path, fake)

    async def go():
        first = await service.start(store.wallet("momo"), 3000, "manual")
        assert first.status == "pending"
        return await service.wait_for_result(first.reference)

    result = run(go())
    assert result.status == "success"
    assert store.charge(result.reference)["status"] == "success"
    assert fake.charges[0]["provider"] == "mtn" and fake.charges[0]["amount_pesewas"] == 3000


def test_declined_and_timeout_and_error(tmp_path):
    fake = FakePaystack("pay_offline", verify=("failed",))
    service, store = make_service(tmp_path, fake)

    async def go():
        a = await service.start(store.wallet("tcash"), 3000, "manual")
        declined = await service.wait_for_result(a.reference)
        b = await service.start(store.wallet("tcash"), 3000, "manual")
        timed_out = await service.wait_for_result(b.reference)   # verify keeps saying "ongoing"
        fake.charge_status = "error"
        errored = await service.start(store.wallet("tcash"), 3000, "manual")
        return declined, timed_out, errored

    declined, timed_out, errored = run(go())
    assert declined.status == "failed" and fake.charges[0]["provider"] == "vod"
    assert timed_out.status == "unconfirmed"
    assert errored.status == "failed" and "Invalid phone" in errored.message


def test_limits(tmp_path):
    service, store = make_service(tmp_path, FakePaystack("success"),
                                  max_charge_pesewas=5000, daily_limit_pesewas=8000)
    assert "per-debit limit" in service.limit_problem(6000, 6000)
    assert service.limit_problem(6000, 3000) is None
    run(service.start(store.wallet("momo"), 5000, "manual"))       # success: counts
    assert "daily limit" in service.limit_problem(6000, 3000)
    assert service.limit_problem(3000, 3000) is None


# --- telegram handlers with fake update/context ---------------------------------------

class FakeBot:
    def __init__(self):
        self.sent = []

    async def send_message(self, chat_id, text, **kw):
        self.sent.append(text)


class FakeApp:
    def __init__(self, job_queue=None):
        self.tasks = []
        self.job_queue = job_queue

    def create_task(self, coro, update=None):
        self.tasks.append(coro)

    async def drain(self):
        while self.tasks:
            await self.tasks.pop(0)


def make_ctx(tmp_path, fake, real_app=None):
    config = make_config(tmp_path)
    store = Store(config.db_path, config.tz)
    service = ChargeService(config, store, fake, poll_interval=0, poll_timeout=0.05)
    app = FakeApp(real_app.job_queue if real_app else None)
    if real_app:
        real_app.bot_data.update(config=config, store=store, charges=service, paystack=fake)
    ctx = SimpleNamespace(bot_data={"config": config, "store": store, "charges": service, "paystack": fake},
                          chat_data={}, args=[], bot=FakeBot(), application=app)
    return ctx, store


def make_update(text="", user=OWNER, data=None):
    replies = []

    async def reply_text(t, **kw):
        replies.append((t, kw))

    async def answer(*a, **kw):
        replies.append(("<answer>", kw))

    async def edit_message_text(t, **kw):
        replies.append((t, kw))

    message = SimpleNamespace(text=text, reply_text=reply_text)
    query = SimpleNamespace(data=data, answer=answer, edit_message_text=edit_message_text) if data else None
    update = SimpleNamespace(effective_user=SimpleNamespace(id=user), effective_chat=SimpleNamespace(id=5),
                             effective_message=message, callback_query=query)
    return update, replies


async def call(handler, ctx, text="", args=(), user=OWNER, data=None):
    ctx.args = list(args)
    update, replies = make_update(text, user, data)
    await handler(update, ctx)
    return replies


def test_stranger_is_refused(tmp_path):
    ctx, _ = make_ctx(tmp_path, FakePaystack())
    replies = run(call(bot.cmd_debit, ctx, args=["30", "all"], user=999))
    assert replies[0][0] == "This bot is private."


def test_full_manual_flow(tmp_path):
    fake = FakePaystack({"0551234987": "success", "0201234567": "pay_offline"}, verify=("success",))
    ctx, store = make_ctx(tmp_path, fake)

    async def go():
        r = await call(bot.cmd_addwallet, ctx, args=["MoMo", "mtn", "0551234987"])
        assert "Saved wallet 'momo'" in r[0][0]
        r = await call(bot.cmd_addwallet, ctx, args=["tcash", "telecel", "+233201234567"])
        assert "Telecel Cash 020****567" in r[0][0]
        r = await call(bot.cmd_addwallet, ctx, args=["all", "mtn", "0241234567"])
        assert "can't be 'all'" in r[0][0]

        # typing "30" offers buttons for each wallet plus "all"
        r = await call(bot.on_text, ctx, text="30")
        markup = r[0][1]["reply_markup"]
        datas = [row[0].callback_data for row in markup.inline_keyboard]
        assert datas == ["debit:3000:momo", "debit:3000:tcash", "debit:3000:*all", "cancel"]

        # pressing "All wallets"
        r = await call(bot.on_button, ctx, data="debit:3000:*all")
        assert "starting" in r[-1][0]
        await ctx.application.drain()

    run(go())
    sent = "\n".join(ctx.bot.sent)
    assert "✅ GH₵30.00 debited from momo" in sent
    assert "📲 Approve the GH₵30.00 prompt on 020****567" in sent
    assert "✅ GH₵30.00 debited from tcash" in sent
    assert [c["provider"] for c in fake.charges] == ["mtn", "vod"]
    r = run(call(bot.cmd_history, ctx))
    assert r[0][0].count("✅") == 2


def test_otp_flow_and_cancel(tmp_path):
    fake = FakePaystack("send_otp", verify=("success",), otp_status="pay_offline")
    ctx, store = make_ctx(tmp_path, fake)

    async def go():
        await call(bot.cmd_addwallet, ctx, args=["tcash", "telecel", "0201234567"])
        await call(bot.cmd_debit, ctx, args=["30", "tcash"])
        await ctx.application.drain()
        assert ctx.chat_data["awaiting_otp"]
        await call(bot.on_text, ctx, text="123456")
        await ctx.application.drain()
        # second debit needing a code, then cancelled
        await call(bot.cmd_debit, ctx, args=["20", "tcash"])
        await ctx.application.drain()
        r = await call(bot.cmd_cancel, ctx)
        assert "Stopped waiting" in r[0][0]

    run(go())
    assert fake.otps[0][1] == "123456"
    assert any("✅ GH₵30.00 debited from tcash" in s for s in ctx.bot.sent)
    statuses = [r["status"] for r in store.recent_charges()]
    assert statuses == ["failed", "success"]


def test_limit_refusal_message(tmp_path):
    ctx, _ = make_ctx(tmp_path, FakePaystack())

    async def go():
        await call(bot.cmd_addwallet, ctx, args=["momo", "mtn", "0241234567"])
        await call(bot.cmd_debit, ctx, args=["600", "momo"])  # max per debit is GH₵500

    run(go())
    assert "🚫 Not debited" in ctx.bot.sent[0] and not ctx.application.tasks


def test_schedules_register_and_run(tmp_path):
    fake = FakePaystack("success")
    real_app = bot.build_application(make_config(tmp_path), paystack=fake)
    ctx, store = make_ctx(tmp_path, fake, real_app=real_app)
    ctx.application = SimpleNamespace(job_queue=real_app.job_queue, bot_data=real_app.bot_data,
                                      create_task=ctx.application.create_task,
                                      tasks=ctx.application.tasks, drain=ctx.application.drain)

    async def go():
        await call(bot.cmd_addwallet, ctx, args=["momo", "mtn", "0241234567"])
        r = await call(bot.cmd_schedule, ctx, args=["30", "momo", "weekly", "fri", "08:00"])
        assert "Schedule #1: GH₵30.00 from momo every Friday at 08:00" in r[0][0]
        r = await call(bot.cmd_schedule, ctx, args=["30", "nope", "daily", "08:00"])
        assert "No wallet called 'nope'" in r[0][0]
        r = await call(bot.cmd_schedules, ctx)
        assert "#1: GH₵30.00 from momo every Friday at 08:00" in r[0][0]
        jobs = real_app.job_queue.get_jobs_by_name("schedule-1")
        assert len(jobs) == 1

        # fire the job by hand
        job_ctx = SimpleNamespace(job=SimpleNamespace(data=1, schedule_removal=lambda: None),
                                  bot_data=ctx.bot_data, bot=ctx.bot, chat_data=ctx.chat_data,
                                  application=ctx.application)
        await bot.scheduled_debit(job_ctx)
        await ctx.application.drain()

        r = await call(bot.cmd_unschedule, ctx, args=["1"])
        assert "Stopped schedule #1" in r[0][0]
        assert not store.schedules()

    run(go())
    assert any("✅ GH₵30.00 debited from momo" in s for s in ctx.bot.sent)
    assert fake.charges[0]["metadata"]["source"] == "schedule#1"


def test_post_init_restores_saved_schedules(tmp_path):
    config = make_config(tmp_path)
    store = Store(config.db_path, config.tz)
    store.save_wallet("momo", "mtn", "0241234567")
    store.add_schedule(3000, "momo", "monthly", -1, "09:00", 5)
    store.add_schedule(3000, "all", "daily", None, "07:15", 5)
    app = bot.build_application(config, paystack=FakePaystack())

    async def go():
        for row in app.bot_data["store"].schedules():
            bot.register_job(app, row)
        return [j.name for j in app.job_queue.jobs()]

    names = run(go())
    assert sorted(names) == ["schedule-1", "schedule-2"]


def test_help_mentions_mode(tmp_path):
    assert "TEST mode" in bot.help_text(make_config(tmp_path))
    assert "LIVE mode" in bot.help_text(make_config(tmp_path, paystack_secret="sk_live_x"))
    assert format_ghs(123456) == "GH₵1,234.56"
