"""MongoDB storage: data survives restarts, one copy of the app sends charges, settings. Run: python -m pytest -q"""

import asyncio
import logging

import pytest
from fastapi.testclient import TestClient
from pymongo.errors import OperationFailure, ServerSelectionTimeoutError

import database
from bulk_queue import BulkQueue
from config import mongo_url
from parsing import parse_bulk_list
from test_bulk import Clock, FakePaystack, make_config, make_store, sign_in, statuses
from web import create_app

ATLAS = ("mongodb://<db_username>:<db_password>@quasiai-shard-00-00.uo3vp.mongodb.net:27017,"
         "quasiai-shard-00-01.uo3vp.mongodb.net:27017/?ssl=true&replicaSet=atlas-qsb9te-shard-0&authSource=admin")


def run(coro):
    return asyncio.run(coro)


def test_everything_survives_a_restart(tmp_path):
    config = make_config(tmp_path, public_base_url="https://pay.example.com")
    with TestClient(create_app(config, paystack=FakePaystack(), run_queue=False)) as client:
        sign_in(client)
        b = client.post("/api/batches", json={"text": "0241234567\n0201234567", "default_amount": "30"}).json()
        client.post("/api/settings", json={"prompt_provider": "paystack", "autodebit": False,
                                           "default_charge_by": "saved_first"})
        link = client.post("/api/cards/rotate-link").json()["signup_link"]

    # a redeploy: a brand-new app on the same database
    with TestClient(create_app(config, paystack=FakePaystack(), run_queue=False)) as client:
        sign_in(client)
        batches = client.get("/api/batches").json()
        assert [x["id"] for x in batches] == [b["id"]] and batches[0]["total"] == 2
        assert client.get("/api/settings").json()["settings"]["default_charge_by"] == "saved_first"
        assert client.get("/api/cards").json()["signup_link"] == link
        assert client.get(f"/api/public/save-card/{link.rsplit('/', 1)[1]}").status_code == 200
        # numbers keep counting up after a restart
        b2 = client.post("/api/batches", json={"text": "0551234987", "default_amount": "30"}).json()
        assert b2["id"] == b["id"] + 1


def test_only_one_copy_of_the_app_sends(tmp_path):
    """During a deploy Render runs the old and new app together: each customer is charged once."""
    config = make_config(tmp_path)
    store = make_store(config)
    rows = parse_bulk_list("\n".join(f"02412345{i:02d}" for i in range(6)), 3000, 50000).rows
    bid = store.create_batch("x", rows, 0, True)
    fake = FakePaystack()                       # both copies talk to the same Paystack
    old = BulkQueue(store.inner, fake, config, clock=Clock(), idle_sleep=0.001)
    new = BulkQueue(store.inner, fake, config, clock=Clock(), idle_sleep=0.001)
    old.send_interval = new.send_interval = 0.002

    async def go():
        tasks = [asyncio.create_task(old.run()), asyncio.create_task(new.run())]
        await asyncio.sleep(0.3)
        assert old.leading != new.leading        # exactly one holds the lease
        old.stop(); new.stop()
        await asyncio.gather(*tasks)

    run(go())
    sent = [c["reference"] for c in fake.charges]
    assert len(sent) == 6 and len(set(sent)) == 6
    assert set(statuses(store, bid).values()) == {"prompted"}


def test_lease_hand_over(tmp_path):
    store = make_store(make_config(tmp_path))
    assert store.lead("queue", "old", 30) and not store.lead("queue", "new", 30)
    assert store.lead("queue", "old", 30)        # renewing your own lease works
    store.release("queue", "old")                # the old copy shuts down cleanly...
    assert store.lead("queue", "new", 30)        # ...and the new one takes over at once
    assert not store.lead("queue", "old", 30)
    assert store.lead("queue", "stale", -1) is False


def test_a_claimed_charge_is_never_sent_again(tmp_path):
    config = make_config(tmp_path)
    store = make_store(config)
    bid = store.create_batch("x", parse_bulk_list("0241234567", 3000, 50000).rows, 0, True)
    fake = FakePaystack()
    queue = BulkQueue(store.inner, fake, config, clock=Clock(), idle_sleep=0.001)
    item = store.next_queued()
    run(queue.send(item))
    run(queue.send(item))                        # a stale copy of the same row
    assert len(fake.charges) == 1 and statuses(store, bid)["0241234567"] == "prompted"
    assert store.mark_sending(item["id"], 0) is False


def test_half_created_batch_is_hidden_and_never_charged(tmp_path):
    config = make_config(tmp_path)
    store = make_store(config)
    bid = store.create_batch("x", parse_bulk_list("0241234567", 3000, 50000).rows, 0, True)
    from mongo_fake import done
    done(store.inner._batches.update_one({"_id": bid}, {"$set": {"status": "creating"}}))
    assert store.next_queued() is None and store.batch(bid) is None
    assert store.batch_summaries() == []


def test_database_address_from_render_settings(monkeypatch):
    import config as config_module
    monkeypatch.setattr(config_module, "load_dotenv", lambda: None)
    for key, value in {"PAYSTACK_SECRET_KEY": "sk_test_x", "DASHBOARD_PASSWORD": "a-long-password",
                       "CHARGE_EMAIL": "b@x.com", "DATABASE_URL": ATLAS, "DB_USERNAME": "autodesk",
                       "DB_PASSWORD": "p@ss:w/rd"}.items():
        monkeypatch.setenv(key, value)
    c = config_module.load_web_config()
    assert c.database_name == "AutoDesk"
    assert c.database_url.startswith("mongodb://autodesk:p%40ss%3Aw%2Frd@quasiai-shard-00-00")
    assert "replicaSet=atlas-qsb9te-shard-0" in c.database_url

    monkeypatch.setenv("DATABASE_NAME", "AutoDesk  # the database")
    assert config_module.load_web_config().database_name == "AutoDesk"
    monkeypatch.setenv("DATABASE_NAME", "Auto Desk")
    with pytest.raises(SystemExit, match="DATABASE_NAME"):
        config_module.load_web_config()
    monkeypatch.delenv("DATABASE_NAME")

    monkeypatch.delenv("DB_PASSWORD")
    with pytest.raises(SystemExit, match="DB_PASSWORD"):
        config_module.load_web_config()
    monkeypatch.delenv("DATABASE_URL")
    with pytest.raises(SystemExit, match="DATABASE_URL"):
        config_module.load_web_config()


def test_mongo_url():
    assert mongo_url("mongodb://a:b@h/") == "mongodb://a:b@h/"
    assert mongo_url('"mongodb+srv://<username>:<password>@x.mongodb.net/"', "u", "p") == \
        "mongodb+srv://u:p@x.mongodb.net/"
    with pytest.raises(ValueError, match="mongodb://"):
        mongo_url("https://example.com")


def test_errors_are_explained_without_the_password(tmp_path):
    config = make_config(tmp_path, database_url="mongodb://autodesk:S3cret%40pw@h1:27017/?ssl=true")
    auth = database.explain(OperationFailure("bad auth : authentication failed S3cret@pw", code=18), config)
    assert "DB_PASSWORD" in auth and "S3cret" not in auth
    net = database.explain(ServerSelectionTimeoutError("h1:27017: timed out"), config)
    assert "Network Access" in net and "Outbound" in net


def test_app_stops_with_a_clear_message_when_mongodb_is_unreachable(tmp_path, monkeypatch, caplog):
    class Unreachable:
        def __getitem__(self, name):
            return self

        async def command(self, *args, **kwargs):
            raise ServerSelectionTimeoutError("quasiai-shard-00-00.uo3vp.mongodb.net:27017: timed out")

    monkeypatch.setattr(database, "connect", lambda config: (None, Unreachable()))
    app = create_app(make_config(tmp_path), paystack=FakePaystack(), run_queue=False)
    with caplog.at_level(logging.ERROR, logger="web"), pytest.raises(BaseException):
        with TestClient(app):
            pass
    assert "Network Access" in caplog.text
