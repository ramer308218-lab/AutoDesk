"""Web dashboard for bulk debits: paste numbers, start a queue, watch results.

Run:  python web.py     then open http://127.0.0.1:8000  (settings come from .env; see README.md)
"""

import asyncio
import csv
import hashlib
import hmac

import httpx
import html
import io
import json
import logging
import secrets
import time
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, RedirectResponse, StreamingResponse
from typing import Literal
from urllib.parse import urlparse

from pydantic import BaseModel, Field

import database
from bulk_queue import BulkQueue
from bulk_store import BulkStore
from card_signup import CardSignups, SignupError, parse_card_import
from hubtel import Hubtel
from momo_signup import MomoSignupError, MomoSignups, momo_consent
from config import WebConfig, load_web_config
from parsing import NETWORK_NAMES, ParseError, format_ghs, parse_amount, parse_bulk_list
from paystack import Paystack

log = logging.getLogger("web")
STATIC = Path(__file__).resolve().parent / "static"

SESSION_COOKIE = "autodebit_session"
SHARED_REFRESH_S = 20         # how often settings and the sign-up link are re-read from the database
SESSION_HOURS = 12
MAX_FAILS_PER_IP = 8          # wrong passwords from one address within LOCK_MINUTES
MAX_FAILS_TOTAL = 40          # wrong passwords from everyone within LOCK_MINUTES
LOCK_MINUTES = 15


class ListIn(BaseModel):
    text: str = Field(max_length=2_000_000)
    default_amount: str = ""
    skip_paid_hours: float = Field(24, ge=0, le=24 * 365)
    charge_by: Literal["momo", "saved_first", "saved_only", "card_first", "card_only"] = "momo"


class BatchIn(ListIn):
    name: str = Field("", max_length=80)
    start: bool = True


class LoginIn(BaseModel):
    username: str = Field(max_length=200)
    password: str = Field(max_length=500)


class SettingsIn(BaseModel):
    prompt_provider: Literal["paystack", "hubtel"]
    autodebit: bool
    default_charge_by: Literal["momo", "saved_first", "saved_only"]


class MomoStartIn(BaseModel):
    name: str = Field("", max_length=80)
    phone: str = Field(max_length=30)
    network: str = Field("", max_length=20)
    consent: bool = False


class OtpIn(BaseModel):
    code: str = Field(max_length=12)


class CardImportIn(BaseModel):
    text: str = Field(max_length=2_000_000)


class SignupIn(BaseModel):
    name: str = Field("", max_length=80)
    phone: str = Field(max_length=30)
    email: str = Field(max_length=200)
    consent: bool = False


def card_label(card) -> str:
    kind = (card["card_type"] or "Card").strip().split(" ")[0].title()
    last4 = f" •••• {card['last4']}" if card["last4"] else ""
    return f"{kind}{last4}"


def result_page(title: str, message: str, ok: bool) -> HTMLResponse:
    color, soft = ("#1f9d63", "#e2f4ea") if ok else ("#e5484d", "#fde8e8")
    icon = ('<path d="M5 12.5l4.5 4.5L19 7.5"/>' if ok else '<path d="M12 7v6"/><path d="M12 17h.01"/>')
    body = f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><meta name="robots" content="noindex">
<title>{html.escape(title)}</title>
<link rel="stylesheet" href="/fonts/fonts.css">
<style>
body{{margin:0;font:16px/1.55 "Hanken Grotesk",system-ui,sans-serif;background:#f2f4f1;color:#13261f;-webkit-font-smoothing:antialiased}}
.box{{max-width:460px;margin:14vh auto 0;background:#fff;border:1px solid #dce3de;border-radius:22px;padding:34px 30px;text-align:center}}
.icon{{width:64px;height:64px;border-radius:50%;background:{soft};color:{color};display:grid;place-items:center;margin:0 auto 18px}}
h1{{font:750 28px/1.1 "Bricolage Grotesque","Hanken Grotesk",system-ui,sans-serif;letter-spacing:-.03em;margin:0 0 10px}}
p{{color:#5e6e66;margin:0 0 6px}} .close{{font-size:14px;margin-top:16px}}
@media (max-width:520px){{.box{{margin:0;border:none;border-radius:0;min-height:100vh;padding-top:22vh}}}}
</style></head>
<body><main class="box"><div class="icon"><svg width="30" height="30" viewBox="0 0 24 24" fill="none" stroke="currentColor"
stroke-width="2.6" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">{icon}</svg></div>
<h1>{html.escape(title)}</h1><p>{html.escape(message)}</p><p class="close">You can close this page now.</p></main></body></html>"""
    return HTMLResponse(body, status_code=200 if ok else 400)


def create_app(config: WebConfig, paystack: Paystack | None = None, hubtel: Hubtel | None = None,
               run_queue: bool = True) -> FastAPI:
    client, db = database.connect(config)
    paystack = paystack or Paystack(config.paystack_secret)
    if hubtel is None and config.hubtel_ready:
        hubtel = Hubtel(config.hubtel_api_id, config.hubtel_api_key, config.hubtel_account,
                        sandbox=config.hubtel_sandbox, proxy=config.hubtel_proxy)
    store = BulkStore(db, config.tz)
    defaults = {"prompt_provider": config.default_prompt_provider, "autodebit": config.default_autodebit,
                "default_charge_by": config.default_charge_by}
    shared = {"settings": dict(defaults)}     # Settings page choices, kept in the database

    def current_settings() -> dict:
        return shared["settings"]

    queue = BulkQueue(store, paystack, config, hubtel=hubtel, settings=current_settings)
    signups = CardSignups(store, paystack, config)
    momo = MomoSignups(store, hubtel, config)

    async def load_shared() -> None:
        """Re-reads what another copy of the app (or a restart) may have changed."""
        shared["settings"] = await store.settings(defaults)
        await signups.load_link()

    async def refresh_shared():
        while not queue._stop.is_set():
            await queue._sleep(SHARED_REFRESH_S)
            try:
                await load_shared()
            except Exception:
                log.exception("couldn't re-read settings from the database")

    async def sweep_approvals():
        while not queue._stop.is_set():
            if queue.leading:                  # one copy of the app is enough
                try:
                    await momo.sweep()
                except Exception:
                    log.exception("approval sweep failed")
            await queue._sleep(60)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        try:
            await store.init()
            await load_shared()
        except Exception as exc:
            message = database.explain(exc, config)
            log.error(message)
            raise RuntimeError(message) from None      # Render marks the deploy failed; the old one keeps running
        log.info("Connected to MongoDB database %s", config.database_name)
        tasks = []
        if run_queue:
            tasks = [asyncio.create_task(t) for t in (queue.run(), sweep_approvals(), refresh_shared())]
        log.info("Dashboard ready in %s mode; MoMo prompts via %s", "LIVE" if config.live else "TEST",
                 queue.prompt_provider())
        yield
        queue.stop()
        if tasks:
            await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=15)
        await paystack.aclose()
        if hubtel:
            await hubtel.aclose()
        if client is not None:
            await client.close()

    app = FastAPI(title="Auto-debit dashboard", lifespan=lifespan, docs_url=None, redoc_url=None)
    app.state.store, app.state.queue, app.state.signups, app.state.momo = store, queue, signups, momo
    app.mount("/fonts", StaticFiles(directory=STATIC / "fonts"), name="fonts")   # public: font files only

    # --- sign-in sessions ---------------------------------------------------------------
    # The cookie is signed with a key derived from your secrets, so changing DASHBOARD_PASSWORD
    # (or the Paystack key) signs everyone out.
    session_key = hashlib.sha256(
        f"{config.paystack_secret}|{config.dashboard_user}|{config.dashboard_password}".encode()).digest()
    failures: dict[str, list[float]] = {}

    def make_session() -> str:
        payload = f"{int(time.time() + SESSION_HOURS * 3600)}.{secrets.token_urlsafe(9)}"
        signature = hmac.new(session_key, payload.encode(), hashlib.sha256).hexdigest()
        return f"{payload}.{signature}"

    def signed_in(request: Request) -> bool:
        try:
            expires, nonce, signature = request.cookies.get(SESSION_COOKIE, "").split(".")
            expected = hmac.new(session_key, f"{expires}.{nonce}".encode(), hashlib.sha256).hexdigest()
            return hmac.compare_digest(signature, expected) and int(expires) > time.time()
        except ValueError:
            return False

    def same_site(request: Request) -> bool:
        origin = request.headers.get("origin")
        return not origin or urlparse(origin).netloc == request.headers.get("host")

    def auth(request: Request) -> None:
        if request.method not in ("GET", "HEAD") and not same_site(request):
            raise HTTPException(403, "Request from another site blocked")
        if not signed_in(request):
            raise HTTPException(401, "Please sign in")

    def recent_failures(key: str) -> list[float]:
        cutoff = time.time() - LOCK_MINUTES * 60
        failures[key] = [t for t in failures.get(key, []) if t > cutoff]
        return failures[key]

    def read_list(body: ListIn):
        default = None
        if body.default_amount.strip():
            try:
                default = parse_amount(body.default_amount)
            except ParseError as exc:
                raise HTTPException(400, f"Default amount: {exc}")
        return parse_bulk_list(body.text, default, config.max_charge_pesewas)

    async def summarize(parsed, skip_paid_hours: float, charge_by: str) -> dict:
        plan = await store.plan(parsed.rows, skip_paid_hours, charge_by, queue.autodebit_on())
        to_charge = [(r, p) for r, p in zip(parsed.rows, plan) if p.status == "queued"]
        networks = {}
        for r, p in to_charge:
            if p.method == "momo":
                networks[NETWORK_NAMES[r.network]] = networks.get(NETWORK_NAMES[r.network], 0) + 1
        total = sum(r.amount_pesewas for r, _ in to_charge)
        return {
            "to_charge": len(to_charge),
            "total_pesewas": total,
            "total_text": format_ghs(total),
            "networks": networks,
            "prompt_provider": queue.prompt_provider(),
            "by_card": sum(1 for _, p in to_charge if p.method == "card"),
            "by_mandate": sum(1 for _, p in to_charge if p.method == "mandate"),
            "by_momo": sum(1 for _, p in to_charge if p.method == "momo"),
            "no_saved": sum(1 for p in plan if p.message == "No saved payment"),
            "already_paid": sum(1 for p in plan if (p.message or "").startswith("Already paid")),
            "duplicates": len(parsed.duplicates),
            "duplicate_lines": [{"line": n, "phone": p} for n, p in parsed.duplicates[:200]],
            "errors": [{"line": n, "text": t[:120], "reason": r} for n, t, r in parsed.errors[:200]],
            "error_count": len(parsed.errors),
            "header_skipped": parsed.header_skipped,
        }

    async def item_json(row, card_cache: dict) -> dict:
        method_text = "MoMo prompt"
        if row["method"] == "mandate":
            method_text = "MoMo auto-debit"
        elif row["method"] == "card":
            if row["card_id"] not in card_cache:
                card = await store.card(row["card_id"]) if row["card_id"] else None
                card_cache[row["card_id"]] = card_label(card) if card else "Saved card"
            method_text = card_cache[row["card_id"]]
        return {
            "id": row["id"], "line": row["line"], "phone": row["phone"],
            "network": NETWORK_NAMES[row["network"]], "name": row["name"] or "",
            "method": row["method"], "method_text": method_text, "provider": row["provider"] or "",
            "auth_url": row["auth_url"] if row["status"] == "action" else None,
            "amount_text": format_ghs(row["amount_pesewas"]), "status": row["status"],
            "message": row["message"] or "", "reference": row["reference"],
            "attempt": row["attempt"], "updated_at": row["updated_at"],
        }

    def summary_json(s: dict) -> dict:
        return {**s, "total_text": format_ghs(s["total_pesewas"]), "paid_text": format_ghs(s["paid_pesewas"])}

    async def batch_or_404(batch_id: int):
        if not await store.batch(batch_id):
            raise HTTPException(404, "No such batch")

    # --- pages & api ---------------------------------------------------------------------
    @app.get("/healthz")
    async def healthz():
        """For Render's health check: no password, no data."""
        return {"ok": True}

    @app.get("/")
    async def index(request: Request):
        if not signed_in(request):
            return RedirectResponse("/login", status_code=303)
        return FileResponse(STATIC / "index.html", headers={"Cache-Control": "no-store"})

    @app.get("/login")
    async def login_page(request: Request):
        if signed_in(request):
            return RedirectResponse("/", status_code=303)
        page = (STATIC / "login.html").read_text(encoding="utf-8")
        page = page.replace("{{BUSINESS}}", html.escape(config.business_name))
        page = page.replace("{{MODE}}", "live" if config.live else "test")
        return HTMLResponse(page, headers={"Cache-Control": "no-store"})

    @app.post("/api/login")
    async def login(body: LoginIn, request: Request):
        if not same_site(request):
            raise HTTPException(403, "Request from another site blocked")
        ip = request.client.host if request.client else "?"
        mine, everyone = recent_failures(ip), recent_failures("*")
        if len(mine) >= MAX_FAILS_PER_IP or len(everyone) >= MAX_FAILS_TOTAL:
            wait = max(1, int((min(mine or everyone) + LOCK_MINUTES * 60 - time.time()) // 60) + 1)
            raise HTTPException(429, f"Too many wrong attempts. Try again in {wait} minute{'s' if wait > 1 else ''}.")
        ok_user = secrets.compare_digest(body.username.strip().lower().encode(),
                                         config.dashboard_user.strip().lower().encode())
        ok_pass = secrets.compare_digest(body.password.encode(), config.dashboard_password.encode())
        if not (ok_user and ok_pass):
            mine.append(time.time())
            everyone.append(time.time())
            log.warning("Failed sign-in from %s", ip)
            raise HTTPException(401, "Wrong username or password")
        failures.pop(ip, None)
        response = JSONResponse({"ok": True})
        response.set_cookie(SESSION_COOKIE, make_session(), max_age=SESSION_HOURS * 3600, httponly=True,
                            samesite="lax", secure=request.url.scheme == "https", path="/")
        log.info("Signed in from %s", ip)
        return response

    @app.post("/api/logout")
    async def logout():
        response = JSONResponse({"ok": True})
        response.delete_cookie(SESSION_COOKIE, path="/")
        return response

    @app.get("/api/status", dependencies=[Depends(auth)])
    async def status():
        return {
            "live": config.live,
            "open_prompts": await store.open_count(),
            "max_open_prompts": config.max_open_prompts,
            "send_per_minute": config.send_per_minute,
            "max_charge_text": format_ghs(config.max_charge_pesewas),
            "last_webhook": await store.get_meta("last_webhook"),
            "saved_cards": (await store.cards(None, 1, 1))[1],
            "saved_mandates": (await store.mandates(None, 1, 1))[1],
            "prompt_provider": queue.prompt_provider(),
            "autodebit": queue.autodebit_on(),
            "default_charge_by": current_settings()["default_charge_by"],
        }

    @app.post("/api/batches/preview", dependencies=[Depends(auth)])
    async def preview(body: ListIn):
        return await summarize(read_list(body), body.skip_paid_hours, body.charge_by)

    @app.post("/api/batches", dependencies=[Depends(auth)])
    async def create_batch(body: BatchIn):
        parsed = read_list(body)
        summary = await summarize(parsed, body.skip_paid_hours, body.charge_by)
        if summary["to_charge"] == 0:
            raise HTTPException(400, "No numbers left to charge")
        if not body.name.strip():
            now = datetime.now(config.tz)
            name = f"Collection {now.day} {now:%b}, {now:%H:%M}"
        else:
            name = body.name.strip()
        batch_id = await store.create_batch(name, parsed.rows, body.skip_paid_hours, body.start, body.charge_by,
                                      queue.autodebit_on())
        log.info("Batch %s created: %s numbers, %s", batch_id, summary["to_charge"], summary["total_text"])
        return summary_json((await store.batch_summaries(batch_id))[0])

    @app.get("/api/batches", dependencies=[Depends(auth)])
    async def list_batches():
        return [summary_json(s) for s in await store.batch_summaries()]

    @app.get("/api/batches/{batch_id}", dependencies=[Depends(auth)])
    async def get_batch(batch_id: int, status: str = "", q: str = "", page: int = 1):
        await batch_or_404(batch_id)
        rows, total = await store.items(batch_id, status or None, q or None, page)
        cache: dict = {}
        return {"batch": summary_json((await store.batch_summaries(batch_id))[0]),
                "items": [await item_json(r, cache) for r in rows], "matching": total, "page": page, "per_page": 100}

    @app.post("/api/batches/{batch_id}/{action}", dependencies=[Depends(auth)])
    async def batch_action(batch_id: int, action: str):
        await batch_or_404(batch_id)
        if action == "pause":
            await store.set_batch_status(batch_id, "paused")
        elif action == "resume":
            await store.set_batch_status(batch_id, "running")
        elif action == "cancel":
            await store.set_batch_status(batch_id, "cancelled")
        elif action == "retry":
            count = await store.retry_batch(batch_id)
            return {"requeued": count, "batch": summary_json((await store.batch_summaries(batch_id))[0])}
        else:
            raise HTTPException(404, "Unknown action")
        return {"batch": summary_json((await store.batch_summaries(batch_id))[0])}

    @app.post("/api/items/{item_id}/check", dependencies=[Depends(auth)])
    async def check_item(item_id: int):
        """Asks Paystack/Hubtel directly about one charge, and fixes the record if it was paid."""
        item = await store.item(item_id)
        if not item:
            raise HTTPException(404, "No such customer row")
        answer = await queue.inspect(item)
        answer["key_hint"] = config.paystack_secret[-4:]
        answer["live"] = config.live
        answer["item"] = await item_json(await store.item(item_id), {})
        return answer

    @app.get("/api/batches/{batch_id}/export.csv", dependencies=[Depends(auth)])
    async def export(batch_id: int):
        await batch_or_404(batch_id)
        buffer = io.StringIO()
        writer = csv.writer(buffer)
        writer.writerow(["phone", "network", "method", "name", "amount_ghs", "status", "message",
                         "reference", "attempt", "updated_at"])
        for r in await store.all_items(batch_id):
            writer.writerow([r["phone"], NETWORK_NAMES[r["network"]], r["method"], r["name"] or "",
                             f"{r['amount_pesewas'] / 100:.2f}", r["status"], r["message"] or "",
                             r["reference"], r["attempt"], r["updated_at"]])
        return StreamingResponse(
            iter([buffer.getvalue()]), media_type="text/csv",
            headers={"Content-Disposition": f'attachment; filename="batch-{batch_id}.csv"'})

    # --- paystack webhook (no password: verified by signature instead) -------------------
    @app.post("/paystack/webhook")
    async def webhook(request: Request):
        raw = await request.body()
        expected = hmac.new(config.paystack_secret.encode(), raw, hashlib.sha512).hexdigest()
        if not hmac.compare_digest(request.headers.get("x-paystack-signature", ""), expected):
            raise HTTPException(401, "Bad signature")
        try:
            event = json.loads(raw or b"{}")
        except ValueError:
            raise HTTPException(400, "Body is not JSON")
        await store.set_meta("last_webhook", store._now_text())
        if event.get("event") == "charge.success" and isinstance(event.get("data"), dict):
            data = event["data"]
            metadata = data.get("metadata")
            if isinstance(metadata, str):
                try:
                    metadata = json.loads(metadata)
                except ValueError:
                    metadata = {}
            if isinstance(metadata, dict) and metadata.get("purpose") == "save-card":
                ok, _ = await signups.complete(data.get("reference") or "", data)
                return {"ok": True, "outcome": "card saved" if ok else "card not saved"}
            outcome = await queue.on_charge_success(data)
            return {"ok": True, "outcome": outcome}
        return {"ok": True}

    # --- saved cards (dashboard) ---------------------------------------------------------
    @app.get("/api/cards", dependencies=[Depends(auth)])
    async def list_cards(q: str = "", page: int = 1):
        rows, total = await store.cards(q or None, page)
        return {
            "signup_link": signups.link(),
            "verify_amount_text": format_ghs(config.card_verify_pesewas),
            "refund_verify": config.card_refund_verify,
            "total": total, "page": page, "per_page": 100,
            "cards": [{
                "id": r["id"], "phone": r["phone"], "email": r["email"], "name": r["name"] or "",
                "card": card_label(r), "bank": r["bank"] or "",
                "expiry": f"{r['exp_month']}/{str(r['exp_year'])[-2:]}" if r["exp_month"] and r["exp_year"] else "",
                "source": r["source"], "saved_at": r["created_at"],
            } for r in rows],
        }

    @app.post("/api/cards/import", dependencies=[Depends(auth)])
    async def import_cards(body: CardImportIn):
        rows, errors = parse_card_import(body.text)
        for r in rows:
            await store.save_card(r["phone"], r["email"], r["name"], {"authorization_code": r["code"]},
                            "import", None, None)
        return {"imported": len(rows), "errors": errors[:200], "error_count": len(errors)}

    @app.post("/api/cards/rotate-link", dependencies=[Depends(auth)])
    async def rotate_link():
        if not config.public_base_url:
            raise HTTPException(400, "Set PUBLIC_BASE_URL in .env first")
        await signups.rotate_link()
        return {"signup_link": signups.link()}

    @app.post("/api/cards/{card_id}/remove", dependencies=[Depends(auth)])
    async def remove_card(card_id: int):
        if not await store.remove_card(card_id):
            raise HTTPException(404, "No such saved card")
        return {"ok": True}

    # --- settings ------------------------------------------------------------------------
    def settings_json() -> dict:
        saved = current_settings()
        base = config.public_base_url
        return {
            "settings": saved,
            "effective": {"prompt_provider": queue.prompt_provider(), "autodebit": queue.autodebit_on()},
            "paystack": {"ready": True, "live": config.live, "key_hint": config.paystack_secret[-4:]},
            "hubtel": {"ready": hubtel is not None, "missing": config.hubtel_missing,
                       "sandbox": config.hubtel_sandbox, "proxy": bool(config.hubtel_proxy)},
            "urls": {
                "hubtel_callback": f"{base}/hubtel/callback" if base else None,
                "hubtel_preapproval_callback": f"{base}/hubtel/preapproval-callback" if base else None,
                "paystack_webhook": f"{base}/paystack/webhook" if base else None,
            },
            "persistent": True,                        # kept in MongoDB
            "database": config.database_name,
        }

    @app.get("/api/settings", dependencies=[Depends(auth)])
    async def get_settings():
        return settings_json()

    @app.post("/api/settings", dependencies=[Depends(auth)])
    async def save_settings(body: SettingsIn):
        if body.prompt_provider == "hubtel" and hubtel is None:
            raise HTTPException(400, "Hubtel isn't set up on the server yet. Add " +
                                ", ".join(config.hubtel_missing) + " and redeploy.")
        if body.autodebit and hubtel is None:
            raise HTTPException(400, "MoMo auto-debit needs Hubtel. Add " + ", ".join(config.hubtel_missing) +
                                " and redeploy.")
        await store.save_settings(body.model_dump())
        shared["settings"] = await store.settings(defaults)
        log.info("Settings changed: %s", body.model_dump())
        return settings_json()

    @app.get("/api/settings/server-ip", dependencies=[Depends(auth)])
    async def server_ip():
        """The address Hubtel sees, for its IP allowlist (through HUBTEL_PROXY_URL if set)."""
        try:
            async with httpx.AsyncClient(timeout=10, proxy=config.hubtel_proxy or None) as client:
                ip = (await client.get("https://api.ipify.org", params={"format": "json"})).json()["ip"]
        except Exception as exc:
            raise HTTPException(502, f"Couldn't look up the server's address ({exc.__class__.__name__})")
        return {"ip": ip, "via_proxy": bool(config.hubtel_proxy)}

    # --- saved MoMo (auto-debit approvals) --------------------------------------------------
    def momo_link() -> str | None:
        if hubtel is None or not config.public_base_url:
            return None
        return f"{config.public_base_url}/save-momo/{signups.link_token()}"

    @app.get("/api/mandates", dependencies=[Depends(auth)])
    async def list_mandates(q: str = "", page: int = 1):
        rows, total = await store.mandates(q or None, page)
        return {
            "available": hubtel is not None, "enabled": queue.autodebit_on(), "link": momo_link(),
            "total": total, "page": page, "per_page": 100,
            "mandates": [{"id": r["id"], "phone": r["phone"], "name": r["name"] or "",
                          "network": NETWORK_NAMES.get(r["network"], r["network"]), "status": r["status"],
                          "message": r["message"] or "", "saved_at": r["approved_at"] or r["created_at"]}
                         for r in rows],
        }

    @app.post("/api/mandates/{mandate_id}/remove", dependencies=[Depends(auth)])
    async def remove_mandate(mandate_id: int):
        try:
            return {"ok": True, "message": await momo.cancel(mandate_id)}
        except MomoSignupError as exc:
            raise HTTPException(404, str(exc))

    # --- customer MoMo auto-debit sign-up (public, protected by the secret link) -------------
    def momo_token_ok(token: str) -> bool:
        return momo_link() is not None and queue.autodebit_on() and signups.valid_token(token)

    @app.get("/save-momo/{token}")
    async def save_momo_page(token: str):
        if not momo_token_ok(token):
            return result_page("Link not valid", "This auto-debit link isn't active. Ask the business for a new one.",
                               ok=False)
        return FileResponse(STATIC / "save-momo.html")

    @app.get("/api/public/save-momo/{token}")
    async def save_momo_info(token: str):
        if not momo_token_ok(token):
            raise HTTPException(404, "Link not valid")
        return {"business": config.business_name, "consent": momo_consent(config), "sandbox": config.hubtel_sandbox}

    @app.post("/api/public/save-momo/{token}")
    async def save_momo_start(token: str, body: MomoStartIn, request: Request):
        if not momo_token_ok(token):
            raise HTTPException(404, "Link not valid")
        try:
            return await momo.start(body.name, body.phone, body.network, body.consent,
                                    request.client.host if request.client else "?")
        except MomoSignupError as exc:
            raise HTTPException(400, str(exc))

    @app.get("/api/public/save-momo/{token}/{reference}")
    async def save_momo_status(token: str, reference: str):
        if not momo_token_ok(token):
            raise HTTPException(404, "Link not valid")
        try:
            return await momo.refresh(reference)
        except MomoSignupError as exc:
            raise HTTPException(404, str(exc))

    @app.post("/api/public/save-momo/{token}/{reference}/otp")
    async def save_momo_otp(token: str, reference: str, body: OtpIn):
        if not momo_token_ok(token):
            raise HTTPException(404, "Link not valid")
        try:
            return await momo.verify_otp(reference, body.code)
        except MomoSignupError as exc:
            raise HTTPException(400, str(exc))

    # --- Hubtel callbacks (public; never trusted on their own) --------------------------------
    async def read_json(request: Request) -> dict:
        try:
            body = await request.json()
        except ValueError:
            return {}
        return body if isinstance(body, dict) else {}

    @app.post("/hubtel/callback")
    async def hubtel_callback(request: Request):
        payload = await read_json(request)
        outcome = await queue.on_hubtel_callback(payload)     # only a hint; the status check decides
        await store.set_meta("last_hubtel_callback", store._now_text())
        return {"ok": True, "outcome": outcome}

    @app.post("/hubtel/preapproval-callback")
    async def hubtel_preapproval_callback(request: Request):
        payload = await read_json(request)
        reference = str(payload.get("ClientReferenceId") or payload.get("clientReferenceId") or "")
        if await store.mandate_by_reference(reference):
            asyncio.create_task(momo.refresh(reference))  # confirm with Hubtel's status check
            return {"ok": True, "outcome": "checking"}
        return {"ok": True, "outcome": "not ours"}

    # --- customer card sign-up (public, protected by the secret link) ---------------------
    @app.get("/save-card/{token}")
    async def save_card_page(token: str):
        if not signups.valid_token(token):
            return result_page("Link not valid", "This card sign-up link is not valid any more. "
                                                 "Please ask for a new one.", ok=False)
        return FileResponse(STATIC / "save-card.html")

    @app.get("/api/public/save-card/{token}")
    async def save_card_info(token: str):
        if not signups.valid_token(token):
            raise HTTPException(404, "Link not valid")
        return {"business": config.business_name, "consent": config.consent_text,
                "verify_amount_text": format_ghs(config.card_verify_pesewas),
                "refund": config.card_refund_verify, "live": config.live}

    @app.post("/api/public/save-card/{token}")
    async def save_card_start(token: str, body: SignupIn):
        if not signups.valid_token(token):
            raise HTTPException(404, "Link not valid")
        try:
            url = await signups.start(body.name, body.phone, body.email, body.consent)
        except SignupError as exc:
            raise HTTPException(400, str(exc))
        return {"authorization_url": url}

    @app.get("/card/callback")
    async def card_callback(reference: str = "", trxref: str = ""):
        ok, message = await signups.complete(reference or trxref)
        return result_page("Card saved" if ok else "Card not saved", message, ok)

    return app


def main() -> None:
    import uvicorn

    logging.basicConfig(format="%(asctime)s %(levelname)s %(name)s: %(message)s", level=logging.INFO)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    config = load_web_config()
    print(f"\n  Dashboard: http://{config.host}:{config.port}   "
          f"({'LIVE: real money' if config.live else 'TEST mode'})\n", flush=True)
    # proxy_headers: Render (or nginx/Caddy) sits in front and terminates https
    uvicorn.run(create_app(config), host=config.host, port=config.port, log_level="warning",
                proxy_headers=True, forwarded_allow_ips="*")


if __name__ == "__main__":
    main()
