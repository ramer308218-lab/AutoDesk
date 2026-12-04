"""Web dashboard for bulk debits: paste numbers, start a queue, watch results.

Run:  python web.py     then open http://127.0.0.1:8000  (settings come from .env; see README.md)
"""

import asyncio
import csv
import hashlib
import hmac
import html
import io
import json
import logging
import secrets
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, StreamingResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from typing import Literal

from pydantic import BaseModel, Field

from bulk_queue import BulkQueue
from bulk_store import BulkStore
from card_signup import CardSignups, SignupError, parse_card_import
from config import WebConfig, load_web_config
from parsing import NETWORK_NAMES, ParseError, format_ghs, parse_amount, parse_bulk_list
from paystack import Paystack

log = logging.getLogger("web")
STATIC = Path(__file__).resolve().parent / "static"
security = HTTPBasic()


class ListIn(BaseModel):
    text: str = Field(max_length=2_000_000)
    default_amount: str = ""
    skip_paid_hours: float = Field(24, ge=0, le=24 * 365)
    charge_by: Literal["momo", "card_first", "card_only"] = "momo"


class BatchIn(ListIn):
    name: str = Field("", max_length=80)
    start: bool = True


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
    color = "#157a4a" if ok else "#b3261e"
    body = f"""<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><title>{html.escape(title)}</title>
<style>body{{margin:0;font:16px/1.5 system-ui,-apple-system,"Segoe UI",Roboto,sans-serif;background:#f4f5f7;color:#1d232b}}
.box{{max-width:440px;margin:12vh auto;background:#fff;border:1px solid #e3e6ea;border-radius:12px;padding:28px;text-align:center}}
.icon{{font-size:40px;color:{color}}} h1{{font-size:20px;margin:8px 0}} p{{color:#4b5560}}</style></head>
<body><div class="box"><div class="icon">{"✓" if ok else "!"}</div><h1>{html.escape(title)}</h1>
<p>{html.escape(message)}</p><p style="font-size:13px">You can close this page.</p></div></body></html>"""
    return HTMLResponse(body, status_code=200 if ok else 400)


def create_app(config: WebConfig, paystack: Paystack | None = None, run_queue: bool = True) -> FastAPI:
    paystack = paystack or Paystack(config.paystack_secret)
    store = BulkStore(config.db_path, config.tz)
    queue = BulkQueue(store, paystack, config)
    signups = CardSignups(store, paystack, config)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        task = asyncio.create_task(queue.run()) if run_queue else None
        log.info("Dashboard ready in %s mode", "LIVE" if config.live else "TEST")
        yield
        queue.stop()
        if task:
            await asyncio.wait_for(task, timeout=10)
        await paystack.aclose()

    app = FastAPI(title="Auto-debit dashboard", lifespan=lifespan, docs_url=None, redoc_url=None)
    app.state.store, app.state.queue, app.state.signups = store, queue, signups

    def auth(credentials: HTTPBasicCredentials = Depends(security)) -> None:
        ok_user = secrets.compare_digest(credentials.username.encode(), config.dashboard_user.encode())
        ok_pass = secrets.compare_digest(credentials.password.encode(), config.dashboard_password.encode())
        if not (ok_user and ok_pass):
            raise HTTPException(401, "Wrong username or password", headers={"WWW-Authenticate": "Basic"})

    def read_list(body: ListIn):
        default = None
        if body.default_amount.strip():
            try:
                default = parse_amount(body.default_amount)
            except ParseError as exc:
                raise HTTPException(400, f"Default amount: {exc}")
        return parse_bulk_list(body.text, default, config.max_charge_pesewas)

    def summarize(parsed, skip_paid_hours: float, charge_by: str) -> dict:
        plan = store.plan(parsed.rows, skip_paid_hours, charge_by)
        to_charge = [(r, p) for r, p in zip(parsed.rows, plan) if p[0] == "queued"]
        networks = {}
        for r, p in to_charge:
            if p[1] == "momo":
                networks[NETWORK_NAMES[r.network]] = networks.get(NETWORK_NAMES[r.network], 0) + 1
        total = sum(r.amount_pesewas for r, _ in to_charge)
        return {
            "to_charge": len(to_charge),
            "total_pesewas": total,
            "total_text": format_ghs(total),
            "networks": networks,
            "by_card": sum(1 for _, p in to_charge if p[1] == "card"),
            "by_momo": sum(1 for _, p in to_charge if p[1] == "momo"),
            "no_card": sum(1 for p in plan if p[3] == "No saved card"),
            "already_paid": sum(1 for p in plan if (p[3] or "").startswith("Already paid")),
            "duplicates": len(parsed.duplicates),
            "duplicate_lines": [{"line": n, "phone": p} for n, p in parsed.duplicates[:200]],
            "errors": [{"line": n, "text": t[:120], "reason": r} for n, t, r in parsed.errors[:200]],
            "error_count": len(parsed.errors),
            "header_skipped": parsed.header_skipped,
        }

    def item_json(row, card_cache: dict) -> dict:
        method_text = "MoMo prompt"
        if row["method"] == "card":
            if row["card_id"] not in card_cache:
                card = store.card(row["card_id"]) if row["card_id"] else None
                card_cache[row["card_id"]] = card_label(card) if card else "Saved card"
            method_text = card_cache[row["card_id"]]
        return {
            "id": row["id"], "line": row["line"], "phone": row["phone"],
            "network": NETWORK_NAMES[row["network"]], "name": row["name"] or "",
            "method": row["method"], "method_text": method_text,
            "auth_url": row["auth_url"] if row["status"] == "action" else None,
            "amount_text": format_ghs(row["amount_pesewas"]), "status": row["status"],
            "message": row["message"] or "", "reference": row["reference"],
            "attempt": row["attempt"], "updated_at": row["updated_at"],
        }

    def summary_json(s: dict) -> dict:
        return {**s, "total_text": format_ghs(s["total_pesewas"]), "paid_text": format_ghs(s["paid_pesewas"])}

    def batch_or_404(batch_id: int):
        if not store.batch(batch_id):
            raise HTTPException(404, "No such batch")

    # --- pages & api ---------------------------------------------------------------------
    @app.get("/", dependencies=[Depends(auth)])
    async def index():
        return FileResponse(STATIC / "index.html")

    @app.get("/api/status", dependencies=[Depends(auth)])
    async def status():
        return {
            "live": config.live,
            "open_prompts": store.open_count(),
            "max_open_prompts": config.max_open_prompts,
            "send_per_minute": config.send_per_minute,
            "max_charge_text": format_ghs(config.max_charge_pesewas),
            "last_webhook": store.get_meta("last_webhook"),
            "saved_cards": store.cards(None, 1, 1)[1],
        }

    @app.post("/api/batches/preview", dependencies=[Depends(auth)])
    async def preview(body: ListIn):
        return summarize(read_list(body), body.skip_paid_hours, body.charge_by)

    @app.post("/api/batches", dependencies=[Depends(auth)])
    async def create_batch(body: BatchIn):
        parsed = read_list(body)
        summary = summarize(parsed, body.skip_paid_hours, body.charge_by)
        if summary["to_charge"] == 0:
            raise HTTPException(400, "No numbers left to charge")
        name = body.name.strip() or f"{summary['to_charge']} numbers"
        batch_id = store.create_batch(name, parsed.rows, body.skip_paid_hours, body.start, body.charge_by)
        log.info("Batch %s created: %s numbers, %s", batch_id, summary["to_charge"], summary["total_text"])
        return summary_json(store.batch_summaries(batch_id)[0])

    @app.get("/api/batches", dependencies=[Depends(auth)])
    async def list_batches():
        return [summary_json(s) for s in store.batch_summaries()]

    @app.get("/api/batches/{batch_id}", dependencies=[Depends(auth)])
    async def get_batch(batch_id: int, status: str = "", q: str = "", page: int = 1):
        batch_or_404(batch_id)
        rows, total = store.items(batch_id, status or None, q or None, page)
        cache: dict = {}
        return {"batch": summary_json(store.batch_summaries(batch_id)[0]),
                "items": [item_json(r, cache) for r in rows], "matching": total, "page": page, "per_page": 100}

    @app.post("/api/batches/{batch_id}/{action}", dependencies=[Depends(auth)])
    async def batch_action(batch_id: int, action: str):
        batch_or_404(batch_id)
        if action == "pause":
            store.set_batch_status(batch_id, "paused")
        elif action == "resume":
            store.set_batch_status(batch_id, "running")
        elif action == "cancel":
            store.set_batch_status(batch_id, "cancelled")
        elif action == "retry":
            count = store.retry_batch(batch_id)
            return {"requeued": count, "batch": summary_json(store.batch_summaries(batch_id)[0])}
        else:
            raise HTTPException(404, "Unknown action")
        return {"batch": summary_json(store.batch_summaries(batch_id)[0])}

    @app.get("/api/batches/{batch_id}/export.csv", dependencies=[Depends(auth)])
    async def export(batch_id: int):
        batch_or_404(batch_id)
        buffer = io.StringIO()
        writer = csv.writer(buffer)
        writer.writerow(["phone", "network", "method", "name", "amount_ghs", "status", "message",
                         "reference", "attempt", "updated_at"])
        for r in store.all_items(batch_id):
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
        store.set_meta("last_webhook", store._now_text())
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
            outcome = queue.on_charge_success(data)
            return {"ok": True, "outcome": outcome}
        return {"ok": True}

    # --- saved cards (dashboard) ---------------------------------------------------------
    @app.get("/api/cards", dependencies=[Depends(auth)])
    async def list_cards(q: str = "", page: int = 1):
        rows, total = store.cards(q or None, page)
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
            store.save_card(r["phone"], r["email"], r["name"], {"authorization_code": r["code"]},
                            "import", None, None)
        return {"imported": len(rows), "errors": errors[:200], "error_count": len(errors)}

    @app.post("/api/cards/rotate-link", dependencies=[Depends(auth)])
    async def rotate_link():
        if not config.public_base_url:
            raise HTTPException(400, "Set PUBLIC_BASE_URL in .env first")
        signups.rotate_link()
        return {"signup_link": signups.link()}

    @app.post("/api/cards/{card_id}/remove", dependencies=[Depends(auth)])
    async def remove_card(card_id: int):
        if not store.remove_card(card_id):
            raise HTTPException(404, "No such saved card")
        return {"ok": True}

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
          f"({'LIVE: real money' if config.live else 'TEST mode'})\n")
    uvicorn.run(create_app(config), host=config.host, port=config.port, log_level="warning")


if __name__ == "__main__":
    main()
