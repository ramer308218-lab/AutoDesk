"""Starting a debit, following it until it succeeds or fails, and spending limits."""

import asyncio
import logging
import sqlite3
import uuid
from dataclasses import dataclass

from config import Config
from parsing import PAYSTACK_PROVIDER, format_ghs
from paystack import Paystack, PaystackError
from storage import Store

log = logging.getLogger(__name__)

SUCCESS = "success"
FAILED = "failed"
NEEDS_OTP = "send_otp"
PENDING = "pending"
UNCONFIRMED = "unconfirmed"

PAYSTACK_FAILED = {"failed", "abandoned", "reversed"}


@dataclass
class ChargeResult:
    reference: str
    wallet: str
    status: str          # success | failed | send_otp | pending | unconfirmed
    message: str = ""


class ChargeService:
    def __init__(self, config: Config, store: Store, paystack: Paystack,
                 poll_interval: float = 10, poll_timeout: float = 240):
        self.config = config
        self.store = store
        self.paystack = paystack
        self.poll_interval = poll_interval
        self.poll_timeout = poll_timeout   # Paystack gives the wallet holder 180 s to approve

    def limit_problem(self, total_pesewas: int, per_charge_pesewas: int) -> str | None:
        """Returns a reason to refuse, or None if the debit is within the limits in .env."""
        if per_charge_pesewas > self.config.max_charge_pesewas:
            return (f"{format_ghs(per_charge_pesewas)} is above your per-debit limit of "
                    f"{format_ghs(self.config.max_charge_pesewas)} (MAX_CHARGE_GHS in .env).")
        used = self.store.total_today()
        if used + total_pesewas > self.config.daily_limit_pesewas:
            left = max(self.config.daily_limit_pesewas - used, 0)
            return (f"That would pass your daily limit of {format_ghs(self.config.daily_limit_pesewas)} "
                    f"(DAILY_LIMIT_GHS in .env). {format_ghs(left)} is left for today.")
        return None

    async def start(self, wallet: sqlite3.Row, amount_pesewas: int, source: str) -> ChargeResult:
        reference = f"abot_{uuid.uuid4().hex[:24]}"
        self.store.add_charge(reference, wallet, amount_pesewas, "started", source)
        try:
            data = await self.paystack.charge_mobile_money(
                email=self.config.charge_email,
                amount_pesewas=amount_pesewas,
                phone=wallet["phone"],
                provider=PAYSTACK_PROVIDER[wallet["network"]],
                reference=reference,
                metadata={"application": "autodesk", "wallet": wallet["name"], "source": source},
            )
        except PaystackError as exc:
            self.store.update_charge(reference, FAILED, str(exc))
            return ChargeResult(reference, wallet["name"], FAILED, str(exc))
        return self._from_charge_data(reference, wallet["name"], data)

    async def submit_otp(self, reference: str, otp: str) -> ChargeResult:
        charge = self.store.charge(reference)
        wallet_name = charge["wallet"] if charge else "?"
        try:
            data = await self.paystack.submit_otp(reference, otp)
        except PaystackError as exc:
            self.store.update_charge(reference, FAILED, str(exc))
            return ChargeResult(reference, wallet_name, FAILED, str(exc))
        return self._from_charge_data(reference, wallet_name, data)

    def _from_charge_data(self, reference: str, wallet_name: str, data: dict) -> ChargeResult:
        status = (data.get("status") or "").lower()
        message = data.get("display_text") or data.get("message") or data.get("gateway_response") or ""
        if status == SUCCESS:
            self.store.update_charge(reference, SUCCESS, message or "Approved")
            return ChargeResult(reference, wallet_name, SUCCESS, message)
        if status in PAYSTACK_FAILED:
            self.store.update_charge(reference, FAILED, message or status)
            return ChargeResult(reference, wallet_name, FAILED, message or status)
        if status == NEEDS_OTP:
            self.store.update_charge(reference, NEEDS_OTP, message)
            return ChargeResult(reference, wallet_name, NEEDS_OTP, message)
        # pay_offline (approve on phone), pending, ongoing, processing...
        self.store.update_charge(reference, PENDING, message)
        return ChargeResult(reference, wallet_name, PENDING, message)

    async def check(self, reference: str) -> ChargeResult:
        """Asks Paystack once for the latest status of a charge."""
        charge = self.store.charge(reference)
        wallet_name = charge["wallet"] if charge else "?"
        data = await self.paystack.verify(reference)
        status = (data.get("status") or "").lower()
        message = data.get("gateway_response") or data.get("message") or status
        if status == SUCCESS:
            self.store.update_charge(reference, SUCCESS, message)
            return ChargeResult(reference, wallet_name, SUCCESS, message)
        if status in PAYSTACK_FAILED:
            self.store.update_charge(reference, FAILED, message)
            return ChargeResult(reference, wallet_name, FAILED, message)
        return ChargeResult(reference, wallet_name, PENDING, message)

    async def wait_for_result(self, reference: str) -> ChargeResult:
        """Polls Paystack until the wallet holder approves, declines or lets the prompt expire."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.poll_timeout
        last = ChargeResult(reference, "?", PENDING)
        while loop.time() < deadline:
            await asyncio.sleep(self.poll_interval)
            try:
                last = await self.check(reference)
            except PaystackError as exc:   # e.g. not visible yet; keep trying until the deadline
                log.info("verify %s: %s", reference, exc)
                continue
            if last.status in (SUCCESS, FAILED):
                return last
        self.store.update_charge(reference, UNCONFIRMED, "No final answer from Paystack yet")
        last.status = UNCONFIRMED
        return last
