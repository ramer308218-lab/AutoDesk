"""The queue that charges a list of customers and follows each charge to the end.

Each customer is charged one of three ways:
  * momo     a MoMo PIN prompt, sent through Paystack or Hubtel (chosen on the Settings page)
  * card     a saved card, charged through Paystack with no prompt
  * mandate  MoMo auto-debit: a wallet the customer pre-approved with Hubtel, charged with no prompt

How it avoids charging anyone twice
  * a number can appear only once per batch (duplicates are dropped when you paste the list)
  * a number never gets a new charge while it has an open one in any batch
  * numbers paid in the last N hours can be skipped when a batch is created
  * every attempt has its own unique reference; Paystack and Hubtel both refuse a reused one
  * if a send fails in a way where the provider may still have acted (network drop), the charge
    is checked, never blindly re-sent
  * "Retry failed" only touches failed/expired numbers, and before re-sending it asks the provider
    of the earlier attempt whether it was paid after all
  * provider callbacks are only hints: a payment is marked paid only after the provider's own
    status check says so
  * a second payment for an already-paid number is flagged so you can refund it
"""

import asyncio
import logging
import re
import time

from bulk_store import BulkStore
from config import WebConfig
from hubtel import Hubtel, HubtelError
from parsing import PAYSTACK_PROVIDER, format_ghs
from paystack import Paystack, PaystackError

log = logging.getLogger("bulk")

PROMPT_WINDOW_S = 180        # Paystack gives the customer this long to approve
FIRST_CHECK_AFTER_S = 25
CHECK_EVERY_S = 20
ACTION_CHECK_EVERY_S = 300   # card waiting for the customer's bank check: look every 5 minutes
HUBTEL_FIRST_CHECK_S = 40    # Hubtel usually calls back within ~30 s; its status check is the backstop
HUBTEL_CHECK_EVERY_S = 45
HUBTEL_MIN_TIMEOUT_S = 330   # Hubtel prompts expire after about 5 minutes


class BulkQueue:
    def __init__(self, store: BulkStore, paystack: Paystack, config: WebConfig, hubtel: Hubtel | None = None,
                 settings=None, clock=time.time, idle_sleep: float = 1.0):
        self.store = store
        self.paystack = paystack
        self.hubtel = hubtel
        self.config = config
        self.settings = settings or (lambda: {"prompt_provider": "paystack", "autodebit": False})
        self.clock = clock
        self.idle_sleep = idle_sleep
        self.send_interval = 60 / config.send_per_minute
        self._stop = asyncio.Event()

    # --- lifecycle -----------------------------------------------------------------------
    async def run(self) -> None:
        await self.recover()
        await asyncio.gather(self._send_loop(), self._check_loop())

    def stop(self) -> None:
        self._stop.set()

    async def _sleep(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self._stop.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            pass

    async def recover(self) -> None:
        """After a restart, anything left 'sending' may or may not have reached the provider: check it."""
        for item in self.store.items_in("sending"):
            self.store.mark_prompted(item["id"], "Checking after restart", self.clock())

    # --- choices -------------------------------------------------------------------------
    def prompt_provider(self) -> str:
        wanted = self.settings().get("prompt_provider", "paystack")
        return "hubtel" if wanted == "hubtel" and self.hubtel else "paystack"

    def autodebit_on(self) -> bool:
        return bool(self.hubtel) and bool(self.settings().get("autodebit"))

    def email_for(self, item) -> str:
        if item["email"]:
            return item["email"]
        if self.config.customer_email_domain:
            return f"{item['phone']}@{self.config.customer_email_domain}"
        return self.config.charge_email

    def description(self) -> str:
        # Hubtel asks for no special characters in the description
        text = re.sub(r"[^A-Za-z0-9 ]+", " ", f"{self.config.business_name} payment")
        return re.sub(r"\s+", " ", text).strip()[:60] or "Payment"

    # --- sending -------------------------------------------------------------------------
    async def _send_loop(self) -> None:
        while not self._stop.is_set():
            try:
                if self.store.open_count() >= self.config.max_open_prompts:
                    await self._sleep(self.idle_sleep)
                    continue
                item = self.store.next_queued()
                if item is None:
                    self.store.close_finished_batches()
                    await self._sleep(self.idle_sleep)
                    continue
                await self.send(item)
            except Exception:
                log.exception("send loop error")
            await self._sleep(self.send_interval)

    async def send(self, item) -> None:
        if item["prev_reference"] and await self._earlier_attempt_paid(item):
            return
        if item["method"] == "card":
            await self._send_card(item)
        elif item["method"] == "mandate":
            if not self.autodebit_on():
                self.store.finish(item["id"], "failed", "MoMo auto-debit is turned off in Settings")
                return
            mandate = self.store.approved_mandate(item["phone"])
            if mandate is None:
                self.store.finish(item["id"], "failed", "No active MoMo auto-debit approval for this number")
                return
            await self._send_hubtel(item, debit=True, network=mandate["network"])
        elif self.prompt_provider() == "hubtel":
            await self._send_hubtel(item, debit=False, network=item["network"])
        else:
            await self._send_paystack_prompt(item)

    def _metadata(self, item, **extra) -> dict:
        return {"source": "bulk-debit", "batch_id": item["batch_id"], "phone": item["phone"],
                "name": item["name"] or "", **extra}

    async def _send_card(self, item) -> None:
        card = self.store.card_for_item(item)
        if card is None:
            self.store.finish(item["id"], "failed", "No saved card for this number any more")
            return
        now = self.clock()
        self.store.mark_sending(item["id"], now, provider="paystack")
        try:
            data = await self.paystack.charge_authorization(
                email=card["email"],               # Paystack only accepts the card's own email
                amount_pesewas=item["amount_pesewas"],
                authorization_code=card["authorization_code"],
                reference=item["reference"],
                metadata=self._metadata(item, method="card"),
            )
        except PaystackError as exc:
            self._paystack_send_error(item, exc, now)
            return
        self._apply(item, data, age=0)

    async def _send_paystack_prompt(self, item) -> None:
        now = self.clock()
        self.store.mark_sending(item["id"], now, provider="paystack")
        try:
            data = await self.paystack.charge_mobile_money(
                email=self.email_for(item),
                amount_pesewas=item["amount_pesewas"],
                phone=item["phone"],
                provider=PAYSTACK_PROVIDER[item["network"]],
                reference=item["reference"],
                metadata=self._metadata(item),
            )
        except PaystackError as exc:
            self._paystack_send_error(item, exc, now)
            return
        self._apply(item, data, age=0)

    def _paystack_send_error(self, item, exc: PaystackError, now: float) -> None:
        if exc.uncertain or "duplicate" in str(exc).lower():
            self.store.mark_prompted(item["id"], f"Checking with Paystack ({exc})", now + FIRST_CHECK_AFTER_S)
        else:
            self.store.finish(item["id"], "failed", str(exc))

    async def _send_hubtel(self, item, debit: bool, network: str) -> None:
        now = self.clock()
        self.store.mark_sending(item["id"], now, provider="hubtel")
        kwargs = dict(network=network, phone=item["phone"], amount_pesewas=item["amount_pesewas"],
                      reference=item["reference"], callback_url=f"{self.config.public_base_url}/hubtel/callback",
                      description=self.description(), name=item["name"] or "", email=item["email"] or "")
        try:
            result = await (self.hubtel.direct_debit(**kwargs) if debit else self.hubtel.prompt(**kwargs))
        except HubtelError as exc:
            if exc.uncertain:
                self.store.mark_prompted(item["id"], f"Checking with Hubtel ({exc})", now + HUBTEL_FIRST_CHECK_S)
            else:
                self.store.finish(item["id"], "failed", str(exc))
            return
        if result["code"] == "0000":
            message, wait = "Approved, confirming with Hubtel", 5
        else:
            message = "Debiting the approved wallet" if debit else "Prompt sent, waiting for the customer's PIN"
            wait = HUBTEL_FIRST_CHECK_S
        self.store.mark_prompted(item["id"], message, now + wait)

    async def _earlier_attempt_paid(self, item) -> bool:
        """Before a retry: was the previous attempt paid after all?"""
        reference = item["prev_reference"]
        try:
            if item["prev_provider"] == "hubtel" and self.hubtel:
                paid = (await self.hubtel.status(reference)).get("status", "").lower() == "paid"
            else:
                paid = (await self.paystack.verify(reference)).get("status", "").lower() == "success"
        except (PaystackError, HubtelError) as exc:
            if exc.uncertain:      # can't tell yet: try again later instead of risking a double charge
                self.store.requeue(item["id"], "Waiting to confirm the earlier attempt")
                return True
            return False
        if paid:
            self.store.mark_paid(item["id"], reference, "Paid on an earlier attempt")
            return True
        return False

    # --- tracking ------------------------------------------------------------------------
    def _apply(self, item, data: dict, age: float) -> None:
        """Updates an item from a Paystack charge or verify answer."""
        status = (data.get("status") or "").lower()
        message = (data.get("gateway_response") or data.get("display_text")
                   or data.get("message") or status)
        waiting_on_bank_check = bool(data.get("paused")) or item["status"] == "action"
        timeout = self.config.card_action_timeout_s if waiting_on_bank_check else self.config.prompt_timeout_s
        if status == "success":
            self.store.mark_paid(item["id"], item["reference"], message or "Approved")
        elif status in ("failed", "reversed"):
            self.store.finish(item["id"], "failed", message)
        elif data.get("paused"):
            # The customer's bank wants them to confirm this card payment via a link.
            self.store.mark_action(item["id"], data.get("authorization_url"),
                                   "Customer must open the link to confirm with their bank",
                                   self.clock() + ACTION_CHECK_EVERY_S)
        elif status == "send_otp":
            self.store.finish(item["id"], "failed", "Paystack asked for a code from the customer; "
                                                    "this can't be done in bulk")
        elif age > timeout:
            self.store.finish(item["id"], "expired", "Not approved in time")
        elif status == "abandoned" and age > PROMPT_WINDOW_S and not waiting_on_bank_check:
            self.store.finish(item["id"], "expired", "Not approved in time")
        elif waiting_on_bank_check:
            self.store.mark_action(item["id"], None, item["message"] or "Waiting for the customer's bank check",
                                   self.clock() + ACTION_CHECK_EVERY_S)
        else:
            wait = FIRST_CHECK_AFTER_S if age == 0 else CHECK_EVERY_S
            self.store.mark_prompted(item["id"], message or "Prompt sent", self.clock() + wait)

    async def _check_loop(self) -> None:
        while not self._stop.is_set():
            try:
                for item in self.store.due_checks(self.clock(), limit=10):
                    await self.check(item)
                self.store.close_finished_batches()
            except Exception:
                log.exception("check loop error")
            await self._sleep(self.idle_sleep)

    async def check(self, item) -> None:
        if item["provider"] == "hubtel":
            await self._check_hubtel(item)
            return
        age = self.clock() - (item["sent_at"] or self.clock())
        try:
            data = await self.paystack.verify(item["reference"])
        except PaystackError as exc:
            if item["status"] == "action":
                if age > self.config.card_action_timeout_s:
                    self.store.finish(item["id"], "expired", "Bank check not completed in time")
                else:
                    self.store.mark_action(item["id"], None, item["message"], self.clock() + ACTION_CHECK_EVERY_S)
            elif not exc.uncertain and age > self.config.prompt_timeout_s:
                self.store.finish(item["id"], "failed", f"Paystack has no record of this charge ({exc})")
            else:
                self.store.mark_prompted(item["id"], f"Checking… ({exc})", self.clock() + CHECK_EVERY_S)
            return
        self._apply(item, data, age=age)

    async def _check_hubtel(self, item) -> None:
        now = self.clock()
        age = now - (item["sent_at"] or now)
        timeout = max(self.config.prompt_timeout_s, HUBTEL_MIN_TIMEOUT_S)
        if not self.hubtel:
            self.store.mark_prompted(item["id"], "Hubtel isn't set up on the server, can't check this payment",
                                     now + 600)
            return
        try:
            data = await self.hubtel.status(item["reference"])
        except HubtelError as exc:
            if not exc.uncertain and age > timeout:
                self.store.finish(item["id"], "failed", f"Hubtel has no record of this payment ({exc})")
            else:
                self.store.mark_prompted(item["id"], f"Checking… ({exc})", now + HUBTEL_CHECK_EVERY_S)
            return
        status = (data.get("status") or "").lower()
        hint = item["hint"] or ""
        if status == "paid":
            message = "Approved"
            amount = data.get("amount")
            if isinstance(amount, (int, float)) and round(amount * 100) != item["amount_pesewas"]:
                message = f"Approved, but Hubtel shows GH₵{amount:.2f} instead of {format_ghs(item['amount_pesewas'])}"
            self.store.mark_paid(item["id"], item["reference"], message)
        elif status == "refunded":
            self.store.finish(item["id"], "failed", "Refunded by Hubtel")
        elif hint.startswith("failed"):
            self.store.finish(item["id"], "failed", hint.split(":", 1)[-1].strip() or "Declined")
        elif age > timeout:
            self.store.finish(item["id"], "expired", "Not approved in time")
        else:
            self.store.mark_prompted(item["id"], item["message"] or "Waiting for the customer", now + HUBTEL_CHECK_EVERY_S)

    # --- provider callbacks --------------------------------------------------------------
    def on_charge_success(self, data: dict) -> str:
        """Called for a verified Paystack charge.success webhook. Returns what happened."""
        reference = data.get("reference") or ""
        item = self.store.item_by_reference(reference)
        if not item:
            return "not ours"
        message = "Approved"
        amount = data.get("amount")
        if isinstance(amount, int) and amount != item["amount_pesewas"]:
            message = f"Approved, but amount was {format_ghs(amount)} instead of {format_ghs(item['amount_pesewas'])}"
        outcome = self.store.mark_paid(item["id"], reference, message)
        if outcome == "double":
            log.warning("Number %s paid twice in batch %s", item["phone"], item["batch_id"])
        return outcome

    def on_hubtel_callback(self, payload: dict) -> str:
        """Hubtel callbacks aren't signed: record what they say, then confirm with a status check."""
        data = payload.get("Data") if isinstance(payload.get("Data"), dict) else {}
        item = self.store.item_by_reference(str(data.get("ClientReference") or ""))
        if not item:
            return "not ours"
        code = str(payload.get("ResponseCode") or "")
        if code == "0000":
            self.store.set_hint(item["id"], "success", self.clock())
        elif code == "2001":
            reason = (data.get("Description") or payload.get("Message") or "Declined").strip()
            if reason.upper() == "FAILED":
                reason = "Declined or not completed"
            self.store.set_hint(item["id"], f"failed: {reason}", self.clock())
        return "noted"
