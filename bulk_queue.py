"""The queue that sends debit prompts to a list of numbers and follows each one to the end.

How it avoids charging anyone twice
  * a number can appear only once per batch (duplicates are dropped when you paste the list)
  * a number never gets a new prompt while it has an open prompt in any batch
  * numbers paid in the last N hours can be skipped when a batch is created
  * every attempt has its own unique reference; Paystack itself refuses a reused reference
  * if a send fails in a way where Paystack may still have acted (network drop), the charge
    is checked, never blindly re-sent
  * "Retry failed" only touches failed/expired numbers, and before re-sending it asks Paystack
    whether the earlier attempt was paid after all
  * a second payment for an already-paid number is flagged so you can refund it
"""

import asyncio
import logging
import time

from bulk_store import BulkStore
from config import WebConfig
from parsing import PAYSTACK_PROVIDER, format_ghs
from paystack import Paystack, PaystackError

log = logging.getLogger("bulk")

PROMPT_WINDOW_S = 180       # Paystack gives the customer this long to approve
FIRST_CHECK_AFTER_S = 25
CHECK_EVERY_S = 20
ACTION_CHECK_EVERY_S = 300  # card waiting for the customer's bank check: look every 5 minutes


class BulkQueue:
    def __init__(self, store: BulkStore, paystack: Paystack, config: WebConfig,
                 clock=time.time, idle_sleep: float = 1.0):
        self.store = store
        self.paystack = paystack
        self.config = config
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
        """After a restart, anything left 'sending' may or may not have reached Paystack: check it."""
        for item in self.store.items_in("sending"):
            self.store.mark_prompted(item["id"], "Checking after restart", self.clock())

    # --- sending -------------------------------------------------------------------------
    def email_for(self, item) -> str:
        if item["email"]:
            return item["email"]
        if self.config.customer_email_domain:
            return f"{item['phone']}@{self.config.customer_email_domain}"
        return self.config.charge_email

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
        now = self.clock()
        metadata = {"source": "bulk-debit", "batch_id": item["batch_id"],
                    "phone": item["phone"], "name": item["name"] or ""}
        card = None
        if item["method"] == "card":
            card = self.store.card_for_item(item)
            if card is None:
                self.store.finish(item["id"], "failed", "No saved card for this number any more")
                return
        self.store.mark_sending(item["id"], now)
        try:
            if card is not None:
                data = await self.paystack.charge_authorization(
                    email=card["email"],               # Paystack only accepts the card's own email
                    amount_pesewas=item["amount_pesewas"],
                    authorization_code=card["authorization_code"],
                    reference=item["reference"],
                    metadata={**metadata, "method": "card"},
                )
            else:
                data = await self.paystack.charge_mobile_money(
                    email=self.email_for(item),
                    amount_pesewas=item["amount_pesewas"],
                    phone=item["phone"],
                    provider=PAYSTACK_PROVIDER[item["network"]],
                    reference=item["reference"],
                    metadata=metadata,
                )
        except PaystackError as exc:
            if exc.uncertain or "duplicate" in str(exc).lower():
                self.store.mark_prompted(item["id"], f"Checking with Paystack ({exc})",
                                         now + FIRST_CHECK_AFTER_S)
            else:
                self.store.finish(item["id"], "failed", str(exc))
            return
        self._apply(item, data, age=0)

    async def _earlier_attempt_paid(self, item) -> bool:
        try:
            data = await self.paystack.verify(item["prev_reference"])
        except PaystackError as exc:
            if exc.uncertain:      # can't tell yet: try again later instead of risking a double charge
                self.store.requeue(item["id"], "Waiting to confirm the earlier attempt")
                return True
            return False
        if (data.get("status") or "").lower() == "success":
            self.store.mark_paid(item["id"], item["prev_reference"], "Paid on an earlier attempt")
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

    # --- webhook -------------------------------------------------------------------------
    def on_charge_success(self, data: dict) -> str:
        """Called for a verified charge.success webhook. Returns what happened."""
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
