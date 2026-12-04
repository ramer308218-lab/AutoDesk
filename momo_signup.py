"""MoMo auto-debit sign-up: the customer approves AutoDesk's Hubtel account once, by USSD or OTP,
so later collections can debit their wallet without a PIN prompt.

The approval is Hubtel's and the network's, not something AutoDesk invents: AutoDesk only keeps
a record of it and asks Hubtel for its status. Customer PINs are never asked for or stored.
"""

import asyncio
import logging
import re
import secrets
import time

from bulk_store import BulkStore
from config import WebConfig
from hubtel import DEBIT_CHANNEL, Hubtel, HubtelError
from parsing import NETWORK_NAMES, ParseError, detect_network, normalize_phone, parse_network

log = logging.getLogger("momo")

MAX_PER_NUMBER_PER_HOUR = 3
MAX_PER_ADDRESS_PER_HOUR = 10


class MomoSignupError(Exception):
    """Message is safe to show to the customer."""


def momo_consent(config: WebConfig) -> str:
    business = config.business_name
    return (f"I authorise {business} to debit my mobile money wallet, without asking for my PIN each time, "
            f"for payments I have agreed with them. I can cancel this at any time by asking {business}, "
            f"or through my network.")


class MomoSignups:
    def __init__(self, store: BulkStore, hubtel: Hubtel | None, config: WebConfig):
        self.store = store
        self.hubtel = hubtel
        self.config = config
        self._lock = asyncio.Lock()

    def available(self) -> bool:
        return self.hubtel is not None

    def public(self, row) -> dict:
        return {"reference": row["reference"], "status": row["status"],
                "verification": row["verification_type"], "otp_prefix": row["otp_prefix"],
                "message": row["message"] or "", "network": NETWORK_NAMES.get(row["network"], row["network"])}

    async def start(self, name: str, phone: str, network: str, consent: bool, ip: str) -> dict:
        if not self.available():
            raise MomoSignupError("MoMo auto-debit isn't available right now.")
        if not consent:
            raise MomoSignupError("Tick the box to agree before you continue.")
        try:
            phone = normalize_phone(phone)
            network = parse_network(network) if network else (detect_network(phone) or "")
        except ParseError as exc:
            raise MomoSignupError(str(exc))
        if network not in DEBIT_CHANNEL:
            raise MomoSignupError("Auto-debit works with MTN MoMo and Telecel Cash numbers only.")
        hour_ago = time.time() - 3600
        if await self.store.recent_mandate_attempts(phone, None, hour_ago) >= MAX_PER_NUMBER_PER_HOUR:
            raise MomoSignupError("Too many attempts for this number. Try again in an hour.")
        if await self.store.recent_mandate_attempts(None, ip, hour_ago) >= MAX_PER_ADDRESS_PER_HOUR:
            raise MomoSignupError("Too many attempts. Try again in an hour.")
        name = re.sub(r"\s+", " ", name).strip()[:80]
        reference = f"MD{secrets.token_hex(10)}"
        mandate_id = await self.store.create_mandate(phone, network, name, reference, momo_consent(self.config), ip)
        try:
            data = await self.hubtel.preapproval_initiate(
                network=network, phone=phone, reference=reference,
                callback_url=f"{self.config.public_base_url}/hubtel/preapproval-callback")
        except HubtelError as exc:
            await self.store.update_mandate(mandate_id, status="failed", message=str(exc))
            log.warning("preapproval start failed for %s: %s", phone, exc)
            raise MomoSignupError("We couldn't start the approval. Check the number and try again.")
        await self._apply(mandate_id, data)
        return self.public(await self.store.mandate(mandate_id))

    async def _apply(self, mandate_id: int, data: dict) -> None:
        fields = {}
        if data.get("hubtelPreApprovalId") or data.get("hubtelPreapprovalId"):
            fields["preapproval_id"] = data.get("hubtelPreApprovalId") or data.get("hubtelPreapprovalId")
        if data.get("verificationType"):
            fields["verification_type"] = str(data["verificationType"]).upper()
        if data.get("otpPrefix"):
            fields["otp_prefix"] = data["otpPrefix"]
        status = str(data.get("preapprovalStatus") or "").upper()
        if status == "APPROVED":
            fields.update(status="approved", message="Approved")
        elif status in ("FAILED", "REJECTED", "EXPIRED"):
            fields.update(status="failed", message={"EXPIRED": "The approval request expired",
                                                    "REJECTED": "The approval was declined"}.get(status, "The approval failed"))
        if fields:
            await self.store.update_mandate(mandate_id, **fields)

    async def verify_otp(self, reference: str, code: str) -> dict:
        row = await self.store.mandate_by_reference(reference)
        if not row or row["status"] != "pending" or row["verification_type"] != "OTP":
            raise MomoSignupError("This approval isn't waiting for a code.")
        digits = re.sub(r"\D", "", code)
        if len(digits) != 4:
            raise MomoSignupError("Enter the 4-digit code from the SMS.")
        try:
            data = await self.hubtel.preapproval_verify_otp(
                phone=row["phone"], preapproval_id=row["preapproval_id"], reference=reference,
                otp_code=f"{row['otp_prefix']}-{digits}")
        except HubtelError as exc:
            raise MomoSignupError("That code didn't work. Check the SMS and try again.") from exc
        await self._apply(row["id"], data)
        await self.store.update_mandate(row["id"], message="Code accepted, finishing approval")
        return self.public(await self.store.mandate(row["id"]))

    async def refresh(self, reference: str) -> dict:
        """Asks Hubtel for the latest status (callbacks are only hints)."""
        async with self._lock:
            row = await self.store.mandate_by_reference(reference)
            if not row:
                raise MomoSignupError("We couldn't find this approval.")
            if row["status"] == "pending" and self.hubtel:
                try:
                    await self._apply(row["id"], await self.hubtel.preapproval_status(reference))
                except HubtelError as exc:
                    log.info("preapproval status %s: %s", reference, exc)
                    if time.time() - row["created_ts"] > 3600:
                        await self.store.update_mandate(row["id"], status="failed", message="No approval received")
            return self.public(await self.store.mandate_by_reference(reference))

    async def sweep(self) -> None:
        """Background: settle approvals the customer finished after closing the page."""
        for row in await self.store.pending_mandates(time.time() - 30):
            try:
                await self.refresh(row["reference"])
            except MomoSignupError:
                pass

    async def cancel(self, mandate_id: int) -> str:
        row = await self.store.mandate(mandate_id)
        if not row or row["status"] not in ("approved", "pending"):
            raise MomoSignupError("No active approval to remove.")
        note = "Removed"
        if row["status"] == "approved" and self.hubtel:
            try:
                await self.hubtel.preapproval_cancel(row["phone"])
            except HubtelError as exc:
                note = f"Removed here; Hubtel didn't confirm the cancellation ({exc})"
        await self.store.update_mandate(mandate_id, status="cancelled", message=note)
        return note
