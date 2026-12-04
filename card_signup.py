"""Customer card sign-up: the customer pays a small amount once by card, and the card is saved
so later batches can charge it without a prompt."""

import asyncio
import logging
import secrets

from bulk_store import BulkStore
from config import WebConfig
from parsing import EMAIL_RE, ParseError, normalize_phone
from paystack import Paystack, PaystackError

log = logging.getLogger("cards")


class SignupError(Exception):
    """Message is safe to show to the customer."""


class CardSignups:
    def __init__(self, store: BulkStore, paystack: Paystack, config: WebConfig):
        self.store = store
        self.paystack = paystack
        self.config = config
        self._lock = asyncio.Lock()   # callback and webhook can arrive together
        self._token: str | None = None

    # --- the private link ------------------------------------------------------------------
    # The link's secret is kept in the database and cached here, so pages can check it quickly.
    async def load_link(self) -> None:
        """Reads the link's secret (creating it the first time). Run at start-up and now and then."""
        self._token = await self.store.meta_default("signup_token", secrets.token_urlsafe(12))

    def link_token(self) -> str:
        return self._token or ""

    async def rotate_link(self) -> str:
        token = secrets.token_urlsafe(12)
        await self.store.set_meta("signup_token", token)
        self._token = token
        return token

    def link(self) -> str | None:
        if not self.config.public_base_url or not self._token:
            return None
        return f"{self.config.public_base_url}/save-card/{self._token}"

    def valid_token(self, token: str) -> bool:
        return bool(self.config.public_base_url and self._token and token) and \
            secrets.compare_digest(token, self._token)

    # --- sign-up flow ----------------------------------------------------------------------
    async def start(self, name: str, phone: str, email: str, consent: bool) -> str:
        """Returns the Paystack checkout URL the customer should be sent to."""
        if not consent:
            raise SignupError("Please tick the box to agree before continuing.")
        try:
            phone = normalize_phone(phone)
        except ParseError as exc:
            raise SignupError(str(exc))
        email = email.strip()
        if not EMAIL_RE.fullmatch(email):
            raise SignupError("Please enter a valid email address.")
        name = name.strip()[:80]
        reference = f"card-{secrets.token_hex(8)}"
        await self.store.create_signup(reference, phone, email, name, self.config.consent_text)
        try:
            data = await self.paystack.initialize_transaction(
                email=email,
                amount_pesewas=self.config.card_verify_pesewas,
                reference=reference,
                callback_url=f"{self.config.public_base_url}/card/callback",
                channels=["card"],
                metadata={"application": "autodesk", "purpose": "save-card", "source": "bulk-debit-card-signup",
                          "phone": phone, "name": name},
            )
        except PaystackError as exc:
            await self.store.update_signup(reference, "failed", str(exc))
            log.warning("card sign-up start failed: %s", exc)
            raise SignupError("We couldn't start the card payment. Please try again in a moment.")
        return data["authorization_url"]

    async def complete(self, reference: str, data: dict | None = None) -> tuple[bool, str]:
        """Finishes a sign-up from the checkout callback or the webhook. Safe to call twice."""
        async with self._lock:
            signup = await self.store.signup(reference)
            if not signup:
                return False, "We couldn't find this card sign-up."
            if signup["status"] == "saved":
                return True, self.saved_message()
            if data is None:
                try:
                    data = await self.paystack.verify(reference)
                except PaystackError as exc:
                    return False, f"We couldn't confirm the payment yet ({exc}). Please refresh in a minute."
            status = (data.get("status") or "").lower()
            if status != "success":
                reason = data.get("gateway_response") or status or "not completed"
                if status in ("failed", "abandoned", "reversed"):
                    await self.store.update_signup(reference, "failed", reason)
                return False, f"Your card was not saved: {reason}."
            auth = data.get("authorization") or {}
            if not auth.get("reusable") or not auth.get("authorization_code"):
                await self.store.update_signup(reference, "failed", "Card can't be charged again automatically")
                await self._refund(signup)
                return False, ("This card can't be used for automatic payments. "
                               "Please try a different card.")
            await self.store.save_card(signup["phone"], signup["email"], signup["name"] or "", auth, "signup",
                                 signup["consent_text"], signup["created_at"])
            await self.store.update_signup(reference, "saved", "Card saved")
            await self._refund(signup)
            log.info("card saved for %s", signup["phone"])
            return True, self.saved_message()

    def saved_message(self) -> str:
        business = self.config.business_name
        return (f"{business} can now charge it for the payments you agreed to. "
                f"You can ask {business} to remove it at any time.")

    async def _refund(self, signup) -> None:
        if not self.config.card_refund_verify or signup["refunded"]:
            return
        try:
            await self.paystack.refund(signup["reference"])
            current = await self.store.signup(signup["reference"])
            await self.store.update_signup(signup["reference"], current["status"], refunded=True)
        except PaystackError as exc:
            log.warning("refund of card check %s failed: %s", signup["reference"], exc)


def parse_card_import(text: str) -> tuple[list, list]:
    """Lines of: phone, email, AUTH_code [, name]. Returns (rows, errors)."""
    rows, errors = [], []
    for number, raw in enumerate(text.splitlines(), start=1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        parts = [p.strip().strip('"') for p in line.replace(";", ",").replace("\t", ",").split(",") if p.strip()]
        phone = email = code = None
        name_parts = []
        for part in parts:
            if code is None and part.upper().startswith("AUTH_"):
                code = part
            elif email is None and EMAIL_RE.fullmatch(part):
                email = part
            elif phone is None:
                try:
                    phone = normalize_phone(part)
                    continue
                except ParseError:
                    name_parts.append(part)
            else:
                name_parts.append(part)
        if not (phone and email and code):
            if number == 1 and not code and any(c.isalpha() for c in line) and not email:
                continue                                # header row
            missing = [n for n, v in (("phone", phone), ("email", email), ("AUTH_ code", code)) if not v]
            errors.append({"line": number, "text": raw[:120], "reason": "Missing " + ", ".join(missing)})
            continue
        rows.append({"phone": phone, "email": email, "code": code, "name": " ".join(name_parts)[:80]})
    return rows, errors
