"""Minimal async client for the Paystack endpoints this bot uses."""

import httpx

BASE_URL = "https://api.paystack.co"


class PaystackError(Exception):
    """uncertain=True means we don't know whether Paystack acted on the request
    (network failure or a Paystack server error), so the charge must be checked, not retried."""

    def __init__(self, message: str, data: dict | None = None, uncertain: bool = False):
        super().__init__(message)
        self.data = data or {}
        self.uncertain = uncertain


class Paystack:
    def __init__(self, secret_key: str, client: httpx.AsyncClient | None = None):
        self._client = client or httpx.AsyncClient(base_url=BASE_URL, timeout=30)
        self._headers = {"Authorization": f"Bearer {secret_key}"}

    async def _request(self, method: str, path: str, payload: dict | None = None) -> dict:
        try:
            response = await self._client.request(method, path, json=payload, headers=self._headers)
        except httpx.HTTPError as exc:
            raise PaystackError(f"Could not reach Paystack ({exc.__class__.__name__})",
                                uncertain=True) from exc
        server_error = response.status_code >= 500
        try:
            body = response.json()
        except ValueError:
            raise PaystackError(f"Paystack returned HTTP {response.status_code} with no details",
                                uncertain=server_error)
        data = body.get("data") if isinstance(body.get("data"), dict) else {}
        if response.status_code >= 400 or not body.get("status"):
            message = data.get("message") or body.get("message") or f"HTTP {response.status_code}"
            raise PaystackError(message, data, uncertain=server_error)
        return data

    async def charge_mobile_money(self, *, email: str, amount_pesewas: int, phone: str,
                                  provider: str, reference: str, metadata: dict | None = None) -> dict:
        """Sends a payment prompt to the wallet. Amount is in pesewas (GH₵30 = 3000)."""
        payload = {
            "email": email,
            "amount": amount_pesewas,
            "currency": "GHS",
            "reference": reference,
            "mobile_money": {"phone": phone, "provider": provider},
        }
        if metadata:
            payload["metadata"] = metadata
        return await self._request("POST", "/charge", payload)

    async def initialize_transaction(self, *, email: str, amount_pesewas: int, reference: str,
                                     callback_url: str, channels: list | None = None,
                                     metadata: dict | None = None) -> dict:
        """Creates a Paystack checkout page; returns data with authorization_url."""
        payload = {"email": email, "amount": amount_pesewas, "currency": "GHS",
                   "reference": reference, "callback_url": callback_url}
        if channels:
            payload["channels"] = channels
        if metadata:
            payload["metadata"] = metadata
        return await self._request("POST", "/transaction/initialize", payload)

    async def charge_authorization(self, *, email: str, amount_pesewas: int, authorization_code: str,
                                   reference: str, metadata: dict | None = None) -> dict:
        """Charges a saved card. No prompt, unless the bank asks for a check (data.paused)."""
        payload = {"email": email, "amount": amount_pesewas, "currency": "GHS",
                   "authorization_code": authorization_code, "reference": reference}
        if metadata:
            payload["metadata"] = metadata
        return await self._request("POST", "/transaction/charge_authorization", payload)

    async def refund(self, reference: str) -> dict:
        return await self._request("POST", "/refund", {"transaction": reference})

    async def submit_otp(self, reference: str, otp: str) -> dict:
        return await self._request("POST", "/charge/submit_otp", {"otp": otp, "reference": reference})

    async def verify(self, reference: str) -> dict:
        return await self._request("GET", f"/transaction/verify/{reference}")

    async def aclose(self) -> None:
        await self._client.aclose()
