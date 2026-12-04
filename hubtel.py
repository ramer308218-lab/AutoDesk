"""Minimal async client for the Hubtel APIs AutoDesk uses.

  * Direct Receive Money: a MoMo PIN prompt on MTN, Telecel or AirtelTigo
  * Direct Debit: charge a wallet the customer pre-approved (MTN and Telecel), no PIN
  * Preapproval: the customer's one-time approval for Direct Debit (USSD or OTP)
  * Transaction Status Check: the only trusted source of a payment's result

Hubtel only accepts calls from server IP addresses it has allowlisted (up to 4).
Callbacks are not signed, so AutoDesk always confirms with Status Check before
marking anything paid.
"""

import httpx

PROMPT_CHANNEL = {"mtn": "mtn-gh", "telecel": "vodafone-gh", "airteltigo": "tigo-gh"}
DEBIT_CHANNEL = {"mtn": "mtn-gh-direct-debit", "telecel": "vodafone-gh-direct-debit"}   # no AirtelTigo

FAILED_CODES = {"2001", "4000", "4070", "4101", "4103", "4204"}
CODE_HELP = {
    "4000": "Hubtel rejected the request as invalid",
    "4070": "Hubtel fees aren't set up for this amount; ask your Hubtel relationship manager",
    "4101": "Hubtel account isn't set up for this payment type, or the API keys don't match the account number",
    "4103": "Hubtel refused this channel for your account; contact your Hubtel Retail Systems Engineer",
    "4204": "Hubtel couldn't start the approval",
}


class HubtelError(Exception):
    """uncertain=True: we can't tell whether Hubtel acted on the request, so check, don't resend."""

    def __init__(self, message: str, code: str | None = None, uncertain: bool = False):
        super().__init__(message)
        self.code = code
        self.uncertain = uncertain


def intl(phone: str) -> str:
    """'0241234567' -> '233241234567'."""
    return "233" + phone[1:] if phone.startswith("0") else phone


def cedis(pesewas: int) -> float:
    return round(pesewas / 100, 2)


class Hubtel:
    def __init__(self, api_id: str, api_key: str, account_number: str, sandbox: bool = False,
                 proxy: str | None = None, client: httpx.AsyncClient | None = None):
        self.account = account_number
        self.sandbox = sandbox
        self._client = client or httpx.AsyncClient(timeout=30, proxy=proxy or None)
        self._auth = (api_id, api_key)

    def url(self, host: str, path: str) -> str:
        """host is the first label of the production host, e.g. 'rmp' for rmp.hubtel.com."""
        if self.sandbox:
            return f"https://developers.hubtel.com/sandbox/v1/{host}{path}"
        return f"https://{host}.hubtel.com{path}"

    async def _request(self, method: str, host: str, path: str, payload: dict | None = None,
                       params: dict | None = None) -> dict:
        try:
            response = await self._client.request(method, self.url(host, path), json=payload, params=params,
                                                  auth=self._auth, headers={"Accept": "application/json"})
        except httpx.HTTPError as exc:
            raise HubtelError(f"Could not reach Hubtel ({exc.__class__.__name__})", uncertain=True) from exc
        if response.status_code == 403:
            raise HubtelError("Hubtel refused the connection (403). Ask Hubtel to allowlist this server's IP "
                              "address, or set HUBTEL_PROXY_URL to a fixed-IP proxy.", code="403")
        if response.status_code == 401:
            raise HubtelError("Hubtel didn't accept the API ID / API key (401)", code="401")
        try:
            body = response.json()
        except ValueError:
            raise HubtelError(f"Hubtel returned HTTP {response.status_code} with no details",
                              uncertain=response.status_code >= 500)
        if response.status_code >= 500:
            raise HubtelError(f"Hubtel server error (HTTP {response.status_code})", uncertain=True)
        return body if isinstance(body, dict) else {}

    @staticmethod
    def _code(body: dict) -> str:
        return str(body.get("ResponseCode") or body.get("responseCode") or body.get("code") or "")

    @staticmethod
    def _message(body: dict) -> str:
        return str(body.get("Message") or body.get("message") or "")

    def _raise_if_failed(self, body: dict, http_ok: bool = True) -> None:
        code = self._code(body)
        if code in FAILED_CODES or (not http_ok and code not in ("0000", "0001", "2000")):
            message = CODE_HELP.get(code) or self._message(body) or "Hubtel declined the request"
            raise HubtelError(f"{message} (code {code})" if code else message, code=code)

    # --- payments --------------------------------------------------------------------------
    async def _receive(self, *, channel: str, phone: str, amount_pesewas: int, reference: str,
                       callback_url: str, description: str, name: str = "", email: str = "") -> dict:
        payload = {
            "CustomerName": name or None,
            "CustomerMsisdn": intl(phone),
            "CustomerEmail": email or None,
            "Channel": channel,
            "Amount": cedis(amount_pesewas),
            "PrimaryCallbackUrl": callback_url,
            "Description": description[:100],
            "ClientReference": reference,
        }
        payload = {k: v for k, v in payload.items() if v is not None}
        body = await self._request("POST", "rmp", f"/merchantaccount/merchants/{self.account}/receive/mobilemoney",
                                   payload)
        self._raise_if_failed(body)
        return {"code": self._code(body), "message": self._message(body), "data": body.get("Data") or {}}

    async def prompt(self, *, network: str, **kw) -> dict:
        """MoMo PIN prompt. Usually answers code 0001 (pending); the result comes by callback/status."""
        return await self._receive(channel=PROMPT_CHANNEL[network], **kw)

    async def direct_debit(self, *, network: str, **kw) -> dict:
        """Charge a pre-approved wallet with no prompt (MTN and Telecel only)."""
        if network not in DEBIT_CHANNEL:
            raise HubtelError("Hubtel auto-debit only supports MTN and Telecel numbers")
        return await self._receive(channel=DEBIT_CHANNEL[network], **kw)

    async def status(self, reference: str) -> dict:
        """Returns data with status 'Paid', 'Unpaid' or 'Refunded'."""
        body = await self._request("GET", "api-txnstatus", f"/transactions/{self.account}/status",
                                   params={"clientReference": reference})
        data = body.get("data") or body.get("Data")
        if not isinstance(data, dict):
            raise HubtelError(self._message(body) or "Hubtel has no record of this payment", code=self._code(body))
        return data

    # --- preapproval (for auto-debit) ------------------------------------------------------
    def _pre(self, suffix: str) -> str:
        return f"/api/v2/merchant/{self.account}/preapproval{suffix}"

    async def preapproval_initiate(self, *, network: str, phone: str, reference: str, callback_url: str) -> dict:
        if network not in DEBIT_CHANNEL:
            raise HubtelError("Auto-debit is only available for MTN and Telecel numbers")
        body = await self._request("POST", "preapproval", self._pre("/initiate"), {
            "clientReferenceId": reference, "customerMsisdn": intl(phone),
            "channel": DEBIT_CHANNEL[network], "callbackUrl": callback_url})
        self._raise_if_failed(body)
        return body.get("data") or {}

    async def preapproval_verify_otp(self, *, phone: str, preapproval_id: str, reference: str, otp_code: str) -> dict:
        body = await self._request("POST", "preapproval", self._pre("/verifyotp"), {
            "customerMsisdn": intl(phone), "hubtelPreApprovalId": preapproval_id,
            "clientReferenceId": reference, "otpCode": otp_code})
        self._raise_if_failed(body)
        return body.get("data") or {}

    async def preapproval_status(self, reference: str) -> dict:
        body = await self._request("GET", "preapproval", self._pre(f"/{reference}/status"))
        data = body.get("data") or body.get("Data")
        if not isinstance(data, dict):
            raise HubtelError(self._message(body) or "Hubtel has no record of this approval", code=self._code(body))
        return data

    async def preapproval_cancel(self, phone: str) -> bool:
        body = await self._request("GET", "preapproval", self._pre(f"/{intl(phone)}/cancel"))
        self._raise_if_failed(body)
        return bool(body.get("data", True))

    async def aclose(self) -> None:
        await self._client.aclose()
