"""Settings, read from the .env file next to this script."""

import os
import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from urllib.parse import quote_plus
from zoneinfo import ZoneInfo

from dotenv import load_dotenv

REQUIRED = ("TELEGRAM_BOT_TOKEN", "PAYSTACK_SECRET_KEY", "OWNER_TELEGRAM_ID", "CHARGE_EMAIL")


@dataclass(frozen=True)
class Config:
    telegram_token: str
    paystack_secret: str
    owner_ids: frozenset
    charge_email: str
    max_charge_pesewas: int
    daily_limit_pesewas: int
    tz: ZoneInfo
    db_path: str

    @property
    def live(self) -> bool:
        return self.paystack_secret.startswith("sk_live_")


def _ghs_to_pesewas(name: str, default: str) -> int:
    raw = os.getenv(name, default).strip()
    try:
        value = Decimal(raw)
    except InvalidOperation:
        raise SystemExit(f"{name} must be a number of cedis, got {raw!r}")
    if value <= 0:
        raise SystemExit(f"{name} must be more than 0")
    return int(value * 100)


@dataclass(frozen=True)
class WebConfig:
    paystack_secret: str
    dashboard_user: str
    dashboard_password: str
    charge_email: str
    customer_email_domain: str | None
    max_charge_pesewas: int
    send_per_minute: float
    max_open_prompts: int
    prompt_timeout_s: int
    tz: ZoneInfo
    host: str
    port: int
    database_url: str = ""                      # MongoDB: where collections, saved cards and settings live
    database_name: str = "AutoDesk"
    business_name: str = "Our business"
    public_base_url: str | None = None          # needed for the customer card sign-up link
    card_consent_text: str = ""
    card_verify_pesewas: int = 10               # small first charge that confirms the card
    card_refund_verify: bool = True
    card_action_timeout_s: int = 86400          # how long a "bank check" link stays open
    hubtel_api_id: str | None = None
    hubtel_api_key: str | None = None
    hubtel_account: str | None = None           # Collection ("POS sales") account number
    hubtel_sandbox: bool = False
    hubtel_proxy: str | None = None             # fixed-IP outbound proxy for Hubtel's IP allowlist
    default_prompt_provider: str = "paystack"   # used until changed on the Settings page
    default_autodebit: bool = False
    default_charge_by: str = "momo"

    @property
    def live(self) -> bool:
        return self.paystack_secret.startswith("sk_live_")

    @property
    def hubtel_ready(self) -> bool:
        return bool(self.hubtel_api_id and self.hubtel_api_key and self.hubtel_account and self.public_base_url)

    @property
    def hubtel_missing(self) -> list:
        names = {"HUBTEL_API_ID": self.hubtel_api_id, "HUBTEL_API_KEY": self.hubtel_api_key,
                 "HUBTEL_ACCOUNT_NUMBER": self.hubtel_account, "PUBLIC_BASE_URL": self.public_base_url}
        return [k for k, v in names.items() if not v]

    @property
    def consent_text(self) -> str:
        return self.card_consent_text or DEFAULT_CONSENT.format(business=self.business_name)


DEFAULT_CONSENT = ("I authorise {business} to charge this card for payments I have agreed with them. "
                   "I can ask {business} to remove my card at any time.")


def _int_setting(name: str, default: str, low: int, high: int) -> int:
    raw = os.getenv(name, default).strip()
    if not raw.isdigit() or not (low <= int(raw) <= high):
        raise SystemExit(f"{name} must be a whole number from {low} to {high}, got {raw!r}")
    return int(raw)


def mongo_url(raw: str, username: str = "", password: str = "") -> str:
    """Fills <db_username> / <db_password> in an Atlas address from DB_USERNAME / DB_PASSWORD.
    They're URL-encoded, so passwords with symbols like @ or / work as they are."""
    url = raw.strip().strip('"').strip("'")
    if not url.startswith(("mongodb://", "mongodb+srv://")):
        raise ValueError("DATABASE_URL must start with mongodb:// or mongodb+srv://")
    for pattern, name, value in ((r"<(db_)?username>", "DB_USERNAME", username),
                                 (r"<(db_)?password>", "DB_PASSWORD", password)):
        if re.search(pattern, url):
            if not value.strip():
                raise ValueError(f"DATABASE_URL still has a placeholder: add {name} on Render "
                                 f"(or put the real value in DATABASE_URL)")
            encoded = quote_plus(value.strip())
            url = re.sub(pattern, lambda _m: encoded, url)
    return url


def _choice(name: str, default: str) -> str:
    """Reads a setting, ignoring a trailing note like 'paystack  # who sends prompts'."""
    return os.getenv(name, default).split("#", 1)[0].strip().lower() or default


def load_web_config() -> WebConfig:
    load_dotenv()
    raw_database_url = (os.getenv("DATABASE_URL") or os.getenv("database_url") or "").strip()
    missing = [k for k in ("PAYSTACK_SECRET_KEY", "DASHBOARD_PASSWORD", "CHARGE_EMAIL")
               if not os.getenv(k, "").strip()] + ([] if raw_database_url else ["DATABASE_URL"])
    if missing:
        raise SystemExit("Missing settings in .env: " + ", ".join(missing))
    try:
        database_url = mongo_url(raw_database_url, os.getenv("DB_USERNAME", ""), os.getenv("DB_PASSWORD", ""))
    except ValueError as exc:
        raise SystemExit(str(exc))
    database_name = os.getenv("DATABASE_NAME", "AutoDesk").split("#", 1)[0].strip() or "AutoDesk"
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,63}", database_name):
        raise SystemExit("DATABASE_NAME may only use letters, digits, - and _ (for example AutoDesk)")
    secret = os.environ["PAYSTACK_SECRET_KEY"].strip()
    if not secret.startswith(("sk_test_", "sk_live_")):
        raise SystemExit("PAYSTACK_SECRET_KEY should start with sk_test_ or sk_live_")
    password = os.environ["DASHBOARD_PASSWORD"].strip()
    if len(password) < 10 or password == "change-me-to-something-long":
        raise SystemExit("Set DASHBOARD_PASSWORD in .env to your own password (at least 10 characters)")
    domain = os.getenv("CUSTOMER_EMAIL_DOMAIN", "").strip().lstrip("@") or None
    business = os.getenv("BUSINESS_NAME", "").strip() or "Our business"
    on_render = bool(os.getenv("RENDER"))
    # On Render, the service's own https://<name>.onrender.com address is used unless you set one
    public_url = (os.getenv("PUBLIC_BASE_URL", "").strip()
                  or os.getenv("RENDER_EXTERNAL_URL", "").strip()).rstrip("/") or None
    if public_url and not public_url.startswith(("https://", "http://localhost", "http://127.0.0.1")):
        raise SystemExit("PUBLIC_BASE_URL must start with https:// (customers enter card details there)")
    consent = os.getenv("CARD_CONSENT_TEXT", "").strip()
    flag = lambda name, default: _choice(name, default) in ("1", "true", "yes", "on")
    provider = _choice("PROMPT_PROVIDER", "paystack")
    if provider not in ("paystack", "hubtel"):
        raise SystemExit("PROMPT_PROVIDER must be paystack or hubtel")
    charge_by = _choice("DEFAULT_CHARGE_BY", "momo")
    if charge_by not in ("momo", "saved_first", "saved_only"):
        raise SystemExit("DEFAULT_CHARGE_BY must be momo, saved_first or saved_only")
    return WebConfig(
        hubtel_api_id=os.getenv("HUBTEL_API_ID", "").strip() or None,
        hubtel_api_key=os.getenv("HUBTEL_API_KEY", "").strip() or None,
        hubtel_account=os.getenv("HUBTEL_ACCOUNT_NUMBER", "").strip() or None,
        hubtel_sandbox=flag("HUBTEL_SANDBOX", "false"),
        hubtel_proxy=os.getenv("HUBTEL_PROXY_URL", "").strip() or None,
        default_prompt_provider=provider,
        default_autodebit=flag("MOMO_AUTODEBIT", "false"),
        default_charge_by=charge_by,
        business_name=business,
        public_base_url=public_url,
        card_consent_text=consent,
        card_verify_pesewas=_ghs_to_pesewas("CARD_VERIFY_AMOUNT_GHS", "0.10"),
        card_refund_verify=os.getenv("CARD_REFUND_VERIFY", "true").strip().lower() not in ("false", "0", "no"),
        card_action_timeout_s=_int_setting("CARD_CHECK_TIMEOUT_HOURS", "24", 1, 168) * 3600,
        paystack_secret=secret,
        dashboard_user=os.getenv("DASHBOARD_USER", "admin").strip() or "admin",
        dashboard_password=password,
        charge_email=os.environ["CHARGE_EMAIL"].strip(),
        customer_email_domain=domain,
        max_charge_pesewas=_ghs_to_pesewas("MAX_CHARGE_GHS", "500"),
        send_per_minute=_int_setting("SEND_PER_MINUTE", "60", 1, 600),
        max_open_prompts=_int_setting("MAX_OPEN_PROMPTS", "150", 1, 5000),
        prompt_timeout_s=_int_setting("PROMPT_TIMEOUT_SECONDS", "300", 200, 3600),
        tz=ZoneInfo(os.getenv("TIMEZONE", "Africa/Accra").strip()),
        database_url=database_url,
        database_name=database_name,
        host=os.getenv("WEB_HOST", "").strip() or ("0.0.0.0" if on_render else "127.0.0.1"),
        # Render tells the app which port to use in PORT (default 10000)
        port=_int_setting("PORT", os.getenv("WEB_PORT", "8000"), 1, 65535),
    )


def load_config() -> Config:
    load_dotenv()
    missing = [key for key in REQUIRED if not os.getenv(key, "").strip()]
    if missing:
        raise SystemExit("Missing settings in .env: " + ", ".join(missing))

    secret = os.environ["PAYSTACK_SECRET_KEY"].strip()
    if not secret.startswith(("sk_test_", "sk_live_")):
        raise SystemExit("PAYSTACK_SECRET_KEY should start with sk_test_ or sk_live_")

    try:
        owner_ids = frozenset(
            int(part) for part in os.environ["OWNER_TELEGRAM_ID"].replace(" ", "").split(",") if part
        )
    except ValueError:
        raise SystemExit("OWNER_TELEGRAM_ID must be your numeric Telegram user ID (comma-separate several)")

    return Config(
        telegram_token=os.environ["TELEGRAM_BOT_TOKEN"].strip(),
        paystack_secret=secret,
        owner_ids=owner_ids,
        charge_email=os.environ["CHARGE_EMAIL"].strip(),
        max_charge_pesewas=_ghs_to_pesewas("MAX_CHARGE_GHS", "500"),
        daily_limit_pesewas=_ghs_to_pesewas("DAILY_LIMIT_GHS", "1000"),
        tz=ZoneInfo(os.getenv("TIMEZONE", "Africa/Accra").strip()),
        db_path=os.getenv("DB_PATH", "autodebit.db").strip(),
    )
