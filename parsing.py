"""Turning what you type into amounts, phone numbers, networks and schedules."""

import re
from dataclasses import dataclass
from datetime import time
from decimal import Decimal, InvalidOperation

NETWORK_NAMES = {
    "mtn": "MTN MoMo",
    "telecel": "Telecel Cash",
    "airteltigo": "AirtelTigo Money",
}

# Provider codes Paystack expects in mobile_money.provider
PAYSTACK_PROVIDER = {"mtn": "mtn", "telecel": "vod", "airteltigo": "atl"}

NETWORK_ALIASES = {
    "mtn": "mtn", "momo": "mtn",
    "telecel": "telecel", "vodafone": "telecel", "vod": "telecel",
    "airteltigo": "airteltigo", "at": "airteltigo", "atl": "airteltigo",
    "airtel": "airteltigo", "tigo": "airteltigo",
}

# Usual number prefixes. Numbers can be ported between networks, so a
# mismatch only produces a warning, never a refusal.
NETWORK_PREFIXES = {
    "mtn": {"024", "025", "053", "054", "055", "059"},
    "telecel": {"020", "050"},
    "airteltigo": {"026", "027", "056", "057"},
}

WEEKDAYS = {  # numbering used by python-telegram-bot: 0 = Sunday
    "sun": 0, "mon": 1, "tue": 2, "wed": 3, "thu": 4, "fri": 5, "sat": 6,
}
WEEKDAY_NAMES = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"]


class ParseError(ValueError):
    """Raised with a message that can be shown to the user as-is."""


def parse_amount(text: str) -> int:
    """'30', 'GHS 30', 'GH₵30.50', '30 cedis' -> amount in pesewas (3000, 3050)."""
    cleaned = text.strip().lower().replace(",", "")
    cleaned = re.sub(r"^(ghs|gh₵|gh¢|ghc|₵|¢|c)\s*", "", cleaned)
    cleaned = re.sub(r"\s*(ghs|cedis?|gh₵|₵)$", "", cleaned)
    if not re.fullmatch(r"\d+(\.\d{1,2})?", cleaned):
        raise ParseError(f"'{text}' is not an amount. Try something like 30 or 30.50")
    try:
        value = Decimal(cleaned)
    except InvalidOperation:
        raise ParseError(f"'{text}' is not an amount")
    pesewas = int(value * 100)
    if pesewas < 100:
        raise ParseError("The smallest amount is GH₵1.00")
    return pesewas


def looks_like_amount(text: str) -> bool:
    try:
        parse_amount(text)
        return True
    except ParseError:
        return False


def format_ghs(pesewas: int) -> str:
    return f"GH₵{Decimal(pesewas) / 100:,.2f}"


def normalize_phone(text: str) -> str:
    """'+233 24 123 4567', '233241234567', '241234567' -> '0241234567'."""
    digits = re.sub(r"[\s\-()+]", "", text)
    if not digits.isdigit():
        raise ParseError(f"'{text}' is not a phone number")
    if digits.startswith("233") and len(digits) == 12:
        digits = "0" + digits[3:]
    elif len(digits) == 9 and not digits.startswith("0"):
        digits = "0" + digits
    if len(digits) != 10 or not digits.startswith("0"):
        raise ParseError(f"'{text}' is not a 10-digit Ghana number like 0241234567")
    return digits


def parse_network(text: str) -> str:
    key = NETWORK_ALIASES.get(text.strip().lower())
    if not key:
        raise ParseError(f"Unknown network '{text}'. Use mtn, telecel or airteltigo")
    return key


def prefix_warning(network: str, phone: str) -> str | None:
    if phone[:3] not in NETWORK_PREFIXES[network]:
        return (f"Note: {phone[:3]} is not a usual {NETWORK_NAMES[network]} prefix. "
                "If the number was ported that is fine, otherwise check the network.")
    return None


def detect_network(phone: str) -> str | None:
    for network, prefixes in NETWORK_PREFIXES.items():
        if phone[:3] in prefixes:
            return network
    return None


EMAIL_RE = re.compile(r"[^@\s,;]+@[^@\s,;]+\.[A-Za-z]{2,}")


@dataclass
class BulkRow:
    line: int
    phone: str
    network: str
    amount_pesewas: int
    email: str | None = None
    name: str = ""


@dataclass
class BulkList:
    rows: list
    errors: list          # (line number, original text, reason)
    duplicates: list      # (line number, phone)
    header_skipped: bool = False


def parse_bulk_list(text: str, default_amount_pesewas: int | None, max_pesewas: int,
                    max_rows: int = 20000) -> BulkList:
    """One customer per line: '0241234567' or '0241234567, 50, telecel, ama@x.com, Ama Mensah'.
    After the number, any order: an amount, a network, an email, a name."""
    result = BulkList([], [], [])
    seen: set[str] = set()
    for number, raw in enumerate(text.splitlines(), start=1):
        line = raw.strip().strip('"')
        if not line or line.startswith("#"):
            continue
        parts = [p.strip().strip('"') for p in re.split(r"[,\t;]", line) if p.strip().strip('"')]
        try:
            phone = normalize_phone(parts[0])
        except ParseError as exc:
            first = not (result.rows or result.errors or result.duplicates or result.header_skipped)
            if first and re.search(r"[A-Za-z]", parts[0]):
                result.header_skipped = True       # e.g. "phone,amount" header row
                continue
            result.errors.append((number, raw, str(exc)))
            continue
        amount, network, email, name_parts, problem = default_amount_pesewas, None, None, [], None
        for part in parts[1:]:
            if EMAIL_RE.fullmatch(part):
                email = part
            elif part.lower() in NETWORK_ALIASES:
                network = NETWORK_ALIASES[part.lower()]
            elif looks_like_amount(part):
                amount = parse_amount(part)
            elif re.fullmatch(r"[\d.,₵\s]+", part):
                problem = f"'{part}' is not a valid amount"
            else:
                name_parts.append(part)
        network = network or detect_network(phone)
        if problem is None and network is None:
            problem = f"Can't tell the network for {phone[:3]}…; add mtn, telecel or airteltigo after the number"
        if problem is None and amount is None:
            problem = "No amount: set a default amount or add one after the number"
        if problem is None and amount > max_pesewas:
            problem = f"{format_ghs(amount)} is above the per-debit limit of {format_ghs(max_pesewas)}"
        if problem:
            result.errors.append((number, raw, problem))
            continue
        if phone in seen:
            result.duplicates.append((number, phone))
            continue
        if len(result.rows) >= max_rows:
            result.errors.append((number, raw, f"More than {max_rows} numbers; split into batches"))
            continue
        seen.add(phone)
        result.rows.append(BulkRow(number, phone, network, amount, email, " ".join(name_parts)[:80]))
    return result


def mask_phone(phone: str) -> str:
    return phone[:3] + "****" + phone[-3:]


def parse_clock(text: str) -> time:
    match = re.fullmatch(r"(\d{1,2})[:.](\d{2})", text.strip())
    if not match:
        raise ParseError(f"'{text}' is not a time. Use 24-hour HH:MM, like 08:00 or 18:30")
    hour, minute = int(match.group(1)), int(match.group(2))
    if hour > 23 or minute > 59:
        raise ParseError(f"'{text}' is not a valid time")
    return time(hour, minute)


@dataclass
class ScheduleSpec:
    freq: str              # daily | weekly | monthly
    day: int | None        # weekly: 0=Sun..6=Sat, monthly: 1..31 or -1 (last day)
    at: time

    def describe(self) -> str:
        clock = self.at.strftime("%H:%M")
        if self.freq == "daily":
            return f"every day at {clock}"
        if self.freq == "weekly":
            return f"every {WEEKDAY_NAMES[self.day]} at {clock}"
        if self.day == -1:
            return f"on the last day of every month at {clock}"
        return f"on day {self.day} of every month at {clock}"


def parse_schedule(words: list[str]) -> ScheduleSpec:
    """['daily','08:00'] | ['weekly','mon','08:00'] | ['monthly','1','09:00'] | ['monthly','last','09:00']"""
    if not words:
        raise ParseError("Say how often: daily, weekly or monthly")
    freq = words[0].lower()
    if freq == "daily":
        if len(words) != 2:
            raise ParseError("Format: daily HH:MM")
        return ScheduleSpec("daily", None, parse_clock(words[1]))
    if freq == "weekly":
        if len(words) != 3:
            raise ParseError("Format: weekly mon HH:MM")
        day = WEEKDAYS.get(words[1].lower()[:3])
        if day is None:
            raise ParseError(f"'{words[1]}' is not a weekday. Use mon, tue, wed, thu, fri, sat or sun")
        return ScheduleSpec("weekly", day, parse_clock(words[2]))
    if freq == "monthly":
        if len(words) != 3:
            raise ParseError("Format: monthly 1 HH:MM  (or monthly last HH:MM)")
        if words[1].lower() == "last":
            day = -1
        elif words[1].isdigit() and 1 <= int(words[1]) <= 31:
            day = int(words[1])
        else:
            raise ParseError(f"'{words[1]}' is not a day of the month (1-31 or last)")
        return ScheduleSpec("monthly", day, parse_clock(words[2]))
    raise ParseError(f"'{words[0]}' is not daily, weekly or monthly")
