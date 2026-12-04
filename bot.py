"""Telegram bot that debits your MTN MoMo / Telecel Cash wallets into your Paystack account.

Run:  python bot.py      (settings come from .env; see README.md)
"""

import logging
from datetime import time
from functools import wraps

from telegram import BotCommand, InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

from charges import FAILED, NEEDS_OTP, PENDING, SUCCESS, UNCONFIRMED, ChargeService
from config import Config, load_config
from parsing import (
    NETWORK_NAMES,
    ParseError,
    format_ghs,
    looks_like_amount,
    mask_phone,
    normalize_phone,
    parse_amount,
    parse_network,
    parse_schedule,
    prefix_warning,
    ScheduleSpec,
)
from paystack import Paystack, PaystackError
from storage import Store

log = logging.getLogger("autodebit")

WALLET_NAME_CHARS = set("abcdefghijklmnopqrstuvwxyz0123456789_-")
STATUS_ICON = {SUCCESS: "✅", FAILED: "❌", PENDING: "⏳", NEEDS_OTP: "🔢",
               UNCONFIRMED: "⚠️", "started": "⏳"}

COMMANDS = [
    ("help", "How to use the bot"),
    ("debit", "Debit now: /debit 30 momo  or  /debit 30 all"),
    ("addwallet", "Add a wallet: /addwallet momo mtn 0241234567"),
    ("wallets", "List your wallets"),
    ("removewallet", "Remove a wallet"),
    ("schedule", "Repeat a debit: /schedule 30 all daily 08:00"),
    ("schedules", "List schedules"),
    ("unschedule", "Stop a schedule: /unschedule 1"),
    ("history", "Recent debits"),
    ("check", "Re-check a debit: /check <reference>"),
    ("cancel", "Stop waiting for a code"),
]


# --- helpers --------------------------------------------------------------------------

def cfg_of(context) -> Config:
    return context.bot_data["config"]


def store_of(context) -> Store:
    return context.bot_data["store"]


def charges_of(context) -> ChargeService:
    return context.bot_data["charges"]


def wallet_label(wallet) -> str:
    return f"{wallet['name']} ({NETWORK_NAMES[wallet['network']]} {mask_phone(wallet['phone'])})"


def resolve_targets(store: Store, target: str) -> list:
    target = target.lower()
    if target == "all":
        wallets = store.wallets()
        if not wallets:
            raise ParseError("You have no wallets yet. Add one: /addwallet momo mtn 0241234567")
        return wallets
    wallet = store.wallet(target)
    if not wallet:
        names = ", ".join(w["name"] for w in store.wallets()) or "none yet"
        raise ParseError(f"No wallet called '{target}'. Your wallets: {names}")
    return [wallet]


def owner_only(handler):
    @wraps(handler)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
        user = update.effective_user
        if not user or user.id not in cfg_of(context).owner_ids:
            log.warning("Ignored message from user %s", user.id if user else "?")
            if update.callback_query:
                await update.callback_query.answer("This bot is private.", show_alert=True)
            elif update.effective_message:
                await update.effective_message.reply_text("This bot is private.")
            return
        return await handler(update, context)
    return wrapper


def help_text(config: Config) -> str:
    mode = ("🔴 LIVE mode: real money moves." if config.live else
            "🧪 TEST mode: no real money moves. Paystack's MTN test number 0551234987 "
            "always succeeds.")
    return (
        f"MoMo auto-debit bot\n{mode}\n\n"
        "Wallets\n"
        "/addwallet momo mtn 0241234567\n"
        "/addwallet tcash telecel 0201234567\n"
        "/wallets   /removewallet momo\n\n"
        "Debit now\n"
        "Just type an amount, e.g. 30, then pick a wallet.\n"
        "/debit 30 momo   or   /debit 30 all\n\n"
        "Repeat automatically\n"
        "/schedule 30 all daily 08:00\n"
        "/schedule 30 momo weekly mon 08:00\n"
        "/schedule 50 tcash monthly 1 09:00\n"
        "/schedules   /unschedule 1\n\n"
        "Records\n"
        "/history   /check <reference>   /cancel\n\n"
        "Each debit sends a prompt to the phone: approve it with your PIN within 3 minutes. "
        "The money lands in your Paystack balance and is paid out to your settlement "
        "MoMo number or bank.\n"
        f"Limits: {format_ghs(config.max_charge_pesewas)} per debit, "
        f"{format_ghs(config.daily_limit_pesewas)} per day."
    )


# --- debit flow -----------------------------------------------------------------------

async def report(context, chat_id: int, result, amount: int, label: str) -> None:
    ref = result.reference
    if result.status == SUCCESS:
        text = f"✅ {format_ghs(amount)} debited from {label}.\nRef: {ref}"
    elif result.status == FAILED:
        text = f"❌ Debit from {label} failed: {result.message or 'no reason given'}\nRef: {ref}"
    else:
        text = (f"⚠️ No final answer yet for {label} ({format_ghs(amount)}). "
                f"Check later with /check {ref}")
    await context.bot.send_message(chat_id, text)


async def run_debits(context, chat_id: int, amount: int, wallets: list, source: str) -> None:
    """Debits each wallet in turn (one prompt at a time, so dual-SIM phones don't clash)."""
    service = charges_of(context)
    for wallet in wallets:
        label = wallet_label(wallet)
        try:
            await context.bot.send_message(chat_id, f"⏳ Debiting {format_ghs(amount)} from {label}…")
            result = await service.start(wallet, amount, source)
            if result.status == NEEDS_OTP:
                context.chat_data.setdefault("awaiting_otp", []).append(result.reference)
                await context.bot.send_message(
                    chat_id,
                    f"🔢 Paystack needs a code for {label}: {result.message or 'check your phone'}\n"
                    "Reply with the code, or /cancel.")
                continue
            if result.status == PENDING:
                await context.bot.send_message(
                    chat_id,
                    f"📲 Approve the {format_ghs(amount)} prompt on {mask_phone(wallet['phone'])} "
                    f"with your PIN within 3 minutes.\nPaystack: {result.message or 'prompt sent'}")
                result = await service.wait_for_result(result.reference)
            await report(context, chat_id, result, amount, label)
        except Exception as exc:  # a background task: tell the user instead of failing silently
            log.exception("Debit from %s failed", wallet["name"])
            await context.bot.send_message(chat_id, f"❌ Debit from {label} hit an error: {exc}")


async def launch_debit(context, chat_id: int, amount: int, wallets: list, source: str) -> bool:
    problem = charges_of(context).limit_problem(amount * len(wallets), amount)
    if problem:
        await context.bot.send_message(chat_id, f"🚫 Not debited. {problem}")
        return False
    context.application.create_task(
        run_debits(context, chat_id, amount, wallets, source), update=None)
    return True


async def offer_wallet_choice(update: Update, context, amount: int) -> None:
    wallets = store_of(context).wallets()
    if not wallets:
        await update.effective_message.reply_text(
            "Add a wallet first, e.g. /addwallet momo mtn 0241234567")
        return
    rows = [[InlineKeyboardButton(wallet_label(w), callback_data=f"debit:{amount}:{w['name']}")]
            for w in wallets]
    if len(wallets) > 1:
        rows.append([InlineKeyboardButton(
            f"All wallets ({format_ghs(amount * len(wallets))} total)",
            callback_data=f"debit:{amount}:*all")])
    rows.append([InlineKeyboardButton("Cancel", callback_data="cancel")])
    await update.effective_message.reply_text(
        f"Debit {format_ghs(amount)} from which wallet?", reply_markup=InlineKeyboardMarkup(rows))


# --- command handlers -----------------------------------------------------------------

@owner_only
async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    await update.effective_message.reply_text(help_text(cfg_of(context)))


@owner_only
async def cmd_addwallet(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if len(context.args) != 3:
        await update.effective_message.reply_text(
            "Format: /addwallet <name> <mtn|telecel|airteltigo> <phone>\n"
            "Example: /addwallet momo mtn 0241234567")
        return
    name = context.args[0].lower()
    if name == "all" or not (1 <= len(name) <= 20) or not set(name) <= WALLET_NAME_CHARS:
        await update.effective_message.reply_text(
            "Wallet names use letters, numbers, - or _ (max 20), and can't be 'all'.")
        return
    try:
        network = parse_network(context.args[1])
        phone = normalize_phone(context.args[2])
    except ParseError as exc:
        await update.effective_message.reply_text(str(exc))
        return
    store_of(context).save_wallet(name, network, phone)
    text = f"Saved wallet '{name}': {NETWORK_NAMES[network]} {mask_phone(phone)}"
    warning = prefix_warning(network, phone)
    if warning:
        text += "\n" + warning
    await update.effective_message.reply_text(text)


@owner_only
async def cmd_wallets(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    wallets = store_of(context).wallets()
    if not wallets:
        await update.effective_message.reply_text(
            "No wallets yet. Add one: /addwallet momo mtn 0241234567")
        return
    await update.effective_message.reply_text(
        "Your wallets:\n" + "\n".join("• " + wallet_label(w) for w in wallets))


@owner_only
async def cmd_removewallet(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if len(context.args) != 1:
        await update.effective_message.reply_text("Format: /removewallet <name>")
        return
    store = store_of(context)
    name = context.args[0].lower()
    if not store.remove_wallet(name):
        await update.effective_message.reply_text(f"No wallet called '{name}'.")
        return
    text = f"Removed wallet '{name}'."
    using = [s["id"] for s in store.schedules() if s["target"] == name]
    if using:
        text += (" Schedule " + ", ".join(f"#{i}" for i in using) +
                 " used it and will be skipped; stop with /unschedule.")
    await update.effective_message.reply_text(text)


@owner_only
async def cmd_debit(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not context.args or len(context.args) > 2:
        await update.effective_message.reply_text(
            "Format: /debit <amount> [wallet|all]\nExample: /debit 30 momo")
        return
    try:
        amount = parse_amount(context.args[0])
        if len(context.args) == 1:
            await offer_wallet_choice(update, context, amount)
            return
        wallets = resolve_targets(store_of(context), context.args[1])
    except ParseError as exc:
        await update.effective_message.reply_text(str(exc))
        return
    await launch_debit(context, update.effective_chat.id, amount, wallets, "manual")


@owner_only
async def on_button(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    query = update.callback_query
    await query.answer()
    if query.data == "cancel":
        await query.edit_message_text("Cancelled. Nothing was debited.")
        return
    try:
        _, amount_text, target = query.data.split(":", 2)
        amount = int(amount_text)
        wallets = resolve_targets(store_of(context), "all" if target == "*all" else target)
    except (ValueError, ParseError) as exc:
        await query.edit_message_text(f"Can't do that: {exc}")
        return
    names = ", ".join(w["name"] for w in wallets)
    await query.edit_message_text(f"Debit {format_ghs(amount)} from {names}: starting.")
    await launch_debit(context, update.effective_chat.id, amount, wallets, "manual")


@owner_only
async def on_text(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    text = (update.effective_message.text or "").strip()
    awaiting = context.chat_data.get("awaiting_otp") or []
    if awaiting and text.isdigit():
        reference = awaiting.pop(0)
        context.application.create_task(
            finish_with_otp(context, update.effective_chat.id, reference, text), update=None)
        return
    if looks_like_amount(text):
        await offer_wallet_choice(update, context, parse_amount(text))
        return
    await update.effective_message.reply_text("Type an amount like 30, or see /help.")


async def finish_with_otp(context, chat_id: int, reference: str, otp: str) -> None:
    service = charges_of(context)
    charge = store_of(context).charge(reference)
    amount = charge["amount_pesewas"] if charge else 0
    wallet = store_of(context).wallet(charge["wallet"]) if charge else None
    label = wallet_label(wallet) if wallet else (charge["wallet"] if charge else reference)
    try:
        await context.bot.send_message(chat_id, "Submitting the code…")
        result = await service.submit_otp(reference, otp)
        if result.status == PENDING:
            await context.bot.send_message(
                chat_id, f"📲 Now approve the prompt on your phone.\nPaystack: {result.message}")
            result = await service.wait_for_result(reference)
        await report(context, chat_id, result, amount, label)
    except Exception as exc:
        log.exception("OTP submit failed for %s", reference)
        await context.bot.send_message(chat_id, f"❌ Submitting the code hit an error: {exc}")


@owner_only
async def cmd_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    awaiting = context.chat_data.pop("awaiting_otp", [])
    for reference in awaiting:
        store_of(context).update_charge(reference, FAILED, "Cancelled before entering the code")
    await update.effective_message.reply_text(
        "Stopped waiting for a code." if awaiting else "Nothing to cancel.")


@owner_only
async def cmd_schedule(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    usage = ("Format: /schedule <amount> <wallet|all> daily HH:MM\n"
             "        /schedule <amount> <wallet|all> weekly mon HH:MM\n"
             "        /schedule <amount> <wallet|all> monthly 1 HH:MM\n"
             "Example: /schedule 30 all daily 08:00")
    if len(context.args) < 4:
        await update.effective_message.reply_text(usage)
        return
    store, config = store_of(context), cfg_of(context)
    try:
        amount = parse_amount(context.args[0])
        target = context.args[1].lower()
        resolve_targets(store, target)
        spec = parse_schedule(context.args[2:])
    except ParseError as exc:
        await update.effective_message.reply_text(f"{exc}\n\n{usage}")
        return
    if amount > config.max_charge_pesewas:
        await update.effective_message.reply_text(
            f"{format_ghs(amount)} is above your per-debit limit of "
            f"{format_ghs(config.max_charge_pesewas)} (MAX_CHARGE_GHS in .env).")
        return
    schedule_id = store.add_schedule(amount, target, spec.freq, spec.day,
                                     spec.at.strftime("%H:%M"), update.effective_chat.id)
    register_job(context.application, store.schedule(schedule_id))
    await update.effective_message.reply_text(
        f"🗓️ Schedule #{schedule_id}: {format_ghs(amount)} from {target} {spec.describe()} "
        f"({config.tz.key} time).\nEach time, approve the prompt on your phone with your PIN.\n"
        f"Stop it with /unschedule {schedule_id}")


def describe_row(row) -> str:
    spec = ScheduleSpec(row["freq"], row["day"], time(*map(int, row["at"].split(":"))))
    return f"#{row['id']}: {format_ghs(row['amount_pesewas'])} from {row['target']} {spec.describe()}"


@owner_only
async def cmd_schedules(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    rows = store_of(context).schedules()
    if not rows:
        await update.effective_message.reply_text(
            "No schedules. Example: /schedule 30 all daily 08:00")
        return
    await update.effective_message.reply_text(
        "Schedules:\n" + "\n".join("• " + describe_row(r) for r in rows))


@owner_only
async def cmd_unschedule(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if len(context.args) != 1 or not context.args[0].lstrip("#").isdigit():
        await update.effective_message.reply_text("Format: /unschedule <number>, e.g. /unschedule 1")
        return
    schedule_id = int(context.args[0].lstrip("#"))
    if not store_of(context).deactivate_schedule(schedule_id):
        await update.effective_message.reply_text(f"No active schedule #{schedule_id}.")
        return
    for job in context.application.job_queue.get_jobs_by_name(f"schedule-{schedule_id}"):
        job.schedule_removal()
    await update.effective_message.reply_text(f"Stopped schedule #{schedule_id}.")


@owner_only
async def cmd_history(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    rows = store_of(context).recent_charges(10)
    if not rows:
        await update.effective_message.reply_text("No debits yet.")
        return
    lines = []
    for r in rows:
        icon = STATUS_ICON.get(r["status"], "•")
        when = r["created_at"][:16].replace("T", " ")
        lines.append(f"{icon} {when}  {format_ghs(r['amount_pesewas'])}  {r['wallet']}  "
                     f"[{r['source']}]\n    {r['reference']}")
    await update.effective_message.reply_text("Last debits:\n" + "\n".join(lines))


@owner_only
async def cmd_check(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if len(context.args) != 1:
        await update.effective_message.reply_text("Format: /check <reference> (see /history)")
        return
    reference = context.args[0]
    charge = store_of(context).charge(reference)
    try:
        result = await charges_of(context).check(reference)
    except PaystackError as exc:
        await update.effective_message.reply_text(f"Paystack says: {exc}")
        return
    label = charge["wallet"] if charge else "that debit"
    amount = charge["amount_pesewas"] if charge else 0
    await report(context, update.effective_chat.id, result, amount, label)


# --- schedules ------------------------------------------------------------------------

async def scheduled_debit(context: ContextTypes.DEFAULT_TYPE) -> None:
    schedule_id = context.job.data
    store = store_of(context)
    row = store.schedule(schedule_id)
    if not row:
        context.job.schedule_removal()
        return
    try:
        wallets = resolve_targets(store, row["target"])
    except ParseError as exc:
        await context.bot.send_message(row["chat_id"], f"🗓️ Schedule #{schedule_id} skipped: {exc}")
        return
    await context.bot.send_message(row["chat_id"], f"🗓️ Running schedule #{schedule_id}.")
    await launch_debit(context, row["chat_id"], row["amount_pesewas"], wallets,
                       f"schedule#{schedule_id}")


def register_job(application: Application, row) -> None:
    config: Config = application.bot_data["config"]
    hour, minute = map(int, row["at"].split(":"))
    when = time(hour, minute, tzinfo=config.tz)
    kwargs = {"data": row["id"], "name": f"schedule-{row['id']}", "chat_id": row["chat_id"]}
    queue = application.job_queue
    if row["freq"] == "daily":
        queue.run_daily(scheduled_debit, when, **kwargs)
    elif row["freq"] == "weekly":
        queue.run_daily(scheduled_debit, when, days=(row["day"],), **kwargs)
    else:
        queue.run_monthly(scheduled_debit, when, day=row["day"], **kwargs)


# --- wiring ---------------------------------------------------------------------------

async def on_error(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    log.error("Unhandled error", exc_info=context.error)
    if isinstance(update, Update) and update.effective_chat:
        await context.bot.send_message(update.effective_chat.id,
                                       f"Something went wrong: {context.error}")


async def post_init(application: Application) -> None:
    for row in application.bot_data["store"].schedules():
        register_job(application, row)
    try:
        await application.bot.set_my_commands([BotCommand(c, d) for c, d in COMMANDS])
    except Exception:
        log.warning("Could not set the command menu", exc_info=True)


async def post_shutdown(application: Application) -> None:
    await application.bot_data["paystack"].aclose()


def build_application(config: Config, paystack: Paystack | None = None) -> Application:
    paystack = paystack or Paystack(config.paystack_secret)
    store = Store(config.db_path, config.tz)
    application = (Application.builder().token(config.telegram_token)
                   .post_init(post_init).post_shutdown(post_shutdown).build())
    application.bot_data.update(config=config, store=store, paystack=paystack,
                                charges=ChargeService(config, store, paystack))

    handlers = {
        "start": cmd_help, "help": cmd_help, "addwallet": cmd_addwallet,
        "wallets": cmd_wallets, "removewallet": cmd_removewallet, "debit": cmd_debit,
        "schedule": cmd_schedule, "schedules": cmd_schedules, "unschedule": cmd_unschedule,
        "history": cmd_history, "check": cmd_check, "cancel": cmd_cancel,
    }
    for command, handler in handlers.items():
        application.add_handler(CommandHandler(command, handler))
    application.add_handler(CallbackQueryHandler(on_button))
    application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text))
    application.add_error_handler(on_error)
    return application


def main() -> None:
    logging.basicConfig(format="%(asctime)s %(levelname)s %(name)s: %(message)s", level=logging.INFO)
    logging.getLogger("httpx").setLevel(logging.WARNING)  # its URLs would contain your bot token
    config = load_config()
    application = build_application(config)
    log.info("Starting in %s mode", "LIVE" if config.live else "TEST")
    application.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()
