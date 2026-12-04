# MoMo auto-debit for Paystack

This project has two tools that share the same Paystack code:

| Tool | Use it to | Start it with |
|---|---|---|
| **Web dashboard** | Paste or upload a list of customer numbers (5,000 or more) and charge them all through a queue, by MoMo PIN prompt (Paystack or Hubtel), **saved card** (Paystack) or **MoMo auto-debit** (Hubtel), with live results | `python web.py` |
| **Telegram bot** | Debit your own MoMo / Telecel wallets on demand or on a schedule | `python bot.py` |

Both work with **MTN MoMo, Telecel Cash and AirtelTigo Money**. The money goes into your Paystack balance, and Paystack pays it out to your settlement account (your MoMo merchant number or bank).

## Read this first: MoMo needs a PIN every time, saved cards don't

**Mobile money:** each charge sends a prompt to the customer's phone. The charge only goes through if they approve it with their wallet PIN **within about 3 minutes**. Paystack does not keep a reusable approval for mobile money. This means:

- Being an existing Paystack customer does **not** let anyone debit that person silently. A second charge is a second prompt, and they can decline it.
- Nobody loses money without approving. The thing to guard against is *your own system* sending someone two prompts. The dashboard is built to prevent that (see below).
- Tell customers before you run a batch. An unexpected prompt is often declined.

**Cards:** after a customer pays you once by card, Paystack gives you a reusable code for that card, and later charges go through **without any prompt**. The dashboard's **Saved payments** page uses this (see below).

**MoMo auto-debit:** Paystack can't do this, but **Hubtel's Direct Debit** can, for MTN and Telecel numbers. The customer approves your Hubtel account once on their phone, then later charges need no PIN. Turn it on in **Settings** (see "Paystack or Hubtel" below).

---

# Web dashboard (bulk debits)

```
Paste numbers ─► Check list ─► Start ─► queue sends prompts at a steady pace ─► customers approve with PIN
                                                │                                        │
                                   live table: queued · waiting for PIN · paid · failed · expired
```

## Setup

1. Install **Python 3.10+**, then in this folder run:
   ```bash
   pip install -r requirements.txt
   ```
2. Copy `.env.example` to `.env` and fill in:
   - `PAYSTACK_SECRET_KEY`: from Paystack → Settings → API Keys & Webhooks. **Start with the test key** (`sk_test_…`).
   - `CHARGE_EMAIL`: your business email.
   - `DASHBOARD_PASSWORD`: a password of your own, at least 10 characters.
3. Start it:
   ```bash
   python web.py
   ```
4. Open **http://127.0.0.1:8000**. The sign-in page opens: enter `admin` (or your `DASHBOARD_USER`) and your password. You stay signed in on that device for 12 hours, and **Sign out** is at the bottom of the side menu.

   After 8 wrong passwords from one address, sign-in is locked for 15 minutes. Changing `DASHBOARD_PASSWORD` signs everyone out.

## Using it

1. Press **New collection**. **Paste numbers** into the box, or **upload a CSV/TXT** file (an Excel export works).
   One customer per line. After the number you can add an amount, a network, an email or a name, in any order, separated by commas:
   ```
   0241234567
   0201234567, 50
   0551234987, 30, Ama Mensah
   +233 26 123 4567, airteltigo, kofi@example.com
   ```
   Lines without an amount use **Amount for everyone**. A header row like `phone,amount` is ignored.
2. Press **Check list**. Nothing is charged yet. You'll see:
   - how many numbers will be charged, and the total,
   - the count per network,
   - duplicates removed, numbers already paid recently, and lines with problems (each with the reason).
3. Press **Start collection**, and confirm. You can also choose **Save as paused** to start it later.
4. Watch the collection: the large gold figure shows how much has come in, and the bar below it shows paid, waiting, failed and queued customers. Each number moves from *Queued* to *Waiting for PIN*, then to *Paid*, *Failed* or *Expired*.
   - **Pause / Resume**: stops or restarts sending new prompts. Prompts already sent stay valid.
   - **Retry failed**: sends new prompts to failed and expired numbers only.
   - **Cancel collection**: numbers not yet prompted are skipped.
   - **Download CSV**: every number with its status, Paystack reference and reason.

## How it stops anyone being charged twice

- **A number appears only once per batch.** Duplicates are removed when you check the list, and the database refuses them too.
- **No new prompt while one is open.** A number never gets a prompt if it already has one waiting, in this batch or any other.
- **Recent payers are skipped.** Numbers that paid in the last *N* hours (24 by default) are skipped. You set this on the form; use 0 to turn it off.
- **Every attempt has its own reference.** Paystack itself rejects a reused reference.
- **Uncertain sends are checked, not resent.** If the internet drops mid-request, the dashboard asks Paystack what happened instead of sending again. The same happens after a crash or restart.
- **"Retry failed" checks first.** It never touches paid numbers. Before re-prompting someone, it asks Paystack whether their earlier attempt went through late. If it did, the number is marked paid and gets no new prompt.
- **Double payments are flagged.** If one ever slips through (for example, a customer approves a very late prompt), the row says **"Paid twice"** so you can refund one from your Paystack dashboard.

## Speed

`SEND_PER_MINUTE` (default 60) sets the pace, so 5,000 numbers take about 85 minutes. `MAX_OPEN_PROMPTS` (default 150) caps how many prompts can be waiting for a PIN at once. If Paystack starts refusing requests for being too fast, lower `SEND_PER_MINUTE`.

## Webhook (optional, faster updates)

The dashboard works **without** a webhook: it checks each charge with Paystack every ~20 seconds. A webhook only makes the *Paid* status appear sooner. Card sign-ups don't need it either, because the page the customer returns to after paying confirms the card.

- **Does your business already use the Paystack webhook URL** for your website or app? Then **leave it alone**: Paystack allows one URL per mode, and changing it would break your existing integration.
- If the URL is free, set it in Paystack → Settings → API Keys & Webhooks to `https://YOUR-DOMAIN/paystack/webhook`. That needs the dashboard to be reachable over HTTPS (see below).
- Every bulk charge carries `metadata.source = "bulk-debit"`, so your existing webhook code can tell these charges apart and ignore them.

## Running it on a server

- Keep `WEB_HOST=127.0.0.1` and put the dashboard behind **HTTPS** (for example Caddy or nginx), or reach it through an SSH tunnel. Don't open the sign-in page to the internet over plain `http`, because your password would travel unencrypted.
- Run it as a service so it restarts on its own. Swap `bot.py` for `web.py` in the systemd example in the Telegram section.
- For the card sign-up link, customers must reach `/save-card/…` and `/card/callback` on your https address. Those two pages are public, and everything else stays behind your password.
- Everything is stored in `bulk.db`. Back it up: it's your record of who paid.

## Saved cards (automatic, no prompt)

Open **Saved cards** in the side menu.

### How customers save a card

1. In `.env`, set `BUSINESS_NAME` and `PUBLIC_BASE_URL`: the **https** address where customers can reach this server (for example `https://pay.yourbusiness.com`). Then restart.
2. Copy the **card sign-up link** from the Saved cards tab and send it to customers by SMS, WhatsApp or email.
3. On the link, the customer:
   - enters their name, phone number and email,
   - ticks a box agreeing to be charged (the wording is set by `CARD_CONSENT_TEXT`),
   - is taken to Paystack's secure checkout, and pays **GH₵0.10** once by card. This confirms the card, and Paystack asks for their OTP on this first payment.
4. The card is saved under their phone number, and the GH₵0.10 is refunded automatically (`CARD_REFUND_VERIFY`). The time and the wording they agreed to are stored with the card.

Your server never sees the card number: customers type it on Paystack's page. If a card can't be charged again automatically, it isn't saved and the customer is asked to use another card. **New link** makes a fresh link and switches off the old one.

### Cards your system already saved

If your website or app already stores Paystack saved-card codes (`AUTH_…`), open **Import** and paste one per line: `phone, email, AUTH_code, name`. The email must be the exact one the card was saved with, because Paystack refuses a saved card charged with any other email.

### Charging saved cards in a batch

In **New collection**, set **Charge by** to one of:

| Option | What happens |
|---|---|
| MoMo prompt | Everyone gets a MoMo prompt (as before) |
| Saved card first | Customers with a saved card are charged on the card, with no prompt. Everyone else gets a MoMo prompt |
| Saved card only | Only customers with a saved card are charged. The rest are skipped |

**Check list** shows how many will go by card and how many by MoMo. The collection table's **Charged by** column shows the card (e.g. *Visa •••• 4081*) or the network.

Sometimes the customer's bank still wants them to confirm a card charge. The row then shows **Needs bank check** with a **Copy link** button: send that link to the customer. The dashboard checks every few minutes, and marks the charge *Expired* if it isn't done within `CARD_CHECK_TIMEOUT_HOURS` (24 by default). While a bank check is open, that number won't be charged again.

All the double-charge protection above applies to cards too. If a customer asks you to stop charging their card, press **Remove** next to it in Saved cards.

**Be clear with customers.** Tell them what you'll charge and how often, and how to stop it. Card customers who don't recognise a charge can dispute it with their bank, and disputes cost you money.

## Hosting on Render

The dashboard page and its API run as **one** Render web service: the same Python app serves both. `render.yaml` describes it:

- **Instance:** Starter ($7/month). The Free type doesn't work for this app: Render puts free services to sleep after 15 idle minutes, which would stop a running queue, and it wipes their files.
- **Disk:** a 1 GB persistent disk at `/var/data` (about $0.25/month). `bulk.db`, which holds your batches, payment history and saved cards, lives there, so it survives deploys and restarts.
- **Auto-deploy:** Render redeploys on every push to `main`.
- **Health check:** Render checks `/healthz`.

To set it up from the Render dashboard:

1. Choose **New → Blueprint**, pick the GitHub repo, then **Apply**.
2. When Render asks, fill in `PAYSTACK_SECRET_KEY`, `DASHBOARD_PASSWORD`, `CHARGE_EMAIL` and `BUSINESS_NAME`. Leave `PUBLIC_BASE_URL` empty to use the service's own `https://….onrender.com` address.
3. Open `https://<your-service>.onrender.com`, and sign in with `DASHBOARD_USER` (default `admin`) and `DASHBOARD_PASSWORD`.

On Render the app listens on `0.0.0.0:$PORT` by itself, and the card sign-up link uses the service's https address. Keep it to **one instance** (the disk already enforces this), because the queue runs inside the web process.

## Paystack or Hubtel (Settings page)

Open **Settings** in the side menu:

| Setting | Choices |
|---|---|
| **MoMo PIN prompts** | **Paystack** or **Hubtel**. Both cover MTN, Telecel and AirtelTigo. Switching applies from the next customer; prompts already sent finish with the provider that sent them. |
| **MoMo auto-debit** | On or off. Uses Hubtel Direct Debit (MTN and Telecel). |
| **Default for new collections** | PIN prompt, Saved payment first, or Saved payment only. |

Cards always go through Paystack. Every charge records which provider handled it, and the dashboard checks each result with that provider's own status API.

### Setting up Hubtel

1. In your Hubtel business account, open **Develop → API keys** (API ID and API Key) and **Develop → Account IDs** (the **Collection / "POS sales"** account number).
2. Ask your **Hubtel Retail Systems Engineer** to:
   - enable mobile money **receive** and **Direct Debit** on your keys;
   - **allowlist your server's IP address**. Hubtel accepts 4 at most, and refuses everything else with a 403.
3. In Render (service → **Environment**), add `HUBTEL_API_ID`, `HUBTEL_API_KEY` and `HUBTEL_ACCOUNT_NUMBER`. To test first, also set `HUBTEL_SANDBOX=true`. Then redeploy.
4. In **Settings**, choose Hubtel for prompts and/or turn on MoMo auto-debit, then **Save settings**.
5. Under **Connection details** you'll find:
   - the two Hubtel callback URLs and the Paystack webhook URL, to give the providers if asked;
   - a **Check** button that shows the address Hubtel sees from your server.

**About the IP allowlist on Render:** Render's standard outbound addresses are shared with other customers in the same region and aren't guaranteed to stay the same. For live use, route Hubtel calls through a fixed-IP proxy (for example QuotaGuard) by setting `HUBTEL_PROXY_URL`, and allowlist the proxy's addresses. Render also sells dedicated IPs on its Pro workspace plan.

**Sandbox test numbers** (with `HUBTEL_SANDBOX=true`): `0240000001` approves, `0240000002` has insufficient funds, `0240000003` declines, `0240000004` never answers (expires).

### MoMo auto-debit for customers

With auto-debit on, the **Saved payments** page shows a **MoMo auto-debit link**. The customer:
1. opens the link and enters their name, MTN or Telecel number and network;
2. ticks the box agreeing to be debited without a PIN, and presses **Send approval request**;
3. approves Hubtel's request on their phone. On MTN, if it doesn't pop up, they can dial `*170#` → My Wallet → My Approvals. If their number already has auto-debit with another business, they get an SMS code and type it on the page instead.

The page updates by itself when the approval comes through, and the customer appears under **Saved payments → MoMo auto-debit**. Collections set to **Saved payment first** or **Saved payment only** then debit them with no prompt. **Remove** also asks Hubtel to cancel the approval.

AutoDesk never asks for or stores a customer's PIN. The approval is held by Hubtel and the network; AutoDesk only keeps a record of it. A number can try 3 times an hour, and one connection 10 times an hour.

**Settings on the Free plan:** the Free plan's database resets on restart, which also resets Settings. To keep your choices, set `PROMPT_PROVIDER`, `MOMO_AUTODEBIT` and `DEFAULT_CHARGE_BY` in Render. Approved auto-debit records also live in that database, so for real use move to a paid plan with a disk.

## Going live

Put your **live secret key** (`sk_live_…`) in `.env` and restart. The badge in the side menu turns red and says **Live mode**. Do a small batch of 2–3 of your own numbers first. Paystack charges its normal fee on each transaction.

---

# Telegram bot (your own wallets)

A Telegram bot that debits your own MTN MoMo / Telecel wallets when you type an amount, or on a schedule.

## Setup

1. Message **@BotFather** on Telegram, send `/newbot`, and copy the token.
2. Message **@userinfobot** to get your numeric Telegram ID.
3. In `.env`, fill in `TELEGRAM_BOT_TOKEN`, `OWNER_TELEGRAM_ID`, `PAYSTACK_SECRET_KEY` and `CHARGE_EMAIL`.
4. Run `python bot.py`. In Telegram, send `/start`, then `/addwallet momo mtn 0551234987`, then type `30`. In test mode, `0551234987` is Paystack's MTN test number and always succeeds.

## Commands

| What | Command |
|---|---|
| Add a wallet | `/addwallet momo mtn 0241234567` · `/addwallet tcash telecel 0201234567` |
| List / remove wallets | `/wallets` · `/removewallet momo` |
| Debit now | Type an amount (e.g. `30`) and tap a wallet, or `/debit 30 momo`, or `/debit 30 all` |
| Repeat a debit | `/schedule 30 all daily 08:00` · `/schedule 30 momo weekly mon 08:00` · `/schedule 50 tcash monthly 1 09:00` |
| List / stop schedules | `/schedules` · `/unschedule 1` |
| History / re-check | `/history` · `/check abot_…` |
| Stop waiting for a code | `/cancel` |

The bot only answers the IDs in `OWNER_TELEGRAM_ID`. It enforces `MAX_CHARGE_GHS` per debit and `DAILY_LIMIT_GHS` per day. Schedules only run while `python bot.py` is running.

### Example systemd service (Linux)
```ini
# /etc/systemd/system/autodebit.service
[Unit]
Description=MoMo auto-debit
After=network-online.target

[Service]
WorkingDirectory=/home/you/momo-autodebit-bot
ExecStart=/usr/bin/python3 bot.py
Restart=always

[Install]
WantedBy=multi-user.target
```
Then run `sudo systemctl enable --now autodebit`. For the dashboard, use `web.py` instead of `bot.py` (and a different service name).

---

## Troubleshooting

- **Many "Expired"**: customers didn't approve in time. Let them know a prompt is coming, then use **Retry failed**.
- **A prompt didn't appear**: check the network column. Ported numbers may need the network written after the number (`0241234567, telecel`). On MTN, a pending approval can usually be found by dialling `*170#` → My Wallet → My Approvals.
- **"Paystack asked for a code"**: that wallet needs an extra step the customer must do themselves. The number is marked failed.
- **"Link not valid" on the card sign-up page**: someone pressed **New link**, or `PUBLIC_BASE_URL` isn't set. Copy the current link from Saved cards.
- **Card charges fail with "Insufficient funds" or "Declined"**: the card was declined by the bank. Use **Retry failed** later, or charge those customers by MoMo prompt in a new batch.
- **"Wrong username or password"**: the username is `DASHBOARD_USER` (default `admin`), not your email. Both values are in `.env` locally, or on the service's Environment page in Render. Restart or redeploy after changing them.

## Files

| File | Purpose |
|---|---|
| `web.py` | Dashboard server: login, API, Paystack webhook |
| `static/index.html` | The dashboard page |
| `bulk_queue.py` | The queue: pacing, status checks, double-charge protection |
| `bulk_store.py` | Batches, numbers, saved cards and card sign-ups in SQLite |
| `card_signup.py` | Card sign-up link: Paystack checkout, saving the card, refund |
| `static/save-card.html` | The page customers open to save their card |
| `bot.py`, `charges.py`, `storage.py` | Telegram bot |
| `paystack.py` | The only code that talks to Paystack |
| `hubtel.py` | The only code that talks to Hubtel (prompts, Direct Debit, approvals, status checks) |
| `momo_signup.py` | MoMo auto-debit sign-up: Hubtel approval by USSD or SMS code |
| `static/save-momo.html` | The page customers open to turn on MoMo auto-debit |
| `parsing.py` | Amounts, phone numbers, networks, pasted lists |
| `config.py` | Reads `.env` |
| `tests/` | Offline tests: `pip install pytest && python -m pytest -q` |

## Fully automatic mobile money (no PIN each time)

This is built in through Hubtel Direct Debit (see "MoMo auto-debit for customers" above). MTN's own MoMo API also has a pre-approval product, if you ever want to connect to MTN directly. Background: for **mobile money** without a prompt, you need a mandate the customer approves once. **MTN's MoMo Collections API** has a *pre-approval* call for this (MTN wallets only), and **Hubtel** offers direct debit for MTN and Telecel. Both need merchant onboarding with them. `paystack.py` is the only gateway-specific file, so another gateway can be added later.
