"""StarSwap | تبديل النجوم — Telegram Stars exchange bot.

Model: a user sells Telegram Stars to the bot at RATE_USD_PER_STAR
(default 0.006 USD/star, so 1000 stars = $6.00) and is paid in TON to
their own wallet. Telegram's developer reward is ~$0.013/star, so the
spread is the operator's margin before fees.

Flow: /start -> enter stars amount -> quote (USD + TON at live price)
-> enter TON wallet -> bot sends a Stars invoice (currency XTR) ->
on successful_payment (idempotent by charge id) a payout order is
created -> automatic TON payout engine pays it when configured.

Automatic payout safety (same pattern as robot-gram-bot/payout.py):
* Disabled unless AUTO_PAYOUT=1 AND a funded operator wallet is set in
  env (TON_WALLET_MNEMONIC / TON_WALLET_PRIVATE_KEY). Secrets only in
  env, never in code/chat/git.
* Stdlib has no TON signing library: EnvWalletSigner is a documented
  adapter the operator must implement (e.g. pytoniq) and test on
  testnet. Until then orders queue as `pending_payout` and the admin
  is notified — no transaction is ever faked.
* Per-order / daily limits send excess to `manual_review`.
* Atomic claim (pending_payout -> processing) prevents double-pay.
  Unknown send outcome parks in manual_review without retry.
  Definitive rejection marks `payout_failed` for admin handling.
* Tx hash recorded on success.

Run: BOT_TOKEN=... ADMIN_ID=... python3 app.py
Render: same, PORT/RENDER_EXTERNAL_URL read from env; a tiny HTTP
health server binds 0.0.0.0:$PORT when PORT is set.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

BOT_NAME = os.environ.get("BOT_NAME", "StarSwap | تبديل النجوم")
RATE_USD_PER_STAR = float(os.environ.get("RATE_USD_PER_STAR", "0.006"))
MIN_STARS = int(os.environ.get("MIN_STARS", "100"))
MAX_STARS = int(os.environ.get("MAX_STARS", "10000"))
DB_PATH = os.environ.get("DB_PATH", "starswap.db")
ADMIN_ID = int(os.environ.get("ADMIN_ID", "0") or 0)
MAX_AUTO_PAYOUT_TON = float(os.environ.get("MAX_AUTO_PAYOUT_TON", "5"))
MAX_DAILY_PAYOUT_TON = float(os.environ.get("MAX_DAILY_PAYOUT_TON", "50"))

WALLET_RE = re.compile(r"^(EQ|UQ|kQ|0Q)[A-Za-z0-9_-]{46}$|^0:[0-9a-fA-F]{64}$")


def valid_wallet(addr: str) -> bool:
    return bool(WALLET_RE.match((addr or "").strip()))


# ---------------------------------------------------------------- price
_price_cache = {"value": None, "ts": 0.0}


def ton_price_usd(now: float | None = None) -> float:
    """Live TON/USD from CoinGecko public API, cached 5 min.

    Falls back to TON_PRICE_USD env, then last cached value, then 5.0.
    """
    now = time.time() if now is None else now
    if _price_cache["value"] and now - _price_cache["ts"] < 300:
        return _price_cache["value"]
    try:
        req = urllib.request.Request(
            "https://api.coingecko.com/api/v3/simple/price"
            "?ids=the-open-network&vs_currencies=usd",
            headers={"User-Agent": "StarSwap/1.0"})
        with urllib.request.urlopen(req, timeout=10) as r:
            price = float(json.loads(r.read())["the-open-network"]["usd"])
        if price > 0:
            _price_cache.update(value=price, ts=now)
            return price
    except Exception:
        pass
    env = os.environ.get("TON_PRICE_USD", "")
    if env:
        try:
            return float(env)
        except ValueError:
            pass
    return _price_cache["value"] or 5.0


def quote(stars: int, ton_price: float | None = None) -> dict:
    usd = round(stars * RATE_USD_PER_STAR, 6)
    price = ton_price if ton_price else ton_price_usd()
    return {"stars": stars, "usd": usd, "ton_price": price,
            "ton": round(usd / price, 6) if price else 0.0}


# ------------------------------------------------------------------- DB
SCHEMA = """
CREATE TABLE IF NOT EXISTS orders(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  user_id INTEGER NOT NULL, username TEXT DEFAULT '',
  stars INTEGER NOT NULL, usd REAL NOT NULL, ton REAL NOT NULL,
  ton_price REAL NOT NULL, wallet TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'awaiting_payment',
  charge_id TEXT UNIQUE, tx_hash TEXT DEFAULT '',
  created_at REAL NOT NULL, paid_at REAL, completed_at REAL);
CREATE TABLE IF NOT EXISTS sessions(
  user_id INTEGER PRIMARY KEY, step TEXT DEFAULT '',
  stars INTEGER DEFAULT 0, wallet TEXT DEFAULT '');
"""


class Store:
    def __init__(self, path: str = DB_PATH):
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.lock = threading.Lock()
        with self.lock:
            self.db.executescript(SCHEMA)
            self.db.commit()

    def create_order(self, user_id, username, q, wallet):
        with self.lock:
            cur = self.db.execute(
                "INSERT INTO orders(user_id,username,stars,usd,ton,ton_price,"
                "wallet,created_at) VALUES(?,?,?,?,?,?,?,?)",
                (user_id, username, q["stars"], q["usd"], q["ton"],
                 q["ton_price"], wallet, time.time()))
            self.db.commit()
            return cur.lastrowid

    def get_order(self, oid):
        with self.lock:
            row = self.db.execute("SELECT * FROM orders WHERE id=?",
                                  (oid,)).fetchone()
            return dict(row) if row else None

    def user_orders(self, user_id, limit=10):
        with self.lock:
            rows = self.db.execute(
                "SELECT * FROM orders WHERE user_id=? ORDER BY id DESC LIMIT ?",
                (user_id, limit)).fetchall()
            return [dict(r) for r in rows]

    def open_orders(self, limit=20):
        with self.lock:
            rows = self.db.execute(
                "SELECT * FROM orders WHERE status IN "
                "('pending_payout','manual_review','processing') "
                "ORDER BY id LIMIT ?", (limit,)).fetchall()
            return [dict(r) for r in rows]

    def mark_paid(self, oid, charge_id):
        """Idempotent: returns True only the first time this charge lands."""
        with self.lock:
            seen = self.db.execute(
                "SELECT id FROM orders WHERE charge_id=?",
                (charge_id,)).fetchone()
            if seen:
                return False
            cur = self.db.execute(
                "UPDATE orders SET status='pending_payout', charge_id=?, "
                "paid_at=? WHERE id=? AND status='awaiting_payment'",
                (charge_id, time.time(), oid))
            self.db.commit()
            return cur.rowcount == 1

    def set_status(self, oid, status, tx_hash=None):
        with self.lock:
            if tx_hash is not None:
                self.db.execute(
                    "UPDATE orders SET status=?, tx_hash=?, completed_at=? "
                    "WHERE id=?", (status, tx_hash, time.time(), oid))
            else:
                self.db.execute("UPDATE orders SET status=? WHERE id=?",
                                (status, oid))
            self.db.commit()

    def claim_next_payout(self):
        """Atomically claim oldest pending payout. Returns order or None."""
        with self.lock:
            row = self.db.execute(
                "SELECT * FROM orders WHERE status='pending_payout' "
                "ORDER BY id LIMIT 1").fetchone()
            if not row:
                return None
            cur = self.db.execute(
                "UPDATE orders SET status='processing' WHERE id=? AND "
                "status='pending_payout'", (row["id"],))
            self.db.commit()
            if cur.rowcount != 1:
                return None
            return dict(row)

    def paid_today_ton(self):
        start = datetime.now(timezone.utc).replace(
            hour=0, minute=0, second=0, microsecond=0).timestamp()
        with self.lock:
            row = self.db.execute(
                "SELECT COALESCE(SUM(ton),0) s FROM orders WHERE "
                "status='paid_out' AND completed_at>=?", (start,)).fetchone()
            return float(row["s"])

    # sessions ------------------------------------------------------
    def set_session(self, user_id, step="", stars=0, wallet=""):
        with self.lock:
            self.db.execute(
                "INSERT INTO sessions(user_id,step,stars,wallet) VALUES(?,?,?,?) "
                "ON CONFLICT(user_id) DO UPDATE SET step=excluded.step,"
                "stars=excluded.stars,wallet=excluded.wallet",
                (user_id, step, stars, wallet))
            self.db.commit()

    def get_session(self, user_id):
        with self.lock:
            row = self.db.execute("SELECT * FROM sessions WHERE user_id=?",
                                  (user_id,)).fetchone()
            return dict(row) if row else {"step": "", "stars": 0, "wallet": ""}


# ------------------------------------------------------------- payout
class PayoutNotConfigured(Exception):
    pass


class PayoutRejected(Exception):
    """Transfer definitively did NOT happen."""


class PayoutUnknown(Exception):
    """Outcome unknown — money may have left. Never auto-retry."""


class Signer:
    def balance_ton(self) -> float:
        raise NotImplementedError

    def send_ton(self, wallet: str, amount_ton: float, comment: str) -> str:
        """Send and return tx hash. Raise PayoutRejected/PayoutUnknown."""
        raise NotImplementedError


class EnvWalletSigner(Signer):
    """Operator adapter — implement with a real TON library (pytoniq).

    Reads TON_WALLET_MNEMONIC / TON_WALLET_PRIVATE_KEY from env only.
    Refuses to run until implemented and testnet-tested; never fakes.
    """

    def __init__(self):
        if not (os.environ.get("TON_WALLET_MNEMONIC")
                or os.environ.get("TON_WALLET_PRIVATE_KEY")):
            raise PayoutNotConfigured("operator wallet env not set")
        raise PayoutNotConfigured(
            "TON signer adapter not implemented yet (see README)")

    def balance_ton(self):
        raise PayoutNotConfigured

    def send_ton(self, wallet, amount_ton, comment):
        raise PayoutNotConfigured


def process_payouts(store: Store, signer: Signer, notify=None) -> int:
    """Drain pending payouts within safety limits. Returns paid count."""
    paid = 0
    while True:
        order = store.claim_next_payout()
        if not order:
            return paid
        if (order["ton"] > MAX_AUTO_PAYOUT_TON
                or store.paid_today_ton() + order["ton"] > MAX_DAILY_PAYOUT_TON):
            store.set_status(order["id"], "manual_review")
            if notify:
                notify(order, "manual_review")
            continue
        try:
            if signer.balance_ton() < order["ton"]:
                store.set_status(order["id"], "manual_review")
                if notify:
                    notify(order, "insufficient_operator_balance")
                continue
            tx = signer.send_ton(order["wallet"], order["ton"],
                                 f"StarSwap order #{order['id']}")
        except PayoutRejected:
            store.set_status(order["id"], "payout_failed")
            if notify:
                notify(order, "payout_failed")
            continue
        except PayoutUnknown:
            store.set_status(order["id"], "manual_review")
            if notify:
                notify(order, "unknown_outcome")
            continue
        store.set_status(order["id"], "paid_out", tx_hash=tx)
        paid += 1
        if notify:
            notify(order, "paid_out")


# ------------------------------------------------------------ Telegram
class Telegram:
    def __init__(self, token):
        self.base = f"https://api.telegram.org/bot{token}"

    def call(self, method, **params):
        req = urllib.request.Request(
            f"{self.base}/{method}", data=json.dumps(params).encode(),
            headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=40) as r:
                payload = json.loads(r.read().decode())
        except (urllib.error.URLError, TimeoutError, OSError,
                json.JSONDecodeError) as exc:
            print(f"[telegram] {method} failed: {exc}")
            return None
        if not payload.get("ok"):
            print(f"[telegram] {method} error: {payload}")
            return None
        return payload["result"]

    def send(self, chat_id, text, keyboard=None):
        p = {"chat_id": chat_id, "text": text}
        if keyboard:
            p["reply_markup"] = {"inline_keyboard": keyboard}
        return self.call("sendMessage", **p)

    def edit(self, chat_id, message_id, text, keyboard=None):
        p = {"chat_id": chat_id, "message_id": message_id, "text": text}
        if keyboard:
            p["reply_markup"] = {"inline_keyboard": keyboard}
        return self.call("editMessageText", **p)

    def answer_callback(self, callback_id):
        return self.call("answerCallbackQuery", callback_query_id=callback_id)


def btn(text, data):
    return {"text": text, "callback_data": data}


MAIN_KEYBOARD = [
    [btn("⭐ بيع النجوم", "sell")],
    [btn("💱 السعر", "rate"), btn("🧾 طلباتي", "orders")],
    [btn("👛 كيف أجيب رابط محفظتي؟", "wallet_help")],
    [btn("ℹ️ مساعدة", "help")],
]
BACK_KEYBOARD = [[btn("⬅️ رجوع للقائمة", "menu")]]
QUICK_AMOUNTS = [100, 500, 1000, 2500, 5000]
AMOUNT_KEYBOARD = [
    [btn(f"⭐ {n:,}", f"amt:{n}") for n in QUICK_AMOUNTS[:3]],
    [btn(f"⭐ {n:,}", f"amt:{n}") for n in QUICK_AMOUNTS[3:]]
    + [btn("✏️ عدد آخر", "custom")],
    [btn("⬅️ رجوع للقائمة", "menu")],
]
WALLET_PROMPT_KEYBOARD = [
    [btn("👛 كيف أجيب رابط محفظتي؟", "wallet_help")],
    [btn("❌ إلغاء", "cancel")],
]

WALLET_HELP_TEXT = (
    "👛 كيف تجيب عنوان محفظة TON تاعك؟\n\n"
    "📱 من محفظة Telegram (@wallet):\n"
    "1) افتح @wallet في Telegram واضغط Start\n"
    "2) اختر TON (Toncoin)\n"
    "3) اضغط Receive / استلام\n"
    "4) انسخ العنوان — يبدأ بـ UQ أو EQ\n"
    "5) الصقه هنا في البوت\n\n"
    "📲 من تطبيق Tonkeeper:\n"
    "1) افتح Tonkeeper واختر محفظتك\n"
    "2) اضغط Receive / استلام\n"
    "3) انسخ العنوان والصقه هنا\n\n"
    "⚠️ تنبيهات مهمة:\n"
    "• العنوان لازم يكون TON mainnet (يبدأ بـ UQ أو EQ)\n"
    "• تأكد من العنوان حرفاً بحرف قبل الإرسال — التحويل الخاطئ ما يرجعش\n"
    "• ما تشاركش كلمات الاسترداد (seed phrase) مع أي شخص، حتى معنا — "
    "نحتاج العنوان العام فقط"
)


STATUS_AR = {
    "awaiting_payment": "⏳ بانتظار دفع النجوم",
    "pending_payout": "🕐 مدفوع — بانتظار تحويل TON",
    "processing": "⚙️ جارٍ التحويل",
    "manual_review": "👀 مراجعة يدوية",
    "paid_out": "✅ تم الدفع",
    "payout_failed": "❌ فشل التحويل — تواصل مع الإدارة",
    "rejected": "🚫 مرفوض",
}


def order_text(o):
    return (f"طلب #{o['id']}: {o['stars']} ⭐ = ${o['usd']:.2f} "
            f"≈ {o['ton']:.4f} TON\nالمحفظة: {o['wallet']}\n"
            f"الحالة: {STATUS_AR.get(o['status'], o['status'])}"
            + (f"\nTx: {o['tx_hash']}" if o.get("tx_hash") else ""))


class Bot:
    def __init__(self, token=None, store=None):
        self.token = token or os.environ.get("BOT_TOKEN", "").strip()
        if not self.token:
            raise SystemExit("BOT_TOKEN env is required")
        self.tg = Telegram(self.token)
        self.store = store or Store()
        self.offset = 0

    # -- texts ------------------------------------------------------
    def rate_text(self):
        price = ton_price_usd()
        q = quote(1000, price)
        return (f"⭐ {BOT_NAME}\n\n"
                f"نشتري نجوم Telegram بسعر {RATE_USD_PER_STAR}$ للنجمة.\n"
                f"مثال: 1000 نجمة = ${q['usd']:.2f} ≈ {q['ton']:.4f} TON\n"
                f"سعر TON الآن: ${price:.2f}\n"
                f"الحد الأدنى {MIN_STARS} نجمة، الأقصى {MAX_STARS} للطلب.")

    # -- ATM-style screens -------------------------------------------
    def show(self, chat_id, text, keyboard, message_id=None):
        if message_id:
            self.tg.edit(chat_id, message_id, text, keyboard)
        else:
            self.tg.send(chat_id, text, keyboard)

    def show_menu(self, chat_id, message_id=None):
        price = ton_price_usd()
        self.show(chat_id,
                  f"⭐ {BOT_NAME}\n\n"
                  f"نشتري نجوم Telegram بسعر {RATE_USD_PER_STAR}$ للنجمة "
                  f"وندفع لك بـ TON.\n"
                  f"1000 نجمة = $6.00 • سعر TON الآن ${price:.2f}\n\n"
                  f"اختر من القائمة 👇",
                  MAIN_KEYBOARD, message_id)

    def show_amount(self, chat_id, user_id, message_id=None):
        self.store.set_session(user_id, step="amount")
        self.show(chat_id,
                  "⭐ كم نجمة تريد تبيع؟\nاختر عدداً جاهزاً أو اكتب العدد "
                  f"بنفسك (بين {MIN_STARS} و{MAX_STARS}):",
                  AMOUNT_KEYBOARD, message_id)

    def show_wallet_prompt(self, chat_id, stars, message_id=None):
        q = quote(stars)
        self.show(chat_id,
                  f"{stars} ⭐ = ${q['usd']:.2f} ≈ {q['ton']:.4f} TON "
                  f"(TON=${q['ton_price']:.2f})\n\n"
                  f"👛 الصق عنوان محفظة TON تاعك لاستلام الدفع:\n"
                  f"(يبدأ بـ UQ أو EQ)",
                  WALLET_PROMPT_KEYBOARD, message_id)

    def show_wallet_help(self, chat_id, user_id, message_id=None):
        sess = self.store.get_session(user_id)
        back = ([[btn("⬅️ رجوع لإدخال المحفظة", "back_wallet")]]
                if sess["step"] == "wallet" else BACK_KEYBOARD)
        self.show(chat_id, WALLET_HELP_TEXT, back, message_id)

    def show_orders(self, chat_id, user_id, message_id=None):
        orders = self.store.user_orders(user_id)
        self.show(chat_id,
                  "\n\n".join(order_text(o) for o in orders)
                  if orders else "لا طلبات بعد. اضغط ⭐ بيع النجوم للبدء.",
                  BACK_KEYBOARD, message_id)

    def show_help(self, chat_id, message_id=None):
        self.show(chat_id,
                  "ℹ️ كيف يعمل StarSwap؟\n"
                  "1) اضغط ⭐ بيع النجوم واختر العدد\n"
                  "2) الصق عنوان محفظة TON تاعك\n"
                  "3) ادفع فاتورة النجوم\n"
                  "4) يصلك TON إلى محفظتك بعد تأكيد الدفع\n\n"
                  "ما عندكش محفظة؟ اضغط 👛 كيف أجيب رابط محفظتي؟ "
                  "في القائمة.",
                  BACK_KEYBOARD, message_id)

    def choose_amount(self, chat_id, user_id, stars, message_id=None):
        if not MIN_STARS <= stars <= MAX_STARS:
            self.show(chat_id, f"العدد يجب أن يكون بين {MIN_STARS} "
                               f"و{MAX_STARS} نجمة.",
                      AMOUNT_KEYBOARD, message_id)
            return
        self.store.set_session(user_id, step="wallet", stars=stars)
        self.show_wallet_prompt(chat_id, stars, message_id)

    def handle_callback(self, cq):
        self.tg.answer_callback(cq["id"])
        msg = cq.get("message", {})
        chat_id = msg.get("chat", {}).get("id")
        message_id = msg.get("message_id")
        user_id = cq.get("from", {}).get("id", chat_id)
        data = cq.get("data", "")
        if data == "menu":
            self.store.set_session(user_id, step="")
            self.show_menu(chat_id, message_id)
        elif data == "sell":
            self.show_amount(chat_id, user_id, message_id)
        elif data == "rate":
            self.show(chat_id, self.rate_text(),
                      [[btn("⭐ بيع النجوم", "sell")]] + BACK_KEYBOARD,
                      message_id)
        elif data == "orders":
            self.show_orders(chat_id, user_id, message_id)
        elif data == "wallet_help":
            self.show_wallet_help(chat_id, user_id, message_id)
        elif data == "help":
            self.show_help(chat_id, message_id)
        elif data == "custom":
            self.store.set_session(user_id, step="amount")
            self.show(chat_id, f"✏️ اكتب عدد النجوم (بين {MIN_STARS} "
                               f"و{MAX_STARS}):", BACK_KEYBOARD, message_id)
        elif data == "cancel":
            self.store.set_session(user_id, step="")
            self.show(chat_id, "❌ أُلغي الطلب.", MAIN_KEYBOARD, message_id)
        elif data == "back_wallet":
            sess = self.store.get_session(user_id)
            if sess["step"] == "wallet" and sess["stars"]:
                self.show_wallet_prompt(chat_id, sess["stars"], message_id)
            else:
                self.show_menu(chat_id, message_id)
        elif data.startswith("amt:"):
            self.choose_amount(chat_id, user_id,
                               int(data.split(":", 1)[1]), message_id)

    def notify_admin(self, text):
        if ADMIN_ID:
            self.tg.send(ADMIN_ID, text)

    def payout_notify(self, order, event):
        self.tg.send(order["user_id"],
                     f"طلب #{order['id']}: {STATUS_AR.get(event, event)}"
                     + (f"\nTx: {order.get('tx_hash','')}"
                        if event == "paid_out" else ""))
        self.notify_admin(f"[payout] order #{order['id']} -> {event}")

    def try_auto_payout(self):
        if os.environ.get("AUTO_PAYOUT") != "1":
            return
        try:
            signer = EnvWalletSigner()
        except PayoutNotConfigured as exc:
            print(f"[payout] disabled: {exc}")
            return
        process_payouts(self.store, signer, notify=self.payout_notify)

    # -- handlers ---------------------------------------------------
    def handle_message(self, msg):
        chat_id = msg["chat"]["id"]
        user = msg.get("from", {})
        user_id = user.get("id", chat_id)
        text = (msg.get("text") or "").strip()

        if "successful_payment" in msg:
            self.handle_payment(user_id, msg["successful_payment"])
            return
        if text.startswith("/start"):
            self.store.set_session(user_id, step="")
            self.show_menu(chat_id)
            return
        if text.startswith("/rate"):
            self.show(chat_id, self.rate_text(),
                      [[btn("⭐ بيع النجوم", "sell")]] + BACK_KEYBOARD)
            return
        if text.startswith("/help"):
            self.show_help(chat_id)
            return
        if text.startswith("/orders"):
            self.show_orders(chat_id, user_id)
            return
        if text.startswith("/wallet"):
            self.show_wallet_help(chat_id, user_id)
            return
        if text.startswith("/admin"):
            self.handle_admin(chat_id, user_id, text)
            return

        sess = self.store.get_session(user_id)
        if sess["step"] == "amount" and text.isdigit():
            self.choose_amount(chat_id, user_id, int(text))
            return
        if sess["step"] == "wallet":
            if not valid_wallet(text):
                self.tg.send(chat_id,
                             "⚠️ عنوان محفظة غير صالح. العنوان يبدأ بـ UQ "
                             "أو EQ وطوله 48 حرفاً. انسخه من جديد والصقه:",
                             WALLET_PROMPT_KEYBOARD)
                return
            q = quote(sess["stars"])
            oid = self.store.create_order(
                user_id, user.get("username", ""), q, text)
            self.store.set_session(user_id, step="")
            self.tg.call(
                "sendInvoice", chat_id=chat_id,
                title=f"بيع {q['stars']} نجمة",
                description=(f"مقابل {q['ton']:.4f} TON إلى محفظتك "
                             f"({q['usd']:.2f}$)"),
                payload=f"order:{oid}", currency="XTR",
                prices=[{"label": f"{q['stars']} Stars",
                         "amount": q["stars"]}])
            self.tg.send(chat_id, f"طلب #{oid} أُنشئ. ادفع فاتورة النجوم "
                                  f"أعلاه ويصلك TON بعد التأكيد.",
                         MAIN_KEYBOARD)
            return
        self.show_menu(chat_id)

    def handle_payment(self, user_id, payment):
        payload = payment.get("invoice_payload", "")
        charge = payment.get("telegram_payment_charge_id", "")
        if not payload.startswith("order:") or not charge:
            return
        oid = int(payload.split(":", 1)[1])
        order = self.store.get_order(oid)
        if not order or payment.get("total_amount") != order["stars"]:
            self.notify_admin(f"⚠️ دفعة غير مطابقة للطلب #{oid}")
            return
        if not self.store.mark_paid(oid, charge):
            return  # duplicate delivery — idempotent
        order = self.store.get_order(oid)
        self.tg.send(user_id, f"✅ استلمنا {order['stars']} نجمة. "
                              f"جارٍ تحويل {order['ton']:.4f} TON إلى محفظتك.")
        self.notify_admin(f"💰 طلب مدفوع #{oid}: {order['stars']}⭐ -> "
                          f"{order['ton']:.4f} TON\n{order['wallet']}")
        threading.Thread(target=self.try_auto_payout, daemon=True).start()

    def handle_pre_checkout(self, query):
        payload = query.get("invoice_payload", "")
        ok = False
        if payload.startswith("order:"):
            order = self.store.get_order(int(payload.split(":", 1)[1]))
            ok = bool(order and order["status"] == "awaiting_payment"
                      and query.get("total_amount") == order["stars"])
        self.tg.call("answerPreCheckoutQuery", pre_checkout_query_id=query["id"],
                     ok=ok,
                     **({} if ok else
                        {"error_message": "الطلب غير صالح أو منتهٍ."}))

    def handle_admin(self, chat_id, user_id, text):
        if not ADMIN_ID or user_id != ADMIN_ID:
            self.tg.send(chat_id, "غير مصرح.")
            return
        parts = text.split()
        if len(parts) >= 3 and parts[1] in ("approve", "reject"):
            oid = int(parts[2])
            order = self.store.get_order(oid)
            if not order:
                self.tg.send(chat_id, "طلب غير موجود.")
                return
            if parts[1] == "reject":
                self.store.set_status(oid, "rejected")
                self.tg.send(order["user_id"],
                             f"طلب #{oid} رُفض. النجوم تُسترجع عبر "
                             f"Telegram refund من الإدارة.")
                self.tg.send(chat_id, f"رُفض #{oid}. نفّذ refundStarPayment "
                                      f"يدوياً إن كان مدفوعاً.")
            else:
                self.store.set_status(oid, "pending_payout")
                self.tg.send(chat_id, f"اعتُمد #{oid} للدفع.")
                threading.Thread(target=self.try_auto_payout,
                                 daemon=True).start()
            return
        orders = self.store.open_orders()
        self.tg.send(chat_id, "\n\n".join(order_text(o) for o in orders)
                     if orders else "لا طلبات مفتوحة.")

    def run(self):
        me = self.tg.call("getMe")
        if me:
            print(f"Running as @{me.get('username')} ({BOT_NAME})")
        while True:
            updates = self.tg.call(
                "getUpdates", offset=self.offset, timeout=25,
                allowed_updates=["message", "pre_checkout_query",
                                 "callback_query"])
            if updates:
                for u in updates:
                    self.offset = u["update_id"] + 1
                    try:
                        if "message" in u:
                            self.handle_message(u["message"])
                        elif "callback_query" in u:
                            self.handle_callback(u["callback_query"])
                        elif "pre_checkout_query" in u:
                            self.handle_pre_checkout(u["pre_checkout_query"])
                    except Exception as exc:
                        print(f"[bot] update error: {exc}")
            else:
                time.sleep(2)


def health_server():
    port = int(os.environ.get("PORT", "0") or 0)
    if not port:
        return

    class H(BaseHTTPRequestHandler):
        def do_GET(self):
            body = f"{BOT_NAME} OK".encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass

    threading.Thread(
        target=ThreadingHTTPServer(("0.0.0.0", port), H).serve_forever,
        daemon=True).start()


if __name__ == "__main__":
    health_server()
    Bot().run()
