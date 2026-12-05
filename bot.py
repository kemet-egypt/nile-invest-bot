#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Nile Invest - Telegram investment platform SIMULATION.

Every balance, deposit, withdrawal, profit and trade in this bot is virtual.
No real money moves and no payment is ever collected.
Standard library only: no pip install, no build step.
"""
import json
import os
import random
import sqlite3
import threading
import time
import traceback
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TOKEN = os.environ.get("BOT_TOKEN", "").strip()
ADMIN_ID = int(os.environ.get("ADMIN_ID") or 0)
SUPPORT = os.environ.get("SUPPORT", "@your_support")
DB_PATH = os.environ.get("DB_PATH", "invest.db")
PORT = int(os.environ.get("PORT") or 8080)

BRAND = "Nile Invest"
CUR = "$"
TZ = timezone(timedelta(hours=2))
START_BALANCE = 100.0
CHECKIN_BONUS = 1.0
REF_BONUS = 5.0
FEE = 0.005

FOOT = "\n\n🔸 <i>محاكاة — كل الأرصدة والأرباح افتراضية، مفيش فلوس حقيقية.</i>"

PLANS = {
    "starter": {"name": "ستارتر", "rate": 0.015, "days": 7, "min": 10.0, "max": 500.0, "icon": "🥉"},
    "silver": {"name": "سيلفر", "rate": 0.022, "days": 15, "min": 50.0, "max": 2000.0, "icon": "🥈"},
    "gold": {"name": "جولد", "rate": 0.030, "days": 30, "min": 200.0, "max": 10000.0, "icon": "🥇"},
    "vip": {"name": "VIP", "rate": 0.040, "days": 45, "min": 500.0, "max": 50000.0, "icon": "💎"},
}

ASSETS = {
    "BTC": {"name": "بيتكوين", "price": 96400.0, "vol": 0.0030, "dec": 0},
    "ETH": {"name": "إيثيريوم", "price": 3280.0, "vol": 0.0040, "dec": 0},
    "GOLD": {"name": "ذهب (أونصة)", "price": 4180.0, "vol": 0.0015, "dec": 1},
    "USDT": {"name": "USDT/USD", "price": 1.00, "vol": 0.0004, "dec": 2},
}

METHODS = {
    "vodafone": {"name": "فودافون كاش", "number": "0100 000 0000", "note": "محفظة تجريبية"},
    "instapay": {"name": "إنستا باي", "number": "demo@instapay", "note": "حساب تجريبي"},
    "usdt": {"name": "USDT (TRC20)", "number": "TDemoWalletAddress0000000000000", "note": "شبكة تجريبية"},
    "bank": {"name": "تحويل بنكي", "number": "EG00 0000 0000 0000 0000 0000 000", "note": "حساب تجريبي"},
}

# ---------------------------------------------------------------- database

_conn = None
_lock = threading.RLock()


def db():
    global _conn
    if _conn is None:
        _conn = sqlite3.connect(DB_PATH, check_same_thread=False)
        _conn.row_factory = sqlite3.Row
        try:
            _conn.execute("PRAGMA journal_mode=WAL")
        except Exception:
            pass
    return _conn


def q(sql, args=()):
    with _lock:
        return db().execute(sql, args).fetchall()


def one(sql, args=()):
    rows = q(sql, args)
    return rows[0] if rows else None


def x(sql, args=()):
    with _lock:
        c = db()
        cur = c.execute(sql, args)
        c.commit()
        return cur


def init_db():
    with _lock:
        c = db()
        c.executescript(
            """
            CREATE TABLE IF NOT EXISTS users(
                user_id INTEGER PRIMARY KEY,
                username TEXT, first_name TEXT,
                balance REAL DEFAULT 0,
                total_deposit REAL DEFAULT 0,
                total_withdraw REAL DEFAULT 0,
                total_profit REAL DEFAULT 0,
                referred_by INTEGER,
                ref_count INTEGER DEFAULT 0,
                last_checkin TEXT,
                joined REAL
            );
            CREATE TABLE IF NOT EXISTS investments(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER, plan TEXT, amount REAL, rate REAL, days INTEGER,
                started REAL, ends REAL, last_accrual REAL, accrued REAL DEFAULT 0,
                status TEXT DEFAULT 'active'
            );
            CREATE TABLE IF NOT EXISTS txs(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER, kind TEXT, amount REAL, note TEXT, ts REAL
            );
            CREATE TABLE IF NOT EXISTS holdings(
                user_id INTEGER, symbol TEXT, qty REAL, cost REAL,
                PRIMARY KEY(user_id, symbol)
            );
            CREATE TABLE IF NOT EXISTS prices(
                symbol TEXT PRIMARY KEY, price REAL, updated REAL
            );
            CREATE TABLE IF NOT EXISTS hist(
                id INTEGER PRIMARY KEY AUTOINCREMENT, symbol TEXT, price REAL, ts REAL
            );
            """
        )
        c.commit()
        for sym, a in ASSETS.items():
            c.execute(
                "INSERT OR IGNORE INTO prices(symbol, price, updated) VALUES(?,?,?)",
                (sym, a["price"], time.time()),
            )
        c.commit()


def get_user(user_id, username=None, first_name=None):
    u = one("SELECT * FROM users WHERE user_id=?", (user_id,))
    if u:
        if username and username != u["username"]:
            x("UPDATE users SET username=? WHERE user_id=?", (username, user_id))
        return one("SELECT * FROM users WHERE user_id=?", (user_id,))
    x(
        "INSERT INTO users(user_id, username, first_name, balance, joined) VALUES(?,?,?,?,?)",
        (user_id, username, first_name, START_BALANCE, time.time()),
    )
    add_tx(user_id, "bonus", START_BALANCE, "رصيد ترحيبي تجريبي")
    return one("SELECT * FROM users WHERE user_id=?", (user_id,))


def add_tx(user_id, kind, amount, note):
    x(
        "INSERT INTO txs(user_id, kind, amount, note, ts) VALUES(?,?,?,?,?)",
        (user_id, kind, amount, note, time.time()),
    )


def add_balance(user_id, amount):
    x("UPDATE users SET balance = balance + ? WHERE user_id=?", (amount, user_id))


# ---------------------------------------------------------------- helpers


def money(v):
    try:
        return f"{CUR}{v:,.0f}"
    except Exception:
        return f"{CUR}{v}"


def money2(v):
    return f"{CUR}{v:,.2f}"


def dstr(ts):
    return datetime.fromtimestamp(ts, TZ).strftime("%Y-%m-%d %H:%M")


def today():
    return datetime.now(TZ).strftime("%Y-%m-%d")


def price_of(symbol):
    r = one("SELECT price FROM prices WHERE symbol=?", (symbol,))
    return float(r["price"]) if r else ASSETS[symbol]["price"]


def invested_of(user_id):
    r = one(
        "SELECT COALESCE(SUM(amount),0) AS s FROM investments WHERE user_id=? AND status='active'",
        (user_id,),
    )
    return float(r["s"] or 0)


def holdings_of(user_id):
    return q("SELECT * FROM holdings WHERE user_id=? AND qty > 0", (user_id,))


def holdings_value(user_id):
    total = 0.0
    for h in holdings_of(user_id):
        total += float(h["qty"]) * price_of(h["symbol"])
    return total


def accrued_of(user_id):
    r = one(
        "SELECT COALESCE(SUM(accrued),0) AS s FROM investments WHERE user_id=? AND status='active'",
        (user_id,),
    )
    return float(r["s"] or 0)


def spark(symbol):
    rows = q("SELECT price FROM hist WHERE symbol=? ORDER BY ts DESC LIMIT 24", (symbol,))
    vals = [float(r["price"]) for r in reversed(rows)]
    if len(vals) < 2:
        return ""
    lo, hi = min(vals), max(vals)
    if hi <= lo:
        return "▄" * len(vals)
    blocks = "▁▂▃▄▅▆▇█"
    return "".join(blocks[int((v - lo) / (hi - lo) * (len(blocks) - 1))] for v in vals)


def change_pct(symbol):
    rows = q("SELECT price FROM hist WHERE symbol=? ORDER BY ts DESC LIMIT 24", (symbol,))
    if len(rows) < 2:
        return 0.0
    last = float(rows[0]["price"])
    first = float(rows[-1]["price"])
    if first <= 0:
        return 0.0
    return (last - first) / first * 100.0


# ---------------------------------------------------------------- telegram api

API = "https://api.telegram.org/bot{}/".format(TOKEN)


def api(method, **params):
    data = json.dumps(params).encode("utf-8")
    req = urllib.request.Request(
        API + method, data=data, headers={"Content-Type": "application/json"}
    )
    try:
        with urllib.request.urlopen(req, timeout=40) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        body = e.read().decode("utf-8", "replace")
        print("API error", method, e.code, body, flush=True)
        return {"ok": False, "error": body}
    except Exception as e:
        print("API exception", method, e, flush=True)
        return {"ok": False, "error": str(e)}


def send(chat_id, text, kb=None):
    params = {
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    if kb:
        params["reply_markup"] = {"inline_keyboard": kb}
    return api("sendMessage", **params)


def edit(chat_id, message_id, text, kb=None):
    params = {
        "chat_id": chat_id,
        "message_id": message_id,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    if kb:
        params["reply_markup"] = {"inline_keyboard": kb}
    return api("editMessageText", **params)


def kb(*rows):
    return [[{"text": t, "callback_data": d} for (t, d) in row] for row in rows]


# ---------------------------------------------------------------- views


def home_view():
    text = (
        f"🏦 <b>{BRAND}</b>\n"
        "منصة استثمار — <b>نسخة محاكاة</b>\n\n"
        "اختار من القائمة 👇"
    )
    return text + FOOT, kb(
        [("💼 محفظتي", "m:wallet"), ("📈 خطط الاستثمار", "m:plans")],
        [("📊 السوق المباشر", "m:market"), ("💳 إيداع / سحب", "m:pay")],
        [("🎁 الإحالة", "m:ref"), ("📜 العمليات", "m:tx:0")],
        [("✅ حضور اليوم", "m:checkin"), ("ℹ️ عن المنصة", "m:about")],
    )


def wallet_view(user_id):
    u = one("SELECT * FROM users WHERE user_id=?", (user_id,))
    inv = invested_of(user_id)
    hold = holdings_value(user_id)
    acc = accrued_of(user_id)
    total = float(u["balance"]) + inv + hold
    active = one(
        "SELECT COUNT(*) AS c FROM investments WHERE user_id=? AND status='active'",
        (user_id,),
    )["c"]
    text = (
        "💼 <b>محفظتي</b>\n\n"
        f"💰 الرصيد المتاح: <b>{money(u['balance'])}</b>\n"
        f"📈 في الاستثمارات: {money(inv)}\n"
        f"🪙 في السوق: {money(hold)}\n"
        f"💵 أرباح جارية: {money(acc)}\n"
        "━━━━━━━━━━━━\n"
        f"🏦 إجمالي المحفظة: <b>{money(total)}</b>\n\n"
        f"📌 استثمارات نشطة: {active}\n"
        f"📥 إجمالي الإيداع: {money(u['total_deposit'])}\n"
        f"📤 إجمالي السحب: {money(u['total_withdraw'])}\n"
        f"🎯 إجمالي الأرباح: {money(u['total_profit'])}"
    )
    return text + FOOT, kb(
        [("📈 استثمر الآن", "m:plans"), ("💳 إيداع", "m:pay")],
        [("🏠 القائمة الرئيسية", "m:home")],
    )


def plans_view():
    text = "📈 <b>خطط الاستثمار</b>\n\n"
    for key, p in PLANS.items():
        total = p["rate"] * p["days"] * 100
        text += (
            f"{p['icon']} <b>{p['name']}</b> — {p['rate']*100:.1f}% يومي\n"
            f"   المدة: {p['days']} يوم · إجمالي العائد: {total:.0f}%\n"
            f"   الحد الأدنى: {money(p['min'])}\n\n"
        )
    text += "الأرباح بتتحسب لحظة بلحظة وتتضاف لرصيدك تلقائيًا."
    rows = []
    for key, p in PLANS.items():
        rows.append([(f"{p['icon']} {p['name']}", f"plan:{key}")])
    rows.append([("🏠 القائمة الرئيسية", "m:home")])
    return text + FOOT, kb(*rows)


def market_view():
    text = "📊 <b>السوق المباشر</b> <i>(أسعار محاكاة)</i>\n\n"
    for sym, a in ASSETS.items():
        p = price_of(sym)
        ch = change_pct(sym)
        arrow = "🟢" if ch >= 0 else "🔴"
        sp = spark(sym)
        if a["dec"] == 0:
            ps = f"{p:,.0f}"
        elif a["dec"] == 1:
            ps = f"{p:,.1f}"
        else:
            ps = f"{p:,.2f}"
        text += f"{arrow} <b>{sym}</b> · {a['name']}\n   {ps} {CUR}  ({ch:+.2f}%)\n   {sp}\n\n"
    rows = []
    for sym in ASSETS:
        rows.append([(f"🪙 {sym}", f"asset:{sym}")])
    rows.append([("🔄 تحديث", "m:market")])
    rows.append([("🏠 القائمة الرئيسية", "m:home")])
    return text + FOOT, kb(*rows)


def asset_view(symbol):
    a = ASSETS[symbol]
    p = price_of(symbol)
    ch = change_pct(symbol)
    sp = spark(symbol)
    text = (
        f"🪙 <b>{symbol}</b> · {a['name']}\n\n"
        f"السعر الحالي: <b>{p:,.{a['dec']}f} {CUR}</b>\n"
        f"تغير اليوم: {ch:+.2f}%\n"
        f"{sp}\n\n"
        f"عمولة التداول: {FEE*100:.1f}%\n"
        f"الحد الأدنى للشراء: {money(10)}"
    )
    return text + FOOT, kb(
        [(f"🟢 شراء {symbol}", f"buy:{symbol}"), (f"🔴 بيع {symbol}", f"sell:{symbol}")],
        [("⬅️ السوق", "m:market")],
    )


def pay_view():
    text = (
        "💳 <b>الإيداع والسحب</b>\n\n"
        "اختار العملية اللي عايزها.\n"
        "<i>كل التحويلات هنا وهمية وبتتضاف للرصيد الافتراضي فورًا.</i>"
    )
    return text + FOOT, kb(
        [("📥 إيداع", "dep:menu"), ("📤 سحب", "wd:menu")],
        [("🏠 القائمة الرئيسية", "m:home")],
    )


def dep_menu():
    text = "📥 <b>إيداع</b>\n\nاختار المبلغ:"
    return text + FOOT, kb(
        [("$50", "dep:50"), ("$100", "dep:100")],
        [("$250", "dep:250"), ("$500", "dep:500")],
        [("✏️ مبلغ آخر", "dep:other")],
        [("⬅️ رجوع", "m:pay")],
    )


def dep_methods(amount):
    text = (
        f"📥 إيداع <b>{money(amount)}</b>\n\n"
        "اختار طريقة الدفع:"
    )
    return text + FOOT, kb(
        [("📱 فودافون كاش", f"depm:vodafone:{amount:.0f}")],
        [("🏧 إنستا باي", f"depm:instapay:{amount:.0f}")],
        [("🪙 USDT (TRC20)", f"depm:usdt:{amount:.0f}")],
        [("🏦 تحويل بنكي", f"depm:bank:{amount:.0f}")],
        [("⬅️ رجوع", "dep:menu")],
    )


def dep_confirm(method, amount):
    m = METHODS[method]
    text = (
        f"📥 <b>إيداع {money(amount)}</b>\n\n"
        f"الطريقة: {m['name']}\n"
        f"البيانات: <code>{m['number']}</code>\n"
        f"<i>{m['note']}</i>\n\n"
        "حوّل المبلغ على البيانات دي، وبعدين اضغط تأكيد.\n"
        "⏱ التحويلات بتتأكد في أقل من دقيقة."
    )
    return text + FOOT, kb(
        [("✅ تم التحويل", f"depok:{method}:{amount:.0f}")],
        [("⬅️ رجوع", "dep:menu")],
    )


def wd_menu(user_id):
    u = one("SELECT * FROM users WHERE user_id=?", (user_id,))
    text = (
        "📤 <b>سحب</b>\n\n"
        f"الرصيد المتاح: <b>{money(u['balance'])}</b>\n"
        f"الحد الأدنى للسحب: {money(20)}\n\n"
        "اكتب المبلغ اللي عايز تسحبه:"
    )
    return text + FOOT, kb([("⬅️ رجوع", "m:pay")])


def about_view():
    text = (
        f"ℹ️ <b>عن {BRAND}</b>\n\n"
        f"{BRAND} منصة استثمار <b>تجريبية (محاكاة)</b> بتشتغل بنفس شكل المنصات الحقيقية: "
        "محفظة، إيداع وسحب، خطط استثمار بأرباح يومية، سوق لحظي، وإحالات.\n\n"
        "⚠️ <b>مهم:</b> كل الأرصدة والأرباح والتحويلات افتراضية. "
        "البوت مابياخدش فلوس حقيقية من حد، ومابيدفعش فلوس حقيقية لحد. "
        "الغرض تعليمي/عرض فقط.\n\n"
        f"الدعم: {SUPPORT}"
    )
    return text, kb([("🏠 القائمة الرئيسية", "m:home")])


def stats_view(user_id):
    u = one("SELECT * FROM users WHERE user_id=?", (user_id,))
    inv = invested_of(user_id)
    hold = holdings_value(user_id)
    total = float(u["balance"]) + inv + hold
    rank = one(
        "SELECT COUNT(*) + 1 AS r FROM users WHERE balance + COALESCE((SELECT SUM(amount) FROM investments WHERE user_id=users.user_id AND status='active'),0) > ?",
        (total,),
    )["r"]
    users = one("SELECT COUNT(*) AS c FROM users")["c"]
    days = max(1.0, (time.time() - float(u["joined"] or time.time())) / 86400.0)
    text = (
        "📊 <b>إحصائياتي</b>\n\n"
        f"🏦 إجمالي المحفظة: <b>{money(total)}</b>\n"
        f"💵 أرباح جارية: {money(accrued_of(user_id))}\n"
        f"🎯 أرباح محققة: {money(u['total_profit'])}\n"
        f"👥 إحالات: {u['ref_count'] or 0}\n"
        f"🏅 ترتيبك: #{rank} من {users}\n"
        f"📅 عضو معانا من: {days:.0f} يوم"
    )
    return text + FOOT, kb([("🏠 القائمة الرئيسية", "m:home")])


def ref_view(user_id, bot_username):
    u = one("SELECT * FROM users WHERE user_id=?", (user_id,))
    link = f"https://t.me/{bot_username}?start=ref_{user_id}" if bot_username else "—"
    text = (
        "🎁 <b>نظام الإحالة</b>\n\n"
        f"لينك الإحالة بتاعك:\n<code>{link}</code>\n\n"
        f"مكافأة {money(REF_BONUS)} ليك و{name_bonus()} لصاحبك بعد أول إيداع بقيمة {money(20)}.\n\n"
        f"👥 عدد إحالاتك: <b>{u['ref_count'] or 0}</b>"
    )
    return text + FOOT, kb([("🏠 القائمة الرئيسية", "m:home")])


def name_bonus():
    return money(REF_BONUS)


def tx_view(user_id, page):
    per = 8
    rows = q(
        "SELECT * FROM txs WHERE user_id=? ORDER BY ts DESC LIMIT ? OFFSET ?",
        (user_id, per + 1, page * per),
    )
    icons = {
        "deposit": "📥",
        "withdraw": "📤",
        "invest": "📈",
        "profit": "💵",
        "mature": "🏁",
        "trade": "🪙",
        "bonus": "🎁",
        "checkin": "✅",
        "ref": "👥",
    }
    text = "📜 <b>سجل العمليات</b>\n\n"
    if not rows:
        text += "مفيش عمليات لسه."
    for r in rows[:per]:
        ic = icons.get(r["kind"], "•")
        text += f"{ic} {r['note']}\n   <b>{money(r['amount'])}</b> · {dstr(r['ts'])}\n"
    nav = []
    if page > 0:
        nav.append(("⬅️ الأحدث", f"tx:{page-1}"))
    if len(rows) > per:
        nav.append(("الأقدم ➡️", f"tx:{page+1}"))
    rows_kb = []
    if nav:
        rows_kb.append(nav)
    rows_kb.append([("🏠 القائمة الرئيسية", "m:home")])
    return text + FOOT, kb(*rows_kb)


# ---------------------------------------------------------------- money logic


def accrue_all():
    """Credit running profit for every active investment."""
    rows = q("SELECT * FROM investments WHERE status='active'")
    now = time.time()
    for inv in rows:
        last = float(inv["last_accrual"] or inv["started"])
        elapsed = max(0.0, now - last)
        if elapsed < 1:
            continue
        per_sec = float(inv["amount"]) * float(inv["rate"]) / 86400.0
        gain = per_sec * elapsed
        cap = float(inv["amount"]) * float(inv["rate"]) * int(inv["days"])
        remaining = cap - float(inv["accrued"])
        gain = min(gain, max(0.0, remaining))
        if gain > 0:
            x("UPDATE investments SET accrued = accrued + ?, last_accrual=? WHERE id=?", (gain, now, inv["id"]))
            add_balance(inv["user_id"], gain)
            x("UPDATE users SET total_profit = total_profit + ? WHERE user_id=?", (gain, inv["user_id"]))
        if now >= float(inv["ends"]):
            x("UPDATE investments SET status='done' WHERE id=?", (inv["id"],))
            add_balance(inv["user_id"], float(inv["amount"]))
            add_tx(inv["user_id"], "mature", float(inv["amount"]), f"إغلاق خطة {PLANS.get(inv['plan'],{}).get('name', inv['plan'])} + رأس المال")
            send(
                inv["user_id"],
                f"🏁 <b>خطة {PLANS.get(inv['plan'],{}).get('name', inv['plan'])} خلصت</b>\n\n"
                f"رأس المال {money(inv['amount'])} رجع لمحفظتك.\n"
                f"إجمالي أرباح الخطة: {money(inv['accrued'])}" + FOOT,
                kb([("💼 محفظتي", "m:wallet")]),
            )


def accrue_thread():
    while True:
        try:
            accrue_all()
        except Exception:
            traceback.print_exc()
        time.sleep(30)


def market_thread():
    while True:
        try:
            now = time.time()
            for sym, a in ASSETS.items():
                p = price_of(sym)
                drift = random.gauss(0, a["vol"])
                p = max(0.01, p * (1 + drift))
                x("UPDATE prices SET price=?, updated=? WHERE symbol=?", (p, now, sym))
                x("INSERT INTO hist(symbol, price, ts) VALUES(?,?,?)", (sym, p, now))
            x("DELETE FROM hist WHERE id NOT IN (SELECT id FROM hist ORDER BY ts DESC LIMIT 400)")
        except Exception:
            traceback.print_exc()
        time.sleep(20)


# ---------------------------------------------------------------- flows

states = {}


def handle_message(msg):
    chat_id = msg["chat"]["id"]
    frm = msg.get("from", {})
    user_id = frm.get("id")
    if not user_id:
        return
    text = (msg.get("text") or "").strip()
    get_user(user_id, frm.get("username"), frm.get("first_name"))

    if text.startswith("/start"):
        parts = text.split(maxsplit=1)
        if len(parts) > 1 and parts[1].startswith("ref_"):
            try:
                ref = int(parts[1][4:])
            except ValueError:
                ref = 0
            u = one("SELECT referred_by, total_deposit FROM users WHERE user_id=?", (user_id,))
            if ref and ref != user_id and u and not u["referred_by"]:
                x("UPDATE users SET referred_by=? WHERE user_id=?", (ref, user_id))
        states.pop(chat_id, None)
        send(chat_id, *home_view())
        return

    if text.startswith("/admin"):
        admin_panel(chat_id, user_id)
        return

    if text in ("/wallet", "/balance"):
        send(chat_id, *wallet_view(user_id))
        return
    if text in ("/market", "/price"):
        send(chat_id, *market_view())
        return
    if text in ("/plans", "/invest"):
        send(chat_id, *plans_view())
        return
    if text in ("/help", "/about"):
        send(chat_id, *about_view())
        return

    st = states.get(chat_id)
    if st and st.get("action") == "wd_amount":
        try:
            amount = float(text.replace(",", "").replace("،", ""))
        except ValueError:
            send(chat_id, "اكتب المبلغ بالأرقام بس، مثال: 5000" + FOOT)
            return
        states.pop(chat_id, None)
        do_withdraw(chat_id, user_id, amount)
        return

    if st and st.get("action") == "dep_amount":
        try:
            amount = float(text.replace(",", "").replace("،", ""))
        except ValueError:
            send(chat_id, "اكتب المبلغ بالأرقام بس، مثال: 5000" + FOOT)
            return
        states.pop(chat_id, None)
        if amount < 10:
            send(chat_id, f"أقل مبلغ للإيداع {money(10)}" + FOOT)
            return
        send(chat_id, *dep_methods(amount))
        return

    if st and st.get("action", "").startswith("invest:"):
        plan = st["action"].split(":", 1)[1]
        try:
            amount = float(text.replace(",", "").replace("،", ""))
        except ValueError:
            send(chat_id, "اكتب المبلغ بالأرقام بس، مثال: 5000" + FOOT)
            return
        states.pop(chat_id, None)
        do_invest(chat_id, user_id, plan, amount)
        return

    if st and st.get("action", "").startswith("buy:"):
        sym = st["action"].split(":", 1)[1]
        try:
            amount = float(text.replace(",", "").replace("،", ""))
        except ValueError:
            send(chat_id, "اكتب المبلغ بالأرقام بس، مثال: 5000" + FOOT)
            return
        states.pop(chat_id, None)
        do_buy(chat_id, user_id, sym, amount)
        return

    if st and st.get("action", "").startswith("sell:"):
        sym = st["action"].split(":", 1)[1]
        try:
            qty = float(text.replace(",", ""))
        except ValueError:
            send(chat_id, "اكتب الكمية بالأرقام بس." + FOOT)
            return
        states.pop(chat_id, None)
        do_sell(chat_id, user_id, sym, qty)
        return

    send(chat_id, *home_view())


def handle_cb(cb):
    cq_id = cb["id"]
    data = cb.get("data") or ""
    msg = cb.get("message") or {}
    chat_id = msg.get("chat", {}).get("id")
    message_id = msg.get("message_id")
    frm = cb.get("from", {})
    user_id = frm.get("id")
    get_user(user_id, frm.get("username"), frm.get("first_name"))
    api("answerCallbackQuery", callback_query_id=cq_id)

    def show(view):
        text, keyboard = view
        edit(chat_id, message_id, text, keyboard)

    if data == "m:home":
        states.pop(chat_id, None)
        show(home_view())
    elif data == "m:wallet":
        show(wallet_view(user_id))
    elif data == "m:plans":
        show(plans_view())
    elif data == "m:market":
        show(market_view())
    elif data == "m:pay":
        show(pay_view())
    elif data == "m:about":
        show(about_view())
    elif data == "m:checkin":
        do_checkin(chat_id, user_id)
    elif data == "m:ref":
        me = api("getMe")
        bot_username = (me.get("result") or {}).get("username", "") if me.get("ok") else ""
        show(ref_view(user_id, bot_username))
    elif data.startswith("m:tx"):
        show(tx_view(user_id, int(data.split(":")[2])))
    elif data.startswith("plan:"):
        plan = data.split(":", 1)[1]
        p = PLANS[plan]
        u = one("SELECT * FROM users WHERE user_id=?", (user_id,))
        text = (
            f"{p['icon']} <b>خطة {p['name']}</b>\n\n"
            f"العائد اليومي: <b>{p['rate']*100:.1f}%</b>\n"
            f"المدة: {p['days']} يوم\n"
            f"إجمالي العائد: {p['rate']*p['days']*100:.0f}%\n"
            f"الحد الأدنى: {money(p['min'])} · الأقصى: {money(p['max'])}\n\n"
            f"رصيدك المتاح: <b>{money(u['balance'])}</b>\n\n"
            "اكتب مبلغ الاستثمار:"
        )
        states[chat_id] = {"action": f"invest:{plan}"}
        send(chat_id, text + FOOT, kb([("⬅️ رجوع", "m:plans")]))
    elif data.startswith("asset:"):
        show(asset_view(data.split(":", 1)[1]))
    elif data.startswith("buy:"):
        sym = data.split(":", 1)[1]
        u = one("SELECT * FROM users WHERE user_id=?", (user_id,))
        states[chat_id] = {"action": f"buy:{sym}"}
        send(
            chat_id,
            f"🟢 <b>شراء {sym}</b>\n\nالسعر: {price_of(sym):,.{ASSETS[sym]['dec']}f} {CUR}\n"
            f"رصيدك: <b>{money(u['balance'])}</b>\n\nاكتب المبلغ اللي عايز تشتري بيه:"
            + FOOT,
            kb([("⬅️ رجوع", f"asset:{sym}")]),
        )
    elif data.startswith("sell:"):
        sym = data.split(":", 1)[1]
        h = one("SELECT * FROM holdings WHERE user_id=? AND symbol=?", (user_id, sym))
        qty = float(h["qty"]) if h else 0.0
        if qty <= 0:
            send(chat_id, f"ماعندكش {sym} للبيع." + FOOT)
            return
        states[chat_id] = {"action": f"sell:{sym}"}
        send(
            chat_id,
            f"🔴 <b>بيع {sym}</b>\n\nعندك: {qty:.8f} {sym}\n"
            f"القيمة: {money(qty*price_of(sym))}\n\nاكتب الكمية اللي عايز تبيعها:"
            + FOOT,
            kb([("⬅️ رجوع", f"asset:{sym}")]),
        )
    elif data == "dep:menu":
        states.pop(chat_id, None)
        show(dep_menu())
    elif data.startswith("dep:"):
        val = data.split(":", 1)[1]
        if val == "other":
            states[chat_id] = {"action": "dep_amount"}
            send(chat_id, "اكتب مبلغ الإيداع:" + FOOT)
        else:
            show(dep_methods(float(val)))
    elif data.startswith("depm:"):
        _, method, amount = data.split(":")
        show(dep_confirm(method, float(amount)))
    elif data.startswith("depok:"):
        _, method, amount = data.split(":")
        do_deposit(chat_id, user_id, method, float(amount))
    elif data == "wd:menu":
        show(wd_menu(user_id))
        states[chat_id] = {"action": "wd_amount"}
    else:
        show(home_view())


def do_deposit(chat_id, user_id, method, amount):
    add_balance(user_id, amount)
    x("UPDATE users SET total_deposit = total_deposit + ? WHERE user_id=?", (amount, user_id))
    add_tx(user_id, "deposit", amount, f"إيداع عبر {METHODS[method]['name']}")
    u = one("SELECT * FROM users WHERE user_id=?", (user_id,))
    ref = u["referred_by"]
    if ref and float(u["total_deposit"]) >= 1000 and amount >= 1000:
        prev = one("SELECT COUNT(*) AS c FROM txs WHERE user_id=? AND kind='ref'", (user_id,))["c"]
        if not prev:
            add_balance(ref, REF_BONUS)
            add_tx(ref, "ref", REF_BONUS, "مكافأة إحالة")
            x("UPDATE users SET ref_count = ref_count + 1 WHERE user_id=?", (ref,))
            add_balance(user_id, REF_BONUS)
            add_tx(user_id, "ref", REF_BONUS, "مكافأة إحالة ترحيبية")
            send(ref, f"🎁 إحالة جديدة! اتضاف لك {money(REF_BONUS)}." + FOOT)
    send(
        chat_id,
        f"✅ <b>تم تأكيد الإيداع</b>\n\nالمبلغ: <b>{money(amount)}</b>\n"
        f"الطريقة: {METHODS[method]['name']}\n"
        f"رقم العملية: #{int(time.time()) % 1000000}\n\n"
        f"رصيدك الحالي: <b>{money(one('SELECT balance FROM users WHERE user_id=?', (user_id,))['balance'])}</b>"
        + FOOT,
        kb([("💼 محفظتي", "m:wallet"), ("📈 استثمر", "m:plans")]),
    )


def do_withdraw(chat_id, user_id, amount):
    u = one("SELECT * FROM users WHERE user_id=?", (user_id,))
    if amount < 20:
        send(chat_id, f"الحد الأدنى للسحب {money(20)}" + FOOT)
        return
    if amount > float(u["balance"]):
        send(chat_id, f"الرصيد غير كافي. المتاح: {money(u['balance'])}" + FOOT)
        return
    add_balance(user_id, -amount)
    x("UPDATE users SET total_withdraw = total_withdraw + ? WHERE user_id=?", (amount, user_id))
    add_tx(user_id, "withdraw", -amount, "سحب — قيد المراجعة")
    send(
        chat_id,
        f"⏳ <b>طلب سحب {money(amount)}</b>\n\nطلبك تحت المراجعة، هيتم التأكيد خلال دقائق."
        + FOOT,
    )

    def approve():
        time.sleep(8)
        add_tx(user_id, "withdraw", 0, "سحب — تم التحويل")
        send(
            chat_id,
            f"✅ <b>تم تحويل {money(amount)}</b>\n\nرقم العملية: #{int(time.time()) % 1000000}"
            + FOOT,
            kb([("💼 محفظتي", "m:wallet")]),
        )

    threading.Thread(target=approve, daemon=True).start()


def do_invest(chat_id, user_id, plan, amount):
    p = PLANS[plan]
    u = one("SELECT * FROM users WHERE user_id=?", (user_id,))
    if amount < p["min"]:
        send(chat_id, f"الحد الأدنى لخطة {p['name']} هو {money(p['min'])}" + FOOT)
        return
    if amount > p["max"]:
        send(chat_id, f"الحد الأقصى لخطة {p['name']} هو {money(p['max'])}" + FOOT)
        return
    if amount > float(u["balance"]):
        send(chat_id, f"الرصيد غير كافي. المتاح: {money(u['balance'])}" + FOOT)
        return
    now = time.time()
    ends = now + p["days"] * 86400
    add_balance(user_id, -amount)
    x(
        "INSERT INTO investments(user_id, plan, amount, rate, days, started, ends, last_accrual, accrued, status)"
        " VALUES(?,?,?,?,?,?,?,?,0,'active')",
        (user_id, plan, amount, p["rate"], p["days"], now, ends, now),
    )
    add_tx(user_id, "invest", -amount, f"استثمار في خطة {p['name']}")
    profit = amount * p["rate"] * p["days"]
    send(
        chat_id,
        f"✅ <b>تم تفعيل خطة {p['name']}</b>\n\n"
        f"المبلغ: <b>{money(amount)}</b>\n"
        f"العائد اليومي: {money(amount * p['rate'])}\n"
        f"إجمالي الأرباح المتوقعة: <b>{money(profit)}</b>\n"
        f"تاريخ الإغلاق: {dstr(ends)}\n\n"
        "الأرباح بتتضاف لمحفظتك كل لحظة، ورأس المال بيرجع في نهاية المدة."
        + FOOT,
        kb([("💼 محفظتي", "m:wallet")]),
    )


def do_buy(chat_id, user_id, sym, amount):
    u = one("SELECT * FROM users WHERE user_id=?", (user_id,))
    if amount < 10:
        send(chat_id, f"الحد الأدنى للشراء {money(10)}" + FOOT)
        return
    if amount > float(u["balance"]):
        send(chat_id, f"الرصيد غير كافي. المتاح: {money(u['balance'])}" + FOOT)
        return
    price = price_of(sym)
    fee = amount * FEE
    qty = (amount - fee) / price
    add_balance(user_id, -amount)
    h = one("SELECT * FROM holdings WHERE user_id=? AND symbol=?", (user_id, sym))
    if h:
        x(
            "UPDATE holdings SET qty = qty + ?, cost = cost + ? WHERE user_id=? AND symbol=?",
            (qty, amount, user_id, sym),
        )
    else:
        x(
            "INSERT INTO holdings(user_id, symbol, qty, cost) VALUES(?,?,?,?)",
            (user_id, sym, qty, amount),
        )
    add_tx(user_id, "trade", -amount, f"شراء {sym} بسعر {price:,.{ASSETS[sym]['dec']}f}")
    send(
        chat_id,
        f"🟢 <b>تم الشراء</b>\n\n{sym}: <b>{qty:.8f}</b>\n"
        f"السعر: {price:,.{ASSETS[sym]['dec']}f} {CUR}\n"
        f"العمولة: {money(fee)}\n\nرصيدك: <b>{money(one('SELECT balance FROM users WHERE user_id=?', (user_id,))['balance'])}</b>"
        + FOOT,
        kb([("📊 السوق", "m:market"), ("💼 محفظتي", "m:wallet")]),
    )


def do_sell(chat_id, user_id, sym, qty):
    h = one("SELECT * FROM holdings WHERE user_id=? AND symbol=?", (user_id, sym))
    if not h or float(h["qty"]) <= 0:
        send(chat_id, f"ماعندكش {sym} للبيع." + FOOT)
        return
    qty = min(qty, float(h["qty"]))
    price = price_of(sym)
    gross = qty * price
    fee = gross * FEE
    net = gross - fee
    x("UPDATE holdings SET qty = qty - ? WHERE user_id=? AND symbol=?", (qty, user_id, sym))
    add_balance(user_id, net)
    add_tx(user_id, "trade", net, f"بيع {sym} بسعر {price:,.{ASSETS[sym]['dec']}f}")
    send(
        chat_id,
        f"🔴 <b>تم البيع</b>\n\n{sym}: {qty:.8f}\n"
        f"الصافي: <b>{money(net)}</b>\n\nرصيدك: <b>{money(one('SELECT balance FROM users WHERE user_id=?', (user_id,))['balance'])}</b>"
        + FOOT,
        kb([("📊 السوق", "m:market")]),
    )


def do_checkin(chat_id, user_id):
    u = one("SELECT * FROM users WHERE user_id=?", (user_id,))
    if u["last_checkin"] == today():
        send(chat_id, "✅ سجلت حضورك النهاردة خلاص. تعال بكرة." + FOOT)
        return
    x("UPDATE users SET last_checkin=? WHERE user_id=?", (today(), user_id))
    add_balance(user_id, CHECKIN_BONUS)
    add_tx(user_id, "checkin", CHECKIN_BONUS, "مكافأة الحضور اليومي")
    send(
        chat_id,
        f"✅ <b>تم تسجيل الحضور</b>\n\nاتضاف لك <b>{money(CHECKIN_BONUS)}</b>.\n"
        f"رصيدك: <b>{money(one('SELECT balance FROM users WHERE user_id=?', (user_id,))['balance'])}</b>"
        + FOOT,
        kb([("🏠 القائمة الرئيسية", "m:home")]),
    )


def admin_panel(chat_id, user_id):
    if ADMIN_ID and user_id != ADMIN_ID:
        send(chat_id, "الأمر ده للمشرف بس.")
        return
    users = one("SELECT COUNT(*) AS c FROM users")["c"]
    bal = one("SELECT COALESCE(SUM(balance),0) AS s FROM users")["s"]
    inv = one("SELECT COALESCE(SUM(amount),0) AS s FROM investments WHERE status='active'")["s"]
    dep = one("SELECT COALESCE(SUM(total_deposit),0) AS s FROM users")["s"]
    text = (
        "🛠 <b>لوحة المشرف</b>\n\n"
        f"👥 المستخدمين: {users}\n"
        f"💰 إجمالي الأرصدة: {money(bal)}\n"
        f"📈 إجمالي المستثمر: {money(inv)}\n"
        f"📥 إجمالي الإيداعات: {money(dep)}"
    )
    send(chat_id, text + FOOT)


# ---------------------------------------------------------------- health + main


class Health(BaseHTTPRequestHandler):
    def do_GET(self):
        body = b"Nile Invest simulation bot: ok\n"
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_HEAD(self):
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.end_headers()

    def log_message(self, *a):
        pass


def start_health():
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Health)
    threading.Thread(target=srv.serve_forever, daemon=True).start()


def set_profile():
    try:
        api("setMyCommands", commands=[
            {"command": "start", "description": "ابدأ من هنا"},
            {"command": "wallet", "description": "محفظتي"},
            {"command": "plans", "description": "خطط الاستثمار"},
            {"command": "market", "description": "السوق المباشر"},
            {"command": "about", "description": "عن المنصة"},
        ])
        api(
            "setMyDescription",
            description="منصة استثمار تجريبية (محاكاة). كل الأرصدة والأرباح افتراضية ولا يتم استخدام أموال حقيقية.",
        )
        api(
            "setMyShortDescription",
            short_description="منصة استثمار تجريبية — محاكاة فقط، بدون أموال حقيقية.",
        )
    except Exception:
        traceback.print_exc()


def handle_update(u):
    if "message" in u:
        handle_message(u["message"])
    elif "callback_query" in u:
        handle_cb(u["callback_query"])


def main():
    if not TOKEN:
        print("BOT_TOKEN missing", flush=True)
    init_db()
    start_health()
    threading.Thread(target=market_thread, daemon=True).start()
    threading.Thread(target=accrue_thread, daemon=True).start()
    threading.Thread(target=set_profile, daemon=True).start()
    print("polling started", flush=True)
    offset = None
    while True:
        try:
            params = {"timeout": 25, "allowed_updates": ["message", "callback_query"]}
            if offset is not None:
                params["offset"] = offset
            r = api("getUpdates", **params)
            if not r.get("ok"):
                time.sleep(3)
                continue
            for u in r.get("result", []):
                offset = u["update_id"] + 1
                try:
                    handle_update(u)
                except Exception:
                    traceback.print_exc()
        except Exception:
            traceback.print_exc()
            time.sleep(3)


if __name__ == "__main__":
    main()
