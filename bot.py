#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
NILE INVEST - Telegram task platform: bot, Mini App and admin panel.

Deposits are real USDT transfers on BNB Chain, credited automatically.
Withdrawals are reviewed in the admin panel and paid out by hand.
Standard library only.
"""
import json
import os
import random
import secrets
import re
import sqlite3
import string
import threading
import time
import traceback
import urllib.request
import hmac
import hashlib
import json
import urllib.parse
import urllib.request
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

TOKEN = ""
ADMIN_ID = int(os.environ.get("ADMIN_ID") or 0)
SUPPORT = os.environ.get("SUPPORT", "@nileinvest_support")
DB_PATH = os.environ.get("DB_PATH", "invest.db")
PORT = int(os.environ.get("PORT") or 8080)

BRAND = os.environ.get("BRAND", "NILE INVEST")
TZ = timezone(timedelta(hours=2))

FOOT = ""

# price, daily income, total profit, tasks per day
VIPS = [
    {"lvl": 0, "price": 0.0, "daily": 1.00, "total": 100.00, "tasks": 1},
    {"lvl": 1, "price": 9.0, "daily": 5.00, "total": 500.00, "tasks": 3},
    {"lvl": 2, "price": 33.0, "daily": 23.00, "total": 2300.00, "tasks": 5},
    {"lvl": 3, "price": 99.0, "daily": 75.00, "total": 7500.00, "tasks": 7},
    {"lvl": 4, "price": 333.0, "daily": 283.00, "total": 28300.00, "tasks": 10},
    {"lvl": 5, "price": 777.0, "daily": 669.00, "total": 66900.00, "tasks": 12},
    {"lvl": 6, "price": 1333.0, "daily": 1159.00, "total": 115900.00, "tasks": 15},
    {"lvl": 7, "price": 2222.0, "daily": 1933.00, "total": 193300.00, "tasks": 18},
    {"lvl": 8, "price": 5555.0, "daily": 4833.00, "total": 483300.00, "tasks": 20},
    {"lvl": 9, "price": 18888.0, "daily": 16433.00, "total": 1643300.00, "tasks": 25},
]

METHODS = {
    "usdt_bep20": {"name": "USDT (BEP-20)", "number": "see settings"},
    "vodafone": {"name": "فودافون كاش", "number": "0100 000 0000"},
    "instapay": {"name": "إنستا باي", "number": "demo@instapay"},
    "usdt": {"name": "USDT (TRC20)", "number": "TDemoWallet000000000000000000000"},
    "bank": {"name": "تحويل بنكي", "number": "EG00 0000 0000 0000 0000 0000 000"},
}

TICKER = [
    "المتاجر في جميع أنحاء العالم تزيد الوعي بمنتجاتها عبر إتمام مهام البيع.",
    "عمولات المهام تُضاف إلى محفظتك فور إتمام المهمة.",
    "المستويات الأعلى تعطي مهام أكثر ودخلًا يوميًا أكبر.",
    "دعوة الأصدقاء ترفع مستوى عضويتك وتمنحك عمولة على فريقك.",
]

ANNOUNCE_1 = (
    "تستخدم {brand} تقنية البلوك تشين لبناء منصة لتطوير سلسلة أعمال التجارة الإلكترونية. "
    "وبصفتنا شركة عالمية، يمتد نطاق أعمالنا ليشمل دولًا ومناطق متعددة. يدفع لنا العديد من التجار "
    "عمولات يوميًا. نسعى لاستقطاب أعضاء من جميع أنحاء العالم لمساعدة التجار والمتاجر في جميع أنحاء "
    "العالم على زيادة الوعي بمنتجاتهم. يمكن للمستخدمين إتمام مهام البيع باستخدام عملات متعددة عبر المنصة."
)
ANNOUNCE_2 = (
    "يعمل النظام بشكل آلي بالكامل: ما عليك سوى تفعيل مستوى والوصول إلى صفحة المهام، وإتمام العضوية (VIP) "
    "المميزة لكسب عمولات تتراوح بين 1 و16,999 دولار أمريكي (USDT). يمكنك سحب أرباحك فور إتمام المهمة. "
    "تتمثل مهمتنا الأساسية في مساعدة منصات التجارة الإلكترونية العالمية الكبرى على تحسين تصنيفات المنتجات. "
    "على منصة {brand}، ستنشئ طلبات منتجات ثم تُكملها وتحصل على عمولتها."
)

# ---------------------------------------------------------------- database

_conn = None
_lock = threading.RLock()

DATABASE_URL = (os.environ.get("DATABASE_URL") or "").strip()
USING_PG = DATABASE_URL.startswith(("postgres://", "postgresql://"))
_TABLES_WITH_ID = ("txs", "vip_log", "deposits", "withdrawals", "admin_log", "tasks", "notifs")


def _pg_sql(sql):
    out = sql.replace("INTEGER PRIMARY KEY AUTOINCREMENT", "BIGSERIAL PRIMARY KEY")
    return out.replace("?", "%s")


class _PGResult:
    def __init__(self, rows=None, lastrowid=None, rowcount=-1):
        self._rows = list(rows or [])
        self.lastrowid = lastrowid
        self.rowcount = rowcount

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None


class _PGConn:
    """Small sqlite3-compatible shim over psycopg2 (named rows, ? placeholders)."""

    def __init__(self, url):
        import psycopg2
        import psycopg2.extras
        self._extras = psycopg2.extras
        self.raw = psycopg2.connect(url)
        self.raw.autocommit = False

    def _cur(self):
        return self.raw.cursor(cursor_factory=self._extras.RealDictCursor)

    def execute(self, sql, args=()):
        s = _pg_sql(sql)
        if s.strip().upper().startswith("PRAGMA"):
            return _PGResult()
        head = s.lstrip()[:6].upper()
        want_id = head == "INSERT" and "RETURNING" not in s.upper() and any(
            ("INTO " + t) in s for t in _TABLES_WITH_ID
        )
        cur = self._cur()
        try:
            if want_id:
                cur.execute(s + " RETURNING id", tuple(args))
                row = cur.fetchone()
                rid = (row or {}).get("id")
                return _PGResult([row] if row else [], rid, cur.rowcount)
            cur.execute(s, tuple(args))
            rows = cur.fetchall() if cur.description else None
            return _PGResult(rows, None, cur.rowcount)
        except Exception:
            # never leave the shared connection in an aborted transaction
            try:
                self.raw.rollback()
            except Exception:
                pass
            raise

    def executescript(self, script):
        cur = self._cur()
        try:
            cur.execute(_pg_sql(script))
        except Exception:
            try:
                self.raw.rollback()
            except Exception:
                pass
            raise

    def commit(self):
        self.raw.commit()

    def rollback(self):
        self.raw.rollback()


def db():
    global _conn
    if _conn is None:
        if USING_PG:
            _conn = _PGConn(DATABASE_URL)
        else:
            _conn = sqlite3.connect(DB_PATH, check_same_thread=False)
            _conn.row_factory = sqlite3.Row
            try:
                _conn.execute("PRAGMA journal_mode=WAL")
            except Exception:
                pass
    return _conn


def _reset_conn():
    global _conn
    try:
        if _conn is not None and USING_PG:
            _conn.raw.close()
    except Exception:
        pass
    _conn = None


def _is_conn_error(e):
    n = type(e).__name__
    return n in ("InterfaceError", "OperationalError") or "connection" in str(e).lower() and "closed" in str(e).lower()


def q(sql, args=()):
    with _lock:
        try:
            c = db()
            rows = c.execute(sql, args).fetchall()
            if USING_PG:
                c.commit()  # never leave a read transaction open (it blocks migrations)
            return rows
        except Exception as e:
            if USING_PG and _is_conn_error(e):
                _reset_conn()
                c = db()
                rows = c.execute(sql, args).fetchall()
                c.commit()
                return rows
            raise


def one(sql, args=()):
    rows = q(sql, args)
    return rows[0] if rows else None


def x(sql, args=()):
    with _lock:
        try:
            c = db()
            cur = c.execute(sql, args)
            c.commit()
            return cur
        except Exception as e:
            if USING_PG and _is_conn_error(e):
                _reset_conn()
                c = db()
                cur = c.execute(sql, args)
                c.commit()
                return cur
            raise


def init_db():
    with _lock:
        c = db()
        c.executescript(
            """
            CREATE TABLE IF NOT EXISTS users(
                user_id BIGINT PRIMARY KEY,
                username TEXT, first_name TEXT,
                account_no TEXT, ref_code TEXT, referred_by BIGINT,
                balance REAL DEFAULT 0, vip INTEGER DEFAULT 0,
                recharge REAL DEFAULT 0, total_withdraw REAL DEFAULT 0,
                total_profit REAL DEFAULT 0, ref_count INTEGER DEFAULT 0,
                task_date TEXT, tasks_done INTEGER DEFAULT 0,
                wheel_ts REAL DEFAULT 0, seen_announce INTEGER DEFAULT 0,
                joined REAL
            );
            CREATE TABLE IF NOT EXISTS txs(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id BIGINT, kind TEXT, amount REAL, note TEXT, ts REAL
            );
            CREATE TABLE IF NOT EXISTS vip_log(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id BIGINT, vip INTEGER, price REAL, ts REAL
            );
            CREATE TABLE IF NOT EXISTS deposits(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id BIGINT, amount REAL, method TEXT,
                status TEXT DEFAULT 'pending', ts REAL, decided REAL
            );
            CREATE TABLE IF NOT EXISTS withdrawals(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id BIGINT, amount REAL,
                status TEXT DEFAULT 'pending', ts REAL, decided REAL
            );
            CREATE TABLE IF NOT EXISTS admin_log(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts REAL, admin_id BIGINT, action TEXT, target_id BIGINT, amount REAL, note TEXT
            );
            CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY, v TEXT);
            CREATE TABLE IF NOT EXISTS tasks(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id BIGINT, day TEXT, price REAL, income REAL,
                status TEXT DEFAULT 'progress', ts REAL
            );
            """
        )
        c.commit()
        for stmt in ("ALTER TABLE users ADD COLUMN blocked INTEGER DEFAULT 0",
                     "ALTER TABLE users ADD COLUMN lang TEXT",
                     "ALTER TABLE deposits ADD COLUMN flag TEXT",
                     "ALTER TABLE withdrawals ADD COLUMN address TEXT",
                     "ALTER TABLE deposits ADD COLUMN txid TEXT",
                     "ALTER TABLE withdrawals ADD COLUMN txid TEXT",
                     "ALTER TABLE tasks ADD COLUMN src TEXT DEFAULT 'vip'",
                     "ALTER TABLE deposits ADD COLUMN pay_token TEXT"):
            try:
                c.execute(stmt)
                c.commit()
            except Exception:
                try:
                    c.rollback()
                except Exception:
                    pass
        c.executescript(
            """
            CREATE TABLE IF NOT EXISTS notifs(
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id BIGINT, text TEXT, ts REAL, seen INTEGER DEFAULT 0,
                kind TEXT, amount REAL, ref TEXT, status TEXT
            );
            """
        )
        c.commit()


def setting(k, default=""):
    r = one("SELECT v FROM settings WHERE k=?", (k,))
    return r["v"] if r else default


def set_setting(k, v):
    x("INSERT INTO settings(k, v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, v))


def admin_ids():
    ids = set()
    env = (os.environ.get("ADMIN_IDS") or "").strip()
    for part in env.replace(" ", ",").split(","):
        if part.strip().isdigit():
            ids.add(int(part.strip()))
    stored = setting("admins", "")
    for part in stored.split(","):
        if part.strip().isdigit():
            ids.add(int(part.strip()))
    return ids


def is_admin(uid):
    return uid in admin_ids()


def alog(admin_id, action, target_id, amount, note):
    x(
        "INSERT INTO admin_log(ts, admin_id, action, target_id, amount, note) VALUES(?,?,?,?,?,?)",
        (time.time(), admin_id, action, target_id, amount, note),
    )


def rnd_code(n=6):
    return "".join(random.choice(string.ascii_lowercase + string.digits) for _ in range(n))


def get_user(user_id, username=None, first_name=None):
    u = one("SELECT * FROM users WHERE user_id=?", (user_id,))
    if u:
        if username and username != u["username"]:
            x("UPDATE users SET username=? WHERE user_id=?", (username, user_id))
        return one("SELECT * FROM users WHERE user_id=?", (user_id,))
    print("new user", user_id, username, flush=True)
    acc = "".join(random.choice("0123456789") for _ in range(10))
    x(
        "INSERT INTO users(user_id, username, first_name, account_no, ref_code, joined)"
        " VALUES(?,?,?,?,?,?)",
        (user_id, username, first_name, acc, rnd_code(), time.time()),
    )
    return one("SELECT * FROM users WHERE user_id=?", (user_id,))


def add_tx(user_id, kind, amount, note):
    x(
        "INSERT INTO txs(user_id, kind, amount, note, ts) VALUES(?,?,?,?,?)",
        (user_id, kind, amount, note, time.time()),
    )


def add_balance(user_id, amount):
    if USING_PG:
        x("UPDATE users SET balance = CAST(ROUND(CAST(balance AS NUMERIC) + CAST(? AS NUMERIC), 2) AS DOUBLE PRECISION) WHERE user_id=?",
          (amount, user_id))
    else:
        x("UPDATE users SET balance = ROUND(balance + ?, 2) WHERE user_id=?", (amount, user_id))


def debit_balance(user_id, amount):
    """Atomic hold: one UPDATE whose WHERE clause checks the balance in 2-decimal units."""
    amount = round(float(amount), 2)
    if amount <= 0:
        return False
    if USING_PG:
        cur = x("UPDATE users SET balance = CAST(ROUND(CAST(balance AS NUMERIC) - CAST(? AS NUMERIC), 2) AS DOUBLE PRECISION) "
                "WHERE user_id=? AND ROUND(CAST(balance AS NUMERIC), 2) >= CAST(? AS NUMERIC)", (amount, user_id, amount))
    else:
        cur = x("UPDATE users SET balance = ROUND(balance - ?, 2) WHERE user_id=? AND ROUND(balance, 2) >= ?",
                (amount, user_id, amount))
    return getattr(cur, "rowcount", 0) == 1


# ---------------------------------------------------------------- helpers


def money(v):
    try:
        return f"${v:,.2f}"
    except Exception:
        return f"${v}"


def dstr(ts):
    return datetime.fromtimestamp(ts, TZ).strftime("%Y-%m-%d %H:%M")


def today():
    return datetime.now(TZ).strftime("%Y-%m-%d")


def vip_info(lvl):
    lvl = max(0, min(9, int(lvl)))
    try:
        rows = vip_table()
        if rows and lvl < len(rows):
            v = rows[lvl]
            return {"lvl": lvl, "price": float(v.get("price", 0)), "daily": float(v.get("daily", 0)),
                    "total": float(v.get("total", 0)), "tasks": int(v.get("tasks", 1))}
    except Exception:
        traceback.print_exc()
    return VIPS[lvl]


def vip_cost(cur_lvl, lvl):
    """What moving from cur_lvl to lvl actually costs: the tier's price minus
    what the tier already held has paid. Reaching VIP N therefore always costs
    price(N) in total, whether the user climbed or jumped, and a held tier is
    never charged twice. Returns None when lvl is not above cur_lvl."""
    cur = max(0, int(cur_lvl or 0))
    want = int(lvl or 0)
    if want <= cur:
        return None
    return max(0.0, round(float(vip_info(want)["price"]) - float(vip_info(cur)["price"]), 2))


def mask(name):
    name = (name or "user").replace("@", "")
    if len(name) <= 3:
        return name + "*****"
    return name[:3] + "*****" + name[-1]


# ---------------------------------------------------------------- telegram

API = "https://api.telegram.org/bot{}/".format(TOKEN)


def api(method, **params):
    data = json.dumps(params).encode("utf-8")
    req = urllib.request.Request(
        "https://api.telegram.org/bot%s/%s" % (TOKEN, method),
        data=data,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=40) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        print("API error", method, e.code, e.read().decode("utf-8", "replace"), flush=True)
        return {"ok": False}
    except Exception as e:
        print("API exception", method, e, flush=True)
        return {"ok": False}


def btn(text, data=None, url=None):
    if url:
        return {"text": text, "url": url}
    return {"text": text, "callback_data": data}


QUIET_USER_CHAT = os.environ.get("QUIET_USER_CHAT", "1") != "0"
_ALLOW_USER_SEND = {"on": False}


def send(chat_id, text, keyboard=None):
    if QUIET_USER_CHAT:
        if not _ALLOW_USER_SEND["on"]:
            print("send suppressed for", chat_id, flush=True)
            return None
        _ALLOW_USER_SEND["on"] = False
    params = {
        "chat_id": chat_id,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    if keyboard:
        params["reply_markup"] = {"inline_keyboard": keyboard}
    return api("sendMessage", **params)


def edit(chat_id, message_id, text, keyboard=None):
    params = {
        "chat_id": chat_id,
        "message_id": message_id,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    if keyboard:
        params["reply_markup"] = {"inline_keyboard": keyboard}
    return api("editMessageText", **params)


def tabbar(active=""):
    mark = lambda k, label: ("• " if active == k else "") + label
    return [
        [btn(mark("home", "🏠 بيت"), "t:home"), btn(mark("task", "📋 مهمة"), "t:task"), btn(mark("team", "👥 فريق"), "t:team")],
        [btn(mark("vip", "👑 كبار الشخصيات"), "t:vip"), btn(mark("me", "👤 أنا"), "t:me")],
    ]


# ---------------------------------------------------------------- screens


def kb_home():
    return [
        [btn("💰 تعبئة رصيد", "t:dep"), btn("💸 ينسحب", "t:wd")],
        [btn("🎯 برنامج", "t:act"), btn("🏢 الشركة", "t:company")],
        [btn("🎡 عجلة الحظ", "t:wheel"), btn("🏆 قائمة الأعضاء", "t:members")],
    ] + tabbar("home")


def view_home(uid):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    v = vip_info(u["vip"])
    tick = TICKER[int(time.time() // 60) % len(TICKER)]
    text = (
        f"<b>{BRAND}</b>\n"
        "━━━━━━━━━━━━━━━\n"
        f"<b>balance</b>\n"
        f"<b>{money(u['balance'])}</b>\n\n"
        f"<code>{u['account_no']}</code>   <b>VIP{u['vip']}</b>\n"
        "━━━━━━━━━━━━━━━\n"
        f"📢 {tick}"
    )
    return text + FOOT, kb_home()


def view_announce(page=1):
    body = ANNOUNCE_1 if page == 1 else ANNOUNCE_2
    text = "إعلان\n━━━━━━━━━━━━━━━\n\n" + body.format(brand=BRAND)
    if page == 1:
        k = [[btn("يغلق", "a:close"), btn("التالي", "a:2")]]
    else:
        k = [[btn("يغلق", "a:close")]]
    return text + FOOT, k


def view_act(uid):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    text = (
        "الأنشطة\n\n"
        f"🟢 <b>+23.00 USDT</b>  ب A تمت دعوة 33 عضوًا من المستوى VIP2 مجانًا.\n"
        f"    <i>دعواتك الحالية: {u['ref_count'] or 0}</i>\n\n"
        f"🟢 <b>+75.00 USDT</b>  نجحت في دعوة 4 أعضاء من المستوى VIP3 لإكمال عملية إعادة الشحن.\n\n"
        "قاعة المهام\n"
        "━━━━━━━━━━━━━━━"
    )
    rows = []
    for row in vip_table()[:6]:
        v = vip_info(row["lvl"])
        if v["lvl"] <= u["vip"]:
            rows.append([btn(f"🔓 VIP{v['lvl']}", f"v:{v['lvl']}")])
        else:
            rows.append([btn(f"🔒 VIP{v['lvl']} — المطلوب {money(vip_cost(u['vip'], v['lvl']))}", f"v:{v['lvl']}")])
    rows.append([btn("عرض كل المستويات ➡️", "t:vip")])
    rows += tabbar("home")
    return text + FOOT, rows


def view_vip(uid):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    lines = ["سجل الترقية", "━━━━━━━━━━━━━━━", ""]
    rows = []
    for row in vip_table():
        v = vip_info(row["lvl"])
        state = "نشط ✅" if u["vip"] >= v["lvl"] else "متاح للفتح"
        lines.append(
            f"<b>VIP{v['lvl']}</b> — {state}\n"
            f"مهام يومية: {v['tasks']} · دخل يومي: {v['daily']:.2f}\n"
            f"إجمالي الربح: {v['total']:.2f} USDT\n"
            f"سعر المستوى: {v['price']:.2f} USDT\n"
        )
        if u["vip"] < v["lvl"]:
            rows.append([btn(f"افتح الآن {money(vip_cost(u['vip'], v['lvl']))} — VIP{v['lvl']}", f"v:{v['lvl']}")])
    rows += tabbar("vip")
    return "\n".join(lines) + FOOT, rows


def view_vip_detail(uid, lvl):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    v = vip_info(lvl)
    if u["vip"] >= v["lvl"]:
        state = "مفعّل ✅"
        cost = 0.0
    else:
        state = "متاح للفتح"
        cost = vip_cost(u["vip"], lvl)
    text = (
        f"<b>VIP{lvl}</b>\n━━━━━━━━━━━━━━━\n"
        f"سعر المستوى: {money(v['price'])}\n"
        f"المطلوب منك: <b>{money(cost)}</b>\n"
        f"مهام يومية: {v['tasks']}\n"
        f"دخل يومي: <b>{money(v['daily'])}</b>\n"
        f"إجمالي الربح: {money(v['total'])} USDT\n"
        f"صلاحية: 100 يوم\n\n"
        f"الحالة: {state}\n"
        f"رصيدك: <b>{money(u['balance'])}</b>"
    )
    rows = []
    if u["vip"] < v["lvl"]:
        rows.append([btn(f"افتح الآن {money(cost)}", f"vbuy:{lvl}")])
    rows.append([btn("⬅️ سجل الترقية", "t:vip")])
    rows += tabbar("vip")
    return text + FOOT, rows


def free_allowance():
    """The free daily task is its own allowance: it never takes a slot from a VIP quota."""
    try:
        v = vip_table()[0]
        return max(0, int(v.get("tasks", 1))), float(v.get("daily", 0))
    except Exception:
        traceback.print_exc()
        return 1, 1.0


def reset_vip_quota(uid):
    """A tier grants its full task count as fresh tasks, so a new tier starts a clean quota.

    The free daily task belongs to VIP0 only: opening a package drops any free task that is
    still open today, so the upgrade never leaves a free task sitting on top of the package.
    """
    x("UPDATE users SET tasks_done=0 WHERE user_id=?", (uid,))
    x("DELETE FROM tasks WHERE user_id=? AND day=? AND src='vip' AND status='progress'", (uid, today()))
    x("DELETE FROM tasks WHERE user_id=? AND day=? AND src='free' AND status='progress'", (uid, today()))


def task_counts(uid):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    day = today()
    if u["task_date"] != day:
        x("UPDATE users SET task_date=?, tasks_done=0 WHERE user_id=?", (day, uid))
        x("DELETE FROM tasks WHERE user_id=? AND day<>?", (uid, day))
        u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    lvl = int(u["vip"] or 0)
    free_n, free_income = free_allowance()
    if lvl > 0:
        # The free daily task is a VIP0-only allowance: once a package is open the daily
        # renewal hands out that package's tasks and nothing else.
        free_n = 0
    v = vip_info(u["vip"])
    vip_total = int(v["tasks"] or 0) if lvl > 0 else 0
    vip_done = int(u["tasks_done"] or 0)
    free_rows = q("SELECT * FROM tasks WHERE user_id=? AND day=? AND src='free'", (uid, day))
    if free_n and len(free_rows) < free_n:
        for _ in range(free_n - len(free_rows)):
            x("INSERT INTO tasks(user_id, day, price, income, status, ts, src) VALUES(?,?,?,?,'progress',?,'free')",
              (uid, day, round(free_income * 10, 2), round(free_income, 2), time.time()))
        free_rows = q("SELECT * FROM tasks WHERE user_id=? AND day=? AND src='free'", (uid, day))
    free_done = sum(1 for r in free_rows if r["status"] == "done")
    open_vip = one("SELECT COUNT(*) c FROM tasks WHERE user_id=? AND day=? AND src='vip' AND status='progress'",
                   (uid, day))["c"]
    if vip_total and vip_done + int(open_vip) < vip_total:
        daily = float(v["daily"] or 0)
        per = round(daily / max(1, vip_total), 2)
        tail = round(daily - per * (vip_total - 1), 2)
        start = vip_done + int(open_vip)
        for i in range(start, vip_total):
            inc = tail if i == vip_total - 1 else per
            x("INSERT INTO tasks(user_id, day, price, income, status, ts, src) VALUES(?,?,?,?,'progress',?,'vip')",
              (uid, day, round(inc * 10, 2), inc, time.time()))
    return free_n + vip_total, free_done + vip_done


def view_task(uid, tab="progress"):
    total, done = task_counts(uid)
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    day = today()
    remaining = max(0, total - done)
    end = datetime.now(TZ).replace(hour=23, minute=59, second=59, microsecond=0)
    left = max(0, int((end - datetime.now(TZ)).total_seconds()))
    hh, mm, ss = left // 3600, (left % 3600) // 60, left % 60
    text = (
        "إعادة تعيين المهمة\n"
        f"<b>{hh:02d}:{mm:02d}:{ss:02d}</b>\n"
        "━━━━━━━━━━━━━━━\n"
        f"المهام المتبقية اليوم: <b>{remaining}</b>\n"
        f"جميع المهام لهذا اليوم: <b>{total}</b>\n"
        "━━━━━━━━━━━━━━━\n"
    )
    rows = [[btn("في تَقَدّم" if tab == "progress" else "· في تَقَدّم", "tk:progress"),
             btn("مكتمل" if tab == "done" else "· مكتمل", "tk:done")]]
    if tab == "progress":
        row = one(
            "SELECT * FROM tasks WHERE user_id=? AND day=? AND status='progress' ORDER BY id LIMIT 1",
            (uid, day),
        )
        if row:
            text += (
                f"\n<b>{BRAND}</b>\n"
                f"سعر   {row['price']:.2f}\n"
                f"دخل   {row['income']:.2f}\n"
            )
            rows.append([btn("إكمال", f"tkdone:{row['id']}")])
        else:
            text += "\nخلصت مهام النهاردة. عود غدًا بعد إعادة التعيين."
    else:
        done_rows = q(
            "SELECT * FROM tasks WHERE user_id=? AND day=? AND status='done' ORDER BY id DESC LIMIT 5",
            (uid, day),
        )
        if done_rows:
            text += "\n" + "\n".join(
                f"✅ {BRAND} · سعر {r['price']:.2f} · دخل {r['income']:.2f}" for r in done_rows
            )
        else:
            text += "\nمفيش مهام مكتملة النهاردة."
    rows += tabbar("task")
    return text + FOOT, rows


def view_team(uid):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    me = api("getMe")
    uname = (me.get("result") or {}).get("username", "") if me.get("ok") else ""
    link = f"https://t.me/{uname}?start=ref_{u['ref_code']}" if uname else "—"
    share_text = f"انضم معايا على {BRAND} وابدأ في الربح"
    text = (
        "شفرة الدعوة:\n"
        f"<code>{u['ref_code']}</code>\n\n"
        f"شارك رابط الإحالة الخاص بك وابدأ في الربح\n"
        f"<code>{link}</code>\n\n"
        "📅 فترة الاختيار\n"
        "━━━━━━━━━━━━━━━\n"
        f"حجم الفريق: {u['ref_count'] or 0}    إعادة شحن الفريق: $0.00\n"
        f"انسحاب الفريق: $0.00    فريق جديد: {u['ref_count'] or 0}\n"
        "إعادة الشحن لأول مرة: 0    الانسحاب الأول: 0\n"
        "━━━━━━━━━━━━━━━\n"
        "مستوى 1 — نسبة العمولة <b>10%</b>\n"
        "مستوى 2 — نسبة العمولة <b>3%</b>\n"
        "مستوى 3 — نسبة العمولة <b>1%</b>"
    )
    rows = [
        [btn("X", url=f"https://twitter.com/intent/tweet?text={urllib.parse.quote(share_text)}%20{urllib.parse.quote(link)}"),
         btn("Facebook", url=f"https://www.facebook.com/sharer/sharer.php?u={urllib.parse.quote(link)}"),
         btn("Telegram", url=f"https://t.me/share/url?url={urllib.parse.quote(link)}&text={urllib.parse.quote(share_text)}")],
        [btn("WhatsApp", url=f"https://wa.me/?text={urllib.parse.quote(share_text + ' ' + link)}"),
         btn("Instagram", url="https://www.instagram.com/"),
         btn("TikTok", url="https://www.tiktok.com/")],
        [btn("📋 نسخ الرابط", "copy:link")],
    ]
    rows += tabbar("team")
    return text + FOOT, rows


def view_me(uid):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    text = (
        f"<b>{BRAND}</b>\n"
        f"رقم الحساب: <code>{u['account_no']}</code>\n"
        f"<b>VIP{u['vip']}</b>\n"
        "━━━━━━━━━━━━━━━\n"
        f"الرصيد الإجمالي (USDT): <b>{money(u['balance'])}</b>\n"
        f"مبلغ إعادة الشحن (USDT): {money(u['recharge'])}"
    )
    rows = [
        [btn("💰 تعبئة رصيد", "t:dep"), btn("💸 ينسحب", "t:wd")],
        [btn("🧾 حساب", "t:account"), btn("📊 السجلات المالية", "t:tx:0")],
        [btn("🔒 تغيير كلمة المرور", "t:passwd")],
    ] + tabbar("me")
    return text + FOOT, rows


def view_company():
    text = (
        f"🏢 <b>{BRAND}</b>\n"
        "━━━━━━━━━━━━━━━\n"
        "منصة مهام تجارة إلكترونية: تُنشئ طلبات منتجات وتُكملها وتحصل على عمولتها.\n\n"
        f"الدعم: {SUPPORT}"
    )
    return text, [[btn("📢 الإعلان", "a:1"), btn("🏆 قائمة الأعضاء", "t:members")]] + tabbar("home")


def view_members(uid):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    rows_db = q(
        "SELECT first_name, username, vip, total_profit FROM users WHERE user_id<>? ORDER BY total_profit DESC LIMIT 8",
        (uid,),
    )
    lines = ["قائمة الأعضاء", "━━━━━━━━━━━━━━━"]
    if rows_db:
        for r in rows_db:
            lines.append(
                f"@{mask(r['username'] or r['first_name'])}  <b>+{money(r['total_profit'] or 0)}</b>  VIP{r['vip']}"
            )
    demo = [
        ("8gpw", 69.00, 2), ("m7dh", 1415.00, 4), ("k3la", 240.00, 1),
        ("z9qd", 888.00, 3), ("n4tb", 16990.00, 9), ("r6hy", 55.00, 1),
    ]
    for name, amt, lvl in demo:
        lines.append(f"@{name}*****  <b>+{money(amt)}</b>  VIP{lvl}")
    return "\n".join(lines) + FOOT, [[btn("🔄 تحديث", "t:members")]] + tabbar("home")


def view_wheel(uid):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    wait = max(0, int((float(u["wheel_ts"] or 0) + 6 * 3600) - time.time()))
    text = (
        "🎡 عجلة الحظ\n"
        "━━━━━━━━━━━━━━━\n"
        "الأوقات المتبقية: "
        + (f"{wait // 3600:02d}:{(wait % 3600) // 60:02d}" if wait else "0")
        + "\n\n"
        "ادعُ 99 صديقًا لإعادة تعيين العجلة.\n"
        "الجوائز: 5.5K · 35.5K · 15.5K · 55.00 · 1.55 · 555.00 · 0.55 · 55.5K"
    )
    rows = []
    if wait:
        rows.append([btn("⏳ متاح بعد قليل", "noop")])
    else:
        rows.append([btn("يشــارك", "spin")])
    rows += tabbar("home")
    return text + FOOT, rows


def view_dep(uid):
    text = "💰 تعبئة رصيد\n\nاختار المبلغ:"
    return text + FOOT, [
        [btn("$9", "d:9"), btn("$33", "d:33"), btn("$99", "d:99")],
        [btn("$333", "d:333"), btn("$777", "d:777"), btn("$1333", "d:1333")],
        [btn("✏️ مبلغ آخر", "d:other")],
    ] + tabbar("me")


def view_dep_methods(amount):
    text = f"💰 تعبئة رصيد {money(amount)}\n\nاختار طريقة الدفع:"
    return text + FOOT, [
        [btn("📱 فودافون كاش", f"dm:vodafone:{amount:.0f}")],
        [btn("🏧 إنستا باي", f"dm:instapay:{amount:.0f}")],
        [btn("🪙 USDT (TRC20)", f"dm:usdt:{amount:.0f}")],
        [btn("🏦 تحويل بنكي", f"dm:bank:{amount:.0f}")],
        [btn("⬅️ رجوع", "t:dep")],
    ]


def view_dep_confirm(method, amount):
    m = METHODS[method]
    text = (
        f"💰 تعبئة رصيد {money(amount)}\n\n"
        f"الطريقة: {m['name']}\n"
        f"البيانات: <code>{m['number']}</code>\n\n"
        "حوّل المبلغ ثم اضغط تأكيد. التحويلات بتتأكد في أقل من دقيقة."
    )
    return text + FOOT, [
        [btn("✅ تم التحويل", f"dok:{method}:{amount:.0f}")],
        [btn("⬅️ رجوع", "t:dep")],
    ]


def view_tx(uid, page):
    per = 8
    rows = q(
        "SELECT * FROM txs WHERE user_id=? ORDER BY ts DESC LIMIT ? OFFSET ?",
        (uid, per + 1, page * per),
    )
    icons = {"deposit": "📥", "withdraw": "📤", "vip": "👑", "task": "✅", "ref": "👥", "wheel": "🎡", "bonus": "🎁"}
    text = "📊 السجلات المالية\n\n"
    if not rows:
        text += "مفيش عمليات لسه."
    for r in rows[:per]:
        text += f"{icons.get(r['kind'], '•')} {r['note']}\n   <b>{money(r['amount'])}</b> · {dstr(r['ts'])}\n"
    nav = []
    if page > 0:
        nav.append(btn("⬅️ الأحدث", f"t:tx:{page - 1}"))
    if len(rows) > per:
        nav.append(btn("الأقدم ➡️", f"t:tx:{page + 1}"))
    kb = ([nav] if nav else []) + tabbar("me")
    return text + FOOT, kb


def view_account(uid):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    text = (
        "🧾 حساب\n\n"
        f"رقم الحساب: <code>{u['account_no']}</code>\n"
        f"الاسم: {u['first_name'] or '—'}\n"
        f"المستوى: VIP{u['vip']}\n"
        f"كود الإحالة: <code>{u['ref_code']}</code>\n"
        f"تاريخ الانضمام: {dstr(u['joined'])}\n"
        f"إجمالي الأرباح: {money(u['total_profit'])}\n"
        f"إجمالي السحب: {money(u['total_withdraw'])}"
    )
    return text + FOOT, tabbar("me")


def view_passwd():
    text = (
        "🔒 تغيير كلمة المرور\n\n"
        "الحساب هنا مربوط بتليجرام، فمفيش كلمة مرور حقيقية تتغير."
    )
    return text + FOOT, [[btn("⬅️ رجوع", "t:me")]]


# ---------------------------------------------------------------- flows


def notify_admins(text, keyboard=None):
    print("admin notice suppressed", flush=True)
    return None


BSC_USDT = {
    "testnet": "0x151376bcfb6831ccc773cabbf3fd7e80eae12e2d",
    "mainnet": "0x55d398326f99059fF775485246999027B3197955",
}


def bsc_api_key():
    return (os.environ.get("BSCSCAN_API_KEY") or setting("bscscan_key") or "").strip()


def bsc_network():
    # Mainnet is disabled at the service level: only an explicit ALLOW_MAINNET=1
    # environment variable (never set for the demo) can enable it. Settings and the UI cannot.
    if os.environ.get("ALLOW_MAINNET") != "1":
        return "testnet"
    n = (setting("bsc_network") or os.environ.get("BSC_NETWORK") or "testnet").strip().lower()
    return "mainnet" if n == "mainnet" else "testnet"


def deposit_chain():
    """Chain the deposit address lives on. 56 = BNB Smart Chain mainnet (real USDT)."""
    try:
        return int(cfg("deposit_chain") or 56)
    except Exception:
        return 56


def deposit_token():
    """BEP-20 token contract the deposit page charges in. Admin-editable, no redeploy."""
    tok = str(cfg("deposit_token") or "").strip()
    if re.fullmatch(r"0x[0-9a-fA-F]{40}", tok):
        return tok
    return BSC_USDT["mainnet"]


def deposit_net():
    return "mainnet" if deposit_chain() == 56 else "testnet"


def explorer_tx(txhash, net=None):
    net = net or bsc_network()
    base = "https://bscscan.com" if net == "mainnet" else "https://testnet.bscscan.com"
    return base + "/tx/" + str(txhash)


def ensure_dep_index():
    try:
        x("CREATE UNIQUE INDEX IF NOT EXISTS dep_txid_uq ON deposits(txid) WHERE txid <> ''")
    except Exception as e:
        print("dep index:", e, flush=True)


def unique_deposit_amount(base):
    base = round(float(base), 2)
    for _ in range(80):
        cand = round(base + random.randint(1, 99) / 100.0, 2)
        if not one("SELECT id FROM deposits WHERE (status='pending' OR ts > ?) AND ABS(amount - ?) < 0.000001",
                   (time.time() - 3 * 86400, cand)):
            return cand
    return round(base + random.randint(1, 99) / 100.0, 2)


def _pad32(hexstr):
    return str(hexstr).lower().replace("0x", "").rjust(64, "0")


def pay_links(amount, address, dep_id=0, pay_token=""):
    """Wallet handoff links: each one opens the wallet with the transfer already filled in."""
    net = deposit_net()
    chain = deposit_chain()
    token = deposit_token()
    amt = round(float(amount), 2)
    units = str(int(round(amt * 10 ** 18)))
    amt_s = ("%.8f" % amt).rstrip("0").rstrip(".")
    token_contract = token
    eip681 = "ethereum:%s@%d/transfer?address=%s&uint256=%s" % (token, chain, address, units)
    host = base_url().rstrip("/").replace("https://", "").replace("http://", "")
    path = "/p/" + pay_token if pay_token else "/pay?d=%d" % int(dep_id or 0)
    pay_url = "https://" + host + path
    # MetaMask's own send deeplink is unreliable about switching chains (open bugs #32287,
    # #37818), so it opens our page inside MetaMask's browser instead: the page switches to
    # BNB Chain, checks the chain id, and only then asks the wallet to sign.
    metamask = "https://link.metamask.io/dapp/" + host + path
    if chain == 56:
        # Trust Wallet native send: asset id carries the chain, so no wrong-network risk.
        trust = ("https://link.trustwallet.com/send?asset=c20000714_t%s&address=%s&amount=%s"
                 % (token_contract, address, amt_s))
    else:
        trust = "https://link.trustwallet.com/open_url?coin_id=%d&url=%s" % (
            20000714, urllib.parse.quote(pay_url, safe=""))
    return {"metamask": metamask, "trust": trust, "eip681": eip681, "pay": pay_url,
            "token": token_contract, "chain": chain, "units": units}


def ref_rates():
    """Commission percent per level, level 1 first. Admin setting 'ref_levels', e.g. 10,5,3,1,1."""
    raw = cfg("ref_levels") or "10,5,3,1,1"
    if isinstance(raw, (list, tuple)):
        parts = list(raw)
    else:
        parts = str(raw).replace("%", "").replace("\u060c", ",").replace(";", ",").split(",")
    out = []
    for p in parts:
        try:
            v = float(str(p).strip())
        except Exception:
            continue
        out.append(max(0.0, min(100.0, v)))
    return out[:10] or [10.0, 5.0, 3.0, 1.0, 1.0]


def ref_chain(uid, limit=10):
    """Uplines of uid, nearest first. Stops at a cycle and never repeats a user."""
    seen = {int(uid)}
    chain = []
    cur = int(uid)
    while len(chain) < limit:
        r = one("SELECT referred_by FROM users WHERE user_id=?", (cur,))
        nxt = r["referred_by"] if r else None
        if not nxt or int(nxt) in seen:
            break
        nxt = int(nxt)
        seen.add(nxt)
        chain.append(nxt)
        cur = nxt
    return chain


def pay_referral(uid, amount):
    """Multi-level commission on every approved deposit. One tx row and one in-app notice per payee."""
    paid = []
    try:
        rates = ref_rates()
        for lvl, payee in enumerate(ref_chain(uid, len(rates)), 1):
            pct = rates[lvl - 1]
            bonus = round(float(amount) * pct / 100.0, 2)
            if bonus <= 0:
                continue
            add_balance(payee, bonus)
            pct_s = ("%g" % pct)
            add_tx(payee, "ref", bonus, "عمولة إحالة مستوى %d (%s%%)" % (lvl, pct_s))
            notify_user(payee, "عمولة إحالة مستوى %d بقيمة %s" % (lvl, money(bonus)), "ref", float(bonus), "", "approved")
            paid.append((payee, lvl, bonus))
    except Exception:
        traceback.print_exc()
    return paid


def credit_deposit(dep, txhash, net=None):
    cur = x("UPDATE deposits SET status='approved', txid=?, decided=? WHERE id=? AND status='pending'",
            (txhash, time.time(), dep["id"]))
    if getattr(cur, "rowcount", 1) != 1:
        return False
    add_balance(dep["user_id"], dep["amount"])
    x("UPDATE users SET recharge = recharge + ? WHERE user_id=?", (dep["amount"], dep["user_id"]))
    add_tx(dep["user_id"], "deposit", dep["amount"], "تعبئة تلقائية #%s" % dep["id"])
    pay_referral(dep["user_id"], dep["amount"])
    notify_user(dep["user_id"], "تم الإيداع بنجاح بقيمة " + money(dep["amount"]), "dep",
                float(dep["amount"]), txhash, "approved")
    notify_admins("\u2705 <b>إيداع تلقائي</b>\n\U0001F464 <code>%s</code>\n\U0001F4B0 %s\n\U0001F517 %s"
                  % (dep["user_id"], money(dep["amount"]), explorer_tx(txhash, net)))
    return True


BSC_RPC = {
    "testnet": "https://bsc-testnet-rpc.publicnode.com",
    "mainnet": "https://bsc-rpc.publicnode.com",
}
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"


def rpc_call(method, params, net=None):
    net = net or bsc_network()
    url = BSC_RPC.get(net, BSC_RPC["testnet"])
    payload = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=25) as resp:
        data = json.loads(resp.read().decode("utf-8", "replace"))
    if isinstance(data, dict) and data.get("error"):
        raise RuntimeError(str(data["error"])[:120])
    return data.get("result") if isinstance(data, dict) else None


def deposit_scan(last_head):
    """One pass over the deposit address: any USDT transfer in credits its pending request."""
    addr = (str(cfg("deposit_address") or "") or "").strip()
    if len(addr) < 20 or addr.lower() == "0x" + "0" * 40:
        return last_head
    net = deposit_net()
    contract = deposit_token()
    head = int(rpc_call("eth_blockNumber", [], net), 16)
    conf = 15 if net == "mainnet" else 5
    safe = head - conf
    start = max(0, (last_head or safe - 900) - 5)
    start = max(start, safe - 1200)
    pad = "0x" + "0" * 24 + addr.lower()[2:]
    logs = rpc_call("eth_getLogs", [{
        "fromBlock": hex(start), "toBlock": hex(safe),
        "address": contract, "topics": [TRANSFER_TOPIC, None, pad]}], net) or []
    for lg in logs:
        if not isinstance(lg, dict) or lg.get("removed"):
            continue
        txh = (lg.get("transactionHash") or "").strip()
        if not txh or one("SELECT id FROM deposits WHERE txid=?", (txh,)):
            continue
        try:
            val = int(lg.get("data") or "0x0", 16) / float(10 ** 18)
        except Exception:
            continue
        dep = one("SELECT * FROM deposits WHERE status='pending' AND txid='' AND ABS(amount - ?) < 0.000001 ORDER BY id LIMIT 1",
                  (round(val, 6),))
        if dep:
            if credit_deposit(dep, txh, net):
                try:
                    x("UPDATE deposits SET flag=? WHERE status='pending' AND ABS(amount - ?) < 0.000001",
                      ("نفس المبلغ مع الطلب #%s - راجع" % dep["id"], float(dep["amount"])))
                except Exception:
                    pass
    return safe


def deposit_watcher():
    time.sleep(6)
    last_head = 0
    while True:
        try:
            last_head = deposit_scan(last_head)
        except Exception as e:
            print("deposit_watcher:", e, flush=True)
        time.sleep(45)


def do_deposit(chat_id, uid, method, amount, txid=""):
    cur = x(
        "INSERT INTO deposits(user_id, amount, method, status, ts, txid) VALUES(?,?,?,'pending',?,?)",
        (uid, amount, method, time.time(), txid),
    )
    dep_id = cur.lastrowid
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    add_tx(uid, "deposit", 0, f"طلب تعبئة {money(amount)} — قيد المراجعة")
    send(
        chat_id,
        f"⏳ <b>طلب تعبئة {money(amount)}</b>\n\nالطريقة: {METHODS[method]['name']}\n"
        f"رقم الطلب: #{dep_id}\n\nالطلب اتبعت للمراجعة، وهيتم إضافته لرصيدك بعد الموافقة."
        + FOOT,
        tabbar("me"),
    )
    notify_admins(
        f"📥 <b>طلب تعبئة جديد</b>\n\n"
        f"👤 {u['first_name'] or ''} @{u['username'] or '—'}\n"
        f"🆔 <code>{uid}</code>\n💰 {money(amount)} · {METHODS[method]['name']}\n"
        f"رقم الطلب: #{dep_id}",
    )


VIP0_WITHDRAW_MSG = ("السحب غير متاح على VIP0. لازم تفتح مستوى VIP الأول، وبعدها تقدر تسحب أرباحك.")


def do_withdraw(chat_id, uid, amount, address=""):
    amount = round(float(amount), 2)
    u0 = one("SELECT * FROM users WHERE user_id=?", (uid,))
    if int((u0["vip"] if u0 else 0) or 0) <= 0:
        send(chat_id, VIP0_WITHDRAW_MSG + FOOT)
        return False
    wmin = float(cfg("withdraw_min") or 10)
    if amount < wmin - 0.000001:
        send(chat_id, f"الحد الأدنى للسحب {money(wmin)}" + FOOT)
        return False
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    if not debit_balance(uid, amount):
        u = one("SELECT * FROM users WHERE user_id=?", (uid,))
        send(chat_id, f"الرصيد غير كافي. المتاح: {money(u['balance'])}" + FOOT)
        return False
    try:
        cur = x(
            "INSERT INTO withdrawals(user_id, amount, status, ts, address) VALUES(?,?,'pending',?,?)",
            (uid, amount, time.time(), address),
        )
    except Exception:
        add_balance(uid, amount)
        raise
    wid = cur.lastrowid
    add_tx(uid, "withdraw", -amount, f"طلب سحب {money(amount)} — قيد المراجعة")
    send(
        chat_id,
        f"⏳ <b>طلب سحب {money(amount)}</b>\n\nرقم الطلب: #{wid}\n\nالطلب تحت المراجعة."
        + FOOT,
        tabbar("me"),
    )
    notify_admins(
        f"📤 <b>طلب سحب جديد</b>\n\n"
        f"👤 {u['first_name'] or ''} @{u['username'] or '—'}\n"
        f"🆔 <code>{uid}</code>\n💰 {money(amount)}\nرقم الطلب: #{wid}",
    )
    return True


def do_buy_vip(chat_id, uid, lvl):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    v = vip_info(lvl)
    cur = int(u["vip"] or 0)
    if int(lvl) == cur:
        send(chat_id, f"VIP{lvl} مفعّل عندك بالفعل." + FOOT)
        return False
    if int(lvl) < cur:
        send(chat_id, f"أنت على VIP{cur} بالفعل، ومستواك لا ينزل." + FOOT)
        return False
    cost = vip_cost(cur, lvl)
    if cost is None:
        send(chat_id, "مستوى غير معروف." + FOOT)
        return False
    if float(u["balance"]) < cost:
        send(
            chat_id,
            f"الرصيد غير كافي لفتح VIP{lvl}.\nالمطلوب: <b>{money(cost)}</b>\n"
            f"المتاح: {money(u['balance'])}" + FOOT,
            [[btn("💰 تعبئة رصيد", "t:dep")]] + tabbar("vip"),
        )
        return False
    add_balance(uid, -cost)
    x("UPDATE users SET vip=? WHERE user_id=?", (lvl, uid))
    reset_vip_quota(uid)
    x("INSERT INTO vip_log(user_id, vip, price, ts) VALUES(?,?,?,?)", (uid, lvl, cost, time.time()))
    add_tx(uid, "vip", -cost, f"فتح مستوى VIP{lvl}")
    send(
        chat_id,
        f"👑 <b>تم فتح VIP{lvl}</b>\n\n"
        f"مهام يومية: {v['tasks']}\nدخل يومي: <b>{money(v['daily'])}</b>\n"
        f"إجمالي الربح: {money(v['total'])} USDT\nالمدفوع: <b>{money(cost)}</b>" + FOOT,
        [[btn("📋 ابدأ المهام", "t:task")]] + tabbar("vip"),
    )
    return True


def do_task_complete(chat_id, uid, task_id):
    row = one("SELECT * FROM tasks WHERE id=? AND user_id=? AND status='progress'", (task_id, uid))
    if not row:
        send(chat_id, "المهمة دي مكتملة أو مش موجودة." + FOOT, tabbar("task"))
        return
    x("UPDATE tasks SET status='done' WHERE id=?", (task_id,))
    if (row["src"] or "vip") != "free":
        x("UPDATE users SET tasks_done = tasks_done + 1 WHERE user_id=?", (uid,))
    x("UPDATE users SET total_profit = total_profit + ? WHERE user_id=?", (row["income"], uid))
    add_balance(uid, row["income"])
    add_tx(uid, "task", row["income"], "عمولة إتمام مهمة")
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    send(
        chat_id,
        f"✅ <b>تمت المهمة</b>\n\nالدخل: <b>{money(row['income'])}</b>\n"
        f"رصيدك: <b>{money(u['balance'])}</b>" + FOOT,
        [[btn("📋 مهمة", "t:task")]] + tabbar("task"),
    )


def do_spin(chat_id, uid):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    if float(u["wheel_ts"] or 0) + 6 * 3600 > time.time():
        send(chat_id, "العجلة مش متاحة دلوقتي. استنى إعادة التعيين." + FOOT, tabbar("home"))
        return
    table = wheel_table()
    prizes = [p for p, w in table]
    weights = [w for p, w in table]
    prize = random.choices(prizes, weights=weights, k=1)[0]
    api("sendDice", chat_id=chat_id, emoji="🎰")
    time.sleep(4)
    x("UPDATE users SET wheel_ts=? WHERE user_id=?", (time.time(), uid))
    add_balance(uid, prize)
    add_tx(uid, "wheel", prize, "جائزة عجلة الحظ")
    send(
        chat_id,
        f"🎡 <b>مبروك!</b>\n\nكسبت <b>{money(prize)}</b>.\n"
        f"رصيدك: <b>{money(one('SELECT balance FROM users WHERE user_id=?', (uid,))['balance'])}</b>"
        + FOOT,
        [[btn("🎡 عجلة الحظ", "t:wheel")]] + tabbar("home"),
    )


# ---------------------------------------------------------------- router

states = {}


def handle_message(msg):
    chat_id = msg["chat"]["id"]
    frm = msg.get("from", {})
    uid = frm.get("id")
    if not uid:
        return
    text = (msg.get("text") or "").strip()
    u = get_user(uid, frm.get("username"), frm.get("first_name"))
    if u["blocked"] and not is_admin(uid):
        send(chat_id, "حسابك موقوف. تواصل مع الدعم.")
        return

    if text.startswith("/start"):
        _ALLOW_USER_SEND["on"] = True
        parts = text.split(maxsplit=1)
        if len(parts) > 1 and parts[1].startswith("ref_"):
            code = parts[1][4:]
            ref = one("SELECT user_id FROM users WHERE ref_code=?", (code,))
            if ref and ref["user_id"] != uid and not u["referred_by"] and uid not in ref_chain(ref["user_id"], 20):
                x("UPDATE users SET referred_by=? WHERE user_id=?", (ref["user_id"], uid))
                x("UPDATE users SET ref_count=(SELECT COUNT(*) FROM users WHERE referred_by=?) WHERE user_id=?", (ref["user_id"], ref["user_id"]))
        if not u["seen_announce"]:
            x("UPDATE users SET seen_announce=1 WHERE user_id=?", (uid,))
        start_view(uid)
        return

    if text.startswith("/admin"):
        if not is_admin(uid):
            if admin_ids():
                send(chat_id, "غير مسموح.")
                return
            set_setting("admins", str(uid))
            alog(uid, "تفعيل حساب المشرف", uid, 0, "أول حساب يفتح /admin")
        base = APP_URL.rstrip("/")
        if base.endswith("/app"):
            base = base[:-4]
        _ALLOW_USER_SEND["on"] = True
        send(chat_id, "🛠 لوحة الإدارة:\n" + base + "/admin")
        return

    st = states.get(chat_id)
    if st:
        action = st.get("action")
        if action == "wd":
            states.pop(chat_id, None)
            try:
                do_withdraw(chat_id, uid, float(text.replace(",", "")))
            except ValueError:
                send(chat_id, "اكتب المبلغ بالأرقام." + FOOT)
            return
        if action == "dep":
            states.pop(chat_id, None)
            try:
                amt = float(text.replace(",", ""))
            except ValueError:
                send(chat_id, "اكتب المبلغ بالأرقام." + FOOT)
                return
            send(chat_id, *view_dep_methods(amt))
            return

    send(chat_id, *view_home(uid))


def handle_cb(cb):
    api("answerCallbackQuery", callback_query_id=cb["id"])
    data = cb.get("data") or ""
    msg = cb.get("message") or {}
    chat_id = msg.get("chat", {}).get("id")
    mid = msg.get("message_id")
    frm = cb.get("from", {})
    uid = frm.get("id")
    uu = get_user(uid, frm.get("username"), frm.get("first_name"))
    if uu["blocked"] and not is_admin(uid):
        return

    def show(view):
        text, keyboard = view
        edit(chat_id, mid, text, keyboard)

    if data == "noop":
        return
    if data == "a:1":
        show(view_announce(1))
    elif data == "a:2":
        show(view_announce(2))
    elif data == "a:close":
        states.pop(chat_id, None)
        show(view_home(uid))
    elif data == "t:home":
        states.pop(chat_id, None)
        show(view_home(uid))
    elif data == "t:act":
        show(view_act(uid))
    elif data == "t:task":
        show(view_task(uid, "progress"))
    elif data == "tk:progress":
        show(view_task(uid, "progress"))
    elif data == "tk:done":
        show(view_task(uid, "done"))
    elif data == "t:team":
        show(view_team(uid))
    elif data == "t:vip":
        show(view_vip(uid))
    elif data == "t:me":
        show(view_me(uid))
    elif data == "t:company":
        show(view_company())
    elif data == "t:members":
        show(view_members(uid))
    elif data == "t:wheel":
        show(view_wheel(uid))
    elif data == "t:account":
        show(view_account(uid))
    elif data == "t:passwd":
        show(view_passwd())
    elif data == "t:dep":
        show(view_dep(uid))
    elif data == "t:wd":
        u = one("SELECT * FROM users WHERE user_id=?", (uid,))
        states[chat_id] = {"action": "wd"}
        send(
            chat_id,
            f"💸 ينسحب\n\nالرصيد المتاح: <b>{money(u['balance'])}</b>\n"
            "الحد الأدنى: $10\n\nاكتب المبلغ:"
            + FOOT,
            [[btn("⬅️ رجوع", "t:me")]],
        )
    elif data.startswith("t:tx:"):
        show(view_tx(uid, int(data.split(":")[2])))
    elif data.startswith("v:"):
        show(view_vip_detail(uid, int(data.split(":")[1])))
    elif data.startswith("vbuy:"):
        do_buy_vip(chat_id, uid, int(data.split(":")[1]))
    elif data.startswith("tkdone:"):
        do_task_complete(chat_id, uid, int(data.split(":")[1]))
    elif data == "spin":
        do_spin(chat_id, uid)
    elif data.startswith("d:"):
        val = data.split(":")[1]
        if val == "other":
            states[chat_id] = {"action": "dep"}
            send(chat_id, "اكتب مبلغ التعبئة:" + FOOT, [[btn("⬅️ رجوع", "t:dep")]])
        else:
            show(view_dep_methods(float(val)))
    elif data.startswith("dm:"):
        _, method, amount = data.split(":")
        show(view_dep_confirm(method, float(amount)))
    elif data.startswith("dok:"):
        _, method, amount = data.split(":")
        do_deposit(chat_id, uid, method, float(amount))
    elif data == "copy:link":
        me = api("getMe")
        uname = (me.get("result") or {}).get("username", "") if me.get("ok") else ""
        u = one("SELECT * FROM users WHERE user_id=?", (uid,))
        send(chat_id, f"<code>https://t.me/{uname}?start=ref_{u['ref_code']}</code>", [[btn("⬅️ رجوع", "t:team")]])
    else:
        show(view_home(uid))


def admin_apply_balance(chat_id, admin_id, target, op, amount, reason):
    u = one("SELECT * FROM users WHERE user_id=?", (target,))
    if not u:
        raise ValueError("المستخدم غير موجود.")
    if op == "add":
        add_balance(target, amount)
        act = "إضافة رصيد"
    elif op == "sub":
        add_balance(target, -amount)
        act = "خصم رصيد"
    else:
        x("UPDATE users SET balance=? WHERE user_id=?", (amount, target))
        act = "تعيين رصيد"
    alog(admin_id, act, target, amount, reason)
    try:
        bal = one("SELECT balance FROM users WHERE user_id=?", (target,))["balance"]
        notify_user(target, "تحديث من الإدارة على رصيدك: " + act + " " + money(amount) + " — رصيدك الآن " + money(bal),
                    "admin", float(amount), "", "")
    except Exception:
        traceback.print_exc()
    return True


def admin_decide(chat_id, admin_id, kind, item_id, approve):
    table = "deposits" if kind == "dep" else "withdrawals"
    r = one(f"SELECT * FROM {table} WHERE id=?", (item_id,))
    if not r or r["status"] != "pending":
        send(chat_id, "الطلب مش موجود أو اتحسم قبل كده.")
        return
    u = one("SELECT * FROM users WHERE user_id=?", (r["user_id"],))
    txh = ""
    if approve:
        if kind == "dep":
            cl = x("UPDATE deposits SET status='processing' WHERE id=? AND status='pending'", (item_id,))
            if getattr(cl, "rowcount", 1) != 1:
                return {"error": "الطلب قيد المعالجة أو اتحسم قبل كده."}
            add_balance(r["user_id"], r["amount"])
            x("UPDATE users SET recharge = recharge + ? WHERE user_id=?", (r["amount"], r["user_id"]))
            add_tx(r["user_id"], "deposit", r["amount"], f"تعبئة رصيد معتمدة #{item_id}")
            pay_referral(r["user_id"], r["amount"])
            notify_user(r["user_id"], "تم الإيداع بنجاح بقيمة " + money(r["amount"]), "dep", float(r["amount"]), r["txid"] or "", "approved")
            send(r["user_id"], f"✅ <b>تمت الموافقة على تعبئة {money(r['amount'])}</b>\nرصيدك: <b>{money(one('SELECT balance FROM users WHERE user_id=?', (r['user_id'],))['balance'])}</b>" + FOOT, tabbar("me"))
        else:
            # the amount was already held (debited) when the request was created
            cl = x("UPDATE withdrawals SET status='processing' WHERE id=? AND status='pending'", (item_id,))
            if getattr(cl, "rowcount", 1) != 1:
                return {"error": "الطلب قيد المعالجة أو اتحسم قبل كده."}
            # Payouts are manual end to end: approving marks the request paid out and the
            # admin sends the USDT from his own wallet. Nothing signs on the server.
            x("UPDATE users SET total_withdraw = total_withdraw + ? WHERE user_id=?", (r["amount"], r["user_id"]))
            if txh:
                try:
                    x("UPDATE withdrawals SET txid=? WHERE id=?", (txh, item_id))
                except Exception:
                    pass
            link = ""
            notify_user(r["user_id"], "تم السحب بنجاح بقيمة " + money(r["amount"]) + ((" | " + link) if link else ""), "wd", float(r["amount"]), txh or (r["address"] or ""), "approved")
            send(r["user_id"], f"✅ <b>تم تحويل {money(r['amount'])}</b>" + FOOT, tabbar("me"))
        x(f"UPDATE {table} SET status='approved', decided=? WHERE id=?", (time.time(), item_id))
        alog(admin_id, f"موافقة على {'تعبئة' if kind == 'dep' else 'سحب'} #{item_id}", r["user_id"], r["amount"], "")
        if kind == "wd":
            return {"msg": "تم الاعتماد. حوّل %s USDT إلى %s من محفظتك." % (money(r["amount"]), r["address"] or "")}
        return {"msg": "تم الاعتماد"}
    else:
        cl = x(f"UPDATE {table} SET status='rejected', decided=? WHERE id=? AND status='pending'", (time.time(), item_id))
        if getattr(cl, "rowcount", 1) != 1:
            return {"error": "الطلب قيد المعالجة أو اتحسم قبل كده."}
        if kind == "wd":
            add_balance(r["user_id"], r["amount"])
            add_tx(r["user_id"], "withdraw", r["amount"], f"إرجاع سحب مرفوض #{item_id}")
        alog(admin_id, f"رفض {'تعبئة' if kind == 'dep' else 'سحب'} #{item_id}", r["user_id"], r["amount"], "")
        notify_user(r["user_id"], "تم رفض طلب " + ("الإيداع" if kind == "dep" else "السحب") + " بقيمة " + money(r["amount"]),
                    kind, float(r["amount"]), (r["address"] if kind == "wd" else r["txid"]) or "", "rejected")
        send(r["user_id"], f"❌ <b>تم رفض الطلب #{item_id}</b> بقيمة {money(r['amount'])}." + FOOT, tabbar("me"))
        return {"msg": "تم الرفض"}


# ---------------------------------------------------------------- health / main


PAY_HTML = r"""<!doctype html>
<html lang="ar" dir="rtl">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<title>NILE INVEST</title>
<style>
*{box-sizing:border-box}
body{margin:0;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Arial,sans-serif;background:#f6f2e9;color:#26233c}
.hd{background:linear-gradient(160deg,#f7a35c 0%,#f7a35c 40%,#e2603f 100%);color:#fff;padding:22px 18px 26px;font-weight:800;font-size:19px;letter-spacing:.5px}
.wrap{padding:0 14px 26px;margin-top:-14px}
.card{background:#fff;border-radius:12px;padding:14px;box-shadow:0 4px 14px rgba(60,30,80,.14);margin-bottom:12px}
.row{display:flex;justify-content:space-between;gap:12px;padding:9px 0;border-bottom:1px solid #eee7da;font-size:13.5px}
.row:last-child{border:0}
.row b{text-align:left;word-break:break-all}
.muted{font-size:12.5px;color:#5c5674;line-height:1.65}
.btn{width:100%;background:#2b2740;color:#fff;border:0;border-radius:10px;padding:15px;font:inherit;font-weight:700;font-size:15px;margin-top:10px}
.btn.ghost{background:#efe9dd;color:#2b2740}
.btn:disabled{opacity:.6}
.ok{color:#12855c;font-weight:700}
.err{color:#b4442a;font-weight:700}
.mono{direction:ltr;display:inline-block;font-size:11px;word-break:break-all}
.chip{display:inline-block;background:#eaf6ef;color:#12855c;border-radius:8px;padding:3px 9px;font-size:11.5px;font-weight:700}
</style>
</head>
<body>
<div class="hd">NILE INVEST</div>
<div class="wrap">
  <div class="card">
    <div class="row"><span>المبلغ</span><b id="amt">-</b></div>
    <div class="row"><span>الشبكة</span><b id="net">-</b></div>
    <div class="row"><span>إلى</span><b id="to" class="mono">-</b></div>
  </div>
  <div class="card">
    <div class="muted" id="hint">جاري تجهيز التحويل…</div>
    <button class="btn" id="pay" style="display:none">تأكيد الدفع</button>
    <button class="btn ghost" id="cp">نسخ العنوان والمبلغ</button>
  </div>
</div>
<script>
var P = __CTX__;
(function(){
  var amt = document.getElementById('amt'), net = document.getElementById('net'),
      to = document.getElementById('to'), hint = document.getElementById('hint'),
      btn = document.getElementById('pay'), cp = document.getElementById('cp');
  amt.textContent = '$' + P.amount.toFixed(2);
  net.textContent = P.chain_name + ' (BEP-20)';
  to.textContent = P.addr;
  cp.onclick = function(){
    var txt = P.addr + ' ' + P.amount.toFixed(2);
    if (navigator.clipboard) navigator.clipboard.writeText(txt);
    hint.innerHTML = '<span class="ok">تم النسخ.</span> الصق العنوان والمبلغ في أي محفظة وأرسل USDT على شبكة BEP-20.';
  };
  var eth = window.ethereum || (window.trustwallet && window.trustwallet.ethereum) || null;
  if (!eth) {
    hint.innerHTML = 'انسخ العنوان والمبلغ وأرسل من أي محفظة على شبكة BEP-20. الرصيد يضاف تلقائيًا.';
    return;
  }
  var chainHex = '0x' + P.chain.toString(16);
  hint.textContent = 'التحويل جاهز على BNB Chain. اضغط تأكيد ووافق من المحفظة.';
  btn.style.display = 'block';
  btn.onclick = async function(){
    btn.disabled = true;
    hint.textContent = 'جاري فتح المحفظة…';
    try {
      try { await eth.request({method: 'wallet_switchEthereumChain', params: [{chainId: chainHex}]}); }
      catch (e) {
        var msg = String((e && (e.message || e.code)) || '');
        if ((e && e.code === 4902) || /unrecognized|not added|unknown|missing/i.test(msg)) {
          await eth.request({method: 'wallet_addEthereumChain', params: [{
            chainId: chainHex, chainName: P.chain_name,
            nativeCurrency: {name: 'BNB', symbol: 'BNB', decimals: 18},
            rpcUrls: [P.rpc], blockExplorerUrls: [P.explorer]
          }]});
        }
      }
      var cid = await eth.request({method: 'eth_chainId'});
      if (String(cid).toLowerCase() !== chainHex.toLowerCase()) {
        btn.disabled = false;
        hint.innerHTML = '<span class="err">محفظتك على شبكة تانية.</span><br><span class="muted">' +
          'غيّر الشبكة إلى ' + P.chain_name + ' ثم اضغط تأكيد تاني، أو انسخ العنوان والمبلغ وأرسل من أي محفظة.</span>';
        return;
      }
      var accs = await eth.request({method: 'eth_requestAccounts'});
      var from = accs && accs[0];
      var hash = await eth.request({method: 'eth_sendTransaction',
        params: [{from: from, to: P.token, data: P.data}]});
      hint.innerHTML = '<span class="ok">تم إرسال التحويل.</span><br><span class="mono">' + hash + '</span>' +
        '<br><span class="muted">ارجع للتطبيق، الرصيد يضاف تلقائيًا بعد التأكيد.</span>';
      btn.textContent = 'تم';
    } catch (e) {
      btn.disabled = false;
      hint.innerHTML = '<span class="err">لم يتم التحويل.</span><br><span class="muted">' +
        String((e && (e.message || e.code)) || e) + '</span>';
    }
  };
})();
</script>
</body>
</html>"""


def pay_page(qs, token=""):
    """Standalone page opened inside a wallet browser: sends the prepared transfer on tap."""
    try:
        dep_id = int((qs.get("d") or ["0"])[0])
    except Exception:
        dep_id = 0
    if token:
        row = one("SELECT id FROM deposits WHERE pay_token=?", (token,))
        dep_id = int(row["id"]) if row else 0
    net = deposit_net()
    chain = deposit_chain()
    token = deposit_token()
    addr = (str(cfg("deposit_address") or "") or "").strip()
    dep = one("SELECT * FROM deposits WHERE id=?", (dep_id,)) if dep_id else None
    amount = round(float(dep["amount"]), 2) if dep else 0.0
    units = int(round(amount * 10 ** 18))
    ctx = {
        "amount": amount,
        "addr": addr,
        "token": token,
        "chain": chain,
        "chain_name": "BNB Smart Chain" if chain == 56 else "BNB Smart Chain Testnet",
        "units": str(units),
        "data": "0xa9059cbb" + _pad32(addr) + _pad32(hex(units)[2:]),
        "dep": dep_id,
        "rpc": BSC_RPC.get(net, BSC_RPC["testnet"]),
        "explorer": "https://bscscan.com" if chain == 56 else "https://testnet.bscscan.com",
    }
    return PAY_HTML.replace("__CTX__", json.dumps(ctx))


# ---------------------------------------------------------------- mini app assets
def _load_web(z):
    import base64, zlib
    return json.loads(zlib.decompress(base64.b64decode(z)).decode("utf-8"))


WEB = _load_web(
    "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"
)

CTYPES = {'html': 'text/html; charset=utf-8', 'css': 'text/css; charset=utf-8',
          'js': 'application/javascript; charset=utf-8', 'svg': 'image/svg+xml'}


# ---------------------------------------------------------------- runtime config
DEFAULTS = {
    "brand": BRAND,
    "theme_a": "#f9b24d",
    "theme_b": "#ef8fbd",
    "deposit_address": "0x0000000000000000000000000000000000000000",
    "deposit_token": "0x55d398326f99059fF775485246999027B3197955",
    "deposit_chain": 56,
    "deposit_min": "10",
    "withdraw_min": "10",
    "ref_levels": "10,5,3,1,1",
    "announce2": "",
}


def cfg(k, default=None):
    raw = setting("cfg_" + k, "")
    if not raw:
        return DEFAULTS.get(k, default if default is not None else "")
    try:
        return json.loads(raw)
    except Exception:
        return raw


def set_cfg(k, v):
    set_setting("cfg_" + k, json.dumps(v, ensure_ascii=False))


def vip_table():
    v = cfg("vips")
    if isinstance(v, list) and len(v) == 10:
        return v
    return VIPS


def vip_info_cfg(lvl):
    for v in vip_table():
        if int(v.get("lvl", -1)) == int(lvl):
            return {"lvl": int(lvl), "price": float(v.get("price", 0)), "daily": float(v.get("daily", 0)),
                    "total": float(v.get("total", 0)), "tasks": int(v.get("tasks", 1))}
    return vip_info(lvl)


def wheel_table():
    v = cfg("wheel")
    if isinstance(v, list) and v:
        return [(float(p["prize"]), float(p["weight"])) for p in v]
    return [(1.0, 99.0), (2.0, 0.7), (3.0, 0.3)]


def notify_user(uid, text, kind="", amount=None, ref="", status=""):
    try:
        x("INSERT INTO notifs(user_id, text, ts, seen, kind, amount, ref, status) VALUES(?,?,?,0,?,?,?,?)",
          (uid, text, time.time(), kind, amount, ref, status))
    except Exception:
        traceback.print_exc()
    try:
        send(uid, "🔔 " + text)
    except Exception:
        pass


def unread_count(uid):
    try:
        return int(one("SELECT count(*) c FROM notifs WHERE user_id=? AND seen=0", (uid,))["c"])
    except Exception:
        return 0


# ---------------------------------------------------------------- admin dashboard auth
_FAILS = {}
_PBKDF_ROUNDS = 120000


def _hash_pw(pw, salt=None):
    salt = salt or os.urandom(16).hex()
    dk = hashlib.pbkdf2_hmac("sha256", pw.encode("utf-8"), bytes.fromhex(salt), _PBKDF_ROUNDS).hex()
    return "%s$%s" % (salt, dk)


def setup_token():
    """Random single-use setup token: only its hash is stored, with a short expiry."""
    if admin_pw_set():
        return ""
    raw = setting("admin_setup_hash", "")
    exp = float(setting("admin_setup_exp", "0") or 0)
    if raw and exp > time.time():
        return "__stored__"
    return ""


def setup_token_matches(tok):
    raw = setting("admin_setup_hash", "")
    exp = float(setting("admin_setup_exp", "0") or 0)
    if not raw or exp <= time.time() or admin_pw_set():
        return False
    return hmac.compare_digest(hashlib.sha256(tok.encode()).hexdigest(), raw)


def issue_setup_token():
    import secrets
    tok = secrets.token_urlsafe(18)
    set_setting("admin_setup_hash", hashlib.sha256(tok.encode()).hexdigest())
    set_setting("admin_setup_exp", str(time.time() + 3600))
    print("ADMIN SETUP TOKEN:", tok, flush=True)
    return tok


def admin_pw_set():
    return bool(os.environ.get("ADMIN_PW_HASH") or setting("admin_pass_hash", ""))


def admin_pw_ok(pw):
    stored = os.environ.get("ADMIN_PW_HASH") or setting("admin_pass_hash", "")
    if not stored or "$" not in stored:
        return False
    salt, want = stored.split("$", 1)
    try:
        got = hashlib.pbkdf2_hmac("sha256", pw.encode("utf-8"), bytes.fromhex(salt), _PBKDF_ROUNDS).hex()
    except Exception:
        return False
    return hmac.compare_digest(got, want)


def sess_key():
    k = setting("admin_sess_key", "")
    if not k:
        k = os.urandom(24).hex()
        set_setting("admin_sess_key", k)
    return k


def make_session(minutes=720):
    exp = int(time.time()) + minutes * 60
    sig = hmac.new(sess_key().encode(), ("a:%d" % exp).encode(), hashlib.sha256).hexdigest()[:32]
    return "%d.%s" % (exp, sig)


def session_ok(tok):
    if not tok or "." not in tok:
        return False
    exp, sig = tok.split(".", 1)
    try:
        if int(exp) < time.time():
            return False
    except Exception:
        return False
    want = hmac.new(sess_key().encode(), ("a:%s" % exp).encode(), hashlib.sha256).hexdigest()[:32]
    return hmac.compare_digest(want, sig)



APP_URL = os.environ.get("APP_URL", "https://nile-invest-bot.onrender.com/app")


_TOKC = {"v": None}


def bot_token_cached():
    if _TOKC["v"]:
        return _TOKC["v"]
    try:
        resolve_token()
        _TOKC["v"] = TOKEN or None
    except Exception:
        traceback.print_exc()
        _TOKC["v"] = None
    return _TOKC["v"]


def tg_user_from_init(init_data):
    if not init_data:
        return None
    try:
        return _tg_user_from_init(init_data)
    except Exception:
        traceback.print_exc()
        return None


def _tg_user_from_init(init_data):
    try:
        raw = [p.split("=", 1) for p in init_data.split("&") if "=" in p]
        data = {k: urllib.parse.unquote(v) for k, v in raw}
    except Exception:
        return None
    got = data.pop("hash", "")
    if not got:
        return None
    tok = bot_token_cached()
    if not tok:
        return None
    tok = tok.strip()
    check = "\n".join("%s=%s" % (k, data[k]) for k in sorted(data))
    secret = hmac.new(b"WebAppData", tok.encode(), hashlib.sha256).digest()
    want = hmac.new(secret, check.encode(), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(want, got):
        return None
    try:
        if abs(time.time() - int(data.get("auth_date") or 0)) > 172800:
            return None
    except Exception:
        return None
    try:
        u = json.loads(data.get("user") or "{}")
    except Exception:
        return None
    return u if u.get("id") else None


def _row_lang(u):
    try:
        return u["lang"] or ""
    except Exception:
        return ""


def ref_levels_stats(uid):
    rates = ref_rates()
    earned = {}
    for t in q("SELECT amount, note FROM txs WHERE user_id=? AND kind='ref'", (uid,)):
        m = re.search("مستوى (\\d+)", t["note"] or "")
        if m:
            earned[int(m.group(1))] = earned.get(int(m.group(1)), 0.0) + float(t["amount"] or 0)
    out = []
    seen = {int(uid)}
    frontier = [int(uid)]
    for lvl, pct in enumerate(rates, 1):
        members = []
        for f in frontier:
            for r in q("SELECT user_id, recharge FROM users WHERE referred_by=?", (f,)):
                if int(r["user_id"]) not in seen:
                    seen.add(int(r["user_id"]))
                    members.append(r)
        out.append({"lvl": lvl, "pct": pct, "count": len(members),
                    "recharge": round(sum(float(m["recharge"] or 0) for m in members), 2),
                    "earned": round(earned.get(lvl, 0.0), 2)})
        frontier = [int(m["user_id"]) for m in members]
    return out


def downline(uid, cap=2000):
    """Every user below uid in the referral tree, each once, with its depth."""
    out, seen, frontier = [], {int(uid)}, [int(uid)]
    lvl = 0
    while frontier and len(out) < cap:
        lvl += 1
        nxt = []
        for f in frontier:
            for r in q("SELECT * FROM users WHERE referred_by=?", (f,)):
                u2 = int(r["user_id"])
                if u2 in seen:
                    continue
                seen.add(u2)
                out.append((lvl, r))
                nxt.append(u2)
                if len(out) >= cap:
                    break
            if len(out) >= cap:
                break
        frontier = nxt
    return out


def web_payload(uid, frm=None):
    frm = frm or {}
    u = get_user(uid, frm.get("username"), frm.get("first_name"))
    total, done = task_counts(uid)
    day = today()
    prog = q("SELECT * FROM tasks WHERE user_id=? AND day=? AND status='progress' ORDER BY id", (uid, day))
    done_rows = q("SELECT * FROM tasks WHERE user_id=? AND day=? AND status='done' ORDER BY id DESC", (uid, day))
    team = q("SELECT * FROM users WHERE referred_by=?", (uid,))
    down = downline(uid)
    return {
        "user": {
            "id": uid,
            "name": u["first_name"] or "",
            "acc": u["account_no"] or str(uid),
            "vip": int(u["vip"] or 0),
            "balance": float(u["balance"] or 0),
            "recharge": float(u["recharge"] or 0),
            "total_withdraw": float(u["total_withdraw"] or 0),
            "total_profit": float(u["total_profit"] or 0),
            "ref_code": u["ref_code"] or "",
            "blocked": int(u["blocked"] or 0),
            "joined": dstr(u["joined"] or time.time()),
            "team_size": len(down),
            "levels": ref_levels_stats(uid),
            "team_recharge": sum(float(t["recharge"] or 0) for _, t in down),
            "team_withdraw": sum(float(t["total_withdraw"] or 0) for _, t in down),
            "first_recharge": sum(1 for _, t in down if float(t["recharge"] or 0) > 0),
            "first_withdraw": sum(1 for _, t in down if float(t["total_withdraw"] or 0) > 0),
            "team_new": sum(1 for _, t in down if float(t["joined"] or 0) > time.time() - 7 * 86400),
            "team": [{"name": mask(t["first_name"] or t["username"] or str(t["user_id"])),
                      "vip": int(t["vip"] or 0), "joined": dstr(t["joined"] or time.time()),
                      "recharge": float(t["recharge"] or 0), "lvl": lv}
                     for lv, t in sorted(down, key=lambda x: -(x[1]["joined"] or 0))[:20]],
        },
        "tasks": {
            "reset_in": max(0, int((datetime.now(TZ).replace(hour=23, minute=59, second=59, microsecond=0)
                                    + timedelta(seconds=1) - datetime.now(TZ)).total_seconds())),
            "left": max(0, total - done),
            "all": total,
            "today": [{"id": r["id"], "price": r["price"], "income": r["income"]} for r in prog],
            "done": [{"id": r["id"], "price": r["price"], "income": r["income"]} for r in done_rows],
        },
        "vips": vip_table(),
        "ticker": TICKER,
        "unread": unread_count(uid),
        "theme": {"a": cfg("theme_a"), "b": cfg("theme_b")},
        "brand": cfg("brand"),
        "announce2": cfg("announce2"),
        "deposit_address": cfg("deposit_address"),
        "deposit_min": float(cfg("deposit_min") or 10),
        "withdraw_min": float(cfg("withdraw_min") or 10),
        "wheel": [p for p, w in wheel_table()],
        "lang": _row_lang(u),
    }


def web_spin(uid):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    if float(u["wheel_ts"] or 0) + 86400 > time.time():
        raise ValueError("العجلة متاحة مرة كل 24 ساعة.")
    prizes = [0.55, 1.55, 5.5, 55.0, 555.0, 5500.0, 15500.0, 35500.0]
    weights = [30, 25, 20, 12, 7, 4, 1.5, 0.5]
    prize = random.choices(prizes, weights=weights, k=1)[0]
    x("UPDATE users SET wheel_ts=? WHERE user_id=?", (time.time(), uid))
    add_balance(uid, prize)
    add_tx(uid, "wheel", prize, "جائزة عجلة الحظ")
    return prize


def start_view(uid):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    name = u["username"] or u["first_name"] or ""
    first = u["first_name"] or name
    text = (
        "أهلا " + first + " (@" + name + ")! الاستعداد لمغامرة مثيرة!\n\n"
        "انضم إلينا وأكمل التحديات واربح مكافآت مجنونة وستعزز تجربة اللعب الخاصة بك بشكل كبير!\n"
        "أطلق العنان لقوة فريقك! قم بتشكيل فريق قوي واستمتع بمزيد من المرح!\n\n"
        "انقر على \"ابدأ الآن\" لفتح فصل جديد في عالم التشغيل !"
    )
    try:
        api("sendMessage", chat_id=uid, text="‎", reply_markup=json.dumps({"remove_keyboard": True}))
    except Exception:
        pass
    kb = {"inline_keyboard": [
        [{"text": "💰💰💰 Start Now 💰💰💰", "web_app": {"url": APP_URL}}],
        [{"text": "🔥🔥🔥 Invite Friends🔥🔥🔥", "web_app": {"url": APP_URL + "?screen=team"}}],
    ]}
    api("sendMessage", chat_id=uid, text=text, reply_markup=json.dumps(kb, ensure_ascii=False))


def keepalive_loop():
    url = os.environ.get("SELF_URL") or "https://nile-invest-bot.onrender.com/health"
    while True:
        time.sleep(600)
        try:
            urllib.request.urlopen(url, timeout=25).read()
            print("keepalive ping ok", flush=True)
        except Exception as exc:
            print("keepalive ping failed:", exc, flush=True)


def base_url():
    b = APP_URL.rstrip("/")
    if b.endswith("/app"):
        b = b[:-4]
    return b


def webhook_secret():
    v = setting("webhook_secret", "")
    if not v:
        import secrets
        v = secrets.token_urlsafe(24)
        set_setting("webhook_secret", v)
    return v


def webhook_path():
    return "/tg/" + webhook_secret()


def set_webhook():
    url = base_url() + webhook_path()
    try:
        r = api("setWebhook", url=url, allowed_updates=["message", "callback_query"],
                drop_pending_updates=False)
        print("webhook set:", r.get("ok"), (r.get("description") or ""), flush=True)
    except Exception:
        traceback.print_exc()


class Web(BaseHTTPRequestHandler):
    server_version = "nile/1.0"

    def _send(self, code, body, ctype, cache="no-store"):
        if isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", cache)
        self.end_headers()
        try:
            self.wfile.write(body)
        except Exception:
            pass

    def j(self, obj, code=200):
        self._send(code, json.dumps(obj, ensure_ascii=False), "application/json; charset=utf-8")

    def do_HEAD(self):
        self.send_response(200)
        self.end_headers()

    def do_GET(self):
        p = urllib.parse.urlparse(self.path).path
        if p in ("/admin", "/admin/"):
            return self._send(200, WEB.get("admin.html", "<h1>not configured</h1>"), CTYPES["html"])
        if p in ("/", "/app", "/index.html"):
            return self._send(200, WEB["index.html"], CTYPES["html"])
        if p.startswith("/static/"):
            name = p[len("/static/"):]
            if name in WEB:
                ext = name.rsplit(".", 1)[-1]
                return self._send(200, WEB[name], CTYPES.get(ext, "application/octet-stream"), "public, max-age=600")
            return self._send(404, "not found", "text/plain; charset=utf-8")
        if p == "/pay":
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            return self._send(200, pay_page(qs), CTYPES["html"])
        if p.startswith("/p/"):
            return self._send(200, pay_page({}, p[3:].strip("/")), CTYPES["html"])
        if p in ("/health", "/healthz"):
            return self._send(200, "nile-invest: ok\n", "text/plain; charset=utf-8")
        return self._send(404, "not found", "text/plain; charset=utf-8")

    def do_POST(self):
        p = urllib.parse.urlparse(self.path).path
        try:
            n = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(n) or b"{}")
        except Exception:
            return self.j({"error": "bad request"}, 400)
        if p.startswith("/tg/"):
            if p != webhook_path():
                return self.j({"error": "not found"}, 404)
            try:
                handle_update(body)
            except Exception:
                traceback.print_exc()
            return self.j({"ok": True})
        if not p.startswith("/api/"):
            return self.j({"error": "not found"}, 404)
        action = p[5:]
        if action == "admin/login":
            return self.admin_login(body)
        if action == "admin/setup":
            if admin_pw_set():
                return self.j({"error": "كلمة المرور متعينة بالفعل. غيّرها من داخل اللوحة."}, 400)
            if not setup_token_matches(str(body.get("token") or "")):
                return self.j({"error": "رمز الإعداد غير صحيح."}, 403)
            pw = str(body.get("password") or "")
            if len(pw) < 6:
                return self.j({"error": "كلمة المرور قصيرة (6 أحرف على الأقل)."}, 400)
            set_setting("admin_pass_hash", _hash_pw(pw))
            set_setting("admin_sess_key", os.urandom(24).hex())
            set_setting("admin_setup_hash", "")
            set_setting("admin_setup_exp", "0")
            return self.j({"ok": True})
        if action.startswith("adminx/"):
            tok = ""
            for part in (self.headers.get("Cookie") or "").split(";"):
                if part.strip().startswith("ni_admin="):
                    tok = part.strip()[9:]
            if not session_ok(tok):
                return self.j({"error": "unauthorized"}, 401)
            try:
                out = self.dispatch_admin(action[7:], body)
            except ValueError as exc:
                return self.j({"error": str(exc)}, 400)
            except Exception:
                traceback.print_exc()
                return self.j({"error": "خطأ في الخادم"}, 500)
            if out is None:
                return self.j({"error": "not found"}, 404)
            return self.j(out)
        try:
            tu = tg_user_from_init(body.get("initData") or "")
        except Exception:
            traceback.print_exc()
            tu = None
        if not tu and body.get("init"):
            cand = tg_user_from_init(body.get("init") or "")
            if cand and int(cand.get("id") or 0) == 900000001:
                tu = cand
        devtok = os.environ.get("DEV_TOKEN") or ""
        if not tu and devtok and body.get("dev") == devtok:
            tu = {"id": 900000001, "username": "demo", "first_name": "Demo"}
        if not tu:
            return self.j({"error": "unauthorized"}, 401)
        uid = int(tu["id"])
        try:
            out = self.dispatch(action, uid, tu, body)
        except ValueError as exc:
            return self.j({"error": str(exc)}, 400)
        except Exception as exc:
            traceback.print_exc()
            return self.j({"error": "حصل خطأ، جرّب تاني."}, 500)
        if out is None:
            return self.j({"error": "not found"}, 404)
        self.j(out)


    def admin_login(self, body):
        ip = self.client_address[0] if self.client_address else "?"
        now = time.time()
        rec = _FAILS.get(ip) or {"n": 0, "ts": now}
        if now - rec["ts"] > 900:
            rec = {"n": 0, "ts": now}
        if rec["n"] >= 8:
            return self.j({"error": "محاولات كثيرة. جرّب بعد شوية."}, 429)
        if not admin_pw_set():
            return self.j({"error": "لوحة الإدارة غير مفعّلة بعد."}, 503)
        pw = str(body.get("password") or "")
        if not pw or not admin_pw_ok(pw):
            rec["n"] += 1
            rec["ts"] = now
            _FAILS[ip] = rec
            return self.j({"error": "كلمة المرور غير صحيحة."}, 401)
        _FAILS.pop(ip, None)
        tok = make_session()
        self.send_response(200)
        payload = json.dumps({"ok": True}, ensure_ascii=False).encode("utf-8")
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Set-Cookie", "ni_admin=%s; Path=/; HttpOnly; SameSite=Lax; Max-Age=43200" % tok)
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            self.wfile.write(payload)
        except Exception:
            pass

    def dispatch_admin(self, action, body):
        if action == "logout":
            return {"ok": True}
        if action == "overview":
            users = one("SELECT count(*) c FROM users")["c"]
            bal = one("SELECT COALESCE(SUM(balance),0) s FROM users")["s"]
            dep = one("SELECT COALESCE(SUM(amount),0) s FROM deposits WHERE status='approved'")["s"]
            wd = one("SELECT COALESCE(SUM(amount),0) s FROM withdrawals WHERE status='approved'")["s"]
            pd = one("SELECT count(*) c FROM deposits WHERE status='pending'")["c"]
            pw = one("SELECT count(*) c FROM withdrawals WHERE status='pending'")["c"]
            return {"users": users, "balance": float(bal), "deposits": float(dep), "withdrawals": float(wd),
                    "pending_dep": pd, "pending_wd": pw}
        if action == "users":
            term = (body.get("q") or "").strip().lstrip("@")
            if term:
                if term.isdigit():
                    rows = q("SELECT * FROM users WHERE user_id=?", (int(term),))
                else:
                    rows = q("SELECT * FROM users WHERE username LIKE ? OR first_name LIKE ? ORDER BY joined DESC LIMIT 60",
                             ("%" + term + "%", "%" + term + "%"))
            else:
                rows = q("SELECT * FROM users ORDER BY joined DESC LIMIT 60")
            return {"users": [{"id": r["user_id"], "username": r["username"] or "", "name": r["first_name"] or "",
                               "vip": int(r["vip"] or 0), "balance": float(r["balance"] or 0),
                               "recharge": float(r["recharge"] or 0), "withdraw": float(r["total_withdraw"] or 0),
                               "blocked": int(r["blocked"] or 0), "joined": dstr(r["joined"] or time.time())}
                              for r in rows]}
        if action == "user":
            tid = int(body.get("id") or 0)
            r = one("SELECT * FROM users WHERE user_id=?", (tid,))
            if not r:
                raise ValueError("المستخدم غير موجود.")
            log = q("SELECT * FROM admin_log WHERE target_id=? ORDER BY id DESC LIMIT 20", (tid,))
            deps = q("SELECT * FROM deposits WHERE user_id=? ORDER BY id DESC LIMIT 10", (tid,))
            wds = q("SELECT * FROM withdrawals WHERE user_id=? ORDER BY id DESC LIMIT 10", (tid,))
            return {"user": {"id": r["user_id"], "username": r["username"] or "", "name": r["first_name"] or "",
                             "vip": int(r["vip"] or 0), "balance": float(r["balance"] or 0),
                             "recharge": float(r["recharge"] or 0), "withdraw": float(r["total_withdraw"] or 0),
                             "profit": float(r["total_profit"] or 0), "blocked": int(r["blocked"] or 0),
                             "joined": dstr(r["joined"] or time.time())},
                    "log": [{"action": l["action"], "amount": l["amount"], "ts": dstr(l["ts"])} for l in log],
                    "deposits": [{"id": d["id"], "amount": d["amount"], "status": d["status"], "ts": dstr(d["ts"])} for d in deps],
                    "withdrawals": [{"id": w["id"], "amount": w["amount"], "status": w["status"],
                                     "address": w["address"] or "", "ts": dstr(w["ts"])} for w in wds]}
        if action == "issue_setup":
            if os.environ.get("ADMIN_PW_HASH"):
                raise ValueError("كلمة المرور مثبتة من متغير بيئة، لا يمكن استبدالها من هنا.")
            set_setting("admin_pass_hash", "")
            set_setting("admin_sess_key", os.urandom(24).hex())
            tok = issue_setup_token()
            base = APP_URL.rstrip("/")
            if base.endswith("/app"):
                base = base[:-4]
            return {"ok": True, "url": base + "/admin?setup=" + tok, "expires_min": 60}
        if action == "balance":
            tid = int(body.get("id") or 0)
            op = body.get("op") or "add"
            amount = float(body.get("amount") or 0)
            reason = (body.get("reason") or "تعديل من لوحة الإدارة")[:200]
            if op not in ("add", "sub", "set"):
                raise ValueError("عملية غير معروفة.")
            admin_apply_balance(tid, tid, tid, op, amount, reason)
            return {"ok": True}
        if action == "vip":
            tid = int(body.get("id") or 0)
            lvl = int(body.get("lvl") or 0)
            x("UPDATE users SET vip=? WHERE user_id=?", (lvl, tid))
            reset_vip_quota(tid)
            alog(tid, "تغيير المستوى", tid, None, "VIP%d" % lvl)
            notify_user(tid, "تم تحديث مستواك إلى VIP%d من الإدارة." % lvl)
            return {"ok": True}
        if action == "block":
            tid = int(body.get("id") or 0)
            r = one("SELECT blocked FROM users WHERE user_id=?", (tid,))
            if not r:
                raise ValueError("المستخدم غير موجود.")
            new = 0 if int(r["blocked"] or 0) else 1
            x("UPDATE users SET blocked=? WHERE user_id=?", (new, tid))
            alog(tid, "حظر" if new else "فك الحظر", tid, None, "")
            return {"ok": True, "blocked": new}
        if action == "queue":
            kind = body.get("kind") or "dep"
            if kind == "dep":
                rows = q("SELECT d.*, u.first_name, u.username, u.account_no FROM deposits d LEFT JOIN users u ON u.user_id=d.user_id "
                         "WHERE d.status='pending' ORDER BY d.id")
            else:
                rows = q("SELECT w.*, u.first_name, u.username, u.account_no FROM withdrawals w LEFT JOIN users u ON u.user_id=w.user_id "
                         "WHERE w.status='pending' ORDER BY w.id")
            return {"items": [{"id": r["id"], "user_id": r["user_id"], "amount": float(r["amount"]),
                               "acc": r["account_no"] or str(r["user_id"]),
                               "flag": ((r["flag"] or "") if kind == "dep" else ""),
                               "method": (r["method"] if kind == "dep" else ""),
                               "txid": (r["txid"] or "") if kind == "dep" else "",
                               "address": ((r["address"] or "") if kind == "wd" else str(cfg("deposit_address") or "")),
                               "name": (r["first_name"] or "") + " @" + (r["username"] or "-"),
                               "ts": dstr(r["ts"])} for r in rows]}
        if action == "decide":
            kind = body.get("kind") or "dep"
            item = int(body.get("id") or 0)
            res = admin_decide(0, 0, kind, item, bool(body.get("approve")))
            if isinstance(res, dict) and res.get("error"):
                raise ValueError(res["error"])
            return {"ok": True, "msg": (res or {}).get("msg", "")}
        if action == "log":
            rows = q("SELECT * FROM admin_log ORDER BY id DESC LIMIT 100")
            return {"log": [{"ts": dstr(r["ts"]), "action": r["action"], "target": r["target_id"],
                             "amount": r["amount"]} for r in rows]}
        if action == "settings":
            if body.get("save"):
                data = body.get("data") or {}
                for k in ("brand", "theme_a", "theme_b", "deposit_address", "deposit_min", "withdraw_min",
                          "announce2", "ref_levels", "deposit_token", "deposit_chain"):
                    if k in data:
                        set_cfg(k, data[k])
                if isinstance(data.get("vips"), list):
                    set_cfg("vips", data["vips"])
                if isinstance(data.get("wheel"), list):
                    set_cfg("wheel", data["wheel"])
                alog(0, "تحديث الإعدادات", 0, None, "")
            return {"brand": cfg("brand"), "theme_a": cfg("theme_a"), "theme_b": cfg("theme_b"),
                    "deposit_address": cfg("deposit_address"), "deposit_min": cfg("deposit_min"),
                    "withdraw_min": cfg("withdraw_min"), "ref_levels": ",".join("%g" % p for p in ref_rates()),
                    "deposit_token": deposit_token(), "deposit_chain": deposit_chain(),
                    "announce2": cfg("announce2"), "vips": vip_table(),
                    "wheel": [{"prize": p, "weight": w} for p, w in wheel_table()]}
        if action == "notify":
            tid = int(body.get("id") or 0)
            text = (body.get("text") or "").strip()
            if not text:
                raise ValueError("اكتب نص الإشعار.")
            notify_user(tid, text[:300])
            return {"ok": True}
        if action == "setpass":
            pw = str(body.get("password") or "")
            if len(pw) < 6:
                raise ValueError("كلمة المرور قصيرة.")
            set_setting("admin_pass_hash", _hash_pw(pw))
            set_setting("admin_sess_key", os.urandom(24).hex())
            return {"ok": True}
        return None

    def dispatch(self, action, uid, tu, body):
        adm = is_admin(uid)
        if not adm and action != "me":
            ub = one("SELECT blocked FROM users WHERE user_id=?", (uid,))
            if ub and int(ub["blocked"] or 0):
                raise ValueError("حسابك موقوف. تواصل مع الدعم.")
        if action == "me":
            out = web_payload(uid, tu)
            out["is_admin"] = adm
            return out
        if action == "deposit":
            amount = float(body.get("amount") or 0)
            method = body.get("method") or "vodafone"
            dmin = float(cfg("deposit_min") or 10)
            if amount < dmin - 0.000001:
                raise ValueError("أقل مبلغ للتعبئة $" + ("%g" % dmin) + ".")
            if amount > 100000:
                raise ValueError("أقصى مبلغ $100000.")
            if method not in METHODS:
                method = list(METHODS.keys())[0]
            addr = (str(cfg("deposit_address") or "") or "").strip()
            if len(addr) < 20:
                raise ValueError("لم يتم ضبط عنوان المحفظة بعد.")
            exp = round(amount, 2)
            dup = one("SELECT id FROM deposits WHERE status='pending' AND ABS(amount - ?) < 0.000001 ORDER BY id LIMIT 1", (exp,))
            flag = ("نفس المبلغ مع الطلب #%s - راجع" % dup["id"]) if dup else ""
            tok = secrets.token_urlsafe(9).replace("-", "").replace("_", "")[:12]
            cur = x("INSERT INTO deposits(user_id, amount, method, status, ts, txid, flag, pay_token) "
                    "VALUES(?,?,?,'pending',?,?,?,?)",
                    (uid, exp, method, time.time(), "", flag, tok))
            dep_id = int(getattr(cur, "lastrowid", 0) or 0)
            add_tx(uid, "deposit", 0, "طلب تعبئة %s — قيد المراجعة" % money(exp))
            return {"ok": True, "address": addr, "amount": exp, "dep": dep_id, "token": tok,
                    "net": deposit_net(), "links": pay_links(exp, addr, dep_id, tok),
                    "msg": "افتح محفظتك وكمّل التحويل، والرصيد يضاف تلقائياً"}
        if action == "dep/status":
            did = int(body.get("id") or 0)
            r = (one("SELECT * FROM deposits WHERE id=? AND user_id=?", (did, uid)) if did else
                 one("SELECT * FROM deposits WHERE user_id=? ORDER BY id DESC LIMIT 1", (uid,)))
            if not r:
                return {"status": "none"}
            return {"id": r["id"], "amount": float(r["amount"]), "status": r["status"],
                    "txid": r["txid"] or ""}
        if action == "notifs":
            rows = q("SELECT * FROM notifs WHERE user_id=? ORDER BY id DESC LIMIT 50", (uid,))
            x("UPDATE notifs SET seen=1 WHERE user_id=?", (uid,))
            return {"items": [{"id": r["id"], "text": r["text"], "ts": dstr(r["ts"]), "kind": r["kind"] or "",
                               "amount": float(r["amount"] or 0), "ref": r["ref"] or "",
                               "status": r["status"] or ""} for r in rows]}
        if action == "setlang":
            lg = str(body.get("lang") or "ar")
            if lg not in ("ar", "en", "fr", "de", "es", "ru", "tr", "hi", "id", "pt"):
                raise ValueError("عملية غير معروفة.")
            x("UPDATE users SET lang=? WHERE user_id=?", (lg, uid))
            return {"ok": True}
        if action == "withdraw":
            amount = round(float(body.get("amount") or 0), 2)
            address = (body.get("address") or "").strip()
            u = one("SELECT * FROM users WHERE user_id=?", (uid,))
            if int((u["vip"] if u else 0) or 0) <= 0:
                raise ValueError(VIP0_WITHDRAW_MSG)
            if not re.fullmatch(r"0x[0-9a-fA-F]{40}", address):
                raise ValueError("اكتب عنوان USDT BEP-20 صحيح.")
            wmin = float(cfg("withdraw_min") or 10)
            if amount < wmin - 0.000001:
                raise ValueError("الحد الأدنى للسحب $" + str(wmin) + ".")
            if not do_withdraw(uid, uid, amount, address):
                u = one("SELECT * FROM users WHERE user_id=?", (uid,))
                if amount < wmin - 0.000001:
                    raise ValueError("الحد الأدنى للسحب $" + str(wmin) + ".")
                raise ValueError("الرصيد غير كافي. المتاح: " + money(u["balance"]))
            return {"ok": True, "msg": "تم إرسال طلب السحب للمراجعة."}
        if action == "vip":
            lvl = int(body.get("lvl") or 0)
            u = one("SELECT * FROM users WHERE user_id=?", (uid,))
            cur = int(u["vip"] or 0)
            if lvl == cur:
                raise ValueError("VIP%d مفعّل عندك بالفعل." % lvl)
            if lvl < cur:
                raise ValueError("أنت على VIP%d بالفعل، ومستواك لا ينزل." % cur)
            if lvl not in [int(row["lvl"]) for row in vip_table()]:
                raise ValueError("مستوى غير معروف.")
            cost = vip_cost(cur, lvl)
            if float(u["balance"]) < cost:
                raise ValueError("الرصيد غير كافٍ. المطلوب " + money(cost))
            do_buy_vip(uid, uid, lvl)
            return {"ok": True, "msg": "تم فتح VIP%d." % lvl, "cost": cost}
        if action == "task/complete":
            tid = int(body.get("id") or 0)
            row = one("SELECT * FROM tasks WHERE id=? AND user_id=? AND status='progress'", (tid, uid))
            if not row:
                raise ValueError("المهمة مكتملة أو غير موجودة.")
            do_task_complete(uid, uid, tid)
            return {"ok": True, "msg": "تمت المهمة. الدخل " + money(row["income"])}
        if action == "wheel":
            prize = web_spin(uid)
            return {"ok": True, "prize": prize, "msg": "مبروك! كسبت " + money(prize)}
        if action == "txs":
            rows = q("SELECT * FROM txs WHERE user_id=? ORDER BY id DESC LIMIT 40", (uid,))
            return {"items": [{"kind": r["kind"], "amount": float(r["amount"] or 0), "note": r["note"],
                               "ts": dstr(r["ts"])} for r in rows]}
        if action == "members":
            rows = q("SELECT * FROM users ORDER BY joined DESC LIMIT 60")
            return {"members": [{"name": mask(r["first_name"] or r["username"] or str(r["user_id"])),
                                 "vip": int(r["vip"] or 0), "joined": dstr(r["joined"] or time.time())} for r in rows]}
        if not action.startswith("admin/"):
            return None
        if not adm:
            raise ValueError("غير مسموح.")
        if action == "admin/summary":
            users = one("SELECT count(*) c FROM users")["c"]
            dep = one("SELECT COALESCE(SUM(amount),0) s FROM deposits WHERE status='approved'")["s"]
            wd = one("SELECT COALESCE(SUM(amount),0) s FROM withdrawals WHERE status='approved'")["s"]
            pd = one("SELECT count(*) c FROM deposits WHERE status='pending'")["c"]
            pw = one("SELECT count(*) c FROM withdrawals WHERE status='pending'")["c"]
            return {"users": users, "deposits": float(dep), "withdrawals": float(wd),
                    "pending_dep": pd, "pending_wd": pw}
        if action == "admin/users":
            term = (body.get("q") or "").strip().lstrip("@")
            if term:
                if term.isdigit():
                    rows = q("SELECT * FROM users WHERE user_id=?", (int(term),))
                else:
                    rows = q("SELECT * FROM users WHERE username LIKE ? OR first_name LIKE ? ORDER BY joined DESC LIMIT 30",
                             ("%" + term + "%", "%" + term + "%"))
            else:
                rows = q("SELECT * FROM users ORDER BY joined DESC LIMIT 30")
            return {"users": [{"id": r["user_id"], "name": (r["first_name"] or "") + " @" + (r["username"] or "-"),
                               "vip": int(r["vip"] or 0), "balance": float(r["balance"] or 0),
                               "recharge": float(r["recharge"] or 0),
                               "total_withdraw": float(r["total_withdraw"] or 0)} for r in rows]}
        if action == "admin/user":
            tid = int(body.get("id") or 0)
            r = one("SELECT * FROM users WHERE user_id=?", (tid,))
            if not r:
                raise ValueError("المستخدم غير موجود.")
            log = q("SELECT * FROM admin_log WHERE target_id=? ORDER BY id DESC LIMIT 12", (tid,))
            return {"user": {"id": r["user_id"], "name": (r["first_name"] or "") + " @" + (r["username"] or "-"),
                             "vip": int(r["vip"] or 0), "balance": float(r["balance"] or 0),
                             "recharge": float(r["recharge"] or 0),
                             "total_withdraw": float(r["total_withdraw"] or 0),
                             "blocked": int(r["blocked"] or 0)},
                    "log": [{"action": l["action"], "amount": l["amount"], "admin_id": l["admin_id"],
                             "ts": dstr(l["ts"])} for l in log]}
        if action == "admin/queue":
            kind = body.get("kind") or "dep"
            if kind == "dep":
                rows = q("SELECT d.*, u.first_name, u.username FROM deposits d LEFT JOIN users u ON u.user_id=d.user_id "
                         "WHERE d.status='pending' ORDER BY d.id")
            else:
                rows = q("SELECT w.*, u.first_name, u.username FROM withdrawals w LEFT JOIN users u ON u.user_id=w.user_id "
                         "WHERE w.status='pending' ORDER BY w.id")
            return {"items": [{"id": r["id"], "user_id": r["user_id"], "amount": float(r["amount"]),
                               "method": r["method"] if kind == "dep" else "",
                               "address": (r["address"] or "") if kind == "wd" else "",
                               "name": (r["first_name"] or "") + " @" + (r["username"] or "-"),
                               "ts": dstr(r["ts"])} for r in rows]}
        if action == "admin/balance":
            tid = int(body.get("id") or 0)
            op = body.get("op") or "add"
            amount = float(body.get("amount") or 0)
            reason = (body.get("reason") or "")[:200] or "تعديل إداري"
            if op not in ("add", "sub", "set"):
                raise ValueError("عملية غير معروفة.")
            if amount < 0:
                raise ValueError("مبلغ غير صحيح.")
            admin_apply_balance(uid, uid, tid, op, amount, reason)
            return {"ok": True, "msg": "تم تحديث الرصيد."}
        if action == "admin/vip":
            tid = int(body.get("id") or 0)
            lvl = int(body.get("lvl") or 0)
            if not (0 <= lvl <= 9):
                raise ValueError("مستوى غير صحيح.")
            x("UPDATE users SET vip=? WHERE user_id=?", (lvl, tid))
            alog(uid, "تغيير المستوى", tid, None, "VIP%d" % lvl)
            try:
                send(tid, "تم تحديث مستواك إلى VIP%d من الإدارة." % lvl)
            except Exception:
                pass
            return {"ok": True, "msg": "تم تغيير المستوى."}
        if action == "admin/block":
            tid = int(body.get("id") or 0)
            r = one("SELECT blocked FROM users WHERE user_id=?", (tid,))
            if not r:
                raise ValueError("المستخدم غير موجود.")
            new = 0 if int(r["blocked"] or 0) else 1
            x("UPDATE users SET blocked=? WHERE user_id=?", (new, tid))
            alog(uid, "حظر" if new else "فك الحظر", tid, None, "")
            return {"ok": True, "msg": "تم " + ("حظر" if new else "فك حظر") + " المستخدم."}
        if action == "admin/decide":
            kind = body.get("kind") or "dep"
            item = int(body.get("id") or 0)
            approve = bool(body.get("approve"))
            admin_decide(uid, uid, kind, item, approve)
            return {"ok": True, "msg": "تم " + ("اعتماد" if approve else "رفض") + " الطلب."}
        return None

    def log_message(self, *a):
        pass


def set_profile():
    try:
        api("setMyCommands", commands=[
            {"command": "start", "description": "ابدأ من هنا"},
            {"command": "admin", "description": "لوحة المشرف"},
        ])
        api("setMyDescription",
            description="منصة مهام تجارة إلكترونية — أكمل المهام اليومية واربح عمولتك.")
        try:
            api("setChatMenuButton", menu_button=json.dumps(
                {"type": "web_app", "text": "فتح التطبيق", "web_app": {"url": APP_URL}}))
        except Exception:
            traceback.print_exc()
        api("setMyShortDescription",
            short_description="منصة مهام تجارة إلكترونية — اربح عمولتك اليومية.")
    except Exception:
        traceback.print_exc()


def handle_update(u):
    try:
        if "message" in u:
            handle_message(u["message"])
        elif "callback_query" in u:
            handle_cb(u["callback_query"])
    finally:
        pass


def _token_candidates():
    raw = []
    env = (os.environ.get("BOT_TOKEN") or "").strip()
    if env:
        raw.append(env)
    for path in ("/etc/secrets/bottoken", "bottoken", "/opt/render/project/src/bottoken"):
        try:
            with open(path, "r", encoding="utf-8") as fh:
                val = fh.read().strip()
            if val:
                raw.append(val)
        except Exception:
            continue
    cands = []
    for val in raw:
        cands.append(val)
        m = re.search(r"(\d{5,12}:[A-Za-z0-9_-]{35})", val)
        if m and m.group(1) not in cands:
            cands.append(m.group(1))
    return cands


def _token_ok(tok):
    try:
        with urllib.request.urlopen(
            "https://api.telegram.org/bot%s/getMe" % tok, timeout=15
        ) as resp:
            return bool(json.loads(resp.read().decode("utf-8")).get("ok"))
    except Exception:
        return False


def resolve_token():
    global TOKEN
    for cand in _token_candidates():
        if _token_ok(cand):
            TOKEN = cand
            print("token accepted from candidate", flush=True)
            return True
    cands = _token_candidates()
    if cands:
        TOKEN = cands[0]
        print("no candidate verified, using first", flush=True)
    return False


OLD_DEMO_ANNOUNCE = ("تنبيه: هذه نسخة محاكاة بالكامل. كل الأرصدة والأرباح والمهام افتراضية، "
                     "ولا توجد أموال حقيقية ولا مدفوعات حقيقية.")


def drop_demo_announce():
    """Clear the old simulation notice if it is still the stored value."""
    try:
        cur = cfg("announce2")
        if isinstance(cur, str) and cur.strip() == OLD_DEMO_ANNOUNCE:
            set_cfg("announce2", "")
    except Exception:
        traceback.print_exc()


def main():
    init_db()
    drop_demo_announce()
    try:
        resolve_token()
        set_profile()
        if not admin_pw_set():
            if not setup_token():
                issue_setup_token()
    except Exception:
        traceback.print_exc()
    threading.Thread(target=keepalive_loop, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", PORT), Web).serve_forever()


def poll_loop():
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
    resolve_token()
    init_db()
    threading.Thread(target=set_profile, daemon=True).start()
    if os.environ.get("USE_POLLING") == "1":
        threading.Thread(target=poll_loop, daemon=True).start()
    else:
        threading.Thread(target=set_webhook, daemon=True).start()
    ensure_dep_index()
    threading.Thread(target=deposit_watcher, daemon=True).start()
    print("nile invest bot up", flush=True)
    main()
