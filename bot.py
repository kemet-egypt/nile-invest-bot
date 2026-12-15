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
    prize, idx, _prizes = wheel_draw()
    api("sendDice", chat_id=chat_id, emoji="🎰")
    time.sleep(4)
    x("UPDATE users SET wheel_ts=? WHERE user_id=?", (time.time(), uid))
    prize = credit_wheel(uid, prize)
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
    "e3/wed7WQG"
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


WHEEL_CAP = 5.0
WHEEL_DEFAULT = [(0.10, 40.0), (0.25, 30.0), (0.50, 15.0), (1.00, 10.0), (2.00, 4.0), (5.00, 1.0)]


def wheel_table():
    """Prize table, clamped to the cap so no edit can lift a prize above it."""
    v = cfg("wheel")
    rows = []
    if isinstance(v, list) and v:
        for p in v:
            try:
                prize = float(p["prize"])
                weight = float(p["weight"])
            except Exception:
                continue
            if prize <= 0 or weight <= 0:
                continue
            rows.append((min(prize, WHEEL_CAP), weight))
    if not rows:
        rows = list(WHEEL_DEFAULT)
    return rows


def wheel_draw():
    """Pick a segment. Returns (prize, index, prizes) so the wheel can stop on it."""
    table = wheel_table()
    prizes = [p for p, w in table]
    weights = [w for p, w in table]
    idx = random.choices(range(len(prizes)), weights=weights, k=1)[0]
    prize = round(min(float(prizes[idx]), WHEEL_CAP), 2)
    return prize, idx, [round(p, 2) for p in prizes]


def credit_wheel(uid, prize):
    """The single place a wheel prize is paid: nothing above the cap leaves here."""
    prize = round(min(float(prize), WHEEL_CAP), 2)
    add_balance(uid, prize)
    add_tx(uid, "wheel", prize, "جائزة عجلة الحظ")
    return prize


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
    prize, idx, prizes = wheel_draw()
    x("UPDATE users SET wheel_ts=? WHERE user_id=?", (time.time(), uid))
    prize = credit_wheel(uid, prize)
    return {"prize": prize, "index": idx, "prizes": prizes}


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
            out = web_spin(uid)
            return {"ok": True, "prize": out["prize"], "index": out["index"],
                    "prizes": out["prizes"], "msg": "مبروك! كسبت " + money(out["prize"])}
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


def fix_wheel_payouts():
    """One-time: reverse every wheel payout above the cap and leave a trace of it."""
    if setting("wheel_cap_fix", ""):
        return
    rows = q("SELECT * FROM txs WHERE kind='wheel' AND amount > ? ORDER BY id", (WHEEL_CAP,))
    total = 0.0
    done = []
    for r in rows:
        amt = float(r["amount"] or 0)
        if amt <= WHEEL_CAP:
            continue
        u = one("SELECT balance, total_profit FROM users WHERE user_id=?", (r["user_id"],))
        bal = float((u["balance"] if u else 0) or 0)
        tp = float((u["total_profit"] if u else 0) or 0)
        take = min(amt, max(0.0, bal))
        if take > 0:
            add_balance(r["user_id"], -take)
        x("UPDATE users SET total_profit=? WHERE user_id=?", (max(0.0, tp - amt), r["user_id"]))
        add_tx(r["user_id"], "wheel", -take, "عكس جائزة عجلة غير صحيحة #%s" % r["id"])
        notify_user(r["user_id"], "تم تصحيح جائزة عجلة الحظ غير صحيحة بقيمة " + money(amt),
                    "wheel", -take, "", "rejected")
        total += take
        done.append({"user": r["user_id"], "tx": r["id"], "amount": amt, "taken": round(take, 2)})
        print("WHEEL_REVERSAL user=%s tx=%s amount=%.2f taken=%.2f" % (r["user_id"], r["id"], amt, take), flush=True)
    set_setting("wheel_cap_fix", json.dumps({"at": time.time(), "total": round(total, 2), "items": done}))
    print("WHEEL_REVERSAL_TOTAL %.2f over %d rows" % (total, len(done)), flush=True)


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
        fix_wheel_payouts()
    except Exception:
        traceback.print_exc()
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
