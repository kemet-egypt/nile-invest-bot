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
                     "ALTER TABLE tasks ADD COLUMN src TEXT DEFAULT 'vip'"):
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


def pay_links(amount, address, dep_id=0):
    """Wallet handoff links: each one opens the wallet with the transfer already filled in."""
    net = deposit_net()
    chain = deposit_chain()
    token = deposit_token()
    amt = round(float(amount), 2)
    units = str(int(round(amt * 10 ** 18)))
    amt_s = ("%.8f" % amt).rstrip("0").rstrip(".")
    eip681 = "ethereum:%s@%d/transfer?address=%s&uint256=%s" % (token, chain, address, units)
    metamask = "https://link.metamask.io/send/%s@%d/transfer?address=%s&uint256=%s" % (
        token, chain, address, units)
    pay_url = "%s/pay?d=%d" % (base_url().rstrip("/"), int(dep_id or 0))
    if chain == 56:
        # Trust Wallet native send: opens its signing screen with asset, address and amount set.
        trust = ("https://link.trustwallet.com/send?asset=c20000714_t%s&address=%s&amount=%s"
                 % (token, address, amt_s))
    else:
        trust = "https://link.trustwallet.com/open_url?coin_id=%d&url=%s" % (
            20000714, urllib.parse.quote(pay_url, safe=""))
    return {"metamask": metamask, "trust": trust, "eip681": eip681, "pay": pay_url,
            "token": token, "chain": chain, "units": units}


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
.btn:disabled{opacity:.6}
.ok{color:#12855c;font-weight:700}
.err{color:#b4442a;font-weight:700}
.mono{direction:ltr;display:inline-block;font-size:11px;word-break:break-all}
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
  </div>
</div>
<script>
var P = __CTX__;
(function(){
  var amt = document.getElementById('amt'), net = document.getElementById('net'),
      to = document.getElementById('to'), hint = document.getElementById('hint'),
      btn = document.getElementById('pay');
  amt.textContent = '$' + P.amount.toFixed(2);
  net.textContent = P.chain_name;
  to.textContent = P.addr;
  var eth = window.ethereum || (window.trustwallet && window.trustwallet.ethereum) || null;
  if (!eth) {
    hint.innerHTML = 'افتح الصفحة دي من داخل المحفظة عشان التحويل يجهز لوحده. لو مفتوحتش، انسخ العنوان والمبلغ وحوّل يدويًا.';
    return;
  }
  hint.textContent = 'التحويل جاهز. اضغط تأكيد ووافق على العملية من المحفظة.';
  btn.style.display = 'block';
  btn.onclick = async function(){
    btn.disabled = true;
    hint.textContent = 'جاري فتح المحفظة…';
    try {
      var chainHex = '0x' + P.chain.toString(16);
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


def pay_page(qs):
    """Standalone page opened inside a wallet browser: sends the prepared transfer on tap."""
    try:
        dep_id = int((qs.get("d") or ["0"])[0])
    except Exception:
        dep_id = 0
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
            cur = x("INSERT INTO deposits(user_id, amount, method, status, ts, txid, flag) VALUES(?,?,?,'pending',?,?,?)",
                    (uid, exp, method, time.time(), "", flag))
            dep_id = int(getattr(cur, "lastrowid", 0) or 0)
            add_tx(uid, "deposit", 0, "طلب تعبئة %s — قيد المراجعة" % money(exp))
            return {"ok": True, "address": addr, "amount": exp, "dep": dep_id,
                    "net": deposit_net(), "links": pay_links(exp, addr, dep_id),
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
