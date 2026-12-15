#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
NILE INVEST - Telegram platform SIMULATION.

Mirrors the layout and flow of a task-based watch-commerce platform, as a
simulation: every balance, VIP level, task income, referral commission and
withdrawal is virtual. No real money moves and no payment is ever collected.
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

FOOT = "\n\n🔸 <i>محاكاة — الأرصدة والأرباح والتحويلات افتراضية بالكامل.</i>"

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
    "على منصة {brand}، ستنشئ طلبات منتجات افتراضية ثم تُكملها وتحصل على عمولتها."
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
        "منصة مهام تجارة إلكترونية: تُنشئ طلبات منتجات افتراضية وتُكملها وتحصل على عمولتها.\n\n"
        "🔸 <b>البيانات توضيحية</b> — هذه نسخة محاكاة تعليمية. لا توجد شركة مسجّلة، "
        "ولا تراخيص، ولا أموال حقيقية، ولا أرباح حقيقية.\n\n"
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
    lines.append("")
    lines.append("🔸 أسماء وأرقام توضيحية داخل المحاكاة.")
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
    text = "💰 تعبئة رصيد\n\nاختار المبلغ (محاكاة — مفيش دفع حقيقي):"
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
        "الحساب هنا مربوط بتليجرام، فمفيش كلمة مرور حقيقية تتغير.\n"
        "الشاشة موجودة بنفس شكل المنصة، والبيانات كلها افتراضية."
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


def hot_wallet_key():
    return (os.environ.get("HOT_WALLET_KEY") or "").strip()


def hot_wallet_address():
    k = hot_wallet_key()
    if not k:
        return ""
    try:
        from eth_account import Account
        return Account.from_key(k).address
    except Exception as e:
        print("hot wallet key invalid:", e, flush=True)
        return ""


PAYOUT_CHAIN = 56


def payout_token():
    """Payouts go out in real BNB Chain USDT, whatever the deposit settings say."""
    return BSC_USDT["mainnet"]


def payout_data(to, amount):
    amount_units = int(round(float(amount) * 10 ** 18))
    return "0xa9059cbb" + _pad32(to) + _pad32(hex(amount_units)[2:])


def token_balance(addr, token=None, net="mainnet"):
    token = token or payout_token()
    try:
        res = rpc_call("eth_call", [{"to": token, "data": "0x70a08231" + _pad32(addr)}, "latest"], net)
        return int(res or "0x0", 16) / float(10 ** 18)
    except Exception as e:
        print("token_balance:", e, flush=True)
        return 0.0


def send_usdt(to, amount):
    """Signs and broadcasts a real USDT transfer on BNB Chain from the payout wallet."""
    from eth_account import Account
    key = hot_wallet_key()
    if not key:
        raise RuntimeError("مفتاح محفظة الدفع غير مضبوط")
    acct = Account.from_key(key)
    bal = token_balance(acct.address)
    if bal + 1e-9 < float(amount):
        raise RuntimeError("رصيد محفظة الدفع غير كافٍ (%.2f USDT)" % bal)
    nonce = int(rpc_call("eth_getTransactionCount", [acct.address, "pending"], "mainnet"), 16)
    gas_price = int(rpc_call("eth_gasPrice", [], "mainnet"), 16)
    tx = {"nonce": nonce, "gasPrice": gas_price, "gas": 80000,
          "to": bytes.fromhex(payout_token()[2:]), "value": 0,
          "data": payout_data(to, amount), "chainId": PAYOUT_CHAIN}
    signed = acct.sign_transaction(tx)
    raw = getattr(signed, "raw_transaction", None) or signed.rawTransaction
    return rpc_call("eth_sendRawTransaction", ["0x" + raw.hex()], "mainnet")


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
        f"🎡 <b>مبروك!</b>\n\nكسبت <b>{money(prize)}</b> (محاكاة).\n"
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
            # One click here sends the money: the payout wallet signs and broadcasts the
            # USDT transfer, and the request only leaves "pending" once the node accepts it.
            if not hot_wallet_address():
                x("UPDATE withdrawals SET status='pending' WHERE id=? AND status='processing'", (item_id,))
                return {"error": "محفظة الدفع غير مضبوطة. أضف مفتاح محفظة الدفع في إعدادات السيرفر أولاً."}
            try:
                txh = send_usdt(r["address"], float(r["amount"]))
            except Exception as e:
                print("withdraw transfer failed:", e, flush=True)
                x("UPDATE withdrawals SET status='pending' WHERE id=? AND status='processing'", (item_id,))
                return {"error": "فشل التحويل: " + str(e)[:120] + " — الطلب لسه معلّق، مفيش فلوس اتحركت."}
            x("UPDATE users SET total_withdraw = total_withdraw + ? WHERE user_id=?", (r["amount"], r["user_id"]))
            if txh:
                try:
                    x("UPDATE withdrawals SET txid=? WHERE id=?", (txh, item_id))
                except Exception:
                    pass
            link = explorer_tx(txh, "mainnet") if txh else ""
            notify_user(r["user_id"], "تم السحب بنجاح بقيمة " + money(r["amount"]) + ((" | " + link) if link else ""), "wd", float(r["amount"]), txh or (r["address"] or ""), "approved")
            send(r["user_id"], f"✅ <b>تم تحويل {money(r['amount'])}</b>" + FOOT, tabbar("me"))
        x(f"UPDATE {table} SET status='approved', decided=? WHERE id=?", (time.time(), item_id))
        alog(admin_id, f"موافقة على {'تعبئة' if kind == 'dep' else 'سحب'} #{item_id}", r["user_id"], r["amount"], "")
        return {"msg": "تم الاعتماد" + (" — " + explorer_tx(txh, "mainnet") if txh else "")}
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
    "announce2": ("تنبيه: هذه نسخة محاكاة بالكامل. كل الأرصدة والأرباح والمهام افتراضية، "
                  "ولا توجد أموال حقيقية ولا مدفوعات حقيقية."),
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
            return self._send(200, "nile-invest simulation: ok\n", "text/plain; charset=utf-8")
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
            description="منصة مهام تجارة إلكترونية — نسخة محاكاة. كل الأرصدة والأرباح افتراضية ولا توجد أموال حقيقية.")
        try:
            api("setChatMenuButton", menu_button=json.dumps(
                {"type": "web_app", "text": "فتح التطبيق", "web_app": {"url": APP_URL}}))
        except Exception:
            traceback.print_exc()
        api("setMyShortDescription",
            short_description="منصة مهام — محاكاة فقط، بدون أموال حقيقية.")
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


def main():
    init_db()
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
    print("nile invest simulation bot up", flush=True)
    main()
