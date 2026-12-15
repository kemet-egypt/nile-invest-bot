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
