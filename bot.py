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
    """A tier grants its full task count as fresh tasks, so a new tier starts a clean quota."""
    x("UPDATE users SET tasks_done=0 WHERE user_id=?", (uid,))
    x("DELETE FROM tasks WHERE user_id=? AND day=? AND src='vip' AND status='progress'", (uid, today()))


def task_counts(uid):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    day = today()
    if u["task_date"] != day:
        x("UPDATE users SET task_date=?, tasks_done=0 WHERE user_id=?", (day, uid))
        x("DELETE FROM tasks WHERE user_id=? AND day<>?", (uid, day))
        u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    free_n, free_income = free_allowance()
    v = vip_info(u["vip"])
    vip_total = int(v["tasks"] or 0) if int(u["vip"] or 0) > 0 else 0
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


def send_usdt(to, amount):
    from eth_account import Account
    key = hot_wallet_key()
    if not key:
        raise RuntimeError("no hot wallet key")
    acct = Account.from_key(key)
    net = bsc_network()
    if net != "testnet" and os.environ.get("ALLOW_MAINNET") != "1":
        raise RuntimeError("mainnet disabled")
    contract = BSC_USDT.get(net, BSC_USDT["testnet"])
    chain = 56 if net == "mainnet" else 97
    nonce = int(rpc_call("eth_getTransactionCount", [acct.address, "pending"]), 16)
    gas_price = int(rpc_call("eth_gasPrice", []), 16)
    amount_units = int(round(float(amount) * 10 ** 18))
    data = ("0xa9059cbb" + to.lower().replace("0x", "").rjust(64, "0")
            + hex(amount_units)[2:].rjust(64, "0"))
    tx = {"nonce": nonce, "gasPrice": gas_price, "gas": 80000,
          "to": bytes.fromhex(contract[2:]), "value": 0, "data": data, "chainId": chain}
    signed = acct.sign_transaction(tx)
    raw = getattr(signed, "raw_transaction", None) or signed.rawTransaction
    return rpc_call("eth_sendRawTransaction", ["0x" + raw.hex()])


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
    "mainnet": "https://bsc-dataseed.binance.org",
}
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"


def rpc_call(method, params):
    net = bsc_network()
    url = BSC_RPC.get(net, BSC_RPC["testnet"])
    payload = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=25) as resp:
        data = json.loads(resp.read().decode("utf-8", "replace"))
    if isinstance(data, dict) and data.get("error"):
        raise RuntimeError(str(data["error"])[:120])
    return data.get("result") if isinstance(data, dict) else None


def deposit_watcher():
    time.sleep(6)
    last_head = 0
    while True:
        try:
            addr = (str(cfg("deposit_address") or "") or "").strip()
            if len(addr) >= 20 and addr.lower() != "0x" + "0" * 40:
                net = bsc_network()
                contract = BSC_USDT.get(net, BSC_USDT["testnet"])
                head = int(rpc_call("eth_blockNumber", []), 16)
                conf = 15 if net == "mainnet" else 5
                safe = head - conf
                start = max(0, (last_head or safe - 900) - 5)
                pad = "0x" + "0" * 24 + addr.lower()[2:]
                logs = rpc_call("eth_getLogs", [{
                    "fromBlock": hex(start), "toBlock": hex(safe),
                    "address": contract, "topics": [TRANSFER_TOPIC, None, pad]}]) or []
                last_head = safe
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


def do_withdraw(chat_id, uid, amount, address=""):
    amount = round(float(amount), 2)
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
            if hot_wallet_address():
                try:
                    txh = send_usdt(r["address"], float(r["amount"]))
                except Exception as e:
                    print("withdraw transfer failed:", e, flush=True)
                    x("UPDATE withdrawals SET status='pending' WHERE id=? AND status='processing'", (item_id,))
                    return {"error": "فشل التحويل على الشبكة: " + str(e)[:120] + " — الطلب لسه معلّق، تقدر تحوّل يدويًا."}
            x("UPDATE users SET total_withdraw = total_withdraw + ? WHERE user_id=?", (r["amount"], r["user_id"]))
            if txh:
                try:
                    x("UPDATE withdrawals SET txid=? WHERE id=?", (txh, item_id))
                except Exception:
                    pass
            link = explorer_tx(txh) if txh else ""
            notify_user(r["user_id"], "تم السحب بنجاح بقيمة " + money(r["amount"]) + ((" | " + link) if link else ""), "wd", float(r["amount"]), txh or (r["address"] or ""), "approved")
            send(r["user_id"], f"✅ <b>تم تحويل {money(r['amount'])}</b>" + FOOT, tabbar("me"))
        x(f"UPDATE {table} SET status='approved', decided=? WHERE id=?", (time.time(), item_id))
        alog(admin_id, f"موافقة على {'تعبئة' if kind == 'dep' else 'سحب'} #{item_id}", r["user_id"], r["amount"], "")
        return {"msg": "تم الاعتماد" + (" — " + explorer_tx(txh) if txh else "")}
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
                for k in ("brand", "theme_a", "theme_b", "deposit_address", "deposit_min", "withdraw_min", "announce2", "ref_levels"):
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
            if amount < 1:
                raise ValueError("أقل مبلغ للتعبئة $1.")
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
            x("INSERT INTO deposits(user_id, amount, method, status, ts, txid, flag) VALUES(?,?,?,'pending',?,?,?)",
              (uid, exp, method, time.time(), "", flag))
            add_tx(uid, "deposit", 0, "طلب تعبئة %s — قيد المراجعة" % money(exp))
            return {"ok": True, "address": addr,
                    "msg": "تم إرسال الطلب، انتظر من دقيقة إلى 3 دقائق وسيضاف الرصيد تلقائياً"}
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
            if not re.fullmatch(r"0x[0-9a-fA-F]{40}", address):
                raise ValueError("اكتب عنوان USDT BEP-20 صحيح.")
            u = one("SELECT * FROM users WHERE user_id=?", (uid,))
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
