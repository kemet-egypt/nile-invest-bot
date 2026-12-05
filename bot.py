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
    for v in VIPS[:6]:
        lock = "🔓" if v["lvl"] <= u["vip"] else "🔒"
        rows.append([btn(f"{lock} VIP{v['lvl']} — فتح المبلغ {money(v['price'])}", f"v:{v['lvl']}")])
    rows.append([btn("عرض كل المستويات ➡️", "t:vip")])
    rows += tabbar("home")
    return text + FOOT, rows


def view_vip(uid):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    lines = ["سجل الترقية", "━━━━━━━━━━━━━━━", ""]
    rows = []
    for v in VIPS:
        state = "نشط ✅" if u["vip"] >= v["lvl"] else "مقفول 🔒"
        lines.append(
            f"<b>VIP{v['lvl']}</b> — {state}\n"
            f"مهام يومية: {v['tasks']} · دخل يومي: {v['daily']:.2f}\n"
            f"إجمالي الربح: {v['total']:.2f} USDT\n"
            f"فتح: {v['price']:.2f} USDT\n"
        )
        if u["vip"] < v["lvl"]:
            rows.append([btn(f"افتح الآن {money(v['price'])} — VIP{v['lvl']}", f"v:{v['lvl']}")])
    rows += tabbar("vip")
    return "\n".join(lines) + FOOT, rows


def view_vip_detail(uid, lvl):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    v = vip_info(lvl)
    if u["vip"] >= v["lvl"]:
        state = "مفعّل ✅"
    elif lvl == u["vip"] + 1:
        state = "متاح للفتح"
    else:
        state = f"مقفول — افتح VIP{lvl - 1} الأول"
    text = (
        f"<b>VIP{lvl}</b>\n━━━━━━━━━━━━━━━\n"
        f"فتح المبلغ: <b>{money(v['price'])}</b>\n"
        f"مهام يومية: {v['tasks']}\n"
        f"دخل يومي: <b>{money(v['daily'])}</b>\n"
        f"إجمالي الربح: {money(v['total'])} USDT\n"
        f"صلاحية: 100 يوم\n\n"
        f"الحالة: {state}\n"
        f"رصيدك: <b>{money(u['balance'])}</b>"
    )
    rows = []
    if u["vip"] < v["lvl"]:
        rows.append([btn(f"افتح الآن {money(v['price'])}", f"vbuy:{lvl}")])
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
    if u["vip"] >= lvl:
        send(chat_id, f"VIP{lvl} مفعّل عندك بالفعل." + FOOT)
        return
    if lvl != u["vip"] + 1:
        send(chat_id, f"لازم تفتح VIP{u['vip'] + 1} الأول." + FOOT)
        return
    if float(u["balance"]) < v["price"]:
        send(
            chat_id,
            f"الرصيد غير كافي لفتح VIP{lvl}.\nالمطلوب: <b>{money(v['price'])}</b>\n"
            f"المتاح: {money(u['balance'])}" + FOOT,
            [[btn("💰 تعبئة رصيد", "t:dep")]] + tabbar("vip"),
        )
        return
    add_balance(uid, -v["price"])
    x("UPDATE users SET vip=? WHERE user_id=?", (lvl, uid))
    reset_vip_quota(uid)
    x("INSERT INTO vip_log(user_id, vip, price, ts) VALUES(?,?,?,?)", (uid, lvl, v["price"], time.time()))
    add_tx(uid, "vip", -v["price"], f"فتح مستوى VIP{lvl}")
    send(
        chat_id,
        f"👑 <b>تم فتح VIP{lvl}</b>\n\n"
        f"مهام يومية: {v['tasks']}\nدخل يومي: <b>{money(v['daily'])}</b>\n"
        f"إجمالي الربح: {money(v['total'])} USDT" + FOOT,
        [[btn("📋 ابدأ المهام", "t:task")]] + tabbar("vip"),
    )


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
    "eNrsvXuTFNeVL/pVtuU5p5vj7pIA2ZYa2XOQQI+xJBMC2VdjOxzZVdndqa7KLGVmddNwFCHQA4xs63jGsid8dS3LaomHBTQIEEgI"
    "RUzL/zf/wX/E+QT3I9z12M/MnVlZ1TQW59yJMeqq2u+99nrt9Vv78ANBpxfFrYW8131gRjzw2Lc6STtf6YcCv/nhz+PH8L+iG8Tz"
    "P/j5A0H68wdEJ0rhzzTv/vwB+j0MOvjfXpgHor0QpFmYw++DfG76ES5Bv8RBL4Svl6JwuZ+kObTTTuI8jLHsctTJF37QCZeidjhN"
    "H6aiOMqjoDudtYNu+IPtU6re9FyU/6CdLIUpt51HeTf84fPPPLtXPPP8T/buPyD+12u/F7ffuH381tlbp8Wtk7ffuPXRrfO3Tt66"
    "cOv0Yw9ycaiX5Sv0x387PJscnM6iQ1E8PzObpJ0wnYZvXv15PJt0Vg73gnQ+imce2jUHg52eC3pRd2VmOuj3u+F0tpLlYW/q5w/s"
    "f1LsToPZqP3zB/BTOJ+E4sVn4MOBYCHpBVNZEGfTWZhGc7tmg/bifJoM4s7Mt7fv2L59e7CrnXSTdObbYTt8dO67u2Bxw3YeJfEM"
    "LDCMorWcBn0YxkFel5lHH3qof3CXGpYIBnmyqx90Ojj87Q/3Dwr653tQCCrj1oTp4U6U9bvBysxcNzy4K+hG8/F0BCPPZtqw/GG6"
    "6+VBlkdzK9NyQ2ayfgD7MBvmy2EYm9ahTfGQ2P49q2kxe5gWBtYvnNn+fRhZN8yhyWlsAiu1vmuXbuXBvF1hO1SwV2RHsOO7D39/"
    "F2/DDPwqsqQbdcS3Hw52zn0/kD9Mp0EnGmQzO3Al1Oi+i1PHL+Ryth9t7wi/hwvYDtLOYWfd29uDHYGnlx3tHY88/FChF1xPZ4Xl"
    "4gOV5HnSm9m+g2e4w57Yd+09esgZ2NzO9twjIdPTchjNL+Qz33/oIRzofBp19F7hh134zzTsFHyTh7A93UEvzmbSsB8G+eSOqe1z"
    "6bZd80GftgZbWOxHzkx37Ng+t3NncUI77Anhhzw8mE8TXUiKkG2JrBd0u3pIs92kvbjL3j7cXTWv4OFH59oPqZqzlbV2GPqdzpP+"
    "zMM09CjuD/KpLOwC8U/heII0DA4zyW9/6KH/4h6c727fuX3Os4E7d+4IHy6eqMLsHyrOHoc2EwGJplG+y7uHaqsfpaHODuBD7Kzz"
    "ztkdc9+b1Ts8p8f20LDe6Th5hmAowx7Sw9YAWv3U3ezt3weq3mF+Xw5Sd5SzO3d+/+E5U2B+Icnyw6XzR3uYJssu20Aye6TvYx+y"
    "+A//22EsOLMdP3ejLBetKC+3QSvg4UE2l/Etmoes3c15RK6jXKqdfCLUQEQrltS0E4/wAi8v/U2jxlNKn9yuv1ugPLnRziGFv4Bb"
    "OpOxt/ARdwt3FMcVyWXb1Y3icFoObHvr4e8WitUcqe07JZt1yvPhLZ3O2aAzH3rooo65IqEW1nc7d5gHs1l5k7/n5ZK00tMoz2bw"
    "H1VdyAOl94Fkmme/3d3Vg3tUCr1Ce63CGdXHo7UQdUI95jiJw29FPVQtgjjHn3uDPOy461bYwMJWoZSBjruhw694NaGZbtDPwhn1"
    "h9OU3DZQd/LOYTUfkKLCokS1gCUxZXHtFEdCDfnGLQnxeyxl8iSAU99Psoi0jLnoYNgBqT2XM7Fzb7T7eQp6y1yS9mboL5RB/9fk"
    "NJTatqu8sDbz02d5u2JwngNd2M1D01HcAQJ49NFd9tbAiB97UOlqjz2odE3UzfC/nWhJtLtBlqESCTRFOqEQj7G+QX/Dp9mSflhU"
    "C2dVUdBbYt0iaCugpkYdbHwhgbZdtfLMrbO3X7/9JowPKnG/D+qO6SMOj6p3EzgLqPLKllEnkWPF0e74ITT26a1Pbp+4/Qa3ff7W"
    "udvHb78BDe5Qpey5Eo1Ce7Qy+Nk9bLC+zmjPwTwv4x+n3ImL20duH731WUvc+pB6fEPAhN64/aacIfxxAZq4IKd7+wSWuwYlz8OH"
    "Y7dOth57EAalxkcinKfbX4axoRGBf8OIlxOcriBOuZB0YYXgB29XUAqPfzsBnSfMsX57kKbAVadNO3pb6ZzrNQF5qHark6gFVwtk"
    "TibUN6vLTdStsNm+ME2tBpWOseP7Dz8ya+szj9DaOyujyQAso0EfrAuLEpAZlTcSG9puMQH6XOIA8pzxrzuoX+5xJGp5RBHLm+L2"
    "CdjYNwUQyDUikfNV9HAKCwDZXAOK/d3tt5AYmEj+evsthypcusgG06ORhunxk1vnYXTn4bvJ7yEZnoUfjuAA3rj9K+76w9tHb7+x"
    "zV6DagKBgcwnleRxhuZ14vZb/ukXyUZPV/3lnn0wFkv77aM4lF2e0XeCPJhGIxltXrSCrcaSGHfurVtX6TDDnpzEwRbG52lqAMYo"
    "9iVn9SnM+Bys75s45+G1XxmEg1DWvvUZ/A+4yq0zw+sB9edArqpjQ2XNqscJGqlY+aNbl3CupZ3wVIKTq7pD/vpGxd4VD2o+bVbb"
    "f6YcDq64OKzgG7CSly22XaqIOqMiQ7CUsgKzsOmpbnxyC/101WSs/r13x20d3VdKhxS2/eytvymZcvLWp8g5Prx9nM/KCTgpF/Hg"
    "4jfP7HG7tweHKqtaD0WX4y7I2Oth/wq2zDDJamrSWsrBT6OLq1R15iGoADpHYW3L7InMMb0S06hiWY052jGS9AUg5+O3rpWOgLte"
    "teQ3mPYSoKyhelZ67kMlwTbS0j1SXjmLvAbTQS83kiEe9GZpOwskxzR7Cujtc/9CV7efhkGG/NLTJByCU7dOiUkQMMQktg1r+24u"
    "QrWQgjXpdJjfXYFhHvFwdl8LaPebJrLBLDYBTAk11QbVC2QITNsRiaPS24irwR4g1flS1CeS429HGTbU1CP/HEcutVjmeKD8/Wqs"
    "iYyw8GSk4wDOongWD6Ku/brgT037lk0tAItM0pUKNXGH51w2Y5lSkG9Chmjpryyia/DxY1TSXty/54B4fO++6R0PbasThzb7f6UT"
    "9uvZ/ziD+hTW/FTjISx3xhVARr3ZpFA+BuR5ApXf41KvfYP+KknnbjAbdotK/g+VJMaqp6DiGSA9+nANpTTrh1SzQtBn07Ng7Q+T"
    "j+5BwCWpGA4OHhTp7apTt6vAsHwyqDwCplHzO/zNzw5vvvS5YlUvAB3hKuorJV7OtwSpr+eU3X7m1mew6iduH/UssnJr68nHyC5g"
    "ObGjnTQ2VaTBgK6B2XWcR3CSeBrtrqBzN6kPXv1Og3xJ3Y2u6IxsK6FErzAHfVgPPbLCC1J9jA7lIa7vbHnM3sCCAg0Ajck30S1g"
    "9vis3HKgstd5OFJ4gK5wxre6Zcknh5aGc15Fq8ZEnc6CpbDSRj0L+sDVsv0zKq9E5f0o8cqfPLPPxyRV72gPzXWT5Rmpfz5GHk8e"
    "KgjbafrINIx/DZ2pI6+xgcrZlp0rPHnJ4tQENr8W11D3U5sPclpM0l+fQOsfgy1zWjJSNGxuv+UVatJVGIbdaTzWDTbcWQauSUpf"
    "rcZkFEJhRufTKaqpi7saTmFCGndn0TEk/z7j66qBv8naQL2Mgs/e7RMz4tFH0f+EbO0EMBjY1Avw8dTtt2+dhJ/+Cxw+YnVQ8Q0Y"
    "GIyitTk1weNj4sbJZ1pjCWfkitykF8sdTo0iyb3VbpTRcJu4q5qqM8rdsgll5iMlNYVx2QjX61CzzvF0VF7TA2AJzKdBr+RScCqi"
    "GC1vx1u3LivGLgdTuwvWaYlBuYs7lRug57npgwG7ePX2MaQUv1aBRsQJJCPosDAXPBK3fi1Qd4Rdv0y+fEtr0ceHlcLWOBouOdM2"
    "QQ9kXJfuXlwCsMQKdFcSK3UDNn/p/zr+Vbz4UjsqP2j+/FjWTqM+mpjtJM5y8U/iByITP/ih6CTtQS+M8xYYS+nKfjJEk3Qy27ZL"
    "Fe0lcbgCxZew+MQ/TYjviMnvLIn/8T/EQ9taefIkXrBN7sDy3TAX+6HkYbROZ8TPfjEliA/zn+jAmhHxoNt9FcrODWIKAxI00sl8"
    "mzgsuL8YWvinyYlv0w8T23aJuIX0/gQH78CPOX5FJNaSV2nw5QTZoxO7YDnCID0Q9cJkkE/GrV/m1MIvsSJYMOqHyW04G08zeCk3"
    "MSV2fO+hh6Diqz+Pg2wlbgs93KAfTQb055TAWzoYN+4MDz2FFoLlIMrFXJi3FyYnHoTiD1IA2sEHceFUzcO9MF9IOjNiYt+P9x+A"
    "/vheDRbt8ISc6PQBYL8TUAKDsaJ2gBUffDlL4olXuecZ8S/7f/w8zCAFqwxY2SR+idty+NVtr+J2qFG9rEeVtrCByW0taA6Gx4sw"
    "CeW5eDQnJlNoMMgHQBs/+IF4+KHtuC+4GzCKCaiHtPYs2JMtkOKTE3hEcIewAN0hOUXSsAdalSmVL4DSIOJwWexNU6CxCdTu6aZN"
    "WrKfkDV7eoIXnsfzrbSVLOKsXm6FWGtbqRn5A5aZoL8meDZpmA/SWLwMH6A1HKK8NoNBJnEb1nQRF4a2l1eCdlLPBdqCki7pTUxQ"
    "03m6woUbbPyD3OcW7flhJZ1naOD9ZRjyUtAdhJoGRqaCcdYdNJZLhavdCdWanzhK9FMksAL1cFvdJOhM8odXBQ1fTIaKRCt3LWz1"
    "QlAx5kOiK+Q+eq1gGHuXoBR2GULlyYnFcKWTLOOGhUQTtBphaxF5IByJib0YATOxTbgEReQ0iYSLo7PZWzA7iX5zySd+NqEuXiam"
    "Jug6AP5Lfir4r/KwwJ+sncAf0IEsOfGL1lyS7g1gy3IcGfHIaeQqecXC8kKZcjSO+iX2i4Pd3e7khB18AjNWY5nFscxarebJ/HwX"
    "Wk1wDWdbeFUFE2vltHw0hG18JMfuy5xeeW5pla2uYB/6QRTnhe/k3hQ4OtMUNMKnY1+a9KIsbAUwjp+pzZrcxvIrwz9ou/APtV+T"
    "236B7A3GYHaXeZjuhIeTSypAkuL1sCoI09muQiEmlG1yCLihr6hzXirLxLRNjbL4s6axbdbwi4WQ6LbBwswfnJR7VVgzM1S/+EMp"
    "aU3N4TSoAZgevwWchTm1Jla8tIE6UQzn8ekDzz0rfsCHf8JRd6AU6jcUBfbD8kUff//Y7A+R8NMWrRz8NYGxMKwUwQ9D2wU97hO2"
    "C1EtJW8lKHWX0cIpdEFaEkjP2aAbxG047qP3ZbzL0OU1Mkir++mEFOKUjdMROZusTiq6WI7yhU4KG9rNNjmdo2gUaqMNFONP4LfT"
    "pU3qgxECBPlLmNv4sxqxr+VOoSsvvfPBe6WO2iUzF4dfmRGvkFCceHVEwpfH3KZ8RbqtbhjP5wvin6FZMVNYB+MsvnUSHQ5nyGfy"
    "iZmQ0M0oTjrQ+o6w1G7NkdtpGOTh3m6InyYnoB0tgmNm9c8DI0eFKMon9A/2uN0RYhwHrvugBaYBLzg5ve0ytJe8PZODFgoKWsX/"
    "9drvJ4j8xH+XP+FM9M/T8sf//ExwB5HeUE01SDeSSODwEn0YOh84RxbbsSjXLpaGCP6Yt8oxxdll1JEpjOnlBBQTOS5Jhy5dC5wX"
    "WTBQ7J9xuHacHoW04v6i+/Yo/O+IjMkjUrB2pigYE6DyF2G1JnFZbH1MURooXXAOnliIup3JWOpVkuOjMfdK3pPK0iukNLMT4gdK"
    "M3JMLSgLMg/+9RlafH5CEOuwgLmUXFNiJxtZPqmshw4DH3Lq8NBFHX3Y5ODYrtSqH/QjDQI8hlIX8J7E/URg+uixwo+ynfoyOhXH"
    "Q5SUzUmu5iNgSQ+yQNSxmhpD5pE4kvRcwcGpn/ElErnMPYLUHOLxBELdaJ1TNo4EqGvcOZ4uz1cbAVMrcOD9ON2s1Qv6k+wCeSzp"
    "E4kSFcMgsJulVnepi63yx0n+jMqUtWRwsAVf9YcdeXSxCq6z08ZjD3IPP4SRIOuYnHDITl6XF4Y5QS6ov4IOJONZrcg1+EUvoKU7"
    "0Jw6PCeHE5PnyMObvZyx0wp6ySDOzaLyBmCJjvImWOTfaeVZmRXKnTATZhG6zRq2pY/QyJdHGXmRVy/XjHrZM+rlwqht1r2MRlcK"
    "fIZY92wq2zLeVLDPp2dBpC7O0L/T8KMUiKaq07amjfrFMa4NjqdyPBu2baQsiF1+E4JYcIEBA9uYTPoO7w16yOD6iIB8EqymfJJ7"
    "hq/L1si3sPB//a/Ax8W3pN0xodis5M0TJipb3oNO2G4rDmiSzkAV36Q6ogUgcjxPQeXk/q1ARVo+G1t0SL7I0mNGsn3gylMw5inB"
    "1DGDc56SQ3kVjTw5ctCbcTW1lNK1le/Kdk6URdGr1sYBAXj2DZd/gn7apQpmg9mqgvSTKYhrXVEQf9IFOYqo2h9WXjRkj+UFA741"
    "I75jM1Dpg2q4YMNWS7yqh8xu3hFGzBWKY767QysdHml88+EBnVtMMk0vRnFHJHPiZxPAg2FQE8udiV9sq/Il0vilc0gcxrqVFoWq"
    "PJschOrUDVny2A1wJTrvGH0EZ5A9hRgINOE6/LYRYjmKB6H8Ghor2CKEAmtui1ihSmhtwvk8itLfyFyh21SGSZRblsmotkmNdTLc"
    "Pvk28uMo1wZEnYECxUi/K1saxtZ4Zo+QRYN2m0RJ8Qau3ccAHorlbks9wpRWcRvn9KWbR/SY3oxkwyaMaFPyC74lAYY/5wcjsjLw"
    "N/pbFcC/LdHj6Q6rz3WDeTZSHCmngMkP7Xx0x2wR5Ykxwn/6i+qIWvAJPLcjW6oOl6gWtLybp7scMKGUtlabI+yHqVG3JwWRbdOd"
    "x78JXdl+zZiZ16xtwoVL/GW4BOpI0t+XJv1gnq4E0M8cB0sRfEpSdD33Z5Mg7aC49XzdWk7hiB0AIwX6aYH5tTvP0wjGH8Lhobmi"
    "p9jmhuw9oYmSH1NbS+ZEwmY3PpNQVt6zYZA3nj0V5z3hKWPdxWFxX5H5oI8/f6/v/IrDShZrRqXcycDqF1020U+jCfq2cNsDnItd"
    "ZCdvnTddQbmibO2E7agTTiLfnWIeMgWSSOlDFiNLGo0vTtzxYcDEBH1dHOCF20duXbFoLWk0tDlQoUN3g2xPQLIIYyh+GSd0kWp/"
    "BUVMIygsPO4EoWjnVZ9fzR0c/A9aSJMldVvCwtwrFrmmkotOZSPbJ1M8E2mrl82TyjwpSyBH0YTubDIeY/MLry6eDuVNt530zRW9"
    "0ryN673Gt2Fc9c3diGyskqzGP3bBF3QFT9/QX9qQlIGwWqPGEvSNVSJwfs0XgFJ/GexS1T0/ztqV49gpAZ9BLLXDHXYZYK5OIWmb"
    "/lJyXatoL4q9JeF7q9RysZiyGnU5uda4JPvpHnUSvQ5zv+yGS2E3k5ZVC5hQBGdyCv5EW/MgrvzBFpTvTW4Dxh11c9AU+Vs2cFzb"
    "BTWW54J8ASofnPwuWBBdqTVts8aKQZMFK353mgYrrbk06U0e5goz0NirU2Lyl0DjuP+WG+SHlSHSNhCAhO5kBP9sl/KJwzotl4oT"
    "/QWjKtTw4FZgMeHjQ/hXcBD+2o4iHsRz2MevW9+FD7Z7ZDLt/iz6BSwUUS8cP/4Mh+2hCdlF2cjVK6XjL0sujxxs7XzhhzbqAT7i"
    "V/DFNYwNkx8xaAivhszv1s2OKfUmIj0xagu/eBBa14uUGi/Q5JLcCjWAjseDA186/mf4LJeZZG6k9Au5vvTlHEdltcPC6i216FtZ"
    "tIjc0XD077moc4WbGHcknSDqrpRGQt/e45HkSR50SyOhb+/1SIJsMSuPBL8dfyRMaAW6T0GQhulPkWOrO1gtPZzfTNSKCcwteTDp"
    "Jybe5TIfaQRm+h4P2Fql5RoaPlSk4eUWfSuLejBqOtCXdXWXNdX3x2ZGqUP+urJHDtB1e/MHqlJHnbBb6L8Sunj21hpe0WgTwcfX"
    "aoIffqb6+0WT0Ae1uSiw2uHkd0zIA7QwBRx8V4GW9A2PoRm/C8q03R9kC5OHaQNnxPYpIe06sf1VT+u77JYxsLc+3mroQizbywDk"
    "4AztZ9+Bb/SMl3/xM/vj3C9cdyX+xm5Kil7UZk3JZ2QCccRhnMEMKfNTRAgz4rAMapRDePXVovVUHVk+0cSlZEKUsgbrxwoHjgwj"
    "L0mBm/Hpd2CQsPo2U9Tt1C+zM0XFbsqGKfH/aSVupqzlwQK52tuMR8szhUCHmCnrdkBdlsY241HrPKMy+tuMrULV0JZUvwTxF1Dx"
    "iTlGFAlnU4xNL9vUEQal8NXRCedVj5HNpDIiVSg0ydjnyihUavq+84X6jnu8ontzvDh6mAdQe7g0NmbkY6UwB/VL6Bs41sRxu3GX"
    "3GKF31sMQzCoEEi3FQ43bWpkyqlxJP+I01LBhuwj/w63E9mcIzyY80QZe1A5Ub53kVH5alpunZGnVQrXw6i0GrOZgtdGC7zRkfhV"
    "BgbrC0BsZ4wBwZjTN9GAoMyb5mswIs6jAmB/JW+4vJYFdE/sp+vYFKhqdPWtI+qJ+ksOIy/9MNmVARb67rRcgF3DliXGTuOu9hnP"
    "uDXLuumrChiw/8V9sEYYEPziC8/uD4O0vbAvSINeNtlNOHa5ldG329DrSKdn0Fd3l9AQbga0waG0KnVQfQwwlcTcNg0ovGl8Ng9r"
    "q+Kz82QxBCkG85wSBZ6ByYL+keHa5QhtDp5mJyu58/EMfPvhsP3oI7MT/sJFh6Tkd7UJhlqCoDK/K0SMmwxLdl9ewrCjxzcdDD5Z"
    "oVPVojlMGPddIpyJw69OvGrjMJJFZy6bip5XgfM05W1kUD72oIYEgaki8809KJMiPzAlHoi2PxID6WHS5OUo7iTLrWe2P/L8L/f8"
    "4PDPHwjBLJo5jDlyMKUW/P3zB55OMDnM1M8fQCcKbjl9e4ANZvz6CAIebx/lr8Ogx9++TveDMmTlEuXxOIEinYr95Jl9VOrWh7ff"
    "unWSvnqOO0HnDnZO3+2N57tRtsA/lEBjVOR5FHFy4Xk8ZHBeUGG9mOsOI4ffoNLPwmrBAeYR0kWm06LMDyYbFrHdtljBtBy63hmg"
    "908wHhXzeb3uqUypB5mfF+oSzo3qYlK6K1D3g0LdXojeuKoulTMLr17PkCFyWp8w3Tt5LoKlIOqSOhijA4BaomOM6f/wXH4Iy6S2"
    "1R7DS8lALIAahUsgVE67DtgIK9RyYWC+y2A1EBmOC4IZ1NUsz6xqhKpT5dKwDQzU+tmEu5oi2aArW7ChkJIK2pKAPiKg6slb17AJ"
    "jBI+S0X2sHEiskG7DXxibtDl4jK62C76Ux2PVCxNjO4I7MMVKvhC+DLFfKnjcRQxinJOu/lGQv7mD16mgi+ilQ2T46RdOKQzhBO+"
    "bJIq6ik5M+mEOWxvVlGH5lWcTn2V8poq6ncrWmqPyqJ1nvIPqKq7WReJYszqUKpjFTEnW2YsoN/2U5CW+e0MH+hb53j6QR6aNt+6"
    "dVkynoNWa1aOic9ZPX8TDhoCSD+zyXy3vAFGKgdxpMnabcMuan4m6tXJWpTHWc7gySgO4nYEK27TtX8fLTJ0tktuEsz8KGVVIZ7J"
    "vFMM+vNp0NEc04X/M6cbtBdXGKUpS5kcER85q/1COAfiFIYK57wXZVmEyaZKNdjX8aYoCQHFHpBKii2YDARDBymkb1Etr4rnNsQh"
    "ZcITnFZTyCivihoSr86EDKpSfWnryoDnRR7oqjpU5HH7x8ofvCgTZJVnrX6AT8wpMihVwOKNCxsi4sLK4RJXlL8EwvEtq7x04Eim"
    "Zc6ddHnBYbvCZEB1/gVMBzTt1SIAnSrnB9qJciS7221iBs/sUY2qSNMHhTVgxdQeFEX6V8WdVVbFwXpUh8uPsnF4sZpg5rB+Xdot"
    "a0WlVg1leE+lmmdIPMKx0Lxi9yBPesBl224dEqoWZMGZtpSmTkkvw7cLArsHbchKBiPFD8bRCHKyKbkA20g35FK0SzZBLUGLLPNm"
    "rMKOjAIGC4SCR/8s/gnMS/OLsgxW8ZiFxnhnqhvySmi3rbLcdJbXPS5mr/lXtze72bOwcGjfgAq2JnPHFmUhCJpbn7EgA+VHhAdB"
    "C+yC4rQQZcLTlC4puzZtAN81WWK1OKJcCbc+hfG9w9lUhGFNmKjNojDMQdKi9vUgEvQJC3UJL2AzlqMu8LpQtNOwE5GWpwgy6HZX"
    "WvKoNO1Oilck3A9By9Qs9gxNV+nhzwzrVgRzOWhFOFbO5g0fYPnAfpuL0p7SqpigS7qFJGlrrSm5lMq5ewmKvg5nkXNNmVTSJ2F+"
    "n9Oqm/QfOt5ekHTnHBeYVal652F/bv2NHZqSVN6CgX5aqODbWbVSRhDRuBFsDOsghxuH+XKSLsK3sDniQNAX+wezPcMTcIuzMKQq"
    "tOtyHegyAANUgCTzhSB3fizQBexL1zYYVHplSZXugGFO5LrVFkRLSHsFl9FYGWrm0lLRZKwSh7hLAVrGWxY1Uc+3j1nZQHQUOMsv"
    "GDycXsQ2qTlEjl7XEnsS+TlmQ0bOHCyjXc7ciTAx4ClIweBPQ1jpdihL9CIK8YHGh9JVS4nC80ryn4fJ/WrItrbEc1Ec9QY9WzN2"
    "W0Dys3mXrCCKPKyyd6cHs+I4KDO6wNZ3VTi/VVoO+9Zl2PwTUkMhBL0I8LY26qgS3oYUNTDHkG3gB087RaYuj+OJW2tAN6d4NazE"
    "8JgJ6U0a5BFthyJ1qOMxn4SZIXfcUAzj5vgxuXTo4IK6l2+/ro3hODRW3lvC8D8qgFdSYiUZpDVqpjRDXqdx/YaZYJwN5sDCiurV"
    "WafmiZY6c2T5z1Q21BK7lfE/07zRz+j2/FRNq6gGRKkr/i1+KXURI8N5P4zJ26rQUPBc5rQVbAm3/O1rAnB0EqyrVNyKoi6TVM4n"
    "J1cfUZKrb6mzJVUHhxY/JBL5lXBEz3PBQapgFTScjxddkXtLrrJN5S21Va/DQE6JwuksHrqW57TY5eTRa43NyBuy1nHbb9Y8t05B"
    "y8JjmD+R9FccJoOnFwvrX13d0v0xUraONFn0QGkPTrIxQR5EQYRxgRWeE5TJCpOS/loUnHOl3GnIMWDal7XB/RJyikCaRTBX4Dw5"
    "qdTk2h/MLwiVLIwEE0ggWhBYj36QgrklTOI2Ni5q7yB5pgtBPF+s6LHSlAp6AYUvtPCJMmoMC7lE/s7TcgF7fRCl5kd0514CFUha"
    "Nu08WoryKMxsD64ttnd3KPMlk48P4mVKweDjUPvsPjEZxqR/hEUX+0WETjxMvjfSTtW6GKerdDuzq5Vz6bKMUk5Z5dmWythzoD6H"
    "QU95Z6WbG4Z9Xt12XIMPp9WxBqUW9FXlpLlEtvTrgjghHQ43Uyf9h547QVvndcqhC+XO3/pQpk5znQH7FwKgC5I5qfLfdKMYlF7Q"
    "brI8SEG/C9JY+7opWaHqRjt21CZKp41ItTF/Fl0FTEdF977IlKNG/SRK7pbSOtGbCSfpGQzjeRBEMceZB1/QrrOUlNj+9KBfqsrV"
    "/MPiKhapnaRZn9XHmvuyOilrTG6Fch8ln0CdK4lzSW8re5T0D450KDpkcDYl5ee8zq2nAl+lTxSDN6O4re5q+LUbyQj4uoA3h+J8"
    "EamW6wscu5DRLk5Jt6Ppy9z7CHx2CRa8E8iz/wmOBE1/uym6L9dGsmliN+jXfD+B4t5qxdpoc9GomnSdjsDtQ3QwmxN+TfM9a7pU"
    "doFQuepu6Uq51E8iJFnrQosTef4W2j0PFtyb8kQjo543YuZNFNJ4jaJZIV2SqBuMj/COBbtyftaySPuNK9yp2gdXKtoyd6tveKq1"
    "xDMWGcjq2pHC1JLEoXFMraFQMw7e0qieSAbdjnMRxGY59KoUIbpNkhdyqC27czC0dcoQiSGHLOiiRk4EYRGD1Px0vljFtM4gEzXW"
    "s1EqjGw1bmjQLDJUDlC2JswuWdfw9+EwR92Lq+yjvlLbQVGTL/jbntWONvUDqhplPzfPRDq7u6VKpdY4Lp6+3JfqyzBDJRZVSL+J"
    "ulCQ7hJ9J4urYrlWZDQWr+++oL0YgCYxiDmnidrgIzSRs1Z7ioBP2k2pG0rZpb6VPMZugrf4CpFcRzD095ldsKAT2SAN/1mRrfQt"
    "SQIlp5C6YgFmqqX7E7gTxq2pT/yPf6QGLg1F+1ss6Z4TZNKoTd1+/VuqR9Az8kGXr4a/VSyEhhXK2zPe0gKPyLK6I0GTWHk/+I6E"
    "BXw/Yv+AdYVzHvU5mV8fTXv8E9N773hYkCp3TTOHT6jIx7cuIh9TfrsCPXtUXfaE8VrEochwDEBg6Qp2sQAEmbXEPrynAZpPQz/d"
    "t2rH6mlbUe9JfSNKPdHX/+/7/y5p8YI6nydBSzpDoQRM7FSEoyBFP0yjpFNgbToCoHw3YVgbhlGwS8BWhB3atXLZvumkz3cMAp5g"
    "P+TNC/p9Qd6BKM4i0EuVYi+bZwVP3Xmm2oaVKfqZ/GVcbi809uQFNK2ltxV1xSOSZ/w07OIhFxitPiWDOE7S1fYZtlCukJ8Fxfo0"
    "J7A+Jy0cRQOtgjkDB43PyBvozzzK2rCy4veEvYRiO1uCrudBw+GcshGG3y4l3SUQR9prQg/5GVlw5tan5BA+SomV6bb/E/s69Qx5"
    "DOR9MorezqCdT/eCdDHEGFOOQ8D3hfGhR9IkUOW3TQ3Ux9+Uxn+fn+4m85CD+5QxeFWKpluX6CwBi6LrMXLokn8Eys4gDV5jZ66B"
    "XwHDRF/vSaWUXYZCZwtaCHs5P1TxFgX16HVO32+LHcwPruUMP9Qt0kEMutKA3OK2k3yG0s4uoUkY4GhYTExRwgMto8G+RIaNdoGR"
    "31LYko1gSbOsZV+s88qY9fJ4+v8PXiNp7Smb8jJwvKMcynOGLs+uCUe+Y+5qIvOzKOwtJYOdx9rUfN2Yj0jlc2kUxp0MLLMoA65L"
    "jJZmQIPFodGXtkYC/0/FchWKRU90yhyKwn5QFJPVY9Z6NYtTFAuLdzpwGE6wfXaK2McHwpxg4oT00gsw10/R0ccT+RBnZVxvfJw1"
    "2/6ItvIMCci3DAuxhzPAGRKqv70QoPQL2wsxJmKla6vZQQS8OjBHni4xOrgWST/j645pXIYwBQtrdpBFMfqSqCnJhI4DxV4mVYWu"
    "FqQng58ffIMsmNNIiyeI+5xHBvkZqj7W1KgisftLTKwU90KngawxXKvPSEJwChuUezzR3SAyxXw3meVAC3SbABGi2FQjxcRvmejh"
    "1QSJINj5jHY5DecN3ZEmStTFg5GKw3l5HW0ukT7h6DvrzAhlMpprweewN1yxhSDO8RSswC7YxC7FP2jlLVuhlcxZZXVX1h9qcGf5"
    "EPCwTsp4s1sXjcZxHE07FFwW0+d3OKWDzQ020UYJWw8tKS2R1YMSlXY7yyhY6XxgUCeoy7iYaOAuhFGqBAcQ1oqOVIFzZRkdLTfa"
    "5aRlbklJVdSgtM1xhoXv8WoLquVYaHpVy9qTcoECHSSYjTzTzInvPZV1VzYrTpgXoz5UV1FIfJ/J2D4eE2rUf8MdO86smGnWIggu"
    "AhvAQ346ml8IJa/JxHy0FIJsTxVbRLLsYkR6KjqW62Fk1ohjvQZayXFyHI/AJVvD2aR0Py1E/VE4ppwCRl6w6Vz26nWUMwHHTcv4"
    "pvFwq2ntxjl+gtoXFQHJs0PoaAZ506Aiu5iseEo01OndavRTKtSLKIVaQVVnLg3lYlObZ/Fw01G0R4tmRmSP2PJs+kdseS2EgUAI"
    "v/OO/rwsderT5jqXA8UpoeUJ21qHwe90FsU7YbB3EjviVF5rsHNvF+0cHp7CquwsrkqlywEU39FdCy2/o6IlmrobWrb/nG6JZ8Tj"
    "+58AeyDLY7ycllkp3iSLDVkrPSFzQjBLEiocRZg4Q3KvSSHKd8eFJlE5IpACMpAAiJvcqvgZvZh4oYDKOpgdKwyvbRXsJnaAnpFG"
    "vTGV2PQvuQqc8ETHO4A89SIThWkPibM3yNzmXCftHDppjYOBdUu8/eHAk1NyhNdkcZxlF4yQzgqrfKE+1wWbznnHxQSIosWD3JHX"
    "FBOG0XTn8LH4luMolTuh/H+k/ODzscWWNPv3cXIBBNvBu2jsJDyIsf3K9Y5voMDoPoMD+2t6M+X27zgUDA/OCSkBEwQnIO9bRgfR"
    "cprE81OEjwnmtcbDjVgXCHjBcF4ZRWEKsl0QeIRL61DZT2kO8n7xeRgfEHGybIw5she1VgGCBSuS80EPVsZtXOInAeU6JAnrN0EO"
    "Kns/z4BI1YBBnORh2ir4uOrvTIl1cBUZPmEfB2tmfCtl7qTCYvhQITyJHcIy7qgUeeDEcl+T4aaKBvAxm7P0kCFFg9NjNufVQbXj"
    "ECKMssH9Aw0FA9iYIoiBSCrmTDhq0f29Sn8ftaAue6ovzckUI63rqryYRA2WrHrj79wppLz+GBVZ5ulS/XFuO+xIxpO33y5dyLfE"
    "TxFisx1Z4U7MKzLIpUKLmo26ClFhYMw1PaFn9LatNzZavXr7oJJCxQ02AZ520L4Te2DF79vAAbeGibq0i9emJS/2NCgF+Vu91TSh"
    "ui7XL8XX2feg0iXqxolzUIbHSewEpkkrB4Mb7Fh+knCKwLSYp9d5hWlZFMJjUH7JqFMnXlIeb3MqOA+KIgYghQFdiJciayT9RJnU"
    "6ZSkaTmB2NixRNq8TsxPibKKYQgOXT5lB7E6i/Ihc7vbb7eMb16NSEYrhDFd3QOx85isUbaE2kbyCfKCknRreT3uNv9zb26edSZt"
    "xb52V0ox+4X7ZalBk4/LjYv1AABQdErLrxA0q26SuaYNxfBfrKvb7+p7WzcmWwfIm+CrVF1lO2EEnoj9aqBDMejZN2UrAtryEwuT"
    "m90JZ88GGUKbrGs6WlbkiMgpZW0wVNiXepIfNntTUhb7JoV74IUNhGl5Q0V0ry2BAEQM4MzYt4mEx+wBc8FZMTOFMJgPZVDmsPjl"
    "phGqVSHOFRGlr05huFwJYwirOgijrgdmuP7X9kLoARqu/+qVQdQPx8QaJlEZbPgkyPv1k0GU3T244ROU8dx47usRh7sH7UEcOqjD"
    "xoBDWdcCHTbGG1JVMr/ScBy0oeqadkpglsckjujxu+Z4Q7cNUARBXVg/HTbBGMqqnRA0y04IbJi0yzgPvUhDniyHB0WvDMJKvCEX"
    "TNdPI+YwyKtAh85GVUIP10/31y/l2NoAeE0l7vCFEPYvcsuVEIdzg2z9dCXgcLCkfqxRKvaiP3sAtnZnAk5uL4ybwQ7XTxMGUHQG"
    "osMzGgo9tOukPLtG2ENTLwTDoHwkhkMQn0P2GKNYrsYgyjI1IMR8dBBiOAYKETkkHvwYF3YuiqOwGoZIZRvCEJ/WdA7qBiESlTlT"
    "2lqznWb3XnB2rARE3BcQ3N4EDngxfi8kg1BuI3qZlc5ZCUe0wtE6GLEIYhqGPh82xSS69ZmjNEMjPoVmKI8UDlITLOJ+TDuG3oaB"
    "rTlUAxHheIbBQGRYrSEUkbvIjXpTBCLuN41VfD0EhPj4+ukYqa7tdFMDRGxYoQhGhPMfpZI7NYAiAkkmitMNQyLiaQRmFsWc+UBz"
    "iQpI4jN7kB+hJyYP60GJknE/KApHwYtJ3N2NUNST17yi9RJeUPaQMQABuXcdNlGOoly6CTRRTSZw5EQ9NlHXkXa5kphV6ESWwfj/"
    "NkcpARStgrZU8AMUYQyz3QSTXeG6xhEeoTqgomo8ZVEZirGQiq7InkJfqZEVjXGKBYleaMYDUbSXzT1Ejvh0e3EaHQmguDdeSlbC"
    "Q6zAk6Iq2qHwtWcX33KgIo9k/S+iOxFI4bhLRF2RhSlIEVjMTpSvn7apkhKibQ1UcVi3cKDS9VMamyjzJQy0/zCvxSoqPQUm29GE"
    "fv9jFjOKUyD9GSWeHPYg1nslQF0dIOlhSaarFCWv0uP7aPkuJRE101PKHBLHlOgPwMwMJekaenUJph1Nd+CPZJDdTzjGZ/X4gYLQ"
    "rg/nwkHURcY3gY7VfoAzb+NNrFIVW+L5CbUYeA3KS9dFaUirskuEWB/YfpAG6+eALEXUjgQaTXMJLKRqB3UtWj+wvUBvTI22vRmU"
    "o5cQxkA5Kk7aG1axEcRRqdz8xWgQxxTWGRdPbZQsRlcS4YgwR25LE7DdxphQx2fNEUJ6IcJAISjPhr23TCikDsxa3gYX/AjsbwnO"
    "EN7baHPZA4GE7pYSmE6lbuvBP7JqGzHMMHOk4gjgx1IrLbFH+yDEmNhHT6MEfMzE5nCPZcXH7BDtBtvjjcCPe7THgxsYAoAs89im"
    "IEilCzlHz49+lHTcYxRkA/ijqhHxlV44JgCyeCbtwnbDY4Mgx+HLm4JFjtHhcKBkFKZGQnrBktpBUAGXVFbDPYRL/oT4CttTxNMQ"
    "L7l+eh40saUo0CHVrCHGEysYIxiQ56iX5OxDwGUEUwAEnLF6moImpQJiWiqDJ5+wbD0PdrJb9Fw5GEqi3n4a2U4dL4xSG3sVAElX"
    "ZtfhKfcFcYzCuOMT9tXgSsubBJoVLUYwr3zztSBLzFzIldjNnA1DWhZKVqEsn0g6bPfD8lgzuMtYy31BmsNED0kJ10Udy3FNiZCw"
    "UcC421AKJO18MB+H6VDk5YFgcBBbKqbNqgJfBnT+0UM1sX7auv7wwzDZ2XTQXfLGMMx9adiL1k+lKKj44damYMwXZPmsPNJhsEzq"
    "lO65LVu3FpWpPSL+vppAMy0PWxNgppJYneLK1MAzXwiXwnggXhkkedSJlL+9CqKZ4H4Z5+U4IE2uiChJHCuGXQxeBvWiM7EwiMZA"
    "bB5IKHaDwt9k0yCVsMVRgJsvrJ8GZpNHII8zaSUHcTYEwbk/YJrP3NWoQnKywegW9uM51SWID8x5QF5A+bGc/KslKL1YTt9VViM0"
    "Z6Eiap5IPTV4Tme4jTCdz/T6CTCcWWYnuZwQ6oa2w9wFdv4EzYBgCThc7ixPPbpT0wsYCOgcLVPieEBPrRUoZ38g1k+Tdwaaz1Gf"
    "Dly9aXzEJ5hUdf0Av/eZPgUv5vPGb1mP++SJsZvTvlqobs8N6jlYBH5a5FMI1bQ8q43Anz+em2N1k2rp+1kX/blH/1yD/7R67oEM"
    "zcNYmX+1UND1E8CGpskezda/SEUdHNTcdNmA0N1xPOjaR3c0RKjLGAqo0CfXT4OqJzWRTAxBhRZLC3O+UH1Qy1cBDwWOnMZQ1Lmr"
    "upf40BfxsWeMmTeiATGi4QBkTks8Cx8xqhPRDOgh5bOSFc5KA6houRsPXJQ6HQkv+sRCEmURMbz++mkEjYbNUaMu82QVoHTnMzZ0"
    "dLCExmzXTiiOIVLoe6hGjz4htc+0CkGq7l1rwKOPg2KCnCJEn929wY8mMUq4TF4Y9TA5O1siLcHxF7i0MV2fhF1p+A7yCPSH9dN3"
    "BVj6YhwSoCxERJmtc5H5qLGmqO0jjggVTfauIlINSBKNof9tEKfPMphy/VRP+Q5zsgD4ksNcegiJqWTfpZRUMDTEszHxBoyntLQ2"
    "NJGkmnFoGlePlpHtJCp3/4JQv2HLtvW4VNl10MNgv8E83XlLti5nBaMmId2BAx6SY85SoDK62MHSjrl2v4BUif1QkIjGp0ahDVul"
    "LZpd/2sO8mXg8heYLjI6gqz2VUjM+rk4lPEIjF0FxSBs52lCl2XfAOgqWEpk8b4ymAi1swrvLDpgyoVTGJ2VhkzbdD/aJnpGphmT"
    "KTs4iMBSomVg5FuGZd1j9dcLCNLawdBsoMOlMKX0goUTg6uPBxMNkm8UvPVZW7wgbeBih8RZ4PDhY5N42xzTbR6QUYixfFpAzafA"
    "O9D8OSiKxtc9gLo+W1hiW/8LLQXQcWl38P4cTsOcDsDikd8ztCuOmnnXQQyoRpWQFpUYGEyg3x1ktnYQIiID460dtw4Xw+O7pPST"
    "e4yFvdusuRYNawwWcsAqi2VrcLHSi0lchWeye0q5oAWl14koAAAbHIqMrRj5NxIf65m4CFaQH88FBAwyfkh51SV28RbTbcUhuSg7"
    "1SJZoTJbgpKtc/i0xMhum61Fzr4gwxIKbYJK93KI78WSwRHLD+QpQ3Ab5mmApQ4RZJ7EFKqcDoHPssOjjcQaafOxFkPbcf0ofhQt"
    "ETLmwDiElzmzSdopRhEVPOyyVHNULU4YmnwZqAgl/JzFI1xztxmqlrQn0IegkQh0CdAUMEPx5uC1zypxQdulHacC0zZPELKWbu5G"
    "gteiYRimKY4zm5CXjiheQd1BYxTYzkp4qAHIdi+3ASI8Q7jtYAjSNiaDIbXt23GxtmnSZ4qN0cW0hF6ZF/TIWVLlQdpphrhlb2Ph"
    "lt7G3Mp5yjAfH+h2bhjmVsZ6uWFzdwd3WwqKUfgH6k7yRKQXSenwn3bUQef7UOwtKse6iX80/LYYEtISuxEL00H2EIrtKAo0EncK"
    "F5vccBzfKBmwP6jSAeG+gIHc6nqzEoM7VwPB1WGxFpqlBn6rYnHt0sPRty/oABsv2qUh/lb2XdFIExAu36v00GaC9bfjl0uA3IMN"
    "8LgmxiZ+ZaCDpu4uIvdZAuQeZMJAgUJ2nRvjRZfeWifRJVlk3Vs47k/sUSG03sRtsTVuZKIZckvsIYiBJTpNpOmouFzJH80CoHbZ"
    "JnwumDbjQ3OrwDAkhaX1WowZdxC6GGJQh9DVgQEVl/kan+D4aoog3Z8k0t1/1wC6lRMvnp8KmC6H5Ci87GBLQbqlACXVqwbponMv"
    "1EhdIkkGF9rhfhWBWHcbsFsb8l8dQo3AXbwkKQB3TdpK535592BuPpiVXPIuPRD6THuhDNrdEw7yrF37QujjYRy0F9KovZBH84N4"
    "PoyHPxO6vtrJmz0S2l4Qi2EE2mJFN81eC9WtHCAA7yLegYTxCE+G6gaei/L5bhR2lHweDcu7J0wPhSAzuS21i+g/m1u/Pj8bpKOA"
    "eq1RyZZEMDsfwnZ1wQBy1qcS3fsjqp7MzYWwHmJ3PJcG7soaaC8X3YtmxfrqfDWyV5YDe3k2jnQ8n4s/fTqKl8Moq0X1Qk+HgoUu"
    "bDVYCnNJdz4NI0WJHnDv7kFWVbyg7+yGReqGCzrdq4PyfQoWYqEXzedDUb7PxGJfun59bmDSwtTie818sqYvi5o5ZaO8LFo8Ktlo"
    "r4s+jordfO3rolxkzNdFLXTBZp8XVcBeOAgxTlfMgXzA3Z3P7w7Clx4aPQTnsxsM5nzQXrOrRXSv2byal0anXxz60uhT3fXr7cUM"
    "Sg1B9u7t9edCphZ8bCka5aVRxYoKFYdCevXYpp8Kl6M4bgDq3b2IMTd42fbUIF/QUmzYG6OD4RWKOtFTYRb08vmqSlzG+bX6lyEg"
    "X9mVtQY1AN8GhQ0ZcWEwG7P5EOkpHwrwlTUw+ZVdYwjG93GQS2mU51nHnNAKfO+PQJlJpoc8OGqx7wdF+Sx4Eb5qyWG2c104FfFQ"
    "fK9m1ySZZB9hXIPxtWqYUZV7qsb5ersc4R3SDD1pxZpevK8lMQKWzBV4X0tO2AX9eF/OcTQH4hFGEnRzk57Ch/aVKgFpFiQ0x0H7"
    "+kX5lLDFSGPMr1/Qu43VSV8f+LdIn26Pdssjv08K1Lw/CgWQGBqwUQiKmfA0WCi/lRBgHkoQ42iEFIe7BKb7jVKTIg6IQwDrJH0y"
    "jcJZjZq6y/jfvbJfVFlgYbJ8fZW1FoEZ2dbfmw1TVBXxi+qh1UKAn9SkPmvW/X5F/z4Pti2NPerJ4U4/H+aHlkN82/JA1O9LegMO"
    "qtR5epIzjKcEPbQXMylqKhSH0Lu0QL/j21aGZB1iVfQywGBSkeVYo6PJ536CAO+BWfyUssZOKwUyynK/EtkS1hF+GdY55yLZLpFF"
    "eIOBzBwsIrEQhemUyDD9eIfW6SdAtkBxSLZYEpvUWulm8L6+bR/nSdMOQhcKXG9TL5pOO4p1Q7jvU+vXu3DaFchXbwjpLlr3agb3"
    "VW1pinUbGRPvi9SiztF8CMRxCA6gUgGIKcWF/fahfIHJoWquGJUH4LuUxOKZhTTs1Sm5HpDvizEMCAUg0mnWuLIX6lvRVgsnJ/0T"
    "Y+J9K1veCxI8BUbfhd82B/0t60C0VcpEh80j1pY3wv6aHedKQ7C/LqMd4fFTPIVhQTPxIn+fXr/SXshsAVaP+30xnpfHIZXHYRzk"
    "rz6edMArzugmkb8jseNNQX5H6WkI1lfVXyRHchiXsb4/sn/xoX25QH7P4b7AZAQZcDT59ev4XKHG+JJKtX4d5BwphPPRLPsq9duo"
    "mdjHb5zmzXG+qoZYX8Usu3EZ4EvjGfFt1BcxExSyYZvZFYC9ixwyuZrbZVxtoMi3a2C9pmg2wlup0z+xnEdD3krVvmV8LTUcCuIl"
    "h3YY9HoFn3QFmhdMIDCqcfhb9mzqgTDqSm0JhVksLJ8UPZ+KKuZsOB9h2B8VA+1zKUwxuk+dohpA7z7lncqyID809CXV+XT9yvr7"
    "9W+pDkou/eYY3r1pRl6EOV7WUV5Tnda1bNKsge6qvooa25AXVafLPo6muF3Xe9YEustzCmcLhngFaPcAgtuBhhcJW1ML2d1NElI4"
    "t14jAXafDgcYqBmms90wmmXLxWls1AdWrcsb0IxSBGbl4Shg3X8dpOQ6BSUetZOhL62q7vCx1bAWo6sHFsRk19W/ufp4GKSzYWQY"
    "oIvU3e27UHLhurtnsUAUwkmLayG71ZdUTXC73totdKTZBOTF7+5Nu2FHXek0wu+qzhaTGEMsWTtwehZgelm6ng3kRbYm3Zjl1atH"
    "84KsWARZkQVqDy26Gg/Hi2xYaL4plgcppcfpSU3I50cZC8SLylWxG9ee8XY1/vutqMcE+irh2REfcNWXj4bAXEryRIz6XabVL7ku"
    "wvJiHZo01sp9eN4nyyX8mN5/IfdDaRC1gN79YGKQmM3Q9kq9eF7tczORWw6id3YW45/tAzYaptc5fUVML18gLQ9imNMQQK9TVJhD"
    "Nh8uE4qgFs/7QtARoLPradxLKC8QltgDfQtKtQA97M/xuQlgXnxnFkpeUn9eGoB5nY7KOF7Z7UhA3n/FW6Fg0BPL66vaf9EIxcs2"
    "hsNAwbTCSx2HdY6L413/w9xcbByVmO4Qb6yHPABrbvNcAO/i+vW4Q/6coU/ARt0uswl8XuaePQPbAdsLpV1GVhuZZHAo0R57Kux2"
    "0Cu4H8zJ7l0B7e5Fu2JfN8jl06+o3+zD8OzFXEN2p131Z/9C0v/fBqe7J8jEfn71tLu+OphDRE+3a10+zAi2LNG+JwLE7cDL/Gf5"
    "7dP1KwXalGsF2m4ekgkUMk+UZdTv5KHXQhR+tI2j+wy1+41exC3F8IJAH1CQeBQfGjDDC9OF9SvAAFFnUU/MgB2cwkHKLa0J72yw"
    "yIH77WXZeICqyeMaozt9wEB3aT9CD0vBTd07/YRE5U7/NEwx0nD9Sh/dtRmwGcI2zR0azOJt1TfhiVl8qJNemAW2a7mfQLmC3VyO"
    "EHIjgKDRA/Ks9HXRRr9AD8zie8ikZ20FOPcn2K14GnvthqlAcznEzhHpvjqP3nX7THyz3ppF2QE6QTdfxtBIdIjP48ohfTweLgag"
    "QCzgDxFoR1oQIaI7hUk5Fhbdwjj20z0A5JYip7SCI/U5aWhlyRz6QOmam03mQZb5dbx78PossCNgvJIZESMK8Y0aYD5asBOLBYpe"
    "4LKZcB029xp/e3fYai3gdi8uAzU9s5VQW+NvpBAHUMvnQkTbLiZA+zGQMrIXdh7T2BtBbo09FBZn8Y2E3foXQfTgoJubK+0k3cUa"
    "Qsp2L7epl2sLwbZ+f0xLeL0qznGvOthb9D4tRQIU2kQV7IB8oJbCAeknfqI2WQBuiaYD1MvrobUmfAYdlWzJ9davkFCpRdj6fB9e"
    "lC3ubW/9OrnVDg3CNHPdHDM+oC2XG+X12hwMNmgVX/dAxXMkXO3jIao4+GKtNGTn2ILfFK52j9FaaYdc/2KCx4LQtXhNyB2PBLGV"
    "tiLu+5MYe5AiM5kP8zTMUUvGnB0D9Ovw0coEqjODvPHDthTPUA+3pbWi26/ZfJNw238dsGaFEp6G3dJ/6QlkfbzpS52JDAPemnty"
    "6UP0PndLp8uasA291bRUDb11g9gsr/zdQd/aISoUSjcrffrAhoiKmD0p6g9j1LOR9cbD4beeG4J/IP62GJaBT+CiU4coYLuYjTJo"
    "/jnC3wKFdwITadIsttGB4cqbM3257wXiGk7iBeJasaqBgzqpRuNasbKFKsMhuVZ3URGd0gyPa/VeaqEWjKsUltmiN7kIwg2jrAEK"
    "lzgWvclrx8reXRTuHjInYDxMHOUILNqAQ8m8VIYpHlJqKq5su7dwXNRl9RApqipXN1SDjKM8CyM9NFCytCX+lU1DvnsnWRtG8ah4"
    "XG7aCr/2CfuxELk+EAtpwS8DwxKeKG4HjrtfhwXURVcMfTN3uowlKEJySQOEYnHgRqD4MSjNgbne+dNyD8XksscdNqEfpmm+pZBc"
    "N4hIddmi71C70k49ip1lH3AJheuGSG3Fw7nVsffDwpkRjovQ7QIc9xk4Z1HieUY3SMPA84ruXgR1J+PhcV9KynDcvVk/WL+QdJs8"
    "odtGX0SDN3SDdD6IO0mjF3TXP49FnIChuaLfDLW6afSQrtVED+i7F4E+kmTNX9O160eIsE+ycZC4z3MTOW2c9aouWAcLSRqM9Liu"
    "HBIi1MH0CzK68IrnB3HA7TcB4u7HILuEMhYP6PUHoEdcGmdpDRgXi6fhPD4t4SyeC8XlUvTCbifJfEDc3cBhkvrHdcP++qdZBEcd"
    "jBHYqaTued0odYuV8pKAfDgUdBL/+7r4TpL6rf55XXyJO4vWP234si5sCkUJdMIu5vrl+Qx/XNeuRq9rJs0e1zX17Md122a8QyG4"
    "mAI5zcPa13VlGT8Id2+Wq6X0gHCfxH3wg3CTkVG4e6I0bNPkRKBPQjwXzQ9AIQyqYLimVkMk7guK2s1Tu0nmfWzX3eBCXp2kCoz7"
    "XPgynPthj+0Owk4g9zUD7Slv8NouEyomXcMMO2EaqX1p9NauVZt4ieYyammHQXTpzY9EvbuL42/y8G7Q7SSUHT9o9PDuIFxKRIaV"
    "mj67Sx3UPbtrGqv4ehgiNyAqAeZOvZgHWqphubLG6K/uBpVjKj27G/YToE1dYQgolw4qP4XC1D/03d1QtAeYkqz+3V3N0+nlXetU"
    "eGG5wLZRSUjtHa57c1e1ju/oMk8f8uhulJbLNnpyV88jsIXHkDd3TSV0B6x/kEftpAaFu19JZUqj7jKXEhLXKWzJjIqnd8OM8yYF"
    "KSXe6dYhcU3TqRSjwVgv7xbl+RRlTEydMMOGb+9a4r7QiufpXXflSo/vaiJ0e3FaHfXt3fWzAefhCThTK6JthK9Fq8KWP74rxxLQ"
    "S4FaCu4SGeZ4TsMOcId0/QOLOLnC1qBv99d3irn3zMu7qczLLTMIhsgsa5G3So1BFqYp/b6G38IhTBgwBaoZCtSwo5Gb+wbdLMC3"
    "diNklfq0InAGve0CtMhI6XVICIlYwUyCQHPQZoEckH0Es8HLyX31uG5xBjClWUwym1MCRKkcooPwA1tFbAkwxmghMEs0fMEm2C5g"
    "6qDxtEMizFcG62dBtKGlis2ah/W4M0z1LlsMN42xLW/tc+tn46iXjPScLjLH3rB6rHrapTzwWkvDHvlB3WcwC2xn0EZXh7M96vXO"
    "9Q+6kdIJmwFt7SY1RXM7yWbf1jXHZingM1HcaTpO2UBKfGNBFBC3B0IxF4DdG9c9qZsPKpVW33u6pLNS8kMYI7LH8R7ULTVjv6g7"
    "7oO6nkafh7OTBWmUbA5Y61Fp8LRGeFBpM7Qx3ghaa5qTjQx/V9fhp41f1dV6jnMIvehaJadA9B1UJevxtaoG8DNJ+ePgaysPp/O+"
    "Lp/QzT6wOyZv3twju+N12uCh3SC1Wva/tBvUv7SrjYV7iL09MJDWmZwzvrQLhh0epMSgcHcp/yYsCepf4fqFgGShVtGbPK4b9GZx"
    "law2PA/rWqZiGXjbLTmt3Id1e/0U+Ev9q7qdoBM2eFbX2sb6d3XJgVeUCc3e1SXrW/TIzdP0UV2yvR03cw0eVxbjKiK0Xf8Vz+uu"
    "f9qJ5sk3w0/sWrO5y8BczNeKBIQiL4y7QVu+kc7+KFREe/0oPIQydz6IgyZv62aBfFvX9sRWPq3bw3sL8qTaC+MH5aI3KSss+wgP"
    "60a9kKQSOS1GeFUXi2fFIQ5/Uhe7c9zDwx7UjZhIyt00ek3XOM6aQHKVnOLXdM2C1OByn4nn4VzDXkWoO9Q/pbv+OUyeCDg3N2Cj"
    "PaXLFzDmJd2FZGWsF3Qx2qMbZPpGJzQtNXw+N4zodk+E8fA3c4PinKsezA1Tu1j1U7mDVF+ZOADcJ5S7N/Gjb9XvQ17L9bqOm7yW"
    "W6jYEpI8auC2T4fthaQ51haMvywU/UHH3KDxS7n66qyAr33C3LM1eiFXE8QSiV5NFuMBag8MDM8jnw1I1g58YGtFazebfQ7X20HJ"
    "XvE8WtsEOwtzIHej7eGvbMqN3lHX3xaN2BRRfAHXcnA2egJ3H6Zc57fsZUVzWei8glv8veIdXKt/6163DjL7n1/tRd0sg6UHbTSp"
    "ewI38D6B+0QQt8NuMPYbuOb4FMGy//nBkyFaQaRUDUHLumUF3m1YKUW8GNmnojQoXBLd4xdv59G2bKNhiW/dop7WEs8m+PYa3mHh"
    "loDl3wti6yg0e+NWN+x53Varg00xsXtBTY9S0Q/xXdukOSLWZnR8nwIn0L6tGRcLuxvfs0dXiVHZ8QB1who4LGjvoO5VvGc7iE2U"
    "SyUS9gCc0qCXZMz26G1btGSCe4OJDXLWtDshDEEZAuRJRMupg8+tJ6BVBN279I5tQO9MBghfs2S//xnbNo6NXCM5rEsn8CNjE3MN"
    "cb8gY/d2RYaZiWAJ5ohGYloLXhTSSeXdhrlGkI+yBupN1i4/yRpIku2vfzAfxfaKrmgtQH1DK0lWiRSMGHB0n8Fhv3krt/Xv2KLM"
    "7YF9C3x7MEuWJ09jRaCAt7Ucim4YOPbQ/fJcbUbv1BLWFW8b7XdqcfHb9Ob2gJ6qdVgIvSyD7tkUYdF0f4GQLdrPOJxP2hFby7BI"
    "YUpWCT1aC6sVtZNvABgWlPAEnQboApKo2CkRD0IMUtATCGaDtB2I3gA0GqTG9bOIbVuhaAZDincXCfscdybXjW3KmHqHg2AdA7yU"
    "JAv3m/UyLVqwLDToZIOCgVpCb4D3Xh3SfICkkjaYldkgs8SNOvpYrmDx3ItXaemWWC+tslpCqakZny++84WvalnRktrWu3ev0Sb8"
    "Gi3G6PVQ1Q+6pE3A8tJHzU97wUqCqG7bIfIPeXd2TFZai3blhjEiItjSh2UttygPeveU9MLSk6n4km4ziGtpwN/M92TL8yVmr30b"
    "SUyyQLrj1PXOLtpZuRY75cps5TOyZa9ISzT0bWzxm7Fhp9AcKE+MWuWY2j4YqLOBwBB04pX0Lm9Cb8Xi+uojWoFntcywYlRK5Vux"
    "JW+EF8fKvmBsdpZGWmjcdRz3uXBzBOuKujUitRDdlHjQXfux2SOx2QBXia7eYr4f6iSbfyKWPIXqLk/5CwV3Q4/EjoRe/XF7kKZI"
    "egPE+adJOoUP2q6fhsl2yeEc4y1Bsxdik5RUKXwhNuokQ56IRbu+F+X6RndsyCo+FprhNWOGIyeUA3pP9RyUqFHPvTZ5I7ZbunAu"
    "PBJLU8XQFd8TsUvJsDdi0Vtdiu66a2/EmuCOLDQ3oBikgFpLIlbQOAoJsRB2ld5Sh07dp2v/o5GppagGzNXVp0c7EZkaqHdhE1Qr"
    "kBbpGkez2OqAv/LLsMGwl2GXkvqnYSPyjNhIjJq3YXUURaFGo/dhOVSkiNZo+DKsiVMt4z0aPAsLKhNrGRUwVO3IHvoabCIjiZT7"
    "9O6iUEG49Wk0SA0gM5AhUyymFZ8ENJPZPnH8OWSYkYas3yv06QE1JuBEQbcdxIdkGJA1PHtwYo8MeRdS4pE9g8s6ziOwXUcWoy0k"
    "1k8f1FHFY74BKzUe60Y8I0slILBHMW658ACsEwJRQJzaN9hVL8CaaHnb/1HEmx4YZOTJIUjD3XwG1jd3Kxa97g1YDmWRr7FGnWBL"
    "IafF2BnTrX4GlmxjkDLkWPU++hps3aOvnlhz9OnEOV7B1IT3ItI0HZSQphv/vvHFxtrGxY0vN9ZuvlNGnG78EX69BP/7cuOq+t0m"
    "q40/bdzYuE6/Q6nxEKgb7998bePGzTc2rm58cfPXZTTqxl9uvn7zyM0jG59DiWt1mNSND2Eml2EkOKYv4C8z6jpsKk3y05uv3Xx9"
    "4zPoZK0JRtXX1cY1sfEVfAFNCPh8+ebRxnjVjT9DzcuwDms336pvaAhwdePDm8egkSM3j9KIPodWLjYY1VAg68YHMMdr3LZsRuDs"
    "sSdYt682vrz59s03BSygphe5Vw3hrRv/dvNtAc3+6ubvqH2xcfHm2zTwL6ixLzau4vfwzw3o4Ev499ONG05/ij7rEbAb/w+P/cbG"
    "FWgVqt787c1fQWUe+813YFthrbxoWFUV+/wKqhzBJalExcrSsKeXNz6DJQLahk1Zg//BlvhAsl6SulyLmt14HwqrNZIV3IXDL29U"
    "Ymlx0WnCl0q1fMDajT/D6D+HEjeclgsIW6BlnMMFmrkuU6ODwUqtCaJ9POXXgaiOyrpXN642gt5u/B7XGraFqOSr4qIoHlCDwnVb"
    "uKiWRTKDYVhcpzbsdSUXGgrJ3fgAql9HlgqjqEblmmJ+YC78TrSGnLMKnguDRmpcKyN0N/4Ko/4cj/bIMN2N/7lxCTcPuYR9mPU5"
    "rULqmooNkbobq0AeX2KTQDRwpPDwCjyVeMKgJb3mBVLxHJkihNcciyoYL7UCVHLzuD529ZBeEpRf4PSAa8HeIeM5pqi7Ete78Reo"
    "8QYLBmQgLKYFsfXrNNcjZp7Dgb5SWut6tC0uz77cDO5LMvvqxmc8FJ7XWmleteBfSWSvI/dFgXeBjg9tZwMsMPAM2oBmNYv6K7Co"
    "C0365cK/K5ao/3UIYlj2Tfv4Fa3iBZiG1nxqkMOj1nQIGoUVSUzmbcifLNlQgyi26xY5641G8GLFaFgWfspnVOs6V4eBjWFtP0ft"
    "BajrS8OvKjDHXon4oCifaC8E2al9FQb5aw991GCSC6IPdCLkfZXyyAtU9rehJdLNt5sDl/3qwQ2PeK7HMgNvvkh6y3XayKtwwi+T"
    "Pn7DOz3FRLw4Z1S2ScuS+uja8Aas3S1XvuhsrB8AzXoLKPhv4+hhzMB1XiOZ8aVRDXxgaLe/GwXtZ20cYHRDlW1KwCFxRHxjxHSN"
    "Uldu1aNLVZJrgaeUlKTCMHB7VHc3Xx8DWg1LdZmolNkVnEfcOrlxKEZ/gwpOVR+VTWwl9NoaHZPnmtJqdllLz6bGMTIhviA+cwR5"
    "+lrFKbu6NaBsIm41CE2JX9EUQLTDv9dg8L9Di6dyZHR4uQE+x5fg94u05lekhCE94yu9DYZequDclgpMes9nwIK/IAP2qlzez6XQ"
    "uF/h3aD63CB1Djgog/BA10cpi4ur0cBoFsEqXpeE/59/Izb2Fa3JRSWdlM0KitR/fgHH+xjtE+gFbIaghXuZSpJWfAwY3us3f2sd"
    "mSnBm1g+aPDV74pETBY4jOny/YQXt00SWHBS2Xnx1ypsFFp7onJWe+jXG9bifwFrfg1XaReK0y/5FLwjd+UIK9a48Edwi6wT8iW7"
    "ZoiMr/H5wS6vkyVj1CI2YOC4bRpj7qWr97g73H7ZRSOwuamnjBFWv10JXD0gX78eGLq1XSPD0Df+zSVh3O7XiLI/R4cYj9dQMzcx"
    "Cih9WAfu4doUTL2se9jUd9kIjTL9kFotz66r7SnVqgBjR1+VuPkmGdHoxtBOQg+gHY8RljuuToelINtaRR3GHftT3kNJ78dYpB+h"
    "gV6iHy6OBXxv2Dacg9/b7suNG2Ni4pv391f6fAH6k7u3OcR8nTJcIBhWV5W6LaUosnwQG43g9DXEyG0PgdcPEV1N0fZlFjTEBPHi"
    "8KGVNXRvOe2gVV1Qjuux+bTvvIrF2uOA9EdkXVZDm4TsjyEeN4XWH72/IUB98mp9pZXDNaauNced6MD2fRUqQfwbH5CdaxU3RvM9"
    "xPTDqllOED48eG0BywX6BynkdNGgsThTfEwvydXVFyZfQcXXSP18x74OaoT2h7W4LnX6o6zZqLZ+XUb9uyP2o/+lG/ELuo1xDm4x"
    "DYB0XX7lXPV48gFgr2TkkxFG7P3XVYkBkBJ9slNfJFXnCAC7co14zReS1ip0uLUhSQM2/sP2VzMjs93K1xpkEIBd4dsoMJHQs1G6"
    "/xuSUaB0ZQiqw3Xkq8hxPjf3u9LzVJVmgHbokvJMfooqgZqG2q67nG2AXClE4Mw0Sd2mQ++6zEHXRuZ8BJ2lNKFrQqpHJKklw/2M"
    "iHkN1RnYwrcdxlCXooCvWpRodDzzyrdZka5g4y9k3V7HwXpX2pu3QHu+L5c3++qIWQyke+TiECk6PK9B2atlrinsKQ3Lc6AGVGFZ"
    "1GQ8MF4vvEeu6LlJ6oOKu4EmaRDsy7taL1pFTgTQSL8kpYJplrTKN838K9IjyKsl6ZUh/8sN30X8SAkTQGE7Im80b7AZ6zQo1J0A"
    "3sXrEItRUinwtULhAl9Ip2G57WbJFYAVXqBgkiOWSBySZoGiP77wLlhFtgUSg/KSWquypSgZXwqGjX+T6jeImcvEIy77sjEQLZfv"
    "WUpZGZxyVx01xpeewQ7mqYkTaJCvYWhL0rqyiNebw2Hj30lJQbXqRvNUDmyt0l2jIc+LxaXw3mu6KR445qQUZ9Ik3UPhONiWFX57"
    "hfzSZTIeLxlE+d6WbHrXtrtoq9O/kyEsY6WGaNQd/eO7Oy3evXyozE0o9esGWSPAEALFAf2V9vWwvrEpN1PdkRWKu/GxbadalOyS"
    "aQGVYV8cAUU1yi1BquHnMsjIVPell3DupW7UJJgojIMjj1j2D081QVTOQSnsBbr5tjfdBKtT2n9/yeYobu4JGs51e0Ht/BMgQP/k"
    "y0Chv9c5KErHv5iKgob0GVly2vG1cX1IToqKSsKc9qsY7cfROrWpKjb+hEGBdONBDMXEOty494kr6F74S77Bf42sP3Vnw7ckyAGg"
    "X6aKjTXgwDJGA2dt3TfdfOfmb5XzsHiIG6S5aDCMcvaLm8dGSn1Bcu0Cm1FsZ16mqTjX98PyYHilxGdWpOdV5SgomanjZshQxxS1"
    "NzYqvirbt4LiZqpTZuC1D22iOXxO3gzST0+Q58wNEqxJooFcjjUjVkyv8JoYb8nFe5JOA8PkyLT80nFV3zBhDixR6QMQ8F+guL5q"
    "wAhNvlEEqSpdF3cl6wbwiy9oHd4gO/x6MSSKg3GNdL/IV2CkZ/xWSP7FjpCLgqyOT8muu0pq/EVfVg5puV6SF6U65vg+SdABCjDH"
    "2V02t7QXiJWvsdxT6pR0wMAyVV8hz9ARlD6bq3Q2+fC4Ip/TUiiJqk+YIiTajbdA6ypu3VVHwVP3dhgo+KZzXcolpEWtub1lyt9n"
    "qUD+T96jLU06IsWq4+Ai1iXFymUVvc9+PLnaF1mpdZeLrt6pNdoGlEjF2E68TjT3bV6H3P2SxITUj69k5MNnfAtGaj7o31/S1t+g"
    "4MDfChXwQTfw1/B+/RL5q8nH+ZntLvjKZd2o6HLICN0yURk0tekO/hi5Nm/+hsTm5/IW/kvla+F1JV8c359+A7KfgCEGx04QrbEB"
    "VooB1g5xOHd6+vqcb1wX7A26Li8AEOdgHcc1FKpXdVwmrQd8txUJUzbeU0MwUUaXiOO8RcAPEqmXjP/L7O07eCow0Pt6HU/+xydV"
    "oWtFLfolu0LOhtbadWR715l3OuwBlXFBjONLMlfWWEViplzULqx7npLP5WrBm+b3StyDLC3eKHNjfZjQhaLHgm/M15A3OFEzpZnK"
    "Ng0juGc5XTZ+xyagHBZfuhRCSpGrX5Ibi0eRkD/HPbtz1f75Kjt8/f7fe50N5h8h4xzBVptSxjO6G1uZW8Z3p+aEEGOuGdjKyyTf"
    "iGnZgQkuTAQ3tVkiGvZX2NdpRyz/5DczLU2DpaLNvkQOLL6soPs3HVB23XsPtXF9Fx04zzIXFhnLyCXeuYWJbUb2/4I5O44Xd2uT"
    "4CCqE+VMoU2KT/0chyTkvepRg7a5KsMzrpIHUOJA2Sy/Yi5bj1IQsRRkWlBX5Mrxumpu2C7P2rw5ZTerN28OTJavfMndVTJTfNlz"
    "YKOsKs2T6MBcruAaGaPpsoV8a5I9hzwEpCgrN40KNvhSBpJidDY2u7mUOkNvcoTB3pIlhw55ec3IKvxI+XYY683h5UDkch9Q+l1A"
    "L8iUPPxU6IK2MmVYECsHDZLxbPzZNMnxr69Jp/ZaXVYeJkPWQPBqT4qWTSboAbLDy9njLOCMKq7gVOz8h5Mu+BK9OPevyOYBcmqW"
    "v8cOS6MD68rjcjqf8mIdVVdgJq+PFVajscGV+X0KtxVu8P9dzPVTCEpkj7Edv2FUzasKmXuFt1ht7trw7D/kb61o+B+dD2hoWKYk"
    "qkvk89WxhVBQbGcxuVNw5BJec0y5AQ+OHG4KUnESCcmYDGYXV2vyCblRWzV5hWxskwXHwiC4ISmGKrBwXkB7g7RD9kDKUbUe2H5d"
    "W96hVbdam5fIf4vn0UR9CYvcW9LalEVVIeN3OW+RGpEglniJfUZHZMDbmgwXKcSgT5VsEFPX1hXubUajhnHiytdlD5T9WJYWDce6"
    "oMwUzioSUPler3EOJPcuHbs+Qlz8OGsERX1rrIRIDbHt0jZcI/51ww9DdtIr2GmT7Ni8qvRJ5fDH2kRKjSPdiqmVZFxDMajLC0//"
    "D2Kxn2qztkGOpYbLOeWLpKhLv+QJPC7h8XRahy1KyqSWbq3RUOhwXASxeMUOC5XyzL50A8W/lL6pOjb8bidzsiERlBqmHttaA8XD"
    "3E55WsrttDsORBaszAXltE5PrV9Jw6VumJYzOh0IFr++0Bsvk9Pj8k0jJ33TgfXr6eL6ybAucdPjUbcTpVFPjaguW9NL69cXu2Ec"
    "rcgUm0MSNT0dxuvXD2FWWepBrCSLjbMyybrR39/vhoWaQ9IwyZrr11fCih6HZlz6+58HIog7gZinzbKaaZRPSY5AVs6DXtDrwj+d"
    "ry/EX1841CRT0uMhrPMK5n8NumG/MA2TFelHwcrXF/LC6ripkPYn8WD9pC5SSJ6jNr8209E+zP23EuRfX8C09rPB398P0q8vdL++"
    "UJnbiGoA3S32wlL5UrbKTifs4DB8+Yx+HAcrXdgJVbdGk/t6DR/lsYhzWOKil9SMghUYXgwfujjOoemK1o+Fi0DMjWr5V9tbd2h6"
    "ohf37xHtKM6iuEOJgXMr67CDsTrg/OQktdkzSAe9qqREB4I0WihnJHoOnz4ZORnR7k6KT73xSQhWghS2kY5AVRIiqtAw/9BzQTcS"
    "i0T8XfNEk725Ds0WcwxZ5FmVZAh9WyvA7bKwm6tS3mw8f/9zEGfQWJAuqrlVphR6AdMvYvFFTMq4AiezafYgFhrFesMyBTljE+tX"
    "OuvXu+vXG+QHei5cag9yOLqL0UrYICPQS3Ds6kuXs1j2gSVW1eHTYv1W9f2QfD+yl8XgUBCvnxya5KdRcUNGsjgSUtRV4rcmm48s"
    "z1SJZz9ulMLnR1geuGcPU0lHC1Ftzp6nwyzoi2f21Cbq0ZzvQYHMzJwCb2IeXm86Dd1waBoe4thAbers6fPpTbijStMaGhWkSYKd"
    "YkcNcun8OE96QR4tFup4c+XoNUIJPBtVJMWRssAq48+Csz9cwjUM1k/2grqkNwdI3KdaJo6T5eYlj6SesuVF42w2cnZV7ZRFqruu"
    "BbFJW+zLVmM1OVKOmgNwmBKgr2BRzA54YEAPoHWBgEyVyLIz0jzl/rQ1aWhyM6oARVq4SySK7uT3C3BIZ1kZDARqenHYDhe3JtPM"
    "AZnsXSRalVrMA8yhG4MQLI6MBhOltTlidq+fJFr4+/tqze/rhDAvBV3ciHagBht8/T7sDSj/OKOWQCqzaCvthYsiWj8ZxeIAnXpF"
    "cBOh6CSLg3gQT4kg7VATsU2YeIqw6Q7wU0kaBWK9T5K6PAEqHT1UhHOIfDpeS/z9z1GvAzpBlIq/vx+uqIn2wpUo3gWy5EoMWmU7"
    "krVAkYthA2bpbXha5fXrdCY2k4TFv53PRXHUs3XgYalXZAVh86/KPp3WPQlWaCq8biMlV3kqhO7TLi+omhgv/3ykGVqzPCpOW0Sc"
    "dhtjZkxhwYU8Rh4OucVgAM5HHeXscDOf7F3Moq/fhxU7VJnwhPVDKNEJ42bpTV7C92uy6FC1Ojo8jUmhjZb40aALpI0q22zUjdIx"
    "s5WUmn0qTIHhRptLReKoICIiIxiOmeEtoEY0yjPCW2jVGpJXxGV/TdOIqOOk/Qm2DPHnDHkuAELBOkZRqE8PwhSOK001xkkJ4hwS"
    "u5h96jaZ/aMBH91Uto/h7Q/J7rGbKy4m/RXQ48vJPH5k/eDL3yF/1+6be5m042mjY2nAjwAzDWaTgpBOd7ETRkqoaC4lZ2E+SJun"
    "5AAZB9VWItEJgY39/f08SsupOMgg82fgeHFlfoB+QX/WDWgdX52tSraxN1+M4m60qG2mspx+SbLgoRk1VEHRD+KwGw3Jm/GSdouI"
    "eTglPZh51CBVxvp7wJO6+EqUkX0VWTHYD04eXJiemkBF7os9wVKYw652BluS6EL7bGZBkQBazpmmgHL6qE//HZULsRSy06AHh4vM"
    "JVZphuav+JH054gkRfFSm7FCLsosrApa4uvXv35f+nL8uSrIJyOXcMTUFF+vdRelvd8Lm6ahkONT1XDjGqWdoM5c5aom1YQiDeUv"
    "iEZLMOG4nZqklXhJTscVUzV5JJ4CzRU2ZxHORlfxg4rkEdKplyGtZI4buGGiiMcH89AbkB7QpbxtMLc4oySE4IYW16+LfP16r9hU"
    "s/wP+7++MAcSnUTLkLQPeuJd4wL1p3vQl2WkZ6Q16R32hEuwsWHH3E25eR0O8C2MuUooJnSQBWqzODzl3OgYudYgbUO5Kup/mkS8"
    "KRoOlPppkKGh0FFgOd3dDAyydedWqj7xwizTW4aqG1j/TCbRZrIrKAYIEvmQaLO+Il0inWj8LAqar2r7IXQbLedKYA9dgxwJ0jee"
    "UXlju1Q1ZkX4PBmB0ltMgmBowBNdGygvdF3Sg30BqAlYFOwTTd1usgNy2SzWJDmQ5rrqrzanwd4emHf4qBRM3pvMgC/tfMkLvl7r"
    "68er7LQFRIq+vAXmB524wC7rZiw4EM6mpBANSVJgyokfodS2T0BVOoL1Y/IS5SRsbXrvMxBAm1kQ5HlICiuPogcm5Pof8FIH5lIi"
    "9ShtkFHg6TAtZwzgjkbKGrAHNcgeHApNsA2yBPBdBSsMUDs0h3O8FABKnwZxaqn86I2gZ6rxDMRlzP/jpK750P57BiuDdDAM3/90"
    "gqwwBHsZ1n7mnmD594S9BHROMNLhf+RGQH2I3+hjI+augPOfA40XzgcokeiOIyHMvp0+fJviSqsQB3z1Hh+9H/gA93vwqcDF+wpk"
    "vx/NlB7LUCAd7SVfPxmQ4xv0nBk6iMikWRKAnRySSRaSIRjFU0aN4lCgjNiMpEMyGZSUkraD8ivPG6VHSnE0Ju4zDPw3eAm3FKK+"
    "O10MOsBSRIfs0jDH+wKtLEQ6qABmDuPPyZxh+YOuGnc+HbonTu8npPmUCKfxfdsU5h7BKhyK4jZuZUT2EO0rUAPuu+IZYnGQmo2b"
    "7SaLXEcA04iTbvIyaRpQil2w6TcAG/4j4IghbKJyHqGfRt2gzQVBF/Y6J8cF+nojYM4J0P317iK+xA4G/JXuPHqNFoN+ppyTdxfv"
    "/bjskxT1Njm5QCtYgFPE9qIisvUrnTD9RuG498D4VgK6Ieux9IFVLRgcuLIr3dASSzESTtSF/6ZdvlEQQcpBFuk9AF0XgnO6+qrQ"
    "MsNgJPrvXqBtHecSOErvGZaafXiKMSF/7QQLARDvoa4W6kCr9OWKLDvveDZgU9Aflt5reLSXv5KbK9osn60FPrObEaMyTKDtVgCe"
    "dxthiLOaopoTK0jubWCqeKmhp6ZvdmqQzHLceW6pp99I+PK8unFRHkSxEvRhqwoLsovqT1StB0xyC5HHfgdIS9S6MbYWRrz76/cL"
    "zR1IFjE+FD4KYDjrJ0HdQgLHY4AWQhZ06cICdSPbWKgCCHO4h+1GqoACFzwQXhzw+h/itgyD6pLTEw/kjA/+CwZlO2yO+j0U5DBp"
    "Uh9Hwvqqm12SkoPuQPrLNgfsLfv6YPFXAtFj1xFdF3VHwu6CRBcLQR6AljEAJWowhdpRCqIRLFsMqWgAzN0PxNkeUCva2ezH4n69"
    "BhoY25c9dKduEoS7fixZlJKlQ3Z+S+xBucIRSL55DMPZmvtdZg1lYC2cCmemFpx292IezQ1B0aqgKeMRuzuoWb5iJ0wDxakzWTDt"
    "LsLZTAN1zWQuf2vgsV+v6Zb+0WjYUvBAS2wXEWz5ToHa3CJMjCANaNTJ2xdv7JkJhHPQrBjkUINhNXvqh67KGInUxRpUA1Z1CGWx"
    "xnBwquwqKoIRmsFRdcel+rXAU3MlC3ZFYrlfXYip5YCuxZdiYM6iHel5d3GlNAxhh/aIzvr1v78PJhJuPxlJA3m0pVQJ2sHivYWM"
    "Pq6GZ8ayErHkgiMLBh6zRsESTcX4qdjueFTUpwwQVqG2sIEFeToWzvNpUOzVkHodJGc/AKGI3fxxGsRVmE28x9dXg0PuglXX+gKq"
    "gMsk93vbdr9XYwWawzHLMAu5gUMBl+yRDjIYPWwyqijOHd9W4CvtOJVixyAoyXdKcSvwvxxDLWTYhZaVFeE4dxsy6Q+2HhLTiuhI"
    "BCwU0JF3Vq/d+ejtO6vnyujIO6vv3lm9cWd17c5Hv7mzer6Mkbyz+v6dj17TdUeFSULFOx8dv7N6tAyWxFGtfnVn9RR1/TH0Ugeb"
    "vLN69c5HR++s/gkr4IjfubN6ZCiA8s7qRZr5B4LXQOBMsd8b/MXxJrDKO6tv3lk9C+MTuFrY3HFRGI6g/1yjlTraGHPpbxhGfAya"
    "m6Y1wb8qGh8Cy6waNbSKY8fdHjbqobhNfx8ORcHnX91ZPYPTWv2Evjrp67YRzvPO6lvUFFDMMdGs7zO0S2vFLeKSQHzn4ZcmAFF3"
    "g1aP4mSw/iqPA0Z0hLp9u2J+Lo7Ubm2N2oHPv1Lj/qBqw12kqd3IGdXOhzT/c+UWCtDIAv3W4lHvrL6Hx5iWEOjnb7AClUhUau4r"
    "tQ9XeXvsSgXNj1aPyfEyjRbm9Dosqw+cWlOwRsWj7s+pKlD9MxraSfrmVCPkqr0Al2l6l2m9PxyKXfUuR5MmanfL30YjQCstxTE+"
    "AWs0qCvQkh/X6i3hACzVjnzEZ8Ep52Jd6Vc+mbDsfyijXomGocBfRka+Us1VXhbDEq7SNN8vnnrN8z3ht7qhhqhYtQurtAar1Md5"
    "/4n2QWY1VRXhsmWiqUPN0qRh4H+kntZo2h/UAGiJf72rKBHr8OpcHAKmVW3/jSZ4kTkon6sr+iANR9aWWbSnmWFA28o5wOdjSkE4"
    "1wB4K48Q7x9tBsvbKzTVzxpAcam380x99bWKajbN4AgPuqqmLOj8XPPTEHiu3eNFmuvZoRjd5nVsAjZ1/KRcg9q1KzsHZAhsF0tj"
    "vQ/urF7XKoKkEQ/vqcDzwu9UVvIT0DeOY5PmCHoBvkZAPCiqT68X7Uta0XGl9QGPvypscfOuOnZHhyKBveJR+LhMERVcVbPpRMYc"
    "Sy122LSAUu8GEd9Xnka8YGJ7BYvaWQWy2CupvXX9iGO1g5eZcqkmfgUy4N06BLJXffTrROOAkz2625RH9DeGKNfpd1N+naJe7A3T"
    "l3wA5nI3I+GYQcngZRXEua/xJEyTgpSIY8RQzMmzgc3eAlsDb7YHe0yvOCkqxOFQ898lJ6J1Acn90FpyuIk0gd9TBvQf8Y+PVrcE"
    "CE2Og9+odT2qqGTNcOUzRPWfUan3ed3f5YF/QnU+3sy0aiHVhfNZptv7FVzNKyi5kBwvrxstsVZ23pWUQ1A7oAA+xO9rSnMOA7sh"
    "/mAL1WNCMeR3/Aawcz6oDbmp6LZBRvE3qr3GpozvCJ6iwfyJ+/pY9+VSvveo3iewbuLuv1Jy430xsh3D++Z4QWAP/m/BKqyzLsgh"
    "3iHd6Bz73HhbWb7e0A4S0xk7DE85K22Gd559aLCVem/+QFX1yRsTQ07VOpF4OUijeD6IdZWRYeTKr3ieDOdTrN9X6jSVA/I2Uw83"
    "L5iRDRHn2vqQdpE+vGbVP1an9z2PYtgMi17spXTSa3oYE6nuZQ/nSCK8J51zinpdrlKk13dtLr9adOG6UHflKZR1WINkd/M7leB3"
    "q9IxY5PJY9EMDa8klbRuqdszbF7W2ofDMfL2eCr7YI5Q9LeOCZ8foce3iI9cUT+/uzmEfSNVXHj9ej46UoyQfv2jHL9Seuoh+rWi"
    "zW5vCHR/uIhsCuevYmtGGSqqxl6IPw3opFpl2UahZj3mn1qoZiZ6gUfKAlBs0S7ZgBOqTsfOEHA3RPKmUghsegBDMgzY7bGD8ozi"
    "vg6zd9IO2EUrcw8U2pMquXM87mE2AsPKaaqWT0cDlXgZ+T90Lg0bkX4GXM8pXnjgJn8UykV91VKkP6h2MDdJaVDV5CdE4xcd+7PC"
    "S+XPdXBn9X9C2/5MB7QsR5VF9VpVxgPavVV1z/CV4hfM/o9UJUEoyO2huRDKcv4M+cNOWbdMFYkRvJ5vNpN52KyjXm2QLKF8Maou"
    "XNT6VCZPUDcqUo2Rt+VGEDkN12ZWIKJlzWhVmc4f6tvND7Yk3YIxraXwcF38LEWPslHI6sB5ZcMrhgEffq+/Y/59nEuzuDvqYS81"
    "ORoKFwKS29emanBXXTlu5T1DTcoGmvY73j1qnryBlu8aO8d5/5ELTvPCNk3mYM/A18KQnA5mDESDVTZOTZ4HewDVJlKTlA+ea40m"
    "iR+K867wJVZkgSBr9rgeOhPA+dpsEIWLKDpjR41z6iqR/R+0xjt6tggaw3uOIVGOtRktb4Ru0vAWbfuXWm6WRkJdixid4px9UCtz"
    "SpTv8a6x5lKbX6JcSzmXrD69+SaUxbGmxVJxqG7+CRP6gbU+9OegKMSHlC5b/FkphkSZXCPyf6txpopmzWlD63xNAgu/3tUki8Uo"
    "kTOyj6tcx5fqohCoU1xkJ+6mPgVGkeI/UXfrv7EcByXSHy85RkFpLIqhomZuAineYwF9Z/W6doed95iH42TWKA+jwkfhG41nDOVE"
    "HPbFVYN0HIVF8l+fV7RY1aMVMs38l9paLabusMjfA4cp+/Q9x7kyqYdSO9l9/p6nNftYF9J9eK/7vHk/bCtuyHBrc4KoI3Beaztn"
    "tCXDMpCdMX9yjBlo2ptApOIqxl09N7MIHWf2IH9cwTkNzzc3WMZEdfOOeMvoFCRetlbMRkK84aRWP7HGkLwkvhqiwLreo2G53lxP"
    "upJyGMp/0IqeK4Sq3ssUJqQRrmHTOBrUZt7nORlW8Q6vOCu+Z1Q07qoTRdOQ5ejIC3k7I+lN+4HqsqLwSMuJUexxj5QehQ7XZbZY"
    "yf3L56IQRzEsX0ohFsREEg+VhuNmVGGrXfm6LVfFuzri9SjbQ8Z98QcaluMqsNOt1BtihQwsRLZvkw/kQ+ucVaViKciCq9aF0h8N"
    "17knKVooSOcY0STuxgfqxvMGk7OJlL2szBqWWZe1wcD8/6pf3zGOvc2leFE9v0/jWWNn/ao6fjeIpRo7xPVjn7P0nHfV/Ng6/6Mn"
    "8pkdCX/yZYihabJz5LzF3O6XbDE0/K/MUhKPOmPfJa1ymL+oCSLCTZ0RrDg4kTtXjXpJipxzaKb8IeavK9n5l+KBLDhHLD3uXcvZ"
    "7b1Vr1LIZemi0/u+yVTz/2+fd/u2NEuOYiyK71lM5m3h8zvKZaZxqileNeE3muc7aw/q1F+lDqBvZ80KGgfTGf+Ssgv4Yvly9z7J"
    "xQNDPj6t7kHOqb2/qmOUz9NCXWW+K5SKvkb0R74m5UO8rBxwV/0bcVkdhhtCuUUuKoHwN9wAE3l+jrflVC2pfqKa+BV19CcNO1ql"
    "z6e0ai43nS+Y2WX2Rz04a9e0tPxHZg3S6u1lkuxXFCv5Ss/F3IGYVVmjY3rGUW+vGeGrPAM31E0uRzVJcj6uHVpX9BHT/IMvlz46"
    "Zk6ZKmJ6+puMBS6v5F1NWKQHe9m50VdB0mrKBiiCI32P/Rtl77yckk/r/2ZkOaJBastY2sxn9b4cE2W1bJifycvQLTXdWJB1Cp4M"
    "5bym5Nspm4neqFzVrUyuNNwb+bY9rtfEEA9VrdfsiPaalaJ6CiS0lcmZ7qyeAANdxxo6Ik2KqveIq+qj8nGBD8iV+n1dYd8FhSv0"
    "1MX58TF0gk1mebpv9QO9VP4sUlVD38qMUvakp3cXbxc5wZRzEM7RQfiboppVP6RLS4Lq3FMF31Xdrtku+G9mfqr6ZeRjptHjzJaO"
    "WhoSHraTwnOraCa/SzhhgjQO725owrthuQHufrarUe869JXQ5u4s/IFxW5Q+yxuM7nTAs2JJ/K6KCJGXlDpC58NiEZeVHNP+OMf3"
    "A7P/tfJar2lGfI7k20UPJL7IYyoydpVd+UMdhBUpvYbcOnhTfFl3/8caXIJUBg4ca578q9CljqMqWd4O2rZJerCCbaGG/xvN852V"
    "LZ/LcTOINdB6zBkx5CY/MV1xNPPHtRTULPuYHcr/R5Z4pUG4GAqm8St88+P3L9TlKqPNW1MG0pqwTJQj7Gasy19mRbee01fzNR7U"
    "MfOaEUPk87BaqWXpIIHzys+76uCJbFOr+eINS5DmDYY14ks1Y2dMq0LleBfeSqdWPmdDcqvV4LDKsRd3J+2aN9z5jGX0crDJ1aqk"
    "LOZkOXzmmvYOnjc1+W7nXY/FXJPIbaTR/KNTvTUOQkda36748U7NH0+pQGJJBau+mHnbQ1oM+y/C7kpmWwFJ6GSSc8PJLjoxxr7U"
    "chX07c8zV4UUqMoTUp2BroAYrmxgeEK6KoSsB6pwzr1fb5KwroDnHdZobRa7qvjZOnhmWZmoi92ozXrH2qonzu/uZr+zRyVqIT48"
    "wfclkI3WQOqT5+3biFX+7g8c5ahhb1rQ3qOEeazlFkclDXZ1iVHp8jUzr0QrVeANHZbsoMd8WQscoE2jzHyFCUlsucrhYAf1XWaJ"
    "+QcdbupEOo2Tv0+GTNhTkb6IBrlPikn97MDloRHnten9bN+IA54v5vezyPs1Jx67OtmfDtdtnu9vyGo4JDk0BWAhyOKUUulNhq0t"
    "TQdYDRTxjsU5CQ3xZ8W7dsdiOmodwHf9umcdEOf/a+/dlhy5rkPBX0myRQIQgSwgca2q7uZpslsirSbZw2rKnmj2YSQSCSBZQCaY"
    "mUBVsdQRlijKss6Z4/DxRMzDPPhICokijyiapu4xEfPQP2C/Nd8m/APHnzBrrX3JvfOGrOoLi462zK5E5r7vtdd9rf2osw6Kif6z"
    "8DLgJ+uzM8Vo/1/VQrUxW6E3yWQrfAmTSU7sbK7C2+uZHWUzFN6WF1aeMTfhgX1iZ9MSvupPAt+NPLssG+HrQexNvUNbXK1ZkoLw"
    "NXe55llgt+QZfMldrJcG3sjt681XySWYVI4xFyde4Vs5VWBS1/ZnsyC2z5MLUBkA7pOBdy+7E88+S4K/dBuRu3Aj26uSoO+2N7EP"
    "qerKDZeeH9s2JmUP47WEpVQSvqSGY8fwP78w015Scg5bssjLp3fLXY7d0Ivt+Vqkci3IpnfdXQWRFxtQXGktJ5XeLde3QwACXy+a"
    "Ylyve3GwsA/z8uVd9yI3Xr+79rbmyDtwJ7DzxsSLPf9de10pKd51N7Y9TG1P09maCY8XX4lJVcp7xyuljsP2THd/sV4u7LkxsfHy"
    "0bcOrufnt2Ol8jPbHQBErKOibHa38ZyIi/XULHa33cPozAnsrmG2fwQIBH44MfJS5Jwboqloxfx0b3pHNmZ+PnQBJmcZsFShMZ2C"
    "7lZqmzKZ595azUJ74hoSrebmaXszgDNz6AL8rn04iHIMhUnm6GIHj+VNDsUCb08qx6sBcJ0wjIFnX1KLrenkXrFh1edGWDDa0gxy"
    "B/ZiEtBdgYbnexUSxrEKYztcV8wTdxsQ8gIvb50E+fnhDpJPBa+35IVjPQCYaNMuSQpXsUICT6xC6vCXJIFj5XXcUp7+jR9JxJUz"
    "ewyjKk3z9up1wz5c+6VJ3QSi3jEypyE3k9urAIHKLpVkahMtTzQEnZ+bLaECqdJV0rAVdFSaeE3U4dcFRCVp1m4llFbbqkxyNaWg"
    "DgP5udReWh/axsLduIuyzGlq74wInidBWpocN413FbJQOS9alljrDWXpp7Zi+mlJnRO9J7XVM6U9+44Xeks+KGSSIi9KUJaa3YwK"
    "Ps6cZrzzQ9ewiZ7tw2G05Z2FEW6nvRzbc3wJhehQmY8lSdm1wn7hwLi4UDG/mgQ+Hgb+1AuXkisvSC72F2KFl2OAY76JX9eEYq/Y"
    "/oltFKZl+g6glUODQZbCdyNdODSW7sKbA10UIGdHwF6e2E1jYS/WxqEKjl68TsABexrbRxzIvybZvDgTNwmWK1fn5UzjL4j94jO2"
    "VyCirBHA8AYaf7YvZk1nYLn2nfUCV4BuYRRQaE/oEmgX2oEWfS63fuVJthKst9xWlcnCaqmc/Fl8EdnvMyTPes2O1oc4DL6UvMwJ"
    "CjUbe4FKhuo5smRjHDbTrZwzD5ZGrhgoIMTTxrLzolPpVEaraz4yp2uEmMIEVhPYDIYtjWtC6t2asorxozGJuM76cL06V3qqTCum"
    "cZsrAM6ZfiqnxeveeB2vET0/XIKpPHZEborYCyYKm1XSRN3SNA6HCfksrJHGmFXTPwluRTtuuRmeOBVaoiJIlCzP6MRrsBUneDfP"
    "kcIpfRTVkslJMh8uT1MJsn2o9EvF7W7JqwTA6okpZxMo0dfCzEnXvSj5/gRzJF0DAYjwBEwR+p+AzOQB130ECyAiD/c5NKDq6xCv"
    "w4tsHwgHAPkKBj2vnufoLeCqlBayGY2uSWksncno2mqhq360XEZw9NYwElu7P0lLY4R3lW2AsYuKMhZdQxS8NU/RLdt3Fwxdb0lL"
    "JNQua6YiqZB96Lo9je1QU74W5xu6xkrBzizxkm67NKXQd4KJa6AGNJHSH3ECoZfsGaHP2F7H8EdobjhgEUezsD1iXUgskpJfSQqg"
    "28CWHKLiitQ6pal/3iKSiItRkudHLFmidKmc3ed2sGqtV4ip8XbJqul8eC0xqm3pexI2SuunNGFPUkfrpUqGHkWhVCUzj6ALNKet"
    "mXhgXBNgcREW5jBAqfHLT8Ij2k50dWfJsHNbGhoAG1F3iUB7prw6B2ij4TYHvZlqSXTedIFz4/VJ6bwlec41OBPqpAuy5dwk8SlW"
    "zF55mXFecsMFnO9onXCGaiKcA92GoifA4R8VfXxuxpvbGWtMlcQ2Wi3TSCCjJIPNS5pVpErmGg4ERKeofeKj9Wnp2WkINS2lrlhi"
    "pPJMNGx3gV98dw077Kfg5HwZZ7jemhNhTenBeJDzJ47hTeepUnThIKV7uynVbuV5YKgcG7mm/C5sTnEUesUOZ3Y6u0sKPFLe0aQS"
    "lMaGskwut+xDF2EAlS95yVpALJGf8pO0UF9CPN+ei+XaCiT3OVuKE/vQ83NzrHxHVx6l0qm8BPNeZFOnvPGdvGQp/K1Mj6Kd8FRW"
    "FPiGPOmWTCiilMGPBhwOG0mwX5r05BZeSkhWkyef3OQAmHJjhQNgujrPXmE/79pL0+DmnELQN7dnJMlpPpue5F2O56tmJbkFbDZp"
    "Xr2As4WV0pB820a7xpLcCBSrxXlzjBB025ypNkhlwOykgunP5hB5DVm4vHwhcGZna5AuJQYtTBXCIQy6ipml+YlkBbmOEsfEXQam"
    "kdjw0RhqILWcree2vAH7odJ63FrY8TQIl4YgEnDOCXRWcDrWh1ynEAeHQV46juvrw8SK9nVJwnHgRbG7RGvHu0QOpRI9coFGruf+"
    "ib0H0Bp7Uzx/ZMzBETUNRL5APBEcuJG2SXJCQrP5KgolMiMLXBgwv165Lr7aVXqsKSVew7NPkiVw4DhKJBreYTIPEv6YWwwfFsM2"
    "KLgmHMjXJLUDTASoPKo+Dv1gEcw8Y7wInENnbnuJuQOoDa6JsRLogBReKPqyT7g2gBViaGfsRT6AgdtyguXSDR3X/OoTJhy4YyA1"
    "6EYhdCrGbBGM7UVTDPfQXpIo7wAZWoE4DeB7aPjuDHAdbfeRt7BP7Ln5GFIWvMQ6W7kTGCOtKizpCfAfHLQO3RXTUi09wQ8gh25e"
    "pDwEt4EAkGnHXazDNXAoa98jSYTpOxijEsE0FNLBFHJZz5ZEEjEff1IALkxwATdPUOGSgDtzQzuxnWoC4JMK52eSycIde6jMBjLv"
    "STTEXnK4FeI6GQF0nYUoCOMOzSccir8Vrx66XFGIRostONYsC45Penqc4fB8sHzw15pCL2rAvzHzAsC2zG3B7UJq14Z8ISPXUzOW"
    "VOBEod1MQUi2kH12dnCT+WJ0+dqYjy/WvEibYRpbdRLmYw0Q/wtulE61CajT9XGAyEXD0/pdeLL9Faybh/plZOrN0ihtKUYl0n9B"
    "FLaqO8gNuaa1gRVbR6I9QOWLdV6AtXxfKbA6Wk/Q2I/84JnCplEOg3NhCzWYB5gDRuWbDxUUzfV3NCaOxA1AkuvEKGSeJar5NjLB"
    "E49IHFAH228aDnAXxsKeCeJQFqP8HVENxhJu3LAsIvk2Xwbvfc8/TGS8cwYe30YF62It6AawRzhuaNZ4WYwfTq8fe2alYGFGnzJm"
    "VjU4OJmr8NFIhwFfkzBSHPnL1cfcgekRxvcq9u5IeI4DuxK5EYMPBjLwbh2vo2T9SwJyr/P6X3WsbY4lH3AP6QqMjhHZyxWcgS6x"
    "bDGTx0irZDMHggRZCjnPzAbE3kazTUkAbLKz+TGvqkNo4vpfHNma+IAqpbeHsWrdKFEB1cJUlU7ViIKyaNREQapZTlMxporquDS4"
    "lBuWFIeZRxxWSgMRG7+C/cZTkPjfTCS7hjSLURTzicaHZvxnFDFV+tcyki92izk8ocMfAD9jgeEgAwUzzxjDyVCc8IRVCeq5wjJT"
    "UQFMhCIRL+1EqwVg3kIHJDjMkVsUhHlNtbgX2HLF4kgzazroUrF46l5XuY781cMs07NWHKJL4inJqwNREek3VcPe4wifVH1Iki5N"
    "45X1mNxJJly1yWFvhaIuoANJEnJ9ZB51UKPm+EwspEuqshx/UwxJXMWZkMRX/fufOl6QE5Jow/bkBSXeeG/trdzzxSXeWGejEm8F"
    "IbDs6/ufRNvDEh37/kf3f+dGW0MTX7bD0IXd4SELW8ITX3f9+XopghOpk58D6fP0+LryKEXRBotRzG1hS6wia4GwWFjc+9ZoRTkQ"
    "2kA0Ga8C2GREW/YsCM8UtZhqywl8Z7G+/ymGU6aGVxi9yGe1ciceIG3URwDicnPDFg/cJeCEmRfFwDEVhiyyUtF6EdsTXiwVW3dt"
    "40XBtkjF+18A6guSKQWF0YoH9ntrN10wxYq86b7rejigvGjFa8ABbuS3Et7ixtKw/fs/XXgCr1cIVFzMgTdFsiymVCleUdSKcG6V"
    "AxZZrdQ5qRi4+F17EYSGWxK0SCXOE7OItrC8gMXjODhzxOINgM/Qvf8RP4CGj+d44k4BuU6CothFWalq+KIAcgPatX3H9UIJyekY"
    "RnVTkz08UPbtYSIYUbMJ+NfdErz4MhLsiC0F0JmJvvfboxi1+gyZVItfvBXe/2TpIdOpWOMrRC0CuChBrMUhi68Hm6AgADE/ZJHz"
    "ngm/88hDFm+unVDroSRacXvZdKBiZDt24UAKohTtJPCvNFCR26QNQPAAf/a2MMUJEZTY3haqyDH1jqEBfW6g4puuwwh/WD1ekTUP"
    "8j3H0lFJyCKNIFO0Yrwin4etUoOtAYui0hrE7vs/jT0nKI1aJCILW5CiBjlhi6JkQgHyIxavu9F4EUAZWFPGRpRHLlK7oSCH54xb"
    "zBDnJuqTBHWoHLqYptxaK7lxi+qi6cdHoZR6J0qTZwpavOFvPDgrx3BolsgSGW4E/2RbSwo/zsBFZRwrtHkGhiuI2j6qJe//1HBC"
    "d0KbyqDRBmBkNR5PAONBeadwjmCzDMIhpF1hLLfIEgKS5f1PfEck6SgIaGRMCZ0XDuVcFPq6BjUeBGxxaPw+EE0XJieC4G7jBJEF"
    "Q2iC4yx4ctzvjRvCnm8YkwawAPsPEEAQGkUcLDOQYdhj2zsOvk7BjG8oo6f8KMD8eKGtcnvTwJMcn2m8jq/YSviURwZlqH3DXSAE"
    "AifjEJgCcvCM99YocAJIUiwFcngcKAUHGT50bGN6S1+7/6nvLYPqcY0MJS63VWNWVLVUTkxjwiufOazxujfzAExBMEy2g5fboAAk"
    "yGO1uMakNQanWhPnDGp8QxyPDfqNIOBn95W9JnqesMOp6MZv2SCoLosDG4H9dNeFLGhhVKPnR2sQwTwpTJ8vrFFtBqMQpa7goUIb"
    "9VZfhzMCzP9PQy942OBGjWmhU2kLBCYE54phjdQSb2BLRKOGLc8QzsiZGO2s5QY0MioE7N2xKFcezsjKez4H8/PEMuadP7W01vS5"
    "gxnPimwfKsLxjJ1tCXt8OVjhpruaZK+FPrIShbGP9FnAyxOMfTxYc7HKuP8xelrF7syj1GGLQAl+pOWYA+GKXH+Obk14hhLHxe1h"
    "j9cWsRuimIX1s0GPLyeCXV7UowN83CbIj3u8sVyFbmQXBj1izOPEnrjlUY8Jlq4Q/+hhAOTETeP3LdGQr0DJ+1+EIJJhXW7ZiyoE"
    "Rd6EiiQoM1VvtCUs8jVWCoEahge75aoa+PzoyJfvfzHxZjQwAIaNJ4jEIw6RfDlYAuDE3mLuEhlbeP5hSkVk4AiWQAKAfs5sGH64"
    "PUjSPrbZyLnWqDRO8jY6Es/pzKsLkxsuieqeSF/2yvGSt0JvSQglRCXDrHLE5JuseJQa4NbISdadpqItDZvkuomcXqpETip6rSqR"
    "k1xwSi1GSfDkmy4zpSEbYJcGTr5+/89LN1Q0hecJn2QV0U4Q28CERMY8eNc9R/jk7WACzWAUHm8RRpU0VTWE0mNGNhC9tkRPwi5o"
    "StLyIMrvgswWa2a6vCBKMipMSGgO8qIoX04ZNtKBlOy7F5aHUaYNRNVDKdM1TYNgpSSSMjXiSrGUrwv6vwoApZA1zOETM2xNJa1H"
    "VH43cO5/IoquK0VTJpCyIaBP4OV8oZSMogsFOs7BBuzqBSSO3v8fktM5f0TlteL27Tz5JKUifD1RC5ZHVh5AS8IUKRX0xY0pzjG3"
    "FPNKAjsJoKR8HVWlZcXQSgc4pUQNpFjy1AjL6+nv+WGWaveKzbUs1PK2uzQcFzbyfTs3yPJlruUK82IsX0Yb0kJhRs8YZnkrDBLk"
    "oEdZ3gK+cHz/Yz/aEmeZlDPYkUFaH6xLoyy/7SEHaX9FcZZvLY0Z0lcUFQDQoYs57FRkGm9EwDeT2Sky6EhEwRKV/dpZqBBpqXeQ"
    "DbKk7s4UZnkjcgJgtVAWDe9/GmTwX0moZR7+E6YSzQ5z3uDLa2PSDdqSuzfQ0I90PCiJvwQGEg62hGotBPOaf//PfuKbUhiA+ZK7"
    "bG081Lzd/x9PKPYSoYG0xsvAl+IC1xWiVDUBPp2Yt9C1F48kDvOtpU3BVzZGX9kKh0ByhB0euhgQgj8ougYNWqQWWQTvqvlhktDM"
    "g/VKGn6/LpGZbxgRRR3axnTtE4XCCbMVIdaVWwaksQxDEAEWSdHBCQ/FINpj0uet7v905vnaagpzkS3f0DIyyUWQyd+50dcsWvPi"
    "rdxjjeB8GWXeCaK2JUjBgLnXOD+b0DefjQtn01eFTPKFWOvS0wUO4bymDWgdoWerwwI4bTWCkzbBITSFvO5axyOoRgWmx/U3wWLj"
    "MlLlerSvvju7/4WDRHCCltjl/Y9DkmEWbhze/63vOcEFCOwE+oFiFWmMZEinDyQukOMnkPVnLuo0Q4/w4v1P0aHfJWezBCQfbVTn"
    "a2vyKgD8i9qeCAcFPc/spXIUMAMbiMOqEfVihHPeRKqB+75c+6QWIPsrnaGlgVQNAGruOh4JlaSQd9dRQnm4uERVU9LQEwjpvBap"
    "S0xHOxFoIpSY8Jgn+uEo8pZ0EKSf4/2PVXn0SUV3kuTjRUDN4R97gQs5wcHT7wTLws8gJOQl9SlPOpDz4dFrafQmaz5YP87YTa4D"
    "FMPVgjeRAHLqVSl+U+oIlFFfyPDN9KRxd4QGj5t87H1jQ9OJgrEr16ArVuVxxm3m6U1Mo6r24/HGbr7pTtxUe2/weE1AFsgFkfeO"
    "ywwrmBiDWaJBPnBjojvlIZw54lmiiwjLYzozOovcyE4GpEAoHcwopzQO75imOS/IU/tWKdDzXRB/YC3QJ0Kz8VQJ9nwrWtNasVV0"
    "fRRL4UwGDxfseU2gdVxfxYU9WPN+jpE1PlPA5xtOALLzmuynYRg0YceRffaDjUbMy4I+b4RMNsaQT0AbpUGfBB2UUjdOzKTnjflE"
    "xoRyCwLGhh1CjcdtffSS4kzcanGfTGeXtkirYZ9sti45r2QCPiWcFAd8kqo769f1aII+pasHg1s4vMDJoM8CU5ojoCBUM+ux402S"
    "PSiJ+7zFm/ClluYrDP1UvR1M49psjXuL+9EBpqeLZkXi21yDO0Nzjz+JaQtc/rTozwPbEba9/OjPBB3kRn8yz6RQC6Qojf3k/hWp"
    "GtvjP1lHbjrWonL4J+8300BpDKjU35aFgN7SgwiKY0CZ+W2KrkXS/+fRBoG+gaQCXSkYJEzcMfPCVP2VDO6zytkJVnLhjV0FZz+p"
    "kFA5JkLpQJMTDySuCKNxheqIZXioK10fBb07a1gox4Bi8sRYRWtEAMH5g0OLoi4Q9EhnnXVY1qJE0Y5eFB/6mmoDL44PFc7xKaty"
    "OlD0AMU/0vhHjyxItHD2qhd6SbgouaDAJkQr14/sxxormvjcMAoiOjWNb9kLkoEQsTKFayY8VPUjetTxoSU+5sXOvPfu7b/tv+0f"
    "ofx+ZN689vq3D67cuVOzw1qzJiI3a3ebd2quD29u+DNAgXN6McUi3wIyff8j4CDo1cSFV9fddRw5rIwbYaVoZd//PFjQm3ANb/7l"
    "f/zrB//6/X/9/r/8+V/++C9/ovcxtnb7/v8THt7/yKU3cw/e0J2j/6+4jv6X/98v/pq+eRP49pI9t4G7lRdd0pdVDF+SKNPa3bsw"
    "vzrqQWMgbvXG6du+AWsSGphr2LhiLALHXhzEQWjPXHPmxq8CO1+v4cdaw/je9wxciX2s402N+jN8mV7tjF5/5/odLHXXeP551tYz"
    "V65Q6YZoWlZVFhd7xMtSxCgA2q8AmnVIpjbFw40Fpi6NqRSwZWKooiK8mnghf2Nc4f0aLxq1MF7UjD2jtoiVUWulGkBC8eoVOYKl"
    "vYKWcibWNK69CV927rz99ro9aLdb9Hc6vbsj6x66JxEUeWP8ruvEJv6qQ3MNc+qhw1iy6oeNU94ttGmi9ASv9o17DRPj0ZJydnOc"
    "lBybC9efxXOQMm3+iFVk5wDoTgy9n96jV9lBBOEN25nro6BdTMbQYK3cObwLDUEteND6CI/hve8eGW+6sxvHq3qt/uLlZ2BBkiUR"
    "i9Kov7hXM16gJTGhpdzJH5qhu1rYjlvfuWN+84UX//M3Tu/VG9+DBu9iS3d3Zk2jhk/feL7G1ufdwPPrte/Btr1g1KCPgs5rUA8A"
    "lsYtOgYWuh41DAJ4Dr6R2H0j2mevcZK4iJEZAzGsN/aT0mxl4rtJHTn6uGnIr0oNubBRI9NRpo3wuCmHWl8ma4S7sLyLR28pt+Ke"
    "copiBPw41KcaHXqrug+TpQkhQPumH0zc2ycrl0C/C6fDN9GF349fx8sE9gx/X3T5zAq7q69MZ4HJW2I80vJHvXYHk722/PhuM3JC"
    "bxU3o/hk4dYauEPaKKbeMcah0kCSVeFj0w4eW/iNHCeweGu3aRzR1OobdVGPCLFsGmpJPLDJwqj9X4vjMKq7cgCAEHG158ECED9C"
    "SezFMPYm4gLPbi3ssQt4OXtW7AZvIBkpoUdsH2+vcXGN9DdQZ1/UwYFvxHYks9In5JqRVh3mL5bU0HZeTvDIXhzWwyCItQXGF6nd"
    "xq7FblB5sdey/WxFHFUntUtyRVkjypk5UvG2E7p27N4OXfcvYYSA+bB400BA+xahQvPglTf+8p0bN2+8duP128b3Ml9u3/ir203D"
    "Xy8WaidiFEdzDxiLet3HhTwyfZgVNlBvNHCeOBM/M/8EFjF8JXKTqfhike9JEhBwLPfaGrUEgf/GmOWmSuABqH4sQAKfsxCzTCAG"
    "R7Q0YzGamgPjn6AfLKCxpWlPJu4Exx/JRnBfE+Ch4WbbAA7GgQXDuNNaMj8oY4cAhluq2wLMIlaXLUW6sgC6FCKNoFRclzBHUCj3"
    "fhxMTkT9ZWAGbOn0703jVK7BHpwFPOvRehwDwIif2vzEy2TUmTcMevYqHnD1NOHS6KMXE+SQIj/CTt3YwAMO2/UBHGrX33gNOW18"
    "F4BYC1wYq4vN32sQ+Xi2aTxrrwB9RtGze8az3zwdB8etCDOYzfbGQQijbMGb/daROz704lZsr1pzbzZfwH9xywmAWd0j3Q/D1TDi"
    "PTxMtPStlm9vTvYudSadcbe7z39be5cs2+r3hvhiBuuwd2m66wz6Y/EbCkwtu9N19lkjsWsvoJGhDdX2+W8o056MxiOqtPL8w71L"
    "7mg4cgb4m35altXu2rwJxw6xm8nUnvawxBJ2BF4MJgN71McXC89398LZ2K63m/g/sz1q8LqoEGgd2eFyDwvZIb1A2bXeGbQn7qwJ"
    "wx9bvYnRfg4eh3a37xjdETy709F0PDGG9DwajSYjo9NuP6e1u1qsi9vt2ta4P6R2e7Y1HXSNfh+eoYvpsCfbgiWfx8tFE0HjdAnn"
    "w/P32vsrAAbcwvb+3MWt2sPi+0v7uHXkTeI5+xkAzpgugqPW8d7cg2OObX3zdOn5vFAbflOzUwCi1tReeouTvRZAy8JtRSfosgBy"
    "0cG3jGuhPfYckpIO3FngGm+9Cj9u2/NgaTcpPUxgfAdE/qRgBBDTgpPnTffHtnM4C4O1jzvUdt3pcJ+BFaC6Om1mYx/YZ5fO9h76"
    "7oReLOGRRhYtAeTmOF1Mh2cvPDtyJzD2SzDUU2W+yfT7Vnt1nJ3/vlg/Uqnt40qoy0f6CBxF6C7IAUMsMxyROA6We6MetKpMiE1B"
    "QlBD+dYC1AC4FA/uHiA4Gq85nhFEnOY3gZ8aWGwWehM4BsenckDUwr7nA4XGzQcuFLBNy0VsEO35IG/tByvb8eKTPbPbV0fhLUGQ"
    "ykAgnQSr32+K/8xOr2F0VsdN5azj70YzXXWXYLd6A+pgAO24e/3B6tjAfzLbpW/O+wAaE/eYgNQETs91/dPsBolSneREGB3YJQNb"
    "hJo73zTmLqDG0PjmDrQzn5xiTp6FfbI3XbjH+wBLM7+FeS2jPQeF9HD/3XUUe9OTlsMQ6x5MxnFbYzc+ghHIXjoW9EEdjWDkxeOy"
    "aNthTbZ3PLNXe7s0aHMRzAIO2D1cGQ6k9MyRNu7HOtrrA9hqJ2w63Q9I9GpNvXjPwSOwTyh/bgO7DqtjsTEbKjbsWA05TmPM0AFt"
    "VmcIPS7cGKENFwKnbvbhHTvCl6xuZ9od0JBBRq00xUHeEULC0RCN4hz0WVoWLjJf+iFf+X1lmF25MHsAdEYULLyJkQVSq98QMBEG"
    "HCLgKQeu9P6pO4FNBC7RVhWBuiOXddBudtvNEaysZTW0/emMO4D1JdIeDdiG03i85UzFZipmymypWGlyNpItmJMgjpLZ2GNYCCCF"
    "+wJ90WZOEYWE1HZ7X9uxNOgru9ZXxkm9GB4faz+Bz/428MzuCG2I1qwZ+GIVBpn2ujrwIKiwDR1jumHHRYv0hG0svOHkshUHKzqw"
    "6V1VoapDO0j/WLknOr39QOXVmeHlMAuFxlvt54xd+M+OjVH/OaOLVH407jvTARJ8WohOd7e5azWt3gDWod8wuhb/AODTIwhqN4yB"
    "9VwWCXe6fcFB2Fa7CQxXZ2qNjAF2YvU6jsVkPw1CRxwpMgjtt2H9mwOE0FHOwSs9RYDq77EFNszFeKGiC4QASYl2rQzq6DEwoqr2"
    "MlaqEm6jn0cMmEbttqAIiLIArWOJQgwzBp4Al4mg1dK7MaB/X+nLGqT6GkJfybD7sm4YHD0cvUhG4TjqOg2yaLWjLV1fG9+gTVQQ"
    "hJbVaQHurLBv3UbqAIwU+O8LyE9h1dQyyQlFLgyFtUbHC6pP7Gju5nbcb4it7LC9HLENij0HxPPiJcYXLZJoaFtH+vAsokS46ZKL"
    "M3uZc6owed2e2q1heg7HNERfeCF6xo7hzAC1tLRtUWvHR6fpvqhaZ1/hsPeP5jAV2mQXGLVwaS8StvQohEnZ/skR4D93/whWszUO"
    "Xftwj/5t4Qu9QwbIGu5XJAHb95akL2AcITPZQ5f0Exr6T4fuyTS0l+iYBxDink7DYHmaFKMnwHbuX9XbjXtxkP+J5JJ7DOu+t4ah"
    "GTax7hFDu/Aj0jeUNpGmiv/QRuJRNgaS5WMQhL/Lma9ETFjE4T3eGZ6t+DT5FMYL/klsbve5/eyAkgqA/NZLv4hdGeoUh1aWn7VE"
    "CkM+sC15Itvq9toEqEKc4QMyTEdSzYFCNgdnp5s9Kzny5kA/9Ix2IG7HgyemjkLFPikn9EkqaFFQ10kYrFrMaABAtg7rcAgaYg4p"
    "XMpPYQ62gsJ7CBobl+adAFPk2Au3bu72ODMWuQoAzS1TJQud3WKyQPwW8eFthSOl1SdsCaxAFlvi20YpI0Aynko5e4LVT/F2nA4C"
    "ZfZPS/koHYrFASjCdPxMcJ6tw+QY6gVQwLG2ON0cDNgXK9HtWtPekOOkpAkku7xEZ2jvDu3M8qbouY7B8AzLxsZrGKN/WpWdhxNT"
    "TIBGOWx9AltSMaBgjJGQ8DbeykDwZhhog4+nGthzgXqJzvd4NxIeeNj2aWjAf2xDrBQ24izEJh+KVJoroai9TUjoCxZTHFOrLVmw"
    "DMMpezfM1fxUbG+/neKAAd6HvfaW6g8nWvBm8GeObCGUEtvwTAadtZudQbPbo+mnujGijRgv0ux9hX7vA15aMKDiGIqwFVvjOhNv"
    "eynxtt9QOxhPTgXM7XLkYXQ6CQZhMoUczkY9cL18joiXnWq8cMfUuOGhCl5dBbpgg8K0yJ2P8QSnpVSdBaqQs5snW6M+NQ2rSHFi"
    "9zhuEQ4SW6QcxcwIlMOcwg8pPtYSpzK2o0OMunDZsYy9JbB6AnXjFqGax+AHT2iCrN127tCK8UYndSKqKqxA4spTYwGsVOGl+418"
    "SjnglJJma0TA7i1S/FqKvxbIetzt9tsp3G8JdhXbGqcFGF6zPR3B//KkidQWkh4ttuPI0qlV+mAi+2A1B3AwR4NcSqmAQobZ1mkX"
    "57dZr1cnHpwlxiEXwx4JCIOMHKI38wI2JUbGUFmZvMq0W6w6rGPhfox0GiCkBUB1hSt2aTqYWq5dhRSk1sZKWhd0lC9Ohr2Ugpik"
    "gmnhtZwCO1Nn122nejPzCDfDFToijNMk8NK0607dQd6ctUOprZkkslk+W3aikilL0XuyHzlqzTROkGJbh6t/ebum50/F6uafv57d"
    "Gwzaeo0yUFF1oAOr23VS2ztKd28AyKI+wSpnFVMSr6WwJbzl/ipf8VHQHePX+VBH49Fwd6TIp9124Th1PXAvPV+lFvp7nep82XaE"
    "TLqrwbh5aTDpTu32WblFpNyWte1YwPGz4z1UeXKS5NpLRo08yst0WjJMoWObDiftkQ1/u87ucLhddNiqObwnuzfMw9NCcOxYI7Wk"
    "E4DAXkW/3lFMKT1V2aK2pFOTPHqfQ08y++9o2ihhB96+kcO0Nj9/I7kMoI9+cZgVPgUNtbt9oKEZPQrQ4P0qKzfapoAgKhI4nr1I"
    "EQRRO61v1lUfSnWpPc+wt2fUAwwqS/joJCU0UClElj42YqPHKFrgqNnl4qdVF1EweQMun6f0dmVdSuk9JnJ9mmFO+igy9EfAnFiV"
    "GDVr+4lVALaC1Bi6K9eO690miI4NduJ6nGXJcDXJRLaxgilhYZQS6rtKSyVUaTeXgVlsullw3c2Xdxebhc6G5C9bu2jGCuwM8sTS"
    "PGQIfe758bxFPjn1TqMUKw8Z9bBH0/ak3bw0ngAz0m5km7EqNTMdT3ZdRO5DpztxcprpVmtmOrF62Mx03OvaohnDXLqTU/Vwbzmp"
    "sp6/PC1Rw2csIwO5dwZwuSUy6Kgvy62cM8icUqZbhcEUnd+Ihq7Qsp45odZu0xo2+52muZs5e8SajbipNLH3txjhFMAlChia1Lnd"
    "Iqe6c4w4Y0NjTJtfMvaffIKn1CfLi9g9z6fDyU7fmfmeaWcwHvcR5HbtiTTJ7LVTXDfrGBhiE3jBHLULt+NyphCoHnekeC5tyFqh"
    "IbQMhkfiKLhdewR/R5Pd0TQXa/INa+H6GUznrSFSXUjKmMel5mtI9k2rTdh5i+8EDr9UchSFOIbVOYcsP0VFi1GoZWVQqERpvc60"
    "0xO6jTG3d8DT2A7TnjpyW1Lm9nKXl1KxXKNqu1aB/gExs9w7YZhTaKNwfwNGVi5zO+3m5PqbemRP3ZYN/FOLFHz8U+OenLJhbxfm"
    "dwX/mSV1ukRCTUxcJwgVA1aOTUF0jcKrUGIT16l8NL3U7hbY+LS1N6z0mFLdYbPFPSoKy0w/aX0qgM/SixyOQz2FK9AQy1l9ZFTp"
    "aJBjzCVWmVhQb+kHsXuqcmm9rNKlU2Zb6Dm9/qC9zbVD5c9U4zDzbxhxA9U2NULuiV8GE0BrBf5xxarmvsIuE4zlsMviXPTaGkmS"
    "vSLsqYRcfjBMwHmnKfeUyXSUnqHu+9ZDGXxfUc6rnVI5vvyjwWae0DwE2qTneVe6hgpPiRR1zwhvrOJqmzlpkNiTJt1Rv7uv9mMp"
    "y2KYwaFqYzi3UUiHgK2qL12wIACfu258DthIgYaEg37WUuf6E9mTCg/4UX5AfUo1cGC0EZZ0v8SbVacVhVDSzoMSNp4UlKQQBOci"
    "p4uJto1pEevSZDIZOKNzbFri+pL2WMw3eY5j/zEAVO/sAAUDMVEzWqAvFUVm8wC4b3Vu7tTdnUyy8vQy41hU0eu0Q0yX9NtnyyW3"
    "ho0Jz29jP32sRbd7CzuKmXBzKtZLfDPMWYlpmNu6WMFQFJy0gRKM8wqC4ByfnBZKiH2nPxj20upYMVNiMZltrYoTllR8qWaEPBY2"
    "5zjqwLebtv53hY0wbf1viNGBvHYubU4BFFdS5+Sb67uqDlx4O7Ehejn6b017xjTgaXcqpYEyxUOuepjqFbkIpC0NVZW+Bee3yBdF"
    "GGhhKGRZBoE8schaqU85g1WYwSPAoQvU451u2yHVP6Utqwr+cKhYNtiPLJTkOSQrMEnw2E05cw45P0WONqy29LkxeqYVGc567DmA"
    "VN733LBudqwmLAHIAlaTwTKNEj37ZiVm/uxYnYW3aq1smNoqWJzMAh/G85wB/zXxL5DXdvIH/2m2xZ82K6F2Pl+Pi4Rd7AslGvqb"
    "9Uyrt7BL/KfBqehQOY3DXhXX+YQ6k+pcxaoYudR42LOpW4wEg9FV5r/y/G3zbxEiy/XNY7NPKTokH5MEUmDIYMpDxhb+NEoREPHK"
    "lc/lzLslmPe0YKcvQ4YBTcl9+9UJ5T3MnSCW8mhhV4IlodVgwmrbIPWG1KfkKjkzYlKJtwTVTk4uV4mrwniv30jFi7iLRV5MQqm0"
    "1S9ShyfugBl9HE6fU66RQrlGGcZQJwtV9Jg4B3Lpz9kCguKeCEZopYKqBEtRKOmmGdd2sgWalUMCIgYc5ftDQIkQhbaqlo1CK7gq"
    "415ydsdTe7t9PMv1puxeuaYsZdjcF1M4+AmvoJQMyqIicwJa1NCHHO+EagEunUHiW3VsBkd+qa6xL/Tl04Fr4V931xkqnqz9RMyY"
    "Ws5gQFLWhvTM2z3/y3noIqY5HRWa0oXl7ZTwDWS64Y2qdJQ26RxsoHBGvKYqfVvt4prMx0dwK1EWdeeNUmH/ItKgnkHgUFm7LJMo"
    "mwWWsBCXc5ljs02Kq8oInkEtMMqV4nAkaQC9NBlNLKcnumcBw+woYamK5O+RY9zRWTGu2HtCqJyOzyenClWnkGhss9B8zgWylPqH"
    "DEZ6kE9eLV0y0CGRKxbQTeS2PTurGeWS2wVk4ezrgmlWLTEeugNnUiI96HGD+aAilaR+AKcjI3luc90uBZdhv9wUnXX1OaMsKsYM"
    "8mihe4EmHT4J8TQ1sLEQQytEZPBIriKPSVJHppuv4LWkFWdGI90YkebuWESujbtUWavYa3ZGze4IJazqGudRkZstzkN4GjC3BFTs"
    "tUjFBzPh4JgK2xQYPmNhZlPJU2NHKH5wtbQSoNIrCFBJS0q5AbeKMaolZjd0Bn1HiVeKVkbb3I0Mxi8Yno/XRMbpmKXVqRaTFAYx"
    "in1dyqZAEUnmElD8dtccjo+oMGmtkxAJ+a66Mo9HmjQlXDUpNqJJirKmIk1d/eZpKj9DbiqOzIFRo8nOGjqmwzpyi/ktSKVkrptm"
    "guFEuasJ54nIhGVTSEwao+f2y/u5qk9LkbBcf1I0y6SDgfWcoop0p5u0xS8TspJxFqAu5UsQVrxV5EV6iNm+sw4j2Gyeb4EsfnjL"
    "Yj4JYysGvOg0J5qHw91+xl/OfsZbYm5C24+Vw6+8lJlZcMAY/NA6vwmwQCDPiBTbQU4PSapU3lvOmmgm1Q8BO0GLTQzCetofCV6r"
    "JLjEKcscTkPDHLGAHqNj9uhfiwf39FJcQLuaMDBsZHWLWV2Amk6FDbjyGkLxueato8WL9DOKTFym0zT3ok8FMRKm/CGCYmLiGMz6"
    "c/mZSeBQ9iV8c/Vt/zL+pXyFV95+FhNgGgD48BjGi7efpe8goODfpRvblAwJ6Bx8X8fT1oiVoC8+YGZ4vfHcI4RXaIcTIXhJk78y"
    "cTce0Dv60USsjmHyFAF4pdMU9dCp+wo5dTcBOrzleimKsL4oidJV5c6VyzvsVWoc8dxduux8aEPheXtYY3RPaugu4D2pC8g2BsXn"
    "gEjg3Q562XnODk+a9OLmitVlFVm6OSMKHSg2j+NVtLezE/PrtcwgnO28G8nfeGwxlY75bgS1L++wytjMjlhbTL2Df0E2M7wJbsRq"
    "RWXhRaY/MSyvM/KhTTEsteHc8mwIWHyYHofof4cDhUgV9S5litr5pnbJTct4DXbPuLZaGfUIdmhB6KNhkhsDXXFj3P52krlS3DqG"
    "eelSr8y/dMfYzItFH/Yo89q+aPa9iKdDe+vNmweAc5w53ne3jOqYKxQHYUb0tiFrXL/xXajyXoT58Oo1gECeO7QmS7z6+qu3oQiM"
    "GMZ3+9smAiZm+oJBqb/21DrXb7z2htIsFsq0+w0oUI+aRtgwrlw16iF+Fvm7GuZ7azc8OYDZOnGAySBlNXeB9eKm4TSNOVU9ZdcG"
    "GX42rx3PRlqPeQI/B3MROgs7il6HUwDlHfZ+bjxzheWwM9B92nfDV26/dhO+z2WmRcy/JweB1yWcwOcN9l/7BmbPrL9mx3OTyFW9"
    "/sIGZ9NuGN9E/X3D2KE/ZhzcxJyt7kEcAn6t11y/9dZBrWkgAsST/K2QxYfTrefRnmE1DX7GM1/uKSsSOZgGE4fCG4ZnNh1MrIpZ"
    "VaOGkr7z+ctX3362Rhk7HVr609rztb3a8/ZytV9r1i7j8yLGx6v4OKNHqAHP760D/AU/3n4Wfl7q7u7X7t1x7jYalIp34cbGAeY1"
    "XUeY4A1H0DS86B26r3oP84BHbhNDUGEGd+42DRatz5/t6DBidVhe3yQZaGBHuIUsiR32gTv9jXrtEn3huUMpi2eSvhKLuAuAaG9T"
    "EznuYGsnmNyWVZMvCbMh/sKsfPg9JbhILbgQNQflNoWsZIv+ez0gk7s9TTzUEySN8q2wGZW/kIB2dxUubzR4LofepgyU/f1slpN0"
    "/Ge3IRZGS7RnArIDdvNlcvT1lZR8aO0/jnlmPUzyuC9XlPMiuKLE9bGGnQVgoNve0g3Wcd0338GjiX8QhN1YfKjzk53TFnJhNTiM"
    "TcMawKFiad/e9u3oxHeSxIf2yquzI9M0WKZAAgx2Ylb2CUp2Sf5fvFtp5tdPBTbbI6zXNAAf7iGKBCiGL3uE1+6xBvGAn/LkhKxV"
    "zO5qH9lebEzd2JnXa0BQvB3EDWIgp0CA58EEUOWtNw5uw8Fn+bYA7E9rfAlbmAmzBiUwtZzHkDbQysCv8X73jL84eON1WBY86SCz"
    "1vlkGnwseD7eTXILx+EJLOO7cmihiY1hwsR7BrTuzA1KuWrEc+TGkHTgFRhhvcZvxaiJlJt0vkIQ93Di75p4nQhg7nQ1/oFQPT3x"
    "w8eR6Ltit4BituT/GcBWAK5SXiSE8tWXcS7YxDxYurAul4EvNpAZeik4BtpNiUd68P/AlSDHD69AEsGUai8z1ubqZbS3GsgzvNax"
    "jK5hmQOj05lb5nCzO++b1qY1mHc3A/a4i+/fB5YAyf9mdhVwHS4i4KZzdE1vW+F6gfwWJqALJhN9QEPDmnfatmVYZE7rwF9r0xkk"
    "L1rw9MpQ/d2yvttTK7Ss95fAvhswfGTm6T+YYoumSe+sVtccGfBfi79//7WR0enOR5uOOXpl9P6yDR97MP8+f5GZvmsvz7Xyjhc6"
    "mFcei+8il3kCD8ATG8g/Q5/UkVqoMxSldvErlYMBU7lk1XBqVttpw7xwO3dbfXgxMHv4NxrQ/Lv4G9Zk8H6qbqeP37EyFuq0erBE"
    "uCx9+BfEFlwJqo5/+5mVANL1kCBoGcNFD9rumtZNBMcFjn0IPyz8AoOCHeu8AqPK9H1O6NeW10pvQi+1PF1c2g6sTo8AZgA/R7Cw"
    "8DcaMcDC37C4A3V8cKglN/LajevXkHMqGyoTdwAE8AejT/yXOpYRHI7uogNd9l+BTt9P5njJBdTfnaa3tksVWrhz8xZbQlnD2e2N"
    "LScLcHJFOn2+JEOl1rTrdHo2vAB0Gxy6rKFd20petcRcOhkwhe3ttM0ezADACpYTQAr2l8AL5gS/W91Wxxy2AAzNIYAgvLk5xP2H"
    "lV/gZ33OwDGMXEtZdbnkt6+9hFzXnTs1xJF4+wFed/YJPNBvuqMAMBj8FtdSwSO9oU9wuvETv1EDP+Eb/ATgjl8+oDs0PhcXvf2G"
    "rkr5iDrAEliSdYv3Pn4ED9jpXZ2JY5SujryRRornCp/WNGrzSU0lqSzL4hXjgOdbRLKiSFo1pejaD12bleWPyIFTgbnG0tdIiCQh"
    "AJaV2kW485Yz+RJzSuIO69LkcraDH0xYfPhoLxBmseb4KtJ44MLr1BjluweJkQun8I3xU6xfYmegYkUrOrSvNMB8rpKxA9WEkZA8"
    "zJ6vvv32+rTzrX6nd49kEr4SIAVc9mS1SRCzZsWa0Xi9q3T9Qk0Mn7oq6RwVIqJzfB7HPqpGWL55Po5up33PEItTVy/qMKfwo75A"
    "Jm9xp32XMl0r30lWvFNDiEhu8mjc6dzVR8dXWIGCxRiFtpT0WLvEB6iICotxAwqbeMsa5uUCkZJznFJSntsRAmft0g5dqcHEPwmY"
    "ud3gJih9QBcVeyDdcyT7oMrJSZGdHvLDwqaPq4OlanTzwtrq7LalqDM+zOmYJF0vgrGeiAsqrmLeePEOG5OptHNGSdhEjJEdK5Dz"
    "4pdckIPc+vgQ+FnY1zCKSUxQhATO/c0F9yexwgqVZa/j5OterOGF0MY09VyehY+ofPBiEja4IkHFE0soCzXMJXK09R1SOL249/bb"
    "O/T/By/sqIXXIaoQlnAqlgh6XHEhvsZMCMTWpMj89tvRN99++3sv4t9s200cjHoJBZ8u+fM2sbt7bOJy2gHIUm+Fi/paJMGXyhX8"
    "chPzPKs/oBzfFH5E8EN9Df2+MwbYJADwA3zphpxfl12hBu+l2KeukknaHJBsSruOZfAh91o7vs62iTo/qLbeh2eWex6hgo8AX4ak"
    "mklGwuslcOgyMHTNVUjpmK+7U3u9YNnbQaAJVrfCAK8eZtfd7CvLJICOr6ydWs9oHoTxm+6ULg1BTUiiCOGgklziIQEfGK4X4XcE"
    "g3NB+gVaTcjl3/76l4ixxIfWqIH6E1pUpUc6sLdRr5oGXJwoAOqhh4QL8/dP3BVdcJNcmoWItq6VOZqwInQpHMfDiVbjUF5JAo0A"
    "AcaLVz9PLsmBlpBErSPWFt4z58TuRN6XA0OCeSkX0xVWBZkzDDY5VX9El0p9WlM3gX/Kv4OultohhuBu2TO3rq0WKvkzmhp8qSkc"
    "8PPcIlglksBu7eILQZxIQ+MagmOdq0gMi7wHKMF1Qext8rKQUSAXfaCb7FZtcVMmHhO8JfmHADYqNcpMARrnB2nlgXDN8D1gjTmc"
    "5JDOBUOqB8wOiTAcmsQRECm8uy8+Sz6nva/SBqESE7OU+jDtUhBduVmrqTfgiJ75CWmQ9mX7etB1efpu8Ps8xXqk7y+RHYk7NAAM"
    "m8BIHDeUdZDoGM8YKrW1A7evF1rh7HVakiqBWgoNJIS1t5aUROf24vn6Hmea6rmnmxHgbuHRZt87dLbxuW1ZALSMm9HYxIRVlD2P"
    "Ey6TLQdnMFN10JQmR2gvg7UfI41DVXXyhro0WkbC7BUiARw2ADfeQ/pjoAN8ZrmohhWV+AXbLkIMYtJitNoM0MNEctNI7iNRmr6o"
    "J0zA7co3gcI2aPdS/Jjpj+GIqadQUENeSd/7LMPEIfWACBsA6H4h76awRXjK1D6h6cwlLSap3upu2nyROcF+o9IhFEvmmku8y3Xm"
    "qpAl76LiiJts/GlOjGaRxc8eEvm6REqEihp3lHVBIesu04UqGLjoQJ4f6eeTVLw4Gu9C/Im4qLYCjc3USYhuTnuS3DY0EkPZnDSE"
    "gm8ETwqPJZuGrhh4oukEqFcn8kPBj3rq4HKDUplsWdiBuAVS7+ArOvhnHvwnjOA++I0+fIkiOI9X0DqWQc71xbJ+sngdoQVY8md2"
    "/nP7+E67tWu3pndPB71739jx2EVxrNkGgZR2uyUtQnzsTWoqprs8lj2jE04iKrO/zJ6uTIvahurK4ZZcLv+cmTHH6JVWFVi63yVD"
    "E1oJ1WGi124rna+YoSd/rVUjCN63RgcgjYxx2gpXG24AZ28ySNcJVifwTb+erSbWSPB5KuI/VcwvynlcMuIOXFQaqeCksQT918gU"
    "ydAINh0NpQujSAZpsZTJ25BtfPwoOWG6w5rxXezM0b2qdOLKmGIFYSXscHz8lfDD8XEuM6wTRj62It6WG6iIZz4XD4sX6/4aMden"
    "MJ8PKjCyetOia7xBM87hZBdj5CJOJ+wq5z1NIGyCZB/PJ6F9tCelwKYwOyVKW25/SK7sNr776i2sjFFce6Qr+3Vyd/OnD/4I3+DU"
    "0Jecm4xr9+4wlEcEnD0mHBGXOIvRCMfDOC+BDsbhVcbESYyiuQsr+ARvL4xdBZ0QTyq+Zfi+PG4xwaiEviWhvAqyEaLlGWHEsKbi"
    "0WypFxJOmFFcjVNOIzkjudm0VoWZ02H2cXNzulUV1XVpo2qij4ePByQW62hozTTokRtuY9i4/h6vo9FV+PCGF8HH1HxRzZ7Vq1PB"
    "aDN7cXNlV9Otq8uDd96Qpl6+CXzy0/LgXd6fMvyDPTKnFYkg7YU+EXgh8KO9UKeRR2DhFCAyxHPFr5Iv5XLsZSzP0TcS8DbqL6xN"
    "fj/PI3YXyhE19SHxo62N0nEUcFxjajClHa0oZv2CsoiP0LBgYp75pGRZv5GbePIVFGF+QmLB5Gu8Pu/qv//jP/xMMDJaHZ27O+BX"
    "gxB6htmIU2w874+j1f6//fXP2IOhc23q8AsImb3Q4Ygu2tAACd9oh4bpdchiB7j8T0BlfomImQNOrVn793/87/8MNUssBigCASq4"
    "2zTu1KASJxlY8XflFYGxpXrikl3o/HPU7wGF+TU08G+//pv/9ce/K28CxAT0QZT9c7sgEs2PaQx/97PyBpxgCat7og8E77p/8Esk"
    "dIx8/RwW5vfw6qfU5N//orzJpbscu2GUjClLCqGV//b9LYuDhJTaYAo3RtGFnsqLM7zJOGORgc3GP/rhELojL77TuaucCwme8KF9"
    "V1WMSEOOwiFDIevuPgGYDoLa3a8ZCMXyFUkG3UHixZ4bFRIOKJJHN87PvqLR+LcP/pDmVylmEo6IAI8XrK7ZbhtvHVy/TVV/hQzb"
    "h8ijfQbMzY9hp4Ef6XaRYBsIOcDt/Bfg6oDt+ZHgi79AFu/LvzWuoS781yirURHAWRaquJGR/dSAkj9UGCxg0n745d+atQROXxj2"
    "1YFQxU9hHCAC/0QbTI+NRcJx0VhQa/EBY9sN4tN+yHsmzcNnAoZ/C6w1q/7gdxyoP37wXw3o7Qu09n/5IXGwNOxPvvyADxwn19Wm"
    "q03FGumL+nMcCM4fx99p0wSQ/UT0YJBXwZ/YBH4CPX0ILBvr9xc4wS+/jyMVfKYyBD7jT6HAHx98DP1j9+x84SbL45Xl/J2sxGJg"
    "JIU8HU4JNxUfCzN3qB+6LB1mhdp3VTar/JRLy/Tv+fTYGuUe2xJ8MwfuVlEdOnnHOk/KLD/wqVNGiPVPHIySkRZUxiF9O/Qm9cZ2"
    "OTYpq6KCmb5rdMcMX5gD5AuSHd9kdnzt8/QyggslRgJ49Q2mYt0vAY6NIs+WA8ZqLvw9sozoETFh1JnxnNEnXiDt8KGIIXU5Xu5o"
    "nWIK4RtxIUWeUCl3IcvuG31y7Gu34GnTfaW/6VjzTu+7nfa8ZX13qH5v9d9ftrrGCN52jS45A3aMgdGGWruKcxaH53xTQ8oXZpJm"
    "ABebhKdji5J/jKbI/CrmY6HR3Mspuwr5iWPi1sZchZ7jVhkfOuVcfT6031sH+1nODDc9rXOagSRS4SSqu3hphzyjcC8v7aB7U3I8"
    "ZyWHkB+TWT5dpftdiigqfqxMUrlVjM4HucyT7j0OJvYJ86PH0HH2RH7rRrsJkLuAv/fKlEF0b4qqDdJOD5PCVYIEXCvQgJ9IesY0"
    "FFJeHzO/IAcBqtXao/8ni9UWZRAbXWSlzLd0GwkfXWRlj/ZVFbMJAPwEQJDTcEmxhBXNxLXR5XvWzq9ReyWInGgQHv/mwT+hiijb"
    "EOo6cvQEmSlGli4llBsQ2CZj4lx9l+ANMZcpXyySgxn/8cmX/w3w/Wdf/j2MUbpJ8b8woQ+QYH/5w8S/S7FYqMPFnnTt4eQkC4vp"
    "WuRor5qBbI+CAo7mnjNXcD1FFORaormqDBMqyWpXmKYmNgnK4WDGlB9BVfthBUXnl4lYUNaQlCykM1Mbr+kqwGTrPyTzw6eCCfsZ"
    "1+8jdGBxYpeAx4OlF4eAKw2ZZllXGNIwBfGLD3OUhCmiFmtELUvWyohYfIg63QpELI1mPX/KDM5aEOH4alpbYCUGhS+QF0pZl16A"
    "ATDUDhv3LYykqVtFRppcbYTS/mcPfoNAm2nf80GUrNpBPbXl6VOEQMWUwZIfV/wg07Sdp+hApQ+XQ34lZQg08A873RzSm3JLQMYy"
    "S7WwaWXTc1wJWbBLXXeYQK5z4kX2eEH8Uxyu3X31mx6oUzNNs6Z85ycvhZR4AgQj8JUBASCX2TcxM4LU6HC0mmsjgBGkl6Us7Ei4"
    "FLL/o8CW5Gc2CIcZFoBEkrph4cYuqs68CeAPPBn31MZoRqG7DDZuXX/P2sJlSH0IYVxu+C3cMGIY9K+U5vdlOLz12uV5V4KIRivh"
    "/eWV1K6F5jKakT48I1Mx82Kiv2dSFdcWffmBADBoq8lUSgS8H8IvjKa7e1cdmhb1U2UBNJiiCL7U5xRYqcenVr4mgDT+Cd3KfyFG"
    "XLpAaW346qq25vfEY+KHkYEgJ+2IwUKkgNaZlOUV9hSkwByGMVOEYP0monN7AvOh45Eq1VFL8aXlBYku1tvSrTFTcdsIOpVG0N42"
    "go4cgRzRFqsmKlHrFQycVExlZqXH6HU7dk0/OKqT71FdcLHPPy8YWhhp5MbveH5DjaFtqw68q0myMnmWQmdSaCXE8Djkqihad2kf"
    "o+cnPU8XAZzlOh9nSxknD99tS3ehJHKBa+aVBiIo3MW4xIa5sicHmNeibgEiTVyzE4/lvNrPUW1oZLC1iUhzdH0OaxRVSEdpzvEI"
    "7ZEQJp+iSOGoIuPyFVz7hD3BsM1XMTRhYy+EK/87joKSGY5kRly2NxkUKUxlfOskCr6XHEbYW3T9Le7OSH6wkFFZCqo22UYVCGF4"
    "o1mhEAYfy+1hzTKBzPM3OuFkd3BpZSiZAmBImQ4BENqO7y1cKOtG8TvjIH6REqFcCd3pO8yMgk94CRnTRvubErKLmgZAvD/mvjdC"
    "E5lnq4EG9cCVpKOEgUpxRw5aaYDD+QL9cPT4i3yjzeIw4d9+S/T/A4PcgX714A/CuYobotnP36DrFbJRH6BSE8t99uDnXK3K7Gq/"
    "evCpZpjZ2nPi2EJpixRj1oKc7FX/nIecLr+tjFRLV/+KmyGn/O/zl3Z3d619/svzk9eDYXdf/TVSfo26veRXxxp12p39tGGTiw0r"
    "xAUIHxoveW0BAGk6KwGGqyiPvJHLjQIBsmynoCytnYTInB7lzW21RuLk6zcNT0XZfpbKpVx/WTQ+Kq4f/J5YImJ81EwbwCf8CcCj"
    "ZbCdAkhCRTPUQPeNj/fIowBHq/HSHokAFou4kIEWIrMGBVzoZzSa26G7sw4XL8J/VwiCfFypt9589WVgLYFbB9opAep5RLVFpWBO"
    "itcpxXTQkuJ7gQxLdbuw4iVaX4582B10+PTv//gPIMSiYu5zccw+gnX6hAL4PtctLiRzq8In6V2E2iXOUbsIxdBHtPyf4pllLByP"
    "JUz0QYrCb433AyzfEQ4vpV6BV3NUT4kdpEo3oYsZeWZutW4+RQVQWdu8VczHUKlBWvDU6jz4OXLymYYpckouy1lXJbEQiQ4o4EPV"
    "yWn9iHWp0o9YCwN1I8y1IW9RMAtAJVWY5gy82OQYeSjHVS1JaMCNgSk0TwmkFpt52pmW29YEZld9Hr8AGvJx5kNio9M/5YKa8v3n"
    "RJNA4v/yA50u0cABBBfuBs44d5uWqHChIDua2Qu5U9P8FxaJ9l0ZAfuyckiX+VzOJ4d8nfKqsVOyMFMHpKAUWt3cSdY1oqYiK462"
    "A/IZT08+dCdrx63X7aaxIGxvkxJHNM14/abBRZCSZUHg0B2Ef4GnlulmtQlkZlNtUHzVmtLduqxJ7jMWxEVrs8jj2fL8bZV7BJOL"
    "kVG9pIj+Ka7pT0QQgen7oZE4E8qTTIuYfwQXm8SPlp1epIbsKdGjFlgf00Z8xcDNTwmQ5HqCGETIHaxPo5YSorimtyxWyxDNiOOz"
    "zOEVUs6/m1RkT1lcj7BGpVyWNI2ozi0vTcyh1sgPw+HWMtkcGskFB5M0gM5H/DxhAYZoEnhapo+lriUjPXLKIVlTbORtuSfw7r1K"
    "riA4/CJhCb6dS1baaqkuzDTQ0H0O7WLbCX4sOXFnSOydjcrXo/ElmGinOZN8lyXKRmmCUyZkT40kLAORVklT27Okn8/tDm/TQ+xC"
    "3uNCMcu9Xkqq58w1L8e1nqM65RmpTd5QWTbh+ijOhYLZhVMYp7haNUC/9uIdunA1zhwYDjMIjQQbaW07LoSAnZVIBkbJTFkuMMpn"
    "WhPfC2QWrn86phPAfBwwwQE5OLBducwM6A1FyeIfN4zx+uS73gof+QeSCVKq0uz2MtUo+U59IugAImJGEBQWSGpJ7xX5wdqTir4Z"
    "wZFPSuD12XwyjonyssovwrbBE3e5ruKsQen/024Jm0U1t4TNaourwRaHA0rcrxvLBGMsmQ8yTSmW4YQHGWtdT2xvcVJsntLazYC9"
    "pvrQ2yXYr9jun2C0n2m2bb3NDVfGFjeWfZPSm+DNAYUbrjriy+8wlO8TWvyUxeB9pKYhQHtrKiNJxjMra0DbJLk+2Emjzho59jF2"
    "3LLeWvxYbiq6YJXpwpOzjLlDm/zirEijnMtU7BJdEiltbsuy/DUBzxFD6WpppbSADUzSnRjjMmhxjAu4zCwgVeO91/mAiWfOsy5J"
    "lLHa7h67Qlc82PSAedgEhwYlD6cv7btl3nPLxDzFwr8oGwz+W28kLjrjcYlnbLFpcalt4zKzhxIcKCgY2R8KCd7kBgTDZyhfS6eM"
    "gNcvrU+ygV8bQTOgzeZ2HoqsGjSQ/K5lmBKDRsbtcfLkEuBnTB88aWn9BYkgW1ogQiqNaRVWjrq6yuzsOun/M/z53EAF3Zff//L/"
    "4GG35HgqOQPJh9Qea8xtSk0wzqEoZ45VzXGEyKM9Z243j3PK60ZnofLCYdWdqRaWbHDdyUdf/kCJGVU6xSYfKhj14YjoNpslR7FR"
    "yi9VOAJpoCqN6gY5BMFoPiADBGmAkCqpnmAShExMg4IO0okUbugrSBo5ePVfTAbx0mUbRZwPjQR2uJO4Mo4fl/YsSEQ046wr47zx"
    "AHTo2vmC5YEK6uq4YZi3OpiZJwwFU4wcPuEZp93dtcaAabJYIAzVZmdBNmNV7KcXXQvaV7ABnxumXFOmdjtApFgDsaImPpc6xhCn"
    "zbtj+Hvirm6FLubVgxoC6e0XR9mkvLigwywbAauUcoSoZey95X41y8fiUrOV5qU8aXK9aCgPoHEKaHGPYUfFeWaZdRvJ9ZkhEvem"
    "S2pcAn3dXVjEQyReVIq6I5fQkZeUUHtouWxVVkHfLOa/krNb0rlkXzVGZ8B7Fmzn92Bo12FojyrC+5PEV//hySCPMM2T4vskpmsc"
    "IraV5HNLrZjcT+mypPLtvyJq8XFF3FyIJhJuk21lDh5ALJeDCEqCLlSn7rPssK4fK4mt3RZZ2ywPqE0rt1b4qli7pSautOleiaxH"
    "KKlGFm4Lvhc6gtYeS+hnbZvagXsKj1NzToJvV+NSy2OKN1JF5zrGNTVSxqpUhO0Wv1HdDqYyRFxnW9iHVOAWd5K/NKuxujBft2jS"
    "T6HyR7zy3/2yvDLAFBpa9DjSwmwW2OI//Li8xfg4NZxPUN7gEge19rFMTPPljx98To3+n/99S7grgDmf59c3KhS5oANT3MXQOPd4"
    "//0f/++f/q8//p06Un7uPqP0bx+XDbUMFnBYSqxN4XQeNsSV3Xi8Y/CA4UIkTuUeXaRrJhxZo+mp5HTy+nTtnANav8WycdH3WyHQ"
    "be44qbyQ5rsX9ffAWt/pNDFHQPeuinjZxyvUOgXHr5Q7TV5YqehLG4yL4tRK7VIl6CERMf4ZW62vUu4/SSJSz/imgVfTwaZAq40m"
    "gSNZh5OXHCr47tY94znDomgty7b6vSEL15padqfr8HQidO8CPk1gpPhjzH8IkzVPANDU1phBR3YzxDbjM+dCkms+EIKhuuckt/di"
    "h7QIZPSUfgwLe4zW50xEInH36P81aO+rxIEvoPShqryIuHqdUWr1eO8Zszre/q0whZlrA9WlbBjyvpP/vd7Cq1Aw9Z4sVm/ZDVGS"
    "Y7cMM3BPXUuVtIvxpYY3X4/JgMQcAjXaqR05arDgOB41UsmbM9wmeoAuuD37M2GC5KdWBMaVC5pF0Rfb5SsVxJJC3uQ4pa3j4ED3"
    "v7wxrYtDGpr0QTuq6cbo3FxB52IAlL44XC3qRIeclgo5STMq6EsIQUhWdp864bufiG/KtS7aqvGLfZLAB+SvkC5/+cEzyO9rYiRw"
    "98k64eUvva5QRabFP9ZsEi6wnxfDUCrmjbe72JHM1dxmFE1dEKxfDY1A/RlyIei2+GOKMkNXLnLnsHoGMVJ/evCxyUDx11Tklw/+"
    "GcPO/o4Fh6RjQWSovfCARO/ZHzz4g9AJVAjp5mTxkRG+4qweDd03eqsfCDk9sCxlyyRJGXv7uLKUJU4TdE5FkpGtqcqW587CC6eB"
    "dXKeFGaoPGUpzBKfnPIUZkl3Zd41dql3jV3Bu6bO/GGUHJZP1skm7UGjp2i1z5SgdfnVpfSi+xeLeVb0Yz7AInWfXPnlhWnEZePY"
    "qQHVkhQljl5R6i4OURY+8HPH3rAXhVNWNJXblZDRXCw9tJnJFI8jdGWy+SvApMJooWBRVNO9REQQYRm4aVHmpgYYvlgEP3Ma6Z12"
    "3xl5xesdJ0FXeqJzZxFELtuDJDVlZvlZjM2WyWh4macNzGoVxwV6JO0CBdJ5Y/138O5agECeeE+9tYAfdfiOQsYzWB8KYf7T9qnV"
    "biaZT9FpuyESXsAPVXllR9dYA9iOzLV/xbDanIPS4WZuJelaKJI2o764vDO3FOsV70Ac47QNC6ly2llkuY7dCRJi+IDKGuku81sM"
    "NYGuXrpxq2W1BakERAKY888Yo/ILGMQXLC0PUo0/oF7TIG3EH7/8G1Qp/JA7ciWKoV9Ryd9jjMuD/2o8+J9o28GLFP4e/bF/9OX3"
    "H3yRqpCkyEkyyAoiRZoPc2uoNL+OWHMXRlyD788X4sK7FB3unW2V07kfx71ez7LTN/QSzUKtMTeE/Z7FBemLkKQN4nTMNHigPm5N"
    "Enmv6uV+BlOSaZHYRqWW98u/QWsmb5H3/OXfJOmZEmWGqa1HgTmTL4eiMyRBJic1YBpOPmNWQRhhnesFPhNc0mcw2r8lWqYc3qXn"
    "45nkN1U0Lu9QR2rP2cig7Xkm7KVgvTx/tSaubbqgCEr4YtJVyHhRwhr5hBp7GcUuKd/bZrvDX1Hd1wBTGpSg2/GW9oJ/oltU5sFi"
    "4oY8oEeuRE1RTiVmOcScWHFjL9ZuCouJIvtpQ15b83WIUXY6NagFNEVrt/eU2BvyznxRugsYYl52YGFCyHxQPXzEcZFp0Dg22jNe"
    "OnjZuA141ndjzvp/DquFbD+wdpgH+1cI8j9mDN8PgOX7kIU9cT0pZSsxBXc9LrW7OLiJ4wxxlAFjdGXuqgHl8gPBCMMkvARHzpKh"
    "wC3MWErj4+y7HIuqNLWmrKppTMndST7EUwzv/iCybyScQBX7sDJ0Lj7WzoGcatmMHwn/TNnwvwXSbFyXoK26qD1j49G2RdytGAZp"
    "I37DonnoxFDKuge/g65/Av/Bj5xeC9ezwDwoNT+ZG2TlFbV4WWw7jfSZWVpWZ3a5vbZhr+MAsBReJS+u0mXGKHHBLacM7mDiOAPx"
    "Mg5W4gPT5GkW71x6vk2s09nQHEUMbMXr66VQszBHKFtzd9ov1dxwzIzWcZY1eI832TTkXa/raBK/M3ZXVrum2M3PvBWKcqGXo1wY"
    "pgms7iSe7CRsi9Fj/ymCSaKFqVW7lSSP4HMAGCCsGNzv++ecUuvuK1l2qQIrdFZOqDDMRl1KbRWYnxHbwcY23onnuFq1WBLB8mDh"
    "R8u2JV0jM1zUdwp0HbsgNf8lNodao2lQUH1hGegslZfGsYE62PnUgVNtsZp6PRDLnck2qpKkFaio6Mseqtr+mej2V0608x1WFGUl"
    "1xGMM5o7ETlaXURcH0mXBOUGl20yGhmHdbGsgnhwfo/GI2Guz7sBpdSN8iGkQdPIZ8i/wTlysdgpltzUJMWfPPgnwHq/YillpUxB"
    "PzGkjzxgf5AWMr4+vHtGiqlpeoSwaGCTMNNqgu9pT+psExq1J8az24hyvp6s/Db+9qthQbE9aKngrKit554zOjKEacqOXH63zyCE"
    "MdERpyN+cF2XUEpdNqzcSSqwyBVDYqZnYbSJ1Sww9vF5aDxj0+CKub3MgO9hXqeUpUykCMuF+5ThrNBNRogEZQT13NSI+/ZkiZHq"
    "BpclTNuID3cvIvKzRQlTTH4+Z97aDPB4e+mbpVSPt7N665fEFijeceeNATiX239Z25loM/Jsy++mUjqNqv1wTiKvHxbRWSlHSNXe"
    "ZOhoWY9aDOmZ+pO3lBky6cfvme9qHnBppqlxTnhW4cHCy6gr+hZz06ow66QS7yMmBxqzY9yEFtfQIqKOxdyMsjdv+VSpgwWyJtL5"
    "2ZyTS5snI6x2TXhOyoyCGz2XqlUS73MsDeXNu+5TE8MWyW3jWtrRvOvKxQWfw05Xv0T9qtrZlvSdiKcXByBswVbgKr0au8t6je4e"
    "b9Il6Q3FoyKKABZyC7+DbavrmZAjhQhBFd7yKf7dow6Q0mgS1r0SD3x2GXimQOjqApuqeMq9FfPe1pyDZe4K/CoS9UDw4gpkZKiI"
    "cuVJESXJDerPU7v0hZ6lO+mO+l2dBq1E3pk/smzCP2H3O6ALxw+5Z8RPGDdFrDRFxcH3PfSl/xMzGiWhEUBC0Kb0kWBUfgeFPk2l"
    "9WeWj5+LvMSpLNYfYP4bPZ/oRw8+MSlKXBu0uMWCI87fAVf2A+ZNgLF5MDZDS2YAfzCt9I8wEY6h5ivh8egiLcgHRr3Tfg4zJOI/"
    "neca1LWwrmQ2l18Tc8bNVS6jedybq6Yia5H9CJbqY+XGjE8efEG3qP/AoI34ETH+im/zJ3Q75udsGVZXZd6+D/eM/6RkBozWq1UQ"
    "xqWLRV7KQTg542ptcZAuZLSKVbKcpcrxRfqQ6WcNMvJ+zg7BT3D+AnL1HNxiPGIstMAAS79D2EpZ5gqus0Gn4uKbbPDro3N0+iGG"
    "sCdJeri0f8ZLGDP6YFL02dF6CVB7Zqem/NQdIgUK3suxj/+0gHis0KMT1e/rpR/tdaahAf/tz2zK36Gm80D9sX4OUvpJ4UsptJT2"
    "e5h3kUknDPallT+doV5tI6lupapztrEoKSPpG5SbKSZJS/CkaB7gFaZVePA/hSLjIzitH1KspvHq9Yxam83eSs8+2SR0C8qvNcrE"
    "Vm25D5NAcwd2HRo52e5uhvCh5TvIcTkL4IyWp8QpgYfQXbl2XO82ASga+1nbBMLJQF8ZPXYmD+N21LwxqSw5D34DJAeh+UfKnRLp"
    "AY/x1g5Vmb8rlfkhSZjR1rQYZxub4p+CmScpOO0z7dqLMwyRCR6hMO5HjUc9WKY+SQb6cMMUspi9KB1pNpVRqSVLyx00aff6g3E2"
    "d1DBjdIsvWdo4iHygPGFhSRfQGWXWqkiRxNWgqMQ1Sdd9fhL60HY0aKT9l4n50YZOq7/29pdu2QRrKnlrS3ljyZKnsN4qdSkigyb"
    "Ac3YcFdETIws3KnjJeqGliwPsnipdPEWnoG6u+EudFzj1zS6/ST3uFJQXGmaw3AziUUnnazSe7qpgQgcjV9zgUX0pmIkxRSbqyRj"
    "CJDOMMoo7+0Z7zHjpLSgpsklP/FCvZd7H5PuLPsjYr9+iTKAai4TDQnRc53jEOuXOsT6FRxi19XTza0TT1gO0Gv0x8x1jJVmlbKs"
    "Wsn5KFTtYDGGP7ZqZdKOtbnAjrBSx2E3lOz8x7qXZdoJV1NNVruMepubbQk0s+OIVyBzgK4Gou9hNQRRrHmvkXttXMJE5ig4u0yt"
    "kNw8jwiE0iIoLA/j7/iusSwJqa8sZLMhs4PVym7FHm+7HIdfh5P0QYmWf0gh3dKSK1rNDYQsVNOkUzNmtDDp03KJRUJKkN92XKBo"
    "+rzAKzzT7xScGgbennrxM/5iDhyUwiq5m1q+bySKHv0zUXLl1hmPnIXJ6ZYunclckY1SW2scuvbhHv0LxHKhwHJSX7sTW1M05Zr7"
    "g4UGf/iC68Q42cflxjyINfXbjGSf2kBE1Sv53w7zr0H8iDMYHzEPqOAwgwLQpDhhh6vJtrJJxpJ0kJIf5PeAKoffY9t+kBt8xzmH"
    "GhWo0jkZMnSPBHWZT1X/uOx4mLdFylOFVrjAT05pmy21puhaNfaT20vSX4PDnCo+eirgydHaCRYKcs1XtikJQpNYgXEevs2aggqQ"
    "p7688B90HAYbV8WiZQiU1RcYdM8QDe2pje2JhyJjGK2+4nqfFz3GQozFYp9rsgkt885GJhD9iOuHvDSdWEv2pXkWmrGNN2DF8jMb"
    "Plrr0uOyiG2zuAg2ZscosyXpjM2OcXY70/bV4ymZU7YCWLjkYknSiv4A0zmxG+To1uPati5z89ZycZtLSsylj5wzt6liAAuhZCjv"
    "lqqkgIlY/C1lqiqrwFL5JdVcEdLBboos9oyrXY7IzyxXabPxRBJPnqAUo8lJGKpdDlYs4w6KNVBWS97GfvKrXJGxYoCG1Jz15k4U"
    "EpqT+401frUmAsXlxfBUuzQJZnYxcORuSuGaPhjyqrnShmWTY3a7bIG+aT+hkHtZWLzUGdq7Q5uFzXPiqWXn1EqjZ+aDPzP9P09f"
    "8OBzxoWyx1SGzjQMc/VYMCvQqfUy6rEc8iQzlU2QzzSCVV6cInlDAaEANraOJZCfhnWvZdMQUkgtu81ApB1NghJ0zuAZ9BnS1WkS"
    "17t2FPhJnyKFya9AcKpTIhVMrsyusFESLUvtcCPdFWsw05tCSTgqTohJE9ZiD/4DYsm9SXQ/H5D3Wat7/O+9RsKdMs3isRqPfWxS"
    "brg0OdXVBJUUJon5LxNjcAlRUY5mBHcXZzpRiF+mKiCkwqr0raQqht8VVXXjsqrsCOdpc5LN4YnSxMZQwrQX8tuChghvJbtReS+q"
    "rX1Ot3Smy2fAiiicypMbHSAIGJuu04F3iUaH/UT8j+4AFUiztOWbNvFvDE9lJTCufxyNR8PdkXpJlMnVspy3gnZwkaQcyfWpO6Iz"
    "BW9zZwEuUhrPXKFsuTAJcaOGkDU1dwFhzkpITqkKi+EUTY9Zka/V7WRAJmLMRlh8Q/V4bIeYZceTjH1yETWyq74tLiiGgvwU3b72"
    "0kFJbmARVG7z5L+ErVkXlCGYJ41ucscMTdzHxX315TurO9ZdLT8SphtBvw2RRMich+6U+Suwb+27wkEvLwBcD8OOMzZWdqEdX4em"
    "gXHBEbDsQGm1RYGWhRJ0JZTB8JQX9Y+vaWKvAxtvyPkT4Vq6RLfGs9ZqsV6y1ZCVChQ43HxznLrZycnLrSBudnIymdlgjjQpVoCm"
    "KTfSx430Me1QqqLfaOSOLnKUEDG2VukiOnxlbducF8m11WYNtaV5mBSnP0PhyPUMi8UeTGUphlUjOPPPRMs/y9PBu/zyA5MZuD9C"
    "KzZp1ZLL+shFQ7FvGKpkYRbnvXF0rX3WjWIdhpiTCDGCSKCkOfSAhERm0ToekybhI5SrycOnYYLcgdTxxVoDT4+hBruDVM3Ez1Pl"
    "rkd6o5dLfWT7x4I+KfiAcljhk+Q64c0zWroycfbwVDSNOymIuEsXB+neuTzvKqmzTnEue8YdNqemgX9YXagIlTHtPX6mayrZT+2z"
    "ay/pM/ytNZW7IukzQyhA0rEI4wDkBSmsPuubetb7BYhXRgW/xMcOfJwDcSn8ytPSY0IcpYyStIy1wbN7KEW0BC+sEK2xHKHiFqH0"
    "NHFXSiNKNgLWxNFEHYUSicJ7YN7ASR+Jd7DSR3wsC8THSWU/iL2pOgX2IinAncCUEopbmNI+9ydSyikeRrwpyvUnh6E61SiDSY8l"
    "+cyc6eRX4azJPrLE8BqU8Izw8jsmtdUKiFSyWEINYV7ZHiqaALzv4Jm6iycWfpjYMUcHdF6w3B0EtTv0hNnyaZrwbN1NELNP5Aep"
    "Do2czp/mkDgTPoYRwMU7tu/D/oEU0gBkzp+5zx9dqFDQ5IEpCtPti8+k/BhTfVhq61Y9SxaUbwlKeUbpRJOjHs1NC3Rz9S/QGIJK"
    "3/Qd1Vrf4pbqQk+Z4FDcHv+RqllREH32ZoYgj3/XUx4XeYeKVRWuvPeqXIqQv+IFC/6Y1puI4qdAPZmnJDocokSteN/pyk5yYfwk"
    "cSPRrgyF9f7Blz+i8BqWqRgdt9Bt8ZMHv0U1lUHvfsTuM5MefWh++wO68qHe5guU8ZmDI16582ESgsHc++RVm78gn8tPKKcZdWmi"
    "q+SvyHPzE5aDgnsqok8cc9aEUugK9xPyDvwMrdR/wFzKSldUkVznfsu8PCkAixaHcufj2P+ALocfkor0M3RRMQ1KJ0+em6wBnt+O"
    "NCBK6gs+A0N1EDVEUn7sI+stmni1qr6uMM3fspvpfsZ88C+Sh6uU/BQt2aXpZNqdyBB1zOS4jkiVpoZO56QxwSgu8vdnzm0wut9T"
    "YNRPyAEl92ZaM+XrCPNhAYE/xHQxP2B36BHTtxV/JJGEjw6D5Lui65j/7FgkZUthphmVl09ZTpbi+mzOJQojCWb+EJwhvRQ/9rmK"
    "mF7iA77Aq+h5Zfa4Ly6aZ+/wSfTihyz5digeMeIUy49D22cf6Glfo2T4Wv7iTaXTLWGZ1Lt9Q0/sohbhk9FC3vC7+oL3pKZ4pSKU"
    "wZTut5TUPTSREUGSy5+eScUvlBHjJKiggeV4tVc7o9ffuY4vROtE6kH4x761QndYgbsNcWlNYZQDK1hCwjIBDjmBB4z7Z9OO5y4w"
    "ITRvejRtmZxEQqx4uLFw6TczMEOXt8Jg5YbxSb3WosSurSM7XNLlDSDk2WGS7LUzaE/cWZO5mvF+SGvUfi7nZXekv6W8tJhp4jmh"
    "Db6XdYTHK6IVmuvbG29mw+qYcIxX4wBjJYycl+ZR6MXubfc4hupMg8fOu4h6/ERcd0xYCjMAqN/FXdXE04lX4jjXE/E8CGKVI8Bb"
    "tU/xXm08Qye4JfDsHgOnTfvDTMLwCtb4FdI2vIz6N5A+p0O723dqrAJ8fUli52wJPVCFbTqDAHWemsaJ1CDvRQjadV0HwsYdOY28"
    "SBfcrMiRGYiFKCvFanlHGAN6ON43NvABU7q5Poqs2JQzB9B1ZaLxvGZycw+qvdaFWHHnDIlI8+IaBsKX9Z/IDV84jmshkXtGgTPV"
    "OLyq39EGnBGSQOI4kI1A28ZvRJCL9O+XOUjvKrq2ew1i659tGs/iNQVHPbyd4Nk949nL8Nc4Xi58SgAcx6u9nZ2joyPzqGsG4WzH"
    "arfbO+wig43nHr0UHEOxttE2um36D94feZN4Dm/ZLzZ18fPq2/7liTuN8C87zN/mZ5nZqshwd9zBNuHhRDwcW/DQwTf84erlKA5W"
    "RjCdArDyQpFMYwMvMPnKwHLffnYnXdTsZ8p2evC/3ZyynbJmd/QJFE3JiR7VlCYj+J+TN6Vedk4je2Tv9irNSWk3Z074aC/0OU3Q"
    "sO3g1nd7z+HjCTxaA3zEFkf956rMp7Pbsa12pSG2x22nw4ru6APCIe4IkArRll0GfwamLKO+Heiblgeqrex4buC8Xut0LIDl+XBg"
    "LFojY2AZ89agbbyfVFyHi/qlKG5ka1ptw+qOjDmUX/Cq0Exx1ZkRrGzHi08SmAyDQ5dm227L3y0xnQ47PbhBDJw6nZEAKHpiEDWy"
    "JEyNaL2UCpaEwF4CgqO2qNBrZypYogJAvawxHIka9LaoD2vUy+mE3tIC7MzkliEk7Q6wiOxVTrunbqKFhUIs3k8trBOJhXW80Fm4"
    "DDw7/bYAT/aI0ISWpvPWHQ0UIGq77QmNT93JfuWm2qlhTBaN89T1A54KioNPOBvbdavfb4r/zM6okQNPSIx2UiDVl7s3TPa7Lzdv"
    "MNDgdEr/l23aMlOLArjVkKnLcYgsc3nbgLbxv0Yaip7sOLoXZSCDizKQ3YsyEESrF2Qk/QszktFFGYnVuTAj6V2YkQwvDlq7MCNJ"
    "YVhif0oIVr/fyGeAtlPGvpWhjMr4un3GQ84K6R57TK9Hp51ZkOwAu2ZSqIWNO/aK1gDE6DJSq3ZJ/AXrctje3qX1CLrsKhzjqNK2"
    "d2jbS3vdvk+mwsEpIgjUxbhFI6nIeEKcJwto9J05CQVLbzJZ4P6SzD21l94Ci37bBTnVs5uRG3pT8RUlcuT8ki6zQDckoFu4ceyG"
    "rQhhxp/hEgPYoRnj8g52f2YGM5c7azfxf2YvB8oF+4hC9lUpnlv/0cTznm1Nu0418dzqdYaWVUlOVJp94uK5u+u0nVFF8dweDezR"
    "oNKclHafqHhujTtTa1xpiAD6Uy5uPhXPn4rnT8XzCyKeT3bdwUUQzx9uHN2LMpDBRRnI7kUZyKMUzx9yJP0LM5LRRRnJoxTPH3Ik"
    "vQszkuHFQWsXZiRPxfOvp3iev+2PXjxPRJCn4nmeeN79D2c9H3etXq+i9XzYGVvVRFml2ScunjvTycgdVBTPh9ORa1ebk9Luk7We"
    "jy2r261qPZ9y/4an4vlT8fypeH4hxPPJ1N29CNbzhx1H96IMZHBRBrJ7UQby6MTzhx5J/8KMZHRRRvLoxPOHHknvwoxkeHHQ2oUZ"
    "yVPx/Osonhdt+6MXzxMR5Kl4nieed/7jWc+7tlXdej7pDCpaz2WzT1w8n3Yn3V27ong+3h1Nem6lOSntPlnrea8zzd2iTl74Qfup"
    "eP5UPH8qnl8s67k7GLcvgvX84cbRvSgDGVyUgexelIE8Suv5Q46kf2FGMrooI3mU1vOHHEnvwoxkeHHQ2oUZyVPx/OtpPc/f9kcv"
    "niciyFPxPEc8n7th8LAC+hAoaXekCuhDSxeQRhUE9PHskdnPQf7q5vqC97PSLAjd4+60mqg4AclufBZpdial2X5bSrM9S0iz/UrS"
    "bAJPnV4TQIEjse0DzlTkyDpHzs3bkOWj0y4401E1hYG9O5z2rKIlzpfG84BNk37GszzppztIztdAnC+GGtXKs0WuWN3V5erRZDjd"
    "dXIpi35cddGeKbdukoQPDM9N/McCVv1mF5lTIPc3e0DfkAO52ecc/M0hqQPaGTUBtNXFtnq8CfyHWocFMSwLm4BfFvy4OcAybdFW"
    "v62JzTONzNIzXopX7/WtZgcvj+eUt9VBJKMJ2v0RR6qtnooNiOQn+0PbRZJ2RxV5Lccadns5G7Xbkftk5QnLtE3LRsWaw4yuZnCO"
    "mtslYysHA1sZwkn9nCTqDTpdu/J4EQe1hVD3qpPp3N46qKzip7k7qsCLnIVA562jTp0FapDwJ2n0QJJoUkJVp8U9FaymA9caj/PI"
    "bzdDfnO6HvTO1HVXha7JrkOsR7Zr4BauihR+2c4t0TkprvTOX3EXGzf2HLt5LfToigu1+05X6X68a0+cQRHjcfvV124YLeNbb7x5"
    "+63X8en2m9de/k4yHI1LWASzh+YSSN62VLzQ0RE3/ZRcQi5JemQswnToDPrVFMTj0WhgTXNJUkKQVJhP6IokK/2RinQmnTHzHatQ"
    "0SrGOYw8NXJPaIo2DJAmOC2gLqNWZwC4H//t9iJ4HBj06HTarRE8tnCXBi341oLnQYue3z/HIHrVJjhMk9tG7uDbm04bH3bx4UyL"
    "oBuj+v/RjFHdiTXtVDRGddzOsFMt5Y/S7JM3RrUnu3b1UM5Rz6rGvivtPlljVBuYDLuahNFuO9xc+NQY9dQY9dQYdWFCOUf2xQjl"
    "fJhxdC/KQAYXZSC7F2UgjzaU86FG0r8wIxldlJE82lDOhxpJ78KMZHhx0NqFGclTY9TXNZQzb9sfgzFKiiBPjVE54vkqDKA5t2WH"
    "8UPL6RapuFU5Xdc2We2t2qbxI5NoeSqvKumAncmwIKAxkf+KVPS7gybxwJrAIWBLXYuRppHn5g/aZyttOxGITLYndPwdzeCna/J6"
    "skFN8dXrdK12ur2OEIgI9iV8aPIQ2gVYez2lve5k4oyymDktsY6MvmXcBNTcgz9AP3sj4ya86VpoCDF6Ovppj7sTy8rDQP00sBdM"
    "Y9gunMYoZxbZA9rtNwobH6lrRNr6MzZuWY1q1p52s18ISl3NuqNt/TBv5yUkaTuVJ0F2Ew1hX5jkBkW6U4lALUtd+wKFeVpVrkIS"
    "nc6r31C036WL04GDNuxVOWhDbf+JaNPiDIvmJFsbiikVLnU3b8fR+D3stXOWlo6XIw9aqNOJS1PLGQwm6VH0JGUaKeOg9ZbjkGfT"
    "KgO8LFDLti217c7g7G13dZjWVb7t/3AqX7tr9+yKKt9pZ2qNqql8k2affPa+kWtNepXjD8YA5NWy9yXtPlmVb9eyrGoeDx2r0+nY"
    "T1W+T1W+T1W+F0jlywW1r1zl+5Dj6F6UgQwuykB2L8pAHqHK92FH0r8wIxldlJE8QpXvw46kd2FGMrw4aO3CjOSpyvdrqfIt2PbH"
    "kL1PiiBPVb6qyvfe/w9VEMgq"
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
            v = vip_info(lvl)
            if u["vip"] >= lvl:
                raise ValueError("VIP%d مفعّل عندك بالفعل." % lvl)
            if lvl != int(u["vip"]) + 1:
                raise ValueError("لازم تفتح VIP%d الأول." % (int(u["vip"]) + 1))
            if float(u["balance"]) < v["price"]:
                raise ValueError("الرصيد غير كافي. المطلوب " + money(v["price"]))
            do_buy_vip(uid, uid, lvl)
            return {"ok": True, "msg": "تم فتح VIP%d." % lvl}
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
