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
                     "ALTER TABLE withdrawals ADD COLUMN txid TEXT"):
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
_ADMIN_CTX = {"on": False}


def send(chat_id, text, keyboard=None):
    if QUIET_USER_CHAT and not _ADMIN_CTX["on"]:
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


def task_counts(uid):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    day = today()
    if u["task_date"] != day:
        x("UPDATE users SET task_date=?, tasks_done=0 WHERE user_id=?", (day, uid))
        x("DELETE FROM tasks WHERE user_id=? AND day<>?", (uid, day))
        u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    v = vip_info(u["vip"])
    total = v["tasks"]
    done = int(u["tasks_done"] or 0)
    open_rows = q(
        "SELECT * FROM tasks WHERE user_id=? AND day=? AND status='progress' ORDER BY id", (uid, day)
    )
    if not open_rows and done < total:
        per = v["daily"] / max(1, total)
        for i in range(done, total):
            x(
                "INSERT INTO tasks(user_id, day, price, income, status, ts) VALUES(?,?,?,?,'progress',?)",
                (uid, day, round(per * 10, 2), round(per, 2), time.time()),
            )
    return total, done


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


def credit_deposit(dep, txhash, net=None):
    cur = x("UPDATE deposits SET status='approved', txid=?, decided=? WHERE id=? AND status='pending'",
            (txhash, time.time(), dep["id"]))
    if getattr(cur, "rowcount", 1) != 1:
        return False
    add_balance(dep["user_id"], dep["amount"])
    x("UPDATE users SET recharge = recharge + ? WHERE user_id=?", (dep["amount"], dep["user_id"]))
    add_tx(dep["user_id"], "deposit", dep["amount"], "تعبئة تلقائية #%s" % dep["id"])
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
        [[btn("✅ موافقة", f"aapp:dep:{dep_id}"), btn("❌ رفض", f"arej:dep:{dep_id}")]],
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
        [[btn("✅ موافقة", f"aapp:wd:{wid}"), btn("❌ رفض", f"arej:wd:{wid}")]],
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
    x("UPDATE users SET tasks_done = tasks_done + 1, total_profit = total_profit + ? WHERE user_id=?",
      (row["income"], uid))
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
            if ref and ref["user_id"] != uid and not u["referred_by"]:
                x("UPDATE users SET referred_by=? WHERE user_id=?", (ref["user_id"], uid))
        if not u["seen_announce"]:
            x("UPDATE users SET seen_announce=1 WHERE user_id=?", (uid,))
        start_view(uid)
        return

    if text.startswith("/admin"):
        _ADMIN_CTX["on"] = True
        admin_panel(chat_id, uid)
        return

    st = states.get(chat_id)
    if st:
        action = st.get("action")
        if action == "adm_amount":
            try:
                amt = float(text.replace(",", "").replace("$", ""))
            except ValueError:
                send(chat_id, "اكتب رقم صحيح.")
                return
            st["amount"] = amt
            st["action"] = "adm_reason"
            send(chat_id, "اكتب سبب التعديل (هيتسجل في سجل الإدارة):")
            return
        if action == "adm_reason":
            states.pop(chat_id, None)
            admin_apply_balance(chat_id, uid, st["target"], st["op"], st["amount"], text[:200])
            return
        if action == "adm_find":
            states.pop(chat_id, None)
            term = text.strip().lstrip("@")
            if term.isdigit():
                found = q("SELECT * FROM users WHERE user_id=?", (int(term),))
            else:
                found = q("SELECT * FROM users WHERE username LIKE ? OR first_name LIKE ? LIMIT 10", (f"%{term}%", f"%{term}%"))
            if not found:
                send(chat_id, "مفيش نتائج.", [[btn("⬅️ اللوحة", "adm:home")]])
                return
            kbrows = [[btn(f"{(r['first_name'] or r['user_id'])[:20]} @{r['username'] or '—'} · VIP{r['vip']}", f"adm:u:{r['user_id']}")] for r in found]
            kbrows.append([btn("⬅️ اللوحة", "adm:home")])
            send(chat_id, f"🔎 نتائج البحث ({len(found)}):", kbrows)
            return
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
    if data.startswith("adm:") or data.startswith("aapp:") or data.startswith("arej:"):
        _ADMIN_CTX["on"] = True
        if not is_admin(uid):
            send(chat_id, "غير مسموح.")
            return
        if data == "adm:home":
            show(view_admin_home())
        elif data.startswith("adm:users:"):
            show(view_admin_users(int(data.split(":")[2])))
        elif data.startswith("adm:u:"):
            show(view_admin_user(int(data.split(":")[2])))
        elif data == "adm:dep":
            show(view_admin_queue("dep"))
        elif data == "adm:wd":
            show(view_admin_queue("wd"))
        elif data == "adm:log":
            show(view_admin_log())
        elif data == "adm:find":
            states[chat_id] = {"action": "adm_find"}
            send(chat_id, "اكتب يوزر أو ID المستخدم:")
        elif data.startswith("adm:bal:"):
            _, _, tid, op = data.split(":")
            states[chat_id] = {"action": "adm_amount", "target": int(tid), "op": op}
            send(chat_id, "اكتب المبلغ:")
        elif data.startswith("adm:vip:"):
            tid = int(data.split(":")[2])
            kbrows = [[btn(f"VIP{l}", f"adm:vipset:{tid}:{l}") for l in range(i, min(i + 5, 10))] for i in (0, 5)]
            kbrows.append([btn("⬅️ المستخدم", f"adm:u:{tid}")])
            send(chat_id, "اختار المستوى:", kbrows)
        elif data.startswith("adm:vipset:"):
            _, _, tid, lvl = data.split(":")
            x("UPDATE users SET vip=? WHERE user_id=?", (int(lvl), int(tid)))
            alog(uid, f"تغيير المستوى إلى VIP{lvl}", int(tid), 0, "")
            send(chat_id, f"✅ المستوى بقى VIP{lvl}.", [[btn("👤 المستخدم", f"adm:u:{tid}")]])
        elif data.startswith("adm:block:"):
            tid = int(data.split(":")[2])
            u2 = one("SELECT blocked FROM users WHERE user_id=?", (tid,))
            new = 0 if u2["blocked"] else 1
            x("UPDATE users SET blocked=? WHERE user_id=?", (new, tid))
            alog(uid, "حظر الحساب" if new else "فك الحظر", tid, 0, "")
            send(chat_id, "🚫 تم الحظر." if new else "✅ تم فك الحظر.", [[btn("👤 المستخدم", f"adm:u:{tid}")]])
        elif data.startswith("aapp:") or data.startswith("arej:"):
            parts = data.split(":")
            admin_decide(chat_id, uid, parts[1], int(parts[2]), parts[0] == "aapp")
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


def view_admin_home():
    users = one("SELECT COUNT(*) AS c FROM users")["c"]
    dep = one("SELECT COALESCE(SUM(amount),0) AS s FROM deposits WHERE status='approved'")["s"]
    wd = one("SELECT COALESCE(SUM(amount),0) AS s FROM withdrawals WHERE status='approved'")["s"]
    pd = one("SELECT COUNT(*) AS c FROM deposits WHERE status='pending'")["c"]
    pw = one("SELECT COUNT(*) AS c FROM withdrawals WHERE status='pending'")["c"]
    bal = one("SELECT COALESCE(SUM(balance),0) AS s FROM users")["s"]
    text = (
        "🛠 <b>لوحة المشرف</b>\n━━━━━━━━━━━━━━━\n"
        f"👥 المستخدمين: <b>{users}</b>\n"
        f"📥 إجمالي التعبئة: {money(dep)}\n"
        f"📤 إجمالي السحب: {money(wd)}\n"
        f"💰 إجمالي الأرصدة: {money(bal)}\n"
        f"⏳ طلبات محتاجة موافقة: <b>{pd + pw}</b> (تعبئة {pd} · سحب {pw})"
    )
    rows = [
        [btn("👥 المستخدمين", "adm:users:0"), btn("🔎 بحث", "adm:find")],
        [btn(f"📥 طلبات التعبئة ({pd})", "adm:dep"), btn(f"📤 طلبات السحب ({pw})", "adm:wd")],
        [btn("📜 سجل الإدارة", "adm:log"), btn("🔄 تحديث", "adm:home")],
    ]
    return text, rows


def view_admin_users(page=0):
    per = 8
    rows = q("SELECT * FROM users ORDER BY joined DESC LIMIT ? OFFSET ?", (per + 1, page * per))
    text = f"👥 المستخدمين — صفحة {page + 1}\n\n"
    kbrows = []
    for r in rows[:per]:
        flag = " 🚫" if r["blocked"] else ""
        text += (
            f"• {r['first_name'] or '—'} @{r['username'] or '—'}{flag}\n"
            f"  <code>{r['user_id']}</code> · VIP{r['vip']} · {money(r['balance'])}\n"
        )
        kbrows.append([btn(f"{(r['first_name'] or r['user_id'])[:18]} — VIP{r['vip']}", f"adm:u:{r['user_id']}")])
    nav = []
    if page > 0:
        nav.append(btn("⬅️", f"adm:users:{page - 1}"))
    if len(rows) > per:
        nav.append(btn("➡️", f"adm:users:{page + 1}"))
    if nav:
        kbrows.append(nav)
    kbrows.append([btn("⬅️ اللوحة", "adm:home")])
    return text, kbrows


def view_admin_user(tid):
    u = one("SELECT * FROM users WHERE user_id=?", (tid,))
    if not u:
        return "المستخدم غير موجود.", [[btn("⬅️", "adm:users:0")]]
    dep = one("SELECT COALESCE(SUM(amount),0) AS s FROM deposits WHERE user_id=? AND status='approved'", (tid,))["s"]
    wd = one("SELECT COALESCE(SUM(amount),0) AS s FROM withdrawals WHERE user_id=? AND status='approved'", (tid,))["s"]
    pd = one("SELECT COUNT(*) AS c FROM deposits WHERE user_id=? AND status='pending'", (tid,))["c"]
    pw = one("SELECT COUNT(*) AS c FROM withdrawals WHERE user_id=? AND status='pending'", (tid,))["c"]
    text = (
        f"👤 <b>{u['first_name'] or '—'}</b> @{u['username'] or '—'}\n"
        f"🆔 <code>{u['user_id']}</code>\n"
        f"الحساب: {u['account_no']} · كود: {u['ref_code']}\n"
        f"المستوى: VIP{u['vip']} · الحالة: {'موقوف 🚫' if u['blocked'] else 'نشط ✅'}\n"
        f"💰 الرصيد: <b>{money(u['balance'])}</b>\n"
        f"📥 التعبئة: {money(dep)} · 📤 السحب: {money(wd)}\n"
        f"⏳ معلّق: تعبئة {pd} · سحب {pw}\n"
        f"📅 انضم: {dstr(u['joined'])}"
    )
    rows = [
        [btn("➕ إضافة رصيد", f"adm:bal:{tid}:add"), btn("➖ خصم رصيد", f"adm:bal:{tid}:sub")],
        [btn("✏️ تعيين الرصيد", f"adm:bal:{tid}:set"), btn("👑 تغيير المستوى", f"adm:vip:{tid}")],
        [btn("📥 طلبات التعبئة", "adm:dep"), btn("📤 طلبات السحب", "adm:wd")],
        [btn("🚫 حظر" if not u["blocked"] else "✅ فك الحظر", f"adm:block:{tid}")],
        [btn("⬅️ المستخدمين", "adm:users:0")],
    ]
    return text, rows


def view_admin_queue(kind):
    table = "deposits" if kind == "dep" else "withdrawals"
    rows_db = q(f"SELECT * FROM {table} WHERE status='pending' ORDER BY id DESC LIMIT 10")
    title = "📥 طلبات التعبئة" if kind == "dep" else "📤 طلبات السحب"
    if not rows_db:
        return f"{title}\n\nمفيش طلبات معلقة.", [[btn("⬅️ اللوحة", "adm:home")]]
    text = title + "\n━━━━━━━━━━━━━━━\n"
    kbrows = []
    for r in rows_db:
        u = one("SELECT first_name, username, balance FROM users WHERE user_id=?", (r["user_id"],))
        who = (u["first_name"] or "—") if u else "—"
        handle = (u["username"] or "—") if u else "—"
        extra = f" · {METHODS[r['method']]['name']}" if kind == "dep" else ""
        text += (
            f"#{r['id']} — {who} @{handle}\n"
            f"   <code>{r['user_id']}</code> · {money(r['amount'])}{extra}\n"
            f"   {dstr(r['ts'])}\n\n"
        )
        kbrows.append([
            btn(f"✅ #{r['id']}", f"aapp:{kind}:{r['id']}"),
            btn(f"❌ #{r['id']}", f"arej:{kind}:{r['id']}"),
            btn(f"👤 #{r['id']}", f"adm:u:{r['user_id']}"),
        ])
    kbrows.append([btn("⬅️ اللوحة", "adm:home")])
    return text, kbrows


def view_admin_log():
    rows_db = q("SELECT * FROM admin_log ORDER BY id DESC LIMIT 10")
    if not rows_db:
        return "📜 سجل الإدارة\n\nمفيش عمليات.", [[btn("⬅️ اللوحة", "adm:home")]]
    text = "📜 سجل الإدارة\n━━━━━━━━━━━━━━━\n"
    for r in rows_db:
        text += (
            f"• {dstr(r['ts'])} — {r['action']}\n"
            f"   مشرف <code>{r['admin_id']}</code> → مستخدم <code>{r['target_id']}</code>"
            + (f" · {money(r['amount'])}" if r["amount"] else "")
            + (f"\n   {r['note']}" if r["note"] else "")
            + "\n"
        )
    return text, [[btn("🔄 تحديث", "adm:log"), btn("⬅️ اللوحة", "adm:home")]]


def admin_panel(chat_id, uid):
    ids = admin_ids()
    if not ids:
        set_setting("admins", str(uid))
        alog(uid, "تفعيل لوحة المشرف", uid, 0, "أول حساب يفتح /admin")
        send(chat_id, "🛠 تم تفعيل لوحة المشرف على حسابك.\nمن الآن /admin ليك وحدك.")
    elif uid not in ids:
        send(chat_id, "غير مسموح.")
        return
    send(chat_id, *view_admin_home())


def admin_apply_balance(chat_id, admin_id, target, op, amount, reason):
    u = one("SELECT * FROM users WHERE user_id=?", (target,))
    if not u:
        send(chat_id, "المستخدم غير موجود.")
        return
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
    send(chat_id, f"✅ {act}: {money(amount)}\nالسبب: {reason}", [[btn("👤 المستخدم", f"adm:u:{target}")]])
    if not u["blocked"]:
        send(target, f"🔔 تحديث من الإدارة على رصيدك: {act} {money(amount)}\nرصيدك الآن: <b>{money(one('SELECT balance FROM users WHERE user_id=?', (target,))['balance'])}</b>" + FOOT)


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
            ref = u["referred_by"] if u else None
            if ref:
                already = one("SELECT COUNT(*) AS c FROM txs WHERE user_id=? AND kind='ref'", (r["user_id"],))["c"]
                if not already:
                    bonus = round(float(r["amount"]) * 0.10, 2)
                    add_balance(ref, bonus)
                    add_tx(ref, "ref", bonus, "عمولة إحالة 10%")
                    x("UPDATE users SET ref_count = ref_count + 1 WHERE user_id=?", (ref,))
                    send(ref, f"👥 عضو من فريقك عبّى رصيد. اتضاف لك {money(bonus)}." + FOOT)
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
        send(chat_id, f"✅ اتعتمد الطلب #{item_id}.", [[btn("⬅️ الطلبات", f"adm:{kind}")]])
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
        send(chat_id, f"❌ اترفض الطلب #{item_id}.", [[btn("⬅️ الطلبات", f"adm:{kind}")]])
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


def web_payload(uid, frm=None):
    frm = frm or {}
    u = get_user(uid, frm.get("username"), frm.get("first_name"))
    total, done = task_counts(uid)
    day = today()
    prog = q("SELECT * FROM tasks WHERE user_id=? AND day=? AND status='progress' ORDER BY id", (uid, day))
    done_rows = q("SELECT * FROM tasks WHERE user_id=? AND day=? AND status='done' ORDER BY id DESC", (uid, day))
    team = q("SELECT * FROM users WHERE referred_by=?", (uid,))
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
            "team_size": len(team),
            "team_recharge": sum(float(t["recharge"] or 0) for t in team),
            "team_withdraw": sum(float(t["total_withdraw"] or 0) for t in team),
            "first_recharge": sum(1 for t in team if float(t["recharge"] or 0) > 0),
            "first_withdraw": sum(1 for t in team if float(t["total_withdraw"] or 0) > 0),
            "team_new": sum(1 for t in team if float(t["joined"] or 0) > time.time() - 7 * 86400),
            "team": [{"name": mask(t["first_name"] or t["username"] or str(t["user_id"])),
                      "vip": int(t["vip"] or 0), "joined": dstr(t["joined"] or time.time()),
                      "recharge": float(t["recharge"] or 0)} for t in sorted(team, key=lambda r: -(r["joined"] or 0))[:20]],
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
                for k in ("brand", "theme_a", "theme_b", "deposit_address", "deposit_min", "withdraw_min", "announce2"):
                    if k in data:
                        set_cfg(k, data[k])
                if isinstance(data.get("vips"), list):
                    set_cfg("vips", data["vips"])
                if isinstance(data.get("wheel"), list):
                    set_cfg("wheel", data["wheel"])
                alog(0, "تحديث الإعدادات", 0, None, "")
            return {"brand": cfg("brand"), "theme_a": cfg("theme_a"), "theme_b": cfg("theme_b"),
                    "deposit_address": cfg("deposit_address"), "deposit_min": cfg("deposit_min"),
                    "withdraw_min": cfg("withdraw_min"),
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
        _ADMIN_CTX["on"] = False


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
