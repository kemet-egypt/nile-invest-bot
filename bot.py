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
