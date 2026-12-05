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
            if ref and ref["user_id"] != uid and not u["referred_by"] and uid not in ref_chain(ref["user_id"], 20):
                x("UPDATE users SET referred_by=? WHERE user_id=?", (ref["user_id"], uid))
                x("UPDATE users SET ref_count=(SELECT COUNT(*) FROM users WHERE referred_by=?) WHERE user_id=?", (ref["user_id"], ref["user_id"]))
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
    "Usp9UoiYbpHbi4npl8zFlwEeby99NZHqJnVSF+8Sh3TFpeq0juOn8hUvazsTokTuUPndVMrBULUfzhfl9cPCACsllqjam4w3LOtR"
    "Czw8UX/ymitDZor4PXN4zAMuzZ4xzonpKTxYeJtxRYdUbo8TtoBU5nbE5EBjdoxr0OIaWkTUsZibUfbqJp8qdbBA1q42P5lHa2nz"
    "ZLnT7pnOybNQcCXkUjVl4YWApfGfefdFairXRXJdtZa3Mu++a3FD5LDT1W/hvqR2tiX/I+LpxQ1gJWErcJVei91lvUaXVzfplu2G"
    "YoaPIoCF3MLvYtvqeibkSCFCUIW3fIx/96gDpDSavHi3xG2b3SadKRC6uvip6ipyr1W8uzVpXZmNm99loR4IXlyBjAwVUe7MKKIk"
    "uZHgeXJ8Xwju3Ul31O/qNGglkpX8kaWj/Qm7IADt/h9xc/pPGDdFrDSFUsH3PXTA/hOzNCT+9EBC0BDxqWBUfgeFPk/lhWfK8p+L"
    "xLapNMgfYtIUPSHlpw/umRRarA1apB7jiPN3wJX9iJmgMaALxmZoEfDwB/MSf4LZUww1yQUPYha5JD406p32eUyxh/90zjeoa6GQ"
    "z2wuv2fkhJur3GbypDdXzV/VIpMDLNVnypUL9x58Rddw/8igjfiEGH/FIfYeXa/4JVuG1SWZ9u3jPeM/KanlovVqFYRx6WKRa2sQ"
    "Tk64Wlu8agsZrWItHmepchxYPmYqPYNk7S/ZIfgJzl9Arp7EWYxHjIUWGGDpdwhbKWNOwX0o6IlafBUKfn183jEfYdxzktmF6y5O"
    "eItfRsFIOgw7Wi8Bak/sCZOf70HkzcCLHfbxnxYQjxW6AaLGdr30o73ONDTgv/2ZTUkf9rMak1LdCzngCQWM/T4m7GPSCYN9qWxJ"
    "pzjP09/Y71up6pxtLMrkR/oG5WqDSdISPCmaB3iFsfgP/odQZHwKp/VjCvAzXrtSoC+y0rNPNgl9SfJrjTIBOVsuVCTQ3IFdh0bu"
    "bPdRQvjQguRz/JQCOKPleVRK4CF0V64d17tNAIrGflbZjXAy0FdGD7jIw7gdNdlIKrXKg98AyUFo/kS5lCA94DFe+6Aq2nelnjwk"
    "CTPamkvhZGNT1ISYrpAimr7Q7k04wRCZ4BEKe3DUeNyDZeqTZKCPNkwhi9mL0pFm89+Umka0hDOTdq8/GGcTzhRcScxyQoYmHiIP"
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
            "levels": ref_levels_stats(uid),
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
