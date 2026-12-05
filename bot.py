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
    "eNrsvXt3XNW1J/pVVsjpltyRCmwTAhLktIzNIzzigU1y6SQjY6tqqbRR1d7FfkiW3YyBzcOOSULnnJD0yOWGEAR+BGPZ2MYGY8Y4"
    "Iv/L/9n/efQnuB/hzjnXe++1d+0q2QZ33+4To6pa7zXfa/7WOnRf0OmHUWsx6/fum2H3Pfq9TtzOVgec4Tc//mX0KP6X9YKo+9gv"
    "7wuSX97HOmECfyZZ75f30e886OB/+zwLWHsxSFKewe95tjD9sChBv0RBn8PXyyFfGcRJBu204yjjEZZdCTvZ4mMdvhy2+TR9mAqj"
    "MAuD3nTaDnr8se1Tqt70Qpg91o6XeSLazsKsx3/8/NPP7mFPP/+zPfv2s//12h/ZzTduHrtx5sYpduPEzTdufHTj7I0TN87dOPXo"
    "/aI41EuzVfrjvxyajw9Mp+HBMOrOzMdJhyfT8M2rv4zm487qoX6QdMNo5oHZBRjs9ELQD3urM9PBYNDj0+lqmvH+1C/v2/cEm0uC"
    "+bD9y/vwE+/GnL34NHzYHyzG/WAqDaJ0OuVJuDA7H7SXukmcR52Z72/fsX379mC2HffiZOb7vM0fWfjhLCwub2dhHM3AAsMoWitJ"
    "MIBhHBDrMvPIAw8MDsyqYbEgz+LZQdDp4PC3Pzg4wOifh6AQVMat4cmhTpgOesHqzEKPH5gNemE3mg5h5OlMG5afJ7Mv52kWLqxO"
    "yw2ZSQcB7MM8z1Y4j0zr0CZ7gG1/yGqazR+ihYH14zPbfwQj6/EMmpzGJrBS64d26VYWdO0K26GCvSI7gh0/fPBHs2IbZuBXlsa9"
    "sMO+/2Cwc+FHgfxhOgk6YZ7O7MCVUKP7IU4dv5DL2X6kvYM/hAvYDpLOIWfd29uDHYGnlx3tHQ8/+EChF1xPZ4Xl4gOVZFncn9m+"
    "Q8xwhz2xH9p79IAzsIWd7YWHuaCnFR52F7OZHz3wAA60m4QdvVf4YRb/mYadgm8yDtvTy/tROpPwAQ+yyR1T2xeSbbPdYEBbgy0s"
    "DUJnpjt2bF/YubM4oR32hPBDxg9k00QXkiJkWyztB72eHtJ8L24vzdrbh7ur5hU8+MhC+wFVc76y1g5Dv9NZPJh5kIYeRoM8m0p5"
    "D4h/CscTJDw4JEh++wMP/CeXcX64fef2Bc8G7ty5gz9Y5KjC7B8ozh6HNhMCiSZhNuvdQ7XVj9BQ53P4EDnrvHN+x8JD83qHF/TY"
    "HhjWO7GTZwiGMuwhPWgNoDVI3M3e/iOg6h3m95UgcUc5v3Pnjx5cMAW6i3GaHSrxH+1hEq+4YgPJ7OGBT3zI4j/+L4ew4Mx2/NwL"
    "04y1wqzcBq2ARwbZUsa3aB6ydjfnYbmOcql2Co5QA2GtSFLTTmThRbG89DeNGrmUPrld/7BAeXKjHSaFv0BaOpOxt/Bhdwt3FMcV"
    "ymWb7YURn5YD29568IeFYjUstX2nFLNOecG8Je6cDzpd7qGLOuGKhFpY3+2iwyyYT8ub/JBXStJKT6M+m8F/VHUmGUrvA+k0z367"
    "u6sH94hUeoX2WgUe1ezRWgw7XI85iiP+vbCPpkUQZfhzP894x123wgYWtgq1DHTc4468EqsJzfSCQcpn1B9OU3LbwNzJOofUfECL"
    "MosS1QKW1JQltRMcCTXkG7ckxIeElsniALh+EKchWRkL4QHeAa29kAliF73R7mcJ2C0LcdKfob9QB/1fk9NQattseWFt4ad5ebsS"
    "cB6GLuzmwekw6gABPPLIrL01MOJH71e22qP3K1sTbTP8bydcZu1ekKZoRAJNkU3I2KPC3qC/4dN8yT4smoXzqijYLZFuEawVMFPD"
    "Dja+GEPbrll5+saZm6/ffBPGB5VEv/frjukjDo+q92LgBTR5Zctok8ix4mh3/Bga++zGJzeP33xDtH32xqc3j918AxrcoUrZcyUa"
    "hfZoZfCzy2ywvs5oP4V5XsQ/TroTZzcP3zxy4/MWu/Eh9fgGgwm9cfNNOUP44xw0cU5O9+ZxLHcFSp6FD0dvnGg9ej8MSo2PVLiY"
    "7mAFxoZOBP4NI16JcbqMJOVi3IMVgh+8XUEpZP92DDYPz7B+O08SkKrTph29rcTnek1AH6rd6sRqwdUCGc6E+mZ1RRN1K2y2jyeJ"
    "1aCyMXb86MGH52175mFae2dlNBmAZ5QPwLuwKAGFUXkjsaHtlhCgzyUJIPlM/LqD+hU9jkQtDytieZPdPA4b+yYDArlCJHK2ih5O"
    "YgEgmytAsX+4+RYSgyCSv998y6EKly7SfHo00jA9fnLjLIzuLHw3+RCS4Rn44TAO4I2bvxFdf3jzyM03ttlrUE0gMJBuXEkep2le"
    "x2++5Z9+kWz0dNVfLu+Ds1jabx/Foe7yjL4TZME0Osno86IXbDUWR7hzb924TMwMe3ICB1sYn6epHJxR7EvO6jOY8aewvm/inIfX"
    "fiXnOZe1b3wO/wOpcuP08HpA/RmQq+rYUFmz6lGMTipW/ujGBZxraSc8lYBzVXcoX9+o2Lsio2bTZrX9POVIcCXFYQXfgJW8aInt"
    "UkW0GRUZgqeUFoSFTU9145Nb6KerJmP17707bot1XykxKWz7mRv/UDrlxI3PUHJ8ePOY4JXjwCnnkXHxm6d3u93bg0OTVa2Hostx"
    "F2Ts9bB/BV9mmGY1NWkt5eCnMcRVqjrzAFQAm6OwtmXxRO6YXolpNLGsxhzrGEn6HJDzsRtXSizgrlct+eXTXgKUNVTPys59oKTY"
    "Rlq6h8srZ5FXPh30M6MZorw/T9tZIDlBsyeB3r7wL3R1+wkPUpSXniaBCU7eOMkmQcGQkNg2rO3buQjVSgrWpNMR8u4SDPOwR7L7"
    "WkC/3zSR5vPYBAgltFQbVC+QIQhtRyWOSm8jroaIAKnOl8MBkZz4dpRhQ0098i9w5NKKFRIPjL/fjDWRERaenHQcwBlUz+x+tLVf"
    "Z+JT075lU4sgIuNktcJM3OHhy2YiUyryLegQrf2VR3QFPn6MRtqL+3bvZ7v27J3e8cC2OnVoi/9XOnxQL/7HGdRnsOYnGw9hpTOu"
    "AjLmzRaV8lEgz+No/B6Tdu0b9FdJO/eCed4rGvk/VpoYq56EiqeB9OjDFdTSwj6kmhWKPp2eB29/mH50GQGXpGI4OHgwpLerTt2u"
    "AiPyyaHyKJhGze/wNz8/vPnS54pVPQd0hKuoj5TEcr7FyHz9VPntp298Dqt+/OYRzyKrsLaefITiApYTO9pJY1NFGgzoCrhdx8QI"
    "TpBMo91lxHeTmvHqdxr0S+JudEVn5FsxpXqZYfRhPfTJCy9o9TE6lExc39nK0N5qPMLpNFjmlS7hGVC/l8vuxqiiCW3lIySafvb0"
    "Xp9MUr2j+7HQi1dmpLn3KAUYxVBBt03TR0Ey+FeZrOvUIzZQOdtyLENMXkoUNYGtr8UVNLUUP4FaZJP01yfQ+sfgOpyScgv9iJtv"
    "eXWIjMxx3ptGLvJxd90yiJpkY9UaKMb+YmZ0PhVeTV2iq+EUxqQvdQbjMPLv076uGoR3rA3Uy8huvoXG7s3jM+yRRzDcg1LkOPAz"
    "bOo5+Hjy5ts3TsBP/wlYjyQLVHwDBgajaG1NK3tCOqJxClHWOJ4pRf62GDSqlQK23SZ6q90oY1A2iQ41tR5UdGMLtsNHSkkxEyFh"
    "rpNfs87RdFhe0/1geHeToF/y4J2KqLXK2/HWjYtKV8rBNJXFEdhSUadyA/Q8t8wYsIuXbx5FSvErcbTZjyMZQYeFuSBL3PgtQ1MN"
    "dv0ihc4tI0Gzj7DBWuMYlBS72gI9kC9bOupwCcBSK9BdSa3UDdj8pf/rhDPxnEntqPyg5fOjaTsJB+jRteMozdi/sMdYyh77MevE"
    "7bzPo6wFvkmyuo/8vjiZTLfNqqL9OOKrUHwZi0/8ywT7AZv8wTL77/+dPbCtlcVP4HnW5A4s3+MZ2wclD6EzOMN+8aspRnJY/Inx"
    "ohkW5b3eq1B2IY8o64bRSCezbewQE/1F0MK/TE58n36Y2DbLohbS++MiVwZ+zPArIrGWPLmCLyfI/ZuYheXgQbI/7PM4zyaj1q8z"
    "auHXWBEcBvXD5DacjacZPAObmGI7HnrgAaj46i+jIF2N2kwPNxiEkwH9OcXwUAzGjTsjhp5AC8FKEGZsgWftxcmJ+6H4/ZTvdeB+"
    "XDhV81CfZ4txZ4ZN7P3pvv3QnzjGgkU7NCEnOr0fxO8ElMDcp7AdYMX7X07jaOJV0fMM+8m+nz4PM0jACQJRNolf4rYcenXbq7gd"
    "alQv61ElLWxgclsLmoPhiUWYhPKieLjAJhNoMMhyoI3HHmMPPrAd9wV3A0YxAfWQ1p4F960FWnxyAlkEdwgL0JGNUyThfbCqTKls"
    "EYwGFvEVtidJgMYm0Jimgy3pOH5CzuOpCbHwYjzfS1rxEs7q5RbHWttKzcgfsMwE/TUhZpPwLE8i9jJ8gNZwiPKUCgYZR21Y0yVc"
    "GNpesRK0k3ou0BaUdElvYoKazpJVUbjBxt8v+rxDe35IaecZGvhgBYa8HPRyrmlgZCoYZ93BYrlQOEmdUK35iaNEP0UCK1CPaKsX"
    "B51J8eFVRsNnk1yRaOWu8Vafg4nR5URXKH30WsEw9ixDKeySQ+XJiSW+2olXcMM40QStBm8toQwElpjYgwknE9uYS1BETpNIuDg6"
    "W7wF85MYppZy4hcT6pxjYmqCou/wXwoLwX9VQAP+FNYJ/AEdyJITv2otxMmeALYsw5GRjJxGqZJVLKxYKFOOxlG/xH51MNfrTU7Y"
    "uR4wYzWWeRzLvNVqFne7PWg1xjWcb+HJEEysldHy0RC2CZYcuy/DvZJvaZWtrmAfBkEYZYXv5N4UJLqgKWhEcMfeJO6HKW8FMI5f"
    "qM2a3Cb0V4p/0HbhH2q/Jrf9CsUbjMHsrpBhuhMxnExSAZKUWA+rAjOdzRYKCULZJoeAG/qK4vNSWUFM29Qoiz9rGttmDb9YCIlu"
    "GyxM98Ck3KvCmpmh+tUfaklrao6kQQvA9Pg9kCxCUmtixTMSqBNGwI9P7X/uWfaYYP4Jx9yBUmjfUNLVj8vnauL7R+d/jISftGjl"
    "4K8JTD0RRhH8MLRdsOM+EX4hmqUUHASj7iJ6OIUuyEoC7Tkf9IKoDew+el8mmAtdXiGHtLqfDqeMonScjii2Y3VS0cVKmC12EtjQ"
    "XrrF6RxBp1A7bWAYfwK/nSpt0gCcECDIX8Pcxp/ViH2tdApdeeldMN4rddQuhTk79MoMe4WU4sSrIxK+ZHOb8hXptno86maL7F+h"
    "WTZTWAcTm71xAgMOpylm8omZENPNKEmaa3uHWWa3lsjthAcZ39Pj+GlyAtrRKjgSov55EORoEIXZhP7BHrc7QkybwHXPW+AaiAWn"
    "GLNdhvZSbM9k3kJFQav4v1774wSRH/uv8iecif55Wv74H58z0UGoN1RTDdKNJBJgXqIPQ+e5w7LYjkW5drGEI9aia5UTFGeXUSxT"
    "GNPLMRgmclySDl26Zjgv8mCg2L/icO20OMogxf19EwyrI/C/wzIFjkjB2pmiYoyByl+E1ZrEZbHtMUVpYHQBHzy+GPY6k5G0q6TE"
    "R2fulawvjaVXyGgWQYjHlGXkuFpQFnQe/OtztAT/cFDrsICZ1FxTbKdwsnxaWQ8dBj6E65Dpwo5mNjk44Vdq0w/6kQ4BsqG0Bbyc"
    "uI8ITLOeMPhRt1NfxqYS6QclY3NSVPMRsKQHWSDsWE2NofNIHUl6rpDg1M/4GolC5h5Faph4PIVQN1qHy8bRAHWNO+zpyny1ETC1"
    "ggTeh9NNW/1gMClCII/GAyJRomIYBHaz3Oot97BV8XFSfEZjyloyYGwmTtZ5R7IuVsF1dtp49H7Rw49hJCg6JiccspOn04VhTlAI"
    "6u9gA8n0UStRDH7RC2jZDjSnjpiTI4kpcuSRzV7J2GkF/TiPMrOoYgOwREdFEyzy77SytCwK5U6YCQsVus0atmWP0MhXRhl5UVav"
    "1Ix6xTPqlcKobdG9gk5XAnKGRPd8Itsy0VTwz6fnQaUuzdC/0/CjVIimqtO2po36xTGhDZG+5EQ2bN9IeRCzfheCRHBBAIPYmIwH"
    "juwN+ijgBgg4fAK8pmxS9Axfl72R72Hh//yfQY6z70m/Y0KJWSmbJ0wStDx2nLDDViJ/SAYDVTqR6ogWgMjxLOVwU/i3AoRoxWxs"
    "1SHlotAeM1Lsg1SegjFPMUEdMzjnKTmUV9HJkyMHuxlXU2spXVvFruzgRFkVvWptHBCAZ99w+Sfop1lVMM3nqwrST6YgrnVFQfxJ"
    "FxRJO9XxsPKioXgsLxjIrRn2A1uAyhhUwwUbtlrsVT1kEeYdYcSiQnHMt3doJeaRzrdgHrC52aSg6aUw6rB4gf1iAmQwDGpipTPx"
    "q21VsUQavwwOsUNYt9KjUJXn4wNQnbohTx67AalE/I7JPsCDIlKIeTcTbsBvGwGEwyjn8mtorOCLEOiquS9iZQahtwn8eQS1v9G5"
    "TLepHJMwszyTUX2TGu9kuH/yfZTHYaYdiDoHBYqRfVf2NIyv8fRuJosG7TapkuIJXHuA+TKUOt2WdoQpLRLNP7vxqT5086ge05vR"
    "bNiEUW1Kf8G3pMDw5+xASF4G/kZ/qwL4t6V6PN1h9YVe0BVOiqPlFA74gZ2P7JgvgioxJfcvf1MdUQs+hed2ZGvV4RrVQnL3smTW"
    "we5JbWu1OcJ+mBp1e1JQ2TbdeeKb0JUd14yE8Jq3XTi+LL7ky2COxIO9STwIunQkgHHmKFgO4VOcYOh5MB8HSQfVrefr1koCLLYf"
    "nBTopwXu11yWJSGMnwPz0FwxUmxLQxE9oYlSHFN7S4YjYbMb8ySUledsmFONvKfSqic8ZayzOCzuK9INBvjzQwPnVxxWvFQzKhVO"
    "BlG/5IqJQRJO0LeF0x6QXCJEduLGWdMVlCvq1g5vhx0+iXJ3SsiQKdBEyh6yBFncaHxR7I4PEyYm6OviAM/dPHzjkkVrcaOhLYAJ"
    "zd0NsiMB8RKMofhlFNNBqv0VFDGNoLLwhBOYop1XfXE1d3DwP2ghiZfVaYlQ5l61KGoqvehUNrp9MkGeSFr9tEsm86QsgRJFE7qz"
    "ycjG5hexusgdKppuB+mbG3qleZvQe01sw4Tqm4cRhbNKuhr/mIUv6AievqG/tCMp8061RY0l6BurROD8mi0Cpf46mFXVPT/O25Wj"
    "yCkBn0EttfkOuwwIV6eQ9E1/LaWuVbQfRt6S8L1VaqVYTHmNTjmd0VdyojPw3rLFH9tp6/ARv4IvrmC2kfyIaSh42GB+t84KTKk3"
    "EaqHeUD4xf3QulaniYkrTC4DAW8T7iwNoOOJCcCXTkQTPsusIJLiodJYQlGJLxdEnk8bk6vccAV9K4sWoRcaT/yQCxtWie/jjqQT"
    "hL3V0kjo27s8kizOgl5pJPTt3R5JkC6l5ZHgt+OPRBBaIXiUgGjmyc9RBqhTPS2PnN9MHoRJ9SzFxOgnQbwrknh9Abo6NMpDYsDW"
    "Kq3U0PDBIg2vtOhbWdQDMtKpo8L6U8Nr0p8wXEsdiq8rexQpn25v/tRH6qjDe4X+K7FnZ26sY9BfG52FcNCwo/tfqP5+1eQwXW1u"
    "ijkofPIH5hAdWphi2ymUbtOSPjMwNOMPapi2B3m6OHmINnCGbZ9i0lNg21/1tD5rt4ypovUZPEMXYsVeBiAHZ2i/+AF8o2e88qtf"
    "2B8XfuUGwPA3EfiifDhtKJeiECa1gx3CGcyQeThFhDDDDsk0OTmEV18t2uPVucoTTYIUJuklbbB+whjBkWEuH5kEMz6LAUxcYRDM"
    "FK0F9cv8TNFUmLJxJuL/abNgpmw3wAK59sCMx24whUDFz5StBaAuywaY8RgKr46+aa96XCaxTSPuiMIGjE3TxphhJNr8tI22hkva"
    "4d0hbZELKgZQS9ga6TAySasM8vol9A0ca+K43Sw60WJFFJMNy0dXCW1uKyJ5sKnLIKcm8rJHnJZKHRMRzx+IdkKba8GHFBMVmeSV"
    "ExVRdJljrabl1hl5WqXkK8wxqnGCKBVptDQKnVddZdwLXQ3EdtoY7wKw9yYa73RtofkaDPizqHztr+R5hdeqh+7JLuo59jyq+Z4+"
    "Q0IbTX8pkoJLP0z25HG5PgkrFxCBPva9x2hVwK0VIcCejgDOuDXLduGrKs1734t7YY0wvfPFF57dx4Okvbg3SIJ+OtmLRSZqK6Vv"
    "t2EMibgnH6iTKGgINwPaEImR6t6V+oxOKokXgzSg8KbZtmJYdyrbNouXOGgQmOcUK8gMvGnl20y+LefbilRYETKj4CzywPcf5O1H"
    "Hp6f8BcuhpekvKu9naXFCPjwh0L+r7mexu7LSxh2LvCWU3snK+yZ2tx8k5R7mwhn4tCrE6/aWfXxkjOXLeVCqzRomvI2cuYevV8D"
    "PMBNkJd13S9vlL1vit0Xbn84AtLDG2dXwqgTr7Se3v7w87/e/dihX97HwSWZOYQXjOB9RPD3L+97KsabNaZ+eR8GMHDL6dv9wlnF"
    "rw8jfO3mEfE1D/ri29fptEcmIFygSxCOo0qnYj97ei+VuvHhzbdunKCvnhOdYGAFO6fv9kTdXpguih9KECAq8jyqOLnwYjzk7J1T"
    "SZp4URjmgb5BpZ+F1QIGFiOkYymnRXm5kmyYRXbbbBXvNND1TgO9f4LZhXgZ0uueynRvm5DnhbqEWqK6eKPXJaj7QaFunyN8tqpL"
    "FUjCg7TT5ASc0hyme6eoQbAchD0yByN0vqklYmO8Ow358kNYJrWt9hheinO2CGYULgFTF4J1wD5fpZYLA/Md7amByORKUMxgrqZZ"
    "alUjjJQql/A2CFDrZ5O8aIqkeU+2YAPbJBW0JQF9RLDDEzeuYBOY83mGiuwWjgFL83Yb5MRC3hPFZa6oXfTnOrukWJoE3WHYh0tU"
    "8AX+MmXwKPY4gogzOac5EV+Wv/lTUangi+jhwuTEjUc4pNOE+rxobqTTU3Jm0uEZbG9aUYfmVZxOfZXymirqdytaZo+6gugszltX"
    "nRO2SBghJL5UxypiOPuMAO/Rb/so5cb8dlow9I1PxfSDjJs237pxUQqeA1ZrFkD/C2GevwmMhnDAz20yn5PneUjloI40Wbtt2EXN"
    "z0S9+qYLFe2VM3gijIKoHcKK23Tt30eLDJ3tkpsEMz9CV1KQzBSyk+WDbhJ0tMR0wdxC0uXtpVWBuZOlKGWUyn3krPYLfAHUKQwV"
    "+LwfpmmIN/WUaog4w5uspASUeEAqKbZg8ORDB8lkXE8tr8rONcQhdcLj4k5CJnN2KmpI9LEgZDCV6ktb4XoxL4r+VtWhIrvsHyt/"
    "8GIGUFSesfoBObGgyKBUAYs3LmyISBRWwY6oovwFUI5vWeVl8EQKLcN3MtwEzHZJkAHV+Qm4Dujaq0UAOlXBD/QT5Ujm2m0SBk/v"
    "Vo2qvMH7mTVgJdTuZ0X6V8WdVVbFwXtUzOXHTDiyWE0wdUS/Lu2WtXIMq4YyvKdSzdOkHoEttKyYy7O4D1K27dYhpWoloDvTltrU"
    "KekV+HZBEPdgDTFzniXVD2ZFsB5fVpKCLH0675SqXYoJaglaFDpvxirs6CgQsEAoyPpn8E8QXlpelHWwyq4rNCZ2prohr4Z22yrr"
    "TWd5XXYxey1+dXuzmz0DC4f+DZhg6/LizaIuBEVz43OhyMD4YfwAWIE9MJwWw5R5mtIlZdemDZC75opNrY4I+X7jMxjfO+JuDGZE"
    "E95yZVEY3ijRovb1IGKMxzJ1pMpgM1bCHsg6ztoJ74Rk5SmCDHq91ZZklabdSfWKhPshWJlaxJ6m6So7/Olh3bJgIQOrCMcqrkKG"
    "D7B84L8thElfWVWCoEu2hSRpa63pZh51YekFKPo68KK4qMfcw3sC5vcFrbq5zEFnTzPS7uLGAvjz9eqdh/258Q8R0JSk8hYM9LNC"
    "Bd/OqpUyiojGjdBRWAc53IhnK3GyBN/C5rD9wYDty+f7RibgFqecUxXadbkOFIjHdAMgyWwxyJwfC3QB+9KzHQZ1N62kSnfAMCcK"
    "3WoPosWkv4LLaLwMNXPpqWgyVtdAuEsBVsZbFjVRzzePWnc76Jxeob9g8MC9iFRRcwgdu67FdsfycyQcGTlz8IxmnbkTYWL6SpCA"
    "w59wWOk2lyX6ISVsQOND6aqlVOFZpfnPwuR+M2RbW+y5MAr7ed+2jN0WkPxs2SUrsKIMq+zd6cGsOA7KjC6w7V2VnG2VlsO+cRE2"
    "/7i0UAgPzQI8KQ07qoS3IUUNQmLINvCDp52iUJfsePzGOtDNSbEa1q3aeK/NmzTIw9oPRepQ7NGNeWrIHTcUk3JFNpBcOgxwQd2L"
    "N1/XznDEjZf3FjPyjwosJHGfrcZ5UmNmSjfkdRrX74QQjNJ8ATyssN6cdWoebymeI89/prKhFptTzv9M80Y/p5PrkzWtohkQJq76"
    "t+SltEWMDhf7YVzeVoWFgnyZ0VYIT7jlb18TgGOTYF1l4lYUdYWkCj45F50RJbn2luItaTo4tPghkchvmKN6ngsOUAWroJF8YtEV"
    "ubfkKttU3lJb9ToM5CQrcGeR6VoebrHLSdZrjS3IG4rWcdtv1rxonVJQmccxfzwerDpCBrkXC+tfXdvS/TFUvo50WfRAaQ9OCGeC"
    "IoiMCOOcMHiO071EeKPjb1khOFe6CQslBkz7ona4X0JJEUi3COYKkicjk5pC+3l3kamrn0gxgQaiBYH1GAQJuFvMXMMlnIvaM0gx"
    "08Ug6hYrerw0ZYKeQ+ULLXyinBojQi5QvPOUXMD+AFSp+RHDuRfABJKeTTsLl8Ms5KkdwbXV9lyHrg0U5OMD7JhSMPiI65jdJ+a+"
    "KBkfEapLxEWYvrWVYm9knap1MUFXGXYWoVZxEanQUSooqyLb0hh7DsxnHvRVdFaUvkBkcUqdd1yBWZxSjA1mLVisKkxzgbzp1xnJ"
    "QmIPMdMz9t2W9FoEejuv0xWkUO7sjQ/lVVhuOGDfYgCUQVonURGcXhiB2Qv2TZoFCVh4QRLpaDddPqe60aEdtY0ybMMS7c6fwWCB"
    "oKRigJ+lKlSjfmKlgEt5pT6i2OJZNQSKPTCimWNCCp/TwbOEzNjBdD4oVRXV/MMSVSxiO0GzPqMZW/RldVK2mdwK5T5KUYG6YJK4"
    "indbOaakf3D0QzEkg7MpmT9n9V1pKu1URkUxdTKM2uq0RjwWIkWBODAQm0NXcyLyKNNHOHYhY1+clIFH05c5+WH4ag0seCeQ3P8J"
    "jgSdf7spOjHXbrJpYg4sbHFCgQrfasXaaHPUqJp0w44g7zmGmA2PX9GSz5oulV0klKU6XbpULvWzEEnWOtISFzP+Hto9Cz7cm5Kj"
    "UVR3jaJ5E9U0HqRoYUjHJOoM4yM8ZcGunJ+1NtKR44qAqo7ClYq2zOnqG55qLfa0RQayug6lCGqJI25CU+uo1kyItzSqx+O813GO"
    "goRjDr0qU4jOk+SRHNrL7hwMbZ00RGLIIQ16aJMTQVjEIG0/ff+nElqnUYga/9mYFUa7mkA02BYpmgeoXWMhLoW14e/DEY66F9fc"
    "R4ultoOiLV+IuD2rQ23qBzQ2ypFuMRMZ7u6VKpVaE1np9OXeRB+HGSqxqEJGTtSRggyY6FNZXBUruCLzscT67g3aSwHYEnkk7qhQ"
    "G3yYJnLGak8R8Am7KXVGKbvU55JHRaDgLXGISMEjGPr7QlwIRcfSPOH/qshWRpckgVJYSB2ygDDV+v1x3AkT2NQc/9Nn1MClq2h/"
    "iyVdPkEhjfbUzde/p3oESyPLe+Jw+HvFQuhaob497S3NkEVW1CkJOsUq/iFOSYSCH4QiQmAd4pxFi05eT47OPf4JRh/b8SAjY+6K"
    "Fg6fUJGPb5xHOaYidwV69hi7IhYm1iLiLMUxAIElq9jFIhBk2mJ78aQGaD7hfrpv1Y7V07ai3hP6TJR6oq//3/f/XdLiOcWfJ8BK"
    "Ok3JBILYqYjIg2QDnoRxpyDadA5A+XTCiDZMpBBBAdsUdmjXupv0Tef2ccclEBMccLF5wWDAKD4QRmkIlqky7WXzwsBTp56J9mLl"
    "DeeC/GVWbJ8bj/IcOtcy3oq24mEpM37Oe8jkDHPFp2Qaxwk63D4tfJRLFGlBtT4tLiT+VPo4igZaBYcGGE3wyBsY0Twi7GHlx+/m"
    "/ZiyO1uMDujBwhF3hILHEkbLcW8Z1JGOm9A7aEYXnL7xGYWEj9BFuXTe/4l9oHqaYgbyRBlVbydvZ9P9IFnimGUqMhHweVZ8J48s"
    "CTT6bWcD7fE3pfs/EC8fk4Mo0vuUO3hZqqYbF4iXQETRARmFdClCAmVnkAaviHCulr8oMDHae0IZZReh0JmCFSLinB+qjIuCeURS"
    "wlU7eN+z1jPinWOW5BHYSjkFxu0w+QxdI7qMTmGAoxFqYooA7FpHg4eJAhv9AqO/pbIlH8HSZmnLPloXK2PWyxPr/z94jaS3p7zK"
    "iyDxjohkntN0fHaFOfod7yImMj+Dyt4yMkT4WDubrxv3Eal8IQl51EnBMwtTkLokaGkGNFgcGn1pWyTwf1QsU8lY9MKhvBOP2e8x"
    "4uXjeAu5msVJyobFUx1ghuPCPztJ4uMDZjiYJCE9lAHC9TMM9YmJfIizMsE3wc5abH9EW3maFORbRoTYw8lxhoTSbi8GqP14ezHC"
    "izXp4Go+D0FWB4bl6Rijg2sRD1Jx4DGNy8AT8LDm8zSMMJpETUkhdAwo9iKZKnS4IGMZ4vW2N8iDOYW0eJykz1kUkJ+j6WNNjSqS"
    "uL8giJUyX4gbyBvDtfqcNIS4kgT1npjoHKhM1u3F8yLVAgMnQISoNtVI8SKvlPXxcIJUEOx8Sruc8K6hO7JEibrEYKThcFYeSJtj"
    "pE9E/p3FM0y5jOZg8DnsDVdsMYgy5IJV2AWb2KX6B6u8ZRu0UjirW7qV94cW3BnBBGJYJ2TG2Y3zxuI4hq4dKi5L6ItnDGWIzU03"
    "0U6J8B5aUluiqAcjKul1VlCxEn9gWieYy7iY6OAu8jBRigMIa1XnqgBfWU5Hy813OWG5W1JTFS0o7XOcFsr3WLUH1XI8NL2qZetJ"
    "BUGBDmK8XTrVwkmcfCrvruxWHDcP7nyoDqOQ+D6X2X1iTGhR/wN37JgQxYJmLYIQRWADxJCfCruLXMqalHXDZQ66PVFiEcmyhznp"
    "CetYoYeRRSOO9QpYJccodDyClGwNF5My/LQYDkaRmHIKmHshXOdyVK+jggk4blrGN02MW01rDuf4CVpfVAQ0zw6m8xnkWYPK7RJk"
    "JaZEQ52eU6OfUsleRCnUCpo6CwmXi01tnkHmJla0R4tuRmiP2Ipt+kdsRS2YAUEwf/CO/rwobepT5kBXpIrTBYXHbW8dBr/TWRTv"
    "hMHfie2cU3mwIYJ7s7RzyDyFVdlZXJXKkAMYvqOHFlr+QEWLNQ03tOwIOp0Tz7Bd+x4HfyDNIjyelrcMvEkeG4pWehLkOBMiiamE"
    "FGYyDSm8JpWoOD0uNInGEcEUUIAEQNwUVsXPGMXEIwU01sHtWBXg1lbBbxIB0NPSqTeuknD9S6ECJ0HRiQ6gTD0viMK0h8TZz1O3"
    "OTdIu4BBWhNgELYlnv+I1JOTcoRXZHGcZQ+ckM6qMPm45uuCT+e8y2FSRNHjQeko1hQvgKLpLuBb2y0nUCp3QsX/yPjB1zeLLWnx"
    "75PkDAi2g6fR2Ak/gNn9KvSOb1rA6D4Hhv0tvYFx8w8iGQwZ57jUgDHCE1D2rWCAaCWJo+4UIWSCrrZ4RCPWAQIeMJxVThFPQLcz"
    "go+I0jpZ9jOagzxhfB7GB0QcrxhnjvxFbVWAYsGKFHzQg5WZGxfEi2pyHeJY2DdBBib7IEuBSNWAGT5ynrQKMa76U1MSHaKKTKCw"
    "2cGamTiXMqdSvJhAVEhQEgFhmXlUyj1wsrmvyIRTRQP4OMkZegeO8sHpcZKzilHtTIQQ82xw/8BCwRQ2QREkQCQVi5tN1KL7e5Xx"
    "PmpBHfZUH5uTK0ZW12V5NIkWLHn1Jt65k0l9/TEaskKmS/PHOe2wcxlP3Hy7dCTfYj9HkM12FIU7WT+M8kwatGjZqKMQlQgmpGYx"
    "+ezVKcyvKIFS5trtnIc9Dy5l4+/tRe5Bpmz85pU8HPAxwSlxWEanPAHksXEiCNPbh095nC48NYGeeojKXN7OI+7AVBojVGRdC6XS"
    "GKBCVUlbJ3wceIrqmnaK4SVPcRTS2zfNASpuGyA3gLo2TvEmoBRZtcNBEIHfANoQhVGUcS80RUxWnCeHr+S8EqAiCiYbpxCkEmRV"
    "KBVnoyqxKhunBhsXMmwtB66uBKq8wGH/QrdcCaKykKcbpyoRKvmy+rEGorIHwx85mGadCX4g6POoGU5l4xSBRlgnZx0xo6FYFbtO"
    "ImbXCKxi6nHQI2WWGI5ZeS6OMnCBkR4qQSuyTA1qJRsdtcLHgK3gGSQyfoQLuxBGIa/GrVDZhriVpzSdswUBYVHar7S1ZjvN7r3g"
    "7FgJubI3IHymOWfygkJeiHMutxGDEuocqxK/YmUvdDDFJYEhREGXNwWxuPWFRGkGX3kSrRYxUmCkJuCVfXhHDBqnOe81Qa4Ae/Ig"
    "ZylWa4hdEV3IW418yJV9prGKr4egVnZtnIqQ6tpONzXIlYYViugV4P8wkdKpAXYFSDJWkm4YdAW5EYRZGAmorJYSFRiWp3ejPELD"
    "PeP1KBYpuO9nBVbwgljmeiGqegqyVLReApjIHlKRsYrSuw7MIkdRLt0Ey6ImEzh6oh7MoutIM05pzCo4i9DB+H+2RCkhWqyCtlbw"
    "I1pgDPO9GG9HwXWNQmShOmSLajwRqpKzsaAtrsqeQtfa6IrGwJaCRi8048G02MvmMpGjPt1enEZHQrTsiZbjVX5QgAfIUGVtznzt"
    "2cXvOLJFjGTjb6w3EUjlOMvCHnghCWgRWMxOmG2csqmSbtC5M9iWYd0CQyUbJzWYRQJsc+1uZrXgFmWnwGQ7mtDvfZBLSsdaZD+j"
    "xpPDziO9VwzM1RxJD0sKukpQ8yo7foBxnuU4pGb6yphD4phigxx8bS5J19CrSzDtcLoDf8R5ei8BX57V4wcKwiNuvsBz8KhB8E2g"
    "Hz4IcOZtDNwrU7HFnp9Qi4FRc7F0PdSGtCqzjGN9EPtBEmx8CmTJwnbI0GlaiGEhVTtoa9H6ge8FdmNirO2twGK8hDAGLEZJ0v6w"
    "io0wMcrkFl+MholJYJ1x8dRGyWIUweIj4mJEW5qA7TbGxMY8a1gI6YUIA5Wg5A17bwWhkDkwb0UbXLQMiL9l4CEM82l32YOZge6W"
    "Y5hOpW3rAcwI0zYUuJTU0YojoGVKrbTYbh2DYGOCZTyNElImZVsDypQNH7NDtBvCH2+EltmtIx6igSGImbKMbYqaUbaQw3p+uIyk"
    "476AzTTAy6gaoYgA8zERM0WetAvbDY+NmhlHLm8JRzNGh8ORNSFPjIb0omt0gKACX6O8hruIr/kZyRXhT5FMQ4DNxqkuWGLLYaAz"
    "8ISFGE2sYkpJQJGjfpyJGAIuI7gCoOCM19MUZSMNENNSGW3zuOXrecA2vWLkygHdEPUOktAO6nhxN9rZq0DUuDq7DoCzN4giVMYd"
    "n7KvRuNY0SSwrGgxgq6KzdeicugNXqokwszpMGhOsWQlLOfxuCM8f1ggaw63GZyzN0gymOpBqeN6aGU5wSnGKZkeRHcbSoGu7Qbd"
    "iCdDoTr7g/wAtlS8aaUKrROQBMAY1cTGKesAxI/bEeGmA+5SNsbt7E14P9w4maCqEi+3NUXvvCDLp+WRDsPxUKd0f5Ll7dbCeHRM"
    "xN9XEyyPFWNrguRROqtTXJkaPM8LfJlHOXslj7OwE6qIexWmJ8b9MuHLcVA9oiLCanCseE6XvwwGRmdiMQ/HgPjsj+mwj/IlZNOg"
    "l7DFUZA+L2ycAnGThaCRU+knB1E6BPKzLxA0n7qrUQX9ES6jW9gPAFLHID70z355BOUH/4hfLVXpBf/4DrMawX8KFdH2ROqpAQA5"
    "w20EAnq6P4hB4MwLcZLJCaF1aIfMXSTQz9ARCJZBwmXO8tTDgTS9gIuA4dEyJY6HDNJ2gQr3B2zjFMVnoPkMLerAtZzGhwiBU1XX"
    "D8h7n/NTiGM+byKX9UAhMTER6LQPF6rbc6FCB4pIIYt8Crk9Vmy1EVropwsLwuCkWvqE1oUL7dY/1wCGrJ77+II6j5QDWIsd2jgO"
    "YmiaPNJ048uE1eGHzFmXjSCai6K8Z7PuaBAiVzAUYERPbJwCY09aIikbAiMqlmaGv9B8UMtXgScCiZxEUNQ5rbqbgKIX8bVHTLI0"
    "qgFBRTwHndNiz8JHTAPC9FeMkQpeSQu80gBbVO7Ggy+iTkcCGD2+GIdpSAJvsHEKUUa8OczIFZ7CBCid+oyNNcqX0Z3t2XfQ4o0V"
    "GH2ohhs9Lq3PpApypE5ea9BGu8AwQUnBMWp3dwBHcYQaLpVHRn28z1f4Ii0mMjBwaSM6QOE96frmWQj2w8ap24JEejHihEDgCEGw"
    "bS5yIDU4Ca19TDxHQ1PEVxHaACSJ7tD/NhClZwX6ZuNkX0UPM/IAxDGHOfZgEoQjopdSU8HQEAAhiDcQABzLakMXSZoZB6dx9WgZ"
    "hZ9E5e5d1NJ3bNnuPJBJdh30MUU379KptxTrclYwalLSHWBwTqE5y4BK6WgHSzvu2r2CaiLxQ2kiGtAUchvnRFs0v/H3DPRL7soX"
    "mC4KOsI4DVRSzManEZcZCQLsBIYBb2dJTMdl3wGsE3hK5PG+kk9wHa7CU4sOuHJ8CvOzEi5om05I20TPKDQjcmXzA4hEIloGQX7H"
    "wE+7rf76AWGgOpiODXS4zBO6karAMbj6yJjokHyn8FDP2uoFaQMXm5NkAebDt8HwvDmi8zwgI47ZfFpBdROQHej+HGBF5+suYKOe"
    "LSyxbf9xywB0gtodPEEHbljQKVhi5HcNHoWjFrLrAMgnMglpUUmAwQQGvTy1rQOOQAe83MwJ64hiyL7Lyj65y+Cp2y2aa+FTxmGh"
    "AKzyWO4MkEpGMUmqiJnMTakgNKP7GEJKAcAGh0KpKkb+nQRUeSbOglWUxwt4gIg7qOKQ8rCLzYotpvOKg3JRdqpFspJl7gisqi7g"
    "02Ijh23uLNTqBZmYUGgTTLqXOT7vRw5HJD9QpAzREAjshaXmiEqMI0pWTobgrUTAo43EGmr3sRZ01XHjKH7YFREygqYP4nHOfJx0"
    "inlEhQi7LNUchoUThiZfBipCDb9gyQjX3W0GwyLrCewhaCQEWwIsBbzUcmt4rGeVuqDt0oFThjd9ThAUi87uRsJjoWPIkwTHmU7I"
    "Y0dUr2DuoDMKYmeVH2yAytoj2gAVniI+Kx8CzYrIYUhs/3ZccFYSDwTFRhhiWsaozAt65EJTZfiKeCOIlog2Fs7pbZCWnKdM9PGh"
    "tBaGgbRktpebOHd7gFqltBiFgKDupExEepGUDv9phx0Mvg8Fa6FxrJv4tvFaxaSQFptDNEwHxQNn21EVaOjWFC42heFEhqMUwJ60"
    "SkRtYXysgNoyV9w4Rwtz+UI3mJdnXLfpOaGn24tlxNZunmdpu/Y9oV08CtqLSdhezMJuHnV5NPxRoY21TtbsSaH2Ilvi4Jmzim6a"
    "vS2kW9lP6K0lDH/xaIQHhnQDz4VZtxfyjjp5Hg3ItZsnBzkYFKIttYvoOi1sXO3OB8koiC5rVLIlFsx3OWxXD3Sfsz6V0K5nqHq8"
    "sMBhPdhctJAE7soaXJcougc1ysZatxrWJcuBqTQfhTqZwwUfPRVGKzxMayFd0NPBYLEHWw1KYiHudRMeKkr0ILvm8rSqeAHgNQeL"
    "1OOL+mooB+L1JCzEYj/sZkMhXk9HbG+ycXUhNxDSWnCXmU/a9B0iM6d0lHeIiqySjvYW0S487u/WvkUkioz5FpGVWrrVx4gUqgsY"
    "IcLpsgVQPbi73ez2wLvoWaKDwJ+9IF/w4brMrhahXWbzat4lmn5x6LtET/Y2rraXUig1BNa1pz9Y4IJa8Gr2cJR3iZQoKlQciufS"
    "Y5t+kq+EUdQA0TW3hMetGGd9Ms8WtRYb9iJRPrxCEdj1JE+DftatqiTKOL9W/zIE4SW7stagBt3VoLAhI1EYLIa0y5GesqHoLlkD"
    "gfJ2jSEAr12gl5Iwy9KO4dAKcNczcZTF00OeJ7LE9/2szAteeJdacpjtQg+4IhoK7tLimjST7INHNQAvq4YZVbmnapCXt8sRXi1K"
    "0Ykq1vSCvSyNEQjNXAH2svSEXdAP9qLrT/HeFxxJ0MsMNtkH9ZImAVkWpDTHgXr5VfkUs9VIY8CXX9G7jdVpXx/yq0ifbo92yyO/"
    "ZgTUvC/kDEgM00FDDoYZ8zRYKH8n8V9iKEGEo2FSHc4yvBosTMx1EkAcDEQn2ZNJyOd1yvxtBn/tkf2iyQILk2Yba8JqYfjI48Z7"
    "8zxBUxG/qB5aLf7rCU3q82bd71Xo1/N5IlLvw74c7vTzPDu4wvElnP3hYCDpDSSoMufpAR8eTTF6liMSpKipkB3EsMki/Y734BuS"
    "dYhV0UuOeUQszbBGR5PPvYT/2g2z+DndMDWtDMgwzfxGZItZLPwyrHMmiqSzLA0xeIXCHDwithjyZAo8/fmg16F1+hmQLVAcki2W"
    "xCa1VboVsJdv28d5AKmDWasFqbel94+mHcO6IdbryY2rPeB2hfDSG0K2i7a9mmG9VFuaYt1GxgR7IbUoPupyII6DwIDKBCChFBX2"
    "2wfxAiGHprkSVB5013IcsacXE96vM3I9CK8XIxgQKkCk07RxZS/Oq6KtFk5OxifGBHtVtrwHNHgCgr4Hv20N91W2gWirlIsOm0ei"
    "LWsE/DI7LioNAX65gnaEp5KQC3nBMvHCvp7auNReTG0FVg/6ejHqSnZIJDuMA/vS7EkMXsGjW4R9jSSOt4T3GqWnIUAvVX+J4Fw8"
    "KgO9nrF/8UG9RIHsrmO9QMgwcuBo8htX8WkTDfAik2rjKug5Mgi74byIVeqXlFK2V7yIlDUHeakabGMNH+6OyuguGs+ILym9iNeA"
    "oBi2hV0B1bUksmXWMruMaw0U5XYNpssUTUd4WWn6Z1bwaMjLSjq2jG8r8aEILgpo86Dfd2PS1VAucILArcYJ3LFHlvbzsCftJVRn"
    "EbOiUvTYEhqZ87wbYs4HFQP7c5knmNqh+KgGzbVXxafSNMgODn13qZtsXNp4v/7lpbwU1G8O4NqTpBRHWBDLOsrbS9O6lk2cNbgt"
    "1VfRZhvy/tJ0OcrRFLTlxs+a4LbEnPh8wRWvQGztR2wjUPESJVbX4rXmSEcy59xrJLTWUzzHLB2ezPd4OC98F6exUZ9jso5vwDbC"
    "h0/zjI+C1PpveULBUzDj0T4Z+i6T6g6fZuK1AC09sCAiz67+haZdPEjmeWhEoAvTmvMdKblYrbl5LBBy4LSoFq9VfUzVBLTlrd3C"
    "UJpNQF7w1p6kxzvqUKcReEt1thRHmF8j7AOnZwbOl2Xt2SguFGsykFlevXooF2iLJdAWaaD20KKr8UBcKIaZlptsJU/odoS+tIV8"
    "kZSxEFxoXhW7cT0ab1fjv/aElkygDxOeHfG5J338aAjMpSRPupA/aFr97tMSLC/WoUljrcwH5nqiXMIP6PoJBSBKg6hFc+0DJ4PU"
    "bIreV+IFc+momz7scOFc8/OY/GYz2GiALof7ioAucYS0kkcwpyFoLqcoM0zW5SuUQloL5noh6DCw2vU07iaOCwiL7Ya+GeFsoYd9"
    "IG07KLzEqRmXsqSeXxoguZyOyiAu2e1IKK7/hudCAb6WvbGmIxiNIFzCy3AEKDhXeKzjiM5xQVwbf1pYiEyoEm+7wjPrIc9FmfM8"
    "F721tHE16lBEZ+iDUWGvJ8QEXkZ91x6N6oD3hdouJb+NnDJgSvTInuS9DsYF94FD2bstiK096Fns7QWZfCgK7Zu9mJu3lGm81rRr"
    "/uxbjAf/24C0dgcp2yfeSOptrOULmM7d61nHDzNM+Jbo4RMB4nbgcf6z4qWkjUsF2pRrBdZuxskF4kImyjLqd4rRayUKP9rO0T0G"
    "2fpOL+IdBXCBQs8pQzCMDuZC4PFkceMSCEC0WcQBLPnBCTBSZllNeGqDRfbfa+9QRTmaJrs0QGt6v8Ft0X5wj0jBTd0z/biEZE3/"
    "nCeYa7hxaYAB2xTEDCW2LxzM5/G86rvwIBU+60PvUYHYtQJQYFzBbq6EmG/NgKAxAvKsjHbRRr9Az1Hh62lkZ90JZNbPsFv2FPba"
    "4wlDd5lj5whzXOtifN3mie/Wy1SoO8Am6GUrmByJIfEurhzSxy6+FIABsYg/hGAdaUWEcL4EJuV4WHQO4/hPdwGNVcqd0gaOtOek"
    "o5XGCxgFpYNu4TLnaeq38e7CW1UgjkDwSmFEgojjEwUgfLRiJxELFL0oyqbMDdjcbfDV7RGrtWirPbgM1PTMncRZmXgjJTmAWb7A"
    "EWq1FAPtR0DKKF5E+JjG3ghvZfwhXpzFdxJz5V8E1gdGN2dXOkg6KyyERPi9ok29XHcQaeWPx7SYN6risHsVY9+h16woF6DQJppg"
    "++VzVpQQSD+JB63iRZCW6DpAvaweV2USaDBQKTy5/sYlUiq18Cpf7MMLscK97W9cpbDawZwnqRvmmPGhrES5Ud66ysBhg1bxcnc0"
    "PEcCVe3iaOLg+1bSkV0QHvyWQFW7jdVKO+TGF2NkC4JW4UGh6HgkfJX0FXHfn8DsgwSFSZdnCc/QSkbAdo5xHcFaKUNzJs8aP4NF"
    "GQ31WCtaKzr/ms+2iLX6b7mwrFDD07Bb+i89gXSAZ32JM5FhqCtzUi5jiN7HsYi7rAnbuCtNS9W4KzeNzYrK3x7olZ2kQsl08zKm"
    "D2KIqEiIJ0X9PEI7G0VvNBx75Tkh+BbBV8XEDHwwC4M6RAHb2XyYQvPPEfgKKLwTmFyTBtmNiMHCm2YKGKyngfPC2PNwVpDwwPNu"
    "1h5EdcfjgbBeissYrD3pINg4F/eaPJrVRvOzwatZQdINok7c6M2sjS8ifPlwMVjVrwRZ3TR6Ostqog8qsw+ueBanzd/PsuuHiNWO"
    "03HgV8+LJjLaOOsdLVAIi3ESjPSclhySfJswSCnGGXXzKBDtN0Ff7cPMiphuKMvpvlegaVwaZ2kNAguL48PGaebMv4C/EqXoTa1O"
    "nPrQV3NgtMT1z2nxwcZnaYgveR+Af1Vp/4NaYeIWK72nBVr8YNCJ/S9q4c3o6rf6B7USjsbWxmcN39KCTaGDoQ54BR01n+HPadnV"
    "6D2duNlzWqae/ZxW24x3KO4KrzxLMl77npYs40de7UkztZQe5NUTuA9+5FU8MvRqd5jwNk2OBZoTooWwm4PTElRhr0ythvCrFxS1"
    "m8e14tT7vJa7wc6jBmYLSwis5/jLwPfDntfKeSeQ+5qC0Zk1eF9LECpesoCP5PAkVPvS6HUtqzbJEi1l1NIOw2XRHb+xemkLx9/k"
    "qa2g14npNsyg0VNbOV+O8VFwm+TqH9qiDuoe2jKNVXw9DIYVEJXgS+DYi7mQuRqLJWuM/s5WUDmm0kNbfBADbeoKQ5BYxKji6mNB"
    "/UNf2uKsneMVBPUvbWmZTm9tWVzhxWKB2EYjIbF3uO6VLdU6vpwlZPqQZ7bCpFy20SNbeh6BrTyGvLJlKqEFuPFBFrbjGujVPqWV"
    "6dpEV7iU4FdOYUtnVDy2xVNxd0iQ0GUzvTr4lWk6kWo0GOutraI+n6IbUhIns6Tha1uWui+04nlsy1250nNbmgjdXpxWR31ta+NM"
    "IF4xCsTNTJhizXwtWhXu+HNbciwBvQ2iteAsS/FOt4R3QDokGx9YxCkq3BnI1b76TvGuDfPWViLv4ZM3hnAUlrVwK2XGoAjTlH5P"
    "Y66ACWORJc8jUqi8o+E6e/NeGuDrWiGKSs2tmC3N6KnwnqI9QZQxW8WbQ4DmoM0COaD4COaDl+N76jmt4gxgSvN4qVRGF55I4xAz"
    "jD6wTcQWA2eMFgJvhYMvhAs2C0IdLJ42J8J8Jd84A6oNPVVs1jylITrDqx1li3zLwKry1j63cSYK+/FID2ihcOwPqydMT7uUB1Nl"
    "WdgjP6H1NN761MnbeErubI96r2fjg16obMJm6Cq7SU3Rop14q69pGbZZDgRPFHea2CnNpcY3HkQBZrWfs4UA/N6o7hGtLK80Wn0v"
    "aJHNSs9UwRj1o9cjP6FVasZ+Q2vcJ7Q8jT4PvJMGSRhvDU3lMWmQW0NkVNoM7Yw3wlOZ5mQjw1/ScuRp43e0tJ3jMKEXUqX0FKi+"
    "A6pkPahK1QB5Jil/HFBVJXM6L2oJDt3qk1pjyuatPas1XqcNntYKEqtl/9taQf3bWtpZuIuAq/259M7knPFtLXDskJFiA72aVfFN"
    "WBK0v/jGuYB0oXnhuMFzWkF/HlfJasPzlJblKpbRVr1S0Mp9Sqs/SEC+1L+j1Qk6vMFDWtY21r+kRQG8ok5o9pIWed+sT2Geps9o"
    "ke/thJlrQFiymKjCuAn91zyotfFZJ+xSdEY8qmXN5zajsfDZNCQhVHo86gVt+S6iiEihKdofhPwgat1uEAVNXtNKA/malh2LrXxM"
    "q48nFxRLtZamAomF8aS0sPAjPKUV9jnpJQpbjPCOFhZPi0Mc/ogWducEiIc9oRUKMil30+j9LBM6a4LDUppKvJ9lFqQGjPV01AXO"
    "hr0K0Xqofzxr4wuYPBFwZs7ARns8SxzBmLezFuPVsd7MwiO+XpDqMx1uWmr4YBYP6XyP8Wj4K1lBcc5VT2TxxC5W/ThWnuhDEwd1"
    "9bgK+MZ+yJX6fcj7WN7gcZP3sQoVW0ySRw3G6ineXoybA6zA/Us5G+Qdc4Ym3sbSh2cFUNXj5qSt0ZtYmiCWSflqshgPRbU/NzKP"
    "ojagWzvwQfgr2r7Z6gNY3g5KHovnmaomgCmYAwUc7Rh/ZVMuWEodgFs0YlNE8c0rK8TZ6NGrvfhEgHi/UlY0x4XOu1fF3ytevrL6"
    "t05263BS//H1HrTOUlh6sEfjukevAu+jV48HUZv3grFfvTLsU0RI/ccHT3D0g8isGgKRcssyPN2wkOReYNSTYRIUjonu8htXXfQu"
    "2+ha4utWaKm12LMxvraAp1i4JeD794PIYoVmr1rphj3vWWmDsCkQag8Y6mHCBhxfsoqbw6BsQSdOVIAD7fOacQFQc/iCJQZLjNGO"
    "DNThNRgosN/B3Kt4wSqPTJ5LJfxpP3Bp0I9TIfboNSv0ZYK7A4QKMmFrdzgMQbkCFEtE36mDDyzGYFUEvdv0clVAL8sEiFmwdL//"
    "4ao2jo2CIxmsSyfww6FicxBxr8Ch9vRYihdSwBIsEI1EtBZiUcgmlacb5iBBPsMUqFeYeuIRpkCS7GDjg24Y2Su6qq0A9Q2tJHkl"
    "UjFiytE9hoH67q3cnX+5CnVuH/xbkNv5PHmeYhqrDBW8beVQfkPu+EP3ygNVKb1MRQAnPG+0X6bCxW/TK3s5PU7liBD5sneQJIiF"
    "oxMMzNOn/Yx4N26HwluGReIJeSX0TBWsVtiOvwMIKDDCYwwaYBBIQqGmWJRzTFPQEwjmg6QdsH4OFg1S48YZBDSsUj6DIcXbC396"
    "TnQm1034lBH1DoxgsQEeS5KH+916iwo9WKE0iLPBwEAroZ/jyVeHLB8gqbgNbmWap5a6UayP5Qoez914h4rOifXSKq+FS0vNRH3x"
    "MYg8QDi4zpfUvt7de38qFu9PYZZeH039oEfWBCwvfdTytB+sxgjlswMi38pLU2OK0lqIk2gYcyKCO/qUlBUYFYOem5JxWHokCd/O"
    "aoZrKg34u/mCVHm+JOx1bCOOSBfIcJw64JmlnZVrsVOuzJ18OKocFWmxhrGNO/xKFO8UmgPjSUCVRFbtABzU+YBhEjrJSnqJK6bX"
    "oXB9NYtWgJgsN6yYl1L5OlQpGuEFL4lYMDY7TyMtNO4GjgeicHPY0qo6NyKzEMOUyOiu/9jsWag0x1Wiw7dInBB14q0/CkWRQnWa"
    "p+KFTHRDz0KNBFn6aTtPEiS9HMGdSZxM4RNWG6dgsj0KOEd4StDsTag4IVMK34QKO/GQR6HQr++HmT7THRunhM8DpXjQmDJ6cx1U"
    "DEZP9RyUqlEPPDV5FapXOnIuPAtFU8XkFd+jUMvxsFehMFpdyu+6ba9CmfSOlJszUExTQKslZqvoHHHCLPCeslvqIEl7de1vG45U"
    "ymvAC1oGaPHQU1CBegkqRrMCaZGOcbSIrUj5QxxSkpdwSJv/vvnl5vrm+c2vNtevv1PGI23+GX69AP/7avOy+t0+g9r8y+a1zav0"
    "O5QaD5+0+f711zavXX9j8/Lml9d/W8Yqbf7t+uvXD18/vPkFlLhSh1ja/BBmchFGgmP6Ev4yo65DLtEkP7v+2vXXNz+HTtabIJh8"
    "XW1eYZtfwxfQBIPPF68faYxm2vwr1LwI67B+/a36hobAmjY/vH4UGjl8/QiN6Ato5XyDUQ2FOW1+AHO8ItqWzTCcPfYE6/b15lfX"
    "377+JoMF1PQi96oh+Gnz366/zaDZ31z/A7XPNs9ff5sG/iU19uXmZfwe/rkGHXwF/362ec3pT9FnPT5q8/8RY7+2eQlaharXf3/9"
    "N1BZjP36O7CtsFZerJSqin1+DVUO45JUYqZkadjTi5ufwxIBbcOmrMP/YEt8ECovSV2sxVRtvg+F1RrJCu7C4ZfXKpFWuOg04Qul"
    "Wj7Y1eZfYfRfQIlrTssF/BXQMs7hHM1cl6nBYcFKrTOifeTyq0BUR2Tdy5uXGwGzNv+Iaw3bQlTydXFRlAyowWi5LZxXyyKFwTCk"
    "llMb9rpSCg0FbG1+ANWvokiFUVRjtkwxP2wLfidaQ8lZBd6CQSM1rpfxW5t/h1F/gaw9Mohr839sXsDNQylhM7Pm0yocl6nYEMe1"
    "uQbk8RU2CUQDLIXMy5ArkcOgJb3mBVLxsEwR4GXYogrkRa0AlVw/ptmuHvBFivJLnB5ILdg7FDxHFXVXor42/wY13hCKAQWIUNOM"
    "xPpVmuthM8/hMDCprXU92hZXZl9sBgYjnX1583MxFDGv9dK8aqFhksheR+mLCu8csQ9tZwOkGMgM2oBmNYuoMRBR55r0Kwr/oVii"
    "/tcheDLZN+3j17SK52Aa2vKpwZWNWtMhaFRWpDGFbEP5ZOmGGryZXbcoWa81Ap8pQSN04WeCR7Wtc3kYFA3W9gu0XoC6vjLyqgKR"
    "5tWI97MyR3sBak7tyzDI33roowaxVlB9YBOh7KvUR14Ym78NrZGuv90c1uY3D6551HM90g1k83myW67SRl4GDr9I9vg17/SUEPGi"
    "4NDYJitL2qPrwxuwdrdc+byzsX54nLBbwMB/G0cPYwap8xrpjK+MaeCDyrn9XStYP+vjwOYammxTDJjEUfGN8XQ1Rl25VY8tVUmu"
    "BZlSMpIKw8DtUd1df30M4B0s1UWiUiGugB9x6+TGoRr9HRo4VX1UNnEngXnW6AR5riurZtZaeuFqHCUX4kuSM4dRpq9XcNnlOwPZ"
    "I+JWg9CU+DVNAVQ7/HsFBv8H9HgqR0bMKxoQfHwBfj9Pa35JahiyM77W22DopQrsZ5nAZPd8DiL4S3JgL8vl/UIqjXsV/AemzzUy"
    "50CCCogG2PqoZXFxNVYM3SJYxauS8P/jHyTGvqY1Oa+0k/JZwZD6jy+BvY/SPoFdINwQ9HAvUkmyio+CwHv9+u8tlpliYhPLjAZf"
    "/aFIxOSBw5gu3ktoQtslgQUnk10s/nqFj0JrT1QuzB769Zq1+F/Cml/BVZpFdfqV4IJ35K4cFoY1Lvxh3CKLQ74SoRki4yuCf7DL"
    "q+TJGLNIODDAbltGIHrp6j3RHW6/7KIRFNHUU86IML9dDVw9IF+/HpCitV0jgxQ3/80lYdzu14iyv8CAmBivoWbRxCiQxWEduMy1"
    "JRBj2fawqe+iURpl+iGzWvKua+0p06oAcsRYFbv+JjnRGMbQQUIP3BHZCMsdU9xhGci2VVGHgMT+VPRQ0vtRodIP00Av0A/nx4JF"
    "Nmwb+OCPdvhy89qYiMnm/f2dPp+D/uTubQ1PWWcMFwhGmKvK3JZaFEU+qI1GYMsaYhRtDwFfDlFdTbGYZRE0xAXxojShlXUMbznt"
    "oFddMI7rkZu072IVi7XHgXCOKLqshrYI6BxDPW4Jyzl6f0NgnBTV+lobh+uCutadcKID6vRVqIR4bn5Afq5V3DjNdxHxCatmBUEE"
    "8+CxBSwX2B9kkNNBg87TnhJsekGurj4w+Roqvkbm5zv2cVAjLCisxVVp0x8Rlo1q67dlTKg7Yj82VIYRv6TTGIdxiyBRGbr82jnq"
    "8aBFsVdy8skJI/H+2yrYKFKiT3fqg6RqBCn4leska76UtFZhw60PgZRu/k87Xi0EmR1WvtIAXwq7Ik6jwEXCyEbp/G8I3rR0ZAim"
    "w1WUqyhxvjDnuyryVAlCpT26oGKTn6FRoCaiNuw2Y1EpmEIkLsQmGdzE9m7QHKxtFM+HMVxKU7rCpIFEulqK3M+JnNfRoIFNfNsR"
    "DXUAVnHYopSjE5tX0c0KMOvm38i/vYqD9a21H9WqY98Xy9t9eUSMqwyQnB+iR4ejXstxLXNQ4ZDPEBSsGlCFb1GDhzVxLzxJrui5"
    "CTC24nSgCUjWPr6rjaNVIGbBJv2KzApBs2RXvmnmXwGelYdLMi5DEZhrvqP4keC0YLIdlmea14Qj6zTI1KkAnsbrJItRgLbiYKFw"
    "hM9k2LDcdjPoLQjDc5ROcthSikNAuJT/8aV3wSqwuKQI5TG1NmZLeTI+gO7mv0kDHBTNRZIRF31YXaLl8klLCbPrlLvsGDI+8K6d"
    "zlOTKdAAzTu0JelfWcTrRfhu/juZKWhYXWsO9BX+Kp02GvI8X1wK78mmCwAWWSelTJMmYOACO9i+FX57iSLTZTIeDypcPrklr971"
    "7s7bBvUfZBLLWMDhRt3RP77T0+Lpy4fK4YRSv22AKQZXCAwHjFjaB8T6zKbcTHVHFuJ482PbU7Uo2SXTQs6ufXQEFNUIeUzG4Rcy"
    "zchU94GPnZOpazXw48I4RO6R0P3DgchE5SItRcSBrr/tBSMLc0pH8C/YEsVFJtNwrtoLaqOTQYH+xYdP1t9rhHKJ/YtAZRrS5+TL"
    "6dDX5tUhiOWKSsxw+2XM9xP5OrVA5s2/YFognXmQQDHZDtfuPqyZToa/Emf4r5H/p05txDkJSgDoV1DF5jpIYJmlgbO2Tpyuv3P9"
    "9yp8WGTiBiDoBsMoY6OvHx0JGE167ZxwpISneZGm4hzgD0NJe7XE51au52UVKig5quPipxWbovUmnIqvyx4uo8yZakA1HvzQJhrm"
    "c1DVZJ8ep9iZmyZYA7FGKScsI2GYXhJrYuIl5+8K2BoT5ci5/MoJVl8ziQ5Co9IHIOC/QXF92IA5muJMEbSqDF7cFkw2yIsvaR3e"
    "IE/8ajEpSqTjGu1+XhyCkZ3xeybllwiFnGfkdXxGft1lMuPP+zDb0nO9II9KddbxPQLfBgNYZNpdNOe050iUrwu9p8wpGYKBZao+"
    "RJ4hFpRRm8vEm4J5XJUvQMtKo2oOU4REu/EWWF3FrbvsGHjq5A5TBd90DkxFCelRa2lvufL3GFD8/+Q9uqOQdKlWnQAXiS6pVi6q"
    "/H0RyZOrfV4Yte5y0eE7tUbbgBqpmN2JB4rmxM0fkrtHIO5kfnwtcx8+F+dgZOaD/f0Vbf01Sg/8PVMpH3QGfwVP2C9QxJqinJ/b"
    "4YKvXdGNhq5IGqFzJiqDrjadwh+l4Ob135Ha/EKew3+lYi1iXSkWJ05QvwPYeHDEgO0Y0ZpwwEpZwDokDnynp6/5fPMqE9Ggq/II"
    "AJEOFjuuo1K9rDMzaT3guzsBp998Tw3B5BldIInzFkE/SKVeMPEvs7fvIFdgqvfVOpn87UPu6WBRq34prlCyobd2FcXeVSE7HfGA"
    "xjgjwfEVuSvrwkQSQrloXVgnPaWYy+VCNM0flbgLGH5vnrnxPkzyQjFiIc7M11E2OHkzpZnKNo0guGuI/80/CBdQDkscuxSSSlGq"
    "X5Abi6xI2J9jnt25bP98WQR8/fHfu31XwLeh4xzFVnvhgGd01+7kzQO+UzUniRhvIoCtvEj6jYSWnZrgAkVwU5tdUyDiFfZx2mEr"
    "PvndvLSgwVLRZl+gAJY4rKDzN51SdtV7DrV5dZYYzrPMhUXGMnKJd97Baw9Gjv+COztOFPfOXpGAuE7UM4U2KUP1CxwSk+eqRwze"
    "5rJM0LhMEUCJBBVu+SVz2HqE0oilItOKuuImBW+o5pod8qy9VaEcZvXeqgCTFUe+FO4quSm+uxVgo6wqza9YgLlcwjUyTtNFC/vW"
    "5G4FihCQoazCNCrd4CuZSor52djs1i5cGHqSwwz6ljw5DMjLY0Zhwo90G4NAe4sEcyByuQ+o/c5hFGRKMj8VOqe9TJkYJIyDBlc1"
    "bP7VNCkyYF+TQe31ujsbBBkKCwSP9qRq2eL1DUB2eDh7TCg4Y4orQJUI/gOnM3GIXpz71+TzADk1u93BTkwjhnX1cfmyh/JiHVFH"
    "YObWByuxRqODK29/KJxWuOn/t/EmiEJaoogY2/kbxtS8rLC5l8QWq81dH343BMVbKxr+tm+LGJqYKYnqAsV8dXYhFGTbhZrcyUTu"
    "Eh5zTLkJD44ebgRTwWsmsqR0zcRcFLA0WF0IyjdMPLlxKeHL+g1k96r3pW/O9ce7VGKXegzZvkli/8bVZGnjBK+7Q2JX2OuESdjX"
    "z1DXXBzx0sbVpR6PwlV5E8yQOyOe4tHG1YN4+RH1wFbjpcYXRMi64T/f7/FCzSE3QsiaG1dXeUWPQy9/+OdfcxZEnYB1abOsZhpd"
    "7SBHICtnQT/o9+Cfzjfnom/OHWxyacMuDuu8itcUBT0+KEzDXNDwTLD6zbmssDqFl2zjKN84oYsUcPxq82svXdiLtzGuBtk35/D2"
    "xfngn+8HyTfnet+cq7xmgWoA3S31eal86WXbTod3cBi+qxV+GgWrPdgJVbfmUoVv1vHuaIs4h92h8JKaUbAKw4vgQw/HOfTmhI2j"
    "fAmIuVEt/2p76w69KeHFfbtZO4zSMOrQ/VWZdTmWk+693/nJwdfvzpO8X3U/wv4gCRfLlyM8hzf0jnwvwlwnwRcJBCcEq0EC20gs"
    "UHUfAlVoeBXCc0EvZEtE/D1zk7i9uQ7NFq87sMiz6r4DNLJXQdqlvJepUt6LAf751yBKobEgWVJzq7zd4AV8MwSLL+FNcavAmU0v"
    "MhBKo1hv2KUFztjYxqXOxtXextUGVxU8x5fbeQasuxSu8gaXE7wEbFdfunghwf54ACKxqo7gFuu3qu+HXD0ge1kKDgbRxomh9w00"
    "Km6/Y0vFkZDCnlK/tQ/ZUnlBlcj7UaPbBJ7B8iA9+3jjWbgY1l4f8BRPgwF7enftnQFa8t3PUJgZLvDeESDWm7ihx4feCEASG6hN"
    "8Z7mTy/2X5WmNTQmSBOsf7GjBrD+n2ZxP8jCpUIdL2xfrxFq4PmwAp8vdYFVxg/I38eXcQ2DjRP9oA5/v5/UfaJ14jiA+5c8mnrK"
    "1heNgfVydlXtlFWqu64FtUlb7APOW02OBJffD8wUA30FS2w+FwMDegCrCxRkolSWDY5/0v3pziDiMzOqAFUan2Wxojv5/SIw6bww"
    "BgOGll7E23zpzoDe98s7CVmsTamlLIhYGkegBIsjo8GESS1cfW7jBNHCP99Xa35PY9NfCnq4Ee1ADTb45n3YGzD+cUYthlRm0VbS"
    "50ss3DgRRmw/cb0iuAnOOvFSHuXRFAuSDjUR2YSJXIRNd0CeStIoEOs9gi9/HEw6uk8b5xD6bLwW++dfw34HbIIwYf98n6+qifb5"
    "ahjNgi65FIFV2Q5lLTDkItiAeXrEkFZ54yrxxFbw4P7tfC6Mwr5tAw9DgcsKzJZf1Q/S2q17sN40FbFuI+G8n+TQfdITC6omJpa/"
    "G2qB1gzS7bRFxGm3MSZ4WygulDGSOeQWgwPYDTsq2OGCsPcspeE378OKHazEXgv7EEp0eNQMaf0SXrOchgerzdHhiOpCGy32TN4D"
    "0kaTbT7shcmYwOlSs0/yBARuuDVUtGOCsJCcYGAzI1vAjGgEeRZbaNUaAnF2xV9TRLNiJx1PsHWIH778XACEgnWMoVCPVBYUjitN"
    "NcZBJztMYhezuW6LQOQGcnRLwOPh7Q8BGs+JikvxYBXs+DKu+BnrBx+UWP6uwzd3Ez/8lLGxdOYxAzcNZpOAkk5mRRBGaqhwIaFg"
    "YZYnzdHBoOOg2mrIOhzE2D/fz8KkjAomh8wPBn5xtZtjXNAPAIbW8XGkKtzvnmwpjHrhkvaZynr6JSmCh4J7VUE2wHdiwyEQ3pd0"
    "WIR1gUv6MPOwAWp34z2QST28zNzovgqAroiDUwQXpqeUbiUMd3ewzDPY105+RzC3OmozD6YEUHMmqApoZ4AW9T/RvGDLXIQN+sBe"
    "5DAJo2YolPYZGdFhcYIKZshLsLQs87Au6ItvXP3mfRnN8cNmKSojF3FElOw3670l6fH3eVNErByfqoZb1wgBS5255lUN6lURh4oY"
    "hKNhXZ3AUxOE60tyOq6iqoG0Pgm2K2zOEnBHT0mEChyrDOulSCupEwhuiFndlXehNyA9oEt53mDOcUbBpoqGljausmzjar/YVDMo"
    "6r5vzi2ATiflMgSBqifeM0FQP/JUH5eRpZHUIE1382XYWN4xp1MuxHS/OIcxhwlFbKksUAsofdI50zGarQGCtFwVLUBNIl606P5S"
    "Pw3AooWOAivs7oJBZevOuVQ9BnRe0FuKxhv4/4JMwq0APZUABJ18kLWFxSKDIp1wfECnlqvag+Buo2XYpojRNYBryuh4SuWN91LV"
    "mAXJfCIEs7eIxzQ04En0CVQcuv7lVzAUsCh4KJq6XdwlBW2WavCW0mFX/dXCK/f0wcHDt25g8l5cpTi28+Eov1kfZPLVXAdBSaTo"
    "g1CaHzSG0i7rgif38/mETKIheElTjj2DWtvmgCpk5MZReYxyArY2uftgSGgzDYIs42SyilH0wYnc+BMe68BcSqQeJg3AjU/xpAxe"
    "FB2NBGDcjTZkH5hCE2wDwKI4rRAGA9TmhjnHQyMqixrUqWX0YzyC3lNDHojK8MNdZK75gIe789U8yYdBDZ+KURRy8Jhh7Wfuzhuu"
    "vB+DzQluOvyPAgloD4l3E4Ubc1twgs+BxQv8AUYkBuRICYvozgC+TXClVZIDPs+IrzPmPuzfbg5W/9I9hffbRy+OCh0KpKPj5Bsn"
    "Agp9g50zQ4yIQlpoAvCUOTllnFzBMJoyZpRIBkpJzEg6JJdBaSnpO6jIctcYPVKLozNxj8HxvsNLeEfRcnPJUtABkcI65JfyDE8M"
    "tLEQ6rQCmPkyPkCL7ozQPxiscefToZPi5F4CvU0xPo0PMSUw9xBW4WAYtXErQ/KHaF+BGnDflcxgS3liNm6+Fy+JOgyEBr4O+zJZ"
    "GlBKBGGT7wBM7RmQiBw2UYWPMFKjztAWgqAHe51R6AKjvSEI5xjo/mpvCZ8MBAf+Uq+LcaOlYJCq8OTthZ7tkn2Sod6mMBdYBYvA"
    "RcJfVES2canDk+8UpGw3jG81oDOyvtA+sKoFhwNXdrXHLbUUIeGEPfhv0hNnCixIRJpFchfwX4X0nJ4+LLTcMBiJ/rsfaF/HOQYO"
    "k7sG6xJRPCWYUL52gsUAiPdgTyv1ZS6+XJVlu05kAzYF42HJ3UZqeeUrhbnCrcrZWgyWCDNiXoZJtb0T2Ks5owxxVlNUc2IVyb0N"
    "QhWPNfTU9NlODahKjjvLLPP0O4mk6qozFxVBZKvBALaqsCCzVH+iaj1gkncQBOUPgLRYbRjjziKa5r55v9DcfnrxNYOPDATOxgkw"
    "t5DAkQ3QQ0iDHh1ZoG1kOwtVWCWR8GGHkSpQSYUIhBeStPGnqC0ToXoU9ESGnPEhkcChbPPmAKSDQYbP3KL5OBLsSJ3tkpbMe7mM"
    "l20NY1SO9cHirwasL0JHdGDUGwlGBBqdLQZZAFZGDkZUPoXWURLgm6URJlU0wAjtA+Js59SKDjb7YUHfrIMFJvzLPoZTt4gH2jga"
    "L0nN0iE/v8V2o14ROUi+eQyD/JgTXiEayhgf4ApnpvZ7rktZuDAE0KPSpkxE7PYAeMQhO6EaKFNdkIWg3SXgzSRQx0zm+LcGqfPN"
    "um7p2wbmlNIHWmw7C3v4fCtac0swMQI1oFMnT1+82WcyFQ6BNZjrWgDW3Fq7cuujt2+tfVoG1txae/fW2rVba+u3PvrdrbWzZXjN"
    "rbX3b330mq47KsIGKt766NittSNlnA2Oau3rW2snqeuPoZc6xM2ttcu3Pjpya+0vWAFH/M6ttcNDsTe31s7TzD9gYg0YzhT7vSa+"
    "ONYEkXNr7c1ba2dgfAxXC5s7xgrDYfSfK7RSzd9z9TcMIz4KzU3TmuBfFY0PQfRUjRpaxbHjbg8b9VDIj78Ph6Lg829urZ3Gaa19"
    "Ql+d8HXbCCJ0a+0tagoo5ihr1vdp2qX14haJkkB8Z+GXJtgid4PWjuBksP6aGAeM6DB1+3bF/FwIkt3aOrUDn3+jxv1B1Ya7ICW7"
    "kdOqnQ9p/p+WWyigagr0WwtlurX2HrIxLSHQzz9gBSpBTNTc12ofLovtsSsVkEy0eoIcL9JoYU6vw7L6cE01BWsgTtT9p6oKVP+c"
    "hnaCvjnZCPRkL8BFmt5FWu8Ph8KevMvRpIna3fK30QgLRUtxVHDAOg3qErTkh0R5SzjYHLUjHwlecMq5MCn6VXAmLPufyoApomEo"
    "8LeRQVNUc00sixEJl2ma7xe5Xst8T+aWbqghoErtwhqtwRr1cdbP0T60laaqItKqTDR1gCuaNAz8z9TTOk37gxrsFcmvdxUlYh2x"
    "OueH4LBU2/+gCZ4XElTw1SXNSMNBWWUR7WlmGEarcg7w+agyED5tgNmSLCT2jzZD6NtLNNXPG6C4qLezgvrqaxXRXDSDw2LQVTVl"
    "Qefnmp+GILvsHs/TXM8MhXc1r2MTsKnjJ+UawJdd2WGQIYgvLI31Pri1dlWbCJJGPLKnAgoGv1NZKU/A3jiGTRoW9GLDjIK4n1Vz"
    "rxcoRlbRMWX1gYy/zGx1865iuyNDQWRe9ch8UqYIKKuq2XQiY46lFnZmWkCtd42I72tPI14cmr2CReusApTm1dTeun6wmtrBi4Jy"
    "qSZ+BTrg3Trwmtd89NtE4+DaPLbblEf1N0a31dl3U36bol7tDbOXfNi3cjcjQeDAyBDLykhyXxGTME0yMiKOkkAxnGdj4rwF7gwy"
    "zh7sUb3iZKiQhEPLf1ZORNsCUvqht+RIE+kCv6cc6D/jHx+t3REMHQUOfqfW9YiiknUjlU8T1X9Opd4X6/6uGPgnVOfjrUyrFo1X"
    "4M8y3d6ruDyxglIKyfGKdaMl1sbOu5JyCKUBFCCY+H1NaQ4ziDDEn2ylepQpgfyO3wF2+IPakJuKYRsUFP+g2uvClfGx4EkazF9E"
    "Xx/rvlzK97LqPYIIJOn+G6U33mcj+zFi35woCOzB/82ECeusC0qId8g2+lTE3MS2Cv16TQdITGciYHjSWWkzvLMihgZbqffmT1RV"
    "c95WnqPthOzlIAmjbhDpKiMjEFVc8Sw5zieFfV9p01QOyNtMPVKx4EY2BCtq70P6RZp5zap/rLj3PY9h2AzGWOylxOk1PYwJcvSK"
    "h09JI7wng3OKel2pUqTXd20pv1YM4booSRUplHWEBSnCze9U4iatSkeNTybZohmQUmkq6d1St6eFe1nrHw6HV9rjqexDSIRivHVM"
    "5OUIPb5FcuSS+vndrYEzG5nizBvX89GREoT065/l+JXRU4/urFVtdntDUJ/DVWRTJGiVWDPGUNE09qJDaUAn1CrLNgo16+Gi1EK1"
    "MNELPBKAtNiiXbKBJFSdjg0uvR0qeUvo0y0PYAg41W5PBChPK+nrCHsHsWoXrYStFtqTJrnDHncRyGpEOU3ViunoDHexjOI/xJdG"
    "jMg4A67nlFh4kCZ/ZipEfdkypD+oDjA3QcNWNfkJ0fh5x/+siFL5YbK31v4HtO0HydKyHFEe1WtVYFnavTV1zvC1khdC/B+uws8W"
    "9PZQGG1Zz5+meNhJ65SpAlPrjXwLN1kMW9iolxvgbMsHo+rARa1PJe5WnahIM0aelhtF5DQ8BJRLZCtsozXlPH+ozzc/uCNIXeNc"
    "S/XhBvmFHj0i3EJhEJxVXrwSGfDhj/o7IcGPidJC4R3xCJgaeG/hSEDK+1qUr7vuKnQrTxpq0L407Xf8u9QY90vLd0WExwUFoByc"
    "FgvbFAdsz8DXwhA4sBkDUWGVl1MDEbYHUO0kNUELew42mmCGi/OuiCZWAIjJnz2mhy4I4GwtkLhwFEU8dsSEpy4T2f9J27yjA41p"
    "DO85rkQ522Y0yLFu0kgX7f2XWm6GQFYHI8aq+NRm1Eo4cvkk74qwXWqhyeVaKrxk9emFKiufY10rpuJQXeiySf7AWh/64cuFDJHS"
    "cYsf0Dwkz+QKkf9bjUHOzZrTrtbZGuyz3/JqAoAeJXdG9nFZ1PGhpAupOsVFdjJv6tHTRYr/RJ2u/84KHZRIfzxcdcFsLKqhom1u"
    "UineEwr61tpVHRA763EQxwFll4dREaXwjcYzhjKG2z66aoDkLiyS/wC9osWqHi24t5C/1NZaEfVtkb8nk7oc1fewcyUeXBmeIoD+"
    "nqc1m60LSHHvgZ8XMm77cUOGWwsnVyxwVls7p7UvI3SgCMf8xXFnoGkv9rziMMZdPReUTuwsYsgfV0hOI/PNGZZxUl3IureMRq97"
    "xVoRyE6y4YQ2P7HGEEi7rwYriK73aFhuPNeDdC8novxPWtFPC8mqdxP9ThbhOjaNo0Fr5n0xJyMq3hErLgzf0yofd83Jo2kocnTu"
    "hTyfkfSmI0F1gHox0jKm3h73SMh6Yq6LwmelALDgi0ImxTCofSEbxOQSD9WG44Lxhd+uot1WsOJdnfN6RPhDJoDxJxqWEyywkfr1"
    "jlgBvE9k+zZFQT60+KwKxV/QBZetI6U/G6lzV9D9lKZzlGgSd+MDdeZ5TZCzyZW9qNwaobMuaodByP/LfnvHhPa2djuA6vl9Gs+6"
    "CNevKfa7RiLV+CFuJPtTy855V81PeOd/9uQ+i0DCX3yXC9A0RXjkrCXc7pWLBmj4X5ulJBl12j5NWhOJ/qwmjQg3dYYJw8HJ3bls"
    "zEsy5BymmfInmb+udOffigxZCI5Ydty7Vrjbe65eZZDL0sWw9z1zycH/v33e7bujFywowaLkniVk3ma+uKNcZhqnmuJlk4CjZb6z"
    "9mBO/V3aAPp81qygCTCd9i+pCAKfLx/v3itvF4OGmVYnIZ+qvb+ss5TP0kJdFnKXKRN9neiPYk0qhnhRBeAu+zfiomKGa0yFRc4r"
    "hfAP3ACTe/6p2JaTtaT6iWriN9TRXzTwaI0+n9Smudx0ccQsQmZ/1oOzdk1ry2/zwglt3l4kzX5JiZKv9VzMKYhZlXVi09OOeXvF"
    "KF8VGbimznJFXpMk52M6oHVJs5iWH+J46aOjhstUEdPTP2Q2cHklb+tdF3qwF50zfZUmraZsoCI40vdEfKMcnZdT8ln9340LMmiQ"
    "2jOWPvMZvS9HWdksGxZn8gp0y0w3HmSdgSeTOa8o/XbSFqLXKlf1Tt7LMTwa+bY9rtfYkAhVbdTssI6alfJ6CiR0J+/1uLV2HBx0"
    "nW3oqDSpqt4jqapZ5eOCHJAr9ce6wr4DClfpqaPzY2PYBFu8IOSetQ/0UvkvIKka+p28jMSe9PRc8XRR3E3iMMKnxAj/UFSz5gd1"
    "aU1QfW1JIXZVt2t2CP67ebVJ/TIKNtP4cSGWjlgWEjLbCeY5VTSTn2VOoiCNw7sbmvCuWWGA239RyqhnHfpIaGtnFv7UuDt084o3"
    "Hd3pQMxKaOJ3VU6IPKTUOTofFou4ouSojsc5sR+Y/W9V1HpdC+JPSb+d94DiizKm4rKXcih/aICw4jaYIacO3tthrLP/ow0OQSoT"
    "B442vzem0KXOpCp53g7etsnNMgXfQg3/d1rmOytb5stxL59pYPUYHjHkJj8JuhL5zB/XUlCzi2vsZP4/C41XGoSLohA0fkmc/Pjj"
    "C3XX3NDmrSsHaZ1ZLsphEWasu/rGym/9VB/N10RQx7wShwSi4Ie1SitLJwmcVXHeNQdRZLtazRdv2N063nRYo75UM/ZlO1W4HO/C"
    "WzfxlPlsyLU8NUiscu7F7bmxx5vwfNpyekWyyeWqa1kMZzly5oqODp41NcXZzrsej7nmDqCRRvNt3xLUOA0daX27ksc7tXw8qVKJ"
    "JRWs+bLm7QhpMfG/CLwruW02lhAvIQo7pUuIduF7IB3P2977826Qet71Dsd81HtfsBqUbxt6OurEEU/DoO6SoefjLFwIlwL12ErN"
    "zULP8X4ur6Ufcn3QLt7L+wzfaIvc5ptcEWQqZ3i5Fj7q1PgGIFM3iLrdOAvGueLHGgDuE8PXuHgnDEa5t6fYRsp7PA3CJvfu7A87"
    "9CZkwAY86YdRFgR4SV+S5ZqWCnfrmBrtIIP/H1VeoGNKLsKW9HzX5Ozl/XmehFmwmKuHZysuydnNB3EaZgyKW635nvnmUZAAEURu"
    "0cK9OLvDLO4FS75rcHaHKc/yl/Nw6NU3+3gHdp51wiyMXg7yRnfd7OZZEOJVhzSdoRfcyOIDNalG19nISgV2GH6BzU/yfi9YZJ0A"
    "H6N5cd9u/7U1opT/wpp9QBF5Wv2WN/CJemjBvpxmP19KR3/MG29/RIJA4geO0c9ked4Mo6INr515IVwBCZexJQ402S2RpU2NpTe8"
    "C9tUulDmxUE3CTqcabHqvX7lhRh4ZokD/eYRMKIeQ+XdMXTRZ8gSfBQqUQs8/K4YWQ2Ia1VIDOR9rS2G3hLzVACrvsiSitHWXgyz"
    "L+h1Yno7goVR2OAeGFFhPkjyxo95Z0EPH/PpxP5rX/aZnyq+HvqQN/YAZOJMu/Yp70YV7Me8sUKB+Wsf886Comypv9VFsiTKym4w"
    "D6Oqvb3l6d0sWMqj2rtalKC+n5W4wXtBy9NAgdYu1VzAolruOALaf+WK0QKF0k1uV6noqPY+FVVHXh+Z1tyestdoWmerSnemWAVd"
    "GvBfkbIrXwpYjy/zXt2FKHbvQgmOc+9JUR1PsZcttdD4upOysnYbKutPZ8VcbinwiduT3epIt5k8EyZhXw4KjaQ0TI3Isi8toYJ3"
    "8qoS2fkSZwHps1lgxkC/YZHidgb9+WARv4RCxFR35v3uucp+gWE4LlSmXvjuhEtxtBAmfW2VV9wZ8hO1wv15oGO5iffqPSFPBdGq"
    "eNzZe9vCMyBWlpigLMvuRr2wxPq8Fy6CXlQkF6RgXq4GU6wX9HK2ZJNjmOWGHLCn+WBFEvk9ckmHNOI6cX/AXVuuxX5C5peccTAA"
    "FyVHAsMbiaPurJo18UA/j9p5D1eAXuVQVBh06FEwDu1Ai5H0W7/1uzOM1OsPq9roAW+5iOLzCHdiPBek+RIOQy6lLLOKTs1y0MMg"
    "Q/OrL3RjkjaLrYx5vYWjrgQpIMXTxgp+cbV04aKKOXxkfSlHiqm8l6IDmyGkJZtTXu/QmyiEPZqRi9vOl/LBWLdOlFppsf0yADDm"
    "rRKeFneH83mWo3je2r0RPnNEb4raC+EKN3rbe68TcVgy6rOyRlFiNr3VQVkrDrt5L26QWqgvX/ducFGDrCFWnOh9nKe9i6xolzSc"
    "tMW3vWuE7ZZuVahud8h1CUCsoZpy+V4E+rXyQoTdYWp+v4tXH8yBA0RyAqYI/XfAZwrB6l6BBVBwgllJDRj6WsLnEdIgAsUBRD6A"
    "QS82v77gRbCqrBbKFxXMaW+seEHB3KDnhn6cKwqA9XIYSWD76u7tBPgewTIYdmnVRQRzKIKHXj+wFx/vFuJ6yG0DKuySixBJg0sF"
    "dgcLWZA4wdfqawTmRCmGL4qnOoJdeVPAM3GHM4yBGj/9Nt8LsCvokgDNgjyD/6jYjSQtsml6QUjGCzlG2verQfbvB8NkCUNXFNip"
    "RfS/SEqR6ZfYvfB9tWgm7NIYtL8/HkznA5TVmX5NvsFr3aJWFvYbofKNIeX0U4vDN3WcXpo9061DSk0A90oz0JyGAuxhXB0wcpEW"
    "FmGAOubnx9artk20bhTg/H591ADyiLozLu1IcPl9eEojTx3cZpph41/gYLvJ+hR2HoKJnwOesCddAYJ/lhyozDr48gHed3F8Fryb"
    "5sY2tPHt+9xTFBfXLn+0IvJeIPv+0nlME7y6U6vFDGXUANN3OeciTQDpkghIU1H7ZEm703JB5ySa+jparCVSPcBc7C5YjC/n9CK8"
    "SydbeKA7VGrYCXsIK2SLj3SH3mCK6x4Uom/P6sBbPbybyomRO+HvyuYs7PZTQdINiqDtAnkUkp4oKKiPG4Y/2N0JMfziw2CDY6J/"
    "8mOvqS/loA+HWM8NwHdfFEuxGiyFkRc6/YwbPiqgpHcF3pe7f/qMDwMtv9WoZ4fDC2Bn+A2t0iEAZ1WKSdYA5ghQBUe1WOa9Odot"
    "eG5y9zHL+8AsZwMcgIjWhcEA+3k56LeYPNCpJP0GL3d7mi+jjv+/9t5ty43rShD8lZBoCoAEIIHANZEk1RRFWeqiLiNSqppFsrUC"
    "gQAQSiACigggk0rnWmVLsj2anvaqrnmbhyrbS5bENq1Syzd5zRt/oOqNfJtVP9D1CbP3Ppc4J26I5E0pL5ZLzEDEuZ999n3v8z7H"
    "82WDjd8CRpt0r67PGcNS0cU/tNCysSRHAsVu8aChwwTdFmerDVIaMEupYPvTocGvIwuXFQYMZ3a2BvlSYtDcCGAOYdBVxGzNT+Yq"
    "b5Q5Js7SbxqxFR/NoQZSy9l6bnmP5C7vt8Rtu4JIwDkn0FnB6Vjvc61C5O/7mVd4r/djO9r37BLvsRO8T+RQqtFDB2jkeu7dskYA"
    "rZE7xfNH5hwcUd1A5AvEE8GBm2nrJCfENJuvolAjM7LAhYHv5z3d39EqPdZI0dfx7JNkCRw4jhKJhrsfz4OEP+YYw4fFsA2KrjEH"
    "8j2J2ISJAJV3xbXZMxfv0rb37bnlxgYPoDa4JvHl26TyQtGXfcK1AawQQTtjN/QADJyG7S+XTmA7p+Di7avOGEgNOlIIrYoxW/hj"
    "a1EXw923liTK20CGViBOA/juG54zw6sVcbsP3IV1y5o/llu3WWcrZwJjpFWFJb0F/AcHrX1nxfRUS1fwA8ihn6r7t68BASDjjrNY"
    "B2vgUNaeS5II03cwRiWEaSikg6nk0r4tsSTyBO7g5sIEF3CzBBUuCTgzJ7Bi66kmAD6pKD0mmSycsYvqbCDzrkRD7CWHWyGukxlA"
    "11mIgk745K/g3opX9x2uKkSzxRYcW3jpdtzT44xy44Plg79YF5pRA/6NmB8AtrX1qm0htWtDPpUBaYkZSypwS6HdTEFI1pA9dnZw"
    "k/lidPjaPMa7tvO0Gfy27SKdxOO9cfs/c7N05rXbaBSP6Gn9PjxZ3grWzUX9MjL1xTdtSzEqlv5zgqtU3UFmJBWtDazYOhTtASpf"
    "rLPipuT7UvFS4XqC5n55h3LZaCiUw+BcWEIN5gLmgFF5D3fRNtff0Zg4EjcASa5js9CJbtm+hkzwxCUSB9TB8uqGDdyFsbBmbokb"
    "tv9GVIOxBBsnKAo0usaXwf3Q9fZjGe8B44muoYJ1sRZ0A9gjHDc0a1wS44fT60Vuufu1GX1KGVrVmJ94rsJL40Hu2ebqY+7C9AjD"
    "dhSLdyh8x4FdCZ2QwQcDGXi3jtZhvP4FcTYv8/rfdQhNhi0fcA/pCoy2EVrLFZyBDrFsEZPHSKtkMReCGFkKOY9ftr2KUnEur3l3"
    "79iunxHnYgXONCvS5fIHa3flPFiwy+V1OtTlLT8AKrC+ezvcHutiW3c/v/sHJ9wa73LJCgKQBzzuB7sl5uUNx5uvlyLihTr5Naym"
    "qwdtFIe+iDZY4EtmC1sCYFgLhMqD/N63hsDIgdAGohVi5cMm42G3Zn5wolCYRFu279mL9d07GKOTGF5uSAyfFQhMLkAosriOFzmZ"
    "sTBXnaUBu+aGERzC3DgYVipcLyJrwoslAjYubtzQ3xb+cveb0I38eEp+bgjMVeuDtZMsmAiAedt533FxQFkhMBcBqWzkt4IImMtL"
    "w/Lu/nLhhk7p6JfFHNAdrOxETKlUEIyoFeLcSkfBsFqJc1IyGuZda+EHhlMQCUMlHiQQBtWrWVEwh5F/4jCYywCfgXP3c34ADQ/P"
    "8cSZAss38fMCYmSlsjExAsgNaNfybMcNJCQnA2PUTY338Kqybw8TFoPCMuBfZ0tEzCVkxkO2FMD9TvS93x4ao9VnyKRcUMxbwd3b"
    "S9fHccYGnhKhMAAuSmRUfhzMG/7Gz4lqyY6D4Q6BfpTR/KOJg7mytgOth4IQmO1lk9EvoWVbuQPJCX2x4miSwugXbuYwAMED/Fnb"
    "Yl8mRFAia1v8C8fUO4YG9JnRL287NiP8QfkgGNY8sIwcS4cFcTA0glTRkkEwfB6WSg22RsGISmvg5O7+MnJtvzAUhogsbEGCGmTE"
    "woiSMQXIDoN52QnHCx/KwJoyNqI4HIbaDQQ5fMBgmBRxrqOIIqhD6XiYJOXWWskMhlEXTT8+CqXUO1GaPFEkzGVv48JZOYRDs0SW"
    "yHBC+CfdWlz4cUbDKONYoRrdNxxB1PZQ0r37S8MOnAltKoNGkCtsVuPxRMVcLe4UzhFslkE4hDwaGMstQs9B0rx727NF5HdOlAxj"
    "Sui8cCjnotD3NVLmqs8Wh8bvAdF0YHIisuIaThBZMIQmOM6CJ8f93jgB7PmGMWkAC7D/AAEEoWHIwTIFGYY1ttxD//sUIfOmMnoK"
    "ugfmxw0sldub+q7k+JrGG/iKrYRHyQlQhtoznAVCIHAyNoEpIAfX+GCNAieAJDnoIofHgVJwkMFDB8wkt/T1u3c8d+mXD5ZhKHG5"
    "rRpTzKulMgJlYl75xLEyL7szF8AUBMN4O3i5DQpAgjyWC5aJW2NwqjXxgJEyb4rjsUFTJAJ+el/Za6LnMTucCJl5xQJBdZkfLQPs"
    "p7POZUFzQ2VcL1yDCOZKYfrBYmXUZjC0ReoKHipeRm/1DTgjwPz/MnD9h42Y0ZgWOpWWQGBCcC4ZK0Mt8Qa2hMlo2PIEMTKcidHO"
    "WmaUDKNCwN4dinLFMTKsvOtxMH+QAJms86eW1pp+4AiZkyLbhwqbOWFnW2JpLvkr3HRHk+y1eBpWIjeghj4LeHmCATVX11ysMu5+"
    "icb7yJm5lI9m4SsRNbQccyBcoePN0VKOZyj2hdkeS3NxETkBillYPx1JcykW7LJCaWzg4zZ+djDN5eUqcEIrN5IGA2km1sQpDqWJ"
    "sXSJoBoXo2omThK/bwmxeRVK3v0mAJEM63Jzclgi0uYKVCRBmal6wy2xNq+zUgjUMDzYLSfWwOeH3Fy6+83EndHQABw2buQ8lrib"
    "S/4SQCdyF3OHCNnC9fYTSiIDR7AEIgAUdGbBBILtkTfWocVGzvVGhcE319A7bU6nXlma7BgcVPiE+sKXDsJ5K3CXhFICVDPMSofh"
    "vM2Kh4kBbg3HYd1pStrCWByuncjopUw4jqLZKhOOw0WnxGIUROS87TBTPjICVmE0zht3/7J0AkVX+CAxOawiWgoiC9iQ0Jj77zsP"
    "EJNzzZ9AMxjawVuEUcVNlY3LcZmZDYSvLSE5sAuamrQ4MuddkNoizVCXFZlDZoUJic1+VmjOpYRpIxmdw767QXFsTtJEVD4+J1mz"
    "aRCsFITnJEZcKkDnDcEBrHxAKWQPs/nEDEtTSuthOu/69t3boui6VIhODCkbAvoYXh4sPofRdKFCxzlYgF1dnwTSu/8seZ0HD9O5"
    "mN++lSWhJJSEb8SKweJwnavQkjBGShV9fmNKsM5bioElhp0YUBIONKrasmS8jg28UqwIUmx5atjOy8nv2bE7aveK1bUofueaszRs"
    "BzbyQyszcucS13MFWYE7l9CKtFDY0RPG7rwV+DFy0EN33gLOcHz3Sy/cErwTlzPYkUFa768LQ3d+6CIPaX1HwTvvLI0Z0lcUFgDQ"
    "oYs57FTYNN4MgXMmw1No0JEI/SWq+7WzUCJ8R+8gHblD3Z0odudyaPvAaqE0Gty946fwX0H8Thb+E8YSzRLzoBE9F8ekHbQkf2+g"
    "qR/puF8Q1AMMJBxsCdVaXM9F7+5fvNg7JTeq5yVn2di4qHu7+89PKKAHoYH0xkvfkwID1xaiXDUBTp2Yt8CxFo8kuOedpUUe/Ra6"
    "9FsKh0CShBXsO+hljD/IZRtNWqQYWfjvq2kH4nifq+uVNP1+X8J93jRCCmWxjOnaIwqFE2YrQqwrtw1IcxnGtQAskqqDEx4KbLHG"
    "pNFb3f3lzPW01RQGI0u+oWVkkosgk39wwu9ZCNDpW7nHGhZ0CWXeCaK2JUjBgLnXOD+L0DefjQNn01OFTPKGWOvS0ymOC7qoDWgd"
    "wrI7NosKstSwINoEm9AU8rprHY+gIhWYHsfb+IuNw0iV49K+es7s7jc2EsEJ2mKXd78MSIZZOFFw9/eea/unIFoI6AeKVaQzknFC"
    "HpA4X46fQNabOajVDFzCi3fvoJeoQ+5mMUg+2lCh19fkVwD4F/U9IQ4Kep5ZS+UoYGIfEIdVM+rpiBG6glQD93259kgtQBZYOkNL"
    "A6kaANTcsV0SKkkl76zDmPJwcYmqJqShJxAndDFUl5iOdizQhCgx4TGPNcRh6C7pIEhPx7tfqvLokwoZIsnHDYGawz/WAhdygoOn"
    "3zGWhZ9+QMhL6lOedHTQw6PXwpAg1ry/fpwBQVwHKIarRQQhAeTUq1RQkNQRKKM+lTFByUnj7ggNHjf6WHvGhqYT+mNHrkFHrMrj"
    "DAbK0ps0jbLaj8cbEPS2M3ES7b3Jg4AAWSAXRP47DjOtYLQ1s0WDfOBERHeK44IyxLNYFxEUBwqldBaZ4UIMSIFQ2pimSGkc3jFN"
    "c1bkkPatVPTQ+yD+wFqgV4Rm5SkTQfROuKa1YqvoeCiWwpn0Hy6C6KJA67i+ihO7v+b9HCJrfKIoojdtH2TnNVlQg8Cvw44j++z5"
    "G42YF0USXQ6YbIxxRIA2CiOJCDooU2MUG0ofNJAIGRNKWAUYG3YINR7X9NFLijNxygUTMZ1d0iatxhKx2TrkvpKKIpJwkh9FRKru"
    "tGfXo4kkks4eDG7h8AIng14LTGmOgIJQzezHtjuJ96AgmOgt3oQntTTfYTyR6u/QNC7O1ri3uB9tYHo6aFgkvs0xuDs09/mTmDbL"
    "6e/4eO+Gd8M7QDbvoHnl4hs/vHr++vWKFVTqFRHiU7lZv15xPHhz2Zst3HBOL6ZY5BXYzbufA6DRq4kDr1521lFoszJOiJVC4NW/"
    "9hf0JljDm3/953/76N9+/G8//te//Ouf//Vbeh9ha9fu/r/B/t3PHXozd+ENXYokb1z8zf/32d/TN3cC316y5hYgQXnNDn1ZRfAl"
    "Dkeq3LwJ86uiuBzBGlRrRzc8A7B6YGCeM+M8cPa2tbga+YE1c5ozJ3oNsH61gh8rNeNHPzJwJfawjjs1qs/wZXqtPXzjvZevY6mb"
    "xnPPsbaeOX+eStdE07KqsrjYI6ZqFqOAzTsP+MMm1qspHi4vMG1SRKXg9IqhiorwagJC4HneEe/XeNGoBNGiYoyMyiJSRq2VqsHh"
    "xcTPcgRLawUtZUysblx8G77sXL9xY93qt1oN+jud3tyRdfedWyEUeXP8vmNHTfxVheZqzamLngXxqu/Xjni30GYTiSy82jOOa00M"
    "XIjLWfVxXHLcXDjeLJoDM2LxR6wiO3cOLTuC3o+O6VV6EH5w2bLn+ihoF+Mx1Fgr1/dvQkNQCx60PoJDeO85B8bbzuzy4apaqb54"
    "7hlYkHhJxKLUqi+OKsYLtCRNaClz8vvNwAGx3XaqO9ebz7/w4n/5wdFxtfYjaPAmtnRzZ1Y3Kvj0g+cqbH3e912vWvkRbNsLRgX6"
    "yOm8AvUAYGncomPAtNWwZhDAc/ANxe4b4R57jZPERQybEfAI1dpeXJqtTHQzriNHH9UN+VWpIRc2rKU6SrURHNblUKvLeI1wF5Y3"
    "8egt5VYcK6coQsCPAn2q4b67qnowWZoQArTX9PyJc+3WyiHQ78Dp8Jro6+lFb2Ai05Hh7Ykun1lhd9VV015g4GiER1r+qFauY6Kp"
    "hhfdrId24K6iehjdWjiVGu6QNoqpe4gBSzSQeFX42LSDxxZ+I8f5rrVYO3XjgKZW3aiLekCIZVNTS+KBjRdG7f9iFAVh1ZEDAISI"
    "qz33FxMnQCiJ3AjGXkdc4FqNhTV2AC+nz4pV4w3EIyX0iO1j7mwH10h/A3X2RB0c+EZsRzwrfUJOM9Sqw/zFkhrazssJHliL/Wrg"
    "+5G2wPgisdvYtdgNKi/2Wrafroijaid2Sa4oa0Q5Mwcq3rYDx4qca4Hj/C2MEDAfFq8bCGivECpsXn31zb997/KVy69ffuOa8aPU"
    "l2uX/+5a3fDWi4XaiRjFwdxdOEa16uFCHjQ9mBU2UK3VcJ44Ey81/xgW0c85dOKpeGKRjyUJ8DmWe32NzKTvvTlmcfExPADVjwRI"
    "4HMaYpYxxOCIls1IjKZiw/gn6DAFaGzZtCYTZ4LjD2UjuK8x8NBw022AEGvDgmGAUiWeH5QBudeJtlS3BJiFrC5bimRlAXQJRBpC"
    "qagqYY6gUO792J/cEvWXftNnS6d/rxtHcg1GcBbwrIfrcQQAI35q8xMv41Gn3jDoGZU84OppwqXRRy8myCFFfoSdugxCfITDdjwA"
    "h8rLb76OXoH4zrdgG6EfqovNH9eIfDxbN561VoA+w/DZkfHs80dj/7ARYvaE2WjsA8MaNODNXuPAGe+7USOyVo25O5sv4L+oYfsg"
    "bo9IRGC4GkY8wsNES99oeNbm1uhMe9Iedzp7/Lc5OmNaZq87wBczWIfRmemu3e+NxW8oMDWtdsfeY41EjrWARgYWVNvjv6FMazIc"
    "D6nSyvX2R2ec4WBo9/E3/TRNs9WxeBM2cN7Q6mRqTbtYYgk7Ai/6k7417OGLhes5o2A2tqqtOv6v2RrWeF3UTzUOrGA5wkJWQC/Q"
    "zbra7rcmzqwOwx+b3YnROguPA6vTs43OEJ6d6XA6nhgDeh4Oh5Oh0W61zmrtrhbr/HY7ljnuDajdrmVO+x2j14Nn6GI66Mq2YMnn"
    "0XJRR9A4WsL5cL1Ra28FwIBb2NqbO7hVIyy+t7QOGwfuJJqznz7gjOnCP2gcjuYuHHNs6/kjkEt4oRb8pmanAESNqbV0F7dGDYCW"
    "hdMIb6FlC0Ssq68YFwNr7NokcF11Zr5jvPMa/LhmzUF4qVMeAd/4m/XUjQuChBY24OS5072xZe/PAn/t4Q61HGc62GNgBaiuSptZ"
    "2wP22aGzPQKOWcIijSpcArjNcaqYhsNauFboTGDcZ2CYR8pc46n3zNbqMD33PbF2JHXt4SqoS0dRmTQCZ0E2OrHEcDwikNJGwy60"
    "qkyGDV9CT0351gC0AHgUD+0IkBuNtzmeETQcZTeBn2pYbBa4EzgCh0dyQNTCnusBdcaNBw4UME3DQUwQjjyQtfb8lWW70a1Rs9NT"
    "R+EuQYhKQR+dArPXq4v/mu1uzWivDuvKOcfftXqy6i7BbfkG1MEAynFGvf7q0MB/Utulb86HABYT55AAtAlcnuN4R+kNEqXa8Wkw"
    "2rBLBrYINXeeN+YOoMXAeH4H2plPjjBxw8K6NZounMM9gKWZ18B8OuHIRvE72Ht/HUbu9FbDZkh1BJOxncbYiQ5gBLKXtgl9UEdD"
    "GHn+uEzadrzzdmvHM2s12qVBNxf+zOeA3cWV4UBKzxxh436sw1EPwFY7XdPpnk9iV2PqRiMbj8Aeofu5Baw6rI7JxmyomLBt1uQ4"
    "jTFDBbRZ7QH0uHAihDZcCJx6swfv2PE9Y3ba006fhgzyaakp9rOOEBKNmmgU56DP0jRxkfnSD/jK7ynD7MiFGQHQGaG/cCdGGkjN"
    "Xk3AROBziICnDLjS+6fuBDYRuERbVQTqtlzWfqveadWHsLKmWdP2pz1uA8aXCHvYZxtO43GXMxWbqZgptaVipckeLVtoTvwojGdj"
    "jWEhgAzuCfRFmzlFFBJQ2609bceSoK/sWk8ZJ/ViuHysvRg+e9vAM70jtCFas03fE6vQT7XX0YEHQYVt6BjTnNkOGi0mbGPhDSeV"
    "jchf0YFN7qoKVW3aQfrHzDzRye0HCq/ODJNSLxT6brbOGrvwnxUZw95Zo4MUfjju2dM+EntaiHZnt75r1s1uH9ahVzM6Jv8A4NMl"
    "CGrVjL55No2E252e4B4ss1UHZqs9NYdGHzsxu23bZHKfBqFDjhQZhPZasP71PkLoMOPgFZ4iQPXHbIGN5mK8UNEFQoCkRLtmCnV0"
    "GRhRVWsZKVUJt9HPAwZMw1ZLUAREWYDWsUQuhhkDT4DLRNBq6t0Y0L+n9GX2E30NoK942D1ZN/APHo5exKOwbXWd+mm02taWrqeN"
    "r98iKggCy+ooB3eW2LdOLXEAhgr89wTkJ7BqYpnkhEIHhsJao+MF1SdWOHcyO+7VxFa22V4O2QZFrg2ieSmyMdSHZhIVwg2XHBxy"
    "PslDyr91ump/RtO1OYohwsIL0TMOAQ4LkElT2w+1dnRwlOyHqrX3DuYwbtpRB7iyg8Ba6fUYIIrpuh6Nn1C45DQJP9NhsDx3SaL/"
    "KIT9dGBEocEQgeF6GGwXOdD6f9p3bk0Da4kOGVjsaBr4yyNm0fFBoKEnQGHO31VbtePIz/5EgsYxQ6UfrGG8hkW8eMhwKfwI9V3C"
    "fxo4wRH+QzuE59PoSz6OgQX+LuaoYr5/EQXHvDM8MNGRJhLwT2LjOmf30gOKKwBGWy+9PGAa6GSEGGh+gGKxCpm7lmR0LLPTbREE"
    "jtAFNXAjPiCjaUtS2FdoYf/kxLBrxue42ddPMiMIiLDxNImpo6SwR9oGfZIKrhMkcxL4qwazAgDXsA6qAOA1MYcEguTHKwMFQeER"
    "gsbGoXnHwBTa1sKpNne7nMMKHQWA5mZTxfXt3XxcT0wUMdcthc2k1ScUCPQ9jQLxba2QupPgppLDruDfEwwbJ25wyryjQuZIh2Jx"
    "ADSII5gkZYw4E5wRazPhhHoBvHCoLU4nA7X1xEp0Oua0O+D4Jm4CaSkv0R5YuwMrtbwJIp2Nqaix8RrG6B2V5dHhxORTlWEGrx7D"
    "ljhJKsYYCrFt464MBG+GgTb4eKSBPZeSl+h0iYnW8cDDtk8DA/5jG2ImsBHnCzbZUKQSUglFrW2cf0/wjeKYmi3JV6W4SNm70VzN"
    "j8T29loJthbgfdBtban+cPICbwZ/ZggMQtOwDc+k0Fmr3u7XO12afqIbI9yI8SI9VmnzHuClBQMqjqEIW7E1rjKZtZuQWXs1tYPx"
    "5EjA3C5HHka7HWMQJijI4WzUA9fNZnN42anG4LabGos7UMGro0AXbFCQlKOzMZ5gn5SqIPwr33azBGZUkCZhFSlO5BxGDcJBYouU"
    "o5gagXKYE/ghwZya4lRGVriP3rYOO5aRuwT+TaBu3CLU3Rj84An1jrnbyhxaPt5oJ05EWS0UiFFZuimAlTIMcq+WTSn7nFLSbI1w"
    "aS0WR9qBSjLNAlmPO51eK4H7TcGKYlvjpFTCa7amQ/hfloiQ2EJSjkVWFJo6tUoeTGQfzHofDuawn0kpFVBIorsE7eK8NOv1wsSF"
    "s8S433zYI66/nxIu9GZewKbEyBgqKxJCmcqKVYd1zN2PoU4DhCQAqC53xc5M+1PTscqQgsTamHHrgo7yxUmxl1K6klQwKZEWU2B7"
    "au86rURvzSzCzXCFjgijJAk8M+04U6efNWftUGprJolsms+WnahkylSUmexHhq4yiROkSNbmOl3ebhOkILG62eeva3X7/ZZeowhU"
    "VMVm3+x07MT2DpPdGwCyqCQwi1lFhQ8k7YTClvCWe6tsbUZOd4xf50MdjoeD3eFebNLptHLHqSt3u8n5KrXQgetI58u2I2RSSPXH"
    "9TP9SWdqtU7KLSLlNs1txwKOnxWNUE7mJMmxlowauZSP46hgmEJxNh1MWkML/nbs3cFgu+iwVR14LLs3mvtHueDYNodqSdsHgb2M"
    "9qOt2Ee6qgZFbUmnJln0PoOepPbf1lRMwrC7fSMHSRV99kZyGUAf/WI/LXwKGmp1ekBDD6CvxjhwrP0R/Qt0ZrFXVm+0VUUX+rZr"
    "LRIEQdROKpF11YdSXarEU+ztCfUA/dISPno9gfwWAEuSRGTJYyM2eoyiBY6a3VRYWvkmmLw+l88TCrmiLqX0HhG5PkoxJz0UGXpD"
    "YE7MUoyauf3EKgBbQmoMnJVjRdVOHUTHGjtxXc6ypLiaeCLbWMGEsDBM6iuVlgqo0m4mA7PYdNLgupst7y42C50NyV62Vt6MFdjp"
    "Z4mlWcgQ+hx50bxBTjbVdq0QKw8Y9bCG09akVT8zngAz0qqlmzFLNTMdT3YdRO4DuzOxM5rplGtmOjG72Mx03O1YohmjuXQmR+rh"
    "3nJSZT1veVSgW0+ZO/py7wzgcgtk0GFPllvZJ5A5pUy3CvwperMRDV2huTx1Qs3dujmo99r15m7q7BFrNuT2z9iI32CEUwCXKGBo"
    "Uud2M5vqozHkjA2NMWlTSRl1sgmeUp/MKZnK+BPzPdN2fzzuIcjtWhNpZxm1Elw36xgY4ibwghlqF26c5UwhUD3uHXE2aZ1aoXWz"
    "CIaH4ig4HWsIf4eT3eE0E2vyDWvg+hlM560hUl1IStm8peZrQEZLs0XYeYtDBA6/UHIUhTiG1TmHND9FRfNRqGmmUKhEad32tN0V"
    "uo0xt3fA09gKku43clsSNvRiP5ZCsVyjartmjv4BMbPcO2FtU2ij8GcDRlYucyvpu+R4m2poTZ2GBfxTgxR8/FPtWE7ZsLYL87uC"
    "/0yTOl0ioSYmju0HzIxFZpYMm4LoGoVXocQmrlP52HQTu5tjv9PW3jCTY0p0h83m96goLFP9JPWpAD5LN7Q5DnUVrkBDLCd1fFGl"
    "o36GhZZYZWJB3aXnR86RyqV100qXdpFtoWt3e/3WNn8NlT9TLb7MaWHIDVTb1AiZJ37pTwCt5Ti95auaewq7TDCWwS6Lc9FtaSRJ"
    "9oqwpxJy+cFoAs47SvicTKbD5Ax1h7YuyuB7inJe7ZTK8eUf9jfzmOYh0MY9zzvS11O4PySoe0p4YxVX28xJ/dieNOkMe509tR9T"
    "WRaj6e+rNoYHNgrpELBV9aULFgTgc8eJHgA2EqAh4aCXttQ53kT2pMIDfpQfUJ9SDhwYbYQl3StwUdVpRS6UtLKghI0nASUJBMG5"
    "yOliom1jUsQ6M5lM+vbwATYt9mdJuiFmmzzHkfcYAKp7coCCgTRRM5qjLxVFZnMfuG91bs7U2Z1M0vL0MuUtVNKVtE1Ml3TEZ8sl"
    "t4aNCc9vbS95rEW3o4UVRky4ORLrJb4ZzVmBaZjbuljBQBSctIASjLMKguAc3TrKlRB7dq8/6CbVsWKmxGIy21oZzyqp+FLNCFks"
    "bMZx1IFvN2n97wgbYdL6XxOjA3ntgbQ5OVBcSp2Tba7vqDpw4cnEhuhm6L817RnTgCewf1dpoEjxkKkepnp5LgJJS0NZpW/O+c3z"
    "RREGWhgKWZZBII8tsmbiU8ZgFWbwAHDoAvV4R9t2SPVPacmqgj8cKJYN9iMNJVlexgpMEjx2Eh6aA85PkaMNqy19boxu0wwNez12"
    "bUAqH7pOUG22zTosAcgCZp3BMo0S3fVmBWb+9FjthbtqrCyY2spf3Jr5HoznrAH/1fEvkNdW/Af/qbfEnxYroXY+X4/zhF3sCyUa"
    "+pv2TKs2sEv8p8ap6EA5jYNuGX/4mDqT6lzFqhiKVHvYs6lbjASD0VHmv3K9bfNvECLL9M1js08oOiQfE0dHYAxgwkPGEv40ShEQ"
    "8YqVz8XMuymY96Rgpy9DigFNyH175QnlMSZDEEt5sLBKwZLQajBhtWWQekPqUzKVnCkxqcBbgmrHJ5erxFVhvNurJYJAnMUiK9Cg"
    "UNrq5anDY3fAlD4Op88p11ChXMMUY6iThTJ6TJwD+elnbAFBcVdEGDQSkVKCpciVdJOMayveAs3KIQERo4iy/SGgRIBCW1nLRq4V"
    "XJVxz9i746m13T6e5noTdq9MU5YybO6LKRz8hFdQQgZlYY4ZUSpqPEOGd0K5qJV2P/atOmz6B16hrrEn9OXTvmPiX2fXHiierL1Y"
    "zJiadr9PUtaG9Mzb3fmLeeg8pjkZ5pnQhWXtlPANZLrhjap0lDbpDGygcEa8pip9m638mszHR3ArYRp1Z41SYf9C0qCeQOBQWbs0"
    "kyibBZYwF5dzmWOzTYorywieQC0wzJTicCRJAD0zGU5Muyu6ZxHA7ChhqZLk75Fj3OFJMa7Ye0KonI7PJ0cKVacYZ2wz13zOBbKE"
    "+ocMRnrkTlYtXTLQIZErFtBN5Jo1O6kZ5YzTAWRh7+mCaVotMR44fXtSID3owYDZoCKVpHS/ckry3Oa6XQgug16xKTrt6nNCWVSM"
    "GeTRXPcCTTp8EuJpYmBjIYaWiMjg4Vl5HpOkjkw2X8JrSSvOjEa6MSLJ3bEwWwt3qbRWsVtvD+udIUpY5TXOwzw3W5yH8DRgbgmo"
    "2GuQig9mwsExEYspMHzKwsymkqXGDlH84GppJUClmxOgkpSUMqNoFWNUQ8xuYPd7thq1tDJazd1tMUurIy0mKfAjFPs6lB6BIpKa"
    "S0Dx211zOD6iwqS1jkMk5LvyyjweaVKXcFWn2Ig6KcrqijR14fmjRMKFzNwaqQOjJGCI0xSQU5Hl3QJZJ3DSfCK+SMM6covZLUil"
    "ZKabZozhRLkLMeeJyISlSIhNGsOze8X9XNCnpUhYjjfJm2XcQd88q6ginekmafFLhayknAWoS/kShBV3FbqhHmK2Z6+DEDabJ1Eg"
    "ix/erpVNwtiKAS86zYjm4XC3Hb8+4y7xTgDLi05q38uRtlPywnZ40uONSpV3l7M62kB1CD9mCWUIuzUxLQnmlDn3zMS3KbcPvrlw"
    "wzuHfykb3vkbz2KiVQN2AR6DaHHjWfoO3DL+XTqRRal2AOnC93U0bQxZCfriAZqA1xvXOcAlhHY4RoSXNKbzE2fjAvKlH3VEMRiI"
    "TeFo59t1UQ89jM+Th3EdZuMu10tRhPVFKXouKInfz+2wV4lxRHNn6TCUpw2FZ4VhjdFlbSDhw3uSXclQA8XnANXwbgddvlx7h6fk"
    "eXFzvt1lFVkyMyMMbCg2j6JVONrZifgdH00/mO28H8rfmCIFE7U03w+h9rkdVhmb2RFri4ld8C8ICoY7wY1YragsvEj1J4bltoce"
    "tCmGpTacWZ4NIav4juh/hwOFSET0PuUh2nley7TfMF6H3TMurlZGNYQdWhC415pkU6c8+8a1H8Z5EcXVJ5j1LPGq+bfOGJt5Me/D"
    "iPJ67YlmPwh5sq133r5yFc6IPcdLd5ZhFTNR4iCaIb2tyRovX34XqnwQYra1agUgkGemrMgSr73x2jUoAiOG8V37YRMBE/NIwaDU"
    "XyO1zsuXX39TaRYLpdr9ARSohnUjqBnnLxjVAD+L7FC15gdrJ7h1FWZrRz6mGpTVnAXWi+qGXTfmVPWI3V1geOmsaTzXZTXi6eFs"
    "zHRnL6wwfANOAZS32fu58cx5liHNQF9ezwlevfb6Ffg+l3n8MLubHATmbL4FnzfYf+UHmJux+roVzZuEO6vVFzY4m1bNeB6VyTVj"
    "h/40I/8KZgR1rkYB4MlqxfEa71yt1A1EYniSXwlYsDJdvhqODLNu8DOe+nKsrEhoY5JFHApvGJ7ZdDBtJ+bsDGtKcsjnzl248WyF"
    "8kHatPRHlecqo8pz1nK1V6lXzuHzIsLHC/g4o0eoAc8frH38BT9uPAs/z3R29yrH1+2btRolel04kXEVs2auQ0wfhiOoG274Hl2b"
    "OTKm1iJ06hgPCTO4frNusHhy/myF+yGrw7LGxqkmfSvELWQp0rAP3OkfVCtn6AvPTEk5IuPkiFjEWQBEu5uKyKAGWzvB1KmsmnxJ"
    "mA3xF+Z8w+8JLlqqZIXc0y9WcKfFLHQmA6kbY4o1n0EtBc8w2ySY0j8Ldnx3V2E5hv2zGYrghLWst5fOo5EMRuzUxMJoadyagOyA"
    "97lEXqeekvANTc+HEc/bhikE9+SKcjYEV5RYENawvQAMdM1dOv46qnrN9/Bo4h8EYScSH6r8ZGe0hVxDBQ5j3TD7cKhYUrEbnhXe"
    "8uw4rZ61cqvsyNQNloeOAIOdmJV1C8WMOLssXvAw86pHApuNCOvVDcCHI0SRAMXwZUR47Zg1iAf8iKe+Y61i7lDrwHIjY+pE9rxa"
    "AYLi7iBuEAM5AgI89yeAKt968+o1OPgsoxOA/VGFL2ED8yxWoAQmLnMZ0gZa6XsV3u/I+M9X33wDlgVPOghQVT6ZGh8Lno/348y1"
    "UXALlvF9ObSgiY1hOr5jA1q35wYl9DSiOXKrSDowD3dQrfDU3BWR0JHOVwCyB078/SbmNAfMnazGPxCqpyd++DgSfV/sFlDMhvw/"
    "A9gKwFXKi5hQvnYJ54JNzP2lA+tyDvg4A5mhl/xDoN2U4aIL/w9cCcbewitgizFp1yXG2lw4h8Y/A3mG19um0THMZt9ot+dmc7DZ"
    "nfea5qbRn3c2ffa4i+8/BJYAyf9mdgFwHS4i4KYH6JreNoL1AvktTHHmTyb6gAaGOW+3LNMwybbThr/mpt2PXzTg6dWB+rthvttV"
    "KzTMD5ftpmnA8A044/QfTLFB06R3ZqPTHBrwX4O///D1odHuzIebdnP46vDDZQs+dmH+Pf4iNX3HWj7QyttuAMfdsLH4LnKZt+AB"
    "eGID+WfokzpSC7UHotQufqVyMGAqF68aTs1s2S2YF27nbqMHL/rNLv4N+zT/Dv6GNel/mKjb7uF3rIyF2o0uLBEuSw/+NZs9XAmq"
    "jn97qZUA0vWQIGgag0UX2u40zSsIjgsc+wB+mPgFBgU71n4VRpXq+wGhX1teM7kJ3cTydHBp27A6XQKYPvwcwsLC33DIAAt/w+L2"
    "1fHBoZbcyOuXX76InFPRUJm4AyCAPxh94r/UsQzhcHQWbeiy9yp0+mE8xzMOoP7ONLm1HarQwJ2bN9gSyhr2bnds2mmAkyvS7vEl"
    "GSi1ph273bXgBaBbf99hDe1aZvyqIebSToEpbG+71ezCDACsYDkBpGB/CbxgTvC70Wm0m4MGgGFzACAIb64McP9h5Rf4WZ8zcAxD"
    "x1RWXS75tYsvIdd1/XoFcSTm1sc7V27DA/2mDPiAweC3uBsDHukNfYLTjZ/4BT74Cd/gJwB3/IIXEH0ubuf8/b3f0UUCn1MHWAJL"
    "sm7x8qnP4QE7vakzcYzSVZE30kjxXOHT6kZlPqmoJJXl8TtvXOUZ/ZCsKJJWRSm69gLHYmX5I3LgVGCusfQVEiJJCIBlpXYR7tzl"
    "TL7ErIW4w7o0uZzt4IcmLD58tBYIs1hzfAFpPHDhVWqMsqmDxMiFU/jG+CnWL7EzULGkSRfaVxpgDkDx2IFqwkhIHmbPF27cWB+1"
    "X+m1u8ckk/CVACngnCurTfyINSvWjMbrXqDk/hUxfOqqoHNUiIjO8XkceagaYdnM+Tg67daxIRanql4D0ZzCj+oCmbzF9dZNyqOs"
    "fCdZ8XoFISK+J6J2vX1THx1fYQUKFmMU2hLSY+UMH6AiKizGNSjcxKteMEkUiJSc45SS8twKETgrZ3bowgYm/knAzOwGN0HpA7oo"
    "2QMpQkPZB1WOT4rsdJ8fFjZ9XB0sVaG8/muzvduSos54P6NjknTdEMZ6S1x/cAGzkot32JhM1JwxSsImYozsWIGcF73kgBzkVMf7"
    "wM/CvgZhRGKCIiRw7m8uuD+JFVaoLHsDJ191Iw0vBBYmQefyLHxE5YMbkbDBFQkqnlhCWajRXCJHW90hhdOLoxs3duj/r76woxZe"
    "B6hCWMKpWCLoccWF+BoxIRBbkyLzjRvh8zdu/OhF/Jtuu46DUa844NMl59I6dnfMJi6n7YMs9U6wqK5FinWpXMEvVzCLsPoDyvFN"
    "4UcEP1TX0O97Y4BNAgDPx5dOwPl12RVq8F6KPOoqnqTFAcmipN5YBh8y79bh62w1UecH1dZ78MwymyNU8BHgy4BUM/FIeL0YDh0G"
    "hk5zFVDC35edqbVesNzgIND4q7cCH+8/ZJep7CnLJICOr6yVWM9w7gfR286UrqRATUisCOGgEl8RIQEfGK4X4XcIg3NA+gVaTcjl"
    "3//+N4ixxIfGsIb6E1pUpUd2YN+yZk5VW1hUPKc0D/hSE6Dx89yktScUR3d4AmX9li71RMpa06igf6hTydhqw3uAEly3wd7GL3MJ"
    "H/k/Ax1gV1WK66fk9dCwDCp2TU0BGueAAYJ2heMvOAVzgMyA9pkhiavMyIN7EjSJwhFqv7knPku63dpTcZ1Q8YhZSv2OdoWCrqyr"
    "VNT7QkTPfMdrpE3Yvh7skmdtN/glWWI9krc9yI7EjQOArupAGA9ryjpI9IK6eOgccNm+i7wNXiAwcVZ0w869z/CGJrz/26ALTX97"
    "7w4S5apW+GDCyn6Dd11r5SrxsCvxlQVc5YELqqPbRAkU5DUoE9Y5pS10Rs5fQs/lfEU1c3aMRnVyZ8S+t2km+NwyTTgHjOBrnFTM"
    "TcmexzEjxlaYDQJZt3XIegkcVPU4rC+jireF01Whf6zpjE+yH7RKyVlZS3/tRUg6UAMcv6HKRsOIm0p2D4cn8De8ezhjeMfYzwG9"
    "8tXIHWk8Tmpbv0/sa9r8b4GhFwslRqvNAL0IJJOKVDQUpemLetDF8Vl5TSBcNdrxBJvT9MZw0lVkIIgMr6TDS5oP4QfmKtELOCd7"
    "uSyRwm3gYVf7hKZTN2s0SaNVdZJWgRQi8WqlcIFYMqe5xHvaZo4KjfICIU5ayI6bZHBoFmky4SLtrErcSBixdl1ZF5RdbjIVo0II"
    "8g7xg9OebDSEl0J+jlKeuIRO4qV8dJSqQ/iJoaV0ezGe0igdZezRkBC+EawePBZsGprbEQvQCeDn4wvo6y/8UHD0kDi43E5TJLLl"
    "dkC3K35870u9g+/o4J948LcZ3b/3O334EkVw1imndSyDDOGLRf2kaQFCC3C6z+z8l9bh9VZj12pMbx71u8c/2HHZ7V6s2RqBFLum"
    "/qd0vftPaRGiQ3dSUTHdubHsGR0tYgmU/WVmamVa1DZUVw63ZB7559SMOUYvtap4j3s8NCHsq05n3VZL6XzF7CfZa63aFvCSLDoA"
    "SWSM01ZkzmADOHuTQrq2v7oF3/Q7tSpijQS7qSL+I8WqoZzHJWMIgJlLIhWcNJag/2qpIikawaajoXRha0ghLZYWdxuyjQ4fJUP+"
    "zb3farePiyt/t/DmCsKKufLo8Dthy6PDTJ5cJ4x8bHksNrf7EOv+QKz0bbxsFzHXHZjPRyX4ab1p0TVeexhlMNSLMXIRR0C70Go7"
    "Uplo2I4DN5pPQJYfCYa5UhfWnFgXytX6yjXg7772FlbGSJ0RqaB+yy4RZkj/z/ANTg19ie9B/0yQg8rxdYbyiICzx5gjYvBbgEY4"
    "HsZ5CXQwDi4wJk5iFM0lVMEneOVc5CjohHhS8S3F92VxizFGJfQtCeUFENEQLc8IIwYVFY+mS70Qc8KM4mqcchLJGfF1lJUyzJwO"
    "s4+bm9ONlagFS9oqYzU3fLxK0rmOhtZMMR06wTaGjavF8R4RXTMOb3gRfEzMF7XXaXU1FQw3sxc353c1lbW6PHhZCSnA5RvfI/cn"
    "F95l/SnCP9gj8wWRCNJa6BOBFwI/Wgt1GlkEFk4BjIXfiVLI4FjLSB6hH8SQbVRfWDd5/ZM74LSKHHAyJFN9SPxUa6O0bQUS15j5"
    "SWlHK4pJnaAsoiJU1TcxjXhcsqjf0Il943KKMM8bsWDyNV53duE//ukffyV4GK2Ozthd5ddBEGaG2YgDbDznjcPV3r///a/Yg6Ez"
    "bOrwc2iYtdBBiO5R0GAI32jnhWmWyAYGaPxbIDC/QZzM77yu1Cv/8U///X9CzQIdPEo/gAVu1o3rFajEqQVW/ENxReBpqZ64FBU6"
    "/xrVMkBcfgsN/Ptvf/a//vyL4iZAQkCvPtk/t7QhvfySxvCLXxU3YPtLWN1b+kD4Ld+fCMr1a1iYP8KrX1KT//BZcZNLZzl2gjAe"
    "U5oKQiv/7cdbFgdpKLXBVH6MmAtNmRul2JJxysYBm41/9MMhVE1udL19UzkXEjzhQ+umqhORphGFOYZC5s09AjAdBLW7OlMQiuVL"
    "Ugu6YsKNXCfMpRlQJItkPDjnimbY39/7U5JVpZA4OCICPF4wO81Wy3jn6svXqOoXyKt9guzZV8DX/Bx2GliRTgdptYGQA4zO/wkM"
    "Hbt9nrHE3yB3d///MC4aCOwoplERwFkmaiaRh71jQMmPFd6K3VbfrMRw+sKgpw6EKt6BcYD0+6k2mC4bi4TjvLGgwuIjxrEbxKJ9"
    "zHsmpcNXAoZ/D1w1q37vDxyov7z3Xw3o7Ru0n9//hJhXGvbt+x/xgePkOtp0tamYQ31Rf40Dwfnj+NstmgBynogeDLLTf8sm8Cn0"
    "9Alwa6zfz3CC93+MIxUspjIEPuM7UODP976E/rF7dr5wk+XxSjP9dlpYMdCXXp4Ou4CRig6F4TjQD12aDrNCrZsqh1V8yqWt9498"
    "emyNMo9tAb6ZA2OraA3trGOdJWAWH/jEKSPE+i0Ho3ikOZVxSD8M3Em1tl2EjcuqqGCm7xpdIcIX5iryBfGOb1I7vvZ49hDBgBIj"
    "AWz6BjNt7hUAx0YRZYsBYzUXHhRpHvSAmDDqzDhr9IgXSLpQKBJIVY6Xuy4n+EH4RlxInm9RwgHHtHpGj1zlWg142nRe7W3a5rzd"
    "fbfdmjfMdwfq90bvw2WjYwzhbcfokHtd2+gbLai1q7g7cXjOtkwkvEsmSQZwsYl5OrYo2cdoinyvYpAVysxRRtlVwE8ck7Q2zVXg"
    "2k6Z8aGby4XnAuuDtb+X5sxw05PqphkIISVOorqLZ3bI1wj38swOOgzFx3NWcAj5MZll01W6viOPouLH0iSV2+XofJATOqndI39i"
    "3WKe6RgZzJ7IExyFAjil8Pe4SA9E12KoiiDt9DABXCVIwLUCDfhU0jOmnJCi+ph52tgIUI3GiP6fjFVb9EBsdKGZMCDTZRN8dKGZ"
    "PtoXVMwmAPA2gCCn4ZJiCaNbE9dGF+1ZO79FxZUgcqJBePzZvX9B7VC6IVRzZKgIUlMMTV1KKLYdsE3GvKj6LsEbYi4T3k0kAjP+"
    "4/b9/wb4/qv7/wBjlI5H/C9M6CMk2Pc/jj2mFGOFOlzsSVccTm6lYTFZK74AXniuu+RmfzB37bmC68lHP9MWzrVkmC9HVjvPlDRR"
    "k6AcDmZE4e+qxg8rKOq+VAyAsoakXyF1mdp4Rdf+xVv/CVke7ggm7FdctY/QgcWJXQIeD5ZeHAKuL2RKZV1XSMMUxC/az9APJoha"
    "pBG1NFkrImLRPqpzSxCxJJp1vSmzT2theeMLSW2BGdsSvkFeKGFYegEGwFA7bNwrGJtSNfPsM5naCKX9r+79DoE21b7rgShZtoNq"
    "YsuTpwiBiumBJT+ueBYmaTvPwIDKby6HfCFlCPQHGLQ7GaQ34cWAjGWaamHTyqZnOOex8JGq7rKBXOfEDa3xgvinKFg7e+o3PfSl"
    "0mw2K8p3fvISSInHtxu+pwwIALnItImB71Kjw9FqpnkARpBclqJAHuGkx/6PQkXin+mwFmZTABJJ6oaFEzmoOnMngD/wZByrjdGM"
    "Amfpb5yq/p61hcuQ+BDAuJzgFdwwYhj0r5TF9RIc3mrl3LwjQUSjlfD+3Epq14LmMpyRKjwlUzHLYqy6Z1IV1xbd/0gAGLRVZyol"
    "At5P4BfGp928qQ5Ni6MpswAaTFFMXOJzAqzU41MpXhNAGv+CjtqfiREXLlBSEb66oK35sXiMXTBSEGQnfTBY0BHQuiYl8YQ9BSkw"
    "g2FMFSFYv4Lo3JrAfOh4JEq11VJ8aXlBoovVlnQUTFXcNoJ2qRG0to2gLUcgR7TFoIlK1GoJ2yYVU5lZ6YP5shU5Tc8/qJLbUVVw"
    "sc89JxhaGGnoRO+5Xk2NSm2pLrGrSbwyWUZCe5JrIMSAM+SqKP51aR2iLyU9Txc+nOUqH2dDGScPiG1JT6E4FoBr5pUGQijcwUi/"
    "WnNlTa5i2oKqCYg0dnaOfYCzap+l2tBIf2sToeY6ehZr5FVIxj3O8QiNSAiTT2GocFShce48rn3MnmAg5Gvo7L+xFsI5/j1bQckM"
    "RzL7LdubFIoUVjK+dRIFH8eHEfYWnWnzuzPiHywIU5aCqnW2UTlCGF5YlSuEwcdiU1i9SCBzvY1OONkVS1oZSk8AGFImGACEtuO5"
    "CwfKOmH03tiPXqQ8F+cDZ/oeM6PgE94xxbTR3qaA7KKmgRyVvhA0Q+gis6RwbFQPB4k7i5moBIdko6XmwgWU+4Dl+10ysiHbeLPY"
    "j/m43xMf8JFBHkFf3PuT8K/itmj283fofYXs1Eeo3MRyX937NVev4vev4c0dzUCztefYt4Wy0yhGrQW5r6suOo9gyvxiKlIzXfg7"
    "bo2c8r/Pndnd3TX3+C/Xi1/3B5099ddQ+TXsdONfbXPYbrX3kvZNLkKsEC8grGh85cUFAGfTXgmQXIVZpI48bxRIkGXbOWVp/SR0"
    "ZvQoL+mq1GKXY69uuCr69tIUL+GIzGLdUYl974/EHhETpOaxAJ7hWwCRhsF2CqAJlc5QA704vhyRYwGOVuOrXRIHTBbPIMMYRN4K"
    "CmfQz2s4twJnZx0sXoT/zhMUebhS77z92iVgM4FzBzoqgeo5RLt5pWBOivMpRUzQkuJ7gRgL9byw4gUaYI6I2HVj+PQf//SPINCi"
    "ku5rcdQ+h3W6TeFxX+vWF5K/VUGUdDBCBRNlqGCEkuhzWv47eG4ZO8cj9WLdkKL8W2Mq+OV7wu+l0DnwQoYaKraJlOkmcDDfzcwp"
    "180dVAYVtc1bxWwHpRqkBU+szr1fI1efapjikuSynHRVYmuR6MAgJ8wvc/oR61KmH7EWBupJUP7IXhSMsS+lFtN8ghcJIrrYdDjI"
    "gVjTxjft1tkK2XfJvNHhPzr0CX7clChmlWIOk5LtZiHZo0JHXWfCyQWLFc5WgHtL1BzEZj0sv9IsSjqBQKsTme1/e//jHWHPy1F/"
    "Z/llprNyQoOtndYWDTr2K9vTs2nhgBA2v0hJnFk6fOEXstJMa0LeW2y0TZ4Um6sWm9ifk4EPomP2FCv1ckxhSYuyYm3lkAo0oRpD"
    "poiogjHXKgmOnqsdi0KXDNGMgLNlBrFKOKFuElEpRTEpwjSS8J/R1HM627ZsYoqsnHAQbrqRzaHFVpDQuAH0hHEmwgGPo44Yey6b"
    "CcSpq2xIqZlwjNWk7Kwtd8XBPy7ll4DDz+Pc4dsDMe5bzaa5geQ13ffNylfk48eM7c4Mqy5OIpwOutaDrSWYaNgileiTJeVVcBXy"
    "R0YcHnD/UwXi0k1tz8j8YD5geHMXii+ED4WWkLtgFFTPmGtWPl09Hy72w8SIP8gYBTF5Q+UZhB+eOBefIUPAy3EPpa8JRO5o1SI/"
    "shbv0eWOUerAcJhBaCTYSKp+cSEE7KxEridKnMhSPVHuxIr4nsM0c2XIIZ0AZnDH+HWytrNdOcesuTVF4vcOa8Z4fetdd4WP/AMx"
    "pQm9XXp7mZ6OHHluowcIqSd/zR9ioqio7I7z/DGtSUlHAf/AI43k+mQOAodkOmCVMbAOnrjrbxnPAUo1nrSRbxblbOSb1Ra79xba"
    "TUnCdcuN4MxklAzZSRQzJR7ndDjRpjmx3MWtfFuJ1m4K7DX5W2+XYL9ku9/CaL/SDK16mxuuGcxvLP0mIbxjlvLcDVcdwuV3GMqP"
    "CS3yENXP1ShzNP4lEk6k3ITS1pxNnMqBnTTqrJZhrGHHLe06xI/lpqQ/UJFiNj7LmBqyzi/pCTXKuUzE0NCFdNIAtCxKT+LzFCCU"
    "jZRWSmOlMSFwbBlKocUxLuAytYBUjfde5QOmIMQsU0eBAJDy4iLmFTbdZ+4e/r5BiYrpS+tmkSvXMraVsDAkSvaB/1Zrsb/IeFzg"
    "pplv51pq27hM7aEEh60u+55DwKXquqsvSMTT0LzNYx6cal1QtL9Jw41GPf8Cf742UMly/8f3/y9JDMgibCTRonH/Z/d/bmQjQVT2"
    "SZtWDiGWJ71poEbu/k+gvFoWh87M3Yo5TI2wiYN6J87qrcDBdEWwQmJR9ra5WqPe6d5fmFdywrqmmBmIqU2sGsycHAWQRpJXwa9h"
    "zb66909ixTiiSa/YJ+S/9wXUzls3ciuVS8enzn08ycMc3TrJsTzbcJx57DMtv8vHZPbdehgyLL6Z9l7KAWUc4b3jbA01M+8yy8SZ"
    "Y+HNsOBuMdmqpALYQti2LwtMswVeoczrTLGe4IsaeaXHI9QTIqoIKdfOylRZt5F4lzCtCotqIeBnyGoF8Ubboo3qxUFGSUGLrvXO"
    "l7TUHFkWpbBOu8rwO9gb8D3XQ6byWGJiKttYYO5CNU7MOQ5IWo0L1bAJCUdl46ro8F1LaO4SoUdbHGp0pSB391RVj7l9SGVCfifZ"
    "S7MaqwvzfQuzuQOVP+eVf/Gb4soAUxh8qAfY5Eb4Yov/+PPiFqPDxHBuI+HmpJta+1IG6yMdpkb/7/++JQ4IwJzP8/sbLoMcz9Wm"
    "SPtce+Dx/sc//T+//F9//oU6Un7uvqLMPF8WDbUIFnBYihNy7nQeNvaH3fS3Y/BIqlwkTuUeXQhQKk5L064lkvzIa0O1cw5o/S2W"
    "oYS+vxW4Hzrco0R5IVXJL+rvgfW/3q5j9vLOTRXxso/nqXWKGlwp6dNfWKnoSxuMg/EPK7VL5Sve3hZ/xlarq4QtNM555hrPG3gl"
    "C2wKtFqrEzha2H38UmM+0Z551jDJjd20zF53wPzYp6bV7tg8xJpSPOPTBEaKP8b8R0WEMrPIyLq2xgw60pshthmfub4qziiOEAzV"
    "XTu+tQ47pEUgBbzMAb2wxiD8pkM1iKVEY3i/tacSB76A0qBcehFx9drDxOrx3l9Ido+3XioGk9R1OepS1gyZWv1/rzYw6zqmI5LF"
    "qg2rJkoK20mSGThW11Il7WJ8ieHN12NSZjIPCY12akeOGsw5jge1RJ7IRMbGiFxjFty28pVQh/NTKyIGil1T89xSNYY+k51XQSwu"
    "5E4OE1ItBwdKNf/mtCoOadCkD9pRTTZG5+Y8el0BoPTE4WpQJzrkNFTIiZtRQT++Ixjz48S7T53w3Y+lHiWDvLZq/A6BWLxA/grp"
    "8v2PnkHGXJNYjJkfrxPmme92Wi1pgdGzplOzMbO/l+XcqTpjpQM1tvsbkPWjvk1Bn7gYT78SEYH6K9IGfMk8gO6QXRsZFQycIkbq"
    "23tfNhko/paK/Obe/0R//F8wr9mkk6yMQRTuIOhO9JN7fxKCaIlYN04WHxnhyw93rulOY1ttkmSAY5lblnHiFvb2cWVuiQ14dE5F"
    "9PXW9C3LB06QCKeBdfIgaV1QG87SusT24eK0LnF3RZZeq9DSa5Ww9FaZbVbJ6/VkDb5JTYyets46UdK65XeX5oSuesrnWdGp6yoW"
    "qXrk3yjvZiEuG8dODaiXs4Sx00GYSPstysIHfu7YG/Yid8qKemz7rSXhXCw9tJlKSosjdGRe2/PApMJooWCeu/dxLCIIf1XctDCV"
    "FBqGLxbBS51GeqddrUIugnrHsTe6nvXWXvihw/YgTteVWn7mfLxlMhpe5qmU0rm0xjl6JC1XM+mBsf57eK0bQCBPRqQmSOZHHb6j"
    "kPEM1odCmBOudWS26nE2OPRgq4lIYPihKq+s8CJrANuRaX3PG2aLc1A63MzNOI6dQoxS6otzO3NTSXDHOxDHOJnoDqly0nApb7GF"
    "D6iskabb36PvLXT10uW3GmZLkEpAJIA5/4JOu5/BIL5h+QqQavwJFZ4GaSP+fP9nqFL4mDsVxIqhL6jkH9Hp995/Ne79D3Stw5zN"
    "/4DOaT+9/+N73yQqxLkD4qx6gkiR5qO5NYaM39Sn5YFBXIPvt/r85nj88k5Fl6OTrXMyI9a42+2aluZRMaCMexRfKNI6/JG5SuvL"
    "EGdU4JSsafAYRtycOChR1cz9CqYkM0awrUos8P2fYS4Y3iLv+f7P4swVsTqjqa1HTsZBvhyK1pBEmUTCpCxI+Yp8z9D9pso1A18J"
    "PukrGC3zsFOO79L18FTytNi1czvUkdpz2lF6ewiutRTMl+ut1sS3TRcUXAJfmnTvImaxXiOnUGEvw8hBZrDSarba/BXVfR1wpUFp"
    "S213aS34J0rZPvcXEyfg/s1yJSqKeio2ViHuxIoba7F2EnhMFNlLmrdaeyruj1B6OjKoBbSEa1cFzPwsGZDEv6xTnxcJDEPMypk4"
    "83PKq/ZmcVxkhhiOj0bGS1cvGdcA03pOxJn/r2G1kPEH5g6zg36BIP9zxvL9BE7wJ8wLnGtKKZC7KfjrcU6Ik/Cih3UYp8ij9J+n"
    "+/lWNSiX7RdPOCbmJjh6liwFbmHK/B8dpt/N/BzhGT4kIu+SuJJbZj/BUwzv/iQCk2NeANooFNwTQ+cCZOUBkFMlHQwdc9CUI/gV"
    "kGejqgRt1WHiGQuPtiVCksQwSB/xO+bcTCeGsvnc+wN0/Sn8Bz8yes1dz5x8vVL3k7quTt6HhzfTtZJIn1lDE762I3a7L107vifv"
    "7WPmKHGbHqcMTn9i2/2s+55Jl6cZWjMp+jbBTmdEt6tiOKJF6ypLjTgylDskLe3uyLohr45bh5PovbGzMlsVxRR74sVW7+/OUCAM"
    "kiRUd0qM9wovEOyKi2oSRtzsQG3NMLxNn5KeV2XvRMjxO8eMiQOS1glxUWycUpCIaIXynPj6QFp+leTh21hhssHp3G8JHiyVUDrL"
    "/TPLqW19IKyiWcm3C71aH4LpbhrZXM8PONsjFjvB9zQ1hvzTe/8CPN4XLKWZZNzoJ/r2k8fOTyQnV3BzE12WRBldDiaIi9ar7DAC"
    "xGt50kruJUjROovSnhE9KfQ2WtegdDmzGTfcfn/YvRTjW9GEzyBvYCBNJluNaTFBWJWBVK3yxNg8C3mf7yf3t40l+m64FmwPWso5"
    "+WrrmViDEAC7gaUAgWR3+wxCGJM2cDriB1eQCE3GOcPMnKQCi1ybIGZ6Et6MXQubbSHi81D5EqtucG3OKDXgY8ySkDCviIQbmXCf"
    "sLbk+lYILrKIPXhg2sodQtKkVfWdSpPZbaSU+6QQMd0it+cTUwzT+ESQK95e8ooG1U3qpFc/qAEEot20S9WJL5SQhCmD5GuhHyds"
    "O+UuT+5Q2d2UCkgt2w/ni7L6YSEppaJsy/YmY1+KetSCYE7Un7zuw5Bhs39krpNZwKXZM8YZ/uW5BwsvSyx5DQO3xwlbQCKNLXlH"
    "fgnizxVocQ0tIupYzJth+goLjyq1sUDarjY/2QUzhc2T5U67xpKbshYpgpa6TmupmrLwYqTCWKSsu7Y0lesivg1TS+KVdZ2muF1r"
    "0O4k77pSOtuSDAvx9OIqsJKwFbhKr0XOslqhuzHrdIlnTTHDhyHAQmbh97BtdT1jcqQQIajCWz7CvyPq4Dh5a/mxOrbMyypTBQJH"
    "Fz9VXUXm9VLHWzP4FNm4eWJv9UDw4gpkpKiIkkA8j5JkRiVmyfE9Ibh3Jp1hr6PToJW4tObPLDffpyxbMtr9P+bm9E8ZN0WsNMUk"
    "wPcRemZ/yywNcYQ2kBA0RHwuGJU/QKE7iSS5TFn+a5HlL5ET8iOMltZjpT+/d5u532uDFnlYOOL8A3BlP2EmaAxy/DHen6dGY8If"
    "TNL4U6AbHxlq4i8eUCfimj8yqu3WWcw3hP+0z9aoa6GQT20uT7p+ws1VUrs/7s1Vk3k0yOQAS/Wlkn/69r1v6JbPnxi0ET8lxl9x"
    "iL1N10x9zZZhdUHmwPlkZPwnJc9OuF6t/CAqXCxybfWDyQlXa4tXbS6jla/F4yxVhgPLJ0ylZ5Cs/TU7BJ/i/AXk6hktxXjEWGiB"
    "AZb+gLCVMObkJIdHT9T8vPD49dF5x3yMMXjizEjdxQlvM0opGEmHYYXrJd6jflJPmOKrsTHL9R7+0wDisUI3QNTYrpdeOGpPAwP+"
    "E7dk76U1JoW6F3LAEwoY6wPMXsSkEwb7UtmSzPeapb+xPjAT1TnbmJfWiPQNSp7nSdwSPCmaB3iFcaH3/odQZHwOp/UTtEL+3Hjt"
    "5Rx9kZmcfbxJ6EuSXYvFcJ/gYikCzR3YdWjk1nYfJYQPLWAzw0/JhzNaHNNfAA+Bs3KsqNqpA1DU9tLKboSTvr4yesBFFsZtq4Hv"
    "iTD/e78DkoPQ/FMlQ3NywGPMga0q2nelnjwgCTPcGtd7srEpakLM3USxUV9pSaRPMEQmeATCHhzWHvVg+QW2cqAPN0whi1mLwpGm"
    "czEUmka05AeTVrfXH6eTH+RczcgSZAVNPEQuML6wkORApuxSI1HkYMJKcBSiOjKrbmJJPQg7WnTSPmhn5Gen4/q/rZ21Q1anilre"
    "3FL+QOB/dO6KlkpNqsiwGdCMDfdfwzSDwgc3WqJuaMmyCoqXShfv4BmoOhvud8U1fnWj04szeSoFxd1gGQw3k1h00skqfaAbTojA"
    "0fg1v0lEbypGUqx3mUoyhgDpDKOM8sHI+IBZvKRJLkku+YkX6r3M2w10D8ufEvv1G5QBVAOaaEiInusML0qv0IvSK+FFuS6fL2cd"
    "u09ygF6jE1+mN6U0EhWlBYnPR65qB4sx/LFVK5P0xswEdoSVKg67puS6PdRd85Kem5pqstytjtt8MwugmR1HvEuQA3Q5EP0AqyGI"
    "Ys3jWuYlLDETmaHg7DC1QsYtwQrLw/g7vmssz0PiK4vzq8n0JpWi6yXH21LN8+TycR+UqvBjFiAsdSzNgui5XDXN5kQ3nsOenmHh"
    "cxLktx0XKJo8L/AKz/R7Oacm465x/MU8AigHR3zJo3xfixU9+mei5EoOd5c8TMlTk1K4p+6aRKmtMQ4ca39E/wKxXCiwHNfXLpfU"
    "FE1ZmdqBqGrwhy+4ToyTfVxuTORUUb/NSPapADeXbNDfz75U6HPOYHzOnGb8/RQKQJPihB2uOtvKOhlLkpEtnp/dA6oc/ohte35m"
    "xBbnHCpUoEznZMjQ89Wry3ykulSlx8PcLBOOiLTCOa5VSttsqTVF1yqOXDdSX/39jCoe+l3gydHa8RcKct1yl7uhOJiPs/Bt2hSU"
    "gzz15YX/+H3cKhYtQqCsvsCgI0M0NFIbG4mHPGMYrb7ir50VcsTiUsViP9BkY1rmnoxMIPoRyfzdJJ1YS/alfhKasY03YMWyUzM9"
    "WuvS47KIbbO4CDZmxyiyJemMzY5xcjvTg95UDwsXX9NEWtGfwH8/Zvex0B2ClW1dZibe4+I2l5RIJcP8+bapYgALoWQob2oopYAJ"
    "WdAmZhP8pKgCy0UUV3NEHAC7dylPY4MzDcmLJlNps3FFFjKeYQ1DkEkYqpzzVyyfIoo1/D5lmYaGX6/MfiNjxQANqTnrzZkoJDQj"
    "HRpr/EIlvjiZk1+qXZjFK70YOHInoXBNHgx5cUthw7LJMburLUfftBdTyFEaFs+0B9buwGKx1px4aunFtNJxJhUZ837va8aFssdE"
    "irEkDHP1mD/L0al1U+qxDPIkkKUzQT4TvmcFt5E3FBAKYGOrWAL5aVh3xk+nfOh4PmCRNy32Y9c5g2fQZ0hXp0lc71ih78V9irwX"
    "X4DgVBXZcnkieCVTpNQO15JdsQZTvSmUhKPimJjUYS1G8B8QS+5Novv51Op8mCP+97gWc6dMs3ioBvEeImFNk1NdTVBKYRKb/9LO"
    "coiKMjQjuLs404lC/FJVASHlVqVvBVUxZiuvqhMVVWVHOEubE28OT+YkNoaSOr2Q3RY0RHgr3o3Se1Fu7TO6pTNdPANWROFUntzo"
    "AEHA2HSdDryLNTrsJ+J/dAcoQZqlLb/JLhdneCotgXH943A8HOwO1asWmlwty3kraAcXScqRXJ8qL0NX8DZ3FuAipfHMeUpBBZNg"
    "nMdCypqau4AwZ8Ukp1CFxXCKpscsydfqdjIgExFmTsu/73E8toIq3bXs6JfkcHbVs8R1f1CQn6JrF1+6WpDcUEQiWzx7IWFr1gWl"
    "OORZL+vcMUMT93FxX7t0fXXdvKkl1eH5vQWQWc154EyZv4LIby4c9LKihvXY3ShlY2UJzvg61A0MJg2BZQdKqy0KtCyUoCuhDIan"
    "rFBxfE0TewPYeEPOnwjX0iG6NZ41Vov1kq2GrJSjwOHmm8PE3Qh2VkC+uBvBTqXzgjnSpFgBmqbcSA830sNcNYmKXq2WObrQVqKK"
    "2Foli+jwleEIsA4CTMWCMC3yxmguKcDjk2GvihtdpxOFkiH5qNSawDkjfn+xUsP9N9QYX5ALmQB1pGSvozd6ucRHLfkoKUyOsK+R"
    "cZ31WTfwD7Mt143WzTpdmYqf6VqhunKDKv/sWEv6DH8rdeVuH/rMQBaIBhZhNEbmEGf1Wd/Us94vrKkyKnkVet1ow8c53bOa85Vn"
    "bsU8HUoZJZcSa4MnHVCKaHknWCFCm3KEiuFd6WnirJRGlCBp1sTBRB2FErnBe2D+pnEfsf+p0kd0KAtEh3Flz4/cqToF9iIuwN2M"
    "lBKK45HSPvdYUcopPiy8KUpBJoehum0og0mOJf7M3LXkV+EOiB+P9YtMUREBwHkdIfYmngf40cRqHMkRLsNy1xFQrtMTpoOlQcKz"
    "eVPJsEroCbES9YvH/xnNYW0mfNBC2NX3LM+D1QcutQaHnT9znzDKGJzT5NWmKEz32zyT8HNL9GGqrZvVNNpQvrEDSyhI6UTjsx9N"
    "KmHKX/kZKstRKZhMW6n1LRJX5npS+Pvirs7PVclbIffp1MP+fub90Wq2zTzvQbGqwtXzuEzW3+wVz1nwx7TeZBS+A7Ib86RDhzSU"
    "uLTLYFVlGLm43Y7dDLRLmWC9f3L/p/IWZpQIMY0RWs1+T9dH07ufsgs7pMcXmmf+hK5eKNd/gzIgc4DDnPKfxC76zP1LXmb0Gfnk"
    "3aZESdRlE13pviDPvtssrJ17sqHPFHPmg1LoKvUpeY99hVbMP2HmVqUrqkiuVb9nXoAUoEOLQxnWcex/Qpe0T0iF9hW6MGB2YihH"
    "nn2sAZ40iyRkJZqez8BQHQgNkbod+0h7E8Zej6ovJEzz95Qf6d6vmI/2afKAlJKBokU5M51MOxMZ9Yrp4dYhqVpkrGYrcdcEy4yA"
    "UT7kD86cn2B0f6TAmU/JQSHz7q9mwhcO5sPC3z7GHBQ/YZfEkBPcVvwRx809OgyS7aqsY/6TY5GErp2p7lVOK6FZX4rLCnlAplCi"
    "YzIBkR2TXoofe1yFSC/xAV/gxZ+8Mnvck/fU0zt8Er14AcvoG4hHjK/E8uPA8tgHetrTKBm+lr94U8kcLlgm8W7P0HNFqEX4ZLSQ"
    "KPyuvuA9qXkjqQilRcRk9DcldQfBGtgIJLn86ZmEf3sRMY6dzmtYjld7rT18472X8YVonUg9CIfYt1boOitwk6LCCr3gWcECEpZy"
    "gM9wTGfmHzbtaO4AE0LzpsemJfMdSIgVD5cXDv1mBkjo8q3AXzlBdKtaaVC2yMaBFSwpEbnrOVYQZ5Bs91sTZ1Znrki8H9IqtM5m"
    "vOwM9beU7BJj1M8KbeFx2lEaL+FTaC6I4+7MgtUB4dJdjX30pTcyXjYPAjdyrjmHEVRXL0IVUXG3xYVyhKUqNZFdl30XtwESTyde"
    "ieNcjdP/+36kcgR4b+ER3lyIZ+gWbgk8O4fAJ9P+MJMhvII1fpWk0UuonwHZbjqwOj27wirA15ckdk6X0AMZ2KanL3zVNBIkJn8Q"
    "ImhXdRmZXzFr17IiIegqWlumNRWCohRa5SUYDOjheF/ewAfME+UAc1OtYFP2HEDXkdmLs5rJTGim9loVQsH1E2Q3zPJ77wtfR0rC"
    "Lh2LtZC5kZHjbDMOLuiXkABnhCSQOA5kI1D3/TsRBCH9v2Viw5uKLua4Rmz9s3XjWcx9ftDFlOfPjoxnz8Ff43C58CiraBStRjs7"
    "BwcHzYNO0w9mO2ar1dph2dE3rnPwkn8IxVpGy+i06D94f+BOojm8Zb/Y1MXPCze8cxNnGuJfdph/yM8ys2WQYeewjW3Cwy3xcGjC"
    "Qxvf8IcL58LIXxn+dArAyguFMjMGvMBsD33TufHsTrJos5cq2+7C/3YzyraLmt3RJ5A3JTt8VFOaDOF/dtaUuuk5Da2htdstNSel"
    "3Yw54aO10Oc0QcOnjVvf6Z7Fx1vwaPbxEVsc9s6WmU97t22ZrVJDbI1bdpsV3dEHhEPcESAVoK2zCP4MzIJEfdvQNy0PVFtZ0dzA"
    "eb3ebpsAy/NB31g0hkbfNOaNfsv4MK64DhbVM2FUS9c0W4bZGRpzKL/gVaGZ/Kozw19ZthvdimEy8Pcdmm2rJX83xHTa7PTgBjFw"
    "areHAqDoiUHU0JQwNaT1UiqYEgK7MQgOW6JCt5WqYIoKAPWyxmAoatDbvD7MYTejE3pLC7Azk1uGkLTbxyKyVzntrrqJJhYKsHgv"
    "sbB2KBbWdgN74TDwbPdaAjzZI0ITWiIetO6wrwBRy2lNaHzqTvZKN9VKDGOyqD1IXc/n6eQ4+ASzsVU1e726+K/ZHtYy4AmJ0U4C"
    "pHpy9wbxfvfk5vX7GpxO6f/STZvNxKIAbjVkPmQcIkuH3DKgbfyvloSiJzuOzmkZSP+0DGT3tAwE0eopGUnv1IxkeFpGYrZPzUi6"
    "p2Ykg9OD1k7NSBIYltifAoLV69WyGaDtlLFnpiijMr5Oj/GQs1y6xx6T69FupRYkPcBOMy7UwMZta0VrAGJ0EalVuyT+gnU5aG3v"
    "0nwEXXYUjnFYatvbtO2FvW7fp6bCwSkiCNTFuDYjrsh4QpwnC3jz7DkJBUt3Mlng/pLMPbWW7gKL/tABOdW16qETuFPxFSVy5Pzi"
    "LtNANyCgWzhR5AQNvHHZ9Wa4xAB2aMY4t4Pdn5jBzOTOWnX8X7ObAeWCfUQh+4IUz82/NvG8a5nTjl1OPDe77YFplpITlWafuHju"
    "7Note1hSPLeGfWvYLzUnpd0nKp6b4/bUHJcaIoD+lIubT8Xzp+L5U/H8lIjnk12nfxrE84cbR+e0DKR/Wgaye1oG8ijF84ccSe/U"
    "jGR4WkbyKMXzhxxJ99SMZHB60NqpGclT8fz7KZ5nb/ujF89jEeSpeJ4lnnf+6qzn447Z7Za0ng/aY7OcKKs0+8TFc3s6GTr9kuL5"
    "YDp0rHJzUtp9stbzsWl2OmWt51Pu3/BUPH8qnj8Vz0+FeD6ZOrunwXr+sOPonJaB9E/LQHZPy0AenXj+0CPpnZqRDE/LSB6deP7Q"
    "I+mempEMTg9aOzUjeSqefx/F87xtf/TieSyCPBXPs8Tz9l+f9bxjmeWt55N2v6T1XDb7xMXzaWfS2bVKiufj3eGk65Sak9Luk7We"
    "d9vTzC1qZ4UftJ6K50/F86fi+emynjv9ces0WM8fbhyd0zKQ/mkZyO5pGcijtJ4/5Eh6p2Ykw9MykkdpPX/IkXRPzUgGpwetnZqR"
    "PBXPv5/W8+xtf/TieSyCPBXPM8TzuRP4DyugD4CSdoaqgD4wdQFpWEJAH88emf0c5K9Opi94Ly3NgtA97kzLiYoTkOzGJ5FmZ1Ka"
    "7bWkNNs1hTTbKyXNxvDU7tYBFDgS2z7gVEWOrDPk3KwNWT467YI9HZZTGFi7g2nXzFvibGk8C9g06Wc8y5J+Ov34fPXF+WKoUa08"
    "W2SK1R1drh5OBtNdO5Oy6MdVF+2ZcusKSfjA8FzBf0xg1a90kDkFcn+lC/QNOZArPc7BXxmQOqCVUhNAWx1sq8ubwH+odVgQwzSx"
    "Cfhlwo8rfSzTEm31WprYPNPILD3jpWnVbs+st/FycU55G21EMpqg3RtypNroqtiASH68P7RdJGm3VZHXtM1Bp5uxUbttuU9mlrBM"
    "27Sslaw5SOlq+g9Qc7tkbGZgYDNFOKmfW7F6g07XrjxexEFtIdTd8mQ6s7c2Kqv4ae4MS/AiJyHQWeuoU2eBGiT8SRrdlySalFDl"
    "aXFXBatp3zHH4yzy20mR34yu+90Tdd1RoWuyaxPrke4auIULIoVfunNTdE6KK73zV53Fxolc26pfDFy6AkHtvt1Ruh/vWhO7n8d4"
    "XHvt9ctGw3jlzbevvfMGPl17++Klv4mHo3EJC3/20FwCydumihfaOuKmn5JLyCRJj4xFmA7sfq+cgng8HPbNaSZJigmSCvMxXZFk"
    "pTdUkc6kPWa+YyUqmvk4h5GnWuYJTdCGPtIEuwHUZdho9wH347+dbgiPfYMe7XarMYTHBu5SvwHfGvDcb9Dzhw8wiG65CQ6S5LaW"
    "OfjWpt3Ch118ONEi6Mao3l+bMaozMaftksaottMetMul/FGaffLGqNZk1yofyjnsmuXYd6XdJ2uMagGTYZWTMFotm5sLnxqjnhqj"
    "nhqjTk0o59A6HaGcDzOOzmkZSP+0DGT3tAzk0YZyPtRIeqdmJMPTMpJHG8r5UCPpnpqRDE4PWjs1I3lqjPq+hnJmbftjMEZJEeSp"
    "MSpDPF8FPjTnNKwgemg53SQVtyqn69oms7VV2zR+ZBItT+VVJh2wPRnkBDTG8l+ein63XyceWBM4BGypazHUNPLc/EH7bCZtJwKR"
    "yfaEjr+tGfx0TV5XNqgpvrrtjtlKttcWAhHBvoQPTR5CuwBrr6u015lM7GEaMycl1qHRM40rgJq78AfoZ3doXIE3HRMNIUZXRz+t"
    "cWdimlkYqJcE9pxpDFq50xhmzCJ9QDu9Wm7jQ3WNSFt/wsZNs1bO2tOq93JBqaNZd7StH2TtvIQkbaeyJMhOrCHsCZNcP093KhGo"
    "aaprn6MwT6rKVUii03nhB4r2u3Bx2nDQBt0yB22g7T8RbVqcQd6cZGsDMaXcpe5k7TgavwfdVsbS0vGy5UELdDpxZmra/f4kOYqu"
    "pExDZRy03nIc8myaRYCXBmrZtqm23e6fvO2ODtO6yrf1V6fytTpW1yqp8p22p+awnMo3bvbJZ+8bOuakWzr+YAxAXi57X9zuk1X5"
    "dkzTLOfx0Dbb7bb1VOX7VOX7VOV7ilS+XFD7zlW+DzmOzmkZSP+0DGT3tAzkEap8H3YkvVMzkuFpGckjVPk+7Ei6p2Ykg9OD1k7N"
    "SJ6qfL+XKt+cbX8M2fukCPJU5auqfI//fzPg60U="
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
