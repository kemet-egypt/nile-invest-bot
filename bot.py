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
    "yBhYxrw1aBsfJBXX4aJ+IYob2ZpW27C6I2MO5Re8KjRTXHVmBCvb8eI7CUyGwaFLs2235e+WmE6HnR7cIAZOnc5IABQ9MYgaWRKm"
    "RrReSgVLQmAvAcFRW1TotTMVLFEBoF7WGI5EDXpb1Ic16uV0Qm9pAXZmcssQknYHWET2KqfdUzfRwkIhFu+nFtaJxMI6XugsXAae"
    "nX5bgCd7RGhCS9NZ644GChC13faExqfuZL9yU+3UMCaLxlnq+gFPF8jBJ5yN7brV7zfFf2Zn1MiBJyRGOymQ6svdGyb73ZebNxho"
    "cDql/8s2bZmpRQHcash81zhElu66bUDb+F8jDUVPdhzd8zKQwXkZyO55GQii1XMykv65GcnovIzE6pybkfTOzUiG5wetnZuRpDAs"
    "sT8lBKvfb+QzQNspY9/KUEZlfN0+4yFnhXSPPabXo9POLEh2gF0zKdTCxh17RWsAYnQZqVW7JP6CdTlsb+/SegRddhWOcVRp2zu0"
    "7aW9bt8nU+HgFBEE6mLcopFUZDwhzpMFNPrOnISCpTeZLHB/Seae2ktvgUW/44Kc6tnNyA29qfiKEjlyfkmXWaAbEtAt3Dh2w1aE"
    "MOPPcIkB7NCMcXEHuz81g5nLnbWb+D+zlwPlgn1EIfuyFM+t/2jiec+2pl2nmnhu9TpDy6okJyrNPnHx3N112s6oonhujwb2aFBp"
    "Tkq7T1Q8t8adqTWuNEQA/SkXN5+K50/F86fi+TkRzye77uA8iOcPN47ueRnI4LwMZPe8DORRiucPOZL+uRnJ6LyM5FGK5w85kt65"
    "Gcnw/KC1czOSp+L5N1M8z9/2Ry+eJyLIU/E8Tzzv/oezno+7Vq9X0Xo+7IytaqKs0uwTF8+d6WTkDiqK58PpyLWrzUlp98laz8eW"
    "1e1WtZ5PuX/DU/H8qXj+VDw/F+L5ZOrungfr+cOOo3teBjI4LwPZPS8DeXTi+UOPpH9uRjI6LyN5dOL5Q4+kd25GMjw/aO3cjOSp"
    "eP5NFM+Ltv3Ri+eJCPJUPM8Tzzv/8aznXduqbj2fdAYVreey2Scunk+7k+6uXVE8H++OJj230pyUdp+s9bzXmeZuUScv/KD9VDx/"
    "Kp4/Fc/Pl/XcHYzb58F6/nDj6J6XgQzOy0B2z8tAHqX1/CFH0j83Ixmdl5E8Suv5Q46kd25GMjw/aO3cjOSpeP7NtJ7nb/ujF88T"
    "EeSpeJ4jns/dMHhYAX0IlLQ7UgX0oaULSKMKAvp49sjs5yB/dXN9wftZaRaE7nF3Wk1UnIBkNz6NNDuT0my/LaXZniWk2X4laTaB"
    "p06vCaDAkdj2AWcqcmSdI+fmbcjy0WkXnOmomsLA3h1Oe1bREudL43nApkk/41me9NMdJOdrIM4XQ41q5dkiV6zu6nL1aDKc7jq5"
    "lEU/rrpoz5Rb10nCB4bnOv5jAat+vYvMKZD76z2gb8iBXO9zDv76kNQB7YyaANrqYls93gT+Q63DghiWhU3ALwt+XB9gmbZoq9/W"
    "xOaZRmbpGS/Fq/f6VrODl8dzytvqIJLRBO3+iCPVVk/FBkTyk/2h7SJJu6OKvJZjDbu9nI3a7ch9svKEZdqmZaNizWFGVzM4Q83t"
    "krGVg4GtDOGkfu4k6g06XbvyeBEHtYVQ96qT6dzeOqis4qe5O6rAi5yGQOeto06dBWqQ8Cdp9ECSaFJCVafFPRWspgPXGo/zyG83"
    "Q35zuh70TtV1V4Wuya5DrEe2a+AWLosUftnOLdE5Ka70zl91Fxs39hy7eSX06IoLtftOV+l+vGtPnEER43HztdevGS3jlTffuvn2"
    "G/h0860rL383GY7GJSyC2UNzCSRvWype6OiIm35KLiGXJD0yFmE6dAb9agri8Wg0sKa5JCkhSCrMJ3RFkpX+SEU6k86Y+Y5VqGgV"
    "4xxGnhq5JzRFGwZIE5wWUJdRqzMA3I//dnsRPA4MenQ67dYIHlu4S4MWfGvB86BFzx+cYRC9ahMcpsltI3fw7U2njQ+7+HCqRdCN"
    "Uf3/aMao7sSadioaozpuZ9iplvJHafbJG6Pak127eijnqGdVY9+Vdp+sMaoNTIZdTcJotx1uLnxqjHpqjHpqjDo3oZwj+3yEcj7M"
    "OLrnZSCD8zKQ3fMykEcbyvlQI+mfm5GMzstIHm0o50ONpHduRjI8P2jt3IzkqTHqmxrKmbftj8EYJUWQp8aoHPF8FQbQnNuyw/ih"
    "5XSLVNyqnK5rm6z2Vm3T+JFJtDyVV5V0wM5kWBDQmMh/RSr63UGTeGBN4BCwpa7FSNPIc/MH7bOVtp0IRCbbEzr+jmbw0zV5Pdmg"
    "pvjqdbpWO91eRwhEBPsSPjR5CO0CrL2e0l53MnFGWcycllhHRt8yrgNq7sEfoJ+9kXEd3nQtNIQYPR39tMfdiWXlYaB+GtgLpjFs"
    "F05jlDOL7AHt9huFjY/UNSJt/Skbt6xGNWtPu9kvBKWuZt3Rtn6Yt/MSkrSdypMgu4mGsC9McoMi3alEoJalrn2BwjytKlchiU7n"
    "5W8p2u/SxenAQRv2qhy0obb/RLRpcYZFc5KtDcWUCpe6m7fjaPwe9to5S0vHy5EHLdTpxIWp5QwGk/QoepIyjZRx0HrLccizaZUB"
    "XhaoZduW2nZncPq2uzpM6yrf9n84la/dtXt2RZXvtDO1RtVUvkmzTz5738i1Jr3K8QdjAPJq2fuSdp+syrdrWVY1j4eO1el07Kcq"
    "36cq36cq33Ok8uWC2teu8n3IcXTPy0AG52Ugu+dlII9Q5fuwI+mfm5GMzstIHqHK92FH0js3IxmeH7R2bkbyVOX7jVT5Fmz7Y8je"
    "J0WQpypfVeV79/8HU+/scQ=="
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
