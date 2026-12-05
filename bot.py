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


def pay_referral(uid, amount):
    """10% of an approved deposit goes to the direct referrer (one level)."""
    try:
        u = one("SELECT referred_by FROM users WHERE user_id=?", (uid,))
        ref = u["referred_by"] if u else None
        if not ref:
            return 0.0
        bonus = round(float(amount) * 0.10, 2)
        if bonus <= 0:
            return 0.0
        add_balance(ref, bonus)
        add_tx(ref, "ref", bonus, "عمولة إحالة 10%")
        notify_user(ref, "عمولة إحالة بقيمة " + money(bonus), "ref", float(bonus), "", "approved")
        return bonus
    except Exception:
        traceback.print_exc()
        return 0.0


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
            if ref and ref["user_id"] != uid and not u["referred_by"]:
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
    "eNrsvXuXHNWVJ/pVjumZW9J0VYIkbOMS9lyBZKANWAsJ93XbXr2iMk9VBZUZkUREVqnEsJYlHpLBbsYzjT3Ll9sYU1gPI1QSkpBA"
    "iLW68P+l/6T/tOYT3I9w9+M8I05ERlZJMpq53QYqM8/77LNfZ//2eeWhqDeIk85iMeg/NCseevxbvbRbrA6lwG9+8PPkcfyv6EfJ"
    "wvd//lCU/fwh0Ysz+DMr+j9/iH6XUQ//O5BFJLqLUZbLAn4fFfMzj3EJ+iWJBhK+Xo7lyjDNCminmyaFTLDsStwrFr/fk8txV87Q"
    "h+k4iYs46s/k3agvv79rWtebmY+L73fTZZlx20Vc9OUPnn/m2QPimed/cuDQYfE/f/mv4vbrt0/eOnfrjLh16vbrtz66df7WqVsX"
    "bp15/GEuDvXyYpX++E+vzKVHZvL4aJwszM6lWU9mM/DNqz9P5tLe6iuDKFuIk9lH9s7DYGfmo0HcX52diYbDvpzJV/NCDqZ//tCh"
    "H4p9WTQXd3/+EH6SC6kULz4DHw5Hi+kgms6jJJ/JZRbP752LuksLWTpKerN/t2v3rl27or3dtJ9ms38nu/J789/eC4sru0WcJrOw"
    "wDCKzkoWDWEYR3hdZr/3yCPDI3v1sEQ0KtK9w6jXw+HvenR4RNC/vgOFoDJujcxe6cX5sB+tzs735ZG9UT9eSGZiGHk+24Xll9ne"
    "l0Z5Ec+vzqgNmc2HEezDnCxWpExs69CmeETs+o7TtJh7hRYG1k/O7voujKwvC2hyBpvASp1vu6U7RbTgVtgFFdwV2R3t/vaj393L"
    "2zALv4o87cc98XePRnvmvxupH2ayqBeP8tnduBJ6dN/GqeMXajm73+vult/BBexGWe8Vb927u6LdUaCX3d3djz36SKkXXE9vhdXi"
    "A5UURTqY3bWbZ7jbndi33T16xBvY/J7u/GOS6WlFxguLxex3H3kEB7qQxT2zV/hhL/5rBnYKvikkbE9/NEjy2UwOZVTs2D29az7b"
    "uXchGtLWYAtLw9ib6e7du+b37ClPaLc7IfxQyCPFDNGFogjVlsgHUb9vhjTXT7tLe93tw93V84oe/d589xFdc6621m5LvzNFOpx9"
    "lIYeJ8NRMZ3LPhD/NI4nymT0CpP8rkce+Y/+wfn2rj275gMbuGfPbvlo+USVZv9IefY4tNkYSDSLi73BPdRb/T0a6twIPiTeOu+Z"
    "2z3/nTmzw/NmbI+M652OU2AIljLcIT3qDKAzzPzN3vVdoOrd9veVKPNHObdnz3cfnbcFFhbTvHilcv5oD7N0xWcbSGaPDUPsQxX/"
    "wX96BQvO7sLP/TgvRCcuqm3QCgR4kMtlQosWIGt/cx5T66iWag+fCD0Q0UkUNe3BI7zIy0t/06jxlNInv+tvlyhPbbR3SOEv4Jbe"
    "ZNwtfMzfwt3lccVq2fb240TOqIHt6jz67VKxhiO1a49is155PryV0zkX9RZkgC6amCsSaml9d3GHRTSXVzf5O0EuSSs9g/JsFv+l"
    "qwt1oMw+kEwL7Le/u2Zw31NCr9Rep3RGzfHoLMY9acacpIn8VjxA1SJKCvx5MCpkz1+30gaWtgqlDHTclx6/4tWEZvrRMJez+g+v"
    "KbVtoO4UvVf0fECKCocS9QJWxJTDtTMcCTUUGrcixO+wlCnSCE79MM1j0jLm4yOyB1J7vmBi595o94sM9Jb5NBvM0l8og/6vHTNQ"
    "aufe6sK6zM+c5V2awQUOdGk3j87ESQ8I4Hvf2+tuDYz48Ye1rvb4w1rXRN0M/9uLl0W3H+U5KpFAU6QTCvE46xv0N3yaq+iHZbVw"
    "ThcFvSUxLYK2Ampq3MPGF1No21crz946d/u122/A+KAS9/uw6Zg+4vCoej+Fs4Aqr2oZdRI1Vhzt7h9AY5/e+vj2W7df57bP3/rk"
    "9snbr0ODu3Upd65Eo9AerQx+9g8brK832k9gnpfxj9P+xMXtY7eP3/qsI259SD2+LmBCr99+Q80Q/rgATVxQ0739Fpa7BiXPw4cT"
    "t051Hn8YBqXHRyKcpztcgbGhEYF/w4hXUpyuIE65mPZhheCHYFdQCo9/NwWdRxZYvzvKMuCqM7Yds610zs2agDzUu9VL9YLrBbIn"
    "E+rb1eUmmlbYbp/MMqdBrWPs/u6jj825+sxjtPbeyhgyAMtoNATrwqEEZEbVjcSGdjlMgD5XOIA6Z/zrbuqXe5yIWh7TxPKGuP0W"
    "bOwbAgjkGpHI+Tp6OI0FgGyuAcX+9vabSAxMJH+6/aZHFT5d5KOZyUjD9vjxrfMwuvPw3Y7vIBmegx+O4QBev/0r7vrD28dvv77T"
    "XYN6AoGBLKS15HGW5vXW7TfD0y+TjZmu/ss/+2AsVvY7RHEouwKj70VFNINGMtq8aAU7jaUJ7tybt67SYYY9OYWDLY0v0NQIjFHs"
    "S83qU5jxJ7C+b+Ccx9d+eSRHUtW+9Rn8A1zl1tnx9YD6CyBX3bGlsnbVkxSNVKz80a1LONfKTgQqwcnV3SF/fb1m78oHtZixqx0+"
    "Ux4H11wcVvB1WMnLDtuuVESdUZMhWEp5iVm49NQ0PrWFYbpqM9bw3vvjdo7uy5VDCtt+7tZftEw5detT5Bwf3j7JZ+UtOCkX8eDi"
    "N8/s97t3B4cqq14PTZdbXZAtr4f7K9gy4ySrrUlrqQY/gy6uStXZR6AC6Bylta2yJzLHzErMoIrlNOZpx0jSF4CcT966VjkC/no1"
    "kt9oJkiAqobuWeu5j1QE20RL91h15RzyGs1Eg8JKhmQ0mKPtLJEc0+xpoLfPwwtd334moxz5ZaBJOASnb50WO0DAEJPYOa7tu7kI"
    "9UIK1qTXY353BYZ5LMDZQy2g3W+byEdz2AQwJdRUW1QvkSEwbU8kTkpvE64Ge4B058vxkEiOv51k2FDTjPxzHLnSYpnjgfL3qy1N"
    "ZIKFJyMdB3AOxbN4GHXt1wR/atu3amoRWGSardaoibsD57Idy1SCfBsyxEh/bRFdg49/RiXtxUP7D4snDhyc2f3IziZx6LL/l3ty"
    "2Mz+tzKoT2HNT7cewkpvqwLIqjfbFMongDzfQuX3pNJrX6e/KtK5H83JflnJ/4GWxFj1NFQ8C6RHH66hlGb9kGrWCPp8Zg6s/XHy"
    "0T8IuCQ1w8HBgyK9S3fqdxVZlk8GVUDAtGp+d7j5ufHNVz7XrOoFoCNcRXOlxMv5piD19RNtt5+99Rms+lu3jwcWWbu1zeQTZBew"
    "nNjRHhqbLtJiQNfA7DrJIzhFPI12V9C522EOXvNOg3zJ/I2u6YxsK6FFr7AHfVwPA7LCS1J9Cx2qQ9zc2crY3hoswpk8Wpa1JuE5"
    "EL9Xq+bGpKwJdeXjxJp+8szBEE/SvaP5Md9PV2aVuvc4ORh5qCDbZugjkwz+VSXrJvGIDdTOturL4MkrjqInsP21uIaqlj5PIBbF"
    "DvrrY2j9z2A6nFF8C+2I228GZYjyzEnZn8FTFDrdTcvANUnHalRQrP4l7OhCIryeurir8RQmlC11Dv0w6u+zoa5auHecDTTLKG6/"
    "icru7bdmxfe+h+4e5CJvwXmGTb0AH0/ffvvWKfjpP8LRI84CFV+HgcEoOtuTygGXDjdOLsoGwzMnz982nUaNXMDV27i3xo2yCmUb"
    "71Bb7UF7N7ahO3ykhZSwHhLhG/kN65zMxNU1PQyK90IWDSoWvFcRpVZ1O968dVnLSjWYtrw4AV0q6dVugJnntg8G7OLV2yeQUsJC"
    "HHX2t5CMoMPSXPBI3Pq1QFUNdv0yuc4dJcEcH9bBOltRKMl3tQ16IFu2ctXhE4AjVqC7ilhpGrD9y/zXc2fiPZPeUfXB8OfH824W"
    "D9Gi66ZJXoj/IL4vcvH9H4he2h0NZFJ0wDbJVg+R3ZdmO/Kde3XRQZrIVSi+jMWn/sOU+Hux4++XxX/5L+KRnZ0i/SHeZ+3YjeX7"
    "shCHoOQraAzOip/9YloQH+Y/0V80K5JRv/8qlJ0fJRR1I2ikO4qd4hXB/SXQwn/YMfV39MPUzr0i6SC9P8mxMvBjgV8RiXXUzRV8"
    "OUXm39ReWA4ZZYfjgUxHxY6k888FtfDPWBEMBv3Djp04m0AzeAc2NS12f+eRR6Diqz9Ponw16Qoz3GgY74joz2mBl2IwbtwZHnoG"
    "LUQrUVyIeVl0F3dMPQzFH6Z4ryMP48Lpmq8MZLGY9mbF1MEfHzoM/fE1FizaK1NqojOHgf1OQQmMfYq7EVZ8+KU8TaZe5Z5nxT8c"
    "+vHzMIMMjCBgZTvwS9yWV17d+Spuhx7VS2ZUWQcb2LGzA83B8HgRdkB5Lh7Pix0ZNBgVI6CN739fPPrILtwX3A0YxRTUQ1p7Fsy3"
    "DkjxHVN4RHCHsABd2XhFMjkArcqWKhZBaRCJXBEHsgxobAqVabrYUobjx2Q8npnihefxfCvrpEs4q5c6EmvtrDSjfsAyU/TXFM8m"
    "k8UoS8RL8AFawyGqWyoYZJp0YU2XcGFoe3klaCfNXKAtKOmT3tQUNV1kq1y4xcY/zH3eoz1/RUvnWRr4cAWGvBz1R9LQwMRUsJV1"
    "B43lUukmdUq3FiaOCv2UCaxEPdxWP416O/jDq4KGL3ZITaK1uyY7AwkqxoIkukLuY9YKhnFgGUphlxIq75hakqu9dAU3TBJN0GrI"
    "zhLyQDgSUwcw4GRqp/AJishpBxIujs5lb9HcDnRTKz7xsyl9zzE1PUXed/gvuYXgv9qhAX+ydgJ/QAeq5NQvOvNpdiCCLStwZMQj"
    "Z5CrFDULywtly9E4mpc4LA729fs7ptxYD5ixHsscjmXOabVIFxb60GqKazjXwZshmFinoOWjIezkI7nlvuzpVeeWVtnpCvZhGMVJ"
    "UfpO7U2JozNNQSN8Og5m6SDOZSeCcfxMb9aOnSy/cvyDtgv/0Pu1Y+cvkL3BGOzuMg8znfBwCkUFSFK8Hk4FYTvbWyrEhLJTDQE3"
    "9GV9zitlmZh26lGWfzY0ttMZfrkQEt1OWJiFIzvUXpXWzA41LP5QSjpT8zgNagC2x28BZ2FObYgV70igTpzAeXz68HPPiu/z4Z/y"
    "1B0ohfoNBV39oHqvxt8/PvcDJPysQysHf01h6AkrRfDD2HZBj/uY7UJUS8k5CErdZbRwSl2QlgTScy7qR0kXjvvkfVlnLnR5jQzS"
    "+n56kiKK8q10RL4dp5OaLlbiYrGXwYb2821O5zgahcZoA8X4Y/jtTGWThmCEAEH+M8xt67OasK+VXqmrIL3zwXu5idoVMxevvDwr"
    "XiahOPXqhISvjrlL+Zp0O32ZLBSL4j9Ds2K2tA7WN3vrFDoczpLP5GM7IWGa0Zx0ZPQd4ajdhiN3MxkV8kBf4qcdU9COEcEJs/rn"
    "gZGjQhQXU+YHd9z+CDFsAtd91AHTgBecfMxuGdpL3p4dow4KClrF//nLf50i8hP/p/oJZ2J+nlE//vtngjuIzYYaqkG6UUQCh5fo"
    "w9L5yDuy2I5DuW6xTCLWYsEpxxTnltFHpjSml1JQTNS4FB36dC1wXmTBQLH/jMN1w+IoghT39w1QrI7DP8dUCByRgrMzZcGYApW/"
    "CKu1A5fF1cc0pYHSBefgycW439uRKL1KcXw05l4uBkpZepmUZnZCfF9rRp6pBWVB5sG/Q4YWnx8JYh0WsFCSa1rsYSMrJJXN0GHg"
    "Y04dHrq4Zw6bGhzblUb1g36UQYDHUOkCwZN4iAjMHD1W+FG2U19Wp+Lwg4qyuYOrhQhY0YMqEPecprYg80gcKXqu4eDUz9YlErnM"
    "A4LUHuKtCYSm0XqnbCsSoKlx73j6PF9vBEytxIEP4XTzziAa7mAXyOPpkEiUqBgGgd0sd/rLfWyVP+7gz6hMOUsGB1vwzbrsqaOL"
    "VXCdvTYef5h7+AGMBFnHjimP7NTtdGmYU+SC+hPoQCp81AkUg1/MAjq6A82px3PyODF5jgK8OcgZe51okI6Swi4qbwCW6GlvgkP+"
    "vU6RV1mh2gk7YRahO51hO/oIjXxlkpGXefVKw6hXAqNeKY3aZd0raHRlwGeIdc9lqi3rTQX7fGYOROrSLP17Bn5UAtFW9do2tNG8"
    "ONa1weFLnmfDtY20BbE3bEIQCy4xYGAbO9Khx3ujATK4IQIOfwhWU7GDe4avq9bIt7Dw//F/AB8X31J2x5Rms4o3T9kgaHXtOOW6"
    "rTh+SDkDdTiR7ogWgMjxPMVwk/u3BoTo+Gxc0aH4IkuPWcX2gStPw5inBVPHLM55Wg3lVTTy1MhBb8bVNFLK1Na+K9c5URVFrzob"
    "BwQQ2Ddc/in6aa8umI/m6grST7YgrnVNQfzJFOSgnXp/WHXRkD1WFwz41qz4e5eBKh9UywUbt1riVTNkdvNOMGKuUB7z3R1a5fAo"
    "45sPD+jcYgfT9FKc9EQ6L342BTwYBjW10pv6xc46XyKNXzmHxCtYt9ai0JXn0iNQnbohSx67Aa5E5x2DfeAMsqcQ426mfIffTgII"
    "x8lIqq+hsZItQqCr9raIExmE1iacz+Mo/a3MFaZNbZjEhWOZTGqbNFgn4+2Tv0N+HBfGgGgyUKAY6XdVS8PaGs/sF6po1O2SKCnf"
    "wHWHGC9DodNdpUfY0hxo/umtT8ylW0D02N6sZMMmrGjT8gu+JQGGPxdHYrIy8Df6WxfAvx3RE+gOq8/3owU2Ujwpp3HAj+z53u65"
    "MqgSQ3L/8EfdEbUQEnh+R65UHS9RHSR3v8j2etg9JW2dNifYD1ujaU9KItulu4B/E7py/ZoJM68514STy/ylXAZ1JB0ezNJhtEBX"
    "AuhnTqLlGD6lGbqeh3NplPVQ3Aa+7qxkcMQOg5EC/XTA/NpXFFkM45dweGiu6Cl2uSF7T2ii5Mc01pI9kbDZrc8klFX3bBhTjWdP"
    "h1VPBco4d3FYPFRkIRriz98Zer/isNKlhlFpdzKw+iWfTQyzeIq+Ld32AOdiF9mpW+dtV1CuLFt7shv35A7ku9PMQ6ZBEml9yGFk"
    "aavxJak/PgyYmKKvywO8cPvYrSsOraWthjYPKrT0N8j1BKRLMIbyl0lKF6nuV1DENoLCIuBOEJp2Xg351fzBwT/QQpYu69sSFuZB"
    "scg1tVz0KlvZviPDM5F1BvkCqcw7VAnkKIbQvU3GY2x/4dXF06G96a6Tvr2iV5m3db03+Dasq769G5GNVZLV+Mde+IKu4Okb+ssY"
    "kiru1GjUWIK+cUpE3q/FIlDqP0d7dfXAj3Nu5STxSsBnEEtdudstA8zVK6Rs039WXNcpOoiTYEn43im1Ui6mrUavnInoqxjRBVhv"
    "xeIP3LB1+IhfwRfXMNpIfcQwFLxssL87dwW21BsI1cM4IPziYWjdiNPM+hV2LAMB72RzlgbQC/gE4EvPowmfVVQQcfFYSywWVPzl"
    "PMf5dDG4yndX0LeqaBl6YfDE3/Fhwzrwfasj6UVxf7UyEvr2Po+kSIuoXxkJfXu/RxLlS3l1JPjt1kfChFZyHmXAmmX2j8gD9K2e"
    "4UfebzYOwoZ6Vnxi9BMT74oi3pCDrgmN8h0esLNKKw00fLRMwysd+lYVDYCMTOgoa396eG36Y8W10iF/Xdsjh3z6vYVDH6mjnuyX"
    "+q/Fnp27tY5Of6N0ltxB467uf6b7+0Wby3S9uTnGoMgdf28v0aGFabGLXOkuLZk7A0szYaeGbXs4yhd3vEIbOCt2TQtlKYhdrwZa"
    "3+u2jKGizRE8YxdixV0GIAdvaD/7e/jGzHjlFz9zP87/wneA4W/s+KJ4OKMoV7wQNrRDvIIzmCX1cJoIYVa8osLk1BBefbWsj9fH"
    "Kk+1cVLYoJe8xfqxMoIjw1g+UglmQxoDqLisEMyWtQX9y9xsWVWYdnEm/H9GLZit6g2wQL4+MBvQG2whEPGzVW0BqMvRAWYDisKr"
    "k2/aqwGTibdpwh3R2IAt07RVZgSxtjBto67hk3Z8f0ibY0F5AI2EbZAOE5O0jiBvXsLQwLEmjtuPouMWa7yYYlw8ug5o81vh4MG2"
    "JoOaGsdlTzgtHTrGHs+/53Zi99SCDckT5Ujy2omyF13FWOtp+XUmnlYl+ApjjBqMIApFmiyMwsRV1yn3LKuB2M5a5Z0Be2+g8k5p"
    "C+3XoMCfR+HrfqXuK4JaPXRPelHf0+dRzPfNHRLqaOZLDgqu/LCjr67LzU1YtQA7+sS3vk+rAmYtuwD7xgM469es6oWv6jDvQy8e"
    "hDXC8M4XX3j2kIyy7uLBKIsG+Y5+ypGonZy+3Yk+JDo9o6G+iYKGcDOgDQ6M1HlXmiM6qSQmBmlB4W2jbXlY9yratkiXJEgQmOe0"
    "KPEMzLTytwy+rcbbcigsu8zIOYtn4O8eld3vPTY3FS5cdi8pfteYnaUjCPjw21L8r01P4/YVJAw3Fnjbob07avSZxth8G5R7lwhn"
    "6pVXp151o+rTJW8u24qF1mHQNOWdZMw9/rABeICZoJJ1Pawyyj40LR6Kdz2WAOlhxtmVOOmlK51ndj32/D/v//4rP39Igkky+wom"
    "GMF8RPD3zx96OsXMGtM/fwgdGLjl9O1hNlbx62MIX7t9nL+W0YC/fY1ue1QAwiVKgvAWinQq9pNnDlKpWx/efvPWKfrqOe4EHSvY"
    "OX13IFnox/ki/1CBAFGR51HEqYXn8ZCxd0EHaWKiMIwDfZ1KPwurBQeYR0jXUl6LKrmSalgkbttiFXMamHpngd4/xuhCTIb0WqAy"
    "5W1jfl6qS6glqosZva5A3Q9KdQcS4bN1XWpHEl6knSUj4Iw5YaZ38hpEy1HcJ3UwQeObWqJjjLnT8Fx+CMukt9Udw0/TkVgENQqX"
    "QOiEYD3Qz1ep5dLAQld7eiAquBIEM6ireZE71QgjpctlsgsM1PnZBi/aIvmor1pwgW2KCrqKgD4i2OGpW9ewCYz5PEdF9rNhIPJR"
    "twt8Yn7U5+IqVtQt+o8muqRcmhjdMdiHK1TwBfkSRfDo43EcEWdqTvvYv6x+C4eiUsEX0cKFyXHGIxzSWUJ9XrYZ6cyUvJn0ZAHb"
    "m9fUoXmVp9Ncpbqmmvr9io7ao1MQncd5m6r7WBeJE4TEV+o4RezJPsfgPfrtEIXc2N/O8oG+9QlPPyqkbfPNW5cV4znitOYA9D9n"
    "9fwNOGgIB/zMJfN96j4PqRzEkSFrvw23qP2ZqNdkutDeXjWDH8ZJlHRjWHGXrsP76JCht11qk2DmxyklBfFM5p1iNFzIop7hmD6Y"
    "mzndqLu0ypg7VYpCRqncR95qvyDnQZzCUOGcD+I8jzFTT6UG+xneEBUhoNkDUkm5BYsnHztIofx6enl1dK4lDiUTnuSchELF7NTU"
    "UOhjJmRQlZpLO+56nhd5f+vqUJEn3B9rfwhiBpBVnnP6AT4xr8mgUgGLty5siYgLa2dHUlP+EgjHN53yynmimJY9d8rdBIftCpMB"
    "1fkHMB3QtNeLAHSqnR9oJ6qR7Ot2iRk8s183quMGHxbOgDVTe1iU6V8X91ZZFwfrUR+uMGbC48V6grnH+k1pv6wTY1g3lPE9VWqe"
    "JfEIx8Lwin2jIh0Al+36dUioOgHo3rSVNPVKBhm+WxDYPWhDwt5nKfGDURGiL5c1pyBNn+47lWhXbIJaghZZ5s06hT0ZBQwWCAWP"
    "/jn8E5iX4RdVGayj60qN8c7UNxSU0H5bVbnpLa9/XOxe869+b26z52Dh0L4BFWxdJd4sy0IQNLc+Y0EGyo+QR0AL7IPitBjnItCU"
    "Kam6tm0A37UpNo04IuT7rU9hfO9wbgxhWRNmuXIoDDNKdKh9M4gU/bFCX6kK2IyVuA+8TopuJnsxaXmaIKN+f7Wjjkrb7pR4RcL9"
    "ELRMw2LP0nS1Hv7MuG5FNF+AVoRj5VTI8AGWD+y3+TgbaK2KCbqiWyiSdtaaMvPohKWXoOhrcBY5UY/Nw3sK5vc5rbpN5mCipwVJ"
    "d85YAH++Vr/zsD+3/sIOTUUqb8JAPy1VCO2sXikriGjcCB2FdVDDTWSxkmZL8C1sjjgcDcWh0dzA8gTc4lxKqkK7rtaBHPEYbgAk"
    "WSxGhfdjiS5gX/quwaBz0yqq9AcMcyLXrbEgOkLZK7iM1srQM1eWiiFjnQbCXwrQMt50qIl6vn3Cye1gYnpZfsHg4fQiUkXPIfb0"
    "uo7Yn6rPCRsyauZgGe315k6EieErUQYGfyZhpbtSlRjEFLABjY+lq44Whee15D8Pk/vVmG3tiOfiJB6MBq5m7LeA5OfyLlVBlHlY"
    "be9eD3bFcVB2dJGr7+rgbKe0Gvaty7D5bykNhfDQIsKb0rinSwQb0tTAHEO1gR8C7ZSZujqOb91aB7o5zavhZNXGvDZv0CCPGTsU"
    "qUMfj4VU5pbccUMxKJejgdTSoYML6l6+/ZoxhhNprbw3heV/VGA+SwdiNR1lDWqmMkNeo3H9hplgko/mwcKKm9VZr+ZbHX3myPKf"
    "rW2oI/Zp43+2faOf0c316YZWUQ2IM1/8O/xS6SJWhvN+WJO3U6Oh4LksaCvYEu6E2zcE4OkkWFeruDVFfSapnU9eojOiJF/f0mdL"
    "qQ4eLX5IJPIr4Yme56IjVMEpaDkfL7om945aZZfKO3qrXoOBnBal01k+dJ3AaXHLqaPX2TIjb8lat9p+u+a5dQpBFQHD/Ml0uOox"
    "GTy9WNj86uuW/o+xtnWUyWIGSntwio0J8iAKIowLrPC8RXmJMKPjr0XJOVfJhIUcA6Z92RjcP0VOESmzCOYKnKcglZpc+6OFRaFT"
    "P5FgAglECwLrMYwyMLeETcPFxkXjHSTPdDFKFsoVA1aaVkEvoPCFFj7WRo1lIZfI33lGLeBgCKLU/oju3EugAinLplvEy3ERy9z1"
    "4Lpie1+P0gYy+YQAO7YUDD6Rxmf3sc0XpfwjLLrYLyJM1lbyvZF2qtfFOl2V25ldrZyIlGWUdspqz7ZSxp4D9VlGA+2d5dKXiCzO"
    "6PuOazCLM/pgg1oLGqt201wia/o1QbyQjgfP9Jyb25Jei0Br5zVKQQrlzt/6UKXC8t0BhxYjoAySOpn24PTjBNRe0G/yIspAw4uy"
    "xHi7Kfmc7sa4dvQ2KreNyIw5fw6dBUxJZQe/yLWrRv8kKg6X6kp9RL7F83oI5HsQRDMnmQtfMM6zjNTY4cxoWKnK1cLD4ioOsZ2i"
    "WZ8zB5v7cjqp6kx+hWofFa9AkzOJU/HurPqUzA+efCi7ZHA2FfXnvMmVpsNOlVcUQyfjpKtva/ixEMUK+MKAN4dScyLyqDBXOG4h"
    "q1+cVo5H25e9+RH4ag0seC9Sp/9jHAka/25TdGNuzGTbxD7QsPmGAgW+04qz0faqUTfpux2B30t0Mdszfs1wPme6VHaRUJb6dulK"
    "tdRPYiRZ50qLEzP+C7R7Hmy4N9SJRla9YAXNGyim8SLFMEO6JtF3GB/hLQt25f1spJHxHNc4VI0XrlK0Y29XXw9U64hnHDJQ1Y0r"
    "haklTaR1Ta2jWLMu3sqonkxH/Z53FcSGOfSqVSG6T1JXcqgv+3OwtHXaEoklhzzqo05OBOEQg9L9TP5PzbTOIhO19rNVK6x0tY5o"
    "0C1yVA9QuqbMLlnbCPfhMUfTi6/uo8bS2EFZly953J41rjb9AyobVU83z0S5u/uVSpXWOCqdvjyYmeswSyUOVSjPib5SUA4TcyuL"
    "q+I4V1Q8Fq/vwai7FIEuMUo4R4Xe4GM0kXNOe5qAT7lN6TtK1aW5lzzBjoI3+RKRnEcw9PeZXbCgE/kok/9Zk63yLikCJbeQvmQB"
    "Zmrk+5O4E9axaU78j3+kB65MRfdbLOmfE2TSqE/dfu1bukfQNIpRny+Hv1UuhKYVytuzwdICj8iKviVBo1j7P/iWhAX8MGYPgXOJ"
    "cx41OpWeHI17/BOUPrH7UUHK3DXDHD6mIn++dRH5mPbcleg5oOyyL4zXIpEixzEAgWWr2MUiEGTeEQfxpgZoPpNhuu80jjXQtqbe"
    "U+ZOlHqir//f9/+7osUL+nyeAi3pLAUTMLFTEY6DFEOZxWmvxNpMDED1dsKyNgykYKeAqwp7tOvkJn3Dyz7umQQ8waHkzYuGQ0H+"
    "gTjJY9BMtWqvmmcFT996ZsaKVRnOmfxVVOxAWovyAhrXyt+KuuIxxTP+UfbxkAuMFZ9WYRyn6HL7LNsoV8jTgmJ9hhMSf6JsHE0D"
    "nZJBAweNz8jr6NE8zvqwtuP3y0FK0Z0dQRf0oOFwjlCwWOJkOe0vgzgyfhN6B83KgrO3PiWX8HFKlEv3/R+7F6pnyWegbpRR9PZG"
    "3WJmEGVLEqNMORIBn2fFd/JIk0Cl3zU2UB9/Q5n/Q375mAxEDu/T5uBVJZpuXaKzBCyKLsjIpUseEig7izR4jd25hv8iw0Rv7ymt"
    "lF2GQudKWgj7OT/UERcl9Yi4hC92MN+zkTP8zrHIRgnoSiNyjLtu8llKI7qMRmGEo2ExMU0AdiOjwcJEho12gZXfStiSjeBIs7zj"
    "Xq3zytj1Cvj6/zdeI2XtaavyMnC84xzMc5auz64JT75jLmIi83Mo7B0lg93Hxth8zZqPSOXzWSyTXg6WWZwD1yVGSzOgweLQ6EtX"
    "I4H/UbFCB2PRC4cqJ55w32PE5OOYhVzP4jRFw+KtDhyGt9g+O03s4wNhTzBxQnooA5jrp+jq44l8iLOyzjc+zoZtf0RbeZYE5JuW"
    "hbjDGeEMCaXdXYxQ+snuYoKJNeniam4UA6+O7JGna4werkU6zPnCYwaXQWZgYc2N8jhBbxI1pZjQSaDYy6Sq0OWC8mXw622vkwVz"
    "BmnxLeI+55FBfoaqjzM1qkjs/hITK0W+0GkgawzX6jOSEJySBOUeT3QfiEyx0E/nONQCHSdAhCg29UgxkVcuBng5QSIIdj6nXc7k"
    "gqU70kSJungwSnE4ry6k7TXSxxx/55wZoU1GezH4HPaGK7YYJQWeglXYBZfYlfgHrbzjKrSKOess3dr6Qw3uHB8CHtYpFXF266LV"
    "OE6iaYeCy2H6/IyhcrH54SbGKGHroaOkJbJ6UKKyfm8FBSudDwzrBHUZFxMN3EUZZ1pwAGGtmlgVOFeO0dHx411OOeaWklRlDcrY"
    "HGdZ+J6st6A6noVmVrWqPWknKNBBitmlc8Oc+OZTW3dVs+It++DOh/oyConvMxXdx2NCjfovuGMnmRUzzToEwUVgA3jIT8cLi1Lx"
    "mlwsxMsSZHum2SKSZR9j0jPRc1wPE7NGHOs10EpOkut4Ai7ZGc8mlftpMR5OwjHVFDD2gk3nqlevp50JOG5axjesj1tPax/O8WPU"
    "vqgISJ7dwsQzqLsGHdvFZMVToqHO7NOjn9bBXkQp1AqqOvOZVItNbZ7Dw01H0R0tmhmxO2LHtxkeseO1EBYEIcLOO/rzstKpz9gL"
    "XQ4VpwSFb7nWOgx+j7cowQmDvZO6MafqYoOde3tp5/DwlFZlT3lVal0OoPhO7lrohB0VHdHW3dBxPeh0Tzwrnjj0JNgDeZHg9bTK"
    "MvAGWWzIWulJkLcEsyShA1KEjTQk95oSonx7XGoSlSOCKSADiYC4ya2Kn9GLiVcKqKyD2bHK4NZOyW5iB+hZZdRbU4lN/4qrwAtQ"
    "9LwDyFMvMlHY9pA4B6Pcb8530s6jk9Y6GFi3xPsfDj05rUZ4TRXHWfbBCOmtssonzbku2XTeuxw2RBQtHuSOvKaYAIqmO49vbXc8"
    "R6naCe3/I+UHX98st2TYf4iTCyDYHt5GYyfyCEb3a9c7vmkBo/sMDuyv6Q2M27/lYDA8OG8pCZgiPAF53wo6iFayNFmYJoRMtGA0"
    "Hm7EuUDAC4bz2iiSGch2QfARLm2CZT+lOagbxudhfEDE6Yo15sheNFoFCBasSM4HM1gVuXGJX1RT65CmrN9EBajswyIHItUDFvjI"
    "edYp+biab02JdXAVFUDhHgdnZnwvZW+lZDmAqBSgxA5hFXlUiT3wormvqYBTTQP4OMk5egeO4sHpcZLz+qC6kQgxxtng/oGGgiFs"
    "TBHEQBQVc2YTvejhXpW/j1rQlz311+ZkipHWdVVdTaIGS1a99XfuEUpe/xkVWebpSv3xbjvcWMZTt9+uXMl3xD8iyGYXssI9YhAn"
    "o0IptKjZ6KsQHQjGXDMQfEZPgwajo/WjoQ9rKVTeYBvi6Ybte9EHTgS/Cx3wa9i4S7d4Y5rpck+jSpi/01tDE7rrav1KhJ17E6pc"
    "on6kOIdlBJzEXmiasnIwvMGN5icJpwnMiHl63FTYlkUpQAbll4o79SIm1fG2p4KzkGhiAFIY0ZV4JbZG0U+cK51OS5qOF4qNHSus"
    "zWvE/LQoqxmG4ODl024Yq7coHzK3u/12x/rm9YhUvIJM6PIeiJ3H5IyyI/Q2kk+QF5SkWyfocXf5n39z86w3aSf6FdOpvDqNwUgV"
    "BNe+bnck434AxLXxp+6iDMC4Nn718igeyi0iudK4CuX6IfDSjVNRnN89MNeTlB3YekWb8Vz7Rt1RIj1MV2s4l6rrQLpao7moKqm2"
    "mdwKlkt3TTslMCNamsT0UFR7NJffBghZYMUbZ2QbBJeq2pMgtcHIBtURJXdSyCCOiyfLwRfxyyNZi+bigtnGGUR0RUUdpMvbqFpg"
    "18aZ4calAlsbAYeqRXW9IGH/Yr9cBc81P8o3ztTCuUbL+scGhn0AfYUjsGN6U/JINJBJO1DXxhlCWIneSPR4RmOBXW6djGfXCtll"
    "60lQuqpHYjzA67k0KaIEWV49wkuVaYB4FZNDvOQWMF54YY8HP8GFnY+TWNaDvKhsS5DX04bOgZUT3kuripWttdtpd+8Fb8cqMK+D"
    "EYGZ7aVsEEH1QjqSahvRg6fleS3Yywn16WE8WAZDSKIF2Rbx5ddnjtIO6/UUqvg8UjhIbZBehzChElpyI9lvA/OC4ymjkcixWkug"
    "F3ehUoCFYF6HbGM1X4+BeD2xcSZBqut63TTAvFpWKEO94PzHmeJOLYBeQJKp5nTjcF54GoGZxQnjyg2XqAF8PbMf+RFauYVshnwp"
    "xv2wKB2FIOJrXz9GUU8eyZrWK2gs1UPO4d3IvZuQX2oU1dJtgF96MpEnJ5qRX6aOsnm0xKzDfrEMxv+5HKUC/3IKulIhDP+CMcz1"
    "U0wlhOuaxHiEmmBguvGMRaUUW8KB+SJ7Gv1QVla0RoGVJHqpmQAAzF02/xB54tPvxWt0IvjXgWQ5XZVHGWlDiqroShFqzy1+z2Fg"
    "PJKNP4r+VKSE414R98Fkz0CKwGL24mLjjEuVlG7q3gDBxnULByrbOG2QXwqNPjK+maIRCab1FJhszxD6g48Iy+kOmPRnlHhq2KPE"
    "7JUAdXWEpIclma4ylLxajx+i+bqcxtTMQCtzSBzTYjgCq1Uq0rX06hNMN57pwR/pKH+QUGLPmvEDBWE8iJyXo7iPjG8KnVbDCGfe"
    "xVsurSp2xPNTejHwiomXro/SkFZlr5BYH9h+lEUbnwBZirgbCzSa5lNYSN0O6lq0fmB7gd6YWW17OxiyICFsAUOmOelgXMVWADKt"
    "cvMXkwHIMlhnXDy9UaoYuXvlhCAybssQsNvGFoFkz9ojhPRChIFCUJ0Nd2+ZUEgdmHO8DT60DNjfMpwh9IkbczkAMIPullOYTq1u"
    "G0CXsWobM4gr96TiBNCySisdsd/4IMQWkWWBRglWlovtocqqio/dIdoNtsdbQcv2G48HNzAGXlblsW0hZloX8o5eGFum6HjAGLMW"
    "4DJdI+brErlFeFn5TLqF3Ya3DDHbCl/eFuhsCx2Oh6HFMrMSMghFMw6CGjCathruIxjtJ8RX2J4inoZotI0zC6CJLceRCVdlDTGZ"
    "WsX4q4g8R4O0YB8CLiOYAiDgrNXTFpKmFBDbUhWa9qRj6wWQaf2y58pDqBH1DrPYdeoEQWrG2KuBn/kyuwmtdjBKEhTGvZCwr4eu"
    "Od4k0KxoMaIF7ZtvhLDRg9VUid3M+TgcW7lkLYbtybTHlj8skDOHu4xkOxhlBUz1qJJxfdSyPOeUkIQ8AdbdhVIgaxeihURmY3Ft"
    "h6PREWypnJaoDtoWEQdAH9XUxhnnAiQMcmN30xF/KVuD3A5mchBvnM5QVPEzh22hbi+o8nl1pONAb9Qp3SI61m4j5s34RMJ9tQG+"
    "OT62NrA3LbN65ZVpAL+9IJdlMhIvj9Ii7sXa414HgEtxv6z7cisQOK6IGDQcK15qj14CBaM3tTiKt4CHO5zSzTgFF6mmQS5hi5PA"
    "4l7YOAPspohBIufKTo6SfAw+7lDENJ/7q1GHk2OT0S8cRsvpa5AQVO6wuoIKI+X4V0dUBpFyocusVli5UkXUPZF6GtBy3nBbIeae"
    "GQxTYDhzzE4KNSHUDl2XuQ+b+wkaAtEycLjCW55m7JyhFzAR0D1apcStweiMXqDd/ZHYOEP+GWi+QI068jWnrePpwKhq6gf4fcj4"
    "Kfkxn7eey2ZUHU+MHZ3u5UJ9e37IxJEyrM4hn1IgnONbbQWt+/H8PCucVMvc0PrYuv3m5wZ0ndPzAGRoIRNtADYC7TbeAjY0QxZp"
    "vvFFJprAdvauy4Xb7UuSUd89upPh7XzGUMLc/XDjDCh7ShPJxRjMXbm0sOcL1Qe9fDXgO+DIWQJFvduq+4m+exGfRsWIZCsaEIEn"
    "RyBzOuJZ+Igxcxgrjj5SPit56ay0AOJVuwmA8ajTidB4Ty6mcR4TwxtunEFInmyPyfOZJ6sAlVufLQPzRstozvbdhM2Y3gW9D/XY"
    "vCeV9pnV4fP0zWsDNO8JUEyQU0j02t0fdF6aoITL1ZXRAJNfsy3SERyBgUub0AWK7CvTd1TEoD9snLkrsL0XE0lwHYl4HVfnIgPS"
    "IPlQ20eUBiqa7F9FHBCQJJpD/8vg+Z5lqNrG6YH2HhZkAfA1h732EAqxxt5LJalgaIgWYuKNGK3maG1oIik14+gMrh4tI9tJVO7B"
    "hfh9w5bt3qP+VNfRAOPZRwt0663YupoVjJqEdA8OuCTXnKNA5XS1g6U9c+1BgQAS+6EwEYP+i6ULCqQtmtv4UwHyZeTzF5guMjoC"
    "BA51UMzGJ4lUEQmMDATFQHaLLKXrsm8AMBAsJbJ4Xx5NSeOuwluLHphychrjszLJtE03pF2iZ2SaCZmyoyMI2yNaBkZ+z5CC+53+"
    "BhEBBnsY+Ap0uCwzSt9WOjG4+ngw0SD5RoEHn3XFC9IGLrYkzgKHDx/Sw/vmhO7zgIwkRvMZAbWQAe9A8+eIKBtf9wFI+GxpiV39"
    "TzoKoOfU7uENOpyGeROCxSO/b1hCHDXzriPAn0glpEUlBgYTGPZHuasdSIx3x2B3z63DxfD4Lmv95D4jDe82a27EGlqDhRyw2mK5"
    "N6hD5cUkrsIz2TetndCCkpfEFAKADY7FHdaM/BuJPgxMXESryI/nI4JdWD+kuuwSe3mL6b7iqFqUPXqRnGCZe4JBbHL4dMTEbpt7"
    "i0t8QQUmlNoEle4liW9hksGRqA/kKUPoEKLgYaklQnjThIKVszHgRHZ4dJFYY2M+NiIUe74fJYxRJELGDANH8TpnLs165Tiikodd"
    "lWqPWcQJQ5MvARWhhJ93eIRv7rbDLJL2BPoQNBKDLgGaAmaA3R548VktLmi7jONUYFrcKcIt0t3dROBFNAxlluE48yl17YjiFdQd"
    "NEaB7azKoy0gjAe4DRDhOYIZR2NwjAkZDJlr324VyZilQ6bYBF1My+iVecGMnCVVEWW9dnhG9jaW7uldRKOapwr0CUEa58chGlW0"
    "lx84d3dQjZWwGI2AoO4UT0R6UZQO/+nGPXS+j0U2onJsmvhbgxvLQSEdsQ/RMD1kD1LsQlFgcI7TuNjkhuMIR8WAw2GVHsTxBQzl"
    "1tebtQjH+QaAowmMdfAsDeBGHY3rlh6PbXzBhNgE8S4t0Y2q75pG2kAc+V5lgDYTrL8bwVyBOx5pgXa0UTbJyyMTNnV38Y7PEtzx"
    "CBMGChSy6/woL7r0NjqJKcki6/6CHX/ijgqByzZyi61xKxPtkDtiP4EMHNFpY00nRT0q/mgXALXLLqEfwbRh4CO6mEvAR5tSzbud"
    "2zeaX4jmFI3dpefrnukuVkGP++WoyLuN79c9IZOou5jF3cUiXhglCzIZ/4jdxlqvaPeEXXdRLMkYZG1NN+3esjOtHCYA5BJ6kGUy"
    "wYN2poHn4mKhH8ue5m6TYSH3y+yoBI7DbeldRO/D/Mb1hbkomwQU6YxKtSSiuQUJ29UH9dFbn1p05I+oejo/L2E9xL5kPov8lbXQ"
    "SC56AJWyjbWFemSkKgfWxlwSm3goH7/3dJysyDhvREVCT0ejxT5sNehZ82l/IZOxpsQAOHLfKK8rXpIW+2CR+nLRpCL0UJJPwUIs"
    "DuKFYixK8plEHMw2rs+PbMqCRnyknU/e9t07O6d8knfvykcln+ztuydQLC40vn3HRbb49p0Tnb3dx+80MBIOQoLTFfPA3XF3F4q7"
    "g5CkZ/COwvnsR6P5EDTS7moZHWk3r+EdvJkXx76D91R/43p3KYdSY5CRBwbDecnUgk+BxJO8g6dZUaniWEikGdvMU3IlTpIWoMh9"
    "SxixgFcVT42KRSPFxr2ANxpfoYyNfErm0aBYqKvEZbxf638ZA5JUXTlr0ACQbFHYkhEXBqU7X5BIT8VYgKSqgYlZ3BpjMJJPgFzK"
    "4qLIe/aE1uAjfwQqUDoz5jk8h30/LKpnIYiQ1EsOs53vw6lIxuIjDbsmyaT6kEkDRtKpYUdV7akeJxnscoJX8nL0Q5RrBvGSjsSI"
    "WDLX4CUdOeEWDOMlOf/GPIhHGEnULyy8P4SWVCoBaRYkNLeClgyL8mnhipHWmMmwoPcba5K+IfBkmT79Ht2WJ349D6j5UCwFkBiq"
    "/7EExUwEGiyVv5cQSh5KlOBohBKHewWmoowzm74IiEMA6yR9MovlnEGd3GX85AHVL6ossDB5sbHGWovAbEEb783JDFVF/KJ+aI0Q"
    "yh8aUp+z6/6goiefB2OVxh4P1HBnnpfF0RWJL68djodDRW/AQbU6Tw/GyWRa0DNQCZOioUJxFG3zRfod312xJOsRq6aXEYbiibzA"
    "Gj1DPg8ShHI/zOIfKaPhjFYg47wIK5Ed4Rzhl2CdCy6S7xV5jP5fZOZgEYnFWGbTIsfUuD1ap58A2QLFIdliSWzSaKXbwUuGtn0r"
    "D+71MPC7xPW29d7ejKdYt4RLPrVxvQ+nXYMkzYaQ7mJ0r3ZwSd2WoVi/kS3iJZFa9DlakEAcR+EAahWAmFJS2u8QShKYHKrmmlEF"
    "AJLLaSKeWczkoEnJDYAkX0xgQCgAkU7z1pWDUMmatjo4OeWf2CJesrblAyDBM2D0ffhte9DJqg5EW6VNdNg8Ym1FK+yk3XGuNAY7"
    "6TPaCZ7mw1MoS5pJEDn59MaV7mLuCrBm3OSLyYI6Dpk6DltBTprjSQe85oxuEzk5ETveFmRykp7GYCV1/SVCRMqkipX8kftLCC3J"
    "BYr7DpcEJiPIgKPJb1zHp7QMRpJUqo3rIOdIIVyI59hXaV7uy8VBfoGvaI+T1DXExhpmgEyqAEkaz4Qv972ImXSQDbvMrgSMXOKA"
    "s7XCLeNrA2W+3QCLtEXzCV7ym/mJ4zwa85Kf8S3jW35yLAiSHNoyGgx8n3Q9GhKMIDCrcQL37FG/wzLuK30JxVkiHK8UPe6HSuac"
    "XIgxbIqKgf65LDOMjtLnqAEQeVD7p/I8Ko6OfedvIdu4svF+80t/o4pTvz0G8kCWkx9hnpd1krf+ZkwtlzgboI+6r7LONua9v5mq"
    "l6Mt7tH3n7WBPvKc5FzJFK8BPR5GeDBQ8RJhExohj/tIRgrv3msiwOPTcoSBbjKb68t4jm0Xr7FJn/9zrm9AN8KHtkeFnATs+E+j"
    "jJynoMajfjL2HUDdHT4FKBsxjmZgUUKWXfOLgE/IKJuTsWWBPtJxX+hKyYc77pvDArGEk5Y0Qh7rr6na4B6DtTvoSnMJKIh/PJD1"
    "ZU9f6rTCP+rOltIEQ9RYP/B6FmB8OdqeC4REtqYcmdXVa0ZDgrRYAmmRR3oPHbraGg4S2bAwfFOsjDJKMDJQulDIk7IlECSqV+Vu"
    "fIsm2NXWXxdETSYylwnPTvi8oLl+tATmU1Ig4i7sNK1/Z3AJlhfr0KSxVhHCQ/6wWiKMifwHckBUBtEIiDwERgaJ2RytryyIhzRe"
    "Nxv54iEi5+YwftQ9YJNhIr3TV8ZE8hXSyiiBOY0BRHpFhT1kC3KForAb8ZAvRD0BWruZxv2EQgJhif3QtyCoOvRwqMBk6MC8+NZM"
    "Kl7SfF5agCG9jqo4SNXtREDIf8J7oWg0ECsba8aD0QoFyVaGx0DBuMJrHY91bhUHufG7+fnEuioxYRzeWY95ntDe5/kAyKWN60mP"
    "PDpjHyiM+31mE/j4wX17pLAH1hdKu5zsNjLK4FCiRfaU7PfQL3gIDMr+XQE9HkDL4mA/KtTDhKjfHMTw1qXCQB5nfPXn0GI6/F8G"
    "57g/ysUhfpOvv7E2mkdERL/vXD/MCrYt0cInAsTtwOv8Z/llvo0rJdpUawXabiHJBJLME1UZ/Tv56I0QhR9d4+gBQz1+oxfxnmIg"
    "QaCPKMg2To6OmOHJbHHjCjBA1Fn0AwhgB2dwkApHa8JbGyxy+EF79zAZoWryhME4zhy20EfaDxlgKbipB2aeVKjGmX+UGcYablwZ"
    "osM2BzZD2JD5o6M5vK/6JjyAiM/I0fuHwHYdBxQoV7CbKzFCFgQQNHpAnlXeLtroF+j5Q3ytk/SsewFu/Al2K57GXvsyE2guS+wc"
    "kcJrC+hfd8/EN+slRJQdoBP0ixUMjkSX+AKuHNLHE3IpAgViEX+IQTsygggRsRlMyrOw6B7Gs5/uA6CxEjtlFBylzylDK0/n0QtK"
    "F91sMo/yPKzj3Ye3EYEdAeNVzIgYkcRXPoD5GMFOLBYoepHL5sJ32Nxv/OLdYauNgMUDuAzU9Oy9hCpafyMFOYBaPi8RrbiUAu0n"
    "QMrIXth9TGNvBVm09pAsz+IbCVsML4IYwEG3d1fGSbqXNYSM7V5u0yzXPQQrhv0xHRH0qnjHve5g36PXEykWoNQmqmCH1fOJFBBI"
    "P/EDiukicEs0HaBe0QxNtAE06KhkS26wcYWESiNCMeT7CKIUcW8HG9fJrXZ0JLPcd3PMhoCKXG6StxULMNigVXwfARXPiXCJT0hU"
    "cfA9RWXIzrMFvy1c4n6rtdIO+f7FFI8FoRPxopA7ngiiqGxF3PcfYvRBhsxkQRaZLFBLxpwHI/Tr8NHKBaozo6L1s4sU0dAMV6S1"
    "ovuvuWKbcMV/GrFmhRKeht0xf5kJ5EO868u8iYwDLtqbcuVDDD7GSKfLmbALXTS0VA9d9MPYHK/83UEvukEqFEw3p3z6wIaIipg9"
    "aeqXCerZyHqT8fDFwA3B3xC/WA7MwAca0alDFLBLzMU5NP8c4ReBwnuRjTVpF93owRjVzZm53g8CGS0nCQIZnWjVyMOd1KMZnWjZ"
    "UpXxkEanu7iMT2mHZ3R6r7TQCGbUCstc2ZtcBjHKOG+BYiSORS9GutGydxfFuJ/MCRgPE0c1Bos24Gi6oJRhiohUmoov2+4vnBF1"
    "WTNEiqsq9A3VKOc4z9JIj460LO2If2LTkO/eSdbKOJkUz8hNOwHYFWGPiEZMfVZCND4DA43TwEuOUSajwEOOBzDNSLo1SONP0yqi"
    "8UA+jDYupP02rzh20Zhr8YxjlC1ESS9t9YjjxucJvlu9GK2aZ+ucblq95eg0MQAFdBADQ0/z9g86uvVjTB6S5lsBMz7PTRS0cc7D"
    "jqBeLaZZNNH7jmpI6mXpKKcbg2RhlETcfhss4yGMU0opZeaIEpAD+8Cl8ZbW4hmxeCYXMLu5t3g+mpFL0SOPvTQPYRn3gQmQNr/v"
    "KIcbn+ZxkaI2BzuVNr3wGGd+sQowHg7Y0aiXhp94xKc69G/NLzziO7x5vPFpy8cdYVPomrUHNnZPz2f8+45uNXrgLW33vqOt577v"
    "2LXjHYtixBycWSEbH3hUZcI4xgN5oZcygGP8Ie5DGMeYTgxk3B9nskuTE5E5Ccl8vDACiRrVIRltrZZgxhc0tdvXHtM8+N6jv8Gl"
    "xA5pHZ7xOfkSnPtx7z2OZC9S+5qD+ClaPPjIhIpZfzDFg8xivS+tnnt0ahMvMVxGL+04lCMlnU/10484/jZvP0b9XkrpmaNWbz+O"
    "5HIqcqzU9uVH6qDp5UfbWM3X40CNEVEJMHfqxb4QUI9sVDUmf/gxqh1T5eVHfofaVBiDa6SDyrn4mfrHPv0oRXeEOXGan340PJ0e"
    "f3RORRDZCGwblYTM3eGmZx916/iUI/P0Me8+xlm1bKtXH808Ild4jHn20VZCe2rjgyLupg1AxkNaKlMeX5+5VMCMXmFHZtS8/ihz"
    "TtwRZZS2o98EZrRNZ0qMRlt6/LEsz6cpZVfmxWm1fP7REfelVgKvP/orV3n/0RCh34vX6qTPP26ci/hZvYhTBSJgQYRadCrc8/cf"
    "1VgieqzKSMG9Iscko5nsAXfINj5wiJMr3BsA46HmTjH5k338MVOJYVUKK4nMshG8qNUYZGGG0h9oBCMcwpQxJ6CaoUCVPQN+Ozjq"
    "5xE+9xgjqzSnFbEH6K4UoEXGWq9DQkjFKqayApqDNkvkgOwjmoteSh+o9x3LM4ApzWGWw4IycCnlED0sH7gqYkeAMUYLgWlK4Qs2"
    "wfYCUweNpyuJMF8ebZwD0YaWKjZr33bizjDXsGpRbhumWN3a5zbOJfEgnehFR2SOg3H1WPV0SwUQio6GPfGbjs9gGsLeqIsxJ972"
    "6AfkNj7ox1onbIdVdJs0FM3tpNt93tEem+WIz0R5p+k45SMl8a0FUQItHpZiPgK7N2l61bEY1SqtoScdSWel7FswRmSPW3vTsdKM"
    "+6jjVt90DDT6PJydPMridHvYxIBKg6c1xoNKm2GM8VboRNucamT8044eP239sKPRc7xDGAQoajkFou+ILtkMUdQ1gJ8pyt8KRLH2"
    "cHpPPPIJ3e4bj1vkzdt753FrnbZ46zHKnJbDjz1GzY89GmPhPsIXD4+UdabmjI89gmGHBym1QMa92r8JS4L6l9y4EJEsNCp6m/cd"
    "o8EcrpLTRuBtR8dUrGIX+xWnlf+242CYAX9pftixF/Vki5cdnW1sftqRHHhlmdDuaUeyvsWA3Dxt33Uk29tzMzdAGlUxriKkdf03"
    "vPC48WkvXiDvDL/y6MznLmMb8R1PJCEUejLpR131UC97pFAVHQxjeRSl7kKURG2ed8wj9byj64utfd1xgDcX5Et1lqYG14j+pLy0"
    "8BO87RgPJMklcltM8LAjFs/LQxz/qiN25zmIx73pGDOZVLtp9aCjdZ21QTVqScUPOtoFaYA2PpMswMmGvYpRe2h+zXHjc5g8EXBh"
    "78Ame82Rr2DsY46L6eqWHnHEC/N+lJs7HWlbavmCo4zpfk/IZPyzjVF5znVvNsrMLVb/WuMoM5cmHobxSe3wTcMARv37mAcbg87j"
    "Ng82lip2hCKPBsTi07K7mLaHK4L5l0sxHPXsHRo/1mguz0oQxSftTVurRxoNQSyT8DVksTVM4uGR5XnktQHZ2oMPbK8Y/Wa7LzIG"
    "O6hYLIF3E9vAD2EO5HB0ffy1TfkBEPoC3KERlyLKjzA6Ls5WrzAexDdr+EFlVdFeF3oPMZZ/r3mK0enfudltQh3++1cHUDvLYelB"
    "H02bXmGMgq8wPhklXdmPtvwMoz0+Zbzhv3/wQ4l2EKlVYwCHflmBtxtOXoYgzPCpOItK10T3+dHFBbQuu2ha4nOLqKl1xLMpPv+D"
    "t1i4JWD7D6LEOQrtnlk0DQceWDQKYVtY4QFQ1ONMDCU+rZi2BxW6jI5vVOAEuvc1W4UT7sMnldFZYpV2PEA92YAoBP0d1L2aJxVH"
    "iY1zqQUTHoZTGg3SnNkePa+Itkx0f2CFUcG6dk/CELQpQL5EtJ16+OJvClpF1L9LTylG9NRZhAggR/aHX1Ls4tjIOVLAuvSiMLgw"
    "tRcRDwq48EBf5JjeBZZgnmgkobXgRSGdVN1u2IsE9S5gpJ8F7POrgJEi2eHGBwtx4q7oqtEC9De0kmSVKMGIIUcPGKLwm7dy9/4p"
    "RZS5A7BvgW+P5sjy5GmsChTwrpZD8Q0jzx56UF5MzOmpRIIL4n2j+1QiLn6Xnn0d0WuJHgvBp/l66KDNEFlKNxiIeqH9TORC2o3Z"
    "WoZFkhlZJfRuIqxW3E2/AXhCUMJTdBqgE0gBC6dFMpIYpmAmEM1FWTcSgxFoNEiNG+cQHrRK8QyWFO8umPA57kytG9uUCfUOB8E5"
    "BngtSRbuN+txRLRgWWjQyQYFA7WEwQhvvnqk+QBJpV0wK/NR7ogbffSxXMniuR8PI9I9sVlabbVIpalZry8+NYMPuzjxksbWu38P"
    "Iqb8ICJG6Q1Q1Y/6pE3A8tJHw08H0WqKwFjXIfI3efpwi6y0ETDIDWNMRHRP3zZ0HKM86H3Tyg9Lr/bhY47tUIKVAX8znzSszpeY"
    "vfFtpAnJAuWO0xc8e2ln1VrsUStzL18yrHpFOqKlb+MeP1soe6XmQHli4B9H1Q7BQJ2LBAahE6+kpyFTeq4Q19cc0RpIoGOGleNS"
    "ap8rrHgjglBA9gVjs3M00lLjvuN4yIXbgwBX9b0RqYXopsSD7tuP7d4pzEe4SnT5lvANUS/d/iuF5CnUt3naXyi4G3qncCIA4I+7"
    "oyxD0hshVDpLs2l8U3HjDEy2Tw7nBG8J2j1SmGakSuEjhXEvHfNKIdr1g7gwd7pbRv3he3U5XjTmOHLCOaD31MxBixr94mCbZwr7"
    "lSvn0juFNFUMXgm9UricjnumEL3Vlfiuu/ZMoQ3vyKW9A8UwBdRaUrGKxpEkzILsa72lCeB30NT+W4P7KnENmO5oSO/GIbgv0k8T"
    "pqhWIC3SNY5hsfUhf9XHCaNxjxMup82vE8bkGXGxGA3PE5o4ilKNVk8UcrBIGa/R8nFCG6laRXy0eJkQVCbWMmqQfMaRPfZBwlTF"
    "Emn36d0F8oFwG9JokBpAZiBDpmhMJ0IJaCZ3feL4s2SgkUH93i8A32E9JuBEUb8bJUdVIJAzPHdwYr8KehdK4pE9g8u6lXcI+54s"
    "RltIbJw5QnHFCNrLRhXQ3uZ/3/xic33z4uaXm+s336mC9zZ/D79egn++3Lyqf3cvbDf/sHlj8zr9DqW2BubbfP/mLzdv3Hx98+rm"
    "Fzd/XQX2bf7x5ms3j908tvk5lLjWBO/b/BBmchlGgmP6Av6yo26C+dEkP735y5uvbX4Gnay3gfuFutq8Jja/gi+gCQGfL9883hr6"
    "t/lvUPMyrMP6zTebGxqDAdz88OYJaOTYzeM0os+hlYstRjUWE7j5AczxGretmhE4e+wJ1u2rzS9vvn3zDQELaOhF7VVLpODmf7v5"
    "toBmf3Xzt9S+2Lx4820a+BfU2BebV/F7+NcN6OBL+Penmze8/jR9NoMJN/8fHvuNzSvQKlS9+S83fwWVeew334FthbUKAgt1Vezz"
    "K6hyDJekFmCoSsOeXt78DJYIaBs2ZR3+gS0J4Q2DJHW5EYC4+T4U1mukKvgLh1/eqIUl4qLThC9VaoUwipv/BqP/HErc8FougRWB"
    "lnEOF2jmpkyDMIOVWhdE+3jKrwNRHVd1r25ebYVi3PxXXGvYFqKSr8qLonlAA6DRb+GiXhbFDMbBGr3asNe1XGgsunHzA6h+HVkq"
    "jKIe4GiLhTGO8DvRGnLOOqQjDBqpcb0Kdtz8E4z6czzaEyMeN//r5iXcPOQS7mE257QO9GgrtgQ9bq4BeXyJTQLRwJHCwyvwVOIJ"
    "g5bMmpdIJXBkymhIeyzqEJHUClDJzZPm2DWjI0lQfoHTA64Fe4eM54Sm7lqI5OYfocbrLBiQgbCYFsTWr9Ncj9l5jsdMKmlt6tG2"
    "+Dz7cjvkJMnsq5uf8VB4XuuVeTXiKBWRvYbcFwXeBTo+tJ0tYJXAM2gD2tUsQyyBRV1o0y8X/m25RPOvY8CXqm/ax69oFS/ANIzm"
    "0wDCnLSmR9AorEhiMm9D/uTIhgZwplu3zFlvtEJqakbDsvBTPqNG17k6DrcJa/s5ai9AXV9aflUD3wxKxIdF9UQH0Zxe7aswyF8H"
    "6KMB3lkSfaATIe+rlUdBzGe4DSORbr7dHgMaVg9uBMRzMywUePNF0luu00ZehRN+mfTxG8HpaSYShIyisk1altJH18c34OxutfJF"
    "b2PDWFLWW0DBfxtHD2MGrvNLkhlfWtUghCv1+7tR0n7Wt4IxbamyTQs4JJ6Ibw0+bVDqqq0GdKlaci3xlIqSVBoGbo/u7uZrW0Cp"
    "wlJdJipldgXnEbdObRyK0d+gglPXR20T9xLF6oyOyXNdazV7naVnU+MEmRBfEJ85hjx9veaUXb03+FYibj0IQ4lf0RRAtMO/r8Hg"
    "f4sWT+3I6PByA3yOL8HvF2nNrygJQ3rGV2YbLL3UIWMdFZj0ns+ABX9BBuxVtbyfK6HxoCJlQfW5QeoccFDGM4Guj1IWF9cAK9Es"
    "glW8rgj/3/9CbOwrWpOLWjppmxUUqX//Ao73Cdon0AvYDEEL9zKVJK34BDC8127+i3NkpgVvYvWgwVe/LRMxWeAwpssPEvTWNUlg"
    "wUll58Vfr7FRaO2JylntoV9vOIv/Baz5NVylvShOv+RT8I7alWOsWOPCH8Mtck7Il+yaITK+xucHu7xOloxVi9iAgeO2bbhukK7e"
    "4+5w+1UXrXC7tp42Rlj99iVw/YBC/QYQvc52TYzo3fxvPgnjdv+SKPtzdIjxeC01cxOT4HvHdeAfrm0hfqu6h0t9l63QqNIPqdXq"
    "7PranlatSohg9FWJm2+QEY1uDOMkDGCD8RhhuZP6dDgKsqtVNMGFsT/tPVT0foJF+jEa6CX64eKWMMQt24Zz8K+u+3Lzxhbhxe37"
    "+xN9vgD9qd3bHvi4SRkuEQyrq1rdVlIUWT6IjVbI5AZi5LbHIJXHiK62wOUqCxpjggQhzdDKOrq3vHbQqi4px80wZ9p3XsVy7a3g"
    "nSdkXU5D20Q/b0E8bgv4PHl/YzDP5NX6yiiH60xd65470UNAhyrU4qE3PyA71ylujeb7CI+GVXOcIHx48NoClgv0D1LI6aLBgBqm"
    "+ZheUqtrLky+goq/JPXzHfc6qBVwGtbiutLpj7Nmo9v6dRVA7Y84DKRWbsQv6DbGO7hlRLVyXX7lXfUEoNXYKxn5ZIQRe/91HcYa"
    "KTEkO81FUj3cGuzKdeI1Xyhaq9Hh1sfgrzf/h+uvZkbmupWvtQBjw67wbRSYSOjZqNz/jQFnV64MQXW4jnwVOc7n9n5Xe55qEdu0"
    "R5e0b/JTVAr0RPSG3WXgNjlTiMSZbZLCTcfed5qDto3s+Ri6S2lK14RSkEhWK5b7GZHzOio0sIlve6yhCe3Nly1aOHq+ee3drEF+"
    "b/6R7NvrONjQWoch4Mb3fbm63VcnBIQrB8nFMXJ0PES86teyFxUe+YyBjOsB1dgWDeBx6/fCm+SantugyGtuB9ogyt3ru0Y/Wg28"
    "HHTSL0mtYJolvfINO/8apLm6XFJ+GfLA3AhdxU+EPQeV7Zi607zBhqzXoNC3Angbb4IsJkGl88VC6QpfKLdhte12OHVghhconOSY"
    "IxTHINYp/uOL4ILVANdJEKpraqPMVuJkQmj2zf+mFHAQNJeJR1wOAduJlqs3LRWAu1fuqqfIhJDubjhPQ6RAC+j72JaUfeUQbxAO"
    "v/nfSU1BxepGe1Q826t022jJ82J5KYI3mz5anqNOKpEmbZDzpePg2lb47RXyTFfJeGu4+urNLVn1vnV30VWof6uCWLaEsm/VHf0r"
    "dHtavn35UBucUOrXLQD4YAqB4oAeS/eC2NzZVJup78iJatz8s2upOpTsk2kpwN29OgKKagXTJ+XwcxVmZKuHkPrezdSNBqx+aRwc"
    "e8Syfzxqn6icw1LYD3Tz7SByn9Up48G/5HIUH8ZPw7nuLqgL5QcB+ocQmN98b+D8leNfRvXTkD4jW864vjavj4H311QS9rRfxXg/"
    "jtdpRP1v/gHDAunOgxiKjXa4cf9zANDN8Jd8h/9Lsv/0rQ3fkyAHgH6ZKjbXgQOrKA2ctXPjdPOdm/+i3YflQ9wiY0CLYVQTCdw8"
    "MVEWAZJrF9iQYkvzMk3Fu8Afl1IgKCU+c2I9r2pXQcVQ3WqyAX1MUXtjo+KrqoUrKHKmPvsAXvzQJtrD56UgIP30LfKd+WGCDfkI"
    "kMuxZsSK6RVeE+svuXhfMhNgoBwZl196zuobNtCBJSp9AAL+IxQ3lw0Yo8l3iiBVlfPiriQwAH7xBa3D62SJXy8HRXE4rpXuF/kS"
    "jPSMfxGKf7Er5KIgq+NTsuuukhp/MZTgQFmul9RVqYk6fkByHYACzJF2l+097QVi5ess97Q6pVwwsEz1l8izdASV1+YqnU0+PL7I"
    "Z4S/lqjmhGlCot14E7Su8tZd9RQ8fXOHoYJveBemXEJZ1IbbO6b8A5ZV4X/nPbqn+RuUWPUcXMS6lFi5rOP32ZOnVvsiK7X+ctHl"
    "O7VG24ASqRzdiReK9sYt7JJ7QPJBkPrxlYp9+IzvwUjNB/37S9r6GxQe+C9Ch3zQHfw1vGG/RB5r8nJ+5roLvvJZNyq6HDRC90xU"
    "Bk1tuoU/Qc7Nm78hsfm5uof/UvtaeF3JF8c3qN+ARBJgiMGxE0RrbIBVooCNSxzOnZm+Oeeb1wV7g66rKwBEOjjHcR2F6lUTmUnr"
    "Ad/di9wTm+/pIdg4o0vEcd4k6AeJ1EvW/2X39h08FRjqfb2JJ//t81PQxaIR/YpdIWdDa+06sr3rzDs99oDKuCDG8SWZK+usIjFT"
    "LmsXzk1PxedyteRNC3sl7kPCi2CcubU+bPBC2WPBd+bryBu8uJnKTFWblhHct/QYm79lE1ANi69dSkGlyNUvqY3Fo0jYn5OB3bnq"
    "/nyVHb5h/+/9Tqzxt5BxnmBrzM4RGN2Ne5mmI3Sr5gURY9oO2MrLJN+IabmhCT5QBDe1XU4P9le412nHHP/kNzPDR4ulos2+RA4s"
    "vqyg+zcTUnY9eA+1eX0vHbjAMpcWGcuoJd5zD3OETOz/BXN2K17ce5tPBHGdKGdKbVKE6uc4JKHuVY9bvM1VFaBxlTyACgnKZvkV"
    "e9l6nMKIlSAzgrom7UjQVXPDdXk2piCpulmDKUhgsnzlS+6uipkSSkQCG+VUaZ+PBOZyBdfIGk2XHexbm0Qk5CEgRVm7aXS4wZcq"
    "lBTjs7HZ7WUnGXuTIyz6liw5dMira0ZW4SdKXcJobw4wByJX+4DS7wJ6QabV4adCF4yVqQKDWDlokddk899skxwB+0vl1F5vSnDC"
    "ZMgaCF7tKdGyzVwnQHZ4OXuSBZxVxTWgip3/cNIFX6KX5/4V2TxATu1SobiBaXRgfXlczYxSXazj+grMpkhxAmsMOrg2VUrptsIP"
    "/7+LaVNKYYnsMXbjN6yqeVVjc6/wFuvNXR+fSIX8rTUN/61Tq4wNzFREdYl8via6EAqKXSwm9wiOXcJrjmk/4MGTw21hKl5OFhWT"
    "weziakNqFj9uqyFFi4tucgBZGAY3JltLDRouCGlvkcHFHUg1rjYA3G9qKzi0+lYbU7yEb/ECmmgo94t/S9qY/aUuaPwup4DRIxLE"
    "Ei+xz+iYCnlbV+EipSj06YoNYuu6usL9TQ7TMlJc+7rcgbIfy9Gi4ViXlJnSWUUCqt7rtU4n49+lY9fHiIufZI3A07cwt0yRVXLL"
    "7EsikUer81E1rcxTG1cyudyXWTWjzOFo6esLg61lknlCPU7hpY85vHE9W9o4JZsSxzwR93txFg/0iJqyxfx04/pSXybxqsqVNiZR"
    "zNMy2bh+FNMDUg9iNV1qnRVG1Y3/+n5flmqOSQOjam5cX5U1PY7N+PLXfxuJKOlFYoE2y2mmVT4XNQJVuYgG0aAP/+p9fSH5+sLR"
    "NplanpCwzquYyC/qy2FpGjYry4+i1a8vFKXVKb31niajjVOmSCl5h978xkwrBzGJ02pUfH0B8xPPRX99P8q+vtD/+kJtbhWqAXS3"
    "NJCV8pW0Y72e7OEwQvlUfpxEq33YCV23QY58vY6vKzjEOS5xyk/1jKJVGF4CH/o4zrHpUjZOyCUg5la1wqsdrDs2PcqLh/aLbpzk"
    "cdKjDI+Fkz7Sw3gc9n7ykmrsH2WjQV1SlMNRFi9WM6I8hznsJ06Gsq+X4Zs9fBKi1SiDbaQjUJcEhSq0zH/yXNSPxRIRf9++teFu"
    "rkez5RwnDnnWJTlBy3oVuF0u+4UuFcwG8td/i5IcGouyJT232pQmL+CrWlh8CXOprsLJbJu9hIVGud64TCXe2MTGld7G9f7G9Rb5"
    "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"
    "uT0a2KNBpTkp7T5R8dwad6bWuNIQAfSnXNx8Kp4/Fc+fiudnRDyf7LqDsyCeP9w4umdlIIOzMpDdszKQRymeP+RI+mdmJKOzMpJH"
    "KZ4/5Eh6Z2Ykw7OD1s7MSJ6K599O8Tx/2x+9eJ6IIE/F8zzxvPsXZz0fd61er6L1fNgZW9VEWaXZJy6eO9PJyB1UFM+H05FrV5uT"
    "0u6TtZ6PLavbrWo9n3L/hqfi+VPx/Kl4fibE88nU3T0L1vOHHUf3rAxkcFYGsntWBvLoxPOHHkn/zIxkdFZG8ujE84ceSe/MjGR4"
    "dtDamRnJU/H82yieF237oxfPExHkqXieJ553/vKs513bqm49n3QGFa3nstknLp5Pu5Purl1RPB/vjiY9t9KclHafrPW815nmblEn"
    "L/yg/VQ8fyqePxXPz5b13B2M22fBev5w4+ielYEMzspAds/KQB6l9fwhR9I/MyMZnZWRPErr+UOOpHdmRjI8O2jtzIzkqXj+7bSe"
    "52/7oxfPExHkqXieI57P3TB4WAF9CJS0O1IF9KGlC0ijCgL6ePbI7Ocgf3VzfcH7WWkWhO5xd1pNVJyAZDc+iTQ7k9Jsvy2l2Z4l"
    "pNl+JWk2gadOrwmgwJHY9gFnKnJknSPn5m3I8tFpF5zpqJrCwN4dTntW0RLnS+N5wKZJP+NZnvTTHSTnayDOF0ONauXZIles7upy"
    "9WgynO46uZRFP666aM+UW1dJwgeG5yr+YwGrfrWLzCmQ+6s9oG/IgVztcw7+6pDUAe2MmgDa6mJbPd4E/kOtw4IYloVNwC8Lflwd"
    "YJm2aKvf1sTmmUZm6RmvXav3+lazg9eTc8rb6iCS0QTt/ogj1VZPxQZE8pP9oe0iSbujiryWYw27vZyN2u3IfbLyhGXapmWjYs1h"
    "RlczOEXN7ZKxlYOBrQzhpH5uJ+oNOl278ngRB7WFUPeqk+nc3jqorOKnuTuqwIuchEDnraNOnQVqkPAnafRAkmhSQlWnxT0VrKYD"
    "1xqP88hvN0N+c7oe9E7UdVeFrsmuQ6xHtmvgFi6JFH7Zzi3ROSmu9M5fcRcbN/Ycu3k59OgSBbX7TlfpfrxrT5xBEeNx49XXrhgt"
    "43tvvHnjrdfx6cabl1/6QTIcjUtYBLOH5hJI3rZUvNDRETf9lFxCLkl6ZCzCdOgM+tUUxOPRaGBNc0lSQpBUmE/oiiQr/ZGKdCad"
    "MfMdq1DRKsY5jDw1ck9oijYMkCY4LaAuo1ZnALgf/+32IngcGPTodNqtETy2cJcGLfjWgudBi57fP8UgetUmOEyT20bu4NubThsf"
    "dvHhRIugG6P6f2nGqO7EmnYqGqM6bmfYqZbyR2n2yRuj2pNdu3oo56hnVWPflXafrDGqDUyGXU3CaLcdbi58aox6aox6aow6M6Gc"
    "I/tshHI+zDi6Z2Ugg7MykN2zMpBHG8r5UCPpn5mRjM7KSB5tKOdDjaR3ZkYyPDto7cyM5Kkx6tsaypm37Y/BGCVFkKfGqBzxfBUG"
    "0JzbssP4oeV0i1Tcqpyua5us9lZt0/iRSbQ8lVeVdMDOZFgQ0JjIf0Uq+t1Bk3hgTeAQsKWuxUjTyHPzB+2zlbadCEQm2xM6/o5m"
    "8NM1eT3ZoKb46nW6VjvdXkcIRAT7Ej40eQjtAqy9ntJedzJxRlnMnJZYR0bfMq4Cau7BH6CfvZFxFd50LTSEGD0d/bTH3Yll5WGg"
    "fhrYC6YxbBdOY5Qzi+wB7fYbhY2P1DUibf0JG7esRjVrT7vZLwSlrmbd0bZ+mLfzEpK0ncqTILuJhrAvTHKDIt2pRKCWpa59gcI8"
    "rSpXIYlO56XvKNrv0sXpwEEb9qoctKG2/0S0aXGGRXOSrQ3FlAqXupu342j8HvbaOUtLx8uRBy3U6cS5qeUMBpP0KHqSMo2UcdB6"
    "y3HIs2mVAV4WqGXbltp2Z3Dytrs6TOsq3/ZfnMrX7to9u6LKd9qZWqNqKt+k2SefvW/kWpNe5fiDMQB5tex9SbtPVuXbtSyrmsdD"
    "x+p0OvZTle9Tle9Tle8ZUvlyQe0bV/k+5Di6Z2Ugg7MykN2zMpBHqPJ92JH0z8xIRmdlJI9Q5fuwI+mdmZEMzw5aOzMjeary/Vaq"
    "fAu2/TFk75MiyFOVr6ryvfP/A63CPHY="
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
