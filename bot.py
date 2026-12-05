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
    "eNrsvXt3XNW1J/pVVsjpltyRytgmBCTIaYHNIzzigU1y6SQjY6tqSdqoau9iPyRkN2Ng87BjktA5JyQ9crkhBIEfwbZsbCODMWMc"
    "kf/l/+T/PPoT3I9w55zrvffau3aVbIO7b/cJVlWt95prvtb8zXX4vqDTC6PWQtbr3jfF7nvke524na30OcNvfvzL6BH8l3WDaP7R"
    "X94XJL+8j3XCBP5Msu4v76PfedDBf3s8C1h7IUhSnsHveTY3+ZAoQb9EQY/D10shX+7HSQbttOMo4xGWXQ472cKjHb4UtvkkfZgI"
    "ozALg+5k2g66/NFdE6re5FyYPdqOl3gi2s7CrMt//PzTz+5jTz//s30HDrL/9fof2c03bx7fOrt1mm2dvPnm1sdb57dObl3YOv3I"
    "TlEc6qXZCv3xXw7Pxq9OpuGhMJqfmo2TDk8m4ZvXfhnNxp2Vw70gmQ+jqfun52Cwk3NBL+yuTE0G/X6XT6YracZ7E7+878ATbCYJ"
    "ZsP2L+/DT3w+5uzFp+HDwWAh7gUTaRClkylPwrnp2aC9OJ/EedSZ+v6u3bt27Qqm23E3Tqa+z9v84bkfTsPi8nYWxtEULDCMorWc"
    "BH0YxqtiXaYevv/+/qvTalgsyLN4uh90Ojj8XQ/0X2X0nwehEFTGreHJ4U6Y9rvBytRcl786HXTD+WgyhJGnU21Yfp5Mv5ynWTi3"
    "Mik3ZCrtB7APszxb5jwyrUOb7H6260GraTZ7mBYG1o9P7foRjKzLM2hyEpvASq0f2qVbWTBvV9gFFewV2R3s/uEDP5oW2zAFv7I0"
    "7oYd9v0Hgj1zPwrkD5NJ0AnzdGo3roQa3Q9x6viFXM72w+3d/EFcwHaQdA47697eFewOPL3sbu9+6IH7C73gejorLBcfqCTL4t7U"
    "rt1ihrvtif3Q3qP7nYHN7WnPPcQFPS3zcH4hm/rR/ffjQOeTsKP3Cj9M438mYafgm4zD9nTzXpROJbzPg2x898SuuWTH9HzQp63B"
    "Fhb7oTPT3bt3ze3ZU5zQbntC+CHjr2aTRBeSImRbLO0F3a4e0mw3bi9O29uHu6vmFTzw8Fz7flVztrLWbkO/k1ncn3qAhh5G/Tyb"
    "SHkXiH8CxxMkPDgsSH7X/ff/J/fg/HDXnl1zng3cs2c3f6B4ogqzv784exzaVAgkmoTZtHcP1VY/TEOdzeFD5Kzzntndcw/O6h2e"
    "02O7f1DvdJw8QzCUYQ/pAWsArX7ibvauHwFV7za/LweJO8rZPXt+9MCcKTC/EKfZ4dL5oz1M4mWXbSCZPdT3sQ9Z/Mf/5TAWnNqF"
    "n7thmrFWmJXboBXw8CCby/gWzUPW7uY8JNdRLtUecSLUQFgrktS0B4/wglhe+ptGjaeUPrld/7BAeXKjnUMKfwG3dCZjb+FD7hbu"
    "Lo4rlMs23Q0jPikHtqv1wA8LxWqO1K49ks065cXhLZ3O2aAzzz10UcdckVAL67tLdJgFs2l5kx/0ckla6UmUZ1P4H1WdyQOl94Fk"
    "mme/3d3Vg3tYCr1Ce63CGdXHo7UQdrgecxRH/HthD1WLIMrw516e8Y67boUNLGwVShnouMsdfiVWE5rpBv2UT6k/nKbktoG6k3UO"
    "q/mAFGUWJaoFLIkpi2snOBJqyDduSYgPCimTxQGc+n6chqRlzIWv8g5I7blMELvojXY/S0BvmYuT3hT9hTLo/xqfhFI7pssLazM/"
    "fZZ3KQbnOdCF3Tw0GUYdIICHH562twZG/MhOpas9slPpmqib4b+dcIm1u0GaohIJNEU6IWOPCH2D/oZPsyX9sKgWzqqioLdEukXQ"
    "VkBNDTvY+EIMbbtq5ZmtszffuPkWjA8qiX536o7pIw6PqndjOAuo8sqWUSeRY8XR7v4xNPbZ1qc3T9x8U7R9fuvczeM334QGd6tS"
    "9lyJRqE9Whn87B42WF9ntOdgnpfxj1PuxNnNIzePbn3eYlsfUY9vMpjQmzffkjOEPy5AExfkdG+ewHJXoeR5+HBs62TrkZ0wKDU+"
    "EuFiuv1lGBsaEfg3jHg5xuky4pQLcRdWCH7wdgWl8Pi3Y9B5eIb123mSAFedNO3obaVzrtcE5KHarU6sFlwtkDmZUN+srmiiboXN"
    "9vEksRpUOsbuHz3w0KytzzxEa++sjCYDsIzyPlgXFiUgMypvJDa0y2IC9LnEAeQ5E7/upn5Fj0NRy0OKWN5iN0/Axr7FgECuEomc"
    "r6KHU1gAyOYqUOwfbr6NxCCI5O8333aowqWLNJ8cjjRMj59unYfRnYfvxh9EMjwLPxzBAbx58zei649uHr355g57DaoJBAYyH1eS"
    "xxma14mbb/unXyQbPV31l3v2wVgs7beP4lB2eUbfCbJgEo1ktHnRCrYaiyPcube31ukww56cxMEWxudpKgdjFPuSs/oMZnwO1vct"
    "nPPg2q/kPOey9tbn8D/gKltnBtcD6s+AXFXHhsqaVY9iNFKx8sdbl3CupZ3wVIKTq7pD/vpmxd4VD2o2aVbbf6YcDq64OKzgm7CS"
    "ly22XaqIOqMiQ7CU0gKzsOmpbnxyC/101WSs/r13x20d3VdKhxS2/ezWP5RMObn1GXKOj24eF2flBJyUi3hw8Zun97rd24NDlVWt"
    "h6LLURdk5PWwfwVbZpBkNTVpLeXgJ9HFVao6dT9UAJ2jsLZl9kTmmF6JSVSxrMYc7RhJ+gKQ8/Gtq6Uj4K5XLfnlk14ClDVUz0rP"
    "vb8k2IZauofKK2eRVz4Z9DIjGaK8N0vbWSA5QbOngN6+8C90dfsJD1Lkl54m4RCc2jrFxkHAEJPYMajt27kI1UIK1qTTEfzuCgzz"
    "iIez+1pAu980keaz2AQwJdRUG1QvkCEwbUckDktvQ66G8ACpzpfCPpGc+HaYYUNNPfIvcORSixUcD5S/34w0kSEWnox0HMBZFM9s"
    "J+rabzDxqWnfsqkFYJFxslKhJu72nMtmLFMK8m3IEC39lUV0FT5+gkraiwf2HmSP7ds/ufv+HXXi0Gb/r3R4v579jzKoz2DNTzUe"
    "wnJnVAFk1JttCuVjQJ4nUPk9LvXaN+mvknTuBrO8W1Tyf6wkMVY9BRXPAOnRh6sopYV+SDUrBH06OQvW/iD56B4EXJKK4eDgQZHe"
    "pTp1uwoMyyeDyiNgGjW/29/87ODmS58rVvUC0BGuor5SEsv5NiP19Zyy289sfQ6rfuLmUc8iK7e2nnyE7AKWEzvaQ2NTRRoM6CqY"
    "XcfFCE4ST6PdZXTuxvXBq99pkC+Ju9EVnZFtxZToZeagD+qhR1Z4QaqP0KE8xPWdLQ/srcYinEyDJV5pEp4F8bteNjeGZU2oKx8l"
    "1vSzp/f7eJLqHc2PuW68PCXVvUfIwSiGCrJtkj4KksG/ymRdJx6xgcrZln0ZYvKSo6gJbH8trqKqpc4TiEU2Tn99Cq1/AqbDacm3"
    "0I64+bZXhkjPHOfdSTxFvtNdtwyiJulYtQqK0b+YGZ1PhFdTl+hqMIUxaUudRT+M/PuMr6sG7h1rA/Uysptvo7J788QUe/hhdPcg"
    "FzkB5xk29QJ8PHXzna2T8NN/gqNHnAUqvgkDg1G0tieVPS4d0Ti5KGsMz5Q8f9t0GtVyAVtvE73VbpRRKJt4h5pqD8q7sQ3d4WMl"
    "pJjxkDDXyK9Z52gyLK/pQVC855OgV7LgnYootcrb8fbWZSUr5WCa8uIIdKmoU7kBep7bPhiwi+s3jyGl+IU46uwnkIygw8Jc8Ehs"
    "/Zahqga7fplc55aSoI+P0MFaoyiU5LvaBj2QLVu66nAJwBIr0F1JrNQN2Pyl/3XcmXjPpHZUftD8+ZG0nYR9tOjacZRm7F/Yoyxl"
    "j/6YdeJ23uNR1gLbJFk5QHZfnIynO6ZV0V4c8RUovoTFx/5ljP2Ajf9gif33/87u39HK4ifwPmt8N5bv8owdgJKH0RicYr/41QQj"
    "Piz+RH/RFIvybvc1KDuXRxR1w2ik49kOdpiJ/iJo4V/Gx75PP4ztmGZRC+n9cRErAz9m+BWRWEveXMGXY2T+jU3DcvAgORj2eJxn"
    "41Hr1xm18GusCAaD+mF8B87G0wzegY1NsN0P3n8/VHztl1GQrkRtpocb9MPxgP6cYHgpBuPGnRFDT6CFYDkIMzbHs/bC+NhOKL6T"
    "4r1e3YkLp2oe7vFsIe5MsbH9Pz1wEPoT11iwaIfH5EQnDwL7HYMSGPsUtgOsuPPlNI7GXhM9T7GfHPjp8zCDBIwgYGXj+CVuy+HX"
    "dryG26FG9bIeVdLCBsZ3tKA5GJ5YhHEoL4qHc2w8gQaDLAfaePRR9sD9u3BfcDdgFGNQD2ntWTDfWiDFx8fwiOAOYQG6snGKJLwH"
    "WpUplS2A0sAivsz2JQnQ2Bgq03SxJQ3HT8l4PD0mFl6M53tJK17EWb3c4lhrR6kZ+QOWGaO/xsRsEp7lScRehg/QGg5R3lLBIOOo"
    "DWu6iAtD2ytWgnZSzwXagpIu6Y2NUdNZsiIKN9j4naLPO7Tnh5V0nqKB95dhyEtBN+eaBoamglHWHTSWS4Wb1DHVmp84SvRTJLAC"
    "9Yi2unHQGRcfXmM0fDbOFYlW7hpv9TioGPOc6Aq5j14rGMa+JSiFXXKoPD62yFc68TJuGCeaoNXgrUXkgXAkxvZhwMnYDuYSFJHT"
    "OBIujs5mb8HsOLqpJZ/4xZi65xibGCPvO/xLbiH4Vzk04E+hncAf0IEsOfar1lyc7AtgyzIcGfHISeQqWcXCioUy5Wgc9UvsFwcz"
    "3e74mB3rATNWY5nFscxarWbx/HwXWo1xDWdbeDMEE2tltHw0hB3iSI7clzm98tzSKltdwT70gzDKCt/JvSlwdEFT0Ig4HfuTuBem"
    "vBXAOH6hNmt8h5BfKf5B24V/qP0a3/ErZG8wBrO7gofpTsRwMkkFSFJiPawKzHQ2XSgkCGWHHAJu6CvqnJfKCmLaoUZZ/FnT2A5r"
    "+MVCSHQ7YGHmXx2Xe1VYMzNUv/hDKWlNzeE0qAGYHr8HnEVwak2seEcCdcIIzuNTB597lj0qDv+Yo+5AKdRvKOjqx+V7NfH9I7M/"
    "RsJPWrRy8NcYhp4IpQh+GNgu6HGfCrsQ1VJyDoJSdxktnEIXpCWB9JwNukHUhuM+fF/GmQtdXiWDtLqfDqeIonSUjsi3Y3VS0cVy"
    "mC10EtjQbrrN6RxFo1AbbaAYfwq/nS5tUh+MECDIX8PcRp/VkH0tdwpdeeldHLxX6qhdMnN2+JUp9goJxbHXhiR8ecxtylek2+ry"
    "aD5bYP8KzbKpwjoY3+zWSXQ4nCGfyadmQkw3ozhprvUdZqndmiO3Ex5kfF+X46fxMWhHi+BIsPrngZGjQhRmY/oHe9zuCDFsAtc9"
    "b4FpIBacfMx2GdpLsT3jeQsFBa3i/3r9j2NEfuy/yp9wJvrnSfnjf3zORAeh3lBNNUg3kkjg8BJ9GDrPnSOL7ViUaxdLOGIt5q1y"
    "guLsMurIFMb0cgyKiRyXpEOXrhnOiywYKPavOFw7LI4iSHF/3wLF6ij874gMgSNSsHamKBhjoPIXYbXGcVlsfUxRGihdcA4eXwi7"
    "nfFI6lWS46Mx90rWk8rSK6Q0CyfEo0ozckwtKAsyD/7rM7TE+eEg1mEBMym5JtgeYWT5pLIeOgx8wKnDQxd29GGTgxN2pVb9oB9p"
    "EOAxlLqA9yQeIALTR08o/CjbqS+jU4nwg5KyOS6q+QhY0oMsEHaspkaQeSSOJD1XcHDqZ3SJRC5zjyA1h3g0gVA3WueUjSIB6hp3"
    "jqfL89VGwNQKHPgATjdt9YL+uHCBPBL3iUSJimEQ2M1Sq7vUxVbFx3HxGZUpa8ngYDNxs8478uhiFVxnp41HdooefgwjQdYxPuaQ"
    "nbydLgxzjFxQfwcdSIaPWoFi8IteQEt3oDl1xJwcTkyeIw9v9nLGTivoxXmUmUUVG4AlOsqbYJF/p5WlZVYod8JMWIjQHdawLX2E"
    "Rr48zMiLvHq5ZtTLnlEvF0Zts+5lNLoS4DPEumcT2ZbxpoJ9PjkLInVxiv47CT9KgWiqOm1r2qhfHOPaEOFLjmfDto2UBTHtNyGI"
    "BRcYMLCN8bjv8N6ghwyuj4DDJ8BqysZFz/B12Rr5Hhb+z/8Z+Dj7nrQ7xhSblbx5zARBy2vHMdttJeKHpDNQhROpjmgBiBzPUww3"
    "uX8rQIiWz8YWHZIvCukxJdk+cOUJGPMEE9QxhXOekEN5DY08OXLQm3E1tZTStZXvynZOlEXRa9bGAQF49g2Xf4x+mlYF03y2qiD9"
    "ZAriWlcUxJ90QRG0U+0PKy8assfyggHfmmI/sBmo9EE1XLBBq8Ve00MWbt4hRiwqFMd8e4dWOjzS+BaHB3RuNi5oejGMOiyeY78Y"
    "Ax4Mgxpb7oz9akeVL5HGL51D7DDWrbQoVOXZ+FWoTt2QJY/dAFei847BPnAGhacQ427GXIffDgIIh1HO5dfQWMEWIdBVc1vEigxC"
    "axPO51GU/kbmMt2mMkzCzLJMhrVNaqyTwfbJ95Efh5k2IOoMFChG+l3Z0jC2xtN7mSwatNskSoo3cO0+xstQ6HRb6hGmtAg0/2zr"
    "nL5084ge05uRbNiEEW1KfsG3JMDw5+zVkKwM/I3+VgXwb0v0eLrD6nPdYF4YKY6UUzjg+/c8vHu2CKrEkNy//E11RC34BJ7bkS1V"
    "B0tUC8ndzZJpB7snpa3V5hD7YWrU7UlBZNt05/FvQle2XzMSzGvWNuH4kviSL4E6Evf3J3E/mKcrAfQzR8FSCJ/iBF3P/dk4SDoo"
    "bj1ft5YTOGIHwUiBflpgfs1kWRLC+DkcHporeoptbii8JzRR8mNqa8mcSNjsxmcSysp7NoypxrOnwqrHPGWsuzgs7isyH/Tx5wf7"
    "zq84rHixZlTKnQysftFlE/0kHKNvC7c9wLmEi+zk1nnTFZQrytYOb4cdPo58d0LwkAmQREofshhZ3Gh8UeyODwMmxujr4gAv3Dyy"
    "dcWitbjR0OZAhebuBtmegHgRxlD8MorpItX+CoqYRlBYeNwJTNHOaz6/mjs4+B+0kMRL6rZECHOvWBQ1lVx0KhvZPp7gmUhavXSe"
    "VOZxWQI5iiZ0Z5PxGJtfxOri6VDedNtJ31zRK83buN5rfBvGVd/cjSiMVZLV+Mc0fEFX8PQN/aUNSRl3qjVqLEHfWCUC59dsASj1"
    "18G0qu75cdauHEVOCfgMYqnNd9tlgLk6haRt+mvJda2ivTDyloTvrVLLxWLKanTK6Yi+khGdgfWWLfzYDluHj/gVfHEVo43kRwxD"
    "wcsG87t1V2BKvYVQPYwDwi92QutanCbGrzC+BAS8Q5izNICOxycAXzoeTfgso4KIi4dKYglBJb6cE3E+bQyuct0V9K0sWoReaDzx"
    "gy5sWAW+jzqSThB2V0ojoW/v8kiyOAu6pZHQt3d7JEG6mJZHgt+OPhJBaAXnUQKsmSc/Rx6gbvU0P3J+M3EQJtSz5BOjnwTxLkvi"
    "9Tno6tAoD4oBW6u0XEPDh4o0vNyib2VRD8hIh44K7U8Nr0l/QnEtdSi+ruxRhHy6vflDH6mjDu8W+q/Enp3dWkOnv1Y6C+6gQVf3"
    "v1D9/arJZbra3BRjUPj4D8wlOrQwwXaRK92mJX1nYGjG79QwbffzdGH8MG3gFNs1waSlwHa95ml92m4ZQ0XrI3gGLsSyvQxADs7Q"
    "fvED+EbPePlXv7A/zv3KdYDhb8LxRfFwWlEueSFMaAc7jDOYIvVwgghhih2WYXJyCK+9VtTHq2OVx5o4KUzQS9pg/YQygiPDWD5S"
    "CaZ8GgOouEIhmCpqC+qX2amiqjBh40zE/9NqwVRZb4AFcvWBKY/eYAqBiJ8qawtAXZYOMOVRFF4bftNe85hMYpuG3BGFDRiZpo0y"
    "w4i1+WkbdQ2XtMO7Q9oiFlQMoJawNdJhaJJWEeT1S+gbONbEcbtRdKLFCi8mGxSPrgLa3FZE8GBTk0FOTcRlDzktFTomPJ4/EO2E"
    "9qkFG1JMVESSV05UeNFljLWalltn6GmVgq8wxqjGCKJQpOHCKHRcdZVyL2Q1ENsZo7wLwN5bqLxT2kLzNSjw51H42l/J+wqvVg/d"
    "k17UdfR5FPNdfYeEOpr+UgQFl34Y78rrcn0TVi4gHH3se4/SqoBZK1yAXe0BnHJrlvXC11SY94EX98MaYXjniy88e4AHSXthf5AE"
    "vXS8G4tI1FZK3+5AHxKdnryvbqKgIdwMaEMERqq8K/URnVQSE4M0oPCm0bZiWHcq2jaLFzlIEJjnBCvwDMy08m0G35bjbUUorHCZ"
    "kXMWz8D3H+Dthx+aHfMXLrqXJL+rzc7SYgR8+EMh/tekp7H78hKGHQu87dDe8Qp9pjY23wTl3ibCGTv82thrdlR9vOjMZVux0CoM"
    "mqa8g4y5R3ZqgAeYCTJZ106ZUfa+CXZfuOuhCEgPM84uh1EnXm49veuh53+999HDv7yPg0kydRgTjGA+Ivj7l/c9FWNmjYlf3ocO"
    "DNxy+vagMFbx6yMIX7t5VHzNg5749g267ZEBCJcoCcIJFOlU7GdP76dSWx/dfHvrJH31nOgEHSvYOX23L5rvhumC+KEEAaIiz6OI"
    "kwsvxkPG3gUVpImJwjAO9E0q/SysFhxgMUK6lnJalMmVZMMssttmK5jTQNc7A/T+KUYXYjKkNzyVKW+b4OeFuoRaorqY0esK1P2w"
    "ULfHET5b1aVyJOFF2hkyAk7rE6Z7J69BsBSEXVIHIzS+qSU6xpg7Dc/lR7BMalvtMbwU52wB1ChcAqYSgnVAP1+hlgsD813tqYHI"
    "4EoQzKCupllqVSOMlCqX8DYwUOtnE7xoiqR5V7ZgA9skFbQlAX1MsMOTW1exCYz5PEtF9grDgKV5uw18Yi7viuIyVtQu+nMdXVIs"
    "TYzuCOzDFSr4An+ZInjU8TiKiDM5pxnhX5a/+UNRqeCLaOHC5ETGIxzSGUJ9XjYZ6fSUnJl0eAbbm1bUoXkVp1Nfpbymivrdipba"
    "o1IQncd566ozQhcJI4TEl+pYRczJPivAe/TbAQq5Mb+dEQd665yYfpBx0+bbW5cl43nVas0C6H8h1PO34KAhHPBzm8xn5H0eUjmI"
    "I03Wbht2UfMzUa/OdKG8vXIGT4RRELVDWHGbrv37aJGhs11yk2DmRyklBfFMwTtZ3p9Pgo7mmC6YW3C6vL24IjB3shSFjFK5j53V"
    "foHPgTiFocI574VpGmKmnlIN4Wd4i5WEgGIPSCXFFgyefOAgmfTrqeVV0bmGOKRMeFzkJGQyZqeihkQfC0IGVam+tOWuF/Mi729V"
    "HSrymP1j5Q9ezACyyrNWP8An5hQZlCpg8caFDRGJwsrZEVWUvwTC8W2rvHSeSKZlzp10N8FhuyLIgOr8BEwHNO3VIgCdKucH2oly"
    "JDPtNjGDp/eqRlXc4E5mDVgxtZ2sSP+quLPKqjhYj+pw+TETDi9WE0wd1q9Lu2WtGMOqoQzuqVTzDIlHOBaaV8zkWdwDLtt265BQ"
    "tQLQnWlLaeqU9DJ8uyCwe9CGmLnPkuIHoyJYly8pTkGaPt13StEu2QS1BC0KmTdlFXZkFDBYIBQ8+mfxT2Beml+UZbCKris0Jnam"
    "uiGvhHbbKstNZ3nd42L2Wvzq9mY3exYWDu0bUMHWZOLNoiwEQbP1uRBkoPww/ipogV1QnBbClHma0iVl16YN4LsmxaYWR4R83/oM"
    "xveuyI3BDGvCLFcWhWFGiRa1rwcRoz+WqStVBpuxHHaB13HWTngnJC1PEWTQ7a605FFp2p0Ur0i4H4GWqVnsGZqu0sOfHtQtC+Yy"
    "0IpwrCIVMnyA5QP7bS5MekqrEgRd0i0kSVtrTZl5VMLSS1D0DTiLIlGPycN7Eub3Ba26Seago6cZSXeRsQD+fKN652F/tv4hHJqS"
    "VN6GgX5WqODbWbVSRhDRuBE6CusghxvxbDlOFuFb2Bx2MOizA/lsz/AE3OKUc6pCuy7XgRzxGG4AJJktBJnzY4EuYF+6tsGgctNK"
    "qnQHDHMi1622IFpM2iu4jMbKUDOXloomY5UGwl0K0DLetqiJer55zMrtoGN6hfyCwcPpRaSKmkPo6HUttjeWnyNhyMiZg2U07cyd"
    "CBPDV4IEDP6Ew0q3uSzRCylgAxofSFctJQrPK8l/Hib3mwHb2mLPhVHYy3u2Zuy2gORn8y5ZgRV5WGXvTg9mxXFQZnSBre+q4Gyr"
    "tBz21mXY/BNSQyE8NAvwpjTsqBLehhQ1CI4h28APnnaKTF0exxNba0A3p8RqWFm1Ma/NWzTII9oORepQx2M+5qkhd9xQDMoV0UBy"
    "6dDBBXUv33xDG8MRN1be28zwPyowl8Q9thLnSY2aKc2QN2hcvxNMMErzObCwwnp11ql5oqXOHFn+U5UNtdiMMv6nmjf6Od1cn6pp"
    "FdWAMHHFv8UvpS5iZLjYD2Pytio0FDyXGW2FsIRb/vY1ATg6CdZVKm5FUZdJKueTk+iMKMnVt9TZkqqDQ4sfEYn8hjmi57ngVapg"
    "FTScTyy6IveWXGWbyltqq96AgZxihdNZPHQtz2mxy8mj1xqZkTdkraO236x50TqFoDKPYf543F9xmAyeXiysf3V1S/fHUNk60mTR"
    "A6U9OCmMCfIgMiKMC0LhOUF5iTCj429ZwTlXyoSFHAOmfVkb3C8hpwikWQRzBc6TkUpNrv18foGp1E8kmEAC0YLAevSDBMwtZtJw"
    "CeOi9g5SzHQhiOaLFT1WmlJBL6DwhRY+VUaNYSGXyN95Wi5grw+i1PyI7txLoAJJy6adhUthFvLU9uDaYnumQ2kDBfn4ADumFAw+"
    "4tpn96nJFyX9I0J0Cb8I01lbyfdG2qlaF+N0lW5n4WoViUiFjFJOWeXZlsrYc6A+86CnvLOi9CUii9PqvuMqzOK0Otig1oLGqtw0"
    "l8iafoMRL6TjIWZ61s5tSa9FoLXzBqUghXLntz6SqbBcd8CBhQAog6ROojw43TACtRf0mzQLEtDwgiTS3m5KPqe60a4dtY3SbcMS"
    "bc6fRWeBoKSig5+lylWjfmIlh0t5pT4m3+J5NQTyPTCimeOCC1/QzrOE1Nj+ZN4vVRXV/MMSVSxiO0mzPqsPtujL6qSsM7kVyn2U"
    "vAJ1ziSRindH2aekf3DkQ9Elg7MpqT/nda40FXYqvaIYOhlGbXVbIx4LkaxAXBiIzaHUnIg8yvQVjl3I6BenpOPR9GVufhi+WgML"
    "3gnk6f8UR4LGv90U3ZhrM9k0MQMatrihQIFvtWJttLlqVE26bkfg9xxdzOaMX9Wcz5oulV0glKW6XbpSLvWzEEnWutISiRl/D+2e"
    "BxvuLXmikVXPG0HzFoppvEjRzJCuSdQdxsd4y4JdOT9raaQ9xxUOVe2FKxVtmdvVNz3VWuxpiwxkde1KEdQSR9y4ptZQrBkXb2lU"
    "j8d5t+NcBQnDHHpVqhDdJ8krOdSX3TkY2jpliMSQQxp0UScngrCIQep+Ov+nYlpnkIka+9moFUa6Gkc06BYpqgcoXWPBLoW24e/D"
    "YY66F1fdR42ltoOiLl/wuD2rXW3qB1Q2yp5uMRPp7u6WKpVaE1Hp9OX+RF+HGSqxqEJ6TtSVgnSY6FtZXBXLuSLjscT67g/aiwHo"
    "EnkkclSoDT5CEzlrtacI+KTdlLqjlF3qe8ljwlHwtrhEJOcRDP0DwS6EoGNpnvB/VWQrvUuSQMktpC5ZgJlq+f447oRxbOoT/9Nn"
    "1MClqWh/iyXdc4JMGvWpm298T/UImkaWd8Xl8PeKhdC0Qnl7xlua4RFZVrckaBQr/4e4JRECvh8KD4F1iXMeNTqZnhyNe/wTlD62"
    "+wFGytxVzRw+pSKfbF1EPqY8dwV69ii7whcm1iLiLMUxAIElK9jFAhBk2mL78aYGaD7hfrpv1Y7V07ai3pP6TpR6oq//3w/+XdLi"
    "BXU+T4KWdIaCCQSxUxERB8n6PAnjToG16RiA8u2EYW0YSCGcArYq7NCulZv0LSf7uGMSiAn2udi8oN9n5B8IozQEzVSp9rJ5oeCp"
    "W89EW7Eyw7kgfxkV2+PGoryAxrX0t6KueETyjJ/zLh5yhrHiEzKM4yRdbp8RNsoV8rSgWJ8UCYnPSRtH0UCrYNDAQRNn5E30aB4V"
    "+rCy4/fyXkzRnS1GF/Sg4YgcoWCxhNFS3F0CcaT9JvQOmpEFZ7Y+I5fwUUqUS/f9n9oXqmfIZyBvlFH0dvJ2NtkLkkWOUaYiEgGf"
    "Z8V38kiTQKXfNjZQH39Lmv998fIxGYgivE+Zg+tSNG1dorMELIouyMilSx4SKDuFNHhVuHM1/0WGid7ek0opuwyFzha0EOHn/EhF"
    "XBTUI+ISrtjBfM9azoh3jlmSR6Ar5eQYt93kU5RGdAmNwgBHI8TEBAHYtYwGCxMZNtoFRn5LYUs2giXN0pZ9tS5WxqyXx9f/f/Aa"
    "SWtPWZWXgeMdFcE8Z+j67Cpz5DvmIiYyP4vC3lIyhPtYG5tvGPMRqXwuCXnUScEyC1PgusRoaQY0WBwafWlrJPB/VCxTwVj0wqHM"
    "icfs9xgx+ThmIVezOEXRsHirA4fhhLDPThH7+JCZE0yckB7KAOb6Gbr6xEQ+wlkZ55s4zpptf0xbeYYE5NuGhdjDyXGGhNJuLwQo"
    "/Xh7IcLEmnRxNZuHwKsDc+TpGqODaxH3U3HhMYnLwBOwsGbzNIzQm0RNSSZ0HCj2MqkqdLkgfRni9bY3yYI5jbR4grjPeWSQn6Pq"
    "Y02NKhK7vySIlSJf6DSQNYZr9TlJCJGSBOWemOgMiEw2341nRagFOk6ACFFsqpFiIq+U9fBygkQQ7HxKu5zweUN3pIkSdYnBSMXh"
    "vLyQNtdIn4r4O+vMMGUymovB57A3XLGFIMrwFKzALtjELsU/aOUtW6GVzFll6VbWH2pwZ8UhEMM6KSPOti4ajeM4mnYouCymL54x"
    "lC42N9xEGyXCemhJaYmsHpSopNtZRsFK5wPDOkFdxsVEA3eBh4kSHEBYKzpWBc6VZXS03HiXk5a5JSVVUYPSNscZIXyPV1tQLcdC"
    "06ta1p6UExToIMbs0qlmTuLmU1l3ZbPihHlw5yN1GYXE97mM7hNjQo36H7hjxwUrFjRrEYQoAhsghvxUOL/AJa9J2Xy4xEG2J4ot"
    "Ill2MSY9YR3L9TA0a8SxXgWt5Di5jofgkq3BbFK6nxbC/jAcU04BYy+E6Vz26nWUMwHHTcv4lvFxq2nN4Bw/Re2LioDk2c10PIO8"
    "a1CxXYKsxJRoqJMzavQTKtiLKIVaQVVnLuFysanNs3i46Sjao0UzI7RHbPk2/SO2vBbMgCCY33lHf16WOvVpc6ErQsUpQeEJ21qH"
    "we9xFsU7YbB3YjvmVF5sCOfeNO0cHp7CquwprkqlywEU3+FdCy2/o6LFmrobWrYHne6Jp9hjBx4HeyDNIryellkG3iKLDVkrPQly"
    "ggmWxFRACjORhuRek0JU3B4XmkTliGAKyEACIG5yq+Jn9GLilQIq62B2rAhwa6tgNwkH6Blp1BtTSZj+JVeBE6DoeAeQp14URGHa"
    "Q+Ls5anbnOuknUMnrXEwCN0S739E6MkpOcKrsjjOsgtGSGdFqHxcn+uCTee8y2FCRNHiQe4o1hQTQNF05/Ct7ZbjKJU7ofx/pPzg"
    "65vFljT793FyBgTbwdto7IS/itH9yvWOb1rA6D6HA/tbegPj5h9EMBgenBNSAsYIT0Det4wOouUkjuYnCCETzGuNRzRiXSDgBcN5"
    "ZRTxBGQ7I/iIKK2DZT+jOcgbxudhfEDE8bIx5she1FoFCBasSM4HPVgZuXFJvKgm1yGOhX4TZKCy97MUiFQNmOEj50mr4OOqvzUl"
    "1iGqyAAK+zhYMxP3UuZWihcDiAoBSsIhLCOPSrEHTjT3VRlwqmgAHyc5S+/AUTw4PU5yXh1UOxIhxDgb3D/QUDCETVAEMRBJxSKz"
    "iVp0f6/S30ctqMue6mtzMsVI61qXV5OowZJVb/yde5iU15+gIit4ulR/nNsOO5bx5M13SlfyLfZzBNnsQla4h/XCKM+kQouajboK"
    "UYFggmt6gs/oaVBvdLR6NHSnkkLFDTYhnnbYvhN9YEXw29ABt4aJu7SL16aZLvaUl8L8rd5qmlBdu/Vfm8CwkxJWZ6bdznnY9cB1"
    "Nv7eXuAewM7Gb17Jwz4fEbMTh2XQzhNwajZOBmF6+2A7j1MeWOP/qkfuzOTtPOIOeqcxcEfWtcA7jXE7VJWUmISPgtpRXdNOMcx9"
    "FUchPQnUHLfjtgHsFA7dxmneBKsjq3Y48Gcwp0BJQB4dZdyL2BGTFdfs4Ss5r8TtiILJxmnE7gRZFXjH2ahKCM/G6f7GpQxby4HZ"
    "VeJ3XuCwf6FbroTcmcvTjdOVwJ18Sf1YczT3oVcoB421M8ZfDXo8agbf2ThNWBrWyVlHzGgghMeuk4jZNcLwmHocxGv5SAyG8jwX"
    "R1kA6gWvwfLIMjVgnmx4MA8fAc2DV7N48CNc2LkwCnk1nIfKNoTzPKXpnM0JZI9SCkpba7bT7N4Lzo6VAD37A4Ktmus3L1bmhTjn"
    "chvRV6Ou9yphPVZQRwcjfxIYQhTM86bYHre+4CjNUD1PojInRgoHqQmm5wCmzkGdPefdJoAeOJ48yFmK1RpCekQXMtmTD9BzwDRW"
    "8fUAMM9jG6cjpLq2000NoKdhhSKoB85/mEju1ADSAyQZK043CNGDpxGYWRgJBLHmEhXQnqf3Ij9Ceybj9eAeybh3ssJR8GJ7Zroh"
    "inryPVW0XsLdyB5SEciL3LsO4yNHUS7dBOKjJhM4cqIe46PrSO1WScwqlI+Qwfh/NkcpAX2sgrZU8AN9YAyz3RiTxuC6RiEeoTrA"
    "j2o8EaKSs5EQP67InkCPg5EVjfE+BYleaMYD9bGXzT1Ejvh0e3EaHQrosy9ailf4IYGpIEWVtTnztWcXv+OAHzGSjb+x7lggheM0"
    "C7tgnCUgRWAxO2G2cdqmSkosdGcgP4O6hQOVbJzSGB+JO861FZ7VYn6UngKT7WhCv/exPynd9pH+jBJPDjuP9F4xUFdzJD0sKegq"
    "Qcmr9Pg+ur+W4pCa6SllDoljgvXzMAXFTpCuoVeXYNrhZAf+iPP0XsIDPavHDxSEN/98judhFxnfGLon+gHOvI33GUpVbLHnx9Ri"
    "4GWCWLouSkNalWnGsT6w/SAJNs4BWbKwHTI0muZiWEjVDupatH5ge4HemBhteztoIS8hjIAWUpy0N6hiI6iQUrnFF8NBhRJYZ1w8"
    "tVGyGDn2+JBwIdGWJmC7jREhQ8+aI4T0QoSBQlCeDXtvBaGQOjBreRtcEBGwvyU4Q+j91OayB0oE3S3FMJ1K3daDIxKqbSjgOqkj"
    "FYcAEZVaabG92gfBRsQQeRolAFHKtocfKis+ZodoN4Q93ghEtFd7PEQDA4BEZR7bFEykdCHn6PlRRJKOewJN1ABGpGqEwjHORwQS"
    "Fc+kXdhueGQw0Sh8eVvwohE6HAw4CnliJKQXdKQdBBWwI2U13EXY0c+Irwh7inga4o42Ts+DJrYUBjowUWiI0dgKRtoE5DnqxZnw"
    "IeAygikAAs5YPU3BR1IBMS2VQUiPW7aeB4PULXquHCwSUW8/CW2njheOpI29CqCRK7PrcEn7gyhCYdzxCftqkJLlTQLNihYjmFe+"
    "+VqwEj1NTJWEmzkdhFgqlqxEKz0ed4TlDwtkzeE2Y5b2B0kGUz0kZVwXtSzHOcU4YQyAdbehFMja+WA+4slABNPBIH8VWyomoKkC"
    "MQXEAdBHNbZx2roA8cOZhLvpVXcpG8OZ9ie8F26cSlBUiQftmoKaXpDl0/JIB8GbqFO6L7Ks3Vp0k/aJ+PtqAnGyfGxNAE5KZnWK"
    "K1MDc3qBL/EoZ6/kcRZ2QuVxr4I6xbhfxn05CthJVES0EY4Vry/zl0HB6Iwt5OEIyKeDMd2BUhiJbBrkErY4DADqhY3TwG6yECRy"
    "Ku3kIEoHIKEOBILmU3c1qhBRwmR0C/txUeoaxAeKOiivoPyYKPGrJSq9mCjfZVYjVFShIuqeSD01uChnuI2wUU/3+jEwnFnBTjI5"
    "IdQObZe5C5D6GRoCwRJwuMxZnnqUlKYXMBHQPVqmxNEAU1ovUO7+gG2cJv8MNJ+hRh24mtPoyCkwqur6AX7vM34KfsznjeeyHj8l"
    "JiYcnfblQnV7LoLq1SKAyiKfQsiT5VttBKL66dycUDiplr6hdVFUe/XPNTgqq+cePizPI2UA1kKqNk4AG5okizTd+DJhdbAqc9dl"
    "A6tmoijv2kd3OGSVyxgK6KonNk6Dsic1kZQNQFcVSzNzvlB9UMtXAbMCjpxEUNS5rbqbOKsX8RFMjD01ogGxVjwHmdNiz8JHjI7C"
    "qGD0kYqzkhbOSgPIVbkbD+yKOh0Kd/X4QhymITG8/sZpBF/x5ugrl3kKFaB06zMyBCtfQnO2a6fmxUQe6H2oRmE9LrXPpAqJpW5e"
    "a0BYj4FigpyCo9fu7uCw4gglXCqvjHqY5ljYIi0mIjBwaSO6QOFdafrmWQj6w8bp2wLQejHiBMzgiMywdS4yIDVmC7V9jMdHRVP4"
    "VxHxASSJ5tD/NsitZwUoaeNUT3kPM7IAxDWHufZgEpskvJdSUsHQEBciiDcQuCRLa0MTSaoZhyZx9WgZhZ1E5e5dMNd3bNnuPL5L"
    "dh30MHI5n6dbb8nW5axg1CSkO3DAObnmLAUqpasdLO2Ya/cK2IvYD4WJaJxXyG34F23R7MbfM5AvuctfYLrI6Aj61VdBMRvnIi4j"
    "EgQGDBQD3s6SmK7LvgMQMLCUyOJ9JR/j2l2FtxYdMOX4BMZnJVzQNt2QtomekWlGZMrmryJAi2gZGPkdw4TttfrrBQQN62CUOtDh"
    "Ek8oUVfhxODq48FEg+Q7BRN71hYvSBu42Jw4Cxw+fDIN75sjus8DMuIYzacF1HwCvAPNn1dZ0fi6C5CxZwtLbOt/3FIAHad2B2/Q"
    "4TTM6RAsMfK7hhrDUQve9SrwJ1IJaVGJgcEE+t08tbUDjpHNGNbsuHVEMTy+S0o/ucuYstvNmmtRZcZgIQessljuDL5MejGJq4iZ"
    "zEwoJzSjNBUhhQBggwMRZhUj/07izDwTZ8EK8uO5gALsjR9SXnaxabHFdF9xSC7KHrVIVrDMHUGb1Tl8Wmxot82dRaC9IAMTCm2C"
    "Svcyx1cPyeCI5AfylCFIBPHOsNQcwZpxRMHKyQAYmnB4tJFYQ20+1mLROq4fxY9GI0JGLPkhvM6ZjZNOMY6o4GGXpZqj03DC0OTL"
    "QEUo4ecsHuGau83QaaQ9gT4EjYSgS4CmgLk+twdTe1aJC9ou7ThlmAB1jBBqdHc3FEwNDUOeJDjOdExeO6J4BXUHjVFgOyv8UAOw"
    "2j7RBojwFGFr+QDEWkQGQ2Lbt6Ni1pK4Lyg2QhfTEnplXtAjF5Iqw8fVGyHXhLexcE9vY9fkPGWgjw+8NjcIuyajvdzAuduDXyuF"
    "xSgEBHUneSLSi6R0+KcddtD5PhDDhsqxbuLbhrEVg0JabAbRMB1kD5ztQlGgEW0TuNjkhhMRjpIB+8MqHTDbCxjKra43K7FsczVQ"
    "Nh0Ya+FZamBsKhrXLj0YxfaCDrHx4l0a4thk355GEMyGbsMCmM0kRHJuXGbyuflgVnZ+mx6ferq9UAay7eV5lrZrX596jEdBeyEJ"
    "2wtZOJ9H8zwa/ATVxmona/YAVXuBLfIQ+GdFN81eotKtHCRQ2yJ6BXk0xHNUuoHnwmy+G/KOotjh8G17eXKIAxWJttQuokU5t3Ft"
    "fjZIhgG6WaOSLbFgdp7DdnVBJXDWpxLx9gxVj+fmOKwHm4nmksBdWQN3E0X3oaDdWJ2vRrvJcqBBzkahjnFxMVlPhdEyD9NapBv0"
    "dChY6MJWg+yci7vzCQ8VJXoAbzN5WlW8wAFmYJG6fEEnEnOQb0/CQiz0wvlsIPLt6YjtTzauzeUGcFyLeTPzSZu+WmXmlA7zalXx"
    "qKTDvVz1GLK6+dqXq0SREV+usiJut/t0lQK7wUGIcLpsDiQy7u58dntQb/SI1SE4n90gn/PB3cyuFhFvZvNqXrGafHHgK1ZPdjeu"
    "tRdTKDUA7bav15/jglowkX84zCtWihUVKg6EuemxTT7Jl8MoagB0m1nEW2h0Pz+ZZwtaig16vyofXKGId3uSp0Evm6+qJMo4v1b/"
    "MgD4Jruy1qAG9NagsCEjURgUqXSeIz1lA0FvsgamVbBrDMC9PQZyKQmzLO2YE1qBeXsmjrJ4csBjVhb73snKZ8GLelNLDrOd68Kp"
    "iAZi3jS7Jskk++BRDe7NqmFGVe6pGvvm7XKIN65StC2LNb0YOEtiBEIyV2DgLDlhF/Rj4ChZLmYJwpEE3cxAtn0IOKkSkGZBQnMU"
    "BJxflE8wW4w0xsH5Bb3bWJ309QHiivTp9mi3PPTbV0DNB0LOgMQwSjbkoJgxT4OF8ncSFieGEkQ4GibF4TTDRHJhYpKPAHEwYJ2k"
    "TyYhn9VIgtuMidsn+0WVBRYmzTZWhdbCMNfHxvuzPEFVEb+oHlotLO4JTeqzZt3vVUTc83kiEAlhTw538nmeHVrm+G7SwbDfl/QG"
    "HFSp8/TcE48mGD3iEglS1FTIDqE3aYF+x1cTDMk6xKroJcfwKpZmWKOjyedegsXthVn8nPKRTSoFMkwzvxLZYtYRfhnWORNF0mmW"
    "hujTQ2YOFhFbCHkywVJMbNmhdfoZkC1QHJItlsQmtVa6HQycb9tHeS6rg8G8Ba63rdeyJh3FuiEE7smNa1047Qr4pjeEdBetezWD"
    "wKm2NMW6jYyIgUNqUedongNxHIIDqFQAYkpRYb99yDdgcqiaK0blAb0txRF7eiHhvTol1wN8ezGCAaEARDpNG1f2wt8q2mrh5KR/"
    "YkQMXGXL+0CCJ8Dou/Db9uBwZR2ItkqZ6LB5xNqyRng4s+Oi0gA8nMtoh3hYC08hL2gmXjTcUxtX2gupLcDqsXAvRvPyOCTyOIyC"
    "htPHkw54xRndJhpuKHa8LRjcMD0NwL+p+ouEcuNRGf/2jP2LDwEnCmR3HQIHTIaRAUeT37iGD+Fo3BupVBvXQM6RQjgfzgpfpX53"
    "K2X7xftZWXPsm6rBNlYxf1tUBr3ReIZ8d+tFzI6CbNhmdgWw26IIIlrN7DKuNlDk2zVQN1M0HeIdrsmfWc6jAe9wad8yvsTFBwLb"
    "yKHNg17P9UlXI9zACAKzGidwx57kOsjDrtSXUJxFzPJK0dNcqGTO8vkQQ2GoGOifSzzBiBd1jmpAbvuVfypNg+zQwFe65pONKxsf"
    "1L/TlZec+s1xbfuSlPwIc2JZh3mpa1LXsomzBs6m+irqbANe65osezmaYtlc/1kTOJuYE58tmOIVQLaDCPkEKl6kePNaGNsMyUjm"
    "3HsNBWJ7iucYvMST2S4PZ4Xt4jQ27ONd1vUN6Eb4TG6e8WEAbP8tT8h5Cmo86icDX/FS3eFDXrwWt6YHFkRk2dW/5/UYD5JZHhoW"
    "6KLXZnxXSi6EbWYWC4QcTlpUC2OrvqZqgmXz1m6hK80mIC+mbV/S5R11qdMI06Y6W4wjDDsS+oHTMwPjy9L2bHAbsjXpyCyvXj3C"
    "DaTFIkiLNFB7aNHVaNg2ZMNM8022nCeUNKIndSGfJ2UkYBuqV8VuXIvG29Xob4OhJhPoy4Rnh3wcTF8/GgJzKckTReV3mla/ErYI"
    "y4t1aNJYK/Nh3J4ol/Dj3H5CDojSIGpBbgfAyCAxm6L1lXgxbtrrZqIZHJTb7CzGBNoHbDicm3P6ijg3cYW0nEcwpwEgN6coM4ds"
    "ni9TZG0txu2FoMNAa9fTuJvwNiAsthf6ZgQ/hh4OZJjKGJiXuDXjkpfUn5cGADenozK2TXY7FLjtv+G9UIBvq2+sag9GI2SbsDIc"
    "BgrGFV7rOKxzVGzbxp/m5iLjqsQkYHhnPeBxMXOf54LaFjeuRR3y6Ax8XizsdgWbwNTld+2JsQ5YXyjtUrLbyCiDQ4kW2ZO820G/"
    "4AEwKLu3Bci2Dy2L/d0gk8+KoX6zH0MWFzMNY5t01Z8DC3H/fxvs2t4gZQfEi1rdjdV8DqPcu13r+mGKCdsSLXwiQNwOvM5/Vryr"
    "tXGlQJtyrUDbzTiZQFzwRFlG/U4+ei1E4UfbOLrHkGzf6UW8o7g2EOg5BU6G0aFcMDyeLGxcAQaIOou4gCU7OIGDlFlaE97aYJGD"
    "99qrZVGOqsljGrc2edDA2Wg/uIel4Kbum3xcItUmf84TjDXcuNJHh20KbIbi/ecO5bN4X/VdeL4MH4Gi18uA7VoOKFCuYDeXQwxD"
    "Z0DQ6AF5Vnq7aKNfoMfL8K090rPuBGDtZ9gtewp77fKEobnMsXNEf67Oo3/dPhPfrXfMUHaATtDNljE4El3i87hySB+P8cUAFIgF"
    "/CEE7UgLIkQ5JjApx8KiexjHfroLILVS7JRWcKQ+Jw2tNJ5DLyhddAuTOU9Tv453F142A3YEjFcyI2JEHF9uAOajBTuxWKDoBVE2"
    "Za7D5m5j0m4PW60Foe3DZaCmp+4k/Mz4GynIAdTyOY4ItMUYaD8CUkb2ItzHNPZGMDRjD/HiLL6TUDT/IrAeHHRzd6WdpNNCQ0iE"
    "3Sva1Mt1BwFofn9Mi3m9Ks5xrzrYd+jtM4oFKLSJKthB+fgZBQTST+L5s3gBuCWaDlAvq4ebmQAadFQKS663cYWESi3qzOf78CLP"
    "cG97G9fIrXYo50nqujmmfOAzUW6Yl9EyMNigVcx5j4rnUFizxziqOPgamjRk54QFvy2s2V6jtdIOuf7FGI8FIc7wolB0PBTsTNqK"
    "uO9PYPRBgsxknmcJz1BLRhx7jn4dcbRShupMnjV+NI0iGuohaLRWdP81m20TgvbfcqFZoYSnYbf0X3oCaR/v+hJnIoPAaOamXPoQ"
    "vU+p0emyJmzD0TQtVcPR3DA2yyt/exBpdpAKBdPNSp8+sCGiIsGeFPXzCPVsZL3RYEia54bgW8SkFQMz8Hk1dOoQBexis2EKzT9H"
    "mDSg8E5gYk2aRTc60DR5c6av973gNMNJvOA0K1o1cHAn1Qg1K1q2UGUwTM3qLiziU5ph1KzenRYQoIbZiQoAtaeBLYWx57G1IOGB"
    "5621fZgJIB4NofZSXAao7Uv7wcaFuNvkobU26uYNXloLkvkg6sSN3lnb+CLCR0QXghX9spTVTaPn1qwmeqBP9EI4n3Ha/M01u36I"
    "+P44HQWb9rxoIqONs95eA2m5ECfBUE+wySHJZz6DlBzA0XweBaL9JtC0Axh2ElNWu5xyBMOBx6VxltbA07A4vhGeZs78C+A0UYre"
    "YevEqQ+aNgMaXVz/BBvvb3yWhlmMwhl2Kq57hC1M3GIl7CqoOIeCTux/hQ2z6avf6h9hw0cR03Djs4bvr8Gm0K1ZB0ymjprP4CfY"
    "7Gr0BlPc7Ak2U89+gq1txjsQlIZp8pKM177BJsv4YWn70kwtpQeW9gTugx+WFg+NS9sbJrxNk2OBPgnRXDifg0UXVAHTTK2G2LQX"
    "FLWbB9ni1Pskm7vBBex1XAVPe46/DOd+0JNsOe8Ecl9T0MizBm+yCULFxByIwuZJqPal0YtsVm3iJZrLqKUdBFqjvNCxep0Nx9/k"
    "ebag24kpg2rQ6Hm2nC/FLMVKTR9now7qHmczjVV8PQijFhCVBKnoxSTxrgaqyRrDv80WVI6p9DibeNtVVxgAU6ODKtJlC+of+Dob"
    "Z+0c01bUv86meTq9z2adCi9QDdg2KgmJvcN1L7Op1vG1NcHTBzzNFiblso0eZtPzCGzhMeBlNlMJ1eOND7OwHdfg0g4oqUypNl3m"
    "UsKmOYUtmVHxQBtPRb6ZIKEERd06bJppOpFiNBjpfbaiPJ+grDqJE3bT8IU2S9wXWvE80OauXOmJNk2Ebi9Oq8O+0LZxNhAvXwUi"
    "mxfGnzNfi1aFO/5EmxxLQO/JaCk4zVLMA5jwDnCHZONDizhFhTuDRztQ3ynmZzHvsyUyd6PMMsORWdZi0ZQagyxMU/o9DUiDQxgL"
    "CAGPSKDyjsYy7c+7aYAvsoXIKvVpxVBy9D4x0CJDpdchIcRsBbPNAM1BmwVyQPYRzAYvx/fUE2zFGcCUZjERWUZJcqRyiOFXH9oq"
    "YouBMUYLgZkE4Qthgk0DUweNp82JMF/JN86CaENLFZs1z6+IzjAdqGyRbxt1Vt7a5zbORmEvHurRNWSOvUH1hOppl/IAziwNe+hn"
    "157GTGGdvI0hBM72qDeeNj7shkonbAY9s5vUFC3aibf7Aps5NkuBOBPFnabjlOZS4hsLooBBO8jZXAB2b1T38FqWVyqtvlfXSGel"
    "p81gjPqh9KGfXSs1Y7+7Nuqza55Gn4ezkwZJGG8PauZRafC0hnhQaTO0Md4IbGaak40Mfn3N4aeN317Teo5zCL14MyWnQPS9qkrW"
    "I85UDeBnkvJHQZxVHk7nFTZxQrf7DNuIvHl7T7GN1mmD59iCxGrZ/x5bUP8emzYW7iIa7WAurTM5Z3yPDQw7PEixwaVNK/8mLAnq"
    "X3zjQkCy0LyK3eAJtqA3i6tkteF5fs0yFctQtG7JaeU+v9brJ8Bf6t9e6wQd3uDxNWsb619fIwdeUSY0e32NrG/WIzdP06fXyPZ2"
    "3Mw1CDVZTFRh3Lj+ax5h2/isE86Td0Y8xGbN5zZD1fCpPSQhFHo86gZt+Zam8EihKtrrh/wQSt35IAqavMCWBvIFNtsXW/kAWw9v"
    "LsiXai1NBUwN/UlpYeGHeH4t7HGSS+S2GOLtNSyeFoc4+OE17M5xEA96di0UZFLuptGba8Z11gSkpiSVeHPNLEgNUu3paB5ONuxV"
    "iNpD/YNrG1/A5ImAM3MHNtyDa+IKxry3thCvjPTOGt5/doNU3+lw01LDR9Z4SPd7jEeDX1YLinOuelaNJ3ax6gfV8kRfmjiQtMeV"
    "wzf249HU7wPeVPM6j5u8qVao2GKSPGoAaE/x9kLcHH0G5l/KWT/vmDs08Z6avjwrIM4eNzdtjd5R0wSxRMJXk8VoELODueF55LUB"
    "2dqBD8Je0frNdh9N83ZQslg8T5s1QZPBHMjhaPv4K5tykWTqAtyiEZsiiu+kWS7ORg+l7cdnJcSbp7KiuS503kor/l7xWprVv3Wz"
    "Wwci+4+v96F2lsLSgz4a1z2UFngfSns8iNq8G4z8Upo5PkX42H98+ARHO4jUqgH4Mbcsw9sNC2bvRY09GSZB4ZroLr+LNo/WZRtN"
    "S3wRDTW1Fns2xhc68BYLtwRs/14QWUeh2UtoumHPG2haIWyKEtsHinqYsD7H18/i5hgxm9GJGxU4gfZ9zajosBl89RSdJUZpxwPU"
    "4TUAMdDfQd2rePUsj0ycSyU27CCc0qAXp4Lt0QtoaMsEdwclFmRC1+5wGIIyBciXiLZTBx/ljEGrCLq36bWzgF4jChDQYcl+/2Nn"
    "bRwbOUcyWJdO4MeKxeYi4l7Biu3rshSzdcASzBGNRLQWYlFIJ5W3G+YiQT7dFaiXu7ri4a5Akmx/48P5MLJXdEVrAeobWkmySqRg"
    "xJCjewwg9t1buTv/2hnK3B7Yt8C381myPMU0VhgKeFvLofiG3LGH7pVHzVJ6zYzQX3jfaL9mhovfppcZc3rQzGEh8jX4IEkQKEg3"
    "GAhioP2M+HzcDoW1DIvEE7JK6GkzWK2wHX8H4GGghMfoNEAnkMSJTbAo5ximoCcQzAZJO2C9HDQapMaNs4j2WKF4BkOKtxcb9pzo"
    "TK6bsCkj6h0OgnUM8FqSLNzv1vtlaMEKoUEnGxQM1BJ6Od58dUjzAZKK22BWpnlqiRt19LFcweK5G2+X0T2xXlpltXCpqRmvL74G"
    "kQeIldfxktrWu3tvlsXizTKM0uuhqh90SZuA5aWPmp/2gpUYcY62Q+RbeZ1sRFZai/8SDWNMRHBHnx+zHKNi0DMT0g9LD2vhe2vN"
    "QF+lAX83Xx0rz5eYvfZtxBHJAumOUxc807Szci32yJW5k4+Nlb0iLdbQt3GHXxbjnUJzoDwJHJeIqu2DgTobMAxCJ15Jr7fF9KIY"
    "rq8+ohUIL8sMK8alVL4oVvJGeJFdwheMzc7SSAuNu47jvijcHNO1ou6NSC1ENyUedNd+bPaUWJrjKtHlWyRuiDrx9h8SI0+hus1T"
    "/kImuqGnxIbCc/20nScJkl6OyNckTibw2bON0zDZLjmcI7wlaPaOWJyQKoXviIWdeMBDYmjX98JM3+mODOLCJ6VSvGhMceSEc0Dv"
    "qZ6DEjXqUbAmL4l1S1fOhafEaKoYvOJ7SGwpHvSSGHqrS/Fdt+0lMRPekXJzB4phCqi1xGwFjSNOmAXeVXpLHV5rv679bWO1SnEN"
    "mL2mjxoPPR8WqNfDYlQrkBbpGkez2OqQv/L7YcGg98OW4voHxELyjNhYjJoXxHQcRaFGo1fERLBIEa/R8P0wE6nqtIDYrCQvYbM2"
    "/33zy821zYubX22u3Xi3jNHa/DP8egn+99Xmuvrdvpfb/Mvm9c1r9DuUGg2ztfnBjdc3r994c3N988sbvy3jtzb/duONG0duHNn8"
    "AkpcrUNxbX4EM7kMI8ExfQl/mVHXoblokp/deP3GG5ufQydrTVBdvq42r7LNr+ELaILB58s3jjZGeG3+FWpehnVYu/F2fUMDoF6b"
    "H904Bo0cuXGURvQFtHKxwagGQr82P4Q5XhVty2YYzh57gnX7evOrG+/ceIvBAmp6kXvVEBC2+W833mHQ7G9u/IHaZ5sXb7xDA/+S"
    "Gvtycx2/h/9chw6+gv9+tnnd6U/RZz1mbPP/EWO/vnkFWoWqN35/4zdQWYz9xruwrbBWXvyYqop9fg1VjuCSVOLIZGnY08ubn8MS"
    "AW3DpqzB/2BLfLAyL0ldrsWZbX4AhdUayQruwuGX1yvRZ7joNOFLpVo+KNrmX2H0X0CJ607LBUwa0DLO4QLNXJep4VmwUmuMaB9P"
    "+TUgqqOy7vrmeiOw2uYfca1hW4hKvi4uiuIBNbg1t4WLalkkMxiEXnNqw15XcqGBILbND6H6NWSpMIpqHJsp5oeywe9Ea8g5qwBt"
    "MGikxrUypm3z7zDqL/BoDw1s2/wfm5dw85BL2IdZn9MqbJup2BDbtrkK5PEVNglEA0cKDy/DU4knDFrSa14gFc+RKYLezLGoAr5R"
    "K0AlN47rY1cPgiNB+SVOD7gW7B0ynmOKuiuRcJt/gxpvCsGADESIaUZs/RrN9YiZ52BonJTWuh5ti8uzLzcDyJHMXt/8XAxFzGut"
    "NK9auJwksjeQ+6LAu0DHh7azAXoOeAZtQLOaRSQdsKgLTfoVhf9QLFH/6wCMneyb9vFrWsULMA2t+dRg7Yat6RA0CiuSmIK3IX+y"
    "ZEMNBs+uW+Ss1xsB8hSjEbLwM3FGta6zPgieB2v7BWovQF1fGX5VgdLzSsSdrHyivaA9p/Y6DPK3HvqoQfEVRB/oRMj7KuWRF9rn"
    "b0NLpBvvNIf6+dWD6x7xXI/+A958kfSWa7SR63DCL5M+ft07PcVEvMhAVLZJy5L66NrgBqzdLVe+6GysHzIo9BZQ8N/B0cOYgeu8"
    "TjLjK6Ma+OCDbn/XC9rP2ihQwoYq2wSDQ+KI+MYYwxqlrtyqR5eqJNcCTykpSYVh4Pao7m68MQIYEZbqMlGpYFdwHnHr5MahGP0d"
    "KjhVfVQ2cSfBitboBHmuKa1m2lp6YWocIxPiS+IzR5Cnr1WcsvU7A2Mk4laD0JT4NU0BRDv89yoM/g9o8VSOjA6vaECc40vw+0Va"
    "8ytSwpCe8bXeBkMvVQBISwUmvedzYMFfkgG7Lpf3Cyk07lVAJKg+10mdAw4qYCug66OUxcXV+Dk0i2AVr0nC/49/EBv7mtbkopJO"
    "ymYFReo/voTjfYz2CfQCYYaghXuZSpJWfAwY3hs3fm8dmQkmNrF80OCrPxSJmCxwGNPlewlhaZsksOCksovFX6uwUWjticqF2kO/"
    "XrcW/0tY86u4StMoTr8Sp+BduStHhGKNC38Et8g6IV8J1wyR8VVxfrDLa2TJGLVIGDBw3LaNyvTS1fuiO9x+2UUjeKapp4wRoX67"
    "Erh6QL5+PcBNa7uGBm5u/ptLwrjdrxNlf4EOMTFeQ82iiWFgnIM6cA/XtoCdZd3Dpr7LRmiU6YfUanl2XW1PqVYF4Cf6qtiNt8iI"
    "RjeGdhJ6IKB4jLDccXU6LAXZ1irqUKHYn/IeSno/JkT6ERroJfrh4khQ0YZtwzn4o+2+3Lw+Ioq0eX9/p88XoD+5e9vDmNYpwwWC"
    "EeqqUrelFEWWD2KjEQC1hhhF2wMAqQNEV1N8apkFDTBBvMhVaGUN3VtOO2hVF5TjejQr7btYxWLtUWCtQ7Iuq6FtglxHEI/bwrcO"
    "398AaCt5tb7WyuGaoK41x53oAF19FSphr5sfkp1rFTdG811EwcKqWU4QcXjw2gKWC/QPUsjpokHHrk+IY3pJrq6+MPkaKr5O6ue7"
    "9nVQI3wsrMU1qdMfFZqNauu3ZZysO2I/Xla6Eb+k2xjn4BaBs9J1+bVz1eNB0GKvZOSTEUbs/bdVUFqkRJ/s1BdJ1ahasCvXiNd8"
    "KWmtQodbGwCz3fyftr9aMDLbrXy1AeYWdkXcRoGJhJ6N0v3fAAxu6coQVIdryFeR43xh7neV56kSmEt7dEn5Jj9DpUBNRG3Ybcbn"
    "kjOFSFywTVK46di7TnPQtpE9H0F3KU3pKpMKEslqyXI/J3JeQ4UGNvEdhzXUgXrFZYsSjo5vXnk3KwC+m38j+/YaDta31n6kr/Z9"
    "Xy5v9/qQuF/pILk4QI4ORgKX/VrmosIhnwHIYDWgCtuiBiNs/F54k1zRcxOwcMXtQBPgsH19V+tHq0ARg076FakVgmZJr3zLzL8C"
    "UCwvl6Rfhjww131X8UNBjEFlOyLvNK8LQ9ZpkKlbAbyN10EWw4CPxcVC4QqfSbdhue1mcGRghhconOSIJRQHAJMp/uNL74JV4JNJ"
    "EMpraq3MluJkfKDlzX+TCjgImsvEIy778MtEy+WblhKO2Sm37igyPkCzHc5TEynQAOE8sCVpX1nE60U9b/47qSmoWF1vDn4W9ird"
    "NhryvFhcCu/NpguKFlEnpUiTJgDpwnGwbSv89gp5pstkPBp8unxzS1a9a91dtBXqP8gglpHA1I26o//4bk+Lty8fKYMTSv22Ac4a"
    "TCFQHNBjaV8Q6zubcjPVHVko7M1PbEvVomSXTAtxzPbVEVBUIzQ2KYdfyDAjU90HyHZupq7XQLIL4xCxR0L2DwZnE5WLsBThB7rx"
    "jhegLdQp7cG/ZHMUF61Nw7lmL6iN2AYB+hcfZlt/r1HbpeNfBG/TkD4nW067vjavDUBxV1Ri5rSvY7yfiNepBXdv/gXDAunOgxiK"
    "iXa4fveh3nQz/JW4w3+d7D91ayPuSZADQL+CKjbXgAPLKA2ctXXjdOPdG79X7sPiIW4ADG8wjDJe/MaxocDiJNcuCENKWJqXaSrO"
    "Bf4g5LhXSnxuxXquK1dByVAdFVOujilqb8Ko+Lps4TKKnKkGmePFD22iOXwO0pz00xPkO3PDBGtg58jlhGYkFNMrYk2Mv+TiXQGg"
    "Y6AcGZdfOc7q6ybQQUhU+gAE/Dcori8bMEZT3CmCVJXOi9uCUwd+8SWtw5tkiV8rBkWJcFwj3S+KSzDSM37PJP8SrpCLjKyOz8iu"
    "Wyc1/qIPxy4t10vyqlRHHd8jkHZQgEWk3WVzT3uBWPmakHtKnZIuGFim6kvkKTqC0muzTmdTHB5X5Asgt5Ko+oQpQqLdeBu0ruLW"
    "rTsKnrq5w1DBt5wLU1FCWtSa21um/D0Gnv8/eY/uKExfilXHwUWsS4qVyyp+X3jy5GpfFEqtu1x0+U6t0TagRCpGd+KForlx87vk"
    "7hHYP6kfX8vYh8/FPRip+aB/f0Vbf53CA3/PVMgH3cFfxRv2S+SxJi/n57a74GuXdaOiK4JG6J6JyqCpTbfwx8i5eeN3JDa/kPfw"
    "Xylfi1hX8sWJG9TvQL4AMMTg2DGiNWGAlaKAtUsczp2evj7nm9eY8AZdk1cAiHSwjuMaCtV1HZlJ6wHf3YkUA5vvqyGYOKNLxHHe"
    "JugHidRLxv9l9vZdPBUY6n2tjid/+2kI6GJRi37JrpCzobV2DdneNcE7HfaAyjgjxvEVmStrQkUSTLmoXVg3PSWfy3rBm+b3StyF"
    "vAbeOHNjfZjghaLHQtyZryFvcOJmSjOVbRpGcNeyIGz+QZiAclji2qUQVIpc/ZLcWDyKhP057tmddfvndeHw9ft/73b+hG9DxjmC"
    "rTYJg2d01+9kNgbfrZoTRIzZGWArL5N8I6Zlhya4QBHc1GapG4S/wr5OO2L5J7+biRwaLBVt9iVyYInLCrp/0yFl17z3UJvXpunA"
    "eZa5sMhYRi7xnjuYCmJo/y+Ys6N4ce9s2gjEdaKcKbRJEapf4JCYvFc9avA26zJAY508gBIJKszyK+ay9SiFEUtBpgV1RXYJr6vm"
    "uu3yrM00UXazejNNwGTFlS+5u0pmii/fBGyUVaV52gmYyxVcI2M0Xbawb03yTZCHgBRl5aZR4QZfyVBSjM/GZreXhGLgTQ4z6Fuy"
    "5NAhL68ZhQo/VIYKgfYWAeZA5HIfUPpdQC/IhDz8VOiCtjJlYJBQDhqkr9j8q2lSRMC+Lp3aa3V5LAQZCg0Er/akaNlmSgsgO7yc"
    "PS4EnFHFFaBKOP/hpDNxiV6c+9dk8wA5Nct4YQem0YF15XE5AUZ5sY6qKzCTCcMKrNHo4MqMGIXbCjf8/zZmxyiEJQqPsR2/YVTN"
    "dYXNvSK2WG3u2uB8GeRvrWj4286gMTAwUxLVJfL56uhCKMh2CTG5h4nYJbzmmHADHhw53BSm4qTekDEZgl2s12TgcOO2ajJx2Ogm"
    "C5CFYXADknJUoOG8kPYGiTrsgZTjaj3A/bq2vEPzt4qZPLKklMljJgpYGqzMBeUkHk9uXEn4kn6X3H1hYPGbC73R8nY8ph4ot5N1"
    "HNy4lixunOR1aToeC7udMAl7+mn4mtwcL21cW+zyKFyRCYgGpOV4ikcb1w5hzi3qga3Ei41zcMi64T8/6PJCzQFJN2TNjWsrvKLH"
    "gfk1/vnXnAVRJ2DztFlWM42yZ8gRyMpZ0At6XfhP55sL0TcXDjXJi/EYh3VewexYQZf3C9MwOTCeCVa+uZAVVqfwgHIc5RsndZFC"
    "qgS1+bV5LfZjEtCVIPvmAib9nA3++UGQfHOh+82FykwWVAPobrHHS+VLuXw6Hd7BYfiyV/w0Cla6sBOqbs2p/WYNU5ZbxDkoTcVL"
    "akbBCgwvgg9dHOfA5BQbx/giEHOjWv7V9tYdmIzixQN7WTuM0jDqUNq0zMrJ5kTUH3R+clIY7M2TvFeVguJgkIQL5fwTz2Fi6KFT"
    "T8x0EnwIQ5yEYCVIYBvpCFSlnKAKDbNNPBd0Q7ZIxN81CeztzXVotphRwiLPqpQSaMesALdLeTdTpby5F/751yBKobEgWVRzq0wg"
    "8QI+VYPFFzFB4QqczKa5IoTQKNYblBfCGRvbuNLZuNbduNYgG8RzfKmdZ3B0F8MV3iD/w0tw7OpLF3M+HIz7wBKr6ojTYv1W9f2A"
    "7A6yl8XgUBBtnByY0qFRcfv5ZCqOhBR2lfitfT+ZyguqxLMfNUrY8AyWB+7Zw0R74UJYm6HhKZ4Gffb03tq0DJrz7WTIzMwp8KZh"
    "EOtNp6HLByZdII4N1KbOnj6f3vQKqjStoVFBmqRTKHbUIHPCT7O4F2ThYqGONzOCXiOUwLNhRQoEKQusMv6cBwf4Eq5hsHGyF9Sl"
    "ODhI4j7RMnGUnAYveST1hC0vGucukLOraqcsUt11LYhN2mJfbgKryaEyEhyEwxQDfQWLbDYXAwN6AK0LBGSiRJadf+BJ96c7k3Qg"
    "M6MKUKTxaRYrupPfL8AhnRXKYMBQ04t4my/embwCB2UqTBZrVWoxCyKWxhEIweLIaDBhUpsRYGbjJNHCPz9Qa35Pw/9fCrq4Ee1A"
    "DTb45gPYG1D+cUYthlRm0VbS44ss3DgZRuwgnXpFcGOcdeLFPMqjCRYkHWoisgkTTxE23QF+KkmjQKz3CIT/cVDpKI07ziH06Xgt"
    "9s+/hr0O6ARhwv75AV9RE+3xlTCaBllyJQKtsh3KWqDIRbABs/R2Jq3yxjU6E9uB3Pu387kwCnu2DjwIaC8rMJt/Vb+DbLfugdPT"
    "VMS6DQWlf5JD90lXLKiamFj++VAztGaoeactIk67jRHx8UJwIY+Rh0NuMRiA82FHOTtcnPu+xTT85gNYsUOV8HahH0KJDo+agdlf"
    "wuzeaXioWh0dDFovtNFiz+RdIG1U2WbDbpiMiE0vNfskT4DhhtsDnjsqCAvJCIZjZngLqBGNUOViC61aA1DkLvtrChpXx0n7E2wZ"
    "4keIPxcAoWAdoyjUg8EFheNKU41RAODOIbGL2adum1jvBnx0W9juwe0PwHLPiIqLcX8F9PgydPsZ6wcfWlv+rt03dxOi/ZTRsXRw"
    "NwMzDWaTgJBOpoUTRkqocC4hZ2GWJ80B2CDjoNpKyDoc2Ng/P8jCpAy8JoPMj7d+cWU+R7+gH2MNreObXFXQ6n3ZYhh1w0VtM5Xl"
    "9EuSBQ/ET6uCrI/PE4cDUNIvabcIm4dT0oOZhw2A0RvvA0/qYg59I/sqMNDCD04eXJieErqVSOe9wRLPYF87+R2BNWuvzSyoEkDN"
    "maAqoJ0+atT/RPWCLXHhNujB8SKDSSg1A9HKz0iPDosTFDADHiCmZZmFdUFbfOPaNx9Ib44fmUxeGbmIQwKRv1nrLkqLv8ebgo7l"
    "+FQ13LpGIGPqzFWvaoDFijiUxyAcDk7sOJ6agIhfktNxBVUNavhJ0F1hcxbhdHQVR6iACku3Xoq0kjqO4Iaw4MfyeegNSA/oUt43"
    "mHucYeC/oqHFjWss27jWKzbVDO174JsLcyDTSbgMAPnqiXeNE9QP7tXXZaRpJDVg3r18CTaWd8ztlIviPSjuYcxlQhG+KwvUYnaf"
    "dO50jGRrANItV0UNUJOIF5B7sNRPAzxuoaPAcru7eFvZunMvVQ+znRX0lqLyBva/IJNwO1haxQBBJh9ibaGxSKdIJxwdM6v5qrYg"
    "uNtoGRkrfHQNELHSO55SeWO9VDVmoV6fCEHtLUJeDQ14YqkC5Yeuf3AYFAUsChaKpm4X2kpOm8UaSKs02FV/tQjWfT0w8PCJJZi8"
    "F7oqru18UNVv1vqZfKzZAakSKfpQquYHDVO1y7r41IN8NiGVaAAk1ZRjz6DUtk9AFfh045i8RjkJW5vcfbwptJkGQZZxUlnFKHpg"
    "RG78Ca91YC4lUg+TBvjRp3hSxoeKjobCiO5FHbIHh0ITbANMqLitEAoD1ObmcI4G+FQaNYhTS+lHfwQ944dnICojPB8jdc2H7dyb"
    "r+RJPgjN+VSMrJCDxQxrP3V3ng7mvRh0TjDT4X/kSEB9SDzXKcyY2wLFfA40XjgfoESiQ46EsPDu9OHbBFdaBTngq6D4KGjug1fu"
    "5aD1L95TkMoD9NCtkKFAOtpPvnEyINc36DlTdBCRSQtJAJYyJ6OMkykYRhNGjRLBQCmxGUmHZDIoKSVtB+VZnjdKj5TiaEzcY4jH"
    "7/AS3lFA4kyyGHSApbAO2aU8wxsDrSyEOqwAZr6E7x6jOSPkDzpr3Pl06KY4uZdwhROMT+L7XwnMPYRVOBRGbdzKkOwh2legBtx3"
    "xTPYYp6YjZvtxouiDgOmgY8Sv0yaBpQSTtjkO4AEfAY4IodNVO4j9NSoO7S5IOjCXmfkukBvbwjMOQa6v9ZdxJcqwYC/0p1Hv9Fi"
    "0E+Ve/L2ovsek32Sot4mNxdoBQtwioS9qIhs40qHJ98p1N5eGN9KQHdkPSF9YFULBgeu7EqXW2IpQsIJu/Bv0hV3CixIRJhFchcg"
    "doXwnK6+LLTMMBiJ/rsXaFvHuQYOk7uGnBNePMWYkL92goUAiPdQVwv1JS6+XJFl5x3PBmwK+sOSuw2G8/JXcnOF2+WztTA34WbE"
    "uAwTansn4G0zRhjirCao5tgKknsbmCpea+ip6budGtyaHHeWWerpdxKsNq/uXJQHka0EfdiqwoJMU/2xqvWASd5BnJnfAdJitW6M"
    "Owsam/nmg0JzB+mh4Qw+MmA4GydB3UICx2OAFkIadOnKAnUj21iogoOJgA/bjVQB/Cp4ILyor40/RW0ZCNUlpyceyCkf2AsMyjZv"
    "jvE6FGT4ujKqj0Mhu9TdLknJvJtLf9n2YFxlXx8s/krAesJ1RBdG3aGQWiDR2UKQBaBl5KBE5ROoHSUBPpUbYVBFAxjWASDOdk6t"
    "aGezH3n1zRpoYMK+7KE7dZuQq41j8aKULB2y81tsL8oVEYPkm8cgVJW54RWsoQyjglPhzNR+RngxC+cGYKZU2JTxiN0ejJS4ZCdU"
    "A0WqC7IQtLsIZzMJ1DWTuf6tAUN9s6Zb+raxT6XwgRbbxcIuvhqM2twiTIxADWjUydsXb/SZCYVzsEsY5lD3ZrDeUz9QSUZJJC7a"
    "oBqepIMoizUGQ5FkV2ERjtAMfKQ7duojzAgjfwswo1urV299/M6t1XNlmNGt1fdurV6/tbp26+Pf3Vo9XwYb3Vr94NbHr+u6w+KN"
    "oOKtj4/fWj1aRh3hqFa/vrV6irr+BHqpwx/dWl2/9fHRW6t/wQo44ndvrR4ZiES6tXqRZv4hE2vAcKbY73XxxfEm+KRbq2/dWj0L"
    "42O4WtjccVYYDqN/rtJKNX9A2N8wjPgYNDdJa4J/VTQ+AN9UNWpoFceOuz1o1AMBUP4+HIqCz7+5tXoGp7X6KX110tdtI8DUrdW3"
    "qSmgmGOsWd9naJfWilskSgLxnYdfmiCt3A1aPYqTwfqrYhwwoiPU7TsV83MBWXZra9QOfP6NGveHVRvuQrbsRs6odj6i+Z8rt1DA"
    "GBXotxbYdWv1fTzGtIRAP/+AFaiEdFFzX6t9WBfbY1cqMFBaPUGOl2m0MKc3YFl9KK+agjWckro/p6pA9c9paCfpm1ONIGD2Alym"
    "6V2m9f5oIAjMuxxNmqjdLX8bjZBhtBTHxAlYo0FdgZb8ADFvCQeppHbkY3EWnHIuaIx+FScTlv1PZfgY0TAU+NvQEDKquSqWxbCE"
    "dZrmB8VTr3m+J45NN9QQXqZ2YZXWYJX6OO8/0T7smaaqIu6sTDR18DOaNAz8z9TTGk37wxokGvGv9xQlYh2xOhcHoNJU2/+gCV4U"
    "HFScqyv6IA2GqJVZtKeZQYi1yjnA52NKQTjXAMEmj5DYP9oMIW+v0FQ/b4Bpo97OC+qrr1XEttEMjohBV9WUBZ2fa34agHOze7xI"
    "cz07EOzWvI5NwKaOn5Rr4G92ZeeADMC/YWms9+Gt1WtaRZA04uE9FcA4+J3KSn4C+sZxbNIcQS9SzgiInaz69Hphc6QVHVdaH/D4"
    "dWaLm/fUsTs6EFLnFY/Mx2WK8Lqqmk0nMuJYakF4pgWUeteJ+L72NOJF5dkrWNTOKiB6XkntreuH7qkdvCwol2riVyAD3quD8nnV"
    "R79ONArKz6O7TXhEf2OsX51+N+HXKerF3iB9yYcELHczFCAQlAyxrIw491UxCdMkIyXiGDEUc/JshKC3wJ3BCdqDPaZXnBQV4nCo"
    "+U/LiWhdQHI/tJYcbiJN4PeVAf1n/OPj1TuCKCTHwe/Uuh5VVLJmuPIZovrPqdQHYt3fEwP/lOp8sp1p1WITC+ezTLf3KkpRrKDk"
    "QnK8Yt1oibWy856kHMKsAAWIQ/yBpjTnMAg3xJ9soXqMKYb8rt8Ads4HtSE3Fd02yCj+QbXXhCnjO4KnaDB/EX19ovtyKd97VO8R"
    "fCRx998oufEBG9qOEfvmeEFgD/5vJlRYZ12QQ7xLutE54XMT2yrk63XtIDGdCYfhKWelzfDOCx8abKXemz9RVX3ytvP+cSdkLwdJ"
    "GM0Hka4yNB5T+RXPk+F8Suj3lTpN5YC8zdTjNgtmZEPoprY+pF2kD69Z9U/U6X3foxg2A3UWeymd9JoeRoR8etnDOZII70vnnKJe"
    "l6sU6fU9m8uvFl24LmZUeQplHaFBCnfzu5UoUqvSMWOTyWPRDFaqJJW0bqnbM8K8rLUPB4NN7fFU9iE4QtHfOiIOdYge3yY+ckX9"
    "/N72oKqNVHHm9ev56EgxQvr1z3L8Sumpx7rWija7vQEY2MEisikutoqtGWWoqBp7sbI0oJNqlWUbhZr14FlqoZqZ6AUeCk5bbNEu"
    "2YATqk5HhtreDpG8LSzutgcwAKprtycclGcU93WYvYPftYtWgngL7UmV3DkedxHWa1g5TdXy6eh4f7GM4h86l4aNSD8DrueEWHjg"
    "Jn9mykW9binSH1Y7mJtgg6ua/JRo/KJjf1Z4qfyg4Vur/wPa9kOGaVmOKovq9SroMO3eqrpn+FrxC8H+j1ShiQtyeyCouCznz5A/"
    "7JR1y1SBMPZ6voWZLIYtdNT1Bqjj8sWounBR61OJQlY3KlKNkbflRhA5DQ+AKBPZCt1oVRnPH+n7zQ/vCG7ZGNdSfLhOfiFHjwqz"
    "UCgE55UVr1gGfPij/k5w8OOitBB4Rz0MpgbsXLgSkPy+FvPsrrty3cqbhhrsM037Xf8uNUZB0/JdFe5xQQHIByfFwjZFRdsz8LUw"
    "ABxtxkBUWGXl1ACm7QFUG0lNsNOei40mCOrivCu8iRVwarJnj+uhCwI4XwurLlxF0Rk7atxT60T2f9I67/CwaxrD+44pUY62GQ6A"
    "rZs03EVb/6WWm+Gx1cWI0SrO2Qe1Epxdvsm7KnSXWqB2uZZyL1l9eoHbyuZY04KpOFQXyG2CP7DWR34wdyFCpHTd4od3D4gzuUrk"
    "/3ZjyHez5rSpdb4GCe7XvJrAwYeJnZF9rIs6Psx4IVSnuMhO5E09lrxI8Z+q2/XfWa6DEumPhjIvqI1FMVTUzU0oxftCQN9avaYd"
    "Yuc9BuIoEPXyMCq8FL7ReMZQRrTbV1cNcO2FRfJfoFe0WNWjBX4X/JfaWi1i4C3y98SVl736nuNciY5XiqdwoL/vac0+1gXcvPfC"
    "zwugt+24AcOtBderI3BeaztntC0jZKBwx/zFMWegaS8Sv+Iyxl09F6JPx1n4kD+p4JyG55s7LGOkugB+bxmN5feytSKsn3jDSa1+"
    "Yo0BAH9fDVZgXe/TsFx/rgf3Xw5E+Z+0oucKwap3MxcAaYRr2DSOBrWZD8ScDKt4V6y4UHzPqHjcVSeOpiHL0bEX8n5G0pv2BNWl"
    "FxAjLWcYsMc9VJ4BOlyXhc1KDmBxLgqRFIMSDxSiQUws8UBpOGpqAmG3K2+35ax4T8e8HhX2kHFg/ImG5TgL7LwF9YZYIZUBke07"
    "5AX5yDpnVTkNCrJg3bpS+rPhOncl1wGF6RwjmsTd+FDdeV4X5GxiZS8rs0bIrMvaYBD8f92v7xjX3vZyJaieP6DxrAl3/ao6fteJ"
    "pRo7xPVkn7P0nPfU/IR1/mdP7LNwJPzFl2qBpincI+ct5navpF2g4X9tlpJ41Bn7NmlVBPqzmjAi3NQpJhQHJ3Zn3aiXpMg5h2bC"
    "H2T+hpKdfyseyIJzxNLj3rPc3d579SqFXJYuur3vmZQP///2ebfvjqabUIxF8T2LybzDfH5Hucw0TjXFdROAo3m+s/agTv1d6gD6"
    "ftasoHEwnfEvqXACXyxf794rj2WDhJlUNyHn1N6v6yjl87RQ64LvMqWirxH9ka9J+RAvKwfcun8jLqvDcJ0pt8hFJRD+gRtgYs/P"
    "iW05VUuqn6omfkMd/UUDj1bp8ymtmstNF1fMwmX2Zz04a9e0tPw2029o9fYySfYripV8redibkHMqqzRMT3jqLdXjfBVnoHr6i5X"
    "xDVJcj6uHVpX9BHT/ENcL318zJwyVcT09A8ZDVxeydua+UMP9rJzp6/CpNWUDVQER/q+8G+UvfNySj6t/7uRLoQGqS1jaTOf1fty"
    "jJXVskF+Ji9Dt9R0Y0HWKXgymPOqkm+nbCZ6vXJV72SWksHeyHfscb3OBnioar1mR7TXrBTXUyChO5nl5NbqCTDQdbShI9KkqHqf"
    "uKo+Kp8U+IBcqT/WFfZdULhCT12dHx9BJ9hmupR7Vj/QS+VPx1I19DuZmsWe9ORM8XZRZGpxDsI5Ogj/UFSz6gd1aUlQncSl4Luq"
    "2zXbBf/dTPRSv4zimGn8uGBLRy0NCQ/bSea5VTSTn2ZOoCCNw7sbmvCuW26A2582Zti7Dn0ltL07C39o3B3KQ+MNR3c6ELMSkvg9"
    "FRMiLyl1jM5HxSIuKzmm/XGO7wdm/1vltV7TjPgcybeLHlB8kcdUpL4pu/IHOggrcuMMuHXw5sqx7v6PNbgEqQwcONY8i06hSx1J"
    "VbK8Hbxtkzw7BdtCDf93muc7K1s+l6Om4mmg9ZgzYshNfhJ0JeKZP6mloGZpfOxg/j8LiVcahIuiEDR+Rdz8+P0LdUl/aPPWlIG0"
    "xiwT5YhwM9YlArLiW8/pq/kaD+qICYKIIYrzsFqpZekggfPKz7vqIIpsU6v54g3KNOQNhzXiSzVjpx6qwuV4F97KS1Q+ZwOSFNUg"
    "scqxF7cnf5E34PmMZfSKYJP1qrQs5mQ5fOaq9g6eNzXF3c57Hou5JiPSUKP5tnMmNQ5DR1rfpfjxHs0fT6lQYkkFq76oedtDWgz8"
    "LwLvSmZbAUvopGRyw8kuOlHGvhxNFfTtT9hUhRWoyhRSncqpgBmubGBwZqcqjKwHrHDOvV9vkvmpgOitaxTTQYWdUjqox/Cdmo7n"
    "zfmD+XyQet6bD0d8bP5AsBKU8z49HXXiiKdhUJfu6fk4C+fCxUA9AlST4+k53svlcwkDEjk9xrt5j+HbgZHbfJNkTaZyhknf8LGx"
    "xrmYTN0gmp+Ps2CUZEvWAHCfGL4SxzthMEwGpWIbKe/yNAibZEA6GHbordKA9XnSC6MsCDB5ZJLlmpYKWY5MjXaQwf+PKlMZmZIL"
    "sCVdX8Ki/bw3y5MwCxZy9SByRbqivbwfp2HGoLjVmu/5eR4FCRBB5BYt8IW9YRZ3g0VfQqK9Ycqz/OU8HJiE6ADvwM6zTpiF0ctB"
    "3ijr0F6eBSGm4KTpDEw1JIv31aQaJRaSlQrHYXAqoZ/kvW6wwDoBPpL04oG9/gRCopQ/ddABoIg8rX5jHs6JegDEThN0kC+mwz8y"
    "j1lJkSCQ+OHE6OfbPG/ZUdGGCYBeCJeBw2VskQNNzpfI0qbG0tvyhW0qpfZ5sT+fBB3ONFv1JsJ5IYYzs8iBfvMIDqIeQ2UWH0pA"
    "G7IEHytL1AIPztojqwFxrQiOgWdfS4uB+XqeCmDVF1hSMdraFD0Hgm4npjdNWBiFDTLyiAqzQZI3fmQ+C7r4yFQn9ifgOWB+qvh6"
    "4APz2AOQiTPt2ifmG1WwH5nHCoXDX/vIfBYUeUt9fh15JJFXzgezMKraPDpP72XBYh7VZs1RjHonK50Gb6qcp4ECrV2qSYWjWu44"
    "DNqf/MZIgULpJnluKjqqzWyj6si0pmlNHpv9RtI6W1XKXmMVdGnAn6zmsXwxYF2+xLt1qWns3oUQHCUDTVEcT7CXLbHQOPFMWVi7"
    "DZXlp7Ni7mkpnBO3J7vVofLKPBMmYU8OCpWkNEwNy7LTx1DBO5k0Rna+yFlA8mwaDmOg31ZJcTuD3mywgF9CITpUd+Zd+ZnKfuHA"
    "cFyoTL083wkX42guTHpaK6/I3vITtcK9WaBjuYn3asaWp4JoRTw67s178QywlUUmKMvSu1EuLLIe74YLIBcVyQUpqJcrwQTrBt2c"
    "LdrkGGa5IQfsaTZYlkR+j6RLkUpcJ+71uavLtdhPSP2SMw76YKLkSGCYKTuan1azpjPQy6N23sUVoNdiFBUGHXqsjkM70GIk7dZv"
    "PYuJ4Xq9QVUbPSwvF1F8HiI7yXNBmi/iMORSyjIraNQsBV10MjRPQqIbk7RZbGXERCOOuBKkgBRPGyvOiyulCylDZiJUTnOkmMoM"
    "IR3YDMEt2YyyegfmBBH6aEYmbjtfzPsj5f8otdJiB6UDYMT8Hp4W94azeZYje95eBg+fOqI3Re2FMIUbvTm/3/E4LBrxWVmjyDGb"
    "5tdQ2opz3LwpNKQU6slX5xukzJA1xIoTvY/y5HzxKNolzUna5pvzNcx2W/ktqtsdkLgCiDVUUy5nqKBfK1NT7A1T8/tdTEIxAwYQ"
    "8QmYIvTfAZspBK17GRZAATumJTWg62sRn+1IgwgEBxB5Hwa90DyRxIugVVktlFNGzGhrrJgqYqbfdV0/TrIIOHo5jCSwbXU3TwS+"
    "qbAEil1alRJiBlnwwEQQ+/FRecGuB+R9UG6XXLhIGqR32BvMZUHiOF+rEzrMiFIMX7pPtQe7MmfDM3GHM/SBGjv9NmdoeCyYJwaa"
    "BXkG/yjfjSQt0mm6QUjKCxlG2varybFwEBSTRXRdkWOnNrfCiyQUcTlqEimoRTNul8bpEw7G/cm8j7wa38Fp/Iq8qJWFvUb5EYwi"
    "5fRTmxHB1HF6afZ8vHYpNUl9oCQDzWlgqgMYVweUXKSFBRig9vn5sxyoto23bpgUBgf1VQPwI+rOmLRDJS44gLc08tbBbaZZloIX"
    "OOhusj65nQdkJ5iBM2FPuiIdwbNkQGXWxZcv9cBjHJ+rn0//v/bebMuN60oQ/ZWQaAqABCCBwJgJkmqKoiy1qaFFylV3kWytQCAA"
    "hBKIgCICyKTSuVbZGuxW922v6rpv96HK9rIlsU2r1LI8rX7jD1S9kW931Q90fcLde58hzokJkZyU8mK5qAxEnPnss+e9zzrmDdVM"
    "A1d1K4qeYYB/VDTymSkFrqXsMWUyB2i1mkYMGQUpAl7S7CJlUgNwICBKRe0TJ61PSw//J9S0lNpiiZGKQ/3Z7gLH+N4adthLwMlD"
    "XBzvCjKsqT0YF/KQl8e7mcoUXTxIaN+uSMVbcaA9lWMj19Tfuc0pUfSvWsHMSobPJ8Aj4X5GSkFpbth+kfzERfVLVjQ8CCbyU3YU"
    "PPUlBPTtwe4XVyC7z9lS3LL2XS8ziP0HuvooEa/+kpV5o/ybP8iKRudvZfy5dsITYefwDbnSLaHmopTBjwYcDgtJsFcYVf7WGvkW"
    "tJs8+ejxq8CWGyscANPWudYK+3nPWjYNbtDJBf0SN8pnNJ+O/36P4/myYd9vAaNNulfX54xhqTjv71to2ViSI4Fit3jQIG6Cbouz"
    "1QYpDZilVLD96SDt15GFywrIhjM7W4N8KTFobiw2hzDoKmK25idzxTzKHBNn6TeN2IqP5lADqeVsPbe8R3LH/FviFmhBJOCcE+is"
    "4HSs97lWIfL3/cyr5df7sR3tO3a5/NgJ3iNyKNXooQM0cj33bll7AK2RO8XzR+YcHFHdQOQLxBPBgZtp6yQnxDSbr6JQIzOywIWB"
    "7+b98d/SKj3WmN3X8eyTZAkcOI4SiYa7H8+DhD/mGMOHxbANiq4xB/IdiZ2FiQCVd8V17jMX73i39+255cYGD6A2uCbxpfCk8kLR"
    "l33CtQGsEEE7Yzf0AAychu0vl05gO6fgQvirzhhIDTpSCK2KMVv4Y2tRF8Pdt5YkyttAhlYgTgP47hueM8MrP3G7D9yFdcuaP5bb"
    "4FlnK2cCY6RVhSW9BfwHB619Z8X0VEtX8APIoZ+qe+GvAQEg446zWAdr4FDWnkuSCNN3MEYlhGkopIOp5NK+LbEk8gTuhufCBBdw"
    "swQVLgk4MyewYuupJgA+qXhJJpksnLGL6mwg865EQ+wlh1shrpMZQNdZiIIw7id+NfxWvLrvcFUhmi224NjCy+Djnh5nvCEfLB/8"
    "xbrQjBrw34j5AWBbW6+AF1K7NuRTGRqYmLGkArcU2s0UhGQNGbGzg5vMF6PD1+Yx3gGfp83gt8AX6SQe703w/5GbpTOvg0ejeERP"
    "6/fgyfJWsG4u6peRqS++AV6KUbH0nxPmpuoOMmPaaG1gxdahaA9Q+WKdFcEm35eKXAvXEzT3x/dAl4xLQzkMzoUl1GAuYA4Ylfdw"
    "F8Bz/R2NiSNxA5DkOjYLnej292vIBE9cInFAHSyvbtjAXRgLa+aWuPn9B6IajCXYOEFRyNc1vgzuB663H8t4DxjZdQ0VrIu1oBvA"
    "HuG4oVnjkhg/nF4vcsvd+87oU8rQqkZfxXMVXhoPcv87Vx9zF6ZHGEClWLxD4TsO7ErohAw+GMjAu3W0DuP1L4h4epnX/7aDmTJs"
    "+YB7SFdgtI3QWq7gDHSIZYuYPEZaJYu5EMTIUsh5GZfAX0OzzUPcAq+6hMbO//mhQ7EXqFJ6e5yQ1o0SF1AuDkjplNfFcJ9VlAr3"
    "ec27e8d2/YxwHytwplkBP5ffX7sr58Fifi6v0xE/b/kBEMP13dvh9pAf27r72d1vnHBr2M8lKwhALPK4O/CW0J83HG++XorAH+rk"
    "VwBUrh67UhwBJNpg8T+ZLWyJA2ItEEUL8nvfGgkkB0IbiMaYlQ+bjDjPmvnBiSKCEm3Zvmcv1nfvYKhSYni5kUF8ViA3unBQkdN3"
    "vMjJDAm66iwN2DU3jAAX5YYDsVLhehFZE14sEbdyceOG/rYooLtfw/nw4yn5uZFAV633106yYOKQv+2857g4oKxIoIuAWzfyW8Gp"
    "vbw0LO/uLxZu6JQOAlrMAevDyk7ElErFAolaIc6tdDAQq5U4JyWDgn5oLfzAcAoCgqjEg8QDoZY5KxjoMPJPHA10GeAzcO5+xg+g"
    "4eE5njhT4Hwnfl5ckKxUNjRIALkB7Vqe7biBhORkfJC6qfEeXlX27WGig1BnAPjX2RIYdAllkpAtBQgBE33vt0cIafUZMikXG/RW"
    "cPf20vVxnLGdq0REEICLEiCWHw70hr/xc4J7ssOBuF+kH2U0/2jCga6s7UDroSASaHvZZBBQaNlW7kByIoCsOKimMAiIW3sMQPAA"
    "f9a2EKAJEZTI2hYGxDH1jqEBfWYQ0NuOzQh/UD4WiDUPnDPH0mFBOBCNIFW0ZCwQn4elUoOtwUCi0hoY2ru/iFzbL4wIIiILW5Cg"
    "BhkhQaJkTAGyo4FedsLxwocysKaMjSiOCqJ2A0EOHzAmKEWc6yipCepQOiwoSbm1VjJjgtRF04+PQin1TpQmTxQQdNnbuHBWDuHQ"
    "LJElMpwQ/pNuLS78OIOClHGs0JrgG44gaiMU+O/+wrADZ0KbyqARxCub1Xg8wUFXizuFcwSbZRAOIccOxnKLCHwQuO/e9mwRAJ8T"
    "LMSYEjovHMq5KPRdDRi66rPFofF7QDQdmJwIMLmGE0QWDKEJjrPgyXG/N04Ae75hTBrAAuw/QABBaBhysExBhmGNLffQ/y4FCr2p"
    "jJ5yDwDz4waWyu1NfVdyfE3jDXzFVsKjHA0oQ40MZ4EQCJyMTWAKyME13l+jwAkgSX7KyOFxoBQcZPDQcUPJLX397h3PXfrlY4YY"
    "Slxuq8bsE2qpjHihmFc+ccjQy+7MBTAFwTDeDl5ugwKQII/lYobi1hicak08YMDQm+J4bNAii4Cf3lf2muh5zA4nIodesUBQXeYH"
    "DQH76axzWdDciCHXC9cggrlSmH6wkCG1GYzwkbqChwob0lt9A84IMP+/CFz/YQOHNKaFTqUlEJgQnEuGDFFLvIEt0UIatjxBqBBn"
    "YrSzlhksxKgQsHeHolxxqBAr73oczB8kTijr/KmltaYfOFDopMj2oaKHTtjZlpCiS/4KN93RJHstrIiVyI0ros8CXp5gXNHVNRer"
    "jLtfoA9D5MxcSsuz8JXAIlqOORCu0PHm6DCAZyh2CdoeUnRxETkBillYPx1QdCkW7LIiimzg4zZ+dkzR5eUqcEIrN6AI44km1sQp"
    "jiiKsXSJ2CIXg4smThK/b4k0ehVK3v06AJEM63Krelgi4OgKVCRBmal6wy0hR6+zUgjUMDzYLSfWwOdHHl26+/XEndHQABw2buQ8"
    "lvCjS/4SQCdyF3OHCNnC9fYTSiIDR7AEIgAUdGbBBILtAUjWocVGzvVGhTFI19BJb06nXlma7FAkVPiE+sKXjkV6K3CXhFICVDPM"
    "Skcjvc2Kh4kBbo1KYt1pStrCkCSuncjopUxUkqLZKhOVxEWnxGIUBCa97TCPBmQErMKgpDfu/mXpBIqu8EFCk1hFtBREFrAhoTH3"
    "33MeIDTpmj+BZjDChbcIo4qbKhue5DIzGwhfWyKTYBc0NWlxgNIPQWqLNENdVoASmRUmJDb7WRFKlxKmjWSQEvvuBsUhSkkTUfkw"
    "pWTNpkGwUhCllBhxqTilNwQHsPIBpZA9zOYTMyxNKa1HK/3Qt+/eFkXXpSKVYkjZENDH8PJgYUqMpgsVOs7BAuzq+iSQ3v0nyes8"
    "eLTSxfz2rSwJJaEkfCNWDBZHLV2FloQxUqro8xtTYpbeUgwsMezEgJLwI1LVliXDlmzglWJFkGLLU6OXXk5+zw5hUrtXrK5FYUzX"
    "nKVhO7CRH1iZAUyXuJ4ryIpfuoRWpIXCjp4whOmtwI+Rgx7B9BZwhuO7X3jhlhimuJzBjgzSen9dGMH0fRd5SOtbimF6Z2nMkL6i"
    "sACADl3MYafCpvFmCJwzGZ5Cg45E6C9R3a+dhRJRTHoH6QAm6u5EIUyXQ9sHVgul0eDuHT+F/wrCmLLwnzCWaJaYBw1sujgm7aAl"
    "+XsDTf1Ix/2C2CZgIOFgS6jWwpsuenf/4sXeKbnBTS85y8bGRd3b3X96QnFNCA2kN176nhQYuLYQ5aoJcOrEvAWOtXgkMU7vLC0K"
    "bLAwssFSOASSJKxg30Fna/xBnuto0iLFyMJ/T82+EIc9XV2vpOn3uxL19KYRUkSPZUzXHlEonDBbEWJduW1AmsswvAdgkVQdnPBQ"
    "fI81Jo3e6u4vZq6nraYwGFnyDS0jk1wEmfzGCb9jkVCnb+Uea3TUJZR5J4jaliAFA+Ze4/wsQt98Ng6cTU8VMskbYq1LT6c4POqi"
    "NqB1CMvu2Cw4ylKjo2gTbEJTyOuudTyCilRgehxv4y82DiNVjkv76jmzu1/bSAQnaItd3v0iIBlm4UTB3d97ru2fgqApoB8oVpHO"
    "SIZLeUDifDl+Allv5qBWM3AJL969g86yDrmbxSD5aCOmXl+TXwHgX9T3hDgo6HlmLZWjgPmNQBxWzainI1TqClIN3Pfl2iO1AFlg"
    "6QwtDaRqAFBzx3ZJqCSVvLMOY8rDxSWqmpCGnkC41MVQXWI62rFAE6LEhMc81hCHobukgyA9He9+ocqjTypyiiQfNwRqDv+xFriQ"
    "Exw8/Y6xLPz0A0JeUp/ypIOkHh69FkZGseb99eOMi+I6QDFcLTAKCSCnXqVio6SOQBn1qQyNSk4ad0do8LjRxxoZG5pO6I8duQYd"
    "sSqPMyYqS2/SNMpqPx5vXNTbzsRJtPcmj4UCZIFcEPnvOMy0gkHnzBYN8oETEd0pDo/KEM9iXURQHC+V0llkRk0xIAVCaWO2JqVx"
    "eMc0zVkBVNq3UkFU74H4A2uBXhGaladMINU74ZrWiq2i46FYCmfSf7hAqosCreP6Kk7s/pr3c4is8YmCqd60fZCd12RBDQK/DjuO"
    "7LPnbzRiXhRQdTlgsjGGUwHaKAyoIuighJVRbCh90HgqZEwobxdgbNgh1Hhc00cvKc7EKRdTxXR2SZu0GlLFZuuQ+0oqmErCSX4w"
    "Fam6055djyagSjp7MLiFwwucDHotMKU5AgpCNbMf2+4k3oOCmKq3eBOe1NJ8i2FVqr9D07g4W+Pe4n60genpoGGR+DbH4O7Q3OdP"
    "Ytocpz8tsuqqZQvbXnZkVYwOMiOrmG9SoIVSFMZVcQ+LRI3tsVWsIycZbVE6tIr3qzVwfDy64d3wDpDnPWheufjG96+ev369YgWV"
    "ekXEO1Vu1q9XHA/eXPZmUG1OL6ZY5BUA7bufwamjVxMHXr3srKPQZmWcECuFILh85S/oTbCGN//yT//64b/++F9//C9/+Zc//cuf"
    "6X2ErV27+7+D/bufOfRm7sIburJM3of6m//v139H39wJfHvJmltAEeTVS/RlFcGXODarcvMmzK+KuoMIAKJaO7rhGUDiAgNz3xnn"
    "QcyxrcXVyA+smdOcOdFrQAKrFfxYqRk/+pGBKzHCOu7UqD7Dl+m19vCNd1++jqVuGs89x9p65vx5Kl0TTcuqyuJij5i+W4wCIPk8"
    "IFOb+NCmeLi8wFRaEZUCVCaGKirCqwlIxOd5R7xf40WjEkSLirFnVBaRMmqtVA3ADpOByxEsrRW0lDGxunHxbfiyc/3GjXWr32o1"
    "6O90enNH1t13boVQ5M3xe44dNfFXFZqrNacuulnEq75fO+LdQptN5Djg1cg4rjUxiiMuZ9XHcclxc+F4s2gOnJnFH7GK7Nw5tOwI"
    "ej86plfpQfjBZcue66OgXYzHUGOtXN+/CQ1BLXjQ+ggO4b3nHBhvO7PLh6tqpfriuWdgQeIlEYtSq764VzFeoCVpQkuZk99vBs5q"
    "YdlOded68/kXXvzP3zs6rtZ+BA3exJZu7szqRgWfvvdcha3Pe77rVSs/gm17wahAHzmdV6AeACyNW3QMZKca1gwCeA6+odh9Ixyx"
    "1zhJXMSwGQHDVK2N4tJsZaKbcR05+qhuyK9KDbmwYS3VUaqN4LAuh1pdxmuEu7C8iUdvKbfiWDlFEQJ+FOhTDffdVdWDydKEEKC9"
    "pudPnGu3Vg6BfgdOh9dEx1cvegOT2+4Z3kh0+cwKu6uumvYCg4kjPNLyR7VyHZOPNbzoZj20A3cV1cPo1sKp1HCHtFFM3UOM3qKB"
    "xKvCx6YdPLbwGznOH1qLtVM3Dmhq1Y26qAeEWDY1tSQe2Hhh1P4vRlEQVh05AECIuNpzfzFxAoSSyI1g7HXEBa7VWFhjB/By+qxY"
    "Nd5APFJCj9g+5lN3cI30N1BnJOrgwDdiO+JZ6RNymqFWHeYvltTQdl5O8MBa7FcD34+0BcYXid3GrsVuUHmx17L9dEUcVTuxS3JF"
    "WSPKmTlQ8bYdOFbkXAsc529ghID5sHjdQEB7hVBh8+qrb/7Nu5evXH798hvXjB+lvly7/LfX6oa3XizUTsQoDubuwjGqVQ8X8qDp"
    "waywgWqthvPEmXip+cewiE7foRNPxROLfCxJgM+x3Otr5Kx9780xy5UQwwNQ/UiABD6nIWYZQwyOaNmMxGgqNox/gt5jgMaWTWsy"
    "cSY4/lA2gvsaAw8NN90GSPQ2LBhGa1Xi+UEZKwAw3FLdEmAWsrpsKZKVBdAlEGkIpaKqhDmCQrn3Y39yS9Rf+k2fLZ3+vW4cyTXY"
    "g7OAZz1cjyMAGPFTm594GY869YZBz17JA66eJlwaffRighxS5EfYqcsbeMBhOx6AQ+XlN19HF0l851uwjdAP1cXmj2tEPp6tG89a"
    "K0CfYfjsnvHs80dj/7ARYkaN2d7YB+49aMCbUePAGe+7USOyVo25O5sv4F/UsP2FH+yRvMRwNYx4Dw8TLX2j4VmbW3tn2pP2uNMZ"
    "8d/m3hnTMnvdAb6YwTrsnZnu2v3eWPyGAlPTanfsEWskcqwFNDKwoNqI/4YyrclwPKRKK9fb3zvjDAdDu4+/6adpmq2OxZsAgQG7"
    "mUytaRdLLGFH4EV/0reGPXyxcD1nL5iNrWqrjv9rtoY1XheVdY0DK1juYSEroBfoc15t91sTZ1aH4Y/N7sRonYXHgdXp2UZnCM/O"
    "dDgdT4wBPQ+Hw8nQaLdaZ7V2V4t1frsdyxz3BtRu1zKn/Y7R68EzdDEddGVbsOTzaLmoI2gcLeF8uN5ea7QCYMAtbI3mDm7VHhYf"
    "La3DxoE7iebspw84Y7rwDxqHe3MXjjm29fwRCGm8UAt+U7NTAKLG1Fq6i1t7DYCWhdMIb6GZD+SZq68YFwNr7Nok3Vx1Zr5jvPMa"
    "/LhmzUGSq1NSBd/4wXrqxgVBXA0bcPLc6Whs2fuzwF97uEMtx5kORgysANVVaTNrI2CfHTrbe2jvDtxIwiONLFwCyM1xupiexVq4"
    "VuhMYOxnYKhHynzj6ffM1uowPf+RWD8SQ0e4EuryUZgqjiJwFmS0FMsMRyQCsXVv2IVWlQmxKUgIqinfGoAaAJfiwd0DBEfjbY5n"
    "BBFH2U3gpxoWmwXuBI7B4ZEcELUwcj2g0Lj5wIUCtmk4iA3CPQ/krZG/smw3urXX7PTUUbhLEKRSEEgnwez16uJfs92tGe3VYV05"
    "6/i7Vk9W3SXYLd+AOhhAO85er786NPA/qe3SN+cDAI2Jc0hA2gROz3G8o/QGiVLt+EQYbdglA1uEmjvPG3MHUGNgPL8D7cwnR5jJ"
    "YmHd2psunMMRwNLMa2CepXDPRn1EMHpvHUbu9FbDZoh1DyZjO42xEx3ACGQvbRP6oI6GMPL8cZm07XgX8taOZ9Zqb5cG3Vz4M58D"
    "dhdXhgMpPXOkjfuxDvd6ALbaCZtORz6JXo2pG+3ZeARGhPLnFrDrsDomG7OhYsO2WZPjNMYMHdBmtQfQ48KJENpwIXDqzR68Y0f4"
    "jNlpTzt9GjLIqKWm2M86Qkg4aqJRnIM+S9PEReZLP+ArP1KG2ZELswdAZ4T+wp0YaSA1ezUBE4HPIQKeMuBK75+6E9hE4BJtVRGo"
    "23JZ+616p1UfwsqaZk3bn/a4DVhfIu1hn204jcddzlRspmKm1JaKlSYDvWyhOfGjMJ6NNYaFAFI4EuiLNnOKKCSgtlsjbceSoK/s"
    "Wk8ZJ/ViuHysvRg+e9vAM70jtCFas03fE6vQT7XX0YEHQYVt6BjT39kOWnEmbGPhDSeXjchf0YFN7qoKVW3aQfqPmXmik9sPVF6d"
    "GSYrXyg03mydNXbhnxUZw95Zo4NUfjju2dM+EnxaiHZnt75r1s1uH9ahVzM6Jv8A4NMlCGrVjL55No2E252e4CAss1UHhqs9NYdG"
    "Hzsxu23bZLKfBqFDjhQZhPZasP71PkLoMOPgFZ4iQPXHbIGN5mK8UNEFQoCkRLtmCnV0GRhRVWsZKVUJt9HPAwZMw1ZLUAREWYDW"
    "sUQuhhkDT4DLRNBq6t0Y0L+n9GX2E30NoK942D1ZN/APHo5exKOwbXWd+mm02taWrqeNr98iKghCy+ooB3eW2LdOLXEAhgr89wTk"
    "J7BqYpnkhEIHhsJao+MF1SdWOHcyO+7VxFa22V4O2QZFrg3ief4S44sGSTS0rUN9eCZRItx0ycU1u6lzqjB5na7ardF0bY5piL7w"
    "QvSMHcOZAWppatui1o4OjpJ9UbX2SOGwRwdzmAptsgOMWrC0FjFbehDApCzv1gHgP2d0AKvZGAeOtb9H/23gC71DBsga7lckActz"
    "l6QvYBwhM3NBl/QTGvoP+86taWAt0ZkFIMQ5mgb+8iguRk+A7Zy/rbZqx5Gf/YnkkmOGdd9fw9AMi1j3kKFd+BHqG0qbSFPF/9BG"
    "4lE2+pLlYxCEv4uZr1hMWETBMe8Mz1Z0FH8KogX/JDa3c3aUHlBcAZDfeunlsSsDneLQyvKzFkthyAe2JE9kmZ1uiwBViDN8QEbT"
    "llSzr5DN/snpZteMj3yzrx96RjsQt+PBE1NHoWJEygl9kgpaFNR1EvirBjMaAJCtgyocgpqYQwKX8lOYga2g8B6CxsahecfAFNrW"
    "wqk2d7ucGQsdBYDmZlMlC+3dfLJA/Bbx4S2FI6XVJ2wJrEAaW+LbWiEjQDKeSjm7gtVP8HacDgJl9o4K+SgdisUByMN0/Exwnq3N"
    "5BjqBVDAobY4nQwM2BMr0emY0+6A46S4CSS7vER7YO0OrNTyJui5jsHwDMvGxmsYo3dUlp2HE5NPgIYZbH0MW1IxoGCMoZDwNu7K"
    "QPBmGGiDj0ca2HOBeokOq5irHw88bPs0MOAf2xAzgY04C7HJhiKV5kooam0TEnqCxRTH1GxJFizFcMrejeZqfiS2t9dKcMAA74Nu"
    "a0v1hxMteDP4M0O2EEqJbXgmhc5a9Xa/3unS9BPdGOFGjBdp9kih3yPASwsGVBxDEbZia1xl4m03Id72amoH48mRgLldjjyMdjvG"
    "IEymkMPZqAeum80R8bJTjRduNzVueKCCV0eBLtigIClyZ2M8wWkpVWe+KuTsZsnWqE9NwipSnMg5jBqEg8QWKUcxNQLlMCfwQ4KP"
    "NcWpjKxwHz2VHXYsI3cJrJ5A3bhFqOYx+METmiBzt5U5tHy80U6ciLIKK5C4stRYACtleOleLZtS9jmlpNkaIbB7iwS/luCvBbIe"
    "dzq9VgL3m4JdxbbGSQGG12xNh/C/LGkisYWkR4usKDR1apU8mMg+mPU+HMxhP5NSKqCQYrZ12sX5bdbrhYkLZ4lxyPmwRwJCPyWH"
    "6M28gE2JkTFUViSvMu0Wqw7rmLsfQ50GCGkBUF3uip2Z9qemY5UhBYm1MePWBR3li5NiL6UgJqlgUngtpsD21N51WonemlmEm+EK"
    "HRFGSRJ4Ztpxpk4/a87aodTWTBLZNJ8tO1HJlKnoPdmPDLVmEidIsa3N1b+83abrTcXqZp+/rtXt91t6jSJQUXWgfbPTsRPbO0x2"
    "bwDIoj7BLGYVExKvqbAlvOXeKlvxkdMd49f5UIfj4WB3qMinnVbuOHU9cDc5X6UW+nsd6XzZdoRMuqv+uH6mP+lMrdZJuUWk3Ka5"
    "7VjA8bOiPVR5cpLkWEtGjVzKZXJUMEyhY5sOJq2hBX879u5gsF102Ko5PJbdG839o1xwbJtDtaTtg8BeRr/eVkwpXVXZorakU5Ms"
    "ep9BT1L7b2vaKGEH3r6Rg6Q2P3sjuQygj36xnxY+BQ21Oj2goSk9CtDgUZmVG25TQBAV8W3XWiQIgqid1Dfrqg+lutSep9jbE+oB"
    "+qUlfHSSEhqoBCJLHhux0WMULXDU7LLLo7KLKJi8PpfPE3q7oi6l9B4RuT5KMSc9FBl6Q2BOzFKMmrn9xCoAW0JqDJyVY0XVTh1E"
    "xxo7cV3OsqS4mngi21jBhLAwTAj1HaWlAqq0m8nALDadNLjuZsu7i81CZ0Oyl62VN2MFdvpZYmkWMoQ+97xo3iCfnGq7VoiVB4x6"
    "WMNpa9KqnxlPgBlp1dLNmKWamY4nuw4i94HdmdgZzXTKNTOdmF1sZjrudizRjNFcOpMj9XBvOamynrc8KlDDpywjfbl3BnC5BTLo"
    "sCfLrewTyJxSplsF/hSd34iGrtCynjqh5m7dHNR77XpzN3X2iDUbclNpbO9vMMIpgEsUMDSpc7tFTnXnGHLGhsaYNL+k7D/ZBE+p"
    "T5YXsXuuR4eTnb4T8z3Tdn887iHI7VoTaZLZayW4btYxMMRN4AUz1C7cjsuZQqB63JHibNKQtUJDaBEMD8VRcDrWEP4OJ7vDaSbW"
    "5BvWwPUzmM5bQ6S6kJQyj0vN14Dsm2aLsPMW3wkcfqHkKApxDKtzDml+iormo1DTTKFQidK67Wm7K3QbY27vgKexFSQ9deS2JMzt"
    "xS4vhWK5RtV2zRz9A2JmuXfCMKfQRuH+BoysXOZW0s3J8TbV0Jo6DQv4pwYp+Pin2rGcsmFtF+Z3Bf+ZJnW6REJNTBzbDxQDVoZN"
    "QXSNwqtQYhPXqXxsuondzbHxaWtvmMkxJbrDZvN7VBSWqX6S+lQAn6Ub2hyHugpXoCGWk/rIqNJRP8OYS6wysaDu0vMj50jl0rpp"
    "pUu7yLbQtbu9fmuba4fKn6nGYebfMOQGqm1qhMwTv/QngNZy/OPyVc09hV0mGMtgl8W56LY0kiR7RdhTCbn8YDQB5x0l3FMm02Fy"
    "hrrvWxdl8JGinFc7pXJ8+Yf9zTymeQi0cc/zjnQNFZ4SCeqeEt5YxdU2c1I/tidNOsNeZ6T2YyrLYjT9fdXG8MBGIR0Ctqq+dMGC"
    "AHzuONEDwEYCNCQc9NKWOsebyJ5UeMCP8gPqU8qBA6ONsKSjAm9WnVbkQkkrC0rYeBJQkkAQnIucLibaNiZFrDOTyaRvDx9g02LX"
    "l6THYrbJcxx5jwGguicHKBhIEzWjOfpSUWQ294H7VufmTJ3dySQtTy9TjkUlvU7bxHRJv322XHJr2Jjw/NZGyWMtut1bWGHEhJsj"
    "sV7im9GcFZiGua2LFQxEwUkLKME4qyAIztGto1wJsWf3+oNuUh0rZkosJrOtlXHCkoov1YyQxcJmHEcd+HaT1v+OsBEmrf81MTqQ"
    "1x5Im5MDxaXUOdnm+o6qAxfeTmyIbob+W9OeMQ140p1KaaBI8ZCpHqZ6eS4CSUtDWaVvzvnN80URBloYClmWQSCPLbJm4lPGYBVm"
    "8ABw6AL1eEfbdkj1T2nJqoI/HCiWDfYjDSVZDskKTBI8dhLOnAPOT5GjDastfW6MbtMMDXs9dm1AKh+4TlBtts06LAHIAmadwTKN"
    "Ej37ZgVm/vRY7YW7aqwsmNrKX9ya+R6M56wB/+r4F8hrK/6D/6m3xJ8WK6F2Pl+P84Rd7AslGvqb9kyrNrBL/E+NU9GBchoH3TKu"
    "8zF1JtW5ilUxcqn2sGdTtxgJBqOjzH/letvm3yBElumbx2afUHRIPiYOpMCQwYSHjCX8aZQiIOIVK5+LmXdTMO9JwU5fhhQDmpD7"
    "RuUJ5THmThBLebCwSsGS0GowYbVlkHpD6lMylZwpManAW4JqxyeXq8RVYbzbqyXiRZzFIismoVDa6uWpw2N3wJQ+DqfPKddQoVzD"
    "FGOok4UyekycA7n0Z2wBQXFXBCM0EkFVgqXIlXSTjGsr3gLNyiEBEQOOsv0hoESAQltZy0auFVyVcc/Yu+Optd0+nuZ6E3avTFOW"
    "Mmzuiykc/IRXUEIGZVGRGQEtauhDhndCuQCXdj/2rTps+gdeoa6xJ/Tl075j4l9n1x4onqy9WMyYmna/T1LWhvTM2z3/i3noPKY5"
    "GRWa0IVl7ZTwDWS64Y2qdJQ26QxsoHBGvKYqfZut/JrMx0dwK2EadWeNUmH/QtKgnkDgUFm7NJMomwWWMBeXc5ljs02KK8sInkAt"
    "MMyU4nAkSQA9MxlOTLsrumcBw+woYamS5O+RY9zhSTGu2HtCqJyOzydHClWnkGhsM9d8zgWyhPqHDEZ6kE9WLV0y0CGRKxbQTeSa"
    "NTupGeWM0wFkYY90wTStlhgPnL49KZAe9LjBbFCRSlK6mzoleW5z3S4El0Gv2BSddvU5oSwqxgzyaK57gSYdPgnxNDGwsRBDS0Rk"
    "8EiuPI9JUkcmmy/htaQVZ0Yj3RiR5O5YRK6Fu1Raq9itt4f1zhAlrPIa52Gemy3OQ3gaMLcEVOw1SMUHM+HgmAjbFBg+ZWFmU8lS"
    "Y4cofnC1tBKg0s0JUElKSpkBt4oxqiFmN7D7PVuJVwpXRqu5GxqMXzBcDy9Xi5IxS6sjLSYp8CMU+zqUTYEikppLQPHbXXM4PqLC"
    "pLWOQyTku/LKPB5pUpdwVafYiDopyuqKNHXh+aNEfobMVBypA6NGk500dEyHdeQWs1uQSslMN80Yw4lyF2LOE5EJy6YQmzSGZ0fF"
    "/VzQp6VIWI43yZtl3EHfPKuoIp3pJmnxS4WspJwFqEv5EoQVdxW6oR5iNrLXQQibzfMtkMUPbybLJmFsxYAXnWZE83C4G6X85axn"
    "3CVeoGB5kXL4lZcyMwsOGIMfGg9uAswRyFMixXaQ00OSSpV3l7M6mkn1Q3DMUtQQAmxiohPMUnPumYlvU7YgfHPhhncO/1J+vfM3"
    "nsXskAZsFDwG0eLGs/QdGGr8u3Qii5L3AF6G7+to2hiyEvTFA0wCrzeuc4DrC+1wpAkvaUznJ87GBfxMP+qIhTCsmyLWzrfroh46"
    "IZ8nJ+Q6zMZdrpeiCOuLkv5cUPLqn9thrxLjiObO0mH7qQ2F55lhjdFdeIGzgPck3pItB4rPAfDh3Q56hbn2Dk/y8+LmvNliFVl6"
    "NCMMbCg2j6JVuLezE/ErVJp+MNt5L5S/Ecww9UvzvRBqn9thlbGZHbG2mCoG/4IsYbgT3IjVisrCi1R/Ylhue+hBm2JYasOZ5dkQ"
    "sorviP53OFCI1EbvUWajnee1iwwaxuuwe8bF1cqohrBDCwL3WpPM7nSNgXHt+3GmRXGzDOZRS7xq/o0zxmZezPuwR5nCRqLZ90Oe"
    "vuudt69chTNiz/FOo2VYxdyWOIhmSG9rssbLl38IVd4PMX9btQIQyHNdVmSJ19547RoUgRHD+K59v4mAiZmpYFDqrz21zsuXX39T"
    "aRYLpdr9HhSohnUjqBnnLxjVAD+LfFO15vtrJ7h1FWZrRz4mL5TVnAXWi+qGXTfmVPWIXQ1heOk8bDx7ZjXiCedszJ1nL6wwfANO"
    "AZS32fu58cx5lnPNQHdfzwlevfb6Ffg+l5kBMV+cHASmxL4FnzfYf+V7mO2x+roVzZuEXqvVFzY4m1bNeB71zTVjh/40I/8K5hh1"
    "rkYB4MlqxfEa71yt1A1EYniSXwlYPDPdbRvuGWbd4Gc89eVYWZHQxrSNOBTeMDyz6WAiUMwCGtaUdJPPnbtw49kKZZi0aemPKs9V"
    "9irPWcvVqFKvnMPnRYSPF/BxRo9QA57fX/v4C37ceBZ+nunsjirH1+2btRqljl04kXEV83CuQ0xIhiOoG274Lt1KumdMrUXo1DFk"
    "EmZw/WbdYNHl/NkK90NWh+WhjZNX+laIW8iSrmEfuNPfq1bO0Bee65KyTsbpFrGIswCIdjcVkZMNtnaCyVhZNfmSMBviL8wih98T"
    "jLbU2grRqF+sA09LYuhvBoI5hh1rboVaQp9httUwpaIWHPvursKVDPtnM3TFCYNab5TOypGMV+zUxMJoieGagOyAPbpEjqmekkIO"
    "rdOHEc8Eh0kJR3JFOaeCK0pcCmvYXgAGuuYuHX8dVb3mu3g08Q+CsBOJD1V+sjPaQq6hAoexbph9OFQsTdkNzwpveXacqM9auVV2"
    "ZOoGy2xHgMFOzMq6hZJInK8W78+YedUjgc32COvVDcCHe4giAYrhyx7htWPWIB7wI55Mj7WK2UitA8uNjKkT2fNqBQiKu4O4QQzk"
    "CAjw3J8AqnzrzavX4OCz/FAA9kcVvoQNzNxYgRKYCs1lSBtope9VeL97xn+8+uYbsCx40kHGqvLJ1PhY8Hy8F+fCjYJbsIzvyaEF"
    "TWwME/wdG9C6PTcoRagRzZGhRdKBac6DaoVnPq+IFJF0vgIQT3Di7zUxZTxg7mQ1/oFQPT3xw8eR6Htit4BiNuT/GcBWAK5SXsSE"
    "8rVLOBdsYu4vHViXc8DHGcgMveQfAu2mRBld+H/gSpBDhVfAOWMKsEuMtblwDu2DBvIMr7dNo2OYzb7Rbs/N5mCzO+81zU2jP+9s"
    "+uxxF99/ACwBkv/N7ALgOlxEwE0P0DW9bQTrBfJbmDDNn0z0AQ0Mc95uWaZhkvmnDX/NTbsfv2jA06sD9XfD/GFXrdAwP1i2m6YB"
    "wzfgjNM/mGKDpknvzEanOTTgX4O//+D1odHuzIebdnP46vCDZQs+dmH+Pf4iNX3HWj7QyttuAMfdsLH4LnKZt+ABeGID+WfokzpS"
    "C7UHotQufqVyMGAqF68aTs1s2S2YF27nbqMHL/rNLv4N+zT/Dv6GNel/kKjb7uF3rIyF2o0uLBEuSw/+azZ7uBJUHf/2UisBpOsh"
    "QdA0BosutN1pmlcQHBc49gH8MPELDAp2rP0qjCrV9wNCv7a8ZnITuonl6eDStmF1ugQwffg5hIWFv+GQARb+hsXtq+ODQy25kdcv"
    "v3wROaeioTJxB0AAfzD6xH+pYxnC4egs2tBl71Xo9IN4jmccQP2daXJrO1ShgTs3b7AllDXs3e7YtNMAJ1ek3eNLMlBqTTt2u2vB"
    "C0C3/r7DGtq1zPhVQ8ylnQJT2N52q9mFGQBYwXICSMH+EnjBnOB3o9NoNwcNAMPmAEAQ3lwZ4P7Dyi/wsz5n4BiGjqmsulzyaxdf"
    "Qq7r+vUK4kjM1o9X2tyGB/pNOfUBg8FvcfUIPNIb+gSnGz/x+5HwE77BTwDu+AXvd/pMXH76+3u/o3saPqMOsASWZN3i3V6fwQN2"
    "elNn4hilqyJvpJHiucKn1Y3KfFJRSSrLCnjeuMrzAyJZUSStilJ07QWOxcryR+TAqcBcY+krJESSEADLSu0i3LnLmXyJORBxh3Vp"
    "cjnbwQ9NWHz4aC0QZrHm+ALSeODCq9QY5WcHiZELp/CN8VOsX2JnoGJJqy+0rzTAfITisQPVhJGQPMyeL9y4sT5qv9Jrd49JJuEr"
    "AVLAOVdWm/gRa1asGY3XvUDXBVTE8Kmrgs5RISI6x+dx5KFqhOVH5+PotFvHhlicqnqxRHMKP6oLZPIW11s3KTOz8p1kxesVhIj4"
    "5ona9fZNfXR8hRUoWIxRaEtIj5UzfICKqLAY16BwE2/SwTxSIFJyjlNKynMrROCsnNmhKyCY+CcBM7Mb3ASlD+iiZA+kKw1lH1Q5"
    "Pimy031+WNj0cXWwVIVuClib7d2WFHXG+xkdk6TrhjDWW+JChQuY51y8w8Zk6ueMURI2EWNkxwrkvOglB+QgpzreB34W9jUIIxIT"
    "FCGBc39zwf1JrLBCZdkbOPmqG2l4IbAwrTqXZ+EjKh/ciIQNrkhQ8cQSykKN5hI52uoOKZxe3LtxY4f+/+oLO2rhdYAqhCWciiWC"
    "HldciK8REwKxNSky37gRPn/jxo9exL/ptus4GPXSBD5d8j+tY3fHbOJy2j7IUu8Ei+paJG2XyhX8cgXzEqs/oBzfFH5E8EN1Df2+"
    "OwbYJADwfHzpBJxfl12hBu+lyKOu4klaHJAsShOOZfAh8+oivs5WE3V+UG09gmeWKx2hgo8AXwakmolHwuvFcOgwMHSaq4DSB7/s"
    "TK31gmUbB4HGX70V+Hi9JLueZaQskwA6vrJWYj3DuR9EbztTuuQCNSGxIoSDSnzphAR8YLhehN8hDM4B6RdoNSGXf/u73yDGEh8a"
    "wxrqT2hRlR7pwF5DvWoScHGiAKj7LhIuzDc/cVZ0IUt8OQ8i2qpW5mDCitDFPxwPx1qNfXmFBjQCBBgv1/sqvtQFWkIStQ5ZW3iX"
    "kB05E3m/CwwJ5qVcPpRbFWTOwN9kVP2E7g+6U1E3gX/KvmeoktghhuDesmZOVVstVNSnNDX4UlM44Oe5SbBKJIGulBULQZxITeMa"
    "/EOdq4gNYbwHKMF1Qext/DKXUSCXcqCb7OZUcRuavK0cwEalRqkpQOP8IK1cEK4ZvgesMYeTHNC5YEj1KrObIQwHTeIIiBTeHInP"
    "ks9pjVTaIFRiYpZSH6ZdYqErNysV9cYW0TM/ITXSvmxfD3bnuLYb/M42sR7J+zZkR+LOBwDDOjAShzVlHSQ6xjOGSm3twI30Qiuc"
    "vU5LEiVQS6GBhLBOVuKS6IydP1/P5UxTNfN0MwLcyT3a7HubzjY+t0wTgJZxMxqbGLOKsudxzGWy5eAMZqIOms/kCK2lv/YipHGo"
    "qo7fUJdGw4iZvVwkgMMG4Ma75n4GdIDPLBPVsKISv2DbeYhBTFqMVpsBekRIbhrJfShK0xf1hAm4XXlNoLA12r0EP9b0xnDE1FMo"
    "qCGvpO99mmHikHqVCBsA6CiXd1PYIjxlap/QdOpSkSap3qpO0nyROsFerdQhFEvmNJd4X9/MUSFL3p3EETfZpJOcGM0ijZ9dJPJV"
    "iZQIFdWuK+uCQtZNpgtVMHDegXxwpJ9NUvFy0M9QHBWXEZagsak6MdHNaE+S25pGYij7kIZQ8I3gSeGxYNPQdQBPNJ0Afj4+h77+"
    "wg8FP+qJg8sNSkWyZW4HdMvmR/e+0Dv4lg7+iQd/mxHce7/Thy9RBOfxclrHMsi5vljUTxqvI7QAS/7Mzn9uHV5vNXatxvTmUb97"
    "/L0dl11sxpqtEUjRReb3P4El+Oz+J7QI0aE7qaiY7txY9oxOI7GozP4ye7oyLWobqiuHW3K5/HNqxhyjl1pVYOm+iYcmtBKqA123"
    "1VI6XzFDT/Zaq0YQvB+MDkASGeO0Fa422ADO3qSQru2vbsE3/TqxilgjweepiP9IMb8o53HJiDtwUUmkgpPGEvSvliqSohFsOhpK"
    "F0aRFNJiKX63Idvo8FFywnRPqXILvbj6eQtTrCCsmB2ODr8Vfjg6zGSGdcLIx5bH23IDFfHMD8TD3sZLlxFz3YH5fFiCkdWbFl3j"
    "jY9RBie7GCMXcQS0C83Le5pAWAfJPppPAutgT0qBdWF2ipW23P6gXAf/w9fewsoYdbRHurLfssukGdL/E3yDU0Nf+AXmdDs7JweV"
    "4+sM5REBZ48xR8Qlznw0wvEwzkugg3FwgTFxEqNo7q0KPsHb9iJHQSfEk4pvKb4vi1uMMSqhb0koL4BshGh5RhgxqKh4NF3qhZgT"
    "ZhRX45STSM6Ib+KslGHmdJh93NycblVFdV3SqBrr4+HjVRKLdTS0Zhr00Am2MWxcf4/Xp+gqfHjDi+BjYr6oZk/r1alguJm9uDm/"
    "q+nW1eXBO1pIUy/f+B75abnwLutPEf7BHpnTikSQ1kKfCLwQ+NFaqNPIIrBwCmAs/CqYQgbHWkbyCH0vhmyj+sK6yes/Yk+hDClT"
    "HxI/1doobVuBxDVmsVLa0Ypigiooi6gIbQpNTIkelyzqN3RiJ76cIsxFSCyYfI03vV3493/8h18KHkarozN2V/ktFoSZYTbiABvP"
    "eeNwNfq3v/slezB0hk0dfg4NsxY6CNGdEBoM4RvtvDCVDhnrAI3/GQjMbxAn87vPK/XKv//j//hfULPAWIDSD2CBm3XjekXcXs4q"
    "flNcEXhaqifug4XOv0LVHhCX30ID//bbn/6fP/28uAmQEND9UPbPTYJIL7+gMfz8l8UN2P4SVveWPhB+2/vHgnL9ChbmD/DqF9Tk"
    "3/+6uMmlsxw7QRiPKU0FoZX//uMti4M0lNpgujZGzIWKyo1SbMk4ZYyBzcY/+uEQaiM3ut6+qZwLCZ7woXVT1YlIG47CHEMh8+aI"
    "AEwHQe2a0hSEYvmS1IKuy3Aj1wlzaQYUySIZD865or349/f+mGRVKbwPjogAjxfMTrPVMt65+vI1qvo58mofI3v2JfA1P4OdBlak"
    "00FabSDkAKPzX4GhA47nE8ESf43c3f3/YlxENfhvUUyjIoCzTNRuIw97x4CSHym8FfBnH93/L81KDKcvDHrqQKjiHRgHSL+faoPp"
    "srFIOM4bCyosPmQcu0Es2ke8Z1I6fClg+PfAVbPq977hQP3Fvf9mQG9fo6H//sfEvNKwb9//kA8cJ9fRpqtNxRzqi/orHAjOH8ff"
    "btEEkPNE9GCQQ8Gf2QQ+hZ4+Bm6N9ftrnOD9H+NIBYupDIHP+A4U+NO9L6B/7J6dL9xkebzSTL+dFlYMdPqXp8MuYKSiQ2HhDvRD"
    "l6bDrFDrpsphFZ9yaZT+A58eW6PMY1uAb+bA2CpaQzvrWGcJmMUHPnHKCLH+mYNRPNKcyjik7wfupFrbLsLGZVVUMNN3ja5D4Qtz"
    "FfmCeMc3qR1fezwTimBAiZEANn2DWUNHBcCxUUTZYsBYzYWrR5oHPSAmjDozzho94gWSvh6KBFKV4+U+1gl+EL4RF5LnBJXwFDKt"
    "ntEjn75WA542nVd7m7Y5b3d/2G7NG+YPB+r3Ru+DZaNjDOFtx+iQH2Db6BstqLWr+GVxeM62MiTcYCZJBnCxiXk6tijZx2iKfK9i"
    "ORbKzL2MsquAnzgmaW2aq8C1nTLjQ3+cC88F1vtrf5TmzHDTk+qmGQghJU6iuotndsgpCvfyzA56NsXHc1ZwCPkxmWXTVbqKJI+i"
    "4sfSJJUbxOh8kLc8qd0jf2LdYi70GOXMnshl3WjVAXIX8Pe4SA9EV3yoiiDt9DABXCVIwLUCDfhU0jOmnJCi+pi5BNkIUI3GHv0/"
    "Gau26IHY6EIzYbmlizP46EIzfbQvqJhNAOBtAEFOwyXFEga0Jq6NLtqzdn6LiitB5ESD8PjTe/+M2qF0Q6jmyFARpKYYmrqUUGw7"
    "YJuMOV71XYI3xFwm3LBIBGb8x+37/x3w/Zf3/x7GKD2k+F+Y0IdIsO9/FLt2KcYKdbjYk644nNxKw2KyFvnYqxYgy6V4gIO5a88V"
    "XE/BBJlGaK4lw9w/stp5pqSJmgTlcDAjCuVXNX5YQVH3pYIVlDUk/Qqpy9TGK7r2L976j8nycEcwYb/kqn2EDixO7BLweLD04hBw"
    "fSFTKuu6QhqmIH7RfoZ+MEHUIo2opclaERGL9lGdW4KIJdGs602ZrVmLHxxfSGoLzNiW8DXyQgnD0gswAIbaYeNewSCaqplnn8nU"
    "Rijtf3nvdwi0qfZdD0TJsh1UE1uePEUIVEwPLPlxxQUySdt5NglUfnM55HMpQ6Btf9DuZJDehEcCMpZpqoVNK5ue4UXI4lyquq8E"
    "cp0TN7TGC+KfomDtjNRveoxOpdlsVpTv/OQlkBKP1Td8TxkQAHKRaROD+KVGh6PVTPMAjCC5LEURR8KbkP0fxbTEP9PxN8ymACSS"
    "1A0LJ3JQdeZOAH/gyThWG6MZBc7S3zhV/T1rC5ch8SGAcTnBK7hhxDDoXykj7SU4vNXKuXlHgohGK+H9uZXUrgXNZTgjVXhKpmKW"
    "xVh1z6Qqri26/6EAMGirzlRKBLwfwy8MpLt5Ux2aFvBTZgE0mKLgvcTnBFipx6dSvCaANP4ZPcp/LUZcuEBJRfjqgrbmx+IxdsFI"
    "QZCd9MFg0VFA65qUkBT2FKTADIYxVYRg/Qqic2sC86HjkSjVVkvxpeUFiS5WW9KjMVVx2wjapUbQ2jaCthyBHNEWgyYqUaslbJtU"
    "TGVmpbPoy1bkND3/oEpuR1XBxT73nGBoYaShE73rejU1fLal+u6uJvHKZBkJ7UmugRAj45CrokDdpXWITp/0PF34cJarfJwNZZw8"
    "crclPYXioAWumVcaCKFwB0MSa82VNbmKKRiqJiDS2Cs7dlbOqn2WakMj/a1NhJqP61mskVchGaA5xyO0R0KYfApDhaMKjXPnce1j"
    "9gQjNl/DqISNtRBe/O/aCkpmOJLZb9nepFCksJLxrZMo+Dg+jLC36PWb350R/2DRorIUVK2zjcoRwvDyrVwhDD4Wm8LqRQKZ6210"
    "wsmui9LKUB4FwJAyEwIgtB3PXThQ1gmjd8d+9CLl7DgfONN3mRkFn/C+LKaN9jYFZBc1DeSo9LmgGUIXmSWFY6N63ErcWcxEJTgk"
    "Gy01Fy6g3Acs3++SIRjZxpvFfszH/Z74gA8N8gj6/N4fhX8Vt0Wzn79D7ytkpz5E5SaW+/Ler7h6Fb9/BW/uaAaarT3Hvi2UaUcx"
    "ai3Iz1510XkEU+aXbJGa6cLfcmvklP997szu7q454r9cL37dH3RG6q+h8mvY6ca/2uaw3WqPkvZNLkKsEC8grGh85cUFAGfTXgmQ"
    "XIVZpI48bxRIkGXbOWVp/SR0ZvQoLxyr1GJfX69uuCr69tIUL+EBzILyUYl97w/EHhETpCbcAJ7hzwAiDYPtFEATKp2hBnpxfLFH"
    "jgU4Wo2vdkkcMFnghYy3EAk2KO5CP6/h3AqcnXWweBH+nSco8nCl3nn7tUvAZgLnDnRUAtVziHbzSsGcFOdTCu2gJcX3AjEW6nlh"
    "xQs0wBwRsavT8Onf//EfQKBFJd1X4qh9But0m+L4vtKtLyR/q4Io6WCECibKUMEIJdFntPx38Nwydo6HFMa6IUX5t8a09st3hd9L"
    "oXPghQw1VGwTKdNN4GBinplTrps7qAwqapu3imkZSjVIC55YnXu/Qq4+1TAFUMllOemqxNYi0QHFfaj6Oa0fsS5l+hFrYaCeBOWP"
    "7EXBZACl1GKaT/AiQUQXmw4HORBr2vim3TpbIfsumTc6/EeHPsGPmxLFrFLMYVKy3Swke1ToqOtMOLlgQc3ZCnBviZqD2KyH5Vea"
    "RUknEGh1IrP9b+9/tCPseTnq7yy/zHSGUWiwtdPaokHHfmV7emYwHBDC5ucpiTNLhy/8QlaaaU3Ie4uNtsmTYnPVYhP7czLwQXTM"
    "nmKlXo4pLGlRVqytHFKBJlRjyBShXzDmWiXB0XO1Y1HMkCGaEXC2zCBWCSfUTSLCpCi+RJhGEv4zmnpOZ9uWTczlVcsOB+GmG9kc"
    "WmwFCY0bQE8YZyIc8DjqiLHnsplAnLrKhpSaCcdYTcrO2nJXHPzjUn4JOPw8zh2+PRDjvtVsmhvxXtN936x8RT5+zNjuzPjv4oTI"
    "6ehwPSpcgomGLVJJS1mCYQVXIX9kxOEB9z9VIC7d1Pbs0g/mA4a3kKH4QvhQaAm5C0ZB9Yy5ZuUG1nP7Yj9MjPhGxiiIyRsqzyD8"
    "8MS5+DUyBLwc91D6ikDkjlYt8iNr8S5dVBmlDgyHGYRGgo2k6hcXQsDOSiSloiSQLCcV5YGsiO85TDNXhhzSCWAGdwy0J2s725Vz"
    "zJpbUyR+77BmjNe3fuiu8JF/IKY0obdLby/T05Ejz230ACH15K/4Q0wUFZXdcZ4/pjUp6SjgH3ikkVyfzEHgkEwHrPKLsG3wxF1/"
    "y3gOUNr0pI18syhnI9+stti9t9BuSniuW24EZyajZMhOopgp8Tinw4k2zYnlLm7l20q0dlNgr8nfersE+yXb/TOM9kvN0Kq3ueGa"
    "wfzG0m8SwjtmXM/dcNUhXH6HofyY0OIdFgv2mRoOj8a/RGaMlJtQ2pqziXNOsJNGndUyjDXsuKVdh/ix3JT0BypSzMZnGXNY1vmF"
    "Q6FGOZeJGBq6XE8agJZFeVR8nquE0qbSSmmsNCY3ji1DKbQ4xgVcphaQqvHeq3zAFISYZeooEABSXlzEvMKm+8zdw983KOkyfWnd"
    "LHLlWsa2EhaGRFlJ8L/VWuwvMh4XuGnm27mW2jYuU3sowWGry77nEHCpuu7qCxLxNDRv85gHp1oXFO1v0nCjUc+/wJ+vDFSy3P/x"
    "/f9bEgOyCBtJtGjc/+n9nxnZSBCVfdKmlUOI5UlvGqiRu/8TKK+WxaEzc7diDlMjbOKg3omzeitwMK8SrJBYlNE2V2vUO937C/NK"
    "TljXFDMDMbWJVYOZk6MA0kjyKvgVrNmX9/5RrBhHNOkV+5j89z6H2nnrRm6lcun41LmPJ3mYo1snOZZnG44zj32m5Xf5mMy+Ww9D"
    "hsU3095LyaqMI7xDna2hZuZdZpk4cyy8GRbcLSZblVQAWwjb9kWBabbAK5R5nSnWE3xRI6/0eIR65kYVIeXaWZkq6zYS7xKmVWFR"
    "LQT8DFmtIN5oW7RRvTjIKClo0RXl+ZKWmszLolzbaVcZfp98A77neshUHktMTGUbC8xdqMaJOccBSatxoRo2IeGobFwVHb5rCc1d"
    "IvRoi0ONrhTk7p6q6jG3D6lMyO8ke2lWY3VhvmthNneg8me88s9/U1wZYAqDD/UAm9wIX2zxH35W3GJ0mBjObSTcnHRTa1/IYH2k"
    "w9To//M/tsQBAZjzeX53w2WQ47naFPmpaw883n//x//3F//nTz9XR8rP3ZeUEueLoqEWwQIOS3FCzp3Ow8b+sFsLdwweSZWLxKnc"
    "owsBSsVpadq1RMIeeQWqds4Brb/FMpTQ97cC9wOHe5QoL6Qq+UX9PbD+19t1DJ7s3FQRL/t4nlqnqMGVkuf9hZWKvrTBOBj/sFK7"
    "VL7iTXTxZ2y1ukrYQuPkbK7xvIHXy8CmQKu1OoGjhd3HLzXmE+2ZZw2T3NhNy+x1B8yPfWpa7Y7NQ6wpFzU+TWCk+GPMf1REKDOL"
    "jKxra8ygI70ZYpvxmeur4tTnCMFQ3bXjG/iwQ1oEUsDLZNULawzCbzpUg1hKNIb3WyOVOPAFlAbl0ouIq9ceJlaP9/5Csnu8wVMx"
    "mKSu/lGXsmbIHPD/V7WB6eExHZEsVm1YNVFS2E6SzMCxupYqaRfjSwxvvh6TMpN5SGi0Uzty1GDOcTyoJRJaJlJLRuQas+C2lS+F"
    "OpyfWhExUOyamueWqjH0mey8CmJxIXdymJBqOThQTvw3p1VxSIMmfdCOarIxOjfn0esKAKUnDleDOtEhp6FCTtyMCvrxfceYHyfe"
    "feqE734s9Sip7rVV45cdxOIF8ldIl+9/+Awy5prEYsz8eJ0wIX6302pJC4ye3p2ajZn9UZZzp+qMlQ7U2O5vQNaP+jYFfeKSP/16"
    "RwTqL0kb8AXzALpDdm1kVDBwihipP9/7oslA8bdU5Df3/hf64/+cec0mnWRlDKJwB0F3op/c+6MQREvEunGy+MgIX364c013Gttq"
    "kyQDHMvcsowTt7C3jytzS2zAo3Mqoq+3pm9ZPnBmQjgNrJMHSeuC2nCW1iW2DxendYm7K7L0WoWWXquEpbfKbLNKXq8na/BNamL0"
    "tHXWiZLWLb+9NCd0J1U+z4pOXVexSNUj/0Z5iQxx2Th2akDNtxrGTgdhIj+5KAsf+Lljb9iL3Ckr6rHt16uEc7H00GYqey6O0JEJ"
    "eM8DkwqjhYJ57t7HsYgg/FVx08JU9moYvlgEL3Ua6Z12Bwy5COodx97oevJXe+GHDtuDOF1XavmZ8/GWyWh4madSSufSGufokbSk"
    "0qQHxvrv4v1zAIE8GZGayZkfdfiOQsYzWB8KYU641pHZqsfZ4NCDrSYigeGHqryywousAWxH5h8+b5gtzkHpcDM34zh2CjFKqS/O"
    "7cxNJcEd70Ac42SiO6TKScOlvJEXPqCyRppuf4++t9DVS5ffapgtQSoBkQDm/As67f4aBvE1y1eAVOOPqPA0SBvxp/s/RZXCR9yp"
    "IFYMfU4l/4BOv/f+m3Hvf6JrHSaX/nt0Tvvk/o/vfZ2oEOcOiLPqCSJFmo/m1hgyfqWglgcGcQ2+3+rzm+PxyzsVXe6dbJ2TGbHG"
    "3W7XtDSPigFl3KP4QpHW4Q/MVVpfhjijAqdkTYPHMOLmxEGJqmbulzAlmTGCbVVige//FHPB8BZ5z/d/GmeuiNUZTW09cjIO8uVQ"
    "tIYkyiQSJmVBypfke4buN1WuGfhS8ElfwmiZh51yfJeuh6eS5++unduhjtSe047S20NwraVgvlxvtSa+bbqg4BL40qQLIjF99Bo5"
    "hQp7GUYOMoOVVrPV5q+o7uuAKw1KW2q7S2vBP1Fu+bm/mDgB92+WK1FR1FOxsQpxJ1bcWIu1k8Bjosgoad5qjVTcH6H0dGRQC2gJ"
    "1+40mPlZMiCJf1mnPi8SGIaYlTNx5ueUV+3N4rjIDDEcH+0ZL129ZFwDTOs5EWf+v4LVQsYfmDvMDvo5gvzPGMv3EzjBHzMvcK4p"
    "pUDupuCvxzkhTsKLHtZhnCKP0n+eLhJc1aBctl884ZiYm+DoWbIUuIUp8390mH4383OEZ/iQiLxL4kpumf0YTzG8+6MITI55AWij"
    "UHBPDJ0LkJUHQE6VdDB0zEFTjuBXQJ6NqhK0VYeJZyw82pYISRLDIH3E75hzM50YyuZz7xvo+lP4Bz8yes1dz5x8vVL3k7pXT17c"
    "h1fotZJIn1lDE762e+ymYrpCfSQvGGTmKHHtH6cMTn9i2/2su6tJl6cZWjMp+jbBTmdEt6tiOKJF6ypLjbhnKJddWtoll3VD3nG3"
    "DifRu2NnZbYqiin2xIut3kWeoUAYJEmo7pQY7xXedNgVN+okjLjZgdqaYXibPiU9r8roRMjxW8eMiQOS1glxUWycUpCIaIXynPj6"
    "QFp+leTh21hhssHp3G8JHiyVUDrL/TPLqW19IKyiWcm3C71aH4LpbhrZXM/3ONsjFjvB9zQ1hvzTe/8MPN7nLKWZZNzoJ/r2k8fO"
    "TyQnV3DFFN3qRBldDiaIi9ar7DACxGt50krubU3ROovSnhE9KfQ2WtegdDmzGTfcfnfYvRTjW9GEzyBvYCBNJluNaTFBWJWBVK3y"
    "xNg8C3mf7yb3t40l+na4FmwPWso5+WrrmViDEADhzSIEkt3tMwhhTNrA6YgfXEEiNBnnDDNzkgoscm2CmOlJeDN2f222hYjPQ+VL"
    "rLrBtTl7qQEfY5aEhHlFJNzIhPuEtSXXt0JwkUXswQPTVu4Qkiatqu9UmsxuI6XcJ4WI6Ra5PZ+YYpjGx4Jc8faSVzSoblInvfpB"
    "DSAQ7aZdqk58oYQkTBkkXwv9OGHbKXd5cofK7qZUQGrZfjhflNUPC0kpFWVbtjcZ+1LUoxYEc6L+5HUfhgyb/QNzncwCLs2eMc7w"
    "L889WHirY8lrGLg9TtgCEmlsyTvyCxB/rkCLa2gRUcdi3gzTV1h4VKmNBdJ2tfnJLpgpbJ4sd9p9m9yUtUgRtNTVWEvVlIUXIxXG"
    "ImXdm6WpXBfxtZ1aEq+sez/FTVmDdke/jfSC2tmWZFiIpxdXgZWErcBVei1yltUKXeJZp9tGa4oZPgwBFjILv4ttq+sZkyOFCEEV"
    "3vIR/t2jDo6T16sfq2PLvFUzVSBwdPFT1VVkXi91vDWDT5GNmyf2Vg8EL65ARoqKKAnE8yhJZlRilhzfE4J7Z9IZ9jo6DVqJS2v+"
    "xHLzfcqyJaPd/yNuTv+UcVPESlNMAnzfQ8/sPzNLQxyhDSQEDRGfCUblGyh0J5EklynLfyWy/CVyQn6I0dJ6rPRn924z93tt0CIP"
    "C0ec3wBX9hNmgsYgRxiboUVjwh9M0vgJ0I0PDTXxFw+oE3HNHxrVduss5hvC/7TP1qhroZBPbS5Pun7CzVVSuz/uzVWTeTTI5ABL"
    "9YWSf/r2va/pOtKfGLQRnxDjrzjE3qZrpr5iy7C6IHPgfLxn/Aclz064Xq38ICpcLHJt9YPJCVdri1dtLqOVr8XjLFWGA8vHTKVn"
    "kKz9FTsEn+L8BeTqGS3FeMRYaIEBlr5B2EoYc3KSw6Mnan5eePz66LxjPsIYPHFmpO7ihLcZpRSMpMOwwvUSL3w/qSdM8R3emOV6"
    "hP9pAPFYoRsgamzXSy/ca08DA/6J67xHaY1Joe6FHPCEAsZ6H7MXMemEwb5UtiTzvWbpb6z3zUR1zjbmpTUifYOS53kStwRPiuYB"
    "XmFc6L3/KRQZn8Fp/RitkD8zXns5R19kJmcfbxL6kmTXYjHcJ7hYikBzB3YdGrm13UcJ4UML2MzwU/LhjBbH9BfAQ+CsHCuqduoA"
    "FLVRWtmNcNLXV0YPuMjCuG018D0R5n/vd0ByEJo/UTI0Jwc8xhzYqqJ9V+rJA5Iww61xvScbm6ImxNxNFBv1pZZE+gRDZIJHIOzB"
    "Ye1RD5apT+KBPtwwhSxmLQpHms7FUGga0ZIfTFrdXn+cTn6QczUjS5AVNPEQucD4wkKSA5myS41EkYMJK8FRiOrIrLqJJfUg7GjR"
    "SXu/nZGfnY7rf1o7a4esThW1vLml/IHA/+jcFS2VmlSRYTOgGRvuv4ZpBoUPbrRE3dCSZRUUL5Uu3sEzUHU23O+Ka/zqRqcXZ/JU"
    "Coq7wTIYbiax6KSTVXpfN5wQgaPxa36TiN5UjKRY7zKVZAwB0hlGGeX9PeN9ZvGSJrkkueQnXqj3Mm830D0sPyH26zcoA6gGNNGQ"
    "ED3XGV6UXqEXpVfCi3JdPl/OOnaf5AC9Rie+TG9KaSQqSgsSn49c1Q4WY/hjq1Ym6Y2ZCewIK1Ucdk3JdXuou+YlPTc11WS5Wx23"
    "+WYWQDM7jniXIAfociD6PlZDEMWax7XMS1hiJjJDwdlhaoWMW4IVlofxd3zXWJ6HxFcW51eT6U0qRddLjrelmufJ5eM+KFXhRyxA"
    "WOpYmgXRc7lqms2Jbi+HPT3DwuckyG87LlA0eV7gFZ7pd3NOTcZd4/iLeQRQDo74kkf5vhYrevTPRMmVHO4ueZiSpyalcE/dNYlS"
    "W2McONb+Hv0XiOVCgeW4vna5pKZoysrUDkRVgz98wXVinOzjcmMip4r6bUayTwW4uWSD/n72pUKfcQbjM+Y04++nUACaFCfscNXZ"
    "VtbJWJKMbPH87B5Q5fAHbNvzMyO2OOdQoQJlOidDhp6vXl3mI9WlKj0e5maZcESkFc5xrVLaZkutKbpWceS6kfrq72dU8dDvAk+O"
    "1o6/UJDrlrvcDcXBfJyFb9OmoBzkqS8v/OP3catYtAiBsvoCg+4ZoqE9tbE98ZBnDKPVV/y1s0KOWFyqWOwHmmxMy9yTkQlEPyKZ"
    "v5ukE2vJvtRPQjO28QasWHZqpkdrXXpcFrFtFhfBxuwYRbYknbHZMU5uZ3rQm+ph4eJrmkgr+hP492N2HwvdIVjZ1mVm4j0ubnNJ"
    "iVQyzJ9vmyoGsBBKhvKmhlIKmJAFbWI2wY+LKrBcRHE1R8QBsHuX8jQ2ONOQvGgylTYbV2Qh4xnWMASZhKHKOX/F8imiWMPvU5Zp"
    "aPj1yuw3MlYM0JCas96ciUJCM9KhscYvVOKLkzn5pdqFWbzSi4EjdxIK1+TBkBe3FDYsmxyzu9py9E2jmELupWHxTHtg7Q4sFmvN"
    "iaeWXkwrHWdSkTHv975iXCh7TKQYS8IwV4/5sxydWjelHssgTwJZOhPkM+F7VnAbeUMBoQA2toolkJ+GdWf8dMqHjucDFnnTYj92"
    "nTN4Bn2GdHWaxPWOFfpe3KfIe/E5CE5VkS2XJ4JXMkVK7XAt2RVrMNWbQkk4Ko6JSR3WYg/+AbHk3iS6n0+tzoe5x/8e12LulGkW"
    "D9Ug3kMkrGlyqqsJSilMYvNf2lkOUVGGZgR3F2c6UYhfqiogpNyq9K2gKsZs5VV1oqKq7AhnaXPizeHJnMTGUFKnF7LbgoYIb8W7"
    "UXovyq19Rrd0potnwIoonMqTGx0gCBibrtOBd7FGh/1E/I/uACVIs7TlN9nl4gxPpSUwrn8cjoeD3aF61UKTq2U5bwXt4CJJOZLr"
    "U+Vl6Are5s4CXKQ0njlPKahgEozzWEhZU3MXEOasmOQUqrAYTtH0mCX5Wt1OBmQiwsxp+fc9jsdWUKW7lh39khzOrnqWuO4PCvJT"
    "dO3iS1cLkhuKSGSLZy8kbM26oBSHPOtlnTtmaOI+Lu5rl66vrps3taQ6PL+3ADKrOQ+cKfNXEPnNhYNeVtSwHrsbpWysLMEZX4e6"
    "gcGkIbDsQGm1RYGWhRJ0JZTB8JQVKo6vaWJvABtvyPkT4Vo6RLfGs8ZqsV6y1ZCVchQ43HxzmLgbwc4KyBd3I9ipdF4wR5oUK0DT"
    "lBvp4UZ6mKsmUdGr1TJHF9pKVBFbq2QRHb4yHAHWQYCpWBCmRd4YzSUFeHwy7FVxo+t0olAyJB+VWhM4Z8TvL1ZquP+GGuMLciET"
    "oI6U7HX0Ri+X+KglHyWFyRH2tWdcZ33WDfzDbMt1o3WzTlem4me6Vqiu3KDKPzvWkj7D30pduduHPjOQBaKBRRiNkTnEWX3WN/Ws"
    "9wtrqoxKXoVeN9rwcU73rOZ85ZlbMU+HUkbJpcTa4EkHlCJa3glWiNCmHKFieFd6mjgrpRElSJo1cTBRR6FEbvAemL9p3Efsf6r0"
    "ER3KAtFhXNnzI3eqToG9iAtwNyOlhOJ4pLTPPVaUcooPC2+KUpDJYahuG8pgkmOJPzN3LflVuAPix2P9IlNURABwXkeIvYnnAX40"
    "sRpHcoTLsNx1BJTr9ITpYGmQ8GzeVDKsEnpCrET94vF/RnNYmwkftBB29V3L82D1gUutwWHnz9wnjDIG5zR5tSkK0/02zyT83BJ9"
    "mGrrZjWNNpRv7MASClI60fjsR5NKmPJX/hqV5agUTKat1PoWiStzPSn8fXFX52eq5K2Q+3TqYX8/8/5oNdtmnvegWFXh6nlcJutv"
    "9ornLPhjWm8yCt8B2Y150qFDGkpc2mWwqjKMXNxux24G2qVMsN4/uf+JvIUZJUJMY4RWs9/T9dH07hN2YYf0+ELzzB/R1Qvl+q9R"
    "BmQOcJhT/uPYRZ+5f8nLjH5NPnm3KVESddlEV7rPybPvNgtr555s6DPFnPmgFLpKfUreY1+iFfOPmLlV6YoqkmvV75kXIAXo0OJQ"
    "hnUc+x/RJe1jUqF9iS4MmJ0YypFnH2uAJ80iCVmJpuczMFQHQkOkbsc+0t6Esdej6gsJ0/w95Ue690vmo32aPCClZKBoUc5MJ9PO"
    "REa9Ynq4dUiqFhmr2UrcNcEyI2CUD/mDM+cnGN0fKHDmU3JQyLz7q5nwhYP5sPC3jzAHxU/YJTHkBLcVf8Rxc48Og2S7KuuY/+RY"
    "JKFrZ6p7ldNKaNaX4rJCHpAplOiYTEBkx6SX4seIqxDpJT7gC7z4k1dmjyN5Tz29wyfRixewjL6BeMT4Siw/DiyPfaCnkUbJ8LX8"
    "xZtK5nDBMol3I0PPFaEW4ZPRQqLwu/qC96TmjaQilBYRk9HflNQdBGtgI5Dk8qdnEv7tRcQ4djqvYTle7bX28I13X8YXonUi9SAc"
    "Yt9aoeuswE2KCiv0gmcFC0hYygE+wzGdmX/YtKO5A0wIzZsem5bMdyAhVjxcXjj0mxkgocu3An/lBNGtaqVB2SIbB1awpETkrudY"
    "QZxBst1vTZxZnbki8X5Iq9A6m/GyM9TfUrJLjFE/K7SFx2lHabyET6G5II67MwtWB4RLdzX20ZfeyHjZPAjcyLnmHEZQXb0IVUTF"
    "3RYXyhGWqtREdl32XdwGSDydeCWOczVO/+/7kcoR4L2FR3hzIZ6hW7gl8OwcAp9M+8NMhvAK1vhVkkYvoX4GZLvpwOr07AqrAF9f"
    "ktg5XUIPZGCbnr7wVdNIkJj8foigXdVlZH7FrF3LioSgq2htmdZUCIpSaJWXYDCgh+N9eQMfME+UA8xNtYJN2XMAXUdmL85qJjOh"
    "mdprVQgF10+Q3TDL770vfB0pCbt0LNZC5vaMHGebcXBBv4QEOCMkgcRxIBuBuu/fiSAI6f8tExveVHQxxzVi65+tG89i7vODLqY8"
    "f3bPePYc/DUOlwuPsopG0WpvZ+fg4KB50Gn6wWzHbLVaOyw7+sZ1Dl7yD6FYy2gZnRb9g/cH7iSaw1v2i01d/Lxwwzs3caYh/mWH"
    "+fv8LDNbBhl2DtvYJjzcEg+HJjy08Q1/uHAujPyV4U+nAKy8UCgzY8ALzPbQN50bz+4kizZ7qbLtLvxvN6Nsu6jZHX0CeVOyw0c1"
    "pckQ/mdnTambntPQGlq73VJzUtrNmBM+Wgt9ThM0fNq49Z3uWXy8BY9mHx+xxWHvbJn5tHfbltkqNcTWuGW3WdEdfUA4xB0BUgHa"
    "Oovgz8AsSNS3DX3T8kC1lRXNDZzX6+22CbA8H/SNRWNo9E1j3ui3jA/iiutgUT0TRrV0TbNlmJ2hMYfyC14VmsmvOjP8lWW70a0Y"
    "JgN/36HZtlryd0NMp81OD24QA6d2eygAip4YRA1NCVNDWi+lgikhsBuD4LAlKnRbqQqmqABQL2sMhqIGvc3rwxx2Mzqht7QAOzO5"
    "ZQhJu30sInuV0+6qm2hioQCL9xILa4diYW03sBcOA892ryXAkz0iNKEl4kHrDvsKELWc1oTGp+5kr3RTrcQwJovag9T1fJ5OjoNP"
    "MBtbVbPXq4t/zfawlgFPSIx2EiDVk7s3iPe7Jzev39fgdEr/l27abCYWBXCrIfMh4xBZOuSWAW3jv1oSip7sODqnZSD90zKQ3dMy"
    "EESrp2QkvVMzkuFpGYnZPjUj6Z6akQxOD1o7NSNJYFhifwoIVq9Xy2aAtlPGnpmijMr4Oj3GQ85y6R57TK5Hu5VakPQAO824UAMb"
    "t60VrQGI0UWkVu2S+AvW5aC1vUvzEXTZUTjGYaltb9O2F/a6fZ+aCgeniCBQF+PajLgi4wlxnizgzbPnJBQs3clkgftLMvfUWroL"
    "LPp9B+RU16qHTuBOxVeUyJHzi7tMA92AgG7hRJETNPDGZdeb4RID2KEZ49wOdn9iBjOTO2vV8X/NbgaUC/YRhewLUjw3/9rE865l"
    "Tjt2OfHc7LYHpllKTlSafeLiubNrt+xhSfHcGvatYb/UnJR2n6h4bo7bU3NcaogA+lMubj4Vz5+K50/F81Mink92nf5pEM8fbhyd"
    "0zKQ/mkZyO5pGcijFM8fciS9UzOS4WkZyaMUzx9yJN1TM5LB6UFrp2YkT8Xz76Z4nr3tj148j0WQp+J5lnje+auzno87Zrdb0no+"
    "aI/NcqKs0uwTF8/t6WTo9EuK54Pp0LHKzUlp98laz8em2emUtZ5PuX/DU/H8qXj+VDw/FeL5ZOrsngbr+cOOo3NaBtI/LQPZPS0D"
    "eXTi+UOPpHdqRjI8LSN5dOL5Q4+ke2pGMjg9aO3UjOSpeP5dFM/ztv3Ri+exCPJUPM8Sz9t/fdbzjmWWt55P2v2S1nPZ7BMXz6ed"
    "SWfXKimej3eHk65Tak5Ku0/Wet5tTzO3qJ0VftB6Kp4/Fc+fiueny3ru9Met02A9f7hxdE7LQPqnZSC7p2Ugj9J6/pAj6Z2akQxP"
    "y0gepfX8IUfSPTUjGZwetHZqRvJUPP9uWs+zt/3Ri+exCPJUPM8Qz+dO4D+sgD4AStoZqgL6wNQFpGEJAX08e2T2c5C/Opm+4L20"
    "NAtC97gzLScqTkCyG59Emp1JabbXktJs1xTSbK+UNBvDU7tbB1DgSGz7gFMVObLOkHOzNmT56LQL9nRYTmFg7Q6mXTNvibOl8Sxg"
    "06Sf8SxL+un04/PVF+eLoUa18myRKVZ3dLl6OBlMd+1MyqIfV120Z8qtKyThA8NzBf9jAqt+pYPMKZD7K12gb8iBXOlxDv7KgNQB"
    "rZSaANrqYFtd3gT+h1qHBTFME5uAXyb8uNLHMi3RVq+lic0zjczSM16aVu32zHobLxfnlLfRRiSjCdq9IUeqja6KDYjkx/tD20WS"
    "dlsVeU3bHHS6GRu125b7ZGYJy7RNy1rJmoOUrqb/ADW3S8ZmBgY2U4ST+rkVqzfodO3K40Uc1BZC3S1PpjN7a6Oyip/mzrAEL3IS"
    "Ap21jjp1FqhBwp+k0X1JokkJVZ4Wd1WwmvYdczzOIr+dFPnN6LrfPVHXHRW6Jrs2sR7proFbuCBS+KU7N0XnpLjSO3/VWWycyLWt"
    "+sXApSsQ1O7bHaX78a41sft5jMe1116/bDSMV958+9o7b+DTtbcvXvpBPByNS1j4s4fmEkjeNlW80NYRN/2UXEImSXpkLMJ0YPd7"
    "5RTE4+Gwb04zSVJMkFSYj+mKJCu9oYp0Ju0x8x0rUdHMxzmMPNUyT2iCNvSRJtgNoC7DRrsPuB//2+mG8Ng36NFutxpDeGzgLvUb"
    "8K0Bz/0GPX/wAIPolpvgIElua5mDb23aLXzYxYcTLYJujOr9tRmjOhNz2i5pjGo77UG7XMofpdknb4xqTXat8qGcw65Zjn1X2n2y"
    "xqgWMBlWOQmj1bK5ufCpMeqpMeqpMerUhHIOrdMRyvkw4+icloH0T8tAdk/LQB5tKOdDjaR3akYyPC0jebShnA81ku6pGcng9KC1"
    "UzOSp8ao72ooZ9a2PwZjlBRBnhqjMsTzVeBDc07DCqKHltNNUnGrcrqubTJbW7VN40cm0fJUXmXSAduTQU5AYyz/5anod/t14oE1"
    "gUPAlroWQ00jz80ftM9m0nYiEJlsT+j425rBT9fkdWWDmuKr2+6YrWR7bSEQEexL+NDkIbQLsPa6SnudycQepjFzUmIdGj3TuAKo"
    "uQt/gH52h8YVeNMx0RBidHX00xp3JqaZhYF6SWDPmcaglTuNYcYs0ge006vlNj5U14i09Sds3DRr5aw9rXovF5Q6mnVH2/pB1s5L"
    "SNJ2KkuC7MQawp4wyfXzdKcSgZqmuvY5CvOkqlyFJDqdF76naL8LF6cNB23QLXPQBtr+E9GmxRnkzUm2NhBTyl3qTtaOo/F70G1l"
    "LC0dL1setECnE2empt3vT5Kj6ErKNFTGQestxyHPplkEeGmglm2batvt/snb7ugwrat8W391Kl+rY3WtkirfaXtqDsupfONmn3z2"
    "vqFjTrql4w/GAOTlsvfF7T5ZlW/HNM1yHg9ts91uW09Vvk9Vvk9VvqdI5csFtW9d5fuQ4+icloH0T8tAdk/LQB6hyvdhR9I7NSMZ"
    "npaRPEKV78OOpHtqRjI4PWjt1Izkqcr3O6nyzdn2x5C9T4ogT1W+qsr3+P8HqO3ydQ=="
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
