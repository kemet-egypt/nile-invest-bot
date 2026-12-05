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
    "lW/Btj+G7H1SBHmq8lVVvnf+D6e+o5U="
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
