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
