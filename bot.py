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
    def __init__(self, rows=None, lastrowid=None):
        self._rows = list(rows or [])
        self.lastrowid = lastrowid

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
        want_id = head == "INSERT" and "RETURNING" in s.upper() is False and any(
            ("INTO " + t) in s for t in _TABLES_WITH_ID
        )
        cur = self._cur()
        try:
            if want_id:
                cur.execute(s + " RETURNING id", tuple(args))
                row = cur.fetchone()
                rid = (row or {}).get("id")
                return _PGResult([row] if row else [], rid)
            cur.execute(s, tuple(args))
            rows = cur.fetchall() if cur.description else None
            return _PGResult(rows, None)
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


def q(sql, args=()):
    with _lock:
        return db().execute(sql, args).fetchall()


def one(sql, args=()):
    rows = q(sql, args)
    return rows[0] if rows else None


def x(sql, args=()):
    with _lock:
        c = db()
        cur = c.execute(sql, args)
        c.commit()
        return cur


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
    x("UPDATE users SET balance = balance + ? WHERE user_id=?", (amount, user_id))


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
    "testnet": "0x337610d27c682E347C9cD60BD4b3b107C9d34dDd",
    "mainnet": "0x55d398326f99059fF775485246999027B3197955",
}


def bsc_api_key():
    return (os.environ.get("BSCSCAN_API_KEY") or setting("bscscan_key") or "").strip()


def bsc_network():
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
        if not one("SELECT id FROM deposits WHERE status='pending' AND ABS(amount - ?) < 0.000001", (cand,)):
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
                start = max(0, (last_head or head - 900) - 5)
                pad = "0x" + "0" * 24 + addr.lower()[2:]
                logs = rpc_call("eth_getLogs", [{
                    "fromBlock": hex(start), "toBlock": "latest",
                    "address": contract, "topics": [TRANSFER_TOPIC, None, pad]}]) or []
                last_head = head
                for lg in logs:
                    if not isinstance(lg, dict):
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
                        credit_deposit(dep, txh, net)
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
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    wmin = float(cfg("withdraw_min") or 10)
    if amount < wmin:
        send(chat_id, f"الحد الأدنى للسحب {money(wmin)}" + FOOT)
        return
    if amount > float(u["balance"]):
        send(chat_id, f"الرصيد غير كافي. المتاح: {money(u['balance'])}" + FOOT)
        return
    cur = x(
        "INSERT INTO withdrawals(user_id, amount, status, ts, address) VALUES(?,?,'pending',?,?)",
        (uid, amount, time.time(), address),
    )
    wid = cur.lastrowid
    add_tx(uid, "withdraw", 0, f"طلب سحب {money(amount)} — قيد المراجعة")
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
    if approve:
        if kind == "dep":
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
            if float(u["balance"]) < float(r["amount"]):
                send(chat_id, "رصيد المستخدم أقل من المبلغ، ارفض الطلب أو عدّل رصيده الأول.")
                return
            txh = ""
            if hot_wallet_address():
                try:
                    txh = send_usdt(r["address"], float(r["amount"]))
                except Exception as e:
                    print("withdraw transfer failed:", e, flush=True)
                    return {"error": "فشل التحويل على الشبكة: " + str(e)[:120] + " — الطلب لسه معلّق، تقدر تحوّل يدويًا."}
            add_balance(r["user_id"], -r["amount"])
            x("UPDATE users SET total_withdraw = total_withdraw + ? WHERE user_id=?", (r["amount"], r["user_id"]))
            add_tx(r["user_id"], "withdraw", -r["amount"], f"سحب معتمد #{item_id}")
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
        x(f"UPDATE {table} SET status='rejected', decided=? WHERE id=?", (time.time(), item_id))
        alog(admin_id, f"رفض {'تعبئة' if kind == 'dep' else 'سحب'} #{item_id}", r["user_id"], r["amount"], "")
        notify_user(r["user_id"], "تم رفض طلب " + ("الإيداع" if kind == "dep" else "السحب") + " بقيمة " + money(r["amount"]),
                    kind, float(r["amount"]), (r["address"] if kind == "wd" else r["txid"]) or "", "rejected")
        send(r["user_id"], f"❌ <b>تم رفض الطلب #{item_id}</b> بقيمة {money(r['amount'])}." + FOOT, tabbar("me"))
        send(chat_id, f"❌ اترفض الطلب #{item_id}.", [[btn("⬅️ الطلبات", f"adm:{kind}")]])
        return {"msg": "تم الرفض"}


# ---------------------------------------------------------------- health / main


# ---------------------------------------------------------------- mini app assets
WEB = {
    'admin.html': '<!doctype html>\n<html lang="ar" dir="rtl">\n<head>\n<meta charset="utf-8">\n<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">\n<title>NILE INVEST — لوحة الإدارة</title>\n<style>\n*{box-sizing:border-box}\nbody{margin:0;font-family:-apple-system,"SF Arabic","Segoe UI",Tahoma,sans-serif;background:#12111a;color:#ece9f5;direction:rtl}\n.wrap{max-width:900px;margin:0 auto;padding:14px 14px 60px}\nheader{display:flex;align-items:center;justify-content:space-between;padding:10px 0 16px}\nheader b{font-size:17px;letter-spacing:.5px}\nheader .tag{font-size:11px;background:#2a2547;border:1px solid #4a3f7a;border-radius:20px;padding:5px 10px;color:#c9c2e6}\n.card{background:#1c1a2a;border:1px solid #2c2840;border-radius:14px;padding:14px;margin-bottom:12px}\nh2{font-size:15px;margin:0 0 10px;color:#f3cf8e;font-weight:700}\n.grid{display:grid;grid-template-columns:repeat(2,1fr);gap:10px}\n.kpi{background:#221f33;border-radius:12px;padding:12px;text-align:center}\n.kpi small{display:block;font-size:11.5px;color:#a49fc0}\n.kpi b{display:block;font-size:20px;margin-top:4px}\ninput,select,textarea{width:100%;background:#15131f;border:1px solid #332e4a;color:#ece9f5;border-radius:10px;padding:12px;font:inherit;font-size:15px;margin-bottom:9px}\nbutton{background:#3b2f6b;color:#fff;border:0;border-radius:10px;padding:12px 16px;font:inherit;font-weight:700;font-size:14px}\nbutton.pri{background:#17a2a2}\nbutton.warn{background:#b3374f}\nbutton.ghost{background:#2a2540}\n.row{display:flex;gap:8px;align-items:center}\n.row>*{flex:1}\n.list .it{display:flex;gap:10px;align-items:center;padding:10px;border-radius:10px;background:#221f33;margin-bottom:8px;font-size:13px}\n.list .it .n{width:34px;height:34px;flex:0 0 34px;border-radius:50%;background:#3b2f6b;display:grid;place-items:center;font-weight:800;font-size:12px}\n.list .it .i{flex:1;line-height:1.45}\n.list .it .i b{display:block;font-size:13.5px}\n.list .it .i small{color:#a49fc0}\n.badge{background:#b3374f;border-radius:20px;padding:2px 8px;font-size:11px}\n.tabs{display:flex;gap:6px;margin-bottom:12px;flex-wrap:wrap}\n.tabs button{flex:0 0 auto;background:#221f33;font-size:13px;padding:9px 14px}\n.tabs button.on{background:#17a2a2}\n.hide{display:none!important}\n.muted{color:#a49fc0;font-size:12px;line-height:1.6}\ntable{width:100%;border-collapse:collapse;font-size:12.5px}\nth,td{padding:7px 4px;border-bottom:1px solid #2c2840;text-align:right}\nth{color:#a49fc0;font-weight:600}\n.toast{position:fixed;left:50%;bottom:20px;transform:translateX(-50%);background:#17a2a2;color:#fff;padding:11px 16px;border-radius:10px;font-size:13px;z-index:99;display:none}\n</style>\n</head>\n<body>\n<div class="wrap">\n  <header>\n    <b>NILE INVEST — الإدارة</b>\n    <span class="tag" id="who">لوحة التحكم</span>\n  </header>\n\n  <div id="login" class="card">\n    <h2>تسجيل الدخول</h2>\n    <div class="muted" style="margin-bottom:10px">لوحة خاصة بالإدارة فقط. أدخل كلمة المرور التي أعددتها.</div>\n    <input id="pw" type="password" placeholder="كلمة المرور" autocomplete="current-password">\n    <button class="pri" id="dologin" style="width:100%">دخول</button>\n    <div class="muted" id="loginerr" style="color:#e2748b;margin-top:8px"></div>\n    <div id="setupbox" class="hide" style="margin-top:14px;border-top:1px solid #2c2840;padding-top:12px">\n      <div class="muted" style="margin-bottom:8px">لم يتم إعداد كلمة المرور بعد. عيّنها الآن.</div>\n      <input id="su-pw" type="password" placeholder="كلمة مرور جديدة (6 أحرف على الأقل)">\n      <button class="pri" id="su-go" style="width:100%">تعيين كلمة المرور</button>\n    </div>\n  </div>\n\n  <div id="app" class="hide">\n    <div class="tabs">\n      <button data-t="overview" class="on">نظرة عامة</button>\n      <button data-t="users">المستخدمين</button>\n      <button data-t="queue">الطلبات</button>\n      <button data-t="settings">الإعدادات</button>\n      <button data-t="notify">إشعار</button>\n      <button data-t="log">السجل</button>\n    </div>\n\n    <div id="t-overview">\n      <div class="card">\n        <h2>ملخص</h2>\n        <div class="grid" id="kpis"></div>\n      </div>\n    </div>\n\n    <div id="t-users" class="hide">\n      <div class="card">\n        <h2>المستخدمين</h2>\n        <input id="q" placeholder="بحث بالاسم أو اليوزر أو ID">\n        <div class="list" id="users"></div>\n      </div>\n    </div>\n\n    <div id="t-user" class="hide">\n      <div class="card">\n        <div class="row" style="margin-bottom:10px">\n          <h2 id="u-name" style="margin:0">—</h2>\n          <button class="ghost" id="u-back" style="flex:0 0 auto">رجوع</button>\n        </div>\n        <div class="grid" id="u-kpis"></div>\n        <div style="height:10px"></div>\n        <div class="row" style="margin-bottom:8px">\n          <input id="u-amt" type="number" placeholder="المبلغ" style="margin:0">\n          <input id="u-reason" placeholder="السبب (يسجل)" style="margin:0">\n        </div>\n        <div class="row" style="margin-bottom:8px">\n          <button class="pri" id="u-add">إضافة</button>\n          <button class="warn" id="u-sub">خصم</button>\n          <button class="ghost" id="u-set">تعيين</button>\n        </div>\n        <div class="row" style="margin-bottom:8px">\n          <select id="u-vip"></select>\n          <button class="ghost" id="u-vipset">تغيير المستوى</button>\n        </div>\n        <div class="row">\n          <button class="warn" id="u-block">حظر / فك حظر</button>\n        </div>\n        <div id="u-history" style="margin-top:12px"></div>\n      </div>\n    </div>\n\n    <div id="t-queue" class="hide">\n      <div class="card">\n        <h2>طلبات التعبئة (USDT BEP-20)</h2>\n        <div class="list" id="qdeps"></div>\n      </div>\n      <div class="card">\n        <h2>طلبات السحب</h2>\n        <div class="list" id="qwds"></div>\n      </div>\n    </div>\n\n    <div id="t-settings" class="hide">\n      <div class="card">\n        <h2>الهوية والألوان</h2>\n        <label class="muted">اسم البوت / العلامة</label>\n        <input id="s-brand">\n        <div class="row">\n          <div><label class="muted">لون 1</label><input id="s-a" type="color"></div>\n          <div><label class="muted">لون 2</label><input id="s-b" type="color"></div>\n        </div>\n        <label class="muted">رسالة الإعلان داخل التطبيق</label>\n        <textarea id="s-ann" rows="3"></textarea>\n        <label class="muted">عنوان استلام USDT (BEP-20)</label>\n        <input id="s-addr">\n        <label class="muted">أقل مبلغ تعبئة</label>\n        <input id="s-min" type="number">\n        <label class="muted">أقل مبلغ سحب</label>\n        <input id="s-wmin" type="number">\n        <button class="pri" id="s-save" style="width:100%">حفظ</button>\n      </div>\n      <div class="card">\n        <h2>باقات VIP</h2>\n        <div style="overflow:auto"><table id="vip-table"></table></div>\n        <button class="ghost" id="vip-save" style="width:100%;margin-top:8px">حفظ الباقات</button>\n      </div>\n      <div class="card">\n        <h2>عجلة الحظ (الجائزة / الوزن)</h2>\n        <div id="wheel-rows"></div>\n        <button class="ghost" id="wheel-add" style="margin-bottom:8px">إضافة جائزة</button>\n        <button class="pri" id="wheel-save" style="width:100%">حفظ الاحتمالات</button>\n        <div class="muted" style="margin-top:8px">الوزن نسبي: 99 يعني تقريبًا 99% من اللفات.</div>\n      </div>\n      <div class="card">\n        <h2>كلمة مرور اللوحة</h2>\n        <input id="s-pass" type="password" placeholder="كلمة مرور جديدة">\n        <button class="warn" id="s-passsave" style="width:100%">تغيير كلمة المرور</button>\n      </div>\n    </div>\n\n    <div id="t-notify" class="hide">\n      <div class="card">\n        <h2>إرسال إشعار لمستخدم</h2>\n        <input id="n-id" placeholder="Telegram ID">\n        <input id="n-text" placeholder="نص الإشعار">\n        <button class="pri" id="n-send" style="width:100%">إرسال</button>\n        <div class="muted" style="margin-top:8px">يظهر داخل التطبيق في جرس الإشعارات، ويوصل كرسالة من البوت.</div>\n      </div>\n    </div>\n\n    <div id="t-log" class="hide">\n      <div class="card">\n        <h2>سجل الإدارة</h2>\n        <table id="log-table"></table>\n      </div>\n    </div>\n  </div>\n</div>\n<div class="toast" id="toast"></div>\n<script>\nconst $ = s => document.querySelector(s);\nconst money = v => \'$\' + (+v || 0).toFixed(2);\nlet S = {vips: [], wheel: [], user: null};\nfunction toast(t) { const n = $(\'#toast\'); n.textContent = t; n.style.display = \'block\'; clearTimeout(n._t); n._t = setTimeout(() => n.style.display = \'none\', 2600); }\nasync function api(action, body) {\n  const r = await fetch(\'/api/adminx/\' + action, {method: \'POST\', headers: {\'Content-Type\': \'application/json\'}, body: JSON.stringify(body || {})});\n  const j = await r.json().catch(() => ({}));\n  if (r.status === 401) { $(\'#app\').classList.add(\'hide\'); $(\'#login\').classList.remove(\'hide\'); throw new Error(\'انتهت الجلسة\'); }\n  if (!r.ok || j.error) throw new Error(j.error || \'error\');\n  return j;\n}\n$(\'#dologin\').onclick = async () => {\n  $(\'#loginerr\').textContent = \'\';\n  try {\n    const r = await fetch(\'/api/admin/login\', {method: \'POST\', headers: {\'Content-Type\': \'application/json\'}, body: JSON.stringify({password: $(\'#pw\').value})});\n    const j = await r.json().catch(() => ({}));\n    if (!r.ok || j.error) throw new Error(j.error || \'فشل الدخول\');\n    $(\'#login\').classList.add(\'hide\'); $(\'#app\').classList.remove(\'hide\');\n    load();\n  } catch (e) { $(\'#loginerr\').textContent = e.message; }\n};\n$(\'#pw\').addEventListener(\'keydown\', e => { if (e.key === \'Enter\') $(\'#dologin\').click(); });\n\nfunction tab(name) {\n  [\'overview\',\'users\',\'queue\',\'settings\',\'notify\',\'log\',\'user\'].forEach(t => $(\'#t-\' + t).classList.add(\'hide\'));\n  $(\'#t-\' + name).classList.remove(\'hide\');\n  document.querySelectorAll(\'.tabs button\').forEach(b => b.classList.toggle(\'on\', b.dataset.t === name));\n}\ndocument.querySelectorAll(\'.tabs button\').forEach(b => b.onclick = () => { tab(b.dataset.t); paint(b.dataset.t); });\n\nasync function load() { await Promise.all([overview(), users(), queue(), settings()]); tab(\'overview\'); }\nfunction paint(t) {\n  if (t === \'overview\') overview();\n  if (t === \'users\') users($(\'#q\').value);\n  if (t === \'queue\') queue();\n  if (t === \'settings\') settings();\n  if (t === \'log\') logx();\n}\nasync function overview() {\n  const r = await api(\'overview\').catch(() => null);\n  if (!r) return;\n  $(\'#kpis\').innerHTML =\n    \'<div class="kpi"><small>مستخدمين</small><b>\' + r.users + \'</b></div>\' +\n    \'<div class="kpi"><small>إجمالي الأرصدة</small><b>\' + money(r.balance) + \'</b></div>\' +\n    \'<div class="kpi"><small>تعبئة معتمدة</small><b>\' + money(r.deposits) + \'</b></div>\' +\n    \'<div class="kpi"><small>سحب معتمد</small><b>\' + money(r.withdrawals) + \'</b></div>\' +\n    \'<div class="kpi"><small>تعبئة قيد المراجعة</small><b>\' + r.pending_dep + \'</b></div>\' +\n    \'<div class="kpi"><small>سحب قيد المراجعة</small><b>\' + r.pending_wd + \'</b></div>\';\n}\nasync function users(q) {\n  const r = await api(\'users\', {q: q || \'\'}).catch(() => null);\n  if (!r) return;\n  $(\'#users\').innerHTML = r.users.length ? \'\' : \'<div class="muted">لا نتائج</div>\';\n  r.users.forEach(u => {\n    const n = document.createElement(\'div\');\n    n.className = \'it\';\n    n.innerHTML = \'<div class="n">\' + u.vip + \'</div><div class="i"><b>\' + (u.name || \'—\') + \' @\' + (u.username || \'-\') + \' · \' + u.id + \'</b>\' +\n      \'<small>رصيد \' + money(u.balance) + \' · تعبئة \' + money(u.recharge) + \' · سحب \' + money(u.withdraw) + \' · \' + u.joined + \'</small></div>\' +\n      (u.blocked ? \'<span class="badge">موقوف</span>\' : \'\');\n    n.onclick = () => openUser(u.id);\n    $(\'#users\').appendChild(n);\n  });\n}\nlet qtm;\n$(\'#q\').oninput = e => { clearTimeout(qtm); qtm = setTimeout(() => users(e.target.value), 300); };\n\nasync function openUser(id) {\n  const r = await api(\'user\', {id}).catch(e => { toast(e.message); return null; });\n  if (!r) return;\n  S.user = r.user;\n  tab(\'user\');\n  $(\'#u-name\').textContent = (r.user.name || \'—\') + \' · \' + r.user.id;\n  $(\'#u-kpis\').innerHTML =\n    \'<div class="kpi"><small>الرصيد</small><b>\' + money(r.user.balance) + \'</b></div>\' +\n    \'<div class="kpi"><small>VIP</small><b>\' + r.user.vip + \'</b></div>\' +\n    \'<div class="kpi"><small>تعبئة</small><b>\' + money(r.user.recharge) + \'</b></div>\' +\n    \'<div class="kpi"><small>سحب</small><b>\' + money(r.user.withdraw) + \'</b></div>\';\n  $(\'#u-vip\').innerHTML = S.vips.map(v => \'<option value="\' + v.lvl + \'"\' + (v.lvl === r.user.vip ? \' selected\' : \'\') + \'>VIP\' + v.lvl + \'</option>\').join(\'\');\n  $(\'#u-history\').innerHTML = \'<h2>آخر الطلبات</h2>\' +\n    (r.deposits.map(d => \'<div class="it"><div class="i"><b>تعبئة \' + money(d.amount) + \'</b><small>\' + d.status + \' · \' + d.ts + \'</small></div></div>\').join(\'\') || \'\') +\n    (r.withdrawals.map(w => \'<div class="it"><div class="i"><b>سحب \' + money(w.amount) + \'</b><small>\' + w.status + \' · \' + w.ts + \'</small>\' +\n      (w.address ? \'<br><small style="word-break:break-all">\' + w.address + \'</small>\' : \'\') + \'</div></div>\').join(\'\') || \'\');\n}\n$(\'#u-back\').onclick = () => { tab(\'users\'); users($(\'#q\').value); };\nasync function bal(op) {\n  const amt = parseFloat($(\'#u-amt\').value);\n  if (!amt && op !== \'set\') return toast(\'أدخل مبلغ\');\n  const reason = $(\'#u-reason\').value || \'تعديل من لوحة الإدارة\';\n  try { await api(\'balance\', {id: S.user.id, op, amount: amt, reason}); toast(\'تم\'); openUser(S.user.id); }\n  catch (e) { toast(e.message); }\n}\n$(\'#u-add\').onclick = () => bal(\'add\');\n$(\'#u-sub\').onclick = () => bal(\'sub\');\n$(\'#u-set\').onclick = () => bal(\'set\');\n$(\'#u-vipset\').onclick = async () => { try { await api(\'vip\', {id: S.user.id, lvl: +$(\'#u-vip\').value}); toast(\'تم\'); openUser(S.user.id); } catch (e) { toast(e.message); } };\n$(\'#u-block\').onclick = async () => { try { await api(\'block\', {id: S.user.id}); toast(\'تم\'); openUser(S.user.id); } catch (e) { toast(e.message); } };\n\nasync function queue() {\n  for (const kind of [\'dep\', \'wd\']) {\n    const r = await api(\'queue\', {kind}).catch(() => null);\n    const box = kind === \'dep\' ? $(\'#qdeps\') : $(\'#qwds\');\n    if (!r) continue;\n    box.innerHTML = r.items.length ? \'\' : \'<div class="muted">لا طلبات معلقة</div>\';\n    r.items.forEach(it => {\n      const n = document.createElement(\'div\');\n      n.className = \'it\';\n      n.innerHTML = \'<div class="n">#\' + it.id + \'</div><div class="i"><b>\' + it.name + \' · \' + it.user_id + \'</b>\' +\n        \'<small>\' + money(it.amount) + \' · \' + it.ts + (it.txid ? \' · txid \' + it.txid : \'\') + \'</small>\' +\n        (it.address ? \'<br><small style="word-break:break-all">\' + it.address + \'</small>\' : \'\') + \'</div>\';\n      const col = document.createElement(\'div\');\n      col.style.flex = \'0 0 auto\';\n      col.style.display = \'flex\';\n      col.style.gap = \'6px\';\n      const ok = document.createElement(\'button\'); ok.className = \'pri\'; ok.textContent = \'اعتماد\';\n      ok.onclick = () => decide(kind, it.id, true);\n      const no = document.createElement(\'button\'); no.className = \'warn\'; no.textContent = \'رفض\';\n      no.onclick = () => decide(kind, it.id, false);\n      col.appendChild(ok); col.appendChild(no); n.appendChild(col);\n      box.appendChild(n);\n    });\n  }\n}\nasync function decide(kind, id, approve) {\n  try { await api(\'decide\', {kind, id, approve}); toast(approve ? \'تم الاعتماد\' : \'تم الرفض\'); queue(); overview(); }\n  catch (e) { toast(e.message); }\n}\n\nasync function settings() {\n  const r = await api(\'settings\').catch(() => null);\n  if (!r) return;\n  S.vips = r.vips; S.wheel = r.wheel;\n  $(\'#s-brand\').value = r.brand;\n  $(\'#s-a\').value = r.theme_a; $(\'#s-b\').value = r.theme_b;\n  $(\'#s-ann\').value = r.announce2;\n  $(\'#s-addr\').value = r.deposit_address;\n  $(\'#s-min\').value = r.deposit_min;\n  $(\'#s-wmin\').value = r.withdraw_min;\n  $(\'#vip-table\').innerHTML = \'<tr><th>مستوى</th><th>سعر</th><th>يومي</th><th>إجمالي</th><th>مهام</th></tr>\' +\n    r.vips.map((v, i) => \'<tr><td>VIP\' + v.lvl + \'</td>\' +\n      \'<td><input data-i="\' + i + \'" data-f="price" value="\' + v.price + \'" style="margin:0;padding:6px;font-size:12px"></td>\' +\n      \'<td><input data-i="\' + i + \'" data-f="daily" value="\' + v.daily + \'" style="margin:0;padding:6px;font-size:12px"></td>\' +\n      \'<td><input data-i="\' + i + \'" data-f="total" value="\' + v.total + \'" style="margin:0;padding:6px;font-size:12px"></td>\' +\n      \'<td><input data-i="\' + i + \'" data-f="tasks" value="\' + v.tasks + \'" style="margin:0;padding:6px;font-size:12px"></td></tr>\').join(\'\');\n  renderWheel();\n}\nfunction renderWheel() {\n  $(\'#wheel-rows\').innerHTML = S.wheel.map((w, i) =>\n    \'<div class="row" style="margin-bottom:6px"><input data-w="\' + i + \'" data-f="prize" value="\' + w.prize + \'" placeholder="الجائزة">\' +\n    \'<input data-w="\' + i + \'" data-f="weight" value="\' + w.weight + \'" placeholder="الوزن">\' +\n    \'<button class="warn" data-del="\' + i + \'" style="flex:0 0 auto">حذف</button></div>\').join(\'\');\n  document.querySelectorAll(\'[data-del]\').forEach(b => b.onclick = () => { S.wheel.splice(+b.dataset.del, 1); renderWheel(); });\n}\n$(\'#wheel-add\').onclick = () => { S.wheel.push({prize: 1, weight: 1}); renderWheel(); };\n$(\'#wheel-save\').onclick = async () => {\n  document.querySelectorAll(\'[data-w]\').forEach(inp => { S.wheel[+inp.dataset.w][inp.dataset.f] = parseFloat(inp.value) || 0; });\n  try { await api(\'settings\', {save: true, data: {wheel: S.wheel}}); toast(\'تم حفظ الاحتمالات\'); } catch (e) { toast(e.message); }\n};\n$(\'#s-save\').onclick = async () => {\n  const data = {brand: $(\'#s-brand\').value, theme_a: $(\'#s-a\').value, theme_b: $(\'#s-b\').value,\n                announce2: $(\'#s-ann\').value, deposit_address: $(\'#s-addr\').value, deposit_min: $(\'#s-min\').value, withdraw_min: $(\'#s-wmin\').value};\n  try { await api(\'settings\', {save: true, data}); toast(\'تم الحفظ\'); } catch (e) { toast(e.message); }\n};\n$(\'#vip-save\').onclick = async () => {\n  document.querySelectorAll(\'#vip-table input\').forEach(inp => { S.vips[+inp.dataset.i][inp.dataset.f] = parseFloat(inp.value) || 0; });\n  try { await api(\'settings\', {save: true, data: {vips: S.vips}}); toast(\'تم حفظ الباقات\'); } catch (e) { toast(e.message); }\n};\n$(\'#s-passsave\').onclick = async () => {\n  try { await api(\'setpass\', {password: $(\'#s-pass\').value}); toast(\'تم تغيير كلمة المرور\'); $(\'#s-pass\').value = \'\'; }\n  catch (e) { toast(e.message); }\n};\n$(\'#n-send\').onclick = async () => {\n  try { await api(\'notify\', {id: +$(\'#n-id\').value, text: $(\'#n-text\').value}); toast(\'تم الإرسال\'); $(\'#n-text\').value = \'\'; }\n  catch (e) { toast(e.message); }\n};\nasync function logx() {\n  const r = await api(\'log\').catch(() => null);\n  if (!r) return;\n  $(\'#log-table\').innerHTML = \'<tr><th>الوقت</th><th>العملية</th><th>الهدف</th><th>المبلغ</th></tr>\' +\n    r.log.map(l => \'<tr><td>\' + l.ts + \'</td><td>\' + l.action + \'</td><td>\' + (l.target || \'\') + \'</td><td>\' + (l.amount != null ? money(l.amount) : \'\') + \'</td></tr>\').join(\'\');\n}\nconst SUP = new URLSearchParams(location.search).get(\'setup\') || \'\';\nif (SUP) $(\'#setupbox\').classList.remove(\'hide\');\n$(\'#su-go\').onclick = async () => {\n  try {\n    const r = await fetch(\'/api/admin/setup\', {method: \'POST\', headers: {\'Content-Type\': \'application/json\'}, body: JSON.stringify({token: SUP, password: $(\'#su-pw\').value})});\n    const j = await r.json().catch(() => ({}));\n    if (!r.ok || j.error) throw new Error(j.error || \'فشل\');\n    $(\'#loginerr\').style.color = \'#4ec98b\';\n    $(\'#loginerr\').textContent = \'تم تعيين كلمة المرور. سجّل الدخول الآن.\';\n    $(\'#setupbox\').classList.add(\'hide\');\n  } catch (e) { $(\'#loginerr\').textContent = e.message; }\n};\n(async () => {\n  const r = await fetch(\'/api/adminx/overview\', {method: \'POST\', headers: {\'Content-Type\': \'application/json\'}, body: \'{}\'});\n  if (r.ok) { $(\'#login\').classList.add(\'hide\'); $(\'#app\').classList.remove(\'hide\'); load(); }\n})();\n</script>\n</body>\n</html>\n',
    'app.css': '*{box-sizing:border-box;-webkit-tap-highlight-color:transparent}\n:root{\n  --navy:#1d1b33; --navy2:#2a2547; --gold:#f9c65b; --gold2:#f2a13c;\n  --teal:#17a2a2; --teal2:#0d8b8b; --pink:#e878c6; --ink:#22203a;\n  --card:#fdfaf4; --muted:#6d6a85; --line:rgba(0,0,0,.08);\n  --grad-warm:linear-gradient(160deg,#f9b24d 0%,#f7a35c 38%,#ef8fbd 78%,#e888d8 100%);\n  --grad-plum:linear-gradient(160deg,#3a2b57 0%,#4a2f63 55%,#7a3f74 100%);\n}\nhtml,body{margin:0;padding:0;height:100%}\nbody{font-family:-apple-system,"SF Arabic","Segoe UI",Tahoma,"Noto Kufi Arabic",sans-serif;background:#f0eef7;color:var(--ink);direction:rtl;-webkit-font-smoothing:antialiased}\n#app{max-width:520px;margin:0 auto;min-height:100%;position:relative;padding-bottom:84px;background:var(--grad-warm);background-attachment:fixed}\n.bg-plum{background:var(--grad-plum)}\n.grid-tex{position:fixed;inset:0;pointer-events:none;opacity:.35;background-image:linear-gradient(rgba(255,255,255,.14) 1px,transparent 1px),linear-gradient(90deg,rgba(255,255,255,.14) 1px,transparent 1px);background-size:56px 56px;max-width:520px;margin:0 auto;z-index:0}\n.screen{position:relative;z-index:1;padding:0 14px 20px}\n/* header */\n.hd{display:flex;align-items:center;justify-content:space-between;padding:12px 14px 8px;position:relative;z-index:2}\n.brand{display:flex;align-items:center;gap:9px}\n.logo{width:40px;height:40px;border-radius:50%;background:#fff;object-fit:cover;box-shadow:0 2px 8px rgba(0,0,0,.12)}\n.brand b{font-size:17px;letter-spacing:.5px;color:#231f36}\n.lang{display:flex;align-items:center;gap:6px;background:var(--navy);color:#fff;border-radius:22px;padding:7px 14px;font-size:13px;border:1px solid rgba(255,255,255,.25)}\n/* hero */\n.hero{position:relative;border-radius:14px;overflow:hidden;box-shadow:0 6px 18px rgba(60,30,80,.22);background:#1b1a2b;height:186px}\n.hero img{width:100%;height:100%;object-fit:cover;display:block}\n.hero .dots{position:absolute;bottom:8px;left:0;right:0;display:flex;justify-content:center;gap:5px}\n.hero .dots i{width:5px;height:5px;border-radius:50%;background:rgba(255,255,255,.5)}\n.hero .dots i.on{width:16px;border-radius:3px;background:#fff}\n/* balance card */\n.bal{margin-top:12px;border-radius:12px;padding:16px 16px 12px;position:relative;overflow:hidden;\n background:radial-gradient(120% 90% at 85% 30%,#8b5cf6 0%,rgba(139,92,246,.55) 32%,rgba(60,40,30,0) 62%),linear-gradient(135deg,#3a2a20,#2a1f28 60%,#241c2a);\n box-shadow:0 8px 20px rgba(50,25,60,.28);color:#fff;border:1px solid rgba(255,255,255,.14)}\n.bal .lbl{font-size:15px;opacity:.92;letter-spacing:.4px}\n.bal .amt{font-size:40px;font-weight:800;margin:2px 0 10px;display:flex;align-items:baseline;gap:2px}\n.bal .amt span{font-size:26px;font-weight:700;opacity:.95}\n.bal .row{display:flex;align-items:center;justify-content:space-between}\n.bal .acc{font-size:16px;letter-spacing:1px;opacity:.95;font-weight:600}\n.chip{background:var(--navy);border:1px solid rgba(255,255,255,.3);border-radius:8px;padding:5px 12px;font-size:13px;font-weight:700}\n.bal .sep{border-top:1px dashed rgba(255,255,255,.35);margin:12px 0 8px}\n.ticker{display:flex;align-items:center;gap:8px;font-size:12.5px;line-height:1.35;overflow:hidden;height:34px}\n.ticker .ic{width:22px;height:22px;flex:0 0 22px;opacity:.9}\n.ticker .tw{overflow:hidden;flex:1;white-space:nowrap}\n.ticker .tw span{display:inline-block;padding-left:40px;animation:slide 22s linear infinite}\n@keyframes slide{from{transform:translateX(0)}to{transform:translateX(100%)}}\n/* quick actions */\n.acts{display:flex;flex-wrap:wrap;gap:10px 6px;margin-top:16px;justify-content:space-between;direction:ltr}\n.acts .act{direction:rtl}\n.act{width:23%;display:flex;flex-direction:column;align-items:center;gap:7px;background:none;border:0;padding:4px 0;color:#2a2340;font:inherit}\n.act .ci{width:56px;height:56px;border-radius:50%;background:rgba(255,255,255,.42);border:1.6px solid rgba(40,30,60,.35);display:grid;place-items:center;font-size:23px;backdrop-filter:blur(2px)}\n.act span{font-size:12.5px;font-weight:600}\n.act:active .ci{transform:scale(.94)}\n/* sections */\nh2.t{font-size:19px;font-weight:800;margin:18px 2px 10px;color:#2a2340}\n.card{background:var(--card);border-radius:12px;padding:14px;box-shadow:0 4px 14px rgba(60,30,80,.14)}\n.earn{display:flex;justify-content:space-between;gap:10px;align-items:flex-start;margin-bottom:10px}\n.earn .txt{font-size:13.5px;line-height:1.5;color:#332f47;flex:1}\n.earn .amt{color:#17a97a;font-weight:800;font-size:15px;white-space:nowrap}\n.earn button{background:var(--navy);color:#fff;border:0;border-radius:8px;padding:8px 14px;font-size:12.5px;font:inherit;margin-top:8px}\n/* vip grid */\n.vgrid{display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-top:12px}\n.vcard{background:var(--navy);border-radius:10px;overflow:hidden;box-shadow:0 5px 16px rgba(40,20,60,.28);position:relative}\n.vcard .ph{height:150px;background:#2a2740;position:relative}\n.vcard .ph img{width:100%;height:100%;object-fit:cover;display:block}\n.vcard .lock{position:absolute;inset:0;display:grid;place-items:center;background:rgba(20,16,34,.28)}\n.vcard .lock svg{width:34px;height:34px;fill:#fff;filter:drop-shadow(0 2px 4px rgba(0,0,0,.5))}\n.vcard .bd{padding:9px 10px 11px;color:#fff}\n.vcard .lv{font-size:14px;font-weight:700}\n.vcard .fl{font-size:11.5px;opacity:.7;margin-top:3px}\n.vcard .pr{font-size:17px;font-weight:800;margin-top:1px}\n.vcard .go{margin-top:9px;background:var(--teal);border-radius:6px;text-align:center;padding:8px;font-weight:800;color:#fff;font-size:15px;letter-spacing:2px}\n/* task page */\n.timer{margin:14px auto 12px;max-width:290px;text-align:center;border-radius:8px;padding:10px;background:linear-gradient(90deg,rgba(255,255,255,.55),rgba(255,255,255,.15));border:1px solid rgba(255,255,255,.5);backdrop-filter:blur(6px)}\n.timer small{display:block;font-size:13px;color:#3b3350;margin-bottom:2px}\n.timer b{font-size:26px;color:#0f8f8f;letter-spacing:1px;font-weight:800}\n.stats2{display:flex;background:rgba(40,32,64,.86);border-radius:12px;color:#fff;overflow:hidden;margin-bottom:14px}\n.stats2>div{flex:1;text-align:center;padding:12px 6px;font-size:13px}\n.stats2>div+div{border-right:1px solid rgba(255,255,255,.12)}\n.stats2 b{display:block;font-size:18px;margin-top:4px}\n.tabs{display:flex;background:#f6f2ea;border-radius:10px;overflow:hidden;margin-bottom:12px}\n.tabs button{flex:1;border:0;padding:13px;font:inherit;font-weight:700;background:var(--navy);color:#cfc9e0}\n.tabs button.on{background:var(--teal);color:#fff}\n.tcard{background:#f3efe6;border-radius:10px;padding:10px;display:flex;gap:12px;align-items:center}\n.tcard img{width:120px;height:120px;object-fit:cover;border-radius:8px;flex:0 0 120px}\n.tcard .inf{flex:1;font-size:13px;color:#4a4660}\n.tcard .inf b{display:block;font-size:15px;color:#26233c;margin-bottom:8px}\n.tcard .inf div.row2{display:flex;justify-content:flex-start;gap:22px;margin-bottom:5px;align-items:baseline}\n.tcard .inf div.row2 span{color:#8b8798;min-width:30px}\n.tcard .inf div.row2 b{font-size:14px;color:#26233c}\n.tcard .done{margin-top:8px;background:linear-gradient(90deg,#3a2a6b,#6d3fa0);color:#fff;border:0;border-radius:8px;padding:9px 22px;font:inherit;font-weight:700;float:left}\n/* team */\n.invite{background:linear-gradient(135deg,#f7d08a,#f3c977);border-radius:12px;padding:14px;position:relative;overflow:hidden}\n.invite .k{font-size:13px;color:#4a4128}\n.invite .code{display:flex;align-items:center;gap:10px;margin:4px 0 8px}\n.invite .code b{font-size:28px;font-weight:800;letter-spacing:1px;color:#26233c}\n.cp{background:#1d1b33;color:#fff;border:0;border-radius:7px;padding:7px 12px;font:inherit;font-size:12px}\n.invite .lk{font-size:12.5px;color:#3a3550;word-break:break-all;display:flex;align-items:center;gap:8px;justify-content:space-between}\n.socials{display:flex;gap:8px;margin-top:12px;flex-wrap:wrap}\n.socials i{width:34px;height:34px;border-radius:50%;background:rgba(255,255,255,.65);display:grid;place-items:center;font-style:normal;font-size:15px;font-weight:700;color:#2b2740}\n.period{display:flex;align-items:center;gap:8px;margin:16px 2px 8px;font-size:15px;font-weight:700;color:#2a2340}\n.tstats{background:rgba(45,34,58,.82);border:1px solid rgba(255,255,255,.2);border-radius:12px;padding:14px;color:#fff;display:grid;grid-template-columns:repeat(3,1fr);gap:14px 6px;text-align:center}\n.tstats small{display:block;font-size:11.5px;opacity:.8;line-height:1.3}\n.tstats b{display:block;font-size:19px;margin-top:4px}\n.lv3{display:flex;gap:9px;margin-top:12px}\n.lvl{flex:1;border-radius:12px;padding:10px 6px;text-align:center;color:#2b2640;position:relative;overflow:hidden}\n.lvl:nth-child(1){background:linear-gradient(170deg,#a8f0d0,#bdf3e0)}\n.lvl:nth-child(2){background:linear-gradient(170deg,#fbd9ea,#f7c3dc)}\n.lvl:nth-child(3){background:linear-gradient(170deg,#ffd24a,#ffb43a)}\n.lvl .med{height:34px;display:grid;place-items:center}\n.lvl .nm{font-size:13px;font-weight:800;margin:2px 0 6px}\n.lvl .st{font-size:11.5px;opacity:.85}\n.lvl .pc{font-size:17px;font-weight:800;margin-top:2px}\n/* profile */\n.phead{background:rgba(29,27,51,.92);border-radius:0 0 18px 18px;margin:0 -14px;padding:18px 18px 0;color:#fff;position:relative;overflow:hidden;min-height:180px}\n.phead .acc{font-size:26px;font-weight:800;letter-spacing:1px}\n.phead .chip{display:inline-block;margin-top:8px;background:linear-gradient(90deg,#f16bb5,#f79ad3);border:0;color:#fff}\n.phead img.art{position:absolute;left:0;bottom:0;width:52%;opacity:.95}\n.pbal{background:linear-gradient(180deg,#fbe3a8,#f8d98f);border-radius:12px;margin:-26px 4px 0;padding:14px;display:flex;box-shadow:0 6px 16px rgba(70,40,20,.2);position:relative;z-index:2}\n.pbal>div{flex:1;text-align:center}\n.pbal small{font-size:12px;color:#4a4128}\n.pbal b{display:block;font-size:22px;margin-top:4px;color:#241f14}\n/* tabs */\n.tabbar{position:fixed;bottom:0;left:0;right:0;max-width:520px;margin:0 auto;display:flex;background:rgba(255,255,255,.92);backdrop-filter:blur(10px);border-top:1px solid rgba(0,0,0,.07);z-index:20;padding-bottom:env(safe-area-inset-bottom)}\n.tabbar a{flex:1;text-align:center;padding:9px 0 8px;font-size:11.5px;color:#8b8798;text-decoration:none;font-weight:600}\n.tabbar a.on{color:#1d1b33}\n.tabbar .i{display:block;width:22px;height:22px;margin:0 auto 2px;color:#8b8798}\n.tabbar a.on .i{color:#1d1b33}\n.tabbar .i svg{width:22px;height:22px;display:block}\n/* misc */\n.pill{display:inline-block;background:var(--navy);color:#fff;border-radius:8px;padding:6px 12px;font-size:12.5px}\n.simnote{margin:16px 4px 6px;font-size:11.5px;line-height:1.5;color:#4c4560;background:rgba(255,255,255,.5);border:1px dashed rgba(60,40,80,.35);border-radius:10px;padding:10px;text-align:center}\n.modal{position:fixed;inset:0;background:rgba(20,16,34,.55);display:none;place-items:center;z-index:40;padding:18px}\n.modal.on{display:grid}\n.modal .box{background:#fffdf8;border-radius:16px;max-width:430px;width:100%;padding:18px;max-height:86vh;overflow:auto}\n.modal h3{margin:0 0 10px;font-size:17px;color:#26233c}\n.modal p{font-size:13.5px;line-height:1.65;color:#3d3853;margin:0 0 12px}\n.modal .ok{width:100%;background:var(--navy);color:#fff;border:0;border-radius:10px;padding:13px;font:inherit;font-weight:700;font-size:15px}\n.sheet{position:fixed;inset:0;background:rgba(20,16,34,.5);display:none;z-index:45;align-items:flex-end}\n.sheet.on{display:flex}\n.sheet .in{background:#fffdf8;border-radius:16px 16px 0 0;width:100%;max-width:520px;margin:0 auto;padding:18px;max-height:80vh;overflow:auto}\n.sheet h3{margin:0 0 12px;font-size:16px}\n.fld{width:100%;border:1px solid #ddd6c8;border-radius:10px;padding:13px;font:inherit;font-size:16px;background:#fff;margin-bottom:10px}\n.btn{width:100%;background:var(--navy);color:#fff;border:0;border-radius:10px;padding:14px;font:inherit;font-weight:700;font-size:15px}\n.btn.teal{background:var(--teal)}\n.btn.ghost{background:#efe9dd;color:#2b2740}\n.mrow{display:flex;justify-content:space-between;padding:11px 0;border-bottom:1px solid var(--line);font-size:13.5px}\n.mrow:last-child{border:0}\n.mrow .g{color:#17a97a;font-weight:700}\n.mrow .r{color:#d0456b;font-weight:700}\n.empty{text-align:center;color:#5c5674;font-size:13px;padding:26px 0}\n.vrow{display:flex;align-items:center;gap:10px;padding:12px;border-radius:12px;background:#fffdf8;margin-bottom:9px;box-shadow:0 3px 10px rgba(60,30,80,.1)}\n.vrow .n{width:34px;height:34px;border-radius:50%;background:var(--navy);color:#fff;display:grid;place-items:center;font-weight:800;font-size:13px;flex:0 0 34px}\n.vrow .i{flex:1;font-size:12.5px;color:#4a4660;line-height:1.4}\n.vrow .i b{display:block;font-size:14px;color:#26233c}\n.vrow button{background:var(--teal);color:#fff;border:0;border-radius:8px;padding:9px 14px;font:inherit;font-size:12.5px;font-weight:700}\n.vrow.locked{opacity:.72}\n.vrow.locked button{background:#8b8798}\n.wheelwrap{display:grid;place-items:center;margin:18px 0}\n.wheel{width:270px;height:270px;border-radius:50%;position:relative;box-shadow:0 10px 30px rgba(50,25,70,.35);transition:transform 4.2s cubic-bezier(.12,.72,.02,1)}\n.wheel .seg{position:absolute;inset:0;border-radius:50%;clip-path:polygon(50% 50%,50% 0,100% 0,100% 100%,0 100%,0 0,50% 0)}\n.wheel .hub{position:absolute;left:50%;top:50%;transform:translate(-50%,-50%);width:74px;height:74px;border-radius:50%;background:#fffdf8;border:4px solid var(--gold);display:grid;place-items:center;font-weight:800;font-size:13px;color:#26233c;z-index:3}\n.wheel .pin{position:absolute;left:50%;top:-12px;transform:translateX(-50%);font-size:26px;z-index:4}\n.screenlist{display:grid;gap:8px}\n.screenlist a{background:rgba(255,255,255,.6);border-radius:10px;padding:12px;text-decoration:none;color:#26233c;font-size:13.5px;font-weight:600;display:flex;justify-content:space-between}\n\n.wheel .wlab{position:absolute;left:50%;top:50%;margin:-9px 0 0 -26px;width:52px;text-align:center;font-size:11.5px;font-weight:800;color:#fff;text-shadow:0 1px 2px rgba(0,0,0,.45);z-index:2}\n.bell{position:relative;background:rgba(255,255,255,.55);border:1px solid rgba(40,30,60,.2);border-radius:50%;width:38px;height:38px;font-size:16px;line-height:1;display:grid;place-items:center}\n.bell .dot{position:absolute;top:-4px;left:-4px;background:#d0456b;color:#fff;border-radius:12px;font-size:10.5px;font-style:normal;padding:1px 5px;font-weight:800}\n.addrbox{display:flex;align-items:center;gap:8px;background:#f3efe6;border:1px dashed #c9bfa6;border-radius:10px;padding:10px;margin-bottom:10px;font-size:12px;word-break:break-all}\n.addrbox span{flex:1}\n\n.vcardx{background:#fdfaf4;border-radius:14px;padding:16px;margin-bottom:12px;box-shadow:0 6px 18px rgba(60,30,80,.16)}\n.vcardx.own{background:linear-gradient(150deg,#fff6e2,#ffe9c7);border:1.5px solid #f2c66d}\n.vhead{display:flex;align-items:baseline;justify-content:space-between;border-bottom:1px solid rgba(0,0,0,.08);padding-bottom:10px;margin-bottom:12px}\n.vhead .vl{font-size:22px;font-weight:800;color:#26233c}\n.vhead .vp{font-size:20px;font-weight:800;color:#0f8f8f}\n.vrows{display:grid;gap:10px;margin-bottom:14px}\n.vrows>div{display:flex;justify-content:space-between;font-size:14.5px;color:#4a4660}\n.vrows b{color:#26233c;font-size:15px}\n.vbtn{width:100%;background:var(--teal);color:#fff;border:0;border-radius:10px;padding:13px;font:inherit;font-weight:800;font-size:15px}\n.vbtn.own{background:#d8d2c4;color:#6d6a85}\n\n.back{background:rgba(255,255,255,.6);border:1px solid rgba(40,30,60,.2);border-radius:50%;width:38px;height:38px;font-size:18px;line-height:1;display:grid;place-items:center;margin-left:8px}\n.hd{gap:8px}\n.mutedline{font-size:12.5px;color:#5c5674;line-height:1.6}\n.lbl{font-size:12.5px;color:#5c5674;display:block;margin-bottom:6px}\n.doneTag{display:inline-block;margin-top:8px;background:#e3f6ec;color:#17a97a;border:1px solid #b7e6cd;border-radius:8px;padding:7px 14px;font-weight:800;font-size:12.5px}\n.notifrow{display:flex;gap:10px;align-items:flex-start;background:rgba(255,255,255,.75);border-radius:12px;padding:12px;margin-bottom:9px;box-shadow:0 3px 10px rgba(60,30,80,.1)}\n.notifrow .ni{width:34px;height:34px;flex:0 0 34px;border-radius:50%;background:var(--navy);color:#fff;display:grid;place-items:center;font-weight:800}\n.notifrow .nb{flex:1;display:flex;flex-direction:column;gap:2px;font-size:13px;color:#3d3853}\n.notifrow .nb b{font-size:14px;color:#26233c}\n.notifrow .nb small{color:#8b8798;font-size:11.5px}\n.loading{position:fixed;inset:0;background:rgba(24,18,38,.72);display:none;place-items:center;z-index:80;color:#fff;font-size:14px;gap:14px;grid-auto-flow:row;align-content:center;justify-items:center}\n.loading.on{display:grid}\n.spin{width:46px;height:46px;border-radius:50%;border:4px solid rgba(255,255,255,.25);border-top-color:#f7c65c;animation:sp 0.9s linear infinite}\n@keyframes sp{to{transform:rotate(360deg)}}\n.mbtns{display:flex;gap:8px;margin-top:6px}\n.mbtns .ok{flex:1}\n.mbtns .ok.ghost{background:#efe9dd;color:#2b2740}\n',
    'app.js': '/* NILE INVEST - Mini App (simulation). */\nconst TG = window.Telegram && window.Telegram.WebApp ? window.Telegram.WebApp : null;\nconst qs = new URLSearchParams(location.search);\nconst DEV = qs.get(\'dev\') || \'\';\nconst INIT = TG && TG.initData ? TG.initData : \'\';\nconst DEMO = qs.get(\'init\') || \'\';\nconst $ = (s, r) => (r || document).querySelector(s);\nconst el = (t, c, h) => { const n = document.createElement(t); if (c) n.className = c; if (h != null) n.innerHTML = h; return n; };\nconst money = v => \'$\' + (Math.round((+v || 0) * 100) / 100).toLocaleString(\'en-US\', {minimumFractionDigits: 2, maximumFractionDigits: 2});\nconst esc = s => String(s == null ? \'\' : s).replace(/[&<>"\']/g, c => ({\'&\':\'&amp;\',\'<\':\'&lt;\',\'>\':\'&gt;\',\'"\':\'&quot;\',"\'":\'&#39;\'}[c]));\n\nlet S = {user: null, is_admin: false, vips: [], ticker: [], tasks: null};\n\nfunction toast(t) {\n  let n = $(\'#toast\');\n  if (!n) {\n    n = el(\'div\');\n    n.id = \'toast\';\n    n.style.cssText = \'position:fixed;left:50%;bottom:96px;transform:translateX(-50%);background:rgba(25,20,40,.94);color:#fff;padding:12px 18px;border-radius:12px;font-size:13.5px;z-index:99;max-width:86%;text-align:center;line-height:1.45;box-shadow:0 8px 24px rgba(0,0,0,.3)\';\n    document.body.appendChild(n);\n  }\n  n.textContent = t; n.style.display = \'block\';\n  clearTimeout(n._t); n._t = setTimeout(() => { n.style.display = \'none\'; }, 2600);\n}\n\nasync function api(action, body) {\n  const payload = Object.assign({initData: INIT, dev: DEV, init: DEMO}, body || {});\n  const r = await fetch(\'/api/\' + action, {method: \'POST\', headers: {\'Content-Type\': \'application/json\'}, body: JSON.stringify(payload)});\n  let j = {};\n  try { j = await r.json(); } catch (e) { throw new Error(\'network\'); }\n  if (!r.ok || j.error) throw new Error(j.error || \'error\');\n  return j;\n}\n\n/* ---------- shell ---------- */\nconst IC = {\n  home: \'<svg viewBox="0 0 24 24" fill="currentColor"><path d="M12 3 2.6 11h2.7v9h5.2v-6h3v6h5.2v-9h2.7z"/></svg>\',\n  task: \'<svg viewBox="0 0 24 24" fill="currentColor" fill-rule="evenodd"><path d="M7 2h10a2 2 0 0 1 2 2v16a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2zm1.2 5.2 1.4 1.4 2.6-2.6 1.2 1.2-3.8 3.8-2.6-2.6zM8 13h8v1.8H8zm0 3.4h5.5v1.8H8z"/></svg>\',\n  team: \'<svg viewBox="0 0 24 24" fill="currentColor"><circle cx="9" cy="8" r="3.4"/><circle cx="17" cy="9.4" r="2.6"/><path d="M2.6 20c0-3.3 2.9-5.6 6.4-5.6s6.4 2.3 6.4 5.6z"/><path d="M15.4 20c0-2.3 1-4.2 2.6-5 2.2.5 3.4 2.3 3.4 5z"/></svg>\',\n  vip: \'<svg viewBox="0 0 24 24" fill="currentColor"><path d="M2 7l4.4 3.2L12 3l5.6 7.2L22 7l-2.2 11H4.2z"/></svg>\',\n  me: \'<svg viewBox="0 0 24 24" fill="currentColor"><circle cx="12" cy="8" r="4"/><path d="M3.6 21c0-4 3.8-6.6 8.4-6.6s8.4 2.6 8.4 6.6z"/></svg>\'\n};\nconst MEDAL = \'<svg viewBox="0 0 24 24" width="34" height="34"><path d="M8 2h3l1.6 5H8.4z" fill="#e2603f"/><path d="M13 2h3l-.4 5h-4.2z" fill="#c94b2c"/><circle cx="12" cy="15" r="7" fill="#f3c14a" stroke="#c99a2a" stroke-width="1.6"/><path d="M12 10.4l1.5 3 3.3.4-2.4 2.3.6 3.3-3-1.7-3 1.7.6-3.3L7.2 13.8l3.3-.4z" fill="#fff8e2"/></svg>\';\nconst TABS = [[\'home\',\'بيت\',\'home\'],[\'task\',\'مهمة\',\'task\'],[\'team\',\'فريق\',\'team\'],[\'vip\',\'كبار الشخصيات\',\'vip\'],[\'me\',\'أنا\',\'me\']];\n\nfunction header(back) {\n  const h = el(\'div\', \'hd\');\n  const brand = S.brand || \'NILE INVEST\';\n  const unread = S.unread || 0;\n  h.innerHTML = \'<div class="brand"><img class="logo" src="/static/img/logo.svg" alt=""><b>\' + esc(brand) + \'</b></div>\' +\n    \'<div style="display:flex;align-items:center;gap:8px">\' +\n    \'<button class="bell" id="bell">\\u{1F514}\' + (unread ? \'<i class="dot">\' + unread + \'</i>\' : \'\') + \'</button>\' +\n    \'<div class="lang">\\u{1F310} عربي</div></div>\';\n  const b = h.querySelector(\'#bell\');\n  if (b) b.onclick = () => { location.hash = \'#/notifs\'; };\n  if (back) {\n    const bk = el(\'button\', \'back\', \'\\u2190\');\n    bk.onclick = () => { if (history.length > 1) history.back(); else location.hash = \'#/home\'; };\n    h.insertBefore(bk, h.firstChild);\n  }\n  return h;\n}\n\nfunction notifsPage() {\n  const wrap = el(\'div\');\n  wrap.appendChild(el(\'h2\', \'t\', \'الإشعارات\'));\n  const box = el(\'div\', \'screenlist\');\n  box.id = \'nlist\';\n  box.innerHTML = \'<div class="empty">جاري التحميل…</div>\';\n  wrap.appendChild(box);\n  api(\'notifs\').then(r => {\n    S.notifs = r.items || [];\n    S.unread = 0;\n    const n = $(\'#nlist\'); if (!n) return;\n    n.innerHTML = \'\';\n    if (!S.notifs.length) { n.innerHTML = \'<div class="empty">لا إشعارات بعد</div>\'; return; }\n    S.notifs.forEach((it, idx) => {\n      const title = it.kind === \'dep\' ? \'إيداع ناجح\' : (it.kind === \'wd\' ? \'سحب ناجح\' : \'إشعار\');\n      const row = el(\'div\', \'notifrow\');\n      row.innerHTML = \'<div class="ni">\' + (it.kind === \'dep\' ? \'\\u2193\' : (it.kind === \'wd\' ? \'\\u2191\' : \'\\u2022\')) + \'</div>\' +\n        \'<div class="nb"><b>\' + title + (it.status === \'rejected\' ? \' (مرفوض)\' : \'\') + \'</b>\' +\n        \'<span>\' + esc(it.text) + \'</span><small>\' + esc(it.ts) + \'</small></div>\';\n      row.onclick = () => { S.notifSel = idx; location.hash = \'#/notif\'; };\n      n.appendChild(row);\n    });\n  }).catch(e => { const n = $(\'#nlist\'); if (n) n.innerHTML = \'<div class="empty">\' + esc(e.message) + \'</div>\'; });\n  return wrap;\n}\n\nfunction notifPage() {\n  const it = (S.notifs || [])[S.notifSel || 0] || {};\n  const wrap = el(\'div\');\n  wrap.appendChild(el(\'h2\', \'t\', it.kind === \'dep\' ? \'تفاصيل الإيداع\' : (it.kind === \'wd\' ? \'تفاصيل السحب\' : \'تفاصيل الإشعار\')));\n  const card = el(\'div\', \'card\');\n  card.innerHTML = \'<div class="mrow"><span>المبلغ</span><b>\' + money(it.amount || 0) + \'</b></div>\' +\n    \'<div class="mrow"><span>الحالة</span><b>\' + (it.status === \'approved\' ? \'مقبول\' : (it.status === \'rejected\' ? \'مرفوض\' : \'قيد المراجعة\')) + \'</b></div>\' +\n    \'<div class="mrow"><span>التاريخ</span><b>\' + esc(it.ts || \'\') + \'</b></div>\' +\n    (it.ref ? \'<div class="mrow"><span>\' + (it.kind === \'wd\' ? \'العنوان\' : \'txid\') + \'</span><b style="word-break:break-all;font-size:11.5px">\' + esc(it.ref) + \'</b></div>\' : \'\') +\n    \'<div class="mrow"><span>النص</span><b style="font-weight:400">\' + esc(it.text || \'\') + \'</b></div>\';\n  wrap.appendChild(card);\n  return wrap;\n}\n\nfunction txPage() {\n  const wrap = el(\'div\');\n  wrap.appendChild(el(\'h2\', \'t\', \'السجلات المالية\'));\n  const box = el(\'div\', \'card\');\n  box.id = \'txlist\';\n  box.innerHTML = \'<div class="empty">جاري التحميل…</div>\';\n  wrap.appendChild(box);\n  api(\'txs\').then(r => {\n    const n = $(\'#txlist\'); if (!n) return;\n    if (!r.items.length) { n.innerHTML = \'<div class="empty">لا توجد حركات بعد</div>\'; return; }\n    n.innerHTML = r.items.map(t => {\n      const lbl = {deposit: \'إيداع\', withdraw: \'سحب\', task: \'مهمة\', vip: \'ترقية VIP\', wheel: \'عجلة الحظ\', ref: \'عمولة إحالة\'}[t.kind] || t.kind;\n      return \'<div class="mrow"><span><b>\' + lbl + \'</b><br><small style="color:#8b8798">\' + esc(t.note || \'\') + \' - \' + esc(t.ts) + \'</small></span>\' +\n        \'<b class="\' + (t.amount >= 0 ? \'g\' : \'r\') + \'">\' + (t.amount >= 0 ? \'+\' : \'\') + money(t.amount) + \'</b></div>\';\n    }).join(\'\');\n  }).catch(e => { const n = $(\'#txlist\'); if (n) n.innerHTML = \'<div class="empty">\' + esc(e.message) + \'</div>\'; });\n  return wrap;\n}\n\n/* ---------- home ---------- */\nfunction homeScreen() {\n  const u = S.user;\n  const wrap = el(\'div\');\n  const hero = el(\'div\', \'hero\');\n  hero.innerHTML = \'<img src="/static/img/hero.svg?v=9" alt=""><div class="dots"><i class="on"></i><i></i><i></i><i></i></div>\';\n  wrap.appendChild(hero);\n\n  const bal = el(\'div\', \'bal\');\n  bal.innerHTML =\n    \'<div class="lbl">balance</div>\' +\n    \'<div class="amt"><span>$</span>\' + (+u.balance).toLocaleString(\'en-US\', {minimumFractionDigits: 0, maximumFractionDigits: 2}) + \'</div>\' +\n    \'<div class="row"><div class="acc">\' + esc(u.acc) + \'</div><div class="chip">VIP\' + u.vip + \'</div></div>\' +\n    \'<div class="sep"></div>\' +\n    \'<div class="ticker"><span class="ic">📢</span><div class="tw"><span>\' + S.ticker.map(esc).join(\' &nbsp;•&nbsp; \') + \'</span></div></div>\';\n  wrap.appendChild(bal);\n\n  const acts = el(\'div\', \'acts\');\n  const items = [[\'تعبئة رصيد\',\'💲\', () => { location.hash = \'#/dep\'; }], [\'يسحب\',\'💵\', () => { location.hash = \'#/wd\'; }],\n    [\'برنامج\',\'⬇️\', () => { location.hash = \'#/program\'; }], [\'الشركة\',\'🏢\', () => { location.hash = \'#/company\'; }],\n    [\'قائمة الأعضاء\',\'👥\', () => { location.hash = \'#/members\'; }], [\'عجلة الحظ\',\'🎁\', () => { location.hash = \'#/wheel\'; }]];\n  items.forEach(it => {\n    const b = el(\'button\', \'act\', \'<div class="ci">\' + it[1] + \'</div><span>\' + it[0] + \'</span>\');\n    b.onclick = it[2]; acts.appendChild(b);\n  });\n  wrap.appendChild(acts);\n  return wrap;\n}\n\n/* ---------- activities ---------- */\nfunction actScreen() {\n  const wrap = el(\'div\');\n  wrap.appendChild(el(\'h2\', \'t\', \'الأنشطة\'));\n  const rows = [\n    [\'+23.00 USDT\', \'ب تمت دعوة <b>33</b> عضوًا من المستوى A مجانًا VIP2 نجاح للترقية إلى.\'],\n    [\'+75.00 USDT\', \'نجحت في دعوة <b>4</b> أعضاء من المستوى A لإكمال عملية إعادة الشحن الصالحة، وسيتم توقيتك إلى VIP3 مجانًا.\'],\n    [\'+283.00 USDT\', \'أكملت <b>10</b> مهام بيع اليوم - تم إضافة عمولتك إلى المحفظة.\']\n  ];\n  rows.forEach(r => {\n    const c = el(\'div\', \'card earn\');\n    c.innerHTML = \'<div class="txt">\' + r[1] + \'</div><div class="amt">\' + r[0] + \'</div>\';\n    const b = el(\'button\', \'\', \'عرض المهام\');\n    b.onclick = () => { location.hash = \'#/hall\'; };\n    c.appendChild(b);\n    wrap.appendChild(c);\n  });\n  wrap.appendChild(el(\'h2\', \'t\', \'قاعة المهام\'));\n  wrap.appendChild(hallGrid());\n  return wrap;\n}\n\nfunction hallGrid() {\n  const g = el(\'div\', \'vgrid\');\n  S.vips.forEach(v => {\n    const unlocked = S.user.vip >= v.lvl;\n    const c = el(\'div\', \'vcard\');\n    c.innerHTML = \'<div class="ph"><img src="/static/img/w\' + (v.lvl % 5) + \'.svg" alt="">\' +\n      (unlocked ? \'\' : \'<div class="lock"><svg viewBox="0 0 24 24"><path d="M12 2a5 5 0 0 0-5 5v3H5v12h14V10h-2V7a5 5 0 0 0-5-5zm-3 8V7a3 3 0 1 1 6 0v3H9z"/></svg></div>\') + \'</div>\' +\n      \'<div class="bd"><div class="lv">VIP\' + v.lvl + \'</div><div class="fl">فتح المبلغ:</div><div class="pr">\' + money(v.price) + \'</div>\' +\n      \'<div class="go">&raquo;</div></div>\';\n    c.querySelector(\'.go\').onclick = () => { location.hash = unlocked ? \'#/task\' : \'#/vip\'; };\n    g.appendChild(c);\n  });\n  return g;\n}\n\n/* ---------- task ---------- */\nfunction taskScreen() {\n  const wrap = el(\'div\');\n  const t = S.tasks || {today: [], done: [], left: 0, all: 0};\n  const box = el(\'div\', \'timer\');\n  box.innerHTML = \'<small>إعادة تعيين المهمة</small><b id="cd">--:--:--</b>\';\n  wrap.appendChild(box);\n  const s2 = el(\'div\', \'stats2\');\n  s2.innerHTML = \'<div>المهام المتبقية اليوم<b>\' + t.left + \'</b></div><div>جميع المهام لهذا اليوم<b>\' + t.all + \'</b></div>\';\n  wrap.appendChild(s2);\n\n  const card = el(\'div\', \'card\');\n  const tabs = el(\'div\', \'tabs\', \'<button class="on">في تَقدّم</button><button>مكتمل</button>\');\n  card.appendChild(tabs);\n  const body = el(\'div\');\n  card.appendChild(body);\n  const paint = which => {\n    body.innerHTML = \'\';\n    const list = which === 0 ? t.today : t.done;\n    if (!list.length) { body.appendChild(el(\'div\', \'empty\', which === 0 ? \'لا توجد مهام متاحة الآن\' : \'لم تكمل أي مهمة بعد\')); return; }\n    list.forEach(tk => {\n      const c = el(\'div\', \'tcard\');\n      c.innerHTML = \'<img src="/static/img/w\' + (tk.id % 5) + \'.svg" alt="">\' +\n        \'<div class="inf"><b>NILE INVEST</b><div class="row2"><span>سعر</span><b>\' + (+tk.price).toFixed(2) + \'</b></div>\' +\n        \'<div class="row2"><span>دخل</span><b>\' + (+tk.income).toFixed(2) + \'</b></div>\' +\n        (which === 0 ? \'<button class="done">لإكمال</button>\' : \'<div class="doneTag">تمت بنجاح \\u2713</div>\') + \'</div>\';\n      const b = c.querySelector(\'.done\');\n      if (b) b.onclick = async () => {\n        b.disabled = true;\n        b.textContent = \'...\';\n        const ld = el(\'div\', \'loading on\');\n        ld.innerHTML = \'<div class="spin"></div><div>جاري التحميل...</div>\';\n        document.body.appendChild(ld);\n        try {\n          const r = await api(\'task/complete\', {id: tk.id});\n          ld.remove();\n          await load();\n          renderFor(\'task\');\n          modalCard(\'<h3>تمت المهمة</h3><p>\' + esc(r.msg || \'تم إضافة العمولة إلى رصيدك\') + \'</p>\', [[\'تمام\', null]]);\n        } catch (e) {\n          ld.remove();\n          b.disabled = false;\n          b.textContent = \'لإكمال\';\n          modalCard(\'<h3>تعذر إتمام المهمة</h3><p>\' + esc(e.message) + \'</p>\');\n        }\n      };\n      body.appendChild(c);\n    });\n  };\n  tabs.children[0].onclick = () => { tabs.children[0].classList.add(\'on\'); tabs.children[1].classList.remove(\'on\'); paint(0); };\n  tabs.children[1].onclick = () => { tabs.children[1].classList.add(\'on\'); tabs.children[0].classList.remove(\'on\'); paint(1); };\n  paint(0);\n  wrap.appendChild(card);\n  tick();\n  return wrap;\n}\n\nfunction tick() {\n  const target = Date.now() + ((S.tasks && S.tasks.reset_in) || 0) * 1000;\n  const upd = () => {\n    const n = $(\'#cd\'); if (!n) return;\n    let s = Math.max(0, Math.floor((target - Date.now()) / 1000));\n    const h = String(Math.floor(s / 3600)).padStart(2, \'0\');\n    const m = String(Math.floor(s % 3600 / 60)).padStart(2, \'0\');\n    const ss = String(s % 60).padStart(2, \'0\');\n    n.textContent = h + \':\' + m + \':\' + ss;\n    if (s <= 0) {\n      clearInterval(window._cd);\n      load().then(() => renderFor(\'task\')).catch(() => {});\n    }\n  };\n  upd(); clearInterval(window._cd); window._cd = setInterval(upd, 1000);\n}\n\n/* ---------- team ---------- */\nfunction teamScreen() {\n  const u = S.user, wrap = el(\'div\');\n  const inv = el(\'div\', \'invite\');\n  const link = \'https://t.me/nileinvest_bot?start=ref_\' + u.ref_code;\n  inv.innerHTML = \'<div class="k">شعبة الدعوة :</div><div class="code"><b>\' + esc(u.ref_code) + \'</b><button class="cp">>>ينسخ</button></div>\' +\n    \'<div class="lk"><span>شارك رابط الإحالة الخاص بك وابدأ في الربح</span></div>\' +\n    \'<div class="lk"><span style="flex:1">\' + esc(link) + \'</span><button class="cp">>>ينسخ</button></div>\' +\n    \'<div class="socials"><i>X</i><i>f</i><i>&#9992;</i><i>in</i><i>&#9673;</i><i>&#9678;</i><i>&#9834;</i><i>&#128101;</i></div>\';\n  const cps = inv.querySelectorAll(\'.cp\');\n  cps[0].onclick = () => copy(u.ref_code);\n  cps[1].onclick = () => copy(link);\n  inv.querySelectorAll(\'.socials i\').forEach((n, i) => {\n    n.onclick = () => {\n      const txt = \'انضم إلى NILE INVEST معي - نسخة محاكاة: \' + link;\n      if (i === 2 && TG) TG.openTelegramLink(\'https://t.me/share/url?url=\' + encodeURIComponent(link) + \'&text=\' + encodeURIComponent(txt));\n      else copy(txt);\n    };\n  });\n  wrap.appendChild(inv);\n  wrap.appendChild(el(\'div\', \'period\', \'📅 فترة الاختيار\'));\n  const st = el(\'div\', \'tstats\');\n  st.innerHTML = \'<div><small>انسحاب الفريق</small><b>\' + money(u.team_withdraw) + \'</b></div>\' +\n    \'<div><small>إعادة شحن الفريق</small><b>\' + money(u.team_recharge) + \'</b></div>\' +\n    \'<div><small>حجم الفريق</small><b>\' + u.team_size + \'</b></div>\' +\n    \'<div><small>الانسحاب الأول</small><b>\' + u.first_withdraw + \'</b></div>\' +\n    \'<div><small>إعادة الشحن لأول مرة</small><b>\' + u.first_recharge + \'</b></div>\' +\n    \'<div><small>فريق جديد</small><b>\' + u.team_new + \'</b></div>\';\n  wrap.appendChild(st);\n  const lv = el(\'div\', \'lv3\');\n  [[\'1\', \'10%\'], [\'2\', \'3%\'], [\'3\', \'1%\']].forEach(p => {\n    const d = el(\'div\', \'lvl\');\n    d.innerHTML = \'<div class="med">\' + MEDAL + \'</div><div class="nm">مستوى \' + p[0] + \'</div><div class="st">يسجل/صالح</div>\' +\n      \'<div style="font-weight:800;font-size:15px">0/0</div>\' +\n      \'<div class="st" style="margin-top:6px">نسبة العمولة</div><div class="pc">\' + p[1] + \'</div>\';\n    lv.appendChild(d);\n  });\n  wrap.appendChild(lv);\n  if (u.team && u.team.length) {\n    wrap.appendChild(el(\'h2\', \'t\', \'أعضاء فريقي (\' + u.team.length + \')\'));\n    const list = el(\'div\', \'screenlist\');\n    u.team.forEach(m => {\n      const r = el(\'div\', \'vrow\');\n      r.innerHTML = \'<div class="n">\' + m.vip + \'</div><div class="i"><b>\' + esc(m.name) + \'</b>\' +\n        \'VIP\' + m.vip + \' - انضم \' + esc(m.joined) + \' - شحن \' + money(m.recharge) + \'</div>\';\n      list.appendChild(r);\n    });\n    wrap.appendChild(list);\n  }\n  return wrap;\n}\n\n/* ---------- vip ---------- */\nfunction vipScreen() {\n  const u = S.user, wrap = el(\'div\');\n  wrap.appendChild(el(\'h2\', \'t\', \'كبار الشخصيات\'));\n  const head = el(\'div\', \'card\');\n  head.innerHTML = \'<div style="display:flex;justify-content:space-between;align-items:center">\' +\n    \'<div><div style="font-size:13px;color:#6d6a85">مستواك الحالي</div><div style="font-size:22px;font-weight:800;color:#26233c">VIP\' + u.vip + \'</div></div>\' +\n    \'<div class="pill">سجل الترقية</div></div>\' +\n    \'<div style="font-size:12.5px;color:#5c5674;margin-top:8px">الرصيد الحالي \' + money(u.balance) + \' - إجمالي الأرباح \' + money(u.total_profit) + \'</div>\';\n  wrap.appendChild(head);\n  S.vips.forEach(v => {\n    const owned = u.vip >= v.lvl;\n    const c = el(\'div\', \'vcardx\' + (owned ? \' own\' : \'\'));\n    c.innerHTML = \'<div class="vhead"><div class="vl">VIP\' + v.lvl + \'</div><div class="vp">\' + money(v.price) + \'</div></div>\' +\n      \'<div class="vrows">\' +\n      \'<div><span>الدخل اليومي</span><b>\' + money(v.daily) + \'</b></div>\' +\n      \'<div><span>إجمالي الربح</span><b>\' + money(v.total) + \'</b></div>\' +\n      \'<div><span>عدد المهام</span><b>\' + v.tasks + \'</b></div>\' +\n      \'</div>\' +\n      \'<button class="vbtn\' + (owned ? \' own\' : \'\') + \'">\' + (owned ? \'مفتوح\' : \'افتح الآن\') + \'</button>\';\n    const b = c.querySelector(\'.vbtn\');\n    if (owned) b.disabled = true; else b.onclick = () => buyVip(v);\n    wrap.appendChild(c);\n  });\n  return wrap;\n}\n\nfunction modalCard(html, buttons) {\n  const m = el(\'div\', \'modal on\');\n  m.innerHTML = \'<div class="box">\' + html + \'<div class="mbtns"></div></div>\';\n  const bb = m.querySelector(\'.mbtns\');\n  (buttons || [[\'تمام\', null]]).forEach(p => {\n    const b = el(\'button\', p[1] ? \'ok\' : \'ok ghost\', p[0]);\n    b.onclick = () => { m.remove(); if (p[1]) p[1](); };\n    bb.appendChild(b);\n  });\n  document.body.appendChild(m);\n  return m;\n}\n\nfunction buyVip(v) {\n  const u = S.user;\n  const need = Math.max(0, (+v.price) - (+u.balance));\n  if (need > 0) {\n    modalCard(\'<h3>الرصيد غير كافٍ</h3><p>سعر VIP\' + v.lvl + \' هو \' + money(v.price) + \' ورصيدك \' + money(u.balance) +\n      \'. ينقصك \' + money(need) + \'.</p>\', [[\'إيداع\', () => { location.hash = \'#/dep\'; }], [\'إلغاء\', null]]);\n    return;\n  }\n  modalCard(\'<h3>هل أنت متأكد؟</h3><p>فتح VIP\' + v.lvl + \' مقابل \' + money(v.price) + \' من رصيدك.</p>\',\n    [[\'تأكيد\', async () => {\n      const m = el(\'div\', \'loading on\');\n      m.innerHTML = \'<div class="spin"></div><div>جاري التحميل...</div>\';\n      document.body.appendChild(m);\n      try {\n        const r = await api(\'vip\', {lvl: v.lvl});\n        m.remove();\n        await load();\n        modalCard(\'<h3>تم</h3><p>\' + esc(r.msg || \'تم فتح الباقة\') + \'</p>\', [[\'تمام\', () => { location.hash = \'#/vip\'; renderFor(\'vip\'); }]]);\n      } catch (e) { m.remove(); modalCard(\'<h3>تعذر الفتح</h3><p>\' + esc(e.message) + \'</p>\'); }\n    }], [\'إلغاء\', null]]);\n}\n\n/* ---------- me ---------- */\nfunction meScreen() {\n  const u = S.user, wrap = el(\'div\');\n  const head = el(\'div\', \'phead\');\n  head.innerHTML = \'<img class="art" src="/static/img/profile-art.svg" alt="">\' +\n    \'<div class="acc">\' + esc(u.acc) + \'</div><div class="chip">VIP\' + u.vip + \'</div>\';\n  wrap.appendChild(head);\n  const pb = el(\'div\', \'pbal\');\n  pb.innerHTML = \'<div><small>الرصيد الإجمالي (USDT)</small><b>\' + (+u.balance).toFixed(2) + \'</b></div>\' +\n    \'<div><small>مبلغ الشحن (USDT)</small><b>\' + (+u.recharge).toFixed(2) + \'</b></div>\';\n  wrap.appendChild(pb);\n  const acts = el(\'div\', \'acts\');\n  const items = [[\'تعبئة رصيد\',\'💲\', () => { location.hash = \'#/dep\'; }], [\'يسحب\',\'💵\', () => { location.hash = \'#/wd\'; }],\n    [\'حساب\',\'🏦\', () => { location.hash = \'#/account\'; }], [\'السجلات المالية\',\'📈\', () => { location.hash = \'#/tx\'; }],\n    [\'تغيير كلمة المرور\',\'🔒\', () => { location.hash = \'#/passwd\'; }]];\n  items.forEach(it => {\n    const b = el(\'button\', \'act\', \'<div class="ci">\' + it[1] + \'</div><span>\' + it[0] + \'</span>\');\n    b.onclick = it[2]; acts.appendChild(b);\n  });\n  if (S.is_admin) {\n    const b = el(\'button\', \'act\', \'<div class="ci">🛡️</div><span>الإدارة</span>\');\n    b.onclick = () => { location.hash = \'#/admin\'; };\n    acts.appendChild(b);\n  }\n  wrap.appendChild(acts);\n  return wrap;\n}\n\n/* ---------- wheel / members ---------- */\nfunction wheelScreen() {\n  const wrap = el(\'div\');\n  wrap.appendChild(el(\'h2\', \'t\', \'عجلة الحظ\'));\n  const w = el(\'div\', \'wheelwrap\');\n  const srcP = (S.wheelPrizes && S.wheelPrizes.length) ? S.wheelPrizes : [1, 2, 3];\n  const prizes = srcP.map(p => \'$\' + (+p).toFixed(2));\n  const seg = prizes.length;\n  const grad = prizes.map((p, i) => {\n    const a = i * (360 / seg), b = a + (360 / seg);\n    return (i % 2 ? \'#2a2547\' : \'#f2a13c\') + \' \' + a + \'deg \' + b + \'deg\';\n  }).join(\',\');\n  const wheel = el(\'div\', \'wheel\');\n  wheel.style.background = \'conic-gradient(\' + grad + \')\';\n  let labels = \'<div class="pin">&#9660;</div>\';\n  prizes.forEach((p, i) => {\n    const a = i * (360 / seg) + (180 / seg);\n    labels += \'<div class="wlab" style="transform:rotate(\' + a + \'deg) translateY(-96px) rotate(\' + (-a) + \'deg)">\' + p + \'</div>\';\n  });\n  wheel.innerHTML = labels + \'<div class="hub">ابدأ</div>\';\n  w.appendChild(wheel);\n  wrap.appendChild(w);\n  const b = el(\'button\', \'btn teal\', \'أدر العجلة\');\n  b.onclick = async () => {\n    b.disabled = true;\n    try {\n      const r = await api(\'wheel\');\n      const idx = Math.max(0, prizes.indexOf(\'$\' + (+r.prize).toFixed(2)));\n      const turn = 360 * 5 + (360 - idx * (360 / seg) - (180 / seg));\n      wheel.style.transform = \'rotate(\' + turn + \'deg)\';\n      setTimeout(async () => { toast(r.msg || \'مبروك!\'); await load(); go(\'wheel\'); }, 4300);\n    } catch (e) { toast(e.message); b.disabled = false; }\n  };\n  wrap.appendChild(b);\n  wrap.appendChild(el(\'div\', \'card\', \'<div style="font-size:12.5px;line-height:1.6;color:#4a4660">دورة واحدة كل 24 ساعة. الجوائز تُضاف إلى رصيد المحاكاة فقط.</div>\'));\n  return wrap;\n}\n\nfunction membersScreen() {\n  const wrap = el(\'div\');\n  wrap.appendChild(el(\'h2\', \'t\', \'قائمة الأعضاء\'));\n  const list = el(\'div\', \'screenlist\');\n  list.id = \'mlist\';\n  list.innerHTML = \'<div class="empty">جاري التحميل…</div>\';\n  wrap.appendChild(list);\n  api(\'members\').then(r => {\n    const n = $(\'#mlist\'); if (!n) return;\n    n.innerHTML = \'\';\n    if (!r.members.length) { n.innerHTML = \'<div class="empty">لا يوجد أعضاء بعد</div>\'; return; }\n    r.members.forEach(m => {\n      const a = el(\'div\', \'vrow\');\n      a.innerHTML = \'<div class="n">\' + (m.vip || 0) + \'</div><div class="i"><b>\' + esc(m.name) + \'</b>\' +\n        \'VIP\' + m.vip + \' - انضم \' + esc(m.joined) + \'</div>\';\n      n.appendChild(a);\n    });\n  }).catch(e => { const n = $(\'#mlist\'); if (n) n.innerHTML = \'<div class="empty">\' + esc(e.message) + \'</div>\'; });\n  return wrap;\n}\n\n/* ---------- sheets ---------- */\nfunction openSheet(node) {\n  let sh = $(\'#sheet\');\n  if (!sh) {\n    sh = el(\'div\', \'sheet\'); sh.id = \'sheet\'; sh.innerHTML = \'<div class="in"></div>\';\n    document.body.appendChild(sh);\n    sh.onclick = e => { if (e.target === sh) sh.classList.remove(\'on\'); };\n  }\n  const inn = sh.querySelector(\'.in\');\n  inn.innerHTML = \'\'; inn.appendChild(node); sh.classList.add(\'on\');\n}\nfunction closeSheet() { const sh = $(\'#sheet\'); if (sh) sh.classList.remove(\'on\'); }\n\nfunction depositPage() {\n  const b = el(\'div\');\n  const raw = String(S.deposit_address || \'\').trim();\n  const addr = (!raw || /^0x0{20,}$/i.test(raw)) ? \'\' : raw;\n  const hasAddr = addr.length >= 20;\n  b.innerHTML = \'<h2 class="t">تعبئة رصيد</h2>\' +\n    (hasAddr\n      ? \'<div class="card"><div class="mutedline">USDT على شبكة BEP-20 فقط. اضغط إرسال الطلب ليظهر لك المبلغ بالضبط، ثم حوّل نفس المبلغ إلى العنوان التالي.</div>\' +\n        \'<div class="addrbox"><span>\' + esc(addr) + \'</span><button class="cp">ينسخ</button></div></div>\'\n      : \'<div class="card"><div class="mutedline" style="color:#b4442a;font-weight:700">لم يتم ضبط عنوان المحفظة بعد. لا ترسل أي مبلغ الآن، وسيظهر العنوان هنا بعد ضبطه من الإدارة.</div></div>\') +\n    \'<div class="card">\' +\n    \'<label class="lbl">المبلغ بالدولار (الحد الأدنى \' + (S.deposit_min || 10) + \')</label>\' +\n    \'</div>\';\n  const card = el(\'div\', \'card\');\n  const amt = el(\'input\', \'fld\'); amt.type = \'number\'; amt.step = \'0.01\'; amt.inputMode = \'decimal\'; amt.placeholder = \'المبلغ\';\n  const tx = { value: \'\' };\n  const go = el(\'button\', \'btn\', \'إرسال الطلب\');\n  card.appendChild(amt); card.appendChild(go);\n  b.appendChild(card);\n  const cp = b.querySelector(\'.cp\');\n  if (cp) cp.onclick = () => copy(addr);\n  if (!hasAddr) {\n    amt.disabled = true; tx.disabled = true; go.disabled = true;\n    go.textContent = \'العنوان غير مضبوط بعد\';\n  }\n  go.onclick = async () => {\n    if (!hasAddr) { toast(\'لم يتم ضبط عنوان المحفظة بعد\'); return; }\n    const a = parseFloat(amt.value);\n    if (!a || a <= 0) { toast(\'أدخل مبلغًا صحيحًا\'); return; }\n    go.disabled = true;\n    try { const r = await api(\'deposit\', {amount: a, method: \'usdt_bep20\' });\n      if (r && r.amount) { const box = el(\'div\', \'card\'); box.innerHTML = \'<div class="mutedline">حوّل هذا المبلغ بالضبط:</div><div style="font-size:22px;font-weight:800;margin:6px 0">\' + money(r.amount) + \'</div><div class="mutedline">سيُضاف لرصيدك تلقائيًا بعد تأكيد التحويل.</div>\'; b.appendChild(box); amt.value = \'\'; }\n      toast(r.msg || \'تم إرسال الطلب\'); await load(); }\n    catch (e) { toast(e.message); go.disabled = false; }\n  };\n  return b;\n}\n\nfunction withdrawPage() {\n  const b = el(\'div\');\n  const uw = S.user || {};\n  b.innerHTML = \'<h2 class="t">سحب</h2>\' +\n    \'<div class="card"><div class="mrow"><span>الرصيد الحالي</span><b>\' + money(uw.balance || 0) + \'</b></div></div>\' +\n    \'<div class="card"><div class="mutedline">USDT على شبكة BEP-20. الحد الأدنى $\' + (S.withdraw_min || 10) + \'. الطلب يذهب للإدارة للموافقة.</div>\' +\n    \'<button class="btn" id="wd-topup" style="margin-top:10px">تعبئة رصيد</button></div>\';\n  const tu = b.querySelector(\'#wd-topup\');\n  if (tu) tu.onclick = () => { location.hash = \'#/dep\'; };\n  const card = el(\'div\', \'card\');\n  const amt = el(\'input\', \'fld\'); amt.type = \'number\'; amt.step = \'0.01\'; amt.inputMode = \'decimal\'; amt.placeholder = \'المبلغ بالدولار\';\n  const adr = el(\'input\', \'fld\'); adr.placeholder = \'عنوان USDT (BEP-20)\';\n  const go = el(\'button\', \'btn\', \'إرسال الطلب\');\n  card.appendChild(amt); card.appendChild(adr); card.appendChild(go);\n  b.appendChild(card);\n  go.onclick = async () => {\n    const a = parseFloat(amt.value);\n    if (!a || a <= 0) { toast(\'أدخل مبلغًا صحيحًا\'); return; }\n    if (a < (S.withdraw_min || 10)) { toast(\'الحد الأدنى للسحب $\' + (S.withdraw_min || 10)); return; }\n    if (!adr.value || adr.value.trim().length < 20) { toast(\'أدخل عنوان BEP-20 صحيح\'); return; }\n    go.disabled = true;\n    try { const r = await api(\'withdraw\', {amount: a, address: adr.value.trim()}); toast(r.msg || \'تم إرسال الطلب\'); await load(); location.hash = \'#/tx\'; }\n    catch (e) { toast(e.message); go.disabled = false; }\n  };\n  return b;\n}\n\nfunction accountPage() {\n  const u = S.user, b = el(\'div\');\n  b.innerHTML = \'<h2 class="t">حساب</h2><div class="card">\' +\n    \'<div class="mrow"><span>رقم الحساب</span><b>\' + esc(u.acc) + \'</b></div>\' +\n    \'<div class="mrow"><span>المستوى</span><b>VIP\' + u.vip + \'</b></div>\' +\n    \'<div class="mrow"><span>الرصيد</span><b>\' + money(u.balance) + \'</b></div>\' +\n    \'<div class="mrow"><span>إجمالي الشحن</span><b>\' + money(u.recharge) + \'</b></div>\' +\n    \'<div class="mrow"><span>إجمالي السحب</span><b>\' + money(u.total_withdraw) + \'</b></div>\' +\n    \'<div class="mrow"><span>إجمالي الأرباح</span><b>\' + money(u.total_profit) + \'</b></div>\' +\n    \'<div class="mrow"><span>تاريخ الانضمام</span><b>\' + esc(u.joined) + \'</b></div></div>\';\n  return b;\n}\n\nfunction programPage() {\n  return el(\'div\', \'<h2 class="t">برنامج</h2><div class="card" style="font-size:13.5px;line-height:1.75;color:#3d3853">\' +\n    \'<p>النظام يعمل تلقائيًا بالكامل: فعّل مستوى VIP، ادخل صفحة المهام، وأكمل المهام لكسب العمولات.</p>\' +\n    \'<p>دعوة الأصدقاء ترفع مستواك وتمنحك عمولة على فريقك (10% / 3% / 1%).</p></div>\');\n}\n\nfunction companyPage() {\n  return el(\'div\', \'<h2 class="t">الشركة</h2><div class="card" style="font-size:13.5px;line-height:1.75;color:#3d3853">\' +\n    \'<p>NILE INVEST - منصة مهام تسويق لمنتجات المتاجر.</p><p>الدعم: @nileinvest_support</p></div>\');\n}\n\nfunction passwordPage() {\n  return el(\'div\', \'<h2 class="t">تغيير كلمة المرور</h2><div class="card"><div class="mutedline">حساب المحاكاة محمي عبر تليجرام، لا توجد كلمة مرور منفصلة.</div></div>\');\n}\n\n/* ---------- admin ---------- */\nfunction adminScreen() {\n  const wrap = el(\'div\');\n  wrap.appendChild(el(\'h2\', \'t\', \'لوحة الإدارة\'));\n  const box = el(\'div\', \'card\');\n  box.innerHTML = \'<div id="asum" class="empty">جاري التحميل…</div>\' +\n    \'<div style="display:grid;grid-template-columns:1fr 1fr;gap:8px;margin-top:10px">\' +\n    \'<button class="btn teal" id="aq1">طلبات تعبئة</button><button class="btn" id="aq2">طلبات سحب</button></div>\' +\n    \'<input class="fld" id="aq" placeholder="بحث بالاسم أو ID" style="margin-top:12px">\' +\n    \'<div id="alist" style="margin-top:8px"></div>\';\n  wrap.appendChild(box);\n  api(\'admin/summary\').then(r => {\n    const n = $(\'#asum\');\n    if (!n) return;\n    n.outerHTML = \'<div style="display:grid;grid-template-columns:repeat(3,1fr);text-align:center;gap:6px">\' +\n      \'<div><small style="font-size:11.5px;color:#6d6a85">مستخدمين</small><b style="display:block;font-size:19px">\' + r.users + \'</b></div>\' +\n      \'<div><small style="font-size:11.5px;color:#6d6a85">تعبئة معتمدة</small><b style="display:block;font-size:19px">\' + money(r.deposits) + \'</b></div>\' +\n      \'<div><small style="font-size:11.5px;color:#6d6a85">سحب معتمد</small><b style="display:block;font-size:19px">\' + money(r.withdrawals) + \'</b></div>\' +\n      \'</div><div style="text-align:center;font-size:12.5px;color:#d0456b;margin-top:8px">قيد المراجعة: \' + r.pending_dep + \' تعبئة - \' + r.pending_wd + \' سحب</div>\';\n  }).catch(e => toast(e.message));\n  $(\'#aq1\').onclick = () => adminQueue(\'dep\');\n  $(\'#aq2\').onclick = () => adminQueue(\'wd\');\n  let tm;\n  $(\'#aq\').oninput = ev => { clearTimeout(tm); tm = setTimeout(() => adminUsers(ev.target.value), 350); };\n  adminUsers(\'\');\n  return wrap;\n}\n\nasync function adminUsers(q) {\n  const box = $(\'#alist\'); if (!box) return;\n  try {\n    const r = await api(\'admin/users\', {q: q || \'\'});\n    box.innerHTML = r.users.length ? \'\' : \'<div class="empty">لا نتائج</div>\';\n    r.users.forEach(u => {\n      const n = el(\'div\', \'vrow\');\n      n.innerHTML = \'<div class="n">\' + u.vip + \'</div><div class="i"><b>\' + esc(u.name) + \' - \' + u.id + \'</b>\' +\n        \'رصيد \' + money(u.balance) + \' - تعبئة \' + money(u.recharge) + \' - سحب \' + money(u.total_withdraw) + \'</div>\';\n      n.onclick = () => adminUser(u.id);\n      box.appendChild(n);\n    });\n  } catch (e) { box.innerHTML = \'<div class="empty">\' + esc(e.message) + \'</div>\'; }\n}\n\nasync function adminQueue(kind) {\n  try {\n    const r = await api(\'admin/queue\', {kind});\n    const b = el(\'div\');\n    b.innerHTML = \'<h3>\' + (kind === \'dep\' ? \'طلبات التعبئة\' : \'طلبات السحب\') + \'</h3>\';\n    if (!r.items.length) b.appendChild(el(\'div\', \'empty\', \'لا طلبات معلقة\'));\n    r.items.forEach(it => {\n      const row = el(\'div\', \'vrow\');\n      row.innerHTML = \'<div class="n">#\' + it.id + \'</div><div class="i"><b>\' + esc(it.name) + \' - \' + it.user_id + \'</b>\' +\n        money(it.amount) + (it.method ? \' - \' + esc(it.method) : \'\') + \' - \' + esc(it.ts) +\n        (it.address ? \'<br><small style="word-break:break-all">\' + esc(it.address) + \'</small>\' : \'\') + \'</div>\';\n      const col = el(\'div\'); col.style.display = \'flex\'; col.style.gap = \'6px\';\n      const ok = el(\'button\', \'\', \'اعتماد\'); ok.onclick = () => decide(kind, it.id, true);\n      const no = el(\'button\', \'\', \'رفض\'); no.style.background = \'#d0456b\'; no.onclick = () => decide(kind, it.id, false);\n      if (it.address) { const cp = el(\'button\', \'\', \'نسخ العنوان\'); cp.onclick = () => copy(it.address); col.appendChild(cp); }\n      col.appendChild(ok); col.appendChild(no); row.appendChild(col);\n      b.appendChild(row);\n    });\n    openSheet(b);\n  } catch (e) { toast(e.message); }\n}\n\nasync function decide(kind, id, approve) {\n  try { const r = await api(\'admin/decide\', {kind: kind, id: id, approve: approve}); toast(r.msg || \'تم\'); closeSheet(); await load(); go(\'admin\'); }\n  catch (e) { toast(e.message); }\n}\n\nasync function adminUser(id) {\n  try {\n    const r = await api(\'admin/user\', {id: id});\n    const u = r.user, b = el(\'div\');\n    b.innerHTML = \'<h3>\' + esc(u.name) + \' - \' + u.id + \'</h3>\' +\n      \'<div class="mrow"><span>الرصيد</span><b>\' + money(u.balance) + \'</b></div>\' +\n      \'<div class="mrow"><span>المستوى</span><b>VIP\' + u.vip + \'</b></div>\' +\n      \'<div class="mrow"><span>تعبئة / سحب</span><b>\' + money(u.recharge) + \' / \' + money(u.total_withdraw) + \'</b></div>\' +\n      \'<div class="mrow"><span>الحالة</span><b>\' + (u.blocked ? \'موقوف\' : \'نشط\') + \'</b></div>\' +\n      \'<div style="display:flex;gap:6px;margin:10px 0"><button class="btn teal" id="aadd">إضافة</button><button class="btn" id="asub">خصم</button><button class="btn ghost" id="aset">تعيين</button></div>\' +\n      \'<select class="fld" id="avip">\' + S.vips.map(v => \'<option value="\' + v.lvl + \'"\' + (v.lvl === u.vip ? \' selected\' : \'\') + \'>VIP\' + v.lvl + \'</option>\').join(\'\') + \'</select>\' +\n      \'<button class="btn ghost" id="avipset">تغيير المستوى</button>\' +\n      \'<button class="btn" id="ablock" style="margin-top:8px;background:\' + (u.blocked ? \'#17a97a\' : \'#d0456b\') + \'">\' + (u.blocked ? \'إلغاء الحظر\' : \'حظر\') + \'</button>\' +\n      \'<div id="alog" style="margin-top:14px"></div>\';\n    openSheet(b);\n    const edit = op => {\n      const amt = prompt(op === \'set\' ? \'الرصيد الجديد\' : \'المبلغ\');\n      if (!amt) return;\n      const reason = prompt(\'السبب (يسجل في سجل الإدارة)\');\n      if (!reason) return;\n      api(\'admin/balance\', {id: id, op: op, amount: parseFloat(amt), reason: reason})\n        .then(x => { toast(x.msg); closeSheet(); adminUsers(\'\'); }).catch(e => toast(e.message));\n    };\n    b.querySelector(\'#aadd\').onclick = () => edit(\'add\');\n    b.querySelector(\'#asub\').onclick = () => edit(\'sub\');\n    b.querySelector(\'#aset\').onclick = () => edit(\'set\');\n    b.querySelector(\'#avipset\').onclick = () => api(\'admin/vip\', {id: id, lvl: +b.querySelector(\'#avip\').value})\n      .then(x => { toast(x.msg); closeSheet(); }).catch(e => toast(e.message));\n    b.querySelector(\'#ablock\').onclick = () => api(\'admin/block\', {id: id})\n      .then(x => { toast(x.msg); closeSheet(); }).catch(e => toast(e.message));\n    b.querySelector(\'#alog\').innerHTML = r.log.length ? r.log.map(l =>\n      \'<div class="mrow"><span>\' + esc(l.action) + \'<br><small style="color:#8b8798">\' + esc(l.ts) + \' - \' + l.admin_id + \'</small></span>\' +\n      \'<b>\' + (l.amount != null ? money(l.amount) : \'\') + \'</b></div>\').join(\'\') : \'<div class="empty">لا سجل</div>\';\n  } catch (e) { toast(e.message); }\n}\n\n/* ---------- routing ---------- */\nfunction tabbar(active) {\n  const t = el(\'nav\', \'tabbar\');\n  TABS.forEach(p => {\n    const a = el(\'a\', p[0] === active ? \'on\' : \'\', \'<span class="i">\' + IC[p[2]] + \'</span>\' + p[1]);\n    a.href = \'#/\' + p[0];\n    t.appendChild(a);\n  });\n  return t;\n}\n\nfunction render(active, nodes, back) {\n  const app = $(\'#app\');\n  app.innerHTML = \'\';\n  app.className = active === \'me\' ? \'bg-plum\' : \'\';\n  app.appendChild(el(\'div\', \'grid-tex\'));\n  const sc = el(\'div\', \'screen\');\n  sc.appendChild(header(back));\n  nodes.forEach(n => n && sc.appendChild(n));\n  app.appendChild(sc);\n  if (!back) app.appendChild(tabbar(active));\n}\n\nfunction current() { return (location.hash.replace(\'#/\', \'\') || \'home\').split(\'?\')[0]; }\nfunction go(name) { renderFor(name); }\nfunction renderFor(name) {\n  const map = {home: [\'home\', homeScreen, 0], task: [\'task\', taskScreen, 0], team: [\'team\', teamScreen, 0],\n    vip: [\'vip\', vipScreen, 0], me: [\'me\', meScreen, 0], act: [\'home\', actScreen, 1], hall: [\'home\', actScreen, 1],\n    wheel: [\'home\', wheelScreen, 1], members: [\'home\', membersScreen, 1], admin: [\'me\', adminScreen, 1],\n    dep: [\'home\', depositPage, 1], wd: [\'home\', withdrawPage, 1], account: [\'me\', accountPage, 1],\n    tx: [\'me\', txPage, 1], notifs: [\'home\', notifsPage, 1], program: [\'home\', programPage, 1],\n    company: [\'home\', companyPage, 1], passwd: [\'me\', passwordPage, 1], notif: [\'home\', notifPage, 1]};\n  const pair = map[name] || map.home;\n  render(pair[0], [pair[1]()], pair[2]);\n  if (name === \'home\' && !localStorage.getItem(\'seen_announce\')) announce();\n  else if (name === \'home\' && S.announce2 && !sessionStorage.getItem(\'seen_a2\')) announce2();\n}\n\nfunction announce2() {\n  if (!S.announce2) return;\n  const m = el(\'div\', \'modal on\');\n  m.innerHTML = \'<div class="box"><h3>إعلان</h3><p>\' + esc(S.announce2) + \'</p>\' +\n    \'<button class="ok">تمام</button></div>\';\n  m.querySelector(\'.ok\').onclick = () => { m.remove(); sessionStorage.setItem(\'seen_a2\', \'1\'); };\n  document.body.appendChild(m);\n}\n\nfunction announce() {\n  if (!S.announce) return;\n  const m = el(\'div\', \'modal on\');\n  m.innerHTML = \'<div class="box"><h3>مرحبًا بك في NILE INVEST</h3>\' +\n    \'<p>تستخدم NILE INVEST تقنية البلوك تشين لبناء منصة لتطوير سلسلة أعمال التجارة الإلكترونية. وبصفتنا شركة عالمية، يمتد نطاق أعمالنا ليشمل دولًا ومناطق متعددة. يدفع لنا العديد من التجار عمولات يوميًا.</p>\' +\n    \'<p>يعمل النظام بشكل آلي بالكامل: فعّل مستوى VIP، ادخل صفحة المهام، وأكمل المهام لكسب العمولات.</p>\' +\n    \'<p style="background:#fdf3dc;border-radius:8px;padding:10px;font-weight:700">بيانات توضيحية - نسخة محاكاة. لا توجد أموال حقيقية.</p>\' +\n    \'<button class="ok">موافق</button></div>\';\n  m.querySelector(\'.ok\').onclick = () => { m.remove(); localStorage.setItem(\'seen_announce\', \'1\'); };\n  document.body.appendChild(m);\n}\n\nasync function load() {\n  const r = await api(\'me\');\n  S.user = r.user; S.is_admin = r.is_admin; S.vips = r.vips; S.ticker = r.ticker; S.tasks = r.tasks;\n  S.unread = r.unread || 0; S.brand = r.brand; S.announce2 = r.announce2;\n  S.deposit_address = r.deposit_address; S.deposit_min = r.deposit_min; S.withdraw_min = r.withdraw_min;\n  S.wheelPrizes = r.wheel || [];\n  if (r.theme && r.theme.a) {\n    document.documentElement.style.setProperty(\'--grad-warm\', \'linear-gradient(160deg,\' + r.theme.a + \' 0%,\' + r.theme.a + \' 38%,\' + r.theme.b + \' 100%)\');\n  }\n}\n\nfunction copy(t) {\n  if (navigator.clipboard) navigator.clipboard.writeText(t).then(() => toast(\'تم النسخ\'), () => toast(t));\n  else toast(t);\n}\n\n(function boot() {\n  if (TG) { TG.ready(); TG.expand(); try { TG.setHeaderColor(\'#f7a35c\'); TG.setBackgroundColor(\'#f7a35c\'); } catch (e) {} }\n  load().then(() => {\n    const sc = qs.get(\'screen\');\n    if (sc) location.hash = \'#/\' + sc;\n    renderFor(current());\n    window.addEventListener(\'hashchange\', () => renderFor(current()));\n  }).catch(e => {\n    render(\'home\', [el(\'div\', \'card\', \'<div style="font-size:13.5px;line-height:1.6">تعذر تحميل الحساب: \' + esc(e.message) + \'<br>افتح التطبيق من داخل تليجرام.</div>\')]);\n  });\n})();\n',
    'img/hero.svg': '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 720 380" width="720" height="380">\n<defs>\n<linearGradient id="bg" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#2a2438"/><stop offset=".55" stop-color="#3a2b3f"/><stop offset="1" stop-color="#1d1a2b"/></linearGradient>\n<radialGradient id="gl" cx="50%" cy="42%" r="55%"><stop offset="0" stop-color="rgba(255,214,150,.55)"/><stop offset="1" stop-color="rgba(255,214,150,0)"/></radialGradient>\n<linearGradient id="m" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#f3cf8e"/><stop offset="1" stop-color="#a97f42"/></linearGradient>\n</defs>\n<rect width="720" height="380" fill="url(#bg)"/>\n<circle cx="360" cy="160" r="170" fill="url(#gl)"/>\n<g opacity=".35" stroke="#8d7f9c" stroke-width="1" fill="none">\n<path d="M0 300 L120 210 L210 260 L320 170 L430 240 L560 150 L720 230"/>\n<path d="M0 330 L140 260 L260 300 L380 220 L500 280 L640 200 L720 250"/>\n</g>\n<g transform="translate(452,120) rotate(-14)">\n<rect x="58" y="-40" width="66" height="320" rx="16" fill="#2c2734"/>\n<circle cx="91" cy="120" r="86" fill="url(#m)"/>\n<circle cx="91" cy="120" r="70" fill="#1c1a26"/>\n<circle cx="91" cy="120" r="70" fill="none" stroke="rgba(255,255,255,.2)" stroke-width="2"/>\n<line x1="91" y1="120" x2="91" y2="72" stroke="#fff" stroke-width="4" stroke-linecap="round"/>\n<line x1="91" y1="120" x2="124" y2="138" stroke="#fff" stroke-width="3" stroke-linecap="round"/>\n<circle cx="91" cy="120" r="5" fill="#f3cf8e"/>\n</g>\n<text x="60" y="118" font-family="Georgia,serif" font-size="46" fill="#f6e2bb" letter-spacing="3">NILE</text>\n<text x="60" y="164" font-family="Georgia,serif" font-size="30" fill="#d9c39a" letter-spacing="9">INVEST</text>\n<text x="62" y="196" font-family="Helvetica,Arial" font-size="13" fill="#b9adc6" letter-spacing="2">TIME - FORTUNE - TRACK</text>\n</svg>',
    'img/logo.svg': '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 120 120" width="120" height="120">\n<defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#f7c65c"/><stop offset="1" stop-color="#b8862f"/></linearGradient></defs>\n<circle cx="60" cy="60" r="58" fill="#1d1b33"/>\n<circle cx="60" cy="60" r="52" fill="none" stroke="url(#g)" stroke-width="3"/>\n<path d="M60 26c-10 8-16 20-16 34s6 26 16 34c10-8 16-20 16-34s-6-26-16-34z" fill="none" stroke="url(#g)" stroke-width="4"/>\n<circle cx="60" cy="60" r="7" fill="url(#g)"/>\n<path d="M60 20v10M60 90v10" stroke="url(#g)" stroke-width="3"/>\n</svg>',
    'img/profile-art.svg': '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 320 200" width="320" height="200">\n<defs><linearGradient id="b" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#ffffff"/><stop offset="1" stop-color="#dcd7e6"/></linearGradient></defs>\n<g transform="translate(96,18)">\n<rect x="0" y="0" width="86" height="160" rx="12" fill="url(#b)"/>\n<rect x="8" y="10" width="70" height="140" rx="8" fill="#141320"/>\n<rect x="16" y="26" width="54" height="34" rx="4" fill="#3ddc84" opacity=".9"/>\n<path d="M18 52 L30 42 L40 48 L52 32 L64 40" stroke="#0b3d22" stroke-width="2.5" fill="none"/>\n<rect x="16" y="70" width="54" height="8" rx="4" fill="rgba(255,255,255,.35)"/>\n<rect x="16" y="86" width="38" height="8" rx="4" fill="rgba(255,255,255,.22)"/>\n</g>\n<g transform="translate(40,58)">\n<rect x="0" y="30" width="60" height="70" rx="8" fill="url(#b)" opacity=".95"/>\n<circle cx="30" cy="65" r="16" fill="#1d1b33"/>\n<text x="22" y="70" font-family="Helvetica" font-size="14" fill="#fff">$</text>\n</g>\n<g transform="translate(196,74)">\n<rect x="0" y="0" width="74" height="52" rx="7" fill="#1d1b33"/>\n<rect x="7" y="7" width="60" height="38" rx="4" fill="#2a2740"/>\n<circle cx="26" cy="26" r="9" fill="#f2c66d"/>\n<rect x="40" y="18" width="22" height="4" rx="2" fill="rgba(255,255,255,.5)"/>\n<rect x="40" y="28" width="16" height="4" rx="2" fill="rgba(255,255,255,.3)"/>\n</g>\n</svg>',
    'img/w0.svg': '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 300 300" width="300" height="300">\n<defs>\n<linearGradient id="st" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#3a3a4a"/><stop offset=".5" stop-color="#1f1f28"/><stop offset="1" stop-color="#3a3a4a"/></linearGradient>\n<linearGradient id="cs" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#e8e2d4"/><stop offset=".45" stop-color="#b9b2a2"/><stop offset="1" stop-color="#e8e2d4"/></linearGradient>\n<radialGradient id="dl" cx="34%" cy="26%" r="85%"><stop offset="0" stop-color="#23222e"/><stop offset="1" stop-color="#12111a"/></radialGradient>\n</defs>\n<rect width="300" height="300" fill="#1c1a24"/>\n<path d="M112 0 h76 l-8 62 h-60 z" fill="url(#st)"/>\n<path d="M120 238 h60 l8 62 h-76 z" fill="url(#st)"/>\n<g opacity=".5" stroke="#000" stroke-width="1">\n<line x1="118" y1="18" x2="182" y2="18"/><line x1="120" y1="40" x2="180" y2="40"/><line x1="122" y1="262" x2="178" y2="262"/><line x1="120" y1="284" x2="180" y2="284"/>\n</g>\n<rect x="96" y="122" width="14" height="26" rx="5" fill="url(#cs)"/>\n<circle cx="150" cy="150" r="98" fill="url(#cs)"/>\n<circle cx="150" cy="150" r="86" fill="#0e0d14" opacity=".55"/>\n<circle cx="150" cy="150" r="80" fill="url(#dl)"/>\n<circle cx="150" cy="150" r="80" fill="none" stroke="rgba(255,255,255,.18)" stroke-width="1.6"/>\n<line x1="150" y1="72" x2="150" y2="66" stroke="#f0d9a8" stroke-width="2.4" opacity=".9" transform="rotate(0 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#f0d9a8" stroke-width="2.4" opacity=".9" transform="rotate(30 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#f0d9a8" stroke-width="2.4" opacity=".9" transform="rotate(60 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#f0d9a8" stroke-width="2.4" opacity=".9" transform="rotate(90 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#f0d9a8" stroke-width="2.4" opacity=".9" transform="rotate(120 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#f0d9a8" stroke-width="2.4" opacity=".9" transform="rotate(150 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#f0d9a8" stroke-width="2.4" opacity=".9" transform="rotate(180 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#f0d9a8" stroke-width="2.4" opacity=".9" transform="rotate(210 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#f0d9a8" stroke-width="2.4" opacity=".9" transform="rotate(240 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#f0d9a8" stroke-width="2.4" opacity=".9" transform="rotate(270 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#f0d9a8" stroke-width="2.4" opacity=".9" transform="rotate(300 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#f0d9a8" stroke-width="2.4" opacity=".9" transform="rotate(330 150 150)"/>\n<g stroke="rgba(255,255,255,.55)" stroke-width="1"><circle cx="150" cy="150" r="52" fill="none" opacity=".35"/></g>\n<line x1="150" y1="150" x2="150" y2="106" stroke="#fff" stroke-width="3.6" stroke-linecap="round"/>\n<line x1="150" y1="150" x2="186" y2="170" stroke="#fff" stroke-width="2.6" stroke-linecap="round"/>\n<line x1="150" y1="150" x2="132" y2="188" stroke="#f0d9a8" stroke-width="1.4" stroke-linecap="round"/>\n<circle cx="150" cy="150" r="5.5" fill="#e8e2d4"/>\n<text x="150" y="126" text-anchor="middle" font-family="Georgia,serif" font-size="9" fill="rgba(255,255,255,.75)" letter-spacing="2">NILE</text>\n<circle cx="150" cy="150" r="98" fill="none" stroke="rgba(0,0,0,.4)" stroke-width="5"/>\n</svg>',
    'img/w1.svg': '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 300 300" width="300" height="300">\n<defs>\n<linearGradient id="st" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#4a3a2c"/><stop offset=".5" stop-color="#241d16"/><stop offset="1" stop-color="#4a3a2c"/></linearGradient>\n<linearGradient id="cs" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#f3d39a"/><stop offset=".45" stop-color="#b98d4e"/><stop offset="1" stop-color="#f3d39a"/></linearGradient>\n<radialGradient id="dl" cx="34%" cy="26%" r="85%"><stop offset="0" stop-color="#241f2c"/><stop offset="1" stop-color="#141019"/></radialGradient>\n</defs>\n<rect width="300" height="300" fill="#1c1a24"/>\n<path d="M112 0 h76 l-8 62 h-60 z" fill="url(#st)"/>\n<path d="M120 238 h60 l8 62 h-76 z" fill="url(#st)"/>\n<g opacity=".5" stroke="#000" stroke-width="1">\n<line x1="118" y1="18" x2="182" y2="18"/><line x1="120" y1="40" x2="180" y2="40"/><line x1="122" y1="262" x2="178" y2="262"/><line x1="120" y1="284" x2="180" y2="284"/>\n</g>\n<rect x="96" y="122" width="14" height="26" rx="5" fill="url(#cs)"/>\n<circle cx="150" cy="150" r="98" fill="url(#cs)"/>\n<circle cx="150" cy="150" r="86" fill="#0e0d14" opacity=".55"/>\n<circle cx="150" cy="150" r="80" fill="url(#dl)"/>\n<circle cx="150" cy="150" r="80" fill="none" stroke="rgba(255,255,255,.18)" stroke-width="1.6"/>\n<line x1="150" y1="72" x2="150" y2="66" stroke="#ffe6b0" stroke-width="2.4" opacity=".9" transform="rotate(0 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffe6b0" stroke-width="2.4" opacity=".9" transform="rotate(30 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffe6b0" stroke-width="2.4" opacity=".9" transform="rotate(60 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffe6b0" stroke-width="2.4" opacity=".9" transform="rotate(90 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffe6b0" stroke-width="2.4" opacity=".9" transform="rotate(120 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffe6b0" stroke-width="2.4" opacity=".9" transform="rotate(150 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffe6b0" stroke-width="2.4" opacity=".9" transform="rotate(180 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffe6b0" stroke-width="2.4" opacity=".9" transform="rotate(210 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffe6b0" stroke-width="2.4" opacity=".9" transform="rotate(240 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffe6b0" stroke-width="2.4" opacity=".9" transform="rotate(270 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffe6b0" stroke-width="2.4" opacity=".9" transform="rotate(300 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffe6b0" stroke-width="2.4" opacity=".9" transform="rotate(330 150 150)"/>\n<g stroke="rgba(255,255,255,.55)" stroke-width="1"><circle cx="150" cy="150" r="52" fill="none" opacity=".35"/></g>\n<line x1="150" y1="150" x2="150" y2="106" stroke="#fff" stroke-width="3.6" stroke-linecap="round"/>\n<line x1="150" y1="150" x2="186" y2="170" stroke="#fff" stroke-width="2.6" stroke-linecap="round"/>\n<line x1="150" y1="150" x2="132" y2="188" stroke="#ffe6b0" stroke-width="1.4" stroke-linecap="round"/>\n<circle cx="150" cy="150" r="5.5" fill="#f3d39a"/>\n<text x="150" y="126" text-anchor="middle" font-family="Georgia,serif" font-size="9" fill="rgba(255,255,255,.75)" letter-spacing="2">NILE</text>\n<circle cx="150" cy="150" r="98" fill="none" stroke="rgba(0,0,0,.4)" stroke-width="5"/>\n</svg>',
    'img/w2.svg': '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 300 300" width="300" height="300">\n<defs>\n<linearGradient id="st" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#4a2f3c"/><stop offset=".5" stop-color="#241722"/><stop offset="1" stop-color="#4a2f3c"/></linearGradient>\n<linearGradient id="cs" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#e9c0c8"/><stop offset=".45" stop-color="#a86a86"/><stop offset="1" stop-color="#e9c0c8"/></linearGradient>\n<radialGradient id="dl" cx="34%" cy="26%" r="85%"><stop offset="0" stop-color="#2b1f2b"/><stop offset="1" stop-color="#150f18"/></radialGradient>\n</defs>\n<rect width="300" height="300" fill="#1c1a24"/>\n<path d="M112 0 h76 l-8 62 h-60 z" fill="url(#st)"/>\n<path d="M120 238 h60 l8 62 h-76 z" fill="url(#st)"/>\n<g opacity=".5" stroke="#000" stroke-width="1">\n<line x1="118" y1="18" x2="182" y2="18"/><line x1="120" y1="40" x2="180" y2="40"/><line x1="122" y1="262" x2="178" y2="262"/><line x1="120" y1="284" x2="180" y2="284"/>\n</g>\n<rect x="96" y="122" width="14" height="26" rx="5" fill="url(#cs)"/>\n<circle cx="150" cy="150" r="98" fill="url(#cs)"/>\n<circle cx="150" cy="150" r="86" fill="#0e0d14" opacity=".55"/>\n<circle cx="150" cy="150" r="80" fill="url(#dl)"/>\n<circle cx="150" cy="150" r="80" fill="none" stroke="rgba(255,255,255,.18)" stroke-width="1.6"/>\n<line x1="150" y1="72" x2="150" y2="66" stroke="#ffd9e6" stroke-width="2.4" opacity=".9" transform="rotate(0 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd9e6" stroke-width="2.4" opacity=".9" transform="rotate(30 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd9e6" stroke-width="2.4" opacity=".9" transform="rotate(60 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd9e6" stroke-width="2.4" opacity=".9" transform="rotate(90 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd9e6" stroke-width="2.4" opacity=".9" transform="rotate(120 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd9e6" stroke-width="2.4" opacity=".9" transform="rotate(150 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd9e6" stroke-width="2.4" opacity=".9" transform="rotate(180 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd9e6" stroke-width="2.4" opacity=".9" transform="rotate(210 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd9e6" stroke-width="2.4" opacity=".9" transform="rotate(240 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd9e6" stroke-width="2.4" opacity=".9" transform="rotate(270 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd9e6" stroke-width="2.4" opacity=".9" transform="rotate(300 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd9e6" stroke-width="2.4" opacity=".9" transform="rotate(330 150 150)"/>\n<g stroke="rgba(255,255,255,.55)" stroke-width="1"><circle cx="150" cy="150" r="52" fill="none" opacity=".35"/></g>\n<line x1="150" y1="150" x2="150" y2="106" stroke="#fff" stroke-width="3.6" stroke-linecap="round"/>\n<line x1="150" y1="150" x2="186" y2="170" stroke="#fff" stroke-width="2.6" stroke-linecap="round"/>\n<line x1="150" y1="150" x2="132" y2="188" stroke="#ffd9e6" stroke-width="1.4" stroke-linecap="round"/>\n<circle cx="150" cy="150" r="5.5" fill="#e9c0c8"/>\n<text x="150" y="126" text-anchor="middle" font-family="Georgia,serif" font-size="9" fill="rgba(255,255,255,.75)" letter-spacing="2">NILE</text>\n<circle cx="150" cy="150" r="98" fill="none" stroke="rgba(0,0,0,.4)" stroke-width="5"/>\n</svg>',
    'img/w3.svg': '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 300 300" width="300" height="300">\n<defs>\n<linearGradient id="st" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#2b3244"/><stop offset=".5" stop-color="#171b26"/><stop offset="1" stop-color="#2b3244"/></linearGradient>\n<linearGradient id="cs" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#cfd8e6"/><stop offset=".45" stop-color="#7f8ea6"/><stop offset="1" stop-color="#cfd8e6"/></linearGradient>\n<radialGradient id="dl" cx="34%" cy="26%" r="85%"><stop offset="0" stop-color="#1b2233"/><stop offset="1" stop-color="#0b0f19"/></radialGradient>\n</defs>\n<rect width="300" height="300" fill="#1c1a24"/>\n<path d="M112 0 h76 l-8 62 h-60 z" fill="url(#st)"/>\n<path d="M120 238 h60 l8 62 h-76 z" fill="url(#st)"/>\n<g opacity=".5" stroke="#000" stroke-width="1">\n<line x1="118" y1="18" x2="182" y2="18"/><line x1="120" y1="40" x2="180" y2="40"/><line x1="122" y1="262" x2="178" y2="262"/><line x1="120" y1="284" x2="180" y2="284"/>\n</g>\n<rect x="96" y="122" width="14" height="26" rx="5" fill="url(#cs)"/>\n<circle cx="150" cy="150" r="98" fill="url(#cs)"/>\n<circle cx="150" cy="150" r="86" fill="#0e0d14" opacity=".55"/>\n<circle cx="150" cy="150" r="80" fill="url(#dl)"/>\n<circle cx="150" cy="150" r="80" fill="none" stroke="rgba(255,255,255,.18)" stroke-width="1.6"/>\n<line x1="150" y1="72" x2="150" y2="66" stroke="#dfe9ff" stroke-width="2.4" opacity=".9" transform="rotate(0 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#dfe9ff" stroke-width="2.4" opacity=".9" transform="rotate(30 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#dfe9ff" stroke-width="2.4" opacity=".9" transform="rotate(60 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#dfe9ff" stroke-width="2.4" opacity=".9" transform="rotate(90 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#dfe9ff" stroke-width="2.4" opacity=".9" transform="rotate(120 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#dfe9ff" stroke-width="2.4" opacity=".9" transform="rotate(150 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#dfe9ff" stroke-width="2.4" opacity=".9" transform="rotate(180 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#dfe9ff" stroke-width="2.4" opacity=".9" transform="rotate(210 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#dfe9ff" stroke-width="2.4" opacity=".9" transform="rotate(240 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#dfe9ff" stroke-width="2.4" opacity=".9" transform="rotate(270 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#dfe9ff" stroke-width="2.4" opacity=".9" transform="rotate(300 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#dfe9ff" stroke-width="2.4" opacity=".9" transform="rotate(330 150 150)"/>\n<g stroke="rgba(255,255,255,.55)" stroke-width="1"><circle cx="150" cy="150" r="52" fill="none" opacity=".35"/></g>\n<line x1="150" y1="150" x2="150" y2="106" stroke="#fff" stroke-width="3.6" stroke-linecap="round"/>\n<line x1="150" y1="150" x2="186" y2="170" stroke="#fff" stroke-width="2.6" stroke-linecap="round"/>\n<line x1="150" y1="150" x2="132" y2="188" stroke="#dfe9ff" stroke-width="1.4" stroke-linecap="round"/>\n<circle cx="150" cy="150" r="5.5" fill="#cfd8e6"/>\n<text x="150" y="126" text-anchor="middle" font-family="Georgia,serif" font-size="9" fill="rgba(255,255,255,.75)" letter-spacing="2">NILE</text>\n<circle cx="150" cy="150" r="98" fill="none" stroke="rgba(0,0,0,.4)" stroke-width="5"/>\n</svg>',
    'img/w4.svg': '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 300 300" width="300" height="300">\n<defs>\n<linearGradient id="st" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#26262e"/><stop offset=".5" stop-color="#141419"/><stop offset="1" stop-color="#26262e"/></linearGradient>\n<linearGradient id="cs" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#d8d8dc"/><stop offset=".45" stop-color="#8a8a94"/><stop offset="1" stop-color="#d8d8dc"/></linearGradient>\n<radialGradient id="dl" cx="34%" cy="26%" r="85%"><stop offset="0" stop-color="#191a20"/><stop offset="1" stop-color="#0b0c10"/></radialGradient>\n</defs>\n<rect width="300" height="300" fill="#1c1a24"/>\n<path d="M112 0 h76 l-8 62 h-60 z" fill="url(#st)"/>\n<path d="M120 238 h60 l8 62 h-76 z" fill="url(#st)"/>\n<g opacity=".5" stroke="#000" stroke-width="1">\n<line x1="118" y1="18" x2="182" y2="18"/><line x1="120" y1="40" x2="180" y2="40"/><line x1="122" y1="262" x2="178" y2="262"/><line x1="120" y1="284" x2="180" y2="284"/>\n</g>\n<rect x="96" y="122" width="14" height="26" rx="5" fill="url(#cs)"/>\n<circle cx="150" cy="150" r="98" fill="url(#cs)"/>\n<circle cx="150" cy="150" r="86" fill="#0e0d14" opacity=".55"/>\n<circle cx="150" cy="150" r="80" fill="url(#dl)"/>\n<circle cx="150" cy="150" r="80" fill="none" stroke="rgba(255,255,255,.18)" stroke-width="1.6"/>\n<line x1="150" y1="72" x2="150" y2="66" stroke="#ffffff" stroke-width="2.4" opacity=".9" transform="rotate(0 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffffff" stroke-width="2.4" opacity=".9" transform="rotate(30 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffffff" stroke-width="2.4" opacity=".9" transform="rotate(60 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffffff" stroke-width="2.4" opacity=".9" transform="rotate(90 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffffff" stroke-width="2.4" opacity=".9" transform="rotate(120 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffffff" stroke-width="2.4" opacity=".9" transform="rotate(150 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffffff" stroke-width="2.4" opacity=".9" transform="rotate(180 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffffff" stroke-width="2.4" opacity=".9" transform="rotate(210 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffffff" stroke-width="2.4" opacity=".9" transform="rotate(240 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffffff" stroke-width="2.4" opacity=".9" transform="rotate(270 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffffff" stroke-width="2.4" opacity=".9" transform="rotate(300 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffffff" stroke-width="2.4" opacity=".9" transform="rotate(330 150 150)"/>\n<g stroke="rgba(255,255,255,.55)" stroke-width="1"><circle cx="150" cy="150" r="52" fill="none" opacity=".35"/></g>\n<line x1="150" y1="150" x2="150" y2="106" stroke="#fff" stroke-width="3.6" stroke-linecap="round"/>\n<line x1="150" y1="150" x2="186" y2="170" stroke="#fff" stroke-width="2.6" stroke-linecap="round"/>\n<line x1="150" y1="150" x2="132" y2="188" stroke="#ffffff" stroke-width="1.4" stroke-linecap="round"/>\n<circle cx="150" cy="150" r="5.5" fill="#d8d8dc"/>\n<text x="150" y="126" text-anchor="middle" font-family="Georgia,serif" font-size="9" fill="rgba(255,255,255,.75)" letter-spacing="2">NILE</text>\n<circle cx="150" cy="150" r="98" fill="none" stroke="rgba(0,0,0,.4)" stroke-width="5"/>\n</svg>',
    'img/w5.svg': '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 300 300" width="300" height="300">\n<defs>\n<linearGradient id="st" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#3d2f1c"/><stop offset=".5" stop-color="#1e1710"/><stop offset="1" stop-color="#3d2f1c"/></linearGradient>\n<linearGradient id="cs" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#f0d9a8"/><stop offset=".45" stop-color="#a8842f"/><stop offset="1" stop-color="#f0d9a8"/></linearGradient>\n<radialGradient id="dl" cx="34%" cy="26%" r="85%"><stop offset="0" stop-color="#201a2a"/><stop offset="1" stop-color="#100c16"/></radialGradient>\n</defs>\n<rect width="300" height="300" fill="#1c1a24"/>\n<path d="M112 0 h76 l-8 62 h-60 z" fill="url(#st)"/>\n<path d="M120 238 h60 l8 62 h-76 z" fill="url(#st)"/>\n<g opacity=".5" stroke="#000" stroke-width="1">\n<line x1="118" y1="18" x2="182" y2="18"/><line x1="120" y1="40" x2="180" y2="40"/><line x1="122" y1="262" x2="178" y2="262"/><line x1="120" y1="284" x2="180" y2="284"/>\n</g>\n<rect x="96" y="122" width="14" height="26" rx="5" fill="url(#cs)"/>\n<circle cx="150" cy="150" r="98" fill="url(#cs)"/>\n<circle cx="150" cy="150" r="86" fill="#0e0d14" opacity=".55"/>\n<circle cx="150" cy="150" r="80" fill="url(#dl)"/>\n<circle cx="150" cy="150" r="80" fill="none" stroke="rgba(255,255,255,.18)" stroke-width="1.6"/>\n<line x1="150" y1="72" x2="150" y2="66" stroke="#ffd98a" stroke-width="2.4" opacity=".9" transform="rotate(0 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd98a" stroke-width="2.4" opacity=".9" transform="rotate(30 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd98a" stroke-width="2.4" opacity=".9" transform="rotate(60 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd98a" stroke-width="2.4" opacity=".9" transform="rotate(90 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd98a" stroke-width="2.4" opacity=".9" transform="rotate(120 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd98a" stroke-width="2.4" opacity=".9" transform="rotate(150 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd98a" stroke-width="2.4" opacity=".9" transform="rotate(180 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd98a" stroke-width="2.4" opacity=".9" transform="rotate(210 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd98a" stroke-width="2.4" opacity=".9" transform="rotate(240 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd98a" stroke-width="2.4" opacity=".9" transform="rotate(270 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd98a" stroke-width="2.4" opacity=".9" transform="rotate(300 150 150)"/><line x1="150" y1="72" x2="150" y2="66" stroke="#ffd98a" stroke-width="2.4" opacity=".9" transform="rotate(330 150 150)"/>\n<g stroke="rgba(255,255,255,.55)" stroke-width="1"><circle cx="150" cy="150" r="52" fill="none" opacity=".35"/></g>\n<line x1="150" y1="150" x2="150" y2="106" stroke="#fff" stroke-width="3.6" stroke-linecap="round"/>\n<line x1="150" y1="150" x2="186" y2="170" stroke="#fff" stroke-width="2.6" stroke-linecap="round"/>\n<line x1="150" y1="150" x2="132" y2="188" stroke="#ffd98a" stroke-width="1.4" stroke-linecap="round"/>\n<circle cx="150" cy="150" r="5.5" fill="#f0d9a8"/>\n<text x="150" y="126" text-anchor="middle" font-family="Georgia,serif" font-size="9" fill="rgba(255,255,255,.75)" letter-spacing="2">NILE</text>\n<circle cx="150" cy="150" r="98" fill="none" stroke="rgba(0,0,0,.4)" stroke-width="5"/>\n</svg>',
    'index.html': '<!doctype html>\n<html lang="ar" dir="rtl">\n<head>\n<meta charset="utf-8">\n<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover,maximum-scale=1">\n<title>NILE INVEST</title>\n<meta name="theme-color" content="#f7a35c">\n<link rel="stylesheet" href="/static/app.css?v=10">\n<script src="https://telegram.org/js/telegram-web-app.js"></script>\n</head>\n<body>\n<div id="app"></div>\n<script src="/static/app.js?v=10"></script>\n</body>\n</html>\n',
}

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
                rows = q("SELECT d.*, u.first_name, u.username FROM deposits d LEFT JOIN users u ON u.user_id=d.user_id "
                         "WHERE d.status='pending' ORDER BY d.id")
            else:
                rows = q("SELECT w.*, u.first_name, u.username FROM withdrawals w LEFT JOIN users u ON u.user_id=w.user_id "
                         "WHERE w.status='pending' ORDER BY w.id")
            return {"items": [{"id": r["id"], "user_id": r["user_id"], "amount": float(r["amount"]),
                               "method": (r["method"] if kind == "dep" else ""),
                               "txid": (r["txid"] or "") if kind == "dep" else "",
                               "address": (r["address"] or "") if kind == "wd" else "",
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
            exp = unique_deposit_amount(amount)
            x("INSERT INTO deposits(user_id, amount, method, status, ts, txid) VALUES(?,?,?,'pending',?,?)",
              (uid, exp, method, time.time(), ""))
            add_tx(uid, "deposit", 0, "طلب تعبئة %s — قيد المراجعة" % money(exp))
            return {"ok": True, "amount": exp, "address": addr,
                    "msg": "حوّل %s بالضبط إلى العنوان، وسيُضاف لرصيدك تلقائيًا." % money(exp)}
        if action == "notifs":
            rows = q("SELECT * FROM notifs WHERE user_id=? ORDER BY id DESC LIMIT 50", (uid,))
            x("UPDATE notifs SET seen=1 WHERE user_id=?", (uid,))
            return {"items": [{"id": r["id"], "text": r["text"], "ts": dstr(r["ts"]), "kind": r["kind"] or "",
                               "amount": float(r["amount"] or 0), "ref": r["ref"] or "",
                               "status": r["status"] or ""} for r in rows]}
        if action == "withdraw":
            amount = float(body.get("amount") or 0)
            address = (body.get("address") or "").strip()
            if len(address) < 20:
                raise ValueError("اكتب عنوان USDT BEP-20 صحيح.")
            u = one("SELECT * FROM users WHERE user_id=?", (uid,))
            wmin = float(cfg("withdraw_min") or 10)
            if amount < wmin:
                raise ValueError("الحد الأدنى للسحب $" + str(wmin) + ".")
            if amount > float(u["balance"]):
                raise ValueError("الرصيد غير كافي. المتاح: " + money(u["balance"]))
            do_withdraw(uid, uid, amount, address)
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
