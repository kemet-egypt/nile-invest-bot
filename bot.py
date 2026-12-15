#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
NILE INVEST - Telegram task platform: bot, Mini App and admin panel.

Deposits are real USDT transfers on BNB Chain, credited automatically.
Withdrawals are reviewed in the admin panel and paid out by hand.
Standard library only.
"""
import json
import os
import random
import secrets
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

FOOT = ""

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
    "على منصة {brand}، ستنشئ طلبات منتجات ثم تُكملها وتحصل على عمولتها."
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
                     "ALTER TABLE withdrawals ADD COLUMN txid TEXT",
                     "ALTER TABLE tasks ADD COLUMN src TEXT DEFAULT 'vip'",
                     "ALTER TABLE deposits ADD COLUMN pay_token TEXT"):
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


WELCOME_TPL = (
    "أهلا {first} (@{name})! الاستعداد لمغامرة مثيرة!\n\n"
    "انضم إلينا وأكمل التحديات واربح مكافآت مجنونة وستعزز تجربة اللعب الخاصة بك بشكل كبير!\n"
    "أطلق العنان لقوة فريقك! قم بتشكيل فريق قوي واستمتع بمزيد من المرح!\n\n"
    "انقر على \"ابدأ الآن\" لفتح فصل جديد في عالم التشغيل !"
)

BOT_I18N = {
    "en": {WELCOME_TPL: (
        "Welcome {first} (@{name})! Get ready for an exciting run!\n\n"
        "Join us, finish the daily tasks and earn your rewards.\n"
        "Build your team and earn commission on your team's activity.\n\n"
        "Tap \"Start Now\" to open the app.")},
    "fr": {WELCOME_TPL: (
        "Bienvenue {first} (@{name}) ! Préparez-vous à une aventure passionnante !\n\n"
        "Rejoignez-nous, terminez les tâches du jour et gagnez vos récompenses.\n"
        "Formez votre équipe et touchez une commission sur son activité.\n\n"
        "Appuyez sur « Start Now » pour ouvrir l'application.")},
    "de": {WELCOME_TPL: (
        "Willkommen {first} (@{name})! Mach dich bereit für eine spannende Reise!\n\n"
        "Mach mit, erledige die täglichen Aufgaben und sichere dir deine Prämien.\n"
        "Baue dein Team auf und verdiene Provision an dessen Aktivität.\n\n"
        "Tippe auf \"Start Now\", um die App zu öffnen.")},
    "es": {WELCOME_TPL: (
        "¡Bienvenido {first} (@{name})! ¡Prepárate para una aventura emocionante!\n\n"
        "Únete, completa las tareas del día y gana tus recompensas.\n"
        "Forma tu equipo y gana comisión por su actividad.\n\n"
        "Pulsa \"Start Now\" para abrir la app.")},
    "ru": {WELCOME_TPL: (
        "Добро пожаловать, {first} (@{name})! Готовьтесь к интересному старту!\n\n"
        "Выполняйте ежедневные задания и получайте награды.\n"
        "Соберите команду и получайте комиссию с её активности.\n\n"
        "Нажмите «Start Now», чтобы открыть приложение.")},
    "tr": {WELCOME_TPL: (
        "Hoş geldin {first} (@{name})! Heyecanlı bir başlangıca hazır ol!\n\n"
        "Katıl, günlük görevleri tamamla ve ödüllerini kazan.\n"
        "Ekibini kur ve ekibinin hareketinden komisyon kazan.\n\n"
        "Uygulamayı açmak için \"Start Now\" düğmesine dokun.")},
    "hi": {WELCOME_TPL: (
        "स्वागत है {first} (@{name})! एक रोमांचक शुरुआत के लिए तैयार हो जाइए!\n\n"
        "जुड़िए, रोज़ के काम पूरे कीजिए और अपने इनाम पाइए।\n"
        "अपनी टीम बनाइए और उसकी गतिविधि पर कमीशन कमाइए।\n\n"
        "ऐप खोलने के लिए \"Start Now\" दबाइए।")},
    "id": {WELCOME_TPL: (
        "Selamat datang {first} (@{name})! Bersiaplah untuk awal yang seru!\n\n"
        "Bergabunglah, selesaikan tugas harian dan dapatkan hadiah Anda.\n"
        "Bentuk tim Anda dan dapatkan komisi dari aktivitas tim.\n\n"
        "Ketuk \"Start Now\" untuk membuka aplikasi.")},
    "pt": {WELCOME_TPL: (
        "Bem-vindo, {first} (@{name})! Prepare-se para um começo empolgante!\n\n"
        "Participe, conclua as tarefas do dia e ganhe suas recompensas.\n"
        "Monte sua equipe e ganhe comissão pela atividade dela.\n\n"
        "Toque em \"Start Now\" para abrir o app.")},
}

LANGS_ALL = ("ar", "en", "fr", "de", "es", "ru", "tr", "hi", "id", "pt")
_BOT_LANG_CACHE = {}


def user_lang(uid):
    """The language this user picked in the Mini App ('' or 'ar' means Arabic)."""
    try:
        if uid in _BOT_LANG_CACHE:
            return _BOT_LANG_CACHE[uid]
        r = one("SELECT lang FROM users WHERE user_id=?", (uid,))
        lg = (r["lang"] if r else "") or ""
    except Exception:
        lg = ""
    lg = lg if lg in LANGS_ALL else "ar"
    _BOT_LANG_CACHE[uid] = lg
    return lg


def bt(uid, text, **kw):
    """Translate one whole bot message. Falls back to the Arabic source when a
    translation is missing, so a message is never half translated."""
    lg = user_lang(uid)
    table = BOT_I18N.get(lg) or {}
    out = table.get(text, text)
    if kw:
        try:
            out = out.format(**kw)
        except Exception:
            out = text.format(**kw) if "{" in text else text
    return out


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
    try:
        rows = vip_table()
        if rows and lvl < len(rows):
            v = rows[lvl]
            return {"lvl": lvl, "price": float(v.get("price", 0)), "daily": float(v.get("daily", 0)),
                    "total": float(v.get("total", 0)), "tasks": int(v.get("tasks", 1))}
    except Exception:
        traceback.print_exc()
    return VIPS[lvl]


def vip_cost(cur_lvl, lvl):
    """What moving from cur_lvl to lvl actually costs: the tier's price minus
    what the tier already held has paid. Reaching VIP N therefore always costs
    price(N) in total, whether the user climbed or jumped, and a held tier is
    never charged twice. Returns None when lvl is not above cur_lvl."""
    cur = max(0, int(cur_lvl or 0))
    want = int(lvl or 0)
    if want <= cur:
        return None
    return max(0.0, round(float(vip_info(want)["price"]) - float(vip_info(cur)["price"]), 2))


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
    for row in vip_table()[:6]:
        v = vip_info(row["lvl"])
        if v["lvl"] <= u["vip"]:
            rows.append([btn(f"🔓 VIP{v['lvl']}", f"v:{v['lvl']}")])
        else:
            rows.append([btn(f"🔒 VIP{v['lvl']} — المطلوب {money(vip_cost(u['vip'], v['lvl']))}", f"v:{v['lvl']}")])
    rows.append([btn("عرض كل المستويات ➡️", "t:vip")])
    rows += tabbar("home")
    return text + FOOT, rows


def view_vip(uid):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    lines = ["سجل الترقية", "━━━━━━━━━━━━━━━", ""]
    rows = []
    for row in vip_table():
        v = vip_info(row["lvl"])
        state = "نشط ✅" if u["vip"] >= v["lvl"] else "متاح للفتح"
        lines.append(
            f"<b>VIP{v['lvl']}</b> — {state}\n"
            f"مهام يومية: {v['tasks']} · دخل يومي: {v['daily']:.2f}\n"
            f"إجمالي الربح: {v['total']:.2f} USDT\n"
            f"سعر المستوى: {v['price']:.2f} USDT\n"
        )
        if u["vip"] < v["lvl"]:
            rows.append([btn(f"افتح الآن {money(vip_cost(u['vip'], v['lvl']))} — VIP{v['lvl']}", f"v:{v['lvl']}")])
    rows += tabbar("vip")
    return "\n".join(lines) + FOOT, rows


def view_vip_detail(uid, lvl):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    v = vip_info(lvl)
    if u["vip"] >= v["lvl"]:
        state = "مفعّل ✅"
        cost = 0.0
    else:
        state = "متاح للفتح"
        cost = vip_cost(u["vip"], lvl)
    text = (
        f"<b>VIP{lvl}</b>\n━━━━━━━━━━━━━━━\n"
        f"سعر المستوى: {money(v['price'])}\n"
        f"المطلوب منك: <b>{money(cost)}</b>\n"
        f"مهام يومية: {v['tasks']}\n"
        f"دخل يومي: <b>{money(v['daily'])}</b>\n"
        f"إجمالي الربح: {money(v['total'])} USDT\n"
        f"صلاحية: 100 يوم\n\n"
        f"الحالة: {state}\n"
        f"رصيدك: <b>{money(u['balance'])}</b>"
    )
    rows = []
    if u["vip"] < v["lvl"]:
        rows.append([btn(f"افتح الآن {money(cost)}", f"vbuy:{lvl}")])
    rows.append([btn("⬅️ سجل الترقية", "t:vip")])
    rows += tabbar("vip")
    return text + FOOT, rows


def free_allowance():
    """The free daily task is its own allowance: it never takes a slot from a VIP quota."""
    try:
        v = vip_table()[0]
        return max(0, int(v.get("tasks", 1))), float(v.get("daily", 0))
    except Exception:
        traceback.print_exc()
        return 1, 1.0


def reset_vip_quota(uid):
    """A tier grants its full task count as fresh tasks, so a new tier starts a clean quota.

    The free daily task belongs to VIP0 only: opening a package drops any free task that is
    still open today, so the upgrade never leaves a free task sitting on top of the package.
    """
    x("UPDATE users SET tasks_done=0 WHERE user_id=?", (uid,))
    x("DELETE FROM tasks WHERE user_id=? AND day=? AND src='vip' AND status='progress'", (uid, today()))
    x("DELETE FROM tasks WHERE user_id=? AND day=? AND src='free' AND status='progress'", (uid, today()))


def task_counts(uid):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    day = today()
    if u["task_date"] != day:
        x("UPDATE users SET task_date=?, tasks_done=0 WHERE user_id=?", (day, uid))
        x("DELETE FROM tasks WHERE user_id=? AND day<>?", (uid, day))
        u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    lvl = int(u["vip"] or 0)
    free_n, free_income = free_allowance()
    if lvl > 0:
        # The free daily task is a VIP0-only allowance: once a package is open the daily
        # renewal hands out that package's tasks and nothing else.
        free_n = 0
    v = vip_info(u["vip"])
    vip_total = int(v["tasks"] or 0) if lvl > 0 else 0
    vip_done = int(u["tasks_done"] or 0)
    free_rows = q("SELECT * FROM tasks WHERE user_id=? AND day=? AND src='free'", (uid, day))
    if free_n and len(free_rows) < free_n:
        for _ in range(free_n - len(free_rows)):
            x("INSERT INTO tasks(user_id, day, price, income, status, ts, src) VALUES(?,?,?,?,'progress',?,'free')",
              (uid, day, round(free_income * 10, 2), round(free_income, 2), time.time()))
        free_rows = q("SELECT * FROM tasks WHERE user_id=? AND day=? AND src='free'", (uid, day))
    free_done = sum(1 for r in free_rows if r["status"] == "done")
    open_vip = one("SELECT COUNT(*) c FROM tasks WHERE user_id=? AND day=? AND src='vip' AND status='progress'",
                   (uid, day))["c"]
    if vip_total and vip_done + int(open_vip) < vip_total:
        daily = float(v["daily"] or 0)
        per = round(daily / max(1, vip_total), 2)
        tail = round(daily - per * (vip_total - 1), 2)
        start = vip_done + int(open_vip)
        for i in range(start, vip_total):
            inc = tail if i == vip_total - 1 else per
            x("INSERT INTO tasks(user_id, day, price, income, status, ts, src) VALUES(?,?,?,?,'progress',?,'vip')",
              (uid, day, round(inc * 10, 2), inc, time.time()))
    return free_n + vip_total, free_done + vip_done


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
        "منصة مهام تجارة إلكترونية: تُنشئ طلبات منتجات وتُكملها وتحصل على عمولتها.\n\n"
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
    text = "💰 تعبئة رصيد\n\nاختار المبلغ:"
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
        "الحساب هنا مربوط بتليجرام، فمفيش كلمة مرور حقيقية تتغير."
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


def deposit_chain():
    """Chain the deposit address lives on. 56 = BNB Smart Chain mainnet (real USDT)."""
    try:
        return int(cfg("deposit_chain") or 56)
    except Exception:
        return 56


def deposit_token():
    """BEP-20 token contract the deposit page charges in. Admin-editable, no redeploy."""
    tok = str(cfg("deposit_token") or "").strip()
    if re.fullmatch(r"0x[0-9a-fA-F]{40}", tok):
        return tok
    return BSC_USDT["mainnet"]


def deposit_net():
    return "mainnet" if deposit_chain() == 56 else "testnet"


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


def _pad32(hexstr):
    return str(hexstr).lower().replace("0x", "").rjust(64, "0")


def pay_links(amount, address, dep_id=0, pay_token=""):
    """Wallet handoff links: each one opens the wallet with the transfer already filled in."""
    net = deposit_net()
    chain = deposit_chain()
    token = deposit_token()
    amt = round(float(amount), 2)
    units = str(int(round(amt * 10 ** 18)))
    amt_s = ("%.8f" % amt).rstrip("0").rstrip(".")
    token_contract = token
    eip681 = "ethereum:%s@%d/transfer?address=%s&uint256=%s" % (token, chain, address, units)
    host = base_url().rstrip("/").replace("https://", "").replace("http://", "")
    path = "/p/" + pay_token if pay_token else "/pay?d=%d" % int(dep_id or 0)
    pay_url = "https://" + host + path
    # MetaMask's own send deeplink is unreliable about switching chains (open bugs #32287,
    # #37818), so it opens our page inside MetaMask's browser instead: the page switches to
    # BNB Chain, checks the chain id, and only then asks the wallet to sign.
    metamask = "https://link.metamask.io/dapp/" + host + path
    if chain == 56:
        # Trust Wallet native send: asset id carries the chain, so no wrong-network risk.
        trust = ("https://link.trustwallet.com/send?asset=c20000714_t%s&address=%s&amount=%s"
                 % (token_contract, address, amt_s))
    else:
        trust = "https://link.trustwallet.com/open_url?coin_id=%d&url=%s" % (
            20000714, urllib.parse.quote(pay_url, safe=""))
    return {"metamask": metamask, "trust": trust, "eip681": eip681, "pay": pay_url,
            "token": token_contract, "chain": chain, "units": units}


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
    "mainnet": "https://bsc-rpc.publicnode.com",
}
TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"


def rpc_call(method, params, net=None):
    net = net or bsc_network()
    url = BSC_RPC.get(net, BSC_RPC["testnet"])
    payload = json.dumps({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}).encode()
    req = urllib.request.Request(url, data=payload, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=25) as resp:
        data = json.loads(resp.read().decode("utf-8", "replace"))
    if isinstance(data, dict) and data.get("error"):
        raise RuntimeError(str(data["error"])[:120])
    return data.get("result") if isinstance(data, dict) else None


def deposit_scan(last_head):
    """One pass over the deposit address: any USDT transfer in credits its pending request."""
    addr = (str(cfg("deposit_address") or "") or "").strip()
    if len(addr) < 20 or addr.lower() == "0x" + "0" * 40:
        return last_head
    net = deposit_net()
    contract = deposit_token()
    head = int(rpc_call("eth_blockNumber", [], net), 16)
    conf = 15 if net == "mainnet" else 5
    safe = head - conf
    start = max(0, (last_head or safe - 900) - 5)
    start = max(start, safe - 1200)
    pad = "0x" + "0" * 24 + addr.lower()[2:]
    logs = rpc_call("eth_getLogs", [{
        "fromBlock": hex(start), "toBlock": hex(safe),
        "address": contract, "topics": [TRANSFER_TOPIC, None, pad]}], net) or []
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
    return safe


def deposit_watcher():
    time.sleep(6)
    last_head = 0
    while True:
        try:
            last_head = deposit_scan(last_head)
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


VIP0_WITHDRAW_MSG = ("السحب غير متاح على VIP0. لازم تفتح مستوى VIP الأول، وبعدها تقدر تسحب أرباحك.")


def do_withdraw(chat_id, uid, amount, address=""):
    amount = round(float(amount), 2)
    u0 = one("SELECT * FROM users WHERE user_id=?", (uid,))
    if int((u0["vip"] if u0 else 0) or 0) <= 0:
        send(chat_id, VIP0_WITHDRAW_MSG + FOOT)
        return False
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
    cur = int(u["vip"] or 0)
    if int(lvl) == cur:
        send(chat_id, f"VIP{lvl} مفعّل عندك بالفعل." + FOOT)
        return False
    if int(lvl) < cur:
        send(chat_id, f"أنت على VIP{cur} بالفعل، ومستواك لا ينزل." + FOOT)
        return False
    cost = vip_cost(cur, lvl)
    if cost is None:
        send(chat_id, "مستوى غير معروف." + FOOT)
        return False
    if float(u["balance"]) < cost:
        send(
            chat_id,
            f"الرصيد غير كافي لفتح VIP{lvl}.\nالمطلوب: <b>{money(cost)}</b>\n"
            f"المتاح: {money(u['balance'])}" + FOOT,
            [[btn("💰 تعبئة رصيد", "t:dep")]] + tabbar("vip"),
        )
        return False
    add_balance(uid, -cost)
    x("UPDATE users SET vip=? WHERE user_id=?", (lvl, uid))
    reset_vip_quota(uid)
    x("INSERT INTO vip_log(user_id, vip, price, ts) VALUES(?,?,?,?)", (uid, lvl, cost, time.time()))
    add_tx(uid, "vip", -cost, f"فتح مستوى VIP{lvl}")
    send(
        chat_id,
        f"👑 <b>تم فتح VIP{lvl}</b>\n\n"
        f"مهام يومية: {v['tasks']}\nدخل يومي: <b>{money(v['daily'])}</b>\n"
        f"إجمالي الربح: {money(v['total'])} USDT\nالمدفوع: <b>{money(cost)}</b>" + FOOT,
        [[btn("📋 ابدأ المهام", "t:task")]] + tabbar("vip"),
    )
    return True


def do_task_complete(chat_id, uid, task_id):
    row = one("SELECT * FROM tasks WHERE id=? AND user_id=? AND status='progress'", (task_id, uid))
    if not row:
        send(chat_id, "المهمة دي مكتملة أو مش موجودة." + FOOT, tabbar("task"))
        return
    x("UPDATE tasks SET status='done' WHERE id=?", (task_id,))
    if (row["src"] or "vip") != "free":
        x("UPDATE users SET tasks_done = tasks_done + 1 WHERE user_id=?", (uid,))
    x("UPDATE users SET total_profit = total_profit + ? WHERE user_id=?", (row["income"], uid))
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
    prize, idx, _prizes = wheel_draw()
    api("sendDice", chat_id=chat_id, emoji="🎰")
    time.sleep(4)
    x("UPDATE users SET wheel_ts=? WHERE user_id=?", (time.time(), uid))
    prize = credit_wheel(uid, prize)
    send(
        chat_id,
        f"🎡 <b>مبروك!</b>\n\nكسبت <b>{money(prize)}</b>.\n"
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
            # Payouts are manual end to end: approving marks the request paid out and the
            # admin sends the USDT from his own wallet. Nothing signs on the server.
            x("UPDATE users SET total_withdraw = total_withdraw + ? WHERE user_id=?", (r["amount"], r["user_id"]))
            if txh:
                try:
                    x("UPDATE withdrawals SET txid=? WHERE id=?", (txh, item_id))
                except Exception:
                    pass
            link = ""
            notify_user(r["user_id"], "تم السحب بنجاح بقيمة " + money(r["amount"]) + ((" | " + link) if link else ""), "wd", float(r["amount"]), txh or (r["address"] or ""), "approved")
            send(r["user_id"], f"✅ <b>تم تحويل {money(r['amount'])}</b>" + FOOT, tabbar("me"))
        x(f"UPDATE {table} SET status='approved', decided=? WHERE id=?", (time.time(), item_id))
        alog(admin_id, f"موافقة على {'تعبئة' if kind == 'dep' else 'سحب'} #{item_id}", r["user_id"], r["amount"], "")
        if kind == "wd":
            return {"msg": "تم الاعتماد. حوّل %s USDT إلى %s من محفظتك." % (money(r["amount"]), r["address"] or "")}
        return {"msg": "تم الاعتماد"}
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


PAY_HTML = r"""<!doctype html>
<html lang="ar" dir="rtl">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover">
<title>NILE INVEST</title>
<style>
*{box-sizing:border-box}
body{margin:0;font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Arial,sans-serif;background:#f6f2e9;color:#26233c}
.hd{background:linear-gradient(160deg,#f7a35c 0%,#f7a35c 40%,#e2603f 100%);color:#fff;padding:22px 18px 26px;font-weight:800;font-size:19px;letter-spacing:.5px}
.wrap{padding:0 14px 26px;margin-top:-14px}
.card{background:#fff;border-radius:12px;padding:14px;box-shadow:0 4px 14px rgba(60,30,80,.14);margin-bottom:12px}
.row{display:flex;justify-content:space-between;gap:12px;padding:9px 0;border-bottom:1px solid #eee7da;font-size:13.5px}
.row:last-child{border:0}
.row b{text-align:left;word-break:break-all}
.muted{font-size:12.5px;color:#5c5674;line-height:1.65}
.btn{width:100%;background:#2b2740;color:#fff;border:0;border-radius:10px;padding:15px;font:inherit;font-weight:700;font-size:15px;margin-top:10px}
.btn.ghost{background:#efe9dd;color:#2b2740}
.btn:disabled{opacity:.6}
.ok{color:#12855c;font-weight:700}
.err{color:#b4442a;font-weight:700}
.mono{direction:ltr;display:inline-block;font-size:11px;word-break:break-all}
.chip{display:inline-block;background:#eaf6ef;color:#12855c;border-radius:8px;padding:3px 9px;font-size:11.5px;font-weight:700}
</style>
</head>
<body>
<div class="hd">NILE INVEST</div>
<div class="wrap">
  <div class="card">
    <div class="row"><span>المبلغ</span><b id="amt">-</b></div>
    <div class="row"><span>الشبكة</span><b id="net">-</b></div>
    <div class="row"><span>إلى</span><b id="to" class="mono">-</b></div>
  </div>
  <div class="card">
    <div class="muted" id="hint">جاري تجهيز التحويل…</div>
    <button class="btn" id="pay" style="display:none">تأكيد الدفع</button>
    <button class="btn ghost" id="cp">نسخ العنوان والمبلغ</button>
  </div>
</div>
<script>
var P = __CTX__;
(function(){
  var amt = document.getElementById('amt'), net = document.getElementById('net'),
      to = document.getElementById('to'), hint = document.getElementById('hint'),
      btn = document.getElementById('pay'), cp = document.getElementById('cp');
  amt.textContent = '$' + P.amount.toFixed(2);
  net.textContent = P.chain_name + ' (BEP-20)';
  to.textContent = P.addr;
  cp.onclick = function(){
    var txt = P.addr + ' ' + P.amount.toFixed(2);
    if (navigator.clipboard) navigator.clipboard.writeText(txt);
    hint.innerHTML = '<span class="ok">تم النسخ.</span> الصق العنوان والمبلغ في أي محفظة وأرسل USDT على شبكة BEP-20.';
  };
  var eth = window.ethereum || (window.trustwallet && window.trustwallet.ethereum) || null;
  if (!eth) {
    hint.innerHTML = 'انسخ العنوان والمبلغ وأرسل من أي محفظة على شبكة BEP-20. الرصيد يضاف تلقائيًا.';
    return;
  }
  var chainHex = '0x' + P.chain.toString(16);
  hint.textContent = 'التحويل جاهز على BNB Chain. اضغط تأكيد ووافق من المحفظة.';
  btn.style.display = 'block';
  btn.onclick = async function(){
    btn.disabled = true;
    hint.textContent = 'جاري فتح المحفظة…';
    try {
      try { await eth.request({method: 'wallet_switchEthereumChain', params: [{chainId: chainHex}]}); }
      catch (e) {
        var msg = String((e && (e.message || e.code)) || '');
        if ((e && e.code === 4902) || /unrecognized|not added|unknown|missing/i.test(msg)) {
          await eth.request({method: 'wallet_addEthereumChain', params: [{
            chainId: chainHex, chainName: P.chain_name,
            nativeCurrency: {name: 'BNB', symbol: 'BNB', decimals: 18},
            rpcUrls: [P.rpc], blockExplorerUrls: [P.explorer]
          }]});
        }
      }
      var cid = await eth.request({method: 'eth_chainId'});
      if (String(cid).toLowerCase() !== chainHex.toLowerCase()) {
        btn.disabled = false;
        hint.innerHTML = '<span class="err">محفظتك على شبكة تانية.</span><br><span class="muted">' +
          'غيّر الشبكة إلى ' + P.chain_name + ' ثم اضغط تأكيد تاني، أو انسخ العنوان والمبلغ وأرسل من أي محفظة.</span>';
        return;
      }
      var accs = await eth.request({method: 'eth_requestAccounts'});
      var from = accs && accs[0];
      var hash = await eth.request({method: 'eth_sendTransaction',
        params: [{from: from, to: P.token, data: P.data}]});
      hint.innerHTML = '<span class="ok">تم إرسال التحويل.</span><br><span class="mono">' + hash + '</span>' +
        '<br><span class="muted">ارجع للتطبيق، الرصيد يضاف تلقائيًا بعد التأكيد.</span>';
      btn.textContent = 'تم';
    } catch (e) {
      btn.disabled = false;
      hint.innerHTML = '<span class="err">لم يتم التحويل.</span><br><span class="muted">' +
        String((e && (e.message || e.code)) || e) + '</span>';
    }
  };
})();
</script>
</body>
</html>"""


def pay_page(qs, token=""):
    """Standalone page opened inside a wallet browser: sends the prepared transfer on tap."""
    try:
        dep_id = int((qs.get("d") or ["0"])[0])
    except Exception:
        dep_id = 0
    if token:
        row = one("SELECT id FROM deposits WHERE pay_token=?", (token,))
        dep_id = int(row["id"]) if row else 0
    net = deposit_net()
    chain = deposit_chain()
    token = deposit_token()
    addr = (str(cfg("deposit_address") or "") or "").strip()
    dep = one("SELECT * FROM deposits WHERE id=?", (dep_id,)) if dep_id else None
    amount = round(float(dep["amount"]), 2) if dep else 0.0
    units = int(round(amount * 10 ** 18))
    ctx = {
        "amount": amount,
        "addr": addr,
        "token": token,
        "chain": chain,
        "chain_name": "BNB Smart Chain" if chain == 56 else "BNB Smart Chain Testnet",
        "units": str(units),
        "data": "0xa9059cbb" + _pad32(addr) + _pad32(hex(units)[2:]),
        "dep": dep_id,
        "rpc": BSC_RPC.get(net, BSC_RPC["testnet"]),
        "explorer": "https://bscscan.com" if chain == 56 else "https://testnet.bscscan.com",
    }
    return PAY_HTML.replace("__CTX__", json.dumps(ctx))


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
    "deposit_token": "0x55d398326f99059fF775485246999027B3197955",
    "deposit_chain": 56,
    "deposit_min": "10",
    "withdraw_min": "10",
    "ref_levels": "10,5,3,1,1",
    "announce2": "",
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


WHEEL_CAP = 5.0
WHEEL_DEFAULT = [(0.10, 40.0), (0.25, 30.0), (0.50, 15.0), (1.00, 10.0), (2.00, 4.0), (5.00, 1.0)]


def wheel_table():
    """Prize table, clamped to the cap so no edit can lift a prize above it."""
    v = cfg("wheel")
    rows = []
    if isinstance(v, list) and v:
        for p in v:
            try:
                prize = float(p["prize"])
                weight = float(p["weight"])
            except Exception:
                continue
            if prize <= 0 or weight <= 0:
                continue
            rows.append((min(prize, WHEEL_CAP), weight))
    if not rows:
        rows = list(WHEEL_DEFAULT)
    return rows


def wheel_draw():
    """Pick a segment. Returns (prize, index, prizes) so the wheel can stop on it."""
    table = wheel_table()
    prizes = [p for p, w in table]
    weights = [w for p, w in table]
    idx = random.choices(range(len(prizes)), weights=weights, k=1)[0]
    prize = round(min(float(prizes[idx]), WHEEL_CAP), 2)
    return prize, idx, [round(p, 2) for p in prizes]


def credit_wheel(uid, prize):
    """The single place a wheel prize is paid: nothing above the cap leaves here."""
    prize = round(min(float(prize), WHEEL_CAP), 2)
    add_balance(uid, prize)
    add_tx(uid, "wheel", prize, "جائزة عجلة الحظ")
    return prize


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
    prize, idx, prizes = wheel_draw()
    x("UPDATE users SET wheel_ts=? WHERE user_id=?", (time.time(), uid))
    prize = credit_wheel(uid, prize)
    return {"prize": prize, "index": idx, "prizes": prizes}


def start_view(uid):
    u = one("SELECT * FROM users WHERE user_id=?", (uid,))
    name = u["username"] or u["first_name"] or ""
    first = u["first_name"] or name
    text = bt(uid, WELCOME_TPL, first=first, name=name)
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
        if p == "/pay":
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            return self._send(200, pay_page(qs), CTYPES["html"])
        if p.startswith("/p/"):
            return self._send(200, pay_page({}, p[3:].strip("/")), CTYPES["html"])
        if p in ("/health", "/healthz"):
            return self._send(200, "nile-invest: ok\n", "text/plain; charset=utf-8")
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
            reset_vip_quota(tid)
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
                for k in ("brand", "theme_a", "theme_b", "deposit_address", "deposit_min", "withdraw_min",
                          "announce2", "ref_levels", "deposit_token", "deposit_chain"):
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
                    "deposit_token": deposit_token(), "deposit_chain": deposit_chain(),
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
            dmin = float(cfg("deposit_min") or 10)
            if amount < dmin - 0.000001:
                raise ValueError("أقل مبلغ للتعبئة $" + ("%g" % dmin) + ".")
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
            tok = secrets.token_urlsafe(9).replace("-", "").replace("_", "")[:12]
            cur = x("INSERT INTO deposits(user_id, amount, method, status, ts, txid, flag, pay_token) "
                    "VALUES(?,?,?,'pending',?,?,?,?)",
                    (uid, exp, method, time.time(), "", flag, tok))
            dep_id = int(getattr(cur, "lastrowid", 0) or 0)
            add_tx(uid, "deposit", 0, "طلب تعبئة %s — قيد المراجعة" % money(exp))
            return {"ok": True, "address": addr, "amount": exp, "dep": dep_id, "token": tok,
                    "net": deposit_net(), "links": pay_links(exp, addr, dep_id, tok),
                    "msg": "افتح محفظتك وكمّل التحويل، والرصيد يضاف تلقائياً"}
        if action == "dep/status":
            did = int(body.get("id") or 0)
            r = (one("SELECT * FROM deposits WHERE id=? AND user_id=?", (did, uid)) if did else
                 one("SELECT * FROM deposits WHERE user_id=? ORDER BY id DESC LIMIT 1", (uid,)))
            if not r:
                return {"status": "none"}
            return {"id": r["id"], "amount": float(r["amount"]), "status": r["status"],
                    "txid": r["txid"] or ""}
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
            u = one("SELECT * FROM users WHERE user_id=?", (uid,))
            if int((u["vip"] if u else 0) or 0) <= 0:
                raise ValueError(VIP0_WITHDRAW_MSG)
            if not re.fullmatch(r"0x[0-9a-fA-F]{40}", address):
                raise ValueError("اكتب عنوان USDT BEP-20 صحيح.")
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
            cur = int(u["vip"] or 0)
            if lvl == cur:
                raise ValueError("VIP%d مفعّل عندك بالفعل." % lvl)
            if lvl < cur:
                raise ValueError("أنت على VIP%d بالفعل، ومستواك لا ينزل." % cur)
            if lvl not in [int(row["lvl"]) for row in vip_table()]:
                raise ValueError("مستوى غير معروف.")
            cost = vip_cost(cur, lvl)
            if float(u["balance"]) < cost:
                raise ValueError("الرصيد غير كافٍ. المطلوب " + money(cost))
            do_buy_vip(uid, uid, lvl)
            return {"ok": True, "msg": "تم فتح VIP%d." % lvl, "cost": cost}
        if action == "task/complete":
            tid = int(body.get("id") or 0)
            row = one("SELECT * FROM tasks WHERE id=? AND user_id=? AND status='progress'", (tid, uid))
            if not row:
                raise ValueError("المهمة مكتملة أو غير موجودة.")
            do_task_complete(uid, uid, tid)
            return {"ok": True, "msg": "تمت المهمة. الدخل " + money(row["income"])}
        if action == "wheel":
            out = web_spin(uid)
            return {"ok": True, "prize": out["prize"], "index": out["index"],
                    "prizes": out["prizes"], "msg": "مبروك! كسبت " + money(out["prize"])}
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
                               "address": (r["address"] or "") if kind == "wd" else "",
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
            description="منصة مهام تجارة إلكترونية — أكمل المهام اليومية واربح عمولتك.")
        try:
            api("setChatMenuButton", menu_button=json.dumps(
                {"type": "web_app", "text": "فتح التطبيق", "web_app": {"url": APP_URL}}))
        except Exception:
            traceback.print_exc()
        api("setMyShortDescription",
            short_description="منصة مهام تجارة إلكترونية — اربح عمولتك اليومية.")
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


OLD_DEMO_ANNOUNCE = ("تنبيه: هذه نسخة محاكاة بالكامل. كل الأرصدة والأرباح والمهام افتراضية، "
                     "ولا توجد أموال حقيقية ولا مدفوعات حقيقية.")


def fix_wheel_payouts():
    """One-time: reverse every wheel payout above the cap and leave a trace of it."""
    if setting("wheel_cap_fix", ""):
        return
    rows = q("SELECT * FROM txs WHERE kind='wheel' AND amount > ? ORDER BY id", (WHEEL_CAP,))
    total = 0.0
    done = []
    for r in rows:
        amt = float(r["amount"] or 0)
        if amt <= WHEEL_CAP:
            continue
        u = one("SELECT balance, total_profit FROM users WHERE user_id=?", (r["user_id"],))
        bal = float((u["balance"] if u else 0) or 0)
        tp = float((u["total_profit"] if u else 0) or 0)
        take = min(amt, max(0.0, bal))
        if take > 0:
            add_balance(r["user_id"], -take)
        x("UPDATE users SET total_profit=? WHERE user_id=?", (max(0.0, tp - amt), r["user_id"]))
        add_tx(r["user_id"], "wheel", -take, "عكس جائزة عجلة غير صحيحة #%s" % r["id"])
        notify_user(r["user_id"], "تم تصحيح جائزة عجلة الحظ غير صحيحة بقيمة " + money(amt),
                    "wheel", -take, "", "rejected")
        total += take
        done.append({"user": r["user_id"], "tx": r["id"], "amount": amt, "taken": round(take, 2)})
        print("WHEEL_REVERSAL user=%s tx=%s amount=%.2f taken=%.2f" % (r["user_id"], r["id"], amt, take), flush=True)
    set_setting("wheel_cap_fix", json.dumps({"at": time.time(), "total": round(total, 2), "items": done}))
    print("WHEEL_REVERSAL_TOTAL %.2f over %d rows" % (total, len(done)), flush=True)


def drop_demo_announce():
    """Clear the old simulation notice if it is still the stored value."""
    try:
        cur = cfg("announce2")
        if isinstance(cur, str) and cur.strip() == OLD_DEMO_ANNOUNCE:
            set_cfg("announce2", "")
    except Exception:
        traceback.print_exc()


def main():
    init_db()
    drop_demo_announce()
    try:
        fix_wheel_payouts()
    except Exception:
        traceback.print_exc()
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
    print("nile invest bot up", flush=True)
    main()
