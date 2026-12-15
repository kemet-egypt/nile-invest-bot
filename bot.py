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

BOT_I18N_EXTRA = {
    "en": {
        "عمولة إحالة مستوى {lvl} بقيمة {amt}": "Level {lvl} referral commission of {amt}",
        "عمولة إحالة مستوى {lvl} ({pct}%)": "Level {lvl} referral commission ({pct}%)",
        "تم الإيداع بنجاح بقيمة {amt}": "Deposit of {amt} completed",
        "تحديث من الإدارة على رصيدك: {act} {amt} — رصيدك الآن {bal}": "Admin update on your balance: {act} {amt}. Your balance is now {bal}",
        "تم السحب بنجاح بقيمة {amt}": "Withdrawal of {amt} sent",
        "تم رفض طلب الإيداع بقيمة {amt}": "Your deposit request of {amt} was rejected",
        "تم رفض طلب السحب بقيمة {amt}": "Your withdrawal request of {amt} was rejected",
        "تم تحديث مستواك إلى VIP{lvl} من الإدارة.": "An admin updated your level to VIP{lvl}.",
        "تم تصحيح جائزة عجلة الحظ غير صحيحة بقيمة {amt}": "An incorrect wheel prize of {amt} was corrected",
        "تعبئة تلقائية #{id}": "Automatic deposit #{id}",
        "طلب تعبئة {amt} — قيد المراجعة": "Deposit request {amt}, under review",
        "طلب سحب {amt} — قيد المراجعة": "Withdrawal request {amt}, under review",
        "فتح مستوى VIP{lvl}": "Unlocked VIP{lvl}",
        "عمولة إتمام مهمة": "Task completion commission",
        "تعبئة رصيد معتمدة #{id}": "Approved deposit #{id}",
        "إرجاع سحب مرفوض #{id}": "Rejected withdrawal returned #{id}",
        "جائزة عجلة الحظ": "Wheel prize",
        "عكس جائزة عجلة غير صحيحة #{id}": "Reversed incorrect wheel prize #{id}",
        "إضافة رصيد": "Balance added",
        "خصم رصيد": "Balance deducted",
        "تعيين رصيد": "Balance set",
        "حسابك موقوف. تواصل مع الدعم.": "Your account is suspended. Contact support.",
    },
    "fr": {
        "عمولة إحالة مستوى {lvl} بقيمة {amt}": "Commission de parrainage niveau {lvl} : {amt}",
        "عمولة إحالة مستوى {lvl} ({pct}%)": "Commission de parrainage niveau {lvl} ({pct}%)",
        "تم الإيداع بنجاح بقيمة {amt}": "Dépôt de {amt} effectué",
        "تحديث من الإدارة على رصيدك: {act} {amt} — رصيدك الآن {bal}": "Mise à jour de l'admin sur votre solde : {act} {amt}. Votre solde est maintenant {bal}",
        "تم السحب بنجاح بقيمة {amt}": "Retrait de {amt} envoyé",
        "تم رفض طلب الإيداع بقيمة {amt}": "Votre demande de dépôt de {amt} a été refusée",
        "تم رفض طلب السحب بقيمة {amt}": "Votre demande de retrait de {amt} a été refusée",
        "تم تحديث مستواك إلى VIP{lvl} من الإدارة.": "Un admin a passé votre niveau à VIP{lvl}.",
        "تم تصحيح جائزة عجلة الحظ غير صحيحة بقيمة {amt}": "Un prix de roue incorrect de {amt} a été corrigé",
        "تعبئة تلقائية #{id}": "Dépôt automatique n°{id}",
        "طلب تعبئة {amt} — قيد المراجعة": "Demande de dépôt {amt}, en cours d'examen",
        "طلب سحب {amt} — قيد المراجعة": "Demande de retrait {amt}, en cours d'examen",
        "فتح مستوى VIP{lvl}": "VIP{lvl} débloqué",
        "عمولة إتمام مهمة": "Commission de tâche terminée",
        "تعبئة رصيد معتمدة #{id}": "Dépôt approuvé n°{id}",
        "إرجاع سحب مرفوض #{id}": "Retrait refusé remboursé n°{id}",
        "جائزة عجلة الحظ": "Prix de la roue",
        "عكس جائزة عجلة غير صحيحة #{id}": "Prix de roue incorrect annulé n°{id}",
        "إضافة رصيد": "Solde ajouté",
        "خصم رصيد": "Solde déduit",
        "تعيين رصيد": "Solde défini",
        "حسابك موقوف. تواصل مع الدعم.": "Votre compte est suspendu. Contactez le support.",
    },
    "de": {
        "عمولة إحالة مستوى {lvl} بقيمة {amt}": "Empfehlungsprovision Stufe {lvl}: {amt}",
        "عمولة إحالة مستوى {lvl} ({pct}%)": "Empfehlungsprovision Stufe {lvl} ({pct}%)",
        "تم الإيداع بنجاح بقيمة {amt}": "Einzahlung von {amt} abgeschlossen",
        "تحديث من الإدارة على رصيدك: {act} {amt} — رصيدك الآن {bal}": "Admin-Update zu deinem Guthaben: {act} {amt}. Dein Guthaben beträgt jetzt {bal}",
        "تم السحب بنجاح بقيمة {amt}": "Auszahlung von {amt} gesendet",
        "تم رفض طلب الإيداع بقيمة {amt}": "Deine Einzahlungsanfrage über {amt} wurde abgelehnt",
        "تم رفض طلب السحب بقيمة {amt}": "Deine Auszahlungsanfrage über {amt} wurde abgelehnt",
        "تم تحديث مستواك إلى VIP{lvl} من الإدارة.": "Ein Admin hat deine Stufe auf VIP{lvl} gesetzt.",
        "تم تصحيح جائزة عجلة الحظ غير صحيحة بقيمة {amt}": "Ein falscher Radgewinn über {amt} wurde korrigiert",
        "تعبئة تلقائية #{id}": "Automatische Einzahlung #{id}",
        "طلب تعبئة {amt} — قيد المراجعة": "Einzahlungsanfrage {amt}, in Prüfung",
        "طلب سحب {amt} — قيد المراجعة": "Auszahlungsanfrage {amt}, in Prüfung",
        "فتح مستوى VIP{lvl}": "VIP{lvl} freigeschaltet",
        "عمولة إتمام مهمة": "Provision für abgeschlossene Aufgabe",
        "تعبئة رصيد معتمدة #{id}": "Genehmigte Einzahlung #{id}",
        "إرجاع سحب مرفوض #{id}": "Abgelehnte Auszahlung zurückgebucht #{id}",
        "جائزة عجلة الحظ": "Radgewinn",
        "عكس جائزة عجلة غير صحيحة #{id}": "Falscher Radgewinn storniert #{id}",
        "إضافة رصيد": "Guthaben hinzugefügt",
        "خصم رصيد": "Guthaben abgezogen",
        "تعيين رصيد": "Guthaben gesetzt",
        "حسابك موقوف. تواصل مع الدعم.": "Dein Konto ist gesperrt. Kontaktiere den Support.",
    },
    "es": {
        "عمولة إحالة مستوى {lvl} بقيمة {amt}": "Comisión de referidos nivel {lvl}: {amt}",
        "عمولة إحالة مستوى {lvl} ({pct}%)": "Comisión de referidos nivel {lvl} ({pct}%)",
        "تم الإيداع بنجاح بقيمة {amt}": "Depósito de {amt} completado",
        "تحديث من الإدارة على رصيدك: {act} {amt} — رصيدك الآن {bal}": "Actualización del admin en tu saldo: {act} {amt}. Tu saldo ahora es {bal}",
        "تم السحب بنجاح بقيمة {amt}": "Retiro de {amt} enviado",
        "تم رفض طلب الإيداع بقيمة {amt}": "Tu solicitud de depósito de {amt} fue rechazada",
        "تم رفض طلب السحب بقيمة {amt}": "Tu solicitud de retiro de {amt} fue rechazada",
        "تم تحديث مستواك إلى VIP{lvl} من الإدارة.": "Un admin actualizó tu nivel a VIP{lvl}.",
        "تم تصحيح جائزة عجلة الحظ غير صحيحة بقيمة {amt}": "Se corrigió un premio de ruleta incorrecto de {amt}",
        "تعبئة تلقائية #{id}": "Depósito automático #{id}",
        "طلب تعبئة {amt} — قيد المراجعة": "Solicitud de depósito {amt}, en revisión",
        "طلب سحب {amt} — قيد المراجعة": "Solicitud de retiro {amt}, en revisión",
        "فتح مستوى VIP{lvl}": "VIP{lvl} desbloqueado",
        "عمولة إتمام مهمة": "Comisión por tarea completada",
        "تعبئة رصيد معتمدة #{id}": "Depósito aprobado #{id}",
        "إرجاع سحب مرفوض #{id}": "Retiro rechazado devuelto #{id}",
        "جائزة عجلة الحظ": "Premio de la ruleta",
        "عكس جائزة عجلة غير صحيحة #{id}": "Premio de ruleta incorrecto revertido #{id}",
        "إضافة رصيد": "Saldo añadido",
        "خصم رصيد": "Saldo deducido",
        "تعيين رصيد": "Saldo establecido",
        "حسابك موقوف. تواصل مع الدعم.": "Tu cuenta está suspendida. Contacta con soporte.",
    },
    "ru": {
        "عمولة إحالة مستوى {lvl} بقيمة {amt}": "Партнёрская комиссия уровня {lvl}: {amt}",
        "عمولة إحالة مستوى {lvl} ({pct}%)": "Партнёрская комиссия уровня {lvl} ({pct}%)",
        "تم الإيداع بنجاح بقيمة {amt}": "Пополнение на {amt} выполнено",
        "تحديث من الإدارة على رصيدك: {act} {amt} — رصيدك الآن {bal}": "Обновление от администратора: {act} {amt}. Ваш баланс теперь {bal}",
        "تم السحب بنجاح بقيمة {amt}": "Вывод {amt} отправлен",
        "تم رفض طلب الإيداع بقيمة {amt}": "Заявка на пополнение на {amt} отклонена",
        "تم رفض طلب السحب بقيمة {amt}": "Заявка на вывод {amt} отклонена",
        "تم تحديث مستواك إلى VIP{lvl} من الإدارة.": "Администратор изменил ваш уровень на VIP{lvl}.",
        "تم تصحيح جائزة عجلة الحظ غير صحيحة بقيمة {amt}": "Неверный приз колеса на {amt} исправлен",
        "تعبئة تلقائية #{id}": "Автопополнение #{id}",
        "طلب تعبئة {amt} — قيد المراجعة": "Заявка на пополнение {amt}, на проверке",
        "طلب سحب {amt} — قيد المراجعة": "Заявка на вывод {amt}, на проверке",
        "فتح مستوى VIP{lvl}": "Открыт VIP{lvl}",
        "عمولة إتمام مهمة": "Комиссия за выполненную задачу",
        "تعبئة رصيد معتمدة #{id}": "Пополнение подтверждено #{id}",
        "إرجاع سحب مرفوض #{id}": "Возврат по отклонённому выводу #{id}",
        "جائزة عجلة الحظ": "Приз колеса",
        "عكس جائزة عجلة غير صحيحة #{id}": "Отменён неверный приз колеса #{id}",
        "إضافة رصيد": "Баланс пополнен",
        "خصم رصيد": "Баланс списан",
        "تعيين رصيد": "Баланс установлен",
        "حسابك موقوف. تواصل مع الدعم.": "Ваш аккаунт заблокирован. Свяжитесь с поддержкой.",
    },
    "tr": {
        "عمولة إحالة مستوى {lvl} بقيمة {amt}": "Seviye {lvl} davet komisyonu: {amt}",
        "عمولة إحالة مستوى {lvl} ({pct}%)": "Seviye {lvl} davet komisyonu ({pct}%)",
        "تم الإيداع بنجاح بقيمة {amt}": "{amt} tutarında yükleme tamamlandı",
        "تحديث من الإدارة على رصيدك: {act} {amt} — رصيدك الآن {bal}": "Yönetici bakiyenizde güncelleme yaptı: {act} {amt}. Yeni bakiyeniz {bal}",
        "تم السحب بنجاح بقيمة {amt}": "{amt} tutarında çekim gönderildi",
        "تم رفض طلب الإيداع بقيمة {amt}": "{amt} tutarındaki yükleme talebiniz reddedildi",
        "تم رفض طلب السحب بقيمة {amt}": "{amt} tutarındaki çekim talebiniz reddedildi",
        "تم تحديث مستواك إلى VIP{lvl} من الإدارة.": "Yönetici seviyenizi VIP{lvl} yaptı.",
        "تم تصحيح جائزة عجلة الحظ غير صحيحة بقيمة {amt}": "{amt} tutarındaki hatalı çark ödülü düzeltildi",
        "تعبئة تلقائية #{id}": "Otomatik yükleme #{id}",
        "طلب تعبئة {amt} — قيد المراجعة": "Yükleme talebi {amt}, inceleniyor",
        "طلب سحب {amt} — قيد المراجعة": "Çekim talebi {amt}, inceleniyor",
        "فتح مستوى VIP{lvl}": "VIP{lvl} açıldı",
        "عمولة إتمام مهمة": "Görev tamamlama komisyonu",
        "تعبئة رصيد معتمدة #{id}": "Onaylanan yükleme #{id}",
        "إرجاع سحب مرفوض #{id}": "Reddedilen çekim iade edildi #{id}",
        "جائزة عجلة الحظ": "Çark ödülü",
        "عكس جائزة عجلة غير صحيحة #{id}": "Hatalı çark ödülü geri alındı #{id}",
        "إضافة رصيد": "Bakiye eklendi",
        "خصم رصيد": "Bakiye düşüldü",
        "تعيين رصيد": "Bakiye ayarlandı",
        "حسابك موقوف. تواصل مع الدعم.": "Hesabınız askıya alındı. Destek ile iletişime geçin.",
    },
    "hi": {
        "عمولة إحالة مستوى {lvl} بقيمة {amt}": "लेवल {lvl} रेफ़रल कमीशन: {amt}",
        "عمولة إحالة مستوى {lvl} ({pct}%)": "लेवल {lvl} रेफ़रल कमीशन ({pct}%)",
        "تم الإيداع بنجاح بقيمة {amt}": "{amt} की जमा पूरी हुई",
        "تحديث من الإدارة على رصيدك: {act} {amt} — رصيدك الآن {bal}": "एडमिन ने आपके बैलेंस में बदलाव किया: {act} {amt}. अब आपका बैलेंस {bal}",
        "تم السحب بنجاح بقيمة {amt}": "{amt} की निकासी भेज दी गई",
        "تم رفض طلب الإيداع بقيمة {amt}": "{amt} की जमा माँग अस्वीकार हुई",
        "تم رفض طلب السحب بقيمة {amt}": "{amt} की निकासी की माँग अस्वीकार हुई",
        "تم تحديث مستواك إلى VIP{lvl} من الإدارة.": "एडमिन ने आपका लेवल VIP{lvl} कर दिया।",
        "تم تصحيح جائزة عجلة الحظ غير صحيحة بقيمة {amt}": "{amt} का ग़लत पहिया इनाम ठीक किया गया",
        "تعبئة تلقائية #{id}": "स्वतः जमा #{id}",
        "طلب تعبئة {amt} — قيد المراجعة": "जमा माँग {amt}, समीक्षा में",
        "طلب سحب {amt} — قيد المراجعة": "निकासी माँग {amt}, समीक्षा में",
        "فتح مستوى VIP{lvl}": "VIP{lvl} खुला",
        "عمولة إتمام مهمة": "टास्क पूरा होने का कमीशन",
        "تعبئة رصيد معتمدة #{id}": "स्वीकृत जमा #{id}",
        "إرجاع سحب مرفوض #{id}": "अस्वीकृत निकासी लौटाई गई #{id}",
        "جائزة عجلة الحظ": "पहिया इनाम",
        "عكس جائزة عجلة غير صحيحة #{id}": "ग़लत पहिया इनाम वापस लिया #{id}",
        "إضافة رصيد": "बैलेंस जोड़ा गया",
        "خصم رصيد": "बैलेंस घटाया गया",
        "تعيين رصيد": "बैलेंस सेट किया गया",
        "حسابك موقوف. تواصل مع الدعم.": "आपका खाता निलंबित है। सहायता से संपर्क कीजिए।",
    },
    "id": {
        "عمولة إحالة مستوى {lvl} بقيمة {amt}": "Komisi referral level {lvl}: {amt}",
        "عمولة إحالة مستوى {lvl} ({pct}%)": "Komisi referral level {lvl} ({pct}%)",
        "تم الإيداع بنجاح بقيمة {amt}": "Setoran {amt} berhasil",
        "تحديث من الإدارة على رصيدك: {act} {amt} — رصيدك الآن {bal}": "Pembaruan admin pada saldo Anda: {act} {amt}. Saldo Anda sekarang {bal}",
        "تم السحب بنجاح بقيمة {amt}": "Penarikan {amt} terkirim",
        "تم رفض طلب الإيداع بقيمة {amt}": "Permintaan setoran {amt} Anda ditolak",
        "تم رفض طلب السحب بقيمة {amt}": "Permintaan penarikan {amt} Anda ditolak",
        "تم تحديث مستواك إلى VIP{lvl} من الإدارة.": "Admin mengubah level Anda ke VIP{lvl}.",
        "تم تصحيح جائزة عجلة الحظ غير صحيحة بقيمة {amt}": "Hadiah roda yang salah sebesar {amt} telah diperbaiki",
        "تعبئة تلقائية #{id}": "Setoran otomatis #{id}",
        "طلب تعبئة {amt} — قيد المراجعة": "Permintaan setoran {amt}, sedang ditinjau",
        "طلب سحب {amt} — قيد المراجعة": "Permintaan penarikan {amt}, sedang ditinjau",
        "فتح مستوى VIP{lvl}": "VIP{lvl} terbuka",
        "عمولة إتمام مهمة": "Komisi penyelesaian tugas",
        "تعبئة رصيد معتمدة #{id}": "Setoran disetujui #{id}",
        "إرجاع سحب مرفوض #{id}": "Penarikan ditolak, dana dikembalikan #{id}",
        "جائزة عجلة الحظ": "Hadiah roda",
        "عكس جائزة عجلة غير صحيحة #{id}": "Hadiah roda yang salah dibatalkan #{id}",
        "إضافة رصيد": "Saldo ditambahkan",
        "خصم رصيد": "Saldo dikurangi",
        "تعيين رصيد": "Saldo diatur",
        "حسابك موقوف. تواصل مع الدعم.": "Akun Anda ditangguhkan. Hubungi dukungan.",
    },
    "pt": {
        "عمولة إحالة مستوى {lvl} بقيمة {amt}": "Comissão de indicação nível {lvl}: {amt}",
        "عمولة إحالة مستوى {lvl} ({pct}%)": "Comissão de indicação nível {lvl} ({pct}%)",
        "تم الإيداع بنجاح بقيمة {amt}": "Depósito de {amt} concluído",
        "تحديث من الإدارة على رصيدك: {act} {amt} — رصيدك الآن {bal}": "Atualização do admin no seu saldo: {act} {amt}. Seu saldo agora é {bal}",
        "تم السحب بنجاح بقيمة {amt}": "Saque de {amt} enviado",
        "تم رفض طلب الإيداع بقيمة {amt}": "Seu pedido de depósito de {amt} foi recusado",
        "تم رفض طلب السحب بقيمة {amt}": "Seu pedido de saque de {amt} foi recusado",
        "تم تحديث مستواك إلى VIP{lvl} من الإدارة.": "Um admin alterou seu nível para VIP{lvl}.",
        "تم تصحيح جائزة عجلة الحظ غير صحيحة بقيمة {amt}": "Um prêmio de roleta incorreto de {amt} foi corrigido",
        "تعبئة تلقائية #{id}": "Depósito automático #{id}",
        "طلب تعبئة {amt} — قيد المراجعة": "Pedido de depósito {amt}, em análise",
        "طلب سحب {amt} — قيد المراجعة": "Pedido de saque {amt}, em análise",
        "فتح مستوى VIP{lvl}": "VIP{lvl} liberado",
        "عمولة إتمام مهمة": "Comissão por tarefa concluída",
        "تعبئة رصيد معتمدة #{id}": "Depósito aprovado #{id}",
        "إرجاع سحب مرفوض #{id}": "Saque recusado devolvido #{id}",
        "جائزة عجلة الحظ": "Prêmio da roleta",
        "عكس جائزة عجلة غير صحيحة #{id}": "Prêmio de roleta incorreto revertido #{id}",
        "إضافة رصيد": "Saldo adicionado",
        "خصم رصيد": "Saldo debitado",
        "تعيين رصيد": "Saldo definido",
        "حسابك موقوف. تواصل مع الدعم.": "Sua conta está suspensa. Fale com o suporte.",
    },
}
for _lg, _d in BOT_I18N_EXTRA.items():
    BOT_I18N.setdefault(_lg, {}).update(_d)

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
            add_tx(payee, "ref", bonus, bt(payee, "عمولة إحالة مستوى {lvl} ({pct}%)", lvl=lvl, pct=pct_s))
            notify_user(payee, bt(payee, "عمولة إحالة مستوى {lvl} بقيمة {amt}", lvl=lvl, amt=money(bonus)), "ref", float(bonus), "", "approved")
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
    add_tx(dep["user_id"], "deposit", dep["amount"], bt(dep["user_id"], "تعبئة تلقائية #{id}", id=dep["id"]))
    pay_referral(dep["user_id"], dep["amount"])
    notify_user(dep["user_id"], bt(dep["user_id"], "تم الإيداع بنجاح بقيمة {amt}", amt=money(dep["amount"])), "dep",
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
    add_tx(uid, "deposit", 0, bt(uid, "طلب تعبئة {amt} — قيد المراجعة", amt=money(amount)))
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
    add_tx(uid, "withdraw", -amount, bt(uid, "طلب سحب {amt} — قيد المراجعة", amt=money(amount)))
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
    add_tx(uid, "vip", -cost, bt(uid, "فتح مستوى VIP{lvl}", lvl=lvl))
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
    add_tx(uid, "task", row["income"], bt(uid, "عمولة إتمام مهمة"))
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
        send(chat_id, bt(uid, "حسابك موقوف. تواصل مع الدعم."))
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
        notify_user(target, bt(target, "تحديث من الإدارة على رصيدك: {act} {amt} — رصيدك الآن {bal}", act=bt(target, act), amt=money(amount), bal=money(bal)),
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
            add_tx(r["user_id"], "deposit", r["amount"], bt(r["user_id"], "تعبئة رصيد معتمدة #{id}", id=item_id))
            pay_referral(r["user_id"], r["amount"])
            notify_user(r["user_id"], bt(r["user_id"], "تم الإيداع بنجاح بقيمة {amt}", amt=money(r["amount"])), "dep", float(r["amount"]), r["txid"] or "", "approved")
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
            notify_user(r["user_id"], bt(r["user_id"], "تم السحب بنجاح بقيمة {amt}", amt=money(r["amount"])) + ((" | " + link) if link else ""), "wd", float(r["amount"]), txh or (r["address"] or ""), "approved")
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
            add_tx(r["user_id"], "withdraw", r["amount"], bt(r["user_id"], "إرجاع سحب مرفوض #{id}", id=item_id))
        alog(admin_id, f"رفض {'تعبئة' if kind == 'dep' else 'سحب'} #{item_id}", r["user_id"], r["amount"], "")
        _rej = "تم رفض طلب الإيداع بقيمة {amt}" if kind == "dep" else "تم رفض طلب السحب بقيمة {amt}"
        notify_user(r["user_id"], bt(r["user_id"], _rej, amt=money(r["amount"])),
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
    add_tx(uid, "wheel", prize, bt(uid, "جائزة عجلة الحظ"))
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
            notify_user(tid, bt(tid, "تم تحديث مستواك إلى VIP{lvl} من الإدارة.", lvl=lvl))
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
            add_tx(uid, "deposit", 0, bt(uid, "طلب تعبئة {amt} — قيد المراجعة", amt=money(exp)))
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
                send(tid, bt(tid, "تم تحديث مستواك إلى VIP{lvl} من الإدارة.", lvl=lvl))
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
        add_tx(r["user_id"], "wheel", -take, bt(r["user_id"], "عكس جائزة عجلة غير صحيحة #{id}", id=r["id"]))
        notify_user(r["user_id"], bt(r["user_id"], "تم تصحيح جائزة عجلة الحظ غير صحيحة بقيمة {amt}", amt=money(amt)),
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
