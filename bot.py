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
    "eNrUvWuXG0dyKPhXUuJoAAwBNFB4NBpNUtZrRrorydohRd97SC5PASg0SgRQUKGAbqrd51gipdHIvrvH5/jTftodnRlKtCialjQa+uP+iu6v/i"
    "UbEfmozKysApqUbN+xxS5U5SMyMzJeGRlx/KI/moXz+iSZTV/ssxcvvTCKhsndRcDwzZWb80v4l039+cHlmy/68c0X2SiM4TFOpjdfpO+BP8K/"
    "syDx2XDix8sgge+rZFzr8RL0Ze7PAni9DoPDRRQn0M4wmifBHMsehqNkcnkUrMNhUKMf1XAeJqE/rS2H/jS43KzKerVxmFweRusg5m0nYTINrr"
    "z71ttvsLfevf7G1Wvs3//un9jZ/bPPTx+dfs1OH5zdP/3j6ePTB6dPTr++tMOLQ71lcpcefnU8iI5qy/CjcH7QH0TxKIhr8Obk5nwQje4ez/z4"
    "IJz3G/tjALY29mfh9G6/5i8W06C2vLtMgln15otXf81eif1BOLz5Iv4KDqKAvf8W/LjmT6KZX13682VtGcTheH/gD+8cxNFqPupfaHrNZtPfH0"
    "bTKO5fCIbB3rizD5MbDJMwmvdhggGK+mHsLwCMIz4v/b1GY3G0L8Fi/iqJ9hf+aITgN9uLI0b/dKEQVMalCeLjUbhcTP27/fE0ONr3p+HBvBYC"
    "5Mv+EKY/iPc/WC2TcHy3Jhakv1z4sA6DIDkMgnnaOrTJGqzZ1Zpmg2OaGJi/oN/cBcimQQJN1rAJrFTv6KXriX+gV2hCBX1GPN/rtHf3+TL04S"
    "tbRtNwxC60/dZ41xcfarE/ClfLvoczIaHr4NDxhZjO4d7QC7o4gUM/Hh0b8z5s+p7v6MUber12w+oF59OYYTH5gCVJEs36TY+P0NMH1tHXqGEA"
    "Nm4Nx72A49NhEB5Mkv5uo4GAHsThSK0V/tjHf2qwUvAmCWB5pqvZfNmPg0XgJ2Wv2hzHlf0Df0FLgy3cWYTGSD2vOW617AF5+oDwRxIcJTXCC4"
    "ERoi22nPnTqQJpMI2Gd/b15cPVlePy23vjYUPWHOTW8lL8rSXRot8m0MP5YpVUl8EUkL+K8Phx4B9zlG82Gi+ZG6fTbDXHjgVstbygbe8oa/QN"
    "e/QIWj8EFI3DZN+5hnKp9wjUwQp+zI15bg28cXegVnisYGts6p22kwOEFDN0kNoaAPVFbC52cxew2ku/H/qxCeWg1dptj9MCB5NomRxn9h+tYR"
    "wdmmQD0ay3cJEPUfzKr46xYL+Jv6fhMmH1MMm2QTPgoEE6lXFNmgOtzcXpiXkUU9XiO0ICwupzgU0t3MITPr30TFDjLqVfZtcdC/PEQhubFJ6A"
    "WhqD0ZewZy6hZ8MVimnbn4bzoCYAa9bbHatYwZZqtgSZNcrzzZvZnQN/dBA48KKIuCKiWvPb5B0m/mCZXeSuk0rSTNeQn/XxH1mdiQ2l1oF4mm"
    "O9zdVVwO0Jpme1V7f2qNoe9Uk4ChTM82gevBDOULTw5wl+nq2SYGTOm7WA1lIhl4GOp4FBr/hsQjNTf7EM+vLBaEosG4g7yehYjge4KNMwUU5g"
    "hk1pVDtGSKghF9wCEbucyySRD7t+ES1DkjLG4VEwAq49Tjiy895o9ZMY5JZxFM/69IQ86L+Xa1Cqsp+dWJ34qb3clATOsaGt1fyoFs5HgAB7e/"
    "v60gDEl3akrHZpR8qaKJvh31G4ZsOpv1yiEAk4RTIhY5e4vEHP8GuQkQ9tsXAgi4LcMlctgrQCYmo4wsYnEbRtipUPTx+d3Tv7FOCDSrzfHdUx"
    "/UTwqPo0gr2AIq9oGWUSAStC612Bxr47/ebsi7P7vO3Hp9+efX52Hxr0ZCl9rISj0B7NDP42NxvMrwHttzDOH/DhK3Pg7Ozjs09Of6yz0y+px/"
    "sMBnT/7FMxQnh4Ak08EcM9+wLLPYWSj+HH704f1C/tAFASPmLhfLiLQ4ANlQh8BogPIxwuI0o5iaYwQ/DB2RWUwu0/jEDmCRKsP1zFMVDVWtqO"
    "Wlba52pOgB/K1RpFcsLlBKU7E+qns8ubKJrhdPmCONYalDKGt9vuDXR5pkdzb8yMQgPQjFYL0C40TEBilF1IbKipEQH6naEAYp/xrx71y3s8F7"
    "b0JLJ8ys6+gIX9lAGCPCUUeZyHD19hAUCbp4Cx/3j2GSIDR5I/nH1mYIWJF8tV7Xyokfb4zeljgO4xvCt3EQ0fwYePEYD7Z7/nXX959snZ/Yo+"
    "B/kIAoAcRLno8ZDG9cXZZ+7h22ijhiufzL0PymJmvV0Yh7zLAf3IT/waKsmo86IWrDUWzXHlPjv9C21mWJMHCKwFn6OpFSij2JcY1Xcw4m9hfj"
    "/FMW+u/eEqWAWi9umP8B9QldOHm+sB9ieArrLjFMu2qz6PUEnFyn88/R7HmlkJRyXYubI7pK/3c9bO3qhJLZ1t954yKLik4jCD92Emf9DIdqYi"
    "yowSDUFTWlrEQsenIvjEErrxahtY3Wtvwq1t3Q8zmxSW/dHpP0ue8uD0O6QcX559zvfKF7BT/hU3Lr5563Wzex04FFnlfEi8fNYJeeb50L+CLr"
    "OJs6Y1aS4F8DU0cWWq9htQAWQOa26z5InUMTUTNRSxtMYM6RhR+gmg8+enTzNbwJyvQvRb1ZwIKGrInqWc28gwtnNNXS87cxp6rWr+LEk5w3w1"
    "G9ByWijHcfYrwLd/c090fvtx4C+RXjqahE3w1elXrAwMhohEZVPbP+Uk5DMpmJPRiNO7PwOYHzsou6sF1PvTJparATYBRAkl1S2qW2gIRNtgie"
    "fFt3POBrcAyc7X4YJQjr89D9hQU0H+bwi5kGI5xQPh7/fPNJBzTDwp6QjAI2TPbAdl7XuM/9q2b9HUBEhkFN/NERM9x77cjmQKRv4cPERxf6kR"
    "PYWff0Ih7f2rr19jr77xXs1rVIrYoU7+PxwFi2Ly/yxAfQdz/tXWIByOnpUBpeLNczLl3wF6foHC7+dCrr1PTxnuPPUHwdQW8q9IToxVv4KKDw"
    "H16MdT5NJcPqSaOYx+WRuAtr+JP5obAackBxwEHgTppuzU7MpPST4pVA4Gs1Xznrv5webmM79zZvUJ4BHOojpS4tP5GSPx9Vuptz88/RFm/Yuz"
    "TxyTLM3aavBzJBcwndhRi2CTRbYA6CmoXZ9zCB4QTaPVZbTvymrjFa808JfYXOjczj4BZdBom9kCJBK4Lyw6sAmAJLoTzNWR4jTZDponoOkBhn"
    "8PM30vNcYo0tPpssvs1XdfZa9N/HC+cRKGWCoremwBB2mcTAokbPthz36iDgVpK+7s8Bl7A70S5CJUsT9FY0mK+Y/ERoDlv8fBESwVJKiHrunO"
    "ygMCtDgYO8XPAsW9tvTXQa7m/gikpL9ktcLzchBUaT4hDnL9rfdcrEP2jlrieBod9oVUfonswBxUEEFq9JPvbHzaOFJDisEGckebNTnxwQvCLw"
    "fw/HPxFCViufggvbAyPX0Drf8JNLyvBXtBde/sMyerFwbUIJjWkNhtseDGNPCaJAoXypGpmMxS6FySVj528a42YxgTKu8jNJeJ54eurrawwmkL"
    "qKaR8b139kWf7e2hVQ6JPdDWh7CoT+DnV2d/f/oAPr0Em48YAFS8D4ABFPXnE54cljfeOFmSC+wDSzLQPqdtzwSnQLzmvRUuVCr3b2PE21bIk0"
    "ao5xDx/ihlCZYaspjJSgvmeV4Ls3N6DfSjg9ifZQwtRkUULrLL8dnpD5KwC2AKV0HbLXMQeeej3AVQ43zujQGr+Jez3yGmuGUtIXl8gx1aY8Et"
    "cfoPDCVqWPUf6IRDk+XU9uGicv1Z5H4yMT4HPpDJIXMiZSKAxlaguwxbKQI4fVJ/DaszHgfKFRU/FH2+tBzG4QIV72E0XybsFyBYLdnlK2wUDV"
    "ezYJ7UQYWM714l9TyKy8vKviw6i+bBXSi+xuKlX5TYRVa+uGZ/+7esUakn0a/x2LHsYflpkLCrUPIYdfY+u3GryogO80c06/XZfDWdnkDZ8WpO"
    "zlGMIC0nFXbMeH9zaOEX5dIF+lCq7LN5HfH9Ne7SBB8TfEUoVhcHjPCyRFp6aR+mI/Dja+EsiFZJeV6/nVALt7Ei6HXyQ7mCo3E0g0eVpSrzuo"
    "0GVDy5OfeXd+dDpsD1F2HZp8cqw7NLgBtXhoMeQwv+oR8mbBwkw0m5tAPFd8gt72gHJ07WPJ4FySQa9Vnpvb++eg3646eNMGnHJTHQ2jUgvyUo"
    "gS5q4dDHijsfLKN56YT33Gf/7epfvwsjiEFXBVJWxpe4LMcnlRNcDgnVBwqquI4NlCt1aA7A45NQhvK8eDhm5Rga9JMV4Mbly6zdaOK64GoAFC"
    "Woh7j2NmjZdeDi5RJuEVwhLEAna0aROJiBVJWWSiYgNLB5cMjeiGPAsRLqPHT+KPT7b0jH/7rEJ57D80Jcj+7gqD6oB1irkmlGfMAyJXoq8dHE"
    "QbKK5+wD+AGtIYjiMBGAjOZDmNM7ODG0vHwmaCXVWKAtKGmiXqlETSfxXV54i4Xf4X3+TGt+LLlznwBfHALIa3+6ChQOnBsLnmXeQWL53jrwLs"
    "nW3MiRwR8bwSzs4W1NI39U5j9OGIHPyoFE0dxVC+qzAESMg4DwCqmPmisA4401lMIuA6hcLt0J7o6iQ1ywgHCCZiOo30EaCFui9Ab6BZUqzEQo"
    "QqcyIi5Cp5M3f1DG0wRBJ26U5HFUqVqiQxL4S9Y7+CvtTvDIpRN4gA5EydKt+jiK3/BhyRKEjGhkDalKkjOxfKLScgRH8RS72cEr02m5pLvkwI"
    "glLAOEZaC1mkQHB1NoNcI5HNTxAA8GVk9o+giECt+Sz9xXunvFvqVZ1rqCdVj44Tyx3om1sSg6xylohO+O9+JoFi6Dug9w3JCLVa5w/rXEB1ou"
    "fJDrVa7cQvIGMKSry2mY6oSDkwgsQJTi86FVYGln+1YhjigVAQIu6Idyn2fKcmSqSCjtzwrHKhr4diFEugpMzMFRWayVNWcpqG72h1xSG5pBaV"
    "ACSHt8ASgLp9QKWfEoC+qEc9iPb1575212mW/+kiHuQCmUb8g37kr2+JO/vzS4gogf12nm4KmEHkJcKIIPG9sFOe4brhdKg9iXINT9gBqO1QVJ"
    "ScA9B/7Unw9hu5+/r9TwBV0+JYU0v59RQI5fy2fpiIxNWic5XRyGyWQUw4JOl885nE9QKVRKGwjG38C3rzOLtAAlBBDyNozt2Ud1zr4OR1ZXTn"
    "znG+/DImwXxJwdf9hnHxJTLJ2cE/HFNtcxX6JufRrMD5IJexmaZX1rHlIT+ukDNDg8JJvJN+mAmGpGUtKVkneYJnYrijyMAz8J3pgG+KtcgnYU"
    "C55zUv8uEHIUiMKkpD7ocJsQoncLzvuqDqoBn3A6CtDL0Fry5Smv6sgoaBb//e/+qUTox/5KfMKRqM818fH/+5HxDkK1oAprEG8EksDmJfxI8X"
    "xlbFlsR8NcvVgc4JWYA60cxzi9jNwyFkwfRCCYCLgEHpp4zXBcpMFAsZcRXN17kRx9cX3RfPsJ/Pex8FQkVNBWxmaMEWD5+zBbZZwWXR6TmAZC"
    "F+yD1ybhdFSeC7lKUHxU5j5MZkJY+pCEZm6EuCwlI0PVgrLA8+Bfl6LF908AbB0mMBGcq8paXMlycWUFOgC+YdfhpgtHarMJ4LheqUQ/6EcoBL"
    "gNhSzg3IlXCcHU1uMCP/J26iuVqbiXSEbYLPNqLgQW+CAKhCOtqWfgecSOBD7nUHDq59k5EpnMHYw03cTPxhCKoDV22bNwgKLGje1p0ny5EDA0"
    "iwJfxeEu6zN/UeYmkEvRglCUsBiAwG7W9el6iq3yn2X+G4UpbcpgYzPuABGMxNbFKjjPRhuXdngPVwASJB3lkoF2wonAArNEJqg/gAwkvHw1fz"
    "74oiZQkx1oTCM+JoMSk+XIQZudlHFU92fRap6kk8oXAEuMpDVBQ/9RPVlmSaFYiXTAnIVWNLA1eYQgPzwP5DatPiyA+tAB9aEFtU66D1HpioHO"
    "EOkexKKt1JoK+nltACz1Tp/+rcFHwRDTqkbbCjeKJyc1bXAvM8OyoetGUoPYd6sQRIItAgxkoxwtDNrrz5DALfBe6K9Ba0rKvGd4ndVGXsDCv/"
    "wl0HH2gtA7SpLMCtpcSn3VxTloSTdbcTcvYQyUXl+yI5oAQsfH5GpP5t+cu6KazUZnHYIucu7RF2QfqHIVYK4yjh19HHNVgHKCSp6AHORmnE3F"
    "pVRtabvSjRNZVnSiLRwggGPdcPpL9GlfFlyuBnkF6VNaEOc6pyB+UgW5b1W+PSw7aUgesxMGdKvPLuoEVNigtpywTbPFThTI3Mx7Doh5BRvmnx"
    "a0zOYRyjffPCBzszLH6TvhfMSiMbtRAhoMQJUOR6VblTxbIsEvjEPsGOvmahSy8iA6gurUDWny2A1QJdrv6JMFe5BbCtE9qmQa/Cp0jzucrwLx"
    "GhqzdBG6G7e9LqI5cKG2CfvzE+T+Kc9lqk2pmISJppmcVzcp0E426ycXkB6HiVIgihQUKEbyXVbTSHWNt15noqg/HBIrsU/ghgt0ayIP96GQI9"
    "LS0m/jW3Xo5mA9aW8pZ8MmUtYm+Re8JQaGn5OjkLQM/EbPsgA+a6zH0R1WH0/9A66kGFxOXtdutPa8gX33FT2n/+//R3ZELbgYntmRzlU3c1Tt"
    "wv00ifeNK5aC22ptnmM90hpFa2KxbB3vHPZN6Eq3a8458RroKlyw5i+DNYgj0eK9OFr4B3QkgHbmub8O4VcUo+l5MYj8eITs1vG6fhjDFrsGSg"
    "r0Uwf165UkiUOAP4DNQ2NFS7FODbn1hAZKdkylLaU7EhZ76z0JZcU5G7q+496T3u8lRxntLA6Lu4oc+Av83F0YXxGs6E4BVNKcDKT+jkkmFnFY"
    "orfWaQ9QLm4ie3D6OO0Kytm8dRQMw1FQRrpb5TSkCpxIykMaIYu2gm8emfChw0SJXtsAPjn7+PTPGq5FW4E2BhE6MBdItwREdwAG++U8ooNU/R"
    "UUSRtBZuEwJzCJOycuu5oJHPwHLcTRWp6WcGbuZIu8puSLRuWUt5dj3BNxfbY8IJG5LEogRVGIbiwybuP0C59d3B3Smq4b6bcX9DLjTk3vBbaN"
    "1FS/vRmRK6vEq/FhH17QETy9oSelSAr3YCVRYwl6o5Xwja/JBDD1tr8vqzs+DvTK87lRAn4DWxoGnl4GiKtRSOimtwXV1YqSh6mzLH3hKpFWnr"
    "xBneXpC5bvdLXys5zS8F4rdWgXk1qpKifWEqf8Kp3TltGqMb49DdbBdCk0tzoQuRD2fBUeUZc9wpU9qkP5WbkCjCGcJiCJ8rdcgTJ1I5SI3vGT"
    "CVQ+KndAQ5kKqayiwYpOmZaV4JU49u/Wx3E0Kx/zCn1o7KTKyrdhDyF+aWaWK7mO6fr1C2Lq5RD+aQr+x91GNZON4V0GUFk1HLeFYDLhZwOf/C"
    "N4aqIIAew/WODregd+6OaXcjy9Ed6CiaLdAdub/4bN3CiJLrJKtJop5d+ZMakkoMsnkyv6XRP4ia/gxVP0PRM/0SkJj57S79rJUVrqU7xfi15h"
    "+GIHWleTFKdWpvJaLIUEYOSwEMFLw74Nv8U0E08Ppfwi5pdejrnX1zCwZm9dp7eiqH1fSgUB6Jp3/eVtlWeFZOSH07sZSOjtfzAkSZT40wwk9P"
    "Y/GhJ/eWeZhQTfPjskHNEsvI+BUQfx3yBHkGe8ijsZ31KvmNTxN2MhpU8ceQ+zdGSrK2RdDrA2S4cFOPyRjcOHdXorijpuBipHYq4LmKSpuD+u"
    "xmQ65K9ze+QOwGZvbkdY6mgUTK3+cy+MPjr9FzwCUiqIi64VOFfckP3d2sa1Qi4uMqxhUL6YulRAC1Wg4PsWLqkTpBRn3CautO3FajkpH9MC9l"
    "mzyoTeyJonjtb39ZbRcbjYn2vjRBzq0wDoYIB24yK8USM+vHVD/zm+ZZpD8Rs3g5J3pFKbMjap1NGHHeMI+qQsVAkR+uxYOE0KEE5ObO0s33O9"
    "tI3JKnWBWm4xf1zgQMjQs5MExL5LfgSFh4uHfVt2lF8GfVtwrOqXw/j/lJDYz0qRMEGmdNh3SJFpIZAh+lnZDrBLk9j6DrEubYEEy75L/hSSWl"
    "qUZEphBLVlT5I0HWNNpcK+LpgVYKwQ6hhRLVBMiOSG5L+n46GOhRVJGEDUPDk/Op44TAMcAc+Ja/IOzDPv1lRMk8N37VqUosxNG/7HbFru88wB"
    "KNyy6kbPuTervClRPIUuwLEmwm16i/IWc6z1bNO9C+m4abbCnWS3VY3F0Pj9g3MOS7pIcsv+Rd5OqNOj4CjhA+U3JnIHyk+LxF0COSyzzrmHlX"
    "EyRF+6AmWfXO7O5y6k7g/kqS1cCgFke5iqJfz+8KeollAU1fQ1qCaPUazQX4lzOae+At0T+ZkamgoKMFN1VorSp3rJnd8zH8pT4RaiTnyzBbhB"
    "W9PvuKl7qizdfbNmVuI9kdcZrr7/HswRujG//9u3rwZ+PJy858f+bFmeRtzjur6ktxW0ldLuWS3kiSs0hIsBbXAHYBkGqthzmUpinKItMHxbr3"
    "IO1s/lVS4YH4yzyiyagYGf/jOdzLN+5dzlm5uG6RAC98CFdjDc6w1K7sK2GVXQu8JgUXVGF3z+0fJzT6Nl6X05EUP3eX9uF/ZyjqRWeAcldT7/"
    "iRCndHxSOtFvj0R3jLE8l8+/dPenIVdITb20oy4ygQIkYgfuiADXL1YZxuiqD5dLDICdExB6v3YYDO6ECdDORW0CisYUlY0aP76i+IggHQQUQb"
    "IfR1FCc1urzf313f6F5qg5aLX2xW9PBTqGFweg/PUvjPeG3c5A/oYCY89vtob7vJEk8KcqzqL4DWUao96gR5UW4fxO/0LQ2+0Nu/ibfnqe12j5"
    "ogm8egatjsb+uI0lyCjXv9Addf1eB19gSMt+fDDwy40q/l+90auIugexP6qB0jnrYyE/phchHj40u41RcFAF8Adee8QaL8Hjrt/qDFmrB8/BuD"
    "cejNguPfd6vVGP4eVAo93FdJXfbsv3Bp1darfte+Nui3U68LyL0aDbqi2MvgxLWTUDdksLR2NfBTCiW9MykDb9lPe3a0d9wJ5RgG396hiQXhRq"
    "yDjgzxP+++aL70ZJxP631ThMC+bEBB83gmC8K4Jprv24TItZ0U4pZZhgiY/cejMDlJvgcP05hk0PQWgdAey4V46NS+Ny+B0K8ZkZvxVZHGdCnz"
    "4VNjQOprCx14GKQSivYrfNWL18CAqD9MihNT9JQAxHuZ1HIaXotAeEEcfuJvBTRYbKRknLjmMazoGE4uIDC8cw5AHe0llSJNH9CEOSJ3f79VZH"
    "hyKcAX3MYCDtBK/Tqcr/6s12hTUXR1Vtr+PvStWuuke4u30DOjBkhet0F0esw2PomstlLo4MmUphXYHABcH8OLtAslQz3RE8RrzHg4bv/ErQcP"
    "arHQyOO/qpwsV7Mhg9Rg7Oh4tC8pJNYGPHGFp4TwQ6jg4igdjtRhrQud3YGMIZA9RGgw9gN2EqgT6lEtgnkj/xR9EhzI6Idsx0atj0KgrOrYLe"
    "y3i4Xqs5blEcekyhsNUQu64thIyjko0wrsI160Hdd8XM2zF2MwHTs0jqdSoSJ+JIYAQ8OfDKESVfRcMQtMSYVUTqpprWbqPaalR7MLOeZ4UTHj"
    "SB6iui3ePpBggKFs4OdGqmU6bMkhqeHKqF+ihKlulo/AFMBLDCfS2IOMVCbuxTTGX4a6yYjfraqnU0OKkXFgpYOyl+djahZ3ZFaEGMZjGytZiF"
    "bGzllhUrHVCFL6hwXGQoCfCFhTfHViCxwlQBXRHNmfHXGYywl/8muoOmI4Mm/anG473GS2wP/vMT1uu8xFrI5XuDznDcRYZPE9Fs7VX3vKrX7s"
    "I8dCqs5YkPgD5twqBGhXW9l7JEuNnqSAnC9xpVELiaY6/HutiJ124OPZ+kEANDe4IocgztNGD+q13E0J5j4xXuIiD1PNT6lNWng6mdGUJxoj0v"
    "QzpEIHOq6s8SrWpbRc3WIssLjuDx1BxYIpfCDEAmwGkibPXMbhheDNH68rpWX5iIIAW7o+pm8gScl1+kUAyH+jx1s2S1aUxdxxXcfDgJF8c5tH"
    "OLdWtVrA3QszOMeFmq6sjkQQNaBgCKGb555C8ngbPjTkUuZZOvZU8EtAetvyiDC4XUXyZ+nKgMDXaAeTuxQGafakJeq613y+rhUFAa4i+ikOfp"
    "WRPoV7oseu3k8NjuS+Q60CTs/cMJDIUWOQBBLZ7501QspWQB/vzuIdC/YD/jv4cvzA45IpuJElJNwJ+DtEdEiyTCNMC9CDX/V3eCu+PYB6WZLa"
    "eYJQAt68fOOPiNykkSuT+RXnLCqe6HKzTbcBvWkpNd+GGlTDDzIqg0GaxrZkqhPVEsfBnOjCeiM9xbmInDSiyEL8Xitl7azwKUVuCJZ/LElV2T"
    "49DMqvQncu5RDmwomcj3Wu2GkfVEAMTqQ8U1uxrb7J6fb7a9dMvXu+am57wDaTtuvK2yeXCyKLnrKI4WNe5uA0i2isuwCSpyDBYtFbvQQa2gcB"
    "9RYx3QuFNkoqRX5fpeWwhjy0BDoIlX19lCcy+fLZC85VmZkfjsuzIjcWqJbyuFggAPTK9xTpV3ypLtBB8MMBNNoRxlYrEzT4xG6bIxmWUvQAKO"
    "jMlpOShgR85Eq+WN27v7adoa3gSyXVGiuevv7fpF+VyweZOCydwm1Fg2WVChOJ9JGKQzoJ5DrE9xSxkGzPBJHIHwHhmiN6dA620zTTXHMYP/+I"
    "J4FjUSIsTajUU6zzXyfhQqCR0pYspt6jWUCJYROFXvrL6YHMvl7TSyScV2MVlCYfXnUy1EM/jToVtIo8QmOpMhZ41qs1tttWn4VjdsuT7ITWgU"
    "TqccqQSFImrF57jM1du2pd52KnoHgzQZzZ4gHoxytaX4qoOzPjZTVLkkIlF2bMjCPH+Ykh12dfRqadgFCxTbKreb4klJS6t6EOlKzp5Lt0Z7qo"
    "2rXVdeNH0rZiDQNrNFHyw51pO7Ej202MI/CPi2TMIZiHqSdOMSoZmHiY0nLUHeXsMJWj7dsPNnbWuwAo3LZcYCXNlGlu5U3JyyKzgljXZThrlW"
    "inStQavVaVi035Pi6szKRUgKjKjZGPfg/1zahLWEZEdL/GTpmdzK3pgoPnjVLmzMXtfJKTVUyAjbJu8S8jbv9cooXMtsYPm4RwpC15ntLG3mIj"
    "YlIeOkrEhf5dYtXr0o0VjPlbvPkQTMsEB0x17gb8MKnIkVsznCmlnxUiliuVn0ijnwcDzcCxrFGcR0WmESwiSTYnLcCsZBtzD5X0ZXV0zWnWKP"
    "OtHZlKfZPfkPh1nTpglKbWsK869otx7Ox3J23fuv7be73YZZowhVdBto12u1htl8fVZjgLJoT/CKRUVL4/W8TK65zsJt+MjpjsvrAtTeoLe719"
    "P001YjF07TDty2x6vVGoFOdGzKZZsJMtmuuoPqhe6oNfYb55UWkXN73sbkkujN1EeTp2BJgT/j3Cicr2H6jgvAlDa28e6o0fOrmNl0b3d3s+qw"
    "0XJ4orpn9TvHuejY9Hp6yWGkpfUrsq83taOUtm5s0VsyuYmL3zv4SWb9hwszByE/B968kLu2Nb8oUalnQj+9k1U+JQ/1Wx3goTn3IDfPXG+TAY"
    "K4SDQM/enSnT7UtjdnU0KK6sp6nhFvz2kH6G6t4aMriLRAWYTM3jZyoQeoWiDUC1iUaLsTrHQauEndkVyzqEulvSfEro8zwkkHVYZOD4QTbytB"
    "zdu8YzWE3T4/cUvLT9wWIosz0zAfyHbJhpWy0LOU+pbWUgFX2nMKMNN1K4uue259d7qemmKIe9oaeSPWcKfrUktdxBAjJcyTSW1IdySblUKqvM"
    "u5h98bN0aN6oXBCISRRiXbjLdVM+PBaC9A4r47bI2GjmZa2zUzHnltbGY8aLd82Qyrz4LRsb65N+xUVW8+Oy4ww2dORrpq7RhIuQU6aK+jyi2G"
    "59A5lU63iCPQdoRGt8CT9cwO9faq3m6106zW9zJ7j0SznjgqTc/7a2YWclmAGVrn5hM53Z2jJwQbgtE+fsmc/7gZnlafTl7k6oVz2px8951b7h"
    "k3u4NBB1Fuzx+pI5l+w5K6eccgENdBFnSYXcQ5rhAKgesJR4qX7IOsBR6EFuFwT26FoOX34G9vtNcbO6mmWLAazh/jNm+DkJpKUuZ4XFm+dul8"
    "02sQdd7gO4HgF2qOspCgsFYu44w8RUUL8rd7GRKqSFq7OW62pW1jIM474Gngx7anjloW67i92OWlUC03uNqel2N/QMpccedVNdzfQJBV09yw3Z"
    "yC+bq89MdBDZP11MjAJz5VTtSQmb9Zmd+T8meW1ZkaCTUxCoZRrB1gudI7i65ReZVGbJI6tY/10FrdnDM+Y+6ZZ8NkdYfN5veoGSwz/dj2VECf"
    "WbgcChoaalKBQVjO6yOja0ddx2GuTMddX4azeZQEx7qU1s4aXZpFZwvtYbvTbWxy7dDlM/1wmPs39MQB1SYzgnPHz6IRkLUc/7h8U3NHE5cJxx"
    "zistwX7YbBklSviHs6I1cfWB1o3rHlnjIa9+wRmr5vbdTB9zXjvN4plRPT3+uuJ/tGSp6050lLuYZKTwmLu2eUN15xsek4qZueJ41avU5rX+/H"
    "06aF1aM7Ror4Zz0UMjFgo+nLVCwIwSdBkDwDblioofCgkz2pC+Yj1ZOOD/hRfUB7ynbowHkjTOl+gTeryStysaThwhIOj4UlFoEQUuR4OjKW0V"
    "axLoxGo+6w9wyLlrq+2B6L7iPPQTL/GRCqfX6EAkDqaBnNsZfKIpTXyVjwYBzsjUZZfXqWcSza0uu0SUKX8tvn06WWhsOE+7eyb29r2W1/6i8T"
    "rtwcy/mS31j9oOBoWJx18YKxLDhqACcYuAqC4pzcPc7VEDvDTne3bZtj5UhJxORna9s4YSnDl36M4BJhHdvRRL49+/S/Jc8I7dP/ioQO9LVnsu"
    "bkYPFW5hz3cX1Lt4FLbycOYuiwfxvWM24Bt92ptAaKDA9O8zDVy3MRsE8atjX65uzfPF8UeUALoNR5KOnj9ETWsz45gNWEQbp4jna8400rpPun"
    "NFRVKR/uaicb/EcWS1wOyRpOEj62LGfOXSFPkaMNr618bli77i3ZcDUIh0BUPgqDuFxvelWYAtAFvCrHZR4Uqb4MDgqO+bOwYlC12sKHoS2i6d"
    "2DaA7wvMTgvyr+BfbaSP/gP9WG/NPgJfTOJ6tBnrKLfaFGQ3+znmnlGnaJ/1QEF93VduNuexvX+ZQ7k+lcp6p4c6nyvHvTPDGSAkZLG/8inG8a"
    "f40ImdM3j4/eMnQoOSa9SIE5gS0PGV/602hFQMUrNj4XC++eFN5txc6chowAaul9+9szSgorJqfycOpvhUvSqsGV1QYj84aypziNnBk1qcBbgm"
    "qnO1eYxHVlvN2pWPdFgunUdSehUNvq5JnDU3fAjD0Ohy84V0/jXL2MYGiyhW3smDgGcul3LAFhcVteRqhZl6qkSJGr6dqCayNdAuOUQyEiXjhy"
    "+0NgkAxU2rY92cg9Bdd13AvDvcHY33w+npV6rXMv51GWBrbwxZQOftIryNJB+a1Ix4UW/eqDwzthuwsuzW7qW3VUjw7nhbbGjrSXj7uBh3+Dve"
    "Gu5snaSdWMsTfsdknLWpOdebPnf7EMnSc027dCLVuYa6WkbyC3Da91o6M6k3ZQA00yEjV17dtr5NfkPj5SWllmSbcLSk38W5IF9RwKhy7aZYVE"
    "1SyIhLm0XOgc601a3LaC4DnMAj2nFoeQ2Ah6YdQbecO27J5fGOZbCUttyf5+corbOy/FlWtPBFXw8cnoWOPqdCUa28w9PhcKmWX+oQMj85KPq5"
    "apGWSimGEr6CZyzT847zHKhaAFxGK4byqmWbPEYDfoDkcF2oN5b9CNKspISoFUMprnJtftQnTZ7RQfRWddfc6pi0qYQR/NdS8wtMP/CPXUAmwg"
    "1dAtbmSIm1x5HpNkjrSb38JrySjOD43MwwhbuuM3cn1cpa2tiu1qs1dt9VDD2t7i3Mtzs8VxSE8D7paAhr0amfhgJAIdrWubksJnTpj5UFxm7C"
    "WqH8IsrV1QaedcULE1JeeFW+0wqiZHtzvsdobafaXlgjXqe0vG5QUWzsfhHMC27iwtjo07SXGUoNrXomgKdCOpPgMSv9k1R9AjKkxW6/SKhHq3"
    "vTFP3DSpKryq0t2IKhnKqpo2deVXx1Z8BmcojsyG0W+TnffqmInrKC26W1BGSaebZkrhZLkrqeQpgzDqRxq9l/aL+7liDkvTsIL5KG+UaQdd7y"
    "XNFBmM1/aJX+bKSsZZgLpUL0FZCRfLcGnFyx+u4iUstoi3QCd+gKJ33CyMzxjIomPHbR6Bd/sZfzn/hXC2iOLEnyfa5tdeqsgsCDBefqg9+xFg"
    "jkKeUSk2o5x5JWmr8uHsoIrHpOYm4Dtouk5AWbf9keC1zoILnLLqu+OY1Xv8Qg9r1tv0rycu97QtKaCxnTKwW8naFrO2AD2cCgd46zmE4hPDW8"
    "e4L9LJGDJxmo5t6cUciqBIhyh1b2U098zDR/tkJitnBd3RcNjdJMlwSStHw1VCuzabfLdkNxyOhNUPlUBjS80OJeG8N7azF5QujNtA7du2a51B"
    "7zTgkuNzSDM6XqSMR7ZkyS/1jkuCUYUzLi+Gb4UIf2R5Ena0Fg4iKfoM9gat4e5+gToqLOkYRev4GWdYTYG2zxuuG3+GbsExOojjzOk6kLFg4E"
    "DRMah0QyVL+b3WrucXapPN7S6/Z4/GnQeXO79iIcYd6zPOH9jV679hAZAAvu0BSsx5EcyiD0KGPbBwyeLgwxVgzEhdosY7s7pXiSaO0XPmll56"
    "qf08zijcTpdWIDyXI9xzVcBAL3oFLf4HPVtnROpGhhCk5X7WgWxqQDZdfXL/Y73XXa3X3YJed6lXGQTtA4qBBuvz7ltvv8Heevf6G1evsRp7B6"
    "RN9gp8p9nnIeOu/YZdZocgl0eH9WvBNDgAIRQTZ1iv6n8TDKAmeznvQ5/n1pTNfrjcMtCiqvH6G9ehyodLHnlxFKy1uIu8xFvvvnUNigDEAN+1"
    "39RRdn4dYxO/bPzq63Vef+Odv9aaxUKZdn+BUamXVRbzOIUUcFDGoq2YwWjLyxRgSqxRTqpsWGUTEdR6Y8oqTEWOwfKGFStd1ZC/n8g4lxUrZ9"
    "UkzWHK42DzrigWJnzm2Sl/QSEzKTcE0Y5y+eKaBwJmv8LDqArboT/1JHo7wtvpIklFKZjX3r9KgQFhhmar2a9jHuzg9fAgTGCDe1XMxeD8cqLN"
    "yHKICWARFNEwPKuwnZQwbFkBOZZUw/LOjV9eunLzxdKtnQOYQx4isvTLUr/0S3+22C9VS5fweZrg4xV8PKBHqAHPH64i/AU/br4IPy+09vZLJz"
    "eGtyo8zTsmsL2KMasxmxtHzSqQn9sUCrHPc+BUGQ/be+NWlXGiIp4x4j6vw/O7qUCuPOCrTOSOfcgUhfSlpEVsnavEblgkmNp5lIF8X2YlXk29"
    "FGEsl0tM2ES5iUwtXB3pSLtJt/iALGumQWfUNsh8e23D1mFKND23S0Hm/Eqq83t7msrS677kEB6t0/bOfjZkj32ZuVWRE6O2Esbwc6Ytxn/mVt"
    "TMZF/NqJZWimcE5NlU9AzG8/rthHIc3U5cOYyPXW2hSoFxgavM62IyY3e6H4zwy7cMj5tpBAJe+HfRTAGt/TXd+qsDQYBpKx9LatYnqoehxtd9"
    "JJGAxfClT3RNBOLEDX58YmSIcYYBRdogAflZIseKwci4sLg/MCbssR55PBskNhMH24oCW5oHCaj5d0oy6dL5g8fSk8p9QUT0A7lawCRr6n9sOU"
    "ExQXuRMsq3XsOxYBOTaBZg6kNg0wwDqr4aYZYaiqLThv+/+SJD9RVzyq1ijA/4Gm40zG+BzgMME+G80/RYi3n1Lms2J159d7036dS9da07aa27"
    "/HEP339088UdTDO3PrhSqvJc1Ms7z9A1va3FK0opgdEUo9HIBGiXeZNmw/eYR2fDTfjrrZvd9EUNnt7c1X/XvOttvULN+2gGuigD8FEzpf9giD"
    "UaJr3zaq16j8F/NfH+o3d6rNma9NbNeu/N3kezBnxsw/g74kVm+IE/e6aZH4YxbHc2xOJ7UGx4Fx568IAJO6BP6kgv1NyVpfbwK5UDgKlcOms4"
    "NK8xbMC4cDn3ah140a238e+yS+Nv4W+Yk+5HVt1mB79jZSzUrLVhinBaOvAvaAc4E1Qd/3YyMwGs6zlR0GO70za03ap7byM6ThH2Xfjh4RcACl"
    "as+SZAlen7GbHfmF7PXoS2NT0tnNomzE6bEKYLP3swsfB32eOIhb9hcrsZ+FDUf/796fmwlITbjRo8rQGgtwGpO5NmF2YHVrx9vacXqXURf72G"
    "D0vG37FWrfXmnv6btTLAHkyjwXbzieyGMsPE0Z0gu8X5e86FcYbru/mTTk8x3wsADrcK5pTCd+16Ex/vqhr6OgGeAO3YFZvDwJOD51yGFturdy"
    "Yw1W83O+jatYZN030bNxSaDN5sZfbULqGF53dYR5ClBuA0LBgSn2a94yO4+F9DLFvbgT+j4Hn3VrPJWhNvvQvErFVv4vai3b5b3wPxu95+s9m0"
    "IYcRwd4D3LruNd5sZ0A6HD0/RAjCxLvekyC1CJ7e+YEBgeA5oekBt+n5HlE8xT/4L1riV8xPTSAF3ptWBaRQ+N91wAurPDRPe3HdbE9618UAcn"
    "ZCSt6biOTmSIfRbOHP7z43FnvN64CFb+8BhEhCYOLb173mBIhIdw0o2H4TyBi8yKBzl4jg9WaDKDUOVhbScYNnDHo+EAGyXr1L2xgonfdmS9L9"
    "tEwHWDViBYL+ZicDa5Ma8GhcmbpNbL792h51gxsBeAz9CzgJNB52JogHLeKEyAOb9e5rTZQZ2vjBIxbKm8B1bQw9ECMa8LFXQyED/wKJxVZqop"
    "WaagWLZlvJoPRwyFO+PzfXwBWjEfbW8HcC+OXB2vcyWwzAghHChMHKN3vAZ0H86cB+bIg3E5KPHK8cIggi8aTZq/euwzbxHBRtOPHj5LlRpC06"
    "2kU8RBRpZ1AEgWmko+rwITRBHvLscTVJ1suMTIMaVbWfgo8DjWf4n6L4+Ov63pvdNTIu7/reBNHoOmy2V4yiiCyckPh8WbuKVNEvaGJP1DO/Q7"
    "0sii0nYTAd/QTjYShONtfdemfYYFxOpH1FrAWhR2bHejXkOLBB4OV1KJ+dXUwv8JzQNHC9AQAf+pX8FvrdnXp1pM9N8R5mBEDexf+mYq/jTm3X"
    "uJrQIc7MNQlswCMFoYcyKM51UykZBBxuFFFC75Y3LmuofhEagkh0IzUTCUbaLbaM/ynYtV6xsyzd9aeg4j43b9jNoA/uos6bzT1bG2tY2lgnUx"
    "P0CCByH73D1ZA9v95VuNxA/QsaBXTdczDEbr2nWGJLMcR2hpD4z8tpdpGRgWzkoZp7nT+BsmcNxGuiZH8d50B/XxO/3EPfc2xFnIk2dgCTgtsE"
    "mkQOtmeqNTyrCtfz33nj9Vd4JqX8UUohu4U/uFlL/LKlnBYgHq4mZzpyei4EXrfRGttMskUVaqjwTWpc81I1hnvtgTcskmQ6Ytl2tVrj1rDZ9n"
    "WtARqCSfVdCkM3y7SReuDWQdWlDhu95nGtFMYEv2st2Ea7wHvhXyA78OZt5OlAEXpT/GyOeTwe9wJPm3U15ddeeRWNtTdulNC0UqqWTr86++L0"
    "ITzQ71vVGyU0fMBvTKKLyXngkd7Qp8Cf4aePT5+cfXH2CX7CN/gJtGT8cg/zrp0+4dl6vj/99vQHaP4BdYAlsCTv9suzz04fwAN2esu0/XIDWR"
    "lNqoYFb6KZd6usNBkZuZp5pgHMksqf0BqlncmUtKKreRz4vKx4pJR0ZHCyUnzpaVWpXUqeOjtQLzGvAq5wPIQfOxhOJRzuQIEd/FCHyYeP/hRx"
    "FmsOKNNWsByWqTGRSmsgk4umGUyxX5mYdEtP8sIUqKioAySUG5o/EyRvvcZP6y6yspiJlzFZq6o2ihJRUnwmeMMrJT0TmEiQmt85nu/JzvF5kK"
    "h0rPNEwkHaOTbI5BSVxfnX26+8+5ur9TH84EnQpjcat9jly+osDb/TQdONEuIFJoxGrC7dqtxo3jJhFPOs4cJ0gCc+1tFT6YIAUztnmA4qUNiR"
    "XVUds0385YRyYu1g7RI/O1Lo6ewGJ1/rA7rYsgfywlqqPqhyul9Up3fEluHDx9nBUvj35s2V19xrqHOSwR1Hx3RMFi4B1rsi7zm7gsnE5TtsDM"
    "3KwXQZuKAkmiJh5JtrGcTJq8E4ioPy4E4VXo3DeJnQGYN2wiBMxxNpOla0gTJKvouDL4eJmejPP0xTwcNHPLkMEzqpEKeQOrWYYVJ5/7A+o7Rp"
    "O5MkWSxf7t+8uUP/f/Xijl54RVnmZ5gPD1FPnHrKrwk/QcLW1HnbzZvLX928+bcv499s21VKTc9Tm+qWcrrZWsXuTqxU0dEimL8fT8urilgVdT"
    "KLX97GjEf6DygnFkVsEfxQXkG/tweAm4QA8whfBrEw9qcpFKH+q8mcukoH6QtE8rEqeazhAzCCh6ePOLGHh7PPgSvIzHF+fRIHY6i22odnkXrw"
    "soIAX8Z0rptCIuqleBhwNAzqi5gSE70ejP3VNCGUqwMKLt6Lo4V/QGiHL9NpkkgnZta35nM5ieLkt8G4vMQJXaaIs5SoImsuU8T3PMCAZX1JCZ"
    "obVeDYRFz+/e/+hBRLfqj1ME3ikiZV65E27LUwmQY24uJAAVHvhMi+gKqVRsGihHT49I/AOx8D93yK5LZslDkc8SLfnT46/UpQ4/RI9I5MYomN"
    "ABt+ijy5pL5DS8ioVkveVhzgeVgA7FTWukN0mDLyfXz2+emfc6v6i0UcrR1VgbmffnP6qKQvgvj0CY5Kpfyjck9BzLBWiBO49/yDwMznie5umW"
    "NefGmcVuLniUe4SiyBpx4VE8GTwhqyQ3Rkyhapi63oAUqIg2T+Nn2ZKy7QZXXMI44p0UFeSrfJp7hNAG10bpQZAjQuNpLKworZX5MJ7ORYJSNk"
    "IMPwb0iC6iQXECu8tS8/K2mnYeSQlOfpcpTqMF1Lf8osz4hSSc8qKXsWO6RCR7eb5wNTaDNzNRhIjU9PH8v5kCBwXpAOUSUiBjSsgjhxVNHmQZ"
    "Fj3GPoEWNsuH2z0GIusxMrXmKVwCNOAyWk33MpLYnXvPPHOw+F6FR27m7OgFu5W5t/b9LexueG5wHScmnGEBZTgVH1PEhlTT4dQsy06qBTqYJQ"
    "5H6VOV/VG+qS1Vgq8uUSAQQbkPsTkL4+Bz4gRuYkNbyooi/Ydh5hkIOW0BojQG9FJVMju1/K0vRF32ESbxfzOnDYCq2eJY/V55gzXd+FkhuKSu"
    "baZwUmgalXibEBgu7nym6aWIS7TO8Tmpb9iPP9E5nfNbB9nzI7eF7ZahPKKUtTKmuYpZJzC8JN3u62JEajyNLnEJl8WRElIkWVG9q8oKp1iztS"
    "aBQ4b0M+O9F3s9SHILI8QKVUZpTdgsdm6qRM19GeYrcVg8VQXGODoOAbKZPCY8Gi4aUE3NG0A8yE0fRKbHVr4wpvtCINM7cDGCD++7XZwX/Sxj"
    "838A85wz391gRfkQgjA3amdSyDkuvLRf1k6TpiC4jkL+z8H42jG43anl8b3zrutk9+sROCErJMRLMVQimeHvwzmIIHZ5/RJCRHmFNdo3SXBqpn"
    "vI6SKsz8L7yDL9qwqG2orm1uJeWKz5kRC4q+1ayCSPdDCpq0TejuzO1GQ+t8wb3E3HOte1Ct0SUTN4BNjHHYmlQbr4FmrzNEdxgt7sI3dDp9JQ"
    "EhHlTdAPaYmCMp5+mE/1jz3dL244wzd5CibKKCg8YS9F8lUyTDI/hwDJIuPaoyRIsnD9pEbJOjn1ISxvza97ncxffcA56nfoNQrBGsVBxOjv5T"
    "5OHkyCkMm4xRwJYn2wrvNpKZn0mGfQj79xukXI9gPPe2EGTNpmXXM39RThyS7HSAUsQx8C70Te0bCmEVNPtkMor9w77SAqvSZy013QrnJZjlJ0"
    "Rlv2bX33oPK4uDbAAWUYFnYIdG/gLfYNfQF2jlc/7tj5IdlE5ucJJHDJw/phKR0DjzyYigwzguSQ4G8RUuxCmKYlyc1ehJgiJEoJETkknlt4zc"
    "55IWU4pK5FsxyiugGyFZPiCKGJd0OpotdTGVhDnHNSRlm8iR8PZBFM7LUkMvFuZMnP25pTnTJRPNdbZHZmqVh49XSS02ydCK29GXQbxJYBNWfE"
    "zMahry4Y0ogo/WeNHYnrWuU8Hl+uDl9eU9w8KuTw9mfyV7vXoTzfH3TgjvXH+K6A/2yD3eFYH0p+ZA4IWkj/5UH4aLwcIuQGKI++oJnZI8LpRy"
    "/Fmi9tEvUvRm5YurushU+xPfNXComiZIYmsbUA6HGjquMEi21o5RFONfQ1mkR3i8UMeMa2nJon6XwYJWsaAIv2QgJ0y9DofpuccsONClLaO2Ke"
    "ddFRehiFDDuOR+Zr+cD5aL/X//uz/wB2bKb/pAclgahinRMYqSTxoohW+M7cMtPHSCB1T9KfCbPyGJFihUqsLIgGFUi84OUBkConCrym6UoJJg"
    "HlDxcFRYDyRcqsYnHPr/CrjKZ4DBn55+Q/VhbIUNgLaA95hU5+KQEHnn19SAcAIrbESUMUEB1ePB6Z+Q53FO9iXMzJ/h1f9LzeIhZWGbs2A2CO"
    "JlCliWLeL0INMsniEsQa1w8xvn79JqFSYZSWWQOZ+BBcc/5laRlqQwudG8pe0ShaLwoXFLN5OoYx1NXoZC3q19QjITDSVfcmMplt+SgVBuzjAJ"
    "g2UuG4EiLi7y7MIsHiR/f/qjLb1SLCHYJhJDLnqteqPB3r/6+jWq+hWKb5+ixPYYRJ3PYa1BOmm1kH0zRB6Qff4eZDwQgj6TUvJ3KPCd/Z69gp"
    "bxb1BzoyJAwTw0eKNY+4hByfuauAUi2/2z39dLKape3O3ogFDFRwAHKMRfGMC0OSwKlfNgQRvGPS7EM5La7oueyQ7xWGLx9yBo8+qnPwi0/vr0"
    "Hxj09h16AJx9SvIsgf3w7J4AHAfXMoZrDMXrmZP6JQKC40f4mw0aAAqjSCMYeRo85QP4Anr6FAQ43u8fcYBnHyOkUurUQBAjfgQF/nL6NfSP3f"
    "P9hYustldWDxhm9ReGEQbU7hgWyFbJkTz6js1Nl+XKvFDjli50Fe9ydU79ZzE8PkfObVtAbyYg62qGxKFrW7t0zuINb+0yoq1PBRqlkOZURpB+"
    "E4ejcmWzVpuW1UnBgblqlHtVTMxVlBLSFV9nVnw1F2FXpUxKYgVI7mtMUbJfgBxrTbstRozFRPqAZMXSQxLJqDP2EuuQPGA7gWhKSVnBK+5sWi"
    "IifCNJJM87KuN/KZ3xGzV4Wrfe7JDfZft6szGpedd39e+1zkezWov14C2/NoGug13WgFp7msOWwGf3wYPlHzOyxcHpOpXw+KS4t9EYRWHtMFna"
    "N/uOsotY7DiufK3rizgcBtvAh446V34Z+x+uov2sdIaLblugDkAv2WIn6qt4YYe8pXAtL+ygy1O6PQ8KNqHYJgduvkp5T/M4Kn7cmqWKMzLaH3"
    "T7lizxSTTy7/IruRhSjT/RFVjWqALmTuHvSZFpiPKJ6rYhY/dwnVxnSCC5Ag/4QvEzbq9Q2vuA+woNEaFqtT79P51fbTANceiWnnWYS1k6BXRL"
    "L7u1r+iUTSLgQ0BBwcMVx5JnanWcG1Pb5+18g7YsyeRkg/D4u9N/QYNRtiF/OnVZDTJDXHqmplB8nMAXGRPKmKsEb0i4tPyzSCvm8sfDs/8T6P"
    "3js38EGJXTlPgLA7qHDPvsfurzpZ1f6OBiT6YtcXQ3i4t2Lbqzqx8K+SHdLz6chMOJRuvpcrLzXFoYzjDQsKp2mdttkjphOWzMhOIG6kZArKBZ"
    "ADOXn7U5JJMLWdD0xkumQTBd+k/pMOKRFML+IKz9iB1YnMQlkPFg6uUmECZEbmc2zYcEpmR+yR2HydBiaonB1LJsrYiJJXfQwrsFE7PJbDgf8+"
    "NnzfuS8NuyHXjp8cJ3KAtZZ00XAQBO2mHhfo2X8ste3pGN0zahtf/49FtE2kz74Ry0yW07KFtLbu+iEV0avKLL45pvpM3bRehKNAEJPeQrpUPg"
    "cf9us+VgvZaTAgqWWa6FTWuL7nAs5Pfmy6b7BEqdo3DpD6YkPyXxKtjXv5l3/kv1er2kfRc7zyJKIjAgi+YaQIDIRaedGDFQ2XcEWXWeGAAE9r"
    "QURTCQDob8f3RHPv2Zvc/PjxmARZLFYRokARrSwhHQD9wZJ3pjNKI4mEXroGy+523hNFgfYoAriH+NC0YCg/mV0t+8Bpu3XLo0aSkUMXglvL+0"
    "ULa2uD5bHpB1PKNT8cPG1JrPtSphMTq7JxEM2qpysxIh76fwCwNz3Lqlg2YEENhmAgycomAg1mcLrfTtUyqeEyAa/4Ku5n+UEBdOkG0bX1wx5v"
    "xEPqZeGRkMGtpuGTzaAvC6OmU/gTUFLdAhMGaKEK6/jeTcH8F4aHtYpZp6KTG1oiDxxXJDOTlmKm6CoLkVBI1NEDQVBAqiDWecaEgtb3HcScV0"
    "YVb5j77uJ0F9Hh2WyROpLKXYX/5SCrQA6TJIbofzih6Op6G78y5G6cy4zg2Ho9wzQ4y0gVIVBf6Z+UfoB0rP42kEe7ks4KxpcIpIQA3lPJTeZh"
    "B2eq2BJRRuYYiTSn3hj65iBLuyB4Q0ddRO/ZddtV+i2tBId2MTS8Pt9SWskVfBDvgywS3UJyVMPS2XmkS1ZJcu49yn4glGgHkLryus/al07L89"
    "1Egyp5H8SJevTYZEyoMzsXSKBJ+kmxHWFh2B87tj6Q8efUaVgqpVvlA5Shhm+s5VwuBj8elYtUghC+drk3Hy3NRGGXQzQApJ/uT9nZ0ECNrOPJ"
    "wGUDZYJrcHUfIyhTy8HAfj2/xQBZ8wOTe3Rs/XBWwXLQ1AeD8XnjjSEuk6uYEGzcssaUepAGVJR0M8swEJ5zv0yjFvY7iPcKZ3Uvnte+L/9xg5"
    "B311+qN0tRLH0vznt+iIhWLUPTRqYrnHp18Ksyo/Zfvq9JFxOLOx59TNhaIqakdbU3K51711nnO4Ios3mZau/HdxKDkWf395YW9vz9sXv8J5+r"
    "q729rXf/W0X71WO/3V9HrNRnPfPuYUasMCaQHihyFLvjIFhKwPFxINF0sXeyMHHA0DVNlmTlmaO4WRjh5VRvNSJXX5nVdZqJPseZbLWY7APLAX"
    "Gq5P/0wiEQk+epw+kBOenn3RJz8ChMqQmUMS9T1+z0Jdr5DB+OiahbkXlxM/DnZW8fRl+O8yYcocZ+T93771GoiQIJUDj1SI80skqXmlAHbN15"
    "RuctDU4XtJ9AptuDCzBdZdQWR4DER4wqM3f8rd89EK90TuqQewqx7SDb4n5vEKKdi6pklGFmljSRw2FmkFekC74hFuUC6vicuEqfFHs+6t6Ozu"
    "tvR1KXQIvOKwM6WHHtt0Ewd4e/8g2K6bR2jtKWpbtIpx3LZqkCbcmp3TL1FszzRMl6bUtJx3VtLjINkB3fXQDXBGP3JetulHzgVDQwj3anBNCk"
    "YP28ruZfgBT9eOEx0K9FxKA6GJkz+LplMU5el6YvvRioM0ScZ1d8fvgGF8nfmQHsiZn5yopn3/khgQqPdn90wmRIADCk6DNWx04TGt6N5Uo2w0"
    "sovOoRkOC9PU1K5BwL8shmS4fMnxieJyOKvxXTKtWxskpxQesQWjrC9ESadYgkZH5C5uDz4ORqthUC77VTYl0u6TxUY2zQX7KhP6RsG0IHKYvs"
    "F/xF3LDbHGADKj2Q4oMWtV5Wld1KRwF4uSvLmZugQ0l6stRuk2AwXzC8C6nm+JSE+J+4GEd5+lfoRqJ9MkurfgdJ260PLdiyyRP6VG05yjRvvE"
    "XjvNFrsExLNyShjkbTuYn0rJ0piEWbfomhaTzcjtM3MIBpbf79q61FN0pUcePVneSob50xSNZ/W5P0s5immyFEdjqjnQG02HpaSGrkbBiHuKkR"
    "wj0IalHfAilZwGRuQtxcmTXpcj48ze06Y9jSzOliOzYQJx4UsoifbJVk4jOPY8tQq+PZNWtfFMOzdOQcX0VfTzT1nwY8F2PUdqrOydfvMuv8Ix"
    "gxRk0tfw4Oyodwi2BoO7x9LrHEjxCpranGfs2dz1MB89YiB5nUsTrvCPKajuGKsrS5SZ5cnyqDQGz3R5T7pMik2jswXpQSbYtVENaLc/vb2Io3"
    "GYZDaMwBnERsIN2y6PEyFxZyEjEFN2Ah6AmBIUlOT3HO1GWKqOaAdwbwgMjECuEHxVLvGj9opmjpkfVdhgdfd6uMBH8YG0Csuoml1ebkQlL6uH"
    "kokgFefcRJOflD31JM9/1h9t6cURHc7JXLwq8N6IiBfwki+zBusjrXgN3pbXVbaqbHT1OCIeL+uXsCXh172NDwhl27O9HdbT7bwd1osNHgwb/B"
    "goT555BidFcCXm0ImXduCcSjsDo+uRH07v5p96Ge1m9ohhUTHbpY2yZbtPAdrHxpG52eZa2HjzGiu/wJcRpBJCi0sgKqpJfTkzNzCGH+Hfz1HD"
    "egxSyNOz37nGgE0VX5hiTo8TyxCEKQJzUU2/Z6C+wyR8TNT7Eb9i+ECPsoAHyFbYlYyrWfZEcJ2GMuEEgTqrOA78OFXIup8J6rHe0qesyLifkp"
    "xJMptWRYbspcHgZ9bVLKySHiLOioL0RCIQDsPWaaaM+yiYjSs9XcxQ7wFO4CwzgVRN9F4WAJNe4DouU5Rtsdnfd4G+hbDoEXcZiu4wyhJGXxq3"
    "itwBZ+l5G7/dRsFu8N9yJfU5GgwKXH3zz0pnxjLOMmuo0IHuPKOURjee1877zvAZypdERAwQ/v5m4oPqNwnYaoF5XAN0Cl750+ld2r/LPn1LQm"
    "CGS0bbmM3C+WrJDmW9STAdUQE8eBrVMzJjygd0pAJey+8mI/tRejZyzyOc0otHRLPR6HeROI/lioJ7BJt4mV2EP5y+wJo19JnKHAuJ3BAaQapR"
    "W1aWiMwEQ/evru5mL/2tJd+/iq7oG+VgOsOiVXKvi7qixrcql9gNDpvlquIzqMN01zt3mJyA6sPUqs8Dojl580Wd14zLLdkZ2yjmUydXuLeGKR"
    "b+G/x5wvDO3tnHZ/9TXOUm92UlNSoZtfSz3uO27E8DhwBx7vvPDncal6iRvfksFlVMWUEvqC99ygr0DNl3TROfeevPdwn5OXj3lpPnUh1cfZg6"
    "hGs2dfTb7j4/E5bHB2efaJettU6xyeeawOcTDDcd7wvmvbRcuKXPnLEflf8JI985gOYendWR/RTlHd1pUu2TOsYPwrsEqQ2LmTNI9mx49fd1vq"
    "3V7QaOs+kGEfcpNDg+L+xZCh/LA6G7cdUTdzlmpmONnOmBCvrsBHHsmh0MaRXHUitEFZeI9LDR2vMGQKazpC6O9WYPomyot2RuT7oR7UIjeWJs"
    "GLFQG9q1CDlKCfTqkvxc6ENGqqbojksGo2DxXhxgWEpknrAr9/MvpFnOjtBZVjiFGbL8hUoZt4hi97PZz+J5tlGSshzOnM5mFEKTHQPd73Pyr/"
    "mYzbLeVU7XMpINfhvQAQihvelVL68Npc6Gmq3PKSGQM6G0+RnZY3QB1Fws7ublWC3lg7Wv+2xkUPsg2qxFAGivA2g/VViEh+mVlufn8+JatsuE"
    "1SEblaF3YFtpEERrxtR6Ks8+XRv8ijjF11vS5VwSkeowfCkdNAApnIMIFNxN0u8+nGeFTeNwwYX0TdfRq8W30G3L7gJf5Zt29Zivfpw4Q76SXX"
    "Aa1OB7rr906We5L13aZHMTWszAGnN6Y30xKDyzt+Qi3RRUxut/FeuY17qWvsG92jxB1oUhcaya24c6vcjvxD01i4E+Mf+LXbx+BHUfiLoin0Jh"
    "A6KMefE6NwoM3cTGNAaFbSZHFlAPUasSehW197UK6QQC+xNqFu9JFV8RB2QXw/1f9wo1ykFX6zIHYuW54IVJ4+kMbJjFPnxMMRS/LgK6CDEQQO"
    "2KWu7AnvdmON2MB9Vd3LTPJepU7qe7IJ65x2/weCvCI/WNTRr7Hsj8e9xsRN/fi4GPC39j7YU6CH/ZfA9i9o1mFQNttG7phJh/vEytU1yJhZZV"
    "9OJCJ2cGMAGqVgu9S53Bx8TUxGdstbywvObSaL4h+xUrt7roKwytVqqEmORnkb4UWCFWtxyyl5hHlxw93+u0d/ktx7HnN1tDEZOHMh/i0wggxR"
    "8D8UM6f4jYGVVjjjl2ZBdDLjM+C6kkTbSJGAzVw2ENxx2i2xx2SJNA7gPKI2jqD9CPI3ORl6R9dJvsNvZ1ZiEmULkebj2JOHvNnjV7oveMg8oh"
    "fNCExDS5aByBSBGU9amsMJVx9H+Ua5iMFONXqmLlml+RJQXdyAgHJ/pc6qxewmeBN1kN6DSV+9EavNTYctRgznY8rFgR0DPSJzpOT4VnyGN5Hi"
    "92rbxPWqx05l1a2qxv6SiWFgpHRy7DJNDJMu6+GoPt/O4KqVgZXUVGwZG4aGA3RHvmMvrjA5J05MaqUQcm1tR0rEmb0dFeYQdisbby1IlY+VSV"
    "05Kq5lz1EhMSLHN1HHlNaSkhAL3kFXRUoH0XpGfVacECy+cqCUaYmRa9EzDIxMfqNLnYJ6Gb75PQ9HqdzlA4APS7aIExzlXJRP9RkBcylxWAmL"
    "1UhUIpyjFn915wX8gT2G8EuIc5AbJan8PMXQ0H0PZBpehGnXbLS7u+lYreZ/f07pzq/0mVtdvSOm4r7DyncnoPat91OatQMR9s9ikmDKpu8uGw"
    "st7LJW37baDFSHYeo8iIo/+crs+i2yq5rnltRrLv09Ov63ymvqEifzr9V7xP+3/xactecmO0gA8w2hDUlDcrtzis5PLKTyaR5Acqqph3PTa6up"
    "FrFo/BOEtDMPK3P1cMxtS1iwioDJu0MRDj7JljjMMO5J08S4BGtHDzAI2p22FxgMa0uyIHQr/QgdDfwoGwzF3+tAi9/7X8CG3qZgao9s8Vnnr2"
    "nxfQcAkcNMlXNvA+x1UsUp7T1SWVa57UI4SdGtDPUpepr+vSykcky8IHsS/5G/4id8iayXmzNRm635e9Z/NkIISBSrVxGbQLgBYK5t3iPEl1O3"
    "kNDRdtmclTA+DLSZhndiu9M1LF0y0gs+P0kqmZ5mE4jZYBX4M0MG9m+vmdwg2DyS6/ipwK8kAtAWrN88ixiT8fReNxTvLxq7ff+etX8ZLQZbbz"
    "ynwUR+Hob8P3JtAG/PHxORr97TvRIJwGMrTz3F+HBz5MFRkeXzkI5kmacsZCuDeOkjIPQ5ymas/J6HJs5nSBShrBMpn7iWrMVlEUMgEDAanxjW"
    "kwI1XJVyQrzdQST8+Xq6UIVYFIQDXC0HKFt6AdYJiSSWqZ0AA5sXkxX73fRoflEIZXZUgQq2y5GlDKHIM3Z3WNw9QFyrZ0GpTyUBmKoCXbpT8t"
    "lZjU2U2b7fwEAKorSq3VNIUpoowPLV+adTKKEBfodXzSKeIgI8eIrZA9LhnkGMiNdEp0kIf1b8M+BqlWRlDXcxgJjIPvCN4LWB8KYTT0xrHXqK"
    "Zx0PEeV0UGvIIfulXeX77CG8B2VOady8xrOFdu4qUcjiJpZOyyl3YmnnYkLzqQbM0+mEfh1fbq1PUCtEIrJ9jv8aopdPXqG+/VvAZeNP3k9EcS"
    "Su9h8CDjWPr0H4Tggf6NGP7oWx6knqnAdg/FtVU9kxIKMOK0B+Pv/e70X3lMQh5iUBzd1g1XNjmy/vlGZkdfHrTbbc83NK9diu5OgWvkifqf+V"
    "1cFcjeCtUnhlxnIjgOrMl3abQb3cj/BxBJVCjCv8BApSFAtXz2O3SLEC2Kns9+l4ZETC2h5nxsf6TH0Xcmxe5wvliRxD6eUjQA+FJP7i4CIoKk"
    "/pf4y2US0AlZo95oildU9x3ggoxSTwxD2O3iE+UHm0TTURCLy6kKR0qa7Tg9N0fyiBXX/nQVWDtSFtm3T9obhidX/rmfCE/0FU+34A7KBJ27It"
    "rLE7zMB91tUyKYCtYp9kxfbpryq+++yl6b+OFc3fYZ5Jxhkvgl9q+clIyDgMtpAN7ZiraJW9Ib7FNEK3j3owzBJGZxG7cHHTKuZ5eeYauUsjGf"
    "UkZO2VF+DQp/UlYIofv0vuAjwfVl5AUJBhnWvuVXPAnPiIac/gBdfwH/wQ9Hr455FOC4T76VERMmukbXWWRyygVQckDYfrMnDDQOjwtVXdhyGs"
    "xfJRFrNhZH+8R2gIP1+Tnr/iCKYe/UBJ0KuqPhsCtfJtFCfuBGacOZw0nRNynCpmDusCnCUry7mpl+kH7W6zHXCCkYKzp+8CjyfdFklc2CZBJh"
    "GuvVcpTcHgQLr1HSXEK4OPTaJAIJOi6DEBQ7zT6yeMb6o8DKLGnJ/HYOauCs87wUIYuQehwhzV6VK/2YU4UO1jhbuhjE8zHg5fyllpsIS24QOe"
    "iGvMXITaHDyYhL2zs85mb6iXPyDmzrCiimPm06uwTOVrPhI/K56raIIBzvnkEa+ve/+ydxqxWni+6mPCXnxnvMdulVwZHreloYpfBVdIL+NmyU"
    "xJ/5S9DDzFGkagie3NMPGMM7UPodypwMbPULZ2JMKTmq6WUksyh/TMUNoA2te53Gvw0S9wp9WwtA4sfFAMY1LMr+hr6ZYH1PllB1R/gJmlQRCj"
    "GvAgLeldl9EC66vWZh/7iJeDDoL5gxplIavoV8d3kqyAco9PFABFZ51ZtUGeluyrEr1vFGzBIr8SMGoT77RA+ljc7E8MTXB2fGwZwfSvxE1+NH"
    "XIqva43co22K1saHJLqinx3QhcfS31STYz83vVUfYuxvhY4niug4rtaIvVaw2YbbncA4b5TvOi57oi8tEyEpvi0eSTHp0RkuboZ/JHEEZ89cdC"
    "A94Rx9hhjvmgQznOxKnRlOSPDPnxGdcWnuC5v6F1I5+lT47pqk43Ooer9enGMDBDi6P2QJJHS7FKWRbFwg82hKs1xaJHpTrCAR8HbhnzNskAJZ"
    "82ThJ1empr5l96Nzdo9yTCbLhiXU2RKcEvLoyA50lcNwlEz6TTzqk0dC+CyEOv7VS1+cQ/TjFm4ZAuozQIi/pLe+FXZYpx7Z/WduwAUK48PMJb"
    "sL8KFUqcL3Ud73kWZJhtIVbMsdIkloeSn6aPVGWG+UkwfNWnZ+jIPC4OtczoQSIHHSwUOVqeYdApNWBSq8BfxEChvKSj5XOWVl5tU8DWl+8aKu"
    "qCijoW1mRnTCtH/G8ZBD6F5mZOgdnmxQhugkkE/MGKjLvMzFx9I6hg7FZTkltkrkakTLnJzqW6TvPQGCxmP744WV06/qPDgwpookTexpGmTt03"
    "qponrJGnWFWz27hAH69JN9nO4qvJTHvVxkzRToNFz3yxwjNs42swebm0xvxOvIwfw+j8Wp7hoIgfjnEoPPJQQ7uGA2goA4h7dCqCoHWHG2LJww"
    "z+7V8y6TRne2cLjG4tGdLfM9RLOgtF8cKpHKVNTpjumsE92RdmIsLwpX2Y3DW1XWdJABEWBqe7Px6lD5X2t61Ca7LXnCFmlNQSwYM/GpQ4A91l"
    "ZQhtqY8wjMhRjgNIQ++yWwQ+nl7Mq2en5AtrM11yVcj6UTwWMQy37PuPfg1bpcttsz0DEALpGovq7RI5Sg/gUkq6+4NVlZT+knCcUPyKD9dS5y"
    "/xe3pjKS6u+jIwl5OT8pGacUcR5gozjTairz0pqU+SJUSttdrdDUKzX757S1AlD/JUyw+gW2QUa+oV1pus5OosM3qLTuRZG9FjTbT79wZzOxo3"
    "H6B+gzbhjgZAjX5TCOptNrUfkYaTcKNINg4q9DEAJZaTmLomSC9jIHTz3Z6jqbE5y5dh/q2W2zYmae0TqLLfoY5sK51c32nYSC9jwR3SKa4e74"
    "Bdwi/DQChyR/iKNAeWZ3iXk5A9W2k8BAOdrz2KE5IrjdOsVIDJNqlQnBuJ8BGVGEy27ZGOrOrWu63uXfjZAW8/ScW86G7oPnvDq3jVFTXOrI8m"
    "b9ClSWT2/ixUKseT6R7Qm/pcuRT7Rnp+LWbzud13ZZcHFeuxn1rHe/n+m6d1Hbmcg5ejQ2q5utgpBu248QrFz98FBWW0VW3bY3FTOrqEcjeNa5"
    "+lNp3ZkKlfpnLka7kMvwZhs4Ar7kbixY5oMt75UKb03pCWblJqST/6/ZDnsbWlxBi0g8ppP6MpuqfE6Vmlgg63U5Od/F1MLmSSfg/PPtV979zV"
    "VnoFGVQtGZIV0FIy2OYcaLZF1t0hjaFLFGN0xx38gpXsRC/VqDE101RFoULXZSmhOKd7YhwwlS6ulVkFZgKXCW3kqCWbmEyw2jm2rxdlCNXi4B"
    "F5yFb2Pb+nymDEljQ1BFtHyMf/vUgVscybl9zbW9TIE4MJy+T/STWSNUY3RYnOdvu9TzImmrviFEcQ0zMlxESw2bx0mc0Qwd3uG7HWmYbo1avU"
    "7L5EELGa33Lzzh0hf8lCdrGOb6AIV8ge99RtFDuCFaXYsHFoKeOg+kqPIDFHpkZT7kjipfytRNVqKvexg12Ey58uD0YZ3C4xlAy0SfgnD+AJLZ"
    "J9xB+SEZj56a0VXwaAEt5hg+mOlRXkUgPhlM9R4rNxsvYRIJ/Kf5UoW61pxhzMUVyXTPubha2t6fe3H1aO01OjOAqfpaSyr68PQ7suJ+QpZ/sv"
    "F+o19qRabxzekTPg2LK6nVrc/+SkuesFwtFlGcFE4W3U2N4tE5Z2vDvdhcQavgCEVanvjRyad05olbjmP9FzhgiapmXjIJgOycZhSQ5wdEpqzn"
    "lCvFL94Yzc/ui19/ussS/Ljta8vDy7wqkclFqLHDbCpCnFOyIfnL1QzQ9NwXI9xBSqUFCnOV7uM/NeAWC7yuh6cSq9l82W+OYwb/7R/4ZGfczx"
    "4taW1bRzTyopw0gPkfYi4KrpBwZFeej3bWPr2NtLpnVRdyYt6RD1lJtGydo7QleNLsJfAKY0Ke/rM0v+Dp7qf8NO+t13MO1jx79Oki4dWBIlNt"
    "cXp1mRaS+DGh5g6sOjRyd/OVFcQPI2Si49pKBJuyOPhvAT7EwSLwk3KrCkhR2c86TiGedM2ZMQMluEhsU4+Qa8UD5gfSmHRTy7NpA0zWln2txT"
    "0JAuPO7cuNMT3PB5vms4vHImQYf2ykAj0HiPLQVZxuLCs/NbDcZpIC+nxgSuULdP4iSLMXJLPYkhcledRod7qDbJRkcr14rBgRMcmnaBXkK42b"
    "KARJF88K8T6Rtko1q8jhiJcQJES/cKzfCrLdz/jWop32YdORZZe26/++ClYBne+V9PLehvKHIy0dRDLTalJFTs2AZ6zFdSVMFqUOzWZoDprx3F"
    "DypdbF+7gHysFa3JIQpr4qa3XSfGxaQXkG65CwuYpisk5e6UPzqIUYHMFvXKND8qZTpMztD8suxgkg7WFUSj7ssw/5KbE6J7XZpdjx0qbnzFFt"
    "Xrj7jOStP6HQr/tNyoakrrlyXKqbF16qm29xqW61fVT+VXqbTiD0Cu9sOS/XqcOgovjh6f7IteVgMU4/Npph7Mt3TmRHXCkj2BUtY+GReRPLvq"
    "hnWCPd0tF5r+IVYDPfjndAi9dvO21E0Q+xGqIo1jyp7Luip6RCpMOi2eJ2BKzOz+mRgFD8O03k4fKdWDUeDs/6yuPzVFQcdOtiKo9MI6+lDjYl"
    "DBYpgtM+KPnUfYrfpZzsZKvOeDe5dhk7g0XG7GLvlgs84I1C+U3bBYra+wVe4Z6+nbNrOHpDofR0Hn9xl2aKgl1jWuv8fSW17JifiZNrmXjDRP"
    "m5UCLe2ObkqKbVBnHg3+nTv8Aspxoup/WN+1iGZcmVbxeYqoF/+CJ7RIQZH0r6twPSfUpdGUJNi3Sf9RDgxkMhYDzgdwIc/gF4EDrim6vKl7JK"
    "5yN2FIp55O6BHFSw7XnkjKwiJIcSFdimczq5MD1u9Gk+Vu5TTnicPoY0wwu3p5PWNp9qw7K1qGh+O/ZXdILIvJxHePoUme4SUEgjrm7rmpYKJb"
    "1PPHDR22z8hRziaU4vul5xZyXjzmgBAeX1JQXtM9lQX2+sLx/yzr9o9rXrufa510Ek+lPuS8802JSXhedjE0h+pL9XaPOJlRJfqufhGZtkA17M"
    "nZbhpz1O+rmOwDYdsUgxZocVHR6Zgs0OO//B0ubZE5mrrMMBmDhUrFSqBAwm8/nZx0S6gYh8f/pjaVOXzgw9Qt2W3qlokuHXlTaZYoAKoWaonM"
    "W2MsAseXAlCklcVIFnA0irBfKaK1oUUZF3W2zo6jF5ZjiNNutQZiARqVgwVBgpQ6VL0YKHV0W1Bsoaocj5z/JaxcnniIbcnPcWjDQW6ohkzhu/"
    "UpJRwJRfMtUuzKORnQyEPLAsrPbGkDkyihtWTRJq5dqb9lMO2c/i4oXmrr+36/OYaIJ5Ggk+jNLoRHj6b9zgL2LTnT7hUih/tJJ82DgszGPRQY"
    "5NrZ0xjznYk/Lo4ZH8o4Ur1gn5cAGjADG2jCVQnoZ5L2WD6lM0Hp70UWYuSS+3mpLBC+jpZJrT0phU/jKap33KYJVfgeJUpqiZmEaK+3RrKaWU"
    "dbhid8UbzPSmcRJBilNmUmXoUBQtpNNz33LwAX2ft9oXf08qqXTKLYtHIu86scGjOgUBt9mpaSbYymCSnvdlHbCQFDksI7i6ONKRxvwyVYEg5V"
    "albwVVMURHXtUgKarKt7DLmpMujoiKLReGomNfdLcFDRHdSldj67XYbu4d3XL3tMIR8CKapPIfBx0QCIDNtOnAu9Siw38i/cfz/y1Yszq8r/sk"
    "v3E6ldXAhP2xN+jt7vX0xNl1YZYVshW0g5Ok9EgjMoZJt4V3gFAp2QuXKeEODEImHpW6puEfII+zUpZTaMLiNMWwY24p15rnZMAmEgw9n5sw3h"
    "8M/BhDqIZKsBfXKIS4Ovd5ZmUqKHbRtVdevVqQXkgGpvJF/iCi1rwLSjIk8k5V7aAnabDZG4sb3i0jDC7GkkRHDTtYTOnCDv/WuCV98lxBosxQ"
    "TUnmUFV4onMgqwxjB2HQPOC0xqRAy9IIupDGYHhy3VvG1zSwd0GMZ2r8xLhmAfGtwUFtMV3N+GyoSjkGHHF8c2QlwB664rPJBNjDTBhuvKKNg+"
    "IFaJhqIee4kHMM/2NVnFcqTuiWQy0mAp8ru4iJX9nDbCGLOM9qHZc/ioLsal5+TJPIzXD6BVeEtwsbKVwy8aifh/hL718U3K1h5vkG0zWLen5Q"
    "06Fptc/6TaziGKMoIUWQ0XENDx7QkOhYtIzbpEr0CPVqfjmjDnoHcseXSxXcPUwPiAVaNVc/j7VLHfTGLGd95OvHg4fQ5QsKUIxPSuqENy8YUa"
    "nVLRB+B8TCiFuUX9l0yBVJNsicdYxj6bMb8g4J/uF1oSJUxpx9+Dnhl6Lxj/E58Gf0Gf6W+E/tMycowNKxCJcAVCpYXp/3TT2b/QLGa1DBL/mx"
    "CR8nwFxyv4rMdhh1VSujRaTmbYgIgVoRI0gkL0RzrCDU3CK0nkbBQmtEi9DEmzgc6VBoN3FED9z9N+0jdQfW+kiOVIHkKK08j5JwrA+Bv0gLCK"
    "8vrYTmB6a1LxyItHKaS5FoikK6KzB0LxoNGBuW9DP3nlNfpXcm/8hzyxlYIvKmqe+YwcQoIPOGYIkTM8cb3VXwFzdwT93CHQs/6tixfmsKy91A"
    "VLtBT5hwj4YJz96tlDDPif0g1yHIaf8ZHogH0qlwCXhx25/PYf2GeHeLyWfh5Ef33nOavFqXhT3qwXJctPrw9Na9cpYtaN9SkvKC1omhR/00yR"
    "rR+Ab621Pu0ytTzkqB0eib5JJFgadMdEde4HugW1Y0Qp9N7hi55Hczv02eO6icVem7e7JNXkX3jOdM+M8038QUHwH35K6R6EqGGrXmbmcaO8ln"
    "8aEW10B3zIP5/uTsMwysIdLSoOMWj7/xPZqpGL37jKd9Vy58FI8BfffQbvMd6vjcoxGTC3+a3rrg/nxPlBcYOVk+pFjM1GWdUQSHHyhpKsUIE6"
    "6J6BPHvTOhFLrCfUHugI/xlPpHTJyjdUUVyXXue+7WSdfGeECBzwnkBwArxo0gE+ljdFGpMwotTK6avAERvPwxD1GgQpOJETDdI5TJ7GvYR9Y9"
    "NHVj1Z1bYZjf81Anf+BO9/+FXFpd+zC9R/jT7US3D7dJQc+/G60zCX7EocvE1gkESnEilzVJW/KwASOxSQmLXsof+8LUSi/xAV/gBW1RmT/SS8"
    "p1TO/wSfYyj3nGolg+4n1TLD+I/Tn/QE/7BkfA1+qXaMoO5YhlrHf7WjE5Eu03fjbui+F3/YXoSc+DQUUozQMlXlVcMq4jQ0fWJZ5esBz/i5ha"
    "6o1fwXKi2lvN3ru3X8cXsnV+4z8uYd9GoRu8wK2KjEKaez2AFyxgBZmbAQ6PfS5F82EnkwCYOY2bHuu+ij+kMFY+iKCt4qAWunwvjhZBnNwtl2"
    "qU/aJ26MczyngHypIfpxkxmt3GKDiocpct0Q9ZXxovOV62euZbSt6BMcxeklbVk6wH+eJuOdF4VxoLF7bxYhDhJQPmeFk/jMMkuBYcJVBdv8tu"
    "xFHg5O+7028xtIb+XcbEINlIvpLbuZyquVGU6Jz12m9EWF3cQ3dxSeA5OAKJldaHH63CK5jjN0lrfw3tWKDFjXf9VmdY4hXg66vqLCBbwrzhwR"
    "c9e2ffsNyQOeHDJaJ22bQliLgTw4rriggu1nKo0rRIlVCppypdN0d62N5vrOEDhk/GKL6gx0NTwwmgLlJNO5ZA2owzzrfeaxpK4By5AFwXArrS"
    "J/RfyJ1dOmAbdwn7LMcpaRBfKY74pOJtGX7yKh/ALc1mdVIh8fjFKnsxbPbm9Q+WL/bZiwb1uHx888VgfvPF/jG6PWOoR3i++eKbMBM3X6zefB"
    "G5KLrb09trSM35a3FZg78GxZe/vUd+QU/kBcFv6VjlgWgT2DiVAi4Nkga9eod3gqlMsXN698b8YBouJ/wDPxb5HsUgsoDwlt5F7SrkmMThyfF5"
    "p9Jv8wyaHEKyjxotiriVomGuucm22V08nVP15B0EWEQUz7KVKcUJNypbdfPj+Mu6Mq2Uu8tUmuH3QdSVgj+cfaZ6J7brr/1windxYSiHoiW6ZS"
    "JlIx6vii+rDsP/iFZs4q+xXkIq8DRIghEI93epZQswlxOYBET41cK+AulomSy1amSaluXiYAhatPY5db5MiyxXU9FCum4KC4YCgdJMuiTnfnP6"
    "iIqI8D9suRoOYZONV1NeXPhA60X/Rjky26XposnHsA5/poK/FQFz5Pb4BAOuijG9IiLy8G9u/2Qq+D4SHBjcOgz4GlF8NjT/KUKhhmSMZBQksL"
    "zLnDo0Lns4xVWycyqx36xYFJeCj50faYAo9f7V1zN1tCLpzhZGTPp2lWISpd/UTVk+fD8J0jZB+xKE50hrbXM0XA6EkBkRy4EJKrQ229CLpp/z"
    "8g1S6V9T3LcQZlzHa/c6amhoLJdYJJm3nRHN5LSTrRYoEimKaWaF45RuNbxzl1v7RKn0kt0fjdn+bTAO4hhAhX0+C0kadNQQNgiWYQKSPIj7d0"
    "YL3/BUNlx5LQaSZylLp9cVsobqvMa5OBOn3Dk1xME9R+TgcENp7eo3Hxf6/OTWoSKv6h9zP+TfKdf64VfIcypg8a0Lp0jEC0slZp5Tnu7ta+WF"
    "UiSIVsENdarz3yLY4CO1G7NBEvjG4YZcui/FG7V9sgyitsNs/Ldj4BvFQTKWm8t988agxXKAS4P0q9JmWe06Sx4om3vK1NTu8coqqySaYShBsw"
    "6Pa5RWNYYtuKlR0knw9YJpVFphTRHsBw9K2DRYS0qhR3yjtgWZoJaYDBLX1wobPErLxo2Pn5Ch6uscHixdUqzG+MrkN+Tk0GZbWb5pTK+5XdK1"
    "5l/N3vRmVbzP34FI/4C5eCEFR+eMDIQfFhyBFDgFwWkSLpmjKVVSdJ22oWKzGexIpRZQ6cH0nGqZm+J1al8BAaLhJGDKMAKLcYhB9gcBAy1tFJ"
    "KUJxHSn07v1sVW2bY7ldPAClaswlMSOG9t6pb54wSkIoSV5wqEHzB9oF2Ow3gmpSojGXwqWwiU1uZ6u0wXML5/o1l3BMrh5lSezAGtiPkrj/bJ"
    "f0ZEVqiCV5K/syq4VlbOVMqICG50r4B5EODOg+Qwiu/AW1gcds1fsKurwSylCbjEyyCgKrTqYh6q+GYOnwAlk4mfGB8tvIB1meoKw3/pDBmcfw"
    "HwIh2SHENoyHV19nokfs+5IiNGDprRvjF2Qky0q/oxmwRxADM9DEQJtA4uMQdXuBGvcqLabVjWOnsnnIez1UyXjHPDXXHFmVdgNg3L7d3owYwG"
    "l0Ln6/Lu5mBXQl3HPeujt204kiWcDeWGB3O0YxP18wX8U9ght8dBFCxTdMcFHUexuDwgpg4PeaDuD2f3lDI8D1It7zMtESMVGMfRjN2NVnGBmC"
    "nUkHsE1//kRHC+XI1BwwqLxVmj5hd1PRLEo35uQ3X2ilT++9s3+iPFKPiqoFUUA8LYZP8avRSySMrD+XqkKm89R0LBfZnQUnBNuO5uXyGAIZNg"
    "XSni5hQ1iaQ0Pn2i4aJMRKTLW3JvCdHBwMUvCUV+zwzW845/RBW0ginl45Mu0b0uZlnH8rpcKpFzyYrVaG26umO36OXE1qs/MyHfkrQ+a/vbNc"
    "9bd12o4vpgtLhrEBncvVhYfTVlS/NjKHUd6fElAaU1eMCViZ8uJomkJ7H0b8GxAuVJSKQGmhRHq4MJuxZMA/ROIcYEHIgmBOZj4cegbimfE6lc"
    "FAZk4SMlm7hV0aGlSRFURTuSSk1KQsRxtJhAco5JP37J76xIzQa99cIkDJa6BVdn268gAZbo4wqOkpYC4OeBstl9k56nC/sIZ13cLsJA1E6i+O"
    "7/z967PclRnIu+/0ruJ+yIUXt7+zyhhxMjjQwYAQrNwArWW013zUzR3VXjqq6BUcSJQMK2ZGOb7bUMrPDmWGYxRiAbNBJIjECIiNX4ffR21pti"
    "/wXnTzjfJe+Vdemei6R9duy9DExXZWVlfvnld8tfydhbzTdqZdiZQ62M5uA9SgVlNYaIjbEXtqmuS0VnZZgbun3DVOhdkR2BZQ1GLdirKkjzJf"
    "nSbwnz0Qh+TxmJ4f/8HONxsn7hivpWuQa+28GA5Y0I5IL2nFzFb/BLFQKzp8UkysG+i/JUx7p/RUcOPnXz3noSZdBG5NqZ/wxDBSxHfnhfFCpQ"
    "o34SlXBLZZywIIay9p9akQf+TMYV1sE3degsJyN280S5WbmVbwt3i2+xRI2/9PCZXtb8LOshVYvJvaH6jEpMoCmUJH6AyviH1YiS/sHZHfyADL"
    "5Nxfi5Yb6vIisuZEw0AZ8pSfsqV8NVHU7xA08O0YlFtsYZAis2qwhUyrr4RIYdzbNM3keM4jWco0Ek1/7fqSzlbqXYwnKSTROLYF9zfgK3e6sV"
    "a6L1mTDdpBt0BG0fY4DZrPC7XhWIuXaDTkur3NKd6lWvJCiyVkIL19v1//w9tHsDPLhfyhXNNYN6m/klbtKYRtGqkJIkKoPxV/qMyjXvZ70X6b"
    "hxTThVx+Aql/aEkYTAbT3xnCUG8nYdSGFpIbC4CkxRZtIEeCu9Op2Vo4GTCGK3HJ6qDCHKJsmEHFrL7jsY2frECIkRhyIaoUVOAmEJg7T8NLNe"
    "KS38lpLlPRujwuytJgwNlkWBxgHurRmrS7Y1ws9wlGP1q+vaXml8gG/Je/G2szrQ5hDxKnFufhMZ7B5Vbqq0Bn++K3f7c7lOhhkpsaRCxk1UQk"
    "GGS3ROFkfFzjpjbEN5Uuei/jACS6JMubxaTfBFepHPrPaUADsJbJWhlI/UWcnLHCb4FacQKXQEXb/K6oI3OlGUefx/KrGVsSUpoBQUUikWeRCR"
    "f8KZMGFNveJfel51XDqK9l/xSnedoJKmEr23/ot6ItgZk3LEqeH/4l8kuMpMrgj/aoFL5HWVI0GXWEU/OEfCG/xmwvEBK4VzA+05NC2vUNYXFS"
    "XVz/23/0OQKXdXK4e/0yUf/z+3UI+puJ0nzwFTlyNhPBZpLPDLNwIELN/GR2yAQBY9IQug0PwIyn2vsa+BtpX0XtMZUXoS/fn/vfqvUhZ1xSR9"
    "oY5KCW7KyCkdDN6M8yQbeFotXG/haTUsZeFogG0Dz1F3we+2GfO84REfCgwkaZGASapsetk823Yq3Zlr91WWDbPky1K3cWxcyUCZK3vU8QjXN8"
    "yGimD/huwZxulhxppCLL8h5BX7QNK5UdPf8zwZWGO8PH6BocxLbAgrB34pHmeY+4l6gjLzYNzQsTV0VZJ0KxttwU6kAybzQS55DHDXHZT9yYlx"
    "lA9jOoRGJQiInwP7YUxGBFr7tpdBh2Wk308kTOkZPvZlqHqLKbaLSTwWeZmCmVRSRNyOjz/N58DQG4ywN7xDLNChaL09g2uJuhpdArN1y32W3A"
    "NrIyt6dk79sabPPvIxOirYrfEcUcrX8iROBwU4ZUkBCpd0LL0BdRa7Rn+0jRH4/3TZRFVhPaY17uyKWN0p8Q3pxFafviQ5ifsbaTbK1iljtVom"
    "oKsjs+QpfzHAscg2C850nMBhiHNwrlbLIkkxjERNSSX0iGrqWYXBbinWR9kq11hgxASEEHdM1VM8mlqIMWYlaAuCmS9olvN43cjdodXny0glPA"
    "1HbCNKJ7gKtmEWbGGXOz8Y5D3blpXKWUYltOOHxttnBgAhxxXl6ZYxNq6gV4cbl6X0+RPyMrbm1plof4Qdh57cLVHVg/2Ujwav48ZK6wOr2cFS"
    "xsFE33YjTnK1cYBgbesiFVhXlr/RcwtdrlmeltypfOPJ/aTrRQrw1ThPPcc506NaNZxU9BPkIMMTNIVWTpzyVI5d1aP4jaG7faSyUCh8X8myPu"
    "4TGtN/wxm7wqqYZdYSCL4EJoC7/GyyvhFLXVOIdTxtPIYxVzWFIJYjhOXkIBom6jCzasS+3gWr5ArFjGfQkr12NSkjTxvJ5iwaU74CFl2w11wN"
    "6A1UHAH7TcNovryqX2sR3xG/PfsrugR2nv8mdCGDTDKooi4WK34l6uqJRdX7BVXlRZJCraCps5bHcrCpzc9wcdNStHuLHkZi99gKaoZ7bAUshP"
    "mysAjH7ehfb0ub+lOTyb3Oa+YKvZzlqEPnf+IMSvCFwdXJ7GJTmdHguN5JmjlcPN6o/MQfldpoA4EtZ40q9MIxip7oGmno2aFz9a2q5dPgDxST"
    "FPPSHEOEJ6KzhqoVuv0JLuArXAcrK1GEKTGkyJrcRDlt7DWJxtEkG4KZgyUnINwUUcX/xgAm5hLQWAe3Y5vJSD3Pb+LY53XpzxtXib3+SpTAqU"
    "x0AgOoU2+xUJj2UDjH+C1nuzk3PruG8VkTW2DbEhM/XHPyiezhXXk5vuWIjkAoPIJa155P9wubHW1qQ9HjQe3IY4oMG3rdNTwP0XNipHImVOiP"
    "jB/9aV+rJa3+Q5pcgMAOMA2ND4nfSAolJJ/RmX/o3VewYH8rSBj+wFVguHB+I3fADPmSqPtex9jQ63mWri/QWY9oXVs83IiVO8Dcwg3lFMU57O"
    "34RbAs56t1lewX9A4ytfgi9A+EOHvdOHPkL2qrAjYWvJHiDrqzsmTjS1LtahyyjO2baILo8EkBQqo6LBAknve88FZzupRUB98iKyfs5WC9GSek"
    "TDoq9iuHvMokjgXLkqNK0YFTxn1XVpoqGbhGn79GQDwVgv8Ch+eGWqh2CUKCBTY4f2ChYO0aSwQpECnFjDxUgx5+qgz1UQsqz1OfLydXTH4z+K"
    "YKY7BXb0KdPxFyv/4YDVnW6dL8cRIddhHjtf98u5KL74l/wrOFP0ZV+BMxTtJyIg1atGxUFkRVgLHWDFSdER4rWBatwFk/UruQP8GmttOu13fK"
    "DqzSffvMgHuHKbi0L5eNNxT1W08qK/X91tMamlCPrt5fKa2zU6AyGuqWiHM9RiA+7NSkSS8H6xrsMn7a4ZSA6W2eYH/CtCy8yhjcv2TBqVMqKZ"
    "e3WRWb2BstDCAKJeXCK0U1Un6SQtp0aqfpOTXY+GB5yOYtUn5qK6vphuCq5U/s+lVnUD5ibfefb/dMWF71SBYqxCll7UHYuU9WL3tCTSPFBHlA"
    "aXfrBYPttv5zkzZnnZe2yl5H25VyfS+1LC1oinG5JbGB2n/cOqXn59XLqiQy32mfwgjn1FXiuz5l65Zj69p4U3eVqyy2U0EQKNavP+Pg1zuHXt"
    "kqfg7Tf5xK9qIs8FSTlaE7ZJBPsEpEP7Un8FOjWLspv/KDgsfqAeHFVrmMVwHzkazHbCtd7lqcWlfdXF9M6laZCQ5n/OdlW9kMyljZL7f5iFtD"
    "juw01Q6TA7AdTpdxuoBNG+24y5KYLCviak4wdIPgOLgxFVC9yEWLPs1lMHLR1fufb/5RLjP6XB4VDZH38ValHlq7WDzb5xAR4EQD5Gapq58xal"
    "kINg8mmaqEVhtl0KBxOyc9Tztz9hK16TzGf0C1fbuMS8Yc7NCuZ0+ZR8gXk2Wvm9E2pjUo+qrSyL8RdtvX5UqhMiarZoaERuZHtlWrFBGU66HQ"
    "jWNFTKENV9XwRzDDN6U2eAkLrNz5b0r8XJPFpbhaaIDvYmFPoL7tutp0uKzpBvqkPauRt2jl4UHQ6+Rw2V6JVwh9xV2oaGPKGLiTa1Iez+ZGhu"
    "m1zBlzmoTVbdAPRTxa64mXUnAL0R/BT/4sYPjVWbEofHIt0+LthU7WeR37AUm8KdOjzRjk4IfOSTur5R/gWXt0Ckq0+H5olV4oO1UfH9Yi9T/f"
    "/JjNq0gGfzL3jAD9bqr9SHf8gqMBeuOT699Ydv042fLKLbyaAG34SsVoVLy2YrRRWwkDSB2u/ZvrJMx3jbkGb1LG3qkU69zidT4Ac1dFUv4rJ+"
    "ocv9rLu1jlThycIZeMI63XsaqFk6PySda+61bn4ghLE8ecJAY5406Q9FmJFTZr5DEDCrNFqS6YkrJJh9d69slONxBmahJkIR/HeGY4w6EqZy3R"
    "RNfHHgBS8NfmVPGuFu055fyyM3wyg8tyjdUnB2bzQIreOZulfbsmQ6PqfaKEKnemYkv0XCXojRDl6f5g0jxyqFjG7IVi/MaQq0iS44/BWpImxY"
    "YzFAuOu5gUIU8xFF2rfAneC5UFfleNdCmc4A8V4or5kkIfyqdqLIsQORIhME2x3XPKbw/9s4cz1hgvNNcY90xp5B1WozgUdu6Ozvz/5mlhzoSO"
    "SUtY1+CPvMVfEbLK8vPmfY7lJCceS83W5J3Ho63VsyF+cIrOYcd2kA6VwA97oiKuuNyriW4+2S2qquEKjnbP2MHkrkbGINGPxsMloEFhjH/Igd"
    "lmecZ6n9RVCFGewwZVtJh6rBi1TFtFKtUquYDdh+pL3ytLVowF4T36S5J97WjqaJNUlJWn0JkrxsCwYlMuuzTrZFrzEiW0viCn3ZtKVSiTDvB7"
    "0bZ9x8d39MCHbEnPWHQkWkutsgBMCe6Sf15UahhbmxiKyXW9N6lUnOd4virzFxHHAibZput3BjXuEbsdQU1ctxv1BFbubis0CCi4QWYdyrQC5f"
    "6HwjmAof+jm0Jp0id+baxlsNmnU5XpWVOdSd79RT1zqpd4uazOm6n07P9awKNgFX7OYr9fxskogNCZ/nt/Iw5AdKa//nmZbMZzcnSypArS+SlM"
    "5/RalBSHh9I5TV9MMaVpzTSdxbJfprFD1OkM05H3WkCdziwdupXyi3k8D0lHPZpmSuAXVrI0ASt4FpaO2wYYheMknX4ad+HnyFsH8RilUqC9PZ"
    "ngFzKDFB1+WT76kvy8jGtZOnxhPv0UeTrRpA6o40xULVZn+unm9MsJtlYWRVLL1Dkfw/wl7nUVms5aWUw/rYXplFvqx4ao+Rks2CrzQgyeit+I"
    "xnHaDakz/ZT4NmJQigG/UStWx74n57frxNUx98ViFFWXRDte5wW02VOMO9fzdeQ1DYCdyeyAnXgOwg5abbjwUxxYNPLjesQOXdsRsfOslnN0HZ"
    "C2o/J1lak102lm77wzYxXIzrmIOGymKD7IrzmflbGcRiyjUkmVWtSOddRqgCZ2Dl1I9ZbYzttx72eN0o208wyaddxTWEhdODvL+AVsTKeXdmi8"
    "HrIDyzOOSlHgbR0xO/yIiYnf+5CdZdNYzZ9bADunpp+mKHV95zENkJ2ON/igHVj/SS61UwfMDohkpjRdG2UHVyMoMzDJ+3myabREDW7nuSXURx"
    "jam8TNwB2puH8kvKUQ5O0sjpIxfZoZbNaa1issHPmEgg/Xo/Zu4u7IXlSv7oLdUS8TOftEM3dH3yPdL7Vj1pF3eA/G/29rlAp8x7rQ3hXC8B3o"
    "w+ooQ24wjmua4BJqgvCoxnPeKmMxF4XH3bIXsBjI7BWdGTzeju41E8Dv2MPmLiJn+3Sf4jQ6E3znTLqVbccXOENFhqroxyLUnn35kUN4uCfTv4"
    "jRU5HcHE+KZAQ+cg67CAzmIJlMP7Wlkli5R4PhaXssLKh8+ol28SQLsNTu4aSRw6PsFHjZgRb0J5/HU1AhPtnPuOPJbpepnisB5mqJoodXslzl"
    "uPMqO34THdGtLKFmxsqYQ+FYEJsleNSxFF0jr67A9JMTA/iXrCyeJEbPWd1/kCAMNsdrcZmMUPE9FdMHK/DN+1hqrEzFnnjxKTUYWOfLQzfC3Z"
    "BG5aSI8X5Q+1EeTT8HsRRJPxHoNK1lMJCqHbS1aPzGGGWGy/Q+ehCCT1AQ5iD4KE06bruxE75Hmdz8h9nwPTmMMw6emih5GdXcxTMifLgtLcB2"
    "G3NifM6aJYTyQoKBm6BcG/bcsqCQObBqRRtcsA+ovy1YQ5iD1O5yAO8Dj9vK4HVqbdsA24dN24QROoWzK84A9qm00hNLOgYh5uT6BBolqE8hDs"
    "b0qRo+ZoZoNtgf7wT2WdIRD26gBe5T1bFdAT/KFnKWXpjsI+V4zISfDmgfdUfCNavxnHAff03aF9sNzw34mUcvHwj5M8cD2yFASZybHTIIAtIB"
    "ghoUkPIajhEF9ArpFfanSKdhnm766TpYYltJpHN0bCGmT23jIbiIIkfjbMIxBBxGcAVggzNeT1cgkDRATEtVMNBpy9cLcIFGfuTK4QOR9G7miR"
    "3UCSKCtLNXA/9x9+wmVtC5KE1xMx6ENvt6cJAVTQLLigYjWlex+UaAEH18gG7iMHPRRhHyrqwjCJ3OBuz3w/BYb3DIHKFzUT6BF70gd7gR2lhO"
    "aErExP0Axd2Hq2CnXY/W0zhvpQqtROUb2JKPhK4DC0W0/jFC9dT0Uyv9EUYMcbDpDXfIOyOGzuXxOJl+kuNGxR9+7woaOi+vL6o9bUMO0UOpwM"
    "7ydRuJQzoiEn5WF+yQFWHrAh1SO9bAH5kG9ND5eCtOS/HzMpsk+JGWZvxQhvNlgpfzAIj4RiQAYV+x5qJ8DcyLwVMbZTIHjWglo8MJdL5LNg27"
    "ErY4C5To/PRTUDaTBPbjQnrJUVq00ImWI5b5wh2NOkoRO4zuxWFWkUqChEBFKzIBFeYU8a/WRhnkFIVSWZ1IRd6NaHmi9DSwipzuduIVPTfezE"
    "DhrLI6mcgXQtvQDpi70KJX0A2ItkDDTZzhaSYXaXkBBwGDo1VJnA9ipK0CFeyPxPRTis5A8xO0pyPXbpqfZnQ2anwO6PuQ6+NFMV80ccvmem1+"
    "MQ5z2qmF+vbcUytv+FAjS3y8s4hWZLUT2OiltTU2N+kunZ91yUZL+ucGtpH15DHsoZM4Ve5fI+Zo+htQQyfIHy2m3+SiCXVkMl027GgxTcuRvX"
    "Rnox25isEjHv10+imYetISKUQL8ci/Wpj1heaDGr4a9BFo5DyFS51c1XGyj15OYcvEQ+Fma0D+UVzCntMTZ+E/8dgiHtfHCCmvlcJbKx0wSNXH"
    "BFBI9NCuLKTTG1lSJKTrNqefYlVK3J2I5OpN3v0r6Z65sUjlFvqx4KAZnwGP/2DYoZ6MdFoannkdHUlX8tSDkU6BTYJKIsZw3fGwkbIUN7dC5o"
    "rG+EU0dkJ6gksvcGhTypzEI+nzlpMETIfpp4cCTXo5jQmWEiMtxTa3yHPUHCU09JGRgTYmB1aRwgLSiH7Q/zI0pbMMCpp+MlZhwwkZ/5zfMPkO"
    "IXlBHLaUmxR0DVktLLwRs4Isgw29I2lhXDiBo0fDyC4SXffkApYes2E7euaSfHQ0xsLccp3S3VKjy7eCXtP+PIAFHlNMzrKdCsrp4NWOp/akAJ"
    "hI/VB9iGYvJbGNZKIpWp3++wT2l9LVL/C6qOgIx7SpqmGmn6exLEVgLhPYBHF/kmeUJ3sMsEzgJJGz+/PyqVjHqTBdMQAvLqbvtucxyzalRvsk"
    "z6g0U/JiyzewDplkGRT5kXGalqzngerGOqMBluqDHG7FOVHzvRWDo48LE32RxwrddNbeXlA2cLBj0iyw+PBLmphoTimRB2IUYxmf3qDWc9Ad6P"
    "m8IXy/6xgwTme9IbZNv9iy/Zxo9gBT57Aa1nTtFff82EhO2GvWXW/gAR80CWlQSYHh4ctRWdjWQYy0ATxL7ER0+DJcvlvKPjlmztNhq+ZG0pPx"
    "VSj2qpyVo2E+yQAmaRV+k8UFFX0WRI1NKPePDbZSn2p6/liynwIvLqJt1MdrEUEvTAhSZrnESZ5iSlRckIPyEzVIVpXMkRCgmmI9PTFzxOZoqV"
    "DnZUWC1yaYdK/F+Fl7cjhS+R8UJENwCzIIYahjBKhlKVUp5y1oKI519FFYE+0+NvKhBm4IJUyIIkFGvuMFzOOsZvnALyDyguvyqu7EKHxhaPI1"
    "kCLc4dcsHeG6u92IUWQ9gT0EjSRgS4ClgGdlD4aOOqu2C5ouHTMV+DWip4gaRUm7mdBR6BjGeY79LJ6S+UbcXsHcQWcU1M52fKEDQOoMtwFbeI"
    "EoqbKFIpWSw5Db/u28HKk822SJTTG6hMfixHndc96pJlE+6EaT4kCjl6C3eVLyPWWFTwgotdbGk5JlXm7F3OEwpSr1MOroAz1O6kSUFynp8I9+"
    "MsC4eytXCo1j3cSjRkv51SA9sYjHYAaoHmLxY9wKNGVqAQebInBc2igVcLie0gFMnccabpXZrOVLrTXgpXRFrHWQpQEtpcpw7avbyVLndW1N8K"
    "BLR7aUfHZNI10AU5xSGaPPBONvly5XYFNvdGBNmfKa9Oelrpc6XNrUWYJNvcGCgRsK+XVueRflu7VNoq/kLet4UVOv2L1CbJwp2WJv3OyJpss9"
    "sUSnC6yt0xSZzsqckvrRDABal31iT4FrMz92qu4cDO3C0nv1y8Ud+hRWFzTRp3RNQE0eXx9NcGI1PoDqlUxG+g8NPlX74v76qUFQcTWOYkGVRw"
    "qgqtQmqadqaAQG92JNoSKR5HOFdqVfTQ3WYcOoGqv9G6unm6BUuiBi+s0sVCqqpjeKpZrwbMRSJUVCHk41ovAoCVWNHVtwTBywLTlWtplPr9Pg"
    "q+/25gfkVVGrzqOqjzgwsUo9xInlUK23jmTDPxPLNJodXYVVJ+4DiAw/ofQbVmEVlafUIawWyxoxeYJAVqHsoPHIYJcegcImsBVpGdwfKhMkZa"
    "6Iy1FPLMNVsPeBckWnbEHFty9YaiCe2McvjFI4DNiVfoJqHmFXSUy0KzyxMBvt6ow+9+2cvZkFdqVtzem18gCkq7PKHvHiGyYAyvtFC+wqf5xo"
    "V2dNvbopPzZH/dFGlsArllJlVnnZLliy6EjLGFWGJMILfC40RjmWlkQX9hWePYZ7OMD1JKCvcKUGTkEtR2rDMOtMHnDqN20m4unZdpN5oViW+6"
    "zEWZ2rDJs4xwPHYikLDIuVNHUGyHJ5UXxrPN7uoCwrengUpCxMSrAb5pTPDGChWKcjq6U0R8rL6liIv9CtDn9GaNb5+LUsWcdc+DhLaDXZl84L"
    "z8LUK+w5tVveY8PPUqa7LAdKn8JQMsg9bvMjdwkYqlaJ8p3HP6SodlX4OfX2FKGzMGhq75uHCdKqGqSkDPXNWAXsmyrzwbT4SU9NP+3DozBeA6"
    "OWsE6cj6Z1Vtf6s5GJnw2WeC1VlRawKgMNrYSvtAFbzxG9YFIhbPlHwm3C1nkr6NqNsEVpAxgPqglXmzMOvpW/fKS0rVrVXrPjybhtHo/BLO6J"
    "50D3xFT4jmvjqcBO2Azfmg291aKVZkJw+VaiKScOMbgWc5RquF5V7M1R9YgwLvynB+My31p0asYXy7X1aDVOqyyuFfUptZlBXM/1N6ogrqW4nB"
    "TqhzCG61ScRv2NPOlvTJL1Ml1XQdkGFtfZ6c6gE4brxay/IYYxmBCi5jFdgFxWKysE5RqiwxZ3x3JZDbyQTNbB3x0ov302PtdSnF+IwXDnttQs"
    "YmHM2vTe+mqUzwLqsnolWxLR6noM0zXKYPdMuxC7nqfbs7W1GMZDLKZreeSOrMF18aVnMF843Vmvp3XJ6/L1eDVN9Bk9lyn1bJK+Hiu6Ww2pC5"
    "50IdoYwVQLGJ5stJ7HiZLEALBrsSzqLvcSGYswSKN4Q4cpHHLXMzAQG+NkfdJK7nouFefy6b210nzLpJHZZd6nGMRE1GpFdpl3arnFHV1/qbg3"
    "t+K6TqF3uS6SBloXX9IA6yoaYF0WMcChdR0A1gULIcXXFWuw2eDsrk8Oh9r1U7TfLsD6HEXlWgjXZWbVJ3aZyauDdsE/T7xsf/YkjMIaTe/1hw"
    "Vc1ULrOjPeXItZWsAb2ErMIcZ2UpdSRd6NrZgu3bcTz8SvJ2naAdS1OJxQTKkQz5STDb2LteC64rL9Bj/Z8UxcROPJet1NfI3za/0vLeAu+Shr"
    "DBqgXR0uNmLEF4OBWKzHKE+TVmiXvAO/2GTf0cLtOgX7Epi8k2JgVmgNs+t5cMiyE88tNfK6LPX9I1FdC0FqlxpyeNu1EayKtJXZpdU17UzyGX"
    "HawO2y7jC9qj6pnt0VfGQHfteijG8UWCLj3xlkeFk7RsQ7cw3Dy9on7AvDDC/+MM8abI/Qk2g0McjJEMFLmgRkWdCmOQ/BK7yVLwh7G+nM8Qpv"
    "9G5jTbtvCOjly6f7RLvlmZBeSNoGaV5OYgEihpnpJAbDTAQa9K4/SqwXdwWdcuiX3A5PCvxGbZIbujcIhwDVSfZknsSrmoRyyEyvM/K5aLLAwB"
    "ST6Q5bLQI/Izb9YDXO0VTEP9R3rRHr9VMt6qtm3J9UoteL4NdS35Ox7O6JF+PJhdfjfNgTK8nmppQ30KDKnCeceZwuiBK/YJWyKGopFBewbGSD"
    "fkfquRFZR1iVvJR4QFSAR7+BFwrbmnpCsF5L8Bb/RPTwE8qATIpJ2IjsCWsJvwbjPOFLipOiSLA0EZU5eERiI8HPPxT4zewBjdMrILYgcSi2eC"
    "U2qa3SgzC8QtM+M8ALbhggjsDTenMjvPBfTjiGdUeE1zPTeyNY7QrcpSeEbBdte3VDeKm2tMS6jczJ8EJpUetoPQbhuAALUJkApJRSb75D5C5Q"
    "cmiaK0UVgHZtZal4biOPx01GbgDc9XIKHcINEOW06HxzEN9V01YPX07GJ+ZkeNW2fAZ28BwU/Qh+OxjOq2oD0VQpFx0mj1TbpBPPy8w439TC83"
    "IVbVeWl1yFsWeZBGlez07v9DcKewNrZnm9nK7L5ZDL5TAPzUsvT1rgNWv0gDSvmdTxgTBeszyphd+l7h9ShVicVvldz9u/hAhefMHk2BFeoGQE"
    "OXD08tN7YF8ZbheZVNN7sM+RQbierHKsUn9npxDn+EM7k+7sLnWHmO7gp2HTKrSL+lPL7Aqzul5GujOqYVvZebCuIZ+F3JnY17jWgK+3G1Bd5t"
    "JiM0pVZVwtoktGdk68YgWPmtFcJrY8wtMSrWAuCmjH0XjsxaRrCF3gAoFTjd3va9DCIeO5VuJkJK0l3MxSYcWk6OM3aGKuxusJnuejy8D63Ipz"
    "PLanVlEDpOucik4VRTS50AzognFZz6d3plcbwVxxWQnpd+dynckLiiKs8bB2hXJh107ou2zRbMBxqWf5FlsDj0s+x49xdGVxudGzLjgufqd41X"
    "PEa0BcKwisAxkeEjSjEcO1SDukcLJeM0G4no1LLHWK89VRnKyy5+I0NhOCaxFToDp5A5ZRjrCVSTwLgOufy5xCp2DEo3WSpC3sLfW4jUgnrGu4"
    "W7pjUUp+XQN36zm0laN8NU6MAnTpW4uhhJKL4FpcxQuSGFZa2ojhqk9SdWFxBe/uYSDNFqAgk+tMPooHKqXTicmlHjbMUqxiZOvAebIA18uy9W"
    "w4F6o1Gcasjl4zoQv2iiHsFUWk5tCSq/nYXKiGhdab4vUyJ+TtWFpCoTjKXGAuNK78x7j+TPBRVTjXWf2NseaqdbRjIp1KqN5Vac4546OTj0bA"
    "XEkKHAUNh0zrAF3noiEML95DL413TUKMrp9Wrwhzun5G4YdKJxohXcvgYtA2W6DvlQcZXTrmZo5kOZSu1VU82GwvsNk4Xc7q8zldnEB6vUzhnV"
    "ogXc6lwiyy9fh1wgM0MrrORwMBNrt+jePEc4FgiSV4tiB8IjxhGbTtAJUX58xiqUua10sHQJfzoCqbSz62K5zrnzEhFJVj8fp0R4cuOpG52L1w"
    "dCd4VZjPcbTmvGyu6Xtra6mJUeLXCzBZXY/loiIak8hzoVzD6b10QKGcNjLXPyWjEWsIMGGT40FzxeNsAG4XbnQFOWzkjcF6RFfsmXg0wIDgMn"
    "iSo0MBcZ1Bl+LcKJpMkJTDps05PHI9nGgM1wnX8lneyDb/l2FvLUWFWN4GS3ssRtOdcg0pHaORlXd4WrBTia49CSBOB+bxaZ9ZENM7nmzKsQJD"
    "dxKT9xOzOpTXqN8pOK/3T/jR9oueMBLXYz2IR8rlgr28pIPfSXqhZIUX5xvTO6AA0VzhzCu5wDkspIllMGG6Bi/R5XtPCogrLdEqOaW5WydWDI"
    "6L5iMOqBSc1DMnTkvS1ol/inMsMpze2cRIbQFqhnglaxfKVUxUPQbsrcVRIdZHmN0BtWtFnsCugtl8PUGMhgCBxuDHWRnmook+H6+zKLKJdRTA"
    "rVfwseJZfOoozgV6yjE+HOl1O+sYWLfXxGMF2KK9A2yC0eR1rIrEWPg6jhzKx6l4GIEBsYE/JBt4KEluRFgcn8NLOc4VJWAc1+kYIFuVoilt4E"
    "hTTvpYRbaG4U/KcLO3XBZF2Lw7esbWs6CO8PvprIxIEcX4yVlQPnpjJxULEr3B1xbCjdUcN1PrcNRqI0TrDA4DNf30UeKzTKiRqhvAIl+LkaA1"
    "zED2UxBlVC8cN6a+d8JoGVco9t/isURphQdBjGGhm6SVjo+eZAshZ5eX29TDdYQArXAopieCARVnudct7KMgZ6kiAK9NNMFWsiH0Gn2GmLyjYj"
    "Khv2QboC3RdXhdny2qw2WZyhmMUbInN57eoU2lkZoVCnsEyVk4t+PpPYqoXSjjvHAjHE+H4Fl8XXd2Fg7BKqgx+lgnGp4zsbJOxWjigEQqR3aN"
    "nfcDsbKWjNVKM+SGFjNcFkTMwgwhP3gmbJb0FXHef4plBzkqk/V4kscTtJKRw1liSIeXViHQnCknHThay0jPyqmUoRmhRWNFia/VyQERWv9csm"
    "WFOzx1u6f/Tb9AsYlJvtx5kTaYlkmRy/BhFaelVpf1wjZOS8tSPU7LrV+zAvKHQ9Syq1Ooim5VhvNBDZEUsXpS0h+naGej6k3bkVqB5MAjZGr5"
    "FRk90LYY1CEJ+LFYTQpo/gViaoGEDyJTZNKtrNFBa8mkmc7rB+FaRpME4VpWmWrkHDipJ2xZZbLeLe2YLetxiX8wpRtjy3p6pYVGwJYyWFb9QL"
    "IP1tJB90ayFmks9KCcMtnDJWstkTsB/WHhqBZf0QRcyNalMUylkNJScfe240VsoS2ru0gFVROVnCoLLvD0enqhVHtpT/wzu4acdqe9FnaIWRlb"
    "3LRVeR3a7OeibIXOr5AV/BooLBEo4HYQW8u6IqCpsKKRskUJ8+oxAh+zRRYgXJZGbvFJ+PhJd9hW8P1puFs5Wxxxh0nYjPN8cqSYLbd+SD2yR3"
    "9D60oH9ahs1gZR1FZHHTZbq7nsvkMlcxNiC8wR3ht8DdUFtfUMnabNkzWEMCRpXOgUZso2SNGC25IuBqx2JyvzaBBbsjOyJws0qo7Bw4HcCWUf"
    "BZ4UT7DcfCyslOPBAFucCppUnxx+2EFRW/pxYF7omVgjL/afZe0pxajnpWz9DBWdbBjdYdUolk4VzVAtFEd17xPH0+Jx1cm8aCyejdLBNtpxOA"
    "wkPtaYF/FoFWsXWbp6YnEsEDRYogdAzppazLR3y1VPy/3wWFlWyz+QlCxdDTobLUvasSRInhjPQMxyjlh5NQqzc7OWHPtZ1oyAvhpL1R+0oH16"
    "1j/hUnis0Fm2kUxBgYSe60U2ekLKozGSYkpP0V6MQpmmAoPTyOQudRI/Uk5DF2bWIgf3RMm2c/qYY7P0qSOUUnVSxTtmIQfG3RSePsCmMC8ny3"
    "GKSXa1N+WYKVUL5YhRWUrNYVxGDhMduVLlc9WxilZn82W7Q7OswOFRQLO8yhaEZQ0nSoc0V7gcKTdrCce+Q/n7glv+jg5OahW/zwjMej4bjzEZ"
    "bV0wLyULbY3AHuQcRHgcIFlkg6NOJO8tV/JugFj4x4islh9yvLqrjDvH7Lz4GuanDpOXVWtfkh7UTSRj2/KaFZWlH4LqiFyXE6eS0QAjdZgwJw"
    "05HzJrWRKyTtiGJKfgXzOmZi0o62f+NTYi6xSuCY4o+5is0Flrm5SldM8MqKylEkN8xtze4PNQsecgPwpKlqXV1WgFXCHsPMwoePRbWc7xWErU"
    "lGJcFngKCXZYOom0WtkGayFZy5t5pD8Q3JGSFVJFs6CxwP31tfgGpmXXYzwhOKllZD0Tj3C1T3Tp3KzFhwjIQkq6B8h6Dmy3JKsSslaiPI6KKh"
    "/rDPLTs/kIWa9mVUDWmWIzmt7MRk2ErBezSbKW9KM+lggUrXSs01G+DmOVdQFkLU6/TkFuxEa0jR+A8x/ThY5lNzHOtpJxEsP2WHSGYzn3Jwiz"
    "z4p52FgvchMTmjgLaFuIaCPLo1nIWKpLyMeE5RgVVIcKKyeNuP0uaKxlPPaW0XeBSzy0iix5HBpnaA0eCy/P43VY5877e3AsvqooR5NokBUhNN"
    "biVlJkjWCspXhz+kWRgAkTvwH/q64OMLHoEyHuZZVPgPQ3ogvRIAuxsBY3c9hp1W9NqQP6CFtSJNMv0k4srCWYFKrbH8Qj5Gjy+7TysJzbiFWc"
    "dQJiWfchdc8sFN3fVijWc5LxGTdQseQ1YSzWmWKihjKAxfopzkMYi5XNzMVaQjQtvZyI9EpI15L1EnzNqA6MZe7qyMY6r6QdPxgIRh0YoFkRYm"
    "QtuRPsfcImq8NjvRC/BuvefA49SKA6X8aDSM5rAf66Gv5aStbpbMyCikRLBCjHeaLmpZ2T5d5NukRrGTW0bdCsc3k8TjLZ5xz734GatQwWb0af"
    "ZIhGXXhZZbyViQJv6gjL4gdMzPdBfFLWsmms5s9tjKyIpASUOz0lLtpBWfIOu1sNqCz6uAnrhai2T8ZM5ctB+2Qgm/qGFkwWLVScO6XrG0lZzy"
    "3Rt8lL/PpXIy3L6PQfCXdVBEFZoLbRSMjtGW6gZOnWYS+VOr1oQGRxByrXdoFjmfeI7M2jmYxl3YRe3/TDSdLPGrhYy2pXpi+Wu8qlwsZyLrb2"
    "jDAcayku+BNFUU5A3lETG8s0ncttNJqHjlXZzxdEYu8knclY7nbvtVLdhL2Rc9eSvbu6T3FanQmHdSbdmn4W8SdvIv4oKrGBQy1aNxwlC8vuS4"
    "T6eKB3wZOiwM8p5/EAtEM+/dASTr7haHhYy80PRepyoTjKUS4/gS1JzDEqy0YWljJjUIVpSX+igViwCDOOTYNphhtqPNAR6nPlqIgESFGCqlKv"
    "VkRZYBGcACtSsdtJEDKxjR/tA5mDNj1xEBRHjl7LniTW1Vn/DeCVVpHgPaFvDUrjECMOH9omYk+AM0YDgR9khj+wC3YSlDpYPP2YBPPn5fQz2N"
    "rQU8Vmo8E4SXFHZLOavqouW4wPTL2qTu0L08/SZJx1Z15J5Thuu49NT/uqAPDKsrD5bzMwr57DD64Oyj7Gb53pkRdvTT8cJcom7Ia+spvUEs3t"
    "ZAeiX4H8mGWzFfGa8GeallNRyh3feBAeA2slFmsR+L31DCz8DmhZa7QG4Fdss9J3BqGPqB7n4l5Vm+mJJR1/mBN5FWr0RVg7RZQn2cFQVwGTBl"
    "drgguVJkM7451gV6Y52UgL7crXp115V8bOcRZhkHel9inY+t5QVzYTr9QdoM+k5M9DvKpdnPYtcoUeEHw1r24+EANrzoe24LDwQ4lRbrVc5WHx"
    "JbU0LPpZLftjpGGtlNI7k++Mn9EBxw4XUmYSgydVfBOGBO2veHozor1Qm+gdMFino/EqjpLVRpWEddpyFasorFElaOUgsc6MN3PQL7U4rD4euh"
    "1Eg7ioo2Etuqq9FYl1DjlYZBkFbqxHYz0LV2Z5Qt63GFOYp+jAxzoLt5Hv7YSZGwhZ8jK+RcR26D+MyDo9/WKQrFNsJgEtN7Hf5pBRWVixhAKE"
    "W16cjqJ+zNqc41FoiI7xa0i4565HaZS3wrFWooIGp69CVM18rGiMeQuKpNoDE8ZkYTSp8Ia9MybrXJ6MY9qVKGjRFZMlYxyF38U2UhY/zgkPN2"
    "KyVLQj9JgunCwrcNYFkqX2KZpsa0AaSFnPpeuwrmGuErQdGklZL06/hpcnAZ6YDNhMrCzOnNFneyLMdoiNbHsOSNZKhoUro6jQGZ3YtNSNkXU+"
    "Tii7J+I2OhbMQeS/cw0e65U4ty8Lg7HOpLAt5Dpl4iCxTqtwbxbmYanf80YY1kowdNyBg+Xf2BNSPBoAWM/G/Y2sO/0KnL8iFpvlwGTQ6GtFJn"
    "XmEa9OmzxbF8qVEYgt2nq1WMyHuMI9XIflMWYDO+sA/oO9FW3dzM+2OhvVPqDir3jxxBeTbjSrFf7+18iO8Nc25R6qUelvS0ZsifBOZ9oBTp1Z"
    "aeZYwcWkr9SNJlloc6yW/N/DFCv7+VZetwli9R/fnUHbrIChB2s0C0KsTquAWAhhdRorjkb2gpyNYGWWj4+v+o8PfxqjF0RGVQu/yr1WYG7Dgn"
    "wGqVXPJHnkJYmOE1z1cirW0bfso2MJD8DpKnribIYfxMQcFk4JeP7jKLWWQgdQld1wlVO1oc3BDpSqM2ChJ7nYjPE7all3RpWt4ziVAovPTtTM"
    "S6daXM3Jq4qMtY5rZxA3AKrAcAdLLw8DqsrUFLjUsqlWYqyVzwrWeODHxyk6MdHxUKqiCRvZgxi6oHwACiKi0zRIUjRJQOcfDqTqZfDMN0fRJE"
    "KgjLXtk5mvKFX0pUhy5bFvFBWZwLgMojCrKjMZiCeFVXVmJArEBMMQrJGMpDQWPChkjsq0hskgPI3bS7IVqW9Bj/hT0JEU2c3ph+tJao/otjYA"
    "1F9oJMkhkXsi1ho9YYCqx2/kjpRK9Rx5srDdjsG1BZVdrpLTya+xLXBvtw0cKmwoHVfoCWFRleAAT+I+0acw0biqqVQ8+P0sBe1UwnZRuioEzB"
    "HU0VGeI6iMUhd4KIPmM43Xs37CjjIMUpyTQzKK+5McRivpZ48Bngrs7wzjBRj9kZyqBZGWMdYn6BeIVqO8H4lxCcYMSuP0M6TNbFMhgxHFw2VT"
    "vcAPk+PG7mRKT4eFYC0DzEeSc/tY4anOovPKmwatbDAw0EoYl5jyGpDRAyKV9cGjLMrC2m7U0sfrPGfnGLBUZylBrIdWOSyxNNJMuDdOKX83sQ"
    "oltZt3bDwqtCZJFUFXx2jlRyOyJmB46T+1Ph1H2xly1uxYyHGTqA6iShv5U9wwFkNER8mfGlsRUe704oIMwAowTScJrsRO0KlKhx9L1FTgfUnZ"
    "67BGltJeICNxKrNzkmZWjsVP5MgcIWsqEBDpiY5hjaPlS52PB15zYDwxR4rLaTfBN12NBFafk66EV4hGIPZj0D0Ta4nWEKYsN8wvSKljS1UDEU"
    "GyFIeBsdlV6qnXuBsz3uSLuzOltlXCiMxCjFDiQnf9x054qZeLEkeJsm4pp4YG2cHgUmelCtdpPBUqFPwYBEvFM/GkXuqXeY6iVyJ5L8/yBdDD"
    "k+mn8LIjijWnmCDowI86gzeTKVXE+VYyyJopUhn69eNkopO5c0OklsDYLzDDWGDP6YADBk71O6itZhB3g0dRMK6Sa7bZUepVsWqlQo4ioWlBR1"
    "GgulLYdTjcKKeuo4hN8hPrE9BqycQ2OkcxHVaIR8puaeJFndN3P2pWVKWgAenZm2jxDJAVFUHjYyRFZWhWoCxSBker2PpaPwcSRXkjlZcLI6LM"
    "NIcZUbImKXcOYdTzoUwBhXdHOx5KlYZWDmp0Y0NZJarVox5NbCgdl5VWRg0YSsewG8lQL9C5XS4iUpHTw+VCwea2Sb1BaYA9AxUylWFapUkgM4"
    "UdDsefYz5hpCFyx8WDWlF9Ak0UjfpRekFWAFndszsnlmS1u5A7HvkzOKyzYqBYAdp7MfpCYvrpG7qgeB4GlDlfYSXDC/JUIjrn4ZcsOwwoTIHX"
    "M6Ds5HVNztkqlLfjHz4BagW8vXV1mqEeALViTi104T/VvLtVht5AgOLCEfRD6ZzaIDpSCJRfNmMe2xOncc30J+Qbwy5DgdUKAMouBzps/FO4zB"
    "xjOukEsy/Nlb1N7CdTPY0BjLw79+l0Pv10gOpzYPmLzmGeOuDTmRF+fxFtSywW0Qr0kfCe/L6AJvSLz2kXpaAo1eqosBvvAQdjPanEivu80HMO"
    "inlST1KvydXHVowXZj+bl/F0GuYcVAsYd6p5NNDBwVwdxbRkuBiocJ5Th316aZJHnmQ8OdQnkynbxCHGnWj6xVYy4tlEN92aA5YrMlvRnKPg4W"
    "aJVRjwRwz8ukt6W29senUfnP20ZLfPjf+gz6WPiICSaYPZ6E9smMoaeke0Z4A/OYZhspoMsgOwn85UDGJV6cAqv4b2hGofjOrosQI+nVHHhE1V"
    "qzlYLhgnDr0gSVQWkZ3hQQ1Xxuvgh2aDHF1EPlyIUT3LAugCfFouV5NcmNOsjy/ryTlQo45bnCn6ebIa61W1IMclPpQtYV7Sk+PGsrcqz+E1mS"
    "FHTHkiYXJGRGcC/aFZqHqfccX17M504mDdUeCcvJIPJ5/A/SfdO3EOxh0pyKm+cBvnW5VaLNQXbs+IcJr+KY3J8rOvgFYxETAvy0nQ5lG7cz02"
    "LCdpUHMVS79iv+hOlCKDQf4hxYh9qTa5phFMTXUpHCK0KWwoojLTt4PwTnJ1BN+2n2ZlN6lnbUYYR+QiVDo4l7G6m4/bdEbXg6MFyBKOICepPP"
    "0ZqAU4nQ5faWOclvGkCwiez3Baqh4OthFO5+PBDPQmWb/HRh5vrjrV9yjRTVVV3bx59QRtjpTnKGQiyd3IallNzw2SbBzNhGpqVDmzMJsWyYpD"
    "fIRbrxriNJ2OtsHcsz+C2rn0DglNeVkhNO3/6/43+7v7t/a/3d998E6V1LT/Pvz6Jfzft/t76nc7JrP/p/37+/fod7hqPnLT/tUHb+7ff/CL/b"
    "39bx78tkpx2v/Lg7ceXHxwcf9ruOJuE8tp/yN4k9vQE+zTN/BvptdNTCd6yS8evPngrf2v4CG7XdhOoUft3xX738EfoAkB/337waXOnKf9P8Od"
    "t2Ecdh/8qrmhFuDT/kcPLkMjFx9coh59Da3c6tCrVgDU/ofwjne5bdmMwLfHJ8G4fbf/7YO3H/xSwABqeZFz1RELtf8vD94W0OyvH/yB2hf7tx"
    "68TR3/hhr7Zn8P/w7/cx8e8C387xf7953nKflsJkft/9/c9/v7d6BVuPXB7x/8Gm7mvj94B6YVxipIkVK34jO/g1su4pDU0qTk1TCnt/e/giEC"
    "2YZJ2YX/gykJwaWCInW7kTa1fxUuVmMkb3AHDv94v5ZBhYNOL/xl5a4QkGr/z9D7r+GK+07LHpkKZBnf4Sa9ub6mIYEBI7UrSPZxld8Dobok79"
    "3b3+uErNr/I441TAtJyXf+oCgd0ECvclu4pYZFKoM2hpVzN8x1rRZqRVntfwi330OVCr2op1mZy8JAK/idZA01Zx3WCjqN0rhbJVvt/zv0+mtc"
    "2jPjrfb/+/6XOHmoJezFrNdpHeHK3NiRcLW/A+LxLTYJQgNLChevwFWJKwxa0mPuiUpgyfjoK7Ms6vBX1ApIyYMretk1o7Boo/wGXw+0FswdKp"
    "7LSrpreVj7f4E7fsEbAyoQ3qYFqfV79K4XzXu2A7Lkbq3vo2lxdfbtbpgs2rP39r/irvB77VbeqxGaJYXsLdS+uOHdpOVD09mBoQU6gyag251+"
    "8gdU1M0uz+WL/+Bf0fxrC2lLPpvm8TsaxZvwGtryaSBuzXqnI9C4WdGOyboN9ZO1NzSQuOx7fc16vxOWSyka3gu/4DWqbZ29NkgXjO3XaL2AdH"
    "1r9FUNqyu4I/5IVFd0EN3l3L0HnfxtQD4aWF7e1gc2Eeq+2v0oCPgKt6F3pAdvdwd+hc2D+4HtuZkBBrr5Ftkt92gi92CF3yZ7/H7w9ZQSCfLB"
    "0NgmK0vao7vtDVizW735ljOxYXAY2y1g4L+NvYc+g9Z5k/aMb41pEIKIuc+771k/u/MAxTqabAsCFomzxXcmjTUYddVWA7ZUrbh6OqViJHndwO"
    "lRj3vw1hxIMhiq2ySlrK5gPeLUyYnDbfR3aODUPaO2iaNEllm9Y/HcVVbNSWvo2dW4TC7EN6RnLqJO361ZZXtHAzMj4Vad0JL4Hb0CbO3wv3eh"
    "839Aj6e2Z7R4uQFex1/C77dozO/IHYbsjO/0NBh5qcOgWSYw2T1fgQr+hhzYPTm8X8tN40nFooHpc5/MOdCgnM0BWx93WRxcndZBtwhG8Z4U/P"
    "/4G6mx72hMbqndSfmsYEj9xzewvC/TPIFdwG4Ieri36Uqyii+Dwnvrwe+tJbMgeBKrCw3+9AdfiMkDhz7dfpI4a7ZLAgNOJjsP/m6Nj0JjT1LO"
    "Zg/9et8a/G9gzO/iKJ3E7fRbXgXvyFm5yIY1DvxFnCJrhXzLoRkS47u8fvCR98iTMWYROzCw3A7MZgvK1Qf8OJx++YhOkDZzn3JG2Px2d+D6Do"
    "WeG8C3WdM1M75t/19cEcbpfpMk+2sMiHF/jTRzE7PA3Noe4C6uA+HdqraHLX23zaZRlR8yq+Xada09ZVp5+DeMVYkHvyQnGsMYOkgYAMHhMsLr"
    "rqjVYRnItlXRxIbD56nooZT3y7ylX6SOfkk/3JoLGNexbVgHf7TDl/v352TJdX/ev9N/34Tnydk7GGmuyRj2BIbNVWVuy10UVT5sG50wdA3CyG"
    "23YOlatq6ulLqqCmpxQYL8OmhlF8NbTjvoVXvGcTPTjuadR9G/ex643Yyqy2rogKi7ObbHA1HuZn9eC+COolrfaeNwl6Vr1wknOri70A218Lv9"
    "D8nPtS43TvMxsvBg1KwgCC8eTFvAcIH9QQY5JRqs6gpapl/K0dUJk+/gxjfJ/HzHTgd1ouTBWNyTNv0ltmxUW7+t0vLcHoepeTKM+A1lY5yF6+"
    "PzZOjyOyfVE+Do4VPJyScnjNT7b+uAeiiJob1TJ5Lq2XrgV+6SrvlGylqNDbfbAtvb/zc7Xs2KzA4r3+1A3oNZ4WwUuEgY2ajk/1pIfJWUIZgO"
    "91Cvosb52uR3ZeSpDs9HM/Slikx+gSaBeg01XYdM6aNQCgk4K00yt2nRuyFzsLVROV/EYCm90F0hzSPaqaXC/YqEeRfNGZjCtx3F0IT241SL2h"
    "qdyLyKbdZg/vb/Qt7tPexscKSDvD8d+b5dney9Gel/Mjxyq2UXbecBVqNaJk1hv1IbH1B1qMazaCAFmqgX5pFrntwFGViTG+iCD7STd41RtBqW"
    "IFik35JRwTJLVuUvzfvXYAVlaklGZSj+cj+UiJ8JNAgG20WZ0bzPbqzToFA5AczF6xKLWRCEnFbwEvhCBg2rbXeDEoIqvEnFJBetLbEFT0jVH9"
    "8EB6yGUkjboExSa1O2UiUTQhfu/4s0v2GbuU064naIYkiyXM2zVGiGznV7jhkTwhraxTwNdQIdOIetLUnvyhLeIPtw/1/JSEGz6n53BCJ7q5Rr"
    "NOJ5yx+KYF7TRSNyzUmlzqQLJtFbDrZnhX+9Q3HpqhjPB1Gs5m3Jp3d9u1u2Of0HWcIyF1Kx0+Pof0K5Uz/38pFyN+Gq33agLYIjBIYDxivt9L"
    "DO2FSbqX+QdY51/2PbT7Uk2RVTD2lgJ45AojoxGck0/FoWGZnbQ1hGJy91vwHM6PWDK494729HNJKUc1EKR4EevB3ENLI5peP3X9oaxWU2Unfu"
    "2QNqcxthA/1TiNyo/67ZjZXl7yMcqUtfkSenA1/791pYjjU3CbPa97Daj6t1GhGP+3/CokDKeJBCMbUO948f+Eh54W85g/8meX8qZ8NZEtQA8F"
    "yWiv1d0MCyRgPf2so3PXjnwe9V8NBfxB3wkB26UaVGPrjcFRlJW9pN9qDYxbxNb+Fk7tv4kcEN4iuryHNPxQgqHuq8ZEm1QtFwY3/iu6prK6hk"
    "ph41iRkfmj+z7hzeJJmmv6GgmVsf2ACfRAXHRhHbpHd4TEyg5NaxYCixQo68ym+dKPV9U+HAmyn9B8juX+BynWXA4kxOJsKGKqMWh0KrBFXxDY"
    "3DL8gFv+dXQ3EdrtnYb3H2i0yM3wupujgGckuQw/EFuXR7ZMHfCtEspdP6pcyR6nLjJwRsCbYvl9jdNgnam6TFd3nLU5aUjL3AMNVnj5+mJSjD"
    "NXu0NnnxuLs94xzVZqpXmBIkmo1fgcHlT92eY9uplB3WCP7SyZTyFdKZ1ore8uKfMITm/5/n6EhhnXJHdWJbpLrktnJbFe5zCE+O9i22Z93hoq"
    "w7tUbTgDuSX9aJmUSTagvG4p4U+CdZHt/JooevOAFGFj6Y3t/S1N+nusDfC1XrQcn3u5ha/5JC1RTe/MqOFHznqm60cblahBJMdA162ZR+v0xR"
    "zQe/o23za5mA/1aFWXhcKQzHqdPHgBoKPhgsO0Gyxr5XpfxXx8Jh3enX1+t8/57gQNA9GfvHIw7WctzFTXVPl2TSeMDfjgI0uv+B6oIpMPqSNM"
    "6v6MwHbalfmtCXmdt3cFVgjfe9Jp386GGklFHUW79UV6jZ0FG7h2rvHutORz2gHS5IcXxLnsoum0islH3rwkrxVMIte14gLRyQOAa6abDA3Dge"
    "pmrBD1ZwsnwXdYNTMFN5U9mmUQTHxkLd/wN7f7JbnG/xqklRq38pJxaXIh36uRKYnT375z2O9YZDv8dNUX0Ue5yzsTWiWAO9u3+UTNZQOs2pHk"
    "ZGK0zlbdrfSGnZNQnuCRGc1G4AVw5V2Jm0i1Zo8vHEuXYYKprsLyl2xXkKSr3pWrJ7wRTU/r2TtOACw+wNMl4jh/gnRwiEnTn0C+7sPAHco4XH"
    "4oFO3Ge8Nqk09WvskpAp1UvmoM2erMzYo+CfPALKbvkdk2e9RPXDciPTG3UNYzYYqrlvRzsbebPVCGuQNwsvy9leinRV3JQQdRYmyrqlO3wW3u"
    "UOjpFxmm5bh966UGcpQkCGsgrTqDqDb2UNKRZmY7MHQ9G2JnGEOXZLnhzG4mWGkU34mTi1fMybK8tByOU84O53E6MgC3Lx00U3tZcpK4LYOOgA"
    "sd3/s2mSS1/flPHs3SaaLYshWyCY1ZNbywHBtiB2mJe9whucMcXVSSqO+8NKF5w/99/9O/J5QJy6cW/tijRasO5+XMXgVgfrksp+GR6uVVGjjw"
    "XXcnG9RIVb93+IjFyvHpEjxnbphjE199Sh3Ds8xWpyd9upuRRvrWn4UXN0WysypVB9STFfXVYIF4of8zb5E8FFS5jhWHBrHZx9uOv5FAfAK8sx"
    "WF3sNXB43YKtBh6vfazJOomF9W8taN6aY3DBs+wdcL12R6oFtYET+01tBbtW32ojzzecwAtYoiHQr5sgbUT91lWLHzLvV/VIkEr8kmNGF2Wt26"
    "6sFPHKzxcqPoi517YVjpcE3LFEXMW67I5yHMuyomFZe8aMt1ZRgKopvc7sYDeNjo++SFr8ClsEvr01F0i447F26Rvukv66Hz6B7JAVbNywXZZX"
    "hx2uVj42Aog7F7n5SGJZ0uDXcwVPpv8bqdgvtFvbgU3ccTgXQkUUTdjiQM1x5SieJjocEcxYDd1up67Q4rgF2+IduyJU7md20g0M/wr2uL4s/L"
    "AhyPZpCKLCNB9rbT6F18RE3v+ToHdij/l2dyYynw3lw5/2YR+rKkf+oXKSupaWzKl9zuebMw5evdKjgSe3dG3BM2RtB1LbmV+oWhaOZHxdfx72"
    "9wdjLRsbW9mjle7N0JeD8phDvXFDu+oguJUIZOdGSiWWJMwLbN7/Hw9+T5HUu9WAcnDVm9zCHzBmQbUFujZcg59qiM77f6Qg6BeB5z1xgOeOBS"
    "s0dxSAoD2GjGU3MetNtjYQ4A8XOXG3u3+PTzPrzBXmnEk/v8m5Xjc5KPtj6bs9TxvuGaf4IMxo+yjSnn0+/weSblE5VXSLCsLkMerZYNLgTEri"
    "mD5q7x6Kn4EpTdU0HB3Y0wl96thtaz+eHS9tw2wqMUp1xpBD/Rd5e6gBTstgz5dkLN2xKwkfD/a068Pddkh2+lW5Jy2xw3AdxFdStd0TTDRDeW"
    "WpNtQM5Z3ZJJ8utGrNtLhLx7pVVx9zcnVH5oF7CtLhFNxq26P3jmSbnpd/3cKOgXf9syp0tIxVRWu0ti2duT1aNHZ1Q/A0+x6b3TRMGDdUMUpr"
    "xA8WRuoO07aSF0dB1LYqZ+28dFMRLWvFgON9pKDtIzwVOiOCm4eMkuK0fE0tF4v116oUBVWg3cycfO79f+OwrrVPt1oOjw2zO+D/MUzvG2nN0p"
    "z4h6N131Ra5kttjcL/QQ/d3Xs2xJDch2TxhdwJVZHxXsVWOUQieAd3xt4odJvkc75FXsVeZbDm4oUHevLgd6QSd9EksGPsNGLOVjIfTFxGqYie"
    "DA++pEI3jpOi6ALqAOuuDhQ2yUsteLzWZ6oCyKurmiDNF82BXn300bFIw1xypbVngJNzIQRp2HsBaANm1azqm9uPklfesn8+PbNxghaCPIT5rb"
    "6EflZmlGe6SJOyjXa+fwN3Nm+623jn8+v3WWDoFSTZ/ZqDZiE6ujwNSXUEHQjpjSdNEJc+ySu49MU0EkW0vRZVSenPTO/k8dYozquQ9JVo+P3N"
    "8Xxw9FOS9u4Q0Vem9/Lh9FrcxEI/lYwGSZ6MVY+aAOivTu8NR3GabMtPvrawz5+N0+m9C/iVY3qC2M6GnUHn8t7kH1dHsXdnC9lc3jm9tx3XPL"
    "EVYv6PP5ciSgeRWKfJsprphCiXPZA3T6JxNB7B/wy+v5l+f/NCF/j4qRjGeRu/RxyN4k3vNQxo/Plo+/ubE290XLr4cpaW02v6Eo9HrSa/ER5+"
    "Dr9XsR1Nvr+ZjyOxGv3japR/f3P0/c1aXDjdAXI3HMeV6ytfTx0M4gF2I4QIfymNtkcwE+rehgzp97tg8tjC2cYCf1W9UbQN3UvhP0bYz1YC+P"
    "RyPARh7nRXeLSD97YSv8EXFv0kLZJ0QB+qnlhf6XJM3hXnJ4cTvVTm5biO870S5clGFfL9QjxJ0pn53ouDPC7EBq+EaDvKYRppCdRxvemGjkjv"
    "F6JRIoYk/CP1qu7kOjLrY7st8azjdtNnw0DbFfFooq4KAq7/8ecoLaCxKB+qd6uldJ/Hz4Hi5UP8SOg2rMyuQG7eNPz72uDbTt/E9M5gem80vd"
    "cBuf1CvNUvJ7B0h8l23AGy/Sosu+arq19V3QSVWHcPrxbrt7q/tyC05VOG0YUonV5r5WZ3utyIkbwcBSkZqe23AZAtr2epxLWfdqJiP4/Xg/Yc"
    "46fNk42kEYP9bFxEm+K5pUb2tdZ8PxKozMwqCLKuebxpNYziVrI1aWyQNrX29PoMMqzV1TSGxgTpwqz2H9QBT/3SJBtHk2To3RPET+sxwh14Na"
    "nhTMu9wLomDJZejrdwDKPptXHUxJFeoe0+13viPODoVwM79YK9X3QGRMu3q2unuqW64+ptmzTFIQC01eRM2OcVWEwZyFc0FKsldwzkAawu2CBz"
    "tWXZkOdn3J+Ohuw8Mb2KcEuLT4pMyZ38+wYs0lU2BiOBll4a9+Ph0cCbV+SHsESmTanhJMKPKaawCfo9o84keSN2eXF6jWThH1fVmD/RjOVXox"
    "FORD9SnY2+vwpzA8Y/vlFPoJRZspWP46FIpteSVKzQqlcC91QsBtmwTMt0QUT5gJpIbcHEVYRND0CfStHwhPUJ4SSfBpMO343eIQnZeD3xjz8n"
    "4wHYBEku/nE13lYvOo63k/Qk7CV3UrAq+4m8Cwy5FCZgtcwj6XRN79GaOAjXODydLyRpMrZt4DaasbxB2Pqr9plO6wFmMb0Kj9tMvOJnYnh8Pu"
    "IBVS/Gw7+eaIXWDU3stEXCabcxJ4SYNy7UMXJxyCkGB3A9GcR5CCZ8Zlgk31+FEbtQyxBm+xCuGMRpN2Lwq/EkzovkQr052k4G9troiefLEYg2"
    "mmyrySjJ5wQAV5p9Js5B4SYHo/s6JohIyAmGZWZ0C5gRndC9PIXWXS2oXlf9dSXzquWk4wn2HhLG8L4QgaDgPcZQaCbusoTjSNMd81B2nUViX2"
    "avugMCdTvo0QMBdNvbbwHmLvKNw2xzG+z4Kh/3eeuHEBJX/q7DN8fJwX3W2Fg6qSnATYO3yWGTzk9yEEbuUMlaTsHCSZl3p9zCHge3bSdiEIMa"
    "+8fVSZJX6bbkkIWhti9vr5cYFwyDbKH1fBhP6vi1ZybDJB0lQ+0zVffpV6UKboXUqgvxA7jxKGlB0b6qwyJiHVbJGN486UCfnX6wzR9gtfa+Gt"
    "Asx8Epgguvp16gBie7FG3FE5jVQXkk7Fgds1kFQwJkecIyBZKzifb0P9C4EFsxBw3GsLjIXWKTphUJ+7yM54gsx+2lEQIrB2UVRgU98em976/K"
    "WE4Y/0oxGTmEM9Jev98dDaW/P467kl1l/9RtOHGdSK70MNe4aqC3KtFQ8YJkNmarE3bqQmp9Vb6Ou001oFmfAcsVJmcIa2Ok9EENj1UG9QqUlc"
    "IJA3dkr54q1+FpIHoglzLbYLI4szBWuaHh9J6YTO+N/aa6IVWXv7+5Bjs6bS0tJFX94iMTAg0TVHWyjOyMvIGYuhRvwcTGA5ObclGpK5yFMakE"
    "n5EqL2gEoz7jZHTMvtaBhFq9Fe0/LSJB6ulK5TkdoKfegyIr6O5CTWXrTlaqmWW6yvJWoOkG3j+LSXIQYKlSgLAjXxB9tldkSGSQzA8m1XpV+w"
    "+x22gVP8oRug7YURkbL+h647vUNWadnPtpAkavzxU1MhA4tR6pKHQTR/RcBGYCXgr+iZZulx9KIZthAzdUuuvqeY2Y0DNjcO9gfNFxC/JBOWkX"
    "4oF+v7sJfkqVBEqiGEKBmh80C9S+1oWArsSrORlELdxPc514HndtewXUET6nl2US5RpMbX78UE9os4iiySQmg5V7MQYXcvoeJnXgXSqinuQdIJ"
    "3PxnkVwskP6griXELjcQzrQctqB/AmpynYVoC7Y7Mu56NqKlMadlLL2sdABOZKaW2kVYzmKbLUQgDNpXK7zMs2ZOazGWrBGFxlGPanjwWPuRSP"
    "MzA3wT+H/6MIAppCYItiupP8l0PhXb4Axi4sDbAfMRJH+y+HdTbhrzmOtKpuAHtqspbl4zLEsFyKwdwfPlHcymX0UMa8fYLo6AD59FpEMW8wcZ"
    "6mNYj6mTcBcJFj8sZi8gGTdMFYUFwFVJCGkXJI3oLaoKTboELK68bekRs4+hFPGFbyMR7CI6U+LubDaAAqRQzIJY0nmCrQdkKi6wngzaH/E/Jk"
    "eOvBKI37PgNKEedPErxxQcQnJkk/yuHdExiFC0nax6lMyBWieQVpwHlXOkMMy9xM3OooG/I9ApRGmo2y18jIgKs4+po/BrjF50EjxjCJKm6EIR"
    "qVPFuLohHM9YRiFhjmTUA5ZyD390bDGKd8dXpntI4Bo2G0Wai45OEiFE/JZ5KN3qf4FhgEG7CK2FVUQja9M4jzxwqNuAT9244oOTbm3QdG1fM1"
    "cGS3R7G1LaUoOMkI/pmPOJkgopzrK/Jj4Bh6dTkjnSW0PDDoif73caTdHCf/m+THhifk8J1STKhfB9FGBMJ7YaQ3dZBV+uO2vHbdCWrApGAoLD"
    "9u4mBQv1KEKzmonm1kCXKEEQsyTI3tUTAEF81miG+1QHc+tY3i3gelivkM/Wo6qdMAB5T9nkws8/SxJAKuq2SLCh6K7WgTpsobkJN0/1N14wEv"
    "eYQwv3DsoycaIxhHS+Zb/P6q19xKNsTSUPhPAQpneg3MLRRwXAboIRTRiHIVaBvZzkIdc48rPewIUg1dzws+BNF60/fwSBJVQI0o3okL8ukQUQ"
    "8cyn7cHaR3IZrAS5P5OBM+TyV1aZcsR6UMlR2MlVcN88Hgb0dizFEjyhSNZsLhwY4uNqJJBFZGCUZUuYDWUQ5bI3i2WE3RgXW3DMLZL6kVHWcO"
    "4+2+3wULjP3LMUZSD8i1m17OhnJnGZCf3xNLuK9w8VHoPdrQdSa1y6qhyqqDVeG8qUWoWxxOkrUWMJ2qlzLBsMMB0XF2nY4zUIk6iwXL7hDWZh"
    "6pDJPJ+zYQ577f1S09asBcpW6gJ34sEpjynwi05obwYnSaAZ06mXgJlp2ZGjgHEIf1DQ1YODOnYRqcLI/I3WMG9Qw4XT3p39HOe5OPSvxzCN0I"
    "b/rBlfsbWW4mGwt+RWZFXl1qmxV7bkS2YU3O0C7yPFxUG3VD2FU9YjC994+r4CLh9JOTVMqlLXeVqB8Nj5fCdkp1z/RlO+GdC5YsOHisGgXvaK"
    "q8T5V1p7OC1GRtsKqyhQn09tO50GnPgmGvujQeoDiHzx74OLSX8iitw6BhCl9nBVvSwOrROvfkoc4o8t63I+/1xwS6E86qJyzkBLYyzDgiHRXQ"
    "e5hkNFGc9N5RIMvsEhX/wbBRUuyUSlbg/yZYZSErLvReWVOJc9gUsnCddXs5axNwbPregDW+rWu6AMec9BvoSjpQlbQQxU5bLreVqXg0DLFKZ8"
    "Cic4u0Sc9sRBfQdI9ktXV+MBaYMWuCj4jyg+K99FtRaAkkVUdtB5H1hDnQXSgqdI5Q1d/IUPCAFggfk8QAl3S+GsFcmPEBg8S+9ElicRnREUP0"
    "L6V0jHGcZRS1tDJhE9DWa5mcgJ44lYzWkwLr//AvleVLwRK5uDnkenBw1qLTsPhBPKIKPFJWs1Gx9DmG1VgdQZ6Bg/Wq2o6qmn12+JU8EKVOcX"
    "jefgVxRZUpjxPTCh/y1CCSRVQYa2Ev/4IyaSq5mQiVFDttQ7NvUwMxVUQXSdqFSAX/fCrWQZvHHETVejBEHQpJ8gUnqDuzUp+XHOWfFlNGQ9Vk"
    "OBYwlLOxwSvSutf7jgyJVH1A+8xRJ6gTx72OgudkqikG2fdX85JO8LA34FdVHCmuSVmGocplUHwLwdrlGUFM1g9PYVkJhi2HdNR0TtLSq5HAfY"
    "Vrxu29xLZNHwOo0rPGVhhw3STarObhFJhZJUMBHqz3nVIW++I5pbAEHyLryJhrsqeqmMXc/9QgDlpu3RBGz6jzWAKDcHLNVuzBmTFF1thKe6SY"
    "4DDnE2UWOmZcLXroWc+ec2BDfCBa7+FWsa7a5cNYIdAbMxCFzqRieq9QngYYm/qg0iPiBvnq1dphKtsKKA485bw5RgHHU0ZYhyG3oWEb92cpGc"
    "2E/LE1idYhs9B8TjkqVpFAAuSeZ2LNCelek4aIHjw17yF6Hu7cffjXtx/ufF5F9Dzceffhzv2HO7sP//q7hzs3qqCehztXH/71TX3vrKweuPHh"
    "X6883LlUJfZgr3a+e7jzCT36Y3hKE7vn4c7ew79eerjzJ7wBe/zOw52LrRSfhzu36M0/FDwGAt8Un3uf/3ClC9vn4c4vH+58Bv0TOFrY3BXhdU"
    "fQP+7SSF3qDP4JNww9vgzNnaAxwX+rabyFDVTXa2gV+46z3dbrVnhQ+BmORMF///rhznV8rZ2/05+uhR7bCTb0cOdX1BRIzGXR7dnXaZZ2/Sni"
    "K0H4bsAvXShF7gTtXMKXwft3uB/Qo4v02Ldr3s+FGdmt7VI78N+/Vv3+sG7CXdyR3ch11c5H9P6fV1vw+Dye/DZCkR7ufIDLmIYQ5OdvMAK1OC"
    "Rq7js1D3s8PfZNXg6CRo/F8Tb1Ft7pLRjWECGp4cKGZAM9/nN1C9z+FXXtGv3lk074JHsAbtPr3abx/qgVoBQcji5NNM5WuI1OVCUaisu8Anap"
    "U3egpTBcKXiFQ/lRM/JXXgvOdS5wiX7llQnD/l4VvUQyDBf8ZWb8Et25w8NiVMIeveZVf9VrnR84A6ob6ohmUrOwQ2OwQ8+4EV7RIW6Tliqf2V"
    "QVmiZ0E700dPx9etIuvfaHDRQn0l/vKknEe3h0brUQnVTbf6MXvMUalNfVHb2Q2vFOVRUdaKaN9lT7DvDfl5WB8HkH+pNcQjx/NBm8396hV/2q"
    "Aw+KnnaDpa/5Lj/hQ29wkTtdd6e80Pm54acWRpT9xFv0rp+1gqK632MLsLknLMoN6Cj7ZmeBtLCj8Gq878OHO/e0iSBlJKB7aqBS8DtdK/UJ2B"
    "tXsEmzBIOUKbNB/EjUr94gcoqsoivK6gMdvyfs7eZdtewuteKogtujCGkZH01Vd2fXF5mzL40AK9MC7nr3Sfi+CzQSJFrZI+hbZzV4q+BOHbw3"
    "jL1SM3ibJZfuxD/BHvBuEwYraD6GbaJ5CFkB220hsPV35mQ12XcLYZuiedtrs5dCFK3qY2aCaYGRwcMqSHPf5ZcwTQoyIi6TQjErz6ZrBS84Gs"
    "aW3dnLesTJUCENh5b/Sfki2haQ2g+9JUebSBf4A+VAv4//8tedI6FxUeDgd2pcLykp2TVa+TpJ/Vd01VUe93e543+nez4+yGs1cr289VmV2yeV"
    "8MUjKLWQ7C+PGw2xNnbelZJD+R2QAF7EV7WkOYuBwxDv2ZvqZaEU8jthB9hZH9SGnFQM26Ci+BvdvcuuTGgJfkKd+RM/62P9LFfyg0v1CWGLkX"
    "b/tdo3roqZ/RieNycKAnPwPwSbsM64oIZ4h2yjzznmxtPK++t9HSAxD+OA4SfOSJvu3eAYGkylnpv36Fa98uYEmdFtg0S8FuVJuh6l+paZWWYq"
    "rniDHOdP2L6vtWlqOxRsppl55rmRHbFn2vuQfpFevGbUP1ar94OAYdgNiOY/pbLSG54wJy4tqB4+px3hAxmcU9LrahVfXt+1tfyOH8J1eWsqUi"
    "jvYQuSw83v1BLYrJsuG59MLotuSDa1U0nvlh57nd3LRv+wHdRm96f2GawR/HjrnAy3GZ74K9Ijd9TP7x4M89bJFBfBuF5IjpQipF/fl/1XRk8z"
    "J65xa7Pba+HHtW+RXZlydWrNGEO+aRzkzFGHrqlRlm14dzaD56iFemWiB3gmFJ3fon1lB02oHjo3pu4wtuQDcewO3IEWzJ3dHgcoryvt6yh7h3"
    "1nX1oLwPPakya5szyOEYlnVDm9qhXT0WUmPIz8D1qXRo3IOAOO5wIPPGiT94UKUe9ZhvSH9QHmLly9uib/TjJ+y/E/a6JUYeDew53/Dm2HcXs0"
    "LJeUR/VmHXaPZm9H5Rm+U/qC1f/FOhKft2+3Avmq+/x1iod9YmWZauh8wcg3u8ncbbZR9zoQ+6qJUZVwUeNTS/BTGRVpxshsudmInIYb8X4ktG"
    "wZ7SjX+SOd3fzwSJh/xrWWm4cb4udd9BI7hWwO3FA+vFIY8B9/1H9j/X2Fr+bt7lJAvTSAAr2EgNT2jbxAd9RV4FbmGRq4gfTa7wTnqDtBkIbv"
    "LgfHef5RC57gge1KFLTfINRCC1jQ9IFksM7HaYAN2h2od5G6cAcDaY0u9EH/vWtiiTUoQvJmr+iuswDcaEQSeokoWmOXTHBqj8T+PW3xzo4spD"
    "584DgS1Vqb2eCFukmjW7TvX2m5G8tQpUWMTfG5vVBrwYbVPN5dtlwaIYfVu1RwyXpmEHqoPI5dvS35XXUhiKb0A+/6KAxC9OpDKsmWMBqxpcrk"
    "Lon/rzrjErs1px2tGw0UxbDd1QWlOEvljHzGHt8T4i16hTr+IDt1N80cRl/i/65y67+zAgcV0Z+P0OgZjf425FvmppDiA96gH+7c0+GwGwH3cB"
    "68Y7UbNTGKUG8CfajSIO3EVQcmpDdI4fR5TYt1T7QO77L+pbZ2fH6kJf4BMEM1ph9YzrVkSWV2cvj8g0Br9rL2mJPBdF8QPml7cS3dbQRTqiVw"
    "Q1s717Unw3sgB2P+5Dgz0HSQYlmTinFHz8Vb0nLmCPLHNZrT6HyTwTIuqgu/DF6jOZhBteYjMUk3XNPmJ97RAscM3SE81fUBdcuN5gaYmdUylH"
    "+jEf3cK1U9To4mWYS72DT2Bq2Zq/xORlW8wyPOhu91VY2741TRdFQ5uvJCZmekvOk4UBOak3tapXPa/e7K6KR1dZudVYr88pLwSijaoJ1eGYgp"
    "Im7dCOfFerLDrsLcVpTiXV3seoldIRO5eI+65UQJbOZnsw/mYUBJYt+m8MdH1hKr44F628CelUt63yicY+GEUn3OZRJHnI0PVbLzPkuyKZK9rT"
    "wa3q5ua1+BVf9e2NQxMb2DcUbVk69Sf3Y5Tr+jVt590qbGBXFD2J9bJs676v3YMX8/UPTMMYQ/hTCl9JocF7lh6bUnBVlK3f/ODCWpp+t2GmmH"
    "K/xFQ/0QTurTgm0Gp2hnz1iWZMM5i2YhXF3+lto2/+IvSC8uYplw71px7mBCvc4Wl1f78e4nBpf6v6cvOH1HimpVikXpPUvJvC1CIUc5zNRP9Y"
    "p7pvJG63xn7MGS+ne5/evErBlBE1u6Hh5Sjv7equZ1nxAgLHT5ygmVAvlczf2eLk++QQO1x3pXKOt8l+SPwkwqfHhbxd72whNxWy2G+0JFRG6p"
    "DeFvOAGm6PxznpZPGkX176qJX9OD/qRPHO3Qf3+irXI56Zxb5mjZ+7pz1qzp3fJRomu1ZXubdvY7SpV8p9/FpD/MqOzSMr3uWLZ3zearggL3VR"
    "KXC5qkOF/Rsaw7eolp/cF5pb9eNqtMXWKe9DdZBlwdyUOl5urO3naS+ao+Wr2yOSOCPf2AQxvVwLx8pZDB/3igdqmT2imW7vJnel4ui6pZ1hZi"
    "Cip0y0w3zmOTgSerOO+q/e0TW4nerx3VoyT8tgci37b79aZoCU41Bswu6oBZpaDHE6GjJAQ/3PkN+Oa6zNDZ0uRW9QFpVb1UPvb0gBypPzZdHM"
    "pNuJueyplfmcMmOCBq+Im1D/RQhVHGdV0/Sqyx/dInFv3EIlOOnYXwOS2Evymp2Qmf5tI7QT0A2QtbNc2aHX1/PCHJzcPIy0wfHGe1dMmykHCx"
    "XROBhKJ5+ZPCqRCkfgRnQwvefSsMcPjI5VnTHDobdLB0Rbgm7ogYzsE6dOcB/Fa8E7+rikFkflIX53zkX+Kqkss6HufEfuDtf6sC1rtaEX9O+9"
    "utwGl4X8fUYKOrUfzWAGENV7ol4RDkTFtp/8sd8h+1NQOXuxOovUfqEqqK5+0ctO3CqPZ8C9X932md74xsdV3Oi7HuYPWYNWLETf4XyxUXMn/c"
    "KEHdENh2Ff/7vONVOuEen2AZv8NJn3B8oQmYTZO3qxykXWG5KBc5zNgE0bYKWz/XWfmGCOqccG1SiLwedmqtLF0fcEPFeXeco0S2q9V98Noo3c"
    "E6WLN9qWZsbHfdgZzgwFtM7+o6awF8NxzBqpZdHA77O1jpfN1yernOZK+Ox2JWlqNn7uro4A1zJ+d23g14zA008Zl686h5453rz1HWf6z08U+0"
    "fvxE1RBLKdgJlcvbEVK/4t8/cVdx27xDhA7O3K0ku+WUF4f45jXyHYad1x0SqEOE1GPQvcPCtQ20U9HrDscGTil87qbWu1DTvaO8bY02otTrSm"
    "ebTmZWjYmmso1G9Dpbq4ESv8NFsNu9Eo2ne/gFr8ozbDQG0p68YWcjdvhv73GBoz7xpjfaY6K2s5Xr90o67CqJURvyNW9ee1Cp5qiho5Kdg2Mh"
    "YIFzxqYTHt57IXmsXOEb7Hq+27xjvqcrTZ0ip3kg8rJawn4VGYvogD3xyfJ2zXJrsXkjY96OjTjn5n3IvCXebzql2PXEeV2p2x063zIajki2cu"
    "i9IotPlElv4FpHyqSvPyMS7IuzEjoePfNz7Y7HdMlagO+Gbc+mMziHjb5XL3pLVRnIlXVjpuPZ73c+pd2EzFf26Y3AFtGFnF8JRIeKFD3lqWbQ"
    "CrvhS11t4e17Byj8qEug/ujRoPhn6eeCqPEc7qmD4HXgBiP6OxSGu6FTZHV75ryU/yPp4dvBHPQBPhVQHWi5S39GHXxf7W3y3JMsPb3e0qE5vi"
    "xgx8I+0+Asp2cf1PbMOQW0Rz19Wy2pq6EkcOOHCZRTI31lpxtP3GcK3LI9FTx+2wQvA2UlPLDvslj6s8Dr5GN3xchCNt4yzPHfq5rLsBvWyMaV"
    "lpPzR2XSWJr8spX7uawU5K3aQqN5v4/Q3I0fKFCsPt58kQ9eOgdVZ/uOQrOKMK5O2Dee4ZMLrtFoHmkM6tCZkNm+xOBNmrO/vWdnjGuPJdDrvo"
    "9AMxPacj/foJz6Xb3fv1d1+R6HTzrYQl9xuBtxs3X+DIfgfS/PLFs35irjIc6O+rmqM7ivpOy+1z9do9ZQMtH4QQlndusceMdNf3w/OREmFXlM"
    "IkfkP7TDSD5CqMGacdLMx2LTzPuRi24sOPV052DYAT2NI/5cRovxWVN32TJdoXN7C77QzBLGtE+6tn2Yoy6ZWbnaWdxzf61DyeeuEgYjBnskFt"
    "fcAgyZRK6AJWc6snGk3/14tIQGa1Zm/oSI2Xz0wX+5zuDJf3WHlkZ7zo+MdDTfmjAej8M3SFTZhdydg86H7ol+Z+Mi/NDIgRNE0MUCDTpC6kgm"
    "Z7uVa/NoiUCd1qF8AiXoJXqHfkxLWvya3r2DM9vt6ylWvsll6io9pEpUVNlwR6d65u+tdJGj2qMzn/DG1+jb1n6hpc13rn62xdMB/sdbAghU++"
    "Mtwb1lhs+5WOdBMaYnF49T6OgYute1PXHFsvUfxXdfOtoJNLdtQaoOxprwMHFcc88D/jde+HWZMFU6XqlXDX5mhkqO77NfOe/3ZmbZdmiAZvou"
    "zYymQ+0B89CnbFRNw7sOlnXOE5z4iZtkUPnEzSn8Fu4gqn7gZqVcj4rqZ21WkvF8H7RZjraj6rdsnksHWRoXSdT0CZsXs0mylgyjImn9bs0L8b"
    "iUH7Fu+TjNqXhUjkU0iETqNt/lAzTmZvq+UjS07235voy5FyR9PZtE83xAxuoAzpOYxHkRD5Jolq/C+G0UYD8WUdLlqy4rySAa0q2bcT5O0kkU"
    "pdiHSallyftyi7mjH03g/6W1n2cxV27AlIxCH2E5F49X4zyZRBul+vhXzSdYluLNrEgmAi63Wgt8f+VcnEY5CEHqXuqVPCwlk2wUDUMfWVlKin"
    "hSvlYmrR9WWY4HMPNikEyS9LWo7PQllaV4EiUjMeDXaf18irx8U71Up4+lyJu85dD+eZSfleNRtCEG0Qh8j5eXl8IfReGrwp9DWQaJKIu6T6Cs"
    "4DqJRtVPn6zEw2Lmr54s4vfNUCBQ+GHFTMq87rsmfGnHj5qcT16P8MP1wxhkcr0ilrY0+t8tOedNU+VzJS9vgl83iIVWq8GPe5zPYM0MY5DfMo"
    "WFqPtQ+2WS5/ED6Al/9j1XA9z+JRJ5GwjXNmsMXPt6t2j9BsmzEYz6hshretv42ZHlaDTIRBHBOCdp0uErI3zDapSXHT8usgIKeQRPgNvCHxVZ"
    "Nj/V/LnlYyL8BBAT57UbviTS8QYjT3yDt/gbvhzC17u6pfmbIXJJoq5cj1ahV43fBnluSUTDMm38EohS1D8SldUQ/PzHcyCB1iw1fN5DtTxwFH"
    "T4gx5mF/Cu7vLtjpoHNX6tQ90jvxNaNHyb45zZaZ2pqnyRw7rQlYHwBzhOlcNIjOKteNT0uQ376bwJzvNVDX87XhCvWdtC549pVDdrt6Hq/umM"
    "mLtavHXiPsludaZvZTyf5MlYdgqNpCIpjMqyP4lBFx7lhzDkw4exiGg/OwmLEUZOSRxOZzRejTbwj3ARLarekXzZYrH2ubBgYhwo/bXSQTLM0r"
    "UkH2urvOaLFD9TIzxeBTmWk/ikfoXi2Sjd5k+HB1n+z4NaGQqWLMvuxn1hKMbxKNmAfVGJXFSAebkdLYhRNCrF0BbHZFIaccAnrUavSyF/Qj4B"
    "IY24QTbejF1brid+RuaXfONoE1yUEgVsGIFsrZ9Ub01rYFym/XKEI4Bf7tVSGA1gaGFAoR1oMZV+6yP/MoPReuO2W9kXtq8KfHRBDiL/9wxfXH"
    "ghKsohdkMOpbxmG52arWiEQYbuH1bQjUnZ9FuZ8+MJznbFooASTxPL68Xdpb3PICymaJyWKDG1Xz0YwGSwthSLyutt/c4B26MTcnH75bDcnOub"
    "BpVW8GPOHACY85sFgRaXktVyUqJ6PthXCULmiJ4UNRfsCve6fFvgnBNxGJrts/YOX2N2/WaAslac5Rb8LIDchcYYCFJXNn8GQN7BI07y3puD++"
    "8vRftKs5J6B4P7NyjbAzH769ttgfGDsCbqlavUffq1Fre/lBTm92ME6y+CA0R6Al4Rnj8AnykBq/t1GACVtz0ppQFDX8NoEoFySWHjACHfhE5v"
    "dIfjvwxWldVCFYO/qL0xH3+/uDlyQz8OAB+WXgk9iWxf3WXfLw4nyRYYdkUd5n4RVXAr3P5clMYjVtctLHsVdik5RNIBWb8UrU2i3Am+1kPqF/"
    "kqmJkxDKa0BOo49M9ng1hgBNR46YdMnT8VrZP6nETlBP6hIjdSsMiiGUUJmS7kFmnPr4EbvwJmyRADVxTWaeTFv0xbIg5GAxxeDZkJunRGwq9k"
    "myfKTdTU4BpEXRnw8i7VqzbmuzGjnOc0Ut7NPc5TumDdrYBSF5y72hfonVrx7dCvAZi4KAsb0EEd8QuT21XbJlY3C5Z9RScaQBvR44xDOxOMfR"
    "lzNDLn4DbTjbx+PgbLTd5PQecW4voirAn7pWsQ62fJfZpYaa8QTv1UnI9gfRelsQxtevqym0NxqenyRyseH8Skr1SyMV1o6M5dPWEkowF7fsrJ"
    "inTBnUshoH2K2ic72n0tF2lOqmmsY8VaIzXjy3l2wV58rYQZTj05mQ9TLuPWchN2gh5sg8xPG5dNh0IprnPgxd7O6rBb87kcuo577gS/a5uzjp"
    "g+G+XrkY8E98TD42pQSFAnG5rw3+eiYYwygMGXEOEb3BL9U5jsTc9S7nk7wHtxEzz3DR6K7WiYpEEw9/Nu8MhjcJ+C9x5VedsvPR8ibMu/aqa2"
    "s8I9lDb8hjZpCz5bXSXk0oDFEeEWnDaSss+VaLVg1uT4idjLYJSLTewAx+qSaBOf81o07gmZzqkV/V47xjrQfJVp/ZrU8x1Q1ufAwqaga5JJi7"
    "ATu/qZCFMaY6ogsBIW84KpSbAjaU8LihZwilTZ+1Xw9AtovYUg07Bc10twLLXyrOVLS+GCR004yXwsKOkldDYG8TjrCZO+xzyowI1yvdyI0t5h"
    "sKDPjaLJWpaPhdofYImT1GzCwiiHMpwwyYZZiOG8VA5NAu1JITcvJ8UkHmOi4zXaCXX8vIhheyw30u3oaZDWSbKGS4/yONijBYF6F/ZNFAeZn1"
    "0gF8Fs13IUVfyYdwTpB/SeLEDyox2lI+UQv4Brn5xKML6xl7hfJEPzHuT3cUWM7BZrG/RZjfHxhPCA4UVgg8eoxzDNRtl6IlZHWX/YpwpeNQew"
    "0eCYiE2lDijWhV4v/4RjA1phAu2sJkUKYhCf6GfjcZz3496jp+wux6uw1WAFhQqniPVRthqNFlR3h9GYvPg+bEOb4EmD+A5FGq+DrqPpfj0ZRd"
    "vRRu8IOLen+GGb8QD6SKMKQ7oNpocUrWG8yQGqcaJMATTOe48TvHYFNgDK6sSjMi/BOCnThJwQDnWwjVLAa1hbB8fiqkUtxgnpHT1JVvoR0rcN"
    "+SjSCYjX4zwyaVPH9zsuBiw7JaN4NcE4NmzziVZD/Ecpt8pTp/i/G65QF0K/894x81tb9eowljFCzFe06NheE1HVPOkoGaqys7LziwsqJCrgfy"
    "dcAIBt9dqIqMphd7r8WOJOvTfWu8C2tXdzbJDSICd57eAky8H4iRyb3tEBSusCGT3RGo7oHSlV9GcyH+21CaozTrGDaEXDv5Wvwb9F6SaMW4Kh"
    "ZTTqe41oT+1GGce/Bt1phw2CnE4aGxixslDtgSoflSEqp/57JxpnUQ4wz4/24EysTfTDYF1EKgKWgOaAXqW9A5E0ZeiO+iSVuAAlWZp8UG8WFO"
    "YKGsGDhLY42B2idEH0wboQo2hdbQ5NYMvn1W3Ql3wrzpswlityGJILSTo0Pt6ctMoVjK2OSrVvgHmE/YZmxWnVf1i96STpdSJM8v5UybDaREnz"
    "rqo8w2dHLmoZqcdFysixrF06RCikleouVNE4mCtFXLB8sMjA38pJWZjxb6A4Lsn7HzWgMZDEB91DsQLxY1FE401YAz8hk23C/hgFlCKuHTDKUv"
    "l5vSpFcQUzNg3URDOzYVCiXQtqqv7rcYim/NO6up196DzGOhDQjW1oPdQ+TNCEMDSxUSdp6oEJrahxI5FQ5pSsWplDZhFSR9TEb8J84yowpTcD"
    "ba7hnsU7Su9YoYKV0hnLTdWltbzlq9niWies9QPhZxMYFjLsYL0ZwX+s4lQRrL2hzsXy8w4EsAtFLp5fP+tQ+85h7REs5iKuI/ct2sn2mjSuGh"
    "ydYfVJfVay0y24Ctbwd2fz+W9t1UI3QPiooANVEcU37ZzeUTD37PIR88ieeLZcpUqSgQxtStnbRFcX1IHeEoLlMYdNwnNqnsmEjClUFi41beLY"
    "qSNFCYUeuvPrns9jGB+55LxjInUgOs4WWN71o6TNVTqzYGqiJ5xLEwUtSKtAuncgINwLUk/p51TaPyjMTT1BvhZIgQq4bsrgkkkdz8pnW+I2VZ"
    "2vcgF5Pag6Ge8xdYA12Ra4OekTx1Pzsk2J2MzSAmuo1qNcDbwWIBgfWKpY4onBDLAeYdbRrbEqCQemJFet2t6BUWaLlbZ/QNV4AmQB3OPZKGUv"
    "xCnbi0pwZwCPLceTLGeTKwadFR2AL8bbv+fAR0pd98LAsLNR+lo5Gdp1dI8eEGYXOaExo84UowBwB8xRIXoc+twLOgiJpwpoh1rF+qAxN2YdW+"
    "t1YHWt2AFaXYHw+MK43AMburLfrWmXRzA2bdWOS6CrYp+XilU9slW1F3rHQbE6ZSt/L7cmx2BBmfMB3647XMqKaQUuODBMSpY6qPqv1pqHI+VA"
    "dSgoXmguKO7NRnI6pc560p4Qk7WJJbEo+dZNc0KbFimeYRV2W7vEY4NkYgOXSzlcu0M/n+IyaEGAYoCHL9dKNZunWgeMUWf0Dg+NVLHqUD/pOw"
    "eqFsUqfJsVcKSeMOLsIA1NoUt3ZqUUrfiWmigmCCbJ1RERZ7xrkUNLgctswNAp98CyqbuVFkEYLPQzOzjYjSUkV6bcLRGNQRmyRwkJstVwg2vR"
    "Y61C/aVAfrrub0i1vJ5T0UZURDORerqqlVmgPEuNdZgh1A5WwsbpJFEFUzMVmCFaZ3NSQes8l04/6ydZAK0T5fFaCK5z5udlshnPx9c5U1bpOu"
    "eyfFKul9PrRTtepx9Nr01vx0UrYud0lOcxzJI8et+C2XkxTjfKsYLs0EM+ygTooEHUmbaj2mDWTrCFFuYOt0Ahubz+6a3UHd0RmkAsfQYva/rZ"
    "FvlZoD5moe94bfWztD8qp58hFsjrXi2FR77VJhjpIN+YXAcRjoP4neV4LGDWkmKSZ0UteoevKsrRJBrIyzxGzOJWUmRtxJ3pFwXYm+aVslrqzn"
    "L08zL2L/Ti6ufj1+IEOxSi7ixu5tmW/q0hUH5mLKJ0+uEoUUHKDsCd0UZcCNy+1St14u6ouwp8t87gHb7LWycdATyvRKMsF3EDfIeumIe9g4Wd"
    "IfDOG5NsZvLOGZDPPJ5ekwtQpLiOB/FakiaDrI7Bo2/qiuFRQi7W2CJLci3JPovHnlQzh8vWvB2ExINlOqB/4xYIz2mMPhc8FALGxZ37dhqPcz"
    "8rk24cnnP59Po4wQyKVVXegb4D4mLBmOrROy9mW1kNSCeM3pGJFBO8P3T0ztmynztPaKDutF/rA3eKqB/VdqSGthMZgE0jcEcWWAtQ8CB/URtu"
    "Z0AbyiRqQ+5ITf0j4Qh9ELhzPu7zxp935+5w8wWY46yliwb0DvWgcmlH7o58j8jeDVrBO+qmEjyy6YeTpJ810ndok4Up8HaDAH5HXWl2gDB5Zy"
    "kuVkcZXANjymZEM4GH2s3Vdjgnf6eyOS9gcYTaHTojePyd22klyN+xB81dPtZO6T7EanIm+M6ZdCuBtfIGLJoxmkQiLuB/qq2Zi48SwGP1YxML"
    "eDMRq03tJNbYTD8UfcpbRQMpjREII99xNCCe5eaHwjqCyRKkQ8jxY5N7YKIJ0+tpX8Ema8A8bJTQepFSLl2hJxXOs5zx4FD/U9g0Y3g5FfJdwR"
    "dEEwylCZazsslxvrfAwc5Y+kgmYf5BAkhCi0KKZUUyRLQaJW9kTxKU5yWr98T5BOMnySPb2lvLEm3x9cSL+CceiZR4qOhDnRTxCCUQLJk+iSko"
    "h0T8vESHE0SSmABo4UmhVBZkfmBGjz+lL0w/S5Nx1p3Pwypx3HYbB8/sqwJsHmMrz4znWUrWExBTcAzNdMjrttABUttjNz6PaY3l1GliTjjPS2"
    "p5bOEhCBT86rzyn2k/N+awR+n5aQSO6rge0APmZ1zWmqC1dJ4kLUpwwRLtTM+H57GbwVSrjhUcCNHjtvoirBEw/j/Mk+ygkB7HaKFVGSkFphzn"
    "jngeakk20ELmcbTlDFgeacQ4ay0I5uFdCMy7N9R1zVgevj5JpZjPw+QJrT/7aqfpuaE8syrbA5F6ZnxYC77ndLaJkx47nr2D8OErahk+9LOSl2"
    "Nk+CyX0q0S00/x2NAkXk8IgT3KLIgPDccGbFxFnG5gsQWuIXMKrx3fsziaxDm6WXh/Fd5z2jh2IXpPH+y4rSzM7zkz3szjIqqF9yC7ZxAN4mZ6"
    "j9HSHTg+CYJ8BrGv31uoPs/CldMvcnDJ8F5Zplp0gPuchRvJUeZQb9GC93mBr0Khhu7BbMV2BD5M+Tk9/WKQrFPHQBi2ErVJHDLq53Q2BsGZJK"
    "ONmLaxUZIOvRCRwB6MY8w6ivUIup+3w36iNyLuuYwaNfJ+VrBIa4PWvD0wQewPhnsKd9g7c3/O5cmYFEqOQYb1zuSf83x54XWwlQDEj3NCtI34"
    "HxmbCDylCwHIimt1IQBJx8kbjAYI0PmYc41oBkSNAKAXp1+P49yKFM6DAeIbMU8wicAIKcRG9lo8BwZoJRtAM0iTkS1Cr0xTXVFACSfZwPVqoQ"
    "DBLDhB0mYY0CuYFHXSdCEYECUVBuQ0ZyEa0GkvseEDgfj3JG/GAfkJou5IIP/OniBZaSACeT3uxAR6Ue3/mxmoFMqG9eWLicgJSbtkoFey/vS6"
    "urTsRAUykrJFQm/kZT4kEO/oKoCO7xCBdk0yckenf9GWzvxkoMX69qOQf+KFCF80YcHmyudlaEmlInWAvr4x66THOSu9YmTHCIp3cM8OWnZEBP"
    "XBUjJhICuTZ5OClvzfw7gg+/FWzrUJGbQSj0U/hom8EAVhQadllCsPsYJOYw5pZBmjM+KCzuWZUQ4uLegc2IWr00/TooUXZK4TvGRwr8/KRlrQ"
    "MwlakNEj4gW9PBbruL+iqwCCDo/YgJkqeuKl/6+9611y20jurwJLtknGJBf/CIKSVq49e+1TTtL6JDmXKmlzBQJDLiQQYABwd2VZVXeVz3mHS5"
    "UvF3+4D6lLqnJXqcqHfQH7DfQo6e4BBgABUtgltYZc9Fq74AAz09PT092/nkEzAr+Ztp0iiZZEFMww2F9YCzUyBhU7KCcLou7qpgs6jOwAvCyE"
    "oeHFn4OS6luTMqhK9aW7JIUtmKsmEToYU1jQEo49HpGJ0YQHa/IIge8Ia1oIdCGV0IF/8Tc/O5ayMpHQL9isd+pi0O3iD9eUQwgFgQLGs8AXSC"
    "EJEyKgcsBFJ78tZJa3lXxCX88sSiJiYRYRK+ccEISwwhcMj0HhB8oSgXtZFBHxguf5FKdZiqHHi7nY831fMgwdSRFlz7GkycIn44QD5hwhrzXZ"
    "FBD7ZJhKB2SRYhyJzaFcOtaYQnnzi3+bun6Bm+lOkSVKiI0ctKQW8r9Z9J5lHWoe595pJqLPEO7ikUxrBgAYlPYCx2eR5k5Gw2Bt+nl8SccgFk"
    "Xg1OBURAcFghYRvqFp80REVj4TEU2CTWoK3dxFUY9gBBX8HeafBt4p41aKuTSvPpte/MVG++fgJuzs4vuQ4IvH4vDiv3zXDhqQoAjsByIqChaJ"
    "1EQ+mLhA0E8i608ZhjNDl/TixZ/xxXRG58wykdxudqIHCzpQAPoXAz0REgU9T61ZbilgEnFAwvn902akJbqPVgPnfbbwKSJAW6+0hmYSWjUQqB"
    "Nmu4QnKRbPFlFmeRKkRFWXgNA1pCY6iPIspqWdYZkIwRIu8yw0HEXujBaCOOJ48X0eil5XliICPW4E1hx+WR4y0kHi6XOmZeFjEJLyEqGU605I"
    "tLl6XZuFiDcfLN5lDqIk/JeSW0hChAYwsV618hCJ8ECO6kamIVoeNM5OGrxLdnus29IpDScKxkzwQEu58i7zD1WFTPpS3cDHu81B9Ig5bKm9oy"
    "TvECgL9ILo4A7jeyqY4JFvQgM+YDHZnfWpiCrgWRaGCNfnJiqFKyozFHEhBUNp40uPucahjAeZq5IVFe7VSlj0HOAP8AKPQxS2d+okLfo6WhCv"
    "OBeZj7AU1mSwWdKig1StI39zp9eDRdLPObrGl0pcdGQHgJ0XtHUahkEXZhzdZz84LRjzdcmLDkOOjTF1EaiNtcmLSDroW2HibIf0qrmL0DGh9P"
    "igsWGGMNjxpEi9sDgOq5e/iIfrljej8+mL+GgZnVspJS4ScrI6cRFFuctHuraTvEic8uByC4sXPBk8rsDj5SgoKNV849h2nWwO1uQv+ippwhdR"
    "mp8whVH+oENfOpgucG5xPhRwejTcUSS/jUnJOejksJ/QtCtO+xWyGD227HRbrzqLUaYOKrMY8UNJYeEdirU5jJKjFUs13p7HiHfEll+zqJ3GKO"
    "m31MDaXEYidLsuldFXxfcHVucy4jtvEzxVJI7+bDeZ0RGaCjxFwSXBYWN+ADN/VElKjqsm7gR/0nPHLKezryu1kaCJVDrY5OzwURIII7rCPMUi"
    "zRETpx5Te3fZ9EaJBkwHT45VtEAFEFw9ydGqFy5Q9ChcXT6rXMh2hFvoq/IcPchvf6/Oc5Sei1/aUF5OePQY4R8F+6OtJTtaOfr8AfQ1aY/o9A"
    "lMQjRnfmS905xH2XEbbkHSTvvSF5ZHGAgVKw+4ltIc5Y8QbTvP0Zrj5WvP8a7LeMR1j0XBjEskPPosvPgekzukGqS0Bbg67xHf9rAKsP2nTH1U"
    "RY9E4YOCh4KBJwrHo2CkYThuBDbLg3SA7ZZ6q+xo04RISVdilH4h9EvxLHGk4Ao5kX4Nkw/GOMw6sPEwUZzuzc/oMFFU7mtVYqSjRRyWhOT9yY"
    "0kNtHm4I1LNvMWnhWmB4+ziNU4dEMA6N/gQbC+9JDMDX4rCcAIaRGxwqrObBtf35vnRjrMtc1bbtv8oCRPjkSa5nIZkrhHmhycL8r1JXIl5X1C"
    "GxyWnOd9+WxJR4k/UYg4BCJ6iGttRcokNDzgUFthk1ImHSXHpTniJSuVfykcpI2TQRJY2PMRPpFEb5QFGBoLHPL18D3CkJ/5w3cQ6+RNerwYu6"
    "GIKzU8adIBfg1sJN6jSd+3SM5NJ+uqC+zk9mAza3DV5EkCvaKkCjC02vV4xymUDsbhEifSbcFljnQF2gR3fTXUrJ9UKQnSvYuESqXjIBm9xSMh"
    "KCd4puM6EivVOeXdzce4lg56XzKt0t8vYDZ6EYr2zJ2hytg8mdLRQkLbscJkNSadEvejwQv555LDIggIFvA/SHgHQ8OVcp3faCrqBvuETa0t5l"
    "Sq9hBRhWWJlZLTOUve0mVzK6U9MS956/vUDRItd7X0SveT0+PC34MrJxQvWpUmYGWCpV9XP5nPsXSILFgsJ1j6vPwGcD7F0qM0hFkvvRKPu3OL"
    "66fgNdvj+ynTLJGqvgSI6Sen+qKLv4iNhGUjtjLh0j3HDWaXS7i0rHCsK6dZOsitwuWzrFVJlr6yQC7ESe3Lnsl7/fqZ/8w/w/3vs/79g4dfPt"
    "5/+rRlha1uK0161DruPm0xH0oO/annRidUMMFHvgD+X/wJ5IOKHAZFn7NFHNn8GRZhpWhuXfxn4FFJuICSH/7w47/8+Psff//D3374nx/+SuUx"
    "tvbk4n/DFxd/YlRy4kLJm+/++ua7/3vz3X+8+eO/vvnu39/88Xd0z3XgHs+KJd0Dyn0WuRbdmcdwJ0vQ1Do+vv3Mb+M5ohh42u68euZLoK9DSj"
    "co7UteYFveY0xSNmX9KYvvxWzWbuHNVkf69lsJOXEb67gTqf1BwqZ7ivnwt58/xaeOpY8/5m19sL9PT3fSpkXVHHOxR7h7O6UCdMe+5AQ27Un3"
    "04tDD7+9MqanHNZPSU0rQpEDful+0lHSr/Sp1ApjryXdklpenKO68FQHvK54EfqCgpk1h5YqBtaVDh7Bnb2nz54tZEOWe/R3MjneE3VfsJcRPH"
    "I0fs7suI+f2tBcpz9x8V2rjOsvOq+SbqHNPu4+QtFt6XWnj6lcsues7jh7ctz3mD+NT6SeZCWXWEV0zs4tO4beX72mojIRQXho2SdFKmgWMxo6"
    "vJWnL46hIagFF4U+wnMo99mZ9IhND8/n7Vb70zsfAEMylqRM6bQ/vdWSPiGW9KGlysG/6Ids7lk2a+897f/dJ5/+04evXrc730KDx9jS8d60K7"
    "Xw6sOPW5w/zwPXb7e+hWn7RGpBHys6b0E9EFiiO+0YdGM76kgk8In4RunsS9FtXoyDRCZG/RiAU7tzO3uacyY+zuoI6uOuJO7magjGRp1SR6U2"
    "wvOuILU9y3iEszA7xqU3E1PxOreKYhT8OCwONXrhzts+DJYGhALt933AfU9ezhmJvgarw+/j2+9+/BC/T/6W5N9Ou/xgjt21533bwy/xiHFJiw"
    "/t1lP80s+eHx93Izt053E3il96rNXBGSpQMXHPMYUTEZJxJaGtsPA4408Fnf9geQvWlc5oaO3TPFPPSLGcdvJP4oLNGJPv/yCOw6jNBAGgEJHb"
    "J4EH/ipKSezGQHsXdYFr9TxrzEAvl9eK1UkayCgl9Yjtu+MFeOfAo2IJ1Lmd1kHCT9PpyEZVHBDrR4XqMP6UpVJh5sUAzyzvRTsMgrjAYCxYmm"
    "3sOp0Nej6da9F+uSJSpSzNkuAobyS3Zs7yetsOmRWzJyFjvwEKQfPh410JBe0LUoX9x788+s1vD+8fPjh8+ET6tnTnyeE/PgHws/C8fCcpFWcn"
    "LqDjdttHRp71fRgVNtDudHCcOBK/NP5MFjHzA7glYih+yuTXwgQEiZZ7sMBd9sA/GvPvKMrkAax+nIoEXpclZpZJDFI068cpNS0b6HfwFVJQY7"
    "O+5TjMQfoj0QjOayY8RG65DXCobWAYpmxqZeODZ6wQxPAt1a1UzCJel7NiuXIqdEuKNIKn4raQOZJCMffjwHmZ1p8F/YCzrni/K70SPLgFawHX"
    "erQYxyAw6cfC+NLCjOpSCZeeWzUXeH41IWuK1KcDTCRF3ISZOjyFCySb+SAOrc+PHmDAEMsCC6YR+qG62PzrDpmPG13pBmhqdt4/iWfejVvSjT"
    "sfQIs0FVhy95l/B/+S87L/7AZGHiVwZ+ASvJdnN+g+sxz8O2OxRZwBRQH3F/GkZ/In6I4PmAuKAe2eYcgI2rE5cVB45jrxyb7DTl2b9ehD1/Xd"
    "2LW8XgQeH9tXumm93sSN9+0A5L07s87d2WKWPsL7Io7ezXnzd/Z40RId8Ql4bT1wsDEWkCPl5mRoaQObN0bvG4fMg3IyI9EJw0TB0knIJlC2F+"
    "EKtPesORigKPr0dF/VeUVue6QotOGxkzieR7f29uIkcNIPwune80h87p2xcQ/beB5B7Tt7vDI2s5fyFmce/zruqeQ6OBHzOT0LBaX+UrJcxfSh"
    "zZSsfMOVz3MS8HFzmY60/71EKEhuZlOgLwz60emUJAf+Suczz4+SMcOQz87O+mcaDViVZXkPHgH24Vz+IjiHx2RJloaqLGmmDOVcDJ7dgBJkMn"
    "OnJzgldJNGzyZRMi3MCr8MLQd34TlDxtjwuYJtwsXL9OJchQsFS5KLu3eiOJhLwWTCxRQfwhIuCigAqqXqGnBgb/nR/mBQeliz1LE2qXhYKT2q"
    "OAo8TI/uFUeAY8JLyyuOaeqhaCKfBvJHePkSLnUVL7HFweCjGuMJp2OrrQ4GXVXRu8pA7sIwOnUILlWUebW9IqmrJmS2rfmYaPbEZLVYbI2GE1"
    "1dxeK9VH5CwB5rhQ2MjoeLfhF67ZvjKY0b6tluaGPkG2dEM+R0RhS6RAKU4XLlqZdWnkrB3LLdGGv0NS5JYfACddFN0xlORrYo6qW0KVlrPsBm"
    "vgrmFsAs5PADWDeyLN1XYAGpClzgL9WACw1KgBbpvq5BiQ4XAyiGOZTu42pTNTkhqtCWhm3pSRP4i1oHhkiqik3AJxU+3DfwGTlta5C2tTflw+"
    "RRniCcoZbFaw/crbY+ULtAKLhsQYyfe4re4eOh2SAhN1Eu4KKn57WBYRTmh6YrPCe+Z+y5qdrqUNMrJmqkiHlS03kyjaVpmnVq1sxP8E3FhhVt"
    "XKEmn8xMALKllvzrq52yNKhJTyjZfGlRP7S2eD+0ukZieQ3VgpRNJpNyo3pWhO3a1hzpCRa+U683BW1LsppRa76tP+1t/b2Nj4PcBGSqQchfDH"
    "4mSRMtSqqqIFkTsPC9iTVzPSz7koFJcq0uuH/4/Yf8buR+g3TrebGaGEwdg9KWPBaDC9eLcA2TKwQDITcD/AvockXXhn6prrW8dDkjWxtZVV2P"
    "oGvh3JQ6V9POR0ap818y75Th/lf3ABxOb6l7Rct1Px5Zjm1UdQ8d3H1y78Gh1JO+OHr05OuHePXk0cFnv8rIQUt/N/USvGC6sZeASo4LgVCORc"
    "VNH4WXUGmStuYiTIa2gT5iDZM0Nk1DnVSapMwg5WU+syvCrJBiFErHUcaaVrFYqiqqq3UON0+dyhW6ZBsMtAl2D6yL2VMM0P34W9MjuDQkurQV"
    "uWfCJW6Pwm+414Nro0fX31yBCL3eAIfL5rZTSbx8qsh4McKLSzGhIMfzMIDOWA8w1KbijBYabubEWSuKM91cL87jrYkz/VdLnB3bGTLjLeK8yg"
    "cYGV3FXLb6qa7M88IsmPzEvyKTry47Z+mEi/ZSJ0IpIIqiqtBFg4WVpSs0CcX2yMvABtHSiwYHesEp0dP29Fx7muPYJhbkHL9RST4VUxqo4GbJ"
    "kg5/wLXSTfC1VJAQ9LQkvSCvN+Wx5qhqhW/QHyyvshXDGMorh2FWjKLsmmiDzsrGzTyPyB24ZOOq2qnnTsrdwUpR0gruY2Hqh1UzLySpMFODKq"
    "8/U0GD1Oc3VilnYZJVNc/7FRZ52RbnJYlW590Pc+Z1LXPA8neHep2FNizMP5kLYs5w1ZhEa8N0SCtZrVXNOKLroS5XsJaWly0WWsj9nIwFqm0Y"
    "zjIVuvC0zBwdxG9Bh1ib6jrBKwu1aFvNt60Yl29bK8p0waacyRubEpn+5ReeXJwIuUb8JIq3ZU00S7N0qzJ+Uo6JTJSJatayPLlmK7B91ZDsaF"
    "tDYiZTHb1qSHp5TOPRGIS81phy7dYMCTkiJKTpH2ULJg0JmbVCQjdVTVXVeiEVRVUUxVoV+KkOqVTJXxE062UzqKggyydDQ/LAkzRU6aQHDts3"
    "S0o6issOHoU/NFM6gee9pCo0s7pqIRJTDMTIslwZhSkCYY4oORI2hUSZqpApLtG5CqqQQD0TQYo0UQWuEAsV1LSCSoCO1xiaaQ0qXdWHSl7Hci"
    "dUmlNDQtGNUuvNexXDLtgGrpTPiwCcGGtHVcETZZDFxwapuz4yr143H7O5KTPZUZZcq8GgdlPLUTrH61yl7tvDOOTuluSpb5RiK7wDmr1hNt8D"
    "MXkUBMuFVmRnZJlVbmDZ3yw4CUn0jQcD4V9nWYqulw6tKYQYTSFk1BRCKODSDEoGjaHEbAolGOpvCCV6YygZNketNYaSJQ1L7s8ag0V7g1UO0N"
    "stY0WwcWnHC33I6Uq7xy+X+aHIRo1Nhb5RfxtjRZfkX/Auh/Lbu1S30KWW8xjNWtOu9PXL7J9Uz1M+VJSDIPmIRUIw+YQ4TrzRs3z7hEDBzHUc"
    "j11qZ2O0Dh8PSegq9xmKOyyXcjArvTO5iz99vULKB1Uh3zPl5wbPdcDRql0Pnqu64ihGLZyYa/ba4flEc2inrCY8Nx29HvbNtXu98FxXJmq97S"
    "VFV2RltIPnO3i+g+cNgucTZozlBsDzDenQmkKI0RRCRk0hZIvwfFNKBo2hxGwKJVuE55tSojeGkmFz1FpjKNnB8/cSnq+Y9u3D8wyC7OB5FTxX"
    "f37wXJ1o9eH5UFVrwnPR7PXvno9s2TZrwnPLNCyzXsgh1+71wvMxwPNxPXg+kCcJ3NzB8x0838HzhsBzZ8SMJsDzzejQmkKI0RRCRk0hZJvwfE"
    "NKBo2hxGwKJduE5xtSojeGkmFz1FpjKNnB8/cTnldP+zvYPRcQZAfPq+C59nOD5+pYU3W95uH2oTJW60HZXLPXDs/tiWMyoyY8H05MZtUbU67d"
    "a4XnwHSVv6/yVhLlMcDz3e75Dp7v4HmD4LkzYaNqp+F64fmmdGhNIcRoCiGjphCyPXi+MSWDxlBiNoWS7cHzjSnRG0PJsDlqrTGU7OD5+wjPV0"
    "379uF5BkF28LwKnus/O3huwA+rCc91+BnVg+dZs9cOzx0Tfuya8Ny0TGuk18vkkrV7vfB8BBBZrgvPbUXewfMdPN/B8ybtnk8mTYDnm9KhNYUQ"
    "oymEjJpCyDZ3zzekZNAYSsymULLN3fMNKdEbQ8mwOWqtMZTs4Pn7uXtePe3bh+cZBNnB8yp4PvjZpYZz1IlS83C7wpShUg8n5pq9/nfPk0wNNQ"
    "+3m7paL9Fqrt3rPdwuA0S26h1ulwGeGzt4voPnO3jerMPtptWMw+2b0KE1hRCjKYSMmkLIdg+3b0TJoDGUmE2hZLuH2zeiRG8MJcPmqLXGULKD"
    "5+/r4faqaX8H754LCLKD53l4/vr/AWLxTH8="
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
