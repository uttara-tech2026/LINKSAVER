"""
Link-collector bot – all logic: database, link detection, admin panel, upload handler.

How it works
  • ADMIN defines "link rules" (what kind of links the bot accepts):
        🌐 Starts with …   e.g. https://flezen.com/
        🏷 Domain          e.g. flezen.com  (also matches sub.flezen.com)
        ✈️ Any Telegram link (t.me / telegram.me / telegram.dog / tg://)
  • ANY user sends a message with links (or forwards a public-channel post).
    Every link is checked against the enabled rules:
        match      → saved to the database (Neon / PostgreSQL, or SQLite locally)
        no match   → rejected
        duplicate  → ignored (links are unique across all users)
  • Only admins can open the panel, change rules, browse / delete / export links.
"""
import csv
import io
import logging
import os
import re
import time
from datetime import datetime, timedelta, timezone
from html import escape
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
from zoneinfo import ZoneInfo

import aiosqlite
from aiogram import Bot, F, Router
from aiogram.exceptions import TelegramBadRequest
from aiogram.filters import Command, CommandStart, Filter
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    BufferedInputFile,
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)

log = logging.getLogger("features")

ADMIN_IDS = {
    int(x) for x in os.getenv("ADMIN_ID", "").replace(" ", "").split(",") if x.strip().isdigit()
}

TZ_NAME = os.getenv("TIMEZONE", "UTC")
try:
    TZ = ZoneInfo(TZ_NAME)
except Exception:
    TZ, TZ_NAME = timezone.utc, "UTC"

DEFAULTS = {
    "uploads_on": "1",      # 1 = users can upload links
    "reply_users": "1",     # 1 = bot answers users after an upload
    "show_rejected": "1",   # 1 = tell users which links were not accepted
    "notify_admin": "0",    # 1 = admins get a message for every new link
}

SETTING_LABELS = {
    "uploads_on": "📥 Accept uploads",
    "reply_users": "💬 Reply to users",
    "show_rejected": "🚫 Tell users about rejected links",
    "notify_admin": "🔔 Notify admins on new link",
}

TG_HOSTS = {"t.me", "telegram.me", "telegram.dog"}
MAX_URLS_PER_MESSAGE = 20
PAGE = 8

router = Router()

# ───────────────────────── Database ─────────────────────────
# DATABASE_URL examples:
#   postgresql://user:pass@ep-xxx.neon.tech/neondb?sslmode=require   (Neon / PostgreSQL)
#   sqlite:///links.db                                               (local file)
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
IS_PG = DATABASE_URL.startswith(("postgres://", "postgresql://", "postgresql+asyncpg://"))
SQLITE_PATH = "links.db"

if IS_PG:
    DATABASE_URL = DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://", 1)
    # Neon adds channel_binding=require, which asyncpg does not understand
    _u = urlsplit(DATABASE_URL)
    _q = [(k, v) for k, v in parse_qsl(_u.query) if k != "channel_binding"]
    DATABASE_URL = urlunsplit(_u._replace(query=urlencode(_q)))
else:
    _p = DATABASE_URL
    for _prefix in ("sqlite+aiosqlite:///", "sqlite:///"):
        if _p.startswith(_prefix):
            _p = _p[len(_prefix):]
            break
    SQLITE_PATH = _p or "links.db"

_pool = None  # asyncpg pool (PostgreSQL only)


def _pg_sql(sql: str) -> str:
    """Write SQL with ? placeholders; convert to $1, $2 … for PostgreSQL."""
    out, n = [], 0
    for ch in sql:
        if ch == "?":
            n += 1
            out.append(f"${n}")
        else:
            out.append(ch)
    return "".join(out)


def _rowcount(status) -> int:
    try:
        return int(str(status).split()[-1])
    except (ValueError, IndexError):
        return 0


async def db_execute(sql: str, *args) -> int:
    if IS_PG:
        return _rowcount(await _pool.execute(_pg_sql(sql), *args))
    async with aiosqlite.connect(SQLITE_PATH) as db:
        cur = await db.execute(sql, args)
        await db.commit()
        return cur.rowcount


async def db_insert_id(sql: str, *args) -> int:
    if IS_PG:
        return int(await _pool.fetchval(_pg_sql(sql) + " RETURNING id", *args))
    async with aiosqlite.connect(SQLITE_PATH) as db:
        cur = await db.execute(sql, args)
        await db.commit()
        return cur.lastrowid


async def db_fetchall(sql: str, *args) -> list[dict]:
    if IS_PG:
        return [dict(r) for r in await _pool.fetch(_pg_sql(sql), *args)]
    async with aiosqlite.connect(SQLITE_PATH) as db:
        db.row_factory = aiosqlite.Row
        cur = await db.execute(sql, args)
        return [dict(r) for r in await cur.fetchall()]


async def db_fetchone(sql: str, *args) -> dict | None:
    rows = await db_fetchall(sql, *args)
    return rows[0] if rows else None


async def init_db():
    global _pool
    if IS_PG:
        import asyncpg
        _pool = await asyncpg.create_pool(
            DATABASE_URL, min_size=1, max_size=5,
            statement_cache_size=0,                 # safe with Neon's pooled connections
            max_inactive_connection_lifetime=60,    # drop idle connections before Neon suspends them
        )
        pk, big, real = "BIGSERIAL PRIMARY KEY", "BIGINT", "DOUBLE PRECISION"
        log.info("Using PostgreSQL database")
    else:
        pk, big, real = "INTEGER PRIMARY KEY AUTOINCREMENT", "INTEGER", "REAL"
        await db_execute("PRAGMA journal_mode=WAL")
        log.info("Using SQLite database at %s", SQLITE_PATH)

    await db_execute("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
    await db_execute(
        f"""CREATE TABLE IF NOT EXISTS link_rules (
            id {pk},
            kind TEXT NOT NULL,
            pattern TEXT NOT NULL,
            enabled INTEGER NOT NULL DEFAULT 1,
            created_at {real} NOT NULL
        )"""
    )
    await db_execute(
        f"""CREATE TABLE IF NOT EXISTS links (
            id {pk},
            url TEXT NOT NULL,
            norm TEXT NOT NULL UNIQUE,
            rule_id {big},
            rule_label TEXT NOT NULL DEFAULT '',
            user_id {big} NOT NULL,
            username TEXT,
            full_name TEXT,
            created_at {real} NOT NULL
        )"""
    )
    await db_execute("CREATE INDEX IF NOT EXISTS idx_links_rule ON links(rule_id)")
    await db_execute("CREATE INDEX IF NOT EXISTS idx_links_time ON links(created_at)")
    await db_execute("CREATE INDEX IF NOT EXISTS idx_links_user ON links(user_id)")

    # Result columns, filled in by the click.py automation after it has opened each link.
    for col, typ in (("status", "TEXT"), ("media_name", "TEXT"), ("views", "TEXT"),
                     ("uploaded", "TEXT"), ("processed_at", real), ("checks", "INTEGER")):
        try:
            await db_execute(f"ALTER TABLE links ADD COLUMN {'IF NOT EXISTS ' if IS_PG else ''}{col} {typ}")
        except Exception:
            pass  # SQLite: the column already exists

    # One row per check, so a link that is checked many times a day keeps its whole history.
    await db_execute(
        f"""CREATE TABLE IF NOT EXISTS link_checks (
            id {pk},
            link_id {big} NOT NULL,
            checked_at {real} NOT NULL,
            status TEXT NOT NULL,
            media_name TEXT,
            views TEXT,
            uploaded TEXT,
            attempts INTEGER,
            seconds {real},
            note TEXT
        )"""
    )
    await db_execute("CREATE INDEX IF NOT EXISTS idx_checks_link ON link_checks(link_id, checked_at)")
    await db_execute("CREATE INDEX IF NOT EXISTS idx_checks_time ON link_checks(checked_at)")


async def close_db():
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


# ───────────────────────── Settings ─────────────────────────
async def get_setting(key: str) -> str:
    row = await db_fetchone("SELECT value FROM settings WHERE key=?", key)
    return row["value"] if row else DEFAULTS.get(key, "")


async def set_setting(key: str, value: str):
    await db_execute(
        "INSERT INTO settings (key, value) VALUES (?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value=excluded.value", key, value,
    )


async def flag(key: str) -> bool:
    return (await get_setting(key)) == "1"


# ───────────────────────── Link detection ─────────────────────────
URL_RE = re.compile(
    r"(?i)(?:\b(?:https?|tg)://|\b(?:t\.me|telegram\.me|telegram\.dog)/)[^\s<>\"']+"
)
_SCHEME_RE = re.compile(r"^[a-z][a-z0-9+.-]*://", re.I)


def _clean(u: str) -> str:
    u = u.strip().rstrip(".,;:!?)]}>'\"»")
    if u and not _SCHEME_RE.match(u):
        u = "https://" + u
    return u


def extract_urls(message: Message) -> list[str]:
    """All links in a message: text, captions, hidden (text_link) links, forwarded channel posts."""
    found: list[str] = []
    for text, ents in ((message.text, message.entities), (message.caption, message.caption_entities)):
        if not text:
            continue
        for e in ents or []:
            if e.type == "text_link" and e.url:
                found.append(e.url)
            elif e.type == "url":
                found.append(e.extract_from(text))
        found += URL_RE.findall(text)
    fo = message.forward_origin
    if fo is not None and getattr(fo, "type", None) == "channel":
        uname_ = getattr(fo.chat, "username", None)
        if uname_:
            found.append(f"https://t.me/{uname_}/{fo.message_id}")

    out, seen = [], set()
    for raw in found:
        u = _clean(raw)
        try:
            n = normalize(u)
        except ValueError:
            continue
        if u and n not in seen:
            seen.add(n)
            out.append(u)
    return out[:MAX_URLS_PER_MESSAGE]


def normalize(url: str) -> str:
    """Canonical form used for duplicate detection (case/www/http/fragment/trailing slash)."""
    sp = urlsplit(url)
    scheme = sp.scheme.lower()
    if scheme in ("http", "https"):
        host = (sp.hostname or "").lower()
        if host.startswith("www."):
            host = host[4:]
        netloc = host + (f":{sp.port}" if sp.port else "")
        return f"https://{netloc}{sp.path.rstrip('/')}" + (f"?{sp.query}" if sp.query else "")
    return urlunsplit((scheme, sp.netloc, sp.path, sp.query, "")).rstrip("/")


def _bare(u: str) -> str:
    u = re.sub(r"^[a-z][a-z0-9+.-]*://", "", u.strip().lower())
    return u[4:] if u.startswith("www.") else u


def rule_matches(rule: dict, url: str) -> bool:
    try:
        sp = urlsplit(url)
    except ValueError:
        return False
    host = (sp.hostname or "").lower()
    if host.startswith("www."):
        host = host[4:]
    kind = rule["kind"]
    if kind == "telegram":
        return sp.scheme.lower() == "tg" or host in TG_HOSTS
    if kind == "domain":
        d = rule["pattern"]
        return host == d or host.endswith("." + d)
    if kind == "prefix":
        p, u = _bare(rule["pattern"]), _bare(url)
        if not p or not u.startswith(p):
            return False
        if len(u) == len(p) or "/" in p:
            return True
        return u[len(p)] in "/?#"   # "flezen.com" must not match "flezen.com.evil.org"
    return False


def match_rule(rules: list[dict], url: str) -> dict | None:
    for r in rules:
        if r["enabled"] and rule_matches(r, url):
            return r
    return None


def parse_pattern(kind: str, raw: str) -> str | None:
    """Validate what the admin typed. Returns the pattern to store, or None if invalid."""
    raw = (raw or "").strip()
    if not raw or re.search(r"\s", raw) or len(raw) > 200:
        return None
    try:
        if kind == "domain":
            host = urlsplit(raw if "://" in raw else "//" + raw).hostname
            if not host or "." not in host:
                return None
            host = host.lower()
            return host[4:] if host.startswith("www.") else host
        if kind == "prefix":
            if "://" not in raw:
                raw = "https://" + raw
            sp = urlsplit(raw)
            if sp.scheme.lower() == "tg":
                return raw
            if sp.scheme.lower() not in ("http", "https") or "." not in (sp.hostname or ""):
                return None
            return raw
    except ValueError:
        return None
    return None


# ───────────────────────── Rules (DB) ─────────────────────────
async def rule_all() -> list[dict]:
    return await db_fetchall("SELECT * FROM link_rules ORDER BY id")


async def rule_get(rid: int) -> dict | None:
    return await db_fetchone("SELECT * FROM link_rules WHERE id=?", rid)


async def rule_add(kind: str, pattern: str) -> int | None:
    if await db_fetchone("SELECT id FROM link_rules WHERE kind=? AND pattern=?", kind, pattern):
        return None
    return await db_insert_id(
        "INSERT INTO link_rules (kind, pattern, enabled, created_at) VALUES (?, ?, 1, ?)",
        kind, pattern, time.time(),
    )


def rule_label(r: dict) -> str:
    if r["kind"] == "telegram":
        return "Telegram links"
    return r["pattern"]


def rule_desc(r: dict) -> str:
    if r["kind"] == "telegram":
        return "Any Telegram link (t.me, telegram.me, telegram.dog, tg://)"
    if r["kind"] == "domain":
        return f"Domain {r['pattern']} (and its subdomains)"
    return f"Starts with {r['pattern']}"


async def accepted_text() -> str:
    rules = [r for r in await rule_all() if r["enabled"]]
    if not rules:
        return ""
    return "\n".join(f"• {escape(rule_desc(r))}" for r in rules)


# ───────────────────────── Helpers ─────────────────────────
def short(s: str, n: int) -> str:
    return s if len(s) <= n else s[: n - 1] + "…"


def fmt_ts(ts) -> str:
    return datetime.fromtimestamp(float(ts), TZ).strftime("%d %b %Y %H:%M")


def person(username, full_name, uid) -> str:
    name = escape(full_name or "—")
    at = f" (@{escape(username)})" if username else ""
    return f"{name}{at} · <code>{uid}</code>"


STATUS_ICON = {"done": "✅", "failed": "❌"}   # anything else = still waiting (⏳)


def views_num(s) -> int | None:
    """'1,234' / '1.2K' / '3M' -> a number, so two checks can be compared."""
    m = re.match(r"\s*(\d[\d.,]*)\s*([KMB]?)", str(s or ""), re.I)
    if not m:
        return None
    num, suffix = m.group(1), m.group(2).upper()
    try:
        if suffix:
            return int(float(num.replace(",", "")) * {"K": 1e3, "M": 1e6, "B": 1e9}[suffix])
        return int(re.sub(r"[.,]", "", num))
    except ValueError:
        return None


def ago(ts) -> str:
    sec = max(0, int(time.time() - float(ts)))
    if sec < 90:
        return "just now"
    if sec < 5400:
        return f"{sec // 60} min ago"
    if sec < 172800:
        return f"{sec // 3600} h ago"
    return f"{sec // 86400} days ago"


def pct(ok, total) -> str:
    return f"{round(100 * ok / total)}%" if total else "—"


def result_text(r: dict) -> str:
    """Latest result of the click.py automation for one link (shown in the link details)."""
    st, n = r.get("status"), r.get("checks") or 0
    when = f"\n🕒 Last check: {fmt_ts(r['processed_at'])} ({ago(r['processed_at'])})" if r.get("processed_at") else ""
    count = f"\n🔁 Checks so far: <b>{n}</b>" if n else ""
    if st == "done":
        return (f"\n✅ <b>Working</b> – the last check succeeded\n📄 Name: {escape(r.get('media_name') or '—')}\n"
                f"👁 Views: {escape(r.get('views') or '—')}\n📅 Uploaded: {escape(r.get('uploaded') or '—')}{when}{count}")
    if st == "failed":
        known = ""
        if r.get("media_name") or r.get("views"):
            known = f"\nLast known: {escape(r.get('media_name') or '—')} · {escape(r.get('views') or '—')} views"
        return f"\n❌ <b>Failing</b> – the last check failed{when}{count}{known}"
    return "\n⏳ <b>Never checked yet</b>"


def time_windows():
    now = datetime.now(TZ)
    t0 = now.replace(hour=0, minute=0, second=0, microsecond=0)
    end = now.timestamp() + 1
    return [
        ("Today", t0.timestamp(), end),
        ("Yesterday", (t0 - timedelta(days=1)).timestamp(), t0.timestamp()),
        ("Last 7 days", (t0 - timedelta(days=6)).timestamp(), end),
        ("All time", 0.0, 4e9),
    ]


# ───────────────────────── User upload handler ─────────────────────────
async def save_link(url: str, rule: dict, user) -> bool:
    n = await db_execute(
        "INSERT INTO links (url, norm, rule_id, rule_label, user_id, username, full_name, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(norm) DO NOTHING",
        url, normalize(url), rule["id"], rule_label(rule),
        user.id, user.username, user.full_name, time.time(),
    )
    return n == 1


async def process_upload(message: Message, bot: Bot):
    user = message.from_user
    is_admin = user.id in ADMIN_IDS
    reply = await flag("reply_users")

    urls = extract_urls(message)
    if not urls:
        if reply:
            acc = await accepted_text()
            await message.answer(
                "🔎 I couldn't find a link in your message.\n\n"
                + (f"Send me a link from:\n{acc}" if acc else "No link types are accepted yet.")
            )
        return

    if not is_admin and not await flag("uploads_on"):
        if reply:
            await message.answer("⏸ Uploads are paused right now. Please try again later.")
        return

    rules = await rule_all()
    if not any(r["enabled"] for r in rules):
        if reply:
            await message.answer("⚙️ The admin hasn't chosen which links to accept yet.")
        return

    saved, dupes, rejected = [], [], []
    for u in urls:
        rule = match_rule(rules, u)
        if rule is None:
            rejected.append(u)
        elif await save_link(u, rule, user):
            saved.append((u, rule))
        else:
            dupes.append(u)

    log.info("Upload user=%s saved=%d dup=%d rejected=%d", user.id, len(saved), len(dupes), len(rejected))

    if saved and await flag("notify_admin"):
        for aid in ADMIN_IDS:
            if aid == user.id:
                continue
            try:
                lines = "\n".join(f"<code>{escape(short(u, 150))}</code> · {escape(rule_label(r))}" for u, r in saved[:5])
                await bot.send_message(aid, f"🆕 <b>{len(saved)} new link(s)</b> from {person(user.username, user.full_name, user.id)}\n{lines}")
            except Exception:
                log.debug("Could not notify admin %s", aid)

    if not reply:
        return

    parts = []
    if saved:
        parts.append(f"✅ <b>Saved {len(saved)}</b>")
    if dupes:
        parts.append(f"♻️ Already saved: {len(dupes)}")
    if rejected and await flag("show_rejected"):
        acc = await accepted_text()
        parts.append(f"🚫 <b>Not accepted: {len(rejected)}</b>\n"
                     + "\n".join(f"<code>{escape(short(u, 80))}</code>" for u in rejected[:3])
                     + (f"\n\nAccepted links:\n{acc}" if acc else ""))
    elif rejected:
        parts.append(f"🚫 Not accepted: {len(rejected)}")
    await message.answer("\n".join(parts))


# ───────────────────────── Admin UI helpers ─────────────────────────
class IsAdmin(Filter):
    async def __call__(self, event: Message | CallbackQuery) -> bool:
        return bool(event.from_user and event.from_user.id in ADMIN_IDS)


class Form(StatesGroup):
    rule_value = State()
    test_link = State()


def btn(text: str, data: str) -> InlineKeyboardButton:
    return InlineKeyboardButton(text=text, callback_data=data)


def kb_of(*rows) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[list(r) for r in rows])


HOME_BTN = btn("⬅️ Back", "home")


async def edit(cb: CallbackQuery, text: str, kb: InlineKeyboardMarkup):
    try:
        await cb.message.edit_text(text, reply_markup=kb)
    except TelegramBadRequest as e:
        if "not modified" not in str(e).lower():
            raise


# ───────────────────────── Home panel ─────────────────────────
async def panel() -> tuple[str, InlineKeyboardMarkup]:
    total = (await db_fetchone("SELECT COUNT(*) c FROM links"))["c"]
    today = (await db_fetchone("SELECT COUNT(*) c FROM links WHERE created_at>=?", time_windows()[0][1]))["c"]
    rules = await rule_all()
    on = sum(1 for r in rules if r["enabled"])
    uploads = "🟢 open" if await flag("uploads_on") else "⏸ paused"
    done = (await db_fetchone("SELECT COUNT(*) c FROM links WHERE status=?", "done"))["c"]
    failed = (await db_fetchone("SELECT COUNT(*) c FROM links WHERE status=?", "failed"))["c"]
    last = (await db_fetchone("SELECT MAX(checked_at) t FROM link_checks"))["t"]
    last_line = f"<b>{fmt_ts(last)}</b> ({ago(last)})" if last else "never"
    text = (
        "<b>🔗 Link Collector – admin panel</b>\n\n"
        f"📚 Saved links: <b>{total}</b> (today <b>{today}</b>)\n"
        f"🔍 Links now: ✅ <b>{done}</b> working · ❌ <b>{failed}</b> failing · ⏳ <b>{total - done - failed}</b> never checked\n"
        f"🕒 Last check: {last_line}\n"
        f"🧩 Rules: <b>{on}</b> active / {len(rules)} total\n"
        f"📥 Uploads: {uploads}\n\n"
        + ("<b>Accepted links</b>\n" + (await accepted_text()) if on else "⚠️ No active rule yet – add one in <b>Link rules</b>.")
    )
    kb = kb_of(
        [btn("🧩 Link rules", "r:menu"), btn("📚 Saved links", "l:menu")],
        [btn("🔍 Check status", "c:menu")],
        [btn("📊 Stats", "s:menu"), btn("⚙️ Settings", "cfg:menu")],
        [btn("🔄 Refresh", "home")],
    )
    return text, kb


async def show_panel(target: Message | CallbackQuery):
    text, kb = await panel()
    if isinstance(target, CallbackQuery):
        await edit(target, text, kb)
    else:
        await target.answer(text, reply_markup=kb)


@router.message(CommandStart(), IsAdmin(), F.chat.type == "private")
@router.message(Command("panel"), IsAdmin(), F.chat.type == "private")
async def cmd_start(message: Message, state: FSMContext):
    await state.clear()
    await show_panel(message)


@router.message(Command("cancel"), IsAdmin())
async def cmd_cancel(message: Message, state: FSMContext):
    await state.clear()
    await message.answer("❎ Cancelled.")
    await show_panel(message)


@router.message(CommandStart(), F.chat.type == "private")
async def cmd_start_user(message: Message):
    acc = await accepted_text()
    await message.answer(
        "👋 Hi! Send me a link and I'll save it for you.\n\n"
        + (f"<b>Accepted links:</b>\n{acc}" if acc else "Nothing is accepted yet – please check back later.")
    )


@router.callback_query(F.data == "home", IsAdmin())
async def cb_home(cb: CallbackQuery, state: FSMContext):
    await state.clear()
    await show_panel(cb)
    await cb.answer()


@router.callback_query(F.data == "noop")
async def cb_noop(cb: CallbackQuery):
    await cb.answer()


# ───────────────────────── Link rules ─────────────────────────
async def rules_view() -> tuple[str, InlineKeyboardMarkup]:
    rules = await rule_all()
    counts = {r["rule_id"]: r["c"] for r in await db_fetchall("SELECT rule_id, COUNT(*) c FROM links GROUP BY rule_id")}
    text = (
        "<b>🧩 Link rules</b>\n\n"
        "Users can only upload links that match an <b>enabled</b> rule.\n"
        "🟢 enabled · ⚪ disabled"
        + ("" if rules else "\n\n<i>No rules yet.</i>")
    )
    rows = [[btn(f"{'🟢' if r['enabled'] else '⚪'} {short(rule_label(r), 30)} · {counts.get(r['id'], 0)}", f"r:open:{r['id']}")]
            for r in rules]
    rows.append([btn("➕ Add rule", "r:add"), btn("🧪 Test a link", "r:test")])
    rows.append([HOME_BTN])
    return text, InlineKeyboardMarkup(inline_keyboard=rows)


@router.callback_query(F.data == "r:menu", IsAdmin())
async def cb_r_menu(cb: CallbackQuery, state: FSMContext):
    await state.clear()
    text, kb = await rules_view()
    await edit(cb, text, kb)
    await cb.answer()


@router.callback_query(F.data == "r:add", IsAdmin())
async def cb_r_add(cb: CallbackQuery):
    await edit(
        cb,
        "<b>➕ New rule – what kind of link?</b>\n\n"
        "🌐 <b>Starts with</b> – the link must begin with text you choose, e.g. <code>https://flezen.com/</code>\n"
        "🏷 <b>Domain</b> – any link on a site, e.g. <code>flezen.com</code> (subdomains too)\n"
        "✈️ <b>Any Telegram link</b> – t.me, telegram.me, tg://",
        kb_of(
            [btn("🌐 Starts with…", "r:k:prefix")],
            [btn("🏷 Domain…", "r:k:domain")],
            [btn("✈️ Any Telegram link", "r:k:telegram")],
            [btn("⬅️ Back", "r:menu")],
        ),
    )
    await cb.answer()


@router.callback_query(F.data.startswith("r:k:"), IsAdmin())
async def cb_r_kind(cb: CallbackQuery, state: FSMContext):
    kind = cb.data.split(":")[2]
    if kind == "telegram":
        rid = await rule_add("telegram", "telegram")
        text, kb = await rules_view()
        await edit(cb, ("✅ Rule added.\n\n" if rid else "ℹ️ That rule already exists.\n\n") + text, kb)
        return await cb.answer()
    if kind not in ("prefix", "domain"):
        return await cb.answer()
    await state.set_state(Form.rule_value)
    await state.update_data(kind=kind)
    ask = ("Send the text links must <b>start with</b>.\nExample: <code>https://flezen.com/</code>"
           if kind == "prefix" else
           "Send the <b>domain</b>.\nExample: <code>flezen.com</code>")
    await edit(cb, f"{ask}\n\n/cancel to abort.", kb_of([btn("⬅️ Back", "r:menu")]))
    await cb.answer()


@router.message(Form.rule_value, IsAdmin())
async def msg_rule_value(message: Message, state: FSMContext):
    data = await state.get_data()
    kind = data.get("kind", "prefix")
    pattern = parse_pattern(kind, message.text or "")
    if not pattern:
        await message.answer("⚠️ That doesn't look valid (no spaces, must be a real site). Try again or /cancel.")
        return
    rid = await rule_add(kind, pattern)
    await state.clear()
    text, kb = await rules_view()
    await message.answer(("✅ Rule added.\n\n" if rid else "ℹ️ That rule already exists.\n\n") + text, reply_markup=kb)


@router.callback_query(F.data == "r:test", IsAdmin())
async def cb_r_test(cb: CallbackQuery, state: FSMContext):
    await state.set_state(Form.test_link)
    await edit(cb, "🧪 Send a link and I'll tell you whether the current rules would accept it.\n\n/cancel to abort.",
               kb_of([btn("⬅️ Back", "r:menu")]))
    await cb.answer()


@router.message(Form.test_link, IsAdmin())
async def msg_test_link(message: Message, state: FSMContext):
    urls = extract_urls(message)
    if not urls:
        await message.answer("🔎 No link found. Send a link or /cancel.")
        return
    await state.clear()
    rule = match_rule(await rule_all(), urls[0])
    res = (f"✅ <b>Accepted</b> – matches: {escape(rule_desc(rule))}" if rule else "🚫 <b>Rejected</b> – no enabled rule matches.")
    text, kb = await rules_view()
    await message.answer(f"<code>{escape(short(urls[0], 200))}</code>\n{res}\n\n{text}", reply_markup=kb)


@router.callback_query(F.data.startswith("r:open:"), IsAdmin())
async def cb_r_open(cb: CallbackQuery):
    rid = int(cb.data.split(":")[2])
    r = await rule_get(rid)
    if not r:
        return await cb.answer("Rule not found.", show_alert=True)
    n = (await db_fetchone("SELECT COUNT(*) c FROM links WHERE rule_id=?", rid))["c"]
    await edit(
        cb,
        f"<b>🧩 Rule #{rid}</b>\n\n{escape(rule_desc(r))}\n\n"
        f"Status: {'🟢 enabled' if r['enabled'] else '⚪ disabled'}\n"
        f"Links saved with this rule: <b>{n}</b>",
        kb_of(
            [btn("⏸ Disable" if r["enabled"] else "▶️ Enable", f"r:tog:{rid}")],
            [btn("🗑 Delete rule", f"r:del:{rid}")],
            [btn("⬅️ Back", "r:menu")],
        ),
    )
    await cb.answer()


@router.callback_query(F.data.startswith("r:tog:"), IsAdmin())
async def cb_r_tog(cb: CallbackQuery):
    rid = int(cb.data.split(":")[2])
    r = await rule_get(rid)
    if r:
        await db_execute("UPDATE link_rules SET enabled=? WHERE id=?", 0 if r["enabled"] else 1, rid)
    cb.data = f"r:open:{rid}"
    await cb_r_open(cb)


@router.callback_query(F.data.startswith("r:del:"), IsAdmin())
async def cb_r_del(cb: CallbackQuery):
    rid = int(cb.data.split(":")[2])
    await edit(
        cb,
        "🗑 <b>Delete this rule?</b>\nLinks already saved are <b>kept</b>; users just can't upload new links of this type.",
        kb_of([btn("✅ Yes, delete", f"r:delyes:{rid}"), btn("❌ No", f"r:open:{rid}")]),
    )
    await cb.answer()


@router.callback_query(F.data.startswith("r:delyes:"), IsAdmin())
async def cb_r_delyes(cb: CallbackQuery):
    await db_execute("DELETE FROM link_rules WHERE id=?", int(cb.data.split(":")[2]))
    text, kb = await rules_view()
    await edit(cb, "🗑 Rule deleted.\n\n" + text, kb)
    await cb.answer()


# ───────────────────────── Saved links ─────────────────────────
async def links_menu_view() -> tuple[str, InlineKeyboardMarkup]:
    total = (await db_fetchone("SELECT COUNT(*) c FROM links"))["c"]
    by = await db_fetchall(
        "SELECT rule_id, MAX(rule_label) label, COUNT(*) c FROM links GROUP BY rule_id ORDER BY c DESC"
    )
    rows = [[btn(f"📚 All links · {total}", "l:list:0:0")]]
    for b in by[:20]:
        if b["rule_id"] is not None:
            rows.append([btn(f"{short(b['label'], 32)} · {b['c']}", f"l:list:{b['rule_id']}:0")])
    rows.append([btn("📤 Export all (CSV)", "l:export:0")])
    rows.append([HOME_BTN])
    return "<b>📚 Saved links</b>\nPick a group to browse.", InlineKeyboardMarkup(inline_keyboard=rows)


@router.callback_query(F.data == "l:menu", IsAdmin())
async def cb_l_menu(cb: CallbackQuery):
    text, kb = await links_menu_view()
    await edit(cb, text, kb)
    await cb.answer()


async def list_view(rid: int, page: int) -> tuple[str, InlineKeyboardMarkup]:
    where, args = ("WHERE rule_id=?", [rid]) if rid else ("", [])
    total = (await db_fetchone(f"SELECT COUNT(*) c FROM links {where}", *args))["c"]
    pages = max(1, (total + PAGE - 1) // PAGE)
    page = min(max(page, 0), pages - 1)
    rows_ = await db_fetchall(
        f"SELECT id, url, status FROM links {where} ORDER BY id DESC LIMIT ? OFFSET ?", *args, PAGE, page * PAGE
    )
    rows = [[btn(f"{STATUS_ICON.get(r['status'], '⏳')} #{r['id']} {short(_bare(r['url']), 34)}",
                 f"l:open:{r['id']}:{rid}:{page}")] for r in rows_]
    nav = []
    if page > 0:
        nav.append(btn("◀️", f"l:list:{rid}:{page - 1}"))
    nav.append(btn(f"{page + 1}/{pages}", "noop"))
    if page < pages - 1:
        nav.append(btn("▶️", f"l:list:{rid}:{page + 1}"))
    rows.append(nav)
    rows.append([btn("📤 Export CSV", f"l:export:{rid}"), btn("⬅️ Back", "l:menu")])
    title = "All links" if not rid else "Links of this rule"
    return f"<b>📚 {title}</b> · {total} total" + ("" if total else "\n\n<i>Nothing saved yet.</i>"), InlineKeyboardMarkup(inline_keyboard=rows)


@router.callback_query(F.data.startswith("l:list:"), IsAdmin())
async def cb_l_list(cb: CallbackQuery):
    _, _, rid, page = cb.data.split(":")
    text, kb = await list_view(int(rid), int(page))
    await edit(cb, text, kb)
    await cb.answer()


@router.callback_query(F.data.startswith("l:open:"), IsAdmin())
async def cb_l_open(cb: CallbackQuery):
    _, _, lid, rid, page = cb.data.split(":")
    r = await db_fetchone("SELECT * FROM links WHERE id=?", int(lid))
    if not r:
        return await cb.answer("Link not found.", show_alert=True)
    await edit(
        cb,
        f"<b>🔗 Link #{r['id']}</b>\n<code>{escape(r['url'])}</code>\n\n"
        f"🧩 Rule: {escape(r['rule_label'] or '—')}\n"
        f"👤 From: {person(r['username'], r['full_name'], r['user_id'])}\n"
        f"🕒 Saved: {fmt_ts(r['created_at'])}\n" + result_text(r) + await history_text(int(lid)),
        kb_of([btn("🗑 Delete", f"l:del:{lid}:{rid}:{page}")], [btn("⬅️ Back to list", f"l:list:{rid}:{page}")]),
    )
    await cb.answer()


@router.callback_query(F.data.startswith("l:del:"), IsAdmin())
async def cb_l_del(cb: CallbackQuery):
    _, _, lid, rid, page = cb.data.split(":")
    await db_execute("DELETE FROM link_checks WHERE link_id=?", int(lid))
    await db_execute("DELETE FROM links WHERE id=?", int(lid))
    text, kb = await list_view(int(rid), int(page))
    await edit(cb, "🗑 Link deleted.\n\n" + text, kb)
    await cb.answer()


@router.callback_query(F.data.startswith("l:export:"), IsAdmin())
async def cb_l_export(cb: CallbackQuery):
    rid = int(cb.data.split(":")[2])
    where, args = ("WHERE rule_id=?", [rid]) if rid else ("", [])
    rows = await db_fetchall(f"SELECT * FROM links {where} ORDER BY id", *args)
    if not rows:
        return await cb.answer("Nothing to export.", show_alert=True)
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["id", "url", "rule", "user_id", "username", "full_name", "saved_at",
                "status", "name", "views", "uploaded"])
    for r in rows:
        w.writerow([r["id"], r["url"], r["rule_label"], r["user_id"], r["username"] or "", r["full_name"] or "",
                    fmt_ts(r["created_at"]), r.get("status") or "", r.get("media_name") or "",
                    r.get("views") or "", r.get("uploaded") or ""])
    data = buf.getvalue().encode("utf-8-sig")
    await cb.message.answer_document(BufferedInputFile(data, filename="links.csv"), caption=f"📤 {len(rows)} links")
    await cb.answer()


# ───────────────────────── Stats ─────────────────────────
@router.callback_query(F.data == "s:menu", IsAdmin())
async def cb_stats(cb: CallbackQuery):
    lines = ["<b>📊 Stats</b>", f"<i>Timezone: {escape(TZ_NAME)}</i>", ""]
    for name, t0, t1 in time_windows():
        c = (await db_fetchone("SELECT COUNT(*) c FROM links WHERE created_at>=? AND created_at<?", t0, t1))["c"]
        lines.append(f"• {name}: <b>{c}</b>")
    uniq = (await db_fetchone("SELECT COUNT(DISTINCT user_id) c FROM links"))["c"]
    lines += ["", f"👥 Unique uploaders: <b>{uniq}</b>"]
    top = await db_fetchall(
        "SELECT user_id, MAX(full_name) n, MAX(username) u, COUNT(*) c FROM links GROUP BY user_id ORDER BY c DESC LIMIT 5"
    )
    if top:
        lines += ["", "<b>🏆 Top uploaders</b>"]
        lines += [f"{i}. {person(t['u'], t['n'], t['user_id'])} — <b>{t['c']}</b>" for i, t in enumerate(top, 1)]
    await edit(cb, "\n".join(lines), kb_of([btn("🔄 Refresh", "s:menu")], [HOME_BTN]))
    await cb.answer()


# ───────────────────────── Check status (history of the click.py automation) ─────────────────────────
RECENT = 10


async def history_text(lid: int) -> str:
    """Last checks of one link, with how its views changed since the check before."""
    rows = await db_fetchall("SELECT * FROM link_checks WHERE link_id=? ORDER BY checked_at DESC, id DESC LIMIT 6", lid)
    if not rows:
        return ""
    s = await db_fetchone(
        "SELECT COUNT(*) c, SUM(CASE WHEN status='done' THEN 1 ELSE 0 END) ok FROM link_checks WHERE link_id=?", lid)
    total, ok = s["c"] or 0, s["ok"] or 0
    out = [f"\n\n<b>🔍 Check history</b> · {total} checks (✅ {ok} · ❌ {total - ok})"]
    for i, r in enumerate(rows[:5]):
        if r["status"] == "done":
            older = next((x for x in rows[i + 1:] if x["status"] == "done"), None)
            a, b = views_num(r["views"]), (views_num(older["views"]) if older else None)
            delta = f" ({a - b:+,})" if a is not None and b is not None and a != b else ""
            out.append(f"✅ {fmt_ts(r['checked_at'])} · 👁 {escape(r['views'] or '—')}{delta}")
        else:
            out.append(f"❌ {fmt_ts(r['checked_at'])} · {escape(short(r['note'] or 'failed', 60))}")
    return "\n".join(out)


async def checks_view() -> tuple[str, InlineKeyboardMarkup]:
    total = (await db_fetchone("SELECT COUNT(*) c FROM links"))["c"]
    ok = (await db_fetchone("SELECT COUNT(*) c FROM links WHERE status='done'"))["c"]
    bad = (await db_fetchone("SELECT COUNT(*) c FROM links WHERE status='failed'"))["c"]
    last = (await db_fetchone("SELECT MAX(checked_at) t FROM link_checks"))["t"]
    lines = ["<b>🔍 Check status</b>", f"<i>Timezone: {escape(TZ_NAME)}</i>", ""]
    lines.append(f"🕒 Last check: <b>{fmt_ts(last)}</b> ({ago(last)})" if last else "🕒 No check has run yet.")
    lines += ["", "<b>Links right now</b> (result of their latest check)",
              f"✅ Working: <b>{ok}</b>", f"❌ Failing: <b>{bad}</b>", f"⏳ Never checked: <b>{total - ok - bad}</b>",
              "", "<b>Checks done</b>"]
    for name, t0, t1 in time_windows():
        r = await db_fetchone(
            "SELECT COUNT(*) c, SUM(CASE WHEN status='done' THEN 1 ELSE 0 END) ok, "
            "COUNT(DISTINCT link_id) n, AVG(seconds) s FROM link_checks WHERE checked_at>=? AND checked_at<?", t0, t1)
        c, okc = r["c"] or 0, r["ok"] or 0
        took = f" · ⏱ {int(r['s'])}s each" if r["s"] else ""
        lines.append(f"• {name}: <b>{c}</b> on {r['n']} links · ✅ {okc} · ❌ {c - okc} · {pct(okc, c)}{took}")
    kb = kb_of(
        [btn("📅 Daily history", "c:days"), btn("🕒 Recent checks", "c:recent:0")],
        [btn("❌ Failing links", "c:fail:0")],
        [btn("🔄 Refresh", "c:menu")],
        [HOME_BTN],
    )
    return "\n".join(lines), kb


async def days_view() -> tuple[str, InlineKeyboardMarkup]:
    midnight = datetime.now(TZ).replace(hour=0, minute=0, second=0, microsecond=0)
    since = (midnight - timedelta(days=13)).timestamp()
    rows = await db_fetchall(
        "SELECT checked_at, status, link_id FROM link_checks WHERE checked_at>=? ORDER BY checked_at DESC LIMIT 50000", since)
    days: dict = {}
    for r in rows:
        t = datetime.fromtimestamp(float(r["checked_at"]), TZ)
        d = days.setdefault(t.date(), {"n": 0, "ok": 0, "links": set(), "first": t, "last": t})
        d["n"] += 1
        d["ok"] += r["status"] == "done"
        d["links"].add(r["link_id"])
        d["first"], d["last"] = min(d["first"], t), max(d["last"], t)
    lines = ["<b>📅 Daily history</b> · last 14 days", ""]
    if not days:
        lines.append("<i>No checks yet.</i>")
    for day in sorted(days, reverse=True):
        d = days[day]
        lines.append(f"<b>{day.strftime('%d %b')}</b> — {d['n']} check{'' if d['n'] == 1 else 's'} on "
                     f"{len(d['links'])} link{'' if len(d['links']) == 1 else 's'} · "
                     f"✅ {d['ok']} · ❌ {d['n'] - d['ok']} · {pct(d['ok'], d['n'])}")
        lines.append(f"   🕒 {d['first'].strftime('%H:%M')} → {d['last'].strftime('%H:%M')}")
    return "\n".join(lines), kb_of([btn("⬅️ Back", "c:menu")])


async def recent_view(page: int) -> tuple[str, InlineKeyboardMarkup]:
    total = (await db_fetchone("SELECT COUNT(*) c FROM link_checks"))["c"]
    pages = max(1, (total + RECENT - 1) // RECENT)
    page = min(max(page, 0), pages - 1)
    rows = await db_fetchall(
        "SELECT c.link_id, c.checked_at, c.status, c.views, c.uploaded, c.attempts, c.seconds, c.note, l.url "
        "FROM link_checks c LEFT JOIN links l ON l.id = c.link_id "
        "ORDER BY c.checked_at DESC, c.id DESC LIMIT ? OFFSET ?", RECENT, page * RECENT)
    lines = [f"<b>🕒 Recent checks</b> · {total} total", ""]
    if not rows:
        lines.append("<i>No checks yet.</i>")
    for r in rows:
        head = (f"{'✅' if r['status'] == 'done' else '❌'} {fmt_ts(r['checked_at'])} · #{r['link_id']} "
                f"<code>{escape(short(_bare(r['url'] or ''), 32))}</code>")
        tries = f" · {r['attempts']} {'try' if r['attempts'] == 1 else 'tries'}" if r["attempts"] else ""
        took = f" · {int(r['seconds'])}s" if r["seconds"] else ""
        if r["status"] == "done":
            lines.append(f"{head}\n    👁 {escape(r['views'] or '—')} · 📅 {escape(r['uploaded'] or '—')}{tries}{took}")
        else:
            lines.append(f"{head}\n    ⚠️ {escape(short(r['note'] or 'failed', 60))}{tries}{took}")
    nav = []
    if page > 0:
        nav.append(btn("◀️", f"c:recent:{page - 1}"))
    nav.append(btn(f"{page + 1}/{pages}", "noop"))
    if page < pages - 1:
        nav.append(btn("▶️", f"c:recent:{page + 1}"))
    return "\n".join(lines), kb_of(nav, [btn("⬅️ Back", "c:menu")])


async def fail_view(page: int) -> tuple[str, InlineKeyboardMarkup]:
    total = (await db_fetchone("SELECT COUNT(*) c FROM links WHERE status='failed'"))["c"]
    pages = max(1, (total + PAGE - 1) // PAGE)
    page = min(max(page, 0), pages - 1)
    rows_ = await db_fetchall(
        "SELECT id, url FROM links WHERE status='failed' ORDER BY processed_at DESC, id DESC LIMIT ? OFFSET ?",
        PAGE, page * PAGE)
    rows = [[btn(f"❌ #{r['id']} {short(_bare(r['url']), 36)}", f"l:open:{r['id']}:0:0")] for r in rows_]
    nav = []
    if page > 0:
        nav.append(btn("◀️", f"c:fail:{page - 1}"))
    nav.append(btn(f"{page + 1}/{pages}", "noop"))
    if page < pages - 1:
        nav.append(btn("▶️", f"c:fail:{page + 1}"))
    rows += [nav, [btn("⬅️ Back", "c:menu")]]
    text = (f"<b>❌ Failing links</b> · {total}\nThe latest check of these links failed. Tap one to see its history."
            + ("" if total else "\n\n<i>None – every checked link works. 🎉</i>"))
    return text, InlineKeyboardMarkup(inline_keyboard=rows)


@router.callback_query(F.data == "c:menu", IsAdmin())
async def cb_c_menu(cb: CallbackQuery):
    text, kb = await checks_view()
    await edit(cb, text, kb)
    await cb.answer()


@router.callback_query(F.data == "c:days", IsAdmin())
async def cb_c_days(cb: CallbackQuery):
    text, kb = await days_view()
    await edit(cb, text, kb)
    await cb.answer()


@router.callback_query(F.data.startswith("c:recent:"), IsAdmin())
async def cb_c_recent(cb: CallbackQuery):
    text, kb = await recent_view(int(cb.data.split(":")[2]))
    await edit(cb, text, kb)
    await cb.answer()


@router.callback_query(F.data.startswith("c:fail:"), IsAdmin())
async def cb_c_fail(cb: CallbackQuery):
    text, kb = await fail_view(int(cb.data.split(":")[2]))
    await edit(cb, text, kb)
    await cb.answer()


# ───────────────────────── Settings ─────────────────────────
async def cfg_view() -> tuple[str, InlineKeyboardMarkup]:
    rows = []
    for key, label in SETTING_LABELS.items():
        rows.append([btn(f"{'✅' if await flag(key) else '⬜'} {label}", f"cfg:tog:{key}")])
    rows.append([HOME_BTN])
    return "<b>⚙️ Settings</b>\nTap to switch ON / OFF.", InlineKeyboardMarkup(inline_keyboard=rows)


@router.callback_query(F.data == "cfg:menu", IsAdmin())
async def cb_cfg_menu(cb: CallbackQuery):
    text, kb = await cfg_view()
    await edit(cb, text, kb)
    await cb.answer()


@router.callback_query(F.data.startswith("cfg:tog:"), IsAdmin())
async def cb_cfg_tog(cb: CallbackQuery):
    key = cb.data.split(":")[2]
    if key in SETTING_LABELS:
        await set_setting(key, "0" if await flag(key) else "1")
    text, kb = await cfg_view()
    await edit(cb, text, kb)
    await cb.answer()


# ───────────────────────── Uploads (must stay LAST) ─────────────────────────
@router.message(F.chat.type == "private")
async def on_private_message(message: Message, bot: Bot):
    """Any private message (user or admin) is checked for links and saved if a rule matches."""
    if not message.from_user or message.from_user.is_bot:
        return
    try:
        await process_upload(message, bot)
    except Exception:
        log.exception("Upload failed")
        await message.answer("⚠️ Something went wrong while saving. Please try again.")
