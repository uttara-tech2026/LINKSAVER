# Telegram Link Collector Bot

Same architecture as the join-request bot: **aiogram 3** + **asyncpg (Neon / PostgreSQL)** or aiosqlite, `main.py` + `features.py`.

Users send links → the bot checks them against rules the **admin** defines → matching links are saved to the database.

## Rule types (admin sets them in 🧩 Link rules)
| Type | Example | Accepts |
|---|---|---|
| 🌐 Starts with | `https://flezen.com/` | `flezen.com/anything`, with or without `www`/`http` |
| 🏷 Domain | `flezen.com` | the site and all its subdomains |
| ✈️ Any Telegram link | – | `t.me`, `telegram.me`, `telegram.dog`, `tg://` |

Rules can be enabled/disabled/deleted anytime. 🧪 *Test a link* shows what would happen to a link.

## Behaviour
- Links are found in text, captions, hidden "text links", and **forwarded public-channel posts** (saved as `https://t.me/<channel>/<id>`).
- Duplicates are detected across all users (ignores `http/https`, `www`, `#fragment`, trailing `/`, host case).
- Non-matching links are rejected; the user is told what is accepted.
- Admin panel: 🧩 Link rules · 📚 Saved links (browse, delete, CSV export) · 📊 Stats · ⚙️ Settings (pause uploads, replies, notifications).

## Setup
1. Create a bot with @BotFather, get your ID from @userinfobot.
2. Create a free project at neon.tech, copy the connection string.
3. `cp .env.example .env` and fill `BOT_TOKEN`, `ADMIN_ID`, `DATABASE_URL`.
4. `pip install -r requirements.txt && python main.py`
5. Open the bot → `/start` → add your first rule.

Tables are created automatically: `settings`, `link_rules`, `links`.
