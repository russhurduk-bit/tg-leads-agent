# TG Leads Agent

A lightweight, dependency-thin **freelance-lead monitor** for public Telegram
channels. It scrapes 30+ public channels through Telegram's `t.me/s/` web preview
endpoint (no API keys, no login), runs every post through a transparent scoring
engine, deduplicates against a local SQLite store, and dispatches the highest-value
leads to an optional webhook.

The interesting part is the **scoring engine** — a fully explainable, tunable
heuristic that separates real client orders from noise (job postings, résumés,
ads, and off-topic requests) without any ML model or paid API.

---

## Why scraping via `t.me/s/`

Public Telegram channels expose a server-rendered HTML preview at
`https://t.me/s/<channel>`. Parsing that page means:

- **No credentials** — no bot token, no user session, no phone number.
- **No rate-limit risk** to any account — it's just anonymous HTTP.
- **Stable structure** — each post is a `.tgme_widget_message` node with text,
  timestamp, and inline-button URLs (which often carry the direct project link
  on freelance-exchange mirror channels).

Incremental state (`channel_state.last_msg_id`) means each cycle only processes
messages newer than the last one seen per channel.

---

## The scoring engine

Every post is scored by summing weighted matches across four signal sets plus two
numeric boosts. The final score is compared against `LEAD_SCORE_THRESHOLD`
(default `33`).

| Signal set | Purpose | Example weights |
|---|---|---|
| **Positive keywords** | Reward relevant tech/service terms | `n8n` +15, `парсинг` +12, `claude` +15, `api` +3 |
| **Positive regex** | Catch morphological variants a dict can't enumerate | `бот`/`тг`/`ии`/`ai` word-boundary patterns |
| **Negative keywords** | Penalize off-topic and employment signals | `дизайн` -15, `вакансия` -20, `резюме` -25, `#senior` -25 |
| **Order signals** | Reward explicit buying intent | `нужен бот` +12, `ищу разработчика` +10, `бюджет` +8 |

Two numeric boosts refine the ranking:

- **Budget boost** — a regex extracts the stated budget; larger budgets add up to
  +15, because a bigger, explicit budget signals a more serious lead.
- **Direct-contact boost** — a post exposing an `@handle` (that isn't a bot or one
  of the monitored channels) earns **+25**, *but only if the post already scored
  positive*. A direct handle lets you reach the client immediately, bypassing
  dead or moderated channels.

Because each contribution is recorded in a `reasons` list (e.g.
`+15 'n8n'`, `-20 'вакансия'`, `+25 direct_contact:@someuser`), every score is
fully auditable — you can see exactly why a post was or wasn't flagged, which
makes tuning the dictionaries a data-driven exercise rather than guesswork.

### Design rationale

The negative dictionary is doing the heavy lifting. Freelance channels are
flooded with job postings and self-promotion; the strong negative weights on
employment markers (`оклад`, `full-time`, `#senior`, `компания:`, `испытательный
срок`) reliably push those below threshold, while genuine "client needs X built"
posts clear it. This keeps precision high without a classifier to train or host.

---

## Leads flow

1. Scrape each channel, keep only messages newer than `last_msg_id`.
2. Score and persist every new post (deduped by `<channel>_<msg_id>`).
3. Collect posts at or above the threshold, then split them into:
   - **Direct-contact leads** (an `@handle` is present) — dispatched first.
   - **Regular leads** — top 3 by score.
4. Dispatch via `notify()` (webhook if configured, otherwise logged) and mark the
   posts `alerted=1` so they're never sent twice.

---

## Configuration

All configuration is environment-driven — see [`.env.example`](.env.example).

| Variable | Default | Meaning |
|---|---|---|
| `DB_PATH` | `./db/leads.db` | SQLite store location |
| `LOG_FILE` | *(unset)* | Optional log file; stdout otherwise |
| `NOTIFY_WEBHOOK_URL` | *(unset)* | Optional JSON webhook for alerts |
| `LEAD_SCORE_THRESHOLD` | `33` | Minimum score to count as a lead |
| `CHANNELS` | built-in list | Comma-separated channel override |

---

## Run

```bash
pip install -r requirements.txt
cp .env.example .env        # edit as needed
python core/monitor.py
```

Run it on a schedule (cron / systemd timer / any loop) for continuous monitoring.
The database schema is created automatically on first run; see
[`db/schema.sql`](db/schema.sql) for reference.

---

## Project layout

```
core/monitor.py     Scraper + scoring engine + dispatch loop
db/schema.sql       Reference schema (auto-created at runtime)
requirements.txt    Python dependencies (requests, beautifulsoup4)
.env.example        Configuration template
```
