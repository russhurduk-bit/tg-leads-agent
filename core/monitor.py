"""TG Freelance Channel Monitor — scrapes public Telegram channels via t.me/s/,
scores each post with a keyword/regex/heuristic engine, deduplicates via SQLite,
and dispatches high-scoring leads to an optional notification webhook.

Configuration is entirely environment-driven (see .env.example):
    DB_PATH             Path to the SQLite dedup/scoring store (default: ./db/leads.db)
    LOG_FILE           Optional path to a log file (default: stdout only)
    NOTIFY_WEBHOOK_URL Optional HTTP endpoint that receives lead alerts as JSON
    LEAD_SCORE_THRESHOLD Minimum score for a post to be treated as a lead (default: 33)
    CHANNELS            Optional comma-separated override of the channel list
"""
import os, re, json, sqlite3, logging, time
from datetime import datetime, timezone
import requests
from bs4 import BeautifulSoup

# --- Configuration (env-driven, no hardcoded internal paths) ---
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DB_PATH = os.environ.get('DB_PATH', os.path.join(BASE_DIR, 'db', 'leads.db'))
LOG_FILE = os.environ.get('LOG_FILE')  # optional; if unset, log to stdout only
NOTIFY_WEBHOOK_URL = os.environ.get('NOTIFY_WEBHOOK_URL')  # optional lead sink
LEAD_SCORE_THRESHOLD = int(os.environ.get('LEAD_SCORE_THRESHOLD', '33'))

_handlers = [logging.StreamHandler()]
if LOG_FILE:
    os.makedirs(os.path.dirname(LOG_FILE), exist_ok=True)
    _handlers.append(logging.FileHandler(LOG_FILE))
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=_handlers,
)
log = logging.getLogger('tg-leads')

# Public channels to monitor — focused on ORDERS (clients seeking contractors),
# not job postings / résumés. Override via the CHANNELS env var if desired.
DEFAULT_CHANNELS = [
    'freelance_zakazy',    # Aggregator of orders from freelance exchanges (best source)
    'kwork_birzha',        # Mirror of a freelance exchange, real orders
    'FreelanceBay',        # Freelance orders and vacancies
    'freelancetaverna',    # Freelance community, occasional orders
    'ipomogator',          # General freelance
    'freegolup',           # Freelance + remote
    'distantsiya',         # Remote work, occasional orders
    'flwork',              # Freelance work
    'job_searcher',        # IT vacancies and orders
    'tproger_official',    # IT community, occasional orders
    'devjobs',             # IT vacancies and orders
    'rabotka_zdes',        # Remote work
    'webfreelancer',       # Web freelance orders
    'freelanceru',         # Freelance aggregator
    'digitaltender',       # Tenders and orders in digital
    'job_python',          # Python vacancies + project work
    'Koteyka_Freelancer',  # Orders for developers and tech specialists
    'frilanser_vacansii',  # Tasks for contractors, including programmers
    'webfrl',              # Web freelance orders
    'FreeVacanciesIT',     # IT freelance — orders + vacancies (scorer filters)
    'job_developer',       # Aggregated developer tasks from exchanges
    'FrWork3',             # Freelance orders
    'workk_on',            # Project tasks for freelancers
    'allgigs',             # Curated freelance project digests
    'ru_pythonjobs',       # Python-specific orders and projects
    'datasciencejobs',     # Data Science / ML / AI tasks and projects
    'forwebdev',           # Frontend / web development + project orders
    'freelansim_ru',       # Freelance order digests (bots, parsing, backend)
    'FreeWorkFeed',        # Orders and vacancies, dev/design mix
    'rabota_v_ii',         # AI/ML orders and projects
    'frilancekomfort',     # Remote orders, including development
]
CHANNELS = [c.strip() for c in os.environ['CHANNELS'].split(',')] if os.environ.get('CHANNELS') else DEFAULT_CHANNELS

# ---------------------------------------------------------------------------
# Scoring engine
# ---------------------------------------------------------------------------
# The scorer combines four dictionaries (positive keywords, negative keywords,
# order-intent signals) plus regex patterns and two numeric boosts
# (budget size, presence of a direct contact handle). A post's final score is
# the sum of every matching weight.
POSITIVE_KW = {
    'telegram': 10, 'тг-бот': 15, 'тг бот': 15, 'tg-бот': 15, 'tg бот': 15,
    'чат-бот': 12, 'chatbot': 10, 'парсер': 12, 'parser': 10, 'scraping': 10,
    'парсинг': 12, 'спарсить': 12, 'скрейпинг': 10,
    'n8n': 15, 'автоматизаци': 10, 'ии-агент': 15, 'ai-агент': 15,
    'ai agent': 15, 'llm': 12, 'gpt': 8, 'claude': 15, 'openai': 5,
    'anthropic': 10, 'gemini': 8, 'gigachat': 8,
    'python': 8, 'playwright': 8, 'selenium': 5, 'api': 3,
    'интеграц': 8, 'crm': 6, 'amocrm': 8, 'whatsapp': 8,
    'голосовой': 10, 'voice': 5,
    'aiogram': 15, 'fastapi': 10, 'django': 5,
    'docker': 8, 'vps': 8, 'сервер': 5, 'linux': 5,
    'база знаний': 12, 'базу знаний': 12, 'базой знаний': 12, 'rag': 12, 'нейросет': 8,
    'внедрен': 10, 'установить': 5, 'установка': 5,
    'langchain': 12, 'llamaindex': 12, 'embedding': 10, 'эмбединг': 10,
    'векторн': 10, 'chroma': 10, 'qdrant': 10, 'faiss': 8, 'pinecone': 8,
    'webhook': 8, 'вебхук': 8,
    'vpn': 10, 'впн': 8, 'випиэн': 10, 'wireguard': 10, 'openvpn': 10,
    'скрипт': 8, 'рассылк': 8, 'рассылка': 8,
    'excel': 5, 'google таблиц': 8, 'google sheets': 8,
    'getcourse': 8, 'геткурс': 8, 'битрикс': 8, 'bitrix': 8,
    'node.js': 8, 'nodejs': 8, 'backend': 5, 'бэкенд': 5,
    'настроить': 5, 'настройка': 5, 'разработка': 5,
    'публикатор': 10, 'автопостинг': 10, 'авторассылк': 10,
    'asyncio': 8, 'async': 5, 'redis': 8,
    'multi-agent': 12, 'мультиагент': 12,
    'workflow': 8, 'zapier': 10, 'make.com': 10,
    'beautifulsoup': 8,
    'avito': 8, 'авито': 8,
    'авто ответчик': 10, 'автоответчик': 10, 'автоответ': 10,
    'яндекс карт': 8, 'спарсить базу': 10, 'сбор базы': 8,
    'ии-ассистент': 12, 'ai-ассистент': 12, 'ии ассистент': 12,
    'автоматизировать': 8, 'автоматизировать процесс': 10,
}
POSITIVE_RX = [
    (re.compile(r'(?<![а-яa-z])бот(?:[аоуеыиёюям]|ов|ик)?\b', re.I), 10),
    (re.compile(r'(?<![а-яa-z])тг(?![а-яa-z])', re.I), 10),
    (re.compile(r'(?<![a-zа-я])tg(?![a-zа-я])', re.I), 10),
    (re.compile(r'(?<![а-яa-z])ии(?![а-яa-z])', re.I), 8),
    (re.compile(r'(?<![а-яa-z])ai(?![а-яa-z])', re.I), 8),
]
NEGATIVE_KW = {
    'дизайн': -15, 'фотошоп': -15, 'логотип': -15, 'figma': -10,
    'копирайт': -15, 'статья': -10, 'seo': -8, 'smm': -20,
    'монтаж': -10, 'видеомонтаж': -12, 'анимац': -8,
    'wordpress': -15, 'tilda': -15, 'elementor': -20,
    '1с': -15, 'бухгалтер': -15, 'ios': -10, 'swift': -15,
    'flutter': -10, 'react native': -8, 'kotlin': -12,
    'верстка': -10,
    'вакансия': -20, 'вакансии': -20, 'резюме': -25, 'оклад': -15,
    'зарплата': -15, 'full-time': -15, 'full time': -15,
    'офис': -10, 'в офис': -15, 'гибрид': -10,
    'собеседовани': -10, 'hr': -8, 'рекрутер': -15,
    'лучшие резюме': -30, 'лучшие вакансии': -30,
    'опыт от': -8, 'опыт работы от': -10,
    # Employment signals — job postings are NOT freelance leads
    '#junior': -25, '#middle': -25, '#senior': -25, '#intern': -25,
    '#гибрид': -25, '#удаленка': -15, '#удаленкарф': -15,
    '#офис': -25, '#вакансия': -30,
    'компания:': -20, 'компания :': -20,
    'зп:': -20, 'зп :': -20,
    'обязанности': -15, 'чем предстоит': -15,
    'мы в поиск': -15, 'мы ищем': -10,
    'предстоит заниматься': -15, 'от тебя ждём': -15,
    'требования к кандидату': -20, 'что мы предлагаем': -15,
    'что предлагаем': -15, 'условия работы': -15,
    'испытательный срок': -20, 'трудоустройство': -20,
    'тестовое задание': -15, 'от 200 000': -15, 'от 150 000': -15,
    'от 100 000': -10, 'от 300 000': -15, 'от 250 000': -15,
    # Extra employment signals (job-posting leakage)
    'вместе с нами': -15, 'какие знания': -15, 'code-review': -10,
    'код-ревью': -10, 'unit-тест': -10, 'проведение code': -10,
    'для нас важны': -15, 'приём и обработка': -10,
    'ведение клиентской базы': -10, '#200k': -20, '#300k': -20,
    'масштабируемость систем': -8, 'высокая доступность': -8,
}
ORDER_SIGNALS = {
    'ищу разработчика': 10, 'ищу программиста': 10, 'ищу фрилансера': 10,
    'нужен бот': 12, 'нужен парсер': 12, 'нужен разработчик': 10,
    'нужна автоматизация': 12, 'нужно сделать': 8, 'нужно разработать': 10,
    'ищу исполнителя': 10, 'требуется разработка': 10,
    'бюджет': 8, 'заказ': 5, 'задача': 3,
    'создать бот': 12, 'написать бот': 12, 'разработать бот': 12,
    'сделать сайт': 5, 'сделать бот': 12,
    'нужен скрипт': 10, 'написать скрипт': 10, 'нужен парсинг': 12,
    'нужна интеграция': 10, 'настроить vpn': 10, 'помочь настроить': 8,
    'ищу специалиста': 8, 'нужна помощь': 5, 'нужен специалист': 8,
    'написать программу': 10, 'нужна программа': 10,
    'доработать': 8, 'доработка': 8, 'исправить': 5,
}


def score_post(text: str) -> tuple:
    """Return (score, reasons) for a post. Higher = more likely a relevant lead."""
    low = text.lower()
    pts = 0
    reasons = []
    for kw, w in POSITIVE_KW.items():
        if kw in low:
            pts += w; reasons.append(f"+{w} '{kw}'")
    for rx, w in POSITIVE_RX:
        if rx.search(low):
            pts += w; reasons.append(f"+{w} rx")
    for kw, w in NEGATIVE_KW.items():
        if kw in low:
            pts += w; reasons.append(f"{w} '{kw}'")
    for kw, w in ORDER_SIGNALS.items():
        if kw in low:
            pts += w; reasons.append(f"+{w} order:'{kw}'")
    # Budget boost — a larger stated budget signals a more serious lead
    budget_m = re.search(r'(?:бюджет|от|до)\s*[\s:]*(\d[\d\s]*\d)\s*(?:₽|руб|р\.?)', low)
    if budget_m:
        try:
            amount = int(budget_m.group(1).replace(' ', ''))
            if amount >= 30000:
                pts += 15; reasons.append(f"+15 budget:{amount}")
            elif amount >= 10000:
                pts += 10; reasons.append(f"+10 budget:{amount}")
            elif amount >= 5000:
                pts += 5; reasons.append(f"+5 budget:{amount}")
        except ValueError:
            pass
    # Direct contact boost — posts exposing an @handle are higher-value leads
    tg_handles = re.findall(r'@([A-Za-z0-9_]{5,})', text)
    tg_handles = [h for h in tg_handles if not h.endswith('_bot') and not h.endswith('Bot') and h.lower() not in {c.lower() for c in CHANNELS}]
    if tg_handles and pts > 0:  # only boost posts that are already relevant
        pts += 25; reasons.append(f"+25 direct_contact:@{tg_handles[0]}")
    return pts, reasons


# ---------------------------------------------------------------------------
# Persistence
# ---------------------------------------------------------------------------
def init_db():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    db = sqlite3.connect(DB_PATH)
    db.execute('''CREATE TABLE IF NOT EXISTS posts (
        id TEXT PRIMARY KEY,
        channel TEXT,
        text TEXT,
        score INTEGER,
        reasons TEXT,
        msg_date TEXT,
        alerted INTEGER DEFAULT 0,
        created_at TEXT,
        source_url TEXT DEFAULT ''
    )''')
    # Add source_url column if missing (existing DB migration)
    try:
        db.execute('ALTER TABLE posts ADD COLUMN source_url TEXT DEFAULT ""')
    except Exception:
        pass
    db.execute('''CREATE TABLE IF NOT EXISTS channel_state (
        channel TEXT PRIMARY KEY,
        last_msg_id INTEGER DEFAULT 0
    )''')
    db.commit()
    return db


def get_last_msg_id(db, channel):
    r = db.execute('SELECT last_msg_id FROM channel_state WHERE channel=?', (channel,)).fetchone()
    return r[0] if r else 0


def set_last_msg_id(db, channel, msg_id):
    db.execute('INSERT OR REPLACE INTO channel_state (channel, last_msg_id) VALUES (?, ?)', (channel, msg_id))
    db.commit()


# ---------------------------------------------------------------------------
# Scraping
# ---------------------------------------------------------------------------
def scrape_channel(channel_name: str) -> list:
    """Scrape a public Telegram channel via its t.me/s/ web preview endpoint."""
    url = f'https://t.me/s/{channel_name}'
    headers = {
        'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
    }
    try:
        r = requests.get(url, headers=headers, timeout=15)
        r.raise_for_status()
    except Exception as e:
        log.warning(f"@{channel_name}: HTTP error: {e}")
        return []

    soup = BeautifulSoup(r.text, 'html.parser')
    messages = []

    for widget in soup.select('.tgme_widget_message'):
        msg_id_attr = widget.get('data-post', '')
        if '/' not in msg_id_attr:
            continue
        msg_id = int(msg_id_attr.split('/')[-1])

        text_el = widget.select_one('.tgme_widget_message_text')
        if not text_el:
            continue
        text = text_el.get_text(separator='\n', strip=True)

        date_el = widget.select_one('.tgme_widget_message_date time')
        msg_date = date_el.get('datetime', '') if date_el else ''

        # Extract inline button URLs (e.g. "contact the client" -> project link)
        buttons = widget.select('.tgme_widget_message_inline_button')
        source_url = ''
        for btn in buttons:
            href = btn.get('href', '')
            btn_text = btn.get_text(strip=True).lower()
            if 'связаться' in btn_text or 'заказчик' in btn_text or 'подробнее' in btn_text or 'узнать больше' in btn_text:
                source_url = href
                break
        if not source_url:
            for btn in buttons:
                href = btn.get('href', '')
                if href and 'kwork.ru/projects' in href or 'fl.ru/projects' in href or 'freelancehunt.com/project' in href:
                    source_url = href
                    break

        if len(text) >= 30:
            messages.append({
                'id': msg_id,
                'text': text,
                'date': msg_date,
                'source_url': source_url,
            })

    return messages


# ---------------------------------------------------------------------------
# Notification sink (optional, env-configured webhook)
# ---------------------------------------------------------------------------
def notify(message: str, tag: str = 'lead') -> None:
    """Dispatch a lead alert. If NOTIFY_WEBHOOK_URL is set, POST it as JSON;
    otherwise, log it. Replace or extend this with your own delivery channel
    (Telegram bot, Slack, email, etc.)."""
    if not NOTIFY_WEBHOOK_URL:
        log.info(f"[notify:{tag}]\n{message}")
        return
    try:
        requests.post(NOTIFY_WEBHOOK_URL, json={'tag': tag, 'text': message}, timeout=15)
        log.info(f"Dispatched '{tag}' alert to webhook")
    except Exception as e:
        log.warning(f"Failed to dispatch '{tag}' alert: {e}")


# ---------------------------------------------------------------------------
# Main cycle
# ---------------------------------------------------------------------------
def run():
    db = init_db()
    new_leads = []
    total_new = 0

    for channel_name in CHANNELS:
        try:
            messages = scrape_channel(channel_name)
            if not messages:
                log.info(f"@{channel_name}: 0 messages (empty or private)")
                continue

            last_id = get_last_msg_id(db, channel_name)
            max_id = last_id
            count = 0

            for msg in messages:
                if msg['id'] <= last_id:
                    continue

                post_id = f"{channel_name}_{msg['id']}"
                if db.execute('SELECT 1 FROM posts WHERE id=?', (post_id,)).fetchone():
                    continue

                score, reasons = score_post(msg['text'])

                db.execute(
                    'INSERT INTO posts (id, channel, text, score, reasons, msg_date, alerted, created_at, source_url) VALUES (?,?,?,?,?,?,0,?,?)',
                    (post_id, channel_name, msg['text'][:2000], score, json.dumps(reasons),
                     msg['date'], datetime.now(timezone.utc).isoformat(), msg.get('source_url', ''))
                )

                if score >= LEAD_SCORE_THRESHOLD:
                    new_leads.append({
                        'channel': channel_name,
                        'score': score,
                        'text': msg['text'][:300],
                        'reasons': reasons,
                        'msg_id': msg['id'],
                    })

                count += 1
                if msg['id'] > max_id:
                    max_id = msg['id']

            if max_id > last_id:
                set_last_msg_id(db, channel_name, max_id)

            total_new += count
            log.info(f"@{channel_name}: {len(messages)} visible, {count} new")

        except Exception as e:
            log.warning(f"@{channel_name}: {e}")
            continue

        time.sleep(1)  # polite delay between channels

    db.commit()

    # Also pick up any previously missed unalerted high-score leads
    missed = db.execute(
        'SELECT id, channel, text, score, msg_date FROM posts WHERE score >= ? AND alerted = 0 ORDER BY score DESC',
        (LEAD_SCORE_THRESHOLD,)
    ).fetchall()
    for row in missed:
        post_id, ch, txt, sc, md = row
        parts = post_id.rsplit('_', 1)
        msg_id = int(parts[1]) if len(parts) == 2 and parts[1].isdigit() else 0
        already = any(l['channel'] == ch and l['msg_id'] == msg_id for l in new_leads)
        if not already:
            new_leads.append({
                'channel': ch,
                'score': sc,
                'text': txt[:300],
                'reasons': [],
                'msg_id': msg_id,
            })

    def extract_budget(text):
        m = re.search(r'(?:бюджет|от)\s*[\s:]*(\d[\d\s]*\d)\s*(?:₽|руб)', text.lower())
        if m:
            try:
                return int(m.group(1).replace(' ', ''))
            except ValueError:
                pass
        return None

    def extract_contacts(text):
        contacts = re.findall(r'@([A-Za-z0-9_]{5,})', text)
        return [c for c in contacts if c not in CHANNELS and not c.endswith('_bot') and not c.endswith('Bot')]

    # Separate direct-contact leads from regular ones
    direct_leads = [l for l in new_leads if extract_contacts(l['text'])]
    regular_leads = [l for l in new_leads if not extract_contacts(l['text'])]

    # Alert 1: PRIORITY — direct-contact leads (an @handle bypasses dead channels)
    if direct_leads:
        direct_leads.sort(key=lambda x: x['score'], reverse=True)
        lines = [f"DIRECT CONTACT — {len(direct_leads)} leads with a TG handle:"]
        for l in direct_leads[:5]:
            preview = l['text'][:200].replace('\n', ' ')
            link = f"https://t.me/{l['channel']}/{l['msg_id']}"
            contacts = extract_contacts(l['text'])
            budget = extract_budget(l['text'])
            budget_str = f" | {budget}" if budget else ""
            lines.append(f"\n@{contacts[0]} (score {l['score']}{budget_str})")
            lines.append(f"{preview[:120]}")
            lines.append(f"{link}")

        direct_msg = '\n'.join(lines)
        for l in direct_leads[:5]:
            post_id = f"{l['channel']}_{l['msg_id']}"
            db.execute('UPDATE posts SET alerted=1 WHERE id=?', (post_id,))
        db.commit()
        notify(direct_msg, tag='direct-contact')
        log.info(f"Notified: {len(direct_leads[:5])} DIRECT-CONTACT leads")

    # Alert 2: Regular high-score leads (top 3)
    if regular_leads:
        regular_leads.sort(key=lambda x: x['score'], reverse=True)
        top = regular_leads[:3]

        lines = [f"TG leads ({len(regular_leads)} total, showing {len(top)}):"]
        for l in top:
            preview = l['text'][:150].replace('\n', ' ')
            link = f"https://t.me/{l['channel']}/{l['msg_id']}"
            budget = extract_budget(l['text'])
            budget_str = f" | from {budget}" if budget else ""
            lines.append(f"\n@{l['channel']} (score {l['score']}{budget_str}):\n{preview}\n{link}")

        msg = '\n'.join(lines)
        for l in top:
            post_id = f"{l['channel']}_{l['msg_id']}"
            db.execute('UPDATE posts SET alerted=1 WHERE id=?', (post_id,))
        db.commit()
        notify(msg, tag='leads')
        log.info(f"Notified: {len(top)} regular leads")

    log.info(f"Cycle done. {total_new} new posts, {len(new_leads)} leads (score >= {LEAD_SCORE_THRESHOLD})")
    db.close()


if __name__ == '__main__':
    run()
