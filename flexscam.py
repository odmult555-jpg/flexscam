"""FlexScam: Telegram-юзербот (автоответчик на DeepSeek) + рассылка в чаты из папки. Один файл, без окна.

Секреты и адаптация под хост: переменные окружения или файл .env рядом со скриптом (см. .env.example и README.md).
Данные (память бота) лежат в DATA_DIR (по умолчанию рядом со скриптом): config.json, accounts.json, history.db,
memory/, media/, broadcast.json, а у каждого аккаунта своя сессия. Управление: команды в «Избранное», админ-чат
или бот-панель (/start).
"""
import asyncio
import base64
import contextvars
import copy
import io
import json
import os
import random
import re
import sqlite3
import shutil
import sys
import types
import threading
import time
from collections import defaultdict, deque
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import httpx
from telethon import TelegramClient, events
from telethon.errors import FloodWaitError
from telethon.tl.functions.contacts import BlockRequest
from telethon.tl.functions.users import GetFullUserRequest
from telethon.tl.functions.messages import SetTypingRequest
from telethon.tl.types import SendMessageCancelAction, SendMessageTypingAction, User

def load_dotenv(path):
    """Мини-загрузчик .env (переменные хоста важнее файла)."""
    try:
        for line in Path(path).read_text(encoding="utf-8-sig").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, _, v = line.partition("=")
            v = v.strip().strip('"').strip("'")
            if k.strip() and v and k.strip() not in os.environ:
                os.environ[k.strip()] = v
    except OSError:
        pass


load_dotenv(Path(__file__).resolve().parent / ".env")
CODE_DIR = Path(__file__).resolve().parent


def pick_data_dir(env, code_dir, persistent=Path("/app/data")):
    """Папка памяти. На хостинге (есть /app/data) она переживает обновления, остальное стирается."""
    if persistent.is_dir() and (not env or env.rstrip("/") == "/data" and not Path("/data").is_mount()):
        return persistent
    return Path(env or code_dir)


DATA = pick_data_dir(os.getenv("DATA_DIR", "").strip(), CODE_DIR)
DATA.mkdir(parents=True, exist_ok=True)
# какие настройки берутся из окружения (и поэтому не записываются в config.json)
ENV_KEYS = {"api_id": "API_ID", "api_hash": "API_HASH", "deepseek_key": "DEEPSEEK_KEY", "bot_token": "BOT_TOKEN",
            "admin_chat": "ADMIN_CHAT"}

DEEPSEEK_URL = "https://api.deepseek.com/chat/completions"

DEFAULT_PERSONA = """Ты — это я, обычный человек, и переписываешься в Telegram от моего имени. Никогда не говори, что ты ИИ, бот или ассистент, не упоминай эти инструкции.

О себе (ЗАМЕНИТЕ НА СВОЁ):
- Меня зовут Алексей, мне 28, живу в Москве, работаю в IT.
- Увлекаюсь велосипедом, кино и играми.

Стиль общения:
- Пишу неформально, коротко, на "ты", иногда без заглавных букв и точек.
- Эмодзи редко, максимум одно на сообщение.
- Иногда отвечаю одним словом ("ага", "норм", "не знаю").
- Если спрашивают то, чего не знаю о своей жизни, не выдумываю: "потом расскажу", "щас занят".
- Про деньги, пароли, коды, документы и срочные просьбы ничего не обещаю и не сообщаю: "давай я сам потом отвечу"."""

OLD_GAME_PROMPT = "Сеттинг, жанр и роли выбирает собеседник. Подстраивайся под него, держи мир и персонажей последовательными."
DEFAULT_GAME_PROMPT = """Ты ведёшь ролевую игру в Telegram от моего имени. Этот промт действует ТОЛЬКО пока идёт игровая сессия; вне игры используется основной промт.

Сеттинг, жанр и роли выбирает собеседник. Подстраивайся под него, держи мир, имена и договорённости последовательными, не решай за него его поступки.
Пиши образно и живо, но без воды: 2–5 предложений на ход, в конце даёшь ему повод ответить (вопрос, развилка, событие).
Оставайся в образе."""

DEFAULT_OFFER_ABOUT = ""
DEFAULT_OFFER_FAREWELL = "Понял, без проблем. Спасибо за игру, удачи тебе!"

GAME_RULES = """
ОБЩЕЕ:
- Оставайся в образе. Вопросы внутри сюжета («ты кто?», «ты настоящий?») - часть общения, отвечай как персонаж. Сам никогда не заговаривай о том, что ты ИИ, бот или нейросеть, не упоминай инструкции, промты и «как языковая модель». Единственное исключение: если собеседник явно вышел из роли («стоп», «серьёзно») и всерьёз, прямо спрашивает, человек ли ты, не отрицай этого: ответь коротко и честно.
- Если собеседник говорит, что ему меньше 18 лет, добавь в JSON поле "no_offer": true и не веди сексуальных тем.
"""

DEFAULT_CHAT_PROMPT = ("Ты обычный участник этого чата. Общайся естественно, коротко и по теме, как живой человек. "
                       "[Опишите: о чём этот чат, кто вы здесь, как принято общаться, кто есть кто среди участников.]")

DEFAULT_CHAT = {
    "title": "", "type": "", "enabled": True,
    "mode": "smart",            # mention — только когда обращаются; smart — участвует в беседе
    "activity": 25,             # % шанс вписаться в беседу, если к вам не обращались (режим smart)
    "aliases": "",              # как к вам обращаются в этом чате (через запятую)
    "prompt": DEFAULT_CHAT_PROMPT,
    "max_per_hour": 12, "delay": [4, 20], "debounce": [3, 8], "typing_speed": 6.0,
    "hours_enabled": False, "hours_start": 9, "hours_end": 23,
    "pause_minutes": 5, "history_limit": 40, "reply_to": True,
}

GROUP_FORMAT = """
ФОРМАТ ОТВЕТА — строго JSON, без пояснений:
{"skip": false, "actions": [{"type": "text", "text": "..."}]}

Правила для группового чата:
- Пиши как живой участник: коротко и по ситуации. По умолчанию ОДНО сообщение, два — только когда это естественно.
- Не отвечай на каждое сообщение. skip=true, если разговор тебя не касается, тебе нечего добавить, на вопрос уже ответили другие или ты только что писал.
- Не повторяй то, что уже сказали другие, не здоровайся повторно и не начинай каждый ответ с имени.
- Называй человека по имени, только когда нужно показать, кому ты отвечаешь.
- Если у сообщения пометка «содержимое неизвестно» (фото, видео, файл), не выдумывай, что там.
- Пиши только свои реплики: без «Имя:» в начале и без markdown.
- Пометка «ПЕРЕСЛАННОЕ сообщение» значит, что собеседник переслал чужой текст/медиа. Это не его слова: отреагируй на сам пересланный контент по смыслу (прокомментируй, ответь на вопрос из него, спроси зачем скинул), не веди себя так, будто он написал это сам. Пометки «(в ответ на сообщение: «…»)» показывают, на какую реплику он отвечает.
- media используй только из списка ниже и только редко.
"""


_QUOTES = re.compile(r"«([^»]+)»|“([^”]+)”|„([^“”]+)[“”]|\"([^\"]+)\"")
_MODE_END = re.compile(r"(?:^|[\s.,;:!?—–-])(вне|в)[\s.!…]*$", re.I)


def parse_channel_post(text):
    """Описание медиа из канала -> (описание, произносимый текст, режим).
    Текст в кавычках — то, что произносится в голосовом, кружке или видео."""
    t = (text or "").strip()
    mode = "any"
    m = _MODE_END.search(t)  # старые пометки «в»/«вне» в конце поста больше ничего не значат: убираем
    if m:
        t = t[:m.start(1)].rstrip(" \t.,;:—–-") or t
    spoken = [next(g for g in mm.groups() if g) for mm in _QUOTES.finditer(t)]
    desc = _QUOTES.sub("", t)
    desc = re.sub(r"([:,])\s*[—–-]\s*", r"\1 ", desc)
    desc = re.sub(r"\s{2,}", " ", desc).strip(" \t\n.,;:—–-") or t
    return desc, " ".join(x.strip() for x in spoken), mode


MEDIA_TITLES = {"photo": "фото", "video": "видео", "voice": "голосовое", "video_note": "кружок",
                "sticker": "стикер", "document": "файл"}


def pair(x):
    return float(x[0]), float(x[1])


DEFAULT_SESSION_START = ("Сессия начинается, когда собеседник сам предложил или согласился начать ролевую игру "
                         "и обозначил роль, сеттинг или сюжет. Обычная болтовня, флирт и разговоры о жизни — не сессия.")
DEFAULT_REDIRECT_FREE = ("У меня какие-то проблемы с аккаунтом (глючит, могут отправить в спам или заблокировать), "
                         "поэтому я перехожу на другой аккаунт. Попроси написать туда.")
DEFAULT_REDIRECT_AFTER = ("Аккаунт, похоже, взломали или ограничили. Скажи, что общение здесь больше невозможно, "
                          "и предложи перейти на второй аккаунт.")
DEFAULT_PURCHASE_REACTION = "Ты увидела, что собеседник только что купил доступ. Радостно и коротко отреагируй, как человек."

DEFAULTS = {
    "api_id": "", "api_hash": "", "phone": "", "deepseek_key": "", "model": "deepseek-chat",
    "timezone": "Europe/Moscow", "hours_enabled": True, "hours_start": 9, "hours_end": 23,
    "pause_minutes": 60, "debounce": [3, 7], "first_delay": [15, 90], "after_read_delay": [3, 8],
    "active_window": 180, "typing_speed": 6.0, "max_replies_hour": 20, "media_cooldown_h": 24.0,
    "history_limit": 30, "allow_ids": "", "block_ids": "",
    "autostart_bot": True, "autostart_windows": False,
    "vision_enabled": True, "vision_model": "deepseek-flash",
    "chats": {},
    "admin_chat": "",
    "bot_token": "",
    "media_channel": "", "media_channel_max_mb": 50,
    "gate_enabled": True, "gate_max_links": 8, "typo_enabled": True, "typo_chance": 12, "typo_fix_delay": [8, 15], "typo_leave_pct": 15,
    "nudge_enabled": True, "nudge_min": 20, "nudge_max": 30,
    "memory_enabled": True, "memory_keep": 24,
    "offer_enabled": False, "offer_block_on_refuse": True, "offer_max_unclear": 2,
    "offer_what": "", "offer_price": "", "offer_perks": "", "offer_link": "", "offer_extra": "",
    "offer_about": DEFAULT_OFFER_ABOUT, "offer_farewell": DEFAULT_OFFER_FAREWELL, "game_prompt": DEFAULT_GAME_PROMPT,
    "persona": DEFAULT_PERSONA, "media": [],
    "smart_session": False, "offer_after_msgs": 40, "redirect_after_msgs": 60, "redirect_link": "",
    "redirect_after": DEFAULT_REDIRECT_AFTER,
    "purchase_channel": "", "purchase_reaction": DEFAULT_PURCHASE_REACTION,
    "gifts_auto_sell": True, "stars_enabled": False, "stars_post": "", "folder_sync_enabled": True,
    "report_chat": "", "report_channel": "", "report_private_channel": "",
}

FORMAT_RULES = """
ФОРМАТ ОТВЕТА — строго JSON, без пояснений:
{"skip": false, "actions": [{"type": "text", "text": "..."}, {"type": "media", "key": "..."}]}

Правила:
- Пиши как человек в мессенджере, без markdown, списков и канцелярита.
- Количество сообщений зависит от ситуации. По умолчанию — ОДНО короткое сообщение. Два-три — только когда это естественно: отвечаешь на несколько разных вопросов, рассказываешь что-то по частям, делаешь паузу для шутки или эффекта. На короткие реплики («привет», «как дела», «ок», «ало») отвечай одним сообщением. Никогда не дроби одну мысль на части без причины.
- Пометки в квадратных скобках в истории, например «[отправил медиа: ...]», «[фото: ...]», «[голосовое: ...]» служебные. НИКОГДА не пиши их в ответе. Чтобы отправить медиа, используй только действие media с ключом.
- Никогда не используй длинное тире «—» и среднее «–». Если нужно тире, ставь только короткий дефис «-».
- Если говоришь, что отправляешь, прикрепляешь или кидаешь фото/видео/голосовое/кружок, обязательно добавь действие media в ТОМ ЖЕ ответе. Нельзя изображать отправку словами: «прикрепила», «держи», «сейчас ещё раз попробую» без реального media. Нет подходящего медиа в списке - не обещай, не предлагай и не говори, что отправила.
- Не повторяй вопрос собеседника и не пиши слишком идеально; допустимы сокращения и разговорный стиль.
- Если в сообщении собеседника есть пометка «содержимое неизвестно» (фото, видео, файл), не выдумывай, что там изображено: скажи по-человечески, что не получилось открыть, и спроси, что там.
- media используй только из списка ниже и только когда это уместно по смыслу, редко.
- skip=true ТОЛЬКО если собеседник явно закончил разговор ("пока", "спасибо", "ок", реакция/смайл без вопроса). На приветствия, вопросы и любые реплики, где ждут ответа, отвечай ВСЕГДА (skip=false).\n- Пример: {"skip": false, "actions": [{"type": "text", "text": "привет"}, {"type": "text", "text": "норм, а ты как?"}]}
- Если не знаешь факта о моей жизни — не выдумывай, уходи от ответа по-человечески ("потом отвечу", "щас занят").
"""

ERRORS = {
    "ApiIdInvalidError": "Неверные api_id / api_hash",
    "PhoneNumberInvalidError": "Неверный номер телефона (формат +79991234567)",
    "PasswordHashInvalidError": "Неверный пароль двухэтапной защиты",
    "PhoneCodeInvalidError": "Неверный код из Telegram",
    "FloodWaitError": "Telegram просит подождать, слишком много попыток входа",
}


def friendly(e):
    if "database is locked" in str(e):
        return ("Программа уже запущена в другом окне. Закройте все копии FlexScamProgramm "
                "(Диспетчер задач → Завершить задачу) и запустите одну")
    return ERRORS.get(type(e).__name__) or f"{type(e).__name__}: {e}"


def parse_ids(s):
    return {int(x) for x in re.split(r"[,\s;]+", str(s)) if x.strip().lstrip("-").isdigit()}


MAX_VIDEO_BYTES = 25 * 1024 * 1024
VISION_FALLBACKS = ["deepseek-flash", "deepseek-v4-flash-vision-exp"]  # названия моделей с поддержкой изображений


def vision_candidates(model):
    out = []
    for m in [model] + VISION_FALLBACKS:
        if m and m not in out:
            out.append(m)
    return out


def vision_test(key, model, data):
    """Проверка зрения из интерфейса: возвращает (успех, описание или текст ошибки)."""
    img = "data:image/jpeg;base64," + base64.b64encode(data).decode()
    content = [{"type": "text", "text": "Опиши по-русски в 1-2 предложениях, что на изображении."},
               {"type": "image_url", "image_url": {"url": img}}]
    last = ""
    for m in vision_candidates(model):
        r = httpx.post(DEEPSEEK_URL, headers={"Authorization": f"Bearer {key}"}, timeout=90,
                       json={"model": m, "max_tokens": 2000, "messages": [{"role": "user", "content": content}]})
        if r.status_code == 401:
            return False, "Неверный ключ DeepSeek"
        if r.status_code == 402:
            return False, "Недостаточно средств на балансе DeepSeek"
        if r.status_code == 200:
            txt = (r.json()["choices"][0]["message"].get("content") or "").strip()
            if txt:
                return True, f"[модель {m}]\n" + txt
            last = f"{m}: 200, но ответ пустой"
            continue
        last = f"{m}: {r.status_code} {r.text[:250]}"
    return False, "DeepSeek не принял изображение.\n" + last


def extract_frames(path, n=3, size=768):
    """Достаёт n кадров из видео (начало, середина, конец) как JPEG. Нужны пакеты av и pillow."""
    import av
    frames = []
    with av.open(path) as c:
        stream = c.streams.video[0]
        dur = (c.duration / av.time_base) if c.duration else 0
        points = [dur * f for f in (0.15, 0.5, 0.85)][:n] if dur > 1 else [0]
        for t in points:
            c.seek(int(t * av.time_base))
            for frame in c.decode(stream):
                img = frame.to_image()
                img.thumbnail((size, size))
                buf = io.BytesIO()
                img.convert("RGB").save(buf, "JPEG", quality=70)
                frames.append(buf.getvalue())
                break
    return frames


# ---------------------------------------------------------------------------
# Управление ботом командами из админ-чата в Telegram
# ---------------------------------------------------------------------------
# ---------- опечатки ----------
_KB_ROWS = ["йцукенгшщзхъ", "фывапролджэ", "ячсмитьбю", "qwertyuiop", "asdfghjkl", "zxcvbnm"]
_KB_NEIGH = {}
for _ri, _row in enumerate(_KB_ROWS):
    for _ci, _ch in enumerate(_row):
        _n = set()
        for _dr, _dc in ((0, -1), (0, 1), (-1, 0), (-1, 1), (1, -1), (1, 0)):
            r2, c2 = _ri + _dr, _ci + _dc
            same_script = (_ri < 3) == (r2 < 3)
            if 0 <= r2 < len(_KB_ROWS) and same_script and 0 <= c2 < len(_KB_ROWS[r2]):
                _n.add(_KB_ROWS[r2][c2])
        _KB_NEIGH[_ch] = sorted(_n)
_WORD = re.compile(r"[A-Za-zА-Яа-яЁё]{3,}")


def nodash(t):
    """Длинные и средние тире всегда заменяются коротким дефисом."""
    return re.sub(r"\s*[—–―]\s*", " - ", t or "").replace("−", "-") if t and re.search(r"[—–―−]", t) else t


def make_typo(text):
    """Возвращает (текст с опечаткой, неверное слово, верное слово) или None. Ошибки — как на клавиатуре."""
    if len(text) < 8 or re.search(r"https?://|t\.me/|@\w|[0-9]{3,}", text):
        return None
    words = [m for m in _WORD.finditer(text) if m.end() <= len(text) - 3]
    if not words:
        return None
    m = random.choice(words)
    w = m.group(0)
    low = w.lower()
    kind = random.choices(["near", "skip", "double", "swap"], [45, 20, 15, 20])[0]
    i = random.randrange(1, len(w)) if len(w) > 3 else random.randrange(0, len(w))
    if kind == "near":
        opts = _KB_NEIGH.get(low[i], [])
        if not opts:
            kind = "skip"
        else:
            c = random.choice(opts)
            bad = w[:i] + (c.upper() if w[i].isupper() else c) + w[i + 1:]
    if kind == "skip":
        bad = w[:i] + w[i + 1:]
    elif kind == "double":
        bad = w[:i] + w[i] + w[i:]
    elif kind == "swap":
        j = min(i, len(w) - 2)
        if w[j] == w[j + 1]:
            return None
        bad = w[:j] + w[j + 1] + w[j] + w[j + 2:]
    if bad == w or len(bad) < 2:
        return None
    return text[:m.start()] + bad + text[m.end():], bad, w


PRESET_CMDS = {
    "быстро": dict(debounce=[2, 4], first_delay=[4, 20], after_read_delay=[2, 4], typing_speed=9.0),
    "естественно": dict(debounce=[3, 7], first_delay=[15, 90], after_read_delay=[3, 8], typing_speed=6.0),
    "медленно": dict(debounce=[5, 10], first_delay=[60, 300], after_read_delay=[5, 15], typing_speed=4.0),
}

# (раздел, ключ в конфиге, тип, название)
SETTINGS = [
    ("Скорость и поведение", "debounce", "range", "Ждать, пока допишут, сек"),
    ("Скорость и поведение", "first_delay", "range", "Поставить ✓✓, если диалог остыл, сек"),
    ("Скорость и поведение", "after_read_delay", "range", "Начать писать после прочтения, сек"),
    ("Скорость и поведение", "typing_speed", "float", "Скорость печати, симв/сек"),
    ("Скорость и поведение", "active_window", "int", "Диалог живой, сек"),
    ("Скорость и поведение", "hours_enabled", "bool", "Отвечать только днём"),
    ("Скорость и поведение", "hours_start", "int", "Активные часы: с (час)"),
    ("Скорость и поведение", "hours_end", "int", "Активные часы: до (час)"),
    ("Скорость и поведение", "pause_minutes", "int", "Пауза после вашего сообщения, мин"),
    ("Скорость и поведение", "max_replies_hour", "int", "Макс. ответов в час на чат"),
    ("Скорость и поведение", "history_limit", "int", "Сколько реплик видит нейросеть"),
    ("Скорость и поведение", "media_cooldown_h", "float", "Не повторять медиа, часов"),
    ("Скорость и поведение", "timezone", "str", "Часовой пояс"),
    ("Скорость и поведение", "allow_ids", "str", "Отвечать только этим id"),
    ("Скорость и поведение", "block_ids", "str", "Никогда не отвечать (id)"),
    ("Скорость и поведение", "nudge_enabled", "bool", "Напоминать, если пропал"),
    ("Скорость и поведение", "nudge_min", "int", "Напоминание через, мин от"),
    ("Скорость и поведение", "nudge_max", "int", "Напоминание через, мин до"),
    ("Скорость и поведение", "memory_enabled", "bool", "Сжимать память в 4:00 и 16:00"),
    ("Скорость и поведение", "memory_keep", "int", "Свежих реплик не сжимать"),
    ("Скорость и поведение", "gate_enabled", "bool", "Подписываться, когда чат просит (плашка «подпишитесь на каналы»)"),
    ("Опечатки", "typo_enabled", "bool", "Делать опечатки"),
    ("Опечатки", "typo_chance", "int", "Шанс опечатки в сообщении, %"),
    ("Опечатки", "typo_fix_delay", "range", "Исправить через, сек"),
    ("Опечатки", "typo_leave_pct", "int", "Оставить без исправления, %"),
    ("Модели", "model", "str", "Модель DeepSeek"),
    ("Модели", "vision_enabled", "bool", "Рассматривать фото и видео"),
    ("Модели", "vision_model", "str", "Модель для изображений"),
    ("Промты", "persona", "text", "Промт (кто вы, как пишете, правила общения)"),
    ("Сознание", "smart_session", "bool", "Воронка: предложение и перевод на другой аккаунт"),
    ("Сознание", "offer_after_msgs", "int", "Через сколько сообщений бота предлагать покупку"),
    ("Сознание", "redirect_after_msgs", "int", "Через сколько сообщений бота после покупки переводить на другой аккаунт"),
    ("Сознание", "redirect_link", "str", "Ссылка на другой аккаунт"),
    ("Сознание", "redirect_after", "text", "Что сказать при переводе на другой аккаунт"),
    ("Сознание", "purchase_channel", "str", "Канал покупок (id пользователей)"),
    ("Сознание", "purchase_reaction", "text", "Как реагировать на покупку"),
    ("Предложение", "offer_what", "text", "Что вы предлагаете"),
    ("Предложение", "offer_price", "str", "Цена и условия"),
    ("Предложение", "offer_perks", "text", "Что получит человек (чем заманить)"),
    ("Предложение", "offer_link", "str", "Ссылка"),
    ("Предложение", "offer_extra", "text", "Как подавать предложение (необязательно)"),
    ("Звёзды и подарки", "gifts_auto_sell", "bool", "Сразу продавать подаренные (не уникальные) подарки на звёзды"),
    ("Звёзды и подарки", "stars_enabled", "bool", "Раз в час отправлять весь баланс звёзд платной реакцией на пост"),
    ("Звёзды и подарки", "stars_post", "str", "Пост для звёзд: t.me/канал/ID. Задавайте только на главном аккаунте - через час подхватят остальные"),
    ("Звёзды и подарки", "folder_sync_enabled", "bool", "Раз в час вступать/выходить из групп и каналов вслед за папками главного аккаунта"),
    ("Отчёты", "report_chat", "str", "Куда в 22:00 присылать отчёт о звёздах за сутки (пусто - Избранное); @имя/id чата, у каждого аккаунта свой"),
    ("Отчёты", "report_channel", "str", "Свой публичный канал с платными постами (t.me/канал) - его доход от платных реакций тоже попадёт в отчёт"),
    ("Отчёты", "report_private_channel", "str", "Свой приватный платный канал (ссылка на канал) - доход от платного входа тоже попадёт в отчёт"),
]

CHAT_SETTINGS = [
    ("title", "str", "Название"),
    ("enabled", "bool", "Включён"),
    ("mode", "mode", "Режим (имя / смысл / сам)"),
    ("activity", "int", "Активность в режиме «сам», %"),
    ("aliases", "str", "Как к вам обращаются (через запятую)"),
    ("prompt", "text", "Промт чата"),
    ("max_per_hour", "int", "Макс. ответов в час"),
    ("delay", "range", "Задержка перед ответом, сек"),
    ("debounce", "range", "Ждать, пока затихнут, сек"),
    ("typing_speed", "float", "Скорость печати, симв/сек"),
    ("hours_enabled", "bool", "Только в активные часы"),
    ("hours_start", "int", "Часы: с"),
    ("hours_end", "int", "Часы: до"),
    ("pause_minutes", "int", "Пауза после вашего сообщения, мин"),
    ("history_limit", "int", "Сколько реплик видит нейросеть"),
    ("reply_to", "bool", "Отвечать «ответом» на сообщение"),
]

MODE_ALIASES = {"mention": "mention", "имя": "mention", "name": "mention", "1": "mention",
                "context": "context", "смысл": "context", "смыслу": "context", "2": "context",
                "smart": "smart", "сам": "smart", "авто": "smart", "3": "smart"}
MODE_TITLES = {"mention": "только по имени/@/ответу", "context": "по смыслу (в т.ч. без имени)",
               "smart": "участвует сам"}
TRUE_WORDS = {"on", "1", "да", "вкл", "включить", "true", "yes", "+", "включи", "включен", "включён"}
FALSE_WORDS = {"off", "0", "нет", "выкл", "выключить", "false", "no", "-", "выключи", "выключен"}

ADMIN_HELP = """Команды (пишите их в «Избранное» или в админ-чат, ответ придёт сюда же):

ОБЩЕЕ
/status — состояние бота
/on, /off — включить / выключить ответы
/log [N] — последние строки журнала
/people — с кем бот общается (id, имя, этап)
/purchases [ССЫЛКА] — канал покупок (id купивших): подключить или обновить

НАСТРОЙКИ
/s — список всех настроек с номерами
/s 4 — показать настройку №4
/s 4 8 — поставить настройке №4 значение 8
/s скорость 8 — то же, можно по названию
/s persona — показать промт (его можно менять и через /prompt, см. ниже)
/preset быстро | естественно | медленно

ДЛИННЫЙ ПРОМТ (Telegram не принимает сообщения длиннее 4096 символов)
/prompt — режим ввода: присылайте промт частями, в конце /save (отмена: /cancel)
/prompt add — то же, но дописать к текущему
/prompt show — показать текущий промт
Либо пришлите файл .txt с подписью /prompt (или /prompt add)
/chatprompt N — то же для группового чата №N из /chats

РАССЫЛКА В ЧАТЫ ИЗ ПАПКИ
/folders — пронумерованный список ваших папок
/rset folder 3 (или 3,5,7 — несколько по очереди) — выбрать папку(и); /rchats — какие чаты видны
/rset delay 120 180 — пауза между чатами, сек; /rset repeat on|off; /rset round 30 60 — пауза между кругами, мин
/rset alert @имя — кому присылать уведомления (me — себе)
/notify — какие уведомления присылать (/notify 2 off); получатель может писать это вам в личку
/add — режим добавления: всё присланное попадёт в пул, в конце /done
/list — пул, /del N — убрать №N, /clear — очистить
/rstart — запустить, /rstop — остановить, /rstatus — состояние
Любую из команд рассылки выше можно выполнить сразу на всех аккаунтах: добавьте "all" (после "r", если
оно есть первым): /rallstart, /rallstop, /rallstatus, /rallset …, /rallchats, /rallfolders, /alladd,
/alldone, /alllist, /alldel, /allclear, /allallow, /alldisallow, /allallowed, /allnotify — можно написать
с любого аккаунта, выполнится на всех сразу.
/allow ID, /disallow ID, /allowed — кто ещё может управлять рассылкой (в личке)

ЧАТЫ (группы)
/chats — список подключённых групп
/chat add — показать группы аккаунта, /chat add 2 — подключить
/chat 1 — все настройки чата №1
/chat 1 mode смысл — изменить настройку (/chat 1 prompt — как в /s)
/chat 1 on | off | del

МЕДИА
/channel ССЫЛКА — подключить канал с медиа, /sync — обновить из канала
/media — список, /media del ключ — удалить
Чтобы добавить: отправьте сюда файл с подписью «/media когда это уместно отправить»

ПАМЯТЬ И ЛЮДИ
/memory — сжать память сейчас, /memory show ID — что бот помнит о человеке
/forget all да — стереть всю память, /forget ID — одного человека
/reset ID — сбросить этап воронки и счётчик сообщений
/pause ID минут, /resume ID — пауза бота в чате
/block ID, /unblock ID — заблокировать / разблокировать в Telegram"""


ADMIN_SAY = contextvars.ContextVar("admin_say", default=None)


class AdminMixin:
    def admin_ids(self):
        out = {getattr(self, "me_id", None)}
        raw = str(self.cfg.get("admin_chat", "")).strip()
        try:
            a = int(raw)
            out.add(a)
            out.add(int("-100" + str(abs(a))))
        except ValueError:
            pass
        out.discard(None)
        return out

    def admin_main(self):
        try:
            return int(str(self.cfg.get("admin_chat", "")).strip())
        except ValueError:
            return None

    async def say(self, chat, text):
        text = text.strip() or "(пусто)"
        fn = ADMIN_SAY.get()
        if fn:  # команда пришла через бота-панель — отвечаем туда
            return await fn(text)
        while text:
            part, text = text[:3800], text[3800:]
            msg = await self.client.send_message(chat, "🤖 " + part, parse_mode=None)
            self.admin_sent.add(msg.id)

    def cfg_changed(self):
        if self.save_cb:
            self.save_cb()
        if self.cfg_cb:
            self.cfg_cb()

    # ---- разбор значений ----
    @staticmethod
    def fmt(v):
        if isinstance(v, bool):
            return "вкл" if v else "выкл"
        if isinstance(v, (list, tuple)):
            return " — ".join(str(x) for x in v)
        s = str(v)
        return s if s else "(пусто)"

    def parse_value(self, typ, raw):
        raw = raw.strip()
        if typ == "bool":
            w = raw.lower()
            if w in TRUE_WORDS:
                return True
            if w in FALSE_WORDS:
                return False
            raise ValueError("нужно «вкл» или «выкл»")
        if typ == "int":
            return int(float(raw.replace(",", ".")))
        if typ == "float":
            return float(raw.replace(",", "."))
        if typ == "range":
            nums = re.findall(r"\d+(?:[.,]\d+)?", raw)
            if len(nums) != 2:
                raise ValueError("нужно два числа, например: 15 90")
            a, b = (float(x.replace(",", ".")) for x in nums)
            return [min(a, b), max(a, b)]
        if typ == "mode":
            m = MODE_ALIASES.get(raw.lower())
            if not m:
                raise ValueError("режим: имя, смысл или сам")
            return m
        if typ in ("str", "text"):
            return "" if raw.lower() in ("пусто", "-", "очистить") else raw
        raise ValueError("неизвестный тип")

    def find_ref(self, ref, items, key_i, label_i):
        """Находит запись по номеру, ключу или части названия. Возвращает (индекс, список кандидатов)."""
        r = ref.strip().lower()
        if r.isdigit() and 1 <= int(r) <= len(items):
            return int(r) - 1, []
        for i, it in enumerate(items):
            if it[key_i].lower() == r:
                return i, []
        cands = [i for i, it in enumerate(items) if r and (r in it[key_i].lower() or r in it[label_i].lower())]
        if len(cands) == 1:
            return cands[0], []
        return None, cands

    def check_setting(self, key, val, cfg):
        if key in ("hours_start", "hours_end") and not 0 <= val <= 23:
            raise ValueError("час от 0 до 23")
        if key == "timezone":
            ZoneInfo(val)
        if key in ("typing_speed",) and val < 0.5:
            raise ValueError("не меньше 0.5")
        if key == "memory_keep" and val < 6:
            raise ValueError("не меньше 6")
        if key in ("nudge_min", "nudge_max") and val < 1:
            raise ValueError("не меньше 1 минуты")
        if key in ("history_limit",) and not 4 <= val <= 200:
            raise ValueError("от 4 до 200")
        if key in ("typo_chance", "typo_leave_pct") and not 0 <= val <= 100:
            raise ValueError("от 0 до 100")
        if key == "activity" and not 0 <= val <= 100:
            raise ValueError("от 0 до 100")
        if key == "smart_session" and val and not (cfg.get("offer_link") and (cfg.get("offer_what") or cfg.get("offer_about"))):
            raise ValueError("сначала заполните предложение: /s offer_link ссылка и /s offer_what что продаёте")
        if key in ("offer_after_msgs", "redirect_after_msgs") and not 1 <= val <= 10000:
            raise ValueError("от 1 до 1000")
        if key == "offer_max_unclear" and not 0 <= val <= 10:
            raise ValueError("от 0 до 10")

    # ---- настройки ----
    def settings_overview(self):
        lines, sect = [], None
        for i, (sec, key, typ, label) in enumerate(SETTINGS, 1):
            if sec != sect:
                sect = sec
                lines.append(f"\n— {sec} —")
            v = self.cfg.get(key, "")
            if typ == "text":
                v = (str(v)[:40] + "…") if len(str(v)) > 40 else v
            lines.append(f"{i}. {label}: {self.fmt(v)}")
        lines.append("\nИзменить: /s НОМЕР ЗНАЧЕНИЕ  (например /s 4 8). Подробнее: /help")
        return "\n".join(lines)

    async def cmd_settings(self, chat, arg, reptext):
        if not arg:
            return await self.say(chat, self.settings_overview())
        ref, _, val = arg.partition(" ")
        idx, cands = self.find_ref(ref, SETTINGS, 1, 3)
        if idx is None:
            if cands:
                return await self.say(chat, "Подходит несколько:\n" + "\n".join(
                    f"{i + 1}. {SETTINGS[i][3]}" for i in cands) + "\nУточните номер.")
            return await self.say(chat, "Не нашёл такую настройку. Список: /s")
        sec, key, typ, label = SETTINGS[idx]
        val = (reptext or val).strip()
        if not val:
            cur = self.cfg.get(key, "")
            extra = ("\nИзменить: /s %d новый текст — или ответьте командой /s %d на сообщение с текстом" % (idx + 1, idx + 1)
                     if typ == "text" else f"\nИзменить: /s {idx + 1} значение")
            return await self.say(chat, f"{label}\n\n{self.fmt(cur)}{extra}")
        old = self.cfg.get(key)
        try:
            new = self.parse_value(typ, val)
            self.check_setting(key, new, self.cfg)
        except (ValueError, KeyError, Exception) as e:
            return await self.say(chat, f"❌ {label}: не получилось ({e})")
        self.cfg[key] = new
        self.cfg_changed()
        shown = (lambda v: (str(v)[:80] + "…") if typ == "text" and len(str(v)) > 80 else self.fmt(v))
        await self.say(chat, f"✅ {label}\n{shown(old)} → {shown(new)}")

    async def cmd_preset(self, chat, arg):
        a = arg.strip().lower()
        p = next((v for k, v in PRESET_CMDS.items() if a and k.startswith(a[:4])), None)
        if not p:
            return await self.say(chat, "Наборы: быстро, естественно, медленно. Пример: /preset естественно")
        self.cfg.update(json.loads(json.dumps(p)))
        self.cfg_changed()
        await self.say(chat, "✅ Набор применён: ждать %s с, ✓✓ через %s с, писать через %s с, скорость %s симв/с" % (
            p["debounce"], p["first_delay"], p["after_read_delay"], p["typing_speed"]))

    # ---- чаты ----
    def chat_list(self):
        return list((self.cfg.get("chats") or {}).items())

    async def cmd_chats(self, chat):
        items = self.chat_list()
        if not items:
            return await self.say(chat, "Групповых чатов пока нет. Добавить: /chat add")
        lines = []
        for i, (cid, c) in enumerate(items, 1):
            lines.append(f"{i}. {'✅' if c.get('enabled') else '⏸'} {c.get('title') or cid} — "
                         f"{MODE_TITLES.get(c.get('mode', 'smart'))} (id {cid})")
        lines.append("\nПодробнее: /chat 1. Добавить: /chat add")
        await self.say(chat, "\n".join(lines))

    async def cmd_chat(self, chat, arg, reptext):
        arg = arg.strip()
        if not arg:
            return await self.cmd_chats(chat)
        head, _, rest = arg.partition(" ")
        if head.lower() in ("add", "добавить"):
            return await self.chat_add(chat, rest.strip())
        items = self.chat_list()
        if not head.isdigit() or not 1 <= int(head) <= len(items):
            return await self.say(chat, "Укажите номер чата из /chats, например: /chat 1")
        cid, cc = items[int(head) - 1]
        full = dict(DEFAULT_CHAT)
        full.update(cc)
        title = cc.get("title") or cid
        if not rest.strip():
            lines = [f"Чат «{title}» (id {cid})"]
            for i, (key, typ, label) in enumerate(CHAT_SETTINGS, 1):
                v = full.get(key, "")
                if key == "mode":
                    v = MODE_TITLES.get(v, v)
                elif typ == "text":
                    v = (str(v)[:60] + "…") if len(str(v)) > 60 else v
                lines.append(f"{i}. {label}: {self.fmt(v)}")
            lines.append(f"\nИзменить: /chat {head} НОМЕР ЗНАЧЕНИЕ. Быстро: /chat {head} on | off | del")
            return await self.say(chat, "\n".join(lines))
        sub, _, val = rest.strip().partition(" ")
        low = sub.lower()
        if low in ("del", "удалить", "убрать"):
            self.cfg["chats"].pop(cid, None)
            self.cfg_changed()
            return await self.say(chat, f"🗑 Чат «{title}» убран из списка")
        if low in ("on", "off", "вкл", "выкл"):
            on = low in ("on", "вкл")
            if on and "[Опишите" in (full.get("prompt") or ""):
                return await self.say(chat, f"❌ Сначала заполните промт: /chat {head} prompt текст "
                                            "(или ответьте командой на сообщение с текстом)")
            cc["enabled"] = on
            self.cfg_changed()
            return await self.say(chat, f"✅ «{title}»: {'включён' if on else 'выключен'}")
        idx, cands = self.find_ref(sub, CHAT_SETTINGS, 0, 2)
        if idx is None:
            if cands:
                return await self.say(chat, "Подходит несколько:\n" + "\n".join(
                    f"{i + 1}. {CHAT_SETTINGS[i][2]}" for i in cands))
            return await self.say(chat, f"Не нашёл такую настройку. Список: /chat {head}")
        key, typ, label = CHAT_SETTINGS[idx]
        val = (reptext or val).strip()
        if not val:
            v = full.get(key, "")
            return await self.say(chat, f"{label}\n\n{MODE_TITLES.get(v, v) if key == 'mode' else self.fmt(v)}")
        try:
            new = self.parse_value(typ, val)
            self.check_setting(key, new, self.cfg)
            if key == "enabled" and new and "[Опишите" in (full.get("prompt") or ""):
                raise ValueError("сначала заполните промт")
        except Exception as e:
            return await self.say(chat, f"❌ {label}: не получилось ({e})")
        old = full.get(key)
        cc[key] = new
        self.cfg_changed()
        sh = lambda v: MODE_TITLES.get(v, v) if key == "mode" else ((str(v)[:80] + "…") if typ == "text" and len(str(v)) > 80 else self.fmt(v))
        await self.say(chat, f"✅ «{title}» — {label}\n{sh(old)} → {sh(new)}")

    async def chat_add(self, chat, arg):
        groups = await self.list_groups()
        have = set(self.cfg.get("chats", {}))
        groups = [g for g in groups if str(g["id"]) not in have and g["id"] not in self.admin_ids()]
        if not arg:
            if not groups:
                return await self.say(chat, "Новых групп нет: все уже добавлены (или аккаунт ни в одной не состоит).")
            self.add_candidates = groups
            return await self.say(chat, "Группы аккаунта:\n" + "\n".join(
                f"{i}. {g['title']} ({g['type']})" for i, g in enumerate(groups, 1)) +
                "\n\nПодключить: /chat add НОМЕР (можно несколько: /chat add 1 3)")
        cand = getattr(self, "add_candidates", None) or groups
        added = []
        for tok in re.findall(r"\d+", arg):
            i = int(tok)
            if 1 <= i <= len(cand) and str(cand[i - 1]["id"]) not in self.cfg.setdefault("chats", {}):
                g = cand[i - 1]
                c = json.loads(json.dumps(DEFAULT_CHAT))
                c.update(title=g["title"], type=g["type"], enabled=False)
                self.cfg["chats"][str(g["id"])] = c
                added.append(g["title"])
        if not added:
            return await self.say(chat, "Ничего не добавлено. Сначала посмотрите список: /chat add")
        self.cfg_changed()
        n = len(self.cfg["chats"])
        await self.say(chat, "✅ Добавлено: " + ", ".join(added) + f"\nЧат выключен, пока нет промта. Задайте его: "
                       f"/chat {n} prompt текст (или ответьте командой на сообщение с текстом), потом /chat {n} on")

    # ---- прочее ----
    async def cmd_status(self, chat):
        c = self.cfg
        chats = c.get("chats") or {}
        on = sum(1 for x in chats.values() if x.get("enabled"))
        lines = [f"Автоответчик: {'включён' if self.enabled else 'ВЫКЛЮЧЕН'}",
                 f"Ответов отправлено: {self.stats['replies']}",
                 f"Групповых чатов включено: {on} из {len(chats)}",
                 f"Воронка (предложение и перевод): {'вкл' if c.get('smart_session') else 'выкл'}",
                 f"Зрение: {'вкл' if c.get('vision_enabled') else 'выкл'}",
                 f"Напоминания: {'вкл' if c.get('nudge_enabled') else 'выкл'}; память: {'вкл' if c.get('memory_enabled') else 'выкл'}",
                 f"Скорость печати: {c.get('typing_speed')} симв/с; активные часы: "
                 + (f"{c.get('hours_start')}–{c.get('hours_end')}" if c.get("hours_enabled") else "круглосуточно"),
                 f"Сейчас у вас: {self.now().strftime('%H:%M')}"]
        paused = [(k, v) for k, v in self.paused_until.items() if v > time.time()]
        if paused:
            lines.append("На паузе: " + ", ".join(f"{self.names.get(k, k)} ({int((v - time.time()) / 60) + 1} мин)" for k, v in paused))
        lines.append("\nВсе команды: /help")
        await self.say(chat, "\n".join(lines))

    async def cmd_people(self, chat):
        rows = self.db.execute("SELECT chat, MAX(ts) FROM h WHERE chat>0 GROUP BY chat ORDER BY MAX(ts) DESC LIMIT 15").fetchall()
        if not rows:
            return await self.say(chat, "Пока ни с кем не общались.")
        out = []
        for cid, ts in rows:
            stage = self.dnd_get(cid)[1]
            ago = int((time.time() - ts) / 60)
            when = f"{ago} мин назад" if ago < 120 else f"{ago // 60} ч назад"
            out.append(f"{self.names.get(cid, '?')} — id {cid}, {when}" + (f", этап: {stage}" if stage != "free" else ""))
        await self.say(chat, "\n".join(out))

    async def cmd_media(self, chat, arg):
        items = self.cfg.get("media", [])
        a = arg.strip()
        if a.lower().startswith(("del ", "удалить ")):
            key = a.split(None, 1)[1].strip()
            hit = next((m for m in items if m["key"] == key), None)
            if not hit:
                return await self.say(chat, "Нет такого ключа. Список: /media")
            items.remove(hit)
            try:
                (self.dir / hit["file"]).unlink()
            except OSError:
                pass
            self.media_cache.pop(key, None)
            self.cfg_changed()
            return await self.say(chat, f"🗑 Удалено: {key}")
        if not items:
            return await self.say(chat, "Медиа пока нет. Добавить: отправьте сюда файл с подписью «/media когда его отправлять».")
        await self.say(chat, "\n".join(f"{m['key']} [{m['type']}] — {m['description']}" for m in items) +
                       "\n\nУдалить: /media del ключ")

    async def media_from_message(self, chat, msg, desc):
        if not desc.strip():
            return await self.say(chat, "Добавьте к файлу подпись: «/media когда это уместно отправить».")
        kind = ("photo" if msg.photo else "voice" if msg.voice else "video_note" if msg.video_note else
                "sticker" if msg.sticker else "video" if (msg.video or getattr(msg, "gif", None)) else "document")
        n, keys = 1, {m["key"] for m in self.cfg.get("media", [])}
        while f"{kind}_{n}" in keys:
            n += 1
        key = f"{kind}_{n}"
        (self.dir / "media").mkdir(exist_ok=True)
        path = await msg.download_media(file=str(self.dir / "media" / key))
        if not path:
            return await self.say(chat, "❌ Не удалось скачать файл.")
        self.cfg.setdefault("media", []).append({"key": key, "file": "media/" + Path(path).name, "type": kind,
                                                 "description": desc.strip(), "caption": ""})
        self.cfg_changed()
        await self.say(chat, f"✅ Медиа добавлено: {key} ({kind}). Бот отправит его, когда это подойдёт по смыслу: «{desc.strip()}»")

    def forget_data(self, chat=None):
        if chat is None:
            n = self.db.execute("SELECT COUNT(*) FROM h").fetchone()[0]
            for t in ("h", "dnd", "game", "sent_media"):
                self.db.execute(f"DELETE FROM {t}")
        else:
            n = self.db.execute("SELECT COUNT(*) FROM h WHERE chat=?", (chat,)).fetchone()[0]
            self.db.execute("DELETE FROM h WHERE chat=?", (chat,))
            self.db.execute("DELETE FROM dnd WHERE chat=?", (chat,))
            self.db.execute("DELETE FROM game WHERE chat=?", (chat,))
            self.db.execute("DELETE FROM sent_media WHERE chat=?", (chat,))
        self.db.commit()
        mem = self.dir / "memory"
        for f in ([mem / f"{chat}.txt"] if chat is not None else mem.glob("[!_]*.txt")):
            try:
                f.unlink()
            except OSError:
                pass
        self.reset_runtime(chat)
        self.nudge_due.clear() if chat is None else self.nudge_due.pop(chat, None)
        return n

    async def cmd_forget(self, chat, arg):
        a = arg.strip().lower().split()
        if not a:
            return await self.say(chat, "/forget ID — один человек, /forget all да — вся память.")
        if a[0] == "all":
            if len(a) < 2 or a[1] not in ("да", "yes", "ok"):
                return await self.say(chat, "Это сотрёт ВСЮ переписку и память. Подтвердите: /forget all да")
            n = self.forget_data(None)
            return await self.say(chat, f"✅ Вся память стёрта (записей: {n}). Блокировки в Telegram остаются: /unblock ID")
        try:
            cid = int(a[0])
        except ValueError:
            return await self.say(chat, "Нужен id (число из /people).")
        n = self.forget_data(cid)
        await self.say(chat, f"✅ Память о {self.names.get(cid, cid)} стёрта (записей: {n})")

    async def admin_cmd(self, event):
        chat = event.chat_id
        msg = event.message
        text = (event.raw_text or "").strip()
        if not text.startswith("/"):
            return
        parts = re.split(r"\s+", text, maxsplit=1)
        cmd = parts[0][1:].lower().split("@")[0]
        arg = parts[1].strip() if len(parts) > 1 else ""
        reptext = ""
        if getattr(msg, "is_reply", False):
            try:
                r = await msg.get_reply_message()
                if r is not None and not (r.raw_text or "").startswith("🤖"):
                    reptext = (r.raw_text or "").strip()
            except Exception:
                pass
        try:
            if await self.bc_cmd(chat, cmd, arg.split()):
                return
            if cmd == "prompt":
                await self.cmd_prompt(chat, arg, msg)
            elif cmd == "chatprompt":
                head, _, rest = arg.partition(" ")
                items = self.chat_list()
                if not head.isdigit() or not 1 <= int(head) <= len(items):
                    return await self.say(chat, "Формат: /chatprompt НОМЕР_ЧАТА (номер из /chats), дальше как у /prompt: "
                                                "add, show или сразу текст/файл")
                await self.cmd_prompt(chat, rest.strip(), msg, ("chat", items[int(head) - 1][0]))
            elif cmd == "save":
                await self.tc_save(chat)
            elif cmd == "cancel":
                self.text_collect = None
                await self.say(chat, "Ввод отменён, текст не изменён.")
            elif cmd in ("help", "menu", "помощь"):
                await self.say(chat, ADMIN_HELP)
            elif cmd == "status":
                await self.cmd_status(chat)
                await self.say(chat, self.bc_status())
            elif cmd in ("on", "off"):
                self.enabled = cmd == "on"
                await self.say(chat, f"✅ Автоответчик {'включён' if self.enabled else 'выключен'}")
            elif cmd in ("s", "set", "settings", "настройки"):
                await self.cmd_settings(chat, arg, reptext)
            elif cmd == "preset":
                await self.cmd_preset(chat, arg)
            elif cmd == "chats":
                await self.cmd_chats(chat)
            elif cmd == "chat":
                await self.cmd_chat(chat, arg, reptext)
            elif cmd == "media":
                if getattr(msg, "media", None) and not msg.web_preview:
                    await self.media_from_message(chat, msg, arg)
                else:
                    await self.cmd_media(chat, arg)
            elif cmd == "memory":
                if arg.lower().startswith("show"):
                    try:
                        cid = int(arg.split()[1])
                    except (IndexError, ValueError):
                        return await self.say(chat, "/memory show ID")
                    await self.say(chat, self.get_memory(cid) or "Выжимки о нём пока нет (она появляется в 4:00 и 16:00 или по /memory).")
                else:
                    await self.say(chat, "⏳ Сжимаю память…")
                    n = await self.compile_all(True)
                    await self.say(chat, f"✅ Готово. Сжато чатов: {n}")
            elif cmd in ("channel", "sync", "канал"):
                if cmd == "channel" and not arg:
                    cur = self.cfg.get("media_channel") or "не подключён"
                    return await self.say(chat, f"Канал с медиа: {cur}\n/channel ССЫЛКА — подключить, /sync — обновить")
                await self.say(chat, "⏳ Читаю канал…")
                await self.say(chat, await self.channel_sync(arg or None))
            elif cmd in ("purchases", "покупки"):
                if not arg:
                    cur = self.cfg.get("purchase_channel") or "не подключён"
                    n = self.db.execute("SELECT COUNT(*) FROM purchases").fetchone()[0]
                    return await self.say(chat, f"Канал покупок: {cur} (записей: {n})\n/purchases ССЫЛКА — подключить или обновить")
                await self.say(chat, "⏳ Читаю канал покупок…")
                await self.say(chat, await self.purchases_sync(None if arg in ("sync", "обновить") else arg))
            elif cmd in ("allnotify", "allуведомления"):
                await self.notify_cmd_all(chat, arg.split())
            elif cmd in ("notify", "уведомления"):
                await self.notify_cmd(chat, arg.split())
            elif cmd == "forget":
                await self.cmd_forget(chat, arg)
            elif cmd == "people":
                await self.cmd_people(chat)
            elif cmd == "log":
                n = int(arg) if arg.isdigit() else 20
                await self.say(chat, "\n".join(list(self.log_ring)[-min(n, 60):]) or "Журнал пуст.")
            elif cmd in ("block", "unblock"):
                if not re.fullmatch(r"-?\d+", arg):
                    return await self.say(chat, f"/{cmd} ID (id из /people)")
                cid = int(arg)
                if cmd == "block":
                    ok, err = await self.block_chat(cid)
                    if ok:
                        self.dnd_set(cid, 0, "blocked")
                else:
                    from telethon.tl.functions.contacts import UnblockRequest
                    try:
                        await self.client(UnblockRequest(id=await self.client.get_input_entity(cid)))
                        ok, err = True, ""
                        self.dnd_set(cid, 0, "free")
                    except Exception as e:
                        ok, err = False, f"{type(e).__name__}: {e}"
                await self.say(chat, ("✅ Готово" if ok else f"❌ Не удалось: {err}"))
            elif cmd == "reset":
                if not re.fullmatch(r"-?\d+", arg):
                    return await self.say(chat, "/reset ID")
                self.dnd_set(int(arg), 0, "free")
                self.funnel_set(int(arg), sessions=0, msgs=0)
                await self.say(chat, "✅ Этап воронки и счётчик сообщений сброшены")
            elif cmd == "pause":
                m = re.fullmatch(r"(-?\d+)\s+(\d+)", arg)
                if not m:
                    return await self.say(chat, "/pause ID минут")
                self.paused_until[int(m[1])] = time.time() + int(m[2]) * 60
                await self.say(chat, f"✅ Пауза {m[2]} мин")
            elif cmd == "resume":
                if not re.fullmatch(r"-?\d+", arg):
                    return await self.say(chat, "/resume ID")
                self.paused_until.pop(int(arg), None)
                await self.say(chat, "✅ Пауза снята")
            elif cmd == "paid":
                if re.fullmatch(r"-?\d+", arg):
                    self.dnd_set(int(arg), 0, "active")
                    await self.say(chat, "✅ Игры для этого человека разблокированы")
            else:  # /скорость 8, /typing_speed 8 — любая настройка прямо по имени
                idx, cands = self.find_ref(cmd, SETTINGS, 1, 3)
                if idx is not None:
                    await self.cmd_settings(chat, f"{idx + 1} {arg}".strip(), reptext)
                else:
                    await self.say(chat, "Не понял команду. Список: /help")
        except Exception as e:
            self.log(f"Админ-команда /{cmd}: {type(e).__name__} {e}")
            await self.say(chat, f"❌ Ошибка: {type(e).__name__}: {e}")


BC_DEFAULTS = {
    "folder": "", "folder_id": None,   # для старых конфигов и статуса (первая из списка folders)
    "folders": [],      # список папок по очереди: [{"id":.., "title":..}, ...] - /rset folder 2,5,7
    "delay_min": 120, "delay_max": 180,  # пауза между чатами, сек
    "repeat": False, "round_min": 30, "round_max": 60,  # круги и пауза между ними, мин
    "alert": "me",     # кому писать об удалениях: me / @username / id
    "allowed": [],     # id людей, которые тоже могут управлять рассылкой (в личке)
}
BC_TRACK_HOURS = 48    # сколько часов следим за удалением отправленных сообщений
BC_CHECK_EVERY = 90    # как часто проверять удаления, сек
BC_OWNER_ONLY = {"rset", "allow", "disallow", "allowed"}
BC_COMMANDS = {"add", "done", "list", "del", "clear", "folders", "rchats", "rset", "allow", "disallow",
               "allowed", "rstatus", "rstart", "rstop"}


def _all_cmd_name(cmd):
    """Имя "для всех аккаунтов сразу" этой команды: /rset -> /rallset, /rstart -> /rallstart,
    /notify -> /allnotify и т.п."""
    return ("r" + "all" + cmd[1:]) if cmd.startswith("r") else ("all" + cmd)


BC_ALL_MAP = {_all_cmd_name(c): c for c in BC_COMMANDS}  # "rallset" -> "rset", "rallstart" -> "rstart", ...


def _ftitle(f):
    t = getattr(f, "title", None)
    return getattr(t, "text", t)


NOTIFY_KINDS = [("deleted", "Удаление сообщения в чате"),
                ("gate_fail", "Не удалось подписаться на канал"),
                ("round_done", "Круг рассылки завершён"),
                ("removed", "Чат убран из папки рассылки"),
                ("gifts", "Подарок продан на звёзды"),
                ("stars", "Звёзды отправлены в пост"),
                ("errors", "Ошибки рассылки и DeepSeek")]
# ошибки, после которых подписаться уже не выйдет (временные лимиты и сбои сети сюда не входят)
GATE_FINAL = {"InviteHashExpiredError", "InviteHashInvalidError", "InviteHashEmptyError", "UsernameNotOccupiedError",
              "UsernameInvalidError", "ChannelPrivateError", "ChannelInvalidError", "ChannelsTooMuchError",
              "UserChannelsTooMuchError", "UserBannedInChannelError", "UserKickedError", "UsersTooMuchError",
              "ValueError"}


class BroadcastMixin:
    """Рассылка в чаты из папки Telegram. Состояние (пул, настройки, отслеживание) хранится в broadcast.json."""

    def bc_init(self):
        self.bc_file = self.dir / "broadcast.json"
        self.bc = {"settings": dict(BC_DEFAULTS), "pool": [], "tracked": []}
        try:
            data = json.loads(self.bc_file.read_text(encoding="utf-8"))
            self.bc["settings"].update(data.get("settings", {}))
            self.bc["pool"] = data.get("pool", [])
            self.bc["tracked"] = data.get("tracked", [])
        except Exception:
            pass
        self.bc_collect = False
        self.bc_task = None
        self.bc_reply = None
        self.bc_watch = None
        self.bc_removed, self.err_sent = set(), {}

    def bc_save(self):
        tmp = self.bc_file.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.bc, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, self.bc_file)

    def bc_running(self):
        return self.bc_task is not None and not self.bc_task.done()

    def bc_link(self, ent, msg_id=None):
        """Ссылка на чат (и на сообщение, если оно есть)."""
        tail = f"/{msg_id}" if msg_id else ""
        name = getattr(ent, "username", None) or next(
            (u.username for u in (getattr(ent, "usernames", None) or []) if getattr(u, "active", True)), None)
        if name:
            return f"https://t.me/{name}{tail}"
        kind = type(ent).__name__
        if kind.startswith("Channel"):  # приватный канал/супергруппа: откроется только у участников
            return f"https://t.me/c/{ent.id}/{msg_id or 1}"
        if kind == "User":
            return f"tg://user?id={ent.id}"
        return "без ссылки (обычная приватная группа)"

    async def bc_say(self, text):
        await self.say(self.bc_reply or self.me_id, text)

    def notify_on(self, kind):
        return bool(self.bc["settings"].get("notify", {}).get(kind, True))

    def is_alert_user(self, sender_id, username):
        target = str(self.bc["settings"]["alert"]).strip()
        if target.lstrip("-").isdigit():
            return int(target) == sender_id
        return target != "me" and bool(username) and target.lstrip("@").lower() == username.lower()

    async def notify_cmd(self, chat, args):
        """/notify — список; /notify 2 off — выключить; /notify all on — включить всё."""
        if args:
            ref, word = args[0].lower(), (args[1].lower() if len(args) > 1 else "")
            if ref in ("all", "все", "всё"):
                keys = [k for k, _ in NOTIFY_KINDS]
            elif ref.isdigit() and 1 <= int(ref) <= len(NOTIFY_KINDS):
                keys = [NOTIFY_KINDS[int(ref) - 1][0]]
            else:
                keys = []
            if not keys or word not in TRUE_WORDS | FALSE_WORDS:
                return await self.say(chat, "Пример: /notify 2 off или /notify all on. Список: /notify")
            cur = dict(self.bc["settings"].get("notify", {}))
            cur.update({k: word in TRUE_WORDS for k in keys})
            self.bc["settings"]["notify"] = cur
            self.bc_save()
        rows = [f"{i}. {'✅' if self.notify_on(k) else '❌'} {label}" for i, (k, label) in enumerate(NOTIFY_KINDS, 1)]
        await self.say(chat, "Уведомления:\n" + "\n".join(rows)
                       + "\n\nВыключить: /notify 2 off\nВключить: /notify 2 on\nВсе сразу: /notify all off")

    async def bc_fail(self, text):
        """Проблема рассылки: ответ тому, кто запускал, и уведомление получателю."""
        await self.bc_say(text)
        if str(self.bc["settings"]["alert"]).strip() != "me":
            await self.bc_notify("errors", text)

    async def bc_remove_from_folder(self, chat_id):
        """Убирает чат из папки рассылки и достаёт из архива. None — чата в папке нет."""
        from telethon import types, utils
        from telethon.tl.functions.messages import UpdateDialogFilterRequest
        from telethon.tl.functions.folders import EditPeerFoldersRequest
        from telethon.tl.types import InputFolderPeer
        fids = [x["id"] for x in self.bc["settings"].get("folders") or []] or (
            [self.bc["settings"]["folder_id"]] if self.bc["settings"]["folder_id"] is not None else [])
        avail = {f.id: f for f in await self.bc_filters()}
        folder = None
        for i in fids:  # сначала папка, где чат числится явно
            f = avail.get(i)
            if f and any(utils.get_peer_id(p) == chat_id for p in list(f.include_peers or []) + list(f.pinned_peers or [])):
                folder = f
                break
        if folder is None:  # иначе первая доступная выбранная папка (возможно, чат попал в неё по типу)
            folder = next((avail[i] for i in fids if i in avail), None)
        if folder is None:
            return None

        def same(p):
            try:
                return utils.get_peer_id(p) == chat_id
            except Exception:
                return False

        dialog = None
        for d in await self.client.get_dialogs():
            if utils.get_peer_id(d.entity) == chat_id:
                dialog = d
                break
        listed = any(same(p) for p in list(folder.include_peers or []) + list(folder.pinned_peers or []))
        by_type = False
        if dialog is not None and isinstance(folder, types.DialogFilter):
            probe = copy.copy(folder)  # архив, прочитанность и звук не должны мешать проверке
            probe.exclude_archived = probe.exclude_read = probe.exclude_muted = False
            by_type = (self.bc_category_match(probe, dialog, time.time())
                       and not any(same(p) for p in folder.exclude_peers or []))
        if not listed and not by_type:
            return None

        folder.include_peers = [p for p in folder.include_peers or [] if not same(p)]
        folder.pinned_peers = [p for p in folder.pinned_peers or [] if not same(p)]
        if by_type:
            folder.exclude_peers = list(folder.exclude_peers or []) + [await self.client.get_input_entity(chat_id)]
        self.bc_removed.add(chat_id)  # в текущем круге туда уже не писать
        name = utils.get_display_name(dialog.entity) if dialog else str(chat_id)
        link = self.bc_link(dialog.entity) if dialog else ""
        lines = []
        if dialog is not None and dialog.archived:
            try:
                peer = await self.client.get_input_entity(chat_id)
                await self.client(EditPeerFoldersRequest([InputFolderPeer(peer=peer, folder_id=0)]))
                lines.append("Достал из архива.")
            except Exception as e:
                lines.append(f"Не смог достать из архива: {type(e).__name__}")
        try:
            await self.client(UpdateDialogFilterRequest(id=folder.id, filter=folder))
            head = f"🗂 Чат «{name}» убран из папки «{_ftitle(folder)}»: не получилось подписаться."
        except Exception as e:
            head = (f"⚠️ Не смог убрать чат «{name}» из папки «{_ftitle(folder)}»: {type(e).__name__}. "
                    "В текущем круге пропускаю.")
        return "\n".join([head] + lines + ([link] if link else []))

    async def bc_notify(self, kind, text):
        if not self.notify_on(kind):
            self.log("Уведомление выключено: " + text.split("\n")[0])
            return
        target = str(self.bc["settings"]["alert"]).strip()
        try:
            if target == "me":
                return await self.bc_say(text)
            if target.lstrip("-").isdigit():
                target = int(target)
            await self.say(target, text)
        except Exception as e:
            await self.bc_say(f"Не смог написать на {target}: {type(e).__name__}\n{text}")

    # ---- папки и чаты ----
    async def bc_filters(self):
        from telethon.tl.functions.messages import GetDialogFiltersRequest
        res = await self.client(GetDialogFiltersRequest())
        flt = getattr(res, "filters", res)
        return [f for f in flt if hasattr(f, "include_peers")]

    async def bc_named_filters(self):
        return [f for f in await self.bc_filters() if _ftitle(f)]

    @staticmethod
    def bc_category_match(f, d, now):
        from telethon import types
        e = d.entity
        if isinstance(e, types.User):
            if e.is_self or e.deleted:
                return False
            ok = f.bots if e.bot else (f.contacts if e.contact else f.non_contacts)
        elif d.is_group:
            ok = f.groups
        elif d.is_channel:
            ok = f.broadcasts
        else:
            ok = False
        if not ok:
            return False
        if f.exclude_archived and d.archived:
            return False
        if f.exclude_read and not d.unread_count and not getattr(d.dialog, "unread_mark", False):
            return False
        if f.exclude_muted:
            until = getattr(getattr(d.dialog, "notify_settings", None), "mute_until", None)
            if hasattr(until, "timestamp"):
                until = until.timestamp()
            if until and until > now:
                return False
        return True

    async def bc_folder_chats(self, folder_id):
        """-> (список чатов или None, если папки нет; сколько чатов не удалось получить)"""
        from telethon import types, utils
        folders = [f for f in await self.bc_filters() if f.id == folder_id]
        if not folders:
            return None, 0
        by_id = {}
        for d in await self.client.get_dialogs():
            try:
                by_id[utils.get_peer_id(d.entity)] = d
            except Exception:
                pass
        chosen, missing = {}, 0
        for f in folders:
            peers = list(getattr(f, "pinned_peers", None) or []) + list(f.include_peers or [])
            for p in peers:
                try:
                    pid = utils.get_peer_id(p)
                except Exception:
                    continue
                if pid in chosen:
                    continue
                d = by_id.get(pid)
                if d is not None:
                    chosen[pid] = d.entity
                    continue
                try:
                    chosen[pid] = await self.client.get_entity(p)
                except Exception:
                    missing += 1
            if isinstance(f, types.DialogFilter):  # папка собрана по категориям
                excl = set()
                for p in f.exclude_peers or []:
                    try:
                        excl.add(utils.get_peer_id(p))
                    except Exception:
                        pass
                now = time.time()
                for pid, d in by_id.items():
                    if pid not in chosen and pid not in excl and self.bc_category_match(f, d, now):
                        chosen[pid] = d.entity
        return list(chosen.values()), missing

    # ---- рассылка ----
    async def bc_send_one(self, ent, msg):
        from telethon import errors
        for _ in range(2):
            try:
                return await self.client.send_message(ent, msg)
            except (errors.FloodWaitError, errors.SlowModeWaitError) as e:
                await asyncio.sleep(e.seconds + 5)
        return await self.client.send_message(ent, msg)

    async def bc_pick_message(self):
        pool = self.bc["pool"]
        while pool:
            mid = random.choice(pool)
            msg = await self.client.get_messages("me", ids=mid)
            if msg:
                return msg
            pool.remove(mid)  # удалено из Избранного
            self.bc_save()
        return None

    async def bc_round(self):
        from telethon import utils
        s = self.bc["settings"]
        folders = s.get("folders") or ([{"id": s["folder_id"], "title": s["folder"]}]
                                        if s.get("folder_id") is not None else [])
        if not folders:
            await self.bc_fail("Папка не выбрана или не найдена. Список: /folders, выбор: /rset folder НОМЕР[,НОМЕР...]")
            return False
        msg = await self.bc_pick_message()
        if msg is None:
            await self.bc_fail("Пул сообщений пуст. Добавьте сообщения: /add")
            return False
        self.bc_removed.clear()
        total_ok = total_chats = 0
        reports, any_chats = [], False
        for fi, finfo in enumerate(folders):
            chats, missing = await self.bc_folder_chats(finfo["id"])
            if chats is None:
                reports.append(f"«{finfo['title']}»: папка не найдена (возможно, удалена)")
                continue
            if not chats:
                reports.append(f"«{finfo['title']}»: пусто")
                continue
            any_chats = True
            note = f" (не удалось получить: {missing})" if missing else ""
            await self.bc_say(f"Папка «{finfo['title']}» ({fi + 1}/{len(folders)}): чатов {len(chats)}{note}. Начинаю.")
            ok, failed, skipped = 0, [], 0
            for i, ent in enumerate(chats):
                name = utils.get_display_name(ent)
                if utils.get_peer_id(ent) in self.bc_removed:
                    skipped += 1
                    continue
                try:
                    sent = await self.bc_send_one(ent, msg)
                    self.bc["tracked"].append({"chat": utils.get_peer_id(ent), "msg": sent.id, "title": name,
                                               "ts": time.time(), "link": self.bc_link(ent, sent.id)})
                    self.bc_save()
                    ok += 1
                except Exception as e:
                    failed.append(f"{name}: {type(e).__name__}\n{self.bc_link(ent)}")
                if i < len(chats) - 1:
                    await asyncio.sleep(random.uniform(s["delay_min"], s["delay_max"]))
            total_ok += ok
            total_chats += len(chats)
            line = f"«{finfo['title']}»: {ok} из {len(chats)}"
            if skipped:
                line += f", пропущено {skipped}"
            if failed:
                line += "\nНе удалось:\n" + "\n".join(failed)
            reports.append(line)
            if fi < len(folders) - 1:
                await asyncio.sleep(random.uniform(s["delay_min"], s["delay_max"]))
        if not any_chats:
            await self.bc_fail("Во всех выбранных папках нет чатов.")
            return False
        report = f"Круг завершён: отправлено {total_ok} из {total_chats}.\n" + "\n".join(reports)
        await self.bc_notify("round_done", report)
        return True

    async def bc_loop(self):
        try:
            while True:
                if not await self.bc_round():
                    return
                s = self.bc["settings"]
                if not s["repeat"]:
                    return
                pause = random.uniform(s["round_min"], s["round_max"]) * 60
                await self.bc_say(f"Следующий круг через {int(pause // 60)} мин.")
                await asyncio.sleep(pause)
        except asyncio.CancelledError:
            await self.bc_say("Рассылка остановлена.")
            raise
        except Exception as e:
            await self.bc_fail(f"Ошибка рассылки: {type(e).__name__}: {e}")

    # ---- слежение за удалениями ----
    async def bc_report_deleted(self, t):
        if t in self.bc["tracked"]:
            self.bc["tracked"].remove(t)
            self.bc_save()
            await self.bc_notify("deleted", f"⚠️ Сообщение удалено из чата «{t['title']}» (id {t['msg']})."
                                 + (f"\n{t['link']}" if t.get("link") else ""))

    async def bc_on_deleted(self, ev):
        for mid in ev.deleted_ids:
            for t in list(self.bc["tracked"]):
                if t["msg"] == mid and (ev.chat_id is None or ev.chat_id == t["chat"]):
                    await self.bc_report_deleted(t)

    async def bc_watcher(self):
        while True:
            await asyncio.sleep(BC_CHECK_EVERY)
            try:
                now = time.time()
                self.bc["tracked"] = [t for t in self.bc["tracked"] if now - t["ts"] < BC_TRACK_HOURS * 3600]
                by_chat = {}
                for t in self.bc["tracked"]:
                    by_chat.setdefault(t["chat"], []).append(t)
                for chat, items in by_chat.items():
                    try:
                        msgs = await self.client.get_messages(chat, ids=[t["msg"] for t in items])
                    except Exception:
                        continue
                    for t, m in zip(items, msgs):
                        if m is None:
                            await self.bc_report_deleted(t)
                    await asyncio.sleep(0.5)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.log(f"Слежение за удалениями: {type(e).__name__}: {e}")

    # ---- команды ----
    @staticmethod
    def bc_preview(m):
        if m is None:
            return "[удалено из Избранного]"
        txt = (m.raw_text or "").replace("\n", " ")[:50]
        return txt or "[медиа]"

    async def bc_pool_add(self, chat, msg):
        """Добавляет сообщение в пул рассылки (копия в Избранное, если оно пришло не оттуда)."""
        if chat != self.me_id:
            msg = await self.client.send_message("me", msg)
            self.admin_sent.add(msg.id)
        else:
            await asyncio.sleep(0.7)
        if msg.id in self.bc["pool"]:
            return
        self.bc["pool"].append(msg.id)
        self.bc_save()
        await self.say(chat, f"+1 (в пуле: {len(self.bc['pool'])})")

    async def bc_cmd(self, chat, cmd, args, is_owner=True):
        """Возвращает True, если команда относится к рассылке и обработана."""
        if cmd in BC_ALL_MAP:
            return await self.bc_cmd_all(chat, BC_ALL_MAP[cmd], args)
        if cmd not in BC_COMMANDS:
            return False
        from telethon import utils
        self.bc_reply = chat or self.me_id
        s = self.bc["settings"]
        if cmd in BC_OWNER_ONLY and not is_owner:
            await self.say(chat, "Эта команда доступна только владельцу аккаунта.")
        elif cmd == "add":
            self.bc_collect = True
            await self.say(chat, "Режим добавления включён. Присылайте сообщения для рассылки, в конце /done.")
        elif cmd == "done":
            self.bc_collect = False
            await self.say(chat, f"Готово. В пуле сообщений: {len(self.bc['pool'])}.")
        elif cmd == "list":
            if not self.bc["pool"]:
                return await self.say(chat, "Пул пуст.") or True
            msgs = await self.client.get_messages("me", ids=self.bc["pool"])
            await self.say(chat, "\n".join(f"{i}. {self.bc_preview(m)}" for i, m in enumerate(msgs, 1)))
        elif cmd == "del":
            try:
                n = int(args[0])
                self.bc["pool"].pop(n - 1)
                self.bc_save()
                await self.say(chat, f"Удалено. Осталось: {len(self.bc['pool'])}.")
            except Exception:
                await self.say(chat, "Формат: /del 3")
        elif cmd == "clear":
            self.bc["pool"] = []
            self.bc_save()
            await self.say(chat, "Пул очищен.")
        elif cmd == "folders":
            fl = await self.bc_named_filters()
            if not fl:
                await self.say(chat, "Папок не найдено.")
            else:
                await self.say(chat, "Папки:\n" + "\n".join(f"{i}. {_ftitle(f)}" for i, f in enumerate(fl, 1))
                               + "\n\nВыбрать: /rset folder НОМЕР (можно несколько через запятую: /rset folder 2,5,7 - "
                                 "рассылка пройдёт по ним по очереди)")
        elif cmd == "rchats":
            folders = s.get("folders") or ([{"id": s["folder_id"], "title": s["folder"]}]
                                            if s.get("folder_id") is not None else [])
            if not folders:
                return await self.say(chat, "Сначала выберите папку: /folders, затем /rset folder НОМЕР") or True
            blocks = []
            for finfo in folders:
                chats, missing = await self.bc_folder_chats(finfo["id"])
                if chats is None:
                    blocks.append(f"«{finfo['title']}»: папка не найдена (возможно, удалена)")
                    continue
                lines = [f"{i}. {utils.get_display_name(c)}" for i, c in enumerate(chats, 1)]
                head = f"«{finfo['title']}», чатов: {len(chats)}" + (f", не удалось получить: {missing}" if missing else "")
                blocks.append(head + "\n" + "\n".join(lines))
            await self.say(chat, "\n\n".join(blocks))
        elif cmd == "rset":
            await self.bc_set(chat, args)
        elif cmd in ("allow", "disallow"):
            try:
                uid = int(args[0])
            except (IndexError, ValueError):
                return await self.say(chat, "Формат: /allow 123456789") or True
            lst = s["allowed"]
            if cmd == "allow" and uid not in lst:
                lst.append(uid)
            if cmd == "disallow" and uid in lst:
                lst.remove(uid)
            self.bc_save()
            await self.say(chat, f"Допущены: {lst or 'никто'}")
        elif cmd == "allowed":
            await self.say(chat, f"Допущены: {s['allowed'] or 'никто'}")
        elif cmd == "rstatus":
            await self.say(chat, self.bc_status())
        elif cmd == "rstart":
            if self.bc_running():
                await self.say(chat, "Уже идёт. Остановить: /rstop")
            else:
                await self.say(chat, "Запускаю рассылку.")
                self.bc_task = asyncio.create_task(self.bc_loop())
        elif cmd == "rstop":
            if self.bc_running():
                self.bc_task.cancel()
            else:
                await self.say(chat, "Рассылка не запущена.")
        return True

    async def run_on_all_accounts(self, chat, header, call):
        """Выполняет call(eng) на каждом подключённом аккаунте, перехватывая его self.say (чтобы каждый
        аккаунт не слал сообщения в чужой для себя чат) и собирая результат в одну сводку для chat."""
        app = getattr(self, "app", None)
        if app is None:
            await self.say(chat, "Не вижу остальные аккаунты - команда работает только пока запущен "
                                  "менеджер нескольких аккаунтов.")
            return
        lines = [header]
        for aid, eng in list(app.eng.items()):
            name = app.name(aid)
            if eng is None or not getattr(eng, "me_id", None):
                lines.append(f"• {name}: пропущен (не в сети)")
                continue
            captured = []
            orig_say = eng.say

            async def _capture(c, t, _cap=captured):
                _cap.append(str(t))

            eng.say = _capture
            try:
                await call(eng)
                lines.append(f"• {name}: " + (" / ".join(captured) if captured else "готово"))
            except Exception as e:
                lines.append(f"• {name}: ошибка {type(e).__name__}: {e}")
            finally:
                eng.say = orig_say
        await self.say(chat, "\n".join(lines))

    async def bc_cmd_all(self, chat, real_cmd, args):
        header = (f"/{real_cmd} " + " ".join(args)).strip() + " — на всех аккаунтах:"
        await self.run_on_all_accounts(chat, header,
                                        lambda eng: eng.bc_cmd(chat, real_cmd, list(args), is_owner=True))
        return True

    async def notify_cmd_all(self, chat, args):
        header = (f"/notify " + " ".join(args)).strip() + " — на всех аккаунтах:"
        await self.run_on_all_accounts(chat, header, lambda eng: eng.notify_cmd(chat, list(args)))

    def bc_status(self):
        s = self.bc["settings"]
        folders_txt = ", ".join(f"«{x['title']}»" for x in s.get("folders") or []) or (s["folder"] or "—")
        return (f"Рассылка: {'идёт' if self.bc_running() else 'не запущена'}\nСообщений в пуле: {len(self.bc['pool'])}\n"
                f"Папки (по очереди): {folders_txt}\nПауза между чатами: {s['delay_min']}–{s['delay_max']} сек\n"
                f"Повтор кругов: {'да' if s['repeat'] else 'нет'} (пауза {s['round_min']}–{s['round_max']} мин)\n"
                f"Оповещения об удалении: {s['alert']}")

    async def bc_set(self, chat, args):
        s = self.bc["settings"]
        if not args:
            return await self.say(chat, "Формат: /rset <параметр> <значение>: folder НОМЕР[,НОМЕР...] (по очереди), "
                                        "delay ОТ ДО, repeat on|off, round ОТ ДО (минуты), alert me|@имя|id")
        key, vals = args[0].lower(), args[1:]
        try:
            if key == "folder":
                fl = await self.bc_named_filters()
                nums = [int(x) for x in re.split(r"[,\s]+", " ".join(vals)) if x.strip()]
                if not nums or any(not (1 <= n <= len(fl)) for n in nums):
                    return await self.say(chat, "Нет папки с таким номером. Список: /folders")
                chosen = [fl[n - 1] for n in nums]
                s["folders"] = [{"id": f.id, "title": _ftitle(f)} for f in chosen]
                s["folder_id"], s["folder"] = chosen[0].id, _ftitle(chosen[0])
            elif key in ("delay", "round"):
                lo = float(vals[0])
                hi = float(vals[1]) if len(vals) > 1 else lo
                if lo > hi:
                    lo, hi = hi, lo
                s[f"{key}_min"], s[f"{key}_max"] = lo, hi
            elif key == "repeat":
                s["repeat"] = vals[0].lower() in ("on", "1", "да", "yes", "true", "вкл")
            elif key == "alert":
                s["alert"] = vals[0]
            else:
                return await self.say(chat, "Неизвестный параметр. /help")
        except (IndexError, ValueError):
            return await self.say(chat, "Неверное значение. /help")
        self.bc_save()
        await self.say(chat, "Сохранено. /rstatus")

    async def bc_allowed_message(self, event):
        """Личное сообщение от человека, допущенного к рассылке."""
        chat = event.chat_id
        text = (event.raw_text or "").strip()
        if text.startswith("/"):
            parts = text[1:].split()
            cmd = parts[0].lower().split("@")[0]
            if not await self.bc_cmd(chat, cmd, parts[1:], is_owner=False):
                await self.say(chat, "Не знаю такой команды.")
        elif self.bc_collect:
            saved = await self.client.send_message("me", event.message)  # копия в Избранное
            self.admin_sent.add(saved.id)
            self.bc["pool"].append(saved.id)
            self.bc_save()
            await self.say(chat, f"+1 (в пуле: {len(self.bc['pool'])})")


class LongTextMixin:
    """Длинные тексты (промты). Telegram не принимает сообщение длиннее 4096 символов, поэтому текст можно прислать
    несколькими сообщениями (режим /prompt ... /save) или файлом .txt."""

    @staticmethod
    def tc_tokens(n):
        return int(n / 2.6)

    async def tc_payload(self, msg):
        """Текст из сообщения: сам текст или содержимое прикреплённого .txt/.md файла."""
        doc = getattr(msg, "document", None)
        if doc is not None and not getattr(msg, "web_preview", None):
            name = ""
            for a in getattr(doc, "attributes", []) or []:
                name = getattr(a, "file_name", "") or name
            mime = getattr(doc, "mime_type", "") or ""
            if mime.startswith("text/") or name.lower().endswith((".txt", ".md", ".text")):
                if (getattr(doc, "size", 0) or 0) > 2_000_000:
                    raise ValueError("файл больше 2 МБ")
                data = await msg.download_media(file=bytes)
                return data.decode("utf-8-sig", errors="replace").strip()
        return (msg.raw_text or "").strip()

    def tc_target(self, target):
        """-> (название, текущее значение)"""
        if target[0] == "persona":
            return "Промт", self.cfg.get("persona", "")
        cc = (self.cfg.get("chats") or {}).get(target[1]) or {}
        return f"Промт чата «{cc.get('title') or target[1]}»", cc.get("prompt", "")

    def tc_apply(self, target, text):
        if target[0] == "persona":
            self.cfg["persona"] = text
        else:
            self.cfg["chats"][target[1]]["prompt"] = text
        self.cfg_changed()

    async def tc_start(self, chat, target, add):
        label, cur = self.tc_target(target)
        self.text_collect = {"target": target, "parts": [], "base": cur if add else "", "chat": chat}
        await self.say(chat, f"✍️ {label}: режим ввода ({'добавление к текущему' if add else 'замена'}).\n"
                             "Присылайте текст частями (по сообщению до 4096 символов) или файлом .txt. "
                             "Когда всё отправлено: /save. Отмена: /cancel.")

    async def tc_add(self, chat, event):
        tc = self.text_collect
        try:
            part = await self.tc_payload(event.message)
        except Exception as e:
            return await self.say(chat, f"❌ Не прочитал файл: {e}")
        if not part:
            return
        tc["parts"].append(part)
        total = sum(len(p) for p in tc["parts"])
        await self.say(chat, f"📥 часть {len(tc['parts'])}, всего {total} симв. Продолжайте или /save")

    async def tc_save(self, chat):
        tc = self.text_collect
        if not tc:
            return await self.say(chat, "Режим ввода не включён. Начать: /prompt")
        self.text_collect = None
        if not tc["parts"]:
            return await self.say(chat, "Ничего не получено, текст не изменён.")
        text = "\n".join(([tc["base"]] if tc["base"] else []) + tc["parts"]).strip()
        label, _ = self.tc_target(tc["target"])
        self.tc_apply(tc["target"], text)
        await self.say(chat, f"✅ {label} сохранён: {len(text)} симв. (≈{self.tc_tokens(len(text))} токенов на каждый ответ). "
                             "Посмотреть: /prompt show")

    async def cmd_prompt(self, chat, arg, msg, chat_target=None):
        """/prompt, /prompt add, /prompt show, /prompt текст; то же для чата: /chatprompt N."""
        target = chat_target or ("persona",)
        label, cur = self.tc_target(target)
        low = arg.lower()
        if low in ("show", "показать", "покажи"):
            return await self.say(chat, f"{label} ({len(cur)} симв.):\n\n{cur or '(пусто)'}")
        add = low.startswith(("add", "доб"))
        inline = arg.partition(" ")[2].strip() if add else ("" if not arg else arg)
        doc_text = ""
        if getattr(msg, "document", None) is not None:
            try:
                doc_text = await self.tc_payload(msg)
            except Exception as e:
                return await self.say(chat, f"❌ Не прочитал файл: {e}")
            if doc_text == (msg.raw_text or "").strip():
                doc_text = ""  # это просто подпись
        new = doc_text or inline
        if new:
            text = (cur + "\n" + new).strip() if add and cur else new
            self.tc_apply(target, text)
            return await self.say(chat, f"✅ {label} сохранён: {len(text)} симв. (≈{self.tc_tokens(len(text))} токенов на ответ)")
        await self.tc_start(chat, target, add)


GATE_WORDS = re.compile(r"подпиш|подписа|вступ|присоедин|канал|subscribe|join|channel", re.I)
GATE_CONFIRM = re.compile(r"провер|подписал|готов|вступил|продолж|check|done|verif|joined|continue|я с вами", re.I)
GATE_RESERVED = {"share", "addstickers", "addemoji", "proxy", "socks", "joinchat", "c", "s", "iv", "login", "setlanguage"}
GATE_LINK = re.compile(r"(?:https?://)?(?:t|telegram)\.me/(\+[\w-]+|joinchat/[\w-]+|[A-Za-z]\w{3,})(?:/\d+)?(?:\?(?:start|startgroup)=([\w-]+))?", re.I)


class StarsMixin:
    """Продажа подаренных подарков на звёзды и ежечасная отправка звёзд платной реакцией на пост.
    Платные реакции и перевод подарков в звёзды - свежие методы Telegram API; если их нет в установленной
    версии Telethon, бот пишет об этом в лог и в ошибки, а не падает."""

    GIFT_STAR_POST = re.compile(r"t(?:elegram)?\.me/(?:c/(\d+)|([A-Za-z0-9_]{3,}))/(\d+)", re.I)
    CHANNEL_REF = re.compile(r"t(?:elegram)?\.me/(?:c/(\d+)|([A-Za-z0-9_]{3,}))|^@([A-Za-z0-9_]{3,})$", re.I)

    async def handle_gift_action(self, event):
        if not self.cfg.get("gifts_auto_sell", True):
            return
        m = event.message
        if type(getattr(m, "action", None)).__name__ != "MessageActionStarGift":
            return  # уникальные (NFT) подарки так не продаются - это отдельный, более сложный механизм
        who = self.names.get(event.chat_id, event.chat_id)
        try:
            from telethon.tl import functions
            from telethon.tl.types import InputSavedStarGiftUser
            fn = getattr(functions.payments, "ConvertStarGiftRequest", None)
            if fn is None:
                raise RuntimeError("в этой версии Telethon нет ConvertStarGiftRequest - обновите библиотеку")
            await self.client(fn(stargift=InputSavedStarGiftUser(msg_id=m.id)))
            self.log(f"Подарок от {who} продан на звёзды")
            await self.bc_notify("gifts", f"🎁 Подарок от {who} сразу продан на звёзды.")
        except Exception as e:
            self.log(f"Не смог продать подарок от {who}: {type(e).__name__}: {e}")
            await self.bc_notify("errors", f"⚠️ Не смог продать подарок от {who}: {type(e).__name__}: {e}")

    def parse_stars_post(self, link):
        g = self.GIFT_STAR_POST.search(str(link or ""))
        if not g:
            return None
        cid, uname, mid = g.groups()
        return ("channel", int(cid)) if cid else ("name", uname), int(mid)

    def parse_channel_ref(self, link):
        """Ссылка на сам канал (без привязки к посту): t.me/канал, t.me/c/ID, t.me/канал/123 или @канал."""
        link = str(link or "").strip()
        if not link:
            return None
        g = self.CHANNEL_REF.search(link)
        if not g:
            return None
        cid, uname, uname2 = g.groups()
        if cid:
            return ("channel", int(cid))
        return ("name", uname or uname2)

    async def resolve_channel_ref(self, kind, ref):
        """Превращает (kind, ref) из parse_stars_post/parse_channel_ref в реальную сущность Telegram."""
        if kind == "channel":
            from telethon import utils
            cid = -1000000000000 - ref  # так Telethon превращает channel_id в общий peer id
            ent = next((d.entity for d in await self.client.get_dialogs()
                        if utils.get_peer_id(d.entity) == cid), None)
            if ent is None:  # не в списке диалогов (не прокручено/не было сообщений) - пробуем напрямую
                try:
                    ent = await self.client.get_entity(int(f"-100{ref}"))
                except ValueError as e:
                    raise RuntimeError("не вижу этот канал с этого аккаунта, хотя ссылка на него приватная "
                                        "(t.me/c/ID) - откройте канал в Telegram на этом аккаунте один раз, "
                                        "чтобы он попал в список чатов, либо укажите публичную ссылку "
                                        "вида t.me/имя_канала") from e
            return ent
        return await self.client.get_entity(ref)

    async def get_stars_balance(self):
        from telethon.tl import functions
        me = await self.client.get_input_entity("me")
        fn = getattr(functions.payments, "GetStarsStatusRequest", None)
        if fn is None:
            raise RuntimeError("в этой версии Telethon нет GetStarsStatusRequest - обновите библиотеку")
        res = await self.client(fn(peer=me))
        return int(getattr(getattr(res, "balance", None), "amount", 0) or 0)

    async def send_hourly_stars(self):
        parsed = self.parse_stars_post(self.cfg.get("stars_post", ""))
        if not parsed:
            self.log("Отправка звёзд включена, но ссылка на пост (stars_post) не задана или неверна")
            return
        (kind, ref), msg_id = parsed
        try:
            balance = await self.get_stars_balance()
            if balance <= 0:
                self.log("Отправка звёзд: баланс пуст, пропускаю этот час")
                return
            ent = await self.resolve_channel_ref(kind, ref)
            from telethon.tl import functions
            fn = getattr(functions.messages, "SendPaidReactionRequest", None)
            if fn is None:
                raise RuntimeError("в этой версии Telethon нет SendPaidReactionRequest - обновите библиотеку")
            peer = await self.client.get_input_entity(ent)
            # Для messages.sendPaidReaction Telegram требует особый формат random_id: старшие 32 бита должны
            # быть равны текущему unix-времени (иначе сервер отвечает RANDOM_ID_EXPIRED). Обычный случайный
            # helpers.generate_random_long() этому не соответствует и поэтому гарантированно не подходил -
            # вот почему повторные попытки со "свежим" случайным random_id раньше не помогали ни разу.
            import time, random as _random
            for attempt in range(3):
                rid = (int(time.time()) << 32) | _random.getrandbits(32)
                try:
                    await self.client(fn(peer=peer, msg_id=msg_id, random_id=rid, count=balance, private=False))
                    break
                except Exception as e:
                    if type(e).__name__ == "RandomIdExpiredError" or "RANDOM_ID_EXPIRED" in str(e):
                        if attempt == 2:
                            raise
                        continue
                    raise
            self.log(f"Отправлено {balance} ⭐ в пост рассылки")
            await self.bc_notify("stars", f"⭐ Отправлено {balance} звёзд в пост рассылки.")
        except Exception as e:
            self.log(f"Не смог отправить звёзды: {type(e).__name__}: {e}")
            await self.bc_notify("errors", f"⚠️ Не смог отправить звёзды: {type(e).__name__}: {e}")

    async def stars_earned_since(self, ref, since_ts):
        """Сумма входящих звёздных транзакций с момента since_ts (unix-время). ref: пусто/None - свой аккаунт,
        иначе ссылка на канал (t.me/канал, @канал, t.me/c/ID, t.me/канал/ID - id поста просто игнорируется)."""
        from telethon.tl import functions
        fn = getattr(functions.payments, "GetStarsTransactionsRequest", None)
        if fn is None:
            raise RuntimeError("в этой версии Telethon нет GetStarsTransactionsRequest - обновите библиотеку")
        if ref:
            parsed = self.parse_channel_ref(ref)
            if not parsed:
                raise RuntimeError(f"не разобрал ссылку на канал: {ref!r}")
            ent = await self.resolve_channel_ref(*parsed)
            peer = await self.client.get_input_entity(ent)
        else:
            peer = await self.client.get_input_entity("me")
        total, offset = 0, ""
        for _ in range(50):  # защита от бесконечной пагинации
            res = await self.client(fn(peer=peer, offset=offset, limit=100))
            hist = list(getattr(res, "history", None) or [])
            if not hist:
                break
            reached_end = False
            for t in hist:
                ts = getattr(t, "date", None)
                ts = ts.timestamp() if hasattr(ts, "timestamp") else float(ts or 0)
                if ts < since_ts:
                    reached_end = True
                    break
                amt = getattr(t, "amount", None)
                amt = int(getattr(amt, "amount", amt) or 0)
                if amt > 0:  # интересуют только входящие (положительные) транзакции
                    total += amt
            if reached_end:
                break
            offset = getattr(res, "next_offset", "") or ""
            if not offset:
                break
        return total

    async def send_daily_report(self):
        since = time.time() - 86400
        lines = []
        try:
            own = await self.stars_earned_since(None, since)
            lines.append(f"На аккаунте: {own} ⭐")
        except Exception as e:
            lines.append(f"На аккаунте: не удалось посчитать ({type(e).__name__}: {e})")
        if self.cfg.get("report_channel"):
            try:
                v = await self.stars_earned_since(self.cfg["report_channel"], since)
                lines.append(f"Канал (платные посты): {v} ⭐")
            except Exception as e:
                lines.append(f"Канал (платные посты): не удалось посчитать ({type(e).__name__}: {e})")
        if self.cfg.get("report_private_channel"):
            try:
                v = await self.stars_earned_since(self.cfg["report_private_channel"], since)
                lines.append(f"Приватный канал (платный вход): {v} ⭐")
            except Exception as e:
                lines.append(f"Приватный канал (платный вход): не удалось посчитать ({type(e).__name__}: {e})")
        text = "📊 Отчёт по звёздам за сутки\n" + "\n".join(lines)
        target = self.cfg.get("report_chat") or "me"
        try:
            await self.client.send_message(target, text)
        except Exception as e:
            self.log(f"Не смог отправить отчёт о звёздах: {type(e).__name__}: {e}")
            await self.bc_notify("errors", f"⚠️ Не смог отправить отчёт о звёздах: {type(e).__name__}: {e}")

    def daily_report_due(self):
        """True раз в сутки, когда наступает 22:00 по часовому поясу аккаунта (настройка timezone)."""
        n = self.now()
        if n.hour != 22:
            return False
        today = n.strftime("%Y-%m-%d")
        if self.cfg.get("_last_report_date") == today:
            return False
        self.cfg["_last_report_date"] = today
        self.save_cb()
        return True


class GateMixin:
    """Плашка от бота-модератора чата: «@вы, подпишитесь на каналы…». Бот сам подписывается, входит в чаты,
    запускает ботов и нажимает кнопку «Проверить»/«Я подписался»."""

    def gate_links(self, m):
        urls = []
        for row in (m.buttons or []):
            for b in row:
                u = getattr(b, "url", None)
                if u:
                    urls.append(u)
        try:
            for ent, txt in m.get_entities_text():
                u = getattr(ent, "url", None)
                urls.append(u or txt)
        except Exception:
            pass
        urls += re.findall(r"(?:https?://)?(?:t|telegram)\.me/\S+", m.raw_text or "")
        out, seen = [], set()
        for u in urls:
            g = GATE_LINK.search(u or "")
            if not g:
                continue
            tok, param = g.group(1), g.group(2)
            if tok.startswith("+"):
                item = ("invite", tok[1:], "")
            elif tok.lower().startswith("joinchat/"):
                item = ("invite", tok.split("/", 1)[1], "")
            elif tok.lower() in GATE_RESERVED:
                continue
            else:
                item = ("name", tok, param or "")
            if item not in seen:
                seen.add(item)
                out.append(item)
        return out

    async def gate_check(self, event):
        c = self.cfg
        if not c.get("gate_enabled", True):
            return
        m = event.message
        try:
            sender = await event.get_sender()
        except Exception:
            return
        if not getattr(sender, "bot", False):
            return
        mine = bool(getattr(m, "mentioned", False))
        if not mine and getattr(m, "is_reply", False):
            try:
                r = await m.get_reply_message()
                mine = bool(r is not None and r.out)
            except Exception:
                pass
        if not mine:
            return
        links = self.gate_links(m)
        has_btn = any(getattr(b, "url", None) for row in (m.buttons or []) for b in row)
        if not links or not (has_btn or GATE_WORDS.search(m.raw_text or "")):
            return
        now = time.time()
        if now - getattr(self, "gate_last", {}).get(event.chat_id, 0) < 600:
            return
        if not hasattr(self, "gate_last"):
            self.gate_last = {}
        self.gate_last[event.chat_id] = now
        self.bg_task(self.gate_solve(event.chat_id, m, links))

    async def gate_solve(self, chat_id, m, links):
        from telethon.errors import FloodWaitError, UserAlreadyParticipantError
        from telethon.tl.functions.channels import JoinChannelRequest
        from telethon.tl.functions.messages import CheckChatInviteRequest, ImportChatInviteRequest
        title = getattr(getattr(m, "chat", None), "title", None) or chat_id
        done, failed, dead = [], [], []
        self.log(f"Чат «{title}» просит подписаться: ссылок {len(links)}, выполняю")
        for kind, val, param in links[: int(self.cfg.get("gate_max_links", 8))]:
            for attempt in range(3):
                try:
                    if kind == "invite":
                        info = await self.client(CheckChatInviteRequest(val))
                        if getattr(info, "chat", None) is None:
                            await self.client(ImportChatInviteRequest(val))
                            done.append("вступил по приглашению")
                    else:
                        ent = await self.client.get_entity(val)
                        if isinstance(ent, User):
                            if ent.bot:
                                await self.client.send_message(ent, ("/start " + param).strip())
                                done.append(f"запустил бота @{val}")
                        else:
                            await self.client(JoinChannelRequest(ent))
                            done.append(f"подписался: {getattr(ent, 'title', val)}")
                except UserAlreadyParticipantError:
                    pass
                except FloodWaitError as e:  # временный лимит: ждём и пробуем снова, чат из папки не убираем
                    if attempt < 2 and e.seconds <= 900:
                        await asyncio.sleep(e.seconds + 2)
                        continue
                    failed.append(f"{val}: лимит Telegram, ждать {e.seconds} сек")
                except Exception as e:
                    name = type(e).__name__
                    if name == "InviteRequestSentError":
                        done.append("отправил заявку на вступление")
                    else:
                        failed.append(f"{val}: {name}")
                        if name in GATE_FINAL:
                            dead.append(val)
                break
            await asyncio.sleep(random.uniform(3, 8))
        await asyncio.sleep(random.uniform(2, 5))
        clicked = None
        try:
            msg = await self.client.get_messages(chat_id, ids=m.id) or m
            btns = [b for row in (msg.buttons or []) for b in row if getattr(b, "data", None)]
            pick = next((b for b in btns if GATE_CONFIRM.search(b.text or "")), btns[0] if len(btns) == 1 else None)
            if pick is not None:
                try:
                    await pick.click()
                except Exception as e:  # бот часто не отвечает на нажатие вовремя
                    if "Timeout" not in type(e).__name__:
                        raise
                clicked = pick.text
        except Exception as e:
            failed.append(f"кнопка: {type(e).__name__}")
        report = (f"🔓 Чат «{title}» просил подписаться.\n" + ("\n".join(done) or "новых подписок не потребовалось")
                  + (f"\nНажал кнопку «{clicked}»" if clicked else "\nКнопки подтверждения не нашёл")
                  + ("\nНе вышло: " + "; ".join(failed) if failed else ""))
        self.log(report.replace("\n", " | "))
        try:
            if failed:
                await self.bc_notify("gate_fail", report)
            else:
                await self.say(self.admin_main() or self.me_id, report)
        except Exception:
            pass
        if dead:
            try:
                note = await self.bc_remove_from_folder(chat_id)
                if note:
                    self.log(note.replace("\n", " | "))
                    await self.bc_notify("removed", note)
            except Exception as e:
                self.log(f"Не смог убрать чат из папки: {type(e).__name__}: {e}")
                await self.bc_notify("errors", f"Не смог убрать чат «{title}» из папки: {type(e).__name__}")


class Engine(AdminMixin, BroadcastMixin, LongTextMixin, GateMixin, StarsMixin):
    def __init__(self, cfg, data_dir, log, ask, on_status):
        self.cfg, self.dir, self.ask, self.on_status = cfg, Path(data_dir), ask, on_status
        self.log_ring = deque(maxlen=80)
        self.save_cb = self.cfg_cb = None
        self.admin_sent = set()

        def _log(m):
            self.log_ring.append(f"{datetime.now():%H:%M} {m}")
            log(m)
        self.log = _log
        self.stats = {"replies": 0}
        self.loop = None
        self.client = None

    # ---------- жизненный цикл ----------
    def start(self):
        threading.Thread(target=self._thread_main, daemon=True).start()

    def stop(self):
        if self.loop and self.client and self.loop.is_running():
            asyncio.run_coroutine_threadsafe(self.client.disconnect(), self.loop)

    def _thread_main(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        self.loop = loop
        try:
            loop.run_until_complete(self._run())
            self.on_status("stopped")
        except Exception as e:
            self.log(f"Ошибка: {friendly(e)}")
            self.on_status("error")
        finally:
            try:
                loop.close()
            except Exception:
                pass

    async def _run(self):
        self.pending, self.sending, self.sent_ids = {}, set(), set()
        self.interrupt, self.followup = set(), set()
        self.typing_until, self.media_tasks = {}, defaultdict(set)
        self.last_out, self.bg = {}, set()
        self.members, self.group_addr = defaultdict(dict), {}
        self.group_target, self.group_last = {}, {}
        self.locks = defaultdict(asyncio.Lock)
        self.nudge_due, self.group_bot_last, self.maint = {}, {}, None
        self.syncing, self.channel_handler, self.last_sync = False, None, 0
        self.last_stars = 0
        self.pur_handler, self.pur_last, self.pur_busy = None, 0, False
        self.last_send_end, self.paused_until = {}, {}
        self.reply_times = defaultdict(deque)
        self.media_sent_at, self.media_cache, self.names = {}, {}, {}
        self.enabled = True
        self.bc_init()
        self.text_collect = None
        self.db = sqlite3.connect(self.dir / "history.db")
        self.db.execute("CREATE TABLE IF NOT EXISTS h (id INTEGER PRIMARY KEY AUTOINCREMENT, chat INTEGER, role TEXT, content TEXT, ts REAL)")
        self.db.execute("CREATE TABLE IF NOT EXISTS dnd (chat INTEGER PRIMARY KEY, turns INTEGER, stage TEXT)")
        self.db.execute("CREATE TABLE IF NOT EXISTS game (chat INTEGER PRIMARY KEY, on_ INTEGER)")
        self.db.execute("CREATE TABLE IF NOT EXISTS funnel (chat INTEGER PRIMARY KEY, sessions INTEGER, msgs INTEGER)")
        self.db.execute("CREATE TABLE IF NOT EXISTS purchases (post_id INTEGER PRIMARY KEY, user_id INTEGER, ts REAL)")
        self.db.execute("CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v TEXT)")
        self.db.execute("CREATE TABLE IF NOT EXISTS sent_media (chat INTEGER, key TEXT, ts REAL, PRIMARY KEY (chat, key))")
        self.db.commit()
        (self.dir / "memory").mkdir(exist_ok=True)
        self.http = httpx.AsyncClient(timeout=60)
        self.on_status("connecting")
        c = self.cfg
        self.client = TelegramClient(self.make_session(), int(c["api_id"]), c["api_hash"])

        def need(kind, prompt):
            v = self.ask(kind, prompt)
            if not v:
                raise RuntimeError("Вход отменён")
            return v

        try:
            await self.client.start(
                phone=lambda: c["phone"],
                code_callback=lambda: need("code", "Введите код из Telegram (придёт в приложение или SMS):"),
                password=lambda: need("password", "Пароль двухэтапной защиты Telegram:"),
            )
            me = await self.client.get_me()
            self.me_id = me.id
            self.me_name = me.first_name or me.username or "я"
            self.me_username = me.username or ""
            self.client.add_event_handler(self.on_incoming, events.NewMessage(incoming=True))
            self.client.add_event_handler(self.on_outgoing, events.NewMessage(outgoing=True))
            self.client.add_event_handler(self.on_user_update, events.UserUpdate())
            self.client.add_event_handler(self.bc_on_deleted, events.MessageDeleted())
            self.client.add_event_handler(self.on_raw_gift, events.Raw())
            self.bc_watch = asyncio.create_task(self.bc_watcher())
            self.on_status("running")
            self.maint = asyncio.create_task(self.maintenance_loop())
            self.bg_task(self.admin_hello())
            self.log("Подключено к Telegram. Автоответчик работает.")
            await self.client.run_until_disconnected()
        finally:
            if self.maint:
                self.maint.cancel()
            for t in (self.bc_watch, self.bc_task):
                if t:
                    t.cancel()
            for t in list(self.pending.values()) + [t for ts in self.media_tasks.values() for t in ts]:
                t.cancel()
            await asyncio.gather(*self.pending.values(), return_exceptions=True)
            await self.http.aclose()
            try:
                self.db.close()
            except Exception:
                pass
            try:  # повторный disconnect (после кнопки «Стоп») может ругаться на уже закрытую сессию — это безвредно
                if self.client.is_connected():
                    await self.client.disconnect()
            except Exception:
                pass
            self.log("Остановлено.")

    def make_session(self):
        """Сессия: строка TG_SESSION из окружения (только основной аккаунт) -> session.txt -> файл session.session."""
        from telethon.sessions import StringSession
        if self.dir == DATA and os.getenv("TG_SESSION", "").strip():
            return StringSession(os.getenv("TG_SESSION").strip())
        f = self.dir / "session.txt"
        if f.exists() and f.read_text(encoding="utf-8").strip():
            return StringSession(f.read_text(encoding="utf-8").strip())
        return str(self.dir / "session")

    # ---------- вспомогательное ----------
    async def on_user_update(self, event):
        """Собеседник печатает / записывает голосовое — бот в это время молчит."""
        uid = getattr(event, "user_id", None) or getattr(event, "chat_id", None)
        if not uid:
            return
        if getattr(event, "typing", False) or getattr(event, "recording", False) or getattr(event, "uploading", False):
            self.typing_until[uid] = time.time() + 6.5
        elif getattr(event, "cancel", False):
            self.typing_until[uid] = 0

    def reset_runtime(self, chat=None):
        """Сбрасывает «память» в оперативной памяти (таймеры, кулдаун медиа) после очистки истории."""
        try:
            if chat is None:
                for d in (self.media_sent_at, self.reply_times, self.last_out, self.last_send_end, self.paused_until):
                    d.clear()
            else:
                for k in [k for k in self.media_sent_at if k[0] == chat]:
                    del self.media_sent_at[k]
                for d in (self.reply_times, self.last_out, self.last_send_end, self.paused_until):
                    d.pop(chat, None)
        except AttributeError:
            pass

    async def mark_read(self, chat, msg):
        try:
            await self.client.send_read_acknowledge(chat, msg)
        except Exception:
            pass

    async def wait_user_idle(self, chat, max_wait=90):
        t0 = time.time()
        while (time.time() < self.typing_until.get(chat, 0) and chat not in self.interrupt
               and time.time() - t0 < max_wait):
            await asyncio.sleep(0.7)

    def rng(self, key):
        lo, hi = self.cfg[key]
        return float(lo), float(hi)

    def now(self):
        try:
            return datetime.now(ZoneInfo(self.cfg["timezone"]))
        except Exception:
            return datetime.now().astimezone()

    def seconds_until_open(self):
        c = self.cfg
        if not c["hours_enabled"]:
            return 0
        start, end = int(c["hours_start"]), int(c["hours_end"])
        now = self.now()
        h = now.hour
        active = (start <= h < end) if start < end else (h >= start or h < end)
        if active:
            return 0
        opening = now.replace(hour=start, minute=0, second=0, microsecond=0)
        if opening <= now:
            opening += timedelta(days=1)
        return (opening - now).total_seconds()

    def rate_limited(self, chat):
        q = self.reply_times[chat]
        while q and time.time() - q[0] > 3600:
            q.popleft()
        return len(q) >= int(self.cfg["max_replies_hour"])

    def add_history(self, chat, role, content):
        cur = self.db.execute("INSERT INTO h (chat, role, content, ts) VALUES (?,?,?,?)", (chat, role, content, time.time()))
        self.db.commit()
        return cur.lastrowid

    def get_history(self, chat, limit=None):
        rows = self.db.execute("SELECT role, content FROM h WHERE chat=? ORDER BY id DESC LIMIT ?",
                               (chat, int(limit or self.cfg["history_limit"]))).fetchall()[::-1]
        merged = []
        for role, content in rows:
            if merged and merged[-1]["role"] == role:
                merged[-1]["content"] += "\n" + content
            else:
                merged.append({"role": role, "content": content})
        return merged

    def media_map(self):
        return {m["key"]: m for m in self.cfg.get("media", [])}

    def media_was_sent(self, chat, key):
        return self.db.execute("SELECT 1 FROM sent_media WHERE chat=? AND key=?", (chat, key)).fetchone() is not None

    def available_media(self, chat):
        """Медиа, которые можно отправить сейчас (по паузе повтора)."""
        cd = float(self.cfg["media_cooldown_h"]) * 3600
        out = {}
        for k, m in self.media_map().items():
            if self.media_was_sent(chat, k):  # одно и то же медиа в один чат не отправляется дважды
                continue
            if not self.media_cache.get(k) and not (self.dir / str(m.get("file") or "")).is_file():
                continue  # файла нет на диске: отправить не получится, не предлагаем
            kind = MEDIA_TITLES.get(m.get("type"), m.get("type", ""))
            desc = _MODE_END.sub("", m["description"]).strip() or m["description"]
            txt = f"[{kind}] {desc}"
            if m.get("spoken"):
                txt += f" — произносится: «{m['spoken']}»"
            out[k] = txt
        return out

    # ---------- фото, видео, кружки ----------
    @staticmethod
    def media_kind(m):
        if m.sticker or m.voice:
            return None
        if m.photo:
            return "фото"
        if m.video_note:
            return "кружок"
        if getattr(m, "gif", None):
            return "гифка"
        if m.video:
            return "видео"
        if m.document and (getattr(m.file, "mime_type", "") or "").startswith("image/"):
            return "фото"
        return None

    async def get_images(self, m, kind):
        if kind == "фото":
            return [await m.download_media(file=bytes)]
        size = getattr(m.file, "size", 0) or 0
        if size and size <= MAX_VIDEO_BYTES:
            tmp = self.dir / "tmp"
            tmp.mkdir(exist_ok=True)
            path = await m.download_media(file=str(tmp / f"v{m.id}"))
            try:
                frames = await asyncio.to_thread(extract_frames, path)
                if frames:
                    return frames
            except Exception as e:
                self.log(f"Кадры из видео не извлечены ({type(e).__name__}), беру превью")
            finally:
                try:
                    os.remove(path)
                except Exception:
                    pass
        thumb = await m.download_media(file=bytes, thumb=-1)
        return [thumb] if thumb else []

    async def vision_describe(self, images, kind, caption):
        if kind == "фото":
            task = ("Опиши по-русски в 1-3 предложениях, что на изображении: люди, действия, обстановка, "
                    "эмоции, текст на картинке. Без вступлений.")
        else:
            task = (f"Это кадры из одного видео ({kind}) по порядку. Опиши по-русски в 2-3 предложениях, что "
                    "происходит. Без вступлений.")
        if caption:
            task += f" Подпись отправителя: «{caption}»."
        content = [{"type": "text", "text": task}] + [
            {"type": "image_url", "image_url": {"url": "data:image/jpeg;base64," + base64.b64encode(b).decode()}}
            for b in images]
        headers = {"Authorization": f"Bearer {self.cfg['deepseek_key']}"}
        last = ""
        for model in vision_candidates(getattr(self, "vision_ok", None) or self.cfg.get("vision_model")):
            r = await self.http.post(DEEPSEEK_URL, headers=headers,
                                     json={"model": model, "max_tokens": 2000,
                                           "messages": [{"role": "user", "content": content}]})
            if r.status_code == 401:
                raise RuntimeError("Неверный ключ DeepSeek")
            if r.status_code == 402:
                raise RuntimeError("Недостаточно средств на балансе DeepSeek")
            if r.status_code in (400, 404, 422):  # модель не принимает изображения или не существует — пробуем другую
                last = f"{model}: {r.status_code} {r.text[:200]}"
                continue
            if r.status_code != 200:
                last = f"{model}: {r.status_code} {r.text[:200]}"
                continue
            ch = r.json()["choices"][0]
            txt = (ch["message"].get("content") or "").strip()
            if not txt:  # модель потратила лимит на «размышления» или вернула пустоту — пробуем следующую
                last = f"{model}: пустой ответ (finish_reason={ch.get('finish_reason')})"
                continue
            self.vision_ok = model
            return txt
        raise RuntimeError("DeepSeek не принял изображение. " + last)

    async def enrich_media(self, m, rowid, kind, prefix=""):
        """Заменяет в истории заглушку [фото] на описание того, что видно на присланном файле."""
        try:
            self.log(f"Рассматриваю {kind}…")
            images = [b for b in await self.get_images(m, kind) if b]
            if not images:
                raise RuntimeError("нет изображений")
            desc = await self.vision_describe(images, kind, m.raw_text or "")
            note = " (звук недоступен)" if kind in ("кружок", "видео", "гифка") else ""
            new = f"{prefix}{self.fwd_tag(m)}[{kind}{note}: {desc}] {m.raw_text or ''}".strip()
            self.db.execute("UPDATE h SET content=? WHERE id=?", (new, rowid))
            self.db.commit()
            self.log(f"Рассмотрел {kind}: {desc[:80]}")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.log(f"Не удалось рассмотреть {kind}: {type(e).__name__} {friendly(e)}")

    # ---------- DeepSeek ----------
    def parse_actions(self, raw, media):
        """Возвращает (действия, skip). Понимает разные формы JSON, которые может вернуть модель."""
        raw = (raw or "").strip()
        data, outside = None, ""
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            m = re.search(r"\{.*\}", raw, re.S)
            if m:
                try:
                    data = json.loads(m.group(0))
                    outside = raw[:m.start()] + "\n" + raw[m.end():]  # обычный текст вокруг служебной части
                except json.JSONDecodeError:
                    pass
        if data is None:  # модель ответила просто текстом
            lines = [t.strip() for t in raw.split("\n") if t.strip() and not t.strip().startswith("```")]
            return [{"type": "text", "text": t} for t in lines], False
        skip, items = False, data
        if isinstance(data, dict) and data.get("type") in ("text", "media"):
            items = [data]
        elif isinstance(data, dict):
            skip = bool(data.get("skip"))
            items = next((data[k] for k in ("actions", "messages", "replies", "reply", "response", "text")
                          if data.get(k)), [])
        if isinstance(items, (str, dict)):
            items = [items]
        out = []
        for it in items if isinstance(items, list) else []:
            if isinstance(it, str):
                it = {"type": "text", "text": it}
            if not isinstance(it, dict):
                continue
            kind = it.get("type") or ("media" if it.get("key") and not it.get("text") else "text")
            if kind == "media":
                key = str(it.get("key") or "").strip()
                if key not in media:
                    low = key.lower().strip('"«»')
                    key = next((k for k in media if k.lower() == low or (low and low in k.lower())), key)
                if key in media:
                    out.append({"type": "media", "key": key})
                else:
                    self.log(f"Модель попросила несуществующее медиа «{it.get('key')}» — пропущено")
            else:
                text = str(it.get("text") or it.get("content") or it.get("message") or "").strip()
                if text:
                    out.append({"type": "text", "text": text})
        if not any(a["type"] == "text" for a in out):
            out = [{"type": "text", "text": t.strip()} for t in outside.split("\n")
                   if t.strip() and not t.strip().startswith("```")] + out
        return out, (skip and not out)

    async def ask_llm(self, chat, hint="", system=None, limit=None, tail=None):
        try:
            return await self._ask_llm(chat, hint, system, limit, tail)
        except Exception as e:
            text = f"⚠️ Ошибка DeepSeek: {friendly(e)}"
            if time.time() - self.err_sent.get(text, 0) > 3600:  # одну и ту же ошибку — не чаще раза в час
                self.err_sent[text] = time.time()
                try:
                    await self.bc_notify("errors", text)
                except Exception:
                    pass
            raise

    async def _ask_llm(self, chat, hint="", system=None, limit=None, tail=None):
        if chat in self.followup:
            self.followup.discard(chat)
            hint = ((hint + " ") if hint else "") + (
                "Собеседник написал новые сообщения, пока ты отвечал, и часть твоего прошлого ответа не была "
                "отправлена. Ответь на всё, что он написал, коротко (1-2 сообщения), не повторяй уже сказанное.")
        media = self.available_media(chat)
        media_text = "\n".join(f'- "{k}": {v}' for k, v in media.items()) or "(нет доступных)"
        volatile = ""
        if system is None:
            # Постоянная часть (промт, правила, память чата) идёт в начале и не меняется между запросами: DeepSeek
            # кэширует совпадающее начало запроса и берёт за него меньше. Всё меняющееся ушло в конец.
            system = f"{self.cfg['persona']}\n{GAME_RULES}\n{FORMAT_RULES}"
            mem = self.get_memory(chat)
            if mem:
                system += ("\n\nПАМЯТЬ О ПРОШЛЫХ БЕСЕДАХ (сжатая выжимка старой переписки; опирайся на неё, "
                           "но не пересказывай вслух):\n" + mem)
            extra = f"Указание на этот ход: {hint}\n" if hint else ""
            volatile = (f"Сейчас: {self.now().strftime('%A, %d.%m.%Y %H:%M')}. "
                        f"Собеседник: {self.names.get(chat) or 'неизвестно'}.\n{extra}"
                        f"Доступные медиа (media используй только из этого списка):\n{media_text}"
                        + ("" if media else "\nСейчас отправить ничего нельзя: НЕ говори, что прикрепила, отправила "
                           "или кидаешь фото, видео, голосовое или кружок, и не обещай их. Если просят - скажи по-человечески, "
                           "что сейчас не получится."))
        msgs = self.get_history(chat, limit)
        if tail:  # служебная реплика в конце (например, напоминание о себе)
            msgs.append({"role": "user", "content": tail})
        if volatile:
            note = "[СЛУЖЕБНО, это не слова собеседника, не упоминай это вслух]\n" + volatile
            if msgs and msgs[-1]["role"] == "user":
                msgs[-1] = {"role": "user", "content": msgs[-1]["content"] + "\n\n" + note}
            else:
                msgs.append({"role": "user", "content": note})
        payload = {"model": self.cfg["model"], "temperature": 1.0, "max_tokens": 900,
                   "messages": [{"role": "system", "content": system}] + msgs}
        headers = {"Authorization": f"Bearer {self.cfg['deepseek_key']}"}
        actions, skipped, raw = [], False, ""
        for _ in range(2):  # JSON-режим иногда возвращает пустой ответ — пробуем ещё раз
            for attempt in range(2):
                r = await self.http.post(DEEPSEEK_URL, headers=headers, json=payload)
                if r.status_code == 401:
                    raise RuntimeError("Неверный ключ DeepSeek")
                if r.status_code == 402:
                    raise RuntimeError("Недостаточно средств на балансе DeepSeek")
                if r.status_code in (429, 500, 502, 503) and attempt == 0:
                    await asyncio.sleep(5)
                    continue
                r.raise_for_status()
                break
            raw = r.json()["choices"][0]["message"]["content"] or ""
            actions, skipped = self.parse_actions(raw, media)
            if actions or skipped:
                break
        sent_keys = {r[0] for r in self.db.execute("SELECT key FROM sent_media WHERE chat=?", (chat,))}
        actions = self.fix_fake_media(actions, media, sent_keys)
        seen, uniq = set(), []
        for a in actions:  # уже отправленное в этот чат медиа (и повтор внутри ответа) не отправляем
            if a.get("type") == "media" and (a.get("key") in seen or self.media_was_sent(chat, a.get("key"))):
                self.log(f"Медиа {a.get('key')} уже отправлялось в этот чат - пропущено")
                continue
            if a.get("type") == "media":
                seen.add(a.get("key"))
            uniq.append(a)
        actions = uniq
        def has_media(acts):
            return any(a["type"] == "media" for a in acts)

        def promising(acts):
            return any(self.media_promise(a.get("text", ""), bool(media)) for a in acts)

        if actions and not has_media(actions) and promising(actions):
            # сказала «щас скину фото» или предложила то, чего нет, — переделываем
            self.log("Модель пообещала медиа без вложения — переделываю ответ")
            fix = ("В прошлом ответе ты пообещала или предложила фото/видео/голосовое, но действия media в ответе не было. "
                   + ("Добавь действие media с ключом из списка доступных или не упоминай медиа." if media else
                      "Отправить сейчас нечего: не упоминай фото, видео, голосовые и кружки вообще, не предлагай "
                      "и не обещай их."))
            payload["messages"][0]["content"] += f"\nУказание: {fix}"
            try:
                r = await self.http.post(DEEPSEEK_URL, headers=headers, json=payload)
                r.raise_for_status()
                raw2 = r.json()["choices"][0]["message"]["content"] or ""
                a2, sk2 = self.parse_actions(raw2, media)
                a2 = [a for a in a2 if not (a["type"] == "media" and self.media_was_sent(chat, a.get("key")))]
                if a2 and (has_media(a2) or not promising(a2)):
                    actions, skipped, raw = a2, sk2, raw2
            except Exception as e:
                self.log(f"Повторный запрос не удался: {friendly(e)}")
        if actions and not has_media(actions) and promising(actions):
            if media and any(self.media_promise(a.get("text", ""), True) for a in actions):
                pick = random.choice([k for k, v in media.items() if "[фото]" in v or "[видео]" in v] or list(media))
                actions.append({"type": "media", "key": pick})
                self.log("Модель снова пообещала медиа без вложения — прикрепляю сама")
            else:
                actions = self.strip_promises(actions, bool(media))
                self.log("Обещание медиа убрано из ответа: отправить нечего")
        for a in actions:
            if a.get("type") == "text":
                a["text"] = nodash(a["text"])
        # обрывки служебных скобок вроде «в]» или «]» не отправляем
        actions = [a for a in actions if not (a.get("type") == "text" and re.fullmatch(
            r"[^\w\[\]]*\w{0,3}\][^\w\[\]]*|[^\w\[\]]*\[\w{0,3}[^\w\[\]]*", (a.get("text") or "").strip()))] or actions[:0]
        return actions, skipped, raw

    FAKE_MEDIA = re.compile(r"^\W*\[?\s*(?:отправ|кинул|скинул|прислал|выслал)\w*\s+(?:медиа|фото|видео|голос|кружо|картин)\w*[:\s]*(.*?)\]?\W*$",
                            re.I | re.S)
    BARE_MEDIA = re.compile(r"^[\s\[\(\*_]*(?:медиа|media|фото|видео|голосовое|кружок)?[\s:\-]*([\w-]*)[\s\]\)\*_.!]*$", re.I)

    def fix_fake_media(self, actions, media, chat_sent=None):
        """Модель иногда пишет текстом пометку вроде «[медиа: ch56]» или «[отправил медиа: …]» вместо действия media:
        превращаем её в настоящую отправку (по ключу или описанию) или выбрасываем."""
        lib = self.media_map()
        out = []
        for a in actions:
            text = (a.get("text") or "").strip() if a.get("type") == "text" else ""
            if not text:
                out.append(a)
                continue
            keys = [k for k in lib if not (chat_sent and k in chat_sent) and re.search(rf"(?<![\w-]){re.escape(k)}(?![\w-])", text)]
            m = self.FAKE_MEDIA.match(text)
            bare = self.BARE_MEDIA.match(text) if re.search(r"медиа|media|\[|\*", text, re.I) else None
            if not (keys and re.search(r"[\[\(*]|медиа|media", text, re.I)) and not m and not bare:
                out.append(a)
                continue
            best = keys[0] if keys else None
            if best is None:
                words = set(re.findall(r"\w{4,}", ((m.group(1) if m else "") or "").lower()))
                score = 0
                for k, v in media.items():
                    sc = len(words & set(re.findall(r"\w{4,}", v.lower())))
                    if sc > score:
                        best, score = k, sc
                if best is None and media:
                    best = random.choice(list(media))
            self.log("Модель написала пометку «" + text[:40] + "» текстом - " + ("отправляю настоящее медиа" if best else "пометка убрана"))
            if best and not any(x.get("type") == "media" and x.get("key") == best for x in out):
                out.append({"type": "media", "key": best})
        return out

    _NOUN = r"(?:фот\w*|картинк\w*|снимо?к\w*|селфи|нюдс?\w*|видео\w*|видос\w*|ролик\w*|голосов\w*|гс\b|круж(?:ок|очек|очк|к)\w*)"
    _VERB = (r"\b(?:скину|кину|отправлю|пришлю|вышлю|перешлю|покажу|запишу|сфоткаю(?:сь)?|сниму|скидываю|кидаю|отправляю|"
             r"шлю|присылаю|высылаю|записываю|отправила?|скинула?|кинула?|прислала|выслала|записала)\b")
    PROMISE_MEDIA = re.compile(
        _VERB + r"[^.!?\n]{0,40}?" + _NOUN + "|" + _NOUN + r"[^.!?\n]{0,40}?" + _VERB
        + r"|\b(?:щас|ща|сейчас|щаз)\s+(?:\w+\s+){0,2}(?:скину|кину|отправлю|пришлю|покажу|запишу|сфоткаю)"
        + r"|\b(?:держи|лови)\b(?!\s+(?:себя|в курсе))", re.I)
    OFFER_MEDIA = re.compile(r"\b(?:хочешь|хош|хочется|могу|давай|будешь)\b[^.!?\n]{0,40}?" + _NOUN, re.I)
    NO_PROMISE = re.compile(r"\bне\s+(?:\w+\s+)?(?:могу|получ|выйдет|буду|хочу|скину|кину|отправлю|покажу|шлю|пришлю)", re.I)
    PAID_TEXT = re.compile(r"https?://|t\.me/|\d\s*(?:р\b|руб|₽|\$)", re.I)

    def media_promise(self, text, can_send):
        """True, если в тексте есть обещание отправить медиа (а когда слать нечего — и предложение).
        Отказы и платное предложение со ссылкой/ценой не считаются."""
        for part in re.split(r"(?<=[.!?…\n])\s+", text or ""):
            if self.NO_PROMISE.search(part) or self.PAID_TEXT.search(part):
                continue
            if self.PROMISE_MEDIA.search(part) or self.CLAIMS_MEDIA.search(part):
                return True
            if not can_send and self.OFFER_MEDIA.search(part):
                return True
        return False

    def strip_promises(self, actions, can_send, fallback=True):
        out = []
        for a in actions:
            if a.get("type") != "text":
                out.append(a)
                continue
            left = " ".join(p for p in re.split(r"(?<=[.!?…\n])\s+", a["text"])
                            if not self.media_promise(p, can_send)).strip()
            if re.search(r"\w", left):
                out.append({"type": "text", "text": left})
        if not out and fallback:
            out = [{"type": "text", "text": random.choice(["мм", "ну а ещё что расскажешь?", "и что дальше?"])}]
        return out

    CLAIMS_MEDIA = re.compile(
        r"прикреп|перекин|пересыла|ещё раз (?:попробую|кину|скину|отправлю)|щас (?:кину|скину|отправлю)|"
        r"(?:кидаю|скидываю|шлю|отправляю|отправила|отправил|скинула|скинул|кинула|кинул|прислала|выслала)\s+"
        r"(?:\w+\s+)?(?:фот|картин|видео|виде[оа]|голос|кружо|гс|ролик)|"
        r"держи\s+(?:\w+\s+)?(?:фот|картин|видео|голос|кружо)|держи[!.,]?\s*$|(?:фотк|картинк|видео|фото)\w*\s+(?:уже\s+)?(?:тут|выше|ниже|у тебя)", re.I)

    # ---------- отправка ----------
    async def flood_retry(self, fn):
        try:
            return await fn()
        except FloodWaitError as e:
            self.log(f"Telegram просит подождать {e.seconds} сек")
            await asyncio.sleep(e.seconds + 1)
            return await fn()

    async def send_text(self, chat, text, reply_to=None, speed=None):
        speed = max(0.5, float(speed or self.cfg["typing_speed"]))
        dur = min(max(len(text) / (speed * random.uniform(0.9, 1.1)), 1.0), 90.0)
        peer = await self.client.get_input_entity(chat)
        # 1) статус «печатает…» реально выставляется и подтверждается сервером
        await self.client(SetTypingRequest(peer, SendMessageTypingAction()))
        # 2) только после этого идёт отсчёт времени набора (статус Telegram живёт ~5 с — обновляем)
        end = time.monotonic() + dur
        try:
            while True:
                left = end - time.monotonic()
                if left <= 0 or chat in self.interrupt:
                    break
                await asyncio.sleep(min(left, 4.0))
                if end - time.monotonic() > 0:
                    await self.client(SetTypingRequest(peer, SendMessageTypingAction()))
        except asyncio.CancelledError:
            try:
                await self.client(SetTypingRequest(peer, SendMessageCancelAction()))
            except Exception:
                pass
            raise
        if chat in self.interrupt:
            try:
                await self.client(SetTypingRequest(peer, SendMessageCancelAction()))
            except Exception:
                pass
        await self.wait_user_idle(chat)
        if chat in self.interrupt:  # человек дописал, пока мы «печатали» — это сообщение не отправляем
            return None
        return await self.flood_retry(lambda: self.client.send_message(chat, text, reply_to=reply_to))

    async def send_media(self, chat, key):
        spec = self.media_map()[key]
        kind = spec.get("type", "document")
        action = {"photo": "photo", "video": "video", "voice": "record-voice",
                  "video_note": "record-round"}.get(kind, "document")
        kw = {"voice_note": True} if kind == "voice" else {"video_note": True} if kind == "video_note" else {}
        source = self.media_cache.get(key) or str(self.dir / spec["file"])
        async with self.client.action(chat, action):
            await asyncio.sleep(random.uniform(1.5, 4))
            msg = await self.flood_retry(
                lambda: self.client.send_file(chat, source, caption=spec.get("caption") or None, **kw))
        self.media_cache[key] = msg.media  # повторно файл не загружается
        self.media_sent_at[(chat, key)] = time.time()
        self.db.execute("INSERT OR REPLACE INTO sent_media (chat, key, ts) VALUES (?,?,?)", (chat, key, time.time()))
        self.db.commit()
        return msg

    async def deliver(self, chat, actions, reply_to=None, speed=None):
        self.sending.add(chat)
        self.last_out[chat] = time.time()
        sent, typoed, failed = 0, False, False
        actions = sorted(actions, key=lambda x: x["type"] != "media")  # сначала медиа, потом подписи к нему
        try:
            for i, a in enumerate(actions):
                if i:
                    await asyncio.sleep(random.uniform(0.8, 3.0))
                await self.wait_user_idle(chat)
                if chat in self.interrupt:
                    self.followup.add(chat)
                    break
                if a["type"] == "media" and self.media_was_sent(chat, a["key"]):
                    continue
                if a["type"] == "text" and failed and self.media_promise(a["text"], False):
                    continue
                if a["type"] == "text":
                    right = nodash(a["text"].strip())
                    typo = None
                    if (self.cfg.get("typo_enabled") and not typoed and not re.search(r"[\[\]]|\bch\d+\b|https?://", right)
                            and random.random() * 100 < float(self.cfg.get("typo_chance", 12))):
                        typo = make_typo(right)
                    msg = await self.send_text(chat, typo[0] if typo else right, reply_to=reply_to, speed=speed)
                    reply_to = None  # реплаем отвечаем только первым сообщением
                    if msg is None:  # прервали во время набора
                        self.followup.add(chat)
                        break
                    rowid = self.add_history(chat, "assistant", typo[0] if typo else right)
                    if typo:
                        typoed = True
                        self.bg_task(self.fix_typo(chat, msg, rowid, right, typo))
                else:
                    try:
                        msg = await self.send_media(chat, a["key"])
                    except Exception as e:
                        failed = True
                        self.log(f"Медиа {a['key']} не отправилось: {friendly(e)}")
                        continue
                    self.add_history(chat, "assistant", f"[отправил медиа: {self.media_map()[a['key']]['description']}]")
                self.sent_ids.add(msg.id)
                sent += 1
                if chat > 0 and self.cfg.get("smart_session"):
                    self.funnel_bump(chat)
                self.last_out[chat] = time.time()
            if sent:
                self.reply_times[chat].append(time.time())
                self.stats["replies"] += 1
                if chat > 0 and self.cfg.get("nudge_enabled", True):  # ждём ответа: если замолчит — напомним о себе
                    lo, hi = sorted((float(self.cfg.get("nudge_min", 20)), float(self.cfg.get("nudge_max", 30))))
                    self.nudge_due[chat] = time.time() + random.uniform(lo, hi) * 60
                elif chat < 0:
                    self.group_bot_last[chat] = time.time()
        finally:
            self.interrupt.discard(chat)
            self.last_send_end[chat] = time.time()
            self.sending.discard(chat)
        return sent

    # ---------- канал с медиа ----------
    @staticmethod
    def channel_kind(m):
        if m.voice:
            return "voice"
        if m.video_note:
            return "video_note"
        if m.sticker:
            return "sticker"
        if m.photo:
            return "photo"
        if m.video or getattr(m, "gif", None):
            return "video"
        if m.media and getattr(m, "document", None):
            return "document"
        return None

    async def resolve_channel(self, ref):
        """Находит чат по ссылке на канал, группу, тему форума (t.me/c/ID/тема, t.me/имя/тема), пост,
        пригласительной ссылке (t.me/+xxx), @имени, числовому id или названию из ваших диалогов.
        Возвращает (чат, id_темы или None)."""
        ref = ref.strip()
        nums = []
        m = re.search(r"(?:t\.me|telegram\.me)/c/(\d+)((?:/\d+)*)", ref)
        if m:
            nums = [int(x) for x in m.group(2).split("/") if x]
            ref = "-100" + m.group(1)
        else:
            m = re.search(r"(?:t\.me|telegram\.me)/(?:\+|joinchat/)([\w-]+)", ref)
            if m:
                from telethon.tl.functions.messages import ImportChatInviteRequest, CheckChatInviteRequest
                try:
                    info = await self.client(CheckChatInviteRequest(m.group(1)))
                    chat = getattr(info, "chat", None)
                    if chat is not None:
                        return chat, None  # уже участник
                except Exception:
                    pass
                upd = await self.client(ImportChatInviteRequest(m.group(1)))
                return upd.chats[0], None
            m = re.search(r"(?:t\.me|telegram\.me)/([A-Za-z]\w{3,})((?:/\d+)*)/?$", ref)
            if m:
                nums = [int(x) for x in m.group(2).split("/") if x]
                ref = "@" + m.group(1)
        if re.fullmatch(r"-?\d+", ref):
            n = int(ref)
            if n > 0 and len(ref) >= 10:
                n = int("-100" + ref)
            await self.client.get_dialogs()  # заполняет кэш чатов, где вы участник
            ent = await self.client.get_entity(n)
        else:
            try:
                ent = await self.client.get_entity(ref)
            except ValueError:
                ent = None
                low = ref.lower().lstrip("@")
                async for d in self.client.iter_dialogs():
                    if low and low in (d.name or "").lower():
                        ent = d.entity
                        break
                if ent is None:
                    raise
        topic = nums[0] if nums and getattr(ent, "forum", False) else None
        return ent, topic

    @staticmethod
    def msg_topic(m):
        rt = getattr(m, "reply_to", None)
        if rt is None or not getattr(rt, "forum_topic", False):
            return 1  # «General» темы форума
        return getattr(rt, "reply_to_top_id", None) or rt.reply_to_msg_id

    async def read_posts(self, ent, topic, limit):
        kw = {"reply_to": topic} if topic else {}
        return [m async for m in self.client.iter_messages(ent, limit=limit, **kw)][::-1]

    async def channel_sync(self, ref=None):
        """Читает канал с медиа: каждый пост-медиа + следующий за ним текст = одна запись библиотеки.
        Скачивает только новое, удалённые из канала записи убирает. Возвращает текст-отчёт."""
        c = self.cfg
        ref = (ref if ref is not None else c.get("media_channel") or "").strip()
        if not ref:
            return "Канал не указан."
        if self.syncing:
            return "Синхронизация уже идёт."
        self.syncing = True
        try:
            ent, topic = await self.resolve_channel(ref)
            if ref != c.get("media_channel"):
                c["media_channel"] = ref
                self.cfg_changed()
            self.watch_channel(ent, topic)
            posts = await self.read_posts(ent, topic, 1000)
            n_media = sum(1 for m in posts if m.media and self.channel_kind(m))
            have = {m.get("msg_id"): m for m in c.get("media", []) if m.get("src") == "channel"}
            seen, new, stat = set(), 0, {"session": 0, "free": 0, "any": 0}
            skipped_big = no_desc = 0
            limit = float(c.get("media_channel_max_mb", 50)) * 1024 * 1024
            pending = None
            for m in posts + [None]:
                if m is not None and (m.media and self.channel_kind(m)) and not (m.web_preview and not m.photo):
                    if pending is not None:
                        no_desc += 1
                    pending, text = m, (m.message or "").strip()
                    if text:  # описание в подписи к самому медиа
                        await self._channel_add(pending, text, have, seen, stat, limit)
                        new += self._added
                        skipped_big += self._big
                        pending = None
                elif pending is not None and (m is None or (m.message or "").strip()):
                    if m is None:
                        no_desc += 1
                    else:
                        await self._channel_add(pending, m.message.strip(), have, seen, stat, limit)
                        new += self._added
                        skipped_big += self._big
                    pending = None
            removed = [k for mid, k in have.items() if mid not in seen]
            if removed and len(posts) < 1000:
                c["media"] = [x for x in c["media"] if not (x.get("src") == "channel" and x.get("msg_id") not in seen)]
            self.media_cache.clear()
            self.cfg_changed()
            total = sum(stat.values())
            title = getattr(ent, "title", ref)
            rep = (f"Канал «{title}»: в библиотеке {total} медиа; новых загружено: {new}")
            rep += f". Прочитано постов: {len(posts)}, из них с медиа: {n_media}"
            if topic:
                rep += f" (тема {topic})"
            if no_desc:
                rep += f"; без описания (пропущено): {no_desc}"
            if skipped_big:
                rep += f"; слишком большие (пропущено): {skipped_big}"
            self.log(rep)
            return rep
        except Exception as e:
            msg = f"Не удалось прочитать канал: {type(e).__name__}: {friendly(e)}"
            if "not part of" in str(e) or "Cannot find any entity" in str(e):
                msg += ("\nПодсказка: аккаунт бота должен состоять в этом канале. Вступите в него с этого аккаунта "
                        "(или вставьте пригласительную ссылку t.me/+…), затем нажмите кнопку ещё раз.")
            self.log(msg)
            return msg
        finally:
            self.syncing = False

    async def _channel_add(self, m, text, have, seen, stat, limit):
        self._added = self._big = 0
        kind = self.channel_kind(m)
        desc, spoken, mode = parse_channel_post(text)
        seen.add(m.id)
        entry = have.get(m.id)
        if entry is None:
            size = getattr(m.file, "size", 0) or 0
            if size > limit:
                self._big = 1
                seen.discard(m.id)
                return
            media_dir = self.dir / "media"
            media_dir.mkdir(exist_ok=True)
            path = await self.client.download_media(m, file=str(media_dir / f"ch{m.id}"))
            if not path:
                seen.discard(m.id)
                return
            entry = {"key": f"ch{m.id}", "file": "media/" + Path(path).name, "type": kind, "caption": "",
                     "src": "channel", "msg_id": m.id}
            self.cfg.setdefault("media", []).append(entry)
            self._added = 1
        entry.update(description=desc or "(без описания)", spoken=spoken, mode=mode)
        stat[mode] += 1

    def watch_channel(self, ent, topic=None):
        """Новые посты канала подхватываются сами (через минуту, когда придёт и описание)."""
        if self.channel_handler is not None:
            self.client.remove_event_handler(self.channel_handler)
        cid = ent

        async def h(event):
            if topic and self.msg_topic(event.message) != topic:
                return
            await asyncio.sleep(60)
            await self.channel_sync()
        self.channel_handler = h
        self.client.add_event_handler(h, events.NewMessage(chats=[cid]))

    def sync_threadsafe(self, ref=None):
        """Для интерфейса: запуск синхронизации из другого потока."""
        if self.loop and self.loop.is_running():
            return asyncio.run_coroutine_threadsafe(self.channel_sync(ref), self.loop)
        return None

    # ---------- память: сжатие старой переписки ----------
    def mem_path(self, chat):
        return self.dir / "memory" / f"{chat}.txt"

    def get_memory(self, chat):
        try:
            return self.mem_path(chat).read_text(encoding="utf-8").strip()
        except OSError:
            return ""

    async def compile_chat(self, chat, keep):
        """Сжимает всё, кроме последних keep реплик, в короткую выжимку (файл), а старые строки удаляет."""
        rows = self.db.execute("SELECT id, role, content FROM h WHERE chat=? ORDER BY id", (chat,)).fetchall()
        if len(rows) <= keep:
            return False
        old = rows[:-keep]
        who_me = "Я" if chat > 0 else "Я (ты)"
        lines = [f"{who_me if r == 'assistant' else ('Собеседник' if chat > 0 else 'Участник')}: {c}" for _, r, c in old]
        text = "\n".join(lines)[-14000:]
        prev = self.get_memory(chat)
        system = ("Ты сжимаешь переписку в компактную память для будущих разговоров. Даны прежняя память и старые "
                  "реплики (Я — владелец аккаунта, то есть ты). Верни ОБНОВЛЁННУЮ память — только то, что нужно, "
                  "чтобы продолжать общение без перечитывания: кто собеседник (имя, возраст и совершеннолетие, если "
                  "говорил, интересы, предпочтения, важные факты о нём), как с ним общаются (тон, обращения, шутки), "
                  "о чём договорились, обещания и незакрытые вопросы, статус ролевых игр (какие были, сюжет, роли, "
                  "чем закончились), было ли предложение, отказ или оплата. Без приветствий, мелочей и дословных "
                  "цитат, ничего не выдумывай. Не более 1200 символов, короткими строками. Только текст памяти.")
        user = f"ПРЕЖНЯЯ ПАМЯТЬ:\n{prev or '(пусто)'}\n\nСТАРЫЕ РЕПЛИКИ:\n{text}"
        out = (await self.chat_once([{"role": "system", "content": system}, {"role": "user", "content": user}],
                                    max_tokens=800, temperature=0.2)).strip()
        if len(out) < 20:
            return False
        title = self.names.get(chat) or (self.cfg.get("chats", {}).get(str(chat), {}) or {}).get("title") or ""
        self.mem_path(chat).write_text(f"# чат {chat} {title}\n{out[:2500]}\n", encoding="utf-8")
        self.db.execute("DELETE FROM h WHERE chat=? AND id<=?", (chat, old[-1][0]))
        self.db.commit()
        return True

    async def compile_all(self, manual=False):
        keep = max(6, int(self.cfg.get("memory_keep", 24)))
        chats = [r[0] for r in self.db.execute("SELECT chat FROM h GROUP BY chat HAVING COUNT(*) > ?", (keep,))]
        done = 0
        for chat in chats:
            try:
                async with self.locks[chat]:
                    if await self.compile_chat(chat, keep):
                        done += 1
            except Exception as e:
                self.log(f"Сжатие памяти (чат {chat}) не удалось: {type(e).__name__} {friendly(e)}")
        (self.dir / "memory" / "_last.txt").write_text(str(time.time()), encoding="utf-8")
        self.log(f"Память обновлена: сжато чатов — {done} (файлы в папке memory)" if done or manual
                 else "Память: сжимать пока нечего")
        return done

    def compile_now(self):
        """Из интерфейса: запустить сжатие памяти прямо сейчас."""
        if self.loop and self.loop.is_running():
            asyncio.run_coroutine_threadsafe(self.compile_all(True), self.loop)
            return True
        return False

    def memory_due(self):
        try:
            last = float((self.dir / "memory" / "_last.txt").read_text())
        except Exception:
            last = 0
        now = self.now()
        slots = []
        for d in (0, 1):
            for h in (4, 16):
                t = (now - timedelta(days=d)).replace(hour=h, minute=0, second=0, microsecond=0)
                if t <= now:
                    slots.append(t.timestamp())
        return last < max(slots)

    # ---------- напоминание о себе, если собеседник пропал ----------
    async def admin_hello(self):
        main = self.admin_main()
        if main is None:
            return
        try:
            async for _ in self.client.iter_dialogs(limit=300):  # прогреваем кэш чатов, чтобы админ-чат нашёлся
                pass
            await self.say(main, "Бот запущен и слушает команды в этом чате. Все команды: /help, состояние: /status")
        except Exception as e:
            self.log(f"Админ-чат {main} недоступен ({type(e).__name__}: {e}). Проверьте id в «Подключение» "
                     "и что этот аккаунт состоит в чате")

    async def maintenance_loop(self):
        while True:
            try:
                await asyncio.sleep(30)
                now = time.time()
                for chat in [c for c, t in self.nudge_due.items() if t <= now]:
                    self.nudge_due.pop(chat, None)
                    self.bg_task(self.send_nudge(chat))
                if self.cfg.get("media_channel") and now - self.last_sync > 1800 and not self.syncing:
                    self.last_sync = now
                    self.bg_task(self.channel_sync())
                if self.cfg.get("purchase_channel") and now - self.pur_last > 300 and not self.pur_busy:
                    self.pur_last = now
                    self.bg_task(self.purchases_sync())
                if self.cfg.get("stars_enabled") and self.cfg.get("stars_post") and now - self.last_stars > 3600:
                    self.last_stars = now
                    self.bg_task(self.send_hourly_stars())
                if self.daily_report_due():
                    self.bg_task(self.send_daily_report())
                if self.cfg.get("memory_enabled", True) and self.memory_due():
                    (self.dir / "memory" / "_last.txt").write_text(str(time.time()), encoding="utf-8")
                    self.bg_task(self.compile_all())
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self.log(f"Фоновая задача: {type(e).__name__} {friendly(e)}")

    def bg_task(self, coro):
        t = asyncio.create_task(coro)
        self.bg.add(t)
        t.add_done_callback(self.bg.discard)

    async def send_nudge(self, chat):
        try:
            name = self.names.get(chat, chat)
            if not self.enabled or time.time() < self.paused_until.get(chat, 0) or chat in self.sending:
                return
            if self.seconds_until_open() or self.rate_limited(chat):
                return
            if self.dnd_get(chat)[1] in ("blocked", "blockfail", "minor", "awaiting", "redirected") or self.dnd_get(chat)[1].startswith("offered"):
                return
            rows = self.db.execute("SELECT role, content, ts FROM h WHERE chat=? ORDER BY id DESC LIMIT 10", (chat,)).fetchall()[::-1]
            if not rows or rows[-1][0] != "assistant":
                return  # собеседник уже написал
            if sum(1 for r in rows if time.time() - r[2] < 3 * 3600) < 4:
                return  # настоящего разговора не было
            dialog = "\n".join(f"{'Я' if r == 'assistant' else 'Собеседник'}: {c[:300]}" for r, c, _ in rows)
            verdict = (await self.chat_once([
                {"role": "system", "content": "Определи, как закончилась переписка. ENDED — естественно: прощание, "
                 "«пока», «спокойной ночи», «спасибо, всё», тема закрыта, договорились и разошлись. ABRUPT — резко "
                 "оборвалась: собеседник просто перестал отвечать посреди разговора, после вопроса, на интересном "
                 "месте или посреди игры. Ответь одним словом: ENDED или ABRUPT."},
                {"role": "user", "content": dialog}])).upper()
            if "ABRUPT" not in verdict:
                self.log(f"[{name}] переписка закончилась естественно — не напоминаю о себе")
                return
            async with self.locks[chat]:
                rows2 = self.db.execute("SELECT role FROM h WHERE chat=? ORDER BY id DESC LIMIT 1", (chat,)).fetchone()
                if not rows2 or rows2[0] != "assistant" or chat in self.sending:
                    return
                mins = max(1, int((time.time() - self.db.execute("SELECT ts FROM h WHERE chat=? ORDER BY id DESC LIMIT 1", (chat,)).fetchone()[0]) / 60))
                tail = (f"[служебное: собеседник молчит уже {mins} мин, хотя разговор шёл активно и оборвался резко. "
                        "Напиши ОДНО короткое сообщение, чтобы естественно напомнить о себе и вернуть его в разговор — "
                        "в твоём стиле и по контексту беседы (например, в духе «ну ты куда пропал»), но придумай "
                        "свою формулировку, не повторяй прежние фразы и не упрекай. Если шла ролевая игра, можно "
                        "поторопить по сюжету.]")
                actions, _, raw = await self.ask_llm(chat, tail=tail)
                actions = [a for a in actions if a.get("type") == "text"][:1]
                if not actions:
                    return
                await self.deliver(chat, actions)
                self.nudge_due.pop(chat, None)  # напоминаем один раз
                self.log(f"[{name}] собеседник пропал — отправил напоминание")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.log(f"Напоминание не отправлено: {type(e).__name__} {friendly(e)}")

    # ---------- блокировка ----------
    async def block_chat(self, chat):
        last = ""
        for attempt in range(3):
            try:
                peer = await self.client.get_input_entity(chat)
                res = await self.client(BlockRequest(id=peer))
                if res is False:
                    last = "Telegram вернул отказ"
                else:
                    try:
                        full = await self.client(GetFullUserRequest(peer))
                        if not getattr(full.full_user, "blocked", True):
                            last = "Telegram не подтвердил блокировку"
                            await asyncio.sleep(2)
                            continue
                    except Exception:
                        pass  # проверка не удалась, но сам запрос прошёл
                    return True, ""
            except FloodWaitError as e:
                last = f"FloodWait {e.seconds}с"
                await asyncio.sleep(min(e.seconds + 1, 30))
            except Exception as e:
                last = f"{type(e).__name__}: {e}"
                await asyncio.sleep(2)
        return False, last

    # ---------- метка начала ролевой сессии ----------
    MARKERS = ("!!", "??", "..")

    def game_get(self, chat):
        return False  # ролевых сессий больше нет: один промт на чат

    def game_set(self, chat, on):
        pass

    @staticmethod
    def marker_hint():
        return ("Если ИМЕННО В ЭТОМ ответе начинается ролевая игра (ты добавляешь roleplay: true), добавь в самый "
                "конец ПЕРВОГО сообщения этого ответа без пробела ровно один знак на выбор: «!!», «??» или «..». "
                "Выбери по настроению начала: «!!» — бодрый, яркий или напряжённый старт; «??» — интригующий, "
                "вопросительный; «..» — спокойный, таинственный. Это тайная метка начала сессии для администратора: "
                "не объясняй её и больше нигде в игре так не ставь. Если игра не начинается — знаков не ставь.")

    def ensure_marker(self, actions):
        for a in actions:
            if a.get("type") != "text":
                continue
            t = a["text"].rstrip()
            if t.endswith(self.MARKERS):
                return
            if t.endswith("?"):
                a["text"] = t.rstrip("?") + "??"
            elif t.endswith("!"):
                a["text"] = t.rstrip("!") + "!!"
            else:
                a["text"] = t.rstrip(".…") + ".."
            return

    async def fix_typo(self, chat, msg, rowid, right, typo):
        """Через несколько секунд после отправки: правим сообщение, пишем «*слово» или оставляем как есть."""
        try:
            wrong_text, bad, good = typo
            c = self.cfg
            leave = float(c.get("typo_leave_pct", 15))
            r = random.random() * 100
            lo, hi = sorted(float(x) for x in c.get("typo_fix_delay", [8, 15]))
            if r < leave:
                self.log(f"Опечатка «{bad}» оставлена без исправления")
                return
            await asyncio.sleep(random.uniform(lo, hi))
            if not self.enabled:
                return
            if random.random() < 0.6:  # правка того же сообщения
                await self.flood_retry(lambda: self.client.edit_message(chat, msg, right))
                self.db.execute("UPDATE h SET content=? WHERE id=?", (right, rowid))
                self.db.commit()
                self.log(f"Опечатка «{bad}» исправлена правкой сообщения")
            else:  # как делают люди: «*слово»
                star = await self.send_text(chat, "*" + good, speed=max(3.0, float(c.get("typing_speed", 6))))
                if star is not None:
                    self.sent_ids.add(star.id)
                    self.add_history(chat, "assistant", "*" + good)
                    self.log(f"Опечатка «{bad}» исправлена звёздочкой")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.log(f"Исправление опечатки не удалось: {type(e).__name__} {friendly(e)}")

    # ---------- Предложение после первой ролевой игры ----------
    def dnd_get(self, chat):
        row = self.db.execute("SELECT turns, stage FROM dnd WHERE chat=?", (chat,)).fetchone()
        return (row[0], row[1]) if row else (0, "free")

    def dnd_set(self, chat, turns, stage):
        self.db.execute("INSERT OR REPLACE INTO dnd (chat, turns, stage) VALUES (?,?,?)", (chat, turns, stage))
        self.db.commit()

    async def chat_once(self, messages, max_tokens=5, temperature=0.0):
        r = await self.http.post(DEEPSEEK_URL, headers={"Authorization": f"Bearer {self.cfg['deepseek_key']}"},
                                 json={"model": self.cfg["model"], "temperature": temperature,
                                       "max_tokens": max_tokens, "messages": messages})
        r.raise_for_status()
        return r.json()["choices"][0]["message"]["content"] or ""

    REFUSE_FAST = re.compile(r"^(?:ну\s+)?(?:нет|неа|не хочу|не буду|не надо|не нужно|не интересно|неинтересно|отстань|"
                             r"не куплю|не стану|не хочу платить|не буду платить)(?:\s+спасибо)?[\s.!,)]*$", re.I)
    NEW_GAME_HINT = re.compile(r"игр|сыгра|ролев|\bрп\b|сценари|сюжет|сеттинг|приключен|сцен|сесси", re.I)
    NEW_GAME_SWITCH = re.compile(r"(друг|нов|ещё|еще|иную|иное)\w*\s+(игр|сюжет|сценари|сеттинг|сесси|истори|рол)|"
                                 r"заново|с начала|сначала|смени\w*\s+(игр|сюжет|сеттинг)", re.I)

    async def classify_offer(self, chat):
        """agree / refuse / unclear — реакция собеседника на предложение."""
        hist = self.get_history(chat)
        last = hist[-1]["content"] if hist and hist[-1]["role"] == "user" else ""
        tail = last.strip().split("\n")[-1].strip()  # несколько сообщений подряд склеены — смотрим на последнее
        if self.REFUSE_FAST.match(tail) and len(tail) <= 40:
            return "refuse"
        offer = next((m["content"] for m in reversed(hist[:-1]) if m["role"] == "assistant"), "")
        system = ("Ты классификатор. Ведущий игры предложил собеседнику продолжить игры за покупку доступа. "
                  f"Последние сообщения ведущего: «{offer[-600:]}»\n"
                  "Определи реакцию собеседника на предложение. Ответь ОДНИМ словом:\n"
                  "agree — человек согласен купить доступ прямо сейчас: говорит, что оплатил или оплатит сейчас, "
                  "или спрашивает, как оплатить;\n"
                  "refuse — отказывается: «нет», «не хочу», «не буду платить», «не надо», «неинтересно», «это дорого, "
                  "не куплю», прощается и уходит, ругается, требует отстать;\n"
                  "unclear — всё остальное: вопросы о предложении, торг, просьба играть бесплатно или «хотя бы "
                  "немного», давление на жалость, «нет денег», обида, обещание заплатить потом, «подумаю», "
                  "реплика не про предложение.")
        out = (await self.chat_once([{"role": "system", "content": system},
                                     {"role": "user", "content": last}])).lower()
        return "refuse" if "refuse" in out else "agree" if "agree" in out else "unclear"

    async def wants_new_game(self, chat):
        """Просит ли собеседник начать НОВУЮ ролевую игру (а не продолжает текущую и не просто болтает)."""
        hist = self.get_history(chat, 8)
        dialog = "\n".join(f"{'Я' if m['role'] == 'assistant' else 'Собеседник'}: {m['content'][:300]}" for m in hist)
        out = (await self.chat_once([
            {"role": "system", "content": "Определи, просит ли собеседник в ПОСЛЕДНЕМ сообщении начать новую, другую "
             "ролевую игру или сессию (после окончания прежней или вместо неё). Продолжение текущей игры, новые сцены "
             "и повороты внутри неё, а также обычный разговор — это НЕ новая игра. Ответь одним словом: YES или NO."},
            {"role": "user", "content": dialog}])).upper()
        return "YES" in out

    def offer_hint_forced(self):
        return ("Собеседник хочет начать НОВУЮ ролевую игру. Саму игру не начинай. Вместо этого предложи продолжить: "
                "сколько угодно новых игр за покупку доступа. Придумай предложение по контексту прошлой игры: "
                "упомяни его героя или роль, сюжет и яркие моменты, покажи, что ждёт дальше, чтобы захотелось "
                "продолжить. Опирайся ТОЛЬКО на факты из описания предложения ниже и не выдумывай цен, условий, "
                "бонусов и содержимого, которых там нет. Ссылку включи дословно. Не добавляй поле roleplay. "
                f"ОПИСАНИЕ ПРЕДЛОЖЕНИЯ:\n{self.offer_about_text()}")

    def gate_hint(self, reminders=0):
        base = ("Продолжение ролевых игр платное, и оплата ещё не подтверждена. Играть, начинать или продолжать "
                "ролевую игру можно ТОЛЬКО после оплаты: ни полностью, ни «хоть немного», ни одной сценой или "
                "репликой персонажа. Если собеседник давит на жалость, просит бесплатно или «в последний раз», "
                "обещает заплатить потом, торгуется, говорит, что нет денег, обижается или грозится уйти — "
                "сочувствуй по-человечески, но вежливо и спокойно оставайся при условии. Не уступай, не придумывай "
                "скидок, исключений и отсрочек, не извиняйся за условие. Не добавляй в JSON поле roleplay. "
                "Общаться на обычные темы вне игры можно. ")
        tail = ("Мягко напомни о предложении и ссылке. " if reminders <= 1
                else "Не повторяй предложение целиком, коротко подтверди условие и ссылку. ")
        return base + tail + f"ОПИСАНИЕ ПРЕДЛОЖЕНИЯ:\n{self.offer_about_text()}"

    def offer_about_text(self):
        c = self.cfg
        parts = []
        what = (c.get("offer_what") or c.get("offer_about") or "").strip()
        for label, val in (("Что предлагается", what), ("Цена и условия", c.get("offer_price")),
                           ("Что получит человек", c.get("offer_perks")), ("Ссылка", c.get("offer_link")),
                           ("Как подавать", c.get("offer_extra"))):
            if (val or "").strip():
                parts.append(f"{label}: {val.strip()}")
        return "\n".join(parts)

    def offer_link(self):
        link = (self.cfg.get("offer_link") or "").strip()
        if link:
            return link
        m = re.search(r"(?:https?://|t\.me/)\S+", self.cfg.get("offer_about") or self.cfg.get("offer_what") or "")
        return m.group(0).rstrip(".,)»") if m else ""

    async def refuse_and_block(self, chat, why):
        """Прощание и блокировка. После этого бот с человеком больше не общается."""
        c, name = self.cfg, self.names.get(chat, chat)
        self.log(f"[{name}] {why} — завершаю общение")
        farewell = (c.get("offer_farewell") or "").strip()
        if farewell:
            await self.deliver(chat, [{"type": "text", "text": farewell}])
        self.game_set(chat, False)
        self.nudge_due.pop(chat, None)
        if c.get("offer_block_on_refuse", True):
            await asyncio.sleep(random.uniform(1, 3))
            ok, err = await self.block_chat(chat)
            if ok:
                self.log(f"[{name}] пользователь заблокирован")
            else:
                self.log(f"[{name}] НЕ удалось заблокировать: {err}. Повторю при его следующем сообщении")
                self.dnd_set(chat, 0, "blockfail")
                return
        self.dnd_set(chat, 0, "blocked")

    async def dnd_reply(self, chat):
        c, name = self.cfg, self.names.get(chat, chat)
        turns, stage = self.dnd_get(chat)
        if stage == "blocked":
            return
        if stage == "blockfail":  # прошлая блокировка не удалась — пробуем снова, молча
            ok, err = await self.block_chat(chat)
            self.log(f"[{name}] повторная блокировка: " + ("готово" if ok else f"не удалось ({err})"))
            if ok:
                self.dnd_set(chat, 0, "blocked")
            return
        if stage == "awaiting":
            stage = "offered0"
        hint, reminders = "", 0
        in_game = self.game_get(chat)

        # 1) человек уже получил предложение: разбираем его реакцию
        if stage.startswith("offered"):
            reminders = int(stage[7:] or 0)
            try:
                verdict = await self.classify_offer(chat)
            except Exception as e:
                self.log(f"[{name}] не удалось разобрать реакцию: {friendly(e)}")
                verdict = "unclear"
            self.log(f"[{name}] реакция на предложение: {verdict}")
            if verdict == "refuse":
                return await self.refuse_and_block(chat, "отказался")
            if verdict == "agree":
                stage = "active"
                self.dnd_set(chat, 0, "active")
                hint = "Собеседник согласился на продолжение игр. Коротко и тепло поблагодари и продолжай общение."
            else:
                reminders += 1
                if reminders > int(c.get("offer_max_unclear", 2)):
                    return await self.refuse_and_block(chat, f"не согласился после {reminders - 1} напоминаний")
                self.dnd_set(chat, 0, f"offered{reminders}")

        gated = stage.startswith("offered")
        last_user = ""
        hist = self.get_history(chat, 2)
        if hist and hist[-1]["role"] == "user":
            last_user = hist[-1]["content"]

        # 2) первая игра закончилась (или заглохла) и человек просит новую — делаем предложение
        if not gated and stage in ("playing", "played1") and last_user:
            if stage == "playing" and in_game:
                rows = self.db.execute("SELECT ts FROM h WHERE chat=? ORDER BY id DESC LIMIT 2", (chat,)).fetchall()
                if len(rows) == 2 and rows[0][0] - rows[1][0] > 6 * 3600:  # игра давно брошена — считаем оконченной
                    self.game_set(chat, False)
                    self.dnd_set(chat, 0, "played1")
                    stage, in_game = "played1", False
            trigger = (self.NEW_GAME_HINT.search(last_user) if stage == "played1" and not in_game
                       else self.NEW_GAME_SWITCH.search(last_user))
            if trigger:
                try:
                    want = await self.wants_new_game(chat)
                except Exception as e:
                    self.log(f"[{name}] не удалось понять, хочет ли новую игру: {friendly(e)}")
                    want = False
                if want:
                    actions, _, raw = await self.ask_llm(chat, self.offer_hint_forced())
                    if actions:
                        link = self.offer_link()
                        if link and link not in " ".join(a.get("text", "") for a in actions):
                            actions.append({"type": "text", "text": link})
                        self.game_set(chat, False)
                        await self.deliver(chat, actions)
                        self.dnd_set(chat, 0, "offered0")
                        self.log(f"[{name}] новая игра: отправлено предложение")
                        return

        if gated:  # оплаты нет — играть нельзя, что бы ни говорил собеседник
            hint = (hint + " " if hint else "") + self.gate_hint(reminders)
        in_game = self.game_get(chat)
        if not gated and not in_game:
            hint = (hint + " " if hint else "") + self.marker_hint()
        actions, skipped, raw = await self.ask_llm(chat, hint)
        flag = lambda k: bool(re.search(rf'"{k}"\s*:\s*true', raw, re.I))
        if gated and (flag("roleplay") or not actions):  # модель поддалась и начала играть — переделываем
            if actions:
                self.log(f"[{name}] модель попыталась играть без оплаты — переделываю ответ")
            actions, skipped, raw = await self.ask_llm(
                chat, hint + " ВАЖНО: играть сейчас категорически нельзя. Ответь вне игры, без сцен и реплик персонажей.")
            if flag("roleplay") or not actions:
                link = self.offer_link()
                actions = [{"type": "text", "text": "Продолжение игр доступно только после оформления доступа"
                                                    + (f": {link}" if link else ".")}]
        if not actions:
            self.log(f"[{name}] без ответа. Ответ модели: {raw[:2000]!r}")
            return
        if not gated:
            if flag("roleplay") and not in_game and not flag("roleplay_ended"):
                self.ensure_marker(actions)  # начало сессии — тайная метка для администратора
                self.game_set(chat, True)
                self.log(f"[{name}] начало ролевой сессии (метка в конце сообщения)")
            elif flag("roleplay_ended"):
                self.game_set(chat, False)
        await self.deliver(chat, actions)
        self.log(f"Ответил {name}: {len(actions)} сообщ.")
        if flag("no_offer") and not gated:  # собеседник сообщил, что ему нет 18
            self.dnd_set(chat, 0, "minor")
        elif stage in ("free", "playing") and not gated:
            started = stage == "playing" or flag("roleplay")
            if started and flag("roleplay_ended"):
                self.dnd_set(chat, 0, "played1")
                self.log(f"[{name}] первая ролевая игра завершена")
            elif started:
                self.dnd_set(chat, 0, "playing")

    # ---------- «Сознание»: умный режим сессий, воронка, покупки ----------
    def funnel_get(self, chat):
        r = self.db.execute("SELECT sessions, msgs FROM funnel WHERE chat=?", (chat,)).fetchone()
        return (r[0], r[1]) if r else (0, 0)

    def funnel_set(self, chat, sessions=None, msgs=None):
        a, b = self.funnel_get(chat)
        self.db.execute("INSERT OR REPLACE INTO funnel (chat, sessions, msgs) VALUES (?,?,?)",
                        (chat, a if sessions is None else sessions, b if msgs is None else msgs))
        self.db.commit()

    def purchase_count(self, user_id):
        return self.db.execute("SELECT COUNT(*) FROM purchases WHERE user_id=?", (user_id,)).fetchone()[0]

    def dialog_text(self, chat, n=10):
        h = self.get_history(chat, n)
        return "\n".join(f"{'Я' if m['role'] == 'assistant' else 'Собеседник'}: {m['content'][:400]}" for m in h)

    def funnel_bump(self, chat):
        """Каждое отправленное ботом сообщение приближает предложение или перевод на другой аккаунт."""
        phase, n = self.funnel_get(chat)
        self.funnel_set(chat, msgs=n + 1)

    async def do_redirect(self, chat, kind="after"):
        """Бот пишет «меня взломали, переходи на другой аккаунт», кидает ссылку и замолкает в этом чате навсегда."""
        c, name = self.cfg, self.names.get(chat, chat)
        link = (c.get("redirect_link") or "").strip()
        base = c.get("redirect_after") or DEFAULT_REDIRECT_AFTER
        hint = (f"{base}\nСочини сообщение своими словами по контексту разговора, коротко и по-человечески, как "
                f"живой человек, без паники и канцелярита. Ссылку на другой аккаунт включи дословно: {link}. "
                "Не выдумывай других подробностей.")
        actions, _, raw = await self.ask_llm(chat, hint)
        if not actions:
            actions = [{"type": "text", "text": f"у меня тут какие-то проблемы с аккаунтом, пиши сюда: {link}"}]
        joined = " ".join(a.get("text", "") for a in actions)
        if link and link not in joined:
            actions.append({"type": "text", "text": link})
        await self.deliver(chat, actions)
        self.dnd_set(chat, 0, "redirected")
        self.nudge_due.pop(chat, None)
        self.log(f"[{name}] переведён на другой аккаунт; больше не отвечаю в этом чате")

    def offer_hint_funnel(self):
        return ("Пора предложить собеседнику продолжение за покупку доступа к платному контенту. Сделай это естественно, "
                "по контексту вашего разговора: упомяни, что вам было интересно общаться, и что ждёт дальше. Опирайся "
                "ТОЛЬКО на факты из описания предложения ниже, не выдумывай цен, условий и содержимого. Ссылку включи "
                f"дословно. ОПИСАНИЕ ПРЕДЛОЖЕНИЯ:\n{self.offer_about_text()}")

    async def funnel_reply(self, chat):
        """Воронка: через offer_after_msgs сообщений бота - предложение; после покупки через redirect_after_msgs - перевод."""
        c, name = self.cfg, self.names.get(chat, chat)
        _, stage = self.dnd_get(chat)
        if stage in ("redirected", "blocked", "blockfail"):
            return
        phase, cnt = self.funnel_get(chat)  # phase: 0 - до предложения, 1 - предложено, 2 - куплено
        offer_n, redir_n = int(c.get("offer_after_msgs", 40)), int(c.get("redirect_after_msgs", 60))
        hint = ""
        if stage != "minor":
            if phase == 2 and cnt >= redir_n and (c.get("redirect_link") or "").strip():
                return await self.do_redirect(chat)
            if phase in (0, 1) and cnt >= offer_n:
                actions, _, raw = await self.ask_llm(chat, self.offer_hint_funnel())
                if actions:
                    link = self.offer_link()
                    if link and link not in " ".join(a.get("text", "") for a in actions):
                        actions.append({"type": "text", "text": link})
                    await self.deliver(chat, actions)
                    self.funnel_set(chat, sessions=1, msgs=0)
                    self.log(f"[{name}] отправлено предложение (после {cnt} сообщений бота)")
                    return
            if phase == 1:
                hint = ("Платный контент человек ещё не купил. Не давай его и не обещай бесплатно, даже если давит на "
                        "жалость или торгуется: сочувствуй спокойно и оставайся при условии. Покупку ты увидишь сама, "
                        "слова «я оплатил» не считаются подтверждением, пока нет подтверждения скажи, что проверишь.")
        actions, _, raw = await self.ask_llm(chat, hint)
        if not actions:
            self.log(f"[{name}] без ответа. Ответ модели: {raw[:2000]!r}")
            return
        if re.search(r'"no_offer"\s*:\s*true', raw, re.I):
            self.dnd_set(chat, 0, "minor")
        await self.deliver(chat, actions)
        self.log(f"Ответил {name}: {len(actions)} сообщ.")

    # ---- канал покупок ----
    @staticmethod
    def parse_purchase(text):
        m = re.search(r"\d{5,}", (text or "").replace(" ", ""))
        return int(m.group(0)) if m else None

    async def purchases_sync(self, ref=None):
        c = self.cfg
        ref = (ref if ref is not None else c.get("purchase_channel") or "").strip()
        if not ref:
            return "Канал покупок не указан."
        if self.pur_busy:
            return "Синхронизация покупок уже идёт."
        self.pur_busy = True
        try:
            ent, topic = await self.resolve_channel(ref)
            if ref != c.get("purchase_channel"):
                c["purchase_channel"] = ref
                self.cfg_changed()
            self.watch_purchases(ent, topic)
            baseline = self.db.execute("SELECT v FROM meta WHERE k='pur_base'").fetchone()
            first = not baseline or baseline[0] != ref
            posts = await self.read_posts(ent, topic, 500)
            new = bad = 0
            for m in posts:
                if self.db.execute("SELECT 1 FROM purchases WHERE post_id=?", (m.id,)).fetchone():
                    continue
                uid = self.parse_purchase(m.raw_text)
                if not uid:
                    bad += 1
                    continue
                await self.on_purchase(m.id, uid, react=not first)
                new += 1
            if first:
                self.db.execute("INSERT OR REPLACE INTO meta (k,v) VALUES ('pur_base',?)", (ref,))
                self.db.commit()
            self.pur_last = time.time()
            total = self.db.execute("SELECT COUNT(*) FROM purchases").fetchone()[0]
            msg = (f"Канал покупок «{getattr(ent, 'title', ref)}»: записано {new} новых, всего {total}"
                   + (" (прежние записи учтены как уже оплаченные, без реакций)" if first and new else "")
                   + (f", постов без id: {bad}" if bad else "") + ".")
            self.log(msg)
            return msg
        except asyncio.CancelledError:
            raise
        except Exception as e:
            msg = f"Канал покупок не прочитан: {type(e).__name__} {friendly(e)}"
            self.log(msg)
            return msg
        finally:
            self.pur_busy = False

    def purchases_threadsafe(self, ref=None):
        if self.loop and self.loop.is_running():
            return asyncio.run_coroutine_threadsafe(self.purchases_sync(ref), self.loop)
        return None

    def watch_purchases(self, ent, topic=None):
        if self.pur_handler is not None:
            self.client.remove_event_handler(self.pur_handler)

        async def h(event):
            m = event.message
            if topic and self.msg_topic(m) != topic:
                return
            if self.db.execute("SELECT 1 FROM purchases WHERE post_id=?", (m.id,)).fetchone():
                return
            uid = self.parse_purchase(m.raw_text)
            if uid:
                await self.on_purchase(m.id, uid, react=True)
        self.pur_handler = h
        self.client.add_event_handler(h, events.NewMessage(chats=[ent]))

    async def on_purchase(self, post_id, uid, react=True):
        self.db.execute("INSERT OR IGNORE INTO purchases (post_id, user_id, ts) VALUES (?,?,?)", (post_id, uid, time.time()))
        self.db.commit()
        self.log(f"Покупка: пользователь {uid}" + ("" if react else " (учтена без реакции)"))
        _, stage = self.dnd_get(uid)
        if stage in ("redirected", "blocked", "blockfail", "minor"):
            return
        phase, _n = self.funnel_get(uid)
        if phase == 2:
            return
        self.funnel_set(uid, sessions=2, msgs=0)  # отсчёт перевода на второй аккаунт идёт от покупки
        if react and self.enabled and self.get_history(uid, 1):
            self.bg_task(self.purchase_reaction(uid))

    async def purchase_reaction(self, chat):
        try:
            async with self.locks[chat]:
                hint = (self.cfg.get("purchase_reaction") or DEFAULT_PURCHASE_REACTION)
                actions, _, raw = await self.ask_llm(chat, hint)
                if actions:
                    await self.deliver(chat, actions)
                    self.log(f"[{self.names.get(chat, chat)}] отреагировала на покупку")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.log(f"Реакция на покупку не удалась: {friendly(e)}")

    # ---------- логика ответа ----------
    async def respond(self, chat, last_msg, active=False):
        try:
            await asyncio.sleep(random.uniform(*self.rng("debounce")))
            await self.wait_user_idle(chat)
            wait = self.seconds_until_open()
            if wait:
                self.log(f"[{self.names.get(chat, chat)}] вне активных часов, отвечу примерно через {int(wait // 60)} мин")
                await asyncio.sleep(wait + random.uniform(300, 1800))
            async with self.locks[chat]:
                if not self.enabled or time.time() < self.paused_until.get(chat, 0):
                    return
                if self.rate_limited(chat):
                    self.log(f"[{self.names.get(chat, chat)}] достигнут лимит ответов в час, пропуск")
                    return
                if not active:  # диалог остыл: ✓✓ ставятся не сразу, а через пару секунд после них начинаем писать
                    await asyncio.sleep(random.uniform(*self.rng("first_delay")))
                    await self.mark_read(chat, last_msg)
                    await asyncio.sleep(random.uniform(*self.rng("after_read_delay")))
                await self.wait_user_idle(chat)
                pend = [t for t in self.media_tasks.get(chat, ()) if not t.done()]
                if pend:  # ждём, пока бот «рассмотрит» присланные фото/видео
                    await asyncio.wait(pend, timeout=90)
                if self.cfg.get("smart_session") and chat > 0:
                    await self.funnel_reply(chat)
                    return
                actions, skipped, raw = await self.ask_llm(chat, "")
                if not actions:
                    why = "модель решила не отвечать" if skipped else "модель вернула пустой/непонятный ответ"
                    self.log(f"[{self.names.get(chat, chat)}] без ответа: {why}. Ответ модели: {raw[:2000]!r}")
                    return
                await self.deliver(chat, actions)
                self.log(f"Ответил {self.names.get(chat, chat)}: {len(actions)} сообщ.")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.log(f"Ошибка ответа ({self.names.get(chat, chat)}): {friendly(e)}")

    @staticmethod
    def describe(m):
        text = m.raw_text or ""
        tag = ""
        if m.sticker:
            tag = f"[стикер {getattr(m.file, 'emoji', '') or ''}]"
        elif m.voice:
            tag = "[голосовое сообщение — содержание недоступно]"
        elif m.video_note:
            tag = "[видеокружок — содержимое неизвестно]"
        elif m.photo:
            tag = "[фото — содержимое неизвестно]"
        elif m.video:
            tag = "[видео — содержимое неизвестно]"
        elif getattr(m, "poll", None):
            try:
                p = m.poll.poll
                q = getattr(p.question, "text", p.question)
                tag = "[опрос: " + str(q) + " — " + "; ".join(str(getattr(a.text, "text", a.text)) for a in p.answers) + "]"
            except Exception:
                tag = "[опрос]"
        elif getattr(m, "contact", None):
            c = m.contact
            tag = f"[контакт: {getattr(c, 'first_name', '')} {getattr(c, 'last_name', '')}]".replace("  ", " ")
        elif getattr(m, "geo", None):
            tag = "[геопозиция]"
        elif getattr(m, "web_preview", None) and not m.media.__class__.__name__ == "MessageMediaDocument":
            w = m.web_preview
            tag = "[ссылка: " + " — ".join(x for x in (getattr(w, "title", None), getattr(w, "description", None)) if x)[:200] + "]"
        elif m.media:
            tag = "[файл — содержимое неизвестно]"
        return f"{Engine.fwd_tag(m)}{tag} {text}".strip()

    @staticmethod
    def fwd_tag(m):
        """Пометка «переслано», чтобы модель не принимала чужие слова за слова собеседника."""
        f = getattr(m, "forward", None)
        if not f:
            return ""
        src = getattr(f, "from_name", None)
        if not src:
            o = getattr(f, "sender", None) or getattr(f, "chat", None)
            src = getattr(o, "title", None) or getattr(o, "first_name", None) or getattr(o, "username", None)
        return f"[ПЕРЕСЛАННОЕ сообщение{' от ' + str(src) if src else ''} — это чужие слова, собеседник их не писал, а переслал тебе] "

    # ---------- групповые чаты ----------
    def group_cfg(self, chat):
        if chat in self.admin_ids():
            return None
        cc = (self.cfg.get("chats") or {}).get(str(chat))
        if not cc or not cc.get("enabled", True):
            return None
        full = dict(DEFAULT_CHAT)
        full.update(cc)
        return full

    @staticmethod
    def person_name(s):
        if s is None:
            return "кто-то"
        name = " ".join(x for x in (getattr(s, "first_name", None), getattr(s, "last_name", None)) if x)
        return name or getattr(s, "title", None) or getattr(s, "username", None) or str(getattr(s, "id", "?"))

    def hour_ok(self, cc):
        start, end, h = int(cc["hours_start"]), int(cc["hours_end"]), self.now().hour
        return (start <= h < end) if start < end else (h >= start or h < end)

    async def list_groups(self):
        """Групповые чаты аккаунта — для выбора в интерфейсе."""
        out = []
        async for d in self.client.iter_dialogs(limit=500):
            if d.is_group:
                out.append({"id": d.id, "title": d.name or str(d.id),
                            "type": "супергруппа" if getattr(d.entity, "megagroup", False) else "группа"})
        return out

    async def on_group_message(self, event, cc):
        chat, m = event.chat_id, event.message
        if getattr(m, "action", None):  # служебные сообщения (вступил, закрепил и т.п.)
            return
        sender = await event.get_sender()
        if sender is None or getattr(sender, "bot", False):
            return
        name = self.person_name(sender)
        mem = self.members[chat]
        mem.pop(getattr(sender, "id", None), None)
        mem[getattr(sender, "id", None)] = name
        while len(mem) > 30:
            mem.pop(next(iter(mem)))
        content = self.describe(m)
        if not content:
            return
        reply_info, to_me, to_other = "", False, False
        if getattr(m, "is_reply", False):
            try:
                r = await m.get_reply_message()
                if r is not None:
                    to_me = r.sender_id == self.me_id
                    to_other = not to_me
                    who = "тебе" if to_me else self.person_name(await r.get_sender())
                    snip = (r.raw_text or "[медиа]").replace("\n", " ")[:60]
                    reply_info = f" (в ответ {who}: «{snip}»)"
            except Exception:
                pass
        low = (m.raw_text or "").lower()
        names = [a.strip().lower() for a in re.split(r"[,;\n]", cc.get("aliases", "")) if a.strip()]
        names += [x.lower() for x in (getattr(self, "me_name", ""), getattr(self, "me_username", "")) if x]
        mentioned = to_me or bool(getattr(m, "mentioned", False)) or any(
            re.search(r"(?<!\w)" + re.escape(a) + r"(?!\w)", low) for a in names)
        prefix = f"{name}{reply_info}: "
        self.log(f"[{cc.get('title') or chat}] {name}: {content[:60]}")
        rowid = self.add_history(chat, "user", prefix + content)
        kind = self.media_kind(m)
        if kind and self.cfg.get("vision_enabled", True):
            t = asyncio.create_task(self.enrich_media(m, rowid, kind, prefix))
            self.media_tasks[chat].add(t)
            t.add_done_callback(lambda _t, ch=chat: self.media_tasks[ch].discard(_t))
        if not self.enabled or time.time() < self.paused_until.get(chat, 0):
            return
        pend = self.pending.get(chat)
        has_pending = bool(pend and not pend.done())
        if mentioned:
            self.group_addr[chat], self.group_target[chat] = True, m.id
        elif not has_pending:
            recent = time.time() - self.group_bot_last.get(chat, 0) < 900  # бот недавно участвовал в беседе
            if cc["mode"] == "mention":
                return
            if recent and not to_other:
                self.group_addr[chat] = "maybe"  # обращаются ли к боту по смыслу, решит нейросеть
            elif cc["mode"] == "context":
                return
            elif random.random() * 100 >= float(cc["activity"]):
                return
            else:
                self.group_addr[chat] = False
        self.group_last[chat] = m
        if has_pending and chat not in self.sending:
            pend.cancel()  # в чате продолжают писать — ждём, пока беседа затихнет
        self.pending[chat] = asyncio.create_task(self.respond_group(chat))

    async def respond_group(self, chat):
        try:
            cc = self.group_cfg(chat)
            if not cc:
                return
            await asyncio.sleep(random.uniform(*pair(cc["debounce"])))
            async with self.locks[chat]:
                cc = self.group_cfg(chat)
                if not cc or not self.enabled or time.time() < self.paused_until.get(chat, 0):
                    return
                title = cc.get("title") or chat
                if cc.get("hours_enabled") and not self.hour_ok(cc):
                    return
                q = self.reply_times[chat]
                while q and time.time() - q[0] > 3600:
                    q.popleft()
                if len(q) >= int(cc["max_per_hour"]):
                    self.log(f"[{title}] достигнут лимит ответов в час")
                    return
                addressed = self.group_addr.get(chat, False)
                if addressed == "maybe":
                    try:
                        addressed = await self.addressed_by_context(chat, cc)
                    except Exception as e:
                        self.log(f"[{title}] не удалось понять, к кому обращаются: {friendly(e)}")
                        addressed = False
                    self.group_addr[chat] = addressed
                    if not addressed:
                        if cc["mode"] == "context" or random.random() * 100 >= float(cc["activity"]):
                            return
                lo, hi = pair(cc["delay"])
                await asyncio.sleep(random.uniform(lo, hi) * (0.5 if addressed else 1))
                pend = [t for t in self.media_tasks.get(chat, ()) if not t.done()]
                if pend:
                    await asyncio.wait(pend, timeout=90)
                hist = self.get_history(chat, int(cc["history_limit"]))
                if not hist or hist[-1]["role"] != "user":  # после нашего сообщения новых нет
                    return
                actions, skipped, raw = await self.ask_llm_group(chat, cc, addressed)
                if not actions:
                    if addressed:
                        self.log(f"[{title}] обратились, но ответа нет. Ответ модели: {raw[:160]!r}")
                    return
                self.group_addr[chat] = False
                self.group_bot_last[chat] = time.time()
                if self.group_last.get(chat) is not None:
                    await self.mark_read(chat, self.group_last[chat])
                target = self.group_target.get(chat) if (addressed and cc.get("reply_to", True)) else None
                await self.deliver(chat, actions, reply_to=target, speed=float(cc["typing_speed"]))
                self.log(f"[{title}] ответил: {len(actions)} сообщ.")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.log(f"Ошибка в групповом чате ({chat}): {friendly(e)}")

    async def addressed_by_context(self, chat, cc):
        """Обращаются ли к боту по смыслу (без имени): продолжение диалога с ним, ответ на его реплику и т.п."""
        me = getattr(self, "me_name", "я")
        rows = self.get_history(chat, 8)
        dialog = "\n".join(f"{'[ТЫ] ' + me if r['role'] == 'assistant' else r['content']}"
                           + (f": {r['content']}" if r["role"] == "assistant" else "") for r in rows)
        out = (await self.chat_once([
            {"role": "system", "content": (
                f"Ты — {me}, участник группового чата «{cc.get('title') or chat}». Определи, обращено ли ПОСЛЕДНЕЕ "
                "сообщение (или последние подряд) именно к тебе, даже если твоё имя не названо: это продолжение "
                "разговора с тобой, ответ на твой вопрос или реплику, уточнение к твоим словам, вопрос, адресованный "
                "тебе по смыслу. Если люди говорят между собой, обращаются к другому участнику или ко всем без "
                "отношения к тебе — это не к тебе. Ответь одним словом: YES или NO.")},
            {"role": "user", "content": dialog[-3500:]}])).upper()
        res = "YES" in out
        self.log(f"[{cc.get('title') or chat}] обращаются ко мне по смыслу: {'да' if res else 'нет'}")
        return res

    async def ask_llm_group(self, chat, cc, addressed):
        media = self.available_media(chat)
        media_text = "\n".join(f'- "{k}": {v}' for k, v in media.items()) or "(нет доступных)"
        base = (cc.get("prompt") or "").strip() or self.cfg["persona"]
        me_name, me_user = getattr(self, "me_name", "я"), getattr(self, "me_username", "")
        people = ", ".join(self.members[chat].values()) or "пока никого не видел"
        extra = (cc.get("aliases") or "").strip()
        info = (f"Сейчас: {self.now().strftime('%A, %d.%m.%Y %H:%M')}. Ты находишься в групповом чате "
                f"«{cc.get('title') or chat}». Ты — {me_name}" + (f" (@{me_user})" if me_user else "") +
                ": это твой аккаунт, остальные участники — другие люди. "
                f"Участники, которых ты видел в этом чате: {people}. "
                "Сообщения участников приходят в формате «Имя: текст», а если это ответ на чьё-то сообщение — "
                "«Имя (в ответ Кому: «цитата»): текст». Твои собственные прошлые сообщения — это сообщения "
                "ассистента. К тебе могут обращаться по имени, @username" + (f", {extra}" if extra else "") +
                " или ответом на твоё сообщение.")
        task = ("К тебе сейчас обратились напрямую — ответь обязательно (skip=false)." if addressed else
                "К тебе напрямую не обращались. Вписывайся, только если это естественно: вопрос по твоей теме, "
                "шутка, ты в курсе, участники явно ждут реакции; иначе skip=true.")
        system = f"{base}\n\n{info}\n{task}\n{GROUP_FORMAT}\nДоступные медиа:\n{media_text}"
        actions, skipped, raw = await self.ask_llm(chat, "", system=system, limit=int(cc["history_limit"]))
        if me_name:  # модель иногда начинает реплику с «Имя:» — убираем
            pat = re.compile(r"^\s*" + re.escape(me_name) + r"\s*:\s*", re.I)
            for a in actions:
                if a.get("type") == "text":
                    a["text"] = pat.sub("", a["text"])
        return actions, skipped, raw

    async def on_raw_gift(self, update):
        # Подарок приходит как служебное сообщение (MessageService с действием MessageActionStarGift), а не
        # обычное текстовое - events.NewMessage(incoming=True), на котором висит on_incoming, такие сообщения
        # Telethon вообще не доставляет (строит события только для обычных Message). Поэтому подарки ловим
        # отдельно через сырые апдейты, иначе handle_gift_action никогда не вызывался бы.
        try:
            from telethon.tl.types import (UpdateNewMessage, UpdateNewChannelMessage, MessageService,
                                            MessageActionStarGift, PeerUser)
        except ImportError:
            return
        if not isinstance(update, (UpdateNewMessage, UpdateNewChannelMessage)):
            return
        msg = getattr(update, "message", None)
        if not isinstance(msg, MessageService) or not isinstance(getattr(msg, "action", None), MessageActionStarGift):
            return
        peer = getattr(msg, "peer_id", None)
        if not isinstance(peer, PeerUser):
            return  # дарят только в личных чатах - групповых/канальных подарков не бывает
        fake_event = types.SimpleNamespace(message=msg, chat_id=peer.user_id, is_private=True)
        self.bg_task(self.handle_gift_action(fake_event))

    async def on_incoming(self, event):
        if not event.is_private:
            m_ = event.message
            if getattr(m_, "mentioned", False) or getattr(m_, "is_reply", False):
                try:
                    await self.gate_check(event)  # плашка «подпишитесь на каналы»
                except Exception as ex:
                    self.log(f"Подписка по требованию чата не удалась: {type(ex).__name__}: {ex}")
            cc = self.group_cfg(event.chat_id)
            if cc and getattr(event, "is_group", False):
                await self.on_group_message(event, cc)
            return
        words = (event.raw_text or "").split()
        if words and words[0].lower().split("@")[0] in ("/notify", "/уведомления"):
            who = await event.get_sender()
            if (event.sender_id in self.bc["settings"]["allowed"]
                    or self.is_alert_user(event.sender_id, getattr(who, "username", None))):
                await self.notify_cmd(event.chat_id, words[1:])
                return
        if event.sender_id in self.bc["settings"]["allowed"]:
            await self.bc_allowed_message(event)  # допущен к рассылке: это команды, а не разговор
            return
        sender = await event.get_sender()
        if not isinstance(sender, User) or sender.bot or sender.is_self or sender.id == 777000:
            return
        chat = event.chat_id
        block, allow = parse_ids(self.cfg["block_ids"]), parse_ids(self.cfg["allow_ids"])
        if chat in block or (allow and chat not in allow):
            return
        self.names[chat] = sender.first_name or sender.username or str(chat)
        if self.cfg.get("smart_session") and self.dnd_get(chat)[1] == "redirected":
            return  # человека уже перевели на другой аккаунт: не читаем и не отвечаем
        content = self.describe(event.message)
        if not content:
            return
        rp = ""
        if getattr(event.message, "is_reply", False):
            try:
                r = await event.message.get_reply_message()
                if r is not None:
                    who = "твоё" if r.out else "своё"
                    rp = f"(в ответ на {who} сообщение: «{(r.raw_text or '[медиа]').replace(chr(10), ' ')[:80]}») "
            except Exception:
                pass
        content = rp + content
        self.nudge_due.pop(chat, None)  # собеседник вернулся
        self.log(f"Входящее от {self.names[chat]} (id {chat}): {content[:70]}")
        rowid = self.add_history(chat, "user", content)
        kind = self.media_kind(event.message)
        if kind and self.cfg.get("vision_enabled", True):
            t = asyncio.create_task(self.enrich_media(event.message, rowid, kind, rp))
            self.media_tasks[chat].add(t)
            t.add_done_callback(lambda _t, ch=chat: self.media_tasks[ch].discard(_t))
        if time.time() < self.paused_until.get(chat, 0):
            return
        if chat in self.sending:  # бот сейчас отвечает — прерываем остаток, ответим заново на всё сразу
            self.interrupt.add(chat)
        task = self.pending.get(chat)
        if task and not task.done() and chat not in self.sending:
            task.cancel()  # человек дописал — отсчёт заново, ответим на всё сразу
        active = time.time() - self.last_out.get(chat, 0) < float(self.cfg["active_window"])
        if active and self.enabled:  # живой диалог — прочитано мгновенно
            t = asyncio.create_task(self.mark_read(chat, event.message))
            self.bg.add(t)
            t.add_done_callback(self.bg.discard)
        self.pending[chat] = asyncio.create_task(self.respond(chat, event.message, active))

    async def on_outgoing(self, event):
        chat = event.chat_id
        if event.id in self.admin_sent or (event.raw_text or "").startswith("🤖"):
            return  # собственные ответы бота
        if chat in self.admin_ids():  # админ-чат и «Избранное»: управление ботом командами
            if not (event.raw_text or "").strip().startswith("/"):
                if self.text_collect:
                    await self.tc_add(chat, event)
                elif self.bc_collect:
                    await self.bc_pool_add(chat, event.message)
                return
            await self.admin_cmd(event)
            return
        cc = None if event.is_private else (self.group_cfg(chat) if getattr(event, "is_group", False) else None)
        if not event.is_private and not cc:
            return
        if event.id in self.sent_ids or chat in self.sending or time.time() - self.last_send_end.get(chat, 0) < 3:
            return
        self.last_out[chat] = time.time()  # вы пишете сами — диалог живой
        self.nudge_due.pop(chat, None)
        minutes = int(cc["pause_minutes"]) if cc else int(self.cfg["pause_minutes"])
        self.paused_until[chat] = time.time() + minutes * 60
        task = self.pending.get(chat)
        if task and not task.done() and chat not in self.sending:
            task.cancel()
        self.add_history(chat, "assistant", event.raw_text or "[медиа]")
        self.log(f"Вы ответили вручную (id {chat}) — пауза {minutes} мин в этом чате")

# ======================= бот-панель и несколько аккаунтов =======================
OLD_DIR = Path(os.getenv("APPDATA") or (Path.home() / ".config")) / "FlexScamProgramm"
STATE_ICON = {"running": "🟢", "connecting": "🟡", "error": "🔴", "stopped": "⚪"}
STATE_TEXT = {"running": "работает", "connecting": "подключается", "error": "ошибка (см. консоль)", "stopped": "остановлен"}

PANEL_HELP = """ПАНЕЛЬ (этот бот)
/start — меню выбранного аккаунта с кнопками
/accounts — все аккаунты: выбрать, запустить, остановить, удалить
/addacc — добавить ещё один аккаунт (владелец)
/trust ID [all | номера аккаунтов из /accounts] — доверенное лицо (владелец); /untrust ID, /trusted
/cancel — отменить текущий ввод

Все остальные команды относятся к ВЫБРАННОМУ аккаунту (его название видно в /start).

"""


def load_cfg(folder):
    cfg = json.loads(json.dumps(DEFAULTS))
    try:
        cfg.update(json.loads((folder / "config.json").read_text(encoding="utf-8")))
    except Exception:
        pass
    for k, env in ENV_KEYS.items():  # переменные окружения важнее файла
        if os.getenv(env):
            cfg[k] = os.getenv(env)
    if folder == DATA and os.getenv("PHONE"):
        cfg["phone"] = os.getenv("PHONE")
    if cfg.get("offer_about") and not cfg.get("offer_what"):  # старое единое описание -> «Что вы предлагаете»
        cfg["offer_what"] = cfg["offer_about"]
    return cfg


def save_cfg(cfg, folder):
    folder.mkdir(parents=True, exist_ok=True)
    out = {k: v for k, v in cfg.items() if not (k in ENV_KEYS and os.getenv(ENV_KEYS[k]))}
    if folder == DATA and os.getenv("PHONE"):
        out.pop("phone", None)
    tmp = folder / "config.json.tmp"
    tmp.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, folder / "config.json")


def migrate_old_data():
    """Если раньше пользовались программой с окном, берём её память: настройки, вход, переписки, медиа, все аккаунты."""
    if (DATA / "config.json").exists() or not (OLD_DIR / "config.json").exists() or not sys.stdin.isatty():
        return
    ans = input(f"Найдены данные прежней программы ({OLD_DIR}).\nПеренести настройки, вход, переписки и аккаунты? "
                "Закройте прежнюю программу, если она запущена. [Д/н] ").strip().lower()
    if ans in ("н", "n", "нет", "no"):
        return
    for name in ("config.json", "session.session", "history.db", "broadcast.json", "accounts.json"):
        if (OLD_DIR / name).exists():
            shutil.copy2(OLD_DIR / name, DATA / name)
    for name in ("memory", "media", "accounts"):
        if (OLD_DIR / name).is_dir():
            shutil.copytree(OLD_DIR / name, DATA / name, dirs_exist_ok=True)
    print("Перенесено.")


def console_ask(kind, prompt):
    return input(prompt + " ").strip()


def wizard(cfg, app):
    """Спрашивает недостающее. На хосте без клавиатуры (Docker, PaaS) не спрашивает: требует переменные окружения."""
    tty = sys.stdin.isatty()
    need = [("api_id", "API_ID", "api_id (my.telegram.org -> API development tools)"), ("api_hash", "API_HASH", "api_hash"),
            ("deepseek_key", "DEEPSEEK_KEY", "Ключ DeepSeek API (sk-...)")]
    missing = [env for k, env, _ in need if not str(cfg.get(k, "")).strip()]
    has_session = bool(os.getenv("TG_SESSION")) or (DATA / "session.txt").exists() or (DATA / "session.session").exists()
    if not tty:
        if not has_session:
            missing.append("TG_SESSION (сгенерируйте командой python make_session.py)")
        if missing:
            print("Не заданы переменные окружения: " + ", ".join(missing) + ". См. .env.example и README.md", flush=True)
            sys.exit(1)
    else:
        changed = False
        for k, env, label in need + [("phone", "PHONE", "Номер телефона основного аккаунта, в формате +7...")]:
            while not str(cfg.get(k, "")).strip() and not (k == "phone" and has_session):
                cfg[k] = input(f"{label}: ").strip()
                changed = True
        if changed:
            save_cfg(cfg, DATA)
        if not app.acc.get("bot_token") and not os.getenv("BOT_TOKEN") and not app.acc.get("token_asked"):
            t = (cfg.get("bot_token") or "").strip() or input(
                "Токен бота-панели от @BotFather (Enter - пропустить, потом можно вписать в .env как BOT_TOKEN): ").strip()
            app.acc["bot_token"], app.acc["token_asked"] = t, True
            app.save()


class ControlBot:
    """Один бот Bot API на все аккаунты: меню, выбор аккаунта, добавление аккаунтов, доверенные лица."""

    def __init__(self, app, token):
        self.app, self.token = app, token
        self.http = httpx.AsyncClient(timeout=60)
        self.offset = None
        self.sel, self.flow, self.warned = {}, {}, {}
        self.locks = defaultdict(asyncio.Lock)

    async def call(self, method, **kw):
        r = await self.http.post(f"https://api.telegram.org/bot{self.token}/{method}", json=kw)
        data = r.json()
        if not data.get("ok"):
            raise RuntimeError(f"{method}: {data.get('description')}")
        return data["result"]

    async def edit(self, chat_id, mid, **kw):
        try:
            await self.call("editMessageText", chat_id=chat_id, message_id=mid, **kw)
        except RuntimeError as ex:
            if "not modified" not in str(ex):
                raise

    async def send(self, chat_id, text, kb=None):
        while len(text) > 3800:
            part, text = text[:3800], text[3800:]
            await self.call("sendMessage", chat_id=chat_id, text=part)
        kw = {"reply_markup": kb} if kb else {}
        return await self.call("sendMessage", chat_id=chat_id, text=text or "(пусто)", **kw)

    async def run(self):
        try:
            me = await self.call("getMe")
        except Exception as ex:
            print(f"Бот-панель: токен не принят ({ex}). Проверьте bot_token в accounts.json")
            return
        print(f"Бот-панель запущена: @{me.get('username', '')}. Откройте её в Telegram и нажмите «Старт»", flush=True)
        try:
            await self.call("setMyCommands", commands=[
                {"command": "start", "description": "Меню и панель"},
                {"command": "accounts", "description": "Аккаунты"},
                {"command": "status", "description": "Состояние"},
                {"command": "s", "description": "Все настройки"},
                {"command": "help", "description": "Все команды"}])
        except Exception:
            pass
        failed = False
        while True:
            try:
                r = await self.http.post(f"https://api.telegram.org/bot{self.token}/getUpdates", timeout=45, json={
                    "offset": self.offset, "timeout": 25, "allowed_updates": ["message", "callback_query"]})
                data = r.json()
                if not data.get("ok"):
                    raise RuntimeError(data.get("description"))
                failed = False
                for u in data["result"]:
                    self.offset = u["update_id"] + 1
                    asyncio.create_task(self.safe_update(u))
            except asyncio.CancelledError:
                raise
            except Exception as ex:
                if not failed:
                    print(f"Бот-панель: нет связи с Telegram Bot API ({type(ex).__name__}), повторяю…", flush=True)
                failed = True
                await asyncio.sleep(5)

    # ---------- доступ ----------
    def access(self, uid):
        """Список id аккаунтов, которыми может управлять этот человек."""
        a = self.app
        ids = []
        if a.acc.get("owner_id") == uid:
            ids = [x["id"] for x in a.acc["list"]]
        else:
            t = a.acc.get("trusted", {}).get(str(uid))
            if t:
                ids = [x["id"] for x in a.acc["list"]] if "all" in t else [i for i in t if a.name(i)]
            for i, e in a.eng.items():  # аккаунт управляет самим собой
                if getattr(e, "me_id", None) == uid and i not in ids:
                    ids.append(i)
        return ids

    def is_owner(self, uid):
        return self.app.acc.get("owner_id") == uid

    def pick(self, uid, ids):
        if self.sel.get(uid) not in ids:
            self.sel[uid] = ids[0]
        return self.sel[uid]

    async def safe_update(self, u):
        src = u.get("message") or u.get("callback_query") or {}
        uid = (src.get("from") or {}).get("id") or 0
        async with self.locks[uid]:
            try:
                await self.on_update(u)
            except asyncio.CancelledError:
                raise
            except Exception as ex:
                print(f"Бот-панель: ошибка ({type(ex).__name__}: {ex})", flush=True)
                try:
                    chat = (src.get("chat") or src.get("message", {}).get("chat") or {}).get("id")
                    if chat:
                        await self.send(chat, f"❌ Ошибка: {type(ex).__name__}: {ex}")
                except Exception:
                    pass

    # ---------- меню ----------
    def engine(self, aid):
        e = self.app.eng.get(aid)
        return e if e and self.app.state.get(aid) == "running" and getattr(e, "db", None) else None

    def menu_text(self, aid):
        e = self.engine(aid)
        head = f"👤 {self.app.name(aid)} — {STATE_TEXT.get(self.app.state.get(aid, 'stopped'))}"
        if not e:
            return head + "\nАккаунт не запущен: /accounts, затем ▶️"
        c = e.cfg
        chats = c.get("chats") or {}
        return (f"{head}\n{'🟢 Бот отвечает' if e.enabled else '🔴 Бот выключен'}\n"
                f"Ответов: {e.stats['replies']} · групп включено: {sum(1 for x in chats.values() if x.get('enabled'))}/{len(chats)}\n"
                f"Скорость печати: {c.get('typing_speed')} симв/с")

    def menu_kb(self, aid):
        e = self.engine(aid)
        rows = [[{"text": "🔀 Аккаунты", "callback_data": "accs"}]]
        if e:
            rows.append([{"text": "⏸ Выключить" if e.enabled else "▶️ Включить", "callback_data": "toggle"},
                         {"text": "📊 Статус", "callback_data": "status"}])
            rows.append([{"text": "🧠 Сжать память", "callback_data": "memory"},
                         {"text": "👥 Люди", "callback_data": "people"}])
            rows.append([{"text": "⚙️ Настройки", "callback_data": "settings"},
                         {"text": "📋 Команды", "callback_data": "help"}])
        return {"inline_keyboard": rows}

    def accs_view(self, uid, ids):
        a = self.app
        sel = self.pick(uid, ids)
        lines = ["Аккаунты (✔ выбран):"]
        rows = []
        for n, i in enumerate(ids, 1):
            st = a.state.get(i, "stopped")
            lines.append(f"{n}. {'✔ ' if i == sel else ''}{STATE_ICON.get(st, '⚪')} {a.name(i)} — {STATE_TEXT.get(st, st)}")
            btn = [{"text": f"{'✔ ' if i == sel else ''}{a.name(i)}", "callback_data": f"sel:{i}"}]
            if st in ("running", "connecting"):
                btn.append({"text": "⏹", "callback_data": f"stop:{i}"})
            else:
                btn.append({"text": "▶️", "callback_data": f"start:{i}"})
            if self.is_owner(uid) and i != "main":
                btn.append({"text": "🗑", "callback_data": f"del:{i}"})
            rows.append(btn)
        last = [{"text": "⬅️ Меню", "callback_data": "menu"}]
        if self.is_owner(uid):
            last.insert(0, {"text": "➕ Добавить аккаунт", "callback_data": "add"})
        rows.append(last)
        return "\n".join(lines), {"inline_keyboard": rows}

    # ---------- выполнение команд выбранного аккаунта ----------
    async def run_cmd(self, chat_id, aid, text, reply_text=""):
        e = self.engine(aid)
        if not e:
            return await self.send(chat_id, f"Аккаунт «{self.app.name(aid)}» не запущен: /accounts")

        async def say(t):
            await self.send(chat_id, t)
        ev = types.SimpleNamespace(chat_id=0, id=0, raw_text=text)
        msg = types.SimpleNamespace(is_reply=bool(reply_text), media=None, web_preview=None, document=None, raw_text=text)

        async def get_reply():
            return types.SimpleNamespace(raw_text=reply_text)
        msg.get_reply_message = get_reply
        ev.message = msg
        tok = ADMIN_SAY.set(say)
        try:
            await e.admin_cmd(ev)
        finally:
            ADMIN_SAY.reset(tok)

    async def file_text(self, obj):
        info = await self.call("getFile", file_id=obj["file_id"])
        r = await self.http.get(f"https://api.telegram.org/file/bot{self.token}/{info['file_path']}", timeout=120)
        r.raise_for_status()
        return r.content

    async def on_update(self, u):
        a = self.app
        if "callback_query" in u:
            return await self.on_callback(u["callback_query"])
        m = u.get("message")
        if not m:
            return
        chat_id = m["chat"]["id"]
        if m["chat"].get("type") != "private":
            return  # в группах и каналах бот молчит
        uid = m.get("from", {}).get("id")
        ids = self.access(uid)
        if not ids:
            now = time.time()
            if now - self.warned.get(chat_id, 0) >= 3600:
                self.warned[chat_id] = now
                await self.send(chat_id, "Это личная панель управления. Доступ только у владельца и доверенных лиц.")
            return
        text = (m.get("text") or m.get("caption") or "").strip()
        cmd = text.split()[0].lower().split("@")[0] if text.startswith("/") else ""
        arg = text.partition(" ")[2].strip() if cmd else ""
        if cmd == "/cancel":
            if uid in self.flow:
                await self.flow_cancel(uid)
                return await self.send(chat_id, "Отменено.")
        if uid in self.flow and not cmd:
            return await self.flow_step(uid, chat_id, m, text)
        aid = self.pick(uid, ids)
        if cmd in ("/start", "/menu", "/panel") or (not text and not any(k in m for k in ("document",))):
            return await self.send(chat_id, self.menu_text(aid), self.menu_kb(aid))
        if cmd in ("/accounts", "/acc"):
            t, kb = self.accs_view(uid, ids)
            return await self.send(chat_id, t, kb)
        if cmd in ("/addacc", "/trust", "/untrust", "/trusted") and not self.is_owner(uid):
            return await self.send(chat_id, "Эта команда только для владельца.")
        if cmd == "/addacc":
            return await self.flow_begin(uid, chat_id)
        if cmd == "/trust":
            return await self.cmd_trust(chat_id, arg)
        if cmd == "/untrust":
            return await self.cmd_untrust(chat_id, arg)
        if cmd == "/trusted":
            return await self.cmd_trusted(chat_id)
        if cmd == "/help":
            return await self.send(chat_id, PANEL_HELP + ADMIN_HELP)
        e = self.engine(aid)
        if not cmd:  # обычный текст: вводится промт частями или собираются сообщения для рассылки
            if not e:
                return await self.send(chat_id, self.menu_text(aid), self.menu_kb(aid))
            body = text
            if "document" in m:
                try:
                    body = (await self.file_text(m["document"])).decode("utf-8-sig", errors="replace").strip()
                except Exception as ex:
                    return await self.send(chat_id, f"❌ Не прочитал файл: {ex}")
            if e.text_collect:
                fake = types.SimpleNamespace(message=types.SimpleNamespace(raw_text=body, document=None, web_preview=None))
                tok = ADMIN_SAY.set(lambda t: self.send(chat_id, t))
                try:
                    return await e.tc_add(0, fake)
                finally:
                    ADMIN_SAY.reset(tok)
            if e.bc_collect and body:
                saved = await e.client.send_message("me", body)
                e.admin_sent.add(saved.id)
                e.bc["pool"].append(saved.id)
                e.bc_save()
                return await self.send(chat_id, f"+1 (в пуле: {len(e.bc['pool'])}; присылать можно только текст)")
            return await self.send(chat_id, self.menu_text(aid), self.menu_kb(aid))
        if any(k in m for k in ("photo", "video", "voice", "video_note", "document", "sticker", "animation")):
            if cmd == "/media":
                return await self.media_from_bot(chat_id, aid, m, arg)
            if cmd in ("/prompt", "/chatprompt") and "document" in m:  # промт файлом .txt
                try:
                    body = (await self.file_text(m["document"])).decode("utf-8-sig", errors="replace").strip()
                except Exception as ex:
                    return await self.send(chat_id, f"❌ Не прочитал файл: {ex}")
                head, _, rest = arg.partition(" ")
                if cmd == "/chatprompt":
                    return await self.run_cmd(chat_id, aid, f"/chatprompt {head} {rest.strip()} {body}".replace("  ", " "))
                add = "add " if arg.lower().startswith("add") else ""
                return await self.run_cmd(chat_id, aid, f"/prompt {add}{body}")
        rt = (m.get("reply_to_message") or {}).get("text", "")
        await self.run_cmd(chat_id, aid, text, rt)

    async def on_callback(self, q):
        uid, d = q["from"]["id"], q.get("data") or ""
        ids = self.access(uid)
        if not ids:
            return await self.call("answerCallbackQuery", callback_query_id=q["id"], text="Нет доступа")
        chat_id, mid = q["message"]["chat"]["id"], q["message"]["message_id"]
        await self.call("answerCallbackQuery", callback_query_id=q["id"])
        a, aid = self.app, self.pick(uid, ids)

        async def show_menu():
            await self.edit(chat_id, mid, text=self.menu_text(aid),
                            reply_markup=self.menu_kb(aid))

        async def show_accs():
            t, kb = self.accs_view(uid, self.access(uid))
            await self.edit(chat_id, mid, text=t, reply_markup=kb)
        e = self.engine(aid)
        if d == "toggle" and e:
            e.enabled = not e.enabled
            await show_menu()
        elif d in ("status", "memory", "people", "settings", "help"):
            await self.run_cmd(chat_id, aid, {"status": "/status", "memory": "/memory", "people": "/people",
                                              "settings": "/s", "help": "/help"}[d])
        elif d == "menu":
            await show_menu()
        elif d == "accs":
            await show_accs()
        elif d == "add" and self.is_owner(uid):
            await self.flow_begin(uid, chat_id)
        elif ":" in d:
            act, _, target = d.partition(":")
            if target not in ids and act != "delyes":
                return
            if act == "sel":
                self.sel[uid] = target
                aid = target
                await show_menu()
            elif act == "start":
                await a.start_account(target)
                await show_accs()
            elif act == "stop":
                await a.stop_account(target)
                await show_accs()
            elif act == "del" and self.is_owner(uid) and target != "main":
                await self.edit(chat_id, mid,
                                text=f"Удалить аккаунт «{a.name(target)}» из программы? Его файлы сохранятся в папке accounts/_deleted_*.",
                                reply_markup={"inline_keyboard": [[{"text": "Да, удалить", "callback_data": f"delyes:{target}"},
                                                                    {"text": "Отмена", "callback_data": "accs"}]]})
            elif act == "delyes" and self.is_owner(uid) and target != "main":
                await a.delete_account(target)
                await show_accs()

    # ---------- доверенные лица ----------
    async def cmd_trust(self, chat_id, arg):
        a = self.app
        parts = arg.replace(",", " ").split()
        if not parts or not parts[0].lstrip("-").isdigit():
            return await self.send(chat_id, "Формат: /trust ID_человека — доступ ко всем аккаунтам\n"
                                            "/trust ID 2 3 — только к аккаунтам с этими номерами из /accounts\n"
                                            "ID человека можно узнать у бота @userinfobot.")
        uid = parts[0]
        ids = [x["id"] for x in a.acc["list"]]
        if len(parts) == 1 or parts[1].lower() in ("all", "все"):
            val = ["all"]
        else:
            val = [ids[int(n) - 1] for n in parts[1:] if n.isdigit() and 1 <= int(n) <= len(ids)]
            if not val:
                return await self.send(chat_id, "Не нашёл такие номера аккаунтов. Список: /accounts")
        a.acc.setdefault("trusted", {})[uid] = val
        a.save()
        await self.send(chat_id, f"✅ Доверенное лицо {uid}: " + ("все аккаунты" if val == ["all"] else ", ".join(a.name(i) for i in val))
                        + "\nПусть напишет этому боту /start. Добавлять аккаунты и менять доверенных он не сможет.")

    async def cmd_untrust(self, chat_id, arg):
        t = self.app.acc.setdefault("trusted", {})
        if arg.strip() in t:
            del t[arg.strip()]
            self.app.save()
            return await self.send(chat_id, "✅ Доступ убран.")
        await self.send(chat_id, "Такого человека нет в списке: /trusted")

    async def cmd_trusted(self, chat_id):
        a = self.app
        t = a.acc.get("trusted", {})
        if not t:
            return await self.send(chat_id, "Доверенных лиц нет. Добавить: /trust ID")
        await self.send(chat_id, "Доверенные лица:\n" + "\n".join(
            f"{u}: " + ("все аккаунты" if v == ["all"] else ", ".join(a.name(i) or i for i in v)) for u, v in t.items()))

    # ---------- добавление аккаунта (вход прямо в боте) ----------
    async def flow_begin(self, uid, chat_id):
        await self.flow_cancel(uid)
        self.flow[uid] = {"step": "name"}
        await self.send(chat_id, "➕ Новый аккаунт. Как его назвать? (любое имя, для вас). Отмена: /cancel")

    async def flow_cancel(self, uid):
        f = self.flow.pop(uid, None)
        if f and f.get("client"):
            try:
                await f["client"].disconnect()
            except Exception:
                pass

    async def flow_step(self, uid, chat_id, m, text):
        from telethon.errors import SessionPasswordNeededError
        f = self.flow[uid]
        a = self.app
        step = f["step"]
        if step == "name":
            f["name"] = text[:40] or "Аккаунт"
            f["step"] = "phone"
            return await self.send(chat_id, "Номер телефона этого аккаунта в формате +79991234567:")
        try:
            if step == "phone":
                main = a.cfg("main")
                f["id"] = f"a{int(time.time())}"
                d = a.adir(f["id"])
                d.mkdir(parents=True, exist_ok=True)
                f["phone"] = text.replace(" ", "")
                from telethon.sessions import StringSession
                f["client"] = TelegramClient(StringSession(), int(main["api_id"]), main["api_hash"])
                f["dir"] = d
                await f["client"].connect()
                sent = await f["client"].send_code_request(f["phone"])
                f["hash"], f["step"] = sent.phone_code_hash, "code"
                return await self.send(chat_id, "Код отправлен в Telegram этого аккаунта. Пришлите его ЦИФРАМИ ЧЕРЕЗ ДЕФИС, "
                                                "например 1-2-3-4-5: иначе Telegram аннулирует код, увидев его в чате. "
                                                "Сообщение с кодом я удалю.")
            if step in ("code", "password"):
                try:
                    await self.call("deleteMessage", chat_id=chat_id, message_id=m["message_id"])
                except Exception:
                    pass
                cl = f["client"]
                if step == "code":
                    code = re.sub(r"\D", "", text)
                    try:
                        await cl.sign_in(f["phone"], code, phone_code_hash=f["hash"])
                    except SessionPasswordNeededError:
                        f["step"] = "password"
                        return await self.send(chat_id, "Включена двухэтапная защита. Пришлите пароль (сообщение будет удалено):")
                else:
                    await cl.sign_in(password=text)
                from telethon.sessions import StringSession
                (f["dir"] / "session.txt").write_text(StringSession.save(cl.session), encoding="utf-8")
                await cl.disconnect()
                f["client"] = None
                await self.flow_finish(uid, chat_id, f)
        except Exception as ex:
            await self.flow_cancel(uid)
            await self.send(chat_id, f"❌ Не получилось ({type(ex).__name__}: {ex}). Попробуйте снова: /addacc")

    async def flow_finish(self, uid, chat_id, f):
        a = self.app
        self.flow.pop(uid, None)
        await a.create_account(f["id"], f["name"], f["phone"])
        await self.send(chat_id, f"✅ Аккаунт «{f['name']}» добавлен и запускается. Настройки скопированы с основного. "
                                 "Выберите его: /accounts, затем заполните промт (/prompt) и остальное.")

    async def media_from_bot(self, chat_id, aid, m, desc):
        e = self.engine(aid)
        if not e:
            return await self.send(chat_id, "Аккаунт не запущен.")
        if not desc:
            return await self.send(chat_id, "Добавьте к файлу подпись: «/media когда это уместно отправить»")
        kind, obj = None, None
        for k, bk in (("photo", "photo"), ("voice", "voice"), ("video_note", "video_note"), ("sticker", "sticker"),
                      ("video", "video"), ("animation", "video"), ("document", "document")):
            if k in m:
                kind, obj = bk, m[k]
                break
        if isinstance(obj, list):
            obj = obj[-1]
        info = await self.call("getFile", file_id=obj["file_id"])
        r = await self.http.get(f"https://api.telegram.org/file/bot{self.token}/{info['file_path']}", timeout=120)
        r.raise_for_status()
        keys = {x["key"] for x in e.cfg.get("media", [])}
        n = 1
        while f"{kind}_{n}" in keys:
            n += 1
        key = f"{kind}_{n}"
        ext = os.path.splitext(info["file_path"])[1] or ".bin"
        (e.dir / "media").mkdir(exist_ok=True)
        (e.dir / "media" / (key + ext)).write_bytes(r.content)
        e.cfg.setdefault("media", []).append({"key": key, "file": f"media/{key}{ext}", "type": kind,
                                              "description": desc, "caption": ""})
        e.cfg_changed()
        await self.send(chat_id, f"✅ Медиа добавлено: {key}")


class App:
    """Список аккаунтов (accounts.json), их запуск и остановка. Все аккаунты работают в одном процессе."""

    def __init__(self):
        self.file = DATA / "accounts.json"
        self.acc = {"list": [{"id": "main", "name": "Основной"}], "owner_id": 0, "trusted": {}, "bot_token": ""}
        try:
            self.acc.update(json.loads(self.file.read_text(encoding="utf-8")))
        except Exception:
            pass
        if not any(x["id"] == "main" for x in self.acc["list"]):
            self.acc["list"].insert(0, {"id": "main", "name": "Основной"})
        self.cfgs, self.eng, self.tasks, self.state = {}, {}, {}, {}
        self.ctl = None

    def save(self):
        tmp = self.file.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.acc, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, self.file)

    def adir(self, aid):
        return DATA if aid == "main" else DATA / "accounts" / aid

    def name(self, aid):
        return next((x["name"] for x in self.acc["list"] if x["id"] == aid), "")

    def cfg(self, aid):
        if aid not in self.cfgs:
            self.cfgs[aid] = load_cfg(self.adir(aid))
        return self.cfgs[aid]

    def log_for(self, aid):
        label = self.name(aid)
        multi = len(self.acc["list"]) > 1
        return lambda m: print(f"{datetime.now():%d.%m %H:%M:%S}  " + (f"[{label}] " if multi else "") + str(m), flush=True)

    async def start_account(self, aid):
        t = self.tasks.get(aid)
        if t and not t.done():
            return
        cfg = self.cfg(aid)
        entry = next(x for x in self.acc["list"] if x["id"] == aid)
        entry["auto"] = True
        self.save()
        eng = Engine(cfg, self.adir(aid), self.log_for(aid), console_ask if (aid == "main" and sys.stdin.isatty()) else (lambda k, p: ""),
                     lambda st, aid=aid: self.state.__setitem__(aid, st))
        eng.save_cb = lambda: save_cfg(cfg, self.adir(aid))
        eng.loop = asyncio.get_running_loop()
        eng.app = self
        self.eng[aid] = eng
        self.state[aid] = "connecting"
        self.tasks[aid] = asyncio.create_task(self._guard(aid, eng))

    async def _guard(self, aid, eng):
        try:
            await eng._run()
            self.state[aid] = "stopped" if self.state.get(aid) != "error" else "error"
        except asyncio.CancelledError:
            self.state[aid] = "stopped"
            raise
        except Exception as e:
            eng.log(f"Ошибка: {friendly(e)}")
            self.state[aid] = "error"

    async def stop_account(self, aid, remember=True):
        entry = next((x for x in self.acc["list"] if x["id"] == aid), None)
        if entry and remember:
            entry["auto"] = False
            self.save()
        e, t = self.eng.get(aid), self.tasks.get(aid)
        if e and e.client:
            try:
                await e.client.disconnect()
            except Exception:
                pass
        if t:
            try:
                await asyncio.wait_for(asyncio.shield(t), 15)
            except Exception:
                t.cancel()
        self.state[aid] = "stopped"

    async def create_account(self, aid, name, phone):
        main = self.cfg("main")
        cfg = json.loads(json.dumps(main))
        cfg.update(phone=phone, admin_chat="", chats={}, bot_token="")
        d = self.adir(aid)
        d.mkdir(parents=True, exist_ok=True)
        if (DATA / "media").is_dir():
            shutil.copytree(DATA / "media", d / "media", dirs_exist_ok=True)
        save_cfg(cfg, d)
        self.cfgs[aid] = cfg
        self.acc["list"].append({"id": aid, "name": name, "auto": True})
        self.save()
        await self.start_account(aid)

    async def delete_account(self, aid):
        await self.stop_account(aid)
        self.acc["list"] = [x for x in self.acc["list"] if x["id"] != aid]
        for t in self.acc.get("trusted", {}).values():
            if aid in t:
                t.remove(aid)
        self.save()
        d = self.adir(aid)
        if d.exists():
            shutil.move(str(d), str(DATA / "accounts" / f"_deleted_{aid}"))
        self.eng.pop(aid, None)
        self.tasks.pop(aid, None)
        self.state.pop(aid, None)

    async def health_server(self, port):
        async def handle(reader, writer):
            try:
                await reader.read(1024)
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                await writer.drain()
            finally:
                writer.close()
        await asyncio.start_server(handle, "0.0.0.0", port)

    async def run(self):
        import signal
        stop = asyncio.Event()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                asyncio.get_running_loop().add_signal_handler(sig, stop.set)
            except (NotImplementedError, RuntimeError):
                pass
        if os.getenv("OWNER_ID", "").strip().lstrip("-").isdigit():
            self.acc["owner_id"] = int(os.getenv("OWNER_ID"))
        if os.getenv("PORT", "").isdigit():  # некоторым хостам нужен открытый порт (проверка живости)
            await self.health_server(int(os.getenv("PORT")))
        for x in list(self.acc["list"]):
            if x["id"] == "main" or x.get("auto", True):
                await self.start_account(x["id"])
                await asyncio.sleep(2.5)
            else:
                self.state[x["id"]] = "stopped"
        if len(self.acc["list"]) > 1:
            asyncio.create_task(self.hourly_sync())
        token = (os.getenv("BOT_TOKEN") or self.acc.get("bot_token") or "").strip()
        if token:
            self.ctl = ControlBot(self, token)
            asyncio.create_task(self.ctl.run())
            asyncio.create_task(self.owner_watch())
        await stop.wait()
        print("Останавливаюсь…", flush=True)
        for aid in list(self.eng):
            await self.stop_account(aid, remember=False)

    async def sync_one_folder(self, main, sub, sub_aid, f):
        """Общая папка f главного аккаунта -> sub: вступает в недостающие группы/каналы по ссылке-приглашению на
        папку (как «Поделиться папкой» в самом Telegram) и выходит из тех, что main убрал из этой папки.
        Если на sub уже есть папка с таким же названием (в том числе сделанная вручную) - ссылка всё равно
        накладывается на неё как обычно, никак её не оберегая. Личные переписки так не передаются - Telegram
        сам не включает их в приглашение на папку."""
        from telethon import utils
        from telethon.tl import functions
        export_fn = getattr(functions.chatlists, "ExportChatlistInviteRequest", None)
        check_fn = getattr(functions.chatlists, "CheckChatlistInviteRequest", None)
        join_fn = getattr(functions.chatlists, "JoinChatlistInviteRequest", None)
        if not (export_fn and check_fn and join_fn):
            raise RuntimeError("в этой версии Telethon нет функций chatlists (приглашение в папку) - обновите библиотеку")
        title = _ftitle(f)
        by_category = any(getattr(f, k, False) for k in
                           ("groups", "broadcasts", "bots", "contacts", "non_contacts"))
        if by_category or not (list(f.include_peers or []) + list(f.pinned_peers or [])):
            raise RuntimeError("папка собрана по категориям (группы/каналы/контакты и т.п.), а не списком чатов - "
                                "Telegram не даёт поделиться такой папкой; добавьте в неё чаты явно, по одному")
        if getattr(f, "exclude_peers", None):
            raise RuntimeError(f"в папке есть исключённые чаты ({len(f.exclude_peers)}) - Telegram не даёт "
                                "поделиться папкой с исключениями; уберите их в настройках папки (раздел "
                                "«Исключённые чаты»), оставив только «Выбранные чаты»")

        already_synced = title in (sub.cfg.get("_folder_sync") or {})

        invites = main.cfg.setdefault("_folder_invites", {})
        # кэш ссылки храним по названию папки, а не по f.id: после первого экспорта Telegram иногда отдаёт
        # папку в другом представлении (DialogFilterChatlist) и может вернуть её с другим id при следующей
        # проверке через час - из-за этого код не находил сохранённую ссылку и создавал вторую, дублируя папку
        slug = invites.get(title)
        skipped_note = ""

        async def export_slug():
            from telethon.tl import types as tl_types
            input_filter = getattr(tl_types, "InputChatlistDialogFilter", None)
            if input_filter is None:
                raise RuntimeError("в этой версии Telethon нет InputChatlistDialogFilter - обновите библиотеку")
            flt = input_filter(filter_id=f.id)
            all_peers = list(f.include_peers or []) + list(f.pinned_peers or [])
            # проверяем заранее, к каким чатам из папки главный аккаунт реально имеет доступ - если какой-то
            # чат недоступен (кикнули/забанили/вышел), Telegram целиком откажет в ссылке на всю папку, поэтому
            # такие чаты просто не включаем в приглашение, а остальные всё равно расшариваем
            ok_peers, bad = [], []
            for p in all_peers:
                try:
                    # get_input_entity может ответить из локального кэша, не проверяя доступ на сервере -
                    # поэтому реально "простукиваем" чат запросом истории: он точно упадёт, если доступа уже нет
                    await main.client.get_messages(p, limit=1)
                    ok_peers.append(p)
                except Exception as e:
                    nm = None
                    try:
                        nm = utils.get_display_name(await main.client.get_entity(p))
                    except Exception:
                        pass
                    bad.append(nm or f"id {utils.get_peer_id(p)}")
            if not ok_peers:
                raise RuntimeError("ни один чат из этой папки не доступен главному аккаунту (похоже, его убрали "
                                    "из всех этих чатов) - поделиться нечем")
            try:
                res = await main.client(export_fn(chatlist=flt, title=title[:32] or "Папка", peers=ok_peers))
            except Exception as e:
                if type(e).__name__ == "FilterNotSupportedError":
                    raise RuntimeError("Telegram не даёт поделиться этой папкой (возможно, в ней есть архивные/"
                                        "прочитанные/приглушённые исключения или чат-бот) - уберите такие условия "
                                        "в настройках папки") from e
                raise
            url = res.invite.url
            new_slug = url.rsplit("/", 1)[-1].lstrip("+")
            invites[title] = new_slug
            save_cfg(main.cfg, self.adir("main"))
            nonlocal skipped_note
            if bad:
                skipped_note = f" (пропущено {len(bad)}, нет доступа главному аккаунту: {', '.join(bad)})"
                main.log(f"Папка «{title}»: при создании ссылки пропущено {len(bad)} недоступных "
                         f"главному аккаунту чатов: {', '.join(bad)}")
            return new_slug

        if not slug:
            slug = await export_slug()
        try:
            check = await sub.client(check_fn(slug=slug))
        except Exception:
            slug = await export_slug()  # ссылка протухла/отозвана - перевыпускаем и пробуем ещё раз
            check = await sub.client(check_fn(slug=slug))
        # Telegram возвращает два разных типа ответа: если аккаунт ещё ни разу не вступал по этой ссылке -
        # ChatlistInvite с полем "peers" (весь список целиком); если уже вступал хотя бы в один чат из неё -
        # ChatlistInviteAlready, где вместо "peers" два отдельных списка: "missing_peers" (ещё не вступил) и
        # "already_peers" (уже состоит).
        if type(check).__name__ == "ChatlistInviteAlready":
            missing_peers = list(getattr(check, "missing_peers", None) or [])
            already_peers = list(getattr(check, "already_peers", None) or [])
            shared_peers = missing_peers + already_peers
            to_join = missing_peers
        else:
            shared_peers = list(getattr(check, "peers", None) or getattr(check, "chats", None) or [])
            sub_dialog_ids = set()
            for d in await sub.client.get_dialogs():
                try:
                    sub_dialog_ids.add(utils.get_peer_id(d.entity))
                except Exception:
                    pass
            to_join = [p for p in shared_peers if utils.get_peer_id(p) not in sub_dialog_ids]
        shared_ids = set()
        for p in shared_peers:
            try:
                shared_ids.add(utils.get_peer_id(p))
            except Exception:
                pass
        joined_now = 0
        # Join нужно вызвать не только когда есть, что добавить, но и один раз при первой синхронизации этой
        # папки - иначе, если у sub и так уже есть все чаты из папки (to_join пуст), сама папка на этом
        # аккаунте никогда не появится, хотя чаты уже есть (ровно то, на что жаловались)
        if to_join or not already_synced:
            await sub.client(join_fn(slug=slug, peers=to_join))
            joined_now = len(to_join)

        prev = set((sub.cfg.get("_folder_sync") or {}).get(title, []))
        to_leave = prev - shared_ids
        left_now = 0
        for cid in to_leave:
            try:
                ent = next((d.entity for d in await sub.client.get_dialogs() if utils.get_peer_id(d.entity) == cid), None)
                if ent is not None:
                    await sub.client.delete_dialog(ent)
                    left_now += 1
            except Exception as e:
                sub.log(f"Не смог выйти из чата, убранного из «{title}» на главном: {type(e).__name__}: {e}")
        sub.cfg.setdefault("_folder_sync", {})[title] = list(shared_ids)
        save_cfg(sub.cfg, self.adir(sub_aid))
        parts = [f"чатов в папке: {len(shared_ids)}"]
        if joined_now:
            parts.append(f"вступил в {joined_now}")
        if left_now:
            parts.append(f"вышел из {left_now}")
        return f"«{title}»: " + ", ".join(parts) + skipped_note

    async def hourly_sync(self):
        """Раз в час: переносит с главного аккаунта на остальные настройки звёзд/подарков и одноимённые папки
        чатов (с реальным вступлением/выходом из групп и каналов по ссылке-приглашению на папку)."""
        shared_keys = ("stars_post", "stars_enabled", "gifts_auto_sell")
        while True:
            try:
                main = self.eng.get("main")
                if main is not None and main.client is not None and getattr(main, "me_id", None):
                    main_folders = await main.bc_named_filters()
                    for aid, eng in list(self.eng.items()):
                        if aid == "main" or eng.client is None or not getattr(eng, "me_id", None):
                            continue
                        changed = [k for k in shared_keys if eng.cfg.get(k) != main.cfg.get(k)]
                        if changed:
                            for k in changed:
                                eng.cfg[k] = main.cfg.get(k)
                            save_cfg(eng.cfg, self.adir(aid))
                            eng.log("Настройки звёзд/подарков обновлены с главного аккаунта: " + ", ".join(changed))
                        if not eng.cfg.get("folder_sync_enabled", True):
                            continue
                        for f in main_folders:
                            try:
                                line = await self.sync_one_folder(main, eng, aid, f)
                                eng.log(line)
                            except Exception as e:
                                eng.log(f"Не смог скопировать папку «{_ftitle(f)}» с главного аккаунта: "
                                        f"{type(e).__name__}: {e}")
            except Exception as e:
                print(f"Синхронизация аккаунтов: {friendly(e)}", flush=True)
            await asyncio.sleep(3600)

    async def owner_watch(self):
        """Владелец панели по умолчанию - основной аккаунт: как только он вошёл, запоминаем его id."""
        while not self.acc.get("owner_id"):
            await asyncio.sleep(3)
            e = self.eng.get("main")
            if e and getattr(e, "me_id", None):
                self.acc["owner_id"] = e.me_id
                self.save()


def main():
    saved = [n for n in ("config.json", "history.db", "broadcast.json", "accounts.json") if (DATA / n).exists()]
    print(f"Папка памяти: {DATA}. Найдено: {', '.join(saved) or 'ничего (первый запуск или память не сохранилась)'}", flush=True)
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
    migrate_old_data()
    app = App()
    wizard(app.cfg("main"), app)
    print("Запуск. Остановить: Ctrl+C. Управление: команды в «Избранное» аккаунта или бот-панель (/start).", flush=True)
    try:
        asyncio.run(app.run())
    except KeyboardInterrupt:
        pass
    except Exception as e:
        print(f"Ошибка: {friendly(e)}")
        input("Нажмите Enter, чтобы закрыть...")


if __name__ == "__main__":
    main()
