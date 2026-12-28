"""Python 3.10+. Задайте MAIN_BOT_TOKEN в настройках хостинга.
Сохраните прежний путь DB_PATH и рабочую папку. Команды владельца в личке
основного бота: /start, /cancel, /log, /stopads (остановка рассылок).
"""
import asyncio
from functools import wraps
from datetime import datetime, timezone, timedelta
import json
import logging
import os
import secrets
import signal
import subprocess
import sys
import time


def ensure_dependencies():
    required = {
        "aiogram": "aiogram>=3.7,<4",
        "aiosqlite": "aiosqlite>=0.19.0",
    }
    for module_name, pip_spec in required.items():
        try:
            __import__(module_name)
        except ImportError:
            print(f"Устанавливаю библиотеку {pip_spec}...", flush=True)
            subprocess.check_call([sys.executable, "-m", "pip", "install", pip_spec])


ensure_dependencies()

import aiosqlite
from aiogram import Bot, Dispatcher, F, Router
from aiogram.exceptions import TelegramBadRequest, TelegramRetryAfter, TelegramForbiddenError
from aiogram.utils.token import TokenValidationError
from aiogram.fsm.storage.memory import SimpleEventIsolation
from aiogram.filters import Command, CommandObject, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (
    CallbackQuery,
    ChatJoinRequest,
    ChatMemberUpdated,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
    MessageEntity,
)

# ================= КОНФИГУРАЦИЯ =================
# Вставлять новый токен в этот файл не требуется.
MAIN_BOT_TOKEN = os.getenv("MAIN_BOT_TOKEN", "").strip()
OWNER_ID = 1681939493

DB_PATH = os.getenv("DB_PATH", "bot_database.db").strip() or "bot_database.db"
# ================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    stream=sys.stdout,
)
router = Router()

running_bots: dict[str, Bot] = {}
polling_tasks: dict[str, asyncio.Task] = {}
active_dp: Dispatcher | None = None
bot_usernames: dict[str, str] = {}
stop_event = asyncio.Event()
manual_task: asyncio.Task | None = None
manual_stop = asyncio.Event()
auto_lock = asyncio.Lock()
MSK = timezone(timedelta(hours=3))



class AdminStates(StatesGroup):
    waiting_channel_id = State()
    waiting_event_text = State()
    waiting_event_media = State()
    waiting_event_buttons = State()
    waiting_file = State()
    waiting_broadcast = State()
    waiting_auto_broadcast_delay = State()
    waiting_auto_broadcast_message = State()
    waiting_child_token = State()
    confirming = State()


def _status_str(status) -> str:
    return str(getattr(status, "value", status)).lower()


def _ensure_db_parent_dir():
    parent = os.path.dirname(os.path.abspath(DB_PATH))
    if parent and not os.path.exists(parent):
        os.makedirs(parent, exist_ok=True)


# ================= БАЗА ДАННЫХ =================
async def init_db():
    _ensure_db_parent_dir()
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        await db.execute("PRAGMA journal_mode=WAL;")
        await db.execute("PRAGMA synchronous=NORMAL;")
        await db.execute("""
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                bot_username TEXT,
                joined_at INTEGER DEFAULT 0
            )
        """)
        async with db.execute("PRAGMA table_info(users)") as cur:
            cols = [r[1] for r in await cur.fetchall()]
            if "joined_at" not in cols:
                await db.execute("ALTER TABLE users ADD COLUMN joined_at INTEGER DEFAULT 0")

        await db.execute("""
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS channels (
                chat_id INTEGER PRIMARY KEY,
                title TEXT,
                username TEXT,
                welcome TEXT,
                welcome_entities TEXT DEFAULT '[]',
                welcome_photo TEXT DEFAULT '',
                welcome_buttons TEXT DEFAULT '[]',
                goodbye TEXT,
                goodbye_entities TEXT DEFAULT '[]',
                goodbye_photo TEXT DEFAULT '',
                goodbye_buttons TEXT DEFAULT '[]',
                is_active INTEGER DEFAULT 1
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS files (
                code TEXT PRIMARY KEY,
                file_id TEXT,
                file_type TEXT,
                caption TEXT,
                entities_json TEXT DEFAULT '[]'
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS child_bots (
                token TEXT PRIMARY KEY,
                username TEXT
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS admins (
                user_id INTEGER PRIMARY KEY
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS auto_broadcasts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                delay_minutes INTEGER NOT NULL,
                payload_json TEXT NOT NULL,
                is_active INTEGER DEFAULT 1
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS auto_broadcast_sent (
                broadcast_id INTEGER NOT NULL,
                user_id INTEGER NOT NULL,
                PRIMARY KEY (broadcast_id, user_id)
            )
        """)

        # Прежняя таблица admins остаётся для истории, права из неё не читаются.
        await db.execute("INSERT OR IGNORE INTO admins (user_id) VALUES (?)", (OWNER_ID,))
        async with db.execute("PRAGMA table_info(auto_broadcasts)") as cur:
            fields = {r[1] for r in await cur.fetchall()}
        if "approved_by" not in fields:
            await db.execute("ALTER TABLE auto_broadcasts ADD COLUMN approved_by INTEGER")
        if "active_since" not in fields:
            await db.execute("ALTER TABLE auto_broadcasts ADD COLUMN active_since INTEGER DEFAULT 0")
        await db.execute("""UPDATE auto_broadcasts SET is_active=0
                            WHERE approved_by IS NOT ? OR COALESCE(active_since,0)<=0""", (OWNER_ID,))
        await db.execute("""CREATE TABLE IF NOT EXISTS broadcast_log (
            id INTEGER PRIMARY KEY, ts INTEGER NOT NULL, actor INTEGER, action TEXT NOT NULL
        )""")
        await db.execute("CREATE INDEX IF NOT EXISTS users_join_idx ON users(joined_at)")

        defaults = {
            "welcome": "Привет! Спасибо за заявку в канал. Скоро примем!",
            "welcome_entities": "[]",
            "welcome_photo": "",
            "welcome_buttons": "[]",
            "goodbye": "Жаль, что вы покинули наш канал. Возвращайтесь!",
            "goodbye_entities": "[]",
            "goodbye_photo": "",
            "goodbye_buttons": "[]",
        }
        for k, v in defaults.items():
            await db.execute("INSERT OR IGNORE INTO settings (key, value) VALUES (?, ?)", (k, v))
        await db.commit()


def owner_chat(message: Message) -> bool:
    return bool(isinstance(message, Message) and message.from_user
                and message.from_user.id == OWNER_ID and not message.from_user.is_bot
                and message.chat.type == "private" and message.chat.id == OWNER_ID
                and message.bot and MAIN_BOT_TOKEN and message.bot.token == MAIN_BOT_TOKEN)


def owner_only(handler):
    """Проверка на каждом шаге, в том числе при уже установленном состоянии."""
    @wraps(handler)
    async def guarded(event, *args, **kwargs):
        if isinstance(event, CallbackQuery):
            m = event.message
            if not (event.from_user.id == OWNER_ID and not event.from_user.is_bot
                    and isinstance(m, Message) and m.chat.type == "private"
                    and m.chat.id == OWNER_ID and event.bot and MAIN_BOT_TOKEN
                    and event.bot.token == MAIN_BOT_TOKEN and m.from_user
                    and m.from_user.id == event.bot.id):
                logging.warning("Отклонена кнопка панели от ID %s", event.from_user.id)
                await event.answer("Нет доступа", show_alert=True)
                return
        elif not owner_chat(event):
            return
        return await handler(event, *args, **kwargs)
    return guarded


async def audit(db, action: str, actor: int | None = OWNER_ID):
    await db.execute("INSERT INTO broadcast_log(ts, actor, action) VALUES (?,?,?)",
                     (int(time.time()), actor, action))
    logging.info("Рассылки | %s | %s", actor or "система", action)


async def log_action(action: str, actor: int | None = OWNER_ID):
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        await audit(db, action, actor)
        await db.commit()


async def get_setting(key: str) -> str:
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        async with db.execute("SELECT value FROM settings WHERE key = ?", (key,)) as cursor:
            row = await cursor.fetchone()
            return row[0] if row else ""


async def set_setting(key: str, value: str):
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        await db.execute("INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)", (key, value))
        await db.commit()


async def get_default_event_data(prefix: str) -> dict:
    return {
        "text": await get_setting(prefix),
        "entities": await get_setting(f"{prefix}_entities"),
        "photo": await get_setting(f"{prefix}_photo"),
        "buttons": await get_setting(f"{prefix}_buttons"),
    }


async def upsert_channel(chat_id: int, title: str, username: str = ""):
    w_def = await get_default_event_data("welcome")
    g_def = await get_default_event_data("goodbye")
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        async with db.execute("SELECT chat_id FROM channels WHERE chat_id = ?", (chat_id,)) as cur:
            exists = await cur.fetchone()
        if exists:
            await db.execute(
                "UPDATE channels SET title = ?, username = ? WHERE chat_id = ?",
                (title or f"Канал {chat_id}", username or "", chat_id),
            )
        else:
            await db.execute(
                """
                INSERT INTO channels (
                    chat_id, title, username,
                    welcome, welcome_entities, welcome_photo, welcome_buttons,
                    goodbye, goodbye_entities, goodbye_photo, goodbye_buttons,
                    is_active
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
                """,
                (
                    chat_id,
                    title or f"Канал {chat_id}",
                    username or "",
                    w_def["text"],
                    w_def["entities"],
                    w_def["photo"],
                    w_def["buttons"],
                    g_def["text"],
                    g_def["entities"],
                    g_def["photo"],
                    g_def["buttons"],
                ),
            )
        await db.commit()


async def get_channel(chat_id: int) -> dict | None:
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        db.row_factory = aiosqlite.Row
        async with db.execute("SELECT * FROM channels WHERE chat_id = ?", (chat_id,)) as cur:
            row = await cur.fetchone()
            return dict(row) if row else None


async def update_channel_field(chat_id: int, field: str, value):
    allowed_fields = {
        "title", "username", "is_active",
        "welcome", "welcome_entities", "welcome_photo", "welcome_buttons",
        "goodbye", "goodbye_entities", "goodbye_photo", "goodbye_buttons",
    }
    if field not in allowed_fields:
        return
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        await db.execute(f"UPDATE channels SET {field} = ? WHERE chat_id = ?", (value, chat_id))
        await db.commit()


async def get_event_config(prefix: str, chat_id: int | None = None) -> dict:
    if chat_id is not None:
        ch = await get_channel(chat_id)
        if ch:
            return {
                "text": ch.get(prefix) or "",
                "entities": ch.get(f"{prefix}_entities") or "[]",
                "photo": ch.get(f"{prefix}_photo") or "",
                "buttons": ch.get(f"{prefix}_buttons") or "[]",
                "is_active": int(ch.get("is_active", 1)),
            }
    return {
        "text": await get_setting(prefix),
        "entities": await get_setting(f"{prefix}_entities"),
        "photo": await get_setting(f"{prefix}_photo"),
        "buttons": await get_setting(f"{prefix}_buttons"),
        "is_active": 1,
    }


async def set_event_field(prefix: str, field_suffix: str, value: str, chat_id: int | None = None):
    key = prefix if not field_suffix else f"{prefix}_{field_suffix}"
    if chat_id is not None:
        await update_channel_field(chat_id, key, value)
    else:
        await set_setting(key, value)


async def add_user(user_id: int, bot_username: str, record_join_time: bool = False):
    ts = time.time()
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        await db.execute("""
            INSERT INTO users(user_id, bot_username, joined_at) VALUES(?,?,?)
            ON CONFLICT(user_id) DO UPDATE SET joined_at=excluded.joined_at
            WHERE COALESCE(users.joined_at,0)=0 AND excluded.joined_at>0
        """, (user_id, bot_username, ts if record_join_time else 0))
        await db.commit()


async def get_users_count() -> int:
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        async with db.execute("SELECT COUNT(*) FROM users") as c:
            return (await c.fetchone())[0]


async def get_bot_username(bot: Bot) -> str:
    token = bot.token
    if token in bot_usernames and bot_usernames[token]:
        return bot_usernames[token]
    try:
        me = await bot.get_me()
        uname = me.username or ""
        bot_usernames[token] = uname
        return uname
    except Exception:
        return ""


# ================= ПРЕМИУМ ЭМОДЗИ И ENTITIES =================
def serialize_entities(entities: list[MessageEntity] | None) -> str:
    if not entities:
        return "[]"
    raw = [ent.model_dump(mode="json", exclude_none=True) for ent in entities]
    return json.dumps(raw, ensure_ascii=False)


def deserialize_entities(entities_json: str) -> list[MessageEntity] | None:
    if not entities_json:
        return None
    try:
        data = json.loads(entities_json)
    except Exception:
        return None
    if not isinstance(data, list) or not data:
        return None
    result: list[MessageEntity] = []
    for item in data:
        if isinstance(item, dict):
            try:
                result.append(MessageEntity.model_validate(item))
            except Exception:
                pass
    return result or None


def extract_message_text_and_entities(message: Message) -> tuple[str, str]:
    if message.text is not None:
        return message.text, serialize_entities(message.entities)
    if message.caption is not None:
        return message.caption, serialize_entities(message.caption_entities)
    return "", "[]"


def parse_buttons_text(raw: str) -> list[list[dict[str, str]]]:
    rows: list[list[dict[str, str]]] = []
    for line in raw.splitlines():
        line = line.strip()
        if not line:
            continue
        row: list[dict[str, str]] = []
        for part in line.split("|"):
            part = part.strip()
            if not part or " - " not in part:
                continue
            text, url = part.split(" - ", 1)
            text = text.strip()
            url = url.strip()
            if text and url:
                row.append({"text": text, "url": url})
        if row:
            rows.append(row)
    return rows


def build_inline_keyboard(buttons_json: str) -> InlineKeyboardMarkup | None:
    try:
        data = json.loads(buttons_json) if buttons_json else []
    except Exception:
        data = []
    if not isinstance(data, list) or not data:
        return None
    keyboard: list[list[InlineKeyboardButton]] = []
    for row in data:
        if not isinstance(row, list):
            continue
        kb_row: list[InlineKeyboardButton] = []
        for btn in row:
            if not isinstance(btn, dict):
                continue
            text = str(btn.get("text", "")).strip()
            url = str(btn.get("url", "")).strip()
            if text and url:
                kb_row.append(InlineKeyboardButton(text=text, url=url))
        if kb_row:
            keyboard.append(kb_row)
    return InlineKeyboardMarkup(inline_keyboard=keyboard) if keyboard else None


async def send_configured_message(bot: Bot, user_id: int, prefix: str, chat_id: int | None = None):
    cfg = await get_event_config(prefix, chat_id)
    if not cfg.get("is_active", 1):
        return

    text_val = cfg["text"]
    entities = deserialize_entities(cfg["entities"])
    photo_val = cfg["photo"]
    kb = build_inline_keyboard(cfg["buttons"])

    if photo_val:
        await bot.send_photo(
            chat_id=user_id,
            photo=photo_val,
            caption=text_val or None,
            caption_entities=entities if text_val else None,
            reply_markup=kb,
        )
    elif text_val:
        await bot.send_message(
            chat_id=user_id,
            text=text_val,
            entities=entities,
            reply_markup=kb,
        )


# ================= КЛАВИАТУРЫ =================
def admin_kb(users_count: int = 0) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="📡 Каналы (приветствие / ушедшие)", callback_data="channels_menu")],
        [
            InlineKeyboardButton(text="⚙️ Приветствие (шаблон)", callback_data="evmenu:welcome:global"),
            InlineKeyboardButton(text="⚙️ Ушедшие (шаблон)", callback_data="evmenu:goodbye:global"),
        ],
        [InlineKeyboardButton(text="📁 Создать ссылку на файл", callback_data="create_file_link")],
        [
            InlineKeyboardButton(text="📢 Рассылка всем", callback_data="start_broadcast"),
            InlineKeyboardButton(text="⏱ Авторассылки после захода", callback_data="auto_broadcast_menu"),
        ],
        [
            InlineKeyboardButton(text="🤖 Добавить дочернего бота", callback_data="add_child_bot"),
            InlineKeyboardButton(text="📋 Список ботов", callback_data="list_child_bots"),
        ],
        [InlineKeyboardButton(text="📖 Журнал рассылок", callback_data="ads_log"),
         InlineKeyboardButton(text="⏹ Стоп рассылок", callback_data="ads_stop")],
        [InlineKeyboardButton(text=f"👥 Юзеров в боте: {users_count} | Статистика", callback_data="stats")],
    ])


def channels_list_kb(channels: list[tuple]) -> InlineKeyboardMarkup:
    rows: list[list[InlineKeyboardButton]] = [
        [InlineKeyboardButton(text="➕ Добавить канал", callback_data="add_channel")],
    ]
    for chat_id, title, username, is_active in channels:
        status_icon = "🟢" if is_active else "⏸"
        uname_str = f" (@{username})" if username else ""
        label = f"{status_icon} {title}{uname_str}"[:58]
        rows.append([InlineKeyboardButton(text=label, callback_data=f"ch_open:{chat_id}")])
    rows.append([InlineKeyboardButton(text="⬅️ Назад в меню", callback_data="back_to_admin")])
    return InlineKeyboardMarkup(inline_keyboard=rows)


def channel_detail_kb(chat_id: int, is_active: int) -> InlineKeyboardMarkup:
    toggle_text = "⏸ Выключить канал" if is_active else "🟢 Включить канал"
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="👋 Приветствие канала", callback_data=f"evmenu:welcome:{chat_id}"),
            InlineKeyboardButton(text="🚪 Ушедшие канала", callback_data=f"evmenu:goodbye:{chat_id}"),
        ],
        [InlineKeyboardButton(text=toggle_text, callback_data=f"ch_toggle:{chat_id}")],
        [InlineKeyboardButton(text="🗑 Удалить канал из бота", callback_data=f"ch_del:{chat_id}")],
        [InlineKeyboardButton(text="⬅️ К списку каналов", callback_data="channels_menu")],
    ])


def event_settings_kb(prefix: str, target: str) -> InlineKeyboardMarkup:
    title_word = "приветствия" if prefix == "welcome" else "для ушедших"
    back_cb = "back_to_admin" if target == "global" else f"ch_open:{target}"
    back_text = "⬅️ Назад в меню" if target == "global" else "⬅️ Назад к каналу"
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=f"✏️ Изменить текст {title_word}", callback_data=f"evset_text:{prefix}:{target}")],
        [
            InlineKeyboardButton(text="🖼 Задать картинку", callback_data=f"evset_photo:{prefix}:{target}"),
            InlineKeyboardButton(text="🗑 Убрать картинку", callback_data=f"evclr_photo:{prefix}:{target}"),
        ],
        [
            InlineKeyboardButton(text="🔘 Настроить кнопки", callback_data=f"evset_btns:{prefix}:{target}"),
            InlineKeyboardButton(text="🗑 Очистить кнопки", callback_data=f"evclr_btns:{prefix}:{target}"),
        ],
        [InlineKeyboardButton(text="👁 Предпросмотр", callback_data=f"evprev:{prefix}:{target}")],
        [InlineKeyboardButton(text=back_text, callback_data=back_cb)],
    ])


def auto_broadcast_kb() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text="➕ Добавить авто-рассылку после захода", callback_data="add_auto_broadcast")],
        [InlineKeyboardButton(text="📋 Список и управление авто-рассылками", callback_data="list_auto_broadcasts")],
        [InlineKeyboardButton(text="⬅️ Назад в меню", callback_data="back_to_admin")],
    ])


def auto_broadcast_item_kb(b_id: int, active: bool) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="⏸ Остановить" if active else "👁 Проверить и включить",
                             callback_data=f"pause_ab_{b_id}" if active else f"check_ab_{b_id}"),
        InlineKeyboardButton(text="🗑 Удалить", callback_data=f"del_ab_{b_id}"),
    ]])


# ================= ОБРАБОТЧИКИ СОБЫТИЙ КАНАЛОВ =================

@router.my_chat_member()
async def handle_my_chat_member(update: ChatMemberUpdated):
    chat = update.chat
    if chat.type not in {"channel", "supergroup"}:
        return
    new_status = _status_str(update.new_chat_member.status)
    if new_status in {"administrator", "member"}:
        await upsert_channel(chat.id, chat.title or f"Канал {chat.id}", chat.username or "")
        logging.info(f"Канал автоматически зарегистрирован в базе: {chat.title} ({chat.id})")


@router.chat_join_request()
async def handle_join_request(update: ChatJoinRequest, bot: Bot):
    if not update.from_user:
        return
    chat = update.chat
    await upsert_channel(chat.id, chat.title or f"Канал {chat.id}", chat.username or "")

    user_id = update.from_user.id
    uname = await get_bot_username(bot)
    await add_user(user_id, uname, record_join_time=True)

    try:
        await send_configured_message(bot, user_id, "welcome", chat_id=chat.id)
    except Exception as e:
        logging.warning(f"Не удалось отправить приветку {user_id} (канал {chat.id}): {e}")


@router.chat_member()
async def handle_chat_member(update: ChatMemberUpdated, bot: Bot):
    chat = update.chat
    await upsert_channel(chat.id, chat.title or f"Канал {chat.id}", chat.username or "")

    old_status = _status_str(update.old_chat_member.status)
    new_status = _status_str(update.new_chat_member.status)

    if old_status in {"member", "administrator"} and new_status in {"left", "kicked"}:
        user_id = update.new_chat_member.user.id
        uname = await get_bot_username(bot)
        await add_user(user_id, uname, record_join_time=False)
        try:
            await send_configured_message(bot, user_id, "goodbye", chat_id=chat.id)
        except Exception as e:
            logging.warning(f"Не удалось отправить сообщение ушедшему {user_id} (канал {chat.id}): {e}")


@router.message(Command("cancel"))
@owner_only
async def cancel_input(message: Message, state: FSMContext):
    await state.clear()
    await message.answer("Ввод отменён. Для остановки рассылок нажмите /stopads.",
                         reply_markup=admin_kb(await get_users_count()))


@router.callback_query(F.data == "ads_log")
@router.message(Command("log"))
@owner_only
async def show_log(event: Message | CallbackQuery):
    if isinstance(event, CallbackQuery):
        await event.answer()
        message = event.message
    else:
        message = event
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        async with db.execute("SELECT ts, actor, action FROM broadcast_log ORDER BY id DESC LIMIT 15") as cur:
            rows = await cur.fetchall()
    lines = ["📖 Последние действия с рассылками (МСК)"]
    for ts, actor, action in rows:
        date = datetime.fromtimestamp(ts, MSK).strftime("%d.%m %H:%M")
        lines.append(f"{date} · {actor or 'Автоматически'}\n{action}")
    if not rows:
        lines.append("С момента обновления записей нет.")
    lines.append("Журнал учитывает только действия этой версии программы.")
    await message.answer("\n\n".join(lines))


@router.callback_query(F.data == "ads_stop")
@router.message(Command("stopads"))
@owner_only
async def stop_all_ads(event: Message | CallbackQuery, state: FSMContext):
    manual_stop.set()
    await state.clear()
    async with auto_lock:
        async with aiosqlite.connect(DB_PATH, timeout=30) as db:
            cur = await db.execute("UPDATE auto_broadcasts SET is_active=0 WHERE is_active=1")
            await audit(db, f"Стоп всех рассылок. Отключено заданий: {cur.rowcount}")
            await db.commit()
    if isinstance(event, CallbackQuery):
        await event.answer()
        message = event.message
    else:
        message = event
    await message.answer("⏹ Рассылки остановлены, черновик сброшен. Уже отправленные сообщения останутся. "
                         "Приветствия и сообщения ушедшим работают отдельно.",
                         reply_markup=admin_kb(await get_users_count()))


@router.message(Command("users"))
@owner_only
async def cmd_users(message: Message):
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        async with db.execute("SELECT COUNT(*) FROM users") as c:
            total_users = (await c.fetchone())[0]
        async with db.execute(
            "SELECT COALESCE(NULLIF(bot_username, ''), 'неизвестно'), COUNT(*) FROM users GROUP BY bot_username ORDER BY COUNT(*) DESC"
        ) as c:
            by_bot = await c.fetchall()

    lines = [f"👥 Всего юзеров в боте: {total_users}"]
    if by_bot:
        lines.append("\nПо ботам:")
        for b_name, cnt in by_bot:
            prefix = "@" if b_name != "неизвестно" else ""
            lines.append(f"• {prefix}{b_name}: {cnt}")
    await message.answer("\n".join(lines))


@router.message(CommandStart())
async def cmd_start(message: Message, command: CommandObject, bot: Bot, state: FSMContext):
    if not message.from_user or message.chat.type != "private":
        return
    await state.clear()
    uname = await get_bot_username(bot)
    await add_user(message.from_user.id, uname, record_join_time=True)

    args = command.args
    if args and args.startswith("file_"):
        code = args.replace("file_", "", 1)
        async with aiosqlite.connect(DB_PATH, timeout=30) as db:
            async with db.execute(
                "SELECT file_id, file_type, caption, entities_json FROM files WHERE code = ?", (code,)
            ) as cursor:
                row = await cursor.fetchone()

        if row:
            file_id, file_type, caption, entities_json = row
            entities = deserialize_entities(entities_json)
            if file_type == "document":
                await message.answer_document(file_id, caption=caption or None, caption_entities=entities)
            elif file_type == "photo":
                await message.answer_photo(file_id, caption=caption or None, caption_entities=entities)
            elif file_type == "video":
                await message.answer_video(file_id, caption=caption or None, caption_entities=entities)
            elif file_type == "audio":
                await message.answer_audio(file_id, caption=caption or None, caption_entities=entities)
            return
        else:
            await message.answer("❌ Файл не найден или ссылка устарела.")
            return

    if owner_chat(message):
        users_count = await get_users_count()
        await message.answer(
            f"👋 Панель управления ботом @{uname}\n"
            f"🆔 Ваш ID: {message.from_user.id}\n"
            f"👥 Юзеров в базе: {users_count}",
            reply_markup=admin_kb(users_count),
        )
    else:
        await message.answer("Привет! Я бот канала.")


# ================= АДМИН-ПАНЕЛЬ =================
@router.callback_query(F.data == "back_to_admin")
@owner_only
async def cb_back_to_admin(call: CallbackQuery, state: FSMContext, bot: Bot):
    await state.clear()
    uname = await get_bot_username(bot)
    users_count = await get_users_count()
    await call.message.answer(
        f"👋 Панель управления ботом @{uname}\n"
        f"🆔 Ваш ID: {call.from_user.id}\n"
        f"👥 Юзеров в базе: {users_count}",
        reply_markup=admin_kb(users_count),
    )
    await call.answer()


@router.callback_query(F.data == "stats")
@owner_only
async def cb_stats(call: CallbackQuery):
    now_ts = int(time.time())
    day_ago = now_ts - 86400
    week_ago = now_ts - 7 * 86400

    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        async with db.execute("SELECT COUNT(*) FROM users") as c:
            users_count = (await c.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM users WHERE joined_at >= ?", (day_ago,)) as c:
            users_24h = (await c.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM users WHERE joined_at >= ?", (week_ago,)) as c:
            users_7d = (await c.fetchone())[0]
        async with db.execute(
            "SELECT COALESCE(NULLIF(bot_username, ''), 'неизвестно'), COUNT(*) FROM users GROUP BY bot_username ORDER BY COUNT(*) DESC"
        ) as c:
            by_bot = await c.fetchall()
        async with db.execute("SELECT COUNT(*) FROM channels") as c:
            channels_count = (await c.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM child_bots") as c:
            bots_count = (await c.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM files") as c:
            files_count = (await c.fetchone())[0]
        async with db.execute("SELECT COUNT(*) FROM auto_broadcasts WHERE is_active = 1") as c:
            auto_count = (await c.fetchone())[0]

    bot_lines = ""
    if by_bot:
        parts = []
        for b_name, cnt in by_bot:
            prefix = "@" if b_name != "неизвестно" else ""
            parts.append(f"  • {prefix}{b_name}: {cnt}")
        bot_lines = "\n\n🤖 Распределение юзеров по ботам:\n" + "\n".join(parts)

    await call.message.answer(
        f"📊 Статистика бота:\n"
        f"👥 Всего юзеров в боте: {users_count}\n"
        f"🆕 Новых за 24 часа: {users_24h}\n"
        f"📅 Новых за 7 дней: {users_7d}\n"
        f"📡 Подключено каналов: {channels_count}\n"
        f"🤖 Дочерних ботов в базе: {bots_count}\n"
        f"📁 Активных ссылок на файлы: {files_count}\n"
        f"⏱ Активных авто-рассылок: {auto_count}"
        f"{bot_lines}",
        reply_markup=admin_kb(users_count),
    )
    await call.answer()


# ================= УПРАВЛЕНИЕ НЕСКОЛЬКИМИ КАНАЛАМИ =================
async def show_channels_menu(target_message: Message):
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        async with db.execute("SELECT chat_id, title, username, is_active FROM channels ORDER BY rowid DESC") as cur:
            channels = await cur.fetchall()

    text = (
        f"📡 Подключенные каналы ({len(channels)} шт.):\n\n"
        "Для каждого канала можно задать своё индивидуальное приветствие при заявке "
        "и своё сообщение для ушедших.\n\n"
        "💡 Каналы добавляются автоматически, когда вы назначаете бота администратором канала "
        "(с правом добавления участников), либо вручную по кнопке ниже."
    )
    await target_message.answer(text, reply_markup=channels_list_kb(channels))


@router.callback_query(F.data == "channels_menu")
@owner_only
async def cb_channels_menu(call: CallbackQuery, state: FSMContext):
    await state.clear()
    await show_channels_menu(call.message)
    await call.answer()


@router.callback_query(F.data == "add_channel")
@owner_only
async def cb_add_channel(call: CallbackQuery, state: FSMContext):
    await call.message.answer(
        "➕ Добавление канала:\n"
        "Перешлите сюда любой пост из нужного канала ИЛИ отправьте его @username / ID (например: -1001234567890).\n\n"
        "⚠️ Бот уже должен быть добавлен в этот канал администратором."
    )
    await state.set_state(AdminStates.waiting_channel_id)
    await call.answer()


@router.message(AdminStates.waiting_channel_id)
@owner_only
async def process_add_channel(message: Message, state: FSMContext, bot: Bot):
    chat_ref: int | str | None = None
    if message.forward_from_chat:
        chat_ref = message.forward_from_chat.id
    elif message.text:
        raw = message.text.strip()
        if raw.lstrip("-").isdigit():
            chat_ref = int(raw)
        elif raw.startswith("@"):
            chat_ref = raw
        elif "t.me/" in raw:
            slug = raw.split("t.me/", 1)[1].split("/")[0].split("?")[0].strip()
            if slug and not slug.startswith("+"):
                chat_ref = f"@{slug}"

    if chat_ref is None:
        await message.answer("❌ Перешлите пост из канала или отправьте корректный @username / ID канала (-100...).")
        return

    found_chat = None
    for b in running_bots.values():
        try:
            found_chat = await b.get_chat(chat_ref)
            break
        except Exception:
            continue

    if not found_chat:
        try:
            found_chat = await bot.get_chat(chat_ref)
        except Exception as e:
            await message.answer(
                f"❌ Не удалось получить доступ к каналу ({e}).\n"
                "Убедитесь, что основной или дочерний бот добавлен в этот канал администратором."
            )
            return

    await upsert_channel(found_chat.id, found_chat.title or f"Канал {found_chat.id}", found_chat.username or "")
    await state.clear()
    await message.answer(
        f"✅ Канал «{found_chat.title}» (ID: {found_chat.id}) успешно добавлен!\n"
        "Теперь настройте для него приветствие и сообщение для ушедших:",
        reply_markup=channel_detail_kb(found_chat.id, 1),
    )


async def render_channel_detail(target_message: Message, chat_id: int):
    ch = await get_channel(chat_id)
    if not ch:
        await target_message.answer("❌ Канал не найден в базе.")
        return

    status_label = "🟢 Включен" if ch.get("is_active", 1) else "⏸ Выключен"
    uname_str = f" (@{ch['username']})" if ch.get("username") else ""
    w_txt = (ch.get("welcome") or "")[:80]
    g_txt = (ch.get("goodbye") or "")[:80]

    await target_message.answer(
        f"📡 Канал: {ch['title']}{uname_str}\n"
        f"🆔 ID: {chat_id}\n"
        f"Статус: {status_label}\n\n"
        f"👋 Приветствие: {w_txt}\n"
        f"🚪 Ушедшие: {g_txt}",
        reply_markup=channel_detail_kb(chat_id, int(ch.get("is_active", 1))),
    )


@router.callback_query(F.data.startswith("ch_open:"))
@owner_only
async def cb_channel_open(call: CallbackQuery, state: FSMContext):
    await state.clear()
    chat_id = int(call.data.split(":", 1)[1])
    await render_channel_detail(call.message, chat_id)
    await call.answer()


@router.callback_query(F.data.startswith("ch_toggle:"))
@owner_only
async def cb_channel_toggle(call: CallbackQuery):
    chat_id = int(call.data.split(":", 1)[1])
    ch = await get_channel(chat_id)
    if not ch:
        await call.answer("Канал не найден", show_alert=True)
        return
    new_active = 0 if int(ch.get("is_active", 1)) else 1
    await update_channel_field(chat_id, "is_active", new_active)
    await render_channel_detail(call.message, chat_id)
    await call.answer("Статус канала обновлен!")


@router.callback_query(F.data.startswith("ch_del:"))
@owner_only
async def cb_channel_delete(call: CallbackQuery):
    chat_id = int(call.data.split(":", 1)[1])
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        await db.execute("DELETE FROM channels WHERE chat_id = ?", (chat_id,))
        await db.commit()
    await call.message.answer("🗑 Канал удален из списка.")
    await show_channels_menu(call.message)
    await call.answer()


# ================= НАСТРОЙКА ПРИВЕТСТВИЯ И УШЕДШИХ (ДЛЯ КАНАЛА ИЛИ ШАБЛОНА) =================
def _parse_target_chat_id(target: str) -> int | None:
    if target == "global":
        return None
    return int(target)


async def open_event_menu(target_message: Message, prefix: str, target: str):
    chat_id = _parse_target_chat_id(target)
    cfg = await get_event_config(prefix, chat_id)
    label = "приветствия" if prefix == "welcome" else "для ушедших"

    if chat_id is None:
        scope_label = "Шаблон по умолчанию (для новых каналов)"
    else:
        ch = await get_channel(chat_id)
        scope_label = f"Канал: {ch['title']}" if ch else f"Канал {chat_id}"

    has_photo = "да" if cfg["photo"] else "нет"
    kb = build_inline_keyboard(cfg["buttons"])
    btn_count = sum(len(r) for r in kb.inline_keyboard) if kb else 0

    await target_message.answer(
        f"⚙️ Настройка {label}\n"
        f"📍 Область: {scope_label}\n"
        f"• Текст: {cfg['text']}\n"
        f"• Картинка: {has_photo}\n"
        f"• Кнопок: {btn_count}",
        reply_markup=event_settings_kb(prefix, target),
    )


@router.callback_query(F.data.startswith("evmenu:"))
@owner_only
async def cb_event_menu(call: CallbackQuery):
    _, prefix, target = call.data.split(":", 2)
    await open_event_menu(call.message, prefix, target)
    await call.answer()


@router.callback_query(F.data.startswith("evset_text:"))
@owner_only
async def cb_set_event_text(call: CallbackQuery, state: FSMContext):
    _, prefix, target = call.data.split(":", 2)
    await state.update_data(event_prefix=prefix, event_target=target)
    await call.message.answer("Отправьте новый текст (можно с Telegram Premium эмодзи и форматированием):")
    await state.set_state(AdminStates.waiting_event_text)
    await call.answer()


@router.message(AdminStates.waiting_event_text)
@owner_only
async def process_event_text(message: Message, state: FSMContext):
    data = await state.get_data()
    prefix = data.get("event_prefix", "welcome")
    target = data.get("event_target", "global")
    chat_id = _parse_target_chat_id(target)

    txt, ents_json = extract_message_text_and_entities(message)
    if not txt:
        await message.answer("❌ Отправьте текстовое сообщение.")
        return

    await set_event_field(prefix, "", txt, chat_id)
    await set_event_field(prefix, "entities", ents_json, chat_id)
    await state.clear()
    await message.answer("✅ Текст сохранен вместе с эмодзи и разметкой!", reply_markup=event_settings_kb(prefix, target))


@router.callback_query(F.data.startswith("evset_photo:"))
@owner_only
async def cb_set_event_photo(call: CallbackQuery, state: FSMContext):
    _, prefix, target = call.data.split(":", 2)
    await state.update_data(event_prefix=prefix, event_target=target)
    await call.message.answer("Отправьте картинку (фото):")
    await state.set_state(AdminStates.waiting_event_media)
    await call.answer()


@router.message(AdminStates.waiting_event_media)
@owner_only
async def process_event_photo(message: Message, state: FSMContext):
    if not message.photo:
        await message.answer("❌ Пожалуйста, отправьте именно картинку (фото).")
        return
    data = await state.get_data()
    prefix = data.get("event_prefix", "welcome")
    target = data.get("event_target", "global")
    chat_id = _parse_target_chat_id(target)

    photo_id = message.photo[-1].file_id
    await set_event_field(prefix, "photo", photo_id, chat_id)
    await state.clear()
    await message.answer("✅ Картинка сохранена!", reply_markup=event_settings_kb(prefix, target))


@router.callback_query(F.data.startswith("evclr_photo:"))
@owner_only
async def cb_clear_event_photo(call: CallbackQuery):
    _, prefix, target = call.data.split(":", 2)
    chat_id = _parse_target_chat_id(target)
    await set_event_field(prefix, "photo", "", chat_id)
    await call.message.answer("✅ Картинка удалена.", reply_markup=event_settings_kb(prefix, target))
    await call.answer()


@router.callback_query(F.data.startswith("evset_btns:"))
@owner_only
async def cb_set_event_buttons(call: CallbackQuery, state: FSMContext):
    _, prefix, target = call.data.split(":", 2)
    await state.update_data(event_prefix=prefix, event_target=target)
    await call.message.answer(
        "Отправьте список кнопок в формате:\n"
        "Текст кнопки - https://example.com\n\n"
        "Несколько кнопок в одном ряду разделяйте символом |:\n"
        "Кнопка 1 - https://t.me/ch1 | Кнопка 2 - https://t.me/ch2"
    )
    await state.set_state(AdminStates.waiting_event_buttons)
    await call.answer()


@router.message(AdminStates.waiting_event_buttons)
@owner_only
async def process_event_buttons(message: Message, state: FSMContext):
    if not message.text:
        await message.answer("❌ Отправьте текст со списком кнопок.")
        return
    data = await state.get_data()
    prefix = data.get("event_prefix", "welcome")
    target = data.get("event_target", "global")
    chat_id = _parse_target_chat_id(target)

    rows = parse_buttons_text(message.text)
    if not rows:
        await message.answer("❌ Не удалось распознать кнопки. Формат: Название - https://ссылка")
        return
    test_kb = build_inline_keyboard(json.dumps(rows, ensure_ascii=False))
    if not test_kb:
        await message.answer("❌ Проверьте ссылки кнопок (нужны корректные URL).")
        return

    await set_event_field(prefix, "buttons", json.dumps(rows, ensure_ascii=False), chat_id)
    await state.clear()
    await message.answer("✅ Кнопки сохранены!", reply_markup=event_settings_kb(prefix, target))


@router.callback_query(F.data.startswith("evclr_btns:"))
@owner_only
async def cb_clear_event_buttons(call: CallbackQuery):
    _, prefix, target = call.data.split(":", 2)
    chat_id = _parse_target_chat_id(target)
    await set_event_field(prefix, "buttons", "[]", chat_id)
    await call.message.answer("✅ Кнопки удалены.", reply_markup=event_settings_kb(prefix, target))
    await call.answer()


@router.callback_query(F.data.startswith("evprev:"))
@owner_only
async def cb_preview_event(call: CallbackQuery, bot: Bot):
    _, prefix, target = call.data.split(":", 2)
    chat_id = _parse_target_chat_id(target)
    try:
        await send_configured_message(bot, call.from_user.id, prefix, chat_id=chat_id)
    except TelegramBadRequest as e:
        await call.message.answer(f"❌ Ошибка предпросмотра: {e}")
    except Exception as e:
        await call.message.answer(f"❌ Ошибка: {e}")
    await call.answer()


# --- Создание ссылки на файл ---
@router.callback_query(F.data == "create_file_link")
@owner_only
async def cb_create_file(call: CallbackQuery, state: FSMContext):
    await call.message.answer("Отправьте файл (документ, фото, видео или аудио), на который нужно сделать ссылку:")
    await state.set_state(AdminStates.waiting_file)
    await call.answer()


@router.message(AdminStates.waiting_file)
@owner_only
async def process_file(message: Message, state: FSMContext, bot: Bot):
    file_id = None
    file_type = None

    if message.document:
        file_id = message.document.file_id
        file_type = "document"
    elif message.photo:
        file_id = message.photo[-1].file_id
        file_type = "photo"
    elif message.video:
        file_id = message.video.file_id
        file_type = "video"
    elif message.audio:
        file_id = message.audio.file_id
        file_type = "audio"
    else:
        await message.answer("❌ Пожалуйста, отправьте именно файл, фото, видео или аудио.")
        return

    code = secrets.token_hex(4)
    caption = message.caption or ""
    ents_json = serialize_entities(message.caption_entities)

    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        await db.execute(
            "INSERT INTO files (code, file_id, file_type, caption, entities_json) VALUES (?, ?, ?, ?, ?)",
            (code, file_id, file_type, caption, ents_json),
        )
        await db.commit()

    uname = await get_bot_username(bot)
    link = f"https://t.me/{uname}?start=file_{code}"
    users_count = await get_users_count()
    await state.clear()
    await message.answer(f"✅ Ссылка создана!\n\n{link}", reply_markup=admin_kb(users_count))


# --- Подтверждение отправки ---
async def request_confirmation(message: Message, state: FSMContext, label: str, **draft):
    nonce = secrets.token_hex(12)
    await state.set_data(dict(draft, nonce=nonce, until=time.monotonic() + 300))
    await state.set_state(AdminStates.confirming)
    kb = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="✅ " + label, callback_data="approve:" + nonce),
        InlineKeyboardButton(text="Отмена", callback_data="discard:" + nonce)
    ]])
    m = await message.answer("Проверьте сообщение выше. Подтверждение действует 5 минут.", reply_markup=kb)
    await state.update_data(panel=m.message_id)


@router.callback_query(F.data == "start_broadcast")
@owner_only
async def cb_broadcast(call: CallbackQuery, state: FSMContext):
    if manual_task and not manual_task.done():
        await call.answer("Рассылка уже идёт. Остановить — /stopads", show_alert=True)
        return
    await state.clear()
    await state.set_state(AdminStates.waiting_broadcast)
    await call.answer()
    await call.message.answer("Пришлите одно сообщение для предпросмотра. Отмена — /cancel.")


@router.message(AdminStates.waiting_broadcast)
@owner_only
async def process_broadcast(message: Message, state: FSMContext, bot: Bot):
    if message.media_group_id or (message.text or "").startswith("/"):
        await message.answer("Пришлите одно сообщение без команды или альбома. Отмена — /cancel.")
        return
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        async with db.execute("SELECT user_id FROM users WHERE user_id>0") as cur:
            users = [uid for uid, in await cur.fetchall()]
    if not users:
        await message.answer("В базе пока нет получателей.")
        return
    # Для отправки используется показанная владельцу копия, а не изменяемый оригинал.
    try:
        preview = await message.copy_to(chat_id=OWNER_ID, reply_markup=message.reply_markup)
    except Exception:
        await message.answer("Не удалось скопировать сообщение. Попробуйте другое или /cancel.")
        return
    await request_confirmation(message, state, f"Отправить всем ({len(users)})",
                               kind="manual", source=preview.message_id, users=users,
                               buttons=message.reply_markup)


async def run_manual(bot: Bot, draft: dict):
    success = failed = 0
    source = draft["source"]
    try:
        for uid in draft["users"]:
            if manual_stop.is_set() or stop_event.is_set():
                break
            try:
                await bot.copy_message(chat_id=uid, from_chat_id=OWNER_ID, message_id=source,
                                       reply_markup=draft["buttons"])
                success += 1
            except TelegramRetryAfter as e:
                failed += 1
                try:
                    await asyncio.wait_for(manual_stop.wait(), timeout=e.retry_after)
                except asyncio.TimeoutError:
                    pass
            except Exception:
                failed += 1
            await asyncio.sleep(0.05)
    finally:
        status = "Остановлена" if manual_stop.is_set() or stop_event.is_set() else "Завершена"
        report = f"{status} рассылка #{source}. Отправлено: {success}, ошибок: {failed}."
        await log_action(report, None)
        if not stop_event.is_set():
            try:
                await bot.send_message(OWNER_ID, report, reply_markup=admin_kb(await get_users_count()))
            except Exception:
                logging.warning("Не удалось отправить отчёт. См. /log.")


@router.callback_query(F.data.startswith("approve:") | F.data.startswith("discard:"))
@owner_only
async def confirm_send(call: CallbackQuery, state: FSMContext, bot: Bot):
    global manual_task
    op, nonce = call.data.split(":", 1)
    draft = await state.get_data()
    if (await state.get_state() != AdminStates.confirming.state or nonce != draft.get("nonce")
            or call.message.message_id != draft.get("panel") or time.monotonic() > draft.get("until", 0)):
        await call.answer("Подтверждение устарело.", show_alert=True)
        return
    await state.clear()
    if op == "discard":
        result = "Отменено."
    elif draft["kind"] == "manual":
        if manual_task and not manual_task.done():
            result = "Рассылка уже идёт. Новая не запущена."
        else:
            await log_action(f"Запущена ручная рассылка #{draft['source']}, получателей: {len(draft['users'])}")
            manual_stop.clear()
            manual_task = asyncio.create_task(run_manual(bot, draft))
            result = "📢 Рассылка запущена. Остановить — /stopads."
    elif draft["kind"] == "auto":
        result = await enable_auto(draft)
    else:
        result = "Неизвестный тип отправки."
    await call.answer()
    await call.message.edit_text(result, reply_markup=admin_kb(await get_users_count()))


# --- Авторассылки после захода ---
def build_broadcast_payload(message: Message) -> dict:
    payload: dict = {
        "text": message.text,
        "caption": message.caption,
        "entities_json": serialize_entities(message.entities if message.text is not None else message.caption_entities),
        "reply_markup_json": message.reply_markup.model_dump(mode="json", exclude_none=True) if message.reply_markup else None,
        "media_type": None,
        "file_id": None,
    }
    if message.photo:
        payload["media_type"] = "photo"
        payload["file_id"] = message.photo[-1].file_id
    elif message.animation:
        payload["media_type"] = "animation"
        payload["file_id"] = message.animation.file_id
    elif message.video:
        payload["media_type"] = "video"
        payload["file_id"] = message.video.file_id
    elif message.document:
        payload["media_type"] = "document"
        payload["file_id"] = message.document.file_id
    elif message.audio:
        payload["media_type"] = "audio"
        payload["file_id"] = message.audio.file_id
    return payload


async def send_stored_payload(bot: Bot, user_id: int, payload_json: str):
    data = json.loads(payload_json)
    entities = deserialize_entities(data.get("entities_json") or "")
    kb = None
    if data.get("reply_markup_json"):
        try:
            kb = InlineKeyboardMarkup.model_validate(data["reply_markup_json"])
        except Exception:
            kb = None

    media_type = data.get("media_type")
    file_id = data.get("file_id")
    text = data.get("text") or ""
    caption = data.get("caption") or ""

    if media_type == "photo" and file_id:
        await bot.send_photo(chat_id=user_id, photo=file_id, caption=caption or None, caption_entities=entities, reply_markup=kb)
    elif media_type == "animation" and file_id:
        await bot.send_animation(chat_id=user_id, animation=file_id, caption=caption or None, caption_entities=entities, reply_markup=kb)
    elif media_type == "video" and file_id:
        await bot.send_video(chat_id=user_id, video=file_id, caption=caption or None, caption_entities=entities, reply_markup=kb)
    elif media_type == "document" and file_id:
        await bot.send_document(chat_id=user_id, document=file_id, caption=caption or None, caption_entities=entities, reply_markup=kb)
    elif media_type == "audio" and file_id:
        await bot.send_audio(chat_id=user_id, audio=file_id, caption=caption or None, caption_entities=entities, reply_markup=kb)
    elif text and not media_type:
        await bot.send_message(chat_id=user_id, text=text, entities=entities, reply_markup=kb)
    else:
        raise ValueError("Неподдерживаемое сообщение")


def _format_ab_card(b_id: int, delay_min: int, p_json: str, is_act: int) -> str:
    try:
        p_data = json.loads(p_json)
        preview_txt = (p_data.get("text") or p_data.get("caption") or "[медиа]")[:60]
    except Exception:
        preview_txt = "[сообщение]"
    st_label = "🟢 ВКЛ" if is_act else "⏸ ВЫКЛ"
    return f"#{b_id} | Через {delay_min} мин | {st_label}\nТекст: {preview_txt}"


@router.callback_query(F.data == "auto_broadcast_menu")
@owner_only
async def cb_auto_broadcast_menu(call: CallbackQuery, state: FSMContext):
    await state.clear()
    await call.answer()
    await call.message.answer(
        "⏱ Авторассылки отправляются один раз после первой заявки или /start. "
        "Получатели — только те, кто впервые вошёл после включения задания. "
        "Задания прежней версии на паузе. Проверьте их перед включением.",
        reply_markup=auto_broadcast_kb())


@router.callback_query(F.data == "add_auto_broadcast")
@owner_only
async def cb_add_auto_broadcast(call: CallbackQuery, state: FSMContext):
    await state.clear()
    await state.set_state(AdminStates.waiting_auto_broadcast_delay)
    await call.answer()
    await call.message.answer("Через сколько минут после входа отправить сообщение? Отмена — /cancel.")


@router.message(AdminStates.waiting_auto_broadcast_delay)
@owner_only
async def process_auto_broadcast_delay(message: Message, state: FSMContext):
    raw = (message.text or "").strip()
    if not raw.isdecimal() or len(raw)>9 or int(raw)<1:
        await message.answer("Введите целое число минут от 1 до 999999999.")
        return
    await state.update_data(delay_minutes=int(raw))
    await state.set_state(AdminStates.waiting_auto_broadcast_message)
    await message.answer("Пришлите одно сообщение для проверки. Подойдут текст, фото, видео, GIF, документ или аудио.")


async def preview_auto(message: Message, state: FSMContext, bot: Bot, delay: int,
                       payload: str, item_id: int | None = None):
    try:
        await send_stored_payload(bot, OWNER_ID, payload)
    except Exception:
        await message.answer("Не удалось показать сообщение. Задание не включено. Пришлите его заново или /cancel.")
        return
    await request_confirmation(message, state, f"Включить через {delay} мин после входа",
                               kind="auto", delay=delay, payload=payload, item_id=item_id)


@router.message(AdminStates.waiting_auto_broadcast_message)
@owner_only
async def process_auto_broadcast_message(message: Message, state: FSMContext, bot: Bot):
    payload = build_broadcast_payload(message)
    if (message.media_group_id or (message.text or "").startswith("/")
            or not (payload["text"] or payload["file_id"])):
        await message.answer("Пришлите текст или одно медиа без альбома. Отмена — /cancel.")
        return
    data = await state.get_data()
    await preview_auto(message, state, bot, data["delay_minutes"], json.dumps(payload, ensure_ascii=False))


async def enable_auto(draft: dict) -> str:
    delay, payload, bid = draft["delay"], draft["payload"], draft["item_id"]
    async with auto_lock, aiosqlite.connect(DB_PATH, timeout=30) as db:
        now = time.time()
        if bid is None:
            cur = await db.execute("""INSERT INTO auto_broadcasts
                (delay_minutes, payload_json, is_active, approved_by, active_since)
                VALUES(?,?,1,?,?)""", (delay, payload, OWNER_ID, now))
            bid = cur.lastrowid
        else:
            cur = await db.execute("""UPDATE auto_broadcasts SET is_active=1, approved_by=?, active_since=?
                                    WHERE id=? AND is_active=0 AND payload_json=? AND delay_minutes=?""",
                                   (OWNER_ID, now, bid, payload, delay))
            if cur.rowcount != 1:
                return "Задание изменилось. Проверьте список заново."
        await audit(db, f"Включена авторассылка #{bid}, задержка {delay} мин.")
        await db.commit()
    return f"⏱ Авторассылка #{bid} включена для новых пользователей. Задержка — {delay} мин."


@router.callback_query(F.data == "list_auto_broadcasts")
@owner_only
async def cb_list_auto_broadcasts(call: CallbackQuery, state: FSMContext):
    await state.clear()
    await call.answer()
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        async with db.execute("SELECT id, delay_minutes, payload_json, is_active FROM auto_broadcasts ORDER BY id DESC") as cur:
            rows = await cur.fetchall()
    if not rows:
        await call.message.answer("📋 Авторассылок пока нет.", reply_markup=auto_broadcast_kb())
    for bid, delay, payload, active in rows:
        await call.message.answer(_format_ab_card(bid, delay, payload, active),
                                  reply_markup=auto_broadcast_item_kb(bid, bool(active)))


@router.callback_query(F.data.startswith("toggle_ab_"))
@owner_only
async def old_toggle(call: CallbackQuery):
    await call.answer("Кнопка устарела. Откройте список через /start.", show_alert=True)


@router.callback_query(F.data.startswith("check_ab_"))
@owner_only
async def check_auto(call: CallbackQuery, state: FSMContext, bot: Bot):
    bid = int(call.data.split("_")[-1])
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        async with db.execute("SELECT delay_minutes, payload_json FROM auto_broadcasts WHERE id=? AND is_active=0",
                              (bid,)) as cur:
            row = await cur.fetchone()
    if not row:
        await call.answer("Задание уже включено или удалено.", show_alert=True)
        return
    await state.clear()
    await call.answer()
    await preview_auto(call.message, state, bot, row[0], row[1], bid)


@router.callback_query(F.data.startswith("pause_ab_") | F.data.startswith("del_ab_"))
@owner_only
async def stop_auto(call: CallbackQuery, state: FSMContext):
    bid = int(call.data.split("_")[-1])
    delete = call.data.startswith("del_ab_")
    await state.clear()
    async with auto_lock, aiosqlite.connect(DB_PATH, timeout=30) as db:
        if delete:
            await db.execute("DELETE FROM auto_broadcasts WHERE id=?", (bid,))
            await db.execute("DELETE FROM auto_broadcast_sent WHERE broadcast_id=?", (bid,))
            label = f"Удалена авторассылка #{bid}"
        else:
            await db.execute("UPDATE auto_broadcasts SET is_active=0 WHERE id=?", (bid,))
            label = f"Остановлена авторассылка #{bid}"
        await audit(db, label)
        await db.commit()
    await call.answer()
    await call.message.edit_text(label, reply_markup=auto_broadcast_kb())


async def auto_pass(sender: Bot):
    if not MAIN_BOT_TOKEN or sender.token != MAIN_BOT_TOKEN:
        return
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        async with db.execute("""SELECT id, delay_minutes, payload_json, active_since
                FROM auto_broadcasts WHERE is_active=1 AND approved_by=? AND active_since>0""",
                              (OWNER_ID,)) as cur:
            jobs = await cur.fetchall()
        for bid, delay, payload, since in jobs:
            cutoff = time.time() - delay * 60
            async with db.execute("""SELECT u.user_id FROM users u
                    WHERE u.user_id>0 AND u.joined_at>? AND u.joined_at<=?
                    AND NOT EXISTS (SELECT 1 FROM auto_broadcast_sent s
                                    WHERE s.broadcast_id=? AND s.user_id=u.user_id)
                    ORDER BY u.joined_at LIMIT 250""", (since, cutoff, bid)) as cur:
                targets = await cur.fetchall()
            sent = failed = 0
            for uid, in targets:
                if stop_event.is_set():
                    break
                async with auto_lock:
                    async with db.execute("""SELECT 1 FROM auto_broadcasts
                            WHERE id=? AND is_active=1 AND approved_by=? AND active_since=?
                            AND payload_json=? AND delay_minutes=?""",
                            (bid, OWNER_ID, since, payload, delay)) as cur:
                        if not await cur.fetchone():
                            break
                    # Резервируем отправку до вызова Telegram, чтобы сбой не создавал дубликаты.
                    marker = await db.execute("""INSERT OR IGNORE INTO auto_broadcast_sent
                                                (broadcast_id,user_id) VALUES(?,?)""",(bid,uid))
                    await db.commit()
                    if marker.rowcount != 1:
                        continue
                try:
                    await send_stored_payload(sender, uid, payload)
                    sent += 1
                except TelegramRetryAfter as exc:
                    await db.execute("DELETE FROM auto_broadcast_sent WHERE broadcast_id=? AND user_id=?", (bid, uid))
                    await db.commit()
                    await asyncio.sleep(exc.retry_after)
                    break
                except (TelegramForbiddenError, TelegramBadRequest):
                    failed += 1
                except Exception as exc:
                    logging.warning("Сбой авторассылки #%s: %s", bid, type(exc).__name__)
                    failed += 1
                    break
                await asyncio.sleep(0.05)
            if sent or failed:
                await audit(db, f"Авторассылка #{bid}. Отправлено: {sent}, ошибок: {failed}.", None)
                await db.commit()


async def auto_broadcast_worker():
    while not stop_event.is_set():
        await asyncio.sleep(15)
        sender_bot = running_bots.get(MAIN_BOT_TOKEN)
        if sender_bot and not stop_event.is_set():
            try:
                await auto_pass(sender_bot)
            except Exception:
                logging.exception("Ошибка проверки авторассылок")


# --- Добавление и список дочерних ботов ---
@router.callback_query(F.data == "add_child_bot")
@owner_only
async def cb_add_child_bot(call: CallbackQuery, state: FSMContext):
    await call.message.answer("Отправьте токен дочернего бота от @BotFather. Он сохранится в базе. Отмена — /cancel.")
    await state.set_state(AdminStates.waiting_child_token)
    await call.answer()


async def start_single_bot(dp: Dispatcher, token: str) -> tuple[bool, str]:
    token = token.strip()
    if not token or ":" not in token:
        return False, "Неверный формат токена."

    if token in polling_tasks and not polling_tasks[token].done():
        uname = bot_usernames.get(token, "")
        if not uname and token in running_bots:
            uname = await get_bot_username(running_bots[token])
        return True, uname

    try:
        new_bot = Bot(token=token)
    except TokenValidationError:
        return False, "Проверьте формат токена."
    try:
        me = await new_bot.get_me()
        uname = me.username or ""
        bot_usernames[token] = uname
        await new_bot.delete_webhook(drop_pending_updates=False)
    except Exception as e:
        await new_bot.session.close()
        return False, f"Проверьте токен и соединение с Telegram ({type(e).__name__})."

    running_bots[token] = new_bot
    allowed_updates = ["message", "callback_query", "my_chat_member", "chat_join_request", "chat_member"]
    task = asyncio.create_task(run_bot_polling(dp, new_bot, allowed_updates))
    polling_tasks[token] = task
    return True, uname


@router.message(AdminStates.waiting_child_token)
@owner_only
async def process_child_token(message: Message, state: FSMContext):
    if not message.text:
        await message.answer("❌ Отправьте текстовый токен.")
        return
    if active_dp is None:
        await message.answer("❌ Диспетчер еще не инициализирован.")
        return

    token = message.text.strip()
    try:
        await message.delete()
    except Exception:
        pass
    if token == MAIN_BOT_TOKEN:
        await message.answer("⚠️ Это токен основного бота, он уже запущен.")
        await state.clear()
        return

    ok, info = await start_single_bot(active_dp, token)
    if not ok:
        await message.answer(f"❌ Не удалось запустить бота: {info}")
        return

    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        await db.execute("INSERT OR REPLACE INTO child_bots (token, username) VALUES (?, ?)", (token, info))
        await db.commit()

    users_count = await get_users_count()
    await state.clear()
    await message.answer(
        f"✅ Дочерний бот @{info} добавлен и запущен!\n"
        f"Добавьте @{info} в нужные каналы администратором с правом добавления участников — каналы появятся в разделе «📡 Каналы».",
        reply_markup=admin_kb(users_count),
    )


@router.callback_query(F.data == "list_child_bots")
@owner_only
async def cb_list_child_bots(call: CallbackQuery):
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        async with db.execute("SELECT username, token FROM child_bots") as cursor:
            rows = await cursor.fetchall()

    users_count = await get_users_count()
    if not rows:
        await call.message.answer("📋 Дочерних ботов пока нет.", reply_markup=admin_kb(users_count))
        await call.answer()
        return

    lines_out = ["📋 Дочерние боты:"]
    for uname, tok in rows:
        status = "🟢 работает" if (tok in polling_tasks and not polling_tasks[tok].done()) else "🔴 остановлен"
        lines_out.append(f"• @{uname} — {status}")

    await call.message.answer("\n".join(lines_out), reply_markup=admin_kb(users_count))
    await call.answer()


# ================= ЗАПУСК =================
async def run_bot_polling(dp: Dispatcher, bot: Bot, allowed_updates: list[str]):
    while not stop_event.is_set():
        try:
            # У каждого дочернего бота отдельный цикл. Общая админка
            # зарегистрирована только в диспетчере основного бота.
            if bot.token != MAIN_BOT_TOKEN:
                dp = Dispatcher()
                dp.my_chat_member.register(handle_my_chat_member)
                dp.chat_join_request.register(handle_join_request)
                dp.chat_member.register(handle_chat_member)
                dp.message.register(cmd_start, CommandStart())
            await dp.start_polling(bot, allowed_updates=allowed_updates, handle_signals=False,
                                   close_bot_session=False)
            break
        except asyncio.CancelledError:
            break
        except Exception as e:
            logging.error(f"Ошибка поллинга бота {bot.id}: {type(e).__name__}. Повтор через 5 сек...")
            await asyncio.sleep(5)


def _install_signal_handlers(loop: asyncio.AbstractEventLoop):
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass


async def main():
    global active_dp
    if not MAIN_BOT_TOKEN or ":" not in MAIN_BOT_TOKEN:
        raise SystemExit("Задайте новый токен в переменной окружения MAIN_BOT_TOKEN на хостинге.")

    loop = asyncio.get_running_loop()
    _install_signal_handlers(loop)

    await init_db()
    dp = Dispatcher(events_isolation=SimpleEventIsolation())
    dp.include_router(router)
    active_dp = dp

    ok_main, main_info = await start_single_bot(dp, MAIN_BOT_TOKEN)
    if not ok_main:
        logging.error(f"Не удалось запустить основного бота: {main_info}")
        return
    logging.info(f"Основной бот @{main_info} запущен.")

    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        async with db.execute("SELECT token FROM child_bots") as cursor:
            rows = await cursor.fetchall()
            for (token,) in rows:
                if token == MAIN_BOT_TOKEN:
                    continue
                ok_c, c_info = await start_single_bot(dp, token)
                if ok_c:
                    logging.info(f"Дочерний бот @{c_info} запущен.")
                else:
                    logging.error("Не удалось запустить дочернего бота: %s", c_info)

    worker_task = asyncio.create_task(auto_broadcast_worker())
    logging.info(f"Всего активных задач ботов: {len(polling_tasks)}. Ожидание сигналов завершения...")

    try:
        while not stop_event.is_set():
            current_tasks = [t for t in polling_tasks.values() if not t.done()]
            if not current_tasks:
                break
            await asyncio.sleep(1)
    finally:
        stop_event.set()
        manual_stop.set()
        if manual_task and not manual_task.done():
            manual_task.cancel()
            await asyncio.gather(manual_task, return_exceptions=True)
        worker_task.cancel()
        for t in list(polling_tasks.values()):
            t.cancel()
        await asyncio.gather(worker_task, *polling_tasks.values(), return_exceptions=True)
        for b in list(running_bots.values()):
            try:
                await b.session.close()
            except Exception:
                pass
        logging.info("Бот корректно остановлен.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.info("Бот остановлен.")
