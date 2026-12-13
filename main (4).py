import asyncio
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
        "aiogram": "aiogram>=3.0.0",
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
from aiogram.exceptions import TelegramBadRequest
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
MAIN_BOT_TOKEN = os.getenv(
    "MAIN_BOT_TOKEN",
    "9113821702:AAHZZ3Mj7i-eK3-6M5385XH9wHTZLz1MxuM",
).strip()

# Укажите ваш Telegram ID (числом) или оставьте пустым — тогда первый написавший /start станет админом
_raw_admins = os.getenv("ADMIN_IDS", "").strip()
ADMIN_IDS: list[int] = [int(x.strip()) for x in _raw_admins.split(",") if x.strip().isdigit()]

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

        for admin_id in ADMIN_IDS:
            await db.execute("INSERT OR IGNORE INTO admins (user_id) VALUES (?)", (admin_id,))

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


async def is_admin(user_id: int) -> bool:
    if user_id in ADMIN_IDS:
        return True
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        async with db.execute("SELECT COUNT(*) FROM admins") as cursor:
            count = (await cursor.fetchone())[0]
        if count == 0:
            await db.execute("INSERT OR IGNORE INTO admins (user_id) VALUES (?)", (user_id,))
            await db.commit()
            return True
        async with db.execute("SELECT 1 FROM admins WHERE user_id = ?", (user_id,)) as cursor:
            return (await cursor.fetchone()) is not None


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
    ts = int(time.time())
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        async with db.execute("SELECT joined_at FROM users WHERE user_id = ?", (user_id,)) as cur:
            row = await cur.fetchone()
        if not row:
            await db.execute(
                "INSERT INTO users (user_id, bot_username, joined_at) VALUES (?, ?, ?)",
                (user_id, bot_username, ts if record_join_time else 0),
            )
        elif record_join_time and (row[0] is None or row[0] == 0):
            await db.execute("UPDATE users SET joined_at = ? WHERE user_id = ?", (ts, user_id))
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


def auto_broadcast_item_kb(b_id: int) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="🔄 Вкл/Выкл", callback_data=f"toggle_ab_{b_id}"),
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


@router.message(Command("users"))
async def cmd_users(message: Message):
    if not message.from_user or not await is_admin(message.from_user.id):
        return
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
async def cmd_start(message: Message, command: CommandObject, bot: Bot):
    if not message.from_user:
        return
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

    if await is_admin(message.from_user.id):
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
async def cb_back_to_admin(call: CallbackQuery, state: FSMContext, bot: Bot):
    if not await is_admin(call.from_user.id):
        return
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
async def cb_stats(call: CallbackQuery):
    if not await is_admin(call.from_user.id):
        return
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
async def cb_channels_menu(call: CallbackQuery, state: FSMContext):
    if not await is_admin(call.from_user.id):
        return
    await state.clear()
    await show_channels_menu(call.message)
    await call.answer()


@router.callback_query(F.data == "add_channel")
async def cb_add_channel(call: CallbackQuery, state: FSMContext):
    if not await is_admin(call.from_user.id):
        return
    await call.message.answer(
        "➕ Добавление канала:\n"
        "Перешлите сюда любой пост из нужного канала ИЛИ отправьте его @username / ID (например: -1001234567890).\n\n"
        "⚠️ Бот уже должен быть добавлен в этот канал администратором."
    )
    await state.set_state(AdminStates.waiting_channel_id)
    await call.answer()


@router.message(AdminStates.waiting_channel_id)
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
async def cb_channel_open(call: CallbackQuery, state: FSMContext):
    if not await is_admin(call.from_user.id):
        return
    await state.clear()
    chat_id = int(call.data.split(":", 1)[1])
    await render_channel_detail(call.message, chat_id)
    await call.answer()


@router.callback_query(F.data.startswith("ch_toggle:"))
async def cb_channel_toggle(call: CallbackQuery):
    if not await is_admin(call.from_user.id):
        return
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
async def cb_channel_delete(call: CallbackQuery):
    if not await is_admin(call.from_user.id):
        return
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
async def cb_event_menu(call: CallbackQuery):
    if not await is_admin(call.from_user.id):
        return
    _, prefix, target = call.data.split(":", 2)
    await open_event_menu(call.message, prefix, target)
    await call.answer()


@router.callback_query(F.data.startswith("evset_text:"))
async def cb_set_event_text(call: CallbackQuery, state: FSMContext):
    if not await is_admin(call.from_user.id):
        return
    _, prefix, target = call.data.split(":", 2)
    await state.update_data(event_prefix=prefix, event_target=target)
    await call.message.answer("Отправьте новый текст (можно с Telegram Premium эмодзи и форматированием):")
    await state.set_state(AdminStates.waiting_event_text)
    await call.answer()


@router.message(AdminStates.waiting_event_text)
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
async def cb_set_event_photo(call: CallbackQuery, state: FSMContext):
    if not await is_admin(call.from_user.id):
        return
    _, prefix, target = call.data.split(":", 2)
    await state.update_data(event_prefix=prefix, event_target=target)
    await call.message.answer("Отправьте картинку (фото):")
    await state.set_state(AdminStates.waiting_event_media)
    await call.answer()


@router.message(AdminStates.waiting_event_media)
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
async def cb_clear_event_photo(call: CallbackQuery):
    if not await is_admin(call.from_user.id):
        return
    _, prefix, target = call.data.split(":", 2)
    chat_id = _parse_target_chat_id(target)
    await set_event_field(prefix, "photo", "", chat_id)
    await call.message.answer("✅ Картинка удалена.", reply_markup=event_settings_kb(prefix, target))
    await call.answer()


@router.callback_query(F.data.startswith("evset_btns:"))
async def cb_set_event_buttons(call: CallbackQuery, state: FSMContext):
    if not await is_admin(call.from_user.id):
        return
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
async def cb_clear_event_buttons(call: CallbackQuery):
    if not await is_admin(call.from_user.id):
        return
    _, prefix, target = call.data.split(":", 2)
    chat_id = _parse_target_chat_id(target)
    await set_event_field(prefix, "buttons", "[]", chat_id)
    await call.message.answer("✅ Кнопки удалены.", reply_markup=event_settings_kb(prefix, target))
    await call.answer()


@router.callback_query(F.data.startswith("evprev:"))
async def cb_preview_event(call: CallbackQuery, bot: Bot):
    if not await is_admin(call.from_user.id):
        return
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
async def cb_create_file(call: CallbackQuery, state: FSMContext):
    if not await is_admin(call.from_user.id):
        return
    await call.message.answer("Отправьте файл (документ, фото, видео или аудио), на который нужно сделать ссылку:")
    await state.set_state(AdminStates.waiting_file)
    await call.answer()


@router.message(AdminStates.waiting_file)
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


# --- Обычная рассылка всем ---
@router.callback_query(F.data == "start_broadcast")
async def cb_broadcast(call: CallbackQuery, state: FSMContext):
    if not await is_admin(call.from_user.id):
        return
    await call.message.answer("Отправьте сообщение для рассылки всем пользователям (можно с фото, видео, премиум-эмодзи и кнопками):")
    await state.set_state(AdminStates.waiting_broadcast)
    await call.answer()


@router.message(AdminStates.waiting_broadcast)
async def process_broadcast(message: Message, state: FSMContext):
    await state.clear()
    await message.answer("⏳ Начинаю рассылку...")

    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        async with db.execute("SELECT DISTINCT user_id FROM users") as cursor:
            users = await cursor.fetchall()

    success = 0
    failed = 0

    for (user_id,) in users:
        try:
            await message.copy_to(chat_id=user_id)
            success += 1
            await asyncio.sleep(0.05)
        except Exception:
            failed += 1

    users_count = await get_users_count()
    await message.answer(
        f"✅ Рассылка завершена!\n"
        f"Доставлено: {success}\n"
        f"Ошибок (заблокировали бота): {failed}",
        reply_markup=admin_kb(users_count),
    )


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
    elif media_type == "video" and file_id:
        await bot.send_video(chat_id=user_id, video=file_id, caption=caption or None, caption_entities=entities, reply_markup=kb)
    elif media_type == "document" and file_id:
        await bot.send_document(chat_id=user_id, document=file_id, caption=caption or None, caption_entities=entities, reply_markup=kb)
    elif media_type == "audio" and file_id:
        await bot.send_audio(chat_id=user_id, audio=file_id, caption=caption or None, caption_entities=entities, reply_markup=kb)
    elif text or kb:
        await bot.send_message(chat_id=user_id, text=text or " ", entities=entities, reply_markup=kb)


def _format_ab_card(b_id: int, delay_min: int, p_json: str, is_act: int) -> str:
    try:
        p_data = json.loads(p_json)
        preview_txt = (p_data.get("text") or p_data.get("caption") or "[медиа]")[:60]
    except Exception:
        preview_txt = "[сообщение]"
    st_label = "🟢 ВКЛ" if is_act else "⏸ ВЫКЛ"
    return f"#{b_id} | Через {delay_min} мин | {st_label}\nТекст: {preview_txt}"


@router.callback_query(F.data == "auto_broadcast_menu")
async def cb_auto_broadcast_menu(call: CallbackQuery):
    if not await is_admin(call.from_user.id):
        return
    await call.message.answer(
        "⏱ Авторассылки после захода:\n"
        "Отправляют сообщения пользователям через заданное число минут после заявки в канал или /start.",
        reply_markup=auto_broadcast_kb(),
    )
    await call.answer()


@router.callback_query(F.data == "add_auto_broadcast")
async def cb_add_auto_broadcast(call: CallbackQuery, state: FSMContext):
    if not await is_admin(call.from_user.id):
        return
    await call.message.answer("Через сколько минут после захода отправлять это сообщение? Введите число (например: 5, 30, 1440):")
    await state.set_state(AdminStates.waiting_auto_broadcast_delay)
    await call.answer()


@router.message(AdminStates.waiting_auto_broadcast_delay)
async def process_auto_broadcast_delay(message: Message, state: FSMContext):
    if not message.text or not message.text.strip().isdigit():
        await message.answer("❌ Введите положительное целое число минут (например, 10).")
        return
    delay_minutes = int(message.text.strip())
    if delay_minutes < 1:
        await message.answer("❌ Задержка должна быть не меньше 1 минуты.")
        return
    await state.update_data(delay_minutes=delay_minutes)
    await state.set_state(AdminStates.waiting_auto_broadcast_message)
    await message.answer("Теперь отправьте сообщение для авто-рассылки (текст с премиум-эмодзи, фото, видео, документ или кнопку):")


@router.message(AdminStates.waiting_auto_broadcast_message)
async def process_auto_broadcast_message(message: Message, state: FSMContext):
    if not message.text and not message.caption and not (message.photo or message.video or message.document or message.audio):
        await message.answer("❌ Отправьте текст или медиасообщение.")
        return
    data = await state.get_data()
    delay_minutes = int(data.get("delay_minutes", 10))
    payload = build_broadcast_payload(message)
    payload_json = json.dumps(payload, ensure_ascii=False)

    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        await db.execute(
            "INSERT INTO auto_broadcasts (delay_minutes, payload_json, is_active) VALUES (?, ?, 1)",
            (delay_minutes, payload_json),
        )
        await db.commit()

    await state.clear()
    await message.answer(
        f"✅ Авто-рассылка создана (через {delay_minutes} мин после захода)!",
        reply_markup=auto_broadcast_kb(),
    )


@router.callback_query(F.data == "list_auto_broadcasts")
async def cb_list_auto_broadcasts(call: CallbackQuery):
    if not await is_admin(call.from_user.id):
        return
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        async with db.execute("SELECT id, delay_minutes, payload_json, is_active FROM auto_broadcasts ORDER BY id DESC") as cur:
            rows = await cur.fetchall()

    if not rows:
        await call.message.answer("📋 Авто-рассылок пока нет.", reply_markup=auto_broadcast_kb())
        await call.answer()
        return

    for b_id, delay_min, p_json, is_act in rows:
        await call.message.answer(
            _format_ab_card(b_id, delay_min, p_json, is_act),
            reply_markup=auto_broadcast_item_kb(b_id),
        )
    await call.answer()


@router.callback_query(F.data.startswith("toggle_ab_"))
async def cb_toggle_ab(call: CallbackQuery):
    if not await is_admin(call.from_user.id):
        return
    b_id = int(call.data.replace("toggle_ab_", "", 1))
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        async with db.execute("SELECT delay_minutes, payload_json, is_active FROM auto_broadcasts WHERE id = ?", (b_id,)) as cur:
            row = await cur.fetchone()
        if not row:
            await call.answer("Не найдено", show_alert=True)
            return
        delay_min, p_json, is_act = row
        new_val = 0 if is_act else 1
        await db.execute("UPDATE auto_broadcasts SET is_active = ? WHERE id = ?", (new_val, b_id))
        await db.commit()
    try:
        await call.message.edit_text(
            _format_ab_card(b_id, delay_min, p_json, new_val),
            reply_markup=auto_broadcast_item_kb(b_id),
        )
    except Exception:
        pass
    await call.answer("Статус обновлен!")


@router.callback_query(F.data.startswith("del_ab_"))
async def cb_del_ab(call: CallbackQuery):
    if not await is_admin(call.from_user.id):
        return
    b_id = int(call.data.replace("del_ab_", "", 1))
    async with aiosqlite.connect(DB_PATH, timeout=30) as db:
        await db.execute("DELETE FROM auto_broadcasts WHERE id = ?", (b_id,))
        await db.execute("DELETE FROM auto_broadcast_sent WHERE broadcast_id = ?", (b_id,))
        await db.commit()
    try:
        await call.message.edit_text(f"🗑 Авто-рассылка #{b_id} удалена.")
    except Exception:
        pass
    await call.answer("Удалено!")


async def auto_broadcast_worker():
    while not stop_event.is_set():
        try:
            await asyncio.sleep(15)
            if stop_event.is_set():
                break
            sender_bot = running_bots.get(MAIN_BOT_TOKEN)
            if not sender_bot:
                continue
            now_ts = int(time.time())
            async with aiosqlite.connect(DB_PATH, timeout=30) as db:
                async with db.execute("SELECT id, delay_minutes, payload_json FROM auto_broadcasts WHERE is_active = 1") as cur:
                    broadcasts = await cur.fetchall()
                for b_id, delay_min, p_json in broadcasts:
                    cutoff_ts = now_ts - int(delay_min) * 60
                    async with db.execute("""
                        SELECT u.user_id FROM users u
                        WHERE u.joined_at > 0 AND u.joined_at <= ?
                        AND NOT EXISTS (
                            SELECT 1 FROM auto_broadcast_sent s
                            WHERE s.broadcast_id = ? AND s.user_id = u.user_id
                        )
                    """, (cutoff_ts, b_id)) as u_cur:
                        target_users = await u_cur.fetchall()
                    for (user_id,) in target_users:
                        if stop_event.is_set():
                            break
                        try:
                            await send_stored_payload(sender_bot, user_id, p_json)
                            await db.execute(
                                "INSERT OR IGNORE INTO auto_broadcast_sent (broadcast_id, user_id) VALUES (?, ?)",
                                (b_id, user_id),
                            )
                            await db.commit()
                            await asyncio.sleep(0.05)
                        except Exception as e:
                            logging.warning(f"Авто-рассылка #{b_id} не дошла до {user_id}: {e}")
        except asyncio.CancelledError:
            break
        except Exception as e:
            logging.error(f"Ошибка воркера авто-рассылок: {e}")
            await asyncio.sleep(10)


# --- Добавление и список дочерних ботов ---
@router.callback_query(F.data == "add_child_bot")
async def cb_add_child_bot(call: CallbackQuery, state: FSMContext):
    if not await is_admin(call.from_user.id):
        return
    await call.message.answer("Отправьте API-токен нового бота от @BotFather (в формате 123456:ABC...):")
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

    new_bot = Bot(token=token)
    try:
        me = await new_bot.get_me()
        uname = me.username or ""
        bot_usernames[token] = uname
        await new_bot.delete_webhook(drop_pending_updates=False)
    except Exception as e:
        await new_bot.session.close()
        return False, f"Telegram отклонил токен: {e}"

    running_bots[token] = new_bot
    allowed_updates = ["message", "callback_query", "my_chat_member", "chat_join_request", "chat_member"]
    task = asyncio.create_task(run_bot_polling(dp, new_bot, allowed_updates))
    polling_tasks[token] = task
    return True, uname


@router.message(AdminStates.waiting_child_token)
async def process_child_token(message: Message, state: FSMContext):
    if not message.text:
        await message.answer("❌ Отправьте текстовый токен.")
        return
    if active_dp is None:
        await message.answer("❌ Диспетчер еще не инициализирован.")
        return

    token = message.text.strip()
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
async def cb_list_child_bots(call: CallbackQuery):
    if not await is_admin(call.from_user.id):
        return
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
            await dp.start_polling(bot, allowed_updates=allowed_updates, handle_signals=False)
            break
        except asyncio.CancelledError:
            break
        except Exception as e:
            logging.error(f"Ошибка поллинга бота {bot.id}: {e}. Повтор через 5 сек...")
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
        logging.error("Не задан корректный MAIN_BOT_TOKEN.")
        return

    loop = asyncio.get_running_loop()
    _install_signal_handlers(loop)

    await init_db()
    dp = Dispatcher()
    dp.include_router(router)
    active_dp = dp

    allowed_updates = ["message", "callback_query", "my_chat_member", "chat_join_request", "chat_member"]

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
                    logging.error(f"Не удалось запустить сохраненного бота {token[:10]}...: {c_info}")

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
