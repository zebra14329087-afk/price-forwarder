"""
Пересыльщик свежих прайсов поставщиков боту-парсеру.

Как устроено:
  • Бот-пульт (создаётся в @BotFather) — с ним вы общаетесь кнопками.
  • Ваш аккаунт Telegram (юзербот) — читает чаты из папки и пересылает
    сообщения боту-парсеру. Пересылка идёт от вашего имени, поэтому у
    парсера сохраняется пометка «Переслано от <поставщик>».

Кнопки бота-пульта:
  📦 Переслать свежие   – сообщения, отправленные или изменённые сегодня
                          (повторно за день не шлёт, но если прайс снова
                          изменили — перешлёт новую версию)
  👀 Проверить          – показать, что будет переслано, ничего не отправляя
  🔁 Переслать всё заново – всё сегодняшнее, даже уже отправленное
  🧹 Сбросить память   – забыть, что уже переслано сегодня; следующее
                          «📦 Переслать свежие» отправит всё сегодняшнее
  ⭐ Особые каналы      – каналы, из которых при КАЖДОМ нажатии пересылается
                          вся история целиком (например, прайс друзей)
  📁 Выбрать папку      – выбрать папку Telegram с чатами поставщиков
  ℹ️ Статус             – текущие настройки и последний запуск

Запуск:
  python price_forwarder.py --login   # первый вход в аккаунт (телефон + код)
  python price_forwarder.py           # обычная работа
"""

import asyncio
import json
import logging
import os
import sys
from datetime import datetime, time, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from telethon import Button, TelegramClient, events, functions, types, utils
from telethon.errors import ChatForwardsRestrictedError, FloodWaitError

BASE_DIR = Path(__file__).resolve().parent


# ======================= настройки =======================
def load_env(path: Path) -> None:
    """Простейший загрузчик .env (KEY=VALUE)."""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


load_env(BASE_DIR / ".env")

API_ID = int(os.environ["API_ID"])
API_HASH = os.environ["API_HASH"]
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")          # токен бота-пульта из @BotFather
PARSER_BOT = os.environ["PARSER_BOT"]                # @username бота-парсера
TZ = ZoneInfo(os.environ.get("TIMEZONE", "Europe/Moscow"))
SCAN_LIMIT = int(os.environ.get("SCAN_LIMIT", "300"))
FORWARD_DELAY = float(os.environ.get("FORWARD_DELAY", "1.5"))

SETTINGS_FILE = BASE_DIR / "settings.json"     # выбранная папка, последний запуск
STATE_FILE = BASE_DIR / "sent_today.json"      # что уже переслано сегодня

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("prices")

user = TelegramClient(str(BASE_DIR / "user"), API_ID, API_HASH)     # ваш аккаунт
bot = TelegramClient(str(BASE_DIR / "bot"), API_ID, API_HASH)       # бот-пульт
run_lock = asyncio.Lock()
OWNER_ID = None  # id вашего аккаунта; бот отвечает только вам


def load_json(path: Path, default):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (FileNotFoundError, ValueError):
        return default


def save_json(path: Path, data) -> None:
    path.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")


def settings() -> dict:
    return load_json(SETTINGS_FILE, {})


def update_settings(**kw) -> None:
    s = settings()
    s.update(kw)
    save_json(SETTINGS_FILE, s)


# ======================= папки =======================
async def list_folders():
    """[(id, название, [peers])] — все пользовательские папки."""
    res = await user(functions.messages.GetDialogFiltersRequest())
    out = []
    for f in getattr(res, "filters", res):
        if not hasattr(f, "include_peers"):
            continue  # системная «Все чаты»
        title = f.title if isinstance(f.title, str) else getattr(f.title, "text", "")
        peers = list(getattr(f, "pinned_peers", [])) + list(f.include_peers)
        out.append((f.id, title, peers))
    return out


async def current_folder():
    s = settings()
    if "folder_id" not in s:
        raise RuntimeError("Папка не выбрана. Нажмите «📁 Выбрать папку».")
    for fid, title, peers in await list_folders():
        if fid == s["folder_id"]:
            if title != s.get("folder_title"):
                update_settings(folder_title=title)  # папку переименовали
            return title, peers
    raise RuntimeError("Выбранная папка больше не существует. Нажмите «📁 Выбрать папку».")


# ======================= поиск свежих сообщений =======================
def msg_key(chat_id: int, m) -> str:
    # Время правки входит в ключ: изменённый ещё раз прайс уйдёт повторно.
    return f"{chat_id}:{m.id}:{int((m.edit_date or m.date).timestamp())}"


def is_text_message(m) -> bool:
    return m is not None and m.action is None and bool(m.message)


async def all_messages(entity):
    """Вся история чата, от старых к новым (для «особых» каналов)."""
    return [m async for m in user.iter_messages(entity, reverse=True) if is_text_message(m)]


async def fresh_messages(entity, day_start_utc: datetime):
    found = {}

    def is_fresh(m) -> bool:
        if not is_text_message(m):
            return False  # служебные и сообщения без текста пропускаем
        if m.date >= day_start_utc:
            return True
        return bool(m.edit_date and m.edit_date >= day_start_utc)

    async for m in user.iter_messages(entity, limit=SCAN_LIMIT):
        if is_fresh(m):
            found[m.id] = m
    try:  # закреплённые — прайс часто держат в закрепе и правят его
        async for m in user.iter_messages(entity, filter=types.InputMessagesFilterPinned(), limit=20):
            if is_fresh(m):
                found[m.id] = m
    except Exception as e:
        log.debug("pinned: %s", e)
    return sorted(found.values(), key=lambda m: m.id)


async def forward_batch(target, entity, title: str, msgs) -> int:
    try:
        await user.forward_messages(target, msgs, from_peer=entity)
        return len(msgs)
    except FloodWaitError as e:
        log.warning("FloodWait %s сек", e.seconds)
        await asyncio.sleep(e.seconds + 1)
        return await forward_batch(target, entity, title, msgs)
    except ChatForwardsRestrictedError:
        # В чате запрещена пересылка: копируем текст, подписывая поставщика,
        # т.к. пометки «Переслано от» в этом случае не будет.
        log.warning("«%s»: пересылка запрещена, копирую текстом", title)
        for m in msgs:
            await user.send_message(target, f"Переслано от: {title}\n\n{m.message}")
            await asyncio.sleep(FORWARD_DELAY)
        return len(msgs)


async def run(mode: str, progress=None) -> str:
    """mode: 'fresh' — новое за сегодня, 'all' — всё сегодняшнее, 'check' — только показать."""
    now = datetime.now(TZ)
    today = now.date().isoformat()
    day_start_utc = datetime.combine(now.date(), time.min, tzinfo=TZ).astimezone(timezone.utc)

    state = load_json(STATE_FILE, {})
    sent = set(state.get("keys", [])) if state.get("date") == today else set()
    skip_sent = mode != "all"

    folder_title, peers = await current_folder()
    special = set(settings().get("special", []))
    target = await user.get_input_entity(PARSER_BOT)

    total, lines, restricted = 0, [], []
    for i, peer in enumerate(peers, 1):
        try:
            entity = await user.get_entity(peer)
        except Exception as e:
            log.warning("Не удалось открыть чат %s: %s", peer, e)
            continue
        title = utils.get_display_name(entity) or str(entity.id)
        chat_id = utils.get_peer_id(entity)
        if progress:
            await progress(f"🔄 {i}/{len(peers)}: {title}")

        is_special = chat_id in special
        if is_special:
            msgs = await all_messages(entity)   # особый канал: всё целиком, каждый раз
        else:
            msgs = await fresh_messages(entity, day_start_utc)
            if skip_sent:
                msgs = [m for m in msgs if msg_key(chat_id, m) not in sent]
        if not msgs:
            continue
        if getattr(entity, "noforwards", False):
            restricted.append(title)

        if mode != "check":
            for j in range(0, len(msgs), 100):
                batch = msgs[j:j + 100]
                await forward_batch(target, entity, title, batch)
                sent.update(msg_key(chat_id, m) for m in batch)
                save_json(STATE_FILE, {"date": today, "keys": sorted(sent)})
                await asyncio.sleep(FORWARD_DELAY)

        total += len(msgs)
        lines.append(f"• {'⭐ ' if is_special else ''}{title}: {len(msgs)}")

    verb = "Будет переслано" if mode == "check" else "Переслано"
    text = f"📁 {folder_title} · {now:%d.%m %H:%M}\n{verb} сообщений: {total}"
    if lines:
        text += "\n\n" + "\n".join(lines)
    else:
        text += "\n\nСвежих прайсов нет." + ("" if mode == "all" else
                                             " (Уже отправленные сегодня не повторяются — «🔁 Переслать всё заново».)")
    if special:
        text += "\n\n⭐ — особый канал, пересылается вся история целиком"
    if restricted:
        text += ("\n\n⚠️ В этих чатах запрещена пересылка, текст отправлен копией "
                 "с подписью «Переслано от: …»: " + ", ".join(restricted))
    if mode != "check":
        update_settings(last_run=f"{now:%d.%m %H:%M}, переслано {total}")
    return text


# ======================= бот-пульт =======================
BTN_FRESH = "📦 Переслать свежие"
BTN_CHECK = "👀 Проверить"
BTN_ALL = "🔁 Переслать всё заново"
BTN_FOLDER = "📁 Выбрать папку"
BTN_STATUS = "ℹ️ Статус"
BTN_SPECIAL = "⭐ Особые каналы"
BTN_RESET = "🧹 Сбросить память"

KEYBOARD = [
    [Button.text(BTN_FRESH, resize=True)],
    [Button.text(BTN_CHECK), Button.text(BTN_ALL)],
    [Button.text(BTN_FOLDER), Button.text(BTN_SPECIAL)],
    [Button.text(BTN_RESET), Button.text(BTN_STATUS)],
]


def owner_only(handler):
    async def wrapper(event):
        if event.sender_id != OWNER_ID:
            return  # чужим не отвечаем
        await handler(event)
    return wrapper


@bot.on(events.NewMessage(pattern=r"^/start"))
@owner_only
async def on_start(event):
    await event.respond(
        "Привет! Я пересылаю свежие прайсы поставщиков боту-парсеру.\n\n"
        f"{BTN_FRESH} — отправить то, что поставщики выложили или изменили сегодня\n"
        f"{BTN_CHECK} — показать, что будет отправлено, ничего не отправляя\n"
        f"{BTN_ALL} — отправить всё сегодняшнее, даже то, что уже отправлял\n"
        f"{BTN_FOLDER} — выбрать папку с чатами поставщиков\n"
        f"{BTN_SPECIAL} — каналы, из которых каждый раз пересылается вся история\n"
        f"{BTN_RESET} — забыть, что уже переслано сегодня\n"
        f"{BTN_STATUS} — текущие настройки",
        buttons=KEYBOARD,
    )
    if "folder_id" not in settings():
        await send_folder_choice(event)


async def send_folder_choice(event):
    folders = await list_folders()
    if not folders:
        await event.respond("У вас нет папок в Telegram. Создайте папку с чатами поставщиков и нажмите кнопку ещё раз.")
        return
    rows = [[Button.inline(f"{title} ({len(peers)} чатов)", data=f"folder:{fid}".encode())]
            for fid, title, peers in folders]
    await event.respond("Выберите папку с прайсами поставщиков:", buttons=rows)


async def special_menu():
    """Текст и кнопки со всеми чатами папки; ⭐ — особые."""
    _, peers = await current_folder()
    special = set(settings().get("special", []))
    rows = []
    for peer in peers:
        try:
            entity = await user.get_entity(peer)
        except Exception:
            continue
        cid = utils.get_peer_id(entity)
        title = utils.get_display_name(entity) or str(cid)
        mark = "⭐" if cid in special else "▫️"
        rows.append([Button.inline(f"{mark} {title}"[:60], data=f"sp:{cid}".encode())])
    rows.append([Button.inline("✅ Готово", data=b"sp:done")])
    text = ("Нажмите на канал, чтобы отметить его ⭐ или снять отметку.\n\n"
            "Из каналов со ⭐ при каждом нажатии «📦 Переслать свежие» и "
            "«🔁 Переслать всё заново» пересылается ВСЯ история целиком.")
    return text, rows


@bot.on(events.CallbackQuery(pattern=rb"^sp:(-?\d+|done)$"))
@owner_only
async def on_special_toggle(event):
    arg = event.pattern_match.group(1).decode()
    if arg == "done":
        n = len(settings().get("special", []))
        await event.edit(f"⭐ Особых каналов: {n}")
        return
    cid = int(arg)
    special = settings().get("special", [])
    if cid in special:
        special.remove(cid)
    else:
        special.append(cid)
    update_settings(special=special)
    text, rows = await special_menu()
    await event.edit(text, buttons=rows)


def sent_today_count() -> int:
    state = load_json(STATE_FILE, {})
    if state.get("date") != datetime.now(TZ).date().isoformat():
        return 0
    return len(state.get("keys", []))


@bot.on(events.CallbackQuery(pattern=rb"^reset:(yes|no)$"))
@owner_only
async def on_reset(event):
    if event.pattern_match.group(1) == b"yes":
        STATE_FILE.unlink(missing_ok=True)
        await event.edit("🧹 Память сброшена. Следующее «📦 Переслать свежие» "
                         "отправит все сегодняшние сообщения заново.")
    else:
        await event.edit("Отменено, память не тронута.")


@bot.on(events.CallbackQuery(pattern=rb"^folder:(\d+)$"))
@owner_only
async def on_folder_chosen(event):
    fid = int(event.pattern_match.group(1))
    for f_id, title, peers in await list_folders():
        if f_id == fid:
            update_settings(folder_id=fid, folder_title=title)
            await event.edit(f"✅ Папка «{title}» выбрана ({len(peers)} чатов).")
            return
    await event.answer("Папка не найдена", alert=True)


@bot.on(events.NewMessage())
@owner_only
async def on_button(event):
    text = (event.raw_text or "").strip()
    if text == BTN_FOLDER:
        await send_folder_choice(event)
    elif text == BTN_RESET:
        await event.respond(
            f"Сегодня уже переслано сообщений: {sent_today_count()}.\n"
            "Сбросить память? Тогда при следующем «📦 Переслать свежие» "
            "бот снова отправит ВСЕ сегодняшние сообщения.",
            buttons=[[Button.inline("✅ Да, сбросить", data=b"reset:yes"),
                      Button.inline("❌ Отмена", data=b"reset:no")]],
        )
    elif text == BTN_SPECIAL:
        try:
            menu_text, rows = await special_menu()
        except RuntimeError as e:
            await event.respond(f"❌ {e}")
            return
        await event.respond(menu_text, buttons=rows)
    elif text == BTN_STATUS:
        s = settings()
        await event.respond(
            f"📁 Папка: {s.get('folder_title', 'не выбрана')}\n"
            f"⭐ Особых каналов: {len(s.get('special', []))}\n"
            f"🤖 Бот-парсер: {PARSER_BOT}\n"
            f"🕒 Последний запуск: {s.get('last_run', 'ещё не было')}\n"
            f"Часовой пояс: {TZ.key}",
            buttons=KEYBOARD,
        )
    elif text in (BTN_FRESH, BTN_CHECK, BTN_ALL):
        mode = {BTN_FRESH: "fresh", BTN_CHECK: "check", BTN_ALL: "all"}[text]
        if run_lock.locked():
            await event.respond("⏳ Уже выполняется, подождите…")
            return
        async with run_lock:
            status = await event.respond("🔄 Начинаю…")

            async def progress(t):
                try:
                    await status.edit(t)
                except Exception:
                    pass

            try:
                result = await run(mode, progress)
            except Exception as e:
                log.exception("Ошибка")
                result = f"❌ {e}"
            await status.delete()
            await event.respond(result, buttons=KEYBOARD)


# ======================= запуск =======================
async def main():
    global OWNER_ID
    await user.start()  # при первом запуске спросит телефон и код
    me = await user.get_me()
    OWNER_ID = me.id
    if "--login" in sys.argv:
        print(f"Вход выполнен: {utils.get_display_name(me)}")
        return
    if not BOT_TOKEN:
        sys.exit("В .env не указан BOT_TOKEN (токен бота-пульта из @BotFather)")
    await bot.start(bot_token=BOT_TOKEN)
    b = await bot.get_me()
    log.info("Готово. Откройте @%s и нажмите /start", b.username)
    await asyncio.gather(user.run_until_disconnected(), bot.run_until_disconnected())


if __name__ == "__main__":
    asyncio.run(main())
