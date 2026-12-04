"""
Пересыльщик свежих прайсов поставщиков боту-парсеру.

Как устроено:
  • Бот-пульт (создаётся в @BotFather) — с ним вы общаетесь кнопками.
  • Ваш аккаунт Telegram (юзербот) — читает чаты из папки и пересылает
    сообщения боту-парсеру. Пересылка идёт от вашего имени, поэтому у
    парсера сохраняется пометка «Переслано от <поставщик>».

Главное меню — два режима (в каждом только свои кнопки):
  📦 Пересылка прайсов  – пересылка свежих прайсов боту-парсеру
  📣 Рассылка           – рассылка вашего запроса по группам
  ℹ️ Статус, 🔄 Обновить бота

Кнопки режимов:
  📦 Переслать свежие   – сообщения, отправленные или изменённые сегодня
                          (повторно за день не шлёт, но если прайс снова
                          изменили — перешлёт новую версию). Команды вроде
                          /start и сообщения ботов не пересылаются
  👀 Проверить          – показать, что будет переслано, ничего не отправляя
  🧹 Сбросить память   – забыть, что уже переслано сегодня; следующее
                          «📦 Переслать свежие» отправит всё сегодняшнее
  🚫 Исключения        – каналы, которые НЕ пересылаются вообще
  📊 Отчёт за день      – CSV-файлы со всем, что переслано за сегодня
                          (после каждой пересылки такие файлы приходят сами)
  📣 Рассылка          – отправить ваш текст или фото с подписью во все группы
                          отдельной папки (с паузой ~3 сек между чатами);
                          группы можно временно исключить из рассылки
                          После рассылки все личные сообщения вам (в течение
                          RESPONSE_DM_MINUTES минут) пересылаются в бота-пульта
  ⭐ Особые каналы      – каналы, из которых при КАЖДОМ нажатии пересылается
                          вся история целиком (например, прайс друзей)
  📁 Выбрать папку      – выбрать папку Telegram с чатами поставщиков
  ℹ️ Статус             – текущие настройки и последний запуск
  🔄 Обновить бота      – скачать новую версию с GitHub и перезапуститься
  🛡 Защита сервера     – в «Статусе»: включить fail2ban (блокировка подбора
                          пароля) и автообновления безопасности

Бот сам сообщает о сбоях: о перезапуске программы и о том, что вход в
аккаунт слетел (тогда нужно войти заново — бот пришлёт инструкцию).

Запуск:
  python price_forwarder.py --login   # первый вход в аккаунт (телефон + код)
  python price_forwarder.py           # обычная работа
  python price_forwarder.py --selftest  # проверка, что файл запускается (для обновления)
"""

import asyncio
import csv
import hashlib
import io
import json
import logging
import os
import random
import re
import shutil
import subprocess
import sys
import tempfile
import urllib.request
from datetime import datetime, time, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from telethon import Button, TelegramClient, events, functions, types, utils
from telethon.errors import (
    ChannelPrivateError, ChatAdminRequiredError, ChatForwardsRestrictedError,
    ChatRestrictedError, ChatSendPlainForbiddenError, ChatWriteForbiddenError,
    FloodWaitError, PeerFloodError, SlowModeWaitError, UserBannedInChannelError,
)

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
# Рассылка: случайная пауза между чатами и лимит рассылок в день (защита аккаунта)
BC_DELAY_MIN = float(os.environ.get("BROADCAST_DELAY_MIN", "2"))
BC_DELAY_MAX = float(os.environ.get("BROADCAST_DELAY_MAX", "3"))
BC_DAILY_LIMIT = int(os.environ.get("BROADCAST_DAILY_LIMIT", "50"))
# Личные сообщения считаются ответом на рассылку, если пришли в течение N минут после неё
RESPONSE_DM_MINUTES = float(os.environ.get("RESPONSE_DM_MINUTES", "3"))
# Откуда брать обновления (кнопка «🔄 Обновить бота»)
UPDATE_REPO = os.environ.get("UPDATE_REPO", "zebra14329087-afk/price-forwarder")
UPDATE_URL = f"https://raw.githubusercontent.com/{UPDATE_REPO}/main/price_forwarder.py"
SERVER_HINT = os.environ.get("SERVER_HINT", "root@IP_СЕРВЕРА")

SETTINGS_FILE = BASE_DIR / "settings.json"     # выбранная папка, последний запуск
STATE_FILE = BASE_DIR / "sent_today.json"      # что уже переслано сегодня
BC_STATE_FILE = BASE_DIR / "broadcast_today.json"  # сколько рассылок сделано сегодня
BC_LOG_FILE = BASE_DIR / "broadcasts.json"         # недавние рассылки (куда и какие сообщения ушли)
REPORTS_DIR = BASE_DIR / "reports"                 # CSV-отчёты о пересланном (хранятся 30 дней)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("prices")

user = TelegramClient(str(BASE_DIR / "user"), API_ID, API_HASH)     # ваш аккаунт
bot = TelegramClient(str(BASE_DIR / "bot"), API_ID, API_HASH)       # бот-пульт
run_lock = asyncio.Lock()
fwd_stop = {"flag": False}  # кнопка «⛔ Остановить» во время пересылки
OWNER_ID = None      # id вашего аккаунта; бот отвечает только вам
ACCOUNT_OK = True    # False — вход в аккаунт слетел, нужна повторная авторизация
VERSION = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()[:7]

RELOGIN_TEXT = (
    "⛔ Вход в ваш аккаунт Telegram слетел (сессию завершили в «Устройствах» "
    "или Telegram её сбросил). Пересылка и рассылка не работают.\n\n"
    "Как войти заново:\n"
    f"1. Подключитесь к серверу: ssh {SERVER_HINT}\n"
    "2. Выполните по очереди:\n"
    "rm /opt/price_forwarder/user.session\n"
    f"curl -fsSL https://raw.githubusercontent.com/{UPDATE_REPO}/main/install.sh | bash\n"
    "3. Введите телефон и код из Telegram."
)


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


COMMAND_RE = re.compile(r"^/[A-Za-z0-9_]+(@\w+)?(\s|$)")  # /start, /price@some_bot …


def is_command(text: str) -> bool:
    return bool(COMMAND_RE.match((text or "").strip()))


def from_bot(m) -> bool:
    """Сообщение написал бот или оно отправлено через инлайн-бота."""
    return bool(getattr(m, "via_bot_id", None) or getattr(getattr(m, "sender", None), "bot", False))


def is_text_message(m) -> bool:
    """Подходит для пересылки: есть текст, не служебное, не команда (/start и т.п.)
    и не сообщение бота."""
    return (m is not None and m.action is None and bool(m.message)
            and not is_command(m.message) and not from_bot(m))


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


# ======================= отчёты о пересланном (CSV) =======================
# После каждой пересылки бот присылает два файла (открываются в Excel):
#   …_сообщения.csv — одна строка на каждое пересланное сообщение;
#   …_позиции.csv   — каждое сообщение построчно: одна строка = одна позиция.
# Те же строки дописываются в файлы за день — их присылает «📊 Отчёт за день».
MSG_COLUMNS = ["Время пересылки", "Поставщик", "Тип канала", "Новое/изменённое",
               "Опубликовано", "Изменено", "Строк в сообщении", "Ссылка", "Текст сообщения"]
POS_COLUMNS = ["Время пересылки", "Поставщик", "Ссылка на сообщение", "№ строки",
               "Позиция (строка прайса)", "Есть число, похожее на цену"]
PRICE_RE = re.compile(r"\d[\d\s.,]{2,}\d|\d+\s?[кk]\b", re.IGNORECASE)


def tg_link(entity, msg_id: int) -> str:
    if getattr(entity, "username", None):
        return f"https://t.me/{entity.username}/{msg_id}"
    if isinstance(entity, types.Channel):
        return f"https://t.me/c/{entity.id}/{msg_id}"
    return ""  # у старых обычных групп ссылок на сообщения нет


def local_time(dt) -> str:
    return dt.astimezone(TZ).strftime("%d.%m.%Y %H:%M") if dt else ""


def report_rows(sent_at: str, title: str, entity, m, is_special: bool, day_start_utc):
    """(строка для «сообщений», [строки для «позиций»])."""
    link = tg_link(entity, m.id)
    lines = [ln.strip() for ln in (m.message or "").splitlines()]
    lines = [ln for ln in lines if re.search(r"[\w]", ln)]  # без пустых и строк из одних символов
    if m.date >= day_start_utc:
        kind = "новое"
    elif m.edit_date:
        kind = "изменено сегодня"
    else:
        kind = "старое (особый канал)"
    msg_row = [sent_at, title, "⭐ особый" if is_special else "обычный", kind,
               local_time(m.date), local_time(m.edit_date), len(lines), link, m.message]
    pos_rows = [[sent_at, title, link, n, ln, "да" if PRICE_RE.search(ln) else "нет"]
                for n, ln in enumerate(lines, 1)]
    return msg_row, pos_rows


def write_csv(path: Path, columns, rows, append: bool = False) -> None:
    """CSV для Excel: UTF-8 с BOM и разделитель «;» — русские буквы открываются без настроек."""
    new = not (append and path.exists())
    with open(path, "a" if append else "w", encoding="utf-8-sig" if new else "utf-8", newline="") as f:
        w = csv.writer(f, delimiter=";")
        if new:
            w.writerow(columns)
        w.writerows(rows)


def save_reports(now: datetime, msg_rows, pos_rows):
    """Пишет файлы этой пересылки и дописывает дневные. Возвращает пути файлов пересылки."""
    REPORTS_DIR.mkdir(exist_ok=True)
    border = now.timestamp() - 30 * 86400  # старше 30 дней — удаляем
    for f in REPORTS_DIR.glob("*.csv"):
        if f.stat().st_mtime < border:
            f.unlink(missing_ok=True)
    stamp = now.strftime("%Y-%m-%d_%H-%M-%S")
    run_msgs = REPORTS_DIR / f"пересылка_{stamp}_сообщения.csv"
    run_pos = REPORTS_DIR / f"пересылка_{stamp}_позиции.csv"
    write_csv(run_msgs, MSG_COLUMNS, msg_rows)
    write_csv(run_pos, POS_COLUMNS, pos_rows)
    day = now.date().isoformat()
    write_csv(REPORTS_DIR / f"день_{day}_сообщения.csv", MSG_COLUMNS, msg_rows, append=True)
    write_csv(REPORTS_DIR / f"день_{day}_позиции.csv", POS_COLUMNS, pos_rows, append=True)
    return [run_msgs, run_pos]


def day_reports():
    day = datetime.now(TZ).date().isoformat()
    files = [REPORTS_DIR / f"день_{day}_сообщения.csv", REPORTS_DIR / f"день_{day}_позиции.csv"]
    return [f for f in files if f.exists()]



async def run(mode: str, progress=None, report_files=None) -> str:
    """mode: 'fresh' — переслать новое за сегодня, 'check' — только показать.
    report_files — список, куда добавляются пути CSV-отчётов этой пересылки."""
    if report_files is None:
        report_files = []
    now = datetime.now(TZ)
    today = now.date().isoformat()
    day_start_utc = datetime.combine(now.date(), time.min, tzinfo=TZ).astimezone(timezone.utc)

    state = load_json(STATE_FILE, {})
    sent = set(state.get("keys", [])) if state.get("date") == today else set()

    folder_title, peers = await current_folder()
    special = set(settings().get("special", []))
    excluded = set(settings().get("excluded", []))
    target = await user.get_input_entity(PARSER_BOT)

    total, lines, restricted, stale = 0, [], [], []
    msg_rows, pos_rows = [], []
    sent_at = now.strftime("%d.%m.%Y %H:%M")
    stopped = False
    for i, peer in enumerate(peers, 1):
        if fwd_stop["flag"]:
            stopped = True
            break
        try:
            entity = await user.get_entity(peer)
        except Exception as e:
            log.warning("Не удалось открыть чат %s: %s", peer, e)
            continue
        title = utils.get_display_name(entity) or str(entity.id)
        chat_id = utils.get_peer_id(entity)
        if chat_id in excluded:
            continue  # канал в исключениях
        if progress:
            await progress(f"🔄 {i}/{len(peers)}: {title}")

        is_special = chat_id in special
        if is_special:
            msgs = await all_messages(entity)   # особый канал: всё целиком, каждый раз
        else:
            msgs = await fresh_messages(entity, day_start_utc)
            if not msgs:
                stale.append(title)  # сегодня поставщик ничего не выкладывал и не менял
            msgs = [m for m in msgs if msg_key(chat_id, m) not in sent]
        if not msgs:
            continue
        if getattr(entity, "noforwards", False):
            restricted.append(title)

        done = len(msgs)
        if mode != "check":
            done = 0
            for j in range(0, len(msgs), 100):
                if fwd_stop["flag"]:
                    stopped = True
                    break
                batch = msgs[j:j + 100]
                await forward_batch(target, entity, title, batch)
                done += len(batch)
                for m in batch:
                    mr, pr = report_rows(sent_at, title, entity, m, is_special, day_start_utc)
                    msg_rows.append(mr)
                    pos_rows.extend(pr)
                sent.update(msg_key(chat_id, m) for m in batch)
                save_json(STATE_FILE, {"date": today, "keys": sorted(sent)})
                await asyncio.sleep(FORWARD_DELAY)

        if done:
            total += done
            lines.append(f"• {'⭐ ' if is_special else ''}{title}: {done}")
        if stopped:
            break

    verb = "Будет переслано" if mode == "check" else "Переслано"
    text = f"📁 {folder_title} · {now:%d.%m %H:%M}\n{verb} сообщений: {total}"
    if stopped:
        text = ("⛔ Остановлено вами. Пройдены не все чаты — оставшееся уйдёт "
                "при следующем «📦 Переслать свежие».\n\n" + text)
    if lines:
        text += "\n\n" + "\n".join(lines)
    else:
        text += ("\n\nСвежих прайсов нет. (Уже отправленные сегодня не повторяются — "
                 "чтобы отправить их снова, нажмите «🧹 Сбросить память».)")
    if stale:
        text += f"\n\n💤 Сегодня без обновлений ({len(stale)}): " + ", ".join(stale)
    if special:
        text += "\n\n⭐ — особый канал, пересылается вся история целиком"
    if excluded:
        text += f"\n🚫 Исключено из пересылки каналов: {len(excluded)}"
    if restricted:
        text += ("\n\n⚠️ В этих чатах запрещена пересылка, текст отправлен копией "
                 "с подписью «Переслано от: …»: " + ", ".join(restricted))
    if mode != "check":
        update_settings(last_run=f"{now:%d.%m %H:%M}, переслано {total}")
        if msg_rows:
            try:
                report_files.extend(save_reports(now, msg_rows, pos_rows))
                text += f"\n\n📊 Отчёт: сообщений {len(msg_rows)}, позиций {len(pos_rows)} — файлы ниже."
            except Exception:
                log.exception("Не удалось сохранить отчёт")
    return text


# ======================= бот-пульт =======================
BTN_FRESH = "📦 Переслать свежие"
BTN_CHECK = "👀 Проверить"
BTN_FOLDER = "📁 Выбрать папку"
BTN_STATUS = "ℹ️ Статус"
BTN_SPECIAL = "⭐ Особые каналы"
BTN_RESET = "🧹 Сбросить память"
BTN_EXCLUDE = "🚫 Исключения"
BTN_UPDATE = "🔄 Обновить бота"
# режимы
BTN_MODE_FWD = "📦 Пересылка прайсов"
BTN_MODE_BC = "📣 Рассылка"
BTN_BACK = "⬅️ Главное меню"
# кнопки режима рассылки
BTN_BC_NEW = "✍️ Новая рассылка"
BTN_BC_EXCLUDE = "🚫 Исключить группы"
BTN_BC_FOLDER = "📁 Папка рассылки"
BTN_REPORT = "📊 Отчёт за день"

MAIN_KB = [
    [Button.text(BTN_MODE_FWD, resize=True), Button.text(BTN_MODE_BC)],
    [Button.text(BTN_STATUS), Button.text(BTN_UPDATE)],
]
FWD_KB = [
    [Button.text(BTN_FRESH, resize=True)],
    [Button.text(BTN_CHECK), Button.text(BTN_RESET)],
    [Button.text(BTN_FOLDER), Button.text(BTN_SPECIAL)],
    [Button.text(BTN_EXCLUDE), Button.text(BTN_REPORT)],
    [Button.text(BTN_BACK)],
]
BC_KB = [
    [Button.text(BTN_BC_NEW, resize=True)],
    [Button.text(BTN_BC_EXCLUDE), Button.text(BTN_BC_FOLDER)],
    [Button.text(BTN_BACK)],
]
ui = {"mode": "main"}  # текущий режим: main / fwd / bc


def kb():
    """Клавиатура текущего режима."""
    return {"fwd": FWD_KB, "bc": BC_KB}.get(ui["mode"], MAIN_KB)


ALL_BUTTONS = {BTN_FRESH, BTN_CHECK, BTN_FOLDER, BTN_STATUS, BTN_SPECIAL, BTN_RESET,
               BTN_EXCLUDE, BTN_UPDATE, BTN_MODE_FWD, BTN_MODE_BC, BTN_BACK,
               BTN_BC_NEW, BTN_BC_EXCLUDE, BTN_BC_FOLDER, BTN_REPORT}


def owner_only(handler):
    async def wrapper(event):
        if OWNER_ID is None or event.sender_id != OWNER_ID:
            return  # чужим не отвечаем
        if not ACCOUNT_OK:
            await event.respond(RELOGIN_TEXT)
            return
        try:
            await handler(event)
        except Exception as e:
            log.exception("Ошибка обработчика")
            try:
                await event.respond(f"❌ Ошибка: {e}", buttons=kb())
            except Exception:
                pass
    return wrapper


@bot.on(events.NewMessage(pattern=r"^/start"))
@owner_only
async def on_start(event):
    await show_main(event)


async def show_main(event):
    ui["mode"] = "main"
    bc["awaiting"] = False
    await event.respond(
        "🏠 Главное меню — выберите режим:\n\n"
        f"{BTN_MODE_FWD} — пересылка свежих прайсов поставщиков боту-парсеру\n"
        f"{BTN_MODE_BC} — рассылка вашего запроса по группам и сбор откликов из лички\n\n"
        f"{BTN_STATUS} — текущие настройки\n"
        f"{BTN_UPDATE} — установить новую версию бота с GitHub",
        buttons=kb(),
    )


async def show_fwd(event):
    ui["mode"] = "fwd"
    bc["awaiting"] = False
    await event.respond(
        f"📦 РЕЖИМ: ПЕРЕСЫЛКА ПРАЙСОВ\nПапка: {settings().get('folder_title', 'не выбрана')}\n\n"
        f"{BTN_FRESH} — отправить парсеру то, что поставщики выложили или изменили сегодня\n"
        f"{BTN_CHECK} — показать, что будет отправлено, ничего не отправляя\n"
        f"{BTN_RESET} — забыть, что уже переслано сегодня\n"
        f"{BTN_FOLDER} — папка с чатами поставщиков\n"
        f"{BTN_SPECIAL} — каналы, из которых каждый раз пересылается вся история\n"
        f"{BTN_EXCLUDE} — каналы, которые не пересылаются вообще\n"
        f"{BTN_REPORT} — таблицы (CSV для Excel) со всем, что переслано за сегодня",
        buttons=kb(),
    )
    if "folder_id" not in settings():
        await send_folder_choice(event)


async def show_bc(event):
    ui["mode"] = "bc"
    await event.respond(
        f"📣 РЕЖИМ: РАССЫЛКА\nПапка: {settings().get('bc_folder_title', 'не выбрана')} · "
        f"рассылок сегодня: {bc_today_count()} из {BC_DAILY_LIMIT}\n\n"
        f"{BTN_BC_NEW} — разослать запрос (текст или фото с подписью) по группам папки\n"
        f"{BTN_BC_EXCLUDE} — группы, куда сейчас не отправлять\n"
        f"{BTN_BC_FOLDER} — выбрать папку с группами\n\n"
        f"После рассылки личные сообщения-отклики (первые {RESPONSE_DM_MINUTES:g} мин) "
        "я пересылаю сюда.",
        buttons=kb(),
    )
    await bc_start(event)  # сразу предлагаем прислать текст


async def send_folder_choice(event):
    folders = await list_folders()
    if not folders:
        await event.respond("У вас нет папок в Telegram. Создайте папку с чатами поставщиков и нажмите кнопку ещё раз.")
        return
    rows = [[Button.inline(f"{title} ({len(peers)} чатов)", data=f"folder:{fid}".encode())]
            for fid, title, peers in folders]
    await event.respond("Выберите папку с прайсами поставщиков:", buttons=rows)


# Списки каналов: «особые» (⭐ вся история каждый раз) и «исключения» (🚫 не пересылать).
LISTS = {
    "special": ("⭐", "Особые каналы",
                "Из каналов со ⭐ при каждом нажатии «📦 Переслать свежие» "
                "пересылается ВСЯ история целиком."),
    "excluded": ("🚫", "Исключения",
                 "Каналы с 🚫 не пересылаются вообще, даже если там есть свежие сообщения."),
    "bcex": ("🚫", "Исключения рассылки",
             "В группы с 🚫 рассылка не отправляется. Сама папка в Telegram не меняется."),
}
OTHER = {"special": "excluded", "excluded": "special"}  # взаимоисключающие списки


async def channel_menu(kind: str):
    """Текст и кнопки со всеми чатами папки; отмеченные — со значком списка."""
    icon, name, about = LISTS[kind]
    _, peers = await (bc_folder() if kind == "bcex" else current_folder())
    s = settings()
    marked = set(s.get(kind, []))
    other = set(s.get(OTHER[kind], [])) if kind in OTHER else set()
    other_icon = LISTS[OTHER[kind]][0] if kind in OTHER else ""
    rows = []
    for peer in peers:
        try:
            entity = await user.get_entity(peer)
        except Exception:
            continue
        cid = utils.get_peer_id(entity)
        title = utils.get_display_name(entity) or str(cid)
        mark = icon if cid in marked else (other_icon if cid in other else "▫️")
        rows.append([Button.inline(f"{mark} {title}"[:60], data=f"ch:{kind}:{cid}".encode())])
    rows.append([Button.inline("✅ Готово", data=f"ch:{kind}:done".encode())])
    text = f"{icon} {name}\nНажмите на канал, чтобы отметить его {icon} или снять отметку.\n\n{about}"
    return text, rows


@bot.on(events.CallbackQuery(pattern=rb"^ch:(special|excluded|bcex):(-?\d+|done)$"))
@owner_only
async def on_channel_toggle(event):
    kind = event.pattern_match.group(1).decode()
    arg = event.pattern_match.group(2).decode()
    icon, name, _ = LISTS[kind]
    s = settings()
    if arg == "done":
        await event.edit(f"{icon} {name}: {len(s.get(kind, []))}")
        return
    cid = int(arg)
    marked = s.get(kind, [])
    other = s.get(OTHER[kind], []) if kind in OTHER else []
    if cid in marked:
        marked.remove(cid)
    else:
        marked.append(cid)
        if cid in other:
            other.remove(cid)  # канал не может быть одновременно особым и исключённым
    changes = {kind: marked}
    if kind in OTHER:
        changes[OTHER[kind]] = other
    update_settings(**changes)
    text, rows = await channel_menu(kind)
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


@bot.on(events.CallbackQuery(pattern=rb"^fwd:stop$"))
@owner_only
async def on_fwd_stop(event):
    if not run_lock.locked():
        await event.answer("Пересылка уже завершена.")
        return
    fwd_stop["flag"] = True
    await event.answer("Останавливаю после текущего чата…")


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
    if event.message.fwd_from:
        return  # пересланные сюда личные сообщения — не команды и не текст рассылки
    text = (event.raw_text or "").strip()
    is_command = text in ALL_BUTTONS or text.startswith("/")
    if bc["awaiting"] and not is_command and (text or event.message.media):
        await bc_got_text(event)
        return
    if text in ALL_BUTTONS:
        bc["awaiting"] = False  # нажали другую кнопку — ввод текста рассылки отменён
    if text == BTN_MODE_FWD:
        await show_fwd(event)
    elif text == BTN_MODE_BC:
        await show_bc(event)
    elif text == BTN_BACK:
        await show_main(event)
    elif text == BTN_BC_NEW:
        ui["mode"] = "bc"
        await bc_start(event)
    elif text == BTN_BC_EXCLUDE:
        ui["mode"] = "bc"
        menu_text, rows = await channel_menu("bcex")
        await event.respond(menu_text, buttons=rows)
    elif text == BTN_BC_FOLDER:
        ui["mode"] = "bc"
        await bc_choose_folder(event)
    elif text == BTN_UPDATE:
        await update_check(event)
    elif text == BTN_FOLDER:
        ui["mode"] = "fwd"
        await send_folder_choice(event)
    elif text == BTN_REPORT:
        ui["mode"] = "fwd"
        files = day_reports()
        if not files:
            await event.respond("📊 Сегодня ещё ничего не пересылалось — отчёта нет.", buttons=kb())
        else:
            await event.respond("📊 Всё, что переслано за сегодня (открываются в Excel):", buttons=kb())
            for f in files:
                await event.respond(file=str(f), force_document=True)
    elif text == BTN_RESET:
        ui["mode"] = "fwd"
        await event.respond(
            f"Сегодня уже переслано сообщений: {sent_today_count()}.\n"
            "Сбросить память? Тогда при следующем «📦 Переслать свежие» "
            "бот снова отправит ВСЕ сегодняшние сообщения.",
            buttons=[[Button.inline("✅ Да, сбросить", data=b"reset:yes"),
                      Button.inline("❌ Отмена", data=b"reset:no")]],
        )
    elif text in (BTN_SPECIAL, BTN_EXCLUDE):
        ui["mode"] = "fwd"
        try:
            menu_text, rows = await channel_menu("special" if text == BTN_SPECIAL else "excluded")
        except RuntimeError as e:
            await event.respond(f"❌ {e}")
            return
        await event.respond(menu_text, buttons=rows)
    elif text == BTN_STATUS:
        s = settings()
        prot_ok, prot_text = await asyncio.to_thread(protection_status)
        await event.respond(
            f"📁 Папка: {s.get('folder_title', 'не выбрана')}\n"
            f"⭐ Особых каналов: {len(s.get('special', []))}\n"
            f"🚫 Исключено каналов: {len(s.get('excluded', []))}\n"
            f"🤖 Бот-парсер: {PARSER_BOT}\n"
            f"📣 Папка рассылки: {s.get('bc_folder_title', 'не выбрана')}, "
            f"рассылок сегодня: {bc_today_count()} из {BC_DAILY_LIMIT}\n"
            f"🕒 Последний запуск: {s.get('last_run', 'ещё не было')}\n"
            f"Часовой пояс: {TZ.key}\n"
            f"Версия бота: {VERSION}\n"
            f"🛡 Защита сервера: {prot_text}",
            buttons=kb(),
        )
        if not prot_ok:
            await event.respond(
                "🛡 Защита сервера не включена. Включить блокировку подбора пароля "
                "(fail2ban) и автообновления безопасности? Займёт 1–2 минуты, "
                "бот при этом продолжит работать.",
                buttons=[[Button.inline("🛡 Включить защиту", data=b"harden")]],
            )
    elif text in (BTN_FRESH, BTN_CHECK):
        ui["mode"] = "fwd"
        mode = "fresh" if text == BTN_FRESH else "check"
        if run_lock.locked():
            await event.respond("⏳ Уже выполняется, подождите…")
            return
        async with run_lock:
            fwd_stop["flag"] = False
            stop_btn = [[Button.inline("⛔ Остановить", data=b"fwd:stop")]]
            status = await event.respond("🔄 Начинаю…", buttons=stop_btn)

            async def progress(t):
                try:
                    await status.edit(t, buttons=stop_btn)
                except Exception:
                    pass

            try:
                files = []
                result = await run(mode, progress, files)
            except Exception as e:
                log.exception("Ошибка")
                result = f"❌ {e}"
            await status.delete()
            await event.respond(result, buttons=kb())
            for f in files:
                await event.respond(file=str(f), force_document=True)
    elif not text.startswith("/"):
        await event.respond("Не понял. Выберите действие кнопками внизу 👇", buttons=kb())


# ======================= рассылка =======================
# Защита аккаунта:
#  • случайная пауза BC_DELAY_MIN–BC_DELAY_MAX сек между чатами + «печатает…»;
#  • только группы (личные чаты, боты и чужие каналы пропускаются);
#  • лимит рассылок в день (BC_DAILY_LIMIT);
#  • если Telegram сообщает о спам-ограничении (PeerFlood) — рассылка сразу
#    останавливается.
bc = {"awaiting": False, "text": None, "entities": None, "media": None, "media_name": None,
      "task": None, "stop": False}


def bc_today_count() -> int:
    data = load_json(BC_STATE_FILE, {})
    return data.get("count", 0) if data.get("date") == datetime.now(TZ).date().isoformat() else 0


def bc_inc_today() -> None:
    save_json(BC_STATE_FILE, {"date": datetime.now(TZ).date().isoformat(), "count": bc_today_count() + 1})


async def bc_folder():
    """(название, peers) папки рассылки."""
    fid = settings().get("bc_folder_id")
    if fid is None:
        raise RuntimeError("Папка для рассылки не выбрана.")
    for f_id, title, peers in await list_folders():
        if f_id == fid:
            return title, peers
    raise RuntimeError("Папка для рассылки больше не существует. Выберите заново.")


async def bc_targets():
    """(название папки, [(entity, title)], [пропущенные])."""
    title, peers = await bc_folder()
    excluded = set(settings().get("bcex", []))
    targets, skipped = [], []
    for peer in peers:
        try:
            entity = await user.get_entity(peer)
        except Exception:
            continue
        name = utils.get_display_name(entity) or str(entity.id)
        if utils.get_peer_id(entity) in excluded:
            skipped.append(f"{name} (🚫 исключена)")
        elif isinstance(entity, types.User):
            skipped.append(f"{name} (личный чат/бот)")
        elif isinstance(entity, types.Channel) and entity.broadcast and not (entity.creator or entity.admin_rights):
            skipped.append(f"{name} (канал, писать нельзя)")
        else:
            targets.append((entity, name))
    return title, targets, skipped


async def bc_choose_folder(event):
    folders = await list_folders()
    rows = [[Button.inline(f"{t} ({len(p)} чатов)", data=f"bcfolder:{fid}".encode())]
            for fid, t, p in folders]
    await event.respond("📣 Выберите папку с группами для рассылки:", buttons=rows)


async def bc_start(event):
    if bc["task"] and not bc["task"].done():
        await event.respond("📣 Рассылка уже идёт.",
                            buttons=[[Button.inline("⛔ Остановить", data=b"bc:stop")]])
        return
    if "bc_folder_id" not in settings():
        await bc_choose_folder(event)
        return
    await bc_ask_text(event.respond)


async def bc_ask_text(reply):
    try:
        title, targets, _ = await bc_targets()
    except RuntimeError as e:
        await reply(f"❌ {e}", buttons=[[Button.inline("📁 Выбрать папку рассылки", data=b"bc:folder")]])
        return
    bc["awaiting"] = True
    await reply(
        f"📣 Рассылка в папку «{title}» — групп: {len(targets)}.\n"
        f"Сегодня рассылок: {bc_today_count()} из {BC_DAILY_LIMIT}.\n\n"
        "✍️ Пришлите текст запроса одним сообщением — или фото с подписью.",
        buttons=[[Button.inline("❌ Отмена", data=b"bc:cancel")]],
    )


async def bc_got_text(event):
    m = event.message
    if m.media and not (m.photo or m.document):
        await event.respond("Можно прислать только текст или фото/файл с подписью.")
        return
    if m.media and len(m.message or "") > 1024:
        await event.respond(f"Подпись к фото слишком длинная: {len(m.message)} символов, "
                            "Telegram разрешает до 1024. Сократите и пришлите ещё раз.")
        return
    bc["awaiting"] = False
    bc["text"] = m.message or ""
    bc["entities"] = m.entities
    bc["media"] = await m.download_media(file=bytes) if m.media else None
    bc["media_name"] = (m.file.name or ("photo.jpg" if m.photo else "file")) if m.media else None
    try:
        title, targets, skipped = await bc_targets()
    except RuntimeError as e:
        await event.respond(f"❌ {e}")
        return
    avg = (BC_DELAY_MIN + BC_DELAY_MAX) / 2 + 1.2
    seconds = round(len(targets) * avg)
    text = (f"📣 Проверьте перед отправкой\n\n"
            f"Папка: {title}\nГрупп: {len(targets)}\n"
            f"Займёт примерно {seconds // 60} мин {seconds % 60} сек (пауза {BC_DELAY_MIN:.0f}–{BC_DELAY_MAX:.0f} сек между группами)\n"
            f"Сегодня рассылок: {bc_today_count()} из {BC_DAILY_LIMIT}")
    if skipped:
        text += "\n\nБудут пропущены: " + ", ".join(skipped)
    text += "\n\nТак будет выглядеть сообщение 👇"
    await event.respond(text)
    await event.respond(bc["text"], formatting_entities=bc["entities"], file=m.media,
                        buttons=[[Button.inline("✅ Отправить", data=b"bc:send"),
                                  Button.inline("❌ Отмена", data=b"bc:cancel")]])


async def bc_run(status):
    try:
        await _bc_run(status)
    except Exception as e:
        log.exception("Рассылка")
        await bot.send_message(OWNER_ID, f"❌ Ошибка рассылки: {e}", buttons=kb())


async def _bc_run(status):
    title, targets, skipped = await bc_targets()
    record = bc_log_new(bc["text"] or "(фото без подписи)")
    ok, failed, aborted = 0, [], None
    uploaded = None  # после первой отправки фото не загружаем заново
    total = len(targets)
    for i, (entity, name) in enumerate(targets, 1):
        if bc["stop"]:
            aborted = "Остановлено вами."
            break
        try:
            await status.edit(f"📣 Рассылка: {i}/{total} — {name}\nОтправлено: {ok}",
                              buttons=[[Button.inline("⛔ Остановить", data=b"bc:stop")]])
        except Exception:
            pass
        try:
            async with user.action(entity, "typing"):
                await asyncio.sleep(random.uniform(0.8, 1.5))
            if bc["media"]:
                if uploaded is None:
                    file = io.BytesIO(bc["media"])
                    file.name = bc["media_name"]
                else:
                    file = uploaded
                sent_msg = await user.send_file(entity, file, caption=bc["text"],
                                                formatting_entities=bc["entities"])
                uploaded = uploaded or sent_msg.media
            else:
                sent_msg = await user.send_message(entity, bc["text"], formatting_entities=bc["entities"])
            ok += 1
            try:  # запоминаем, куда ушло — для поиска откликов в личке
                record["sent"][str(utils.get_peer_id(entity))] = sent_msg.id
                record["last_ts"] = datetime.now(timezone.utc).timestamp()  # отсчёт окна откликов
                bc_log_save(record)
            except Exception:
                log.exception("Не удалось записать рассылку в журнал")
        except PeerFloodError:
            aborted = ("Telegram временно ограничил отправку сообщений с вашего аккаунта "
                       "(спам-фильтр). Рассылка остановлена — не повторяйте её сегодня.")
            break
        except FloodWaitError as e:
            if e.seconds > 600:
                aborted = f"Telegram попросил подождать {e.seconds // 60} мин. Рассылка остановлена."
                break
            await asyncio.sleep(e.seconds + 5)
            failed.append(f"{name} (лимит Telegram, пропущено)")
        except SlowModeWaitError as e:
            failed.append(f"{name} (медленный режим, можно через {e.seconds // 60 + 1} мин)")
        except (ChatWriteForbiddenError, UserBannedInChannelError, ChatAdminRequiredError,
                ChatRestrictedError, ChatSendPlainForbiddenError, ChannelPrivateError):
            failed.append(f"{name} (нет прав писать)")
        except Exception as e:
            log.exception("Рассылка: %s", name)
            failed.append(f"{name} ({e.__class__.__name__})")
        if i < total:
            pause = random.uniform(BC_DELAY_MIN, BC_DELAY_MAX)
            while pause > 0 and not bc["stop"]:
                await asyncio.sleep(min(1, pause))
                pause -= 1
    if ok:
        bc_inc_today()
    report = f"📣 Рассылка в «{title}» завершена.\n✅ Отправлено: {ok} из {total}"
    if aborted:
        report += f"\n\n⛔ {aborted}"
    if failed:
        report += "\n\n⚠️ Не отправлено:\n" + "\n".join(f"• {x}" for x in failed)
    if skipped:
        report += "\n\nПропущены: " + ", ".join(skipped)
    try:
        await status.delete()
    except Exception:
        pass
    await bot.send_message(OWNER_ID, report, buttons=kb())


@bot.on(events.CallbackQuery(pattern=rb"^bcfolder:(\d+)$"))
@owner_only
async def on_bc_folder(event):
    fid = int(event.pattern_match.group(1))
    for f_id, title, _ in await list_folders():
        if f_id == fid:
            update_settings(bc_folder_id=fid, bc_folder_title=title)
            await event.edit(f"✅ Папка рассылки: «{title}»")
            await bc_ask_text(event.respond)
            return
    await event.answer("Папка не найдена", alert=True)


@bot.on(events.CallbackQuery(pattern=rb"^bc:(send|cancel|stop|folder|exclude)$"))
@owner_only
async def on_bc_action(event):
    action = event.pattern_match.group(1).decode()
    if action == "folder":
        bc["awaiting"] = False
        await bc_choose_folder(event)
    elif action == "exclude":
        menu_text, rows = await channel_menu("bcex")
        await event.respond(menu_text, buttons=rows)
    elif action == "cancel":
        bc.update(awaiting=False, text=None, entities=None, media=None, media_name=None)
        await event.edit("❌ Рассылка отменена.")
    elif action == "stop":
        bc["stop"] = True
        await event.answer("Останавливаю после текущего чата…")
    elif action == "send":
        if not (bc["text"] or bc["media"]):
            await event.answer("Текст не найден, начните заново: 📣 Рассылка", alert=True)
            return
        if bc["task"] and not bc["task"].done():
            await event.answer("Рассылка уже идёт", alert=True)
            return
        if bc_today_count() >= BC_DAILY_LIMIT:
            await event.edit(f"⛔ Сегодня уже {BC_DAILY_LIMIT} рассылок — это дневной лимит "
                             "для защиты аккаунта. Попробуйте завтра.")
            return
        try:
            await event.edit(buttons=None)
        except Exception:
            pass
        status = await event.respond("📣 Начинаю рассылку…")
        bc["stop"] = False
        bc["task"] = asyncio.create_task(bc_run(status))



# ======================= ответы на рассылку =======================
# Как бот решает, что личное сообщение — ответ на ваш запрос:
#   1) человек НАЧАЛ писать не позже RESPONSE_DM_MINUTES минут после окончания
#      рассылки (дальше его сообщения, например фото, пересылаются ещё до часа);
#   2) пишет человек, а не бот;
#   3) И выполняется хотя бы одно:
#      • этот человек состоит хотя бы в одной группе, куда ушла рассылка
#        (значит, он увидел ваш запрос там), ИЛИ
#      • раньше вы с ним не переписывались (новый собеседник появился сразу
#        после рассылки).
# Друзья и знакомые, которых нет в этих группах и с кем вы уже общались, —
# не пересылаются.
# Подходящие сообщения ваш аккаунт пересылает в чат с ботом-пультом (с фото и
# файлами), а перед первым сообщением от человека бот пишет, кто это и почему.

BOT_USERNAME = None          # username бота-пульта, заполняется при запуске
dm_verdict = {}              # (id рассылки, id собеседника) -> причина или None


def bc_log_load() -> list:
    """Рассылки за последние 3 дня."""
    border = datetime.now(timezone.utc).timestamp() - 3 * 86400
    return [r for r in load_json(BC_LOG_FILE, []) if r.get("ts", 0) >= border]


def bc_log_new(text: str) -> dict:
    record = {"id": int(datetime.now(timezone.utc).timestamp() * 1000),
              "ts": datetime.now(timezone.utc).timestamp(), "text": text, "sent": {}}
    bc_log_save(record)
    return record


def bc_log_save(record: dict) -> None:
    logs = [r for r in bc_log_load() if r["id"] != record["id"]]
    logs.append(record)
    save_json(BC_LOG_FILE, logs)


def short(text: str, n: int = 60) -> str:
    text = " ".join((text or "").split())
    return text if len(text) <= n else text[:n - 1] + "…"


async def why_response(sender, record: dict, current_msg_id: int):
    """Причина считать собеседника откликнувшимся на запрос, или None."""
    # 1) состоит в группе, куда ушла рассылка
    try:
        res = await user(functions.messages.GetCommonChatsRequest(user_id=sender, max_id=0, limit=100))
        sent_to = set(record.get("sent", {}))
        common = [c for c in res.chats if str(utils.get_peer_id(c)) in sent_to]
        if common:
            return f"Состоит в группе рассылки: {utils.get_display_name(common[0])}"
    except Exception as e:
        log.warning("Общие чаты с %s: %s", sender.id, e)
    # 2) раньше переписки не было — новый собеседник после рассылки
    try:
        border = datetime.fromtimestamp(record["ts"], timezone.utc)
        older = await user.get_messages(sender, limit=1, offset_date=border)
        if not older:
            return "Новый собеседник — раньше вы не переписывались"
    except Exception as e:
        log.warning("История с %s: %s", sender.id, e)
    return None


@user.on(events.NewMessage(incoming=True, func=lambda e: e.is_private))
async def on_private_message(event):
    try:
        logs = bc_log_load()
        if not logs or not BOT_USERNAME:
            return
        last = max(logs, key=lambda r: r["ts"])
        sender = await event.get_sender()
        if sender is None or getattr(sender, "bot", False) or getattr(sender, "is_self", False):
            return
        if is_command(event.message.message):
            return  # команды вроде /start — не отклик
        key = (last["id"], sender.id)
        first_time = key not in dm_verdict
        passed = datetime.now(timezone.utc).timestamp() - last.get("last_ts", last["ts"])
        if first_time and passed > RESPONSE_DM_MINUTES * 60:
            return  # новый собеседник написал слишком поздно после рассылки
        if not first_time and passed > 3600:
            return  # уже признанный отклик: пересылаем его сообщения не дольше часа
        if first_time:
            dm_verdict[key] = await why_response(sender, last, event.message.id)
        reason = dm_verdict[key]
        if reason is None:
            return  # похоже на обычную переписку, не ответ на запрос
        if first_time:
            name = utils.get_display_name(sender) or "Без имени"
            who = f"{name} (@{sender.username})" if getattr(sender, "username", None) else name
            await bot.send_message(
                OWNER_ID,
                f"✉️ Пишет в личку: {who}\n{reason}\nПосле запроса: «{short(last['text'], 60)}»",
            )
        await user.forward_messages(BOT_USERNAME, event.message)
    except Exception:
        log.exception("Пересылка личного сообщения")


# ======================= обновление бота =======================
# Кнопка «🔄 Обновить бота»: скачиваем новую версию с GitHub, проверяем, что она
# запускается (--selftest в отдельной папке), сохраняем старую как .bak, заменяем
# файл и завершаемся — systemd сам запускает программу заново через ~10 сек.
upd = {"code": None}


def http_get(url: str) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": "price-forwarder", "Cache-Control": "no-cache"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.read()


def latest_change_note() -> str:
    try:
        data = json.loads(http_get(f"https://api.github.com/repos/{UPDATE_REPO}/commits/main"))
        return data["commit"]["message"].splitlines()[0]
    except Exception:
        return ""


def selftest(code: bytes) -> str:
    """Пусто — новая версия запускается; иначе текст ошибки."""
    with tempfile.TemporaryDirectory() as tmp:
        Path(tmp, "price_forwarder.py").write_bytes(code)
        if (BASE_DIR / ".env").exists():
            shutil.copy(BASE_DIR / ".env", Path(tmp, ".env"))
        try:
            r = subprocess.run([sys.executable, "price_forwarder.py", "--selftest"], cwd=tmp,
                               capture_output=True, text=True, timeout=120, stdin=subprocess.DEVNULL)
        except subprocess.TimeoutExpired:
            return "проверка не завершилась за 2 минуты"
        if r.returncode != 0 or "SELFTEST OK" not in r.stdout:
            return (r.stderr or r.stdout).strip()[-500:] or f"код выхода {r.returncode}"
    return ""


async def update_check(event):
    status = await event.respond("🔄 Проверяю обновления…")
    try:
        code = await asyncio.to_thread(http_get, UPDATE_URL)
    except Exception as e:
        await status.edit(f"❌ Не удалось скачать обновление: {e}")
        return
    if code == Path(__file__).read_bytes():
        await status.edit(f"✅ У вас последняя версия ({VERSION}).")
        return
    upd["code"] = code
    note = await asyncio.to_thread(latest_change_note)
    new_ver = hashlib.sha256(code).hexdigest()[:7]
    await status.edit(
        f"🆕 Есть новая версия: {VERSION} → {new_ver}"
        + (f"\nПоследнее изменение: {note}" if note else "")
        + "\n\nОбновить? Бот перезапустится примерно на 15 секунд.",
        buttons=[[Button.inline("✅ Обновить", data=b"upd:yes"),
                  Button.inline("❌ Отмена", data=b"upd:no")]],
    )


@bot.on(events.CallbackQuery(pattern=rb"^upd:(yes|no)$"))
@owner_only
async def on_update(event):
    if event.pattern_match.group(1) == b"no" or not upd["code"]:
        await event.edit("Обновление отменено.")
        return
    if run_lock.locked() or (bc["task"] and not bc["task"].done()):
        await event.answer("Сейчас идёт пересылка или рассылка — дождитесь окончания.", alert=True)
        return
    await event.edit("🔍 Проверяю, что новая версия запускается…")
    error = await asyncio.to_thread(selftest, upd["code"])
    if error:
        await event.edit(f"❌ Новая версия не прошла проверку, оставляю текущую.\n\n{error}")
        return
    me = Path(__file__)
    shutil.copy(me, me.with_suffix(".py.bak"))
    me.write_bytes(upd["code"])
    update_settings(updated_from=VERSION)
    await event.edit("✅ Новая версия установлена. Перезапускаюсь — через ~15 сек бот напишет, что готов.")
    await asyncio.sleep(1)
    await user.disconnect()
    await bot.disconnect()


# ======================= защита сервера =======================
HARDEN_URL = f"https://raw.githubusercontent.com/{UPDATE_REPO}/main/harden.sh"


def protection_status():
    """(включена ли, текст для «Статуса»)."""
    if not shutil.which("fail2ban-client"):
        return False, "не включена"
    try:
        r = subprocess.run(["fail2ban-client", "status", "sshd"], capture_output=True,
                           text=True, timeout=15)
    except Exception:
        return False, "не отвечает"
    if r.returncode != 0:
        return False, "fail2ban установлен, но не работает"
    nums = {}
    for line in r.stdout.splitlines():
        for key in ("Currently banned", "Total banned"):
            if key in line:
                nums[key] = line.split(":")[-1].strip()
    return True, (f"включена ✅ (сейчас заблокировано IP: {nums.get('Currently banned', '?')}, "
                  f"всего блокировок: {nums.get('Total banned', '?')})")


def run_harden() -> tuple:
    script = http_get(HARDEN_URL)
    r = subprocess.run(["bash", "-s"], input=script, capture_output=True, timeout=900)
    out = (r.stdout + r.stderr).decode("utf-8", "replace")
    return r.returncode == 0 and "PROTECTION OK" in out, out.strip()[-700:]


@bot.on(events.CallbackQuery(pattern=rb"^harden$"))
@owner_only
async def on_harden(event):
    await event.edit("🛡 Включаю защиту сервера… (1–2 минуты)")
    try:
        ok, out = await asyncio.to_thread(run_harden)
    except Exception as e:
        ok, out = False, str(e)
    if ok:
        _, text = await asyncio.to_thread(protection_status)
        await event.edit(
            f"✅ Защита сервера включена: {text}\n\n"
            "• 5 неверных паролей за 10 минут → IP блокируется на час, повторно — дольше (до недели).\n"
            "• Обновления безопасности Ubuntu ставятся автоматически.\n\n"
            "Если вы сами 5 раз ошибётесь с паролем, ваш IP тоже заблокируется на час. "
            "Тогда войдите через «Консоль» FirstVDS и выполните: fail2ban-client unban --all"
        )
    else:
        await event.edit(f"❌ Не получилось включить защиту.\n\n{out}")


# ======================= запуск =======================
async def notify_owner(text: str) -> None:
    if OWNER_ID is None:
        return
    try:
        await bot.send_message(OWNER_ID, text, buttons=kb())
    except Exception:
        log.exception("Не удалось написать владельцу")


async def startup_notice() -> None:
    """Сообщить о запуске: после обновления — всегда, иначе не чаще раза в 10 минут
    (чтобы при циклических перезапусках не сыпались сообщения)."""
    s = settings()
    if s.get("updated_from"):
        old = s["updated_from"]
        update_settings(updated_from=None)
        await notify_owner(f"✅ Бот обновлён: {old} → {VERSION}. Нажмите /start, чтобы обновились кнопки.")
        return
    now = datetime.now(timezone.utc).timestamp()
    if now - s.get("last_start_notice", 0) > 600:
        update_settings(last_start_notice=now)
        await notify_owner("🔄 Бот перезапустился (перезагрузка сервера или сбой) и снова работает.")


async def main():
    global OWNER_ID, ACCOUNT_OK, BOT_USERNAME
    if "--login" in sys.argv:
        await user.start()  # спросит телефон и код
        me = await user.get_me()
        update_settings(owner_id=me.id)
        print(f"Вход выполнен: {utils.get_display_name(me)}")
        return
    if not BOT_TOKEN:
        sys.exit("В .env не указан BOT_TOKEN (токен бота-пульта из @BotFather)")

    await user.connect()
    await bot.start(bot_token=BOT_TOKEN)
    BOT_USERNAME = (await bot.get_me()).username

    if not await user.is_user_authorized():
        # Вход слетел: не падаем (иначе systemd будет перезапускать по кругу),
        # а сообщаем владельцу и на любые нажатия отвечаем инструкцией.
        ACCOUNT_OK = False
        OWNER_ID = settings().get("owner_id")
        log.error("Аккаунт не авторизован — нужен повторный вход")
        await notify_owner(RELOGIN_TEXT)
        await bot.run_until_disconnected()
        return

    me = await user.get_me()
    OWNER_ID = me.id
    update_settings(owner_id=me.id)
    log.info("Готово. Откройте @%s и нажмите /start", BOT_USERNAME)
    await startup_notice()

    user_task = asyncio.create_task(user.run_until_disconnected())
    bot_task = asyncio.create_task(bot.run_until_disconnected())
    done, _ = await asyncio.wait({user_task, bot_task}, return_when=asyncio.FIRST_COMPLETED)
    if user.is_connected() or bot.is_connected():
        # Одна из частей отвалилась сама — сообщаем и перезапускаемся через systemd.
        failed = "аккаунт" if user_task in done else "бот-пульт"
        err = next(iter(done)).exception()
        log.error("Отключился %s: %s", failed, err)
        await notify_owner(f"⚠️ Отключился {failed}: {err or 'связь потеряна'}. Перезапускаюсь…")
        sys.exit(1)


if __name__ == "__main__":
    if "--selftest" in sys.argv:
        print("SELFTEST OK")  # файл импортировался, настройки прочитаны
        sys.exit(0)
    asyncio.run(main())
