# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (1, 2, 13)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/StickerClone/MetaBanner.jpeg
# pallet = #4f4986

import secrets
import shutil
import asyncio
import io
import os
import re
import random
import logging
import sys

from telethon.tl.types import InputRichMessageHTML
from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from .. import loader, utils
from ..inline.types import InlineCall

DEPS = ["Pillow"]

ADDSTICKERS_RE = re.compile(r'^https://t\.me/addstickers/([A-Za-z0-9_]+)$')

PACKS_PER_PAGE = 5


def _install_deps():
    import importlib
    import subprocess

    in_venv = sys.prefix != sys.base_prefix
    imp_map = {"Pillow": "PIL"}
    lines = [f"venv: {'yes' if in_venv else 'no'} ({sys.prefix})"]

    for pkg in DEPS:
        try:
            imp_name = imp_map.get(pkg, pkg)
            try:
                mod = importlib.import_module(imp_name)
            except ImportError:
                subprocess.run(
                    [sys.executable, "-m", "pip", "install", "-U", pkg, "--break-system-packages", "-q"],
                    capture_output=True, timeout=120, check=True,
                )
                importlib.invalidate_caches()
                mod = importlib.import_module(imp_name)
            ver = getattr(mod, "__version__", "?")
            lines.append(f"{pkg}: OK ({ver})")
        except Exception as e:
            lines.append(f"{pkg}: FAIL ({e})")
    return lines


logger = logging.getLogger(__name__)



def _reset_tmp(uid):
    if type(uid) is not int or uid <= 0:
        raise ValueError("Invalid Telegram owner ID")
    path = f"/tmp/StickerClone-{uid}"
    os.makedirs(path, mode=0o700, exist_ok=True)
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        if os.fstat(fd).st_uid != os.geteuid():
            raise PermissionError(path)
        os.fchmod(fd, 0o700)
        with os.scandir(fd) as entries:
            for entry in entries:
                try:
                    if entry.is_dir(follow_symlinks=False):
                        shutil.rmtree(os.path.join(path, entry.name))
                    else:
                        os.unlink(entry.name, dir_fd=fd)
                except FileNotFoundError:
                    pass
    finally:
        os.close(fd)
    return path


def _tmp_file(folder, name):
    name = os.path.basename(name).strip(". ") or "file"
    stem, ext = os.path.splitext(name)
    if name.lower().endswith(".tar.gz"):
        stem, ext = name[:-7], name[-7:]
    stem = stem.encode()[:190].decode(errors="ignore") or "file"
    if len(ext.encode()) > 48:
        ext = ".bin"
    while True:
        path = os.path.join(folder, f"{stem}_{secrets.token_hex(3)}{ext}")
        if not os.path.lexists(path):
            return path


def _rich_html(text):
    heading, separator, body = text.partition("\n")
    if heading.strip() and "<" not in heading:
        heading = f"<b>{heading.strip()}</b>"
        text = heading + separator + body
    if not re.search(r"<(?:blockquote|pre|tg-|table|h[1-6])", text, re.I):
        if body.strip() and re.fullmatch(r"<b>[^<>]+</b>", heading):
            text = f"{heading}<blockquote>{body.strip()}</blockquote>"
    parts = re.split(r"(<pre\b[^>]*>.*?</pre\s*>)", text, flags=re.I | re.S)
    for index in range(0, len(parts), 2):
        part = re.sub(r"(?:\r?\n[ \t]*|<br\s*/?>)+", "<br>", parts[index], flags=re.I)
        parts[index] = re.sub(r"^<br>|<br>$|(?<=</blockquote>)<br>|<br>(?=<blockquote\b)", "", part, flags=re.I)
    return "".join(parts)


@loader.tds
class StickerClone(loader.Module):
    """Sticker pack cloner"""

    strings = {
        "name": "Stickerclone",
        "state_menu": (
            "<b>Stickerclone</b>\n"
            "<blockquote>Source pack: {source_status}\n"
            "New pack link: {short_status}\n"
            "Pack name: {name_status}</blockquote>"
        ),
        "btn_set_source": "Source pack",
        "btn_set_short": "New Pack Link",
        "btn_set_name": "Pack Name",
        "btn_start": "Start Copy",
        "btn_back": "Back",
        "btn_close": "Close",
        "btn_retry": "Retry",
        "input_source": "Send source pack link:",
        "input_short": "Send new pack link - must be free:",
        "input_name": "Send the name for the new sticker pack:",
        "source_set": (
            "<b>Source Pack Set</b>\n"
            "<blockquote>{link}\n"
            "Stickers: {count}</blockquote>"
        ),
        "source_invalid_format": (
            "<b>Invalid Format</b>\n"
            "<blockquote>Link must start with https://t.me/addstickers/\n"
            "Example: https://t.me/addstickers/Journey_of_Elaina\n"
            "This pack was not found - try a different link.</blockquote>"
        ),
        "source_invalid_resolve": (
            "<b>Pack Not Found</b>\n"
            "<blockquote>Could not find sticker pack at this link.\n"
            "Make sure the link is correct and the pack exists.\n"
            "Example: https://t.me/addstickers/Journey_of_Elaina</blockquote>"
        ),
        "short_set": (
            "<b>New Pack Link Set</b>\n"
            "<blockquote>{link}</blockquote>"
        ),
        "short_invalid_format": (
            "<b>Invalid Format</b>\n"
            "<blockquote>Link must start with https://t.me/addstickers/\n"
            "Example: https://t.me/addstickers/MyNewPack</blockquote>"
        ),
        "short_occupied": (
            "<b>Link Already Taken</b>\n"
            "<blockquote>This short name is already in use.\n"
            "Choose a different link.</blockquote>"
        ),
        "name_set": (
            "<b>Pack Name Set</b>\n"
            "<blockquote>{name}</blockquote>"
        ),
        "no_source": (
            "<b>No Source Pack</b>\n"
            "<blockquote>Set the source pack link first</blockquote>"
        ),
        "no_short": (
            "<b>No New Pack Link</b>\n"
            "<blockquote>Set the new pack link first</blockquote>"
        ),
        "no_name": (
            "<b>No Pack Name</b>\n"
            "<blockquote>Set the pack name first</blockquote>"
        ),
        "fetching": (
            "<b>Fetching Pack</b>\n"
            "<blockquote>Getting sticker pack info...</blockquote>"
        ),
        "pack_empty": (
            "<b>Empty Pack</b>\n"
            "<blockquote>This sticker pack has no stickers</blockquote>"
        ),
        "copying": (
            "<b>Copying</b>\n"
            "<blockquote>Progress: {current}/{total}\n"
            "Pack: {name}</blockquote>"
        ),
        "done": (
            "<b>Done</b>\n"
            "<blockquote>Pack: <b>{name}</b>\n"
            "Stickers: {count}</blockquote>\n"
            "<blockquote><a href='https://t.me/addstickers/{short}'>Open pack</a></blockquote>"
        ),
        "done_partial": (
            "<b>Done with errors</b>\n"
            "<blockquote>Pack: <b>{name}</b>\n"
            "Copied: {copied}/{total}\n"
            "Failed: {failed}</blockquote>\n"
            "<blockquote><a href='https://t.me/addstickers/{short}'>Open pack</a></blockquote>"
        ),
        "copy_failed": (
            "<b>Copy Failed</b>\n"
            "<blockquote>Could not copy any sticker.\n"
            "Errors: {failed}</blockquote>"
        ),
        "error": (
            "<b>Error</b>\n"
            "<blockquote>{error}</blockquote>"
        ),
        "no_reply_sticker": (
            "<b>No Sticker</b>\n"
            "<blockquote>Reply to a sticker message</blockquote>"
        ),
        "status_set": "Set",
        "status_not_set": "Not set",
        "checking": "Checking...",
        "btn_left": "<",
        "btn_right": ">",
        "sadd_no_packs": (
            "<b>No Packs Found</b>\n"
            "<blockquote>You have not created any sticker packs yet.</blockquote>"
        ),
        "sadd_fetching_packs": (
            "<b>Fetching Packs</b>\n"
            "<blockquote>Getting your sticker packs...</blockquote>"
        ),
        "sadd_list": (
            "<b>Sadd - Choose Target Pack</b>\n"
            "<blockquote>Page {page}/{total_pages}\n"
            "Total packs: {total}</blockquote>"
        ),
        "sadd_pack_detail": (
            "<b>Sadd - Pack Selected</b>\n"
            "<blockquote>{title}\n"
            "<a href='{url}'>{short}</a>\n"
            "Stickers: {count}</blockquote>"
        ),
        "sadd_btn_select": "Add Here",
        "floodwait": "\n<blockquote>Got floodwait, waiting {wait} + {rand} seconds</blockquote>",
        "source_is_emoji": (
            "<b>Emoji Pack</b>\n"
            "<blockquote>This link points to a custom emoji pack. Use EmojiClone for emoji packs.</blockquote>"
        ),
        "sadd_input_source": "Send source pack link (https://t.me/addstickers/PackName):",
        "sadd_ask_source": (
            "<b>Target Pack: {title}</b>\n"
            "<blockquote>Now send the source pack link to resolve stickers from.</blockquote>"
        ),
        "sadd_source_set": (
            "<b>Source Pack Resolved</b>\n"
            "<blockquote>{link}\n"
            "Stickers: {count}</blockquote>\n"
            "Now send the sticker ID to add."
        ),
        "sadd_btn_id": "Sticker ID",
        "sadd_input_id": "Send the numeric sticker ID from the resolved source pack:",
        "sadd_id_invalid": (
            "<b>Invalid ID</b>\n"
            "<blockquote>Sticker ID must be a number.</blockquote>"
        ),
        "sadd_id_not_found": (
            "<b>Sticker Not Found</b>\n"
            "<blockquote>No sticker with ID {id} in the resolved source pack.</blockquote>"
        ),
        "sadd_adding": (
            "<b>Adding Sticker</b>\n"
            "<blockquote>Please wait...</blockquote>"
        ),
        "sadd_done": (
            "<b>Sticker Added</b>\n"
            "<blockquote>Pack: <b>{title}</b>\n"
            "Sticker ID: {id}</blockquote>\n"
            "<blockquote><a href='https://t.me/addstickers/{short}'>Open pack</a></blockquote>"
        ),
        "sadd_done_reply": (
            "<b>Sticker Added</b>\n"
            "<blockquote>Pack: <b>{title}</b></blockquote>\n"
            "<blockquote><a href='https://t.me/addstickers/{short}'>Open pack</a></blockquote>"
        ),
        "sadd_fail": (
            "<b>Add Failed</b>\n"
            "<blockquote>{error}</blockquote>"
        ),
    }

    strings_ru = {
        "state_menu": (
            "<b>Stickerclone</b>\n"
            "<blockquote>Исходный пак: {source_status}\n"
            "Ссылка нового пака: {short_status}\n"
            "Название пака: {name_status}</blockquote>"
        ),
        "btn_set_source": "Исходный пак",
        "btn_set_short": "Ссылка нового пака",
        "btn_set_name": "Название пака",
        "btn_start": "Копировать",
        "btn_back": "Назад",
        "btn_close": "Закрыть",
        "btn_retry": "Повторить",
        "input_source": "Вставьте ссылку на исходный пак:",
        "input_short": "Вставьте ссылку для нового пака",
        "input_name": "Отправьте название для нового стикерпака:",
        "source_set": (
            "<b>Исходный пак задан</b>\n"
            "<blockquote>{link}\n"
            "Стикеров: {count}</blockquote>"
        ),
        "source_invalid_format": (
            "<b>Неверный формат</b>\n"
            "<blockquote>Ссылка должна начинаться с https://t.me/addstickers/\n"
            "Пример: https://t.me/addstickers/Journey_of_Elaina\n"
            "Пак не найден - попробуйте другую ссылку.</blockquote>"
        ),
        "source_invalid_resolve": (
            "<b>Пак не найден</b>\n"
            "<blockquote>Не удалось найти стикерпак по этой ссылке.\n"
            "Убедитесь что ссылка правильная и пак существует.\n"
            "Пример: https://t.me/addstickers/Journey_of_Elaina</blockquote>"
        ),
        "short_set": (
            "<b>Ссылка нового пака задана</b>\n"
            "<blockquote>{link}</blockquote>"
        ),
        "short_invalid_format": (
            "<b>Неверный формат</b>\n"
            "<blockquote>Ссылка должна начинаться с https://t.me/addstickers/\n"
            "Пример: https://t.me/addstickers/MyNewPack</blockquote>"
        ),
        "short_occupied": (
            "<b>Ссылка занята</b>\n"
            "<blockquote>Это короткое имя уже используется.\n"
            "Выберите другую ссылку.</blockquote>"
        ),
        "name_set": (
            "<b>Название задано</b>\n"
            "<blockquote>{name}</blockquote>"
        ),
        "no_source": (
            "<b>Нет исходного пака</b>\n"
            "<blockquote>Сначала укажите ссылку на исходный пак</blockquote>"
        ),
        "no_short": (
            "<b>Нет ссылки нового пака</b>\n"
            "<blockquote>Сначала укажите ссылку для нового пака</blockquote>"
        ),
        "no_name": (
            "<b>Нет названия</b>\n"
            "<blockquote>Сначала укажите название пака</blockquote>"
        ),
        "fetching": (
            "<b>Получаем пак</b>\n"
            "<blockquote>Запрашиваем информацию о стикерпаке...</blockquote>"
        ),
        "pack_empty": (
            "<b>Пустой пак</b>\n"
            "<blockquote>В этом стикерпаке нет стикеров</blockquote>"
        ),
        "copying": (
            "<b>Копирование</b>\n"
            "<blockquote>Прогресс: {current}/{total}\n"
            "Пак: {name}</blockquote>"
        ),
        "done": (
            "<b>Готово</b>\n"
            "<blockquote>Пак: <b>{name}</b>\n"
            "Стикеров: {count}</blockquote>\n"
            "<blockquote><a href='https://t.me/addstickers/{short}'>Открыть пак</a></blockquote>"
        ),
        "done_partial": (
            "<b>Готово с ошибками</b>\n"
            "<blockquote>Пак: <b>{name}</b>\n"
            "Скопировано: {copied}/{total}\n"
            "Ошибок: {failed}</blockquote>\n"
            "<blockquote><a href='https://t.me/addstickers/{short}'>Открыть пак</a></blockquote>"
        ),
        "copy_failed": (
            "<b>Ошибка копирования</b>\n"
            "<blockquote>Не удалось скопировать ни одного стикера.\n"
            "Ошибок: {failed}</blockquote>"
        ),
        "error": (
            "<b>Ошибка</b>\n"
            "<blockquote>{error}</blockquote>"
        ),
        "no_reply_sticker": (
            "<b>Нет стикера</b>\n"
            "<blockquote>Ответьте на сообщение со стикером</blockquote>"
        ),
        "status_set": "Задано",
        "status_not_set": "Не задано",
        "checking": "Проверяем...",
        "btn_left": "<",
        "btn_right": ">",
        "sadd_no_packs": (
            "<b>Паки не найдены</b>\n"
            "<blockquote>У вас пока нет созданных стикерпаков.</blockquote>"
        ),
        "sadd_fetching_packs": (
            "<b>Получаем паки</b>\n"
            "<blockquote>Запрашиваем ваши стикерпаки...</blockquote>"
        ),
        "sadd_list": (
            "<b>Sadd - Выбор пака</b>\n"
            "<blockquote>Страница {page}/{total_pages}\n"
            "Всего паков: {total}</blockquote>"
        ),
        "sadd_pack_detail": (
            "<b>Sadd - Пак выбран</b>\n"
            "<blockquote>{title}\n"
            "<a href='{url}'>{short}</a>\n"
            "Стикеров: {count}</blockquote>"
        ),
        "sadd_btn_select": "Добавить сюда",
        "floodwait": "\n<blockquote>Словил флудвейт, жду {wait} + {rand} секунд</blockquote>",
        "source_is_emoji": (
            "<b>Это эмодзи-пак</b>\n"
            "<blockquote>По ссылке набор кастом-эмодзи. Для эмодзи-паков используйте EmojiClone.</blockquote>"
        ),
        "sadd_input_source": "Отправьте ссылку на исходный пак (https://t.me/addstickers/PackName):",
        "sadd_ask_source": (
            "<b>Целевой пак: {title}</b>\n"
            "<blockquote>Теперь отправьте ссылку на исходный пак для получения стикеров.</blockquote>"
        ),
        "sadd_source_set": (
            "<b>Исходный пак получен</b>\n"
            "<blockquote>{link}\n"
            "Стикеров: {count}</blockquote>\n"
            "Теперь отправьте ID стикера для добавления."
        ),
        "sadd_btn_id": "ID стикера",
        "sadd_input_id": "Отправьте числовой ID стикера из полученного исходного пака:",
        "sadd_id_invalid": (
            "<b>Неверный ID</b>\n"
            "<blockquote>ID стикера должен быть числом.</blockquote>"
        ),
        "sadd_id_not_found": (
            "<b>Стикер не найден</b>\n"
            "<blockquote>Стикер с ID {id} не найден в полученном исходном паке.</blockquote>"
        ),
        "sadd_adding": (
            "<b>Добавление стикера</b>\n"
            "<blockquote>Пожалуйста, подождите...</blockquote>"
        ),
        "sadd_done": (
            "<b>Стикер добавлен</b>\n"
            "<blockquote>Пак: <b>{title}</b>\n"
            "ID стикера: {id}</blockquote>\n"
            "<blockquote><a href='https://t.me/addstickers/{short}'>Открыть пак</a></blockquote>"
        ),
        "sadd_done_reply": (
            "<b>Стикер добавлен</b>\n"
            "<blockquote>Пак: <b>{title}</b></blockquote>\n"
            "<blockquote><a href='https://t.me/addstickers/{short}'>Открыть пак</a></blockquote>"
        ),
        "sadd_fail": (
            "<b>Ошибка добавления</b>\n"
            "<blockquote>{error}</blockquote>"
        ),
    }

    def __init__(self):
        self._state = {
            "source_link": None,
            "source_short": None,
            "source_documents": None,
            "new_short": None,
            "name": None,
        }
        self._sadd_state = {
            "packs": [],
            "page": 0,
            "target_short": None,
            "target_title": None,
            "target_count": None,
            "source_link": None,
            "source_documents": None,
            "reply_doc": None,
        }

    async def client_ready(self, client, db):
        self._tmp_uid = getattr(client, "tg_id", None) or (await client.get_me()).id
        self._tmp = await asyncio.to_thread(_reset_tmp, self._tmp_uid)
        self._client = client
        try:
            lines = await asyncio.to_thread(_install_deps)
            logger.info("[Stickerclone] Deps:\n" + "\n".join(lines))
        except Exception as e:
            logger.error(f"[Stickerclone] Deps error: {e}")

    def _get_sticker_emoji(self, doc) -> str:
        try:
            from telethon.tl.types import DocumentAttributeSticker, DocumentAttributeCustomEmoji
            for attr in doc.attributes:
                if isinstance(attr, (DocumentAttributeSticker, DocumentAttributeCustomEmoji)):
                    return attr.alt or "\u2b50"
        except Exception:
            pass
        return "\u2b50"

    def _extract_sticker_doc(self, message):
        from telethon.tl.types import MessageMediaDocument, DocumentAttributeSticker, DocumentAttributeCustomEmoji
        if not message:
            return None
        media = getattr(message, "media", None)
        if not isinstance(media, MessageMediaDocument):
            return None
        doc = getattr(media, "document", None)
        if not doc:
            return None
        if any(isinstance(attr, DocumentAttributeCustomEmoji) for attr in doc.attributes):
            return None
        for attr in doc.attributes:
            if isinstance(attr, DocumentAttributeSticker):
                return doc
        return None

    def _pack_url(self, pack):
        kind = "addemoji" if getattr(pack, "emojis", False) else "addstickers"
        return f"https://t.me/{kind}/{pack.short_name}"

    async def _get_own_packs(self, emojis: bool):
        from telethon.tl.functions.messages import GetMyStickersRequest
        packs = []
        seen = set()
        offset_id = 0
        for _ in range(50):
            result = await self._client(GetMyStickersRequest(offset_id=offset_id, limit=100))
            sets = [item.set for item in result.sets if item.set.id not in seen]
            if not sets:
                break
            for pack in sets:
                seen.add(pack.id)
                if bool(getattr(pack, "emojis", False)) == emojis:
                    packs.append(pack)
            offset_id = sets[-1].id
            if len(seen) >= (getattr(result, "count", 0) or 0):
                break
        return packs

    async def _sleep_floodwait(self, call, text, e):
        wait_secs = e.seconds
        rand_secs = random.randint(1, 10)
        total_wait = wait_secs + rand_secs
        try:
            await self._edit_rich(call, text + self.strings["floodwait"].format(wait=wait_secs, rand=rand_secs))
        except Exception:
            pass
        logger.info(f"[Stickerclone] FloodWait {wait_secs}s, sleeping {total_wait}s")
        await asyncio.sleep(total_wait)

    async def _resize_static(self, raw: bytes, size: int = 512):
        try:
            from PIL import Image
            try:
                resample = Image.Resampling.LANCZOS
            except AttributeError:
                resample = Image.LANCZOS
            img = Image.open(io.BytesIO(raw))
            if img.mode != "RGBA":
                img = img.convert("RGBA")
            img.thumbnail((size, size), resample)
            bg = Image.new("RGBA", (size, size), (0, 0, 0, 0))
            offset = ((size - img.width) // 2, (size - img.height) // 2)
            bg.paste(img, offset, img)
            buf = io.BytesIO()
            bg.save(buf, format="PNG", optimize=True)
            return buf.getvalue()
        except Exception as e:
            logger.error(f"[Stickerclone] _resize_static: {e}")
            return None

    async def _to_webm(self, raw: bytes, mime: str, size: int = 512):
        return await asyncio.to_thread(self._encode_webm, raw, mime, size)

    def _encode_webm(self, raw: bytes, mime: str, size: int):
        import subprocess
        ext_map = {
            "video/webm": ".webm",
            "image/gif": ".gif",
            "video/mp4": ".mp4",
        }
        suffix = ext_map.get(mime)
        if not suffix:
            return None
        fin = fout = None
        try:
            with open(_tmp_file(self._tmp, "source" + suffix), "xb") as f:
                f.write(raw)
                fin = f.name
            fout = _tmp_file(self._tmp, "encoded.webm")
            r = subprocess.run(
                [
                    "ffmpeg", "-y", "-i", fin,
                    "-vf",
                    f"scale={size}:{size}:force_original_aspect_ratio=decrease,"
                    f"pad={size}:{size}:(ow-iw)/2:(oh-ih)/2:color=0x00000000,fps=30",
                    "-t", "3", "-c:v", "libvpx-vp9", "-pix_fmt", "yuva420p",
                    "-b:v", "400k", "-an", fout,
                ],
                capture_output=True,
                timeout=60,
            )
            if r.returncode != 0:
                logger.warning(f"[Stickerclone] ffmpeg returned {r.returncode}: {r.stderr.decode()[:200]}")
                return None
            with open(fout, "rb") as f:
                data = f.read()
            return data if len(data) <= 256 * 1024 else None
        except Exception as e:
            logger.error(f"[Stickerclone] _to_webm: {e}")
            return None
        finally:
            for p in (fin, fout):
                if p:
                    try:
                        os.unlink(p)
                    except Exception:
                        pass

    async def _upload_doc(self, data: bytes, fname: str, sticker_type: str, size: int, is_emoji: bool = False):
        from telethon.tl.functions.messages import UploadMediaRequest
        from telethon.tl.types import (
            InputPeerSelf,
            InputMediaUploadedDocument,
            DocumentAttributeFilename,
            DocumentAttributeVideo,
            DocumentAttributeSticker,
            DocumentAttributeCustomEmoji,
            DocumentAttributeImageSize,
            InputStickerSetEmpty,
            InputDocument,
        )
        buf = io.BytesIO(data)
        buf.name = fname
        uploaded = await self._client.upload_file(buf)

        if sticker_type == "tgs":
            if is_emoji:
                attr = DocumentAttributeCustomEmoji(alt="", stickerset=InputStickerSetEmpty(), free=True)
            else:
                attr = DocumentAttributeSticker(alt="", stickerset=InputStickerSetEmpty())
            media = InputMediaUploadedDocument(
                file=uploaded,
                mime_type="application/x-tgsticker",
                attributes=[
                    DocumentAttributeFilename(file_name=fname),
                    attr,
                ],
            )
        elif sticker_type == "webm":
            media = InputMediaUploadedDocument(
                file=uploaded,
                mime_type="video/webm",
                attributes=[
                    DocumentAttributeFilename(file_name=fname),
                    DocumentAttributeVideo(
                        duration=3, w=size, h=size,
                        round_message=False, supports_streaming=True,
                    ),
                    DocumentAttributeSticker(alt="", stickerset=InputStickerSetEmpty()),
                ],
                nosound_video=True,
            )
        else:
            media = InputMediaUploadedDocument(
                file=uploaded,
                mime_type="image/png",
                attributes=[
                    DocumentAttributeFilename(file_name=fname),
                    DocumentAttributeImageSize(w=size, h=size),
                    DocumentAttributeSticker(alt="", stickerset=InputStickerSetEmpty()),
                ],
            )
        result = await self._client(UploadMediaRequest(peer=InputPeerSelf(), media=media))
        doc = result.document
        return InputDocument(doc.id, doc.access_hash, doc.file_reference)

    async def _process_sticker(self, doc, is_emoji: bool):
        from telethon.errors import FloodWaitError
        try:
            mime = doc.mime_type or ""
            buf = io.BytesIO()
            await self._client.download_file(doc, buf)
            raw = buf.getvalue()
            logger.debug(f"[Stickerclone] Processing sticker mime={mime} size={len(raw)}")

            if mime == "application/x-tgsticker":
                if len(raw) > 512 * 1024:
                    logger.warning(f"[Stickerclone] TGS too large: {len(raw)} bytes")
                    return None, None
                uploaded = await self._upload_doc(raw, "s.tgs", "tgs", 512, is_emoji)
                return uploaded, "tgs"

            if mime == "video/webm":
                if len(raw) <= 256 * 1024:
                    uploaded = await self._upload_doc(raw, "s.webm", "webm", 512, is_emoji)
                    return uploaded, "webm"
                data = await self._to_webm(raw, mime, 512)
                if data:
                    uploaded = await self._upload_doc(data, "s.webm", "webm", 512, is_emoji)
                    return uploaded, "webm"
                return None, None

            if mime in ("image/gif", "video/mp4"):
                data = await self._to_webm(raw, mime, 512)
                if data:
                    uploaded = await self._upload_doc(data, "s.webm", "webm", 512, is_emoji)
                    return uploaded, "webm"
                data = await self._resize_static(raw, 512)
                if data:
                    uploaded = await self._upload_doc(data, "s.png", "png", 512, is_emoji)
                    return uploaded, "png"
                return None, None

            data = await self._resize_static(raw, 512)
            if not data:
                logger.warning(f"[Stickerclone] _resize_static returned None for mime={mime}")
                return None, None
            uploaded = await self._upload_doc(data, "s.png", "png", 512, is_emoji)
            return uploaded, "png"

        except FloodWaitError:
            raise
        except Exception as e:
            logger.error(f"[Stickerclone] _process_sticker error: {e}")
            return None, None

    async def _try_resolve_pack(self, short_name: str):
        from telethon.tl.functions.messages import GetStickerSetRequest
        from telethon.tl.types import InputStickerSetShortName
        try:
            result = await self._client(GetStickerSetRequest(
                stickerset=InputStickerSetShortName(short_name=short_name),
                hash=random.randint(-2147483647, 2147483647),
            ))
            return result
        except Exception as e:
            logger.info(f"[Stickerclone] _try_resolve_pack '{short_name}': {e}")
            return None

    def _extract_short_name(self, link: str):
        m = ADDSTICKERS_RE.match(link.strip())
        if m:
            return m.group(1)
        return None

    def _format_state_menu(self):
        s = self._state
        source_status = s["source_link"] if s["source_link"] else self.strings["status_not_set"]
        short_status = f"https://t.me/addstickers/{s['new_short']}" if s["new_short"] else self.strings["status_not_set"]
        name_status = s["name"] if s["name"] else self.strings["status_not_set"]
        return self.strings["state_menu"].format(
            source_status=source_status,
            short_status=short_status,
            name_status=name_status,
        )

    def _get_state_markup(self):
        return [
            [
                {"text": self.strings["btn_set_source"], "input": self.strings["input_source"], "handler": self._cb_set_source, "style": "primary"},
            ],
            [
                {"text": self.strings["btn_set_short"], "input": self.strings["input_short"], "handler": self._cb_set_short, "style": "primary"},
                {"text": self.strings["btn_set_name"], "input": self.strings["input_name"], "handler": self._cb_set_name, "style": "primary"},
            ],
            [
                {"text": self.strings["btn_start"], "callback": self._cb_start, "style": "success"},
                {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
            ],
        ]

    def _format_sadd_list(self):
        s = self._sadd_state
        packs = s["packs"]
        page = s["page"]
        total = len(packs)
        total_pages = max(1, (total + PACKS_PER_PAGE - 1) // PACKS_PER_PAGE)
        return self.strings["sadd_list"].format(
            page=page + 1,
            total_pages=total_pages,
            total=total,
        )

    def _get_sadd_list_markup(self):
        s = self._sadd_state
        packs = s["packs"]
        page = s["page"]
        total = len(packs)
        total_pages = max(1, (total + PACKS_PER_PAGE - 1) // PACKS_PER_PAGE)

        start = page * PACKS_PER_PAGE
        end = min(start + PACKS_PER_PAGE, total)
        page_packs = packs[start:end]

        pack_buttons = []
        for i, pack in enumerate(page_packs):
            pack_buttons.append({
                "text": pack.title[:32],
                "callback": self._cb_sadd_pack_btn,
                "args": (start + i,),
                "style": "primary",
            })

        rows = [[b] for b in pack_buttons]

        nav_row = []
        if page > 0:
            nav_row.append({"text": self.strings["btn_left"], "callback": self._cb_sadd_page_left, "style": "primary"})
        if page < total_pages - 1:
            nav_row.append({"text": self.strings["btn_right"], "callback": self._cb_sadd_page_right, "style": "primary"})
        if nav_row:
            rows.append(nav_row)

        rows.append([{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}])
        return rows

    async def _cb_state_menu(self, call: InlineCall):
        await self._edit_rich(call, self._format_state_menu(), reply_markup=self._get_state_markup())

    async def _cb_close(self, call: InlineCall):
        await call.delete()

    async def _cb_set_source(self, call: InlineCall, query: str):
        link = query.strip()
        short_name = self._extract_short_name(link)

        if not short_name:
            await self._edit_rich(
                call,
                self.strings["source_invalid_format"],
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["input_source"], "handler": self._cb_set_source, "style": "primary"},
                        {"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"},
                    ],
                ],
            )
            return

        await self._edit_rich(call, self.strings["checking"])
        logger.info(f"[Stickerclone] Checking source pack: {short_name}")
        result = await self._try_resolve_pack(short_name)

        if not result or not result.documents:
            await self._edit_rich(
                call,
                self.strings["source_invalid_resolve"],
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["input_source"], "handler": self._cb_set_source, "style": "primary"},
                        {"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"},
                    ],
                ],
            )
            return

        if getattr(result.set, "emojis", False):
            logger.info(f"[Stickerclone] Source rejected, emoji pack: {short_name}")
            await self._edit_rich(
                call,
                self.strings["source_is_emoji"],
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["input_source"], "handler": self._cb_set_source, "style": "primary"},
                        {"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"},
                    ],
                ],
            )
            return

        self._state["source_link"] = link
        self._state["source_short"] = short_name
        self._state["source_documents"] = result.documents
        logger.info(f"[Stickerclone] Source set: {short_name}, {len(result.documents)} stickers")

        await self._edit_rich(
            call,
            self.strings["source_set"].format(link=link, count=len(result.documents)),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"}]],
        )

    async def _cb_set_short(self, call: InlineCall, query: str):
        link = query.strip()
        short_name = self._extract_short_name(link)

        if not short_name:
            await self._edit_rich(
                call,
                self.strings["short_invalid_format"],
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["input_short"], "handler": self._cb_set_short, "style": "primary"},
                        {"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"},
                    ],
                ],
            )
            return

        await self._edit_rich(call, self.strings["checking"])
        logger.info(f"[Stickerclone] Checking if short name is free: {short_name}")
        result = await self._try_resolve_pack(short_name)

        if result is not None:
            await self._edit_rich(
                call,
                self.strings["short_occupied"],
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["input_short"], "handler": self._cb_set_short, "style": "primary"},
                        {"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"},
                    ],
                ],
            )
            return

        self._state["new_short"] = short_name
        logger.info(f"[Stickerclone] New short name set: {short_name}")

        await self._edit_rich(
            call,
            self.strings["short_set"].format(link=link),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"}]],
        )

    async def _cb_set_name(self, call: InlineCall, query: str):
        name = query.strip()
        self._state["name"] = name if name else None
        logger.info(f"[Stickerclone] Name set: {name}")
        await self._edit_rich(
            call,
            self.strings["name_set"].format(name=name),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"}]],
        )

    async def _cb_start(self, call: InlineCall):
        if not self._state["source_documents"]:
            await self._edit_rich(
                call,
                self.strings["no_source"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"}]],
            )
            return

        if not self._state["new_short"]:
            await self._edit_rich(
                call,
                self.strings["no_short"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"}]],
            )
            return

        if not self._state["name"]:
            await self._edit_rich(
                call,
                self.strings["no_name"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"}]],
            )
            return

        from telethon.tl.functions.stickers import CreateStickerSetRequest, AddStickerToSetRequest
        from telethon.tl.functions.messages import UninstallStickerSetRequest
        from telethon.tl.types import InputStickerSetShortName, InputStickerSetItem, InputUserSelf
        from telethon.errors import FloodWaitError, PackShortNameOccupiedError

        documents = self._state["source_documents"]
        pack_title = self._state["name"]
        short_name = self._state["new_short"]
        total = len(documents)

        logger.info(f"[Stickerclone] Starting copy: title='{pack_title}' short='{short_name}' total={total}")

        pack_created = False
        copied = 0
        failed = 0

        for i, doc in enumerate(documents, 1):
            while True:
                try:
                    await self._edit_rich(call, self.strings["copying"].format(current=i, total=total, name=pack_title))
                except Exception:
                    pass

                emoji = self._get_sticker_emoji(doc)
                logger.debug(f"[Stickerclone] Sticker {i}/{total} emoji={emoji} mime={doc.mime_type}")

                try:
                    input_doc, sticker_type = await self._process_sticker(doc, False)
                    if input_doc is None:
                        failed += 1
                        logger.warning(f"[Stickerclone] Sticker {i}/{total} process failed")
                        break

                    if not pack_created:
                        await self._client(CreateStickerSetRequest(
                            user_id=InputUserSelf(),
                            title=pack_title,
                            short_name=short_name,
                            stickers=[InputStickerSetItem(document=input_doc, emoji=emoji)],
                        ))
                        pack_created = True
                        copied += 1
                        logger.info(f"[Stickerclone] Pack created: {short_name}")
                    else:
                        await self._client(AddStickerToSetRequest(
                            stickerset=InputStickerSetShortName(short_name=short_name),
                            sticker=InputStickerSetItem(document=input_doc, emoji=emoji),
                        ))
                        copied += 1

                    break

                except FloodWaitError as e:
                    await self._sleep_floodwait(
                        call,
                        self.strings["copying"].format(current=i, total=total, name=pack_title),
                        e,
                    )
                    continue

                except PackShortNameOccupiedError:
                    logger.warning(f"[Stickerclone] Short name occupied on creation: {short_name}")
                    await self._edit_rich(
                        call,
                        self.strings["short_occupied"],
                        reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"}]],
                    )
                    return

                except Exception as e:
                    logger.error(f"[Stickerclone] Sticker {i}/{total} add error: {e}")
                    failed += 1
                    break

        if not pack_created:
            await self._edit_rich(
                call,
                self.strings["copy_failed"].format(failed=failed),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_state_menu, "style": "danger"}]],
            )
            return

        try:
            await self._client(UninstallStickerSetRequest(
                stickerset=InputStickerSetShortName(short_name=short_name)
            ))
        except Exception:
            pass

        self._state = {
            "source_link": None,
            "source_short": None,
            "source_documents": None,
            "new_short": None,
            "name": None,
        }

        logger.info(f"[Stickerclone] Done. copied={copied} failed={failed} total={total}")

        if failed == 0:
            await self._edit_rich(
                call,
                self.strings["done"].format(name=pack_title, count=copied, short=short_name),
                reply_markup=[[{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}]],
            )
        else:
            await self._edit_rich(
                call,
                self.strings["done_partial"].format(
                    name=pack_title, copied=copied, total=total, failed=failed, short=short_name
                ),
                reply_markup=[[{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}]],
            )

    async def _cb_sadd_page_left(self, call: InlineCall):
        s = self._sadd_state
        if s["page"] <= 0:
            await call.answer()
            return
        s["page"] -= 1
        await self._edit_rich(call, self._format_sadd_list(), reply_markup=self._get_sadd_list_markup())

    async def _cb_sadd_page_right(self, call: InlineCall):
        s = self._sadd_state
        total = len(s["packs"])
        total_pages = max(1, (total + PACKS_PER_PAGE - 1) // PACKS_PER_PAGE)
        if s["page"] >= total_pages - 1:
            await call.answer()
            return
        s["page"] += 1
        await self._edit_rich(call, self._format_sadd_list(), reply_markup=self._get_sadd_list_markup())

    async def _cb_sadd_pack_btn(self, call: InlineCall, pack_index: int):
        s = self._sadd_state
        pack = s["packs"][pack_index]
        await self._edit_rich(
            call,
            self.strings["sadd_pack_detail"].format(
                title=utils.escape_html(pack.title),
                short=pack.short_name,
                url=self._pack_url(pack),
                count=pack.count,
            ),
            reply_markup=[
                [
                    {"text": self.strings["sadd_btn_select"], "callback": self._cb_sadd_confirm_select, "args": (pack_index,), "style": "success"},
                    {"text": self.strings["btn_back"], "callback": self._cb_sadd_back_list, "style": "danger"},
                ],
            ],
        )

    async def _cb_sadd_back_list(self, call: InlineCall):
        await self._edit_rich(call, self._format_sadd_list(), reply_markup=self._get_sadd_list_markup())

    async def _cb_sadd_confirm_select(self, call: InlineCall, pack_index: int):
        s = self._sadd_state
        pack = s["packs"][pack_index]
        s["target_short"] = pack.short_name
        s["target_title"] = utils.escape_html(pack.title)
        s["target_count"] = pack.count
        logger.info(f"[Stickerclone] sadd target selected: {pack.short_name}")

        reply_doc = s.get("reply_doc")
        if reply_doc is not None:
            await self._sadd_do_add_reply(call, reply_doc)
            return

        await self._edit_rich(
            call,
            self.strings["sadd_ask_source"].format(title=pack.title),
            reply_markup=[
                [
                    {"text": self.strings["btn_set_source"], "input": self.strings["sadd_input_source"], "handler": self._cb_sadd_set_source, "style": "primary"},
                    {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
                ],
            ],
        )

    async def _sadd_do_add_reply(self, call: InlineCall, doc):
        from telethon.tl.functions.stickers import AddStickerToSetRequest
        from telethon.tl.types import InputStickerSetShortName, InputStickerSetItem, InputDocument
        from telethon.errors import FloodWaitError

        s = self._sadd_state
        target_short = s["target_short"]
        target_title = s["target_title"]
        emoji = self._get_sticker_emoji(doc)

        await self._edit_rich(call, self.strings["sadd_adding"])

        try:
            while True:
                try:
                    await self._client(AddStickerToSetRequest(
                        stickerset=InputStickerSetShortName(short_name=target_short),
                        sticker=InputStickerSetItem(
                            document=InputDocument(doc.id, doc.access_hash, doc.file_reference),
                            emoji=emoji,
                        ),
                    ))
                    break
                except FloodWaitError as e:
                    await self._sleep_floodwait(call, self.strings["sadd_adding"], e)
        except Exception as e:
            logger.error(f"[Stickerclone] sadd reply add error: {e}")
            await self._edit_rich(
                call,
                self.strings["sadd_fail"].format(error=escape_attribute(str(e))),
                reply_markup=[[{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}]],
            )
            return

        logger.info(f"[Stickerclone] sadd reply: added sticker {doc.id} to {target_short}")
        s["reply_doc"] = None

        await self._edit_rich(
            call,
            self.strings["sadd_done_reply"].format(title=target_title, short=target_short),
            reply_markup=[[{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}]],
        )

    async def _cb_sadd_set_source(self, call: InlineCall, query: str):
        link = query.strip()
        short_name = self._extract_short_name(link)

        if not short_name:
            await self._edit_rich(
                call,
                self.strings["source_invalid_format"],
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["sadd_input_source"], "handler": self._cb_sadd_set_source, "style": "primary"},
                        {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
                    ],
                ],
            )
            return

        await self._edit_rich(call, self.strings["checking"])
        logger.info(f"[Stickerclone] sadd checking source pack: {short_name}")
        result = await self._try_resolve_pack(short_name)

        if not result or not result.documents:
            await self._edit_rich(
                call,
                self.strings["source_invalid_resolve"],
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["sadd_input_source"], "handler": self._cb_sadd_set_source, "style": "primary"},
                        {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
                    ],
                ],
            )
            return

        if getattr(result.set, "emojis", False):
            logger.info(f"[Stickerclone] sadd source rejected, emoji pack: {short_name}")
            await self._edit_rich(
                call,
                self.strings["source_is_emoji"],
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["sadd_input_source"], "handler": self._cb_sadd_set_source, "style": "primary"},
                        {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
                    ],
                ],
            )
            return

        s = self._sadd_state
        s["source_link"] = link
        s["source_documents"] = {doc.id: doc for doc in result.documents}
        logger.info(f"[Stickerclone] sadd source resolved: {short_name}, {len(result.documents)} stickers")

        await self._edit_rich(
            call,
            self.strings["sadd_source_set"].format(link=link, count=len(result.documents)),
            reply_markup=[
                [
                    {"text": self.strings["sadd_btn_id"], "input": self.strings["sadd_input_id"], "handler": self._cb_sadd_set_id, "style": "primary"},
                    {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
                ],
            ],
        )

    async def _cb_sadd_set_id(self, call: InlineCall, query: str):
        s = self._sadd_state
        raw_id = query.strip()

        try:
            sticker_id = int(raw_id)
        except ValueError:
            await self._edit_rich(
                call,
                self.strings["sadd_id_invalid"],
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["sadd_input_id"], "handler": self._cb_sadd_set_id, "style": "primary"},
                        {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
                    ],
                ],
            )
            return

        doc = (s["source_documents"] or {}).get(sticker_id)
        if not doc:
            await self._edit_rich(
                call,
                self.strings["sadd_id_not_found"].format(id=sticker_id),
                reply_markup=[
                    [
                        {"text": self.strings["btn_retry"], "input": self.strings["sadd_input_id"], "handler": self._cb_sadd_set_id, "style": "primary"},
                        {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
                    ],
                ],
            )
            return

        await self._edit_rich(call, self.strings["sadd_adding"])

        from telethon.tl.functions.stickers import AddStickerToSetRequest
        from telethon.tl.types import InputStickerSetShortName, InputStickerSetItem, InputDocument
        from telethon.errors import FloodWaitError

        emoji = self._get_sticker_emoji(doc)
        target_short = s["target_short"]

        try:
            while True:
                try:
                    await self._client(AddStickerToSetRequest(
                        stickerset=InputStickerSetShortName(short_name=target_short),
                        sticker=InputStickerSetItem(
                            document=InputDocument(doc.id, doc.access_hash, doc.file_reference),
                            emoji=emoji,
                        ),
                    ))
                    break
                except FloodWaitError as e:
                    await self._sleep_floodwait(call, self.strings["sadd_adding"], e)
        except Exception as e:
            logger.error(f"[Stickerclone] sadd add error: {e}")
            await self._edit_rich(
                call,
                self.strings["sadd_fail"].format(error=escape_attribute(str(e))),
                reply_markup=[[{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}]],
            )
            return

        logger.info(f"[Stickerclone] sadd: added sticker {sticker_id} to {target_short}")

        await self._edit_rich(
            call,
            self.strings["sadd_done"].format(title=s["target_title"], id=sticker_id, short=target_short),
            reply_markup=[[{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}]],
        )

    @loader.command(
        ru_doc="Открыть меню клонирования стикерпака",
        en_doc="Open sticker pack cloner menu",
    )
    async def sclone(self, message):
        """Open sticker pack cloner menu"""
        await self._form_rich(
            text=self._format_state_menu(),
            message=message,
            reply_markup=self._get_state_markup(),
            silent=True,
        )

    @loader.command(
        ru_doc="Добавить стикер в свой пак - без реплая открывает меню выбора пака и исходника, в реплай на стикер добавляет его напрямую",
        en_doc="Add a sticker to your own pack - without reply opens pack and source menu, reply to a sticker adds it directly",
    )
    async def sadd(self, message):
        """Add a sticker to your own pack - without reply opens pack and source menu, reply to a sticker adds it directly"""
        reply = await message.get_reply_message()
        reply_doc = self._extract_sticker_doc(reply)

        packs = await self._get_own_packs(emojis=False)
        logger.info(f"[Stickerclone] sadd: {len(packs)} own packs found, reply_doc={'yes' if reply_doc else 'no'}")

        self._sadd_state = {
            "packs": packs,
            "page": 0,
            "target_short": None,
            "target_title": None,
            "target_count": None,
            "source_link": None,
            "source_documents": None,
            "reply_doc": reply_doc,
        }

        if not packs:
            await self._form_rich(
                text=self.strings["sadd_no_packs"],
                message=message,
                reply_markup=[[{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}]],
                silent=True,
            )
            return

        await self._form_rich(
            text=self._format_sadd_list(),
            message=message,
            reply_markup=self._get_sadd_list_markup(),
            silent=True,
        )

    async def on_unload(self):
        if getattr(self, "_tmp_uid", None):
            await asyncio.to_thread(_reset_tmp, self._tmp_uid)

    @staticmethod
    def _rich_message(text):
        return InputRichMessageHTML(_rich_html(text), noautolink=True)

    async def _form_rich(self, *, text, **kwargs):
        rows = kwargs.pop("reply_markup", [])
        rich = self._rich_message(text)
        if hasattr(self.inline, "_rich_controls") and not getattr(rich, "files", None):
            return await self.inline.form(
                text=text, rich_message=rich.html, rich_controls=True, reply_markup=rows, **kwargs,
            )
        form = await self.inline.form(text=text, rich_message=rich, reply_markup=rows, **kwargs)
        if form:
            await self._edit_rich(form, text, reply_markup=rows)
        return form

    async def _edit_rich(self, call, text, **kwargs):
        manager = self.inline
        unit = manager._units.get(call.unit_id)
        if unit is None:
            return False
        rows = [[dict(button) for button in row] for row in manager._normalize_markup(kwargs.get("reply_markup") or [])]
        if manager._prepare_buttons(rows) is None:
            raise ValueError("Invalid button markup")
        controls = []
        for row in rows:
            buttons = []
            for button in row:
                if "callback" in button:
                    kind, key, value = "callback_data", "data", button["_callback_data"]
                elif "input" in button:
                    kind, key, value = "switch_inline_query_current_chat", "query", button["_switch_query"] + " "
                elif "url" in button:
                    kind, key, value = "url", "url", button["url"]
                else:
                    raise ValueError("Unsupported button")
                style = button.get("style")
                style_attr = f' style="{style}"' if style in {"primary", "success", "danger"} else ""
                buttons.append(
                    f'<tg-button type="{kind}"{style_attr} {key}="{escape_attribute(str(value), quote=True)}">'
                    f'{escape_attribute(str(button["text"]))}</tg-button>'
                )
            for offset in range(0, len(buttons), 8):
                controls.append('<tg-button-row align="center">' + "".join(buttons[offset:offset + 8]) + "</tg-button-row>")
        rich = InputRichMessageHTML(self._rich_message(text).html + "".join(controls), noautolink=True)
        inline_id = unit.get("inline_message_id") or call.inline_message_id
        if isinstance(inline_id, str):
            message_id, peer, dc_id, access_hash = telethon_utils.resolve_inline_message_id(inline_id)
            if isinstance(peer, rich_types.PeerUser):
                owner_id = peer.user_id
            elif isinstance(peer, rich_types.PeerChannel):
                owner_id = peer.channel_id
            elif isinstance(peer, rich_types.PeerChat):
                owner_id = peer.chat_id
            else:
                raise ValueError("Invalid inline message peer")
            inline_id = rich_types.InputBotInlineMessageID64(dc_id, owner_id, message_id, access_hash)
        bot = manager._bot_client
        request = EditInlineBotMessageRequest(
            id=inline_id, message=self.strings["name"], no_webpage=True,
            rich_message=rich,
        )
        if inline_id.dc_id == bot.session.dc_id:
            await bot(request)
        else:
            sender = await bot._borrow_exported_sender(inline_id.dc_id)
            try:
                await bot._call(sender, request)
            finally:
                await bot._return_exported_sender(sender)
        for old_row in manager._normalize_markup(unit.get("buttons") or []):
            for old_button in old_row:
                callback_data = old_button.get("_callback_data")
                if callback_data:
                    manager._custom_map.pop(callback_data, None)
        unit["buttons"] = rows
        return call
