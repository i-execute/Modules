# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (5, 0, 18)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Note/MetaBanner.jpeg
# pallet = #4f4986

from copy import deepcopy
import logging
import asyncio
from telethon import errors
from telethon.tl.functions.messages import EditForumTopicRequest
from telethon.tl.types import (
    MessageMediaWebPage,
    DocumentAttributeVideo,
    DocumentAttributeAudio,
)
from telethon.tl.types import InputRichMessageHTML
import re
from telethon.tl import types as _topic_types, functions as _topic_functions
from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from .. import loader, utils

logger = logging.getLogger(__name__)

DEFAULT_FOLDER = "global"
PAGE_SIZE = 6


async def _retry_topic_send(send, refresh):
    try:
        return await send()
    except Exception:
        await refresh()
        return await send()


async def _migrate_topic(client, db, peer):
    from telethon.tl.functions.messages import GetForumTopicsRequest

    old, title = "Note Storage", "Note"
    group = await client.get_entity(peer)
    cache = db.pointer("feroku.forums", "forums_cache", {})
    if cache.get(group.title, {}).get(title):
        return
    result = await client(GetForumTopicsRequest(
        peer=group, q=title[:4], offset_date=None, offset_id=0, offset_topic=0, limit=100,
    ))
    topics = {getattr(item, "title", None): item.id for item in result.topics}
    if title in topics:
        topic_id = topics[title]
    elif old in topics:
        topic_id = topics[old]
        await client(EditForumTopicRequest(peer=group, topic_id=topic_id, title=title))
    else:
        return
    for key in {group.title, "feroku-userbot", "heroku-userbot", "ataraxia-userbot"}:
        entries = dict(cache.get(key, {}))
        if key not in (group.title, "feroku-userbot") and entries.get(old) != topic_id:
            continue
        if entries.get(old) == topic_id:
            entries.pop(old)
        entries[title] = topic_id
        cache[key] = entries


async def _apply_topic_icon(client, peer, topic, icon_id):
    if getattr(topic, "icon_emoji_id", None) == icon_id:
        return
    try:
        await client(
            EditForumTopicRequest(peer=peer, topic_id=topic.id, icon_emoji_id=icon_id)
        )
    except Exception:
        pass


def _escape(text) -> str:
    if not text:
        return ""
    return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


E_STORAGE = 5386654279341747455


TOPIC_VIDEO_URL = "https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Assets/ExecuteForge.mp4"


async def _topic_video(client, peer):
    import asyncio
    import time
    from urllib.request import urlopen

    def download():
        with urlopen(TOPIC_VIDEO_URL, timeout=12) as response:
            data = response.read(2_000_001)
        if len(data) > 2_000_000 or data[4:8] != b"ftyp":
            raise ValueError("Invalid topic video")
        return data

    if not hasattr(client, "_ef_video_lock"):
        client._ef_video_lock = asyncio.Lock()
    async with client._ef_video_lock:
        until, video = getattr(client, "_ef_topic_video", (0, None))
        if time.monotonic() < until:
            return video
        data = await asyncio.to_thread(download)
        media = _topic_types.InputMediaUploadedDocument(
            file=await client.upload_file(data, file_name="ExecuteForge.mp4"),
            mime_type="video/mp4",
            nosound_video=True,
            attributes=[
                _topic_types.DocumentAttributeVideo(
                    duration=3.75, w=1920, h=1080, supports_streaming=True, nosound=True,
                ),
                _topic_types.DocumentAttributeFilename("ExecuteForge.mp4"),
            ],
        )
        result = await client(_topic_functions.messages.UploadMediaRequest(peer, media))
        doc = result.document
        video = _topic_types.InputDocument(doc.id, doc.access_hash, doc.file_reference)
        client._ef_topic_video = (time.monotonic() + 900, video)
        return video


async def _send_rich_topic(client, chat_id, topic_id, text, with_video=False, silent=None):
    peer = await client.get_input_entity(chat_id)
    plain, entities = await client._parse_message_text(text, "html")
    markup = _rich_html(text)
    files = None
    if with_video:
        try:
            video = await _topic_video(client, peer)
            files = [_topic_types.InputRichFileDocument("dintro", video)]
            markup = '<video src="tg://video?id=dintro"></video>' + markup
        except Exception as exc:
            if getattr(exc, "seconds", None):
                raise
            logger.warning("Topic video unavailable: %s", type(exc).__name__)
    request = _topic_functions.messages.SendMessageRequest(
        peer=peer, message=plain, entities=entities, no_webpage=True, silent=silent,
        reply_to=_topic_types.InputReplyToMessage(topic_id),
        rich_message=_topic_types.InputRichMessageHTML(markup, files=files, noautolink=True),
    )
    try:
        return await client(request)
    except Exception as exc:
        if not files or type(exc).__name__ not in {
            "FileReferenceExpiredError", "FileReferenceInvalidError",
            "MediaInvalidError", "VideoContentTypeInvalidError", "DocumentInvalidError",
        }:
            raise
        client._ef_topic_video = (0, None)
        logger.warning("Topic video rejected: %s", type(exc).__name__)
        request.rich_message = _topic_types.InputRichMessageHTML(_rich_html(text), noautolink=True)
        return await client(request)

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
class Note(loader.Module):
    """Module for saving any media as notes with folders and inline UI"""

    strings = {
        "name": "Note",
        "yes": "enabled",
        "no": "disabled",
        "reloaded": "<blockquote><b>Note reloaded</b></blockquote>\n<blockquote>Version: <b>{version}</b>\nSaved notes: <b>{notes}</b>\nPremium features: <b>{premium}</b>\nEverything works</blockquote>",
        "greeting": "<blockquote><b>Note is ready</b></blockquote>\n<blockquote>Version: <b>{version}</b>\nSaved notes: <b>{notes}</b>\nPremium features: <b>{premium}</b>\nUse <code>{prefix}note</code> to open the inline manager.\nEverything works</blockquote>",
        "home": "Albums",
        "summary": "Albums: {count} · Folders: {folders}",
        "hint": "Reply to media with <code>{prefix}note</code> to create or extend an album.",
        "quick": "Send by name: <code>{prefix}note {name}</code>",
        "save": "Save media",
        "single": "One file selected",
        "group": "Telegram album selected",
        "new": "New album",
        "existing": "Add to existing",
        "choose": "Choose an album",
        "choose_folder": "Choose a folder",
        "new_folder": "New folder",
        "folder": "Folder: {folder}",
        "folders": "Folders",
        "working": "Processing…",
        "empty": "Nothing here yet",
        "back": "Back",
        "close": "Close",
        "cancel": "Cancel",
        "left": "Previous",
        "right": "Next",
        "page": "Page {page} of {total}",
        "rename": "Rename",
        "copy": "Copy to folder",
        "delete": "Delete",
        "delete_folder": "Delete folder",
        "delete_album": "Delete album",
        "delete_group": "Delete group",
        "delete_file": "Delete file",
        "last": "This will also remove the empty album.",
        "confirm": "Confirm deletion",
        "add": "Add media",
        "append": "Append to album",
        "manage": "Manage album",
        "order": "Each addition is sent in order. Telegram albums stay grouped.",
        "send": "Send album",
        "preview": "Send this group",
        "file_send": "Send this file",
        "details": "Groups: {groups} · Files: {files}",
        "item": "Group {index} · Files: {count}",
        "file": "File {index}",
        "album_name": "Album name",
        "folder_name": "Folder name",
        "invalid": "Enter 1 to 64 characters on one line.",
        "exists": "This name is already in use.",
        "missing": "Album not found",
        "expired": "Menu expired. Open it again.",
        "changed": "The list changed. Please select again.",
        "busy": "Please wait",
        "error": "Could not complete the operation. Check storage and try again.",
        "no_media": "Reply to a file or a Telegram album.",
        "saved": "Saved",
        "sent": "Sent",
        "removed": "Deleted",
        "cleanup": "Removed from the list. Storage cleanup failed.",
        "check": "Check storage",
        "checked": "Checked: {count} · Missing files in: {broken}",
        "broken": "Some files are missing. Check the album before sending.",
        "clean": "Remove empty albums",
        "clean_count": "Albums with no available files: {count}",
        "duplicate": "Multiple matches. Choose an album.",
    }

    strings_ru = {
        "yes": "включены",
        "no": "выключены",
        "reloaded": "<blockquote><b>Note перезагружен</b></blockquote>\n<blockquote>Версия: <b>{version}</b>\nСохранено заметок: <b>{notes}</b>\nФункции Premium: <b>{premium}</b>\nВсё работает</blockquote>",
        "greeting": "<blockquote><b>Note готов к работе</b></blockquote>\n<blockquote>Версия: <b>{version}</b>\nСохранено заметок: <b>{notes}</b>\nФункции Premium: <b>{premium}</b>\nИспользуйте <code>{prefix}note</code>, чтобы открыть инлайн-менеджер.\nВсё работает</blockquote>",
        "home": "Альбомы",
        "summary": "Альбомов: {count} · Папок: {folders}",
        "hint": "Ответьте на медиа командой <code>{prefix}note</code>, чтобы создать или дополнить альбом.",
        "quick": "Отправить по имени: <code>{prefix}note {name}</code>",
        "save": "Сохранить медиа",
        "single": "Выбран один файл",
        "group": "Выбран альбом Telegram",
        "new": "Новый альбом",
        "existing": "Добавить в существующий",
        "choose": "Выберите альбом",
        "choose_folder": "Выберите папку",
        "new_folder": "Новая папка",
        "folder": "Папка: {folder}",
        "folders": "Папки",
        "working": "Обработка…",
        "empty": "Здесь пока пусто",
        "back": "Назад",
        "close": "Закрыть",
        "cancel": "Отмена",
        "left": "Назад по списку",
        "right": "Далее",
        "page": "Страница {page} из {total}",
        "rename": "Переименовать",
        "copy": "Копировать в папку",
        "delete": "Удалить",
        "delete_folder": "Удалить папку",
        "delete_album": "Удалить альбом",
        "delete_group": "Удалить группу",
        "delete_file": "Удалить файл",
        "last": "Пустой альбом тоже будет удалён.",
        "confirm": "Подтвердите удаление",
        "add": "Добавить медиа",
        "append": "Добавить в конец",
        "manage": "Управление альбомом",
        "order": "Медиа отправляются по очереди. Альбомы Telegram сохраняются группами.",
        "send": "Отправить альбом",
        "preview": "Отправить эту группу",
        "file_send": "Отправить этот файл",
        "details": "Групп: {groups} · Файлов: {files}",
        "item": "Группа {index} · Файлов: {count}",
        "file": "Файл {index}",
        "album_name": "Название альбома",
        "folder_name": "Название папки",
        "invalid": "Введите от 1 до 64 символов в одну строку.",
        "exists": "Это имя уже занято.",
        "missing": "Альбом не найден",
        "expired": "Меню устарело. Откройте его заново.",
        "changed": "Список изменился. Выберите заново.",
        "busy": "Подождите",
        "error": "Не удалось выполнить действие. Проверьте хранилище и повторите попытку.",
        "no_media": "Ответьте на файл или альбом Telegram.",
        "saved": "Сохранено",
        "sent": "Отправлено",
        "removed": "Удалено",
        "cleanup": "Удалено из списка. Очистить хранилище не удалось.",
        "check": "Проверить хранилище",
        "checked": "Проверено: {count} · Альбомов с потерянными файлами: {broken}",
        "broken": "Часть файлов отсутствует. Проверьте альбом перед отправкой.",
        "clean": "Удалить пустые альбомы",
        "clean_count": "Альбомов без доступных файлов: {count}",
        "duplicate": "Несколько совпадений. Выберите альбом.",
    }

    def __init__(self):
        self.config = loader.ModuleConfig(
            loader.ConfigValue("NOTES", {}, "List of ur notes"),
            loader.ConfigValue("FOLDERS", {}, "Note folders"),
        )
        self._storage_topic = None
        self._asset_channel = None
        self._premium = None
        self._menus = {}
        self._revision = 0

    async def _get_premium_status(self):
        if self._premium is None:
            me = await self._client.get_me()
            self._premium = getattr(me, "premium", False)
        return self._premium

    def _migrated(self) -> bool:
        try:
            legacy = self.config["NOTES"]
        except Exception:
            legacy = None
        if isinstance(legacy, dict) and legacy:
            folders = self.config["FOLDERS"]
            if not isinstance(folders, dict):
                folders = {}
            notes = folders.setdefault(DEFAULT_FOLDER, {})
            for name, groups in legacy.items():
                target = name
                index = 2
                while target in notes and notes[target] != groups:
                    target = f"{name} ({index})"
                    index += 1
                notes[target] = groups
            self.config["FOLDERS"] = folders
            self.config["NOTES"] = {}
            return True
        return False

    def _folders(self) -> dict:
        try:
            f = self.config["FOLDERS"]
            if isinstance(f, dict):
                return f
        except Exception:
            pass
        self.config["FOLDERS"] = {}
        return self.config["FOLDERS"]

    def _save_folders(self):
        self.config["FOLDERS"] = self._folders()
        self._revision += 1

    def _total_notes(self) -> int:
        return sum(len(v) for v in self._folders().values())

    async def client_ready(self):
        await self._get_premium_status()

        self._asset_channel = self._db.get("feroku.forums", "channel_id", None) or self._db.get("heroku.forums", "channel_id", None)

        if not self._asset_channel:
            logger.warning("[Note] asset channel_id not found in DB.")
            return

        try:
            await _migrate_topic(self._client, self._db, self._asset_channel)
            self._storage_topic = await utils.asset_forum_topic(
                self._client,
                self._db,
                self._asset_channel,
                "Note",
                description="Media storage for Note module.",
                icon_emoji_id=E_STORAGE,
            )
            await _apply_topic_icon(
                self._client, self._asset_channel, self._storage_topic, E_STORAGE
            )
        except Exception as e:
            logger.error(f"[Note] Failed to create/get storage topic: {e}")
            return

        if self._migrated():
            logger.info("[Note] Migrated legacy NOTES config into FOLDERS")

        self._folders().setdefault(DEFAULT_FOLDER, {})
        chat_id = int(f"-100{self._asset_channel}")
        greeting_key = f"note_greeted_{self._asset_channel}_{self._storage_topic.id}"
        already_greeted = self.get(greeting_key, False)
        values = {
            "version": ".".join(map(str, __version__)),
            "notes": self._total_notes(),
            "premium": self.strings["yes" if self._premium else "no"],
            "prefix": self.get_prefix(),
        }
        if already_greeted:
            await self._send_lifecycle(
                chat_id, self.strings["reloaded"].format(**values)
            )
        else:
            if await self._send_lifecycle(
                chat_id,
                self.strings["greeting"].format(**values),
            ):
                self.set(greeting_key, True)

    async def _refresh_storage_topic(self):
        self._storage_topic = await utils.asset_forum_topic(
            self._client,
            self._db,
            self._asset_channel,
            "Note",
            description="Media storage for Note module.",
            icon_emoji_id=E_STORAGE,
        )
        await _apply_topic_icon(
            self._client, self._asset_channel, self._storage_topic, E_STORAGE
        )

    async def _send_lifecycle(self, chat_id, text):
        try:
            await _retry_topic_send(
                lambda: _send_rich_topic(self.inline.bot.client, chat_id, self._storage_topic.id, text, with_video=True),
                self._refresh_storage_topic,
            )
        except Exception as exc:
            logger.warning("Topic notification failed: %s", type(exc).__name__)
        else:
            return True

    async def _send_with_flood_wait(self, coro, *a, **k):
        try:
            return await coro(*a, **k)
        except errors.FloodWaitError as e:
            await asyncio.sleep(e.seconds + 1)
            return await coro(*a, **k)
        except Exception:
            raise

    async def _get_album_messages(self, chat_id, message_id, grouped_id):
        album_messages = []
        search_range = 30
        async for msg in self._client.iter_messages(
            chat_id, max_id=message_id + 15, limit=search_range
        ):
            if msg.grouped_id == grouped_id:
                album_messages.append(msg)
        return sorted(album_messages, key=lambda m: m.id)

    def _is_albumable(self, media):
        if not media:
            return False
        if getattr(media, "document", None):
            for attr in media.document.attributes:
                if isinstance(attr, (DocumentAttributeVideo, DocumentAttributeAudio)):
                    if getattr(attr, "round_message", False) or getattr(
                        attr, "voice", False
                    ):
                        return False
        return True

    async def _store_media_to_storage(self, reply):
        storage_chat_id = int(f"-100{self._asset_channel}")
        topic_id = self._storage_topic.id

        media_list = []
        if reply.grouped_id:
            album = await self._get_album_messages(
                reply.chat_id, reply.id, reply.grouped_id
            )
            if not any(m.id == reply.id for m in album) or not all(
                self._valid_media(m) for m in album
            ):
                raise ValueError("Incomplete album")
            media_list = [m.media for m in album]
        else:
            media_list = [reply.media]

        if not media_list:
            raise ValueError("Empty media group")
        stored_ids = []
        try:
            if (
                any(not self._is_albumable(m) for m in media_list)
                or len(media_list) == 1
            ):
                for m in media_list:
                    s = await self._send_with_flood_wait(
                        self._client.send_file,
                        storage_chat_id,
                        m,
                        reply_to=topic_id,
                    )
                    stored_ids.append(s.id)
            else:
                stored = await self._send_with_flood_wait(
                    self._client.send_file,
                    storage_chat_id,
                    media_list,
                    reply_to=topic_id,
                )
                stored_ids = (
                    [s.id for s in stored] if isinstance(stored, list) else [stored.id]
                )

            if len(stored_ids) != len(media_list):
                raise ValueError("Incomplete storage upload")
        except Exception:
            await self._cleanup(stored_ids)
            raise
        return stored_ids

    async def _is_forum_chat(self, message):
        if getattr(message, "is_private", False):
            return False
        try:
            chat = await message.get_chat()
            return getattr(chat, "forum", False)
        except Exception:
            return False

    def _get_topic_id(self, message):
        reply_to = getattr(message, "reply_to", None)
        if reply_to:
            top_id = getattr(reply_to, "reply_to_top_id", None)
            if top_id:
                return top_id
            msg_id = getattr(reply_to, "reply_to_msg_id", None)
            if msg_id and getattr(reply_to, "forum_topic", False):
                return msg_id
        return None

    async def _get_messages_from_storage(self, msg_ids):
        storage_chat_id = int(f"-100{self._asset_channel}")
        return await self._send_with_flood_wait(
            self._client.get_messages,
            storage_chat_id,
            ids=msg_ids,
        )

    def _collect_ids_from_note(self, note_groups):
        all_ids = []
        for group in note_groups:
            if isinstance(group, list):
                for item in group:
                    if isinstance(item, int):
                        all_ids.append(item)
                    elif isinstance(item, list):
                        all_ids.extend(i for i in item if isinstance(i, int))
            elif isinstance(group, int):
                all_ids.append(group)
        return all_ids

    async def _delete_messages_from_storage(self, msg_ids):
        if not msg_ids:
            return

        storage_chat_id = int(f"-100{self._asset_channel}")
        unique_ids = list(set(msg_ids))

        await self._send_with_flood_wait(
            self._client.delete_messages,
            storage_chat_id,
            unique_ids,
            revoke=True,
        )

    async def _send_note_to(
        self, groups, chat_id, reply_id=None, topic_id=None, is_forum=False
    ):
        batches = []
        for group in groups:
            ids = self._collect_ids_from_note([group])
            if not ids:
                return False
            messages = await self._get_messages_from_storage(ids)
            if (
                not messages
                or len(messages) != len(ids)
                or not all(self._valid_media(m) for m in messages)
            ):
                return False
            batches.append([m.media for m in messages])
        for number, media_to_send in enumerate(batches):
            is_first_group = number == 0
            if is_forum:
                if is_first_group and reply_id:
                    reply_to = reply_id
                elif topic_id:
                    reply_to = topic_id
                else:
                    reply_to = None
            else:
                reply_to = reply_id if is_first_group else None

            if (
                any(not self._is_albumable(m) for m in media_to_send)
                or len(media_to_send) == 1
            ):
                for idx, m in enumerate(media_to_send):
                    r = (
                        reply_to
                        if idx == 0
                        else (topic_id if is_forum and topic_id else None)
                    )
                    await self._send_with_flood_wait(
                        self._client.send_file, chat_id, m, reply_to=r
                    )
            else:
                await self._send_with_flood_wait(
                    self._client.send_file, chat_id, media_to_send, reply_to=reply_to
                )

        return bool(batches)

    def _entries(self):
        return sorted(
            (
                (folder, name)
                for folder, notes in self._folders().items()
                for name in notes
            ),
            key=lambda pair: (pair[1].casefold(), pair[0].casefold()),
        )

    def _root(self, menu):
        return ("save",) if menu["source"] else ("home",)

    def _view(self, menu, notice=""):
        t = self.strings
        route = menu["stack"][-1]
        screen, *args = route
        folders = self._folders()
        rows = []
        lines = []
        title = t["home"]
        revision = menu["step"]

        def button(label, *action, style="primary", prompt=None):
            data = {
                "text": label[:60],
                "args": (menu["id"], revision, action),
                "style": style,
                "force_me": True,
            }
            if prompt:
                data.update(input=t[prompt], handler=self._input)
            else:
                data["callback"] = self._click
            return data

        def row(key, *action, **options):
            rows.append([button(t[key], *action, **options)])

        def paginate(items, make):
            page = min(menu["page"], max(0, (len(items) - 1) // PAGE_SIZE))
            menu["page"] = page
            start = page * PAGE_SIZE
            buttons = [make(index, items[index]) for index in range(start, min(start + PAGE_SIZE, len(items)))]
            offset = 0
            while offset < len(buttons):
                remaining = len(buttons) - offset
                width = 2 if remaining == 4 else min(3, remaining)
                rows.append(buttons[offset:offset + width])
                offset += width
            if not items:
                lines.append(t["empty"])
            if len(items) > PAGE_SIZE:
                lines.append(
                    t["page"].format(
                        page=page + 1, total=(len(items) + PAGE_SIZE - 1) // PAGE_SIZE
                    )
                )
                nav = []
                if page:
                    nav.append(button(t["left"], "page", page - 1))
                if start + PAGE_SIZE < len(items):
                    nav.append(button(t["right"], "page", page + 1))
                rows.append(nav)

        def list_albums(entries):
            def entry(i, pair):
                folder, name = pair
                label = name if screen == "folder" else f"{name[:32]} · {folder[:24]}"
                if screen == "pick":
                    return button(label, "append", folder, name)
                return button(label, "open", "album", folder, name)

            paginate(entries, entry)

        if screen == "save":
            title = t["save"]
            lines.append(t["group" if menu["source"][2] else "single"])
            row(
                "new",
                "open",
                "new",
                DEFAULT_FOLDER,
                style="success",
                prompt="album_name",
            )
            if self._total_notes():
                row("existing", "open", "pick")
        elif screen == "home":
            lines.extend(
                [
                    t["summary"].format(
                        count=self._total_notes(), folders=len(folders)
                    ),
                    t["hint"].format(prefix=_escape(self.get_prefix())),
                ]
            )
            row("folders", "open", "folders")
            list_albums(self._entries())
        elif screen in ("pick", "matches", "report"):
            if screen == "report":
                title = t["check"]
                lines.append(
                    t["checked"].format(
                        count=self._total_notes(), broken=len(menu["broken"])
                    )
                )
                if menu["empty"]:
                    row("clean", "open", "confirm", "clean", style="danger")
                if menu["broken"]:
                    list_albums(menu["broken"])
            else:
                title = t["choose"]
                entries = self._entries()
                if screen == "matches":
                    entries = [pair for pair in entries if pair[1] == args[0]]
                list_albums(entries)
        elif screen in ("folders", "copy"):
            title = t["choose_folder"]
            names = sorted(folders, key=lambda f: (f != DEFAULT_FOLDER, f.casefold()))
            if screen == "copy":
                names = [f for f in names if args[1] not in folders[f]]
                paginate(names, lambda i, f: button(f, "copy", *args, f))
            else:
                row("new_folder", "new_folder", prompt="folder_name", style="success")
                if self._total_notes():
                    row("check", "check")
                paginate(
                    names,
                    lambda i, f: button(
                        f"{f[:48]} · {len(folders[f])}", "open", "folder", f
                    ),
                )
        elif screen == "folder":
            folder = args[0]
            title = t["folder"].format(folder=_escape(folder))
            if menu["source"]:
                row("new", "open", "new", folder, style="success", prompt="album_name")
            else:
                row("add", "open", "hint")
            list_albums(
                [(folder, n) for n in sorted(folders[folder], key=str.casefold)]
            )
            if folder != DEFAULT_FOLDER:
                rows.append(
                    [
                        button(t["rename"], "rename", folder, prompt="folder_name"),
                        button(
                            t["delete_folder"],
                            "open",
                            "confirm",
                            "folder",
                            folder,
                            style="danger",
                        ),
                    ]
                )
        elif screen == "hint":
            title = t["add"]
            lines.append(t["hint"].format(prefix=_escape(self.get_prefix())))
        elif screen == "confirm":
            kind, *target = args
            title = t["confirm"]
            if kind == "clean":
                lines.append(t["clean_count"].format(count=len(menu["empty"])))
            else:
                folder = target[0]
                lines.append(t["folder"].format(folder=_escape(folder)))
                if kind == "folder":
                    lines.append(
                        t["summary"].format(count=len(folders[folder]), folders=1)
                    )
                else:
                    name = target[1]
                    groups = folders[folder][name]
                    lines.append(_escape(name))
                    if len(target) > 2:
                        group = self._collect_ids_from_note([groups[target[2]]])
                        lines.append(
                            t["item"].format(index=target[2] + 1, count=len(group))
                        )
                        if kind == "file":
                            lines.append(t["file"].format(index=target[3] + 1))
                        if len(groups) == 1 and (kind == "group" or len(group) == 1):
                            lines.append(t["last"])
            row("delete", "remove", *args, style="danger")
        else:
            folder, name, *indices = args
            groups = folders[folder][name]
            title = _escape(name)
            lines.append(t["folder"].format(folder=_escape(folder)))
            if screen == "album":
                lines.append(
                    t["details"].format(
                        groups=len(groups),
                        files=len(self._collect_ids_from_note(groups)),
                    )
                )
                lines.append(
                    t["quick"].format(prefix=_escape(self.get_prefix()), name=title)
                )
                if menu["source"]:
                    lines.append(t["order"])
                    row("append", "append", folder, name, style="success")
                else:
                    rows.append([
                        button(t["send"], "send", folder, name, style="success"),
                        button(t["manage"], "open", "manage", folder, name),
                    ])
            elif screen == "manage":
                paginate(
                    groups,
                    lambda i, g: button(
                        t["item"].format(index=i + 1, count=len(self._collect_ids_from_note([g]))),
                        "open", "group", folder, name, i,
                    ),
                )
                rows.append([
                    button(t["rename"], "rename", folder, name, prompt="album_name"),
                    button(t["copy"], "open", "copy", folder, name),
                ])
                row("delete_album", "open", "confirm", "album", folder, name, style="danger")
            else:
                ids = self._collect_ids_from_note([groups[indices[0]]])
                lines.append(t["item"].format(index=indices[0] + 1, count=len(ids)))
                if screen == "group":
                    row("preview", "send", *args, style="success")
                    if len(ids) > 1:
                        paginate(
                            ids,
                            lambda i, item: button(
                                t["file"].format(index=i + 1), "open", "file", *args, i
                            ),
                        )
                    row(
                        "delete_group",
                        "open",
                        "confirm",
                        "group",
                        *args,
                        style="danger",
                    )
                else:
                    lines.append(t["file"].format(index=indices[1] + 1))
                    row("file_send", "send", *args, style="success")
                    row("delete_file", "open", "confirm", "file", *args, style="danger")
        footer = []
        if len(menu["stack"]) > 1:
            footer.append(
                button(t["cancel" if screen == "confirm" else "back"], "back")
            )
        footer.append(button(t["close"], "close", style="danger"))
        rows.append(footer)
        text = f"<b>{title}</b>"
        if notice:
            lines.insert(0, t[notice])
        if lines:
            text += "\n<blockquote>" + "\n".join(lines) + "</blockquote>"
        return text, rows

    def _reset(self, menu, *path):
        menu["stack"] = [self._root(menu), *path]
        menu["pages"] = [0] * len(path)
        menu["page"] = 0

    async def _cleanup(self, ids):
        used = {
            item
            for notes in self._folders().values()
            for groups in notes.values()
            for item in self._collect_ids_from_note(groups)
        }
        unused = set(ids) - used
        if unused:
            try:
                await self._delete_messages_from_storage(sorted(unused))
            except Exception:
                logger.warning("Note storage cleanup failed", exc_info=True)
                return "cleanup"
        return "removed"

    async def _remove(self, menu, kind, *target):
        folders = self._folders()
        removed = []
        self._reset(menu)
        if kind == "clean":
            for folder, name in menu["empty"]:
                del folders[folder][name]
        elif kind == "folder":
            if target[0] == DEFAULT_FOLDER:
                return "invalid"
            for groups in folders.pop(target[0]).values():
                removed.extend(self._collect_ids_from_note(groups))
        else:
            folder, name, *indices = target
            groups = folders[folder][name]
            if kind == "album":
                removed = self._collect_ids_from_note(groups)
                del folders[folder][name]
            else:
                index = indices[0]
                ids = self._collect_ids_from_note([groups[index]])
                if kind == "file":
                    removed = [ids.pop(indices[1])]
                    groups[index] = ids
                else:
                    removed = ids
                if not ids or kind == "group":
                    groups.pop(index)
                if groups:
                    self._reset(menu, ("album", folder, name))
                else:
                    del folders[folder][name]
        self._save_folders()
        revision = self._revision
        result = await self._cleanup(removed)
        if revision != self._revision:
            self._reset(menu)
        return result

    async def _store(self, menu, folder, name, create):
        chat, mid, album = menu["source"]
        notes = self._folders()[folder]
        if create and name in notes:
            return "exists"
        reply = await self._client.get_messages(chat, ids=mid)
        if not self._valid_media(reply) or reply.grouped_id != album:
            return "no_media"
        stored = await self._store_media_to_storage(reply)
        if menu["revision"] != self._revision or menu["id"] not in self._menus:
            await self._cleanup(stored)
            return "changed"
        if create:
            notes[name] = [stored]
        else:
            notes[name].append(stored)
        self._save_folders()
        menu["source"] = None
        self._reset(menu, ("album", folder, name))
        return "saved"

    async def _check(self, menu):
        broken = []
        empty = []
        for folder, name in self._entries():
            ids = self._collect_ids_from_note(self._folders()[folder][name])
            messages = await self._get_messages_from_storage(ids) if ids else []
            if menu["revision"] != self._revision:
                return "changed"
            if len(messages) != len(ids):
                raise ValueError("Incomplete storage response")
            valid = sum(self._valid_media(m) for m in messages)
            if not valid or valid != len(ids):
                broken.append((folder, name))
            if not valid:
                empty.append((folder, name))
        menu.update(broken=broken, empty=empty)
        self._reset(menu, ("report",))
        return ""

    async def _act(self, menu, action, value):
        op, *args = action
        folders = self._folders()
        if value is not None:
            value = value.strip()
            if not value or len(value) > 64 or not value.isprintable():
                return "invalid"
        if op == "open":
            if args[0] == "new":
                return await self._store(menu, args[1], value, True)
            menu["stack"].append(tuple(args))
            menu["pages"].append(menu["page"])
            menu["page"] = 0
        elif op == "back":
            menu["stack"].pop()
            menu["page"] = menu["pages"].pop()
        elif op == "page":
            menu["page"] = args[0]
        elif op == "check":
            return await self._check(menu)
        elif op == "append":
            return await self._store(menu, *args, False)
        elif op == "remove":
            return await self._remove(menu, *args)
        elif op == "send":
            folder, name, *indices = args
            groups = deepcopy(folders[folder][name])
            if indices:
                ids = self._collect_ids_from_note([groups[indices[0]]])
                groups = [[ids[indices[1]]]] if len(indices) > 1 else [ids]
            sent = await self._send_note_to(groups, **menu["destination"])
            return "sent" if sent else "broken"
        elif op == "new_folder":
            if value in folders:
                return "exists"
            folders[value] = {}
            self._save_folders()
            self._reset(menu, ("folders",), ("folder", value))
            return "saved"
        elif op == "rename":
            folder = args[0]
            items = folders if len(args) == 1 else folders[folder]
            if value in items:
                return "exists"
            items[value] = items.pop(args[-1])
            self._save_folders()
            if len(args) == 1:
                self._reset(menu, ("folders",), ("folder", value))
            else:
                self._reset(menu, ("album", folder, value))
            return "saved"
        elif op == "copy":
            folder, name, dest = args
            if name in folders[dest]:
                return "exists"
            folders[dest][name] = deepcopy(folders[folder][name])
            self._save_folders()
            self._reset(menu, ("album", dest, name))
            return "saved"
        return ""

    async def _input(self, call, value, token, step, action):
        await self._dispatch(call, token, step, action, value)

    async def _click(self, call, token, step, action):
        await self._dispatch(call, token, step, action, None)

    async def _dispatch(self, call, token, step, action, value):
        menu = self._menus.get(token)
        if not menu or step != menu["step"]:
            await call.answer(self.strings["expired"], show_alert=True)
            return
        if menu["busy"]:
            await call.answer(self.strings["busy"])
            return
        menu["busy"] = True
        try:
            if action[0] == "close":
                await call.delete()
                self._menus.pop(token, None)
                return
            notice = "changed"
            if menu["revision"] == self._revision:
                try:
                    if action[0] in ("check", "send", "append") or action[:2] == (
                        "open",
                        "new",
                    ):
                        await self._edit_rich(
                            call,
                            f"<b>{self.strings['working']}</b>", reply_markup=[]
                        )
                    if menu["revision"] == self._revision:
                        notice = await self._act(menu, action, value)
                except Exception:
                    logger.exception("Note action failed")
                    notice = "error"
            if notice == "changed" or (
                menu["revision"] != self._revision
                and notice not in ("saved", "removed", "cleanup")
            ):
                self._reset(menu)
                notice = "changed"
            menu["revision"] = self._revision
            menu["step"] += 1
            text, rows = self._view(menu, notice)
            if await self._edit_rich(call, text, reply_markup=rows) is False:
                self._menus.pop(token, None)
                await call.answer(self.strings["expired"], show_alert=True)
        finally:
            menu["busy"] = False

    @staticmethod
    def _valid_media(reply):
        media = getattr(reply, "media", None)
        return bool(media and not isinstance(media, MessageMediaWebPage))

    @loader.command(
        ru_doc="Открыть альбомы. Ответьте на медиа для сохранения или укажите имя для отправки",
        en_doc="Open albums. Reply to media to save it or specify a name to send",
    )
    async def note(self, message):
        """Open albums. Reply to media to save it or specify a name to send"""
        if not self._storage_topic or not self._asset_channel:
            await utils.answer(message, rich_message=_rich_html(self.strings["error"]))
            return
        name = utils.get_args_raw(message).strip()
        reply = await message.get_reply_message()
        forum = await self._is_forum_chat(message)
        destination = dict(
            chat_id=message.chat_id,
            reply_id=reply.id if reply else None,
            topic_id=self._get_topic_id(message) if forum else None,
            is_forum=forum,
        )
        notice = ""
        source = None
        if name:
            matches = [p for p in self._entries() if p[1] == name]
            if len(matches) == 1:
                folder, _ = matches[0]
                try:
                    sent = await self._send_note_to(
                        deepcopy(self._folders()[folder][name]), **destination
                    )
                except Exception:
                    logger.exception("Note send failed")
                    await utils.answer(message, rich_message=_rich_html(self.strings["error"]))
                    return
                if sent:
                    await message.delete()
                else:
                    await utils.answer(message, rich_message=_rich_html(self.strings["broken"]))
                return
            notice = "duplicate" if matches else "missing"
        elif self._valid_media(reply):
            source = (reply.chat_id, reply.id, reply.grouped_id)
        token = utils.rand(16)
        menu = dict(
            id=token,
            step=0,
            revision=self._revision,
            source=source,
            destination=destination,
            busy=False,
        )
        self._reset(menu)
        if notice == "duplicate":
            self._reset(menu, ("matches", name))
        text, rows = self._view(menu, notice)
        while len(self._menus) >= 64:
            self._menus.pop(next(iter(self._menus)))
        self._menus[token] = menu
        await self._form_rich(
            text=text,
            message=message,
            reply_markup=rows,
            silent=True,
            force_me=True,
            ttl=1800,
            on_unload=lambda: self._menus.pop(token, None),
        )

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
