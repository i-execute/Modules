# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (4, 2, 4)
# meta developer: Execute_forge.t.me

import logging
import asyncio
from telethon import errors
from telethon.tl.functions.messages import EditForumTopicRequest, EditMessageRequest
from telethon.tl.types import MessageMediaWebPage, DocumentAttributeVideo, DocumentAttributeAudio, InputMediaWebPage
from .. import loader, utils
from ..inline.types import InlineCall

logger = logging.getLogger(__name__)

DEFAULT_FOLDER = "global"
FOLDERS_PER_PAGE = 5
NOTES_PER_PAGE = 5
SELECT_PER_PAGE = 5


async def _retry_topic_send(send, refresh):
    try:
        return await send()
    except Exception:
        await refresh()
        return await send()


async def _apply_topic_icon(client, peer, topic, icon_id):
    if getattr(topic, "icon_emoji_id", None) == icon_id:
        return
    try:
        await client(EditForumTopicRequest(peer=peer, topic_id=topic.id, icon_emoji_id=icon_id))
    except Exception:
        pass


def _escape(text) -> str:
    if not text:
        return ""
    return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


E_STORAGE = 5386654279341747455
RELOADING_MEDIA_URL = "https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Note/Reloading.jpeg"
GREETING_MEDIA_URL = "https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Note/Greetings.jpeg"


@loader.tds
class Note(loader.Module):
    """Module for saving any media as notes with folders and inline UI"""

    strings = {
        "name": "Note",
        "yes": "enabled",
        "no": "disabled",
        "reloaded": "<blockquote><b>Note reloaded</b></blockquote>\n<blockquote>Version: <b>{version}</b>\nSaved notes: <b>{notes}</b>\nPremium features: <b>{premium}</b>\nEverything works</blockquote>",
        "greeting": "<blockquote><b>Note is ready</b></blockquote>\n<blockquote>Version: <b>{version}</b>\nSaved notes: <b>{notes}</b>\nPremium features: <b>{premium}</b>\nUse <code>{prefix}note</code> to open the inline manager.\nEverything works</blockquote>",
        "help": (
            "<b>Note module</b>\n"
            "<blockquote><code>{prefix}note</code> - open manager (no reply) or save menu (with reply)\n"
            "<code>{prefix}note create <name></code> - save replied media into '{folder}'\n"
            "<code>{prefix}note folder <name></code> - create folder\n"
            "<code>{prefix}note <name></code> - post note</blockquote>"
        ),
        "created": "<b>Note</b> <code>{name}</code> <b>saved to</b> <code>{folder}</code>",
        "added": "<b>Media added to note</b> <code>{name}</code>",
        "no_media": "<b>Error:</b> reply to a message with media",
        "no_reply": "<b>Error:</b> reply to a message",
        "name_required": "<b>Error:</b> specify a name",
        "exists": "<b>Error:</b> note <code>{name}</code> already exists in <code>{folder}</code>",
        "not_found": "<b>Error:</b> note <code>{name}</code> not found",
        "removed": "<b>Note</b> <code>{name}</code> <b>removed</b>",
        "no_notes": "<b>No notes saved yet</b>",
        "storage_error": "<b>Error interacting with storage. Please try again</b>",
        "folder_created": "<b>Folder</b> <code>{name}</code> <b>created</b>",
        "folder_exists": "<b>Error:</b> folder <code>{name}</code> already exists",
        "main_menu": "<b>Note</b>\n<blockquote>Folders: <b>{folders}</b>\nNotes: <b>{notes}</b></blockquote>",
        "save_menu": "<b>Save replied media</b>\n<blockquote>Pick a folder or create a new one</blockquote>",
        "select_folder": "<b>Select folder</b> <i>(page {page}/{total_pages})</i>",
        "folders_list": "<b>Folders</b> <i>(page {page}/{total_pages})</i>",
        "folder_menu": "<b>Folder</b> <code>{folder}</code>\n<blockquote>Notes: <b>{count}</b>\n<i>Tap a note to open its menu</i></blockquote>",
        "note_menu": "<b>Note</b> <code>{name}</code>\n<blockquote>Folder: <code>{folder}</code>\nMedia groups: <b>{groups}</b></blockquote>",
        "btn_folders": "Folders",
        "btn_new_folder": "New folder",
        "btn_check": "Check storage",
        "btn_close": "Close",
        "btn_back": "Back",
        "btn_left": "<",
        "btn_right": ">",
        "btn_pick_folder": "Select folder",
        "btn_note_send": "Send here",
        "btn_note_add_media": "Add media",
        "btn_note_rename": "Rename",
        "btn_note_add_to_folder": "Add to folder",
        "btn_note_delete": "Delete note",
        "btn_folder_delete": "Delete folder",
        "btn_folder_rename": "Rename folder",
        "prompt_folder": "Enter new folder name",
        "prompt_note": "Enter note name",
        "prompt_rename": "Enter new name",
        "renamed": "<b>Renamed to</b> <code>{name}</b>",
        "folder_deleted": "<b>Folder</b> <code>{folder}</code> <b>deleted with all its notes</b>",
        "folder_protected": "<b>Folder</b> <code>{folder}</code> <b>is default and cannot be deleted</b>",
        "note_sent": "<b>Note</b> <code>{name}</code> <b>sent</b>",
        "note_linked": "<b>Note</b> <code>{name}</code> <b>linked to</b> <code>{folder}</code>",
        "already_linked": "<b>Note</b> <code>{name}</code> <b>is already in</b> <code>{folder}</code>",
        "check_start": "<b>Checking {count} note(s)...</b>\n<blockquote><i>Every note is sent to Saved Messages, then deleted there. Broken ones are reported</i></blockquote>",
        "check_result_ok": "<b>Check finished</b>\n<blockquote>Checked: <b>{checked}</b>\nBroken: <b>0</b>\nStorage is consistent</blockquote>",
        "check_result_bad": "<b>Check finished</b>\n<blockquote>Checked: <b>{checked}</b>\nBroken: <b>{broken}</b>\n{bad_list}</blockquote>",
        "btn_check_cleanup": "Remove broken from DB",
        "check_cleaned": "<b>Removed {count} broken note(s) from DB</b>\n<blockquote>{bad_list}</blockquote>",
    }

    strings_ru = {
        "yes": "включены",
        "no": "выключены",
        "reloaded": "<blockquote><b>Note перезагружен</b></blockquote>\n<blockquote>Версия: <b>{version}</b>\nСохранено заметок: <b>{notes}</b>\nФункции Premium: <b>{premium}</b>\nВсё работает</blockquote>",
        "greeting": "<blockquote><b>Note готов к работе</b></blockquote>\n<blockquote>Версия: <b>{version}</b>\nСохранено заметок: <b>{notes}</b>\nФункции Premium: <b>{premium}</b>\nИспользуйте <code>{prefix}note</code>, чтобы открыть инлайн-менеджер.\nВсё работает</blockquote>",
        "help": (
            "<b>Модуль Note</b>\n"
            "<blockquote><code>{prefix}note</code> - менеджер (без реплая) или сохранение (с реплаем)\n"
            "<code>{prefix}note create <имя></code> - сохранить медиа из реплая в папку «{folder}»\n"
            "<code>{prefix}note folder <имя></code> - создать папку\n"
            "<code>{prefix}note <имя></code> - отправить заметку</blockquote>"
        ),
        "created": "<b>Заметка</b> <code>{name}</code> <b>сохранена в</b> <code>{folder}</code>",
        "added": "<b>Медиа добавлено в заметку</b> <code>{name}</code>",
        "no_media": "<b>Ошибка:</b> ответьте на сообщение с медиа",
        "no_reply": "<b>Ошибка:</b> ответьте на сообщение",
        "name_required": "<b>Ошибка:</b> укажите название",
        "exists": "<b>Ошибка:</b> заметка <code>{name}</code> уже существует в <code>{folder}</code>",
        "not_found": "<b>Ошибка:</b> заметка <code>{name}</code> не найдена",
        "removed": "<b>Заметка</b> <code>{name}</code> <b>удалена</b>",
        "no_notes": "<b>У вас пока нет сохраненных заметок</b>",
        "storage_error": "<b>Ошибка взаимодействия с хранилищем. Попробуйте снова</b>",
        "folder_created": "<b>Папка</b> <code>{name}</code> <b>создана</b>",
        "folder_exists": "<b>Ошибка:</b> папка <code>{name}</code> уже существует",
        "main_menu": "<b>Note</b>\n<blockquote>Папок: <b>{folders}</b>\nЗаметок: <b>{notes}</b></blockquote>",
        "save_menu": "<b>Сохранение медиа из реплая</b>\n<blockquote>Выберите папку или создайте новую</blockquote>",
        "select_folder": "<b>Выбор папки</b> <i>(стр. {page}/{total_pages})</i>",
        "folders_list": "<b>Папки</b> <i>(стр. {page}/{total_pages})</i>",
        "folder_menu": "<b>Папка</b> <code>{folder}</code>\n<blockquote>Заметок: <b>{count}</b>\n<i>Нажмите на заметку, чтобы открыть меню</i></blockquote>",
        "note_menu": "<b>Заметка</b> <code>{name}</code>\n<blockquote>Папка: <code>{folder}</code>\nГрупп медиа: <b>{groups}</b></blockquote>",
        "btn_folders": "Папки",
        "btn_new_folder": "Новая папка",
        "btn_check": "Проверка хранилища",
        "btn_close": "Закрыть",
        "btn_back": "Назад",
        "btn_left": "<",
        "btn_right": ">",
        "btn_pick_folder": "Выбрать папку",
        "btn_note_send": "Отправить сюда",
        "btn_note_add_media": "Добавить медиа",
        "btn_note_rename": "Переименовать",
        "btn_note_add_to_folder": "Добавить в папку",
        "btn_note_delete": "Удалить заметку",
        "btn_folder_delete": "Удалить папку",
        "btn_folder_rename": "Переименовать папку",
        "prompt_folder": "Введите название новой папки",
        "prompt_note": "Введите название заметки",
        "prompt_rename": "Введите новое название",
        "renamed": "<b>Переименовано в</b> <code>{name}</code>",
        "folder_deleted": "<b>Папка</b> <code>{folder}</code> <b>удалена со всеми заметками</b>",
        "folder_protected": "<b>Папку</b> <code>{folder}</code> <b>(по умолчанию) нельзя удалить</b>",
        "note_sent": "<b>Заметка</b> <code>{name}</code> <b>отправлена</b>",
        "note_linked": "<b>Заметка</b> <code>{name}</code> <b>добавлена в</b> <code>{folder}</code>",
        "already_linked": "<b>Заметка</b> <code>{name}</code> <b>уже есть в</b> <code>{folder}</code>",
        "check_start": "<b>Проверка {count} заметок...</b>\n<blockquote><i>Каждая заметка отправляется в Избранное и удаляется оттуда. Повреждённые будут показаны</i></blockquote>",
        "check_result_ok": "<b>Проверка завершена</b>\n<blockquote>Проверено: <b>{checked}</b>\nПовреждено: <b>0</b>\nХранилище в порядке</blockquote>",
        "check_result_bad": "<b>Проверка завершена</b>\n<blockquote>Проверено: <b>{checked}</b>\nПовреждено: <b>{broken}</b>\n{bad_list}</blockquote>",
        "btn_check_cleanup": "Удалить повреждённые из БД",
        "check_cleaned": "<b>Удалено повреждённых заметок: {count}</b>\n<blockquote>{bad_list}</blockquote>",
    }

    def __init__(self):
        self.config = loader.ModuleConfig(
            loader.ConfigValue("NOTES", {}, "List of ur notes"),
            loader.ConfigValue("FOLDERS", {}, "Note folders"),
        )
        self._storage_topic = None
        self._asset_channel = None
        self._premium = None
        self._pending: dict = {}
        self._session: dict = {}

    async def _get_premium_status(self):
        if self._premium is None:
            me = await self._client.get_me()
            self._premium = getattr(me, "premium", False)
        return self._premium

    def _get_str(self, key):
        return self.strings(key)

    def _alert(self, text: str) -> str:
        try:
            return utils.escape_html(re_sub_tags(text))
        except Exception:
            return re_sub_tags(text)

    def _migrated(self) -> bool:
        try:
            legacy = self.config["NOTES"]
        except Exception:
            legacy = None
        if isinstance(legacy, dict) and legacy:
            folders = self.config["FOLDERS"]
            if not isinstance(folders, dict):
                folders = {}
            folders.setdefault(DEFAULT_FOLDER, {}).update(legacy)
            self._save_folders()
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

    def _total_notes(self) -> int:
        return sum(len(v) for v in self._folders().values())

    def _find_note(self, name: str):
        for folder, notes in self._folders().items():
            if isinstance(notes, dict) and name in notes:
                return folder, notes[name]
        return None, None

    def _find_note_all(self, name: str):
        return [f for f, notes in self._folders().items() if isinstance(notes, dict) and name in notes]

    async def client_ready(self):
        await self._get_premium_status()

        self._asset_channel = self._db.get("heroku.forums", "channel_id", None)

        if not self._asset_channel:
            logger.warning("[Note] asset channel_id not found in DB.")
            return

        try:
            self._storage_topic = await utils.asset_forum_topic(
                self._client,
                self._db,
                self._asset_channel,
                "Note Storage",
                description="Media storage for Note module.",
                icon_emoji_id=E_STORAGE,
            )
            await _apply_topic_icon(self._client, self._asset_channel, self._storage_topic, E_STORAGE)
        except Exception as e:
            logger.error(f"[Note] Failed to create/get storage topic: {e}")
            return

        if self._migrated():
            logger.info("[Note] Migrated legacy NOTES config into FOLDERS")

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
            await self._send_with_preview(chat_id, self.strings["reloaded"].format(**values))
        else:
            self.set(greeting_key, True)
            await self._send_with_preview(
                chat_id,
                self.strings["greeting"].format(**values),
                is_greeting=True,
            )

    async def _refresh_storage_topic(self):
        self._storage_topic = await utils.asset_forum_topic(
            self._client,
            self._db,
            self._asset_channel,
            "Note Storage",
            description="Media storage for Note module.",
            icon_emoji_id=E_STORAGE,
        )
        await _apply_topic_icon(self._client, self._asset_channel, self._storage_topic, E_STORAGE)

    async def _send_with_preview(self, chat_id, text, is_greeting=False):
        try:
            msg_text, entities = await self.inline.bot._parse_message_text(text, "html")
            msg = await _retry_topic_send(
                lambda: self.inline.bot.send_message(
                    chat_id,
                    msg_text,
                    parse_mode=None,
                    entities=entities,
                    message_thread_id=self._storage_topic.id,
                ),
                self._refresh_storage_topic,
            )
            if msg:
                try:
                    peer = await self.inline.bot.get_input_entity(chat_id)
                    current_msg = await self.inline.bot.get_messages(chat_id, ids=msg.id)
                    reply_markup = current_msg.reply_markup if current_msg else None
                    await self.inline.bot(EditMessageRequest(
                        peer=peer,
                        id=msg.id,
                        message=msg_text,
                        media=InputMediaWebPage(
                            url=GREETING_MEDIA_URL if is_greeting else RELOADING_MEDIA_URL,
                            optional=True,
                            force_large_media=True,
                        ),
                        invert_media=True,
                        reply_markup=reply_markup,
                        entities=entities,
                        no_webpage=False,
                    ))
                except Exception as e:
                    logger.error(f"[Note] Failed to add preview: {e}")
        except Exception as e:
            logger.error(f"[Note] Failed to send message with preview: {e}")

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
        async for msg in self._client.iter_messages(chat_id, max_id=message_id + 15, limit=search_range):
            if msg.grouped_id == grouped_id:
                album_messages.append(msg)
        return sorted(album_messages, key=lambda m: m.id)

    def _is_albumable(self, media):
        if not media:
            return False
        if hasattr(media, 'document'):
            for attr in media.document.attributes:
                if isinstance(attr, (DocumentAttributeVideo, DocumentAttributeAudio)):
                    if getattr(attr, 'round_message', False) or getattr(attr, 'voice', False):
                        return False
        return True

    async def _store_media_to_storage(self, reply):
        storage_chat_id = int(f"-100{self._asset_channel}")
        topic_id = self._storage_topic.id

        media_list = []
        if reply.grouped_id:
            album = await self._get_album_messages(reply.chat_id, reply.id, reply.grouped_id)
            media_list = [m.media for m in album if m.media]
        else:
            media_list = [reply.media]

        stored_ids = []
        if any(not self._is_albumable(m) for m in media_list) or len(media_list) == 1:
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
            stored_ids = [s.id for s in stored] if isinstance(stored, list) else [stored.id]

        return stored_ids

    async def _is_forum_chat(self, message):
        if getattr(message, "is_private", False):
            return False
        try:
            chat = await message.get_chat()
            return getattr(chat, 'forum', False)
        except Exception:
            return False

    def _get_topic_id(self, message):
        reply_to = getattr(message, 'reply_to', None)
        if reply_to:
            top_id = getattr(reply_to, 'reply_to_top_id', None)
            if top_id:
                return top_id
            msg_id = getattr(reply_to, 'reply_to_msg_id', None)
            if msg_id and getattr(reply_to, 'forum_topic', False):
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

    async def _send_note_to(self, name, groups, message=None, chat_id=None, reply_id=None, topic_id=None, is_forum=False):
        if message is not None:
            try:
                reply = await message.get_reply_message()
            except Exception:
                reply = None
            is_forum = await self._is_forum_chat(message)
            topic_id = self._get_topic_id(message) if is_forum else None
            if chat_id is None:
                chat_id = getattr(message, "chat_id", None) or getattr(
                    getattr(message, "chat", None), "id", None
                )
            reply_id = reply.id if reply else None

        sent_any = False
        is_first_group = True
        for group in groups:
            msg_ids = group if isinstance(group, list) else [group]

            fetched = await self._get_messages_from_storage(msg_ids)
            if not fetched:
                continue

            if isinstance(fetched, list):
                media_to_send = [m.media for m in fetched if m and m.media]
            else:
                media_to_send = [fetched.media] if fetched and fetched.media else []

            if not media_to_send:
                continue

            if is_forum:
                if is_first_group and reply_id:
                    reply_to = reply_id
                elif topic_id:
                    reply_to = topic_id
                else:
                    reply_to = None
            else:
                reply_to = reply_id if is_first_group else None

            if any(not self._is_albumable(m) for m in media_to_send) or len(media_to_send) == 1:
                for idx, m in enumerate(media_to_send):
                    r = reply_to if idx == 0 else (topic_id if is_forum and topic_id else None)
                    await self._client.send_file(chat_id, m, reply_to=r)
            else:
                await self._client.send_file(chat_id, media_to_send, reply_to=reply_to)

            sent_any = True
            is_first_group = False
        return sent_any

    async def _grab_reply_media(self, message):
        reply = None
        try:
            reply = await message.get_reply_message()
        except Exception:
            reply = None
        if not reply or not reply.media or isinstance(reply.media, MessageMediaWebPage):
            return None
        return {
            "chat_id": reply.chat_id,
            "message_id": reply.id,
            "grouped_id": reply.grouped_id,
        }

    def _new_pending(self, data: dict) -> str:
        token = utils.rand(12)
        while len(self._pending) >= 50:
            self._pending.pop(next(iter(self._pending)))
        self._pending[token] = data
        return token

    def _fmt_main(self) -> str:
        return self.strings["main_menu"].format(
            folders=len(self._folders()),
            notes=self._total_notes(),
        )

    def _markup_main(self) -> list:
        return [
            [{"text": self.strings["btn_folders"], "callback": self._cb_folders, "args": (0,), "style": "primary"}],
            [{"text": self.strings["btn_check"], "callback": self._cb_check_start, "style": "success"}],
            [{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}],
        ]

    async def _cb_close(self, call: InlineCall):
        await call.delete()

    async def _cb_main(self, call: InlineCall):
        await call.edit(self._fmt_main(), reply_markup=self._markup_main())

    async def _show_folders(self, call: InlineCall, page: int):
        folders = sorted(self._folders().keys())
        total = len(folders)
        total_pages = max(1, (total + FOLDERS_PER_PAGE - 1) // FOLDERS_PER_PAGE)
        page = max(0, min(page, total_pages - 1))
        start = page * FOLDERS_PER_PAGE
        chunk = folders[start:start + FOLDERS_PER_PAGE]

        rows = []
        for folder in chunk:
            count = len(self._folders().get(folder, {}))
            rows.append([{"text": f"{folder} ({count})", "callback": self._cb_folder_menu, "args": (folder, 0), "style": "primary"}])

        nav_row = []
        if page > 0:
            nav_row.append({"text": self.strings["btn_left"], "callback": self._cb_folders, "args": (page - 1,), "style": "primary"})
        if page < total_pages - 1:
            nav_row.append({"text": self.strings["btn_right"], "callback": self._cb_folders, "args": (page + 1,), "style": "primary"})
        if nav_row:
            rows.append(nav_row)

        rows.append([{"text": self.strings["btn_new_folder"], "callback": self._cb_new_folder_start, "style": "primary"}])
        rows.append([{"text": self.strings["btn_back"], "callback": self._cb_main, "style": "danger"}])

        await call.edit(
            self.strings["folders_list"].format(page=page + 1, total_pages=total_pages),
            reply_markup=rows,
        )

    async def _cb_folders(self, call: InlineCall, page: int = 0):
        await self._show_folders(call, page)

    async def _show_folder_menu(self, call: InlineCall, folder: str, page: int):
        notes = sorted(self._folders().get(folder, {}).keys())
        total = len(notes)
        total_pages = max(1, (total + NOTES_PER_PAGE - 1) // NOTES_PER_PAGE)
        page = max(0, min(page, total_pages - 1))
        start = page * NOTES_PER_PAGE
        chunk = notes[start:start + NOTES_PER_PAGE]

        rows = []
        for name in chunk:
            rows.append([{"text": name, "callback": self._cb_note_menu, "args": (folder, name), "style": "primary"}])

        nav_row = []
        if page > 0:
            nav_row.append({"text": self.strings["btn_left"], "callback": self._cb_folder_menu, "args": (folder, page - 1), "style": "primary"})
        if page < total_pages - 1:
            nav_row.append({"text": self.strings["btn_right"], "callback": self._cb_folder_menu, "args": (folder, page + 1), "style": "primary"})
        if nav_row:
            rows.append(nav_row)

        if folder != DEFAULT_FOLDER:
            rows.append([
                {"text": self.strings["btn_folder_rename"], "callback": self._cb_folder_rename_start, "args": (folder,), "style": "primary"},
                {"text": self.strings["btn_folder_delete"], "callback": self._cb_folder_delete, "args": (folder,), "style": "danger"},
            ])
        rows.append([{"text": self.strings["btn_back"], "callback": self._cb_folders, "args": (0,), "style": "danger"}])

        await call.edit(
            self.strings["folder_menu"].format(folder=_escape(folder), count=total),
            reply_markup=rows,
        )

    async def _cb_folder_menu(self, call: InlineCall, folder: str, page: int = 0):
        await self._show_folder_menu(call, folder, page)

    async def _cb_folder_rename_start(self, call: InlineCall, folder: str):
        if folder == DEFAULT_FOLDER:
            await call.answer(re_sub_tags(self.strings["folder_protected"].format(folder=folder)), show_alert=True)
            return
        await call.edit(
            self.strings["folder_menu"].format(folder=_escape(folder), count=len(self._folders().get(folder, {}))),
            reply_markup=[
                [{"text": self.strings["btn_folder_rename"], "input": self.strings["prompt_rename"], "handler": self._ih_folder_rename, "args": (folder,), "style": "primary"}],
                [{"text": self.strings["btn_back"], "callback": self._cb_folder_menu, "args": (folder, 0), "style": "danger"}],
            ],
        )

    async def _ih_folder_rename(self, call: InlineCall, new_name: str, folder: str):
        new_name = new_name.strip()
        folders = self._folders()
        if not new_name or folder not in folders:
            await call.answer()
            return
        if new_name in folders and new_name != folder:
            await call.edit(
                self.strings["folder_exists"].format(name=_escape(new_name)),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_folder_menu, "args": (folder, 0), "style": "danger"}]],
            )
            return
        if new_name != folder:
            folders[new_name] = folders.pop(folder)
            self._save_folders()
        await call.edit(
            self.strings["renamed"].format(name=_escape(new_name)),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_folder_menu, "args": (new_name, 0), "style": "danger"}]],
        )

    async def _cb_folder_delete(self, call: InlineCall, folder: str):
        folders = self._folders()
        if folder == DEFAULT_FOLDER:
            await call.answer(re_sub_tags(self.strings["folder_protected"].format(folder=folder)), show_alert=True)
            return
        notes = folders.get(folder, {})
        all_ids = []
        for name, groups in notes.items():
            all_ids.extend(self._collect_ids_from_note(groups))
        try:
            await self._delete_messages_from_storage(all_ids)
        except Exception as e:
            logger.warning(f"[Note] folder delete storage cleanup error: {e}")
        folders.pop(folder, None)
        self._save_folders()
        await call.edit(
            self.strings["folder_deleted"].format(folder=_escape(folder)),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_folders, "args": (0,), "style": "danger"}]],
        )

    async def _cb_new_folder_start(self, call: InlineCall):
        await call.edit(
            self.strings["btn_new_folder"],
            reply_markup=[
                [{"text": self.strings["btn_new_folder"], "input": self.strings["prompt_folder"], "handler": self._ih_new_folder, "style": "primary"}],
                [{"text": self.strings["btn_back"], "callback": self._cb_folders, "args": (0,), "style": "danger"}],
            ],
        )

    async def _ih_new_folder(self, call: InlineCall, name: str):
        name = name.strip()
        if not name:
            await call.answer()
            return
        folders = self._folders()
        if name in folders:
            await call.edit(
                self.strings["folder_exists"].format(name=_escape(name)),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_folders, "args": (0,), "style": "danger"}]],
            )
            return
        folders[name] = {}
        self._save_folders()
        await call.edit(
            self.strings["folder_created"].format(name=_escape(name)),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_folders, "args": (0,), "style": "danger"}]],
        )

    async def _show_save_menu(self, call: InlineCall, page: int = 0):
        if not self._session.get("reply_media"):
            await self._cb_main(call)
            return
        rows = [
            [{"text": self.strings["btn_pick_folder"], "callback": self._cb_save_pick_folder, "args": (0,), "style": "primary"}],
            [{"text": self.strings["btn_new_folder"], "callback": self._cb_save_new_folder_start, "style": "primary"}],
            [{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}],
        ]
        await call.edit(self.strings["save_menu"], reply_markup=rows)

    async def _cb_save_menu(self, call: InlineCall, page: int = 0):
        await self._show_save_menu(call, page)

    async def _show_save_folder_select(self, call: InlineCall, page: int):
        if not self._session.get("reply_media"):
            await self._cb_main(call)
            return
        folders = sorted(self._folders().keys())
        total = len(folders)
        total_pages = max(1, (total + SELECT_PER_PAGE - 1) // SELECT_PER_PAGE)
        page = max(0, min(page, total_pages - 1))
        start = page * SELECT_PER_PAGE
        chunk = folders[start:start + SELECT_PER_PAGE]

        rows = []
        for folder in chunk:
            count = len(self._folders().get(folder, {}))
            rows.append([{"text": f"{folder} ({count})", "callback": self._cb_save_folder_selected, "args": (folder,), "style": "primary"}])

        nav_row = []
        if page > 0:
            nav_row.append({"text": self.strings["btn_left"], "callback": self._cb_save_pick_folder, "args": (page - 1,), "style": "primary"})
        if page < total_pages - 1:
            nav_row.append({"text": self.strings["btn_right"], "callback": self._cb_save_pick_folder, "args": (page + 1,), "style": "primary"})
        if nav_row:
            rows.append(nav_row)

        rows.append([{"text": self.strings["btn_new_folder"], "callback": self._cb_save_new_folder_start, "style": "primary"}])
        rows.append([{"text": self.strings["btn_back"], "callback": self._cb_save_menu, "args": (0,), "style": "danger"}])

        await call.edit(
            self.strings["select_folder"].format(page=page + 1, total_pages=total_pages),
            reply_markup=rows,
        )

    async def _cb_save_pick_folder(self, call: InlineCall, page: int = 0):
        await self._show_save_folder_select(call, page)

    async def _cb_save_folder_selected(self, call: InlineCall, folder: str):
        media = self._session.get("reply_media")
        if not media:
            await self._cb_main(call)
            return
        token = self._new_pending({"kind": "create", "folder": folder, **media})
        await call.edit(
            self.strings["save_menu"],
            reply_markup=[
                [{"text": self.strings["prompt_note"], "input": self.strings["prompt_note"], "handler": self._ih_create_note, "args": (token,), "style": "primary"}],
                [{"text": self.strings["btn_back"], "callback": self._cb_save_pick_folder, "args": (0,), "style": "danger"}],
            ],
        )

    async def _cb_save_new_folder_start(self, call: InlineCall):
        if not self._session.get("reply_media"):
            await self._cb_main(call)
            return
        await call.edit(
            self.strings["btn_new_folder"],
            reply_markup=[
                [{"text": self.strings["btn_new_folder"], "input": self.strings["prompt_folder"], "handler": self._ih_save_new_folder, "style": "primary"}],
                [{"text": self.strings["btn_back"], "callback": self._cb_save_menu, "args": (0,), "style": "danger"}],
            ],
        )

    async def _ih_save_new_folder(self, call: InlineCall, name: str):
        name = name.strip()
        if not name:
            await call.answer()
            return
        if not self._session.get("reply_media"):
            await self._cb_main(call)
            return
        folders = self._folders()
        if name in folders:
            await call.edit(
                self.strings["folder_exists"].format(name=_escape(name)),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_save_menu, "args": (0,), "style": "danger"}]],
            )
            return
        folders[name] = {}
        self._save_folders()
        await self._cb_save_folder_selected(call, name)

    async def _ih_create_note(self, call: InlineCall, name: str, pending_id: str):
        name = name.strip()
        pending = self._pending.pop(pending_id, None)
        if not pending or not name:
            await call.answer()
            return
        folder = pending["folder"]
        folders = self._folders()
        notes = folders.setdefault(folder, {})
        if name in notes:
            await call.edit(
                self.strings["exists"].format(name=_escape(name), folder=_escape(folder)),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_save_pick_folder, "args": (0,), "style": "danger"}]],
            )
            return
        try:
            reply = await self._client.get_messages(pending["chat_id"], ids=pending["message_id"])
        except Exception:
            reply = None
        if not reply or not reply.media or isinstance(reply.media, MessageMediaWebPage):
            await call.edit(
                self.strings["no_media"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_save_menu, "args": (0,), "style": "danger"}]],
            )
            return
        try:
            stored_ids = await self._store_media_to_storage(reply)
        except Exception as e:
            logger.exception(f"[Note] store failed: {e}")
            await call.edit(
                self.strings["storage_error"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main, "style": "danger"}]],
            )
            return
        notes[name] = [stored_ids]
        self._save_folders()
        self._session.pop("reply_media", None)
        await call.edit(
            self.strings["created"].format(name=_escape(name), folder=_escape(folder)),
            reply_markup=[
                [{"text": self.strings["btn_note_send"], "callback": self._cb_note_send, "args": (folder, name), "style": "success"}],
                [{"text": self.strings["btn_back"], "callback": self._cb_main, "style": "danger"}],
            ],
        )

    async def _show_note_menu(self, call: InlineCall, folder: str, name: str):
        notes = self._folders().get(folder, {})
        groups = notes.get(name)
        if groups is None:
            await call.answer(re_sub_tags(self.strings["not_found"].format(name=name)), show_alert=True)
            return

        rows = [
            [{"text": self.strings["btn_note_send"], "callback": self._cb_note_send, "args": (folder, name), "style": "success"}],
        ]
        if self._session.get("reply_media"):
            rows.append([{"text": self.strings["btn_note_add_media"], "callback": self._cb_note_add_media_start, "args": (folder, name), "style": "primary"}])
        rows.append([{"text": self.strings["btn_note_add_to_folder"], "callback": self._cb_note_add_to_folder_start, "args": (folder, name, 0), "style": "primary"}])
        rows.append([
            {"text": self.strings["btn_note_rename"], "callback": self._cb_note_rename_start, "args": (folder, name), "style": "primary"},
            {"text": self.strings["btn_note_delete"], "callback": self._cb_note_delete, "args": (folder, name), "style": "danger"},
        ])
        rows.append([{"text": self.strings["btn_back"], "callback": self._cb_folder_menu, "args": (folder, 0), "style": "danger"}])

        await call.edit(
            self.strings["note_menu"].format(
                name=_escape(name),
                folder=_escape(folder),
                groups=len(groups),
            ),
            reply_markup=rows,
        )

    async def _cb_note_menu(self, call: InlineCall, folder: str, name: str):
        await self._show_note_menu(call, folder, name)

    async def _cb_note_rename_start(self, call: InlineCall, folder: str, name: str):
        await call.edit(
            self.strings["note_menu"].format(name=_escape(name), folder=_escape(folder), groups=len(self._folders().get(folder, {}).get(name, []))),
            reply_markup=[
                [{"text": self.strings["btn_note_rename"], "input": self.strings["prompt_rename"], "handler": self._ih_note_rename, "args": (folder, name), "style": "primary"}],
                [{"text": self.strings["btn_back"], "callback": self._cb_note_menu, "args": (folder, name), "style": "danger"}],
            ],
        )

    async def _ih_note_rename(self, call: InlineCall, new_name: str, folder: str, name: str):
        new_name = new_name.strip()
        folders = self._folders()
        notes = folders.get(folder, {})
        if not new_name or name not in notes:
            await call.answer()
            return
        if new_name in notes and new_name != name:
            await call.edit(
                self.strings["exists"].format(name=_escape(new_name), folder=_escape(folder)),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_note_menu, "args": (folder, name), "style": "danger"}]],
            )
            return
        if new_name != name:
            notes[new_name] = notes.pop(name)
            self._save_folders()
        await call.edit(
            self.strings["renamed"].format(name=_escape(new_name)),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_note_menu, "args": (folder, new_name), "style": "danger"}]],
        )

    async def _show_note_add_to_folder(self, call: InlineCall, folder: str, name: str, page: int):
        folders = sorted(self._folders().keys())
        total = len(folders)
        total_pages = max(1, (total + SELECT_PER_PAGE - 1) // SELECT_PER_PAGE)
        page = max(0, min(page, total_pages - 1))
        start = page * SELECT_PER_PAGE
        chunk = folders[start:start + SELECT_PER_PAGE]

        rows = []
        for f in chunk:
            if f == folder:
                continue
            count = len(self._folders().get(f, {}))
            rows.append([{"text": f"{f} ({count})", "callback": self._cb_note_add_to_folder_done, "args": (folder, name, f), "style": "primary"}])

        nav_row = []
        if page > 0:
            nav_row.append({"text": self.strings["btn_left"], "callback": self._cb_note_add_to_folder_start, "args": (folder, name, page - 1), "style": "primary"})
        if page < total_pages - 1:
            nav_row.append({"text": self.strings["btn_right"], "callback": self._cb_note_add_to_folder_start, "args": (folder, name, page + 1), "style": "primary"})
        if nav_row:
            rows.append(nav_row)

        rows.append([{"text": self.strings["btn_back"], "callback": self._cb_note_menu, "args": (folder, name), "style": "danger"}])

        await call.edit(
            self.strings["select_folder"].format(page=page + 1, total_pages=total_pages),
            reply_markup=rows,
        )

    async def _cb_note_add_to_folder_start(self, call: InlineCall, folder: str, name: str, page: int = 0):
        await self._show_note_add_to_folder(call, folder, name, page)

    async def _cb_note_add_to_folder_done(self, call: InlineCall, src_folder: str, name: str, dst_folder: str):
        folders = self._folders()
        src_notes = folders.get(src_folder, {})
        groups = src_notes.get(name)
        if groups is None:
            await call.answer(re_sub_tags(self.strings["not_found"].format(name=name)), show_alert=True)
            return
        dst_notes = folders.setdefault(dst_folder, {})
        if name in dst_notes:
            await call.answer(re_sub_tags(self.strings["already_linked"].format(name=name, folder=dst_folder)), show_alert=True)
            return
        dst_notes[name] = [list(g) if isinstance(g, list) else g for g in groups]
        self._save_folders()
        await call.answer(re_sub_tags(self.strings["note_linked"].format(name=name, folder=dst_folder)), show_alert=True)
        await self._show_note_menu(call, dst_folder, name)

    async def _cb_note_send(self, call: InlineCall, folder: str, name: str):
        notes = self._folders().get(folder, {})
        groups = notes.get(name)
        if groups is None:
            await call.answer(re_sub_tags(self.strings["not_found"].format(name=name)), show_alert=True)
            return
        source_msg = getattr(call, "message", None)
        form = getattr(call, "form", None)
        form_chat = form.get("chat") if isinstance(form, dict) else None
        if source_msg is None and form_chat is None:
            await call.answer()
            return
        try:
            sent = await self._send_note_to(name, groups, message=source_msg, chat_id=form_chat)
        except Exception as e:
            logger.exception(f"[Note] inline send failed: {e}")
            sent = False
        if sent:
            await call.answer(re_sub_tags(self.strings["note_sent"].format(name=name)), show_alert=True)
        else:
            await call.answer(re_sub_tags(self.strings["storage_error"]), show_alert=True)

    async def _cb_note_add_media_start(self, call: InlineCall, folder: str, name: str):
        media = self._session.get("reply_media")
        if not media:
            await call.answer(re_sub_tags(self.strings["no_reply"]), show_alert=True)
            return
        try:
            reply = await self._client.get_messages(media["chat_id"], ids=media["message_id"])
        except Exception:
            reply = None
        if not reply or not reply.media or isinstance(reply.media, MessageMediaWebPage):
            await call.answer(re_sub_tags(self.strings["no_media"]), show_alert=True)
            return
        try:
            stored_ids = await self._store_media_to_storage(reply)
        except Exception as e:
            logger.exception(f"[Note] add media failed: {e}")
            await call.answer(re_sub_tags(self.strings["storage_error"]), show_alert=True)
            return
        folders = self._folders()
        folders.setdefault(folder, {}).setdefault(name, []).append(stored_ids)
        self._save_folders()
        await call.answer(re_sub_tags(self.strings["added"].format(name=name)), show_alert=True)
        await self._show_note_menu(call, folder, name)

    async def _cb_note_delete(self, call: InlineCall, folder: str, name: str):
        folders = self._folders()
        notes = folders.get(folder, {})
        groups = notes.get(name)
        if groups is None:
            await call.answer(re_sub_tags(self.strings["not_found"].format(name=name)), show_alert=True)
            return
        ids_to_delete = self._collect_ids_from_note(groups)
        try:
            await self._delete_messages_from_storage(ids_to_delete)
        except Exception as e:
            logger.warning(f"[Note] inline delete storage error '{name}': {e}")
        del notes[name]
        self._save_folders()
        await call.edit(
            self.strings["removed"].format(name=_escape(name)),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_folders, "args": (0,), "style": "danger"}]],
        )

    async def _cb_check_start(self, call: InlineCall):
        folders = self._folders()
        all_notes = [(folder, name, groups) for folder, notes in folders.items() for name, groups in notes.items()]
        total = len(all_notes)
        if total == 0:
            await call.answer(re_sub_tags(self.strings["no_notes"]), show_alert=True)
            return
        await call.edit(self.strings["check_start"].format(count=total), reply_markup=[])
        broken = []
        checked = 0
        me = getattr(self._client, "tg_id", None) or (await self._client.get_me()).id
        for folder, name, groups in all_notes:
            ids = self._collect_ids_from_note(groups)
            if not ids:
                broken.append((folder, name))
                checked += 1
                continue
            ok = True
            try:
                fetched = await self._get_messages_from_storage(ids)
                if isinstance(fetched, list):
                    medias = [m.media for m in fetched if m and m.media]
                else:
                    medias = [fetched.media] if fetched and fetched.media else []
                if not medias:
                    ok = False
                else:
                    if len(medias) > 1 and all(self._is_albumable(m) for m in medias):
                        sent = await self._send_with_flood_wait(self._client.send_file, me, medias)
                    else:
                        sent = []
                        for m in medias:
                            sent.append(await self._send_with_flood_wait(self._client.send_file, me, m))
                    sent_list = sent if isinstance(sent, list) else [sent]
                    sent_ids = [m.id for m in sent_list if m]
                    if sent_ids:
                        try:
                            await self._send_with_flood_wait(self._client.delete_messages, me, sent_ids, revoke=True)
                        except Exception:
                            pass
            except Exception as e:
                logger.warning(f"[Note] check failed for '{name}': {e}")
                ok = False
            if not ok:
                broken.append((folder, name))
            checked += 1

        if not broken:
            await call.edit(
                self.strings["check_result_ok"].format(checked=checked),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main, "style": "danger"}]],
            )
            return

        bad_list = "\n".join(f"• <code>{_escape(n)}</code> / <code>{_escape(f)}</code>" for f, n in broken)
        token = self._new_pending({"kind": "check_broken", "broken": broken})
        await call.edit(
            self.strings["check_result_bad"].format(checked=checked, broken=len(broken), bad_list=bad_list),
            reply_markup=[
                [{"text": self.strings["btn_check_cleanup"], "callback": self._cb_check_cleanup, "args": (token,), "style": "danger"}],
                [{"text": self.strings["btn_back"], "callback": self._cb_main, "style": "danger"}],
            ],
        )

    async def _cb_check_cleanup(self, call: InlineCall, token: str):
        pending = self._pending.pop(token, None)
        if not pending or pending.get("kind") != "check_broken":
            await call.answer()
            return
        broken = pending["broken"]
        folders = self._folders()
        removed = 0
        for folder, name in broken:
            notes = folders.get(folder, {})
            if name in notes:
                del notes[name]
                removed += 1
            if not notes and folder != DEFAULT_FOLDER:
                folders.pop(folder, None)
        self._save_folders()
        bad_list = "\n".join(f"• <code>{_escape(n)}</code> / <code>{_escape(f)}</code>" for f, n in broken)
        await call.edit(
            self.strings["check_cleaned"].format(count=removed, bad_list=bad_list),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main, "style": "danger"}]],
        )

    @loader.command(
        ru_doc="Менеджер заметок (инлайн + папки)",
        en_doc="Notes manager (inline + folders)",
    )
    async def note(self, message):
        """Manage notes"""
        args = utils.get_args_raw(message).strip()
        await self._get_premium_status()
        prefix = self.get_prefix()

        if not self._storage_topic or not self._asset_channel:
            await utils.answer(message, self._get_str("storage_error"))
            return

        if not args:
            media = await self._grab_reply_media(message)
            if media:
                self._session["reply_media"] = media
                await self.inline.form(
                    text=self.strings["save_menu"],
                    message=message,
                    reply_markup=[
                        [{"text": self.strings["btn_pick_folder"], "callback": self._cb_save_pick_folder, "args": (0,), "style": "primary"}],
                        [{"text": self.strings["btn_new_folder"], "callback": self._cb_save_new_folder_start, "style": "primary"}],
                        [{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}],
                    ],
                    silent=True,
                )
            else:
                self._session.pop("reply_media", None)
                await self.inline.form(
                    text=self._fmt_main(),
                    message=message,
                    reply_markup=self._markup_main(),
                    silent=True,
                )
            return

        parts = args.split(maxsplit=1)
        cmd = parts[0].lower()

        try:
            if cmd == "folder":
                name = parts[1].strip() if len(parts) > 1 else None
                if not name:
                    await utils.answer(message, self._get_str("name_required"))
                    return
                folders = self._folders()
                if name in folders:
                    await utils.answer(message, self._get_str("folder_exists").format(name=name))
                    return
                folders[name] = {}
                self._save_folders()
                await utils.answer(message, self._get_str("folder_created").format(name=name))
                return

            if cmd == "create":
                name = parts[1].strip() if len(parts) > 1 else None
                if not name:
                    await utils.answer(message, self._get_str("name_required"))
                    return
                reply = await message.get_reply_message()
                if not reply:
                    await utils.answer(message, self._get_str("no_reply"))
                    return
                if not reply.media or isinstance(reply.media, MessageMediaWebPage):
                    await utils.answer(message, self._get_str("no_media"))
                    return
                folders = self._folders()
                notes = folders.setdefault(DEFAULT_FOLDER, {})
                if name in notes:
                    await utils.answer(message, self._get_str("exists").format(name=name, folder=DEFAULT_FOLDER))
                    return
                stored_ids = await self._store_media_to_storage(reply)
                notes[name] = [stored_ids]
                self._save_folders()
                await utils.answer(message, self._get_str("created").format(name=name, folder=DEFAULT_FOLDER))
                return

            if cmd == "list":
                folders = self._folders()
                if not folders or not any(folders.values()):
                    await utils.answer(message, self._get_str("no_notes"))
                else:
                    lines = []
                    for folder in sorted(folders.keys()):
                        notes = folders[folder]
                        if not notes:
                            continue
                        lines.append(f"<b>{_escape(folder)}</b>")
                        lines.extend(f"• <code>{_escape(n)}</code>" for n in sorted(notes.keys()))
                    await utils.answer(
                        message,
                        "<b>Your notes:</b>\n<blockquote expandable>" + "\n".join(lines) + "</blockquote>",
                    )
                return

            name = args
            folder, groups = self._find_note(name)
            if folder is None:
                await utils.answer(message, self._get_str("not_found").format(name=name))
                return

            await message.delete()
            await self._send_note_to(name, groups, message=message)

        except Exception as e:
            logger.exception(f"[Note] Error: {e}")
            try:
                is_forum = await self._is_forum_chat(message)
                topic_id = self._get_topic_id(message) if is_forum else None
                await self._client.send_message(
                    message.chat_id,
                    self._get_str("storage_error"),
                    reply_to=topic_id if (is_forum and topic_id) else None,
                )
            except Exception:
                pass


def re_sub_tags(text: str) -> str:
    import re
    return re.sub(r"<[^>]+>", "", str(text))
