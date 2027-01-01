# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (2, 1, 8)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Twin/MetaBanner.jpeg
# pallet = #434971

import asyncio
import logging
import re
from datetime import datetime, timezone, timedelta

from telethon import TelegramClient
from telethon.sessions import StringSession
from telethon.tl.functions.account import UpdateProfileRequest, UpdateStatusRequest
from telethon.tl.types import Message
from telethon.errors import AuthKeyUnregisteredError, UserDeactivatedBanError

from telethon.tl.types import InputRichMessageHTML
from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from .. import loader, utils
from ..inline.types import InlineCall

logger = logging.getLogger(__name__)

STRING_SESSION_PATTERN = re.compile(r'1[A-Za-z0-9_-]{200,}={0,2}')


async def _answer_ui(message, text):
    markup = _rich_html(text)
    if "<" not in markup:
        markup = f"<b>{markup}</b>"
    if getattr(message, "inline_manager", None) is not None:
        return await message.edit(rich_html=markup)
    return await utils.answer(message, text, rich_message=markup)


def _rich_html(text):
    if not re.search(r"<(?:blockquote|pre|tg-|table|h[1-6])", text, re.I):
        heading, _, body = text.partition("\n")
        if body.strip() and re.fullmatch(r"<b>[^<>]+</b>", heading):
            text = f"{heading}<blockquote>{body.strip()}</blockquote>"
    parts = re.split(r"(<pre\b[^>]*>.*?</pre\s*>)", text, flags=re.I | re.S)
    for index in range(0, len(parts), 2):
        part = re.sub(r"(?:\r?\n[ \t]*|<br\s*/?>)+", "<br>", parts[index], flags=re.I)
        parts[index] = re.sub(r"^<br>|<br>$|(?<=</blockquote>)<br>|<br>(?=<blockquote\b)", "", part, flags=re.I)
    return "".join(parts)


@loader.tds
class Twin(loader.Module):
    """Twin account manager with auto-reply and online status control"""

    strings = {
        "media_updating": "Updating media…",
        "name": "Twin",
        
        "session_success": (
            "<b>Twin</b> | session connected\n"
            "<blockquote>"
            "<b>Account</b> | {name}\n"
            "<b>ID</b> | <code>{id}</code>"
            "</blockquote>\n"
            "<i>Press continue to open the settings</i>"
        ),
        "main_menu": (
            "<b>Twin</b> | account manager\n"
            "<blockquote>"
            "<b>Status</b> | {status}\n"
            "<b>Account</b> | {account}\n"
            "<b>Nickname</b> | {nickname}\n"
            "<b>Timezone</b> | UTC{timezone}\n"
            "<b>Auto-reply</b> | {autoreply}\n"
            "<b>Triggers</b> | {triggers}\n"
            "<b>Online mode</b> | {online}"
            "</blockquote>"
        ),
        "session_menu": (
            "<b>Twin</b> | session\n"
            "<blockquote>"
            "<b>Status</b> | {status}{info}"
            "</blockquote>"
        ),
        "settings_menu": (
            "<b>Twin</b> | settings\n"
            "<blockquote>"
            "<b>Nickname</b> | {nickname}\n"
            "<b>Timezone</b> | UTC{timezone}\n"
            "<b>Auto-reply text</b> | {text}\n"
            "<b>Media</b> | {media}"
            "</blockquote>"
        ),
        "nickname_menu": (
            "<b>Twin</b> | nickname\n"
            "<blockquote>"
            "<b>Current</b> | {nickname}\n"
            "<b>Format</b> | <code>{nickname} | HH:MM</code>"
            "</blockquote>"
        ),
        "timezone_menu": (
            "<b>Twin</b> | timezone\n"
            "<blockquote><b>Current</b> | UTC{timezone}</blockquote>"
        ),
        "text_menu": (
            "<b>Twin</b> | auto-reply text\n"
            "<blockquote><b>Current</b> | {text}</blockquote>"
        ),
        "media_menu": (
            "<b>Twin</b> | media\n"
            "<blockquote><b>Status</b> | {status}</blockquote>"
        ),
        "triggers_menu": (
            "<b>Twin</b> | triggers {count}/10\n"
            "<blockquote>{triggers}</blockquote>"
        ),
        "online_menu": (
            "<b>Twin</b> | online status\n"
            "<blockquote>"
            "<b>Current mode</b> | {mode}\n"
            "<b>Account visibility</b> | {visibility}"
            "</blockquote>"
        ),
        
        "btn_continue": "Continue",
        "btn_session": "Session",
        "btn_settings": "Settings",
        "btn_triggers": "Triggers",
        "btn_online": "Online",
        "btn_back": "Back",
        "btn_close": "Close",
        
        "btn_remove_session": "Remove Session",
        
        "btn_nickname": "Nickname",
        "btn_timezone": "Timezone",
        "btn_text": "Text",
        "btn_media": "Media",
        
        "btn_set_nickname": "Set Nickname",
        "btn_set_timezone": "Set Timezone",
        "btn_set_text": "Set Text",
        "btn_set_media": "Set Media",
        "btn_remove_media": "Remove Media",
        
        "btn_add_trigger": "Add Trigger",
        "btn_clear_triggers": "Clear All",
        
        "btn_enable_online": "Enable Online",
        "btn_disable_online": "Disable Online",
        
        "input_nickname": "Enter nickname template (without time):",
        "input_timezone": "Enter timezone offset (-12 to +12):",
        "input_text": "Enter auto-reply text (HTML supported):",
        "input_media": "Enter media URL:",
        "input_trigger": "Enter trigger words (space separated):",
        
        "status_connected": "Connected",
        "status_disconnected": "Disconnected",
        "status_not_set": "Not set",
        "status_enabled": "Enabled",
        "status_disabled": "Disabled",
        "status_online": "Online",
        "status_offline": "Offline",
        
        "session_removed": "Session removed",
        "session_invalid": "Invalid session: {error}",
        "session_info": "<b>Account</b> | {name}\n<b>ID</b> | {id}",
        "no_session": (
            "<b>No session</b>\n"
            "<blockquote>Reply to a StringSession with <code>.twin</code></blockquote>"
        ),
        
        "nickname_set": "Nickname set: {nickname}",
        "timezone_set": "Timezone set: UTC{timezone}",
        "timezone_invalid": "Invalid timezone. Use range: -12 to +12",
        "text_set": "Auto-reply text set",
        "media_set": "Media set successfully",
        "media_removed": "Media removed",
        
        "triggers_added": "Triggers added: {triggers}",
        "triggers_cleared": "All triggers cleared",
        "triggers_max": "Maximum 10 triggers reached",
        "triggers_list": "{triggers}",
        "triggers_empty": "No triggers set",
        
        "online_enabling": (
            "<b>Enabling online mode</b>\n"
            "<blockquote>Twin account will appear online</blockquote>"
        ),
        "online_disabling": (
            "<b>Disabling online mode</b>\n"
            "<blockquote>Twin account will go offline</blockquote>"
        ),
        
        "error_no_session": "No session configured",
        "error_not_connected": "Session not connected",
    }

    strings_ru = {
        "media_updating": "Обновляю медиа…",
        "session_success": (
            "<b>Twin</b> | сессия подключена\n"
            "<blockquote>"
            "<b>Аккаунт</b> | {name}\n"
            "<b>ID</b> | <code>{id}</code>"
            "</blockquote>\n"
            "<i>Нажмите продолжить, чтобы открыть настройки</i>"
        ),
        "main_menu": (
            "<b>Twin</b> | управление аккаунтом\n"
            "<blockquote>"
            "<b>Статус</b> | {status}\n"
            "<b>Аккаунт</b> | {account}\n"
            "<b>Никнейм</b> | {nickname}\n"
            "<b>Часовой пояс</b> | UTC{timezone}\n"
            "<b>Автоответ</b> | {autoreply}\n"
            "<b>Триггеры</b> | {triggers}\n"
            "<b>Режим онлайн</b> | {online}"
            "</blockquote>"
        ),
        "session_menu": (
            "<b>Twin</b> | сессия\n"
            "<blockquote>"
            "<b>Статус</b> | {status}{info}"
            "</blockquote>"
        ),
        "settings_menu": (
            "<b>Twin</b> | настройки\n"
            "<blockquote>"
            "<b>Никнейм</b> | {nickname}\n"
            "<b>Часовой пояс</b> | UTC{timezone}\n"
            "<b>Текст автоответа</b> | {text}\n"
            "<b>Медиа</b> | {media}"
            "</blockquote>"
        ),
        "nickname_menu": (
            "<b>Twin</b> | никнейм\n"
            "<blockquote>"
            "<b>Текущий</b> | {nickname}\n"
            "<b>Формат</b> | <code>{nickname} | ЧЧ:ММ</code>"
            "</blockquote>"
        ),
        "timezone_menu": (
            "<b>Twin</b> | часовой пояс\n"
            "<blockquote><b>Текущий</b> | UTC{timezone}</blockquote>"
        ),
        "text_menu": (
            "<b>Twin</b> | текст автоответа\n"
            "<blockquote><b>Текущий</b> | {text}</blockquote>"
        ),
        "media_menu": (
            "<b>Twin</b> | медиа\n"
            "<blockquote><b>Статус</b> | {status}</blockquote>"
        ),
        "triggers_menu": (
            "<b>Twin</b> | триггеры {count}/10\n"
            "<blockquote>{triggers}</blockquote>"
        ),
        "online_menu": (
            "<b>Twin</b> | онлайн статус\n"
            "<blockquote>"
            "<b>Текущий режим</b> | {mode}\n"
            "<b>Видимость аккаунта</b> | {visibility}"
            "</blockquote>"
        ),
        
        "btn_continue": "Продолжить",
        "btn_session": "Сессия",
        "btn_settings": "Настройки",
        "btn_triggers": "Триггеры",
        "btn_online": "Онлайн",
        "btn_back": "Назад",
        "btn_close": "Закрыть",
        
        "btn_remove_session": "Удалить сессию",
        
        "btn_nickname": "Никнейм",
        "btn_timezone": "Часовой пояс",
        "btn_text": "Текст",
        "btn_media": "Медиа",
        
        "btn_set_nickname": "Установить никнейм",
        "btn_set_timezone": "Установить пояс",
        "btn_set_text": "Установить текст",
        "btn_set_media": "Установить медиа",
        "btn_remove_media": "Удалить медиа",
        
        "btn_add_trigger": "Добавить триггер",
        "btn_clear_triggers": "Очистить все",
        
        "btn_enable_online": "Включить онлайн",
        "btn_disable_online": "Выключить онлайн",
        
        "input_nickname": "Введите шаблон никнейма (без времени):",
        "input_timezone": "Смещение часового пояса",
        "input_text": "Текст автоответа",
        "input_media": "Введите URL медиа:",
        "input_trigger": "Введите слова-триггеры (через пробел):",
        
        "status_connected": "Подключено",
        "status_disconnected": "Отключено",
        "status_not_set": "Не установлено",
        "status_enabled": "Включено",
        "status_disabled": "Выключено",
        "status_online": "Онлайн",
        "status_offline": "Оффлайн",
        
        "session_removed": "Сессия удалена",
        "session_invalid": "Неверная сессия: {error}",
        "session_info": "<b>Аккаунт</b> | {name}\n<b>ID</b> | {id}",
        "no_session": (
            "<b>Нет сессии</b>\n"
            "<blockquote>Ответьте на StringSession командой <code>.twin</code></blockquote>"
        ),
        
        "nickname_set": "Никнейм установлен: {nickname}",
        "timezone_set": "Часовой пояс установлен: UTC{timezone}",
        "timezone_invalid": "Неверный часовой пояс. Используйте диапазон: от -12 до +12",
        "text_set": "Текст автоответа установлен",
        "media_set": "Медиа успешно установлено",
        "media_removed": "Медиа удалено",
        
        "triggers_added": "Триггеры добавлены: {triggers}",
        "triggers_cleared": "Все триггеры очищены",
        "triggers_max": "Достигнут максимум в 10 триггеров",
        "triggers_list": "{triggers}",
        "triggers_empty": "Триггеры не установлены",
        
        "online_enabling": (
            "<b>Включаю режим онлайн</b>\n"
            "<blockquote>Twin аккаунт появится в сети</blockquote>"
        ),
        "online_disabling": (
            "<b>Выключаю режим онлайн</b>\n"
            "<blockquote>Twin аккаунт пропадет из сети</blockquote>"
        ),
        
        "error_no_session": "Сессия не настроена",
        "error_not_connected": "Сессия не подключена",
    }

    def __init__(self):
        self._twin_client = None
        self._twin_me = None
        self._nick_task = None
        self._online_task = None
        self._connected = False

    async def client_ready(self, client, db):
        self._client = client
        self._db = db
        
        if self._db.get(self.name, "session", None):
            asyncio.create_task(self._connect_twin())

    async def on_unload(self):
        await self._disconnect_twin()

    def _get_session(self):
        return self._db.get(self.name, "session", None)

    def _set_session(self, value):
        self._db.set(self.name, "session", value)

    def _get_timezone(self):
        return self._db.get(self.name, "timezone", 3)

    def _set_timezone(self, value):
        self._db.set(self.name, "timezone", value)

    def _get_nick_template(self):
        return self._db.get(self.name, "nick_template", "")

    def _set_nick_template(self, value):
        self._db.set(self.name, "nick_template", value)

    def _get_auto_text(self):
        return self._db.get(self.name, "auto_text", "")

    def _set_auto_text(self, value):
        self._db.set(self.name, "auto_text", value)

    def _get_media_url(self):
        return self._db.get(self.name, "media_url", "")

    def _set_media_url(self, value):
        self._db.set(self.name, "media_url", value)

    def _get_saved_msg_id(self):
        return self._db.get(self.name, "saved_msg_id", 0)

    def _set_saved_msg_id(self, value):
        self._db.set(self.name, "saved_msg_id", value)

    def _get_targets(self):
        return self._db.get(self.name, "targets", [])

    def _set_targets(self, value):
        self._db.set(self.name, "targets", value)

    def _get_keep_online(self):
        return self._db.get(self.name, "keep_online", False)

    def _set_keep_online(self, value):
        self._db.set(self.name, "keep_online", value)

    async def _connect_twin(self):
        session = self._get_session()
        if not session:
            return False

        try:
            self._twin_client = TelegramClient(
                StringSession(session),
                api_id=2040,
                api_hash="b18441a1ff607e10a989891a5462e627"
            )
            await self._twin_client.connect()
            
            if not await self._twin_client.is_user_authorized():
                raise AuthKeyUnregisteredError("Session expired")
            
            self._twin_me = await self._twin_client.get_me()
            self._connected = True
            
            if self._get_nick_template():
                await self._start_nick_loop()
            
            if self._get_keep_online():
                await self._start_online_loop()
            
            from telethon import events
            
            @self._twin_client.on(events.NewMessage(incoming=True))
            async def handler(event):
                await self._handle_twin_message(event)
            
            asyncio.create_task(self._twin_client.run_until_disconnected())
            
            logger.info(f"[TWIN] Connected: {self._twin_me.first_name}")
            return True
            
        except AuthKeyUnregisteredError:
            self._connected = False
            self._set_session(None)
            logger.error("[TWIN] Session revoked")
            return False
        except UserDeactivatedBanError:
            self._connected = False
            self._set_session(None)
            logger.error("[TWIN] Account banned")
            return False
        except Exception as e:
            self._connected = False
            logger.error(f"[TWIN] Connection error: {e}")
            return False

    async def _disconnect_twin(self):
        if self._nick_task:
            self._nick_task.cancel()
            try:
                await self._nick_task
            except asyncio.CancelledError:
                pass
            self._nick_task = None

        if self._online_task:
            self._online_task.cancel()
            try:
                await self._online_task
            except asyncio.CancelledError:
                pass
            self._online_task = None

        if self._twin_client:
            try:
                await self._twin_client.disconnect()
            except:
                pass
            self._twin_client = None
        
        self._twin_me = None
        self._connected = False

    async def _start_nick_loop(self):
        if self._nick_task and not self._nick_task.done():
            return
        self._nick_task = asyncio.create_task(self._nick_update_loop())

    async def _stop_nick_loop(self):
        if self._nick_task:
            self._nick_task.cancel()
            try:
                await self._nick_task
            except asyncio.CancelledError:
                pass
            self._nick_task = None

    async def _start_online_loop(self):
        if self._online_task and not self._online_task.done():
            return
        self._online_task = asyncio.create_task(self._online_update_loop())

    async def _stop_online_loop(self):
        if self._online_task:
            self._online_task.cancel()
            try:
                await self._online_task
            except asyncio.CancelledError:
                pass
            self._online_task = None

    async def _nick_update_loop(self):
        while self._connected and self._get_nick_template():
            try:
                offset = self._get_timezone()
                tz = timezone(timedelta(hours=offset))
                now = datetime.now(tz)
                time_str = now.strftime("%H:%M")
                
                new_nick = f"{self._get_nick_template()} | {time_str}"
                
                await self._twin_client(UpdateProfileRequest(first_name=new_nick[:64]))
                
                seconds_to_wait = 60 - now.second - (now.microsecond / 1_000_000)
                if seconds_to_wait < 1:
                    seconds_to_wait = 60
                
                await asyncio.sleep(seconds_to_wait)
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"[TWIN] Nick update error: {e}")
                await asyncio.sleep(60)

    async def _online_update_loop(self):
        while self._connected and self._get_keep_online():
            try:
                await self._twin_client(UpdateStatusRequest(offline=False))
                await asyncio.sleep(15)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"[TWIN] Online update error: {e}")
                await asyncio.sleep(30)

    async def _handle_twin_message(self, event):
        if not self._connected:
            return
        
        message = event.message
        
        if message.out:
            return
        
        targets = self._get_targets()
        auto_text = self._get_auto_text()
        
        if not targets or not auto_text:
            return
        
        msg_text = (message.text or "").lower()
        if not msg_text:
            return
        
        triggered = False
        for target in targets:
            if target.lower() in msg_text:
                triggered = True
                break
        
        if not triggered:
            return
        
        try:
            media = None
            media_url = self._get_media_url()
            
            if media_url:
                if media_url.startswith("saved:"):
                    msg_id = self._get_saved_msg_id()
                    if msg_id:
                        saved_msg = await self._client.get_messages("me", ids=msg_id)
                        if saved_msg and saved_msg.media:
                            media = saved_msg.media
                else:
                    media = media_url
            
            if media:
                await message.reply(auto_text, file=media, parse_mode="html")
            else:
                await message.reply(auto_text, parse_mode="html")
                
        except Exception as e:
            logger.error(f"[TWIN] Auto-reply error: {e}")

    def _get_main_markup(self):
        return [
            [
                {"text": self.strings["btn_session"], "callback": self._cb_session_menu, "style": "primary"},
                {"text": self.strings["btn_settings"], "callback": self._cb_settings_menu, "style": "primary"},
            ],
            [
                {"text": self.strings["btn_triggers"], "callback": self._cb_triggers_menu, "style": "primary"},
                {"text": self.strings["btn_online"], "callback": self._cb_online_toggle, "style": "success" if not self._get_keep_online() else "danger"},
            ],
            [
                {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
            ],
        ]

    def _format_main_text(self):
        status = self.strings["status_connected"] if self._connected else self.strings["status_disconnected"]
        account = f"{self._twin_me.first_name} ({self._twin_me.id})" if self._twin_me else self.strings["status_not_set"]
        nickname = self._get_nick_template() or self.strings["status_not_set"]
        
        tz = self._get_timezone()
        tz_str = f"+{tz}" if tz >= 0 else str(tz)
        
        autoreply = self.strings["status_enabled"] if self._get_auto_text() else self.strings["status_disabled"]
        triggers = f"{len(self._get_targets())}/10"
        online = self.strings["status_enabled"] if self._get_keep_online() else self.strings["status_disabled"]
        
        return self.strings["main_menu"].format(
            status=status,
            account=account,
            nickname=nickname,
            timezone=tz_str,
            autoreply=autoreply,
            triggers=triggers,
            online=online
        )

    async def _cb_main_menu(self, call: InlineCall):
        await self._edit_rich(
            call,
            self._format_main_text(),
            reply_markup=self._get_main_markup()
        )

    async def _cb_session_menu(self, call: InlineCall):
        status = self.strings["status_connected"] if self._connected else self.strings["status_disconnected"]
        info = ""
        if self._twin_me:
            info = "\n" + self.strings["session_info"].format(
                name=self._twin_me.first_name,
                id=self._twin_me.id
            )
        
        markup = [
            [
                {"text": self.strings["btn_remove_session"], "callback": self._cb_remove_session, "style": "danger"}
            ],
            [
                {"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}
            ],
        ]
        
        await self._edit_rich(
            call,
            self.strings["session_menu"].format(status=status, info=info),
            reply_markup=markup
        )

    async def _cb_remove_session(self, call: InlineCall):
        await self._disconnect_twin()
        self._set_session(None)
        self._set_nick_template("")
        self._set_keep_online(False)
        await call.answer(self.strings["session_removed"], show_alert=True)
        await call.delete()

    async def _cb_settings_menu(self, call: InlineCall):
        nickname = self._get_nick_template() or self.strings["status_not_set"]
        
        tz = self._get_timezone()
        tz_str = f"+{tz}" if tz >= 0 else str(tz)
        
        text = self._get_auto_text()
        text = text[:50] + "..." if len(text) > 50 else (text or self.strings["status_not_set"])
        media = self.strings["status_enabled"] if self._get_media_url() else self.strings["status_disabled"]
        
        markup = [
            [
                {"text": self.strings["btn_nickname"], "callback": self._cb_nickname_menu, "style": "primary"},
            ],
            [
                {"text": self.strings["btn_timezone"], "callback": self._cb_timezone_menu, "style": "primary"},
            ],
            [
                {"text": self.strings["btn_text"], "callback": self._cb_text_menu, "style": "primary"},
            ],
            [
                {"text": self.strings["btn_media"], "callback": self._cb_media_menu, "style": "primary"},
            ],
            [
                {"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}
            ],
        ]
        
        await self._edit_rich(
            call,
            self.strings["settings_menu"].format(
                nickname=nickname,
                timezone=tz_str,
                text=text,
                media=media
            ),
            reply_markup=markup
        )

    async def _cb_nickname_menu(self, call: InlineCall):
        nickname = self._get_nick_template() or self.strings["status_not_set"]
        
        markup = [
            [
                {"text": self.strings["btn_set_nickname"], "input": self.strings["input_nickname"], "handler": self._cb_set_nickname, "style": "success"}
            ],
            [
                {"text": self.strings["btn_back"], "callback": self._cb_settings_menu, "style": "danger"}
            ],
        ]
        
        await self._edit_rich(
            call,
            self.strings["nickname_menu"].format(nickname=nickname),
            reply_markup=markup
        )

    async def _cb_timezone_menu(self, call: InlineCall):
        tz = self._get_timezone()
        tz_str = f"+{tz}" if tz >= 0 else str(tz)
        
        markup = [
            [
                {"text": self.strings["btn_set_timezone"], "input": self.strings["input_timezone"], "handler": self._cb_set_timezone, "style": "success"}
            ],
            [
                {"text": self.strings["btn_back"], "callback": self._cb_settings_menu, "style": "danger"}
            ],
        ]
        
        await self._edit_rich(
            call,
            self.strings["timezone_menu"].format(timezone=tz_str),
            reply_markup=markup
        )

    async def _cb_text_menu(self, call: InlineCall):
        text = self._get_auto_text() or self.strings["status_not_set"]
        
        markup = [
            [
                {"text": self.strings["btn_set_text"], "input": self.strings["input_text"], "handler": self._cb_set_text, "style": "success"}
            ],
            [
                {"text": self.strings["btn_back"], "callback": self._cb_settings_menu, "style": "danger"}
            ],
        ]
        
        await self._edit_rich(
            call,
            self.strings["text_menu"].format(text=text),
            reply_markup=markup
        )

    async def _cb_media_menu(self, call: InlineCall):
        status = self.strings["status_enabled"] if self._get_media_url() else self.strings["status_disabled"]
        
        markup = [
            [
                {"text": self.strings["btn_set_media"], "input": self.strings["input_media"], "handler": self._cb_set_media, "style": "success"}
            ],
        ]
        
        if self._get_media_url():
            markup.append([
                {"text": self.strings["btn_remove_media"], "callback": self._cb_remove_media, "style": "danger"}
            ])
        
        markup.append([
            {"text": self.strings["btn_back"], "callback": self._cb_settings_menu, "style": "danger"}
        ])
        
        await self._edit_rich(
            call,
            self.strings["media_menu"].format(status=status),
            reply_markup=markup
        )

    async def _cb_set_nickname(self, call: InlineCall, nickname: str):
        self._set_nick_template(nickname.strip())
        
        if self._connected:
            await self._stop_nick_loop()
            if nickname.strip():
                await self._start_nick_loop()
        
        await call.answer(self.strings["nickname_set"].format(nickname=nickname.strip()), show_alert=True)
        await self._cb_nickname_menu(call)

    async def _cb_set_timezone(self, call: InlineCall, timezone: str):
        try:
            tz = int(timezone.replace("+", ""))
            if not -12 <= tz <= 12:
                raise ValueError
            
            self._set_timezone(tz)
            tz_str = f"+{tz}" if tz >= 0 else str(tz)
            await call.answer(self.strings["timezone_set"].format(timezone=tz_str), show_alert=True)
            await self._cb_timezone_menu(call)
        except ValueError:
            await call.answer(self.strings["timezone_invalid"], show_alert=True)

    async def _cb_set_text(self, call: InlineCall, text: str):
        self._set_auto_text(text.strip())
        await call.answer(self.strings["text_set"], show_alert=True)
        await self._cb_text_menu(call)

    async def _cb_set_media(self, call: InlineCall, url: str):
        await self._replace_media(call, url.strip())

    async def _cb_remove_media(self, call: InlineCall):
        await self._replace_media(call, "")

    async def _replace_media(self, call, url):
        old_msg_id = self._get_saved_msg_id()
        if old_msg_id:
            await self._edit_rich(call, self.strings["media_updating"], reply_markup=[])
            try:
                old_msg = await self._client.get_messages("me", ids=old_msg_id)
                if old_msg:
                    await old_msg.delete()
            except Exception:
                pass
        self._set_saved_msg_id(0)
        self._set_media_url(url)
        await self._cb_media_menu(call)
        await call.answer(self.strings["media_set" if url else "media_removed"], show_alert=True)

    async def _cb_triggers_menu(self, call: InlineCall):
        targets = self._get_targets()
        count = len(targets)
        
        if targets:
            triggers_text = self.strings["triggers_list"].format(triggers=", ".join(targets))
        else:
            triggers_text = self.strings["triggers_empty"]
        
        markup = []
        
        if count < 10:
            markup.append([
                {"text": self.strings["btn_add_trigger"], "input": self.strings["input_trigger"], "handler": self._cb_add_trigger, "style": "success"}
            ])
        
        if targets:
            markup.append([
                {"text": self.strings["btn_clear_triggers"], "callback": self._cb_clear_triggers, "style": "danger"}
            ])
        
        markup.append([
            {"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}
        ])
        
        await self._edit_rich(
            call,
            self.strings["triggers_menu"].format(count=count, triggers=triggers_text),
            reply_markup=markup
        )

    async def _cb_add_trigger(self, call: InlineCall, triggers: str):
        new_triggers = triggers.strip().split()
        current = self._get_targets()
        
        available = 10 - len(current)
        if available <= 0:
            await call.answer(self.strings["triggers_max"], show_alert=True)
            return
        
        added = []
        for t in new_triggers[:available]:
            if t.lower() not in [x.lower() for x in current]:
                current.append(t)
                added.append(t)
        
        self._set_targets(current)
        
        await call.answer(
            self.strings["triggers_added"].format(triggers=", ".join(added) if added else "none"),
            show_alert=True
        )
        await self._cb_triggers_menu(call)

    async def _cb_clear_triggers(self, call: InlineCall):
        self._set_targets([])
        await call.answer(self.strings["triggers_cleared"], show_alert=True)
        await self._cb_triggers_menu(call)

    async def _cb_online_toggle(self, call: InlineCall):
        if not self._connected:
            await call.answer(self.strings["error_not_connected"], show_alert=True)
            return
        
        is_online = self._get_keep_online()
        
        if is_online:
            await self._edit_rich(call, self.strings["online_disabling"])
            self._set_keep_online(False)
            await self._stop_online_loop()
            await self._twin_client(UpdateStatusRequest(offline=True))
            await asyncio.sleep(1)
            await self._edit_rich(
                call,
                text=self._format_main_text(),
                reply_markup=self._get_main_markup()
            )
        else:
            await self._edit_rich(call, self.strings["online_enabling"])
            await self._twin_client(UpdateStatusRequest(offline=False))
            self._set_keep_online(True)
            await self._start_online_loop()
            await asyncio.sleep(1)
            await self._edit_rich(
                call,
                text=self._format_main_text(),
                reply_markup=self._get_main_markup()
            )

    async def _cb_close(self, call: InlineCall):
        await call.delete()

    @loader.command(
        ru_doc="Управление аккаунтами Twin",
        en_doc="Twin account management",
    )
    async def twin(self, message: Message):
        """Twin account management"""
        reply = await message.get_reply_message()
        
        if reply and reply.text:
            match = STRING_SESSION_PATTERN.search(reply.text)
            if match:
                session_str = match.group(0)
                self._set_session(session_str)
                
                success = await self._connect_twin()
                
                if success:
                    await self._form_rich(
                        text=self.strings["session_success"].format(
                            name=self._twin_me.first_name,
                            id=self._twin_me.id
                        ),
                        message=message,
                        reply_markup=[
                            [
                                {"text": self.strings["btn_continue"], "callback": self._cb_main_menu, "style": "success"}
                            ],
                        ],
                        silent=True,
                    )
                    return
                else:
                    self._set_session(None)
                    await _answer_ui(
                        message,
                        self.strings["session_invalid"].format(error="Connection failed")
                    )
                    return
        
        if not self._get_session():
            await _answer_ui(message, self.strings["no_session"])
            return
        
        await self._form_rich(
            text=self._format_main_text(),
            message=message,
            reply_markup=self._get_main_markup(),
            silent=True,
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
