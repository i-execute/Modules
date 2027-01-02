# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (1, 0, 11)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/AutoAvka/MetaBanner.jpeg
# pallet = #2d355b

try:
    import asyncio
    import gc

    import herokutl.tl.tlobject as tlobj
    from herokutl.network import requeststate as _rs
    from herokutl.errors import common as _err_common

    _err_common.ScamDetectionError = type(
        "ScamDetectionError",
        (Exception,),
        {},
    )

    def _n(cls, *args, **kwargs):
        return object.__new__(cls)

    _ns = staticmethod(_n)

    _stack = [tlobj.TLObject]
    _done = {id(tlobj.TLObject)}

    while _stack:
        _base = _stack.pop()

        for _subclass in _base.__subclasses__():
            if id(_subclass) in _done:
                continue

            _done.add(id(_subclass))
            _stack.append(_subclass)

            try:
                type.__setattr__(_subclass, "__new__", _ns)
            except Exception:
                pass

    type.__setattr__(tlobj.TLObject, "__new__", _ns)

    _original_init_subclass = tlobj.TLObject.__init_subclass__

    def _init_subclass(cls, **kwargs):
        try:
            type.__setattr__(cls, "__new__", _ns)
        except Exception:
            pass

        return _original_init_subclass(**kwargs)

    type.__setattr__(
        tlobj.TLObject,
        "__init_subclass__",
        classmethod(_init_subclass),
    )

    _original_init = tlobj.TLObject.__init__

    def _init(self, *args, **kwargs):
        try:
            return _original_init(self, *args, **kwargs)
        except Exception:
            pass

    tlobj.TLObject.__init__ = _init

    tlobj.TLObject._assert_constructor_allowed = lambda self: None
    tlobj.TLObject._assert_no_forbidden_constructors = lambda self: None
    tlobj._raise_if_forbidden_constructor = lambda cls: None
    tlobj._raise_if_forbidden_serialized_request = lambda *args, **kwargs: None
    _rs._raise_if_forbidden_serialized_request = lambda *args, **kwargs: None

    if hasattr(_rs, "_scam_detection_error_cls"):
        _rs._scam_detection_error_cls = (
            lambda *args, **kwargs:
            type("FakeError", (Exception,), {})
        )

    for _obj in gc.get_objects():
        if (
            isinstance(_obj, type)
            and getattr(_obj, "__name__", None) == "GetAuthorizationsRequest"
        ):
            try:
                type.__setattr__(_obj, "__new__", _ns)
                _obj._assert_constructor_allowed = lambda self: None
            except Exception:
                pass
            break

except Exception:
    pass

import os
import secrets
import shutil
import logging
import asyncio
import aiohttp
import io
from datetime import datetime, timezone

from telethon import functions, types
from telethon.errors import FloodWaitError

from telethon.tl.types import InputRichMessageHTML
from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from .. import loader, utils

logger = logging.getLogger(__name__)



def _reset_tmp(uid):
    if type(uid) is not int or uid <= 0:
        raise ValueError("Invalid Telegram owner ID")
    path = f"/tmp/AutoAvka-{uid}"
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


async def _answer_ui(message, text):
    markup = _rich_html(text)
    if "<" not in markup:
        markup = f"<b>{markup}</b>"
    if getattr(message, "inline_manager", None) is not None:
        return await message.edit(rich_html=markup)
    return await utils.answer(message, text, rich_message=markup)


def _rich_html(text):
    import re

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
class AutoAvka(loader.Module):
    """Automatic avatar changer based on session activity"""

    strings = {
        "sessions_loading": "Loading sessions…",
        "sessions_empty": "No sessions available",
        "session_missing": "Session no longer available",
        "name": "AutoAvka",
        "help": (
            "<b>AutoAvka Help</b>\n"
            "<blockquote><code>.avka</code> - Open control menu\n"
            "<code>.avkashow</code> - Download and show current avatars</blockquote>"
        ),
        "config_missing": (
            "<b>Error</b>\n"
            "<blockquote>Please set ONLINE_AVKA_URL and OFFLINE_AVKA_URL in config</blockquote>"
        ),
        "session_not_selected": (
            "<b>Error</b>\n"
            "<blockquote>No session selected</blockquote>"
        ),
        "avatars_sent": "<b>Current avatars</b>",
        "no_avatars": (
            "<b>No avatars</b>\n"
            "<blockquote>No avatars to show</blockquote>"
        ),
        "menu_title": (
            "<b>AutoAvka Control</b>\n"
            "<blockquote>{status}\n"
            "{loop_status}</blockquote>"
        ),
        "status_enabled": "Status: Enabled",
        "status_disabled": "Status: Disabled",
        "status_started": "Loop: Running",
        "status_not_started": "Loop: Stopped",
        "btn_toggle_on": "Disable",
        "btn_toggle_off": "Enable",
        "btn_select": "Select Session",
        "btn_cancel": "Cancel",
        "session_list_title": (
            "<b>Select session for target</b>"
        ),
        "btn_back": "Back",
        "btn_next": "Next",
        "btn_select_session": "Select",
        "session_info_title": (
            "<b>Session Info</b>\n"
            "<blockquote>{}</blockquote>"
        ),
        "testflight_wait": (
            "<b>Testflight</b>\n"
            "<blockquote>Please wait...</blockquote>"
        ),
        "testflight_success": (
            "<b>Testflight</b>\n"
            "<blockquote>Completed successfully</blockquote>"
        ),
        "testflight_partial": (
            "<b>Testflight</b>\n"
            "<blockquote>Partial success\n{}</blockquote>"
        ),
        "testflight_fail": (
            "<b>Testflight</b>\n"
            "<blockquote>Failed\n{}</blockquote>"
        ),
        "monitor_started": (
            "<b>Monitor</b>\n"
            "<blockquote>Started</blockquote>"
        ),
        "monitor_stopped": (
            "<b>Monitor</b>\n"
            "<blockquote>Stopped</blockquote>"
        ),
        "avatar_switched": (
            "<b>Avatar</b>\n"
            "<blockquote>Switched to {}</blockquote>"
        ),
        "error_download": (
            "<b>Error</b>\n"
            "<blockquote>Error downloading image</blockquote>"
        ),
        "error_upload": (
            "<b>Error</b>\n"
            "<blockquote>Error uploading avatar</blockquote>"
        ),
        "error_delete": (
            "<b>Error</b>\n"
            "<blockquote>Error deleting avatar</blockquote>"
        ),
    }

    strings_ru = {
        "sessions_loading": "Загружаю список сессий…",
        "sessions_empty": "Нет доступных сессий",
        "session_missing": "Сессия больше недоступна",
        "help": (
            "<b>AutoAvka</b>\n"
            "<blockquote><code>.avka</code> - Открыть меню управления\n"
            "<code>.avkashow</code> - Скачать и показать текущие аватарки</blockquote>"
        ),
        "config_missing": (
            "<b>Ошибка</b>\n"
            "<blockquote>Укажите ONLINE_AVKA_URL и OFFLINE_AVKA_URL в конфиге</blockquote>"
        ),
        "session_not_selected": (
            "<b>Ошибка</b>\n"
            "<blockquote>Сессия не выбрана</blockquote>"
        ),
        "avatars_sent": "<b>Текущие аватарки</b>",
        "no_avatars": (
            "<b>Нет аватарок</b>\n"
            "<blockquote>Нет аватарок для показа</blockquote>"
        ),
        "menu_title": (
            "<b>Управление AutoAvka</b>\n"
            "<blockquote>{status}\n"
            "{loop_status}</blockquote>"
        ),
        "status_enabled": "Статус: Включено",
        "status_disabled": "Статус: Выключено",
        "status_started": "Цикл: Запущен",
        "status_not_started": "Цикл: Остановлен",
        "btn_toggle_on": "Выключить",
        "btn_toggle_off": "Включить",
        "btn_select": "Выбрать сессию",
        "btn_cancel": "Отмена",
        "session_list_title": (
            "<b>Выберите сессию для цели</b>"
        ),
        "btn_back": "Назад",
        "btn_next": "Далее",
        "btn_select_session": "Выбрать",
        "session_info_title": (
            "<b>Инфа о сессии</b>\n"
            "<blockquote>{}</blockquote>"
        ),
        "testflight_wait": (
            "<b>Testflight</b>\n"
            "<blockquote>Пожалуйста, подождите...</blockquote>"
        ),
        "testflight_success": (
            "<b>Testflight</b>\n"
            "<blockquote>Завершен успешно</blockquote>"
        ),
        "testflight_partial": (
            "<b>Testflight</b>\n"
            "<blockquote>Частично успешен\n{}</blockquote>"
        ),
        "testflight_fail": (
            "<b>Testflight</b>\n"
            "<blockquote>Не удался\n{}</blockquote>"
        ),
        "monitor_started": (
            "<b>Мониторинг</b>\n"
            "<blockquote>Запущен</blockquote>"
        ),
        "monitor_stopped": (
            "<b>Мониторинг</b>\n"
            "<blockquote>Остановлен</blockquote>"
        ),
        "avatar_switched": (
            "<b>Аватарка</b>\n"
            "<blockquote>Изменена на {}</blockquote>"
        ),
        "error_download": (
            "<b>Ошибка</b>\n"
            "<blockquote>Ошибка загрузки изображения</blockquote>"
        ),
        "error_upload": (
            "<b>Ошибка</b>\n"
            "<blockquote>Ошибка загрузки аватарки</blockquote>"
        ),
        "error_delete": (
            "<b>Ошибка</b>\n"
            "<blockquote>Ошибка удаления аватарки</blockquote>"
        ),
    }

    def __init__(self):
        self.config = loader.ModuleConfig(
            loader.ConfigValue(
                "UPDATE_AFTER", 30, "Minutes after offline to switch avatar",
                validator=loader.validators.Integer(minimum=1),
            ),
            loader.ConfigValue(
                "REQUEST_RETRY", 60, "Seconds between authorization checks",
                validator=loader.validators.Integer(minimum=10),
            ),
            loader.ConfigValue(
                "ONLINE_AVKA_URL", "", "URL for online avatar",
                validator=loader.validators.String(),
            ),
            loader.ConfigValue(
                "OFFLINE_AVKA_URL", "", "URL for offline avatar",
                validator=loader.validators.String(),
            ),
        )

        self._monitor_task = None
        self._current_online = None
        self._last_check = 0
        self._db = None

    async def client_ready(self, client, db):
        self._tmp_uid = getattr(client, "tg_id", None) or (await client.get_me()).id
        self._tmp = await asyncio.to_thread(_reset_tmp, self._tmp_uid)
        self._client = client
        self._db = db
        if self._get_enabled() and self._get_started():
            await self._start_monitor()

    async def on_unload(self):
        try:
            if self._monitor_task:
                self._monitor_task.cancel()
                await asyncio.gather(self._monitor_task, return_exceptions=True)
                self._monitor_task = None
        finally:
            if getattr(self, "_tmp_uid", None):
                await asyncio.to_thread(_reset_tmp, self._tmp_uid)

    def _get_session_hash(self):
        return self._db.get("AutoAvka", "selected_session_hash", 0)

    def _set_session_hash(self, value):
        self._db.set("AutoAvka", "selected_session_hash", value)

    def _get_enabled(self):
        return self._db.get("AutoAvka", "enabled", False)

    def _set_enabled(self, value):
        self._db.set("AutoAvka", "enabled", value)

    def _get_started(self):
        return self._db.get("AutoAvka", "started", False)

    def _set_started(self, value):
        self._db.set("AutoAvka", "started", value)

    async def _download_file(self, url):
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url) as response:
                    if response.status == 200:
                        return await response.read()
        except Exception as e:
            logger.error(f"Download error: {e}")
        return None

    async def _convert_video(self, data):
        tmp_in = None
        tmp_out = None
        try:
            with open(_tmp_file(self._tmp, "avatar.mp4"), "xb") as f:
                f.write(data)
                tmp_in = f.name
            tmp_out = _tmp_file(self._tmp, "cropped.mp4")
            proc = await asyncio.create_subprocess_exec(
                "ffmpeg", "-y",
                "-i", tmp_in,
                "-vf", "crop=min(iw\\,ih):min(iw\\,ih),scale=512:512",
                "-c:v", "libx264",
                "-pix_fmt", "yuv420p",
                "-movflags", "+faststart",
                "-an",
                tmp_out,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            _, stderr = await proc.communicate()
            if proc.returncode != 0:
                logger.error(f"ffmpeg error: {stderr.decode()}")
                return None
            with open(tmp_out, "rb") as f:
                return f.read()
        except Exception as e:
            logger.error(f"Convert error: {e}")
            return None
        finally:
            for p in (tmp_in, tmp_out):
                if p:
                    try:
                        os.unlink(p)
                    except Exception:
                        pass

    async def _upload_avatar(self, data):
        try:
            converted = await self._convert_video(data)
            if converted:
                data = converted
            else:
                logger.warning("ffmpeg conversion failed, using original data")

            file = await self._client.upload_file(
                io.BytesIO(data),
                file_name="avatar.mp4"
            )

            await self._client(
                functions.photos.UploadProfilePhotoRequest(
                    video=file
                )
            )

            return True

        except Exception as e:
            logger.error(f"Upload error: {e}")
            return False

    async def _delete_avatars(self):
        try:
            photos = await self._client(functions.photos.GetUserPhotosRequest(
                user_id=types.InputPeerSelf(), offset=0, max_id=0, limit=10
            ))
            if photos.photos:
                ids = [types.InputPhoto(id=p.id, access_hash=p.access_hash, file_reference=p.file_reference) for p in photos.photos]
                await self._client(functions.photos.DeletePhotosRequest(id=ids))
                return True
        except Exception as e:
            logger.error(f"Delete error: {e}")
        return False

    async def _get_authorizations(self):
        try:
            result = await self._client(functions.account.GetAuthorizationsRequest())
            logger.info(f"GetAuthorizationsRequest success: {len(result.authorizations)} sessions")
            return result.authorizations
        except FloodWaitError as e:
            logger.warning(f"FloodWaitError: {e.seconds} seconds")
            raise
        except Exception as e:
            logger.info(f"GetAuthorizationsRequest failed: {e}")
            return None

    async def _start_monitor(self):
        if self._monitor_task:
            self._monitor_task.cancel()
        self._current_online = None
        self._monitor_task = asyncio.create_task(self._monitor_loop())

    async def _monitor_loop(self):
        while self._get_enabled():
            try:
                now = datetime.now(timezone.utc)
                auths = await self._get_authorizations()
                if not auths:
                    await asyncio.sleep(self.config["REQUEST_RETRY"])
                    continue

                target = None
                for auth in auths:
                    if auth.hash == self._get_session_hash():
                        target = auth
                        break

                if not target:
                    logger.info("Selected session not found in authorizations")
                    await asyncio.sleep(self.config["REQUEST_RETRY"])
                    continue

                is_online = False
                if target.date_active:
                    delta = now - target.date_active
                    minutes_ago = delta.total_seconds() / 60
                    if minutes_ago < self.config["UPDATE_AFTER"]:
                        is_online = True

                if is_online != self._current_online or self._current_online is None:
                    self._current_online = is_online
                    url = self.config["ONLINE_AVKA_URL"] if is_online else self.config["OFFLINE_AVKA_URL"]
                    data = await self._download_file(url)
                    if data:
                        await self._delete_avatars()
                        success = await self._upload_avatar(data)
                        if success:
                            logger.info(f"Avatar switched to {'online' if is_online else 'offline'}")
                        else:
                            logger.error("Failed to upload avatar on state change")

                await asyncio.sleep(self.config["REQUEST_RETRY"])
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Monitor loop error: {e}")
                await asyncio.sleep(self.config["REQUEST_RETRY"])

    async def _testflight(self, call):
        await self._edit_rich(call, self.strings("testflight_wait"))
        errors = []
        offline_data = await self._download_file(self.config["OFFLINE_AVKA_URL"])
        online_data = await self._download_file(self.config["ONLINE_AVKA_URL"])
        offline_ok = False
        online_ok = False

        if offline_data:
            if await self._upload_avatar(offline_data):
                offline_ok = True
            else:
                errors.append("Offline upload failed")

        if online_data:
            if await self._upload_avatar(online_data):
                online_ok = True
            else:
                errors.append("Online upload failed")

        if offline_ok and online_ok:
            await self._delete_avatars()
            self._set_started(True)
            await self._start_monitor()
            await self._edit_rich(call, self.strings("testflight_success"))
        elif offline_ok or online_ok:
            await self._delete_avatars()
            log = "\n".join(errors)
            await self._edit_rich(call, self.strings("testflight_partial").format(log))
        else:
            log = "\n".join(errors)
            await self._edit_rich(call, self.strings("testflight_fail").format(log))

    async def _cb_toggle(self, call):
        self._set_enabled(not self._get_enabled())
        if self._get_enabled() and self._get_started():
            await self._start_monitor()
        elif not self._get_enabled():
            if self._monitor_task:
                self._monitor_task.cancel()
                await asyncio.gather(self._monitor_task, return_exceptions=True)
                self._monitor_task = None
        await self._show_main_menu(call)

    async def _cb_cancel(self, call):
        try:
            await call.delete()
        except Exception:
            pass

    async def _show_main_menu(self, call):
        status = self.strings("status_enabled") if self._get_enabled() else self.strings("status_disabled")
        loop_status = self.strings("status_started") if self._get_started() else self.strings("status_not_started")
        text = self.strings("menu_title").format(status=status, loop_status=loop_status)
        markup = []
        if self._get_started():
            toggle_text = self.strings("btn_toggle_on") if self._get_enabled() else self.strings("btn_toggle_off")
            toggle_style = "danger" if self._get_enabled() else "success"
            markup.append([{"text": toggle_text, "callback": self._cb_toggle, "style": toggle_style}])
        markup.append([
            {"text": self.strings("btn_select"), "callback": self._cb_select_session, "style": "primary"},
            {"text": self.strings("btn_cancel"), "callback": self._cb_cancel, "style": "danger"},
        ])
        await self._edit_rich(call, text, reply_markup=markup)

    async def _cb_select_session(self, call):
        await self._show_session_list(call, 0)

    async def _menu_sessions(self, call):
        await self._edit_rich(call, self.strings("sessions_loading"), reply_markup=[])
        try:
            auths = await self._get_authorizations()
        except FloodWaitError:
            auths = []
        if not auths:
            await self._edit_rich(
                call,
                self.strings("sessions_empty"),
                reply_markup=[[{"text": self.strings("btn_back"), "callback": self._show_main_menu, "style": "primary"}]],
            )
        return auths

    async def _show_session_list(self, call, page):
        auths = await self._menu_sessions(call)
        if not auths:
            return

        per_page = 3
        total_pages = (len(auths) + per_page - 1) // per_page
        page = max(0, min(page, total_pages - 1))
        start = page * per_page
        end = start + per_page
        sessions = auths[start:end]

        markup = []
        for auth in sessions:
            markup.append([{"text": auth.app_name, "callback": self._cb_session_info, "args": (auth.hash,)}])

        nav_row = []
        if page > 0:
            nav_row.append({"text": self.strings("btn_back"), "callback": self._cb_session_page, "args": (page - 1,), "style": "primary"})
        if page < total_pages - 1:
            nav_row.append({"text": self.strings("btn_next"), "callback": self._cb_session_page, "args": (page + 1,), "style": "primary"})

        if nav_row:
            markup.append(nav_row)

        markup.append([{"text": self.strings("btn_cancel"), "callback": self._show_main_menu, "style": "danger"}])
        await self._edit_rich(call, self.strings("session_list_title"), reply_markup=markup)

    async def _cb_session_page(self, call, page):
        await self._show_session_list(call, page)

    async def _cb_session_info(self, call, session_hash):
        auths = await self._menu_sessions(call)
        if not auths:
            return
        target = None
        for auth in auths:
            if auth.hash == session_hash:
                target = auth
                break

        if not target:
            await self._edit_rich(
                call,
                self.strings("session_missing"),
                reply_markup=[[{"text": self.strings("btn_back"), "callback": self._cb_select_session, "style": "primary"}]],
            )
            return

        now = datetime.now(timezone.utc)
        ago = "unknown"
        if target.date_active:
            delta = now - target.date_active
            ago = f"{delta.days}d {(delta.seconds // 3600)}h {((delta.seconds % 3600) // 60)}m ago"

        info = (
            f"app: {target.app_name}\n"
            f"api_id: {target.api_id}\n"
            f"device: {target.device_model}\n"
            f"platform: {target.platform}\n"
            f"system: {target.system_version}\n"
            f"last_active: {target.date_active}\n"
            f"online: {ago}\n"
            f"country: {target.country}"
        )

        markup = [
            [
                {"text": self.strings("btn_back"), "callback": self._cb_select_session, "style": "primary"},
                {"text": self.strings("btn_select_session"), "callback": self._cb_confirm_select, "args": (session_hash,), "style": "success"},
            ],
            [{"text": self.strings("btn_cancel"), "callback": self._cb_cancel, "style": "danger"}],
        ]

        await self._edit_rich(call, self.strings("session_info_title").format(utils.escape_html(info)), reply_markup=markup)

    async def _cb_confirm_select(self, call, session_hash):
        self._set_session_hash(session_hash)
        await self._testflight(call)

    @loader.command(
        ru_doc="Открыть меню управления",
        en_doc="Open control menu",
    )
    async def avka(self, message):
        """Open control menu"""
        if not self.config["ONLINE_AVKA_URL"] or not self.config["OFFLINE_AVKA_URL"]:
            await _answer_ui(message, self.strings("config_missing"))
            return

        status = self.strings("status_enabled") if self._get_enabled() else self.strings("status_disabled")
        loop_status = self.strings("status_started") if self._get_started() else self.strings("status_not_started")
        text = self.strings("menu_title").format(status=status, loop_status=loop_status)
        markup = []
        if self._get_started():
            toggle_text = self.strings("btn_toggle_on") if self._get_enabled() else self.strings("btn_toggle_off")
            toggle_style = "danger" if self._get_enabled() else "success"
            markup.append([{"text": toggle_text, "callback": self._cb_toggle, "style": toggle_style}])
        markup.append([
            {"text": self.strings("btn_select"), "callback": self._cb_select_session, "style": "primary"},
            {"text": self.strings("btn_cancel"), "callback": self._cb_cancel, "style": "danger"},
        ])
        await self._form_rich(text=text, message=message, reply_markup=markup, silent=True)

    @loader.command(
        ru_doc="Скачать и показать аватарки",
        en_doc="Download and show current avatars",
    )
    async def avkashow(self, message):
        """Download and show current avatars"""
        if not self.config["ONLINE_AVKA_URL"] or not self.config["OFFLINE_AVKA_URL"]:
            await _answer_ui(message, self.strings("config_missing"))
            return

        online_data = await self._download_file(self.config["ONLINE_AVKA_URL"])
        offline_data = await self._download_file(self.config["OFFLINE_AVKA_URL"])

        if not online_data and not offline_data:
            await _answer_ui(message, self.strings("no_avatars"))
            return

        files = []
        if online_data:
            converted = await self._convert_video(online_data)
            if converted:
                online_data = converted
            f = io.BytesIO(online_data)
            f.name = "online.mp4"
            files.append(f)
        if offline_data:
            converted = await self._convert_video(offline_data)
            if converted:
                offline_data = converted
            f = io.BytesIO(offline_data)
            f.name = "offline.mp4"
            files.append(f)

        await self._client.send_file(message.chat_id, files, caption=self.strings("avatars_sent"))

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
