# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (4, 0, 10)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/KeyKeeper/MetaBanner.jpeg
# pallet = #455989

import secrets
import json
import logging
import os
import re
import shutil
import asyncio
from datetime import datetime, timezone, timedelta
from urllib.parse import urlparse


from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from telethon.tl.types import InputRichMessageHTML
from .. import loader, utils
from ..inline.types import InlineCall

logger = logging.getLogger(__name__)

ITEMS_PER_PAGE = 5


def _escape(text) -> str:
    if not text:
        return ""
    return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _mask(key) -> str:
    key = str(key or "")
    if len(key) > 12:
        return key[:8] + "..." + key[-4:]
    return key


def _domain_from_url(url: str) -> str:
    try:
        if not (url.startswith("http://") or url.startswith("https://")):
            url = f"https://{url}"
        host = urlparse(url).hostname or url
        if all(part.isdigit() for part in host.split(".")):
            return host
        parts = host.split(".")
        if len(parts) >= 2:
            if parts[-2] in {"co", "com", "org", "net", "gov", "edu"} and len(parts) >= 3:
                return parts[-3]
            return parts[-2]
        return host
    except Exception:
        return url


def _now_str(tz_offset: int) -> str:
    tz = timezone(timedelta(hours=tz_offset))
    now = datetime.now(tz)
    sign = "+" if tz_offset >= 0 else "-"
    return f"{now.strftime('%Y-%m-%d %H:%M:%S')} UTC{sign}{abs(tz_offset)}"


def _cfg_escape(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n").replace("\r", "\\r")


async def _curl_once(method: str, url: str, api_key: str, body, timeout: int) -> dict:
    cfg = [
        f'url = "{_cfg_escape(url)}"',
        f'request = "{method}"',
        f'header = "Authorization: Bearer {_cfg_escape(api_key)}"',
        'header = "Content-Type: application/json"',
        'header = "Accept: application/json"',
        "silent",
        "show-error",
        "location",
        "compressed",
        "connect-timeout = 15",
        f"max-time = {int(timeout)}",
        'write-out = "\\n%{http_code}"',
    ]
    if body is not None:
        cfg.append(f'data-binary = "{_cfg_escape(json.dumps(body))}"')
    try:
        proc = await asyncio.create_subprocess_exec(
            "curl", "-K", "-",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
    except Exception as e:
        return {"ok": False, "status": 0, "data": {}, "error": f"curl: {e}"}
    try:
        out, err = await asyncio.wait_for(proc.communicate("\n".join(cfg).encode()), timeout + 10)
    except asyncio.TimeoutError:
        try:
            proc.kill()
        except Exception:
            pass
        return {"ok": False, "status": 0, "data": {}, "error": "timeout"}
    except Exception as e:
        return {"ok": False, "status": 0, "data": {}, "error": str(e)}

    text = out.decode("utf-8", errors="replace")
    payload, _, code = text.rpartition("\n")
    try:
        status = int(code.strip())
    except ValueError:
        status = 0
    if status == 0:
        msg = err.decode("utf-8", errors="replace").strip() or "no response"
        return {"ok": False, "status": 0, "data": {}, "error": msg[:200]}
    try:
        data = json.loads(payload) if payload.strip() else {}
    except Exception:
        data = {"error": {"message": payload.strip()[:200], "code": ""}}
    return {"ok": status < 400, "status": status, "data": data}


async def _curl(method: str, url: str, api_key: str, body, timeout: int) -> dict:
    result = {"ok": False, "status": 0, "data": {}, "error": "unknown"}
    for attempt in range(3):
        result = await _curl_once(method, url, api_key, body, timeout)
        if result["status"] != 0 and result["status"] < 500:
            return result
        if attempt < 2:
            await asyncio.sleep(1.5)
    return result


async def _api_get(url: str, api_key: str, timeout: int) -> dict:
    return await _curl("GET", url, api_key, None, timeout)


async def _api_post(url: str, api_key: str, body: dict, timeout: int) -> dict:
    return await _curl("POST", url, api_key, body, timeout)


async def _fetch_models(base_url: str, api_key: str, timeout: int) -> tuple[bool, list, str]:
    r = await _api_get(f"{base_url.rstrip('/')}/models", api_key, timeout)
    data = r["data"] if isinstance(r["data"], dict) else {}
    if not r["ok"]:
        err = r.get("error")
        if not err:
            e = data.get("error")
            err = e.get("message", str(e)) if isinstance(e, dict) else (e or str(data))
        return False, [], str(err)[:200]
    if "data" not in data:
        return False, [], str(data)[:200]
    items = data["data"] if isinstance(data["data"], list) else []
    ids = sorted({str(m.get("id")) for m in items if isinstance(m, dict) and m.get("id")})
    return True, ids, ""


VALIDATE_CONCURRENCY = 6


async def _validate_many(tasks_args: list, timeout: int) -> list:
    sem = asyncio.Semaphore(VALIDATE_CONCURRENCY)

    async def run(args):
        async with sem:
            try:
                return await _validate_key(*args, timeout)
            except Exception as e:
                return {"status": "rate-limited", "message": str(e)[:200], "raw": {}}

    return await asyncio.gather(*(run(a) for a in tasks_args))


async def _validate_key(base_url: str, api_key: str, model: str, timeout: int) -> dict:
    body = {
        "model": model,
        "stream": False,
        "max_tokens": 10,
        "messages": [{"role": "user", "content": "ping"}],
    }
    r = await _api_post(f"{base_url.rstrip('/')}/chat/completions", api_key, body, timeout)
    data = r["data"] if isinstance(r["data"], dict) else {}
    status = r["status"]

    err = data.get("error")
    if isinstance(err, dict):
        code = str(err.get("code", ""))
        msg = str(err.get("message", ""))
    else:
        code = ""
        msg = str(err or r.get("error", ""))

    if "choices" in data and status < 400:
        return {"status": "valid", "message": "", "raw": r}

    if status == 429 or code == "rate_limit_exceeded":
        return {"status": "rate-limited", "message": msg[:200], "raw": r}

    if status == 0 or status == 408 or status >= 500:
        return {"status": "rate-limited", "message": (msg or "provider unavailable")[:200], "raw": r}

    return {"status": "invalid", "message": (msg or str(data))[:200], "raw": r}



def _reset_tmp(uid):
    if type(uid) is not int or uid <= 0:
        raise ValueError("Invalid Telegram owner ID")
    path = f"/tmp/KeyKeeper-{uid}"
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
class KeyKeeper(loader.Module):
    """OpenAI-compatible API key manager"""

    strings = {
        "name": "KeyKeeper",
        "main_menu": (
            "<b>KeyKeeper</b>\n"
            "<blockquote>Providers: {providers}\n"
            "Total keys: {keys}</blockquote>"
        ),
        "btn_providers": "Providers",
        "btn_add_provider": "Add Provider",
        "btn_validate_all": "Validate All Keys",
        "btn_export_all": "Export All",
        "btn_close": "Close",
        "btn_input_url": "Enter Base URL",
        "prompt_url": "Base URL",
        "btn_input_key": "Enter Key",
        "prompt_key": "API key:",
        "btn_back": "Back",
        "btn_left": "<",
        "btn_right": ">",

        "add_url": (
            "<b>Add Provider</b>\n"
            "<blockquote>Enter base URL\n"
            "<i>e.g. https://api.openai.com/v1</i></blockquote>"
        ),
        "add_key": (
            "<b>Add Provider</b>\n"
            "<blockquote>URL: <code>{url}</code>\n"
            "Enter API key:</blockquote>"
        ),
        "fetching_models": (
            "<b>Fetching models...</b>\n"
            "<blockquote>URL: <code>{url}</code></blockquote>"
        ),
        "select_model": (
            "<b>Select Test Model</b>\n"
            "<blockquote>Provider: <b>{name}</b>\n"
            "Page {page}/{total_pages}</blockquote>"
        ),
        "provider_saved": (
            "<b>Provider Added</b>\n"
            "<blockquote>Name: <b>{name}</b>\n"
            "URL: <code>{url}</code>\n"
            "Model: <code>{model}</code></blockquote>"
        ),
        "fetch_models_error": (
            "<b>Failed to fetch models</b>\n"
            "<blockquote>{error}</blockquote>"
        ),

        "providers_list": (
            "<b>Providers</b>\n"
            "<blockquote>Page {page}/{total_pages}\n"
            "Total: {total}</blockquote>"
        ),
        "provider_menu": (
            "<b>{name}</b>\n"
            "<blockquote>URL: <code>{url}</code>\n"
            "Model: <code>{model}</code>\n"
            "Keys: {keys}</blockquote>"
        ),
        "btn_add_key": "Add Key",
        "btn_list_keys": "Keys",
        "btn_validate_provider": "Validate All",
        "btn_export_provider": "Export",
        "btn_change_model": "Change Model",
        "btn_delete_provider": "Delete Provider",

        "add_key_input": (
            "<b>Add Key</b>\n"
            "<blockquote>Provider: <b>{name}</b>\n"
            "Enter API key:</blockquote>"
        ),
        "validating": "<b>Validating...</b>",
        "key_valid": (
            "<b>Key Valid</b>\n"
            "<blockquote>Status: {status}\n"
            "Save with optional comment or skip:</blockquote>"
        ),
        "key_invalid": (
            "<b>Key Invalid</b>\n"
            "<blockquote>Reason: {reason}</blockquote>"
        ),
        "key_duplicate": (
            "<b>Duplicate</b>\n"
            "<blockquote>This key already exists</blockquote>"
        ),
        "btn_save_key": "Save",
        "btn_save_comment": "With note",
        "input_key": "API key:",
        "input_comment": "Comment:",
        "input_new_model": "New test model:",

        "keys_list": (
            "<b>{name} - Keys</b>\n"
            "<blockquote>Page {page}/{total_pages}\n"
            "Total: {total}</blockquote>"
        ),
        "no_keys": (
            "<b>No Keys</b>\n"
            "<blockquote>Add keys first</blockquote>"
        ),
        "key_detail": (
            "<b>Key #{num} - {name}</b>\n"
            "<blockquote>Masked: <code>{masked}</code>\n"
            "Status: {status}\n"
            "Comment: {comment}\n"
            "Checked: {date}</blockquote>"
        ),
        "btn_show_key": "Show Key",
        "btn_check_key": "Check",
        "btn_models_key": "Models",
        "btn_delete_key": "Delete",
        "key_full": (
            "<b>Key #{num}</b>\n"
            "<blockquote><code>{value}</code></blockquote>"
        ),
        "key_deleted": (
            "<b>Key #{num} deleted</b>"
        ),
        "key_saved": (
            "<b>Key Saved</b>\n"
            "<blockquote>Provider: <b>{name}</b>\n"
            "Key #: {num}</blockquote>"
        ),

        "validate_provider_running": "<b>Validating {name}...</b>",
        "validate_provider_done": (
            "<b>Validation Done - {name}</b>\n"
            "<blockquote>Total: {total}\n"
            "Valid: {valid}\n"
            "Rate limited: {rate_limited}\n"
            "Invalid: {invalid}</blockquote>"
        ),
        "validate_all_running": "<b>Validating all keys...</b>",
        "validate_all_done": (
            "<b>Validation Done - All</b>\n"
            "<blockquote>Total: {total}\n"
            "Valid: {valid}\n"
            "Rate limited: {rate_limited}\n"
            "Invalid: {invalid}\n"
            "Results sent as JSON</blockquote>"
        ),
        "models_sent": (
            "<b>Models</b>\n"
            "<blockquote>Key #{num}\n"
            "Total: {total}\n"
            "Sent to chat</blockquote>"
        ),
        "models_error": (
            "<b>Models Error</b>\n"
            "<blockquote>{error}</blockquote>"
        ),
        "export_sent": (
            "<b>Export Sent</b>\n"
            "<blockquote>{count} keys</blockquote>"
        ),
        "provider_deleted": "<b>Provider {name} deleted</b>",
        "model_updated": (
            "<b>Model Updated</b>\n"
            "<blockquote>Provider: <b>{name}</b>\n"
            "Model: <code>{model}</code></blockquote>"
        ),
        "change_model_menu": (
            "<b>Change Model - {name}</b>\n"
            "<blockquote>Current: <code>{model}</code>\n"
            "Page {page}/{total_pages}</blockquote>"
        ),

        "status_valid": "Valid",
        "status_rate_limited": "Rate Limited",
        "status_invalid": "Invalid",
        "status_unknown": "Not checked",
        "no_comment": "-",
    }

    strings_ru = {
        "main_menu": (
            "<b>KeyKeeper</b>\n"
            "<blockquote>Провайдеры: {providers}\n"
            "Ключей всего: {keys}</blockquote>"
        ),
        "btn_providers": "Провайдеры",
        "btn_add_provider": "Добавить провайдера",
        "btn_validate_all": "Проверить все ключи",
        "btn_export_all": "Экспорт всего",
        "btn_close": "Закрыть",
        "btn_input_url": "Ввести Base URL",
        "prompt_url": "Base URL",
        "btn_input_key": "Ввести ключ",
        "prompt_key": "API ключ:",
        "btn_back": "Назад",
        "btn_left": "<",
        "btn_right": ">",

        "add_url": (
            "<b>Добавить провайдера</b>\n"
            "<blockquote>Введите base URL\n"
            "<i>например https://api.openai.com/v1</i></blockquote>"
        ),
        "add_key": (
            "<b>Добавить провайдера</b>\n"
            "<blockquote>URL: <code>{url}</code>\n"
            "Введите API ключ:</blockquote>"
        ),
        "fetching_models": (
            "<b>Загружаем модели...</b>\n"
            "<blockquote>URL: <code>{url}</code></blockquote>"
        ),
        "select_model": (
            "<b>Выбери тестовую модель</b>\n"
            "<blockquote>Провайдер: <b>{name}</b>\n"
            "Страница {page}/{total_pages}</blockquote>"
        ),
        "provider_saved": (
            "<b>Провайдер добавлен</b>\n"
            "<blockquote>Имя: <b>{name}</b>\n"
            "URL: <code>{url}</code>\n"
            "Модель: <code>{model}</code></blockquote>"
        ),
        "fetch_models_error": (
            "<b>Не удалось получить модели</b>\n"
            "<blockquote>{error}</blockquote>"
        ),

        "providers_list": (
            "<b>Провайдеры</b>\n"
            "<blockquote>Страница {page}/{total_pages}\n"
            "Всего: {total}</blockquote>"
        ),
        "provider_menu": (
            "<b>{name}</b>\n"
            "<blockquote>URL: <code>{url}</code>\n"
            "Модель: <code>{model}</code>\n"
            "Ключей: {keys}</blockquote>"
        ),
        "btn_add_key": "Добавить ключ",
        "btn_list_keys": "Ключи",
        "btn_validate_provider": "Проверить все",
        "btn_export_provider": "Экспорт",
        "btn_change_model": "Сменить модель",
        "btn_delete_provider": "Удалить провайдера",

        "add_key_input": (
            "<b>Добавить ключ</b>\n"
            "<blockquote>Провайдер: <b>{name}</b>\n"
            "Введите API ключ:</blockquote>"
        ),
        "validating": "<b>Проверяем...</b>",
        "key_valid": (
            "<b>Ключ валиден</b>\n"
            "<blockquote>Статус: {status}\n"
            "Сохрани с комментарием или без:</blockquote>"
        ),
        "key_invalid": (
            "<b>Ключ невалиден</b>\n"
            "<blockquote>Причина: {reason}</blockquote>"
        ),
        "key_duplicate": (
            "<b>Дубликат</b>\n"
            "<blockquote>Такой ключ уже есть</blockquote>"
        ),
        "btn_save_key": "Сохранить",
        "btn_save_comment": "С заметкой",
        "input_key": "API ключ:",
        "input_comment": "Комментарий:",
        "input_new_model": "Новая тестовая модель:",

        "keys_list": (
            "<b>{name} - Ключи</b>\n"
            "<blockquote>Страница {page}/{total_pages}\n"
            "Всего: {total}</blockquote>"
        ),
        "no_keys": (
            "<b>Нет ключей</b>\n"
            "<blockquote>Сначала добавьте ключи</blockquote>"
        ),
        "key_detail": (
            "<b>Ключ #{num} - {name}</b>\n"
            "<blockquote>Маска: <code>{masked}</code>\n"
            "Статус: {status}\n"
            "Комментарий: {comment}\n"
            "Проверен: {date}</blockquote>"
        ),
        "btn_show_key": "Показать ключ",
        "btn_check_key": "Проверить",
        "btn_models_key": "Модели",
        "btn_delete_key": "Удалить",
        "key_full": (
            "<b>Ключ #{num}</b>\n"
            "<blockquote><code>{value}</code></blockquote>"
        ),
        "key_deleted": "<b>Ключ #{num} удалён</b>",
        "key_saved": (
            "<b>Ключ сохранён</b>\n"
            "<blockquote>Провайдер: <b>{name}</b>\n"
            "Номер: {num}</blockquote>"
        ),

        "validate_provider_running": "<b>Проверяем {name}...</b>",
        "validate_provider_done": (
            "<b>Проверка завершена - {name}</b>\n"
            "<blockquote>Всего: {total}\n"
            "Валидных: {valid}\n"
            "Лимит: {rate_limited}\n"
            "Невалидных: {invalid}</blockquote>"
        ),
        "validate_all_running": "<b>Проверяем все ключи...</b>",
        "validate_all_done": (
            "<b>Проверка завершена - все</b>\n"
            "<blockquote>Всего: {total}\n"
            "Валидных: {valid}\n"
            "Лимит: {rate_limited}\n"
            "Невалидных: {invalid}\n"
            "Результаты отправлены в JSON</blockquote>"
        ),
        "models_sent": (
            "<b>Модели</b>\n"
            "<blockquote>Ключ #{num}\n"
            "Всего: {total}\n"
            "Отправлено в чат</blockquote>"
        ),
        "models_error": (
            "<b>Ошибка моделей</b>\n"
            "<blockquote>{error}</blockquote>"
        ),
        "export_sent": (
            "<b>Экспорт отправлен</b>\n"
            "<blockquote>{count} ключей</blockquote>"
        ),
        "provider_deleted": "<b>Провайдер {name} удалён</b>",
        "model_updated": (
            "<b>Модель обновлена</b>\n"
            "<blockquote>Провайдер: <b>{name}</b>\n"
            "Модель: <code>{model}</code></blockquote>"
        ),
        "change_model_menu": (
            "<b>Сменить модель - {name}</b>\n"
            "<blockquote>Текущая: <code>{model}</code>\n"
            "Страница {page}/{total_pages}</blockquote>"
        ),

        "status_valid": "Валиден",
        "status_rate_limited": "Лимит",
        "status_invalid": "Невалиден",
        "status_unknown": "Не проверен",
        "no_comment": "-",
    }

    def __init__(self):
        self.config = loader.ModuleConfig(
            loader.ConfigValue(
                "TIMEZONE",
                3,
                "Timezone offset (UTC)",
                validator=loader.validators.Integer(minimum=-12, maximum=12),
            ),
            loader.ConfigValue(
                "TIMEOUT",
                30,
                "Request timeout in seconds",
                validator=loader.validators.Integer(minimum=5, maximum=300),
            ),
        )
        self._providers: list = []
        self._pending: dict = {}

    @staticmethod
    def _rich_message(text):
        return InputRichMessageHTML(_rich_html(text), noautolink=True)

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

    async def client_ready(self, client, db):
        self._tmp_uid = getattr(client, "tg_id", None) or (await client.get_me()).id
        self._tmp = await asyncio.to_thread(_reset_tmp, self._tmp_uid)
        self._client = client
        self._db = db
        self._owner = await client.get_me()
        self._tg_id = self._owner.id if self._owner else getattr(client, "tg_id", None)
        self._providers = self.get("providers", [])
        if self._migrate_keys():
            self._save()

    def _migrate_keys(self) -> bool:
        changed = False
        for p in self._providers:
            keys = p.get("keys", [])
            valid = []
            for k in keys:
                if "value" not in k:
                    if k.get("key"):
                        k["value"] = k.pop("key")
                        changed = True
                    else:
                        changed = True
                        continue
                else:
                    if "key" in k:
                        k.pop("key")
                        changed = True
                if "date" not in k:
                    k["date"] = k.pop("last_check", "-")
                    changed = True
                elif "last_check" in k:
                    k.pop("last_check")
                    changed = True
                valid.append(k)
            if len(valid) != len(keys):
                p["keys"] = valid
        return changed

    def _save(self):
        self.set("providers", self._providers)

    def _find_provider(self, pid: int) -> dict | None:
        for p in self._providers:
            if p.get("id") == pid:
                return p
        return None

    def _status_label(self, status: str) -> str:
        return {
            "valid": self.strings["status_valid"],
            "rate-limited": self.strings["status_rate_limited"],
            "invalid": self.strings["status_invalid"],
        }.get(status, self.strings["status_unknown"])

    def _total_keys(self) -> int:
        return sum(len(p.get("keys", [])) for p in self._providers)

    def _next_key_num(self, provider: dict) -> int:
        existing = {k.get("num") for k in provider.get("keys", [])}
        n = 1
        while n in existing:
            n += 1
        return n

    async def _send_json(self, chat_id, data: dict | list, filename: str):
        safe = re.sub(r"[^\w.\-]+", "_", filename).strip("._") or "export.json"
        if not safe.endswith(".json"):
            safe += ".json"
        path = _tmp_file(self._tmp, safe)
        try:
            with open(path, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2, ensure_ascii=False)
            await self._client.send_file(chat_id, path, force_document=True)
        finally:
            if os.path.isfile(path):
                os.remove(path)

    def _provider_key(self, provider: dict) -> str:
        for k in provider.get("keys", []):
            if k.get("value") and k.get("status") != "invalid":
                return k["value"]
        for k in provider.get("keys", []):
            if k.get("value"):
                return k["value"]
        return provider.get("api_key") or ""

    def _fmt_main(self) -> str:
        return self.strings["main_menu"].format(
            providers=len(self._providers),
            keys=self._total_keys(),
        )

    @staticmethod
    def _list_rows(buttons):
        rows = []
        offset = 0
        while offset < len(buttons):
            remaining = len(buttons) - offset
            width = 2 if remaining == 4 else min(3, remaining)
            rows.append(buttons[offset:offset + width])
            offset += width
        return rows

    def _markup_main(self) -> list:
        return [
            [
                {"text": self.strings["btn_providers"], "callback": self._cb_providers_list, "args": (0,), "style": "primary"},
                {"text": self.strings["btn_add_provider"], "callback": self._cb_add_provider_start, "style": "primary"},
            ],
            [
                {"text": self.strings["btn_validate_all"], "callback": self._cb_validate_all, "style": "success"},
                {"text": self.strings["btn_export_all"], "callback": self._cb_export_all, "style": "primary"},
            ],
            [{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}],
        ]

    async def _cb_close(self, call: InlineCall):
        await call.delete()

    async def _cb_main(self, call: InlineCall):
        await self._edit_rich(call, self._fmt_main(), reply_markup=self._markup_main())

    async def _cb_add_provider_start(self, call: InlineCall):
        await self._edit_rich(
            call,
            self.strings["add_url"],
            reply_markup=[
                [
                    {"text": self.strings["btn_input_url"], "input": self.strings["prompt_url"], "handler": self._ih_add_url, "style": "primary"},
                    {"text": self.strings["btn_back"], "callback": self._cb_main, "style": "danger"},
                ],
            ],
        )

    async def _ih_add_url(self, call: InlineCall, url: str):
        url = url.strip().rstrip("/")
        if not url:
            await call.answer()
            return
        if not (url.startswith("http://") or url.startswith("https://")):
            url = f"https://{url}"
        await self._edit_rich(
            call,
            self.strings["add_key"].format(url=_escape(url)),
            reply_markup=[
                [
                    {"text": self.strings["btn_input_key"], "input": self.strings["prompt_key"], "handler": self._ih_add_api_key, "args": (url,), "style": "primary"},
                    {"text": self.strings["btn_back"], "callback": self._cb_add_provider_start, "style": "danger"},
                ],
            ],
        )

    async def _ih_add_api_key(self, call: InlineCall, api_key: str, url: str):
        api_key = api_key.strip()
        if not api_key:
            await call.answer()
            return
        await self._edit_rich(call, self.strings["fetching_models"].format(url=_escape(url)), reply_markup=[])
        ok, models, err = await _fetch_models(url, api_key, self.config["TIMEOUT"])
        if not ok:
            await self._edit_rich(
                call,
                self.strings["fetch_models_error"].format(error=_escape(err)),
                reply_markup=[
                    [{"text": self.strings["btn_back"], "callback": self._cb_add_provider_start, "style": "danger"}],
                ],
            )
            return
        name = _domain_from_url(url)
        pending_id = utils.rand(12)
        while len(self._pending) >= 50:
            self._pending.pop(next(iter(self._pending)))
        self._pending[pending_id] = {"url": url, "api_key": api_key, "name": name, "models": models}
        await self._show_model_select(call, pending_id, 0, mode="add_provider")

    async def _show_model_select(self, call: InlineCall, pending_id: str, page: int, mode: str):
        pending = self._pending.get(pending_id)
        if not pending:
            await call.answer()
            return
        models = pending["models"]
        name = pending["name"]
        total = len(models)
        total_pages = max(1, (total + ITEMS_PER_PAGE - 1) // ITEMS_PER_PAGE)
        page = max(0, min(page, total_pages - 1))
        start = page * ITEMS_PER_PAGE
        chunk = models[start:start + ITEMS_PER_PAGE]

        if mode == "add_provider":
            text = self.strings["select_model"].format(name=_escape(name), page=page + 1, total_pages=total_pages)
            handler = self._cb_model_selected_add
        else:
            pid = pending.get("pid")
            provider = self._find_provider(pid)
            text = self.strings["change_model_menu"].format(
                name=_escape(provider["name"] if provider else name),
                model=_escape(provider["model"] if provider else ""),
                page=page + 1,
                total_pages=total_pages,
            )
            handler = self._cb_model_selected_change

        buttons = []
        for m in chunk:
            buttons.append({"text": m, "callback": handler, "args": (pending_id, m), "style": "primary"})

        rows = self._list_rows(buttons)
        nav_row = []
        if page > 0:
            nav_row.append({"text": self.strings["btn_left"], "callback": self._cb_model_page, "args": (pending_id, page - 1, mode), "style": "primary"})
        if page < total_pages - 1:
            nav_row.append({"text": self.strings["btn_right"], "callback": self._cb_model_page, "args": (pending_id, page + 1, mode), "style": "primary"})
        if nav_row:
            rows.append(nav_row)

        rows.append([{"text": self.strings["btn_back"], "callback": self._cb_main, "style": "danger"}])
        await self._edit_rich(call, text, reply_markup=rows)

    async def _cb_model_page(self, call: InlineCall, pending_id: str, page: int, mode: str):
        await self._show_model_select(call, pending_id, page, mode)

    async def _cb_model_selected_add(self, call: InlineCall, pending_id: str, model: str):
        pending = self._pending.pop(pending_id, None)
        if not pending:
            await call.answer()
            return
        pid = (max((p.get("id", 0) for p in self._providers), default=0)) + 1
        initial_keys = []
        if pending.get("api_key"):
            initial_keys.append({
                "num": 1,
                "value": pending["api_key"],
                "status": "valid",
                "comment": "Initial key",
                "date": _now_str(self.config["TIMEZONE"]),
            })
        self._providers.append({
            "id": pid,
            "name": pending["name"],
            "url": pending["url"],
            "api_key": pending["api_key"],
            "model": model,
            "keys": initial_keys,
        })
        self._save()
        await self._edit_rich(
            call,
            self.strings["provider_saved"].format(
                name=_escape(pending["name"]),
                url=_escape(pending["url"]),
                model=_escape(model),
            ),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main, "style": "danger"}]],
        )

    async def _cb_model_selected_change(self, call: InlineCall, pending_id: str, model: str):
        pending = self._pending.pop(pending_id, None)
        if not pending:
            await call.answer()
            return
        pid = pending.get("pid")
        provider = self._find_provider(pid)
        if provider:
            provider["model"] = model
            self._save()
        await self._edit_rich(
            call,
            self.strings["model_updated"].format(
                name=_escape(provider["name"] if provider else ""),
                model=_escape(model),
            ),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_provider_menu, "args": (pid,), "style": "danger"}]],
        )

    async def _cb_providers_list(self, call: InlineCall, page: int):
        total = len(self._providers)
        if total == 0:
            await self._edit_rich(
                call,
                self._fmt_main(),
                reply_markup=self._markup_main(),
            )
            return
        total_pages = max(1, (total + ITEMS_PER_PAGE - 1) // ITEMS_PER_PAGE)
        page = max(0, min(page, total_pages - 1))
        start = page * ITEMS_PER_PAGE
        chunk = self._providers[start:start + ITEMS_PER_PAGE]

        buttons = []
        for p in chunk:
            key_count = len(p.get("keys", []))
            buttons.append({
                "text": f"{p['name']} ({key_count})",
                "callback": self._cb_provider_menu,
                "args": (p["id"],),
                "style": "primary",
            })

        rows = self._list_rows(buttons)
        nav_row = []
        if page > 0:
            nav_row.append({"text": self.strings["btn_left"], "callback": self._cb_providers_list, "args": (page - 1,), "style": "primary"})
        if page < total_pages - 1:
            nav_row.append({"text": self.strings["btn_right"], "callback": self._cb_providers_list, "args": (page + 1,), "style": "primary"})
        if nav_row:
            rows.append(nav_row)

        rows.append([{"text": self.strings["btn_back"], "callback": self._cb_main, "style": "danger"}])

        await self._edit_rich(
            call,
            self.strings["providers_list"].format(page=page + 1, total_pages=total_pages, total=total),
            reply_markup=rows,
        )

    async def _cb_provider_menu(self, call: InlineCall, pid: int):
        provider = self._find_provider(pid)
        if not provider:
            await call.answer()
            return
        await self._edit_rich(
            call,
            self.strings["provider_menu"].format(
                name=_escape(provider["name"]),
                url=_escape(provider["url"]),
                model=_escape(provider["model"]),
                keys=len(provider.get("keys", [])),
            ),
            reply_markup=[
                [
                    {"text": self.strings["btn_add_key"], "callback": self._cb_add_key_start, "args": (pid,), "style": "primary"},
                    {"text": self.strings["btn_list_keys"], "callback": self._cb_keys_list, "args": (pid, 0), "style": "primary"},
                ],
                [
                    {"text": self.strings["btn_validate_provider"], "callback": self._cb_validate_provider, "args": (pid,), "style": "success"},
                    {"text": self.strings["btn_export_provider"], "callback": self._cb_export_provider, "args": (pid,), "style": "primary"},
                ],
                [
                    {"text": self.strings["btn_change_model"], "callback": self._cb_change_model_start, "args": (pid,), "style": "primary"},
                    {"text": self.strings["btn_delete_provider"], "callback": self._cb_delete_provider, "args": (pid,), "style": "danger"},
                ],
                [{"text": self.strings["btn_back"], "callback": self._cb_providers_list, "args": (0,), "style": "danger"}],
            ],
        )

    async def _cb_change_model_start(self, call: InlineCall, pid: int):
        provider = self._find_provider(pid)
        if not provider:
            await call.answer()
            return
        await self._edit_rich(call, self.strings["fetching_models"].format(url=_escape(provider["url"])), reply_markup=[])
        ok, models, err = await _fetch_models(provider["url"], self._provider_key(provider), self.config["TIMEOUT"])
        if not ok:
            await self._edit_rich(
                call,
                self.strings["fetch_models_error"].format(error=_escape(err)),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_provider_menu, "args": (pid,), "style": "danger"}]],
            )
            return
        pending_id = utils.rand(12)
        while len(self._pending) >= 50:
            self._pending.pop(next(iter(self._pending)))
        self._pending[pending_id] = {"pid": pid, "name": provider["name"], "models": models}
        await self._show_model_select(call, pending_id, 0, mode="change_model")

    async def _cb_delete_provider(self, call: InlineCall, pid: int):
        provider = self._find_provider(pid)
        name = provider["name"] if provider else str(pid)
        self._providers = [p for p in self._providers if p.get("id") != pid]
        self._save()
        await self._edit_rich(
            call,
            self.strings["provider_deleted"].format(name=_escape(name)),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main, "style": "danger"}]],
        )

    async def _cb_add_key_start(self, call: InlineCall, pid: int):
        provider = self._find_provider(pid)
        if not provider:
            await call.answer()
            return
        await self._edit_rich(
            call,
            self.strings["add_key_input"].format(name=_escape(provider["name"])),
            reply_markup=[
                [
                    {"text": self.strings["btn_input_key"], "input": self.strings["prompt_key"], "handler": self._ih_validate_new_key, "args": (pid,), "style": "primary"},
                    {"text": self.strings["btn_back"], "callback": self._cb_provider_menu, "args": (pid,), "style": "danger"},
                ],
            ],
        )

    async def _ih_validate_new_key(self, call: InlineCall, key: str, pid: int):
        key = key.strip()
        provider = self._find_provider(pid)
        if not provider or not key:
            await call.answer()
            return

        all_values = [k.get("value") for k in provider.get("keys", [])]
        if key in all_values:
            await self._edit_rich(
                call,
                self.strings["key_duplicate"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_provider_menu, "args": (pid,), "style": "danger"}]],
            )
            return

        await self._edit_rich(call, self.strings["validating"], reply_markup=[])
        result = await _validate_key(provider["url"], key, provider["model"], self.config["TIMEOUT"])

        if result["status"] in ("valid", "rate-limited"):
            await self._edit_rich(
                call,
                self.strings["key_valid"].format(status=self._status_label(result["status"])),
                reply_markup=[
                    [
                        {"text": self.strings["btn_save_key"], "callback": self._cb_save_key, "args": (pid, key, result["status"], ""), "style": "success"},
                        {"text": self.strings["btn_save_comment"], "input": self.strings["input_comment"], "handler": self._ih_save_key_comment, "args": (pid, key, result["status"]), "style": "primary"},
                    ],
                    [{"text": self.strings["btn_back"], "callback": self._cb_provider_menu, "args": (pid,), "style": "danger"}],
                ],
            )
        else:
            await self._edit_rich(
                call,
                self.strings["key_invalid"].format(reason=_escape(result["message"])),
                reply_markup=[
                    [{"text": self.strings["btn_back"], "callback": self._cb_provider_menu, "args": (pid,), "style": "danger"}],
                ],
            )

    async def _cb_save_key(self, call: InlineCall, pid: int, key: str, status: str, comment: str):
        provider = self._find_provider(pid)
        if not provider:
            await call.answer()
            return
        existing = next((k for k in provider.get("keys", []) if k.get("value") == key), None)
        if existing:
            await self._edit_rich(
                call,
                self.strings["key_duplicate"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_provider_menu, "args": (pid,), "style": "danger"}]],
            )
            return
        num = self._next_key_num(provider)
        provider.setdefault("keys", []).append({
            "num": num,
            "value": key,
            "status": status,
            "comment": comment,
            "date": _now_str(self.config["TIMEZONE"]),
        })
        self._save()
        await self._edit_rich(
            call,
            self.strings["key_saved"].format(name=_escape(provider["name"]), num=num),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_provider_menu, "args": (pid,), "style": "danger"}]],
        )

    async def _ih_save_key_comment(self, call: InlineCall, comment: str, pid: int, key: str, status: str):
        await self._cb_save_key(call, pid, key, status, comment.strip())

    async def _cb_keys_list(self, call: InlineCall, pid: int, page: int):
        provider = self._find_provider(pid)
        if not provider:
            await call.answer()
            return
        keys = provider.get("keys", [])
        if not keys:
            await self._edit_rich(
                call,
                self.strings["no_keys"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_provider_menu, "args": (pid,), "style": "danger"}]],
            )
            return
        total = len(keys)
        total_pages = max(1, (total + ITEMS_PER_PAGE - 1) // ITEMS_PER_PAGE)
        page = max(0, min(page, total_pages - 1))
        start = page * ITEMS_PER_PAGE
        chunk = keys[start:start + ITEMS_PER_PAGE]

        buttons = []
        for k in chunk:
            num = k.get("num")
            masked = _mask(k.get("value", ""))
            status = self._status_label(k.get("status", ""))
            buttons.append({
                "text": f"#{num} {masked} [{status}]",
                "callback": self._cb_key_detail,
                "args": (pid, num),
                "style": "primary",
            })

        rows = self._list_rows(buttons)
        nav_row = []
        if page > 0:
            nav_row.append({"text": self.strings["btn_left"], "callback": self._cb_keys_list, "args": (pid, page - 1), "style": "primary"})
        if page < total_pages - 1:
            nav_row.append({"text": self.strings["btn_right"], "callback": self._cb_keys_list, "args": (pid, page + 1), "style": "primary"})
        if nav_row:
            rows.append(nav_row)

        rows.append([{"text": self.strings["btn_back"], "callback": self._cb_provider_menu, "args": (pid,), "style": "danger"}])

        await self._edit_rich(
            call,
            self.strings["keys_list"].format(
                name=_escape(provider["name"]),
                page=page + 1,
                total_pages=total_pages,
                total=total,
            ),
            reply_markup=rows,
        )

    async def _cb_key_detail(self, call: InlineCall, pid: int, num: int):
        provider = self._find_provider(pid)
        if not provider:
            await call.answer()
            return
        key_entry = next((k for k in provider.get("keys", []) if k.get("num") == num), None)
        if not key_entry:
            await call.answer()
            return
        comment = key_entry.get("comment") or self.strings["no_comment"]
        await self._edit_rich(
            call,
            self.strings["key_detail"].format(
                num=num,
                name=_escape(provider["name"]),
                masked=_escape(_mask(key_entry.get("value", ""))),
                status=self._status_label(key_entry.get("status", "")),
                comment=_escape(comment),
                date=key_entry.get("date", "-"),
            ),
            reply_markup=[
                [
                    {"text": self.strings["btn_show_key"], "callback": self._cb_show_key, "args": (pid, num), "style": "primary"},
                    {"text": self.strings["btn_check_key"], "callback": self._cb_check_key, "args": (pid, num), "style": "success"},
                ],
                [
                    {"text": self.strings["btn_models_key"], "callback": self._cb_models_key, "args": (pid, num), "style": "primary"},
                    {"text": self.strings["btn_delete_key"], "callback": self._cb_delete_key, "args": (pid, num), "style": "danger"},
                ],
                [{"text": self.strings["btn_back"], "callback": self._cb_keys_list, "args": (pid, 0), "style": "danger"}],
            ],
        )

    async def _cb_show_key(self, call: InlineCall, pid: int, num: int):
        provider = self._find_provider(pid)
        if not provider:
            await call.answer()
            return
        key_entry = next((k for k in provider.get("keys", []) if k.get("num") == num), None)
        if not key_entry:
            await call.answer()
            return
        await self._edit_rich(
            call,
            self.strings["key_full"].format(num=num, value=_escape(key_entry.get("value", ""))),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_key_detail, "args": (pid, num), "style": "danger"}]],
        )

    async def _cb_check_key(self, call: InlineCall, pid: int, num: int):
        provider = self._find_provider(pid)
        if not provider:
            await call.answer()
            return
        key_entry = next((k for k in provider.get("keys", []) if k.get("num") == num), None)
        if not key_entry:
            await call.answer()
            return
        await self._edit_rich(call, self.strings["validating"], reply_markup=[])
        result = await _validate_key(provider["url"], key_entry.get("value", ""), provider["model"], self.config["TIMEOUT"])
        key_entry["status"] = result["status"]
        key_entry["date"] = _now_str(self.config["TIMEZONE"])
        self._save()
        await self._cb_key_detail(call, pid, num)

    async def _cb_models_key(self, call: InlineCall, pid: int, num: int):
        provider = self._find_provider(pid)
        if not provider:
            await call.answer()
            return
        key_entry = next((k for k in provider.get("keys", []) if k.get("num") == num), None)
        if not key_entry:
            await call.answer()
            return
        await self._edit_rich(call, self.strings["fetching_models"].format(url=_escape(provider["url"])), reply_markup=[])
        ok, models, err = await _fetch_models(provider["url"], key_entry.get("value", ""), self.config["TIMEOUT"])
        if not ok:
            await self._edit_rich(
                call,
                self.strings["models_error"].format(error=_escape(err)),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_key_detail, "args": (pid, num), "style": "danger"}]],
            )
            return
        export = {
            "provider": provider["name"],
            "base_url": provider["url"],
            "key_num": num,
            "masked": _mask(key_entry.get("value", "")),
            "total": len(models),
            "models": models,
        }
        await self._send_json(call.form["chat"], export, f"models_{provider['name']}_key{num}.json")
        await self._edit_rich(
            call,
            self.strings["models_sent"].format(num=num, total=len(models)),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_key_detail, "args": (pid, num), "style": "danger"}]],
        )

    async def _cb_delete_key(self, call: InlineCall, pid: int, num: int):
        provider = self._find_provider(pid)
        if not provider:
            await call.answer()
            return
        provider["keys"] = [k for k in provider.get("keys", []) if k.get("num") != num]
        self._save()
        await self._edit_rich(
            call,
            self.strings["key_deleted"].format(num=num),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_keys_list, "args": (pid, 0), "style": "danger"}]],
        )

    async def _cb_validate_provider(self, call: InlineCall, pid: int):
        provider = self._find_provider(pid)
        if not provider:
            await call.answer()
            return
        keys = provider.get("keys", [])
        if not keys:
            await self._edit_rich(
                call,
                self.strings["no_keys"],
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_provider_menu, "args": (pid,), "style": "danger"}]],
            )
            return
        await self._edit_rich(call, self.strings["validate_provider_running"].format(name=_escape(provider["name"])), reply_markup=[])
        results = await _validate_many(
            [(provider["url"], k.get("value", ""), provider["model"]) for k in keys],
            self.config["TIMEOUT"],
        )
        valid = rate_limited = invalid = 0
        now = _now_str(self.config["TIMEZONE"])
        for k, r in zip(keys, results):
            k["status"] = r["status"]
            k["date"] = now
            if r["status"] == "valid":
                valid += 1
            elif r["status"] == "rate-limited":
                rate_limited += 1
            else:
                invalid += 1
        self._save()
        await self._edit_rich(
            call,
            self.strings["validate_provider_done"].format(
                name=_escape(provider["name"]),
                total=len(keys),
                valid=valid,
                rate_limited=rate_limited,
                invalid=invalid,
            ),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_provider_menu, "args": (pid,), "style": "danger"}]],
        )

    async def _cb_validate_all(self, call: InlineCall):
        await self._edit_rich(call, self.strings["validate_all_running"], reply_markup=[])
        all_tasks = []
        key_refs = []
        for p in self._providers:
            for k in p.get("keys", []):
                all_tasks.append((p["url"], k.get("value", ""), p["model"]))
                key_refs.append((p, k))
        if not all_tasks:
            await self._edit_rich(call, self._fmt_main(), reply_markup=self._markup_main())
            return
        results = await _validate_many(all_tasks, self.config["TIMEOUT"])
        valid = rate_limited = invalid = 0
        now = _now_str(self.config["TIMEZONE"])
        export_rows = []
        for (p, k), r in zip(key_refs, results):
            k["status"] = r["status"]
            k["date"] = now
            if r["status"] == "valid":
                valid += 1
            elif r["status"] == "rate-limited":
                rate_limited += 1
            else:
                invalid += 1
            export_rows.append({
                "provider": p["name"],
                "base_url": p["url"],
                "key_num": k.get("num"),
                "masked": _mask(k.get("value", "")),
                "status": r["status"],
                "date": now,
            })
        self._save()
        await self._send_json(call.form["chat"], export_rows, "validate_all_results.json")
        await self._edit_rich(
            call,
            self.strings["validate_all_done"].format(
                total=len(all_tasks),
                valid=valid,
                rate_limited=rate_limited,
                invalid=invalid,
            ),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main, "style": "danger"}]],
        )

    async def _cb_export_provider(self, call: InlineCall, pid: int):
        provider = self._find_provider(pid)
        if not provider:
            await call.answer()
            return
        keys = provider.get("keys", [])
        export = [
            {
                "num": k.get("num"),
                "value": k.get("value"),
                "base_url": provider["url"],
                "provider": provider["name"],
                "status": k.get("status", "unknown"),
                "comment": k.get("comment", ""),
                "date": k.get("date", "-"),
            }
            for k in keys
        ]
        await self._send_json(call.form["chat"], export, f"keys_{provider['name']}.json")
        await self._edit_rich(
            call,
            self.strings["export_sent"].format(count=len(export)),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_provider_menu, "args": (pid,), "style": "danger"}]],
        )

    async def _cb_export_all(self, call: InlineCall):
        export = []
        for p in self._providers:
            for k in p.get("keys", []):
                export.append({
                    "num": k.get("num"),
                    "value": k.get("value"),
                    "base_url": p["url"],
                    "provider": p["name"],
                    "status": k.get("status", "unknown"),
                    "comment": k.get("comment", ""),
                    "date": k.get("date", "-"),
                })
        await self._send_json(call.form["chat"], export, "keys_all.json")
        await self._edit_rich(
            call,
            self.strings["export_sent"].format(count=len(export)),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_main, "style": "danger"}]],
        )

    @loader.command(
        ru_doc="Менеджер API ключей",
        en_doc="API key manager",
    )
    async def kk(self, message):
        """API key manager"""
        await self._form_rich(
            text=self._fmt_main(),
            message=message,
            reply_markup=self._markup_main(),
            silent=True,
        )

    async def on_unload(self):
        if getattr(self, "_tmp_uid", None):
            await asyncio.to_thread(_reset_tmp, self._tmp_uid)
