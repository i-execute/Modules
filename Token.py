# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (2, 6, 8)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Token/MetaBanner.jpeg
# pallet = #32427a

import asyncio
import base64
import json
import logging
import os
import tempfile
import random
import re
import shutil
import subprocess
import urllib.request
from telethon import TelegramClient
from telethon.tl.functions.messages import GetMessagesRequest
from telethon.tl.types import (
    Message,
    MessageEmpty,
    PeerUser,
    PeerChat,
    PeerChannel,
    MessageEntityBold,
    MessageEntityItalic,
    MessageEntityCode,
    MessageEntityPre,
    MessageEntityTextUrl,
    MessageEntityUrl,
    MessageEntityUnderline,
    MessageEntityStrike,
    MessageEntitySpoiler,
    MessageEntityBlockquote,
    MessageEntityCustomEmoji,
    MessageEntityMention,
    MessageEntityBotCommand,
)
from telethon.errors import FloodWaitError

from telethon.tl.types import InputRichMessageHTML
from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from .. import loader, utils
from ..inline.types import InlineCall

logger = logging.getLogger(__name__)

BOT_TOKEN_PATTERN = re.compile(r"(\d{8,12}:[A-Za-z0-9_-]{35})")
GITHUB_WEB_URL = "https://raw.githubusercontent.com/i-execute/Modules/main/Storage/Token/web/index.html"

HEALTH_PAGE_HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<script src="https://telegram.org/js/telegram-web-app.js"></script>
<title>Token Dumps - Health</title>
<style>
body{font-family:-apple-system,'Segoe UI',Roboto,sans-serif;background:#0e1621;color:#f1f3f5;margin:0;padding:18px}
h1{font-size:17px;margin:0 0 14px}
table{width:100%;border-collapse:collapse;font-size:13px;background:#17212b;border-radius:12px;overflow:hidden}
th,td{padding:9px 11px;text-align:left;border-bottom:1px solid #0b1119}
th{background:#1c2733;color:#7d8b99;font-size:11px;text-transform:uppercase;letter-spacing:.4px}
.ok{color:#43a047;font-weight:700}.dead{color:#e53935;font-weight:700}.unknown{color:#7d8b99}
pre{margin-top:16px;background:#17212b;padding:12px;border-radius:12px;font-size:11px;overflow-x:auto;white-space:pre-wrap;word-break:break-all}
#err{color:#e53935;font-size:13px;margin-top:10px}
.muted{color:#7d8b99;font-size:12px}
</style>
</head>
<body>
<h1>Token Dumps - Health</h1>
<div class="muted" id="meta">Loading…</div>
<table id="t" style="display:none">
<thead><tr><th>Bot</th><th>Chats</th><th>Messages</th><th>Token</th><th>Checked</th></tr></thead>
<tbody id="rows"></tbody>
</table>
<div id="err"></div>
<pre id="raw" style="display:none"></pre>
<script>
function esc(s){return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;')}
try{window.Telegram.WebApp.ready();window.Telegram.WebApp.expand()}catch(e){}
window.Telegram.WebApp.Serverless.call('health',{},function(err,res){
if(err){document.getElementById('err').textContent='Error: '+(err.message||err);document.getElementById('meta').textContent='Open this page inside Telegram as the dump owner.';return}
var rows=res.dumps.map(function(d){
var cls=d.token_status==='active'?'ok':(d.token_status==='dead'?'dead':'unknown');
var when=d.checked_at?new Date(d.checked_at*1000).toUTCString():'-';
return '<tr><td><b>'+esc(d.name)+'</b> @'+esc(d.username)+'<br><span class="muted">'+esc(d.bot_id)+'</span></td><td>'+d.chats+'</td><td>'+d.messages+'</td><td class="'+cls+'">'+esc(d.token_status)+'</td><td class="muted">'+when+'</td></tr>'
}).join('');
document.getElementById('rows').innerHTML=rows;
document.getElementById('t').style.display='table';
document.getElementById('meta').textContent=res.total+' dump(s) · validated by cron every 15 min (UTC)';
document.getElementById('raw').style.display='block';
document.getElementById('raw').textContent=JSON.stringify(res,null,2);
});
</script>
</body>
</html>
"""
def _escape(text: str) -> str:
    if not text:
        return ""
    return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _encrypt_payload(data_str: str, key: int | str) -> str:
    key_bytes = str(key).encode("utf-8")
    data_bytes = data_str.encode("utf-8")
    enc = bytearray(b ^ key_bytes[i % len(key_bytes)] for i, b in enumerate(data_bytes))
    return base64.b64encode(enc).decode("ascii")


def _format_layer229_message(text: str, entities: list) -> str:
    """Format Telegram message text with Layer 229 entities into safe rich HTML."""
    if not text:
        return ""
    if not entities:
        return _escape(text)

    u16 = text.encode("utf-16-le")
    insertions = []

    for e in entities:
        start = getattr(e, "offset", 0) * 2
        end = start + (getattr(e, "length", 0) * 2)

        open_tag = ""
        close_tag = ""

        if isinstance(e, MessageEntityBold):
            open_tag, close_tag = "<b>", "</b>"
        elif isinstance(e, MessageEntityItalic):
            open_tag, close_tag = "<i>", "</i>"
        elif isinstance(e, MessageEntityCode):
            open_tag, close_tag = "<code class=\"tg-code\">", "</code>"
        elif isinstance(e, MessageEntityPre):
            lang = getattr(e, "language", "") or ""
            cls = f" class=\"language-{lang} tg-pre\"" if lang else " class=\"tg-pre\""
            open_tag, close_tag = f"<pre><code{cls}>", "</code></pre>"
        elif isinstance(e, MessageEntityTextUrl):
            open_tag, close_tag = f"<a class=\"tg-link\" href=\"{_escape(e.url)}\" target=\"_blank\" rel=\"noopener\">", "</a>"
        elif isinstance(e, MessageEntityUrl):
            open_tag, close_tag = "<a class=\"tg-link\" href=\"", "\" target=\"_blank\" rel=\"noopener\">"
        elif isinstance(e, MessageEntityUnderline):
            open_tag, close_tag = "<u>", "</u>"
        elif isinstance(e, MessageEntityStrike):
            open_tag, close_tag = "<s>", "</s>"
        elif isinstance(e, MessageEntitySpoiler):
            open_tag, close_tag = "<span class=\"spoiler\">", "</span>"
        elif isinstance(e, MessageEntityBlockquote):
            open_tag, close_tag = "<blockquote>", "</blockquote>"
        elif isinstance(e, MessageEntityCustomEmoji):
            doc_id = getattr(e, "document_id", 0)
            open_tag, close_tag = f"<span class=\"tg-custom-emoji\" data-emoji-id=\"{doc_id}\">", "</span>"
        elif isinstance(e, (MessageEntityMention, MessageEntityBotCommand)):
            open_tag, close_tag = "<span class=\"tg-link\">", "</span>"
        else:
            continue

        insertions.append((start, 0, open_tag))
        insertions.append((end, -1, close_tag))

    insertions.sort(key=lambda x: (x[0], x[1]))

    res = []
    last_idx = 0
    for pos, _, tag in insertions:
        if pos > last_idx:
            chunk = u16[last_idx:pos].decode("utf-16-le", errors="ignore")
            res.append(_escape(chunk))
            last_idx = pos
        res.append(tag)
    if last_idx < len(u16):
        res.append(_escape(u16[last_idx:].decode("utf-16-le", errors="ignore")))

    return "".join(res)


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
class Token(loader.Module):
    """Менеджер токенов ботов, дампа истории сообщений и Telegram Serverless Mini App"""

    strings = {
        "name": "Token",
        "_cls_doc": "Bot dumper and Serverless Mini App manager",
        "_cmd_doc_t": "Open Bot Dumper and Serverless Mini App manager",
        "_cfg_tgcloud_token": "CLI access token from @BotFather for tgcloud serverless deploy (app<id>:<secret>)",
        "_cfg_api_id": "Custom Telegram API ID for MTProto sessions (optional, falls back to client)",
        "_cfg_api_hash": "Custom Telegram API Hash for MTProto sessions (optional, falls back to client)",
        "_cfg_app_short_name": "Mini App short name in @BotFather to use t.me/<bot>/<app> links",
        "main_menu": (
            "<b>Token Dumper</b>\n"
            "<blockquote>Dumped bots: <b>{count}</b></blockquote>\n"
            "{bot_list}"
        ),
        "main_menu_empty": (
            "<b>Token Dumper</b>\n"
            "<blockquote>No bots dumped yet\n"
            "Press the button below and send a bot token from @BotFather - its dialogs will be dumped into a serverless Mini App</blockquote>"
        ),
        "btn_add_token": "Add Bot Token",
        "token_alive": "active",
        "token_dead": "revoked - re-dump with a fresh token",
        "token_unknown": "check failed",
        "btn_refresh": "Refresh",
        "btn_back": "Back",
        "btn_close": "Close",
        "btn_open_app": "Open Mini App",
        "deploy_failed": "<b>Serverless deployment failed</b>",
        "btn_redump": "Re-dump",
        "btn_delete": "Delete",
        "btn_cancel": "Cancel",
        "input_token": "Send bot API token (from @BotFather):",
        "cli_token_needed": (
            "<b>CLI Token Not Configured</b>\n"
            "<blockquote>Configure your tgcloud CLI token first:\n"
            "<code>.cfg Token TGCLOUD_TOKEN app&lt;id&gt;:&lt;secret&gt;</code></blockquote>"
        ),
        "token_invalid": (
            "<b>Invalid Token</b>\n"
            "<blockquote>The token was not accepted by Telegram API</blockquote>"
        ),
        "bot_auth_failed": (
            "<b>Auth Error</b>\n"
            "<blockquote>Could not authorize bot via MTProto / Bot API</blockquote>"
        ),
        "flood_wait": (
            "<b>Telegram FloodWait</b>\n"
            "<blockquote>Need to wait {seconds} sec for MTProto session authorization</blockquote>"
        ),
        "dumping_progress": (
            "<b>Dumping History</b>\n"
            "<blockquote>Collecting messages and dialogs for @{username}...\n"
            "Please wait.</blockquote>"
        ),
        "dump_complete": (
            "<b>Dump Completed</b>\n"
            "<blockquote><b>{name}</b> @{username}\n"
            "ID: <code>{bot_id}</code>\n"
            "Dialogs: <b>{chats_count}</b> · Messages: <b>{messages_count}</b>\n"
            "Access: <b>Owner Only (Encrypted)</b> · PIN: <code>{pin}</code></blockquote>\n"
            "<b>Mini App:</b> <code>{app_url}</code>"
        ),
        "bot_view": (
            "<b>{name}</b> @{username}\n"
            "<blockquote>ID: <code>{bot_id}</code>\n"
            "Dialogs: <b>{chats_count}</b> · Messages: <b>{messages_count}</b>\n"
            "Access: <b>Owner Only (Encrypted)</b> · PIN: <code>{pin}</code>\n"
            "Token: <b>{token_status}</b></blockquote>\n"
            "<b>Mini App:</b>\n"
            "<blockquote><code>{app_url}</code></blockquote>"
        ),
        "deleted": (
            "<b>Dump Deleted</b>\n"
            "<blockquote>Dump data and bot session removed successfully.</blockquote>"
        ),
    }

    strings_ru = {
        "name": "Token",
        "_cls_doc": "Менеджер дампа ботов и Telegram Serverless Mini App",
        "_cmd_doc_t": "Открыть менеджер дампа ботов и Mini App",
        "_cfg_tgcloud_token": "CLI Access токен от @BotFather для tgcloud деплоя (app<id>:<secret>)",
        "_cfg_api_id": "Telegram API ID для авторизации MTProto сессий (опционально)",
        "_cfg_api_hash": "Telegram API Hash для авторизации MTProto сессий (опционально)",
        "_cfg_app_short_name": "Short name приложения из @BotFather для ссылок t.me/<bot>/<app>",
        "main_menu": (
            "<b>Token Dumper</b>\n"
            "<blockquote>Сохранённые дампы: <b>{count}</b></blockquote>\n"
            "{bot_list}"
        ),
        "main_menu_empty": (
            "<b>Token Dumper</b>\n"
            "<blockquote>Пока нет сохранённых ботов\n"
            "Нажми кнопку ниже и пришли токен бота из @BotFather - его диалоги будут выгружены в serverless Mini App</blockquote>"
        ),
        "btn_add_token": "Ввести токен бота",
        "token_alive": "активен",
        "token_dead": "отозван - передампи со свежим токеном",
        "token_unknown": "не удалось проверить",
        "btn_refresh": "Обновить",
        "btn_back": "Назад",
        "btn_close": "Закрыть",
        "btn_open_app": "Открыть Mini App",
        "deploy_failed": "<b>Не удалось опубликовать Serverless</b>",
        "btn_redump": "Передампить",
        "btn_delete": "Удалить",
        "btn_cancel": "Отмена",
        "input_token": "Токен бота",
        "cli_token_needed": (
            "<b>Не задан CLI токен</b>\n"
            "<blockquote>Для деплоя на Serverless задайте CLI токен в конфиге:\n"
            "<code>.cfg Token TGCLOUD_TOKEN app&lt;id&gt;:&lt;secret&gt;</code></blockquote>"
        ),
        "token_invalid": (
            "<b>Некорректный токен</b>\n"
            "<blockquote>Токен не найден или отклонен Telegram API</blockquote>"
        ),
        "bot_auth_failed": (
            "<b>Ошибка авторизации</b>\n"
            "<blockquote>Не удалось подключиться к боту через MTProto/API</blockquote>"
        ),
        "flood_wait": (
            "<b>Telegram FloodWait</b>\n"
            "<blockquote>Требуется подождать {seconds} сек. для авторизации новой сессии MTProto.</blockquote>"
        ),
        "dumping_progress": (
            "<b>Дамп истории сообщений</b>\n"
            "<blockquote>Сбор диалогов бота @{username}...\n"
            "Пожалуйста, подождите.</blockquote>"
        ),
        "dump_complete": (
            "<b>Дамп бота завершён</b>\n"
            "<blockquote><b>{name}</b> @{username}\n"
            "ID: <code>{bot_id}</code>\n"
            "Диалогов: <b>{chats_count}</b> · Сообщений: <b>{messages_count}</b>\n"
            "Доступ: <b>Только владелец (зашифровано)</b> · PIN: <code>{pin}</code></blockquote>\n"
            "<b>Mini App:</b> <code>{app_url}</code>"
        ),
        "bot_view": (
            "<b>{name}</b> @{username}\n"
            "<blockquote>ID: <code>{bot_id}</code>\n"
            "Диалогов: <b>{chats_count}</b> · Сообщений: <b>{messages_count}</b>\n"
            "Доступ: <b>Только владелец (зашифровано)</b> · PIN: <code>{pin}</code>\n"
            "Токен: <b>{token_status}</b></blockquote>\n"
            "<b>Mini App:</b>\n"
            "<blockquote><code>{app_url}</code></blockquote>"
        ),
        "deleted": (
            "<b>Дамп удален</b>\n"
            "<blockquote>Данные дампа и сессия бота успешно удалены.</blockquote>"
        ),
    }

    def __init__(self):
        self.config = loader.ModuleConfig(
            loader.ConfigValue(
                "TGCLOUD_TOKEN",
                "",
                lambda: self._s("_cfg_tgcloud_token"),
                validator=loader.validators.Hidden(),
            ),
            loader.ConfigValue(
                "API_ID",
                None,
                lambda: self._s("_cfg_api_id"),
                validator=loader.validators.Integer(),
            ),
            loader.ConfigValue(
                "API_HASH",
                None,
                lambda: self._s("_cfg_api_hash"),
                validator=loader.validators.Hidden(),
            ),
            loader.ConfigValue(
                "APP_SHORT_NAME",
                "",
                lambda: self._s("_cfg_app_short_name"),
            ),
        )

    async def client_ready(self, client, db):
        self._client = client
        self._db = db
        self._owner_id = getattr(client, "tg_id", None) or (await client.get_me()).id
        if self._get_cli_token():
            try:
                await asyncio.to_thread(self._migrate_legacy_dumps, self._owner_id)
            except Exception:
                logger.exception("Token legacy dump migration failed")

    def _migrate_legacy_dumps(self, owner):
        project = os.path.join(self._get_user_tmp_dir(owner), "serverless")
        dist = os.path.join(project, "dist")
        dumps = os.path.join(dist, "Token", "dumps")
        if not os.path.isdir(dumps):
            return
        marker = os.path.join(project, ".secure-dump-deploy")
        entries = [
            entry for entry in os.scandir(dumps)
            if entry.name.isascii() and entry.name.isdigit() and entry.is_dir(follow_symlinks=False)
        ]
        legacy = [entry for entry in entries if os.path.isfile(os.path.join(entry.path, "data.json"))]
        if not legacy and not os.path.isfile(marker):
            return
        template = self._get_html_template()
        if 'await Gl("dump_"+ne' not in template:
            raise RuntimeError("Protected dump frontend unavailable")
        endpoints = os.path.join(project, "tgcloud", "endpoints")
        os.makedirs(endpoints, exist_ok=True)
        for entry in legacy:
            try:
                with open(os.path.join(entry.path, "data.json"), encoding="utf-8") as file:
                    archive = json.load(file)
                payload = archive.get("encrypted")
                if isinstance(payload, str) and str(archive.get("owner_id")) == str(owner):
                    encrypted = base64.b64decode(payload, validate=True)
                    key = str(owner).encode("ascii")
                    raw = bytes(byte ^ key[index % len(key)] for index, byte in enumerate(encrypted)).decode("utf-8")
                    dump = json.loads(raw)
                    if str(dump.get("owner_id")) != str(owner) or str(dump.get("bot", {}).get("id")) != entry.name:
                        continue
                    self._store_dump_cache(self._get_user_tmp_dir(owner, entry.name), raw)
                    self._write_dump_endpoints(endpoints, entry.name, owner, payload)
            except (OSError, ValueError, AttributeError):
                logger.warning("Token could not migrate legacy dump %s", entry.name)
        with open(marker, "w", encoding="utf-8"):
            pass
        self._replace_dump_pages(dist, template)
        config = os.path.join(project, "tgcloud.jsonc")
        if os.path.isfile(config):
            with open(config, encoding="utf-8") as file:
                settings = file.read()
            with open(config, "w", encoding="utf-8") as file:
                file.write(settings.replace('"spa": true', '"spa": false'))
        if not self._publish_pending(project):
            logger.warning("Token could not publish the protected legacy dumps")

    def _s(self, key, **kwargs):
        try:
            return self.strings[key].format(prefix=self.get_prefix(), **kwargs)
        except (KeyError, IndexError):
            return self.strings.get(key, key)

    def _get_api_creds(self) -> tuple[int, str]:
        api_id = self.config.get("API_ID")
        api_hash = self.config.get("API_HASH")

        if not api_id and hasattr(self, "_client") and self._client:
            api_id = getattr(self._client, "api_id", None)
        if not api_hash and hasattr(self, "_client") and self._client:
            api_hash = getattr(self._client, "api_hash", None)

        if not api_id:
            api_id = 2040
        if not api_hash:
            api_hash = "b18441a1ff607e10a989891a5462e627"

        return int(api_id), str(api_hash)

    def _private_dir(self, *parts: str) -> str:
        base = os.path.join(os.path.expanduser("~"), ".token_on_userbot")
        os.makedirs(base, mode=0o700, exist_ok=True)
        os.chmod(base, 0o700)
        path = os.path.join(base, *[str(part) for part in parts if str(part)])
        os.makedirs(path, mode=0o700, exist_ok=True)
        os.chmod(path, 0o700)
        return path

    def _get_user_tmp_dir(self, user_id: int, bot_id: str = "") -> str:
        return self._private_dir(user_id, bot_id)

    def _get_cli_token(self) -> str:
        token = self.config.get("TGCLOUD_TOKEN")
        if not token and hasattr(self, "_db") and self._db:
            token = self._db.get("Token", "tgcloud_token", "")
        if not token:
            token = os.environ.get("TGCLOUD_TOKEN", "")
        return (token or "").strip()

    def _get_inline_bot_id(self) -> str:
        cli_token = self._get_cli_token()
        if cli_token and cli_token.startswith("app"):
            return cli_token.split(":")[0].replace("app", "")
        if hasattr(self, "inline") and getattr(self.inline, "bot_id", None):
            return str(self.inline.bot_id)
        return "8288899778"

    def _get_inline_bot_username(self) -> str:
        if hasattr(self, "inline") and getattr(self.inline, "bot_username", None):
            return self.inline.bot_username
        if hasattr(self, "_db") and self._db:
            uname = (
                self._db.get("Token", "inline_bot_username", "")
                or self._db.get("friendly-telegram", "bot_username", "")
                or self._db.get("main", "bot_username", "")
            )
            if uname:
                return uname
        return ""

    def _get_app_url(self, bot_id: str) -> str:
        inline_bot_id = self._get_inline_bot_id()
        short_name = self.config.get("APP_SHORT_NAME", "").strip()
        if not short_name and hasattr(self, "_db") and self._db:
            short_name = self._db.get("Token", "app_short_name", "")
        bot_uname = self._get_inline_bot_username()
        if short_name and bot_uname:
            return f"https://t.me/{bot_uname}/{short_name}?startapp={bot_id}"
        return f"https://app{inline_bot_id}.tgcloud.ai/Token/dumps/{bot_id}"

    def _find_storage_file(self, rel_name: str) -> str:
        candidates = [
            os.path.join("Storage", "Token", rel_name),
            os.path.join(os.getcwd(), "Storage", "Token", rel_name),
            os.path.expanduser(f"~/Feroku/Storage/Token/{rel_name}"),
            os.path.expanduser(f"~/Storage/Token/{rel_name}"),
            f"/home/user/Storage/Token/{rel_name}",
        ]
        if hasattr(utils, "get_base_dir"):
            try:
                base = utils.get_base_dir()
                if base:
                    candidates.insert(0, os.path.join(base, "Storage", "Token", rel_name))
            except Exception:
                pass
        for path in candidates:
            if path and os.path.isfile(path):
                return path
        return ""

    def _find_web_file(self, rel_name: str) -> str:
        return self._find_storage_file(os.path.join("web", rel_name))

    def _get_bots(self) -> dict:
        return self._db.get("Token", "bots", {})

    def _set_bots(self, bots: dict):
        self._db.set("Token", "bots", bots)

    def _save_bot(self, bot_id: str, data: dict):
        bots = self._get_bots()
        bots[str(bot_id)] = data
        self._set_bots(bots)

    def _remove_bot(self, bot_id: str):
        bots = self._get_bots()
        if str(bot_id) in bots:
            del bots[str(bot_id)]
            self._set_bots(bots)

    def _validate_token_api(self, token: str) -> dict:
        match = BOT_TOKEN_PATTERN.fullmatch(str(token or "").strip())
        if not match:
            return None
        token = match.group(1)
        url = f"https://api.telegram.org/bot{token}/getMe"
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "TelegramBotDumper/2.0"})
            with urllib.request.urlopen(req, timeout=10) as r:
                if r.status != 200:
                    return None
                data = json.loads(r.read().decode("utf-8"))
                if data.get("ok"):
                    return data.get("result")
        except Exception:
            pass
        return None

    def _get_chat_id(self, m) -> int:
        if isinstance(m.peer_id, PeerUser):
            return m.peer_id.user_id
        if isinstance(m.peer_id, PeerChat):
            return -m.peer_id.chat_id
        if isinstance(m.peer_id, PeerChannel):
            return int(f"-100{m.peer_id.channel_id}")
        return 0

    async def _resolve_entities(self, client: TelegramClient, chat_ids: set) -> dict:
        entities = {}
        for cid in chat_ids:
            try:
                ent = await client.get_entity(cid)
                first = getattr(ent, "first_name", "") or ""
                last = getattr(ent, "last_name", "") or ""
                title = getattr(ent, "title", "") or ""
                display_name = (first + " " + last).strip() or title or f"Dialog {cid}"
                username = getattr(ent, "username", "") or ""
                entities[str(cid)] = {
                    "name": display_name,
                    "first_name": first,
                    "last_name": last,
                    "username": username,
                    "id": cid,
                }
            except Exception:
                entities[str(cid)] = {
                    "name": f"Dialog {cid}",
                    "first_name": f"Dialog {cid}",
                    "last_name": "",
                    "username": "",
                    "id": cid,
                }
        return entities

    async def _dump_messages(self, client: TelegramClient) -> list:
        curr = 1
        step = 100
        empty_streak = 0
        all_msgs = []
        while empty_streak < 2 and curr < 50000:
            chunk = list(range(curr, curr + step))
            try:
                res = await client(GetMessagesRequest(chunk))
                found = [m for m in res.messages if not isinstance(m, MessageEmpty)]
                if not found:
                    empty_streak += 1
                else:
                    empty_streak = 0
                    all_msgs.extend(found)
            except Exception:
                break
            curr += step
        return all_msgs

    async def _dump_previews(self, client, messages):
        previews = {}
        used = 0
        attempts = 0
        for message in reversed(messages):
            if not (message.photo or message.document):
                continue
            if attempts >= 100 or used >= 4_000_000:
                break
            attempts += 1
            try:
                data = await asyncio.wait_for(client.download_media(message, bytes, thumb=0), 5)
            except FloodWaitError:
                break
            except Exception:
                continue
            if not data or len(data) > 80_000 or not data.startswith(b"\xff\xd8\xff"):
                continue
            previews[(self._get_chat_id(message), message.id)] = base64.b64encode(data).decode("ascii")
            used += len(data)
        return previews

    def _get_html_template(self) -> str:
        local_path = self._find_web_file("index.html")
        if local_path:
            try:
                with open(local_path, "r", encoding="utf-8") as f:
                    return f.read()
            except Exception:
                pass
        try:
            req = urllib.request.Request(GITHUB_WEB_URL, headers={"User-Agent": "TelegramBotDumper/2.0"})
            with urllib.request.urlopen(req, timeout=10) as r:
                if r.status == 200:
                    return r.read().decode("utf-8")
        except Exception:
            pass
        return ""

    @staticmethod
    def _replace_dump_pages(dist_dir, template):
        app = os.path.join(dist_dir, "Token")
        dumps = os.path.join(app, "dumps")
        pages = [dist_dir, app]
        if os.path.isdir(dumps):
            pages.extend(entry.path for entry in os.scandir(dumps) if entry.is_dir(follow_symlinks=False))
        for page in pages:
            stale = os.path.join(page, "data.json")
            if os.path.lexists(stale):
                os.unlink(stale)
            with open(os.path.join(page, "index.html"), "w", encoding="utf-8") as file:
                file.write(template)

    @staticmethod
    def _write_dump_endpoints(directory, bot_id, owner, payload):
        if not bot_id.isascii() or not bot_id.isdigit():
            raise ValueError("Invalid bot ID")
        prefix = f"dump_{bot_id}"
        guard = (
            "import { EndpointError } from 'sdk'\n"
            "export default async function (input, ctx) {\n"
            f"  if (String(ctx.initData?.user?.id ?? '') !== '{int(owner)}') "
            "throw new EndpointError('Access denied', { code: 'FORBIDDEN' })\n"
        )
        for filename in os.listdir(directory):
            if filename.startswith(prefix + "_") and filename.endswith(".js"):
                os.unlink(os.path.join(directory, filename))
        names = []
        for offset in range(0, len(payload), 750_000):
            name = f"{prefix}_{len(names)}"
            names.append(name)
            content = json.dumps({"chunk": payload[offset:offset + 750_000]})
            with open(os.path.join(directory, name + ".js"), "w", encoding="utf-8") as file:
                file.write(guard + f"  return {content}\n}}\n")
        with open(os.path.join(directory, prefix + ".js"), "w", encoding="utf-8") as file:
            file.write(guard + f"  return {json.dumps({'parts': names})}\n}}\n")

    @staticmethod
    def _store_dump_cache(bot_dir, text):
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=bot_dir, delete=False) as cache:
            cache.write(text)
        try:
            os.replace(cache.name, os.path.join(bot_dir, "dump-cache.json"))
        finally:
            if os.path.exists(cache.name):
                os.unlink(cache.name)

    def _publish_pending(self, project):
        marker = os.path.join(project, ".secure-dump-deploy")
        with open(marker, "a", encoding="utf-8"):
            pass
        if not self._deploy_serverless(project):
            return False
        os.unlink(marker)
        return True

    def _deploy_serverless(self, project_dir: str) -> bool:
        tgcloud_token = self._get_cli_token()
        if not tgcloud_token:
            return False
        env = os.environ.copy()
        env["TGCLOUD_TOKEN"] = tgcloud_token
        try:
            res = subprocess.run(
                ["npx", "--yes", "@tgcloud/cli", "push", "--force"],
                cwd=project_dir,
                env=env,
                capture_output=True,
                text=True,
                timeout=120,
            )
            if res.returncode == 0:
                try:
                    subprocess.run(
                        ["npx", "--yes", "@tgcloud/cli", "migrate", "--force"],
                        cwd=project_dir,
                        env=env,
                        capture_output=True,
                        text=True,
                        timeout=120,
                    )
                except Exception as e:
                    logger.warning(f"Serverless migrate error: {e}")
            return res.returncode == 0
        except Exception as e:
            logger.warning(f"Serverless push error: {e}")
            return False

    def _write_serverless_extras(self, serverless_dir: str, dist_dir: str, owner_id: int = 0):
        bots = self._get_bots()
        registry = []
        for bid, info in bots.items():
            registry.append({
                "bot_id": str(bid),
                "name": info.get("name", "Bot"),
                "username": info.get("username", ""),
                "token": info.get("token", ""),
                "chats": info.get("chats_count", 0),
                "messages": info.get("messages_count", 0),
            })
        registry_js = "export default " + json.dumps(registry, ensure_ascii=False, indent=2) + "\n"

        lib_dir = os.path.join(serverless_dir, "tgcloud", "lib")
        tasks_dir = os.path.join(serverless_dir, "tgcloud", "tasks")
        endpoints_dir = os.path.join(serverless_dir, "tgcloud", "endpoints")
        for d in (lib_dir, tasks_dir, endpoints_dir):
            os.makedirs(d, exist_ok=True)

        with open(os.path.join(lib_dir, "registry.js"), "w", encoding="utf-8") as f:
            f.write(registry_js)

        with open(os.path.join(serverless_dir, "schema.js"), "w", encoding="utf-8") as f:
            f.write(
                "import { sqliteTable, text, integer } from 'sdk'\n\n"
                "export const tokenStatus = sqliteTable('token_status', {\n"
                "  bot_id: text('bot_id').primaryKey(),\n"
                "  status: text('status'),\n"
                "  checked_at: integer('checked_at'),\n"
                "})\n"
            )

        with open(os.path.join(tasks_dir, "validateTokens.js"), "w", encoding="utf-8") as f:
            f.write(
                "import { db } from 'sdk'\n"
                "import registry from '../lib/registry.js'\n"
                "import { tokenStatus } from '../../schema.js'\n\n"
                "export default async function (input, ctx) {\n"
                "  const now = Math.floor(Date.now() / 1000)\n"
                "  const results = []\n"
                "  for (const b of registry) {\n"
                "    let status = 'unknown'\n"
                "    try {\n"
                "      const r = await fetch(`https://api.telegram.org/bot${b.token}/getMe`)\n"
                "      const d = await r.json()\n"
                "      status = d.ok ? 'active' : 'dead'\n"
                "    } catch (e) {}\n"
                "    try {\n"
                "      await db.insert(tokenStatus)\n"
                "        .values({ bot_id: b.bot_id, status, checked_at: now })\n"
                "        .onConflictDoUpdate({ target: tokenStatus.bot_id, set: { status, checked_at: now } })\n"
                "    } catch (e) {}\n"
                "    results.push({ bot_id: b.bot_id, status })\n"
                "  }\n"
                "  return { checked: results.length, results }\n"
                "}\n"
            )

        with open(os.path.join(endpoints_dir, "health.js"), "w", encoding="utf-8") as f:
            f.write(
                "import { EndpointError, db } from 'sdk'\n"
                "import registry from '../lib/registry.js'\n"
                "import { tokenStatus } from '../../schema.js'\n\n"
                f"const OWNER = {owner_id}\n\n"
                "export default async function (input, ctx) {\n"
                "  const user = ctx.initData?.user\n"
                "  if (!user || user.id !== OWNER) {\n"
                "    throw new EndpointError('Access denied', { code: 'FORBIDDEN' })\n"
                "  }\n"
                "  const stored = {}\n"
                "  try {\n"
                "    const rows = await db.select().from(tokenStatus).all()\n"
                "    for (const r of rows) stored[r.bot_id] = r\n"
                "  } catch (e) {}\n"
                "  const dumps = []\n"
                "  for (const b of registry) {\n"
                "    let status = stored[b.bot_id]?.status\n"
                "    let checkedAt = stored[b.bot_id]?.checked_at || 0\n"
                "    if (!status) {\n"
                "      try {\n"
                "        const r = await fetch(`https://api.telegram.org/bot${b.token}/getMe`)\n"
                "        const d = await r.json()\n"
                "        status = d.ok ? 'active' : 'dead'\n"
                "      } catch (e) { status = 'unknown' }\n"
                "      checkedAt = Math.floor(Date.now() / 1000)\n"
                "    }\n"
                "    dumps.push({\n"
                "      bot_id: b.bot_id,\n"
                "      name: b.name,\n"
                "      username: b.username,\n"
                "      chats: b.chats,\n"
                "      messages: b.messages,\n"
                "      token_status: status,\n"
                "      checked_at: checkedAt,\n"
                "    })\n"
                "  }\n"
                "  return { total: dumps.length, dumps }\n"
                "}\n"
            )

        with open(os.path.join(endpoints_dir, "dumps.js"), "w", encoding="utf-8") as f:
            f.write(
                "import { EndpointError } from 'sdk'\n"
                "import registry from '../lib/registry.js'\n\n"
                f"const OWNER = {owner_id}\n\n"
                "export default async function (input, ctx) {\n"
                "  const user = ctx.initData?.user\n"
                "  if (!user || user.id !== OWNER) {\n"
                "    throw new EndpointError('Access denied', { code: 'FORBIDDEN' })\n"
                "  }\n"
                "  return {\n"
                "    dumps: registry.map((b) => ({\n"
                "      bot_id: b.bot_id,\n"
                "      name: b.name,\n"
                "      username: b.username,\n"
                "      chats: b.chats,\n"
                "      messages: b.messages,\n"
                "    })),\n"
                "  }\n"
                "}\n"
            )

        health_dir = os.path.join(dist_dir, "Token", "health")
        os.makedirs(health_dir, exist_ok=True)
        with open(os.path.join(health_dir, "index.html"), "w", encoding="utf-8") as f:
            f.write(HEALTH_PAGE_HTML)

    async def _build_main_menu(self):
        bots = self._get_bots()
        if not bots:
            text = self._s("main_menu_empty")
        else:
            lines = []
            for bid, binfo in bots.items():
                uname = binfo.get("username", "")
                name = binfo.get("name", f"Bot {bid}")
                ccnt = binfo.get("chats_count", 0)
                mcnt = binfo.get("messages_count", 0)
                lines.append(f"<blockquote><b>{name}</b> @{uname}\nID: <code>{bid}</code> · Chats: <b>{ccnt}</b> · Messages: <b>{mcnt}</b></blockquote>")
            text = self._s(
                "main_menu",
                count=len(bots),
                bot_list="\n".join(lines),
            )

        markup = [
            [
                {
                    "text": self._s("btn_add_token"),
                    "input": self._s("input_token"),
                    "handler": self._cb_token_input,
                    "style": "success",
                }
            ]
        ]

        if bots:
            for bid, binfo in bots.items():
                uname = binfo.get("username") or bid
                markup.append(
                    [
                        {
                            "text": f"@{uname}",
                            "callback": self._cb_bot_view,
                            "args": (bid,),
                            "style": "primary",
                        }
                    ]
                )

        markup.append(
            [
                {
                    "text": self._s("btn_close"),
                    "callback": self._cb_close,
                    "style": "danger",
                }
            ]
        )
        return text, markup

    async def _cb_close(self, call: InlineCall):
        await call.delete()

    async def _cb_main_menu(self, call: InlineCall):
        text, markup = await self._build_main_menu()
        await self._edit_rich(call, text, reply_markup=markup)

    async def _cb_token_input(self, call: InlineCall, query: str):
        match = BOT_TOKEN_PATTERN.search(query.strip())
        if not match:
            await self._edit_rich(
                call,
                self._s("token_invalid"),
                reply_markup=[
                    [
                        {
                            "text": self._s("btn_back"),
                            "callback": self._cb_main_menu,
                            "style": "danger",
                        }
                    ]
                ],
            )
            return

        token = match.group(1)
        info = await asyncio.to_thread(self._validate_token_api, token)
        if not info:
            await self._edit_rich(
                call,
                self._s("bot_auth_failed"),
                reply_markup=[
                    [
                        {
                            "text": self._s("btn_back"),
                            "callback": self._cb_main_menu,
                            "style": "danger",
                        }
                    ]
                ],
            )
            return

        bot_id = str(info.get("id"))
        name = info.get("first_name") or "Bot"
        username = info.get("username") or ""

        await self._start_dump(call, token, bot_id, name, username)

    async def _start_dump(
        self,
        call: InlineCall,
        token: str,
        bot_id: str,
        name: str,
        username: str,
    ):
        user_id = call.from_user.id
        if user_id != self._owner_id:
            return
        await self._edit_rich(call, self._s("dumping_progress", username=_escape(username)))

        bot_dir = self._get_user_tmp_dir(user_id, bot_id)
        session_file = os.path.join(bot_dir, f"sess_{bot_id}")

        serverless_dir = os.path.join(self._get_user_tmp_dir(user_id), "serverless")
        dist_dir = os.path.join(serverless_dir, "dist")
        app_dist_dir = os.path.join(dist_dir, "Token")
        bot_dist_dir = os.path.join(app_dist_dir, "dumps", bot_id)
        endpoints_dir = os.path.join(serverless_dir, "tgcloud", "endpoints")
        os.makedirs(bot_dist_dir, exist_ok=True)
        os.makedirs(endpoints_dir, exist_ok=True)

        api_id, api_hash = self._get_api_creds()
        client = TelegramClient(session_file, api_id, api_hash)
        raw_msgs = []
        previews = {}
        entities = {}
        messages_by_chat = {}
        chats_list = []
        total_msgs_count = 0

        try:
            await client.start(bot_token=token)
            raw_msgs = await self._dump_messages(client)

            chat_ids = set()
            for m in raw_msgs:
                cid = self._get_chat_id(m)
                if cid:
                    chat_ids.add(cid)

            entities = await self._resolve_entities(client, chat_ids)
            previews = await self._dump_previews(client, raw_msgs)
            await client.disconnect()
        except FloodWaitError as e:
            try:
                await client.disconnect()
            except Exception:
                pass
            found_cache = False
            candidates = [
                os.path.join(bot_dir, "dump-cache.json"),
            ]
            for c_path in candidates:
                if c_path and os.path.isfile(c_path):
                    try:
                        with open(c_path, "r", encoding="utf-8") as f:
                            cached = json.load(f)
                        if str(cached.get("bot", {}).get("id")) == str(bot_id):
                            chats_list = cached.get("chats", [])
                            messages_by_chat = cached.get("messages", {})
                            total_msgs_count = cached.get("total_messages", 0)
                            found_cache = True
                            break
                    except Exception:
                        pass
            if not found_cache:
                await self._edit_rich(
                    call,
                    self._s("flood_wait", seconds=e.seconds),
                    reply_markup=[
                        [
                            {
                                "text": self._s("btn_back"),
                                "callback": self._cb_main_menu,
                                "style": "danger",
                            }
                        ]
                    ],
                )
                return
        except Exception as e:
            logger.error(f"Dump error: {e}")
            try:
                await client.disconnect()
            except Exception:
                pass
            await self._edit_rich(
                call,
                self._s("bot_auth_failed"),
                reply_markup=[
                    [
                        {
                            "text": self._s("btn_back"),
                            "callback": self._cb_main_menu,
                            "style": "danger",
                        }
                    ]
                ],
            )
            return

        pin = str(random.randint(100000, 999999))

        if not messages_by_chat:
            for m in raw_msgs:
                cid = str(self._get_chat_id(m))
                if not cid or cid == "0":
                    continue
                if cid not in messages_by_chat:
                    messages_by_chat[cid] = []

                m_text = m.message or ""
                m_date = m.date.strftime("%Y-%m-%d %H:%M:%S") if m.date else ""
                m_media = type(m.media).__name__ if m.media else ""

                m_html = _format_layer229_message(m_text, getattr(m, "entities", None))

                reply_id = None
                if getattr(m, "reply_to", None) and getattr(m.reply_to, "reply_to_msg_id", None):
                    reply_id = m.reply_to.reply_to_msg_id

                messages_by_chat[cid].append(
                    {
                        "id": m.id,
                        "out": bool(m.out),
                        "text": m_text,
                        "html": m_html,
                        "date": m_date,
                        "media": m_media,
                        "preview": previews.get((cid, m.id)),
                        "reply_to": reply_id,
                    }
                )

            for cid, msgs in messages_by_chat.items():
                info = entities.get(cid, {"name": f"Dialog {cid}", "username": ""})
                last_msg = msgs[-1] if msgs else None
                last_text = last_msg["text"] if last_msg else ""
                if not last_text and last_msg and last_msg["media"]:
                    last_text = f"[{last_msg['media']}]"
                chats_list.append(
                    {
                        "id": cid,
                        "name": info["name"],
                        "first_name": info.get("first_name", ""),
                        "last_name": info.get("last_name", ""),
                        "username": info["username"],
                        "count": len(msgs),
                        "last": last_text[:60],
                        "date": last_msg["date"] if last_msg else "",
                    }
                )
            chats_list.sort(key=lambda x: x["date"], reverse=True)
            total_msgs_count = len(raw_msgs)

        dump_data = {
            "bot": {"id": bot_id, "name": name, "username": username},
            "owner_id": user_id,
            "pin": pin,
            "total_messages": total_msgs_count,
            "total_chats": len(chats_list),
            "chats": chats_list,
            "messages": messages_by_chat,
        }

        dump_json = json.dumps(dump_data, ensure_ascii=False)
        enc_payload = _encrypt_payload(dump_json, user_id)

        self._store_dump_cache(bot_dir, dump_json)

        template = self._get_html_template()
        if 'await Gl("dump_"+ne' not in template:
            raise RuntimeError("Protected dump frontend unavailable")
        self._replace_dump_pages(dist_dir, template)
        self._write_dump_endpoints(endpoints_dir, str(bot_id), user_id, enc_payload)

        all_bots = self._get_bots()
        bots_to_endpoint = set(all_bots.keys())
        bots_to_endpoint.add(str(bot_id))

        for stale in os.listdir(endpoints_dir):
            if stale.startswith("bot_") and stale.endswith(".js"):
                try:
                    os.remove(os.path.join(endpoints_dir, stale))
                except Exception:
                    pass

        for bid in bots_to_endpoint:
            ep_token = token if str(bid) == str(bot_id) else (all_bots.get(str(bid)) or {}).get("token", "")
            if not ep_token:
                continue
            endpoint_file = os.path.join(endpoints_dir, f"b{bid}.js")
            endpoint_code = (
                "import { EndpointError, fetch } from 'sdk'\n\n"
                f"const TOKEN = '{ep_token}'\n"
                f"const OWNER = {user_id}\n\n"
                "export default async function (input, ctx) {\n"
                "  const user = ctx.initData?.user\n"
                "  if (!user || user.id !== OWNER) {\n"
                "    throw new EndpointError('Access denied', { code: 'FORBIDDEN' })\n"
                "  }\n"
                "  const action = input?.action || 'ping'\n"
                "  if (action === 'ping') {\n"
                "    try {\n"
                "      const r = await fetch(`https://api.telegram.org/bot${TOKEN}/getMe`)\n"
                "      const d = await r.json()\n"
                f"      return {{ bot_id: '{bid}', status: d.ok ? 'active' : 'dead' }}\n"
                "    } catch (e) {\n"
                f"      return {{ bot_id: '{bid}', status: 'dead' }}\n"
                "    }\n"
                "  }\n"
                "  if (action === 'send') {\n"
                "    const chatId = String(input.chat_id || '')\n"
                "    const text = String(input.text || '').slice(0, 4000)\n"
                "    if (!chatId || !text.trim()) {\n"
                "      throw new EndpointError('chat_id and text required', { code: 'BAD_INPUT' })\n"
                "    }\n"
                "    const r = await fetch(`https://api.telegram.org/bot${TOKEN}/sendMessage`, {\n"
                "      method: 'POST',\n"
                "      headers: { 'Content-Type': 'application/json' },\n"
                "      body: JSON.stringify({ chat_id: chatId, text })\n"
                "    })\n"
                "    const d = await r.json()\n"
                "    if (!d.ok) {\n"
                "      throw new EndpointError(d.description || 'Bot API error', { code: 'BOT_API' })\n"
                "    }\n"
                "    return { ok: true, message_id: d.result.message_id }\n"
                "  }\n"
                f"  return {{ bot_id: '{bid}', status: 'active' }}\n"
                "}\n"
            )
            with open(endpoint_file, "w", encoding="utf-8") as f:
                f.write(endpoint_code)

        self._write_serverless_extras(serverless_dir, dist_dir, owner_id=user_id)

        tgcloud_jsonc = os.path.join(serverless_dir, "tgcloud.jsonc")
        with open(tgcloud_jsonc, "w", encoding="utf-8") as f:
            f.write(
                '{\n'
                '  "$schema": "https://raw.githubusercontent.com/telegram-cloud/tgcloud/main/schema.json",\n'
                '  "static": {\n'
                '    "source": "dist",\n'
                '    "spa": false\n'
                '  },\n'
                '  "schedules": {\n'
                '    "validate-tokens": {\n'
                '      "task": "validateTokens",\n'
                '      "cron": "*/15 * * * *"\n'
                '    }\n'
                '  }\n'
                '}\n'
            )

        cli_token = self._get_cli_token()
        if not cli_token:
            await self._edit_rich(
                call,
                self._s("cli_token_needed"),
                reply_markup=[
                    [
                        {
                            "text": self._s("btn_back"),
                            "callback": self._cb_main_menu,
                            "style": "primary",
                        }
                    ]
                ],
            )
            return

        if not await asyncio.to_thread(self._publish_pending, serverless_dir):
            await self._edit_rich(call, self._s("deploy_failed"), reply_markup=[])
            return

        app_url = self._get_app_url(bot_id)
        bot_info = {
            "token": token,
            "bot_id": bot_id,
            "name": name,
            "username": username,
            "owner_id": user_id,
            "pin": pin,
            "chats_count": len(chats_list),
            "messages_count": total_msgs_count,
            "app_url": app_url,
            "bot_dist_dir": bot_dist_dir,
        }
        self._save_bot(bot_id, bot_info)

        text = self._s(
            "dump_complete",
            name=_escape(name),
            username=_escape(username),
            bot_id=bot_id,
            chats_count=len(chats_list),
            messages_count=total_msgs_count,
            pin=pin,
            app_url=app_url,
        )

        markup = [
            [
                {
                    "text": self._s("btn_open_app"),
                    "url": app_url,
                    "style": "success",
                },
                {
                    "text": self._s("btn_back"),
                    "callback": self._cb_main_menu,
                    "style": "primary",
                }
            ],
        ]
        await self._edit_rich(call, text, reply_markup=markup)

    async def _cb_bot_view(self, call: InlineCall, bot_id: str):
        bots = self._get_bots()
        info = bots.get(str(bot_id))
        if not info:
            await self._edit_rich(
                call,
                self._s("deleted"),
                reply_markup=[
                    [
                        {
                            "text": self._s("btn_back"),
                            "callback": self._cb_main_menu,
                            "style": "primary",
                        }
                    ]
                ],
            )
            return

        name = info.get("name", f"Bot {bot_id}")
        username = info.get("username", "")
        chats_count = info.get("chats_count", 0)
        messages_count = info.get("messages_count", 0)
        pin = info.get("pin", "------")
        app_url = info.get("app_url", self._get_app_url(bot_id))

        token_status = self._s("token_unknown")
        if info.get("token"):
            try:
                alive = await asyncio.to_thread(self._validate_token_api, info["token"])
                token_status = self._s("token_alive") if alive else self._s("token_dead")
            except Exception:
                pass

        text = self._s(
            "bot_view",
            name=_escape(name),
            username=_escape(username),
            bot_id=bot_id,
            chats_count=chats_count,
            messages_count=messages_count,
            pin=pin,
            app_url=app_url,
            token_status=token_status,
        )
        markup = [
            [
                {
                    "text": self._s("btn_open_app"),
                    "url": app_url,
                    "style": "success",
                }
            ],
            [
                {
                    "text": self._s("btn_redump"),
                    "callback": self._cb_redump,
                    "args": (bot_id,),
                    "style": "primary",
                },
                {
                    "text": self._s("btn_refresh"),
                    "callback": self._cb_bot_view,
                    "args": (bot_id,),
                    "style": "primary",
                },
            ],
            [
                {
                    "text": self._s("btn_delete"),
                    "callback": self._cb_bot_delete,
                    "args": (bot_id,),
                    "style": "danger",
                },
                {
                    "text": self._s("btn_back"),
                    "callback": self._cb_main_menu,
                    "style": "primary",
                }
            ],
        ]
        await self._edit_rich(call, text, reply_markup=markup)

    async def _cb_redump(self, call: InlineCall, bot_id: str):
        bots = self._get_bots()
        info = bots.get(str(bot_id))
        if not info or not info.get("token"):
            await self._cb_main_menu(call)
            return
        await self._start_dump(
            call,
            info["token"],
            bot_id,
            info.get("name", "Bot"),
            info.get("username", ""),
        )

    async def _cb_bot_delete(self, call: InlineCall, bot_id: str):
        user_id = call.from_user.id
        if user_id != self._owner_id:
            return
        self._remove_bot(bot_id)
        bot_dir = self._get_user_tmp_dir(user_id, bot_id)
        serverless_dir = os.path.join(self._get_user_tmp_dir(user_id), "serverless")
        dist_dir = os.path.join(serverless_dir, "dist")
        serverless_bot_dir = os.path.join(dist_dir, "Token", "dumps", str(bot_id))
        for d in (bot_dir, serverless_bot_dir):
            if os.path.isdir(d):
                try:
                    shutil.rmtree(d)
                except Exception:
                    pass
        endpoint_dir = os.path.join(serverless_dir, "tgcloud", "endpoints")
        if os.path.isdir(endpoint_dir):
            for filename in os.listdir(endpoint_dir):
                if filename in {f"b{bot_id}.js", f"bot_{bot_id}.js", f"dump_{bot_id}.js"} or (
                    filename.startswith(f"dump_{bot_id}_") and filename.endswith(".js")
                ):
                    os.unlink(os.path.join(endpoint_dir, filename))
        try:
            self._write_serverless_extras(serverless_dir, dist_dir, owner_id=user_id)
        except Exception:
            pass
        if not await asyncio.to_thread(self._publish_pending, serverless_dir):
            await self._edit_rich(call, self._s("deploy_failed"), reply_markup=[])
            return
        await self._edit_rich(
            call,
            self._s("deleted"),
            reply_markup=[
                [
                    {
                        "text": self._s("btn_back"),
                        "callback": self._cb_main_menu,
                        "style": "primary",
                    }
                ]
            ],
        )

    @loader.command(
        ru_doc="Открыть менеджер дампа ботов и Mini App",
        en_doc="Open Bot Dumper and Serverless Mini App manager",
    )
    async def t(self, message: Message):
        """Open Bot Dumper and Serverless Mini App manager"""
        text, markup = await self._build_main_menu()
        await self._form_rich(
            text=text,
            reply_markup=markup,
            message=message,
        )

    @staticmethod
    def _rich_message(text):
        markup = _rich_html(text)
        return InputRichMessageHTML(markup, noautolink=True)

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
