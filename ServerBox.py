# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (3, 0, 9)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/ServerBox/MetaBanner.jpeg
# pallet = #4f4986

import logging
import asyncio
import socket
import time

from telethon.errors import FloodWaitError
from telethon.tl.functions.messages import EditForumTopicRequest
import re
from telethon.tl import types as _topic_types, functions as _topic_functions
from .. import loader, utils

logger = logging.getLogger(__name__)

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
class ServerBox(loader.Module):
    """Server resource monitor with CPU, RAM, swap alerts"""

    strings = {
        "name": "ServerBox",
        "reloaded": "<blockquote><b>ServerBox reloaded</b></blockquote>\n<blockquote>Version: <b>{version}</b>\nCPU threshold: <b>{cpu}%</b>\nSystem RAM threshold: <b>{ram}%</b>\nProcess RAM threshold: <b>{process_ram} MB</b>\nSwap threshold: <b>{swap}%</b>\nEverything works</blockquote>",
        "greeting": "<blockquote><b>ServerBox is ready</b></blockquote>\n<blockquote>Version: <b>{version}</b>\nCPU threshold: <b>{cpu}%</b>\nSystem RAM threshold: <b>{ram}%</b>\nProcess RAM threshold: <b>{process_ram} MB</b>\nSwap threshold: <b>{swap}%</b>\nCheck interval: <b>{interval} seconds</b>\nEverything works</blockquote>",
        "cpu_alert": (
            "<pre><code class=\"language-serverbox\">"
            "<b>CPU ALERT</b>\n"
            "----------------\n"
            "Usage:     {cpu}%\n"
            "Threshold: {threshold}%\n"
            "Host:      {hostname}"
            "</code></pre>"
        ),
        "ram_alert": (
            "<pre><code class=\"language-serverbox\">"
            "<b>RAM ALERT</b>\n"
            "----------------\n"
            "Usage:     {ram}%\n"
            "Used:      {used} MB\n"
            "Total:     {total} MB\n"
            "Threshold: {threshold}%\n"
            "Host:      {hostname}"
            "</code></pre>"
        ),
        "ram_process_alert": (
            "<pre><code class=\"language-serverbox\">"
            "<b>RAM PROCESS ALERT</b>\n"
            "----------------\n"
            "Usage:     {used} MB\n"
            "Threshold: {threshold} MB\n"
            "Host:      {hostname}"
            "</code></pre>"
        ),
        "swap_alert": (
            "<pre><code class=\"language-serverbox\">"
            "<b>SWAP ALERT</b>\n"
            "----------------\n"
            "Usage:     {swap}%\n"
            "Used:      {used} MB\n"
            "Total:     {total} MB\n"
            "Threshold: {threshold}%\n"
            "Host:      {hostname}"
            "</code></pre>"
        ),
        "status": (
            "<pre><code class=\"language-serverbox\">"
            "SERVER STATUS\n"
            "----------------\n"
            "Host:      {hostname}\n"
            "CPU:       {cpu}%\n"
            "RAM:       {ram}% ({ram_used}/{ram_total} MB)\n"
            "Swap:      {swap}"
            "</code></pre>"
        ),
        "monitor_started": "<blockquote><b>ServerBox:</b> Monitoring started.</blockquote>",
        "monitor_stopped": "<blockquote><b>ServerBox:</b> Monitoring stopped.</blockquote>",
    }

    strings_ru = {
        "name": "ServerBox",
        "reloaded": "<blockquote><b>ServerBox перезагружен</b></blockquote>\n<blockquote>Версия: <b>{version}</b>\nПорог CPU: <b>{cpu}%</b>\nПорог ОЗУ системы: <b>{ram}%</b>\nПорог ОЗУ процесса: <b>{process_ram} MB</b>\nПорог swap: <b>{swap}%</b>\nВсё работает</blockquote>",
        "greeting": "<blockquote><b>ServerBox готов к работе</b></blockquote>\n<blockquote>Версия: <b>{version}</b>\nПорог CPU: <b>{cpu}%</b>\nПорог ОЗУ системы: <b>{ram}%</b>\nПорог ОЗУ процесса: <b>{process_ram} MB</b>\nПорог swap: <b>{swap}%</b>\nИнтервал проверки: <b>{interval} секунд</b>\nВсё работает</blockquote>",
        "cpu_alert": (
            "<pre><code class=\"language-serverbox\">"
            "<b>CPU ALERT</b>\n"
            "----------------\n"
            "Usage:     {cpu}%\n"
            "Threshold: {threshold}%\n"
            "Host:      {hostname}"
            "</code></pre>"
        ),
        "ram_alert": (
            "<pre><code class=\"language-serverbox\">"
            "<b>RAM ALERT</b>\n"
            "----------------\n"
            "Usage:     {ram}%\n"
            "Used:      {used} MB\n"
            "Total:     {total} MB\n"
            "Threshold: {threshold}%\n"
            "Host:      {hostname}"
            "</code></pre>"
        ),
        "ram_process_alert": (
            "<pre><code class=\"language-serverbox\">"
            "<b>RAM PROCESS ALERT</b>\n"
            "----------------\n"
            "Usage:     {used} MB\n"
            "Threshold: {threshold} MB\n"
            "Host:      {hostname}"
            "</code></pre>"
        ),
        "swap_alert": (
            "<pre><code class=\"language-serverbox\">"
            "<b>SWAP ALERT</b>\n"
            "----------------\n"
            "Usage:     {swap}%\n"
            "Used:      {used} MB\n"
            "Total:     {total} MB\n"
            "Threshold: {threshold}%\n"
            "Host:      {hostname}"
            "</code></pre>"
        ),
        "status": (
            "<pre><code class=\"language-serverbox\">"
            "SERVER STATUS\n"
            "----------------\n"
            "Host:      {hostname}\n"
            "CPU:       {cpu}%\n"
            "RAM:       {ram}% ({ram_used}/{ram_total} MB)\n"
            "Swap:      {swap}"
            "</code></pre>"
        ),
        "monitor_started": "<blockquote><b>ServerBox:</b> Мониторинг запущен.</blockquote>",
        "monitor_stopped": "<blockquote><b>ServerBox:</b> Мониторинг остановлен.</blockquote>",
    }

    def __init__(self):
        self.config = loader.ModuleConfig(
            loader.ConfigValue(
                "CPU_THRESHOLD",
                80.0,
                "CPU usage alert threshold (percent)",
                validator=loader.validators.Float(),
            ),
            loader.ConfigValue(
                "RAM_SYSTEM_THRESHOLD",
                80.0,
                "System RAM usage alert threshold (percent)",
                validator=loader.validators.Float(),
            ),
            loader.ConfigValue(
                "RAM_PROCESS_THRESHOLD",
                500.0,
                "Process RAM usage alert threshold (MB)",
                validator=loader.validators.Float(),
            ),
            loader.ConfigValue(
                "SWAP_THRESHOLD",
                50.0,
                "Swap usage alert threshold (percent)",
                validator=loader.validators.Float(),
            ),
            loader.ConfigValue(
                "NOTIFICATION_INTERVAL",
                5,
                "Notification interval (seconds)",
                validator=loader.validators.Integer(minimum=1),
            ),
        )

        self._owner = None
        self._logger_topic = None
        self._asset_channel = None
        self._monitor_task = None
        self._last_cpu_alert = 0
        self._cpu_high_samples = 0
        self._last_ram_system_alert = 0
        self._last_ram_process_alert = 0
        self._last_swap_alert = 0

    async def client_ready(self):
        self._owner = await self._client.get_me()
        self._asset_channel = self._db.get("feroku.forums", "channel_id", None) or self._db.get("heroku.forums", "channel_id", None)

        if not self._asset_channel:
            logger.warning("[ServerBox] forum channel_id not found, logging disabled.")
            return

        try:
            self._logger_topic = await utils.asset_forum_topic(
                self._client,
                self._db,
                self._asset_channel,
                "ServerBox",
                description="Server resource monitoring alerts.",
                icon_emoji_id=5386654279341747455,
            )
            await _apply_topic_icon(self._client, self._asset_channel, self._logger_topic, 5386654279341747455)
        except Exception as e:
            logger.error(f"[ServerBox] Failed to create/get forum topic: {e}")
            return


        self._start_monitor()
        chat_id = int(f"-100{self._asset_channel}")
        greeting_key = f"serverbox_greeted_{self._asset_channel}_{self._logger_topic.id}"
        already_greeted = self.get(greeting_key, False)

        values = {
            "version": ".".join(map(str, __version__)),
            "cpu": self.config["CPU_THRESHOLD"],
            "ram": self.config["RAM_SYSTEM_THRESHOLD"],
            "process_ram": self.config["RAM_PROCESS_THRESHOLD"],
            "swap": self.config["SWAP_THRESHOLD"],
            "interval": self.config["NOTIFICATION_INTERVAL"],
        }
        if already_greeted:
            await self._send_lifecycle(chat_id, self.strings["reloaded"].format(**values))
        else:
            if await self._send_lifecycle(
                chat_id,
                self.strings["greeting"].format(**values),
            ):
                self.set(greeting_key, True)

    async def _refresh_serverbox_topic(self):
        self._logger_topic = await utils.asset_forum_topic(
            self._client,
            self._db,
            self._asset_channel,
            "ServerBox",
            description="Server resource monitoring alerts.",
            icon_emoji_id=5386654279341747455,
        )
        await _apply_topic_icon(self._client, self._asset_channel, self._logger_topic, 5386654279341747455)

    async def _send_lifecycle(self, chat_id, text):
        try:
            await self._send_topic_rich(chat_id, text, with_video=True)
        except Exception as exc:
            logger.error("[ServerBox] Failed to send greeting: %s", type(exc).__name__)
        else:
            return True

    async def _send_topic_rich(self, chat_id, text, with_video=False):
        return await _retry_topic_send(
            lambda: self._send_with_flood_wait(
                _send_rich_topic, self.inline.bot.client, chat_id, self._logger_topic.id, text, with_video
            ),
            self._refresh_serverbox_topic,
        )

    async def _send_with_flood_wait(self, coro_func, *args, **kwargs):
        for attempt in range(5):
            try:
                return await coro_func(*args, **kwargs)
            except FloodWaitError as e:
                await asyncio.sleep(e.seconds + 1)
            except Exception:
                raise
        return None

    async def _send_log(self, text: str):
        if not self._logger_topic or not self._asset_channel:
            return
        try:
            await self._send_topic_rich(int(f"-100{self._asset_channel}"), text)
        except Exception as e:
            logger.error(f"[ServerBox] Failed to send log: {e}")

    def _get_hostname(self):
        try:
            return socket.gethostname()
        except Exception:
            return "unknown"

    def _get_cpu(self):
        return float(utils.get_cpu_usage())

    def _get_ram(self):
        return utils.get_ram_usage_system()

    def _get_ram_process(self):
        return utils.get_ram_usage()

    def _get_swap(self):
        return utils.get_swap_usage()

    def _start_monitor(self):
        if self._monitor_task is None or self._monitor_task.done():
            self._monitor_task = asyncio.create_task(self._monitor_loop())
            logger.info("[ServerBox] Monitor started.")

    def _stop_monitor(self):
        if self._monitor_task and not self._monitor_task.done():
            self._monitor_task.cancel()
            logger.info("[ServerBox] Monitor stopped.")

    async def _monitor_loop(self):
        while True:
            try:
                await asyncio.sleep(1)

                hostname = self._get_hostname()
                now = time.time()
                interval = self.config["NOTIFICATION_INTERVAL"]

                cpu = self._get_cpu()
                if cpu >= self.config["CPU_THRESHOLD"]:
                    self._cpu_high_samples += 1
                    if self._cpu_high_samples >= 3 and now - self._last_cpu_alert >= interval:
                        await self._send_log(
                            self.strings["cpu_alert"].format(
                                cpu=round(cpu, 1),
                                threshold=self.config["CPU_THRESHOLD"],
                                hostname=hostname,
                            )
                        )
                        self._last_cpu_alert = now
                else:
                    self._cpu_high_samples = 0

                ram = self._get_ram()
                if "error" not in ram and ram["percent"] >= self.config["RAM_SYSTEM_THRESHOLD"]:
                    if now - self._last_ram_system_alert >= interval:
                        await self._send_log(
                            self.strings["ram_alert"].format(
                                ram=ram["percent"],
                                used=ram["used"],
                                total=ram["total"],
                                threshold=self.config["RAM_SYSTEM_THRESHOLD"],
                                hostname=hostname,
                            )
                        )
                        self._last_ram_system_alert = now

                ram_process = self._get_ram_process()
                if ram_process >= self.config["RAM_PROCESS_THRESHOLD"]:
                    if now - self._last_ram_process_alert >= interval:
                        await self._send_log(
                            self.strings["ram_process_alert"].format(
                                used=round(ram_process, 1),
                                threshold=self.config["RAM_PROCESS_THRESHOLD"],
                                hostname=hostname,
                            )
                        )
                        self._last_ram_process_alert = now

                swap = self._get_swap()
                if "error" not in swap and swap["percent"] >= self.config["SWAP_THRESHOLD"]:
                    if now - self._last_swap_alert >= interval:
                        await self._send_log(
                            self.strings["swap_alert"].format(
                                swap=swap["percent"],
                                used=swap["used"],
                                total=swap["total"],
                                threshold=self.config["SWAP_THRESHOLD"],
                                hostname=hostname,
                            )
                        )
                        self._last_swap_alert = now

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"[ServerBox] Monitor loop error: {e}")
                await asyncio.sleep(5)

    async def on_unload(self):
        self._stop_monitor()
