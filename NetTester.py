# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (1, 8, 11)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/NetTester/MetaBanner.jpeg
# pallet = #4a5c90

import secrets
import os
import re
import sys
import time
import shutil
import asyncio
import logging
import importlib
import subprocess

from telethon.tl.types import Message

from telethon.tl.types import InputRichMessageHTML
from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from .. import loader
from ..inline.types import InlineCall

logger = logging.getLogger(__name__)


speedtest = None

OOKLA_MAX_SERVERS = 10
OOKLA_ALL_PARALLEL = 2
OOKLA_ALL_BUDGET = 420
SERVERS_PER_PAGE = 5


def _escape(text):
    if not text:
        return ""
    return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")



def _reset_tmp(uid):
    if type(uid) is not int or uid <= 0:
        raise ValueError("Invalid Telegram owner ID")
    path = f"/tmp/NetTester-{uid}"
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
class NetTester(loader.Module):
    """Network monitoring & speed tests"""

    strings = {
        "name": "NetTester",
        
        "main_menu": (
            "<b>Network Testing Suite</b>\n"
            "Select test type:"
        ),
        
        "btn_speed": "Speed Test",
        "btn_net": "Network Stats",
        "btn_ping": "Ping Test",
        "btn_dns": "DNS Test",
        "btn_ip": "IP Info",
        "btn_back": "Back",
        "btn_close": "Close",
        "btn_ookla": "Ookla Speedtest",
        "btn_cloudflare": "Cloudflare",
        "btn_change_provider": "Provider",
        "btn_auto": "Auto (nearest server)",
        "btn_result": "Open result",
        "btn_again": "Repeat",
        "btn_servers": "Servers",
        "btn_test_all": "Test all servers",
        "btn_left": "<",
        "btn_right": ">",
        
        "speed_menu": (
            "<b>Speed Test</b>\n"
            "Select provider:"
        ),
        "pager": "Page {n}/{m}",

        "speed_progress": "<b>Cloudflare speed test...</b>",
        "speed_result": (
            "<b>Cloudflare Speed Test Results</b>\n"
            "<b>Download:</b>\n"
            "<blockquote>{download}</blockquote>\n"
            "<b>Upload:</b>\n"
            "<blockquote>{upload}</blockquote>\n"
            "<b>Latency:</b>\n"
            "<blockquote>{latency}</blockquote>"
        ),
        "speed_fail": "<b>Cloudflare speed test failed</b>\n<code>{error}</code>",

        "ookla_loading": "<b>Ookla Speedtest</b>\nLoading server list...",
        "ookla_servers": "<b>Ookla Speedtest</b>\nSelect a server:{pager}",
        "ookla_servers_fail": "<b>Failed to load Ookla servers</b>\n<code>{error}</code>",
        "ookla_stage_ping": (
            "<b>Ookla Speedtest</b>\n"
            "<blockquote>Server: <code>{server}</code>\n"
            "Measuring latency...</blockquote>"
        ),
        "ookla_stage_dl": (
            "<b>Ookla Speedtest</b>\n"
            "<blockquote>Server: <code>{server}</code>\n"
            "Ping: <code>{ping} ms</code>\n"
            "Measuring download...</blockquote>"
        ),
        "ookla_stage_ul": (
            "<b>Ookla Speedtest</b>\n"
            "<blockquote>Server: <code>{server}</code>\n"
            "Ping: <code>{ping} ms</code>\n"
            "Download: <code>{dl}</code>\n"
            "Measuring upload...</blockquote>"
        ),
        "ookla_stage_share": (
            "<b>Ookla Speedtest</b>\n"
            "<blockquote>Server: <code>{server}</code>\n"
            "Download: <code>{dl}</code>\n"
            "Upload: <code>{ul}</code>\n"
            "Generating result link...</blockquote>"
        ),
        "ookla_all_stage": (
            "<b>Ookla Speedtest - all servers</b>\n"
            "<blockquote>Testing {i}/{n}: <code>{server}</code>\n"
            "Done: <b>{done}</b> · Failed: <b>{failed}</b></blockquote>"
        ),
        "ookla_all_result": (
            "<b>Ookla Speedtest - summary</b>\n"
            "<blockquote>Servers: <b>{done}/{n}</b> (failed: <b>{failed}</b>)\n"
            "Best download: <b>{best}</b>\n"
            "Average: ↓ <code>{avg_dl}</code> · ↑ <code>{avg_ul}</code> · ping <code>{avg_ping} ms</code></blockquote>\n"
            "<blockquote expandable>{rows}</blockquote>"
        ),
        "ookla_result": (
            "<b>Ookla Speedtest Results</b>\n"
            "<blockquote>"
            "Server: <code>{server}</code>\n"
            "Sponsor: <code>{sponsor}</code>\n"
            "Location: <code>{location}</code> (<code>{distance}</code>)\n"
            "Ping: <code>{ping} ms</code>\n"
            "Download: <code>{download}</code>\n"
            "Upload: <code>{upload}</code>\n"
            "ISP: <code>{isp}</code>\n"
            "Time: <code>{timestamp}</code>{link_line}"
            "</blockquote>"
        ),
        "ookla_fail": "<b>Ookla speed test failed</b>\n<code>{error}</code>",

        "net_stats": (
            "<b>Network Statistics</b>\n"
            "<b>Interfaces:</b>\n"
            "<blockquote>{interfaces}</blockquote>\n"
            "<b>Totals (excl. loopback):</b>\n"
            "<blockquote>"
            "RX: <code>{total_rx}</code>\n"
            "TX: <code>{total_tx}</code>\n"
            "Total: <code>{total}</code>"
            "</blockquote>\n"
            "<b>System uptime:</b> <code>{uptime}</code>"
        ),
        "net_fail": "<b>Cannot read network stats</b>\n<code>{error}</code>",

        "ping_progress": "<b>Pinging services...</b>",
        "ping_result": (
            "<b>Ping Results</b>\n"
            "<b>Services:</b>\n"
            "<blockquote>{services}</blockquote>\n"
            "<b>Telegram DC:</b>\n"
            "<blockquote>{telegram}</blockquote>"
        ),
        "ping_fail": "<b>Ping failed</b>\n<code>{error}</code>",

        "dns_progress": "<b>Testing DNS resolve speed...</b>",
        "dns_result": (
            "<b>DNS Resolve Test</b>\n"
            "<blockquote>{results}</blockquote>"
        ),
        "dns_fail": "<b>DNS test failed</b>\n<code>{error}</code>",

        "ip_progress": "<b>Getting IP info...</b>",
        "ip_result": (
            "<b>IP Information</b>\n"
            "<blockquote>"
            "IP: <code>{ip}</code>\n"
            "Country: <code>{country}</code>\n"
            "Region: <code>{region}</code>\n"
            "City: <code>{city}</code>\n"
            "ISP: <code>{isp}</code>\n"
            "AS: <code>{as_info}</code>\n"
            "Org: <code>{org}</code>\n"
            "Timezone: <code>{timezone}</code>"
            "</blockquote>"
        ),
        "ip_fail": "<b>Failed to get IP info</b>\n<code>{error}</code>",
    }

    strings_ru = {
        "main_menu": (
            "<b>Набор сетевых тестов</b>\n"
            "Выберите тип теста:"
        ),
        
        "btn_speed": "Тест скорости",
        "btn_net": "Сетевая статистика",
        "btn_ping": "Тест пинга",
        "btn_dns": "Тест DNS",
        "btn_ip": "Информация IP",
        "btn_back": "Назад",
        "btn_close": "Закрыть",
        "btn_ookla": "Ookla Speedtest",
        "btn_cloudflare": "Cloudflare",
        "btn_change_provider": "Провайдер",
        "btn_auto": "Авто (ближайший сервер)",
        "btn_result": "Открыть результат",
        "btn_again": "Повторить",
        "btn_servers": "Серверы",
        "btn_test_all": "Замер на всех серверах",
        "btn_left": "<",
        "btn_right": ">",
        
        "speed_menu": (
            "<b>Тест скорости</b>\n"
            "Выберите провайдера:"
        ),
        "pager": "Страница {n}/{m}",

        "speed_progress": "<b>Cloudflare: тест скорости...</b>",
        "speed_result": (
            "<b>Cloudflare: результаты теста</b>\n"
            "<b>Скачивание:</b>\n"
            "<blockquote>{download}</blockquote>\n"
            "<b>Загрузка:</b>\n"
            "<blockquote>{upload}</blockquote>\n"
            "<b>Задержка:</b>\n"
            "<blockquote>{latency}</blockquote>"
        ),
        "speed_fail": "<b>Тест Cloudflare провалился</b>\n<code>{error}</code>",

        "ookla_loading": "<b>Ookla Speedtest</b>\nЗагружаю список серверов...",
        "ookla_servers": "<b>Ookla Speedtest</b>\nВыберите сервер:{pager}",
        "ookla_servers_fail": "<b>Не удалось загрузить серверы Ookla</b>\n<code>{error}</code>",
        "ookla_stage_ping": (
            "<b>Ookla Speedtest</b>\n"
            "<blockquote>Сервер: <code>{server}</code>\n"
            "Измеряем задержку...</blockquote>"
        ),
        "ookla_stage_dl": (
            "<b>Ookla Speedtest</b>\n"
            "<blockquote>Сервер: <code>{server}</code>\n"
            "Пинг: <code>{ping} ms</code>\n"
            "Измеряем скачивание...</blockquote>"
        ),
        "ookla_stage_ul": (
            "<b>Ookla Speedtest</b>\n"
            "<blockquote>Сервер: <code>{server}</code>\n"
            "Пинг: <code>{ping} ms</code>\n"
            "Скачивание: <code>{dl}</code>\n"
            "Измеряем загрузку...</blockquote>"
        ),
        "ookla_stage_share": (
            "<b>Ookla Speedtest</b>\n"
            "<blockquote>Сервер: <code>{server}</code>\n"
            "Скачивание: <code>{dl}</code>\n"
            "Загрузка: <code>{ul}</code>\n"
            "Генерируем ссылку на результат...</blockquote>"
        ),
        "ookla_all_stage": (
            "<b>Ookla Speedtest - все серверы</b>\n"
            "<blockquote>Тестирую {i}/{n}: <code>{server}</code>\n"
            "Готово: <b>{done}</b> · Ошибок: <b>{failed}</b></blockquote>"
        ),
        "ookla_all_result": (
            "<b>Ookla Speedtest - сводка</b>\n"
            "<blockquote>Серверов: <b>{done}/{n}</b> (ошибок: <b>{failed}</b>)\n"
            "Лучший даунлоад: <b>{best}</b>\n"
            "Среднее: ↓ <code>{avg_dl}</code> · ↑ <code>{avg_ul}</code> · пинг <code>{avg_ping} ms</code></blockquote>\n"
            "<blockquote expandable>{rows}</blockquote>"
        ),
        "ookla_result": (
            "<b>Результаты Ookla Speedtest</b>\n"
            "<blockquote>"
            "Сервер: <code>{server}</code>\n"
            "Спонсор: <code>{sponsor}</code>\n"
            "Локация: <code>{location}</code> (<code>{distance}</code>)\n"
            "Пинг: <code>{ping} ms</code>\n"
            "Скачивание: <code>{download}</code>\n"
            "Загрузка: <code>{upload}</code>\n"
            "Провайдер: <code>{isp}</code>\n"
            "Время: <code>{timestamp}</code>{link_line}"
            "</blockquote>"
        ),
        "ookla_fail": "<b>Тест Ookla провалился</b>\n<code>{error}</code>",

        "net_stats": (
            "<b>Сетевая статистика</b>\n"
            "<b>Интерфейсы:</b>\n"
            "<blockquote>{interfaces}</blockquote>\n"
            "<b>Итого (без loopback):</b>\n"
            "<blockquote>"
            "RX: <code>{total_rx}</code>\n"
            "TX: <code>{total_tx}</code>\n"
            "Всего: <code>{total}</code>"
            "</blockquote>\n"
            "<b>Аптайм системы:</b> <code>{uptime}</code>"
        ),
        "net_fail": "<b>Не удалось прочитать сетевую статистику</b>\n<code>{error}</code>",

        "ping_progress": "<b>Пингуем сервисы...</b>",
        "ping_result": (
            "<b>Результаты пинга</b>\n"
            "<b>Сервисы:</b>\n"
            "<blockquote>{services}</blockquote>\n"
            "<b>Telegram DC:</b>\n"
            "<blockquote>{telegram}</blockquote>"
        ),
        "ping_fail": "<b>Пинг провалился</b>\n<code>{error}</code>",

        "dns_progress": "<b>Тестируем скорость DNS резолва...</b>",
        "dns_result": (
            "<b>Тест DNS резолва</b>\n"
            "<blockquote>{results}</blockquote>"
        ),
        "dns_fail": "<b>Тест DNS провалился</b>\n<code>{error}</code>",

        "ip_progress": "<b>Получаем информацию об IP...</b>",
        "ip_result": (
            "<b>Информация об IP</b>\n"
            "<blockquote>"
            "IP: <code>{ip}</code>\n"
            "Страна: <code>{country}</code>\n"
            "Регион: <code>{region}</code>\n"
            "Город: <code>{city}</code>\n"
            "Провайдер: <code>{isp}</code>\n"
            "AS: <code>{as_info}</code>\n"
            "Орг: <code>{org}</code>\n"
            "Часовой пояс: <code>{timezone}</code>"
            "</blockquote>"
        ),
        "ip_fail": "<b>Не удалось получить информацию об IP</b>\n<code>{error}</code>",
    }

    def __init__(self):
        self._ookla_st = None
        self._ookla_servers = []
        self._tmp = None

    async def client_ready(self, client, db):
        self._tmp_uid = getattr(client, "tg_id", None) or (await client.get_me()).id
        self._tmp = await asyncio.to_thread(_reset_tmp, self._tmp_uid)
        self._client = client
        self._db = db
        self._init_dirs()
        await asyncio.get_running_loop().run_in_executor(None, self._install_ookla_sync)

    def _init_dirs(self):
        os.makedirs(os.path.join(self._tmp, "lib"), exist_ok=True)

    def _install_ookla_sync(self):
        global speedtest
        if speedtest is not None:
            return
        lib = os.path.join(self._tmp, "lib")
        os.makedirs(lib, exist_ok=True)
        added = lib not in sys.path
        if added:
            sys.path.insert(0, lib)
        try:
            try:
                import speedtest as _st
            except ImportError:
                subprocess.check_call(
                    [sys.executable, "-m", "pip", "install", "speedtest-cli", "-q", "--target", lib],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    env={**os.environ, "TMPDIR": self._tmp},
                )
                importlib.invalidate_caches()
                import speedtest as _st
        finally:
            if added and lib in sys.path:
                sys.path.remove(lib)
        speedtest = _st

    def _ookla_ready(self):
        if speedtest is None:
            self._install_ookla_sync()

    def _format_bytes(self, b):
        if b < 1024:
            return f"{b} B"
        if b < 1024 * 1024:
            return f"{b / 1024:.1f} KB"
        if b < 1024 * 1024 * 1024:
            return f"{b / (1024 * 1024):.1f} MB"
        return f"{b / (1024 * 1024 * 1024):.2f} GB"

    def _format_speed(self, bps):
        if bps < 1024:
            return f"{bps:.0f} B/s"
        if bps < 1024 * 1024:
            return f"{bps / 1024:.1f} KB/s"
        if bps < 1024 * 1024 * 1024:
            return f"{bps / (1024 * 1024):.1f} MB/s"
        return f"{bps / (1024 * 1024 * 1024):.2f} GB/s"

    def _format_mbps(self, bits):
        if not bits:
            return "0 Mbit/s"
        if bits >= 1_000_000:
            return f"{bits / 1_000_000:.2f} Mbit/s"
        return f"{bits / 1_000:.0f} Kbit/s"

    def _get_system_uptime(self):
        try:
            with open("/proc/uptime", "r") as f:
                seconds = float(f.read().split()[0])
            d, rem = divmod(int(seconds), 86400)
            h, rem = divmod(rem, 3600)
            m, s = divmod(rem, 60)
            parts = []
            if d:
                parts.append(f"{d}d")
            if h:
                parts.append(f"{h}h")
            if m:
                parts.append(f"{m}m")
            parts.append(f"{s}s")
            return " ".join(parts)
        except Exception:
            return "n/a"

    def _get_net_interfaces(self):
        interfaces = []
        total_rx = 0
        total_tx = 0
        try:
            with open("/proc/net/dev", "r") as f:
                lines = f.readlines()
            for line in lines[2:]:
                line = line.strip()
                if not line:
                    continue
                parts = line.split()
                iface = parts[0].rstrip(":")
                rx_bytes = int(parts[1])
                rx_packets = int(parts[2])
                tx_bytes = int(parts[9])
                tx_packets = int(parts[10])
                interfaces.append({
                    "name": iface,
                    "rx_bytes": rx_bytes,
                    "rx_packets": rx_packets,
                    "tx_bytes": tx_bytes,
                    "tx_packets": tx_packets,
                })
                if iface != "lo":
                    total_rx += rx_bytes
                    total_tx += tx_bytes
        except Exception as e:
            return None, 0, 0, str(e)
        return interfaces, total_rx, total_tx, None

    async def _run_download_test(self):
        test_files = [
            ("Cloudflare", "https://speed.cloudflare.com/__down?bytes=10000000"),
            ("Cloudflare", "https://speed.cloudflare.com/__down?bytes=25000000"),
            ("Hetzner", "http://speed.hetzner.de/10MB.bin"),
        ]
        results = []
        tmp_file = _tmp_file(self._tmp, "test_dl.tmp")

        for name, url in test_files:
            try:
                p = await asyncio.create_subprocess_exec(
                    "curl", "-sL", "--max-time", "30",
                    "-o", tmp_file,
                    "-w", "%{speed_download} %{time_total} %{size_download}",
                    url,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                out, _ = await asyncio.wait_for(p.communicate(), timeout=35)
                if p.returncode == 0 and out:
                    parts = out.decode().strip().split()
                    if len(parts) >= 3:
                        elapsed = float(parts[1])
                        size = int(float(parts[2]))
                        if size > 0 and elapsed > 0:
                            speed = size / elapsed
                            results.append((name, speed, elapsed, size))
            except FileNotFoundError:
                try:
                    start = time.time()
                    p = await asyncio.create_subprocess_exec(
                        "wget", "-q", "--timeout=30", "-O", tmp_file, url,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE,
                    )
                    await asyncio.wait_for(p.communicate(), timeout=35)
                    elapsed = time.time() - start
                    if p.returncode == 0 and os.path.exists(tmp_file):
                        size = os.path.getsize(tmp_file)
                        if size > 0 and elapsed > 0:
                            results.append((name, size / elapsed, elapsed, size))
                except Exception:
                    pass
            except Exception:
                continue
            finally:
                try:
                    os.remove(tmp_file)
                except Exception:
                    pass

            if results:
                break

        return results

    async def _run_upload_test(self):
        results = []
        upload_size = 5 * 1024 * 1024
        upload_file = _tmp_file(self._tmp, "test_ul.tmp")

        try:
            with open(upload_file, "wb") as f:
                f.write(os.urandom(upload_size))

            try:
                p = await asyncio.create_subprocess_exec(
                    "curl", "-sL", "--max-time", "30",
                    "-X", "POST",
                    "-F", f"file=@{upload_file}",
                    "-w", "%{speed_upload} %{time_total} %{size_upload}",
                    "-o", "/dev/null",
                    "https://speed.cloudflare.com/__up",
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                out, _ = await asyncio.wait_for(p.communicate(), timeout=35)
                if p.returncode == 0 and out:
                    parts = out.decode().strip().split()
                    if len(parts) >= 3:
                        elapsed = float(parts[1])
                        size = int(float(parts[2]))
                        if size > 0 and elapsed > 0:
                            results.append(("Cloudflare", size / elapsed, elapsed, size))
            except Exception:
                pass

            if not results:
                try:
                    start = time.time()
                    p = await asyncio.create_subprocess_exec(
                        "curl", "-sL", "--max-time", "30",
                        "-T", upload_file, "-o", "/dev/null",
                        "https://speed.cloudflare.com/__up",
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE,
                    )
                    await asyncio.wait_for(p.communicate(), timeout=35)
                    elapsed = time.time() - start
                    if elapsed > 0:
                        results.append(("Cloudflare", upload_size / elapsed, elapsed, upload_size))
                except Exception:
                    pass

        except Exception:
            pass
        finally:
            try:
                os.remove(upload_file)
            except Exception:
                pass

        return results

    async def _ping_host(self, host, count=4):
        try:
            p = await asyncio.create_subprocess_exec(
                "ping", "-c", str(count), "-W", "3", host,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            out, _ = await asyncio.wait_for(p.communicate(), timeout=20)

            if p.returncode == 0 and out:
                text = out.decode()
                rtt = re.search(
                    r"min/avg/max.*?=\s*([\d.]+)/([\d.]+)/([\d.]+)", text
                )
                loss = re.search(r"(\d+)% packet loss", text)
                loss_val = int(loss.group(1)) if loss else 0

                if rtt:
                    return {
                        "min": float(rtt.group(1)),
                        "avg": float(rtt.group(2)),
                        "max": float(rtt.group(3)),
                        "loss": loss_val,
                    }
                return {"min": -1, "avg": -1, "max": -1, "loss": loss_val}

            return {"min": -1, "avg": -1, "max": -1, "loss": 100}

        except FileNotFoundError:
            return {"min": -1, "avg": -1, "max": -1, "loss": -1, "error": "ping not found"}
        except asyncio.TimeoutError:
            return {"min": -1, "avg": -1, "max": -1, "loss": 100, "error": "timeout"}
        except Exception as e:
            return {"min": -1, "avg": -1, "max": -1, "loss": -1, "error": str(e)}

    def _format_ping_line(self, name, host, data):
        if data.get("error"):
            return (
                f"[FAIL] <b>{name}</b> ({host}): "
                f"<code>{_escape(data['error'])}</code>"
            )
        if data["avg"] < 0:
            return (
                f"[FAIL] <b>{name}</b> ({host}): "
                f"<code>{data['loss']}% loss</code>"
            )

        avg = data["avg"]
        if avg < 50:
            tag = "[OK]"
        elif avg < 150:
            tag = "[SLOW]"
        else:
            tag = "[BAD]"

        loss_str = ""
        if data["loss"] > 0:
            loss_str = f" | {data['loss']}% loss"

        return (
            f"{tag} <b>{name}</b> ({host})\n"
            f"   avg: <code>{avg:.1f}ms</code>"
            f" (min {data['min']:.1f} / max {data['max']:.1f})"
            f"{loss_str}"
        )

    async def _run_quick_latency(self):
        targets = [
            ("Cloudflare", "1.1.1.1"),
            ("Google", "8.8.8.8"),
            ("Telegram DC2", "149.154.167.51"),
        ]
        results = []
        for name, host in targets:
            data = await self._ping_host(host, count=3)
            data["name"] = name
            data["host"] = host
            results.append(data)
        return results

    async def _run_dns_test(self):
        dns_servers = [
            ("Cloudflare", "1.1.1.1"),
            ("Google", "8.8.8.8"),
            ("Quad9", "9.9.9.9"),
            ("OpenDNS", "208.67.222.222"),
            ("Yandex", "77.88.8.8"),
            ("AdGuard", "94.140.14.14"),
        ]
        domains = [
            "google.com",
            "telegram.org",
            "github.com",
            "cloudflare.com",
            "youtube.com",
        ]
        results = []

        for dns_name, dns_ip in dns_servers:
            times = []
            failures = 0

            for domain in domains:
                try:
                    p = await asyncio.create_subprocess_exec(
                        "dig", f"@{dns_ip}", domain, "+time=3", "+tries=1", "+stats",
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE,
                    )
                    out, _ = await asyncio.wait_for(p.communicate(), timeout=5)

                    if p.returncode == 0 and out:
                        text = out.decode()
                        qt = re.search(r"Query time:\s*(\d+)\s*msec", text)
                        if qt:
                            times.append(int(qt.group(1)))
                        else:
                            failures += 1
                    else:
                        failures += 1

                except FileNotFoundError:
                    try:
                        start = time.time()
                        p = await asyncio.create_subprocess_exec(
                            "nslookup", domain, dns_ip,
                            stdout=asyncio.subprocess.PIPE,
                            stderr=asyncio.subprocess.PIPE,
                        )
                        await asyncio.wait_for(p.communicate(), timeout=5)
                        elapsed_ms = (time.time() - start) * 1000

                        if p.returncode == 0:
                            times.append(int(elapsed_ms))
                        else:
                            failures += 1
                    except FileNotFoundError:
                        try:
                            start = time.time()
                            loop = asyncio.get_running_loop()
                            await asyncio.wait_for(
                                loop.getaddrinfo(domain, 80),
                                timeout=5,
                            )
                            elapsed_ms = (time.time() - start) * 1000
                            times.append(int(elapsed_ms))
                        except Exception:
                            failures += 1
                    except Exception:
                        failures += 1
                except asyncio.TimeoutError:
                    failures += 1
                except Exception:
                    failures += 1

            if times:
                avg = sum(times) / len(times)
                min_t = min(times)
                max_t = max(times)
            else:
                avg = -1
                min_t = -1
                max_t = -1

            results.append({
                "name": dns_name,
                "ip": dns_ip,
                "avg": avg,
                "min": min_t,
                "max": max_t,
                "ok": len(times),
                "fail": failures,
                "total": len(domains),
            })

        return results

    async def _get_external_ip(self):
        for svc in [
            "https://api.ipify.org",
            "https://ifconfig.me/ip",
            "https://icanhazip.com",
            "https://ident.me",
        ]:
            for cmd in [
                ["curl", "-4", "-s", "--max-time", "5", svc],
                ["wget", "-qO-", "--timeout=5", svc],
            ]:
                try:
                    p = await asyncio.create_subprocess_exec(
                        *cmd,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE,
                    )
                    out, _ = await asyncio.wait_for(p.communicate(), timeout=8)
                    if p.returncode == 0 and out:
                        ip = out.decode().strip()
                        if re.match(r"^\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}$", ip):
                            return ip
                except FileNotFoundError:
                    continue
                except Exception:
                    continue
        return None

    async def _get_ip_info(self, ip):
        url = (
            f"http://ip-api.com/json/{ip}"
            f"?fields=status,message,country,regionName,city,isp,as,org,timezone,query"
        )
        for cmd in [
            ["curl", "-s", "--max-time", "5", url],
            ["wget", "-qO-", "--timeout=5", url],
        ]:
            try:
                p = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                out, _ = await asyncio.wait_for(p.communicate(), timeout=8)
                if p.returncode == 0 and out:
                    import json
                    data = json.loads(out.decode().strip())
                    if data.get("status") == "success":
                        return data
            except FileNotFoundError:
                continue
            except Exception:
                continue
        return None

    def _ookla_servers_sync(self):
        self._ookla_ready()
        st = speedtest.Speedtest(secure=True, timeout=15)
        st.get_servers()
        servers = []
        for d in sorted(st.servers.keys()):
            servers.extend(st.servers[d])
        return servers[:OOKLA_MAX_SERVERS]

    def _ookla_pick_sync(self, server_id):
        self._ookla_ready()
        st = speedtest.Speedtest(secure=True, timeout=15)
        if server_id:
            groups = st.get_servers([server_id])
            servers = [s for g in groups.values() for s in g]
            if not servers:
                raise RuntimeError("server not found")
            best = st.get_best_server(servers)
        else:
            st.get_servers()
            best = st.get_best_server()
        self._ookla_st = st
        return best

    def _ookla_download_sync(self):
        return self._ookla_st.download()

    def _ookla_upload_sync(self):
        return self._ookla_st.upload()

    def _ookla_share_sync(self):
        try:
            return self._ookla_st.results.share()
        except Exception:
            return None

    def _ookla_servers_markup(self, page):
        servers = self._ookla_servers
        total = len(servers)
        total_pages = max(1, (total + SERVERS_PER_PAGE - 1) // SERVERS_PER_PAGE)
        page = max(0, min(page, total_pages - 1))
        markup = [[
            {"text": self.strings["btn_auto"], "callback": self._cb_ookla_run, "args": ("auto", 0), "style": "primary"},
            {"text": self.strings["btn_test_all"], "callback": self._cb_ookla_all, "style": "primary"}
        ]]
        start = page * SERVERS_PER_PAGE
        buttons = []
        for i, srv in enumerate(servers[start:start + SERVERS_PER_PAGE]):
            name = (srv.get("sponsor") or srv.get("name") or str(srv.get("id") or "?"))[:20]
            d = srv.get("d")
            dist = f" {d:.0f} km" if isinstance(d, (int, float)) else ""
            label = f"{start + i + 1}. {name}{dist}"[:36]
            buttons.append(
                {"text": label, "callback": self._cb_ookla_run, "args": (str(srv.get("id")), page), "style": "primary"}
            )
        offset = 0
        while offset < len(buttons):
            remaining = len(buttons) - offset
            width = 2 if remaining == 4 else min(3, remaining)
            markup.append(buttons[offset:offset + width])
            offset += width
        nav = []
        if page > 0:
            nav.append({"text": self.strings["btn_left"], "callback": self._cb_ookla_list, "args": (page - 1,)})
        if page < total_pages - 1:
            nav.append({"text": self.strings["btn_right"], "callback": self._cb_ookla_list, "args": (page + 1,)})
        if nav:
            markup.append(nav)
        markup.append([
            {"text": self.strings["btn_change_provider"], "callback": self._cb_speed_menu, "style": "danger"}
        ])
        return markup, page, total_pages

    def _get_main_markup(self):
        return [
            [
                {"text": self.strings["btn_speed"], "callback": self._cb_speed_menu, "style": "primary"},
                {"text": self.strings["btn_net"], "callback": self._cb_net, "style": "primary"},
            ],
            [
                {"text": self.strings["btn_ping"], "callback": self._cb_ping, "style": "primary"},
                {"text": self.strings["btn_dns"], "callback": self._cb_dns, "style": "primary"},
            ],
            [
                {"text": self.strings["btn_ip"], "callback": self._cb_ip, "style": "primary"},
                {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
            ],
        ]

    @staticmethod
    def _rich_message(text):
        return InputRichMessageHTML(_rich_html(text), noautolink=True)

    async def _cb_main_menu(self, call: InlineCall):
        await self._edit_rich(
            call,
            self.strings["main_menu"],
            reply_markup=self._get_main_markup()
        )

    def _ookla_measure_sync(self, server_id):
        self._ookla_ready()
        st = speedtest.Speedtest(secure=True, timeout=15)
        groups = st.get_servers([server_id])
        servers = [s for g in groups.values() for s in g]
        if not servers:
            raise RuntimeError("server not found")
        best = st.get_best_server(servers)
        dl = st.download()
        ul = st.upload()
        return {
            "name": best.get("name") or best.get("sponsor") or str(server_id),
            "sponsor": best.get("sponsor") or "",
            "country": best.get("country") or "",
            "ping": float(best.get("latency") or 0),
            "dl": float(dl),
            "ul": float(ul),
        }

    async def _cb_ookla_all(self, call: InlineCall):
        loop = asyncio.get_running_loop()
        servers = list(self._ookla_servers or [])
        if not servers:
            await self._cb_ookla_entry(call)
            return
        total = len(servers)
        results = []
        state = {"failed": 0, "running": ""}
        semaphore = asyncio.Semaphore(OOKLA_ALL_PARALLEL)
        deadline = loop.time() + OOKLA_ALL_BUDGET

        async def measure(srv):
            label = (srv.get("sponsor") or srv.get("name") or str(srv.get("id") or "?"))[:30]
            async with semaphore:
                state["running"] = label
                try:
                    res = await asyncio.wait_for(
                        loop.run_in_executor(None, self._ookla_measure_sync, srv.get("id")), 300
                    )
                    results.append(res)
                except Exception:
                    state["failed"] += 1

        tasks = [asyncio.ensure_future(measure(srv)) for srv in servers]
        pending = set(tasks)
        while pending:
            done, pending = await asyncio.wait(pending, timeout=5, return_when=asyncio.FIRST_COMPLETED)
            remaining = deadline - loop.time()
            if remaining <= 0:
                for t in pending:
                    t.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                state["failed"] += len(pending)
                pending = set()
                break
            try:
                await self._edit_rich(
                    call,
                    self.strings["ookla_all_stage"].format(
                        i=total - len(pending),
                        n=total,
                        server=_escape(state["running"] or "-"),
                        done=len(results),
                        failed=state["failed"],
                    ),
                    reply_markup=[],
                )
            except Exception:
                pass

        def _avg(vals):
            vals = list(vals)
            return sum(vals) / len(vals) if vals else 0.0

        results.sort(key=lambda r: r["dl"], reverse=True)
        rows = []
        for pos, r in enumerate(results, 1):
            rows.append(
                f"{pos}. <b>{_escape(r['name'])}</b>"
                + (f" ({_escape(r['country'])})" if r["country"] else "")
                + f"\n↓ <code>{self._format_mbps(r['dl'])}</code>"
                + f" · ↑ <code>{self._format_mbps(r['ul'])}</code>"
                + f" · <code>{r['ping']:.0f} ms</code>"
            )
        best = results[0] if results else None
        best_txt = (
            f"{_escape(best['name'])} - ↓ <code>{self._format_mbps(best['dl'])}</code>"
            if best else "n/a"
        )
        await self._edit_rich(
            call,
            self.strings["ookla_all_result"].format(
                done=len(results),
                n=total,
                failed=state["failed"],
                best=best_txt,
                avg_dl=self._format_mbps(_avg(r["dl"] for r in results)),
                avg_ul=self._format_mbps(_avg(r["ul"] for r in results)),
                avg_ping=f"{_avg(r['ping'] for r in results):.0f}",
                rows="\n".join(rows) if rows else "n/a",
            ),
            reply_markup=[
                [
                    {"text": self.strings["btn_servers"], "callback": self._cb_ookla_list, "args": (0,), "style": "primary"},
                    {"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"},
                ],
            ],
        )

    async def _cb_speed_menu(self, call: InlineCall):
        await self._edit_rich(
            call,
            self.strings["speed_menu"],
            reply_markup=[
                [
                    {"text": self.strings["btn_ookla"], "callback": self._cb_ookla_entry, "style": "primary"},
                    {"text": self.strings["btn_cloudflare"], "callback": self._cb_speed_cf, "style": "primary"},
                ],
                [{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}],
            ],
        )

    async def _cb_speed_cf(self, call: InlineCall):
        await self._edit_rich(call, self.strings["speed_progress"], reply_markup=[])
        
        try:
            dl_results = await self._run_download_test()
            ul_results = await self._run_upload_test()
            quick_targets = await self._run_quick_latency()

            if dl_results:
                dl_lines = []
                for name, speed, elapsed, size in dl_results:
                    dl_lines.append(
                        f"{name}: <code>{self._format_speed(speed)}</code>"
                        f" ({self._format_bytes(size)} in {elapsed:.1f}s)"
                    )
                dl_text = "\n".join(dl_lines)
            else:
                dl_text = "n/a"

            if ul_results:
                ul_lines = []
                for name, speed, elapsed, size in ul_results:
                    ul_lines.append(
                        f"{name}: <code>{self._format_speed(speed)}</code>"
                        f" ({self._format_bytes(size)} in {elapsed:.1f}s)"
                    )
                ul_text = "\n".join(ul_lines)
            else:
                ul_text = "n/a"

            if quick_targets:
                lat_lines = []
                for r in quick_targets:
                    lat_lines.append(
                        self._format_ping_line(r["name"], r["host"], r)
                    )
                lat_text = "\n".join(lat_lines)
            else:
                lat_text = "n/a"

            await self._edit_rich(
                call,
                self.strings["speed_result"].format(
                    download=dl_text,
                    upload=ul_text,
                    latency=lat_text,
                ),
                reply_markup=[
                    [
                        {"text": self.strings["btn_change_provider"], "callback": self._cb_speed_menu, "style": "primary"},
                        {"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"},
                    ]
                ]
            )
        except Exception as e:
            await self._edit_rich(
                call,
                self.strings["speed_fail"].format(error=_escape(str(e)[:300])),
                reply_markup=[
                    [{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]
                ]
            )

    async def _cb_ookla_entry(self, call: InlineCall):
        await self._edit_rich(call, self.strings["ookla_loading"], reply_markup=[])
        try:
            servers = await asyncio.wait_for(
                asyncio.get_running_loop().run_in_executor(None, self._ookla_servers_sync), 60
            )
            if not servers:
                raise RuntimeError("empty server list")
            self._ookla_servers = servers
        except Exception as e:
            await self._edit_rich(
                call,
                self.strings["ookla_servers_fail"].format(error=_escape(str(e)[:300])),
                reply_markup=[[
                    {"text": self.strings["btn_change_provider"], "callback": self._cb_speed_menu, "style": "danger"}
                ]],
            )
            return
        markup, page, total_pages = self._ookla_servers_markup(0)
        pager = ("\n" + self.strings["pager"].format(n=page + 1, m=total_pages)) if total_pages > 1 else ""
        await self._edit_rich(call, self.strings["ookla_servers"].format(pager=pager), reply_markup=markup)

    async def _cb_ookla_list(self, call: InlineCall, page=0):
        try:
            page = int(page)
        except (TypeError, ValueError):
            page = 0
        if not self._ookla_servers:
            await self._cb_ookla_entry(call)
            return
        markup, page, total_pages = self._ookla_servers_markup(page)
        pager = ("\n" + self.strings["pager"].format(n=page + 1, m=total_pages)) if total_pages > 1 else ""
        await self._edit_rich(call, self.strings["ookla_servers"].format(pager=pager), reply_markup=markup)

    async def _cb_ookla_run(self, call: InlineCall, server_id="auto", page=0):
        loop = asyncio.get_running_loop()
        sid = None if server_id in (None, "auto") else str(server_id)
        try:
            page = int(page)
        except (TypeError, ValueError):
            page = 0
        label = self.strings["btn_auto"] if sid is None else sid
        await self._edit_rich(
            call,
            self.strings["ookla_stage_ping"].format(server=_escape(label)),
            reply_markup=[],
        )
        try:
            best = await asyncio.wait_for(
                loop.run_in_executor(None, self._ookla_pick_sync, sid), 60
            )
            name = best.get("name") or best.get("sponsor") or label
            ping = float(best.get("latency") or 0)
            await self._edit_rich(
                call,
                self.strings["ookla_stage_dl"].format(server=_escape(name), ping=f"{ping:.0f}"),
                reply_markup=[],
            )
            dl = await asyncio.wait_for(loop.run_in_executor(None, self._ookla_download_sync), 180)
            dl_txt = self._format_mbps(dl)
            await self._edit_rich(
                call,
                self.strings["ookla_stage_ul"].format(server=_escape(name), ping=f"{ping:.0f}", dl=dl_txt),
                reply_markup=[],
            )
            ul = await asyncio.wait_for(loop.run_in_executor(None, self._ookla_upload_sync), 180)
            ul_txt = self._format_mbps(ul)
            await self._edit_rich(
                call,
                self.strings["ookla_stage_share"].format(server=_escape(name), dl=dl_txt, ul=ul_txt),
                reply_markup=[],
            )
            share = await asyncio.wait_for(loop.run_in_executor(None, self._ookla_share_sync), 30)
            res = self._ookla_st.results.dict()
            srv = res.get("server") or {}
            client = res.get("client") or {}
            d = srv.get("d")
            distance = f"{d:.1f} km" if isinstance(d, (int, float)) else "?"
            ts = (res.get("timestamp") or "").replace("T", " ").split(".")[0][:19] or "?"
            link_line = f'\nLink: <a href="{_escape(share)}">speedtest.net</a>' if share else ""
            rows = []
            if share:
                rows.append([{"text": self.strings["btn_result"], "url": share}])
            rows.append([
                {"text": self.strings["btn_again"], "callback": self._cb_ookla_run, "args": (sid or "auto", page)},
                {"text": self.strings["btn_servers"], "callback": self._cb_ookla_list, "args": (page,)},
            ])
            rows.append([
                {"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}
            ])
            res_ping = res.get("ping") or ping
            result_text = self.strings["ookla_result"].format(
                server=_escape(str(srv.get("name") or name)),
                sponsor=_escape(str(srv.get("sponsor") or "?")),
                location=_escape(str(srv.get("country") or "?")),
                distance=distance,
                ping=f"{float(res_ping):.0f}",
                download=self._format_mbps(res.get("download") or dl),
                upload=self._format_mbps(res.get("upload") or ul),
                isp=_escape(str(client.get("isp") or "?")),
                timestamp=_escape(ts),
                link_line=link_line,
            )
            await self._edit_rich(call, result_text, reply_markup=rows)
        except Exception as e:
            await self._edit_rich(
                call,
                self.strings["ookla_fail"].format(error=_escape(str(e)[:300])),
                reply_markup=[
                    [
                        {"text": self.strings["btn_servers"], "callback": self._cb_ookla_list, "args": (page,)},
                        {"text": self.strings["btn_change_provider"], "callback": self._cb_speed_menu, "style": "danger"},
                    ],
                ],
            )
        finally:
            self._ookla_st = None

    async def _cb_net(self, call: InlineCall):
        interfaces, total_rx, total_tx, error = self._get_net_interfaces()

        if error or interfaces is None:
            await self._edit_rich(
                call,
                self.strings["net_fail"].format(error=_escape(error or "Unknown")),
                reply_markup=[
                    [{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]
                ]
            )
            return

        iface_lines = []
        for iface in interfaces:
            name = iface["name"]
            rx = self._format_bytes(iface["rx_bytes"])
            tx = self._format_bytes(iface["tx_bytes"])
            rx_pkt = iface["rx_packets"]
            tx_pkt = iface["tx_packets"]

            if iface["rx_bytes"] == 0 and iface["tx_bytes"] == 0:
                continue

            tag = "[lo]" if name == "lo" else "[net]"
            iface_lines.append(
                f"{tag} <b>{_escape(name)}</b>\n"
                f"   RX: <code>{rx}</code> ({rx_pkt} pkts)\n"
                f"   TX: <code>{tx}</code> ({tx_pkt} pkts)"
            )

        if not iface_lines:
            iface_lines.append("No active interfaces")

        uptime = self._get_system_uptime()

        await self._edit_rich(
            call,
            self.strings["net_stats"].format(
                interfaces="\n".join(iface_lines),
                total_rx=self._format_bytes(total_rx),
                total_tx=self._format_bytes(total_tx),
                total=self._format_bytes(total_rx + total_tx),
                uptime=uptime,
            ),
            reply_markup=[
                [{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]
            ]
        )

    async def _cb_ping(self, call: InlineCall):
        await self._edit_rich(call, self.strings["ping_progress"])

        try:
            services = [
                ("Cloudflare", "1.1.1.1"),
                ("Google", "8.8.8.8"),
                ("Quad9", "9.9.9.9"),
                ("OpenDNS", "208.67.222.222"),
            ]

            telegram_dcs = [
                ("DC1", "149.154.175.53"),
                ("DC2", "149.154.167.51"),
                ("DC3", "149.154.175.100"),
                ("DC4", "149.154.167.91"),
                ("DC5", "91.108.56.130"),
            ]

            svc_lines = []
            for name, host in services:
                data = await self._ping_host(host)
                svc_lines.append(self._format_ping_line(name, host, data))

            tg_lines = []
            for name, host in telegram_dcs:
                data = await self._ping_host(host)
                tg_lines.append(self._format_ping_line(name, host, data))

            await self._edit_rich(
                call,
                self.strings["ping_result"].format(
                    services="\n".join(svc_lines),
                    telegram="\n".join(tg_lines),
                ),
                reply_markup=[
                    [{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]
                ]
            )

        except Exception as e:
            await self._edit_rich(
                call,
                self.strings["ping_fail"].format(error=_escape(str(e)[:300])),
                reply_markup=[
                    [{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]
                ]
            )

    async def _cb_dns(self, call: InlineCall):
        await self._edit_rich(call, self.strings["dns_progress"])

        try:
            results = await self._run_dns_test()

            if not results:
                await self._edit_rich(
                    call,
                    self.strings["dns_fail"].format(error="No results"),
                    reply_markup=[
                        [{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]
                    ]
                )
                return

            results.sort(key=lambda r: r["avg"] if r["avg"] >= 0 else 99999)

            lines = []
            for i, r in enumerate(results):
                rank = i + 1
                if r["avg"] >= 0:
                    if r["avg"] < 10:
                        tag = "[FAST]"
                    elif r["avg"] < 50:
                        tag = "[OK]"
                    elif r["avg"] < 100:
                        tag = "[SLOW]"
                    else:
                        tag = "[BAD]"

                    fail_str = ""
                    if r["fail"] > 0:
                        fail_str = f" | {r['fail']}/{r['total']} failed"

                    lines.append(
                        f"#{rank} {tag} <b>{r['name']}</b> ({r['ip']})\n"
                        f"   avg: <code>{r['avg']:.0f}ms</code>"
                        f" (min {r['min']}ms / max {r['max']}ms)"
                        f" | {r['ok']}/{r['total']} ok"
                        f"{fail_str}"
                    )
                else:
                    lines.append(
                        f"#{rank} [FAIL] <b>{r['name']}</b> ({r['ip']})\n"
                        f"   all {r['total']} queries failed"
                    )

            await self._edit_rich(
                call,
                self.strings["dns_result"].format(results="\n".join(lines)),
                reply_markup=[
                    [{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]
                ]
            )

        except Exception as e:
            await self._edit_rich(
                call,
                self.strings["dns_fail"].format(error=_escape(str(e)[:300])),
                reply_markup=[
                    [{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]
                ]
            )

    async def _cb_ip(self, call: InlineCall):
        await self._edit_rich(call, self.strings["ip_progress"])

        try:
            ip = await self._get_external_ip()
            if not ip:
                await self._edit_rich(
                    call,
                    self.strings["ip_fail"].format(error="Cannot detect external IP"),
                    reply_markup=[
                        [{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]
                    ]
                )
                return

            info = await self._get_ip_info(ip)
            if not info:
                await self._edit_rich(
                    call,
                    self.strings["ip_result"].format(
                        ip=ip,
                        country="n/a",
                        region="n/a",
                        city="n/a",
                        isp="n/a",
                        as_info="n/a",
                        org="n/a",
                        timezone="n/a",
                    ),
                    reply_markup=[
                        [{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]
                    ]
                )
                return

            await self._edit_rich(
                call,
                self.strings["ip_result"].format(
                    ip=_escape(info.get("query", ip)),
                    country=_escape(info.get("country", "n/a")),
                    region=_escape(info.get("regionName", "n/a")),
                    city=_escape(info.get("city", "n/a")),
                    isp=_escape(info.get("isp", "n/a")),
                    as_info=_escape(info.get("as", "n/a")),
                    org=_escape(info.get("org", "n/a")),
                    timezone=_escape(info.get("timezone", "n/a")),
                ),
                reply_markup=[
                    [{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]
                ]
            )

        except Exception as e:
            await self._edit_rich(
                call,
                self.strings["ip_fail"].format(error=_escape(str(e)[:300])),
                reply_markup=[
                    [{"text": self.strings["btn_back"], "callback": self._cb_main_menu, "style": "danger"}]
                ]
            )

    async def _cb_close(self, call: InlineCall):
        await call.delete()

    @loader.command(
        ru_doc="Мониторинг сети и проверка скорости",
        en_doc="Network monitoring and speed tests",
    )
    async def nt(self, message: Message):
        """Network monitoring and speed tests"""
        await self._form_rich(
            text=self.strings["main_menu"],
            message=message,
            reply_markup=self._get_main_markup(),
            silent=True,
        )

    async def on_unload(self):
        if getattr(self, "_tmp_uid", None):
            await asyncio.to_thread(_reset_tmp, self._tmp_uid)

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
