# CopyLeft 2026 github.com/i-execute
# Author: I_execute.t.me
# Licensed under AGPLv3.

__version__ = (7, 4, 4)
# meta developer: https://t.me/ExecuteForge
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/XRay/MetaBanner.jpeg
# pallet = #32427a

import asyncio
import hashlib
import ipaddress
import json
import logging
import os
import platform
import random
import re
import secrets
import shutil
import string
import subprocess
import sys
import tempfile
import time
import urllib.parse
import uuid
import zipfile
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

from telethon.tl.functions.messages import EditForumTopicRequest

from telethon.tl.types import InputRichMessageHTML
from telethon.tl import types as _topic_types, functions as _topic_functions
from html import escape as escape_attribute
from telethon import utils as telethon_utils
from telethon.tl import types as rich_types
from telethon.tl.functions.messages import EditInlineBotMessageRequest
from .. import loader, utils
from ..inline.types import InlineCall

ASSET_BASE = os.environ.get("XRAY_ASSET_BASE", "https://raw.githubusercontent.com/i-execute/Modules/main/Storage/XRay")
logger = logging.getLogger(__name__)

async def _retry_topic_send(send, refresh):
    try:
        return await send()
    except Exception:
        await refresh()
        return await send()

LOG_TRIM_SIZE = 10 * 1024 * 1024
BASE_PORT = 8443
AUTOSTART_INTERVAL = 10
UNLOAD_WAIT = 5.0
SOCKS_EVENT_GAP = 300.0

GATE_TEMPLATE = r"""import asyncio
import ipaddress

ALLOWED = __ALLOWED__
BACKEND_PORT = __BACKEND_PORT__
LISTEN_PORT = __LISTEN_PORT__
BUFFER = 65536

nets = [ipaddress.ip_network(a, strict=False) for a in ALLOWED]

def allowed(peer):
    try:
        addr = ipaddress.ip_address(peer)
    except ValueError:
        return False
    for peer_net in nets:
        if peer_net.version != addr.version:
            continue
        if addr in peer_net:
            return True
    return False

async def pump(reader, writer):
    try:
        while True:
            chunk = await reader.read(BUFFER)
            if not chunk:
                break
            writer.write(chunk)
            await writer.drain()
    except Exception:
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass

async def handle(reader, writer):
    peer = writer.get_extra_info("peername")
    ip = peer[0] if peer else ""
    if not ip or not allowed(ip):
        print("gate block " + (ip or "?"), flush=True)
        try:
            writer.close()
        except Exception:
            pass
        return
    print("gate allow " + ip, flush=True)
    try:
        back_reader, back_writer = await asyncio.open_connection("127.0.0.1", BACKEND_PORT)
    except Exception:
        writer.close()
        return
    await asyncio.gather(pump(reader, back_writer), pump(back_reader, writer))

async def main():
    server = await asyncio.start_server(handle, "0.0.0.0", LISTEN_PORT)
    async with server:
        await server.serve_forever()

asyncio.run(main())
"""
GUARD_ROOT = "root"
GUARD_DOCKER = "docker"
XRAY_CORE_SHA256 = {
    "64": "e4bd9119f50ae7c41658b1abd0679ae06f98bd864a2907ff33f2f2cf7081b214",
    "arm64-v8a": "1811c8f1da0c3b6dc707ebaf1c8390e987ba39859a8f0a7aadd8526157f2ec8d",
}
XRAY_MIN_VERSION = (26, 10, 31)
XRAY_MIN_TAG = "v26.10.31"
XRAY_MIN_ADVISORY = "CVE-2026-98432"

PERF_DEFAULTS = {
    "handshake": 4,
    "conn_idle": 300,
    "uplink_only": 2,
    "downlink_only": 5,
    "buffer_size": 512,
    "tcp_fastopen": False,
    "tcp_keepalive_interval": 0,
    "tcp_congestion": "",
    "domain_strategy": "AsIs",
    "xhttp_mode": "auto",
    "threads": 0,
    "sc_max_buffered_posts": 30,
    "sc_stream_up_server_secs": "20-80",
    "sc_max_each_post_bytes": "1000000",
}

PERF_INT_LIMITS = {
    "handshake": (1, 60),
    "conn_idle": (30, 7200),
    "uplink_only": (0, 600),
    "downlink_only": (0, 600),
    "buffer_size": (0, 8192),
    "tcp_keepalive_interval": (0, 7200),
    "threads": (0, 64),
    "sc_max_buffered_posts": (1, 512),
}

PERF_RANGE_KEYS = ("sc_stream_up_server_secs", "sc_max_each_post_bytes")
PERF_THREADS_PRESETS = (0, 2, 4, 8, 16, 32, 64)

PERF_BOOL_KEYS = ("tcp_fastopen",)
PERF_CONGESTION_CHOICES = ("", "bbr")
PERF_DS_CHOICES = ("AsIs", "UseIP", "UseIPv4", "UseIPv6")
PERF_XHTTP_MODES = ("auto", "packet-up", "stream-up", "stream-one")
PERF_CHOICES = {
    "tcp_congestion": PERF_CONGESTION_CHOICES,
    "domain_strategy": PERF_DS_CHOICES,
    "xhttp_mode": PERF_XHTTP_MODES,
}
POLICY_FIELDS = {
    "handshake": "handshake",
    "conn_idle": "connIdle",
    "uplink_only": "uplinkOnly",
    "downlink_only": "downlinkOnly",
    "buffer_size": "bufferSize",
}
XHTTP_FIELDS = {
    "sc_max_buffered_posts": "scMaxBufferedPosts",
    "sc_stream_up_server_secs": "scStreamUpServerSecs",
    "sc_max_each_post_bytes": "scMaxEachPostBytes",
}


def _escape(text):
    if not text:
        return ""
    return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

def _strip_md(text: str) -> str:
    return re.sub(r'\[([^\]]+)\]\([^\)]+\)', r'', text).strip()

def _gen_secret(length: int) -> str:
    alphabet = string.ascii_letters + string.digits
    return "".join(secrets.choice(alphabet) for _ in range(length))

def _guard_reason() -> str:
    if os.name == "posix" and os.geteuid() == 0:
        return GUARD_ROOT
    if _in_docker():
        return GUARD_DOCKER
    return ""

def _version_tuple(text) -> tuple:
    for token in re.split(r"[^0-9A-Za-z.]+", str(text or "")):
        parts = token.lstrip("vV").split(".")
        if len(parts) < 2 or not parts[0].isdigit():
            continue
        try:
            numbers = [int(part) for part in parts[:3]]
        except ValueError:
            continue
        return tuple(numbers + [0] * (3 - len(numbers)))
    return ()

def _core_too_old(tag) -> bool:
    version = _version_tuple(tag)
    if not version:
        return False
    return version < XRAY_MIN_VERSION

def _sha256_file(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()

def _curl_header_config(token: str, folder: str) -> Tuple[List[str], str]:
    clean = str(token or "").strip()
    if not re.fullmatch(r"[A-Za-z0-9_.+=/-]{8,2048}", clean):
        return [], ""
    path = _tmp_file(folder, "curl.cfg")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    os.fchmod(fd, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        handle.write(f'header = "Authorization: Bearer {clean}"\n')
    return ["-K", path], path

def _drop_curl_config(path: str) -> None:
    if not path:
        return
    try:
        os.unlink(path)
    except OSError:
        pass

def _write_private(path: str, data: str) -> None:
    handle = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        os.fchmod(handle, 0o600)
        with os.fdopen(handle, "w", encoding="utf-8") as stream:
            stream.write(data)
    except Exception:
        try:
            os.close(handle)
        except OSError:
            pass
        raise

def _in_docker():
    if os.path.isfile("/.dockerenv"):
        return True
    try:
        with open("/proc/1/cgroup", "rt") as f:
            data = f.read()
        docker_markers = ("docker", "kubepods", "containerd", "podman", "lxc")
        if any(marker in data for marker in docker_markers):
            return True
    except Exception:
        pass
    try:
        with open("/proc/1/environ", "rb") as f:
            env = f.read()
        if b"container=" in env:
            return True
    except Exception:
        pass
    return False


def _reset_tmp(uid):
    if type(uid) is not int or uid <= 0:
        raise ValueError("Invalid Telegram owner ID")
    path = f"/tmp/XRay-{uid}"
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

async def _answer_ui(message, text):
    markup = _rich_html(text)
    if "<" not in markup:
        markup = f"<b>{markup}</b>"
    if getattr(message, "inline_manager", None) is not None:
        return await message.edit(rich_html=markup)
    return await utils.answer(message, text, rich_message=markup)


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
class XRay(loader.Module):
    """Multi-user VPN: VLESS+Reality (XHTTP/TCP(RAW)+Vision, post-quantum encryption) and SOCKS5 with an IP-whitelist firewall"""

    strings = {
        "name": "XRay",
        "guard_title": "<b>XRay is disabled on this server</b>",
        "guard_root": "The userbot is running as root (uid 0). XRay refuses to start in this mode.",
        "guard_docker": "The userbot is running inside a container (Docker, Podman, LXC or Kubernetes). XRay refuses to start in this mode.",
        "guard_why": "Why: this module starts long living daemons and holds VPN keys. Under root a single bug is a full server takeover, and inside a container the listeners escape the isolation the container promises. A userbot is not a system service.",
        "guard_how": "What to do: run the userbot as a regular user with a working <code>systemctl --user</code> session, the module creates only user units. Keep root off limits and do not run it in Docker.",
        "reloaded": "<blockquote><b>XRay reloaded</b></blockquote>\n<blockquote>Version: <b>{version}</b>\nUsers: <b>{users}</b>\nLog file limit: <b>{log_size} MB</b>\nEverything works</blockquote>",
        "greeting": "<blockquote><b>XRay is ready</b></blockquote>\n<blockquote>Version: <b>{version}</b>\nConfigured users: <b>{users}</b>\nLog file limit: <b>{log_size} MB</b>\nUse <code>{prefix}xray</code> to manage the service.\nEverything works</blockquote>",

        "main_menu": (
            "<b>XRay Multi-User VPN</b>\n"
            "<blockquote>Total users: {total}\n"
            "Active: {active}\n"
            "XRay version: {version}\n"
            "</blockquote>"
        ),

        "setup_menu": (
            "<b>Setup & Installation</b>\n"
            "<blockquote>"
            "XRay Core: {xray_status}\n"
            "GitHub API: {gh_status}"
            "</blockquote>"
        ),

        "xray_install_menu": (
            "<b>XRay Core Installation</b>\n"
            "<blockquote>"
            "Current: {current}\n"
            "Select version to install:"
            "</blockquote>"
        ),

        "xray_installing": (
            "<b>Installing XRay</b>\n"
            "<blockquote>Version: {version}\nPlease wait...</blockquote>"
        ),

        "loading": "<b>Loading...</b>",
        "fetching": "<b>Fetching data…</b>",
        "applying": "<b>Applying settings…</b>",
        "restarting": "<b>Restarting Xray…</b>",
        "generating": "<b>Generating keys…</b>",
        "rolled_back": "<b>Could not apply settings.</b> The previous configuration is running.",
        "apply_error": "<b>Could not apply settings.</b> Check the service and its logs.",
        "key_error": "<b>Key generation failed.</b> Check the installed Xray version.",
        "busy": "An operation is already in progress",
        "automatic": "Automatic",
        "inherited": "Inherit",
        "invalid_entry": "Enter a valid value",

        "collecting_versions": "<b>Collecting versions...</b>",

        "user_item": "{status} {name} ({port})",

        "users_menu": (
            "<b>Users Management</b>\n"
            "<blockquote>Total: {total}\nActive: {active}</blockquote>"
        ),

        "user_menu": (
            "<b>User: {name}</b>\n"
            "<blockquote>"
            "Status: {status}\n"
            "Transport: {transport}\n"
            "Port: {port}\n"
            "Autostart: {autostart}\n"
            "Device limit: {limit}\n"
            "Active devices: {active}\n"
            "Uptime: {uptime}"
            "</blockquote>"
        ),

        "user_settings": (
            "<b>Settings: {name}</b>\n"
            "<blockquote>"
            "Transport: {transport}\n"
            "{rows}"
            "Encryption: {encryption}\n"
            "Restart: {restart}\n"
            "Device limit: {limit}"
            "</blockquote>"
        ),
        "settings_row_sni": "SNI: {value}",
        "settings_row_dest": "Dest: {value}",
        "settings_row_path": "Path: {value}",
        "settings_row_padding": "Padding: {value}",
        "settings_row_fp": "Fingerprint: {value}",

        "add_user_name": (
            "<b>Add New User</b>\n"
            "<blockquote>Enter username (alphanumeric, no spaces):</blockquote>"
        ),

        "add_user_transport": (
            "<b>Add User: {name}</b>\n"
            "<blockquote>Select transport type:</blockquote>"
        ),

        "add_user_limit": (
            "<b>Add User: {name}</b>\n"
            "<blockquote>Enter device limit (0 = unlimited):</blockquote>"
        ),

        "user_created": (
            "<b>User Created</b>\n"
            "<blockquote>"
            "Name: {name}\n"
            "Port: {port}\n"
            "Transport: {transport}\n"
            "Limit: {limit}"
            "</blockquote>"
        ),

        "user_deleted": (
            "<b>User Deleted</b>\n"
            "<blockquote>{name} removed</blockquote>"
        ),

        "user_started": "<b>Started</b>",
        "user_stopped": "<b>Stoped</b>",

        "link_sent": (
            "<b>VLESS Link: {name}</b>\n"
            "<blockquote>"
            "Clients:\n"
            "iOS/Android: Happ, v2RayTun"
            "</blockquote>"
        ),
        "socks5_sent": (
            "<b>SOCKS5: {name}</b>\n"
            "<blockquote>"
            "Host: {ip}\n"
            "Port: {port}\n"
            "Login: {user}\n"
            "Password: {pass}\n"
            "URL: <code>socks5://{user}:{pass}@{ip}:{port}</code>"
            "</blockquote>"
        ),

        "padding_menu": (
            "<b>Padding Bytes: {name}</b>\n"
            "<blockquote>"
            "Current: {min}-{max}\n"
            "Set minimum and maximum values"
            "</blockquote>"
        ),

        "sni_set": (
            "<b>SNI Updated</b>\n"
            "<blockquote>{sni}</blockquote>"
        ),

        "dest_set": (
            "<b>Dest Updated</b>\n"
            "<blockquote>{dest}</blockquote>"
        ),

        "path_set": (
            "<b>Path Updated</b>\n"
            "<blockquote>{path}</blockquote>"
        ),

        "fp_set": (
            "<b>Fingerprint Updated</b>\n"
            "<blockquote>{fp}</blockquote>"
        ),

        "limit_set": (
            "<b>Device Limit Updated</b>\n"
            "<blockquote>{limit}</blockquote>"
        ),

        "btn_setup": "Setup",
        "btn_users": "Users",
        "btn_add_user": "Add User",
        "btn_back": "Back",
        "btn_custom_value": "Custom value",
        "btn_close": "Close",
        "btn_start": "Start",
        "btn_stop": "Stop",
        "btn_restart": "Restart",
        "btn_get_link": "Get Link",
        "btn_firewall": "Firewall",
        "fw_menu": "<b>Firewall: {name}</b>\n<blockquote>Whitelist mode: <b>{state}</b>\nWhen it is on, the proxy works without a password and only the addresses below can connect. Everyone else is dropped.\n{ips}</blockquote>",
        "fw_state_on": "on",
        "fw_state_off": "off",
        "fw_empty_hint": "the list is empty, nobody passes",
        "btn_fw_toggle_on": "Whitelist: ON",
        "btn_fw_toggle_off": "Whitelist: OFF",
        "btn_fw_add": "Add addresses",
        "btn_fw_del": "Remove",
        "input_fw_add": "IPv4/IPv6 or CIDR",
        "fw_bad_ip": "Bad address: {value}",
        "log_socks_conn": "<b>SOCKS5 connection</b>\n<blockquote>User: <code>{name}</code>\nClient: <code>{ip}</code>\nTarget: <code>{target}</code></blockquote>",
        "log_socks_gate": "<b>SOCKS5 firewall</b>\n<blockquote>User: <code>{name}</code>\nClient: <code>{ip}</code>\nVerdict: {action}</blockquote>",
        "log_socks_allowed": "<b>allowed</b>",
        "log_socks_blocked": "<b>blocked</b>",
        "socks5_sent_fw": "<b>SOCKS5: {name}</b>\n<blockquote>Host: {ip}\nPort: {port}\nLogin: none needed\nURL: <code>socks5://{ip}:{port}</code>\nWhitelist: {ips}</blockquote>",
        "btn_settings": "Settings",
        "btn_perf": "Performance",
        "perf_menu": (
            "<b>Performance: {name}</b>\n"
            "<blockquote>"
            "Handshake timeout: <code>{handshake}s</code>\n"
            "Idle connection timeout: <code>{conn_idle}s</code>\n"
            "Uplink only: <code>{uplink_only}s</code>\n"
            "Downlink only: <code>{downlink_only}s</code>\n"
            "Buffer size: <code>{buffer_size}</code>\n"
            "TCP FastOpen: <b>{tcp_fastopen}</b>\n"
            "KeepAlive interval: <code>{tcp_keepalive_interval}s</code>\n"
            "TCP congestion: <code>{tcp_congestion}</code>\n"
            "Domain strategy: <code>{domain_strategy}</code>\n"
            "XHTTP mode: <code>{xhttp_mode}</code>\n"
            "Core threads (GOMAXPROCS): <code>{threads}</code>"
            "</blockquote>\n"
            "<blockquote>Changes restart the active process automatically. Offline profiles use the new settings on next start.</blockquote>"
        ),
        "perf_input": (
            "<b>Performance: {name}</b>\n"
            "<blockquote>Send new value for <code>{field}</code> (integer, {min}..{max}):</blockquote>"
        ),
        "perf_invalid": "Invalid value: integer in {min}..{max} required",
        "missing_user": "User not found",
        "perf_invalid_range": "Invalid value: number or range like 20-80 required",
        "perf_input_range": (
            "<b>Performance: {name}</b>\n"
            "<blockquote>Send new value for <code>{field}</code> (number or range, e.g. 20-80):</blockquote>"
        ),
        "perf_saved": "Performance settings saved",
        "perf_reset": "Performance reset to core defaults",
        "btn_perf_reset": "Reset",
        "threads_menu": (
            "<b>Performance: {name}</b>\n"
            "<blockquote>Core threads (GOMAXPROCS) for this user's xray process: <code>{threads}</code>.\n"
            "0 inherits the global setting or Go defaults. This limits parallel Go execution. Active processes restart automatically.</blockquote>"
        ),
        "threads_saved": "Core threads set to {value}",
        "perf_name_handshake": "Handshake timeout",
        "perf_name_conn_idle": "Idle connection timeout",
        "perf_name_uplink_only": "Uplink only",
        "perf_name_downlink_only": "Downlink only",
        "perf_name_buffer_size": "Buffer size",
        "perf_name_tcp_keepalive_interval": "KeepAlive interval",
        "perf_name_sc_max_buffered_posts": "Max buffered posts",
        "perf_name_sc_stream_up_server_secs": "Stream-up server secs",
        "perf_name_sc_max_each_post_bytes": "Max bytes per post",
        "perf_btn_handshake": "Handshake",
        "perf_btn_conn_idle": "Idle timeout",
        "perf_btn_uplink_only": "Uplink only",
        "perf_btn_downlink_only": "Downlink only",
        "perf_btn_buffer_size": "Buffer",
        "perf_btn_tcp_keepalive_interval": "KeepAlive",
        "perf_btn_tcp_fastopen": "TCP FastOpen",
        "perf_btn_threads": "Threads",
        "perf_btn_sc_max_buffered_posts": "Post buffer",
        "perf_btn_sc_stream_up_server_secs": "Stream timer",
        "perf_btn_sc_max_each_post_bytes": "Post size",
        "btn_congestion": "Congestion",
        "btn_domain_strategy": "DNS strategy",
        "btn_xhttp_mode": "XHTTP mode",
        "btn_delete": "Delete User",
        "btn_xhttp": "XHTTP",
        "btn_raw": "RAW",
        "btn_set_sni": "Set SNI",
        "btn_set_dest": "Set Dest",
        "btn_set_path": "Set Path",
        "btn_set_padding": "Padding",
        "btn_set_fp": "Fingerprint",
        "btn_set_limit": "Device Limit",
        "btn_encryption": "Encryption",
        "btn_socks5": "SOCKS5",
        "network": "Network",
        "direct": "Current server",
        "proxy": "Proxy",
        "proxy_host": "IP or domain",
        "proxy_port": "Port",
        "proxy_login": "Login",
        "proxy_password": "Password",
        "proxy_check": "<b>Checking SOCKS5 connection</b>",
        "proxy_failed": "Proxy check failed. Settings unchanged.",
        "btn_transport": "Transport",
        "core_old_warn": (
            "<blockquote><b>Vulnerable core</b> | <code>{version}</code>\n"
            "Anything below <b>{min}</b> keeps MPTCP listeners open and gives a remote root "
            "through {advisory}, choose {min} or a newer release</blockquote>"
        ),
        "core_old_hidden": "<blockquote>{count} releases below <b>{min}</b> are hidden, they are vulnerable to {advisory}</blockquote>",
        "btn_autostart_on": "Autostart: On",
        "btn_autostart_off": "Autostart: Off",
        "btn_chrome": "Chrome",
        "btn_firefox": "Firefox",
        "btn_safari": "Safari",
        "btn_install_xray": "Install XRay Core",
        "btn_reinstall_xray": "Reinstall XRay Core",
        "cf_no_releases": "<blockquote>The release list is unreachable, only the minimum {version} is offered</blockquote>",
        "cf_installed_mark": " (installed)",
        "not_installed": "Not installed",

        "input_name": "Enter username:",
        "input_limit": "Enter device limit:",
        "input_sni": "Enter SNI (e.g. www.microsoft.com):",
        "input_dest": "Enter dest (e.g. www.microsoft.com:443):",
        "input_path": "Enter path (e.g. /xhttps):",
        "btn_input_padding_min": "Minimum",
        "input_padding_min": "Enter minimum padding bytes:",
        "btn_input_padding_max": "Maximum",
        "input_padding_max": "Enter maximum padding bytes:",

        "err_name_exists": (
            "<b>Error</b>\n"
            "<blockquote>Username already exists</blockquote>"
        ),

        "err_invalid_name": (
            "<b>Error</b>\n"
            "<blockquote>Invalid username format</blockquote>"
        ),

        "err_invalid_limit": (
            "<b>Error</b>\n"
            "<blockquote>Limit must be a number</blockquote>"
        ),

        "err_invalid_padding": (
            "<b>Error</b>\n"
            "<blockquote>Max must be greater than min</blockquote>"
        ),

        "err_port_busy": (
            "<b>Error</b>\n"
            "<blockquote>Port {port} is busy</blockquote>"
        ),

        "err_not_running": (
            "<b>Error</b>\n"
            "<blockquote>User is not running</blockquote>"
        ),

        "err_already_running": (
            "<b>Error</b>\n"
            "<blockquote>User is already running</blockquote>"
        ),

        "setup_done": (
            "<b>Installation Complete</b>\n"
            "<blockquote>XRay {version} installed successfully. Restart active configurations to use the new core.</blockquote>"
        ),

        "setup_fail": (
            "<b>Installation Failed</b>\n"
            "<blockquote>{error}</blockquote>"
        ),

        "log_user_started": (
            "<pre><code class=\"language-Started\">"
            "----------------\n"
            "User:      {name}\n"
            "Port:      {port}\n"
            "Transport: {transport}\n"
            "Autostart: {autostart}"
            "</code></pre>"
        ),
        "log_user_stopped": (
            "<pre><code class=\"language-Stopped\">"
            "----------------\n"
            "User:      {name}\n"
            "Port:      {port}\n"
            "Transport: {transport}\n"
            "Reason:    {reason}"
            "</code></pre>"
        ),
        "log_device_limit": (
            "<pre><code class=\"language-device limit exceeded\">"
            "---------------------\n"
            "User:      {name}\n"
            "Port:      {port}\n"
            "Transport: {transport}\n"
            "Limit:     {limit}\n"
            "Active:    {active}\n"
            "Autostart: disabled"
            "</code></pre>"
        ),
        "log_user_deleted": (
            "<pre><code class=\"language-user deleted\">"
            "-----------------\n"
            "User:      {name}\n"
            "Port:      {port}\n"
            "Transport: {transport}"
            "</code></pre>"
        ),
        "log_reason_manual": "manual",
        "log_reason_restart": "restart",
        "log_reason_limit": "device limit",

        "status_online": "Online",
        "status_offline": "Offline",

        "gh_auth_pending": (
            "<b>GitHub Authorization</b>\n"
            "<blockquote>"
            "Open: {url}\n"
            "Enter code: <code>{code}</code>\n"
            "Waiting for confirmation..."
            "</blockquote>"
        ),
        "gh_auth_done": (
            "<b>GitHub Authorized</b>\n"
            "<blockquote>Token saved. Rate limit is now higher.</blockquote>"
        ),
        "gh_auth_fail": (
            "<b>GitHub Auth Failed</b>\n"
            "<blockquote>{error}</blockquote>"
        ),
        "gh_auth_already": (
            "<b>GitHub Already Authorized</b>\n"
            "<blockquote>Token is active. To re-authorize, revoke it first.</blockquote>"
        ),
        "btn_gh_auth": "GitHub Auth",
        "btn_gh_revoke": "Revoke Token",

        "transport_menu": (
            "<b>Transport: {name}</b>\n"
            "<blockquote>Current: {current}\nSelect transport:</blockquote>"
        ),

        "transport_set": (
            "<b>Transport Updated</b>\n"
            "<blockquote>{transport}</blockquote>"
        ),


    }

    strings_ru = {
        "name": "XRay",
        "guard_title": "<b>XRay отключён на этом сервере</b>",
        "guard_root": "Юзербот запущен от root (uid 0). XRay в таком режиме работать отказывается.",
        "guard_docker": "Юзербот запущен внутри контейнера (Docker, Podman, LXC или Kubernetes). XRay в таком режиме работать отказывается.",
        "guard_why": "Почему: модуль поднимает долгоживущие демоны и держит ключи VPN. Под root одна ошибка это полный захват сервера, а внутри контейнера слушающие порты выходят за границы обещанной изоляции. Юзербот не является системной службой.",
        "guard_how": "Что делать: запустите юзербот обычным пользователем с рабочей сессией <code>systemctl --user</code>, модуль создаёт только пользовательские юниты. Root не использовать, в Docker не запускать.",
        "reloaded": "<blockquote><b>XRay перезагружен</b></blockquote>\n<blockquote>Версия: <b>{version}</b>\nПользователей: <b>{users}</b>\nЛимит файла лога: <b>{log_size} MB</b>\nВсё работает</blockquote>",
        "greeting": "<blockquote><b>XRay готов к работе</b></blockquote>\n<blockquote>Версия: <b>{version}</b>\nНастроено пользователей: <b>{users}</b>\nЛимит файла лога: <b>{log_size} MB</b>\nДля управления используйте <code>{prefix}xray</code>.\nВсё работает</blockquote>",
        "main_menu": (
            "<b>XRay Мультиюзерный VPN</b>\n"
            "<blockquote>Всего юзеров: {total}\n"
            "Активных: {active}\n"
            "Версия XRay: {version}\n"
            "</blockquote>"
        ),

        "setup_menu": (
            "<b>Установка и настройка</b>\n"
            "<blockquote>"
            "XRay Core: {xray_status}\n"
            "GitHub API: {gh_status}"
            "</blockquote>"
        ),

        "xray_install_menu": (
            "<b>Установка XRay Core</b>\n"
            "<blockquote>"
            "Текущая: {current}\n"
            "Выберите версию для установки:"
            "</blockquote>"
        ),

        "xray_installing": (
            "<b>Установка XRay</b>\n"
            "<blockquote>Версия: {version}\nПодождите...</blockquote>"
        ),

        "loading": "<b>Загрузка...</b>",
        "fetching": "<b>Получаю данные…</b>",
        "applying": "<b>Применяю настройки…</b>",
        "restarting": "<b>Перезапускаю Xray…</b>",
        "generating": "<b>Генерирую ключи…</b>",
        "rolled_back": "<b>Изменения не применены.</b> Процесс работает с прежними настройками.",
        "apply_error": "<b>Не удалось применить настройки.</b> Проверьте состояние процесса и логи.",
        "key_error": "<b>Не удалось создать ключи.</b> Проверьте версию Xray.",
        "busy": "Операция уже выполняется",
        "automatic": "Автоматически",
        "inherited": "Наследовать",
        "invalid_entry": "Введите корректное значение",

        "collecting_versions": "<b>Сбор версий...</b>",

        "user_item": "{status} {name} ({port})",

        "users_menu": (
            "<b>Управление юзерами</b>\n"
            "<blockquote>Всего: {total}\nАктивных: {active}</blockquote>"
        ),

        "user_menu": (
            "<b>Юзер: {name}</b>\n"
            "<blockquote>"
            "Статус: {status}\n"
            "Транспорт: {transport}\n"
            "Порт: {port}\n"
            "Автозапуск: {autostart}\n"
            "Лимит устройств: {limit}\n"
            "Активных устройств: {active}\n"
            "Аптайм: {uptime}"
            "</blockquote>"
        ),

        "user_settings": (
            "<b>Настройки: {name}</b>\n"
            "<blockquote>"
            "Транспорт: {transport}\n"
            "{rows}"
            "Encryption: {encryption}\n"
            "Перезапуск: {restart}\n"
            "Лимит: {limit}"
            "</blockquote>"
        ),
        "settings_row_sni": "SNI: {value}",
        "settings_row_dest": "Dest: {value}",
        "settings_row_path": "Путь: {value}",
        "settings_row_padding": "Padding: {value}",
        "settings_row_fp": "Fingerprint: {value}",

        "add_user_name": (
            "<b>Добавить юзера</b>\n"
            "<blockquote>Введите имя (латиница, без пробелов):</blockquote>"
        ),

        "add_user_transport": (
            "<b>Добавить: {name}</b>\n"
            "<blockquote>Выберите транспорт:</blockquote>"
        ),

        "add_user_limit": (
            "<b>Добавить: {name}</b>\n"
            "<blockquote>Лимит устройств (0 = безлимит):</blockquote>"
        ),

        "user_created": (
            "<b>Юзер создан</b>\n"
            "<blockquote>"
            "Имя: {name}\n"
            "Порт: {port}\n"
            "Транспорт: {transport}\n"
            "Лимит: {limit}"
            "</blockquote>"
        ),

        "user_deleted": (
            "<b>Юзер удалён</b>\n"
            "<blockquote>{name} удалён</blockquote>"
        ),

        "user_started": "<b>Started</b>",
        "user_stopped": "<b>Stoped</b>",

        "link_sent": (
            "<b>VLESS ссылка: {name}</b>\n"
            "<blockquote>"
            "Клиенты:\n"
            "iOS/Android: Happ, v2RayTun"
            "</blockquote>"
        ),

        "padding_menu": (
            "<b>Padding Bytes: {name}</b>\n"
            "<blockquote>"
            "Текущий: {min}-{max}\n"
            "Установите мин. и макс. значения"
            "</blockquote>"
        ),

        "sni_set": (
            "<b>SNI обновлён</b>\n"
            "<blockquote>{sni}</blockquote>"
        ),

        "dest_set": (
            "<b>Dest обновлён</b>\n"
            "<blockquote>{dest}</blockquote>"
        ),

        "path_set": (
            "<b>Путь обновлён</b>\n"
            "<blockquote>{path}</blockquote>"
        ),

        "fp_set": (
            "<b>Fingerprint обновлён</b>\n"
            "<blockquote>{fp}</blockquote>"
        ),

        "limit_set": (
            "<b>Лимит обновлён</b>\n"
            "<blockquote>{limit}</blockquote>"
        ),

        "btn_setup": "Настройка",
        "btn_users": "Юзеры",
        "btn_add_user": "Добавить юзера",
        "btn_back": "Назад",
        "btn_custom_value": "Своё значение",
        "btn_close": "Закрыть",
        "btn_start": "Запустить",
        "btn_stop": "Остановить",
        "btn_restart": "Перезапустить",
        "btn_get_link": "Получить ссылку",
        "btn_firewall": "Файервол",
        "fw_menu": "<b>Файервол: {name}</b>\n<blockquote>Белый список: <b>{state}</b>\nКогда включён, прокси работает без пароля, и подключиться могут только адреса из списка. Остальные отбрасываются.\n{ips}</blockquote>",
        "fw_state_on": "включён",
        "fw_state_off": "выключен",
        "fw_empty_hint": "список пуст, никто не проходит",
        "btn_fw_toggle_on": "Белый список: ВКЛ",
        "btn_fw_toggle_off": "Белый список: ВЫКЛ",
        "btn_fw_add": "Добавить адреса",
        "btn_fw_del": "Убрать",
        "input_fw_add": "IPv4/IPv6 или CIDR",
        "fw_bad_ip": "Неверный адрес: {value}",
        "log_socks_conn": "<b>Подключение SOCKS5</b>\n<blockquote>Юзер: <code>{name}</code>\nКлиент: <code>{ip}</code>\nЦель: <code>{target}</code></blockquote>",
        "log_socks_gate": "<b>Файервол SOCKS5</b>\n<blockquote>Юзер: <code>{name}</code>\nКлиент: <code>{ip}</code>\nРешение: {action}</blockquote>",
        "log_socks_allowed": "<b>пропущен</b>",
        "log_socks_blocked": "<b>отброшен</b>",
        "socks5_sent_fw": "<b>SOCKS5: {name}</b>\n<blockquote>Хост: {ip}\nПорт: {port}\nЛогин: не нужен\nURL: <code>socks5://{ip}:{port}</code>\nБелый список: {ips}</blockquote>",
        "btn_settings": "Настройки",
        "btn_perf": "Параметры",
        "perf_menu": (
            "<b>Производительность: {name}</b>\n"
            "<blockquote>"
            "Рукопожатие: <code>{handshake}с</code>\n"
            "Простой соединения: <code>{conn_idle}с</code>\n"
            "Uplink only: <code>{uplink_only}с</code>\n"
            "Downlink only: <code>{downlink_only}с</code>\n"
            "Буфер: <code>{buffer_size}</code>\n"
            "TCP FastOpen: <b>{tcp_fastopen}</b>\n"
            "Интервал KeepAlive: <code>{tcp_keepalive_interval}с</code>\n"
            "TCP congestion: <code>{tcp_congestion}</code>\n"
            "Domain strategy: <code>{domain_strategy}</code>\n"
            "Режим XHTTP: <code>{xhttp_mode}</code>\n"
            "Потоки ядра (GOMAXPROCS): <code>{threads}</code>"
            "</blockquote>\n"
            "<blockquote>Активный процесс перезапускается автоматически. Остановленный профиль применит настройки при запуске.</blockquote>"
        ),
        "perf_input": (
            "<b>Производительность: {name}</b>\n"
            "<blockquote>Отправь новое значение для <code>{field}</code> (целое, {min}..{max}):</blockquote>"
        ),
        "perf_invalid": "Неверное значение: нужно целое в диапазоне {min}..{max}",
        "missing_user": "Пользователь не найден",
        "perf_invalid_range": "Неверное значение: число или диапазон вида 20-80",
        "perf_input_range": (
            "<b>Производительность: {name}</b>\n"
            "<blockquote>Введите новое значение для <code>{field}</code> (число или диапазон, напр. 20-80):</blockquote>"
        ),
        "perf_saved": "Настройки производительности сохранены",
        "perf_reset": "Производительность сброшена на дефолты ядра",
        "btn_perf_reset": "Сбросить",
        "threads_menu": (
            "<b>Производительность: {name}</b>\n"
            "<blockquote>Потоки ядра (GOMAXPROCS) для xray-процесса этого юзера: <code>{threads}</code>.\n"
            "0 наследует общую настройку или выбор Go. Параметр ограничивает параллельное выполнение кода Go. Активный процесс перезапустится автоматически.</blockquote>"
        ),
        "threads_saved": "Потоки ядра: {value}",
        "perf_name_handshake": "Время хендшейка",
        "perf_name_conn_idle": "Простой соединения",
        "perf_name_uplink_only": "Uplink only",
        "perf_name_downlink_only": "Downlink only",
        "perf_name_buffer_size": "Размер буфера",
        "perf_name_tcp_keepalive_interval": "Интервал KeepAlive",
        "perf_name_sc_max_buffered_posts": "Кэш постов",
        "perf_name_sc_stream_up_server_secs": "Keepalive stream-up",
        "perf_name_sc_max_each_post_bytes": "Байт на пост",
        "perf_btn_handshake": "Хендшейк",
        "perf_btn_conn_idle": "Простой",
        "perf_btn_uplink_only": "Uplink only",
        "perf_btn_downlink_only": "Downlink only",
        "perf_btn_buffer_size": "Буфер",
        "perf_btn_tcp_keepalive_interval": "KeepAlive",
        "perf_btn_tcp_fastopen": "TCP FastOpen",
        "perf_btn_threads": "Потоки",
        "perf_btn_sc_max_buffered_posts": "Кэш постов",
        "perf_btn_sc_stream_up_server_secs": "Таймер потока",
        "perf_btn_sc_max_each_post_bytes": "Размер поста",
        "btn_congestion": "Congestion",
        "btn_domain_strategy": "DNS strategy",
        "btn_xhttp_mode": "Режим XHTTP",
        "btn_delete": "Удалить",
        "btn_xhttp": "XHTTP",
        "btn_raw": "RAW",
        "btn_set_sni": "SNI",
        "btn_set_dest": "Dest",
        "btn_set_path": "Путь",
        "btn_set_padding": "Padding",
        "btn_set_fp": "Fingerprint",
        "btn_set_limit": "Лимит",
        "btn_encryption": "Шифрование",
        "btn_chrome": "Chrome",
        "btn_firefox": "Firefox",
        "btn_safari": "Safari",
        "btn_install_xray": "Установить XRay Core",
        "btn_reinstall_xray": "Переустановить XRay Core",
        "cf_no_releases": "<blockquote>Список релизов недоступен, предлагается только минимальный {version}</blockquote>",
        "cf_installed_mark": " (установлена)",
        "not_installed": "Не установлен",

        "input_name": "Введите имя:",
        "input_limit": "Введите лимит:",
        "input_sni": "Введите SNI (напр. www.microsoft.com):",
        "input_dest": "Введите dest (напр. www.microsoft.com:443):",
        "input_path": "Введите путь (напр. /xhttps):",
        "btn_input_padding_min": "Минимум",
        "input_padding_min": "Минимальный padding (байты):",
        "btn_input_padding_max": "Максимум",
        "input_padding_max": "Максимальный padding (байты):",

        "err_name_exists": (
            "<b>Ошибка</b>\n"
            "<blockquote>Имя уже занято</blockquote>"
        ),

        "err_invalid_name": (
            "<b>Ошибка</b>\n"
            "<blockquote>Неверный формат имени</blockquote>"
        ),

        "err_invalid_limit": (
            "<b>Ошибка</b>\n"
            "<blockquote>Лимит должен быть числом</blockquote>"
        ),

        "err_invalid_padding": (
            "<b>Ошибка</b>\n"
            "<blockquote>Макс должен быть больше мин</blockquote>"
        ),

        "err_port_busy": (
            "<b>Ошибка</b>\n"
            "<blockquote>Порт {port} занят</blockquote>"
        ),

        "err_not_running": (
            "<b>Ошибка</b>\n"
            "<blockquote>Юзер не запущен</blockquote>"
        ),

        "err_already_running": (
            "<b>Ошибка</b>\n"
            "<blockquote>Юзер уже запущен</blockquote>"
        ),

        "setup_done": (
            "<b>Установка завершена</b>\n"
            "<blockquote>XRay {version} успешно установлен. Перезапустите активные конфигурации для применения нового ядра.</blockquote>"
        ),

        "setup_fail": (
            "<b>Ошибка установки</b>\n"
            "<blockquote>{error}</blockquote>"
        ),

        "log_user_started": (
            "<pre><code class=\"language-Started\">"
            "----------------\n"
            "User:      {name}\n"
            "Port:      {port}\n"
            "Transport: {transport}\n"
            "Autostart: {autostart}"
            "</code></pre>"
        ),
        "log_user_stopped": (
            "<pre><code class=\"language-Stopped\">"
            "----------------\n"
            "User:      {name}\n"
            "Port:      {port}\n"
            "Transport: {transport}\n"
            "Reason:    {reason}"
            "</code></pre>"
        ),
        "log_device_limit": (
            "<pre><code class=\"language-device limit exceeded\">"
            "---------------------\n"
            "User:      {name}\n"
            "Port:      {port}\n"
            "Transport: {transport}\n"
            "Limit:     {limit}\n"
            "Active:    {active}\n"
            "Autostart: disabled"
            "</code></pre>"
        ),
        "log_user_deleted": (
            "<pre><code class=\"language-user deleted\">"
            "-----------------\n"
            "User:      {name}\n"
            "Port:      {port}\n"
            "Transport: {transport}"
            "</code></pre>"
        ),
        "log_reason_manual": "manual",
        "log_reason_restart": "restart",
        "log_reason_limit": "device limit",

        "status_online": "Онлайн",
        "status_offline": "Офлайн",

        "gh_auth_pending": (
            "<b>Авторизация GitHub</b>\n"
            "<blockquote>"
            "Откройте: {url}\n"
            "Введите код: <code>{code}</code>\n"
            "Ожидание подтверждения..."
            "</blockquote>"
        ),
        "gh_auth_done": (
            "<b>GitHub авторизован</b>\n"
            "<blockquote>Токен сохранён. Лимит запросов повышен.</blockquote>"
        ),
        "gh_auth_fail": (
            "<b>Ошибка авторизации GitHub</b>\n"
            "<blockquote>{error}</blockquote>"
        ),
        "gh_auth_already": (
            "<b>GitHub уже авторизован</b>\n"
            "<blockquote>Токен активен. Для повторной авторизации сначала отзовите его.</blockquote>"
        ),
        "btn_gh_auth": "Вход GitHub",
        "btn_gh_revoke": "Отозвать токен",

        "btn_socks5": "SOCKS5",
        "network": "Сеть",
        "direct": "Текущий сервер",
        "proxy": "Прокси",
        "proxy_host": "IP или домен",
        "proxy_port": "Порт",
        "proxy_login": "Логин",
        "proxy_password": "Пароль",
        "proxy_check": "<b>Проверяю подключение SOCKS5</b>",
        "proxy_failed": "Прокси не прошёл проверку. Настройки сохранены без изменений.",
        "btn_transport": "Транспорт",
        "core_old_warn": (
            "<blockquote><b>Ядро уязвимо</b> | <code>{version}</code>\n"
            "Всё ниже <b>{min}</b> держит MPTCP-слушатели открытыми и даёт удалённый root "
            "через {advisory}, выберите {min} или более новую версию</blockquote>"
        ),
        "core_old_hidden": "<blockquote>Релизы ниже <b>{min}</b> скрыты ({count}), они уязвимы к {advisory}</blockquote>",
        "btn_autostart_on": "Автозапуск: Вкл",
        "btn_autostart_off": "Автозапуск: Выкл",

        "transport_menu": (
            "<b>Транспорт: {name}</b>\n"
            "<blockquote>Текущий: {current}\nВыберите транспорт:</blockquote>"
        ),

        "transport_set": (
            "<b>Транспорт обновлён</b>\n"
            "<blockquote>{transport}</blockquote>"
        ),

        "socks5_sent": (
            "<b>SOCKS5: {name}</b>\n"
            "<blockquote>"
            "Host: {ip}\n"
            "Port: {port}\n"
            "Логин: {user}\n"
            "Пароль: {pass}\n"
            "URL: <code>socks5://{user}:{pass}@{ip}:{port}</code>\n"
            "Файл proxies.txt отправлен в чат"
            "</blockquote>"
        ),


    }

    def __init__(self):
        self.config = loader.ModuleConfig(
            loader.ConfigValue(
                "XRAY_GOMAXPROCS", 0,
                "Go parallelism per xray-core process. 0 uses the runtime default unless overridden. Active processes restart automatically",
                validator=loader.validators.Integer(minimum=0, maximum=PERF_INT_LIMITS["threads"][1]),
                on_change=self._global_settings_changed,
            ),
            loader.ConfigValue(
                "XRAY_UNIT_ENV", "",
                "Extra environment variables for xray systemd units, format KEY=VALUE,KEY2=VALUE2 (empty = none). Active processes restart automatically",
                validator=loader.validators.String(),
                on_change=self._global_settings_changed,
            ),
            loader.ConfigValue(
                "MAX_LOG_FILE_SIZE", 50,
                "Maximum size of each Xray/daemon log file in megabytes",
                validator=loader.validators.Integer(minimum=11, maximum=2048),
                on_change=self._global_settings_changed,
            ),
        )
        self._root = None
        self._xray_path = None
        self._users: Dict[str, Dict] = {}
        self._processes: Dict[str, str] = {}
        self._monitor_task = None
        self._closing = False
        self._external_ip = ""
        self._unit_locks = {}
        self._global_env = None
        self._applied_log_limit = None
        self._global_lock = asyncio.Lock()
        self._install_lock = asyncio.Lock()
        self._logger_topic = None
        self._asset_channel = None
        self._event_offsets: Dict[str, int] = {}
        self._socks_seen: Dict[str, float] = {}

    async def client_ready(self, client, db):
        self._tmp_uid = getattr(client, "tg_id", None) or (await client.get_me()).id
        self._tmp = await asyncio.to_thread(_reset_tmp, self._tmp_uid)
        self._client = client
        self._db = db
        self._db.set("XR", "load_ts", time.time())
        self._me = await client.get_me()

        tg_user_id = self._me.id
        self._root = os.path.join(os.path.expanduser("~"), ".xray_on_userbot", str(tg_user_id))
        self._xray_path = os.path.join(self._root, "xray")

        os.makedirs(self._root, mode=0o700, exist_ok=True)
        os.chmod(self._root, 0o700)
        os.makedirs(os.path.join(self._root, "users"), mode=0o700, exist_ok=True)
        os.chmod(os.path.join(self._root, "users"), 0o700)
        reason = _guard_reason()
        if reason:
            logger.warning("[XR] the module is disabled on this host, reason: %s", reason)

        self._users = self._db.get("XR", "users", {})
        self._external_ip = await self._detect_external_ip()
        self._asset_channel = self._db.get("feroku.forums", "channel_id", None) or self._db.get("heroku.forums", "channel_id", None)

        if self._asset_channel:
            await self._ensure_logger_topic()


        if not self._xray_installed():
            logger.warning("[XR] XRay not installed")

        await self._reattach_processes()
        for name, user in self._users.items():
            if user.pop("resume_on_module_load", False) and not user.get("restart_required"):
                await self._start_user(name)
        for name in [n for n, u in self._users.items() if u.get("transport") not in ("tcp", "xhttp", "socks5")]:
            for kind in ("xray", "site", "cf", "gate"):
                try:
                    await self._stop_unit(self._unit_name(name, kind))
                except Exception:
                    pass
            self._users.pop(name, None)
            shutil.rmtree(os.path.join(self._root, "users", name), ignore_errors=True)
            logger.info("[XR] dropped outdated user %s", name)
            await self._cleanup_stale_units(name)
        self._global_env = self._unit_environment()
        self._applied_log_limit = self.config.get("MAX_LOG_FILE_SIZE")
        self._start_monitor()
        try:
            await self._stop_unit("xray-sub-tunnel.service")
            stale = os.path.join(self._systemd_user_dir, "xray-sub-tunnel.service")
            if os.path.exists(stale):
                os.remove(stale)
            os.remove(os.path.join(self._root, "sub-tunnel.log"))
        except OSError:
            pass
        try:
            await self._systemctl("daemon-reload")
        except Exception:
            pass
        if self._logger_topic and self._asset_channel:
            chat_id = int(f"-100{self._asset_channel}")
            greeting_key = f"xray_greeted_{self._asset_channel}_{self._logger_topic.id}"
            already_greeted = self.get(greeting_key, False)
            values = {
                "version": ".".join(map(str, __version__)),
                "users": len(self._users),
                "log_size": self.config["MAX_LOG_FILE_SIZE"],
                "prefix": self.get_prefix(),
            }
            if already_greeted:
                await self._send_lifecycle(chat_id, self.strings["reloaded"].format(**values))
            else:
                if await self._send_lifecycle(
                    chat_id,
                    self.strings["greeting"].format(**values),
                ):
                    self.set(greeting_key, True)

    async def _send_lifecycle(self, chat_id, text):
        try:
            await _retry_topic_send(
                lambda: _send_rich_topic(self.inline.bot.client, chat_id, self._logger_topic.id, text, with_video=True),
                self._ensure_logger_topic,
            )
        except Exception as exc:
            logger.warning("Topic notification failed: %s", type(exc).__name__)
        else:
            return True

    async def _ensure_logger_topic(self):
        if not self._asset_channel:
            return None
        try:
            topic = await utils.asset_forum_topic(
                self._client,
                self._db,
                self._asset_channel,
                "XRay",
                description="XRay users and device limit logs",
                icon_emoji_id=5386654279341747455,
            )
            if getattr(topic, "closed", False):
                try:
                    peer = await self._client.get_input_entity(self._asset_channel)
                    await self._client(EditForumTopicRequest(
                        peer=peer,
                        topic_id=topic.id,
                        closed=False,
                    ))
                except Exception as e:
                    logger.warning(f"[XR] Failed to reopen log topic: {e}")
            if getattr(topic, "icon_emoji_id", None) != 5386654279341747455:
                try:
                    peer = await self._client.get_input_entity(self._asset_channel)
                    await self._client(EditForumTopicRequest(
                        peer=peer,
                        topic_id=topic.id,
                        icon_emoji_id=5386654279341747455,
                    ))
                except Exception as e:
                    logger.warning(f"[XR] Failed to update log topic icon: {e}")
            self._logger_topic = topic
            return topic
        except Exception as e:
            logger.error(f"[XR] Failed to create/open forum topic: {e}")
            return None

    async def _send_file_to_call_chat(self, call: InlineCall, file, **kwargs):
        chat = call.form.get("chat")
        if chat is None:
            raise RuntimeError("inline form chat is unavailable")
        peer = await self._client.get_input_entity(chat)
        return await self._client.send_file(peer, file, **kwargs)

    async def on_unload(self):
        try:
            self._closing = True
            try:
                await self._stop_monitor()
            except Exception as e:
                logger.warning("[XR] the monitor loop was not stopped cleanly: %s", e)
            for step in (
                self._stop_all_units,
            ):
                try:
                    result = step()
                    if asyncio.iscoroutine(result):
                        await result
                except Exception as e:
                    logger.warning("[XR] unload step %s failed: %s", getattr(step, "__name__", step), e)
        finally:
            if getattr(self, "_tmp_uid", None):
                await asyncio.to_thread(_reset_tmp, self._tmp_uid)

    async def _stop_monitor(self):
        task = self._monitor_task
        self._monitor_task = None
        if not task:
            return
        task.cancel()
        try:
            await asyncio.wait_for(task, timeout=UNLOAD_WAIT)
        except asyncio.CancelledError:
            pass
        except asyncio.TimeoutError:
            logger.warning("[XR] the monitor loop did not stop in %.0fs", UNLOAD_WAIT)
        except Exception as e:
            logger.warning("[XR] the monitor loop ended with an error: %s", e)

    async def _stop_all_units(self):
        for name in list(self._processes.keys()):
            if name in self._users:
                self._users[name]["resume_on_module_load"] = True
            try:
                await self._stop_user(name)
            except Exception as e:
                logger.warning("[XR] the user %s was not stopped: %s", name, e)
        try:
            self._save_users()
        except Exception as e:
            logger.warning("[XR] the users were not saved: %s", e)

    def _guard_message(self) -> str:
        reason = _guard_reason()
        if not reason:
            return ""
        head = self.strings["guard_title"] + "\n"
        body = self.strings["guard_root"] if reason == GUARD_ROOT else self.strings["guard_docker"]
        return head + body + "\n" + self.strings["guard_why"] + "\n" + self.strings["guard_how"]

    async def _guard_deny(self, message) -> bool:
        text = self._guard_message()
        if not text:
            return False
        await _answer_ui(message, text)
        return True

    def _transport_label(self, transport: str) -> str:
        labels = {
            "tcp": "RAW",
            "xhttp": "XHTTP",
            "socks5": "SOCKS5",
        }
        return labels.get(transport, str(transport).upper())

    def _unit_name(self, name: str, kind: str = "xray") -> str:
        """Return a stable user-systemd unit name for a module user."""
        safe = re.sub(r"[^A-Za-z0-9_.-]+", "_", name)
        suffix = {"xray": "", "site": "-site", "cf": "-cf-tunnel", "gate": "-gate"}.get(kind, "")
        return f"{safe}{suffix}.service"

    @property
    def _systemd_user_dir(self) -> str:
        return os.path.join(os.path.expanduser("~"), ".config", "systemd", "user")

    async def _systemctl(self, *args: str) -> Tuple[bool, str]:
        try:
            cmd = ["systemctl", "--user"]
            env = dict(os.environ)
            env.setdefault("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")
            proc = await asyncio.create_subprocess_exec(
                *cmd, *args, env=env,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            )
            out, err = await proc.communicate()
            return proc.returncode == 0, (out + err).decode(errors="replace").strip()
        except Exception as e:
            return False, str(e)

    def _log_limit_bytes(self) -> int:
        return int(self.config["MAX_LOG_FILE_SIZE"]) * 1024 * 1024

    def _trim_log(self, path: str):
        try:
            if os.path.getsize(path) < self._log_limit_bytes():
                return
            with open(path, "rb") as source:
                source.seek(LOG_TRIM_SIZE)
                remaining = source.read()
            with open(path, "wb") as target:
                target.write(remaining)
        except OSError:
            pass

    def _trim_user_logs(self, name: str):
        base = os.path.join(self._root, "users", name)
        for filename in ("start.log", "error.log", "access.log", "daemon.log"):
            self._trim_log(os.path.join(base, filename))

    def _parse_ip_list(self, text: str):
        out = []
        bad = []
        for raw in re.split(r"[\s,;]+", str(text or "").strip()):
            if not raw:
                continue
            try:
                net = ipaddress.ip_network(raw, strict=False)
            except ValueError:
                bad.append(raw)
                continue
            out.append(str(net))
        return out, bad

    async def _start_gate(self, name: str, user_dir: str) -> Tuple[bool, str]:
        reason = _guard_reason()
        if reason:
            return False, reason
        unit = self._unit_name(name, "gate")
        if await self._unit_active(unit):
            return True, ""
        user = self._users[name]
        ips = user.get("fw_ips") or []
        script_path = os.path.join(user_dir, "gate.py")
        content = (
            GATE_TEMPLATE
            .replace("__ALLOWED__", repr(list(ips)))
            .replace("__BACKEND_PORT__", str(user.get("backend_port") or user["port"]))
            .replace("__LISTEN_PORT__", str(user["port"]))
        )
        try:
            _write_private(script_path, content)
        except OSError as e:
            return False, f"gate_write_failed: {e}"
        log_path = os.path.join(user_dir, "daemon.log")
        try:
            self._write_unit(unit, f"XRay firewall gate for {name}", [sys.executable, script_path], log_path)
            ok, output = await self._start_unit(unit)
            if not ok:
                return False, output
            deadline = time.time() + 10
            while time.time() < deadline:
                await asyncio.sleep(0.25)
                if not await self._unit_active(unit):
                    tail = open(log_path, errors="replace").read()[-400:] if os.path.exists(log_path) else ""
                    return False, tail or "gate_start_failed"
                if await self._port_listening_tcp(user["port"]):
                    await asyncio.sleep(1)
                    if await self._unit_active(unit) and await self._port_listening_tcp(user["port"]):
                        return True, ""
                    tail = open(log_path, errors="replace").read()[-400:] if os.path.exists(log_path) else ""
                    return False, tail or "gate_died_after_listen"
            await self._stop_unit(unit)
            return False, "gate_healthcheck_timeout"
        except Exception as e:
            return False, str(e)

    def _unit_environment(self, user: Optional[Dict] = None) -> Dict[str, str]:
        env = {}
        for item in str(self.config.get("XRAY_UNIT_ENV") or "").split(","):
            key, sep, value = item.strip().partition("=")
            key, value = key.strip(), value.strip()
            if sep and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key) and re.fullmatch(r"[\w @%+=:,./-]*", value):
                env[key] = value
        threads = self._get_perf(user)["threads"] if user else 0
        threads = threads or self._validate_perf_int("threads", self.config.get("XRAY_GOMAXPROCS"))
        threads = threads or self._validate_perf_int("threads", env.pop("GOMAXPROCS", None))
        if threads:
            env["GOMAXPROCS"] = str(threads)
        return env

    def _unit_env_lines(self, user: Optional[Dict] = None) -> str:
        lines = []
        for key, value in self._unit_environment(user).items():
            pair = f"{key}={value.replace('%', '%%')}"
            if " " in value:
                pair = f'"{pair}"'
            lines.append(f"Environment={pair}\n")
        return "".join(lines)

    def _write_unit(self, unit: str, description: str, command: List[str], log_path: str, user: Optional[Dict] = None):
        os.makedirs(self._systemd_user_dir, mode=0o700, exist_ok=True)
        self._trim_log(log_path)
        quoted = " ".join(subprocess.list2cmdline([part]) for part in command)
        content = (
            "[Unit]\n"
            f"Description={description}\n"
            "After=network-online.target\nWants=network-online.target\n\n"
            "[Service]\nType=simple\n"
            f"WorkingDirectory={os.path.dirname(log_path)}\n"
            f"ExecStart={quoted}\n"
            f"{self._unit_env_lines(user)}"
            "LimitNOFILE=65536\n"
            "Restart=on-failure\nRestartSec=3\n"
            f"StandardOutput=append:{log_path}\nStandardError=append:{log_path}\n\n"
            "[Install]\nWantedBy=default.target\n"
        )
        _write_private(os.path.join(self._systemd_user_dir, unit), content)

    async def _unit_active(self, unit: str) -> bool:
        ok, out = await self._systemctl("is-active", "--quiet", unit)
        return ok and out == ""

    async def _start_unit(self, unit: str) -> Tuple[bool, str]:
        ok, output = await self._systemctl("daemon-reload")
        if not ok:
            return False, output
        return await self._systemctl("start", unit)

    async def _stop_unit(self, unit: str, disable: bool = False):
        ok, _ = await self._systemctl("stop", unit)
        if disable:
            await self._systemctl("disable", unit)
        return ok

    async def _global_settings_changed(self):
        if getattr(self, "_global_env", None) is None or self._closing:
            return
        async with self._global_lock:
            previous = self._global_env
            current = self._unit_environment()
            limit = self.config.get("MAX_LOG_FILE_SIZE")
            limit_changed = limit != self._applied_log_limit
            self._applied_log_limit = limit
            if previous == current and not limit_changed:
                return
            self._global_env = current
            for name in list(self._users):
                if self._closing:
                    return
                async with self._unit_locks.setdefault(name, asyncio.Lock()):
                    user = self._users.get(name)
                    if not user:
                        continue
                    old = dict(previous)
                    threads = self._get_perf(user)["threads"]
                    if threads:
                        old["GOMAXPROCS"] = str(threads)
                    if not limit_changed and old == self._unit_environment(user):
                        continue
                    try:
                        if await self._is_user_running(name):
                            ok, _ = await self._restart_locked(name)
                            if not ok:
                                logger.error("[XR] Global settings restart failed for %s", name)
                    except Exception:
                        logger.exception("[XR] Failed to apply global settings for %s", name)

    async def _restart_locked(self, name: str):
        if self._closing or _guard_reason():
            return False, "unavailable"
        stopped = await self._stop_user_impl(name, self.strings["log_reason_restart"])
        if not stopped and name in self._processes:
            return False, "stop_failed"
        if self._closing:
            return False, "closing"
        return await self._start_user_impl(name)

    async def _settings_error(self, call, name, key):
        await self._edit_rich(call, self.strings[key], reply_markup=[[
            {"text": self.strings["btn_back"], "callback": self._cb_user_menu, "args": (name,), "style": "primary"}
        ]])
        return False

    async def _apply_settings(self, call, name, **changes):
        lock = self._unit_locks.setdefault(name, asyncio.Lock())
        if lock.locked():
            return await self._settings_error(call, name, "busy")
        async with lock:
            user = self._users.get(name)
            if not user or self._closing:
                return await self._settings_error(call, name, "missing_user")
            if all(user.get(key) == value for key, value in changes.items()):
                return True
            await self._edit_rich(call, self.strings["applying"], reply_markup=[])
            running = await self._is_user_running(name)
            if running and _guard_reason():
                return await self._settings_error(call, name, "apply_error")
            if running:
                await self._edit_rich(call, self.strings["restarting"], reply_markup=[])
            previous = dict(user)
            user.update(changes)
            if user.get("perf") is None:
                user.pop("perf", None)
            user.pop("restart_required", None)
            try:
                if running:
                    ok, _ = await self._restart_locked(name)
                    if not ok:
                        raise RuntimeError("Restart failed")
                self._save_users()
                return True
            except Exception:
                logger.warning("[XR] Reverting changes for %s", name, exc_info=True)
                user.clear()
                user.update(previous)
                restored = False
                if running and not self._closing:
                    try:
                        await self._stop_unit(self._unit_name(name, "gate"))
                        await self._stop_unit(self._unit_name(name))
                        self._processes.pop(name, None)
                        restored, _ = await self._start_user_impl(name)
                    except Exception:
                        logger.exception("[XR] Recovery failed for %s", name)
                try:
                    self._save_users()
                except Exception:
                    logger.exception("[XR] Could not persist restored settings for %s", name)
                return await self._settings_error(call, name, "rolled_back" if restored else "apply_error")

    @staticmethod
    def _html_to_plain(text: str) -> str:
        """Strip HTML tags and unescape entities for plain-text log files."""
        text = re.sub(r"<[^>]+>", "", text)
        text = text.replace("&amp;", "&").replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", '"')
        return text.strip()

    async def _send_log(self, text: str, name: str = None):
        """Send log to Telegram forum topic and save to file."""
        if name:
            user_dir = os.path.join(self._root, "users", name)
            os.makedirs(user_dir, exist_ok=True)
            log_file = os.path.join(user_dir, "daemon.log")
            try:
                plain = self._html_to_plain(text)
                ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                with open(log_file, "a") as f:
                    f.write(f"[{ts}] {plain}\n")
            except Exception as e:
                logger.error(f"[XR] Failed to write daemon log for {name}: {e}")

        if not self._logger_topic or not self._asset_channel:
            return
        chat_id = int(f"-100{self._asset_channel}")
        try:
            bot = getattr(self.inline, "bot", None)
            if bot is None:
                raise RuntimeError("inline bot not ready")
            await _retry_topic_send(
                lambda: _send_rich_topic(bot.client, chat_id, self._logger_topic.id, text),
                self._ensure_logger_topic,
            )
        except Exception as e:
            logger.error(f"[XR] Failed to send log to Telegram: {e}")

    def _log_user_data(self, user: Dict) -> Dict:
        return {
            "name": _escape(user.get("name", "unknown")),
            "port": user.get("port", "n/a"),
            "transport": self._transport_label(user.get("transport", "unknown")),
            "autostart": "on" if user.get("autostart") else "off",
        }

    async def _reattach_processes(self):
        for name in list(self._users):
            unit = self._unit_name(name)
            if await self._unit_active(unit):
                self._processes[name] = unit

    async def _is_user_running(self, name: str) -> bool:
        if name in self._processes:
            return True
        unit = self._unit_name(name)
        return await self._unit_active(unit)

    async def _get_active_count(self) -> int:
        count = 0
        for name in list(self._users):
            if await self._is_user_running(name):
                count += 1
        return count

    async def _get_user_uptime_async(self, name: str) -> str:
        user = self._users.get(name)
        if not user:
            return "offline"
        if not await self._is_user_running(name):
            return "offline"
        start = user.get("start_time", 0)
        if start == 0:
            return "n/a"
        elapsed = int(time.time() - start)
        d, rem = divmod(elapsed, 86400)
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

    def _xray_installed(self) -> bool:
        return (
            self._xray_path
            and os.path.isfile(self._xray_path)
            and os.access(self._xray_path, os.X_OK)
        )

    async def _detect_external_ip(self) -> str:
        for svc in [
            "https://api.ipify.org",
            "https://ifconfig.me/ip",
            "https://icanhazip.com",
        ]:
            for tool in [
                ["curl", "-4", "-s", "--max-time", "5", svc],
                ["wget", "-qO-", "--timeout=5", svc],
            ]:
                try:
                    p = await asyncio.create_subprocess_exec(
                        *tool,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE,
                    )
                    out, _ = await p.communicate()
                    if p.returncode == 0:
                        ip = out.decode().strip()
                        try:
                            ipaddress.IPv4Address(ip)
                            return ip
                        except ValueError:
                            continue
                except FileNotFoundError:
                    continue
                except Exception:
                    continue
        return ""

    def _gh_token(self) -> str:
        return self._db.get("XR", "gh_token", "")

    async def _gh_get_releases(self) -> List[Dict]:
        gh_token = self._gh_token()
        curl_cmd = ["curl", "-sL", "--max-time", "15"]
        extra, cfg = _curl_header_config(gh_token, self._tmp)
        curl_cmd += extra
        curl_cmd.append("https://api.github.com/repos/XTLS/Xray-core/releases")

        try:
            p = await asyncio.create_subprocess_exec(
                *curl_cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            out, _ = await p.communicate()
        finally:
            _drop_curl_config(cfg)

        if p.returncode != 0:
            return []

        try:
            data = json.loads(out.decode())
            if isinstance(data, list):
                return data[:5]
        except ValueError:
            pass

        return []

    async def _gh_device_flow(self, call: InlineCall):
        token = self._gh_token()
        if token:
            await self._edit_rich(
                call,
                self.strings["gh_auth_already"],
                reply_markup=[[
                    {"text": self.strings["btn_gh_revoke"], "callback": self._cb_gh_revoke, "style": "danger"},
                    {"text": self.strings["btn_back"], "callback": self._cb_setup_menu, "style": "primary"},
                ]]
            )
            return

        await self._edit_rich(call, self.strings["fetching"], reply_markup=[])
        client_id = "178c6fc778ccc68e1d6a"

        p = await asyncio.create_subprocess_exec(
            "curl", "-sX", "POST",
            "https://github.com/login/device/code",
            "-H", "Accept: application/json",
            "-H", "Content-Type: application/x-www-form-urlencoded",
            "-d", f"client_id={client_id}&scope=repo",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        out, err = await p.communicate()

        if p.returncode != 0:
            await self._edit_rich(
                call,
                self.strings["gh_auth_fail"].format(error=escape_attribute(f"curl error: {err.decode(errors='replace')[:200]}")),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_setup_menu, "style": "primary"}]]
            )
            return

        try:
            data = json.loads(out.decode())
        except Exception as e:
            await self._edit_rich(
                call,
                self.strings["gh_auth_fail"].format(error=escape_attribute(f"JSON parse error: {str(e)[:200]}")),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_setup_menu, "style": "primary"}]]
            )
            return

        if "error" in data:
            await self._edit_rich(
                call,
                self.strings["gh_auth_fail"].format(error=escape_attribute(str(data["error"])[:200])),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_setup_menu, "style": "primary"}]]
            )
            return

        device_code = data.get("device_code")
        user_code = data.get("user_code")
        verification_uri = data.get("verification_uri", "https://github.com/login/device")
        interval = int(data.get("interval", 5))
        expires_in = int(data.get("expires_in", 900))

        if not device_code or not user_code:
            await self._edit_rich(
                call,
                self.strings["gh_auth_fail"].format(error="Missing device_code or user_code"),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_setup_menu, "style": "primary"}]]
            )
            return

        await self._edit_rich(
            call,
            self.strings["gh_auth_pending"].format(url=verification_uri, code=user_code),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_setup_menu, "style": "primary"}]]
        )

        deadline = time.time() + expires_in
        while time.time() < deadline:
            await asyncio.sleep(interval)

            p = await asyncio.create_subprocess_exec(
                "curl", "-sX", "POST",
                "https://github.com/login/oauth/access_token",
                "-H", "Accept: application/json",
                "-H", "Content-Type: application/x-www-form-urlencoded",
                "-d", f"client_id={client_id}&device_code={device_code}&grant_type=urn:ietf:params:oauth:grant-type:device_code",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            out, _ = await p.communicate()

            try:
                resp = json.loads(out.decode())
            except Exception:
                continue

            err = resp.get("error")
            if err == "authorization_pending":
                continue
            if err == "slow_down":
                interval += 5
                continue
            if err in ("expired_token", "access_denied"):
                break

            access_token = resp.get("access_token")
            if access_token:
                self._db.set("XR", "gh_token", access_token)
                await self._edit_rich(
                    call,
                    self.strings["gh_auth_done"],
                    reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_setup_menu, "style": "primary"}]]
                )
                return

        await self._edit_rich(
            call,
            self.strings["gh_auth_fail"].format(error="Expired or denied"),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_setup_menu, "style": "primary"}]]
        )

    async def _cb_gh_revoke(self, call: InlineCall):
        self._db.set("XR", "gh_token", "")
        await self._cb_setup_menu(call)

    async def _install_xray(self, tag: str) -> Tuple[bool, str]:
        reason = _guard_reason()
        if reason:
            return False, reason
        if not re.fullmatch(r"v[0-9]{1,4}\.[0-9]{1,3}\.[0-9]{1,3}", tag):
            return False, "Invalid release tag"
        if _core_too_old(tag):
            return False, (
                f"Refused: {tag} is below {XRAY_MIN_TAG}, it opens MPTCP listeners "
                f"and allows a remote root through {XRAY_MIN_ADVISORY}, install {XRAY_MIN_TAG}"
            )
        async with self._install_lock:
            return await self._install_release(tag)

    async def _install_release(self, tag: str) -> Tuple[bool, str]:
        arch = platform.machine().lower()
        arch_map = {
            "x86_64": "64",
            "amd64": "64",
            "aarch64": "arm64-v8a",
            "arm64": "arm64-v8a",
        }
        go_arch = arch_map.get(arch)
        if not go_arch:
            return False, f"Unsupported arch: {arch}"

        try:
            tmp = None
            gh_token = self._gh_token()
            curl_cmd = ["curl", "-sL", "--max-time", "15"]
            extra, cfg = _curl_header_config(gh_token, self._tmp)
            curl_cmd += extra
            curl_cmd.append(f"https://api.github.com/repos/XTLS/Xray-core/releases/tags/{tag}")

            try:
                p = await asyncio.create_subprocess_exec(
                    *curl_cmd,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                out, _ = await p.communicate()
            finally:
                _drop_curl_config(cfg)
            if p.returncode != 0:
                return False, "GitHub API failed"

            raw = out.decode()
            try:
                data = json.loads(raw)
            except json.JSONDecodeError:
                return False, f"GitHub API bad response: {raw[:200]}"

            if "message" in data:
                return False, f"GitHub API: {data['message']}"

            if data.get("tag_name") != tag or data.get("draft"):
                return False, "Unexpected release metadata"
            filename = f"Xray-linux-{go_arch}.zip"
            asset = next((item for item in data.get("assets", []) if item.get("name") == filename), None)
            if not asset:
                return False, f"Missing {filename}"
            download_url = asset.get("browser_download_url")
            if download_url != f"https://github.com/XTLS/Xray-core/releases/download/{tag}/{filename}":
                return False, "Unexpected release URL"
            expected = XRAY_CORE_SHA256.get(go_arch) if tag == XRAY_MIN_TAG else None
            if not expected:
                digest = asset.get("digest") or ""
                if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
                    return False, "Missing release SHA-256"
                expected = digest[7:]

            tmp = tempfile.mkdtemp(prefix="install-", dir=self._root)
            dl = os.path.join(tmp, "xray.zip")
            p = await asyncio.create_subprocess_exec(
                "curl", "-fsSL", "--proto", "=https", "--max-time", "120", "-o", dl, download_url,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            await p.communicate()

            if p.returncode or not os.path.exists(dl):
                return False, "Download failed"

            got = await asyncio.to_thread(_sha256_file, dl)
            if got != expected:
                return False, f"Digest mismatch for arch={go_arch}: {got}"

            def unpack():
                with zipfile.ZipFile(dl) as archive:
                    return archive.extract("xray", tmp)

            binary = await asyncio.to_thread(unpack)
            os.chmod(binary, 0o755)
            proc = await asyncio.create_subprocess_exec(
                binary, "version", stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
            )
            version_out, _ = await proc.communicate()
            version = version_out.decode(errors="replace").partition("\n")[0][:80]
            if proc.returncode or _version_tuple(version) != _version_tuple(tag):
                return False, "Unexpected Xray binary version"
            os.replace(binary, self._xray_path)
            return True, version

        except Exception as e:
            return False, str(e)
        finally:
            if tmp and os.path.exists(tmp):
                shutil.rmtree(tmp, ignore_errors=True)

    async def _get_version(self, binary: str = "xray") -> str:
        path = self._xray_path
        if not self._xray_installed():
            return "not installed"
        try:
            p = await asyncio.create_subprocess_exec(
                path, "version",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            out, err = await p.communicate()
            text = out.decode(errors="replace").strip() or err.decode(errors="replace").strip()
            return text.split("\n")[0][:80] if text else "unknown"
        except Exception:
            return "unknown"

    async def _generate_vless_encryption(self) -> Tuple[Optional[str], Optional[str]]:
        if not self._xray_installed():
            return None, None
        try:
            p = await asyncio.create_subprocess_exec(
                self._xray_path, "vlessenc",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            out, _ = await p.communicate()
            if p.returncode != 0:
                return None, None
            txt = out.decode(errors="replace")
            decs = re.findall(r'"decryption"\s*:\s*"([^"]+)"', txt)
            encs = re.findall(r'"encryption"\s*:\s*"([^"]+)"', txt)
            if decs and encs and len(decs) == len(encs):
                return decs[-1], encs[-1]
            if decs and encs:
                return decs[0], encs[0]
            pairs = re.findall(r'"decryption":\s*"([^"]+)"\s*\n"encryption":\s*"([^"]+)"', txt)
            if len(pairs) >= 2:
                return pairs[-1]
            return pairs[0] if pairs else (None, None)
        except Exception:
            return None, None

    async def _generate_x25519(self) -> Tuple[Optional[str], Optional[str]]:
        if not self._xray_installed():
            return None, None
        try:
            p = await asyncio.create_subprocess_exec(
                self._xray_path, "x25519",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            out, _ = await p.communicate()
            text = out.decode().strip()

            private_key = None
            public_key = None

            for line in text.split("\n"):
                stripped = line.strip()
                lower = stripped.lower()
                if "private" in lower and ":" in lower:
                    private_key = stripped.split(":", 1)[1].strip()
                elif "public" in lower and ":" in lower:
                    public_key = stripped.split(":", 1)[1].strip()

            return private_key, public_key
        except (OSError, ValueError):
            return None, None

    def _generate_short_id(self) -> str:
        return os.urandom(8).hex()[:16]

    async def _get_next_port(self) -> int:
        used_ports = {u["port"] for u in self._users.values()} | {u["backend_port"] for u in self._users.values() if u.get("backend_port")}
        port = BASE_PORT

        if await self._check_port_available(port) and port not in used_ports:
            return port

        for _ in range(100):
            port = random.randint(BASE_PORT, 50000)
            if port not in used_ports and await self._check_port_available(port):
                return port

        raise RuntimeError("No available port")

    @staticmethod
    def _ss_local_ports(output: str):
        ports = set()
        for line in output.splitlines():
            parts = line.split()
            if len(parts) < 5:
                continue
            local = parts[4] if parts[0].lower() in ("tcp", "udp") else parts[3]
            if ":" not in local:
                continue
            try:
                ports.add(int(local.rsplit(":", 1)[1].rstrip("]").lstrip("[")))
            except ValueError:
                continue
        return ports

    async def _check_port_available(self, port: int) -> bool:
        try:
            p = await asyncio.create_subprocess_exec(
                "ss", "-tulnH",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            out, _ = await p.communicate()
            return port not in self._ss_local_ports(out.decode())
        except Exception:
            return True

    async def _port_listening_tcp(self, port: int) -> bool:
        try:
            p = await asyncio.create_subprocess_exec(
                "ss", "-tlnH",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            out, _ = await p.communicate()
            return port in self._ss_local_ports(out.decode())
        except Exception:
            return False

    def _get_perf(self, user: Dict) -> Dict:
        perf = dict(PERF_DEFAULTS)
        stored = user.get("perf")
        if not isinstance(stored, dict):
            return perf
        for key, value in stored.items():
            if key in PERF_INT_LIMITS:
                value = self._validate_perf_int(key, value)
            elif key in PERF_RANGE_KEYS:
                value = self._validate_perf_range(key, value)
            elif key in PERF_BOOL_KEYS:
                if not isinstance(value, bool):
                    continue
            elif key not in PERF_CHOICES or value not in PERF_CHOICES[key]:
                continue
            if value is not None:
                perf[key] = value
        return perf

    def _apply_perf(self, config: Dict, user: Dict) -> None:
        perf = self._get_perf(user)
        inbound = config["inbounds"][0]
        sockopt = {}
        if perf["tcp_fastopen"]:
            sockopt["tcpFastOpen"] = True
        if perf["tcp_keepalive_interval"]:
            sockopt["tcpKeepAliveInterval"] = int(perf["tcp_keepalive_interval"])
        if perf["tcp_congestion"]:
            sockopt["tcpCongestion"] = perf["tcp_congestion"]
        if sockopt:
            stream = inbound.setdefault("streamSettings", {})
            stream["sockopt"] = sockopt
        level = {field: perf[key] for key, field in POLICY_FIELDS.items() if perf[key] != PERF_DEFAULTS[key]}
        if level:
            config["policy"] = {"levels": {"0": level}}
        ds = perf["domain_strategy"]
        if user.get("proxy") is not None:
            server = self._proxy_server(user["proxy"])
            config["outbounds"][0] = {"protocol": "socks", "tag": "proxy", "settings": server}
        elif ds and ds != PERF_DEFAULTS["domain_strategy"]:
            config["outbounds"][0]["settings"] = {"domainStrategy": ds}
        if user["transport"] == "xhttp":
            xhttp_settings = inbound["streamSettings"]["xhttpSettings"]
            padding = str(user.get("padding", "100-1000") or "").strip()
            if padding and padding != "100-1000":
                xhttp_settings["xPaddingBytes"] = padding
            if perf["xhttp_mode"] != PERF_DEFAULTS["xhttp_mode"]:
                xhttp_settings["mode"] = perf["xhttp_mode"]
            extra = {field: perf[key] for key, field in XHTTP_FIELDS.items() if perf[key] != PERF_DEFAULTS[key]}
            if extra:
                xhttp_settings["extra"] = extra

    def _validate_perf_int(self, key: str, raw: str):
        limits = PERF_INT_LIMITS.get(key)
        if limits is None:
            return None
        try:
            value = int(str(raw).strip())
        except (TypeError, ValueError):
            return None
        low, high = limits
        if not low <= value <= high:
            return None
        return value

    @staticmethod
    def _proxy_host(value):
        value = value.strip()
        if "%" in value:
            raise ValueError
        if value.startswith("[") and value.endswith("]"):
            return str(ipaddress.IPv6Address(value[1:-1]))
        try:
            return str(ipaddress.ip_address(value))
        except ValueError:
            host = value.removesuffix(".").encode("idna").decode("ascii").lower()
            labels = host.split(".")
            if len(host) > 253 or labels[-1].isdigit() or any(
                not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
                for label in labels
            ):
                raise ValueError
            return host

    @staticmethod
    def _proxy_port(value):
        value = str(value).strip()
        if not re.fullmatch("[0-9]{1,5}", value) or not 1 <= int(value) <= 65535:
            raise ValueError
        return int(value)

    @staticmethod
    def _credential(value):
        if not isinstance(value, str) or not 1 <= len(value.encode()) <= 255 or not value.isprintable():
            raise ValueError
        return value

    def _proxy_server(self, proxy):
        server = {"address": self._proxy_host(proxy["address"]), "port": self._proxy_port(proxy["port"])}
        if "user" in proxy or "pass" in proxy:
            server["user"] = self._credential(proxy["user"])
            server["pass"] = self._credential(proxy["pass"])
        return server

    async def _probe_proxy(self, proxy):
        server = self._proxy_server(proxy)
        reader, writer = await asyncio.open_connection(server["address"], server["port"])
        try:
            method = 2 if "user" in server else 0
            writer.write(bytes([5, 1, method]))
            await writer.drain()
            if await reader.readexactly(2) != bytes([5, method]):
                return False
            if method:
                login, password = proxy["user"].encode(), proxy["pass"].encode()
                writer.write(bytes([1, len(login)]) + login + bytes([len(password)]) + password)
                await writer.drain()
                if await reader.readexactly(2) != bytes([1, 0]):
                    return False
            host = b"api.ipify.org"
            writer.write(bytes([5, 1, 0, 3, len(host)]) + host + (443).to_bytes(2, "big"))
            await writer.drain()
            reply = await reader.readexactly(4)
            if reply[:3] != bytes([5, 0, 0]):
                return False
            size = (await reader.readexactly(1))[0] if reply[3] == 3 else {1: 4, 4: 16}.get(reply[3])
            if not size:
                return False
            await reader.readexactly(size + 2)
            return True
        finally:
            writer.close()
            await writer.wait_closed()

    async def _cb_network(self, call, name, error=False):
        user = self._users.get(name)
        if not user:
            return await self._settings_error(call, name, "missing_user")
        active = user.get("proxy") is not None
        text = f"<b>{self.strings['network']}</b> · <code>{_escape(name)}</code>"
        if error:
            text += f"<blockquote>{self.strings['proxy_failed']}</blockquote>"
        rows = [[]]
        for enabled, key, callback in ((False, "direct", self._cb_direct), (True, "proxy", self._cb_proxy_step)):
            rows[0].append({"text": self.strings[key], "callback": callback, "args": (name,),
                          "style": "success" if active == enabled else "primary"})
        rows.append([{"text": self.strings["btn_back"], "callback": self._cb_user_settings, "args": (name,)}])
        await self._edit_rich(call, text, reply_markup=rows)

    async def _cb_direct(self, call, name):
        if await self._apply_settings(call, name, proxy=None):
            await self._cb_network(call, name)

    async def _cb_proxy_step(self, call, name, fields=(), invalid=False):
        key = ("proxy_host", "proxy_port", "proxy_login", "proxy_password")[len(fields)]
        prompt = self.strings[key]
        text = f"<b>SOCKS5 · {len(fields) + 1}/4</b> · <code>{_escape(name)}</code><blockquote>{prompt}</blockquote>"
        if invalid:
            text += self.strings["invalid_entry"]
        rows = [[{"text": prompt, "input": prompt, "handler": self._cb_proxy_input,
                  "args": (name, fields), "style": "primary"}]]
        if len(fields) == 2:
            rows.append([{"text": "Skip", "callback": self._cb_proxy_save, "args": (name, fields)}])
        back = self._cb_proxy_step if fields else self._cb_network
        rows.append([{"text": self.strings["btn_back"], "callback": back,
                      "args": (name, fields[:-1]) if fields else (name,)}])
        await self._edit_rich(call, text, reply_markup=rows)

    async def _cb_proxy_input(self, call, value, name, fields):
        try:
            parse = (self._proxy_host, self._proxy_port, self._credential, self._credential)[len(fields)]
            updated = (*fields, parse(value))
        except (ValueError, UnicodeError):
            return await self._cb_proxy_step(call, name, fields, True)
        if len(updated) == 4:
            return await self._cb_proxy_save(call, name, updated)
        await self._cb_proxy_step(call, name, updated)

    async def _cb_proxy_save(self, call, name, fields):
        proxy = dict(zip(("address", "port", "user", "pass"), fields))
        await self._edit_rich(call, self.strings["proxy_check"], reply_markup=[])
        try:
            ok = await asyncio.wait_for(self._probe_proxy(proxy), timeout=10)
        except (OSError, EOFError, ValueError, asyncio.TimeoutError):
            ok = False
        if not ok:
            return await self._cb_network(call, name, True)
        if await self._apply_settings(call, name, proxy=proxy):
            await self._cb_network(call, name)

    def _build_config(self, user: Dict) -> Dict:
        transport = user["transport"]

        if transport == "socks5":
            behind_gate = bool(user.get("fw_enabled"))
            socks_config = {
                "log": {
                    "loglevel": "warning",
                    "access": os.path.join(self._root, "users", user["name"], "access.log"),
                    "error": os.path.join(self._root, "users", user["name"], "error.log"),
                },
                "inbounds": [{
                    "listen": "127.0.0.1" if behind_gate else "0.0.0.0",
                    "port": (user.get("backend_port") or user["port"]) if behind_gate else user["port"],
                    "protocol": "socks",
                    "settings": (
                        {"auth": "noauth", "udp": False}
                        if behind_gate
                        else {
                            "auth": "password",
                            "accounts": [{
                                "user": user.get("socks_user", ""),
                                "pass": user.get("socks_pass", ""),
                            }],
                            "udp": True,
                        }
                    ),
                    "sniffing": {
                        "enabled": False,
                        "destOverride": ["http", "tls", "quic", "fakedns"],
                        "metadataOnly": False,
                        "routeOnly": False,
                    },
                }],
                "outbounds": [
                    {"protocol": "freedom", "tag": "direct"},
                ],
            }
            self._apply_perf(socks_config, user)
            return socks_config

        reality = {
            "show": False,
            "target": user.get("dest", "www.cloudflare.com:443"),
            "xver": 0,
            "serverNames": [user.get("sni", "www.cloudflare.com")],
            "privateKey": user["private_key"],
            "shortIds": [user["short_id"]],
        }
        config = {
            "log": {
                "loglevel": "warning",
                "access": os.path.join(self._root, "users", user["name"], "access.log"),
                "error": os.path.join(self._root, "users", user["name"], "error.log"),
            },
            "inbounds": [{
                "listen": "0.0.0.0",
                "port": user["port"],
                "protocol": "vless",
                "settings": {
                    "clients": [{
                        "id": user["uuid"],
                    }],
                    "decryption": user.get("vless_decryption", "none"),
                },
                "sniffing": {
                    "enabled": False,
                    "destOverride": ["http", "tls", "quic", "fakedns"],
                    "metadataOnly": False,
                    "routeOnly": False,
                },
            }],
            "outbounds": [
                {"protocol": "freedom", "tag": "direct"},
            ],
        }

        if transport == "xhttp":
            config["inbounds"][0]["streamSettings"] = {
                "network": "xhttp",
                "security": "reality",
                "xhttpSettings": {
                    "path": user.get("path", "/xhttps"),
                },
                "realitySettings": reality,
            }
        else:
            if user.get("vless_decryption", "none") == "none":
                config["inbounds"][0]["settings"]["clients"][0]["flow"] = "xtls-rprx-vision"
            config["inbounds"][0]["streamSettings"] = {
                "network": "tcp",
                "security": "reality",
                "tcpSettings": {
                    "acceptProxyProtocol": False,
                    "header": {"type": "none"},
                },
                "realitySettings": reality,
            }

        self._apply_perf(config, user)
        return config

    def _build_vless_link(self, user: Dict) -> str:
        name = user["name"]
        uuid_str = user["uuid"]
        ip = self._external_ip
        port = user["port"]
        transport = user["transport"]
        public_key = user["public_key"]
        short_id = user["short_id"]
        fp = user.get("fingerprint", "firefox")

        if transport == "xhttp":
            sni = user.get("sni", "www.cloudflare.com")
            path = user.get("path", "/xhttps")

            query = {
                "type": "xhttp",
                "encryption": user.get("vless_encryption", "none"),
                "security": "reality",
                "path": path,
                "pbk": public_key,
                "fp": fp,
                "sni": sni,
                "sid": short_id,
                "spx": "/",
            }
            perf = self._get_perf(user)
            if perf["xhttp_mode"] != PERF_DEFAULTS["xhttp_mode"]:
                query["mode"] = perf["xhttp_mode"]
            params = urllib.parse.urlencode(query)
            return f"vless://{uuid_str}@{ip}:{port}?{params}#{urllib.parse.quote(name, safe='')}"
        else:
            sni = user.get("sni", "www.cloudflare.com")
            params = {
                "type": "tcp",
                "encryption": user.get("vless_encryption", "none"),
                "security": "reality",
                "pbk": public_key,
                "fp": fp,
                "sni": sni,
                "sid": short_id,
                "spx": "/",
            }
            if user.get("vless_decryption", "none") == "none":
                params["flow"] = "xtls-rprx-vision"
            return f"vless://{uuid_str}@{ip}:{port}?{urllib.parse.urlencode(params)}#{urllib.parse.quote(name, safe='')}"

    async def _start_user(self, name: str) -> Tuple[bool, str]:
        if _guard_reason():
            return False, "refused: root or container detected"
        async with self._unit_locks.setdefault(name, asyncio.Lock()):
            if self._closing:
                return False, "closing"
            return await self._start_user_impl(name)

    async def _start_user_impl(self, name: str) -> Tuple[bool, str]:
        unit = self._unit_name(name)
        if name in self._processes or await self._unit_active(unit):
            return False, "already_running"

        user = self._users.get(name)
        if not user:
            return False, "user_not_found"

        if not self._xray_installed():
            return False, "xray_not_installed"

        if user["transport"] == "socks5" and user.get("fw_enabled") and user.get("backend_port") in (None, 0, user["port"]):
            user["backend_port"] = await self._get_next_port()
            self._save_users()

        port_ok = await self._check_port_available(user["port"])
        if port_ok and user["transport"] == "socks5" and user.get("fw_enabled"):
            port_ok = await self._check_port_available(user["backend_port"])
        if not port_ok:
            await self._reattach_processes()
            if name in self._processes:
                return True, ""
            return False, f"port_busy_{user['port']}"

        user_dir = os.path.join(self._root, "users", name)
        os.makedirs(user_dir, exist_ok=True)

        config = self._build_config(user)
        config_path = os.path.join(user_dir, "config.json")
        _write_private(config_path, json.dumps(config, indent=2))

        try:
            start_log = os.path.join(user_dir, "start.log")
            self._write_unit(unit, f"XRay VPN user {name}", [self._xray_path, "run", "-config", config_path], start_log, user)
            ok, output = await self._start_unit(unit)
            if not ok:
                return False, output
            await asyncio.sleep(1)
            if not await self._unit_active(unit):
                tail = ""
                for path in (os.path.join(user_dir, "error.log"), start_log):
                    if os.path.exists(path):
                        with open(path, "rb") as f:
                            f.seek(max(0, os.path.getsize(path) - 2048))
                            tail = f.read().decode(errors="replace").strip()
                        if tail:
                            break
                return False, tail or "startup_failed"

            if user["transport"] == "socks5" and user.get("fw_enabled"):
                ok, error = await self._start_gate(name, user_dir)
                if not ok:
                    await self._stop_unit(self._unit_name(name, "gate"))
                    await self._stop_unit(unit)
                    return False, error

            self._processes[name] = unit
            user["start_time"] = time.time()
            user.pop("restart_required", None)
            self._save_users()
            await self._send_log(
                self.strings["log_user_started"].format(**self._log_user_data(user)),
                name=name
            )

            return True, ""

        except Exception as e:
            return False, str(e)

    async def _stop_user(self, name: str, reason: str = "manual") -> bool:
        async with self._unit_locks.setdefault(name, asyncio.Lock()):
            return await self._stop_user_impl(name, reason)

    async def _stop_user_impl(self, name: str, reason: str) -> bool:
        unit = self._unit_name(name)
        if name not in self._processes and not await self._unit_active(unit):
            return False
        gate = self._unit_name(name, "gate")
        if not await self._stop_unit(unit) and await self._unit_active(unit):
            return False
        if not await self._stop_unit(gate) and await self._unit_active(gate):
            return False
        self._processes.pop(name, None)

        if name in self._users:
            self._users[name]["start_time"] = 0
            self._save_users()
            user = self._users[name]
            await self._send_log(
                self.strings["log_user_stopped"].format(
                    **self._log_user_data(user),
                    reason=_escape(reason),
                ),
                name=name
            )

        return True

    async def _get_active_connections(self, port: int) -> int:
        try:
            proc = await asyncio.create_subprocess_exec(
                "ss", "-Htn", "state", "established", f"sport = :{port}",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
            )
            try:
                stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=5)
            except asyncio.TimeoutError:
                proc.kill()
                await proc.wait()
                return 0
            if proc.returncode != 0:
                return 0

            unique_ips = set()
            for line in stdout.decode(errors="replace").strip().splitlines():
                parts = line.split()
                if len(parts) < 2:
                    continue
                peer = parts[-1]
                if peer.startswith("["):
                    ip = peer[1:].split("]", 1)[0]
                else:
                    ip = peer.rsplit(":", 1)[0]
                try:
                    addr = ipaddress.ip_address(ip)
                    if not addr.is_loopback and not addr.is_link_local:
                        unique_ips.add(addr.compressed)
                except ValueError:
                    continue

            return len(unique_ips)
        except OSError:
            return 0

    async def _refresh_unit_states(self):
        tracked = self._processes.copy()
        if not tracked:
            return
        ok, output = await self._systemctl("show", "--property=Id,ActiveState", *tracked.values())
        if not ok:
            return
        stopped = set()
        for block in output.split("\n\n"):
            fields = dict(line.split("=", 1) for line in block.splitlines() if "=" in line)
            if fields.get("ActiveState") in ("failed", "inactive"):
                stopped.add(fields.get("Id"))
        for name, unit in tracked.items():
            if unit not in stopped or self._closing:
                continue
            async with self._unit_locks.setdefault(name, asyncio.Lock()):
                if self._processes.get(name) != unit:
                    continue
                ok, state = await self._systemctl("show", "--property=ActiveState", "--value", unit)
                if not ok or state not in ("failed", "inactive"):
                    continue
                user = self._users.get(name, {})
                if user.get("transport") == "socks5" and user.get("fw_enabled"):
                    await self._stop_unit(self._unit_name(name, "gate"))
                self._processes.pop(name, None)
                logger.warning("[XR] %s is %s", unit, state)

    async def _monitor_cycle(self):
        await self._refresh_unit_states()
        for name in self._users:
            self._trim_user_logs(name)

        for name in list(self._processes):
            user = self._users.get(name)
            if not user:
                continue

            limit = user.get("device_limit", 0)
            if limit == 0:
                continue

            active = await self._get_active_connections(user["port"])

            if active > limit:
                user["autostart"] = False
                self._save_users()
                await self._stop_user(name, self.strings["log_reason_limit"])
                await self._send_log(
                    self.strings["log_device_limit"].format(
                        **self._log_user_data(user),
                        limit=limit,
                        active=active,
                    ),
                    name=name
                )

        for name, user in list(self._processes.items()):
            if self._closing:
                return
            u = self._users.get(name)
            if u and u.get("transport") == "socks5":
                await self._ship_socks_events(name, u)

        if self._closing or not self._xray_installed():
            return

        for name, user in list(self._users.items()):
            if self._closing:
                return
            if not user.get("autostart"):
                continue
            if name in self._processes:
                continue

            await self._start_user(name)

    async def _ship_socks_events(self, name: str, user: Dict) -> None:
        if self._closing or not self._logger_topic or not self._asset_channel:
            return
        base = os.path.join(self._root, "users", name)
        sources = [(os.path.join(base, "access.log"), False)]
        if user.get("fw_enabled"):
            sources.append((os.path.join(base, "daemon.log"), True))
        now = time.time()
        for path, gate in sources:
            if not os.path.exists(path):
                continue
            key = f"{name}:{os.path.basename(path)}"
            size = os.path.getsize(path)
            pos = self._event_offsets.get(key)
            if pos is None or pos > size:
                self._event_offsets[key] = size
                continue
            try:
                with open(path, "r", errors="replace") as f:
                    f.seek(pos)
                    chunk = f.read(256 * 1024)
                self._event_offsets[key] = size
            except OSError:
                continue
            for line in chunk.splitlines():
                if gate:
                    m = re.match(r"gate (allow|block) (\S+)", line.strip())
                    if not m:
                        continue
                    ip = m.group(2)
                    if now - self._socks_seen.get(f"{name}:{ip}", 0) < SOCKS_EVENT_GAP:
                        continue
                    self._socks_seen[f"{name}:{ip}"] = now
                    text = self.strings["log_socks_gate"].format(
                        name=_escape(name), ip=_escape(ip),
                        action=self.strings["log_socks_allowed"] if m.group(1) == "allow" else self.strings["log_socks_blocked"],
                    )
                else:
                    m = re.search(r"from ([0-9A-Fa-f:.]+):\d+ accepted (\S+)", line)
                    if not m:
                        continue
                    ip, target = m.group(1), m.group(2)
                    if ip.startswith("127.") or ip == "::1":
                        continue
                    dedup = f"{name}:{ip}:{target}"
                    if now - self._socks_seen.get(dedup, 0) < SOCKS_EVENT_GAP:
                        continue
                    self._socks_seen[dedup] = now
                    text = self.strings["log_socks_conn"].format(
                        name=_escape(name), ip=_escape(ip), target=_escape(target),
                    )
                try:
                    await self._send_log(text, name=name)
                except Exception as e:
                    logger.warning("[XR] socks event was not logged: %s", e)
        if len(self._socks_seen) > 8192:
            cutoff = now - 3600
            self._socks_seen = {k: v for k, v in self._socks_seen.items() if v > cutoff}

    def _start_monitor(self):
        async def monitor_loop():
            while not self._closing:
                await asyncio.sleep(AUTOSTART_INTERVAL)
                if self._closing:
                    return
                try:
                    await self._monitor_cycle()
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.warning("[XR] monitor cycle failed: %s", e)

        if self._monitor_task:
            self._monitor_task.cancel()

        self._monitor_task = asyncio.create_task(monitor_loop())
        self._monitor_task.add_done_callback(self._monitor_done)

    @staticmethod
    def _monitor_done(task):
        if task.cancelled():
            return
        error = task.exception()
        if error is not None:
            logger.warning("[XR] the monitor loop stopped: %s", error)

    def _save_users(self):
        self._db.set("XR", "users", self._users)

    async def _cb_setup_menu(self, call: InlineCall):
        await self._edit_rich(call, self.strings["fetching"], reply_markup=[])
        xray_status = await self._get_version("xray") if self._xray_installed() else "Not installed"

        gh_token = self._gh_token()
        gh_status = "Authorized" if gh_token else "Not authorized"

        text = self.strings["setup_menu"].format(
            xray_status=xray_status,
            gh_status=gh_status,
        )
        if self._xray_installed() and _core_too_old(xray_status):
            text += "\n" + self.strings["core_old_warn"].format(
                version=_escape(xray_status),
                min=XRAY_MIN_TAG,
                advisory=XRAY_MIN_ADVISORY,
            )

        markup = []

        if self._xray_installed():
            markup.append([{
                "text": self.strings["btn_reinstall_xray"],
                "callback": self._cb_xray_install_menu,
                "style": "primary",
            }])
        else:
            markup.append([{
                "text": self.strings["btn_install_xray"],
                "callback": self._cb_xray_install_menu,
                "style": "primary",
            }])

        markup.append([{
            "text": self.strings["btn_gh_auth"],
            "callback": self._gh_device_flow,
            "style": "primary",
        }, {
            "text": self.strings["btn_back"],
            "callback": self._cb_main_menu,
            "style": "primary",
        }])

        await self._edit_rich(call, text, reply_markup=markup)

    async def _cb_xray_install_menu(self, call: InlineCall):
        await self._edit_rich(call, self.strings["collecting_versions"], reply_markup=[])

        current_version = await self._get_version("xray")

        text = self.strings["xray_install_menu"].format(current=current_version)
        if _core_too_old(current_version):
            text += "\n" + self.strings["core_old_warn"].format(
                version=_escape(current_version),
                min=XRAY_MIN_TAG,
                advisory=XRAY_MIN_ADVISORY,
            )

        releases = await self._gh_get_releases()

        markup = []

        hidden = 0
        for release in releases:
            tag = release.get("tag_name", "")
            if release.get("draft") or not re.fullmatch(r"v[0-9]{1,4}\.[0-9]{1,3}\.[0-9]{1,3}", tag):
                continue
            if _core_too_old(tag):
                hidden += 1
                continue

            markup.append([{
                "text": f"{tag}",
                "callback": self._cb_install_xray_version,
                "args": (tag,),
                "style": "primary",
            }])

        if not markup:
            if not releases:
                text += "\n" + self.strings["cf_no_releases"].format(version=XRAY_MIN_TAG)
            markup.append([{
                "text": XRAY_MIN_TAG,
                "callback": self._cb_install_xray_version,
                "args": (XRAY_MIN_TAG,),
                "style": "primary",
            }])

        if hidden:
            text += "\n" + self.strings["core_old_hidden"].format(
                count=hidden, min=XRAY_MIN_TAG, advisory=XRAY_MIN_ADVISORY
            )

        markup.append([{
            "text": self.strings["btn_back"],
            "callback": self._cb_setup_menu,
            "style": "primary",
        }])

        await self._edit_rich(call, text, reply_markup=markup)

    async def _cb_install_xray_version(self, call: InlineCall, tag: str):
        await self._edit_rich(
            call,
            self.strings["xray_installing"].format(version=tag),
            reply_markup=[]
        )

        ok, result = await self._install_xray(tag)

        if ok:
            text = self.strings["setup_done"].format(version=_escape(result))
        else:
            text = self.strings["setup_fail"].format(error=_escape(result[:200]))

        await self._edit_rich(
            call,
            text,
            reply_markup=[[{
                "text": self.strings["btn_back"],
                "callback": self._cb_setup_menu,
                "style": "primary",
            }]]
        )

    async def _cb_users_menu(self, call: InlineCall):
        await self._edit_rich(call, self.strings["fetching"], reply_markup=[])
        await self._reattach_processes()
        total = len(self._users)
        active = await self._get_active_count()

        text = self.strings["users_menu"].format(
            total=total,
            active=active,
        )

        markup = []

        for name, user in self._users.items():
            is_run = await self._is_user_running(name)
            status = self.strings["status_online"] if is_run else self.strings["status_offline"]
            markup.append([{
                "text": self.strings["user_item"].format(
                    status=status,
                    name=name,
                    port=user["port"],
                ),
                "callback": self._cb_user_menu,
                "args": (name,),
                "style": "primary",
            }])

        markup.append([{
            "text": self.strings["btn_add_user"],
            "callback": self._cb_add_user_name,
            "style": "primary",
        }])

        markup.append([{
            "text": self.strings["btn_back"],
            "callback": self._cb_main_menu,
            "style": "primary",
        }])

        await self._edit_rich(call, text, reply_markup=markup)

    async def _cb_main_menu(self, call: InlineCall, loading=True):
        if loading:
            await self._edit_rich(call, self.strings["fetching"], reply_markup=[])
        await self._reattach_processes()
        total = len(self._users)
        active = await self._get_active_count()
        version = await self._get_version("xray")

        text = self.strings["main_menu"].format(
            total=total,
            active=active,
            version=version,
        )

        markup = [[
            {"text": self.strings["btn_users"], "callback": self._cb_users_menu, "style": "primary"},
            {"text": self.strings["btn_setup"], "callback": self._cb_setup_menu, "style": "primary"},
            {"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"},
        ]]

        await self._edit_rich(call, text, reply_markup=markup)

    async def _cb_user_menu(self, call: InlineCall, name: str):
        await self._edit_rich(call, self.strings["loading"], reply_markup=[])

        user = self._users.get(name)
        if not user:
            await call.answer(self.strings["missing_user"], show_alert=True)
            return

        await self._reattach_processes()
        is_running = await self._is_user_running(name)
        status = self.strings["status_online"] if is_running else self.strings["status_offline"]
        transport = user["transport"].upper()
        limit = user.get("device_limit", 0)
        limit_text = "Unlimited" if limit == 0 else str(limit)

        active = 0
        if is_running:
            active = await self._get_active_connections(user["port"])

        uptime = await self._get_user_uptime_async(name)
        autostart = user.get("autostart", False)
        autostart_text = self.strings["btn_autostart_on"].split(":")[1].strip() if autostart else self.strings["btn_autostart_off"].split(":")[1].strip()

        text = self.strings["user_menu"].format(
            name=_escape(name),
            status=status,
            transport=transport,
            port=user["port"],
            autostart=autostart_text,
            limit=limit_text,
            active=active if is_running else "n/a",
            uptime=uptime,
        )

        markup = []

        if is_running:
            markup.append([
                {"text": self.strings["btn_stop"], "callback": self._cb_stop_user, "args": (name,), "style": "danger"},
                {"text": self.strings["btn_restart"], "callback": self._cb_restart_user, "args": (name,), "style": "primary"},
            ])
        else:
            markup.append([
                {"text": self.strings["btn_start"], "callback": self._cb_start_user, "args": (name,), "style": "primary"},
            ])

        markup.append([
            {
                "text": self.strings["btn_autostart_on"] if autostart else self.strings["btn_autostart_off"],
                "callback": self._cb_toggle_autostart,
                "args": (name,),
                "style": "success" if autostart else "danger",
            },
        ])

        markup.append([
            {"text": self.strings["btn_get_link"], "callback": self._cb_get_user_link, "args": (name,), "style": "primary"},
        ])

        markup.append([
            {"text": "Xray-core logs", "callback": self._cb_logs_menu, "args": (name, "xray"), "style": "primary"},
            {"text": "Daemon logs", "callback": self._cb_logs_menu, "args": (name, "daemon"), "style": "primary"},
        ])

        markup.append([
            {"text": self.strings["btn_settings"], "callback": self._cb_user_settings, "args": (name,), "style": "primary"},
        ])

        if user["transport"] == "socks5":
            markup.append([
                {"text": self.strings["btn_firewall"], "callback": self._cb_fw_menu, "args": (name,), "style": "primary"},
            ])

        markup.append([
            {"text": self.strings["btn_delete"], "callback": self._cb_delete_user, "args": (name,), "style": "danger"},
        ])

        markup.append([
            {"text": self.strings["btn_back"], "callback": self._cb_users_menu, "style": "primary"},
        ])

        await self._edit_rich(call, text, reply_markup=markup)

    async def _cb_toggle_autostart(self, call: InlineCall, name: str):
        user = self._users.get(name)
        if not user:
            await call.answer(self.strings["missing_user"], show_alert=True)
            return

        if not await self._apply_settings(call, name, autostart=not user.get("autostart", False)):
            return

        await self._cb_user_menu(call, name)

    async def _cb_start_user(self, call: InlineCall, name: str):
        await self._edit_rich(call, self.strings["loading"], reply_markup=[])

        ok, err = await self._start_user(name)

        if ok:
            text = self.strings["user_started"].format(name=_escape(name))
        elif "already_running" in err:
            text = self.strings["err_already_running"]
        elif "port_busy" in err:
            port = err.split("_")[-1]
            text = self.strings["err_port_busy"].format(port=port)
        else:
            text = self.strings["setup_fail"].format(error=_escape(err[:200]))

        await self._edit_rich(
            call,
            text,
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_user_menu, "args": (name,), "style": "primary"}]]
        )

    async def _cb_stop_user(self, call: InlineCall, name: str):
        await self._edit_rich(call, self.strings["loading"], reply_markup=[])

        ok = await self._stop_user(name)

        if ok:
            text = self.strings["user_stopped"].format(name=_escape(name))
        else:
            text = self.strings["err_not_running"]

        await self._edit_rich(
            call,
            text,
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_user_menu, "args": (name,), "style": "primary"}]]
        )

    async def _cb_restart_user(self, call: InlineCall, name: str):
        await self._edit_rich(call, self.strings["restarting"], reply_markup=[])

        async with self._unit_locks.setdefault(name, asyncio.Lock()):
            ok, err = await self._restart_locked(name)

        if ok:
            text = self.strings["user_started"].format(name=_escape(name))
        else:
            text = self.strings["setup_fail"].format(error=_escape(err[:200]))

        await self._edit_rich(
            call,
            text,
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_user_menu, "args": (name,), "style": "primary"}]]
        )

    async def _cb_delete_user(self, call: InlineCall, name: str):
        await self._edit_rich(call, self.strings["loading"], reply_markup=[])

        user = self._users.get(name)
        if not user:
            await call.answer(self.strings["missing_user"], show_alert=True)
            return

        await self._stop_user(name, self.strings["log_reason_manual"])
        for kind in ("xray", "site", "cf", "gate"):
            unit = self._unit_name(name, kind)
            await self._stop_unit(unit, disable=True)
            try:
                os.unlink(os.path.join(self._systemd_user_dir, unit))
            except OSError:
                pass
        await self._systemctl("daemon-reload")
        await self._send_log(
            self.strings["log_user_deleted"].format(**self._log_user_data(user)),
            name=name
        )

        user_dir = os.path.join(self._root, "users", name)
        if os.path.exists(user_dir):
            shutil.rmtree(user_dir, ignore_errors=True)

        del self._users[name]
        self._save_users()

        await self._edit_rich(
            call,
            self.strings["user_deleted"].format(name=_escape(name)),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_users_menu, "style": "primary"}]]
        )

    async def _cb_get_user_link(self, call: InlineCall, name: str):
        await self._edit_rich(call, self.strings["loading"], reply_markup=[])

        user = self._users.get(name)
        if not user:
            await call.answer(self.strings["missing_user"], show_alert=True)
            return

        if not self._external_ip:
            await self._edit_rich(
                call,
                self.strings["setup_fail"].format(error="Could not detect external IP"),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_user_menu, "args": (name,), "style": "primary"}]]
            )
            return

        if user["transport"] == "socks5":
            ip = self._external_ip
            port = user["port"]
            socks_user = user.get("socks_user", "")
            socks_pass = user.get("socks_pass", "")
            behind_gate = bool(user.get("fw_enabled"))
            proxy_url = f"socks5://{ip}:{port}" if behind_gate else f"socks5://{socks_user}:{socks_pass}@{ip}:{port}"

            proxies_text = (
                "proxies = {\n"
                f'    "http": "{proxy_url}",\n'
                f'    "https": "{proxy_url}",\n'
                "}\n"
            )

            tmp = open(_tmp_file(self._tmp, f"proxies_{name}.txt"), "x", encoding="utf-8")
            tmp.write(proxies_text)
            tmp.close()

            try:
                await self._send_file_to_call_chat(
                    call,
                    tmp.name,
                    force_document=True,
                )
            except Exception as e:
                logger.exception("[XR] send_file failed: %s", e)
                await self._edit_rich(
                    call,
                    self.strings["setup_fail"].format(error=f"Failed to send file: {e}"),
                    reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_user_menu, "args": (name,), "style": "primary"}]]
                )
                return
            finally:
                os.unlink(tmp.name)

            if behind_gate:
                ips_text = ", ".join(user.get("fw_ips") or []) or self.strings["fw_empty_hint"]
                await self._edit_rich(
                    call,
                    self.strings["socks5_sent_fw"].format(
                        name=_escape(name),
                        ip=ip,
                        port=port,
                        ips=_escape(ips_text),
                    ),
                    reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_user_menu, "args": (name,), "style": "primary"}]]
                )
                return
            await self._edit_rich(
                call,
                self.strings["socks5_sent"].format(
                    name=_escape(name),
                    ip=ip,
                    port=port,
                    user=_escape(socks_user),
                    **{"pass": _escape(socks_pass)},
                ),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_user_menu, "args": (name,), "style": "primary"}]]
            )
            return

        link = self._build_vless_link(user)

        tmp = open(_tmp_file(self._tmp, f"link_for_{name}.txt"), "x", encoding="utf-8")
        tmp.write(link)
        tmp.close()

        try:
            await self._send_file_to_call_chat(
                call,
                tmp.name,
                force_document=True,
            )
        except Exception as e:
            logger.exception("[XR] send_file failed: %s", e)
            await self._edit_rich(
                call,
                self.strings["setup_fail"].format(error=f"Failed to send file: {e}"),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_user_menu, "args": (name,), "style": "primary"}]]
            )
            return
        finally:
            os.unlink(tmp.name)

        await self._edit_rich(
            call,
            self.strings["link_sent"].format(name=_escape(name)),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_user_menu, "args": (name,), "style": "primary"}]],
        )

    async def _cb_logs_menu(self, call: InlineCall, name: str, kind: str):
        title = "Xray-core logs" if kind == "xray" else "Daemon logs"
        await self._edit_rich(
            call,
            f"<b>{title}: {_escape(name)}</b>\n<blockquote>Select an action.</blockquote>",
            reply_markup=[
                [
                    {"text": "Send logs", "callback": self._cb_get_user_logs, "args": (name, kind), "style": "primary"},
                    {"text": "Clear logs", "callback": self._cb_clear_user_logs, "args": (name, kind), "style": "danger"},
                ],
                [{"text": self.strings["btn_back"], "callback": self._cb_user_menu, "args": (name,), "style": "primary"}],
            ],
        )

    async def _cb_clear_user_logs(self, call: InlineCall, name: str, kind: str):
        user_dir = os.path.join(self._root, "users", name)
        paths = (["start.log", "error.log", "access.log"] if kind == "xray" else ["daemon.log"])
        for filename in paths:
            path = os.path.join(user_dir, filename)
            try:
                with open(path, "wb"):
                    pass
            except OSError:
                pass
        await self._cb_logs_menu(call, name, kind)

    def _make_upload_progress_cb(self, state: dict, label: str):
        def _cb(current: int, total: int):
            total_safe = total if total else current or 1
            state[label] = (current, total_safe)
        return _cb

    async def _upload_progress_render_loop(
        self,
        call: InlineCall,
        state: dict,
        labels: list,
        done_event: asyncio.Event,
        header: str,
    ):
        BAR_LEN = 12
        while not done_event.is_set():
            try:
                await asyncio.sleep(2)
                if done_event.is_set():
                    break
                parts = []
                for label in labels:
                    cur, tot = state.get(label, (0, 0))
                    cur_mb = cur / 1024 / 1024
                    tot_mb = tot / 1024 / 1024 if tot else cur_mb
                    pct = (cur / tot * 100) if tot > 0 else 0.0
                    filled = int(BAR_LEN * pct / 100)
                    bar = "\u2588" * filled + "\u2591" * (BAR_LEN - filled)
                    parts.append(
                        f"{bar}  {pct:.0f}%\n"
                        f"{cur_mb:.1f} / {tot_mb:.1f} MB"
                    )
                text = (
                    f"<b>{_escape(header)}</b>\n"
                    f"<blockquote>{''.join(parts)}</blockquote>"
                )
                try:
                    await self._edit_rich(call, text)
                except Exception:
                    pass
            except asyncio.CancelledError:
                break
            except Exception:
                pass

    async def _cb_get_user_logs(self, call: InlineCall, name: str, kind: str = "xray"):
        await self._edit_rich(call, self.strings["loading"], reply_markup=[])

        user_dir = os.path.join(self._root, "users", name)
        names = ["start.log", "error.log", "access.log"] if kind == "xray" else ["daemon.log"]
        chosen = [(os.path.join(user_dir, fn), fn) for fn in names
                  if os.path.exists(os.path.join(user_dir, fn))
                  and os.path.getsize(os.path.join(user_dir, fn)) > 0]

        if not chosen:
            await self._edit_rich(
                call,
                self.strings["setup_fail"].format(error="No logs found"),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_user_menu, "args": (name,), "style": "primary"}]]
            )
            return

        back_markup = [[{"text": self.strings["btn_back"], "callback": self._cb_user_menu, "args": (name,), "style": "primary"}]]

        labels = [label for _, label in chosen]
        paths = [p for p, _ in chosen]

        state = {}
        done_event = asyncio.Event()

        import zipfile
        if len(chosen) > 1:
            zip_path = os.path.join(user_dir, f"xray_logs_{name}.zip")
            with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zf:
                for fpath, label in chosen:
                    zf.write(fpath, arcname=label)

            shared_label = "xray_logs.zip"
            state[shared_label] = (0, 0)
            header = f"Uploading Xray-core logs for {_escape(name)}"
            render_labels = [shared_label]
            cb_label = shared_label
            send_paths = zip_path
            caption = f"<b>Xray-core logs:</b> <code>{_escape(name)}</code>"
        else:
            label = labels[0]
            state[label] = (0, 0)
            header = f"Uploading {label} for {_escape(name)}"
            render_labels = [label]
            cb_label = label
            send_paths = paths[0]
            caption = f"<b>{kind.title()} {label}:</b> <code>{_escape(name)}</code>"

        render_task = asyncio.create_task(
            self._upload_progress_render_loop(call, state, render_labels, done_event, header)
        )

        try:
            cb = self._make_upload_progress_cb(state, cb_label)
            await self._send_file_to_call_chat(
                call,
                send_paths,
                force_document=True,
                caption=caption,
                parse_mode="html",
                progress_callback=cb,
            )
        except Exception as e:
            logger.exception(f"[XR] album send_file failed: {e}")
            try:
                for fpath, _ in chosen:
                    await self._send_file_to_call_chat(
                        call,
                        fpath,
                        force_document=True,
                    )
                    await asyncio.sleep(0.3)
            except Exception as e2:
                logger.exception(f"[XR] fallback single send failed: {e2}")
        finally:
            done_event.set()
            render_task.cancel()
            try:
                await render_task
            except asyncio.CancelledError:
                pass

        await self._edit_rich(
            call,
            f"<b>Logs sent for {_escape(name)}</b>",
            reply_markup=back_markup,
        )

    async def _cb_user_settings(self, call: InlineCall, name: str):
        user = self._users.get(name)
        if not user:
            await call.answer(self.strings["missing_user"], show_alert=True)
            return

        is_socks5 = user["transport"] == "socks5"
        transport = self._transport_label(user["transport"])
        rows = []
        if not is_socks5:
            rows.append(self.strings["settings_row_sni"].format(value=_escape(user.get("sni", "www.cloudflare.com"))))
            rows.append(self.strings["settings_row_dest"].format(value=_escape(user.get("dest", "www.cloudflare.com:443"))))
            if user["transport"] == "xhttp":
                rows.append(self.strings["settings_row_path"].format(value=_escape(user.get("path", "/xhttps"))))
                rows.append(self.strings["settings_row_padding"].format(value=_escape(user.get("padding", "100-1000"))))
            rows.append(self.strings["settings_row_fp"].format(value=_escape(user.get("fingerprint", "firefox"))))
        encryption = user.get("encryption_mode", "none")
        restart = self.strings["automatic"]
        limit = user.get("device_limit", 0)
        limit_text = "Unlimited" if limit == 0 else str(limit)

        text = self.strings["user_settings"].format(
            name=_escape(name),
            transport=transport,
            rows="\n".join(rows) + ("\n" if rows else ""),
            encryption=_escape(encryption),
            restart=restart,
            limit=limit_text,
        )

        buttons = [
            {"text": self.strings["btn_transport"], "callback": self._cb_transport_menu, "args": (name,), "style": "primary"},
        ]

        if not is_socks5:
            buttons.append({"text": self.strings["btn_encryption"], "callback": self._cb_encryption_menu, "args": (name,), "style": "primary"})
            buttons.append({"text": self.strings["btn_set_sni"], "input": self.strings["input_sni"], "handler": self._cb_set_sni, "args": (name,), "style": "primary"})
            buttons.append({"text": self.strings["btn_set_dest"], "input": self.strings["input_dest"], "handler": self._cb_set_dest, "args": (name,), "style": "primary"})

            if user["transport"] == "xhttp":
                buttons.append({"text": self.strings["btn_set_path"], "input": self.strings["input_path"], "handler": self._cb_set_path, "args": (name,), "style": "primary"})
                buttons.append({"text": self.strings["btn_set_padding"], "callback": self._cb_padding_menu, "args": (name,), "style": "primary"})

            buttons.append({"text": self.strings["btn_set_fp"], "callback": self._cb_fp_menu, "args": (name,), "style": "primary"})

        buttons.append({"text": self.strings["network"], "callback": self._cb_network, "args": (name,), "style": "primary"})
        buttons.append({"text": self.strings["btn_perf"], "callback": self._cb_perf_menu, "args": (name,), "style": "primary"})
        buttons.append({"text": self.strings["btn_set_limit"], "input": self.strings["input_limit"], "handler": self._cb_set_limit, "args": (name,), "style": "primary"})
        buttons.append({"text": self.strings["btn_back"], "callback": self._cb_user_menu, "args": (name,), "style": "primary"})

        markup = [buttons[i:i + 2] for i in range(0, len(buttons), 2)]
        await self._edit_rich(call, text, reply_markup=markup)

    def _thread_label(self, user: Dict) -> str:
        return self._unit_environment(user).get("GOMAXPROCS", "auto")

    def _perf_text(self, name: str, user: Dict) -> str:
        perf = self._get_perf(user)
        view = dict(perf)
        view["buffer_size"] = f"{perf['buffer_size']} KB"
        view["tcp_fastopen"] = "on" if perf["tcp_fastopen"] else "off"
        view["tcp_congestion"] = perf["tcp_congestion"] or "core default"
        view["threads"] = self._thread_label(user)
        text = self.strings["perf_menu"].format(name=_escape(name), **view)
        if user["transport"] == "xhttp":
            values = "\n".join(
                f"{self.strings[f'perf_name_{key}']}: <code>{_escape(str(perf[key]))}</code>"
                for key in XHTTP_FIELDS
            )
            text = text.replace("</blockquote>", f"\n{values}</blockquote>", 1)
        return text

    async def _cb_perf_menu(self, call: InlineCall, name: str):
        user = self._users.get(name)
        if not user:
            await call.answer(self.strings["missing_user"], show_alert=True)
            return
        buttons = []
        def input_button(key):
            field = self.strings[f"perf_name_{key}"]
            args = {"name": _escape(name), "field": field}
            if key in PERF_RANGE_KEYS:
                prompt = self.strings["perf_input_range"].format(**args)
                handler = self._cb_perf_set_range
            else:
                low, high = PERF_INT_LIMITS[key]
                prompt = self.strings["perf_input"].format(**args, min=low, max=high)
                handler = self._cb_perf_set_int
            return {
                "text": self.strings[f"perf_btn_{key}"],
                "input": prompt,
                "handler": handler,
                "args": (name, key),
                "style": "primary",
            }

        buttons.extend(input_button(key) for key in (*POLICY_FIELDS, "tcp_keepalive_interval"))
        for key in PERF_BOOL_KEYS:
            buttons.append({
                "text": self.strings[f"perf_btn_{key}"], "callback": self._cb_perf_toggle,
                "args": (name, key),
                "style": "primary",
            })
        buttons.append({"text": self.strings["btn_congestion"], "callback": self._cb_perf_congestion_menu, "args": (name,), "style": "primary"})
        buttons.append({"text": self.strings["btn_domain_strategy"], "callback": self._cb_perf_ds_menu, "args": (name,), "style": "primary"})
        if user["transport"] == "xhttp":
            buttons.append({"text": self.strings["btn_xhttp_mode"], "callback": self._cb_perf_mode_menu, "args": (name,), "style": "primary"})
            buttons.extend(input_button(key) for key in XHTTP_FIELDS)
        buttons.append({"text": self.strings["perf_btn_threads"], "callback": self._cb_perf_threads_menu, "args": (name,), "style": "primary"})
        buttons.append({"text": self.strings["btn_perf_reset"], "callback": self._cb_perf_reset, "args": (name,), "style": "danger"})
        buttons.append({"text": self.strings["btn_back"], "callback": self._cb_user_settings, "args": (name,), "style": "primary"})
        markup = [buttons[i:i + 2] for i in range(0, len(buttons), 2)]
        await self._edit_rich(call, self._perf_text(name, user), reply_markup=markup)

    def _store_perf(self, user: Dict, key: str, value) -> None:
        stored = user.get("perf")
        perf = dict(stored) if isinstance(stored, dict) else {}
        if value == PERF_DEFAULTS[key]:
            perf.pop(key, None)
        else:
            perf[key] = value
        if perf:
            user["perf"] = perf
        else:
            user.pop("perf", None)

    async def _change_perf(self, call: InlineCall, name: str, key: str, value):
        user = self._users.get(name)
        if not user:
            await call.answer(self.strings["missing_user"], show_alert=True)
            return
        updated = dict(user)
        self._store_perf(updated, key, value)
        if not await self._apply_settings(call, name, perf=updated.get("perf")):
            return
        if key == "threads":
            await self._cb_perf_threads_menu(call, name)
        else:
            await self._cb_perf_menu(call, name)

    async def _cb_perf_set_int(self, call: InlineCall, raw: str, name: str, key: str):
        user = self._users.get(name)
        if not user:
            return
        value = self._validate_perf_int(key, raw)
        if value is None:
            low, high = PERF_INT_LIMITS[key]
            await call.answer(self.strings["perf_invalid"].format(min=low, max=high), show_alert=True)
            return
        await self._change_perf(call, name, key, value)

    async def _cb_perf_toggle(self, call: InlineCall, name: str, key: str):
        user = self._users.get(name)
        if not user or key not in PERF_BOOL_KEYS:
            return
        current = self._get_perf(user)[key]
        await self._change_perf(call, name, key, not current)

    async def _cb_perf_choice_menu(self, call: InlineCall, name: str, key: str):
        user = self._users.get(name)
        if not user:
            return
        current = self._get_perf(user)[key]
        markup = []
        for value in PERF_CHOICES[key]:
            label = value or "default"
            text = f"[ {label} ]" if value == current else label
            markup.append([{"text": text, "callback": self._cb_perf_set_choice, "args": (name, key, value), "style": "primary"}])
        markup.append([{"text": self.strings["btn_back"], "callback": self._cb_perf_menu, "args": (name,), "style": "primary"}])
        await self._edit_rich(call, self._perf_text(name, user), reply_markup=markup)

    async def _cb_perf_congestion_menu(self, call: InlineCall, name: str):
        await self._cb_perf_choice_menu(call, name, "tcp_congestion")

    async def _cb_perf_ds_menu(self, call: InlineCall, name: str):
        await self._cb_perf_choice_menu(call, name, "domain_strategy")

    async def _cb_perf_mode_menu(self, call: InlineCall, name: str):
        await self._cb_perf_choice_menu(call, name, "xhttp_mode")

    def _validate_perf_range(self, key: str, raw: str):
        value = str(raw).strip()
        if key not in PERF_RANGE_KEYS or not re.fullmatch(r"[0-9]{1,10}(-[0-9]{1,10})?", value):
            return None
        low, _, high = value.partition("-")
        return value if int(low) <= int(high or low) <= 2147483647 else None

    async def _cb_perf_set_range(self, call: InlineCall, raw: str, name: str, key: str):
        user = self._users.get(name)
        if not user:
            return
        value = self._validate_perf_range(key, raw)
        if value is None:
            await call.answer(self.strings["perf_invalid_range"], show_alert=True)
            return
        await self._change_perf(call, name, key, value)

    async def _cb_perf_set_choice(self, call: InlineCall, name: str, key: str, value: str):
        if value in PERF_CHOICES.get(key, ()):
            await self._change_perf(call, name, key, value)

    async def _cb_perf_threads_menu(self, call: InlineCall, name: str):
        user = self._users.get(name)
        if not user:
            await call.answer(self.strings["missing_user"], show_alert=True)
            return
        low, high = PERF_INT_LIMITS["threads"]
        selected = self._get_perf(user)["threads"]
        markup = []
        for offset in range(0, len(PERF_THREADS_PRESETS), 3):
            row = []
            for value in PERF_THREADS_PRESETS[offset:offset + 3]:
                label = str(value) if value else self.strings["inherited"]
                row.append({
                    "text": f"[ {label} ]" if selected == value else label,
                    "callback": self._cb_perf_threads_set,
                    "args": (name, value),
                    "style": "success" if selected == value else "primary",
                })
            markup.append(row)
        markup.append([{
            "text": self.strings["btn_custom_value"],
            "input": self.strings["perf_input"].format(name=_escape(name), field="GOMAXPROCS", min=low, max=high),
            "handler": self._cb_perf_set_int,
            "args": (name, "threads"),
            "style": "primary",
        }])
        markup.append([{"text": self.strings["btn_back"], "callback": self._cb_perf_menu, "args": (name,), "style": "primary"}])
        await self._edit_rich(
            call,
            self.strings["threads_menu"].format(name=_escape(name), threads=self._thread_label(user)),
            reply_markup=markup,
        )

    async def _cb_perf_threads_set(self, call: InlineCall, name: str, value: int):
        await self._cb_perf_set_int(call, str(value), name, "threads")

    async def _cb_perf_reset(self, call: InlineCall, name: str):
        user = self._users.get(name)
        if not user:
            return
        if await self._apply_settings(call, name, perf=None):
            await self._cb_perf_menu(call, name)

    async def _cb_encryption_menu(self, call: InlineCall, name: str):
        user = self._users.get(name)
        if not user:
            return
        await self._edit_rich(
            call,
            f"<b>VLESS encryption: {_escape(user.get('encryption_mode', 'none'))}</b>\n"
            "<blockquote>ML-KEM-768 is generated by the installed Xray core.</blockquote>",
            reply_markup=[
                [
                    {"text": "ML-KEM-768", "callback": self._cb_set_encryption, "args": (name, "ml-kem-768"), "style": "primary"},
                    {"text": "None", "callback": self._cb_set_encryption, "args": (name, "none"), "style": "primary"},
                ],
                [{"text": self.strings["btn_back"], "callback": self._cb_user_settings, "args": (name,), "style": "primary"}],
            ],
        )

    async def _cb_set_encryption(self, call: InlineCall, name: str, mode: str):
        user = self._users.get(name)
        if not user:
            return
        if mode == user.get("encryption_mode", "none"):
            return await self._cb_user_settings(call, name)
        if mode == "ml-kem-768":
            await self._edit_rich(call, self.strings["generating"], reply_markup=[])
            dec, enc = await self._generate_vless_encryption()
            if not dec or not enc:
                return await self._settings_error(call, name, "key_error")
        else:
            dec, enc = "none", "none"
        if await self._apply_settings(call, name, encryption_mode=mode, vless_decryption=dec, vless_encryption=enc):
            await self._cb_user_settings(call, name)

    async def _cb_transport_menu(self, call: InlineCall, name: str):
        user = self._users.get(name)
        if not user:
            await call.answer(self.strings["missing_user"], show_alert=True)
            return

        markup = [
            [
                {"text": self.strings["btn_raw"], "callback": self._cb_set_transport, "args": (name, "tcp"), "style": "primary"},
                {"text": self.strings["btn_xhttp"], "callback": self._cb_set_transport, "args": (name, "xhttp"), "style": "primary"},
            ],
            [
                {"text": self.strings["btn_socks5"], "callback": self._cb_set_transport, "args": (name, "socks5"), "style": "primary"},
                {"text": self.strings["btn_back"], "callback": self._cb_user_settings, "args": (name,), "style": "primary"},
            ],
        ]

        await self._edit_rich(
            call,
            self.strings["transport_menu"].format(name=_escape(name), current=user["transport"].upper()),
            reply_markup=markup,
        )

    async def _cb_set_transport(self, call: InlineCall, name: str, transport: str):
        user = self._users.get(name)
        if not user:
            await call.answer(self.strings["missing_user"], show_alert=True)
            return

        if transport not in ("tcp", "xhttp", "socks5"):
            return await call.answer(self.strings["invalid_entry"], show_alert=True)
        if user["transport"] == transport:
            await self._cb_user_settings(call, name)
            return

        changes = {"transport": transport}
        if transport == "socks5":
            if not user.get("socks_user") or not user.get("socks_pass"):
                changes.update(socks_user=_gen_secret(8), socks_pass=_gen_secret(14))
        elif not user.get("private_key") or not user.get("public_key"):
            await self._edit_rich(call, self.strings["generating"], reply_markup=[])
            private, public = await self._generate_x25519()
            if not private or not public:
                return await self._settings_error(call, name, "key_error")
            changes.update(private_key=private, public_key=public)
        if not await self._apply_settings(call, name, **changes):
            return

        await self._edit_rich(
            call,
            self.strings["transport_set"].format(transport=transport.upper()),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_user_settings, "args": (name,), "style": "primary"}]]
        )

    async def _cb_set_sni(self, call: InlineCall, sni: str, name: str):
        user = self._users.get(name)
        if not user:
            return

        sni = _strip_md(sni).strip().lower()
        if not sni:
            return await call.answer(self.strings["invalid_entry"], show_alert=True)
        if not await self._apply_settings(call, name, sni=sni):
            return

        await self._edit_rich(
            call,
            self.strings["sni_set"].format(sni=_escape(sni)),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_user_settings, "args": (name,), "style": "primary"}]]
        )

    async def _cb_set_dest(self, call: InlineCall, dest: str, name: str):
        user = self._users.get(name)
        if not user:
            return

        dest = _strip_md(dest).strip()
        if ":" not in dest:
            dest += ":443"
        host, _, port = dest.rpartition(":")
        if not host or not re.fullmatch(r"[0-9]{1,5}", port) or not 1 <= int(port) <= 65535:
            return await call.answer(self.strings["invalid_entry"], show_alert=True)

        if not await self._apply_settings(call, name, dest=dest):
            return

        await self._edit_rich(
            call,
            self.strings["dest_set"].format(dest=_escape(dest)),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_user_settings, "args": (name,), "style": "primary"}]]
        )

    async def _cb_set_path(self, call: InlineCall, path: str, name: str):
        user = self._users.get(name)
        if not user:
            return

        path = path.strip()
        if not path.startswith("/"):
            path = "/" + path

        if not await self._apply_settings(call, name, path=path):
            return

        await self._edit_rich(
            call,
            self.strings["path_set"].format(path=_escape(path)),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_user_settings, "args": (name,), "style": "primary"}]]
        )

    async def _cb_padding_menu(self, call: InlineCall, name: str):
        user = self._users.get(name)
        if not user:
            return

        padding = user.get("padding", "100-1000")
        min_p, max_p = padding.split("-")

        text = self.strings["padding_menu"].format(
            name=_escape(name),
            min=min_p,
            max=max_p,
        )

        markup = [
            [
                {"text": self.strings["btn_input_padding_min"], "input": self.strings["input_padding_min"], "handler": self._cb_set_padding_min, "args": (name,), "style": "primary"},
                {"text": self.strings["btn_input_padding_max"], "input": self.strings["input_padding_max"], "handler": self._cb_set_padding_max, "args": (name,), "style": "primary"},
            ],
            [{"text": self.strings["btn_back"], "callback": self._cb_user_settings, "args": (name,), "style": "primary"}],
        ]

        await self._edit_rich(call, text, reply_markup=markup)

    async def _cb_set_padding_min(self, call: InlineCall, min_str: str, name: str):
        await self._change_padding(call, name, min_str, 0)

    async def _cb_set_padding_max(self, call: InlineCall, max_str: str, name: str):
        await self._change_padding(call, name, max_str, 1)

    async def _change_padding(self, call, name, raw, index):
        user = self._users.get(name)
        if not user:
            return await call.answer(self.strings["missing_user"], show_alert=True)
        try:
            bounds = [int(part) for part in user.get("padding", "100-1000").split("-")]
            bounds[index] = int(raw.strip())
            low, high = bounds
        except (ValueError, IndexError, TypeError):
            return await call.answer(self.strings["err_invalid_limit"], show_alert=True)
        if not 0 <= low < high <= 2147483647:
            return await call.answer(self.strings["err_invalid_padding"], show_alert=True)
        if await self._apply_settings(call, name, padding=f"{low}-{high}"):
            await self._cb_padding_menu(call, name)

    async def _cb_fp_menu(self, call: InlineCall, name: str):
        markup = [
            [
                {"text": self.strings["btn_chrome"], "callback": self._cb_set_fp, "args": (name, "chrome"), "style": "primary"},
                {"text": self.strings["btn_firefox"], "callback": self._cb_set_fp, "args": (name, "firefox"), "style": "primary"},
            ],
            [
                {"text": self.strings["btn_safari"], "callback": self._cb_set_fp, "args": (name, "safari"), "style": "primary"},
                {"text": self.strings["btn_back"], "callback": self._cb_user_settings, "args": (name,), "style": "primary"},
            ],
        ]

        await self._edit_rich(
            call,
            f"<b>Select Fingerprint</b>\n<blockquote>Current: {self._users[name].get('fingerprint', 'firefox')}</blockquote>",
            reply_markup=markup
        )

    async def _cb_set_fp(self, call: InlineCall, name: str, fp: str):
        user = self._users.get(name)
        if not user:
            return

        if not await self._apply_settings(call, name, fingerprint=fp):
            return

        await self._edit_rich(
            call,
            self.strings["fp_set"].format(fp=fp),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_user_settings, "args": (name,), "style": "primary"}]]
        )

    async def _cb_set_limit(self, call: InlineCall, limit_str: str, name: str):
        user = self._users.get(name)
        if not user:
            return

        try:
            limit = int(limit_str.strip())
            if limit < 0:
                raise ValueError
        except (ValueError, TypeError):
            await call.answer(self.strings["err_invalid_limit"], show_alert=True)
            return

        if not await self._apply_settings(call, name, device_limit=limit):
            return

        limit_text = "Unlimited" if limit == 0 else str(limit)

        await self._edit_rich(
            call,
            self.strings["limit_set"].format(limit=limit_text),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_user_settings, "args": (name,), "style": "primary"}]]
        )

    async def _cb_fw_menu(self, call: InlineCall, name: str):
        user = self._users.get(name)
        if not user or user["transport"] != "socks5":
            await call.answer(self.strings["missing_user"], show_alert=True)
            return
        ips = user.get("fw_ips") or []
        enabled = bool(user.get("fw_enabled"))
        lines = "\n".join(f"{i + 1}. <code>{_escape(ip)}</code>" for i, ip in enumerate(ips)) or self.strings["fw_empty_hint"]
        text = self.strings["fw_menu"].format(
            name=_escape(name),
            state=self.strings["fw_state_on"] if enabled else self.strings["fw_state_off"],
            ips=lines,
        )
        markup = [[{
            "text": (self.strings["btn_fw_toggle_on"] if enabled else self.strings["btn_fw_toggle_off"]),
            "callback": self._cb_fw_toggle,
            "args": (name,),
            "style": "success" if enabled else "danger",
        }]]
        markup.append([{
            "text": self.strings["btn_fw_add"],
            "input": self.strings["input_fw_add"],
            "handler": self._cb_fw_add,
            "args": (name,),
            "style": "primary",
        }])
        for ip in ips:
            markup.append([{
                "text": f"{self.strings['btn_fw_del']}: {ip}",
                "callback": self._cb_fw_del,
                "args": (name, ip),
                "style": "danger",
            }])
        markup.append([{"text": self.strings["btn_back"], "callback": self._cb_user_menu, "args": (name,), "style": "primary"}])
        await self._edit_rich(call, text, reply_markup=markup)

    async def _cb_fw_toggle(self, call: InlineCall, name: str):
        user = self._users.get(name)
        if not user:
            return
        if await self._apply_settings(call, name, fw_enabled=not user.get("fw_enabled", False)):
            await self._cb_fw_menu(call, name)

    async def _cb_fw_add(self, call: InlineCall, value: str, name: str):
        user = self._users.get(name)
        if not user:
            return
        good, bad = self._parse_ip_list(value)
        if bad:
            await call.answer(self.strings["fw_bad_ip"].format(value=_escape(", ".join(bad[:3]))), show_alert=True)
            return
        ips = list(user.get("fw_ips") or [])
        for ip in good:
            if ip not in ips:
                ips.append(ip)
        if await self._apply_settings(call, name, fw_ips=ips):
            await self._cb_fw_menu(call, name)

    async def _cb_fw_del(self, call: InlineCall, name: str, ip: str):
        user = self._users.get(name)
        if not user:
            return
        ips = list(user.get("fw_ips") or [])
        if ip in ips:
            ips.remove(ip)
        if await self._apply_settings(call, name, fw_ips=ips):
            await self._cb_fw_menu(call, name)

    async def _cb_add_user_name(self, call: InlineCall):
        await self._edit_rich(
            call,
            self.strings["add_user_name"],
            reply_markup=[[
                {
                    "text": self.strings["input_name"],
                    "input": self.strings["input_name"],
                    "handler": self._cb_add_user_transport_choice,
                    "style": "primary",
                }
            ]]
        )

    async def _cleanup_stale_units(self, name: str) -> None:
        if name in self._users:
            return
        for kind in ("xray", "site", "cf", "gate"):
            unit = self._unit_name(name, kind)
            path = os.path.join(self._systemd_user_dir, unit)
            if not os.path.exists(path):
                continue
            try:
                await self._stop_unit(unit)
            except Exception:
                pass
            try:
                os.remove(path)
                logger.info("[XR] removed the stale unit %s", unit)
            except OSError:
                pass
        try:
            await self._systemctl("daemon-reload")
        except Exception:
            pass

    async def _cb_add_user_transport_choice(self, call: InlineCall, name: str):
        name = name.strip()

        if not re.match(r"^[a-zA-Z0-9_-]+$", name):
            await call.answer(self.strings["err_invalid_name"], show_alert=True)
            return

        if name in self._users:
            await call.answer(self.strings["err_name_exists"], show_alert=True)
            return
        await self._cleanup_stale_units(name)

        text = self.strings["add_user_transport"].format(name=_escape(name))

        markup = [
            [
                {"text": self.strings["btn_xhttp"], "callback": self._cb_add_user_limit_input, "args": (name, "xhttp"), "style": "primary"},
                {"text": self.strings["btn_raw"], "callback": self._cb_add_user_limit_input, "args": (name, "tcp"), "style": "primary"},
            ],
            [
                {"text": self.strings["btn_socks5"], "callback": self._cb_add_user_limit_input, "args": (name, "socks5"), "style": "primary"},
                {"text": self.strings["btn_back"], "callback": self._cb_users_menu, "style": "primary"},
            ],
        ]

        await self._edit_rich(call, text, reply_markup=markup)

    async def _cb_add_user_limit_input(self, call: InlineCall, name: str, transport: str):
        text = self.strings["add_user_limit"].format(name=_escape(name))

        await self._edit_rich(
            call,
            text,
            reply_markup=[[
                {
                    "text": self.strings["input_limit"],
                    "input": self.strings["input_limit"],
                    "handler": self._cb_create_user_final,
                    "args": (name, transport),
                    "style": "primary",
                }
            ]]
        )

    async def _cb_create_user_final(self, call: InlineCall, limit_str: str, name: str, transport: str):
        try:
            limit = int(limit_str.strip())
            if limit < 0:
                raise ValueError
        except (ValueError, TypeError):
            await call.answer(self.strings["err_invalid_limit"], show_alert=True)
            return

        await self._edit_rich(call, self.strings["loading"], reply_markup=[])

        if not self._xray_installed():
            await self._edit_rich(
                call,
                self.strings["setup_fail"].format(error="XRay not installed. Use Setup menu to install."),
                reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_users_menu, "style": "primary"}]]
            )
            return

        private_key, public_key = "", ""
        vless_decryption, vless_encryption = "none", "none"
        if transport != "socks5":
            private_key, public_key = await self._generate_x25519()
            if not private_key or not public_key:
                await self._edit_rich(
                    call,
                    self.strings["setup_fail"].format(error="Key generation failed"),
                    reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_users_menu, "style": "primary"}]]
                )
                return
            vless_decryption, vless_encryption = await self._generate_vless_encryption()
            if not vless_decryption or not vless_encryption:
                await self._edit_rich(
                    call,
                    self.strings["setup_fail"].format(error="ML-KEM-768 VLESS encryption generation failed"),
                    reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_users_menu, "style": "primary"}]]
                )
                return

        port = await self._get_next_port()

        default_sni = "www.cloudflare.com"
        default_dest = "www.cloudflare.com:443"

        backend_port = None

        user = {
            "name": name,
            "uuid": str(uuid.uuid4()),
            "port": port,
            "backend_port": backend_port,
            "transport": transport,
            "device_limit": limit,
            "private_key": private_key,
            "public_key": public_key,
            "short_id": self._generate_short_id(),
            "vless_decryption": vless_decryption,
            "vless_encryption": vless_encryption,
            "encryption_mode": "none" if transport == "socks5" else "ml-kem-768",
            "sni": default_sni,
            "dest": default_dest,
            "path": "/xhttps",
            "padding": "100-1000",
            "fingerprint": "firefox",
            "socks_user": _gen_secret(8),
            "socks_pass": _gen_secret(14),
            "fw_enabled": False,
            "fw_ips": [],
            "autostart": False,
            "start_time": 0,
            "services": {
                "xray": self._unit_name(name),
            },
        }

        self._users[name] = user
        self._save_users()

        limit_text = "Unlimited" if limit == 0 else str(limit)

        await self._edit_rich(
            call,
            self.strings["user_created"].format(
                name=_escape(name),
                port=port,
                transport=transport.upper(),
                limit=limit_text,
            ),
            reply_markup=[[{"text": self.strings["btn_back"], "callback": self._cb_users_menu, "style": "primary"}]]
        )

    async def _cb_close(self, call: InlineCall):
        await call.delete()

    @loader.command(
        ru_doc="- XRay многопользовательский VPN менеджер",
        en_doc="- XRay multi-user VPN manager",
    )
    async def xr(self, message):
        """- XRay multi-user VPN manager"""
        if await self._guard_deny(message):
            return
        form = await self._form_rich(
            text=self.strings["fetching"],
            message=message,
            reply_markup=[[{"text": self.strings["btn_close"], "callback": self._cb_close, "style": "danger"}]],
            silent=True,
        )
        if form:
            await self._cb_main_menu(form, loading=False)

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
