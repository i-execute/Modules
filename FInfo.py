__version__ = (2, 0, 8)
# meta banner: https://raw.githubusercontent.com/i-execute/Modules/main/Storage/FInfo/MetaBanner.jpeg
# pallet = #4a5c90

import asyncio
import math
import getpass
import logging
import os
import platform
import random
import re
import socket
import sys
import time
from collections import OrderedDict
from datetime import datetime, timezone
from html import escape
from pathlib import Path
from unicodedata import lookup
from urllib.parse import quote

import aiohttp
import psutil
import telethon
from telethon.tl.functions.messages import GetCustomEmojiDocumentsRequest, SearchCustomEmojiRequest
from telethon.tl.functions.payments import GetStarsStatusRequest
from telethon.tl.functions.users import GetFullUserRequest
from telethon.tl.types import DocumentAttributeCustomEmoji, InputMediaWebPage, Message
from telethon.utils import get_display_name

from .. import loader, utils, version
from ..assets import FEROKU_IMAGE_URL

logger = logging.getLogger(__name__)

STAR_USD = 0.022
LEGACY_FIELDS = {
    "{pfx}": "{prefix}",
    "{ver}": "{version}",
    "{py_ver}": "{python_version}",
    "{htl_ver}": "{telethon_version}",
    "{branch}": "{git_branch}",
    "{bio_description}": "{bio}",
}


class AsyncTTLCache:
    """Thread-safe and async-friendly TTL cache with max entries limit."""

    def __init__(self, max_size: int = 150, default_ttl: int = 300):
        self._cache: OrderedDict[str, tuple[float, object]] = OrderedDict()
        self._max_size = max_size
        self._default_ttl = default_ttl
        self._lock = asyncio.Lock()

    async def get(self, key: str) -> object | None:
        async with self._lock:
            if key not in self._cache:
                return None
            expires_at, value = self._cache[key]
            if time.monotonic() > expires_at:
                self._cache.pop(key, None)
                return None
            self._cache.move_to_end(key)
            return value

    async def set(self, key: str, value: object, ttl: int | None = None) -> None:
        async with self._lock:
            if len(self._cache) >= self._max_size:
                self._cache.popitem(last=False)
            self._cache[key] = (
                time.monotonic() + (ttl if ttl is not None else self._default_ttl),
                value,
            )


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
class FInfo(loader.Module):
    """Placeholders: profile, time, weather, exchange rates, crypto, system, facts and quotes - for bio, name and status"""

    strings = {
        "fetching": "Collecting system information…",
        "name": "FInfo",
        "_cls_doc": "Placeholders: profile, time, weather, exchange rates, crypto, system, facts and quotes - for bio, name and status",
        "_cmd_doc_info": "Show Feroku runtime, status bar and placeholders.",
        "default_status_bar": (
            "<b>Status bar</b>\n"
            "<blockquote>"
            "<b>[ SYSTEM INFO ]</b>\n"
            "<b>HOST ::</b> <code>{host}</code>\n"
            "<b>USER ::</b> <code>{user}</code>\n"
            "<b>KERN ::</b> <code>{kernel}</code>\n"
            "<b> OS  ::</b> <code>{os}</code>\n"
            "<b>CPU  ::</b> <code>{cpu_usage}%</code>\n"
            "<b>RAM  ::</b> <code>{ram_usage}</code>\n"
            "<b>[ SOFTWARE &amp; GIT ]</b>\n"
            "<b>Python ::</b> <code>{python_version} | Telethon {telethon_version}</code>\n"
            "<b>Feroku ::</b> <code>{version}</code>\n"
            "<b>GIT  ::</b> <code>{git_branch} -&gt; {git_status}</code>\n"
            "<b>Prefix ::</b> <code>{prefix}</code>\n"
            "<b>Upd:</b> <code>{upd}</code>"
            "</blockquote>"
        ),
        "rich_status_bar": (
            "{img}<h1>Feroku Status</h1>"
            "<details><summary><b>System Info</b></summary>"
            "<p><b>Host:</b> <code>{host}</code></p>"
            "<p><b>User:</b> <code>{user}</code></p>"
            "<p><b>Kernel:</b> <code>{kernel}</code></p>"
            "<p><b>OS:</b> <code>{os}</code></p>"
            "<p><b>CPU:</b> <code>{cpu_usage}%</code></p>"
            "<p><b>RAM:</b> <code>{ram_usage}</code></p>"
            "<p><b>Uptime:</b> <code>{os_uptime}</code></p>"
            "</details>"
            "<details><summary><b>Software &amp; Git</b></summary>"
            "<p><b>Python:</b> <code>{python_version}</code></p>"
            "<p><b>Telethon:</b> <code>{telethon_version} (layer {layer})</code></p>"
            "<p><b>Version:</b> <code>{version}</code></p>"
            "<p><b>Branch:</b> <code>{git_branch}</code> (<code>{git_status}</code>)</p>"
            "<p><b>Prefix:</b> <code>{prefix}</code></p>"
            "<p><b>Status:</b> <code>{upd}</code></p>"
            "</details>"
        ),
        "custom_message_doc": "Custom Info/Status bar template. Leave empty to use the default.",
        "banner_url_doc": "Banner image URL used for link preview and Rich views.",
        "quote_media_doc": "Switch Info preview media to quote.",
        "invert_media_doc": "Invert preview media position.",
        "rich_mode_doc": "Render Info as a Rich message.",
        "city_doc": "City for weather placeholder (e.g. 'Berlin', 'Moscow').",
        "github_user_doc": "Default GitHub username for repos and followers placeholders.",
        "no_val": "N/A",
        "weather_clear": "Clear",
        "weather_cloud": "Cloudy",
        "weather_fog": "Fog",
        "weather_rain": "Rain",
        "weather_snow": "Snow",
        "weather_storm": "Thunderstorm",
        "jokes": (
            "I told my computer I needed a break. It went to sleep.\n"
            "The best thing about a Boolean is that even if you are wrong, you are only off by a bit.\n"
            "My backup plan is on the same drive.\n"
            "My code works on my machine. We are shipping the machine."
        ),
        "affirmations": (
            "I can take this one step at a time.\n"
            "I can change my mind when I learn something new.\n"
            "I deserve time to rest.\n"
            "I can ask for help when I need it."
        ),
        "no_bio": "No bio",
        "no_premium": "No Premium",
        "up_to_date": "In sync with local upstream ref",
        "behind": "Behind local upstream ref by {count}",
        "ahead": "Ahead of local upstream ref by {count}",
        "diverged": "Diverged from local upstream ref",
        "modified": "Changed files: {count}",
        "clean": "clean",
    }

    strings_ru = {
        "fetching": "Собираю информацию о системе…",
        "default_status_bar": (
            "<b>Статус</b>\n"
            "<blockquote>"
            "<b>[ СИСТЕМА ]</b>\n"
            "<b>ХОСТ ::</b> <code>{host}</code>\n"
            "<b>ПОЛЬЗОВАТЕЛЬ ::</b> <code>{user}</code>\n"
            "<b>ЯДРО ::</b> <code>{kernel}</code>\n"
            "<b> OS  ::</b> <code>{os}</code>\n"
            "<b>CPU  ::</b> <code>{cpu_usage}%</code>\n"
            "<b>RAM  ::</b> <code>{ram_usage}</code>\n"
            "<b>[ ПО &amp; GIT ]</b>\n"
            "<b>Python ::</b> <code>{python_version} | Telethon {telethon_version}</code>\n"
            "<b>Feroku ::</b> <code>{version}</code>\n"
            "<b>GIT  ::</b> <code>{git_branch} -&gt; {git_status}</code>\n"
            "<b>ПРЕФИКС  ::</b> <code>{prefix}</code>\n"
            "<b>Обновление:</b> <code>{upd}</code>"
            "</blockquote>"
        ),
        "rich_status_bar": (
            "{img}<h1>Статус Feroku</h1>"
            "<details><summary><b>Система</b></summary>"
            "<p><b>Хост:</b> <code>{host}</code></p>"
            "<p><b>Пользователь:</b> <code>{user}</code></p>"
            "<p><b>Ядро:</b> <code>{kernel}</code></p>"
            "<p><b>OS:</b> <code>{os}</code></p>"
            "<p><b>CPU:</b> <code>{cpu_usage}%</code></p>"
            "<p><b>RAM:</b> <code>{ram_usage}</code></p>"
            "<p><b>Время работы:</b> <code>{os_uptime}</code></p>"
            "</details>"
            "<details><summary><b>Программы &amp; Git</b></summary>"
            "<p><b>Python:</b> <code>{python_version}</code></p>"
            "<p><b>Telethon:</b> <code>{telethon_version} (слой {layer})</code></p>"
            "<p><b>Версия:</b> <code>{version}</code></p>"
            "<p><b>Ветка:</b> <code>{git_branch}</code> (<code>{git_status}</code>)</p>"
            "<p><b>Префикс:</b> <code>{prefix}</code></p>"
            "<p><b>Статус:</b> <code>{upd}</code></p>"
            "</details>"
        ),
        "_cls_doc": "Плейсхолдеры: профиль, время, погода, курсы валют, крипта, система, факты и цитаты - для био, имени и статуса",
        "_cmd_doc_info": "Показать статус-бар или системную информацию Feroku.",
        "custom_message_doc": "Пользовательский шаблон. Оставьте пустым для стандартного.",
        "banner_url_doc": "Ссылка на баннер для превью.",
        "quote_media_doc": "Показывать превью в цитате.",
        "invert_media_doc": "Изменить положение превью.",
        "rich_mode_doc": "Использовать расширенное форматирование.",
        "city_doc": "Город для погоды.",
        "github_user_doc": "Имя пользователя GitHub.",
        "no_val": "Н/Д",
        "weather_clear": "Ясно",
        "weather_cloud": "Облачно",
        "weather_fog": "Туман",
        "weather_rain": "Дождь",
        "weather_snow": "Снег",
        "weather_storm": "Гроза",
        "jokes": (
            "Сказал компьютеру, что пора отдохнуть. Он ушёл в спящий режим.\n"
            "Вчера весь вечер искал ошибку в коде. Сегодня она сама пришла с отчётом от пользователя.\n"
            "Резервная копия у меня есть. На том же диске.\n"
            "На моей машине всё работает. Решили отправить заказчику машину."
        ),
        "affirmations": (
            "Я могу двигаться в своём темпе.\n"
            "Я могу менять мнение, когда узнаю что-то новое.\n"
            "Я заслуживаю отдыха.\n"
            "Я могу попросить о помощи, когда она мне нужна."
        ),
        "no_bio": "Нет описания",
        "no_premium": "Нет Premium",
        "up_to_date": "Совпадает с локальной копией удалённой ветки",
        "behind": "Отставание от локальной копии ветки: {count}",
        "ahead": "Опережение локальной копии ветки: {count}",
        "diverged": "История веток разошлась",
        "modified": "Изменено файлов: {count}",
        "clean": "чисто",
    }

    def __init__(self):
        self.config = loader.ModuleConfig(
            loader.ConfigValue(
                "CUSTOM_MESSAGE",
                None,
                lambda: self.strings["custom_message_doc"],
            ),
            loader.ConfigValue(
                "BANNER_URL",
                FEROKU_IMAGE_URL,
                lambda: self.strings["banner_url_doc"],
                validator=loader.validators.RandomLink(),
            ),
            loader.ConfigValue(
                "CITY",
                "",
                lambda: self.strings["city_doc"],
                validator=loader.validators.String(),
            ),
            loader.ConfigValue(
                "GITHUB_USER",
                "",
                lambda: self.strings["github_user_doc"],
                validator=loader.validators.String(),
            ),
            loader.ConfigValue(
                "MY_CRYPTO_ADDRESS",
                "",
                lambda: "Custom crypto address for placeholder",
                validator=loader.validators.String(),
            ),
            loader.ConfigValue(
                "MY_CARD_NUMBER",
                "",
                lambda: "Custom bank card number for placeholder",
                validator=loader.validators.String(),
            ),
            loader.ConfigValue(
                "MY_DONATE_SITE",
                "",
                lambda: "Custom donate link for placeholder",
                validator=loader.validators.String(),
            ),
            loader.ConfigValue(
                "MY_CHANNEL",
                "",
                lambda: "Custom Telegram channel for placeholder",
                validator=loader.validators.String(),
            ),
            loader.ConfigValue(
                "MY_SOCIAL_NETWORK",
                "",
                lambda: "Custom social link for placeholder",
                validator=loader.validators.String(),
            ),
            loader.ConfigValue(
                "QUOTE_MEDIA",
                False,
                lambda: self.strings["quote_media_doc"],
                validator=loader.validators.Boolean(),
            ),
            loader.ConfigValue(
                "INVERT_MEDIA",
                False,
                lambda: self.strings["invert_media_doc"],
                validator=loader.validators.Boolean(),
            ),
            loader.ConfigValue(
                "RICH_MODE",
                True,
                lambda: self.strings["rich_mode_doc"],
                validator=loader.validators.Boolean(),
            ),
        )
        self._cache = AsyncTTLCache(max_size=256, default_ttl=300)

    async def client_ready(self, client=None, db=None):
        self._register_all_placeholders()

    def on_dlmod(self):
        self._register_all_placeholders()

    async def on_unload(self):
        utils.unregister_placeholders(self.__class__.__name__)

    def _placeholder_definitions(self):
        return [
            ("username", self.get_username, "Username"),
            ("name", self.get_name, "First name"),
            ("surname", self.get_surname, "Last name"),
            ("bio", self.get_bio, "Bio"),
            ("user_id", self.get_user_id, "Account ID"),
            ("phone_number", self.get_phone_number, "Phone"),
            ("dc_id", self.get_dc_id, "DC ID"),
            ("amount_stars", self.get_amount_stars, "Stars balance"),
            ("premium_check", self.get_premium_check, "Premium status"),
            ("me", self.get_me_link, "Formatted profile link"),
            ("dollars_in_rub", self.get_dollars_in_rub, "USD → RUB"),
            ("rub_in_dollars", self.get_rub_in_dollars, "RUB → USD"),
            ("euros_in_rub", self.get_euros_in_rub, "EUR → RUB"),
            ("rub_in_euros", self.get_rub_in_euros, "RUB → EUR"),
            ("yuan_in_rub", self.get_yuan_in_rub, "CNY → RUB"),
            ("tenge_in_rub", self.get_tenge_in_rub, "KZT → RUB"),
            ("rub_in_tenge", self.get_rub_in_tenge, "RUB → KZT"),
            ("usdt_in_rub", self.get_usdt_in_rub, "USDT → RUB"),
            ("rub_in_usdt", self.get_rub_in_usdt, "RUB → USDT"),
            ("ton_in_rub", self.get_ton_in_rub, "TON → RUB"),
            ("rub_in_ton", self.get_rub_in_ton, "RUB → TON"),
            ("btc_in_rub", self.get_btc_in_rub, "BTC → RUB"),
            ("eth_in_rub", self.get_eth_in_rub, "ETH → RUB"),
            ("xno_in_rub", self.get_xno_in_rub, "XNO → RUB"),
            ("stars_in_rub", self.get_stars_in_rub, "Star → RUB"),
            ("stars_in_ton", self.get_stars_in_ton, "Star → TON"),
            ("stars_in_usdt", self.get_stars_in_usdt, "Star → USDT"),
            ("host", self.get_host, "Hostname"),
            ("user", self.get_user, "System user"),
            ("kernel", self.get_kernel, "Kernel release"),
            ("os", self.get_os, "Operating system"),
            ("os_uptime", self.get_os_uptime, "System uptime"),
            ("internet_usage", self.get_internet_usage, "Traffic stats"),
            ("speedtest", self.get_speedtest, "Internet speed"),
            ("shell", self.get_shell, "Shell"),
            ("gpu", self.get_gpu, "GPU"),
            ("disk", self.get_disk, "Disk usage"),
            ("local_ip", self.get_local_ip, "Local IP"),
            ("public_ip", self.get_public_ip, "Public IP"),
            ("ip_info", self.get_ip_info, "IP geolocation"),
            ("user_and_hostname", self.get_user_and_hostname, "user@hostname"),
            ("battery", self.get_battery, "Battery level"),
            ("cpu_usage", self.get_cpu_usage, "CPU load"),
            ("ram_usage", self.get_ram_usage, "RAM usage"),
            ("python_version", self.get_python_version, "Python version"),
            ("telethon_version", self.get_telethon_version, "Telethon version"),
            ("layer", self.get_layer, "Telethon layer"),
            ("version", self.get_feroku_version, "Feroku version"),
            ("build", self.get_build, "Commit URL"),
            ("git_branch", self.get_git_branch, "Git branch"),
            ("git_status", self.get_git_status, "Git status"),
            ("prefix", self.get_command_prefix, "Command prefix"),
            ("upd", self.get_upd, "Update status"),
            ("uptime", self.get_uptime, "Feroku process uptime"),
            ("time", self.get_time, "Time"),
            ("date", self.get_date, "Date"),
            ("day_of_the_week", self.get_day_of_the_week, "Day of week"),
            ("data_and_time", self.get_data_and_time, "Date & time"),
            ("data_and_time_and_day_of_the_week", self.get_data_and_time_and_day_of_the_week, "Date, time, weekday"),
            ("moon_phase", self.get_moon_phase, "Moon phase"),
            ("zodiac_sign", self.get_zodiac_sign, "Zodiac sign"),
            ("weather", self.get_weather, "Weather"),
            ("outdoor_temperature", self.get_outdoor_temperature, "Temperature"),
            ("weather_and_temperature", self.get_weather_and_temperature, "Weather & temperature"),
            ("weather_emoji", self.get_weather_emoji, "Premium weather icon or localized condition"),
            ("feels_like", self.get_feels_like, "Feels like"),
            ("humidity", self.get_humidity, "Humidity"),
            ("pressure", self.get_pressure, "Pressure"),
            ("wind_speed", self.get_wind_speed, "Wind speed"),
            ("my_crypto_address", self.get_my_crypto_address, "Crypto address"),
            ("my_card_number", self.get_my_card_number, "Card number"),
            ("my_donate_site", self.get_my_donate_site, "Donate link"),
            ("my_channel", self.get_my_channel, "Channel"),
            ("my_social_network", self.get_my_social_network, "Social link"),
            ("github_repos", self.get_github_repos, "Public GitHub repos"),
            ("github_followers", self.get_github_followers, "GitHub followers"),
            ("random_fact", self.get_random_fact, "Random fact"),
            ("quote", self.get_quote, "Random quote"),
            ("joke", self.get_joke, "Random joke"),
            ("advice", self.get_advice, "Random advice"),
            ("cat_fact", self.get_cat_fact, "Cat fact"),
            ("kanye_quote", self.get_kanye_quote, "Kanye West quote"),
            ("affirmation", self.get_affirmation, "Affirmation"),
        ]

    def _register_all_placeholders(self):
        for name, callback, description in self._placeholder_definitions():
            utils.register_placeholder(name, callback, description)

    async def _fetch_json(self, url: str, timeout: int = 4) -> dict | list | None:
        cached = await self._cache.get(url)
        if cached is not None:
            return cached
        try:
            to = aiohttp.ClientTimeout(total=timeout)
            async with aiohttp.ClientSession(timeout=to) as session:
                async with session.get(url, headers={"User-Agent": "Feroku/3.0"}) as resp:
                    if resp.status == 200:
                        data = await resp.json(content_type=None)
                        await self._cache.set(url, data)
                        return data
        except Exception:
            logger.debug("Failed to fetch JSON from %s", url, exc_info=True)
        return None

    async def _fetch_text(self, url: str, timeout: int = 4) -> str | None:
        cached = await self._cache.get(url)
        if cached is not None:
            return str(cached)
        try:
            to = aiohttp.ClientTimeout(total=timeout)
            async with aiohttp.ClientSession(timeout=to) as session:
                async with session.get(url, headers={"User-Agent": "Feroku/3.0"}) as resp:
                    if resp.status == 200:
                        text = (await resp.text()).strip()
                        await self._cache.set(url, text)
                        return text
        except Exception:
            logger.debug("Failed to fetch text from %s", url, exc_info=True)
        return None

    async def _get_rates(self) -> dict[str, float]:
        cached = await self._cache.get("rates_dict")
        if isinstance(cached, dict):
            return cached

        def positive(value):
            try:
                number = float(value)
            except (TypeError, ValueError, OverflowError):
                return None
            return number if math.isfinite(number) and number > 0 else None

        rates = {}
        fiat, crypto = await asyncio.gather(
            self._fetch_json("https://open.er-api.com/v6/latest/USD", timeout=4),
            self._fetch_json(
                "https://api.coingecko.com/api/v3/simple/price?ids=tether,the-open-network,bitcoin,ethereum,nano&vs_currencies=usd,rub",
                timeout=4,
            ),
        )
        er = fiat.get("rates") if isinstance(fiat, dict) else None
        if isinstance(er, dict) and (usd := positive(er.get("RUB"))):
            rates["USD"] = usd
            for symbol in ("EUR", "CNY", "KZT"):
                if price := positive(er.get(symbol)):
                    rates[symbol] = usd / price
        if isinstance(crypto, dict):
            for coin, symbol in (("tether", "USDT"), ("the-open-network", "TON"), ("bitcoin", "BTC"),
                                 ("ethereum", "ETH"), ("nano", "XNO")):
                entry = crypto.get(coin)
                if isinstance(entry, dict) and (price := positive(entry.get("rub"))):
                    rates[symbol] = price
        await self._cache.set("rates_dict", rates, ttl=600 if len(rates) == 9 else 30)
        return rates

    async def _account(self):
        return getattr(self._client, "feroku_me", None) or await self._client.get_me()

    async def _get_full_me(self):
        full = await self._cache.get("full_me")
        if full is None:
            try:
                me = await self._account()
                full = await self._client(GetFullUserRequest(me.id))
                await self._cache.set("full_me", full, ttl=60)
            except Exception:
                return None
        return full

    async def get_username(self, data=None) -> str:
        me = await self._account()
        return f"@{me.username}" if me and me.username else self.strings["no_val"]

    async def get_name(self, data=None) -> str:
        me = await self._account()
        return utils.escape_html(me.first_name or "") if me else self.strings["no_val"]

    async def get_surname(self, data=None) -> str:
        me = await self._account()
        return utils.escape_html(me.last_name or "") if me else ""

    async def get_bio(self, data=None) -> str:
        full = await self._get_full_me()
        bio = getattr(getattr(full, "full_user", None), "about", "") or self.strings["no_bio"]
        return utils.escape_html(bio)

    async def get_user_id(self, data=None) -> str:
        me = await self._account()
        return str(me.id) if me else self.strings["no_val"]

    async def get_phone_number(self, data=None) -> str:
        me = await self._account()
        phone = getattr(me, "phone", None)
        return str(phone) if phone else self.strings["no_val"]

    async def get_dc_id(self, data=None) -> str:
        try:
            return str(self._client.session.dc_id)
        except Exception:
            return self.strings["no_val"]

    async def get_amount_stars(self, data=None) -> str:
        try:
            res = await self._client(GetStarsStatusRequest(peer="me"))
            balance = res.balance
            if isinstance(balance, int):
                return str(balance)
            total = balance.amount * 10**9 + balance.nanos
            whole, fraction = divmod(abs(total), 10**9)
            return ("-" if total < 0 else "") + f"{whole}.{fraction:09d}".rstrip("0").rstrip(".")
        except Exception:
            return self.strings["no_val"]

    async def get_premium_check(self, data=None) -> str:
        me = await self._account()
        return "Premium" if getattr(me, "premium", False) else self.strings["no_premium"]

    async def get_me_link(self, data=None) -> str:
        me = await self._account()
        return f'<b><a href="tg://user?id={me.id}">{utils.escape_html(get_display_name(me))}</a></b>'

    async def _convert(self, source, target, precision, suffix):
        rates = await self._get_rates()
        values = {"RUB": 1.0, "STAR": STAR_USD * rates.get("USD", 0), **rates}
        if not values.get(source) or not values.get(target):
            return self.strings["no_val"]
        return f"{values[source] / values[target]:{precision}} {suffix}"

    async def get_dollars_in_rub(self, data=None) -> str:
        return await self._convert("USD", "RUB", ".2f", "₽")

    async def get_rub_in_dollars(self, data=None) -> str:
        return await self._convert("RUB", "USD", ".4f", "$")

    async def get_euros_in_rub(self, data=None) -> str:
        return await self._convert("EUR", "RUB", ".2f", "₽")

    async def get_rub_in_euros(self, data=None) -> str:
        return await self._convert("RUB", "EUR", ".4f", "€")

    async def get_yuan_in_rub(self, data=None) -> str:
        return await self._convert("CNY", "RUB", ".2f", "₽")

    async def get_tenge_in_rub(self, data=None) -> str:
        return await self._convert("KZT", "RUB", ".4f", "₽")

    async def get_rub_in_tenge(self, data=None) -> str:
        return await self._convert("RUB", "KZT", ".2f", "₸")

    async def get_usdt_in_rub(self, data=None) -> str:
        return await self._convert("USDT", "RUB", ".2f", "₽")

    async def get_rub_in_usdt(self, data=None) -> str:
        return await self._convert("RUB", "USDT", ".4f", "USDT")

    async def get_ton_in_rub(self, data=None) -> str:
        return await self._convert("TON", "RUB", ".2f", "₽")

    async def get_rub_in_ton(self, data=None) -> str:
        return await self._convert("RUB", "TON", ".4f", "TON")

    async def get_btc_in_rub(self, data=None) -> str:
        return await self._convert("BTC", "RUB", ",.0f", "₽")

    async def get_eth_in_rub(self, data=None) -> str:
        return await self._convert("ETH", "RUB", ",.0f", "₽")

    async def get_xno_in_rub(self, data=None) -> str:
        return await self._convert("XNO", "RUB", ".2f", "₽")

    async def get_stars_in_rub(self, data=None) -> str:
        return await self._convert("STAR", "RUB", ".2f", "₽")

    async def get_stars_in_ton(self, data=None) -> str:
        return await self._convert("STAR", "TON", ".5f", "TON")

    async def get_stars_in_usdt(self, data=None) -> str:
        return await self._convert("STAR", "USDT", ".4f", "USDT")

    async def get_host(self, data=None) -> str:
        if isinstance(data, dict):
            for k in ("host", "hostname"):
                if k in data and data[k] not in (None, ""):
                    return str(data[k])
        return socket.gethostname()

    async def get_user(self, data=None) -> str:
        if isinstance(data, dict) and "user" in data and data["user"] not in (None, ""):
            return str(data["user"])
        return getpass.getuser()

    async def get_kernel(self, data=None) -> str:
        return platform.release()

    async def get_os(self, data=None) -> str:
        try:
            with open("/etc/os-release", encoding="utf-8") as f:
                for line in f:
                    if line.startswith("PRETTY_NAME="):
                        return line.split("=", 1)[1].strip().strip('"')
        except OSError:
            pass
        return platform.system() + " " + platform.release()

    async def get_os_uptime(self, data=None) -> str:
        s = int(time.time() - psutil.boot_time())
        d, s = divmod(s, 86400)
        h, s = divmod(s, 3600)
        m, _ = divmod(s, 60)
        return f"{d}d {h}h {m}m" if d else f"{h}h {m}m" if h else f"{m}m"

    async def get_internet_usage(self, data=None) -> str:
        net = psutil.net_io_counters()
        return f"↑ {round(net.bytes_sent / (1024**3), 2)} GB │ ↓ {round(net.bytes_recv / (1024**3), 2)} GB"

    async def get_speedtest(self, data=None) -> str:
        return self.strings["no_val"]

    async def get_shell(self, data=None) -> str:
        return Path(os.environ.get("SHELL", "/bin/sh")).name

    async def get_gpu(self, data=None) -> str:
        return self.strings["no_val"]

    async def get_disk(self, data=None) -> str:
        disk = psutil.disk_usage("/")
        return f"{disk.used // (1024**3)} / {disk.total // (1024**3)} GB ({disk.percent}%)"

    async def get_local_ip(self, data=None) -> str:
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                sock.connect(("8.8.8.8", 80))
                return sock.getsockname()[0]
        except Exception:
            return "127.0.0.1"

    async def get_public_ip(self, data=None) -> str:
        return (await self._fetch_text("https://api.ipify.org", timeout=3)) or self.strings["no_val"]

    async def get_ip_info(self, data=None) -> str:
        result = await self._fetch_json("https://ipwho.is/", timeout=3)
        if not isinstance(result, dict) or result.get("success") is not True:
            return self.strings["no_val"]
        fields = (
            self._external_text(result, "ip"),
            self._external_text(result, "city"),
            self._external_text(result, "country"),
            self._external_text(result, "connection", "isp"),
        )
        return " · ".join(dict.fromkeys(v for v in fields if v != self.strings["no_val"])) or self.strings["no_val"]

    async def get_user_and_hostname(self, data=None) -> str:
        return f"{getpass.getuser()}@{socket.gethostname()}"

    async def get_battery(self, data=None) -> str:
        try:
            if bat := psutil.sensors_battery():
                plugged = " (AC)" if bat.power_plugged else ""
                return f"{round(bat.percent)}%{plugged}"
        except Exception:
            pass
        return self.strings["no_val"]

    async def get_cpu_usage(self, data=None) -> str:
        return str(round(psutil.cpu_percent(interval=None), 1))

    async def get_ram_usage(self, data=None) -> str:
        mem = psutil.virtual_memory()
        return f"{round(mem.used / (1024**3), 1)} / {round(mem.total / (1024**3), 1)} GB ({round(mem.percent)}%)"

    async def get_python_version(self, data=None) -> str:
        return sys.version.split()[0]

    async def get_telethon_version(self, data=None) -> str:
        return telethon.__version__

    async def get_layer(self, data=None) -> str:
        return str(telethon.tl.alltlobjects.LAYER)

    async def get_feroku_version(self, data=None) -> str:
        return ".".join(map(str, version.__version__))

    @staticmethod
    def _read_git():
        import git

        with git.Repo(Path(version.__file__).resolve().parents[1]) as repo:
            branch = None if repo.head.is_detached else repo.active_branch
            tracked = branch.tracking_branch() if branch else None
            result = {
                "hash": repo.head.commit.hexsha,
                "branch": branch.name if branch else "HEAD",
                "changed": len(repo.git.status("--porcelain").splitlines()),
            }
            if tracked and tracked.is_valid():
                counts = repo.git.rev_list("--left-right", "--count", f"HEAD...{tracked.path}")
                result["ahead"], result["behind"] = map(int, counts.split())
            return result

    async def _git_info(self):
        info = await self._cache.get("git_info")
        if info is None:
            try:
                info = await asyncio.to_thread(self._read_git)
            except Exception:
                info = {}
            await self._cache.set("git_info", info, ttl=10)
        return info

    async def get_build(self, data=None) -> str:
        commit = (await self._git_info()).get("hash")
        if not commit:
            return self.strings["no_val"]
        return f'<a href="https://github.com/i-execute/Feroku/commit/{commit}">#{commit[:7]}</a>'

    async def get_git_branch(self, data=None) -> str:
        return utils.escape_html((await self._git_info()).get("branch", version.branch))

    async def get_git_status(self, data=None) -> str:
        changed = (await self._git_info()).get("changed")
        if changed is None:
            return self.strings["no_val"]
        return self.strings["modified"].format(count=changed) if changed else self.strings["clean"]

    async def get_command_prefix(self, data=None) -> str:
        return utils.escape_html(self.get_prefix())

    async def get_upd(self, data=None) -> str:
        info = await self._git_info()
        if "behind" not in info:
            return self.strings["no_val"]
        if info["ahead"] and info["behind"]:
            return self.strings["diverged"]
        for key in ("ahead", "behind"):
            if info[key]:
                return self.strings[key].format(count=info[key])
        return self.strings["up_to_date"]

    async def get_uptime(self, data=None) -> str:
        if isinstance(data, dict) and "uptime" in data and data["uptime"] not in (None, ""):
            return str(data["uptime"])
        return utils.formatted_uptime()

    async def get_time(self, data=None) -> str:
        return datetime.now().strftime("%H:%M:%S")

    async def get_date(self, data=None) -> str:
        return datetime.now().strftime("%d.%m.%Y")

    async def get_day_of_the_week(self, data=None) -> str:
        return datetime.now().strftime("%A")

    async def get_data_and_time(self, data=None) -> str:
        return datetime.now().strftime("%d.%m.%Y %H:%M")

    async def get_data_and_time_and_day_of_the_week(self, data=None) -> str:
        return datetime.now().strftime("%d.%m.%Y %H:%M (%A)")

    async def get_moon_phase(self, data=None) -> str:
        now = datetime.now(timezone.utc)
        diff = now - datetime(2001, 1, 1, tzinfo=timezone.utc)
        phase = ((diff.total_seconds() / 86400.0) % 29.53058867) / 29.53058867
        if phase < 0.06 or phase > 0.94:
            return "New Moon"
        if phase < 0.24:
            return "Waxing Crescent"
        if phase < 0.26:
            return "First Quarter"
        if phase < 0.44:
            return "Waxing Gibbous"
        if phase < 0.56:
            return "Full Moon"
        if phase < 0.74:
            return "Waning Gibbous"
        if phase < 0.76:
            return "Last Quarter"
        return "Waning Crescent"

    async def get_zodiac_sign(self, data=None) -> str:
        now = datetime.now()
        day, month = now.day, now.month
        zodiacs = [
            (1, 20, "Capricorn"), (2, 19, "Aquarius"), (3, 20, "Pisces"),
            (4, 20, "Aries"), (5, 21, "Taurus"), (6, 21, "Gemini"),
            (7, 22, "Cancer"), (8, 23, "Leo"), (9, 23, "Virgo"),
            (10, 23, "Libra"), (11, 22, "Scorpio"), (12, 21, "Sagittarius"),
            (12, 31, "Capricorn"),
        ]
        for m, d, name in zodiacs:
            if (month, day) <= (m, d):
                return name
        return "Capricorn"

    def _external_text(self, obj, *keys):
        for key in keys:
            if isinstance(obj, dict):
                obj = obj.get(key)
            elif isinstance(obj, list) and key == 0 and obj:
                obj = obj[0]
            else:
                return self.strings["no_val"]
        if not isinstance(obj, (str, int, float)) or obj == "":
            return self.strings["no_val"]
        return escape(str(obj), quote=True)

    async def _weather(self, field, suffix=""):
        city = quote(str(self.config["CITY"] or "").strip(), safe="")
        result = await self._fetch_json(f"https://wttr.in/{city}?format=j1", timeout=3)
        path = ("weatherDesc", 0, "value") if field == "weatherDesc" else (field,)
        value = self._external_text(result, "current_condition", 0, *path)
        return value if value == self.strings["no_val"] else value + suffix

    async def get_weather(self, data=None) -> str:
        return await self._weather("weatherDesc")

    async def get_outdoor_temperature(self, data=None) -> str:
        return await self._weather("temp_C", "°C")

    async def get_weather_and_temperature(self, data=None) -> str:
        cond = await self.get_weather()
        temp = await self.get_outdoor_temperature()
        return ", ".join(v for v in (cond, temp) if v != self.strings["no_val"]) or self.strings["no_val"]

    async def _weather_icon(self, symbol):
        matches = await self._client(SearchCustomEmojiRequest(symbol, 0))
        ids = getattr(matches, "document_id", [])[:10]
        if ids:
            docs = await self._client(GetCustomEmojiDocumentsRequest(ids))
            for doc in docs:
                for attr in getattr(doc, "attributes", ()):
                    if isinstance(attr, DocumentAttributeCustomEmoji) and attr.alt.rstrip("\ufe0f") == symbol and doc.id in ids:
                        return f'<tg-emoji emoji-id="{doc.id}">{attr.alt}</tg-emoji>'
        return ""

    async def get_weather_emoji(self, data=None) -> str:
        code = await self._weather("weatherCode")
        if not re.fullmatch(r"[0-9]{3}", code):
            return self.strings["no_val"]
        code = int(code)
        groups = (
            ("clear", "BLACK SUN WITH RAYS", {113}),
            ("cloud", "CLOUD", {116, 119, 122}),
            ("fog", "FOG", {143, 248, 260}),
            ("storm", "THUNDER CLOUD AND RAIN", {200, 386, 389, 392, 395}),
            ("snow", "SNOWFLAKE", {179, 182, 185, 227, 230, 281, 284, 311, 314, 317, 320, 323, 326, 329, 332, 335, 338, 350, 362, 365, 368, 371, 374, 377}),
            ("rain", "CLOUD WITH RAIN", {176, 263, 266, 293, 296, 299, 302, 305, 308, 353, 356, 359}),
        )
        for name, symbol, codes in groups:
            if code not in codes:
                continue
            label = self.strings["weather_" + name]
            if not getattr(await self._account(), "premium", False):
                return label
            key = "weather_icon:" + name
            icon = await self._cache.get(key)
            if icon is None:
                try:
                    icon = await asyncio.wait_for(self._weather_icon(lookup(symbol)), 4)
                except (OSError, asyncio.TimeoutError, telethon.errors.RPCError):
                    icon = ""
                await self._cache.set(key, icon, ttl=86400 if icon else 300)
            return icon or label
        return self.strings["no_val"]

    async def get_feels_like(self, data=None) -> str:
        return await self._weather("FeelsLikeC", "°C")

    async def get_humidity(self, data=None) -> str:
        return await self._weather("humidity", "%")

    async def get_pressure(self, data=None) -> str:
        try:
            return f"{round(float(await self._weather('pressure')) * 0.750062)} mmHg"
        except (ValueError, OverflowError):
            return self.strings["no_val"]

    async def get_wind_speed(self, data=None) -> str:
        return await self._weather("windspeedKmph", " km/h")

    async def get_my_crypto_address(self, data=None) -> str:
        return str(self.config["MY_CRYPTO_ADDRESS"]) or self.strings["no_val"]

    async def get_my_card_number(self, data=None) -> str:
        return str(self.config["MY_CARD_NUMBER"]) or self.strings["no_val"]

    async def get_my_donate_site(self, data=None) -> str:
        return str(self.config["MY_DONATE_SITE"]) or self.strings["no_val"]

    async def get_my_channel(self, data=None) -> str:
        return str(self.config["MY_CHANNEL"]) or self.strings["no_val"]

    async def get_my_social_network(self, data=None) -> str:
        return str(self.config["MY_SOCIAL_NETWORK"]) or self.strings["no_val"]

    async def get_github_repos(self, data=None) -> str:
        user = str(self.config["GITHUB_USER"]).strip()
        if user:
            gh = await self._fetch_json(f"https://api.github.com/users/{quote(user)}", timeout=3)
            if isinstance(gh, dict):
                return str(gh.get("public_repos", self.strings["no_val"]))
        return self.strings["no_val"]

    async def get_github_followers(self, data=None) -> str:
        user = str(self.config["GITHUB_USER"]).strip()
        if user:
            gh = await self._fetch_json(f"https://api.github.com/users/{quote(user)}", timeout=3)
            if isinstance(gh, dict):
                return str(gh.get("followers", self.strings["no_val"]))
        return self.strings["no_val"]

    async def get_random_fact(self, data=None) -> str:
        fact = await self._fetch_json("https://uselessfacts.jsph.pl/random.json?language=en", timeout=3)
        return self._external_text(fact, "text")

    async def get_quote(self, data=None) -> str:
        q = await self._fetch_json("https://api.quotable.io/random", timeout=3)
        content = self._external_text(q, "content")
        author = self._external_text(q, "author")
        return f"«{content}» - {author}" if content != self.strings["no_val"] else content

    async def get_joke(self, data=None) -> str:
        return random.choice(self.strings["jokes"].splitlines())

    async def get_advice(self, data=None) -> str:
        adv = await self._fetch_json("https://api.adviceslip.com/advice", timeout=3)
        return self._external_text(adv, "slip", "advice")

    async def get_cat_fact(self, data=None) -> str:
        cat = await self._fetch_json("https://meowfacts.herokuapp.com/", timeout=3)
        return self._external_text(cat, "data", 0)

    async def get_kanye_quote(self, data=None) -> str:
        kanye = await self._fetch_json("https://api.kanye.rest/", timeout=3)
        return self._external_text(kanye, "quote")

    async def get_affirmation(self, data=None) -> str:
        return random.choice(self.strings["affirmations"].splitlines())

    @loader.command(
        ru_doc="Показать статус и системную информацию Feroku.",
        en_doc="Show Feroku runtime, status bar and placeholders.",
    )
    async def info(self, message: Message):
        """Show Feroku runtime, status bar and placeholders."""
        start = time.perf_counter()
        loading = f"<b>{self.strings['fetching']}</b>"
        banner_raw = str(self.config["BANNER_URL"]).strip() if self.config["BANNER_URL"] else ""
        rich = bool(self.config["RICH_MODE"])
        if rich:
            status = await utils.answer(message, loading, rich_message=_rich_html(loading))

        custom = self.config["CUSTOM_MESSAGE"]
        template = str(custom) if custom else (self.strings["rich_status_bar"] if rich else self.strings["default_status_bar"])

        if custom:
            for old, new in LEGACY_FIELDS.items():
                template = template.replace(old, new)

        data = {
            "ping": round((time.perf_counter() - start) * 1000, 2),
            "uptime": utils.formatted_uptime(),
        }
        data = await utils.get_placeholders(data, template)
        if "{img}" in template:
            data["img"] = f'<figure><img src="{escape(banner_raw, quote=True)}"/></figure>' if banner_raw else ""

        def repl(match):
            key = match.group(1)
            return str(data.get(key, f"{{{key}}}"))

        rendered = re.sub(r"\{([a-zA-Z0-9_]+)\}", repl, template)

        if rich:
            if getattr(status, "inline_manager", None) is not None:
                await status.edit(rich_html=_rich_html(rendered))
                return
            await utils.answer_with_media_fallback(
                message,
                rich_message=_rich_html(rendered),
                reply_to=getattr(message, "reply_to_msg_id", None),
            )
            return

        preview_media = banner_raw or None
        if banner_raw and self.config["QUOTE_MEDIA"]:
            preview_media = InputMediaWebPage(url=banner_raw, optional=True, force_large_media=True)

        await utils.answer_with_media_fallback(
            message,
            rendered,
            file=preview_media,
            reply_to=getattr(message, "reply_to_msg_id", None),
            invert_media=bool(self.config["INVERT_MEDIA"]),
            link_preview=True,
        )
