import contextlib
import copy
import json
import logging
import math
import os
import re
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlparse, urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    NonNegativeFloat,
    PositiveFloat,
    PrivateAttr,
    StrictBool,
    StrictFloat,
    StrictInt,
    StrictStr,
    field_validator,
    model_validator,
)

logger = logging.getLogger(__name__)


# Every model that holds a float sets ``allow_inf_nan=False``. Without it, inf
# and nan pass a plain bound (``nan`` fails every comparison, and ``inf``
# satisfies a non-negative one), and json.dump then writes the non-standard
# Infinity or NaN token that strict JSON clients reject.

_CHANNEL_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_]{0,24}$")
_KICK_CHANNEL_RE = re.compile(
    r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,24}$"
)  # slug: 1-25 chars, starts alphanumeric, then alphanumeric/_/-
# A Nico channel is a user id (digits), a community id (co + digits),
# or a one-time program id (lv + digits).
_NICO_CHANNEL_RE = re.compile(r"^(?:[0-9]+|co[0-9]+|lv[0-9]+)$")
_PROXY_RE = re.compile(r"^(https?|httpproxy)://")

KICK_PREFIX = "kick:"
TWITCH_PREFIX = "twitch:"
NICO_PREFIX = "nico:"
AUDIO_ONLY_QUALITY = "audio_only"

OutputMode = Literal["disk", "youtube", "both", "telegram", "telegram_both"]

#: Output modes that send the capture to a YouTube restream.
YOUTUBE_MODES = ("youtube", "both")

#: Output modes that send the capture to a Telegram live stream.
TELEGRAM_MODES = ("telegram", "telegram_both")

#: Output modes that also write the capture to a disk file.
DISK_MODES = ("disk", "both", "telegram_both")

#: Config keys that moved from kick.webhook to the endpoint section.
_LEGACY_ENDPOINT_KEYS = (
    "enabled",
    "listen_host",
    "listen_port",
    "public_url",
)

#: Path of the Kick webhook receiver on the endpoint.
WEBHOOK_PATH = "/kick/webhook"

#: Path prefix of the control API on the endpoint.
API_PATH = "/api/v1"


#: Guards every read and write of the shared config. Reentrant, because
#: ``apply_config_change`` holds it across the nested ``save_config`` call.
_CONFIG_LOCK = threading.RLock()


def is_kick_channel(channel: str) -> bool:
    return channel.startswith(KICK_PREFIX)


def is_nico_channel(channel: str) -> bool:
    return channel.startswith(NICO_PREFIX)


def is_nico_program_channel(channel: str) -> bool:
    """True for a one-time Nico program channel (nico:lv<program id>)."""
    return channel.startswith(f"{NICO_PREFIX}lv")


def telegram_enabled(config: AppConfig) -> bool:
    """True when the Telegram bot has its admin id and its token.

    A zero id or a blank token disables the bot. The web panel then
    controls the app, and both can run at once when all values exist.
    """
    return config.telegram_user_id > 0 and bool(config.bot_telegram_api.strip())


def parse_hours(text: str) -> float | None:
    """Hours from text like ``11``, ``11.5``, ``11:50``, or ``11h50m``.

    A colon form and an ``h``/``m`` form both read as hours and minutes, so
    a split length near the 12-hour archive limit is easy to type. ``None``
    means the text is not a value. A negative value is returned as it is:
    the caller rejects it with its own message.
    """
    raw = text.strip().lower().replace(" ", "")
    if not raw:
        return None
    if raw.endswith("m") and "h" not in raw:
        try:
            minutes = float(raw[:-1])
        except ValueError:
            return None
        if not math.isfinite(minutes) or minutes < 0 or minutes >= 60:
            return None
        return minutes / 60
    if raw.endswith("h") or raw.endswith("m"):
        hours_text, _, rest = raw.partition("h")
        minutes_text = rest[:-1] if rest.endswith("m") else rest
        if not hours_text:
            hours_text = "0"
        try:
            hours = float(hours_text)
            minutes = float(minutes_text) if minutes_text else 0.0
        except ValueError:
            return None
        if not math.isfinite(hours) or not math.isfinite(minutes) or minutes >= 60:
            return None
        return hours + minutes / 60
    if ":" in raw:
        hours_text, _, minutes_text = raw.partition(":")
        try:
            hours = float(hours_text or 0)
            minutes = float(minutes_text)
        except ValueError:
            return None
        if not math.isfinite(hours) or not math.isfinite(minutes) or minutes >= 60:
            return None
        return hours + minutes / 60
    try:
        return float(raw)
    except ValueError:
        return None


def format_hours(hours: float) -> str:
    """``11.83`` as ``11h50m``, and a whole value as ``11h``."""
    if hours <= 0:
        return "0"
    whole = int(hours)
    minutes = round((hours - whole) * 60)
    if minutes == 60:
        whole += 1
        minutes = 0
    if minutes == 0:
        return f"{whole}h"
    if whole == 0:
        return f"{minutes}m"
    return f"{whole}h{minutes:02d}m"


def bare_name(channel: str) -> str:
    """Channel identity without the platform prefix, for example kick:xqc -> xqc."""
    for prefix in (KICK_PREFIX, TWITCH_PREFIX, NICO_PREFIX):
        if channel.startswith(prefix):
            return channel[len(prefix) :]
    return channel


def channel_url(channel: str, login: str | None = None) -> str:
    """Return the public profile URL for notifications.

    ``login`` overrides the name in a Twitch channel key. The monitor
    passes the current login of a renamed account, so the URL and the
    stream resolve keep working while the stored key still holds the
    old name.
    """
    if is_kick_channel(channel):
        return f"https://kick.com/{bare_name(channel)}"
    if is_nico_channel(channel):
        bare = bare_name(channel)
        if bare.startswith(("co", "lv")):
            return f"https://live.nicovideo.jp/watch/{bare}"
        return f"https://live.nicovideo.jp/watch/user/{bare}"
    return f"https://twitch.tv/{login or bare_name(channel)}"


def effective_quality(config: AppConfig, channel: str) -> str:
    """Per-channel quality override, or the global preferred_quality."""
    return config.channel_preferred_qualities.get(channel, config.preferred_quality)


#: Longest accepted category name, in characters. Twitch and Kick names
#: are short. The bound keeps a typo from storing a paragraph.
MAX_CATEGORY_LEN = 100

#: Most categories stored for one channel. The bound keeps the config
#: file small and the match loop cheap.
MAX_CATEGORIES_PER_CHANNEL = 50


def effective_categories(config: AppConfig, channel: str) -> list[str] | None:
    """Category filter of a channel, or None when it records everything."""
    cats = config.channel_categories.get(channel)
    return list(cats) if cats is not None else None


def category_allowed(config: AppConfig, channel: str, category: str | None) -> bool:
    """True when the channel records the given category.

    A channel without a filter records every category. A channel with a
    filter records only its listed categories. The match ignores case
    and edge spaces. A missing or blank category never matches a filter.
    """
    allowed = config.channel_categories.get(channel)
    if not allowed:
        return True
    if category is None:
        return False
    name = category.strip()
    if not name:
        return False
    lowered = name.lower()
    return any(entry.lower() == lowered for entry in allowed)


def normalize_channel_name(name: str) -> str | None:
    """Canonical monitored-channel identity, or None when invalid.

    Accepts bare names, platform-prefixed names, and profile URLs. The
    canonical form carries a platform prefix. bare, twitch:<x>, and
    https://twitch.tv/x map to twitch:<x.lower()>. kick:<x> and
    https://kick.com/x map to kick:<x.lower()>. Twitch and Kick treat
    their logins as case-insensitive, so the lower case form keeps one
    channel from entering the config twice."""
    name = name.strip()
    if name.startswith(("http://", "https://")):
        try:
            parts = urlsplit(name)
        except ValueError:
            return None
        host = (parts.hostname or "").lower()
        path = parts.path.strip("/")
        if host in ("twitch.tv", "www.twitch.tv"):
            return f"twitch:{path.lower()}" if _CHANNEL_RE.match(path) else None
        if host in ("kick.com", "www.kick.com"):
            return f"kick:{path.lower()}" if _KICK_CHANNEL_RE.match(path) else None
        if host == "live.nicovideo.jp":
            return _nico_url_channel(path)
        return None
    lower = name.lower()
    if lower.startswith("kick:"):
        bare = name[len(KICK_PREFIX) :]
        return f"kick:{bare.lower()}" if _KICK_CHANNEL_RE.match(bare) else None
    if lower.startswith("twitch:"):
        bare = name[len(TWITCH_PREFIX) :]
        return f"twitch:{bare.lower()}" if _CHANNEL_RE.match(bare) else None
    if lower.startswith("nico:"):
        bare = lower[len(NICO_PREFIX) :]
        return f"nico:{bare}" if _NICO_CHANNEL_RE.match(bare) else None
    return f"twitch:{name.lower()}" if _CHANNEL_RE.match(name) else None


def _nico_url_channel(path: str) -> str | None:
    """Canonical nico channel of a live.nicovideo.jp watch path, or None.

    The channel forms count: ``watch/user/<user id>``,
    ``watch/co<community id>``, and ``watch/lv<program id>``. A program
    path names one program, so it maps to a one-time program channel.
    Every other path on the host returns None.
    """
    segments = path.split("/")
    if len(segments) == 3 and segments[0] == "watch" and segments[1] == "user" and segments[2].isdigit():
        return f"nico:{segments[2]}"
    if len(segments) == 2 and segments[0] == "watch" and _NICO_CHANNEL_RE.match(segments[1]):
        return f"nico:{segments[1]}"
    return None


def _normalize_channel_map[V](raw: dict[str, V], setting: str) -> dict[str, V]:
    """Map each key through normalize_channel_name. Reject bad names."""
    normalized: dict[str, V] = {}
    for key, value in raw.items():
        norm = normalize_channel_name(key)
        if norm is None:
            msg = f"Invalid channel name in {setting}: {key!r}"
            raise ValueError(msg)
        if norm in normalized:
            msg = f"Duplicate channel: {norm!r}"
            raise ValueError(msg)
        normalized[norm] = value
    return normalized


class YouTubeConfig(BaseModel):
    model_config = ConfigDict(validate_assignment=True, allow_inf_nan=False)

    privacy_status: Literal["public", "unlisted", "private"] = "unlisted"
    client_secrets_file: str = Field("client_secret.json", min_length=1)
    #: Let YouTube end a broadcast when the encoder goes silent (about
    #: 90 s). The app ends each broadcast itself: at stream end, at hold
    #: end, and at a split handover. So the default is off. A short feed
    #: stall, such as a segment gap, then keeps the same broadcast and
    #: the same link. orphan_cleanup_hours below covers broadcasts that
    #: a crash leaves behind.
    enable_auto_stop: StrictBool = False
    #: End old broadcasts that this app made and that no recording or
    #: hold owns. A broadcast counts as old when its ingest has no data
    #: for this many hours. Only broadcasts with the app marker in the
    #: description count. Broadcasts from other tools stay safe. 0 turns
    #: the sweep off.
    orphan_cleanup_hours: NonNegativeFloat = 3
    hold_seconds: NonNegativeFloat = 0
    #: Send a channel in youtube mode to its Telegram channel while
    #: YouTube blocks new broadcasts: the daily create budget is full,
    #: or the quick-end backoff runs. The recording runs as a normal
    #: Telegram restream to the end, and the next start tries YouTube
    #: again. A both channel never falls back: it already keeps a disk
    #: copy. Needs a Telegram live streamer.
    fallback_to_telegram: StrictBool = False
    #: Split one long restream into a chain of broadcasts of at most this
    #: many hours each, with a hot handover. 0 keeps one broadcast for the
    #: whole stream. YouTube archives a broadcast of 12 hours or less, and
    #: it may capture nothing longer, so 11 is the useful value.
    max_broadcast_hours: NonNegativeFloat = 0
    #: Copy the source audio track to YouTube (`copy`), or re-encode it to
    #: AAC 160k (`encode`). Twitch, Kick, and Niconico renditions carry AAC audio, so
    #: `copy` needs no audio encoder per restream and many simultaneous
    #: restreams cost much less CPU. A copy-mode feeder that dies at once
    #: falls back to one encode-mode feeder. Set `encode` for a source
    #: with no AAC track.
    audio_mode: Literal["copy", "encode"] = "copy"

    @field_validator("max_broadcast_hours")
    @classmethod
    def _round_split_length(cls, v: NonNegativeFloat) -> NonNegativeFloat:
        """Keep the split length to the second, the precision of the timer.

        A hand edit can carry a long decimal from a minutes-to-hours
        conversion (11:50 -> 11.833333333). Rounded to the second, the
        entry stays readable, and unchanged by a later save.
        """
        return round(v, 4)


class UpdateCheckConfig(BaseModel):
    model_config = ConfigDict(validate_assignment=True, allow_inf_nan=False)

    enabled: StrictBool = True
    interval_hours: PositiveFloat = 24


class DiskConfig(BaseModel):
    model_config = ConfigDict(validate_assignment=True, allow_inf_nan=False)

    max_total_gb: NonNegativeFloat = 0
    check_interval_s: PositiveFloat = 60
    delete_oldest: StrictBool = True


class EventSubConfig(BaseModel):
    model_config = ConfigDict(validate_assignment=True)

    enabled: StrictBool = True


class EndpointConfig(BaseModel):
    """Public endpoint: the HTTP listener and its public URL.

    The Kick webhook receiver and the control API are both served here, so
    the endpoint is not tied to either feature. Tunnels are user-managed:
    point a reverse proxy or tailnet serve at the listener and paste the
    public URL below.
    """

    model_config = ConfigDict(validate_assignment=True)

    enabled: StrictBool = False
    listen_host: str = Field("127.0.0.1", min_length=1)
    listen_port: StrictInt = Field(8787, ge=1, le=65535)
    public_url: StrictStr = ""

    @model_validator(mode="after")
    def _require_public_url_when_enabled(self) -> EndpointConfig:
        if self.enabled:
            parts = urlparse(self.public_url)
            if parts.scheme not in ("http", "https") or not parts.hostname:
                msg = "endpoint.public_url is required when endpoint.enabled is true"
                raise ValueError(msg)
        return self


class KickWebhookConfig(BaseModel):
    """Kick webhook receiver: live/offline events, chat, and subscriptions."""

    model_config = ConfigDict(validate_assignment=True)

    enabled: StrictBool = False
    setup_notified: StrictBool = False
    #: Bind of the webhook-only listener. The public proxy targets this
    #: port. It serves POST /kick/webhook and nothing else, so the panel
    #: never shares a port with the public internet.
    listen_host: str = Field("127.0.0.1", min_length=1)
    listen_port: StrictInt = Field(8788, ge=1, le=65535)
    #: Separate public entry for Kick deliveries. Empty follows the endpoint
    #: URL. Set it when the endpoint serves a tailnet (or localhost) that
    #: Kick cannot reach: the panel keeps its address while Kick delivers
    #: to this one. The app manages no tunnel for it: run your own reverse
    #: proxy and paste its URL here.
    public_url: StrictStr = ""

    @model_validator(mode="after")
    def _require_usable_public_url(self) -> KickWebhookConfig:
        """A set Kick entry must be a public http(s) URL with a hostname.

        Values like ``https://`` (no host) would otherwise save as success
        and silently never receive events.
        """
        if not self.public_url.strip():
            return self
        parts = urlparse(self.public_url)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            msg = "kick.webhook.public_url must be an http(s) URL with a hostname, or empty to follow the endpoint"
            raise ValueError(msg)
        return self


class KickConfig(BaseModel):
    model_config = ConfigDict(validate_assignment=True)

    client_id: str = ""
    client_secret: str = ""
    record_chat: StrictBool = True
    webhook: KickWebhookConfig = KickWebhookConfig()


class NicoConfig(BaseModel):
    """Niconico live: push detection and streamlink retrieval.

    One account session drives both paths. The push listener uses it
    to register for live-start notifications, and the stream resolver
    passes it to the streamlink nicolive plugin as its login. Keep the
    values in env vars, like the other secrets.

    A session dies over time. With ``email`` and ``password`` set,
    the app logs in again when a call reads as an auth failure, and
    the fresh session replaces the configured one. Without them, a
    dead session stays dead until you set a fresh ``user_session``.
    """

    model_config = ConfigDict(validate_assignment=True)

    enabled: StrictBool = False
    user_session: str = ""
    email: str = ""
    password: str = ""
    #: Push subscription state, stored next to config.json. The file
    #: holds the push private key, so the app writes it with mode 0600.
    push_state_file: str = Field("nico_push.json", min_length=1)
    #: Session state, stored next to config.json. A re-login writes
    #: the fresh session here, so a restart keeps it and it wins over
    #: the configured ``user_session``. The file holds a live session,
    #: so the app writes it with mode 0600.
    session_state_file: str = Field("nico_session.json", min_length=1)


class ApiConfig(BaseModel):
    """Control API served on the private listener under /api/v1."""

    model_config = ConfigDict(validate_assignment=True)

    enabled: StrictBool = False
    key: str = ""


class WebConfig(BaseModel):
    """Browser control panel served on the private listener at the domain root.

    The panel replaces the Telegram bot: it needs no Telegram token. It
    shares the private listener with the control API, so it runs while
    any of them is enabled. The password never reaches disk:
    only its PBKDF2 hash is stored. Use ``stream-archive-setup-web`` to
    set it. The first boot with the panel on stores a generated secret in
    ``session_secret``, so logins survive restarts. Live sessions live in
    ``web_sessions.json`` next to config.json.
    """

    model_config = ConfigDict(validate_assignment=True)

    enabled: StrictBool = False
    password_hash: StrictStr = ""
    session_secret: StrictStr = ""


class MtprotoConfig(BaseModel):
    """MTProto uploader: send recordings over MTProto, past the Bot API limit.

    The Bot API allows 50 MB uploads. The MTProto client logs in with the
    same bot token and sends files up to 2 GiB. The api id and the api hash
    identify the app: keep them in env vars, like the bot token.
    """

    model_config = ConfigDict(validate_assignment=True)

    enabled: StrictBool = False
    api_id: int = Field(0, ge=0)
    api_hash: StrictStr = ""
    session: str = Field("mtproto.session", min_length=1)

    @model_validator(mode="after")
    def _require_creds_when_enabled(self) -> MtprotoConfig:
        if self.enabled and (self.api_id <= 0 or not self.api_hash.strip()):
            msg = "mtproto.api_id and mtproto.api_hash are required when mtproto.enabled is true"
            raise ValueError(msg)
        return self


class TelegramLiveConfig(BaseModel):
    """Telegram live restream: send captures to Telegram channels.

    A user account runs this feature, not the bot. Bots cannot create a
    channel, start a live stream, or read its RTMP address. The account
    must own or manage each target channel. The api id and the api hash
    identify the app: keep them in env vars, like the bot token. Run
    ``stream-archive-setup-telegram-live`` once to log the account in.
    The session file then holds the login.
    """

    model_config = ConfigDict(validate_assignment=True)

    enabled: StrictBool = False
    api_id: int = Field(0, ge=0)
    api_hash: StrictStr = ""
    session: str = Field("telegram_live.session", min_length=1)
    #: Create the target channel when a monitored channel has none yet.
    #: The new channel is private. The app stores its peer id in
    #: ``channel_telegram_peers`` at once, so a restart reuses it.
    auto_create_channels: StrictBool = True
    #: Start the Telegram server-side recording with each live stream.
    #: The file lands in the account's Saved Messages when the stream
    #: ends. Off by default: a long stream can pass the file size cap.
    record: StrictBool = False
    #: Append the start time to each live stream title, in the app
    #: timezone: "author - title (2026-11-24 12:31 JST)".
    title_timestamp: StrictBool = True
    #: Post the finished chat log file to the Telegram channel when a
    #: Telegram restream ends. Needs record_chat; without a chat file
    #: there is nothing to post.
    post_chat_log: StrictBool = True
    #: Forward the server-side recording to the Telegram channel when
    #: it lands in Saved Messages after the stream ends. Needs record;
    #: the forwarded post is the channel's archive copy and its link
    #: goes to the operator notification. Saved Messages itself has no
    #: shareable link.
    forward_recording: StrictBool = True
    #: Hold a live call open for this many seconds after an ingest
    #: failure, so the next start feeds the same call instead of a new
    #: one. Telegram keeps an unfed call open and keeps its server
    #: recording running, so no keep-alive feed is needed. 0 turns the
    #: whole resume feature off: a failed ingest then ends the call at
    #: once, as before.
    resume_hold_seconds: NonNegativeFloat = 0
    #: Feeder respawns per ingest failure stretch before the capture
    #: gives up and the hold above takes over. A stretch of healthy
    #: feeding resets the count.
    resume_max_retries: StrictInt = Field(3, ge=0)
    #: Wait this long before each feeder respawn.
    resume_retry_delay_seconds: NonNegativeFloat = 5
    #: Copy the source audio track to Telegram (`copy`), or re-encode it
    #: to AAC 160k (`encode`). Twitch, Kick, and Niconico renditions
    #: carry AAC audio, so `copy` needs no audio encoder per restream. A
    #: copy-mode feeder that dies at once falls back to one encode-mode
    #: feeder. Set `encode` for a source with no AAC track.
    audio_mode: Literal["copy", "encode"] = "copy"

    @model_validator(mode="after")
    def _require_creds_when_enabled(self) -> TelegramLiveConfig:
        if self.enabled and (self.api_id <= 0 or not self.api_hash.strip()):
            msg = "telegram_live.api_id and telegram_live.api_hash are required when telegram_live.enabled is true"
            raise ValueError(msg)
        return self


class RecordingClaim(BaseModel):
    """One finished stream segment that may still get a recording.

    A Saved Messages recording carries no channel name, so the app
    matches it by duration. A segment that ended recently and has a
    near-equal duration makes another channel's pick ambiguous. The
    app stores claims for 30 minutes past the end and then drops
    them. The store survives restarts, which is when mass segment
    ends happen.
    """

    model_config = ConfigDict(validate_assignment=True)

    channel: StrictStr
    duration_s: StrictFloat = Field(ge=0)
    ended_at: StrictInt = Field(ge=0)


class AppConfig(BaseModel):
    """Typed, validated view of config.json.

    All optional settings carry the same defaults the dict-based validator
    applied. Required keys missing from the file fail validation with a
    pydantic.ValidationError (a ValueError subclass).
    """

    model_config = ConfigDict(validate_assignment=True, allow_inf_nan=False)

    # required
    # telegram_user_id 0 and an empty bot_telegram_api disable the bot.
    # The web panel then controls the app. Both can run at once.
    telegram_user_id: StrictInt
    bot_telegram_api: str
    twitch_client_id: str = Field(min_length=1)
    twitch_client_secret: str = Field(min_length=1)
    # Empty is valid: a setup can skip channels and add them later, and
    # removing the last monitored channel is allowed everywhere.
    channels: list[str]
    proxy_list: list[str] = Field(min_length=1)
    monitoring_interval: PositiveFloat
    timezone: str = Field(min_length=1)
    plugin_dir: str = Field(min_length=1)
    recording_dir: str = Field(min_length=1)

    # optional with defaults
    retention_days: NonNegativeFloat = 0
    output_mode: OutputMode = "disk"
    channel_output_modes: dict[str, OutputMode] = {}
    channel_youtube_hold_seconds: dict[str, NonNegativeFloat] = {}
    channel_youtube_vod_upload: dict[str, StrictBool] = {}
    #: Monitored channel -> Telegram channel peer id (marked, -100...).
    #: One Telegram channel can hold one live stream at a time, so each
    #: monitored channel needs its own entry for parallel restreams.
    channel_telegram_peers: dict[str, StrictInt] = {}
    #: Monitored channel -> profile image URL last set as the Telegram
    #: channel photo. The streamer compares it with the live URL at each
    #: stream start, so a new broadcaster icon is picked up once.
    channel_telegram_icon_urls: dict[str, StrictStr] = {}
    #: Fingerprints ("<size>:<duration>") of Saved Messages recordings
    #: already forwarded to a channel. Telegram can deliver one
    #: recording more than once, and the fingerprint is the only thing
    #: that tells two deliveries apart, so a stored one never forwards
    #: again. The app trims the list to the newest 200.
    telegram_forwarded_recording_keys: list[StrictStr] = []
    #: Recent stream segments that may still get a Saved Messages
    #: recording. The app maintains this list; see RecordingClaim.
    telegram_recording_claims: list[RecordingClaim] = []
    channel_preferred_qualities: dict[str, str] = {}
    channel_categories: dict[str, list[str]] = {}
    #: Monitored Twitch channel -> numeric Twitch user id. The id never
    #: changes, so it anchors tracking: /add resolves it, the monitor
    #: backfills it for entries that predate it, and a login rename is
    #: followed through it. The app maintains this map.
    channel_twitch_ids: dict[str, StrictStr] = {}
    youtube: YouTubeConfig = YouTubeConfig()
    update_check: UpdateCheckConfig = UpdateCheckConfig()
    preferred_quality: str = Field("best", min_length=1)
    max_concurrent_recordings: NonNegativeFloat = 0
    max_concurrent_youtube_streams: NonNegativeFloat = 0
    max_concurrent_telegram_streams: NonNegativeFloat = 0
    record_chat: StrictBool = True
    chat_dir: str = Field("chat", min_length=1)
    disk: DiskConfig = DiskConfig()
    eventsub: EventSubConfig = EventSubConfig()
    endpoint: EndpointConfig = EndpointConfig()
    mtproto: MtprotoConfig = MtprotoConfig()
    telegram_live: TelegramLiveConfig = TelegramLiveConfig()
    kick: KickConfig = KickConfig()
    nico: NicoConfig = NicoConfig()
    api: ApiConfig = ApiConfig()
    web: WebConfig = WebConfig()
    _workdir: Path = PrivateAttr()
    _config_path: Path = PrivateAttr()
    #: Config path -> (placeholder text, value at load time, after validation).
    _env_placeholders: dict[tuple[Any, ...], tuple[str, Any]] = PrivateAttr(default_factory=dict)

    @property
    def workdir(self) -> Path:
        """Bound working directory. Raise when the config is unbound."""
        with _CONFIG_LOCK:
            return _bound(self, "_workdir", "a working directory")

    @property
    def config_path(self) -> Path:
        """Bound source path. Raise when the config is unbound."""
        with _CONFIG_LOCK:
            return _bound(self, "_config_path", "a config path")

    @field_validator("channels")
    @classmethod
    def _normalize_channels(cls, v: list[str]) -> list[str]:
        normalized = []
        for ch in v:
            norm = normalize_channel_name(ch)
            if norm is None:
                msg = f"Invalid channel name: {ch!r}"
                raise ValueError(msg)
            if norm in normalized:
                msg = f"Duplicate channel: {norm!r}"
                raise ValueError(msg)
            normalized.append(norm)
        return normalized

    @field_validator("proxy_list")
    @classmethod
    def _valid_proxies(cls, v: list[str]) -> list[str]:
        for proxy in v:
            if not _PROXY_RE.match(proxy):
                msg = f"Invalid proxy URL: {proxy!r}"
                raise ValueError(msg)
            if not urlparse(proxy).hostname:
                msg = f"Invalid proxy URL: {proxy!r}"
                raise ValueError(msg)
        return v

    @field_validator("channel_output_modes")
    @classmethod
    def _normalize_output_mode_keys(cls, v: dict[str, OutputMode]) -> dict[str, OutputMode]:
        return _normalize_channel_map(v, "channel_output_modes")

    @field_validator("channel_preferred_qualities")
    @classmethod
    def _normalize_quality_keys(cls, v: dict[str, str]) -> dict[str, str]:
        for ch, quality in v.items():
            if not quality.strip():
                msg = f"channel_preferred_qualities.{ch} must be a non-empty quality string"
                raise ValueError(msg)
            if quality.strip().lower() == "default":
                msg = f"channel_preferred_qualities.{ch}: 'default' clears an override, so it is not a value"
                raise ValueError(msg)
        return _normalize_channel_map(v, "channel_preferred_qualities")

    @field_validator("channel_youtube_hold_seconds")
    @classmethod
    def _normalize_hold_keys(cls, v: dict[str, NonNegativeFloat]) -> dict[str, NonNegativeFloat]:
        return _normalize_channel_map(v, "channel_youtube_hold_seconds")

    @field_validator("channel_youtube_vod_upload")
    @classmethod
    def _normalize_vod_upload_keys(cls, v: dict[str, StrictBool]) -> dict[str, StrictBool]:
        return _normalize_channel_map(v, "channel_youtube_vod_upload")

    @field_validator("channel_telegram_icon_urls")
    @classmethod
    def _normalize_telegram_icon_keys(cls, v: dict[str, StrictStr]) -> dict[str, StrictStr]:
        return _normalize_channel_map(v, "channel_telegram_icon_urls")

    @field_validator("channel_twitch_ids")
    @classmethod
    def _normalize_twitch_id_keys(cls, v: dict[str, StrictStr]) -> dict[str, StrictStr]:
        for ch, user_id in v.items():
            if not user_id.isdigit():
                msg = f"channel_twitch_ids.{ch} must be a numeric Twitch user id"
                raise ValueError(msg)
        return _normalize_channel_map(v, "channel_twitch_ids")

    @field_validator("channel_telegram_peers")
    @classmethod
    def _normalize_telegram_peer_keys(cls, v: dict[str, StrictInt]) -> dict[str, StrictInt]:
        for ch, peer in v.items():
            if peer == 0:
                msg = f"channel_telegram_peers.{ch} must be a non-zero Telegram peer id"
                raise ValueError(msg)
        return _normalize_channel_map(v, "channel_telegram_peers")

    @field_validator("channel_categories")
    @classmethod
    def _normalize_category_keys(cls, v: dict[str, list[str]]) -> dict[str, list[str]]:
        cleaned: dict[str, list[str]] = {}
        for raw_key, raw_cats in v.items():
            if not isinstance(raw_cats, list):
                msg = f"channel_categories.{raw_key} must be a list of category names"
                raise ValueError(msg)
            seen: set[str] = set()
            out: list[str] = []
            for entry in raw_cats:
                if not isinstance(entry, str):
                    msg = f"channel_categories.{raw_key} must hold strings only"
                    raise ValueError(msg)
                name = entry.strip()
                if not name:
                    msg = f"channel_categories.{raw_key} must hold non-empty category names"
                    raise ValueError(msg)
                if len(name) > MAX_CATEGORY_LEN:
                    msg = f"channel_categories.{raw_key}: {name!r} is longer than 100 characters"
                    raise ValueError(msg)
                if name.lower() == "default":
                    msg = f"channel_categories.{raw_key}: 'default' clears an override, so it is not a value"
                    raise ValueError(msg)
                if name.lower() in seen:
                    continue
                seen.add(name.lower())
                out.append(name)
            if not out:
                msg = f"channel_categories.{raw_key} must hold at least one category"
                raise ValueError(msg)
            if len(out) > MAX_CATEGORIES_PER_CHANNEL:
                msg = f"channel_categories.{raw_key} must hold at most 50 categories"
                raise ValueError(msg)
            cleaned[raw_key] = out
        return _normalize_channel_map(cleaned, "channel_categories")

    @field_validator("timezone")
    @classmethod
    def _valid_timezone(cls, v: str) -> str:
        try:
            ZoneInfo(v)
        except ZoneInfoNotFoundError, KeyError:
            msg = f"Invalid timezone: {v!r}"
            raise ValueError(msg) from None
        return v

    @field_validator("preferred_quality")
    @classmethod
    def _non_blank_preferred_quality(cls, v: str) -> str:
        if not v.strip():
            msg = "preferred_quality must be a non-empty quality string"
            raise ValueError(msg)
        if v.strip().lower() == "default":
            msg = "preferred_quality must be a quality name; 'default' clears a per-channel override"
            raise ValueError(msg)
        return v

    @model_validator(mode="before")
    @classmethod
    def _migrate_legacy_webhook_settings(cls, data: Any) -> Any:
        """Move listener and tunnel settings of older configs to ``endpoint``.

        See :func:`_apply_legacy_layout`, which ``get_config`` also calls
        before the environment interpolation. Both callers must agree, so
        the layout is applied by one function.
        """
        return _apply_legacy_layout(data)

    @model_validator(mode="after")
    def _require_kick_creds(self) -> AppConfig:
        if any(is_kick_channel(c) for c in self.channels):
            if not self.kick.client_id.strip():
                msg = "kick.client_id is required when kick channels are configured"
                raise ValueError(msg)
            if not self.kick.client_secret.strip():
                msg = "kick.client_secret is required when kick channels are configured"
                raise ValueError(msg)
        return self

    @model_validator(mode="after")
    def _require_distinct_listeners(self) -> AppConfig:
        """One address serves one listener. A shared port would serve the
        panel on the public webhook port, which the split exists to prevent."""
        ep_host = _norm_listen_host(self.endpoint.listen_host)
        wh_host = _norm_listen_host(self.kick.webhook.listen_host)
        same_port = self.endpoint.listen_port == self.kick.webhook.listen_port
        overlap = ep_host == wh_host or _is_wildcard_host(ep_host) or _is_wildcard_host(wh_host)
        if same_port and overlap:
            msg = "kick.webhook listen address must differ from the endpoint listen address"
            raise ValueError(msg)
        return self


def _norm_listen_host(host: str) -> str:
    """Loopback names as one value for the listener comparison."""
    host = host.strip().lower().rstrip(".")
    if host in ("localhost", "127.0.0.1", "::1"):
        return "127.0.0.1"
    return host


def _is_wildcard_host(host: str) -> bool:
    """True for a bind that accepts every interface (overlaps all hosts)."""
    return host.strip().lower() in ("0.0.0.0", "::", "")


def _bound(config: AppConfig, attr: str, what: str) -> Path:
    """Return a bound path attribute. Callers hold _CONFIG_LOCK."""
    path: Path | None = getattr(config, attr, None)
    if path is None:
        msg = f"AppConfig is not bound to {what}"
        raise RuntimeError(msg)
    return path


def _bind(
    cfg: AppConfig,
    workdir: Path,
    config_path: Path,
    placeholders: dict[tuple[Any, ...], tuple[str, Any]],
) -> None:
    """Attach file locations and env placeholders to a validated config."""
    cfg._workdir = workdir
    cfg._config_path = config_path
    cfg._env_placeholders = placeholders


def _load_json_file(config_path: Path) -> Any:
    """Parse a JSON config file. Raise ValueError that names the path."""
    try:
        with open(config_path, encoding="utf-8") as f:
            raw = json.load(f)
    except FileNotFoundError as e:
        logger.error("config.json not found in %s", config_path.parent)
        msg = f"{config_path}: config file not found"
        raise ValueError(msg) from e
    except PermissionError as e:
        logger.error("Cannot read config.json: %s", e)
        msg = f"{config_path}: permission denied"
        raise ValueError(msg) from e
    except UnicodeDecodeError as e:
        logger.error("Failed to parse config.json: %s", e)
        msg = f"{config_path}: invalid encoding: {e}"
        raise ValueError(msg) from e
    except json.JSONDecodeError as e:
        logger.error("Failed to parse config.json: %s", e)
        msg = f"{config_path}: invalid JSON: {e}"
        raise ValueError(msg) from e
    return raw


_ENV_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


def _apply_legacy_layout(data: Any) -> Any:
    """Move the pre-split listener and tunnel keys of older files to ``endpoint``.

    Before the endpoint split, ``kick.webhook`` held the listener, the public
    URL, and the tunnel. The old files used one flag for the listener and the
    webhook, so the migration keeps both features on. A file that already has
    an ``endpoint`` section is left alone.

    Call this before the environment interpolation. ``_interpolate_env``
    records each masked value by its path in the file it was given, and
    ``save_config`` looks the value up again at that recorded path. A key
    that moves afterwards has no value at its recorded path, so the mask is
    dropped and the resolved secret is written to disk as a literal.
    """
    if not isinstance(data, dict) or "endpoint" in data:
        return data
    kick = data.get("kick")
    if not isinstance(kick, dict) or not isinstance(kick.get("webhook"), dict):
        return data
    webhook: dict[str, Any] = kick["webhook"]
    if not any(key in webhook for key in ("listen_host", "listen_port")):
        # No listener keys: not the pre-split layout (a current file that
        # only omits the endpoint section). Leave it alone: moving the
        # public URL out would break a standalone Kick entry.
        return data
    moved = {key: webhook[key] for key in _LEGACY_ENDPOINT_KEYS if key in webhook}
    if not moved:
        return data
    if "enabled" in moved:
        webhook = {**webhook, "enabled": moved["enabled"]}
    # The moved listen address described the one old listener. The split
    # gives the webhook listener its own bind, so the old address stays on
    # the endpoint only. A leftover here would bind both listeners to one
    # port and fail validation. The old public URL moves the same way: the
    # new model reads an empty webhook entry as "follow the endpoint", so
    # keeping the copy would pin Kick deliveries to a stale URL when the
    # panel address changes later.
    webhook = {key: value for key, value in webhook.items() if key not in ("listen_host", "listen_port", "public_url")}
    return {**data, "endpoint": moved, "kick": {**kick, "webhook": webhook}}


def _interpolate_env(data: Any, path: tuple[Any, ...] = ()) -> tuple[Any, dict[tuple[Any, ...], tuple[str, str]]]:
    """Resolve ``${ENV_VAR}`` references in every string value.

    Returns ``(data, placeholders)``. ``placeholders`` maps each
    interpolated value's config path to its original text and to the value
    that the environment gave at load time. ``save_config`` compares the
    live value against the load-time value. That comparison tells a
    program-written literal from an environment change, and it keeps the
    placeholder for a rotated variable. A missing variable raises
    ValueError naming the variable and the config key.
    """

    placeholders: dict[tuple[Any, ...], tuple[str, str]] = {}

    def walk(node: Any, p: tuple[Any, ...]) -> Any:
        if isinstance(node, dict):
            return {k: walk(v, p + (k,)) for k, v in node.items()}
        if isinstance(node, list):
            return [walk(v, p + (i,)) for i, v in enumerate(node)]
        if isinstance(node, str) and _ENV_RE.search(node):
            raw = node

            def repl(match: re.Match[str]) -> str:
                name = match.group(1)
                try:
                    return os.environ[name]
                except KeyError:
                    msg = f"Environment variable {name} not set (referenced at config key {'/'.join(map(str, p))})"
                    raise ValueError(msg) from None

            resolved = _ENV_RE.sub(repl, node)
            placeholders[p] = (raw, resolved)
            return resolved
        return node

    return walk(data, path), placeholders


def _set_at(data: Any, path: tuple[Any, ...], value: str) -> None:
    node = data
    for key in path[:-1]:
        node = node[key]
    node[path[-1]] = value


def _get_at(data: Any, path: tuple[Any, ...]) -> Any:
    node = data
    for key in path[:-1]:
        node = node[key]
    return node[path[-1]]


def _locate_value(data: Any, path: tuple[Any, ...], loaded: Any) -> tuple[Any, ...] | None:
    """Path of the load-time value in the saved copy, or None.

    A placeholder inside a list is tracked by index. If the list changed
    before the save, that index points at another element. Search the list
    for the load-time value then, so the mask still lands on its element
    and the environment value never reaches disk. None means that the copy
    holds no such value: the key is gone, or a program replaced the value.
    """
    try:
        if _get_at(data, path) == loaded:
            return path
    except KeyError, IndexError, TypeError:
        pass
    if not path or not isinstance(path[-1], int):
        return None
    try:
        siblings = _get_at(data, path[:-1])
    except KeyError, IndexError, TypeError:
        return None
    if not isinstance(siblings, list):
        return None
    for index, value in enumerate(siblings):
        if value == loaded:
            return (*path[:-1], index)
    return None


def get_config(path: Path | None = None) -> AppConfig:
    config_path = path or _find_config()
    raw = _load_json_file(config_path)
    # Apply the legacy layout first, so every `${ENV_VAR}` mask is recorded
    # under a path that the validated model still has (see
    # _apply_legacy_layout).
    data, placeholders = _interpolate_env(_apply_legacy_layout(raw))
    cfg = AppConfig.model_validate(data)
    # Absolutize so relative settings (recordings/, chat/, tokens, state)
    # resolve against the config directory regardless of the process cwd.
    # In Docker the config lives inside the mounted data dir.
    _bind(cfg, config_path.parent.resolve(), config_path.resolve(), _validated_placeholders(cfg, placeholders))
    return cfg


def _validated_placeholders(
    cfg: AppConfig, placeholders: dict[tuple[Any, ...], tuple[str, str]]
) -> dict[tuple[Any, ...], tuple[str, Any]]:
    """Pair each placeholder with its value after validation.

    Pydantic can coerce or normalize an interpolated value: ``"60"`` becomes
    ``60.0``, and ``["${CH}"]`` becomes ``["twitch:foo"]``. ``save_config``
    compares the live value against the value in this map. A value that only
    changed form then stays masked. A key that pydantic dropped keeps its
    load-time text, and ``save_config`` drops its entry later.
    """
    dumped = cfg.model_dump()
    out: dict[tuple[Any, ...], tuple[str, Any]] = {}
    for key_path, (raw_text, loaded) in placeholders.items():
        try:
            value = _get_at(dumped, key_path)
        except KeyError, IndexError, TypeError:
            out[key_path] = (raw_text, loaded)
            continue
        out[key_path] = (raw_text, value)
    return out


def atomic_write_private_json(path: Path, payload: Any, *, indent: int = 4) -> None:
    """Replace ``path`` with ``payload`` as JSON, mode 0600, atomically.

    The file holds secrets, so no other user reads it, not even during the
    write. O_EXCL and O_NOFOLLOW keep a pre-existing entry at that path (a
    symlink or a hard link planted by another writer) from redirecting this
    write or its secret plaintext. A failed write removes the partial copy,
    which would otherwise leave secrets on disk.
    """
    tmp = Path(str(path) + ".tmp")
    mode = 0o600
    try:
        # Create the temporary file with its final mode. os.open applies its
        # mode only when it creates the file, and the umask clears bits of
        # that mode, so fchmod sets it again.
        try:
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, mode)
        except FileExistsError:
            # A file left by a crashed run. Remove the entry itself (never
            # a symlink target) and create it exclusively.
            tmp.unlink()
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, mode)
        os.fchmod(fd, mode)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=indent)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        # Remove the partial copy: it holds plaintext secrets. Every error
        # takes this path, not just OSError: a failed serialize would
        # otherwise leave secrets on disk. The error is re-raised, so
        # callers still see its type.
        with contextlib.suppress(OSError):
            tmp.unlink()
        raise


def save_config(config: AppConfig) -> None:
    """Validate the config and atomically write it to its source file.

    A value from an environment placeholder stays masked. The comparison
    uses the load-time value in its validated form, not the current
    environment. Thus a rotated variable keeps its ``${VAR}`` reference and
    takes effect on the next start. Only a value that a program changed
    becomes a literal. A placeholder inside a list is found by its value,
    so a list that changed before the save keeps its mask.
    """
    with _CONFIG_LOCK:
        config_path = _bound(config, "_config_path", "a config path")
        validated = AppConfig.model_validate(config.model_dump())  # catches invalid in-place mutations
        data = validated.model_dump()
        # Tracker entries to remove. The write below can fail, and the file
        # then keeps its ${VAR} text. An entry lost before that would write
        # the resolved value as a literal on every later save.
        drop: list[tuple[Any, ...]] = []
        for key_path, (raw, loaded) in list(config._env_placeholders.items()):
            found = _locate_value(data, key_path, loaded)
            if found is None:
                # The output holds no value equal to the load-time value.
                # Pydantic dropped the key (extra='ignore'), or a program
                # replaced the value. No environment value is left to mask
                # then, and the entry must not mask a later value.
                logger.debug("config: dropping the env placeholder at %s, no value matches it", key_path)
                drop.append(key_path)
                continue
            # The value did not change since load. Write the placeholder
            # back, so the secret never reaches disk. A rotated
            # environment variable then takes effect on the next start.
            _set_at(data, found, raw)
        try:
            existing_mode: int | None = config_path.stat().st_mode & 0o777
        except FileNotFoundError:
            existing_mode = None  # new file: use a private mode
        if existing_mode is not None and existing_mode & 0o077:
            logger.warning("config.json is readable by other users (mode %o), tightening it to 0600", existing_mode)
        try:
            # Always write 0600. An existing file can carry a permissive mode
            # from a bind mount or an older version, and this write adds
            # secrets to it.
            atomic_write_private_json(config_path, data, indent=4)
        except OSError as e:
            # The write failed, so the file keeps its ${VAR} text. Every
            # caller expects ValueError.
            msg = f"{config_path}: cannot write config: {e}"
            raise ValueError(msg) from e
        for key_path in drop:
            config._env_placeholders.pop(key_path, None)


def endpoint_base_url(config: AppConfig) -> str:
    """Public base URL of the endpoint, without a trailing slash.

    The endpoint serves the panel and the control API. Configs that stored
    the old webhook URL lose that path here.
    """
    return normalize_endpoint_url(config.endpoint.public_url)


def normalize_endpoint_url(url: str) -> str:
    """Base form of a pasted public URL: no trailing slash, no webhook path."""
    url = url.strip().rstrip("/")
    if url.endswith(WEBHOOK_PATH):
        return url[: -len(WEBHOOK_PATH)]
    return url


def webhook_public_url(config: AppConfig) -> str:
    """Public URL that Kick POSTs to, or "" when no public URL is set.

    A separate Kick entry wins when set, so the panel can stay on a
    tailnet while Kick delivers to its own public address. Otherwise the
    endpoint base carries the webhook path, like before. A tailnet-only
    endpoint address reads as usable here but never receives events: the
    setup flows warn about it, and the sync failure alert fires if
    deliveries never arrive.
    """
    override = normalize_endpoint_url(config.kick.webhook.public_url)
    if override:
        return f"{override}{WEBHOOK_PATH}"
    base = endpoint_base_url(config)
    return f"{base}{WEBHOOK_PATH}" if base else ""


def api_base_url(config: AppConfig) -> str:
    """Public base URL of the control API, or "" when no public URL is set."""
    base = endpoint_base_url(config)
    return f"{base}{API_PATH}/" if base else ""


def _rekey[V](mapping: dict[str, V], old: str, new: str) -> None:
    if old in mapping:
        mapping[new] = mapping.pop(old)


def rename_channel_key(config: AppConfig, old: str, new: str) -> bool:
    """Move one channel and all its per-channel entries to a new key.

    Returns True when the key moved. Does nothing when the keys match,
    the old key is not monitored, or the new key is already monitored:
    the caller keeps tracking through the stored Twitch user id in
    those cases. Call this inside an ``apply_config_change`` mutation.
    """
    if old == new or old not in config.channels or new in config.channels:
        return False
    config.channels[config.channels.index(old)] = new
    _rekey(config.channel_output_modes, old, new)
    _rekey(config.channel_youtube_hold_seconds, old, new)
    _rekey(config.channel_youtube_vod_upload, old, new)
    _rekey(config.channel_telegram_peers, old, new)
    _rekey(config.channel_telegram_icon_urls, old, new)
    _rekey(config.channel_preferred_qualities, old, new)
    _rekey(config.channel_categories, old, new)
    _rekey(config.channel_twitch_ids, old, new)
    return True


def apply_config_change(config: AppConfig, mutate: Callable[[AppConfig], None]) -> AppConfig:
    """Validate a change on a copy of ``config``, write it, then adopt it.

    The shared change path of the Telegram bot and the control API. The
    mutation runs against a deep copy, so a rejected change leaves the live
    config and config.json untouched. ``save_config`` validates the copy
    again and writes it atomically. On success the live config takes the
    candidate's state, keeping its identity for the modules that hold it.
    One lock covers the whole sequence, so two callers cannot interleave
    and leave the memory state and the file state apart.
    """
    with _CONFIG_LOCK:
        candidate = config.model_copy(deep=True)
        mutate(candidate)
        save_config(candidate)
        # Keep the live instance: every module holds this object.
        _copy_state(config, candidate)
        return candidate


def reload_config(config: AppConfig) -> None:
    """Re-read config.json from disk into the live instance.

    Raises ValueError on any failure.
    """
    with _CONFIG_LOCK:
        fresh = get_config(_bound(config, "_config_path", "a config path"))
        _copy_state(config, fresh)
        _bind(config, fresh._workdir, fresh._config_path, dict(fresh._env_placeholders))


def _copy_state(target: AppConfig, source: AppConfig) -> None:
    """Copy validated state between configs. Callers hold _CONFIG_LOCK.

    Every mutable value is deep-copied, so neither config shares a list,
    a dict, or the placeholder tracker with the other. A later change to
    one of them then never changes the other.
    """
    for name in type(target).model_fields:
        object.__setattr__(target, name, copy.deepcopy(getattr(source, name)))
    object.__setattr__(target, "__pydantic_private__", copy.deepcopy(source.__pydantic_private__ or {}))


def _find_config() -> Path:
    for candidate in [
        Path("config.json"),
        Path(__file__).parent.parent.parent / "config.json",
    ]:
        if candidate.exists():
            return candidate
    msg = "config.json not found"
    raise FileNotFoundError(msg)
