"""Validate QQ media sources and publish originals under the private archive root."""

from __future__ import annotations

import asyncio
import hashlib
import ipaddress
import math
import os
import re
import shutil
import stat
import tempfile
import unicodedata
from contextlib import asynccontextmanager, contextmanager, ExitStack
from dataclasses import dataclass, replace
from html import escape, unescape
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit

import aiohttp
from yarl import URL

QQ_IMAGE_HOSTS = frozenset({"multimedia.nt.qq.com.cn"})
DISK_RESERVE = 64 * 1024**2
CHUNK_SIZE = 64 * 1024
IMAGE_EXTENSIONS = {"image/jpeg": "jpg", "image/png": "png", "image/gif": "gif", "image/webp": "webp"}
MEDIA_KINDS = {
    "image": "image", "file": "file", "attachment": "attachment", "video": "video",
    "record": "voice", "voice": "voice", "sticker": "sticker", "mface": "sticker",
}
CAPTURE_KINDS = frozenset(MEDIA_KINDS.values())
NAME_LIMIT = 160
_SOURCE_FIELDS = ("url", "file_id", "path", "file_path", "download_url")
_CQ_MEDIA = re.compile(
    r"\[CQ:(" + "|".join(MEDIA_KINDS) + r")(?:,((?:[^\[\]]|\[(?!CQ:)[^\[\]]*\])*))?\]", re.IGNORECASE)
_HOST_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_FILE_ID = re.compile(r"[A-Za-z0-9_.:-]{1,256}")
_MIME = re.compile(r"[a-z0-9.+-]{1,48}/[a-z0-9.+-]{1,48}")
_MP4_BRANDS = {b"isom", b"iso2", b"iso4", b"iso5", b"iso6", b"mp41", b"mp42", b"avc1", b"dash", b"M4V "}
_PART = re.compile(r"qq-image-[a-z0-9_]+\.part")
_DIGEST = re.compile(r"[a-f0-9]{64}")
_IPV6_GLOBAL_UNICAST = ipaddress.IPv6Network("2000::/3")
_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_FILE_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
MAX_BYTES = 2**63 - 1


class MediaError(Exception):
    def __init__(self, code: str, *, retryable: bool = False):
        super().__init__(code)
        self.code = code
        self.retryable = retryable


def _https_host(value):
    if not value:
        raise MediaError("missing_locator")
    if (not isinstance(value, str) or len(value) > 4096 or not value.isascii() or "\\" in value or "#" in value
            or any(ord(char) <= 32 or ord(char) == 127 for char in value)):
        raise MediaError("blocked_locator")
    try:
        parsed = urlsplit(value)
        host = parsed.hostname
        if (parsed.scheme != "https" or not host or len(host) > 253
                or parsed.netloc.lower() not in (host, f"{host}:443")):
            raise ValueError
        labels = host.split(".")
        if (len(labels) < 2 or not labels[-1][0:1].isalpha()
                or not all(_HOST_LABEL.fullmatch(label) for label in labels)):
            raise ValueError
        return parsed, host
    except ValueError:
        raise MediaError("blocked_locator") from None


def trusted_hosts(origins) -> frozenset:
    if not isinstance(origins, (list, tuple)) or len(origins) > 32:
        raise MediaError("blocked_locator")
    hosts = set()
    for origin in origins:
        parsed, host = _https_host(origin)
        if parsed.path not in ("", "/") or "?" in origin:
            raise MediaError("blocked_locator")
        hosts.add(host)
    return frozenset(hosts)


def media_locator(value, hosts) -> URL:
    _, host = _https_host(value)
    if host not in hosts:
        raise MediaError("blocked_locator")
    # Keep the CDN's encoded path and query intact for signature validation.
    return URL(value, encoded=True)


def image_locator(value) -> URL:
    return media_locator(value, QQ_IMAGE_HOSTS)


def _path_parts(value):
    if (not isinstance(value, str) or not value.startswith("/") or len(value) > 4096
            or "\\" in value or any(ord(char) < 32 or ord(char) == 127 or 0xD800 <= ord(char) <= 0xDFFF
                                    for char in value)):
        raise MediaError("blocked_export_path")
    parts = tuple(value[1:].split("/"))
    if any(not part or part in {".", ".."} or len(os.fsencode(part)) > 255 for part in parts):
        raise MediaError("blocked_export_path")
    return parts


def settings_problem(media, storage):
    if type(media["keep_originals"]) is not bool or type(media["resolve_file_ids"]) is not bool:
        return "media.keep_originals / media.resolve_file_ids 必须是布尔值"
    for key in ("max_store_bytes", "max_store_video_bytes", "download_timeout_seconds"):
        value = media[key]
        low, high = (1, 120) if key == "download_timeout_seconds" else (0, MAX_BYTES)
        if type(value) is not int or not low <= value <= high:
            return f"media.{key} 必须是 {low} 到 {high} 的整数"
    try:
        trusted_hosts(media["trusted_origins"])
    except MediaError:
        return "media.trusted_origins 必须是 HTTPS DNS 名称的默认端口源地址列表"
    try:
        if media["export_root"] != "":
            _path_parts(media["export_root"])
            if not media["resolve_file_ids"]:
                return "media.export_root 需要启用 media.resolve_file_ids"
    except (MediaError, UnicodeError):
        return "media.export_root 必须是绝对目录路径"
    hard_limit = storage["hard_limit_gb"]
    if (type(hard_limit) not in (int, float) or not 0 <= hard_limit <= MAX_BYTES / 1024**3
            or (type(hard_limit) is float and not math.isfinite(hard_limit))):
        return "storage.hard_limit_gb 必须是有限的非负数值"
    soft_limit = storage["soft_limit_gb"]
    if type(soft_limit) not in (int, float) or not 0 <= soft_limit <= MAX_BYTES / 1024**3:
        return "storage.soft_limit_gb 必须是有限的非负数值"
    if type(storage["retention_days"]) is not int or storage["retention_days"] != 0:
        return "storage.retention_days 必须为 0；仅支持显式清除隔离文件"
    return None


@dataclass(frozen=True)
class _MediaRedactor:
    pattern: re.Pattern
    copies: dict[str, str]
    name_aliases: set[str]
    name_projections: set[str]
    projection_keys: set[str]

    def __call__(self, text):
        return self.pattern.sub(lambda match: self.copies[match[0]], text)

    def hides_name(self, value, name):
        # Image file fields can carry a human basename under an adapter path.
        return (name_key(name) in self.projection_keys
                or any(self.pattern.search(form) or name_key(form) in self.name_aliases
                       for form in _name_spellings(_name_basename(value).strip())))


@dataclass(frozen=True)
class Segment:
    ordinal: int
    kind: str
    source_kind: str
    data: dict
    redact: _MediaRedactor | None = None

    @property
    def name(self):
        for value in self.name_candidates():
            if (name := image_name(value)) and (self.redact is None or not self.redact.hides_name(value, name)):
                return name
        return None

    def name_candidates(self):
        if self.kind == "image":
            yield self.data.get("file")
        else:
            for key in ("name", "file_name", "filename"):
                value = self.data.get(key)
                if not _looks_like_locator(value):
                    yield value

    @property
    def opaque_file(self):
        return self.kind in ("voice", "sticker") or (
            self.kind != "image" and not (self.data.get("url") or self.data.get("file_id")))

    @property
    def declared_bytes(self):
        value = self.data.get("file_size", self.data.get("size"))
        if isinstance(value, str) and len(value) <= 19 and value.isascii() and value.isdecimal():
            value = int(value)
        return value if type(value) is int and 0 <= value <= MAX_BYTES else None

    @property
    def declared_mime(self):
        value = self.data.get("mime", self.data.get("content_type"))
        return value.lower() if isinstance(value, str) and len(value) <= 97 and _MIME.fullmatch(value.lower()) else None

    def source(self, settings):
        if not settings["keep_originals"]:
            raise MediaError("capture_disabled")
        url = self.data.get("url")
        if self.kind == "image":
            image_locator(url)
        elif url:
            media_locator(url, trusted_hosts(settings["trusted_origins"]))
        elif url is not None and url != "":
            raise MediaError("blocked_locator")
        elif "file_id" in self.data:
            file_id = self.data["file_id"]
            if not isinstance(file_id, str) or not _FILE_ID.fullmatch(file_id):
                raise MediaError("blocked_locator")
            if not settings["resolve_file_ids"]:
                raise MediaError("unsupported_source")
            return {"file_id": file_id}
        elif any(key in self.data for key in ("path", "file_path", "download_url")) or _looks_like_locator(self.data.get("file")):
            raise MediaError("blocked_locator")
        elif self.kind in ("voice", "sticker") or self.data.get("file"):
            raise MediaError("unsupported_source")
        else:
            raise MediaError("missing_locator")
        return {"locator": url}


def _segments(message):
    if isinstance(message, list):
        for ordinal, segment in enumerate(message):
            if isinstance(segment, dict) and isinstance(source_kind := segment.get("type"), str):
                if source_kind in MEDIA_KINDS:
                    data = segment.get("data")
                    yield Segment(ordinal, MEDIA_KINDS[source_kind], source_kind, data if isinstance(data, dict) else {})


def _looks_like_locator(value):
    return isinstance(value, str) and any(char in value for char in ("/", "\\", "?", "#"))


def _source_values(data, *, opaque_file):
    fields = data.items() if isinstance(data, dict) else enumerate(data)
    for key, value in fields:
        if isinstance(value, (dict, list)):
            yield from _source_values(value, opaque_file=opaque_file)
        elif isinstance(value, str):
            alias = key in _SOURCE_FIELDS or (key == "file" and opaque_file)
            if (alias or _looks_like_locator(value)) and (value := value.strip()):
                yield value, alias


def _redactor(segments, extra, variants, max_chars):
    copies = {}
    name_aliases = set()
    name_projections = set()
    chars = 0

    def add(locator, label, name_alias=False):
        nonlocal chars
        if max_chars is not None and len(locator) > max_chars:
            raise MediaError("locator_projection_limit")
        escaped = escape(locator, quote=False)
        cq = escaped.replace("[", "&#91;").replace("]", "&#93;").replace(",", "&#44;")
        forms = [locator, escaped, cq, quote(locator, safe="", errors="replace")]
        if name_alias:
            spellings = tuple(_name_spellings(locator))
            name_aliases.update(map(name_key, spellings))
            # A saved name may have been clipped from a re-encoded spelling.
            encoded = (quote(value, safe="", errors="replace") for value in spellings[1:])
            name_projections.update(filter(None, map(image_name, (*spellings, *encoded))))
        if variants is not None:
            forms.extend(variants(locator))
        if name_alias:
            name_projections.update(filter(None, map(image_name, forms)))
        for value in forms:
            if not value or value in copies:
                continue
            chars += len(value)
            if max_chars is not None and chars > max_chars:
                raise MediaError("locator_projection_limit")
            copies[value] = label

    for segment in segments:
        label = "[图片]" if segment.kind == "image" else "[媒体]"
        for locator, name_alias in _source_values(segment.data, opaque_file=segment.opaque_file):
            # A bare MIME value or filename isn't a locator.
            if (not name_alias and _MIME.fullmatch(locator)
                    and locator in (segment.data.get("mime"), segment.data.get("content_type"))):
                continue
            add(locator, label, name_alias)
    for locator in extra:
        add(locator, "[媒体]", name_alias=True)
    if not copies:
        return None
    pattern = re.compile("|".join(
        r"(?<![A-Za-z0-9_-])" + re.escape(value) + r"(?![A-Za-z0-9_-])"
        if len(value) < 8 and _FILE_ID.fullmatch(value) else re.escape(value)
        for value in sorted(copies, key=len, reverse=True)
    ))
    return _MediaRedactor(pattern, copies, name_aliases, name_projections,
                          {name_key(name) for name in name_projections})


def _segment_text(segment):
    if isinstance(segment, dict) and segment.get("type") == "text":
        data = segment.get("data")
        if isinstance(data, dict) and isinstance(text := data.get("text"), str):
            return text
    return None


def _cq_sources(text):
    if isinstance(text, str):
        for match in _CQ_MEDIA.finditer(text):
            if match[2]:
                kind = match[1].lower()
                fields = {}
                for param in match[2].split(","):
                    key, _, value = param.partition("=")
                    if key in _SOURCE_FIELDS or key == "file":
                        fields[key] = unescape(value)
                yield Segment(0, MEDIA_KINDS[kind], kind, fields)


def _text_runs(message):
    run = []
    for ordinal, segment in enumerate(message):
        if (text := _segment_text(segment)) is not None:
            run.append((ordinal, text))
        elif isinstance(segment, dict) and (
                segment.get("type") in ("face", "text")
                or (segment.get("type") == "at" and isinstance(data := segment.get("data"), dict)
                    and data.get("qq") == "all")):
            continue  # These segments contribute no text to the rendered message.
        elif run:
            yield run
            run = []
    if run:
        yield run


def event_redactor(*events, extra=(), variants=None, max_chars=None):
    def segments():
        for event in events:
            message = event.get("message")
            yield from _segments(message)
            yield from _cq_sources(event.get("raw_message"))
            yield from _cq_sources(message)
            if isinstance(message, list):
                for run in _text_runs(message):
                    yield from _cq_sources("".join(value for _, value in run))
    return _redactor(segments(), extra, variants, max_chars)


def archive_event(event, *, redact=None):
    message = event.get("message")
    redact = redact or event_redactor(event)
    redact_text = redact or (lambda text: text)
    segments = [replace(segment, redact=redact) for segment in _segments(message)]

    def redact_cq(value):
        value = _CQ_MEDIA.sub(lambda match: "[图片]" if match[1].lower() == "image" else "[媒体]", value)
        return redact_text(value)

    def scrub(value, *, cq=False):
        if isinstance(value, dict):
            if isinstance(kind := value.get("type"), str) and kind in MEDIA_KINDS:
                data = value.get("data")
                name = (Segment(0, MEDIA_KINDS[kind], kind, data, redact).name
                        if kind != "image" and isinstance(data, dict) else None)
                return {"type": kind, "data": {"name": name} if name else {}}
            return {redact_text(key) if _looks_like_locator(key) else key:
                    scrub(item, cq=key in ("message", "raw_message", "text")) for key, item in value.items()}
        if isinstance(value, list):
            return [scrub(item) for item in value]
        if isinstance(value, str):
            return redact_cq(value) if cq else redact_text(value)
        return value

    archive = scrub(event)
    if isinstance(message, list):
        # Remove sources spanning adjacent text segments while keeping media ordinals.
        for adjacent in _text_runs(message):
            if len(adjacent) < 2:
                continue
            text = "".join(value for _, value in adjacent)
            clean = redact_cq(text)
            parts = [archive["message"][ordinal]["data"] for ordinal, _ in adjacent]
            if clean != "".join(part.get("text", "") for part in parts):
                parts[0]["text"] = clean
                for part in parts[1:]:
                    part["text"] = ""
    return archive, segments


def _name_basename(value):
    return value.replace("\\", "/").rsplit("/", 1)[-1]


def name_key(value):
    return unicodedata.normalize("NFKC", value).casefold()


def _name_spellings(value):
    # Decode comparison keys before clipping. The retained value and source stay intact.
    yield value
    for _ in range(2):
        decoded = unicodedata.normalize("NFKC", unescape(unquote(value)))
        if decoded == value:
            return
        yield decoded
        value = decoded


def saved_name_projections(event, redact):
    """Recover old display spellings from name fields with intact source evidence."""
    for segment in _segments(event.get("message")):
        for value in segment.name_candidates():
            if (name := image_name(value)) and redact.hides_name(value, name):
                yield name


def image_name(value) -> str | None:
    if not isinstance(value, str):
        return None
    # Full URLs and event paths are not names. Retain only a sanitized basename.
    if "://" in value or "?" in value or "#" in value:
        return None
    name = _name_basename(value)
    safe = "".join(char if char.isalnum() or char in "._- " else "_" for char in name[:NAME_LIMIT])
    return safe.strip(" .") or None


def checked_name(media):
    name = media["original_name"]
    return name if media["name_checked"] == 1 and name and image_name(name) == name else None


def name_checked_field(db):
    if db.execute("SELECT 1 FROM pragma_table_info('media') WHERE name = 'name_checked'").fetchone():
        return "name_checked"
    return "0"


def _public_address(host: str) -> bool:
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    if isinstance(address, ipaddress.IPv6Address):
        if address.scope_id:
            return False
        if address.ipv4_mapped:
            address = address.ipv4_mapped
        elif address not in _IPV6_GLOBAL_UNICAST or address.sixtofour or address.teredo:
            return False
    return address.is_global and not address.is_multicast and not address.is_reserved


class QQImageResolver(aiohttp.ThreadedResolver):
    def __init__(self, hosts=QQ_IMAGE_HOSTS):
        super().__init__()
        self.hosts = hosts

    async def resolve(self, host, port=0, family=0):
        if host.lower() not in self.hosts or port != 443:
            raise MediaError("blocked_locator")
        addresses = await super().resolve(host, port, family)
        if not addresses or any(item.get("port", port) != port or not _public_address(item.get("host"))
                                for item in addresses):
            raise MediaError("blocked_address")
        # The connector uses these exact addresses without a second lookup.
        return addresses


def image_session(origins=(), *, timeout_seconds=30) -> aiohttp.ClientSession:
    return aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(resolver=QQImageResolver(QQ_IMAGE_HOSTS | trusted_hosts(origins)),
                                       use_dns_cache=False, limit=1),
        trust_env=False, cookie_jar=aiohttp.DummyCookieJar(), auto_decompress=False,
        headers={"Accept-Encoding": "identity"},
        timeout=aiohttp.ClientTimeout(total=timeout_seconds, connect=min(10, timeout_seconds),
                                      sock_read=min(10, timeout_seconds)),
    )


def _image_mime(header: bytes) -> str:
    if header.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if header.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if header.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    if header.startswith(b"RIFF") and header[8:12] == b"WEBP":
        return "image/webp"
    raise MediaError("invalid_image")


def _original_mime(kind, header, count):
    if kind == "image":
        return _image_mime(header)
    if (kind == "video" and header[4:8] == b"ftyp" and header[8:12] in _MP4_BRANDS
            and 16 <= int.from_bytes(header[:4], "big") <= count):
        return "video/mp4"
    return "application/octet-stream"


async def resolve_file(onebot, file_id):
    if not isinstance(file_id, str) or not _FILE_ID.fullmatch(file_id):
        raise MediaError("blocked_locator")
    if onebot is None:
        raise MediaError("resolver_unavailable", retryable=True)
    response = await onebot.call("get_file", {"file_id": file_id})
    if (not isinstance(response, dict) or response.get("status") != "ok"
            or type(response.get("retcode")) is not int or response["retcode"] != 0
            or not isinstance(data := response.get("data"), dict)):
        raise MediaError("resolver_unverified")
    if data.get("url"):
        return "url", data["url"]
    if data.get("file"):
        return "path", data["file"]
    raise MediaError("resolver_unverified")


@contextmanager
def _export_directory(parts, root_depth):
    fd = os.open("/", _DIR_FLAGS)
    try:
        system_uid, uid = os.fstat(fd).st_uid, os.geteuid()
        for index, part in enumerate(parts, start=1):
            child = os.open(part, _DIR_FLAGS, dir_fd=fd)
            os.close(fd)
            fd = child
            info = os.fstat(fd)
            owners = (0, system_uid, uid) if index < root_depth else (uid,)
            sticky_ancestor = index < root_depth and info.st_uid in (0, system_uid) and info.st_mode & stat.S_ISVTX
            if info.st_uid not in owners or (info.st_mode & 0o022 and not sticky_ancestor):
                raise MediaError("blocked_export_path")
        yield fd
    finally:
        os.close(fd)


def _export_signature(info):
    if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
            or info.st_nlink != 1 or info.st_mode & 0o022):
        raise MediaError("blocked_export_path")
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


@contextmanager
def _open_export(export_root, path):
    if not export_root:
        raise MediaError("export_disabled")
    root, parts = _path_parts(export_root), _path_parts(path)
    if len(parts) <= len(root) or parts[:len(root)] != root:
        raise MediaError("blocked_export_path")
    with ExitStack() as stack:
        try:
            parent = stack.enter_context(_export_directory(parts[:-1], len(root)))
            original = _export_signature(os.stat(parts[-1], dir_fd=parent, follow_symlinks=False))
            fd = os.open(parts[-1], _FILE_FLAGS, dir_fd=parent)
            file = stack.enter_context(os.fdopen(fd, "rb"))
            if _export_signature(os.fstat(fd)) != original:
                raise MediaError("source_changed")
        except OSError as exc:
            reason = "source_unavailable" if isinstance(exc, FileNotFoundError) else "blocked_export_path"
            raise MediaError(reason) from None
        yield file, original[2]
        try:
            current_parent = stack.enter_context(_export_directory(parts[:-1], len(root)))
            current = os.stat(parts[-1], dir_fd=current_parent, follow_symlinks=False)
            if _export_signature(os.fstat(fd)) != original or _export_signature(current) != original:
                raise MediaError("source_changed")
        except (OSError, MediaError):
            raise MediaError("source_changed") from None


def _object_path(digest: str) -> Path:
    if not isinstance(digest, str) or not _DIGEST.fullmatch(digest):
        raise MediaError("original_missing")
    return Path("media", "sha256", digest[:2], digest)


def _sync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _private_dir(path: Path) -> None:
    path.mkdir(mode=0o700, exist_ok=True)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise MediaError("unsafe_archive_path")


@asynccontextmanager
async def _http_body(session, url, kind):
    async with session.get(url, allow_redirects=False) as response:
        status = response.status
        if 300 <= status < 400:
            raise MediaError("redirect_blocked")
        if status in (401, 403, 404, 410):
            raise MediaError("source_unavailable")
        if status != 200:
            raise MediaError("source_http_error", retryable=status in (408, 429) or status >= 500)
        if response.headers.get("Content-Encoding", "identity").lower() != "identity":
            raise MediaError("invalid_image" if kind == "image" else "invalid_content_encoding")
        yield response.content.iter_chunked(CHUNK_SIZE), response.content_length


@asynccontextmanager
async def _export_body(export_root, path):
    async def chunks(file):
        while chunk := file.read(CHUNK_SIZE):
            yield chunk
            await asyncio.sleep(0)

    with _open_export(export_root, path) as (file, size):
        yield chunks(file), size


async def stage_image(session, url: URL, root: Path, max_bytes: int, register) -> dict:
    return await stage_original(_http_body(session, url, "image"), "image", root, max_bytes, register)


async def stage_media(session, source, kind, root: Path, max_bytes: int, register, *, export_root) -> dict:
    mode, locator = source
    body = _http_body(session, locator, kind) if mode == "url" else _export_body(export_root, locator)
    return await stage_original(body, kind, root, max_bytes, register)


async def stage_original(body, kind, root, max_bytes, register):
    if max_bytes <= 0:
        raise MediaError("oversize")
    if shutil.disk_usage(root).free <= DISK_RESERVE:
        raise MediaError("disk_limit")
    incoming = root / "incoming"
    _private_dir(incoming)
    temp_path = None
    registered = False
    try:
        async with body as (chunks, length):
            if length is not None and length > max_bytes:
                raise MediaError("oversize")

            count, header, digest = 0, b"", hashlib.sha256()
            with tempfile.NamedTemporaryFile(dir=incoming, prefix="qq-image-", suffix=".part", delete=False) as file:
                temp_path = Path(file.name)
                async for chunk in chunks:
                    count += len(chunk)
                    if count > max_bytes:
                        raise MediaError("oversize")
                    if shutil.disk_usage(incoming).free < DISK_RESERVE + len(chunk):
                        raise MediaError("disk_limit")
                    header += chunk[:12 - len(header)]
                    digest.update(chunk)
                    file.write(chunk)
                if length is not None and length != count:
                    raise MediaError("source_length_mismatch", retryable=True)
                mime = _original_mime(kind, header, count)
                file.flush()
                os.fsync(file.fileno())

        sha256 = digest.hexdigest()
        metadata = {"relative_path": str(_object_path(sha256)), "bytes": count, "sha256": sha256, "mime": mime}
        staged = {"name": temp_path.name, "metadata": metadata}
        _sync_dir(incoming)
        _sync_dir(root)
        # Persist the link between this job and its complete private file before publishing it.
        register(staged)
        registered = True
        return staged
    finally:
        if temp_path is not None and not registered:
            temp_path.unlink(missing_ok=True)


@asynccontextmanager
async def open_original(root: Path, media):
    relative_path = _object_path(media["sha256"])
    if media["relative_path"] != str(relative_path):
        raise MediaError("original_missing")
    async with _open_verified(root / relative_path, media) as file:
        yield file


async def publish_image(root: Path, staged, *, recovered: bool) -> dict:
    metadata = staged["metadata"]
    relative_path = _object_path(metadata["sha256"])
    if metadata["relative_path"] != str(relative_path) or not _PART.fullmatch(staged["name"]):
        raise MediaError("original_missing")
    incoming = root / "incoming"
    _private_dir(incoming)
    temp_path = incoming / staged["name"]
    parent = root
    for part in relative_path.parts[:-1]:
        directory = parent / part
        _private_dir(directory)
        _sync_dir(parent)
        parent = directory
    if temp_path.exists():
        if recovered:
            async with _open_verified(temp_path, metadata):
                pass
        try:
            async with open_original(root, metadata):
                temp_path.unlink()
        except MediaError:
            # Atomic replacement also repairs an invalid prior object.
            os.replace(temp_path, root / relative_path)
    else:
        async with open_original(root, metadata):
            pass  # Rename may have completed before the previous DB commit.
    _sync_dir(parent)
    _sync_dir(incoming)
    return metadata


@asynccontextmanager
async def _open_verified(path: Path, media):
    try:
        if path.resolve(strict=True) != path:
            raise MediaError("original_missing")
        file = os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb")
    except (OSError, RuntimeError):
        raise MediaError("original_missing") from None
    with file:
        info = os.fstat(file.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size != media["bytes"]:
            raise MediaError("original_missing")
        digest = hashlib.sha256()
        while chunk := file.read(CHUNK_SIZE):
            digest.update(chunk)
            await asyncio.sleep(0)
        if digest.hexdigest() != media["sha256"]:
            raise MediaError("original_corrupt")
        file.seek(0)
        yield file
