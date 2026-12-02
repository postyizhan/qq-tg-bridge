"""合并转发 660px 聊天记录卡片渲染、头像抓取与磁盘持久化。"""
from __future__ import annotations

import asyncio
import hashlib
import io
import os
import re
import stat
import struct
import tempfile
import time
import unicodedata
from collections.abc import AsyncIterator, Iterable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO

import aiohttp

import qq_media

AVATAR_HOSTS = frozenset({"q1.qlogo.cn"})
AVATAR_MAX_BYTES = 128 * 1024
AVATAR_CACHE_MAX_FILES = 500
AVATAR_CACHE_MAX_BYTES = 8 * 1024 * 1024
CARD_MAX_BYTES = 10_000_000  # 与 Telegram TG_PHOTO_MAX 一致

CARD_WIDTH = 660
MARGIN_X = 24
AVATAR_SIZE = 36
AVATAR_GAP = 12
CONTENT_WIDTH = CARD_WIDTH - MARGIN_X * 2 - AVATAR_SIZE - AVATAR_GAP  # 564px
INDENT_STEP = 18
MAX_INDENT_DEPTH = 4
MAX_NODES = 12
MAX_HEIGHT = 2400
MAX_BODY_LINES = 3

REGULAR_FONT_CANDIDATES: tuple[Path, ...] = (
    Path("/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc"),
    Path("/usr/share/fonts/noto-cjk/NotoSansCJK-Regular.ttc"),
    Path("/usr/share/fonts/google-noto-cjk/NotoSansCJK-Regular.ttc"),
    Path("/usr/share/fonts/google-noto-sans-cjk-ttc-fonts/NotoSansCJK-Regular.ttc"),
    Path("/usr/share/fonts/opentype/noto/NotoSansCJKsc-Regular.otf"),
    Path("/usr/share/fonts/truetype/noto/NotoSansSC-Regular.ttf"),
    Path("/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc"),
    Path("/usr/share/fonts/wqy-zenhei/wqy-zenhei.ttc"),
    Path("/usr/share/fonts/truetype/droid/DroidSansFallbackFull.ttf"),
)
BOLD_FONT_CANDIDATES: tuple[Path, ...] = (
    Path("/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc"),
    Path("/usr/share/fonts/noto-cjk/NotoSansCJK-Bold.ttc"),
    Path("/usr/share/fonts/google-noto-cjk/NotoSansCJK-Bold.ttc"),
    Path("/usr/share/fonts/google-noto-sans-cjk-ttc-fonts/NotoSansCJK-Bold.ttc"),
    Path("/usr/share/fonts/opentype/noto/NotoSansCJKsc-Bold.otf"),
    Path("/usr/share/fonts/truetype/noto/NotoSansSC-Bold.ttf"),
    *REGULAR_FONT_CANDIDATES,
)
DEFAULT_REGULAR_FONT = REGULAR_FONT_CANDIDATES[0]
DEFAULT_BOLD_FONT = BOLD_FONT_CANDIDATES[0]
DEFAULT_CARD_TITLE = "群聊的聊天记录"
DEFAULT_SENDER_NAME = "群成员"
_VARIATION_SELECTORS = frozenset({"\uFE0E", "\uFE0F"})
_NOTDEF_CACHE: dict[tuple[str, int | float, int], tuple[tuple[int, int], bytes]] = {}
_GLYPH_OK_CACHE: dict[tuple[tuple[str, int | float, int], str], bool] = {}

_COLOR_BG = (255, 255, 255)
_COLOR_DIVIDER = (229, 231, 235)
_COLOR_PLACEHOLDER = (217, 221, 227, 255)
_COLOR_NEST_BAR = (208, 213, 221)
_COLOR_TITLE = (31, 35, 41)
_COLOR_SENDER = (87, 107, 149)
_COLOR_BODY = (31, 35, 41)
_COLOR_MUTED = (140, 147, 157)

_DIGEST = re.compile(r"[a-f0-9]{64}")
_CARD_FILE = re.compile(r"[a-f0-9]{64}\.png")
_AVATAR_FILE = re.compile(r"[1-9][0-9]{0,18}\.img")
_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
_MAX_UIN = 2**63 - 1
_MAX_AVATAR_PIXELS = 4_000_000


class CardRenderError(RuntimeError):
    """卡片渲染、字体加载或磁盘写入异常，调用方据此统一回退文本。"""


@dataclass(frozen=True)
class CardNode:
    sender_label: str | None
    sender_id: int | None
    body: str
    depth: int = 0
    unexpanded_nested: int = 0
    has_media: bool = False


@dataclass(frozen=True)
class CardSpec:
    title: str = "群聊的聊天记录"
    nodes: tuple[CardNode, ...] = ()
    total_count: int = 0
    partial_note: str = ""


@dataclass(frozen=True)
class CardArtifact:
    relative_path: str
    sha256: str
    bytes: int
    width: int
    height: int


def avatar_session(timeout_seconds: float = 2.0) -> aiohttp.ClientSession:
    """仅允许 HTTPS 443 访问 q1.qlogo.cn 公网 IP 的专用头像会话。"""
    timeout = max(0.1, float(timeout_seconds))
    return aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(
            resolver=qq_media.QQImageResolver(AVATAR_HOSTS),
            use_dns_cache=False,
            limit=4,
        ),
        trust_env=False,
        cookie_jar=aiohttp.DummyCookieJar(),
        auto_decompress=False,
        headers={"Accept-Encoding": "identity"},
        timeout=aiohttp.ClientTimeout(total=timeout, connect=timeout, sock_read=timeout),
    )


def _valid_uin(value: Any) -> bool:
    return type(value) is int and 0 < value <= _MAX_UIN


def _ensure_private_dir(path: Path) -> None:
    """逐级创建私有目录（0700）并校验属主与权限，拒绝符号链接。"""
    if not path.parent.exists():
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    path.mkdir(mode=0o700, exist_ok=True)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise OSError("unsafe_private_dir")


def _read_cached_avatar(path: Path, now: float, ttl_seconds: int) -> bytes | None:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        return None
    try:
        with os.fdopen(fd, "rb") as fh:
            info = os.fstat(fh.fileno())
            if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                    or info.st_nlink != 1 or info.st_size <= 0 or info.st_size > AVATAR_MAX_BYTES):
                return None
            if ttl_seconds >= 0 and (now - info.st_mtime) > ttl_seconds:
                return None
            data = fh.read(AVATAR_MAX_BYTES + 1)
    except OSError:
        return None
    if not data or len(data) > AVATAR_MAX_BYTES:
        return None
    try:
        qq_media._image_mime(data[:12])
    except qq_media.MediaError:
        return None
    return data


def _write_private_file(directory: Path, filename: str, data: bytes, *, sync: bool = False) -> None:
    temp_path = None
    try:
        with tempfile.NamedTemporaryFile(dir=directory, prefix=".tmp-", suffix=".part", delete=False) as fh:
            temp_path = Path(fh.name)
            os.chmod(fh.fileno(), 0o600)
            fh.write(data)
            fh.flush()
            if sync:
                os.fsync(fh.fileno())
        os.replace(temp_path, directory / filename)
        temp_path = None
        if sync:
            qq_media._sync_dir(directory)
    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)


def _evict_avatar_cache(cache_dir: Path) -> None:
    try:
        entries: list[tuple[int, str, int, Path]] = []
        total_bytes = 0
        for item in cache_dir.iterdir():
            if not _AVATAR_FILE.fullmatch(item.name):
                continue
            try:
                info = item.lstat()
            except OSError:
                continue
            if not stat.S_ISREG(info.st_mode):
                continue
            entries.append((info.st_mtime_ns, item.name, info.st_size, item))
            total_bytes += info.st_size
        if len(entries) <= AVATAR_CACHE_MAX_FILES and total_bytes <= AVATAR_CACHE_MAX_BYTES:
            return
        entries.sort()
        count = len(entries)
        for _, _, size, path in entries:
            if count <= AVATAR_CACHE_MAX_FILES and total_bytes <= AVATAR_CACHE_MAX_BYTES:
                break
            try:
                path.unlink(missing_ok=True)
                count -= 1
                total_bytes -= size
            except OSError:
                continue
    except OSError:
        pass


def _load_cached_avatars(
    cache_dir: Path, unique: list[int], now: float, ttl_seconds: int,
) -> tuple[bool, dict[int, bytes], list[int]]:
    cache_ok = True
    try:
        _ensure_private_dir(cache_dir)
    except OSError:
        cache_ok = False
    result: dict[int, bytes] = {}
    misses: list[int] = []
    for uin in unique:
        cached = _read_cached_avatar(cache_dir / f"{uin}.img", now, ttl_seconds) if cache_ok else None
        if cached is not None:
            result[uin] = cached
        else:
            misses.append(uin)
    return cache_ok, result, misses


async def fetch_avatars(
    session: aiohttp.ClientSession | None,
    uins: Iterable[int],
    cache_dir: Path,
    *,
    concurrency: int = 4,
    per_timeout: float = 2.0,
    total_timeout: float = 3.0,
    ttl_seconds: int = 86400,
) -> dict[int, bytes]:
    """按 uin 去重抓取 QQ 头像并做本地磁盘缓存；任何失败静默跳过。"""
    unique = list(dict.fromkeys(u for u in uins if _valid_uin(u)))
    if not unique:
        return {}
    now = time.time()
    cache_ok, result, misses = await asyncio.to_thread(_load_cached_avatars, cache_dir, unique, now, ttl_seconds)

    if not misses or session is None:
        return result

    sem = asyncio.Semaphore(max(1, concurrency))
    wrote = False

    async def fetch_one(uin: int) -> None:
        nonlocal wrote
        url = f"https://q1.qlogo.cn/g?b=qq&nk={uin}&s=100"
        async with sem:
            try:
                async with asyncio.timeout(per_timeout):
                    async with session.get(url, allow_redirects=False) as resp:
                        if resp.status != 200:
                            return
                        encoding = resp.headers.get("Content-Encoding", "identity")
                        if isinstance(encoding, str) and encoding.lower() != "identity":
                            return
                        if resp.content_length is not None and resp.content_length > AVATAR_MAX_BYTES:
                            return
                        buf = bytearray()
                        async for chunk in resp.content.iter_chunked(16 * 1024):
                            buf.extend(chunk)
                            if len(buf) > AVATAR_MAX_BYTES:
                                return
                        data = bytes(buf)
                        if not data:
                            return
                        qq_media._image_mime(data[:12])
                        result[uin] = data
                        if cache_ok:
                            try:
                                await asyncio.to_thread(_write_private_file, cache_dir, f"{uin}.img", data)
                                wrote = True
                            except OSError:
                                pass
            except Exception:
                return

    tasks = [asyncio.create_task(fetch_one(uin)) for uin in misses]
    try:
        async with asyncio.timeout(total_timeout):
            await asyncio.gather(*tasks, return_exceptions=True)
    except TimeoutError:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    if cache_ok and wrote:
        await asyncio.to_thread(_evict_avatar_cache, cache_dir)
    return result


def _sanitize_card_text(text: str) -> str:
    """清理卡片正文：禁绝 ↳ 与 [合并转发]，去除不可见控制字符。"""
    text = text.replace("\r\n", "\n").replace("\r", "\n").replace("\t", "  ")
    text = text.replace("↳", "").replace("[合并转发]", "")
    return "".join(
        ch for ch in text
        if ch == "\n" or unicodedata.category(ch) not in ("Cc", "Cf", "Cs")
    )


def _font_cache_key(font: Any) -> tuple[str, int | float, int] | None:
    path = getattr(font, "path", None)
    size = getattr(font, "size", None)
    index = getattr(font, "index", 0)
    if isinstance(path, (str, Path)) and isinstance(size, (int, float)) and isinstance(index, int):
        return (str(path), size, index)
    return None


def _glyph_signature(font: Any, ch: str) -> tuple[tuple[int, int], bytes]:
    mask = font.getmask(ch, mode="L")
    return (tuple(mask.size), bytes(mask))


def _notdef_signature(font: Any, font_key: tuple[str, int | float, int] | None) -> tuple[tuple[int, int], bytes]:
    if font_key is not None and font_key in _NOTDEF_CACHE:
        return _NOTDEF_CACHE[font_key]
    sig = _glyph_signature(font, "\uE000")
    if font_key is not None:
        _NOTDEF_CACHE[font_key] = sig
    return sig


def _strip_missing_glyphs(text: str, font: Any) -> str:
    """按字体实例（文件/字号/字重索引）剔除 .notdef 缺字形及孤立变体选择符 U+FE0E/U+FE0F。"""
    if not text or not hasattr(font, "getmask"):
        return text
    font_key = _font_cache_key(font)
    notdef = _notdef_signature(font, font_key)
    local_cache: dict[str, bool] = {}
    out: list[str] = []
    for ch in text:
        if ch in _VARIATION_SELECTORS:
            continue
        if ch == "\n" or ch.isspace():
            out.append(ch)
            continue
        if font_key is not None:
            cache_key = (font_key, ch)
            ok = _GLYPH_OK_CACHE.get(cache_key)
            if ok is None:
                ok = _glyph_signature(font, ch) != notdef
                if len(_GLYPH_OK_CACHE) >= 8192:
                    _GLYPH_OK_CACHE.clear()
                _GLYPH_OK_CACHE[cache_key] = ok
        else:
            ok = local_cache.get(ch)
            if ok is None:
                ok = _glyph_signature(font, ch) != notdef
                local_cache[ch] = ok
        if ok:
            out.append(ch)
    return "".join(out)


def _node_display_body(node: CardNode, font: Any = None) -> str:
    raw_clean = _sanitize_card_text(node.body)
    body = _strip_missing_glyphs(raw_clean, font) if font is not None else raw_clean
    body = body.strip()
    if node.unexpanded_nested > 0:
        note = f"（内嵌 {node.unexpanded_nested} 条未展开）"
        if font is not None:
            note = _strip_missing_glyphs(note, font)
        body = f"{body}\n{note}" if body else note
    elif not body and node.has_media:
        body = "[图片]"
        if font is not None:
            body = _strip_missing_glyphs(body, font)
    elif not body and raw_clean.strip():
        fallback_body = "[表情]"
        body = _strip_missing_glyphs(fallback_body, font) if font is not None else fallback_body
    return body


def resolve_font(explicit: Path | None, candidates: tuple[Path, ...], *, role: str) -> Path:
    """优先使用显式路径，否则遍历系统候选字体列表；缺字体时抛出清晰诊断。"""
    if explicit is not None:
        path = Path(explicit)
        if not path.is_file():
            raise CardRenderError(f"font_missing:{role}:{path}")
        return path
    for candidate in candidates:
        if candidate.is_file():
            return candidate
    checked = ", ".join(str(p) for p in candidates)
    raise CardRenderError(f"font_not_found:{role}:checked=[{checked}]")


def find_card_fonts() -> tuple[Path, Path] | None:
    """返回可用的 (regular_font, bold_font)，若宿主机未安装候选字体则返回 None。"""
    try:
        return (
            resolve_font(None, REGULAR_FONT_CANDIDATES, role="regular"),
            resolve_font(None, BOLD_FONT_CANDIDATES, role="bold"),
        )
    except CardRenderError:
        return None


def _load_font(ImageFont: Any, path: Path, size: int) -> Any:
    try:
        if not path.is_file():
            raise OSError("font_missing")
        if path.suffix.lower() == ".ttc":
            try:
                return ImageFont.truetype(str(path), size, index=2)
            except OSError:
                return ImageFont.truetype(str(path), size, index=0)
        return ImageFont.truetype(str(path), size)
    except Exception as exc:
        raise CardRenderError(f"font_load_failed:{path}") from exc


def _truncate_single_line(text: str, font: Any, max_width: float) -> str:
    clean = " ".join(_strip_missing_glyphs(_sanitize_card_text(text), font).split())
    if not clean or font.getlength(clean) <= max_width:
        return clean
    ellipsis = "…"
    ellipsis_w = font.getlength(ellipsis)
    if ellipsis_w >= max_width:
        return ellipsis
    lo, hi = 0, len(clean)
    while lo < hi:
        mid = (lo + hi + 1) // 2
        if font.getlength(clean[:mid]) + ellipsis_w <= max_width:
            lo = mid
        else:
            hi = mid - 1
    return clean[:lo] + ellipsis


def _wrap_lines(text: str, font: Any, max_width: float, max_lines: int) -> list[str]:
    text = _strip_missing_glyphs(text, font)
    if not text:
        return []
    lines: list[str] = []
    truncated = False
    paragraphs = text.split("\n")
    for p_idx, para in enumerate(paragraphs):
        if len(lines) >= max_lines:
            truncated = True
            break
        if not para:
            if lines:
                lines.append("")
            continue
        pos = 0
        while pos < len(para):
            if len(lines) >= max_lines:
                truncated = True
                break
            # 贪心二分找本行能容纳的最大字符数
            lo, hi = pos + 1, len(para)
            if font.getlength(para[pos:lo]) > max_width:
                hi = lo
            else:
                while lo < hi:
                    mid = (lo + hi + 1) // 2
                    if font.getlength(para[pos:mid]) <= max_width:
                        lo = mid
                    else:
                        hi = mid - 1
            lines.append(para[pos:lo])
            pos = lo
        if truncated:
            break
        if p_idx < len(paragraphs) - 1 and len(lines) >= max_lines and any(paragraphs[p_idx + 1:]):
            truncated = True
            break

    if truncated and lines:
        last = lines[-1]
        ellipsis = "…"
        ellipsis_w = font.getlength(ellipsis)
        while last and font.getlength(last) + ellipsis_w > max_width:
            last = last[:-1]
        lines[-1] = last + ellipsis
    return lines


def _build_circle_mask(Image: Any, ImageDraw: Any, hi_size: int) -> Any:
    mask = Image.new("L", (hi_size, hi_size), 0)
    draw = ImageDraw.Draw(mask)
    draw.ellipse((0, 0, hi_size - 1, hi_size - 1), fill=255)
    return mask


def _render_avatar(Image: Any, ImageOps: Any, raw: bytes | None, mask: Any, size: int = AVATAR_SIZE) -> Any:
    hi = size * 2
    resampling = Image.Resampling.LANCZOS
    if raw:
        try:
            with Image.open(io.BytesIO(raw)) as src:
                w, h = src.size
                if w > 0 and h > 0 and w * h <= _MAX_AVATAR_PIXELS:
                    fitted = ImageOps.fit(src.convert("RGBA"), (hi, hi), method=resampling)
                    canvas = Image.new("RGBA", (hi, hi), (0, 0, 0, 0))
                    canvas.paste(fitted, (0, 0), mask)
                    return canvas.resize((size, size), resample=resampling)
        except Exception:
            pass
    placeholder = Image.new("RGBA", (hi, hi), _COLOR_PLACEHOLDER)
    canvas = Image.new("RGBA", (hi, hi), (0, 0, 0, 0))
    canvas.paste(placeholder, (0, 0), mask)
    return canvas.resize((size, size), resample=resampling)


def render_card_png(
    spec: CardSpec,
    avatars: Mapping[int, bytes],
    *,
    regular_font: Path | None = None,
    bold_font: Path | None = None,
    max_height: int | None = None,
) -> bytes:
    """将 CardSpec 渲染为 660px 宽、高 ≤MAX_HEIGHT 的 PNG 字节流。"""
    try:
        from PIL import Image, ImageDraw, ImageFont, ImageOps
    except Exception as exc:
        raise CardRenderError("pillow_unavailable") from exc

    if not spec.nodes:
        raise CardRenderError("empty_card_nodes")

    height_limit = MAX_HEIGHT if max_height is None else max_height

    try:
        reg_path = resolve_font(regular_font, REGULAR_FONT_CANDIDATES, role="regular")
        bold_path = resolve_font(bold_font, BOLD_FONT_CANDIDATES, role="bold")
        font_title = _load_font(ImageFont, bold_path, 20)
        font_sender = _load_font(ImageFont, bold_path, 14)
        font_body = _load_font(ImageFont, reg_path, 15)
        font_muted = _load_font(ImageFont, reg_path, 13)

        title_text = _truncate_single_line(spec.title or DEFAULT_CARD_TITLE, font_title, CARD_WIDTH - MARGIN_X * 2)
        if not title_text:
            title_text = _truncate_single_line(DEFAULT_CARD_TITLE, font_title, CARD_WIDTH - MARGIN_X * 2) or "Chat Record"
        total_display = spec.total_count if spec.total_count > 0 else len(spec.nodes)
        partial_clean = _strip_missing_glyphs(_sanitize_card_text(spec.partial_note), font_muted).strip()
        footer_text = f"共 {total_display} 条记录"
        if partial_clean:
            footer_text = f"{footer_text} · {partial_clean}"
        footer_lines = _wrap_lines(footer_text, font_muted, CARD_WIDTH - MARGIN_X * 2, max_lines=3)

        header_top = 20
        title_line_h = 28
        header_divider_y = header_top + title_line_h + 12
        list_start_y = header_divider_y + 1 + 14

        sender_line_h = 20
        body_line_h = 22
        muted_line_h = 20
        item_gap = 14
        omitted_block_h = muted_line_h + 10
        footer_block_h = 10 + 1 + 12 + len(footer_lines) * muted_line_h + 16

        candidates = spec.nodes[:MAX_NODES]
        laid_out: list[dict[str, Any]] = []
        cursor_y = list_start_y

        for idx, node in enumerate(candidates):
            depth = min(max(0, node.depth), MAX_INDENT_DEPTH)
            indent = depth * INDENT_STEP
            col_width = max(120, CONTENT_WIDTH - indent)
            if node.sender_label is not None:
                sender_text = _truncate_single_line(node.sender_label, font_sender, col_width)
                if not sender_text:
                    sender_text = _truncate_single_line(DEFAULT_SENDER_NAME, font_sender, col_width) or "Member"
            else:
                sender_text = ""
            body_text = _node_display_body(node, font_body)
            body_lines = _wrap_lines(body_text, font_body, col_width, MAX_BODY_LINES)

            text_h = (sender_line_h if sender_text else 0) + len(body_lines) * body_line_h
            if sender_text and body_lines:
                text_h += 3
            content_h = max(AVATAR_SIZE, text_h)
            step_h = content_h + item_gap

            more_remaining = (len(spec.nodes) > idx + 1)
            need_omitted = omitted_block_h if more_remaining else 0
            if laid_out and cursor_y + step_h + need_omitted + footer_block_h > height_limit:
                break
            laid_out.append({
                "y": cursor_y,
                "height": content_h,
                "depth": depth,
                "indent": indent,
                "sender": sender_text,
                "sender_id": node.sender_id,
                "body_lines": body_lines,
            })
            cursor_y += step_h

        omitted = max(0, len(spec.nodes) - len(laid_out))
        if omitted > 0:
            omitted_y = cursor_y
            cursor_y += omitted_block_h
        else:
            omitted_y = None

        footer_divider_y = cursor_y + 2
        total_height = footer_divider_y + 1 + 12 + len(footer_lines) * muted_line_h + 16
        if total_height > height_limit:
            raise CardRenderError("card_height_exceeded")

        image = Image.new("RGB", (CARD_WIDTH, total_height), _COLOR_BG)
        draw = ImageDraw.Draw(image)

        # 页眉
        draw.text((MARGIN_X, header_top), title_text, font=font_title, fill=_COLOR_TITLE)
        draw.line((MARGIN_X, header_divider_y, CARD_WIDTH - MARGIN_X, header_divider_y), fill=_COLOR_DIVIDER, width=1)

        # 头像圆形抗锯齿遮罩与占位图缓存
        circle_mask = _build_circle_mask(Image, ImageDraw, AVATAR_SIZE * 2)
        avatar_cache: dict[int | None, Any] = {}
        placeholder_avatar = _render_avatar(Image, ImageOps, None, circle_mask, AVATAR_SIZE)

        for item in laid_out:
            y = item["y"]
            indent = item["indent"]
            avatar_x = MARGIN_X + indent
            text_x = avatar_x + AVATAR_SIZE + AVATAR_GAP

            if item["depth"] > 0:
                bar_x = avatar_x - 10
                draw.rectangle((bar_x, y + 2, bar_x + 1, y + item["height"] - 2), fill=_COLOR_NEST_BAR)

            uid = item["sender_id"]
            if uid is None:
                avatar_img = placeholder_avatar
            elif uid in avatar_cache:
                avatar_img = avatar_cache[uid]
            else:
                raw = avatars.get(uid)
                avatar_img = _render_avatar(Image, ImageOps, raw, circle_mask, AVATAR_SIZE) if raw else placeholder_avatar
                avatar_cache[uid] = avatar_img
            image.paste(avatar_img, (avatar_x, y), avatar_img)

            ty = y
            if item["sender"]:
                draw.text((text_x, ty), item["sender"], font=font_sender, fill=_COLOR_SENDER)
                ty += sender_line_h + 3
            for line in item["body_lines"]:
                draw.text((text_x, ty), line, font=font_body, fill=_COLOR_BODY)
                ty += body_line_h

        if omitted_y is not None and omitted > 0:
            omitted_text = _strip_missing_glyphs(f"… 还有 {omitted} 条见归档", font_muted)
            draw.text((MARGIN_X, omitted_y), omitted_text, font=font_muted, fill=_COLOR_MUTED)

        # 页脚
        draw.line((MARGIN_X, footer_divider_y, CARD_WIDTH - MARGIN_X, footer_divider_y), fill=_COLOR_DIVIDER, width=1)
        fy = footer_divider_y + 1 + 12
        for line in footer_lines:
            draw.text((MARGIN_X, fy), line, font=font_muted, fill=_COLOR_MUTED)
            fy += muted_line_h

        buf = io.BytesIO()
        image.save(buf, format="PNG", optimize=True)
        png_bytes = buf.getvalue()
        if not png_bytes or len(png_bytes) > CARD_MAX_BYTES:
            raise CardRenderError("card_bytes_exceeded")
        return png_bytes
    except CardRenderError:
        raise
    except Exception as exc:
        raise CardRenderError(f"render_failed:{type(exc).__name__}") from exc


def _png_dimensions(png_bytes: bytes) -> tuple[int, int]:
    if len(png_bytes) < 24 or not png_bytes.startswith(_PNG_MAGIC) or png_bytes[12:16] != b"IHDR":
        raise CardRenderError("invalid_card_png")
    width, height = struct.unpack(">II", png_bytes[16:24])
    if width <= 0 or height <= 0:
        raise CardRenderError("invalid_card_dimensions")
    return width, height


def save_card(root: Path, png_bytes: bytes, *, max_files: int = 200) -> CardArtifact:
    """校验 PNG 并原子写入 <root>/cards/<sha256>.png，超上限按 mtime 淘汰旧卡片。"""
    if not isinstance(png_bytes, (bytes, bytearray)) or not 0 < len(png_bytes) <= CARD_MAX_BYTES:
        raise CardRenderError("invalid_card_size")
    data = bytes(png_bytes)
    width, height = _png_dimensions(data)
    digest = hashlib.sha256(data).hexdigest()
    filename = f"{digest}.png"
    cards_dir = root / "cards"
    try:
        _ensure_private_dir(cards_dir)
        _write_private_file(cards_dir, filename, data, sync=True)
        qq_media._sync_dir(root)
    except OSError as exc:
        raise CardRenderError("card_save_failed") from exc

    if max_files > 0:
        try:
            entries: list[tuple[int, str, Path]] = []
            for item in cards_dir.iterdir():
                if not _CARD_FILE.fullmatch(item.name):
                    continue
                try:
                    info = item.lstat()
                except OSError:
                    continue
                if stat.S_ISREG(info.st_mode):
                    entries.append((info.st_mtime_ns, item.name, item))
            if len(entries) > max_files:
                entries.sort()
                to_drop = len(entries) - max_files
                for _, name, path in entries:
                    if to_drop <= 0:
                        break
                    if name == filename:
                        continue
                    path.unlink(missing_ok=True)
                    to_drop -= 1
        except OSError:
            pass

    return CardArtifact(
        relative_path=f"cards/{filename}",
        sha256=digest,
        bytes=len(data),
        width=width,
        height=height,
    )


@asynccontextmanager
async def open_card(root: Path, card: Mapping[str, Any]) -> AsyncIterator[BinaryIO]:
    """严格校验卡片路径、长度与 SHA-256，供 send 进程只读上传。"""
    if not isinstance(card, Mapping):
        raise qq_media.MediaError("original_missing")
    digest = card.get("sha256")
    size = card.get("bytes")
    relative = card.get("relative_path")
    if (not isinstance(digest, str) or not _DIGEST.fullmatch(digest)
            or type(size) is not int or not 0 < size <= CARD_MAX_BYTES
            or relative != f"cards/{digest}.png"):
        raise qq_media.MediaError("original_missing")
    async with qq_media._open_verified(root / relative, {"bytes": size, "sha256": digest}) as fh:
        yield fh
