#!/usr/bin/env python3
"""QQ → Telegram 单进程兼容入口。TG → QQ 回传使用 split_bridge.py。"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import json
import logging
import os
import re
import signal
import shutil
import sqlite3
import sys
import tomllib
from dataclasses import dataclass, field
from datetime import datetime, timezone
from functools import partial
from html import escape as html_escape, unescape as html_unescape
from itertools import groupby
from pathlib import Path
from typing import Any, BinaryIO

import aiohttp

import forward_card
import qq_content
import qq_media
import tg_egress
from archive_relations import FORWARD_EXPAND
from storage import MEDIA_DEFAULTS, Storage, _normalize, json_object, now_ms

LOG = logging.getLogger("bridge")

DEFAULT_CONFIG = Path.home() / ".config" / "tgqq" / "bridge.toml"
STORAGE_DEFAULTS = {
    "root": "~/.local/state/tgqq/archive",
    "soft_limit_gb": 20,
    "hard_limit_gb": 40,
    "retention_days": 0,
}
OUTBOX_DEFAULTS = {"max_backlog": 5000, "max_retry": 8, "late_after_seconds": 300}
RATELIMIT_DEFAULTS = {
    "tg_per_chat_per_min": 20,
    "tg_global_per_sec": 30,
    "tg_history_per_sec": 5,
    "qq_per_group_per_min": 10,
}
ARCHIVE_DEFAULTS = {"target_kind": "", "allow_backfill": True, "backfill_page_size": 50}
QQ_IMAGE_FETCH = "fetch_qq_image"
FORWARD_SOURCE_LIMIT = 256
TG_PHOTO_MAX = 10_000_000
TG_DOCUMENT_MAX = 50_000_000
TG_VIDEO_MAX = 50_000_000
TG_CAPTION_MAX = 1024
CAPTION_BODY_MAX = 900
TG_SEND_TIMEOUT = 150
TG_CLAIM_TIMEOUT = TG_SEND_TIMEOUT + 15
LEGACY_REVERSE_ERROR = "TG → QQ 回传请使用 split_bridge.py，兼容入口只接受 QQ → TG 路由"


# ─────────────────────────────── 配置 ───────────────────────────────
@dataclass(frozen=True)
class Route:
    qq_group_id: int
    tg_chat_id: int
    direction: str = "both"
    tg_topic_live: int = 0
    tg_topic_history: int = 0
    backfill: bool = True
    show_sender: bool = True
    enabled: bool = True
    tg_allowed_user_ids: tuple[int, ...] = ()
    tg_allow_all_users: bool = False

    def __post_init__(self) -> None:
        direction = self.direction.strip().lower() if isinstance(self.direction, str) else self.direction
        if direction not in ("qq_to_tg", "tg_to_qq", "both"):
            raise ValueError(f"direction 无效：{self.direction!r}，允许 qq_to_tg、tg_to_qq、both")
        object.__setattr__(self, "direction", direction)
        if not tg_egress.valid_int(self.qq_group_id):
            raise ValueError("qq_group_id 必须是正整数")
        if not tg_egress.valid_int(self.tg_chat_id, minimum=-2**63) or not self.tg_chat_id:
            raise ValueError("tg_chat_id 必须是非零整数")
        for key in ("tg_topic_live", "tg_topic_history"):
            value = getattr(self, key)
            if not tg_egress.valid_int(value, minimum=0):
                raise ValueError(f"{key} 必须是非负整数")
        for key in ("backfill", "show_sender", "enabled", "tg_allow_all_users"):
            if not isinstance(getattr(self, key), bool):
                raise ValueError(f"{key} 必须是布尔值")
        members = self.tg_allowed_user_ids
        if not isinstance(members, (list, tuple)):
            raise ValueError("tg_allowed_user_ids 必须是列表")
        # "*" 表示放行该群全部人类用户（机器人账号与自身仍被拒绝）。写成
        # tg_allowed_user_ids = ["*"] 或 tg_allow_all_users = true 都等价。
        wildcard = any(member == "*" for member in members)
        members = tuple(member for member in members if member != "*")
        if (len(members) > 256
                or any(not tg_egress.valid_int(member) for member in members) or len(set(members)) != len(members)):
            raise ValueError("tg_allowed_user_ids 必须是最多 256 个不重复的正整数用户 ID（或用 \"*\" 放行全部）")
        object.__setattr__(self, "tg_allowed_user_ids", tuple(sorted(members)))
        if wildcard:
            object.__setattr__(self, "tg_allow_all_users", True)

    def allows_tg_user(self, user_id: int) -> bool:
        """该 TG 发送者是否获准回传到 QQ。"""
        return self.tg_allow_all_users or user_id in self.tg_allowed_user_ids

    @property
    def has_tg_senders(self) -> bool:
        return self.tg_allow_all_users or bool(self.tg_allowed_user_ids)

    @property
    def allows_qq_to_tg(self) -> bool:
        return self.direction in ("qq_to_tg", "both")

    @property
    def allows_tg_to_qq(self) -> bool:
        return self.direction in ("tg_to_qq", "both")

    @property
    def live_target(self) -> tuple[int, int]:
        return self.tg_chat_id, self.tg_topic_live

    @property
    def history_target(self) -> tuple[int, int]:
        return self.tg_chat_id, self.tg_topic_history or self.tg_topic_live


@dataclass
class Config:
    qq_ws_url: str = "ws://127.0.0.1:3001"
    display_timezone: str = "Asia/Shanghai"
    hashtag_sender: bool = False          # 是否给发送者加聚合话题标签
    hashtag_group: bool = False           # 是否给群名加聚合话题标签
    id_prefix: str = "#"                   # 归档编号前缀：主人要求 # 直接挨着数字，方便点开/复制
    qq_group_id: int = 0
    bot_uin: int = 0
    tg_token: str = ""
    tg_bot_id: int = 0
    tg_chat_id: int = 0
    tg_api_base: str = "https://api.telegram.org"
    dry_run: bool = True
    qq_to_tg: bool = True
    tg_to_qq: bool = True
    show_sender: bool = True
    max_text: int = 3500
    tg_poll_timeout: int = 30
    media: dict[str, Any] = field(default_factory=dict)
    storage: dict[str, Any] = field(default_factory=dict)
    outbox: dict[str, Any] = field(default_factory=dict)
    ratelimit: dict[str, Any] = field(default_factory=dict)
    archive: dict[str, Any] = field(default_factory=dict)
    routes: list[Route] = field(default_factory=list)
    split_tg_to_qq: bool = False

    def __post_init__(self) -> None:
        self.media = MEDIA_DEFAULTS | self.media
        self.storage = STORAGE_DEFAULTS | self.storage
        self.outbox = OUTBOX_DEFAULTS | self.outbox
        self.ratelimit = RATELIMIT_DEFAULTS | self.ratelimit
        self.archive = ARCHIVE_DEFAULTS | self.archive
        if not self.routes and self.qq_group_id and self.tg_chat_id:
            direction = "both"
            if self.qq_to_tg != self.tg_to_qq:
                direction = "qq_to_tg" if self.qq_to_tg else "tg_to_qq"
            self.routes = [Route(self.qq_group_id, self.tg_chat_id, direction,
                                 show_sender=self.show_sender, enabled=self.qq_to_tg or self.tg_to_qq)]

        self.qq_routes: dict[int, Route] = {}
        self.tg_routes: dict[tuple[int, int], Route] = {}
        groups: set[int] = set()
        targets: dict[tuple[int, int], Route] = {}
        for route in self.routes:
            group = route.qq_group_id
            if group in groups:
                raise ValueError(f"[[routes]] 中 qq_group_id 重复：{group}")
            groups.add(group)
            if not route.enabled:
                continue
            target = route.live_target
            previous = targets.get(target)
            if previous and (previous.allows_tg_to_qq or route.allows_tg_to_qq):
                raise ValueError(f"[[routes]] 回传目标 (tg_chat_id, tg_topic_live) {target} 冲突："
                                 f"QQ 群 {previous.qq_group_id} 和 {group}")
            targets[target] = route
            self.qq_routes[group] = route
            if route.allows_tg_to_qq:
                self.tg_routes[target] = route

    @classmethod
    def load(cls, path: Path, *, load_tg_token: bool = True, split_mode: bool = False) -> "Config":
        raw: dict[str, Any] = {}
        if path.exists():
            with path.open("rb") as fh:
                raw = tomllib.load(fh)
        settings = {k: v for k, v in raw.items() if k in cls.__dataclass_fields__}
        if split_mode:
            storage = raw.get("storage")
            if not isinstance(storage, dict):
                raise ValueError("拆分模式必须显式设置 storage.root")
            archive_root = storage.get("root")
            if not isinstance(archive_root, str) or not archive_root.strip():
                raise ValueError("拆分模式必须显式设置 storage.root")
            settings["storage"] = storage | {"root": str(path.absolute().parent / Path(archive_root).expanduser())}
        read_token = load_tg_token and not (split_mode and raw.get("dry_run", True) is not False)
        if not read_token:
            settings.pop("tg_token", None)
        if "routes" in raw:
            legacy = {"qq_group_id", "tg_chat_id", "qq_to_tg", "tg_to_qq", "show_sender"}
            if legacy.intersection(raw):
                LOG.info("同时配置了 [[routes]] 和旧版顶层路由键，采用 [[routes]]")
                for key in legacy:
                    settings.pop(key, None)
            if not isinstance(raw["routes"], list):
                raise ValueError("routes 必须使用 [[routes]] 数组表")
            routes = []
            for index, entry in enumerate(raw["routes"], start=1):
                try:
                    route = Route(**entry)
                    if split_mode and route.enabled and route.allows_tg_to_qq and "direction" not in entry:
                        raise ValueError("拆分回传路由必须显式设置 direction")
                    routes.append(route)
                except (TypeError, ValueError) as exc:
                    raise ValueError(f"[[routes]] 第 {index} 条配置无效：{exc}") from exc
            settings["routes"] = routes
        cfg = cls(**settings)
        if not read_token:
            return cfg
        token_file = raw.get("tg_token_file")
        if not cfg.tg_token and token_file:
            p = Path(os.path.expanduser(str(token_file)))
            if p.exists():
                cfg.tg_token = p.read_text(encoding="utf-8").strip()
        if not cfg.tg_token:
            cfg.tg_token = os.environ.get("TG_BOT_TOKEN", "").strip()
        return cfg

    def validate(self) -> list[str]:
        problems = []
        if not self.routes:
            if not self.qq_group_id:
                problems.append("qq_group_id 未配置")
            if not self.tg_chat_id:
                problems.append("tg_chat_id 未配置")
        if not self.tg_token:
            problems.append("tg_token / tg_token_file 未配置")
        elif not self.dry_run and any(route.allows_qq_to_tg for route in self.qq_routes.values()):
            if tg_egress.token_bot_id(self.tg_token) is None:
                problems.append("正式发送器需要包含数字机器人 ID 的 Telegram 令牌")
        if problem := tg_egress.settings_problem(self):
            problems.append(problem)
        if problem := qq_media.settings_problem(self.media, self.storage):
            problems.append(problem)
        if problem := qq_content.settings_problem(self.archive):
            problems.append(problem)
        if self.tg_bot_id and self.tg_token and tg_egress.token_bot_id(self.tg_token) != self.tg_bot_id:
            problems.append("tg_bot_id 与 Telegram 令牌中的机器人 ID 不符")
        return problems


# ─────────────────────────────── 文本渲染 ───────────────────────────────
@dataclass
class Outbound:
    """一次待发送的消息（与平台无关的中间表示）。"""

    text: str = ""
    image_urls: list[str] = field(default_factory=list)
    image_bytes: list[bytes] = field(default_factory=list)


def _segments(message: Any) -> list[dict[str, Any]]:
    if isinstance(message, list):
        return [s for s in message if isinstance(s, dict)]
    return []


def render_onebot_message(event: dict[str, Any], cfg: Config, *, archive: bool = False,
                          route: Route | None = None, ignore_bot_uin: bool = True) -> Outbound | None:
    """把一条 OneBot 群消息渲染成发往 TG 的内容；不需要转发的返回 None。"""
    if event.get("post_type") != "message" or event.get("message_type") != "group":
        return None
    route = route or cfg.qq_routes.get(int(event.get("group_id") or 0))
    if route is None or (not archive and not route.allows_qq_to_tg):
        return None
    sender = int(event.get("user_id") or 0)
    if ignore_bot_uin and cfg.bot_uin and sender == cfg.bot_uin:  # 防回环：自己发的不要转
        return None

    out = Outbound()
    message = event.get("message")
    texts = [message] if archive and isinstance(message, str) else []
    for seg in _segments(event.get("message")):
        kind = seg.get("type")
        data = seg.get("data")
        if not isinstance(data, dict):
            data = {}
        if kind == "text":
            texts.append(str(data.get("text", "")))
        elif kind == "image":
            url = str(data.get("url") or "")
            if url and not archive:
                out.image_urls.append(url)
            if archive or not url:
                texts.append("[图片]")
        elif kind == "at":
            qq = str(data.get("qq", ""))
            texts.append("" if qq == "all" else f"@{qq}")
        elif kind == "face":
            texts.append("")
        elif archive and isinstance(kind, str) and (content := qq_content.content_text(kind, data)) is not None:
            texts.append(content)
        elif kind == "reply":
            continue
        elif archive and isinstance(kind, str) and kind in qq_media.MEDIA_KINDS and data.get("name"):
            texts.append(f"[{kind} {data['name']}]")
        else:
            texts.append(f"[{kind}]")
    body = "".join(texts)
    if archive:
        out.text = body
        return out
    body = body.strip()
    if not body and not out.image_urls:
        return None
    who = _qq_sender_label(event, sender) if route.show_sender else ""
    out.text = f"{who}: {body}" if who and body else (who or body)
    if len(out.text) > cfg.max_text:
        out.text = out.text[: cfg.max_text] + "…"
    return out


def _qq_sender_label(event: dict[str, Any], sender_id: int) -> str:
    sender = event.get("sender") or {}
    return str(sender.get("card") or sender.get("nickname") or sender_id)


_NODE_TRUNCATE_SUFFIX = "…(已截断)"
_FORWARD_PARTIAL_REASONS = {
    "node_limit": "节点数达上限",
    "depth_limit": "嵌套层数达上限",
    "byte_limit": "响应大小达上限",
    "action_timeout": "拉取超时",
    "action_unavailable": "拉取服务暂不可用",
    "action_rejected": "拉取请求被拒绝",
    "media_limit": "媒体数量达上限",
    "cycle": "检测到循环引用",
    "repeated_reference": "跳过重复引用",
    "unsupported_reference": "包含不支持的子转发引用",
    "unsupported_action": "适配器不支持展开",
    "unsupported_format": "响应格式不支持",
    "unverified_group": "子转发群校验未通过",
    "unverified_forward": "子转发标识校验未通过",
}
_FORWARD_NOTE_REASONS = {"cycle", "repeated_reference"}
_HTML_TAG = re.compile(r"<[^>]+>")


def _utf16_len(text: str) -> int:
    return sum(1 + (ord(ch) > 0xFFFF) for ch in text)


def _html_plain_utf16_len(html_text: str) -> int:
    """按 Telegram 规则剥离标签并反转义实体后统计 UTF-16 码元。"""
    return _utf16_len(html_unescape(_HTML_TAG.sub("", html_text)))


def _redact_html_text(html_text: str, redact) -> str:
    """仅对 HTML 标签外的文本段执行脱敏，反转义后再重新转义，避免破坏标签与实体。"""
    parts: list[str] = []
    pos = 0
    for match in _HTML_TAG.finditer(html_text):
        if match.start() > pos:
            segment = html_unescape(html_text[pos:match.start()])
            parts.append(html_escape(redact(segment), quote=False))
        parts.append(match.group(0))
        pos = match.end()
    if pos < len(html_text):
        segment = html_unescape(html_text[pos:])
        parts.append(html_escape(redact(segment), quote=False))
    return "".join(parts)


def _truncate_utf16(text: str, limit: int) -> str:
    if limit <= 0:
        return ""
    units = 0
    end = 0
    for idx, ch in enumerate(text):
        cost = 1 + (ord(ch) > 0xFFFF)
        if units + cost > limit:
            break
        units += cost
        end = idx + 1
    return text[:end]


def _sanitize_tg_forward_placeholder(text: str) -> str:
    """仅用于 TG 呈现：去除正文中系统生成的「合并转发」占位，不改动归档库原文。"""
    return text.replace("[合并转发]", "（内嵌 1 条未展开）")


def _truncate_node_text(text: str, limit: int = qq_content.MAX_NODE_TEXT) -> str:
    if len(text) <= limit:
        return text
    keep = max(0, limit - len(_NODE_TRUNCATE_SUFFIX))
    return text[:keep] + _NODE_TRUNCATE_SUFFIX


def _forward_sender_label(event: dict[str, Any]) -> str | None:
    sender = event.get("sender")
    if isinstance(sender, dict):
        for key in ("card", "nickname"):
            value = sender.get(key)
            if isinstance(value, str) and (label := " ".join(value.split())):
                return label[:120]
    user_id = event.get("user_id")
    if type(user_id) is int and user_id != 0:
        return str(user_id)
    return None


def _forward_partial_notice(reason: str, content: qq_content.ForwardExpansion) -> str:
    detail = _FORWARD_PARTIAL_REASONS.get(reason, "部分内容未展开")
    if reason in _FORWARD_NOTE_REASONS:
        return f"（说明：{detail}）"
    if reason == "node_limit" and content.expected_nodes > len(content.nodes):
        return f"（仅部分展开：{detail}，已展开 {len(content.nodes)}/至少 {content.expected_nodes} 条）"
    return f"（仅部分展开：{detail}）"


def _forward_card_partial_note(reason: str, content: qq_content.ForwardExpansion) -> str:
    detail = _FORWARD_PARTIAL_REASONS.get(reason, "部分内容未展开")
    if reason in _FORWARD_NOTE_REASONS:
        return detail
    if reason == "node_limit" and content.expected_nodes > len(content.nodes):
        return f"仅部分展开：{detail}，已展开 {len(content.nodes)}/至少 {content.expected_nodes} 条"
    return f"仅部分展开：{detail}"


def _tagify(text: str) -> str:
    """把昵称/群名变成 Telegram 能识别的单一话题标签（无空格、无标点）。"""
    out = []
    for ch in text.strip():
        if ch.isspace() or ch in "#@·|/:,.，。！？!?、（）()[]【】":
            if out and out[-1] != "_":
                out.append("_")
        else:
            out.append(ch)
    return "".join(out).strip("_")[:32] or "unknown"


def _format_stamp(message, tz_name: str | None) -> str:
    tz = timezone.utc
    if tz_name:
        try:
            from zoneinfo import ZoneInfo
            tz = ZoneInfo(tz_name)
        except Exception:                     # 未知时区名就退回本机时区
            tz = datetime.now().astimezone().tzinfo or timezone.utc
    source = datetime.fromtimestamp(message["source_at"] / 1000, tz)
    stamp = source.strftime("%m-%d %H:%M")
    if message["time_origin"] == "received":
        stamp += "(接收)"
    return stamp


def _archive_heading(message, show_sender: bool, *,
                     group_label: str | None = None, tz_name: str | None = None,
                     hashtag_sender: bool = False, hashtag_group: bool = False,
                     id_prefix: str = "#", redact=None, html: bool = False) -> str:
    """构造归档消息公共抬头（支持纯文本与 HTML）。"""
    stamp = _format_stamp(message, tz_name)
    project = redact or (lambda text: text)
    bits: list[str] = []
    if show_sender:
        raw = project(" ".join(message["sender_label"].split()))[:40]
        if raw:
            bit = "#" + _tagify(raw) if hashtag_sender else raw
            bits.append(f"<b>{html_escape(bit, quote=False)}</b>" if html else bit)
    group_text = project(" ".join(group_label.split()))[:80] if isinstance(group_label, str) else ""
    group_text = group_text or str(message["group_id"])
    group_bit = "#" + _tagify(group_text) if (hashtag_group and group_label) else group_text
    bits.append(html_escape(group_bit, quote=False) if html else group_bit)
    # 归档编号紧贴 id_prefix，点开/复制都是完整标签
    id_bit = id_prefix[:32] + message["archive_key"][:8]
    bits.append(html_escape(id_bit, quote=False) if html else id_bit)
    stamp_part = html_escape(stamp, quote=False) if html else stamp
    heading = f"[{stamp_part}] " + " · ".join(b for b in bits if b)
    if message["is_backfill"]:
        heading = "[历史] " + heading
    return heading if html else project(heading)


def _clean_caption_body(event: dict[str, Any] | None, mirrored_ordinals: set[int] | frozenset[int],
                        fallback_body: str) -> str:
    """仅用于 TG caption 构造：剔除已随本条媒体发出的 [图片] 占位，保留正文与其它段。"""
    if isinstance(event, dict) and isinstance(raw_message := event.get("message"), list):
        texts: list[str] = []
        for ordinal, seg in enumerate(raw_message):
            if not isinstance(seg, dict):
                continue
            kind = seg.get("type")
            data = seg.get("data")
            if not isinstance(data, dict):
                data = {}
            if kind == "text":
                texts.append(str(data.get("text", "")))
            elif kind == "image":
                if ordinal not in mirrored_ordinals:
                    texts.append("[图片]")
            elif kind == "at":
                qq = str(data.get("qq", ""))
                texts.append("" if qq == "all" else f"@{qq}")
            elif kind == "face":
                texts.append("")
            elif isinstance(kind, str) and (content := qq_content.content_text(kind, data)) is not None:
                texts.append(content)
            elif kind == "reply":
                continue
            elif isinstance(kind, str) and kind in qq_media.MEDIA_KINDS and data.get("name"):
                texts.append(f"[{kind} {data['name']}]")
            else:
                texts.append(f"[{kind}]")
        body = "".join(texts).strip()
    else:
        body = (fallback_body or "").strip()
    return _sanitize_tg_forward_placeholder(body)


def _format_media_notice(media, *, reason: str | None = None, redact=None) -> str:
    """将内部媒体错误码映射为面向 TG 的自然语言提示，禁止暴露内部码。"""
    code = reason or media["reason"] or media["mirror_reason"]
    name = qq_media.checked_name(media)
    if name and redact is not None and redact.hides_name(name):
        name = None
    if code == "tg_payload_limit":
        text = "附件过大，仅本地存档"
    elif media["state"] != "stored" or code is not None:
        text = "附件未存档"
    else:
        return ""
    return f"{name} · {text}" if name else text


def _format_forward_html(
    message,
    nodes: list[forward_card.CardNode] | tuple[forward_card.CardNode, ...],
    *,
    show_sender: bool,
    group_label: str | None = None,
    tz_name: str | None = None,
    id_prefix: str = "#",
    partial_note: str = "",
    max_utf16: int = 4096,
    is_caption: bool = False,
    redact=None,
) -> str:
    """构造合并转发 TG HTML 文本/caption（固定首尾行 + 可选 expandable_blockquote）。"""
    project = redact or (lambda text: text)
    prefix = id_prefix[:32]
    stamp = _format_stamp(message, tz_name)
    group_text = project(" ".join(group_label.split()))[:80] if isinstance(group_label, str) else ""
    group_text = group_text or str(message["group_id"])
    sender_text = project(" ".join(message["sender_label"].split()))[:40] if show_sender else ""

    def _build_top(cur_sender: str, cur_group: str) -> str:
        bits: list[str] = []
        if show_sender and cur_sender:
            bits.append(f"<b>{html_escape(prefix + cur_sender, quote=False)}</b>")
        if cur_group:
            bits.append(html_escape(cur_group, quote=False))
        bits.append(html_escape(stamp, quote=False))
        head = " · ".join(bits)
        return "[历史] " + head if message["is_backfill"] else head

    top = _build_top(sender_text, group_text)

    short_id = message["archive_key"][:8]
    clean_partial = project(partial_note).strip() if partial_note else ""
    content_label = "已展开内容" if clean_partial else "完整内容"
    archive_line = f"{content_label}：归档 {html_escape(prefix + short_id, quote=False)}"
    bottom = f"{html_escape(clean_partial, quote=False)}\n{archive_line}" if clean_partial else archive_line

    limit = min(TG_CAPTION_MAX, max_utf16) if is_caption else min(4096, max_utf16)

    def _fit_plain_fallback() -> str:
        candidate = f"{top}\n{bottom}"
        if _html_plain_utf16_len(candidate) <= limit:
            return candidate
        candidate = f"{top}\n{archive_line}"
        if _html_plain_utf16_len(candidate) <= limit:
            return candidate
        archive_u16 = _html_plain_utf16_len(archive_line)
        top_budget = limit - archive_u16 - 1
        if top_budget > 0:
            cur_sender = sender_text
            cur_group = group_text
            base_no_group_u16 = _html_plain_utf16_len(_build_top(cur_sender, ""))
            if base_no_group_u16 + 3 < top_budget and cur_group:
                group_avail = top_budget - base_no_group_u16 - 3
                if _utf16_len(cur_group) > group_avail:
                    cur_group = (
                        _truncate_utf16(cur_group, group_avail - 1) + "…"
                        if group_avail > 1 else _truncate_utf16(cur_group, group_avail)
                    )
            else:
                cur_group = ""
            if _html_plain_utf16_len(_build_top(cur_sender, cur_group)) > top_budget and cur_sender:
                base_no_sender_u16 = _html_plain_utf16_len(_build_top("", cur_group))
                sender_avail = top_budget - base_no_sender_u16 - _utf16_len(prefix) - 3
                if sender_avail > 1:
                    cur_sender = _truncate_utf16(cur_sender, sender_avail - 1) + "…"
                elif sender_avail == 1:
                    cur_sender = _truncate_utf16(cur_sender, 1)
                else:
                    cur_sender = ""
            shrunk = f"{_build_top(cur_sender, cur_group)}\n{archive_line}"
            if _html_plain_utf16_len(shrunk) <= limit:
                return shrunk
        if archive_u16 <= limit:
            return archive_line
        compact_id = f"归档 {prefix}{short_id}"
        if _utf16_len(compact_id) <= limit:
            return html_escape(compact_id, quote=False)
        if _utf16_len(short_id) <= limit:
            return html_escape(short_id, quote=False)
        return html_escape(_truncate_utf16(short_id, limit), quote=False)

    node_lines: list[str] = []
    for node in nodes:
        body = project(node.body).replace("↳", "").replace("[合并转发]", "").strip()
        if node.unexpanded_nested > 0:
            nested_note = f"（内嵌 {node.unexpanded_nested} 条未展开）"
            body = f"{body} {nested_note}" if body else nested_note
        elif not body and node.has_media:
            body = "[图片]"
        who = " ".join(project(node.sender_label).replace("↳", "").split()) if (show_sender and node.sender_label) else ""
        if who:
            line = f"{who}: {body}" if body else f"{who}:"
        else:
            line = body
        if not line.strip():
            continue
        if node.depth > 0:
            indent = "  " * min(node.depth, 4)
            line = indent + line.replace("\n", "\n" + indent)
        node_lines.append(line)

    top_u16 = _html_plain_utf16_len(top)
    bottom_u16 = _html_plain_utf16_len(bottom)
    quote_budget = limit - top_u16 - bottom_u16 - 2

    if not node_lines or quote_budget < 40:
        return _fit_plain_fallback()

    full_plain = "\n".join(node_lines)
    if _utf16_len(full_plain) <= quote_budget:
        quote_plain = full_plain
    else:
        shown: list[str] = []
        used = 0
        total = len(node_lines)
        for idx, line in enumerate(node_lines):
            rem_after = total - idx - 1
            tail = f"…（其余 {rem_after} 条见归档）" if rem_after > 0 else ""
            tail_cost = (1 + _utf16_len(tail)) if tail else 0
            line_cost = _utf16_len(line) + (1 if shown else 0)
            if used + line_cost + tail_cost <= quote_budget:
                shown.append(line)
                used += line_cost
                continue
            if not shown:
                avail = quote_budget - tail_cost
                if avail > 2:
                    shown.append(_truncate_utf16(line, avail - 1) + "…")
            break
        remaining = total - len(shown)
        if remaining > 0:
            tail_all = f"…（其余 {remaining} 条见归档）"
            if shown:
                shown.append(tail_all)
            elif _utf16_len(tail_all) <= quote_budget:
                shown.append(tail_all)
        quote_plain = "\n".join(shown)

    if not quote_plain.strip():
        return _fit_plain_fallback()
    return f"{top}\n<blockquote expandable>{html_escape(quote_plain, quote=False)}</blockquote>\n{bottom}"


def _archive_parts(message, show_sender: bool, max_text: int, *,
                   group_label: str | None = None, tz_name: str | None = None,
                   hashtag_sender: bool = False, hashtag_group: bool = False,
                   id_prefix: str = "#", redact=None) -> list[str]:
    """Split along code point boundaries within Telegram's UTF-16 budget.

    Heading is human-first (`[11-30 08:59] #发送者 · 群名 · #短ID`) so both the
    sender and the archive id are clickable Telegram hashtags.
    """
    heading = _archive_heading(
        message, show_sender, group_label=group_label, tz_name=tz_name,
        hashtag_sender=hashtag_sender, hashtag_group=hashtag_group,
        id_prefix=id_prefix, redact=redact, html=False,
    )
    project = redact or (lambda text: text)
    body = _sanitize_tg_forward_placeholder(project(message["body"] or "[空消息]"))
    # Reserve room for the heading and both part numbers before splitting.
    heading_units = _utf16_len(heading)
    number_units = 2 * len(str(len(body))) + len(" · /\n")
    cap = min(4096, max(200, max_text, heading_units + number_units + 2))
    budget = cap - heading_units - number_units
    chunks = []
    start = 0
    while start < len(body):
        end, units, boundary = start, 0, start
        while end < len(body):
            char = body[end]
            units += 1 + (ord(char) > 0xFFFF)
            if units > budget:
                break
            end += 1
            if char.isspace():
                boundary = end
        if end < len(body) and boundary > start:
            end = boundary
        chunks.append(body[start:end])
        start = end
    # 只有真的被切成多段时才标 n/m；单段消息不加这种噪音
    if len(chunks) == 1:
        return [f"{heading}\n{chunks[0]}"]
    return [f"{heading} · {number}/{len(chunks)}\n{chunk}"
            for number, chunk in enumerate(chunks, 1)]


def _tg_message(update: dict[str, Any]) -> dict[str, Any]:
    return update.get("message") or update.get("channel_post") or {}


def _tg_target(message: dict[str, Any]) -> tuple[int, int]:
    return int((message.get("chat") or {}).get("id") or 0), int(message.get("message_thread_id") or 0)


def render_tg_update(update: dict[str, Any], cfg: Config, bot_id: int, *,
                     route: Route | None = None) -> Outbound | None:
    """把一条 Telegram update 渲染成发往 QQ 群的内容；不相关返回 None。"""
    msg = _tg_message(update)
    route = route or cfg.tg_routes.get(_tg_target(msg))
    if route is None:
        return None
    frm = msg.get("from") or {}
    if bot_id and int(frm.get("id") or 0) == bot_id:     # 防回环
        return None

    who = ""
    if route.show_sender:
        who = frm.get("first_name") or frm.get("username") or str(frm.get("id", ""))

    out = Outbound()
    text = (msg.get("text") or msg.get("caption") or "").strip()
    if "/rm" == text:
        return None
    photos = msg.get("photo") or []
    if photos:
        out.image_bytes.append(b"")  # 占位：真正的字节在发送阶段按 file_id 拉取
        out.__dict__["photo_file_id"] = photos[-1].get("file_id", "")
    doc = msg.get("document")
    if doc and (doc.get("mime_type") or "").startswith("image/"):
        out.__dict__["photo_file_id"] = doc.get("file_id", "")
        out.image_bytes.append(b"")
    out.text = f"{who}: {text}" if who and (text or out.image_bytes) else (who or text)
    if not out.text and not out.image_bytes:
        return None
    if len(out.text) > cfg.max_text:
        out.text = out.text[: cfg.max_text] + "…"
    return out


# ─────────────────────────────── OneBot 客户端 ───────────────────────────────
class OneBotUnavailable(RuntimeError):
    """The socket was unavailable before writing an API request."""


class OneBot:
    def __init__(self, cfg: Config, session: aiohttp.ClientSession) -> None:
        self.cfg = cfg
        self.session = session
        self.ws: aiohttp.ClientWebSocketResponse | None = None
        self._reported_offline = False
        self.pending: dict[str, asyncio.Future] = {}
        self._seq = 0

    @property
    def send_available(self) -> bool:
        return self.ws is not None and not self.ws.closed and not self._reported_offline

    async def run(self, on_event, *, on_disconnect=None) -> None:
        backoff = 1
        while True:
            try:
                async with self.session.ws_connect(self.cfg.qq_ws_url, heartbeat=30) as ws:
                    self.ws = ws
                    backoff = 1
                    LOG.info("已连接 OneBot WS")
                    async for raw in ws:
                        if raw.type != aiohttp.WSMsgType.TEXT:
                            if raw.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                                break
                            continue
                        try:
                            data = json.loads(raw.data)
                        except (ValueError, RecursionError):
                            LOG.warning("忽略 OneBot 非 JSON 帧")
                            continue
                        if not isinstance(data, dict):
                            continue
                        echo = data.get("echo")
                        if "echo" in data:
                            fut = self.pending.pop(echo, None) if isinstance(echo, str) else None
                            if fut is not None and not fut.done():
                                fut.set_result(data)
                        elif data.get("post_type"):
                            if data["post_type"] == "meta_event" and data.get("meta_event_type") == "heartbeat":
                                status = data.get("status")
                                if isinstance(status, dict):
                                    if status.get("online") is False or status.get("good") is False:
                                        self._reported_offline = True
                                    elif status.get("online") is True and status.get("good") is True:
                                        self._reported_offline = False
                            if on_event is not None:
                                await on_event(data)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                LOG.warning("OneBot 连接异常（%s）", type(exc).__name__)
                if on_disconnect is not None and isinstance(exc, sqlite3.Error):
                    raise
            finally:
                self.ws = None
                for fut in self.pending.values():
                    if not fut.done():
                        fut.set_exception(RuntimeError("OneBot 连接断开"))
                self.pending.clear()
                if on_disconnect is not None:
                    on_disconnect("onebot_disconnect")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)

    async def call(self, action: str, params: dict[str, Any], timeout: float = 20.0) -> dict[str, Any]:
        ws = self.ws
        if ws is None or ws.closed:
            raise OneBotUnavailable("OneBot 未连接")
        self._seq += 1
        echo = f"b{self._seq}"
        fut = asyncio.get_running_loop().create_future()
        self.pending[echo] = fut
        try:
            async with asyncio.timeout(timeout):
                await ws.send_json({"action": action, "params": params, "echo": echo})
                return await fut
        finally:
            self.pending.pop(echo, None)
            if fut.done() and not fut.cancelled():
                fut.exception()
            else:
                fut.cancel()


# ─────────────────────────────── Telegram 客户端 ───────────────────────────────
class TelegramError(RuntimeError):
    def __init__(self, status: int, data=None, *, redirect=False):
        self.status = status
        self.code = "tg_redirect" if redirect else f"telegram_http_{status}"
        self.retry_after_ms = None
        data = data if isinstance(data, dict) else {}
        parameters = data.get("parameters")
        parameters = parameters if isinstance(parameters, dict) else {}
        if status == 429:
            self.retry_after_ms = tg_egress.retry_after_ms(parameters.get("retry_after"))
        elif status == 400:
            description = data.get("description")
            reason = (description[:512].lower().removeprefix("bad request: ")
                      if isinstance(description, str) else "")
            migrated = parameters.get("migrate_to_chat_id")
            if (type(migrated) is int and -2**63 <= migrated < 0
                    or reason.startswith("group chat was upgraded to a supergroup chat")):
                self.code = "migration_required"
            elif reason.startswith(("not enough rights to send", "have no rights to send",
                                    "chat_write_forbidden", "chat not found", "bot is not a member",
                                    "bot was kicked", "need administrator rights")):
                self.code = "permissions_disabled"
        super().__init__(self.code)


class Telegram:
    def __init__(self, cfg: Config, session: aiohttp.ClientSession) -> None:
        self.cfg = cfg
        self.session = session

    def _url(self, method: str) -> str:
        return f"{self.cfg.tg_api_base.rstrip('/')}/bot{self.cfg.tg_token}/{method}"

    async def call(self, method: str, *, upload: tuple[str, BinaryIO, str, str] | None = None,
                   uploads: list[tuple[str, BinaryIO, str, str]] | None = None,
                   result_limit: int | None = None, **params: Any) -> Any:
        if upload is None and uploads is None:
            body = {"json": params}
        else:
            form = aiohttp.FormData()
            for key, value in params.items():
                form.add_field(key, json.dumps(value) if isinstance(value, (list, dict)) else str(value))
            for field, file, name, mime in uploads if uploads is not None else (upload,):
                form.add_field(field, file, filename=name, content_type=mime)
            body = {"data": form}
        async with self.session.post(self._url(method), **body, allow_redirects=False,
                                     timeout=aiohttp.ClientTimeout(total=60)) as resp:
            status = resp.status
            if 300 <= status < 400:
                raise TelegramError(502, redirect=True)
            if status not in (200, 400, 429):
                raise TelegramError(status if 400 <= status <= 599 else 502)
            try:
                if result_limit is None:
                    data = await resp.json(content_type=None)
                else:
                    if resp.content_length is not None and resp.content_length > result_limit:
                        raise TelegramError(status if status != 200 else 502)
                    raw = bytearray()
                    async for chunk in resp.content.iter_chunked(65536):
                        if len(raw) + len(chunk) > result_limit:
                            raise TelegramError(status if status != 200 else 502)
                        raw.extend(chunk)
                    data = json.loads(raw)
            except (ValueError, RecursionError):
                raise TelegramError(status if status != 200 else 502) from None
            except (aiohttp.ClientError, OSError):
                if status == 200:
                    raise
                raise TelegramError(status) from None
        if status != 200:
            raise TelegramError(status, data)
        if not isinstance(data, dict) or data.get("ok") is not True:
            status = data.get("error_code") if isinstance(data, dict) and data.get("ok") is False else None
            raise TelegramError(status if type(status) is int and 400 <= status <= 599 else 502, data)
        return data.get("result")

# ─────────────────────────────── 主流程 ───────────────────────────────
def _media_method(media):
    mime, size = media["mime"], media["bytes"]
    if size == 0:
        return None
    if media["kind"] == "image" and mime in ("image/jpeg", "image/png") and size <= TG_PHOTO_MAX:
        return "photo"
    if media["kind"] == "video" and mime == "video/mp4" and size <= TG_VIDEO_MAX:
        return "video"
    return "document" if size <= TG_DOCUMENT_MAX else None


def _telegram_message_id(result, params, *, strict=False):
    if not isinstance(result, dict) or not _valid_tg_id(msg_id := result.get("message_id")):
        return None
    chat, topic = result.get("chat"), result.get("message_thread_id")
    expected_topic = params.get("message_thread_id")
    reply_to = params.get("reply_parameters", {}).get("message_id")
    if (chat is not None or strict) and (not isinstance(chat, dict) or type(chat.get("id")) is not int
                                         or chat["id"] != params["chat_id"]):
        return None
    # Real supergroups echo message_thread_id even without topics: for a reply it repeats the
    # replied-to id. With no expected topic, only that reply thread counts as the right place.
    thread_ok = topic == expected_topic or (expected_topic is None and topic == reply_to)
    if (topic is not None and not _valid_tg_id(topic)
            or (strict or "message_thread_id" in result) and not thread_ok
            or msg_id == reply_to):
        return None
    return msg_id


class Bridge:
    def __init__(self, cfg: Config, storage: Storage | None = None, *, clock=None) -> None:
        self.cfg = cfg
        self.storage = storage
        self._disk_warnings = set()
        self.clock = clock if clock is not None else lambda: now_ms()
        self.forward_settings = qq_content.FORWARD_DEFAULTS | cfg.archive
        if self.storage is not None:
            self.storage.configure_routes(cfg)
        self.session: aiohttp.ClientSession | None = None
        self.media_session: aiohttp.ClientSession | None = None
        self.avatar_session: aiohttp.ClientSession | None = None
        self._fetch_ready = asyncio.Event()
        self._forward_ready = asyncio.Event()
        self._forward_sources = {}
        self.onebot: OneBot | None = None
        self.tg: Telegram | None = None
        self._outbox_ready = {group: asyncio.Event() for group, route in cfg.qq_routes.items()
                              if route.allows_qq_to_tg}
        self._ignored_qq_groups: set[int] = set()
        self.send_log: list[tuple[str, str]] = []   # 供测试断言 / dry-run 审计

    async def on_onebot_event(self, event: dict[str, Any]) -> bool:
        recall = event.get("post_type") == "notice" and event.get("notice_type") == "group_recall"
        if not recall and (event.get("post_type") != "message" or event.get("message_type") != "group"):
            return False
        group_id = qq_content.qq_id(event.get("group_id"))
        if group_id is None:
            return False
        route = self.cfg.qq_routes.get(group_id)
        if route is None:
            if group_id not in self._ignored_qq_groups:
                self._ignored_qq_groups.add(group_id)
                LOG.debug("忽略未启用归档路由的 QQ 群 %s", group_id)
            return False
        assert self.storage is not None
        if recall:
            message_id = qq_content.qq_id(event.get("message_id"))
            if message_id is not None:
                with self.storage.transaction():
                    queued = self.storage.relations.add_recall(event, route, message_id, self.clock(), self.cfg.dry_run)
                if queued:
                    self.wake_archive_workers(group_id)
            return False  # Notices are retained without changing the message-feed checkpoint.
        with self.storage.transaction():
            is_new = self.archive_qq_message(event, route, mirror=route.allows_qq_to_tg)
        if is_new:
            self.wake_archive_workers(group_id)
        return is_new  # A replay is not fresh evidence of a recovering feed.

    def archive_qq_message(self, event: dict[str, Any], route: Route, *, mirror: bool,
                           history: bool = False, simulation_only: bool = False) -> bool:
        """Write within the caller's archive transaction."""
        group_id = route.qq_group_id
        if event.get("group_id") != group_id:
            if qq_content.qq_id(event.get("group_id")) != group_id:
                return False
            event = event | {"group_id": group_id}
        qq_message_id = qq_content.qq_id(event.get("message_id"), allow_zero=True)
        if qq_message_id is None:
            return False
        sender_id = qq_content.qq_id(event.get("user_id")) or 0
        qq_time = event.get("time")
        source_at = qq_content.qq_time(qq_content.qq_id(qq_time, allow_zero=True))
        event = event | {"user_id": sender_id}
        event, originals, reply, forwards = qq_content.archive_event(event)
        out = render_onebot_message(event, self.cfg, archive=True, route=route)
        if out is None:
            return False
        assert self.storage is not None
        is_self = tg_egress.valid_int(event.get("self_id")) and sender_id == event["self_id"]
        if (self.cfg.split_tg_to_qq is True and is_self) or self.storage.reverse_mapped_qq(group_id, qq_message_id):
            return False
        row_id, is_new = self.storage.insert_message(
            group_id, qq_message_id, raw_json=event, body=out.text, sender_id=sender_id,
            sender_label=_qq_sender_label(event, sender_id),
            source_at=source_at,
            route_id=self.storage.route_ids[group_id], is_backfill=history,
        )
        if not is_new:
            return False
        relations = self.storage.relations
        relations.include_recall_for_message(group_id, qq_message_id, row_id)
        if reply is not None:
            if reply[0] == qq_message_id:
                reply = (None, reply[1], "self_reply")
            relations.add_reply(row_id, reply)
        send_after = None
        priority = int(history)
        simulation = {"simulation_only": True} if self.cfg.dry_run or simulation_only else {}
        expandable_forwards = [
            (ordinal, token) for ordinal, token in forwards
            if self.forward_settings["expand_forwards"] and token is not None
        ]
        # 仅对纯转发消息延迟锚点；若同条消息还带额外根正文/卡片，先发根文本锚以免丢正文
        defer_forward = (
            mirror and bool(expandable_forwards) and not originals
            and not out.text.replace("[合并转发]", "").strip()
        )
        defer_media = False
        if mirror and originals and not expandable_forwards:
            # 即便剥离全部 [图片] 占位仍超 caption 预算时直接发文本锚，避免长文空等媒体抓取
            message = self.storage.get_message(row_id)
            redact = originals[0].redact if originals else None
            heading = _archive_heading(
                message, route.show_sender,
                group_label=(event.get("group_name") or None),
                tz_name=self.cfg.display_timezone,
                hashtag_sender=self.cfg.hashtag_sender,
                hashtag_group=self.cfg.hashtag_group,
                id_prefix=self.cfg.id_prefix,
                redact=redact,
            )
            all_image_ordinals = {seg.ordinal for seg in originals if seg.kind == "image"}
            min_body = _clean_caption_body(event, all_image_ordinals, message["body"])
            if redact is not None:
                min_body = redact(min_body)
            caption_limit = min(TG_CAPTION_MAX, self.cfg.max_text)
            sep = 1 if min_body else 0
            body_budget = min(CAPTION_BODY_MAX, caption_limit - _utf16_len(heading) - sep)
            defer_media = (
                _utf16_len(min_body) <= body_budget
                and _utf16_len(heading) + sep + _utf16_len(min_body) <= caption_limit
            )
        if mirror and not defer_forward and not defer_media:
            message = self.storage.get_message(row_id)
            redact = originals[0].redact if originals else None
            send_after = self._enqueue_text_anchor(
                message, route, priority=priority, simulation=simulation,
                redact=redact, group_label=(event.get("group_name") or None),
                mark_projected=(redact is not None),
            )
        primary_forward_job = None
        first_expandable = expandable_forwards[0][0] if expandable_forwards else None
        for ordinal, token in forwards:
            is_primary = defer_forward and ordinal == first_expandable
            dep = primary_forward_job if (defer_forward and not is_primary and token is not None) else None
            job_id = relations.add_forward(
                row_id, ordinal, token, self.forward_settings["expand_forwards"], priority, simulation,
                defer_anchor=is_primary, depends_on=dep,
            )
            if is_primary:
                primary_forward_job = job_id
        for segment in originals:
            self._queue_qq_original(row_id, segment, send_after, priority, simulation, defer_anchor=defer_media)
        return True

    def _enqueue_text_anchor(self, message, route: Route, *, priority: int, simulation: dict[str, Any],
                             redact=None, group_label: str | None = None, mark_projected: bool = True) -> int:
        assert self.storage is not None
        if group_label is None:
            raw_event = json_object(message["raw_json"]) or {}
            group_label = raw_event.get("group_name") or None
        parts = _archive_parts(
            message, route.show_sender, self.cfg.max_text,
            group_label=group_label,
            tz_name=self.cfg.display_timezone,
            hashtag_sender=self.cfg.hashtag_sender,
            hashtag_group=self.cfg.hashtag_group,
            id_prefix=self.cfg.id_prefix,
            redact=redact,
        )
        projection = {"_text_projected": True} if mark_projected else {}
        parent = None
        for index, text in enumerate(parts):
            parent = self.storage.enqueue(
                "send_part" if index else "send_anchor",
                {"text": text, **projection, **simulation},
                priority=priority, message_id=message["id"], depends_on=parent,
            )
        assert parent is not None
        return parent

    def recover_orphaned_anchors(self) -> int:
        """启动补偿扫描：为路由允许回传、无确认锚点且无进行中/已死亡任务的实时消息补建文本锚（幂等）。"""
        store = self.storage
        if store is None or store.restore_held or not self._outbox_ready:
            return 0
        active_route_ids = [
            store.route_ids[group_id] for group_id in self._outbox_ready
            if group_id in store.route_ids
        ]
        if not active_route_ids:
            return 0
        recovered = 0
        woken: set[int] = set()
        simulation = {"simulation_only": True} if self.cfg.dry_run else {}
        with store.transaction():
            orphans = store.db.execute("""
                SELECT m.* FROM messages AS m
                WHERE m.is_backfill = 0
                  AND m.route_id IN (SELECT value FROM json_each(?))
                  AND EXISTS (
                      SELECT 1 FROM outbox AS o
                      WHERE o.message_id = m.id
                        AND o.kind IN ('fetch_qq_image', 'expand_qq_forward')
                        AND json_valid(o.payload_json)
                        AND json_type(o.payload_json, '$.defer_anchor') = 'true'
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM msg_map AS mm
                      WHERE mm.group_id = m.group_id AND mm.qq_message_id = m.qq_message_id
                        AND mm.relation = 'anchor'
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM outbox AS o
                      WHERE o.message_id = m.id AND o.kind = 'send_anchor'
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM outbox AS o
                      WHERE o.message_id = m.id
                        AND o.kind IN ('send_media', 'fetch_qq_image', 'expand_qq_forward')
                        AND o.state IN ('pending', 'inflight')
                  )
                ORDER BY m.id
            """, (json.dumps(active_route_ids),)).fetchall()
            for message in orphans:
                route = self.cfg.qq_routes.get(message["group_id"])
                if route is None or not route.allows_qq_to_tg:
                    continue
                redact = qq_content.saved_media_redactor(store.db, message["id"])
                self._enqueue_text_anchor(message, route, priority=0, simulation=simulation, redact=redact)
                recovered += 1
                woken.add(message["group_id"])
        for group_id in woken:
            self._outbox_ready[group_id].set()
        if recovered:
            LOG.warning("启动补偿扫描为 %s 条遗漏锚点的消息补建了文本 send_anchor", recovered)
        return recovered

    def _queue_qq_original(self, message_id, segment, parent, priority, simulation, *,
                           forward_id=None, node_id=None, defer_anchor: bool = False):
        store = self.storage
        media_id = store.attach_media(
            message_id, kind=segment.kind, ordinal=segment.ordinal if forward_id is None else None,
            original_name=segment.name, source_kind=segment.source_kind, declared_bytes=segment.declared_bytes,
            declared_mime=segment.declared_mime, name_checked=True,
        )
        payload = {"media_id": media_id, "send_after": parent, **simulation}
        if defer_anchor:
            payload["defer_anchor"] = True
        try:
            source = segment.source(self.cfg.media)
        except qq_media.MediaError as exc:
            source = {}
            payload["reason"] = exc.code
        if forward_id is None:
            payload.update(source)
        else:
            store.db.execute("INSERT INTO qq_forward_media VALUES (?, ?, ?)", (media_id, forward_id, node_id))
            payload["forward_id"] = forward_id
        job_id = store.enqueue(QQ_IMAGE_FETCH, payload, priority=priority, message_id=message_id)
        return job_id, source

    def wake_archive_workers(self, group_id: int) -> None:
        self._fetch_ready.set()
        self._forward_ready.set()
        if group_id in self._outbox_ready:
            self._outbox_ready[group_id].set()

    async def _recall_next(self) -> bool:
        if self.storage.restore_held:
            return False
        routes = {} if self.cfg.dry_run else self.cfg.qq_routes
        with self.storage.transaction():
            return self.storage.relations.check_recalls(routes, self.clock())

    async def _forward_next(self) -> bool:
        store = self.storage
        groups = tuple(self.cfg.qq_routes) if self.forward_settings["expand_forwards"] else ()
        jobs = store.claim(self.clock(), 1, kinds=(FORWARD_EXPAND,), group_ids=groups, after_id=store.held_outbox_end)
        if not jobs:
            return False
        job = jobs[0]
        task_id, owner = job["id"], job["owner"]
        forward = store.db.execute("SELECT * FROM qq_forwards WHERE job_id = ?", (task_id,)).fetchone()
        message = store.get_message(job["message_id"])
        saved_route = store.get_route(job["route_id"])
        payload = json_object(job["payload_json"])
        token = qq_content.forward_token(payload.get("id")) if payload is not None else None
        if (forward is None or forward["state"] != "pending" or message is None
                or forward["message_id"] != message["id"] or job["route_id"] != message["route_id"]
                or saved_route is None or message["group_id"] != saved_route["group_id"]
                or message["group_id"] not in groups or token is None):
            with store.transaction():
                if store.dead(task_id, "invalid_forward_job", owner=owner):
                    deferred_mark = {"defer_anchor": True} if (payload is not None and payload.get("defer_anchor") is True) else {}
                    store.set_outbox_payload(task_id, deferred_mark)
                    store.db.execute("""
                        UPDATE qq_forwards SET state = 'failed', reason = 'invalid_forward_job' WHERE job_id = ?
                    """, (task_id,))
                    if (payload is not None and payload.get("defer_anchor") is True
                            and message is not None and saved_route is not None
                            and saved_route["group_id"] in self._outbox_ready
                            and not store.db.execute(
                                "SELECT 1 FROM outbox WHERE message_id = ? AND kind = 'send_anchor' LIMIT 1",
                                (message["id"],),
                            ).fetchone()):
                        route = self.cfg.qq_routes.get(saved_route["group_id"])
                        if route is not None and route.allows_qq_to_tg:
                            sim = {"simulation_only": True} if payload.get("simulation_only") is True else {}
                            redact = qq_content.saved_media_redactor(store.db, message["id"])
                            self._enqueue_text_anchor(message, route, priority=int(message["is_backfill"]),
                                                      simulation=sim, redact=redact)
                            self._outbox_ready[saved_route["group_id"]].set()
            return True

        group = message["group_id"]
        attempt_limit = qq_content.MAX_FORWARD_ATTEMPTS
        attempts = min(job["attempts"], attempt_limit)
        if job["attempts"] <= attempt_limit:
            content = await qq_content.ForwardExpansion.fetch(self.onebot, group, token, self.forward_settings)
        else:
            content = qq_content.ForwardExpansion(reason="attempt_limit")

        if content.retry and attempts < attempt_limit:
            with store.transaction():
                if store.retry(task_id, content.retry, self.clock(), attempt_limit - 1, owner=owner):
                    self._set_forward_result(forward, "pending", content.retry, content, attempts)
            return True

        route = self.cfg.qq_routes[group]
        display = self._build_forward_display(content, route)
        priority = int(message["is_backfill"])
        history_allowed = not priority or (route.backfill and self.cfg.archive["allow_backfill"])
        will_mirror = bool(
            content.nodes and content.state in ("expanded", "partial")
            and history_allowed and route.allows_qq_to_tg
            and message["route_id"] == store.route_ids[group]
        )
        defer_anchor = payload.get("defer_anchor") is True
        has_media = any(node.originals for node in content.nodes)
        card_artifact = None
        if will_mirror and defer_anchor and has_media and store.root is not None:
            # 在 SQLite 事务外抓取头像并渲染 660px 卡片 PNG，任何异常直接回退为折叠块 HTML 文本
            try:
                card_nodes = display["card_nodes"]
                uins = [n.sender_id for n in card_nodes[:forward_card.MAX_NODES] if n.sender_id is not None]
                avatars = await forward_card.fetch_avatars(
                    self.avatar_session, uins, store.root / "cache" / "avatars",
                )
                spec = forward_card.CardSpec(
                    nodes=tuple(card_nodes),
                    total_count=len(card_nodes),
                    partial_note=display["card_partial_note"],
                )
                png_bytes = await asyncio.to_thread(forward_card.render_card_png, spec, avatars)
                card_artifact = await asyncio.to_thread(forward_card.save_card, store.root, png_bytes)
            except Exception as exc:  # noqa: BLE001
                LOG.warning("合并转发卡片渲染失败（%s），回退折叠块文本", type(exc).__name__)
                card_artifact = None

        with store.transaction():
            done = (store.ack(task_id, owner=owner) if content.nodes or content.reason is None
                    else store.dead(task_id, content.reason, owner=owner))
            if not done:
                return True
            store.set_outbox_payload(task_id, {"defer_anchor": True} if defer_anchor else {})
            self._set_forward_result(forward, content.state, content.reason, content, attempts)
            sources = self._store_forward_nodes(forward, content, message, payload,
                                                display=display, card_artifact=card_artifact)
        for job_id, source in sources.items():
            if len(self._forward_sources) < FORWARD_SOURCE_LIMIT:
                self._forward_sources[job_id] = source
        self.wake_archive_workers(group)
        return True

    def _build_forward_display(self, content: qq_content.ForwardExpansion, route: Route) -> dict[str, Any]:
        bodies: list[str] = []
        senders: list[str | None] = []
        sender_ids: list[int | None] = []
        depths: list[int] = []
        child_counts = [0] * len(content.nodes)
        for idx, node in enumerate(content.nodes):
            depth = 0 if node.parent is None else depths[node.parent] + 1
            depths.append(depth)
            if node.parent is not None:
                child_counts[node.parent] += 1
            rendered = render_onebot_message(node.event, self.cfg, archive=True, route=route, ignore_bot_uin=False)
            body = _truncate_node_text(rendered.text if rendered is not None else "")
            sender_label = _forward_sender_label(node.event)
            raw_uid = node.event.get("user_id")
            sender_id = raw_uid if tg_egress.valid_int(raw_uid) else None
            bodies.append(body)
            senders.append(sender_label)
            sender_ids.append(sender_id)

        card_nodes: list[forward_card.CardNode] = []
        for idx, (node, body, sender_label, sender_id, depth) in enumerate(
            zip(content.nodes, bodies, senders, sender_ids, depths)
        ):
            raw_msg = node.event.get("message")
            if isinstance(raw_msg, list):
                nested_refs = sum(1 for seg in raw_msg if isinstance(seg, dict) and seg.get("type") == "forward")
            else:
                nested_refs = body.count("[合并转发]")
            if nested_refs == 0:
                unexpanded_nested = 0
            elif child_counts[idx] == 0:
                unexpanded_nested = nested_refs
            elif node.reason is not None:
                unexpanded_nested = max(0, nested_refs - 1)
            else:
                unexpanded_nested = 0
            clean_body = body.replace("[合并转发]", "").strip()
            if not clean_body and unexpanded_nested == 0 and child_counts[idx] > 0:
                clean_body = (
                    f"（以下 {child_counts[idx]} 条记录，部分未展开）"
                    if node.reason is not None else f"（以下 {child_counts[idx]} 条记录）"
                )
            card_nodes.append(forward_card.CardNode(
                sender_label=sender_label if route.show_sender else None,
                sender_id=sender_id if route.show_sender else None,
                body=clean_body,
                depth=depth,
                unexpanded_nested=unexpanded_nested,
                has_media=bool(node.originals),
            ))

        total_originals = sum(len(node.originals) for node in content.nodes)
        partial_reason = content.reason or ("media_limit" if total_originals > qq_content.MAX_FORWARD_MEDIA else None)
        partial_notice = _forward_partial_notice(partial_reason, content) if partial_reason else ""
        card_partial_note = _forward_card_partial_note(partial_reason, content) if partial_reason else ""
        return {
            "bodies": bodies,
            "senders": senders,
            "sender_ids": sender_ids,
            "card_nodes": card_nodes,
            "partial_notice": partial_notice,
            "card_partial_note": card_partial_note,
        }

    def _set_forward_result(self, forward, state, reason, content, attempts):
        self.storage.db.execute("""
            UPDATE qq_forwards SET state = ?, reason = ?, attempts = ?,
                capability = CASE WHEN ? = 'unknown' THEN capability ELSE ? END,
                verified_by = ? WHERE id = ?
        """, (state, reason, attempts, content.capability, content.capability, content.verified_by, forward["id"]))

    def _store_forward_nodes(self, forward, content, message, payload, *, display=None, card_artifact=None):
        store = self.storage
        group, message_id = message["group_id"], message["id"]
        route = self.cfg.qq_routes[group]
        priority = int(message["is_backfill"])
        simulation = {"simulation_only": True} if payload.get("simulation_only") is True else {}
        if display is None:
            display = self._build_forward_display(content, route)
        bodies = display["bodies"]
        senders = display["senders"]
        sender_ids = display["sender_ids"]
        card_nodes = display["card_nodes"]
        partial_notice = display["partial_notice"]

        defer_anchor = payload.get("defer_anchor") is True
        history_allowed = not priority or (route.backfill and self.cfg.archive["allow_backfill"])
        will_mirror = bool(
            content.nodes and content.state in ("expanded", "partial")
            and history_allowed and route.allows_qq_to_tg
            and message["route_id"] == store.route_ids[group]
        )
        raw_event = json_object(message["raw_json"]) or {}
        group_label = raw_event.get("group_name") or None
        redact = qq_content.saved_media_redactor(store.db, message_id)

        existing_anchor = store.db.execute(
            "SELECT id, state FROM outbox WHERE message_id = ? AND kind = 'send_anchor' ORDER BY id DESC LIMIT 1",
            (message_id,),
        ).fetchone()

        parent = None
        if defer_anchor and existing_anchor is None:
            if will_mirror:
                fallback_html = _format_forward_html(
                    message, card_nodes,
                    show_sender=route.show_sender,
                    group_label=group_label,
                    tz_name=self.cfg.display_timezone,
                    id_prefix=self.cfg.id_prefix,
                    partial_note=partial_notice,
                    max_utf16=min(self.cfg.max_text, 4096),
                    is_caption=False,
                    redact=redact,
                )
                if card_artifact is not None:
                    caption_html = _format_forward_html(
                        message, card_nodes,
                        show_sender=route.show_sender,
                        group_label=group_label,
                        tz_name=self.cfg.display_timezone,
                        id_prefix=self.cfg.id_prefix,
                        partial_note=partial_notice,
                        max_utf16=min(TG_CAPTION_MAX, self.cfg.max_text),
                        is_caption=True,
                        redact=redact,
                    )
                    anchor_payload = {
                        "forward_card": {
                            "relative_path": card_artifact.relative_path,
                            "sha256": card_artifact.sha256,
                            "bytes": card_artifact.bytes,
                            "width": card_artifact.width,
                            "height": card_artifact.height,
                        },
                        "caption": caption_html,
                        "parse_mode": "HTML",
                        "fallback_text": fallback_html,
                        "fallback_parse_mode": "HTML",
                        "forward_id": forward["id"],
                        "_text_projected": True,
                        **simulation,
                    }
                else:
                    anchor_payload = {
                        "text": fallback_html,
                        "parse_mode": "HTML",
                        "forward_id": forward["id"],
                        "_text_projected": True,
                        **simulation,
                    }
                parent = store.enqueue("send_anchor", anchor_payload, priority=priority, message_id=message_id)
            elif route.allows_qq_to_tg and history_allowed:
                # 展开失败/不支持或目标已变更时回退为普通文本锚，绝不静默丢消息
                parent = self._enqueue_text_anchor(
                    message, route, priority=priority, simulation=simulation,
                    redact=redact, group_label=group_label,
                )
        elif will_mirror:
            existing = store.db.execute("""
                SELECT id, state FROM outbox WHERE message_id = ? AND route_id = ?
                AND kind IN ('send_anchor', 'send_part')
                AND CASE WHEN json_valid(payload_json) THEN
                    json_type(payload_json, '$.media_summary') IS NULL
                    AND json_type(payload_json, '$.forward_summary') IS NULL END
                ORDER BY id DESC LIMIT 1
            """, (message_id, message["route_id"])).fetchone()
            if existing is not None and existing["state"] != "dead":
                summary_html = _format_forward_html(
                    message, card_nodes,
                    show_sender=route.show_sender,
                    group_label=group_label,
                    tz_name=self.cfg.display_timezone,
                    id_prefix=self.cfg.id_prefix,
                    partial_note=partial_notice,
                    max_utf16=min(self.cfg.max_text, 4096),
                    is_caption=False,
                    redact=redact,
                )
                parent = store.enqueue(
                    "send_part",
                    {"text": summary_html, "parse_mode": "HTML", "forward_summary": True,
                     "forward_id": forward["id"], "_text_projected": True, **simulation},
                    priority=priority, message_id=message_id, depends_on=existing["id"],
                )

        summary = "\n".join(bodies)
        if summary:
            store.append_search_text(message_id, "合并转发 " + " ".join(summary.splitlines()))
        nodes, sources = [], {}
        budget = qq_content.MAX_FORWARD_MEDIA
        media_parent = parent if (will_mirror and parent is not None) else None
        for node, body, sender_label, sender_id in zip(content.nodes, bodies, senders, sender_ids):
            originals = node.originals[:budget]
            reason = node.reason or ("media_limit" if len(originals) < len(node.originals) else None)
            parent_node = nodes[node.parent] if node.parent is not None else None
            node_id = store.relations.add_forward_node(
                forward["id"], parent_node, body, _normalize(body), reason,
                sender_label=sender_label, sender_id=sender_id,
            )
            nodes.append(node_id)
            budget -= len(originals)
            for segment in originals:
                job_id, source = self._queue_qq_original(message_id, segment, media_parent, priority, simulation,
                                                         forward_id=forward["id"], node_id=node_id)
                if source:
                    sources[job_id] = source
        return sources

    async def _fetch_next(self) -> bool:
        storage = self.storage
        assert storage is not None
        root = storage.root
        assert root is not None
        jobs = storage.claim(now_ms(), 1, kinds=(QQ_IMAGE_FETCH,), group_ids=tuple(self.cfg.qq_routes),
                             after_id=storage.held_outbox_end)
        if not jobs:
            return False
        job = jobs[0]
        task_id, owner, message_id = job["id"], job["owner"], job["message_id"]
        payload = json_object(job["payload_json"])
        media_id = payload.get("media_id") if payload is not None else None
        media = storage.get_media(media_id, message_id) if tg_egress.valid_int(media_id) else None
        if media is None or media["state"] != "pending":
            with storage.transaction():
                if storage.dead(task_id, "invalid_outbox_payload", owner=owner):
                    deferred_mark = {"defer_anchor": True} if (payload is not None and payload.get("defer_anchor") is True) else {}
                    storage.set_outbox_payload(task_id, deferred_mark)
                    storage.add_image_status(message_id, "媒体原件未保存 invalid_outbox_payload")
                    if payload is not None:
                        self._schedule_media_mirrors(job, payload)
            self._forward_sources.pop(task_id, None)
            LOG.warning("QQ 媒体抓取任务 %s 失败（invalid_outbox_payload）", task_id)
            return True
        kind = media["kind"]
        update = storage.update_image if kind == "image" else storage.update_media
        label = "图片" if kind == "image" else (qq_media.checked_name(media) or kind)
        stage = payload.get("staged")
        try:
            recovering = stage is not None
            if stage is None:
                reason = payload.get("reason")
                if reason or not self.cfg.media["keep_originals"]:
                    raise qq_media.MediaError(reason or "capture_disabled")
                if kind not in qq_media.CAPTURE_KINDS:
                    raise qq_media.MediaError("unsupported_type")
                source_fields = payload
                if payload.get("forward_id") is not None:
                    source_fields = self._forward_sources.get(task_id)
                    if source_fields is None:
                        raise qq_media.MediaError("forward_source_unavailable")
                budget = min(qq_media.MAX_BYTES, int(self.cfg.storage["hard_limit_gb"] * 1024**3))
                if budget <= 0:
                    raise qq_media.MediaError("disk_limit")
                def register(staged):
                    meta = staged["metadata"]
                    if not storage.original_fits(meta["relative_path"], meta["bytes"], budget):
                        raise qq_media.MediaError("disk_limit")
                    staged_payload = {k: v for k, v in payload.items() if k not in ("locator", "file_id")}
                    storage.set_outbox_payload(task_id, {**staged_payload, "staged": staged})

                settings = self.cfg.media
                limit = settings["max_store_video_bytes" if kind == "video" else "max_store_bytes"]
                if not limit:
                    raise qq_media.MediaError("oversize")
                async with asyncio.timeout(settings["download_timeout_seconds"]):
                    if kind == "image":
                        url = qq_media.image_locator(source_fields.get("locator"))
                        stage = await qq_media.stage_image(self.media_session, url, root, limit, register)
                    else:
                        source = ("url", source_fields.get("locator"))
                        if "file_id" in source_fields:
                            if not settings["resolve_file_ids"]:
                                raise qq_media.MediaError("unsupported_source")
                            try:
                                source = await qq_media.resolve_file(self.onebot, source_fields["file_id"])
                            except (OneBotUnavailable, RuntimeError) as exc:
                                raise qq_media.MediaError("resolver_unavailable", retryable=True) from exc
                        if source[0] == "url":
                            source = ("url", qq_media.media_locator(source[1], qq_media.trusted_hosts(
                                settings["trusted_origins"])))
                        stage = await qq_media.stage_media(self.media_session, source, kind, root, limit, register,
                                                           export_root=settings["export_root"])
            metadata = await qq_media.publish_image(root, stage, recovered=recovering)
        except qq_media.MediaError as exc:
            error, retryable = exc.code, exc.retryable
        except (aiohttp.ClientError, TimeoutError):
            error, retryable = "source_transport_error", True
        except OSError as exc:
            error = "disk_limit" if exc.errno in (errno.ENOSPC, errno.EDQUOT) else "storage_error"
            retryable = error == "storage_error"
        except (KeyError, TypeError, ValueError, AttributeError):
            error, retryable = "invalid_outbox_payload", False
        else:
            with storage.transaction():
                if not storage.ack(task_id, owner=owner):
                    return True
                done_payload = {"media_id": media_id}
                if payload.get("defer_anchor") is True:
                    done_payload["defer_anchor"] = True
                storage.set_outbox_payload(task_id, done_payload)
                update(media_id, state="stored", **metadata)
                storage.add_image_status(message_id, f"{label}原件已保存")
                self._schedule_media_mirrors(job, payload)
            self._forward_sources.pop(task_id, None)
            return True

        with storage.transaction():
            if retryable and job["attempts"] <= self.cfg.outbox["max_retry"]:
                storage.retry(task_id, error, now_ms(), self.cfg.outbox["max_retry"], owner=owner)
            elif storage.dead(task_id, error, owner=owner):
                dead_payload = {"media_id": media_id}
                if payload.get("defer_anchor") is True:
                    dead_payload["defer_anchor"] = True
                storage.set_outbox_payload(task_id, dead_payload)
                state = "skipped_too_large" if error == "oversize" else "failed"
                update(media_id, state=state, reason=error)
                storage.add_image_status(message_id, f"{label}原件未保存 {error}")
                self._schedule_media_mirrors(job, payload)
        if not retryable or job["attempts"] > self.cfg.outbox["max_retry"]:
            self._forward_sources.pop(task_id, None)
        LOG.warning("QQ 媒体抓取任务 %s 失败（%s）", task_id, error)
        return True

    def _schedule_media_mirrors(self, job, payload):
        store = self.storage
        route = store.get_route(job["route_id"])
        defer_anchor = payload.get("defer_anchor") is True
        parent = payload.get("send_after")
        forward_id = payload.get("forward_id")
        message_id, priority = job["message_id"], job["priority"]
        if (route is None or route["group_id"] not in self._outbox_ready
                or (not defer_anchor and parent is None)
                or store.db.execute("""
                    SELECT 1 FROM outbox WHERE message_id = ? AND kind = ?
                    AND state IN ('pending', 'inflight')
                    AND CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.forward_id') END IS ?
                    LIMIT 1
                """, (message_id, QQ_IMAGE_FETCH, forward_id)).fetchone()):
            return
        simulation = {"simulation_only": True} if payload.get("simulation_only") is True else {}
        if forward_id is not None:
            current = self.cfg.qq_routes[route["group_id"]]
            if (job["route_id"] != store.route_ids[route["group_id"]]
                    or (priority and not (current.backfill and self.cfg.archive["allow_backfill"]))):
                return
            simulation["forward_id"] = forward_id
            defer_anchor = False
        if defer_anchor:
            existing = store.db.execute(
                "SELECT id FROM outbox WHERE message_id = ? AND kind = 'send_anchor' ORDER BY id DESC LIMIT 1",
                (message_id,),
            ).fetchone()
            if existing is not None:
                parent = existing["id"]
                defer_anchor = False

        redact = qq_content.saved_media_redactor(store.db, message_id)
        cap = tg_egress.album_cap(self.cfg, priority)
        methods = []
        notices = []
        mirrored_ordinals: set[int] = set()
        for media in store.media_for_mirror(message_id, forward_id=forward_id):
            if media["state"] != "stored":
                method = None
                if media["kind"] != "image" and media["reason"]:
                    if notice := _format_media_notice(media, redact=redact):
                        notices.append(notice)
            else:
                method = _media_method(media)
                if method is None:
                    store.note_media_mirror(media, "tg_payload_limit")
                    if notice := _format_media_notice(media, reason="tg_payload_limit", redact=redact):
                        notices.append(notice)
            family = "visual" if method in ("photo", "video") else method
            if family is not None:
                mirrored_ordinals.add(media["ordinal"])
            methods.append((family, media["id"]))

        batches: list[list[int]] = []
        for method, run in groupby(methods, key=lambda item: item[0]):
            if method is None:
                continue
            ids = [media_id for _, media_id in run]
            for offset in range(0, len(ids), cap):
                batches.append(ids[offset:offset + cap])

        if defer_anchor:
            message = store.get_message(message_id)
            if message is None:
                return
            current = self.cfg.qq_routes[route["group_id"]]
            raw_event = json_object(message["raw_json"]) or {}
            group_label = raw_event.get("group_name") or None
            heading = _archive_heading(
                message, current.show_sender,
                group_label=group_label,
                tz_name=self.cfg.display_timezone,
                hashtag_sender=self.cfg.hashtag_sender,
                hashtag_group=self.cfg.hashtag_group,
                id_prefix=self.cfg.id_prefix,
                redact=redact,
            )
            fallback_parts = _archive_parts(
                message, current.show_sender, self.cfg.max_text,
                group_label=group_label,
                tz_name=self.cfg.display_timezone,
                hashtag_sender=self.cfg.hashtag_sender,
                hashtag_group=self.cfg.hashtag_group,
                id_prefix=self.cfg.id_prefix,
                redact=redact,
            )
            single_fallback_parts = _archive_parts(
                message, current.show_sender, 4096,
                group_label=group_label,
                tz_name=self.cfg.display_timezone,
                hashtag_sender=self.cfg.hashtag_sender,
                hashtag_group=self.cfg.hashtag_group,
                id_prefix=self.cfg.id_prefix,
                redact=redact,
            )
            merged = False
            if batches and len(single_fallback_parts) == 1:
                cleaned_body = _clean_caption_body(raw_event, mirrored_ordinals, message["body"])
                if redact is not None:
                    cleaned_body = redact(cleaned_body)
                notice_text = "\n".join(notices)
                caption_limit = min(TG_CAPTION_MAX, self.cfg.max_text)
                sep_newlines = int(bool(cleaned_body)) + int(bool(notice_text))
                body_budget = min(CAPTION_BODY_MAX, caption_limit - _utf16_len(heading) - _utf16_len(notice_text) - sep_newlines)
                caption_parts = [heading]
                if cleaned_body:
                    caption_parts.append(cleaned_body)
                if notice_text:
                    caption_parts.append(notice_text)
                caption = "\n".join(caption_parts)
                if _utf16_len(cleaned_body) <= body_budget and _utf16_len(caption) <= caption_limit:
                    first_batch = batches.pop(0)
                    anchor_payload = (
                        tg_egress.media_selection(first_batch)
                        | {"caption": caption, "fallback_text": single_fallback_parts[0], "_text_projected": True}
                        | simulation
                    )
                    parent = store.enqueue("send_anchor", anchor_payload, priority=priority, message_id=message_id)
                    notices = []
                    merged = True
            if not merged:
                parent = None
                for index, text in enumerate(fallback_parts):
                    parent = store.enqueue(
                        "send_part" if index else "send_anchor",
                        {"text": text, "_text_projected": True, **simulation},
                        priority=priority, message_id=message_id, depends_on=parent,
                    )

        for batch in batches:
            selection = tg_egress.media_selection(batch)
            store.enqueue("send_media", selection | simulation, priority=priority, message_id=message_id,
                          depends_on=parent)
        if notices:
            summary, used = [], 0
            limit = min(1750, self.cfg.max_text // 2) - 32
            for line in notices:
                if used + len(line) + 1 > limit:
                    if not summary:
                        summary.append(line[:limit])
                        if len(notices) == 1:
                            break
                    summary.append(f"另有 {len(notices) - len(summary)} 项，详见归档")
                    break
                summary.append(line)
                used += len(line) + 1
            store.enqueue("send_part", {"text": "\n".join(summary), "media_summary": True, "_text_projected": True, **simulation},
                          priority=priority, message_id=message_id, depends_on=parent)
        self._outbox_ready[route["group_id"]].set()

    def _claim_tg_job(self, groups, bot_id, *, peers=(), lease_ms=TG_CLAIM_TIMEOUT * 1000):
        assert self.storage is not None
        job = self.storage.egress.claim(groups, peers, bot_id, self.cfg, self.clock(), lease_ms)
        if job is None:
            return None
        try:
            return job, self._prepare_tg_job(job)
        except qq_media.MediaError as exc:
            self._fail_tg_job(job, exc.code, preparing=True)
            return job, None

    def _start_tg_job(self, job):
        if job["kind"] == "send_recall":
            recall = self._recall_job(job)
            if recall is None or self.clock() >= recall["deadline"]:
                self._fail_tg_job(job, "recall_deadline", preparing=True)
                return False
        return self.storage.egress.start(job, self.clock())

    def _recall_job(self, job):
        return self.storage.db.execute("""
            SELECT r.deadline FROM qq_recalls AS r JOIN messages AS m
                ON m.group_id = r.group_id AND m.qq_message_id = r.qq_message_id
            WHERE r.annotation_job = ? AND r.route_id = ? AND m.id = ?
        """, (job["id"], job["route_id"], job["message_id"])).fetchone()

    async def _send_next(self, group_id: int | None = None, *, peers=()) -> bool:
        assert self.storage is not None
        if self.storage.restore_held:
            return False
        if group_id is not None and group_id not in self._outbox_ready:
            return False
        groups = (group_id,) if group_id is not None else tuple(self._outbox_ready)
        bot_id = None
        if not self.cfg.dry_run:
            candidate = tg_egress.token_bot_id(self.cfg.tg_token)
            if self.storage.egress.bind(candidate, self.cfg.tg_bot_id):
                bot_id = candidate
        claimed = self._claim_tg_job(groups, bot_id, peers=peers)
        if claimed is None:
            return False
        job, spec = claimed
        if spec is None:
            return True

        async def start():
            return self._start_tg_job(job)

        try:
            try:
                async with asyncio.timeout(TG_SEND_TIMEOUT):
                    result = await self._attempt_tg_job(spec, self.storage.root, start)
            except TimeoutError:
                result = {"error": "TimeoutError"}
            if result is not None and self._finish_tg_job(job, spec, result):
                text = "[媒体]" if spec["media"] else spec["params"]["text"].partition("\n")[2]
                self.send_log.append(("tg", text.replace("\n", " ")[:80]))
                LOG.info("已确认 TG 待发任务 %s（dry_run=%s）", job["id"], spec["simulated"])
        finally:
            self.storage.egress.abandon(job, self.clock())
        return True

    def _prepare_tg_job(self, job) -> dict:
        assert self.storage is not None
        payload = json_object(job["payload_json"])
        if payload is None or type(payload.get("simulation_only", False)) is not bool:
            raise qq_media.MediaError("invalid_outbox_payload")
        simulated = payload.get("simulation_only") is True
        if job["dependency_state"] == "dead":
            raise qq_media.MediaError("dependency_failed")
        route = self.storage.get_route(job["route_id"])
        message = self.storage.get_message(job["message_id"])
        if (route is None or type(route["tg_chat_id"]) is not int or not route["tg_chat_id"]
                or message is None or message["group_id"] != route["group_id"]
                or (message["route_id"] is not None and message["route_id"] != job["route_id"])):
            raise qq_media.MediaError("invalid_saved_route")
        if job["depends_on"] is not None:
            parent = self.storage.db.execute("SELECT kind, message_id, route_id FROM outbox WHERE id = ?",
                                             (job["depends_on"],)).fetchone()
            if (parent is None or parent["message_id"] != job["message_id"] or parent["route_id"] != job["route_id"]
                    or parent["kind"] not in ("send_anchor", "send_part") or job["kind"] == "send_anchor"):
                raise qq_media.MediaError("invalid_saved_route")
        params = {"chat_id": route["tg_chat_id"]}
        topics = json_object(route["topic_map"])
        topic = topics.get("live", 0) if topics is not None else None
        if message["is_backfill"] and topics is not None:
            topic = topics.get("history", topic)
        if type(topic) is not int or not 0 <= topic < 2**63:
            raise qq_media.MediaError("invalid_saved_route")
        if topic:
            params["message_thread_id"] = topic
        forward_id = payload.get("forward_id")
        if forward_id is not None or payload.get("forward_summary") is True:
            current = self.cfg.qq_routes.get(message["group_id"])
            if (current is None or not tg_egress.valid_int(forward_id)
                    or job["route_id"] != self.storage.route_ids[message["group_id"]]
                    or (message["is_backfill"] and not (current.backfill and self.cfg.archive["allow_backfill"]))
                    or self.storage.db.execute("""
                        SELECT 1 FROM qq_forwards WHERE id = ? AND message_id = ? AND state IN ('expanded', 'partial')
                    """, (forward_id, message["id"])).fetchone() is None):
                raise qq_media.MediaError("invalid_saved_route")
        recall = job["kind"] == "send_recall"
        if recall:
            record = self._recall_job(job)
            current = self.cfg.qq_routes.get(message["group_id"])
            if (record is None or simulated or current is None or not current.allows_qq_to_tg
                    or job["route_id"] != self.storage.route_ids[message["group_id"]]):
                raise qq_media.MediaError("invalid_saved_route")
            if message["is_backfill"] and not (current.backfill and self.cfg.archive["allow_backfill"]):
                raise qq_media.MediaError("invalid_saved_route")
            if self.clock() >= record["deadline"]:
                raise qq_media.MediaError("recall_deadline")
        originals = []
        method = "sendMessage"
        album_caption = None
        album_parse_mode = None
        fallback_count = self.storage.egress.action_count(job["id"], "fallback")
        fallback_used = fallback_count > 0
        fallback_reason = self.storage.egress.last_action_reason(job["id"], "fallback") if fallback_used else None

        def _prepare_text_field(raw_text, parse_mode, *, limit_u16: int, is_summary: bool = False):
            if parse_mode not in (None, "HTML"):
                raise qq_media.MediaError("invalid_outbox_payload")
            text = raw_text
            if isinstance(text, str) and (redact := qq_content.saved_media_redactor(self.storage.db, message["id"])):
                projected = payload.get("_text_projected") is True
                exact_body = job["kind"] == "send_anchor" and text == message["body"]
                # Split text needs proof of projection while the alias was intact.
                if (redact.legacy_risk and job["kind"] in ("send_anchor", "send_part")
                        and (is_summary or not (projected or exact_body))):
                    text = "[媒体] 详情见归档"
                    parse_mode = None
                else:
                    text = _redact_html_text(text, redact) if parse_mode == "HTML" else redact(text)
            try:
                if not isinstance(text, str):
                    valid = False
                else:
                    text.encode("utf-16-le")
                    units = _html_plain_utf16_len(text) if parse_mode == "HTML" else _utf16_len(text)
                    valid = 0 < units <= limit_u16
            except UnicodeError:
                valid = False
            if not valid:
                raise qq_media.MediaError("invalid_outbox_payload")
            return text, parse_mode

        is_card_anchor = job["kind"] == "send_anchor" and "forward_card" in payload
        anchor_media_ids = tg_egress.media_ids(payload) if job["kind"] == "send_anchor" and not is_card_anchor else []

        if is_card_anchor:
            if fallback_used:
                # 卡片缺失/损坏或 sendPhoto 400/413 单次降级为折叠块 HTML 文本
                text, parse_mode = _prepare_text_field(
                    payload.get("fallback_text"), payload.get("fallback_parse_mode", "HTML"), limit_u16=4096,
                )
                params["text"] = text
                if parse_mode:
                    params["parse_mode"] = parse_mode
            else:
                card = payload.get("forward_card")
                digest = card.get("sha256") if isinstance(card, dict) else None
                size = card.get("bytes") if isinstance(card, dict) else None
                relative = card.get("relative_path") if isinstance(card, dict) else None
                if (not isinstance(digest, str) or not forward_card._DIGEST.fullmatch(digest)
                        or not tg_egress.valid_int(size) or size > TG_PHOTO_MAX
                        or relative != f"cards/{digest}.png"):
                    raise qq_media.MediaError("original_missing")
                originals.append({
                    "source": "card", "sha256": digest, "relative_path": relative, "bytes": size,
                    "field": "photo", "name": "chat_record.png", "mime": "image/png",
                })
                method = "sendPhoto"
                if payload.get("caption") is not None:
                    caption, parse_mode = _prepare_text_field(
                        payload.get("caption"), payload.get("parse_mode"), limit_u16=TG_CAPTION_MAX,
                    )
                    params["caption"] = caption
                    if parse_mode:
                        params["parse_mode"] = parse_mode
        elif job["kind"] == "send_media" or anchor_media_ids:
            degrade_to_text = False
            if job["kind"] == "send_anchor" and fallback_used:
                if (fallback_reason in tg_egress.LOCAL_ERRORS
                        or fallback_count >= 2
                        or len(anchor_media_ids) != 1):
                    degrade_to_text = True
                else:
                    single_media = self.storage.get_media(anchor_media_ids[0], job["message_id"])
                    if (single_media is None or single_media["state"] != "stored"
                            or not tg_egress.valid_int(single_media["bytes"], minimum=0)
                            or single_media["kind"] not in qq_media.CAPTURE_KINDS
                            or _media_method(single_media) != "photo"):
                        degrade_to_text = True
            if degrade_to_text:
                # 媒体锚遇原件缺失/损坏/超限或 TG 400/413（相册/非 photo/二次降级）时降级纯文本锚，绝不丢消息
                if fallback_reason in tg_egress.LOCAL_ERRORS:
                    notice = "附件过大，仅本地存档" if fallback_reason == "tg_payload_limit" else "附件未存档"
                elif fallback_reason == "telegram_http_413":
                    notice = "附件过大，仅本地存档"
                else:
                    notice = ""
                fallback_raw = payload.get("fallback_text")
                if not isinstance(fallback_raw, str) or not fallback_raw:
                    raw_event = json_object(message["raw_json"]) or {}
                    redact = qq_content.saved_media_redactor(self.storage.db, message["id"])
                    current = self.cfg.qq_routes.get(message["group_id"])
                    show_sender = current.show_sender if current is not None else self.cfg.show_sender
                    fallback_raw = _archive_parts(
                        message, show_sender, 4096,
                        group_label=(raw_event.get("group_name") or None),
                        tz_name=self.cfg.display_timezone,
                        hashtag_sender=self.cfg.hashtag_sender,
                        hashtag_group=self.cfg.hashtag_group,
                        id_prefix=self.cfg.id_prefix,
                        redact=redact,
                    )[0]
                if notice and notice not in fallback_raw and _utf16_len(f"{fallback_raw}\n{notice}") <= 4096:
                    fallback_raw = f"{fallback_raw}\n{notice}"
                text, parse_mode = _prepare_text_field(fallback_raw, None, limit_u16=4096)
                params["text"] = text
            else:
                ids = tg_egress.media_ids(payload)
                if not ids:
                    raise qq_media.MediaError("legacy_original_missing")
                fields = set()
                for media_id in ids:
                    media = self.storage.get_media(media_id, job["message_id"])
                    if media is None or media["state"] != "stored" or not tg_egress.valid_int(media["bytes"], minimum=0):
                        raise qq_media.MediaError("original_missing")
                    if forward_id is not None and self.storage.db.execute("""
                        SELECT 1 FROM qq_forward_media WHERE forward_id = ? AND media_id = ?
                    """, (forward_id, media_id)).fetchone() is None:
                        raise qq_media.MediaError("invalid_outbox_payload")
                    if media["kind"] not in qq_media.CAPTURE_KINDS:
                        raise qq_media.MediaError("mirror_unsupported")
                    field = _media_method(media)
                    if field is None:
                        raise qq_media.MediaError("tg_payload_limit")
                    if field == "photo" and len(ids) == 1 and fallback_used:
                        field = "document"
                    fields.add("visual" if field in ("photo", "video") else field)
                    mime = media["mime"]
                    extension = qq_media.IMAGE_EXTENSIONS.get(mime) if media["kind"] == "image" else None
                    name = qq_media.checked_name(media) or (
                        f"image.{extension}" if extension else "video.mp4" if field == "video" else "original.bin")
                    mime = mime if extension or field == "video" else "application/octet-stream"
                    originals.append({k: media[k] for k in ("sha256", "relative_path", "bytes")} |
                                     {"source": "media", "field": field, "name": name, "mime": mime})
                if len(fields) != 1:
                    raise qq_media.MediaError("invalid_outbox_payload")
                method = "sendMediaGroup" if len(ids) > 1 else "send" + field.title()
                if payload.get("caption") is not None:
                    caption, parse_mode = _prepare_text_field(
                        payload.get("caption"), payload.get("parse_mode"), limit_u16=TG_CAPTION_MAX,
                    )
                    if method == "sendMediaGroup":
                        album_caption = caption
                        album_parse_mode = parse_mode
                    else:
                        params["caption"] = caption
                        if parse_mode:
                            params["parse_mode"] = parse_mode
        else:
            is_summary = payload.get("media_summary") is True or payload.get("forward_summary") is True
            text, parse_mode = _prepare_text_field(
                payload.get("text"), payload.get("parse_mode"), limit_u16=4096, is_summary=is_summary,
            )
            params["text"] = text
            if parse_mode:
                params["parse_mode"] = parse_mode

        target = params["chat_id"], topic
        relations = self.storage.relations
        if not simulated and job["kind"] == "send_anchor":
            # send_anchor 无论是否携带媒体或卡片，只查 qq_replies 挂原生回复，绝不对自身查 confirmed_anchor
            reply = self.storage.db.execute("SELECT target_qq_id FROM qq_replies WHERE message_id = ?",
                                            (message["id"],)).fetchone()
            if (reply is not None and reply["target_qq_id"] is not None
                    and (anchor := relations.confirmed_anchor(message["group_id"], reply["target_qq_id"], target))):
                params["reply_parameters"] = {"message_id": anchor["tg_message_id"], "allow_sending_without_reply": True}
        elif not simulated and (recall or originals or payload.get("media_summary") is True
                                or payload.get("forward_summary") is True):
            anchor = relations.confirmed_anchor(message["group_id"], message["qq_message_id"], target)
            if anchor is None:
                raise qq_media.MediaError("anchor_missing")
            params["reply_parameters"] = {"message_id": anchor["tg_message_id"]}
        spec = {"id": job["id"], "lease": job["owner"], "simulated": simulated, "params": params,
                "media": originals, "method": method}
        if album_caption is not None:
            spec["album_caption"] = album_caption
            if album_parse_mode:
                spec["album_parse_mode"] = album_parse_mode
        if recall:
            spec["recall"] = True
        return spec

    async def _attempt_tg_job(self, spec: dict, root: Path | None, start) -> dict | None:
        if spec["simulated"]:
            return {}
        try:
            media = spec["media"]
            params = spec["params"]
            method = spec["method"]
            if media:
                assert root is not None
                album = len(media) > 1
                async with contextlib.AsyncExitStack() as stack:
                    uploads, items = [], []
                    for index, original in enumerate(media):
                        opener = forward_card.open_card if original.get("source") == "card" else qq_media.open_original
                        file = await stack.enter_async_context(opener(root, original))
                        field = original["field"]
                        key = f"item{index}" if album else field
                        uploads.append((key, file, original["name"], original["mime"]))
                        if album:
                            item = {"type": field, "media": f"attach://{key}"}
                            if index == 0 and spec.get("album_caption"):
                                item["caption"] = spec["album_caption"]
                                if spec.get("album_parse_mode"):
                                    item["parse_mode"] = spec["album_parse_mode"]
                            items.append(item)
                    if not await start():
                        return None
                    if album:
                        result = await self.tg.call(method, uploads=uploads, media=items,
                                                    result_limit=512 * 1024, **params)
                    else:
                        result = await self.tg.call(method, upload=uploads[0], **params)
            else:
                if not await start():
                    return None
                result = await self.tg.call(method, **params)
            expected_topic = params.get("message_thread_id")
            if method == "sendMediaGroup":
                if not isinstance(result, list) or len(result) != len(media):
                    return {"error": "invalid_tg_response"}
                ids = [_telegram_message_id(item, params, strict=True) for item in result]
                if None in ids or len(set(ids)) != len(ids):
                    return {"error": "invalid_tg_response"}
                return {"message_ids": ids, "topic": expected_topic}
            recall = spec.get("recall") is True
            msg_id = _telegram_message_id(result, params, strict=recall)
            if msg_id is None:
                return {"error": "invalid_tg_response"}
            if recall:
                reply = result.get("reply_to_message")
                scope = {"chat_id": params["chat_id"], "message_thread_id": expected_topic}
                parent_id = _telegram_message_id(reply, scope)
                if (parent_id != params["reply_parameters"]["message_id"]
                        or reply.get("message_thread_id", expected_topic) != expected_topic):
                    return {"error": "invalid_tg_response"}
                return {"message_id": msg_id, "topic": expected_topic, "reply_to_message_id": parent_id}
            return {"message_id": msg_id, "topic": expected_topic}
        except TelegramError as exc:
            result = {"error": exc.code}
            if exc.retry_after_ms is not None:
                result["retry_after_ms"] = exc.retry_after_ms
            return result
        except qq_media.MediaError as exc:
            return {"error": exc.code}
        except TimeoutError:
            return {"error": "TimeoutError"}
        except aiohttp.ClientConnectorError:
            return {"error": "tg_connect_error"}
        except (aiohttp.ClientError, OSError, ValueError):
            return {"error": "tg_transport_error"}

    def _finish_tg_job(self, job, spec: dict, result: dict) -> bool:
        assert self.storage is not None
        simulated = spec["simulated"]
        if simulated:
            if result != {}:
                raise ValueError("invalid simulation result")
        elif result.keys() in ({"error"}, {"error", "retry_after_ms"}):
            error, delay = result["error"], result.get("retry_after_ms")
            if (not isinstance(error, str)
                    or (tg_egress.status_code(error) is None and error not in tg_egress.SENDER_ERRORS)
                    or ("retry_after_ms" in result
                        and (error != "telegram_http_429" or not tg_egress.valid_int(delay)))):
                raise ValueError("invalid delivery error")
            self._fail_tg_job(job, error, method=spec["method"], delay=delay)
            return False
        else:
            album = spec["method"] == "sendMediaGroup"
            id_key = "message_ids" if album else "message_id"
            ids = result.get(id_key) if album else [result.get(id_key)]
            topic = result.get("topic")
            fields = {id_key, "topic"}
            parent = spec["params"].get("reply_parameters", {}).get("message_id")
            if job["kind"] == "send_recall":
                fields.add("reply_to_message_id")
                if not _valid_tg_id(result.get("reply_to_message_id")) or result["reply_to_message_id"] != parent:
                    raise ValueError("invalid recall receipt")
            if (result.keys() != fields or not isinstance(ids, list)
                    or len(ids) != (len(spec["media"]) if album else 1)
                    or not all(_valid_tg_id(value) for value in ids) or len(set(ids)) != len(ids)
                    or parent in ids
                    or (topic is not None and not _valid_tg_id(topic))
                    or topic != spec["params"].get("message_thread_id")):
                raise ValueError("invalid delivery result")

        def record_mapping():
            message = self.storage.get_message(job["message_id"])
            for index, message_id in enumerate(ids):
                relation = (
                    ("anchor" if index == 0 else "media")
                    if job["kind"] == "send_anchor"
                    else tg_egress.RELATIONS[job["kind"]]
                )
                self.storage.set_msg_map(message["group_id"], message["qq_message_id"], spec["params"]["chat_id"],
                                         message_id, result["topic"],
                                         relation=relation, outbox_id=job["id"])
            if job["kind"] == "send_anchor":
                relations = self.storage.relations
                group = message["group_id"]
                recall = relations.recall_by_qq(group, message["qq_message_id"])
                relations.reconcile_recall(recall, self.cfg.qq_routes.get(group), message, self.clock())

        try:
            return self.storage.egress.confirm(job, self.clock(), simulated=simulated, record_mapping=record_mapping)
        except sqlite3.IntegrityError:
            self._fail_tg_job(job, "tg_mapping_conflict")
            return False

    def _fail_tg_job(self, job, error, *, method=None, delay=None, preparing=False):
        if self.storage.egress.fail(job, self.clock(), error, method=method, delay=delay, preparing=preparing):
            LOG.warning("TG 待发任务 %s 失败（%s）", job["id"], error)

    def _check_egress_warnings(self):
        self.storage.egress.check_warnings(self.clock(), self.cfg.outbox["max_backlog"],
                                           self.cfg.outbox["late_after_seconds"] * 1000)

    def _check_disk_warnings(self):
        store = self.storage
        active = set()
        try:
            if shutil.disk_usage(store.root / "state").free <= qq_media.DISK_RESERVE:
                active.add("wal_space_low")
        except OSError:
            active.add("disk_probe_failed")
            active.update(self._disk_warnings & {"wal_space_low"})
        soft = self.cfg.storage["soft_limit_gb"] * 1024**3
        if soft and store.original_bytes() >= soft:
            active.add("media_soft_limit")
        for code in sorted(active - self._disk_warnings):
            LOG.warning("archive_disk_warning %s", code)
        for code in sorted(self._disk_warnings - active):
            LOG.info("archive_disk_recovered %s", code)
        self._disk_warnings = active

    async def watch_egress(self):
        while True:
            self._check_egress_warnings()
            self._check_disk_warnings()
            self.storage.egress.prune(self.clock())
            while await self._recall_next():
                await asyncio.sleep(0)
            await asyncio.sleep(5)

    async def _send_outbox(self, group_id: int) -> None:
        await self._work_outbox(self._outbox_ready[group_id],
                                partial(self._send_next, group_id, peers=tuple(self._outbox_ready)),
                                kinds=tuple(tg_egress.RELATIONS), group_id=group_id)

    async def _work_outbox(self, ready, step, *, kinds, group_id=None) -> None:
        store = self.storage
        assert store is not None
        needs_requeue = False
        try:
            while True:
                try:
                    if needs_requeue:
                        store.requeue_inflight(group_id=group_id, kinds=kinds)
                        needs_requeue = False
                    ready.clear()
                    if await step():
                        await asyncio.sleep(0)
                        continue
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(ready.wait(), timeout=1)
                except Exception as exc:
                    LOG.error("待发任务处理失败（%s），稍后恢复", type(exc).__name__)
                    needs_requeue = True
                    await asyncio.sleep(1)
        finally:
            with contextlib.suppress(sqlite3.Error):
                store.requeue_inflight(group_id=group_id, kinds=kinds)

    async def run(self) -> None:
        if self.cfg.tg_routes:
            raise ValueError(LEGACY_REVERSE_ERROR)
        own_storage = bool(self.cfg.qq_routes) and self.storage is None
        if own_storage:
            self.storage = Storage.open(self.cfg.storage["root"], self.cfg)
        tasks = []
        try:
            async with contextlib.AsyncExitStack() as stack:
                session = await stack.enter_async_context(aiohttp.ClientSession())
                self.session = session
                self.onebot = OneBot(self.cfg, session)
                self.tg = Telegram(self.cfg, session)
                if self.cfg.qq_routes:
                    self.recover_orphaned_anchors()
                    self.media_session = await stack.enter_async_context(qq_media.image_session(
                        self.cfg.media["trusted_origins"], timeout_seconds=self.cfg.media["download_timeout_seconds"]))
                    self.avatar_session = await stack.enter_async_context(forward_card.avatar_session())
                    tasks.append(asyncio.create_task(self.onebot.run(self.on_onebot_event)))
                    tasks.append(asyncio.create_task(self._work_outbox(
                        self._fetch_ready, self._fetch_next, kinds=(QQ_IMAGE_FETCH,),
                    )))
                    if self.forward_settings["expand_forwards"]:
                        tasks.append(asyncio.create_task(self._work_outbox(
                            self._forward_ready, self._forward_next, kinds=(FORWARD_EXPAND,),
                        )))
                for group_id in self._outbox_ready:
                    tasks.append(asyncio.create_task(self._send_outbox(group_id)))
                if self._outbox_ready:
                    tasks.append(asyncio.create_task(self.watch_egress()))
                if self.cfg.dry_run:
                    LOG.warning("dry_run 已开启：本地归档，模拟发送")
                try:
                    await asyncio.gather(*tasks)
                finally:
                    for task in tasks:
                        task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            if own_storage:
                self.storage.close()
                self.storage = None


def _valid_tg_id(value: Any) -> bool:
    return type(value) is int and 0 < value < 2**63


def setup_logging(level: int = logging.INFO) -> None:
    logging.basicConfig(
        level=level,
        format="%(asctime)s %(levelname)-5s %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stdout,
    )


async def main(config_path: Path) -> int:
    setup_logging()
    try:
        cfg = Config.load(config_path)
        problems = cfg.validate()
        if cfg.tg_routes:
            problems.append(LEGACY_REVERSE_ERROR)
    except ValueError as exc:
        problems = [str(exc)]
    if problems:
        for p in problems:
            LOG.error("配置错误：%s", p)
        LOG.error("参考 config.example.toml，配置写成 %s（chmod 600）", config_path)
        return 2
    LOG.info("已启用 %s 条群路由（dry_run=%s）", len(cfg.qq_routes), cfg.dry_run)
    bridge = Bridge(cfg)
    stop = asyncio.Event()

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)

    runner = asyncio.create_task(bridge.run())
    await asyncio.wait({runner, asyncio.create_task(stop.wait())}, return_when=asyncio.FIRST_COMPLETED)
    runner.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await runner
    LOG.info("已退出")
    return 0


if __name__ == "__main__":
    path = Path(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_CONFIG
    raise SystemExit(asyncio.run(main(path)))
