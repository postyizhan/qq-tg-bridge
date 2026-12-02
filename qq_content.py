"""Safe projections of QQ replies and rich content, plus bounded forward retrieval."""
from __future__ import annotations

import asyncio
import json
import re
import unicodedata
from collections.abc import Callable
from dataclasses import dataclass, field
from html import unescape
from urllib.parse import unquote

import aiohttp

import qq_media

MAX_FORWARDS = 4
MAX_FORWARD_MEDIA = 32
MAX_FORWARD_ATTEMPTS = 3
MAX_NODE_TEXT = 400
ARCHIVE_PREVIEW_LIMIT = 280
MAX_CARD_BYTES = 16 * 1024
MAX_EXCERPT = 256
MAX_SAVED_EVENT_BYTES = 4 * 1024**2
MAX_SAVED_MEDIA_SOURCES = 256
MAX_SAVED_SOURCE_CHARS = 4096
MAX_SAVED_LOCATOR_CHARS = 256 * 1024
MAX_INT = 2**63 - 1
FORWARD_DEFAULTS = {
    "expand_forwards": False,
    "forward_max_depth": 3,
    "forward_max_nodes": 32,
    "forward_max_bytes": 64 * 1024,
    "forward_timeout_seconds": 5,
}

_STANDARD = {"text", "face", "at"} | qq_media.MEDIA_KINDS.keys()
_CARDS = {"json", "xml", "share", "card", "rich", "rich_card", "app", "miniapp", "contact", "music", "location"}
_LABELS = {"reply": "[引用]", "forward": "[合并转发]"}
_SPECIAL_CQ = re.compile(r"\[CQ:(reply|forward|json|xml|share|card|rich|rich_card|app|miniapp|contact|music|location)"
                         r"(?=[,\]]|$)", re.IGNORECASE)
_HUMAN_TEXT_CQ = re.compile(_SPECIAL_CQ.pattern + "|" + qq_media._CQ_MEDIA.pattern, re.IGNORECASE)
_CQ_REFERENCE = re.compile(r"\[CQ:(?:reply,id=-?[0-9]{1,19}|forward,id=([A-Za-z0-9_+/=-]{1,160}))\]", re.IGNORECASE)
_KIND = re.compile(r"[a-z][a-z0-9_-]{0,31}")
_TOKEN = re.compile(r"[A-Za-z0-9_+/-]{1,160}={0,2}")
_ID = re.compile(r"-?(?:0|[1-9][0-9]{0,18})")
# Bound each probe even when a dot or hyphen can start another candidate.
_HOST_LABELS = r"(?:[a-z0-9-]{1,63}+\.){1,126}"
# A colon has at most 32 preceding scheme starts. Each whitespace probe is possessive.
_LOCATOR = re.compile(
    r"(?:[a-z][a-z0-9+.-]{0,31}:\s*+//|(?<![\w/])/|(?<!\w)[a-z]:[\\/]|"
    r"(?<!\w)(?:data|file|javascript|vbscript|mailto|tel|sms|blob|magnet|tg|qq|base64|intent|urn|cid)\s*+:|"
    r"(?<!\w)" + _HOST_LABELS + r"(?:[a-z]{2,63}+|\d{1,63}+)(?!\w))"
    r"[^\s<>\"'。，、；！？（）\[\]{}]*", re.IGNORECASE | re.ASCII,
)
_LITERAL_LINK = re.compile(
    r"(?:[a-z][a-z0-9+.-]{0,31}://|(?<![A-Za-z0-9_.])" + _HOST_LABELS + r"[a-z]{2,63}+(?=[/:?#]))"
    r"(?:[^\s<>\"。，、；！？（）\[\]{}]|\[(?!CQ:)[^\s<>\"\[\]{}]*\])*", re.IGNORECASE,
)
_MEDIA_NAME = r"\[(?:" + "|".join(qq_media.MEDIA_KINDS) + r") "
_MEDIA_DISPLAY_NAME = re.compile(_MEDIA_NAME + rf"([^\[\]\n]{{1,{qq_media.NAME_LIMIT}}})\]")
_MEDIA_NAME_TAIL = re.compile(_MEDIA_NAME + r"([^\[\]\n]+)\Z")
_OPAQUE_NAME_TAIL = re.compile(r"(?<![\w.:%-])([\w.:%-]{8,})\Z")
_CARD_FIELDS = ("title", "desc", "description", "summary")
_EMBEDDED = re.compile(r"[{}\[\]<>\\=]|%[0-9a-f]{2}|[A-Za-z0-9_-]{64}", re.IGNORECASE)
_REFERENCE_FIELDS = {"id", "group_id", "message_type"}
_REPLY_FIELDS = _REFERENCE_FIELDS | {"text", "qq", "time", "seq", "user_id"}
_OTHER_SCOPES = {"chat_id", "peer_id", "target_id", "group", "qq_group_id", "group_code", "guild_id", "channel_id"}


def settings_problem(settings):
    settings = FORWARD_DEFAULTS | settings
    if type(settings["expand_forwards"]) is not bool:
        return "archive.expand_forwards 必须是布尔值"
    for key, low, high in (("forward_max_depth", 1, 5), ("forward_max_nodes", 1, 64),
                           ("forward_max_bytes", 1024, 256 * 1024), ("forward_timeout_seconds", 1, 30)):
        if type(settings[key]) is not int or not low <= settings[key] <= high:
            return f"archive.{key} 必须是 {low} 到 {high} 的整数"
    return None


def qq_id(value, *, allow_zero=False):
    if isinstance(value, str) and _ID.fullmatch(value):
        value = int(value)
    return value if type(value) is int and -2**63 <= value <= MAX_INT and (allow_zero or value != 0) else None


def qq_time(value):
    return value * 1000 if type(value) is int and 0 <= value <= 253402214399 else None


def forward_token(value):
    if not isinstance(value, str) or len(value) > 160 or not _TOKEN.fullmatch(value):
        return None
    # 绝对路径形状（双斜杠开头，或以 `/` 开头且不含大写、`+`、`=`）不是转发标识
    if value.startswith("//") or (value.startswith("/") and not any(ch.isupper() or ch in "+=" for ch in value)):
        return None
    return value


def _plain_pass(value):
    return unicodedata.normalize("NFKC", unescape(unquote(value)))


def _plain(value, redact=None):
    for _ in range(2):
        value = _plain_pass(redact(value) if redact is not None else value)
    if redact is not None:
        value = redact(value)
    return _without_controls(value)


def _without_controls(value):
    return "".join(ch for ch in value if ch in "\n\t\u200c\u200d"
                   or unicodedata.category(ch) not in ("Cc", "Cf", "Cs"))


def _locator_forms(value):
    first = _plain_pass(value)
    second = _plain_pass(first)
    forms = value, first, second, _without_controls(second)
    return forms + tuple(map(_search_spelling, forms))


def _saved_locator_forms(value):
    for form in dict.fromkeys(_locator_forms(value)):
        yield form
        masked = _LOCATOR.sub("[链接]", _without_cq(form))
        if masked != form and masked != "[链接]":
            # Old rich-text rendering could turn a query escape into a delimiter.
            yield masked
            yield masked.casefold()


def _legacy_forward_clips(db, message_id, aliases):
    if db.execute("SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'qq_forward_nodes'").fetchone() is None:
        return {}
    copies = {}
    rows = db.execute("""
        SELECT substr(n.body, 1, ?), substr(n.search_text, 1, ?)
        FROM qq_forwards AS f JOIN qq_forward_nodes AS n ON n.forward_id = f.id
        WHERE f.message_id = ? LIMIT ?
    """, (MAX_NODE_TEXT + 1, MAX_NODE_TEXT + 1, message_id, MAX_FORWARDS * 64))
    for row in rows:
        for text in row:
            if not isinstance(text, str) or len(text) > MAX_NODE_TEXT:
                continue
            tail = _MEDIA_NAME_TAIL.search(text)
            if tail is None and len(text) in (ARCHIVE_PREVIEW_LIMIT, MAX_NODE_TEXT):
                tail = _OPAQUE_NAME_TAIL.search(text)
            if tail is None:
                continue
            fragment = tail[1]
            if any(len(name) > len(fragment) and name.startswith(fragment) for name in aliases):
                clean = text[:tail.start()] + "[媒体]"
                # Match the observed projection, including the parent's flattened
                # index copy. A partial alias alone is too weak for other text.
                copies[text] = clean
                copies[_search_spelling(text)] = _search_spelling(clean)
                flattened = _search_spelling(" ".join(text.splitlines()))
                copies[flattened] = _search_spelling(" ".join(clean.splitlines()))
    return copies


def _search_spelling(value):
    return unicodedata.normalize("NFKC", value).casefold()


def _bounded_copies(copies):
    alternatives = "|".join(map(re.escape, sorted(copies, key=len, reverse=True)))
    token = r"[A-Za-z0-9_.:%-]"
    return re.compile(r"(?<!" + token + r")(?:" + alternatives + r")(?!" + token + r")")


@dataclass(frozen=True)
class _SavedMediaRedactor:
    redact: Callable[[str], str]
    name_match: Callable[[str], bool] | None = None
    legacy_risk: bool = False

    def __call__(self, text):
        return self.redact(text)

    def hides_name(self, name):
        return self.name_match is not None and self.name_match(name)


def _legacy_name_redactor(db, message_id, event, complete, unchecked_names):
    # A mixed spelling already clipped in storage can also be recovered from
    # an intact name field that contains a known source alias.
    projections = complete.name_projections | set(qq_media.saved_name_projections(event, complete))
    keys = frozenset(map(qq_media.name_key, projections))
    copies = projections | keys

    def hides_name(name):
        return qq_media.name_key(name) in keys or complete.hides_name(name, name)

    if sum(map(len, copies)) > MAX_SAVED_LOCATOR_CHARS:
        return _SavedMediaRedactor(_hide_media_text, hides_name, True)
    legacy_risk = bool(complete.name_aliases)
    if legacy_risk:
        aliases = copies | complete.name_aliases
        for value in unchecked_names:
            aliases.update(_locator_forms(value))
        clips = _legacy_forward_clips(db, message_id, aliases)
    else:
        clips = {}
    clip_pattern = _bounded_copies(clips) if clips else None
    projection_pattern = _bounded_copies(copies) if copies else None
    pattern = None
    if projection_pattern is not None:
        pattern = re.compile("|".join((complete.pattern.pattern, _MEDIA_DISPLAY_NAME.pattern, projection_pattern.pattern)))

    def mask(match):
        name = match[1]
        if name is None:
            return complete.copies.get(match[0], "[媒体]")
        if hides_name(name):
            return "[媒体]"
        if qq_media.image_name(name) == name:
            return match[0]
        return complete(projection_pattern.sub("[媒体]", match[0]))

    def redact(text):
        if clip_pattern is not None:
            text = clip_pattern.sub(lambda match: clips[match[0]], text)
        return pattern.sub(mask, text) if pattern is not None else complete(text)

    return _SavedMediaRedactor(redact, hides_name, legacy_risk)


def saved_media_redactor(db, message_id):
    """Recover redaction evidence from supported saved events and private queued sources."""
    raw, masked, media_marker = db.execute("""
        SELECT substr(CAST(raw_json AS BLOB), 1, ?), instr(search_text, '[链接]'),
               instr(search_text, '[图片]') OR instr(search_text, '[媒体]') OR instr(search_text, '[合并转发]')
        FROM messages WHERE id = ?
    """, (MAX_SAVED_EVENT_BYTES + 1, message_id)).fetchone()
    try:
        event = json.loads(raw) if len(raw) <= MAX_SAVED_EVENT_BYTES else None
    except (ValueError, RecursionError):
        event = None
    event = event if isinstance(event, dict) else {}
    # Older rows could have persisted an adapter handle as a filename. Keep
    # the stored row intact and mask its copies when presenting or mirroring it.
    checked = qq_media.name_checked_field(db)
    sources = db.execute(f"""
        SELECT substr(original_name, 1, {MAX_SAVED_SOURCE_CHARS + 1}), 1 FROM media
        WHERE message_id = ? AND original_name IS NOT NULL AND NOT {checked}
        UNION ALL
        SELECT substr(coalesce(json_extract(payload, '$.locator'), json_extract(payload, '$.file_id')),
                      1, {MAX_SAVED_SOURCE_CHARS + 1}), 0
        FROM (
            SELECT CASE WHEN json_valid(payload_json) THEN payload_json END AS payload FROM outbox
            WHERE message_id = ? AND kind = 'fetch_qq_image' AND state IN ('pending', 'inflight')
        )
        WHERE json_type(payload, '$.locator') = 'text' OR json_type(payload, '$.file_id') = 'text'
        LIMIT ?
    """, (message_id, message_id, MAX_SAVED_MEDIA_SOURCES + 1)).fetchall()
    if len(sources) > MAX_SAVED_MEDIA_SOURCES or len(raw) > MAX_SAVED_EVENT_BYTES:
        return _SavedMediaRedactor(_hide_media_text, legacy_risk=True)
    sources = [(value, unchecked) for value, unchecked in sources if isinstance(value, str) and value]
    if any(len(value) > MAX_SAVED_SOURCE_CHARS for value, _ in sources):
        return _SavedMediaRedactor(_hide_media_text, legacy_risk=True)
    try:
        complete = qq_media.event_redactor(event, extra=(value for value, _ in sources),
                                          variants=_saved_locator_forms, max_chars=MAX_SAVED_LOCATOR_CHARS)
    except qq_media.MediaError:
        return _SavedMediaRedactor(_hide_media_text, legacy_risk=True)
    unchecked_names = [value for value, unchecked in sources if unchecked]
    redact = _legacy_name_redactor(db, message_id, event, complete, unchecked_names) if complete is not None else None

    if masked:
        checked_media = db.execute(f"SELECT min({checked}) FROM media WHERE message_id = ?", (message_id,)).fetchone()[0]
        if checked_media == 0 or (checked_media is None and media_marker):
            def redact_saved(text):
                cleaned = redact(text) if redact is not None else text
                # A prior projection may have erased the source and left no
                # reliable boundary between the locator suffix and the text.
                return cleaned.partition("[链接]")[0] + "[媒体]" if "[链接]" in cleaned else cleaned

            name_match = redact.name_match if redact is not None else None
            legacy_risk = checked_media == 0 or (redact is not None and redact.legacy_risk)
            return _SavedMediaRedactor(redact_saved, name_match, legacy_risk)
    return redact


def _hide_media_text(text):
    return "[媒体]" if text else text


def _without_cq(value):
    position, parts = 0, []
    while match := _SPECIAL_CQ.search(value, position):
        parts.extend((value[position:match.start()], _LABELS.get(match[1].lower(), "[富卡片]")))
        end = match.end()
        if value[end:end + 1] == "]":
            position = end + 1
        elif (reference := _CQ_REFERENCE.match(value, match.start())) and (
            reference[1] is None or forward_token(reference[1]) is not None
        ):
            position = reference.end()
        else:
            # An unknown CQ payload can contain literal closing brackets.
            return "".join(parts)
    parts.append(value[position:])
    return "".join(parts)


def redact_locators(value, redact=None):
    return _LOCATOR.sub("[链接]", _without_cq(_plain(value, redact)))


def _plain_with_links(value):
    parts, links = [], []
    position, size = 0, 0
    for link in _LITERAL_LINK.finditer(value):
        prefix = _plain(value[position:link.start()])
        decoded = _plain(link[0])
        literal = _without_controls(link[0])
        parts.extend((prefix, decoded))
        start = size + len(prefix)
        size = start + len(decoded)
        if literal != decoded:
            links.append((start, size, literal))
        position = link.end()
    parts.append(_plain(value[position:]))
    text = "".join(parts)
    if not links:
        return text
    # Test overlap on the decoded text. A CQ tag may have received its opening
    # or closing bracket from a percent escape inside an apparent link.
    tags = _HUMAN_TEXT_CQ.finditer(text)
    tag = next(tags, None)
    parts, position = [], 0
    for start, end, literal in links:
        while tag is not None and tag.end() <= start:
            tag = next(tags, None)
        if tag is None or end <= tag.start():
            parts.extend((text[position:start], literal))
            position = end
    parts.append(text[position:])
    return "".join(parts)


def _human_text(value, redact):
    if redact is not None:
        return redact_locators(value, redact)
    return _without_cq(_plain_with_links(value))


def _has_special_cq(value):
    if not isinstance(value, str):
        return False
    if "&" in value or "%" in value:
        for _ in range(2):
            value = unescape(unquote(value))
    return _SPECIAL_CQ.search(value) is not None


def safe_excerpt(value, limit=MAX_EXCERPT, *, redact=None):
    if not isinstance(value, str) or len(value) > MAX_CARD_BYTES:
        return ""
    value = _plain(value, redact)
    if _EMBEDDED.search(value) or _LOCATOR.search(value):
        return ""
    return " ".join(value.split())[:limit]


def _unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate card fields")
    return fields


def _no_constant(_value):
    raise ValueError("invalid JSON constant")


def _card_summary(kind, data, redact):
    if kind == "share":
        card = data
    elif kind == "json":
        card = data.get("data")
        try:
            if len(card) > MAX_CARD_BYTES:
                return ""
            if isinstance(card, str):
                if len(card.encode()) > MAX_CARD_BYTES:
                    return ""
                card = json.loads(card, object_pairs_hook=_unique_fields, parse_constant=_no_constant)
            elif len(json.dumps(card, allow_nan=False).encode()) > MAX_CARD_BYTES:
                return ""
        except (TypeError, ValueError, RecursionError):
            return ""
    else:
        return ""
    if not isinstance(card, dict):
        return ""
    meta = card.get("meta")
    sections = [card]
    if isinstance(meta, dict):
        sections.extend(meta.get(key) for key in ("detail_1", "news"))
    texts = dict.fromkeys(safe_excerpt(section.get(key), 160, redact=redact)
                          for section in sections if isinstance(section, dict) for key in _CARD_FIELDS)
    return " · ".join(filter(None, texts))[:320]


def _scope(data, group):
    return (_OTHER_SCOPES.isdisjoint(data) and data.get("message_type", "group") == "group"
            and ("group_id" not in data or qq_id(data["group_id"]) == group))


def _node_scope(row, group):
    """转发节点的作用域校验。

    节点可以来自群聊，也可以来自私聊——把一段私聊合并转发进群是常见用法，
    内容已经由转发者公开到本群，归档它不额外扩大可见范围。其余情形一律拒绝：
    显式指向别的群、出现其它会话作用域键、未知的 message_type。
    """
    if not _OTHER_SCOPES.isdisjoint(row):
        return False
    kind = row.get("message_type", "group")
    if kind == "group":
        return "group_id" not in row or qq_id(row["group_id"]) == group
    return kind == "private" and "group_id" not in row



def content_text(kind, data):
    if kind in _CARDS:
        label = "[富卡片]"
    elif kind in _LABELS:
        label = _LABELS[kind]
    else:
        return None
    summary = data.get("summary")
    return f"{label} {summary}\n" if summary else label


def _needs_projection(segment):
    if not isinstance(segment, dict) or not isinstance(kind := segment.get("type"), str) or kind not in _STANDARD:
        return True
    if kind != "text":
        return False
    data = segment.get("data")
    return (not isinstance(data, dict) or not isinstance(text := data.get("text"), str) or _has_special_cq(text))


def _forward_references(message, group):
    forwards = []
    for ordinal, segment in enumerate(message):
        if not isinstance(segment, dict) or segment.get("type") != "forward":
            continue
        data = segment.get("data")
        eligible = isinstance(data, dict) and data.keys() <= _REFERENCE_FIELDS and _scope(data, group)
        forwards.append((ordinal, forward_token(data.get("id")) if eligible else None))
        if len(forwards) == MAX_FORWARDS:
            break
    return tuple(forwards)


def archive_event(event, *, forwarded=False, redact=None):
    """Project rich events with the original locator evidence still available."""
    message = event.get("message")
    redact = redact or qq_media.event_redactor(event, variants=_locator_forms)
    if isinstance(message, str) and (_has_special_cq(message) or _has_special_cq(event.get("raw_message"))):
        archive = _envelope(event, redact)
        archive, _ = qq_media.archive_event(archive | {"message": message}, redact=redact)
        archive["message"] = _human_text(archive["message"], redact)
        reply = (None, "", "unsupported_reply") if _LABELS["reply"] in archive["message"] else None
        forwards = ((0, None),) if _LABELS["forward"] in archive["message"] else ()
        return archive, (), reply, forwards
    if not isinstance(message, (list, str)):
        archive = _envelope(event, redact)
        archive["message"] = [{"type": "unsupported", "data": {}}]
        return archive, (), None, ()
    if not (forwarded or _has_special_cq(event.get("raw_message"))
            or isinstance(message, list) and any(map(_needs_projection, message))):
        archive, originals = qq_media.archive_event(event, redact=redact)
        return archive, originals, None, ()
    clean, replies = [], []
    archive = _envelope(event, redact)
    text_runs = {run[0][0]: _human_text("".join(text for _, text in run), redact)
                 for run in qq_media._text_runs(message)}
    for ordinal, segment in enumerate(message):
        kind = segment.get("type") if isinstance(segment, dict) else None
        kind = kind if isinstance(kind, str) and _KIND.fullmatch(kind) else "unsupported"
        data = segment.get("data") if isinstance(segment, dict) else None
        data = data if isinstance(data, dict) else {}
        fields = {}
        if kind == "text":
            fields = {"text": text_runs.get(ordinal, "")}
        elif kind == "at":
            mention = data.get("qq")
            fields = {"qq": "all" if mention == "all" else str(qq_id(mention) or "")}
        elif kind in qq_media.MEDIA_KINDS:
            # The existing redactor consumes these sources, then drops the data fields.
            fields = {key: item for key, item in data.items() if key in {
                "url", "file", "file_id", "name", "file_name", "filename", "mime", "content_type", "file_size",
                "size", "path", "file_path", "download_url",
            } and type(item) in (str, int)}
        elif kind in _CARDS:
            if text := _card_summary(kind, data, redact):
                fields = {"summary": text}
        elif kind == "reply":
            text = safe_excerpt(data.get("text"), redact=redact)
            target = qq_id(data.get("id")) if data.keys() <= _REPLY_FIELDS else None
            reason = None if target is not None else "unsupported_reply"
            if not _scope(data, event["group_id"]):
                target, text, reason = None, "", "cross_group"
            replies.append((target, text, reason))
            if text:
                fields = {"summary": text}
        clean.append({"type": kind, "data": fields})
    archive["message"] = clean
    archive, originals = qq_media.archive_event(archive, redact=redact)
    reply = ((None, "", "multiple_replies") if len(replies) > 1 else
             replies[0] if replies else None)
    return archive, originals, reply, _forward_references(message, event["group_id"])


def _envelope(event, redact):
    keep = ("post_type", "message_type", "group_id", "user_id", "self_id", "message_id", "time", "message_seq")
    archive = {key: event[key] for key in keep if key in event and type(event[key]) in (int, str)}
    if isinstance(event.get("group_name"), str):
        archive["group_name"] = redact_locators(event["group_name"], redact)[:80]
    if isinstance(sender := event.get("sender"), dict):
        archive["sender"] = {key: redact_locators(sender[key], redact)[:120] for key in ("card", "nickname")
                             if isinstance(sender.get(key), str)}
    return archive


class ForwardError(ValueError):
    def __init__(self, code, *, retryable=False):
        super().__init__(code)
        self.code = code
        self.retryable = retryable


def _same_value(left, right):
    if type(left) is not type(right):
        return False
    if isinstance(left, list):
        return len(left) == len(right) and all(_same_value(a, b) for a, b in zip(left, right))
    if isinstance(left, dict):
        return left.keys() == right.keys() and all(_same_value(left[k], right[k]) for k in left)
    return left == right


def _forward_segments(row):
    if not isinstance(row, dict):
        raise ForwardError("unsupported_format")
    has_message, has_content = "message" in row, "content" in row
    if not has_message and not has_content:
        raise ForwardError("unsupported_format")
    if "message_format" in row and row["message_format"] != "array":
        raise ForwardError("unsupported_format")
    segments = row["message"] if has_message else row["content"]
    if not isinstance(segments, list) or len(segments) > 128:
        raise ForwardError("unsupported_format")
    if has_message and has_content and not _same_value(segments, row["content"]):
        raise ForwardError("unsupported_format")
    return segments


def _forward_event(row, segments, group):
    event = {
        "post_type": "message",
        "message_type": "group",
        "group_id": group,
        "message": segments,
        "raw_message": row.get("raw_message"),
    }
    sender = row.get("sender")
    if isinstance(sender, dict):
        event["sender"] = sender
    user_id = qq_id(row.get("user_id"))
    if user_id is None and isinstance(sender, dict):
        user_id = qq_id(sender.get("user_id"))
    if user_id is not None:
        event["user_id"] = user_id
    source_time = qq_id(row.get("time"), allow_zero=True)
    if source_time is not None:
        event["time"] = source_time
    return event


def _forward_page(reply, group, token, remaining):
    if not isinstance(reply, dict) or type(reply.get("retcode")) is not int:
        raise ForwardError("unsupported_format")
    data, status, code = reply.get("data"), reply.get("status"), reply["retcode"]
    if status == "failed" and code == 1404 and data is None:
        raise ForwardError("unsupported_action")
    if status == "failed" and code != 0:
        raise ForwardError("action_rejected", retryable=code == 429)
    if (status != "ok" or code != 0 or not isinstance(data, dict)
            or data.keys() - {"group_id", "messages", "id", "message_type", "message_format"}
            or ("message_format" in data and data["message_format"] != "array")):
        raise ForwardError("unsupported_format")
    has_group = "group_id" in data
    if (has_group and (type(data["group_id"]) is not int or data["group_id"] != group)) or not _scope(data, group):
        raise ForwardError("unverified_group")
    if data.get("id", token) != token:
        raise ForwardError("unverified_forward")
    try:
        size = len(json.dumps(data, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode())
    except (ValueError, TypeError, RecursionError) as exc:
        raise ForwardError("unsupported_format") from exc
    if size > remaining:
        raise ForwardError("byte_limit")
    rows = data.get("messages")
    if not isinstance(rows, list):
        raise ForwardError("unsupported_format")
    parsed = []
    for row in rows:
        segments = _forward_segments(row)
        if not _node_scope(row, group) or row.get("post_type", "message") != "message":
            raise ForwardError("unverified_group")
        parsed.append((row, segments))
    return parsed, size, ("response" if has_group else "request")


@dataclass
class ForwardNode:
    parent: int | None
    event: dict
    originals: list
    reason: str | None = None


@dataclass
class ForwardExpansion:
    nodes: list[ForwardNode] = field(default_factory=list)
    reason: str | None = None
    retry: str | None = None
    capability: str = "unknown"
    verified_by: str | None = None
    expected_nodes: int = 0

    @classmethod
    async def fetch(cls, onebot, group, token, settings):
        result = cls()
        seen = set()
        size_left = settings["forward_max_bytes"]
        limit = settings["forward_max_nodes"]
        loop = asyncio.get_running_loop()
        deadline = loop.time() + settings["forward_timeout_seconds"]

        async def page(value, parent, depth, ancestors):
            nonlocal size_left
            try:
                if value is None:
                    raise ForwardError("unsupported_reference")
                if value in ancestors:
                    raise ForwardError("cycle")
                if depth > settings["forward_max_depth"]:
                    raise ForwardError("depth_limit")
                if len(result.nodes) >= limit or len(seen) >= limit:
                    raise ForwardError("node_limit")
                if value in seen:
                    raise ForwardError("repeated_reference")
                seen.add(value)
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise TimeoutError()
                async with asyncio.timeout(remaining):
                    reply = await onebot.call("get_forward_msg", {"id": value, "group_id": group}, timeout=remaining)
                parsed, size, page_verified_by = _forward_page(reply, group, value, size_left)
                size_left -= size
                result.capability = "supported"
                if result.verified_by is None or page_verified_by == "request":
                    result.verified_by = page_verified_by
                result.expected_nodes += len(parsed)
            except TimeoutError:
                result._error("action_timeout", parent, retryable=True)
                return
            except (RuntimeError, OSError, aiohttp.ClientError):
                result._error("action_unavailable", parent, retryable=True)
                return
            except ForwardError as exc:
                result._error(exc.code, parent, retryable=exc.retryable)
                if parent is None and exc.code in ("unsupported_action", "unsupported_format"):
                    result.capability = "unsupported"
                return
            ancestors = ancestors | {value}
            events = [_forward_event(row, segments, group) for row, segments in parsed]
            for event in events:
                if len(result.nodes) >= limit:
                    result._error("node_limit", parent)
                    return
                index = len(result.nodes)
                result.nodes.append(ForwardNode(parent, event, []))
                for _, child in _forward_references(event["message"], group):
                    if result.retry:
                        result.nodes[index].reason = result.nodes[index].reason or result.retry
                        break
                    await page(child, index, depth + 1, ancestors)

        await page(token, None, 1, set())
        redact = qq_media.event_redactor(*(node.event for node in result.nodes), variants=_locator_forms)
        for node in result.nodes:
            node.event, node.originals, _, _ = archive_event(node.event, forwarded=True, redact=redact)
        return result

    def _error(self, code, parent, *, retryable=False):
        self.reason = self.reason or code
        if retryable:
            self.retry = code
        if parent is not None and self.nodes[parent].reason is None:
            self.nodes[parent].reason = code

    @property
    def state(self):
        if self.reason is None:
            return "expanded"
        if self.nodes:
            return "partial"
        return "unsupported" if self.capability == "unsupported" else "failed"
