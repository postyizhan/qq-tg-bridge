"""合并转发 660px 卡片渲染、头像缓存隔离与异常回退测试（全程离线）。"""
from __future__ import annotations

import asyncio
import hashlib
import io
import os
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import aiohttp
from PIL import Image

import bridge
import forward_card
import qq_media
from test_bridge import qq_event
from test_qq_media import LOCATOR, PNG, QQStub, Response


class AvatarResponse:
    def __init__(self, body: bytes = b"", *, status: int = 200, headers: dict[str, str] | None = None,
                 delay: float = 0.0):
        self.body = body
        self.status = status
        self.headers = headers or {}
        self.content_length = len(body) if status == 200 else None
        self.content = self
        self.delay = delay

    async def __aenter__(self):
        if self.delay:
            await asyncio.sleep(self.delay)
        return self

    async def __aexit__(self, *exc):
        pass

    async def iter_chunked(self, size: int):
        for start in range(0, len(self.body), size):
            yield self.body[start:start + size]


class AvatarSessionStub:
    def __init__(self, responses: dict[str, AvatarResponse] | None = None, default: AvatarResponse | None = None):
        self.responses = responses or {}
        self.default = default or AvatarResponse(PNG)
        self.calls: list[tuple[str, dict]] = []

    def get(self, url: str, **kwargs):
        self.calls.append((url, kwargs))
        for key, resp in self.responses.items():
            if key in url:
                return resp
        return self.default


class TestForwardCard(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()

    def _require_card_fonts(self) -> tuple[Path, Path]:
        fonts = forward_card.find_card_fonts()
        if fonts is None:
            checked = ", ".join(str(p) for p in forward_card.REGULAR_FONT_CANDIDATES)
            self.skipTest(f"宿主机缺少 CJK 候选字体，跳过卡片渲染测试（checked: {checked}）")
        return fonts

    def test_card_geometry_wrapping_omitted_and_forbidden_chars(self):
        reg_font, _ = self._require_card_fonts()
        nodes = [
            forward_card.CardNode(
                sender_label=f"用户{i}_" + ("超长昵称" * 8 if i == 0 else ""),
                sender_id=10000 + i if i % 2 == 0 else None,
                body=(
                    "↳ 第一行测试内容很长" * 20
                    if i == 0 else
                    "[合并转发]" if i == 1 else
                    f"第 {i} 条普通消息，含中文与 English 123"
                ),
                depth=min(i, 2) if i in (2, 3) else 0,
                unexpanded_nested=2 if i == 1 else 0,
                has_media=(i == 0),
            )
            for i in range(16)
        ]
        spec12 = forward_card.CardSpec(
            title="群聊的聊天记录",
            nodes=tuple(nodes[:12]),
            total_count=12,
            partial_note="仅部分展开：节点数达上限",
        )
        spec15 = forward_card.CardSpec(
            title="群聊的聊天记录",
            nodes=tuple(nodes[:15]),
            total_count=15,
            partial_note="仅部分展开：节点数达上限",
        )
        spec16 = forward_card.CardSpec(
            title="群聊的聊天记录",
            nodes=tuple(nodes[:16]),
            total_count=16,
            partial_note="仅部分展开：节点数达上限",
        )
        png12 = forward_card.render_card_png(spec12, {10000: PNG})
        png15 = forward_card.render_card_png(spec15, {10000: PNG})
        png16 = forward_card.render_card_png(spec16, {10000: PNG})
        self.assertTrue(png15.startswith(b"\x89PNG\r\n\x1a\n"))
        with Image.open(io.BytesIO(png12)) as img12, \
             Image.open(io.BytesIO(png15)) as img15, \
             Image.open(io.BytesIO(png16)) as img16:
            self.assertEqual(img15.format, "PNG")
            self.assertEqual(img15.width, 660)
            self.assertLessEqual(img15.height, 2400)
            self.assertGreater(img15.height, 200)
            # 15 条确实截成 12 条 + 精确 30px 省略提示行；16 条不再增高
            self.assertEqual(img15.height - img12.height, 30)
            self.assertEqual(img16.height, img15.height)
            # 验证省略提示行像素区域存在非白色文字像素（而非空白）
            omitted_y_end = img15.height - (1 + 12 + 20 + 16 + 2)
            omitted_band = img15.crop((forward_card.MARGIN_X, omitted_y_end - 30, 320, omitted_y_end))
            raw_rgb = omitted_band.tobytes()
            non_white = sum(1 for pos in range(0, len(raw_rgb), 3) if raw_rgb[pos:pos + 3] != b"\xff\xff\xff")
            self.assertGreater(non_white, 50)

        # 验证 3 行截断与禁符/内嵌文案
        from PIL import ImageFont
        font = forward_card._load_font(ImageFont, reg_font, 15)
        wrapped = forward_card._wrap_lines("这是一段非常长的测试正文" * 30, font, 564, 3)
        self.assertEqual(len(wrapped), 3)
        self.assertTrue(wrapped[-1].endswith("…"))
        self.assertTrue(all(font.getlength(line) <= 564.1 for line in wrapped))

        nested_text = forward_card._node_display_body(nodes[1], font)
        self.assertEqual(nested_text, "（内嵌 2 条未展开）")
        self.assertNotIn("合并转发", nested_text)
        self.assertNotIn("↳", forward_card._node_display_body(nodes[0], font))

    async def test_save_card_eviction_and_open_card_verification(self):
        self._require_card_fonts()
        spec = forward_card.CardSpec(
            nodes=(forward_card.CardNode(sender_label="甲", sender_id=None, body="正文"),),
            total_count=1,
        )
        png1 = forward_card.render_card_png(spec, {})
        spec2 = forward_card.CardSpec(
            nodes=(forward_card.CardNode(sender_label="乙", sender_id=None, body="另一条正文"),),
            total_count=1,
        )
        png2 = forward_card.render_card_png(spec2, {})
        spec3 = forward_card.CardSpec(
            nodes=(forward_card.CardNode(sender_label="丙", sender_id=None, body="第三条正文"),),
            total_count=1,
        )
        png3 = forward_card.render_card_png(spec3, {})

        a1 = forward_card.save_card(self.root, png1, max_files=2)
        os.utime(self.root / a1.relative_path, (time.time() - 30, time.time() - 30))
        a2 = forward_card.save_card(self.root, png2, max_files=2)
        os.utime(self.root / a2.relative_path, (time.time() - 10, time.time() - 10))
        a3 = forward_card.save_card(self.root, png3, max_files=2)

        self.assertEqual((self.root / "cards").stat().st_mode & 0o777, 0o700)
        self.assertEqual((self.root / a3.relative_path).stat().st_mode & 0o777, 0o600)
        self.assertFalse((self.root / a1.relative_path).exists())
        self.assertTrue((self.root / a2.relative_path).exists())
        self.assertTrue((self.root / a3.relative_path).exists())

        card_meta = {"relative_path": a3.relative_path, "sha256": a3.sha256, "bytes": a3.bytes}
        async with forward_card.open_card(self.root, card_meta) as fh:
            self.assertEqual(fh.read(), png3)

        # 路径越界拒绝
        with self.assertRaisesRegex(qq_media.MediaError, "original_missing"):
            async with forward_card.open_card(self.root, card_meta | {"relative_path": "../escape.png"}):
                pass
        # 字节篡改检测
        (self.root / a3.relative_path).write_bytes(b"X" * len(png3))
        with self.assertRaisesRegex(qq_media.MediaError, "original_corrupt"):
            async with forward_card.open_card(self.root, card_meta):
                pass
        # 文件缺失检测
        (self.root / a3.relative_path).unlink()
        with self.assertRaisesRegex(qq_media.MediaError, "original_missing"):
            async with forward_card.open_card(self.root, card_meta):
                pass

    async def test_fetch_avatars_dedup_cache_and_failure_isolation(self):
        cache_dir = self.root / "cache" / "avatars"
        stub = AvatarSessionStub(responses={
            "nk=1001&": AvatarResponse(PNG),
            "nk=1002&": AvatarResponse(status=302, headers={"Location": "https://evil.invalid/"}),
            "nk=1003&": AvatarResponse(b"<html>not image</html>", status=200),
            "nk=1004&": AvatarResponse(b"\x89PNG\r\n\x1a\n" + b"0" * (forward_card.AVATAR_MAX_BYTES + 1)),
            "nk=1005&": AvatarResponse(PNG, delay=0.5),
            "nk=1006&": AvatarResponse(status=500),
        })
        avatars = await forward_card.fetch_avatars(
            stub, [1001, 1001, 1002, 1003, 1004, 1005, 1006, 0, -5], cache_dir,
            per_timeout=0.1, total_timeout=0.25,
        )
        self.assertEqual(avatars, {1001: PNG})
        # 同 uin 去重：1001 只发 1 次请求，且禁重定向
        urls_1001 = [call for call in stub.calls if "nk=1001&" in call[0]]
        self.assertEqual(len(urls_1001), 1)
        self.assertEqual(urls_1001[0][1], {"allow_redirects": False})
        cached_file = cache_dir / "1001.img"
        self.assertTrue(cached_file.is_file())
        self.assertEqual(cached_file.stat().st_mode & 0o777, 0o600)

        # 再次调用命中磁盘缓存，不发新请求；session=None 时同样命中缓存
        before_calls = len(stub.calls)
        again = await forward_card.fetch_avatars(stub, [1001], cache_dir)
        self.assertEqual(again, {1001: PNG})
        self.assertEqual(len(stub.calls), before_calls)
        offline = await forward_card.fetch_avatars(None, [1001, 9999], cache_dir)
        self.assertEqual(offline, {1001: PNG})

        # 缺失/损坏头像均安全退回灰底占位圆
        if forward_card.find_card_fonts() is not None:
            spec = forward_card.CardSpec(
                nodes=(
                    forward_card.CardNode(sender_label="有效头像", sender_id=1001, body="hi"),
                    forward_card.CardNode(sender_label="无ID占位", sender_id=None, body="no id"),
                    forward_card.CardNode(sender_label="坏字节占位", sender_id=1003, body="bad bytes"),
                ),
                total_count=3,
            )
            png = forward_card.render_card_png(spec, {1001: PNG, 1003: b"corrupt-bytes"})
            with Image.open(io.BytesIO(png)) as img:
                self.assertEqual(img.width, 660)

        # avatar_session 的 DNS 解析器仅允许 q1.qlogo.cn:443 公网 IP
        public = {"host": "8.8.8.8"}
        with patch.object(aiohttp.ThreadedResolver, "resolve", new_callable=AsyncMock) as resolve:
            async with forward_card.avatar_session() as session:
                self.assertFalse(session.trust_env)
                self.assertFalse(session.auto_decompress)
                self.assertIsInstance(session.cookie_jar, aiohttp.DummyCookieJar)
                resolver = session.connector._resolver
                with self.assertRaisesRegex(qq_media.MediaError, "blocked_locator"):
                    await resolver.resolve("evil.invalid", 443)
                with self.assertRaisesRegex(qq_media.MediaError, "blocked_locator"):
                    await resolver.resolve("q1.qlogo.cn", 80)
                resolve.return_value = [{"host": "127.0.0.1"}]
                with self.assertRaisesRegex(qq_media.MediaError, "blocked_address"):
                    await resolver.resolve("q1.qlogo.cn", 443)
                resolve.return_value = [public]
                self.assertEqual(await resolver.resolve("q1.qlogo.cn", 443), [public])

    async def test_render_error_falls_back_to_expandable_blockquote_without_dead(self):
        # 1) 字体缺失收敛为 CardRenderError
        spec = forward_card.CardSpec(
            nodes=(forward_card.CardNode(sender_label="甲", sender_id=1001, body="测试"),),
            total_count=1,
        )
        with self.assertRaises(forward_card.CardRenderError):
            forward_card.render_card_png(spec, {}, regular_font=self.root / "no-such-font.ttc")

        # 2) _forward_next 捕获 CardRenderError 后回退为折叠块 HTML 文本 send_anchor，任务 done 且 0 dead
        route = bridge.Route(101, -201, "qq_to_tg", tg_topic_live=12)
        cfg = bridge.Config(
            routes=[route], tg_token="100091:synthetic", dry_run=False,
            id_prefix="＃", archive={"expand_forwards": True},
        )
        seq = {"n": 100}

        async def tg_receipt(method, **params):
            seq["n"] += 1
            res = {"chat": {"id": params["chat_id"]}, "message_id": seq["n"]}
            if "message_thread_id" in params:
                res["message_thread_id"] = params["message_thread_id"]
            return res

        with closing(bridge.Storage.open(self.root)) as store:
            runtime = bridge.Bridge(cfg, store)
            runtime.media_session = QQStub(Response(PNG))
            runtime.onebot = SimpleNamespace(
                send_available=True,
                call=AsyncMock(return_value={
                    "status": "ok",
                    "retcode": 0,
                    "data": {
                        "group_id": 101,
                        "messages": [{
                            "message": [
                                {"type": "text", "data": {"text": "渲染失败时的文字"}},
                                {"type": "image", "data": {"url": LOCATOR}},
                            ],
                            "sender": {"nickname": "测试甲", "user_id": 1001},
                        }],
                    },
                }),
            )
            runtime.tg = SimpleNamespace(call=AsyncMock(side_effect=tg_receipt))
            await runtime.on_onebot_event(qq_event([{"type": "forward", "data": {"id": "render_fail_tok"}}],
                                                   group=101, msg_id=1))
            with patch.object(forward_card, "render_card_png", side_effect=forward_card.CardRenderError("missing_font")), \
                 self.assertLogs("bridge", "WARNING"):
                self.assertTrue(await runtime._forward_next())
            self.assertTrue(await runtime._fetch_next())
            while await runtime._send_next(101):
                pass
            self.assertEqual([call.args[0] for call in runtime.tg.call.await_args_list], ["sendMessage", "sendPhoto"])
            fallback_msg = runtime.tg.call.await_args_list[0].kwargs
            self.assertEqual(fallback_msg["parse_mode"], "HTML")
            self.assertIn("<blockquote expandable>", fallback_msg["text"])
            self.assertIn("渲染失败时的文字", fallback_msg["text"])
            self.assertIn("＃", fallback_msg["text"])
            self.assertNotIn("合并转发", fallback_msg["text"])
            photo_reply = runtime.tg.call.await_args_list[1].kwargs
            self.assertEqual(photo_reply["reply_parameters"], {"message_id": 101})
            self.assertEqual(store.db.execute("SELECT count(*) FROM outbox WHERE state='dead'").fetchone()[0], 0)

    def test_missing_glyph_filtering_removes_notdef_and_uses_safe_default_sender(self):
        # 实测缺字形：按字号/字重缓存 .notdef，含 😂✅🌟↳❤️✌️ 的动态文本渲染后无 .notdef 方框，且全 emoji 昵称退为安全默认名
        reg_font, bold_font = self._require_card_fonts()
        from PIL import ImageFont

        fonts = [
            forward_card._load_font(ImageFont, bold_font, 20),
            forward_card._load_font(ImageFont, bold_font, 14),
            forward_card._load_font(ImageFont, reg_font, 15),
            forward_card._load_font(ImageFont, reg_font, 13),
        ]
        sample = "测试😂✅🌟↳正文❤️✌️\uFE0E\uFE0F 123"
        for font in fonts:
            notdef_mask = font.getmask("\uE000", mode="L")
            notdef_sig = (tuple(notdef_mask.size), bytes(notdef_mask))
            # 验证未过滤前确实命中 .notdef
            for bad in ("😂", "✅", "🌟", "↳"):
                m = font.getmask(bad, mode="L")
                self.assertEqual((tuple(m.size), bytes(m)), notdef_sig)
            filtered = forward_card._strip_missing_glyphs(sample, font)
            self.assertNotIn("\uFE0E", filtered)
            self.assertNotIn("\uFE0F", filtered)
            for ch in filtered:
                if ch.isspace():
                    continue
                m = font.getmask(ch, mode="L")
                self.assertNotEqual((tuple(m.size), bytes(m)), notdef_sig, f"字符 {ch!r} 仍为 .notdef")

        # 含 emoji 与变体选择符的卡片应与纯文字基线像素完全一致（无方框）
        dirty_spec = forward_card.CardSpec(
            title="群聊😂的聊天记录✅",
            nodes=(
                forward_card.CardNode(sender_label="张三🌟❤️", sender_id=None, body="测试😂✅🌟↳正文✌️"),
                forward_card.CardNode(sender_label="😂🌟", sender_id=None, body="纯emoji昵称测试"),
                forward_card.CardNode(sender_label="纯表情正文用户", sender_id=None, body="😂😂🌟"),
            ),
            total_count=3,
            partial_note="说明✅部分内容",
        )
        clean_spec = forward_card.CardSpec(
            title="群聊的聊天记录",
            nodes=(
                forward_card.CardNode(sender_label="张三", sender_id=None, body="测试正文"),
                forward_card.CardNode(sender_label="群成员", sender_id=None, body="纯emoji昵称测试"),
                forward_card.CardNode(sender_label="纯表情正文用户", sender_id=None, body="[表情]"),
            ),
            total_count=3,
            partial_note="说明部分内容",
        )
        dirty_png = forward_card.render_card_png(dirty_spec, {})
        clean_png = forward_card.render_card_png(clean_spec, {})
        self.assertEqual(dirty_png, clean_png)

    def test_max_height_truncation_overflow_and_font_diagnostics(self):
        # P2-2 & P1-4: 验证 MAX_HEIGHT 保护分支可测（截断与超限报错），以及缺字体时的清晰诊断
        with patch.object(forward_card, "REGULAR_FONT_CANDIDATES", (self.root / "missing-a.ttc", self.root / "missing-b.otf")):
            with self.assertRaises(forward_card.CardRenderError) as ctx:
                forward_card.resolve_font(None, forward_card.REGULAR_FONT_CANDIDATES, role="regular")
            self.assertIn("font_not_found:regular", str(ctx.exception))
            self.assertIn("missing-a.ttc", str(ctx.exception))
            self.assertIn("missing-b.otf", str(ctx.exception))

        self._require_card_fonts()
        nodes = tuple(
            forward_card.CardNode(sender_label=f"成员{i}", sender_id=None, body=f"第 {i} 条消息内容")
            for i in range(6)
        )
        spec = forward_card.CardSpec(nodes=nodes, total_count=6)
        full_png = forward_card.render_card_png(spec, {})
        with Image.open(io.BytesIO(full_png)) as full_img:
            full_h = full_img.height

        # patch MAX_HEIGHT 触发高度截断分支，输出高度 <= 280 且明显小于完整 6 条高度
        with patch.object(forward_card, "MAX_HEIGHT", 280):
            trunc_png = forward_card.render_card_png(spec, {})
        with Image.open(io.BytesIO(trunc_png)) as trunc_img:
            self.assertLessEqual(trunc_img.height, 280)
            self.assertLess(trunc_img.height, full_h)

        # patch MAX_HEIGHT 过小以致单条都放不下 -> 明确抛出 card_height_exceeded
        with patch.object(forward_card, "MAX_HEIGHT", 100):
            with self.assertRaisesRegex(forward_card.CardRenderError, "card_height_exceeded"):
                forward_card.render_card_png(spec, {})

    async def test_fetch_avatars_ttl_expiry_eviction_and_to_thread(self):
        # P2-2 & P2-4: 验证 24h TTL 过期、500 文件与字节上限淘汰，以及磁盘 I/O 均走 asyncio.to_thread
        cache_dir = self.root / "cache" / "avatars"
        cache_dir.mkdir(mode=0o700, parents=True)

        # 1) 24h TTL 过期检测：陈旧文件被忽略并触发重拉；新鲜文件直接命中
        stale = cache_dir / "2001.img"
        stale.write_bytes(PNG)
        os.chmod(stale, 0o600)
        old_ts = time.time() - 86405
        os.utime(stale, (old_ts, old_ts))
        self.assertEqual(await forward_card.fetch_avatars(None, [2001], cache_dir, ttl_seconds=86400), {})
        stub = AvatarSessionStub(default=AvatarResponse(PNG))
        refetched = await forward_card.fetch_avatars(stub, [2001], cache_dir, ttl_seconds=86400)
        self.assertEqual(refetched, {2001: PNG})
        self.assertEqual(len(stub.calls), 1)
        # 刷新后再次拉取命中缓存，不发请求
        self.assertEqual(await forward_card.fetch_avatars(stub, [2001], cache_dir, ttl_seconds=86400), {2001: PNG})
        self.assertEqual(len(stub.calls), 1)

        # 2) 500 文件数量淘汰（最旧优先淘汰）+ 验证使用 asyncio.to_thread
        base_ts = time.time() - 1000
        for idx in range(1, 504):
            path = cache_dir / f"{3000 + idx}.img"
            path.write_bytes(PNG)
            os.chmod(path, 0o600)
            os.utime(path, (base_ts + idx, base_ts + idx))
        called_funcs: list[str] = []
        orig_to_thread = asyncio.to_thread

        async def spy_to_thread(func, /, *args, **kwargs):
            called_funcs.append(func.__name__)
            return await orig_to_thread(func, *args, **kwargs)

        with patch.object(asyncio, "to_thread", side_effect=spy_to_thread):
            fetched = await forward_card.fetch_avatars(stub, [9001], cache_dir)
        self.assertEqual(fetched, {9001: PNG})
        self.assertIn("_load_cached_avatars", called_funcs)
        self.assertIn("_write_private_file", called_funcs)
        self.assertIn("_evict_avatar_cache", called_funcs)
        remaining = sorted(p.name for p in cache_dir.iterdir() if p.name.endswith(".img"))
        self.assertEqual(len(remaining), forward_card.AVATAR_CACHE_MAX_FILES)
        # 最旧的 3001.img..3005.img（含之前 2001.img 等共 505 个 -> 留最新 500 个）被淘汰，9001.img 保留
        self.assertFalse((cache_dir / "3001.img").exists())
        self.assertTrue((cache_dir / "9001.img").exists())

        # 3) 字节上限淘汰（patch AVATAR_CACHE_MAX_BYTES 测字节淘汰分支）
        byte_dir = self.root / "cache" / "avatars_bytes"
        byte_dir.mkdir(mode=0o700, parents=True)
        for idx, uin in enumerate((4001, 4002, 4003), start=1):
            p = byte_dir / f"{uin}.img"
            p.write_bytes(PNG)
            os.chmod(p, 0o600)
            os.utime(p, (base_ts + idx, base_ts + idx))
        with patch.object(forward_card, "AVATAR_CACHE_MAX_BYTES", len(PNG) * 2):
            await forward_card.fetch_avatars(stub, [4004], byte_dir)
        kept = sorted(p.name for p in byte_dir.iterdir() if p.name.endswith(".img"))
        self.assertEqual(kept, ["4003.img", "4004.img"])


if __name__ == "__main__":
    unittest.main()
