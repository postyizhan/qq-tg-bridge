"""纯逻辑测试：不需要 LLBot、不需要 TG token。

    python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import asyncio
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import bridge  # noqa: E402
import reverse  # noqa: E402


def cfg(**kw) -> bridge.Config:
    base = dict(qq_group_id=100000101, bot_uin=10001,
                tg_chat_id=-1000000000101, tg_token="100091:synthetic", dry_run=True)
    base.update(kw)
    return bridge.Config(**base)


def qq_event(message, *, group=100000101, user=10002, card="测试用户", msg_id=1):
    return {
        "post_type": "message", "message_type": "group", "group_id": group,
        "user_id": user, "message_id": msg_id,
        "sender": {"nickname": "合成昵称", "card": card},
        "message": message,
    }


def tg_update(text=None, *, chat=-1000000000101, user=10002, photo=None,
              update_id=1, caption=None):
    msg = {"chat": {"id": chat}, "from": {"id": user, "first_name": "测试用户"}, "message_id": 9}
    if text is not None:
        msg["text"] = text
    if caption is not None:
        msg["caption"] = caption
    if photo:
        msg["photo"] = [{"file_id": photo, "file_size": 1}]
    return {"update_id": update_id, "message": msg}


class TestOneBotRender(unittest.TestCase):
    def test_text_with_sender_prefix(self):
        out = bridge.render_onebot_message(
            qq_event([{"type": "text", "data": {"text": "在吗"}}]), cfg())
        self.assertIsNotNone(out)
        self.assertEqual(out.text, "测试用户: 在吗")

    def test_other_group_ignored(self):
        out = bridge.render_onebot_message(
            qq_event([{"type": "text", "data": {"text": "hi"}}], group=123456), cfg())
        self.assertIsNone(out)

    def test_self_message_ignored(self):
        out = bridge.render_onebot_message(
            qq_event([{"type": "text", "data": {"text": "hi"}}], user=10001), cfg())
        self.assertIsNone(out)

    def test_non_message_event_ignored(self):
        self.assertIsNone(bridge.render_onebot_message({"post_type": "meta_event"}, cfg()))

    def test_image_becomes_url(self):
        out = bridge.render_onebot_message(
            qq_event([{"type": "image", "data": {"url": "https://x/a.png"}}]), cfg())
        self.assertEqual(out.image_urls, ["https://x/a.png"])

    def test_at_is_rendered(self):
        out = bridge.render_onebot_message(
            qq_event([{"type": "at", "data": {"qq": "10001"}},
                      {"type": "text", "data": {"text": " 看这个"}}]), cfg())
        self.assertIn("@10001", out.text)

    def test_show_sender_off(self):
        out = bridge.render_onebot_message(
            qq_event([{"type": "text", "data": {"text": "在吗"}}]), cfg(show_sender=False))
        self.assertEqual(out.text, "在吗")

    def test_unknown_segment_is_labelled(self):
        out = bridge.render_onebot_message(
            qq_event([{"type": "mface", "data": {}},
                      {"type": "text", "data": {"text": "hi"}}]), cfg())
        self.assertIn("[mface]", out.text)


class TestTgRender(unittest.TestCase):
    def test_text(self):
        out = bridge.render_tg_update(tg_update("你好"), cfg(), bot_id=777)
        self.assertEqual(out.text, "测试用户: 你好")

    def test_other_chat_ignored(self):
        self.assertIsNone(bridge.render_tg_update(tg_update("hi", chat=-100999), cfg(), 777))

    def test_bot_own_message_ignored(self):
        self.assertIsNone(bridge.render_tg_update(tg_update("hi", user=777), cfg(), 777))

    def test_photo_carries_file_id(self):
        out = bridge.render_tg_update(tg_update(caption="看", photo="FILEID"), cfg(), 777)
        self.assertEqual(out.__dict__.get("photo_file_id"), "FILEID")
        self.assertTrue(out.image_bytes)

    def test_rm_command_ignored(self):
        self.assertIsNone(bridge.render_tg_update(tg_update("/rm"), cfg(), 777))

    def test_plain_update_without_message_ignored(self):
        self.assertIsNone(bridge.render_tg_update({"update_id": 5}, cfg(), 777))


class TestBridgeRouting(unittest.TestCase):
    def _bridge(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        config = cfg(tg_to_qq=False)
        storage = bridge.Storage.open(root.name, config)
        self.addCleanup(storage.close)
        b = bridge.Bridge(config, storage)
        return b

    def test_dry_run_records_qq_delivery_without_reverse_polling(self):
        b = self._bridge()

        async def go():
            await b.on_onebot_event(qq_event([{"type": "text", "data": {"text": "QQ 侧"}}]))
            self.assertTrue(await b._send_next())

        asyncio.run(go())
        self.assertEqual([d for d, _ in b.send_log], ["tg"])
        self.assertIn("QQ 侧", b.send_log[0][1])
        simulated = cfg(split_tg_to_qq=True, routes=[
            bridge.Route(101, -201, "both", tg_allowed_user_ids=[42]),
        ])
        self.assertEqual(reverse.enabled_routes(simulated), {})

    def test_same_qq_message_is_not_forwarded_twice(self):
        b = self._bridge()
        ev = qq_event([{"type": "text", "data": {"text": "一次"}}], msg_id=42)

        async def go():
            await b.on_onebot_event(ev)
            await b.on_onebot_event(ev)
            self.assertTrue(await b._send_next())
            self.assertFalse(await b._send_next())

        asyncio.run(go())
        self.assertEqual(len(b.send_log), 1)

    def test_irrelevant_events_produce_no_output(self):
        b = self._bridge()

        async def go():
            await b.on_onebot_event(qq_event([{"type": "text", "data": {"text": "x"}}], group=1))
            self.assertFalse(await b._send_next())

        asyncio.run(go())
        self.assertEqual(b.send_log, [])


class TestConfig(unittest.TestCase):
    def test_load_from_file_and_token_file(self):
        with tempfile.TemporaryDirectory() as td:
            tok = Path(td) / "token"
            tok.write_text("123:abc\n")
            f = Path(td) / "bridge.toml"
            f.write_text(
                "qq_group_id = 100000101\n"
                "tg_chat_id = -1000000000101\n"
                f'tg_token_file = "{tok}"\n'
                "dry_run = true\n"
            )
            c = bridge.Config.load(f)
            self.assertEqual(c.qq_group_id, 100000101)
            self.assertEqual(c.tg_token, "123:abc")
            self.assertEqual(c.validate(), [])

    def test_validate_reports_missing(self):
        problems = bridge.Config().validate()
        self.assertEqual(len(problems), 3)

    def test_legacy_cli_rejects_reverse_routes_and_accepts_qq_to_tg(self):
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "fixture.toml"
            for dry_run in ("true", "false"):
                for direction, extra, expected in (
                    ("both", "", 2),
                    ("both", "split_tg_to_qq = true\n", 2),
                    ("tg_to_qq", "split_tg_to_qq = true\n", 2),
                    ("qq_to_tg", "", 0),
                    (None, "tg_to_qq = false\n", 0),
                ):
                    with self.subTest(dry_run=dry_run, direction=direction, explicit_opt_in=bool(extra)):
                        route = f'[[routes]]\ndirection = "{direction}"\n' if direction else ""
                        members = "tg_allowed_user_ids = [42]\n" if extra.startswith("split") else ""
                        path.write_text(
                            f'tg_token = "123:synthetic"\ndry_run = {dry_run}\n{extra}{route}'
                            f'qq_group_id = 101\ntg_chat_id = -201\n{members}', encoding="utf-8")
                        with (self.assertLogs("bridge", level="INFO"),
                              patch.object(bridge.Bridge, "run", new_callable=AsyncMock) as run):
                            self.assertEqual(asyncio.run(bridge.main(path)), expected)
                            self.assertEqual(run.await_count, int(expected == 0))


class TestTelegramMessageId(unittest.TestCase):
    """真实超级群会把回复所在线程回显在 message_thread_id 上。"""

    def event(self, *, params, **extra):
        return bridge._telegram_message_id({"message_id": 900, "chat": {"id": -201}, **extra}, params)

    def test_reply_thread_echo_is_accepted_when_no_topic_expected(self):
        params = {"chat_id": -201, "reply_parameters": {"message_id": 700}}
        self.assertEqual(self.event(params=params, message_thread_id=700), 900)

    def test_unexpected_topic_is_still_rejected(self):
        params = {"chat_id": -201, "reply_parameters": {"message_id": 700}}
        self.assertIsNone(self.event(params=params, message_thread_id=701))
        self.assertIsNone(self.event(params={"chat_id": -201}, message_thread_id=700))

    def test_matching_expected_topic_still_works(self):
        params = {"chat_id": -201, "message_thread_id": 12,
                  "reply_parameters": {"message_id": 700}}
        self.assertEqual(self.event(params=params, message_thread_id=12), 900)


class TestArchiveHeading(unittest.TestCase):
    """标题行格式：https://t.me 客户端里 #名字 和 #编号 都要是能点的话题标签。"""

    def message(self, **changes):
        return {"source_at": 1_800_000_000_000, "time_origin": "qq", "sender_label": "南川 北鱼",
                "group_id": 990661, "is_backfill": 0, "body": "正文",
                "archive_key": "f4d8d549deadbeef"} | changes

    def heading(self, message=None, **kwargs):
        parts = bridge._archive_parts(message or self.message(), True, 3500,
                                      group_label="Modded MITE", tz_name="Asia/Shanghai",
                                      id_prefix="#", **kwargs)
        return parts[0]

    def test_sender_and_id_hashtags_sit_inline(self):
        text = self.heading(hashtag_sender=True)
        first = text.split("\n")[0]
        self.assertRegex(first, r"^\[\d\d-\d\d \d\d:\d\d\] #南川_北鱼 · Modded MITE · #f4d8d549$")
        self.assertNotIn("＃", text)
        # 名字标签不再另起一行重复
        self.assertEqual(text.count("南川"), 1)

    def test_names_are_left_alone_when_hashtags_are_off(self):
        first = self.heading().split("\n")[0]
        self.assertIn("南川 北鱼", first)
        self.assertIn("#f4d8d549", first)
        self.assertNotIn("#南川", first)

    def test_group_hashtag_is_optional_and_tagified(self):
        first = self.heading(hashtag_group=True).split("\n")[0]
        self.assertIn("#Modded_MITE", first)

    def test_backfill_prefix_survives(self):
        first = self.heading(self.message(is_backfill=1), hashtag_sender=True).split("\n")[0]
        self.assertTrue(first.startswith("[历史] ["), first)


if __name__ == "__main__":
    unittest.main(verbosity=2)
