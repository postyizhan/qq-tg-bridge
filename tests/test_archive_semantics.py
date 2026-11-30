"""Phase F with synthetic events, action responses, and Telegram receipts."""

import asyncio
import json
import os
import signal
import sqlite3
import tempfile
import unittest
from hashlib import sha256
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from urllib.parse import quote, unquote

from archive_relations import FORWARD_EXPAND
from archive_reader import Archive, PREVIEW_LIMIT, QueryError, media_metadata
from bridge import Bridge, Config, Route, _archive_parts
from qq_content import MAX_NODE_TEXT, saved_media_redactor
from qq_media import NAME_LIMIT
from reverse import ReverseDelivery
from storage import Storage
from test_bridge import qq_event
from test_reverse import BOT, CHAT, GROUP, MEMBER, NOW, TOPIC, sent, update


def segment(kind, **data):
    return {"type": kind, "data": data}


def forward_page(*messages, group=GROUP):
    return {"status": "ok", "retcode": 0, "data": {"group_id": group, "messages": list(messages)}}


def node(*segments, **extra):
    return {"message": list(segments), **extra}


class ArchiveSemanticsTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.now = NOW
        self.sequence = 1000
        self.tg = SimpleNamespace(call=AsyncMock(side_effect=self.receipt))
        self.onebot = SimpleNamespace(send_available=True, call=AsyncMock())
        self.store = None
        self.addCleanup(self.close)
        self.config = Config(
            dry_run=False, tg_token=f"{BOT}:synthetic", tg_bot_id=BOT, split_tg_to_qq=True,
            routes=[
                Route(GROUP, CHAT, tg_topic_live=TOPIC, tg_topic_history=TOPIC + 2,
                      tg_allowed_user_ids=(MEMBER,), show_sender=False),
                Route(GROUP + 1, CHAT, "qq_to_tg", tg_topic_live=TOPIC + 1),
                Route(GROUP + 2, CHAT - 1, "tg_to_qq", tg_allowed_user_ids=(MEMBER,)),
                Route(GROUP + 3, CHAT - 2, "qq_to_tg", enabled=False),
            ],
            archive={"expand_forwards": True},
        )
        self.open()

    def close(self):
        if self.store is not None:
            self.store.close()
            self.store = None

    def open(self):
        self.close()
        self.store = Storage.open(self.root)
        self.bridge = Bridge(self.config, self.store, clock=lambda: self.now)
        self.bridge.onebot, self.bridge.tg = self.onebot, self.tg

    async def receipt(self, method, **params):
        self.sequence += 1
        result = {"chat": {"id": params["chat_id"]}, "message_id": self.sequence}
        if "message_thread_id" in params:
            result["message_thread_id"] = params["message_thread_id"]
        if reply := params.get("reply_parameters"):
            result["reply_to_message"] = {"message_id": reply["message_id"]}
        return result

    async def message(self, msg_id, *segments, group=GROUP, **extra):
        event = qq_event(list(segments), group=group, msg_id=msg_id) | extra
        return await self.bridge.on_onebot_event(event)

    async def recall(self, msg_id, *, group=GROUP, **extra):
        event = dict(post_type="notice", notice_type="group_recall", group_id=group, message_id=msg_id,
                     time=1_800_000_000, user_id=200, operator_id=201, reason="synthetic recall reason")
        return await self.bridge.on_onebot_event(event | extra)

    def query(self, op, **fields):
        answer, data = Archive(self.root)._run({"version": 1, "op": op, **fields}, os.geteuid())
        self.assertIsNone(data)
        return answer

    def get(self, msg_id, group=GROUP):
        return self.query("get", qq_group_id=str(group), qq_message_id=str(msg_id))["message"]

    def by_archive_id(self, key):
        return self.query("get", archive_id=key)["message"]

    def latest_send(self):
        call = self.tg.call.await_args
        self.assertEqual(call.args, ("sendMessage",))
        return call.kwargs

    async def test_quote_is_same_group_against_confirmed_same_topic_anchor(self):
        for group in (GROUP, GROUP + 1):
            self.assertTrue(await self.message(-7, segment("text", text=f"original {group}"), group=group))
            self.assertTrue(await self.bridge._send_next(group))
        one, two = (self.get(-7, group) for group in (GROUP, GROUP + 1))
        self.assertNotEqual(one["archive_id"], two["archive_id"])
        self.assertTrue(await self.message(2, segment("reply", id="-7", text="visible quote"),
                                           segment("text", text="visible answer")))
        self.assertTrue(await self.bridge._send_next(GROUP))
        params = self.latest_send()
        self.assertEqual(params["reply_parameters"]["message_id"], int(one["telegram_anchor"]["tg_message_id"]))
        self.assertEqual((params["chat_id"], params["message_thread_id"]), (CHAT, TOPIC))
        self.assertEqual(self.get(2)["reply"]["archive_id"], one["archive_id"])
        self.assertIn("visible answer", self.get(2)["body"])
        self.assertTrue(await self.message(3, segment("reply", id="-7", group_id=GROUP + 1),
                                           segment("text", text="cross group")))
        self.assertTrue(await self.bridge._send_next(GROUP))
        self.assertNotIn("reply_parameters", self.latest_send())
        self.assertEqual(self.get(3)["reply"]["state"], "unsupported")

    async def test_quote_pending_missing_wrong_target_or_unconfirmed_uses_text(self):
        self.assertTrue(await self.message(21, segment("reply", id="22", text="pending parent preview"),
                                           segment("text", text="answer remains")))
        self.assertTrue(await self.message(22, segment("text", text="late original")))
        self.assertTrue(await self.bridge._send_next(GROUP))
        self.assertNotIn("reply_parameters", self.latest_send())
        self.assertIn("pending parent preview", self.latest_send()["text"])
        self.assertIn("answer remains", self.latest_send()["text"])
        self.assertEqual(self.get(21)["reply"]["archive_id"], self.get(22)["archive_id"])
        self.assertTrue(await self.bridge._send_next(GROUP))
        with self.store.transaction():
            self.bridge.archive_qq_message(qq_event([segment("text", text="history body")], group=GROUP, msg_id=23),
                                           self.config.qq_routes[GROUP], mirror=True, history=True)
        self.assertTrue(await self.bridge._send_next(GROUP))
        self.assertEqual(self.latest_send()["message_thread_id"], TOPIC + 2)
        self.store.set_msg_map(GROUP, 24, CHAT, 666, TOPIC)
        for message_id, quote in ((25, 23), (26, 24), (27, 9999)):
            self.assertTrue(await self.message(message_id, segment("reply", id=str(quote)),
                                               segment("text", text="text fallback")))
            self.assertTrue(await self.bridge._send_next(GROUP))
            self.assertNotIn("reply_parameters", self.latest_send())
            self.assertIn("text fallback", self.latest_send()["text"])
        self.assertEqual(self.get(27)["reply"]["state"], "original_missing")

    async def test_adapter_reply_extensions_and_legacy_cards_have_no_native_or_raw_side_effects(self):
        await self.message(28, segment("text", text="original"))
        await self.bridge._send_next(GROUP)
        await self.message(29, segment("reply", id="28", peer_id=GROUP + 1),
                           segment("text", text="reply from unknown format"))
        await self.bridge._send_next(GROUP)
        self.assertNotIn("reply_parameters", self.latest_send())
        legacy_card = '[CQ:json,data={"array":[1],"secret":"legacy-card-opaque"}]'
        legacy_url = "[CQ:xml,data=s3://external.invalid/hidden-legacy-url]"
        await self.message(31, segment("text", text="human before " + legacy_card),
                           raw_message=legacy_url)
        self.assertNotIn("legacy-card-opaque", "\n".join(self.store.db.iterdump()))
        self.assertNotIn("hidden-legacy-url", "\n".join(self.store.db.iterdump()))
        self.assertIn("human before [富卡片]", self.get(31)["body"])
        await self.message(32, message="[CQ:reply,id=28]text from legacy reply")
        self.assertIn("text from legacy reply", self.get(32)["body"])
        self.assertEqual(self.get(32)["reply"]["state"], "unsupported")
        await self.message(33, message={"type": "message", "payload": "unrecognized embedded payload"})
        self.assertNotIn("unrecognized embedded payload", "\n".join(self.store.db.iterdump()))
        self.assertIn("[unsupported]", self.get(33)["body"])
        self.onebot.call.assert_not_awaited()

    async def test_recall_before_original_restart_duplicate_and_mirror(self):
        await self.recall(30)
        absent = self.get(30)
        self.assertIsNone(absent["body"])
        self.assertEqual(absent["recall"]["original_state"], "missing")
        self.open()
        await self.recall(30)
        await self.recall(30, time=1_800_000_001, reason="second notice")
        self.assertTrue(await self.message(30, segment("text", text="retain this original")))
        self.assertTrue(await self.bridge._send_next(GROUP))
        anchor = self.get(30)["telegram_anchor"]
        self.assertTrue(await self.bridge._send_next(GROUP))
        self.assertEqual(self.latest_send()["reply_parameters"], {"message_id": int(anchor["tg_message_id"])})
        detail = self.get(30)
        self.assertEqual(detail["body"], "retain this original")
        recall = detail["recall"]
        self.assertEqual((recall["archive_id"], recall["original_state"], recall["annotation_state"]),
                         (absent["archive_id"], "archived", "confirmed"))
        self.assertEqual((recall["notice_count"], [notice["count"] for notice in recall["notices"]]), (3, [2, 1]))
        self.assertEqual(self.store.db.execute("SELECT count(*) FROM messages").fetchone()[0], 1)
        self.assertEqual(recall["notices"][0]["reason"], "synthetic recall reason")
        self.assertEqual(recall["notices"][0]["source_at"], "2027-01-15T08:00:00.000Z")
        self.assertEqual(self.by_archive_id(absent["archive_id"])["original_archive_id"], detail["archive_id"])
        self.assertEqual({mapping["relation"] for mapping in detail["telegram_mappings"]}, {"anchor", "recall"})
        for term in ("retain this original", "synthetic recall reason"):
            self.assertEqual(self.query("search", query=term)["results"][0]["archive_id"], detail["archive_id"])
        self.open()
        await self.recall(30)
        self.assertFalse(await self.bridge._send_next(GROUP))
        self.assertEqual(self.tg.call.await_count, 2)

    async def test_recall_never_annotates_after_unknown_send_or_expired_original(self):
        await self.message(40, segment("text", text="anchor"))
        await self.bridge._send_next(GROUP)
        await self.recall(40)
        self.tg.call.side_effect = TimeoutError()
        self.assertTrue(await self.bridge._send_next(GROUP))
        self.assertEqual(self.get(40)["recall"]["annotation_state"], "unknown")
        await self.recall(41)
        await self.recall(42, group=GROUP + 2)
        await self.recall(43, group=GROUP + 3)
        with self.assertRaisesRegex(QueryError, "not_found"):
            self.get(43, GROUP + 3)
        self.assertEqual(self.get(42, GROUP + 2)["recall"]["annotation_reason"], "mirror_disabled")
        self.now += 120_000
        self.open()
        await self.bridge._recall_next()
        self.assertEqual(self.get(41)["recall"]["annotation_reason"], "original_unavailable")
        self.tg.call.side_effect = self.receipt
        await self.message(41, segment("text", text="late, retained"))
        self.assertTrue(await self.bridge._send_next(GROUP))
        self.assertEqual(self.get(41)["recall"]["original_state"], "archived")
        await self.recall(40)
        self.assertFalse(await self.bridge._send_next(GROUP))
        self.assertEqual(self.tg.call.await_count, 3)

    async def test_recall_started_lease_has_unknown_outcome_after_restart(self):
        await self.message(44, segment("text", text="anchor restored"))
        await self.bridge._send_next(GROUP)
        await self.recall(44)
        job, spec = self.bridge._claim_tg_job((GROUP,), BOT)
        self.assertTrue(spec["recall"])
        self.assertTrue(self.bridge._start_tg_job(job))
        self.open()
        self.assertEqual(self.get(44)["recall"]["annotation_reason"], "delivery_unconfirmed")
        self.assertEqual(self.get(44)["recall"]["annotation_state"], "unknown")
        await self.recall(44)
        self.assertFalse(await self.bridge._send_next(GROUP))
        self.assertEqual(self.tg.call.await_count, 1)

    async def test_recall_uses_neither_an_old_route_nor_a_different_groups_anchor(self):
        await self.message(45, segment("text", text="other group"), group=GROUP + 1)
        await self.bridge._send_next(GROUP + 1)
        await self.recall(45)
        self.assertFalse(await self.bridge._send_next(GROUP))
        self.assertIsNone(self.get(45)["body"])
        await self.message(46, segment("text", text="original route"))
        await self.bridge._send_next(GROUP)
        self.config = Config(dry_run=False, tg_token=f"{BOT}:synthetic", tg_bot_id=BOT,
                             routes=[Route(GROUP, CHAT, "qq_to_tg", tg_topic_live=TOPIC + 5)])
        self.open()
        await self.recall(46)
        self.assertFalse(await self.bridge._send_next(GROUP))
        self.assertEqual(self.get(46)["recall"]["annotation_reason"], "target_changed")

    async def test_cards_use_bounded_allowlisted_text_without_hidden_values(self):
        payload = {
            "title": "Synthetic human headline",
            "description": "https://external.invalid/private?signature=card-secret",
            "summary": 'embedded {"secret":"hidden-summary"}',
            "unknown": {"title": "hidden-field", "url": "file:///private/hidden-path"},
            "meta": {"detail_1": {"desc": "Allowed inner description", "preview": "hidden-preview"}},
        }
        malformed = '{"title":"discard-duplicate","title":"discard-again"}'
        segments = (segment("json", data=json.dumps(payload)), segment("json", data=malformed),
                    segment("xml", data='<x url="file:///private/xml-secret">unsafe</x>'),
                    segment("share", title="x" * 9000, url="https://external.invalid/share-secret"),
                    segment("text", text="human message"))
        await self.message(50, *segments, raw_message=json.dumps(segments), extra=payload)
        await self.bridge._send_next(GROUP)
        row = self.store.message_by_qq(GROUP, 50)
        content = str(tuple(row)) + repr(self.tg.call.await_args) + repr(self.get(50))
        for forbidden in ("card-secret", "hidden-summary", "hidden-field", "hidden-path", "hidden-preview",
                          "discard-duplicate", "discard-again", "xml-secret", "share-secret", "x" * 400):
            self.assertNotIn(forbidden, content)
        self.assertIn("Synthetic human headline", row["body"])
        self.assertIn("Allowed inner description", row["body"])
        self.assertIn("human message", self.latest_send()["text"])
        self.onebot.call.assert_not_awaited()

    async def test_forward_cycle_safe_snippets_scoped_actions_and_idempotent_mirror(self):
        await self.message(60, segment("text", text="forward root"), segment("forward", id="root_token"))
        placeholder, = self.get(60)["forwards"]
        self.assertEqual(placeholder["state"], "pending")
        self.onebot.call.side_effect = [
            forward_page(node(segment("text", text="Synthetic nested headline"),
                              segment("forward", id="child_token"),
                              sender={"nickname": "untrusted-inner-sender"})),
            forward_page(node(segment("forward", id="root_token"), segment("json", data='{"title":"Nested card"}'))),
        ]
        self.assertTrue(await self.bridge._forward_next())
        expanded, = self.get(60)["forwards"]
        self.assertEqual((expanded["archive_id"], expanded["state"], expanded["reason"]),
                         (placeholder["archive_id"], "partial", "cycle"))
        self.assertEqual(expanded["capability"], "supported")
        parent, child = expanded["nodes"]
        self.assertEqual(child["parent_archive_id"], parent["archive_id"])
        self.assertEqual(self.by_archive_id(child["archive_id"])["body"], child["body"])
        self.assertNotIn("untrusted-inner-sender", repr(expanded))
        for term in ("Synthetic nested headline", "Nested card"):
            match, = self.query("search", query=term)["results"]
            self.assertIn(term.lower(), match["snippet"].lower())
        self.assertEqual([(call.args[0], call.args[1]) for call in self.onebot.call.await_args_list],
                         [("get_forward_msg", {"id": token, "group_id": GROUP})
                          for token in ("root_token", "child_token")])
        self.assertFalse(await self.message(60, segment("forward", id="root_token")))
        self.open()
        self.assertEqual(self.get(60)["forwards"], [expanded])
        self.assertTrue(await self.bridge._send_next(GROUP))
        self.assertTrue(await self.bridge._send_next(GROUP))
        self.assertEqual(self.latest_send()["reply_parameters"], {"message_id": 1001})
        self.assertFalse(await self.bridge._send_next(GROUP))

    async def test_literal_multiline_forward_search_also_finds_saved_nodes(self):
        await self.message(64, segment("forward", id="multiline_fixture"))
        self.onebot.call.return_value = forward_page(
            node(segment("text", text='synthetic "first"\nsecond_% line')),
            node(segment("text", text="the third line")),
        )
        self.assertTrue(await self.bridge._forward_next())
        parent = self.get(64)
        term = '"first"\nsecond_%'
        for flattened in (False, True):
            with self.subTest(flattened=flattened):
                if flattened:
                    # An existing writer flattened the parent index but kept the node's newlines.
                    self.store.db.execute("UPDATE messages SET search_text = replace(search_text, char(10), ' ')")
                match, = self.query("search", query=term, qq_group_id=str(GROUP),
                                    qq_sender_id="10002")["results"]
                self.assertEqual(match["archive_id"], parent["archive_id"])
                self.assertIn(term, match["snippet"])
                self.assertEqual(self.query("search", query=term, qq_group_id=str(GROUP + 1))["results"], [])
                self.assertEqual(self.query("search", query=term, media_kind="image")["results"], [])
                self.assertEqual(self.query("search", query="line\nthe third")["results"], [])
                self.assertEqual(self.query("search", query='"first"\nthird')["results"], [])
        await self.message(65, segment("forward", id="second_multiline_fixture"))
        self.assertTrue(await self.bridge._forward_next())
        reader = Archive(self.root)
        request = {"version": 1, "op": "search", "query": term, "limit": 1, "qq_group_id": str(GROUP)}
        first, _ = reader._run(request, os.geteuid())
        second, _ = reader._run(request | {"cursor": first["next_cursor"]}, os.geteuid())
        self.assertEqual([page["results"][0]["qq_message_id"] for page in (first, second)], ["65", "64"])
        self.assertIsNone(second["next_cursor"])

    async def test_rich_and_forward_captions_strip_complete_locator_before_decoding(self):
        locator = "https://media.example.invalid/item?fixture=%20hidden-marker&mode=%5Bhidden%5D"
        encoded = quote(locator, safe="")
        copy = unquote(locator)
        caption = (segment("text", text="caption start " + locator[:42]),
                   segment("face", id=1),
                   segment("text", text=locator[42:] + " caption middle " + encoded),
                   segment("text", text=" caption after " + copy + " caption end"))
        await self.message(66, segment("image", url=locator), *caption, segment("forward", id="caption_fixture"),
                           raw_message="raw before " + locator + " raw after")
        self.onebot.call.side_effect = [
            forward_page(node(segment("image", url=locator), *caption),
                         node(segment("text", text="sibling caption " + locator),
                              segment("forward", id="nested_caption_fixture"))),
            forward_page(node(segment("text", text="nested caption " + locator))),
        ]
        self.assertTrue(await self.bridge._forward_next())
        saved = self.store.message_by_qq(GROUP, 66)
        detail = self.get(66)
        match, = self.query("search", query="caption start")["results"]
        await self.bridge._send_next(GROUP)
        anchor = self.latest_send()["text"]
        await self.bridge._send_next(GROUP)
        summary = self.latest_send()["text"]
        for display in (saved["body"], saved["raw_json"], saved["search_text"], anchor, summary,
                        json.dumps(detail), json.dumps(match)):
            self.assertIn("caption start", display)
            self.assertIn("caption end", display)
            for hidden in ("media.example.invalid", "hidden-marker", "mode="):
                self.assertNotIn(hidden, display)
        self.assertEqual(self.query("search", query="hidden-marker")["results"], [])

    async def test_rich_and_forward_human_text_keeps_literal_escaped_links(self):
        url = "https://docs.example.invalid/a%20path/%2fmanual?label=100%25&ref[topic]=%5Bmanual%5D"
        reply = quote("[CQ:reply,id=123]", safe="")
        await self.message(67, segment("text", text=f"Read {url} {reply} done%21"),
                           segment("share", title=url), segment("forward", id="link_fixture"))
        encoded_media = "[CQ:file,url=https://media.example.invalid%2Fhidden-cq-fixture%5D"
        self.onebot.call.return_value = forward_page(
            node(segment("text", text=f"Forwarded {url} end%21")),
            node(segment("text", text=f"Also {url} {encoded_media} end%21")),
        )
        self.assertTrue(await self.bridge._forward_next())
        saved = self.store.message_by_qq(GROUP, 67)
        detail = self.get(67)
        for caption in (saved["body"], saved["raw_json"], detail["body"]):
            self.assertIn(f"Read {url} [引用] done!", caption)
            self.assertEqual(caption.count(url), 1)
        forward_node, cq_node = detail["forwards"][0]["nodes"]
        self.assertEqual(self.by_archive_id(forward_node["archive_id"])["body"], f"Forwarded {url} end!")
        self.assertEqual(cq_node["body"], f"Also {url} [媒体] end!")
        self.assertEqual(self.query("search", query="hidden-cq-fixture")["results"], [])
        hit, = self.query("search", query=url)["results"]
        self.assertEqual(hit["archive_id"], detail["archive_id"])
        self.assertIn(url.casefold(), hit["snippet"])
        for caption in (f"Read {url}", f"Forwarded {url}"):
            self.assertTrue(await self.bridge._send_next(GROUP))
            self.assertIn(caption, self.latest_send()["text"])

    async def test_rich_text_keeps_bare_link_escapes_and_rejects_locator_excerpts(self):
        candidate = "draft_notes.docs.example.invalid"
        literal = "docs.example.invalid/a%20file/%2fguide?mode=%5Bdraft%5D&literal=100%25"
        cq = quote("[CQ:reply,id=123]", safe="")
        await self.message(77, segment("share", title=candidate, desc="Meeting%20notes"),
                           segment("text", text=f"Read%20this draft_notes-{literal} {cq} done%21"))
        row = self.store.message_by_qq(GROUP, 77)
        self.assertTrue(await self.bridge._send_next(GROUP))
        for surface, displayed in (("saved", row["body"]), ("delivered", self.latest_send()["text"])):
            with self.subTest(surface=surface, field="card"):
                self.assertIn("[富卡片] Meeting notes\n", displayed)
                self.assertNotIn(candidate, displayed)
            with self.subTest(surface=surface, field="human text"):
                self.assertIn(f"Read this draft_notes-{literal} [引用] done!", displayed)

    async def test_wide_formatted_forward_text_has_bounded_link_scanning(self):
        self.bridge.forward_settings["forward_max_bytes"] = 256 * 1024
        bare = "docs.example.invalid/a%20file/%2fguide?mode=%5Bdraft%5D&literal=100%25"
        locator = "https://files.example.invalid/ordinary-photo?label=fixture%20image"

        def exceeded_watchdog(_signum, _frame):
            self.fail("wide forward text exceeded the 5-second link scanning watchdog")

        for msg_id, with_media in ((74, False), (75, True)):
            with self.subTest(with_media=with_media):
                destination = locator if with_media else bare
                text = f"Project notes {destination} end%21\n" + "-" * (240 * 1024)
                media = [segment("image", url=locator)] if with_media else []
                self.onebot.call.return_value = forward_page(node(segment("text", text=text), *media))
                await self.message(msg_id, segment("forward", id=f"formatting_{msg_id}"))
                previous = signal.signal(signal.SIGALRM, exceeded_watchdog)
                try:
                    signal.setitimer(signal.ITIMER_REAL, 5)
                    self.assertTrue(await self.bridge._forward_next())
                finally:
                    signal.setitimer(signal.ITIMER_REAL, 0)
                    signal.signal(signal.SIGALRM, previous)
                saved = self.get(msg_id)["forwards"][0]
                self.assertEqual(saved["state"], "expanded")
                expected = "[图片]" if with_media else bare
                body = f"Project notes {expected} end!\n" + "-" * MAX_NODE_TEXT
                self.assertEqual(saved["nodes"][0]["body"], body[:MAX_NODE_TEXT])

    async def test_capture_checks_clipped_names_against_sibling_and_nested_sources(self):
        alias = "Clipped-fixture:" + "abc123" * 31
        clipped = alias[:160].replace(":", "_")
        safe_name = "Clipped-fixture meeting notes.txt"
        forward_name = "Clipped-fixture project notes.txt"
        source = segment("file", file_id=alias)
        mixed = alias.replace(":a", "%3a%61", 1)
        encoded_clip = alias.replace(":", "%3a")[:160].replace("%", "_")
        candidates = (alias, clipped, alias.replace(":", "%3A"), "Ｃ" + alias[1:], mixed, encoded_clip)
        await self.message(68, segment("file", name=safe_name), source,
                           *(segment("file", name=name) for name in candidates),
                           segment("forward", id="name_fixture"))
        self.onebot.call.side_effect = [
            forward_page(node(segment("file", name=forward_name), segment("file", name=alias),
                              segment("file", name=mixed), segment("file", name=encoded_clip),
                              segment("forward", id="nested_name_fixture"))),
            forward_page(node(source)),
        ]
        self.assertTrue(await self.bridge._forward_next())
        saved = self.store.message_by_qq(GROUP, 68)
        detail = self.get(68)
        names = [safe_name, None, *([None] * len(candidates)), forward_name, None, None, None, None]
        for item, name in zip(detail["media"], names, strict=True):
            with self.subTest(media=item["ordinal"]):
                direct = self.query("file", archive_id=detail["archive_id"], media_id=item["media_id"])
                row = self.store.get_media(int(item["media_id"]), saved["id"])
                self.assertEqual((row["original_name"], item["original_name"], direct["original_name"]), (name,) * 3)
        root, child = detail["forwards"][0]["nodes"]
        for surface, visible, name in (
            ("body", saved["body"], safe_name),
            ("event", saved["raw_json"], safe_name),
            ("index", saved["search_text"], safe_name.casefold()),
            ("forward node", root["body"], forward_name),
        ):
            with self.subTest(surface=surface):
                self.assertNotIn(clipped[32:96], visible)
                self.assertIn(name, visible)
        self.assertNotIn(clipped[32:96], child["body"])
        self.assertEqual(self.query("search", query=clipped[32:96])["results"], [])
        for name in (safe_name, forward_name):
            hit, = self.query("search", query=name)["results"]
            self.assertEqual(hit["archive_id"], detail["archive_id"])
            self.assertTrue(await self.bridge._send_next(GROUP))
            text = self.latest_send()["text"]
            self.assertIn(name, text)
            self.assertNotIn(clipped[32:96], text)

    async def test_saved_name_spellings_are_hidden_when_raw_source_evidence_survives(self):
        alias = "S%61ved-reference%3a" + "abcdef012345" * 15
        mixed = unquote(alias).replace(":a", "%3A%61", 1)
        clipped = quote(unquote(alias), safe="")[:160].replace("%", "_")
        genuine = "Saved-reference manual%20notes.txt"
        display_name = "Saved-reference manual_20notes.txt"
        body = f"Saved caption [file {mixed[:160].replace('%', '_')}] [file {clipped}] [file {display_name}]"
        message_id, _ = self.store.insert_message(
            GROUP, 70, body=body, route_id=self.store.route_ids[GROUP],
            raw_json={"message": [segment("file", file_id=alias), segment("file", name=mixed),
                                  segment("file", name=genuine)]},
        )
        for name in (mixed[:160].replace("%", "_"), clipped, display_name):
            self.store.attach_media(message_id, kind="file", original_name=name, state="failed", name_checked=True)
        detail = self.get(70)
        self.assertEqual(detail["body"], f"Saved caption [媒体] [媒体] [file {display_name}]")
        for item, name in zip(detail["media"], (None, None, display_name), strict=True):
            direct = self.query("file", archive_id=detail["archive_id"], media_id=item["media_id"])
            self.assertEqual((item["original_name"], direct["original_name"]), (name, name))
        self.assertEqual(self.query("search", query="abcdef012345")["results"], [])
        hit, = self.query("search", query=display_name)["results"]
        self.assertEqual(hit["body"], detail["body"] + "…")
        self.assertEqual(self.store.get_message(message_id)["body"], body)

        metadata_only, _ = self.store.insert_message(
            GROUP, 76, body=f"Saved caption [file {clipped}] [file {display_name}]",
            route_id=self.store.route_ids[GROUP],
        )
        self.store.attach_media(metadata_only, kind="file", original_name=alias, state="failed")
        detail = self.get(76)
        self.assertEqual(detail["body"], f"Saved caption [媒体] [file {display_name}]")
        self.assertIsNone(detail["media"][0]["original_name"])
        self.assertEqual(self.query("search", query="abcdef012345")["results"], [])

    async def test_complete_source_alias_inside_display_names_is_private(self):
        alias = "fixture-handle-842"
        embedded = f"Minutes {alias} draft.txt"
        safe = "fixture-handle meeting notes.txt"
        beyond_limit = "n" * NAME_LIMIT + f" {alias}.txt"
        await self.message(78, segment("file", file_id=alias), segment("file", name=embedded),
                           segment("file", name=beyond_limit), segment("image", file=f"exports/{embedded}"),
                           segment("file", name=safe))
        live = self.store.message_by_qq(GROUP, 78)
        with self.subTest(surface="live capture"):
            names = self.store.db.execute(
                "SELECT original_name FROM media WHERE message_id = ? ORDER BY ordinal", (live["id"],)
            )
            self.assertEqual([row[0] for row in names], [None, None, None, None, safe])
            for display in (live["body"], live["raw_json"]):
                self.assertNotIn(alias, display)
                self.assertNotIn("n" * NAME_LIMIT, display)
                self.assertIn(safe, display)

        body = f"Saved attachment [file {embedded}] [file {safe}]"
        message_id, _ = self.store.insert_message(
            GROUP, 79, body=body, route_id=self.store.route_ids[GROUP],
            raw_json={"message": [segment("file", file_id=alias)]},
        )
        ids = [self.store.attach_media(message_id, kind="file", original_name=name, name_checked=True)
               for name in (embedded, safe)]
        redact = saved_media_redactor(self.store.db, message_id)
        with self.subTest(surface="saved label"):
            self.assertEqual(redact(body), f"Saved attachment [媒体] [file {safe}]")
        with self.subTest(surface="saved filename"):
            self.assertEqual([media_metadata(self.store.get_media(key, message_id), redact)["original_name"]
                              for key in ids], [None, safe])

    async def test_archive_file_hides_embedded_source_alias_and_keeps_original(self):
        alias = "fixture-handle-842"
        embedded = f"Minutes {alias} draft.txt"
        safe = "fixture-handle meeting notes.txt"
        body = f"Saved attachment [file {embedded}] [file {safe}]"
        message_id, _ = self.store.insert_message(
            GROUP, 79, body=body, route_id=self.store.route_ids[GROUP],
            raw_json={"message": [segment("file", file_id=alias)]},
        )
        original = b"Synthetic meeting notes\n"
        digest = sha256(original).hexdigest()
        relative = Path("media", "sha256", digest[:2], digest)
        path = self.root / relative
        path.parent.mkdir(mode=0o700, parents=True)
        path.write_bytes(original)
        media_id = self.store.attach_media(
            message_id, kind="file", source_kind="file", original_name=embedded, name_checked=True,
            state="stored", relative_path=str(relative), sha256=digest, bytes=len(original),
        )
        safe_id = self.store.attach_media(message_id, kind="file", original_name=safe, name_checked=True)
        saved, media = self.store.get_message(message_id), self.store.get_media(media_id, message_id)
        detail = self.get(79)
        self.assertEqual(detail["body"], f"Saved attachment [媒体] [file {safe}]")
        self.assertEqual([item["original_name"] for item in detail["media"]], [None, safe])
        request = {"version": 1, "op": "file", "archive_id": detail["archive_id"],
                   "media_id": str(media_id), "fetch": True}
        result, data = Archive(self.root)._run(request, os.geteuid())
        self.assertEqual((result["state"], result["original_name"], result["bytes"], result["sha256"]),
                         ("available", None, len(original), digest))
        with data:
            self.assertEqual(data.read(), original)
        self.assertEqual(self.query("file", archive_id=detail["archive_id"], media_id=str(safe_id))
                         ["original_name"], safe)
        self.assertEqual(self.store.get_message(message_id), saved)
        self.assertEqual(self.store.get_media(media_id, message_id), media)
        self.assertEqual(path.read_bytes(), original)

    async def test_legacy_clipped_name_copies_are_hidden_from_query_and_saved_mirror(self):
        alias = "Legacy-fixture-" + "abcdef012345" * 15
        clipped = alias[:160]
        safe_name = alias[:26] + "-meeting-notes.txt"
        body = f"Original caption [file {clipped}] [file {safe_name}]"
        message_id, _ = self.store.insert_message(
            GROUP, 69, body=body, route_id=self.store.route_ids[GROUP],
        )
        unchecked = self.store.attach_media(message_id, kind="file", original_name=alias, state="failed")
        checked = self.store.attach_media(message_id, kind="file", original_name=safe_name, state="failed",
                                          name_checked=True)
        self.store.enqueue("send_anchor", {"text": body}, message_id=message_id)
        self.store.relations.add_forward(message_id, 0, None, False, 0, {})
        forward, = self.store.db.execute("SELECT * FROM qq_forwards WHERE message_id = ?", (message_id,)).fetchall()
        self.store.db.execute("UPDATE qq_forwards SET state = 'expanded' WHERE id = ?", (forward["id"],))

        def at_limit(limit, text):
            return "x" * (limit - len(text) - 1) + " " + text

        node_body = at_limit(MAX_NODE_TEXT, f"node witness [file {safe_name}] [file {alias[:55]}")
        preview = at_limit(PREVIEW_LIMIT, f"preview witness [file {safe_name}] {alias[:44]}")
        node_id = self.store.relations.add_forward_node(forward["id"], None, node_body, node_body.casefold(), None)
        self.store.relations.add_forward_node(forward["id"], None, f"preview witness [file {safe_name}]",
                                              preview.casefold(), None)
        self.store.db.execute("INSERT INTO qq_forward_media VALUES (?, ?, ?)", (unchecked, forward["id"], node_id))
        self.store.append_search_text(message_id, f"合并转发 {node_body} {preview}")

        detail = self.get(69)
        direct_forward = self.by_archive_id(forward["archive_key"])
        direct_node = self.by_archive_id(direct_forward["nodes"][0]["archive_id"])
        self.assertEqual([item["original_name"] for item in detail["media"]], [None, safe_name])
        for media_id, name in ((unchecked, None), (checked, safe_name)):
            direct = self.query("file", archive_id=detail["archive_id"], media_id=str(media_id))
            self.assertEqual(direct["original_name"], name)
        for surface, visible in (
            ("body", detail["body"]),
            ("nested node", detail["forwards"][0]["nodes"][0]["body"]),
            ("direct node", direct_node["body"]),
            ("direct forward", direct_forward["nodes"][0]["body"]),
        ):
            with self.subTest(surface=surface):
                self.assertIn(safe_name, visible)
                self.assertNotIn(alias[:44], visible)
        for term in ("node witness", "preview witness"):
            with self.subTest(snippet=term):
                hit, = self.query("search", query=term)["results"]
                self.assertIn(term, hit["snippet"])
                self.assertIn(safe_name.casefold(), hit["snippet"])
                self.assertNotIn(alias[:44].casefold(), hit["snippet"])
                self.assertNotIn(clipped, hit["body"])
        self.assertEqual(self.query("search", query=alias[:44])["results"], [])
        self.assertTrue(await self.bridge._send_next(GROUP))
        self.assertIn(safe_name, self.latest_send()["text"])
        self.assertNotIn(clipped, self.latest_send()["text"])
        self.assertEqual(self.store.get_media(unchecked, message_id)["original_name"], alias)
        self.assertEqual(self.store.get_message(message_id)["body"], body)

    async def test_persisted_split_text_hides_legacy_name_fragments_without_new_jobs(self):
        left = "Archive-fixture-" + "photo-" * 8
        right = "album-" * 12
        alias = f"{left} {right}"
        body = "Synthetic meeting attachment " + "agenda " * 5 + f"[file {alias}] end"
        jobs, deliveries = [], []
        for msg_id, legacy in ((71, True), (72, False), (73, False)):
            message_id, _ = self.store.insert_message(GROUP, msg_id, body=body, route_id=self.store.route_ids[GROUP])
            if legacy or msg_id == 72:
                self.store.attach_media(message_id, kind="file", original_name=alias, state="failed",
                                        name_checked=not legacy)
            first, second = _archive_parts(self.store.get_message(message_id), False, 200)
            self.assertIn(left, first)
            self.assertNotIn(right, first)
            self.assertIn(right, second)
            self.assertNotIn(left, second)
            anchor = self.store.enqueue("send_anchor", {"text": first}, message_id=message_id)
            part = self.store.enqueue("send_part", {"text": second}, message_id=message_id, depends_on=anchor)
            jobs.extend((anchor, part))
            deliveries.extend(("[媒体] 详情见归档",) * 2 if legacy else (first, second))

        def queue():
            return [tuple(row) for row in self.store.db.execute("""
                SELECT id, message_id, route_id, kind, depends_on, payload_json FROM outbox ORDER BY id
            """)]

        original_queue = queue()
        self.open()
        for job_id, text in zip(jobs, deliveries, strict=True):
            with self.subTest(job_id=job_id):
                self.assertTrue(await self.bridge._send_next(GROUP))
                self.assertEqual(self.latest_send(), {"chat_id": CHAT, "message_thread_id": TOPIC, "text": text})
                self.assertEqual(self.store.db.execute("SELECT state FROM outbox WHERE id = ?", (job_id,))
                                 .fetchone()[0], "done")
            self.open()  # The next part survives restart after confirmation of its anchor.
        self.assertFalse(await self.bridge._send_next(GROUP))
        self.assertEqual(self.tg.call.await_count, len(jobs))
        self.assertEqual(queue(), original_queue)
        self.assertEqual(self.store.message_by_qq(GROUP, 71)["body"], body)

    async def test_queued_fetch_sources_hide_unproven_text_but_keep_fresh_parts(self):
        alias = "FixtureSource-" + "DraftPart-" * 19 + "End"
        old_chat, old_topic = CHAT - 1, TOPIC + 5
        route_id = self.store.set_route(GROUP, old_chat, topic_map={"live": old_topic})
        body = f"Saved attachment [file {alias}] end"
        message_id, _ = self.store.insert_message(
            GROUP, 80, body=body, route_id=route_id,
            raw_json={"message": [segment("file", name="Meeting notes.txt")], "_text_projected": True},
        )
        media_id = self.store.attach_media(message_id, kind="file", original_name="Meeting notes.txt",
                                           name_checked=True)
        parts = _archive_parts(self.store.get_message(message_id), False, 200)
        self.assertIn(alias[:40], parts[-2])
        self.assertIn(alias[-40:], parts[-1])
        self.assertTrue(all(alias not in part for part in parts))
        jobs, parent = [], None
        for part in parts:
            parent = self.store.enqueue("send_part" if parent else "send_anchor", {"text": part},
                                        message_id=message_id, depends_on=parent)
            jobs.append(parent)
        fetch_id = self.store.enqueue("fetch_qq_image", {"media_id": media_id, "file_id": alias, "send_after": parent},
                                      message_id=message_id)

        def queue():
            return [tuple(row) for row in self.store.db.execute("""
                SELECT id, kind, route_id, depends_on, payload_json FROM outbox WHERE message_id = ? ORDER BY id
            """, (message_id,))]

        original_queue = queue()
        self.open()
        for index, job_id in enumerate(jobs):
            if index == len(jobs) - 1:
                claimed, = self.store.claim(self.now, 1, kinds=("fetch_qq_image",), group_ids=(GROUP,))
                self.assertEqual(claimed["id"], fetch_id)
            with self.subTest(job_id=job_id):
                self.assertTrue(await self.bridge._send_next(GROUP))
                self.assertEqual(self.latest_send(), {"chat_id": old_chat, "message_thread_id": old_topic,
                                                      "text": "[媒体] 详情见归档"})
            self.assertEqual(self.store.db.execute("SELECT state FROM outbox WHERE id = ?", (job_id,)).fetchone()[0],
                             "done")
            if index == 0:
                self.open()
        self.assertFalse(await self.bridge._send_next(GROUP))
        self.assertEqual(self.tg.call.await_count, len(jobs))
        self.assertEqual(queue(), original_queue)
        self.assertEqual(self.store.get_message(message_id)["body"], body)

        with self.subTest(source="fresh render with pending fetch"):
            self.config.max_text = 200
            self.config.media["resolve_file_ids"] = True
            await self.message(81, segment("share", title="Meeting outline"),
                               segment("file", name="Meeting notes.txt", file_id=alias),
                               segment("text", text=f" Fresh lead {alias} " + "discussion " * 22 + "fresh end"),
                               group_name=f"Planning {alias.lower()}")
            fresh = self.store.message_by_qq(GROUP, 81)
            fetch, = self.store.db.execute("SELECT state, payload_json FROM outbox WHERE message_id = ? "
                                           "AND kind = 'fetch_qq_image'", (fresh["id"],)).fetchall()
            self.assertEqual((fetch["state"], json.loads(fetch["payload_json"])["file_id"]), ("pending", alias))
            self.open()
            delivered = []
            while await self.bridge._send_next(GROUP):
                sent_text = self.latest_send()
                self.assertEqual((sent_text["chat_id"], sent_text["message_thread_id"]), (CHAT, TOPIC))
                heading, _, caption = sent_text["text"].partition("\n")
                self.assertIn("Planning [媒体]", heading)
                self.assertNotIn(alias[:40].lower(), sent_text["text"].lower())
                delivered.append(caption)
            self.assertGreater(len(delivered), 1)
            text = "".join(delivered)
            self.assertEqual(text, "[富卡片] Meeting outline\n[file Meeting notes.txt] Fresh lead [媒体] "
                                   + "discussion " * 22 + "fresh end")
        self.onebot.call.assert_not_awaited()


    async def test_forward_stall_does_not_block_ingest_and_retry_remains_durable(self):
        started, release = asyncio.Event(), asyncio.Event()

        async def action(_name, request, **_):
            if request["id"] == "root_token":
                return forward_page(node(segment("forward", id="child_token")))
            started.set()
            await release.wait()
            raise TimeoutError()

        self.onebot.call.side_effect = action
        await self.message(70, segment("forward", id="root_token"))
        task = asyncio.create_task(self.bridge._forward_next())
        try:
            await asyncio.wait_for(started.wait(), 1)
            self.assertTrue(await asyncio.wait_for(self.message(71, segment("text", text="live while stalled")), 1))
            self.assertEqual(self.get(71)["body"], "live while stalled")
            release.set()
            self.assertTrue(await task)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        pending, = self.get(70)["forwards"]
        self.assertEqual((pending["state"], pending["reason"], pending["attempts"]), ("pending", "action_timeout", 1))
        self.open()
        self.assertEqual(self.get(70)["forwards"], [pending])
        self.now += 5_000
        self.onebot.call.side_effect = [forward_page(node(segment("text", text="recovered forward content")))]
        self.assertTrue(await self.bridge._forward_next())
        expanded, = self.get(70)["forwards"]
        self.assertEqual((expanded["archive_id"], expanded["state"], expanded["attempts"]),
                         (pending["archive_id"], "expanded", 2))

    async def test_stalled_forward_reaches_the_attempt_limit_but_keeps_available_nodes(self):
        self.config.archive["forward_timeout_seconds"] = 1
        self.open()
        await self.message(72, segment("forward", id="root_token"))

        async def slow_action(_name, request, **_):
            if request["id"] == "root_token":
                return forward_page(node(segment("forward", id="child_token")),
                                    node(segment("text", text="independent sibling")))
            await asyncio.Future()

        self.onebot.call.side_effect = slow_action
        self.assertTrue(await asyncio.wait_for(self.bridge._forward_next(), 2))
        page = forward_page(node(segment("forward", id="child_token")),
                            node(segment("text", text="independent sibling")))
        self.onebot.call.side_effect = [page, TimeoutError(), page, TimeoutError()]
        for _ in range(2):
            self.now += 3000
            self.assertTrue(await self.bridge._forward_next())
        result, = self.get(72)["forwards"]
        self.assertEqual((result["attempts"], result["state"], result["reason"]), (3, "partial", "action_timeout"))
        self.assertEqual([node["body"] for node in result["nodes"]], ["[合并转发]", "independent sibling"])
        self.assertFalse(await self.bridge._forward_next())
        await self.message(73, segment("forward", id="interrupted_attempts"))
        previous_calls = self.onebot.call.await_count
        for _ in range(3):
            self.assertTrue(self.store.claim(self.now, 1, kinds=(FORWARD_EXPAND,), group_ids=(GROUP,)))
            self.open()
        self.assertTrue(await self.bridge._forward_next())
        self.assertEqual(self.onebot.call.await_count, previous_calls)
        result, = self.get(73)["forwards"]
        self.assertEqual((result["attempts"], result["state"], result["reason"]), (3, "failed", "attempt_limit"))

    async def test_forward_refuses_external_ids_unscoped_results_and_wrong_group_nodes(self):
        await self.message(80, segment("forward", id="https://external.invalid/opaque-secret"))
        self.assertFalse(await self.bridge._forward_next())
        self.onebot.call.assert_not_awaited()
        invalid_cases = (
            (81, {"status": "ok", "retcode": 0, "data": {"messages": [node(segment("text", text="foreign data"))]}}),
            (82, forward_page(node(segment("text", text="other group"), group_id=GROUP + 1))),
            (83, forward_page({"content": [segment("text", text="unsupported adapter")]})),
        )
        for msg_id, response in invalid_cases:
            self.onebot.call.side_effect = [response]
            await self.message(msg_id, segment("forward", id="opaque"))
            self.assertTrue(await self.bridge._forward_next())
            forward, = self.get(msg_id)["forwards"]
            self.assertEqual(forward["nodes"], [])
            self.assertIn(forward["state"], ("failed", "unsupported"))
        self.assertEqual(self.onebot.call.await_count, len(invalid_cases))
        self.assertNotIn("opaque-secret", str(tuple(self.store.message_by_qq(GROUP, 80))))
        for word in ("foreign data", "other group", "unsupported adapter"):
            self.assertEqual(self.query("search", query=word)["results"], [])

    async def test_forward_limits_and_legacy_media_status_do_not_interfere(self):
        self.config.archive.update(forward_max_depth=1, forward_max_nodes=2, forward_max_bytes=1024)
        self.open()
        samples = (
            (85, "depth_limit", forward_page(node(segment("forward", id="too_deep")),
                                             node(segment("text", text="present\nlegacy_original_missing")))),
            (86, "node_limit", forward_page(*(node(segment("text", text=str(i))) for i in range(3)))),
            (87, "byte_limit", forward_page(node(segment("text", text="z" * 1200)))),
        )
        for msg_id, reason, response in samples:
            self.onebot.call.side_effect = [response]
            await self.message(msg_id, segment("forward", id="opaque"))
            self.assertTrue(await self.bridge._forward_next())
            detail = self.get(msg_id)
            self.assertEqual(detail["forwards"][0]["reason"], reason)
            self.assertFalse(detail["legacy_original_missing"])
        self.assertEqual(self.onebot.call.await_count, 3)
        self.assertEqual(len(self.get(85)["forwards"][0]["nodes"]), 2)
        self.assertEqual(len(self.get(86)["forwards"][0]["nodes"]), 2)
        self.assertEqual(self.get(87)["forwards"][0]["nodes"], [])

    async def test_forward_expansion_index_and_mirror_commit_together(self):
        await self.message(88, segment("forward", id="atomic"))
        result = forward_page(node(segment("text", text="atomic needle")))
        self.onebot.call.side_effect = [result, result]
        self.store.db.execute("""
            CREATE TEMP TRIGGER reject_summary BEFORE INSERT ON outbox
            WHEN new.kind = 'send_part' AND json_extract(new.payload_json, '$.forward_summary')
            BEGIN SELECT RAISE(ABORT, 'synthetic summary failure'); END
        """)
        with self.assertRaises(sqlite3.IntegrityError):
            await self.bridge._forward_next()
        self.assertEqual(self.get(88)["forwards"][0]["state"], "pending")
        self.assertEqual(self.query("search", query="atomic needle")["results"], [])
        self.assertEqual(self.store.db.execute("SELECT count(*) FROM qq_forward_nodes").fetchone()[0], 0)
        self.store.db.execute("DROP TRIGGER reject_summary")
        self.store.requeue_inflight(kinds=(FORWARD_EXPAND,))
        self.assertTrue(await self.bridge._forward_next())
        self.assertEqual(len(self.query("search", query="atomic needle")["results"]), 1)
        self.assertEqual(self.store.db.execute("SELECT count(*) FROM outbox WHERE kind = 'send_part'").fetchone()[0], 1)

    async def test_forward_mirror_rechecks_current_approved_target(self):
        await self.message(89, segment("forward", id="original_route"))
        await self.bridge._send_next(GROUP)
        self.onebot.call.side_effect = [forward_page(node(segment("text", text="forward retained locally")))]
        await self.bridge._forward_next()
        self.config = Config(dry_run=False, tg_token=f"{BOT}:synthetic", tg_bot_id=BOT,
                             routes=[Route(GROUP, CHAT, "qq_to_tg", tg_topic_live=TOPIC + 5)])
        self.open()
        self.assertTrue(await self.bridge._send_next(GROUP))
        self.assertEqual(self.tg.call.await_count, 1)
        self.assertEqual(self.get(89)["forwards"][0]["nodes"][0]["body"], "forward retained locally")

    async def test_forward_originals_use_guarded_pipeline_without_a_saved_locator(self):
        from test_qq_media import PNG, QQStub, Response

        locator = "https://multimedia.nt.qq.com.cn/download?signature=forward-secret"
        media_session = QQStub(Response(PNG))
        self.bridge.media_session = media_session
        self.onebot.call.side_effect = [forward_page(node(segment("image", url=locator),
                                                          segment("text", text=locator)))]
        await self.message(90, segment("forward", id="image_token"))
        self.assertTrue(await self.bridge._forward_next())
        self.assertNotIn("forward-secret", "\n".join(self.store.db.iterdump()))
        detail = self.get(90)
        self.assertEqual(detail["forwards"][0]["nodes"][0]["media_ids"], [detail["media"][0]["media_id"]])
        self.assertTrue(await self.bridge._fetch_next())
        self.assertEqual(self.get(90)["media"][0]["state"], "stored")
        self.assertNotIn("forward-secret", "\n".join(self.store.db.iterdump()))
        self.assertEqual(len(media_session.calls), 1)
        for _ in range(3):
            self.assertTrue(await self.bridge._send_next(GROUP))
        image_call = self.tg.call.await_args
        self.assertEqual(image_call.args, ("sendPhoto",))
        self.assertEqual((image_call.kwargs["message_thread_id"], image_call.kwargs["reply_parameters"]),
                         (TOPIC, {"message_id": 1001}))
        self.onebot.call.side_effect = [forward_page(node(segment("image", url=locator)))]
        await self.message(91, segment("forward", id="image_lost_after_restart"))
        await self.bridge._forward_next()
        self.open()
        self.bridge.media_session = media_session
        self.assertTrue(await self.bridge._fetch_next())
        self.assertEqual(self.get(91)["media"][0]["reason"], "forward_source_unavailable")
        self.assertEqual(len(media_session.calls), 1)

    async def test_reverse_waits_for_confirmation_and_releases_to_text(self):
        reverse = ReverseDelivery(self.bridge, self.onebot)
        self.assertTrue(reverse.bind(BOT))
        cursor = reverse.cursor(BOT)
        await self.message(101, segment("text", text="original for reverse"))
        self.now += 1_000
        parent = update(1001, self.now, user=BOT, bot=True)["message"]
        reverse.ingest(BOT, cursor, [
            update(1020, self.now, reply_to_message=parent, text="native answer"),
            update(1021, self.now, reply_to_message=parent | {"message_id": 2222}, text="fallback answer",
                   quote={"text": "readable quote"}),
            update(1022, self.now, reply_to_message=parent | {"from": {"id": MEMBER, "is_bot": False}},
                   text="incorrect parent identity"),
            update(1023, self.now, external_reply={"chat": {"id": CHAT - 1}, "message_id": 1001},
                   text="external reply"),
        ])
        self.assertFalse(await reverse.step(GROUP))
        self.assertTrue(await self.bridge._send_next(GROUP))
        self.onebot.call.side_effect = [sent(201), sent(202), sent(203), sent(204)]
        self.assertTrue(await reverse.step(GROUP))
        native = self.onebot.call.await_args.args[1]["message"]
        self.assertEqual(native, [segment("reply", id="101"), segment("text", text="native answer")])
        for expected in ("readable quote", "incorrect parent identity", "external reply"):
            self.now += 61_000
            self.assertTrue(await reverse.step(GROUP))
            fallback, = self.onebot.call.await_args.args[1]["message"]
            self.assertEqual(fallback["type"], "text")
            self.assertIn(expected, fallback["data"]["text"])
        self.assertEqual({call.args[0] for call in self.onebot.call.await_args_list}, {"send_group_msg"})
        original = self.get(101)
        reply_id, = original["reverse_reply_archive_ids"]
        self.open()
        self.assertEqual(self.get(201)["archive_id"], reply_id)
        self.assertEqual(self.by_archive_id(reply_id)["reply"], {
            "archive_id": original["archive_id"], "resolution": "native",
            "preview": "synthetic message", "qq_message_id": "101",
        })
        self.assertEqual(self.get(202)["reply"]["resolution"], "text")


if __name__ == "__main__":
    unittest.main()
