"""Offline archive queries and standalone Unix socket integration."""

from contextlib import closing
import hashlib
import io
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import AsyncMock, Mock, patch

from archive_query import Archive, PEERCRED, QueryError, _output_file, _reply, check_peer
from storage import Storage

SCRIPT = Path(__file__).resolve().parents[1] / "archive_query.py"
BASE = 1735689600000
FIXTURE_LINK = "https://images.example.invalid/temporary?signature=fixture-secret&expires=42"


class ArchiveQueryTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "archive"
        self.store = self.enterContext(closing(Storage.open(self.root)))
        self.reader = self.enterContext(Archive(self.root))

    def message(self, qq_id=1, *, group=10, sender=25, body="测试消息", stamp=BASE):
        row_id, _ = self.store.insert_message(
            group, qq_id, sender_id=sender, sender_label="小林", body=body, source_at=stamp,
            received_at=stamp + 1, raw_json={"hidden": "private-event-field"},
        )
        return self.store.get_message(row_id)

    def ask(self, op, **fields):
        response, data = self.reader.submit({"version": 1, "op": op, **fields}, os.geteuid()).result(10)
        self.assertIsNone(data)
        return response

    def test_search_normalization_filters_literal_and_tie_order(self):
        old = self.message(1, stamp=BASE - 1)
        first = self.message(2, body='测试消息 ＡＢＣ "%_"')
        latest = self.message(3, body='测试消息 abc "%_"')
        another = self.message(4, group=20)
        self.message(5, sender=26)
        boundary = self.message(6, stamp=BASE + 1000)
        for row in (first, latest, another, boundary):
            self.store.attach_media(row["id"], kind="image")
        filters = dict(qq_group_id="10", qq_sender_id="25", media_kind="image",
                       **{"from": "2025-01-01T08:00:00+08:00", "to": "2025-01-01T00:00:01Z"})
        page = self.ask("search", query="测试", limit=1, **filters)
        self.assertEqual([m["archive_id"] for m in page["results"]], [latest["archive_key"]])
        result, = page["results"]
        self.assertEqual(result["source_at"], "2025-01-01T00:00:00.000Z")
        self.assertEqual((result["qq_group_id"], result["qq_sender_id"]), ("10", "25"))
        page = self.ask("search", query=" 测试 ", limit=1, cursor=page["next_cursor"], **filters)
        self.assertEqual([m["archive_id"] for m in page["results"]], [first["archive_key"]])
        if page["next_cursor"]:
            self.assertEqual(self.ask("search", query="测试", cursor=page["next_cursor"], **filters)["results"], [])
        self.assertEqual(len(self.ask("search", query="测试消息")["results"]), 6)
        self.assertEqual(len(self.ask("search", query='ＡＢＣ "%_"')["results"]), 2)
        self.assertEqual(self.ask("search", query="' OR 1=1 --")["results"], [])
        self.assertIn(old["archive_key"], [m["archive_id"] for m in self.ask("search", query="试消")["results"]])

    def test_cursor_validation_and_empty_scanned_page(self):
        oldest = self.message(1, body="命中")
        for qq_id in range(2, 9):
            self.message(qq_id, body="其他")
        with patch("archive_reader.SCAN_LIMIT", 4):
            page = self.ask("search", query="命中", limit=1)
            self.assertEqual(page["results"], [])
            self.assertTrue(page["partial"])
            self.assertEqual(page["scanned"], 4)
            cursor = page["next_cursor"]
            for invalid in ("bad", cursor + "=", cursor[:-1] + ("A" if cursor[-1] != "A" else "B")):
                with self.assertRaisesRegex(QueryError, "invalid_cursor"):
                    self.ask("search", query="命中", cursor=invalid)
            with self.assertRaisesRegex(QueryError, "invalid_cursor"):
                self.ask("search", query="其他", cursor=cursor)
            page = self.ask("search", query="命中", cursor=cursor)
            self.assertEqual([m["archive_id"] for m in page["results"]], [oldest["archive_key"]])
            self.assertIsNone(page["next_cursor"])

    def test_stale_trigram_falls_back_to_literal_search(self):
        self.message(1, body="旧中文搜索")
        self.store.db.execute("DROP TRIGGER IF EXISTS messages_fts_insert")
        self.message(2, body='新中文搜索 ＡＢＣ "_%"')
        self.assertEqual([m["qq_message_id"] for m in self.ask("search", query="中文搜索")["results"]],
                         ["2", "1"])
        self.assertEqual([m["qq_message_id"] for m in self.ask("search", query='"_%"')["results"]], ["2"])

    def test_time_and_selectors_are_strict(self):
        row = self.message()
        for fields in ({"from": "2025-01-01"}, {"to": "2025-01-01T00:00:00"},
                       {"from": "2025-01-01T00:00:00+12:99"}, {"limit": True},
                       {"qq_group_id": "10 OR 1=1"}, {"qq_sender_id": "9" * 30},
                       {"query": "\ud800"}, {"limit": 1000}):
            with self.subTest(fields=fields), self.assertRaises(QueryError):
                self.ask("search", **fields)
        self.assertEqual(self.ask("search", **{"from": "2024-12-31T23:59:59.999999Z"})["scanned"], 1)
        self.assertEqual(self.ask("search", **{"from": "2025-01-01T00:00:00.000001Z"})["scanned"], 0)
        with self.assertRaisesRegex(QueryError, "invalid_time_range"):
            self.ask("search", **{"from": "2025-01-01T00:00:00.000002Z",
                                  "to": "2025-01-01T00:00:00.000001Z"})
        with self.assertRaisesRegex(QueryError, "invalid_selector"):
            self.ask("get", archive_id=row["archive_key"][:8])

    def test_committed_wal_visible_under_writer_lock_and_archive_unchanged(self):
        row = self.message()
        job = self.store.enqueue("send_anchor", {}, message_id=row["id"])
        claimed, = self.store.claim(0, 1)
        files = [self.root / "state" / name for name in
                 ("archive.sqlite3", "archive.sqlite3-wal", "archive.sqlite3-shm", "writer.lock")]

        def search(query):
            # SQLite shares VFS descriptors within a process. Exercise the same
            # process boundary as the service when comparing sidecar contents.
            script = """
import json, os, sys
from pathlib import Path
from archive_reader import Archive
with Archive(Path(sys.argv[1])) as archive:
    request = dict(version=1, op="search", query=sys.argv[2])
    result, _ = archive.submit(request, os.geteuid()).result(5)
    print(json.dumps(result))
"""
            child = subprocess.run([sys.executable, "-B", "-c", script, str(self.root), query],
                                   cwd=SCRIPT.parent, capture_output=True, timeout=10)
            self.assertEqual(child.returncode, 0, child.stderr.decode())
            return json.loads(child.stdout)["results"]

        with self.store.transaction():
            self.message(2, body="写事务未提交")
            before = [path.read_bytes() for path in files]
            self.assertEqual(len(search("测试消息")), 1)
            self.assertEqual(search("写事务"), [])
            for path, original in zip(files, before):
                self.assertTrue(path.read_bytes() == original, path.name)
            self.assertEqual(self.store.db.execute("SELECT state, owner FROM outbox WHERE id=?", (job,)).fetchone()[:],
                             ("inflight", claimed["owner"]))
        self.assertEqual(len(search("写事务")), 1)

    def test_stopped_archive_does_not_create_sidecars(self):
        row = self.message()
        self.store.db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        state = self.root / "state"
        with tempfile.TemporaryDirectory() as tmp:
            offline = Path(tmp)
            (offline / "state").mkdir()
            for name in ("archive.sqlite3", "writer.lock"):
                (offline / "state" / name).write_bytes((state / name).read_bytes())
            with Archive(offline) as reader:
                reply, _ = reader.submit({"version": 1, "op": "get", "archive_id": row["archive_key"]},
                                         os.geteuid()).result(10)
            self.assertEqual(reply["message"]["body"], "测试消息")
            self.assertEqual(sorted(path.name for path in (offline / "state").iterdir()),
                             ["archive.sqlite3", "writer.lock"])

    def test_missing_archive_is_not_initialized(self):
        root = self.root.parent / "empty"
        root.mkdir(mode=0o700)
        with self.assertRaises(QueryError):
            with Archive(root):
                pass
        self.assertEqual(list(root.iterdir()), [])

    def test_legacy_image_locator_is_hidden_in_search_and_get(self):
        body = f"普通文字之前 {FIXTURE_LINK} 普通文字之后"
        row = self.message(body=body)
        self.store.attach_media(row["id"], kind="image", state="failed", reason="blocked_locator")
        marker_only = self.message(2, body=body + " " * 300 + "[图片]")
        results = self.ask("search", query="普通文字之前")["results"]
        self.assertEqual(len(results), 2)
        messages = [self.ask("get", archive_id=item["archive_key"])["message"] for item in (row, marker_only)]
        for info in results + messages:
            self.assertIn("普通文字之前", info["body"])
            self.assertIn("普通文字之后", info["body"])
            response = json.dumps(info)
            for hidden in ("images.example.invalid", "fixture-secret", "expires=42", "private-event-field"):
                self.assertNotIn(hidden, response)

    def test_media_free_link_remains_in_search_and_get(self):
        body = f"普通链接 {FIXTURE_LINK} 看这里"
        row = self.message(body=body)
        result, = self.ask("search", query="普通链接")["results"]
        message = self.ask("get", archive_id=row["archive_key"])["message"]
        self.assertEqual(result["body"], body)
        self.assertEqual(message["body"], body)

    def test_legacy_locator_is_hidden_even_if_already_decoded_or_partly_removed(self):
        url = "https://media.example.invalid/item?fixture=%20hidden-marker&mode=visible"
        prefix, suffix = "synthetic caption ", " after the original"
        with self.store.transaction():
            for ident, copy in enumerate((url, url.replace("%20", " "), "[链接] hidden-marker&mode=visible"), 1):
                msg, _ = self.store.insert_message(
                    10, ident, body=prefix + copy + suffix, sender_label="member " + copy,
                    raw_json={"message": [{"type": "image", "data": {"url": url}}]},
                )
                self.store.attach_media(msg, kind="image")
            archived, _ = self.store.insert_message(10, 4, body=prefix + "[链接] hidden-marker without evidence")
            self.store.attach_media(archived, kind="image", state="failed")
        unknown = self.ask("get", qq_group_id="10", qq_message_id="4")["message"]
        self.assertEqual(unknown["body"], prefix + "[媒体]")
        results = self.ask("search", query="synthetic caption")["results"]
        self.assertEqual(len(results), 4)
        for result in results:
            detail = self.ask("get", archive_id=result["archive_id"])["message"]
            for info in (result, detail):
                self.assertTrue(info["body"].startswith(prefix))
                if info["qq_message_id"] != "4":
                    self.assertTrue(info["body"].endswith(suffix))
                for hidden in ("hidden-marker", "mode=visible", "media.example.invalid"):
                    self.assertNotIn(hidden, json.dumps(info))
        self.assertEqual(self.ask("search", query="hidden-marker")["results"], [])

    def test_get_legacy_original_missing_with_long_status_history(self):
        retired = self.message(1)
        structured = self.message(2)
        marked = self.message(3)
        unrelated = self.message(4, body="引用\nlegacy_original_missing\nTG 图片未发送 legacy_original_missing")
        retired_job = self.store.enqueue("send_media", {"photo": FIXTURE_LINK}, message_id=retired["id"])
        self.store._retire_legacy_media()
        evidence = self.store.db.execute("SELECT state, last_error FROM outbox WHERE id=?", (retired_job,))
        self.assertEqual(evidence.fetchone()[:], ("dead", "legacy_original_missing"))
        self.store.add_image_status(marked["id"], "TG 图片未发送 legacy_original_missing")
        for row, kind, error in (
            (structured, "send_media", "legacy_original_missing"),
            (unrelated, "send_anchor", "legacy_original_missing"),
            (unrelated, "send_media", "original_missing"),
        ):
            job = self.store.enqueue(kind, {}, message_id=row["id"])
            claimed, = self.store.claim(0, 1)
            self.assertTrue(self.store.dead(job, error, owner=claimed["owner"]))
        expected_status = ((retired, True), (structured, True), (marked, True), (unrelated, False))
        for row, expected in expected_status:
            for _ in range(40):
                self.store.add_image_status(row["id"], "图片原件未保存 blocked_locator")
            self.assertNotIn(row["archive_key"], self.store.get_message(row["id"])["search_text"][-512:])
            with self.subTest(qq_id=row["qq_message_id"]):
                result = self.ask("get", archive_id=row["archive_key"])["message"]
                self.assertIs(result["legacy_original_missing"], expected)
                self.assertEqual(result["body"], row["body"])

    def test_get_uses_confirmed_linked_mappings_only(self):
        route = self.store.set_route(10, -1001, topic_map={"live": 4, "history": 8})
        self.store.route_ids[10] = route
        row_id, _ = self.store.insert_message(10, -15, body="原文\n第二行", sender_id=123, sender_label="昵称",
                                              route_id=route, raw_json={"locator": "hidden-locator"})
        msg = self.ask("get", qq_group_id="10", qq_message_id="-15")["message"]
        self.assertEqual((msg["body"], msg["sender_label"], msg["telegram_anchor"], msg["telegram_mappings"]),
                         ("原文\n第二行", "昵称", None, []))
        for relation, chat, tg_id, topic, simulated, mapped in (
            ("anchor", -1001, 40, 4, False, True),
            ("part", -1001, 41, 4, True, True),
            ("part", -2001, 42, 4, False, True),
            ("part", -1001, 43, 8, False, True),
            ("part", -1001, 45, 4, False, True),
            ("media", -1001, 44, 4, False, False),
        ):
            job = self.store.enqueue(f"send_{relation}", {}, message_id=row_id)
            claimed, = self.store.claim(0, 1)
            self.store.ack(job, owner=claimed["owner"], simulated=simulated)
            self.store.set_msg_map(10, -15, chat, tg_id, topic, relation=relation, outbox_id=job if mapped else None)
        msg = self.ask("get", archive_id=msg["archive_id"])["message"]
        self.assertEqual(msg["telegram_anchor"], {"tg_chat_id": "-1001", "tg_message_id": "40",
                                                   "tg_topic_id": "4", "relation": "anchor"})
        self.assertEqual([m["tg_message_id"] for m in msg["telegram_mappings"]], ["40", "45"])
        self.assertNotIn("hidden-locator", json.dumps(msg))

    def test_failed_legacy_missing_traversal_cross_message_and_tampered_files(self):
        row, other = self.message(), self.message(2)
        digest = hashlib.sha256(b"contents").hexdigest()
        relative = f"media/sha256/{digest[:2]}/{digest}"
        path = self.root / relative
        path.parent.mkdir(parents=True, mode=0o700)
        media = self.store.attach_media(row["id"], kind="image", state="stored", relative_path=relative,
                                        bytes=8, sha256=digest, mime="image/png", original_name="sample.png")
        failed = self.store.attach_media(row["id"], kind="image", state="failed", reason="legacy_original_missing",
                                         original_name="https://example.invalid/?secret=hidden")
        selector = {"archive_id": row["archive_key"]}
        msg = self.ask("get", **selector)["message"]
        self.assertEqual([m["state"] for m in msg["media"]], ["stored", "failed"])
        self.assertNotIn("example.invalid", json.dumps(msg))
        result = self.ask("file", **selector, media_id=str(failed))
        self.assertEqual((result["state"], result["reason"], result["path"]),
                         ("failed", "legacy_original_missing", None))
        result = self.ask("file", **selector, media_id=str(media))
        self.assertEqual((result["state"], result["reason"], result["path"]), ("unavailable", "original_missing", None))
        path.write_bytes(b"tampered")
        self.assertEqual(self.ask("file", **selector, media_id=str(media))["reason"], "original_corrupt")
        path.write_bytes(b"contents")
        self.assertEqual(self.ask("file", **selector, media_id=str(media))["path"], str(path))
        request = {"version": 1, "op": "file", **selector, "media_id": str(media), "fetch": True}
        reply, data = self.reader.submit(request, os.geteuid() + 1).result(10)
        with data:
            self.assertEqual(data.read(), b"contents")
        self.assertIsNone(reply["path"])
        self.assertEqual(reply["transfer_bytes"], 8)
        with self.assertRaisesRegex(QueryError, "not_found"):
            self.ask("file", archive_id=other["archive_key"], media_id=str(media))
        alias = path.with_name("target")
        path.rename(alias)
        path.symlink_to(alias)
        self.assertIsNone(self.ask("file", **selector, media_id=str(media))["path"])
        path.unlink()
        alias.rename(path)
        self.store.db.execute("UPDATE media SET relative_path=? WHERE id=?", (relative + "\x00/../other", media))
        self.assertEqual(self.ask("file", **selector, media_id=str(media))["reason"], "invalid_object_path")
        self.store.db.execute("UPDATE media SET relative_path=? WHERE id=?", (relative, media))
        moved = path.parent.with_name("other")
        path.parent.rename(moved)
        path.parent.symlink_to(moved, target_is_directory=True)
        self.assertIsNone(self.ask("file", **selector, media_id=str(media))["path"])
        self.store.db.execute("UPDATE media SET relative_path='../elsewhere' WHERE id=?", (media,))
        result = self.ask("file", **selector, media_id=str(media))
        self.assertEqual((result["path"], result["reason"]), (None, "invalid_object_path"))

    def test_file_detects_state_change_during_verification(self):
        row = self.message()
        content = b"synthetic original"
        digest = hashlib.sha256(content).hexdigest()
        relative = f"media/sha256/{digest[:2]}/{digest}"
        path = self.root / relative
        path.parent.mkdir(parents=True, mode=0o700)
        path.write_bytes(content)
        media = self.store.attach_media(row["id"], kind="image", state="stored", relative_path=relative,
                                        bytes=len(content), sha256=digest)
        verified, resume = threading.Event(), threading.Event()
        verify = self.reader._verify

        def pause(*args):
            data = verify(*args)
            verified.set()
            if not resume.wait(5):
                raise AssertionError("writer did not finish")
            return data

        with patch.object(self.reader, "_verify", pause):
            request = dict(version=1, op="file", archive_id=row["archive_key"], media_id=str(media), fetch=True)
            future = self.reader.submit(request, os.geteuid())
            try:
                self.assertTrue(verified.wait(5))
                self.store.update_image(media, state="failed", reason="original_missing")
            finally:
                resume.set()
            result, data = future.result(5)
        self.assertIsNone(data)
        self.assertEqual((result["state"], result["reason"], result["path"]),
                         ("unavailable", "original_changed", None))


class ArchivePeerTest(unittest.TestCase):
    def test_peer_credentials_fail_closed(self):
        with self.assertRaisesRegex(QueryError, "unauthorized_peer"):
            check_peer(None, {os.geteuid()})
        with patch("archive_query.socket.socket") as fake:
            fake.return_value.getsockopt.return_value = b"invalid"
            with self.assertRaisesRegex(QueryError, "unauthorized_peer"):
                check_peer(fake.return_value, {os.geteuid()})
        sock = Mock()
        uid = os.geteuid()
        sock.getsockopt.return_value = PEERCRED.pack(42, uid, 0)
        self.assertEqual(check_peer(sock, {uid}), uid)
        with self.assertRaisesRegex(QueryError, "unauthorized_peer"):
            check_peer(sock, {uid + 1})


class ArchiveProtocolTest(unittest.IsolatedAsyncioTestCase):
    async def exchange(self, archive, allowed, frame):
        reader = Mock(readline=AsyncMock(return_value=frame))
        writer = Mock(drain=AsyncMock())
        writer.get_extra_info.return_value.getsockopt.return_value = PEERCRED.pack(42, os.geteuid(), 0)
        writer.transport.get_write_buffer_size.return_value = 0
        await _reply(archive, allowed, reader, writer)
        writer.close.assert_called_once()
        return json.loads(writer.write.call_args.args[0])

    async def test_rejects_unapproved_peers_and_invalid_frames(self):
        uid = os.geteuid()
        request = b'{"version":1,"op":"search"}\n'
        self.assertEqual(await self.exchange(None, {uid + 1}, request), {"error": "unauthorized_peer"})
        for invalid in (b'{"version":1,"op":"search","op":"file"}\n', b'["search"]\n', b"x" * 8193 + b"\n"):
            with self.subTest(frame=invalid[:30]):
                self.assertEqual(await self.exchange(None, {uid}, invalid), {"error": "invalid_request"})

    def test_client_only_publishes_new_verified_bytes(self):
        content = b"synthetic archive bytes"
        digest = hashlib.sha256(content).hexdigest()
        reply = {"state": "available", "sha256": digest, "transfer_bytes": len(content), "path": None}
        with tempfile.TemporaryDirectory() as tmp:
            folder = Path(tmp)
            target = folder / "output"
            for wrong in (content[:5], b"x" * len(content)):
                with self.assertRaisesRegex(QueryError, "invalid_response"):
                    _output_file(io.BytesIO(wrong), target, reply)
                self.assertEqual(list(folder.iterdir()), [])
            _output_file(io.BytesIO(content), target, reply)
            with self.assertRaisesRegex(QueryError, "output_exists"):
                _output_file(io.BytesIO(content), target, reply)
            self.assertEqual(list(folder.iterdir()), [target])
            self.assertEqual(target.read_bytes(), content)
            self.assertEqual(target.stat().st_mode & 0o777, 0o600)


class ArchiveSocketTest(unittest.TestCase):
    def test_standalone_cli_socket_lifecycle_and_status(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "archive"
            endpoint = Path(tmp) / "socket"
            endpoint.mkdir(mode=0o700)
            sock = endpoint / "query.sock"
            with socket.socket(socket.AF_UNIX) as stale:
                stale.bind(str(sock))
            with closing(Storage.open(root)) as store:
                row, _ = store.insert_message(10, 20, body="离线查询")
                content = b"retained original"
                digest = hashlib.sha256(content).hexdigest()
                relative = f"media/sha256/{digest[:2]}/{digest}"
                path = root / relative
                path.parent.mkdir(parents=True, mode=0o700)
                path.write_bytes(content)
                media = store.attach_media(row, kind="image", state="stored", relative_path=relative,
                                           bytes=len(content), sha256=digest)
                archive_id = store.get_message(row)["archive_key"]
            common = [sys.executable, "-B", str(SCRIPT), "--socket", str(sock)]
            serve = [*common, "serve", "--archive-root", str(root)]
            with subprocess.Popen(serve, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as server:
                try:
                    def invoke(*args, client_options=()):
                        return subprocess.run([*common, *client_options, *args], capture_output=True, timeout=10)

                    deadline = time.monotonic() + 5
                    while True:
                        found = invoke("search", "离线")
                        if found.returncode == 0 or server.poll() is not None or time.monotonic() >= deadline:
                            break
                        time.sleep(.05)
                    self.assertEqual(found.returncode, 0, found.stderr)
                    self.assertEqual(sock.stat().st_mode & 0o777, 0o600)
                    self.assertEqual(json.loads(found.stdout)["results"][0]["archive_id"], archive_id)
                    self.assertEqual(invoke("get", "--archive-id", archive_id).returncode, 0)
                    self.assertEqual(invoke("get", "--archive-id", "0" * 32).returncode, 3)
                    self.assertEqual(invoke("get", "--archive-id", archive_id[:8]).returncode, 2)
                    self.assertEqual(invoke("search", "离线", client_options=("--server-uid", str(os.geteuid() + 1))).returncode, 4)
                    result = invoke("file", "--archive-id", archive_id, "--media-id", str(media))
                    self.assertEqual(json.loads(result.stdout)["path"], str(path))
                    failure = invoke("file", "--archive-id", archive_id, "--media-id", str(media + 1))
                    self.assertEqual(failure.returncode, 3)
                    self.assertIsNone(json.loads(failure.stdout)["path"])
                    dest = Path(tmp) / "download"
                    fetched = invoke("file", "--archive-id", archive_id, "--media-id", str(media), "--output", str(dest))
                    self.assertEqual(fetched.returncode, 0, fetched.stderr)
                    self.assertEqual(dest.read_bytes(), content)
                    self.assertEqual(dest.stat().st_mode & 0o777, 0o600)
                    self.assertEqual(invoke("file", "--archive-id", archive_id, "--media-id", str(media),
                                            "--output", str(dest)).returncode, 6)
                    second = subprocess.run(serve, capture_output=True, timeout=10)
                    self.assertNotEqual(second.returncode, 0)
                    with socket.socket(socket.AF_UNIX) as client:
                        client.settimeout(3)
                        client.connect(str(sock))
                        client.sendall(b'{"version":1,"op":"claim"}\n')
                        self.assertIn(b'"invalid_request"', client.recv(4096))
                finally:
                    if server.poll() is None:
                        server.terminate()
                    server.communicate(timeout=10)
            self.assertFalse(sock.exists())
            sock.write_text("do not replace")
            failed = subprocess.run(serve, capture_output=True, timeout=10)
            self.assertNotEqual(failed.returncode, 0)
            self.assertEqual(sock.read_text(), "do not replace")


if __name__ == "__main__":
    unittest.main()
