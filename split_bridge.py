"""Split collection and delivery, with opt-in Telegram → QQ."""
from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal
import sqlite3
from contextlib import closing, suppress
from functools import partial
from pathlib import Path
from urllib.parse import urlsplit

import aiohttp

import backfill
import delivery_ipc
import egress_ops
import forward_card
import qq_content
import qq_media
import reverse
import reverse_ipc
import tg_egress
from archive_relations import FORWARD_EXPAND
from bridge import QQ_IMAGE_FETCH, Bridge, Config, OneBot, Telegram, setup_logging
from receive_health import ReceiveHealth
from storage import Storage

LOG = logging.getLogger("split_bridge")


async def receive(cfg: Config) -> None:
    with closing(Storage.open(cfg.storage["root"])) as store:
        bridge = Bridge(cfg, store)
        bridge.recover_orphaned_anchors()
        async with (aiohttp.ClientSession() as session,
                    qq_media.image_session(cfg.media["trusted_origins"],
                                           timeout_seconds=cfg.media["download_timeout_seconds"]) as media_session,
                    forward_card.avatar_session() as avatar_session):
            bridge.media_session = media_session
            bridge.avatar_session = avatar_session
            onebot = OneBot(cfg, session)
            bridge.onebot = onebot
            health = ReceiveHealth(store)
            history = backfill.Backfill(bridge, onebot)
            qq_delivery = reverse.ReverseDelivery(bridge, onebot)
            ops = egress_ops.Operations(bridge, onebot, qq_delivery=qq_delivery)
            async with (asyncio.TaskGroup() as workers, delivery_ipc.listen(bridge, workers),
                        history.listen(workers), ops.listen(workers), reverse_ipc.listen(qq_delivery, workers)):
                workers.create_task(onebot.run(partial(health.on_event, bridge), on_disconnect=health.mark_gap))
                workers.create_task(health.watch())
                workers.create_task(history.run())
                workers.create_task(bridge.watch_egress())
                workers.create_task(bridge._work_outbox(bridge._fetch_ready, bridge._fetch_next,
                                                         kinds=(QQ_IMAGE_FETCH,)))
                if bridge.forward_settings["expand_forwards"]:
                    workers.create_task(bridge._work_outbox(bridge._forward_ready, bridge._forward_next,
                                                             kinds=(FORWARD_EXPAND,)))
                for group in qq_delivery.groups:
                    workers.create_task(qq_delivery.run(group))
                await asyncio.Future()


async def send(cfg: Config) -> None:
    bridge = Bridge(cfg)
    root = Path(cfg.storage["root"]).resolve()
    async with aiohttp.ClientSession() as session, asyncio.TaskGroup() as workers:
        bridge.tg = Telegram(cfg, session)
        for group in bridge._outbox_ready:
            workers.create_task(delivery_ipc.deliver_route(bridge, root, group))
        if reverse.enabled_routes(cfg):
            workers.create_task(reverse_ipc.run(bridge.tg, root))


async def run_until_signal(operation) -> None:
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    runner = asyncio.create_task(operation)
    signal_wait = asyncio.create_task(stop.wait())
    try:
        await asyncio.wait((runner, signal_wait), return_when=asyncio.FIRST_COMPLETED)
    finally:
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.remove_signal_handler(sig)
        signal_wait.cancel()
        runner.cancel()
        with suppress(asyncio.CancelledError):
            await signal_wait
        with suppress(asyncio.CancelledError):
            await runner


def valid_url(value, schemes: tuple[str, ...], *, telegram: bool = False) -> bool:
    if not isinstance(value, str) or not value or any(ch.isspace() or ord(ch) < 32 for ch in value):
        return False
    try:
        url = urlsplit(value)
        _ = url.port
        if url.scheme not in schemes or not url.hostname:
            return False
        if telegram:
            return (not url.username and url.password is None and not url.query and not url.fragment
                    and (url.scheme == "https" or url.hostname in ("127.0.0.1", "::1")))
        return True
    except ValueError:
        return False


def config_problem(cfg: Config, *, is_sender: bool) -> str | None:
    if type(cfg.dry_run) is not bool:
        return "dry_run 必须是布尔值"
    if not cfg.qq_routes:
        return "拆分模式至少需要一条启用的路由"
    if problem := reverse.settings_problem(cfg):
        return problem
    if not valid_url(cfg.qq_ws_url, ("ws", "wss")):
        return "qq_ws_url 必须是 ws:// 或 wss:// 地址"
    if not valid_url(cfg.tg_api_base, ("http", "https"), telegram=True):
        return "tg_api_base 必须使用 HTTPS，回环测试地址可用 HTTP；不得附加凭据、查询或片段"
    if type(cfg.max_text) is not int or not 200 <= cfg.max_text <= 4096:
        return "max_text 必须是 200 到 4096 的整数"
    if type(cfg.bot_uin) is not int or cfg.bot_uin < 0:
        return "bot_uin 必须是非负整数"
    if not isinstance(cfg.id_prefix, str) or not isinstance(cfg.display_timezone, str):
        return "id_prefix 和 display_timezone 必须是字符串"
    if type(cfg.hashtag_sender) is not bool or type(cfg.hashtag_group) is not bool:
        return "hashtag_sender 和 hashtag_group 必须是布尔值"
    if problem := qq_media.settings_problem(cfg.media, cfg.storage):
        return problem
    if problem := qq_content.settings_problem(cfg.archive):
        return problem
    if problem := tg_egress.settings_problem(cfg):
        return problem
    if is_sender and not cfg.dry_run:
        bot = tg_egress.token_bot_id(cfg.tg_token)
        if bot is None:
            return "正式发送器需要包含数字机器人 ID 的 Telegram 令牌"
        if cfg.tg_bot_id not in (0, bot):
            return "tg_bot_id 与 Telegram 令牌中的机器人 ID 不符"
    return None if is_sender else backfill.settings_problem(cfg.archive)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("role", choices=("receive", "send"))
    parser.add_argument("config", type=Path)
    args = parser.parse_args(argv)
    setup_logging()
    is_sender = args.role == "send"
    try:
        cfg = Config.load(args.config, load_tg_token=is_sender, split_mode=True)
        problem = config_problem(cfg, is_sender=is_sender)
    except (ValueError, TypeError, OSError) as exc:
        LOG.error("配置错误（%s）", type(exc).__name__)
        return 2
    if problem:
        LOG.error("配置错误：%s", problem)
        return 2
    try:
        asyncio.run(run_until_signal(send(cfg) if is_sender else receive(cfg)))
    except (RuntimeError, ValueError, OSError, sqlite3.Error, ExceptionGroup) as exc:
        LOG.error("%s 进程异常退出（%s）", args.role, type(exc).__name__)
        return 1
    return 0


if __name__ == "__main__":
    os.umask(0o077)
    raise SystemExit(main())
