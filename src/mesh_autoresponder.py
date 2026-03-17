"""
Pathbot
"""
from __future__ import annotations

import asyncio
import argparse
import json
import logging
import os
import signal
import sqlite3
from contextlib import suppress
from dataclasses import dataclass
from typing import Any, Callable, Optional

from meshcore import EventType, MeshCore


@dataclass
class MeshConfig:
    serial_port: Optional[str] = None
    default_channel: Optional[int] = None
    listen_channel_name: Optional[str] = None
    tcp_host: Optional[str] = None
    tcp_port: Optional[int] = None
    db_path: str = "mesh_messages.db"


class MeshAutoResponder:
    def __init__(self, config: MeshConfig):
        self.config = config
        self.mesh: Optional[MeshCore] = None
        self._stop_event = asyncio.Event()
        self._subscriptions: list[Any] = []
        self._debug_task: Optional[asyncio.Task] = None
        self._poll_task: Optional[asyncio.Task] = None
        self._last_path: Optional[str] = None
        self._db: Optional[sqlite3.Connection] = None
        self._db_lock = asyncio.Lock()
        self._last_pubkey: Optional[str] = None
        self._listen_channel_idx: Optional[int] = None
        self._reconnect_lock = asyncio.Lock()
        self._next_reconnect_delay = 2.0

    async def start(self) -> None:
        self.mesh = await self._connect_meshcore()
        if self.mesh is None:
            raise RuntimeError("Failed to connect to MeshCore companion.")

        await self._resolve_listen_channel_idx()

        self._init_db()
        self._subscribe()
        if hasattr(self.mesh, "start_auto_message_fetching"):
            await self.mesh.start_auto_message_fetching()
        logging.info("MeshCore companion connected over %s", self._connection_label())
        self._debug_task = asyncio.create_task(self._periodic_debug())
        self._poll_task = asyncio.create_task(self._poll_messages())

    async def run_until_stopped(self) -> None:
        await self._stop_event.wait()

    def request_stop(self) -> None:
        self._stop_event.set()

    async def fetch_channels(self) -> list[tuple[int, str]]:
        """Query channel slots from the companion and return (idx, name) pairs."""
        if self.mesh is None:
            raise RuntimeError("MeshCore not connected")

        info = await self.mesh.commands.send_device_query()
        if getattr(info, "type", None) == EventType.ERROR:
            reason = getattr(info, "payload", {}).get("reason") if getattr(info, "payload", None) else None
            raise RuntimeError(f"failed to query device info: {reason}")

        payload = getattr(info, "payload", {}) or {}
        max_channels = int(payload.get("max_channels", 0) or 0)
        channels: list[tuple[int, str]] = []

        for idx in range(max_channels):
            evt = await self.mesh.commands.get_channel(idx)
            if getattr(evt, "type", None) == EventType.ERROR:
                continue
            ch_payload = getattr(evt, "payload", {}) or {}
            name = (ch_payload.get("channel_name") or "").strip()
            if name:
                channels.append((idx, name))

        return channels

    async def _resolve_listen_channel_idx(self) -> None:
        if self.mesh is None:
            raise RuntimeError("MeshCore not connected")
        if not self.config.listen_channel_name:
            raise RuntimeError("listen_channel_name is not set")

        target = _canonical_channel_name(self.config.listen_channel_name)
        channels = await self.fetch_channels()

        for idx, name in channels:
            if _canonical_channel_name(name) == target:
                self._listen_channel_idx = idx
                logging.info("resolved listen channel %r to index %s", self.config.listen_channel_name, idx)
                return

        known = ", ".join(f"[{idx}] {name}" for idx, name in channels) or "none"
        raise RuntimeError(f"channel {self.config.listen_channel_name!r} not found; available channels: {known}")

    def _subscribe(self) -> None:
        if self.mesh is None:
            raise RuntimeError("MeshCore instance missing; call start() first")

        # Listen to both channel and direct contact messages to ensure we log and can respond.
        for etype in (EventType.CHANNEL_MSG_RECV, EventType.CONTACT_MSG_RECV):
            self._subscriptions.append(self.mesh.subscribe(etype, self._handle_message))

        # Capture RX_LOG_DATA to decode flood path.
        self._subscriptions.append(self.mesh.subscribe(EventType.RX_LOG_DATA, self._handle_rx_log))

        # Optional full event logging for diagnostics.
        if os.getenv("PATHBOT_DEBUG_ALL_EVENTS", "").strip().lower() in {"1", "true", "yes", "on"}:
            self._subscriptions.append(
                self.mesh.subscribe(
                    None,
                    lambda evt: (
                        logging.info(
                            "event %s payload=%s attrs=%s", evt.type, getattr(evt, "payload", None), getattr(evt, "attributes", None)
                        )
                        if evt.type != EventType.NO_MORE_MSGS
                        else None
                    ),
                )
            )

    async def close(self) -> None:
        with suppress(Exception):
            for sub in self._subscriptions:
                self.mesh.unsubscribe(sub)  # type: ignore[arg-type]
        if self.mesh is not None:
            if hasattr(self.mesh, "stop_auto_message_fetching"):
                with suppress(Exception):
                    await self.mesh.stop_auto_message_fetching()
            with suppress(Exception):
                await self.mesh.disconnect()
        if self._debug_task:
            self._debug_task.cancel()
            with suppress(Exception):
                await self._debug_task
        if self._poll_task:
            self._poll_task.cancel()
            with suppress(Exception):
                await self._poll_task
        if self._db:
            with suppress(Exception):
                self._db.close()
        logging.info("MeshCore companion disconnected")

    async def _handle_message(self, event: Any) -> None:
        evt_type = getattr(event, "type", None)
        sender = _first_present(event, ["sender", "sender_id", "from_id", "src", "pubkey_prefix"])
        if sender is None and self._last_pubkey:
            sender = self._last_pubkey
        channel = _first_present(event, ["channel", "channel_id", "chan", "channel_idx"])
        text = _extract_text(event)
        sender_name, message_body = _split_sender_and_body(text)

        logging.info(
            "recv type=%s channel=%s from=%s text=%r payload=%s",
            evt_type,
            channel,
            sender,
            text,
            getattr(event, "payload", None),
        )
        
        if channel != self._listen_channel_idx:
            logging.info(
                "ignored message from channel %s (listening on channel index %s name=%r)",
                channel,
                self._listen_channel_idx,
                self.config.listen_channel_name,
            )
            return

        if _is_path_request(message_body):
            target_channel = channel if channel is not None else self.config.default_channel
            if target_channel is None:
                logging.warning("Cannot reply with path because channel is unknown and no default_channel is set")
                return
            await self._reply_path(target_channel, sender_name)

        await self._log_to_db(evt_type, sender, channel, text, getattr(event, "payload", None))

    async def _reply_path(self, channel: Any, sender_name: Optional[str] = None) -> None:
        if self.mesh is None:
            logging.error("MeshCore not connected; cannot send path reply")
            return
        prefix = _format_reply_prefix(sender_name)
        body = f"path: {self._last_path}" if self._last_path else "path: unknown"
        msg = f"{prefix}{body}"
        await self.mesh.commands.send_chan_msg(channel, msg)
        logging.info("sent path reply to channel=%s msg=%s", channel, msg)

    async def _connect_meshcore(self) -> Optional[MeshCore]:
        """Connect via TCP if configured, otherwise serial."""
        if self.config.tcp_host and self.config.tcp_port:
            logging.info("Connecting to MeshCore over TCP %s:%s", self.config.tcp_host, self.config.tcp_port)
            mc = await MeshCore.create_tcp(self.config.tcp_host, self.config.tcp_port)
            if mc is None:
                logging.error("TCP connection failed")
            return mc

        if not self.config.serial_port:
            raise RuntimeError("Missing serial port; set MESHCORE_SERIAL_PORT or MESHCORE_PORT, or configure TCP host/port.")

        logging.info("Connecting to MeshCore over serial %s", self.config.serial_port)
        return await MeshCore.create_serial(self.config.serial_port)

    def _connection_label(self) -> str:
        if self.config.tcp_host and self.config.tcp_port:
            return f"tcp {self.config.tcp_host}:{self.config.tcp_port}"
        if self.config.serial_port:
            return f"serial {self.config.serial_port}"
        return "unknown"

    async def _handle_rx_log(self, event: Any) -> None:
        payload_hex = None
        if hasattr(event, "payload") and isinstance(event.payload, dict):
            payload_hex = event.payload.get("payload") or event.payload.get("raw_hex")
        raw_hex = _first_present(event, ["raw_hex"])
        hex_src = payload_hex or raw_hex

        channel = _first_present(event, ["channel", "channel_id", "chan", "channel_idx"])

        if not hex_src or not isinstance(hex_src, str):
            return
        try:
            data = bytes.fromhex(hex_src)
        except ValueError:
            logging.debug("RX_LOG_DATA had non-hex payload: %s", hex_src)
            return
        if len(data) < 2:
            return
        path_len = data[1]
        if len(data) < 2 + path_len:
            logging.debug("RX_LOG_DATA path_len %s exceeds payload size %s", path_len, len(data))
            return
        path_bytes = data[2 : 2 + path_len]
        if not path_bytes:
            return
        self._last_path = _normalize_path("→".join(f"{b:02X}" for b in path_bytes))
        logging.info("updated path from RX_LOG_DATA: %s", self._last_path)

        sender = _first_present(event, ["pubkey_prefix", "sender", "sender_id", "from_id", "src"])
        if sender:
            self._last_pubkey = str(sender)
        if channel == self._listen_channel_idx:
            await self._log_to_db(EventType.RX_LOG_DATA, sender, None, None, getattr(event, "payload", None))

    async def _periodic_debug(self) -> None:
        while not self._stop_event.is_set():
            logging.debug("waiting for mesh events...")
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=10)
            except asyncio.TimeoutError:
                continue

    async def _poll_messages(self) -> None:
        while not self._stop_event.is_set():
            if self.mesh is None:
                await self._reconnect_meshcore()
                await asyncio.sleep(0.5)
                continue
            try:
                evt = await self.mesh.commands.get_msg(timeout=5)
                evt_type = getattr(evt, "type", None)
                if evt_type == EventType.ERROR:
                    reason = getattr(evt, "reason", None) or getattr(evt, "payload", {}).get("reason") if hasattr(evt, "payload") else None
                    logging.warning("get_msg returned ERROR reason=%s; reconnecting", reason)
                    await self._reconnect_meshcore()
                    continue
                if evt_type != EventType.NO_MORE_MSGS:
                    logging.info(
                        "get_msg result: %s payload=%s attrs=%s",
                        evt_type,
                        getattr(evt, "payload", None),
                        getattr(evt, "attributes", None),
                    )
            except asyncio.TimeoutError:
                pass
            except Exception as exc:
                logging.warning("get_msg failed: %s; reconnecting", exc)
                await self._reconnect_meshcore()
                await asyncio.sleep(0.5)

    async def _reconnect_meshcore(self) -> None:
        if self._stop_event.is_set():
            logging.debug("Reconnect aborted due to stop event")
            return
        if self._reconnect_lock.locked():
            return

        async with self._reconnect_lock:
            if self._stop_event.is_set():
                logging.debug("Reconnect aborted due to stop event")
                return

            if self.mesh is not None:
                with suppress(Exception):
                    for sub in self._subscriptions:
                        self.mesh.unsubscribe(sub)  # type: ignore[arg-type]
                self._subscriptions.clear()
                if hasattr(self.mesh, "stop_auto_message_fetching"):
                    with suppress(Exception):
                        await self.mesh.stop_auto_message_fetching()
                with suppress(Exception):
                    await self.mesh.disconnect()
                self.mesh = None

            delay = self._next_reconnect_delay
            logging.info("reconnect attempt in %.1fs", delay)
            await asyncio.sleep(delay)

            self.mesh = await self._connect_meshcore()
            if self.mesh is None:
                self._next_reconnect_delay = min(self._next_reconnect_delay * 2.0, 60.0)
                logging.error("Reconnection attempt failed; retry backoff now %.1fs", self._next_reconnect_delay)
                return

            try:
                await self._resolve_listen_channel_idx()
            except Exception as exc:
                logging.error("Reconnection channel resolution failed: %s", exc)
                with suppress(Exception):
                    await self.mesh.disconnect()
                self.mesh = None
                self._next_reconnect_delay = min(self._next_reconnect_delay * 2.0, 60.0)
                return

            self._next_reconnect_delay = 2.0
            self._subscribe()
            if hasattr(self.mesh, "start_auto_message_fetching"):
                with suppress(Exception):
                    await self.mesh.start_auto_message_fetching()
            logging.info("Reconnected to MeshCore over %s", self._connection_label())

    def _init_db(self) -> None:
        try:
            self._db = sqlite3.connect(self.config.db_path, check_same_thread=False, timeout=5.0)
            self._db.execute(
                """
                CREATE TABLE IF NOT EXISTS messages (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ts TEXT NOT NULL,
                    event_type TEXT,
                    sender TEXT,
                    channel INTEGER,
                    text TEXT,
                    payload TEXT,
                    path TEXT
                )
                """
            )
            self._db.commit()
        except Exception as exc:
            logging.error("Failed to initialize sqlite database at %s: %s", self.config.db_path, exc)
            self._db = None

    def _log_to_db_sync(self, event_type: Any, sender: Any, channel: Any, text: Any, payload_json: Optional[str], path: Optional[str]) -> None:
        if self._db is None:
            return
        event_type_value = event_type.name if hasattr(event_type, "name") else str(event_type)
        self._db.execute(
            "INSERT INTO messages (ts, event_type, sender, channel, text, payload, path) VALUES (datetime('now'), ?, ?, ?, ?, ?, ?)",
            (event_type_value, str(sender) if sender is not None else None, channel, text, payload_json, path),
        )
        self._db.commit()

    async def _log_to_db(self, event_type: Any, sender: Any, channel: Any, text: Any, payload: Any) -> None:
        if not self._db:
            return
        try:
            payload_json = json.dumps(payload, default=str) if payload is not None else None
            path = self._last_path
            async with self._db_lock:
                await asyncio.to_thread(self._log_to_db_sync, event_type, sender, channel, text, payload_json, path)
        except Exception as exc:
            logging.warning("Failed to log to db: %s", exc)


def _first_present(obj: Any, attrs: list[str]) -> Any:
    payload = getattr(obj, "payload", None)
    for attr in attrs:
        if hasattr(obj, attr):
            return getattr(obj, attr)
        if isinstance(obj, dict) and attr in obj:
            return obj[attr]
        if isinstance(payload, dict) and attr in payload:
            return payload[attr]
    return None


def _extract_text(event: Any) -> Optional[str]:
    candidates: list[Callable[[Any], Optional[str]]] = [
        lambda e: getattr(e, "text", None),
        lambda e: getattr(e, "payload", None).get("text") if getattr(e, "payload", None) else None,
        lambda e: getattr(e, "body", None),
        lambda e: e.get("text") if isinstance(e, dict) else None,
        lambda e: e.get("payload", {}).get("text") if isinstance(e, dict) else None,
        lambda e: e.get("msg", {}).get("text") if isinstance(e, dict) else None,
        lambda e: getattr(e, "payload", {}).get("msg", {}).get("text") if getattr(e, "payload", None) else None,
    ]
    for fn in candidates:
        value = fn(event)
        if value:
            return value
    return None


def _split_sender_and_body(text: Optional[str]) -> tuple[Optional[str], Optional[str]]:
    if not text:
        return None, None
    sender_name, separator, body = text.partition(":")
    if not separator:
        stripped = text.strip()
        return (stripped or None), stripped or None
    clean_sender = sender_name.strip() or None
    clean_body = body.strip() or None
    return clean_sender, clean_body


def _format_reply_prefix(sender_name: Optional[str]) -> str:
    if not sender_name:
        return ""
    return f"@[{sender_name}] "


def _normalize_path(path: Optional[str]) -> Optional[str]:
    if not path:
        return path
    hops = [hop.strip().upper() for hop in path.split("→") if hop.strip()]
    if not hops:
        return None
    if hops[-1] != "52":
        hops.append("52")
    return "→".join(hops)


def _is_path_request(text: Optional[str]) -> bool:
    if not text:
        return False
    normalized = text.strip().lower()
    return normalized in {"pathbot", "@pathbot"}


def _install_signal_handlers(stop: Callable[[], None]) -> None:
    loop = asyncio.get_running_loop()
    for sig in (getattr(signal, "SIGINT", None), getattr(signal, "SIGTERM", None)):
        if sig is None:
            continue
        with suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop)


def _valid_port(value: str) -> int:
    try:
        port = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid port value: {value}") from exc
    if not (1 <= port <= 65535):
        raise argparse.ArgumentTypeError(f"port must be between 1 and 65535, got {port}")
    return port


def _valid_host(value: str) -> str:
    host = value.strip()
    if not host:
        raise argparse.ArgumentTypeError("host cannot be empty")
    return host


def _canonical_channel_name(value: str) -> str:
    return value.strip().lstrip("#").lower()


async def main() -> None:
    logging.basicConfig(level=logging.DEBUG, format="%(asctime)s [%(levelname)s] %(message)s")
    root_logger = logging.getLogger()
    root_logger.setLevel(logging.DEBUG)
    if not root_logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
        handler.setLevel(logging.DEBUG)
        root_logger.addHandler(handler)
    else:
        for handler in root_logger.handlers:
            handler.setLevel(logging.DEBUG)
    logging.getLogger("meshcore").setLevel(logging.DEBUG)

    parser = argparse.ArgumentParser(
        description="MeshCore auto-responder daemon that replies with path telemetry when triggered."
    )
    parser.add_argument(
        "--port",
        type=str,
        help="Serial port (e.g. COM4). Overrides MESHCORE_SERIAL_PORT env var.",
        default=os.getenv("MESHCORE_SERIAL_PORT") or os.getenv("MESHCORE_PORT"),
    )
    parser.add_argument(
        "--host",
        type=_valid_host,
        help="TCP host (e.g. 192.168.1.123). Overrides MESHCORE_TCP_HOST env var.",
        default=os.getenv("MESHCORE_TCP_HOST") or os.getenv("MESHCORE_HOST"),
    )
    parser.add_argument(
        "--tcp-port",
        type=_valid_port,
        help="TCP port (default 5000). Overrides MESHCORE_TCP_PORT env var.",
        default=_valid_port(os.getenv("MESHCORE_TCP_PORT") or os.getenv("MESHCORE_PORT_TCP") or os.getenv("MESHCORE_TCP") or "5000"),
    )
    parser.add_argument(
        "--channel",
        type=int,
        help="Default channel for replies (if not specified in event).",
        default=int(os.getenv("MESHCORE_DEFAULT_CHANNEL")) if os.getenv("MESHCORE_DEFAULT_CHANNEL") else None,
    )
    parser.add_argument(
        "--channel-name",
        type=str,
        help="Channel name to listen on (example: #test). Required unless --list-channels is used.",
        default=os.getenv("MESHCORE_CHANNEL_NAME"),
    )
    parser.add_argument(
        "--db",
        type=str,
        help="Path to SQLite database for logging messages.",
        default=os.getenv("MESHCORE_DB_PATH") or "mesh_messages.db",
    )
    parser.add_argument(
        "--list-channels",
        action="store_true",
        help="Print configured channels from the companion and exit.",
    )
    args = parser.parse_args()

    if not args.list_channels and not args.channel_name:
        parser.error("--channel-name is required unless --list-channels is used")

    serial_port = args.port
    tcp_host = args.host
    tcp_port = args.tcp_port
    default_channel = args.channel
    listen_channel_name = args.channel_name
    db_path = args.db

    responder = MeshAutoResponder(
        MeshConfig(
            serial_port=serial_port,
            default_channel=default_channel,
            listen_channel_name=listen_channel_name,
            tcp_host=tcp_host,
            tcp_port=tcp_port,
            db_path=db_path,
        )
    )

    if args.list_channels:
        mc: Optional[MeshCore] = None
        try:
            mc = await responder._connect_meshcore()
            if mc is None:
                logging.error("Failed to connect to MeshCore companion")
                return
            responder.mesh = mc
            channels = await responder.fetch_channels()
            if not channels:
                print("No configured channels found (or none readable).")
                return
            print("Configured channels:")
            for idx, name in channels:
                print(f"[{idx}] {name}")
            return
        finally:
            if mc is not None:
                with suppress(Exception):
                    await mc.disconnect()

    _install_signal_handlers(responder.request_stop)

    try:
        await responder.start()
        if responder.mesh is not None:
            try:
                evt = await responder.mesh.commands.get_msg(timeout=5)
                if getattr(evt, "type", None) != EventType.NO_MORE_MSGS:
                    logging.info(
                        "initial get_msg result: %s payload=%s attrs=%s",
                        getattr(evt, "type", None),
                        getattr(evt, "payload", None),
                        getattr(evt, "attributes", None),
                    )
            except Exception as exc:
                logging.warning("initial get_msg failed: %s", exc)
        await responder.run_until_stopped()
    except KeyboardInterrupt:
        responder.request_stop()
    finally:
        await responder.close()


if __name__ == "__main__":
    asyncio.run(main())
