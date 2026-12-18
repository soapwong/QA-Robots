"""通用 Webhook IMAdapter 参考实现（可作为接入飞书、企业微信、Slack 等平台的模板）。

入站：启动轻量 HTTP POST 接收端点（默认 `/webhook/im`），将 JSON payload 解析为 IncomingEvent；
出站：将回复文本通过 HTTP POST 发送到 `im.webhook.reply_url`。
"""

from __future__ import annotations

import hmac
import http.server
import json
import os
import queue
import threading
import urllib.error
import urllib.request
from typing import Any, Callable, Iterator

from .base import IMAdapter, IMAdapterError, IncomingEvent, ReplyTarget, SendResult, StreamSpec


class WebhookAdapter(IMAdapter):
    """通用 HTTP Webhook IM 适配器。"""

    name = "webhook"

    def __init__(self, cfg: dict[str, Any] | None = None) -> None:
        self._cfg = dict(cfg or {})
        im_cfg = dict(self._cfg.get("im") or {}) if isinstance(self._cfg.get("im"), dict) else {}
        wh_cfg = dict(im_cfg.get("webhook") or {}) if isinstance(im_cfg.get("webhook"), dict) else {}
        self.listen_host = str(wh_cfg.get("listen_host") or "127.0.0.1")
        self.listen_port = int(wh_cfg.get("listen_port") or 8765)
        self.reply_url = str(wh_cfg.get("reply_url") or "").strip()
        self.bearer_token_env = str(wh_cfg.get("bearer_token_env") or "WEBHOOK_BEARER_TOKEN").strip()
        self._queue: queue.Queue[IncomingEvent] = queue.Queue()

    def build_stream_specs(self, cfg: dict[str, Any]) -> list[StreamSpec]:
        im_cfg = dict(cfg.get("im") or {}) if isinstance(cfg.get("im"), dict) else {}
        wh_cfg = dict(im_cfg.get("webhook") or {}) if isinstance(im_cfg.get("webhook"), dict) else {}
        host = str(wh_cfg.get("listen_host") or self.listen_host)
        port = int(wh_cfg.get("listen_port") or self.listen_port)
        return [StreamSpec(tag="webhook#0", metadata={"host": host, "port": port})]

    @staticmethod
    def parse_payload(payload: dict[str, Any]) -> IncomingEvent:
        return IncomingEvent(
            event_id=str(payload.get("event_id") or payload.get("id") or "").strip(),
            message_id=str(payload.get("message_id") or "").strip(),
            conversation_id=str(payload.get("conversation_id") or payload.get("chat_id") or "").strip(),
            is_direct=bool(payload.get("is_direct", False)),
            sender_id=str(payload.get("sender_id") or "").strip(),
            sender_user_id=str(payload.get("sender_user_id") or "").strip(),
            sender_name=str(payload.get("sender_name") or payload.get("sender") or "用户").strip(),
            content=str(payload.get("content") or payload.get("text") or ""),
            quoted_content=str(payload.get("quoted_content") or ""),
            quoted_message_id=str(payload.get("quoted_message_id") or ""),
            raw=dict(payload),
        )

    def push_event(self, payload: dict[str, Any]) -> IncomingEvent:
        ev = self.parse_payload(payload)
        self._queue.put(ev)
        return ev

    def iter_events(
        self,
        spec: StreamSpec,
        stop_event: threading.Event,
        *,
        log_fn: Callable[[str], None],
    ) -> Iterator[IncomingEvent]:
        host = str(spec.metadata.get("host") or self.listen_host)
        port = int(spec.metadata.get("port") or self.listen_port)
        adapter = self

        class _Handler(http.server.BaseHTTPRequestHandler):
            def _send_json(self, status: int, payload: dict[str, Any]) -> None:
                resp = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(resp)))
                self.end_headers()
                self.wfile.write(resp)

            def do_POST(self) -> None:  # noqa: N802
                expected_tok = (os.environ.get(adapter.bearer_token_env) or "").strip()
                if expected_tok:
                    auth_header = (self.headers.get("Authorization") or "").strip()
                    scheme, _, provided_tok = auth_header.partition(" ")
                    if scheme.lower() != "bearer" or not hmac.compare_digest(provided_tok.strip(), expected_tok):
                        self._send_json(401, {"ok": False, "error": "Unauthorized"})
                        return
                length = int(self.headers.get("Content-Length") or "0")
                body = self.rfile.read(max(0, min(length, 1024 * 1024)))
                try:
                    data = json.loads(body.decode("utf-8"))
                    if not isinstance(data, dict):
                        raise ValueError("JSON body must be an object")
                    adapter.push_event(data)
                    self._send_json(200, {"ok": True})
                except Exception as exc:
                    self._send_json(400, {"ok": False, "error": str(exc)})

            def log_message(self, format: str, *args: Any) -> None:
                return

        server = http.server.ThreadingHTTPServer((host, port), _Handler)
        server.timeout = 0.5
        log_fn(f"WEBHOOK_LISTEN http://{host}:{port}/webhook/im")

        def _serve() -> None:
            while not stop_event.is_set():
                server.handle_request()
            server.server_close()

        th = threading.Thread(target=_serve, name="webhook-im-server", daemon=True)
        th.start()

        while not stop_event.is_set():
            try:
                ev = self._queue.get(timeout=0.3)
                yield ev
            except queue.Empty:
                continue

    def send_text(
        self,
        target: ReplyTarget,
        content: str,
        *,
        kind: str = "reply",
    ) -> SendResult:
        if not self.reply_url:
            raise IMAdapterError("webhook 适配器未配置 im.webhook.reply_url")
        body = {
            "conversation_id": target.conversation_id,
            "is_direct": target.is_direct,
            "sender_id": target.sender_id,
            "ref_msg_id": target.ref_msg_id,
            "kind": kind,
            "content": content,
        }
        headers = {"Content-Type": "application/json"}
        tok = (os.environ.get(self.bearer_token_env) or "").strip()
        if tok:
            headers["Authorization"] = f"Bearer {tok}"
        req = urllib.request.Request(
            self.reply_url,
            data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
            headers=headers,
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
                raw = resp.read().decode("utf-8", errors="replace")
                obj = json.loads(raw) if raw.strip().startswith("{") else {}
                return SendResult(message_id=str(obj.get("message_id") or ""))
        except urllib.error.HTTPError as err:
            raise IMAdapterError(f"Webhook 发送失败 HTTP {err.code}") from err
        except Exception as exc:
            raise IMAdapterError(f"Webhook 发送失败: {exc}") from exc
