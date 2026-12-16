#!/usr/bin/env python3
"""http_classifier.py: 通过 Anthropic Messages HTTP API 直连执行轻量单轮意图与会话路由分类（免冷启动 claude CLI）。"""

from __future__ import annotations

import json
import threading
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable


def _build_classifier_request_body(model_name: str, prompt: str, *, enable_thinking: bool) -> dict[str, Any]:
    body: dict[str, Any] = {
        "model": model_name,
        "max_tokens": 1280 if enable_thinking else 320,
        "messages": [{"role": "user", "content": prompt}],
    }
    if enable_thinking:
        body["thinking"] = {"type": "enabled", "budget_tokens": 1024}
    return body


def _model_requires_thinking(model_name: str) -> bool:
    lower = (model_name or "").lower()
    return "glm-flash" in lower


def run_http_light_classifier(
    prompt: str,
    *,
    tag: str,
    base_url: str,
    auth_token: str,
    backend_name: str,
    candidates: list[str],
    timeout_sec: int = 25,
    should_cancel: Callable[[], bool] | None = None,
    cancel_exc_cls: type[BaseException] = RuntimeError,
    log_fn: Callable[[str], None] | None = None,
) -> tuple[bool, str | None]:
    """直连 `/v1/messages` 执行无工具轻量分类。

    返回 `(handled, result_text)`：
    - 若 `base_url` 或 `auth_token` 缺失，返回 `(False, None)` 供上层平滑回退 CLI；
    - 一旦发起 HTTP 调用，返回 `(True, text_or_none)`。
    """
    clean_url = (base_url or "").strip().rstrip("/")
    clean_tok = (auth_token or "").strip()
    if not clean_url or not clean_tok or not candidates:
        return False, None

    host = urllib.parse.urlparse(clean_url).hostname or ""
    handlers = [urllib.request.ProxyHandler({})] if host in ("127.0.0.1", "localhost") else []
    opener = urllib.request.build_opener(*handlers)
    endpoint = f"{clean_url}/v1/messages"

    def _log(msg: str) -> None:
        if log_fn is not None:
            log_fn(msg)

    def _call_once(model_name: str) -> tuple[bool, str | None, str]:
        enable_thinking = _model_requires_thinking(model_name)
        for attempt_thinking in ([enable_thinking] if enable_thinking else [False, True]):
            if should_cancel is not None and should_cancel():
                raise cancel_exc_cls("任务已取消")
            body = _build_classifier_request_body(model_name, prompt, enable_thinking=attempt_thinking)
            req = urllib.request.Request(
                endpoint,
                data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
                headers={
                    "content-type": "application/json",
                    "anthropic-version": "2023-06-01",
                    "x-api-key": clean_tok,
                    "authorization": f"Bearer {clean_tok}",
                },
            )
            box: dict[str, Any] = {}

            def _worker() -> None:
                try:
                    with opener.open(req, timeout=max(3, int(timeout_sec))) as resp:
                        box["raw"] = resp.read().decode("utf-8", errors="replace")
                except urllib.error.HTTPError as http_err:
                    try:
                        err_body = http_err.read().decode("utf-8", errors="replace")[:260]
                    except Exception:
                        err_body = ""
                    box["http_code"] = http_err.code
                    box["err"] = f"HTTP {http_err.code}: {err_body or http_err.reason}"
                except Exception as exc:
                    box["err"] = str(exc)[:220]

            th = threading.Thread(target=_worker, name="http-light-clf", daemon=True)
            th.start()
            while th.is_alive():
                if should_cancel is not None and should_cancel():
                    raise cancel_exc_cls("任务已取消")
                th.join(timeout=0.05)
            if should_cancel is not None and should_cancel():
                raise cancel_exc_cls("任务已取消")

            if "err" in box:
                err_str = str(box["err"])
                if not attempt_thinking and box.get("http_code") == 400 and "thinking" in err_str.lower():
                    continue
                _log(f"{tag}_HTTP_ERR backend={backend_name} model={model_name} {err_str}")
                return False, None, err_str

            try:
                payload = json.loads(str(box.get("raw") or "{}"))
            except Exception as parse_exc:
                err_str = f"json_decode_err={parse_exc}"
                _log(f"{tag}_HTTP_ERR backend={backend_name} model={model_name} {err_str}")
                return False, None, err_str

            if payload.get("type") == "error" or payload.get("error"):
                err_str = f"api_error={str(payload.get('error'))[:200]}"
                _log(f"{tag}_HTTP_ERR backend={backend_name} model={model_name} {err_str}")
                return False, None, err_str

            text = "".join(
                str(c.get("text") or "")
                for c in (payload.get("content") or [])
                if isinstance(c, dict) and c.get("type") == "text"
            ).strip()
            return True, text, ""

        return False, None, "classifier_attempts_exhausted"

    for idx, model_name in enumerate(candidates):
        if should_cancel is not None and should_cancel():
            raise cancel_exc_cls("任务已取消")
        ok, res_text, err_reason = _call_once(model_name)
        if ok:
            return True, res_text
        if idx + 1 < len(candidates):
            _log(f"MODEL_FALLBACK stage=classifier from={model_name} to={candidates[idx + 1]} reason={err_reason[:120]}")

    return True, None
