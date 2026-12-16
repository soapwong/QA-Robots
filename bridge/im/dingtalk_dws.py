"""基于钉钉开放平台 CLI (`dws`) 的 IMAdapter 实现。"""

from __future__ import annotations

import datetime as dt
import json
import os
import re
import shutil
import subprocess
import threading
import time
from pathlib import Path
from typing import Any, Callable, Iterator

from .base import ChatMessage, IMAdapter, IMAdapterError, IncomingEvent, ReplyTarget, SendResult, StreamSpec

RECONNECT_DELAYS = (2, 5, 10, 30, 60)

IMAGE_PLACEHOLDER_RE = re.compile(
    r"\[图片消息\]\(mediaId=([^)\s]+)\)(?:\s*注意：如需下载使用\s*dws chat message download-media\s*命令下载)?"
)


def extract_json_obj(text: str) -> dict[str, Any] | None:
    s = (text or "").strip()
    if not s:
        return None
    idx = s.find("{")
    if idx == -1:
        return None
    try:
        obj = json.loads(s[idx:])
        return obj if isinstance(obj, dict) else None
    except Exception:
        return None


def parse_dws_create_time(raw_ts: Any, now: float | None = None) -> float:
    """将 dws 消息时间字符串或数字时间戳解析为 unix 秒，无法解析返回 0.0。"""
    if isinstance(raw_ts, (int, float)):
        val = float(raw_ts)
        return val / 1000.0 if val > 1e12 else (val if val > 1e9 else 0.0)
    text = str(raw_ts or "").strip()
    if not text:
        return 0.0
    if text.isdigit():
        val = float(text)
        return val / 1000.0 if val > 1e12 else (val if val > 1e9 else 0.0)
    try:
        iso_text = text.replace("Z", "+00:00")
        return dt.datetime.fromisoformat(iso_text).timestamp()
    except ValueError:
        pass
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y/%m/%d %H:%M:%S"):
        try:
            return dt.datetime.strptime(text, fmt).timestamp()
        except ValueError:
            continue
    m_hms = re.match(r"^(\d{1,2}):(\d{2})(?::(\d{2}))?$", text)
    if m_hms:
        ref_now = time.time() if now is None else float(now)
        ref_dt = dt.datetime.fromtimestamp(ref_now)
        hh, mm, ss = int(m_hms.group(1)), int(m_hms.group(2)), int(m_hms.group(3) or 0)
        try:
            cand = ref_dt.replace(hour=hh, minute=mm, second=ss, microsecond=0).timestamp()
            if cand > ref_now + 3600:
                cand -= 86400
            return cand
        except ValueError:
            return 0.0
    return 0.0


def parse_recent_dws_messages(
    raw_messages: list[Any],
    *,
    exclude_msg_ids: set[str] | None = None,
    ack_text: str = "",
    bot_name: str = "QABot",
    limit: int = 10,
    is_direct: bool = False,
    conversation_id: str = "",
    peer_sender_ids: set[str] | None = None,
    peer_sender_name: str = "",
    sent_store: Any = None,
    now: float | None = None,
) -> list[ChatMessage]:
    """从 dws 倒序消息列表中提取当前提问之前的最近 N 条有效消息，转为时间正序与角色标注。"""
    if not isinstance(raw_messages, list) or limit <= 0:
        return []
    exclude_ids = {m.strip() for m in (exclude_msg_ids or set()) if isinstance(m, str) and m.strip()}
    ack_clean = (ack_text or "").strip()

    start_idx = 0
    if exclude_ids:
        matched_indices: list[int] = []
        for i, item in enumerate(raw_messages):
            if not isinstance(item, dict):
                continue
            mid = str(item.get("messageId") or item.get("message_id") or "").strip()
            if mid in exclude_ids:
                matched_indices.append(i)
        if matched_indices:
            start_idx = max(matched_indices) + 1

    clean_peer_ids = {s.strip() for s in (peer_sender_ids or set()) if isinstance(s, str) and s.strip()}
    clean_peer_name = (peer_sender_name or "").strip()

    collected_desc: list[ChatMessage] = []
    for item in raw_messages[start_idx:]:
        if not isinstance(item, dict):
            continue
        mid = str(item.get("messageId") or item.get("message_id") or "").strip()
        if mid and mid in exclude_ids:
            continue
        raw_text = str(item.get("text") or item.get("content") or "").strip()
        if not raw_text or raw_text == "消息已撤回":
            continue
        if ack_clean and (raw_text == ack_clean or raw_text.endswith(f" {ack_clean}") or raw_text.endswith(f"\n{ack_clean}")):
            continue
        sender = str(item.get("sender") or item.get("senderId") or "用户").strip()
        sender_id = str(item.get("senderId") or item.get("sender_open_dingtalk_id") or "").strip()
        create_time = str(item.get("createTime") or item.get("create_time") or "").strip()
        ai_flag = str(item.get("messageAiSendFlag") or item.get("message_ai_send_flag") or "").strip()
        ts_sec = parse_dws_create_time(item.get("createTime") or item.get("create_time"), now=now)

        role = "peer"
        if is_direct and (clean_peer_ids or clean_peer_name):
            is_peer = (
                (sender_id and sender_id in clean_peer_ids)
                or (not sender_id and clean_peer_name and sender == clean_peer_name)
                or (clean_peer_ids and not sender_id and clean_peer_name and sender == clean_peer_name)
            )
            if not is_peer:
                if sent_store is not None and sent_store.is_bot_message(
                    conversation_id,
                    message_id=mid,
                    create_time_ts=ts_sec,
                    content=raw_text,
                ):
                    role = "bot"
                elif ai_flag:
                    role = "owner_tool"
                else:
                    role = "owner_human"
        elif sent_store is not None and mid and sent_store.has_message_id(mid):
            role = "bot"

        clipped_text = raw_text[:500] + ("..." if len(raw_text) > 500 else "")
        collected_desc.append(
            ChatMessage(
                message_id=mid,
                time_str=create_time,
                timestamp=ts_sec,
                sender=sender,
                sender_id=sender_id,
                role=role,
                text=clipped_text,
                extra={"ai_send_flag": ai_flag},
            )
        )
        if len(collected_desc) >= limit:
            break

    collected_desc.reverse()
    return collected_desc


class DingTalkDwsAdapter(IMAdapter):
    """基于钉钉 `dws` CLI 的适配器（支持群聊、单聊、多 profile、引用回复、文件附件、图片下载）。"""

    name = "dingtalk_dws"

    def __init__(self, cfg: dict[str, Any] | None = None) -> None:
        self._cfg = dict(cfg or {})
        self._im_cfg = dict(self._cfg.get("im") or {}) if isinstance(self._cfg.get("im"), dict) else {}

    def _dws_bin(self) -> str:
        raw = str(self._im_cfg.get("dws_bin") or os.environ.get("DWS_BIN") or "").strip()
        if raw:
            return raw
        return shutil.which("dws") or "dws"

    def _default_profile(self, cfg: dict[str, Any] | None = None) -> str:
        c = cfg if cfg is not None else self._cfg
        im = c.get("im") if isinstance(c.get("im"), dict) else {}
        return str(im.get("default_profile") or c.get("dws_profile") or os.environ.get("DWS_PROFILE") or "").strip()

    def _group_profiles(self, cfg: dict[str, Any] | None = None) -> dict[str, str]:
        c = cfg if cfg is not None else self._cfg
        im = c.get("im") if isinstance(c.get("im"), dict) else {}
        return dict(im.get("group_profiles") or c.get("group_profiles") or {})

    def _direct_user_profiles(self, cfg: dict[str, Any] | None = None) -> dict[str, str]:
        c = cfg if cfg is not None else self._cfg
        im = c.get("im") if isinstance(c.get("im"), dict) else {}
        return dict(im.get("direct_user_profiles") or c.get("direct_user_profiles") or {})

    def resolve_profile(
        self,
        cfg: dict[str, Any],
        *,
        conv_id: str,
        sender_id: str,
        sender_user_id: str,
        is_direct: bool,
    ) -> str:
        default_profile = self._default_profile(cfg)
        if is_direct:
            dm_profiles = self._direct_user_profiles(cfg)
            return str(dm_profiles.get(sender_id) or dm_profiles.get(sender_user_id) or default_profile).strip()
        grp_profiles = self._group_profiles(cfg)
        return str(grp_profiles.get(conv_id) or default_profile).strip()

    def build_stream_specs(self, cfg: dict[str, Any]) -> list[StreamSpec]:
        dws_bin = self._dws_bin()
        default_profile = self._default_profile(cfg)
        groups = list((cfg.get("allowed_groups") or {}).keys())
        group_profiles = self._group_profiles(cfg)
        direct_mode = str(cfg.get("direct_chat_mode") or "off").strip().lower()
        direct_users = list((cfg.get("allowed_direct_users") or {}).keys())
        direct_user_profiles = self._direct_user_profiles(cfg)

        def base_cmd(profile: str) -> list[str]:
            cmd = [dws_bin]
            if profile:
                cmd.extend(["--profile", profile])
            cmd.extend(["event", "consume"])
            return cmd

        commands: list[list[str]] = []
        groups_by_profile: dict[str, list[str]] = {}
        for cid in groups:
            p = str(group_profiles.get(cid) or default_profile).strip()
            groups_by_profile.setdefault(p, []).append(cid)

        for p, cids in groups_by_profile.items():
            if len(cids) == 1:
                commands.append([*base_cmd(p), "user_im_message_receive_group", "--group", cids[0], "--flatten", "-f", "ndjson"])
            else:
                commands.append([*base_cmd(p), "user_im_message_receive_group_all", "--flatten", "-f", "ndjson"])

        if direct_mode == "all":
            profiles_all: list[str] = []
            for cand in [default_profile, *group_profiles.values(), *direct_user_profiles.values()]:
                p = str(cand or "").strip()
                if p and p not in profiles_all:
                    profiles_all.append(p)
            if not profiles_all:
                profiles_all = [""]
            for p in profiles_all:
                commands.append([*base_cmd(p), "user_im_message_receive_o2o_all", "--flatten", "-f", "ndjson"])
        elif direct_mode == "allowlist" and direct_users:
            dm_by_profile: dict[str, list[str]] = {}
            for uid in direct_users:
                p = str(direct_user_profiles.get(uid) or default_profile).strip()
                dm_by_profile.setdefault(p, []).append(str(uid).strip())
            for p, uids in dm_by_profile.items():
                if len(uids) == 1:
                    uid = uids[0]
                    flag = "--user" if uid.isdigit() else "--open-dingtalk-id"
                    commands.append([*base_cmd(p), "user_im_message_receive_o2o", flag, uid, "--flatten", "-f", "ndjson"])
                else:
                    commands.append([*base_cmd(p), "user_im_message_receive_o2o_all", "--flatten", "-f", "ndjson"])

        if not commands:
            raise IMAdapterError("config.json 中至少需要配置一个 allowed_groups 群聊或启用单聊监听")

        return [StreamSpec(tag=f"stream#{i}", command=cmd) for i, cmd in enumerate(commands)]

    @staticmethod
    def parse_raw_event(raw: dict[str, Any]) -> IncomingEvent | None:
        ev_type = str(raw.get("type") or "").strip()
        is_direct = ev_type in ("user_im_message_receive_o2o", "user_im_message_receive_o2o_all")
        is_group = ev_type in ("user_im_message_receive_group", "user_im_message_receive_group_all")
        if not is_direct and not is_group and "conversation_id" not in raw:
            return None

        conv_id = str(raw.get("conversation_id") or "").strip()
        sender_id = str(raw.get("sender_open_dingtalk_id") or "").strip()
        sender_user_id = str(raw.get("sender_user_id") or raw.get("user_id") or "").strip()
        sender_name = str(raw.get("sender") or sender_id or sender_user_id or "未知用户").strip()
        quoted_content = ""
        quoted_msg_id = ""
        quoted_obj = raw.get("quoted_message")
        if isinstance(quoted_obj, dict):
            quoted_content = str(quoted_obj.get("content") or "")
            for qk in ("message_id", "openMessageId", "open_message_id", "messageId"):
                qv = quoted_obj.get(qk)
                if isinstance(qv, str) and qv.strip():
                    quoted_msg_id = qv.strip()
                    break

        return IncomingEvent(
            event_id=str(raw.get("event_id") or "").strip(),
            message_id=str(raw.get("message_id") or "").strip(),
            conversation_id=conv_id,
            is_direct=is_direct,
            sender_id=sender_id,
            sender_user_id=sender_user_id,
            sender_name=sender_name,
            content=str(raw.get("content") or ""),
            quoted_content=quoted_content,
            quoted_message_id=quoted_msg_id,
            raw=dict(raw),
        )

    def iter_events(
        self,
        spec: StreamSpec,
        stop_event: threading.Event,
        *,
        log_fn: Callable[[str], None],
    ) -> Iterator[IncomingEvent]:
        backoff_idx = 0
        tag = spec.tag
        cmd = spec.command
        while not stop_event.is_set():
            proc: subprocess.Popen[str] | None = None
            got_valid_line = False
            rc: int | None = None
            try:
                log_fn(f"STARTING {tag}: {' '.join(cmd)}")
                proc = subprocess.Popen(
                    cmd,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    bufsize=1,
                )

                def _drain_stderr(pipe: Any) -> None:
                    for line in iter(pipe.readline, ""):
                        if stop_event.is_set():
                            break
                        s = line.strip()
                        if s:
                            log_fn(f"[dws-stderr:{tag}] {s}")

                err_thread = threading.Thread(target=_drain_stderr, args=(proc.stderr,), daemon=True)
                err_thread.start()

                def _watch_stop() -> None:
                    stop_event.wait()
                    if proc is not None and proc.poll() is None:
                        try:
                            proc.terminate()
                        except OSError:
                            pass

                stopper = threading.Thread(target=_watch_stop, daemon=True)
                stopper.start()

                assert proc.stdout is not None
                for raw_line in iter(proc.stdout.readline, ""):
                    if stop_event.is_set():
                        break
                    line = raw_line.strip()
                    if not line:
                        continue
                    obj = extract_json_obj(line)
                    if obj is None:
                        log_fn(f"[dws-stdout:{tag}] {line}")
                        continue
                    got_valid_line = True
                    backoff_idx = 0
                    ev_type = str(obj.get("type") or obj.get("event") or "")
                    if ev_type in ("ready", "subscribed") or obj.get("ready") is True:
                        log_fn(f"READY {tag} {json.dumps(obj, ensure_ascii=False)}")
                        continue
                    parsed = self.parse_raw_event(obj)
                    if parsed is not None:
                        yield parsed

                rc = proc.wait(timeout=10) if proc.poll() is None else proc.returncode
                err_thread.join(timeout=2)
            except Exception as exc:
                log_fn(f"STREAM_LOOP_ERR {tag} err={exc!r}")
                if proc is not None and proc.poll() is None:
                    try:
                        proc.terminate()
                    except OSError:
                        pass

            if stop_event.is_set():
                break

            delay = RECONNECT_DELAYS[min(backoff_idx, len(RECONNECT_DELAYS) - 1)]
            if not got_valid_line:
                backoff_idx += 1
            log_fn(f"STREAM_EXITED {tag} rc={rc}, reconnecting in {delay}s...")
            stop_event.wait(delay)

    @staticmethod
    def _extract_sent_message_id(resp: dict[str, Any]) -> str:
        for k in ("openMessageId", "open_message_id", "messageId", "message_id", "msgId"):
            v = resp.get(k)
            if isinstance(v, str) and v.strip():
                return v.strip()
        result = resp.get("result")
        if isinstance(result, dict):
            for k in ("openMessageId", "open_message_id", "messageId", "message_id"):
                v = result.get(k)
                if isinstance(v, str) and v.strip():
                    return v.strip()
        return ""

    @staticmethod
    def _extract_open_task_id(resp: dict[str, Any]) -> str:
        for k in ("openTaskId", "open_task_id", "taskId", "task_id"):
            v = resp.get(k)
            if isinstance(v, str) and v.strip():
                return v.strip()
        result = resp.get("result")
        if isinstance(result, dict):
            for k in ("openTaskId", "open_task_id", "taskId", "task_id"):
                v = result.get(k)
                if isinstance(v, str) and v.strip():
                    return v.strip()
        return ""

    def _resolve_sent_message_id(
        self,
        resp: dict[str, Any] | None,
        *,
        profile: str = "",
        max_attempts: int = 2,
        sleep_sec: float = 0.35,
    ) -> tuple[str, str]:
        if not isinstance(resp, dict):
            return "", ""
        mid = self._extract_sent_message_id(resp)
        task_id_val = self._extract_open_task_id(resp)
        if mid or not task_id_val:
            return mid, task_id_val
        dws_bin = self._dws_bin()
        for attempt in range(max(1, max_attempts)):
            if attempt > 0 and sleep_sec > 0:
                time.sleep(sleep_sec)
            cmd = [dws_bin] + (["--profile", profile] if profile else []) + [
                "chat",
                "message",
                "query-send-status",
                "--open-task-id",
                task_id_val,
                "--format",
                "json",
            ]
            try:
                res = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=5)
                obj = extract_json_obj(res.stdout or "")
                if isinstance(obj, dict):
                    resolved = self._extract_sent_message_id(obj)
                    if resolved:
                        return resolved, task_id_val
            except Exception:
                break
        return "", task_id_val

    def send_text(
        self,
        target: ReplyTarget,
        content: str,
        *,
        kind: str = "reply",
    ) -> SendResult:
        dws_bin = self._dws_bin()
        profile = (target.profile or "").strip()
        cmd = [dws_bin] + (["--profile", profile] if profile else [])
        if target.conversation_id and target.ref_msg_id and target.sender_id:
            cmd.extend([
                "chat",
                "message",
                "reply",
                "--group",
                target.conversation_id,
                "--ref-msg-id",
                target.ref_msg_id,
                "--ref-sender",
                target.sender_id,
                "--content",
                content,
                "--format",
                "json",
            ])
        elif not target.is_direct and target.conversation_id:
            cmd.extend(["chat", "message", "send", "--group", target.conversation_id, "--content", content, "--format", "json"])
        elif target.conversation_id:
            cmd.extend(["chat", "message", "send", "--conversation-id", target.conversation_id, "--content", content, "--format", "json"])
        elif target.sender_id:
            cmd.extend(["chat", "message", "send", "--open-dingtalk-id", target.sender_id, "--content", content, "--format", "json"])
        elif target.sender_user_id:
            cmd.extend(["chat", "message", "send", "--user", target.sender_user_id, "--content", content, "--format", "json"])
        else:
            raise IMAdapterError("缺少可用的目标会话或接收人 ID")

        res = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=30)
        obj = extract_json_obj(res.stdout or "")
        if res.returncode != 0 or (obj and (obj.get("success") is False or obj.get("ok") is False)):
            detail = (obj or {}).get("errorMsg") or (obj or {}).get("error") or res.stderr or res.stdout
            raise IMAdapterError(f"dws 消息发送失败: {str(detail)[:300]}")
        sent_id, task_id_val = self._resolve_sent_message_id(obj, profile=profile)
        return SendResult(message_id=sent_id, async_task_id=task_id_val)

    def send_file(self, target: ReplyTarget, file_path: Path) -> SendResult:
        dws_bin = self._dws_bin()
        profile = (target.profile or "").strip()
        cmd = [dws_bin] + (["--profile", profile] if profile else []) + ["chat", "message", "send"]
        if not target.is_direct and target.conversation_id:
            cmd += ["--group", target.conversation_id]
        elif target.conversation_id:
            cmd += ["--conversation-id", target.conversation_id]
        elif target.sender_id:
            cmd += ["--open-dingtalk-id", target.sender_id]
        elif target.sender_user_id:
            cmd += ["--user", target.sender_user_id]
        else:
            raise IMAdapterError("发送文件缺少目标会话或用户 ID")

        cmd += ["--msg-type", "file", "--file", file_path.name, "--format", "json", "--timeout", "120"]
        res = subprocess.run(
            cmd,
            cwd=str(file_path.parent),
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=180,
        )
        obj = extract_json_obj(res.stdout or "") or {}
        if res.returncode != 0 or obj.get("ok") is False or obj.get("success") is False:
            raise IMAdapterError(str(obj.get("errorMsg") or obj.get("error") or res.stderr or res.stdout)[:300])
        sent_id, task_id_val = self._resolve_sent_message_id(obj, profile=profile)
        return SendResult(message_id=sent_id, async_task_id=task_id_val)

    def fetch_recent_messages(
        self,
        target: ReplyTarget,
        *,
        limit: int = 10,
        exclude_msg_ids: set[str] | None = None,
        ack_text: str = "",
        bot_name: str = "QABot",
        sent_store: Any = None,
        timeout_sec: int = 8,
    ) -> list[ChatMessage]:
        if limit <= 0:
            return []
        conv = (target.conversation_id or "").strip()
        s_oid = (target.sender_id or "").strip()
        s_uid = (target.sender_user_id or "").strip()

        target_args: list[str] = []
        if not target.is_direct:
            if not conv:
                return []
            target_args = ["--group", conv]
        else:
            if conv:
                target_args = ["--conversation-id", conv]
            elif s_oid:
                target_args = ["--open-dingtalk-id", s_oid]
            elif s_uid:
                target_args = ["--user", s_uid]
            else:
                return []

        fetch_size = min(30, max(limit + 8, 15))
        cmd = [self._dws_bin()]
        if target.profile.strip():
            cmd.extend(["--profile", target.profile.strip()])
        cmd.extend([
            "chat",
            "+chat-messages",
            *target_args,
            "--limit",
            str(fetch_size),
            "--no-reactions",
            "--format",
            "json",
        ])
        try:
            res = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=timeout_sec)
            obj = extract_json_obj(res.stdout or "")
            if res.returncode != 0 or not isinstance(obj, dict):
                return []
            raw_list = obj.get("messages")
            if not isinstance(raw_list, list):
                return []
            peer_ids = {s for s in (s_oid, s_uid) if s}
            return parse_recent_dws_messages(
                raw_list,
                exclude_msg_ids=exclude_msg_ids,
                ack_text=ack_text,
                bot_name=bot_name,
                limit=limit,
                is_direct=target.is_direct,
                conversation_id=conv,
                peer_sender_ids=peer_ids,
                peer_sender_name=target.sender_name,
                sent_store=sent_store,
            )
        except Exception:
            return []

    def extract_image_refs(self, text: str) -> list[str]:
        return [m.group(1) for m in IMAGE_PLACEHOLDER_RE.finditer(text or "")]

    def replace_image_refs(self, text: str, render: Callable[[str], str]) -> str:
        return IMAGE_PLACEHOLDER_RE.sub(lambda m: render(m.group(1)), text or "").strip()

    def download_image(self, target: ReplyTarget, media_id: str, dest_dir: Path) -> Path:
        dest_dir.mkdir(parents=True, exist_ok=True)
        cmd = [self._dws_bin()]
        if target.profile.strip():
            cmd.extend(["--profile", target.profile.strip()])
        cmd.extend([
            "chat",
            "message",
            "download-media",
            "--type",
            "mediaId",
            "--resource-id",
            media_id,
            "--message-id",
            target.ref_msg_id,
            "--open-conversation-id",
            target.conversation_id,
            "--output",
            f"{dest_dir}/",
            "--format",
            "json",
        ])
        res = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=30)
        files = [p for p in dest_dir.iterdir() if p.is_file()]
        if res.returncode != 0 or not files:
            raise IMAdapterError(f"图片下载失败 exit={res.returncode} {(res.stderr or res.stdout or '')[:200]}")
        return files[0]

    def fetch_channel_messages_for_date(
        self,
        channel_id: str,
        target_date: str,
        *,
        profile: str = "",
        timeout_sec: int = 120,
    ) -> dict[str, Any]:
        day_obj = dt.date.fromisoformat(target_date)
        start_str = f"{day_obj.isoformat()} 00:00:00"
        end_str = f"{(day_obj + dt.timedelta(days=1)).isoformat()} 00:00:00"
        eff_profile = (profile or self._default_profile()).strip()

        cmd = [self._dws_bin()]
        if eff_profile:
            cmd.extend(["--profile", eff_profile])
        cmd.extend([
            "chat",
            "+chat-messages",
            "--conversation-id",
            channel_id.strip(),
            "--start",
            start_str,
            "--end",
            end_str,
            "--page-all",
            "--no-reactions",
            "--format",
            "json",
        ])
        res = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=timeout_sec)
        if res.returncode != 0:
            err_detail = (res.stderr or res.stdout or "").strip()[:300]
            raise IMAdapterError(f"dws 拉取群消息失败 (exit={res.returncode}): {err_detail}")
        try:
            payload = json.loads(res.stdout)
        except json.JSONDecodeError as exc:
            raise IMAdapterError(f"dws 返回非 JSON 输出: {exc}") from exc
        if isinstance(payload, dict) and payload.get("error"):
            raise IMAdapterError(f"dws 接口报错: {payload['error']}")
        messages = payload.get("messages")
        if not isinstance(messages, list):
            raise IMAdapterError("dws 返回缺少 messages 数组")
        complete = bool(payload.get("complete", False))
        has_more = bool(payload.get("hasMore", False))
        if not complete and has_more:
            raise IMAdapterError(
                f"dws 分页未拉全 (complete={complete}, hasMore={has_more}, stopReason={payload.get('stopReason')})"
            )
        return {
            "messages": messages,
            "complete": complete,
            "has_more": has_more,
            "pages_fetched": int(payload.get("pagesFetched") or 1),
            "stop_reason": str(payload.get("stopReason") or ""),
        }
