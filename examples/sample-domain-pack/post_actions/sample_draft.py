"""示例 PostActionPlugin：答后生成人工确认草稿（只落盘待确认内容，绝不自动提交写操作）。"""

from __future__ import annotations

import re

from bridge.hooks import PostActionContext, PostActionPlugin, PostActionResult

SYNC_HINT_RE = re.compile(r"建议执行补偿操作[：:]\s*(.+)")


class SampleDraftPostAction(PostActionPlugin):
    name = "sample_draft"

    def match(self, question: str, reply: str, ctx: PostActionContext) -> dict | None:
        m = SYNC_HINT_RE.search(reply or "")
        if not m:
            return None
        return {"suggested_action": m.group(1).strip()[:160]}

    def run(self, match_payload: dict, ctx: PostActionContext) -> PostActionResult:
        action_text = str(match_payload.get("suggested_action") or "")
        return PostActionResult(
            action_name=self.name,
            status="prefilled",
            targets_label=action_text,
            title="示例人工确认草稿",
            copy_payload=action_text,
            notice_text="\n\n---\n**处理进度**：已记录人工确认草稿（只读沙箱不会自动提交写操作）。",
        )


PLUGIN = SampleDraftPostAction()
