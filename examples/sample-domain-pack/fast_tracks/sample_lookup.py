"""示例 FastTrackPlugin：识别标准工单/订单编号格式并直接返回查询结果（绕过完整 LLM 推理）。"""

from __future__ import annotations

import re

from bridge.hooks import FastTrackContext, FastTrackPlugin, FastTrackResult

TICKET_ID_RE = re.compile(r"\b(ORD-\d{5,12})\b")


class SampleOrderLookupPlugin(FastTrackPlugin):
    name = "sample_order_lookup"

    def match(self, question: str, ctx: FastTrackContext) -> bool:
        q = (question or "").strip()
        return bool(TICKET_ID_RE.search(q) and ("状态" in q or "查" in q))

    def execute(self, question: str, ctx: FastTrackContext) -> FastTrackResult | None:
        m = TICKET_ID_RE.search(question or "")
        if not m:
            return None
        order_no = m.group(1)
        # 实际场景中可调用 ctx.tools_dir / "sqlq" 或内部只读 API
        return FastTrackResult(
            kind=self.name,
            reply=f"[示例直通车] 已定位订单 `{order_no}`：当前为示例响应（可在自定义 Domain Pack 中替换为真实 `sqlq` 查询）。",
            meta={"order_no": order_no},
        )


PLUGIN = SampleOrderLookupPlugin()
