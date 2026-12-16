"""Domain Pack 配置加载器：将业务范围描述、分类提示词示例与边界提示词外置化。"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

DEFAULT_DIRECT_PERSONAL_RULES: tuple[str, ...] = (
    "纯生活闲聊、吃饭/下班/天气/表情包/感谢/收到/好的等客套回应；",
    "谈论机器人自身、人际事务、会议安排、奖项/活动通知等（即使包含业务产品名词，只要不是请求助手查询、分析或解答业务/技术问题，也算 PERSONAL）；",
    "包含未加问题说明的裸外部链接（如未附带具体报错或提问诉求的普通文档/工单链接）；",
    "对历史回复或功能的随口评价、表扬、吐槽或确认（如“挺准的”“真快”“确实有问题”“知道了”）；",
    "发送给对方本人处理的日常协作消息（如“你那边看一下”“我先发给你”“验证码/密码是 xxx”）；",
    "与已接入业务域无关的通用编程题、通用运维教程、生活常识或写代码/改配置/代发消息请求（若明显是在问助手，归为 BUSINESS 让主流程简短拒答）。",
)

DEFAULT_BUSINESS_EXAMPLES: tuple[str, ...] = (
    "- “用户 10001 在系统里看不到已分配的权限，麻烦查一下原因” -> {\"category\": \"BUSINESS\"}",
    "- “订单号 20260101001 回调报错了，帮我看看源码和日志” -> {\"category\": \"BUSINESS\"}",
)

DEFAULT_PERSONAL_EXAMPLES: tuple[str, ...] = (
    "- “下午 3 点在会议室开迭代复盘会，大家记得带电脑” -> {\"category\": \"PERSONAL\"}",
    "- “今晚吃什么” -> {\"category\": \"PERSONAL\"}",
    "- “好的，收到” -> {\"category\": \"PERSONAL\"}",
    "- “挺好用的” -> {\"category\": \"PERSONAL\"}",
)


@dataclass(frozen=True)
class DomainConfig:
    """业务领域配置快照。"""

    domain_dir: Path | None = None
    scope_description: str = "已接入的业务系统与代码仓库"
    out_of_scope_description: str = (
        "与已接入业务系统无关的通用编程题/通用运维教程、未接入系统的业务查询，"
        "以及直接要求助手改代码、写库、改配置或代发消息的请求"
    )
    direct_personal_rules: tuple[str, ...] = DEFAULT_DIRECT_PERSONAL_RULES
    business_examples: tuple[str, ...] = DEFAULT_BUSINESS_EXAMPLES
    personal_examples: tuple[str, ...] = DEFAULT_PERSONAL_EXAMPLES
    verifier_scope_hint: str = (
        "仅围绕 bot-workspace/repos/、kb/、skills/ 与已授权只读数据库做事实核查；"
        "若原问题明显超出支持范围或要求写操作，且草稿已明确拒答，直接判定 PASS。"
    )
    complete_question_cues: tuple[str, ...] = (
        "报错",
        "异常",
        "失败",
        "为什么",
        "怎么",
        "如何",
        "查一下",
        "查下",
        "帮我查",
        "搜不到",
        "无权限",
    )
    extra: dict[str, Any] = field(default_factory=dict)

    def render_direct_personal_rules(self, *, numbered: bool = False, include_recent_human_hint: bool = False) -> str:
        lines: list[str] = []
        for idx, rule in enumerate(self.direct_personal_rules, start=1):
            prefix = f"  {idx}. " if numbered else "  - "
            lines.append(f"{prefix}{rule}")
        if include_recent_human_hint:
            prefix = f"  {len(self.direct_personal_rules) + 1}. " if numbered else "  - "
            lines.append(
                f"{prefix}注意区分“向助手提问”与“跟对方本人对话”：若近期聊天记录显示号主本人正在直接参与讨论，短句回应或确认通常是回复对方本人而非向助手提问。"
            )
        return "\n".join(lines)


def resolve_domain_dir(cfg: dict[str, Any] | None = None, *, bot_root: Path | None = None) -> Path | None:
    raw = (os.environ.get("QABOT_DOMAIN_DIR") or "").strip()
    if not raw and isinstance(cfg, dict):
        raw = str(cfg.get("domain_dir") or "").strip()
    if not raw:
        return None
    p = Path(raw).expanduser()
    if not p.is_absolute() and bot_root is not None:
        p = (bot_root / p).resolve()
    else:
        p = p.resolve()
    return p if p.exists() else None


def load_domain_config(cfg: dict[str, Any] | None = None, *, bot_root: Path | None = None) -> DomainConfig:
    domain_dir = resolve_domain_dir(cfg, bot_root=bot_root)
    if domain_dir is None:
        return DomainConfig()
    domain_json = domain_dir / "domain.json"
    if not domain_json.is_file():
        return DomainConfig(domain_dir=domain_dir)
    try:
        raw = json.loads(domain_json.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return DomainConfig(domain_dir=domain_dir)
    except Exception:
        return DomainConfig(domain_dir=domain_dir)

    def _tuple_of_str(key: str, default: tuple[str, ...]) -> tuple[str, ...]:
        val = raw.get(key)
        if isinstance(val, list) and val:
            cleaned = tuple(str(x).strip() for x in val if str(x).strip())
            if cleaned:
                return cleaned
        return default

    return DomainConfig(
        domain_dir=domain_dir,
        scope_description=str(raw.get("scope_description") or DomainConfig.scope_description).strip(),
        out_of_scope_description=str(raw.get("out_of_scope_description") or DomainConfig.out_of_scope_description).strip(),
        direct_personal_rules=_tuple_of_str("direct_personal_rules", DEFAULT_DIRECT_PERSONAL_RULES),
        business_examples=_tuple_of_str("business_examples", DEFAULT_BUSINESS_EXAMPLES),
        personal_examples=_tuple_of_str("personal_examples", DEFAULT_PERSONAL_EXAMPLES),
        verifier_scope_hint=str(raw.get("verifier_scope_hint") or DomainConfig.verifier_scope_hint).strip(),
        complete_question_cues=_tuple_of_str("complete_question_cues", DomainConfig.complete_question_cues),
        extra=dict(raw),
    )
