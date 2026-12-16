"""QABot 插件化扩展点（FastTrack 直通车 + PostAction 受控动作）。"""

from .fast_track import FastTrackContext, FastTrackPlugin, FastTrackRegistry, FastTrackResult
from .post_action import (
    AsyncPostActionQueue,
    PostActionContext,
    PostActionLedger,
    PostActionPlugin,
    PostActionRegistry,
    PostActionResult,
    run_controlled_script,
)

__all__ = [
    "AsyncPostActionQueue",
    "FastTrackContext",
    "FastTrackPlugin",
    "FastTrackRegistry",
    "FastTrackResult",
    "PostActionContext",
    "PostActionLedger",
    "PostActionPlugin",
    "PostActionRegistry",
    "PostActionResult",
    "run_controlled_script",
]
