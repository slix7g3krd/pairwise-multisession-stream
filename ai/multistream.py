"""多会话并发生成竞争：流式按会话隔离、限流按错误可见、停止按会话定位、
草稿按会话独立、状态按增量合并、重放按序号去重。

核心模型：
- 每个会话（session）拥有独立的流通道、草稿、生成状态与序号游标。
- 事件携带 (session_id, seq)，跨会话互不干扰；重放时按 seq 去重。
- 限流拒绝以显式错误事件落到对应会话，界面可据此退出「生成中」。
- 停止请求按 session_id 定位，只中断目标会话。
"""

from __future__ import annotations

import copy
import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


# ---------------------------------------------------------------------------
# 领域模型
# ---------------------------------------------------------------------------

@dataclass
class StreamEvent:
    """一条流式事件。seq 在会话内单调递增，用于增量合并与重放去重。"""

    session_id: str
    seq: int
    kind: str  # "delta" | "done" | "error" | "stopped"
    text: str = ""
    error: Optional[str] = None


@dataclass
class SessionState:
    """单会话的完整状态：通道、草稿、生成状态、已应用的序号。"""

    session_id: str
    draft: str = ""
    generating: bool = False
    stopped: bool = False
    error: Optional[str] = None
    content: str = ""
    applied_seqs: set = field(default_factory=set)
    next_seq: int = 0
    events: List[StreamEvent] = field(default_factory=list)

    def emit(self, kind: str, text: str = "", error: Optional[str] = None) -> StreamEvent:
        ev = StreamEvent(self.session_id, self.next_seq, kind, text, error)
        self.next_seq += 1
        self.events.append(ev)
        return ev


class MultiStreamHub:
    """按会话隔离的多路流式生成中枢。"""

    def __init__(self, rate_limit: int = 1):
        # rate_limit：同一账号允许并发的生成数；超限即拒绝并回报错误。
        self.rate_limit = rate_limit
        self.sessions: Dict[str, SessionState] = {}

    # -- 会话管理 ----------------------------------------------------------

    def open_session(self, session_id: str) -> SessionState:
        if session_id not in self.sessions:
            self.sessions[session_id] = SessionState(session_id)
        return self.sessions[session_id]

    def _get(self, session_id: str) -> SessionState:
        if session_id not in self.sessions:
            raise KeyError(f"unknown session: {session_id}")
        return self.sessions[session_id]

    # -- 草稿：按会话独立 ----------------------------------------------------

    def set_draft(self, session_id: str, text: str) -> str:
        st = self.open_session(session_id)
        st.draft = text
        return st.draft

    def get_draft(self, session_id: str) -> str:
        return self.open_session(session_id).draft

    # -- 生成：限流可见 + 流式按会话隔离 --------------------------------------

    def start_generation(self, session_id: str) -> StreamEvent:
        """开始一次生成。超过账号并发上限时返回 error 事件（限流可见），
        且该会话不会进入 generating 状态。"""
        st = self.open_session(session_id)
        active = sum(1 for s in self.sessions.values() if s.generating)
        if active >= self.rate_limit:
            st.error = "rate_limited"
            return st.emit("error", error="rate_limited")
        st.generating = True
        st.stopped = False
        st.error = None
        st.draft = ""  # 提交后清空本会话草稿，不影响其他会话
        return st.emit("delta", text="")

    def push_delta(self, session_id: str, text: str) -> Optional[StreamEvent]:
        """向指定会话推送一个增量片段；其他会话的通道不受影响。"""
        st = self._get(session_id)
        if not st.generating or st.stopped:
            return None
        return st.emit("delta", text=text)

    def finish_generation(self, session_id: str) -> StreamEvent:
        st = self._get(session_id)
        st.generating = False
        return st.emit("done")

    # -- 停止：按会话定位 ------------------------------------------------------

    def stop_generation(self, session_id: str) -> Optional[StreamEvent]:
        """只停止 session_id 对应的生成；对其他会话无影响。"""
        st = self._get(session_id)
        if not st.generating:
            return None
        st.generating = False
        st.stopped = True
        return st.emit("stopped")

    # -- 状态：按增量合并 ------------------------------------------------------

    def apply_event(self, event: StreamEvent) -> SessionState:
        """把事件合并进对应会话的状态。只应用未见过的 seq（幂等），
        增量文本追加到该会话自己的 content 上。"""
        st = self.open_session(event.session_id)
        if event.seq in st.applied_seqs:
            return st  # 重复事件（重放）直接忽略
        st.applied_seqs.add(event.seq)
        if event.kind == "delta":
            st.content += event.text
        elif event.kind == "error":
            st.error = event.error
            st.generating = False
        elif event.kind == "stopped":
            st.stopped = True
            st.generating = False
        elif event.kind == "done":
            st.generating = False
        return st

    def replay(self, session_id: str) -> SessionState:
        """重放该会话的全部历史事件；按 seq 去重，内容不会重复。"""
        st = self._get(session_id)
        for ev in sorted(st.events, key=lambda e: e.seq):
            self.apply_event(ev)
        return st


# ---------------------------------------------------------------------------
# 题目入口：六个核心行为
# ---------------------------------------------------------------------------

def mss_stream_isolate(seed: int = 1) -> Dict[str, Any]:
    """流式按会话隔离：两个会话并发生成时，各自的增量只进入各自的内容，
    第二个会话开始后第一个会话的流不被劫持。"""
    hub = MultiStreamHub(rate_limit=2)
    hub.open_session("A")
    hub.open_session("B")
    hub.start_generation("A")
    hub.push_delta("A", "a1")
    hub.start_generation("B")  # 第二个会话开始，不应截断 A 的流
    hub.push_delta("B", "b1")
    hub.push_delta("A", "a2")  # A 的流仍然独立可用
    hub.finish_generation("A")
    hub.finish_generation("B")
    for ev in hub.sessions["A"].events:
        hub.apply_event(ev)
    for ev in hub.sessions["B"].events:
        hub.apply_event(ev)
    a, b = hub.sessions["A"], hub.sessions["B"]
    assert a.content == "a1a2" and b.content == "b1"
    return {"A": a.content, "B": b.content, "isolated": True}


def mss_limit_visible(seed: int = 1) -> Dict[str, Any]:
    """限流按错误可见：账号并发超限的请求被显式拒绝，错误事件落到该会话，
    会话不会卡在「生成中」。"""
    hub = MultiStreamHub(rate_limit=1)
    hub.start_generation("A")
    ev = hub.start_generation("B")  # 超限，应返回 error 而非静默挂起
    hub.apply_event(ev)
    b = hub.sessions["B"]
    assert ev.kind == "error" and ev.error == "rate_limited"
    assert b.generating is False and b.error == "rate_limited"
    return {"rejected": True, "error": b.error, "generating": b.generating}


def mss_stop_targeted(seed: int = 1) -> Dict[str, Any]:
    """停止按会话定位：在 A 点停止只中断 A，B 的输出不受影响。"""
    hub = MultiStreamHub(rate_limit=2)
    hub.start_generation("A")
    hub.start_generation("B")
    hub.push_delta("A", "a1")
    hub.push_delta("B", "b1")
    stopped = hub.stop_generation("A")
    assert stopped is not None and stopped.session_id == "A"
    assert hub.push_delta("A", "a2") is None  # A 已停止，后续增量被丢弃
    live = hub.push_delta("B", "b2")  # B 不受影响
    assert live is not None
    for sid in ("A", "B"):
        for ev in hub.sessions[sid].events:
            hub.apply_event(ev)
    return {
        "stopped": "A",
        "A": hub.sessions["A"].content,
        "B": hub.sessions["B"].content,
    }


def mss_draft_per_session(seed: int = 1) -> Dict[str, Any]:
    """草稿按会话独立：A 会话输入的文字不会出现在 B 会话。"""
    hub = MultiStreamHub()
    hub.set_draft("A", "hello from A")
    hub.set_draft("B", "hi from B")
    assert hub.get_draft("A") == "hello from A"
    assert hub.get_draft("B") == "hi from B"
    hub.set_draft("A", "edited")
    assert hub.get_draft("B") == "hi from B"  # 互不影响
    return {"A": hub.get_draft("A"), "B": hub.get_draft("B")}


def mss_delta_merge(seed: int = 1) -> Dict[str, Any]:
    """状态按增量合并：事件按序应用到会话状态，重复事件幂等。"""
    hub = MultiStreamHub(rate_limit=2)
    hub.start_generation("A")
    e1 = hub.push_delta("A", "foo")
    e2 = hub.push_delta("A", "bar")
    hub.finish_generation("A")
    hub.apply_event(e1)
    hub.apply_event(e2)
    hub.apply_event(e1)  # 重复应用同一 seq，不应重复追加
    st = hub.sessions["A"]
    assert st.content == "foobar"
    return {"content": st.content, "applied": sorted(st.applied_seqs)}


def mss_replay_dedupe(seed: int = 1) -> Dict[str, Any]:
    """重放按序号去重：切回会话重放历史事件时，已生成的片段不会重复。"""
    hub = MultiStreamHub(rate_limit=2)
    hub.start_generation("A")
    hub.push_delta("A", "x")
    hub.push_delta("A", "y")
    hub.finish_generation("A")
    st = hub.replay("A")
    first = st.content
    st = hub.replay("A")  # 再次切回，内容不变
    assert first == "xy" and st.content == "xy"
    return {"content": st.content, "deduped": True}


# ---------------------------------------------------------------------------
# 生命周期辅助：加载 / 构建 / 渲染 / 校验 / 指标 / 审计 / 回退 / 确定性 / 重放
# ---------------------------------------------------------------------------

def _demo_hub() -> MultiStreamHub:
    """构造一个覆盖全部六个行为的演示中枢（确定性，无随机）。"""
    hub = MultiStreamHub(rate_limit=1)
    hub.open_session("A")
    hub.open_session("B")
    hub.set_draft("A", "draft-a")
    hub.set_draft("B", "draft-b")
    hub.start_generation("A")
    rejected = hub.start_generation("B")  # 限流拒绝，错误可见
    hub.apply_event(rejected)
    hub.push_delta("A", "a1")
    hub.push_delta("A", "a2")
    hub.stop_generation("A")
    for ev in hub.sessions["A"].events:
        hub.apply_event(ev)
    hub.replay("A")
    return hub


def _hub_snapshot(hub: MultiStreamHub) -> Dict[str, Any]:
    return {
        sid: {
            "draft": st.draft,
            "generating": st.generating,
            "stopped": st.stopped,
            "error": st.error,
            "content": st.content,
            "events": len(st.events),
        }
        for sid, st in sorted(hub.sessions.items())
    }


def load_multistream(seed: int = 1) -> Dict[str, Any]:
    """加载演示场景：两个会话、账号级限流 1。"""
    hub = _demo_hub()
    return {"sessions": sorted(hub.sessions), "rate_limit": hub.rate_limit, "seed": seed}


def build_multistream(seed: int = 1) -> Dict[str, Any]:
    """构建各会话的渲染状态快照。"""
    hub = _demo_hub()
    return _hub_snapshot(hub)


def render_multistream(seed: int = 1) -> str:
    """把各会话状态渲染为确定性文本视图。"""
    hub = _demo_hub()
    lines = []
    for sid, snap in _hub_snapshot(hub).items():
        status = "generating" if snap["generating"] else (
            "error:" + snap["error"] if snap["error"] else (
                "stopped" if snap["stopped"] else "idle"))
        lines.append(f"[{sid}] status={status} content={snap['content']!r} draft={snap['draft']!r}")
    return "\n".join(lines)


def validate_multistream(seed: int = 1) -> Dict[str, Any]:
    """校验六个行为的不变量，返回逐项结果。"""
    checks = {
        "stream_isolate": mss_stream_isolate()["isolated"],
        "limit_visible": mss_limit_visible()["rejected"],
        "stop_targeted": mss_stop_targeted()["stopped"] == "A",
        "draft_per_session": mss_draft_per_session()["A"] != mss_draft_per_session()["B"],
        "delta_merge": mss_delta_merge()["content"] == "foobar",
        "replay_dedupe": mss_replay_dedupe()["deduped"],
    }
    return {"ok": all(checks.values()), "checks": checks}


def metrics_multistream(seed: int = 1) -> Dict[str, Any]:
    """统计演示场景的关键指标。"""
    hub = _demo_hub()
    return {
        "sessions": len(hub.sessions),
        "events_total": sum(len(st.events) for st in hub.sessions.values()),
        "errors": sum(1 for st in hub.sessions.values() if st.error),
        "stopped": sum(1 for st in hub.sessions.values() if st.stopped),
        "content_bytes": sum(len(st.content) for st in hub.sessions.values()),
    }


def audit_multistream(seed: int = 1) -> List[Dict[str, Any]]:
    """审计轨迹：按会话列出全部事件，供排查串流/误停/重复问题。"""
    hub = _demo_hub()
    trail = []
    for sid in sorted(hub.sessions):
        for ev in hub.sessions[sid].events:
            trail.append({
                "session_id": ev.session_id,
                "seq": ev.seq,
                "kind": ev.kind,
                "text": ev.text,
                "error": ev.error,
            })
    return trail


def fallback_multistream(seed: int = 1) -> Dict[str, Any]:
    """回退路径：限流拒绝时给出可见错误与可重试提示，而非卡在生成中。"""
    hub = MultiStreamHub(rate_limit=1)
    hub.start_generation("A")
    ev = hub.start_generation("B")
    if ev.kind == "error":
        return {"ok": False, "error": ev.error, "retryable": True, "session": "B"}
    return {"ok": True, "session": "B"}


def determinism_multistream(seed: int = 1) -> str:
    """确定性指纹：同一场景重复构建，快照哈希必须一致。"""
    def digest() -> str:
        snap = _hub_snapshot(_demo_hub())
        blob = json.dumps(snap, sort_keys=True, ensure_ascii=False)
        return hashlib.sha256(blob.encode("utf-8")).hexdigest()

    h1, h2 = digest(), digest()
    assert h1 == h2
    return h1


def replay_multistream(seed: int = 1) -> Dict[str, Any]:
    """重放演示：切回会话时按 seq 去重，内容不重复、顺序不乱。"""
    hub = _demo_hub()
    before = copy.deepcopy(hub.sessions["A"].content)
    hub.replay("A")
    hub.replay("A")
    after = hub.sessions["A"].content
    assert before == after
    return {"content": after, "stable": True, "replays": 2}
