"""接收序列与未确认积压窗口。模 32768，k 帧未见到 S 则不再收 I。

pulsegrid-09 起，窗口同时持有**纪元（era）**与**翻零回绕状态**：
模运算只负责序号算术，回绕口径统一走 :mod:`pulsegrid.link.wrap`。
窗口快照是序号窗口面的唯一读数来源，链路板/前进灯/回绕事件都从这里落库。
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone

from pulsegrid.link.wrap import (
    LAMP_FORWARD,
    WRAP_NONE,
    WrapGate,
    evaluate_wrap,
)

MOD = 32768


def _stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass
class WindowDecision:
    ok: bool
    reason: str
    detail: str
    wrap_phase: str = ""
    lamp: str = LAMP_FORWARD
    era: int = 0


class SeqWindow:
    def __init__(
        self,
        expected_ns: int,
        unacked: int,
        last_nr: int,
        phase: str,
        k_max: int = 12,
        w_max: int = 8,
        era: int = 0,
        wrap_state: str = WRAP_NONE,
        forward_state: str = LAMP_FORWARD,
        wrap_rejected: int = 0,
    ):
        self.expected_ns = expected_ns % MOD
        self.unacked = unacked
        self.last_nr = last_nr % MOD
        self.phase = phase or "传输中"
        self.k_max = k_max
        self.w_max = w_max
        # pulsegrid-09：纪元随 32767->0 跨越递增；回绕状态与前进灯态同源持久化。
        self.era = int(era or 0)
        self.wrap_state = wrap_state or WRAP_NONE
        self.forward_state = forward_state or LAMP_FORWARD
        self.wrap_rejected = int(wrap_rejected or 0)

    def observe_i(self, ns: int, nr: int, *, old_cycle_match: bool = False) -> WindowDecision:
        if self.phase == "停传":
            return WindowDecision(False, "LINK_STOPPED", "链路处于停传，I帧不入册")
        if self.unacked >= self.k_max:
            return WindowDecision(False, "BACKLOG", f"未确认I帧已达{self.unacked}，窗口k为{self.k_max}")
        got = ns % MOD
        if got != self.expected_ns:
            previous = (self.expected_ns - 1) % MOD
            if got == previous:
                return WindowDecision(False, "SEQ_DUP", f"序列{got}与上一帧重复")
            return WindowDecision(False, "SEQ_GAP", f"期望序列{self.expected_ns}，实收{got}")

        frame_era = self.era
        gate: WrapGate = evaluate_wrap(
            got,
            era=self.era,
            wrap_state=self.wrap_state,
            baseline_match=bool(old_cycle_match),
        )
        if not gate.allow:
            # 旧周期编号帧：整帧拒掉，序号期望/积压/纪元一律不动，只换灯态并计数。
            self.wrap_state = gate.wrap_state
            self.forward_state = gate.lamp
            self.wrap_rejected += 1
            return WindowDecision(
                False,
                gate.code,
                gate.detail,
                wrap_phase=gate.phase,
                lamp=gate.lamp,
                era=frame_era,
            )

        # 算术与回绕口径都放行：提交窗口前进。
        self.expected_ns = (got + 1) % MOD
        self.last_nr = nr % MOD
        self.unacked += 1
        if gate.era_bump:
            self.era = frame_era + 1
        self.wrap_state = gate.wrap_state
        self.forward_state = gate.lamp
        return WindowDecision(
            True,
            "",
            "",
            wrap_phase=gate.phase if gate.phase != "NONE" else "",
            lamp=gate.lamp,
            era=frame_era,
        )

    def observe_s(self, nr: int) -> WindowDecision:
        self.last_nr = nr % MOD
        self.unacked = 0
        return WindowDecision(True, "", "")

    def observe_u(self, uname: str) -> WindowDecision:
        if uname in {"STARTDT_ACT", "STARTDT_CON"}:
            self.phase = "传输中"
        elif uname in {"STOPDT_ACT", "STOPDT_CON"}:
            self.phase = "停传"
            self.unacked = 0
        return WindowDecision(True, "", "")

    def snapshot(self) -> dict:
        return {
            "expected_ns": self.expected_ns,
            "unacked": self.unacked,
            "last_nr": self.last_nr,
            "phase": self.phase,
            "k_max": self.k_max,
            "w_max": self.w_max,
            "era": self.era,
            "wrap_state": self.wrap_state,
            "forward_state": self.forward_state,
            "wrap_rejected": self.wrap_rejected,
        }


@dataclass
class PeerSlot:
    common_addr: int
    peer_name: str
    window: SeqWindow
    u_startdt: int = 0
    u_stopdt: int = 0
    u_testfr: int = 0
    s_frames: int = 0
    i_frames: int = 0
    holder: str = ""
    last_seen: str = ""
    dirty: bool = False
    last_wrap_event_id: int | None = None

    def _touch(self) -> None:
        self.last_seen = _stamp()
        self.dirty = True

    def accept_i(self, ns: int, nr: int, badge: str, *, old_cycle_match: bool = False) -> WindowDecision:
        if self.holder and badge and self.holder != badge and self.window.unacked > 0:
            return WindowDecision(False, "DUAL_MASTER", f"工牌{self.holder}仍占着未确认窗口")
        decision = self.window.observe_i(ns, nr, old_cycle_match=old_cycle_match)
        if not decision.ok:
            # 回绕旧序拒收也要把窗口面新状态落库（灯态/计数/守界状态）。
            if decision.reason == "SEQ_WRAP_OLD":
                self._touch()
            return decision
        if badge:
            self.holder = badge
        self.i_frames += 1
        self._touch()
        return decision

    def note_s(self, nr: int) -> WindowDecision:
        decision = self.window.observe_s(nr)
        self.s_frames += 1
        self._touch()
        return decision

    def note_u(self, uname: str) -> WindowDecision:
        decision = self.window.observe_u(uname)
        if uname.startswith("STARTDT"):
            self.u_startdt += 1
        elif uname.startswith("STOPDT"):
            self.u_stopdt += 1
        elif uname.startswith("TESTFR"):
            self.u_testfr += 1
        self._touch()
        return decision

    def to_row(self) -> dict:
        snap = self.window.snapshot()
        return {
            "common_addr": self.common_addr,
            "peer_name": self.peer_name,
            "expected_ns": snap["expected_ns"],
            "unacked": snap["unacked"],
            "last_nr": snap["last_nr"],
            "phase": snap["phase"],
            "k_max": snap["k_max"],
            "w_max": snap["w_max"],
            "u_startdt": self.u_startdt,
            "u_stopdt": self.u_stopdt,
            "u_testfr": self.u_testfr,
            "s_frames": self.s_frames,
            "i_frames": self.i_frames,
            "holder_badge": self.holder,
            "last_seen": self.last_seen,
            "window_state": snap["phase"],
            "era": snap["era"],
            "wrap_state": snap["wrap_state"],
            "forward_state": snap["forward_state"],
            "wrap_rejected": snap["wrap_rejected"],
            "last_wrap_event_id": self.last_wrap_event_id or 0,
        }

    @classmethod
    def from_row(cls, row: dict) -> "PeerSlot":
        window = SeqWindow(
            expected_ns=int(row["expected_ns"]),
            unacked=int(row["unacked"]),
            last_nr=int(row["last_nr"]),
            phase=str(row["phase"]),
            k_max=int(row["k_max"]),
            w_max=int(row["w_max"]),
            era=int(row.get("era") or 0),
            wrap_state=str(row.get("wrap_state") or WRAP_NONE),
            forward_state=str(row.get("forward_state") or LAMP_FORWARD),
            wrap_rejected=int(row.get("wrap_rejected") or 0),
        )
        raw_event_id = row.get("last_wrap_event_id")
        last_wrap_event_id = int(raw_event_id) if raw_event_id not in (None, "", 0) else None
        return cls(
            common_addr=int(row["common_addr"]),
            peer_name=str(row["peer_name"]),
            window=window,
            u_startdt=int(row["u_startdt"]),
            u_stopdt=int(row["u_stopdt"]),
            u_testfr=int(row["u_testfr"]),
            s_frames=int(row["s_frames"]),
            i_frames=int(row["i_frames"]),
            holder=str(row["holder_badge"] or ""),
            last_seen=str(row["last_seen"] or ""),
            last_wrap_event_id=last_wrap_event_id,
        )

    @classmethod
    def fresh(cls, common_addr: int, peer_name: str, phase: str = "传输中", k_max: int = 12, w_max: int = 8) -> "PeerSlot":
        return cls(common_addr, peer_name, SeqWindow(0, 0, 0, phase, k_max, w_max), dirty=True)
