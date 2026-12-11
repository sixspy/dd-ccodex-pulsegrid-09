"""单帧裁决，供入册、隔离或仅记链路。"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class FrameVerdict:
    index: int
    kind: str
    disposition: str
    summary: str
    reason_code: str = ""
    reason_text: str = ""
    type_id: int | None = None
    type_name: str = ""
    cot: int | None = None
    cot_name: str = ""
    common_addr: int | None = None
    ioa: int | None = None
    ns: int | None = None
    nr: int | None = None
    hex_slice: str = ""
    bay_code: str = ""
    objects: list[dict] = field(default_factory=list)
    # pulsegrid-09：回绕同源读数（序号窗口面/前进灯由这些字段驱动）。
    era: int = 0
    fingerprint: str = ""
    wrap_phase: str = ""
    lamp: str = ""

    def to_dict(self) -> dict:
        return {
            "index": self.index,
            "kind": self.kind,
            "disposition": self.disposition,
            "summary": self.summary,
            "reason_code": self.reason_code,
            "reason_text": self.reason_text,
            "type_id": self.type_id,
            "type_name": self.type_name,
            "cot": self.cot,
            "cot_name": self.cot_name,
            "common_addr": self.common_addr,
            "ioa": self.ioa,
            "ns": self.ns,
            "nr": self.nr,
            "hex_slice": self.hex_slice,
            "bay_code": self.bay_code,
            "objects": self.objects,
            "era": self.era,
            "fingerprint": self.fingerprint,
            "wrap_phase": self.wrap_phase,
            "lamp": self.lamp,
        }
