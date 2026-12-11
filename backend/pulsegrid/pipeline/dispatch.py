"""分阶段管道：入箱 → 校验 → 遥测册或隔离廊。链路帧只拨计数。

pulsegrid-09：发送序号翻零回绕的唯一写入口径（甲路径）在 :mod:`pulsegrid.link.wrap`
裁决、:mod:`pulsegrid.link.seq_window` 记账；本模块负责指纹对照、事件落库与
三处读数的同源核对。``ingest`` 用进程内锁把“载窗→裁决→写册/写廊→存窗”
串行化，保证两路回绕报文并发到达时不会双双产生正式净增。
"""

from __future__ import annotations

import threading

from pulsegrid.asdu.cot_book import cot_fits
from pulsegrid.asdu.decode import AsduView, build_asdu, decode_asdu
from pulsegrid.asdu.measurand import ENGINEERING_TYPES
from pulsegrid.asdu.type_catalog import TypeCatalog
from pulsegrid.link.apci import parse_apci
from pulsegrid.link.assemble import encode_i
from pulsegrid.link.seq_window import PeerSlot
from pulsegrid.link.wrap import (
    LAMP_FORWARD,
    LAMP_CONTINUE,
    PHASE_CROSS,
    PHASE_OLD_REJECT,
    WRAP_GUARD,
    WRAP_NONE,
    CODE_WRAP_OLD,
    frame_fingerprint,
    in_wrap_head_band,
)
from pulsegrid.pipeline.hexbody import FrameSlice, HexSyntax, ca_hint, parse_hex, split_apdu
from pulsegrid.pipeline.reasons import explain
from pulsegrid.pipeline.verdict import FrameVerdict
from pulsegrid.store.sqlite_store import SqliteStore
from pulsegrid.yard.catalog import Point, YardBook, kind_accepts

# PG-WRAP-09 现场报文的固定剖面：青浦变(CA11) I母接地刀(IOA1011) 单点合(SPI=1)，
# 翻零报文即 ns=0 的整帧；它与旧周期 ns=0 基线逐字节同构。
PG_WRAP_CA = 11
PG_WRAP_IOA = 1011
PG_WRAP_BASE_BATCH = "PG-WRAP-09-BASE"
PG_WRAP_BATCH = "PG-WRAP-09"


def _blend_limit(point: Point, type_id: int, numeric: float | None, quality: str) -> str:
    if numeric is None or type_id not in ENGINEERING_TYPES:
        return quality
    extra = ""
    if point.low is not None and numeric < point.low:
        extra = "越下限"
    elif point.high is not None and numeric > point.high:
        extra = "越上限"
    if not extra:
        return quality
    if not quality or quality == "正常":
        return extra
    return f"{quality}、{extra}"


def pg_wrap09_frames() -> tuple[str, str]:
    """返回 (翻零报文 hex[ns=0], 上限顶号帧 hex[ns=32767])。"""
    asdu = build_asdu(1, 3, PG_WRAP_CA, [(PG_WRAP_IOA, bytes((1,)))])
    wrap_hex = encode_i(0, 0, asdu).hex()
    boundary_hex = encode_i(32767, 0, asdu).hex()
    return wrap_hex, boundary_hex


class Dispatcher:
    def __init__(self, store: SqliteStore, yard: YardBook, catalog: TypeCatalog):
        self.store = store
        self.yard = yard
        self.catalog = catalog
        # 串行化所有“窗口读改写 + 账实写入”的入册临界区（同步路由在线程池执行）。
        self._ingest_lock = threading.RLock()

    def preview(self, hex_body: str, note: str, badge: str) -> dict:
        slices = self._slices(hex_body)
        slots = self._load_slots()
        verdicts = self._walk(slices, slots, badge, note)
        return {"frames": [item.to_dict() for item in verdicts]}

    def ingest(self, *, badge: str, batch_no: str, hex_body: str, note: str) -> dict:
        slices = self._slices(hex_body)
        with self._ingest_lock:
            with self.store.transaction():
                slots = self._load_slots()
                verdicts = self._walk(slices, slots, badge, note)
                inbox_id = self.store.insert_inbox(batch_no, hex_body.strip(), note, len(verdicts), badge)
                ledger_rows = 0
                quarantine_rows = 0
                for item in verdicts:
                    if item.disposition == "ledger":
                        for obj in item.objects:
                            self.store.insert_telemetry(
                                {
                                    "inbox_id": inbox_id,
                                    "batch_no": batch_no,
                                    "frame_index": item.index,
                                    "type_id": item.type_id,
                                    "type_name": item.type_name,
                                    "cot": item.cot,
                                    "cot_name": item.cot_name,
                                    "common_addr": item.common_addr,
                                    "ioa": obj["ioa"],
                                    "value_text": obj["value_text"],
                                    "quality": obj["quality"],
                                    "time_tag": obj["time_tag"],
                                    "ns": item.ns if item.ns is not None else 0,
                                    "nr": item.nr if item.nr is not None else 0,
                                    "bay_code": obj.get("bay_code") or item.bay_code,
                                    "era": item.era,
                                    "fingerprint": item.fingerprint,
                                }
                            )
                            ledger_rows += 1
                    elif item.disposition == "quarantine":
                        self.store.insert_quarantine(
                            {
                                "inbox_id": inbox_id,
                                "batch_no": batch_no,
                                "frame_index": item.index,
                                "reason_code": item.reason_code,
                                "reason_text": item.reason_text,
                                "hex_slice": item.hex_slice,
                                "type_id": item.type_id,
                                "common_addr": item.common_addr,
                                "ioa": item.ioa,
                            }
                        )
                        quarantine_rows += 1
                    if item.wrap_phase:
                        slot = slots.get(int(item.common_addr or 0))
                        event_id = self._record_wrap_event(item, batch_no, slot)
                        if slot is not None:
                            slot.last_wrap_event_id = event_id
                for slot in slots.values():
                    if slot.dirty:
                        self.store.save_link(slot.to_row())
        return {
            "inbox_id": inbox_id,
            "batch_no": batch_no,
            "frame_count": len(verdicts),
            "ledger_rows": ledger_rows,
            "quarantine_rows": quarantine_rows,
            "frames": [item.to_dict() for item in verdicts],
        }

    # ------------------------------------------------------------------ #
    # PG-WRAP-09 现场装定：把窗口摆到翻零边界并补足可对照的旧纪元册基线
    # ------------------------------------------------------------------ #
    def arm_pg_wrap_09(self, *, badge: str = "grid01", common_addr: int = PG_WRAP_CA) -> dict:
        ca = int(common_addr)
        if not self.yard.has_ca(ca):
            raise ValueError(f"公共地址{ca}不在厂站间隔树")
        wrap_hex, boundary_hex = pg_wrap09_frames()
        wrap_raw = bytes.fromhex(wrap_hex)
        fp = frame_fingerprint(wrap_raw)
        with self._ingest_lock:
            with self.store.transaction():
                base_inbox_id = self.store.insert_inbox(
                    PG_WRAP_BASE_BATCH,
                    wrap_hex,
                    "PG-WRAP-09 旧周期基线：翻零前已处理入册的老载荷，供序号窗口与遥测册对照",
                    1,
                    badge,
                )
                apci = parse_apci(wrap_raw)
                view = decode_asdu(apci.asdu, self.catalog)
                if view.error_code or not view.objects:
                    raise RuntimeError(f"PG-WRAP-09 基线帧译码失败: {view.error_code}")
                shaped, clash = self._shape_objects(view)
                if clash is not None or not shaped:
                    raise RuntimeError(f"PG-WRAP-09 基线点表校验失败: {clash}")
                obj = shaped[0]
                baseline_ledger_id = self.store.insert_telemetry(
                    {
                        "inbox_id": base_inbox_id,
                        "batch_no": PG_WRAP_BASE_BATCH,
                        "frame_index": 0,
                        "type_id": view.type_id,
                        "type_name": view.type_name,
                        "cot": view.cot,
                        "cot_name": view.cot_name,
                        "common_addr": ca,
                        "ioa": obj["ioa"],
                        "value_text": obj["value_text"],
                        "quality": obj["quality"],
                        "time_tag": obj["time_tag"],
                        "ns": 0,
                        "nr": 0,
                        "bay_code": obj.get("bay_code") or "",
                        # 基线属于旧纪元 era=0；装定后窗口已越过 32767 进入 era=1。
                        "era": 0,
                        "fingerprint": fp,
                    }
                )
                slots = self._load_slots()
                slot = self._slot_for(slots, ca)
                assert slot is not None
                slot.window.era = 1
                slot.window.expected_ns = 0
                slot.window.wrap_state = WRAP_GUARD
                slot.window.forward_state = LAMP_CONTINUE
                slot.window.wrap_rejected = 0
                slot.window.unacked = 0
                slot.window.phase = self.yard.phase_of(ca) if self.yard.phase_of(ca) in {"传输中", "停传"} else "传输中"
                slot.last_wrap_event_id = None
                slot._touch()
                boundary_fp = frame_fingerprint(bytes.fromhex(boundary_hex))
                event_id = self.store.insert_wrap_event(
                    {
                        "common_addr": ca,
                        "batch_no": "PG-WRAP-09-ARM",
                        "frame_index": 0,
                        "phase": PHASE_CROSS,
                        "decision": "CROSS_ACCEPT",
                        "reason_code": "WRAP_CROSS",
                        "era_before": 0,
                        "era_after": 1,
                        "ns": 32767,
                        "expected_ns": 0,
                        "wrap_state": WRAP_GUARD,
                        "lamp": LAMP_CONTINUE,
                        "fingerprint": boundary_fp,
                        "baseline_ledger_id": 0,
                        "hex_slice": boundary_hex,
                        "detail": "演练装定：发送序号已到上限32767并自然跨越，当前窗口待收翻零0，旧纪元基线已在遥测册",
                    }
                )
                slot.last_wrap_event_id = event_id
                self.store.save_link(slot.to_row())
        return {
            "case_id": "PG-WRAP-09",
            "common_addr": ca,
            "peer_name": self.yard.peer_name(ca),
            "batch_no": PG_WRAP_BATCH,
            "hex_body": wrap_hex,
            "boundary_hex": boundary_hex,
            "note": f"公共地址{ca}",
            "fingerprint": fp,
            "baseline": {
                "inbox_id": base_inbox_id,
                "ledger_id": baseline_ledger_id,
                "batch_no": PG_WRAP_BASE_BATCH,
                "ioa": obj["ioa"],
                "value_text": obj["value_text"],
                "era": 0,
            },
            "window": slot.to_row(),
        }

    # ------------------------------------------------------------------ #
    # 三处读数同源核对：序号窗口面(link_counters) / 遥测册 / 前进灯+回绕事件
    # ------------------------------------------------------------------ #
    def wrap_readings(self) -> list[dict]:
        board = self.store.list_link_board()
        events = self.store.list_wrap_events(limit=1000)
        latest_by_ca: dict[int, dict] = {}
        for event in events:  # list 按 id 倒序，首个即最新
            latest_by_ca.setdefault(int(event["common_addr"]), event)
        readings: list[dict] = []
        for row in board:
            ca = int(row["common_addr"])
            event = latest_by_ca.get(ca)
            ledger_count = self.store.count_telemetry(ca)
            consistent = True
            mismatch: list[str] = []
            ghost_rows = 0
            audit_present = True
            if event is not None:
                event_id = int(event["id"])
                if int(row.get("last_wrap_event_id") or 0) != event_id:
                    consistent = False
                    mismatch.append("链路槽未指向最新回绕事件")
                if row.get("wrap_state") != event.get("wrap_state"):
                    consistent = False
                    mismatch.append("窗口回绕状态与事件不同源")
                if row.get("forward_state") != event.get("lamp"):
                    consistent = False
                    mismatch.append("前进灯态与事件不同源")
                if event.get("decision") == "OLD_REJECT":
                    baseline_id = int(event.get("baseline_ledger_id") or 0)
                    fp = str(event.get("fingerprint") or "")
                    ghost_rows = self.store.count_ledger_after_id(ca, fp, baseline_id) if fp else 0
                    if ghost_rows:
                        consistent = False
                        mismatch.append(f"旧序拒收后遥测册仍有{ghost_rows}条同指纹净增")
                    audit_present = self.store.quarantine_exists(
                        str(event["batch_no"]), int(event["frame_index"]), CODE_WRAP_OLD
                    )
                    if not audit_present:
                        consistent = False
                        mismatch.append("隔离廊缺少 SEQ_WRAP_OLD 拒收审计行")
            else:
                if row.get("wrap_state") != WRAP_NONE or row.get("forward_state") != LAMP_FORWARD:
                    consistent = False
                    mismatch.append("无回绕事件但窗口/灯态非默认")
            readings.append(
                {
                    "common_addr": ca,
                    "peer_name": row["peer_name"],
                    "era": int(row.get("era") or 0),
                    "expected_ns": int(row["expected_ns"]),
                    "wrap_state": row.get("wrap_state", WRAP_NONE),
                    "forward_state": row.get("forward_state", LAMP_FORWARD),
                    "wrap_rejected": int(row.get("wrap_rejected") or 0),
                    "last_wrap_event_id": int(row.get("last_wrap_event_id") or 0),
                    "ledger_count": ledger_count,
                    "ghost_duplicate_rows": ghost_rows,
                    "audit_present": audit_present,
                    "consistent": consistent,
                    "mismatch": mismatch,
                    "latest_event": event,
                }
            )
        return readings

    def _record_wrap_event(self, item: FrameVerdict, batch_no: str, slot: PeerSlot | None) -> int:
        window = slot.window if slot is not None else None
        era_after = window.era if window is not None else item.era
        expected_ns = window.expected_ns if window is not None else (item.ns or 0)
        wrap_state = window.wrap_state if window is not None else item.wrap_phase
        lamp = window.forward_state if window is not None else item.lamp
        baseline_id = 0
        if item.wrap_phase == PHASE_OLD_REJECT and item.fingerprint:
            baseline = self.store.find_ledger_fingerprint(item.common_addr or 0, item.fingerprint)
            if baseline is not None:
                baseline_id = int(baseline["id"])
        decision = {
            PHASE_CROSS: "CROSS_ACCEPT",
            "ZERO_CONTINUE": "CONTINUE_ACCEPT",
            PHASE_OLD_REJECT: "OLD_REJECT",
        }.get(item.wrap_phase, item.wrap_phase)
        reason_code = item.reason_code or (
            "WRAP_CROSS" if item.wrap_phase == PHASE_CROSS else "WRAP_CONTINUE"
        )
        return self.store.insert_wrap_event(
            {
                "common_addr": item.common_addr or 0,
                "batch_no": batch_no,
                "frame_index": item.index,
                "phase": item.wrap_phase,
                "decision": decision,
                "reason_code": reason_code,
                "era_before": item.era,
                "era_after": era_after,
                "ns": item.ns if item.ns is not None else 0,
                "expected_ns": expected_ns,
                "wrap_state": wrap_state,
                "lamp": lamp,
                "fingerprint": item.fingerprint,
                "baseline_ledger_id": baseline_id,
                "hex_slice": item.hex_slice,
                "detail": item.reason_text or item.summary,
            }
        )

    def _slices(self, hex_body: str) -> list[FrameSlice]:
        buf = parse_hex(hex_body)
        slices = split_apdu(buf)
        if not slices:
            raise HexSyntax("没有可切的字节")
        if len(slices) > 64:
            raise HexSyntax("单批帧数超过64")
        return slices

    def _load_slots(self) -> dict[int, PeerSlot]:
        return {int(row["common_addr"]): PeerSlot.from_row(row) for row in self.store.list_link_board()}

    def _slot_for(self, slots: dict[int, PeerSlot], common_addr: int) -> PeerSlot | None:
        if common_addr != 0 and not self.yard.has_ca(common_addr):
            return None
        if common_addr not in slots:
            if common_addr == 0:
                slots[0] = PeerSlot.fresh(0, "链路广播")
            else:
                k_max, w_max = self.yard.window_of(common_addr)
                slots[common_addr] = PeerSlot.fresh(
                    common_addr,
                    self.yard.peer_name(common_addr),
                    self.yard.phase_of(common_addr),
                    k_max,
                    w_max,
                )
        return slots[common_addr]

    def _walk(self, slices, slots, badge: str, note: str) -> list[FrameVerdict]:
        hinted = ca_hint(note)
        focus: int | None = None
        verdicts: list[FrameVerdict] = []
        for index, piece in enumerate(slices):
            hx = piece.raw.hex()
            if piece.garbage:
                verdicts.append(self._bad(index, hx, "BAD", "APCI_START", "出现无法对齐的字节"))
                continue
            if piece.broken:
                detail = "声明长度超出剩余缓冲" if piece.declared is not None else "长度字节缺失"
                verdicts.append(self._bad(index, hx, "BAD", "APCI_LEN", detail))
                continue
            apci = parse_apci(piece.raw)
            if apci.error:
                verdicts.append(self._bad(index, hx, "BAD", apci.error, ""))
                continue
            if apci.kind == "U":
                verdicts.append(self._on_u(index, hx, apci, slots, hinted, focus))
                continue
            if apci.kind == "S":
                verdicts.append(self._on_s(index, hx, apci, slots, hinted, focus))
                continue
            verdict, focus_ca = self._on_i(index, hx, piece.raw, apci, slots, badge)
            if focus_ca is not None:
                focus = focus_ca
            verdicts.append(verdict)
        return verdicts

    def _pick_ca(self, hinted: int | None, focus: int | None) -> int:
        if hinted is not None:
            return hinted
        if focus is not None:
            return focus
        return 0

    def _on_u(self, index, hx, apci, slots, hinted, focus) -> FrameVerdict:
        common = self._pick_ca(hinted, focus)
        slot = self._slot_for(slots, common)
        if slot is None:
            return self._bad(index, hx, "U", "CA_UNKNOWN", f"公共地址{common}", common_addr=common)
        slot.note_u(apci.u_name)
        return FrameVerdict(index, "U", "link", f"{apci.u_label} · {slot.peer_name}", common_addr=common, hex_slice=hx)

    def _on_s(self, index, hx, apci, slots, hinted, focus) -> FrameVerdict:
        common = self._pick_ca(hinted, focus)
        slot = self._slot_for(slots, common)
        if slot is None:
            return self._bad(index, hx, "S", "CA_UNKNOWN", f"公共地址{common}", common_addr=common, nr=apci.nr)
        slot.note_s(apci.nr or 0)
        return FrameVerdict(
            index, "S", "link", f"监视确认 N(R)={apci.nr} · {slot.peer_name}", common_addr=common, nr=apci.nr, hex_slice=hx
        )

    def _on_i(self, index, hx, raw, apci, slots, badge) -> tuple[FrameVerdict, int | None]:
        if not apci.asdu:
            return self._bad(index, hx, "I", "ASDU_SHORT", "", ns=apci.ns, nr=apci.nr), None
        view = decode_asdu(apci.asdu, self.catalog)
        if view.error_code:
            return self._from_view(index, hx, view, "quarantine", view.error_code, view.error_text, apci.ns, apci.nr), view.common_addr or None
        if not cot_fits(view.direction, view.cot):
            return self._from_view(index, hx, view, "quarantine", "COT_MISMATCH", "", apci.ns, apci.nr), view.common_addr
        shaped, clash = self._shape_objects(view)
        if clash is not None:
            code, detail, ioa, bay = clash
            verdict = self._from_view(index, hx, view, "quarantine", code, detail, apci.ns, apci.nr)
            verdict.ioa = ioa
            verdict.bay_code = bay
            verdict.objects = []
            return verdict, view.common_addr
        slot = self._slot_for(slots, view.common_addr)
        if slot is None:
            return self._from_view(index, hx, view, "quarantine", "CA_UNKNOWN", "", apci.ns, apci.nr), None

        # pulsegrid-09：整帧指纹对照旧纪元遥测基线。只在翻零低号带做索引查询，
        # 热路径 O(1) 状态裁决 + 一次索引点查，保证重复拦截延迟在预算内。
        got_ns = (apci.ns or 0) % 32768
        fp = frame_fingerprint(raw)
        old_cycle_match = False
        if in_wrap_head_band(got_ns):
            old_cycle_match = self.store.find_ledger_fingerprint(view.common_addr, fp) is not None

        decision = slot.accept_i(apci.ns or 0, apci.nr or 0, badge, old_cycle_match=old_cycle_match)
        if not decision.ok:
            verdict = self._from_view(index, hx, view, "quarantine", decision.reason, decision.detail, apci.ns, apci.nr)
            verdict.objects = []
            verdict.era = decision.era
            verdict.fingerprint = fp
            verdict.lamp = decision.lamp
            if decision.wrap_phase:
                verdict.wrap_phase = decision.wrap_phase
            return verdict, view.common_addr

        verdict = self._from_view(index, hx, view, "ledger", "", "", apci.ns, apci.nr)
        verdict.era = decision.era
        verdict.fingerprint = fp
        verdict.lamp = decision.lamp or slot.window.forward_state
        if decision.wrap_phase:
            verdict.wrap_phase = decision.wrap_phase

        if view.formal == 0:
            slot.u_testfr += 1
            summary = "、".join(obj["value_text"] for obj in shaped) or view.type_name
            verdict.disposition = "link"
            verdict.summary = f"测试不入册 · {summary}"
            verdict.objects = shaped
            return verdict, view.common_addr
        verdict.disposition = "ledger"
        verdict.objects = shaped
        verdict.summary = "、".join(obj["value_text"] for obj in shaped) or view.type_name
        if shaped:
            verdict.ioa = shaped[0]["ioa"]
            verdict.bay_code = shaped[0]["bay_code"]
        return verdict, view.common_addr

    def _shape_objects(self, view: AsduView):
        shaped: list[dict] = []
        for obj in view.objects:
            ok, code, bay = self.yard.allow(view.common_addr, obj.ioa, view.direction)
            if not ok:
                return [], (code, "", obj.ioa, bay)
            point = self.yard.point_at(view.common_addr, obj.ioa)
            if point is not None and not kind_accepts(point.kind, view.type_id):
                return [], ("KIND_CLASH", f"{point.name}是{point.kind}", obj.ioa, bay)
            text = obj.value_text
            quality = obj.quality
            if point is not None:
                text = f"{point.name} {obj.value_text}"
                if obj.numeric is not None and point.unit and view.type_id in ENGINEERING_TYPES:
                    text = f"{text} {point.unit}"
                quality = _blend_limit(point, view.type_id, obj.numeric, quality)
            shaped.append(
                {
                    "ioa": obj.ioa,
                    "value_text": text,
                    "quality": quality,
                    "time_tag": obj.time_tag,
                    "bay_code": bay,
                    "raw_hex": obj.raw_hex,
                }
            )
        return shaped, None

    def _bad(self, index, hx, kind, code, detail, common_addr=None, ns=None, nr=None) -> FrameVerdict:
        return FrameVerdict(
            index=index,
            kind=kind,
            disposition="quarantine",
            summary=explain(code, detail),
            reason_code=code,
            reason_text=explain(code, detail),
            common_addr=common_addr,
            ns=ns,
            nr=nr,
            hex_slice=hx,
        )

    def _from_view(self, index, hx, view: AsduView, disposition, code, detail, ns, nr) -> FrameVerdict:
        reason = explain(code, detail) if code else ""
        ioa = view.objects[0].ioa if view.objects else None
        return FrameVerdict(
            index=index,
            kind="I",
            disposition=disposition,
            summary=reason or view.type_name,
            reason_code=code,
            reason_text=reason,
            type_id=view.type_id,
            type_name=view.type_name,
            cot=view.cot,
            cot_name=view.cot_name,
            common_addr=view.common_addr,
            ioa=ioa,
            ns=ns,
            nr=nr,
            hex_slice=hx,
        )
