# PulseGrid（47）— 变电站远动调度台

**所属领域**：系统与存储
**子方向**：畸形字节流 · 电力远动
**帧机理**：IEC 60870-5-104 APCI/ASDU

调度台是一整屏：顶上当班条，左侧间隔树，中间字节入流和即时译码，底下遥测册、隔离廊、链路窗。

## 一键起

```bash
docker compose up -d --build
```

浏览器 http://127.0.0.1:15119  工牌 `grid01` / 口令 `grid01`

## 本地

```bash
pip install -r requirements.txt
set PULSEGRID_DB=data/pulsegrid.sqlite
set PYTHONPATH=backend
uvicorn pulsegrid.app:app --host 0.0.0.0 --port 15111
pytest -q
python scripts/count_loc.py
```

Linux / WSL 下等价写法：

```bash
PULSEGRID_DB=data/pulsegrid.sqlite PYTHONPATH=backend \
  python -m uvicorn pulsegrid.app:app --host 127.0.0.1 --port 15111
PYTHONPATH=backend python -m pytest -q
```

## pulsegrid-09 · PG-WRAP-09 发送序号翻零回绕（已落地口径）

**主不变量：序列号回绕禁当全新前进。** 15 位 NS 从 32767 自然翻回 0 只是同一长链路的
纪元续进（`era += 1`），不是新窗口起点；翻零低号带 `[0, 64]` 是新旧纪元同号歧义区。

调度端只保留**甲路径一种账实写入口径，落地后不改口、不与乙路径混用**：

- 翻零保护带内、与同一公共地址**旧纪元遥测整帧指纹（SHA-256）**对照命中的旧编号帧，
  一律**整帧拒丢**：不写遥测册、不留载荷草稿、不推进序号窗口，灯态转红
  `WRAP_REJECT`，只落 `SEQ_WRAP_OLD` 旧序拒收审计（`quarantine_lane` 整帧行 +
  `seq_wrap_events` 事件）；
- 翻零带内无旧册指纹对照的低号帧是新纪元真实续进，正常入册（行上记 `era` 与
  `fingerprint`），灯态琥珀 `WRAP_CONTINUE`；序号走出保护带恢复绿色 `FORWARD`；
- 所有入册临界区由 Dispatcher 进程内锁串行化，存储层每线程独立连接 + WAL，
  两路回绕报文并发到达也不会双双产生正式净增；
- **三处读数同源**：序号窗口面（`link_counters.era/wrap_state/forward_state`）、
  遥测册（`telemetry_ledger`）、前进指示灯（顶栏与链路窗同一 `forward_state`）
  由 `seq_wrap_events` 事件源核对，`GET /api/ledger/wrap-readings` 返回
  每对端 `consistent` 与 `ghost_duplicate_rows`。

页面核验序：**帧入册台 → 遥测册 → 隔离廊 → 间隔树 → 登录条**。控制台
「帧入册台」内有 **装定 PG-WRAP-09 现场** 按钮，一键装定翻零边界窗口与旧纪元
冻结基线并填好规范报文 `680e00000000010103000b00f3030001`（青浦变 CA11 /
IOA1011 / 接地刀合），再点预览、入册即可复现。

### 运行时核验（不得只靠静态阅读收尾）

```bash
# 1) 单元 + 接口 + 并发 + 压测/延迟预算
PYTHONPATH=backend python -m pytest tests/test_cut09_seq_wrap.py -q

# 2) 对正在运行的进程做 21 项 HTTP 核验（五面走查 + 16 路争用 + 4096 帧压测）
python scripts/verify_pg_wrap_09.py --base-url http://127.0.0.1:15111

# 3) 真实浏览器点击走查 17 项并截图（需 playwright + chromium）
python scripts/verify_pg_wrap_09_browser.py --base-url http://127.0.0.1:15112
```

最近一次本机核验结果：pytest 全量 17 passed（原 8 + pulsegrid-09 新增 9）；HTTP 核验 21/21 PASS
（单帧重复拦截 P95 ≈ 6.8ms，4096 帧均摊 ≈ 0.27ms/帧，16 路并发零净增、进程零崩溃）；
Chromium 走查 17/17 PASS，截图见核验运行目录。
