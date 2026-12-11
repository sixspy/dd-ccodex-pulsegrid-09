const { createApp, ref, computed, onMounted, onBeforeUnmount } = Vue;

const SAMPLE = "68 0E 00 00 00 00 01 01 03 00 0B 00 F3 03 00 01";

const LAMP_TEXT = {
  FORWARD: "序号前进正常",
  WRAP_CONTINUE: "回绕续进·新纪元",
  WRAP_REJECT: "回绕旧序已拦截",
};
const WRAP_TEXT = {
  NONE: "无回绕",
  GUARD: "翻零保护带",
  REJECT: "旧序拒收守界",
};
const PHASE_TEXT = {
  CROSS: "顶号跨越",
  ZERO_CONTINUE: "翻零续进",
  OLD_REJECT: "旧序拒收",
  NORMAL_EXIT: "保护带结束",
  NONE: "正常前进",
};

function readDetail(payload) {
  if (!payload) return "请求失败";
  if (typeof payload.detail === "string") return payload.detail;
  return "请求格式不对";
}

createApp({
  setup() {
    const token = ref(sessionStorage.getItem("pulsegrid.token") || "");
    const badge = ref("grid01");
    const pin = ref("grid01");
    const me = ref(null);
    const stations = ref([]);
    const inbox = ref([]);
    const telemetry = ref([]);
    const quarantine = ref([]);
    const links = ref([]);
    const wrapReadings = ref([]);
    const frames = ref([]);
    const batchNo = ref("");
    const hexBody = ref("");
    const note = ref("");
    const selected = ref("");
    const clock = ref("");
    const error = ref("");
    const notice = ref("");
    const busy = ref(false);
    let timer = 0;

    const signedIn = computed(() => Boolean(token.value && me.value));
    const selectedBay = computed(() => {
      for (const station of stations.value) {
        for (const bay of station.bays) {
          if (bay.code === selected.value) return { station, bay };
        }
      }
      return null;
    });
    const visibleTelemetry = computed(() => {
      const bay = selected.value;
      if (!bay) return telemetry.value;
      return telemetry.value.filter((row) => row.bay_code === bay);
    });
    const visibleQuarantine = computed(() => quarantine.value);
    const linkHint = computed(() => {
      const found = selectedBay.value;
      if (!found) return "未选间隔时，启动帧记到链路广播";
      return `当前公共地址 ${found.station.common_addr} · ${found.station.link_phase}`;
    });

    // 前进指示灯：与链路窗、wrap-readings 同源于 link_counters 的 forward_state。
    const wrapLamp = computed(() => {
      const rows = links.value || [];
      if (rows.some((row) => row.forward_state === "WRAP_REJECT")) {
        return { state: "WRAP_REJECT", text: LAMP_TEXT.WRAP_REJECT, tone: "bad" };
      }
      if (rows.some((row) => row.forward_state === "WRAP_CONTINUE")) {
        return { state: "WRAP_CONTINUE", text: LAMP_TEXT.WRAP_CONTINUE, tone: "linkish" };
      }
      return { state: "FORWARD", text: LAMP_TEXT.FORWARD, tone: "ok" };
    });
    const wrapConsistency = computed(() => {
      const rows = wrapReadings.value || [];
      if (!rows.length) return { ok: true, text: "回绕同源读数待刷新" };
      const bad = rows.filter((row) => !row.consistent);
      if (bad.length) return { ok: false, text: `回绕三处读数不一致 ×${bad.length}` };
      const wrapActive = rows.filter((row) => row.wrap_state !== "NONE");
      if (!wrapActive.length) return { ok: true, text: "回绕同源一致 · 无回绕在途" };
      return { ok: true, text: `回绕同源一致 · ${wrapActive.length} 个对端在回绕窗` };
    });
    const wrapByCa = computed(() => {
      const map = {};
      for (const row of wrapReadings.value || []) map[row.common_addr] = row;
      return map;
    });

    function lampText(state) {
      return LAMP_TEXT[state] || LAMP_TEXT.FORWARD;
    }
    function lampClass(state) {
      if (state === "WRAP_REJECT") return "lamp-reject";
      if (state === "WRAP_CONTINUE") return "lamp-continue";
      return "lamp-forward";
    }
    function wrapStateText(state) {
      return WRAP_TEXT[state] || state || "无回绕";
    }
    function phaseText(phase) {
      return PHASE_TEXT[phase] || phase || "";
    }
    function linkOf(ca) {
      return (links.value || []).find((row) => row.common_addr === ca) || {
        forward_state: "FORWARD",
        wrap_state: "NONE",
      };
    }

    function tick() {
      const now = new Date();
      const pad = (n) => String(n).padStart(2, "0");
      clock.value = `${pad(now.getHours())}:${pad(now.getMinutes())}:${pad(now.getSeconds())}`;
    }

    async function api(path, options) {
      const headers = Object.assign({ "Content-Type": "application/json" }, (options && options.headers) || {});
      if (token.value) headers.Authorization = `Bearer ${token.value}`;
      const response = await fetch(path, Object.assign({}, options, { headers }));
      const text = await response.text();
      let payload = {};
      if (text) {
        try { payload = JSON.parse(text); } catch (err) { payload = { detail: text }; }
      }
      if (response.status === 401) {
        logout();
        throw new Error(readDetail(payload));
      }
      if (!response.ok) throw new Error(readDetail(payload));
      return payload;
    }

    async function refresh() {
      const [yard, box, tel, quar, board, readings] = await Promise.all([
        api("/api/stream/yard"),
        api("/api/stream/inbox"),
        api("/api/ledger/telemetry"),
        api("/api/ledger/quarantine"),
        api("/api/ledger/link-board"),
        api("/api/ledger/wrap-readings"),
      ]);
      stations.value = yard.stations || [];
      inbox.value = box.rows || [];
      telemetry.value = tel.rows || [];
      quarantine.value = quar.rows || [];
      links.value = board.rows || [];
      wrapReadings.value = readings.rows || [];
    }

    async function enter() {
      error.value = "";
      busy.value = true;
      try {
        const session = await api("/api/gate/login", {
          method: "POST",
          body: JSON.stringify({ badge: badge.value.trim(), pin: pin.value }),
        });
        token.value = session.token;
        sessionStorage.setItem("pulsegrid.token", session.token);
        me.value = await api("/api/gate/me");
        await refresh();
      } catch (err) {
        error.value = err.message || "登录失败";
      } finally {
        busy.value = false;
      }
    }

    function logout() {
      token.value = "";
      me.value = null;
      sessionStorage.removeItem("pulsegrid.token");
    }

    function chooseBay(station, bay) {
      selected.value = selected.value === bay.code ? "" : bay.code;
      if (!note.value.includes("公共地址")) {
        note.value = `公共地址${station.common_addr}`;
      }
    }

    function fillSample() {
      hexBody.value = SAMPLE;
      if (!batchNo.value) batchNo.value = "手输-接地刀";
      const found = selectedBay.value;
      note.value = found ? `公共地址${found.station.common_addr}` : "公共地址11";
      notice.value = "";
    }

    async function armWrap() {
      error.value = "";
      notice.value = "";
      busy.value = true;
      try {
        const armed = await api("/api/stream/wrap-arm", {
          method: "POST",
          body: JSON.stringify({ common_addr: 11 }),
        });
        batchNo.value = armed.batch_no || "PG-WRAP-09";
        hexBody.value = armed.hex_body || "";
        note.value = armed.note || "公共地址11";
        selected.value = "QB1";
        notice.value = `PG-WRAP-09 现场已装定：旧纪元基线册行 #${armed.baseline.ledger_id}（${armed.baseline.value_text}）冻结对照，窗口待收翻零0；点「预览」或「入册」复现。现行口径：甲路径·旧序整帧拒收审计。`;
        frames.value = [];
        await refresh();
      } catch (err) {
        error.value = err.message || "回绕现场装定失败";
      } finally {
        busy.value = false;
      }
    }

    async function preview() {
      error.value = "";
      busy.value = true;
      try {
        const result = await api("/api/stream/preview", {
          method: "POST",
          body: JSON.stringify({ hex_body: hexBody.value, note: note.value }),
        });
        frames.value = result.frames || [];
      } catch (err) {
        error.value = err.message || "预览失败";
      } finally {
        busy.value = false;
      }
    }

    async function ingest() {
      error.value = "";
      notice.value = "";
      busy.value = true;
      try {
        const result = await api("/api/stream/ingest", {
          method: "POST",
          body: JSON.stringify({
            batch_no: batchNo.value.trim(),
            hex_body: hexBody.value,
            note: note.value,
          }),
        });
        frames.value = result.frames || [];
        // 先刷新全部同源读数（链路窗/顶栏灯/间隔树/同源核对），再给出成功提示，
        // 保证值班员看到提示时三处读数已经一致，不存在灯态滞后窗口。
        await refresh();
        if (result.ledger_rows === 0 && result.quarantine_rows > 0) {
          const wrapHit = (result.frames || []).find((f) => f.reason_code === "SEQ_WRAP_OLD");
          if (wrapHit) {
            notice.value = "PG-WRAP-09 回绕旧序已整帧拒丢：遥测册零净增、旧基线冻结，拒收审计已入隔离廊，三处读数同源转红。";
          }
        }
      } catch (err) {
        error.value = err.message || "入册失败";
      } finally {
        busy.value = false;
      }
    }

    function showRow(row) {
      frames.value = [{
        index: row.frame_index,
        kind: "I",
        disposition: row.reason_code ? "quarantine" : "ledger",
        summary: row.value_text || row.reason_text,
        reason_code: row.reason_code || "",
        reason_text: row.reason_text || "",
        type_name: row.type_name || "",
        cot_name: row.cot_name || "",
        ioa: row.ioa,
        hex_slice: row.hex_slice || "",
        objects: [],
      }];
    }

    onMounted(async () => {
      tick();
      timer = setInterval(tick, 1000);
      if (!token.value) return;
      try {
        me.value = await api("/api/gate/me");
        await refresh();
      } catch (err) {
        error.value = err.message || "";
      }
    });
    onBeforeUnmount(() => clearInterval(timer));

    return {
      badge, pin, me, stations, inbox, telemetry, quarantine, links, wrapReadings, frames,
      batchNo, hexBody, note, selected, clock, error, notice, busy, signedIn,
      visibleTelemetry, visibleQuarantine, linkHint, selectedBay, wrapLamp, wrapConsistency,
      wrapByCa, lampText, lampClass, wrapStateText, phaseText, linkOf,
      enter, logout, chooseBay, fillSample, armWrap, preview, ingest, showRow,
    };
  },
  template: `
    <div v-if="!signedIn" class="login-layer">
      <form class="login-card" @submit.prevent="enter">
        <h1>脉冲网远动调度台</h1>
        <p>IEC 60870-5-104 · 工牌进入当班</p>
        <label>工牌<input v-model="badge" autocomplete="username"/></label>
        <label>口令<input v-model="pin" type="password" autocomplete="current-password"/></label>
        <button class="primary" :disabled="busy">进入调度台</button>
        <div class="error">{{ error }}</div>
      </form>
    </div>
    <div v-else class="console">
      <header class="status">
        <div class="brand">
          <strong>脉冲网远动调度台</strong>
          <span>{{ me.display }} · {{ me.shift_name }} · {{ me.bay_scope }} · {{ clock }}</span>
        </div>
        <div class="pills">
          <span class="pill wrap-lamp" :class="lampClass(wrapLamp.state)" :title="wrapLamp.text">
            <i class="lamp-dot"></i>{{ wrapLamp.text }}
          </span>
          <span class="pill">遥测 {{ telemetry.length }}</span>
          <span class="pill">隔离 {{ quarantine.length }}</span>
          <span class="pill">链路 {{ links.length }}</span>
          <button @click="logout">交班</button>
        </div>
      </header>
      <aside class="bay">
        <h2>间隔树</h2>
        <div v-for="station in stations" :key="station.code">
          <div class="tree-station">
            {{ station.name }} · 公共地址 {{ station.common_addr }} · {{ station.link_phase }}
            <span class="tree-lamp" :class="lampClass(linkOf(station.common_addr).forward_state)">
              <i class="lamp-dot"></i>{{ lampText(linkOf(station.common_addr).forward_state) }}
            </span>
          </div>
          <div v-for="bay in station.bays" :key="bay.code" class="tree-bay" :class="{active: selected===bay.code}" @click="chooseBay(station, bay)">
            {{ bay.name }} · {{ bay.voltage_kv }}kV
            <div v-for="point in bay.points" :key="point.ioa" class="tree-point">{{ point.ioa }} {{ point.name }}</div>
          </div>
        </div>
      </aside>
      <section class="center">
        <div class="pane">
          <h2>帧入册台</h2>
          <div class="form">
            <div class="rule-banner">
              <b>pulsegrid-09 现行口径（甲路径·唯一写入口）</b>
              序号回绕禁当全新前进：翻零保护带内与旧纪元遥测指纹同构的旧编号帧整帧拒丢，遥测册原值冻结，只记 SEQ_WRAP_OLD 拒收审计。
            </div>
            <div class="rowline">
              <input class="grow" v-model="batchNo" placeholder="批次号"/>
              <button @click="fillSample">填入接地刀样例</button>
              <button class="wrap-btn" :disabled="busy" @click="armWrap">装定 PG-WRAP-09 现场</button>
            </div>
            <textarea v-model="hexBody" placeholder="68 开头的 104 十六进制"></textarea>
            <input v-model="note" placeholder="备注，可写公共地址11"/>
            <div class="muted">{{ linkHint }}</div>
            <div class="rowline">
              <button :disabled="busy" @click="preview">预览</button>
              <button class="primary" :disabled="busy" @click="ingest">入册</button>
            </div>
            <div class="error">{{ error }}</div>
            <div class="notice">{{ notice }}</div>
            <div class="muted">最近入箱 {{ inbox.length }} 批</div>
            <div v-for="row in inbox" :key="row.id" class="tree-point">{{ row.batch_no }} · {{ row.frame_count }} 帧 · {{ row.note }}</div>
          </div>
        </div>
        <div class="pane">
          <h2>即时译码</h2>
          <div class="decode">
            <div v-if="!frames.length" class="empty">预览或入册后，帧裁决显示在这里。</div>
            <article v-for="frame in frames" :key="frame.index + '-' + (frame.hex_slice || '')" class="frame">
              <div :class="frame.disposition === 'quarantine' ? 'bad' : (frame.disposition === 'link' ? 'linkish' : 'ok')">
                #{{ frame.index }} {{ frame.kind }} · {{ frame.disposition === 'ledger' ? '入册' : (frame.disposition === 'link' ? '链路' : '隔离') }}
                <span v-if="frame.wrap_phase" class="wrap-tag" :class="lampClass(frame.lamp)">{{ phaseText(frame.wrap_phase) }} · {{ lampText(frame.lamp) }}</span>
              </div>
              <div>{{ frame.summary }}</div>
              <div class="muted" v-if="frame.type_name">{{ frame.type_name }} · {{ frame.cot_name }} · IOA {{ frame.ioa }}<template v-if="frame.era"> · 纪元 {{ frame.era }}</template></div>
              <div class="bad" v-if="frame.reason_text">{{ frame.reason_text }}</div>
              <div class="hex" v-if="frame.hex_slice">{{ frame.hex_slice }}</div>
            </article>
          </div>
        </div>
      </section>
      <section class="dock">
        <div class="dock-col">
          <h2>遥测册</h2>
          <table>
            <thead><tr><th>间隔</th><th>点号</th><th>纪元</th><th>值</th><th>品质</th><th>原因</th></tr></thead>
            <tbody>
              <tr v-for="row in visibleTelemetry" :key="row.id" @click="showRow(row)">
                <td>{{ row.bay_code }}</td>
                <td>{{ row.ioa }}</td>
                <td class="era-cell">{{ row.era ?? 0 }}</td>
                <td>{{ row.value_text }}</td>
                <td>{{ row.quality }}</td>
                <td>{{ row.cot_name }}</td>
              </tr>
            </tbody>
          </table>
          <div v-if="!visibleTelemetry.length" class="empty">这一侧还没有入册值。</div>
        </div>
        <div class="dock-col">
          <h2>隔离廊 · 旧序拒收审计</h2>
          <table>
            <thead><tr><th>批次</th><th>原因</th><th>说明</th></tr></thead>
            <tbody>
              <tr v-for="row in visibleQuarantine" :key="row.id" @click="showRow(row)">
                <td>{{ row.batch_no }}</td>
                <td class="bad">{{ row.reason_code }}</td>
                <td>{{ row.reason_text }}</td>
              </tr>
            </tbody>
          </table>
          <div v-if="!visibleQuarantine.length" class="empty">隔离廊是空的。</div>
        </div>
        <div class="dock-col">
          <h2>链路窗 · 回绕同源读数</h2>
          <table>
            <thead><tr><th>对端</th><th>纪元</th><th>相位</th><th>待收</th><th>积压</th><th>前进指示</th></tr></thead>
            <tbody>
              <tr v-for="row in links" :key="row.common_addr" :class="lampClass(row.forward_state)">
                <td>{{ row.peer_name }}</td>
                <td class="era-cell">{{ row.era ?? 0 }}</td>
                <td>{{ row.phase }}</td>
                <td>{{ row.expected_ns }}</td>
                <td>{{ row.unacked }}</td>
                <td><span class="lamp" :class="lampClass(row.forward_state)"><i class="lamp-dot"></i>{{ lampText(row.forward_state) }}</span></td>
              </tr>
            </tbody>
          </table>
          <div class="wrap-source">
            <div v-for="w in wrapReadings" :key="'wrap-' + w.common_addr" class="wrap-source-row">
              <span :class="w.consistent ? 'ok' : 'bad'">{{ w.consistent ? '● 同源一致' : '● 读数不一致' }}</span>
              CA{{ w.common_addr }} {{ wrapStateText(w.wrap_state) }} · 册 {{ w.ledger_count }} 行 · 幽灵重复 {{ w.ghost_duplicate_rows }} · 拒收 {{ w.wrap_rejected }}
            </div>
            <div class="wrap-consistency" :class="wrapConsistency.ok ? 'ok' : 'bad'">{{ wrapConsistency.text }}</div>
          </div>
        </div>
      </section>
    </div>
  `,
}).mount("#app");
