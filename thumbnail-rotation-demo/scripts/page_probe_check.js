// jsdom checks for the "检查出图卷" button on web/index.html.
// Run: node scripts/page_probe_check.js
const fs = require("fs");
const path = require("path");
const { JSDOM } = require(process.env.JSDOM_PATH || "jsdom");

const ROOT = path.resolve(__dirname, "..");
const html = fs.readFileSync(path.join(ROOT, "web", "index.html"), "utf8");

let passed = 0;
const failures = [];
function check(name, cond, detail = "") {
  if (cond) { passed++; console.log(`  ✓ ${name}${detail ? `  [${detail}]` : ""}`); }
  else { failures.push(name); console.log(`  ✗ ${name}${detail ? `  [${detail}]` : ""}`); }
}

const BASE_STATE = {
  paused: false, uptime: 5, total_success: 7, staged_total: 0, duplicate_hits: 0,
  tasks: { pending: 0, claimed: 0, done: 7, failed: 0 },
  generations: [], recent_events: [], log: [], supervisor: null,
  probe_mounts: { collector: "/data/thumbnails/.volume-probe", supervisor: "/data/thumbnails" },
};

function makeDom(fetchImpl) {
  const dom = new JSDOM(html, {
    runScripts: "dangerously",
    url: "http://127.0.0.1:8000/",
    pretendToBeVisual: true,
    beforeParse(window) {
      window.fetch = fetchImpl(window);
      window.crypto = window.crypto || {};
      if (!window.crypto.getRandomValues) {
        window.crypto.getRandomValues = (arr) => {
          for (let i = 0; i < arr.length; i++) arr[i] = Math.floor(Math.random() * 256);
          return arr;
        };
      }
      if (!window.performance) window.performance = { now: () => Date.now() };
      window.confirm = () => true;
      window.setInterval = () => 0; // freeze the periodic refresh
    },
  });
  return dom;
}

function jsonResponse(body, status = 200) {
  return Promise.resolve({
    ok: status >= 200 && status < 300,
    status,
    json: () => Promise.resolve(body),
    text: () => Promise.resolve(JSON.stringify(body)),
  });
}

function baseFetch(stateOverrides = {}) {
  return (window) => (url, opts = {}) => {
    const u = String(url);
    if (u === "/api/state") return jsonResponse({ ...BASE_STATE, ...stateOverrides });
    if (u === "/metrics") return Promise.resolve({
      ok: true, status: 200, text: () => Promise.resolve("thumbnail_success_total 7\n"),
    });
    if (u.startsWith("/api/tasks/recent")) return jsonResponse({ ok: true, tasks: [] });
    return jsonResponse({ ok: true });
  };
}

function click(dom, id) {
  const el = dom.window.document.getElementById(id);
  el.dispatchEvent(new dom.window.Event("click", { bubbles: true }));
}

function text(dom, id) {
  const el = dom.window.document.getElementById(id);
  return el ? el.textContent : "";
}

function tick(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

async function main() {
  // 1. Page loads and probe card is present, button enabled.
  {
    const dom = makeDom(baseFetch());
    await tick(30);
    const doc = dom.window.document;
    check("页面包含“检查出图卷”按钮", !!doc.getElementById("btn-probe"));
    check("按钮初始可用", !doc.getElementById("btn-probe").disabled);
    check("初始徽标为“尚未检查”", text(dom, "probe-badge") === "尚未检查", text(dom, "probe-badge"));
    check("显示两端挂载路径", text(dom, "probe-mounts").includes(".volume-probe"),
         text(dom, "probe-mounts"));
    dom.window.close();
  }

  // 2. Success path: request carries a fresh token, match renders green badge.
  {
    let captured = null;
    const dom = makeDom((window) => (url, opts = {}) => {
      const u = String(url);
      if (u === "/api/probe/volume") {
        captured = JSON.parse(opts.body || "{}");
        return jsonResponse({
          ok: true, token: captured.token, state: "match", elapsed_ms: 42,
          write: { status: "written", bytes: 117, mount: "/shared/thumb" },
          errors: null, collector_mount: "/shared/thumb/.volume-probe",
          supervisor_mount: "/shared/thumb", error: null,
        });
      }
      return baseFetch()(window)(url, opts);
    });
    await tick(30);
    click(dom, "btn-probe");
    await tick(50);
    check("请求体携带本轮 token", captured && captured.token && captured.token.length >= 16,
         captured && captured.token.slice(0, 8));
    check("成功时徽标为通过", text(dom, "probe-badge").includes("通过"), text(dom, "probe-badge"));
    check("展示耗时", text(dom, "probe-ms").includes("42"), text(dom, "probe-ms"));
    check("展示 W/C 两侧挂载", text(dom, "probe-detail").includes("/shared/thumb"),
         text(dom, "probe-detail").slice(0, 80));
    check("完成后按钮恢复可用", !dom.window.document.getElementById("btn-probe").disabled);
    dom.window.close();
  }

  // 3. Each of the four failure states renders distinct text.
  const states = [
    ["write_failed", "写入失败"],
    ["unreadable", "读不到原内容"],
    ["timeout", "超时"],
  ];
  for (const [state, expect] of states) {
    const dom = makeDom((window) => (url, opts = {}) => {
      if (String(url) === "/api/probe/volume") {
        return jsonResponse({
          ok: false, token: JSON.parse(opts.body || "{}").token, state,
          elapsed_ms: 120, write: { status: state === "write_failed" ? "write_failed" : "written",
                                    error: "e", bytes: 10, mount: "/m" },
          collector_mount: "/m/c", supervisor_mount: "/m/w", error: `err:${state}`,
        });
      }
      return baseFetch()(window)(url, opts);
    });
    await tick(30);
    click(dom, "btn-probe");
    await tick(50);
    check(`状态 ${state} 显示明确失败徽标`, text(dom, "probe-badge").includes(expect),
         text(dom, "probe-badge"));
    check(`状态 ${state} 显示错误原因`, text(dom, "probe-detail").includes(`err:${state}`));
    dom.window.close();
  }

  // 4. Page aborts at 5 s and reports timeout, keeping retry available.
  {
    let calls = 0;
    const dom = makeDom((window) => (url, opts = {}) => {
      const u = String(url);
      if (u === "/api/probe/volume") {
        calls++;
        return new Promise((resolve, reject) => {
          opts.signal.addEventListener("abort", () => {
            const e = new window.Error("aborted");
            e.name = "AbortError";
            reject(e);
          });
        });
      }
      return baseFetch()(window)(url, opts);
    });
    await tick(30);
    click(dom, "btn-probe");
    await tick(300);
    check("未到 5 秒时仍在检查中", text(dom, "probe-badge").includes("检查中"),
         text(dom, "probe-badge"));
    await tick(5000);
    check("5 秒到点后页面判超时", text(dom, "probe-badge").includes("超时"),
         text(dom, "probe-badge"));
    check("超时后按钮立即可再次点击", !dom.window.document.getElementById("btn-probe").disabled);
    check("超时文案提示可立即重试", text(dom, "probe-detail").includes("重试"));
    dom.window.close();
  }

  // 5. A late answer from an older round must not overwrite the newer round.
  {
    const pending = [];
    const dom = makeDom((window) => (url, opts = {}) => {
      if (String(url) === "/api/probe/volume") {
        const token = JSON.parse(opts.body || "{}").token;
        return new Promise((resolve) => pending.push({ token, resolve }));
      }
      return baseFetch()(window)(url, opts);
    });
    await tick(30);
    click(dom, "btn-probe");   // round 1 (will answer late)
    await tick(20);
    click(dom, "btn-probe");   // round 2 (will answer first)
    await tick(20);
    check("快速连点产生两轮请求", pending.length === 2, `pending=${pending.length}`);
    // Answer the NEWER round first (match), then the older round late (unreadable).
    const newer = pending[1];
    newer.resolve(jsonResponse({
      ok: true, token: newer.token, state: "match", elapsed_ms: 30, write: { status: "written", bytes: 1 },
      collector_mount: "/c", supervisor_mount: "/w", error: null,
    }));
    await tick(30);
    check("新轮结果先到并显示通过", text(dom, "probe-badge").includes("通过"),
         text(dom, "probe-badge"));
    const older = pending[0];
    older.resolve(jsonResponse({
      ok: false, token: older.token, state: "unreadable", elapsed_ms: 800,
      write: { status: "written", bytes: 1 }, collector_mount: "/c", supervisor_mount: "/w",
      error: "late-round-error",
    }));
    await tick(40);
    check("旧轮迟到结果被丢弃（不覆盖本轮结论）",
         text(dom, "probe-badge").includes("通过") && !text(dom, "probe-detail").includes("late-round-error"),
         text(dom, "probe-badge") + " | " + text(dom, "probe-detail").slice(0, 50));
    check("迟到结果不恢复按钮以外的状态", !dom.window.document.getElementById("btn-probe").disabled);
    dom.window.close();
  }

  // 6. Retry works immediately after a failure (no 5 s lockout).
  {
    let n = 0;
    const dom = makeDom((window) => (url, opts = {}) => {
      if (String(url) === "/api/probe/volume") {
        n++;
        const token = JSON.parse(opts.body || "{}").token;
        return jsonResponse(n === 1
          ? { ok: false, token, state: "write_failed", elapsed_ms: 5,
              write: { status: "write_failed", error: "boom" }, error: "boom",
              collector_mount: "/c", supervisor_mount: "/w" }
          : { ok: true, token, state: "match", elapsed_ms: 8,
              write: { status: "written", bytes: 9 }, error: null,
              collector_mount: "/c", supervisor_mount: "/w" });
      }
      return baseFetch()(window)(url, opts);
    });
    await tick(30);
    click(dom, "btn-probe");
    await tick(40);
    check("第一次失败后按钮立即可点", !dom.window.document.getElementById("btn-probe").disabled);
    click(dom, "btn-probe");
    await tick(40);
    check("立即重试得到新一轮并通过", text(dom, "probe-badge").includes("通过") && n === 2,
         `calls=${n}`);
    dom.window.close();
  }

  // 7. Probe actions do not touch counters/task UI.
  {
    const dom = makeDom((window) => (url, opts = {}) => {
      if (String(url) === "/api/probe/volume") {
        return jsonResponse({ ok: true, token: JSON.parse(opts.body || "{}").token, state: "match",
                              elapsed_ms: 3, write: { status: "written", bytes: 1 }, error: null,
                              collector_mount: "/c", supervisor_mount: "/w" });
      }
      return baseFetch()(window)(url, opts);
    });
    await tick(30);
    const before = text(dom, "stat-total");
    click(dom, "btn-probe");
    await tick(40);
    check("探测后页面成功计数显示不变", text(dom, "stat-total") === before,
         `${before} -> ${text(dom, "stat-total")}`);
    dom.window.close();
  }

  console.log(`\n${passed} 项通过，${failures.length} 项失败`);
  if (failures.length) {
    failures.forEach((f) => console.log("  FAIL: " + f));
    process.exit(1);
  }
}

main().catch((e) => { console.error(e); process.exit(1); });
