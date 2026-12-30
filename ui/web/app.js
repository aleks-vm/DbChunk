/* global window, document, fetch, Blob, URL, setTimeout, clearTimeout */

(function () {
  "use strict";

  const $ = (id) => document.getElementById(id);

  const TERMINAL = new Set(["completed", "failed", "cancelled"]);

  const DEFAULT_PLAN = `# DbChunk comparison plan (edit DSNs, tables and options as needed).
# Credentials are sent to the local MCP server; they are redacted from its
# audit log, responses and error messages.
source:
  dsn: postgresql://postgres:pg@localhost:5432/postgres
  table: t1

target:
  dsn: postgresql://postgres:pg@localhost:5432/postgres
  table: t2

key: [id]
columns: "*"
mode: strict

partitioning:
  strategy: auto
  count: 4

batch_size: 5000
parallelism: 4
`;

  const state = {
    nextId: 1,
    jobId: null,
    job: null,
    running: false,
    pollTimer: null,
    pollGeneration: 0,
    diffRequest: 0,
    diffOffset: 0,
    diffTotal: 0,
    diffLimit: 100,
    selectedRowIndex: null,
  };

  // -------------------------------------------------------------------------
  // Transport: Tauri command when running in the desktop shell, fetch otherwise
  // -------------------------------------------------------------------------

  function tauriInvoke() {
    const tauri = window.__TAURI__;
    if (tauri && tauri.core && typeof tauri.core.invoke === "function") {
      return tauri.core.invoke.bind(tauri.core);
    }
    if (tauri && typeof tauri.invoke === "function") {
      return tauri.invoke.bind(tauri);
    }
    return null;
  }

  function errText(err) {
    if (err instanceof Error) return err.message;
    if (typeof err === "string") return err;
    try {
      return JSON.stringify(err);
    } catch (_e) {
      return String(err);
    }
  }

  function endpointValue() {
    return $("endpoint").value.trim();
  }

  async function postRpc(endpoint, payload) {
    const body = JSON.stringify(payload);
    const invoke = tauriInvoke();
    if (invoke) {
      const text = await invoke("mcp_request", {
        endpoint,
        method: "POST",
        body,
      });
      try {
        return JSON.parse(text);
      } catch (_e) {
        throw new Error(`invalid JSON response from MCP server: ${String(text).slice(0, 300)}`);
      }
    }

    // Browser fallback (same-origin proxy or a server configured with CORS).
    const response = await fetch(endpoint, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body,
    });
    const text = await response.text();
    let parsed;
    try {
      parsed = JSON.parse(text);
    } catch (_e) {
      throw new Error(`HTTP ${response.status}: ${text.slice(0, 300)}`);
    }
    if (!response.ok) {
      const retry = response.headers.get("Retry-After");
      let message = `HTTP ${response.status}`;
      if (parsed && parsed.error && parsed.error.message) {
        message += `: ${parsed.error.message}`;
      }
      if (retry) message += ` (retry after ${retry}s)`;
      throw new Error(message);
    }
    return parsed;
  }

  async function rpc(method, params) {
    const endpoint = endpointValue();
    if (!endpoint) throw new Error("MCP endpoint is empty");
    const id = state.nextId;
    state.nextId += 1;
    const response = await postRpc(endpoint, {
      jsonrpc: "2.0",
      id,
      method,
      params: params || {},
    });
    if (response && response.error) {
      const code = response.error.code;
      const message = response.error.message || "unknown error";
      throw new Error(`JSON-RPC ${code}: ${message}`);
    }
    if (!response || response.result === undefined) {
      throw new Error("empty JSON-RPC response");
    }
    return response.result;
  }

  async function callTool(name, args) {
    const result = await rpc("tools/call", {
      name,
      arguments: args || {},
    });
    const content = Array.isArray(result && result.content) ? result.content : [];
    const text = content
      .filter((item) => item && item.type === "text")
      .map((item) => item.text || "")
      .join("\n");
    if (result && result.isError) {
      throw new Error(text || `tool ${name} failed`);
    }
    try {
      return JSON.parse(text);
    } catch (_e) {
      return { raw: text };
    }
  }

  // -------------------------------------------------------------------------
  // UI helpers
  // -------------------------------------------------------------------------

  function setBanner(message, kind) {
    const banner = $("banner");
    banner.textContent = message;
    banner.className = "banner" + (kind ? ` ${kind}` : "");
  }

  function showTab(name) {
    document.querySelectorAll(".tab").forEach((btn) => {
      const active = btn.dataset.tab === name;
      btn.classList.toggle("active", active);
      btn.setAttribute("aria-selected", active ? "true" : "false");
    });
    document.querySelectorAll(".tab-panel").forEach((panel) => {
      panel.classList.toggle("active", panel.id === `tab-${name}`);
    });
  }

  function setRunning(running) {
    state.running = running;
    $("compareBtn").disabled = running;
    $("cancelBtn").disabled = !running || !state.jobId;
  }

  function statusBadgeClass(status) {
    switch (status) {
      case "completed":
        return "badge completed";
      case "failed":
        return "badge failed";
      case "cancelled":
        return "badge cancelled";
      case "queued":
      case "running":
      case "starting":
        return "badge running";
      case "cancelling":
        return "badge cancelling";
      default:
        return "badge muted";
    }
  }

  function updateBadge(status) {
    const badge = $("jobBadge");
    badge.textContent = status || "no job";
    badge.className = statusBadgeClass(status);
    $("jobStatus").textContent = status || "—";
  }

  function renderConnections(connections) {
    const box = $("connections");
    box.replaceChildren();
    if (!Array.isArray(connections) || connections.length === 0) {
      box.textContent = "No connections configured on the server.";
      return;
    }
    connections.forEach((conn) => {
      const item = document.createElement("div");
      item.className = "connection-item";

      const name = document.createElement("div");
      name.className = "connection-name";
      name.textContent = conn.name + (conn.dialect ? ` · ${conn.dialect}` : "");
      item.appendChild(name);

      if (conn.description) {
        const desc = document.createElement("div");
        desc.className = "connection-dsn";
        desc.textContent = conn.description;
        item.appendChild(desc);
      }

      const dsn = document.createElement("div");
      dsn.className = "connection-dsn";
      dsn.textContent = conn.dsn || "";
      item.appendChild(dsn);

      box.appendChild(item);
    });
  }

  async function refreshConnections(quiet) {
    const button = $("refreshConnectionsBtn");
    if (!quiet) button.disabled = true;
    try {
      const result = await callTool("list_connections", {});
      renderConnections(result.connections);
      return true;
    } catch (err) {
      if (!quiet) {
        $("connections").textContent = "Failed to load connections: " + errText(err);
        setBanner("Could not list connections: " + errText(err), "error");
      }
      return false;
    } finally {
      if (!quiet) button.disabled = false;
    }
  }

  async function checkServer(quiet) {
    const button = $("pingBtn");
    if (!quiet) button.disabled = true;
    try {
      const init = await rpc("initialize", {
        protocolVersion: "2025-03-26",
        capabilities: {},
        clientInfo: { name: "dbchunk-ui", version: "0.1.0" },
      });
      const info = (init && init.serverInfo) || {};
      const label = [info.name || "dbchunk", info.version].filter(Boolean).join(" ");
      setBanner(`Connected to ${label} (MCP protocol ${init.protocolVersion || "?"}).`, "ok");
      await refreshConnections(quiet);
      return true;
    } catch (err) {
      if (!quiet) setBanner("MCP server unreachable: " + errText(err), "error");
      return false;
    } finally {
      if (!quiet) button.disabled = false;
    }
  }

  // -------------------------------------------------------------------------
  // Job lifecycle and polling
  // -------------------------------------------------------------------------

  function renderJob(status) {
    state.job = status;
    const progress = status.progress || {};
    const done = Number(progress.done || 0);
    const skipped = Number(progress.skipped || 0);
    const failed = Number(progress.failed || 0);
    const total = Number(progress.total || 0);
    const completedPartitions = done + skipped + failed;
    const isTerminal = TERMINAL.has(status.status);
    const displayStatus =
      status.cancel_requested && !isTerminal ? "cancelling" : status.status || "unknown";

    updateBadge(displayStatus);
    $("jobId").textContent = status.job_id || "—";
    $("jobTables").textContent =
      status.source_table || status.target_table
        ? `${status.source_table || "?"} → ${status.target_table || "?"}`
        : "—";
    $("jobTables").title = status.output ? `Diff output: ${status.output}` : "";
    $("jobHash").textContent = status.plan_hash || "—";
    $("jobHash").title = status.plan_hash || "";

    const diffCount =
      progress.diffs_total !== undefined && progress.diffs_total !== null
        ? progress.diffs_total
        : status.written !== undefined && status.written !== null
          ? status.written
          : 0;
    $("jobDiffs").textContent = String(diffCount);
    $("jobRows").textContent = `${progress.rows_left || 0} / ${progress.rows_right || 0}`;
    $("jobMatched").textContent = String(progress.matched_rows || 0);
    $("jobPartitions").textContent =
      total > 0
        ? `${completedPartitions}/${total} (${progress.in_progress || 0} running)`
        : completedPartitions > 0
          ? String(completedPartitions)
          : "0";

    let percent;
    if (total > 0) {
      percent = Math.min(100, Math.round((completedPartitions / total) * 100));
    } else {
      percent = status.status === "completed" ? 100 : 0;
    }
    $("progressBar").style.width = `${percent}%`;
    $("progressText").textContent =
      total > 0 ? `${percent}% · ${completedPartitions}/${total} partitions` : `${percent}%`;

    const errorBox = $("jobError");
    if (status.error) {
      errorBox.textContent = status.error;
      errorBox.classList.remove("hidden");
    } else {
      errorBox.textContent = "";
      errorBox.classList.add("hidden");
    }

    const warnings = Array.isArray(progress.warnings) ? progress.warnings : [];
    const warningsBox = $("warningsBox");
    const warningsList = $("warningsList");
    warningsList.replaceChildren();
    warnings.forEach((warning) => {
      const li = document.createElement("li");
      li.textContent = String(warning);
      warningsList.appendChild(li);
    });
    $("warningsCount").textContent = String(warnings.length);
    warningsBox.classList.toggle("hidden", warnings.length === 0);
  }

  function stopPolling() {
    state.pollGeneration += 1;
    if (state.pollTimer !== null) {
      clearTimeout(state.pollTimer);
      state.pollTimer = null;
    }
  }

  function startPolling() {
    stopPolling();
    const generation = state.pollGeneration;
    const jobId = state.jobId;
    if (!jobId) return;

    const tick = async () => {
      if (generation !== state.pollGeneration || state.jobId !== jobId) return;
      try {
        const status = await callTool("get_status", { job_id: jobId });
        if (generation !== state.pollGeneration || state.jobId !== jobId) return;
        renderJob(status);
        if (TERMINAL.has(status.status)) {
          state.pollTimer = null;
          onJobFinished(status);
          return;
        }
        state.pollTimer = setTimeout(tick, 1000);
      } catch (err) {
        if (generation !== state.pollGeneration || state.jobId !== jobId) return;
        setBanner("Status polling failed: " + errText(err), "error");
        state.pollTimer = setTimeout(tick, 3000);
      }
    };
    tick();
  }

  function onJobFinished(status) {
    setRunning(false);
    const progress = status.progress || {};
    const diffs =
      progress.diffs_total !== undefined && progress.diffs_total !== null
        ? progress.diffs_total
        : status.written || 0;
    if (status.status === "failed") {
      setBanner("Job failed: " + (status.error || "unknown error"), "error");
    } else if (status.status === "cancelled") {
      setBanner(`Job cancelled after ${diffs} differences.`, "");
      loadDiffs(0);
    } else {
      const parts = [`Comparison completed: ${diffs} differences.`];
      if (status.output) parts.push(`Output: ${status.output}`);
      if (status.report) parts.push(`Report: ${status.report}`);
      setBanner(parts.join(" "), "ok");
      loadDiffs(0);
    }
  }

  async function startComparison() {
    const plan = $("plan").value.trim();
    if (!plan) {
      setBanner("Plan is empty — paste or load a plan first.", "error");
      return;
    }
    const args = { plan };
    const output = $("output").value.trim();
    if (output) args.output = output;
    const checkpoint = $("checkpoint").value.trim();
    if (checkpoint) args.checkpoint_dir = checkpoint;
    const report = $("report").value.trim();
    if (report) args.report = report;

    stopPolling();
    state.jobId = null;
    state.selectedRowIndex = null;
    state.diffRequest += 1;
    clearExplain();
    resetDiffView();
    $("reportPreview").textContent = "No report generated yet.";
    setRunning(true);
    $("cancelBtn").disabled = true;
    updateBadge("starting");
    setBanner("Submitting comparison plan…", "");

    try {
      const result = await callTool("compare", args);
      state.jobId = result.job_id;
      renderJob({
        job_id: result.job_id,
        status: result.status || "queued",
        source_table: result.source_table,
        target_table: result.target_table,
        plan_hash: result.plan_hash,
        output: result.output,
        report: result.report,
        written: 0,
        error: null,
        cancel_requested: false,
        progress: {},
      });
      setRunning(true);
      $("cancelBtn").disabled = false;
      setBanner(`Job ${result.job_id} started.`, "ok");
      startPolling();
    } catch (err) {
      setRunning(false);
      updateBadge(null);
      $("jobId").textContent = "—";
      setBanner("Failed to start comparison: " + errText(err), "error");
    }
  }

  async function cancelJob() {
    if (!state.jobId) return;
    $("cancelBtn").disabled = true;
    try {
      const result = await callTool("cancel_job", { job_id: state.jobId });
      if (result.cancel_requested) {
        updateBadge("cancelling");
        setBanner("Cancellation requested; waiting for the job to stop…", "");
      } else {
        setBanner(`Job is already ${result.status}.`, "");
      }
    } catch (err) {
      setBanner("Could not cancel job: " + errText(err), "error");
      $("cancelBtn").disabled = false;
    }
  }

  // -------------------------------------------------------------------------
  // Differences table, filtering, pagination and explain
  // -------------------------------------------------------------------------

  function resetDiffView() {
    $("diffBody").replaceChildren();
    $("diffMeta").textContent = "Run a comparison to load diff records.";
    $("diffPrevBtn").disabled = true;
    $("diffNextBtn").disabled = true;
    state.diffOffset = 0;
    state.diffTotal = 0;
  }

  function formatValue(value) {
    if (value === null || value === undefined) return "—";
    if (typeof value === "string") return value;
    try {
      return JSON.stringify(value);
    } catch (_e) {
      return String(value);
    }
  }

  function clearExplain() {
    $("explainTitle").textContent = "No diff selected";
    $("explainText").textContent = "";
    $("explainJson").textContent = "";
  }

  function diffTitle(record) {
    const parts = [`row_index ${record.row_index}`, record.diff_type];
    if (record.column) parts.push(`column ${record.column}`);
    if (record.severity) parts.push(record.severity);
    return parts.join(" · ");
  }

  async function explainDiff(record) {
    state.selectedRowIndex = record.row_index;
    showTab("explain");
    $("explainTitle").textContent = diffTitle(record);
    $("explainText").textContent = record.explanation || "";
    $("explainJson").textContent = JSON.stringify(record, null, 2);
    const jobId = state.jobId;
    if (!jobId) return;
    try {
      const result = await callTool("explain_diff", {
        job_id: jobId,
        row_index: record.row_index,
      });
      if (
        state.selectedRowIndex !== record.row_index ||
        state.jobId !== jobId ||
        !result ||
        !result.diff
      ) {
        return;
      }
      $("explainTitle").textContent = diffTitle(result.diff);
      $("explainText").textContent = result.explanation || "";
      $("explainJson").textContent = JSON.stringify(result.diff, null, 2);
    } catch (_err) {
      // The locally loaded record already contains the same explanation and JSON.
    }
  }

  function renderDiffs(result) {
    const body = $("diffBody");
    body.replaceChildren();
    const diffs = Array.isArray(result.diffs) ? result.diffs : [];
    const total = Number(result.total || 0);
    const offset = Number(result.offset || 0);
    const returned = Number(result.returned || diffs.length);
    state.diffOffset = offset;
    state.diffTotal = total;
    state.diffLimit = Number(result.limit || state.diffLimit);

    if (total === 0) {
      const tr = document.createElement("tr");
      tr.className = "empty-row";
      const td = document.createElement("td");
      td.colSpan = 8;
      td.textContent = "No matching differences.";
      tr.appendChild(td);
      body.appendChild(tr);
      $("diffMeta").textContent = "0 matching records.";
    } else {
      $("diffMeta").textContent =
        returned > 0
          ? `Showing ${offset + 1}–${offset + returned} of ${total} matching records.`
          : `No records on this page (${total} matching records).`;
    }

    diffs.forEach((record) => {
      const tr = document.createElement("tr");
      tr.tabIndex = 0;
      tr.title = "Click to explain this difference";
      if (record.row_index === state.selectedRowIndex) {
        tr.classList.add("selected");
      }
      const cells = [
        String(record.row_index),
        String(record.diff_type),
        String(record.partition),
        JSON.stringify(record.key === undefined ? null : record.key),
        record.column === null || record.column === undefined ? "—" : String(record.column),
        formatValue(record.left),
        formatValue(record.right),
        record.explanation || "",
      ];
      cells.forEach((text, index) => {
        const td = document.createElement("td");
        td.textContent = text;
        if (index === 3 || index === 5 || index === 6) {
          td.classList.add("cell-wrap");
        }
        if (index === 7) {
          td.classList.add("explain-cell");
        }
        tr.appendChild(td);
      });
      const select = () => {
        body.querySelectorAll("tr.selected").forEach((row) => row.classList.remove("selected"));
        tr.classList.add("selected");
        explainDiff(record);
      };
      tr.addEventListener("click", select);
      tr.addEventListener("keydown", (event) => {
        if (event.key === "Enter" || event.key === " ") {
          event.preventDefault();
          select();
        }
      });
      body.appendChild(tr);
    });

    $("diffPrevBtn").disabled = offset <= 0;
    $("diffNextBtn").disabled = returned === 0 || offset + returned >= total;
  }

  async function loadDiffs(offset) {
    if (!state.jobId) {
      setBanner("Run a comparison first.", "error");
      return;
    }
    let limit = parseInt($("diffLimit").value, 10);
    if (!Number.isFinite(limit) || limit < 1) limit = 100;
    if (limit > 1000) limit = 1000;
    $("diffLimit").value = String(limit);

    const args = {
      job_id: state.jobId,
      offset: Math.max(0, offset || 0),
      limit,
    };
    const diffType = $("diffType").value;
    if (diffType) args.diff_type = diffType;
    const column = $("diffColumn").value.trim();
    if (column) args.column = column;

    const request = ++state.diffRequest;
    $("diffMeta").textContent = "Loading differences…";
    try {
      const result = await callTool("get_diffs", args);
      if (request !== state.diffRequest) return;
      renderDiffs(result);
    } catch (err) {
      if (request !== state.diffRequest) return;
      $("diffMeta").textContent = "Failed to load differences.";
      setBanner("Failed to load differences: " + errText(err), "error");
    }
  }

  // -------------------------------------------------------------------------
  // Reports
  // -------------------------------------------------------------------------

  async function generateReport() {
    if (!state.jobId) {
      setBanner("Run a comparison first.", "error");
      return;
    }
    const args = {
      job_id: state.jobId,
      format: $("reportFormat").value,
    };
    const output = $("reportOutput").value.trim();
    if (output) args.output = output;
    const preview = $("reportPreview");
    preview.textContent = "Generating report…";
    try {
      const result = await callTool("generate_report", args);
      preview.textContent =
        typeof result.report === "string" ? result.report : JSON.stringify(result, null, 2);
      if (result.output) {
        setBanner(`Report written to ${result.output}`, "ok");
      } else {
        setBanner(`Generated ${result.format || args.format} report for job ${result.job_id}.`, "ok");
      }
    } catch (err) {
      preview.textContent = "Report generation failed: " + errText(err);
      setBanner("Report generation failed: " + errText(err), "error");
    }
  }

  // -------------------------------------------------------------------------
  // Plan file handling
  // -------------------------------------------------------------------------

  async function loadPlanFile(event) {
    const input = event.target;
    const file = input.files && input.files[0];
    if (!file) return;
    try {
      const text = await file.text();
      $("plan").value = text;
      setBanner(`Loaded plan ${file.name}.`, "ok");
    } catch (err) {
      setBanner("Could not read plan file: " + errText(err), "error");
    } finally {
      input.value = "";
    }
  }

  function savePlanFile() {
    const text = $("plan").value;
    if (!text.trim()) {
      setBanner("Nothing to save — the plan is empty.", "error");
      return;
    }
    const blob = new Blob([text], { type: "text/yaml;charset=utf-8" });
    const url = URL.createObjectURL(blob);
    const anchor = document.createElement("a");
    anchor.href = url;
    anchor.download = "dbchunk-plan.yaml";
    document.body.appendChild(anchor);
    anchor.click();
    anchor.remove();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
    setBanner("Plan saved as dbchunk-plan.yaml.", "ok");
  }

  function resetPlan() {
    $("plan").value = DEFAULT_PLAN;
    setBanner("Plan reset to the default template.", "");
  }

  // -------------------------------------------------------------------------
  // Wiring
  // -------------------------------------------------------------------------

  function init() {
    $("plan").value = DEFAULT_PLAN;
    resetDiffView();
    clearExplain();

    $("pingBtn").addEventListener("click", () => checkServer(false));
    $("refreshConnectionsBtn").addEventListener("click", () => refreshConnections(false));
    $("compareBtn").addEventListener("click", startComparison);
    $("cancelBtn").addEventListener("click", cancelJob);
    $("loadDiffsBtn").addEventListener("click", () => loadDiffs(0));
    $("diffPrevBtn").addEventListener("click", () => {
      loadDiffs(Math.max(0, state.diffOffset - state.diffLimit));
    });
    $("diffNextBtn").addEventListener("click", () => {
      loadDiffs(state.diffOffset + state.diffLimit);
    });
    $("diffColumn").addEventListener("keydown", (event) => {
      if (event.key === "Enter") {
        event.preventDefault();
        loadDiffs(0);
      }
    });
    $("diffType").addEventListener("change", () => {
      if (state.jobId) loadDiffs(0);
    });
    $("generateReportBtn").addEventListener("click", generateReport);
    $("planFile").addEventListener("change", loadPlanFile);
    $("savePlanBtn").addEventListener("click", savePlanFile);
    $("resetPlanBtn").addEventListener("click", resetPlan);

    document.querySelectorAll(".tab").forEach((btn) => {
      btn.addEventListener("click", () => showTab(btn.dataset.tab));
    });

    $("endpoint").addEventListener("keydown", (event) => {
      if (event.key === "Enter") {
        event.preventDefault();
        checkServer(false);
      }
    });

    // Best-effort startup probe; stay quiet if no server is running yet.
    checkServer(true);
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();
