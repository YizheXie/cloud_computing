const summary = window.DASHBOARD_SUMMARY;
const liveData = window.LIVE_DATA;
let index = 0;
let timer = null;
let speed = 4;
const triggerSeconds = Number(summary.triggerSeconds || 5);
const speedMap = {
  1: triggerSeconds * 1000,
  2: (triggerSeconds * 1000) / 2,
  4: (triggerSeconds * 1000) / 4,
  8: (triggerSeconds * 1000) / 8,
};

function byId(id) {
  return document.getElementById(id);
}

function fmtNumber(value) {
  return new Intl.NumberFormat("en-US").format(value);
}

function fmtFloat(value, digits = 2) {
  return Number(value).toLocaleString("en-US", { minimumFractionDigits: digits, maximumFractionDigits: digits });
}

function fmtLocalTime(value) {
  if (!value) return "-";
  return new Date(value).toLocaleString(undefined, {
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hour12: false,
  });
}

function shortWindow(startValue, endValue) {
  if (!startValue) return "-";
  const start = String(startValue);
  const end = String(endValue || "");
  const startShort = start.slice(5, 16);
  const endShort = end ? end.slice(11, 16) : "";
  return endShort ? `${startShort} - ${endShort}` : startShort;
}

function renderQueryTable(batch) {
  const rows = Object.entries(batch.queries).map(([query, stats]) => `
    <tr>
      <td>${query}</td>
      <td>${fmtNumber(stats.cumulativeInputRows)}</td>
      <td>${fmtFloat(stats.processedRowsPerSecond)}</td>
      <td>${fmtNumber(stats.triggerExecutionMs)}</td>
    </tr>
  `).join("");
  byId("query-table").innerHTML = `
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Query</th>
            <th>Cumulative Rows</th>
            <th>Processed Rows/s</th>
            <th>Trigger ms</th>
          </tr>
        </thead>
        <tbody>${rows}</tbody>
      </table>
    </div>
  `;
}

function renderTopProducts(batch) {
  const panel = byId("top-products-panel");
  const order = ["view", "addtocart", "transaction"];
  panel.innerHTML = order.map((eventName) => {
    const section = batch.topProducts[eventName] || { rows: [], window_start: "" };
    const rows = section.rows.map((row) => `
      <tr><td>#${row.rank} Item ${row.itemid}</td><td>${fmtNumber(row.event_count)}</td></tr>
    `).join("");
    return `
      <div class="mini-box">
        <h3>${eventName}</h3>
        <div class="hint">Event Window: ${shortWindow(section.window_start, section.window_end)}</div>
        <div class="table-wrap">
          <table class="list-table">
            <tbody>${rows || '<tr><td>No data</td><td></td></tr>'}</tbody>
          </table>
        </div>
      </div>
    `;
  }).join("");
}

function renderFunnel(batch) {
  const data = batch.funnel || {};
  byId("funnel-panel").innerHTML = `
    <div class="metric-row"><span>Event Window</span><span>${shortWindow(data.window_start, data.window_end)}</span></div>
    <div class="metric-row"><span>View</span><span>${fmtNumber(data.view_count || 0)}</span></div>
    <div class="metric-row"><span>Add to Cart</span><span>${fmtNumber(data.addtocart_count || 0)}</span></div>
    <div class="metric-row"><span>Transaction</span><span>${fmtNumber(data.transaction_count || 0)}</span></div>
    <div class="metric-row"><span>Add Ratio</span><span>${fmtFloat(data.addtocart_rate || 0, 4)}</span></div>
    <div class="metric-row"><span>Txn Ratio</span><span>${fmtFloat(data.transaction_rate || 0, 4)}</span></div>
  `;
}

function renderAnomalies(batch) {
  const rows = (batch.anomalies || []).map((row) => `
    <tr>
      <td>Item ${row.itemid}</td>
      <td>${fmtFloat(row.anomaly_excess, 2)}</td>
    </tr>
  `).join("");
  byId("anomalies-panel").innerHTML = `
    <div class="table-wrap">
      <table class="list-table">
        <thead><tr><th>Item</th><th>Excess</th></tr></thead>
        <tbody>${rows || '<tr><td>No data</td><td></td></tr>'}</tbody>
      </table>
    </div>
  `;
}

function renderCategories(batch) {
  const data = batch.categoryHotness || { rows: [], window_start: "" };
  const rows = (data.rows || []).map((row) => {
    const parent = row.parentid === "" ? "" : ` / ${row.parentid}`;
    return `<tr><td>${row.categoryid}${parent}</td><td>${fmtNumber(row.event_count)}</td></tr>`;
  }).join("");
  byId("category-panel").innerHTML = `
    <div class="hint" style="margin-bottom:10px;">Event Window: ${shortWindow(data.window_start, data.window_end)}</div>
    <div class="table-wrap">
      <table class="list-table">
        <thead><tr><th>Category</th><th>Count</th></tr></thead>
        <tbody>${rows || '<tr><td>No data</td><td></td></tr>'}</tbody>
      </table>
    </div>
  `;
}

function updateButtons() {
  document.querySelectorAll("[data-speed]").forEach((node) => {
    node.classList.toggle("active", Number(node.dataset.speed) === speed);
  });
}

function renderBatch() {
  const batch = liveData.batches[index];
  const processedAt = Object.values(batch.queries)
    .map((stats) => stats.timestamp)
    .filter(Boolean)
    .sort()
    .slice(-1)[0];
  byId("hero-title").textContent = "Real-Time Stream Processing";
  byId("hero-subtitle").textContent = summary.subtitle;
  byId("current-batch").textContent = `${batch.batchId} / ${liveData.totalBatches - 1}`;
  byId("current-rows").textContent = fmtNumber(batch.cumulativeRows);
  byId("current-throughput").textContent = `${fmtFloat(batch.avgProcessedRowsPerSecond)} rows/s`;
  byId("current-trigger").textContent = `${fmtFloat(batch.avgTriggerMs)} ms`;
  byId("processed-at").textContent = fmtLocalTime(processedAt);
  byId("batch-slider").value = String(index);
  const pct = Math.max(0, Math.min(100, (batch.cumulativeRows / liveData.totalRows) * 100));
  byId("progress-bar").style.width = `${pct}%`;
  byId("progress-text").textContent = `${fmtNumber(batch.cumulativeRows)} / ${fmtNumber(liveData.totalRows)}`;
  renderQueryTable(batch);
  renderTopProducts(batch);
  renderFunnel(batch);
  renderAnomalies(batch);
  renderCategories(batch);
}

function stopTimer() {
  if (timer) {
    clearInterval(timer);
    timer = null;
  }
}

function startTimer() {
  stopTimer();
  timer = window.setInterval(() => {
    if (index >= liveData.batches.length - 1) {
      stopTimer();
      return;
    }
    index += 1;
    renderBatch();
  }, speedMap[speed]);
}

function togglePlay() {
  if (timer) {
    stopTimer();
    byId("play-toggle").textContent = "Play";
  } else {
    startTimer();
    byId("play-toggle").textContent = "Pause";
  }
}

function bindEvents() {
  byId("play-toggle").addEventListener("click", togglePlay);
  byId("jump-end").addEventListener("click", () => {
    index = liveData.batches.length - 1;
    renderBatch();
  });
  byId("batch-slider").max = String(liveData.batches.length - 1);
  byId("batch-slider").addEventListener("input", (event) => {
    index = Number(event.target.value);
    renderBatch();
  });
  document.querySelectorAll("[data-speed]").forEach((node) => {
    node.addEventListener("click", () => {
      speed = Number(node.dataset.speed);
      updateButtons();
      if (timer) {
        startTimer();
      }
    });
  });
  updateButtons();
}

bindEvents();
renderBatch();
startTimer();
byId("play-toggle").textContent = "Pause";
