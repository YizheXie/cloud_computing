const summary = window.DASHBOARD_SUMMARY;

function renderTable(targetId, rows, headers) {
  const root = document.getElementById(targetId);
  const head = headers.map((item) => `<th>${item.label}</th>`).join("");
  const body = rows.map((row) => `
    <tr>${headers.map((item) => `<td>${row[item.key]}</td>`).join("")}</tr>
  `).join("");
  root.innerHTML = `
    <div class="table-wrap">
      <table>
        <thead><tr>${head}</tr></thead>
        <tbody>${body}</tbody>
      </table>
    </div>
  `;
}

document.getElementById("hero-title").textContent = "Results & Comparison";
document.getElementById("hero-subtitle").textContent = summary.subtitle;
document.getElementById("figure-grid").innerHTML = summary.figures.map((item) => `
  <div class="figure-card">
    <h2>${item.title}</h2>
    <img src="${item.path}" alt="${item.title}">
  </div>
`).join("");

renderTable("performance-table", summary.performanceRows, [
  { key: "query", label: "Query" },
  { key: "micro_batches", label: "Micro-batches" },
  { key: "avg_processed_rows_per_second", label: "Avg Processed Rows/s" },
  { key: "min_processed_rows_per_second", label: "Min Processed Rows/s" },
  { key: "max_processed_rows_per_second", label: "Max Processed Rows/s" },
  { key: "avg_trigger_ms", label: "Avg Trigger ms" },
  { key: "batch_runtime_seconds", label: "Batch Runtime s" },
  { key: "batch_rows_per_second", label: "Batch Rows/s" },
]);
