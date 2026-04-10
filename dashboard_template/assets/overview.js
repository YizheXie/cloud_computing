const summary = window.DASHBOARD_SUMMARY;

function renderTable(targetId, rows, headers) {
  const root = document.getElementById(targetId);
  const head = headers.map((item) => `<th>${item.label}</th>`).join("");
  const body = rows.map((row) => `
    <tr>
      ${headers.map((item) => {
        const value = row[item.key];
        if (item.key === "matched") {
          const cls = value === "PASS" ? "status-pass" : "status-fail";
          return `<td class="${cls}">${value}</td>`;
        }
        return `<td>${value}</td>`;
      }).join("")}
    </tr>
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

document.getElementById("hero-title").textContent = "Overview";
document.getElementById("hero-subtitle").textContent = summary.subtitle;
document.getElementById("kpi-cards").innerHTML = summary.kpis.map((item) => `
  <div class="card">
    <div class="label">${item.label}</div>
    <div class="value">${item.value}</div>
    <div class="hint">${item.hint}</div>
  </div>
`).join("");
document.getElementById("highlights").innerHTML = summary.highlights.map((item) => `<div class="tag">${item}</div>`).join("");

renderTable("setup-table", summary.setupRows, [
  { key: "field", label: "Field" },
  { key: "value", label: "Value" },
]);

renderTable("validation-table", summary.validationRows, [
  { key: "query", label: "Query" },
  { key: "matched", label: "Matched" },
  { key: "expected_rows", label: "Expected Rows" },
  { key: "actual_rows", label: "Actual Rows" },
]);
