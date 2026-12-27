/* The global lane drill-down reads only on open or explicit refresh. */
(() => {
  "use strict";
  const id = "#transfer-retry-report";
  const query = selector => document.querySelector(selector);
  const copy = (key, values) => window.t("transferRetry." + key, values);
  let request = null, snapshot = null, pager = null, selected = "";
  const count = group => group.files.length;
  const when = value => value ? new Date(value).toLocaleString(window.raijinLocale?.()) : "—";
  const reasonName = reason => copy("reason." + reason);
  const cell = (row, value) => {
    const field = row.insertCell();
    field.textContent = value;
  };
  function render(reset = false) {
    const modal = query(id);
    if (!modal || modal.classList.contains("hidden")) return;
    for (const node of modal.querySelectorAll("[data-retry-copy]"))
      node.textContent = node.dataset.retryCopy ? copy(node.dataset.retryCopy) : "";
    const filter = modal.querySelector("select");
    filter.replaceChildren(new Option(copy("all"), ""));
    const summary = modal.querySelector("[data-retry-summary]");
    summary.replaceChildren();
    for (const group of snapshot?.groups || []) {
      const label = copy("group", {reason: reasonName(group.reason), count: fmt(count(group)), size: bytes(group.bytes)});
      filter.add(new Option(label, group.reason));
      const line = document.createElement("li");
      line.textContent = label;
      summary.append(line);
    }
    summary.hidden = !snapshot?.groups.length;
    filter.value = selected;
    filter.disabled = !snapshot?.groups.length;
    const rows = selected ? snapshot?.groups.find(group => group.reason === selected)?.files || [] :
      (snapshot?.groups || []).flatMap(group => group.files.map(row => ({...row, reason: group.reason})));
    const stamp = modal.querySelector("[data-retry-stamp]");
    stamp.textContent = snapshot ? copy("asOf", {time: when(snapshot.as_of)}) +
      (snapshot.truncated ? " " + copy("limited", {limit: fmt(snapshot.limit_per_state)}) : "") : "";
    pager.set(rows, {reset});
  }
  async function refresh() {
    if (request) return;
    const controller = new AbortController();
    request = controller;
    const modal = query(id), notice = modal.querySelector("[data-retry-notice]");
    const refreshButton = modal.querySelector("[data-retry-refresh]");
    refreshButton.disabled = true;
    notice.dataset.retryCopy = "loading";
    render();
    try {
      const result = await api("/api/transfer-queue/retries", {signal: controller.signal, globalRead: true});
      if (request !== controller) return;
      snapshot = result;
      if (!snapshot.groups.some(group => group.reason === selected)) selected = "";
      notice.dataset.retryCopy = "";
    } catch {
      if (request === controller) notice.dataset.retryCopy = snapshot ? "stale" : "error";
    } finally {
      if (request === controller) {
        request = null;
        refreshButton.disabled = false;
        render();
      }
    }
  }
  function open() {
    const modal = query(id);
    if (!modal) return;
    if (!pager) {
      pager = RaijinListPagination.mountHeight(modal.querySelector(".transfer-retry-table"), {
        getKey: item => item.id,
        renderRow(item) {
          const row = document.createElement("tr");
          cell(row, item.object_key || "#" + fmt(item.id));
          cell(row, (item.source_name || "—") + " · #" + fmt(item.wave_id));
          window.RaijinPriorityBadge?.markWave(row.cells[1], item);
          cell(row, reasonName(item.reason || selected));
          cell(row, bytes(item.size_bytes));
          cell(row, when(item.retry_at));
          return row;
        },
        renderEmpty(body) {
          if (!snapshot) return;
          cell(body.insertRow(), copy("empty"));
          body.rows[0].cells[0].colSpan = 5;
        },
      });
      modal.querySelector("select").addEventListener("change", event => {
        selected = event.currentTarget.value;
        render(true);
      });
      modal.querySelector("[data-retry-refresh]").addEventListener("click", refresh);
      modal.addEventListener("raijin:modal-closed", () => {
        request?.abort();
        request = null;
        snapshot = null;
        pager.set([], {reset: true});
        selected = "";
      });
      document.addEventListener("raijin:language-changed", () => render());
    }
    openModal(id);
    void refresh();
  }
  document.addEventListener("click", event => {
    if (event.target.closest?.("[data-transfer-retry-open]")) open();
    else if (event.target.closest?.("[data-transfer-retry-close]")) closeModal(id);
  });
})();
