"use strict";
const table = document.querySelector("table");
const statusLine = document.querySelector('[role="status"]');
for (const button of document.querySelectorAll("button[data-record]")) {
  const output = button.parentElement.querySelector("span");
  const mask = output.textContent;
  const reset = () => {
    output.textContent = mask;
    button.disabled = false;
  };
  window.addEventListener("pagehide", reset);
  button.addEventListener("click", async () => {
    button.disabled = true;
    statusLine.textContent = "";
    try {
      const response = await fetch("/lab/secure-preview/reveal", {
        method: "POST",
        credentials: "same-origin",
        cache: "no-store",
        headers: {"Content-Type": "application/json", "X-CSRF-Token": table.dataset.token},
        body: JSON.stringify({
          settlement_id: button.dataset.record,
          release_id: table.dataset.release,
          purpose_code: table.dataset.purpose
        })
      });
      if (!response.ok) throw new Error();
      const data = await response.json();
      if (data.release_id !== table.dataset.release) throw new Error();
      output.textContent = data.value;
      setTimeout(reset, 15000);
    } catch {
      reset();
      statusLine.textContent = "No se pudo revelar la referencia. Actualiza la página.";
    }
  });
}
