(function () {
  const toggle = document.querySelector("[data-nav-toggle]");
  const nav = document.querySelector("[data-nav]");
  if (toggle && nav) {
    toggle.addEventListener("click", function () {
      const open = nav.classList.toggle("open");
      toggle.setAttribute("aria-expanded", open ? "true" : "false");
    });
  }

  const frame = document.querySelector("[data-report-frame]");
  const iframe = document.querySelector("[data-report]");
  const loading = document.querySelector("[data-report-loading]");
  const error = document.querySelector("[data-report-error]");
  if (frame && iframe && loading && error) {
    let settled = false;
    const showError = function () {
      if (settled) return;
      settled = true;
      loading.hidden = true;
      error.hidden = false;
    };
    const showReport = function () {
      if (settled) return;
      settled = true;
      loading.hidden = true;
      error.hidden = true;
    };
    iframe.addEventListener("load", showReport);
    iframe.addEventListener("error", showError);
    window.setTimeout(function () {
      if (!settled) showError();
    }, 20000);
  }

  const status = document.querySelector("[data-api-status]");
  if (status) {
    fetch("/api/health", { headers: { Accept: "application/json" } })
      .then(function (response) {
        if (!response.ok) throw new Error("health " + response.status);
        return response.json();
      })
      .then(function (payload) {
        if (payload.mode === "ready") {
          status.className = "banner banner-ok";
          status.textContent = "The dataset API is configured on this deployment.";
        } else {
          status.className = "banner banner-warn";
          status.textContent =
            "This deployment is in demo mode. The public report is available. Authenticated CSV download stays closed until storage credentials are set.";
        }
      })
      .catch(function () {
        status.className = "banner banner-warn";
        status.textContent =
          "The dataset API did not answer. The public pages on this site do not depend on that check.";
      });
  }
})();
