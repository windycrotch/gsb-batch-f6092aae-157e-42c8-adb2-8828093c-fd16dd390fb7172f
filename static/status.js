/* DockDNS sync status poller.
 *
 * Polls /api/status twice per second and updates the sync panel in place so a
 * running round is visible immediately and the terminal state (completion
 * time + success/failure counts) is painted within one second of the round
 * finishing. On the running -> terminal edge it also refreshes the
 * server-rendered domain list and navbar timestamp.
 */
(function () {
  "use strict";

  var POLL_INTERVAL_MS = 500;
  var initialized = false;
  var prevRunning = false;
  var refreshing = false;

  function $(id) {
    return document.getElementById(id);
  }

  function setText(id, value) {
    var node = $(id);
    if (node) {
      node.textContent = value == null ? "" : String(value);
    }
  }

  function formatTime(iso) {
    if (!iso) {
      return "—";
    }
    var d = new Date(iso);
    if (isNaN(d.getTime())) {
      return iso;
    }
    var pad = function (n) {
      return n < 10 ? "0" + n : "" + n;
    };
    return (
      d.getFullYear() +
      "-" +
      pad(d.getMonth() + 1) +
      "-" +
      pad(d.getDate()) +
      " " +
      pad(d.getHours()) +
      ":" +
      pad(d.getMinutes()) +
      ":" +
      pad(d.getSeconds())
    );
  }

  function badgeHtml(status) {
    if (status.running) {
      return (
        '<span class="inline-block h-2.5 w-2.5 animate-pulse rounded-full bg-blue-500"></span>' +
        '<span class="text-blue-600 dark:text-blue-400">同步进行中…</span>'
      );
    }
    if (!status.finishedAt) {
      return (
        '<span class="inline-block h-2.5 w-2.5 rounded-full bg-gray-400"></span>' +
        '<span class="text-gray-500 dark:text-gray-400">等待首次同步</span>'
      );
    }
    if (status.state === "partial") {
      return (
        '<span class="inline-block h-2.5 w-2.5 rounded-full bg-amber-500"></span>' +
        '<span class="text-amber-600 dark:text-amber-400">部分失败（下一轮自动重试）</span>'
      );
    }
    if (status.state === "failed") {
      return (
        '<span class="inline-block h-2.5 w-2.5 rounded-full bg-red-500"></span>' +
        '<span class="text-red-600 dark:text-red-400">同步失败</span>'
      );
    }
    if (status.state === "interrupted") {
      return (
        '<span class="inline-block h-2.5 w-2.5 rounded-full bg-amber-500"></span>' +
        '<span class="text-amber-600 dark:text-amber-400">同步已中断</span>'
      );
    }
    return (
      '<span class="inline-block h-2.5 w-2.5 rounded-full bg-green-500"></span>' +
      '<span class="text-green-600 dark:text-green-400">同步完成</span>'
    );
  }

  function render(status) {
    var panel = $("sync-status-panel");
    if (panel) {
      panel.setAttribute("data-running", status.running ? "true" : "false");
      panel.setAttribute("data-state", status.state || "idle");
    }

    var badge = $("sync-badge");
    if (badge) {
      badge.innerHTML = badgeHtml(status);
    }

    setText("sync-finished-at", formatTime(status.finishedAt));
    setText("navbar-last-update", formatTime(status.finishedAt));
    setText("sync-success-count", status.succeeded || 0);
    setText("sync-failed-count", status.failed || 0);
    setText("sync-total-count", status.total || 0);
    setText("sync-created-count", status.created || 0);
    setText("sync-updated-count", status.updated || 0);
    setText("sync-purged-count", (status.purged || 0) + (status.switchDeleted || 0));
    setText("sync-round", status.round || 0);

    var wasRunning = prevRunning;
    if (!initialized) {
      initialized = true;
      wasRunning = false; // server-rendered HTML already reflects the initial state
    }

    if (wasRunning && !status.running && !refreshing) {
      refreshServerContent();
    }
    prevRunning = !!status.running;
  }

  // Replace the server-rendered body content (domain table + navbar time)
  // with a fresh render once a round transitions to a terminal state.
  function refreshServerContent() {
    refreshing = true;
    fetch("/", { headers: { Accept: "text/html" }, cache: "no-store" })
      .then(function (resp) {
        return resp.text();
      })
      .then(function (html) {
        var doc = new DOMParser().parseFromString(html, "text/html");
        var fresh = doc.getElementById("content");
        var current = document.getElementById("content");
        if (fresh && current) {
          current.innerHTML = fresh.innerHTML;
        }
      })
      .catch(function () {
        // The JSON panel already shows the terminal state; the next poll will
        // retry the edge only if another round runs.
      })
      .finally(function () {
        refreshing = false;
      });
  }

  function poll() {
    fetch("/api/status", { cache: "no-store" })
      .then(function (resp) {
        if (!resp.ok) {
          throw new Error("status HTTP " + resp.status);
        }
        return resp.json();
      })
      .then(render)
      .catch(function () {
        // Transient errors are ignored; the next 500ms tick retries.
      });
  }

  poll();
  window.setInterval(poll, POLL_INTERVAL_MS);
})();
