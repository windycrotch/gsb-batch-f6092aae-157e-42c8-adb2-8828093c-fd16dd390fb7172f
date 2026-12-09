/*
  Netiscope GUI client logic.

  Lifecycle contract implemented here together with the server:
  - Start is disabled while a run is in progress; the server additionally
    rejects overlapping starts with HTTP 409 and a JSON envelope code != "OK".
  - Stop always restores the buttons (the server answers even when idle).
  - The WebSocket is a fan-out stream: every connection receives every result
    of the current run. It is (re)connected automatically with backoff so a
    refresh or a dropped socket resumes the current run's stream.
*/

// Shared panel state (declared here so the helper functions resolve them in
// every frame, including the first one before any filter interaction).
var checksList = [];
var checkStatuses = {};
var severity = "warning";
var textfilter = "";
var allResults = [];

// format an incoming result, deal with counters and related administration
function handleIncomingResult(data) {
	data = JSON.parse(data);
	allResults.push(data);

	check_name = data.check.toLowerCase();

	// Defensive: a stream may carry a check whose accordion this page did not
	// create (e.g. a run started by another client). Counters still accumulate;
	// the DOM updates are no-ops when the corresponding elements are absent.
	if (!checkStatuses["admin"]) {
		checkStatuses["admin"] = newCheckStatus();
	}
	if (!checkStatuses[check_name]) {
		checkStatuses[check_name] = newCheckStatus();
	}

	// add to result table. A rendering problem must not prevent counters and
	// the terminal FINISH/button-state handling below from running.
	try {
		$("#table_" + check_name).append(formatResult(data));
	} catch (renderErr) {
		console.error("Failed to render result frame:", renderErr);
	}

	// update counters
	checkStatuses["admin"][levelToName(data.level)] += 1;
	updateCheckStatus("admin");
	checkStatuses[check_name][levelToName(data.level)] += 1;
	updateCheckStatus(check_name);

	// check if one or all checks are finished
	if (data.mnemonic.endsWith("FINISH")) {
		finishCheck(check_name);
		if (check_name == "admin") {
			setStartIdle();
			setStopIdle();
		}
	}
}

// ---- WebSocket connection with automatic reconnect ----

var webSocket = null;
var wsReconnectTimer = null;
var wsReconnectDelay = 500;
var wsShouldRun = true;

function wsEndpointUrl() {
	// Derive from the page origin so the panel works behind any -listen
	// host:port (the old hard-coded http://localhost:8080 was both the wrong
	// scheme for WebSocket and ignored the configured listen address).
	var scheme = window.location.protocol === "https:" ? "wss:" : "ws:";
	return scheme + "//" + window.location.host + "/api/results/";
}

function setWsStatus(state) {
	var el = document.getElementById("ws_status");
	if (!el) {
		return;
	}
	var label;
	switch (state) {
		case "open":
			label = "results stream: connected";
			el.className = "small text-success";
			break;
		case "connecting":
			label = "results stream: connecting…";
			el.className = "small text-body-tertiary";
			break;
		default:
			label = "results stream: reconnecting…";
			el.className = "small text-warning";
	}
	el.textContent = label;
}

function scheduleWsReconnect() {
	if (!wsShouldRun || wsReconnectTimer !== null) {
		return;
	}
	var delay = wsReconnectDelay;
	wsReconnectDelay = Math.min(wsReconnectDelay * 2, 10000);
	wsReconnectTimer = setTimeout(function () {
		wsReconnectTimer = null;
		connectWebSocket();
	}, delay);
}

function connectWebSocket() {
	if (webSocket !== null &&
		(webSocket.readyState === WebSocket.OPEN ||
			webSocket.readyState === WebSocket.CONNECTING)) {
		return;
	}

	setWsStatus("connecting");
	try {
		webSocket = new WebSocket(wsEndpointUrl());
	} catch (e) {
		webSocket = null;
		scheduleWsReconnect();
		return;
	}

	webSocket.onopen = function () {
		wsReconnectDelay = 500;
		setWsStatus("open");
	};

	webSocket.onmessage = function (event) {
		try {
			handleIncomingResult(event.data);
		} catch (err) {
			// One bad frame must not kill the message loop.
			console.error("Failed to handle result frame:", err);
		}
	};

	webSocket.onclose = function () {
		setWsStatus("closed");
		webSocket = null;
		scheduleWsReconnect();
	};

	webSocket.onerror = function () {
		// The following close event triggers the reconnect path.
		try {
			if (webSocket) {
				webSocket.close();
			}
		} catch (e) {
			/* ignore */
		}
	};
}

// ---- control error banner ----

function showControlError(message) {
	var el = document.getElementById("control_error");
	if (!el) {
		window.alert(message);
		return;
	}
	el.textContent = message;
	el.classList.remove("d-none");
}

function clearControlError() {
	var el = document.getElementById("control_error");
	if (el) {
		el.textContent = "";
		el.classList.add("d-none");
	}
}

// ---- button state helpers (single source of truth) ----

function setStartIdle() {
	$("#startbutton").html(`Start`);
	$("#startbutton").prop("disabled", false);
}

function setStartRunning() {
	$("#startbutton").html(`<span>Running</span> <span class="spinner-border spinner-border-sm"></span>`);
	$("#startbutton").prop("disabled", true);
}

function setStopIdle() {
	$("#stopbutton").html(`Stop`);
	$("#stopbutton").prop("disabled", true);
}

function setStopStopping() {
	$("#stopbutton").html(`Stopping <span class="spinner-border spinner-border-sm"></span>`);
	$("#stopbutton").prop("disabled", false);
}

function resetControlsToIdle() {
	setStartIdle();
	setStopIdle();
}

// initialization
$.when($.ready).then(function () {
	// show current software version, because why not?
	$.ajax({
		url: '/api/version',
		success: function (data) {
			$("#version").text(data.params);
		},
	});

	// retreieve list of potential checks
	$.ajax({
		url: '/api/control/checks',
		success: function (data) {
			checksList = data.params;
			showChecksList()
		},
	});

	// prepare receiving results via WebSocket (with reconnect)
	connectWebSocket();

	// handlers for buttons and input field changes
	$("#severity_filter").on('change', filterChanged);
	$("#textfilter").on("input", filterChanged);
	$("#startbutton").on("click", startChecks);
	$("#stopbutton").on("click", stopChecks);
	$("#downloadbutton").on("click", downloadResultsAsJSONL);
	$("#check_runall").on("change", runAllChanged);
});

// show the list of available checks together with checkboxes
function showChecksList() {
	$("#checkslist").empty();
	if (checksList.length === 0) {
		$("#checkslist").append(`
<div class="row">
	<div class="col">No checks available</div>
</div>`);
	} else {
		checksList.forEach(function (check) {
			$("#checks_list_table").append(`
<div class="row">
	<div class="col-sm-2">
	  <input class="form-check-input" type="checkbox" id="check_run_` + check.name + `"` + (check.enabled ? " checked" : "") + `>
	</div>
	<div class="col-sm-10">
	 <label class="form-check-label" for="check_run_` + check.name + `">` + check.name + `</label>
	</div>
</div>`);
			$("#check_run_" + check.name).on("change", function () {
				updateSelectAllChecks()
			});
		});
		updateSelectAllChecks()
	}
}

function runAllChanged() {
	checked = $("#check_runall").is(":checked");
	$("input[type='checkbox']").filter(':checkbox[id^="check_run_"]').each(function () {
		$(this).prop("checked", checked);
	});
}

function updateSelectAllChecks() {
	allchecked = true
	nonechecked = true
	$("input[type='checkbox']").filter(':checkbox[id^="check_run_"]').each(function () {
		allchecked &= $(this).is(":checked");
		nonechecked &= !$(this).is(":checked");
	});
	$("#check_runall").prop('indeterminate', allchecked || nonechecked ? false : true);
	$("#check_runall").prop("checked", allchecked);
}

function stopChecks() {
	// Acknowledge the local "stopping" state immediately; the server's stop
	// endpoint is idempotent and returns OK even when no run is active.
	setStopStopping();

	$.ajax({
		url: "/api/control/stop",
		type: "POST",
		headers: { "Content-Type": "application/json" },
	}).always(function () {
		// The stop request is the authoritative transition for the UI: restore
		// the idle controls even if the terminal admin FINISH frame is suppressed
		// by the server's stop gate or never arrives.
		resetControlsToIdle();
	});
}

// start the selected checks upon clicking the start button
function startChecks() {
	clearControlError();

	// reset state
	checkStatuses = {}
	allResults = []

	$("#results_accordion").empty();

	container = $("#results_accordion")
	container.append(createCheckAccordionItem("admin"));
	checkStatuses["admin"] = newCheckStatus();
	updateCheckStatus("admin");

	// collect the list of checks to run
	var checksToDo = []
	items = $("input[type='checkbox']").filter(':checked')
	for (const [key, value] of Object.entries(items)) {
		if (value.id != null && value.id.startsWith("check_run_")) {
			check_name = value.id.slice("check_run_".length)
			checksToDo.push(check_name);
			container.append(createCheckAccordionItem(check_name));
			checkStatuses[check_name] = newCheckStatus();
			updateCheckStatus(check_name);
		}
	}

	// Prevent double-clicking the button; the server enforces the same rule and
	// rejects overlapping starts with 409.
	setStartRunning();
	setStopIdle();
	$("#stopbutton").prop("disabled", false);

	// get the party started
	$.ajax({
		url: "/api/control/start",
		type: "POST",
		headers: { "Content-Type": "application/json" },
		data: JSON.stringify({
			checks: checksToDo,
			ipv4: $("#af4").is(":checked"),
			ipv6: $("#af6").is(":checked"),
		}),
	}).done(function (data) {
		if (data && data.code && data.code !== "OK") {
			showControlError(data.message || "Start was rejected");
			resetControlsToIdle();
		}
		// On success the stream drives the UI; the admin FINISH frame (or the
		// Stop button) returns the controls to idle.
	}).fail(function (jqXHR) {
		var message = "Start request failed";
		if (jqXHR && jqXHR.responseJSON && jqXHR.responseJSON.message) {
			message = jqXHR.responseJSON.message;
		} else if (jqXHR && jqXHR.responseText) {
			try {
				var parsed = JSON.parse(jqXHR.responseText);
				if (parsed && parsed.message) {
					message = parsed.message;
				}
			} catch (e) {
				message = jqXHR.responseText.slice(0, 200);
			}
		}
		showControlError(message);
		resetControlsToIdle();
	});
}

// create an accordion item for a check with the given name
function createCheckAccordionItem(check_name) {
	return `
<div class="accordion-item">
	<h2 class="accordion-header">
		<button class="accordion-button" type="button" data-bs-toggle="collapse" data-bs-target="#results_accordion_` + check_name + `">
			<div class="container-fluid">
				<div class="row">
					<div class="col-sm-5">` + check_name + `</div>
					<div class="col-sm-6"><div class="ms-auto" id="check_status_` + check_name + `"></div></div>
					<div class="col-sm-1 text-end">
						<div class="spinner-border spinner-border-sm" role="status" id="check_status_` + check_name + `_spinner"></div>
					</div>
				</div>
			</div>
		</button>
	</h2>
	<div id="results_accordion_` + check_name + `" class="accordion-collapse collapse show">
		<div class="accordion-body">
			<div class="container-fluid" id="table_` + check_name + `"></div>
		</div>
	</div>
</div>
`;
}

function filterChanged() {
	// severity filter
	severity = $("#severity_filter").val();
	switch (severity) {
		case "all":
			$(".result_level_detail").show();
			$(".result_level_info").show();
			$(".result_level_warning").show();
			break;
		case "info":
			$(".result_level_detail").hide();
			$(".result_level_info").show();
			$(".result_level_warning").show();
			break;
		case "warning":
			$(".result_level_detail").hide();
			$(".result_level_info").hide();
			$(".result_level_warning").show();
			break;
		default:
			$(".result_level_detail").hide();
			$(".result_level_info").hide();
			$(".result_level_warning").hide();
	}

	// free text filter
	textfilter = $("#textfilter").val().toLowerCase();
	$(".filter-here").each(function () {
		show = false
		$(this).children().each(function () {
			if (textfilter.length == 0 || $(this).text().toLowerCase().includes(textfilter)) {
				show = true;
				return;
			}
		})
		if (show) {
			$(this).show()
		} else {
			$(this).hide()
		}
	})
}

// format a result for display in the results table
function formatResult(data) {
	// when we add one, it should only be shown if it passes the severity filter
	// and the content matches the free text filter
	disp =
		severity == "all" ||
		(severity == "info" && data.level >= 1) ||
		(severity == "warning" && data.level >= 2) ||
		(severity == "error" && data.level >= 3);
	disp &= textfilter.length == 0 ||
		data.mnemonic.toLowerCase().includes(textfilter) ||
		data.details.toLowerCase().includes(textfilter);

	return `
<div class="row result_level_` + levelToName(data.level) + `" ` + (disp ? "" : "style='display:none;'") + `>
  <div class="col"><div class="row filter-here">
		<div class="col-sm-2">` + data.timestamp.slice("YYYY-MM-DDT".length) + `</div>
		<div class="col-sm-3 text-truncate">` + data.mnemonic + `</div>
		<div class="col-sm-7">` + data.details + `</div>
	</div></div>
</div>`;
}

// create a new check status object with all counters set to zero
function newCheckStatus() {
	return {
		detail: 0,
		info: 0,
		warning: 0,
		error: 0,
	};
}

// update the check status display for a given check
function updateCheckStatus(check_name) {
	$("#check_status_" + check_name).html(`
<span class="result_summary_detail">Detail: ` + checkStatuses[check_name].detail + `</span>
<span class="result_summary_info">Info: ` + checkStatuses[check_name].info + `</span>
<span class="result_summary_warning">Warning: ` + checkStatuses[check_name].warning + `</span>
<span class="result_summary_error">Error: ` + checkStatuses[check_name].error + `</span>
`);
}

function finishCheck() {
	$("#check_status_" + check_name + "_spinner").hide()
}

function levelToName(level) {
	switch (level) {
		case 0:
			return "detail";
		case 1:
			return "info";
		case 2:
			return "warning";
		case 3:
			return "error";
		case 4:
			return "fatal";
		case 5:
			return "todo";
		case 6:
			return "admin";
		default:
			return "unknown";
	}
}

function downloadResultsAsJSONL() {
	var dataStr = ""
	allResults.forEach(function (item) {
		item.level = levelToName(item.level).toUpperCase();
		dataStr += JSON.stringify(item) + "\n";
	});
	now = "" + Math.floor(new Date().getTime() / 1000);
	const dataUri = 'data:application/json; charset=utf-8,' + encodeURIComponent(dataStr);
	const exportFileDefaultName = 'netiscope_results_' + now + '.jsonl';
	const linkElement = document.createElement('a');
	linkElement.setAttribute('href', dataUri);
	linkElement.setAttribute('download', exportFileDefaultName);
	linkElement.click();
	document.body.removeChild(linkElement);
}
