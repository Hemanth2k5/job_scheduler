const state = {
  token: localStorage.getItem("schedulerToken") || "",
  projects: [],
  queues: [],
  jobs: [],
  workers: [],
  deadLetters: []
};

const $ = (id) => document.getElementById(id);

async function api(path, options = {}) {
  const res = await fetch(path, {
    ...options,
    headers: {
      "Content-Type": "application/json",
      ...(state.token ? { Authorization: `Bearer ${state.token}` } : {}),
      ...(options.headers || {})
    }
  });
  const data = await res.json();
  if (!res.ok) throw new Error(data.error?.message || "Request failed");
  return data;
}

function setToken(token) {
  state.token = token;
  localStorage.setItem("schedulerToken", token);
  $("auth").hidden = Boolean(token);
  $("app").hidden = !token;
}

async function login() {
  try {
    const data = await api("/api/auth/login", {
      method: "POST",
      body: JSON.stringify({ email: $("email").value, password: $("password").value })
    });
    setToken(data.token);
    await refreshAll();
  } catch (err) {
    $("authMessage").textContent = err.message;
  }
}

async function register() {
  const email = `demo${Date.now()}@example.com`;
  try {
    const data = await api("/api/auth/register", {
      method: "POST",
      body: JSON.stringify({
        name: "Demo User",
        email,
        password: "admin123",
        organization_name: "Demo Organization"
      })
    });
    $("email").value = email;
    $("password").value = "admin123";
    setToken(data.token);
    await refreshAll();
  } catch (err) {
    $("authMessage").textContent = err.message;
  }
}

function renderTable(target, rows, columns) {
  if (!rows.length) {
    target.innerHTML = "<p class=\"empty\">No records yet.</p>";
    return;
  }
  target.innerHTML = `
    <table>
      <thead><tr>${columns.map((c) => `<th>${c.label}</th>`).join("")}</tr></thead>
      <tbody>
        ${rows.map((row) => `<tr>${columns.map((c) => `<td>${c.render ? c.render(row) : row[c.key] ?? ""}</td>`).join("")}</tr>`).join("")}
      </tbody>
    </table>`;
}

function badge(status) {
  return `<span class="status ${status}">${status}</span>`;
}

async function refreshAll() {
  if (!state.token) return;
  const [projects, jobs, workers, metrics, deadLetters] = await Promise.all([
    api("/api/projects"),
    api("/api/jobs?limit=50"),
    api("/api/workers"),
    api("/api/metrics"),
    api("/api/dead-letter-jobs?limit=50")
  ]);
  state.projects = projects.projects;
  state.jobs = jobs.jobs;
  state.workers = workers.workers;
  state.deadLetters = deadLetters.dead_letter_jobs;
  $("mQueued").textContent = metrics.jobs_by_status.queued || 0;
  $("mRunning").textContent = (metrics.jobs_by_status.running || 0) + (metrics.jobs_by_status.claimed || 0);
  $("mCompleted").textContent = metrics.jobs_by_status.completed || 0;
  $("mDead").textContent = metrics.jobs_by_status.dead_letter || 0;
  renderJobs();
  renderWorkers();
  renderDeadLetters();
  renderProjects();
  await refreshQueues();
}

function renderProjects() {
  $("projectSelect").innerHTML = state.projects.map((p) => `<option value="${p.id}">${p.name}</option>`).join("");
}

async function refreshQueues() {
  const projectId = $("projectSelect").value || state.projects[0]?.id;
  if (!projectId) return;
  const data = await api(`/api/projects/${projectId}/queues`);
  state.queues = data.queues;
  $("queueSelect").innerHTML = state.queues.map((q) => `<option value="${q.id}">${q.name}</option>`).join("");
  $("queueList").innerHTML = state.queues.map((q) => `
    <article>
      <h2>${q.name}</h2>
      <p>${q.id}</p>
      <p>Priority ${q.priority} - Concurrency ${q.concurrency_limit} - ${q.paused ? "Paused" : "Active"}</p>
      <div class="actions">
        <button onclick="pauseQueue('${q.id}', ${q.paused ? "false" : "true"})">${q.paused ? "Resume" : "Pause"}</button>
      </div>
    </article>`).join("");
}

function renderJobs() {
  const cols = [
    { label: "Name", key: "name" },
    { label: "Type", key: "type" },
    { label: "Status", render: (r) => badge(r.status) },
    { label: "Attempts", key: "attempt_count" },
    { label: "Run At", key: "run_at" },
    { label: "Job ID", key: "id" },
    {
      label: "Action",
      render: (r) => {
        if (r.status === "dead_letter" || r.status === "failed") return `<button onclick="retryJob('${r.id}')">Retry</button>`;
        if (["queued", "scheduled", "claimed"].includes(r.status)) return `<button onclick="cancelJob('${r.id}')">Cancel</button>`;
        return "";
      }
    }
  ];
  renderTable($("jobList"), state.jobs, cols);
  renderTable($("recentJobs"), state.jobs.slice(0, 8), cols.slice(0, 5));
}

function renderWorkers() {
  const cols = [
    { label: "Worker", key: "id" },
    { label: "Host", key: "hostname" },
    { label: "Status", render: (r) => badge(r.status) },
    { label: "Concurrency", key: "concurrency" },
    { label: "Last Seen", key: "last_seen_at" }
  ];
  renderTable($("workerList"), state.workers, cols);
  renderTable($("workerSummary"), state.workers, cols.slice(0, 4));
}

function renderDeadLetters() {
  const cols = [
    { label: "Job", key: "job_name" },
    { label: "Queue", key: "queue_name" },
    { label: "Reason", key: "reason" },
    { label: "Summary", key: "ai_summary" },
    { label: "Failed At", key: "failed_at" },
    { label: "Action", render: (r) => `<button onclick="resolveDlq('${r.id}', 'retry')">Retry</button> <button class="secondary" onclick="resolveDlq('${r.id}', 'resolve')">Resolve</button>` }
  ];
  renderTable($("dlqList"), state.deadLetters, cols);
}

async function createQueue() {
  const projectId = $("projectSelect").value;
  await api(`/api/projects/${projectId}/queues`, {
    method: "POST",
    body: JSON.stringify({
      name: $("queueName").value,
      concurrency_limit: Number($("queueConcurrency").value),
      retry_policy: { strategy: $("retryStrategy").value, max_attempts: 3, base_delay_seconds: 3 }
    })
  });
  $("queueName").value = "";
  await refreshAll();
}

async function pauseQueue(id, paused) {
  await api(`/api/queues/${id}/${paused ? "pause" : "resume"}`, { method: "POST" });
  await refreshAll();
}

async function createJob() {
  const mode = $("jobMode").value;
  const body = {
    queue_id: $("queueSelect").value,
    name: $("jobName").value,
    type: $("jobType").value,
    mode,
    payload: JSON.parse($("payload").value || "{}")
  };
  if (mode === "delayed") body.delay_seconds = 30;
  if (mode === "recurring") body.cron = "every:30";
  if ($("idempotencyKey").value.trim()) body.idempotency_key = $("idempotencyKey").value.trim();
  await api("/api/jobs", { method: "POST", body: JSON.stringify(body) });
  await refreshAll();
}

async function retryJob(id) {
  await api(`/api/jobs/${id}/retry`, { method: "POST" });
  await refreshAll();
}

async function cancelJob(id) {
  await api(`/api/jobs/${id}/cancel`, { method: "POST" });
  await refreshAll();
}

async function refreshDlq() {
  const data = await api("/api/dead-letter-jobs?limit=50");
  state.deadLetters = data.dead_letter_jobs;
  renderDeadLetters();
}

async function resolveDlq(id, action) {
  await api(`/api/dead-letter-jobs/${id}/resolve`, {
    method: "POST",
    body: JSON.stringify({ action })
  });
  await refreshAll();
}

async function loadJob() {
  const id = $("jobLookup").value.trim();
  if (!id) return;
  const data = await api(`/api/jobs/${id}`);
  $("jobDetail").textContent = JSON.stringify(data, null, 2);
}

document.querySelectorAll("nav button").forEach((btn) => {
  btn.addEventListener("click", () => {
    document.querySelectorAll("nav button").forEach((b) => b.classList.remove("active"));
    btn.classList.add("active");
    document.querySelectorAll(".view").forEach((v) => v.hidden = true);
    $(btn.dataset.view).hidden = false;
    $("viewTitle").textContent = btn.textContent;
  });
});

$("login").onclick = login;
$("register").onclick = register;
$("logout").onclick = () => { localStorage.removeItem("schedulerToken"); setToken(""); };
$("refresh").onclick = refreshAll;
$("createQueue").onclick = createQueue;
$("createJob").onclick = createJob;
$("loadJob").onclick = loadJob;
$("refreshDlq").onclick = refreshDlq;
$("projectSelect").onchange = refreshQueues;

setToken(state.token);
if (state.token) refreshAll().catch(() => setToken(""));
setInterval(() => refreshAll().catch(() => {}), 5000);
