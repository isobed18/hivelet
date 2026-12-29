"use strict";

/**
 * Hivelet Minimal Localhost Dashboard Controller
 *
 * Pure modular vanilla JS — zero build step, zero external dependencies.
 * Connects to the Hivelet local FastAPI REST API while keeping background
 * polling non-destructive (preserves drafts, scroll position, and open details).
 */
(() => {
  const POLL_INTERVAL_MS = 3000;
  const MESSAGE_LIMIT = 100;

  const PROVIDER_LABELS = {
    claude: "Claude",
    codex: "Codex",
    antigravity: "Antigravity",
  };

  const DELIVERY_LABELS = {
    queued: "Queued",
    delivered: "Delivered",
    answered: "Answered",
    failed: "Failed",
  };

  const QUOTA_LABELS = {
    ok: "OK",
    low: "Low",
    exhausted: "Used up",
    stale: "No recent reading",
    unknown: "Not reported",
  };

  const state = {
    projects: [],
    agents: [],
    quotas: [],
    messages: [],

    selectedProjectId: new URLSearchParams(location.search).get("project") || "",
    otherProjects: [],
    selectedAgentId: null, // null => all messages of the project
    joinWith: "", // provider chosen on the first-run page
    outdated: false, // the server was updated after this page was loaded
    loaded: false, // agents of the selected project have arrived

    expandedTexts: new Set(), // "<message id>:body|reply" keys the user expanded
    drafts: new Map(), // scoped to project and recipient
    overviewRequest: 0,
    messagesRequest: 0,
    quotaDetail: null,
    handoffs: [],
    results: [], // latest reports to the operator
    revealMessage: null, // message to scroll to once its conversation has loaded
    workers: [],
    sendingAgents: new Set(),
    pendingSessionAction: null, // { agentId, action, projectId?, name? }
    baseline: null, // what the previous poll of this project scope contained
    fresh: new Set(), // handoff and agent ids highlighted for a few seconds
    removedHere: new Set(), // agents removed from this tab already have their own toast

    // Connect Repo onboarding modal state
    githubStatus: null,
    githubRepos: [],
    selectedRepoFullName: "",
    onboardResult: null,
    proposedAgents: [],
    profileCapabilities: {},

    // Render fingerprints so 3s polling avoids unnecessary DOM churn
    fingerprints: {
      projects: "",
      quotas: "",
      hierarchy: "",
      timeline: "",
      header: "",
    },

    pollTimerId: null,
    pollInFlight: false,
  };

  const dom = {};

  function cacheDom() {
    const ids = [
      "project-select",
      "app-shell", "offline-bar",
      "graph-tab", "inbox-tab", "graph-view", "inbox-view", "graph-count",
      "graph-stage", "graph-scroll", "graph-bounds", "results", "result-list", "attention-list", "handoff-list",
      "project-settings", "orchestrator", "permission-line", "usage-limits",
      "connect-repo-btn", "add-agent-btn",
      "quota-pills",
      "quota-detail",
      "all-comms-btn",
      "agent-hierarchy",
      "selected-status-dot",
      "selected-title",
      "selected-orchestrator",
      "selected-provider-badge",
      "selected-subtitle",
      "header-open-cli-btn",
      "session-menu-wrap",
      "session-menu-btn",
      "session-menu",
      "message-timeline",
      "composer-form",
      "composer-notice",
      "composer-input",
      "turn-settings",
      "turn-summary",
      "turn-model",
      "turn-effort",
      "composer-hint",
      "send-btn",
      "queue-next-btn",
      "interrupt-steer-btn",
      "connect-repo-modal",
      "connect-repo-title",
      "connect-repo-subtitle",
      "github-auth-bar",
      "refresh-github-btn",
      "onboard-step-select",
      "repo-search-input",
      "propose-provider-select",
      "repo-list",
      "selected-repo-hint",
      "propose-team-btn",
      "onboard-step-team",
      "onboard-project-name",
      "onboard-summary",
      "onboard-back-btn",
      "detected-stack-tags",
      "proposal-prompt-disclosure",
      "proposal-prompt-text",
      "add-proposed-agent-btn",
      "proposed-team-label",
      "proposed-team-list",
      "start-team-hint",
      "start-team-btn",
      "cli-modal",
      "terminal-screen", "terminal-end", "cli-close",
      "cli-modal-subtitle",
      "cli-status-banner",
      "cli-help",
      "cli-open-local",
      "cli-command-code",
      "copy-cli-cmd-btn",
      "cli-cwd-line",
      "session-action-modal",
      "session-action-title",
      "session-action-desc",
      "session-action-form",
      "session-action-reason",
      "session-action-error",
      "session-action-confirm-btn",
      "toast-container",
    ];
    for (const id of ids) {
      dom[id] = document.getElementById(id);
    }
  }

  /* ------------------------------------------------------------------ *
   * Safe Normalization Helpers
   * ------------------------------------------------------------------ */

  function normalizeProvider(raw) {
    const slug = String(raw || "").trim().toLowerCase();
    if (slug === "agy" || slug === "antigravity") return "antigravity";
    if (slug === "claude" || slug === "claude-code" || slug === "claude_code") return "claude";
    if (slug === "codex" || slug === "openai-codex" || slug === "codex-cli") return "codex";
    return slug || "unknown";
  }

  function formatProviderName(raw) {
    const slug = normalizeProvider(raw);
    if (PROVIDER_LABELS[slug]) return PROVIDER_LABELS[slug];
    if (!slug || slug === "unknown") return "Unknown";
    return slug.charAt(0).toUpperCase() + slug.slice(1);
  }

  function normalizeAgentStatus(agent) {
    const raw = String(
      agent?.status ||
        agent?.state ||
        agent?.session?.state ||
        agent?.session_state ||
        "idle"
    )
      .trim()
      .toLowerCase();

    if (raw === "active" || raw === "busy" || raw === "running" || raw === "working") {
      return "active";
    }
    if (raw === "stopped" || raw === "paused" || raw === "reset") {
      return "stopped";
    }
    if (raw === "failed" || raw === "error" || raw === "crashed" || raw === "lost") {
      return "failed";
    }
    return "idle";
  }

  function normalizeDeliveryState(msg) {
    const raw = String(msg?.delivery_state || msg?.status || "queued")
      .trim()
      .toLowerCase();
    if (raw === "queued" || raw === "delivered" || raw === "answered" || raw === "failed") {
      return raw;
    }
    if (raw === "completed" || raw === "done") return "answered";
    if (raw === "error") return "failed";
    return "queued";
  }

  function normalizeCapabilities(agent) {
    const caps = agent.capabilities || {};
    return {
      reasoningEfforts: Array.isArray(caps.reasoning_efforts) ? caps.reasoning_efforts : [],
      supports_mid_turn_interrupt_steer: caps.supports_mid_turn_interrupt_steer,
    };
  }

  // Set by QuotaContinuation.cancel. The operator's own decision is not a failure that needs attention.
  /** The provider's own words are enough; how its process ended only matters without them. */
  function describeError(error) {
    return String(error || "").replace(/provider (exited|reported an error) \(code -?\d+\): |ProviderProtocolError: /, "");
  }

  function wasCancelled(error) {
    return String(error || "").startsWith("Quota hold cancelled");
  }

  function normalizeAgent(raw) {
    if (!raw || typeof raw !== "object") return null;
    const id = String(raw.id || raw.agent_id || raw.name || "").trim();
    if (!id) return null;

    const provider = normalizeProvider(raw.provider);
    const cancelled = wasCancelled(raw.last_error);
    const status = cancelled && raw.status === "failed" ? "idle" : normalizeAgentStatus(raw);
    const sessionObj = raw.session && typeof raw.session === "object" ? raw.session : {};

    return {
      id,
      name: String(raw.name || id).trim(),
      provider,
      model: raw.model ? String(raw.model).trim() : "",
      // null means "provider default"; an absent field means the API did not say.
      modelReported: raw.model !== undefined,
      effort: raw.reasoning_effort ? String(raw.reasoning_effort).trim() : "",
      lastModel: raw.last_model ? String(raw.last_model).trim() : "",
      lastEffort: raw.last_effort ? String(raw.last_effort).trim() : "",
      lastReported: raw.last_model !== undefined || raw.last_effort !== undefined,
      isOrchestrator: typeof raw.is_orchestrator === "boolean" ? raw.is_orchestrator : null,
      createdBy: raw.created_by ? String(raw.created_by).trim() : "",
      accountLabel: String(raw.account_label || raw.account_ref || "").trim(),
      role: raw.role ? String(raw.role).trim() : "",
      peer: raw.peer ? String(raw.peer) : "", // the other computer a remote agent runs on
      projectId: String(raw.project_id || sessionObj.project_id || "").trim(),
      parentAgentId: raw.parent_agent_id || raw.lead_agent_id || raw.team_lead_id || null,
      status,
      taskMessageId: raw.task_message_id,
      currentTask: String(
        raw.current_task || raw.task || raw.status_text || ""
      ).trim(),
      live: raw.live === true, // a CLI session the operator opened outside Hivelet
      listening: raw.listening === true,
      hold: raw.hold || null,
      queuedCount: raw.queued_count || 0,
      cancelled,
      lastError: describeError(raw.last_error),
      sessionId: String(raw.session_id || sessionObj.id || "").trim(),
      needsReset: raw.needs_reset === true,
      providerSessionRef: String(
        raw.provider_session_ref ||
          raw.provider_session_id ||
          sessionObj.provider_session_ref ||
          ""
      ).trim(),
      terminal: raw.terminal || null,
      attachCommand: typeof raw.attach_command === "string" ? raw.attach_command : "",
      capabilities: normalizeCapabilities(raw),
    };
  }

  function isOrchestrator(agent) {
    return agent.isOrchestrator ??
      state.projects.some(p => p.id === agent.projectId && p.orchestrator === agent.id);
  }

  // Teammates whose answer this agent has asked for and not yet received.
  function waitingFor(agent) {
    const names = state.handoffs.filter(r => r.sender_id === agent.id && isOpenRequest(r))
      .map(r => state.agents.find(a => a.id === r.recipient_id)?.name).filter(Boolean);
    return [...new Set(names)].join(", ");
  }

  function isOpenRequest(route) {
    return route.intent !== "report" && ["queued", "delivered"].includes(route.delivery_state);
  }

  function describeHold(hold) {
    const reset = new Date(hold.resets_at ?? NaN); // the provider may name no reset, or not as a date
    if (Number.isNaN(reset.getTime())) return "Waiting for quota";
    return reset > Date.now() ? "Waiting for quota until " + formatMoment(hold.resets_at)
      : "Waiting for quota, checking again";
  }

  function holdReading(hold) {
    if (hold.remaining_pct === null) return "";
    const window = hold.window_minutes ? ` ${windowLabel(hold.window_minutes)} window` : "";
    return ` (${formatProviderName(hold.provider)}${window}, ${hold.remaining_pct}% left)`;
  }

  /** What the agent is doing, in plain words: {tone, label, task}. The tone picks the status dot. */
  function describeStatus(agent) {
    const waits = waitingFor(agent);
    const last = agent.currentTask && (agent.cancelled ? "Cancelled: " : "Last task: ") + agent.currentTask;
    if (agent.live) {
      return {
        tone: "live", label: "Your session" + (waits ? " · waiting for " + waits : ""),
        task: agent.listening ? "Listening. It reads new mail right away." :
          "Not listening. Mail waits until this session reads it.",
      };
    }
    if (agent.peer && agent.currentTask.startsWith("Peer not reachable")) {
      return {tone: "waiting", label: "Cannot reach " + agent.peer, task: agent.currentTask};
    }
    if (agent.status === "active") {
      return {tone: "active", label: agent.terminal ? "CLI open" : "Working", task: agent.currentTask};
    }
    if (agent.status === "stopped") return {tone: "stopped", label: "Stopped", task: last};
    if (agent.hold) return {tone: "waiting", label: describeHold(agent.hold), task: agent.currentTask};
    if (agent.status === "failed") return {tone: "failed", label: "Failed", task: agent.lastError || last};
    if (waits) return {tone: "waiting", label: "Waiting for " + waits, task: last};
    return {tone: "idle", label: "Ready", task: last || agent.role};
  }

  // Shows only settings the API reported, e.g. "Claude · sonnet · effort high".
  /** The agent's name, plus the computer when it runs on another one. */
  function describeName(agent) {
    return agent.name + (agent.peer ? " on " + agent.peer : "");
  }

  function describeModel(agent) {
    if (agent.peer) return "on " + agent.peer;
    const parts = [formatProviderName(agent.provider)];
    if (agent.model) parts.push(agent.model);
    if (agent.lastModel && agent.lastModel !== agent.model) parts.push("last turn " + agent.lastModel);
    if (agent.effort) parts.push("effort " + agent.effort);
    if (agent.lastEffort && agent.lastEffort !== agent.effort) {
      parts.push((agent.effort ? "last turn effort " : "effort ") + agent.lastEffort);
    }
    return parts.join(" · ");
  }

  function describeModelSource(agent) {
    if (agent.provider === "remote") return agent.role || "Remote";
    const lines = [];
    if (agent.modelReported) lines.push("Configured model: " + (agent.model || "provider default"));
    if (agent.effort) lines.push("Configured effort: " + agent.effort);
    if (agent.lastReported) {
      lines.push("Latest turn: model " + (agent.lastModel || "not set") + ", effort " + (agent.lastEffort || "not set"));
    }
    return lines.join("\n") || formatProviderName(agent.provider);
  }

  function createOrchestratorTag() {
    const tag = document.createElement("span");
    tag.className = "lead-tag";
    tag.textContent = "Lead";
    tag.title = "Plans the work and hands it to the other agents";
    return tag;
  }

  function normalizeQuota(raw) {
    if (!raw || typeof raw !== "object") return null;
    const provider = normalizeProvider(raw.provider);
    const accountLabel = String(raw.account_label || raw.account_ref || "default").trim();
    let status = String(raw.status || "unknown").trim().toLowerCase();

    let remainingPct = null;
    if (typeof raw.remaining_pct === "number" && Number.isFinite(raw.remaining_pct)) {
      remainingPct = Math.max(0, Math.min(100, Math.round(raw.remaining_pct)));
    } else if (typeof raw.used_pct === "number" && Number.isFinite(raw.used_pct)) {
      remainingPct = Math.max(0, Math.min(100, Math.round(100 - raw.used_pct)));
    }

    if (raw.is_stale === true && status !== "unknown") {
      status = "stale";
    } else if (status === "known") {
      if (remainingPct === null) {
        status = "ok";
      } else if (remainingPct <= 0) {
        status = "exhausted";
      } else if (remainingPct <= 20) {
        status = "low";
      } else {
        status = "ok";
      }
    }

    if (!QUOTA_LABELS[status]) {
      status = "unknown";
    }

    return {
      key: `${provider}::${accountLabel}`,
      provider,
      accountLabel,
      status,
      remainingPct,
      windows: Array.isArray(raw.windows) ? raw.windows : [],
      resetAt: raw.reset_at || raw.resets_at || null,
      summary: String(raw.summary || "").trim(),
      source: String(raw.source || "").trim(),
      observedAt: raw.observed_at || null,
    };
  }

  function createIdempotencyKey() {
    if (typeof crypto !== "undefined" && typeof crypto.randomUUID === "function") {
      return `ui_${crypto.randomUUID()}`;
    }
    const rand = Math.random().toString(36).slice(2, 10);
    return `ui_${Date.now().toString(36)}_${rand}`;
  }

  function formatRelativeOrClock(iso) {
    if (!iso) return "";
    const date = new Date(iso);
    if (Number.isNaN(date.getTime())) return String(iso);
    try {
      return date.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" });
    } catch {
      return String(iso);
    }
  }

  // A clock time, with the weekday when that time comes round more than once before it.
  function formatMoment(iso) {
    const date = new Date(iso);
    if (Number.isNaN(date.getTime())) return String(iso);
    const near = Math.abs(date - Date.now()) < 20 * 3600000;
    return (near ? "" : date.toLocaleDateString([], { weekday: "short" }) + " ") + formatRelativeOrClock(iso);
  }

  function formatResetDisplay(resetAt) {
    if (!resetAt) return "Reset window unavailable";
    const parsed = new Date(resetAt);
    if (Number.isNaN(parsed.getTime())) {
      return `Resets: ${resetAt}`;
    }
    try {
      const diffMs = parsed.getTime() - Date.now();
      const clock = parsed.toLocaleString([], {
        month: "short",
        day: "numeric",
        hour: "2-digit",
        minute: "2-digit",
      });
      if (diffMs > 0) {
        const mins = Math.ceil(diffMs / 60000);
        if (mins < 60) return `Resets in ${mins}m (${clock})`;
        const hrs = Math.floor(mins / 60);
        if (hrs >= 24) return `Resets in ${Math.floor(hrs / 24)}d ${hrs % 24}h (${clock})`;
        const rem = mins % 60;
        return `Resets in ${hrs}h ${rem}m (${clock})`;
      }
      return `Reset time: ${clock}`;
    } catch {
      return `Resets: ${resetAt}`;
    }
  }

  /* ------------------------------------------------------------------ *
   * Safe Fetch Layer (Zero Uncaught Errors)
   * ------------------------------------------------------------------ */

  async function apiRequest(url, options = {}) {
    const fetchOptions = {
      method: options.method || "GET",
      headers: {
        Accept: "application/json",
        ...(options.body !== undefined ? { "Content-Type": "application/json" } : {}),
        ...(options.headers || {}),
      },
      ...(options.body !== undefined ? { body: JSON.stringify(options.body) } : {}),
    };

    try {
      const response = await fetch(url, fetchOptions);
      const serverVersion = response.headers.get("X-Hivelet-Version");
      if (serverVersion) {
        // Reloading here would lose unsent drafts.
        if (state.serverVersion && state.serverVersion !== serverVersion) state.outdated = true;
        state.serverVersion = serverVersion;
      }
      let data = null;
      const text = await response.text();
      if (text) {
        try {
          data = JSON.parse(text);
        } catch {
          data = { raw: text };
        }
      }
      if (!response.ok) {
        const detail =
          (data && (data.detail || data.error || data.message)) ||
          `Request failed (${response.status})`;
        return { ok: false, status: response.status, data, error: String(detail) };
      }
      return { ok: true, status: response.status, data: data || {}, error: null };
    } catch {
      return {
        ok: false,
        status: 0,
        data: null,
        error: "Hivelet local API is unreachable",
      };
    }
  }

  function showOffline(message) {
    const text = message || (state.outdated ? "Hivelet was updated. Reload this page when you are ready." : "");
    dom["offline-bar"].hidden = !text;
    if (dom["offline-bar"].textContent !== text) dom["offline-bar"].textContent = text;
    dom["app-shell"].classList.toggle("is-offline", Boolean(message));
  }

  /* ------------------------------------------------------------------ *
   * Toasts & Modals
   * ------------------------------------------------------------------ */

  function showToast(message, variant = "ok", duration = 3600) {
    if (!dom["toast-container"]) return null;
    const toast = document.createElement("div");
    toast.className = `toast toast-${variant}`;
    const text = document.createElement("span");
    text.textContent = message;
    toast.append(text);
    dom["toast-container"].appendChild(toast);
    window.setTimeout(() => {
      toast.remove();
    }, duration);
    return toast;
  }

  // Team activity stays up longer than feedback on the user's own actions.
  function showNotice(message, openAgentId = null) {
    const toast = showToast(message, "notice", NOTICE_MS);
    if (!toast) return;
    const addButton = (label, className, action) => {
      const button = document.createElement("button");
      button.type = "button";
      button.className = className;
      button.textContent = label;
      button.onclick = () => {
        toast.remove();
        action?.();
      };
      toast.append(button);
      return button;
    };
    if (openAgentId) {
      addButton("View", "toast-action", () => {
        if (state.agents.some(a => a.id === openAgentId)) openConversation(openAgentId);
      });
    }
    addButton("×", "toast-dismiss").setAttribute("aria-label", "Dismiss notice");
  }

  const NOTICE_MS = 9000;
  const MAX_NOTICES = 4;

  // Compares this poll with the previous one of the same project scope. The first load is silent.
  function announceChanges(scope) {
    const agents = new Map(state.agents.map(a => [a.id, a.name]));
    const previous = state.baseline;
    if (!previous || previous.scope !== scope) {
      state.baseline = {
        scope, agents,
        handoffs: new Set(state.handoffs.map(r => r.id)),
        newest: state.handoffs.reduce((max, r) => r.created_at > max ? r.created_at : max, ""),
      };
      return;
    }

    const notices = [], fresh = [];
    const nameOf = id => agents.get(id) || previous.agents.get(id) || "An agent";
    for (const agent of state.agents) {
      if (previous.agents.has(agent.id) || state.removedHere.has(agent.id)) continue;
      notices.push([agent.createdBy ? `${agent.createdBy} created ${agent.name}` : `${agent.name} was added`, agent.id]);
      fresh.push(agent.id);
    }
    for (const [id, name] of previous.agents) {
      if (!agents.has(id) && !state.removedHere.has(id)) notices.push([`${name} was removed`, null]);
    }
    for (const route of [...state.handoffs].reverse()) {
      if (previous.handoffs.has(route.id)) continue;
      previous.handoffs.add(route.id);
      // The API returns a capped window; an old handoff re-entering it is not news.
      if (route.created_at && route.created_at <= previous.newest) continue;
      notices.push([`${nameOf(route.sender_id)} → ${nameOf(route.recipient_id)}: handoff ${route.delivery_state || "sent"}`,
        route.recipient_id]);
      fresh.push(route.id);
    }
    previous.agents = agents;

    for (const [message, agentId] of notices.slice(0, MAX_NOTICES)) showNotice(message, agentId);
    if (notices.length > MAX_NOTICES) showNotice(`${notices.length - MAX_NOTICES} more team changes`);
    if (!fresh.length) return;
    for (const id of fresh) state.fresh.add(id);
    window.setTimeout(() => {
      for (const id of fresh) state.fresh.delete(id);
      renderHierarchy();
    }, NOTICE_MS);
  }

  let modalOpener = null;
  function openModal(modalId) {
    const el = dom[modalId];
    if (!el) return;
    if (el.hidden) modalOpener = document.activeElement;
    el.hidden = false;
    dom["app-shell"].inert = true; // keeps Tab inside the dialog
  }

  function closeModal(modalId) {
    const el = dom[modalId];
    const wasOpen = Boolean(el && !el.hidden);
    if (modalId === "cli-modal") detachConsole();
    if (!wasOpen) return;
    el.hidden = true;
    dom["app-shell"].inert = false;
    if (modalOpener?.isConnected) modalOpener.focus({ preventScroll: true });
    modalOpener = null;
  }

  function closeAllModals() {
    closeModal("connect-repo-modal");
    closeModal("cli-modal");
    closeModal("session-action-modal");
  }

  function closeSessionMenu() {
    if (dom["session-menu"]) dom["session-menu"].hidden = true;
    if (dom["session-menu-btn"]) {
      dom["session-menu-btn"].setAttribute("aria-expanded", "false");
    }
  }

  /* ------------------------------------------------------------------ *
   * Data Fetching & Non-Destructive Polling
   * ------------------------------------------------------------------ */

  // Native probes can outlast several polls. Never queue a second probe behind the first.
  let quotaPending = false, quotaChecked = false;
  async function refreshQuotas() {
    if (quotaPending) return;
    quotaPending = true;
    try {
      const res = await apiRequest("/api/quotas");
      state.quotas = res.ok && Array.isArray(res.data?.quotas) ? res.data.quotas.map(normalizeQuota).filter(Boolean) : [];
    } finally {
      quotaPending = false;
      quotaChecked = true;
      renderQuotas();
      if (!state.agents.length) renderHierarchy(); // the first-run page names missing CLIs
    }
  }

  async function refreshOverview() {
    const request = ++state.overviewRequest;
    const project = state.selectedProjectId;
    const query = "?include_quotas=false" + (project ? "&project_id=" + encodeURIComponent(project) : "");
    const res = await apiRequest("/api/overview" + query);
    if (request !== state.overviewRequest || project !== state.selectedProjectId) return false;
    if (!res.ok) {
      showOffline((res.status === 0 ? "Hivelet is not running or cannot be reached." :
        `Hivelet reported a problem: ${res.error}`) +
        (state.loaded ? " This is the last known state." : "") + " Trying again every few seconds.");
      return false;
    }

    showOffline("");
    const previousAgent = getSelectedAgent();
    const payload = res.data || {};
    state.projects = Array.isArray(payload.projects) ? payload.projects : [];
    state.otherProjects = Array.isArray(payload.other_projects) ? payload.other_projects : [];
    state.handoffs = Array.isArray(payload.handoffs) ? payload.handoffs : [];
    state.results = Array.isArray(payload.results) ? payload.results : [];
    state.workers = Array.isArray(payload.workers) ? payload.workers : [];
    state.profileCapabilities = payload.profile_capabilities || {};
    state.embeddedCli = payload.embedded_cli === true;
    state.agents = Array.isArray(payload.agents)
      ? payload.agents.map(normalizeAgent).filter(Boolean)
      : [];
    // Older servers inline their readings. Keep the same per-account rendering.
    if (Array.isArray(payload.quotas)) {
      state.quotas = payload.quotas.map(normalizeQuota).filter(Boolean);
    } else {
      void refreshQuotas();
    }

    // Keep project selection valid
    if (
      state.selectedProjectId &&
      !state.projects.some((p) => String(p.id) === state.selectedProjectId)
    ) {
      state.selectedProjectId = "";
    }
    // With one project there is nothing to choose.
    if (state.projects.length === 1) state.selectedProjectId = String(state.projects[0].id);
    state.loaded = true;

    // All projects shows each agent's latest project. A poll must not retarget a draft.
    const currentAgent = getSelectedAgent();
    if (previousAgent && previousAgent.projectId !== currentAgent?.projectId) {
      selectAgent(null);
      if (currentAgent) {
        showToast("The active project changed. Select the project to continue your draft.", "warn");
      }
    }
    if (Array.isArray(payload.agents)) announceChanges(state.selectedProjectId);

    renderProjects();
    renderQuotas();
    renderHierarchy();
    renderConversationHeader();
    syncComposerControls();
    return true;
  }

  async function refreshMessages(forceScrollBottom = false) {
    const request = ++state.messagesRequest;
    const params = new URLSearchParams();
    if (state.selectedProjectId) params.set("project_id", state.selectedProjectId);
    if (state.selectedAgentId) params.set("agent_id", state.selectedAgentId);
    params.set("limit", String(MESSAGE_LIMIT));

    const res = await apiRequest(`/api/messages?${params.toString()}`);
    if (request !== state.messagesRequest) return false;
    if (!res.ok) return false;

    const list = Array.isArray(res.data?.messages) ? res.data.messages : [];
    state.messages = list;
    renderTimeline(forceScrollBottom);
    return true;
  }

  async function pollOnce() {
    if (state.pollInFlight) return;
    state.pollInFlight = true;
    try {
      await refreshOverview();
      await refreshMessages(false);
    } finally {
      state.pollInFlight = false;
    }
  }

  function scheduleNextPoll() {
    if (state.pollTimerId !== null) {
      window.clearTimeout(state.pollTimerId);
    }
    state.pollTimerId = window.setTimeout(async () => {
      await pollOnce();
      scheduleNextPoll();
    }, POLL_INTERVAL_MS);
  }

  /* ------------------------------------------------------------------ *
   * Filtering & Selection Helpers
   * ------------------------------------------------------------------ */

  function getSelectedAgent() {
    if (!state.selectedAgentId) return null;
    return state.agents.find((a) => a.id === state.selectedAgentId) || null;
  }

  function shownAgents() {
    return state.agents.filter(a => !state.selectedProjectId || !a.projectId || a.projectId === state.selectedProjectId);
  }

  /** Rebuilds part of the page without taking the keyboard focus away from it. */
  function keepFocus(container, rebuild) {
    const key = container.contains(document.activeElement) && document.activeElement.dataset.focusKey;
    rebuild();
    if (!key) return;
    [...container.querySelectorAll("[data-focus-key]")].find(el => el.dataset.focusKey === key)
      ?.focus({ preventScroll: true });
  }

  function getAgentProjectId(agent) {
    if (state.selectedProjectId) return state.selectedProjectId;
    if (agent && agent.projectId) return agent.projectId;
    if (state.projects.length > 0 && state.projects[0]?.id) {
      return String(state.projects[0].id);
    }
    return "";
  }

  function currentDraft() {
    const agentId = state.selectedAgentId;
    const key = JSON.stringify([getAgentProjectId(getSelectedAgent()), agentId]);
    let rec = state.drafts.get(key);
    if (!rec) {
      rec = { text: "", idempotencyKey: "", model: "", effort: "" };
      if (agentId) state.drafts.set(key, rec);
    }
    return rec;
  }

  function restoreComposer() {
    const agent = getSelectedAgent();
    const draft = currentDraft();
    dom["composer-input"].value = draft.text;
    dom["turn-model"].value = draft.model;
    dom["turn-model"].placeholder = agent?.model || "Provider default";
    const select = dom["turn-effort"];
    const efforts = agent?.capabilities.reasoningEfforts || [];
    select.disabled = !efforts.length;
    select.replaceChildren(new Option(efforts.length ? "Provider default" : "Unavailable", ""));
    for (const level of efforts) select.add(new Option(level, level));
    select.value = draft.effort;
    dom["turn-settings"].open = false;
  }

  function selectAgent(agentId) {
    if (state.selectedAgentId !== agentId) {
      state.messages = [];
      dom["message-timeline"].textContent = "";
    }

    state.selectedAgentId = agentId;
    closeSessionMenu();

    restoreComposer();

    state.fingerprints.hierarchy = "";
    state.fingerprints.header = "";
    state.fingerprints.timeline = "";

    renderHierarchy();
    renderConversationHeader();
    syncComposerControls();
    refreshMessages(true);
  }

  /* ------------------------------------------------------------------ *
   * Rendering: Top Bar Projects & Separate Quota Pills
   * ------------------------------------------------------------------ */

  function renderProjects() {
    const select = dom["project-select"];
    if (!select) return;
    const project = graphProject();
    dom["add-agent-btn"].hidden = !project;
    dom["project-settings"].hidden = !project;
    renderPermissions();
    renderUsageLimits();

    const fingerprint = JSON.stringify({
      selected: state.selectedProjectId,
      items: state.projects.map((p) => [p.id, p.name || p.full_name || p.id]),
      others: state.otherProjects,
    });
    if (fingerprint === state.fingerprints.projects) return;
    state.fingerprints.projects = fingerprint;

    select.textContent = "";
    if (state.projects.length !== 1) select.add(new Option(state.projects.length ? "All projects" : "No projects yet", ""));

    for (const proj of state.projects) {
      const opt = document.createElement("option");
      opt.value = String(proj.id);
      opt.textContent = String(proj.name || proj.full_name || proj.id);
      select.appendChild(opt);
    }
    if (state.otherProjects.length) {
      // These live in another Hivelet database. Picking a running one opens its own dashboard.
      const group = document.createElement("optgroup");
      group.label = "Other Hivelets";
      for (const other of state.otherProjects) {
        const opt = new Option(other.url ? other.name : `${other.name} (not running)`, "");
        opt.disabled = !other.url;
        if (other.url) opt.dataset.url = other.url;
        group.append(opt);
      }
      select.append(group);
    }
    select.value = state.selectedProjectId;
  }

  function renderQuotas() {
    const container = dom["quota-pills"];
    // Never blend providers or accounts: each record is its own entry.
    const sorted = [...state.quotas].sort((a, b) =>
      Number(b.remainingPct !== null) - Number(a.remainingPct !== null) || a.key.localeCompare(b.key)
    );
    const checking = quotaPending && !quotaChecked;
    const fingerprint = JSON.stringify([sorted, checking, new Date().toDateString()]);
    if (fingerprint === state.fingerprints.quotas) return;
    state.fingerprints.quotas = fingerprint;
    closeQuotaDetail();

    if (!sorted.length) {
      const note = document.createElement("span");
      note.className = "quota-note";
      note.textContent = checking ? "Checking quota…" : "No quota reported yet";
      container.replaceChildren(note);
      return;
    }
    keepFocus(container, () => container.replaceChildren(...sorted.map(createQuotaPill)));
  }

  function createQuotaPill(quota) {
    const container = dom["quota-pills"], detail = dom["quota-detail"];
    const hasReading = !["unknown", "stale"].includes(quota.status);
    const windows = hasReading ? quota.windows : [];
    const name = formatProviderName(quota.provider);
    const account = quota.accountLabel && quota.accountLabel !== "default" ? quota.accountLabel : "";

    const lines = [`${name}${account && ` (${account})`} · ${QUOTA_LABELS[quota.status]}` +
      (quota.observedAt ? ` · Read at ${formatRelativeOrClock(quota.observedAt)}` : "")];
    if (!windows.length) {
      if (quota.summary) lines.push(quota.summary);
      if (quota.resetAt) lines.push(formatResetDisplay(quota.resetAt));
    }
    for (const w of windows) {
      lines.push(`${limitLabel(w)} · ${w.remaining_pct}% left · ${formatResetDisplay(w.reset_at)}`);
    }

    const pill = document.createElement("button");
    pill.type = "button";
    pill.className = "quota-pill";
    pill.dataset.focusKey = quota.key;
    pill.setAttribute("aria-controls", "quota-detail");
    pill.setAttribute("aria-expanded", "false");
    pill.onclick = () => {
      state.quotaDetail = state.quotaDetail === quota.key ? null : quota.key;
      for (const button of container.querySelectorAll("button")) {
        button.setAttribute("aria-expanded", String(button === pill && state.quotaDetail !== null));
      }
      detail.textContent = lines.join("\n");
      detail.hidden = state.quotaDetail === null;
      detail.style.left = pill.offsetLeft + "px";
      detail.style.top = pill.offsetTop + pill.offsetHeight + 6 + "px";
    };

    const add = (className, text, parent = pill) => {
      const el = document.createElement("span");
      el.className = className;
      el.textContent = text;
      parent.append(el);
      return el;
    };
    add("quota-provider", name);
    if (account) add("quota-account", account);
    // With several model groups only the lowest limit of the two lowest groups fits. The details have all.
    const lowest = [...windows].sort((a, b) => a.remaining_pct - b.remaining_pct)
      .filter((w, i, all) => all.findIndex(other => other.label === w.label) === i).slice(0, 2);
    const readings = windows.length ? (windows[0].label ? lowest : windows) :
      hasReading && quota.remainingPct !== null ? [{remaining_pct: quota.remainingPct, reset_at: quota.resetAt}] : [];
    if (!readings.length) add("quota-note", QUOTA_LABELS[quota.status]);
    for (const w of readings) {
      const item = add("quota-window" + (w.remaining_pct <= 0 ? " is-out" : w.remaining_pct <= 20 ? " is-low" : ""), "");
      const left = add("quota-left", "", item);
      // A long group name is cut, the number never is.
      if (w.label) add("quota-group", groupLabel(w).replace(" and ", "/") + " ", left);
      left.append(`${w.minutes ? windowLabel(w.minutes) + " " : ""}${w.remaining_pct}% left`);
      // The day is enough for a weekly reset, and a group name leaves room for a reset only when it matters.
      // The details have every exact time.
      if (w.reset_at && (!w.label || w.remaining_pct <= 20)) add("quota-reset", "resets " + formatMoment(w.reset_at).replace(/^(\p{L}+\.?) \d.*/u, "$1"), item);
      add("quota-meter", "", item).style.setProperty("--left", w.remaining_pct + "%");
    }
    return pill;
  }

  function closeQuotaDetail() {
    state.quotaDetail = null;
    dom["quota-detail"].hidden = true;
    for (const button of dom["quota-pills"].querySelectorAll("button")) {
      button.setAttribute("aria-expanded", "false");
    }
  }

  function limitLabel(limit) {
    return [groupLabel(limit), limit.minutes && windowLabel(limit.minutes)].filter(Boolean).join(" ");
  }

  function groupLabel(limit) {
    return limit.label ? limit.label.charAt(0).toUpperCase() + limit.label.slice(1) : "";
  }

  function windowLabel(minutes) {
    if (minutes === 10080) return "7d";
    return minutes % 60 === 0 ? `${minutes / 60}h` : `${minutes}m`;
  }

  /* ------------------------------------------------------------------ *
   * Rendering: Left Pane Team Hierarchy & Solo Agents
   * ------------------------------------------------------------------ */

  function buildTree(agents) {
    const byId = new Map(agents.map(a => [a.id, a]));
    const childrenMap = new Map();
    const roots = [];
    for (const agent of agents) {
      const parentId = agent.parentAgentId;
      if (!parentId || parentId === agent.id || !byId.has(parentId)) roots.push(agent);
      else childrenMap.set(parentId, [...(childrenMap.get(parentId) || []), agent]);
    }
    return { roots, childrenMap };
  }

  function createSvg(tag, attrs, parent) {
    const el = document.createElementNS("http://www.w3.org/2000/svg", tag);
    for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, v);
    parent?.appendChild(el);
    return el;
  }

  function labelTerminalButton(button, agent) {
    button.textContent = agent.terminal ? "Return to CLI" : "Open CLI";
    button.title = agent.terminal ? "This CLI is still running" : "Continue this agent's session yourself, in its own CLI";
  }

  function createRemoveButton(agent) {
    const button = document.createElement("button");
    button.type = "button";
    button.className = "remove-btn";
    button.title = "Remove " + agent.name;
    button.setAttribute("aria-label", "Remove " + agent.name);
    const icon = createSvg("svg", {viewBox:"0 0 16 16", width:14, height:14, "aria-hidden":"true"}, button);
    createSvg("path", {
      d:"M3 4.5h10M6.5 4.5V3h3v1.5M4.5 4.5l.5 8.5h6l.5-8.5M7 7v3.5M9 7v3.5",
      fill:"none", stroke:"currentColor", "stroke-width":1.2, "stroke-linecap":"round", "stroke-linejoin":"round",
    }, icon);
    return button;
  }

  function createAgentCard(agent) {
    const card = document.createElement("button");
    card.type = "button";
    card.className = "agent-card";
    card.dataset.agentId = card.dataset.focusKey = agent.id;
    card.setAttribute("aria-current", String(state.selectedAgentId === agent.id));
    card.onclick = () => openConversation(agent.id);

    const status = describeStatus(agent);
    const dot = document.createElement("i");
    dot.className = "status-dot status-" + status.tone;
    const add = (className, text) => {
      const line = document.createElement("span");
      line.className = className;
      line.textContent = line.title = text;
      card.append(line);
    };
    card.append(dot);
    add("agent-name", agent.name);
    if (isOrchestrator(agent)) card.append(createOrchestratorTag());
    add("agent-state is-" + status.tone, status.label + (agent.peer ? " · on " + agent.peer : ""));
    return card;
  }

  function renderSubtree(agent, childrenMap, seen) {
    seen.add(agent.id);
    const branch = document.createElement("div");
    branch.className = "team-branch";
    branch.append(createAgentCard(agent));
    const children = (childrenMap.get(agent.id) || []).filter(a => !seen.has(a.id));
    if (children.length) {
      const list = document.createElement("div");
      list.className = "team-members";
      for (const child of children) list.append(renderSubtree(child, childrenMap, seen));
      branch.append(list);
    }
    return branch;
  }

  const compactGraph = window.matchMedia("(max-width: 760px)"); // keep in sync with styles.css
  let graphWidth = 0, graphHeight = 0;
  function setGraphVisible(visible) {
    dom["graph-view"].hidden = !visible;
    dom["inbox-view"].hidden = visible;
    dom["graph-tab"].setAttribute("aria-pressed", String(visible));
    dom["inbox-tab"].setAttribute("aria-pressed", String(!visible));
    if (visible) {
      renderGraph(shownAgents());
      sizeGraph();
    }
  }

  function openConversation(id) {
    setGraphVisible(false);
    selectAgent(id);
    if (compactGraph.matches) {
      document.querySelector(".conversation-pane").scrollIntoView({block:"start"});
    }
  }

  function sizeGraph() {
    const pane = dom["graph-scroll"];
    if (!pane.clientWidth || !graphWidth) return;
    // Large teams shrink a little, then scroll, so that text stays readable.
    const scale = compactGraph.matches ? 1 : Math.max(0.7, Math.min(1, (pane.clientWidth - 24) / graphWidth,
      (pane.clientHeight - 24) / graphHeight));
    dom["graph-stage"].style.transform = `scale(${scale})`;
    dom["graph-bounds"].style.width = graphWidth * scale + "px";
    dom["graph-bounds"].style.height = graphHeight * scale + "px";
  }


  /** This project's estimated share of each 5-hour window, with an optional ceiling. */
  function renderUsageLimits() {
    const section = dom["usage-limits"];
    const project = graphProject();
    const usage = (project?.usage || []).filter(u => u.account_label === "default");
    const stamp = JSON.stringify([project?.id, usage]);
    if (stamp === state.fingerprints.usage || section.contains(document.activeElement)) return;
    state.fingerprints.usage = stamp;
    section.replaceChildren();
    if (!usage.length) return;
    const title = document.createElement("h3");
    title.className = "pane-title";
    title.textContent = "Most this project may use of each 5-hour window";
    const help = document.createElement("p");
    help.className = "muted-note";
    help.textContent = "At the limit, new work waits for the reset. Work that is already running continues. " +
      "This project's share is an estimate that includes your own use while its agents work.";
    section.append(title, help);
    for (const item of usage) {
      const row = document.createElement("div");
      row.className = "usage-row" + (item.reached ? " is-reached" : "");
      const name = document.createElement("span");
      name.textContent = formatProviderName(item.provider);
      const note = document.createElement("small");
      note.textContent = `About ${item.used_pct}% used here` +
        (item.reached ? `. New work waits until ${formatMoment(item.resets_at)}` : "");
      const label = document.createElement("label");
      const input = document.createElement("input");
      Object.assign(input, {type: "number", min: 1, max: 100, placeholder: "none", value: item.max_pct ?? ""});
      input.setAttribute("aria-label", `Maximum ${formatProviderName(item.provider)} use for ${project.name}, percent`);
      input.onchange = async () => {
        const res = await apiRequest(`/api/projects/${encodeURIComponent(project.id)}/limits`, {
          method: "PUT", body: {provider: item.provider, max_pct: input.value === "" ? null : Number(input.value)},
        });
        showToast(res.ok ? (input.value === "" ? "Limit removed" : `Limit set to ${input.value}%`) : res.error,
          res.ok ? "ok" : "error");
        input.blur();
        state.fingerprints.usage = "";
        await refreshOverview();
      };
      label.append("Max", input, "%");
      row.append(name, label, note);
      section.append(row);
    }
  }

  /** How agents of the shown project are launched. The server decides this at startup. */
  function renderPermissions() {
    const line = dom["permission-line"];
    const permissions = graphProject()?.permissions;
    line.hidden = !permissions;
    if (!permissions) return;
    line.classList.toggle("is-warning", permissions.mode === "full");
    line.textContent = {
      full: "Agents here run any command without asking.",
      edit: "Agents here may edit files. Other commands can stop and wait for approval.",
    }[permissions.mode] || "Agents here use each CLI's own permission settings.";
    line.title = Object.entries(permissions.flags || {}).map(([name, flag]) => `${name}: ${flag}`).join("\n");
  }

  function graphProject() {
    return state.projects.find(p => p.id === state.selectedProjectId) ||
      (state.projects.length === 1 ? state.projects[0] : null);
  }


  const NODE_WIDTH = 228, NODE_SLOT = 252, GRAPH_SIDE = 10;

  // Axis-aligned line with softly rounded corners.
  function roundedPath(points, radius = 7) {
    let d = `M${points[0][0]} ${points[0][1]}`;
    for (let i = 1; i < points.length - 1; i++) {
      const [px, py] = points[i - 1], [x, y] = points[i], [nx, ny] = points[i + 1];
      const r = Math.min(radius, (Math.abs(x - px) + Math.abs(y - py)) / 2, (Math.abs(nx - x) + Math.abs(ny - y)) / 2);
      d += ` L${x - Math.sign(x - px) * r} ${y - Math.sign(y - py) * r}` +
        ` Q${x} ${y} ${x + Math.sign(nx - x) * r} ${y + Math.sign(ny - y) * r}`;
    }
    const [x, y] = points.at(-1);
    return `${d} L${x} ${y}`;
  }

  // Puts each span in the first lane where it overlaps nothing; returns the number of lanes.
  function assignLanes(spans) {
    const lanes = [];
    for (const span of spans) {
      const lo = Math.min(span.from, span.to) - 8, hi = Math.max(span.from, span.to) + 8;
      let lane = lanes.findIndex(used => used.every(([a, b]) => hi <= a || lo >= b));
      if (lane < 0) lane = lanes.push([]) - 1;
      lanes[lane].push([lo, hi]);
      span.lane = lane;
    }
    return lanes.length;
  }

  // Spreads arrow ends along one node edge, ordered by where they lead.
  function spreadPorts(ends, start, length, reserved) {
    ends.sort((a, b) => a.toward - b.toward);
    ends.forEach((end, i) => {
      end.at = start + length * (i + 1) / (ends.length + 1);
      // Team lines own the centre of an edge.
      if (Math.abs(end.at - reserved) < 8) end.at = reserved + (ends.length === 1 ? 28 : 12);
    });
  }

  /**
   * Places agents and routes message arrows only through free space: horizontal runs use
   * the channel between two rows, vertical runs use a gap between nodes. Narrow panels
   * stack the agents and route every arrow through a gutter on the right.
   */
  function layoutGraph(agents, childrenMap, byId, links, narrowWidth) {
    const points = new Map(), seen = new Set(), order = [], branches = [];
    let leaf = 0;
    function place(agent, level) {
      seen.add(agent.id);
      const point = {level, worker: agent.worker, height: agent.worker ? 60 : 136};
      points.set(agent.id, point);
      order.push(point);
      const children = [];
      for (const child of childrenMap.get(agent.id) || []) {
        if (!seen.has(child.id)) children.push(place(child, level + 1));
      }
      point.x = children.length ? (children[0].x + children.at(-1).x) / 2
        : GRAPH_SIDE + NODE_SLOT * leaf++ + NODE_SLOT / 2;
      for (const child of children) branches.push([point, child]);
      return point;
    }
    for (const a of agents) if (!byId.has(a.parentAgentId) && !seen.has(a.id)) place(a, 0);
    // Preserve unparented agents and break cycles in imported team data.
    for (const a of agents) if (!seen.has(a.id)) place(a, 0);

    const routes = links.map(link => ({...link, a: points.get(link.from), b: points.get(link.to)}));
    if (narrowWidth) return layoutNarrow(order, branches, routes, points, narrowWidth);

    const rows = [];
    for (const p of order) rows[p.level] = Math.max(rows[p.level] || 0, p.height);
    for (const p of order) if (!p.worker) p.height = rows[p.level];

    const edges = new Map();
    const attach = (point, edge, toward) => {
      const end = {toward};
      if (!edges.has(point)) edges.set(point, {top: [], bottom: []});
      edges.get(point)[edge].push(end);
      return end;
    };
    for (const r of routes) {
      r.up = r.b.level < r.a.level;
      r.down = r.b.level > r.a.level;
      r.start = attach(r.a, r.up ? "top" : "bottom", r.b.x);
      r.end = attach(r.b, r.down ? "top" : "bottom", r.a.x);
    }
    for (const [point, sides] of edges) {
      const left = point.x - NODE_WIDTH / 2 + 20;
      spreadPorts(sides.top, left, NODE_WIDTH - 40, point.x);
      spreadPorts(sides.bottom, left, NODE_WIDTH - 40, point.x);
    }

    // Nearest vertical gap that crosses no node and no earlier vertical run.
    const columns = [];
    function freeColumn(lo, hi, target) {
      const blocked = order.filter(p => p.level >= lo && p.level <= hi)
        .map(p => [p.x - NODE_WIDTH / 2 - 9, p.x + NODE_WIDTH / 2 + 9])
        .concat(columns.filter(c => c.lo <= hi && c.hi >= lo).map(c => [c.x - 7, c.x + 7]));
      const x = [target, ...blocked.flat()]
        .filter(c => c >= 6 && blocked.every(([l, r]) => c <= l || c >= r))
        .sort((a, b) => Math.abs(a - target) - Math.abs(b - target))[0];
      columns.push({x, lo, hi});
      return x;
    }

    const channels = rows.map(() => []);
    for (const r of routes) {
      const first = r.up ? r.a.level - 1 : r.a.level;
      const last = r.down ? r.b.level - 1 : r.b.level;
      if (first === last) r.runs = [{from: r.start.at, to: r.end.at}];
      else {
        const x = freeColumn(Math.min(first, last) + 1, Math.max(first, last), r.end.at);
        r.runs = [{from: r.start.at, to: x}, {from: x, to: r.end.at}];
      }
      r.runs[0].channel = first;
      r.runs.at(-1).channel = last;
      for (const run of r.runs) channels[run.channel].push(run);
    }

    let y = 20;
    const laneTop = [];
    rows.forEach((height, level) => {
      for (const p of order) if (p.level === level) p.top = y;
      const spans = channels[level];
      // Right-going runs nest from the right, left-going runs from the left.
      spans.sort((a, b) => (a.to < a.from) - (b.to < b.from) ||
        (a.to < a.from ? a.from - b.from : b.from - a.from));
      const lanes = assignLanes(spans);
      y += height;
      laneTop[level] = y + 32;
      const isLast = level === rows.length - 1;
      y += lanes ? 32 + (lanes - 1) * 10 + (isLast ? 14 : 30) : isLast ? 20 : 52;
    });

    for (const r of routes) {
      const bottom = p => p.top + p.height;
      const start = [r.start.at, r.up ? r.a.top - 1 : bottom(r.a) + 1];
      const pts = [start];
      for (const run of r.runs) {
        const laneY = laneTop[run.channel] + run.lane * 10;
        pts.push([run.from, laneY], [run.to, laneY]);
      }
      pts.push([r.end.at, r.down ? r.b.top - 3 : bottom(r.b) + 3]);
      r.origin = start;
      r.d = roundedPath(pts);
    }
    for (const p of order) {
      p.left = p.x - NODE_WIDTH / 2;
      p.width = NODE_WIDTH;
    }
    return {
      points, routes,
      teams: branches.map(([p, c]) => {
        const bar = laneTop[p.level] - 16;
        return roundedPath([[p.x, p.top + p.height], [p.x, bar], [c.x, bar], [c.x, c.top]], 9);
      }),
      width: Math.max(GRAPH_SIDE * 2 + NODE_SLOT * Math.max(1, leaf), ...columns.map(c => c.x + 8)),
      height: Math.max(y, 160),
    };
  }

  function layoutNarrow(order, branches, routes, points, width) {
    let y = 12;
    for (const p of order) {
      p.top = y;
      p.left = Math.min(p.level, 4) * 20;
      p.ends = [];
      y += p.height + 14;
    }
    for (const r of routes) {
      r.a.ends.push(r.start = {toward: r.b.top});
      r.b.ends.push(r.end = {toward: r.a.top});
    }
    for (const p of order) spreadPorts(p.ends, p.top, p.height, -100);
    const runs = routes.map(r => r.run = {from: r.start.at, to: r.end.at});
    runs.sort((a, b) => Math.abs(a.to - a.from) - Math.abs(b.to - b.from));
    // Beyond eight parallel arrows, share lanes rather than squeeze the agents.
    const lanes = Math.min(8, assignLanes(runs));
    const right = width - (lanes ? 18 + (lanes - 1) * 8 + 4 : 2);
    for (const p of order) p.width = right - p.left;
    for (const r of routes) {
      const x = right + 18 + (r.run.lane % 8) * 8;
      r.origin = [right + 1, r.start.at];
      r.d = roundedPath([r.origin, [x, r.start.at], [x, r.end.at], [right + 3, r.end.at]]);
    }
    return {
      points, routes, width, height: Math.max(y, 150),
      teams: branches.map(([p, c]) => roundedPath(
        [[p.left + 10, p.top + p.height], [p.left + 10, c.top + 24], [Math.max(c.left, p.left + 18), c.top + 24]], 8)),
    };
  }

  function renderGraph(agents) {
    const project = graphProject();
    // 0 draws the wide tree; otherwise the width of the narrow, indented one.
    const layout = compactGraph.matches ? Math.max(270, dom["graph-scroll"].clientWidth - 24) : 0;
    const stamp = JSON.stringify([agents, state.handoffs, state.results, state.workers, state.projects, state.selectedProjectId,
      state.loaded, layout, [...state.fresh], !agents.length && [state.joinWith, missingProviders()]]);
    if (stamp === state.fingerprints.graph) return;
    state.fingerprints.graph = stamp;
    keepFocus(dom["graph-view"], () => {
      renderLeadSelect(project);
      renderResults();
      renderAttention(agents);
      renderHandoffs(agents);
      renderStage(agents, layout);
    });
    sizeGraph();
  }

  function renderLeadSelect(project) {
    const selector = dom["orchestrator"];
    selector.replaceChildren(new Option("No lead", ""));
    if (!project) return;
    for (const a of state.agents.filter(a => a.projectId === project.id)) selector.add(new Option(a.name, a.id));
    selector.value = project.orchestrator || "";
  }

  function createRow(className, title, text, open) {
    const row = document.createElement("button");
    row.type = "button";
    row.className = "graph-route " + className;
    const strong = document.createElement("strong"), span = document.createElement("span");
    strong.textContent = title;
    span.textContent = span.title = text;
    row.append(strong, span);
    row.onclick = open;
    return row;
  }

  function renderResults() {
    dom["results"].hidden = !state.results.length;
    dom["result-list"].replaceChildren(...state.results.map(result => {
      const agent = state.agents.find(a => a.id === result.sender_id);
      const project = !state.selectedProjectId && state.projects.length > 1 &&
        state.projects.find(p => p.id === result.project_id)?.name;
      const row = createRow("result-row", agent ? describeName(agent) : result.sender,
        [project, formatRelativeOrClock(result.created_at)].filter(Boolean).join(" · "),
        async () => {
          if (result.project_id !== state.selectedProjectId && !await switchProject(result.project_id)) return;
          state.expandedTexts.add(result.id + ":body");
          state.revealMessage = result.id;
          // An agent that left the team has no conversation of its own any more.
          openConversation(state.agents.some(a => a.id === result.sender_id) ? result.sender_id : null);
        });
      const text = document.createElement("span");
      text.className = "result-text";
      text.textContent = result.body;
      row.firstChild.after(text);
      row.dataset.focusKey = "result:" + result.id;
      return row;
    }));
  }

  /** Only what stays stuck until the operator does something. */
  function renderAttention(agents) {
    const rows = [];
    const add = (agent, title, text) => {
      const row = createRow("attention-row", title, text, () => openConversation(agent.id));
      row.dataset.focusKey = "attention:" + agent.id;
      rows.push(row);
    };
    const mail = count => count === 1 ? "1 message" : `${count} messages`;
    for (const agent of agents) {
      if (agent.live) {
        if (!agent.listening && agent.queuedCount) {
          add(agent, `${describeName(agent)} has ${mail(agent.queuedCount)}`, "Your session is not listening. Ask it to read its mail.");
        }
      } else if (agent.needsReset && agent.status !== "active") {
        add(agent, `${describeName(agent)} cannot continue`, agent.lastError || "Its session was never confirmed. Reset it to go on.");
      } else if (agent.hold) {
        // Without a reset time Hivelet never checks again by itself.
        if (!agent.hold.checks_left) {
          add(agent, `${describeName(agent)} waits for quota`, `${formatProviderName(agent.hold.provider)} gave no usable reset ` +
            "time, so this task will not start by itself. Cancel or reassign it in the conversation.");
        }
      } else if (agent.status === "failed") {
        add(agent, `${describeName(agent)} failed`, agent.lastError || "Open the conversation to see why.");
      } else if (agent.status === "stopped" && agent.queuedCount) {
        add(agent, `${describeName(agent)} is stopped`, `${mail(agent.queuedCount)} waiting. Resume it to go on.`);
      }
    }
    if (!rows.length) rows.push(state.loaded && agents.length ? "Nothing needs you right now." : "");
    dom["attention-list"].replaceChildren(...rows);
  }

  function renderHandoffs(agents) {
    const byId = new Map(agents.map(a => [a.id, a]));
    const rows = [];
    for (const route of state.handoffs) {
      const from = byId.get(route.sender_id), to = byId.get(route.recipient_id);
      if (!from || !to) continue;
      const kind = route.predecessor ? "Takes over from " + route.predecessor :
        route.replaces_message_id ? "Takeover" : {ask: "Question", report: "Report"}[route.intent] || "Task";
      const project = !state.selectedProjectId && state.projects.length > 1 &&
        state.projects.find(p => p.id === route.project_id)?.name;
      const row = createRow(state.fresh.has(route.id) ? "is-fresh" : "", `${describeName(from)} → ${describeName(to)}`,
        [kind, route.delivery_state, project, formatRelativeOrClock(route.updated_at)].filter(Boolean).join(" · "),
        async () => {
          if (route.project_id !== state.selectedProjectId && !await switchProject(route.project_id)) return;
          if (state.agents.some(agent => agent.id === to.id)) openConversation(to.id);
        });
      row.classList.toggle("is-open", isOpenRequest(route));
      row.dataset.focusKey = "route:" + route.id;
      rows.push(row);
    }
    dom["handoff-list"].replaceChildren(...(rows.length ? rows : ["No messages between agents yet."]));
  }

  // Resolves to false when the user moved on while the project was loading.
  async function switchProject(projectId) {
    state.selectedProjectId = projectId;
    state.agents = [];
    state.loaded = false;
    selectAgent(null);
    return await refreshOverview() && !state.selectedAgentId && state.selectedProjectId === projectId;
  }

  function createEmptyState(titleText, hintText) {
    const empty = document.createElement("div"), title = document.createElement("p"), hint = document.createElement("p");
    empty.className = "empty-state";
    title.className = "empty-title";
    title.textContent = titleText;
    hint.className = "empty-hint";
    hint.textContent = hintText;
    empty.append(title, hint);
    return empty;
  }

  function createButton(className, label, onclick) {
    const button = document.createElement("button");
    button.type = "button";
    button.className = className;
    button.textContent = label;
    button.onclick = onclick;
    return button;
  }

  // The server looks for each CLI when it starts. Its quota note is where it says that one was not found.
  function missingProviders() {
    return Object.keys(PROVIDER_LABELS).filter(provider => state.quotas.some(q =>
      q.provider === provider && q.accountLabel === "default" && q.status === "unknown" &&
      ((q.source === "unsupported" && !q.summary.startsWith("Quota probe failed")) ||
        q.summary.includes("FileNotFoundError"))));
  }

  function createStartState() {
    if (!state.loaded) return createEmptyState("Loading…", "");
    const project = graphProject();
    if (project) {
      const empty = createEmptyState("No agents yet", `Add the first agent to ${project.name || "this project"}.`);
      empty.append(createButton("btn btn-primary btn-sm", "Add agent", openAddAgent));
      return empty;
    }
    return state.projects.length
      ? createEmptyState("No agents yet", "Choose a project to add agents to it.") : createFirstRun();
  }

  function createFirstRun() {
    const missing = missingProviders();
    const providers = Object.keys(PROVIDER_LABELS);
    const chosen = state.joinWith || providers.find(p => !missing.includes(p)) || providers[0];
    const port = location.port && location.port !== "8790" ? " --port " + location.port : "";
    const command = `hivelet join Lead --provider ${chosen}${port}`;

    const page = createEmptyState("Bring in the CLI you already use",
      "Open it in your project folder and ask it to run this command. It becomes the lead and shows up here.");
    page.classList.add("first-run");
    const choice = document.createElement("div");
    choice.className = "view-bar";
    choice.setAttribute("role", "group");
    choice.setAttribute("aria-label", "Your CLI");
    for (const provider of providers) {
      const button = createButton("", { claude: "Claude Code" }[provider] || PROVIDER_LABELS[provider], () => {
        state.joinWith = provider;
        renderHierarchy();
      });
      button.dataset.focusKey = "join:" + provider;
      button.setAttribute("aria-pressed", String(provider === chosen));
      choice.append(button);
    }
    const box = document.createElement("div"), code = document.createElement("code");
    box.className = "command-box";
    code.className = "command-code";
    code.textContent = command;
    const copy = createButton("btn btn-primary btn-xs", "Copy", () => copyText(command));
    copy.dataset.focusKey = "join:copy";
    box.append(code, copy);
    page.append(choice, box);
    if (missing.length) {
      const note = document.createElement("p");
      note.className = "muted-note";
      note.textContent = `Not found on this computer: ${missing.map(p => PROVIDER_LABELS[p]).join(", ")}. ` +
        "After installing one, restart Hivelet.";
      page.append(note);
    }
    const other = document.createElement("p");
    other.className = "empty-hint first-run-other";
    other.textContent = "Or let Hivelet suggest a team for a GitHub repository.";
    page.append(other, createButton("btn btn-secondary btn-sm", "Connect repo", openConnectRepoModal));
    return page;
  }

  function renderStage(agents, layout) {
    const stage = dom["graph-stage"];
    stage.replaceChildren();
    dom["graph-view"].classList.toggle("is-empty", !agents.length);
    const working = agents.filter(a => a.status === "active").length;
    dom["graph-count"].textContent = agents.length ? `${working} of ${agents.length} working` : "";
    if (!agents.length) {
      stage.append(createStartState());
      stage.style.width = stage.style.height = stage.style.transform = "";
      dom["graph-bounds"].style.width = dom["graph-bounds"].style.height = "";
      graphWidth = 0;
      return;
    }
    const children = state.workers.filter(w => !w.detached && w.state === "active" &&
      agents.some(a => a.id === w.parent_id));
    agents = agents.concat(children.map(w => ({id: w.id, name: w.name, parentAgentId: w.parent_id, worker: true})));
    const byId = new Map(agents.map(a => [a.id, a]));
    // One arrow per direction, however many open requests there are. Finished ones are only listed.
    const links = new Map();
    for (const route of state.handoffs) {
      const fresh = state.fresh.has(route.id);
      if (!byId.has(route.sender_id) || !byId.has(route.recipient_id) || !(fresh || isOpenRequest(route))) continue;
      const key = JSON.stringify([route.sender_id, route.recipient_id]);
      const link = links.get(key) || {from: route.sender_id, to: route.recipient_id, fresh: false};
      link.fresh ||= fresh;
      links.set(key, link);
    }
    const geometry = layoutGraph(agents, buildTree(agents).childrenMap, byId, [...links.values()], layout);
    graphWidth = geometry.width;
    graphHeight = geometry.height;
    stage.style.width = graphWidth + "px";
    stage.style.height = graphHeight + "px";
    const canvas = createSvg("svg", {class:"graph-lines", width: graphWidth, height: graphHeight, "aria-hidden": "true"}, stage);
    const marker = createSvg("marker", {
      id:"arrow", markerUnits:"userSpaceOnUse", markerWidth:12, markerHeight:12, refX:10, refY:6, orient:"auto",
    }, canvas);
    createSvg("path", {d:"M1 1.5 L11 6 L1 10.5 L3.5 6Z", class:"route-head"}, marker);
    for (const d of geometry.teams) createSvg("path", {d, class:"team-path"}, canvas);
    // Fresh arrows are drawn last so they stay on top.
    for (const r of geometry.routes.sort((a, b) => a.fresh - b.fresh)) {
      const cls = r.fresh ? " is-fresh" : "";
      createSvg("path", {d: r.d, class:"route-path" + cls, "marker-end":"url(#arrow)"}, canvas);
      createSvg("circle", {cx: r.origin[0], cy: r.origin[1], r:3, class:"route-origin" + cls}, canvas);
    }
    for (const agent of agents) {
      const node = agent.worker ? createWorkerNode(agent) : createAgentNode(agent);
      const point = geometry.points.get(agent.id);
      for (const side of ["left", "top", "width", "height"]) node.style[side] = point[side] + "px";
      stage.append(node);
    }
  }

  function createNode(agent, label, openId, lines) {
    const node = document.createElement("div");
    node.className = "graph-node" + (state.fresh.has(agent.id) ? " is-fresh" : "");
    const chat = document.createElement("button");
    chat.type = "button";
    chat.className = "graph-open";
    chat.dataset.focusKey = "chat:" + agent.id;
    chat.setAttribute("aria-label", label);
    // The label replaces the button's text for assistive tech, so repeat the details there.
    chat.setAttribute("aria-description", lines.map(([, text]) => text).filter(Boolean).join(". "));
    chat.onclick = () => openConversation(openId);
    const name = document.createElement("strong");
    name.textContent = name.title = agent.name;
    chat.append(name);
    for (const [className, text] of lines) {
      const line = document.createElement("span");
      line.className = className;
      line.textContent = line.title = text;
      chat.append(line);
    }
    node.append(chat);
    return node;
  }

  function createWorkerNode(worker) {
    const node = createNode(worker, "Open parent of " + worker.name, worker.parentAgentId, [["graph-task", "Helper, working"]]);
    node.classList.add("native-worker");
    return node;
  }

  function createAgentNode(agent) {
    const status = describeStatus(agent);
    const node = createNode(agent, "Open conversation with " + agent.name, agent.id,
      [["agent-state is-" + status.tone, status.label], ["graph-task", status.task || agent.role]]);
    node.classList.add("is-" + status.tone);
    const chat = node.firstChild;
    const dot = document.createElement("i");
    dot.className = "status-dot status-" + status.tone;
    chat.prepend(dot);
    if (isOrchestrator(agent)) chat.querySelector("strong").after(createOrchestratorTag());

    const foot = document.createElement("div");
    foot.className = "graph-foot";
    const model = document.createElement("span");
    model.textContent = describeModel(agent);
    model.title = describeModelSource(agent);
    foot.append(model);
    if (!agent.live && agent.provider !== "remote") {
      const cli = document.createElement("button");
      cli.type = "button";
      cli.dataset.focusKey = "cli:" + agent.id;
      labelTerminalButton(cli, agent);
      cli.onclick = () => openInteractiveCli(agent.id);
      foot.append(cli);
    }
    const remove = createRemoveButton(agent);
    remove.dataset.focusKey = "remove:" + agent.id;
    remove.onclick = () => promptRemoveAgent(agent.id);
    foot.append(remove);
    node.append(foot);
    return node;
  }

  function renderHierarchy() {
    const agents = shownAgents();
    if (!dom["graph-view"].hidden) renderGraph(agents);
    dom["all-comms-btn"].setAttribute("aria-current", String(state.selectedAgentId === null));

    const fingerprint = JSON.stringify([state.selectedAgentId, agents, state.handoffs, state.projects.map(p => p.orchestrator)]);
    if (fingerprint === state.fingerprints.hierarchy) return;
    state.fingerprints.hierarchy = fingerprint;
    const { roots, childrenMap } = buildTree(agents);
    const seen = new Set();
    keepFocus(dom["agent-hierarchy"], () => {
      dom["agent-hierarchy"].replaceChildren(...roots.map(root => renderSubtree(root, childrenMap, seen)));
      // Imported team data can contain a cycle, which has no root.
      for (const a of agents) if (!seen.has(a.id)) dom["agent-hierarchy"].append(renderSubtree(a, childrenMap, seen));
      if (!agents.length) dom["agent-hierarchy"].append(state.loaded ? "No agents yet." : "Loading…");
    });
  }

  /* ------------------------------------------------------------------ *
   * Rendering: Right Pane Conversation Header, Timeline, Composer
   * ------------------------------------------------------------------ */

  function renderConversationHeader() {
    const agent = getSelectedAgent();
    const status = agent && describeStatus(agent);
    const project = state.projects.find(p => String(p.id) === state.selectedProjectId);
    const fingerprint = JSON.stringify([agent, status, agent && isOrchestrator(agent), project?.name]);
    if (fingerprint === state.fingerprints.header) return;
    state.fingerprints.header = fingerprint;

    dom["selected-orchestrator"].hidden = !agent || !isOrchestrator(agent);
    dom["selected-status-dot"].hidden = dom["selected-provider-badge"].hidden = dom["session-menu-wrap"].hidden = !agent;
    dom["header-open-cli-btn"].hidden = !agent || agent.live || agent.provider === "remote";
    if (!agent) {
      dom["selected-title"].textContent = "All messages";
      dom["selected-subtitle"].textContent = dom["selected-subtitle"].title = project?.name || "All projects";
      return;
    }
    dom["selected-status-dot"].className = "status-dot status-" + status.tone;
    dom["selected-title"].textContent = agent.name;
    const profile = agent.accountLabel && agent.accountLabel !== "default" && "profile " + agent.accountLabel;
    dom["selected-provider-badge"].textContent = [
      agent.role, !agent.role.includes(describeModel(agent)) && describeModel(agent), profile].filter(Boolean).join(" · ");
    dom["selected-provider-badge"].title = [describeModelSource(agent), agent.createdBy && "Created by " + agent.createdBy]
      .filter(Boolean).join("\n");
    dom["selected-subtitle"].textContent = dom["selected-subtitle"].title =
      [status.label, status.task].filter(Boolean).join(" · ");
    labelTerminalButton(dom["header-open-cli-btn"], agent);

    // Hivelet does not run the operator's own session, so it cannot stop, open or restart it.
    for (const item of dom["session-menu"].children) {
      const action = item.dataset.sessionAction;
      item.hidden = (agent.live && action !== "remove") || (action === "toggle" && agent.needsReset) ||
        (agent.provider === "remote" && !["toggle", "remove"].includes(action));
      if (action === "toggle") item.textContent = agent.status === "stopped" ? "Resume" : "Stop";
    }
  }

  // Only explicit handoff metadata can link a name to a project conversation.
  function createRouteActor(msg, label, agentId) {
    const matches = state.agents.filter(a =>
      agentId ? a.id === agentId : a.name.toLowerCase() === label.toLowerCase()
    );
    const target = matches.length === 1 ? matches[0] : null;
    const link = msg.channel === "agent" && msg.project_id && target &&
      (msg.project_id !== state.selectedProjectId || target.id !== state.selectedAgentId);
    const actor = document.createElement(link ? "button" : "span");
    actor.className = "route-actor";
    actor.textContent = label;
    if (!link) return actor;

    actor.type = "button";
    actor.classList.add("route-link");
    actor.setAttribute("aria-label", `Open conversation with ${label}`);
    actor.addEventListener("click", async () => {
      if (state.selectedProjectId !== msg.project_id && !await switchProject(msg.project_id)) return;
      if (!state.agents.some(a => a.id === target.id && a.projectId === msg.project_id)) {
        showToast("This agent is unavailable in that project.", "warn");
        return;
      }
      selectAgent(target.id);
      dom["composer-input"].focus({ preventScroll: true });
    });
    return actor;
  }

  const COLLAPSE_MIN_CHARS = 700;
  const COLLAPSE_MIN_LINES = 10;
  let collapsibleSeq = 0;

  // Appends textEl; long text is visually clipped (full text stays in the DOM, unmodified).
  function appendCollapsible(parent, textEl, key) {
    parent.appendChild(textEl);
    const text = textEl.textContent;
    // Without a stable message id the expanded state could not survive polling; never clip then.
    if (!key) return;
    if (text.length < COLLAPSE_MIN_CHARS && text.split("\n").length <= COLLAPSE_MIN_LINES) return;

    textEl.id = `collapsible-text-${++collapsibleSeq}`;
    textEl.classList.add("is-collapsible");
    const toggle = document.createElement("button");
    toggle.type = "button";
    toggle.className = "text-toggle";
    toggle.dataset.focusKey = key;
    toggle.setAttribute("aria-controls", textEl.id);
    const apply = () => {
      const expanded = state.expandedTexts.has(key);
      textEl.classList.toggle("is-collapsed", !expanded);
      toggle.setAttribute("aria-expanded", String(expanded));
      toggle.textContent = expanded ? "Show less" : "Show more";
    };
    toggle.addEventListener("click", () => {
      if (state.expandedTexts.has(key)) state.expandedTexts.delete(key);
      else state.expandedTexts.add(key);
      apply();
    });
    apply();
    parent.appendChild(toggle);
  }

  function renderTimeline(forceScrollBottom) {
    const el = dom["message-timeline"];
    if (!el) return;

    const fingerprint = JSON.stringify([
      state.selectedProjectId, state.selectedAgentId, state.projects.map(p => p.orchestrator),
      state.agents.map(a => [a.id, a.name, a.projectId, a.taskMessageId, a.status, Boolean(a.hold)]),
      state.handoffs.map(r => r.replaces_message_id),
      state.messages.map((m) => [
        m.id,
        m.project_id, m.channel, m.recipient_agent_id,
        m.sender,
        m.recipient,
        m.body,
        m.reply_body || m.reply || m.response || "",
        m.delivery_state || m.status,
        m.error || "",
        m.updated_at || m.created_at || "",
      ])
    ]);
    if (fingerprint === state.fingerprints.timeline) return;
    state.fingerprints.timeline = fingerprint;

    // Preserve user scroll position non-destructively during background polling
    const prevScrollTop = el.scrollTop;
    const distanceFromBottom = el.scrollHeight - el.scrollTop - el.clientHeight;
    const wasNearBottom = distanceFromBottom < 48;

    if (state.messages.length === 0) {
      el.replaceChildren(createEmptyState("No messages yet",
        state.selectedAgentId ? "Write below to start." : "Choose an agent to write to it."));
      return;
    }

    let revealed = null;
    const fragment = document.createDocumentFragment();
    for (const msg of state.messages) {
      const card = document.createElement("article");
      const sender = String(msg.sender || "unknown");
      const recipient = String(msg.recipient || msg.agent_name || "agent");
      const delivery = normalizeDeliveryState(msg);

      card.className = `message-item${sender.toLowerCase() === "user" ? " is-from-user" : ""}`;
      const isResult = msg.channel === "result";
      if (msg.id && msg.id === state.revealMessage) revealed = card;
      if (isResult || msg.channel === "notice") {
        card.classList.add(isResult ? "is-result" : "is-notice");
        const kind = document.createElement("span");
        kind.className = "notice-label";
        kind.textContent = isResult ? "Result for you" : "From Hivelet";
        card.append(kind);
      }

      const head = document.createElement("div");
      head.className = "message-head";

      const route = document.createElement("div");
      route.className = "message-route";

      const fromSpan = createRouteActor(msg, sender);

      const arrow = document.createElement("span");
      arrow.className = "route-arrow";
      arrow.setAttribute("aria-hidden", "true");
      arrow.textContent = "→";

      const toSpan = createRouteActor(msg, recipient, msg.recipient_agent_id);

      route.append(fromSpan, arrow, toSpan);

      const meta = document.createElement("div");
      meta.className = "message-meta";

      const timeStr = formatRelativeOrClock(msg.created_at || msg.timestamp);
      if (timeStr) {
        const timeEl = document.createElement("span");
        timeEl.className = "message-time";
        timeEl.textContent = timeStr;
        meta.appendChild(timeEl);
      }

      const badge = document.createElement("span");
      badge.className = `delivery-badge delivery-${delivery}`;
      badge.textContent = DELIVERY_LABELS[delivery] || delivery;
      if (!isResult) meta.appendChild(badge);

      head.append(route, meta);
      card.appendChild(head);

      // Unmodified message body (verbatim textContent)
      const bodyEl = document.createElement("p");
      bodyEl.className = "message-body";
      bodyEl.textContent = String(msg.body ?? "");
      const msgKey = msg.id ? String(msg.id) : "";
      appendCollapsible(card, bodyEl, msgKey && `${msgKey}:body`);

      // Optional reply body attached directly to message
      const replyText = msg.reply_body ?? msg.reply ?? msg.response ?? "";
      if (typeof replyText === "string" && replyText.trim() !== "") {
        const replyBox = document.createElement("div");
        replyBox.className = "message-reply";
        const replyLabel = document.createElement("span");
        replyLabel.className = "message-reply-label";
        replyLabel.textContent = `${recipient} replied`;
        const replyBody = document.createElement("p");
        replyBody.className = "message-reply-body";
        replyBody.textContent = replyText;
        replyBox.appendChild(replyLabel);
        appendCollapsible(replyBox, replyBody, msgKey && `${msgKey}:reply`);
        card.appendChild(replyBox);
      }

      if (delivery === "failed" && msg.error) {
        const errEl = document.createElement("p");
        errEl.className = "message-error";
        errEl.textContent = describeError(msg.error);
        card.appendChild(errEl);
      }

      const actions = document.createElement("div");
      actions.className = "message-actions";
      if (msg.id && msg.project_id && msg.recipient_agent_id && delivery === "answered") appendForward(actions, msg);
      const lead = state.projects.find(p => p.id === msg.project_id)?.orchestrator;
      const owner = state.agents.find(a => a.id === msg.recipient_agent_id && a.projectId === msg.project_id);
      const successor = state.handoffs.find(r => r.replaces_message_id === msg.id);
      const addAction = (key, label, title, onclick) => {
        const button = document.createElement("button");
        button.type = "button";
        button.className = "btn btn-secondary btn-xs";
        button.dataset.focusKey = key + ":" + msg.id;
        button.textContent = label;
        button.title = title;
        button.onclick = onclick;
        actions.append(button);
        return button;
      };
      const addRequest = (key, label, title, path, done) => {
        const button = addAction(key, label, title, async () => {
          button.disabled = true;
          const res = await apiRequest(`/api/messages/${encodeURIComponent(msg.id)}/${path}`, {method:"POST"});
          button.disabled = false;
          showToast(res.ok ? done : res.error, res.ok ? "ok" : "error");
          await refreshOverview();
          await refreshMessages();
        });
      };
      const next = successor && state.agents.find(a => a.id === successor.recipient_id);
      const isCurrent = msg.id && owner?.taskMessageId === msg.id;
      const canReassign = lead && isCurrent && lead !== owner.id;
      if (next) {
        addAction("follow", `Continue with ${next.name} →`, "", () => selectAgent(next.id));
      } else if (successor) {
        // The replacement was removed since.
      } else if (isCurrent && owner.hold && delivery === "queued") {
        addRequest("cancel", "Cancel", "Drop this task. The sender is told.", "cancel-hold", "Task cancelled");
        if (canReassign) {
          addRequest("takeover", "Let the lead reassign it", "Cancel it here and ask the lead who should do it instead",
            "takeover", "The lead was asked to reassign this task");
        }
      } else if (canReassign && owner.status !== "stopped" && delivery !== "queued" && !wasCancelled(msg.error) &&
          ["ui", "cli", "agent", "api"].includes(msg.channel)) {
        addRequest("takeover", "Request handoff", "Ask the lead to give this task to someone else",
          "takeover", "Handoff requested");
      }
      if (actions.childElementCount) card.append(actions);

      fragment.appendChild(card);
    }

    keepFocus(el, () => el.replaceChildren(fragment));

    state.revealMessage = null;
    if (revealed) {
      revealed.scrollIntoView({block:"start"});
    } else if (forceScrollBottom || wasNearBottom) {
      el.scrollTop = el.scrollHeight;
    } else {
      el.scrollTop = prevScrollTop;
    }
  }

  function appendForward(box, msg) {
    const sender = state.agents.find(a => a.id === msg.recipient_agent_id);
    const targets = state.agents.filter(a => a.id !== sender?.id && a.projectId === msg.project_id);
    if (!sender || !targets.length || typeof msg.reply_body !== "string") return;
    const row = document.createElement("details");
    row.className = "reply-forward";
    const summary = document.createElement("summary");
    summary.className = "btn btn-ghost btn-xs";
    summary.textContent = "Forward…";
    const select = document.createElement("select");
    select.className = "project-select";
    select.setAttribute("aria-label", "Forward reply from " + sender.name);
    select.dataset.focusKey = "forward:" + msg.id;
    select.add(new Option("Choose teammate", ""));
    for (const target of targets) select.add(new Option(target.name, target.id));
    const send = document.createElement("button");
    send.type = "button";
    send.textContent = "Forward reply";
    send.title = "Send this exact answer as a new task";
    send.className = "btn btn-secondary btn-xs";
    send.disabled = true;
    select.onchange = () => { send.disabled = !select.value; };
    send.onclick = async () => {
      const target = targets.find(a => a.id === select.value);
      if (!target || send.disabled) return;
      send.disabled = select.disabled = true;
      const res = await apiRequest(`/api/agents/${encodeURIComponent(target.id)}/messages`, {
        method: "POST",
        body: {
          channel:"agent", sender:sender.name, body:msg.reply_body, project_id:msg.project_id,
          thread_ref:msg.thread_ref || msg.id, idempotency_key:`forward:${msg.id}:${target.id}`,
        },
      });
      send.disabled = select.disabled = false;
      const delivery = res.data?.message?.delivery_state;
      if (!res.ok || delivery === "failed") {
        showToast(res.error || res.data?.message?.error || "Handoff failed", "error");
        return;
      }
      showToast(`${sender.name} → ${target.name} · ${delivery}`, "ok");
      await refreshOverview();
      await refreshMessages();
    };
    row.append(summary, select, send);
    box.appendChild(row);
  }

  function syncComposerControls() {
    const agent = getSelectedAgent();
    const input = dom["composer-input"];
    const sendBtn = dom["send-btn"];
    const queueBtn = dom["queue-next-btn"];
    const steerBtn = dom["interrupt-steer-btn"];
    const notice = dom["composer-notice"];
    const hint = dom["composer-hint"];

    if (!input || !sendBtn || !queueBtn || !steerBtn || !notice || !hint) return;

    dom["turn-settings"].hidden = !agent || agent.provider === "remote";
    if (!agent) {
      input.disabled = true;
      input.placeholder = "Choose an agent to write to";
      sendBtn.hidden = false;
      sendBtn.disabled = true;
      queueBtn.hidden = true;
      steerBtn.hidden = true;
      notice.hidden = true;
      hint.textContent = "Ctrl+Enter to send";
      return;
    }

    const isSending = state.sendingAgents.has(agent.id);
    const settings = [dom["turn-model"].value, dom["turn-effort"].value].filter(Boolean);
    dom["turn-summary"].textContent = settings.length
      ? "This turn · " + settings.join(" · ") : "Model & effort";
    const hasText = input.value.trim().length > 0;
    input.disabled = false;
    input.placeholder = `Message ${agent.name}...`;

    const isBusy = agent.status === "active";
    const isStopped = agent.status === "stopped";
    if (agent.needsReset && !isBusy && !agent.live) {
      sendBtn.hidden = queueBtn.hidden = steerBtn.hidden = true;
      notice.hidden = false;
      notice.className = "composer-notice is-warning";
      notice.textContent = "This session never started properly, so it cannot continue. ";
      const reset = document.createElement("button");
      reset.type = "button";
      reset.className = "btn btn-accent btn-xs";
      reset.textContent = "Reset session";
      reset.onclick = () => promptExplicitSessionAction(agent.id, "reset");
      notice.append(reset);
      hint.textContent = "";
      return;
    }
    const canInterruptSteer = !agent.terminal && agent.capabilities.supports_mid_turn_interrupt_steer === true &&
      !!agent.providerSessionRef;

    if (isBusy) {
      sendBtn.hidden = true;
      queueBtn.hidden = false;
      steerBtn.hidden = !canInterruptSteer;

      queueBtn.disabled = isSending || !hasText;
      steerBtn.disabled = isSending || !hasText || !canInterruptSteer;

      steerBtn.title = "Stops the current work and continues the same conversation with your message. Unfinished output may be lost.";

      notice.hidden = false;
      notice.className = "composer-notice";
      notice.textContent = agent.terminal
        ? "This agent's CLI is open. Your message waits until you end that CLI."
        : `${agent.name} is working. Your message is next.`;

      hint.textContent = "Ctrl+Enter to queue";
    } else {
      sendBtn.hidden = false;
      queueBtn.hidden = true;
      steerBtn.hidden = true;
      sendBtn.disabled = isSending || !hasText;
      sendBtn.textContent = isSending ? "Sending..." : "Send";

      const held = isStopped ? `${agent.name} is stopped. Messages wait until you resume it.` :
        agent.live ? (agent.listening ? "" : "This is your own session and it is not listening. Mail waits until that session reads it.") :
        agent.hold ? `${describeHold(agent.hold)}${holdReading(agent.hold)}. ` +
          (agent.hold.reason === "quota_exhausted" ? "The interrupted task then continues. " : "") +
          "New messages wait too." : "";
      notice.hidden = !held;
      notice.className = "composer-notice is-warning";
      notice.textContent = held;

      hint.textContent = "Ctrl+Enter to send";
    }
  }

  /* ------------------------------------------------------------------ *
   * Actions: Send Message, Session Lifecycle, Open CLI
   * ------------------------------------------------------------------ */

  async function submitMessage(steeringMode) {
    const agent = getSelectedAgent();
    if (!agent || !dom["composer-input"]) return;
    if (agent.needsReset) return;
    if (state.sendingAgents.has(agent.id)) return;

    const rawBody = dom["composer-input"].value;
    if (!rawBody.trim()) return;

    const draft = currentDraft();
    if (!draft.idempotencyKey) {
      draft.idempotencyKey = createIdempotencyKey();
    }

    const effectiveSteering =
      steeringMode === "interrupt_and_resume" &&
      agent.capabilities.supports_mid_turn_interrupt_steer === false
        ? "queued_next_turn"
        : steeringMode || "queued_next_turn";

    state.sendingAgents.add(agent.id);
    syncComposerControls();

    const payload = {
      project_id: getAgentProjectId(agent),
      body: rawBody,
      sender: "user",
      idempotency_key: draft.idempotencyKey,
      steering_mode: effectiveSteering,
      model_override: draft.model || null,
      reasoning_effort: draft.effort || null,
    };

    const res = await apiRequest(
      `/api/agents/${encodeURIComponent(agent.id)}/messages`,
      { method: "POST", body: payload }
    );

    state.sendingAgents.delete(agent.id);

    if (!res.ok) {
      showToast(res.error || "Could not deliver message", "error");
      syncComposerControls();
      return;
    }

    const delivery = res.data?.message?.delivery_state;
    if (!["queued", "delivered", "answered", "failed"].includes(delivery)) {
      showToast("No delivery receipt. Retry this draft to check the same message.", "warn");
      syncComposerControls();
      return;
    }
    const failed = delivery === "failed";
    // A response for an earlier send must never erase edits made while it was in flight.
    if (draft.idempotencyKey === payload.idempotency_key) {
      draft.idempotencyKey = "";
      if (!failed) {
        draft.text = draft.model = draft.effort = "";
        if (currentDraft() === draft) restoreComposer();
      }
    }

    syncComposerControls();
    const mode = res.data?.steering_mode;
    if (failed) showToast(res.data.message.error || "Delivery failed", "error");
    else if (res.data?.deduplicated) showToast(`Already received by Hivelet for ${agent.name}`, "ok");
    else if (mode === "interrupt_and_resume") showToast(`Interrupted and resuming ${agent.name}`, "ok");
    else if (mode === "queued_next_turn" || !res.data?.dispatched) showToast(`Queued for ${agent.name}`, "ok");
    else showToast(`Sent to ${agent.name}`, "ok");
    await refreshOverview();
    await refreshMessages(currentDraft() === draft);
  }

  async function runSessionAction(agentId, action, reason = "", expectedSessionId) {
    const agent = state.agents.find((a) => a.id === agentId);
    if (!agent) return;

    const res = await apiRequest(
      `/api/agents/${encodeURIComponent(agent.id)}/session/${encodeURIComponent(action)}`,
      {
        method: "POST",
        body: {
          project_id: getAgentProjectId(agent),
          expected_session_id: action === "reset" ? expectedSessionId : undefined,
          reason: reason || `Requested ${action} from localhost dashboard`,
        },
      }
    );

    if (!res.ok) {
      showToast(res.error || `Failed to ${action} session`, "error");
      return;
    }

    const pastTense = {
      stop: "stopped",
      resume: "resumed",
      new: "started a new session",
      reset: "reset session",
    };
    showToast(`${agent.name}: ${pastTense[action] || action}`, "ok");
    await refreshOverview();
    await refreshMessages(false);
  }

  function promptExplicitSessionAction(agentId, action) {
    const agent = state.agents.find((a) => a.id === agentId);
    if (!agent) return;
    state.pendingSessionAction = { agentId: agent.id, action, sessionId: agent.sessionId };

    const isReset = action === "reset";
    if (dom["session-action-title"]) {
      dom["session-action-title"].textContent = isReset
        ? `Reset ${agent.name}?`
        : `New session for ${agent.name}?`;
    }
    if (dom["session-action-desc"]) {
      dom["session-action-desc"].textContent = isReset
        ? "Ends this session and opens a clean one. Pending messages will fail. Nothing is resent."
        : "Starts a fresh session. Existing logs are kept.";
    }
    if (dom["session-action-confirm-btn"]) {
      dom["session-action-confirm-btn"].textContent = isReset
        ? "Reset session"
        : "Start new session";
    }
    openSessionDialog(isReset);
  }

  function openSessionDialog(isDangerous) {
    dom["session-action-confirm-btn"].className = `btn btn-sm ${isDangerous ? "btn-danger-solid" : "btn-primary"}`;
    dom["session-action-confirm-btn"].disabled = false;
    dom["session-action-error"].hidden = true;
    dom["session-action-reason"].value = "";
    openModal("session-action-modal");
    dom["session-action-reason"].focus();
  }

  function promptRemoveAgent(agentId) {
    const agent = state.agents.find(a => a.id === agentId);
    if (!agent) return;
    // Never guess the project of a destructive action.
    const projectId = state.selectedProjectId || agent.projectId;
    if (!projectId) {
      showToast(`Select a project before removing ${agent.name}.`, "warn");
      return;
    }
    const pending = { agentId: agent.id, action: "remove", projectId, name: agent.name };
    state.pendingSessionAction = pending;
    dom["session-action-title"].textContent = `Remove ${agent.name}?`;
    dom["session-action-desc"].textContent = "Stops its sessions and removes it from every project. Message history is kept.";
    dom["session-action-confirm-btn"].textContent = `Remove ${agent.name}`;
    openSessionDialog(true);
  }

  async function removeAgent(pending, reason) {
    const button = dom["session-action-confirm-btn"], error = dom["session-action-error"];
    button.disabled = true;
    error.hidden = true;
    const res = await apiRequest(
      `/api/projects/${encodeURIComponent(pending.projectId)}/agents/${encodeURIComponent(pending.agentId)}`,
      { method: "DELETE", body: reason ? { reason } : undefined }
    );
    const dialogIsOurs = state.pendingSessionAction === pending;
    if (dialogIsOurs) button.disabled = false;
    if (!res.ok) {
      if (dialogIsOurs && !dom["session-action-modal"].hidden) {
        error.textContent = res.error;
        error.hidden = false;
      } else showToast(res.error, "error", NOTICE_MS);
      return;
    }
    state.removedHere.add(pending.agentId);
    if (dialogIsOurs) {
      state.pendingSessionAction = null;
      closeModal("session-action-modal");
    }
    if (state.selectedAgentId === pending.agentId) selectAgent(null);
    showToast(`${pending.name} removed.${res.data?.notice_id ? " The lead was notified." : ""}`, "ok", NOTICE_MS);
    await refreshOverview();
    await refreshMessages(false);
  }

  let activeConsole = null, terminalAssets;
  function detachConsole() {
    const connection = activeConsole;
    activeConsole = null;
    if (!connection) return;
    if (connection.ready && !connection.finished) {
      showToast(`${connection.name}'s CLI is still running. Use Return to CLI to see it again.`, "ok", NOTICE_MS);
    }
    connection.resize?.disconnect();
    connection.socket?.close();
    connection.term?.dispose();
    dom["terminal-screen"].replaceChildren();
    dom["terminal-end"].hidden = true;
    dom["cli-modal"].classList.remove("embedded");
    refreshOverview();
  }

  async function openConsole(agent) {
    const connection = {name: agent.name};
    activeConsole = connection;
    const status = dom["cli-status-banner"];
    const screen = dom["terminal-screen"];
    dom["cli-modal"].classList.add("embedded");
    dom["terminal-end"].hidden = true;
    status.textContent = "Connecting…";
    try {
      terminalAssets ??= Promise.all(["link","script"].map(tag => new Promise((resolve, reject) => {
        const el = document.createElement(tag);
        if (tag === "link") {
          el.rel = "stylesheet";
          el.href = "/vendor/xterm/xterm.css";
        } else el.src = "/vendor/xterm/xterm.js";
        el.onload = resolve;
        el.onerror = reject;
        document.head.appendChild(el);
      })));
      await terminalAssets;
      if (activeConsole !== connection) return;
      const term = connection.term = new window.Terminal({
        fontFamily: "Consolas, monospace", fontSize: innerWidth < 600 ? 11 : 14, scrollback: 1500,
        theme: { background:"#0e1011", foreground:"#eceeec" },
      });
      term.open(screen);
      const socket = connection.socket = new WebSocket((location.protocol === "https:" ? "wss://" : "ws://") + location.host + "/api/terminal");
      const send = frame => {
        if (socket.readyState === WebSocket.OPEN) socket.send(JSON.stringify(frame));
      };
      socket.onopen = () => send({session: agent.sessionId});
      socket.onmessage = ({data}) => {
        if (activeConsole !== connection) return;
        const frame = JSON.parse(data);
        if (frame.type === "output") term.write(frame.data);
        if (frame.type === "error" || frame.type === "exit") {
          connection.finished = true;
          dom["cli-close"].textContent = "Close";
          status.textContent = frame.message || "CLI exited. Waiting messages are being delivered.";
          setCliHelp("");
        }
        if (frame.type !== "ready") return;
        connection.ready = true;
        status.textContent = "Connected. This is the agent's own CLI session.";
        setCliHelp("Detach hides this view. The CLI keeps running and new messages wait. " +
          "End CLI stops it, and waiting messages are delivered.");
        dom["terminal-end"].hidden = false;
        const resize = () => {
          const measure = screen.querySelector(".xterm-screen");
          if (!measure?.clientWidth || !measure.clientHeight) return;
          const cols = Math.min(400, Math.max(30, Math.floor((screen.clientWidth-18)*term.cols/measure.clientWidth)));
          const rows = Math.min(160, Math.max(8, Math.floor(screen.clientHeight*term.rows/measure.clientHeight)));
          term.resize(cols, rows);
          send({type:"resize", cols, rows});
        };
        connection.resize = new ResizeObserver(resize);
        connection.resize.observe(screen);
        term.onData(data => send({type:"input", data}));
        term.focus();
        refreshOverview();
      };
      socket.onclose = () => {
        if (activeConsole !== connection) return;
        dom["cli-close"].textContent = "Close";
        dom["terminal-end"].hidden = true;
        if (!connection.finished) {
          connection.finished = true;
          status.textContent = "Connection closed. Close this view and use Return to CLI to reconnect.";
          setCliHelp("");
        }
        refreshOverview();
      };
    } catch {
      terminalAssets = null;
      status.textContent = "Terminal components failed to load. Reload the page.";
    }
  }

  function setCliHelp(text) {
    dom["cli-help"].textContent = text;
    dom["cli-help"].hidden = !text;
  }

  // Project-scoped, so an agent name can never resolve to another project's session.
  function attachCommand(agent) {
    // The server's command is exact for its database and project. Build one only as a fallback.
    if (agent.attachCommand && agent.projectId === getAgentProjectId(agent)) return agent.attachCommand;
    const projectId = getAgentProjectId(agent);
    const project = state.projects.find(p => String(p.id) === projectId);
    // Quote names with spaces; anything a shell could interpret falls back to the id.
    const argument = (name, id) => /^\w[\w.-]*$/.test(name) ? name : /^\w[\w. -]*$/.test(name) ? `"${name}"` : id;
    const command = ["hivelet", "attach", argument(agent.name, agent.id)];
    if (projectId) command.push("--project", argument(String(project?.name || ""), projectId));
    return command.join(" ");
  }

  function showAttachCommand(command) {
    dom["cli-command-code"].parentElement.hidden = false;
    dom["cli-modal"].querySelector(".field-label").hidden = false;
    dom["cli-command-code"].textContent = command;
  }

  async function openInteractiveCli(agentId, external = false) {
    const agent = state.agents.find((a) => a.id === agentId);
    if (!agent) return;
    dom["cli-open-local"].hidden = true;
    dom["cli-open-local"].onclick = () => openInteractiveCli(agentId, true);
    setCliHelp("");

    if (dom["cli-modal-subtitle"]) {
      dom["cli-modal-subtitle"].textContent = `${agent.name} · ${formatProviderName(
        agent.provider
      )}`;
    }
    if (dom["cli-status-banner"]) {
      dom["cli-status-banner"].className = "cli-status-banner";
      dom["cli-status-banner"].textContent = "Opening…";
    }
    if (dom["cli-command-code"]) {
      dom["cli-command-code"].textContent = "";
    }
    if (dom["cli-cwd-line"]) {
      dom["cli-cwd-line"].hidden = true;
      dom["cli-cwd-line"].textContent = "";
    }
    openModal("cli-modal");
    dom["cli-close"].textContent = "Close";
    dom["cli-command-code"].parentElement.hidden = true;
    dom["cli-modal"].querySelector(".field-label").hidden = true;
    dom["cli-close"].focus();
    const banner = dom["cli-status-banner"];
    if (!agent.providerSessionRef) {
      banner.classList.add("is-fallback");
      banner.textContent = `${agent.name} has no CLI session yet. Send it a message first.`;
      return;
    }
    if (!external && state.embeddedCli && agent.sessionId) {
      dom["cli-close"].textContent = "Detach";
      await openConsole(agent);
      return;
    }
    const blocked = agent.terminal
      ? `${agent.name}'s CLI is already open in the dashboard. Return to it and end it before opening it elsewhere.`
      : agent.status === "active" ? `${agent.name} is working. Wait for the turn to finish, or stop it first.` : "";
    if (blocked) {
      banner.classList.add("is-fallback");
      banner.textContent = blocked;
      if (!agent.terminal) showAttachCommand(attachCommand(agent));
      return;
    }
    if (!external) {
      banner.textContent = "The browser terminal is not available on this server.";
      setCliHelp("Open it in a terminal window on this computer, or run the command yourself.");
      showAttachCommand(attachCommand(agent));
      dom["cli-open-local"].hidden = false;
      return;
    }

    const res = await apiRequest(
      `/api/agents/${encodeURIComponent(agent.id)}/attach`,
      {
        method: "POST",
        body: {
          project_id: getAgentProjectId(agent),
          launch: true,
        },
      }
    );

    if (!res.ok) {
      if (dom["cli-status-banner"]) {
        dom["cli-status-banner"].className = "cli-status-banner is-fallback";
        dom["cli-status-banner"].textContent =
          res.error ||
          "Could not resolve this provider session.";
      }
      return;
    }

    const data = res.data || {};
    if (data.launched) {
      setCliHelp("It runs in its own window; closing this dialog does not affect it.");
    } else if (data.supported !== false) {
      showAttachCommand(attachCommand(agent));
    }

    if (dom["cli-cwd-line"]) {
      if (data.cwd) {
        dom["cli-cwd-line"].hidden = false;
        dom["cli-cwd-line"].textContent = `Working directory: ${data.cwd}`;
      } else {
        dom["cli-cwd-line"].hidden = true;
      }
    }

    if (dom["cli-status-banner"]) {
      if (data.launched) {
        dom["cli-status-banner"].className = "cli-status-banner is-launched";
        dom["cli-status-banner"].textContent =
          data.note || "Interactive CLI opened in your local terminal.";
      } else if (data.supported === false) {
        dom["cli-status-banner"].className = "cli-status-banner is-fallback";
        dom["cli-status-banner"].textContent =
          data.note ||
          "This session cannot be opened in a terminal.";
      } else {
        dom["cli-status-banner"].className = "cli-status-banner is-fallback";
        dom["cli-status-banner"].textContent =
          data.note || "The terminal window did not open. Run the command below instead.";
      }
    }
  }

  async function copyText(text) {
    if (!text) return;
    try {
      await navigator.clipboard.writeText(text);
      showToast("Command copied", "ok");
    } catch {
      showToast("Copying is blocked here. Select the command and copy it.", "warn");
    }
  }

  /* ------------------------------------------------------------------ *
   * Connect Repo Onboarding Flow
   * ------------------------------------------------------------------ */

  async function openConnectRepoModal() {
    state.selectedRepoFullName = "";
    state.onboardResult = null;
    state.proposedAgents = [];
    setTeamDialog(false);

    if (dom["onboard-step-select"]) dom["onboard-step-select"].hidden = false;
    if (dom["onboard-step-team"]) dom["onboard-step-team"].hidden = true;
    if (dom["repo-search-input"]) dom["repo-search-input"].value = "";
    if (dom["propose-team-btn"]) dom["propose-team-btn"].disabled = true;
    if (dom["selected-repo-hint"]) {
      dom["selected-repo-hint"].textContent = "No repository selected";
    }

    openModal("connect-repo-modal");
    await loadGitHubOnboardingData();
  }

  // The team editor of the repository dialog also adds agents to an existing project.
  function setTeamDialog(adding) {
    state.addingAgents = adding;
    dom["connect-repo-title"].textContent = adding ? `Add an agent to ${graphProject().name}` : "Connect repository";
    dom["connect-repo-subtitle"].textContent = adding
      ? "It uses the login of that provider's CLI on this computer. For an agent on another computer, see docs/remote.md." : "Pick a GitHub repo, then review its team.";
    dom["github-auth-bar"].hidden = dom["onboard-summary"].hidden = dom["proposed-team-label"].hidden = adding;
    dom["start-team-btn"].textContent = adding ? "Add" : "Start Team";
  }

  function openAddAgent() {
    const project = graphProject();
    if (!project) return;
    const lead = state.agents.find(a => a.id === project.orchestrator);
    state.onboardResult = { project };
    state.proposedAgents = [{ name: "", role: "", provider: "claude", model: "", parent_agent_name: lead?.name || "" }];
    setTeamDialog(true);
    renderOnboardTeamStep();
    openModal("connect-repo-modal");
    dom["proposed-team-list"].querySelector("input").focus();
  }

  async function loadGitHubOnboardingData() {
    if (dom["github-auth-bar"]) {
      dom["github-auth-bar"].className = "auth-bar";
      const textSpan = dom["github-auth-bar"].querySelector(".auth-status-text");
      if (textSpan) textSpan.textContent = "Checking GitHub authentication...";
    }

    const statusRes = await apiRequest("/api/github/status");
    const statusData = statusRes.ok ? statusRes.data || {} : null;
    state.githubStatus = statusData;

    const authBar = dom["github-auth-bar"];
    const textSpan = authBar?.querySelector(".auth-status-text");

    if (!statusRes.ok || !statusData) {
      if (authBar) authBar.className = "auth-bar is-warn";
      if (textSpan) {
        textSpan.textContent = statusRes.error || "Unable to reach GitHub onboarding API.";
      }
      state.githubRepos = [];
      renderRepoList();
      return;
    }

    if (statusData.authenticated) {
      const account = statusData.account || statusData.account_handle || "authenticated";
      const scopes = Array.isArray(statusData.scopes) && statusData.scopes.length
        ? ` · scopes: ${statusData.scopes.join(", ")}`
        : "";
      if (authBar) authBar.className = "auth-bar is-ok";
      if (textSpan) {
        textSpan.textContent = `GitHub connected (${account})${scopes}`;
      }
    } else {
      if (authBar) authBar.className = "auth-bar is-warn";
      if (textSpan) {
        textSpan.textContent =
          statusData.error || "GitHub CLI not authenticated. Run 'gh auth login' locally.";
      }
    }

    const reposRes = await apiRequest("/api/github/repos");
    if (reposRes.ok && Array.isArray(reposRes.data?.repos)) {
      state.githubRepos = reposRes.data.repos;
    } else {
      state.githubRepos = [];
    }
    renderRepoList();
  }

  function renderRepoList() {
    const list = dom["repo-list"];
    if (!list) return;

    const query = String(dom["repo-search-input"]?.value || "")
      .trim()
      .toLowerCase();

    const matches = state.githubRepos.filter((repo) => {
      const name = String(repo.full_name || "").toLowerCase();
      const desc = String(repo.description || "").toLowerCase();
      return !query || name.includes(query) || desc.includes(query);
    });

    list.textContent = "";

    if (matches.length === 0) {
      const empty = document.createElement("div");
      empty.className = "empty-state compact";
      const hint = document.createElement("p");
      hint.className = "empty-hint";
      hint.textContent =
        state.githubRepos.length === 0
          ? "No authorized repositories found."
          : "No repositories match your search.";
      empty.appendChild(hint);
      list.appendChild(empty);
      return;
    }

    for (const repo of matches) {
      const fullName = String(repo.full_name || "");
      const row = document.createElement("button");
      row.type = "button";
      row.className = `repo-row${state.selectedRepoFullName === fullName ? " is-selected" : ""}`;
      row.setAttribute("role", "option");
      row.setAttribute("aria-selected", String(state.selectedRepoFullName === fullName));
      row.dataset.repoFullName = fullName;

      const head = document.createElement("div");
      head.className = "repo-row-head";

      const title = document.createElement("span");
      title.className = "repo-full-name";
      title.textContent = fullName;

      const badges = document.createElement("span");
      badges.className = "repo-badges";

      const visTag = document.createElement("span");
      visTag.className = "micro-tag";
      visTag.textContent = repo.private ? "Private" : "Public";
      badges.appendChild(visTag);

      if (repo.default_branch) {
        const brTag = document.createElement("span");
        brTag.className = "micro-tag";
        brTag.textContent = repo.default_branch;
        badges.appendChild(brTag);
      }

      head.append(title, badges);
      row.appendChild(head);

      if (repo.description) {
        const desc = document.createElement("span");
        desc.className = "repo-desc";
        desc.textContent = repo.description;
        row.appendChild(desc);
      }

      list.appendChild(row);
    }
  }

  async function proposeTeamForSelectedRepo() {
    if (!state.selectedRepoFullName) return;
    const provider = dom["propose-provider-select"]?.value || "claude";
    const btn = dom["propose-team-btn"];
    if (btn) {
      btn.disabled = true;
      btn.textContent = "Proposing Team...";
    }

    const res = await apiRequest("/api/github/onboard", {
      method: "POST",
      body: {
        full_name: state.selectedRepoFullName,
        propose_with_provider: provider,
      },
    });

    if (btn) {
      btn.disabled = false;
      btn.textContent = "Connect & Propose Team";
    }

    if (!res.ok) {
      showToast(res.error || "Could not onboard repository", "error");
      return;
    }

    const data = res.data || {};
    state.onboardResult = data;

    const rawTeam = Array.isArray(data.proposed_team) ? data.proposed_team : [];
    if (rawTeam.length > 0) {
      state.proposedAgents = rawTeam.map((item, idx) => ({
        name: String(item.name || `agent-${idx + 1}`),
        role: String(item.role || ""),
        provider: normalizeProvider(item.provider || provider),
        model: String(item.model || ""),
        parent_agent_name: item.parent_agent_name || item.parent || "",
      }));
    } else {
      // Sensible editable multi-provider starter pair if server returned only prompt text
      const alternate = provider === "claude" ? "codex" : "claude";
      state.proposedAgents = [
        { name: "lead", role: "Tech Lead & Reviewer", provider, model: "", parent_agent_name: "" },
        { name: "builder", role: "Implementation", provider: alternate, model: "", parent_agent_name: "lead" },
      ];
    }

    renderOnboardTeamStep();
  }

  function renderOnboardTeamStep() {
    const data = state.onboardResult || {};
    if (dom["onboard-step-select"]) dom["onboard-step-select"].hidden = true;
    if (dom["onboard-step-team"]) dom["onboard-step-team"].hidden = false;

    const projName =
      data.project?.name || data.project?.full_name || state.selectedRepoFullName;
    if (dom["onboard-project-name"]) {
      dom["onboard-project-name"].textContent = projName;
    }

    // Detected stack badges
    const tagsEl = dom["detected-stack-tags"];
    if (tagsEl) {
      tagsEl.textContent = "";
      const stack = data.detected_stack || {};
      const items = [
        ...(Array.isArray(stack.languages) ? stack.languages : []),
        ...(Array.isArray(stack.tools) ? stack.tools : []),
        ...(stack.has_docker ? ["Docker"] : []),
        ...(stack.has_tests ? ["Tests detected"] : []),
      ];
      const unique = [...new Set(items)];
      for (const item of unique) {
        const tag = document.createElement("span");
        tag.className = "micro-tag";
        tag.textContent = String(item);
        tagsEl.appendChild(tag);
      }
      if (unique.length === 0) {
        const tag = document.createElement("span");
        tag.className = "micro-tag";
        tag.textContent = "Stack scan complete";
        tagsEl.appendChild(tag);
      }
    }

    if (dom["proposal-prompt-text"]) {
      dom["proposal-prompt-text"].textContent = String(data.proposal_prompt || "");
    }
    if (dom["proposal-prompt-disclosure"]) {
      dom["proposal-prompt-disclosure"].hidden = !data.proposal_prompt;
    }

    renderProposedTeamRows();
  }

  function renderProposedTeamRows() {
    const container = dom["proposed-team-list"];
    if (!container) return;
    container.textContent = "";

    state.proposedAgents.forEach((agent, index) => {
      const row = document.createElement("div");
      row.className = "proposed-agent-row";

      const nameInput = document.createElement("input");
      nameInput.type = "text";
      nameInput.className = "text-input";
      nameInput.placeholder = "Name";
      nameInput.value = agent.name;
      nameInput.setAttribute("aria-label", "Agent name");
      nameInput.addEventListener("input", () => {
        state.proposedAgents[index].name = nameInput.value;
      });

      const roleInput = document.createElement("input");
      roleInput.type = "text";
      roleInput.className = "text-input";
      roleInput.placeholder = "Role";
      roleInput.value = agent.role;
      roleInput.setAttribute("aria-label", "Agent role");
      roleInput.addEventListener("input", () => {
        state.proposedAgents[index].role = roleInput.value;
      });

      const provSelect = document.createElement("select");
      provSelect.className = "text-input";
      provSelect.setAttribute("aria-label", "Provider");
      for (const [val, label] of Object.entries(PROVIDER_LABELS)) {
        const opt = document.createElement("option");
        opt.value = val;
        opt.textContent = label;
        provSelect.appendChild(opt);
      }
      provSelect.value = PROVIDER_LABELS[agent.provider] ? agent.provider : "claude";
      const alias = document.createElement("input");
      alias.className = "text-input";
      alias.setAttribute("aria-label", "CLI profile alias");
      alias.autocomplete = "off";
      alias.maxLength = 64;
      alias.value = agent.account_ref || "";
      alias.addEventListener("input", () => { agent.account_ref = alias.value; });
      function updateProfile() {
        const capability = state.profileCapabilities[provSelect.value];
        alias.readOnly = !capability?.supports_named_profiles;
        alias.placeholder = alias.readOnly ? "Current login" : "Profile alias";
        alias.title = capability?.note || "Named profile selection unavailable.";
      }
      updateProfile();
      provSelect.addEventListener("change", () => {
        if (alias.value.trim()) {
          provSelect.value = agent.provider;
          showToast("Clear the profile alias before changing providers.", "warn");
          return;
        }
        agent.provider = provSelect.value;
        updateProfile();
      });

      const modelInput = document.createElement("input");
      modelInput.type = "text";
      modelInput.className = "text-input";
      modelInput.placeholder = "Model (default)";
      modelInput.value = agent.model || "";
      modelInput.setAttribute("aria-label", "Model");
      modelInput.addEventListener("input", () => {
        state.proposedAgents[index].model = modelInput.value;
      });

      const removeBtn = document.createElement("button");
      removeBtn.type = "button";
      removeBtn.className = "btn btn-ghost btn-icon";
      removeBtn.textContent = "×";
      removeBtn.setAttribute("aria-label", `Remove ${agent.name || "agent"}`);
      removeBtn.addEventListener("click", () => {
        state.proposedAgents.splice(index, 1);
        renderProposedTeamRows();
      });

      row.append(nameInput, roleInput, provSelect, modelInput, alias, removeBtn);
      container.appendChild(row);
    });

    if (dom["start-team-btn"]) {
      dom["start-team-btn"].disabled = state.proposedAgents.length === 0;
    }
  }

  async function launchProposedTeam() {
    const projectId = String(state.onboardResult?.project?.id || "").trim();
    if (!projectId) {
      showToast("Project ID missing from onboarding response", "error");
      return;
    }

    const cleanedAgents = state.proposedAgents
      .map((a) => ({
        name: a.name.trim(),
        role: a.role.trim() || undefined,
        provider: normalizeProvider(a.provider),
        account_ref: a.account_ref?.trim() || undefined,
        model: a.model.trim() || undefined,
        parent_agent_name: a.parent_agent_name ? String(a.parent_agent_name).trim() || undefined : undefined,
      }))
      .filter((a) => a.name.length > 0);

    if (cleanedAgents.length === 0) {
      showToast("Give the agent a name first", "warn");
      return;
    }
    if (state.addingAgents) {
      // Saving an existing name would change that agent. Names are shared by all projects.
      const all = await apiRequest("/api/overview?include_quotas=false");
      const taken = new Set((all.data?.agents || []).map(a => a.name.toLowerCase()));
      const clash = cleanedAgents.find(a => taken.has(a.name.toLowerCase()));
      if (!all.ok || clash) {
        showToast(all.ok ? `There is already an agent called ${clash.name}. Choose another name.` : all.error, "error");
        return;
      }
    }

    const btn = dom["start-team-btn"];
    if (btn) {
      btn.disabled = true;
      btn.textContent = "Starting…";
    }

    const res = await apiRequest(
      `/api/projects/${encodeURIComponent(projectId)}/agents`,
      {
        method: "POST",
        body: { agents: cleanedAgents },
      }
    );

    if (btn) {
      btn.disabled = false;
      btn.textContent = state.addingAgents ? "Add" : "Start Team";
    }

    if (!res.ok) {
      showToast(res.error || "Could not start the agents", "error");
      return;
    }

    closeModal("connect-repo-modal");
    state.selectedProjectId = projectId;
    state.selectedAgentId = null;
    state.fingerprints.projects = "";
    state.fingerprints.hierarchy = "";
    // The poll announces agents added to the project on screen.
    if (!state.addingAgents) showToast(`Started ${cleanedAgents.length} agents`, "ok");
    await refreshOverview();
    await refreshMessages(true);
  }

  /* ------------------------------------------------------------------ *
   * Event Wiring
   * ------------------------------------------------------------------ */

  function bindEvents() {
    dom["orchestrator"].onchange = async () => {
      const project = graphProject();
      if (!project) return;
      const res = await apiRequest(`/api/projects/${encodeURIComponent(project.id)}/orchestrator`, {
        method:"PUT", body:{agent:dom["orchestrator"].value || null},
      });
      if (!res.ok) showToast(res.error, "error");
      state.fingerprints.graph = "";
      await refreshOverview();
    };
    dom["graph-tab"].onclick = () => setGraphVisible(true);
    dom["inbox-tab"].onclick = () => setGraphVisible(false);
    new ResizeObserver(() => {
      if (state.fingerprints.graph && dom["graph-scroll"].clientWidth) renderGraph(shownAgents());
      sizeGraph();
    }).observe(dom["graph-scroll"]);
    document.addEventListener("click", (evt) => {
      if (!evt.target.closest(".quota-strip")) closeQuotaDetail();
    });
    // Project selector
    dom["project-select"]?.addEventListener("change", () => {
      const url = dom["project-select"].selectedOptions[0]?.dataset.url;
      if (url) {
        dom["project-select"].value = state.selectedProjectId;
        location.assign(url);
        return;
      }
      switchProject(dom["project-select"].value);
    });

    // All Comms button
    dom["all-comms-btn"]?.addEventListener("click", () => {
      selectAgent(null);
    });

    // Header Open CLI
    dom["header-open-cli-btn"]?.addEventListener("click", () => {
      if (state.selectedAgentId) {
        openInteractiveCli(state.selectedAgentId);
      }
    });

    // "..." Session Menu
    dom["session-menu-btn"]?.addEventListener("click", (evt) => {
      evt.stopPropagation();
      const menu = dom["session-menu"];
      if (!menu) return;
      const willOpen = menu.hidden;
      menu.hidden = !willOpen;
      dom["session-menu-btn"].setAttribute("aria-expanded", String(willOpen));
      if (willOpen) menu.querySelector("button:not([hidden])").focus();
    });
    dom["session-menu"].onkeydown = (evt) => {
      const step = {ArrowDown: 1, ArrowUp: -1}[evt.key];
      if (!step) return;
      evt.preventDefault();
      const items = [...dom["session-menu"].querySelectorAll("button:not([hidden])")];
      items.at((items.indexOf(document.activeElement) + step) % items.length).focus();
    };

    dom["session-menu"]?.addEventListener("click", (evt) => {
      const item = evt.target.closest("[data-session-action]");
      if (!item || !state.selectedAgentId) return;
      const action = item.dataset.sessionAction;
      closeSessionMenu();
      const agent = getSelectedAgent();
      if (!agent) return;

      if (action === "toggle") {
        runSessionAction(
          agent.id,
          agent.status === "stopped" ? "resume" : "stop"
        );
      } else if (action === "new" || action === "reset") {
        promptExplicitSessionAction(agent.id, action);
      } else if (action === "local") {
        openInteractiveCli(agent.id, true);
      } else if (action === "remove") {
        promptRemoveAgent(agent.id);
      }
    });

    // Close dropdown on outside click
    document.addEventListener("click", (evt) => {
      if (!evt.target.closest("#session-menu-wrap")) {
        closeSessionMenu();
      }
    });

    // Composer input draft tracking + idempotency key stability
    dom["composer-form"]?.addEventListener("input", () => {
      if (state.selectedAgentId) {
        const draft = currentDraft();
        const nextText = dom["composer-input"].value;
        const model = dom["turn-model"].value;
        const effort = dom["turn-effort"].value;
        if (nextText !== draft.text || model !== draft.model || effort !== draft.effort) {
          draft.text = nextText;
          draft.model = model;
          draft.effort = effort;
          // Rotate key when user edits text so genuinely new messages get fresh keys
          draft.idempotencyKey = nextText.trim() ? createIdempotencyKey() : "";
        }
      }
      syncComposerControls();
    });

    dom["composer-input"]?.addEventListener("keydown", (evt) => {
      if ((evt.ctrlKey || evt.metaKey) && evt.key === "Enter") {
        evt.preventDefault();
        submitMessage("queued_next_turn");
      }
    });

    dom["composer-form"]?.addEventListener("submit", (evt) => {
      evt.preventDefault();
      submitMessage("queued_next_turn");
    });

    dom["queue-next-btn"]?.addEventListener("click", () => {
      submitMessage("queued_next_turn");
    });

    dom["interrupt-steer-btn"]?.addEventListener("click", () => {
      submitMessage("interrupt_and_resume");
    });

    // Connect Repo Modal
    dom["connect-repo-btn"].onclick = openConnectRepoModal;
    dom["add-agent-btn"].onclick = openAddAgent;
    dom["refresh-github-btn"]?.addEventListener("click", loadGitHubOnboardingData);
    dom["repo-search-input"]?.addEventListener("input", renderRepoList);

    dom["repo-list"]?.addEventListener("click", (evt) => {
      const row = evt.target.closest("[data-repo-full-name]");
      if (!row) return;
      state.selectedRepoFullName = row.dataset.repoFullName || "";
      renderRepoList();
      if (dom["propose-team-btn"]) {
        dom["propose-team-btn"].disabled = !state.selectedRepoFullName;
      }
      if (dom["selected-repo-hint"]) {
        dom["selected-repo-hint"].textContent = state.selectedRepoFullName
          ? `Selected ${state.selectedRepoFullName}`
          : "No repository selected";
      }
    });

    dom["propose-team-btn"]?.addEventListener("click", proposeTeamForSelectedRepo);
    dom["onboard-back-btn"]?.addEventListener("click", () => {
      if (dom["onboard-step-select"]) dom["onboard-step-select"].hidden = false;
      if (dom["onboard-step-team"]) dom["onboard-step-team"].hidden = true;
    });

    dom["add-proposed-agent-btn"]?.addEventListener("click", () => {
      state.proposedAgents.push({
        name: `worker-${state.proposedAgents.length + 1}`,
        role: "Contributor",
        provider: "codex",
        model: "",
      });
      renderProposedTeamRows();
    });

    dom["start-team-btn"]?.addEventListener("click", launchProposedTeam);

    // Interactive CLI Copy button
    dom["terminal-end"].onclick = () => {
      if (activeConsole?.socket?.readyState === WebSocket.OPEN &&
          window.confirm("End this CLI process? Unfinished work may be lost. Waiting messages are delivered after that.")) {
        activeConsole.finished = true;
        activeConsole.socket.send(JSON.stringify({type:"end"}));
        dom["cli-status-banner"].textContent = "CLI closed. Waiting messages are being delivered.";
      }
    };
    dom["copy-cli-cmd-btn"].onclick = () => copyText(dom["cli-command-code"].textContent);

    // Session Action Confirm Form
    dom["session-action-form"]?.addEventListener("submit", async (evt) => {
      evt.preventDefault();
      const pending = state.pendingSessionAction;
      if (!pending) return;
      const reason = dom["session-action-reason"]?.value.trim() || "";
      if (pending.action === "remove") {
        if (!dom["session-action-confirm-btn"].disabled) await removeAgent(pending, reason);
        return;
      }
      state.pendingSessionAction = null;
      closeModal("session-action-modal");
      await runSessionAction(pending.agentId, pending.action, reason, pending.sessionId);
    });

    // Modal close buttons & backdrop clicks
    document.addEventListener("click", (evt) => {
      const closeBtn = evt.target.closest("[data-close-modal]");
      if (closeBtn) {
        closeModal(closeBtn.dataset.closeModal);
        return;
      }
      if (evt.target.classList && evt.target.classList.contains("modal-backdrop")) {
        closeModal(evt.target.id);
      }
    });

    // Escape closes active modal or menu
    document.addEventListener("keydown", (evt) => {
      if (evt.key === "Escape" && !activeConsole) {
        const menuOpen = !dom["session-menu"].hidden;
        closeQuotaDetail();
        closeSessionMenu();
        if (menuOpen) dom["session-menu-btn"].focus();
        closeAllModals();
      }
    });
  }

  /* ------------------------------------------------------------------ *
   * Bootstrap
   * ------------------------------------------------------------------ */

  function init() {
    cacheDom();
    bindEvents();
    renderQuotas();
    syncComposerControls();
    pollOnce().finally(scheduleNextPoll);
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();
