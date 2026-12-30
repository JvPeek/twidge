import { MqttWsClient } from "./mqtt-ws.js";

const cfg = window.TWIDGE_CONFIG || { sysTopic: "twidge/_sys", redirectURI: "" };
const SYS = cfg.sysTopic;

const state = {
  accounts: [],
  docs: { events: [], commands: [] },
  twitchConfigured: false,
  twitchClientId: "",
  selectedName: null,
  activeTab: "chat",
  logFilter: "all",
  eventFilter: "",
  docsFilter: "",
  selectedChannel: "",
  caps: new Map(),       // accountName -> capabilities
  logs: new Map(),       // accountName -> LogEntry[]
  events: new Map(),     // accountName -> EventRecord[]
  chats: new Map(),      // accountName -> ChatEntry[]
  pendingReqs: new Map(),
  accountUnsubs: [],
};

const el = (id) => document.getElementById(id);

const wsProto = location.protocol === "https:" ? "wss:" : "ws:";
const mq = new MqttWsClient(`${wsProto}//${location.host}/mqtt`, {
  onStatus(status) {
    const pill = el("mqtt-status");
    const dot = pill.querySelector(".dot");
    const txt = el("mqtt-status-text");
    dot.className = "dot " + (status === "connected" ? "online" : status === "disconnected" ? "offline" : "");
    txt.textContent = status === "connected" ? "MQTT Connected" : status === "connecting" ? "Connecting MQTT…" : "MQTT Disconnected";
  },
});

el("sys-topic-label").textContent = SYS;
el("oauth-redirect-hint").textContent = cfg.redirectURI || `${location.origin}/auth/callback`;

// Control plane subscriptions
mq.subscribe(`${SYS}/docs`, (_topic, data) => {
  if (!data || !Array.isArray(data.events)) return;
  state.docs = data;
  populateEmulatorTypes();
  renderDocs();
});

mq.subscribe(`${SYS}/settings`, (_topic, data) => {
  if (!data || typeof data !== "object") return;
  state.twitchConfigured = !!data.twitch_configured;
  state.twitchClientId = data.client_id || "";
  syncAuthCredsUI();
});

mq.subscribe(`${SYS}/accounts`, (_topic, data) => {
  if (!data || !Array.isArray(data.accounts)) return;
  state.accounts = data.accounts;
  if (!state.selectedName && state.accounts.length > 0) {
    selectAccount(state.accounts[0].name);
  } else if (state.selectedName && !state.accounts.some((a) => a.name === state.selectedName)) {
    state.selectedName = state.accounts[0]?.name || null;
    if (state.selectedName) selectAccount(state.selectedName);
  }
  renderSidebar();
  renderAccountHeader();
  renderChannelsConfig();
});

mq.subscribe(`${SYS}/resp/+`, (_topic, data) => {
  if (data && data.request_id && state.pendingReqs.has(data.request_id)) {
    const resolve = state.pendingReqs.get(data.request_id);
    state.pendingReqs.delete(data.request_id);
    resolve(data);
  }
});

function sendSysCmd(action, payload = {}) {
  const request_id = "ui-" + Math.random().toString(16).slice(2, 10);
  return new Promise((resolve) => {
    state.pendingReqs.set(request_id, resolve);
    mq.publish(`${SYS}/cmd/${action}`, { ...payload, request_id });
    setTimeout(() => {
      if (state.pendingReqs.has(request_id)) {
        state.pendingReqs.delete(request_id);
        resolve({ ok: false, error: "timeout" });
      }
    }, 8000);
  });
}

function selectAccount(name) {
  state.selectedName = name;
  for (const unsub of state.accountUnsubs) unsub();
  state.accountUnsubs = [];

  const acc = currentAccount();
  if (!acc) {
    renderSidebar();
    renderAccountHeader();
    return;
  }

  const base = acc.base_topic;
  state.selectedChannel = acc.channels?.[0]?.login || acc.login || "";

  state.accountUnsubs.push(
    mq.subscribe(`${base}/#`, (topic, data) => {
      if (!data) return;
      const sub = topic.slice(base.length + 1);
      if (sub === "meta/capabilities" && typeof data === "object") {
        state.caps.set(acc.name, data);
        renderCapabilities();
      } else if (sub === "logs") {
        pushLog(acc.name, data);
      } else if (sub.startsWith("events/")) {
        const evType = sub.slice("events/".length);
        pushEvent(acc.name, {
          ts: data.timestamp || new Date().toISOString(),
          type: evType,
          subtopic: sub,
          payload: data,
        });
      } else if (sub === "chat/message") {
        pushChat(acc.name, { kind: "msg", ...data });
      } else if (sub === "chat/notification") {
        pushChat(acc.name, { kind: "notice", ...data });
      } else if (sub === "error") {
        pushLog(acc.name, {
          ts: new Date().toISOString(),
          level: "error",
          category: data.action || "error",
          message: data.message || JSON.stringify(data),
        });
      }
    })
  );

  // Fetch buffered history over MQTT control plane
  sendSysCmd("logs/history", { account: acc.name, limit: 150 }).then((res) => {
    if (res.ok && res.data?.logs) {
      state.logs.set(acc.name, res.data.logs);
      renderLogs();
    }
  });
  sendSysCmd("events/history", { account: acc.name, limit: 150 }).then((res) => {
    if (res.ok && res.data?.events) {
      state.events.set(acc.name, res.data.events);
      renderEvents();
    }
  });
  sendSysCmd("chat/history", { account: acc.name, limit: 100 }).then((res) => {
    if (res.ok && res.data?.messages) {
      state.chats.set(acc.name, res.data.messages.map((m) => ({ kind: "msg", ...m })));
      renderChat();
    }
  });

  renderSidebar();
  renderAccountHeader();
  renderChannelsConfig();
  renderCapabilities();
  renderChat();
  renderEvents();
  renderLogs();
}

function currentAccount() {
  return state.accounts.find((a) => a.name === state.selectedName) || null;
}

function pushLog(accName, entry) {
  const list = state.logs.get(accName) || [];
  list.push(entry);
  if (list.length > 300) list.shift();
  state.logs.set(accName, list);
  if (state.selectedName === accName) renderLogs();
}

function pushEvent(accName, entry) {
  const list = state.events.get(accName) || [];
  list.push(entry);
  if (list.length > 250) list.shift();
  state.events.set(accName, list);
  if (state.selectedName === accName) renderEvents();
}

function pushChat(accName, entry) {
  const list = state.chats.get(accName) || [];
  list.push(entry);
  if (list.length > 200) list.shift();
  state.chats.set(accName, list);
  if (state.selectedName === accName) renderChat();
}

function renderSidebar() {
  const ul = el("account-list");
  ul.innerHTML = "";
  for (const acc of state.accounts) {
    const li = document.createElement("li");
    li.className = "account-item" + (acc.name === state.selectedName ? " active" : "");
    li.innerHTML = `
      <div class="left">
        <span class="dot ${acc.ws_connected ? "online" : "offline"}"></span>
        <div>
          <div class="name">${esc(acc.name)}</div>
          <div class="topic">${esc(acc.base_topic)}</div>
        </div>
      </div>
    `;
    li.onclick = () => selectAccount(acc.name);
    ul.appendChild(li);
  }
}

function renderAccountHeader() {
  const acc = currentAccount();
  el("empty-state").classList.toggle("hidden", !!acc);
  el("account-view").classList.toggle("hidden", !acc);
  if (!acc) return;

  el("hdr-ws-dot").className = "dot " + (acc.ws_connected ? "online" : "offline");
  el("hdr-account-name").textContent = acc.name;
  el("hdr-twitch-login").textContent = acc.login ? `@${acc.login}` : "unvalidated";
  el("hdr-base-topic").textContent = acc.base_topic;
  el("hdr-subs-count").textContent = `${acc.active_subs || 0} subs`;

  const sel = el("chat-channel-select");
  sel.innerHTML = "";
  const chans = acc.channels && acc.channels.length ? acc.channels : acc.login ? [{ login: acc.login }] : [];
  for (const ch of chans) {
    const opt = document.createElement("option");
    opt.value = ch.login;
    opt.textContent = `#${ch.login}`;
    if (ch.login === state.selectedChannel) opt.selected = true;
    sel.appendChild(opt);
  }
  el("chat-topic-hint").textContent = `${acc.base_topic}/cmd/chat/send`;
}

function renderChat() {
  const acc = currentAccount();
  const feed = el("chat-feed");
  if (!acc) return;
  const items = (state.chats.get(acc.name) || []).filter((m) => {
    if (!state.selectedChannel || !m.channel?.login) return true;
    return m.channel.login.toLowerCase() === state.selectedChannel.toLowerCase();
  });

  feed.innerHTML = "";
  for (const m of items) {
    const div = document.createElement("div");
    if (m.kind === "notice") {
      div.className = "chat-msg notice";
      div.textContent = `[Notice] ${m.system_message || m.notice_type || "channel event"}`;
    } else {
      div.className = "chat-msg";
      const time = m.timestamp ? new Date(m.timestamp).toLocaleTimeString() : "";
      const badges = (m.badges || []).map((b) => `<span class="badge">${esc(b.set_id)}</span>`).join("");
      const color = m.color || "#a970ff";
      div.innerHTML = `<span class="ts">${esc(time)}</span>${badges}<span class="user" style="color:${esc(color)}">${esc(m.user?.display_name || m.user?.login || "anon")}:</span><span>${esc(m.text || "")}</span>`;
    }
    feed.appendChild(div);
  }
  feed.scrollTop = feed.scrollHeight;
}

function renderEvents() {
  const acc = currentAccount();
  const feed = el("events-feed");
  if (!acc || !feed) return;
  const q = state.eventFilter.toLowerCase();
  const items = (state.events.get(acc.name) || []).filter((ev) => {
    if (!q) return true;
    return ev.type.toLowerCase().includes(q) || JSON.stringify(ev.payload).toLowerCase().includes(q);
  });

  feed.innerHTML = "";
  for (const ev of items) {
    const det = document.createElement("details");
    det.className = "event-row";
    const t = ev.ts ? new Date(ev.ts).toLocaleTimeString() : "";
    const preview = summarizeEvent(ev.type, ev.payload);
    det.innerHTML = `
      <summary>
        <span class="muted">${esc(t)}</span>
        <code>${esc(ev.type)}</code>
        ${ev.emulated ? `<span class="emu-tag">EMULATED</span>` : ""}
        <span>${esc(preview)}</span>
      </summary>
      <pre>${esc(JSON.stringify(ev.payload, null, 2))}</pre>
    `;
    feed.appendChild(det);
  }
  feed.scrollTop = feed.scrollHeight;
}

function summarizeEvent(type, p) {
  if (!p || typeof p !== "object") return "";
  if (type === "channel.chat.message") return `${p.user?.login || "user"}: ${p.text || ""}`;
  if (type === "channel.follow") return `${p.user_login || p.user_name || "user"} followed`;
  if (type === "channel.subscribe") return `${p.user_login || "user"} subscribed (tier ${p.tier || "?"})`;
  if (type === "channel.subscription.gift") return `${p.user_login || "anon"} gifted ${p.total || 1} subs`;
  if (type === "channel.raid") return `${p.from_broadcaster_user_login || "?"} raided with ${p.viewers || 0} viewers`;
  if (type === "channel.cheer") return `${p.user_login || "anon"} cheered ${p.bits || 0} bits`;
  return p.user_login || p.title || p.system_message || "";
}

function populateEmulatorTypes() {
  const sel = el("emu-type-select");
  if (!sel || !state.docs.events.length) return;
  const prev = sel.value;
  sel.innerHTML = "";
  for (const ev of state.docs.events) {
    const opt = document.createElement("option");
    opt.value = ev.type;
    opt.textContent = `${ev.type} (v${ev.version})`;
    sel.appendChild(opt);
  }
  sel.value = prev || "channel.chat.message";
  loadEmulatorSample(sel.value);
}

function loadEmulatorSample(evType) {
  const spec = state.docs.events.find((e) => e.type === evType);
  if (!spec) return;
  const sample = structuredClone(spec.sample || {});
  const acc = currentAccount();
  if (acc) {
    if ("broadcaster_user_id" in sample && acc.user_id) sample.broadcaster_user_id = acc.user_id;
    if ("broadcaster_user_login" in sample && acc.login) sample.broadcaster_user_login = acc.login;
    if ("broadcaster_user_name" in sample && acc.login) sample.broadcaster_user_name = acc.login;
    if ("to_broadcaster_user_id" in sample && acc.user_id) sample.to_broadcaster_user_id = acc.user_id;
    if ("to_broadcaster_user_login" in sample && acc.login) sample.to_broadcaster_user_login = acc.login;
  }
  el("emu-payload").value = JSON.stringify(sample, null, 2);
}

function renderDocs() {
  const box = el("docs-container");
  if (!box) return;
  const q = state.docsFilter.toLowerCase();
  const match = (obj) => !q || JSON.stringify(obj).toLowerCase().includes(q);

  let html = "<h3>Channel Events (<code>&lt;base_topic&gt;/events/&lt;type&gt;</code>)</h3>";
  for (const ev of state.docs.events.filter(match)) {
    const scopes = (ev.required_scopes || []).map((g) => g.join(" | ")).join(", ") || "none";
    html += `
      <details class="doc-card">
        <summary class="doc-head">
          <code>${esc(ev.topic)}</code>
          <span class="muted small">v${esc(ev.version)} • scope: <code>${esc(scopes)}</code></span>
        </summary>
        <pre>${esc(JSON.stringify(ev.sample, null, 2))}</pre>
      </details>`;
  }

  html += "<h3 class='mt'>Inbound Commands (<code>&lt;base_topic&gt;/cmd/&lt;action&gt;</code>)</h3>";
  for (const cmd of state.docs.commands.filter(match)) {
    const scopes = (cmd.required_scopes || []).map((g) => g.join(" | ")).join(", ") || "none";
    html += `
      <div class="doc-card">
        <div class="doc-head">
          <code>${esc(cmd.topic)}</code>
          <span class="muted small">scope: <code>${esc(scopes)}</code></span>
        </div>
        <div class="muted small mt">${esc(cmd.description)}</div>
      </div>`;
  }
  box.innerHTML = html;
}

function renderLogs() {
  const acc = currentAccount();
  const feed = el("logs-feed");
  if (!acc) return;
  const items = (state.logs.get(acc.name) || []).filter(
    (l) => state.logFilter === "all" || l.level === state.logFilter
  );

  feed.innerHTML = "";
  for (const l of items) {
    const row = document.createElement("div");
    row.className = "log-row";
    const t = l.ts ? new Date(l.ts).toLocaleTimeString() : "";
    row.innerHTML = `
      <span class="muted">${esc(t)}</span>
      <span class="log-level ${esc(l.level)}">${esc(l.level)}</span>
      <span class="muted">${esc(l.category)}</span>
      <span>${esc(l.message)}</span>
    `;
    feed.appendChild(row);
  }
  feed.scrollTop = feed.scrollHeight;
}

function renderChannelsConfig() {
  const acc = currentAccount();
  if (!acc) return;
  el("cfg-base-topic").value = acc.base_topic || "";
  el("cfg-publish-raw").checked = !!acc.publish_raw;
  el("cfg-enabled").checked = acc.enabled !== false;

  const ul = el("channel-list");
  ul.innerHTML = "";
  for (const ch of acc.channels || []) {
    const li = document.createElement("li");
    li.className = "channel-item";
    li.innerHTML = `<span>#${esc(ch.login)} <span class="muted small">(${esc(ch.id)})</span></span>`;
    const actions = document.createElement("span");
    actions.className = "channel-actions";
    const pingLbl = document.createElement("label");
    pingLbl.className = "checkbox-row small";
    const pingChk = document.createElement("input");
    pingChk.type = "checkbox";
    pingChk.checked = !!ch.respond_to_ping;
    pingChk.onchange = () => sendSysCmd("channel/update", { account: acc.name, channel: ch.login, respond_to_ping: pingChk.checked });
    pingLbl.appendChild(pingChk);
    pingLbl.appendChild(document.createTextNode(" !ping"));
    const btn = document.createElement("button");
    btn.className = "btn btn-ghost btn-sm";
    btn.textContent = "Remove";
    btn.onclick = () => sendSysCmd("channel/remove", { account: acc.name, channel: ch.login });
    actions.appendChild(pingLbl);
    actions.appendChild(btn);
    li.appendChild(actions);
    ul.appendChild(li);
  }
}

function renderCapabilities() {
  const acc = currentAccount();
  if (!acc) return;
  const caps = state.caps.get(acc.name);
  if (!caps) return;

  const badgeHtml = (arr) => (arr || []).map((s) => `<span class="cap-badge">${esc(s)}</span>`).join("");
  el("caps-scopes").innerHTML = badgeHtml(caps.scopes);
  el("caps-events-ok").innerHTML = badgeHtml(caps.enabled_events);
  el("caps-cmds-ok").innerHTML = badgeHtml(caps.available_commands);

  const missingHtml = (obj) =>
    Object.entries(obj || {})
      .map(([k, v]) => `<div class="missing-row"><code>${esc(k)}</code><span class="muted">${esc((v || []).join(", "))}</span></div>`)
      .join("");
  el("caps-events-no").innerHTML = missingHtml(caps.disabled_events);
  el("caps-cmds-no").innerHTML = missingHtml(caps.unavailable_commands);
}

// UI event bindings
document.querySelectorAll(".tab").forEach((btn) => {
  btn.onclick = () => {
    document.querySelectorAll(".tab").forEach((t) => t.classList.remove("active"));
    document.querySelectorAll(".tab-panel").forEach((p) => p.classList.remove("active"));
    btn.classList.add("active");
    el(`tab-${btn.dataset.tab}`).classList.add("active");
  };
});

document.querySelectorAll(".chip").forEach((btn) => {
  btn.onclick = () => {
    document.querySelectorAll(".chip").forEach((c) => c.classList.remove("active"));
    btn.classList.add("active");
    state.logFilter = btn.dataset.level;
    renderLogs();
  };
});

el("chat-channel-select").onchange = (e) => {
  state.selectedChannel = e.target.value;
  renderChat();
};

el("chat-form").onsubmit = (e) => {
  e.preventDefault();
  const acc = currentAccount();
  const input = el("chat-input");
  const message = input.value.trim();
  if (!acc || !message) return;
  mq.publish(`${acc.base_topic}/cmd/chat/send`, {
    channel: state.selectedChannel,
    message,
    request_id: "chat-" + Date.now(),
  });
  input.value = "";
};

el("btn-clear-logs").onclick = () => {
  const acc = currentAccount();
  if (acc) {
    state.logs.set(acc.name, []);
    renderLogs();
  }
};

el("events-filter-input").oninput = (e) => {
  state.eventFilter = e.target.value;
  renderEvents();
};

el("btn-clear-events").onclick = () => {
  const acc = currentAccount();
  if (acc) {
    state.events.set(acc.name, []);
    renderEvents();
  }
};

el("docs-search-input").oninput = (e) => {
  state.docsFilter = e.target.value;
  renderDocs();
};

el("emu-type-select").onchange = (e) => loadEmulatorSample(e.target.value);
document.querySelectorAll(".emu-preset").forEach((btn) => {
  btn.onclick = () => {
    el("emu-type-select").value = btn.dataset.type;
    loadEmulatorSample(btn.dataset.type);
  };
});

el("emulator-form").onsubmit = async (e) => {
  e.preventDefault();
  const acc = currentAccount();
  if (!acc) return;
  let parsed;
  try {
    parsed = JSON.parse(el("emu-payload").value);
  } catch (err) {
    alert("Invalid JSON: " + err.message);
    return;
  }
  const type = el("emu-type-select").value;
  const res = await sendSysCmd("event/emulate", { account: acc.name, type, event: parsed });
  el("emu-status").textContent = res.ok ? `Emitted ${type} ✓` : `Error: ${res.error}`;
};

el("channel-add-form").onsubmit = async (e) => {
  e.preventDefault();
  const acc = currentAccount();
  const input = el("channel-add-input");
  const channel = input.value.trim();
  if (!acc || !channel) return;
  const res = await sendSysCmd("channel/add", { account: acc.name, channel });
  if (!res.ok) alert("Add channel failed: " + res.error);
  input.value = "";
};

el("account-config-form").onsubmit = async (e) => {
  e.preventDefault();
  const acc = currentAccount();
  if (!acc) return;
  const res = await sendSysCmd("account/update", {
    account: acc.name,
    base_topic: el("cfg-base-topic").value.trim(),
    publish_raw: el("cfg-publish-raw").checked,
    enabled: el("cfg-enabled").checked,
  });
  if (!res.ok) alert("Save failed: " + res.error);
};

el("btn-reconnect-account").onclick = () => {
  const acc = currentAccount();
  if (acc) sendSysCmd("account/reconnect", { account: acc.name });
};

el("btn-delete-account").onclick = () => {
  const acc = currentAccount();
  if (acc && confirm(`Delete account "${acc.name}"?`)) {
    sendSysCmd("account/delete", { account: acc.name });
  }
};

const authDialog = el("auth-dialog");
function syncAuthCredsUI(forceShow = false) {
  const showBox = forceShow || !state.twitchConfigured;
  el("twitch-creds-box").classList.toggle("hidden", !showBox);
  el("twitch-creds-toggle-row").classList.toggle("hidden", showBox);
  el("auth-client-id").required = !state.twitchConfigured;
  el("auth-client-secret").required = !state.twitchConfigured;
  if (state.twitchClientId && !el("auth-client-id").value) {
    el("auth-client-id").value = state.twitchClientId;
  }
}

el("btn-open-auth").onclick = () => {
  syncAuthCredsUI();
  authDialog.showModal();
};
el("btn-empty-connect").onclick = () => {
  syncAuthCredsUI();
  authDialog.showModal();
};
el("btn-close-auth").onclick = () => authDialog.close();
el("btn-toggle-creds").onclick = () => syncAuthCredsUI(true);

el("auth-form").onsubmit = async (e) => {
  const cid = el("auth-client-id").value.trim();
  const sec = el("auth-client-secret").value.trim();
  const boxVisible = !el("twitch-creds-box").classList.contains("hidden");
  if ((boxVisible || !state.twitchConfigured) && (cid || sec)) {
    e.preventDefault();
    if (!cid || !sec) {
      alert("Both Twitch Client ID and Client Secret are required.");
      return;
    }
    const res = await sendSysCmd("settings/update", { client_id: cid, client_secret: sec });
    if (!res.ok) {
      alert("Failed to save Twitch credentials: " + (res.error || "unknown error"));
      return;
    }
    state.twitchConfigured = true;
    el("auth-form").submit();
  }
};

function esc(s) {
  return String(s ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

mq.connect();
