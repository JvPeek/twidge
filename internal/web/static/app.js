import { MqttWsClient } from "./mqtt-ws.js";

const cfg = window.TWIDGE_CONFIG || { sysTopic: "twidge/_sys", redirectURI: "" };
const SYS = cfg.sysTopic;

const state = {
  accounts: [],
  twitchConfigured: false,
  twitchClientId: "",
  selectedName: null,
  activeTab: "chat",
  logFilter: "all",
  selectedChannel: "",
  caps: new Map(),       // accountName -> capabilities
  logs: new Map(),       // accountName -> LogEntry[]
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
    mq.subscribe(`${base}/meta/capabilities`, (_t, data) => {
      if (data && typeof data === "object") {
        state.caps.set(acc.name, data);
        renderCapabilities();
      }
    }),
    mq.subscribe(`${base}/logs`, (_t, data) => {
      if (!data) return;
      pushLog(acc.name, data);
    }),
    mq.subscribe(`${base}/chat/message`, (_t, data) => {
      if (!data) return;
      pushChat(acc.name, { kind: "msg", ...data });
    }),
    mq.subscribe(`${base}/chat/notification`, (_t, data) => {
      if (!data) return;
      pushChat(acc.name, { kind: "notice", ...data });
    }),
    mq.subscribe(`${base}/error`, (_t, data) => {
      if (!data) return;
      pushLog(acc.name, {
        ts: new Date().toISOString(),
        level: "error",
        category: data.action || "error",
        message: data.message || JSON.stringify(data),
      });
    })
  );

  // Fetch buffered history over MQTT control plane
  sendSysCmd("logs/history", { account: acc.name, limit: 150 }).then((res) => {
    if (res.ok && res.data?.logs) {
      state.logs.set(acc.name, res.data.logs);
      renderLogs();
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
    const btn = document.createElement("button");
    btn.className = "btn btn-ghost btn-sm";
    btn.textContent = "Remove";
    btn.onclick = () => sendSysCmd("channel/remove", { account: acc.name, channel: ch.login });
    li.appendChild(btn);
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
