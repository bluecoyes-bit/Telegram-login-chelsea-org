const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export function readToken() {
  const params = new URLSearchParams(window.location.search);
  const fromQuery = params.get("token");
  if (fromQuery) {
    try { localStorage.setItem("tg_api_token", fromQuery); } catch { /* ignore */ }
    params.delete("token");
    const qs = params.toString();
    window.history.replaceState({}, "", window.location.pathname + (qs ? `?${qs}` : "") + window.location.hash);
    return fromQuery;
  }
  // Web-config token (injected by /web-config.js) is authoritative for this
  // same-origin dashboard — prefer it over any stale stored token so a
  // rotated WEB_API_TOKEN takes effect immediately.
  if (window.__WEB_API_TOKEN__) {
    try { localStorage.setItem("tg_api_token", window.__WEB_API_TOKEN__); } catch { /* ignore */ }
    return window.__WEB_API_TOKEN__;
  }
  try { return localStorage.getItem("tg_api_token") || ""; } catch { return ""; }
}

let tokenRefreshPromise = null;

async function refreshToken() {
  // Dedupe concurrent refreshes so a burst of 401s fetches /web-config.js once.
  if (!tokenRefreshPromise) {
    tokenRefreshPromise = (async () => {
      try {
        const txt = await fetch("/web-config.js", { cache: "no-store" }).then((r) => r.text());
        const match = txt.match(/window\.__WEB_API_TOKEN__\s*=\s*(.*);/);
        if (match) {
          const tok = JSON.parse(match[1]);
          window.__WEB_API_TOKEN__ = tok;
          try { localStorage.setItem("tg_api_token", tok); } catch { /* ignore */ }
          return tok;
        }
      } catch {
        /* ignore */
      }
      return "";
    })().finally(() => { tokenRefreshPromise = null; });
  }
  return tokenRefreshPromise;
}

async function ensureToken() {
  const tok = readToken();
  if (tok) return tok;
  return refreshToken();
}

function reasonFrom(data, res) {
  const detail = data?.detail;
  if (typeof detail === "string" && detail.trim()) return detail;
  if (Array.isArray(detail)) {
    const text = detail.map((item) => item?.msg || item?.message || "").filter(Boolean).join("; ");
    if (text) return text;
  }
  if (typeof data?.reason === "string" && data.reason.trim()) return data.reason;
  if (typeof data?.message === "string" && data.message.trim() && !res.ok) return data.message;
  return res.statusText || "Request failed";
}

const chatControllers = new Map();

export function abortChatRequests(chatKey) {
  const key = String(chatKey || "");
  const ctl = chatControllers.get(key);
  if (ctl) {
    ctl.abort();
    chatControllers.delete(key);
  }
}

function controllerFor(chatKey) {
  const key = String(chatKey || "");
  let ctl = chatControllers.get(key);
  if (!ctl || ctl.signal.aborted) {
    ctl = new AbortController();
    chatControllers.set(key, ctl);
  }
  return ctl;
}

function retryAfterSeconds(res, data) {
  const header = Number(res.headers.get("Retry-After") || 0);
  if (Number.isFinite(header) && header > 0) return header;
  if (Number.isFinite(Number(data?.retry_after))) return Number(data.retry_after);
  const detail = data?.detail;
  if (detail && typeof detail === "object" && Number.isFinite(Number(detail.retry_after))) return Number(detail.retry_after);
  return 0;
}

async function request(endpoint, options = {}, retries = 2) {
  // Never send a tokenless request first: if /web-config.js has not run yet
  // (or the stored token is missing), fetch it now. A tokenless first call
  // always 401s and leaves early UI state empty until the retry lands.
  const token = await ensureToken();
  const isForm = typeof FormData !== "undefined" && options.body instanceof FormData;
  const { chatKey, ...rest } = options;
  const headers = { ...((rest.body && !isForm) ? { "Content-Type": "application/json" } : {}), ...(rest.headers || {}) };
  if (token) headers.Authorization = `Bearer ${token}`;
  const signal = rest.signal || (chatKey ? controllerFor(chatKey).signal : undefined);
  let res;
  try {
    res = await fetch(endpoint, { ...rest, headers, signal });
  } catch (err) {
    if (err?.name === "AbortError") return { status: "error", reason: "cancelled", http_status: 0 };
    return { status: "error", reason: "Cannot reach the server. Start the bot, then open /dashboard/." };
  }
  let data = {};
  try {
    data = await res.json();
  } catch {
    data = {};
  }
  if (res.status === 401 && retries > 0) {
    await refreshToken();
    return request(endpoint, options, retries - 1);
  }
  if (res.status === 409 && retries > 0) {
    await sleep(Math.min(700 * (3 - retries), 4000) || 700);
    return request(endpoint, options, retries - 1);
  }
  if (res.status === 429) {
    const wait = retryAfterSeconds(res, data);
    if (retries > 0 && wait > 0 && wait <= 8) {
      await sleep(wait * 1000);
      return request(endpoint, options, retries - 1);
    }
    return {
      ...data,
      status: "error",
      http_status: 429,
      retry_after: wait,
      reason: reasonFrom(data, res) || `Flood wait ${wait}s`,
    };
  }
  if (!res.ok) {
    return {
      ...data,
      status: "error",
      http_status: res.status,
      reason: reasonFrom(data, res),
    };
  }
  return data;
}

const phoneQueues = new Map();
function serialize(phone, fn) {
  const key = String(phone || "_");
  const next = (phoneQueues.get(key) || Promise.resolve()).then(fn, fn);
  phoneQueues.set(key, next.catch(() => {}));
  return next;
}

export function isOk(res) {
  return Boolean(res) && res.status !== "error" && res.http_status == null;
}

export function failReason(res, fallback = "Request failed") {
  if (!res) return fallback;
  if (typeof res.reason === "string" && res.reason.trim()) return res.reason;
  if (typeof res.message === "string" && res.message.trim()) return res.message;
  return fallback;
}

export function resultText(res, fallback = "Done") {
  if (!isOk(res)) return failReason(res, "Request failed");
  const base = typeof res.message === "string" && res.message.trim() ? res.message : fallback;
  if (res.success != null || res.failed != null) return `${base} (${res.success || 0} ok, ${res.failed || 0} failed)`;
  return base;
}

export function flattenGroups(groups) {
  if (Array.isArray(groups)) return groups;
  if (!groups || typeof groups !== "object") return [];
  return Object.entries(groups).flatMap(([owner, list]) => {
    const rows = Array.isArray(list) ? list : [];
    return rows.map((group) => ({
      id: String(group.id || group.title || owner),
      title: group.title || "Untitled",
      username: group.username || "",
      phone: group.phone || owner,
    }));
  });
}

export const api = {
  getAccounts: () => request("/api/console/accounts?limit=500"),
  getProfile: (phone) => serialize(phone, () => request(`/api/console/profile/${phone}`)),
  getContacts: (phone) => serialize(phone, () => request(`/api/console/contacts/${phone}?limit=200`)),
  getDialogs: (phone, extra = {}) => {
    const params = new URLSearchParams();
    params.set("limit", String(extra.limit ?? 100));
    if (extra.offset) params.set("offset", String(extra.offset));
    if (extra.offsetDate) params.set("offset_date", String(extra.offsetDate));
    if (extra.offsetId) params.set("offset_id", String(extra.offsetId));
    if (extra.offsetPeer) params.set("offset_peer", String(extra.offsetPeer));
    return serialize(phone, () => request(`/api/console/dialogs/${phone}?${params}`));
  },
  getChatHistory: (phone, chatId, { limit = 30, offsetId = 0, minId = 0, around = 0, search = "" } = {}) => {
    const params = new URLSearchParams({ limit: String(limit), offset_id: String(offsetId || 0) });
    if (minId) params.set("min_id", String(minId));
    if (around) params.set("around", String(around));
    if (search) params.set("search", search);
    return serialize(phone, () => request(`/api/console/chat-history/${phone}/${chatId}?${params}`, { chatKey: `${phone}:${chatId}` }));
  },
  getChatInfo: (phone, chatId) => serialize(phone, () => request(`/api/console/chat-info/${phone}/${chatId}`)),
  getChatMembers: (phone, chatId, { limit = 100, offset = 0 } = {}) =>
    serialize(phone, () => request(`/api/console/chat-members/${phone}/${chatId}?limit=${limit}&offset=${offset}`)),
  getChatMedia: (phone, chatId, mediaType, { limit = 30, offsetId = 0 } = {}) =>
    serialize(phone, () =>
      request(`/api/console/chat-media/${phone}/${chatId}?media_type=${encodeURIComponent(mediaType)}&limit=${limit}&offset_id=${offsetId}`)
    ),
  getChatPhoto: (phone, chatId) => serialize(phone, () => request(`/api/console/chat-photo/${phone}/${chatId}`)),
  openCaptcha: (phone, chatId, messageId) =>
    serialize(phone, () =>
      request("/api/console/captcha-link", {
        method: "POST",
        body: JSON.stringify({
          phone,
          chat_id: String(chatId),
          message_id: parseInt(messageId, 10),
        }),
      })
    ),
  clickButton: (phone, chatId, messageId, row, col) =>
    serialize(phone, () =>
      request("/api/console/button-click", {
        method: "POST",
        body: JSON.stringify({
          phone,
          chat_id: String(chatId),
          message_id: parseInt(messageId, 10),
          row,
          col,
        }),
      })
    ),
  sendMessage: (phone, chatId, text, replyTo = null, editId = null) =>
    serialize(phone, () => {
      const body = { phone, chat_id: String(chatId), message: text, text };
      const reply = parseInt(replyTo, 10);
      const edit = parseInt(editId, 10);
      if (Number.isFinite(reply) && reply > 0) body.reply_to = reply;
      if (Number.isFinite(edit) && edit > 0) body.edit_id = edit;
      return request("/api/console/send", { method: "POST", body: JSON.stringify(body) });
    }),
  deleteMessage: (phone, chatId, msgId, forEveryone = false) =>
    serialize(phone, () =>
      request("/api/console/delete-message", {
        method: "POST",
        body: JSON.stringify({ phone, chat_id: chatId, msg_id: parseInt(msgId, 10), delete_for_everyone: forEveryone }),
      })
    ),
  forwardMessage: (phone, fromChatId, toChatId, msgId) =>
    serialize(phone, () =>
      request("/api/console/forward", {
        method: "POST",
        body: JSON.stringify({
          phone,
          from_chat_id: fromChatId,
          to_chat_id: toChatId,
          msg_id: parseInt(msgId, 10),
        }),
      })
    ),
  smartRoute: (phone, target) =>
    serialize(phone, () => request("/api/console/smart-route", { method: "POST", body: JSON.stringify({ phone, target }) })),
  joinChat: (phone, chatId) =>
    serialize(phone, () => request("/api/console/join-chat", { method: "POST", body: JSON.stringify({ phone, chat_id: chatId }) })),
  bulkJoin: (target, limit) =>
    request("/api/console/bulk-join", { method: "POST", body: JSON.stringify({ target, account_limit: limit }) }),
  globalSearch: (phone, query) =>
    serialize(phone, () => request(`/api/console/global-search/${phone}?q=${encodeURIComponent(query)}`)),
  getAutomationLogs: () => request("/api/console/automation-logs?limit=200"),
  getActivity: () => request("/api/console/activity?limit=300"),
  massExecute: (target) =>
    request("/api/console/mass-execute", { method: "POST", body: JSON.stringify({ target_channel: target }) }),
  getAnalytics: (phone) => request(`/api/console/analytics/${phone}`),
  getSessionHealth: (phone) => request(`/api/console/health/${phone}`),
  ping: (phone) => request(`/api/console/ping/${phone}`, {}, 0),
  getConfig: () => request("/api/console/config"),
  warmPhone: (phone) => serialize(phone, () => request(`/api/console/warm/${phone}`, { method: "POST" })),
  markRead: (phone, chatId, maxId = 0) =>
    serialize(phone, () => request("/api/console/read", { method: "POST", body: JSON.stringify({ phone, chat_id: String(chatId), max_id: parseInt(maxId, 10) || 0 }) })),
  setTyping: (phone, chatId) =>
    serialize(phone, () => request("/api/console/typing", { method: "POST", body: JSON.stringify({ phone, chat_id: String(chatId) }) })),
  reactMessage: (phone, chatId, msgId, reaction = "👍") =>
    serialize(phone, () => request("/api/console/react", { method: "POST", body: JSON.stringify({ phone, chat_id: String(chatId), msg_id: parseInt(msgId, 10), reaction }) })),
  muteChat: (phone, chatId, mute = true) =>
    serialize(phone, () => request("/api/console/mute", { method: "POST", body: JSON.stringify({ phone, chat_id: String(chatId), mute: Boolean(mute) }) })),
  pinMessage: (phone, chatId, msgId, pin = true) =>
    serialize(phone, () => request("/api/console/pin-message", { method: "POST", body: JSON.stringify({ phone, chat_id: String(chatId), msg_id: parseInt(msgId, 10), pin: Boolean(pin) }) })),
  pollVoteMessage: (phone, chatId, msgId, option = 1) =>
    serialize(phone, () => request("/api/console/poll-vote-message", { method: "POST", body: JSON.stringify({ phone, chat_id: String(chatId), msg_id: parseInt(msgId, 10), option: parseInt(option, 10) || 1 }) })),
  uploadFile: (phone, chatId, file, caption = "") =>
    serialize(phone, () => {
      const body = new FormData();
      body.append("phone", phone);
      body.append("chat_id", String(chatId));
      body.append("caption", caption || "");
      body.append("file", file);
      return request("/api/console/upload", { method: "POST", body });
    }),
  eventsUrl: (phone, { chatId = "", minId = 0 } = {}) => {
    const token = readToken();
    const params = new URLSearchParams();
    if (chatId) params.set("chat_id", String(chatId));
    if (minId) params.set("min_id", String(minId));
    if (token) params.set("token", token);
    return `/api/console/events/${phone}?${params}`;
  },
  mediaUrl: (phone, chatId, msgId, size = "thumb", { download = false, filename = "" } = {}) => {
    const token = readToken();
    const params = new URLSearchParams({ size: size === "full" ? "full" : "thumb" });
    if (download) params.set("download", "1");
    if (download && filename) params.set("filename", filename);
    if (token) params.set("token", token);
    return `/api/console/media/${phone}/${chatId}/${msgId}?${params}`;
  },

  // Telegram-Panel feature endpoints
  toggleAccount: (phone, enabled) =>
    request(`/api/console/account/${phone}/toggle`, {
      method: "POST",
      body: JSON.stringify({ enabled: Boolean(enabled) }),
    }),
  deleteAccount: (phone) =>
    request(`/api/console/account/${phone}`, { method: "DELETE" }),
  checkReportStatus: (phone) =>
    request(`/api/console/account/${phone}/report-status`, { method: "POST" }),
  updateGroups: () => request("/api/console/update-groups", { method: "POST" }),
  getGroups: () => request("/api/console/groups"),

  reaction: (phone, link, reaction) =>
    request("/api/console/reaction", { method: "POST", body: JSON.stringify({ phone, link, reaction }) }),
  bulkReaction: (link, reaction, limit) =>
    request("/api/console/bulk-reaction", { method: "POST", body: JSON.stringify({ link, reaction, account_limit: limit }) }),
  pollVote: (phone, link, option) =>
    request("/api/console/poll-vote", { method: "POST", body: JSON.stringify({ phone, link, option }) }),
  bulkPollVote: (link, option, limit) =>
    request("/api/console/bulk-poll-vote", { method: "POST", body: JSON.stringify({ link, option, account_limit: limit }) }),
  leaveChat: (phone, target) =>
    request("/api/console/leave-chat", { method: "POST", body: JSON.stringify({ phone, target }) }),
  bulkLeave: (target, limit) =>
    request("/api/console/bulk-leave", { method: "POST", body: JSON.stringify({ target, account_limit: limit }) }),
  blockUser: (phone, target) =>
    request("/api/console/block-user", { method: "POST", body: JSON.stringify({ phone, target }) }),
  bulkBlock: (target, limit) =>
    request("/api/console/bulk-block", { method: "POST", body: JSON.stringify({ target, account_limit: limit }) }),
  sendPrivate: (phone, target, message) =>
    request("/api/console/send-private", { method: "POST", body: JSON.stringify({ phone, target, message }) }),
  bulkSendPrivate: (target, message, limit) =>
    request("/api/console/bulk-send-private", { method: "POST", body: JSON.stringify({ target, message, account_limit: limit }) }),
  comment: (phone, link, text) =>
    request("/api/console/comment", { method: "POST", body: JSON.stringify({ phone, link, text }) }),
  bulkComment: (link, text, limit) =>
    request("/api/console/bulk-comment", { method: "POST", body: JSON.stringify({ link, text, account_limit: limit }) }),

  getKeywords: () => request("/api/console/keywords"),
  addKeyword: (keyword) =>
    request("/api/console/keywords", { method: "POST", body: JSON.stringify({ keyword }) }),
  removeKeyword: (keyword) =>
    request(`/api/console/keywords/${encodeURIComponent(keyword)}`, { method: "DELETE" }),
  getIgnoredUsers: () => request("/api/console/ignored-users"),
  addIgnoredUser: (userId) =>
    request("/api/console/ignored-users", { method: "POST", body: JSON.stringify({ user_id: userId }) }),
  removeIgnoredUser: (userId) =>
    request(`/api/console/ignored-users/${userId}`, { method: "DELETE" }),

  getStats: () => request("/api/console/stats"),
  getOperationStatus: (id) => request(`/api/console/operations/${id}`),

  getSuite: () => request("/api/console/suite"),
  loginAccount: (phone) => request("/api/console/login", { method: "POST", body: JSON.stringify({ phone }) }),
  verifyAccount: (phone, code) => request("/api/console/verify", { method: "POST", body: JSON.stringify({ phone, code }) }),
  verify2FA: (phone, password) => request("/api/console/verify-2fa", { method: "POST", body: JSON.stringify({ phone, password }) }),
  reloadAccounts: () => request("/api/console/reload-accounts", { method: "POST" }),
  cleanBanned: () => request("/api/console/clean-banned", { method: "POST" }),
  healthScan: (limit = 0) => request(`/api/console/health-scan?limit=${limit}`, { method: "POST" }),
  shuffleDevices: () => request("/api/console/shuffle-devices", { method: "POST" }),
  useProxy: (provider) => request("/api/console/use-proxy", { method: "POST", body: JSON.stringify({ provider }) }),
  setAuditor: (paused) => request("/api/console/auditor", { method: "POST", body: JSON.stringify({ paused: Boolean(paused) }) }),
  scanProxies: () => request("/api/console/scan-proxies", { method: "POST" }),
  refreshFreeProxies: () => request("/api/console/refresh-free-proxies", { method: "POST" }),
  freeProxyProgress: () => request("/api/console/free-proxy-progress"),
  getOtp: (phone) => request(`/api/console/otp/${encodeURIComponent(phone)}`),
  waitOtp: (phone, duration = 30) => request(`/api/console/otp-wait/${encodeURIComponent(phone)}?duration=${duration}`),
  scrapeMembers: (mode, target, phone = "") =>
    request("/api/console/scrape", { method: "POST", body: JSON.stringify({ mode, target, phone }) }),
  clearScraped: () => request("/api/console/clear-scraped", { method: "POST" }),
  contactScrape: (phone) => request("/api/console/contact-scrape", { method: "POST", body: JSON.stringify({ phone }) }),
  addMembers: (target, workers, directfall = false) =>
    request("/api/console/add-members", { method: "POST", body: JSON.stringify({ target, workers: workers || null, directfall }) }),
  haltAdder: () => request("/api/console/halt-adder", { method: "POST" }),
  haltDm: () => request("/api/console/halt-dm", { method: "POST" }),
  runVoicechat: (target, count) =>
    request("/api/console/run-voicechat", { method: "POST", body: JSON.stringify({ target, count: count || null }) }),
  haltVoice: () => request("/api/console/halt-voice", { method: "POST" }),
  lookupAccount: (q) => request(`/api/console/lookup?q=${encodeURIComponent(q)}`),
  accountDetails: (phone) => request(`/api/console/account-details/${encodeURIComponent(phone)}`),
  logoutAccount: (phone) => request("/api/console/logout-account", { method: "POST", body: JSON.stringify({ phone }) }),
  refreshAccounts: () => request("/api/console/refresh-accounts", { method: "POST" }),
  restoreSpambanned: () => request("/api/console/restore-spambanned", { method: "POST" }),
  floodCheck: (target) => request("/api/console/floodcheck", { method: "POST", body: JSON.stringify({ target }) }),
  dmStatus: () => request("/api/console/dm-status"),
  dmGroups: () => request("/api/console/dm-groups"),
  sendDms: (payload) => request("/api/console/send-dms", { method: "POST", body: JSON.stringify(payload) }),
  proxyModule: (module, action) =>
    request("/api/console/proxy-module", { method: "POST", body: JSON.stringify({ module, action }) }),
  setLive: (enabled) => request("/api/console/live", { method: "POST", body: JSON.stringify({ enabled: Boolean(enabled) }) }),

  // ── Profile Management ──
  editProfile: (phone, payload) =>
    request(`/api/console/profile/${phone}/edit`, { method: "POST", body: JSON.stringify(payload) }),
  updateProfilePhoto: (phone, file) => {
    const body = new FormData();
    body.append("file", file);
    return request(`/api/console/profile/${phone}/photo`, { method: "POST", body });
  },
  getProfileStatus: (phone) =>
    request(`/api/console/profile/${phone}/status`),
  toggle2FA: (phone, payload) =>
    request(`/api/console/profile/${phone}/2fa`, { method: "POST", body: JSON.stringify(payload) }),
  manageEmail: (phone, payload) =>
    request(`/api/console/profile/${phone}/email`, { method: "POST", body: JSON.stringify(payload) }),
  getSessions: (phone) =>
    request(`/api/console/profile/${phone}/sessions`),
  terminateSession: (phone, payload) =>
    request(`/api/console/profile/${phone}/sessions/terminate`, { method: "POST", body: JSON.stringify(payload) }),
  getPrivacy: (phone) =>
    request(`/api/console/profile/${phone}/privacy`),
  setPrivacy: (phone, settings) =>
    request(`/api/console/profile/${phone}/privacy`, { method: "POST", body: JSON.stringify({ settings }) }),

  // ── Read-only account audit ──
  auditSummary: () => request("/api/audit/summary"),
  auditAccounts: ({
    bucket = "", buckets = [], q = "", minScore = "", status = "", statuses = [],
    spambots = [], access = "", limit = 50, offset = 0,
  } = {}) => {
    const params = new URLSearchParams();
    const joined = (list, single) => (Array.isArray(list) && list.length ? list.join(",") : (single || ""));
    const bucketValue = joined(buckets, bucket);
    const statusValue = joined(statuses, status);
    const spambotValue = joined(spambots, "");
    if (bucketValue) params.set("bucket", bucketValue);
    if (q) params.set("q", q);
    if (minScore !== "" && minScore != null) params.set("min_score", String(minScore));
    if (statusValue) params.set("status", statusValue);
    if (spambotValue) params.set("spambot", spambotValue);
    if (access && access !== "any") params.set("access", access);
    params.set("limit", String(limit));
    params.set("offset", String(offset));
    return request(`/api/audit/accounts?${params.toString()}`);
  },
  auditAccount: (accountId) => request(`/api/audit/accounts/${encodeURIComponent(accountId)}`),
  auditRun: (payload = {}) => request("/api/audit/run", { method: "POST", body: JSON.stringify(payload) }),
  auditStatus: () => request("/api/audit/status"),
  auditExportUrl: (bucket) =>
    `/api/audit/export/${encodeURIComponent(bucket)}?token=${encodeURIComponent(readToken())}`,
};

export async function waitForOperation(id, { interval = 1500, attempts = 40 } = {}) {
  if (!id) return null;
  let last = null;
  for (let i = 0; i < attempts; i += 1) {
    last = await api.getOperationStatus(id);
    if (!last || last.status === "error") return last;
    if (last.state && last.state !== "running") return last;
    await sleep(interval);
  }
  return last;
}

export function maskPhone(phone) {
  const s = String(phone || "").replace(/\D/g, "");
  if (s.length < 7) return s;
  return `${s.slice(0, -7)}****${s.slice(-4)}`;
}

export function initials(name) {
  if (!name) return "?";
  return String(name).trim().charAt(0).toUpperCase() || "?";
}

export function formatTime(timestamp) {
  if (!timestamp) return "";
  const d = new Date(timestamp * 1000);
  const now = new Date();
  const days = Math.floor((now - d) / 86400000);
  const hour12 = localStorage.getItem("tg_time_12h") === "1";
  if (days === 0) return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", hour12 });
  if (days === 1) return "Yesterday";
  if (days < 7) return d.toLocaleDateString([], { weekday: "short" });
  return d.toLocaleDateString([], { day: "numeric", month: "short" });
}

export function formatDateFull(timestamp) {
  if (!timestamp) return "";
  return new Date(timestamp * 1000).toLocaleDateString([], {
    weekday: "long",
    month: "long",
    day: "numeric",
  });
}

export function dialogType(type) {
  const map = {
    people: "private",
    private: "private",
    personal: "private",
    user: "private",
    groups: "group",
    group: "group",
    supergroup: "group",
    channels: "channel",
    channel: "channel",
    bots: "bot",
    bot: "bot",
    saved: "saved",
    service: "service",
  };
  return map[type] || type || "private";
}

export function matchesFilter(dialog, filter) {
  const type = dialogType(dialog.type);
  if (filter === "all") return true;
  if (filter === "unread") return (dialog.unread_count || 0) > 0;
  if (filter === "personal" || filter === "private") return type === "private";
  if (filter === "groups" || filter === "group") return type === "group";
  if (filter === "channels" || filter === "channel") return type === "channel";
  if (filter === "bots" || filter === "bot") return type === "bot";
  if (filter === "archive") return Boolean(dialog.archived);
  return true;
}

export function normalizeMessage(msg) {
  return {
    id: msg.id,
    text: msg.text || msg.message || "",
    date: msg.date || Math.floor(Date.now() / 1000),
    outgoing: msg.outgoing ?? msg.is_self ?? false,
    status: msg.status || ((msg.outgoing ?? msg.is_self) ? "sent" : "read"),
    reply_to_msg_id: msg.reply_to_msg_id || null,
    reply_to_sender: msg.reply_to_sender || msg.sender_name || "",
    reply_to_text: msg.reply_to_text || "",
    forward_from: msg.forward_from || null,
    media: msg.media || null,
    edited: msg.edited || Boolean(msg.edit_date) || false,
    reactions: msg.reactions || [],
    poll: msg.poll || null,
    buttons: Array.isArray(msg.buttons) ? msg.buttons : [],
    markup: msg.markup || "",
    links: Array.isArray(msg.links) ? msg.links : [],
    entities: Array.isArray(msg.entities) ? msg.entities : [],
    webpage: msg.webpage || null,
    views: msg.views || 0,
    edit_date: msg.edit_date || 0,
    service: Boolean(msg.service),
    call: msg.call || null,
    sender_name: msg.sender_name || "",
  };
}

export function telegramPageUrl(url) {
  try {
    const host = new URL(url).hostname.toLowerCase();
    return host === "t.me" || host === "telegram.me" || host === "telegram.org" || host.endsWith(".telegram.org");
  } catch {
    return false;
  }
}

export function loadTemplates() {
  try {
    return JSON.parse(localStorage.getItem("tg_templates") || "[]");
  } catch {
    return [];
  }
}

export function saveTemplates(list) {
  localStorage.setItem("tg_templates", JSON.stringify(list));
}

export const EMOJIS = {
  emoji: ["😀","😁","😂","🤣","😃","😄","😅","😉","😊","😍","🥰","😘","😎","🤔","😐","🙄","😏","😴","😌","😜","👍","👎","👏","🙌","🙏","❤️","🔥","💯","✨","⭐","🎉","🚀","💪","🏆","💎","☕","🍕","🎁"],
  stickers: ["🔥","💯","🚀","✨","⭐","💪","🎉","❤️","👍","👏","🎯","🏆","💎","🌟","⚡"],
  gifs: ["🎥","🎬","🎭","🎨","🎪","🎤","🎧","🎸","🎮","🎲"],
};
