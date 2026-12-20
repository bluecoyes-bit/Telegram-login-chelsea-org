import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import Message from "./Message.jsx";
import Skeleton from "./ui/Skeleton.jsx";
import ContextMenu from "./ui/ContextMenu.jsx";
import {
  AccountsPage,
  CampaignsPage,
  ExtractionPage,
  GroupsPage,
  LogsPage,
  MonitoringPage,
  OverviewPage,
  SettingsPage,
} from "./PanelPages.jsx";
import {
  EMOJIS,
  abortChatRequests,
  api,
  dialogType,
  failReason,
  flattenGroups,
  formatDateFull,
  formatTime,
  initials,
  isOk,
  loadTemplates,
  maskPhone,
  matchesFilter,
  normalizeMessage,
  telegramPageUrl,
  resultText,
  saveTemplates,
  waitForOperation,
} from "./api";
import { useEventStream } from "./hooks/useEventStream.js";
import { getAccountCache, setAccountCache, patchChatMessages, hydrateAccountCache } from "./hooks/accountCache.js";
import { clearMediaCache } from "./hooks/useMedia.js";

function MenuLayout() {
  return (
    <svg className="menu-glyph" viewBox="0 0 16 16" aria-hidden="true" fill="none">
      <rect x="2.2" y="2.2" width="11.6" height="11.6" rx="2.6" stroke="currentColor" strokeWidth="1.6" />
      <path d="M6.1 2.2v11.6" stroke="currentColor" strokeWidth="1.6" />
    </svg>
  );
}

function SearchGlyph() {
  return (
    <svg className="search-glyph" viewBox="0 0 16 16" aria-hidden="true" fill="none">
      <circle cx="7" cy="7" r="4.4" stroke="currentColor" strokeWidth="1.6" />
      <path d="M10.4 10.4L13.7 13.7" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" />
    </svg>
  );
}

function PlayGlyph() {
  return (
    <svg className="play-glyph" viewBox="0 0 16 16" aria-hidden="true">
      <path fill="currentColor" d="M5.2 3.35c0-.62.68-1 1.22-.68l7.05 4.65c.5.33.5 1.03 0 1.36L6.42 13.33c-.54.36-1.22-.02-1.22-.68V3.35z" />
    </svg>
  );
}

function ClipGlyph() {
  return (
    <svg className="composer-glyph" viewBox="0 0 24 24" aria-hidden="true" fill="none">
      <path d="M21.44 11.05l-9.19 9.19a6 6 0 0 1-8.49-8.49l9.19-9.19a4 4 0 0 1 5.66 5.66l-9.2 9.19a2 2 0 0 1-2.83-2.83l8.49-8.48" stroke="currentColor" strokeWidth="1.7" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  );
}

function GlobeGlyph() {
  return (
    <svg className="composer-glyph" viewBox="0 0 24 24" aria-hidden="true" fill="none">
      <circle cx="12" cy="12" r="9" stroke="currentColor" strokeWidth="1.7" />
      <path d="M3 12h18" stroke="currentColor" strokeWidth="1.7" />
      <path d="M12 3c2.5 2.6 3.8 5.7 3.8 9s-1.3 6.4-3.8 9c-2.5-2.6-3.8-5.7-3.8-9s1.3-6.4 3.8-9z" stroke="currentColor" strokeWidth="1.7" />
    </svg>
  );
}

function ChevronGlyph() {
  return (
    <svg className="orb-glyph" viewBox="0 0 16 16" aria-hidden="true" fill="none">
      <path d="M9.8 3.4L5 8l4.8 4.6" stroke="currentColor" strokeWidth="1.6" strokeLinecap="round" strokeLinejoin="round" />
    </svg>
  );
}

function DotsGlyph() {
  return (
    <svg className="orb-glyph" viewBox="0 0 16 16" aria-hidden="true">
      <circle cx="3.2" cy="8" r="1.15" fill="currentColor" />
      <circle cx="8" cy="8" r="1.15" fill="currentColor" />
      <circle cx="12.8" cy="8" r="1.15" fill="currentColor" />
    </svg>
  );
}

const NAV = [
  ["overview", "Overview"],
  ["accounts", "Accounts"],
  ["inbox", "Inbox"],
  ["extraction", "Extraction"],
  ["campaigns", "Campaigns"],
  ["monitoring", "Monitoring"],
  ["groups", "Groups"],
  ["logs", "Logs"],
  ["settings", "Settings"],
];
const TAB_MAP = {
  overview: "overview",
  accounts: "accounts",
  inbox: "inbox",
  chats: "inbox",
  extraction: "extraction",
  campaigns: "campaigns",
  monitoring: "monitoring",
  monitor: "monitoring",
  broadcast: "monitoring",
  search: "accounts",
  analytics: "overview",
  contacts: "extraction",
  groups: "groups",
  operations: "campaigns",
  tools: "campaigns",
  logs: "logs",
  settings: "settings",
};
const FILTERS = ["all", "unread", "groups", "personal", "channels", "bots", "archive"];
const TERMINAL = new Set(["revoked", "banned", "deactivated", "invalid", "auth_key_duplicated", "permanently_failed", "quarantined"]);

function readParam(key) {
  return new URLSearchParams(window.location.search).get(key) || "";
}
function writeParams(updates) {
  const params = new URLSearchParams(window.location.search);
  Object.entries(updates).forEach(([key, value]) => {
    if (value === "" || value == null) params.delete(key);
    else params.set(key, String(value));
  });
  const qs = params.toString();
  window.history.replaceState({}, "", window.location.pathname + (qs ? `?${qs}` : "") + window.location.hash);
}
function pickAccount(list) {
  const urlPhone = readParam("phone");
  const last = sessionStorage.getItem("tg_selected_phone");
  const usable = list.filter((account) => account.has_session !== false && !TERMINAL.has(String(account.status || "").toLowerCase()));
  if (urlPhone && list.some((account) => account.phone === urlPhone)) return urlPhone;
  if (last && usable.some((account) => account.phone === last)) return last;
  return (usable[0] || list[0])?.phone || "";
}
function Avatar({ name, src }) {
  if (src) return <img className="avatar" src={src} alt="" />;
  return <div className="avatar">{initials(name)}</div>;
}

function mergeMessages(prev, batch) {
  const seen = new Set();
  const out = [];
  for (const item of [...(prev || []), ...(batch || [])]) {
    const key = String(item?.id ?? "");
    if (!key || seen.has(key)) continue;
    seen.add(key);
    out.push(item);
  }
  out.sort((a, b) => (a.date || 0) - (b.date || 0) || (Number(a.id) || 0) - (Number(b.id) || 0));
  return out;
}

function LoadBar({ label, loaded = 0, total = 0 }) {
  const known = total > 0;
  const pct = known ? Math.max(6, Math.min(100, Math.round((loaded / total) * 100))) : 0;
  return (
    <div
      className={`load-bar${known ? "" : " busy"}`}
      role="progressbar"
      aria-valuemin={0}
      aria-valuemax={known ? total : undefined}
      aria-valuenow={known ? loaded : undefined}
    >
      <span>{label}{known ? ` ${loaded} / ${total}` : loaded ? ` · ${loaded}` : ""}</span>
      <i><b style={known ? { width: `${pct}%` } : undefined} /></i>
    </div>
  );
}

function MediaPanelItem({ item, phone, chatId, tab, onView }) {
  const [revealed, setRevealed] = useState(false);
  const stop = (e) => e.stopPropagation();
  const downloadUrl = phone && chatId && item.id
    ? api.mediaUrl(phone, chatId, item.id, "full", { download: true, filename: item.title || "" })
    : "";

  if (tab === "calls") {
    const duration = Number(item.duration) || 0;
    const time = duration ? `${Math.floor(duration / 60)}:${String(duration % 60).padStart(2, "0")}` : "";
    return (
      <div className={`call-row ${item.outgoing ? "out" : "in"}`}>
        <span className="call-icon">{item.video ? "📹" : "📞"}</span>
        <span className="call-copy">
          <b>{item.outgoing ? "Outgoing" : "Incoming"} {item.video ? "video call" : "call"}</b>
          <small>{[item.status, time].filter(Boolean).join(" · ") || "Call"}</small>
        </span>
        <span className="call-date">{item.date || ""}</span>
      </div>
    );
  }

  if (tab === "media") {
    return (
      <div className="media-cell">
        <button
          type="button"
          className={`media-hit media-thumb${revealed ? "" : " blurred"}`}
          onClick={() => (revealed ? onView?.({ src: item.src, caption: item.caption }) : setRevealed(true))}
          title={revealed ? "Open preview" : "Click to reveal"}
        >
          {item.src ? <img src={item.src} alt="" loading="lazy" /> : <span>Media</span>}
          {!revealed ? <span className="media-reveal">Click to reveal</span> : null}
        </button>
        {downloadUrl ? <a className="media-dl" href={downloadUrl} download onClick={stop}>Download</a> : null}
      </div>
    );
  }

  if (tab === "links") {
    return (
      <a className="media-file" href={item.url} target="_blank" rel="noreferrer">
        <b>{item.url}</b>
        <small>{item.context || ""}</small>
      </a>
    );
  }

  return (
    <div className="media-file">
      <b>{item.title || "File"}</b>
      <small>{[item.size, item.date].filter(Boolean).join(" · ")}</small>
      {downloadUrl ? <a className="media-dl" href={downloadUrl} download onClick={stop}>Download</a> : null}
    </div>
  );
}

// ────────────────────────────────────────────────────────────────
// Profile Overlay Component
// ────────────────────────────────────────────────────────────────
function ProfileOverlay({ account, onClose, api }) {
  const [activeTab, setActiveTab] = useState("profile");
  const [loading, setLoading] = useState(false);
  const [profile, setProfile] = useState(null);
  const [sessions, setSessions] = useState([]);
  const [toast, setToast] = useState(null);
  const [status, setStatus] = useState(null); // { has_2fa, email_unconfirmed, email_verified, pending_reset_date, has_recovery }
  const [emailSentTo, setEmailSentTo] = useState("");

  // Form states
  const [editData, setEditData] = useState({ first_name: "", last_name: "", about: "", username: "" });
  const [photoFile, setPhotoFile] = useState(null);
  const [photoPreview, setPhotoPreview] = useState(null);
  const photoInputRef = useRef(null);
  const [twofaAction, setTwofaAction] = useState("enable");
  const [twofaCurrentPassword, setTwofaCurrentPassword] = useState("");
  const [twofaNewPassword, setTwofaNewPassword] = useState("");
  const [twofaConfirmPassword, setTwofaConfirmPassword] = useState("");
  const [twofaHint, setTwofaHint] = useState("");
  const [twofaLoading, setTwofaLoading] = useState(false);
  const [emailValue, setEmailValue] = useState("");
  const [emailPassword, setEmailPassword] = useState("");
  const [emailCode, setEmailCode] = useState("");
  const [emailLoading, setEmailLoading] = useState(false);
  const [sessionsLoading, setSessionsLoading] = useState(false);
  const [privacy, setPrivacy] = useState({});
  const [privacyLoading, setPrivacyLoading] = useState(false);
  const [privacySaving, setPrivacySaving] = useState(false);

  useEffect(() => {
    if (account?.phone) {
      loadProfile();
      loadStatus();
      loadSessions();
      loadPrivacy();
    }
  }, [account?.phone]);

  // Keep the 2FA action in sync with the loaded status.
  useEffect(() => {
    if (!status) return;
    if (status.has_2fa && twofaAction === "enable") setTwofaAction("change");
    if (!status.has_2fa && twofaAction !== "enable") setTwofaAction("enable");
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [status?.has_2fa]);

  const showToast = (message, type = "success") => {
    setToast({ message, type });
    setTimeout(() => setToast(null), 4000);
  };

  const realUsername = (u) => (u && u !== "No Username Set" ? u : "");

  const loadProfile = async () => {
    if (!account?.phone) return;
    setLoading(true);
    try {
      const res = await api.getProfile(account.phone);
      if (isOk(res)) {
        setProfile(res);
        const parts = String(res.full_name || "").trim().split(/\s+/).filter(Boolean);
        setEditData({
          first_name: res.first_name || parts[0] || "",
          last_name: res.last_name || parts.slice(1).join(" ") || "",
          about: res.about || "",
          username: realUsername(res.username),
        });
      }
    } catch (e) {
      console.error(e);
    } finally {
      setLoading(false);
    }
  };

  const loadStatus = async () => {
    if (!account?.phone) return;
    try {
      const res = await api.getProfileStatus(account.phone);
      if (isOk(res)) setStatus(res);
    } catch (e) {
      console.error(e);
    }
  };

  const loadSessions = async () => {
    if (!account?.phone) return;
    setSessionsLoading(true);
    try {
      const res = await api.getSessions(account.phone);
      if (isOk(res)) setSessions(res.sessions || []);
    } catch (e) {
      console.error(e);
    } finally {
      setSessionsLoading(false);
    }
  };

  const loadPrivacy = async () => {
    if (!account?.phone) return;
    setPrivacyLoading(true);
    try {
      const res = await api.getPrivacy(account.phone);
      if (isOk(res)) setPrivacy(res.privacy || {});
    } catch (e) {
      console.error(e);
    } finally {
      setPrivacyLoading(false);
    }
  };

  const handleEditProfile = async () => {
    if (!account?.phone) return;
    const username = editData.username.trim().replace(/^@/, "");
    if (username && !/^[a-zA-Z0-9_]{5,32}$/.test(username)) {
      return showToast("Username must be 5-32 characters: letters, digits and underscores", "error");
    }
    setLoading(true);
    try {
      const res = await api.editProfile(account.phone, {
        first_name: editData.first_name,
        last_name: editData.last_name,
        about: editData.about,
        username,
      });
      if (isOk(res)) {
        showToast("Profile updated");
        loadProfile();
      } else showToast(failReason(res), "error");
    } catch (e) {
      showToast("Failed to update profile", "error");
    } finally {
      setLoading(false);
    }
  };

  const handlePhotoUpload = async (e) => {
    const file = e.target.files?.[0];
    if (!file) return;
    if (!file.type.startsWith("image/")) return showToast("Please select an image", "error");
    if (file.size > 5 * 1024 * 1024) return showToast("Image too large (max 5MB)", "error");

    setPhotoFile(file);
    setPhotoPreview(URL.createObjectURL(file));
  };

  const handleSavePhoto = async () => {
    if (!account?.phone || !photoFile) return;
    setLoading(true);
    try {
      const res = await api.updateProfilePhoto(account.phone, photoFile);
      if (isOk(res)) {
        showToast("Profile photo updated");
        setPhotoFile(null);
        setPhotoPreview(null);
        loadProfile();
      } else showToast(failReason(res), "error");
    } catch (e) {
      showToast("Failed to update photo", "error");
    } finally {
      setLoading(false);
    }
  };

  const handle2FA = async () => {
    if (!account?.phone) return;
    if ((twofaAction === "enable" || twofaAction === "change") && twofaNewPassword !== twofaConfirmPassword) {
      return showToast("New passwords do not match", "error");
    }
    setTwofaLoading(true);
    try {
      const payload = {
        action: twofaAction,
        current_password: twofaCurrentPassword,
        new_password: twofaNewPassword,
        hint: twofaHint,
      };
      const res = await api.toggle2FA(account.phone, payload);
      if (isOk(res)) {
        showToast(twofaAction === "enable" ? "2FA enabled" : twofaAction === "disable" ? "2FA disabled" : "2FA password changed");
        setTwofaCurrentPassword("");
        setTwofaNewPassword("");
        setTwofaConfirmPassword("");
        loadStatus();
        loadProfile();
      } else showToast(failReason(res), "error");
    } catch (e) {
      showToast("Failed to update 2FA", "error");
    } finally {
      setTwofaLoading(false);
    }
  };

  const handleEmail = async (overrideAction) => {
    if (!account?.phone) return;
    const action = overrideAction || "add";
    setEmailLoading(true);
    try {
      const res = await api.manageEmail(account.phone, {
        action,
        email: emailValue.trim() || emailSentTo,
        password: emailPassword,
        code: emailCode.trim(),
      });
      if (isOk(res)) {
        if (action === "add") {
          setEmailSentTo(emailValue.trim());
          setEmailValue("");
          setEmailPassword("");
          showToast("Verification code sent — check your inbox");
        } else if (action === "verify") {
          setEmailCode("");
          setEmailSentTo("");
          showToast("Recovery email verified");
        } else if (action === "remove") {
          setEmailPassword("");
          showToast("Recovery email removed");
        } else if (action === "resend") {
          showToast("Verification code resent");
        } else {
          showToast(`Email ${action}d`);
        }
        loadStatus();
        loadProfile();
      } else showToast(failReason(res), "error");
    } catch (e) {
      showToast("Failed to manage email", "error");
    } finally {
      setEmailLoading(false);
    }
  };

  const handleTerminateSession = async (sessionHash, terminateAll = false) => {
    if (!account?.phone) return;
    if (!confirm(terminateAll ? "Terminate ALL other sessions?" : "Terminate this session?")) return;
    setSessionsLoading(true);
    try {
      const payload = terminateAll ? { terminate_all_others: true } : { hash: sessionHash };
      const res = await api.terminateSession(account.phone, payload);
      if (isOk(res)) {
        showToast(terminateAll ? "All other sessions terminated" : "Session terminated");
        loadSessions();
      } else showToast(failReason(res), "error");
    } catch (e) {
      showToast("Failed to terminate session", "error");
    } finally {
      setSessionsLoading(false);
    }
  };

  const handleSavePrivacy = async () => {
    if (!account?.phone) return;
    const toSave = Object.fromEntries(
      Object.entries(privacy).filter(([, v]) => ["everyone", "contacts", "nobody"].includes(v))
    );
    if (Object.keys(toSave).length === 0) {
      return showToast("Nothing to save — pick Everyone, My contacts or Nobody first", "error");
    }
    setPrivacySaving(true);
    try {
      const res = await api.setPrivacy(account.phone, toSave);
      if (isOk(res)) {
        showToast("Privacy settings saved");
        setPrivacy((prev) => ({ ...prev, ...(res.privacy || {}) }));
      } else showToast(failReason(res), "error");
    } catch (e) {
      showToast("Failed to save privacy", "error");
    } finally {
      setPrivacySaving(false);
    }
  };

  if (!account?.phone) return null;

  // Determine available actions based on current status
  const has2FA = status?.has_2fa === true;
  const hasVerifiedEmail = Boolean(status?.email_verified);
  const hasUnconfirmedEmail = Boolean(status?.email_unconfirmed);
  const pendingReset = status?.pending_reset_date && status.pending_reset_date > 0;
  const displayName = profile?.full_name || account?.first_name || "Loading...";
  const username = realUsername(profile?.username || account?.username);
  const fmtDate = (ts) => {
    if (!ts) return "Unknown";
    const d = typeof ts === "number" ? new Date(ts * 1000) : new Date(ts);
    return Number.isNaN(d.getTime()) ? "Unknown" : d.toLocaleString();
  };

  const tabs = [
    { id: "profile", label: "Profile" },
    { id: "verification", label: "Verification" },
    { id: "sessions", label: "Sessions" },
    { id: "privacy", label: "Privacy" },
  ];
  const tabIndex = Math.max(0, tabs.findIndex((t) => t.id === activeTab));

  const PRIVACY_ROWS = [
    ["phone_number", "Phone number"],
    ["last_seen", "Last seen & online"],
    ["profile_photo", "Profile photo"],
    ["bio", "Bio"],
    ["birthday", "Birthday"],
    ["forwards", "Forwarded messages"],
    ["group_invites", "Who can add me to groups"],
    ["calls", "Who can call me"],
    ["call_p2p", "Peer-to-peer calls"],
    ["voice_messages", "Voice messages"],
  ];

  return (
    <div className="modal" onClick={onClose}>
      <div className="modal-card wide profile-card" onClick={(e) => e.stopPropagation()}>
        <div className="modal-h profile-head-row">
          <div className="profile-head">
            <div
              className="avatar-large"
              style={profile?.profile_pic ? { backgroundImage: `url(${profile.profile_pic})` } : undefined}
            >
              {profile?.profile_pic ? null : displayName.charAt(0).toUpperCase()}
            </div>
            <div className="profile-id">
              <h3>{displayName}</h3>
              <p className="profile-sub">
                {username ? <span className="profile-at">@{username}</span> : <span className="profile-at muted">no username</span>}
                <span className="profile-dot">·</span>+{profile?.phone || account?.phone}
              </p>
            </div>
          </div>
          <button className="icon-btn profile-close" type="button" onClick={onClose} aria-label="Close">×</button>
        </div>

        <div className="profile-tabs" style={{ "--tab-count": tabs.length }}>
          {tabs.map((tab) => (
            <button
              key={tab.id}
              type="button"
              className={activeTab === tab.id ? "active" : ""}
              onClick={() => setActiveTab(tab.id)}
            >
              {tab.label}
            </button>
          ))}
          <i className="profile-tabs-thumb" style={{ transform: `translateX(${tabIndex * 100}%)` }} />
        </div>

        <div className="modal-b profile-body">
          {toast && <div className={`toast-inline ${toast.type}`}>{toast.message}</div>}

          {/* Profile Tab */}
          {activeTab === "profile" && (
            <div className="profile-stack">
              <div className="field">
                <span>Profile Photo</span>
                <div className="photo-upload">
                  <div
                    className="photo-preview"
                    style={{ backgroundImage: photoPreview ? `url(${photoPreview})` : profile?.profile_pic ? `url(${profile.profile_pic})` : undefined }}
                  >
                    {photoPreview || profile?.profile_pic ? null : displayName.charAt(0).toUpperCase()}
                  </div>
                  <div className="photo-actions">
                    <input type="file" accept="image/*" onChange={handlePhotoUpload} hidden ref={photoInputRef} />
                    <button className="btn ghost" type="button" onClick={() => photoInputRef.current?.click()}>
                      {photoFile ? "Change Photo" : "Upload Photo"}
                    </button>
                    {photoFile && (
                      <button className="btn primary" type="button" onClick={handleSavePhoto} disabled={loading}>
                        Save Photo
                      </button>
                    )}
                  </div>
                </div>
              </div>

              <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 12 }}>
                <label className="field">
                  <span>First Name</span>
                  <input type="text" value={editData.first_name} onChange={(e) => setEditData({ ...editData, first_name: e.target.value })} placeholder="First name" />
                </label>
                <label className="field">
                  <span>Last Name</span>
                  <input type="text" value={editData.last_name} onChange={(e) => setEditData({ ...editData, last_name: e.target.value })} placeholder="Last name" />
                </label>
              </div>

              <label className="field">
                <span>Username</span>
                <input type="text" value={editData.username} onChange={(e) => setEditData({ ...editData, username: e.target.value.replace(/^@/, "") })} placeholder="username" />
                <small className="field-hint">5–32 characters: letters, digits, underscores. Leave empty to remove your username.</small>
              </label>

              <label className="field">
                <span>Bio</span>
                <textarea value={editData.about} onChange={(e) => setEditData({ ...editData, about: e.target.value })} placeholder="Tell something about yourself" rows={3} />
              </label>

              <div className="profile-actions">
                <button className="btn primary" type="button" onClick={handleEditProfile} disabled={loading}>
                  {loading ? "Saving…" : "Save Changes"}
                </button>
              </div>
            </div>
          )}

          {/* Verification Tab */}
          {activeTab === "verification" && (
            <div className="profile-stack">
              <div className="card profile-section">
                <div className="profile-section-head">
                  <h4>Two-Step Verification</h4>
                  <em className={`badge ${has2FA ? "active" : "banned"}`}>{has2FA ? "enabled" : "disabled"}</em>
                </div>
                <p className="field-hint">
                  {has2FA
                    ? "A 2FA password is required in addition to the login code."
                    : "Not enabled — anyone with your login code could sign in as you."}
                </p>
                {pendingReset && (
                  <p className="field-hint warn">
                    ⚠️ Password reset pending — 2FA will auto-disable on {new Date(pendingReset * 1000).toLocaleDateString()}.
                  </p>
                )}

                {has2FA ? (
                  <>
                    <label className="field">
                      <span>Action</span>
                      <select value={twofaAction} onChange={(e) => setTwofaAction(e.target.value)}>
                        <option value="change">Change 2FA Password</option>
                        <option value="disable">Turn Off 2FA</option>
                      </select>
                    </label>
                    <label className="field">
                      <span>Current 2FA Password</span>
                      <input type="password" value={twofaCurrentPassword} onChange={(e) => setTwofaCurrentPassword(e.target.value)} placeholder="Enter current 2FA password" />
                    </label>
                    {twofaAction === "change" && (
                      <>
                        <label className="field">
                          <span>New 2FA Password</span>
                          <input type="password" value={twofaNewPassword} onChange={(e) => setTwofaNewPassword(e.target.value)} placeholder="Enter new 2FA password" />
                        </label>
                        <label className="field">
                          <span>Confirm New Password</span>
                          <input type="password" value={twofaConfirmPassword} onChange={(e) => setTwofaConfirmPassword(e.target.value)} placeholder="Repeat new 2FA password" />
                        </label>
                      </>
                    )}
                    <label className="field">
                      <span>Password Hint (optional)</span>
                      <input type="text" value={twofaHint} onChange={(e) => setTwofaHint(e.target.value)} placeholder="Shown when logging in" />
                    </label>
                    <div className="profile-actions">
                      <button className="btn primary" type="button" onClick={handle2FA} disabled={twofaLoading}>
                        {twofaLoading ? "Processing…" : twofaAction === "change" ? "Change Password" : "Turn Off 2FA"}
                      </button>
                    </div>
                  </>
                ) : (
                  <>
                    <label className="field">
                      <span>New 2FA Password</span>
                      <input type="password" value={twofaNewPassword} onChange={(e) => setTwofaNewPassword(e.target.value)} placeholder="Choose a 2FA password" />
                    </label>
                    <label className="field">
                      <span>Confirm New Password</span>
                      <input type="password" value={twofaConfirmPassword} onChange={(e) => setTwofaConfirmPassword(e.target.value)} placeholder="Repeat the password" />
                    </label>
                    <label className="field">
                      <span>Password Hint (optional)</span>
                      <input type="text" value={twofaHint} onChange={(e) => setTwofaHint(e.target.value)} placeholder="Shown when logging in" />
                    </label>
                    <div className="profile-actions">
                      <button className="btn primary" type="button" onClick={handle2FA} disabled={twofaLoading}>
                        {twofaLoading ? "Enabling…" : "Enable 2FA"}
                      </button>
                    </div>
                  </>
                )}
              </div>

              <div className="card profile-section">
                <div className="profile-section-head">
                  <h4>Recovery Email</h4>
                  {hasVerifiedEmail && <em className="badge active">verified</em>}
                  {hasUnconfirmedEmail && !hasVerifiedEmail && <em className="badge flood">pending</em>}
                  {!hasVerifiedEmail && !hasUnconfirmedEmail && <em className="badge banned">not set</em>}
                </div>
                <p className="field-hint">
                  {hasVerifiedEmail
                    ? `Recovery email: ${status.email_verified} — can be used to reset your 2FA password.`
                    : hasUnconfirmedEmail
                      ? `Awaiting verification${emailSentTo ? ` (code sent to ${emailSentTo})` : ""}: ${status.email_unconfirmed}.`
                      : "No recovery email set — if you forget your 2FA password you cannot recover this account."}
                </p>

                {!hasVerifiedEmail && !hasUnconfirmedEmail && (
                  <>
                    <label className="field">
                      <span>Email</span>
                      <input type="email" value={emailValue} onChange={(e) => setEmailValue(e.target.value)} placeholder="you@example.com" />
                    </label>
                    <label className="field">
                      <span>Current 2FA Password</span>
                      <input type="password" value={emailPassword} onChange={(e) => setEmailPassword(e.target.value)} placeholder="Enter 2FA password" />
                    </label>
                    <div className="profile-actions">
                      <button className="btn primary" type="button" onClick={() => handleEmail("add")} disabled={emailLoading}>
                        {emailLoading ? "Sending…" : "Add Email"}
                      </button>
                    </div>
                  </>
                )}

                {hasUnconfirmedEmail && !hasVerifiedEmail && (
                  <>
                    <label className="field">
                      <span>Verification Code</span>
                      <input type="text" value={emailCode} onChange={(e) => setEmailCode(e.target.value)} placeholder="Code sent to your email" />
                    </label>
                    <div className="profile-actions">
                      <button className="btn ghost" type="button" onClick={() => handleEmail("resend")} disabled={emailLoading}>
                        Resend Code
                      </button>
                      <button className="btn primary" type="button" onClick={() => handleEmail("verify")} disabled={emailLoading}>
                        {emailLoading ? "Verifying…" : "Verify Email"}
                      </button>
                    </div>
                  </>
                )}

                {hasVerifiedEmail && (
                  <div className="profile-actions">
                    <button className="btn danger" type="button" onClick={() => handleEmail("remove")} disabled={emailLoading}>
                      {emailLoading ? "Removing…" : "Remove Recovery Email"}
                    </button>
                  </div>
                )}
              </div>
            </div>
          )}

          {/* Sessions Tab */}
          {activeTab === "sessions" && (
            <div className="profile-stack">
              <div className="profile-section-head">
                <h4>Active Sessions ({sessions.length})</h4>
                {sessions.some((s) => !s.current) && (
                  <button className="btn danger small" type="button" onClick={() => handleTerminateSession("", true)} disabled={sessionsLoading}>
                    Terminate All Others
                  </button>
                )}
              </div>

              {sessionsLoading ? (
                <div className="empty">Loading sessions…</div>
              ) : sessions.length === 0 ? (
                <div className="empty">No active sessions found</div>
              ) : (
                <div className="sessions-list">
                  {sessions.map((session, i) => (
                    <div key={session.hash || i} className={`session-row ${session.current ? "current" : ""}`}>
                      <div className="session-info">
                        <span className="session-device">
                          {session.current ? "This device" : session.device || "Unknown device"}
                          {session.current && <em className="badge active">current</em>}
                        </span>
                        <span className="session-platform">
                          {[session.platform, session.system_version].filter(Boolean).join(" · ")}
                          {session.app ? ` — ${session.app}${session.app_version ? ` ${session.app_version}` : ""}` : ""}
                        </span>
                        <span className="session-meta">{[session.ip, session.country].filter(Boolean).join(" · ") || "—"}</span>
                        <span className="session-date">
                          {session.current ? "Active now" : `Last active ${fmtDate(session.date_active)}`}
                        </span>
                      </div>
                      {!session.current && (
                        <button
                          className="btn danger small"
                          type="button"
                          onClick={() => handleTerminateSession(session.hash)}
                          disabled={sessionsLoading}
                        >
                          Terminate
                        </button>
                      )}
                    </div>
                  ))}
                </div>
              )}
            </div>
          )}

          {/* Privacy Tab */}
          {activeTab === "privacy" && (
            <div className="card profile-section">
              <div className="profile-section-head">
                <h4>Privacy</h4>
                {privacyLoading && <small className="field-hint">Loading…</small>}
              </div>
              <p className="field-hint">Who can see this information and contact you. Changes apply to the account immediately.</p>
              {PRIVACY_ROWS.map(([key, label]) => (
                <div className="privacy-row" key={key}>
                  <span>{label}</span>
                  <select
                    className="bare privacy-select"
                    value={privacy[key] || "custom"}
                    onChange={(e) => setPrivacy((prev) => ({ ...prev, [key]: e.target.value }))}
                    disabled={privacyLoading}
                  >
                    <option value="everyone">Everyone</option>
                    <option value="contacts">My contacts</option>
                    <option value="nobody">Nobody</option>
                    <option value="custom">Custom (list-based)</option>
                  </select>
                </div>
              ))}
              <div className="profile-actions">
                <button className="btn primary" type="button" onClick={handleSavePrivacy} disabled={privacySaving || privacyLoading}>
                  {privacySaving ? "Saving…" : "Save Privacy"}
                </button>
              </div>
            </div>
          )}
        </div>
      </div>
    </div>
  );
}

export default function App() {
  const initialTab = TAB_MAP[readParam("tab")] || "overview";
  const [nav, setNav] = useState(initialTab);
  const [railOpen, setRailOpen] = useState(false);
  const [sidebarOn, setSidebarOn] = useState(() => localStorage.getItem("tg_sidebar") !== "hidden");
  const [accounts, setAccounts] = useState([]);
  const [phone, setPhone] = useState(readParam("phone"));
  const [profile, setProfile] = useState(null);
  const [status, setStatus] = useState("ready");
  const [backendError, setBackendError] = useState("");
  const [sessionError, setSessionError] = useState("");
  const [dialogs, setDialogs] = useState([]);
  const [loadingDialogs, setLoadingDialogs] = useState(false);
  const [filter, setFilter] = useState(readParam("filter") || "all");
  const [query, setQuery] = useState("");
  const [listQuery, setListQuery] = useState("");
  const [chatQuery, setChatQuery] = useState("");
  const [chat, setChat] = useState(null);
  const [messages, setMessages] = useState([]);
  const [loadingMessages, setLoadingMessages] = useState(false);
  const [historyBar, setHistoryBar] = useState({ active: false, loaded: 0 });
  const [memberBar, setMemberBar] = useState({ active: false, loaded: 0, total: 0 });
  const [mediaBar, setMediaBar] = useState({ active: false, loaded: 0 });
  const [info, setInfo] = useState(null);
  const [members, setMembers] = useState([]);
  const [membersLoading, setMembersLoading] = useState(false);
  const [membersTruncated, setMembersTruncated] = useState(false);
  const [infoOpen, setInfoOpen] = useState(false);
  const [infoTab, setInfoTab] = useState("info");
  const [mediaItems, setMediaItems] = useState([]);
  const [mediaMore, setMediaMore] = useState({ next: 0, hasMore: false });
  const [draft, setDraft] = useState("");
  const [reply, setReply] = useState(null);
  const [verifyUrl, setVerifyUrl] = useState("");
  const [editId, setEditId] = useState(null);
  const [toasts, setToasts] = useState([]);
  const [modal, setModal] = useState(null);
  const [profileOverlay, setProfileOverlay] = useState(null);
  const [contacts, setContacts] = useState([]);
  const [contactsLoading, setContactsLoading] = useState(false);
  const [contactsError, setContactsError] = useState("");
  const [contactQ, setContactQ] = useState("");
  const [searchHits, setSearchHits] = useState([]);
  const [emojiOpen, setEmojiOpen] = useState(false);
  const [busy, setBusy] = useState(false);
  const [busyPhone, setBusyPhone] = useState("");
  const [templates, setTemplates] = useState(loadTemplates);
  const [templateDraft, setTemplateDraft] = useState("");
  const [ops, setOps] = useState({ op: "send_pv", bulk: false, target: "", message: "", link: "", reaction: "👍", option: "1", limit: "5", result: "" });
  const [keywords, setKeywords] = useState([]);
  const [ignored, setIgnored] = useState([]);
  const [keywordDraft, setKeywordDraft] = useState("");
  const [ignoreDraft, setIgnoreDraft] = useState("");
  const [panelStats, setPanelStats] = useState({});
  const [groups, setGroups] = useState([]);
  const [groupsLoading, setGroupsLoading] = useState(false);
  const [health, setHealth] = useState({});
  const [analytics, setAnalytics] = useState({});
  const [logs, setLogs] = useState("");
  const [massTarget, setMassTarget] = useState("");
  const [job, setJob] = useState(null);
  const [suite, setSuite] = useState(null);
  const [login, setLogin] = useState({ phone: "", code: "", password: "", stage: "" });
  const [accountTools, setAccountTools] = useState({ detailsPhone: "", logoutPhone: "" });
  const [extractForm, setExtractForm] = useState({ target: "", mode: "all", scrapePhone: "", contactPhone: "", contacts: [] });
  const [campaignForm, setCampaignForm] = useState({ addTarget: "", workers: "", directfall: false, voiceTarget: "", voiceCount: "", dmText: "", dmLimit: "50", dmAll: true, dmGroup: "", floodTarget: "" });
  const [otpState, setOtpState] = useState({ phone: "", result: "", duration: "30", module: "", moduleAction: "decodo" });
  const [lookupQ, setLookupQ] = useState("");
  const [lookupHit, setLookupHit] = useState(null);
  const [freeProxy, setFreeProxy] = useState(null);
  const [dmReport, setDmReport] = useState("");
  const [activity, setActivity] = useState([]);
  const [jobs, setJobs] = useState([]);
  const [logsLoading, setLogsLoading] = useState(false);
  const [liveProfile, setLiveProfile] = useState(null);
  const [deleteTarget, setDeleteTarget] = useState(null);
  const [deleteEveryone, setDeleteEveryone] = useState(false);
  const [forwardId, setForwardId] = useState(null);
  const [fwdQ, setFwdQ] = useState("");
  const [viewer, setViewer] = useState(null);
  const [busyBanner, setBusyBanner] = useState("");
  const [connState, setConnState] = useState("");
  const [selectedIds, setSelectedIds] = useState([]);
  const [ctxMenu, setCtxMenu] = useState(null);
  const [serverHits, setServerHits] = useState([]);
  const [hitIndex, setHitIndex] = useState(0);
  const [dropOn, setDropOn] = useState(false);
  const [unreadMarker, setUnreadMarker] = useState(null);
  const [notifyOn, setNotifyOn] = useState(() => localStorage.getItem("tg_notify") === "1");
  const [sendEnter, setSendEnter] = useState(() => localStorage.getItem("tg_send_enter") !== "0");
  const [time12h, setTime12h] = useState(() => localStorage.getItem("tg_time_12h") === "1");
  const [sessions, setSessions] = useState([]);

  const gen = useRef(0);
  const inboxPhone = useRef("");
  const contactsPhone = useRef("");
  const openChatRef = useRef(async () => {});
  const threadRef = useRef(null);
  const composerRef = useRef(null);
  const chatLoad = useRef(0);
  const memberLoad = useRef(0);
  const mediaLoad = useRef(0);
  const mediaItemsRef = useRef([]);
  const mediaMoreRef = useRef({ next: 0, hasMore: false });
  const historyCursor = useRef({ offsetId: 0, more: false, busy: false, loaded: 0 });
  const stickBottom = useRef(true);
  const typingAt = useRef(0);
  const readTimer = useRef(null);
  const lastPhone = useRef("");

  const toast = useCallback((message, type = "info") => {
    const id = Date.now() + Math.random();
    setToasts((items) => [...items.slice(-3), { id, message, type }]);
    setTimeout(() => setToasts((items) => items.filter((item) => item.id !== id)), 3200);
  }, []);

  const toggleSidebar = () => {
    setSidebarOn((on) => {
      const next = !on;
      localStorage.setItem("tg_sidebar", next ? "shown" : "hidden");
      setRailOpen(next);
      return next;
    });
  };

  const go = useCallback((tab) => {
    const next = TAB_MAP[tab] || "overview";
    setNav(next);
    setRailOpen(false);
    setModal(null);
    writeParams({ tab: next });
  }, []);

  const loadAccounts = useCallback(async () => {
    const res = await api.getAccounts();
    if (res.status === "error") {
      setBackendError(failReason(res));
      return [];
    }
    const list = res.accounts || [];
    setAccounts(list);
    setBackendError("");
    return list;
  }, []);

  const loadSuite = useCallback(async () => {
    const res = await api.getSuite();
    if (isOk(res)) setSuite(res);
    return res;
  }, []);

  useEffect(() => {
    if (nav !== "monitoring" || !suite?.live_on) return undefined;
    const timer = setInterval(() => { loadSuite(); }, 5000);
    return () => clearInterval(timer);
  }, [nav, suite?.live_on, loadSuite]);

  useEffect(() => {
    if (nav !== "monitoring") return undefined;
    const status = freeProxy?.progress?.status || suite?.proxy?.free?.progress?.status;
    if (!["scraping", "testing", "saving"].includes(status)) return undefined;
    let stop = false;
    const pull = async () => {
      const res = await api.freeProxyProgress();
      if (!stop && isOk(res)) setFreeProxy(res);
    };
    const timer = setInterval(pull, 1500);
    return () => { stop = true; clearInterval(timer); };
  }, [nav, freeProxy?.progress?.status, suite?.proxy?.free?.progress?.status]);

  const trackJob = useCallback(async (res, fallback) => {
    toast(resultText(res, fallback), isOk(res) ? "success" : "error");
    if (isOk(res) && res.operation_id) {
      setJob({ id: res.operation_id, state: res.state || "running", type: res.type, target: res.target });
      const done = await waitForOperation(res.operation_id);
      if (done) setJob((prev) => ({ ...(prev || {}), ...done, id: res.operation_id }));
      if (done?.state === "completed") toast(`${res.type || fallback} finished`, "success");
      else if (done?.state === "failed" || done?.state === "cancelled") toast(failReason(done, `${res.type || fallback} ended`), "error");
    }
    loadSuite();
    loadAccounts();
    return res;
  }, [loadAccounts, loadSuite, toast]);

  const runSuite = useCallback(async (fn, fallback) => {
    setBusy(true);
    const res = await fn();
    setBusy(false);
    return trackJob(res, fallback);
  }, [trackJob]);

  const loadPanel = useCallback(async () => {
    setGroupsLoading(true);
    const [statsRes, groupRes, keywordRes, ignoredRes, suiteRes] = await Promise.all([
      api.getStats(),
      api.getGroups(),
      api.getKeywords(),
      api.getIgnoredUsers(),
      api.getSuite(),
    ]);
    setGroupsLoading(false);
    if (isOk(statsRes)) setPanelStats(statsRes);
    if (isOk(groupRes)) setGroups(flattenGroups(groupRes.groups));
    if (isOk(keywordRes)) setKeywords(Array.isArray(keywordRes.keywords) ? keywordRes.keywords : []);
    if (isOk(ignoredRes)) setIgnored(Array.isArray(ignoredRes.ignored_users) ? ignoredRes.ignored_users : []);
    if (isOk(suiteRes)) setSuite(suiteRes);
  }, []);

  const refreshMonitor = useCallback(async (nextPhone) => {
    if (!nextPhone) return;
    const [healthRes, analyticsRes, logRes] = await Promise.all([
      api.getSessionHealth(nextPhone),
      api.getAnalytics(nextPhone),
      api.getAutomationLogs(),
    ]);
    if (isOk(healthRes)) setHealth(healthRes);
    if (isOk(analyticsRes)) setAnalytics(analyticsRes);
    if (logRes.status === "success") setLogs((logRes.logs || []).join("\n"));
  }, []);

  useEffect(() => {
    let cancel = false;
    (async () => {
      const list = await loadAccounts();
      if (cancel) return;
      setPhone((current) => {
        const next = current || pickAccount(list);
        if (next) {
          sessionStorage.setItem("tg_selected_phone", next);
          const account = list.find((item) => item.phone === next);
          if (account) {
            setProfile({
              full_name: account.first_name,
              username: account.username,
              phone: account.phone,
              dc_id: account.dc_id,
            });
          }
        }
        return next;
      });
      loadPanel();
    })();
    return () => { cancel = true; };
  }, [loadAccounts, loadPanel]);

  const pullOlder = useCallback(async (forPhone, chatId, token) => {
    const cursor = historyCursor.current;
    if (!cursor.more || cursor.busy || !cursor.offsetId) return;
    cursor.busy = true;
    setHistoryBar({ active: true, loaded: cursor.loaded });
    const el = threadRef.current;
    const anchor = el?.firstElementChild;
    const anchorTop = anchor?.getBoundingClientRect().top || 0;
    const prevHeight = el?.scrollHeight || 0;
    const prevTop = el?.scrollTop || 0;
    const res = await api.getChatHistory(forPhone, chatId, { limit: 40, offsetId: cursor.offsetId });
    cursor.busy = false;
    if (token !== chatLoad.current) return;
    if (res.status !== "success") {
      cursor.more = false;
      setHistoryBar({ active: false, loaded: cursor.loaded });
      return;
    }
    const batch = res.messages || [];
    cursor.offsetId = res.next_offset_id || 0;
    cursor.more = Boolean(res.has_more) && batch.length > 0;
    cursor.loaded += batch.length;
    setHistoryBar({ active: false, loaded: cursor.loaded });
    if (!batch.length) return;
    setMessages((prev) => mergeMessages(prev, batch));
    requestAnimationFrame(() => {
      const node = threadRef.current;
      if (!node || stickBottom.current) return;
      const nextAnchor = node.firstElementChild;
      if (nextAnchor && anchorTop) node.scrollTop += nextAnchor.getBoundingClientRect().top - anchorTop;
      else node.scrollTop = node.scrollHeight - prevHeight + prevTop;
    });
  }, []);

  const openChat = useCallback(async (item, forPhone = phone, aroundId = 0) => {
    if (!forPhone || !item?.id) return;
    if (chat?.id) abortChatRequests(`${forPhone}:${chat.id}`);
    const token = ++chatLoad.current;
    mediaLoad.current += 1;
    stickBottom.current = !aroundId;
    historyCursor.current = { offsetId: 0, more: false, busy: false, loaded: 0 };
    writeParams({ chat: item.id, tab: "inbox", title: "" });
    setNav("inbox");
    setChat(item);
    setInfo({ title: item.title, type: item.type });
    setMembers([]);
    setMembersLoading(false);
    setMembersTruncated(false);
    setMemberBar({ active: false, loaded: 0, total: 0 });
    setMediaBar({ active: false, loaded: 0 });
    setInfoTab("info");
    setMediaItems([]);
    mediaItemsRef.current = [];
    mediaMoreRef.current = { next: 0, hasMore: false };
    setMediaMore(mediaMoreRef.current);
    setDraft(sessionStorage.getItem(`draft_${item.id}`) || "");
    setReply(null);
    setEditId(null);
    setChatQuery("");
    setSelectedIds([]);
    setServerHits([]);
    const cached = getAccountCache(forPhone)?.messagesByChat?.[String(item.id)];
    if (cached?.length) {
      setMessages(cached);
      setLoadingMessages(false);
    } else {
      setMessages([]);
      setLoadingMessages(true);
    }
    setUnreadMarker(item.unread_count > 0 ? item.unread_count : null);
    setHistoryBar({ active: true, loaded: cached?.length || 0 });
    const hist = await api.getChatHistory(forPhone, item.id, { limit: 40, offsetId: 0, around: aroundId || 0 });
    if (token !== chatLoad.current) return;
    const list = hist.status === "success" ? hist.messages || [] : [];
    setMessages(list);
    setLoadingMessages(false);
    patchChatMessages(forPhone, item.id, list);
    historyCursor.current = {
      offsetId: hist.next_offset_id || 0,
      more: Boolean(hist.has_more),
      busy: false,
      loaded: list.length,
    };
    setHistoryBar({ active: false, loaded: list.length });
    if (hist.status !== "success") {
      if (hist.http_status === 409) setBusyBanner(failReason(hist, "Account busy with another module"));
      toast(failReason(hist, "Could not load messages"), "error");
    }
    const infoRes = await api.getChatInfo(forPhone, item.id);
    if (token !== chatLoad.current) return;
    if (infoRes.status === "success") {
      const payload = infoRes.info || {};
      setInfo({ ...item, ...payload, ...infoRes, title: payload.title || infoRes.title || item.title });
    }
    if (token === chatLoad.current && historyCursor.current.more) {
      await pullOlder(forPhone, item.id, token);
    }
  }, [phone, toast, pullOlder, chat?.id]);
  openChatRef.current = openChat;

  const loadInbox = useCallback(async (nextPhone, force = false) => {
    if (!nextPhone) return;
    if (!force && inboxPhone.current === nextPhone) return;
    inboxPhone.current = nextPhone;
    const my = ++gen.current;
    setStatus("connecting");
    setSessionError("");
    setBusyBanner("");
    await hydrateAccountCache(nextPhone);
    const cached = getAccountCache(nextPhone);
    if (cached?.dialogs?.length) {
      setDialogs(cached.dialogs);
      setLoadingDialogs(false);
    } else {
      setLoadingDialogs(true);
      setDialogs([]);
    }
    const dialogRes = await api.getDialogs(nextPhone, { limit: 100, offset: 0 });
    if (my !== gen.current) return;
    setLoadingDialogs(false);
    if (dialogRes.status === "success") {
      let list = dialogRes.dialogs || [];
      setDialogs(list);
      setStatus("connected");
      setAccountCache(nextPhone, { dialogs: list, unread: list.reduce((n, d) => n + (d.unread_count || 0), 0) });
      const urlChat = readParam("chat");
      const findChat = (rows) => (urlChat ? rows.find((item) => String(item.id) === String(urlChat)) : null);
      let openedChat = false;
      const firstMatch = findChat(list);
      if (firstMatch) {
        openedChat = true;
        openChatRef.current(firstMatch, nextPhone);
      }
      if (dialogRes.has_more || list.length >= 100) {
        const more = await api.getDialogs(nextPhone, { limit: 400, offset: 100 });
        if (my !== gen.current) return;
        if (more.status === "success") {
          const seen = new Set(list.map((d) => String(d.id)));
          const extra = (more.dialogs || []).filter((d) => !seen.has(String(d.id)));
          list = [...list, ...extra];
          setDialogs(list);
          setAccountCache(nextPhone, { dialogs: list, unread: list.reduce((n, d) => n + (d.unread_count || 0), 0) });
          const laterMatch = !openedChat ? findChat(list) : null;
          if (laterMatch) {
            openedChat = true;
            openChatRef.current(laterMatch, nextPhone);
          }
        }
      }
      if (urlChat && !openedChat) {
        // A deep link can point at a chat that is not in the first page of the
        // dialog list (old or archived groups).  Open it directly by id; the
        // chat-history/chat-info endpoints resolve the peer themselves.
        const parsed = /^-?\d+$/.test(String(urlChat)) ? Number(urlChat) : String(urlChat);
        const stub = {
          id: parsed,
          title: readParam("title") || "",
          type: "group",
          last_message: "",
          last_date: 0,
          unread_count: 0,
          username: "",
        };
        setDialogs((prev) => [stub, ...prev.filter((d) => String(d.id) !== String(parsed))]);
        openChatRef.current(stub, nextPhone);
      }
      return;
    }
    if (dialogRes.http_status === 409) setBusyBanner(failReason(dialogRes, "Account busy with another module"));
    setStatus("offline");
    const reason = failReason(dialogRes, "");
    setSessionError(
      !reason || reason === "Operation failed"
        ? "This account is in the catalog, but its Telegram session did not connect. Choose another account, or retry."
        : reason
    );
  }, []);

  useEffect(() => {
    if (nav !== "inbox" || !phone) return;
    loadInbox(phone);
  }, [nav, phone, loadInbox]);

  const loadAllMembers = useCallback(async (forPhone, chatId, token) => {
    setMembersLoading(true);
    setMemberBar({ active: true, loaded: 0, total: 0 });
    const acc = [];
    const seen = new Set();
    let offset = 0;
    let total = 0;
    while (token === memberLoad.current) {
      const res = await api.getChatMembers(forPhone, chatId, { limit: 100, offset });
      if (token !== memberLoad.current) return;
      if (res.status !== "success") {
        toast(failReason(res, "Could not load members"), "error");
        break;
      }
      const page = res.members || [];
      total = res.total || total;
      let fresh = 0;
      page.forEach((member) => {
        const key = String(member.id);
        if (seen.has(key)) return;
        seen.add(key);
        acc.push(member);
        fresh += 1;
      });
      setMembers(acc.slice());
      setMemberBar({ active: true, loaded: acc.length, total });
      if (!page.length || fresh === 0 || (total > 0 && offset + page.length >= total)) break;
      offset += page.length;
    }
    if (token === memberLoad.current) {
      setMembersLoading(false);
      setMembersTruncated(Boolean(total && acc.length < total));
      setMemberBar({ active: false, loaded: acc.length, total });
    }
  }, [toast]);

  useEffect(() => {
    if (!infoOpen || !phone || !chat?.id) return undefined;
    const kind = dialogType(chat.type || "");
    if (kind !== "group" && kind !== "channel") return undefined;
    const token = ++memberLoad.current;
    setMembers([]);
    loadAllMembers(phone, chat.id, token);
    return () => {
      memberLoad.current += 1;
      setMembersLoading(false);
      setMemberBar((bar) => ({ ...bar, active: false }));
    };
  }, [infoOpen, phone, chat?.id, chat?.type, loadAllMembers]);

  const fetchContacts = useCallback(async (nextPhone) => {
    if (!nextPhone) return;
    setContactsLoading(true);
    setContactsError("");
    const res = await api.getContacts(nextPhone);
    setContactsLoading(false);
    if (res.status === "success") setContacts(res.contacts || []);
    else {
      setContacts([]);
      setContactsError(failReason(res));
    }
  }, []);

  useEffect(() => {
    if (nav !== "extraction" || !phone) return;
    if (contactsPhone.current === phone) return;
    contactsPhone.current = phone;
    fetchContacts(phone);
  }, [nav, phone, fetchContacts]);

  useEffect(() => {
    if (nav === "groups" || nav === "campaigns" || nav === "overview") loadPanel();
  }, [nav, loadPanel]);

  useEffect(() => {
    if (nav !== "monitor" || !phone) return undefined;
    refreshMonitor(phone);
    const timer = setInterval(() => refreshMonitor(phone), 5000);
    return () => clearInterval(timer);
  }, [nav, phone, refreshMonitor]);

  useEffect(() => {
    if (nav !== "logs") return undefined;
    let stop = false;
    const pull = async () => {
      setLogsLoading(true);
      const res = await api.getActivity();
      if (stop) return;
      setLogsLoading(false);
      if (!isOk(res)) return;
      setActivity(Array.isArray(res.events) ? res.events : []);
      setJobs(Array.isArray(res.operations) ? res.operations : []);
    };
    pull();
    const timer = setInterval(pull, 2500);
    return () => { stop = true; clearInterval(timer); };
  }, [nav]);

  useEffect(() => {
    if (!job?.id || job.state === "completed" || job.state === "failed" || job.state === "cancelled") return undefined;
    const timer = setInterval(async () => {
      const res = await api.getOperationStatus(job.id);
      if (res.status === "error") {
        setJob((current) => ({ ...current, state: "failed", error: failReason(res) }));
        return;
      }
      setJob((current) => ({ id: job.id, ...res }));
    }, 3000);
    return () => clearInterval(timer);
  }, [job?.id, job?.state]);

  useEffect(() => {
    if (nav !== "inbox" || !phone || status !== "connected") return undefined;
    const timer = setInterval(async () => {
      const res = await api.ping(phone);
      if (res.status === "success") setStatus(res.connected ? "connected" : "offline");
    }, 30000);
    return () => clearInterval(timer);
  }, [nav, phone, status]);

  useEffect(() => {
    const el = threadRef.current;
    if (el && stickBottom.current) el.scrollTop = el.scrollHeight;
  }, [messages]);

  useEffect(() => {
    const onKey = (event) => {
      if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "k") {
        event.preventDefault();
        document.getElementById("globalSearch")?.focus();
      }
      if (event.key === "Escape") {
        setModal(null);
        setEmojiOpen(false);
        setViewer(null);
        setRailOpen(false);
        setCtxMenu(null);
        setSelectedIds([]);
        setInfoOpen(false);
        setProfileOverlay(null);
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const selected = accounts.find((account) => account.phone === phone) || null;
  const activeCount = accounts.filter((account) => String(account.status || "").toLowerCase() === "active").length;

  const visibleDialogs = useMemo(() => {
    const q = listQuery.toLowerCase();
    return dialogs.filter((item) => {
      if (!matchesFilter(item, filter)) return false;
      if (!q) return true;
      return (item.title || "").toLowerCase().includes(q) || (item.last_message || "").toLowerCase().includes(q);
    });
  }, [dialogs, filter, listQuery]);

  const counts = useMemo(() => ({
    all: dialogs.length,
    unread: dialogs.filter((item) => (item.unread_count || 0) > 0).length,
    groups: dialogs.filter((item) => matchesFilter(item, "groups")).length,
    personal: dialogs.filter((item) => matchesFilter(item, "personal")).length,
    channels: dialogs.filter((item) => matchesFilter(item, "channels")).length,
    bots: dialogs.filter((item) => matchesFilter(item, "bots")).length,
    archive: dialogs.filter((item) => matchesFilter(item, "archive")).length,
  }), [dialogs]);

  const lastMsgId = messages.length ? messages[messages.length - 1].id : 0;
  useEventStream(phone, {
    chatId: chat?.id || "",
    minId: lastMsgId,
    enabled: nav === "inbox" && Boolean(phone) && status === "connected",
    onEvent: (ev) => {
      if (ev.type === "busy") setBusyBanner(ev.reason || "Account busy with another module");
      if (ev.type === "flood") setBusyBanner(ev.reason || "Flood wait");
      if (ev.type === "broken") setConnState("broken");
      if (ev.type === "message.new" && ev.messages?.length) {
        setConnState("updating");
        setMessages((prev) => mergeMessages(prev, ev.messages));
        setTimeout(() => setConnState(""), 400);
      }
      if (ev.type === "dialogs.partial" && ev.dialogs?.length) {
        setDialogs((prev) => {
          const byId = new Map(prev.map((d) => [String(d.id), d]));
          ev.dialogs.forEach((row) => {
            const cur = byId.get(String(row.id));
            byId.set(String(row.id), cur ? { ...cur, ...row } : row);
          });
          return [...byId.values()].sort((a, b) => (b.last_date || 0) - (a.last_date || 0));
        });
      }
    },
  });

  useEffect(() => {
    const n = dialogs.reduce((sum, item) => sum + (item.unread_count || 0), 0);
    const next = n ? `(${n}) TG Gateway` : "TG Gateway — Multi-account Control Center";
    if (document.title !== next) document.title = next;
  }, [dialogs]);

  useEffect(() => {
    if (!phone || !chat?.id || !messages.length || nav !== "inbox") return undefined;
    if (readTimer.current) clearTimeout(readTimer.current);
    readTimer.current = setTimeout(() => {
      const maxId = messages[messages.length - 1]?.id;
      if (!maxId || String(maxId).startsWith("tmp_")) return;
      api.markRead(phone, chat.id, maxId);
      setDialogs((prev) => prev.map((item) => String(item.id) === String(chat.id) ? { ...item, unread_count: 0 } : item));
    }, 500);
    return () => { if (readTimer.current) clearTimeout(readTimer.current); };
  }, [phone, chat?.id, lastMsgId, nav, messages]);

  useEffect(() => {
    const onKey = (event) => {
      if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "f" && nav === "inbox" && chat) {
        event.preventDefault();
        document.querySelector(".chat-find")?.focus();
      }
      if (event.altKey && (event.key === "ArrowDown" || event.key === "ArrowUp") && visibleDialogs.length) {
        event.preventDefault();
        const idx = Math.max(0, visibleDialogs.findIndex((item) => String(item.id) === String(chat?.id)));
        const next = event.key === "ArrowDown"
          ? visibleDialogs[Math.min(idx + 1, visibleDialogs.length - 1)]
          : visibleDialogs[Math.max(idx - 1, 0)];
        if (next) openChatRef.current(next, phone);
      }
      if ((event.ctrlKey || event.metaKey) && event.key >= "1" && event.key <= "8") {
        const pick = accounts[Number(event.key) - 1];
        if (pick?.phone) {
          event.preventDefault();
          selectAccount(pick.phone);
        }
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, [nav, chat, visibleDialogs, accounts, phone]);

  const humanCheck = useMemo(() => {
    let verifyAt = -1;
    for (let i = messages.length - 1; i >= 0; i -= 1) {
      const item = messages[i];
      if (item?.outgoing || item?.is_self) continue;
      if (!/verify you are a human/i.test(item?.text || "")) return false;
      verifyAt = i;
      break;
    }
    if (verifyAt < 0) return false;
    const answered = messages.slice(verifyAt + 1).some((item) => (
      (item?.outgoing || item?.is_self) && /^done$/i.test(String(item?.text || "").trim())
    ));
    return !answered;
  }, [messages]);

  const verifyLink = useMemo(() => {
    if (!humanCheck) return "";
    if (verifyUrl) return verifyUrl;
    for (let i = messages.length - 1; i >= 0; i -= 1) {
      const item = messages[i];
      if (item?.outgoing || item?.is_self) continue;
      const candidates = [
        ...(item?.links || []).map((link) => link.url),
        ...(item?.buttons || []).flat().map((btn) => btn.url),
        item?.media?.url,
      ];
      const page = candidates.find((url) => telegramPageUrl(url));
      return page || "";
    }
    return "";
  }, [humanCheck, messages, verifyUrl]);

  const replyKeyboard = useMemo(() => {
    for (let i = messages.length - 1; i >= 0; i -= 1) {
      const item = messages[i];
      if (item?.markup === "hide") return [];
      if (item?.markup === "reply" && item.buttons?.length) return item.buttons;
    }
    return [];
  }, [messages]);

  const visibleMessages = useMemo(() => {
    const list = messages.map(normalizeMessage);
    const q = chatQuery.toLowerCase();
    if (!q) return list;
    return list.filter((item) => (item.text || "").toLowerCase().includes(q));
  }, [messages, chatQuery]);

  const selectAccount = async (nextPhone) => {
    if (!nextPhone || nextPhone === phone) {
      if (nextPhone) go("inbox");
      return;
    }
    const prev = phone;
    if (prev) {
      abortChatRequests(`${prev}:${chat?.id || ""}`);
      setAccountCache(prev, {
        dialogs,
        unread: dialogs.reduce((n, d) => n + (d.unread_count || 0), 0),
        messagesByChat: chat ? { [String(chat.id)]: messages } : {},
      });
    }
    lastPhone.current = prev;
    inboxPhone.current = "";
    contactsPhone.current = "";
    const account = accounts.find((item) => item.phone === nextPhone);
    setPhone(nextPhone);
    sessionStorage.setItem("tg_selected_phone", nextPhone);
    writeParams({ phone: nextPhone, chat: "" });
    const cached = (await hydrateAccountCache(nextPhone)) || getAccountCache(nextPhone);
    setChat(null);
    setMessages([]);
    setDialogs(cached?.dialogs || []);
    setContacts([]);
    setSessionError("");
    setBusyBanner("");
    setStatus(cached?.dialogs?.length ? "connected" : "ready");
    setProfile(account ? {
      full_name: account.first_name,
      username: account.username,
      phone: account.phone,
      dc_id: account.dc_id,
    } : null);
    go("inbox");
    if (prev) api.warmPhone(prev);
  };

  const reloadHistory = async (chatId) => {
    const hist = await api.getChatHistory(phone, chatId, { limit: 30, offsetId: 0 });
    if (hist.status === "success") setMessages((prev) => mergeMessages(prev, hist.messages || []));
  };

  const onThreadScroll = () => {
    const el = threadRef.current;
    if (!el || !chat || !phone) return;
    stickBottom.current = el.scrollHeight - el.scrollTop - el.clientHeight < 80;
    if (el.scrollTop < 48) pullOlder(phone, chat.id, chatLoad.current);
  };

  const send = async (textOverride) => {
    const text = (textOverride ?? draft).trim();
    if (!text || !chat || !phone) return;
    const tempId = `tmp_${Date.now()}`;
    setMessages((items) => [...items, {
      id: tempId,
      text,
      date: Math.floor(Date.now() / 1000),
      outgoing: true,
      reply_to_msg_id: reply?.id,
      reply_to_text: reply?.text,
    }]);
    setDraft("");
    sessionStorage.removeItem(`draft_${chat.id}`);
    const res = await api.sendMessage(phone, chat.id, text, reply?.id, editId);
    setReply(null);
    setEditId(null);
    setEmojiOpen(false);
    if (!isOk(res)) {
      setMessages((items) => items.filter((item) => item.id !== tempId));
      toast(failReason(res, "Failed to send message"), "error");
      return;
    }
    reloadHistory(chat.id);
  };

  const captchaMsgId = useMemo(() => {
    for (let i = messages.length - 1; i >= 0; i -= 1) {
      const item = messages[i];
      if (item?.outgoing || item?.is_self) continue;
      if (/verify you are a human/i.test(item?.text || "")) return item.id;
    }
    return null;
  }, [messages]);

  useEffect(() => {
    if (!humanCheck || !captchaMsgId || !phone || !chat?.id) {
      setVerifyUrl("");
      return undefined;
    }
    let cancel = false;
    api.openCaptcha(phone, chat.id, captchaMsgId).then((res) => {
      if (!cancel && res?.url) setVerifyUrl(res.url);
    }).catch(() => {});
    return () => { cancel = true; };
  }, [humanCheck, captchaMsgId, phone, chat?.id]);

  const pressButton = async (msg, btn, row, col) => {
    if (!btn) return;
    if (btn.kind === "reply" || msg.markup === "reply") {
      send(btn.text);
      return;
    }
    if (!phone || !chat) return;
    const res = await api.clickButton(phone, chat.id, msg.id, row, col);
    if (!isOk(res)) {
      toast(failReason(res, "Could not press the button"), "error");
      return;
    }
    if (res.url) {
      setVerifyUrl(res.url);
      window.open(res.url, "_blank", "noopener");
    }
    if (res.answer) toast(res.answer, res.alert ? "warning" : "info");
    reloadHistory(chat.id);
  };

  const runSearch = async () => {
    const q = query.trim();
    if (!q) return;
    if (!phone) return toast("Select an account first", "warning");
    if (q.includes("t.me") || q.startsWith("@") || /^\+?\d{8,}$/.test(q)) {
      const res = await api.smartRoute(phone, q);
      if (res.status === "success") openChat({ id: res.chat_id, title: res.title || q, type: "private" }, phone);
      else toast(failReason(res), "error");
      return;
    }
    setModal("search");
    const res = await api.globalSearch(phone, q);
    setSearchHits(res.status === "success" ? res.results || [] : []);
    if (res.status !== "success") toast(failReason(res), "error");
  };

  const runTool = async () => {
    const limit = Math.min(100, Math.max(1, Number(ops.limit) || 1));
    if (!ops.bulk && !phone) return toast("Select an account first", "warning");
    if ((ops.op === "reaction" || ops.op === "poll" || ops.op === "comment") && !ops.link.trim()) {
      return toast("Paste a t.me message link", "warning");
    }
    if ((ops.op === "send_pv" || ops.op === "block") && !ops.target.trim()) {
      return toast("Enter a username or link", "warning");
    }
    if ((ops.op === "send_pv" || ops.op === "comment") && !ops.message.trim()) {
      return toast("Enter the text to send", "warning");
    }
    setBusy(true);
    let res;
    if (ops.op === "reaction") res = ops.bulk ? await api.bulkReaction(ops.link.trim(), ops.reaction, limit) : await api.reaction(phone, ops.link.trim(), ops.reaction);
    else if (ops.op === "poll") res = ops.bulk ? await api.bulkPollVote(ops.link.trim(), Number(ops.option) || 1, limit) : await api.pollVote(phone, ops.link.trim(), Number(ops.option) || 1);
    else if (ops.op === "block") res = ops.bulk ? await api.bulkBlock(ops.target.trim(), limit) : await api.blockUser(phone, ops.target.trim());
    else if (ops.op === "comment") res = ops.bulk ? await api.bulkComment(ops.link.trim(), ops.message.trim(), limit) : await api.comment(phone, ops.link.trim(), ops.message.trim());
    else res = ops.bulk ? await api.bulkSendPrivate(ops.target.trim(), ops.message.trim(), limit) : await api.sendPrivate(phone, ops.target.trim(), ops.message.trim());
    setBusy(false);
    const text = resultText(res, "Operation finished");
    setOps((current) => ({ ...current, result: text }));
    toast(text, isOk(res) ? "success" : "error");
  };

  const toggleAccount = async (account) => {
    const enable = String(account.status || "").toLowerCase() !== "active";
    setBusyPhone(account.phone);
    const res = await api.toggleAccount(account.phone, enable);
    setBusyPhone("");
    toast(isOk(res) ? (enable ? "Account enabled" : "Account disabled") : failReason(res), isOk(res) ? "success" : "error");
    if (isOk(res)) loadAccounts();
  };

  const reportAccount = async (account) => {
    setBusyPhone(account.phone);
    const res = await api.checkReportStatus(account.phone);
    setBusyPhone("");
    if (!isOk(res)) toast(failReason(res), "error");
    else toast(res.reported ? "This number looks reported" : (res.message || "No report found"), res.reported ? "warning" : "success");
  };

  const removeAccount = async (account) => {
    if (!window.confirm(`Remove +${account.phone} from the console?`)) return;
    setBusyPhone(account.phone);
    const res = await api.deleteAccount(account.phone);
    setBusyPhone("");
    toast(isOk(res) ? "Account removed" : failReason(res), isOk(res) ? "success" : "error");
    if (!isOk(res)) return;
    if (phone === account.phone) {
      setPhone("");
      setChat(null);
      setDialogs([]);
      sessionStorage.removeItem("tg_selected_phone");
      writeParams({ phone: "", chat: "" });
    }
    loadAccounts();
  };

  const joinTarget = async (target, bulk, limit) => {
    if (!target) return toast("Enter a group or channel", "warning");
    if (!bulk && !phone) return toast("Select an account first", "warning");
    setBusy(true);
    const res = bulk ? await api.bulkJoin(target, limit) : await api.joinChat(phone, target);
    setBusy(false);
    toast(resultText(res, "Join finished"), isOk(res) ? "success" : "error");
  };

  const leaveTarget = async (target, bulk, limit) => {
    if (!target) return toast("Enter a group or channel", "warning");
    if (!bulk && !phone) return toast("Select an account first", "warning");
    setBusy(true);
    const res = bulk ? await api.bulkLeave(target, limit) : await api.leaveChat(phone, target);
    setBusy(false);
    toast(resultText(res, "Leave finished"), isOk(res) ? "success" : "error");
  };

  const logout = () => {
    gen.current += 1;
    inboxPhone.current = "";
    contactsPhone.current = "";
    setPhone("");
    setChat(null);
    setDialogs([]);
    setMessages([]);
    setProfile(null);
    setStatus("ready");
    setSessionError("");
    sessionStorage.removeItem("tg_selected_phone");
    writeParams({ phone: "", chat: "" });
    go("overview");
    toast("Selected account cleared", "info");
  };

  const loadMedia = async (tab, append = false) => {
    setInfoTab(tab);
    if (!phone || !chat) return;
    const kind = { media: "photos", files: "files", links: "links", calls: "calls" }[tab];
    if (!kind) return;
    if (!append) {
      mediaLoad.current += 1;
      mediaItemsRef.current = [];
      setMediaItems([]);
      mediaMoreRef.current = { next: 0, hasMore: false };
      setMediaMore(mediaMoreRef.current);
    }
    const token = mediaLoad.current;
    const offsetId = append ? mediaMoreRef.current.next : 0;
    setMediaBar({ active: true, loaded: append ? mediaItemsRef.current.length : 0 });
    const res = await api.getChatMedia(phone, chat.id, kind, { limit: 30, offsetId });
    if (token !== mediaLoad.current) return;
    if (res.status !== "success") {
      setMediaBar({ active: false, loaded: mediaItemsRef.current.length });
      toast(failReason(res), "error");
      return;
    }
    const seen = new Set();
    const merged = [];
    for (const item of [...(append ? mediaItemsRef.current : []), ...(res.items || [])]) {
      const key = `${item.id}:${item.src || item.url || item.title || ""}`;
      if (!item?.id || seen.has(key)) continue;
      seen.add(key);
      merged.push(item);
    }
    mediaItemsRef.current = merged;
    setMediaItems(merged);
    mediaMoreRef.current = { next: res.next_offset_id || 0, hasMore: Boolean(res.has_more && res.next_offset_id) };
    setMediaMore(mediaMoreRef.current);
    setMediaBar({ active: false, loaded: merged.length });
  };

  const filteredContacts = contacts.filter((contact) => {
    const q = contactQ.toLowerCase();
    if (!q) return true;
    return `${contact.first_name || ""} ${contact.last_name || ""} ${contact.username || ""} ${contact.phone || ""}`.toLowerCase().includes(q);
  });

  const statusLabel = connState === "broken" ? "Broken" : connState === "updating" ? "Updating" : status === "connected" ? "Live" : status === "connecting" ? "Connecting" : status === "offline" ? "Offline" : "Ready";
  const statusClass = connState === "broken" ? "offline" : connState === "updating" ? "connecting" : status;

  const searchInChat = async (dir = 1) => {
    const q = chatQuery.trim();
    if (!q || !phone || !chat) return;
    let hits = serverHits;
    if (!hits.length) {
      const res = await api.getChatHistory(phone, chat.id, { limit: 40, search: q });
      hits = res.status === "success" ? (res.messages || []) : [];
      setServerHits(hits);
      setHitIndex(0);
    }
    if (!hits.length) return toast("No matches in this chat", "info");
    const next = (hitIndex + dir + hits.length) % hits.length;
    setHitIndex(next);
    const target = hits[next];
    if (target?.id) openChat(chat, phone, target.id);
  };

  const onPinMessage = async (item) => {
    if (!phone || !chat) return;
    const res = await api.pinMessage(phone, chat.id, item.id, true);
    toast(isOk(res) ? "Message pinned" : failReason(res), isOk(res) ? "success" : "error");
  };

  const onReact = async (item, emoji) => {
    if (!phone || !chat) return;
    const res = await api.reactMessage(phone, chat.id, item.id, emoji);
    if (!isOk(res)) toast(failReason(res), "error");
  };

  const onVote = async (item, option) => {
    if (!phone || !chat) return;
    const res = await api.pollVoteMessage(phone, chat.id, item.id, option);
    toast(isOk(res) ? "Vote sent" : failReason(res), isOk(res) ? "success" : "error");
    if (isOk(res)) reloadHistory(chat.id);
  };

  const toggleSelect = (item) => {
    const id = String(item.id);
    setSelectedIds((prev) => prev.includes(id) ? prev.filter((x) => x !== id) : [...prev, id]);
  };

  const bulkDelete = async () => {
    if (!phone || !chat || !selectedIds.length) return;
    for (const id of selectedIds) await api.deleteMessage(phone, chat.id, id, false);
    setMessages((items) => items.filter((item) => !selectedIds.includes(String(item.id))));
    setSelectedIds([]);
  };

  const attachFiles = async (files) => {
    if (!phone || !chat || !files?.length) return;
    for (const file of files) {
      const res = await api.uploadFile(phone, chat.id, file, draft);
      if (!isOk(res)) toast(failReason(res, "Upload failed"), "error");
    }
    setDraft("");
    reloadHistory(chat.id);
  };

  return (
    <div className={`app ${chat && nav === "inbox" ? "chat-open" : ""} ${railOpen ? "nav-open" : ""} ${sidebarOn ? "" : "sidebar-hidden"}`}>
      <aside className="sidebar">
        <div className="brand">
          <div className="brand-mark">TG</div>
          <div>
            <strong>Gateway</strong>
            <span>Control center</span>
          </div>
        </div>
        <nav className="side-nav">
          {NAV.map(([id, label]) => (
            <button key={id} type="button" className={`nav-btn ${nav === id ? "active" : ""}`} onClick={() => go(id)}>{label}</button>
          ))}
        </nav>
        <div className="side-foot">
          <div><b>{activeCount}</b> active · {accounts.length} loaded</div>
          <button className="btn small ghost" type="button" style={{ marginTop: 10 }} onClick={logout}>Clear selection</button>
        </div>
      </aside>

      <div className="column">
        <header className="topbar">
          <button
            className="icon-btn menu-btn"
            type="button"
            onClick={() => {
              if (!sidebarOn || window.innerWidth > 860) toggleSidebar();
              else setRailOpen((open) => !open);
            }}
            aria-label={sidebarOn ? "Hide menu" : "Show menu"}
            aria-pressed={sidebarOn}
          >
            <MenuLayout />
          </button>
          <div className="search">
            <SearchGlyph />
            <input
              id="globalSearch"
              value={query}
              placeholder="Search @username or t.me link"
              onChange={(e) => setQuery(e.target.value)}
              onKeyDown={(e) => { if (e.key === "Enter") runSearch(); }}
            />
            <kbd>Ctrl K</kbd>
          </div>
          <div className="top-meta">
            <div className={`status-pill ${statusClass}`}><i /><span>{statusLabel}</span></div>
            <select className="account-select" value={phone} onChange={(e) => selectAccount(e.target.value)} aria-label="Account">
              <option value="">Select account</option>
              {accounts.map((account, i) => {
                const unread = account.phone === phone ? counts.unread : (getAccountCache(account.phone)?.unread || 0);
                return (
                  <option key={account.phone} value={account.phone}>
                    {i + 1}. {(account.first_name || "Account")} · +{account.phone} · {account.status || "pending"}{unread ? ` · ${unread} unread` : ""}
                  </option>
                );
              })}
            </select>
            <button className="icon-btn" type="button" title="Refresh accounts" onClick={() => { loadAccounts(); loadPanel(); loadSuite(); }}>↻</button>
          </div>
        </header>
        {backendError ? <div className="banner">{backendError}</div> : null}
        {busyBanner ? <div className="banner warn">{busyBanner}</div> : null}

        <div className={`stage ${nav === "inbox" ? "locked" : ""}`}>
          {nav === "overview" ? (
            <OverviewPage accounts={accounts} stats={panelStats} account={selected} suite={suite} onNavigate={go} />
          ) : null}
          {nav === "accounts" ? (
            <AccountsPage
              accounts={accounts}
              phone={phone}
              busyPhone={busyPhone}
              liveProfile={liveProfile}
              busy={busy}
              login={login}
              setLogin={setLogin}
              tools={accountTools}
              setTools={setAccountTools}
              suite={suite}
              onUse={selectAccount}
              onToggle={toggleAccount}
              onReport={reportAccount}
              onDelete={removeAccount}
              onLogin={() => runSuite(() => api.loginAccount(login.phone), "OTP sent").then((res) => {
                if (isOk(res)) setLogin((cur) => ({ ...cur, phone: res.phone || cur.phone, stage: res.stage || "otp" }));
              })}
              onVerify={() => runSuite(() => api.verifyAccount(login.phone, login.code), "Verified").then((res) => {
                if (isOk(res)) setLogin((cur) => ({ ...cur, stage: res.stage === "2fa" ? "2fa" : "", code: "", password: "" }));
              })}
              onVerify2FA={() => runSuite(() => api.verify2FA(login.phone, login.password), "Login complete").then((res) => {
                if (isOk(res)) setLogin({ phone: "", code: "", password: "", stage: "" });
              })}
              onReload={() => runSuite(() => api.reloadAccounts(), "Reload finished")}
              onRefreshAccounts={() => runSuite(() => api.refreshAccounts(), "Refresh finished")}
              onClean={() => runSuite(() => api.cleanBanned(), "Cleanup finished")}
              onRestore={() => runSuite(() => api.restoreSpambanned(), "Restore finished")}
              onHealth={() => runSuite(() => api.healthScan(), "Health scan finished")}
              onShuffle={() => runSuite(() => api.shuffleDevices(), "Devices shuffled")}
              lookupQ={lookupQ}
              setLookupQ={setLookupQ}
              lookupHit={lookupHit}
              onLookup={async () => {
                if (!lookupQ.trim()) return toast("Enter a phone or username", "warning");
                setBusy(true);
                const res = await api.lookupAccount(lookupQ.trim());
                setBusy(false);
                if (isOk(res)) setLookupHit(res);
                else { setLookupHit(null); toast(failReason(res), "error"); }
              }}
              onDetails={async () => {
                const targetPhone = accountTools.detailsPhone || phone;
                if (!targetPhone) return toast("Enter a phone", "warning");
                setBusy(true);
                const res = await api.accountDetails(targetPhone);
                setBusy(false);
                if (!isOk(res)) return toast(failReason(res), "error");
                setLiveProfile({
                  full_name: res.account?.first_name || "Account",
                  phone: res.account?.phone,
                  username: res.account?.username,
                  dc_id: res.account?.device_model,
                  restricted: res.account?.status,
                  restriction_details: [res.account?.spam_block, res.account?.device_model, res.account?.system_version, res.account?.session_preview].filter(Boolean).join(" · "),
                });
                toast("Details loaded", "success");
              }}
              onLogoutAccount={async () => {
                const targetPhone = accountTools.logoutPhone || phone;
                if (!targetPhone) return toast("Enter a phone", "warning");
                await runSuite(() => api.logoutAccount(targetPhone), "Logged out");
              }}
              onProfile={async (account) => {
                setProfileOverlay(account);
              }}
            />
          ) : null}
          {nav === "groups" ? (
            <GroupsPage
              phone={phone}
              groups={groups}
              loading={groupsLoading}
              busy={busy}
              onScan={async () => {
                setBusy(true);
                setGroupsLoading(true);
                const res = await api.updateGroups();
                setBusy(false);
                setGroupsLoading(false);
                toast(resultText(res, "Group scan finished"), isOk(res) ? "success" : "error");
                if (isOk(res)) setGroups(flattenGroups(res.groups));
              }}
              onJoin={joinTarget}
              onLeave={leaveTarget}
              onOpen={(group) => openChat({ id: group.id, title: group.title, type: "group" }, phone)}
            />
          ) : null}
          {nav === "extraction" ? (
            <ExtractionPage
              phone={phone}
              suite={suite}
              busy={busy}
              job={job}
              form={extractForm}
              setForm={setExtractForm}
              onScrape={() => runSuite(() => api.scrapeMembers(extractForm.mode, extractForm.target, extractForm.scrapePhone || phone), "Scrape started")}
              onClear={() => runSuite(() => api.clearScraped(), "Scraped pool cleared")}
              onContacts={async () => {
                const targetPhone = extractForm.contactPhone || phone;
                if (!targetPhone) return toast("Enter a phone", "warning");
                setBusy(true);
                const res = await api.contactScrape(targetPhone);
                setBusy(false);
                toast(resultText(res, "Contacts loaded"), isOk(res) ? "success" : "error");
                if (isOk(res)) setExtractForm((cur) => ({ ...cur, contacts: res.contacts || [] }));
              }}
              contacts={contacts}
              contactsLoading={contactsLoading}
              contactsError={contactsError}
              onRefreshContacts={() => { contactsPhone.current = ""; fetchContacts(phone); }}
              onOpenContact={(contact, name) => openChat({ id: contact.id, title: name, type: "private" }, phone)}
            />
          ) : null}
          {nav === "campaigns" ? (
            <CampaignsPage
              suite={suite}
              busy={busy}
              job={job}
              form={campaignForm}
              setForm={setCampaignForm}
              dmReport={dmReport}
              onAdd={() => runSuite(() => api.addMembers(campaignForm.addTarget, Number(campaignForm.workers) || null, campaignForm.directfall), "Adder started")}
              onHaltAdd={() => runSuite(() => api.haltAdder(), "Adder halted")}
              onFlood={() => runSuite(() => api.floodCheck(campaignForm.floodTarget), "Floodcheck started")}
              onDm={() => {
                const group = String(campaignForm.dmGroup || "").trim();
                const individual = group.startsWith("@") || /^\+?\d{8,}$/.test(group);
                return runSuite(() => api.sendDms({
                  message: campaignForm.dmText,
                  limit: Number(campaignForm.dmLimit) || 50,
                  all_groups: Boolean(campaignForm.dmAll) && !individual,
                  group: campaignForm.dmAll || individual ? "" : group,
                  target: individual ? group : "",
                }), "DM campaign started");
              }}
              onHaltDm={() => runSuite(() => api.haltDm(), "DM campaign halted")}
              onDmStatus={async () => {
                setBusy(true);
                const res = await api.dmStatus();
                setBusy(false);
                setDmReport(isOk(res) ? (res.report || res.message) : failReason(res));
                toast(resultText(res, "DM status"), isOk(res) ? "success" : "error");
              }}
              onVoice={() => runSuite(() => api.runVoicechat(campaignForm.voiceTarget, Number(campaignForm.voiceCount) || null), "Voice cluster started")}
              onHaltVoice={() => runSuite(() => api.haltVoice(), "Voice cluster stopped")}
              operations={{
                phone,
                ops,
                setOps,
                busy,
                onRun: runTool,
                keywords,
                ignored,
                keywordDraft,
                setKeywordDraft,
                ignoreDraft,
                setIgnoreDraft,
                onAddKeyword: async () => {
                  const word = keywordDraft.trim();
                  if (!word) return;
                  const res = await api.addKeyword(word);
                  if (isOk(res)) { setKeywordDraft(""); setKeywords(res.keywords || []); }
                  else toast(failReason(res), "error");
                },
                onRemoveKeyword: async (word) => {
                  const res = await api.removeKeyword(word);
                  if (isOk(res)) setKeywords(res.keywords || []);
                },
                onAddIgnored: async () => {
                  const user = ignoreDraft.trim();
                  if (!user) return;
                  const res = await api.addIgnoredUser(user);
                  if (isOk(res)) { setIgnoreDraft(""); setIgnored(res.ignored_users || []); }
                  else toast(failReason(res), "error");
                },
                onRemoveIgnored: async (user) => {
                  const res = await api.removeIgnoredUser(user);
                  if (isOk(res)) setIgnored(res.ignored_users || []);
                },
              }}
            />
          ) : null}
          {nav === "monitoring" ? (
            <MonitoringPage
              phone={phone}
              busy={busy}
              suite={suite}
              otp={otpState}
              setOtp={setOtpState}
              onRefresh={() => loadSuite()}
              onAuditor={(paused) => runSuite(() => api.setAuditor(paused), paused ? "Auditor paused" : "Auditor resumed")}
              onLive={(enabled) => runSuite(() => api.setLive(enabled), enabled ? "Live monitor on" : "Live monitor off")}
              onScanProxies={() => runSuite(() => api.scanProxies(), "Proxy scan started")}
              freeProxy={freeProxy}
              onRefreshFreeProxies={async () => {
                const res = await api.refreshFreeProxies();
                if (!isOk(res)) return toast(failReason(res), "error");
                setFreeProxy(res);
                toast(res.already_running ? "Free proxy refresh is already running" : "Free proxy refresh started", "info");
              }}
              onUseProxy={(provider) => runSuite(() => api.useProxy(provider), `Proxy set to ${provider}`)}
              onProxyModule={() => {
                if (!otpState.module?.trim()) return toast("Enter a module name", "warning");
                return runSuite(() => api.proxyModule(otpState.module.trim(), otpState.moduleAction || "decodo"), "Proxy override saved");
              }}
              onOtp={async () => {
                const targetPhone = otpState.phone || phone;
                if (!targetPhone) return toast("Enter a phone", "warning");
                setBusy(true);
                const res = await api.getOtp(targetPhone);
                setBusy(false);
                const otp = res.otp || {};
                setOtpState((cur) => ({
                  ...cur,
                  phone: targetPhone,
                  result: isOk(res) ? `${otp.sender || "service"} · ${otp.date_received || otp.timestamp || "logged"} · ${otp.message || "message received"}` : failReason(res),
                }));
                toast(resultText(res, "OTP log"), isOk(res) ? "success" : "error");
              }}
              onWaitOtp={async () => {
                const targetPhone = otpState.phone || phone;
                if (!targetPhone) return toast("Enter a phone", "warning");
                setBusy(true);
                const res = await api.waitOtp(targetPhone, Number(otpState.duration) || 30);
                setBusy(false);
                const otp = res.otp || {};
                setOtpState((cur) => ({
                  ...cur,
                  phone: targetPhone,
                  result: isOk(res) ? `New log from ${otp.sender || "service"} · ${otp.date_received || otp.timestamp || ""}` : failReason(res),
                }));
                toast(resultText(res, "OTP wait"), isOk(res) ? "success" : "error");
              }}
            />
          ) : null}
          {nav === "logs" ? <LogsPage events={activity} jobs={jobs} loading={logsLoading} /> : null}
          {nav === "settings" ? (
            <SettingsPage
              templates={templates}
              draft={templateDraft}
              setDraft={setTemplateDraft}
              accounts={accounts.length}
              phone={phone}
              sendEnter={sendEnter}
              time12h={time12h}
              notifyOn={notifyOn}
              sessions={sessions}
              onSendEnter={(on) => { setSendEnter(on); localStorage.setItem("tg_send_enter", on ? "1" : "0"); }}
              onTime12h={(on) => { setTime12h(on); localStorage.setItem("tg_time_12h", on ? "1" : "0"); }}
              onNotify={async (on) => {
                setNotifyOn(on);
                localStorage.setItem("tg_notify", on ? "1" : "0");
                if (on && window.Notification && Notification.permission === "default") await Notification.requestPermission();
              }}
              onClearCache={() => { clearMediaCache(); toast("Media cache cleared", "success"); }}
              onLoadSessions={async () => {
                if (!phone) return toast("Select an account first", "warning");
                const res = await api.getSessions(phone);
                if (isOk(res)) setSessions(res.sessions || []);
                else toast(failReason(res), "error");
              }}
              onSave={() => {
                const text = templateDraft.trim();
                if (!text) return;
                const next = [...templates, text];
                setTemplates(next);
                saveTemplates(next);
                setTemplateDraft("");
              }}
              onUse={(text) => { if (chat) send(text); else { setDraft(text); toast("Open a chat, then use the template again", "info"); } }}
              onRemove={(index) => {
                const next = templates.filter((_, i) => i !== index);
                setTemplates(next);
                saveTemplates(next);
              }}
            />
          ) : null}

          {nav === "inbox" ? (
            <div className="inbox">
              <section className="chat-list">
                <div className="chat-list-head">
                  <h2>{filter === "all" ? "All chats" : filter[0].toUpperCase() + filter.slice(1)}</h2>
                  <button className="btn small primary" type="button" onClick={() => { setContactQ(""); setModal("new"); if (phone) fetchContacts(phone); }}>New</button>
                </div>
                <div className="search-mini">
                  <SearchGlyph />
                  <input placeholder="Filter this list" value={listQuery} onChange={(e) => setListQuery(e.target.value)} />
                </div>
                <div className="chips">
                  {FILTERS.map((key) => (
                    <button key={key} type="button" className={`chip ${filter === key ? "active" : ""}`} onClick={() => { setFilter(key); writeParams({ filter: key }); }}>
                      {key[0].toUpperCase() + key.slice(1)}<b>{counts[key] ?? 0}</b>
                    </button>
                  ))}
                </div>
                <div className="chats">
                  {!phone ? <div className="empty">Select an account to load chats.</div> : null}
                  {phone && loadingDialogs && !dialogs.length ? <Skeleton rows={8} /> : null}
                  {phone && loadingDialogs && !dialogs.length ? <div className="empty">Connecting to Telegram…</div> : null}
                  {sessionError ? (
                    <div className="empty">
                      {sessionError}
                      <div><button className="btn small primary" type="button" style={{ marginTop: 12 }} onClick={() => loadInbox(phone, true)}>Retry</button></div>
                    </div>
                  ) : null}
                  {phone && !loadingDialogs && !sessionError && !visibleDialogs.length ? <div className="empty">No chats in this filter.</div> : null}
                  {visibleDialogs.map((item) => (
                    <button key={item.id} type="button" className={`chat-row ${chat?.id === item.id ? "active" : ""}`} onClick={() => openChat(item)}>
                      <Avatar name={item.title} />
                      <span className="chat-copy">
                        <span className="chat-top"><strong>{item.title}</strong><span>{formatTime(item.last_date)}</span></span>
                        <span className="preview">
                          <em className="kind">{item.type}</em>
                          <span>{item.last_message || "No messages"}</span>
                          {item.unread_count > 0 ? <span className="unread">{item.unread_count > 99 ? "99+" : item.unread_count}</span> : null}
                        </span>
                      </span>
                    </button>
                  ))}
                </div>
              </section>

              <section className="conversation">
                {!chat ? (
                  <div className="placeholder">
                    <h2>{phone ? `+${maskPhone(phone)}` : "No account"}</h2>
                    <p>{profile?.full_name || selected?.first_name || "Choose a chat after the session connects."}</p>
                  </div>
                ) : (
                  <>
                    <div className="conv-head">
                      <div className="who">
                        <button className="back" type="button" onClick={() => { setChat(null); writeParams({ chat: "" }); }}>←</button>
                        <Avatar name={chat.title} src={info?.photo} />
                        <div>
                          <h3>{info?.title || chat.title}</h3>
                          <p>{info?.about ? String(info.about).slice(0, 72) : (info?.type || chat.type || "chat")}</p>
                        </div>
                      </div>
                      <div className="conv-actions">
                        <input
                          className="chat-find"
                          placeholder="Find"
                          value={chatQuery}
                          onChange={(e) => { setChatQuery(e.target.value); setServerHits([]); }}
                          onKeyDown={(e) => {
                            if (e.key === "Enter") { e.preventDefault(); searchInChat(e.shiftKey ? -1 : 1); }
                          }}
                        />
                        {serverHits.length ? <span className="hit-count">{hitIndex + 1}/{serverHits.length}</span> : null}
                        <button className="glass-orb" type="button" aria-label="Details" title="Details" onClick={() => setInfoOpen(true)}>
                          <DotsGlyph />
                        </button>
                      </div>
                    </div>
                    {selectedIds.length ? (
                      <div className="select-bar">
                        <span>{selectedIds.length} selected</span>
                        <button className="btn small ghost" type="button" onClick={() => { setForwardId(selectedIds[0]); setModal("forward"); }}>Forward</button>
                        <button className="btn small danger" type="button" onClick={bulkDelete}>Delete</button>
                        <button className="btn small ghost" type="button" onClick={() => setSelectedIds([])}>Clear</button>
                      </div>
                    ) : null}
                    <div
                      className="thread"
                      ref={threadRef}
                      onScroll={onThreadScroll}
                      onDragOver={(e) => { e.preventDefault(); setDropOn(true); }}
                      onDragLeave={() => setDropOn(false)}
                      onDrop={(e) => { e.preventDefault(); setDropOn(false); attachFiles(e.dataTransfer.files); }}
                    >
                      {historyBar.active ? <LoadBar label="Loading messages" loaded={historyBar.loaded} /> : null}
                      {loadingMessages && !messages.length ? <Skeleton variant="bubble" rows={6} /> : null}
                      {loadingMessages && !messages.length ? <div className="empty">Loading messages…</div> : null}
                      {unreadMarker ? <div className="unread-split">{unreadMarker} unread messages</div> : null}
                      {visibleMessages.map((msg, index) => {
                        const prev = visibleMessages[index - 1];
                        const day = formatDateFull(msg.date);
                        const showDay = !prev || formatDateFull(prev.date) !== day;
                        return (
                          <div key={msg.id || index}>
                            {showDay ? <div className="date-chip">{day}</div> : null}
                            <Message
                              msg={msg}
                              phone={phone}
                              chatId={chat.id}
                              selected={selectedIds.includes(String(msg.id))}
                              onReply={(item) => setReply({ id: item.id, text: item.text })}
                              onForward={(item) => { setForwardId(item.id); setModal("forward"); }}
                              onEdit={(item) => { setEditId(item.id); setDraft(item.text || ""); composerRef.current?.focus(); }}
                              onDelete={(item) => { setDeleteTarget(item.id); setModal("delete"); }}
                              onPin={onPinMessage}
                              onRoute={(target) => runSearchTarget(target)}
                              onPhoto={(src, caption) => setViewer({ src, caption })}
                              onButton={pressButton}
                              onReact={onReact}
                              onVote={onVote}
                              onSelect={toggleSelect}
                              onContext={(e, item) => setCtxMenu({ x: e.clientX, y: e.clientY, msg: item })}
                            />
                          </div>
                        );
                      })}
                    </div>
                    {dropOn ? <div className="drop-hint">Drop files to send</div> : null}
                    {humanCheck && verifyLink ? (
                      <div className="verify-bar">
                        <b>Telegram verification</b>
                        <span>Tick the checkbox on Telegram’s page, come back to this chat, then press Done.</span>
                        <a className="verify-open" href={verifyLink} target="_blank" rel="noreferrer">
                          Open the Telegram checkbox
                          <small>{verifyLink}</small>
                        </a>
                      </div>
                    ) : null}
                    {replyKeyboard.length ? (
                      <div className="reply-keyboard">
                        {replyKeyboard.map((row, r) => (
                          <div className="kb-row" key={r}>
                            {row.map((btn, c) => (
                              <button key={`${r}-${c}`} className="kb-btn" type="button" onClick={() => send(btn.text)}>{btn.text}</button>
                            ))}
                          </div>
                        ))}
                      </div>
                    ) : null}
                    {reply || editId ? (
                      <div className="reply-bar">
                        <div><b>{editId ? "Editing" : "Reply"}</b><span>{reply?.text || draft}</span></div>
                        <button className="btn small ghost" type="button" onClick={() => { setReply(null); setEditId(null); }}>Cancel</button>
                      </div>
                    ) : null}
                    <div className="composer">
                      <div className="composer-pill">
                        <label className="composer-tool" title="Attach">
                          <ClipGlyph />
                          <input type="file" hidden multiple onChange={(e) => { attachFiles(e.target.files); e.target.value = ""; }} />
                        </label>
                        <button className="composer-tool" type="button" title="Emoji" onClick={() => setEmojiOpen((open) => !open)}>
                          <GlobeGlyph />
                        </button>
                        <span className="composer-rule" aria-hidden="true" />
                        <textarea
                          ref={composerRef}
                          rows={1}
                          value={draft}
                          placeholder="Write your any request..."
                          onChange={(e) => {
                            setDraft(e.target.value);
                            sessionStorage.setItem(`draft_${chat.id}`, e.target.value);
                            const node = e.target;
                            node.style.height = "auto";
                            node.style.height = `${Math.min(160, node.scrollHeight)}px`;
                            const now = Date.now();
                            if (now - typingAt.current > 3000) {
                              typingAt.current = now;
                              api.setTyping(phone, chat.id);
                            }
                          }}
                          onKeyDown={(e) => {
                            const enterSend = sendEnter ? !e.shiftKey : (e.ctrlKey || e.metaKey);
                            if (e.key === "Enter" && enterSend) { e.preventDefault(); send(); }
                          }}
                        />
                      </div>
                      <button className="send" type="button" aria-label="Send" onClick={() => send()}>
                        <PlayGlyph />
                      </button>
                    </div>
                  </>
                )}
              </section>

              <aside className={`info-pane ${infoOpen ? "open" : ""}`}>
                <div className="info-body">
                  <div className="profile-block">
                    <button className="pane-back glass-orb" type="button" aria-label="Back" title="Back" onClick={() => setInfoOpen(false)}>
                      <ChevronGlyph />
                    </button>
                    <Avatar name={info?.title || chat?.title || "Chat"} src={info?.photo} />
                    <h3>{info?.title || chat?.title || "No chat"}</h3>
                    <p>{info?.link || info?.username || info?.type || "Select a chat"}</p>
                  </div>
                  <div className="tabs">
                    {["info", "media", "files", "links", "calls"].map((tab) => (
                      <button key={tab} type="button" className={infoTab === tab ? "active" : ""} onClick={() => loadMedia(tab)}>{tab}</button>
                    ))}
                  </div>
                  {infoTab === "info" ? (
                    <>
                      <button className="qa" type="button" onClick={() => composerRef.current?.focus()}><b>Write a message</b><small>Focus the composer</small></button>
                      <button className="qa" type="button" onClick={() => setModal("templates")}><b>Templates</b><small>{templates.length} saved in this browser</small></button>
                      {chat ? (
                        <button className="qa" type="button" onClick={async () => {
                          const res = await api.getChatPhoto(phone, chat.id);
                          if (res.status !== "success") return toast(failReason(res), "error");
                          if (!res.photo) return toast("This chat has no photo", "info");
                          setInfo((current) => ({ ...(current || {}), photo: res.photo }));
                        }}><b>Load photo</b><small>Download the chat photo</small></button>
                      ) : null}
                      {chat ? (
                        <button className="qa" type="button" onClick={async () => {
                          const token = ++memberLoad.current;
                          setMembers([]);
                          loadAllMembers(phone, chat.id, token);
                        }}><b>Reload members</b><small>Fetch the member list</small></button>
                      ) : null}
                      {chat && ["group", "channel"].includes(dialogType(chat.type)) ? (
                        <button className="qa" type="button" onClick={async () => {
                          const res = await api.leaveChat(phone, chat.username ? `@${chat.username}` : chat.id);
                          toast(resultText(res, "Left chat"), isOk(res) ? "success" : "error");
                        }}><b>Leave chat</b><small>Remove this account from the chat</small></button>
                      ) : null}
                      {chat ? (
                        <button className="qa danger" type="button" onClick={async () => {
                          const res = await api.blockUser(phone, chat.id);
                          toast(resultText(res, "Blocked"), isOk(res) ? "success" : "error");
                        }}><b>Block</b><small>Block this chat from the selected account</small></button>
                      ) : null}
                      <div className="section-label">Shared</div>
                      <div className="media-grid">
                        <div>{info?.stats?.photos ?? 0} photos</div>
                        <div>{info?.stats?.videos ?? 0} videos</div>
                        <div>{info?.stats?.files ?? 0} files</div>
                        <div>{info?.stats?.links ?? 0} links</div>
                      </div>
                      {["group", "channel"].includes(dialogType(chat?.type || info?.type)) ? (
                        <>
                          <div className="section-label">
                            Members {membersLoading ? "" : members.length}
                            {info?.member_count ? ` of ${info.member_count}` : ""}
                          </div>
                          {memberBar.active ? <LoadBar label="Loading members" loaded={memberBar.loaded} total={memberBar.total || info?.member_count || 0} /> : null}
                          {!membersLoading && !members.length ? <div className="empty">No members could be listed for this chat.</div> : null}
                          {membersTruncated ? <div className="empty">Showing the first {members.length} members.</div> : null}
                          {members.map((member) => (
                            <button key={member.id} className="member" type="button" onClick={() => openChat({ id: member.id, title: member.name || member.username, type: "private" })}>
                              <Avatar name={member.name || member.username} />
                              <span>
                                {member.name || member.username || "Telegram User"}
                                <span className="sub">{[member.role, member.username ? `@${member.username}` : ""].filter(Boolean).join(" · ")}</span>
                              </span>
                            </button>
                          ))}
                        </>
                      ) : null}
                    </>
                  ) : (
                    <div className={`media-grid ${infoTab}`}>
                      {mediaBar.active ? <LoadBar label={mediaItems.length ? "Loading more" : "Loading"} loaded={mediaBar.loaded} /> : null}
                      {!mediaBar.active && !mediaItems.length ? <div className="empty">Nothing in {infoTab}.</div> : null}
                      {mediaItems.map((item) => (
                        <MediaPanelItem
                          key={`${infoTab}-${item.id}-${item.url || item.src || item.title || ""}`}
                          item={item}
                          phone={phone}
                          chatId={chat?.id}
                          tab={infoTab}
                          onView={(view) => setViewer(view)}
                        />
                      ))}
                      {mediaMore.hasMore && !mediaBar.active ? (
                        <button className="btn ghost small media-more" type="button" onClick={() => loadMedia(infoTab, true)}>Load more</button>
                      ) : null}
                    </div>
                  )}
                  <button className="btn ghost small" type="button" style={{ marginTop: 12 }} onClick={() => setInfoOpen(false)}>Close</button>
                </div>
              </aside>
            </div>
          ) : null}
        </div>
      </div>

      <div className="toast-wrap">
        {toasts.map((item) => <div key={item.id} className={`toast ${item.type}`}>{item.message}</div>)}
      </div>

      {emojiOpen && chat ? (
        <div className="emoji-pop">
          <div className="emoji-grid">
            {EMOJIS.emoji.map((emoji) => (
              <button key={emoji} type="button" onClick={() => { setDraft((value) => value + emoji); composerRef.current?.focus(); }}>{emoji}</button>
            ))}
          </div>
        </div>
      ) : null}

      {profileOverlay ? (
        <ProfileOverlay account={profileOverlay} onClose={() => setProfileOverlay(null)} api={api} />
      ) : null}

      {modal === "new" ? (
        <div className="modal" onClick={() => setModal(null)}>
          <div className="modal-card" onClick={(e) => e.stopPropagation()}>
            <div className="modal-h"><h3>New message</h3><button type="button" onClick={() => setModal(null)}>×</button></div>
            <div className="modal-b stack">
              <input className="bare" placeholder="@username, phone, or t.me link" value={contactQ} onChange={(e) => setContactQ(e.target.value)} onKeyDown={(e) => { if (e.key === "Enter") runSearchTarget(contactQ.trim()); }} />
              <div className="toolbar">
                <button className="btn primary" type="button" onClick={() => runSearchTarget(contactQ.trim())}>Open</button>
                <button className="btn ghost" type="button" onClick={() => joinTarget(contactQ.trim(), false, 1)}>Join</button>
              </div>
              {filteredContacts.slice(0, 30).map((contact) => {
                const name = `${contact.first_name || ""} ${contact.last_name || ""}`.trim() || contact.username || "Unknown";
                return (
                  <button key={contact.id} className="contact" type="button" onClick={() => { setModal(null); openChat({ id: contact.id, title: name, type: "private" }); }}>
                    <Avatar name={name} />
                    <span><b>{name}</b><span className="sub">{contact.username ? `@${contact.username}` : ""}</span></span>
                  </button>
                );
              })}
            </div>
          </div>
        </div>
      ) : null}

      {modal === "search" ? (
        <div className="modal" onClick={() => setModal(null)}>
          <div className="modal-card" onClick={(e) => e.stopPropagation()}>
            <div className="modal-h"><h3>Search</h3><button type="button" onClick={() => setModal(null)}>×</button></div>
            <div className="modal-b">
              {!searchHits.length ? <div className="empty">No results</div> : null}
              {searchHits.map((hit) => (
                <button key={`${hit.type}-${hit.id}`} className="contact" type="button" onClick={() => { setModal(null); runSearchTarget(hit.username ? `@${hit.username}` : hit.id); }}>
                  <Avatar name={hit.title} />
                  <span><b>{hit.title}</b><span className="sub">{hit.description || hit.type}</span></span>
                </button>
              ))}
            </div>
          </div>
        </div>
      ) : null}

      {modal === "templates" ? (
        <div className="modal" onClick={() => setModal(null)}>
          <div className="modal-card" onClick={(e) => e.stopPropagation()}>
            <div className="modal-h"><h3>Templates</h3><button type="button" onClick={() => setModal(null)}>×</button></div>
            <div className="modal-b stack">
              {!templates.length ? <div className="empty">Save templates in Settings.</div> : null}
              {templates.map((template, index) => (
                <button key={index} className="btn ghost" type="button" onClick={() => { setModal(null); send(template); }}>{template}</button>
              ))}
            </div>
          </div>
        </div>
      ) : null}

      {modal === "forward" ? (
        <div className="modal" onClick={() => setModal(null)}>
          <div className="modal-card" onClick={(e) => e.stopPropagation()}>
            <div className="modal-h"><h3>Forward</h3><button type="button" onClick={() => setModal(null)}>×</button></div>
            <div className="modal-b">
              <input className="bare" placeholder="Search chats" value={fwdQ} onChange={(e) => setFwdQ(e.target.value)} />
              {dialogs.filter((item) => (item.title || "").toLowerCase().includes(fwdQ.toLowerCase())).slice(0, 40).map((item) => (
                <button key={item.id} className="contact" type="button" onClick={async () => {
                  const res = await api.forwardMessage(phone, chat.id, item.id, forwardId);
                  setModal(null);
                  toast(isOk(res) ? "Message forwarded" : failReason(res), isOk(res) ? "success" : "error");
                }}>{item.title}</button>
              ))}
            </div>
          </div>
        </div>
      ) : null}

      {modal === "delete" ? (
        <div className="modal" onClick={() => setModal(null)}>
          <div className="modal-card" onClick={(e) => e.stopPropagation()}>
            <div className="modal-h"><h3>Delete message</h3><button type="button" onClick={() => setModal(null)}>×</button></div>
            <div className="modal-b stack">
              <p>Delete this message from the selected account.</p>
              <label className="field" style={{ flexDirection: "row", alignItems: "center" }}>
                <input type="checkbox" checked={deleteEveryone} onChange={(e) => setDeleteEveryone(e.target.checked)} />
                <span>Also delete for everyone</span>
              </label>
              <div className="toolbar">
                <button className="btn ghost" type="button" onClick={() => setModal(null)}>Cancel</button>
                <button className="btn danger" type="button" onClick={async () => {
                  const res = await api.deleteMessage(phone, chat.id, deleteTarget, deleteEveryone);
                  setModal(null);
                  if (isOk(res)) setMessages((items) => items.filter((item) => String(item.id) !== String(deleteTarget)));
                  toast(isOk(res) ? "Message deleted" : failReason(res), isOk(res) ? "success" : "error");
                }}>Delete</button>
              </div>
            </div>
          </div>
        </div>
      ) : null}

      {viewer ? (
        <div className="lightbox" onClick={() => setViewer(null)}>
          <img src={viewer.src} alt="" />
        </div>
      ) : null}

      {ctxMenu ? (
        <ContextMenu
          x={ctxMenu.x}
          y={ctxMenu.y}
          onClose={() => setCtxMenu(null)}
          items={[
            { label: "Reply", onClick: () => setReply({ id: ctxMenu.msg.id, text: ctxMenu.msg.text }) },
            { label: "Copy", onClick: () => navigator.clipboard?.writeText(ctxMenu.msg.text || "") },
            { label: "Forward", onClick: () => { setForwardId(ctxMenu.msg.id); setModal("forward"); } },
            { label: "Pin", onClick: () => onPinMessage(ctxMenu.msg) },
            { label: "Select", onClick: () => toggleSelect(ctxMenu.msg) },
            { label: "React 👍", onClick: () => onReact(ctxMenu.msg, "👍") },
            "—",
            { label: "Delete", danger: true, onClick: () => { setDeleteTarget(ctxMenu.msg.id); setModal("delete"); } },
          ]}
        />
      ) : null}
    </div>
  );

  async function runSearchTarget(target) {
    const value = String(target || "").trim();
    if (!value) return toast("Enter a username or link", "warning");
    if (!phone) return toast("Select an account first", "warning");
    setModal(null);
    const res = await api.smartRoute(phone, value);
    if (res.status === "success") openChat({ id: res.chat_id, title: res.title || value, type: "private" }, phone);
    else toast(failReason(res), "error");
  }
}
