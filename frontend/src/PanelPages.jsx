import { useCallback, useEffect, useMemo, useState } from "react";
import { api, failReason, isOk, maskPhone } from "./api";

const PAGE_SIZE = 40;

function Field({ label, children }) {
  return (
    <label className="field">
      <span>{label}</span>
      {children}
    </label>
  );
}

export function Toggle({ on, disabled, onChange, label }) {
  return (
    <div className="toggle-row">
      <span>{label}</span>
      <button
        type="button"
        className={`toggle ${on ? "on" : ""}`}
        disabled={disabled}
        aria-pressed={on}
        onClick={() => onChange(!on)}
      >
        <i />
      </button>
    </div>
  );
}

export function statusOf(account) {
  return String(account?.status || "pending").toLowerCase();
}

export function StatusBadge({ status }) {
  return <em className={`badge ${status}`}>{status}</em>;
}

const WORKSPACES = [
  ["accounts", "Accounts", "Login, search, explorer, reload, health, restore"],
  ["extraction", "Extraction", "Scrape modes, contacts, address book, clear pool"],
  ["campaigns", "Campaigns", "Adder, floodcheck, DMs, voice, operations"],
  ["monitoring", "Monitoring", "Auditor, live, OTP, proxies"],
];

export function OverviewPage({ accounts, stats, account, suite, onNavigate }) {
  const active = accounts.filter((a) => statusOf(a) === "active").length;
  const attention = Math.max(0, accounts.length - active);
  const counts = suite?.counts || {};
  return (
    <div className="page">
      <header className="page-head">
        <div>
          <h1>Overview</h1>
          <p>Telegram Console workspaces. Inbox still opens a live session; the rest talks to the same engines as /start. Worker {suite?.worker || "—"}.</p>
        </div>
        <div className="toolbar">
          <button className="btn primary" type="button" onClick={() => onNavigate("inbox")}>Open inbox</button>
          <button className="btn ghost" type="button" onClick={() => onNavigate("campaigns")}>Campaigns</button>
        </div>
      </header>
      <div className="stats">
        <div className="stat"><span>Accounts</span><b>{suite?.total_accounts ?? stats.total_accounts ?? accounts.length}</b></div>
        <div className="stat"><span>Active</span><b>{counts.active ?? stats.active_accounts ?? active}</b></div>
        <div className="stat"><span>Needs attention</span><b>{attention}</b></div>
        <div className="stat"><span>Scraped</span><b>{suite?.scraped ?? stats.total_groups ?? 0}</b></div>
      </div>
      <div className="stats">
        <div className="stat"><span>SpamBot</span><b>{counts.spam ?? 0}</b></div>
        <div className="stat"><span>Adder rest</span><b>{counts.adder_spam ?? 0}</b></div>
        <div className="stat"><span>DM rest</span><b>{counts.dm_spam ?? 0}</b></div>
        <div className="stat"><span>Revoked</span><b>{counts.revoked ?? 0}</b></div>
        <div className="stat"><span>Pending</span><b>{counts.pending ?? 0}</b></div>
      </div>
      <div className="workspace-grid">
        {WORKSPACES.map(([id, title, copy]) => (
          <button key={id} className="workspace-card" type="button" onClick={() => onNavigate(id)}>
            <b>{title}</b>
            <span>{copy}</span>
          </button>
        ))}
      </div>
      <div className="split" style={{ marginTop: 12 }}>
        <section className="card">
          <h2>Selected account</h2>
          {account ? (
            <>
              <p><b>{account.first_name || "Account"}</b></p>
              <p>+{account.phone}{account.username ? ` · @${account.username}` : ""}</p>
              <p>Status <StatusBadge status={statusOf(account)} /></p>
              <div className="toolbar">
                <button className="btn primary small" type="button" onClick={() => onNavigate("inbox")}>Load chats</button>
                <button className="btn ghost small" type="button" onClick={() => onNavigate("accounts")}>All accounts</button>
              </div>
            </>
          ) : (
            <p>No account selected yet. Choose one from Accounts.</p>
          )}
        </section>
        <section className="card">
          <h2>Engines</h2>
          <p>Adder {suite?.engines?.adder ? "running" : "idle"} · DM {suite?.engines?.dm ? "running" : "idle"} · Voice {suite?.engines?.voice ? "running" : "idle"}</p>
          <p>Auditor {suite?.auditor || "unknown"} · Proxy {suite?.proxy?.provider || "—"} ({suite?.proxy?.healthy ?? 0} healthy)</p>
          <p>Auditor {suite?.auditor_on ? "on" : "paused"} · Live {suite?.live_on ? "on" : "off"}</p>
          <button className="btn ghost" type="button" onClick={() => onNavigate("monitoring")}>Open monitoring</button>
        </section>
      </div>
    </div>
  );
}

export function AccountsPage({
  accounts, phone, busyPhone, liveProfile, busy, login, setLogin, tools = { detailsPhone: "", logoutPhone: "" }, setTools, suite,
  onUse, onToggle, onReport, onDelete, onProfile, onLogin, onVerify, onVerify2FA,
  onReload, onClean, onHealth, onShuffle, onRefreshAccounts, onRestore, onDetails, onLogoutAccount,
  lookupQ, setLookupQ, lookupHit, onLookup,
}) {
  const [query, setQuery] = useState("");
  const [filter, setFilter] = useState("all");
  const [page, setPage] = useState(0);
  const filtered = useMemo(() => {
    const q = query.trim().toLowerCase();
    return accounts.filter((account) => {
      const status = statusOf(account);
      if (filter === "active" && (status !== "active" || account.spam_bot)) return false;
      if (filter === "attention" && status === "active" && !account.spam_bot) return false;
      if (filter === "spam" && !account.spam_bot) return false;
      if (filter === "adder_spam" && !account.adder_spam) return false;
      if (filter === "dm_spam" && !account.dm_spam) return false;
      if (filter === "revoked" && !["revoked", "banned", "deactivated", "invalid"].includes(status)) return false;
      if (filter === "pending" && !["pending", "twofa_required"].includes(status)) return false;
      if (filter === "today" && !account.today) return false;
      if (!q) return true;
      return `${account.first_name || ""} ${account.phone || ""} ${account.username || ""} ${status}`.toLowerCase().includes(q);
    });
  }, [accounts, query, filter]);
  useEffect(() => { setPage(0); }, [query, filter]);
  const selectFilter = (key) => {
    setFilter(key);
    // A leftover search query can hide every row for a status that has a count.
    // Choosing a status must always show the accounts it reports.
    setQuery("");
  };
  const pages = Math.max(1, Math.ceil(filtered.length / PAGE_SIZE));
  useEffect(() => { if (page >= pages) setPage(0); }, [page, pages]);
  const rows = filtered.slice(page * PAGE_SIZE, page * PAGE_SIZE + PAGE_SIZE);
  const active = accounts.filter((a) => statusOf(a) === "active").length;

  return (
    <div className="page">
      <header className="page-head">
        <div>
          <h1>Accounts</h1>
          <p>{accounts.length} loaded · {active} active · {accounts.length - active} need attention</p>
        </div>
        <input className="bare" style={{ maxWidth: 280 }} value={query} placeholder="Search name, phone, status" onChange={(e) => setQuery(e.target.value)} />
      </header>
      <div className="split" style={{ marginBottom: 12 }}>
        <section className="card stack">
          <h2>Login</h2>
          <Field label="Phone">
            <input value={login.phone} placeholder="+91..." onChange={(e) => setLogin({ ...login, phone: e.target.value })} />
          </Field>
          {login.stage === "otp" ? (
            <Field label="OTP code">
              <input value={login.code} onChange={(e) => setLogin({ ...login, code: e.target.value })} />
            </Field>
          ) : null}
          {login.stage === "2fa" ? (
            <Field label="2FA password">
              <input type="password" value={login.password} onChange={(e) => setLogin({ ...login, password: e.target.value })} />
            </Field>
          ) : null}
          <div className="toolbar">
            <button className="btn primary" type="button" disabled={busy} onClick={onLogin}>Send OTP</button>
            {login.stage === "otp" ? <button className="btn ghost" type="button" disabled={busy} onClick={onVerify}>Verify code</button> : null}
            {login.stage === "2fa" ? <button className="btn ghost" type="button" disabled={busy} onClick={onVerify2FA}>Submit 2FA</button> : null}
          </div>
        </section>
        <section className="card stack">
          <h2>Lookup / logout</h2>
          <Field label="Details phone">
            <input value={tools.detailsPhone} placeholder="+91..." onChange={(e) => setTools({ ...tools, detailsPhone: e.target.value })} />
          </Field>
          <button className="btn ghost" type="button" disabled={busy} onClick={onDetails}>Load details</button>
          <Field label="Logout phone">
            <input value={tools.logoutPhone} placeholder="+91..." onChange={(e) => setTools({ ...tools, logoutPhone: e.target.value })} />
          </Field>
          <button className="btn danger" type="button" disabled={busy} onClick={onLogoutAccount}>Logout and remove</button>
        </section>
      </div>
      <div className="split" style={{ marginBottom: 12 }}>
        <section className="card stack">
          <h2>Pool actions</h2>
          <div className="toolbar">
            <button className="btn ghost small" type="button" disabled={busy} onClick={onReload}>Reload sessions</button>
            <button className="btn ghost small" type="button" disabled={busy} onClick={onRefreshAccounts}>Refresh / migrate</button>
            <button className="btn ghost small" type="button" disabled={busy} onClick={onClean}>Clean banned</button>
            <button className="btn ghost small" type="button" disabled={busy} onClick={onRestore}>Restore spam-banned</button>
            <button className="btn ghost small" type="button" disabled={busy} onClick={onHealth}>Health scan</button>
            <button className="btn ghost small" type="button" disabled={busy} onClick={onShuffle}>Shuffle devices</button>
          </div>
        </section>
        <section className="card stack">
          <h2>Search account</h2>
          <Field label="Phone, @username, or id">
            <input value={lookupQ} placeholder="Phone, @username, or id" onChange={(e) => setLookupQ(e.target.value)} onKeyDown={(e) => { if (e.key === "Enter") onLookup(); }} />
          </Field>
          <button className="btn primary" type="button" disabled={busy} onClick={onLookup}>{busy ? "Searching…" : "Lookup"}</button>
          {lookupHit?.account ? (
            <>
              <p><b>{lookupHit.account.first_name || "Account"}</b> · +{lookupHit.account.phone}{lookupHit.account.username ? ` · @${lookupHit.account.username}` : ""}</p>
              <p>Status <StatusBadge status={statusOf(lookupHit.account)} /> {lookupHit.account.spam_block || ""}</p>
              <p>{lookupHit.account.device_model} · {lookupHit.account.system_version} · {lookupHit.account.app_version}</p>
              <p>{lookupHit.account.last_error || ""}</p>
              {lookupHit.account.session_preview ? <p>Session `{lookupHit.account.session_preview}`</p> : null}
              <button className="btn ghost" type="button" onClick={() => onUse(lookupHit.account.phone)}>Use this account</button>
            </>
          ) : <p>No match yet.</p>}
        </section>
      </div>
      <div className="chips" style={{ marginBottom: 12 }}>
        {[
          ["all", "All", accounts.length],
          ["active", "Active", accounts.filter((a) => statusOf(a) === "active" && !a.spam_bot).length],
          ["spam", "SpamBot", accounts.filter((a) => a.spam_bot).length],
          ["adder_spam", "Adder rest", accounts.filter((a) => a.adder_spam).length],
          ["dm_spam", "DM rest", accounts.filter((a) => a.dm_spam).length],
          ["revoked", "Revoked", accounts.filter((a) => ["revoked", "banned", "deactivated", "invalid"].includes(statusOf(a))).length],
          ["pending", "Pending", accounts.filter((a) => ["pending", "twofa_required"].includes(statusOf(a))).length],
          ["today", "Today", accounts.filter((a) => a.today).length],
        ].map(([key, label, count]) => (
          <button key={key} type="button" className={`chip ${filter === key ? "active" : ""}`} onClick={() => selectFilter(key)}>
            {label}<b>{count}</b>
          </button>
        ))}
      </div>
      {liveProfile ? (
        <section className="card" style={{ marginBottom: 12 }}>
          <h2>{liveProfile.full_name || "Profile"}</h2>
          <p>+{liveProfile.phone || ""}{liveProfile.username ? ` · @${liveProfile.username}` : ""}</p>
          <p>Data center {liveProfile.dc_id || "—"} · {liveProfile.restricted || "No health note"}</p>
          <p>{liveProfile.restriction_details || ""}</p>
        </section>
      ) : null}
      <div className="table-wrap">
        <table className="grid">
          <thead>
            <tr>
              <th className="num-col">#</th>
              <th>Account</th>
              <th>Phone</th>
              <th>Status</th>
              <th></th>
            </tr>
          </thead>
          <tbody>
            {!rows.length ? (
              <tr><td colSpan={5}><div className="empty">No accounts match this filter.</div></td></tr>
            ) : null}
            {rows.map((account, i) => {
              const status = statusOf(account);
              const busy = busyPhone === account.phone;
              const n = accounts.findIndex((item) => item.phone === account.phone) + 1 || page * PAGE_SIZE + i + 1;
              return (
                <tr key={account.phone} className={phone === account.phone ? "active" : ""}>
                  <td className="num-col">{n}</td>
                  <td>
                    <b>{account.first_name || "Account"}</b>
                    <span className="sub">{account.username ? `@${account.username}` : "No username"}{account.dc_id ? ` · DC ${account.dc_id}` : ""}</span>
                  </td>
                  <td>+{account.phone}</td>
                  <td>
                    <StatusBadge status={status} />
                    {account.spam_bot ? <em className="badge restricted">spam</em> : null}
                    {account.adder_spam ? <em className="badge restricted">adder</em> : null}
                    {account.dm_spam ? <em className="badge restricted">dm</em> : null}
                  </td>
                  <td>
                    <div className="row-actions">
                      <button className="btn small primary" type="button" onClick={() => onUse(account.phone)}>Use</button>
                      <button className="btn small ghost" type="button" disabled={busy} onClick={() => onProfile(account)}>Profile</button>
                      <button className="btn small ghost" type="button" disabled={busy} onClick={() => onToggle(account)}>
                        {status === "active" ? "Disable" : "Enable"}
                      </button>
                      <button className="btn small ghost" type="button" disabled={busy} onClick={() => onReport(account)}>Report</button>
                      <button className="btn small danger" type="button" disabled={busy} onClick={() => onDelete(account)}>Remove</button>
                    </div>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
      <div className="pager">
        <span>{filtered.length} shown · page {page + 1} of {pages}</span>
        <div className="toolbar">
          <button className="btn small ghost" type="button" disabled={page === 0} onClick={() => setPage((p) => p - 1)}>Previous</button>
          <button className="btn small ghost" type="button" disabled={page + 1 >= pages} onClick={() => setPage((p) => p + 1)}>Next</button>
        </div>
      </div>
    </div>
  );
}

function AddressBook({ phone, contacts, loading, error, onRefresh, onOpen }) {
  const [query, setQuery] = useState("");
  const [collapsed, setCollapsed] = useState(false);
  const q = query.trim().toLowerCase();
  const rows = contacts.filter((contact) => {
    if (!q) return true;
    const name = `${contact.first_name || ""} ${contact.last_name || ""} ${contact.username || ""} ${contact.phone || ""}`.toLowerCase();
    return name.includes(q);
  });
  return (
    <div style={{ marginTop: 12 }}>
      <header className="page-head">
        <div>
          <h2>Contacts</h2>
          <p>{phone ? `Live address book for +${maskPhone(phone)}` : "Select an account to load contacts."}</p>
        </div>
        <div className="toolbar">
          <input className="bare" style={{ maxWidth: 240 }} value={query} placeholder="Filter contacts" onChange={(e) => setQuery(e.target.value)} />
          <button className="btn ghost" type="button" disabled={!phone || loading} onClick={onRefresh}>{loading ? "Loading…" : "Reload"}</button>
          <button
            className="btn ghost small"
            type="button"
            aria-expanded={!collapsed}
            title={collapsed ? "Show contacts" : "Hide contacts"}
            onClick={() => setCollapsed((value) => !value)}
          >
            {collapsed ? "▸ Show" : "▾ Hide"}
          </button>
        </div>
      </header>
      {!phone ? <div className="card"><p>Choose an account in the header, then reload.</p></div> : null}
      {error ? <div className="banner" style={{ margin: "0 0 12px" }}>{error}</div> : null}
      {collapsed ? null : (
      <div className="card list-block">
        {phone && loading ? <div className="empty">Loading contacts from Telegram…</div> : null}
        {phone && !loading && !rows.length ? <div className="empty">No contacts returned.</div> : null}
        {rows.map((contact) => {
          const name = `${contact.first_name || ""} ${contact.last_name || ""}`.trim() || contact.username || "Unknown";
          return (
            <button key={contact.id} className="hit" type="button" onClick={() => onOpen(contact, name)}>
              <span className="avatar">{name.slice(0, 1).toUpperCase()}</span>
              <span>
                <b>{name}</b>
                <span className="sub">{contact.username ? `@${contact.username}` : contact.phone ? `+${maskPhone(contact.phone)}` : "No handle"}</span>
              </span>
            </button>
          );
        })}
      </div>
      )}
    </div>
  );
}

export function GroupsPage({ phone, groups, loading, busy, onScan, onJoin, onLeave, onOpen }) {
  const [query, setQuery] = useState("");
  const [target, setTarget] = useState("");
  const [limit, setLimit] = useState("5");
  const [bulk, setBulk] = useState(false);
  const q = query.trim().toLowerCase();
  const rows = groups.filter((group) => !q || `${group.title} ${group.username} ${group.phone}`.toLowerCase().includes(q)).slice(0, 200);
  return (
    <div className="page">
      <header className="page-head">
        <div>
          <h1>Groups</h1>
          <p>{groups.length} indexed. Scan reads live dialogs from active accounts and stores the list.</p>
        </div>
        <button className="btn primary" type="button" disabled={busy} onClick={onScan}>{busy ? "Scanning…" : "Scan live sessions"}</button>
      </header>
      <div className="split">
        <section className="card stack">
          <h2>{bulk ? "Bulk action" : `Selected account +${phone ? maskPhone(phone) : "none"}`}</h2>
          <Field label="Group, channel, or username">
            <input value={target} placeholder="@name or https://t.me/..." onChange={(e) => setTarget(e.target.value)} />
          </Field>
          <label className="field" style={{ flexDirection: "row", alignItems: "center" }}>
            <input type="checkbox" checked={bulk} onChange={(e) => setBulk(e.target.checked)} />
            <span>Run across active accounts</span>
          </label>
          {bulk ? (
            <Field label="Account limit">
              <input type="number" min="1" max="100" value={limit} onChange={(e) => setLimit(e.target.value)} />
            </Field>
          ) : null}
          <div className="toolbar">
            <button className="btn primary" type="button" disabled={busy} onClick={() => onJoin(target.trim(), bulk, Number(limit) || 1)}>Join</button>
            <button className="btn ghost" type="button" disabled={busy} onClick={() => onLeave(target.trim(), bulk, Number(limit) || 1)}>Leave</button>
          </div>
        </section>
        <section className="card">
          <h2>Index</h2>
          <Field label="Filter">
            <input value={query} placeholder="Title or username" onChange={(e) => setQuery(e.target.value)} />
          </Field>
        </section>
      </div>
      <div className="table-wrap" style={{ marginTop: 12 }}>
        <table className="grid">
          <thead><tr><th>Title</th><th>Username</th><th>Seen on</th><th></th></tr></thead>
          <tbody>
            {loading ? <tr><td colSpan={4}><div className="empty">Loading index…</div></td></tr> : null}
            {!loading && !rows.length ? <tr><td colSpan={4}><div className="empty">No groups indexed yet. Run a scan.</div></td></tr> : null}
            {rows.map((group) => (
              <tr key={`${group.phone}-${group.id}`}>
                <td>{group.title}</td>
                <td>{group.username ? `@${group.username}` : "—"}</td>
                <td>+{maskPhone(group.phone)}</td>
                <td><button className="btn small ghost" type="button" onClick={() => onOpen(group)}>Open</button></td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

const TOOLS = [
  { id: "send_pv", label: "Private message" },
  { id: "comment", label: "Comment" },
  { id: "reaction", label: "Reaction" },
  { id: "poll", label: "Poll vote" },
  { id: "block", label: "Block user" },
];

function OperationsSection({ phone, ops, setOps, busy, onRun, keywords, ignored, keywordDraft, setKeywordDraft, ignoreDraft, setIgnoreDraft, onAddKeyword, onRemoveKeyword, onAddIgnored, onRemoveIgnored }) {
  const needsLink = ops.op === "reaction" || ops.op === "poll" || ops.op === "comment";
  const needsTarget = ops.op === "send_pv" || ops.op === "block";
  const needsText = ops.op === "send_pv" || ops.op === "comment";
  const patch = (key, value) => setOps((current) => ({ ...current, [key]: value }));
  return (
    <div style={{ marginTop: 12 }}>
      <header className="page-head">
        <div>
          <h2>Operations</h2>
          <p>{ops.bulk ? "Bulk runs on active accounts only." : `Runs on +${phone ? maskPhone(phone) : "no account selected"}.`}</p>
        </div>
      </header>
      <div className="split">
        <section className="card stack">
          <Field label="Operation">
            <select value={ops.op} onChange={(e) => patch("op", e.target.value)}>
              {TOOLS.map((tool) => <option key={tool.id} value={tool.id}>{tool.label}</option>)}
            </select>
          </Field>
          <label className="field" style={{ flexDirection: "row", alignItems: "center" }}>
            <input type="checkbox" checked={ops.bulk} onChange={(e) => patch("bulk", e.target.checked)} />
            <span>Bulk across active accounts</span>
          </label>
          {needsLink ? (
            <Field label="Message link">
              <input value={ops.link} placeholder="https://t.me/name/123" onChange={(e) => patch("link", e.target.value)} />
            </Field>
          ) : null}
          {ops.op === "reaction" ? (
            <Field label="Reaction">
              <select value={ops.reaction} onChange={(e) => patch("reaction", e.target.value)}>
                {["👍", "❤️", "😂", "😮", "😢", "😡"].map((emoji) => <option key={emoji} value={emoji}>{emoji}</option>)}
              </select>
            </Field>
          ) : null}
          {ops.op === "poll" ? (
            <Field label="Option number">
              <input type="number" min="1" max="20" value={ops.option} onChange={(e) => patch("option", e.target.value)} />
            </Field>
          ) : null}
          {needsTarget ? (
            <Field label={ops.op === "block" || ops.op === "send_pv" ? "User" : "Group or channel"}>
              <input value={ops.target} placeholder="@username or https://t.me/..." onChange={(e) => patch("target", e.target.value)} />
            </Field>
          ) : null}
          {needsText ? (
            <Field label={ops.op === "comment" ? "Comment" : "Message"}>
              <textarea value={ops.message} placeholder="Text sent to Telegram" onChange={(e) => patch("message", e.target.value)} />
            </Field>
          ) : null}
          {ops.bulk ? (
            <Field label="Account limit">
              <input type="number" min="1" max="100" value={ops.limit} onChange={(e) => patch("limit", e.target.value)} />
            </Field>
          ) : null}
          <button className="btn primary" type="button" disabled={busy} onClick={onRun}>{busy ? "Running…" : "Run"}</button>
          {ops.result ? <div className="result">{ops.result}</div> : null}
        </section>
        <section className="card stack">
          <h2>Monitor keywords</h2>
          <div className="toolbar">
            <input className="bare" value={keywordDraft} placeholder="Keyword" onChange={(e) => setKeywordDraft(e.target.value)} />
            <button className="btn primary" type="button" onClick={onAddKeyword}>Add</button>
          </div>
          <div className="tag-list">
            {keywords.map((word) => (
              <span className="tag" key={word}>{word}<button type="button" onClick={() => onRemoveKeyword(word)} aria-label={`Remove ${word}`}>×</button></span>
            ))}
            {!keywords.length ? <span className="sub">None saved.</span> : null}
          </div>
          <h2>Ignored users</h2>
          <div className="toolbar">
            <input className="bare" value={ignoreDraft} placeholder="User id or username" onChange={(e) => setIgnoreDraft(e.target.value)} />
            <button className="btn primary" type="button" onClick={onAddIgnored}>Ignore</button>
          </div>
          <div className="tag-list">
            {ignored.map((user) => (
              <span className="tag" key={user}>{user}<button type="button" onClick={() => onRemoveIgnored(user)} aria-label={`Remove ${user}`}>×</button></span>
            ))}
            {!ignored.length ? <span className="sub">None saved.</span> : null}
          </div>
        </section>
      </div>
    </div>
  );
}

function isErrorResult(result) {
  const value = String(result || "").toLowerCase();
  if (value.includes("error") || value === "failed") return true;
  const code = Number(value);
  return Number.isFinite(code) && code >= 400;
}

function isSuccessResult(result) {
  const value = String(result || "").toLowerCase();
  if (value.startsWith("success") || value === "started") return true;
  const code = Number(value);
  return Number.isFinite(code) && code >= 200 && code < 400;
}

function resultClass(result) {
  if (isErrorResult(result)) return "failed";
  if (isSuccessResult(result)) return "active";
  return "";
}

export function LogsPage({ events, jobs, loading }) {
  const [query, setQuery] = useState("");
  const [filter, setFilter] = useState("all");
  const q = query.trim().toLowerCase();
  const rows = events.filter((event) => {
    const result = String(event.result || "").toLowerCase();
    if (filter === "errors" && !isErrorResult(result)) return false;
    if (filter === "success" && !isSuccessResult(result)) return false;
    if (!q) return true;
    return `${event.action} ${event.target} ${event.result} ${event.detail} ${event.error}`.toLowerCase().includes(q);
  });
  return (
    <div className="page">
      <header className="page-head">
        <div>
          <h1>Logs</h1>
          <p>Live console activity. This page refreshes every few seconds and does not open a Telegram session.</p>
        </div>
        <input className="bare" style={{ maxWidth: 260 }} value={query} placeholder="Filter action, target, error" onChange={(e) => setQuery(e.target.value)} />
      </header>
      <div className="chips" style={{ marginBottom: 12 }}>
        {["all", "success", "errors"].map((key) => (
          <button key={key} type="button" className={`chip ${filter === key ? "active" : ""}`} onClick={() => setFilter(key)}>
            {key[0].toUpperCase() + key.slice(1)}
          </button>
        ))}
        <span className="sub">{loading ? "Refreshing…" : `${rows.length} lines`}</span>
      </div>
      {jobs.length ? (
        <section className="card" style={{ marginBottom: 12 }}>
          <h2>Background jobs</h2>
          {jobs.map((job) => (
            <p key={job.id}>{job.type} · {job.target || "—"} · {job.state}{job.success_count != null ? ` · ${job.success_count} ok` : ""}{job.fail_count != null ? ` · ${job.fail_count} failed` : ""}{job.error ? ` · ${job.error}` : ""}</p>
          ))}
        </section>
      ) : null}
      <div className="table-wrap">
        <table className="grid">
          <thead>
            <tr>
              <th>Time</th>
              <th>Action</th>
              <th>Target</th>
              <th>Result</th>
              <th>Detail</th>
            </tr>
          </thead>
          <tbody>
            {!rows.length ? <tr><td colSpan={5}><div className="empty">No log lines yet. Use the console and they will show up here.</div></td></tr> : null}
            {rows.map((event, index) => (
              <tr key={`${event.time}-${event.action}-${index}`}>
                <td>{event.time}</td>
                <td>{event.action}</td>
                <td>{event.target}</td>
                <td><em className={`badge ${resultClass(event.result)}`}>{event.result}</em></td>
                <td>{event.detail || event.error || (event.duration_ms ? `${event.duration_ms} ms` : "")}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}

export function SettingsPage({
  templates, draft, setDraft, onSave, onUse, onRemove, accounts, phone,
  sendEnter, time12h, notifyOn, sessions, onSendEnter, onTime12h, onNotify, onClearCache, onLoadSessions,
}) {
  const tokenReady = Boolean(window.__WEB_API_TOKEN__ || localStorage.getItem("tg_api_token"));
  return (
    <div className="page">
      <header className="page-head">
        <div>
          <h1>Settings</h1>
          <p>Console preferences stored in this browser. Account data stays on the server.</p>
        </div>
      </header>
      <div className="split">
        <section className="card stack">
          <h2>Reply templates</h2>
          <Field label="New template">
            <textarea value={draft} placeholder="Saved text you can send from a chat" onChange={(e) => setDraft(e.target.value)} />
          </Field>
          <button className="btn primary" type="button" onClick={onSave}>Save template</button>
          {templates.map((template, index) => (
            <div className="toolbar" key={`${index}-${template.slice(0, 12)}`}>
              <button className="btn ghost" type="button" onClick={() => onUse(template)}>{template}</button>
              <button className="btn small danger" type="button" onClick={() => onRemove(index)}>Remove</button>
            </div>
          ))}
          {!templates.length ? <p>No templates yet.</p> : null}
        </section>
        <section className="card">
          <h2>Connection</h2>
          <p>API token {tokenReady ? "is loaded for this browser." : "is missing. Open /dashboard/ after the bot starts."}</p>
          <p>{accounts} accounts in the catalog. Selected +{phone ? maskPhone(phone) : "none"}.</p>
          <p>Logout in the sidebar only clears the selected account in this browser. It does not delete a session.</p>
        </section>
      </div>
      <div className="split" style={{ marginTop: 16 }}>
        <section className="card stack">
          <h2>Chat</h2>
          <Toggle on={Boolean(sendEnter)} onChange={(value) => onSendEnter?.(value)} label="Send with Enter (Shift+Enter for a new line)" />
          <Toggle on={Boolean(time12h)} onChange={(value) => onTime12h?.(value)} label="12-hour time" />
        </section>
        <section className="card stack">
          <h2>Notifications</h2>
          <Toggle on={Boolean(notifyOn)} onChange={(value) => onNotify?.(value)} label="Browser notifications and unread title badge" />
          <h2>Data</h2>
          <button className="btn ghost" type="button" onClick={onClearCache}>Clear media cache</button>
        </section>
      </div>
      <section className="card stack" style={{ marginTop: 16 }}>
        <h2>Sessions</h2>
        <p>Read-only list of active Telegram authorizations for the selected account.</p>
        <button className="btn ghost" type="button" onClick={onLoadSessions}>Load sessions</button>
        {(sessions || []).map((item) => (
          <div className="toolbar" key={item.hash || `${item.device}-${item.ip}`}>
            <span>{item.current ? "This device" : item.device || "Session"} · {item.platform} · {item.ip} · {item.country}</span>
          </div>
        ))}
      </section>
    </div>
  );
}

const SCRAPE_MODES = [
  ["all", "All members"],
  ["group_id", "By group id"],
  ["24h", "Active 24h"],
  ["weekly", "Weekly"],
  ["hidden", "Hidden"],
  ["voicechat", "Voice chat"],
  ["specific_phone", "Specific account"],
];

export function ExtractionPage({ phone, suite, busy, job, form, setForm, onScrape, onClear, onContacts, contacts, contactsLoading, contactsError, onRefreshContacts, onOpenContact }) {
  return (
    <div className="page">
      <header className="page-head">
        <div>
          <h1>Extraction</h1>
          <p>{suite?.scraped ?? 0} scraped profiles. Same scrapers as the Telegram Console.</p>
        </div>
        <button className="btn ghost" type="button" disabled={busy} onClick={onClear}>Clear scraped</button>
      </header>
      <div className="split">
        <section className="card stack">
          <h2>Scrape a group</h2>
          <Field label="Group link or id">
            <input value={form.target} placeholder="https://t.me/group or -100..." onChange={(e) => setForm({ ...form, target: e.target.value })} />
          </Field>
          <Field label="Mode">
            <select value={form.mode} onChange={(e) => setForm({ ...form, mode: e.target.value })}>
              {SCRAPE_MODES.map(([id, label]) => <option key={id} value={id}>{label}</option>)}
            </select>
          </Field>
          {form.mode === "specific_phone" ? (
            <Field label="Account phone">
              <input value={form.scrapePhone || ""} placeholder={phone || "+91..."} onChange={(e) => setForm({ ...form, scrapePhone: e.target.value })} />
            </Field>
          ) : null}
          <button className="btn primary" type="button" disabled={busy} onClick={onScrape}>{busy ? "Starting…" : "Start scrape"}</button>
          {job?.type === "scrape" ? <p>Job {String(job.id || "").slice(0, 8)} · {job.state}{job.extracted != null ? ` · ${job.extracted} saved` : ""}</p> : null}
        </section>
        <section className="card stack">
          <h2>Contact scrape</h2>
          <Field label="Phone">
            <input value={form.contactPhone || ""} placeholder={phone || "+91..."} onChange={(e) => setForm({ ...form, contactPhone: e.target.value })} />
          </Field>
          <button className="btn ghost" type="button" disabled={busy} onClick={onContacts}>Export contacts</button>
          {Array.isArray(form.contacts) && form.contacts.length ? (
            <div className="log">{form.contacts.slice(0, 40).map((row) => `${row.name} ${row.username ? `@${row.username}` : row.phone || ""}`).join("\n")}</div>
          ) : null}
        </section>
      </div>
      <AddressBook phone={phone} contacts={contacts} loading={contactsLoading} error={contactsError} onRefresh={onRefreshContacts} onOpen={onOpenContact} />
      <AuditSection />
    </div>
  );
}

const AUDIT_BUCKETS = [
  ["A", "A · ready"],
  ["B", "B · good"],
  ["C", "C · weak"],
  ["D", "D · poor"],
  ["unscored", "Unscored"],
];

const AUDIT_STATUS = [
  ["scored", "Scored"],
  ["needs_rescrape", "Needs rescrape"],
];

const AUDIT_SPAMBOT = [
  ["free", "Free"],
  ["limited", "Limited"],
  ["unknown", "Unknown"],
];

const AUDIT_ACCESS = [
  ["any", "All accounts"],
  ["admin", "Admin of a group"],
  ["owner", "Owner of a group"],
  ["either", "Any group access"],
  ["both", "Admin and owner"],
  ["neither", "Neither"],
];

const AUDIT_FIELD_OPTIONS = [
  ["phone", "Phone"],
  ["first_name", "First name"],
  ["last_name", "Last name"],
  ["username", "Username"],
  ["user_id", "User ID"],
  ["phone_country", "Country"],
  ["account_age_days", "Age (days)"],
  ["account_age_source", "Age source"],
  ["spambot_status", "SpamBot"],
  ["restricted_until", "Restricted until"],
  ["last_online", "Last online"],
  ["last_online_days", "Last online (days)"],
  ["status", "Status"],
  ["session_valid", "Session valid"],
  ["data_completeness", "Completeness"],
  ["premium", "Premium"],
  ["has_2fa", "2FA"],
  ["has_profile_photo", "Photo"],
  ["bio", "Bio"],
  ["has_bio_link", "Bio link"],
  ["is_owner_of_group", "Owner of group"],
  ["is_admin_of_group", "Admin of group"],
  ["owned_groups", "Owned groups"],
  ["admin_in_groups", "Admin groups"],
  ["is_owner_of_channel", "Owner of channel"],
  ["is_admin_of_channel", "Admin of channel"],
  ["owned_channels", "Owned channels"],
  ["admin_in_channels", "Admin channels"],
  ["admin_rights_flags", "Admin rights"],
  ["contacts_total", "Contacts"],
  ["contacts_with_username", "Contacts w/ username"],
  ["mutual_contacts", "Mutual contacts"],
  ["dialogs_total", "Dialogs"],
  ["groups_total", "Groups"],
  ["channels_total", "Channels"],
  ["bots_total", "Bots"],
  ["largest_group_size", "Largest group"],
  ["total_reach", "Reach"],
  ["messages_total", "Messages"],
  ["messages_outgoing", "Outgoing"],
  ["messages_sample_size", "Message sample"],
  ["messages_total_partial", "Messages partial"],
  ["media_total", "Media"],
  ["media_photo", "Photos"],
  ["media_video", "Videos"],
  ["media_doc", "Docs"],
  ["media_voice", "Voice"],
  ["saved_messages_items", "Saved items"],
  ["pii_hits", "PII hits"],
  ["pii_docs", "PII docs"],
  ["bot_tokens_present", "Bot tokens"],
  ["number_owned_by_operator", "Operator owned"],
  ["username_quality", "Username quality"],
  ["niche_tags", "Niches"],
  ["scraped_at", "Scraped at"],
  ["account_id", "Account ID"],
];

const DEFAULT_AUDIT_FIELDS = [
  "spambot_status", "data_completeness", "is_admin_of_group",
  "is_owner_of_group", "last_online_days", "status",
];

const AUDIT_FIELD_LABELS = Object.fromEntries(AUDIT_FIELD_OPTIONS);

// The raw account row carries the registry session status, not the score status.
const AUDIT_DETAIL_LABELS = { status: "Session status" };

const AUDIT_LINK_FIELDS = [
  ["owned_group_links", "Owned groups"],
  ["admin_group_links", "Groups where admin"],
  ["owned_channel_links", "Owned channels"],
  ["admin_channel_links", "Channels where admin"],
];

// Group links open the dashboard inbox in a new tab, using this account's
// own Telegram session, and select the matching chat.
function dashboardChatUrl(phone, item) {
  if (!phone || !item || item.chat_id == null || item.chat_id === "") return "";
  const params = new URLSearchParams({
    tab: "inbox",
    phone: String(phone),
    chat: String(item.chat_id),
  });
  if (item.title) params.set("title", String(item.title));
  return `/dashboard/?${params.toString()}`;
}

function ManagedLinks({ field, label, items, emptyText, phone }) {
  const list = Array.isArray(items) ? items : [];
  if (!list.length && !emptyText) return null;
  const openInNewTab = (event, href) => {
    event.preventDefault();
    event.stopPropagation();
    const win = window.open(href, "_blank");
    if (win) {
      try {
        win.opener = null;
      } catch {
        /* ignore cross-origin opener restrictions */
      }
    } else {
      // Popup blocked: still take the user to the group instead of doing nothing.
      window.location.assign(href);
    }
  };
  return (
    <div className="stack" style={{ gap: 6 }}>
      <strong style={{ fontSize: 13 }}>{label}{list.length ? ` (${list.length})` : ""}</strong>
      {list.length ? (
        <div className="stack" style={{ gap: 4 }}>
          {list.map((item, index) => {
            const key = `${field}-${item.chat_id ?? item.username ?? index}`;
            return (
              <div
                key={key}
                className="toolbar"
                style={{ gap: 8, flexWrap: "wrap", alignItems: "baseline" }}
              >
                {(() => {
                  const dashboardUrl = dashboardChatUrl(phone, item);
                  const href = dashboardUrl || item.link || "";
                  const title = item.title || item.link || "Untitled";
                  return (
                    <span style={{ display: "inline-flex", flexDirection: "column", gap: 1 }}>
                      {href ? (
                        <a
                          href={href}
                          target="_blank"
                          rel="noopener noreferrer"
                          onClick={(event) => openInNewTab(event, href)}
                          style={{ color: "#60a5fa", fontWeight: 600 }}
                          title={
                            dashboardUrl
                              ? "Open this group in the dashboard inbox with this account"
                              : "Open the Telegram invite link in a new tab"
                          }
                        >
                          {title}
                          <span style={{ fontSize: 11, marginLeft: 4, opacity: 0.8 }}>↗</span>
                        </a>
                      ) : (
                        <span style={{ fontWeight: 600 }}>{title}</span>
                      )}
                      {item.link ? (
                        <span style={{ color: "var(--muted)", fontSize: 11 }}>{item.link}</span>
                      ) : null}
                    </span>
                  );
                })()}
                {item.username ? (
                  <span style={{ color: "var(--muted)", fontSize: 12 }}>@{item.username}</span>
                ) : null}
                {item.participants ? (
                  <span style={{ color: "var(--muted)", fontSize: 12 }}>{item.participants} members</span>
                ) : null}
                <span style={{ color: "var(--muted)", fontSize: 11 }}>
                  {item.link
                    ? (item.link_source === "username" ? "public link" : "invite link")
                    : "link unavailable"}
                </span>
              </div>
            );
          })}
        </div>
      ) : (
        <span style={{ color: "var(--muted)", fontSize: 12 }}>{emptyText}</span>
      )}
    </div>
  );
}

function FilterChips({ options, value, onChange, allLabel = "All" }) {
  const selected = new Set(value);
  return (
    <div className="toolbar" style={{ gap: 6, flexWrap: "wrap" }}>
      <button
        type="button"
        className={`btn small ${selected.size ? "ghost" : "primary"}`}
        onClick={() => onChange([])}
      >
        {allLabel}
      </button>
      {options.map(([id, label]) => (
        <button
          key={id}
          type="button"
          className={`btn small ${selected.has(id) ? "primary" : "ghost"}`}
          onClick={() => {
            const next = new Set(selected);
            if (next.has(id)) next.delete(id);
            else next.add(id);
            onChange([...next]);
          }}
        >
          {label}
        </button>
      ))}
    </div>
  );
}

const BUCKET_COLORS = {
  A: { color: "#34d399", background: "rgba(52, 211, 153, 0.15)" },
  B: { color: "#60a5fa", background: "rgba(96, 165, 250, 0.15)" },
  C: { color: "#fbbf24", background: "rgba(251, 191, 36, 0.15)" },
  D: { color: "#f87171", background: "rgba(248, 113, 113, 0.15)" },
  unscored: { color: "#a1a1aa", background: "rgba(161, 161, 170, 0.15)" },
};

function BucketChip({ bucket }) {
  const key = bucket || "unscored";
  const style = BUCKET_COLORS[key] || BUCKET_COLORS.unscored;
  return (
    <em className="badge" style={{ ...style, textTransform: "none" }}>
      {key === "unscored" ? "unscored" : `bucket ${key}`}
    </em>
  );
}

function auditValue(value, fallback = "—") {
  if (value === null || value === undefined || value === "") return fallback;
  if (Array.isArray(value)) return value.length ? value.join(", ") : fallback;
  if (typeof value === "boolean") return value ? "yes" : "no";
  return String(value);
}

function AuditSection() {
  const [summary, setSummary] = useState(null);
  const [rows, setRows] = useState([]);
  const [total, setTotal] = useState(0);
  const [buckets, setBuckets] = useState([]);
  const [statuses, setStatuses] = useState([]);
  const [spambots, setSpambots] = useState([]);
  const [access, setAccess] = useState("any");
  const [qDraft, setQDraft] = useState("");
  const [q, setQ] = useState("");
  const [fields, setFields] = useState(DEFAULT_AUDIT_FIELDS);
  const [showFields, setShowFields] = useState(false);
  const [selected, setSelected] = useState([]);
  const [loading, setLoading] = useState(false);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState("");
  const [note, setNote] = useState("");
  const [job, setJob] = useState(null);
  const [detail, setDetail] = useState(null);

  const fieldSet = useMemo(() => new Set(fields), [fields]);
  const selectedSet = useMemo(() => new Set(selected), [selected]);
  const columns = useMemo(() => fields.filter((id) => id !== "account_id"), [fields]);

  const load = useCallback(async () => {
    setLoading(true);
    setError("");
    const [summaryRes, accountsRes] = await Promise.all([
      api.auditSummary(),
      api.auditAccounts({ buckets, statuses, spambots, access, q, limit: 500 }),
    ]);
    setLoading(false);
    if (!isOk(summaryRes)) {
      setError(failReason(summaryRes, "Could not load audit summary"));
      return;
    }
    setSummary(summaryRes);
    if (summaryRes.job?.status === "running") setJob(summaryRes.job);
    if (!isOk(accountsRes)) {
      setError(failReason(accountsRes, "Could not load audit accounts"));
      return;
    }
    setRows(Array.isArray(accountsRes.items) ? accountsRes.items : []);
    setTotal(Number(accountsRes.total) || 0);
  }, [buckets, statuses, spambots, access, q]);

  useEffect(() => { load(); }, [load]);

  useEffect(() => {
    if (job?.status !== "running") return undefined;
    const timer = setInterval(async () => {
      const res = await api.auditStatus();
      if (!isOk(res) || !res.job) return;
      setJob(res.job);
      if (res.job.status !== "running") load();
    }, 3000);
    return () => clearInterval(timer);
  }, [job?.status, load]);

  const run = useCallback(async (phase, extra = {}) => {
    setBusy(true);
    setError("");
    setNote("");
    const res = await api.auditRun({ phase, ...extra });
    setBusy(false);
    if (!isOk(res)) {
      setError(failReason(res, "Could not start the audit run"));
      return;
    }
    setJob({ status: "running", job_id: res.job_id, phases: String(phase).split(",") });
    setNote(`Started ${phase === "all" ? "all phases" : phase.toUpperCase()} · ${res.job_id}`);
  }, []);

  const openDetail = useCallback(async (accountId) => {
    const res = await api.auditAccount(accountId);
    if (!isOk(res)) {
      setError(failReason(res, "Could not load account details"));
      return;
    }
    setDetail(res);
  }, []);

  const toggleSelect = (accountId) => {
    setSelected((prev) => (
      prev.includes(accountId) ? prev.filter((id) => id !== accountId) : [...prev, accountId]
    ));
  };
  const selectAllVisible = () => {
    setSelected((prev) => Array.from(new Set([...prev, ...rows.map((row) => row.account_id)])));
  };
  const clearSelection = () => setSelected([]);
  const toggleField = (fieldId) => {
    setFields((prev) => (
      prev.includes(fieldId) ? prev.filter((id) => id !== fieldId) : [...prev, fieldId]
    ));
  };

  const collectSelected = () => {
    if (!selected.length) return;
    run("p2,p3,p4", { phones: selected, limit: selected.length });
  };
  const collectOne = () => run("p2,p3,p4", { limit: 1 });
  const mediaScan = () => run(
    "p5",
    selected.length ? { phones: selected, limit: selected.length } : { limit: 1 },
  );
  const runAll = () => run(
    "all",
    selected.length ? { phones: selected, limit: selected.length } : { limit: 1 },
  );
  // Perfect dashboard scan: force a complete rescan of every eligible account,
  // keep it read-only (no invite export), and refresh scores afterwards.
  const scanGroups = () => run("p2", {
    full: true,
    replace: true,
    export_invites: false,
  });

  const renderCell = (row, field) => {
    if (["is_admin_of_group", "is_owner_of_group", "is_admin_of_channel", "is_owner_of_channel"].includes(field)) {
      // Access flags come from collected data and are valid even when the
      // account has not been scored yet. Only show "—" when the account was
      // never collected (no collection fields present at all).
      const hasData = Number(row.data_completeness) > 0
        || row.groups_total != null || row.contacts_total != null
        || row.dialogs_total != null || row.session_valid != null
        || row.admin_in_groups != null || row.owned_groups != null;
      if (!hasData) return <span style={{ color: "var(--muted)" }}>—</span>;
      const yes = Boolean(row[field]);
      return <span style={{ color: yes ? "#34d399" : "var(--muted)" }}>{yes ? "yes" : "no"}</span>;
    }
    if (field === "data_completeness") {
      return row.data_completeness != null ? `${Math.round(Number(row.data_completeness))}%` : "—";
    }
    if (field === "last_online_days") {
      return row.last_online_days != null ? `${row.last_online_days}d` : auditValue(row.last_online);
    }
    return auditValue(row[field]);
  };

  const accessBadges = (account) => [
    ["Group owner", account.owned_groups],
    ["Group admin", account.admin_in_groups],
    ["Channel owner", account.owned_channels],
    ["Channel admin", account.admin_in_channels],
  ].map(([label, count]) => {
    const n = Number(count || 0);
    return (
      <span
        key={label}
        className="badge"
        style={n ? { color: "#34d399", background: "rgba(52, 211, 153, 0.15)" } : undefined}
      >
        {label}: {n ? `yes · ${n}` : "no"}
      </span>
    );
  });

  const counts = summary?.counts || {};
  const spambot = summary?.spambot || {};
  const accessCounts = summary?.access || {};
  const running = job?.status === "running";
  const allVisibleSelected = rows.length > 0 && rows.every((row) => selectedSet.has(row.account_id));

  return (
    <section className="card stack" style={{ marginTop: 12 }}>
      <div className="toolbar" style={{ justifyContent: "space-between" }}>
        <div>
          <h2>Account audit</h2>
          <p>Read-only scoring. Phones and details are shown exactly as observed.</p>
        </div>
        <div className="toolbar" style={{ flexWrap: "wrap" }}>
          <button className="btn ghost small" type="button" disabled={loading} onClick={load}>
            {loading ? "Loading…" : "Refresh"}
          </button>
          <button className="btn primary small" type="button" disabled={busy || running} onClick={() => run("p1")}>Build registry</button>
          <button className="btn primary small" type="button" disabled={busy || running} onClick={collectOne}>Collect 1 account</button>
          <button
            className="btn primary small"
            type="button"
            disabled={busy || running || !selected.length}
            onClick={collectSelected}
          >
            Collect selected ({selected.length})
          </button>
          <button className="btn ghost small" type="button" disabled={busy || running} onClick={() => run("p3")}>Rescore</button>
          <button className="btn ghost small" type="button" disabled={busy || running} onClick={() => run("p4")}>Export</button>
          <button className="btn ghost small" type="button" disabled={busy || running} onClick={mediaScan}>Media scan</button>
          <button className="btn ghost small" type="button" disabled={busy || running} onClick={() => run("p6")}>Entities</button>
          <button className="btn primary small" type="button" disabled={busy || running} onClick={scanGroups}>Scan group access</button>
          <button className="btn primary small" type="button" disabled={busy || running} onClick={runAll}>Run all</button>
        </div>
      </div>

      <div className="toolbar">
        <span className="badge active">A {counts.A || 0}</span>
        <span className="badge" style={BUCKET_COLORS.B}>B {counts.B || 0}</span>
        <span className="badge" style={BUCKET_COLORS.C}>C {counts.C || 0}</span>
        <span className="badge" style={BUCKET_COLORS.D}>D {counts.D || 0}</span>
        <span className="badge" style={BUCKET_COLORS.unscored}>unscored {counts.unscored || 0}</span>
        <span style={{ color: "var(--muted)", fontSize: 13 }}>
          free {spambot.free || 0} · limited {spambot.limited || 0} · unknown {spambot.unknown || 0}
          {" · "}any group access {accessCounts.either || 0} · admin {accessCounts.admin || 0} · owner {accessCounts.owner || 0} · both {accessCounts.both || 0} · neither {accessCounts.neither || 0}
          {" · "}completeness {summary?.data_completeness_avg ?? 0}%
        </span>
      </div>

      <div className="toolbar" style={{ gap: 8, alignItems: "center" }}>
        <span style={{ color: "var(--muted)", fontSize: 12, minWidth: 52 }}>Bucket</span>
        <FilterChips options={AUDIT_BUCKETS} value={buckets} onChange={setBuckets} allLabel="All buckets" />
      </div>

      <div className="toolbar" style={{ gap: 8, alignItems: "center" }}>
        <span style={{ color: "var(--muted)", fontSize: 12, minWidth: 52 }}>Status</span>
        <FilterChips options={AUDIT_STATUS} value={statuses} onChange={setStatuses} allLabel="All statuses" />
      </div>

      <div className="toolbar" style={{ gap: 8, alignItems: "center" }}>
        <span style={{ color: "var(--muted)", fontSize: 12, minWidth: 52 }}>SpamBot</span>
        <FilterChips options={AUDIT_SPAMBOT} value={spambots} onChange={setSpambots} allLabel="All" />
        <span style={{ color: "var(--muted)", fontSize: 12, marginLeft: 12 }}>Group access</span>
        <select className="bare" value={access} onChange={(e) => setAccess(e.target.value)}>
          {AUDIT_ACCESS.map(([id, label]) => <option key={id} value={id}>{label}</option>)}
        </select>
      </div>

      <div className="toolbar">
        <input
          className="bare"
          style={{ minWidth: 220 }}
          value={qDraft}
          placeholder="Phone, name, @username or reason"
          onChange={(e) => setQDraft(e.target.value)}
          onKeyDown={(e) => { if (e.key === "Enter") setQ(qDraft.trim()); }}
        />
        <button className="btn ghost small" type="button" onClick={() => setQ(qDraft.trim())}>Search</button>
        <span style={{ color: "var(--muted)", fontSize: 13 }}>{total} accounts</span>
        {selected.length ? (
          <>
            <span className="badge active">{selected.length} selected</span>
            <button className="btn ghost small" type="button" onClick={clearSelection}>Clear selection</button>
          </>
        ) : null}
        <span style={{ flex: 1 }} />
        <button
          className={`btn small ${showFields ? "primary" : "ghost"}`}
          type="button"
          onClick={() => setShowFields((value) => !value)}
        >
          Columns ({fields.length})
        </button>
        {["A", "B", "C", "D", "unscored"].map((id) => (
          <a key={id} className="btn ghost small" href={api.auditExportUrl(id)} download={`bucket_${id}.csv`}>CSV {id}</a>
        ))}
      </div>

      {showFields ? (
        <div className="card stack" style={{ padding: 12, background: "rgba(255, 255, 255, 0.03)" }}>
          <div className="toolbar" style={{ justifyContent: "space-between" }}>
            <strong>Columns &amp; detail fields</strong>
            <div className="toolbar">
              <button className="btn ghost small" type="button" onClick={() => setFields(DEFAULT_AUDIT_FIELDS)}>Default</button>
              <button className="btn ghost small" type="button" onClick={() => setFields(AUDIT_FIELD_OPTIONS.map(([id]) => id))}>All fields</button>
              <button className="btn ghost small" type="button" onClick={() => setFields([])}>Clear</button>
            </div>
          </div>
          <div style={{ display: "grid", gridTemplateColumns: "repeat(auto-fill, minmax(190px, 1fr))", gap: 6 }}>
            {AUDIT_FIELD_OPTIONS.map(([id, label]) => (
              <label key={id} style={{ display: "flex", gap: 6, alignItems: "center", fontSize: 12 }}>
                <input type="checkbox" checked={fieldSet.has(id)} onChange={() => toggleField(id)} />
                {label}
              </label>
            ))}
          </div>
          <p style={{ color: "var(--muted)", fontSize: 12 }}>
            Selected fields control both the table columns and the details drawer.
            Account, Bucket and Score always stay visible.
          </p>
        </div>
      ) : null}

      {job?.progress && (running || Number(job.progress.scanned) > 0) ? (
        <div className="stack" style={{ gap: 6 }}>
          <div style={{ display: "flex", justifyContent: "space-between", gap: 12, fontSize: 12, color: "var(--muted)" }}>
            <strong style={{ color: "var(--text)" }}>
              {job.progress.scanned} / {job.progress.total} accounts scanned
            </strong>
            <span>
              passed <span style={{ color: "#34d399" }}>{job.progress.passed}</span>
              {" · "}failed <span style={{ color: "var(--danger)" }}>{job.progress.failed}</span>
              {" · "}{job.progress.percent}%
            </span>
          </div>
          <div style={{ height: 8, borderRadius: 999, background: "rgba(255,255,255,0.08)", overflow: "hidden" }}>
            <div
              style={{
                height: "100%",
                width: `${job.progress.percent}%`,
                background: "linear-gradient(90deg, #34d399, #60a5fa)",
                transition: "width 300ms ease",
              }}
            />
          </div>
        </div>
      ) : null}

      {running ? (
        <div className="log">
          {`Audit job ${job.job_id || ""} · ${job.status} · phases ${(job.phases || []).join(", ")}`}
          {job.error ? `\n${job.error}` : ""}
          {job.results && Object.keys(job.results).length ? `\n${JSON.stringify(job.results)}` : ""}
        </div>
      ) : null}
      {note ? <p>{note}</p> : null}
      {error ? <p style={{ color: "var(--danger)" }}>{error}</p> : null}

      <div className="table-wrap">
        <table className="grid">
          <thead>
            <tr>
              <th style={{ width: 34 }}>
                <input
                  type="checkbox"
                  title="Select all visible accounts"
                  checked={allVisibleSelected}
                  onChange={(e) => (e.target.checked ? selectAllVisible() : clearSelection())}
                />
              </th>
              <th>Account</th><th>Bucket</th><th>Score</th>
              {columns.map((id) => <th key={id}>{AUDIT_FIELD_LABELS[id] || id}</th>)}
              <th></th>
            </tr>
          </thead>
          <tbody>
            {loading ? <tr><td colSpan={5 + columns.length}><div className="empty">Loading audit…</div></td></tr> : null}
            {!loading && !rows.length ? (
              <tr><td colSpan={5 + columns.length}><div className="empty">No audit rows match these filters.</div></td></tr>
            ) : null}
            {rows.map((row) => (
              <tr key={row.account_id}>
                <td>
                  <input
                    type="checkbox"
                    checked={selectedSet.has(row.account_id)}
                    onChange={() => toggleSelect(row.account_id)}
                  />
                </td>
                <td>
                  <div>{row.phone || row.account_id}</div>
                  <div style={{ color: "var(--muted)", fontSize: 12 }}>
                    {[row.first_name, row.last_name].filter(Boolean).join(" ") || "—"}
                    {row.username ? ` · @${row.username}` : ""}
                  </div>
                </td>
                <td><BucketChip bucket={row.bucket} /></td>
                <td>{row.bucket ? row.score : "—"}</td>
                {columns.map((id) => <td key={id}>{renderCell(row, id)}</td>)}
                <td><button className="btn small ghost" type="button" onClick={() => openDetail(row.account_id)}>Details</button></td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      {detail ? (
        <div className="modal" onClick={() => setDetail(null)}>
          <div className="modal-card wide" onClick={(e) => e.stopPropagation()}>
            <div className="modal-h">
              <h3>{detail.account?.phone || detail.score?.account_id || "Account"}</h3>
              <button type="button" onClick={() => setDetail(null)}>×</button>
            </div>
            <div className="modal-b stack">
              {detail.score ? (
                <>
                  <div className="toolbar">
                    <BucketChip bucket={detail.score.bucket} />
                    <strong>{detail.score.score}/100</strong>
                    <span style={{ color: "var(--muted)" }}>
                      {auditValue(detail.score.status)} · completeness {detail.score.data_completeness}%
                    </span>
                  </div>
                  <div className="toolbar">
                    {Object.entries(detail.score.category_scores || {}).map(([name, value]) => (
                      <span key={name} className="badge">{name} {value}</span>
                    ))}
                  </div>
                  {detail.score.reasons?.length ? <div className="log">{detail.score.reasons.join("\n")}</div> : null}
                  {detail.score.penalties?.length ? <div className="log">{detail.score.penalties.join("\n")}</div> : null}
                  {detail.score.overrides?.length ? <div className="log">{detail.score.overrides.join("\n")}</div> : null}
                </>
              ) : <p>Not scored yet.</p>}
              {detail.account ? (
                <>
                  <div className="toolbar" style={{ flexWrap: "wrap" }}>{accessBadges(detail.account)}</div>
                  <p style={{ color: "var(--muted)", fontSize: 12, margin: 0 }}>
                    Group titles open the dashboard inbox in a new tab, using this
                    account&apos;s own Telegram session, with the group already selected.
                    The t.me link under each title is the raw invite link.
                  </p>
                  <div className="stack" style={{ gap: 10 }}>
                    <ManagedLinks
                      field="owned_group_links"
                      label="Owned group links"
                      items={detail.account.owned_group_links}
                      phone={detail.account.account_id}
                      emptyText={
                        Number(detail.account.owned_groups || 0) > 0
                          ? "Links were not collected for this row yet — re-collect the account to populate them."
                          : "No owned groups."
                      }
                    />
                    <ManagedLinks
                      field="admin_group_links"
                      label="Group admin links"
                      items={detail.account.admin_group_links}
                      phone={detail.account.account_id}
                      emptyText={
                        Number(detail.account.admin_in_groups || 0) > 0
                          ? "Links were not collected for this row yet — re-collect the account to populate them."
                          : "Not an admin of any group."
                      }
                    />
                    <ManagedLinks
                      field="owned_channel_links"
                      label="Owned channel links"
                      items={detail.account.owned_channel_links}
                      phone={detail.account.account_id}
                    />
                    <ManagedLinks
                      field="admin_channel_links"
                      label="Channel admin links"
                      items={detail.account.admin_channel_links}
                      phone={detail.account.account_id}
                    />
                  </div>
                  <div className="toolbar" style={{ justifyContent: "space-between" }}>
                    <span style={{ color: "var(--muted)", fontSize: 12 }}>
                      Showing selected fields only. Use Columns to change them.
                    </span>
                    <button
                      className="btn ghost small"
                      type="button"
                      onClick={() => setFields(AUDIT_FIELD_OPTIONS.map(([id]) => id))}
                    >
                      Show all fields
                    </button>
                  </div>
                  <div className="table-wrap">
                    <table className="grid">
                      <tbody>
                        {Object.entries(detail.account)
                          .filter(([key]) => fieldSet.has(key) && ![
                            "schema_version", "collection_errors",
                            ...AUDIT_LINK_FIELDS.map(([id]) => id),
                          ].includes(key))
                          .map(([key, value]) => (
                            <tr key={key}>
                              <td style={{ color: "var(--muted)" }}>{AUDIT_DETAIL_LABELS[key] || AUDIT_FIELD_LABELS[key] || key}</td>
                              <td>{auditValue(value)}</td>
                            </tr>
                          ))}
                      </tbody>
                    </table>
                  </div>
                </>
              ) : null}
            </div>
          </div>
        </div>
      ) : null}
    </section>
  );
}

export function CampaignsPage({
  suite, busy, job, form, setForm, dmReport,
  onAdd, onHaltAdd, onDm, onHaltDm, onVoice, onHaltVoice, onFlood, onDmStatus, operations,
}) {
  const engines = suite?.engines || {};
  return (
    <div className="page">
      <header className="page-head">
        <div>
          <h1>Campaigns</h1>
          <p>Adder {engines.adder ? "running" : "idle"} · DM {engines.dm ? "running" : "idle"} · Voice {engines.voice ? "running" : "idle"}</p>
        </div>
      </header>
      <div className="split">
        <section className="card stack">
          <h2>Add members</h2>
          <Field label="Target group">
            <input value={form.addTarget} placeholder="https://t.me/group" onChange={(e) => setForm({ ...form, addTarget: e.target.value })} />
          </Field>
          <Field label="Workers (optional)">
            <input type="number" min="1" max="200" value={form.workers} onChange={(e) => setForm({ ...form, workers: e.target.value })} />
          </Field>
          <Toggle label="Direct-fall (no proxy, one by one)" on={Boolean(form.directfall)} disabled={busy} onChange={(on) => setForm({ ...form, directfall: on })} />
          <div className="toolbar">
            <button className="btn primary" type="button" disabled={busy} onClick={onAdd}>Start adder</button>
            <button className="btn danger" type="button" disabled={busy} onClick={onHaltAdd}>Halt adder</button>
          </div>
          <Field label="Floodcheck link">
            <input value={form.floodTarget || ""} placeholder="https://t.me/group" onChange={(e) => setForm({ ...form, floodTarget: e.target.value })} />
          </Field>
          <button className="btn ghost" type="button" disabled={busy} onClick={onFlood}>Run floodcheck</button>
          {job?.type === "floodcheck" && Array.isArray(job.results) ? (
            <div className="log">{job.results.map((row) => `+${row.phone} → ${row.verdict}`).join("\n")}</div>
          ) : null}
        </section>
        <section className="card stack">
          <h2>Voice cluster</h2>
          <Field label="Target group">
            <input value={form.voiceTarget} placeholder="https://t.me/group" onChange={(e) => setForm({ ...form, voiceTarget: e.target.value })} />
          </Field>
          <Field label="Account count">
            <input type="number" min="1" max="200" value={form.voiceCount} onChange={(e) => setForm({ ...form, voiceCount: e.target.value })} />
          </Field>
          <div className="toolbar">
            <button className="btn primary" type="button" disabled={busy} onClick={onVoice}>Start voice</button>
            <button className="btn danger" type="button" disabled={busy} onClick={onHaltVoice}>Stop voice</button>
          </div>
        </section>
      </div>
      <section className="card stack" style={{ marginTop: 12 }}>
        <h2>Direct messages</h2>
        <Toggle label="All scraped groups" on={Boolean(form.dmAll)} disabled={busy} onChange={(on) => setForm({ ...form, dmAll: on, dmGroup: on ? "" : form.dmGroup })} />
        {!form.dmAll ? (
          <Field label="Scraped group name or @username">
            <input value={form.dmGroup || ""} placeholder="Group name from scrape, or @user" onChange={(e) => setForm({ ...form, dmGroup: e.target.value })} />
          </Field>
        ) : null}
        <Field label="Message">
          <textarea value={form.dmText} placeholder="Campaign text" onChange={(e) => setForm({ ...form, dmText: e.target.value })} />
        </Field>
        <Field label="Limit">
          <input type="number" min="1" max="5000" value={form.dmLimit} onChange={(e) => setForm({ ...form, dmLimit: e.target.value })} />
        </Field>
        <div className="toolbar">
          <button className="btn primary" type="button" disabled={busy} onClick={onDm}>Start DMs</button>
          <button className="btn danger" type="button" disabled={busy} onClick={onHaltDm}>Halt DMs</button>
          <button className="btn ghost" type="button" disabled={busy} onClick={onDmStatus}>DM status</button>
        </div>
        {dmReport ? <div className="log">{dmReport}</div> : null}
        {job && ["adder", "dm", "voice", "floodcheck"].includes(job.type) ? <p>Job {String(job.id || "").slice(0, 8)} · {job.type} · {job.state}</p> : null}
      </section>
      <OperationsSection {...operations} />
    </div>
  );
}

export function MonitoringPage({
  phone, busy, onRefresh, suite, otp, setOtp, onOtp, onWaitOtp, onAuditor, onScanProxies, onUseProxy, onLive, onProxyModule,
  freeProxy, onRefreshFreeProxies,
}) {
  const progress = freeProxy?.progress || suite?.proxy?.free?.progress || {};
  const healthy = freeProxy?.healthy ?? suite?.proxy?.free?.healthy ?? suite?.proxy?.healthy ?? 0;
  const status = String(progress.status || "idle");
  const refreshing = ["scraping", "testing", "saving"].includes(status);
  const tested = Number(progress.tested || 0);
  const total = Number(progress.total || 0);
  const pct = total > 0 ? Math.max(tested > 0 ? 1 : 0, Math.min(100, Math.round(Number(progress.percent || 0)))) : 0;
  const log = Array.isArray(progress.log) ? progress.log : [];
  return (
    <div className="page">
      <header className="page-head">
        <div>
          <h1>Monitoring</h1>
          <p>Auditor {suite?.auditor_on ? "on" : "paused"} · Live {suite?.live_on ? "on" : "off"} · Proxy {suite?.proxy?.provider || "—"}</p>
        </div>
        <button className="btn ghost" type="button" onClick={onRefresh}>Refresh</button>
      </header>
      <div className="split">
        <section className="card stack">
          <h2>Toggles</h2>
          <Toggle label="Auditor / health checks" on={Boolean(suite?.auditor_on)} disabled={busy} onChange={(on) => onAuditor(!on)} />
          <Toggle label="Live monitor (5s refresh)" on={Boolean(suite?.live_on)} disabled={busy} onChange={onLive} />
          <Toggle
            label={suite?.proxy?.provider === "free" ? "Using free proxies" : "Using Decodo"}
            on={suite?.proxy?.provider === "decodo"}
            disabled={busy}
            onChange={(on) => onUseProxy(on ? "decodo" : "free")}
          />
          <button className="btn ghost" type="button" disabled={busy} onClick={onScanProxies}>Scan proxies</button>
          {suite?.live_on && suite?.live_bar ? <div className="log">{suite.live_bar}</div> : null}
        </section>
        <section className="card stack">
          <h2>OTP</h2>
          <Field label="Phone">
            <input value={otp.phone} placeholder={phone || "+91..."} onChange={(e) => setOtp({ ...otp, phone: e.target.value })} />
          </Field>
          <Field label="Wait seconds">
            <input type="number" min="5" max="180" value={otp.duration || "30"} onChange={(e) => setOtp({ ...otp, duration: e.target.value })} />
          </Field>
          <div className="toolbar">
            <button className="btn ghost" type="button" disabled={busy} onClick={onOtp}>Latest log</button>
            <button className="btn ghost" type="button" disabled={busy} onClick={onWaitOtp}>Wait for new</button>
          </div>
          {otp.result ? <p>{otp.result}</p> : null}
        </section>
      </div>
      <section className="card stack" style={{ marginTop: 12 }}>
        <div className="page-head">
          <div>
            <h2>Free proxy pool</h2>
            <p>{progress.phase || (status === "cached" ? "Loaded from the saved pool" : "Idle")}</p>
          </div>
          <button className="btn primary" type="button" disabled={refreshing} onClick={onRefreshFreeProxies}>
            {refreshing ? "Refreshing…" : "Refresh free proxy pool"}
          </button>
        </div>
        <div className="stats">
          <div className="stat"><span>Working / saved</span><b>{progress.pool ?? progress.working ?? healthy}</b></div>
          <div className="stat"><span>Tested</span><b>{total ? `${tested}/${total}` : "—"}</b></div>
          <div className="stat"><span>Failed</span><b>{progress.failed ?? 0}</b></div>
          <div className="stat"><span>Scraped</span><b>{progress.scraped ?? 0}</b></div>
        </div>
        {total > 0 || refreshing ? (
          <div className={`load-bar${refreshing && !total ? " busy" : ""}`} role="progressbar" aria-valuemin={0} aria-valuemax={total || undefined} aria-valuenow={total ? tested : undefined}>
            <span>{status}{progress.sources_total ? ` · lists ${progress.sources_done || 0}/${progress.sources_total}` : ""}{total ? ` · ${pct}%` : ""}</span>
            <i><b style={total ? { width: `${pct}%` } : undefined} /></i>
          </div>
        ) : null}
        {progress.error ? <p>{progress.error}</p> : null}
        {log.length ? <div className="log" style={{ maxHeight: 280 }}>{log.join("\n")}</div> : null}
      </section>
      <section className="card stack" style={{ marginTop: 12 }}>
        <h2>Per-module proxy</h2>
        <div className="split">
          <Field label="Module">
            <input value={otp.module || ""} placeholder="adder, dmsender, scraper, videochat" onChange={(e) => setOtp({ ...otp, module: e.target.value })} />
          </Field>
          <Field label="Provider">
            <select value={otp.moduleAction || "decodo"} onChange={(e) => setOtp({ ...otp, moduleAction: e.target.value })}>
              <option value="decodo">decodo</option>
              <option value="free">free</option>
              <option value="reset">reset</option>
            </select>
          </Field>
        </div>
        <button className="btn ghost" type="button" disabled={busy} onClick={onProxyModule}>Apply override</button>
        <p>Default {suite?.proxy?.routing?.default_provider || suite?.proxy?.provider || "—"} · healthy {suite?.proxy?.healthy ?? 0}</p>
      </section>
    </div>
  );
}
