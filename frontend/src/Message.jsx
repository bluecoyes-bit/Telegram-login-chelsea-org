import { useState } from "react";
import { formatTime, normalizeMessage, api } from "./api";
import { authedUrl } from "./hooks/useMedia.js";

function renderEntities(text, entities, onRoute) {
  if (!text) return null;
  if (!entities?.length) {
    const parts = [];
    const re = /(https?:\/\/[^\s]+)|(@[a-zA-Z0-9_]{5,32})/gi;
    let last = 0;
    let match;
    while ((match = re.exec(text))) {
      if (match.index > last) parts.push(text.slice(last, match.index));
      const token = match[0];
      parts.push(
        <button
          key={`${match.index}-${token}`}
          type="button"
          className="inline-link"
          onClick={(e) => {
            e.stopPropagation();
            onRoute?.(token.replace(/^@/, ""));
          }}
        >
          {token}
        </button>
      );
      last = match.index + token.length;
    }
    if (last < text.length) parts.push(text.slice(last));
    return <div className="msg-text">{parts}</div>;
  }
  const chars = Array.from(text);
  const marks = Array.from({ length: chars.length }, () => []);
  entities.forEach((ent) => {
    const start = Number(ent.offset) || 0;
    const end = start + (Number(ent.length) || 0);
    for (let i = start; i < end && i < marks.length; i += 1) marks[i].push(ent);
  });
  const parts = [];
  let i = 0;
  while (i < chars.length) {
    const key = JSON.stringify((marks[i] || []).map((e) => e.type));
    let j = i + 1;
    while (j < chars.length && JSON.stringify((marks[j] || []).map((e) => e.type)) === key) j += 1;
    const slice = chars.slice(i, j).join("");
    const ent = (marks[i] || [])[0];
    const name = ent?.type || "";
    if (name === "MessageEntityBold") parts.push(<strong key={i}>{slice}</strong>);
    else if (name === "MessageEntityItalic") parts.push(<em key={i}>{slice}</em>);
    else if (name === "MessageEntityCode" || name === "MessageEntityPre") parts.push(<code key={i}>{slice}</code>);
    else if (name === "MessageEntitySpoiler") parts.push(<span key={i} className="spoiler" onClick={(e) => e.currentTarget.classList.toggle("open")}>{slice}</span>);
    else if (name === "MessageEntityUrl" || name === "MessageEntityTextUrl" || name === "MessageEntityMention" || name === "MessageEntityHashtag" || name === "MessageEntityBotCommand") {
      parts.push(
        <button key={i} type="button" className="inline-link" onClick={(e) => { e.stopPropagation(); onRoute?.(ent.url || slice.replace(/^@/, "")); }}>
          {slice}
        </button>
      );
    } else parts.push(slice);
    i = j;
  }
  return <div className="msg-text">{parts}</div>;
}

function ButtonGrid({ rows, onPress }) {
  if (!rows?.length) return null;
  return (
    <div className="kb">
      {rows.map((row, r) => (
        <div className="kb-row" key={r}>
          {(row || []).map((btn, c) => (
            btn.kind === "url" && btn.url ? (
              <a key={c} className="kb-btn" href={btn.url} target="_blank" rel="noreferrer" onClick={(e) => e.stopPropagation()}>
                {btn.text || btn.url}
              </a>
            ) : (
              <button
                key={c}
                type="button"
                className="kb-btn"
                onClick={(e) => {
                  e.stopPropagation();
                  onPress?.(btn, r, c);
                }}
              >
                {btn.text}
              </button>
            )
          ))}
        </div>
      ))}
    </div>
  );
}

function MediaBlock({ media, phone, chatId, msgId, onPhoto }) {
  const [revealed, setRevealed] = useState(false);
  if (!media) return null;
  const type = media.type || "";
  const inline = (media.url && String(media.url).startsWith("data:")) ? media.url : "";
  const stripped = media.stripped_thumb && String(media.stripped_thumb).startsWith("data:") ? media.stripped_thumb : "";
  const preview = inline || stripped;
  const thumbUrl = phone && chatId && msgId ? api.mediaUrl(phone, chatId, msgId, "thumb") : authedUrl(media.stream_url);
  const fullUrl = phone && chatId && msgId ? api.mediaUrl(phone, chatId, msgId, "full") : authedUrl(media.stream_url ? `${media.stream_url}${media.stream_url.includes("?") ? "&" : "?"}size=full` : "");
  const shown = preview || thumbUrl || media.url || "";
  const downloadUrl = phone && chatId && msgId ? api.mediaUrl(phone, chatId, msgId, "full", { download: true, filename: media.filename || "" }) : "";
  const stop = (e) => e.stopPropagation();

  if (type === "audio") {
    return (
      <div className="msg-audio">
        <audio controls src={fullUrl || authedUrl(media.url)} preload="none" onClick={stop} />
        <div className="msg-media-foot">
          <small>{media.filename || "Audio"} {media.duration ? `· ${media.duration}s` : ""}</small>
          {downloadUrl ? <a className="media-dl" href={downloadUrl} download onClick={stop}>Download</a> : null}
        </div>
      </div>
    );
  }
  if ((type === "photo" || type === "video" || type === "gif" || type === "sticker") && (shown || fullUrl)) {
    const playing = revealed && type === "video" && fullUrl;
    return (
      <div className="msg-media">
        {playing ? (
          <video className="msg-video" controls preload="metadata" src={fullUrl} onClick={stop} />
        ) : (
          <button
            type="button"
            className={`msg-preview${type === "sticker" ? " msg-sticker" : ""}${revealed ? "" : " is-blurred"}`}
            onClick={() => {
              if (!revealed) { setRevealed(true); return; }
              onPhoto?.(fullUrl || shown, media.caption || media.filename);
            }}
            title={revealed ? "Open media" : "Click to reveal"}
          >
            {shown ? <img src={shown} alt="" className={!inline && stripped ? "is-thumb" : ""} /> : null}
            {!revealed ? <span className="media-reveal">Click to reveal</span> : type !== "photo" ? <span>{type}</span> : null}
          </button>
        )}
        {downloadUrl ? (
          <div className="msg-media-foot">
            <a className="media-dl" href={downloadUrl} download onClick={stop}>Download</a>
          </div>
        ) : null}
      </div>
    );
  }
  if ((type === "link" || media.webpage) && (media.url || media.webpage?.url)) {
    const page = media.webpage || media;
    return (
      <a className="msg-file" href={page.url} target="_blank" rel="noreferrer" onClick={stop}>
        <b>{page.title || page.url}</b>
        <small>{page.description || page.url}</small>
      </a>
    );
  }
  return (
    <div className="msg-file">
      <b>{media.filename || type || "Media"}</b>
      <small>{media.size || "Attachment"}</small>
      {downloadUrl ? <a className="media-dl" href={downloadUrl} download onClick={stop}>Download</a> : null}
    </div>
  );
}

function CallPill({ call }) {
  if (!call) return null;
  const duration = Number(call.duration) || 0;
  const time = duration ? `${Math.floor(duration / 60)}:${String(duration % 60).padStart(2, "0")}` : "";
  const label = `${call.outgoing ? "Outgoing" : "Incoming"} ${call.video ? "video call" : "call"}`;
  return (
    <div className={`call-pill ${call.outgoing ? "out" : "in"}`}>
      <span className="call-icon">{call.video ? "📹" : "📞"}</span>
      <span className="call-copy">
        <b>{label}</b>
        <small>{[call.status, time].filter(Boolean).join(" · ")}</small>
      </span>
    </div>
  );
}

export default function Message({
  msg,
  phone,
  chatId,
  selected,
  onReply,
  onForward,
  onEdit,
  onDelete,
  onPin,
  onRoute,
  onPhoto,
  onButton,
  onReact,
  onVote,
  onSelect,
  onContext,
}) {
  const m = normalizeMessage(msg);
  if (m.service) {
    if (m.call) return <CallPill call={m.call} />;
    return <div className="service-pill">{m.text || "Service message"}</div>;
  }
  const ticks = m.outgoing ? (m.status === "pending" ? "…" : m.status === "failed" ? "!" : m.status === "read" ? " ✓✓" : " ✓") : "";
  return (
    <div
      className={`bubble ${m.outgoing ? "out" : "in"}${selected ? " selected" : ""}`}
      onContextMenu={(e) => { e.preventDefault(); onContext?.(e, m); }}
      onClick={(e) => { if (e.shiftKey || e.ctrlKey || e.metaKey) { e.preventDefault(); onSelect?.(m); } }}
    >
      {m.forward_from ? <div className="msg-sub">Forwarded from {m.forward_from}</div> : null}
      {m.reply_to_msg_id ? <div className="msg-sub">↩ {m.reply_to_sender || "Reply"}: {m.reply_to_text}</div> : null}
      <MediaBlock media={m.media} phone={phone} chatId={chatId} msgId={m.id} onPhoto={onPhoto} />
      {m.poll ? (
        <div className="poll">
          <b>{m.poll.question}</b>
          {(m.poll.options || []).map((opt, idx) => (
            <button
              key={`${opt.text}-${idx}`}
              type="button"
              className={`poll-opt${opt.chosen ? " chosen" : ""}`}
              onClick={(e) => { e.stopPropagation(); onVote?.(m, idx + 1); }}
            >
              {opt.text}
              {opt.voters ? <small> {opt.voters}</small> : null}
            </button>
          ))}
        </div>
      ) : null}
      {renderEntities(m.text, m.entities, onRoute)}
      {m.reactions?.length ? (
        <div className="react-row">
          {m.reactions.map((item) => (
            <button
              key={item.emoji}
              type="button"
              className={item.chosen ? "chosen" : ""}
              onClick={(e) => { e.stopPropagation(); onReact?.(m, item.emoji); }}
            >
              {item.emoji} {item.count || ""}
            </button>
          ))}
        </div>
      ) : null}
      {m.buttons?.length && /verify you are a human/i.test(m.text || "") ? (
        <div className="verify-note">Verification — press the button below</div>
      ) : null}
      <ButtonGrid rows={m.buttons} onPress={(btn, row, col) => onButton?.(m, btn, row, col)} />
      <div className="meta">
        {formatTime(m.date)}
        {ticks}
        {m.edited ? " · edited" : ""}
        {m.views ? ` · ${m.views}` : ""}
      </div>
      <div className="hover">
        <button type="button" title="Reply" onClick={() => onReply(m)}>↩</button>
        <button type="button" title="Forward" onClick={() => onForward(m)}>➔</button>
        {m.outgoing ? <button type="button" title="Edit" onClick={() => onEdit(m)}>✎</button> : null}
        {onPin ? <button type="button" title="Pin" onClick={() => onPin(m)}>📌</button> : null}
        <button type="button" title="React" onClick={() => onReact?.(m, "👍")}>👍</button>
        <button type="button" title="Select" onClick={() => onSelect?.(m)}>☐</button>
        <button type="button" title="Delete" onClick={() => onDelete(m)}>🗑</button>
      </div>
    </div>
  );
}
