import { useEffect, useState } from "react";
import { readToken } from "../api.js";

const mem = new Map();
const inflight = new Map();

export function authedUrl(url) {
  if (!url || url.startsWith("data:") || url.startsWith("blob:") || url.includes("token=")) return url || "";
  const token = readToken();
  if (!token) return url;
  return `${url}${url.includes("?") ? "&" : "?"}token=${encodeURIComponent(token)}`;
}

async function fetchBlob(url) {
  if (mem.has(url)) return mem.get(url);
  if (inflight.has(url)) return inflight.get(url);
  const job = (async () => {
    const token = readToken();
    const headers = token ? { Authorization: `Bearer ${token}` } : {};
    const res = await fetch(url, { headers });
    if (res.status === 401 || res.status === 403) return "";
    if (!res.ok) throw new Error(String(res.status));
    const blob = await res.blob();
    const obj = URL.createObjectURL(blob);
    mem.set(url, obj);
    return obj;
  })();
  inflight.set(url, job);
  try {
    return await job;
  } finally {
    inflight.delete(url);
  }
}

export function clearMediaCache() {
  mem.forEach((value) => {
    try { URL.revokeObjectURL(value); } catch { /* ignore */ }
  });
  mem.clear();
  inflight.clear();
}

export function useMedia(url, enabled = true) {
  const [src, setSrc] = useState(() => {
    if (!url) return "";
    if (url.startsWith("data:") || url.startsWith("blob:")) return url;
    return mem.get(url) || "";
  });

  useEffect(() => {
    if (!enabled || !url) {
      setSrc("");
      return undefined;
    }
    if (url.startsWith("data:") || url.startsWith("blob:")) {
      setSrc(url);
      return undefined;
    }
    if (mem.has(url)) {
      setSrc(mem.get(url));
      return undefined;
    }
    let cancel = false;
    fetchBlob(url).then((value) => {
      if (!cancel) setSrc(value || "");
    }).catch(() => {
      if (!cancel) setSrc("");
    });
    return () => { cancel = true; };
  }, [url, enabled]);

  return src;
}
