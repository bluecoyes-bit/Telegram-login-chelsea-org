import { useEffect, useRef } from "react";
import { api, readToken } from "../api.js";

const BACKOFF = [1000, 3000, 6000, 30000, 60000];

export function useEventStream(phone, { chatId = "", minId = 0, enabled = true, onEvent } = {}) {
  const onEventRef = useRef(onEvent);
  onEventRef.current = onEvent;
  const minRef = useRef(minId);
  minRef.current = minId;

  useEffect(() => {
    if (!enabled || !phone) return undefined;
    let closed = false;
    let source = null;
    let timer = null;
    let attempt = 0;

    const open = () => {
      if (closed) return;
      const url = api.eventsUrl(phone, { chatId, minId: minRef.current });
      try {
        source = new EventSource(url);
      } catch {
        fallback();
        return;
      }
      const handle = (type) => (event) => {
        attempt = 0;
        let data = {};
        try { data = JSON.parse(event.data || "{}"); } catch { data = {}; }
        onEventRef.current?.({ type, ...data });
      };
      source.addEventListener("message.new", handle("message.new"));
      source.addEventListener("dialogs.partial", handle("dialogs.partial"));
      source.addEventListener("busy", handle("busy"));
      source.addEventListener("flood", handle("flood"));
      source.addEventListener("broken", handle("broken"));
      source.addEventListener("ping", handle("ping"));
      source.onerror = () => {
        source?.close();
        source = null;
        retry();
      };
    };

    const fallback = async () => {
      if (closed) return;
      try {
        const token = readToken();
        const res = await fetch(api.eventsUrl(phone, { chatId, minId: minRef.current }), {
          headers: token ? { Authorization: `Bearer ${token}` } : {},
        });
        if (!res.ok || !res.body) throw new Error("stream");
        const reader = res.body.getReader();
        const decoder = new TextDecoder();
        let buf = "";
        while (!closed) {
          const { done, value } = await reader.read();
          if (done) break;
          buf += decoder.decode(value, { stream: true });
          const chunks = buf.split("\n\n");
          buf = chunks.pop() || "";
          chunks.forEach((chunk) => {
            const lines = chunk.split("\n");
            const type = (lines.find((line) => line.startsWith("event:")) || "event: ping").slice(6).trim();
            const raw = (lines.find((line) => line.startsWith("data:")) || "data: {}").slice(5).trim();
            let data = {};
            try { data = JSON.parse(raw || "{}"); } catch { data = {}; }
            onEventRef.current?.({ type, ...data });
          });
        }
      } catch {
        retry();
      }
    };

    const retry = () => {
      if (closed) return;
      const wait = BACKOFF[Math.min(attempt, BACKOFF.length - 1)];
      attempt += 1;
      timer = setTimeout(open, wait);
    };

    open();
    return () => {
      closed = true;
      if (timer) clearTimeout(timer);
      source?.close();
    };
  }, [phone, chatId, enabled]);
}
