const mem = new Map();
const MAX = 8;
const DB_NAME = "tg_gateway_cache";
const STORE = "accounts";
let persistTimer = null;

function openDb() {
  return new Promise((resolve, reject) => {
    if (!window.indexedDB) return resolve(null);
    const req = window.indexedDB.open(DB_NAME, 1);
    req.onupgradeneeded = () => {
      const db = req.result;
      if (!db.objectStoreNames.contains(STORE)) db.createObjectStore(STORE);
    };
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => resolve(null);
  });
}

function trim() {
  while (mem.size > MAX) {
    const first = mem.keys().next().value;
    mem.delete(first);
  }
}

export function getAccountCache(phone) {
  return mem.get(String(phone || "")) || null;
}

export function setAccountCache(phone, patch) {
  const key = String(phone || "");
  if (!key) return null;
  const prev = mem.get(key) || { dialogs: [], messagesByChat: {}, unread: 0 };
  const next = {
    ...prev,
    ...patch,
    messagesByChat: { ...(prev.messagesByChat || {}), ...(patch.messagesByChat || {}) },
  };
  mem.delete(key);
  mem.set(key, next);
  trim();
  schedulePersist(key);
  return next;
}

export function patchChatMessages(phone, chatId, messages) {
  return setAccountCache(phone, { messagesByChat: { [String(chatId)]: messages } });
}

function schedulePersist(phone) {
  if (persistTimer) clearTimeout(persistTimer);
  persistTimer = setTimeout(() => persistAccountCache(phone), 5000);
}

export async function persistAccountCache(phone) {
  const key = String(phone || "");
  const data = mem.get(key);
  if (!data) return;
  try {
    const db = await openDb();
    if (!db) return;
    const lite = {
      dialogs: (data.dialogs || []).slice(0, 200),
      messagesByChat: Object.fromEntries(Object.entries(data.messagesByChat || {}).slice(0, 40).map(([id, list]) => [id, (list || []).slice(-40)])),
      unread: data.unread || 0,
    };
    await new Promise((resolve) => {
      const tx = db.transaction(STORE, "readwrite");
      tx.objectStore(STORE).put(lite, key);
      tx.oncomplete = () => resolve();
      tx.onerror = () => resolve();
    });
    db.close();
  } catch {
    /* ignore */
  }
}

export async function hydrateAccountCache(phone) {
  const key = String(phone || "");
  if (mem.has(key)) return mem.get(key);
  try {
    const db = await openDb();
    if (!db) return null;
    const data = await new Promise((resolve) => {
      const tx = db.transaction(STORE, "readonly");
      const req = tx.objectStore(STORE).get(key);
      req.onsuccess = () => resolve(req.result || null);
      req.onerror = () => resolve(null);
    });
    db.close();
    if (data) {
      mem.set(key, { dialogs: [], messagesByChat: {}, unread: 0, ...data });
      trim();
    }
    return mem.get(key) || null;
  } catch {
    return null;
  }
}

window.addEventListener("pagehide", () => {
  mem.forEach((_, phone) => persistAccountCache(phone));
});
