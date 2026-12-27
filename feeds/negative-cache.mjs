// Remembers briefly that the origin answered 404 for one resource. Keeps a small
// copy of the answer, never the error itself. Not for queries of several resources.
const MAX_DATA_BYTES = 2048;

export function createNegativeCache({ ttlMs, maxEntries, now = Date.now }) {
  const entries = new Map(); // every entry lasts the same, so insertion order is expiry order
  function purge() {
    const t = now();
    for (const [key, entry] of entries) { if (t < entry.until) break; entries.delete(key); }
  }
  return {
    get size() { return entries.size; },
    // Returns a fresh error, or null.
    get(key) {
      purge();
      const entry = entries.get(key);
      return entry ? Object.assign(Error(entry.message), { status: 404 }, entry.data === undefined ? {} : { data: JSON.parse(entry.data) }) : null;
    },
    remember(key, error) {
      purge();
      if (error?.status !== 404 || !(ttlMs > 0)) return;
      const data = JSON.stringify(error.data);
      entries.delete(key);
      entries.set(key, { message: error.message, data: data === undefined || Buffer.byteLength(data) > MAX_DATA_BYTES ? undefined : data, until: now() + ttlMs });
      while (entries.size > maxEntries) entries.delete(entries.keys().next().value);
    }
  };
}
