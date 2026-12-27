import { promisify } from 'node:util';
import { constants, gzip } from 'node:zlib';

const fastGzip = promisify(gzip);
// Below this size, compressing or keeping the text is not worth it.
const LARGE = 16384;
// The complete catalogs of both APIs, plain and compressed, take about 32 MB.
const MAX_BYTES = 48 * 1024 * 1024;

export function acceptsGzip(header) {
  if (typeof header !== 'string') return false;
  const weights = new Map(
    header.split(',').map((item) => {
      const [name, ...parameters] = item.trim().toLowerCase().split(/\s*;\s*/);
      const q = parameters.find((x) => /^q\s*=/.test(x));
      const weight = q ? Number(q.slice(q.indexOf('=') + 1).trim() || NaN) : 1;
      return [name, weight >= 0 && weight <= 1 ? weight : 0];
    }),
  );
  const weight = weights.get('gzip') ?? weights.get('x-gzip') ?? weights.get('*') ?? 0;
  // A client may accept gzip and still prefer the plain text.
  return weight > 0 && weight >= (weights.get('identity') ?? 0);
}

// Answers cached origin data. Large catalogs are serialized, and compressed in
// the thread pool, once per download instead of once per request.
export function createJsonResponder({
  maxBytes = MAX_BYTES,
  maxCompressions = 2,
  compress = (body) => fastGzip(body, { level: constants.Z_BEST_SPEED }),
} = {}) {
  const byData = new WeakMap(); // data -> its prepared texts, by metadata
  const recent = new Set(); // every kept entry, least recently used first
  let bytes = 0, compressing = 0;

  function drop(entry) {
    if (!recent.delete(entry)) return;
    bytes -= entry.bytes;
    entry.variants.delete(entry.variant);
  }
  function grow(entry, size) {
    entry.bytes += size;
    bytes += size;
    for (const oldest of recent) {
      if (bytes <= maxBytes) break;
      drop(oldest);
    }
  }
  function prepare(data, meta) {
    const variant = meta ? JSON.stringify(meta) : '';
    const keep = data !== null && typeof data === 'object';
    const saved = keep ? byData.get(data)?.get(variant) : undefined;
    if (saved) {
      recent.delete(saved);
      recent.add(saved);
      return saved;
    }
    const body = Buffer.from(JSON.stringify(meta ? { data, meta } : data));
    const entry = { variant, variants: null, body, packed: null, pending: null, bytes: 0 };
    if (keep && body.length >= LARGE && body.length <= maxBytes) {
      if (!byData.has(data)) byData.set(data, new Map());
      entry.variants = byData.get(data);
      entry.variants.set(variant, entry);
      recent.add(entry);
      grow(entry, body.length);
    }
    return entry;
  }
  // Compressed text, or null to answer with the plain one: no queue when the
  // limit is reached, and a failure is not remembered.
  function pack(entry) {
    if (entry.packed) return entry.packed;
    if (entry.pending) return entry.pending;
    if (compressing >= maxCompressions) return null;
    compressing++;
    entry.pending = (async () => {
      try {
        const packed = await compress(entry.body);
        if (recent.has(entry)) {
          entry.packed = packed;
          grow(entry, packed.length);
        }
        return packed;
      } catch (error) {
        console.error('Compression failed:', error.message);
        return null;
      } finally {
        compressing--;
        entry.pending = null;
      }
    })();
    return entry.pending;
  }
  async function respond(req, res, data, meta) {
    const entry = prepare(data, meta);
    let body = entry.body;
    if (body.length >= LARGE) {
      res.appendHeader('Vary', 'Accept-Encoding');
      const packed = acceptsGzip(req.headers['accept-encoding']) ? await pack(entry) : null;
      if (packed) {
        body = packed;
        res.setHeader('Content-Encoding', 'gzip');
      }
    }
    res.writeHead(200, {
      'content-type': 'application/json; charset=utf-8',
      'cache-control': 'no-store',
      'content-length': body.length,
    });
    res.end(body);
  }
  respond.usage = () => ({ bytes, entries: recent.size, compressing });
  return respond;
}
