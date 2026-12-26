import { promisify } from 'node:util';
import { constants, gzip } from 'node:zlib';

const compress = promisify(gzip);
// Below this size, compressing or keeping the text is not worth it.
const LARGE = 16384;

export function acceptsGzip(header) {
  if (typeof header !== 'string') return false;
  const weights = new Map(
    header.split(',').map((item) => {
      const [name, ...parameters] = item.trim().toLowerCase().split(/\s*;\s*/);
      const q = parameters.find((x) => x.startsWith('q='));
      return [name, q ? Number(q.slice(2)) : 1];
    }),
  );
  return (weights.get('gzip') ?? weights.get('x-gzip') ?? weights.get('*') ?? 0) > 0;
}

// Answers cached origin data. Large catalogs are serialized, and compressed in
// the thread pool, once per download instead of once per request. The prepared
// text belongs to the cached object, so it is released together with it.
export function createJsonResponder() {
  const prepared = new WeakMap();
  function prepare(data, meta) {
    // The metadata changes only when the cache state does.
    const variant = meta ? JSON.stringify(meta) : '';
    const keep = data !== null && typeof data === 'object';
    const saved = keep ? prepared.get(data) : undefined;
    if (saved?.variant === variant) return saved;
    const body = Buffer.from(JSON.stringify(meta ? { data, meta } : data));
    const entry = { variant, body, packed: null };
    if (keep && body.length >= LARGE) prepared.set(data, entry);
    return entry;
  }
  return async (req, res, data, meta) => {
    const entry = prepare(data, meta);
    let body = entry.body;
    if (body.length >= LARGE) {
      res.appendHeader('Vary', 'Accept-Encoding');
      if (acceptsGzip(req.headers['accept-encoding'])) {
        entry.packed ??= compress(body, { level: constants.Z_BEST_SPEED });
        body = await entry.packed;
        res.setHeader('Content-Encoding', 'gzip');
      }
    }
    res.writeHead(200, {
      'content-type': 'application/json; charset=utf-8',
      'cache-control': 'no-store',
      'content-length': body.length,
    });
    res.end(body);
  };
}
