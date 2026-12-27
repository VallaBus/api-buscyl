// Optional limit, per client and minute, on requests that would reach the origin.
import net from 'node:net';
import { randomBytes, timingSafeEqual } from 'node:crypto';

const WINDOW_MS = 60000, MAX_CLIENTS = 10000;
export const INTERNAL_HEADER = 'x-buscyl-internal';
export const createInternalToken = () => randomBytes(32).toString('hex');

const plain = address => String(address || '').trim().replace(/^::ffff:(?=\d+\.)/i, '');
const family = address => 'ipv' + net.isIP(address);

// One IPv6 connection usually gets a whole /64, so its addresses count together.
function network(address) {
  if (net.isIP(address) !== 6) return address;
  const [head, tail] = address.split('%')[0].split('::'), groups = text => text ? text.split(':') : [];
  const first = groups(head), last = groups(tail), width = last.length + (tail?.includes('.') ? 1 : 0);
  if (tail !== undefined) first.push(...Array(8 - first.length - width).fill('0'), ...last);
  return first.slice(0, 4).map(x => parseInt(x, 16).toString(16)).join(':') + '::/64';
}

// Comma-separated addresses or CIDR ranges.
export function trustedProxies(text = '') {
  const list = new net.BlockList();
  for (const item of text.split(',').map(x => x.trim()).filter(Boolean)) {
    const [address, prefix, extra] = item.split('/'), version = net.isIP(address);
    if (!version || extra !== undefined || prefix !== undefined && (!/^\d+$/.test(prefix) || Number(prefix) > (version === 4 ? 32 : 128)))
      throw Error('Invalid TRUSTED_PROXY_ADDRESSES');
    if (prefix === undefined) list.addAddress(address, family(address));
    else list.addSubnet(address, Number(prefix), family(address));
  }
  return address => net.isIP(address) > 0 && list.check(address, family(address));
}

// The default clock never goes back when the system time changes.
export function createClientLimit({ limit = 0, header = '', proxies = '', internalToken = '', now = () => performance.now() } = {}) {
  const trusted = trustedProxies(proxies), name = header.toLowerCase(), clients = new Map();
  let window = -1, others = 0;
  if (limit && Boolean(name) !== Boolean(proxies.trim())) throw Error('CLIENT_ADDRESS_HEADER and TRUSTED_PROXY_ADDRESSES must be set together');

  // The header counts only when a trusted proxy sent it. In a chain, the client
  // is the last address that is not a trusted proxy: earlier ones can be forged.
  function clientOf(req) {
    const peer = plain(req.socket.remoteAddress);
    if (!name || !trusted(peer)) return peer || 'unknown';
    for (const hop of String(req.headers[name] || '').split(',').map(plain).reverse()) {
      if (!net.isIP(hop)) return peer;
      if (!trusted(hop)) return hop;
    }
    return peer;
  }
  // The scheduler proves who it is; its address proves nothing.
  function internal(req) {
    const given = Buffer.from(String(req.headers[INTERNAL_HEADER] || '')), expected = Buffer.from(internalToken);
    return expected.length > 0 && given.length === expected.length && timingSafeEqual(given, expected);
  }
  return function admit(req) {
    if (!limit || internal(req)) return;
    const t = now(), current = Math.floor(t / WINDOW_MS);
    // Quotas start again only when time advances, whatever the clock.
    if (current > window) { window = current; others = 0; clients.clear(); }
    const client = network(clientOf(req));
    // Memory is bounded without forgetting anyone within the minute: once the table
    // is full, the clients that do not fit share one quota.
    const known = clients.has(client) || clients.size < MAX_CLIENTS, count = known ? clients.get(client) || 0 : others;
    if (count >= limit) {
      const seconds = Math.max(1, Math.ceil(((window + 1) * WINDOW_MS - t) / 1000));
      throw Object.assign(Error('client_rate_limited'), { status: 429, code: 'client_rate_limited', retryAfter: String(seconds) });
    }
    if (known) clients.set(client, count + 1); else others++;
  };
}
