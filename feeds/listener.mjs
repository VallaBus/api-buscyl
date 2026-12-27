// Where a server really listens, taken from server.address(), so that the
// scheduler reaches this process and sends its token nowhere else.
import { networkInterfaces } from 'node:os';

const everywhere = address => address === '0.0.0.0' || address === '::';

// Only the family of the listener: on the other one, the same port may belong to
// another program. "::" often accepts IPv4 too, but address() does not prove it.
export function listenerAuthority({ address, family, port }, interfaces = networkInterfaces()) {
  const addresses = everywhere(address)
    ? Object.values(interfaces).flat().filter(x => x.family === family).map(x => x.address) : [address];
  return JSON.stringify({ addresses, port });
}
export function listenerUrl({ address, port }) {
  const host = address === '0.0.0.0' ? '127.0.0.1' : address === '::' ? '::1' : address;
  return `http://${host.includes(':') ? `[${host}]` : host}:${port}`;
}
