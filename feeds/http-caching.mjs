// Weak comparison, as RFC 9110 requires for If-None-Match.
export function matchesEtag(header, etag) {
  if (typeof header !== 'string') return false;
  return header.trim() === '*' ||
    header.split(',').some(value => value.trim().replace(/^W\//, '') === etag);
}

const EXPOSED = ['ETag','Retry-After','X-Cache-Status','X-Received-At','X-Generation-Id',
  'X-Aggregate-Coverage','X-Aggregate-Status','X-Aggregate-Date-From','X-Aggregate-Date-To',
  'X-Origin-Admission','X-Origin-Budget','X-Origin-Reset'].join(', ');

// Optional browser access. Returns true when it has answered a preflight.
export function createCors(value) {
  const allowed = new Set(value.split(',').map(x => x.trim()).filter(Boolean));
  return (req, res) => {
    if (!allowed.size) return false;
    const any = allowed.has('*'), origin = req.headers.origin;
    if (!any) res.setHeader('Vary', 'Origin');
    if (!origin || !(any || allowed.has(origin))) return false;
    res.setHeader('Access-Control-Allow-Origin', any ? '*' : origin);
    res.setHeader('Access-Control-Expose-Headers', EXPOSED);
    if (req.method !== 'OPTIONS' || !req.headers['access-control-request-method']) return false;
    res.writeHead(204, {
      'Access-Control-Allow-Methods': 'GET, POST',
      'Access-Control-Allow-Headers': 'Authorization, Content-Type, If-None-Match',
      'Access-Control-Max-Age': '600',
    });
    res.end();
    return true;
  };
}
