// Private failure provenance. Do not infer transient transport from arbitrary
// error messages, a stale cache flag, malformed bodies or untrusted payloads.
const tags=new WeakMap();
const networkCodes=new Set(['ECONNRESET','ETIMEDOUT','EPIPE','ENETUNREACH','EHOSTUNREACH','EAI_AGAIN','ECONNREFUSED','UND_ERR_CONNECT_TIMEOUT','UND_ERR_HEADERS_TIMEOUT','UND_ERR_BODY_TIMEOUT','UND_ERR_SOCKET']);
const budgetCodes=new Set(['origin_queue_full','origin_request_expired','origin_rate_limited','origin_cooldown','origin_circuit_open','origin_budget_exhausted']);
const typed=new Set(['network','http','budget','queue']);
export const transientBudgetReason=code=>budgetCodes.has(code)?(code==='origin_queue_full'||code==='origin_request_expired'?'queue':'budget'):null;
export const isTransientOriginKind=kind=>typed.has(kind);
export function markTransientOrigin(error,kind){if(error&&typeof error==='object'&&typed.has(kind))tags.set(error,kind);return error;}
export function transientOriginKind(error){return error&&typeof error==='object'?tags.get(error)??null:null;}
// Called only at the actual origin-budget/transport invocation boundary, not
// while parsing or validating the source payload. Abort is a timeout only if
// the internally created deadline signal really aborted.
export function classifyTransportFailure(error,signal){
  if(error?.status===401||error?.status===403)return null;
  const budget=transientBudgetReason(error?.code);if(budget)return budget;
  if(typeof error?.code==='string'&&error.code.startsWith('origin_'))return null;
  if(networkCodes.has(error?.code)||networkCodes.has(error?.cause?.code))return 'network';
  if(signal?.aborted&&(['AbortError','TimeoutError'].includes(error?.name)||error?.code==='ABORT_ERR'||error?.cause===signal.reason))return 'network';
  return null;
}
