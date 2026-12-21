// Query helpers shared by the mock API: time parsing, window policy, cursor
// signing, keyword (q) parsing/matching and the HTTP error type. The semantics
// follow docs/api.md (window policy, keywords) and docs/glseg.md §6 (tokenizer).

import { createHash, createHmac, timingSafeEqual } from 'node:crypto';

export const LEVELS = ['DEBUG', 'INFO', 'WARN', 'ERROR', 'FATAL'];
const LEVEL_RANK = { DEBUG: 10, INFO: 20, WARN: 30, ERROR: 40, FATAL: 50 };
export const HOT_MIN_LEVEL = 'WARN';
export const HOT_DAYS = 15;
export const RETENTION_DAYS = 180;
export const RECENT_GAP_US = 5 * 60e6;
export const CURSOR_TTL_MS = 15 * 60 * 1000;

const CURSOR_SECRET = 'golog-mock-cursor-secret';
const MIN_EPOCH_MS = 100_000_000_000;
const MAX_EPOCH_MS = 8_640_000_000_000_000;
const RFC3339_RE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/;

/** HTTP error carrying the API error envelope fields. */
export class ApiError extends Error {
  constructor(status, code, message, details) {
    super(message);
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

export const badRequest = (code, message, details) => new ApiError(400, code, message, details);

export function levelRank(level) {
  return LEVEL_RANK[String(level ?? '').toUpperCase()] ?? 0;
}

export function isHotLevel(level) {
  return levelRank(level) >= LEVEL_RANK[HOT_MIN_LEVEL];
}

/** Normalize a level (`TRACE` maps to `DEBUG`); returns null when invalid. */
export function normalizeLevel(value) {
  if (value === undefined || value === null || value === '') return null;
  const up = String(value).toUpperCase();
  if (up === 'TRACE') return 'DEBUG';
  return LEVELS.includes(up) ? up : null;
}

/**
 * Parse a time parameter: RFC3339 with an explicit offset or epoch-millisecond
 * integer (>= 1e11). Mirrors docs/api.md §1 and the Go handler so ambiguous
 * small integers or timestamp strings without an offset are rejected.
 * Returns `{ok:true, us}` or `{ok:false, missing}`.
 */
export function parseTimeParam(value) {
  if (value === undefined || value === null || value === '') return { ok: false, missing: true };
  const s = String(value).trim();
  if (/^-?\d+$/.test(s)) {
    const ms = Number(s);
    if (!Number.isFinite(ms) || ms < MIN_EPOCH_MS || ms > MAX_EPOCH_MS) {
      return { ok: false, missing: false };
    }
    return { ok: true, us: ms * 1000 };
  }
  if (!RFC3339_RE.test(s)) return { ok: false, missing: false };
  const ms = Date.parse(s);
  if (Number.isNaN(ms)) return { ok: false, missing: false };
  return { ok: true, us: ms * 1000 };
}

/** Parse required `from`/`to` and validate ordering. Throws ApiError. */
export function parseTimeRange(searchParams) {
  const from = parseTimeParam(searchParams.get('from'));
  const to = parseTimeParam(searchParams.get('to'));
  if (from.missing || to.missing) {
    throw badRequest('TIME_RANGE_REQUIRED', 'from and to are required for every data query', {
      required: ['from', 'to'],
    });
  }
  if (!from.ok || !to.ok) {
    throw badRequest('TIME_RANGE_INVALID', 'from/to must be RFC3339 or epoch milliseconds', {
      from: searchParams.get('from'),
      to: searchParams.get('to'),
    });
  }
  if (from.us >= to.us) {
    throw badRequest('TIME_RANGE_INVALID', 'from must be strictly before to', {
      from_us: from.us,
      to_us: to.us,
    });
  }
  return { from_us: from.us, to_us: to.us };
}

/**
 * Parse repeatable `service` values like the Go API: trim, ignore empty,
 * de-duplicate and reject comma-separated values (a typo must not broaden a
 * query). `max` caps the number of distinct values.
 */
export function parseServices(searchParams, max = 10) {
  const values = searchParams.getAll('service');
  const out = [];
  const seen = new Set();
  for (const raw of values) {
    const name = raw.trim();
    if (!name) continue;
    if (name.includes(',')) {
      throw badRequest(
        'INVALID_PARAM',
        'repeat the service parameter instead of separating names with commas',
        { param: 'service' },
      );
    }
    if (seen.has(name)) continue;
    seen.add(name);
    out.push(name);
  }
  if (out.length > max) {
    throw badRequest('INVALID_PARAM', `at most ${max} service values are allowed`, {
      param: 'service',
      max,
    });
  }
  return out;
}

/** Repeatable + comma-separable multi-service parameter (involved_service). */
export function parseMultiServices(searchParams, param = 'involved_service', max = 10) {
  const out = [];
  const seen = new Set();
  for (const raw of searchParams.getAll(param)) {
    for (const part of raw.split(',')) {
      const name = part.trim();
      if (!name || seen.has(name)) continue;
      seen.add(name);
      out.push(name);
    }
  }
  if (out.length > max) {
    throw badRequest('INVALID_PARAM', `at most ${max} service values are allowed`, {
      param,
      max,
    });
  }
  return out;
}

/** Window policy for GET /logs (api.md §2). */
export function logWindowPolicy({ level_min, q, trace_id, services }) {
  const hot = isHotLevel(level_min);
  const hasQ = Boolean(q);
  const hasService = services.length > 0;
  if (trace_id) {
    return {
      path: 'mixed',
      maxSeconds: !hasQ && hot ? HOT_DAYS * 86400 : 86400,
    };
  }
  if (hot) {
    return { path: 'hot', maxSeconds: hasQ ? 86400 : HOT_DAYS * 86400 };
  }
  return { path: 'cold', maxSeconds: hasService ? 86400 : 6 * 3600 };
}

/**
 * Enforce window size + retention for a query window.
 * Returns `{from_us, to_us, clamped, warnings}`; throws for hard failures.
 */
export function enforceWindow({ from_us, to_us, path, maxSeconds, nowUs, withRecentGap = true }) {
  const sizeSeconds = (to_us - from_us) / 1e6;
  if (maxSeconds && sizeSeconds > maxSeconds + 0.001) {
    throw badRequest(
      'TIME_RANGE_TOO_LARGE',
      `window is ${Math.round(sizeSeconds)}s, this query allows at most ${maxSeconds}s`,
      { max_window_seconds: maxSeconds, window_seconds: Math.round(sizeSeconds) },
    );
  }
  const retentionFromUs = nowUs - RETENTION_DAYS * 86400e6;
  if (to_us <= retentionFromUs) {
    throw badRequest('TIME_RANGE_OUT_OF_RETENTION', 'window is entirely before the retention period', {
      retention_from_us: retentionFromUs,
    });
  }
  const warnings = [];
  let from = from_us;
  let clamped = false;
  if (from < retentionFromUs) {
    from = retentionFromUs;
    clamped = true;
    warnings.push('window_clamped');
  }
  if (withRecentGap && (path === 'cold' || path === 'mixed') && to_us > nowUs - RECENT_GAP_US) {
    warnings.push('recent_gap');
  }
  return { from_us: from, to_us, clamped, warnings };
}

/** Simulate the cold-path scan budget (api.md §2 / architecture.md §4). */
export function assertScanBudget({ path, services, from_us, to_us, compiled, trace_id }) {
  // Hot path and trace-id lookups are index/Bloom pruned, not full scans.
  if (path === 'hot' || trace_id) return;
  const hours = (to_us - from_us) / 3600e6;
  const svcCount = services.length || 8;
  const contains = compiled?.contains?.length > 0;
  if (contains && hours > 1) {
    throw badRequest(
      'SCAN_BUDGET_EXCEEDED',
      'contains: queries may scan at most 1h; narrow the time window or add a service',
      {
        estimated_bytes: Math.round(hours * svcCount * 52 * 1024 * 1024),
        estimated_segments: Math.ceil(hours * svcCount * 2),
        hint: 'contains: bypasses the token index, add service/level or shrink the window',
      },
    );
  }
  if (services.length === 0 && hours > 2) {
    throw badRequest(
      'SCAN_BUDGET_EXCEEDED',
      'cold-path queries without a service may scan at most 2h',
      {
        estimated_bytes: Math.round(hours * svcCount * 52 * 1024 * 1024),
        estimated_segments: Math.ceil(hours * svcCount * 2),
        hint: 'add at least one service, raise level_min to WARN or shrink the window',
      },
    );
  }
}

/** Whether the mock pretends the scan stopped early (results incomplete). */
export function shouldTruncateScan({ path, services, from_us, to_us }) {
  if (path === 'hot') return false;
  const hours = (to_us - from_us) / 3600e6;
  return services.length > 0 && hours > 4;
}

// ---- keyword query (api.md §3.2, glseg.md §6) ----------------------------

const CJK_RE = /[\p{Script=Han}\p{Script=Hiragana}\p{Script=Katakana}\p{Script=Hangul}]/u;
const WORD_RE = /[\p{L}\p{N}_]/u;

/** tokenizer v1: lowercase, alphanumeric/_ runs, CJK bigrams, 64-char cap. */
export function tokenize(text) {
  const s = String(text ?? '').toLowerCase();
  const tokens = [];
  let run = '';
  let runIsCJK = false;
  const flush = () => {
    if (!run) return;
    if (runIsCJK) {
      if (run.length <= 1) tokens.push(run);
      else for (let i = 0; i < run.length - 1; i++) tokens.push(run.slice(i, i + 2));
    } else {
      tokens.push(run.slice(0, 64));
    }
    run = '';
  };
  for (const ch of s) {
    const isWord = WORD_RE.test(ch);
    if (!isWord) {
      flush();
      continue;
    }
    const isCJK = CJK_RE.test(ch);
    if (run && runIsCJK !== isCJK) flush();
    runIsCJK = isCJK;
    run += ch;
  }
  flush();
  return tokens;
}

function containsSequence(haystack, needle) {
  if (needle.length === 0) return false;
  for (let i = 0; i + needle.length <= haystack.length; i++) {
    let hit = true;
    for (let j = 0; j < needle.length; j++) {
      if (haystack[i + j] !== needle[j]) {
        hit = false;
        break;
      }
    }
    if (hit) return true;
  }
  return false;
}

/**
 * Compile the `q` parameter. Throws INVALID_PARAM for empty/negative-only
 * queries. The result is used by `matchesQuery`.
 */
export function compileQuery(raw) {
  const compiled = {
    tokens: [],
    phrases: [],
    contains: [],
    negatives: [],
    positiveCount: 0,
    raw: raw ?? '',
  };
  const q = String(raw ?? '').trim();
  if (!q) return compiled;

  let i = 0;
  while (i < q.length) {
    while (i < q.length && /\s/.test(q[i])) i++;
    if (i >= q.length) break;
    let negative = false;
    if (q[i] === '-' && i + 1 < q.length && !/\s/.test(q[i + 1])) {
      negative = true;
      i++;
    }
    let kind = 'token';
    let text = '';
    if (q[i] === '"') {
      const end = q.indexOf('"', i + 1);
      if (end < 0) throw badRequest('INVALID_PARAM', 'unterminated quoted phrase in q');
      text = q.slice(i + 1, end);
      kind = 'phrase';
      i = end + 1;
    } else {
      let end = i;
      while (end < q.length && !/\s/.test(q[end])) end++;
      text = q.slice(i, end);
      i = end;
      if (text.toLowerCase().startsWith('contains:')) {
        kind = 'contains';
        text = text.slice('contains:'.length);
      }
    }
    if (!text.trim()) throw badRequest('INVALID_PARAM', 'empty keyword term in q');
    const tokens = tokenize(text);
    if (tokens.length === 0) {
      throw badRequest('INVALID_PARAM', `keyword term has no searchable token: ${text}`);
    }
    if (negative) {
      compiled.negatives.push({ kind, text: text.toLowerCase(), tokens });
    } else {
      compiled.positiveCount++;
      if (kind === 'phrase') compiled.phrases.push(tokens);
      else if (kind === 'contains') compiled.contains.push(text.toLowerCase());
      else compiled.tokens.push(...tokens);
    }
  }
  if (compiled.positiveCount === 0) {
    throw badRequest('INVALID_PARAM', 'q needs at least one positive keyword (only "-token" is not allowed)');
  }
  return compiled;
}

const recordFields = (rec) => [rec.msg ?? '', rec.error?.type ?? '', rec.error?.message ?? ''];

/** Match a record against a compiled keyword query. */
export function matchesQuery(compiled, rec) {
  if (!compiled) return true;
  const hasPositive = compiled.positiveCount > 0;
  if (!hasPositive && compiled.negatives.length === 0) return true;
  const fields = recordFields(rec);
  const lower = fields.map((f) => f.toLowerCase());
  const tokenArrays = fields.map((f) => tokenize(f));
  const tokenSets = tokenArrays.map((arr) => new Set(arr));
  for (const token of compiled.tokens) {
    if (!tokenSets.some((set) => set.has(token))) return false;
  }
  for (const phrase of compiled.phrases) {
    if (!tokenArrays.some((arr) => containsSequence(arr, phrase))) return false;
  }
  for (const needle of compiled.contains) {
    if (!lower.some((f) => f.includes(needle))) return false;
  }
  for (const neg of compiled.negatives) {
    if (neg.kind === 'contains') {
      if (lower.some((f) => f.includes(neg.text))) return false;
    } else if (neg.kind === 'phrase') {
      if (tokenArrays.some((arr) => containsSequence(arr, neg.tokens))) return false;
    } else if (neg.tokens.some((t) => tokenSets.some((set) => set.has(t)))) {
      return false;
    }
  }
  return true;
}

// ---- cursor pagination (api.md §3.1) -------------------------------------

function b64url(buf) {
  return Buffer.from(buf).toString('base64').replaceAll('+', '-').replaceAll('/', '_').replaceAll('=', '');
}

function unb64url(s) {
  return Buffer.from(String(s).replaceAll('-', '+').replaceAll('_', '/'), 'base64');
}

/** Stable hash of the filter set carried inside a cursor. */
export function filtersHash(filters) {
  const norm = {
    ...filters,
    services: [...(filters.services ?? [])].sort(),
    from_us: undefined,
    to_us: undefined,
    cursor: undefined,
  };
  const canonical = JSON.stringify(norm, Object.keys(norm).sort());
  return createHash('sha256').update(canonical).digest('hex').slice(0, 32);
}

/**
 * Encode an opaque cursor: base64url(JSON) + "." + base64url(HMAC-SHA256).
 *
 * @param {{key: (string|number)[], window: [number, number], filters: object}} payload
 */
export function encodeCursor({ key, window, filters }) {
  const body = b64url(
    JSON.stringify({
      v: 1,
      k: key,
      w: window,
      f: filtersHash(filters),
      exp: Date.now() + CURSOR_TTL_MS,
    }),
  );
  const sig = b64url(createHmac('sha256', CURSOR_SECRET).update(body).digest());
  return `${body}.${sig}`;
}

/** Decode + verify a cursor. Throws INVALID_CURSOR on any problem. */
export function decodeCursor(cursor, filters) {
  const invalid = (why) => badRequest('INVALID_CURSOR', why ?? 'cursor is invalid or expired');
  if (!cursor || typeof cursor !== 'string') throw invalid();
  const parts = cursor.split('.');
  if (parts.length !== 2) throw invalid();
  const [body, sig] = parts;
  const expected = b64url(createHmac('sha256', CURSOR_SECRET).update(body).digest());
  const a = Buffer.from(sig);
  const b = Buffer.from(expected);
  if (a.length !== b.length || !timingSafeEqual(a, b)) throw invalid('cursor signature mismatch');
  let payload;
  try {
    payload = JSON.parse(unb64url(body).toString('utf8'));
  } catch {
    throw invalid('cursor payload is not valid JSON');
  }
  if (!payload || payload.v !== 1) throw invalid('unsupported cursor version');
  if (typeof payload.exp !== 'number' || payload.exp < Date.now()) throw invalid('cursor expired');
  if (!Array.isArray(payload.k) || !Array.isArray(payload.w) || payload.w.length !== 2) {
    throw invalid('cursor payload is incomplete');
  }
  if (payload.f !== filtersHash(filters)) {
    throw invalid('cursor does not match the current filters/window');
  }
  return { key: payload.k, window: [Number(payload.w[0]), Number(payload.w[1])] };
}

// ---- misc ---------------------------------------------------------------

export function intParam(searchParams, name, { def, min, max }) {
  const raw = searchParams.get(name);
  if (raw === null || raw === '') return def;
  if (!/^-?\d+$/.test(raw.trim())) {
    throw badRequest('INVALID_PARAM', `${name} must be an integer`);
  }
  const n = Number(raw);
  if (!Number.isFinite(n) || n < min || n > max) {
    throw badRequest('INVALID_PARAM', `${name} must be between ${min} and ${max}`, { min, max });
  }
  return n;
}
