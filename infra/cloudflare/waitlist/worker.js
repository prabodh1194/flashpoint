const ALLOWED_HOSTS = new Set([
  "flashpointdb.com",
  "www.flashpointdb.com",
  "localhost",
  "127.0.0.1",
]);
const LOCAL_HOSTS = new Set(["localhost", "127.0.0.1"]);
const PROD_ORIGIN = "https://flashpointdb.com";
const HTTP_PROTO = "http:";
const HTTPS_PROTO = "https:";
const ALLOW_METHODS = "POST, OPTIONS";
const ALLOW_HEADERS = "Content-Type";
const JSON_TYPE = "application/json";
const METHOD_OPTIONS = "OPTIONS";
const METHOD_POST = "POST";
const PATH_EVENT = "/event";
const PATH_PAGEVIEW = "/p";
const DEFAULT_PAGE = "/";
const DEFAULT_UTM = "direct";
const QUERY_PREFIX = "?";

const BOT_UA_RE = /(bot|spider|crawl|curl|wget|python-requests|python-urllib|httpx|aiohttp|go-http-client|java\/|scrapy|headless|phantom|selenium|playwright|puppeteer|mechanize)/i;
const MIN_UA_LEN = 12;
const MAX_EMAIL_LEN = 254;
const EMAIL_RE = /^[^\s@]+@[^\s@]+\.[^\s@]{2,}$/;
const BLOCKED_DOMAINS = new Set([
  "fldubai.com",
  "euploading.com",
  "formtests.info",
  "maxxspace.com",
  "mailinator.com",
  "guerrillamail.com",
  "temp-mail.org",
  "tempmail.com",
  "10minutemail.com",
  "yopmail.com",
  "throwawaymail.com",
  "sharklasers.com",
  "trashmail.com",
  "dispostable.com",
  "getnada.com",
  "maildrop.cc",
  "fakeinbox.com",
  "mohmal.com",
  "emailondeck.com",
  "example.com",
  "example.org",
  "example.net",
  "test.com",
]);

const ALLOWED_EVENTS = new Set([
  "scroll_75",
  "cta_click",
  "quickstart_click",
  "github_click",
  "waitlist_signup",
]);

const STATUS_OK = 200;
const STATUS_NO_CONTENT = 204;
const STATUS_BAD_REQUEST = 400;
const STATUS_FORBIDDEN = 403;
const STATUS_METHOD_NOT_ALLOWED = 405;
const STATUS_TOO_MANY = 429;

const RATE_LIMIT_MAX = 5;
const RATE_LIMIT_TTL_SEC = 3600;
const RADIX_DECIMAL = 10;
const RADIX_HEX = 16;
const HEX_PAD = 2;
const IP_HASH_HEX_LEN = 24;
const ISO_DAY_LEN = 10;
const MAX_PATH_LEN = 120;
const MAX_SEARCH_LEN = 512;
const MAX_REFERRER_LEN = 512;
const MAX_UA_LEN = 256;
const MAX_UTM_LEN = 80;
const TURNSTILE_VERIFY_URL = "https://challenges.cloudflare.com/turnstile/v0/siteverify";

function jsonOut(body, status, cors) {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": JSON_TYPE, ...cors },
  });
}

function resolveAllowedOrigin(headers) {
  const raw = headers.origin || headers.referer || "";
  if (raw === "") return null;
  let parsed;
  try {
    parsed = new URL(raw);
  } catch {
    return null;
  }
  if (!ALLOWED_HOSTS.has(parsed.hostname)) return null;
  const okHttps = parsed.protocol === HTTPS_PROTO;
  const okLocal = parsed.protocol === HTTP_PROTO && LOCAL_HOSTS.has(parsed.hostname);
  return okHttps || okLocal ? parsed.origin : null;
}

function isAcceptableEmail(email) {
  if (email.length === 0 || email.length > MAX_EMAIL_LEN || !EMAIL_RE.test(email)) return false;
  const domain = email.split("@")[1] || "";
  return domain.length > 0 && !BLOCKED_DOMAINS.has(domain);
}

async function readBody(request, headers) {
  const ct = headers["content-type"] || "";
  try {
    if (ct.includes(JSON_TYPE)) return await request.json();
    if (ct.includes("form")) return Object.fromEntries((await request.formData()).entries());
  } catch {
    return null;
  }
  return null;
}

function parseQueryMap(rawSearch) {
  const trimmed = String(rawSearch || "").trim().slice(0, MAX_SEARCH_LEN);
  const qs = trimmed.startsWith(QUERY_PREFIX) ? trimmed.slice(1) : trimmed;
  return { search: trimmed, params: Object.fromEntries(new URLSearchParams(qs)) };
}

async function enforceRateLimit(headers, env) {
  const ip = headers["cf-connecting-ip"] || "unknown";
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(ip));
  const bytes = new Uint8Array(digest);
  const hex = Array.from(bytes, (b) => b.toString(RADIX_HEX).padStart(HEX_PAD, "0")).join("");
  const key = `rl:${hex.slice(0, IP_HASH_HEX_LEN)}`;
  const rawCount = await env.WAITLIST.get(key);
  const count = rawCount ? parseInt(rawCount, RADIX_DECIMAL) : 0;
  if (count >= RATE_LIMIT_MAX) return false;
  await env.WAITLIST.put(key, String(count + 1), { expirationTtl: RATE_LIMIT_TTL_SEC });
  return true;
}

async function verifyTurnstile(token, headers, env) {
  if (!env.TURNSTILE_SECRET) return true;
  if (!token || String(token).trim() === "") return false;
  const payload = new URLSearchParams({
    secret: env.TURNSTILE_SECRET,
    response: String(token),
    remoteip: headers["cf-connecting-ip"] || "",
  });
  try {
    const res = await fetch(TURNSTILE_VERIFY_URL, { method: METHOD_POST, body: payload });
    if (!res.ok) return false;
    const data = await res.json();
    return Boolean(data.success);
  } catch {
    return false;
  }
}

function buildRecord(email, body, headers, request) {
  const { search, params } = parseQueryMap(body.search);
  const pick = (k) => String(body[k] || params[k] || "").trim().slice(0, MAX_UTM_LEN);
  return {
    email,
    at: new Date().toISOString(),
    country: request.cf && request.cf.country ? request.cf.country : "",
    page: String(body.page || DEFAULT_PAGE).trim().slice(0, MAX_PATH_LEN).replace(/[:\s]/g, "_"),
    search,
    utm_source: pick("utm_source"),
    utm_medium: pick("utm_medium"),
    utm_campaign: pick("utm_campaign"),
    utm_term: pick("utm_term"),
    referrer: String(body.referrer || headers.referer || "").slice(0, MAX_REFERRER_LEN),
    ua: (headers["user-agent"] || "").slice(0, MAX_UA_LEN),
  };
}

async function recordFunnelEvent(body, env, cors, isPageview) {
  const day = new Date().toISOString().slice(0, ISO_DAY_LEN);
  const pageRaw = String(body.page || body.path || DEFAULT_PAGE).trim().slice(0, MAX_PATH_LEN);
  const page = pageRaw.replace(/[:\s]/g, "_") || DEFAULT_PAGE;
  const { params } = parseQueryMap(body.search);
  const utmRaw = String(body.utm_source || params.utm_source || "").trim().slice(0, MAX_UTM_LEN);
  const utm = utmRaw.replace(/[:\s]/g, "_") || DEFAULT_UTM;
  const eventName = String(body.event || "").trim();
  if (!isPageview && !ALLOWED_EVENTS.has(eventName)) {
    return jsonOut({ error: "invalid event" }, STATUS_BAD_REQUEST, cors);
  }
  const key = isPageview ? `pv:${day}:${page}` : `ev:${day}:${eventName}:${page}:${utm}`;
  const rawCur = await env.WAITLIST.get(key);
  const cur = rawCur ? parseInt(rawCur, RADIX_DECIMAL) : 0;
  await env.WAITLIST.put(key, String(cur + 1));
  return jsonOut({ ok: true }, STATUS_OK, cors);
}

async function recordSignup(body, headers, request, env, cors) {
  const trap = String(body.company_url || body.website || body._gotcha || "").trim();
  if (trap) return jsonOut({ error: "invalid submission" }, STATUS_BAD_REQUEST, cors);
  const email = String(body.email || "").trim().toLowerCase();
  if (!isAcceptableEmail(email)) return jsonOut({ error: "invalid email" }, STATUS_BAD_REQUEST, cors);
  const token = body.cf_turnstile_response || body["cf-turnstile-response"] || body.turnstile_token;
  if (!(await verifyTurnstile(token, headers, env))) {
    return jsonOut({ error: "challenge failed" }, STATUS_FORBIDDEN, cors);
  }
  if (!(await enforceRateLimit(headers, env))) {
    return jsonOut({ error: "rate limit exceeded" }, STATUS_TOO_MANY, cors);
  }
  if (await env.WAITLIST.get(email)) return jsonOut({ ok: true, already: true }, STATUS_OK, cors);
  await env.WAITLIST.put(email, JSON.stringify(buildRecord(email, body, headers, request)));
  return jsonOut({ ok: true }, STATUS_OK, cors);
}

export default {
  async fetch(request, env) {
    const headers = Object.fromEntries(request.headers);
    const allowedOrigin = resolveAllowedOrigin(headers);
    const cors = { "Access-Control-Allow-Origin": allowedOrigin || PROD_ORIGIN, "Access-Control-Allow-Methods": ALLOW_METHODS, "Access-Control-Allow-Headers": ALLOW_HEADERS, Vary: "Origin" };
    if (request.method === METHOD_OPTIONS) return new Response(null, { status: STATUS_NO_CONTENT, headers: cors });
    if (request.method !== METHOD_POST) return jsonOut({ error: "POST only" }, STATUS_METHOD_NOT_ALLOWED, cors);
    if (allowedOrigin === null) return jsonOut({ error: "forbidden origin" }, STATUS_FORBIDDEN, cors);
    const ua = (headers["user-agent"] || "").trim();
    if (ua.length < MIN_UA_LEN || BOT_UA_RE.test(ua)) return jsonOut({ error: "blocked client" }, STATUS_FORBIDDEN, cors);
    const body = await readBody(request, headers);
    if (body === null) return jsonOut({ error: "invalid payload" }, STATUS_BAD_REQUEST, cors);
    const { pathname } = new URL(request.url);
    if (pathname === PATH_EVENT) return recordFunnelEvent(body, env, cors, false);
    if (pathname === PATH_PAGEVIEW) return recordFunnelEvent(body, env, cors, true);
    return recordSignup(body, headers, request, env, cors);
  },
};
