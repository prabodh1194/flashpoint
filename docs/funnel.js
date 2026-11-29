const WAITLIST_ENDPOINT = "https://waitlist.flashpointdb.com";
const EVENT_ENDPOINT = "https://waitlist.flashpointdb.com/event";
const JSON_TYPE = "application/json";
const METHOD_POST = "POST";
const SCROLL_THRESHOLD = 0.75;
const STATUS_TOO_MANY = 429;
const EV_WAITLIST_SIGNUP = "waitlist_signup";
const EV_SCROLL_75 = "scroll_75";
const EV_QUICKSTART = "quickstart_click";
const EV_CASE_STUDY = "case_study_click";
const EV_GITHUB = "github_click";
const EV_CTA = "cta_click";

function noop() {}

function trackEvent(name) {
  if (window.umami && window.umami.track) {
    window.umami.track(name, { path: location.pathname });
  }
  const payload = JSON.stringify({
    event: name,
    page: location.pathname,
    search: location.search,
  });
  fetch(EVENT_ENDPOINT, {
    method: METHOD_POST,
    keepalive: true,
    headers: { "Content-Type": JSON_TYPE },
    body: payload,
  }).then(noop, noop);
}

function showStatus(note, msg) {
  if (note) note.textContent = msg;
}

function applyWaitlistResult(res, data, els) {
  if (res.ok && data && data.ok) {
    const msg = data.already
      ? "You are already on the list."
      : "You are on the list. One email when signup opens.";
    showStatus(els.note, msg);
    els.email.value = "";
    trackEvent(EV_WAITLIST_SIGNUP);
    return;
  }
  if (res.status === STATUS_TOO_MANY) {
    showStatus(els.note, "Too many attempts. Try again in a bit.");
    return;
  }
  showStatus(els.note, "That address did not look right. Try again.");
}

function submitWaitlistForm(form, ev) {
  ev.preventDefault();
  const emailEl = form.querySelector("input[type=email]");
  const hpEl = form.querySelector('input[name="company_url"], input[name="_gotcha"]');
  const button = form.querySelector("button");
  const note = form.parentNode.querySelector(".form-note, .note");
  const email = (emailEl.value || "").trim();
  const companyUrl = hpEl ? (hpEl.value || "").trim() : "";
  if (email.length === 0) return;
  button.disabled = true;
  showStatus(note, "Adding you to the list...");
  const payload = { email, company_url: companyUrl, page: location.pathname, search: location.search, referrer: document.referrer };
  fetch(WAITLIST_ENDPOINT, { method: METHOD_POST, headers: { "Content-Type": JSON_TYPE }, body: JSON.stringify(payload) })
    .then((res) => res.json().then((d) => ({ res, d }), () => ({ res, d: null })))
    .then(({ res, d }) => applyWaitlistResult(res, d, { email: emailEl, note }), () => showStatus(note, "Could not reach the waitlist. Try again in a moment."))
    .then(() => { button.disabled = false; });
}

function setupScrollTracking() {
  let fired = false;
  addEventListener("scroll", () => {
    if (fired) return;
    const h = document.documentElement;
    if ((h.scrollTop + innerHeight) / h.scrollHeight >= SCROLL_THRESHOLD) {
      fired = true;
      trackEvent(EV_SCROLL_75);
    }
  }, { passive: true });
}

function trackLinkClick(ev) {
  const link = ev.target && ev.target.closest ? ev.target.closest("a") : null;
  if (link === null) return;
  const href = link.getAttribute("href") || "";
  if (href.includes("quickstart.html")) return trackEvent(EV_QUICKSTART);
  if (href.includes("case-study.html")) return trackEvent(EV_CASE_STUDY);
  if (href.includes("github.com")) return trackEvent(EV_GITHUB);
  if (href.includes("#waitlist") || href.includes("#cta") || link.matches(".btn-primary, .btn.primary, a.btn")) {
    trackEvent(EV_CTA);
  }
}

document.querySelectorAll("form.wl, form.wlform, form.cta, form.waitlist-form").forEach((form) => {
  form.action = WAITLIST_ENDPOINT;
  form.addEventListener("submit", (ev) => submitWaitlistForm(form, ev));
});
document.addEventListener("click", trackLinkClick);
setupScrollTracking();
