# Waitlist Worker (`flashpoint-waitlist`)

Cloudflare Worker serving `https://waitlist.flashpointdb.com/`:
- `POST /`: origin/referer check, bot UA & disposable-domain filter, honeypot (`company_url`), per-IP KV rate limit, optional Turnstile verification (`TURNSTILE_SECRET`), and attribution JSON stored in `WAITLIST` KV.
- `POST /event`: cookieless funnel counters (`ev:<YYYY-MM-DD>:<event>:<page>:<utm_source>`).

## Deploy

```sh
./infra/cloudflare/waitlist/deploy.sh
```
