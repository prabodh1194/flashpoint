# Cloudflare stack

This stack manages DNS, the legacy-domain redirect, and the waitlist Worker route for Flashpoint DB. Because `scripts/teardown.sh` runs `tofu destroy` on the AWS stack to guarantee zero spend, this directory keeps its own state so DNS does not disappear with it.

## Managed and unmanaged resources

| File | Resources |
|---|---|
| `dns.tf` | GitHub Pages A/AAAA records for the apex, a `www` CNAME, proxied placeholders on the legacy domain so the redirect can fire, and the `AAAA 100::` record that routes the waitlist Worker |
| `redirect.tf` | A 301 from `sparksql.dev` to `flashpointdb.com` that preserves path and query |

A few things stay outside this directory. The `TXT` record holding the Google Search Console verification token is a one-off verification value, and the waitlist Worker's code and KV namespace live elsewhere (only the DNS route lives here). Domain registration is also unmanaged because Cloudflare's provider removed `cloudflare_registrar_domain` in `5.28.0` (`5.26.0` still had it for auto-renew, privacy, and transfer lock). Auto-renew stays a dashboard setting until the provider brings that resource back or another resource replaces it; the domain currently runs to `2028-09-30` with auto-renew on.

## Setup and GitHub Pages order

First create an API token in the Cloudflare dashboard under My Profile → API Tokens with `Zone → DNS → Edit`, `Zone → Zone Settings → Read`, and `Zone → Config Rules → Edit`, then export it in your shell so it is never written to a file in this repo:

```sh
export CLOUDFLARE_API_TOKEN=...
```

Real account identifiers already live in `terraform.tfvars`, which is git-ignored, while `terraform.tfvars.example` documents every field. Because the DNS resources already exist from manual dashboard setup, `imports.tf` adopts them into state instead of creating duplicates, and those import blocks become no-ops once everything is in state.

```sh
tofu init
tofu plan -var-file=terraform.tfvars    # expect imports, no creates
tofu apply -var-file=terraform.tfvars
```

When setting up GitHub Pages, apply this stack with `proxy_pages_records = false` (DNS only), then open repository Settings → Pages → Custom domain and set `flashpointdb.com` so GitHub writes the `CNAME` file and issues a certificate. Once **Enforce HTTPS** becomes available, enable it. Only flip `proxy_pages_records = true` and re-apply if you want Cloudflare in front of Pages, because GitHub already serves the static site from its own CDN and the proxy just adds an extra hop.

## Verify

```sh
curl -sI https://flashpointdb.com | head -1
curl -sI https://sparksql.dev/quickstart.html | grep -i '^location'
```

The second command should print `https://flashpointdb.com/quickstart.html`.
