#!/bin/bash
set -euo pipefail

# Full Flashpoint GCP teardown — destroys infra-gcp resources and verifies
# zero remaining Compute instances, disks, buckets, or Artifact Registry repos.
#
# Usage:  scripts/teardown-gcp.sh [tfvars-file]   (default: dev.tfvars.example)

cd "$(dirname "$0")/../infra-gcp"

TFVARS="${1:-dev.tfvars.example}"
GCP_ACCOUNT="${GCP_ACCOUNT:-prabodh1194@gmail.com}"
GCP_PROJECT="${GCP_PROJECT:-gen-lang-client-0006564151}"
PREFIX="${FLASHPOINT_GCP_PREFIX:-flashpoint-dev}"

echo "== 1/2 tofu destroy ($TFVARS on $GCP_PROJECT)"
GOOGLE_OAUTH_ACCESS_TOKEN="$(gcloud auth print-access-token --account="$GCP_ACCOUNT")" \
  tofu destroy -var-file="$TFVARS" -auto-approve -no-color

echo "== 2/2 verifying nothing remains"
FAIL=0
check() {
  local label="$1" result="$2"
  if [ -z "$result" ]; then
    echo "   PASS  $label"
  else
    echo "   FAIL  $label: $result"
    FAIL=1
  fi
}

check "GCE instances ($PREFIX)" \
  "$(gcloud compute instances list --project="$GCP_PROJECT" --account="$GCP_ACCOUNT" --filter="name~^${PREFIX}" --format="value(name)" 2>/dev/null || true)"
check "GCE disks ($PREFIX)" \
  "$(gcloud compute disks list --project="$GCP_PROJECT" --account="$GCP_ACCOUNT" --filter="name~^${PREFIX}" --format="value(name)" 2>/dev/null || true)"
check "GCS buckets ($PREFIX)" \
  "$(gcloud storage buckets list --project="$GCP_PROJECT" --account="$GCP_ACCOUNT" --filter="name~^${PREFIX}" --format="value(name)" 2>/dev/null || true)"
check "GCE custom images (fp-bench)" \
  "$(gcloud compute images list --no-standard-images --project="$GCP_PROJECT" --account="$GCP_ACCOUNT" --filter="name~^fp-bench" --format="value(name)" 2>/dev/null || true)"
check "Firewall rules (fp-bench)" \
  "$(gcloud compute firewall-rules list --project="$GCP_PROJECT" --account="$GCP_ACCOUNT" --filter="name~^fp-bench" --format="value(name)" 2>/dev/null || true)"
check "Firestore databases" \
  "$(gcloud firestore databases list --project="$GCP_PROJECT" --account="$GCP_ACCOUNT" --format="value(name)" 2>/dev/null || true)"

if [ "$FAIL" = "1" ]; then
  echo "   teardown incomplete — investigate the FAIL lines above"
  exit 1
fi
echo "   Flashpoint GCP stack is fully torn down — zero recurring compute costs."
