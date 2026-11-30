#!/bin/bash
set -euo pipefail

apt-get update -y
apt-get install -y python3 python3-pip git curl ca-certificates

curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=/usr/local/bin sh

REPO_DIR="/opt/flashpoint"
REPO_BRANCH="${branch}"
if [ -d "$REPO_DIR/.git" ]; then
  git -C "$REPO_DIR" fetch origin
  git -C "$REPO_DIR" checkout "$REPO_BRANCH"
  git -C "$REPO_DIR" pull origin "$REPO_BRANCH"
else
  git clone --branch "$REPO_BRANCH" https://github.com/prabodh1194/flashpoint.git "$REPO_DIR"
fi

cd "$REPO_DIR/gateway"
uv sync --python python3

cat > /etc/flashpoint-gateway.env <<EOF
FLASHPOINT_CLOUD=gcp
GOOGLE_CLOUD_PROJECT=${project_id}
GCP_REGION=${region}
GCP_ZONE=${zone}
FLASHPOINT_GCP_PREFIX=${prefix}
FLASHPOINT_GCP_NETWORK=${network}
FLASHPOINT_GCP_SUBNET=${subnet}
FLASHPOINT_GCP_SPARK_SA=${spark_sa_email}
FLASHPOINT_GCP_ARTIFACT_REPO=${artifact_repo}
FLASHPOINT_WAREHOUSES_COLLECTION=${warehouses_collection}
FLASHPOINT_METERS_COLLECTION=${meters_collection}
FLASHPOINT_QUERIES_COLLECTION=${queries_collection}
FLASHPOINT_QUERY_RESULTS_BUCKET=gs://${query_results_bucket}
EOF

cat > /etc/systemd/system/flashpoint-gateway.service <<'UNIT'
[Unit]
Description=Flashpoint Gateway (GCP)
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/opt/flashpoint/gateway
EnvironmentFile=/etc/flashpoint-gateway.env
ExecStart=/opt/flashpoint/gateway/.venv/bin/python main.py
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
UNIT

systemctl daemon-reload
systemctl enable flashpoint-gateway
systemctl start flashpoint-gateway
