#!/usr/bin/env python3
"""Verify cross-tenant GCS prefix isolation (#15) via GCP STS Credential Access Boundaries."""

import argparse
import json
import subprocess
import urllib.parse

from cloud_guard import require_cloud_spend
from demo_net import expect_status, http_json, ok

DEFAULT_BUCKET = 'flashpoint-dev-query-results-gen-lang-client-0006564151'
HTTP_FORBIDDEN = 403
STS_URL = 'https://sts.googleapis.com/v1/token'


def _gcloud_token() -> str:
    return subprocess.check_output(['gcloud', 'auth', 'print-access-token'], text=True).strip()


def _gcs_url(bucket: str, obj: str, method: str) -> str:
    quoted = urllib.parse.quote(obj, safe='')
    if method == 'POST':
        return f'https://storage.googleapis.com/upload/storage/v1/b/{bucket}/o?uploadType=media&name={quoted}'
    base = f'https://storage.googleapis.com/storage/v1/b/{bucket}/o/{quoted}'
    return f'{base}?alt=media' if method == 'GET' else base


def _downscope_tenant_token(parent_token: str, bucket: str, tenant: str) -> str:
    cond = f"resource.name.startsWith('projects/_/buckets/{bucket}/objects/tenants/{tenant}/')"
    rule = {
        'availableResource': f'//storage.googleapis.com/projects/_/buckets/{bucket}',
        'availablePermissions': ['inRole:roles/storage.objectAdmin'],
        'availabilityCondition': {'expression': cond},
    }
    payload = json.dumps({
        'grantType': 'urn:ietf:params:oauth:grant-type:token-exchange',
        'requestedTokenType': 'urn:ietf:params:oauth:token-type:access_token',
        'subjectToken': parent_token,
        'subjectTokenType': 'urn:ietf:params:oauth:token-type:access_token',
        'options': json.dumps({'accessBoundary': {'accessBoundaryRules': [rule]}}),
    }).encode()
    return str(http_json('POST', STS_URL, payload=payload)['access_token'])


def _check_access(bucket: str, alpha_obj: str, beta_obj: str, alpha_tok: str) -> None:
    hdrs = {'Authorization': f'Bearer {alpha_tok}'}
    http_json('GET', _gcs_url(bucket, alpha_obj, 'GET'), headers=hdrs)
    expect_status('GET', _gcs_url(bucket, beta_obj, 'GET'), HTTP_FORBIDDEN, headers=hdrs)


def _cleanup(bucket: str, parent: str, alpha_obj: str, beta_obj: str) -> None:
    hdrs = {'Authorization': f'Bearer {parent}'}
    http_json('DELETE', _gcs_url(bucket, alpha_obj, 'DELETE'), headers=hdrs)
    http_json('DELETE', _gcs_url(bucket, beta_obj, 'DELETE'), headers=hdrs)


def _run_checked(bucket: str, parent: str, alpha_obj: str, beta_obj: str) -> None:
    try:
        alpha_tok = _downscope_tenant_token(parent, bucket, 'alpha')
        _check_access(bucket, alpha_obj, beta_obj, alpha_tok)
    finally:
        _cleanup(bucket, parent, alpha_obj, beta_obj)


def _verify_bucket_isolation(bucket: str) -> None:
    parent = _gcloud_token()
    alpha_obj, beta_obj = 'tenants/alpha/verify.txt', 'tenants/beta/secret.txt'
    hdrs = {'Authorization': f'Bearer {parent}', 'Content-Type': 'application/json'}
    http_json('POST', _gcs_url(bucket, alpha_obj, 'POST'), b'{"tenant":"alpha"}', hdrs)
    http_json('POST', _gcs_url(bucket, beta_obj, 'POST'), b'{"tenant":"beta"}', hdrs)
    _run_checked(bucket, parent, alpha_obj, beta_obj)


def main() -> None:
    parser = argparse.ArgumentParser(description='Verify cross-tenant GCS IAM isolation (#15).')
    parser.add_argument('--bucket', default=DEFAULT_BUCKET)
    args = parser.parse_args()
    require_cloud_spend('GCP STS tenant isolation test')
    _verify_bucket_isolation(args.bucket)
    ok(f'GCP STS tenant isolation verified on gs://{args.bucket} (alpha=200, beta=403)')


if __name__ == '__main__':
    main()
