"""Runtime spend-freeze guard preventing accidental cloud or Snowflake charges ($0 policy)."""

import os

from demo_net import die

ALLOW_CLOUD_SPEND_ENV = 'FLASHPOINT_ALLOW_CLOUD_SPEND'


def require_cloud_spend(action: str) -> None:
    """Abort paid cloud/Snowflake runs unless explicitly unlocked."""
    if ALLOW_CLOUD_SPEND_ENV in os.environ and os.environ[ALLOW_CLOUD_SPEND_ENV] == '1':
        return
    die(f'{action} blocked: cloud spend frozen at $0 (set {ALLOW_CLOUD_SPEND_ENV}=1 to unlock)')
