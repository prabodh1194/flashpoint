"""Local development server — boots the Flashpoint gateway without AWS."""

import os
from unittest.mock import MagicMock, patch

LOCAL_DEFAULTS = {
    'FLASHPOINT_ECS_CLUSTER': 'local',
    'FLASHPOINT_DRIVER_TASK_DEF': 'local-driver',
    'FLASHPOINT_EXECUTOR_TASK_DEF': 'local-executor',
    'FLASHPOINT_SUBNETS': 'local',
    'FLASHPOINT_SECURITY_GROUP': 'local',
    'AWS_DEFAULT_REGION': 'us-east-1',
    'FLASHPOINT_WAREHOUSES_TABLE': 'local-warehouses',
    'FLASHPOINT_METERS_TABLE': 'local-meters',
    'FLASHPOINT_QUERIES_TABLE': 'local-queries',
    'FLASHPOINT_PLANS_TABLE': 'local-plans',
    'FLASHPOINT_QUERY_RESULTS_BUCKET': 'local-bucket',
    'AWS_ACCESS_KEY_ID': 'local',
    'AWS_SECRET_ACCESS_KEY': 'local',
}
for _key, _val in LOCAL_DEFAULTS.items():
    os.environ.setdefault(_key, _val)

patch('boto3.client', return_value=MagicMock()).start()
patch('boto3.resource', return_value=MagicMock()).start()

import uvicorn  # noqa: E402

from dev.local_costs import install_local_costs  # noqa: E402
from dev.local_ecs import install_local_ecs  # noqa: E402
from dev.local_plans import install_local_plans  # noqa: E402
from dev.local_queries import install_local_queries  # noqa: E402
from dev.local_store import install_local_store  # noqa: E402
from main import GATEWAY_PORT, app  # noqa: E402

BANNER_WIDTH = 50

install_local_ecs()
install_local_store()
install_local_queries()
install_local_plans()
install_local_costs()

print('─' * BANNER_WIDTH)
print('Flashpoint local dev server — http://localhost:8080')
print('All AWS calls mocked; DynamoDB is in-memory.')
print('─' * BANNER_WIDTH)

uvicorn.run(app, host='0.0.0.0', port=GATEWAY_PORT, log_level='info')
