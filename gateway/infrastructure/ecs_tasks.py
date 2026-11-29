"""ECS task management helpers for the Flashpoint gateway."""

import logging

import boto3

from config import CLUSTER, EXECUTOR_TASK_DEF, REGION, SECURITY_GROUP, SUBNETS, TASK_DEF
from domain.models import LaunchResult, pick

log = logging.getLogger(__name__)

ecs = boto3.client('ecs', region_name=REGION)

_AWSSVC_NETWORK = {
    'awsvpcConfiguration': {
        'subnets': SUBNETS,
        'securityGroups': [SECURITY_GROUP],
        'assignPublicIp': 'ENABLED',
    }
}
SPARK_MASTER_PORT = 7077


def _task_tags(warehouse_name: str) -> list[dict]:
    return [
        {'key': 'Project', 'value': 'flashpoint'},
        {'key': 'Warehouse', 'value': warehouse_name},
    ]


def run_driver_task(warehouse_name: str) -> str:
    resp = ecs.run_task(
        cluster=CLUSTER,
        taskDefinition=TASK_DEF,
        launchType='FARGATE',
        tags=_task_tags(warehouse_name),
        networkConfiguration=_AWSSVC_NETWORK,
    )
    failures = pick(resp, 'failures', [])
    if failures:
        raise RuntimeError(f'RunTask failed: {failures}')
    return resp['tasks'][0]['taskArn']


def wait_running(task_arn: str) -> None:
    waiter = ecs.get_waiter('tasks_running')
    waiter.wait(cluster=CLUSTER, tasks=[task_arn])


def private_ip(task_arn: str) -> str:
    resp = ecs.describe_tasks(cluster=CLUSTER, tasks=[task_arn])
    details = resp['tasks'][0]['attachments'][0]['details']
    return next(d['value'] for d in details if d['name'] == 'privateIPv4Address')


def run_executor_tasks(master_url: str, count: int, warehouse_name: str) -> list[str]:
    """Launch `count` Fargate Spot executor tasks in a single RunTask call."""
    env_vars = [{'name': 'SPARK_MASTER_URL', 'value': master_url}]
    container_ov = [{'name': 'spark-executor', 'environment': env_vars}]
    resp = ecs.run_task(
        count=count,
        cluster=CLUSTER,
        taskDefinition=EXECUTOR_TASK_DEF,
        capacityProviderStrategy=[{'capacityProvider': 'FARGATE_SPOT', 'weight': 1}],
        tags=_task_tags(warehouse_name),
        networkConfiguration=_AWSSVC_NETWORK,
        overrides={'containerOverrides': container_ov},
    )
    failures = pick(resp, 'failures', [])
    if failures:
        log.error('Executor RunTask failures: %d/%d — %s', len(failures), count, failures)
    return [t['taskArn'] for t in pick(resp, 'tasks', [])]


def is_running(task_arn: str) -> bool:
    resp = ecs.describe_tasks(cluster=CLUSTER, tasks=[task_arn])
    tasks = pick(resp, 'tasks', [])
    if not tasks:
        return False
    return pick(tasks[0], 'lastStatus', '') == 'RUNNING'


def stop_task_arns(arns: list[str], reason: str = '') -> None:
    """Best-effort ECS StopTask across a list of task ARNs."""
    for arn in arns:
        try:
            if reason:
                ecs.stop_task(cluster=CLUSTER, task=arn, reason=reason)
            else:
                ecs.stop_task(cluster=CLUSTER, task=arn)
        except Exception as exc:  # code-guard: keep
            log.error('Failed to stop task %s: %s', arn, exc)


def stop_tasks(warehouse_record: dict) -> None:
    task_arn = pick(warehouse_record, 'task_arn', '')
    exec_arns = pick(warehouse_record, 'executor_arns', []) or []
    arns = ([task_arn] if task_arn else []) + list(exec_arns)
    stop_task_arns(arns)


def stop_orphan_tasks(warehouse_name: str) -> None:
    """Stop every task tagged for a warehouse whose launch must be rolled back."""
    resp = ecs.list_tasks(
        cluster=CLUSTER,
        tags=[{'key': 'Warehouse', 'value': warehouse_name}],
    )
    stop_task_arns(pick(resp, 'taskArns', []))


def launch_driver_with_executors(
    warehouse_name: str, executor_count: int, grpc_port: int
) -> LaunchResult:
    """Launch a Fargate driver plus Spot executors and return connection metadata."""
    task_arn = run_driver_task(warehouse_name)
    log.info('Driver task launched: %s', task_arn)
    wait_running(task_arn)
    task_ip = private_ip(task_arn)
    master_url = f'spark://{task_ip}:{SPARK_MASTER_PORT}'
    endpoint = f'sc://{task_ip}:{grpc_port}'
    log.info('Driver ready — master=%s endpoint=%s', master_url, endpoint)
    executor_arns = run_executor_tasks(master_url, executor_count, warehouse_name)
    log.info('Launched %d executor tasks (Spot): %s', len(executor_arns), executor_arns)
    return LaunchResult(
        task_arn=task_arn,
        task_ip=task_ip,
        endpoint=endpoint,
        executor_arns=executor_arns,
    )
