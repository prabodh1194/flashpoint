"""No-op ECS task launcher and reconcile stubs for local_dev."""

from application import reconcile
from domain.models import LaunchResult
from infrastructure import ecs_tasks


def _local_run_driver(name: str) -> str:
    return f'local-driver-{name}'


def _local_run_executors(_master_url: str, count: int, name: str) -> list[str]:
    return [f'local-exec-{name}-{i}' for i in range(count)]


def _local_launch(name: str, executor_count: int, grpc_port: int) -> LaunchResult:
    return LaunchResult(
        task_arn=f'local-driver-{name}',
        task_ip='127.0.0.1',
        endpoint=f'sc://127.0.0.1:{grpc_port}',
        executor_arns=[f'local-exec-{name}-{i}' for i in range(executor_count)],
    )


def install_local_ecs() -> None:
    ecs_tasks.run_driver_task = _local_run_driver  # ty: ignore[invalid-assignment]
    ecs_tasks.wait_running = lambda _arn: None  # ty: ignore[invalid-assignment]
    ecs_tasks.private_ip = lambda _arn: '127.0.0.1'  # ty: ignore[invalid-assignment]
    ecs_tasks.run_executor_tasks = _local_run_executors  # ty: ignore[invalid-assignment]
    ecs_tasks.is_running = lambda _arn: True  # ty: ignore[invalid-assignment]
    ecs_tasks.stop_tasks = lambda _record: None  # ty: ignore[invalid-assignment]
    ecs_tasks.launch_driver_with_executors = _local_launch  # ty: ignore[invalid-assignment]
    reconcile.reconcile = lambda _cluster: None  # ty: ignore[invalid-assignment]
