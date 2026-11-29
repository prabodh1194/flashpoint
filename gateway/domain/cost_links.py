"""AWS Console deep-link builders for Cost Center resource rows."""

from config import REGION

FARGATE_ARN_PARTS = 3


def _fargate_console_url(arn: str) -> str:
    parts = arn.split('/')
    if len(parts) != FARGATE_ARN_PARTS or ':task' not in parts[0]:
        return ''
    return (
        f'https://{REGION}.console.aws.amazon.com/ecs/home?region={REGION}'
        f'#/clusters/{parts[1]}/tasks/{parts[2]}/details'
    )


def _compute_console_url(arn_or_id: str, kind: str) -> str:
    if kind == 'ec2' and arn_or_id.startswith('i-'):
        return f'https://{REGION}.console.aws.amazon.com/ec2/home?region={REGION}#InstanceDetails:instanceId={arn_or_id}'
    if kind == 'ebs' and arn_or_id.startswith('vol-'):
        return f'https://{REGION}.console.aws.amazon.com/ec2/home?region={REGION}#VolumeDetails:volumeId={arn_or_id}'
    if kind == 'dynamodb' and ':dynamodb:' in arn_or_id:
        table = arn_or_id.split('/')[-1]
        return (
            f'https://{REGION}.console.aws.amazon.com/dynamodbv2/home?region={REGION}#table/{table}'
        )
    if kind == 'vpc':
        vpc_id = arn_or_id.split('/')[-1]
        if vpc_id.startswith('vpc-'):
            return f'https://{REGION}.console.aws.amazon.com/vpc/home?region={REGION}#VpcDetails:vpcId={vpc_id}'
    return ''


def console_url(arn_or_id: str, kind: str) -> str:
    """Build AWS Console deep link for a resource row, or '' when unlinkable."""
    if kind == 'fargate':
        return _fargate_console_url(arn_or_id)
    if kind == 's3':
        return f'https://s3.console.aws.amazon.com/s3/buckets/{arn_or_id.split(":")[-1]}?region={REGION}'
    if kind == 'ecr':
        return f'https://{REGION}.console.aws.amazon.com/ecr/repositories?region={REGION}'
    if kind == 'logs':
        return f'https://{REGION}.console.aws.amazon.com/cloudwatch/home?region={REGION}#logsV2:log-groups'
    return _compute_console_url(arn_or_id, kind)
