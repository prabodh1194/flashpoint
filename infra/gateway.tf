data "aws_ami" "al2023_arm64" {
  most_recent = true
  owners      = ["amazon"]
  filter {
    name   = "name"
    values = ["al2023-ami-*-arm64"]
  }
  filter {
    name   = "virtualization-type"
    values = ["hvm"]
  }
}

resource "aws_security_group" "gateway" {
  name        = "${local.prefix}-gateway"
  description = "Flashpoint gateway EC2"
  vpc_id      = aws_vpc.main.id

  ingress {
    description = "Gateway API"
    from_port   = 8080
    to_port     = 8080
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = local.tags
}

resource "aws_iam_role" "gateway" {
  name = "${local.prefix}-gateway"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ec2.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })

  tags = local.tags
}

resource "aws_iam_role_policy" "gateway_ecs" {
  name = "ecs-fargate-ops"
  role = aws_iam_role.gateway.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = [
          "ecs:RunTask",
          "ecs:StopTask",
          "ecs:DescribeTasks",
          "ecs:ListTasks",
          "ecs:TagResource",
        ]
        Resource = "*"
      },
      {
        # Required to pass the task role to ECS
        Effect   = "Allow"
        Action   = "iam:PassRole"
        Resource = [
          aws_iam_role.ecs_execution.arn,
          aws_iam_role.spark_task.arn,
        ]
      },
      {
        Effect = "Allow"
        Action = [
          "dynamodb:GetItem",
          "dynamodb:PutItem",
          "dynamodb:UpdateItem",
          "dynamodb:DeleteItem",
          "dynamodb:Query",
          "dynamodb:Scan",
          "dynamodb:BatchWriteItem",
        ]
        Resource = [
          aws_dynamodb_table.warehouses.arn,
          aws_dynamodb_table.meters.arn,
          aws_dynamodb_table.queries.arn,
          aws_dynamodb_table.plans.arn,
        ]
      },
      {
        Effect   = "Allow"
        Action   = ["s3:PutObject", "s3:GetObject", "s3:DeleteObject"]
        Resource = "${aws_s3_bucket.query_results.arn}/*"
      },
      {
        # AWS Pricing API does not support resource-level permissions
        Effect   = "Allow"
        Action   = "pricing:GetProducts"
        Resource = "*"
      },
      {
        # Cost Center view: tagged-resource inventory, billing data, EC2 state
        Effect   = "Allow"
        Action   = [
          "tag:GetResources",
          "ce:GetCostAndUsage",
          "ec2:DescribeInstances",
          "ec2:DescribeVolumes",
        ]
        Resource = "*"
      },
    ]
  })
}

resource "aws_iam_role_policy_attachment" "gateway_ssm" {
  role       = aws_iam_role.gateway.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_instance_profile" "gateway" {
  name = "${local.prefix}-gateway"
  role = aws_iam_role.gateway.name
}

resource "aws_instance" "gateway" {
  ami                         = data.aws_ami.al2023_arm64.id
  instance_type               = var.gateway_instance_type
  subnet_id                   = aws_subnet.public[0].id
  vpc_security_group_ids      = [aws_security_group.gateway.id]
  iam_instance_profile        = aws_iam_instance_profile.gateway.name
  associate_public_ip_address = true

  # 8 GB gp3 is the floor: the gateway only holds the OS, uv and the repo.
  root_block_device {
    volume_size = 8
    volume_type = "gp3"
  }

  # Root EBS volume does NOT inherit instance tags — tag it explicitly so the
  # volume shows up in tag-based cost attribution (Cost Center view).
  volume_tags = local.tags

  user_data = base64encode(templatefile("${path.module}/gateway-init.sh", {
    cluster            = aws_ecs_cluster.flashpoint.name
    task_def           = aws_ecs_task_definition.driver.arn
    executor_task_def  = aws_ecs_task_definition.executor.arn
    subnets            = join(",", aws_subnet.public[*].id)
    security_group     = aws_security_group.spark_task.id
    region             = var.region
    branch             = var.gateway_branch
    warehouses_table     = aws_dynamodb_table.warehouses.name
    meters_table       = aws_dynamodb_table.meters.name
    queries_table      = aws_dynamodb_table.queries.name
    plans_table        = aws_dynamodb_table.plans.name
    query_results_bucket = aws_s3_bucket.query_results.bucket
  }))

  tags = merge(local.tags, { Name = "${local.prefix}-gateway" })
}
