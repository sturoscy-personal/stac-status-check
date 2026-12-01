locals {
  # Naming: <name>-<component>-<environment>. "/" is used only where AWS allows it
  # (Secrets Manager, CloudWatch log group); ECS, ELB, IAM and security group names cannot contain it.
  prefix = "${var.name}-${var.environment}" # for descriptions only
  names = {
    ecr           = "${var.name}-ecr-${var.environment}"
    secret_kafka  = "${var.name}-kafka/${var.environment}"
    log_group     = "/ecs/${var.name}-service/${var.environment}"
    role_exec     = "${var.name}-execution-${var.environment}"
    role_task     = "${var.name}-task-${var.environment}"
    sg_alb        = "${var.name}-alb-sg-${var.environment}"
    sg_task       = "${var.name}-task-sg-${var.environment}"
    alb           = "${var.name}-alb-${var.environment}" # max 32 chars
    target_group  = "${var.name}-tg-${var.environment}"  # max 32 chars
    cluster       = "${var.name}-cluster-${var.environment}"
    task_def      = "${var.name}-taskdef-${var.environment}"
    service       = "${var.name}-service-${var.environment}"
    certificate   = "${var.name}-${var.environment}.example.internal"
  }

  auth_configured = var.globus_client_id != "" && var.globus_client_secret != ""
  # HTTPS certificate, in order of preference: a certificate you pass in, an ACM certificate issued for
  # var.hostname (DNS-validated in Route 53), or a self-signed one (testing only).
  has_hostname    = var.hostname != ""
  issue_cert      = local.has_hostname && var.certificate_arn == ""
  self_signed     = !local.has_hostname && var.certificate_arn == ""
  certificate_arn = var.certificate_arn != "" ? var.certificate_arn : (local.issue_cert ? one(aws_acm_certificate_validation.dns[*].certificate_arn) : one(aws_acm_certificate.self_signed[*].arn))
  public_host     = local.has_hostname ? var.hostname : aws_lb.app.dns_name
  image           = var.container_image != "" ? var.container_image : "${aws_ecr_repository.app.repository_url}:${var.image_tag}"

  app_env = merge(
    {
      KAFKA_BOOTSTRAP_SERVERS = var.kafka_bootstrap_servers
      KAFKA_SECURITY_PROTOCOL = "SASL_SSL"
      KAFKA_SASL_MECHANISM    = var.kafka_sasl_mechanism
      TOPICS                  = join(",", var.topics)
      ERROR_TOPICS            = join(",", var.error_topics)
    },
    # An empty ACTIVE_TOPICS would DISABLE freshness checks, so only set it when asked.
    var.active_topics == null ? {} : { ACTIVE_TOPICS = join(",", var.active_topics) },
    var.extra_env,
  )
}

# ====================================================================== registry + logs
resource "aws_ecr_repository" "app" {
  name                 = local.names.ecr
  image_tag_mutability = "MUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }
}

resource "aws_ecr_lifecycle_policy" "app" {
  repository = aws_ecr_repository.app.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep the 10 most recent images"
      selection    = { tagStatus = "any", countType = "imageCountMoreThan", countNumber = 10 }
      action       = { type = "expire" }
    }]
  })
}

resource "aws_cloudwatch_log_group" "app" {
  name              = local.names.log_group
  retention_in_days = var.log_retention_days
}

# ====================================================================== secrets
# NOTE: values passed through Terraform variables are stored in the Terraform state file.
# Keep state in an encrypted, access-controlled backend (e.g. S3 + KMS), or set the secret
# value out-of-band and remove aws_secretsmanager_secret_version from this module.
resource "aws_secretsmanager_secret" "kafka" {
  name                    = local.names.secret_kafka
  description             = "Confluent Cloud API key/secret for ${local.prefix}"
  recovery_window_in_days = 7
}

resource "aws_secretsmanager_secret_version" "kafka" {
  secret_id = aws_secretsmanager_secret.kafka.id
  secret_string = jsonencode({
    api_key    = var.kafka_api_key
    api_secret = var.kafka_api_secret
  })
}

# ====================================================================== IAM
data "aws_iam_policy_document" "ecs_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

# Execution role: lets ECS pull the image, write logs and read the Kafka secret at startup.
resource "aws_iam_role" "execution" {
  name               = local.names.role_exec
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

resource "aws_iam_role_policy_attachment" "execution_managed" {
  role       = aws_iam_role.execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

data "aws_iam_policy_document" "read_kafka_secret" {
  statement {
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [aws_secretsmanager_secret.kafka.arn]
  }
}

resource "aws_iam_role_policy" "execution_secret" {
  name   = "read-kafka-secret"
  role   = aws_iam_role.execution.id
  policy = data.aws_iam_policy_document.read_kafka_secret.json
}

# Task role: the application itself calls no AWS APIs, so it gets no permissions.
resource "aws_iam_role" "task" {
  name               = local.names.role_task
  assume_role_policy = data.aws_iam_policy_document.ecs_assume.json
}

# ====================================================================== security groups
data "aws_vpc" "this" {
  id = var.vpc_id
}

resource "aws_security_group" "alb" {
  name        = local.names.sg_alb
  description = "Load balancer for ${local.prefix}"
  vpc_id      = var.vpc_id

  ingress {
    description = "HTTPS"
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = var.allowed_cidrs
  }

  ingress {
    description = "HTTP (redirects to HTTPS)"
    from_port   = 80
    to_port     = 80
    protocol    = "tcp"
    cidr_blocks = var.allowed_cidrs
  }

  egress {
    description = "To the task"
    from_port   = 8080
    to_port     = 8080
    protocol    = "tcp"
    cidr_blocks = [data.aws_vpc.this.cidr_block]
  }

  # The ALB talks to the Globus Auth endpoints for sign-in.
  egress {
    description = "HTTPS to the identity provider"
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_security_group" "task" {
  name        = local.names.sg_task
  description = "ECS task for ${local.prefix}"
  vpc_id      = var.vpc_id

  ingress {
    description     = "From the load balancer only"
    from_port       = 8080
    to_port         = 8080
    protocol        = "tcp"
    security_groups = [aws_security_group.alb.id]
  }

  egress {
    description = "Kafka (9092), HTTPS to ECR / Secrets Manager / CloudWatch"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

# ====================================================================== load balancer
resource "aws_lb" "app" {
  name                       = local.names.alb
  load_balancer_type         = "application"
  internal                   = false
  subnets                    = var.public_subnet_ids
  security_groups            = [aws_security_group.alb.id]
  idle_timeout               = 120 # the live tail (SSE) sends a keep-alive every 15s
  drop_invalid_header_fields = true
  enable_deletion_protection = var.enable_deletion_protection

  lifecycle {
    precondition {
      condition     = length(local.names.alb) <= 32
      error_message = "Load balancer name '${local.names.alb}' is longer than 32 characters. Shorten var.name or var.environment."
    }
  }
}

resource "aws_lb_target_group" "app" {
  name                 = local.names.target_group
  port                 = 8080
  protocol             = "HTTP"
  target_type          = "ip"
  vpc_id               = var.vpc_id
  deregistration_delay = 15

  health_check {
    path                = "/healthz"
    matcher             = "200"
    interval            = 15
    timeout             = 5
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }

  lifecycle {
    precondition {
      condition     = length(local.names.target_group) <= 32
      error_message = "Target group name '${local.names.target_group}' is longer than 32 characters. Shorten var.name or var.environment."
    }
  }
}

# ---------------------------------------------------------------- DNS and certificate (when var.hostname is set)
data "aws_route53_zone" "this" {
  count        = local.has_hostname ? 1 : 0
  name         = var.route53_zone_name
  private_zone = false
}

# ACM certificate for the hostname, validated by a DNS record in the same zone.
resource "aws_acm_certificate" "dns" {
  count             = local.issue_cert ? 1 : 0
  domain_name       = var.hostname
  validation_method = "DNS"

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_route53_record" "validation" {
  for_each = local.issue_cert ? {
    for dvo in aws_acm_certificate.dns[0].domain_validation_options : dvo.domain_name => {
      name   = dvo.resource_record_name
      type   = dvo.resource_record_type
      record = dvo.resource_record_value
    }
  } : {}

  zone_id         = data.aws_route53_zone.this[0].zone_id
  name            = each.value.name
  type            = each.value.type
  records         = [each.value.record]
  ttl             = 60
  allow_overwrite = true
}

resource "aws_acm_certificate_validation" "dns" {
  count                   = local.issue_cert ? 1 : 0
  certificate_arn         = aws_acm_certificate.dns[0].arn
  validation_record_fqdns = [for r in aws_route53_record.validation : r.fqdn]
}

# hostname -> load balancer
resource "aws_route53_record" "app" {
  count   = local.has_hostname ? 1 : 0
  zone_id = data.aws_route53_zone.this[0].zone_id
  name    = var.hostname
  type    = "A"

  alias {
    name                   = aws_lb.app.dns_name
    zone_id                = aws_lb.app.zone_id
    evaluate_target_health = true
  }

  lifecycle {
    precondition {
      condition     = var.hostname == var.route53_zone_name || endswith(var.hostname, ".${var.route53_zone_name}")
      error_message = "hostname '${var.hostname}' is not inside the Route 53 zone '${var.route53_zone_name}'."
    }
  }
}

# Without a hostname there is nothing ACM can validate, so generate a self-signed certificate.
# It is only good for testing: browsers show a warning. Set hostname (or certificate_arn) for a real one.
resource "tls_private_key" "self_signed" {
  count     = local.self_signed ? 1 : 0
  algorithm = "RSA"
  rsa_bits  = 2048
}

resource "tls_self_signed_cert" "self_signed" {
  count           = local.self_signed ? 1 : 0
  private_key_pem = tls_private_key.self_signed[0].private_key_pem

  subject {
    common_name  = local.names.certificate
    organization = "STAC healthcheck (self-signed)"
  }

  validity_period_hours = 8760
  allowed_uses          = ["key_encipherment", "digital_signature", "server_auth"]
}

resource "aws_acm_certificate" "self_signed" {
  count            = local.self_signed ? 1 : 0
  private_key      = tls_private_key.self_signed[0].private_key_pem
  certificate_body = tls_self_signed_cert.self_signed[0].cert_pem

  lifecycle {
    create_before_destroy = true
  }
}

resource "aws_lb_listener" "http" {
  load_balancer_arn = aws_lb.app.arn
  port              = 80
  protocol          = "HTTP"

  default_action {
    type = "redirect"
    redirect {
      port        = "443"
      protocol    = "HTTPS"
      status_code = "HTTP_301"
    }
  }
}

resource "aws_lb_listener" "https" {
  load_balancer_arn = aws_lb.app.arn
  port              = 443
  protocol          = "HTTPS"
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  certificate_arn   = local.certificate_arn

  # Sign in with Globus first ...
  dynamic "default_action" {
    for_each = local.auth_configured ? [1] : []
    content {
      type  = "authenticate-oidc"
      order = 1

      authenticate_oidc {
        issuer                 = var.globus_issuer
        authorization_endpoint = var.globus_authorization_endpoint
        token_endpoint         = var.globus_token_endpoint
        user_info_endpoint     = var.globus_userinfo_endpoint
        client_id              = var.globus_client_id
        client_secret          = var.globus_client_secret
        scope                  = "openid profile email"
        session_timeout        = var.session_timeout_seconds
        # Globus honours session_required_single_domain: only identities from these domains can sign in.
        authentication_request_extra_params = length(var.globus_allowed_domains) > 0 ? {
          session_required_single_domain = join(",", var.globus_allowed_domains)
        } : {}
        on_unauthenticated_request = "authenticate"
      }
    }
  }

  # ... then forward to the application.
  dynamic "default_action" {
    for_each = local.auth_configured ? [1] : []
    content {
      type             = "forward"
      order            = 2
      target_group_arn = aws_lb_target_group.app.arn
    }
  }

  # Fail closed: until Globus is configured, serve nothing rather than an unauthenticated dashboard.
  dynamic "default_action" {
    for_each = local.auth_configured ? [] : [1]
    content {
      type = "fixed-response"
      fixed_response {
        content_type = "text/plain"
        message_body = "Sign-in is not configured yet. Set globus_client_id and globus_client_secret and apply again."
        status_code  = "503"
      }
    }
  }
}

# ====================================================================== ECS
resource "aws_ecs_cluster" "app" {
  name = local.names.cluster

  setting {
    name  = "containerInsights"
    value = "enabled"
  }
}

resource "aws_ecs_task_definition" "app" {
  family                   = local.names.task_def
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.cpu
  memory                   = var.memory
  execution_role_arn       = aws_iam_role.execution.arn
  task_role_arn            = aws_iam_role.task.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = var.cpu_architecture
  }

  container_definitions = jsonencode([{
    name      = "app"
    image     = local.image
    essential = true

    portMappings = [{ containerPort = 8080, protocol = "tcp" }]

    environment = [for k, v in local.app_env : { name = k, value = v }]

    secrets = [
      { name = "KAFKA_SASL_USERNAME", valueFrom = "${aws_secretsmanager_secret.kafka.arn}:api_key::" },
      { name = "KAFKA_SASL_PASSWORD", valueFrom = "${aws_secretsmanager_secret.kafka.arn}:api_secret::" },
    ]

    # ECS ignores the Dockerfile HEALTHCHECK, so it is repeated here.
    healthCheck = {
      command     = ["CMD-SHELL", "python -c \"import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://localhost:8080/healthz').status==200 else 1)\""]
      interval    = 30
      timeout     = 5
      retries     = 3
      startPeriod = 20
    }

    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.app.name
        awslogs-region        = var.region
        awslogs-stream-prefix = "app"
      }
    }
  }])

  depends_on = [aws_secretsmanager_secret_version.kafka]
}

resource "aws_ecs_service" "app" {
  name            = local.names.service
  cluster         = aws_ecs_cluster.app.id
  task_definition = aws_ecs_task_definition.app.arn
  launch_type     = "FARGATE"

  # Exactly one copy: the app keeps state in memory and must not be scaled out.
  desired_count = 1

  # Rolling deploy starts the new task before stopping the old one (two read-only consumers
  # overlap briefly, which is harmless: nothing is committed to Kafka).
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200
  health_check_grace_period_seconds  = 30

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  network_configuration {
    subnets          = var.private_subnet_ids
    security_groups  = [aws_security_group.task.id]
    assign_public_ip = var.assign_public_ip
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.app.arn
    container_name   = "app"
    container_port   = 8080
  }

  depends_on = [aws_lb_listener.https]
}
