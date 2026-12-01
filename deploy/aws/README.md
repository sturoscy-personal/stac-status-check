# Deploying to AWS (ECS Fargate + ALB + Globus sign-in)

Creates, in an **existing VPC**: an ECR repository, an ECS cluster and one Fargate task, an Application Load Balancer
with HTTPS and **Globus Auth** (OIDC) sign-in, a Secrets Manager secret for the Confluent API key, IAM roles,
security groups and a CloudWatch log group. One deployment per Kafka cluster (use a different `environment` value).

The ALB cannot be given a Globus redirect URI until it exists, and the service cannot start until an image exists, so the
first deploy is staged.

## Prerequisites

- Terraform >= 1.5, AWS credentials, Docker.
- A VPC with two public subnets (for the ALB) and private subnets with a **NAT gateway** (the task must reach Confluent Cloud, ECR, Secrets Manager and CloudWatch).
- A Confluent API key for a read-only service account (`Describe` + `Read` on the topics, `Describe` on consumer groups).

## First deploy

```bash
cd deploy/aws
cp terraform.tfvars.example production.tfvars      # fill it in; leave the globus_* lines commented out
terraform init

# 1. Create the registry and the load balancer only
terraform apply -var-file=production.tfvars \
  -target=aws_ecr_repository.app -target=aws_lb.app

# 2. Build and push the image (the exact commands are in the output)
terraform output -raw docker_push_commands     # run them from the project root

# 3. Register the Globus client (below), then add globus_client_id / globus_client_secret /
#    globus_allowed_domains to production.tfvars

# 4. Create everything else
terraform apply -var-file=production.tfvars
terraform output url
```

Until the Globus values are set, the load balancer answers **503** and serves nothing (it fails closed, never open).

## Globus client

1. In the Globus developer console, register an app as a **confidential client** (portal / science gateway).
2. Redirect URI: the `globus_redirect_uri` output, i.e. `https://<alb-dns-name>/oauth2/idpresponse`.
3. Scopes: `openid profile email`.
4. Put the client ID and secret in `production.tfvars` (or `TF_VAR_globus_client_id` / `TF_VAR_globus_client_secret`).

**Sign-in is not the same as permission.** Any Globus identity can authenticate. Set `globus_allowed_domains = ["uchicago.edu"]`
so Globus only accepts identities from those domains (sent as `session_required_single_domain`). That still admits everyone in
the domain; for a named list of people, the application would need to check the identity the ALB forwards. Ask for that if you need it.

Confirm the endpoint defaults against `https://auth.globus.org/.well-known/openid-configuration`
(issuer, authorization, token and userinfo endpoints) before the first apply; they are variables if any differ.

## HTTPS without a domain

With no `certificate_arn`, Terraform generates a **self-signed** certificate, so browsers show a warning. That is fine for a
first test. With a domain: request an ACM certificate (DNS-validated), point a DNS record at the ALB, and pass
`certificate_arn`. Update the Globus redirect URI to the new hostname at the same time.

## Updating

```bash
# new code: rebuild and push, then
aws ecs update-service --cluster <ecs_cluster> --service <ecs_service> --force-new-deployment
# config change: edit the tfvars, then
terraform apply -var-file=production.tfvars
```

## Things to know

- **Exactly one task.** The app keeps state in memory; do not raise `desired_count`. A restart reloads the history window from Kafka.
- **Secrets are in Terraform state** (Kafka key, Globus client secret). Use an encrypted remote backend (S3 + KMS) with restricted access.
- **Logs:** CloudWatch group in the `log_group` output. **Alerts:** point a monitor at `/status?strict=true` (503 on warn/crit) or scrape `/metrics`.
- `/healthz` is used for container and target health checks and is not behind sign-in (health checks go straight to the task).
- Not validated against a live AWS account: run `terraform validate` and `terraform plan` and review before applying.
