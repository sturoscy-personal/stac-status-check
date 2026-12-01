output "url" {
  description = "Dashboard URL (self-signed certificate unless hostname or certificate_arn is set)."
  value       = "https://${local.public_host}"
}

output "globus_redirect_uri" {
  description = "Register this as the redirect URI of your Globus client."
  value       = "https://${local.public_host}/oauth2/idpresponse"
}

output "alb_dns_name" {
  value = aws_lb.app.dns_name
}

output "ecr_repository_url" {
  value = aws_ecr_repository.app.repository_url
}

output "docker_push_commands" {
  description = "Build and push the image (run from the project root)."
  value       = <<-EOT
    aws ecr get-login-password --region ${var.region} | docker login --username AWS --password-stdin ${split("/", aws_ecr_repository.app.repository_url)[0]}
    docker build --platform linux/${var.cpu_architecture == "ARM64" ? "arm64" : "amd64"} -t ${aws_ecr_repository.app.repository_url}:${var.image_tag} .
    docker push ${aws_ecr_repository.app.repository_url}:${var.image_tag}
  EOT
}

output "ecs_cluster" {
  value = aws_ecs_cluster.app.name
}

output "ecs_service" {
  value = aws_ecs_service.app.name
}

output "log_group" {
  value = aws_cloudwatch_log_group.app.name
}
