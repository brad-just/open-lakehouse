# Output names map 1:1 to profiles/aws/profile.yaml keys.
output "storage_bucket" {
  value = aws_s3_bucket.lake.id
}

output "postgres_host" {
  value = aws_db_instance.main.address
}

output "postgres_admin_user" {
  value = var.postgres_admin_username
}

output "workload_role_arn" {
  value = aws_iam_role.workload.arn
}

output "eks_name" {
  value = aws_eks_cluster.main.name
}

output "databases_to_create" {
  description = "Run once: CREATE DATABASE for each (see docs/backends.md)"
  value       = var.databases
}
