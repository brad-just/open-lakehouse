terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
    tls = {
      source  = "hashicorp/tls"
      version = "~> 4.0"
    }
  }
}

data "aws_caller_identity" "current" {}

locals {
  tags = {
    project     = var.project
    environment = var.environment
    managed-by  = "terraform"
  }
}

# ── Object storage ───────────────────────────────────────────────────────────
resource "aws_s3_bucket" "lake" {
  bucket = var.bucket_name
  tags   = local.tags
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# ── EKS ──────────────────────────────────────────────────────────────────────
data "aws_iam_policy_document" "eks_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["eks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "eks" {
  name               = "${var.project}-eks"
  assume_role_policy = data.aws_iam_policy_document.eks_assume.json
  tags               = local.tags
}

resource "aws_iam_role_policy_attachment" "eks" {
  role       = aws_iam_role.eks.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEKSClusterPolicy"
}

resource "aws_eks_cluster" "main" {
  name     = "${var.project}-eks"
  role_arn = aws_iam_role.eks.arn
  vpc_config {
    subnet_ids = var.private_subnet_ids
  }
  tags       = local.tags
  depends_on = [aws_iam_role_policy_attachment.eks]
}

data "aws_iam_policy_document" "node_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "node" {
  name               = "${var.project}-eks-node"
  assume_role_policy = data.aws_iam_policy_document.node_assume.json
  tags               = local.tags
}

resource "aws_iam_role_policy_attachment" "node" {
  for_each = toset([
    "arn:aws:iam::aws:policy/AmazonEKSWorkerNodePolicy",
    "arn:aws:iam::aws:policy/AmazonEKS_CNI_Policy",
    "arn:aws:iam::aws:policy/AmazonEC2ContainerRegistryReadOnly",
  ])
  role       = aws_iam_role.node.name
  policy_arn = each.value
}

resource "aws_eks_node_group" "main" {
  cluster_name    = aws_eks_cluster.main.name
  node_group_name = "main"
  node_role_arn   = aws_iam_role.node.arn
  subnet_ids      = var.private_subnet_ids
  instance_types  = var.node_instance_types
  scaling_config {
    desired_size = var.node_desired_size
    min_size     = 1
    max_size     = var.node_desired_size * 2
  }
  tags       = local.tags
  depends_on = [aws_iam_role_policy_attachment.node]
}

# ── IRSA ─────────────────────────────────────────────────────────────────────
data "tls_certificate" "oidc" {
  url = aws_eks_cluster.main.identity[0].oidc[0].issuer
}

resource "aws_iam_openid_connect_provider" "eks" {
  url             = aws_eks_cluster.main.identity[0].oidc[0].issuer
  client_id_list  = ["sts.amazonaws.com"]
  thumbprint_list = [data.tls_certificate.oidc.certificates[0].sha1_fingerprint]
  tags            = local.tags
}

locals {
  oidc_host = replace(aws_eks_cluster.main.identity[0].oidc[0].issuer, "https://", "")
  # namespace:serviceaccount pairs allowed to assume the workload role (keep in sync with registry namespaces)
  irsa_subjects = [
    "system:serviceaccount:spark-operator:spark",
    "system:serviceaccount:trino:trino",
    "system:serviceaccount:polaris:polaris",
    "system:serviceaccount:external-secrets:external-secrets",
    "system:serviceaccount:lakehouse-bench:default",
  ]
}

data "aws_iam_policy_document" "workload_assume" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]
    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.eks.arn]
    }
    condition {
      test     = "StringEquals"
      variable = "${local.oidc_host}:sub"
      values   = local.irsa_subjects
    }
  }
}

resource "aws_iam_role" "workload" {
  name               = "${var.project}-workload"
  assume_role_policy = data.aws_iam_policy_document.workload_assume.json
  tags               = local.tags
}

data "aws_iam_policy_document" "workload" {
  statement {
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket", "s3:GetBucketLocation"]
    resources = [aws_s3_bucket.lake.arn, "${aws_s3_bucket.lake.arn}/*"]
  }
  statement {
    actions   = ["secretsmanager:GetSecretValue", "secretsmanager:DescribeSecret"]
    resources = [aws_secretsmanager_secret.postgres_admin.arn]
  }
}

resource "aws_iam_role_policy" "workload" {
  name   = "lakehouse"
  role   = aws_iam_role.workload.id
  policy = data.aws_iam_policy_document.workload.json
}

# ── RDS PostgreSQL ───────────────────────────────────────────────────────────
resource "random_password" "postgres_admin" {
  length  = 32
  special = false
}

resource "aws_db_subnet_group" "main" {
  name       = "${var.project}-postgres"
  subnet_ids = var.private_subnet_ids
  tags       = local.tags
}

resource "aws_db_instance" "main" {
  identifier             = "${var.project}-postgres"
  engine                 = "postgres"
  engine_version         = "16"
  instance_class         = var.postgres_instance_class
  allocated_storage      = 50
  username               = var.postgres_admin_username
  password               = random_password.postgres_admin.result
  db_subnet_group_name   = aws_db_subnet_group.main.name
  storage_encrypted      = true
  skip_final_snapshot    = true # TODO: set false + final_snapshot_identifier for production
  publicly_accessible    = false
  vpc_security_group_ids = [aws_eks_cluster.main.vpc_config[0].cluster_security_group_id]
  tags                   = local.tags
}

resource "aws_secretsmanager_secret" "postgres_admin" {
  name = "lakehouse-postgres-admin-password"
  tags = local.tags
}

resource "aws_secretsmanager_secret_version" "postgres_admin" {
  secret_id     = aws_secretsmanager_secret.postgres_admin.id
  secret_string = random_password.postgres_admin.result
}
