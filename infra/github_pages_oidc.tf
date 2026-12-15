resource "aws_iam_openid_connect_provider" "github_actions" {
  count = var.create_github_oidc_provider ? 1 : 0

  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]

  lifecycle {
    prevent_destroy = true
  }
}

data "aws_iam_openid_connect_provider" "github_actions" {
  count = var.create_github_oidc_provider ? 0 : 1

  url = "https://token.actions.githubusercontent.com"
}

locals {
  github_oidc_provider_arn = (
    var.create_github_oidc_provider
    ? aws_iam_openid_connect_provider.github_actions[0].arn
    : data.aws_iam_openid_connect_provider.github_actions[0].arn
  )
  github_oidc_subject_prefix = (
    length(trimspace(var.github_oidc_subject_prefix)) > 0
    ? trimspace(var.github_oidc_subject_prefix)
    : "repo:${var.github_repository}"
  )
}

data "aws_iam_policy_document" "github_pages_assume_role" {
  statement {
    sid     = "AllowGitHubActionsOIDC"
    effect  = "Allow"
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [local.github_oidc_provider_arn]
    }

    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values   = ["${local.github_oidc_subject_prefix}:ref:refs/heads/${var.github_pages_branch}"]
    }
  }
}

resource "aws_iam_role" "github_pages_reader" {
  name                 = "${var.project_name}-github-pages-reader"
  description          = "Read-only access to S3 marts/ prefix for GitHub Actions Evidence dashboard builds."
  assume_role_policy   = data.aws_iam_policy_document.github_pages_assume_role.json
  max_session_duration = 3600
}

data "aws_iam_policy_document" "github_pages_s3_marts_read" {
  statement {
    sid       = "ListMartsPrefix"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.data_lake.arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["marts", "marts/*"]
    }
  }

  statement {
    sid       = "GetMartsObjects"
    effect    = "Allow"
    actions   = ["s3:GetObject"]
    resources = ["${aws_s3_bucket.data_lake.arn}/marts/*"]
  }
}

resource "aws_iam_role_policy" "github_pages_s3_marts_read" {
  name   = "read-s3-marts"
  role   = aws_iam_role.github_pages_reader.id
  policy = data.aws_iam_policy_document.github_pages_s3_marts_read.json
}
