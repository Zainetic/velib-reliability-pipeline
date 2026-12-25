# --- Private Raw S3 Bucket ---

resource "aws_s3_bucket" "raw" {
  bucket        = var.bucket_name
  force_destroy = false
}

resource "aws_s3_bucket_public_access_block" "raw" {
  bucket                  = aws_s3_bucket.raw.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "raw" {
  bucket = aws_s3_bucket.raw.id

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "raw" {
  bucket = aws_s3_bucket.raw.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "raw" {
  bucket = aws_s3_bucket.raw.id

  rule {
    id     = "abort-incomplete-multipart-uploads"
    status = "Enabled"

    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }
}

# --- CloudWatch Logs (bounded retention to keep costs near $0) ---

resource "aws_cloudwatch_log_group" "collector" {
  name              = "/aws/lambda/velib-reliability-collector"
  retention_in_days = var.log_retention_days
}

# --- Lambda Execution Role (least privilege: PutObject on raw/* + write own logs) ---

data "aws_iam_policy_document" "lambda_assume" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "lambda" {
  name               = "velib-reliability-lambda-role"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
}

data "aws_iam_policy_document" "lambda_permissions" {
  statement {
    sid       = "WriteRawSnapshots"
    effect    = "Allow"
    actions   = ["s3:PutObject"]
    resources = ["${aws_s3_bucket.raw.arn}/raw/*"]
  }

  statement {
    sid    = "WriteOwnCloudWatchLogs"
    effect = "Allow"
    actions = [
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = ["${aws_cloudwatch_log_group.collector.arn}:*"]
  }
}

resource "aws_iam_role_policy" "lambda" {
  name   = "velib-reliability-lambda-policy"
  role   = aws_iam_role.lambda.id
  policy = data.aws_iam_policy_document.lambda_permissions.json
}

# --- Lambda Collector Function (ARM64 Python 3.13, stdlib + built-in boto3) ---

data "archive_file" "collector_zip" {
  type        = "zip"
  source_file = "${path.module}/../collector/handler.py"
  output_path = "${path.module}/lambda_build/collector.zip"
}

resource "aws_lambda_function" "collector" {
  function_name    = "velib-reliability-collector"
  description      = "Fetches Vélib’ Métropole GBFS feeds and writes gzipped raw JSON to S3."
  role             = aws_iam_role.lambda.arn
  handler          = "handler.lambda_handler"
  runtime          = "python3.13"
  architectures    = ["arm64"]
  memory_size      = 128
  timeout          = 30
  filename         = data.archive_file.collector_zip.output_path
  source_code_hash = data.archive_file.collector_zip.output_base64sha256

  environment {
    variables = {
      S3_BUCKET            = aws_s3_bucket.raw.bucket
      GBFS_URL             = var.gbfs_url
      MAX_FEED_AGE_SECONDS = tostring(var.max_feed_age_seconds)
    }
  }

  depends_on = [
    aws_cloudwatch_log_group.collector,
    aws_iam_role_policy.lambda,
  ]
}

# --- EventBridge Scheduler Role & Schedules ---

data "aws_iam_policy_document" "scheduler_assume" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["scheduler.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "scheduler" {
  name               = "velib-reliability-scheduler-role"
  assume_role_policy = data.aws_iam_policy_document.scheduler_assume.json
}

data "aws_iam_policy_document" "scheduler_permissions" {
  statement {
    sid       = "InvokeCollectorLambda"
    effect    = "Allow"
    actions   = ["lambda:InvokeFunction"]
    resources = [aws_lambda_function.collector.arn]
  }
}

resource "aws_iam_role_policy" "scheduler" {
  name   = "velib-reliability-scheduler-policy"
  role   = aws_iam_role.scheduler.id
  policy = data.aws_iam_policy_document.scheduler_permissions.json
}

resource "aws_scheduler_schedule" "station_status" {
  name                         = "velib-reliability-status-5m"
  group_name                   = "default"
  schedule_expression          = "cron(0/5 * * * ? *)"
  schedule_expression_timezone = "UTC"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_lambda_function.collector.arn
    role_arn = aws_iam_role.scheduler.arn
    input    = jsonencode({ feeds = ["station_status"] })

    retry_policy {
      maximum_retry_attempts       = 2
      maximum_event_age_in_seconds = 240
    }
  }
}

resource "aws_scheduler_schedule" "station_information" {
  name                         = "velib-reliability-info-1h"
  group_name                   = "default"
  schedule_expression          = "cron(0 * * * ? *)"
  schedule_expression_timezone = "UTC"

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_lambda_function.collector.arn
    role_arn = aws_iam_role.scheduler.arn
    input    = jsonencode({ feeds = ["station_information"] })

    retry_policy {
      maximum_retry_attempts       = 2
      maximum_event_age_in_seconds = 600
    }
  }
}

# --- SNS Topic & CloudWatch Metric Alarms ---

resource "aws_sns_topic" "alerts" {
  name = "velib-reliability-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email
}

resource "aws_cloudwatch_metric_alarm" "collector_errors" {
  alarm_name          = "velib-reliability-collector-errors"
  alarm_description   = "Triggers when the Vélib’ collector Lambda records any error (HTTP, schema drift, or stale feed)."
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  statistic           = "Sum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]

  dimensions = {
    FunctionName = aws_lambda_function.collector.function_name
  }
}

resource "aws_cloudwatch_metric_alarm" "collector_stopped" {
  alarm_name          = "velib-reliability-collector-stopped"
  alarm_description   = "Triggers when the Vélib’ collector Lambda has zero invocations in 15 minutes (scheduler stopped)."
  namespace           = "AWS/Lambda"
  metric_name         = "Invocations"
  statistic           = "Sum"
  period              = 900
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "LessThanThreshold"
  treat_missing_data  = "breaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]

  dimensions = {
    FunctionName = aws_lambda_function.collector.function_name
  }
}
