output "bucket_name" {
  description = "Name of the private S3 bucket storing raw gzipped GBFS snapshots."
  value       = aws_s3_bucket.raw.bucket
}

output "lambda_function_name" {
  description = "Deployed Vélib’ collector Lambda function name."
  value       = aws_lambda_function.collector.function_name
}

output "lambda_function_arn" {
  description = "Deployed Vélib’ collector Lambda function ARN."
  value       = aws_lambda_function.collector.arn
}

output "log_group_name" {
  description = "CloudWatch Log Group name for the collector Lambda."
  value       = aws_cloudwatch_log_group.collector.name
}

output "sns_topic_arn" {
  description = "SNS topic ARN receiving collector alerts."
  value       = aws_sns_topic.alerts.arn
}

output "status_schedule_name" {
  description = "EventBridge Scheduler name for 5-minute station_status collection."
  value       = aws_scheduler_schedule.station_status.name
}

output "info_schedule_name" {
  description = "EventBridge Scheduler name for hourly station_information collection."
  value       = aws_scheduler_schedule.station_information.name
}
