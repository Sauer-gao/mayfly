# A function on mayfly, made by Terraform's own AWS provider. Only where Lambda is differs from a setup for AWS.
#   terraform init && terraform apply -var endpoint=http://127.0.0.1:9000
terraform {
  required_providers {
    aws     = { source = "hashicorp/aws", version = "~> 6.0" }
    archive = { source = "hashicorp/archive", version = "~> 2.0" }
  }
}

variable "endpoint" { default = "http://127.0.0.1:9000" }
variable "memory" { default = 256 }
variable "greets" { default = "hello" }

# The keys are the daemon's, from AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY. There is no other service of AWS to ask.
provider "aws" {
  region                      = "us-east-1"
  skip_credentials_validation = true
  skip_requesting_account_id  = true
  skip_metadata_api_check     = true
  endpoints { lambda = var.endpoint }
}

data "archive_file" "code" {
  type        = "zip"
  source_file = "${path.module}/app.py"
  output_path = "${path.module}/app.zip"
}

resource "aws_lambda_function" "greeter" {
  function_name    = "greeter"
  runtime          = "python3.13"
  handler          = "app.handler"
  role             = "arn:aws:iam::000000000000:role/none"
  filename         = data.archive_file.code.output_path
  source_code_hash = data.archive_file.code.output_base64sha256
  memory_size      = var.memory
  timeout          = 10
  environment { variables = { GREETS = var.greets } }
  tags = { "mayfly:standby" = "1" }
}

output "arn" { value = aws_lambda_function.greeter.arn }
