param(
    [string]$Profile = "velib",
    [string]$Region = "eu-north-1",
    [switch]$Force
)

$ErrorActionPreference = "Stop"

$InfraDir = $PSScriptRoot
$BucketName = (terraform -chdir=$InfraDir output -raw bucket_name 2>$null)
if ($LASTEXITCODE -ne 0) {
    $BucketName = ""
}

if (-not $Force) {
    $TargetDesc = if ($BucketName) { "S3 bucket '$BucketName' (all objects) and all Terraform-managed resources" } else { "all Terraform-managed resources" }
    $Answer = Read-Host "This will permanently delete $TargetDesc in $Region. Type 'DESTROY' to continue"
    if ($Answer -ne "DESTROY") {
        Write-Host "Aborted."
        exit 0
    }
}

if ($BucketName) {
    Write-Host "Emptying s3://$BucketName ..."
    aws s3 rm "s3://$BucketName" --recursive --profile $Profile --region $Region
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to empty S3 bucket '$BucketName' (exit code $LASTEXITCODE)."
    }
}

Write-Host "Running terraform destroy ..."
terraform -chdir=$InfraDir destroy -auto-approve
if ($LASTEXITCODE -ne 0) {
    throw "terraform destroy failed (exit code $LASTEXITCODE)."
}

Write-Host "Teardown complete."
