# Runs the Dataform CLI in Docker against BigQuery using your gcloud application-default credentials.
# Examples:
#   .\infra\dataform_local.ps1 compile
#   .\infra\dataform_local.ps1 run
#   .\infra\dataform_local.ps1 run --full-refresh
#   .\infra\dataform_local.ps1 run --actions gold.fact_trip --include-deps
$root = Resolve-Path "$PSScriptRoot\.."
$creds = Join-Path $root ".df-credentials.json"
if (-not (Test-Path $creds)) {
    '{ "projectId": "bikerides-518917", "location": "europe-central2" }' | Set-Content $creds
}

docker run --rm `
    -v "${root}:/work" `
    -v dataform-npm:/root/.npm `
    -v "$env:APPDATA\gcloud:/gcloud:ro" `
    -e GOOGLE_APPLICATION_CREDENTIALS=/gcloud/application_default_credentials.json `
    -e GOOGLE_CLOUD_QUOTA_PROJECT=bikerides-518917 `
    -w /work `
    node:24-slim npx -y @dataform/cli@3.3.0 @args
