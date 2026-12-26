# Builds the extract image with Cloud Build and deploys it as a Cloud Run Job.
$ErrorActionPreference = "Continue"
. "$PSScriptRoot\config.ps1"

$image = "$REGION-docker.pkg.dev/$PROJECT_ID/$AR_REPO/${EXTRACT_JOB}:latest"

gcloud builds submit "$PSScriptRoot\..\extract" --tag $image --region $REGION --project $PROJECT_ID
if ($LASTEXITCODE) { throw "build failed" }

gcloud run jobs deploy $EXTRACT_JOB `
    --image $image `
    --region $REGION `
    --project $PROJECT_ID `
    --service-account $SA_EXTRACT `
    --set-env-vars "BUCKET=$BUCKET" `
    --memory 2Gi --cpu 1 `
    --task-timeout 3600 `
    --max-retries 2 `
    --tasks 1
if ($LASTEXITCODE) { throw "deploy failed" }

Write-Host "Test run: gcloud run jobs execute $EXTRACT_JOB --region $REGION --project $PROJECT_ID --update-env-vars `"START_MONTH=2013-06,END_MONTH=2013-06`" --wait"
