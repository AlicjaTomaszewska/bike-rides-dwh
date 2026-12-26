# One-time GCP setup: APIs, landing bucket, BigQuery datasets, service accounts and IAM.
# Safe to re-run. Requires billing to be enabled on the project.
# Native-command stderr must not abort the script (gcloud writes progress and "not found" there);
# failures are detected via $LASTEXITCODE instead.
$ErrorActionPreference = "Continue"
. "$PSScriptRoot\config.ps1"

function Invoke-Gcloud { gcloud @args --project $PROJECT_ID --quiet; if ($LASTEXITCODE) { throw "gcloud $args failed" } }

Write-Host "== Enabling APIs"
Invoke-Gcloud services enable run.googleapis.com artifactregistry.googleapis.com cloudbuild.googleapis.com `
    bigquery.googleapis.com dataform.googleapis.com storage.googleapis.com iam.googleapis.com secretmanager.googleapis.com `
    iamcredentials.googleapis.com

Write-Host "== Artifact Registry"
gcloud artifacts repositories describe $AR_REPO --location $REGION --project $PROJECT_ID *> $null
if ($LASTEXITCODE) { Invoke-Gcloud artifacts repositories create $AR_REPO --repository-format docker --location $REGION }

Write-Host "== Landing bucket gs://$BUCKET"
gcloud storage buckets describe "gs://$BUCKET" --project $PROJECT_ID *> $null
if ($LASTEXITCODE) { Invoke-Gcloud storage buckets create "gs://$BUCKET" --location $REGION --uniform-bucket-level-access }

Write-Host "== BigQuery datasets"
foreach ($ds in $DATASETS) {
    bq --project_id $PROJECT_ID show "${PROJECT_ID}:$ds" *> $null
    if ($LASTEXITCODE) {
        bq --project_id $PROJECT_ID mk --dataset --location $REGION "${PROJECT_ID}:$ds"
        if ($LASTEXITCODE) { throw "bq mk $ds failed" }
    }
}

Write-Host "== Service accounts"
$accounts = @{
    "sa-extract"   = "Divvy extract (Cloud Run Job)"
    "sa-airflow"   = "Divvy orchestration (Airflow)"
    "sa-dataform"  = "Divvy transformations (Dataform)"
    "sa-dashboard" = "Divvy dashboard (Streamlit)"
}
foreach ($name in $accounts.Keys) {
    gcloud iam service-accounts describe "$name@$PROJECT_ID.iam.gserviceaccount.com" --project $PROJECT_ID *> $null
    if ($LASTEXITCODE) { Invoke-Gcloud iam service-accounts create $name --display-name $accounts[$name] }
}

Write-Host "== IAM"
function Grant-ProjectRole($member, $role) {
    Invoke-Gcloud projects add-iam-policy-binding $PROJECT_ID --member $member --role $role --condition None | Out-Null
}
function Grant-BucketRole($member, $role) {
    Invoke-Gcloud storage buckets add-iam-policy-binding "gs://$BUCKET" --member $member --role $role | Out-Null
}

Grant-BucketRole "serviceAccount:$SA_EXTRACT" "roles/storage.objectAdmin"

Grant-BucketRole "serviceAccount:$SA_AIRFLOW" "roles/storage.objectAdmin"
foreach ($role in "roles/bigquery.jobUser", "roles/bigquery.dataEditor", "roles/run.developer", "roles/dataform.editor") {
    Grant-ProjectRole "serviceAccount:$SA_AIRFLOW" $role
}
# Airflow triggers the extract job and Dataform workflows that run as other service accounts.
Invoke-Gcloud iam service-accounts add-iam-policy-binding $SA_EXTRACT --member "serviceAccount:$SA_AIRFLOW" --role roles/iam.serviceAccountUser | Out-Null
Invoke-Gcloud iam service-accounts add-iam-policy-binding $SA_DATAFORM --member "serviceAccount:$SA_AIRFLOW" --role roles/iam.serviceAccountUser | Out-Null

foreach ($role in "roles/bigquery.jobUser", "roles/bigquery.dataEditor") {
    Grant-ProjectRole "serviceAccount:$SA_DATAFORM" $role
}
$projectNumber = gcloud projects describe $PROJECT_ID --format "value(projectNumber)"
$dataformAgent = "service-$projectNumber@gcp-sa-dataform.iam.gserviceaccount.com"
$token = gcloud auth print-access-token
Invoke-RestMethod -Method Post -Headers @{ Authorization = "Bearer $token" } `
    -Uri "https://serviceusage.googleapis.com/v1beta1/projects/$PROJECT_ID/services/dataform.googleapis.com:generateServiceIdentity" | Out-Null
foreach ($role in "roles/iam.serviceAccountTokenCreator", "roles/iam.serviceAccountUser") {
    Invoke-Gcloud iam service-accounts add-iam-policy-binding $SA_DATAFORM --member "serviceAccount:$dataformAgent" --role $role | Out-Null
}

# Local Airflow runs with your gcloud credentials and impersonates sa-airflow (no service account keys).
$me = gcloud config get-value account 2>$null
Invoke-Gcloud iam service-accounts add-iam-policy-binding $SA_AIRFLOW --member "user:$me" --role roles/iam.serviceAccountTokenCreator | Out-Null

Grant-ProjectRole "serviceAccount:$SA_DASHBOARD" "roles/bigquery.jobUser"
Grant-ProjectRole "serviceAccount:$SA_DASHBOARD" "roles/bigquery.dataViewer"

Write-Host "== Done"
