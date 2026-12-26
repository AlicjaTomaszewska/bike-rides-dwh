# Creates the Dataform repository in GCP connected to the GitHub repo (branch main).
# Prompts for a GitHub fine-grained token (Contents: Read and write on bike-rides-dwh) on first run
# and stores it in Secret Manager; the token never lands in a file.
$ErrorActionPreference = "Continue"
. "$PSScriptRoot\config.ps1"

$repoId = "bike-rides-dwh"
$gitUrl = "https://github.com/AlicjaTomaszewska/bike-rides-dwh.git"
$secret = "github-token"

gcloud secrets describe $secret --project $PROJECT_ID *> $null
if ($LASTEXITCODE) {
    $secure = Read-Host "GitHub token" -AsSecureString
    $plain = [Runtime.InteropServices.Marshal]::PtrToStringAuto([Runtime.InteropServices.Marshal]::SecureStringToBSTR($secure))
    $plain | gcloud secrets create $secret --data-file=- --replication-policy automatic --project $PROJECT_ID
    if ($LASTEXITCODE) { throw "secret create failed" }
}

$projectNumber = gcloud projects describe $PROJECT_ID --format "value(projectNumber)"
$dataformAgent = "service-$projectNumber@gcp-sa-dataform.iam.gserviceaccount.com"
gcloud secrets add-iam-policy-binding $secret --member "serviceAccount:$dataformAgent" `
    --role roles/secretmanager.secretAccessor --project $PROJECT_ID | Out-Null

$token = gcloud auth print-access-token
$headers = @{ Authorization = "Bearer $token"; "Content-Type" = "application/json" }
$base = "https://dataform.googleapis.com/v1/projects/$PROJECT_ID/locations/$REGION/repositories"
$body = @{
    serviceAccount    = $SA_DATAFORM
    gitRemoteSettings = @{
        url                              = $gitUrl
        defaultBranch                    = "main"
        authenticationTokenSecretVersion = "projects/$PROJECT_ID/secrets/$secret/versions/latest"
    }
} | ConvertTo-Json -Depth 5

try {
    Invoke-RestMethod -Method Get -Headers $headers -Uri "$base/$repoId" | Out-Null
    Invoke-RestMethod -Method Patch -Headers $headers -Body $body `
        -Uri "$base/$repoId`?updateMask=serviceAccount,gitRemoteSettings" | Out-Null
    Write-Host "Updated Dataform repository $repoId"
} catch {
    Invoke-RestMethod -Method Post -Headers $headers -Body $body -Uri "$base`?repositoryId=$repoId" | Out-Null
    Write-Host "Created Dataform repository $repoId"
}

# Smoke test: compile the main branch inside GCP.
$compile = @{ gitCommitish = "main" } | ConvertTo-Json
$result = Invoke-RestMethod -Method Post -Headers $headers -Body $compile -Uri "$base/$repoId/compilationResults"
if ($result.compilationErrors) { $result.compilationErrors | Format-List; throw "compilation failed" }
Write-Host "Compiled main: $($result.name)"
