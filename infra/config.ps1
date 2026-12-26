$PROJECT_ID = "bikerides-518917"
$REGION = "europe-central2"
$BUCKET = "$PROJECT_ID-landing"
$AR_REPO = "divvy"
$DATASETS = @("bronze", "silver", "gold", "semantic", "meta")

$SA_EXTRACT = "sa-extract@$PROJECT_ID.iam.gserviceaccount.com"
$SA_AIRFLOW = "sa-airflow@$PROJECT_ID.iam.gserviceaccount.com"
$SA_DATAFORM = "sa-dataform@$PROJECT_ID.iam.gserviceaccount.com"
$SA_DASHBOARD = "sa-dashboard@$PROJECT_ID.iam.gserviceaccount.com"

$EXTRACT_JOB = "divvy-extract"
