# Prints task states of the latest run of a DAG every 30 s until it finishes.
#   .\airflow\watch_run.ps1 divvy_initial_load
param([Parameter(Mandatory)] [string] $DagId, [int] $IntervalSeconds = 30)

$container = "airflow-airflow-1"
$runs = docker exec $container airflow dags list-runs $DagId -o json 2>$null | ConvertFrom-Json
$run = $runs | Sort-Object { [datetime]$_.start_date } -Descending | Select-Object -First 1
Write-Host "Run: $($run.run_id)"

while ($true) {
    $states = docker exec $container airflow tasks states-for-dag-run $DagId $run.run_id -o json 2>$null | ConvertFrom-Json
    $line = ($states | ForEach-Object { "$($_.task_id)=$($_.state)" }) -join "  "
    Write-Host "$(Get-Date -Format HH:mm:ss)  $line"
    $pending = $states | Where-Object { $_.state -notin "success", "failed", "skipped", "upstream_failed" }
    if (-not $pending) {
        $failed = $states | Where-Object { $_.state -in "failed", "upstream_failed" }
        Write-Host "Run finished: $(if ($failed) { 'failed' } else { 'success' })"
        break
    }
    Start-Sleep -Seconds $IntervalSeconds
}
