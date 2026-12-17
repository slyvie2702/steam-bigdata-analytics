# Chạy toàn bộ pipeline đồ án Steam Big Data trên Windows PowerShell 5.1
#   .\run_pipeline.ps1               -> dữ liệu Kaggle đầy đủ (data\raw), Spark local
#   .\run_pipeline.ps1 -Sample       -> bộ mẫu 10k dòng (data\sample)
#   .\run_pipeline.ps1 -Docker       -> spark-submit vào cụm Docker (HDFS + Spark)
# Yêu cầu: Python 3.10-3.13 + pip install -r requirements.txt, Java 17 (JAVA_HOME). Không dùng '&&' (PS 5.1).
param(
    [switch]$Sample,
    [switch]$Docker,
    [string]$Python = "python",
    [string]$DriverMemory = "8g"
)
Set-Location -Path $PSScriptRoot
$env:PYTHONIOENCODING = "utf-8"
New-Item -ItemType Directory -Force -Path logs | Out-Null

if ($Sample) {
    $Mode = "sample"; $Raw = "data/sample"; $Proc = "data/sample_run/processed"; $Out = "data/sample_run/output"; $Serv = "data/sample_run/serving"
    $Common = @("--sample", "--driver-memory", "2g", "--shuffle-partitions", "8")
    $AlsArgs = @("--min-user-reviews", "3", "--min-game-reviews", "3", "--eval-users", "500", "--topn-active-users", "300",
                 "--topn-random-users", "200", "--cold-users", "100", "--candidates", "100", "--max-iter", "5", "--grid", "10:0.1:1,20:0.1:10")
} elseif ($Docker) {
    $Mode = "docker"; $Raw = "hdfs://namenode:9000/steam/raw"; $Proc = "hdfs://namenode:9000/steam/processed"
    $Out = "hdfs://namenode:9000/steam/output"; $Serv = "/opt/project/data/serving"
    $Common = @("--docs-dir", "/opt/project/docs/docker_run")
    $AlsArgs = @()
} else {
    $Mode = "local"; $Raw = "data/raw"; $Proc = "data/processed"; $Out = "data/output"; $Serv = "data/serving"
    $Common = @("--driver-memory", $DriverMemory)
    $AlsArgs = @()
}

function Invoke-Step {
    param([string]$Name, [string]$Script, [string[]]$StepArgs)
    Write-Host "================ [$Name] $(Get-Date -Format 'HH:mm:ss') ================" -ForegroundColor Cyan
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    $log = "logs/$($Mode)_$($Name).log"
    if ($Docker) {
        $all = @("exec", "-w", "/opt/project", "spark-master", "/opt/spark/bin/spark-submit", "--master", "spark://spark-master:7077",
                 "--driver-memory", "4g", "--executor-memory", "4g", "/opt/project/$Script") + $StepArgs
        & docker $all *> $log
    } else {
        $all = @($Script) + $StepArgs
        & $Python $all *> $log
    }
    $code = $LASTEXITCODE
    Select-String -Path $log -Pattern "^\[|OK|Error|Traceback" | Where-Object { $_.Line -notmatch "WARN" } | ForEach-Object { $_.Line }
    if ($code -ne 0) {
        Write-Host "!! Buoc $Name loi (exit $code). Xem $log" -ForegroundColor Red
        exit $code
    }
    Write-Host ("   -> {0} xong sau {1:N0} s" -f $Name, $sw.Elapsed.TotalSeconds) -ForegroundColor Green
}

Invoke-Step "1_preprocess" "src/preprocess/preprocess.py" (@("--input-base", $Raw, "--output-base", $Proc) + $Common)
if (Test-Path "data/external/steamspy_tags_missing.json") {
    Invoke-Step "1b_enrich_tags" "src/preprocess/enrich_tags.py" (@("--input-base", $Proc, "--output-base", $Proc) + $Common)
} else {
    Write-Host "(Bo qua bo sung tags: chua co data/external/steamspy_tags_missing.json)"
}
Invoke-Step "2_eda" "src/preprocess/eda.py" (@("--input-base", $Proc, "--output-base", $Out) + $Common)
Invoke-Step "3_kmeans" "src/models/kmeans/train_kmeans.py" (@("--input-base", $Proc, "--output-base", $Out) + $Common)
Invoke-Step "4_als" "src/models/als/train_als.py" (@("--input-base", $Proc, "--output-base", $Out) + $Common + $AlsArgs)
Invoke-Step "5_serving" "src/dashboard/export_serving.py" (@("--input-base", $Proc, "--model-base", $Out, "--output-base", $Serv) + $Common)
if (-not $Docker) {
    $docsDir = "docs"
    if ($Sample) { $docsDir = "docs/sample_run" }
    & $Python src/report/make_figures.py --docs-dir $docsDir
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}
Write-Host "Hoan tat. Mo dashboard bang 2 lenh:" -ForegroundColor Green
Write-Host ('  $env:STEAM_DB = "' + $Serv + '/steam_serving.db"')
Write-Host "  streamlit run src/dashboard/app.py"
