# 投递一条 system:ping 冒烟任务；运行前需先启动 worker 并配置 DMS_QUEUE_REDIS_ADDR。
$repoRoot = Split-Path -Parent $PSScriptRoot
Push-Location $repoRoot
try {
    go run ./cmd/dms-queue enqueue-ping
}
finally {
    $exitCode = $LASTEXITCODE
    if ($null -eq $exitCode) {
        $exitCode = 1
    }
    Pop-Location
}
exit $exitCode
