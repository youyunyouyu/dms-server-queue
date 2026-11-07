# 生成 Asynqmon 反向代理使用的 bcrypt htpasswd 文件。
# 凭据只写入宿主机，不入库、不进镜像与构建上下文；轮换时重新执行本脚本并重启 asynqmon-proxy。
[CmdletBinding()]
param(
    [switch]$Force
)

$ErrorActionPreference = 'Stop'

$repoRoot = Split-Path -Parent $PSScriptRoot
# 与 Compose 保持一致：优先使用 DMS_QUEUE_MONITOR_AUTH_FILE，相对路径以仓库根目录为基准。
$configuredAuthFile = $env:DMS_QUEUE_MONITOR_AUTH_FILE
if ([string]::IsNullOrWhiteSpace($configuredAuthFile)) {
    $outputPath = Join-Path $repoRoot 'deployments/docker/nginx/htpasswd'
}
else {
    $configuredAuthFile = $configuredAuthFile.Trim().Trim('"')
    if ([string]::IsNullOrWhiteSpace($configuredAuthFile)) {
        $outputPath = Join-Path $repoRoot 'deployments/docker/nginx/htpasswd'
    }
    elseif ([System.IO.Path]::IsPathRooted($configuredAuthFile)) {
        $outputPath = $configuredAuthFile
    }
    else {
        $outputPath = Join-Path $repoRoot $configuredAuthFile
    }
}
# 固定版本，避免本地 htpasswd 实现产生与 nginx 不兼容的哈希格式。
$htpasswdImage = 'httpd:2.4-alpine'

function Stop-WithMessage([string]$message) {
    Write-Host $message -ForegroundColor Red
    exit 1
}

if (Test-Path $outputPath -PathType Container) {
    Stop-WithMessage "凭据路径是目录：$outputPath。请先删除该目录（可能是 Docker 自动创建的空目录）后重试。"
}

if ((Test-Path $outputPath) -and -not $Force) {
    Stop-WithMessage "凭据文件已存在：$outputPath。轮换或覆盖请改用 -Force。"
}

$user = Read-Host 'Asynqmon 登录用户名'
if ([string]::IsNullOrWhiteSpace($user)) {
    Stop-WithMessage '用户名不能为空。'
}
# htpasswd 以冒号分隔用户名与哈希，用户名含冒号、换行或非 ASCII 字符会破坏文件格式。
if ($user -notmatch '^[A-Za-z0-9_.-]+$') {
    Stop-WithMessage '用户名只允许 ASCII 字母、数字、下划线、点和连字符。'
}

$securePassword = Read-Host 'Asynqmon 登录密码' -AsSecureString
$plainPassword = [System.Net.NetworkCredential]::new('', $securePassword).Password
if ([string]::IsNullOrWhiteSpace($plainPassword)) {
    Stop-WithMessage '密码不能为空。'
}
# 口令以 ASCII 编码暂存；非 ASCII 字符会被替换为 ?，htpasswd 会哈希错误口令并导致登录 401。
if ($plainPassword -notmatch '^[\x20-\x7E]+$') {
    Stop-WithMessage '密码必须为可打印 ASCII 字符（0x20-0x7E）；非 ASCII 口令会被 ASCII 编码替换，导致登录 401。'
}

$tempPasswordFile = $null
$tempOutputFile = $null
$tempErrorFile = $null
try {
    # 不能使用 PowerShell 管道把口令喂给 docker：Windows 上 Docker CLI 会在管道 stdin 前注入 UTF-8 BOM
    # （实测宿主写入 16 字节、容器收到 19 字节），htpasswd 会哈希 BOM+口令，登录必然 401。
    # 改用临时文件重定向 stdin，口令仍不出现在命令行参数或进程列表中；文件在 finally 中立即删除。
    $tempPasswordFile = [System.IO.Path]::GetTempFileName()
    $tempOutputFile = [System.IO.Path]::GetTempFileName()
    $tempErrorFile = [System.IO.Path]::GetTempFileName()
    [System.IO.File]::WriteAllText($tempPasswordFile, $plainPassword + "`n", [System.Text.Encoding]::ASCII)

    $dockerProcess = Start-Process -FilePath 'docker' `
        -ArgumentList @('run', '--rm', '-i', $htpasswdImage, 'htpasswd', '-niB', $user) `
        -RedirectStandardInput $tempPasswordFile `
        -RedirectStandardOutput $tempOutputFile `
        -RedirectStandardError $tempErrorFile `
        -NoNewWindow -Wait -PassThru
    if ($dockerProcess.ExitCode -ne 0) {
        $stderrText = Get-Content -Raw -Path $tempErrorFile -ErrorAction SilentlyContinue
        throw "htpasswd 生成失败（docker 退出码 $($dockerProcess.ExitCode)）：$stderrText"
    }
    # htpasswd -n 只输出一行；读取后裁剪尾部空白，避免把空行写入凭据文件。
    $line = Get-Content -Raw -Path $tempOutputFile -ErrorAction SilentlyContinue
    if ($null -ne $line) {
        $line = $line.Trim()
    }
    if ([string]::IsNullOrWhiteSpace($line)) {
        throw 'htpasswd 未返回有效内容。'
    }
}
finally {
    # 立即删除含明文口令的临时文件，缩小落盘窗口。
    foreach ($tempFile in @($tempPasswordFile, $tempOutputFile, $tempErrorFile)) {
        if (-not [string]::IsNullOrEmpty($tempFile)) {
            Remove-Item -LiteralPath $tempFile -Force -ErrorAction SilentlyContinue
        }
    }
    # 及时清除内存中的明文密码。
    $plainPassword = $null
    $securePassword.Dispose()
}

$outputDir = Split-Path -Parent $outputPath
if (-not (Test-Path $outputDir)) {
    New-Item -ItemType Directory -Path $outputDir | Out-Null
}

# 统一为 LF 换行并使用 ASCII 编码（无 BOM），避免 CRLF 或 BOM 影响 nginx 解析。
$normalized = ($line.Trim() -replace "`r`n", "`n") + "`n"
[System.IO.File]::WriteAllText($outputPath, $normalized, [System.Text.Encoding]::ASCII)

Write-Host "已写入 $outputPath（bcrypt，单用户 $user）。"
Write-Host '该文件不得提交；凭据轮换后需重建 asynqmon-proxy。'
if (-not $outputPath.StartsWith((Join-Path $repoRoot 'deployments/docker/nginx/'), [System.StringComparison]::OrdinalIgnoreCase)) {
    Write-Host '注意：自定义输出路径不在默认 .gitignore 规则内，请自行确认该路径已被忽略。'
}
