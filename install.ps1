# Install claude-s3 on Windows from GitHub releases with SHA-256 verification.
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'

$Repo = 'dandruff-dev/claude-s3'
$Target = 'x86_64-pc-windows-msvc'
$InstallDir = if ($env:CLAUDE_S3_INSTALL_DIR) { $env:CLAUDE_S3_INSTALL_DIR } else { Join-Path $env:LOCALAPPDATA 'Programs\claude-s3' }
$BaseUrl = $env:CLAUDE_S3_BASE_URL

$Version = $env:CLAUDE_S3_VERSION
if (-not $Version) {
    $Version = (Invoke-RestMethod -Uri "https://api.github.com/repos/$Repo/releases/latest" -Headers @{ 'User-Agent' = 'claude-s3-installer' }).tag_name
}
if (-not $BaseUrl) { $BaseUrl = "https://github.com/$Repo/releases/download/$Version" }

$Archive = "claude-s3-$Version-$Target.zip"
$Tmp = Join-Path ([System.IO.Path]::GetTempPath()) ("claude-s3-" + [System.Guid]::NewGuid())
New-Item -ItemType Directory -Path $Tmp | Out-Null

function Get-File($name) {
    $dest = Join-Path $Tmp $name
    if (Test-Path -LiteralPath $BaseUrl -PathType Container) {
        Copy-Item -LiteralPath (Join-Path $BaseUrl $name) -Destination $dest
    } else {
        Invoke-WebRequest -Uri "$BaseUrl/$name" -OutFile $dest -UseBasicParsing
    }
    $dest
}

try {
    Write-Host "Installing claude-s3 $Version ($Target)"
    $zip = Get-File $Archive
    $sums = Get-File 'SHA256SUMS'
    $line = Get-Content $sums | Where-Object { $_ -match ("[\s*]" + [regex]::Escape($Archive) + "\s*$") } | Select-Object -First 1
    if (-not $line) { throw "no checksum for $Archive" }
    $expected = ($line -split '\s+')[0].ToLower()
    $actual = (Get-FileHash -Algorithm SHA256 -LiteralPath $zip).Hash.ToLower()
    if ($expected -ne $actual) { throw "checksum mismatch for $Archive" }

    Expand-Archive -LiteralPath $zip -DestinationPath $Tmp -Force
    New-Item -ItemType Directory -Path $InstallDir -Force | Out-Null
    Copy-Item -LiteralPath (Join-Path $Tmp "claude-s3-$Version-$Target\claude-s3.exe") -Destination (Join-Path $InstallDir 'claude-s3.exe') -Force
    Write-Host "Installed to $(Join-Path $InstallDir 'claude-s3.exe')"
} finally {
    Remove-Item -LiteralPath $Tmp -Recurse -Force -ErrorAction SilentlyContinue
}
