<#
.SYNOPSIS
    One-click build and packaging script for insync-alt (syncd, syncctl, syncui).
.EXAMPLE
    .\scripts\build.ps1
.EXAMPLE
    .\scripts\build.ps1 -Test
.EXAMPLE
    .\scripts\build.ps1 -All -Package -Version v0.1.0
#>
[CmdletBinding()]
param(
    [string]$Version = "",
    [string[]]$Targets = @(),
    [switch]$All,
    [switch]$Package,
    [switch]$Test,
    [string]$OutDir = "dist"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$scriptRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
$repoRoot = (Resolve-Path -LiteralPath (Join-Path $scriptRoot "..")).Path

$hadGOOS = Test-Path Env:GOOS
$origGOOS = if ($hadGOOS) { $env:GOOS } else { $null }
$hadGOARCH = Test-Path Env:GOARCH
$origGOARCH = if ($hadGOARCH) { $env:GOARCH } else { $null }
$hadCGO = Test-Path Env:CGO_ENABLED
$origCGO = if ($hadCGO) { $env:CGO_ENABLED } else { $null }

function Restore-BuildEnv {
    if ($hadGOOS) { $env:GOOS = $origGOOS } else { Remove-Item Env:GOOS -ErrorAction SilentlyContinue }
    if ($hadGOARCH) { $env:GOARCH = $origGOARCH } else { Remove-Item Env:GOARCH -ErrorAction SilentlyContinue }
    if ($hadCGO) { $env:CGO_ENABLED = $origCGO } else { Remove-Item Env:CGO_ENABLED -ErrorAction SilentlyContinue }
}

function Resolve-Version {
    param([string]$Requested)
    if (-not [string]::IsNullOrWhiteSpace($Requested)) {
        $v = $Requested.Trim()
        if ($v -match '\s') {
            throw "Version '$v' must not contain whitespace."
        }
        return $v
    }

    $prevEAP = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        $gitOut = (& git describe --tags --always --dirty 2>$null | Out-String).Trim()
        $gitCode = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $prevEAP
    }
    if ($gitCode -eq 0 -and -not [string]::IsNullOrWhiteSpace($gitOut)) {
        return $gitOut
    }
    return "dev"
}

function Invoke-Go {
    param(
        [Parameter(Mandatory = $true)][string[]]$ArgsList
    )
    & go @ArgsList
    if ($LASTEXITCODE -ne 0) {
        throw "Command 'go $($ArgsList -join ' ')' failed with exit code $LASTEXITCODE."
    }
}

Push-Location -LiteralPath $repoRoot
try {
    $resolvedVersion = Resolve-Version -Requested $Version

    if ($All -and @($Targets).Count -gt 0) {
        throw "Cannot specify both -All and -Targets."
    }

    $targetList = New-Object System.Collections.Generic.List[string]
    if ($All) {
        foreach ($t in @("windows/amd64", "windows/arm64", "linux/amd64", "linux/arm64")) {
            $targetList.Add($t)
        }
    }
    elseif (@($Targets).Count -gt 0) {
        foreach ($entry in $Targets) {
            foreach ($part in ($entry -split ",")) {
                $trimmed = $part.Trim()
                if ($trimmed -ne "") {
                    $targetList.Add($trimmed)
                }
            }
        }
    }

    if ($targetList.Count -eq 0) {
        $hostOS = (& go env GOOS | Out-String).Trim()
        if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($hostOS)) {
            throw "Failed to determine GOOS via 'go env GOOS'."
        }
        $hostArch = (& go env GOARCH | Out-String).Trim()
        if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($hostArch)) {
            throw "Failed to determine GOARCH via 'go env GOARCH'."
        }
        $targetList.Add("$hostOS/$hostArch")
    }

    if ([System.IO.Path]::IsPathRooted($OutDir)) {
        $outAbs = $OutDir
    }
    else {
        $outAbs = Join-Path $repoRoot $OutDir
    }
    New-Item -ItemType Directory -Path $outAbs -Force | Out-Null
    $outAbs = (Resolve-Path -LiteralPath $outAbs).Path

    if ($Test) {
        Write-Host "==> Running go vet & go test (CGO_ENABLED=0)..."
        Remove-Item Env:GOOS, Env:GOARCH -ErrorAction SilentlyContinue
        $env:CGO_ENABLED = "0"
        Invoke-Go -ArgsList @("vet", "-mod=readonly", "./...")
        Invoke-Go -ArgsList @("test", "-mod=readonly", "./...")
    }

    $stageRoot = Join-Path $outAbs ".stage"
    if ($Package -and (Test-Path -LiteralPath $stageRoot)) {
        Remove-Item -LiteralPath $stageRoot -Recurse -Force
    }

    $createdArchives = New-Object System.Collections.Generic.List[System.IO.FileInfo]

    foreach ($target in $targetList) {
        $parts = $target.Split("/")
        if ($parts.Length -ne 2 -or [string]::IsNullOrWhiteSpace($parts[0]) -or [string]::IsNullOrWhiteSpace($parts[1])) {
            throw "Invalid target '$target'. Expected <os>/<arch> (e.g. windows/amd64)."
        }
        $goos = $parts[0].Trim().ToLowerInvariant()
        $goarch = $parts[1].Trim().ToLowerInvariant()
        $ext = if ($goos -eq "windows") { ".exe" } else { "" }

        $targetDir = Join-Path $outAbs "$goos-$goarch"
        New-Item -ItemType Directory -Path $targetDir -Force | Out-Null

        Write-Host "==> Building $goos/$goarch (version=$resolvedVersion)..."
        $env:CGO_ENABLED = "0"
        $env:GOOS = $goos
        $env:GOARCH = $goarch

        $syncdOut = Join-Path $targetDir "syncd$ext"
        $syncctlOut = Join-Path $targetDir "syncctl$ext"
        $syncuiOut = Join-Path $targetDir "syncui$ext"

        $daemonLdflags = "-s -w -X main.Version=$resolvedVersion"
        $ctlLdflags = "-s -w"
        $uiLdflags = if ($goos -eq "windows") {
            "-s -w -H=windowsgui -X main.Version=$resolvedVersion"
        }
        else {
            "-s -w -X main.Version=$resolvedVersion"
        }

        Invoke-Go -ArgsList @("build", "-mod=readonly", "-trimpath", "-ldflags", $daemonLdflags, "-o", $syncdOut, "./cmd/syncd")
        Invoke-Go -ArgsList @("build", "-mod=readonly", "-trimpath", "-ldflags", $ctlLdflags, "-o", $syncctlOut, "./cmd/syncctl")
        Invoke-Go -ArgsList @("build", "-mod=readonly", "-trimpath", "-ldflags", $uiLdflags, "-o", $syncuiOut, "./cmd/syncui")

        if ($Package) {
            $pkgName = "insync-alt-$resolvedVersion-$goos-$goarch"
            $pkgDir = Join-Path $stageRoot $pkgName
            New-Item -ItemType Directory -Path $pkgDir -Force | Out-Null

            Copy-Item -LiteralPath $syncdOut -Destination $pkgDir
            Copy-Item -LiteralPath $syncctlOut -Destination $pkgDir
            Copy-Item -LiteralPath $syncuiOut -Destination $pkgDir

            $rootReadme = Join-Path $repoRoot "README.md"
            if (Test-Path -LiteralPath $rootReadme) {
                Copy-Item -LiteralPath $rootReadme -Destination $pkgDir
            }

            $pkgDeployDir = Join-Path $pkgDir "deploy"
            New-Item -ItemType Directory -Path $pkgDeployDir -Force | Out-Null
            Copy-Item -LiteralPath (Join-Path $repoRoot "deploy\README.md") -Destination $pkgDeployDir

            if ($goos -eq "windows") {
                $winDeployDir = Join-Path $pkgDeployDir "windows"
                New-Item -ItemType Directory -Path $winDeployDir -Force | Out-Null
                Copy-Item -LiteralPath (Join-Path $repoRoot "deploy\windows\install-task.ps1") -Destination $winDeployDir
                Copy-Item -LiteralPath (Join-Path $repoRoot "deploy\windows\uninstall-task.ps1") -Destination $winDeployDir

                $archivePath = Join-Path $outAbs "$pkgName.zip"
                if (Test-Path -LiteralPath $archivePath) {
                    Remove-Item -LiteralPath $archivePath -Force
                }
                Compress-Archive -Path $pkgDir -DestinationPath $archivePath -Force
                $createdArchives.Add((Get-Item -LiteralPath $archivePath))
            }
            elseif ($goos -eq "linux") {
                $linuxDeployDir = Join-Path $pkgDeployDir "linux"
                New-Item -ItemType Directory -Path $linuxDeployDir -Force | Out-Null
                Copy-Item -LiteralPath (Join-Path $repoRoot "deploy\linux\insync-alt-syncd.service") -Destination $linuxDeployDir

                $archivePath = Join-Path $outAbs "$pkgName.tar.gz"
                if (Test-Path -LiteralPath $archivePath) {
                    Remove-Item -LiteralPath $archivePath -Force
                }
                & tar -C $stageRoot -czf $archivePath $pkgName
                if ($LASTEXITCODE -ne 0) {
                    throw "tar failed for $pkgName with exit code $LASTEXITCODE."
                }
                $createdArchives.Add((Get-Item -LiteralPath $archivePath))
            }
            else {
                throw "Unsupported package OS '$goos' (expected windows or linux)."
            }
        }
    }

    if ($Package) {
        if (Test-Path -LiteralPath $stageRoot) {
            Remove-Item -LiteralPath $stageRoot -Recurse -Force
        }

        if ($createdArchives.Count -gt 0) {
            $sumLines = New-Object System.Collections.Generic.List[string]
            foreach ($archFile in ($createdArchives | Sort-Object -Property Name)) {
                $hash = (Get-FileHash -LiteralPath $archFile.FullName -Algorithm SHA256).Hash.ToLowerInvariant()
                $sumLines.Add("$hash  $($archFile.Name)")
            }
            $sumContent = ($sumLines -join "`n") + "`n"
            $utf8NoBom = New-Object System.Text.UTF8Encoding($false)
            $sumsPath = Join-Path $outAbs "SHA256SUMS.txt"
            [System.IO.File]::WriteAllText($sumsPath, $sumContent, $utf8NoBom)
        }
    }

    Write-Host ""
    Write-Host "Build completed (version=$resolvedVersion, output=$outAbs):"
    foreach ($target in $targetList) {
        $parts = $target.Split("/")
        $goos = $parts[0].Trim().ToLowerInvariant()
        $goarch = $parts[1].Trim().ToLowerInvariant()
        Write-Host "  - Binaries: $(Join-Path $outAbs "$goos-$goarch")"
    }
    if ($Package -and $createdArchives.Count -gt 0) {
        foreach ($archFile in ($createdArchives | Sort-Object -Property Name)) {
            Write-Host "  - Package:  $($archFile.FullName)"
        }
        Write-Host "  - Checksums: $(Join-Path $outAbs 'SHA256SUMS.txt')"
    }
}
finally {
    if ($Package) {
        $outCandidate = if ([System.IO.Path]::IsPathRooted($OutDir)) { $OutDir } else { Join-Path $repoRoot $OutDir }
        $stageCandidate = Join-Path $outCandidate ".stage"
        if (Test-Path -LiteralPath $stageCandidate) {
            Remove-Item -LiteralPath $stageCandidate -Recurse -Force -ErrorAction SilentlyContinue
        }
    }
    Restore-BuildEnv
    Pop-Location
}
