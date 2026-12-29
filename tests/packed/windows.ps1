# What the Windows steps of recipe.toml and tests.toml share. Each step dot-sources it.
$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"

# A step of the tester has few variables of Windows. MSBuild, CMake and uv need these.
foreach ($name in @{ ProgramFiles = "ProgramFiles"; "ProgramFiles(x86)" = "ProgramFilesX86"
    ProgramData = "CommonApplicationData"; APPDATA = "ApplicationData"
    LOCALAPPDATA = "LocalApplicationData" }.GetEnumerator()) {
  if (-not [Environment]::GetEnvironmentVariable($name.Key)) {
    [Environment]::SetEnvironmentVariable($name.Key, [Environment]::GetFolderPath($name.Value))
  }
}

# Runs a program. Fails if it is not found, does not start or fails. What it writes to
# stderr is no error of its own.
function Run {
  $program = @(Get-Command $args[0] -CommandType Application)[0].Source
  $rest = @($args | Select-Object -Skip 1)
  $ErrorActionPreference = "Continue"
  $global:LASTEXITCODE = $null # stays so where the program does not start
  & $program @rest
  if ($LASTEXITCODE -ne 0) { throw "failed ($LASTEXITCODE): $args" }
}

# Takes over the variables of the developer prompt of Visual Studio 2026, which the
# consumers' checks name too, and logs the compiler.
function Enter-Msvc {
  $vswhere = "${env:ProgramFiles(x86)}\Microsoft Visual Studio\Installer\vswhere.exe"
  $vs = & $vswhere -products * -version "[18,19)" -latest -property installationPath `
    -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64
  if (-not $vs) { throw "the C++ tools for x64 of Visual Studio 2026 are not installed" }
  $lines = & $env:COMSPEC /d /s /c "`"$vs\VC\Auxiliary\Build\vcvars64.bat`" >nul && set"
  if ($LASTEXITCODE -ne 0) { throw "vcvars64.bat failed ($LASTEXITCODE)" }
  foreach ($line in $lines) {
    if ($line -match "^([^=]+)=(.*)$") {
      [Environment]::SetEnvironmentVariable($Matches[1], $Matches[2])
    }
  }
  $cl = (Get-Command cl.exe -CommandType Application)[0].Source
  $banner = @(& $env:COMSPEC /d /c "cl.exe 2>&1")[0]
  Write-Output "compiler: $cl", $banner
  if ($banner -notmatch "\b(\d+\.\d+)\.\d+.* x64$" -or [version]$Matches[1] -lt [version]"19.51") {
    throw "expected MSVC 19.51 or newer for x64"
  }
}

# The one file that matches, as a path.
function Get-One($pattern) {
  $found = @(Get-ChildItem $pattern)
  if ($found.Count -ne 1) { throw "expected one $pattern, found $($found.Count)" }
  $found[0].FullName
}
