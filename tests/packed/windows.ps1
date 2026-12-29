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

# The tester names its directories in the form \\?\C:\..., in which a "/" is no separator.
foreach ($item in @(Get-ChildItem env:)) {
  if ($item.Value.StartsWith("\\?\")) { Set-Item "env:$($item.Name)" $item.Value.Substring(4) }
}
Set-Location -LiteralPath ($PWD.ProviderPath -replace "^\\\\\?\\", "")

# Runs a program and fails if it fails. What it writes to stderr is no error of its own.
function Run {
  $program = $args[0]
  $rest = @($args | Select-Object -Skip 1)
  $ErrorActionPreference = "Continue"
  & $program @rest
  if ($LASTEXITCODE -ne 0) { throw "failed ($LASTEXITCODE): $args" }
}

# Takes over the variables of Visual Studio's developer prompt.
function Enter-Msvc {
  $vswhere = "${env:ProgramFiles(x86)}\Microsoft Visual Studio\Installer\vswhere.exe"
  $vs = & $vswhere -products * -latest -property installationPath `
    -requires Microsoft.VisualStudio.Component.VC.Tools.x86.x64
  if (-not $vs) { throw "Visual Studio's C++ tools for x64 are not installed" }
  $lines = & $env:COMSPEC /d /s /c "`"$vs\Common7\Tools\VsDevCmd.bat`" -no_logo -arch=x64 -host_arch=x64 && set"
  if ($LASTEXITCODE -ne 0) { throw "VsDevCmd.bat failed ($LASTEXITCODE)" }
  foreach ($line in $lines) {
    if ($line -match "^([^=]+)=(.*)$") {
      [Environment]::SetEnvironmentVariable($Matches[1], $Matches[2])
    }
  }
}

# The one file that matches, as a path.
function Get-One($pattern) {
  $found = @(Get-ChildItem $pattern)
  if ($found.Count -ne 1) { throw "expected one $pattern, found $($found.Count)" }
  $found[0].FullName
}
