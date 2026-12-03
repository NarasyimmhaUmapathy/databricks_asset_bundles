[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [string]$SourceFolder,
    [string]$Profile = "scm_dev"
)

$ErrorActionPreference = "Stop"
$targetFolder = "dbfs:/Volumes/scm_dev/gold_schema/scm/landing_zone/daily/sharepoint/max_rote_ampeln_kapa"
$snapshotPattern = '^\d{2}\.\d{2}\.\d{4}\.xlsx$'

if (-not (Test-Path -LiteralPath $SourceFolder -PathType Container)) {
    throw "Source folder does not exist: $SourceFolder"
}

$snapshotFiles = @(
    Get-ChildItem -LiteralPath $SourceFolder -File -Filter "*.xlsx" |
        Where-Object {
            $_.Name -notlike "~$*" -and $_.Name -match $snapshotPattern
        }
)
if ($snapshotFiles.Count -eq 0) {
    throw "No DD.MM.YYYY.xlsx snapshot workbooks found in $SourceFolder"
}

& databricks fs mkdir $targetFolder --profile $Profile
if ($LASTEXITCODE -ne 0) {
    throw "Could not access the target Volume folder. The CLI identity needs WRITE VOLUME on scm_dev.bronze_schema.scm."
}

foreach ($file in $snapshotFiles) {
    & databricks fs cp $file.FullName "$targetFolder/$($file.Name)" --overwrite --profile $Profile
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to stage workbook: $($file.FullName)"
    }
    Write-Output "Staged $($file.Name)"
}

Write-Output "Staged $($snapshotFiles.Count) workbook(s) to $targetFolder"
