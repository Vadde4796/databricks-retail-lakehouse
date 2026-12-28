# Run a SQL statement on the project's SQL warehouse and print the result as a table.
# Usage: .\scripts\run_sql.ps1 "SELECT ..."      (or -File path\to\query.sql)
# A file may hold several statements, each ending with ; they run in order and stop at the first error.
param(
    [Parameter(Position = 0)] [string] $Sql,
    [string] $File,
    [string] $Profile = 'azure-retail',
    [string] $Catalog = 'retail_dev',        # names without a catalog resolve here
    [string] $Warehouse = 'sql_wh'
)
$db = (Get-Command databricks -ErrorAction Stop).Source
if ($File) { $Sql = Get-Content $File -Raw -Encoding utf8 }

$list = & $db warehouses list -p $Profile -o json | Out-String | ConvertFrom-Json
$WarehouseId = @($list | ForEach-Object { $_ } | Where-Object { $_.name -eq $Warehouse })[0].id
if (-not $WarehouseId) { Write-Error "SQL warehouse '$Warehouse' not found"; exit 1 }

# Split after each ; (a comment may follow it on the line), dropping parts that hold only comments
$statements = @([regex]::Split($Sql, ';[ \t]*(?:--[^\r\n]*)?(?:\r?\n|$)') | Where-Object { ($_ -replace '(?m)--.*$', '').Trim() })

foreach ($Sql in $statements) {
if ($statements.Count -gt 1) { "> " + (($Sql -replace '(?m)^\s*--.*$', '').Trim() -split '\r?\n')[0] }
$tmp = New-TemporaryFile
$json = @{ warehouse_id = $WarehouseId; catalog = $Catalog; statement = $Sql; wait_timeout = '50s' } | ConvertTo-Json
[IO.File]::WriteAllText($tmp, $json, (New-Object Text.UTF8Encoding $false))   # UTF-8 without BOM
$r = & $db api post /api/2.0/sql/statements --json "@$tmp" -p $Profile | ConvertFrom-Json
Remove-Item $tmp

# Poll if the warehouse is still starting
while ($r.status.state -in 'PENDING', 'RUNNING') {
    Start-Sleep -Seconds 5
    $r = & $db api get "/api/2.0/sql/statements/$($r.statement_id)" -p $Profile | ConvertFrom-Json
}
if ($r.status.state -ne 'SUCCEEDED') { Write-Error "$($r.status.state): $($r.status.error.message)"; exit 1 }

$cols = $r.manifest.schema.columns.name
$r.result.data_array | ForEach-Object {
    $row = $_; $o = [ordered]@{}
    for ($i = 0; $i -lt $cols.Count; $i++) { $o[$cols[$i]] = $row[$i] }
    [pscustomobject]$o
} | Format-Table -AutoSize | Out-String -Width 250
}
