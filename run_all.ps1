param([Parameter(ValueFromRemainingArguments = $true)] $Rest)
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$OutputEncoding = [System.Text.Encoding]::UTF8
$env:PYTHONUTF8 = '1'
docker info --format '{{.ServerVersion}}' *> $null
if ($LASTEXITCODE -ne 0) { Write-Host 'Docker не отвечает: запусти Docker Desktop и дождись Engine running'; exit 1 }
$py = $null
foreach ($c in @('py -3', 'python', 'python3')) {
    $exe, $arg = $c.Split(' ', 2)
    if (Get-Command $exe -ErrorAction SilentlyContinue) { $py = @($exe) + @($arg | Where-Object { $_ }); break }
}
if (-not $py) { Write-Host 'Нужен Python 3 (только стандартная библиотека): https://www.python.org/downloads/'; exit 1 }
$cmd = $py[0]; $args0 = @($py | Select-Object -Skip 1) + @("$PSScriptRoot\run_all.py") + @($Rest | Where-Object { $_ })
& $cmd @args0
exit $LASTEXITCODE
