param(
    [string]$OutputDirectory = (Join-Path $PSScriptRoot 'host-monitor'),
    [ValidateRange(1,10)][int]$IntervalSeconds = 3
)
$ErrorActionPreference = 'Stop'
$OutputDirectory = [IO.Path]::GetFullPath($OutputDirectory)
[IO.Directory]::CreateDirectory($OutputDirectory) | Out-Null
$target = Join-Path $OutputDirectory 'resources.json'
$lock = [IO.File]::Open((Join-Path $OutputDirectory 'monitor.lock'), 'OpenOrCreate', 'ReadWrite', 'None')
$encoding = New-Object System.Text.UTF8Encoding($false)
try {
    while ($true) {
        $temp = $null
        try {
            $computer = Get-CimInstance Win32_ComputerSystem
            $os = Get-CimInstance Win32_OperatingSystem
            $cpu = Get-CimInstance Win32_PerfFormattedData_PerfOS_Processor -Filter "Name='_Total'"
            $cores = [int]$computer.NumberOfLogicalProcessors
            $total = [long]$os.TotalVisibleMemorySize * 1024
            $available = [long]$os.FreePhysicalMemory * 1024
            if ($cores -lt 1 -or $total -le 0 -or $available -lt 0 -or $available -gt $total -or $null -eq $cpu) { throw 'Invalid host measurements.' }
            $processes = Get-CimInstance Win32_PerfFormattedData_PerfProc_Process
            $apps = @($processes | Where-Object { $_.IDProcess -gt 0 -and $_.Name -ne '_Total' } | Group-Object { $_.Name -replace '#\d+$','' } | ForEach-Object {
                $usage = ($_.Group | Measure-Object PercentProcessorTime -Sum).Sum
                $memory = ($_.Group | Measure-Object WorkingSetPrivate -Sum).Sum
                [pscustomobject]@{
                    name = $_.Name
                    cpuUsagePercent = [Math]::Round([Math]::Min(100,[Math]::Max(0,[double]$usage / $cores)),2)
                    memoryBytes = [long]$memory
                }
            } | Sort-Object cpuUsagePercent,memoryBytes -Descending | Select-Object -First 100)
            $snapshot = [ordered]@{
                measuredAt = [DateTime]::UtcNow.ToString('o')
                logicalCpuCount = $cores
                cpuUsagePercent = [double]$cpu.PercentProcessorTime
                totalMemoryBytes = $total
                availableMemoryBytes = $available
                applications = @($apps)
            }
            $temp = Join-Path $OutputDirectory ('resources-' + [Guid]::NewGuid().ToString('N') + '.tmp')
            [IO.File]::WriteAllText($temp, ($snapshot | ConvertTo-Json -Depth 5 -Compress), $encoding)
            if ([IO.File]::Exists($target)) { [IO.File]::Replace($temp,$target,[NullString]::Value) }
            else { [IO.File]::Move($temp,$target) }
        } catch {
            Write-Warning ('Host measurement failed: ' + $_.Exception.Message)
        } finally {
            if ($temp -and [IO.File]::Exists($temp)) { [IO.File]::Delete($temp) }
        }
        Start-Sleep -Seconds $IntervalSeconds
    }
} finally {
    $lock.Dispose()
}
