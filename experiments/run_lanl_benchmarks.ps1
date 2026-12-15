param(
    [ValidateSet('All', 'ClickHouse', 'Vector', 'Kafka', 'Drain', 'Pipeline', 'Direct', 'Outage', 'Scale', 'Correlation')]
    [string]$Stage = 'All',
    [ValidateRange(1, 2147483647)]
    [int]$Count = 40821591,
    [ValidateRange(1, 10)]
    [int]$Repeats = 1,
    [ValidateRange(0, 3600)]
    [int]$PauseSeconds = 15,
    [ValidateRange(1, 2147483647)]
    [int[]]$Rates = @(50000, 100000, 150000),
    [ValidateRange(1, 2147483647)]
    [int]$OutageRate = 50000,
    [ValidateRange(0, 2147483647)]
    [int]$CorrelationRate = 0,
    [string]$CustomCorrelator
)

function Invoke-Docker([string[]]$Command) {
    & docker @Command
    if ($LASTEXITCODE -ne 0) { throw "Docker failed: $($Command -join ' ')" }
}

function Stop-BenchContainer([string]$Name) {
    $running = Invoke-Docker @('ps', '--filter', "name=^/$Name$", '--format', '{{.Names}}')
    if ($running -contains $Name) { Invoke-Docker @('stop', $Name) | Out-Null }
}

function Start-BenchContainer([string]$Name, [string[]]$CreateOptions) {
    $existing = Invoke-Docker @('ps', '-a', '--filter', "name=^/$Name$", '--format', '{{.Names}}')
    if ($existing -contains $Name) {
        Invoke-Docker @('start', $Name) | Out-Null
    } else {
        Invoke-Docker (@('run', '-d', '--name', $Name) + $CreateOptions) | Out-Null
    }
}

function Wait-ClickHouse {
    for ($attempt = 0; $attempt -lt 30; $attempt++) {
        $version = & docker exec siem-ch-bench clickhouse-client --query 'SELECT version()' 2>$null
        if ($LASTEXITCODE -eq 0) { return $version }
        Start-Sleep -Seconds 1
    }
    throw 'ClickHouse did not become ready. Run: docker logs siem-ch-bench'
}

function Wait-HttpPort([int]$Port) {
    for ($attempt = 0; $attempt -lt 20; $attempt++) {
        $connection = New-Object System.Net.Sockets.TcpClient
        try {
            $connection.Connect('127.0.0.1', $Port)
            return
        } catch {
            Start-Sleep -Seconds 1
        } finally {
            $connection.Dispose()
        }
    }
    throw "Vector did not listen on localhost:$Port"
}

function Invoke-Measurement([string]$Name, [string]$Script, [string[]]$Options) {
    $rows = & python -B $Script $archive --count $Count @Options
    if ($LASTEXITCODE -ne 0) { throw "Measurement failed: $Name" }
    if ($null -eq $rows -or @($rows).Count -lt 2) { throw "No result rows: $Name" }
    $rows | Set-Content -Encoding ascii -LiteralPath (Join-Path $outputDir "$Name.csv") -ErrorAction Stop
    $rows
}

function Invoke-Pipeline([string]$Name, [string]$Kind, [string[]]$Options = @()) {
    Start-Sleep -Seconds $PauseSeconds
    & python -B experiments/bench_lanl_pipeline.py $archive --count $Count --kind $Kind `
        --output (Join-Path $outputDir "$Name.csv") @Options
    if ($LASTEXITCODE -ne 0) { throw "Measurement failed: $Name" }
}

$repo = Split-Path -Parent $PSScriptRoot
$compose = @('compose', '-f', 'experiments/compose_lanl_kafka.yml')
$pipelineCompose = $compose + @('-f', 'experiments/compose_lanl_pipeline.yml', '--profile', 'pipeline')
$archive = 'datasets/raw/lanl/dns.txt.gz'
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss-fff'
$prefix = if ($Count -eq 40821591) { 'lanl-full' } else { 'lanl-check' }
$outputDir = "results/$prefix-$stamp"
Push-Location $repo
try {
    if (-not (Test-Path -LiteralPath $archive)) { throw "Dataset not found: $archive" }
    $dockerInfo = Invoke-Docker @('info', '--format', 'Engine={{.ServerVersion}} CPUs={{.NCPU}} RAM_bytes={{.MemTotal}}')
    New-Item -ItemType Directory -Path $outputDir -ErrorAction Stop | Out-Null
    Write-Host "Results: $outputDir"
    @("Start=$(Get-Date -Format o)", "Stage=$Stage", "Count=$Count", "Repeats=$Repeats", "Rates=$($Rates -join ',')",
      "OutageRate=$OutageRate", "CorrelationRate=$CorrelationRate",
      "PauseSeconds=$PauseSeconds", $dockerInfo, "DatasetSHA256=$((Get-FileHash $archive).Hash)") |
        Set-Content -Encoding ascii -LiteralPath (Join-Path $outputDir 'environment.txt')
    Invoke-Docker ($pipelineCompose + 'stop') | Out-Null

    if ($Stage -in @('All', 'ClickHouse')) {
        Invoke-Docker ($compose + 'stop') | Out-Null
        Stop-BenchContainer 'siem-vector-bench'
        Start-BenchContainer 'siem-ch-bench' @('clickhouse/clickhouse-server:24.8')
        try {
            Wait-ClickHouse | Write-Host
            $orders = @('raw', 'normalized', 'hybrid')
            foreach ($repeat in 1..$Repeats) {
                Start-Sleep -Seconds $PauseSeconds
                Invoke-Measurement "clickhouse-r$repeat" 'experiments/bench_clickhouse_ait.py' `
                    @('--dataset', 'lanl-dns', '--start-schema', $orders[($repeat - 1) % 3])
            }
        } finally {
            Stop-BenchContainer 'siem-ch-bench'
        }
    }

    if ($Stage -in @('All', 'Vector')) {
        Invoke-Docker ($compose + 'stop') | Out-Null
        Stop-BenchContainer 'siem-ch-bench'
        $config = (Resolve-Path 'experiments/vector_lanl_dns.yaml').Path
        Start-BenchContainer 'siem-vector-bench' @('-p', '127.0.0.1:18080:8080', '-p', '127.0.0.1:18081:8081',
            '--mount', "type=bind,source=$config,target=/etc/vector/bench.yaml,readonly",
            'timberio/vector:0.41.1-debian', '--config', '/etc/vector/bench.yaml')
        try {
            Wait-HttpPort 18080
            Wait-HttpPort 18081
            $orders = @('raw', 'normalized')
            foreach ($repeat in 1..$Repeats) {
                Start-Sleep -Seconds $PauseSeconds
                Invoke-Measurement "vector-r$repeat" 'experiments/bench_vector_lanl.py' @('--start', $orders[($repeat - 1) % 2])
            }
        } finally {
            Stop-BenchContainer 'siem-vector-bench'
        }
    }

    if ($Stage -in @('All', 'Kafka')) {
        Stop-BenchContainer 'siem-ch-bench'
        Stop-BenchContainer 'siem-vector-bench'
        try {
            Invoke-Docker ($pipelineCompose + @('up', '-d', '--wait', '--wait-timeout', '90', 'kafka', 'vector'))
            Invoke-Docker ($compose + @('exec', '-T', 'kafka', '/opt/kafka/bin/kafka-topics.sh',
                '--bootstrap-server', 'kafka:9092', '--create', '--if-not-exists', '--topic', 'lanl-dns-bench',
                '--partitions', '3', '--replication-factor', '1'))
            Wait-HttpPort 18082
            foreach ($repeat in 1..$Repeats) {
                Start-Sleep -Seconds $PauseSeconds
                Invoke-Measurement "vector-kafka-r$repeat" 'experiments/bench_vector_lanl.py' @('--mode', 'kafka')
            }
        } finally {
            Invoke-Docker ($compose + 'stop') | Out-Null
        }
    }

    if ($Stage -in @('All', 'Drain', 'Pipeline', 'Direct', 'Outage', 'Scale', 'Correlation')) {
        Stop-BenchContainer 'siem-ch-bench'
        Stop-BenchContainer 'siem-vector-bench'
        Invoke-Docker ($compose + 'stop') | Out-Null
    }

    if ($Stage -in @('All', 'Drain')) {
        foreach ($repeat in 1..$Repeats) {
            Invoke-Pipeline "drain-r$repeat" 'drain'
        }
    }

    if ($Stage -in @('All', 'Pipeline', 'Direct')) {
        $paths = switch ($Stage) {
            'Pipeline' { @('kafka') }
            'Direct' { @('direct') }
            default { @('kafka', 'direct') }
        }
        foreach ($rate in $Rates) {
            foreach ($repeat in 1..$Repeats) {
                # Reverse architecture order on alternating repeats.
                $order = $paths
                if ($repeat % 2 -eq 0 -and @($paths).Count -gt 1) { $order = @('direct', 'kafka') }
                foreach ($path in $order) {
                    Invoke-Pipeline "pipeline-$path-$rate-r$repeat" $path @('--eps', $rate)
                }
            }
        }
    }

    if ($Stage -in @('All', 'Outage')) {
        foreach ($repeat in 1..$Repeats) {
            Invoke-Pipeline "outage-kafka-r$repeat" 'outage-kafka' @('--eps', $OutageRate)
            Invoke-Pipeline "outage-direct-r$repeat" 'outage-direct' @('--eps', $OutageRate)
        }
    }

    if ($Stage -in @('All', 'Scale')) {
        foreach ($repeat in 1..$Repeats) {
            foreach ($shippers in 1..3) {
                Invoke-Pipeline "scale-$shippers-r$repeat" 'scale' @('--shippers', $shippers)
            }
        }
    }

    if ($Stage -in @('All', 'Correlation')) {
        $algorithms = @('tumbling', 'sliding')
        $customOptions = @()
        if ($CustomCorrelator) {
            $algorithms += 'custom'
            $customOptions = @('--custom-module', $CustomCorrelator)
        }
        foreach ($repeat in 1..$Repeats) {
            foreach ($window in @(60, 300)) {
                foreach ($algorithm in $algorithms) {
                    Start-Sleep -Seconds $PauseSeconds
                    Invoke-Measurement "correlation-$algorithm-window-$window-r$repeat" 'experiments/bench_lanl_correlation.py' `
                        (@('--window', $window, '--eps', $CorrelationRate, '--algorithm', $algorithm) + $customOptions)
                }
            }
        }
    }

    Write-Host "Finished. Send the files from: $outputDir"
} finally {
    Pop-Location
}
