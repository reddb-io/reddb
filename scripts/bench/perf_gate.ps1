<#
.SYNOPSIS
    RedDB honest performance, memory, disk-space, and security verification gate.

.DESCRIPTION
    Runs two complementary verification stages designed to prevent "gamed" or
    meaningless benchmarks from masking real regressions:
      1. Anti-gaming truth integration suite (`perf_and_space_truth`) in --release,
         checking falsifiable algorithmic/structural invariants (RAM sizes,
         real reopened .rdb disk footprint, Recall@10 vs brute-force oracle,
         EXACT rows_scanned, DWB fsync counts & crash recovery, lock-free/RwLock
         multi-thread scaling, zero-DOM JSON parity, and live TCP /mcp RBAC).
      2. Full hot-path release benchmark (`audit_hotpaths_bench`) emitting JSON
         metrics and comparing them against `benches/baselines/audit_hotpaths_baseline.json`.

    Hard-fails immediately on ANY deterministic structural regression (RAM, disk
    bytes/row, DWB fsyncs, scan count). Warns (or fails with -StrictTiming) when
    wall-clock latency regresses beyond -MaxLatencyRegressionPct.

.EXAMPLE
    powershell -ExecutionPolicy Bypass -File scripts/bench/perf_gate.ps1
    powershell -ExecutionPolicy Bypass -File scripts/bench/perf_gate.ps1 -StrictTiming -MaxLatencyRegressionPct 20
    powershell -ExecutionPolicy Bypass -File scripts/bench/perf_gate.ps1 -UpdateBaseline
#>
[CmdletBinding()]
param(
    [string]$BaselinePath = "benches/baselines/audit_hotpaths_baseline.json",
    [string]$OutputJsonPath = "target/audit_hotpaths_latest.json",
    [double]$MaxLatencyRegressionPct = 25.0,
    [switch]$StrictTiming,
    [switch]$SkipTruthSuite,
    [switch]$SkipBench,
    [switch]$UpdateBaseline
)

$ErrorActionPreference = "Stop"

$repoRoot = Resolve-Path (Join-Path $PSScriptRoot "../..")
Push-Location $repoRoot

try {
    Write-Host "=== RedDB Performance & Space Truth Gate ===" -ForegroundColor Cyan
    Write-Host "Workspace: $repoRoot"

    # Stage 1: Anti-gaming truth + regression integration suites
    if (-not $SkipTruthSuite) {
        Write-Host ""
        Write-Host "[Stage 1/3] Running anti-gaming truth & regression suites (--release)..." -ForegroundColor Yellow
        cargo test -p reddb-io-server --test server_storage_wal perf_and_space_truth:: --release -- --test-threads=1 --nocapture
        if ($LASTEXITCODE -ne 0) {
            Write-Error "Truth suite failed with exit code $LASTEXITCODE"
            exit $LASTEXITCODE
        }
        cargo test -p reddb-io-server --test server_sql_query hotfix_and_wave_regressions:: --release -- --test-threads=1 --nocapture
        if ($LASTEXITCODE -ne 0) {
            Write-Error "Regression suite failed with exit code $LASTEXITCODE"
            exit $LASTEXITCODE
        }
        cargo test --locked --release --test grouped_analytics_metrics metrics_scrape -- --nocapture --test-threads=1
        if ($LASTEXITCODE -ne 0) {
            Write-Error "Metrics scrape regression failed with exit code $LASTEXITCODE"
            exit $LASTEXITCODE
        }
        Write-Host "[Stage 1/3] Truth & regression suites PASSED." -ForegroundColor Green
    }

    # Stage 2: Hot-path release benchmark with JSON export
    $resolvedOut = Join-Path $repoRoot $OutputJsonPath
    $outDir = Split-Path -Parent $resolvedOut
    if (-not (Test-Path $outDir)) {
        New-Item -ItemType Directory -Path $outDir -Force | Out-Null
    }

    if (-not $SkipBench) {
        Write-Host ""
        Write-Host "[Stage 2/3] Running audit_hotpaths_bench (--release) -> $OutputJsonPath" -ForegroundColor Yellow
        $env:REDDB_BENCH_JSON = $resolvedOut
        try {
            cargo bench -p reddb-io-server --bench audit_hotpaths_bench
            if ($LASTEXITCODE -ne 0) {
                Write-Error "Benchmark failed with exit code $LASTEXITCODE"
                exit $LASTEXITCODE
            }
        } finally {
            Remove-Item Env:REDDB_BENCH_JSON -ErrorAction SilentlyContinue
        }
    }

    if (-not (Test-Path $resolvedOut)) {
        Write-Error "Expected benchmark JSON output not found at: $resolvedOut"
        exit 1
    }

    $current = Get-Content $resolvedOut -Raw | ConvertFrom-Json

    $resolvedBaseline = Join-Path $repoRoot $BaselinePath
    if ($UpdateBaseline) {
        $baseDir = Split-Path -Parent $resolvedBaseline
        if (-not (Test-Path $baseDir)) {
            New-Item -ItemType Directory -Path $baseDir -Force | Out-Null
        }
        Copy-Item -Path $resolvedOut -Destination $resolvedBaseline -Force
        Write-Host ""
        Write-Host "Updated baseline at: $resolvedBaseline" -ForegroundColor Green
        exit 0
    }

    if (-not (Test-Path $resolvedBaseline)) {
        Write-Warning "No baseline file found at $resolvedBaseline. Re-run with -UpdateBaseline to record one."
        exit 0
    }

    # Stage 3: Deterministic + Timing comparison
    Write-Host ""
    Write-Host "[Stage 3/3] Comparing against baseline: $BaselinePath" -ForegroundColor Yellow
    $baseline = Get-Content $resolvedBaseline -Raw | ConvertFrom-Json

    $hardFailures = New-Object System.Collections.Generic.List[string]
    $timingWarnings = New-Object System.Collections.Generic.List[string]

    Write-Host ("{0,-38} {1,14} {2,14} {3,10} {4}" -f "Metric", "Baseline", "Current", "Delta", "Status")
    Write-Host ("-" * 88)

    # 3a. Deterministic structural invariants (lower is better, strict tolerance)
    $structuralLowerBetter = @(
        @{ Key = "value_bytes";                  Tol = 1.00; Label = "Value size (B)" },
        @{ Key = "entity_data_bytes";            Tol = 1.00; Label = "EntityData size (B)" },
        @{ Key = "unified_entity_bytes";         Tol = 1.00; Label = "UnifiedEntity size (B)" },
        @{ Key = "turboquant_10k_128d_ram_bytes";Tol = 1.02; Label = "TurboQuant 10k x 128d RAM (B)" },
        @{ Key = "rdb_10k_rows_bytes_per_row";           Tol = 1.05; Label = "Paged .rdb file bytes/row (10k)" },
        @{ Key = "rdb_embedded_10k_rows_bytes_per_row";  Tol = 1.05; Label = "Embedded .rdb file bytes/row" },
        @{ Key = "rdb_embedded_snapshot_bytes_per_row";  Tol = 1.05; Label = "Embedded RER3 snap bytes/row" },
        @{ Key = "dwb_fsyncs_per_frame";                 Tol = 1.00; Label = "Guarded DWB fsyncs/frame" },
        @{ Key = "where_rid_in_rows_scanned";    Tol = 1.00; Label = "WHERE rid IN rows_scanned" }
    )

    foreach ($m in $structuralLowerBetter) {
        $k = $m.Key
        $bVal = $baseline.structural.$k
        $cVal = $current.structural.$k
        if ($null -eq $bVal -or $null -eq $cVal) {
            $hardFailures.Add("missing structural metric '$k' ($($m.Label))")
            Write-Host ("{0,-38} {1,14} {2,14} {3,10} {4}" -f $m.Label, "MISSING", "MISSING", "n/a", "FAIL (missing)") -ForegroundColor Red
            continue
        }
        $bNum = [double]$bVal
        $cNum = [double]$cVal
        $pct = if ($bNum -ne 0) { (($cNum - $bNum) / $bNum) * 100.0 } else { 0.0 }
        $limit = $bNum * $m.Tol
        if ($cNum -gt $limit) {
            $status = "FAIL (structural)"
            $hardFailures.Add("$($m.Label): current=$cNum > limit=$limit (baseline=$bNum)")
            $color = "Red"
        } elseif ($cNum -lt $bNum) {
            $status = "IMPROVED"
            $color = "Green"
        } else {
            $status = "OK"
            $color = "Gray"
        }
        Write-Host ("{0,-38} {1,14:N2} {2,14:N2} {3,9:+0.0;-0.0;0.0}% {4}" -f $m.Label, $bNum, $cNum, $pct, $status) -ForegroundColor $color
    }

    if ($current.structural.growing_segment_should_seal -ne $true) {
        $hardFailures.Add("growing_segment_should_seal must be true (flat-segment seal regression)")
        Write-Host ("{0,-38} {1,14} {2,14} {3,10} {4}" -f "GrowingSegment should_seal", "true", "$($current.structural.growing_segment_should_seal)", "n/a", "FAIL (bug)") -ForegroundColor Red
    }

    # 3b. Latency metrics (lower is better)
    $latencyLowerBetter = @(
        @{ Key = "sealed_count_no_time_filter_p50_ms";   Label = "02a Sealed COUNT no-time p50 (ms)" },
        @{ Key = "sealed_count_with_time_filter_p50_ms"; Label = "02b Sealed COUNT w/time p50 (ms)" },
        @{ Key = "http_select_1_p50_us";                 Label = "03a HTTP SELECT 1 p50 (us)" },
        @{ Key = "http_select_indexed_p50_us";           Label = "03b HTTP indexed SELECT p50 (us)" },
        @{ Key = "where_rid_in_20k_p50_us";              Label = "04  WHERE rid IN 20k p50 (us)" },
        @{ Key = "insert_on_conflict_100_ops_ms";        Label = "05  ON CONFLICT 100 ops (ms)" },
        @{ Key = "graph_edge_insert_1k_ms";              Label = "06  Graph 1k edge insert (ms)" },
        @{ Key = "rql_parse_multi_avg_us";               Label = "09  RQL parse_multi avg (us)" },
        @{ Key = "turboquant_search_10k_p50_us";         Label = "10  TurboQuant 10k p50 (us)" },
        @{ Key = "growing_segment_bulk_25k_p50_ms";      Label = "11  GrowingSegment 25k p50 (ms)" },
        @{ Key = "http_authed_session_p50_us";           Label = "12a HTTP auth session p50 (us)" },
        @{ Key = "http_authed_apikey_p50_us";            Label = "12b HTTP auth API key p50 (us)" },
        @{ Key = "http_select_1000_rows_p50_ms";         Label = "15  HTTP SELECT 1k rows p50 (ms)" },
        @{ Key = "groupby_high_card_150k_p50_ms";        Label = "19  GROUP BY 150k/50k p50 (ms)" },
        @{ Key = "hash_join_25k_p50_ms";                 Label = "20  HASH JOIN 25k x 25k p50 (ms)" }
    )

    foreach ($m in $latencyLowerBetter) {
        $k = $m.Key
        $bVal = $baseline.latency.$k
        $cVal = $current.latency.$k
        if ($null -eq $bVal -or $null -eq $cVal) {
            $hardFailures.Add("missing latency metric '$k' ($($m.Label))")
            Write-Host ("{0,-38} {1,14} {2,14} {3,10} {4}" -f $m.Label, "MISSING", "MISSING", "n/a", "FAIL (missing)") -ForegroundColor Red
            continue
        }
        $bNum = [double]$bVal
        $cNum = [double]$cVal
        $pct = if ($bNum -ne 0) { (($cNum - $bNum) / $bNum) * 100.0 } else { 0.0 }
        if ($pct -gt $MaxLatencyRegressionPct) {
            $status = if ($StrictTiming) { "FAIL (latency)" } else { "WARN (latency)" }
            $timingWarnings.Add("$($m.Label): +$([math]::Round($pct, 1))% ($bNum -> $cNum)")
            $color = if ($StrictTiming) { "Red" } else { "Yellow" }
        } elseif ($pct -lt -5.0) {
            $status = "FASTER"
            $color = "Green"
        } else {
            $status = "OK"
            $color = "Gray"
        }
        Write-Host ("{0,-38} {1,14:N2} {2,14:N2} {3,9:+0.0;-0.0;0.0}% {4}" -f $m.Label, $bNum, $cNum, $pct, $status) -ForegroundColor $color
    }

    # 3c. Throughput / speedup metrics (higher is better)
    $throughputHigherBetter = @(
        @{ Key = "entity_cache_6t_ops_per_sec";       Label = "07  EntityCache 6t (ops/s)" },
        @{ Key = "page_cache_6t_ops_per_sec";         Label = "08  PageCache 6t (ops/s)" },
        @{ Key = "turboquant_6t_qps";                 Label = "13  TurboQuant 6t RwLock (q/s)" },
        @{ Key = "redwire_owned_frames_per_sec";      Label = "14  RedWire owned decode (fr/s)" }
    )

    foreach ($m in $throughputHigherBetter) {
        $k = $m.Key
        $bVal = $baseline.throughput.$k
        $cVal = $current.throughput.$k
        if ($null -eq $bVal -or $null -eq $cVal) {
            $hardFailures.Add("missing throughput metric '$k' ($($m.Label))")
            Write-Host ("{0,-38} {1,14} {2,14} {3,10} {4}" -f $m.Label, "MISSING", "MISSING", "n/a", "FAIL (missing)") -ForegroundColor Red
            continue
        }
        $bNum = [double]$bVal
        $cNum = [double]$cVal
        $pct = if ($bNum -ne 0) { (($cNum - $bNum) / $bNum) * 100.0 } else { 0.0 }
        if ($pct -lt (-$MaxLatencyRegressionPct)) {
            $status = if ($StrictTiming) { "FAIL (throughput)" } else { "WARN (throughput)" }
            $timingWarnings.Add("$($m.Label): $([math]::Round($pct, 1))% ($bNum -> $cNum)")
            $color = if ($StrictTiming) { "Red" } else { "Yellow" }
        } elseif ($pct -gt 5.0) {
            $status = "FASTER"
            $color = "Green"
        } else {
            $status = "OK"
            $color = "Gray"
        }
        Write-Host ("{0,-38} {1,14:N0} {2,14:N0} {3,9:+0.0;-0.0;0.0}% {4}" -f $m.Label, $bNum, $cNum, $pct, $status) -ForegroundColor $color
    }

    Write-Host ""
    if ($hardFailures.Count -gt 0) {
        Write-Host "HARD FAILURES ($($hardFailures.Count)):" -ForegroundColor Red
        foreach ($f in $hardFailures) { Write-Host "  - $f" -ForegroundColor Red }
        exit 1
    }
    if ($timingWarnings.Count -gt 0) {
        Write-Host "TIMING REGRESSIONS > ${MaxLatencyRegressionPct}% ($($timingWarnings.Count)):" -ForegroundColor Yellow
        foreach ($w in $timingWarnings) { Write-Host "  - $w" -ForegroundColor Yellow }
        if ($StrictTiming) {
            exit 1
        }
    }

    Write-Host "Gate PASSED." -ForegroundColor Green
    exit 0
} finally {
    Pop-Location
}
