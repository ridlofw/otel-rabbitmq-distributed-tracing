# run_all_scenarios.ps1
# Menjalankan SELURUH skenario pengujian dari kondisi bersih (reproducible).
#
#   Prasyarat : docker compose up -d   dan   .venv sudah ter-install requirements.txt
#   Jalankan  : .\scripts\run_all_scenarios.ps1
#
# Skenario:
#   S1 happy        : 1 request sesuai contoh soal (ORD-1001)
#   S2 error        : 1 request amount=0 (ORD-1002) + 6 request gagal campuran -> DLQ
#   S3 korelasi log : dihitung oleh analyze_traces.py dari log JSON consumer
#   S4 steady/burst : 100 request sekuensial (jeda 300 ms) dan 100 request 20 konkuren
#   S5 nopropagation: consumer dijalankan TANPA extract -> trace terputus
#   S6 burst3       : burst yang sama dengan 3 instance consumer (horizontal scaling)

$ErrorActionPreference = "Continue"   # stderr dari docker/rabbitmqctl bukan error fatal
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$py = Join-Path $root ".venv\Scripts\python.exe"
$logs = Join-Path $root "results\logs"
$data = Join-Path $root "results\data"
New-Item -ItemType Directory -Force $logs, $data | Out-Null
$env:PYTHONUNBUFFERED = "1"
$env:PYTHONIOENCODING = "utf-8"

function Start-Svc($script, $argsList, $name) {
    Start-Process -FilePath $py -ArgumentList (@("src\$script") + $argsList) -WorkingDirectory $root `
        -RedirectStandardOutput (Join-Path $logs "$name.out.log") -RedirectStandardError (Join-Path $logs "$name.err.log") `
        -WindowStyle Hidden -PassThru
}
function Stop-Svc($proc) {
    Start-Sleep -Seconds 3        # beri waktu BatchSpanProcessor mengekspor span terakhir
    if ($proc -and -not $proc.HasExited) { Stop-Process -Id $proc.Id -Force }
}
function Wait-Queue-Empty {
    for ($i = 0; $i -lt 120; $i++) {
        $n = (docker exec rabbitmq-broker rabbitmqctl -q list_queues name messages | Select-String "^order_notifications\s" | ForEach-Object { ($_ -split "\s+")[1] })
        if ($n -eq "0") { return }
        Start-Sleep -Seconds 1
    }
}

Write-Host "== [0] Reset kondisi: restart Jaeger (storage in-memory), purge queue, hapus log lama"
docker compose restart jaeger | Out-Null
docker exec rabbitmq-broker rabbitmqctl -q purge_queue order_notifications 2>$null | Out-Null
docker exec rabbitmq-broker rabbitmqctl -q purge_queue order_notifications.dlq 2>$null | Out-Null
Remove-Item (Join-Path $logs "*") -Force -ErrorAction SilentlyContinue
Remove-Item (Join-Path $data "*") -Force -ErrorAction SilentlyContinue
Remove-Item (Join-Path $root "results\charts\*") -Force -ErrorAction SilentlyContinue
Start-Sleep -Seconds 5

Write-Host "== [1] Start Order Service & Notification Service (mode normal)"
$order = Start-Svc "order_service.py" @() "order_service"
$cons = Start-Svc "notification_service.py" @() "notification_service"
Start-Sleep -Seconds 5

Write-Host "== [S1] Happy path (payload contoh soal)"
& "$PSScriptRoot\send_sample_requests.ps1" | Tee-Object -FilePath (Join-Path $data "s1_curl_response.json")
$r = Get-Content (Join-Path $data "s1_curl_response.json") -Raw | ConvertFrom-Json
[pscustomobject]@{label = "happy"; seq = 1; order_id = $r.order_id; expect_error = "False"; http_status = 202
    http_latency_ms = 0; sent_at_epoch = 0; trace_id = $r.trace_id; message_id = $r.message_id } |
    Export-Csv (Join-Path $data "requests_happy.csv") -NoTypeInformation -Encoding utf8
Start-Sleep -Seconds 2

Write-Host "== [S2] Error path -> DLQ"
& "$PSScriptRoot\send_sample_requests.ps1" -Error | Tee-Object -FilePath (Join-Path $data "s2_curl_response.json")
& $py scripts\load_test.py --label error --n 6 --error-every 1
Wait-Queue-Empty

Write-Host "== [S4a] Steady load: 100 request sekuensial, jeda 300 ms"
& $py scripts\load_test.py --label steady --n 100 --concurrency 1 --interval-ms 300
Wait-Queue-Empty

Write-Host "== [S4b] Burst load: 100 request, 20 konkuren"
& $py scripts\load_test.py --label burst --n 100 --concurrency 20
Wait-Queue-Empty

Write-Host "== [S6] Burst load dengan 3 instance consumer (horizontal scaling / competing consumers)"
$cons2 = Start-Svc "notification_service.py" @() "notification_service_2"
$cons3 = Start-Svc "notification_service.py" @() "notification_service_3"
Start-Sleep -Seconds 5
& $py scripts\load_test.py --label burst3 --n 100 --concurrency 20
Wait-Queue-Empty
Stop-Svc $cons2
Stop-Svc $cons3
Stop-Svc $cons

Write-Host "== [S5] Consumer TANPA context propagation (pembanding)"
$consNp = Start-Svc "notification_service.py" @("--no-propagation") "notification_service_nopropagation"
Start-Sleep -Seconds 4
& $py scripts\load_test.py --label nopropagation --n 5 --concurrency 1 --interval-ms 500
Wait-Queue-Empty
Stop-Svc $consNp
Stop-Svc $order

Write-Host "== [Analisis] Tarik data Jaeger, hitung statistik, buat grafik"
Start-Sleep -Seconds 3
& $py scripts\analyze_traces.py --labels happy error steady burst burst3 --nopropagation-label nopropagation
Write-Host "Selesai. Lihat results\data\summary.json dan results\charts\"
