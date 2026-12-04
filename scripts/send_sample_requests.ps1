# send_sample_requests.ps1
# Mengirim contoh request ke Order Service (Windows PowerShell).
# Pakai curl.exe (bukan alias Invoke-WebRequest) agar sama dengan contoh di soal.
#
#   .\scripts\send_sample_requests.ps1            # happy path (sesuai soal)
#   .\scripts\send_sample_requests.ps1 -Error     # contoh pesan gagal -> DLQ

param([switch]$Error, [int]$Port = 8000)

$url = "http://127.0.0.1:$Port/orders"   # 127.0.0.1: hindari jeda fallback IPv6 'localhost' di Windows

if (-not $Error) {
    # S1 - Happy path (payload persis seperti contoh soal)
    $body = '{"order_id": "ORD-1001", "item": "Buku Diktat Scalable", "amount": 150000}'
} else {
    # S2 - Error path: amount tidak valid -> consumer gagal -> DLQ
    $body = '{"order_id": "ORD-1002", "item": "Buku Diktat Scalable", "amount": 0}'
}

$tmp = New-TemporaryFile
Set-Content -Path $tmp -Value $body -NoNewline -Encoding ascii
curl.exe -s -X POST $url -H "Content-Type: application/json" --data-binary "@$tmp"
Write-Host ""
Remove-Item $tmp
