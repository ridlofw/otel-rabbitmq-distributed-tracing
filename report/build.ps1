# build.ps1 — compile laporan dengan pdflatex (3 kali agar daftar isi & referensi silang lengkap).
# Alternatif bila Perl tersedia: latexmk -pdf main.tex
$ErrorActionPreference = "Continue"
Set-Location $PSScriptRoot
for ($i = 1; $i -le 3; $i++) {
    pdflatex -interaction=nonstopmode -file-line-error main.tex | Out-Null
}
$errors = Select-String -Path main.log -Pattern "^\S+:\d+: " | Select-Object -First 20
if ($errors) { Write-Host "Ditemukan error:"; $errors | ForEach-Object { $_.Line } }
Copy-Item main.pdf "Laporan_Observability_Ridlo_Fanata_Wicaksana.pdf" -Force
Write-Host (Select-String -Path main.log -Pattern "Output written").Line
