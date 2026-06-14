# ============================================================================
# demo.ps1 - Tek komutluk demo (Windows / PowerShell).
#
# Kullanim (proje klasorunde):
#     .\demo.ps1            # sistemi baslatir (gerekirse) + demoyu calistirir
#     .\demo.ps1 -Fresh     # once her seyi temiz siler, sifirdan kurar, sonra demo
#
# Her calistirmada benzersiz bir prefix uretir; boylece ayni sistemde kac kez
# calistirirsaniz calistirin sonuc hep "70/70" cikar (eski ciktilar sayima
# karismaz). Yani --prefix'i elle yazmayi dusunmenize gerek yok.
# ============================================================================
param(
    [switch]$Fresh
)

$ErrorActionPreference = "Stop"
Set-Location -Path $PSScriptRoot

function Wait-Healthy([string]$name, [int]$timeoutSec = 90) {
    Write-Host "  $name saglikli olmasi bekleniyor..." -NoNewline
    for ($i = 0; $i -lt ($timeoutSec / 3); $i++) {
        $h = docker inspect -f '{{.State.Health.Status}}' $name 2>$null
        if ($h -eq "healthy") { Write-Host " OK"; return }
        Start-Sleep -Seconds 3
        Write-Host "." -NoNewline
    }
    Write-Host " (zaman asimi - yine de devam ediliyor)"
}

if ($Fresh) {
    Write-Host "==> Temiz kurulum: her sey siliniyor..." -ForegroundColor Cyan
    docker compose down -v --remove-orphans | Out-Null
}

Write-Host "==> Sistem baslatiliyor (gerekirse derlenir)..." -ForegroundColor Cyan
docker compose up -d --build | Out-Null

Wait-Healthy "kafka"
Wait-Healthy "redis"
Wait-Healthy "invoker"
Wait-Healthy "stream-processing-function-1"

$PREFIX = "demo-$(Get-Date -Format 'yyyyMMddHHmmss')"

Write-Host ""
Write-Host "==> 100 mesaj gonderiliyor (30'u tekrar = 70 benzersiz)..." -ForegroundColor Cyan
docker compose run --rm loadgen producer.py --count 100 --duplicates 30 --prefix $PREFIX

Write-Host ""
Write-Host "==> Cikti dogrulaniyor (tam 70 benzersiz bekleniyor)..." -ForegroundColor Cyan
docker compose run --rm loadgen verify_output.py --expect-unique 70 --expect-total 100 --prefix $PREFIX

Write-Host ""
Write-Host "-------------------------------------------------------------" -ForegroundColor DarkGray
Write-Host "Incelemek icin:" -ForegroundColor Yellow
Write-Host "  Grafana    : http://localhost:3000   (panel: Stream Processing)"
Write-Host "  Jaeger     : http://localhost:16686  (Service=stream-invoker -> Find Traces)"
Write-Host "  Prometheus : http://localhost:9090   (sorgu: messages_processed_total)"
Write-Host "-------------------------------------------------------------" -ForegroundColor DarkGray
