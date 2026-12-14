$ErrorActionPreference = "Stop"

Write-Host "========================================"
Write-Host " CALANGO AGRO - SCRIPT DE DEPLOY"
Write-Host "========================================"

# Identifica a raiz do projeto
$ProjectRoot = Split-Path -Parent $PSScriptRoot
Set-Location $ProjectRoot

# Inicia a infraestrutura
Write-Host "`n[1/3] Iniciando infraestrutura Docker..."

docker compose up -d --build

if ($LASTEXITCODE -ne 0) {
    throw "Falha ao iniciar a infraestrutura Docker."
}

# Aguarda o Prefect Server
Write-Host "`n[2/3] Aguardando Prefect Server..."

$MaxAttempts = 30
$Attempt = 0
$ServerReady = $false

while ($Attempt -lt $MaxAttempts) {
    $Attempt++

    try {
        $Response = Invoke-WebRequest `
            -Uri "http://localhost:4200/api/health" `
            -TimeoutSec 3 `
            -UseBasicParsing

        if ($Response.StatusCode -eq 200) {
            $ServerReady = $true
            break
        }
    }
    catch {
        Start-Sleep -Seconds 5
    }
}

if (-not $ServerReady) {
    throw "Prefect Server não ficou disponível."
}

Write-Host "Prefect Server disponível!"

# Publica os deployments
Write-Host "`n[3/3] Publicando deployments..."

docker compose exec -T prefect-worker prefect deploy --all

if ($LASTEXITCODE -ne 0) {
    throw "Falha ao publicar os deployments."
}

Write-Host "`n========================================"
Write-Host " DEPLOY CONCLUIDO COM SUCESSO!"
Write-Host " Acesse: http://localhost:4200"
Write-Host "========================================"
