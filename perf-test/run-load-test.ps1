# Script de lancement du test de charge JMeter pour Flight System
# Prérequis : JMeter installé et accessible via 'jmeter' dans le PATH

# Chemin vers le plan de test JMeter
$JMETER_PLAN = "C:\Users\naouf\IdeaProjects\flight-system\perf-test\flight-system-load-test.jmx"

# Chemin vers le dossier de résultats
$RESULTS_DIR = "C:\Users\naouf\IdeaProjects\flight-system\perf-test\results"

# Crée le dossier de résultats s'il n'existe pas
New-Item -ItemType Directory -Force -Path $RESULTS_DIR | Out-Null

# Vérifie que le fichier JMeter existe
if (-not (Test-Path $JMETER_PLAN)) {
    Write-Error "Le plan de test JMeter n'existe pas : $JMETER_PLAN"
    exit 1
}

# Vérifie que JMeter est dans le PATH
$jmeterCmd = Get-Command jmeter -ErrorAction SilentlyContinue
if (-not $jmeterCmd) {
    Write-Warning "JMeter n'est pas trouvé dans le PATH."
    Write-Warning "Tentative de recherche dans Apache-JMeter..."
    
    # Recherche courante d'installation JMeter
    $jmeterPaths = @(
        "C:\Program Files\Apache Software Foundation\Apache-JMeter\bin\jmeter.bat",
        "C:\apache-jmeter\bin\jmeter.bat",
        "$env:LOCALAPPDATA\Apache\Apache-JMeter\bin\jmeter.bat"
    )
    
    foreach ($path in $jmeterPaths) {
        if (Test-Path $path) {
            $jmeterCmd = $path
            Write-Host "JMeter trouvé à : $path" -ForegroundColor Green
            break
        }
    }
    
    if (-not $jmeterCmd) {
        Write-Error "JMeter n'est pas installé. Téléchargez-le depuis https://jmeter.apache.org/download_jmeter.cgi"
        Write-Error "Ou installez-le via Chocolatey : choco install jmeter"
        exit 1
    }
} else {
    Write-Host "JMeter trouvé dans le PATH : $($jmeterCmd.Source)" -ForegroundColor Green
}

# Affiche le résumé du test de charge
Write-Host ""
Write-Host "==================================================" -ForegroundColor Cyan
Write-Host "  TEST DE CHARGE — Flight System" -ForegroundColor Cyan
Write-Host "==================================================" -ForegroundColor Cyan
Write-Host ""
Write-Host "Plan de test : $JMETER_PLAN" -ForegroundColor Yellow
Write-Host "Résultats    : $RESULTS_DIR" -ForegroundColor Yellow
Write-Host ""
Write-Host "Scénarios configurés :" -ForegroundColor White
Write-Host "  1. Réservations massives    : 200 threads, rampe 60s, durée 30min" -ForegroundColor White
Write-Host "  2. Lecture des réservations : 100 threads, rampe 30s, durée 30min" -ForegroundColor White
Write-Host "  3. Recherche de vols        : 150 threads, rampe 45s, durée 30min" -ForegroundColor White
Write-Host "  4. Stress test (pic)        : 500 threads, rampe 10s, durée 5min" -ForegroundColor White
Write-Host ""
Write-Host "==================================================" -ForegroundColor Cyan
Write-Host ""

# Vérifie que le gateway est accessible
Write-Host "Vérification du gateway sur localhost:7777..." -ForegroundColor Yellow
try {
    $response = Invoke-WebRequest -Uri "http://localhost:7777" -TimeoutSec 5 -ErrorAction SilentlyContinue
    Write-Host "Gateway accessible (HTTP $($response.StatusCode))" -ForegroundColor Green
} catch {
    Write-Warning "Le gateway n'est pas accessible sur localhost:7777."
    Write-Warning "Assurez-vous que l'application est démarrée avant de lancer le test."
}

# Lance le test de charge en mode non-interactif (non-GUI)
Write-Host ""
Write-Host "Lancement du test de charge..." -ForegroundColor Green
Write-Host "Le test va durer environ 30 minutes. Patientez..." -ForegroundColor Yellow
Write-Host ""

# Commande JMeter en mode non-GUI avec le plan de test
# -n : mode non-GUI (headless)
# -t : fichier de test JMX
# -l : fichier de résultats CSV
# -e : ouvre le rapport HTML après le test
# -o : dossier de sortie du rapport HTML
$REPORT_DIR = "C:\Users\naouf\IdeaProjects\flight-system\perf-test\report"
New-Item -ItemType Directory -Force -Path $REPORT_DIR | Out-Null

if ($jmeterCmd -is [System.Management.Automation.CommandInfo]) {
    # JMeter dans le PATH
    & jmeter -n -t $JMETER_PLAN -l "$RESULTS_DIR\all-results.csv" -e -o $REPORT_DIR
} else {
    # JMeter via chemin complet
    & $jmeterCmd -n -t $JMETER_PLAN -l "$RESULTS_DIR\all-results.csv" -e -o $REPORT_DIR
}

# Affiche le résultat
Write-Host ""
Write-Host "==================================================" -ForegroundColor Cyan
Write-Host "  TEST TERMINÉ" -ForegroundColor Cyan
Write-Host "==================================================" -ForegroundColor Cyan
Write-Host ""
Write-Host "Résultats CSV : $RESULTS_DIR\all-results.csv" -ForegroundColor Yellow
Write-Host "Rapport HTML  : $REPORT_DIR" -ForegroundColor Yellow
Write-Host ""
Write-Host "Ouvrez le rapport HTML dans votre navigateur :" -ForegroundColor White
Write-Host "  explorer $REPORT_DIR\index.html" -ForegroundColor Cyan
Write-Host ""
