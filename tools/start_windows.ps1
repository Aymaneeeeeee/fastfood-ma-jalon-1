$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $projectRoot

try {
    foreach ($relative in @('dashboard.py', 'web\index.html', 'web\app.js', 'web\pipeline.js', 'web\style.css', 'restaurants.json', 'livraison\orders_history.jsonl')) {
        if (-not (Test-Path -LiteralPath (Join-Path $projectRoot $relative))) {
            throw "Fichier manquant : $relative. Copiez et extrayez le dossier complet du projet."
        }
    }
    Write-Host '[1/3] Verification de Python...'
    $runtimeDir = Join-Path $env:LOCALAPPDATA 'FastFood-ma\Python313'
    $pythonExe = $null
    foreach ($candidate in @((Join-Path $runtimeDir 'python.exe'), 'python.exe', 'py.exe')) {
        if (-not (Get-Command $candidate -ErrorAction SilentlyContinue)) { continue }
        $probeArgs = @('-c', 'import sys; print(sys.executable) if sys.version_info >= (3,10) else sys.exit(1)')
        if ($candidate -eq 'py.exe') { $probeArgs = @('-3') + $probeArgs }
        try { $result = & $candidate @probeArgs 2>$null } catch { continue }
        if ($LASTEXITCODE -eq 0 -and $result -and (Test-Path -LiteralPath ([string]$result))) {
            $pythonExe = [string]$result
            break
        }
    }
    if (-not $pythonExe) {
        Write-Host 'Installation automatique de Python pour votre compte Windows (Internet requis)...'
        [Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12
        $suffix = if ([Environment]::Is64BitOperatingSystem) { '-amd64' } else { '' }
        $installer = Join-Path ([IO.Path]::GetTempPath()) ('fastfood-python-' + [guid]::NewGuid().ToString() + '.exe')
        try {
            Invoke-WebRequest -UseBasicParsing -Uri "https://www.python.org/ftp/python/3.13.11/python-3.13.11$suffix.exe" -OutFile $installer
            $signature = Get-AuthenticodeSignature -FilePath $installer
            if ($signature.Status -ne 'Valid' -or $signature.SignerCertificate.Subject -notmatch 'Python Software Foundation') {
                throw 'La signature officielle du programme Python ne peut pas etre verifiee.'
            }
            $installArgs = '/quiet InstallAllUsers=0 Include_launcher=0 Include_test=0 Include_doc=0 Include_pip=1 PrependPath=0 TargetDir="' + $runtimeDir + '"'
            $installProcess = Start-Process -FilePath $installer -ArgumentList $installArgs -WindowStyle Hidden -Wait -PassThru
            if ($installProcess.ExitCode -notin @(0, 3010)) {
                throw "Installation Python echouee (code $($installProcess.ExitCode))."
            }
        } finally {
            if (Test-Path -LiteralPath $installer) { Remove-Item -LiteralPath $installer -Force }
        }
        $pythonExe = Join-Path $runtimeDir 'python.exe'
        if (-not (Test-Path -LiteralPath $pythonExe)) { throw 'Python reste introuvable apres installation.' }
    }
    Write-Host '[2/3] Prerequis disponibles : le dashboard utilise uniquement Python standard.'
    Write-Host '[3/3] Ouverture de FastFood.ma dans votre navigateur...'
    Write-Host 'Gardez cette fenetre ouverte. Fermez-la pour arreter le serveur.'
    & $pythonExe (Join-Path $PSScriptRoot 'start_dashboard.py')
    if ($LASTEXITCODE -ne 0) { throw "Le serveur a quitte avec le code $LASTEXITCODE." }
} catch {
    Write-Host $_.Exception.Message -ForegroundColor Red
    exit 1
}
