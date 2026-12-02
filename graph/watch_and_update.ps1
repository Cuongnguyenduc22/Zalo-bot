# watch_and_update.ps1
#
# MUC DICH:
#   Tu dong chay lai iv_ban_daily.exe MOI KHI cw_board_iv_prod ghi du lieu moi
#   vao 2 file logs\mm_patterns_board.csv va logs\board_iv_ticks.csv.
#   Nho vay iv_ban_dashboard.html luon duoc lam moi, ket hop voi viec trang HTML
#   tu dong tai lai moi 30 giay (da chinh trong iv_ban_daily.go) -> gan nhu
#   "realtime" ma khong can chinh sua gi them ben production.
#
# CACH CHAY:
#   Mo PowerShell tai thu muc chua iv_ban_daily.exe (vi du: cw_board_iv_prod\graph),
#   roi chay:
#       .\watch_and_update.ps1
#
#   De dung: nhan Ctrl + C trong cua so PowerShell dang chay script nay.
#
# TUY CHINH DUONG DAN NEU CAN:
#   Sua 3 bien $LogsDir, $BoardFile, $TicksFile ben duoi cho dung vi tri that
#   tren may ban (dua theo anh ban gui, file nam trong thu muc "logs" o cap
#   tren thu muc "graph").

$LogsDir   = "..\logs"
$BoardFile = Join-Path $LogsDir "mm_patterns_board.csv"
$TicksFile = Join-Path $LogsDir "board_iv_ticks.csv"
$ExePath   = ".\iv_ban_daily.exe"
$OutDir    = "."

# Debounce: cw_board_iv_prod co the ghi file nhieu lan lien tuc trong vai giay
# (vi du ghi tung dong mot) -> doi it nhat 3 giay yen tinh roi moi chay, tranh
# chay lap lai qua nhieu lan khong can thiet.
$DebounceSeconds = 3

function Invoke-Update {
    Write-Host "[$(Get-Date -Format 'HH:mm:ss')] Phat hien du lieu moi -> dang chay iv_ban_daily.exe ..." -ForegroundColor Cyan
    & $ExePath -board $BoardFile -ticks $TicksFile -out $OutDir
    if ($LASTEXITCODE -eq 0) {
        Write-Host "[$(Get-Date -Format 'HH:mm:ss')] Da cap nhat xong. Trinh duyet mo san se tu tai lai trong <=30s." -ForegroundColor Green
    } else {
        Write-Host "[$(Get-Date -Format 'HH:mm:ss')] Loi khi chay iv_ban_daily.exe (ma loi: $LASTEXITCODE)" -ForegroundColor Red
    }
    Write-Host ""
}

if (-not (Test-Path $ExePath)) {
    Write-Host "KHONG TIM THAY $ExePath - hay chay script nay trong dung thu muc chua file .exe." -ForegroundColor Red
    exit 1
}
if (-not (Test-Path $LogsDir)) {
    Write-Host "KHONG TIM THAY thu muc log: $LogsDir - hay sua bien `$LogsDir dau file script cho dung." -ForegroundColor Red
    exit 1
}

Write-Host "Dang theo doi thay doi trong: $LogsDir" -ForegroundColor Yellow
Write-Host "  - Board: $BoardFile"
Write-Host "  - Ticks: $TicksFile"
Write-Host "Nhan Ctrl+C de dung.`n"

# Chay 1 lan ngay khi khoi dong de co du lieu hien thi ngay
Invoke-Update

$watcher = New-Object System.IO.FileSystemWatcher
$watcher.Path = (Resolve-Path $LogsDir).Path
$watcher.Filter = "*.csv"
$watcher.IncludeSubdirectories = $false
$watcher.EnableRaisingEvents = $true

$lastTrigger = Get-Date
$pending = $false

$action = {
    $script:pending = $true
}
Register-ObjectEvent -InputObject $watcher -EventName Changed -Action $action | Out-Null
Register-ObjectEvent -InputObject $watcher -EventName Created -Action $action | Out-Null

try {
    while ($true) {
        Start-Sleep -Seconds 1
        if ($pending) {
            # doi debounce: neu khong co thay doi them trong $DebounceSeconds giay thi moi chay
            Start-Sleep -Seconds $DebounceSeconds
            $pending = $false
            Invoke-Update
        }
    }
} finally {
    Unregister-Event -SourceIdentifier $watcher.Changed -ErrorAction SilentlyContinue
    $watcher.Dispose()
}
