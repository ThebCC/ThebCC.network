param(
    [string]$OutDir = ".\dist"
)
$ErrorActionPreference = "Stop"
New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
python -W error -m py_compile .\src\light_headers_probe.py .\src\active_mesh_crawler.py .\src\poc_app.py .\src\soak_check.py
$env:PYTHONPATH = ".\src"
python -B -m unittest discover -s .\tests -v
$iconArg = @()
if (Test-Path ".\assets\bX.ico") {
    $iconArg = @("--icon", ".\assets\bX.ico")
} else {
    Write-Warning "assets\bX.ico not found; Windows EXE will use PyInstaller default icon (window still uses assets\bX.png)."
}
$addDataArg = @()
if (Test-Path ".\assets") {
    $addDataArg = @("--add-data", ".\assets;assets")
}
pyinstaller --noconfirm --onefile --windowed --name "bitconnectPython-LightNode" --paths ".\src" @iconArg @addDataArg --distpath $OutDir .\src\poc_app.py
$exe = Join-Path $OutDir "bitconnectPython-LightNode.exe"
if (Test-Path $exe) {
    Get-FileHash $exe -Algorithm SHA256 | Format-List
}
