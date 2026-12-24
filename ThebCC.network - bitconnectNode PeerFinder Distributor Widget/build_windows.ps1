$ErrorActionPreference = "Stop"
python -m py_compile src\addnode_widget.py src\active_mesh_crawler.py src\light_headers_probe.py src\export_peers.py src\soak_check.py
if (Get-Command pyinstaller -ErrorAction SilentlyContinue) {
    $iconArg = if (Test-Path "assets\bX.ico") { @("--icon", "assets\bX.ico") } else { @() }
    $assetsArg = if (Test-Path "assets") { @("--add-data", "assets;assets") } else { @() }
    pyinstaller --noconfirm --clean --onefile --windowed --name "ThebCC-Peerfinder" --paths src @iconArg @assetsArg src\addnode_widget.py
} else {
    python src\addnode_widget.py
}
