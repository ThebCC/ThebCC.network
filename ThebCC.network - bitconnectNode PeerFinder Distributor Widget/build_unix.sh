#!/usr/bin/env bash
set -euo pipefail
python3 -m py_compile src/addnode_widget.py src/active_mesh_crawler.py src/light_headers_probe.py src/export_peers.py src/soak_check.py
if command -v pyinstaller >/dev/null 2>&1; then
    pyinstaller --noconfirm --clean --onefile --windowed --name "ThebCC-Peerfinder" src/addnode_widget.py
else
    python3 src/addnode_widget.py
fi
