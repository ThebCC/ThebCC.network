# Embedding Contract (In-Process Python)

Downstream games and apps (such as `HASHLINE`) should embed `ActiveMeshWatcher` through `ReadOnlyTelemetryFacade` rather than scraping Tkinter widgets or touching internal sockets or locks.

## Guarantees
* **Zero buttons / zero UI coupling:** `light_headers_probe.py` and `active_mesh_crawler.py` have no `tkinter` imports.
* **RAM-only & zero-RPC:** No disk writes, no `.conf` / `wallet.dat` / `peers.dat` access, no listening ports.
* **Single source of truth:** `RELEASE_VERSION`, `USER_AGENT`, and `SCHEMA_VERSION` live in `light_headers_probe.py`.

## Consumer Check
```python
import active_mesh_crawler as mesh

watcher = mesh.ActiveMeshWatcher(poll_interval=20.0)
facade = mesh.ReadOnlyTelemetryFacade(watcher)
watcher.start()
try:
    ready = facade.is_chain_ready("bcc", min_samples=1)
    payload = facade.as_dict()
finally:
    watcher.stop()
```
