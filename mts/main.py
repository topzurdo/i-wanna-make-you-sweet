import threading

from mts.api import build_app
from mts.core import config, call_manager, bitrix_client, bitrix_poller, run_asyncio_server

app = build_app(call_manager, config, bitrix_client)

_started = False
_lock = threading.Lock()


def start_background_services():
    global _started
    with _lock:
        if _started:
            return
        _started = True
        thread = threading.Thread(target=run_asyncio_server, daemon=True)
        thread.start()


@app.on_event("startup")
async def _startup():
    start_background_services()
