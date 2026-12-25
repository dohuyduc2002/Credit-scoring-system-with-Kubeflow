"""One event loop per process for the async clients (the scoping agent's model and MCP).

Their connection pools stay bound to the loop that opened them, so a loop per call would hand the next
call a connection whose loop is closed.
"""

import asyncio
import threading
from collections.abc import Coroutine
from functools import cache


@cache
def _loop() -> asyncio.AbstractEventLoop:
    loop = asyncio.new_event_loop()
    threading.Thread(target=loop.run_forever, name="async-clients", daemon=True).start()
    return loop


_lock = threading.Lock()


def run(coroutine: Coroutine):
    """Run it on the shared loop and wait. The caller's context variables go with it."""
    with _lock:
        loop = _loop()
    return asyncio.run_coroutine_threadsafe(coroutine, loop).result()
