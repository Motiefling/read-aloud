import asyncio
import threading

import pytest

from app.utils.storage import StorageUnavailable, storage_call


def test_returns_the_result():
    assert asyncio.run(storage_call(lambda a, b: a + b, 1, 2)) == 3


def test_propagates_errors():
    def fail():
        raise PermissionError("stale file handle")

    with pytest.raises(PermissionError):
        asyncio.run(storage_call(fail))


def test_a_hung_call_times_out_and_leaves_the_loop_free():
    release = threading.Event()

    async def scenario():
        ticks = 0

        async def ticker():
            nonlocal ticks
            while True:
                await asyncio.sleep(0.01)
                ticks += 1

        task = asyncio.create_task(ticker())
        try:
            with pytest.raises(StorageUnavailable):
                await storage_call(release.wait, timeout=0.3)
        finally:
            task.cancel()
        return ticks

    try:
        assert asyncio.run(scenario()) > 10
    finally:
        release.set()
