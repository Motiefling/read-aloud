import asyncio
from concurrent.futures import ThreadPoolExecutor

STORAGE_TIMEOUT_SECONDS = 10

_pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="storage")


class StorageUnavailable(Exception):
    pass


async def storage_call(fn, *args, timeout: float = STORAGE_TIMEOUT_SECONDS):
    future = asyncio.get_running_loop().run_in_executor(_pool, fn, *args)
    try:
        return await asyncio.wait_for(future, timeout)
    except asyncio.TimeoutError:
        raise StorageUnavailable("Storage is not responding") from None
