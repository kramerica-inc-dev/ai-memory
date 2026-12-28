"""with_query_once: one embedding per request, the shared client stays untouched.

Run inside the graphiti-mcp image:  python test_query_once.py
"""
import asyncio
import sys
from types import SimpleNamespace

sys.path.insert(0, '/app/mcp/src')
from mcp_search_merge import query_vector_for, with_query_once  # noqa: E402


class Fake:
    def __init__(self):
        self.calls, self.fail = 0, False

    async def create(self, input_data):
        self.calls += 1
        if self.fail:
            raise RuntimeError('down')
        return [float(len(str(input_data)))]


class Clients(SimpleNamespace):
    def model_copy(self, update):
        return Clients(**{**self.__dict__, **update})


async def main():
    e = Fake()
    shared = SimpleNamespace(embedder=e, clients=Clients(embedder=e, driver='d'))
    view = with_query_once(shared)
    for _ in range(9):
        await view.clients.embedder.create(input_data=['vraag'])
    assert await query_vector_for(view.embedder, 'vraag') is not None
    assert e.calls == 1, e.calls
    await view.clients.embedder.create(input_data=['andere vraag'])
    assert e.calls == 2, e.calls
    assert shared.embedder is e and shared.clients.embedder is e and view.clients.driver == 'd'
    await with_query_once(shared).embedder.create(input_data=['vraag'])
    assert e.calls == 3, 'nothing is remembered across requests'
    v, e.fail = with_query_once(shared), True
    try:
        await v.embedder.create(input_data=['x'])
        raise AssertionError('error swallowed')
    except RuntimeError:
        pass
    e.fail = False
    assert await v.embedder.create(input_data=['x'])


asyncio.run(main())
print('ok')
