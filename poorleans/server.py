"""Peer HTTP endpoint for multi-node forwarding -- see RemoteHandle in
handle.py for the sending side, GrainRuntime._resolve_handle for how a
node decides to forward here instead of activating locally.

No authentication: this framework assumes a trusted network (see README
non-goals). Every node in the cluster is expected to register the same
grain types.
"""
from aiohttp import web

from .errors import GrainNotFound, InvalidMethod, LostOwnership, TooManyHops
from .runtime import GrainRuntime

_STATUS_FOR_ERROR = {
    GrainNotFound: 404,
    InvalidMethod: 404,
    LostOwnership: 409,
    TooManyHops: 508,
}

_RUNTIME_KEY = web.AppKey("runtime", GrainRuntime)


def build_app(runtime: GrainRuntime) -> web.Application:
    app = web.Application()
    app[_RUNTIME_KEY] = runtime
    app.router.add_post("/invoke", _handle_invoke)
    return app


async def _handle_invoke(request: web.Request) -> web.Response:
    runtime: GrainRuntime = request.app[_RUNTIME_KEY]
    body = await request.json()
    type_name = body["type_name"]
    key = body["key"]
    method_name = body["method_name"]
    args = tuple(body.get("args", []))
    kwargs = body.get("kwargs", {})
    one_way = body.get("one_way", False)
    hop = body.get("hop", 0)

    try:
        result = await runtime._invoke_with_routing(
            type_name, key, method_name, args, kwargs, one_way, hop=hop + 1
        )
    except Exception as exc:  # noqa: BLE001 -- translated into an HTTP response, not swallowed
        status = _STATUS_FOR_ERROR.get(type(exc), 500)
        return web.json_response(
            {"error": str(exc), "error_type": type(exc).__name__}, status=status
        )

    return web.json_response({"result": result})


async def run_server(runtime: GrainRuntime, host: str = "0.0.0.0", port: int = 8080) -> web.AppRunner:
    """Starts the /invoke endpoint in the background.

    Returns the AppRunner; call `await runner.cleanup()` to stop it.
    Remember runtime.node_id must be the URL other nodes will use to
    reach this host:port (see GrainRuntime's docstring).
    """
    app = build_app(runtime)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, host, port)
    await site.start()
    return runner
