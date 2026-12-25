from __future__ import annotations

from typing import Callable

from miniweb.exceptions import HTTPException
from miniweb.headers import Headers
from miniweb.request import Request
from miniweb.response import JSONResponse, Response, TextResponse
from miniweb.router import Router


class MiniWeb:
    def __init__(self):
        self.router = Router()
        self._middlewares: list[Callable] = []
        self._exception_handlers: dict[type[Exception], Callable] = {}
        self._mounts: list[tuple[str, "MiniWeb"]] = []

    def route(self, path: str, methods: list[str] | None = None):
        allowed = methods or ["GET"]

        def decorator(fn: Callable):
            self.router.add_route(path, allowed, fn)
            return fn

        return decorator

    def use(self, middleware: Callable):
        self._middlewares.append(middleware)
        return middleware

    def exception_handler(self, exc_type: type[Exception]):
        def decorator(fn: Callable):
            self._exception_handlers[exc_type] = fn
            return fn

        return decorator

    def mount(self, prefix: str, sub_app: "MiniWeb") -> None:
        cleaned = "/" + prefix.strip("/")
        self._mounts.append((cleaned, sub_app))
        # Bug: leaks sub-app middlewares onto parent app!
        self._middlewares.extend(sub_app._middlewares)

    def _find_exc_handler(self, exc: Exception) -> Callable | None:
        return self._exception_handlers.get(type(exc))

    def _dispatch_core(self, request: Request) -> Response:
        # Bug: naive startswith mount match (/api matches /apiv2!) and broken root_path
        for prefix, sub_app in self._mounts:
            if request.path.startswith(prefix):
                sub_path = request.path[len(prefix):] or "/"
                sub_req = Request(
                    method=request.method,
                    path=sub_path,
                    headers=request.headers,
                    body=request.body,
                    root_path=prefix,
                )
                return sub_app._dispatch_core(sub_req)

        handler, params, allowed = self.router.resolve(request.method, request.path)
        if handler is None:
            if allowed:
                return JSONResponse({"detail": "Method Not Allowed"}, status_code=405)
            return JSONResponse({"detail": "Not Found"}, status_code=404)

        request.params.update(params)
        result = handler(request)
        if isinstance(result, Response):
            return result
        if isinstance(result, (dict, list)):
            return JSONResponse(result)
        return TextResponse(str(result))

    def handle(
        self,
        method: str,
        path: str,
        headers: dict[str, str] | Headers | None = None,
        body: bytes = b"",
    ) -> Response:
        req = Request(method=method, path=path, headers=headers, body=body)

        def call_next(idx: int):
            if idx >= len(self._middlewares):
                return self._dispatch_core(req)
            mw = self._middlewares[idx]
            return mw(req, lambda r: call_next(idx + 1))

        # Bug: catching exceptions outside all middlewares skips outer middleware post-processing!
        try:
            return call_next(0)
        except Exception as exc:
            h = self._find_exc_handler(exc)
            if h is not None:
                return h(req, exc)
            if isinstance(exc, HTTPException):
                return JSONResponse({"detail": exc.detail}, status_code=exc.status_code)
            return JSONResponse({"detail": "Internal Server Error"}, status_code=500)
