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

    def _find_exc_handler(self, exc: Exception) -> Callable | None:
        best: tuple[int, Callable] | None = None
        mro = type(exc).__mro__
        for exc_type, handler in self._exception_handlers.items():
            if isinstance(exc, exc_type):
                distance = mro.index(exc_type)
                if best is None or distance < best[0]:
                    best = (distance, handler)
        return best[1] if best is not None else None

    def _convert_exception(self, request: Request, exc: Exception) -> Response:
        handler = self._find_exc_handler(exc)
        if handler is not None:
            result = handler(request, exc)
            return result if isinstance(result, Response) else Response(str(result))
        if isinstance(exc, HTTPException):
            return JSONResponse(
                {"detail": exc.detail},
                status_code=exc.status_code,
                headers=exc.headers,
            )
        return JSONResponse({"detail": "Internal Server Error"}, status_code=500)

    def _dispatch_core(self, request: Request) -> Response:
        for prefix, sub_app in self._mounts:
            if prefix == "/":
                matched = True
                sub_path = request.path or "/"
                root_path = request.root_path
            else:
                matched = request.path == prefix or request.path.startswith(prefix + "/")
                sub_path = request.path[len(prefix):] or "/"
                root_path = request.root_path.rstrip("/") + prefix
            if matched:
                sub_req = Request(
                    method=request.method,
                    path=sub_path,
                    headers=request.headers,
                    body=request.body,
                    root_path=root_path,
                )
                return sub_app._dispatch_with_middlewares(sub_req)

        handler, params, allowed = self.router.resolve(request.method, request.path)
        if handler is None:
            if allowed:
                return JSONResponse(
                    {"detail": "Method Not Allowed"},
                    status_code=405,
                    headers={"Allow": ", ".join(allowed)},
                )
            return JSONResponse({"detail": "Not Found"}, status_code=404)

        request.params.update(params)
        result = handler(request)
        if isinstance(result, Response):
            return result
        if isinstance(result, (dict, list)):
            return JSONResponse(result)
        return TextResponse(str(result))

    def _dispatch_with_middlewares(self, request: Request) -> Response:
        def _core() -> Response:
            # The innermost dispatch converts handler/routing exceptions so that
            # every outer middleware still sees and can post-process the Response.
            try:
                return self._dispatch_core(request)
            except Exception as exc:
                return self._convert_exception(request, exc)

        def call_next(idx: int, req: Request) -> Response:
            if idx >= len(self._middlewares):
                return _core()
            mw = self._middlewares[idx]
            return mw(req, lambda r: call_next(idx + 1, r))

        try:
            return call_next(0, request)
        except Exception as exc:
            # Safety net for exceptions raised by middleware itself.
            return self._convert_exception(request, exc)

    def handle(
        self,
        method: str,
        path: str,
        headers: dict[str, str] | Headers | None = None,
        body: bytes = b"",
    ) -> Response:
        req = Request(method=method, path=path, headers=headers, body=body)
        resp = self._dispatch_with_middlewares(req)
        if req.method == "HEAD" and isinstance(resp, Response):
            resp.body = b""
        return resp
