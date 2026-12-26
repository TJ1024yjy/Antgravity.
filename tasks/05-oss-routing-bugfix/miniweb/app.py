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
        # NOTE: sub-app middlewares stay isolated inside the sub-app; they
        # are applied when a request enters the sub-app, never on the parent.

    def _find_exc_handler(self, exc: Exception) -> Callable | None:
        # most-specific-first via MRO (subclass-aware matching)
        for klass in type(exc).__mro__:
            handler = self._exception_handlers.get(klass)
            if handler is not None:
                return handler
        return None

    def _convert_exception(self, request: Request, exc: Exception) -> Response:
        handler = self._find_exc_handler(exc)
        if handler is not None:
            return handler(request, exc)
        if isinstance(exc, HTTPException):
            resp = JSONResponse({"detail": exc.detail}, status_code=exc.status_code)
            for name, value in exc.headers.items():
                resp.headers.set(name, value)
            return resp
        return JSONResponse({"detail": "Internal Server Error"}, status_code=500)

    def _run_middlewares(self, request: Request, core: Callable[[Request], Response]) -> Response:
        """Onion model: middlewares registered earlier wrap later ones."""

        def call_next(idx: int, req: Request) -> Response:
            if idx >= len(self._middlewares):
                return core(req)
            mw = self._middlewares[idx]
            return mw(req, lambda r: call_next(idx + 1, r))

        return call_next(0, request)

    def _dispatch_core(self, request: Request) -> Response:
        """Innermost kernel: mount routing, route resolution, handler
        invocation and innermost exception->Response conversion."""

        # segment-boundary mount matching (multi-level nesting)
        for prefix, sub_app in self._mounts:
            if request.path == prefix or request.path.startswith(prefix + "/") or prefix == "/":
                sub_path = request.path[len(prefix):]
                if not sub_path:
                    sub_path = "/"
                sub_root = (request.root_path + prefix) if prefix != "/" else request.root_path
                sub_req = Request(
                    method=request.method,
                    path=sub_path,
                    headers=request.headers,
                    body=request.body,
                    root_path=sub_root,
                )
                # parent middlewares already wrapped us; now the sub-app
                # runs its own isolated middleware onion around its core.
                return sub_app._run_middlewares(sub_req, sub_app._dispatch_core)

        handler, params, allowed, head_fallback = self.router.resolve(
            request.method, request.path
        )
        if handler is None:
            if allowed:
                resp = JSONResponse({"detail": "Method Not Allowed"}, status_code=405)
                resp.headers.set("Allow", ", ".join(allowed))
                return resp
            return JSONResponse({"detail": "Not Found"}, status_code=404)

        request.params.update(params)

        # Innermost error conversion: handler (or result serialization)
        # exceptions become Responses HERE, so every outer middleware's
        # exit logic still runs with the final error Response. Middleware
        # try/except blocks around call_next still work for exceptions
        # raised by innerer middleware layers or... (they simply never see
        # handler exceptions, which is the desired onion contract).
        try:
            result = handler(request)
        except Exception as exc:
            return self._convert_exception(request, exc)

        try:
            if isinstance(result, Response):
                resp = result
            elif isinstance(result, (dict, list)):
                resp = JSONResponse(result)
            else:
                resp = TextResponse(str(result))
        except Exception as exc:
            return self._convert_exception(request, exc)

        if head_fallback:
            # HEAD auto-fallback: keep status/headers, drop the body
            resp.body = b""
        return resp

    def handle(
        self,
        method: str,
        path: str,
        headers: dict[str, str] | Headers | None = None,
        body: bytes = b"",
    ) -> Response:
        req = Request(method=method, path=path, headers=headers, body=body)
        try:
            return self._run_middlewares(req, self._dispatch_core)
        except Exception as exc:
            # Outermost safety net: only exceptions raised by middleware
            # code itself reach this point; handler exceptions were already
            # converted inside _dispatch_core so middleware post-processing
            # always receives a Response.
            return self._convert_exception(req, exc)
