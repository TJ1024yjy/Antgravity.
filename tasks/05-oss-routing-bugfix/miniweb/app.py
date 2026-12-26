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
        # Sub-app middlewares stay isolated inside the sub-app.

    def _find_exc_handler(self, exc: Exception) -> Callable | None:
        # Most-specific class wins: walk the exception MRO.
        for cls in type(exc).__mro__:
            if cls in self._exception_handlers:
                return self._exception_handlers[cls]
        return None

    def _convert_exception(
        self,
        request: Request,
        exc: Exception,
        fallback: Callable[[Request, Exception], Response] | None = None,
    ) -> Response:
        h = self._find_exc_handler(exc)
        if h is not None:
            result = h(request, exc)
            return self._coerce_response(result)
        if fallback is not None:
            return fallback(request, exc)
        if isinstance(exc, HTTPException):
            resp = JSONResponse({"detail": exc.detail}, status_code=exc.status_code)
            for k, v in (exc.headers or {}).items():
                resp.headers.set(k, v)
            return resp
        return JSONResponse({"detail": "Internal Server Error"}, status_code=500)

    @staticmethod
    def _coerce_response(result) -> Response:
        if isinstance(result, Response):
            return result
        if isinstance(result, (dict, list)):
            return JSONResponse(result)
        return TextResponse(str(result))

    def _dispatch_core(
        self,
        request: Request,
        fallback: Callable[[Request, Exception], Response] | None = None,
    ) -> Response:
        # Nested mounts with strict segment-boundary prefix matching.
        for prefix, sub_app in self._mounts:
            if request.path == prefix or request.path.startswith(prefix + "/"):
                sub_path = request.path[len(prefix):] or "/"
                sub_req = Request(
                    method=request.method,
                    path=sub_path,
                    headers=request.headers,
                    body=request.body,
                    state=request.state,
                    root_path=request.root_path + prefix,
                )

                def parent_fallback(req: Request, exc: Exception) -> Response:
                    return self._convert_exception(req, exc, fallback)

                return sub_app._run_with_middlewares(sub_req, parent_fallback)

        try:
            handler, params, allowed = self.router.resolve(request.method, request.path)
            if handler is None:
                if allowed:
                    allow_set = set(allowed)
                    if "GET" in allow_set:
                        allow_set.add("HEAD")
                    resp = JSONResponse({"detail": "Method Not Allowed"}, status_code=405)
                    resp.headers.set("Allow", ", ".join(sorted(allow_set)))
                    return resp
                return JSONResponse({"detail": "Not Found"}, status_code=404)

            request.params.update(params)
            result = handler(request)
            resp = self._coerce_response(result)
            if request.method == "HEAD" and "HEAD" not in allowed:
                # Implicit HEAD via GET: keep status/headers, empty body.
                resp.body = b""
            return resp
        except Exception as exc:
            # Innermost conversion: middlewares always receive a Response.
            return self._convert_exception(request, exc, fallback)

    def _run_with_middlewares(
        self,
        req: Request,
        fallback: Callable[[Request, Exception], Response] | None = None,
    ) -> Response:
        def call_next(idx: int):
            if idx >= len(self._middlewares):
                return self._dispatch_core(req, fallback)
            mw = self._middlewares[idx]
            return mw(req, lambda r: call_next(idx + 1))

        return call_next(0)

    def handle(
        self,
        method: str,
        path: str,
        headers: dict[str, str] | Headers | None = None,
        body: bytes = b"",
    ) -> Response:
        req = Request(method=method, path=path, headers=headers, body=body)
        try:
            return self._run_with_middlewares(req)
        except Exception as exc:
            # Outermost safety net for exceptions raised by middlewares themselves.
            return self._convert_exception(req, exc)