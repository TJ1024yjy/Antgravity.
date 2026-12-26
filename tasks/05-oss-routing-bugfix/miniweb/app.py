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
        if cleaned != "/":
            cleaned = cleaned.rstrip("/")
        self._mounts.append((cleaned, sub_app))
        # Intentionally do not copy sub-app middleware into the parent.
        # Requests enter the sub-app through its own middleware chain.

    @staticmethod
    def _join_root_path(parent_root: str, prefix: str) -> str:
        return (parent_root.rstrip("/") + "/" + prefix.strip("/")).rstrip("/")

    def _find_exc_handler(self, exc: Exception) -> Callable | None:
        for exc_type in type(exc).__mro__:
            handler = self._exception_handlers.get(exc_type)
            if handler is not None:
                return handler
        return None

    @staticmethod
    def _normalize_response(result: object) -> Response:
        if isinstance(result, Response):
            return result
        if isinstance(result, (dict, list)):
            return JSONResponse(result)
        return TextResponse(str(result))

    @staticmethod
    def _apply_head_policy(request: Request, response: Response) -> Response:
        if (
            request.method == "HEAD"
            and getattr(request, "_miniweb_head_fallback", False)
        ):
            response.body = b""
        return response

    def _convert_exception(self, request: Request, exc: Exception) -> Response:
        handler = self._find_exc_handler(exc)
        try:
            if handler is not None:
                response = self._normalize_response(handler(request, exc))
            elif isinstance(exc, HTTPException):
                response = JSONResponse(
                    {"detail": exc.detail},
                    status_code=exc.status_code,
                    headers=dict(exc.headers),
                )
            else:
                response = JSONResponse(
                    {"detail": "Internal Server Error"},
                    status_code=500,
                )
        except Exception:
            response = JSONResponse(
                {"detail": "Internal Server Error"},
                status_code=500,
            )

        return self._apply_head_policy(request, response)

    def _dispatch_core(self, request: Request) -> Response:
        for prefix, sub_app in self._mounts:
            matched_prefix = prefix == "/" and request.path.startswith("/")
            if prefix != "/":
                matched_prefix = (
                    request.path == prefix
                    or request.path.startswith(prefix + "/")
                )

            if matched_prefix:
                if prefix == "/":
                    sub_path = request.path or "/"
                elif request.path == prefix:
                    sub_path = "/"
                else:
                    sub_path = request.path[len(prefix):]

                root_path = self._join_root_path(request.root_path, prefix)
                sub_request = Request(
                    method=request.method,
                    path=sub_path,
                    headers=request.headers,
                    body=request.body,
                    root_path=root_path,
                )
                return sub_app._handle_request(sub_request)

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
        request._miniweb_head_fallback = getattr(  # type: ignore[attr-defined]
            handler,
            "_miniweb_head_fallback",
            False,
        )

        try:
            result = handler(request)
        except Exception as exc:
            # Convert route-handler exceptions below outer middleware so their
            # post-call logic receives a normal Response.
            return self._convert_exception(request, exc)

        response = self._normalize_response(result)
        return self._apply_head_policy(request, response)

    def _handle_request(self, request: Request) -> Response:
        def next_middleware(index: int, current_request: Request) -> Response:
            if index >= len(self._middlewares):
                return self._dispatch_core(current_request)

            middleware = self._middlewares[index]

            def call_next(next_request: Request | None = None) -> Response:
                propagated = (
                    next_request if next_request is not None else current_request
                )
                return next_middleware(index + 1, propagated)

            result = middleware(current_request, call_next)
            return self._normalize_response(result)

        try:
            return next_middleware(0, request)
        except Exception as exc:
            # Exceptions escaping middleware (including an inner middleware
            # exception not caught by an outer one) get a final safe conversion.
            return self._convert_exception(request, exc)

    def handle(
        self,
        method: str,
        path: str,
        headers: dict[str, str] | Headers | None = None,
        body: bytes = b"",
    ) -> Response:
        request = Request(method=method, path=path, headers=headers, body=body)
        return self._handle_request(request)
