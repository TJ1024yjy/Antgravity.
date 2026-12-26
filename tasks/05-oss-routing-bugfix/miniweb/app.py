from __future__ import annotations

from typing import Callable

from miniweb.exceptions import HTTPException
from miniweb.headers import Headers
from miniweb.request import Request
from miniweb.response import JSONResponse, Response, TextResponse
from miniweb.router import Router
from miniweb.security import validate_request_path


class MiniWeb:
    def __init__(self):
        self.router = Router()
        self._middlewares: list[Callable] = []
        self._exception_handlers: dict[type[Exception], Callable] = {}
        self._mounts: list[tuple[str, "MiniWeb"]] = []

    def route(self, path: str, methods: list[str] | None = None):
        allowed = list(methods) if methods is not None else ["GET"]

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
        stripped = prefix.strip("/")
        cleaned = "/" + stripped if stripped else "/"
        self._mounts.append((cleaned, sub_app))

    @staticmethod
    def _coerce_response(result: object) -> Response:
        if isinstance(result, Response):
            return result
        if isinstance(result, (dict, list)):
            return JSONResponse(result)
        return TextResponse(str(result))

    def _find_exc_handler(self, exc: Exception) -> Callable | None:
        for cls in type(exc).__mro__:
            if cls in self._exception_handlers:
                return self._exception_handlers[cls]
        return None

    @classmethod
    def _convert_exception(
        cls,
        request: Request,
        exc: Exception,
        exc_apps: tuple["MiniWeb", ...],
    ) -> Response:
        for mro_cls in type(exc).__mro__:
            for app_ctx in exc_apps:
                if mro_cls in app_ctx._exception_handlers:
                    res = app_ctx._exception_handlers[mro_cls](request, exc)
                    return cls._coerce_response(res)
            if mro_cls is HTTPException and isinstance(exc, HTTPException):
                return JSONResponse(
                    {"detail": exc.detail},
                    status_code=exc.status_code,
                    headers=exc.headers,
                )
        return JSONResponse({"detail": "Internal Server Error"}, status_code=500)

    def _run_onion(
        self,
        request: Request,
        exc_apps: tuple["MiniWeb", ...],
        active_context: list[tuple[Request, tuple["MiniWeb", ...]]],
    ) -> Response:
        active_context[0] = (request, exc_apps)

        def call_next(idx: int, current_req: Request) -> Response:
            active_context[0] = (current_req, exc_apps)
            if idx >= len(self._middlewares):
                try:
                    return self._dispatch_core(current_req, exc_apps, active_context)
                except Exception as exc:
                    active_req, active_apps = active_context[0]
                    return self._convert_exception(active_req, exc, active_apps)
            mw = self._middlewares[idx]
            return mw(current_req, lambda r: call_next(idx + 1, r))

        return call_next(0, request)

    def _dispatch_core(
        self,
        request: Request,
        exc_apps: tuple["MiniWeb", ...],
        active_context: list[tuple[Request, tuple["MiniWeb", ...]]],
    ) -> Response:
        validate_request_path(request.path)

        non_root_mounts = sorted(
            [(p, app) for p, app in self._mounts if p != "/"],
            key=lambda item: len(item[0]),
            reverse=True,
        )
        for prefix, sub_app in non_root_mounts:
            if request.path == prefix or request.path.startswith(prefix + "/"):
                sub_path = request.path[len(prefix):] or "/"
                new_root = request.root_path.rstrip("/") + prefix
                sub_req = Request(
                    method=request.method,
                    path=sub_path,
                    headers=request.headers,
                    body=request.body,
                    state=request.state,
                    root_path=new_root,
                )
                return sub_app._run_onion(sub_req, (sub_app, *exc_apps), active_context)

        handler, params, allowed = self.router.resolve(request.method, request.path)
        if handler is None:
            if not allowed:
                for prefix, sub_app in self._mounts:
                    if prefix == "/":
                        sub_req = Request(
                            method=request.method,
                            path=request.path or "/",
                            headers=request.headers,
                            body=request.body,
                            state=request.state,
                            root_path=request.root_path,
                        )
                        return sub_app._run_onion(sub_req, (sub_app, *exc_apps), active_context)
                return JSONResponse({"detail": "Not Found"}, status_code=404)
            return JSONResponse(
                {"detail": "Method Not Allowed"},
                status_code=405,
                headers={"Allow": ", ".join(allowed)},
            )

        request.params.update(params)
        resp = self._coerce_response(handler(request))
        if request.method == "HEAD":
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
        initial_apps = (self,)
        active_context: list[tuple[Request, tuple["MiniWeb", ...]]] = [(req, initial_apps)]

        try:
            return self._run_onion(req, initial_apps, active_context)
        except Exception as exc:
            active_req, active_apps = active_context[0]
            return self._convert_exception(active_req, exc, active_apps)
