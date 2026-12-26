import os
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from miniweb import (
    Headers,
    HTTPException,
    JSONResponse,
    MiniWeb,
    Request,
    Response,
    TextResponse,
    negotiate_content_type,
    safe_join,
)
from miniweb.router import Router


class TestIssue104RoutingAndMethods(unittest.TestCase):
    def test_backtracking_static_to_param(self):
        app = MiniWeb()

        @app.route("/users/me/settings")
        def me_settings(_req):
            return {"route": "me_settings"}

        @app.route("/users/{id}/profile")
        def user_profile(req):
            return {"route": "user_profile", "id": req.params["id"]}

        r1 = app.handle("GET", "/users/me/settings")
        self.assertEqual(r1.status_code, 200)
        self.assertEqual(r1.json(), {"route": "me_settings"})

        r2 = app.handle("GET", "/users/me/profile")
        self.assertEqual(r2.status_code, 200)
        self.assertEqual(r2.json(), {"route": "user_profile", "id": "me"})

        r3 = app.handle("GET", "/users/alice/profile")
        self.assertEqual(r3.status_code, 200)
        self.assertEqual(r3.json(), {"route": "user_profile", "id": "alice"})

        r4 = app.handle("GET", "/users/me/unknown")
        self.assertEqual(r4.status_code, 404)

    def test_priority_order_independent_of_registration_order(self):
        app = MiniWeb()

        # Register lowest priority first to verify strict precedence
        @app.route("/items/{rest:*}")
        def wildcard(req):
            return {"kind": "wildcard", "rest": req.params["rest"]}

        @app.route("/items/{slug}/detail")
        def plain_param(req):
            return {"kind": "plain", "slug": req.params["slug"]}

        @app.route(r"/items/{id:\d+}/detail")
        def regex_param(req):
            return {"kind": "regex", "id": req.params["id"]}

        @app.route("/items/special/detail")
        def static_route(_req):
            return {"kind": "static"}

        self.assertEqual(app.handle("GET", "/items/special/detail").json(), {"kind": "static"})
        self.assertEqual(
            app.handle("GET", "/items/42/detail").json(), {"kind": "regex", "id": "42"}
        )
        self.assertEqual(
            app.handle("GET", "/items/abc/detail").json(), {"kind": "plain", "slug": "abc"}
        )
        self.assertEqual(
            app.handle("GET", "/items/a/b/c").json(), {"kind": "wildcard", "rest": "a/b/c"}
        )
        self.assertEqual(
            app.handle("GET", "/items").json(), {"kind": "wildcard", "rest": ""}
        )
        self.assertEqual(
            app.handle("GET", "/items/").json(), {"kind": "wildcard", "rest": ""}
        )

    def test_regex_backtracking_to_plain_and_multiple_regex(self):
        app = MiniWeb()

        @app.route(r"/items/{id:\d+}/edit")
        def edit_numeric(req):
            return {"kind": "num_edit", "id": req.params["id"]}

        @app.route(r"/items/{code:[a-z]{2}-\d+}/detail")
        def code_detail(req):
            return {"kind": "code", "code": req.params["code"]}

        @app.route("/items/{slug}/detail")
        def slug_detail(req):
            return {"kind": "slug", "slug": req.params["slug"]}

        @app.route(r"/items/{code:\d{2,4}}/range")
        def range_braces(req):
            return {"kind": "range", "code": req.params["code"]}

        @app.route(r"/times/{t:\d{2}:\d{2}}")
        def time_colon(req):
            return {"t": req.params["t"]}

        # Regex matches first segment "42", fails second segment "detail", backtracks to plain {slug}
        self.assertEqual(
            app.handle("GET", "/items/42/detail").json(), {"kind": "slug", "slug": "42"}
        )
        self.assertEqual(
            app.handle("GET", "/items/42/edit").json(), {"kind": "num_edit", "id": "42"}
        )
        self.assertEqual(
            app.handle("GET", "/items/ab-12/detail").json(), {"kind": "code", "code": "ab-12"}
        )
        self.assertEqual(
            app.handle("GET", "/items/123/range").json(), {"kind": "range", "code": "123"}
        )
        self.assertEqual(app.handle("GET", "/items/12345/range").status_code, 404)
        self.assertEqual(app.handle("GET", "/times/12:30").json(), {"t": "12:30"})
        # Trailing newline must NOT bypass fullmatch
        self.assertEqual(
            app.handle("GET", "/items/42%0A/edit").status_code, 404
        )

    def test_percent_decoding_and_encoded_slash(self):
        app = MiniWeb()

        @app.route("/users/{id}/profile")
        def profile(req):
            return {"id": req.params["id"]}

        @app.route("/files/{path:*}")
        def files(req):
            return {"path": req.params["path"]}

        r1 = app.handle("GET", "/users/alice%20smith/profile")
        self.assertEqual(r1.status_code, 200)
        self.assertEqual(r1.json(), {"id": "alice smith"})

        r2 = app.handle("GET", "/users/a%2Fb/profile")
        self.assertEqual(r2.status_code, 200)
        self.assertEqual(r2.json(), {"id": "a/b"})

        # Lowercase hex and literal '+' must not turn into space
        r3 = app.handle("GET", "/users/a%2fb+c/profile")
        self.assertEqual(r3.status_code, 200)
        self.assertEqual(r3.json(), {"id": "a/b+c"})

        r4 = app.handle("GET", "/files/dir%20one/sub/report%201.pdf")
        self.assertEqual(r4.status_code, 200)
        self.assertEqual(r4.json(), {"path": "dir one/sub/report 1.pdf"})

    def test_head_fallback_explicit_head_and_405_allow(self):
        app = MiniWeb()
        calls = []

        @app.route("/doc", methods=["GET", "POST"])
        def doc(_req):
            calls.append("get_or_post")
            resp = JSONResponse({"hello": "world"}, status_code=201)
            resp.headers.set("X-Doc", "yes")
            resp.headers.set("Content-Length", "18")
            resp.set_cookie("a", "1")
            resp.set_cookie("b", "2")
            return resp

        @app.route("/explicit", methods=["GET"])
        def explicit_get(_req):
            calls.append("explicit_get")
            return TextResponse("from-get")

        @app.route("/explicit", methods=["HEAD"])
        def explicit_head(_req):
            calls.append("explicit_head")
            return Response("ignored-body", status_code=204, headers={"X-Head": "explicit"})

        @app.route("/post-only", methods=["POST", "PUT"])
        def post_only(_req):
            return {"ok": True}

        @app.route("/only-get", methods=["GET"])
        def only_get(_req):
            return "get"

        @app.route("/{path:*}", methods=["GET", "POST"])
        def catch_all(req):
            return {"path": req.params["path"]}

        # Auto HEAD fallback preserves status and headers, empties body
        r_head = app.handle("HEAD", "/doc")
        self.assertEqual(r_head.status_code, 201)
        self.assertEqual(r_head.body, b"")
        self.assertEqual(r_head.headers.get("content-type"), "application/json")
        self.assertEqual(r_head.headers.get("x-doc"), "yes")
        self.assertEqual(r_head.headers.get("content-length"), "18")
        self.assertEqual(len(r_head.headers.get_list("set-cookie")), 2)
        self.assertEqual(calls, ["get_or_post"])

        # Explicit HEAD handler takes precedence
        r_exp = app.handle("HEAD", "/explicit")
        self.assertEqual(r_exp.status_code, 204)
        self.assertEqual(r_exp.body, b"")
        self.assertEqual(r_exp.headers.get("x-head"), "explicit")
        self.assertEqual(calls, ["get_or_post", "explicit_head"])

        # 405 Allow includes HEAD when GET is registered, sorted & comma+space joined
        r_405 = app.handle("DELETE", "/doc")
        self.assertEqual(r_405.status_code, 405)
        self.assertEqual(r_405.headers.get("Allow"), "GET, HEAD, POST")

        # 405 Allow does NOT include HEAD when GET is absent
        r_405_no_get = app.handle("HEAD", "/post-only")
        self.assertEqual(r_405_no_get.status_code, 405)
        self.assertEqual(r_405_no_get.body, b"")
        self.assertEqual(r_405_no_get.headers.get("allow"), "POST, PUT")

        # Static route with GET must return 405 on POST, not fall through to wildcard
        r_static_405 = app.handle("POST", "/only-get")
        self.assertEqual(r_static_405.status_code, 405)
        self.assertEqual(r_static_405.headers.get("allow"), "GET, HEAD")

    def test_same_specificity_different_param_names(self):
        router = Router()
        router.add_route("/users/{id}/profile", ["GET"], lambda _r: "get")
        router.add_route("/users/{user_id}/profile", ["POST"], lambda _r: "post")

        h_get, p_get, a_get = router.resolve("GET", "/users/7/profile")
        self.assertIsNotNone(h_get)
        self.assertEqual(p_get, {"id": "7"})
        self.assertEqual(a_get, ["GET", "HEAD"])

        h_post, p_post, a_post = router.resolve("POST", "/users/7/profile")
        self.assertIsNotNone(h_post)
        self.assertEqual(p_post, {"user_id": "7"})
        self.assertEqual(a_post, ["POST"])

        h_del, _, a_del = router.resolve("DELETE", "/users/7/profile")
        self.assertIsNone(h_del)
        self.assertEqual(a_del, ["GET", "HEAD", "POST"])

    def test_non_terminal_wildcard_rejected(self):
        router = Router()
        with self.assertRaises(ValueError):
            router.add_route("/files/{path:*}/download", ["GET"], lambda _r: "no")

    def test_method_case_insensitivity_and_dedup_head(self):
        app = MiniWeb()

        @app.route("/combo", methods=["get", "head", "put"])
        def combo(_req):
            return "ok"

        r = app.handle("delete", "/combo")
        self.assertEqual(r.status_code, 405)
        self.assertEqual(r.headers.get("Allow"), "GET, HEAD, PUT")


class TestIssue118MiddlewareExceptionsAndHeaders(unittest.TestCase):
    def test_headers_multi_value_case_insensitive(self):
        h = Headers([("Set-Cookie", "a=1"), ("set-cookie", "b=2"), ("X-One", "first")])
        h.add("SET-COOKIE", "c=3")
        h.add("x-one", "second")

        self.assertIn("set-cookie", h)
        self.assertIn("X-ONE", h)
        self.assertEqual(h.get("SET-COOKIE"), "a=1")
        self.assertEqual(h.get_list("Set-Cookie"), ["a=1", "b=2", "c=3"])
        self.assertEqual(h.get("missing", "def"), "def")
        self.assertEqual(h.get_list("missing"), [])
        self.assertEqual(
            h.items(),
            [
                ("Set-Cookie", "a=1"),
                ("set-cookie", "b=2"),
                ("X-One", "first"),
                ("SET-COOKIE", "c=3"),
                ("x-one", "second"),
            ],
        )

        h.set("Set-Cookie", "only=9")
        self.assertEqual(h.get_list("set-cookie"), ["only=9"])
        self.assertEqual(h.get("set-cookie"), "only=9")

        copied = h.copy()
        copied.add("Set-Cookie", "extra=1")
        self.assertEqual(h.get_list("set-cookie"), ["only=9"])
        self.assertEqual(copied.get_list("set-cookie"), ["only=9", "extra=1"])

    def test_response_multiple_set_cookies(self):
        app = MiniWeb()

        @app.route("/login")
        def login(_req):
            resp = Response("ok")
            resp.set_cookie("sid", "111", path="/", http_only=True, secure=True, same_site="Lax")
            resp.set_cookie("theme", "dark", path="/app")
            resp.set_cookie("lang", "zh")
            return resp

        resp = app.handle("GET", "/login")
        cookies = resp.headers.get_list("Set-Cookie")
        self.assertEqual(len(cookies), 3)
        self.assertEqual(cookies[0], "sid=111; Path=/; HttpOnly; Secure; SameSite=Lax")
        self.assertEqual(cookies[1], "theme=dark; Path=/app")
        self.assertEqual(cookies[2], "lang=zh; Path=/")
        sc_items = [pair for pair in resp.headers.items() if pair[0].lower() == "set-cookie"]
        self.assertEqual(len(sc_items), 3)

    def test_onion_middleware_runs_post_processing_on_handler_exceptions(self):
        app = MiniWeb()
        trace = []

        class BaseDomainError(Exception):
            pass

        class SpecificDomainError(BaseDomainError):
            pass

        class ChildDomainError(SpecificDomainError):
            pass

        @app.exception_handler(Exception)
        def handle_any(_req, _exc):
            return JSONResponse({"kind": "generic"}, status_code=500)

        @app.exception_handler(BaseDomainError)
        def handle_base(_req, _exc):
            return JSONResponse({"kind": "base"}, status_code=400)

        @app.exception_handler(SpecificDomainError)
        def handle_specific(_req, _exc):
            return JSONResponse({"kind": "specific"}, status_code=422)

        @app.use
        def mw1(req, call_next):
            trace.append("mw1-in")
            try:
                resp = call_next(req)
                resp.headers.set("X-Request-Id", "req-123")
                return resp
            finally:
                trace.append("mw1-out")

        @app.use
        def mw2(req, call_next):
            trace.append("mw2-in")
            try:
                resp = call_next(req)
                resp.headers.set("X-MW2", "done")
                return resp
            finally:
                trace.append("mw2-out")

        @app.route("/http-err")
        def http_err(_req):
            trace.append("handler-http")
            raise HTTPException(403, "forbidden", headers={"X-Err": "auth"})

        @app.route("/child-err")
        def child_err(_req):
            trace.append("handler-child")
            raise ChildDomainError("boom")

        @app.route("/unhandled-err")
        def unhandled_err(_req):
            trace.append("handler-unhandled")
            raise RuntimeError("crash")

        r1 = app.handle("GET", "/http-err")
        self.assertEqual(r1.status_code, 403)
        self.assertEqual(r1.json(), {"detail": "forbidden"})
        self.assertEqual(r1.headers.get("X-Err"), "auth")
        self.assertEqual(r1.headers.get("X-Request-Id"), "req-123")
        self.assertEqual(r1.headers.get("X-MW2"), "done")
        self.assertEqual(trace, ["mw1-in", "mw2-in", "handler-http", "mw2-out", "mw1-out"])

        trace.clear()
        r2 = app.handle("GET", "/child-err")
        self.assertEqual(r2.status_code, 422)
        self.assertEqual(r2.json(), {"kind": "specific"})
        self.assertEqual(r2.headers.get("X-Request-Id"), "req-123")
        self.assertEqual(trace, ["mw1-in", "mw2-in", "handler-child", "mw2-out", "mw1-out"])

        trace.clear()
        r3 = app.handle("GET", "/unhandled-err")
        self.assertEqual(r3.status_code, 500)
        self.assertEqual(r3.json(), {"kind": "generic"})
        self.assertEqual(r3.headers.get("X-Request-Id"), "req-123")

    def test_outer_middleware_can_catch_inner_middleware_exception_and_outer_fallback(self):
        class CustomMWError(Exception):
            pass

        # Case 1: outer middleware explicitly catches inner middleware exception
        app1 = MiniWeb()

        @app1.exception_handler(CustomMWError)
        def exc_h(_req, _exc):
            return JSONResponse({"from": "exc_handler"}, status_code=400)

        @app1.use
        def outer_catch(req, call_next):
            try:
                return call_next(req)
            except CustomMWError:
                return JSONResponse({"from": "outer_mw"}, status_code=418)

        @app1.use
        def inner_boom(_req, _call_next):
            raise CustomMWError("mw failure")

        @app1.route("/ok")
        def ok(_req):
            return "ok"

        r1 = app1.handle("GET", "/ok")
        self.assertEqual(r1.status_code, 418)
        self.assertEqual(r1.json(), {"from": "outer_mw"})

        # Case 2: middleware raises exception with no outer try/except -> outermost safety net converts it
        app2 = MiniWeb()

        @app2.exception_handler(CustomMWError)
        def exc_h2(_req, _exc):
            return JSONResponse({"from": "exc_handler2"}, status_code=409)

        @app2.use
        def mw_boom(_req, _call_next):
            raise CustomMWError("uncaught mw failure")

        @app2.route("/ok")
        def ok2(_req):
            return "ok"

        r2 = app2.handle("GET", "/ok")
        self.assertEqual(r2.status_code, 409)
        self.assertEqual(r2.json(), {"from": "exc_handler2"})

        r2_head = app2.handle("HEAD", "/ok")
        self.assertEqual(r2_head.status_code, 409)
        self.assertEqual(r2_head.body, b"")

    def test_exception_handler_failure_returns_500_without_loop(self):
        app = MiniWeb()

        @app.exception_handler(ValueError)
        def broken_handler(_req, _exc):
            raise RuntimeError("handler broke")

        @app.route("/fail")
        def fail(_req):
            raise ValueError("orig")

        r = app.handle("GET", "/fail")
        self.assertEqual(r.status_code, 500)

    def test_custom_http_exception_handler_overrides_builtin(self):
        app = MiniWeb()

        @app.exception_handler(HTTPException)
        def custom_http(_req, exc):
            return JSONResponse({"custom": exc.detail}, status_code=exc.status_code, headers=exc.headers)

        @app.route("/denied")
        def denied(_req):
            raise HTTPException(403, "no", headers={"X-Reason": "policy"})

        r = app.handle("GET", "/denied")
        self.assertEqual(r.status_code, 403)
        self.assertEqual(r.json(), {"custom": "no"})
        self.assertEqual(r.headers.get("X-Reason"), "policy")

    def test_root_route_head_and_deep_backtrack(self):
        app = MiniWeb()

        @app.route("/")
        def root(_req):
            return {"root": True}

        @app.route("/a/b/c/d")
        def deep_static(_req):
            return {"match": "static"}

        @app.route(r"/a/{x:\w+}/c/f")
        def deep_regex(req):
            return {"match": "regex", "x": req.params["x"]}

        @app.route("/a/{y}/c/e")
        def deep_plain(req):
            return {"match": "plain", "y": req.params["y"]}

        r_head = app.handle("HEAD", "/")
        self.assertEqual(r_head.status_code, 200)
        self.assertEqual(r_head.body, b"")
        self.assertEqual(r_head.headers.get("content-type"), "application/json")

        self.assertEqual(
            app.handle("GET", "/a/b/c/e").json(), {"match": "plain", "y": "b"}
        )
        self.assertEqual(
            app.handle("GET", "/a/b/c/f").json(), {"match": "regex", "x": "b"}
        )


class TestIssue127NegotiationAndMount(unittest.TestCase):
    def test_negotiation_rfc_rules(self):
        supported = ["text/html", "application/json", "text/plain"]

        self.assertEqual(negotiate_content_type(None, supported), "text/html")
        self.assertEqual(negotiate_content_type("   ", supported), "text/html")
        self.assertIsNone(negotiate_content_type("application/json", []))

        # q-value ordering & whitespace/case tolerance
        self.assertEqual(
            negotiate_content_type(
                "text/html; q=0.5, Application/JSON ;  Q = 0.9 , text/plain;q=0.7",
                supported,
            ),
            "application/json",
        )

        # q=0 explicitly rejects even when wildcard matches (regardless of header order)
        self.assertEqual(
            negotiate_content_type("text/html;q=0, */*;q=0.8", supported),
            "application/json",
        )
        self.assertEqual(
            negotiate_content_type("*/*;q=0.8, text/html;q=0", supported),
            "application/json",
        )
        self.assertEqual(
            negotiate_content_type("text/*;q=0, text/html;q=0.9, */*;q=0.1", supported),
            "text/html",
        )
        self.assertEqual(
            negotiate_content_type("text/*;q=0, */*;q=0.1", supported),
            "application/json",
        )
        self.assertIsNone(negotiate_content_type("*/*;q=0", supported))
        self.assertIsNone(negotiate_content_type("application/xml, image/png", supported))

        # Specificity tie-breaking when q-values are equal
        self.assertEqual(
            negotiate_content_type("text/*;q=0.8, application/json;q=0.8", supported),
            "application/json",
        )
        self.assertEqual(
            negotiate_content_type("*/*;q=0.8, text/plain;q=0.8", supported),
            "text/plain",
        )

        # Supported list order tie-breaking when q and specificity are equal
        self.assertEqual(
            negotiate_content_type("text/plain;q=0.8, application/json;q=0.8", supported),
            "application/json",
        )

        # Invalid q values & malformed ranges skipped cleanly
        self.assertEqual(
            negotiate_content_type("text/html;q=1.5, */json, text/plain;q=0.5", supported),
            "text/plain",
        )
        self.assertIsNone(
            negotiate_content_type("text/html;q=-0.1, text/plain;q=nan, application/json;q=inf", supported)
        )
        self.assertIsNone(negotiate_content_type("invalid, ;q=0.9", supported))

    def test_nested_mount_boundary_root_path_and_middleware_isolation(self):
        root = MiniWeb()
        api = MiniWeb()
        v1 = MiniWeb()
        sibling = MiniWeb()
        trace = []

        @root.use
        def root_mw(req, call_next):
            trace.append(f"root-in:{req.path}")
            req.state["from_root"] = "yes"
            resp = call_next(req)
            resp.headers.set("X-Root", "1")
            trace.append("root-out")
            return resp

        @api.use
        def api_mw(req, call_next):
            trace.append(f"api-in:{req.root_path}:{req.path}")
            resp = call_next(req)
            resp.headers.set("X-API", "1")
            trace.append("api-out")
            return resp

        @v1.use
        def v1_mw(req, call_next):
            trace.append(f"v1-in:{req.root_path}:{req.path}")
            resp = call_next(req)
            resp.headers.set("X-V1", "1")
            trace.append("v1-out")
            return resp

        @sibling.use
        def sibling_mw(req, call_next):
            trace.append(f"sib-in:{req.root_path}:{req.path}")
            resp = call_next(req)
            resp.headers.set("X-SIB", "1")
            trace.append("sib-out")
            return resp

        @root.route("/health")
        def root_health(_req):
            trace.append("root-health")
            return {"ok": True}

        @root.route("/apiv2/info")
        def apiv2(_req):
            trace.append("apiv2-handler")
            return {"app": "root-apiv2"}

        @api.route("/")
        def api_index(req):
            trace.append("api-index")
            return {"path": req.path, "root_path": req.root_path}

        @v1.route("/")
        def v1_index(req):
            return {"path": req.path, "root_path": req.root_path}

        @v1.route("/items/{id}")
        def v1_item(req):
            trace.append("v1-item")
            return {
                "id": req.params["id"],
                "path": req.path,
                "root_path": req.root_path,
                "from_root": req.state.get("from_root"),
            }

        @sibling.route("/ping")
        def sib_ping(req):
            trace.append("sib-ping")
            return {"root_path": req.root_path}

        api.mount("/v1/", v1)
        root.mount("/api/", api)
        root.mount("/other", sibling)

        # Nested mount request
        r1 = root.handle("GET", "/api/v1/items/42")
        self.assertEqual(r1.status_code, 200)
        self.assertEqual(
            r1.json(),
            {
                "id": "42",
                "path": "/items/42",
                "root_path": "/api/v1",
                "from_root": "yes",
            },
        )
        self.assertEqual(r1.headers.get("X-Root"), "1")
        self.assertEqual(r1.headers.get("X-API"), "1")
        self.assertEqual(r1.headers.get("X-V1"), "1")
        self.assertIsNone(r1.headers.get("X-SIB"))
        self.assertEqual(
            trace,
            [
                "root-in:/api/v1/items/42",
                "api-in:/api:/v1/items/42",
                "v1-in:/api/v1:/items/42",
                "v1-item",
                "v1-out",
                "api-out",
                "root-out",
            ],
        )

        # Exact prefix match yields "/" and clean root_path without double slashes
        trace.clear()
        r_api = root.handle("GET", "/api")
        self.assertEqual(r_api.status_code, 200)
        self.assertEqual(r_api.json(), {"path": "/", "root_path": "/api"})

        r_v1 = root.handle("GET", "/api/v1")
        self.assertEqual(r_v1.status_code, 200)
        self.assertEqual(r_v1.json(), {"path": "/", "root_path": "/api/v1"})

        # Segment boundary: /apiv2 must NOT match /api mount
        trace.clear()
        r_apiv2 = root.handle("GET", "/apiv2/info")
        self.assertEqual(r_apiv2.status_code, 200)
        self.assertEqual(r_apiv2.json(), {"app": "root-apiv2"})
        self.assertIsNone(r_apiv2.headers.get("X-API"))
        self.assertEqual(trace, ["root-in:/apiv2/info", "apiv2-handler", "root-out"])

        # Root route must NOT execute sub-app middlewares
        trace.clear()
        r_health = root.handle("GET", "/health")
        self.assertEqual(r_health.status_code, 200)
        self.assertIsNone(r_health.headers.get("X-API"))
        self.assertIsNone(r_health.headers.get("X-V1"))
        self.assertIsNone(r_health.headers.get("X-SIB"))
        self.assertEqual(trace, ["root-in:/health", "root-health", "root-out"])

        # Sibling mount must NOT execute api/v1 middlewares
        trace.clear()
        r_sib = root.handle("GET", "/other/ping")
        self.assertEqual(r_sib.status_code, 200)
        self.assertEqual(r_sib.json(), {"root_path": "/other"})
        self.assertEqual(r_sib.headers.get("X-Root"), "1")
        self.assertEqual(r_sib.headers.get("X-SIB"), "1")
        self.assertIsNone(r_sib.headers.get("X-API"))
        self.assertIsNone(r_sib.headers.get("X-V1"))

    def test_longest_mount_prefix_wins(self):
        root = MiniWeb()
        api = MiniWeb()
        v2 = MiniWeb()

        @api.route("/{path:*}")
        def api_all(req):
            return {"app": "api", "path": req.params["path"]}

        @v2.route("/status")
        def v2_status(req):
            return {"app": "v2", "root_path": req.root_path}

        root.mount("/api", api)
        root.mount("/api/v2", v2)

        self.assertEqual(
            root.handle("GET", "/api/v2/status").json(),
            {"app": "v2", "root_path": "/api/v2"},
        )
        self.assertEqual(
            root.handle("GET", "/api/v1/status").json(),
            {"app": "api", "path": "v1/status"},
        )


class TestIssue139SecurityAndStateIsolation(unittest.TestCase):
    def test_safe_join_valid_and_traversal_vectors(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            base = root / "static"
            sibling = root / "static2"
            (base / "sub").mkdir(parents=True)
            sibling.mkdir(parents=True)
            target = base / "sub" / "hello.txt"
            target.write_text("ok", encoding="utf-8")
            (base / "foo..bar.txt").write_text("dots", encoding="utf-8")
            (sibling / "secret.txt").write_text("secret", encoding="utf-8")

            self.assertEqual(safe_join(base, "sub/hello.txt"), target.resolve())
            self.assertEqual(safe_join(base, "sub/./hello.txt"), target.resolve())
            self.assertEqual(safe_join(base, "sub/hello%20world.txt"), (base / "sub" / "hello world.txt").resolve())
            self.assertEqual(safe_join(base, "foo..bar.txt"), (base / "foo..bar.txt").resolve())
            self.assertEqual(safe_join(base, "100%25.txt"), (base / "100%.txt").resolve())

            bad_paths = [
                "",
                "/",
                ".",
                "./.",
                "../static2/secret.txt",
                "sub/../../static2/secret.txt",
                "sub/../hello.txt",
                "%2e%2e/static2/secret.txt",
                "%2E%2E%2Fstatic2/secret.txt",
                "%252e%252e%252fstatic2/secret.txt",
                "%25%32%65%25%32%65/secret.txt",
                "..\\static2\\secret.txt",
                "sub\\..\\..\\static2\\secret.txt",
                "%2e%2e%5cstatic2\\secret.txt",
                "/etc/passwd",
                "%2fetc%2fpasswd",
                "\\etc\\passwd",
                "C:\\Windows\\win.ini",
                "C%3A%5CWindows%5Cwin.ini",
                "sub/hello.txt\x00.png",
                "sub/hello.txt%00.png",
                "sub/hello.txt%2500.png",
                "%2e./secret.txt",
                ".%2e/secret.txt",
                "a%2f..%2fb",
            ]
            for bad in bad_paths:
                with self.subTest(bad=bad):
                    with self.assertRaises(HTTPException) as ctx:
                        safe_join(base, bad)
                    self.assertIn(ctx.exception.status_code, (400, 403))

            # Symlink escape check (skip gracefully if OS denies symlink creation)
            link_path = base / "escape_link"
            try:
                os.symlink(sibling / "secret.txt", link_path)
            except OSError:
                pass
            else:
                with self.assertRaises(HTTPException) as ctx:
                    safe_join(base, "escape_link")
                self.assertEqual(ctx.exception.status_code, 403)

            link_dir = base / "escape_dir"
            try:
                os.symlink(sibling, link_dir, target_is_directory=True)
            except OSError:
                pass
            else:
                with self.assertRaises(HTTPException) as ctx:
                    safe_join(base, "escape_dir/nonexistent.txt")
                self.assertEqual(ctx.exception.status_code, 403)

    def test_router_wildcard_and_mount_traversal_blocked(self):
        app = MiniWeb()
        api = MiniWeb()

        @api.route("/files/{path:*}")
        def files(req):
            return {"path": req.params["path"]}

        @app.route("/admin")
        def admin(_req):
            return {"secret": True}

        app.mount("/api", api)

        self.assertEqual(
            app.handle("GET", "/api/files/a/b/c.txt").json(), {"path": "a/b/c.txt"}
        )
        self.assertEqual(
            app.handle("GET", "/api/files/foo..bar.txt").json(), {"path": "foo..bar.txt"}
        )

        for attack in [
            "/api/files/../../admin",
            "/api/files/%2e%2e/%2e%2e/admin",
            "/api/files/%2E%2E%2Fadmin",
            "/api/files/%252e%252e%252fadmin",
            "/api/files/..\\..\\admin",
            "/api/files/a%00b.txt",
            "/api/../admin",
        ]:
            with self.subTest(attack=attack):
                resp = app.handle("GET", attack)
                self.assertIn(resp.status_code, (400, 403))

    def test_request_state_and_params_isolation_direct(self):
        shared_params = {"a": "1"}
        shared_state = {"k": "v"}
        r1 = Request("GET", "/one")
        r2 = Request("GET", "/two")
        r1.state["user"] = "alice"
        r1.params["id"] = "1"
        self.assertEqual(r2.state, {})
        self.assertEqual(r2.params, {})

        r3 = Request("GET", "/three", params=shared_params, state=shared_state)
        r3.params["b"] = "2"
        r3.state["x"] = "y"
        self.assertEqual(shared_params, {"a": "1"})
        self.assertEqual(shared_state, {"k": "v"})

    def test_concurrent_request_state_isolation(self):
        app = MiniWeb()
        barrier = threading.Barrier(8)
        shared_headers = {"X-Client": "shared"}

        @app.use
        def auth_mw(req, call_next):
            user = req.path.rsplit("/", 1)[-1]
            req.state["user"] = user
            req.headers.set("X-User", user)
            return call_next(req)

        @app.route("/whoami/{name}")
        def whoami(req):
            if req.params["name"] in {f"u{i}" for i in range(8)}:
                barrier.wait(timeout=5)
            observed = req.state.get("user")
            return {
                "param": req.params["name"],
                "state_user": observed,
                "header_user": req.headers.get("X-User"),
                "state_keys": sorted(req.state.keys()),
            }

        def run_one(idx: int):
            name = f"u{idx}"
            resp = app.handle("GET", f"/whoami/{name}", headers=shared_headers)
            return name, resp

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(run_one, range(8)))

        self.assertEqual(shared_headers, {"X-Client": "shared"})
        for name, resp in results:
            self.assertEqual(resp.status_code, 200)
            self.assertEqual(
                resp.json(),
                {
                    "param": name,
                    "state_user": name,
                    "header_user": name,
                    "state_keys": ["user"],
                },
            )


if __name__ == "__main__":
    unittest.main()
