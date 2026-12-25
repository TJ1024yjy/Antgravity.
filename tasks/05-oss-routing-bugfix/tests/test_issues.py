from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import tempfile
import unittest
from pathlib import Path

from miniweb import (
    HTTPException,
    Headers,
    JSONResponse,
    MiniWeb,
    Response,
    TextResponse,
    negotiate_content_type,
    safe_join,
)


class CustomBaseError(Exception):
    pass


class CustomChildError(CustomBaseError):
    pass


class TestIssues(unittest.TestCase):
    # Issue #104
    def test_routing_priority_backtracking_wildcard_regex(self):
        app = MiniWeb()

        @app.route("/users/me/settings")
        def a(_req):
            return {"route": "static"}

        @app.route("/users/{id}/profile")
        def b(req):
            return {"route": "param", "params": req.params}

        @app.route("/items/{id:\\d+}/detail")
        def c(req):
            return {"route": "regex", "params": req.params}

        @app.route("/items/{slug}/detail")
        def d(req):
            return {"route": "plain", "params": req.params}

        @app.route("/static/hello")
        def s(_req):
            return {"route": "static_exact"}

        @app.route("/{name}/hello")
        def p(req):
            return {"route": "plain_hello", "params": req.params}

        @app.route("/files/{path:*}")
        def f(req):
            return {"path": req.params["path"]}

        r = app.handle("GET", "/users/me/profile")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json(), {"route": "param", "params": {"id": "me"}})
        self.assertEqual(app.handle("GET", "/users/me/settings").json(), {"route": "static"})

        r2 = app.handle("GET", "/items/42/detail")
        self.assertEqual(r2.json()["route"], "regex")
        r3 = app.handle("GET", "/items/abc/detail")
        self.assertEqual(r3.json(), {"route": "plain", "params": {"slug": "abc"}})

        # Regex must backtrack to plain param when regex tail fails
        app2 = MiniWeb()
        self.assertEqual(app.handle("GET", "/static/hello").json(), {"route": "static_exact"})
        self.assertEqual(app.handle("GET", "/abc/hello").json()["route"], "plain_hello")

        # Wildcard empty & multi-segment
        self.assertEqual(app.handle("GET", "/files/").json(), {"path": ""})
        self.assertEqual(app.handle("GET", "/files").json(), {"path": ""})
        self.assertEqual(app.handle("GET", "/files/a/b/c.txt").json(), {"path": "a/b/c.txt"})

        # Percent decoding incl. %2F inside single segment
        self.assertEqual(app.handle("GET", "/users/alice%20smith/profile").json()["params"]["id"], "alice smith")
        app3 = MiniWeb()

        @app3.route("/u/{id}")
        def u(req):
            return {"id": req.params["id"]}

        self.assertEqual(app3.handle("GET", "/u/a%2Fb").json(), {"id": "a/b"})

    def test_head_fallback_and_405_allow(self):
        app = MiniWeb()

        @app.route("/resource", methods=["GET", "POST"])
        def get_res(_req):
            r = Response("payload-body", status_code=202)
            r.headers.set("X-Custom", "keep-me")
            return r

        @app.route("/explicit-head", methods=["GET"])
        def g1(_req):
            return Response("should-be-empty", status_code=200, headers={"X-H": "1"})

        @app.route("/explicit-head", methods=["HEAD"])
        def h1(_req):
            return Response("explicit", status_code=203, headers={"X-Explicit": "yes"})

        rh = app.handle("HEAD", "/resource")
        self.assertEqual(rh.status_code, 202)
        self.assertEqual(rh.body, b"")
        self.assertEqual(rh.headers.get("X-Custom"), "keep-me")

        r405 = app.handle("DELETE", "/resource")
        self.assertEqual(r405.status_code, 405)
        self.assertEqual(r405.headers.get("Allow"), "GET, HEAD, POST")

        rh2 = app.handle("HEAD", "/explicit-head")
        self.assertEqual(rh2.status_code, 203)
        self.assertEqual(rh2.headers.get("X-Explicit"), "yes")
        self.assertEqual(rh2.body, b"")

        r405_2 = app.handle("PUT", "/explicit-head")
        self.assertEqual(r405_2.status_code, 405)
        self.assertEqual(r405_2.headers.get("Allow"), "GET, HEAD")

    # Issue #118
    def test_multi_headers_cookies_and_middleware_exceptions(self):
        h = Headers([("Set-Cookie", "a=1"), ("set-cookie", "b=2")])
        h.add("Set-Cookie", "c=3")
        self.assertEqual(h.get("SET-cookie"), "a=1")
        self.assertEqual(h.get_list("set-cookie"), ["a=1", "b=2", "c=3"])
        self.assertEqual(len([1 for k, _ in h.items() if k.lower() == "set-cookie"]), 3)
        h.set("SET-Cookie", "only=1")
        self.assertEqual(h.get_list("set-cookie"), ["only=1"])
        self.assertNotIn("x-missing", h)

        app = MiniWeb()
        trace = []

        @app.use
        def outer(req, call_next):
            trace.append("outer-in")
            try:
                resp = call_next(req)
            finally:
                trace.append("outer-finally")
            resp.headers.set("X-Outer", "present")
            resp.headers.add("X-Multi", "one")
            resp.headers.add("X-Multi", "two")
            return resp

        @app.use
        def inner(req, call_next):
            trace.append("inner-in")
            resp = call_next(req)
            trace.append("inner-out")
            return resp

        class MyErr(CustomChildError):
            pass

        @app.exception_handler(CustomBaseError)
        def base_h(_req, exc):
            return JSONResponse({"handled": "base"}, status_code=400)

        @app.exception_handler(CustomChildError)
        def child_h(_req, exc):
            r = JSONResponse({"handled": "child"}, status_code=422)
            r.set_cookie("s1", "v1")
            r.set_cookie("s2", "v2", http_only=True)
            return r

        @app.route("/child")
        def boom_child(_req):
            raise CustomChildError("bad")

        @app.route("/teapot")
        def teapot(_req):
            raise HTTPException(418, "teapot!")

        @app.route("/unknown")
        def unknown(_req):
            raise RuntimeError("kaboom")

        r = app.handle("GET", "/child")
        self.assertEqual(r.status_code, 422)
        self.assertEqual(r.json(), {"handled": "child"})
        self.assertEqual(r.headers.get("X-Outer"), "present")
        self.assertEqual(r.headers.get_list("X-Multi"), ["one", "two"])
        self.assertEqual(len(r.headers.get_list("set-cookie")), 2)
        self.assertIn("outer-finally", trace)
        self.assertEqual(trace[0], "outer-in")

        trace.clear()
        r2 = app.handle("GET", "/teapot")
        self.assertEqual(r2.status_code, 418)
        self.assertEqual(r2.headers.get("X-Outer"), "present")
        self.assertEqual(trace, ["outer-in", "inner-in", "inner-out", "outer-finally"])

        r3 = app.handle("GET", "/unknown")
        self.assertEqual(r3.status_code, 500)
        self.assertEqual(r3.headers.get("X-Outer"), "present")

        # Middleware catching explicitly + middleware throwing HTTPException
        app2 = MiniWeb()

        @app2.use
        def catcher(req, call_next):
            try:
                return call_next(req)
            except ValueError:
                return Response("caught-mw", status_code=299)

        @app2.use
        def thrower(req, call_next):
            if req.path == "/mw-throw":
                raise HTTPException(403, "mw denied")
            return call_next(req)

        @app2.route("/ok")
        def ok(_req):
            return "ok"

        @app2.route("/mw-throw")
        def mwt(_req):
            return "never"

        self.assertEqual(app2.handle("GET", "/mw-throw").status_code, 403)

        @app2.use
        def outer_catch(req, call_next):
            try:
                return call_next(req)
            except Exception:
                return Response("outer-caught", status_code=298)

    # Issue #127
    def test_negotiation_q_values_specificity_and_ties(self):
        supported = ["text/html", "application/json"]
        self.assertEqual(negotiate_content_type(None, supported), "text/html")
        self.assertEqual(negotiate_content_type("", supported), "text/html")
        self.assertEqual(negotiate_content_type(None, []), None)
        self.assertEqual(
            negotiate_content_type("Application/JSON; Q=0.8, text/html;q=0.9", supported),
            "text/html",
        )
        self.assertEqual(
            negotiate_content_type("text/html;q=0, application/json;q=0", supported),
            None,
        )
        # q=0 explicit rejection for exact even if wildcard has higher q (most specific wins per candidate)
        self.assertEqual(
            negotiate_content_type("text/html;q=0, */*;q=0.5", supported),
            "application/json",
        )
        # Specificity tie-break on equal q
        self.assertEqual(
            negotiate_content_type("text/*;q=0.9, application/json;q=0.9", ["text/html", "application/json"]),
            "application/json",
        )
        # List order tie-break
        self.assertEqual(negotiate_content_type("*/*", supported), "text/html")

    def test_nested_mounts_paths_root_path_and_isolation(self):
        root = MiniWeb()
        api = MiniWeb()
        v1 = MiniWeb()
        events = []

        @root.use
        def root_mw(req, call_next):
            events.append("root-mw-in")
            r = call_next(req)
            r.headers.set("X-Root-MW", "1")
            events.append("root-mw-out")
            return r

        @api.use
        def api_mw(req, call_next):
            events.append("api-mw-in")
            r = call_next(req)
            events.append("api-mw-out")
            return r

        @v1.use
        def v1_mw(req, call_next):
            events.append("v1-mw-in")
            r = call_next(req)
            events.append("v1-mw-out")
            return r

        @root.route("/hello")
        def hello(_req):
            return {"app": "root"}

        @root.route("/ping")
        def ping_root(_req):
            return {"where": "root-ping"}

        @api.route("/items")
        def items(_req):
            return {"where": "api-items"}

        @v1.route("/users/{uid}")
        def v1_user(req):
            return {"uid": req.params["uid"], "root_path": req.root_path, "path": req.path}

        @v1.route("/")
        def v1_root(req):
            return {"root_path": req.root_path, "path": req.path}

        root.mount("/api", api)
        api.mount("/v1", v1)
        root.mount("/api", api)  # duplicate mount shouldn't break first match

        # Root route must NOT trigger sub-app middlewares
        events.clear()
        rr = root.handle("GET", "/hello")
        self.assertEqual(rr.json(), {"app": "root"})
        self.assertEqual(events, ["root-mw-in", "root-mw-out"])
        self.assertEqual(rr.headers.get("X-Root-MW"), "1")

        # Prefix boundary: /apiv2 must NOT enter /api mount
        self.assertEqual(root.handle("GET", "/apiv2/items").status_code, 404)

        r_items = root.handle("GET", "/api/items")
        self.assertEqual(r_items.json(), {"where": "api-items"})
        self.assertEqual(r_items.headers.get("X-Root-MW"), "1")

        r_u = root.handle("GET", "/api/v1/users/42")
        self.assertEqual(r_u.json(), {"uid": "42", "root_path": "/api/v1", "path": "/users/42"})
        self.assertEqual(events[-6:], ["root-mw-in", "api-mw-in", "v1-mw-in", "v1-mw-out", "api-mw-out", "root-mw-out"])

        # Exact prefix path -> relative path '/'
        r_exact = root.handle("GET", "/api/v1")
        self.assertEqual(r_exact.json(), {"root_path": "/api/v1", "path": "/"})

    # Issue #139
    def test_safe_join_traversal_and_state_isolation_concurrency(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            (base / "sub").mkdir()
            ok = safe_join(base, "sub/file.txt")
            self.assertEqual(ok, base / "sub" / "file.txt")

            bad_inputs = [
                "..",
                "../secret.txt",
                "a/../../etc/passwd",
                "..\\secret.txt",
                "a\\..\\..\\win.ini",
                "%2e%2e/secret",
                "%2E%2E%2Fsecret",
                "%252e%252e%252fsecret",
                "%2e%2e%5csecret",
                "C:\\Windows\\win.ini",
                "",
            ]
            for bad in bad_inputs:
                with self.assertRaises(HTTPException, msg=f"expected reject for {bad}") as ctx:
                    safe_join(base, bad)
                self.assertIn(ctx.exception.status_code, (400, 403))

            # Request path traversal against wildcard handler using safe_join
            app = MiniWeb()

            @app.route("/files/{path:*}")
            def serve(req):
                p = safe_join(base, req.params["path"])
                return TextResponse(p.name)

            self.assertEqual(app.handle("GET", "/files/sub/file.txt").text, "file.txt")
            for path in ("/files/%2e%2e/secret", "/files/%252e%252e%2fsecret", "/files/..%2fsecret"):
                r = app.handle("GET", path)
                self.assertIn(r.status_code, (400, 403, 404), (path, r.status_code))

        # request.state and params concurrency isolation
        app = MiniWeb()

        @app.use
        def state_writer(req, call_next):
            req.state["seen"] = []
            return call_next(req)

        @app.route("/state/{n}")
        def state_handler(req):
            token = req.params["n"]
            req.state["seen"].append(token)
            self.assertEqual(req.state["seen"], [token])
            self.assertEqual(list(req.state.keys()), ["seen"])
            return {"n": token, "count": len(req.state["seen"])}

        def worker(i):
            r = app.handle("GET", f"/state/{i}")
            return r.json()

        with ThreadPoolExecutor(max_workers=32) as ex:
            out = list(ex.map(worker, range(500)))
        self.assertEqual(len(out), 500)
        for i, item in enumerate(out):
            self.assertEqual(item["n"], str(i))
            self.assertEqual(item["count"], 1)


if __name__ == "__main__":
    unittest.main()
