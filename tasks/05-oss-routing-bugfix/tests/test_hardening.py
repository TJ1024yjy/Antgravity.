import os
import tempfile
import threading
import unittest
from pathlib import Path

from miniweb import (
    HTTPException,
    Headers,
    JSONResponse,
    MiniWeb,
    Request,
    Response,
    negotiate_content_type,
    safe_join,
)


class TestRoutingAndMethods(unittest.TestCase):
    def test_backtracking_static_to_param(self):
        app = MiniWeb()

        @app.route("/users/me/settings")
        def settings(_):
            return {"route": "settings"}

        @app.route("/users/{id}/profile")
        def profile(req):
            return {"route": "profile", "id": req.params["id"]}

        r = app.handle("GET", "/users/me/profile")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json(), {"route": "profile", "id": "me"})

    def test_regex_over_plain_param(self):
        app = MiniWeb()

        @app.route(r"/items/{id:\d+}/detail")
        def numeric(req):
            return {"kind": "num", "id": req.params["id"]}

        @app.route("/items/{slug}/detail")
        def slug(req):
            return {"kind": "slug", "slug": req.params["slug"]}

        self.assertEqual(app.handle("GET", "/items/42/detail").json(), {"kind": "num", "id": "42"})
        self.assertEqual(app.handle("GET", "/items/abc/detail").json(), {"kind": "slug", "slug": "abc"})

    def test_static_over_regex_over_param_over_wildcard(self):
        app = MiniWeb()

        @app.route("/x/{rest:*}")
        def wild(req):
            return {"kind": "wild", "rest": req.params["rest"]}

        @app.route("/x/{slug}")
        def plain(req):
            return {"kind": "plain", "slug": req.params["slug"]}

        @app.route(r"/x/{num:\d+}")
        def regex(req):
            return {"kind": "regex", "num": req.params["num"]}

        @app.route("/x/static")
        def static(_):
            return {"kind": "static"}

        self.assertEqual(app.handle("GET", "/x/static").json()["kind"], "static")
        self.assertEqual(app.handle("GET", "/x/123").json(), {"kind": "regex", "num": "123"})
        self.assertEqual(app.handle("GET", "/x/abc").json(), {"kind": "plain", "slug": "abc"})
        self.assertEqual(app.handle("GET", "/x/a/b/c").json(), {"kind": "wild", "rest": "a/b/c"})
        self.assertEqual(app.handle("GET", "/x/").json(), {"kind": "wild", "rest": ""})

    def test_percent_decode_without_split(self):
        app = MiniWeb()

        @app.route("/users/{id}/profile")
        def profile(req):
            return {"id": req.params["id"]}

        self.assertEqual(
            app.handle("GET", "/users/alice%20smith/profile").json()["id"],
            "alice smith",
        )
        self.assertEqual(
            app.handle("GET", "/users/a%2Fb/profile").json()["id"],
            "a/b",
        )

    def test_head_fallback_and_explicit_head(self):
        app = MiniWeb()

        @app.route("/item", methods=["GET"])
        def get_item(_):
            r = Response("body", status_code=201)
            r.headers.set("X-Test", "1")
            return r

        @app.route("/explicit", methods=["GET", "HEAD"])
        def explicit_get(_):
            return Response("get-body")

        @app.route("/explicit", methods=["HEAD"])
        def explicit_head(_):
            return Response("head-body")

        r = app.handle("HEAD", "/item")
        self.assertEqual(r.status_code, 201)
        self.assertEqual(r.body, b"")
        self.assertEqual(r.headers.get("X-Test"), "1")

        r2 = app.handle("HEAD", "/explicit")
        self.assertEqual(r2.body, b"head-body")

    def test_405_allow_header(self):
        app = MiniWeb()

        @app.route("/thing", methods=["POST", "GET"])
        def thing(_):
            return "ok"

        r = app.handle("DELETE", "/thing")
        self.assertEqual(r.status_code, 405)
        self.assertEqual(r.headers.get("Allow"), "GET, HEAD, POST")


class TestHeadersAndExceptions(unittest.TestCase):
    def test_multi_value_headers_and_cookies(self):
        h = Headers()
        h.add("Set-Cookie", "a=1")
        h.add("set-cookie", "b=2")
        h.set("X-Test", "one")
        h.add("x-test", "two")
        self.assertEqual(h.get_list("SET-COOKIE"), ["a=1", "b=2"])
        self.assertEqual(h.get_list("X-Test"), ["one", "two"])
        self.assertEqual(h.get("set-cookie"), "a=1")
        h.set("Set-Cookie", "c=3")
        self.assertEqual(h.get_list("set-cookie"), ["c=3"])

        resp = Response("ok")
        resp.set_cookie("a", "1")
        resp.set_cookie("b", "2")
        self.assertEqual(len(resp.headers.get_list("set-cookie")), 2)

    def test_outer_middleware_runs_on_handler_exception(self):
        app = MiniWeb()
        trace = []

        @app.exception_handler(HTTPException)
        def handle_http(req, exc):
            return JSONResponse({"custom": exc.detail}, status_code=exc.status_code)

        @app.use
        def outer(req, call_next):
            trace.append("in")
            resp = call_next(req)
            trace.append("out")
            resp.headers.set("X-Outer", "yes")
            return resp

        @app.route("/boom")
        def boom(_):
            raise HTTPException(418, "teapot")

        resp = app.handle("GET", "/boom")
        self.assertEqual(resp.status_code, 418)
        self.assertEqual(resp.json(), {"custom": "teapot"})
        self.assertEqual(resp.headers.get("x-outer"), "yes")
        self.assertEqual(trace, ["in", "out"])

    def test_exception_handler_inheritance_specificity(self):
        app = MiniWeb()

        class BaseErr(Exception):
            pass

        class ChildErr(BaseErr):
            pass

        @app.exception_handler(Exception)
        def any_handler(req, exc):
            return JSONResponse({"h": "any"}, status_code=500)

        @app.exception_handler(BaseErr)
        def base_handler(req, exc):
            return JSONResponse({"h": "base"}, status_code=400)

        @app.exception_handler(ChildErr)
        def child_handler(req, exc):
            return JSONResponse({"h": "child"}, status_code=409)

        @app.route("/child")
        def child(_):
            raise ChildErr()

        self.assertEqual(app.handle("GET", "/child").json(), {"h": "child"})

    def test_middleware_raised_exception_and_try_except(self):
        app = MiniWeb()

        @app.exception_handler(HTTPException)
        def handle_http(req, exc):
            return JSONResponse({"d": exc.detail}, status_code=exc.status_code)

        @app.use
        def outer(req, call_next):
            try:
                return call_next(req)
            except ValueError:
                return Response("caught", status_code=499)

        @app.use
        def inner(req, call_next):
            if req.path == "/raise":
                raise HTTPException(401, "no")
            if req.path == "/val":
                raise ValueError("bad")
            return call_next(req)

        resp = app.handle("GET", "/raise")
        self.assertEqual(resp.status_code, 401)
        self.assertEqual(resp.json(), {"d": "no"})
        resp2 = app.handle("GET", "/val")
        self.assertEqual(resp2.status_code, 499)
        self.assertEqual(resp2.text, "caught")


class TestNegotiationAndMount(unittest.TestCase):
    def test_negotiation(self):
        self.assertEqual(
            negotiate_content_type("text/html;q=0.5, application/json;q=0.9", ["text/html", "application/json"]),
            "application/json",
        )
        self.assertEqual(
            negotiate_content_type("text/*;q=0.9, application/json;q=0.8", ["application/json", "text/html"]),
            "text/html",
        )
        self.assertEqual(
            negotiate_content_type("*/*;q=0.8, Application/JSON; Q=0.8", ["text/html", "application/json"]),
            "application/json",
        )
        self.assertIsNone(negotiate_content_type("application/xml", ["text/html", "application/json"]))
        self.assertIsNone(negotiate_content_type("*/*;q=0", ["text/html"]))
        self.assertEqual(
            negotiate_content_type("text/html;q=0, */*;q=0.5", ["text/html", "application/json"]),
            "application/json",
        )

    def test_nested_mount_paths_and_middleware_isolation(self):
        root = MiniWeb()
        api = MiniWeb()
        v1 = MiniWeb()
        sibling = MiniWeb()
        trace = []

        @root.use
        def root_mw(req, call_next):
            trace.append("root-in")
            resp = call_next(req)
            trace.append("root-out")
            return resp

        @api.use
        def api_mw(req, call_next):
            trace.append("api-in")
            resp = call_next(req)
            trace.append("api-out")
            return resp

        @root.route("/root")
        def root_route(_req):
            trace.append("root-handler")
            return {"where": "root"}

        @v1.route("/items")
        def items(req):
            trace.append("v1-handler")
            return {"path": req.path, "root_path": req.root_path}

        @sibling.route("/sib")
        def sib(_req):
            return {"where": "sib"}

        root.mount("/api", api)
        api.mount("/v1", v1)
        root.mount("/sib", sibling)

        resp = root.handle("GET", "/api/v1/items")
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.json(), {"path": "/items", "root_path": "/api/v1"})
        self.assertEqual(trace, ["root-in", "api-in", "v1-handler", "api-out", "root-out"])

        trace.clear()
        self.assertEqual(root.handle("GET", "/root").json(), {"where": "root"})
        self.assertEqual(trace, ["root-in", "root-handler", "root-out"])

        trace.clear()
        self.assertEqual(root.handle("GET", "/sib/sib").json(), {"where": "sib"})
        self.assertEqual(trace, ["root-in", "root-out"])

        # Boundary must not match /apiv2
        self.assertEqual(root.handle("GET", "/apiv2/items").status_code, 404)

        # exact mount prefix
        @api.route("/")
        def api_root(req):
            return {"path": req.path, "root_path": req.root_path}

        self.assertEqual(root.handle("GET", "/api").json(), {"path": "/", "root_path": "/api"})


class TestSecurityAndIsolation(unittest.TestCase):
    def test_safe_join_rejects_traversal(self):
        with tempfile.TemporaryDirectory() as td:
            base = Path(td)
            self.assertEqual(safe_join(base, "a/b.txt"), (base / "a" / "b.txt").resolve())
            bad = [
                "../secret",
                "a/../../secret",
                "%2e%2e/secret",
                "%2E%2E%2Fsecret",
                "%252e%252e%252fsecret",
                "a\\..\\secret",
                "%5c..%5csecret",
                "",
                "/",
            ]
            for p in bad:
                with self.subTest(p=p):
                    with self.assertRaises(HTTPException):
                        safe_join(base, p)

    def test_traversal_request_rejected(self):
        app = MiniWeb()

        @app.route("/files/{path:*}")
        def files(req):
            return safe_join(tempfile.gettempdir(), req.params["path"]).read_text()

        for path in [
            "/files/../etc/passwd",
            "/files/%2e%2e/secret",
            "/files/%252e%252e%252fsecret",
            "/files/..%2f..%2fsecret",
            "/files/a%5c..%5csecret",
        ]:
            with self.subTest(path=path):
                r = app.handle("GET", path)
                self.assertIn(r.status_code, (400, 403, 404))

    def test_request_state_isolation(self):
        r1 = Request("GET", "/a")
        r2 = Request("GET", "/b")
        r1.state["user"] = "alice"
        r1.params["x"] = "1"
        self.assertEqual(r2.state, {})
        self.assertEqual(r2.params, {})

        app = MiniWeb()

        @app.route("/state/{val}")
        def handler(req):
            req.state["val"] = req.params["val"]
            return {"state": dict(req.state), "params": dict(req.params)}

        results = {}

        def worker(i):
            r = app.handle("GET", f"/state/{i}")
            results[i] = r.json()

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(50)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        for i in range(50):
            self.assertEqual(results[i], {"state": {"val": str(i)}, "params": {"val": str(i)}})


if __name__ == "__main__":
    unittest.main()
