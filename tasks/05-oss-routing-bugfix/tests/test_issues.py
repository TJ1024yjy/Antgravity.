"""Self-written tests for task-05 issues #104 #118 #127 #139."""
import threading
import unittest

from miniweb import (
    HTTPException,
    Headers,
    JSONResponse,
    MiniWeb,
    Response,
    negotiate_content_type,
    safe_join,
)
from miniweb.request import Request


class TestIssue104Routing(unittest.TestCase):
    def _app(self):
        app = MiniWeb()
        @app.route("/users/me/settings")
        def me_settings(req):
            return {"route": "me-settings"}

        @app.route("/users/{id}/profile")
        def profile(req):
            return {"route": "profile", "id": req.params["id"]}

        @app.route("/items/{id:\\d+}/detail")
        def item_detail(req):
            return {"route": "regex", "id": req.params["id"]}

        @app.route("/items/{slug}/detail")
        def slug_detail(req):
            return {"route": "plain", "slug": req.params["slug"]}

        @app.route("/files/{path:*}")
        def files(req):
            return {"route": "files", "path": req.params["path"]}

        return app

    def test_backtracking_static_then_param(self):
        app = self._app()
        r = app.handle("GET", "/users/me/settings")
        self.assertEqual(r.json(), {"route": "me-settings"})
        # static branch "me" has no "profile" -> backtrack into {id}
        r2 = app.handle("GET", "/users/me/profile")
        self.assertEqual(r2.status_code, 200)
        self.assertEqual(r2.json(), {"route": "profile", "id": "me"})

    def test_regex_priority(self):
        app = self._app()
        r = app.handle("GET", "/items/42/detail")
        self.assertEqual(r.json(), {"route": "regex", "id": "42"})
        r2 = app.handle("GET", "/items/abc/detail")
        self.assertEqual(r2.json(), {"route": "plain", "slug": "abc"})
        # regex mismatch with no plain route anymore
        r3 = app.handle("GET", "/items/x_y/detail")
        self.assertEqual(r3.json(), {"route": "plain", "slug": "x_y"})

    def test_wildcard_multi_segment(self):
        app = self._app()
        r = app.handle("GET", "/files/a/b/c.txt")
        self.assertEqual(r.json(), {"route": "files", "path": "a/b/c.txt"})
        r2 = app.handle("GET", "/files")
        self.assertEqual(r2.json(), {"route": "files", "path": ""})
        r3 = app.handle("GET", "/files/")
        self.assertEqual(r3.json(), {"route": "files", "path": ""})

    def test_percent_decoding(self):
        app = MiniWeb()

        @app.route("/users/{id}/profile")
        def profile(req):
            return {"id": req.params["id"]}

        r = app.handle("GET", "/users/alice%20smith/profile")
        self.assertEqual(r.json(), {"id": "alice smith"})
        # %2F must stay a single param value, not split into two segments
        r2 = app.handle("GET", "/users/a%2Fb/profile")
        self.assertEqual(r2.json(), {"id": "a/b"})
        r3 = app.handle("GET", "/users/caf%C3%A9/profile")
        self.assertEqual(r3.json(), {"id": "café"})

    def test_head_fallback_and_405_allow(self):
        app = MiniWeb()

        @app.route("/res")
        def get_res(req):
            return JSONResponse({"data": 1})

        @app.route("/res", methods=["POST"])
        def post_res(req):
            return JSONResponse({"posted": True})

        # HEAD falls back to GET: same status/headers, empty body
        r = app.handle("HEAD", "/res")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.body, b"")
        self.assertEqual(r.headers.get("content-type"), "application/json")

        # explicit HEAD is used when registered
        app2 = MiniWeb()

        @app2.route("/x", methods=["GET"])
        def x_get(req):
            return "GET-BODY"

        @app2.route("/x", methods=["HEAD"])
        def x_head(req):
            return Response("HEAD-BODY")

        r2 = app2.handle("HEAD", "/x")
        self.assertEqual(r2.text, "HEAD-BODY")

        # 405 with sorted Allow including HEAD (GET implicit)
        r3 = app.handle("DELETE", "/res")
        self.assertEqual(r3.status_code, 405)
        allow = r3.headers.get("allow")
        self.assertEqual(allow, "GET, HEAD, POST")

        # 405 for wildcard-matched path too
        app3 = self._app()
        r4 = app3.handle("PUT", "/items/42/detail")
        self.assertEqual(r4.status_code, 405)
        self.assertEqual(r4.headers.get("allow"), "GET, HEAD")

    def test_404_no_allow(self):
        app = MiniWeb()

        @app.route("/only")
        def only(req):
            return "x"

        r = app.handle("GET", "/nothing-here")
        self.assertEqual(r.status_code, 404)
        self.assertIsNone(r.headers.get("allow"))


class TestIssue118HeadersAndOnion(unittest.TestCase):
    def test_headers_multi_value(self):
        h = Headers()
        h.add("Set-Cookie", "a=1")
        h.add("set-cookie", "b=2")
        h.add("X-One", "x")
        self.assertEqual(h.get_list("SET-COOKIE"), ["a=1", "b=2"])
        self.assertEqual(h.get("set-cookie"), "a=1")
        self.assertEqual(h.get("X-one"), "x")
        pairs = h.items()
        # display casing comes from the first add for that header name
        self.assertEqual(pairs, [("Set-Cookie", "a=1"), ("Set-Cookie", "b=2"), ("X-One", "x")])
        # set replaces all values
        h.set("set-cookie", "c=3")
        self.assertEqual(h.get_list("set-cookie"), ["c=3"])
        self.assertIn("Set-Cookie", h)
        self.assertIn("SET-COOKIE", h)

    def test_multiple_cookies_preserved(self):
        app = MiniWeb()

        @app.route("/multi")
        def multi(req):
            resp = Response("ok")
            resp.set_cookie("a", "1", path="/", http_only=True)
            resp.set_cookie("b", "2", secure=True)
            resp.set_cookie("c", "3", same_site="Lax")
            return resp

        r = app.handle("GET", "/multi")
        cookies = r.headers.get_list("set-cookie")
        self.assertEqual(len(cookies), 3)
        self.assertIn("a=1", cookies[0])
        self.assertIn("HttpOnly", cookies[0])
        self.assertIn("b=2", cookies[1])
        self.assertIn("Secure", cookies[1])
        self.assertIn("c=3", cookies[2])
        self.assertIn("SameSite=Lax", cookies[2])

    def test_onion_exception_conversion_keeps_outer_postprocessing(self):
        app = MiniWeb()
        trace = []

        @app.use
        def outer(req, call_next):
            trace.append("outer-in")
            resp = call_next(req)
            trace.append("outer-out")
            resp.headers.set("X-Request-Id", "rid-1")
            return resp

        @app.use
        def inner(req, call_next):
            trace.append("inner-in")
            return call_next(req)

        @app.route("/boom")
        def boom(req):
            trace.append("handler")
            raise HTTPException(419, "custom")

        @app.exception_handler(HTTPException)
        def http_exc_handler(req, exc):
            trace.append("exc-handler")
            return JSONResponse({"detail": exc.detail}, status_code=exc.status_code)

        resp = app.handle("GET", "/boom")
        self.assertEqual(resp.status_code, 419)
        self.assertEqual(resp.json(), {"detail": "custom"})
        # outer middleware post-processing ran on the ERROR response
        self.assertEqual(resp.headers.get("x-request-id"), "rid-1")
        self.assertEqual(
            trace,
            ["outer-in", "inner-in", "handler", "exc-handler", "outer-out"],
        )

    def test_outer_middleware_try_except_wins_for_inner_mw_exception(self):
        app = MiniWeb()

        @app.use
        def outer(req, call_next):
            try:
                return call_next(req)
            except ValueError:
                return JSONResponse({"caught": "by-outer"}, status_code=480)

        @app.use
        def inner(req, call_next):
            raise ValueError("inner blew up")

        @app.route("/ok")
        def ok(req):
            return "fine"

        resp = app.handle("GET", "/ok")
        self.assertEqual(resp.status_code, 480)
        self.assertEqual(resp.json(), {"caught": "by-outer"})

    def test_exception_handler_subclass_specificity(self):
        app = MiniWeb()

        class BaseErr(Exception):
            pass

        class SpecificErr(BaseErr):
            pass

        @app.route("/raise-specific")
        def raise_specific(req):
            raise SpecificErr()

        @app.route("/raise-base")
        def raise_base(req):
            raise BaseErr()

        @app.exception_handler(BaseErr)
        def base_handler(req, exc):
            return JSONResponse({"handled": "base"})

        @app.exception_handler(SpecificErr)
        def specific_handler(req, exc):
            return JSONResponse({"handled": "specific"})

        self.assertEqual(app.handle("GET", "/raise-specific").json(), {"handled": "specific"})
        self.assertEqual(app.handle("GET", "/raise-base").json(), {"handled": "base"})

    def test_unregistered_exception_500_but_middleware_runs(self):
        app = MiniWeb()

        @app.use
        def mw(req, call_next):
            resp = call_next(req)
            resp.headers.set("X-After", "yes")
            return resp

        @app.route("/explode")
        def explode(req):
            raise RuntimeError("kaput")

        resp = app.handle("GET", "/explode")
        self.assertEqual(resp.status_code, 500)
        self.assertEqual(resp.headers.get("x-after"), "yes")

    def test_middleware_raised_httpexception_converted_at_safety_net(self):
        app = MiniWeb()

        @app.route("/admin")
        def admin(req):
            return "secret"

        @app.use
        def auth(req, call_next):
            if req.headers.get("x-token") != "good":
                raise HTTPException(401, "unauthorized")
            return call_next(req)

        resp = app.handle("GET", "/admin")
        self.assertEqual(resp.status_code, 401)
        self.assertEqual(resp.json()["detail"], "unauthorized")

        ok = app.handle("GET", "/admin", headers={"X-Token": "good"})
        self.assertEqual(ok.text, "secret")


class TestIssue127NegotiationAndMounts(unittest.TestCase):
    def test_negotiation_q_values(self):
        # q-weighting beats order
        self.assertEqual(
            negotiate_content_type(
                "text/html;q=0.5, application/json;q=0.9",
                ["text/html", "application/json"],
            ),
            "application/json",
        )
        # q=0 explicit rejection
        self.assertEqual(
            negotiate_content_type("application/json;q=0", ["application/json", "text/html"]),
            None,
        )
        self.assertEqual(
            negotiate_content_type(
                "application/json;q=0, text/html",
                ["application/json", "text/html"],
            ),
            "text/html",
        )
        # specificity determines which q applies per candidate:
        # text/html matches text/* (0.6); application/json only */* (0.9);
        # the highest score wins -> application/json
        self.assertEqual(
            negotiate_content_type("text/*;q=0.6, */*;q=0.9", ["text/html", "application/json"]),
            "application/json",
        )
        # same score, higher specificity match wins
        self.assertEqual(
            negotiate_content_type("text/*;q=0.6, */*;q=0.6", ["text/html", "application/json"]),
            "text/html",
        )
        # */* picks supported order first
        self.assertEqual(negotiate_content_type("*/*", ["a/b", "c/d"]), "a/b")
        # same q, same specificity -> supported order
        self.assertEqual(
            negotiate_content_type("a/b;q=0.7, c/d;q=0.7", ["c/d", "a/b"]),
            "c/d",
        )
        # same q, different specificity -> more specific accept entry wins
        self.assertEqual(
            negotiate_content_type("c/d;q=0.7, */*;q=0.7", ["c/d", "a/b"]),
            "c/d",
        )
        # case/whitespace tolerant
        self.assertEqual(
            negotiate_content_type("Application/JSON ; Q=0.8", ["application/json"]),
            "application/json",
        )
        # no acceptable item
        self.assertEqual(negotiate_content_type("image/png", ["application/json"]), None)
        # empty accept -> supported[0]
        self.assertEqual(negotiate_content_type(None, ["a/b", "c/d"]), "a/b")
        self.assertEqual(negotiate_content_type("", ["a/b"]), "a/b")
        self.assertEqual(negotiate_content_type("  ", []), None)
        self.assertEqual(negotiate_content_type(None, []), None)
        # q above 1 clamps, invalid q ignored -> 1.0 default
        self.assertEqual(negotiate_content_type("a/b;q=5", ["a/b"]), "a/b")

    def test_single_level_mount_boundary(self):
        root = MiniWeb()

        @root.route("/root-thing")
        def root_thing(req):
            return {"app": "root", "root_path": req.root_path}

        api = MiniWeb()

        @api.route("/items")
        def items(req):
            return {"app": "api", "path": req.path, "root_path": req.root_path}

        @api.route("/")
        def api_index(req):
            return {"app": "api-index", "root_path": req.root_path}

        root.mount("/api", api)

        r = root.handle("GET", "/api/items")
        self.assertEqual(r.json(), {"app": "api", "path": "/items", "root_path": "/api"})
        r2 = root.handle("GET", "/api")
        self.assertEqual(r2.json()["app"], "api-index")
        self.assertEqual(r2.json()["root_path"], "/api")
        # boundary: /apiv2 must NOT enter the sub-app
        r3 = root.handle("GET", "/apiv2")
        self.assertEqual(r3.status_code, 404)
        # parent route untouched
        r4 = root.handle("GET", "/root-thing")
        self.assertEqual(r4.json()["app"], "root")

    def test_nested_mounts_root_path_accumulation(self):
        root = MiniWeb()
        api = MiniWeb()
        v1 = MiniWeb()

        @v1.route("/users/{uid}")
        def user(req):
            return {
                "app": "v1",
                "path": req.path,
                "root_path": req.root_path,
                "uid": req.params["uid"],
            }

        api.mount("/v1", v1)
        root.mount("/api", api)

        r = root.handle("GET", "/api/v1/users/42")
        self.assertEqual(r.json()["app"], "v1")
        self.assertEqual(r.json()["path"], "/users/42")
        self.assertEqual(r.json()["root_path"], "/api/v1")
        self.assertEqual(r.json()["uid"], "42")

    def test_middleware_isolation_and_wrapping(self):
        root = MiniWeb()
        api = MiniWeb()
        sibling = MiniWeb()
        trace = []

        @root.use
        def root_mw(req, call_next):
            trace.append("root-mw-in")
            resp = call_next(req)
            trace.append("root-mw-out")
            return resp

        @api.use
        def api_mw(req, call_next):
            trace.append("api-mw-in")
            resp = call_next(req)
            trace.append("api-mw-out")
            resp.headers.set("X-Api-Mw", "yes")
            return resp

        @sibling.use
        def sibling_mw(req, call_next):
            trace.append("sibling-mw-in")
            return call_next(req)

        @root.route("/plain")
        def plain(req):
            return {"where": "root"}

        @api.route("/hello")
        def hello(req):
            trace.append("api-handler")
            return {"where": "api"}

        @sibling.route("/sib")
        def sib(req):
            return {"where": "sibling"}

        root.mount("/api", api)
        root.mount("/sib", sibling)

        resp = root.handle("GET", "/api/hello")
        self.assertEqual(trace, ["root-mw-in", "api-mw-in", "api-handler", "api-mw-out", "root-mw-out"])
        self.assertEqual(resp.headers.get("x-api-mw"), "yes")

        # sibling must not run api middleware, but parent mw still wraps it
        trace.clear()
        r2 = root.handle("GET", "/sib/sib")
        self.assertEqual(trace, ["root-mw-in", "sibling-mw-in", "root-mw-out"])
        self.assertIsNone(r2.headers.get("x-api-mw"))

        # plain parent route unaffected by sub middlewares
        trace.clear()
        r3 = root.handle("GET", "/plain")
        self.assertEqual(trace, ["root-mw-in", "root-mw-out"])
        self.assertEqual(r3.json(), {"where": "root"})


class TestIssue139SecurityAndState(unittest.TestCase):
    def test_safe_join_rejects_traversal(self):
        base = "/srv/static"
        for bad in [
            "../etc/passwd",
            "..%2fetc%2fpasswd",
            "%2e%2e%2fetc",
            "a/../../b",
            "a\\..\\..\\b",
            "..\\windows",
            "..",
            ".",
            "",
            "  ",
            "%252e%252e%252f",  # double encoded
        ]:
            with self.assertRaises(HTTPException):
                safe_join(base, bad)

        good = safe_join(base, "css/app.css")
        self.assertEqual(str(good).replace("\\", "/").endswith("srv/static/css/app.css"), True)
        # encoded-but-legit path decodes fine
        good2 = safe_join(base, "my%20file.txt")
        self.assertTrue(str(good2).endswith("my file.txt"))

    def test_wildcard_route_rejects_traversal(self):
        app = MiniWeb()

        @app.route("/static/{path:*}")
        def static_files(req):
            return {"path": req.params["path"]}

        r = app.handle("GET", "/static/../secret")
        self.assertEqual(r.status_code, 400)
        r2 = app.handle("GET", "/static/%2e%2e/secret")
        self.assertEqual(r2.status_code, 400)
        r3 = app.handle("GET", "/static/%2e%2e%2fsecret")
        self.assertEqual(r3.status_code, 400)
        r4 = app.handle("GET", "/static/a%5c..%5cb")
        self.assertEqual(r4.status_code, 400)
        # normal wildcard still works
        r5 = app.handle("GET", "/static/js/app.js")
        self.assertEqual(r5.json(), {"path": "js/app.js"})

    def test_request_state_isolation_under_concurrency(self):
        app = MiniWeb()
        errors = []

        @app.route("/who/{name}")
        def who(req):
            req.state["user"] = req.params["name"]
            # yield to maximize interleaving
            for _ in range(200):
                pass
            snapshot_user = req.state["user"]
            snapshot_params = dict(req.params)
            if snapshot_user != req.params["name"] or snapshot_params.get("name") != req.params["name"]:
                errors.append((snapshot_user, dict(snapshot_params), req.params["name"]))
            return {"user": snapshot_user}

        names = [f"user-{i}" for i in range(40)]
        threads = []
        results = {}
        lock = threading.Lock()

        def run(name):
            resp = app.handle("GET", f"/who/{name}")
            with lock:
                results[name] = resp.json()["user"]

        for n in names:
            t = threading.Thread(target=run, args=(n,))
            threads.append(t)
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(errors, [])
        for n in names:
            self.assertEqual(results[n], n, f"state polluted for {n}")

        # also: distinct Request objects never share state dicts
        r1 = Request("GET", "/a")
        r2 = Request("GET", "/b")
        r1.state["x"] = 1
        self.assertNotIn("x", r2.state)
        self.assertIsNot(r1.state, r2.state)
        self.assertIsNot(r1.params, r2.params)


if __name__ == "__main__":
    unittest.main()
