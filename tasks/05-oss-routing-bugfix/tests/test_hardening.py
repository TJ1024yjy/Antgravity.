import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from miniweb import (
    HTTPException,
    MiniWeb,
    Request,
    Response,
    negotiate_content_type,
    safe_join,
)


class RouterHardeningTest(unittest.TestCase):
    def test_static_backtracks_to_parameter_route(self):
        app = MiniWeb()

        @app.route("/users/me/settings")
        def settings(_req):
            return {"route": "settings"}

        @app.route("/users/{user_id}/profile")
        def profile(req):
            return {"route": "profile", "id": req.params["user_id"]}

        response = app.handle("GET", "/users/me/profile")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"route": "profile", "id": "me"})

    def test_regex_route_has_priority_over_plain_parameter(self):
        app = MiniWeb()

        @app.route("/items/{item_id:\\d+}/detail")
        def numeric(req):
            return {"kind": "numeric", "id": req.params["item_id"]}

        @app.route("/items/{slug}/detail")
        def slug(req):
            return {"kind": "slug", "id": req.params["slug"]}

        numeric_response = app.handle("GET", "/items/42/detail")
        self.assertEqual(numeric_response.json(), {"kind": "numeric", "id": "42"})

        slug_response = app.handle("GET", "/items/abc/detail")
        self.assertEqual(slug_response.json(), {"kind": "slug", "id": "abc"})

    def test_percent_decoding_and_encoded_slash_stay_in_parameter(self):
        app = MiniWeb()

        @app.route("/users/{user_id}/profile")
        def profile(req):
            return {"id": req.params["user_id"]}

        decoded = app.handle("GET", "/users/alice%20smith/profile")
        self.assertEqual(decoded.json()["id"], "alice smith")

        encoded_slash = app.handle("GET", "/users/a%2Fb/profile")
        self.assertEqual(encoded_slash.status_code, 200)
        self.assertEqual(encoded_slash.json()["id"], "a/b")

    def test_wildcard_matches_multiple_and_empty_segments(self):
        app = MiniWeb()

        @app.route("/files/{path:*}")
        def files(req):
            return {"path": req.params["path"]}

        nested = app.handle("GET", "/files/a/b/c.txt")
        self.assertEqual(nested.json()["path"], "a/b/c.txt")

        empty = app.handle("GET", "/files")
        self.assertEqual(empty.status_code, 200)
        self.assertEqual(empty.json()["path"], "")

    def test_head_fallback_and_allow_header(self):
        app = MiniWeb()

        @app.route("/resource", methods=["GET", "POST"])
        def resource(_req):
            response = Response("body")
            response.headers.set("X-Custom", "yes")
            return response

        @app.route("/explicit-head", methods=["GET", "HEAD"])
        def explicit(_req):
            return Response("head-body")

        head = app.handle("HEAD", "/resource")
        self.assertEqual(head.status_code, 200)
        self.assertEqual(head.body, b"")
        self.assertEqual(head.headers.get("X-Custom"), "yes")

        explicit_head = app.handle("HEAD", "/explicit-head")
        self.assertEqual(explicit_head.status_code, 200)
        self.assertEqual(explicit_head.body, b"head-body")

        method_not_allowed = app.handle("DELETE", "/resource")
        self.assertEqual(method_not_allowed.status_code, 405)
        self.assertEqual(method_not_allowed.headers.get("Allow"), "GET, HEAD, POST")

    def test_405_allow_does_not_include_unregistered_head(self):
        app = MiniWeb()

        @app.route("/post-only", methods=["POST"])
        def post_only(_req):
            return "ok"

        response = app.handle("GET", "/post-only")
        self.assertEqual(response.status_code, 405)
        self.assertEqual(response.headers.get("Allow"), "POST")


class HeaderAndMiddlewareTest(unittest.TestCase):
    def test_case_insensitive_multi_value_headers(self):
        response = Response()
        response.set_cookie("a", "1")
        response.set_cookie("b", "2")
        response.headers.add("X-Multi", "one")
        response.headers.add("X-Multi", "two")

        self.assertEqual(len(response.headers.get_list("set-cookie")), 2)
        self.assertEqual(response.headers.get("x-multi"), "one")
        self.assertEqual(response.headers.get_list("X-Multi"), ["one", "two"])

        response.headers.set("X-Multi", "only")
        self.assertEqual(response.headers.get_list("x-multi"), ["only"])

        names = [name.lower() for name, _ in response.headers.items()]
        self.assertIn("set-cookie", names)
        self.assertEqual(names.count("set-cookie"), 2)

    def test_outer_middleware_post_processes_converted_handler_error(self):
        app = MiniWeb()

        @app.use
        def outer(request, call_next):
            response = call_next(request)
            response.headers.set("X-Outer-Post", "ran")
            return response

        @app.route("/boom")
        def boom(_req):
            raise HTTPException(418, "teapot")

        response = app.handle("GET", "/boom")
        self.assertEqual(response.status_code, 418)
        self.assertEqual(response.headers.get("X-Outer-Post"), "ran")

    def test_outer_middleware_can_catch_inner_middleware_exception(self):
        app = MiniWeb()

        @app.use
        def outer(request, call_next):
            try:
                return call_next(request)
            except HTTPException as exc:
                return Response(f"caught-{exc.status_code}", status_code=409)

        @app.use
        def inner(_request, _call_next):
            raise HTTPException(403, "forbidden")

        response = app.handle("GET", "/anything")
        self.assertEqual(response.status_code, 409)
        self.assertEqual(response.text, "caught-403")

    def test_exception_handler_uses_most_specific_class(self):
        class BaseError(Exception):
            pass

        class ChildError(BaseError):
            pass

        app = MiniWeb()

        @app.exception_handler(BaseError)
        def base_handler(_req, _exc):
            return Response("base", status_code=400)

        @app.exception_handler(ChildError)
        def child_handler(_req, _exc):
            return Response("child", status_code=422)

        @app.route("/child")
        def child(_req):
            raise ChildError()

        response = app.handle("GET", "/child")
        self.assertEqual(response.status_code, 422)
        self.assertEqual(response.text, "child")


class NegotiationTest(unittest.TestCase):
    def test_q_specificity_order_and_case(self):
        self.assertIsNone(
            negotiate_content_type("application/json;q=0, text/html;q=0", ["application/json"])
        )
        self.assertEqual(
            negotiate_content_type(
                "text/html;q=0.9, application/json;q=0.8",
                ["application/json", "text/html"],
            ),
            "text/html",
        )
        self.assertEqual(
            negotiate_content_type(
                "Application/JSON; Q=0.8",
                ["application/json"],
            ),
            "application/json",
        )
        self.assertEqual(
            negotiate_content_type(
                "*/*;q=0.9, text/*;q=0.9",
                ["application/json", "text/html"],
            ),
            "text/html",
        )
        self.assertEqual(
            negotiate_content_type(
                "*/*;q=0.8",
                ["application/json", "text/html"],
            ),
            "application/json",
        )
        self.assertEqual(negotiate_content_type(None, []), None)


class MountTest(unittest.TestCase):
    def test_nested_mounts_boundaries_root_path_and_middleware_isolation(self):
        root = MiniWeb()
        api = MiniWeb()
        v1 = MiniWeb()

        @root.use
        def root_mw(request, call_next):
            response = call_next(request)
            response.headers.set("X-Root-Mw", "yes")
            return response

        @api.use
        def api_mw(request, call_next):
            response = call_next(request)
            response.headers.set("X-Api-Mw", "yes")
            return response

        @root.route("/parent")
        def parent(_req):
            return {"area": "parent"}

        @v1.route("/items/{item_id}")
        def item(req):
            return {
                "id": req.params["item_id"],
                "root_path": req.root_path,
                "path": req.path,
            }

        api.mount("/v1", v1)
        root.mount("/api", api)

        response = root.handle("GET", "/api/v1/items/42")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response.json(),
            {"id": "42", "root_path": "/api/v1", "path": "/items/42"},
        )
        self.assertEqual(response.headers.get("X-Root-Mw"), "yes")
        self.assertEqual(response.headers.get("X-Api-Mw"), "yes")

        boundary = root.handle("GET", "/apiv2/items/42")
        self.assertEqual(boundary.status_code, 404)

        parent_response = root.handle("GET", "/parent")
        self.assertEqual(parent_response.status_code, 200)
        self.assertIsNone(parent_response.headers.get("X-Api-Mw"))


class SecurityAndStateTest(unittest.TestCase):
    def test_safe_join_blocks_encoded_and_backslash_traversal(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)

            for malicious in [
                "../escape.txt",
                "%2e%2e/escape.txt",
                "%2E%2E%2Fescape.txt",
                "%252e%252e%252fescape.txt",
                "docs/..\\..\\escape.txt",
                "/etc/passwd",
            ]:
                with self.subTest(malicious=malicious):
                    with self.assertRaises(HTTPException) as context:
                        safe_join(base, malicious)
                    self.assertIn(context.exception.status_code, (400, 403))

            valid = safe_join(base, "docs/report.txt")
            self.assertEqual(valid, (base / "docs" / "report.txt").resolve())

    def test_wildcard_route_does_not_bypass_safe_join(self):
        app = MiniWeb()

        @app.route("/files/{path:*}")
        def files(req):
            with tempfile.TemporaryDirectory() as tmp:
                return str(safe_join(tmp, req.params["path"]))

        response = app.handle("GET", "/files/../secret.txt")
        self.assertEqual(response.status_code, 400)

    def test_request_state_and_params_are_independent(self):
        first = Request("GET", "/")
        second = Request("GET", "/")
        first.state["user"] = "alice"
        first.params["id"] = "1"

        self.assertEqual(second.state, {})
        self.assertEqual(second.params, {})

    def test_concurrent_request_state_does_not_leak(self):
        app = MiniWeb()

        @app.route("/who")
        def who(req):
            user = req.headers.get("X-User")
            req.state["user"] = user
            return {"user": req.state["user"]}

        def call(user):
            response = app.handle("GET", "/who", headers={"X-User": user})
            return response.json()["user"]

        users = [f"user-{i}" for i in range(100)]
        with ThreadPoolExecutor(max_workers=16) as pool:
            results = list(pool.map(call, users))

        self.assertEqual(results, users)


if __name__ == "__main__":
    unittest.main()
