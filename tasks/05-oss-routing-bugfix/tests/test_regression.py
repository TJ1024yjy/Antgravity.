import unittest

from miniweb import HTTPException, JSONResponse, MiniWeb, Response, negotiate_content_type


class TestMiniWebRegression(unittest.TestCase):
    def test_basic_static_and_param_routes(self):
        app = MiniWeb()

        @app.route("/health")
        def health(_req):
            return {"ok": True}

        @app.route("/users/{user_id}")
        def get_user(req):
            return {"user_id": req.params["user_id"]}

        r1 = app.handle("GET", "/health")
        self.assertEqual(r1.status_code, 200)
        self.assertEqual(r1.json(), {"ok": True})

        r2 = app.handle("GET", "/users/42")
        self.assertEqual(r2.status_code, 200)
        self.assertEqual(r2.json(), {"user_id": "42"})

        r3 = app.handle("GET", "/missing")
        self.assertEqual(r3.status_code, 404)

    def test_basic_middleware_order(self):
        app = MiniWeb()
        trace = []

        @app.use
        def mw1(req, call_next):
            trace.append("mw1-in")
            resp = call_next(req)
            trace.append("mw1-out")
            resp.headers.set("X-MW1", "yes")
            return resp

        @app.use
        def mw2(req, call_next):
            trace.append("mw2-in")
            resp = call_next(req)
            trace.append("mw2-out")
            return resp

        @app.route("/ping")
        def ping(_req):
            trace.append("handler")
            return "pong"

        resp = app.handle("GET", "/ping")
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.text, "pong")
        self.assertEqual(resp.headers.get("x-mw1"), "yes")
        self.assertEqual(trace, ["mw1-in", "mw2-in", "handler", "mw2-out", "mw1-out"])

    def test_basic_http_exception(self):
        app = MiniWeb()

        @app.route("/boom")
        def boom(_req):
            raise HTTPException(418, "teapot")

        resp = app.handle("GET", "/boom")
        self.assertEqual(resp.status_code, 418)
        self.assertEqual(resp.json()["detail"], "teapot")

    def test_basic_negotiation(self):
        self.assertEqual(
            negotiate_content_type("application/json", ["text/html", "application/json"]),
            "application/json",
        )
        self.assertEqual(
            negotiate_content_type(None, ["text/html", "application/json"]),
            "text/html",
        )

    def test_basic_single_cookie(self):
        app = MiniWeb()

        @app.route("/login")
        def login(_req):
            resp = Response("ok")
            resp.set_cookie("session", "abc", http_only=True)
            return resp

        resp = app.handle("GET", "/login")
        cookies = resp.headers.get_list("set-cookie")
        self.assertEqual(len(cookies), 1)
        self.assertIn("session=abc", cookies[0])


if __name__ == "__main__":
    unittest.main()
