import unittest

from mvccdb import Database


class TestSmoke(unittest.TestCase):
    def test_smoke_create_insert_select(self):
        db = Database()
        conn = db.connect()
        conn.execute("CREATE TABLE users (id INT PRIMARY KEY, name TEXT)")
        conn.execute("INSERT INTO users VALUES (1, 'Alice')")
        conn.execute("INSERT INTO users VALUES (2, 'Bob')")

        res = conn.execute("SELECT id, name FROM users")
        self.assertEqual(res.columns, ["id", "name"])
        self.assertEqual(res.rows, [(1, "Alice"), (2, "Bob")])
        conn.close()
        db.close()


if __name__ == "__main__":
    unittest.main()
