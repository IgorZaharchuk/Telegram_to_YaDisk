import unittest

from web.server import PROJECT_DIR, app


class WebSecurityTests(unittest.TestCase):
    def setUp(self):
        self.client = app.test_client()

    def test_cross_origin_mutation_is_rejected(self):
        response = self.client.post(
            "/backup/not-a-real-action",
            headers={"Origin": "https://attacker.example"},
        )
        self.assertEqual(response.status_code, 403)

    def test_mutation_without_origin_or_referer_is_rejected(self):
        response = self.client.post("/backup/not-a-real-action")
        self.assertEqual(response.status_code, 403)

    def test_same_origin_request_passes_origin_guard(self):
        response = self.client.post(
            "/backup/not-a-real-action",
            headers={"Origin": "http://localhost"},
        )
        self.assertEqual(response.status_code, 404)

    def test_project_paths_are_relative_to_source_tree(self):
        self.assertTrue(PROJECT_DIR.endswith("Telegram_to_YaDisk"))


if __name__ == "__main__":
    unittest.main()
