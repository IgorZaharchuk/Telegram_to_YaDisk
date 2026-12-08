import unittest
from unittest.mock import patch, Mock

import requests

import web.server as web_server


class WebDiskHelperTests(unittest.TestCase):
    def test_yadisk_browse_does_not_expose_exception_details(self):
        with patch.object(web_server, "YA_TOKEN", "test-token"), patch.object(
            web_server, "_backup_root_path", return_value="/tg_backup"
        ), patch.object(
            web_server.requests, "get",
            side_effect=requests.ConnectionError("secret upstream detail"),
        ):
            response = web_server.app.test_client().get(
                "/backup/yadisk?path=/tg_backup"
            )

        self.assertEqual(response.status_code, 200)
        body = response.get_data(as_text=True)
        self.assertIn("Не удалось подключиться к Яндекс.Диску", body)
        self.assertNotIn("secret upstream detail", body)


if __name__ == "__main__":
    unittest.main()
