import unittest
from unittest.mock import patch, Mock

import requests

import web.server as web_server


class WebDiskHelperTests(unittest.TestCase):
    def test_find_disk_path_passes_chat_path_as_query_parameter(self):
        chat_response = Mock(
            status_code=200,
            json=lambda: {
                "_embedded": {
                    "items": [{
                        "type": "dir",
                        "name": "My_Chat",
                        "path": "/disk/My Chat & Stuff",
                    }]
                }
            },
        )
        topic_response = Mock(
            status_code=200,
            json=lambda: {
                "_embedded": {
                    "items": [{
                        "type": "dir",
                        "name": "Topic_One",
                        "path": "/disk/My Chat & Stuff/Topic One",
                    }]
                }
            },
        )

        with patch.object(web_server, "YA_TOKEN", "test-token"), patch.object(
            web_server.requests, "get", side_effect=[chat_response, topic_response]
        ) as get:
            result = web_server.find_disk_path("My Chat", "Topic One", "archive.zip")

        self.assertEqual(result, "/disk/My Chat & Stuff/Topic One/archive.zip")
        self.assertEqual(
            get.call_args_list[1].args[0],
            "https://cloud-api.yandex.net/v1/disk/resources",
        )
        self.assertEqual(
            get.call_args_list[1].kwargs["params"],
            {"path": "/disk/My Chat & Stuff", "limit": 200},
        )

    def test_find_disk_path_handles_expected_api_errors(self):
        with patch.object(web_server, "YA_TOKEN", "test-token"), patch.object(
            web_server.requests, "get",
            side_effect=requests.ConnectionError("temporary network failure"),
        ):
            self.assertIsNone(web_server.find_disk_path("My Chat"))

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
