import unittest
from urllib.parse import unquote_plus
from unittest.mock import patch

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

    def test_save_settings_delegates_validated_groups_to_database_manager(self):
        form = {
            "setting__paths__download_dir": "downloads",
            "setting__upload__base_path": "/tg_backup",
            "setting__upload__max_concurrent_uploads": "3",
            "setting__upload__min_free_space_mb": "100",
            "setting__upload__rate_limit_calls": "100",
            "setting__upload__rate_limit_period": "60",
            "setting__upload__upload_timeout": "60",
            "setting__queue__check_workers": "10",
            "setting__queue__download_workers": "6",
            "setting__queue__photo_workers": "2",
            "setting__queue__video_workers": "1",
            "setting__queue__upload_workers": "5",
            "setting__compression__min_photo_size_kb": "500",
            "setting__compression__image_quality": "92",
            "setting__compression__min_video_size_mb": "15",
            "setting__compression__min_video_duration": "10",
            "setting__compression__video_crf": "23",
            "setting__compression__video_threads": "2",
            "setting__compression__photo_processes": "4",
            "setting__compression__video_cpu_limit": "50",
            "setting__telegram_client__topics_cache_ttl": "86400",
            "setting__telegram_client__dialogs_cache_ttl": "300",
            "setting__telegram_client__rate_limit_calls": "30",
            "setting__telegram_client__rate_limit_period": "60",
            "setting__telegram_client__min_concurrent_downloads": "1",
            "setting__telegram_client__max_concurrent_downloads": "3",
            "setting__telegram_client__max_concurrent_downloads_max": "8",
        }

        with (
            patch.object(web_server, "call_db", return_value={}) as call_db,
            patch.object(web_server, "acquire_instance_lock", return_value=123),
            patch.object(web_server, "release_instance_lock"),
        ):
            response = web_server.app.test_client().post(
                "/backup/settings/save",
                data=form,
                headers={"Origin": "http://localhost"},
            )

        self.assertEqual(response.status_code, 302)
        self.assertIn("Настройки сохранены", unquote_plus(response.location))
        call_db.assert_called_once()
        self.assertEqual(call_db.call_args.args[0], "update_settings_groups")
        updates = call_db.call_args.args[1]
        self.assertEqual(updates["telegram_client"]["min_concurrent_downloads"], 1)
        self.assertEqual(updates["telegram_client"]["max_concurrent_downloads"], 3)
        self.assertEqual(updates["paths"]["download_dir"], "downloads")

    def test_save_settings_rejects_download_directory_traversal(self):
        with patch.object(web_server, "call_db") as call_db:
            response = web_server.app.test_client().post(
                "/backup/settings/save",
                data={
                    "setting__paths__download_dir": "../outside",
                    "setting__upload__base_path": "/tg_backup",
                },
                headers={"Origin": "http://localhost"},
            )

        self.assertEqual(response.status_code, 302)
        self.assertIn("Настройки не сохранены", unquote_plus(response.location))
        call_db.assert_not_called()


if __name__ == "__main__":
    unittest.main()
