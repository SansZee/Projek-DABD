import json
import os
import threading
import unittest
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from zoneinfo import ZoneInfo

from streamlit.testing.v1 import AppTest


_JAKARTA = ZoneInfo("Asia/Jakarta")


class _FixtureHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        endpoint = self.path.split("?", 1)[0].rsplit("/", 1)[-1]
        body = json.dumps(self.server.responses[endpoint]).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class TestDashboardPanel(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._previous_api_url = os.environ.get("DASHBOARD_API_URL")
        cls._server = ThreadingHTTPServer(("127.0.0.1", 0), _FixtureHandler)
        cls._server.responses = {}
        cls._thread = threading.Thread(target=cls._server.serve_forever, daemon=True)
        cls._thread.start()
        os.environ["DASHBOARD_API_URL"] = (
            f"http://127.0.0.1:{cls._server.server_port}"
        )

    @classmethod
    def tearDownClass(cls):
        cls._server.shutdown()
        cls._server.server_close()
        if cls._previous_api_url is None:
            os.environ.pop("DASHBOARD_API_URL", None)
        else:
            os.environ["DASHBOARD_API_URL"] = cls._previous_api_url

    def _fixture_responses(self):
        now = datetime.now(_JAKARTA).replace(minute=0, second=0, microsecond=0)
        hour = now.isoformat()
        predictions = {
            "items": [
                {
                    "camera_id": "fixture-a",
                    "hour_start": hour,
                    "model_version": "baseline-seasonal-naive",
                    "predicted_count": 12,
                    "predicted_at": now.isoformat(),
                    "is_fallback": True,
                },
                {
                    "camera_id": "fixture-b",
                    "hour_start": hour,
                    "model_version": "traffic-forecast/v2",
                    "predicted_count": 4,
                    "predicted_at": now.isoformat(),
                    "is_fallback": False,
                },
            ],
            "count": 2,
        }
        return {
            "traffic": [
                {
                    "camera_id": "fixture-a",
                    "hour_start": hour,
                    "vehicle_count": 11,
                },
                {
                    "camera_id": "fixture-b",
                    "hour_start": hour,
                    "vehicle_count": 7,
                },
            ],
            "violations": [
                {
                    "camera_id": "fixture-a",
                    "hour_start": hour,
                    "count": 2,
                    "kind": "speed",
                }
            ],
            "camera-daily": [
                {
                    "camera_id": "fixture-a",
                    "date": now.date().isoformat(),
                    "vehicles": 20,
                    "violations": 4,
                },
                {
                    "camera_id": "fixture-b",
                    "date": now.date().isoformat(),
                    "vehicles": 10,
                    "violations": 1,
                },
            ],
            "predictions": predictions,
            "quality": {
                "date": now.date().isoformat(),
                "dq": [{"rule": "__dataset__", "status": "pass"}],
                "freshness": [],
            },
        }

    def _run_dashboard(self, responses):
        self._server.responses = responses
        app = AppTest.from_file(str(Path(__file__).with_name("app.py"))).run()
        self.assertEqual(len(app.text_input), 1)
        app.text_input[0].set_value("fixture-viewer-token").run()
        self.assertEqual(list(app.exception), [])
        return app

    def test_ml_panel_and_camera_filter_render_fixture_data(self):
        app = self._run_dashboard(self._fixture_responses())
        metrics = {item.label: item.value for item in app.metric}

        self.assertEqual(metrics["Prediksi jam target"], "16")
        self.assertEqual(metrics["Mode prediksi"], "Campuran")
        self.assertEqual(metrics["Versi model"], "multiple")
        self.assertEqual(len(app.get("vega_lite_chart")), 3)

        app.selectbox[0].set_value("fixture-a").run()
        self.assertEqual(list(app.exception), [])
        filtered_metrics = {item.label: item.value for item in app.metric}
        self.assertEqual(filtered_metrics["Prediksi jam target"], "12")
        self.assertEqual(filtered_metrics["Mode prediksi"], "Fallback")
        self.assertEqual(
            filtered_metrics["Versi model"], "baseline-seasonal-naive"
        )

    def test_ml_panel_shows_explicit_empty_state(self):
        empty = {
            "traffic": [],
            "violations": [],
            "camera-daily": [],
            "predictions": {"items": [], "count": 0},
            "quality": {
                "date": datetime.now(_JAKARTA).date().isoformat(),
                "dq": [],
                "freshness": [],
            },
        }
        app = self._run_dashboard(empty)
        metrics = {item.label: item.value for item in app.metric}

        self.assertEqual(metrics["Prediksi jam target"], "—")
        self.assertEqual(metrics["Mode prediksi"], "Belum tersedia")
        self.assertEqual(metrics["Versi model"], "Belum tersedia")
        self.assertIn(
            "Belum ada data prediksi atau aktual pada filter ini.",
            [item.value for item in app.info],
        )


if __name__ == "__main__":
    unittest.main()
