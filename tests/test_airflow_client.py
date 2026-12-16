import os
import unittest
from unittest.mock import Mock, patch

import requests

from agent.tools.airflow_client import AirflowClient, AirflowAPIError


class TestAirflowClient(unittest.TestCase):

    def setUp(self):
        self.env = patch.dict(
            os.environ,
            {
                "AIRFLOW_API_URL": "http://localhost:8082",
                "AIRFLOW_API_USERNAME": "admin",
                "AIRFLOW_API_PASSWORD": "test-password",
            },
        )
        self.env.start()
        self.addCleanup(self.env.stop)
        self.client = AirflowClient()

    @staticmethod
    def successful_auth_response():
        response = Mock()
        response.status_code = 201
        response.json.return_value = {"access_token": "test-token"}
        return response

    @staticmethod
    def successful_api_response(data):
        response = Mock()
        response.status_code = 200
        response.ok = True
        response.content = b'{"result":"success"}'
        response.json.return_value = data
        return response

    @patch("agent.tools.airflow_client.requests.post")
    def test_authentication(self, post):
        post.return_value = self.successful_auth_response()

        token = self.client._get_token()

        self.assertEqual(token, "test-token")
        post.assert_called_once()
        print("PASS: Airflow authentication token retrieved.")

    @patch("agent.tools.airflow_client.requests.post")
    def test_authentication_failure(self, post):
        response = Mock()
        response.status_code = 401
        post.return_value = response

        with self.assertRaises(AirflowAPIError):
            self.client._get_token()

        print("PASS: Authentication failure is handled.")

    @patch("agent.tools.airflow_client.requests.request")
    @patch("agent.tools.airflow_client.requests.post")
    def test_trigger_dag(self, post, request):
        post.return_value = self.successful_auth_response()
        request.return_value = self.successful_api_response(
            {"dag_run_id": "manual__test123"}
        )

        result = self.client.trigger_dag(
            "lakehouse_agent_pipeline",
            "manual__test123",
            {"run_id": "test123"},
        )

        self.assertEqual(result["dag_run_id"], "manual__test123")
        request.assert_called_once()
        print("PASS: Airflow DAG trigger request works.")

    @patch("agent.tools.airflow_client.requests.request")
    @patch("agent.tools.airflow_client.requests.post")
    def test_get_dag_run(self, post, request):
        post.return_value = self.successful_auth_response()
        request.return_value = self.successful_api_response({"state": "success"})

        result = self.client.get_dag_run(
            "lakehouse_agent_pipeline",
            "manual__test123",
        )

        self.assertEqual(result["state"], "success")
        request.assert_called_once()
        print("PASS: Airflow DAG run status retrieval works.")

    @patch("agent.tools.airflow_client.time.sleep")
    @patch("agent.tools.airflow_client.requests.request")
    @patch("agent.tools.airflow_client.requests.post")
    def test_api_error_retries_server_errors(self, post, request, sleep):
        post.return_value = self.successful_auth_response()

        error_response = Mock()
        error_response.status_code = 500
        error_response.ok = False
        error_response.text = "Internal Server Error"
        request.return_value = error_response

        with self.assertRaises(AirflowAPIError):
            self.client.get_dag_run(
                "lakehouse_agent_pipeline",
                "manual__test123",
            )

        self.assertEqual(request.call_count, 3)
        self.assertEqual(sleep.call_count, 2)
        print("PASS: GET retries HTTP 500 responses.")

    @patch("agent.tools.airflow_client.time.sleep")
    @patch("agent.tools.airflow_client.requests.request")
    @patch("agent.tools.airflow_client.requests.post")
    def test_get_retries_after_connection_error(self, post, request, sleep):
        post.return_value = self.successful_auth_response()

        request.side_effect = [
            requests.exceptions.ConnectionError("Temporary connection failure"),
            self.successful_api_response({"state": "success"}),
        ]

        result = self.client.get_dag_run(
            "lakehouse_agent_pipeline",
            "manual__test123",
        )

        self.assertEqual(result["state"], "success")
        self.assertEqual(request.call_count, 2)
        self.assertEqual(sleep.call_count, 1)
        print("PASS: GET retries temporary connection failures.")

    @patch("agent.tools.airflow_client.time.sleep")
    @patch("agent.tools.airflow_client.requests.request")
    @patch("agent.tools.airflow_client.requests.post")
    def test_get_does_not_retry_client_error(self, post, request, sleep):
        post.return_value = self.successful_auth_response()

        error_response = Mock()
        error_response.status_code = 404
        error_response.ok = False
        error_response.text = "Not Found"
        request.return_value = error_response

        with self.assertRaises(AirflowAPIError):
            self.client.get_dag_run(
                "lakehouse_agent_pipeline",
                "manual__missing",
            )

        request.assert_called_once()
        sleep.assert_not_called()
        print("PASS: GET does not retry HTTP 404 responses.")

    @patch("agent.tools.airflow_client.requests.request")
    @patch("agent.tools.airflow_client.requests.post")
    def test_trigger_does_not_retry_connection_error(self, post, request):
        post.return_value = self.successful_auth_response()
        request.side_effect = requests.exceptions.ConnectionError("Connection lost")

        with self.assertRaises(requests.exceptions.ConnectionError):
            self.client.trigger_dag(
                "lakehouse_agent_pipeline",
                "manual__test123",
                {"run_id": "test123"},
            )

        request.assert_called_once()
        print("PASS: POST does not retry and risk duplicate DAG runs.")


if __name__ == "__main__":
    print("\n========== AIRFLOW CLIENT RETRY TESTS ==========\n")
    unittest.main(verbosity=2)
