import os
import unittest
from unittest.mock import Mock, patch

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

    @patch("agent.tools.airflow_client.requests.post")
    def test_authentication(self, post):
        response = Mock()
        response.status_code = 201
        response.json.return_value = {"access_token": "test-token"}
        post.return_value = response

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
        auth_response = Mock()
        auth_response.status_code = 201
        auth_response.json.return_value = {"access_token": "test-token"}
        post.return_value = auth_response

        dag_response = Mock()
        dag_response.ok = True
        dag_response.content = b'{"state":"queued"}'
        dag_response.json.return_value = {"state": "queued"}
        request.return_value = dag_response

        result = self.client.trigger_dag(
            dag_id="lakehouse_agent_pipeline",
            dag_run_id="manual__test123",
            conf={"run_id": "test123"},
        )

        self.assertEqual(result["state"], "queued")
        request.assert_called_once()

        print("PASS: Airflow DAG trigger request works.")

    @patch("agent.tools.airflow_client.requests.request")
    @patch("agent.tools.airflow_client.requests.post")
    def test_get_dag_run(self, post, request):
        auth_response = Mock()
        auth_response.status_code = 201
        auth_response.json.return_value = {"access_token": "test-token"}
        post.return_value = auth_response

        dag_response = Mock()
        dag_response.ok = True
        dag_response.content = b'{"state":"success"}'
        dag_response.json.return_value = {"state": "success"}
        request.return_value = dag_response

        result = self.client.get_dag_run(
            "lakehouse_agent_pipeline",
            "manual__test123",
        )

        self.assertEqual(result["state"], "success")

        print("PASS: Airflow DAG run status retrieval works.")

    @patch("agent.tools.airflow_client.requests.request")
    @patch("agent.tools.airflow_client.requests.post")
    def test_api_error(self, post, request):
        auth_response = Mock()
        auth_response.status_code = 201
        auth_response.json.return_value = {"access_token": "test-token"}
        post.return_value = auth_response

        error_response = Mock()
        error_response.ok = False
        error_response.status_code = 500
        error_response.text = "Internal Server Error"
        request.return_value = error_response

        with self.assertRaises(AirflowAPIError):
            self.client.list_dags()

        print("PASS: Airflow API errors are handled.")


if __name__ == "__main__":
    print("========== AIRFLOW CLIENT TESTS ==========")
    unittest.main(verbosity=2)
