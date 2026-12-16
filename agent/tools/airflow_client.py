import os
from datetime import datetime, timezone
from urllib.parse import quote

import requests


class AirflowAPIError(RuntimeError):
    """Raised when an Airflow API request fails."""


class AirflowClient:
    def __init__(self):
        self.base_url = os.environ["AIRFLOW_API_URL"].rstrip("/")
        self.username = os.environ["AIRFLOW_API_USERNAME"]
        self.password = os.environ["AIRFLOW_API_PASSWORD"]
        self.timeout = 30

    def _get_token(self):
        response = requests.post(
            f"{self.base_url}/auth/token",
            json={
                "username": self.username,
                "password": self.password,
            },
            timeout=self.timeout,
        )

        if response.status_code != 201:
            raise AirflowAPIError(
                f"Airflow authentication failed: " f"HTTP {response.status_code}"
            )

        return response.json()["access_token"]

    def _request(self, method, endpoint, **kwargs):
        token = self._get_token()

        headers = kwargs.pop("headers", {})
        headers["Authorization"] = f"Bearer {token}"

        response = requests.request(
            method,
            f"{self.base_url}{endpoint}",
            headers=headers,
            timeout=self.timeout,
            **kwargs,
        )

        if not response.ok:
            raise AirflowAPIError(
                f"Airflow API request failed: "
                f"{method} {endpoint} "
                f"returned HTTP {response.status_code}: "
                f"{response.text[:500]}"
            )

        return response.json() if response.content else {}

    def list_dags(self, limit=100):
        response = self._request(
            "GET",
            f"/api/v2/dags?limit={limit}",
        )

        if not isinstance(response, dict):
            raise AirflowAPIError("Invalid Airflow DAG list response.")

        dags = response.get("dags", [])

        if not isinstance(dags, list):
            raise AirflowAPIError("Airflow DAG list is not a valid list.")

        return [
            dag["dag_id"] for dag in dags if isinstance(dag, dict) and dag.get("dag_id")
        ]

    def trigger_dag(self, dag_id, dag_run_id, conf):
        logical_date = datetime.now(timezone.utc).isoformat()

        payload = {
            "dag_run_id": dag_run_id,
            "logical_date": logical_date,
            "conf": conf,
        }

        return self._request(
            "POST",
            f"/api/v2/dags/{quote(dag_id, safe='')}/dagRuns",
            json=payload,
        )

    def get_dag_run(self, dag_id, dag_run_id):
        return self._request(
            "GET",
            f"/api/v2/dags/{quote(dag_id, safe='')}"
            f"/dagRuns/{quote(dag_run_id, safe='')}",
        )
