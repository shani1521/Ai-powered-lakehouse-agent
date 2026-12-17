import os
import time

from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import requests
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env", override=False)


class AirflowAPIError(RuntimeError):
    """Raised when an Airflow API request fails."""


class AirflowClient:

    def __init__(self):
        self.base_url = os.environ["AIRFLOW_API_URL"].rstrip("/")
        self.username = os.environ["AIRFLOW_API_USERNAME"]
        self.password = os.environ["AIRFLOW_API_PASSWORD"]
        self.timeout = 30
        self.retry_attempts = 3
        self.retry_backoff_seconds = 1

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
                f"Airflow authentication failed: HTTP {response.status_code}"
            )

        return response.json()["access_token"]

    def _request(self, method, endpoint, **kwargs):
        method = method.upper()
        attempts = self.retry_attempts if method == "GET" else 1
        headers = kwargs.pop("headers", {})

        for attempt in range(attempts):
            try:
                token = self._get_token()

                request_headers = dict(headers)
                request_headers["Authorization"] = f"Bearer {token}"

                response = requests.request(
                    method,
                    f"{self.base_url}{endpoint}",
                    headers=request_headers,
                    timeout=self.timeout,
                    **kwargs,
                )

                if method == "GET" and response.status_code >= 500:
                    if attempt < attempts - 1:
                        delay = self.retry_backoff_seconds * (2**attempt)
                        print(
                            f"Airflow returned HTTP {response.status_code}. "
                            f"Retrying in {delay} seconds "
                            f"(attempt {attempt + 2}/{attempts})."
                        )
                        time.sleep(delay)
                        continue

                if not response.ok:
                    raise AirflowAPIError(
                        f"Airflow API request failed: "
                        f"{method} {endpoint} "
                        f"returned HTTP {response.status_code}: "
                        f"{response.text[:500]}"
                    )

                return response.json() if response.content else {}

            except requests.exceptions.RequestException as exc:
                if method != "GET" or attempt >= attempts - 1:
                    if method == "GET":
                        raise AirflowAPIError(
                            f"Airflow connection failed after "
                            f"{attempt + 1} attempt(s): {exc}"
                        ) from exc
                    raise

                delay = self.retry_backoff_seconds * (2**attempt)
                print(
                    f"Temporary Airflow connection error. "
                    f"Retrying in {delay} seconds "
                    f"(attempt {attempt + 2}/{attempts})."
                )
                time.sleep(delay)

        raise AirflowAPIError("Airflow request failed after all retry attempts.")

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

    def get_task_logs(
        self,
        dag_id,
        dag_run_id,
        task_id,
        try_number=1,
    ):
        """Retrieve logs for a specific Airflow task attempt."""

        endpoint = (
            f"/api/v2/dags/{quote(dag_id, safe='')}"
            f"/dagRuns/{quote(dag_run_id, safe='')}"
            f"/taskInstances/{quote(task_id, safe='')}"
            f"/logs/{try_number}"
        )

        response = self._request("GET", endpoint)

        if not isinstance(response, dict):
            raise AirflowAPIError("Invalid Airflow task log response.")

        return response
