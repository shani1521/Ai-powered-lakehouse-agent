import re
import json
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_LOG_DIRECTORY = Path("data/logs/pipeline_runs")


def utc_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat()


def write_execution_log(
    run_id: str,
    record: dict,
    log_directory: str | Path = DEFAULT_LOG_DIRECTORY,
) -> str:
    """Persist one JSON execution record per pipeline run."""

    if not isinstance(run_id, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", run_id):
        raise ValueError("A valid run_id is required.")

    if not isinstance(record, dict):
        raise ValueError("Execution log record must be a dictionary.")

    log_dir = Path(log_directory)
    log_dir.mkdir(parents=True, exist_ok=True)

    log_path = log_dir / f"{run_id}.json"
    temporary_path = log_dir / f".{run_id}.tmp"

    payload = {
        "run_id": run_id,
        "logged_at": utc_timestamp(),
        **record,
    }

    try:
        with temporary_path.open("w", encoding="utf-8") as file:
            json.dump(payload, file, indent=4, default=str)
            file.flush()

        temporary_path.replace(log_path)

    finally:
        if temporary_path.exists():
            temporary_path.unlink()

    return str(log_path)


def read_execution_log(
    run_id: str,
    log_directory: str | Path = DEFAULT_LOG_DIRECTORY,
) -> dict:
    """Retrieve a previously saved execution record."""

    if not isinstance(run_id, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", run_id):
        raise ValueError("A valid run_id is required.")

    log_path = Path(log_directory) / f"{run_id}.json"

    if not log_path.is_file():
        raise FileNotFoundError(f"No execution log found for run: {run_id}")

    with log_path.open("r", encoding="utf-8") as file:
        record = json.load(file)

    if not isinstance(record, dict):
        raise ValueError("Execution log contains an invalid record.")

    return record
