import hashlib
import os
import re
import subprocess
from pathlib import Path

HADOOP_HOME = Path("/Applications/hadoop-3.4.0")
HDFS_BIN = HADOOP_HOME / "bin" / "hdfs"
HADOOP_CONF = HADOOP_HOME / "etc" / "hadoop"

STAGING_ROOT = "/lakehouse/staging/agent_runs"


class HDFSClientError(RuntimeError):
    """Raised when an HDFS operation fails."""


def _run_hdfs(arguments, check=True):
    env = os.environ.copy()
    env["HADOOP_HOME"] = str(HADOOP_HOME)
    env["HADOOP_CONF_DIR"] = str(HADOOP_CONF)

    result = subprocess.run(
        [str(HDFS_BIN), "dfs", *arguments],
        capture_output=True,
        text=True,
        env=env,
        timeout=300,
    )

    if check and result.returncode != 0:
        raise HDFSClientError(f"HDFS command failed: {result.stderr.strip()[:1000]}")

    return result


def _validate_run_id(run_id):
    if not isinstance(run_id, str):
        raise ValueError("run_id must be a string.")

    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,100}", run_id):
        raise ValueError("run_id contains unsupported characters.")

    return run_id


def _calculate_hdfs_sha256(hdfs_path):
    env = os.environ.copy()
    env["HADOOP_HOME"] = str(HADOOP_HOME)
    env["HADOOP_CONF_DIR"] = str(HADOOP_CONF)

    process = subprocess.Popen(
        [str(HDFS_BIN), "dfs", "-cat", hdfs_path],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=env,
    )

    digest = hashlib.sha256()

    try:
        while True:
            chunk = process.stdout.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)

        stderr = process.stderr.read()
        return_code = process.wait(timeout=300)

        if return_code != 0:
            raise HDFSClientError(
                f"Unable to read HDFS file: {stderr.decode(errors='replace')[:1000]}"
            )

    finally:
        if process.stdout:
            process.stdout.close()
        if process.stderr:
            process.stderr.close()

    return digest.hexdigest()


def stage_input_file(
    input_path,
    inspected_path,
    expected_sha256,
    run_id,
):
    """
    Upload an inspected local file to a unique HDFS run directory
    and verify its SHA-256 after upload.
    """

    if not HDFS_BIN.is_file():
        raise HDFSClientError(f"HDFS executable not found: {HDFS_BIN}")

    if not HADOOP_CONF.is_dir():
        raise HDFSClientError(f"Hadoop configuration not found: {HADOOP_CONF}")

    run_id = _validate_run_id(run_id)

    local_path = Path(input_path).resolve(strict=True)
    inspected = Path(inspected_path).resolve(strict=True)

    if not local_path.is_file():
        raise ValueError("Input path must reference a file.")

    if local_path != inspected:
        raise ValueError("Input path differs from the inspected file.")

    if not re.fullmatch(r"[a-fA-F0-9]{64}", expected_sha256 or ""):
        raise ValueError("Invalid expected SHA-256 fingerprint.")

    local_digest = hashlib.sha256()

    with local_path.open("rb") as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b""):
            local_digest.update(chunk)

    if local_digest.hexdigest().lower() != expected_sha256.lower():
        raise HDFSClientError(
            "Local input SHA-256 differs from the original inspection."
        )

    hdfs_directory = f"{STAGING_ROOT}/{run_id}"
    hdfs_path = f"{hdfs_directory}/{local_path.name}"

    exists = _run_hdfs(["-test", "-e", hdfs_path], check=False)

    if exists.returncode == 0:
        raise HDFSClientError(
            f"Refusing to overwrite an existing HDFS input: {hdfs_path}"
        )

    if exists.returncode not in (0, 1):
        raise HDFSClientError("Unable to check whether the HDFS path exists.")

    _run_hdfs(["-mkdir", "-p", hdfs_directory])

    _run_hdfs(["-put", str(local_path), hdfs_path])

    remote_digest = _calculate_hdfs_sha256(hdfs_path)

    if remote_digest.lower() != expected_sha256.lower():
        raise HDFSClientError(
            "Uploaded HDFS input SHA-256 does not match the inspected file."
        )

    return {
        "status": "SUCCESS",
        "local_path": str(local_path),
        "hdfs_path": f"hdfs://host.docker.internal:9000{hdfs_path}",
        "sha256": remote_digest,
        "run_id": run_id,
        "message": "Input uploaded to HDFS and SHA-256 verified.",
    }
