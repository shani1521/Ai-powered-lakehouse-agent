import json
import re

from agent.state import AgentState
from llm.client import ask_qwen


ALLOWED_FUNCTIONS = {"count", "sum", "avg", "min", "max"}
ALLOWED_LAYERS = {"silver", "gold"}

SYSTEM_PROMPT = """
You are an expert AI data engineer interpreting data pipeline requests.

Translate the user's request into a precise normalized pipeline instruction
using only the supplied dataset schema.

Rules:
1. Never invent dataset columns.
2. Preserve every explicit user requirement.
3. Identify requested Silver transformations.
4. Identify Gold grouping columns and aggregation metrics.
5. Use only these aggregation functions: count, sum, avg, min, max.
6. Do not generate Python, SQL, Spark code, or executable instructions.
7. Do not add transformations that the user did not request.
8. Return exactly one valid JSON object, without Markdown fences.

Required JSON structure:
{
  "normalized_request": "A clear, complete natural-language version.",
  "requirements": [
    {
      "layer": "silver or gold",
      "operation": "operation name",
      "columns": ["dataset column names"],
      "function": "count, sum, avg, min, max, or null",
      "group_by_columns": ["dataset column names"]
    }
  ]
}

For requirements that do not need a function or grouping columns,
use null or an empty list.
"""


def extract_json_object(response: str) -> dict:
    if not isinstance(response, str) or not response.strip():
        raise ValueError("Qwen returned an empty response.")

    cleaned = response.strip()

    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned)
        cleaned = re.sub(r"\s*```$", "", cleaned)

    decoder = json.JSONDecoder()
    start = cleaned.find("{")

    if start == -1:
        raise ValueError("Qwen response does not contain a JSON object.")

    result, _ = decoder.raw_decode(cleaned[start:])

    if not isinstance(result, dict):
        raise ValueError("Qwen response must contain a JSON object.")

    return result


def interpretation_node(state: AgentState) -> dict:
    user_request = state.get("user_request", "").strip()

    if not user_request:
        return {
            "error": "Cannot interpret an empty user request.",
            "interpretation_status": "FAILED",
        }

    profiling = state.get("profiling", {})
    profile = profiling.get("profile", profiling)
    columns = profile.get("columns", {})

    if not isinstance(columns, dict) or not columns:
        return {
            "error": "Cannot interpret the request without a valid dataset schema.",
            "interpretation_status": "FAILED",
        }

    schema = {
        column: (
            details.get("data_type", "unknown")
            if isinstance(details, dict)
            else "unknown"
        )
        for column, details in columns.items()
    }

    prompt = f"""
Interpret this data pipeline request.

DATASET:
{state.get('file_path', 'Unknown file')}

DATASET SCHEMA:
{json.dumps(schema, indent=2)}

USER REQUEST:
{user_request}

Return the required JSON object.
"""

    try:
        response = ask_qwen(
            prompt=prompt,
            system_prompt=SYSTEM_PROMPT,
        )

        interpretation = extract_json_object(response)

        normalized_request = interpretation.get("normalized_request")
        requirements = interpretation.get("requirements")

        if not isinstance(normalized_request, str) or not normalized_request.strip():
            raise ValueError("Qwen did not provide a valid normalized_request.")

        if not isinstance(requirements, list):
            raise ValueError("Qwen did not provide a valid requirements list.")

        available_columns = {column.lower() for column in columns}

        for requirement in requirements:
            if not isinstance(requirement, dict):
                raise ValueError("Qwen returned an invalid requirement.")

            layer = requirement.get("layer")
            operation = requirement.get("operation")
            requested_columns = requirement.get("columns", [])
            group_columns = requirement.get("group_by_columns", [])
            function = requirement.get("function")

            if layer not in ALLOWED_LAYERS:
                raise ValueError("Qwen returned an unsupported pipeline layer.")

            if not isinstance(operation, str) or not operation.strip():
                raise ValueError("Qwen returned an invalid operation name.")

            if not isinstance(requested_columns, list):
                raise ValueError("Qwen returned invalid requirement columns.")

            if not isinstance(group_columns, list):
                raise ValueError("Qwen returned invalid grouping columns.")

            if function is not None:
                if not isinstance(function, str) or function.lower() not in ALLOWED_FUNCTIONS:
                    raise ValueError("Qwen returned an unsupported aggregation function.")

            if function is not None and layer != "gold":
                raise ValueError("Aggregation functions are only allowed in the Gold layer.")

            for column in requested_columns + group_columns:
                if (
                    not isinstance(column, str)
                    or column.lower() not in available_columns
                ):
                    raise ValueError(
                        f"Qwen referenced a column that does not exist: {column}"
                    )

        return {
            "interpreted_intent": interpretation,
            "generation_request": normalized_request.strip(),
            "interpretation_status": "PASSED",
            "interpretation_error": None,
        }

    except Exception as error:
        return {
            "interpretation_status": "FAILED",
            "interpretation_error": str(error),
            "error": f"Qwen request interpretation failed: {error}",
        }
