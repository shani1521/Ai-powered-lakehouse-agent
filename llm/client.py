import os

import requests

LM_STUDIO_BASE_URL = os.getenv(
    "LM_STUDIO_BASE_URL",
    "http://localhost:1234/v1",
).rstrip("/")

MODEL_NAME = os.getenv(
    "LM_STUDIO_MODEL",
    "qwen2.5-coder-3b-instruct-mlx",
)

CHAT_ENDPOINT = f"{LM_STUDIO_BASE_URL}/chat/completions"


def ask_qwen(
    prompt: str,
    system_prompt: str = ("You are a helpful AI data engineering assistant."),
) -> str:
    """
    Send a prompt to the locally running Qwen model through
    LM Studio's OpenAI-compatible Chat Completions API.
    """
    if not isinstance(prompt, str) or not prompt.strip():
        raise ValueError("Prompt must be a non-empty string.")

    payload = {
        "model": MODEL_NAME,
        "messages": [
            {
                "role": "system",
                "content": system_prompt,
            },
            {
                "role": "user",
                "content": prompt,
            },
        ],
        "temperature": 0.1,
        "stream": False,
    }

    try:
        response = requests.post(
            CHAT_ENDPOINT,
            json=payload,
            timeout=120,
        )
        response.raise_for_status()

    except requests.exceptions.ConnectionError as error:
        raise RuntimeError(
            "Cannot connect to LM Studio. " "Make sure its local server is running."
        ) from error

    except requests.exceptions.Timeout as error:
        raise RuntimeError("Qwen request timed out after 120 seconds.") from error

    except requests.exceptions.HTTPError as error:
        raise RuntimeError(
            f"LM Studio returned HTTP {response.status_code}: " f"{response.text[:500]}"
        ) from error

    result = response.json()

    choices = result.get("choices", [])

    if not choices:
        raise ValueError("Qwen returned no completion choices.")

    message = choices[0].get("message", {})
    content = message.get("content", "")

    if isinstance(content, list):
        content = "".join(
            item.get("text", "") for item in content if isinstance(item, dict)
        )

    if not isinstance(content, str) or not content.strip():
        raise ValueError("Qwen returned an empty assistant response.")

    return content.strip()


if __name__ == "__main__":
    answer = ask_qwen(
        "Explain the Bronze, Silver and Gold layers " "in a data lakehouse."
    )

    print("\n========== QWEN RESPONSE ==========")
    print(answer)
