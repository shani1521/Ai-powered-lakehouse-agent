import requests

LM_STUDIO_URL = "http://localhost:1234/api/v1/chat"
MODEL_NAME = "qwen2.5-coder-3b-instruct-mlx"


def ask_qwen(
    prompt: str, system_prompt: str = "You are a helpful AI data engineering assistant."
) -> str:
    """
    Send a prompt to the locally running Qwen model.
    """

    payload = {"model": MODEL_NAME, "system_prompt": system_prompt, "input": prompt}

    try:
        response = requests.post(LM_STUDIO_URL, json=payload, timeout=120)

        response.raise_for_status()
        result = response.json()

        # Extract the assistant's message
        for item in result.get("output", []):
            if item.get("type") == "message":
                return item.get("content", "")

        raise ValueError("No assistant message found in Qwen response.")

    except requests.exceptions.ConnectionError:
        raise RuntimeError(
            "Cannot connect to LM Studio. Make sure its local server is running."
        )


if __name__ == "__main__":
    answer = ask_qwen("Explain the Bronze, Silver and Gold layers in a data lakehouse.")

    print("\n========== QWEN RESPONSE ==========")
    print(answer)
