from llm.client import ask_qwen

prompt = """
You are an AI Data Engineer.

Explain what happens when a CSV file enters
a Bronze, Silver and Gold data pipeline.

Give a short answer.
"""

answer = ask_qwen(prompt)

print("\n========== LOCAL QWEN TEST ==========")
print(answer)
