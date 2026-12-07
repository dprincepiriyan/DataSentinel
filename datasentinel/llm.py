"""The only file that talks to the model: any OpenAI-compatible chat endpoint (Ollama locally by default).

    LLM_BASE_URL  default http://localhost:11434/v1   (Ollama)
    LLM_MODEL     default qwen3:8b
    LLM_API_KEY   default "ollama" (ignored by Ollama, needed by hosted endpoints)
"""
import os

import httpx

BASE_URL = os.environ.get("LLM_BASE_URL", "http://localhost:11434/v1").rstrip("/")
MODEL = os.environ.get("LLM_MODEL", "qwen3:8b")
API_KEY = os.environ.get("LLM_API_KEY", "ollama")
TIMEOUT = 600  # seconds; a local model on CPU is slow
# At temperature 0 a thinking model can repeat itself endlessly; the fixed seed keeps runs comparable, the cap stops runaways
SAMPLING = {"temperature": 0.6, "top_p": 0.95, "seed": 0, "max_tokens": 4096}


def chat(messages: list[dict], tools: list[dict]) -> tuple[dict, int]:
    """Return (assistant message, tokens used)."""
    response = httpx.post(
        f"{BASE_URL}/chat/completions",
        headers={"Authorization": f"Bearer {API_KEY}"},
        json={"model": MODEL, "messages": messages, "tools": tools, **SAMPLING},
        timeout=TIMEOUT,
    )
    response.raise_for_status()
    body = response.json()
    return body["choices"][0]["message"], body.get("usage", {}).get("total_tokens", 0)


def available() -> bool:
    """The endpoint is up and actually has the model (a running Ollama may not have downloaded it)."""
    try:
        response = httpx.get(f"{BASE_URL}/models", headers={"Authorization": f"Bearer {API_KEY}"}, timeout=5)
        response.raise_for_status()
    except httpx.HTTPError:
        return False
    return any(m["id"] == MODEL or m["id"].endswith(f"/{MODEL}") for m in response.json().get("data") or [])
