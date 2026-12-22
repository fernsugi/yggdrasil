"""openai-logprobs backend.

Asks an OpenAI-compatible chat server (vLLM, llama.cpp server, Ollama) for ONE
token with top log probabilities. The options are shown with letter labels. The
probability of each letter becomes the probability of its option.

Tested against a mock server (ml/tests). Not tested against a real model server.
"""

from __future__ import annotations

import http.client
import json
import math
import urllib.error
import urllib.request

from .. import prompt as P
from ..contract import Question
from . import BackendError, Scored, Scorer

_FLOOR = 1e-9  # a label that is not in the top list gets a tiny share


def _count(usage, key: str) -> int:
    """A token count from the reply, or 0 when it is missing or odd."""
    value = usage.get(key) if isinstance(usage, dict) else None
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    return 0


class OpenAILogprobsScorer(Scorer):
    name = "openai-logprobs"
    max_options = len(P.LABELS)  # one letter label per option

    def __init__(
        self,
        base_url: str,
        model: str,
        api_key: str | None = None,
        top_logprobs: int = 20,
        timeout: float = 60.0,
    ) -> None:
        self.url = base_url.rstrip("/") + "/chat/completions"
        self.model = model
        self.api_key = api_key
        self.top_logprobs = top_logprobs
        self.timeout = timeout

    def _post(self, payload: dict) -> dict:
        headers = {"Content-Type": "application/json"}
        if self.api_key:
            headers["Authorization"] = f"Bearer {self.api_key}"
        req = urllib.request.Request(
            self.url, json.dumps(payload).encode("utf-8"), headers, method="POST"
        )
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            raise BackendError(f"model server answered {e.code}") from None
        except (OSError, http.client.HTTPException, ValueError, RecursionError) as e:
            raise BackendError(f"model server failed: {type(e).__name__}") from None

    def score(self, state: str, question: Question) -> Scored:
        payload = {
            "model": self.model,
            "messages": [
                {"role": "system", "content": P.SYSTEM},
                {"role": "user", "content": P.user_text(state, question.prompt, question.options)},
            ],
            "max_tokens": 1,
            "temperature": 0,
            "logprobs": True,
            "top_logprobs": self.top_logprobs,
        }
        data = self._post(payload)
        try:
            content = data["choices"][0]["logprobs"]["content"]
            top = content[0]["top_logprobs"]
            masses = self.label_masses(top, len(question.options))
        except (KeyError, IndexError, TypeError, ValueError, AttributeError, OverflowError):
            raise BackendError("model server reply has no usable logprobs") from None
        usage = data.get("usage")
        return Scored(masses, _count(usage, "prompt_tokens"), _count(usage, "completion_tokens"))

    @staticmethod
    def label_masses(top: list[dict], n_options: int) -> list[float]:
        """Turn top logprobs into one weight per option label."""
        labels = [P.label(i) for i in range(n_options)]
        mass = dict.fromkeys(labels, 0.0)
        for entry in top:
            tok = str(entry["token"]).strip()
            if tok in mass:
                mass[tok] += math.exp(float(entry["logprob"]))
        if not any(mass.values()):
            raise BackendError("none of the option labels is in the top logprobs")
        return [max(mass[lab], _FLOOR) for lab in labels]
