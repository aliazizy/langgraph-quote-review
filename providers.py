"""Optional live proposal adapter. Offline evaluations never instantiate this."""
import json
import os
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from workflow import TransientProviderError


class OpenAIProposal:
    retry_interval = 0.5

    def __init__(self):
        self.key = os.environ.get("OPENAI_API_KEY")
        self.model = os.environ.get("OPENAI_MODEL")
        if not self.key or not self.model:
            raise ValueError("Live mode requires OPENAI_API_KEY and an explicit OPENAI_MODEL")

    def propose(self, request: dict) -> dict:
        schema = {"type": "object", "properties": {
            "tool": {"type": "string", "enum": ["lookup_rate"]},
            "destination": {"type": "string", "enum": ["London", "Paris", "Rome"]}},
            "required": ["tool", "destination"], "additionalProperties": False}
        payload = {"model": self.model, "messages": [
            {"role": "system", "content": "Propose lookup_rate for the confirmed destination. Do not calculate money, modify the request, approve a quote or infer a tenant."},
            {"role": "user", "content": json.dumps(request)}],
            "response_format": {"type": "json_schema", "json_schema": {
                "name": "rate_lookup_proposal", "strict": True, "schema": schema}}}
        req = Request("https://api.openai.com/v1/chat/completions", data=json.dumps(payload).encode(),
                      headers={"Authorization": "Bearer " + self.key, "Content-Type": "application/json"})
        try:
            with urlopen(req, timeout=10) as response:
                data = json.load(response)
        except HTTPError as error:
            if error.code in {429, 500, 502, 503, 504}:
                raise TransientProviderError("Model provider temporarily unavailable") from None
            raise ValueError(f"Model provider rejected request (HTTP {error.code})") from None
        except (URLError, TimeoutError):
            raise TransientProviderError("Model provider transport timeout or failure") from None
        message = data["choices"][0]["message"]
        if message.get("refusal") or not message.get("content"):
            raise ValueError("Model refused or returned no structured proposal")
        return json.loads(message["content"])
