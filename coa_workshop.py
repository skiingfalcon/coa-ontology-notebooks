# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0
"""COA workshop helper — zero copy/paste discovery + auth.

Everything account-specific is discovered live from SSM Parameter Store and
Secrets Manager using this instance's role. Two token channels exist by design:

* ``web``  — the web app's Cognito client. The REST API only accepts THESE
  tokens (1-hour lifetime; auto-refreshed here).
* ``mcp``  — the dedicated MCP/CLI client. The MCP AgentCore runtime accepts
  these, and they live 24 hours — ideal for long notebook or kiro sessions.

Usage in a notebook::

    from coa_workshop import Session
    coa = Session()
    coa.rest("GET", "/namespaces")
"""

import json
import time
import urllib.parse
import uuid

import boto3
import requests

REGION = boto3.session.Session().region_name or "us-east-1"


class CoaHttpError(RuntimeError):
    """HTTP error from the COA REST API, with the status code and parsed body
    attached so callers can branch on 404/409 instead of parsing message text.
    Subclasses RuntimeError so existing ``except RuntimeError`` blocks still work."""

    def __init__(self, method: str, path: str, status: int, body):
        super().__init__(f"{method} {path} -> {status}: {json.dumps(body)[:400]}")
        self.status = status
        self.body = body


class Session:
    def __init__(self, region: str = REGION, user: str = "admin"):
        """user="admin" (the workshop user) or user="analyst" (the second,
        ungranted identity from the permissions module). Both live in
        the same Secrets Manager secret."""
        self.region = region
        self._ssm = boto3.client("ssm", region_name=region)
        self._sm = boto3.client("secretsmanager", region_name=region)
        self._cognito = boto3.client("cognito-idp", region_name=region)
        self._tokens: dict[str, tuple[str, float]] = {}

        p = lambda name: self._ssm.get_parameter(Name=name)["Parameter"]["Value"]
        self.web_client_id = p("/coa/userpool-client-id")
        self.mcp_client_id = p("/coa/mcp-client-id")
        self.mcp_runtime_arn = p("/coa/mcp/runtime-arn")
        self.api_endpoint = p("/coa-workshop/outputs/CoaApiEndpoint").rstrip("/")
        self.web_app_url = p("/coa-workshop/outputs/CoaWebAppURL")
        creds = json.loads(self._sm.get_secret_value(SecretId="coa-workshop/credentials")["SecretString"])
        key = "" if user == "admin" else f"{user}_"
        self.username, self._password = creds[f"{key}username"], creds[f"{key}password"]

    # ── auth ────────────────────────────────────────────────────────────
    def token(self, channel: str = "web") -> str:
        """Return a cached-or-fresh Cognito ID token for 'web' (REST) or 'mcp'."""
        client_id = {"web": self.web_client_id, "mcp": self.mcp_client_id}[channel]
        cached = self._tokens.get(channel)
        if cached and cached[1] > time.time() + 120:
            return cached[0]
        resp = self._cognito.initiate_auth(
            ClientId=client_id,
            AuthFlow="USER_PASSWORD_AUTH",
            AuthParameters={"USERNAME": self.username, "PASSWORD": self._password},
        )["AuthenticationResult"]
        self._tokens[channel] = (resp["IdToken"], time.time() + resp["ExpiresIn"])
        return resp["IdToken"]

    # ── REST (API Gateway; web-channel tokens ONLY) ─────────────────────
    def rest(self, method: str, path: str, timeout: int = 90, **kwargs):
        resp = requests.request(
            method,
            f"{self.api_endpoint}{path}",
            headers={"Authorization": f"Bearer {self.token('web')}",
                     "Content-Type": "application/json"},
            timeout=timeout,
            **kwargs,
        )
        try:
            body = resp.json()
        except ValueError:
            body = {"raw": resp.text}
        if resp.status_code >= 400:
            raise CoaHttpError(method, path, resp.status_code, body)
        return body

    def ask(self, namespace_id: str, question: str, **options):
        """POST /namespaces/{id}/query and return the result object."""
        payload = {"query": question, **options}
        return self.rest("POST", f"/namespaces/{namespace_id}/query", json=payload)["result"]

    # ── Serve runtime (direct invoke; the channel the web app streams on) ──
    def serve(self, namespace_id: str, question: str, timeout: int = 120, **options):
        """Invoke the serve engine directly (bypassing API Gateway) and return
        the result object. Unlike rest()/ask(), this accepts the engine's FULL
        options surface — e.g. strategy="ontop" | "nl_to_sql" | "best" |
        "ontop_first" | "nl_to_sql_first" to pin the Tier-2 query path.
        The engine streams SSE events; this consumes them to the terminal one.
        """
        arn = self._ssm.get_parameter(Name="/coa/serve/runtime-arn")["Parameter"]["Value"]
        url = (f"https://bedrock-agentcore.{self.region}.amazonaws.com/runtimes/"
               f"{urllib.parse.quote(arn, safe='')}/invocations?qualifier=DEFAULT")
        payload = {"query": question, "namespace": namespace_id, "options": options}
        resp = requests.post(
            url,
            headers={"Authorization": f"Bearer {self.token('web')}",
                     "Content-Type": "application/json",
                     "X-Amzn-Bedrock-AgentCore-Runtime-Session-Id": uuid.uuid4().hex + uuid.uuid4().hex[:8]},
            json=payload, timeout=timeout, stream=True,
        )
        resp.raise_for_status()
        for raw in resp.iter_lines():
            line = raw.decode("utf-8", "replace").strip() if isinstance(raw, bytes) else raw.strip()
            if not line:
                continue
            data = line[6:] if line.startswith("data: ") else line
            try:
                event = json.loads(data)
                if isinstance(event, str):
                    event = json.loads(event)
            except ValueError:
                continue
            if not isinstance(event, dict):
                continue
            if event.get("type") == "done" and isinstance(event.get("payload"), dict):
                return event["payload"].get("result")
            if event.get("type") == "error" and isinstance(event.get("payload"), dict):
                raise RuntimeError(f"serve error: {json.dumps(event['payload'])[:400]}")
            if "result" in event:
                return event["result"]
        raise RuntimeError("serve stream ended without a terminal event")

    # ── MCP (AgentCore runtime; mcp-channel tokens, 24h) ────────────────
    @property
    def mcp_url(self) -> str:
        arn = urllib.parse.quote(self.mcp_runtime_arn, safe="")
        return f"https://bedrock-agentcore.{self.region}.amazonaws.com/runtimes/{arn}/invocations?qualifier=DEFAULT"

    def mcp_client(self):
        """A tiny raw Streamable-HTTP MCP client (teaching aid — real apps use the mcp SDK)."""
        return RawMcpClient(self.mcp_url, lambda: self.token("mcp"))


class RawMcpClient:
    """Minimal MCP-over-Streamable-HTTP client: initialize, list_tools, call_tool."""

    def __init__(self, url: str, token_provider):
        self.url = url
        self._token = token_provider
        self.session_id = None
        self.protocol_version = None
        self._id = 0

    @staticmethod
    def _messages_from_json(value):
        if isinstance(value, list):
            return [item for item in value if isinstance(item, dict)]
        return [value] if isinstance(value, dict) else []

    @classmethod
    def _messages_from_sse(cls, text: str):
        """Parse every JSON message from an SSE response.

        Notifications can precede the JSON-RPC response to our request, so a
        Streamable HTTP client must inspect the whole event stream rather than
        return the first ``data:`` line.
        """
        messages = []
        data_lines = []

        def finish_event():
            if not data_lines:
                return
            raw = "\n".join(data_lines)
            data_lines.clear()
            try:
                messages.extend(cls._messages_from_json(json.loads(raw)))
            except json.JSONDecodeError as exc:
                raise RuntimeError(f"invalid JSON in MCP SSE event: {raw[:300]!r}") from exc

        for line in text.splitlines():
            if not line:
                finish_event()
            elif line.startswith("data:"):
                data_lines.append(line[5:].lstrip())
        finish_event()
        return messages

    @staticmethod
    def _matching_response(messages, request_id):
        for message in messages:
            if message.get("id") != request_id:
                continue
            if "error" in message:
                error = message["error"]
                if isinstance(error, dict):
                    code = error.get("code")
                    detail = error.get("message", error)
                    data = error.get("data")
                    suffix = f"; data={json.dumps(data, default=str)[:300]}" if data is not None else ""
                    raise RuntimeError(f"MCP JSON-RPC error {code}: {detail}{suffix}")
                raise RuntimeError(f"MCP JSON-RPC error: {error}")
            if "result" not in message:
                raise RuntimeError(f"MCP response id {request_id!r} has neither result nor error")
            return message
        return None

    def _post(self, payload: dict, request_id=None, expect_response: bool = True):
        headers = {
            "Authorization": f"Bearer {self._token()}",
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if self.session_id:
            headers["mcp-session-id"] = self.session_id
        if self.protocol_version:
            headers["mcp-protocol-version"] = self.protocol_version
        resp = requests.post(self.url, headers=headers, json=payload, timeout=120)
        resp.raise_for_status()
        if sid := resp.headers.get("mcp-session-id"):
            self.session_id = sid
        if not expect_response:
            return None

        body = resp.text.strip()
        if not body:
            raise RuntimeError(f"empty MCP response (HTTP {resp.status_code}) for request id {request_id!r}")

        content_type = resp.headers.get("content-type", "").lower()
        try:
            if "text/event-stream" in content_type or any(
                line.startswith("data:") for line in body.splitlines()
            ):
                messages = self._messages_from_sse(body)
            else:
                messages = self._messages_from_json(json.loads(body))
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"MCP response was neither SSE nor JSON-RPC: {body[:300]!r}") from exc

        response = self._matching_response(messages, request_id)
        if response is None:
            observed = [message.get("id") for message in messages if "id" in message]
            raise RuntimeError(
                f"MCP response stream ended without JSON-RPC id {request_id!r}; "
                f"response ids seen: {observed}"
            )
        return response

    def _rpc(self, method: str, params: dict | None = None, notification: bool = False):
        payload = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = params
        request_id = None
        if not notification:
            self._id += 1
            request_id = self._id
            payload["id"] = request_id
        return self._post(
            payload,
            request_id=request_id,
            expect_response=not notification,
        )

    def initialize(self):
        response = self._rpc("initialize", {
            "protocolVersion": "2025-03-26",
            "capabilities": {},
            "clientInfo": {"name": "coa-workshop-notebook", "version": "1.0"},
        })
        result = response.get("result")
        if not isinstance(result, dict):
            raise RuntimeError("MCP initialize returned no result object")
        negotiated = result.get("protocolVersion")
        if not isinstance(negotiated, (str, int)) or not str(negotiated):
            raise RuntimeError("MCP initialize returned no protocolVersion")
        self.protocol_version = str(negotiated)
        self._rpc("notifications/initialized", notification=True)
        return result["serverInfo"]

    def list_tools(self):
        return self._rpc("tools/list")["result"]["tools"]

    def call_tool(self, name: str, arguments: dict):
        result = self._rpc("tools/call", {"name": name, "arguments": arguments})["result"]
        if result.get("isError"):
            raise RuntimeError(result["content"][0]["text"][:500])
        text = result["content"][0]["text"]
        try:
            return json.loads(text)
        except ValueError:
            return text


def discover_namespace(coa: Session, name: str = "anycompany") -> str:
    """Return the namespaceId for the prepared workshop namespace."""
    for ns in coa.rest("GET", "/namespaces")["namespaces"]:
        if ns["name"] == name:
            return ns["namespaceId"]
    raise LookupError(
        f"prepared namespace '{name}' not found — ask the facilitator to verify the event bootstrap"
    )
