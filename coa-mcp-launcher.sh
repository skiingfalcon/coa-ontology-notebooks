#!/usr/bin/env bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0
# stdio <-> Streamable-HTTP bridge for agent clients (kiro-cli).
# Mints a fresh 24h MCP-channel token on every launch, then execs mcp-proxy from
# the workshop venv, whose ce-requirements.txt lock pins mcp-proxy==0.12.0 and
# mcp==1.30.0 with hashes (mcp-proxy 0.12.0 only constrains `mcp>=1.17.0`, and
# mcp 2.x removes the `request_ctx` import it needs). Resolving with uvx on every
# launch — the previous shape — re-ran a network dependency resolution outside
# the sealed lock each time an agent started; the venv install runs once at
# bootstrap under --require-hashes and is what the asset manifest vouches for.
#
# The token reaches mcp-proxy through the API_ACCESS_TOKEN environment variable
# (read at startup and sent as `Authorization: Bearer <token>`), not through
# argv: /proc/<pid>/cmdline is world-readable for the life of this long-running
# process, while the environment of a running process is owner-only.
set -euo pipefail
REGION="${AWS_REGION:-us-east-1}"
HERE="$(cd "$(dirname "$0")" && pwd)"

TOKEN="$(bash "$HERE/get-coa-token.sh" mcp)"
RUNTIME_ARN="$(aws ssm get-parameter --name /coa/mcp/runtime-arn --region "$REGION" --query Parameter.Value --output text)"
ENC_ARN="$(python3 -c "import urllib.parse,sys; print(urllib.parse.quote(sys.argv[1], safe=''))" "$RUNTIME_ARN")"
MCP_URL="https://bedrock-agentcore.$REGION.amazonaws.com/runtimes/$ENC_ARN/invocations?qualifier=DEFAULT"

MCP_PROXY="$HERE/.venv/bin/mcp-proxy"
[ -x "$MCP_PROXY" ] || { echo "FATAL: $MCP_PROXY not found — the workshop venv (ce-requirements.txt, installed at bootstrap) provides it" >&2; exit 1; }
API_ACCESS_TOKEN="$TOKEN" exec "$MCP_PROXY" --transport streamablehttp "$MCP_URL"
