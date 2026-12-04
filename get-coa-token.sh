#!/usr/bin/env bash
# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: MIT-0
# Print a fresh Cognito ID token. Usage: get-coa-token.sh [web|mcp]
#   web  -> the web app client (REQUIRED for the REST API; 1h lifetime)
#   mcp  -> the MCP/CLI client (REQUIRED for the MCP runtime; 24h lifetime)
set -euo pipefail
CHANNEL="${1:-mcp}"
REGION="${AWS_REGION:-us-east-1}"
case "$CHANNEL" in
  web) CLIENT_PARAM=/coa/userpool-client-id ;;
  mcp) CLIENT_PARAM=/coa/mcp-client-id ;;
  *) echo "usage: $0 [web|mcp]" >&2; exit 1 ;;
esac
CLIENT_ID="$(aws ssm get-parameter --name "$CLIENT_PARAM" --region "$REGION" --query Parameter.Value --output text)"
# The password never enters any process's argv: `--auth-parameters PASSWORD=...`
# is world-readable in the process table for the life of the call. It reaches the
# CLI as --cli-input-json from a mktemp file (0600, atomically created, on this
# AMI /tmp is tmpfs so the bytes never touch disk), deleted on every exit path.
# A file rather than file:///dev/stdin because the CLI cannot read a special
# file: measured on aws-cli 2.34 (2026-09-03), /dev/stdin in any shape -- pipe,
# redirect, here-string -- fails with "Invalid JSON received"; only a regular
# file reaches the API.
CIJ="$(mktemp)"
trap 'rm -f "$CIJ"' EXIT
aws secretsmanager get-secret-value --secret-id coa-workshop/credentials \
    --region "$REGION" --query SecretString --output text \
  | CLIENT_ID="$CLIENT_ID" python3 -c '
import json, os, sys
creds = json.load(sys.stdin)
json.dump({
    "ClientId": os.environ["CLIENT_ID"],
    "AuthFlow": "USER_PASSWORD_AUTH",
    "AuthParameters": {"USERNAME": creds["username"], "PASSWORD": creds["password"]},
}, sys.stdout)' > "$CIJ"
aws cognito-idp initiate-auth --region "$REGION" \
    --cli-input-json "file://$CIJ" \
    --query AuthenticationResult.IdToken --output text
