"""Tiny helpers that call the AWS CLI (already installed and configured on your laptop)."""
import json
import shutil
import subprocess
import sys

STACK = "p42-lost-found"
REGION = "ap-south-1"


def aws(*args):
    exe = shutil.which("aws")
    if not exe:
        sys.exit("AWS CLI not found. Install AWS CLI v2 and run 'aws configure' first.")
    proc = subprocess.run([exe, *args, "--region", REGION], capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr.strip() or proc.stdout.strip())
    return proc.stdout.strip()


def stack_outputs(stack=STACK):
    raw = aws("cloudformation", "describe-stacks", "--stack-name", stack, "--query", "Stacks[0].Outputs",
              "--output", "json")
    return {o["OutputKey"]: o["OutputValue"] for o in json.loads(raw)}


def get_token(client_id, email, password):
    """Sign in to Cognito and return the ID token (valid for 1 hour)."""
    return aws("cognito-idp", "initiate-auth", "--auth-flow", "USER_PASSWORD_AUTH", "--client-id", client_id,
               "--auth-parameters", "USERNAME=%s,PASSWORD=%s" % (email, password),
               "--query", "AuthenticationResult.IdToken", "--output", "text")
