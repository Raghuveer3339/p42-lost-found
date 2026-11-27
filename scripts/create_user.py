"""Create a Cognito user that is in both the 'user' and 'admin' groups.

    python scripts/create_user.py --email you@example.com
"""
import argparse
import getpass
import os
import sys

sys.path.insert(0, os.path.dirname(__file__))
import awscli  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--email", required=True)
    ap.add_argument("--password", help="min 8 chars with upper, lower and a digit (asked if omitted)")
    ap.add_argument("--stack", default=awscli.STACK)
    args = ap.parse_args()
    password = args.password or getpass.getpass("Choose a password (8+ chars, upper, lower, digit): ")
    pool = awscli.stack_outputs(args.stack)["UserPoolId"]

    try:
        awscli.aws("cognito-idp", "admin-create-user", "--user-pool-id", pool, "--username", args.email,
                   "--user-attributes", "Name=email,Value=" + args.email, "Name=email_verified,Value=true",
                   "--message-action", "SUPPRESS")
        print("user created")
    except RuntimeError as exc:
        if "UsernameExistsException" not in str(exc):
            raise
        print("user already exists, updating password and groups")
    awscli.aws("cognito-idp", "admin-set-user-password", "--user-pool-id", pool, "--username", args.email,
               "--password", password, "--permanent")
    for group in ("user", "admin"):
        awscli.aws("cognito-idp", "admin-add-user-to-group", "--user-pool-id", pool, "--username", args.email,
                   "--group-name", group)
    print("done: %s is in groups user and admin" % args.email)


if __name__ == "__main__":
    main()
