"""Check the schema contract at a Git revision without loading the application."""

import ast
import json
import subprocess
import sys


def check(revision):
    def read(path):
        return subprocess.check_output(["git", "show", f"{revision}:{path}"])

    module = ast.parse(read("app/production_migrations.py"))
    versions = [
        ast.literal_eval(node.value)
        for node in module.body
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "PRODUCTION_SCHEMA_VERSION"
                for target in node.targets)
    ]
    if len(versions) != 1 or type(versions[0]) is not int or versions[0] < 1:
        raise ValueError("Expected one positive integer PRODUCTION_SCHEMA_VERSION")
    expected = versions[0]
    manifest = json.loads(read("release-manifest.json"))
    contract = manifest["contracts"]["database_schema"]
    migration = manifest["database_migration"]
    required = migration["required_revision"]
    if (type(contract) is not int or type(required) is not int
            or contract != expected or required != expected or migration["mode"] != "EXPAND_ONLY"):
        raise ValueError(
            f"release-manifest.json: expected database_schema and required_revision "
            f"to be {expected} with mode EXPAND_ONLY; got {contract!r}, {required!r}, {migration['mode']!r}"
        )


if __name__ == "__main__":
    try:
        check(sys.argv[1] if len(sys.argv) > 1 else "HEAD")
    except (ValueError, KeyError, TypeError, SyntaxError, subprocess.CalledProcessError) as exc:
        sys.exit(f"Release schema check failed: {exc}")
