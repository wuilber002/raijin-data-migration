"""Plan bounded PR checks and deterministic, disjoint full-suite shards."""
import argparse
import json
import os
from pathlib import Path
import subprocess

GROUPS = {
    "ui": ("frontend_contract", "button_tooltips_browser"),
    "rate": ("transfer_history_browser", "console_health_panels_browser"),
    "bundle": ("diagnostic_telemetry_browser", "action_menu_browser"),
    "wave": ("wave_configurations", "wave_configurations_http"),
    "express": ("express_priority", "express_pilot_scope"),
    "restore": ("restore_preparation", "restored_transfer_priority"),
    "transfer": ("raiju_parallel", "transfer_queue_optional_decision"),
    "update": ("update_readiness", "update_launcher", "maintenance_recovery"),
    "data": ("production_migrations",),
    "shared": ("ui_async_route_inventory", "maintenance_http", "frontend_contract"),
}
RULES = {
    "rate": ("transfer-history", "rate-hour", "console-health-panels"),
    "bundle": ("diagnostic", "console-auth-ui", "action-menu"),
    "wave": ("wave", "pipeline"),
    "express": ("express", "pipeline"),
    "restore": ("restore", "expiry", "priority"),
    "transfer": ("transfer", "raiju", "scheduler", "real_worker"),
    "update": ("maintenance", "update", "backup", "runtime"),
    "data": ("migration", "schema", "database", "models.py", "release-manifest"),
}


def plan(paths):
    groups, tests = set(), set()
    full = terraform = False
    for path in paths:
        if path.endswith(".md"):
            continue
        if path.startswith("terraform/") or path.endswith(".tf"):
            terraform = True
            continue
        file = Path(path)
        if path.startswith("tests/") and file.match("test_*.py") and file.is_file():
            tests.add(path)
            continue
        if path.startswith("app/static/"):
            groups.add("ui")
        if path.startswith(".github/workflows/"):
            terraform = True
        hits = {group for group, terms in RULES.items() if any(t in file.name for t in terms)}
        if path.startswith("app/static/") and "rate" in hits:
            hits.discard("transfer")
        if path in {"app/main.py", "app/real_worker.py", "tests/conftest.py"} or (
            not hits and not path.startswith("app/static/")
        ):
            hits.add("shared")
        if path in {"app/static/index.html", "app/static/i18n.js"}:
            hits.update(("bundle", "rate"))
        if path.startswith("app/static/") and not hits and not path.startswith("app/static/locales/"):
            hits.add("shared")
        groups.update(hits)
        full |= bool(hits & {"shared", "data", "restore", "transfer", "express", "update"})
        direct = Path("tests", "test_" + file.stem.replace("-", "_") + ".py")
        if direct.is_file():
            tests.add(str(direct))
    for group in groups:
        tests.update(f"tests/test_{name}.py" for name in GROUPS[group])
    return sorted(tests), full, terraform


def shards(files, count):
    bins = [[] for _ in range(count)]
    weights = [0] * count
    for file in sorted(files, key=lambda f: (-Path(f).stat().st_size, f)):
        i = weights.index(min(weights))
        bins[i].append(file)
        weights[i] += Path(file).stat().st_size
    return [sorted(bucket) for bucket in bins if bucket]


def git(*args):
    data = subprocess.check_output(["git", args[0], "-z", *args[1:]]).decode()
    return data.rstrip("\0").split("\0") if data else []


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["plan", "target", "full"])
    parser.add_argument("--index", type=int, default=0)
    args = parser.parse_args()
    if args.mode == "full":
        files = git("ls-files", "--", "test_*.py", "*/test_*.py", "*_test.py")
        buckets = shards(files, 6)
    else:
        base, head = os.environ["BASE_REV"], os.environ["HEAD_REV"]
        rev = f"{base}...{head}" if os.getenv("GITHUB_EVENT_NAME") == "pull_request" else f"{base}..{head}"
        paths = git("ls-files") if base == "0" * 40 else git("diff", "--no-renames", "--name-only", rev)
        files, full, terraform = plan(paths)
        buckets = shards(files, 3)
        if args.mode == "plan":
            print("Selected:", files, "Full:", full, "Terraform:", terraform)
            with open(os.environ["GITHUB_OUTPUT"], "a") as output:
                for name, value in {"matrix": list(range(len(buckets))), "full": full,
                                    "terraform": terraform}.items():
                    print(f"{name}={json.dumps(value)}", file=output)
            return
    selected = buckets[args.index]
    print("Running:", selected, flush=True)
    if args.mode == "target" and any("browser" in f for f in selected):
        subprocess.run(["python3", "-m", "pip", "install", "playwright==1.56.0"], check=True)
        subprocess.run(["python3", "-m", "playwright", "install", "chromium", "--only-shell"], check=True)
        os.environ["RAIJIN_TEST_BROWSER"] = "1"
    raise SystemExit(subprocess.call(["python3", "-m", "pytest", "-q", "-rf", "--tb=short",
                                     "--durations=25", "--junitxml=results.xml", *selected]))


if __name__ == "__main__":
    main()
