"""Execute resource adapter functions at inert Podman/Python boundaries."""
import json
import os
from pathlib import Path
import subprocess

import pytest
from app import host_resources as resources

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize('body', [None, '', '{}', '[]', '["--memory","0"]',
    '["--memory","1073741824","--memory-swap","1073741824","--cpus","nan"]'])
def test_adapter_passes_only_finite_limits_and_fails_closed(body):
    expected = resources.podman_arguments(resources.service_budgets(30*resources.GIB,16)['web'])
    script = '''set -euo pipefail
install_root=/unused
python3() {
  if [[ "$1" == -m ]]; then printf '%s\\n' "$BODY"; else /usr/bin/python3 "$@"; fi
}
source "$HELPER"
raijin_resource_limits web
printf '%s\\n' "${raijin_resource_arguments[@]}"
'''
    result = subprocess.run(['bash','-c',script],env=dict(os.environ,
        BODY=json.dumps(expected) if body is None else body,HELPER=str(ROOT/'scripts/runtime-resource-limits.sh')),
        text=True,capture_output=True,timeout=10)
    assert (result.returncode == 0) == (body is None), result.stderr
    if body is None:
        assert result.stdout.splitlines() == expected


@pytest.mark.parametrize('enforced', ['true','false','inspect-error','invalid-pid'])
def test_failed_kernel_readback_stops_only_the_new_web_container(enforced):
    script = '''set -euo pipefail
install_root=/unused
timeout() {
  case "$*" in
    *"podman inspect"*)
      [[ "$ENFORCED" != inspect-error ]] || return 1
      if [[ "$ENFORCED" == invalid-pid ]]; then echo 0; else echo 1234; fi;;
    *"app.host_resources verify"*) [[ "$ENFORCED" == true ]];;
    *"podman stop"*) printf 'STOP:%s\\n' "$*" >&2;;
    *) return 91;;
  esac
}
source "$HELPER"
raijin_verify_resource_limits raijin-app web
'''
    result = subprocess.run(['bash','-c',script],env=dict(os.environ,ENFORCED=enforced,
        HELPER=str(ROOT/'scripts/runtime-resource-limits.sh')),text=True,capture_output=True,timeout=10)
    assert (result.returncode == 0) == (enforced == 'true')
    assert ('podman stop --time 10 raijin-app' in result.stderr) == (enforced != 'true')
    assert 'raijin-postgres' not in result.stderr and 'transfer-worker' not in result.stderr


def test_launcher_bounds_web_and_migration_before_startup_and_reads_back_limits():
    launcher = (ROOT/'scripts/start-runtime.sh').read_text()
    assert launcher.index('raijin_resource_limits web') < launcher.index('podman run --rm')
    # Migration, pre-protocol maintenance bootstrap and web server are bounded.
    assert launcher.count('"${web_resource_arguments[@]}"') == 3
    assert launcher.index('raijin_verify_resource_limits raijin-app web') < launcher.index('for attempt in $(seq 1 30)')


def test_compose_web_has_a_finite_budget():
    import yaml
    app = yaml.safe_load((ROOT/'docker-compose.yml').read_text())['services']['app']
    assert app['mem_limit'] == app['memswap_limit'] == '2g'
    assert app['cpus'] == 1.0
