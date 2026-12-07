"""Run actual resource shell adapters against inert Podman/Python boundaries."""
import json
import os
from pathlib import Path
import subprocess

import pytest

from app import host_resources as resources
from test_update_launcher import function

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize('role', list(resources.MEMORY_PERCENT))
def test_actual_shell_adapter_preserves_all_validated_limit_arguments(role):
    building = role == 'build'
    expected = resources.podman_arguments(resources.service_budgets(30 * resources.GIB, 16)[role], building=building)
    script = '''set -euo pipefail
install_root=/unused
python3() {
  if [[ "$1" == -m ]]; then printf '%s\n' "$EXPECTED"; else /usr/bin/python3 "$@"; fi
}
source "$HELPER"
raijin_resource_limits "$ROLE" "$BUILDING"
printf '%s\n' "${raijin_resource_arguments[@]}"
'''
    env = dict(os.environ, HELPER=str(ROOT / 'scripts/runtime-resource-limits.sh'), ROLE=role,
               BUILDING=str(building).lower(), EXPECTED=json.dumps(expected))
    result = subprocess.run(['bash', '-c', script], env=env, text=True, capture_output=True, timeout=10)
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == expected
    if building:
        assert '--cpus' not in expected and '--cpu-quota' in expected
        assert int(expected[3]) == int(expected[1]) + resources.MIB


@pytest.mark.parametrize('body', ['', '{}', '{"allowed":false}', '[]', '["--memory","0"]', '["x\\ny"]',
    '["--wrong","1073741824","--memory-swap","1073741824","--cpus","1"]',
    '["--memory","1073741824","--memory-swap","1073741824","--cpus","nan"]'])
def test_malformed_resource_output_cannot_start_an_unlimited_service(body):
    script = '''set -euo pipefail
install_root=/unused
python3() {
  if [[ "$1" == -m ]]; then printf '%s\n' "$BODY"; else /usr/bin/python3 "$@"; fi
}
source "$HELPER"
raijin_resource_limits web
echo SHOULD_NOT_START
'''
    result = subprocess.run(['bash', '-c', script], env=dict(os.environ, BODY=body,
        HELPER=str(ROOT / 'scripts/runtime-resource-limits.sh')), text=True, capture_output=True, timeout=10)
    assert result.returncode != 0 and 'SHOULD_NOT_START' not in result.stdout


@pytest.mark.parametrize('pressure,deadline', [(False, '1800'), (True, '1800'), (False, '0')])
def test_real_image_builder_checks_resources_and_passes_finite_build_limits(tmp_path, pressure, deadline):
    (tmp_path / 'VERSION').write_text('test')
    source = (ROOT / 'scripts/process-update-request.sh').read_text()
    script = '''set -euo pipefail
host_resources_ready() { [[ "$PRESSURE" == false ]]; }
raijin_resource_limits() { raijin_resource_arguments=(--memory 3221225472 --memory-swap 3222274048 --cpu-period 100000 --cpu-quota 160000); }
release_image_for_revision() { echo localhost/test:revision; }
timeout() { printf '%s\n' "$*"; }
''' + function(source, 'build_release_image') + '\nbuild_release_image "' + 'a' * 40 + '"\n'
    result = subprocess.run(['bash', '-c', script], env=dict(os.environ, install_root=str(tmp_path),
        PRESSURE=str(pressure).lower(), RAIJIN_UPDATE_BUILD_TIMEOUT_SECONDS=deadline),
        text=True, capture_output=True, timeout=10)
    assert (result.returncode == 0) == (not pressure and deadline != '0'), result.stderr
    if result.returncode == 0:
        assert '--kill-after=30 1800 podman build' in result.stdout
        assert '--memory 3221225472 --memory-swap 3222274048' in result.stdout
        assert '--cpu-period 100000 --cpu-quota 160000' in result.stdout
    else:
        assert 'podman build' not in result.stdout


def test_every_container_gets_a_budget_before_it_is_started():
    launcher = (ROOT / 'scripts/start-runtime.sh').read_text()
    bootstrap = (ROOT / 'scripts/bootstrap.sh').read_text()
    assert bootstrap.index('raijin_resource_limits postgres') < bootstrap.index('podman rm -f')
    assert '"${postgres_resource_arguments[@]}"' in bootstrap
    assert '"${web_resource_arguments[@]}"' in launcher
    assert '"${export_resource_arguments[@]}"' in launcher
    assert launcher.index('raijin_resource_limits "$resource_role"') < launcher.index('podman run -d --name "$container"')
    assert '"${raijin_resource_arguments[@]}"' in launcher
    assert 'source "$install_root/scripts/runtime-resource-limits.sh"' in launcher
    assert 'raijin_verify_resource_limits raijin-postgres postgres' in bootstrap
    assert 'raijin_verify_resource_limits raijin-app web' in launcher
    assert 'raijin_verify_resource_limits "$container" "$resource_role"' in launcher


@pytest.mark.parametrize('enforced', ['true', 'false'])
def test_kernel_readback_failure_stops_only_the_exact_new_service(enforced):
    script = '''set -euo pipefail
install_root=/unused
timeout() {
  case "$*" in
    *"podman inspect"*) echo 1234;;
    *"app.host_resources verify"*) [[ "$ENFORCED" == true ]];;
    *"podman stop"*) printf 'STOP:%s\\n' "$*" >&2;;
    *) return 91;;
  esac
}
source "$HELPER"
raijin_verify_resource_limits raijin-proof-only discovery
'''
    result = subprocess.run(['bash', '-c', script], text=True, capture_output=True, timeout=10,
        env=dict(os.environ, HELPER=str(ROOT / 'scripts/runtime-resource-limits.sh'), ENFORCED=enforced))
    assert (result.returncode == 0) == (enforced == 'true')
    if enforced == 'false':
        assert result.stderr.count('STOP:') == 1 and 'podman stop --time 10 raijin-proof-only' in result.stderr
    else:
        assert 'STOP:' not in result.stderr
