"""Release gating must not lose, repeat or silently skip test modules."""
from pathlib import Path

from scripts.ci_plan import GROUPS, git, plan, shards
from scripts.ci_report import read


def test_targets():
    assert plan(["docs/example.md"]) == ([], False, False)
    assert plan(["terraform/orm/main.tf"]) == ([], False, True)
    files, full, _ = plan(["app/static/transfer-history.js"])
    assert not full and "tests/test_transfer_history_browser.py" in files
    for path in ["app/main.py", "app/new_service.py", "app/restore.py", "app/express_priority.py"]:
        files, full, _ = plan([path])
        assert files and full
    assert plan(["tests/test_ci_plan.py"])[0] == ["tests/test_ci_plan.py"]
    for names in GROUPS.values():
        for name in names:
            assert Path(f"tests/test_{name}.py").is_file()


def test_shards_cover_repository():
    files = git("ls-files", "--", "test_*.py", "*/test_*.py", "*_test.py")
    expected = [f for f in git("ls-files") if Path(f).match("test_*.py") or Path(f).match("*_test.py")]
    buckets = shards(files, 6)
    assert len(buckets) == 6
    assert sorted(f for group in buckets for f in group) == sorted(expected)
    assert buckets == shards(reversed(files), 6)


def test_incomplete_reports_are_not_a_baseline(tmp_path):
    for i in range(6):
        assert read(tmp_path) is None
        folder = tmp_path / f"full-{i}"
        folder.mkdir()
        failure = "<failure/>" if not i else ""
        (folder / "results.xml").write_text(
            f'<testsuite><testcase classname="a" name="test{i}" time="1">{failure}</testcase></testsuite>')
    failed, times = read(tmp_path)
    assert failed == {"a::test0"}
    assert sum(times.values()) == 6
