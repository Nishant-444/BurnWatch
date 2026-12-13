"""scripts/run_all.ps1 -DryRun prints one launch line per component instead of starting windows."""
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "scripts" / "run_all.ps1"
PS = shutil.which("powershell") or shutil.which("pwsh")

pytestmark = pytest.mark.skipif(PS is None, reason="PowerShell not available")


def run(*args: str) -> list[str]:
    out = subprocess.run(
        [PS, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(SCRIPT), "-DryRun", *args],
        capture_output=True, text=True, timeout=60, check=True,
    ).stdout
    return [line for line in out.splitlines() if line.startswith("WOULD START ")]


def test_starts_all_four_components_by_default():
    lines = run()
    assert [line.split()[2] for line in lines] == ["simulator", "collector", "executor", "ui"]
    joined = "\n".join(lines)
    assert "simulator.py" in joined and "collector.py" in joined and "executor.py" in joined
    assert "uvicorn ui.app:app --port 8080" in joined


def test_real_actions_off_unless_asked():
    assert not any("EXECUTE_REAL_ACTIONS" in line for line in run())


def test_execute_real_applies_to_executor_only():
    lines = run("-Only", "executor", "-ExecuteReal")
    assert len(lines) == 1
    assert lines[0].split()[2] == "executor"
    assert "EXECUTE_REAL_ACTIONS='true'" in lines[0]


def test_only_selects_components_and_port_is_configurable():
    lines = run("-Only", "ui,simulator", "-Port", "9090")
    assert [line.split()[2] for line in lines] == ["simulator", "ui"]
    assert "--port 9090" in lines[1]
