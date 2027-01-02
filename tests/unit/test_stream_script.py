"""``scripts/stream.sh`` against stand-ins for kubectl, helmfile and uv."""

import os
import subprocess
from collections.abc import Callable
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]

KUBECTL = """#!/bin/bash
echo "$*" >>"$STUB_LOG"
case "$*" in
  "config current-context") echo kind-test ;;
  *"get flinkdeployments"*) [ -z "$LOOKUP_FAILS" ] || exit 1; printf '%s\\n' $RUNNING ;;
  *"jsonpath={.status.phase}"*) echo "$PHASE" ;;
  *"waiting.reason"*) echo ImagePullBackOff ;;
  *"apply -f -"*) cat >/dev/null ;;
esac
"""
# Logs the streams it was asked to deploy: the state file is gone once the script ends.
HELMFILE = """#!/bin/bash
while [ $# -gt 0 ]; do [ "$1" = --state-values-file ] && grep jobs: "$2" >>"$STUB_LOG"; shift; done
"""


type Runner = Callable[..., tuple[subprocess.CompletedProcess[str], str]]


@pytest.fixture
def stream(tmp_path: Path) -> Runner:
    log = tmp_path / "log"
    log.touch()
    nothing = "#!/bin/bash\n"
    for name, text in {"kubectl": KUBECTL, "helmfile": HELMFILE, "uv": nothing, "sleep": nothing}.items():
        (tmp_path / name).write_text(text)
        (tmp_path / name).chmod(0o755)

    def run(*args: str, **env: str) -> tuple[subprocess.CompletedProcess[str], str]:
        done = subprocess.run(
            [ROOT / "scripts/stream.sh", *args],
            env={**os.environ, "PATH": f"{tmp_path}:{os.environ['PATH']}", "STUB_LOG": str(log), **env},
            capture_output=True,
            text=True,
            timeout=30,
        )
        return done, log.read_text()

    return run


DEMO = "flinkdeployment.flink.apache.org/purchases-demo"


def test_down_removes_only_the_named_stream(stream: Runner) -> None:
    done, log = stream("down", "purchases_demo", RUNNING=f"{DEMO} flinkdeployment.flink.apache.org/other-one")
    assert done.returncode == 0, done.stderr
    assert "jobs: [other_one]" in log


def test_down_of_the_last_stream_deploys_none(stream: Runner) -> None:
    done, log = stream("down", "purchases_demo", RUNNING=DEMO)
    assert done.returncode == 0, done.stderr
    assert "jobs: []" in log


def test_down_deploys_nothing_when_the_lookup_fails(stream: Runner) -> None:
    done, log = stream("down", "purchases_demo", RUNNING=DEMO, LOOKUP_FAILS="1")
    assert done.returncode != 0
    assert "jobs:" not in log


def test_send_gives_up_on_a_pod_that_cannot_start(stream: Runner) -> None:
    done, log = stream("send", "purchases_demo", PHASE="Pending", CLIENT_START_TIMEOUT="1")
    assert done.returncode != 0
    assert "ImagePullBackOff" in done.stderr
    assert "delete pod stream-client-" in log


def test_send_removes_its_pod_when_done(stream: Runner) -> None:
    done, log = stream("send", "purchases_demo", PHASE="Succeeded")
    assert done.returncode == 0, done.stderr
    assert "delete pod stream-client-" in log
