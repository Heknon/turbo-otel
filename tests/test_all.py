"""`pytest` runs every test script, each in its own process because they patch OpenTelemetry globally."""
import os, subprocess, sys
import pytest
HERE = os.path.dirname(os.path.abspath(__file__))

@pytest.mark.parametrize("script", [["differential.py"], ["edge.py"], ["fallback.py"], ["selfcheck.py"], ["fuzz.py", "10"]], ids=lambda s: s[0][:-3])
def test_script(script):
    env = {**os.environ, "PYTHONPATH": os.path.join(os.path.dirname(HERE), "src"), "PYTHONWARNINGS": "ignore"}
    r = subprocess.run([sys.executable, os.path.join(HERE, script[0]), *script[1:]], env=env, capture_output=True, text=True, timeout=900)
    assert r.returncode == 0, (r.stdout + r.stderr)[-4000:]
