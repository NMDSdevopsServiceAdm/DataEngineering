"""THROWAWAY: runs a script with different library versions. Delete after ticket 2570.

Usage: run_variant.py <script.py> [script args]. If ALT_PIP is set, installs its
space-separated requirements into /tmp/alt, which then takes precedence over the
image's packages.
"""

import os
import subprocess
import sys

if __name__ == "__main__":
    script, *script_args = sys.argv[1:]
    environment = dict(os.environ)
    if environment.get("ALT_PIP"):
        subprocess.run(
            [
                sys.executable,
                "-m",
                "pip",
                "install",
                "--no-cache-dir",
                "--target",
                "/tmp/alt",
                *environment["ALT_PIP"].split(),
            ],
            check=True,
        )
        environment["PYTHONPATH"] = f"/tmp/alt:{environment['PYTHONPATH']}"
    os.execve(
        sys.executable,
        [sys.executable, os.path.join("/app", script), *script_args],
        environment,
    )
