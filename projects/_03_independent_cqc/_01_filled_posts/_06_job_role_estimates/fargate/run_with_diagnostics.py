"""THROWAWAY: runs a job script under RunDiagnostics. Delete after ticket 2570.

Usage: run_with_diagnostics.py <script.py> [script args]. Needs DIAG_BUCKET (the
datasets bucket name) in the environment.
"""

import os
import runpy
import sys

from polars_utils.run_diagnostics import RunDiagnostics

if __name__ == "__main__":
    script, *script_args = sys.argv[1:]
    diagnostics = RunDiagnostics(
        script.removesuffix(".py"),
        os.environ["DIAG_BUCKET"],
        sample_interval_seconds=2,
    ).start()
    print(
        f"Run diagnostics: s3://{diagnostics.bucket}/{diagnostics.prefix}", flush=True
    )
    sys.argv = [script, *script_args]
    try:
        diagnostics.checkpoint(f"before_{script}")
        runpy.run_path(os.path.join("/app", script), run_name="__main__")
        diagnostics.checkpoint(f"after_{script}")
    finally:
        diagnostics.stop()
