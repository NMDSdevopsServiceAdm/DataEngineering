"""THROWAWAY: memory diagnostics for validate_04_estimates.py. Delete after ticket 2570.

Interrogates each pointblank validation step on its own, recording time and memory
(before, peak, after) per step for index_validation and other_validation.

MODE=isolated: each step's result is dropped (and garbage collected) before the next.
MODE=cumulative: every step's result is kept alive, as in one all-at-once interrogation,
so the last checkpoint before an OOM kill shows which step tipped it over.
MODE=all_at_once: the real single interrogation, timed per validation.
A "_no_tbl" suffix passes collect_tbl_checked=False to interrogate.
"""

import copy
import gc
import json
import os
import sys
import threading
import time

import pointblank as pb
import polars as pl
import psutil
import validate_04_estimates as v

from polars_utils import utils
from polars_utils.run_diagnostics import RunDiagnostics

GIB = 2**30


class StepRecorder:
    """Interrogates pointblank steps one at a time and records time and memory."""

    def __init__(self, diagnostics: RunDiagnostics, mode: str) -> None:
        self.diagnostics = diagnostics
        self.mode = mode.removesuffix("_no_tbl")
        self.collect_tbl_checked = not mode.endswith("_no_tbl")
        self.validation_name = ""
        self.rows: list[dict] = []
        self.held: list = []
        self._process = psutil.Process()
        self._peak = 0
        self._stop = threading.Event()
        threading.Thread(target=self._track_peak, daemon=True).start()

    def _track_peak(self) -> None:
        while not self._stop.wait(0.05):
            self._peak = max(self._peak, self._process.memory_info().rss)

    def interrogate(self, validate, *args, **kwargs):
        original_interrogate = self.original_interrogate
        if not self.collect_tbl_checked:
            kwargs["collect_tbl_checked"] = False
        if self.mode == "all_at_once":
            return self.interrogate_all_at_once(validate, *args, **kwargs)
        for number, step in enumerate(list(validate.validation_info), start=1):
            single_step = copy.copy(validate)
            single_step.validation_info = [copy.copy(step)]
            label = f"{self.validation_name}_step_{number:02d}_{step.assertion_type}"
            print(f"{label}: {step.brief}", flush=True)
            self.diagnostics.checkpoint(f"before_{label}")
            rss_before = self._process.memory_info().rss
            self._peak = rss_before
            started = time.monotonic()
            original_interrogate(single_step, *args, **kwargs)
            seconds = time.monotonic() - started
            rss_after = self._process.memory_info().rss
            row = {
                "step": label,
                "brief": str(step.brief),
                "seconds": round(seconds, 1),
                "rss_before_gib": round(rss_before / GIB, 1),
                "peak_gib": round(max(self._peak, rss_after) / GIB, 1),
                "rss_after_gib": round(rss_after / GIB, 1),
            }
            self.rows.append(row)
            print(json.dumps(row), flush=True)
            self.diagnostics.checkpoint(f"after_{label}")
            if self.mode == "cumulative":
                self.held.append(single_step)
            else:
                del single_step
                gc.collect()
        return validate

    def interrogate_all_at_once(self, validate, *args, **kwargs):
        label = f"{self.validation_name}_all_steps"
        self.diagnostics.checkpoint(f"before_{label}")
        rss_before = self._process.memory_info().rss
        self._peak = rss_before
        started = time.monotonic()
        result = self.original_interrogate(validate, *args, **kwargs)
        seconds = time.monotonic() - started
        rss_after = self._process.memory_info().rss
        row = {
            "step": label,
            "brief": f"{len(validate.validation_info)} steps in one interrogate",
            "seconds": round(seconds, 1),
            "rss_before_gib": round(rss_before / GIB, 1),
            "peak_gib": round(max(self._peak, rss_after) / GIB, 1),
            "rss_after_gib": round(rss_after / GIB, 1),
        }
        self.rows.append(row)
        print(json.dumps(row), flush=True)
        self.diagnostics.checkpoint(f"after_{label}")
        return result

    def install(self) -> None:
        self.original_interrogate = pb.Validate.interrogate
        pb.Validate.interrogate = lambda validate, *a, **k: self.interrogate(
            validate, *a, **k
        )
        if self.mode != "all_at_once":
            v.vl.write_reports = lambda *args, **kwargs: None

    def save_summary(self) -> None:
        body = json.dumps(self.rows, indent=1).encode("utf-8")
        self.diagnostics._put_object(
            f"step_summary_{self.validation_name}_{time.time_ns()}.json",
            body,
            "application/json",
        )
        self.rows = []
        self.held = []
        gc.collect()


def main(
    bucket_name: str, source_path: str, compare_path: str, reports_path: str
) -> None:
    mode = os.environ.get("MODE", "isolated")
    diagnostics = RunDiagnostics(
        f"validate_04_estimates_prototype_{mode}",
        bucket_name,
        sample_interval_seconds=0.5,
    ).start()
    print(
        f"Run diagnostics: s3://{diagnostics.bucket}/{diagnostics.prefix}", flush=True
    )
    print(f"polars {pl.__version__}, pointblank {pb.__version__}", flush=True)
    diagnostics.checkpoint(
        f"versions_polars_{pl.__version__}_pointblank_{pb.__version__}"
    )
    recorder = StepRecorder(diagnostics, mode)
    recorder.install()
    try:
        recorder.validation_name = "index"
        diagnostics.checkpoint("before_index_validation")
        v.index_validation(bucket_name, source_path, reports_path)
        diagnostics.checkpoint("after_index_validation")
        recorder.save_summary()
        gc.collect()

        recorder.validation_name = "other"
        diagnostics.checkpoint("before_other_validation")
        v.other_validation(bucket_name, source_path, compare_path, reports_path)
        diagnostics.checkpoint("after_other_validation")
        recorder.save_summary()
    finally:
        diagnostics.stop()


if __name__ == "__main__":
    print(f"Prototype called with parameters: {sys.argv}", flush=True)
    args = utils.get_args(
        ("--bucket_name", "S3 bucket for source dataset and validation report"),
        ("--source_path", "The filepath of the dataset to validate"),
        ("--compare_path", "The filepath of the comparison dataset"),
        ("--reports_path", "The filepath to output reports"),
    )
    main(args.bucket_name, args.source_path, args.compare_path, args.reports_path)
    print("Prototype complete", flush=True)
