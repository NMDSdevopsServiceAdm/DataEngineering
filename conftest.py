# conftest.py
import os


def pytest_sessionstart(session):
    """Hook to run before the session starts - set env vars here."""
    os.environ["CQC_API_RETRY_BUDGET_SECONDS"] = "60"
