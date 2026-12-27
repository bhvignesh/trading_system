"""Pipeline run provenance tracking and MLflow URI bootstrap (#90)."""

from datetime import datetime, timezone
import json
import logging
from typing import Any, Dict, Literal, Optional
import uuid

from sqlalchemy import text
from sqlalchemy.engine import Engine

from src.config.settings import DEFAULT_MLFLOW_URI

logger = logging.getLogger(__name__)

PIPELINE_RUNS_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id TEXT PRIMARY KEY,
    pipeline_name TEXT NOT NULL,
    started_at DATETIME NOT NULL,
    finished_at DATETIME,
    code_sha TEXT,
    data_as_of DATE,
    status TEXT NOT NULL,
    summary_json TEXT
)
"""


def utc_now_naive() -> datetime:
    """Return current UTC timestamp as a timezone-naive datetime for SQLite."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def configure_mlflow_tracking(default_uri: str = DEFAULT_MLFLOW_URI) -> str:
    """Apply the default MLflow tracking URI unless a caller configured one."""
    import mlflow

    current_uri = mlflow.get_tracking_uri()
    if not current_uri or current_uri == "file:///mlruns" or current_uri.startswith("file:./"):
        mlflow.set_tracking_uri(default_uri)
        return str(default_uri)
    return str(current_uri)


class PipelineRunTracker:
    """Context manager recording one pipeline execution in ``pipeline_runs``."""

    def __init__(
        self,
        engine: Engine,
        pipeline_name: str,
        *,
        code_sha: Optional[str] = None,
        data_as_of: Optional[str] = None,
        run_id: Optional[str] = None,
    ) -> None:
        self.engine = engine
        self.pipeline_name = pipeline_name
        self.code_sha = code_sha
        self.data_as_of = data_as_of
        self.run_id = run_id or uuid.uuid4().hex
        self.started_at = utc_now_naive()
        self.summary: Dict[str, Any] = {}
        self._entered = False

    def __enter__(self) -> "PipelineRunTracker":
        self.start()
        return self

    def start(self) -> None:
        """Ensure ``pipeline_runs`` exists and insert the ``running`` row."""
        with self.engine.begin() as conn:
            conn.execute(text(PIPELINE_RUNS_TABLE_SQL))
            conn.execute(
                text(
                    """
                    INSERT OR REPLACE INTO pipeline_runs
                    (run_id, pipeline_name, started_at, finished_at, code_sha,
                     data_as_of, status, summary_json)
                    VALUES
                    (:run_id, :pipeline_name, :started_at, NULL, :code_sha,
                     :data_as_of, 'running', NULL)
                    """
                ),
                {
                    "run_id": self.run_id,
                    "pipeline_name": self.pipeline_name,
                    "started_at": self.started_at,
                    "code_sha": self.code_sha,
                    "data_as_of": self.data_as_of,
                },
            )
        self._entered = True

    def set_data_as_of(self, data_as_of: Optional[str]) -> None:
        self.data_as_of = data_as_of

    def finish(
        self,
        status: str = "success",
        summary: Optional[Dict[str, Any]] = None,
    ) -> None:
        """Update the run row with final status, finish time and summary JSON."""
        if summary:
            self.summary.update(summary)
        finished_at = utc_now_naive()
        summary_json = json.dumps(self.summary, sort_keys=True, default=str)
        try:
            with self.engine.begin() as conn:
                conn.execute(text(PIPELINE_RUNS_TABLE_SQL))
                conn.execute(
                    text(
                        """
                        UPDATE pipeline_runs
                        SET finished_at = :finished_at,
                            status = :status,
                            data_as_of = COALESCE(:data_as_of, data_as_of),
                            summary_json = :summary_json
                        WHERE run_id = :run_id
                        """
                    ),
                    {
                        "finished_at": finished_at,
                        "status": status,
                        "data_as_of": self.data_as_of,
                        "summary_json": summary_json,
                        "run_id": self.run_id,
                    },
                )
        except Exception:
            logger.exception(f"Failed to finalize pipeline_runs record {self.run_id}")

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> Literal[False]:
        if self._entered:
            if exc_type is not None:
                self.summary.setdefault("error", str(exc))
            self.finish(status="failed" if exc_type is not None else "success")
        return False


def record_pipeline_run(
    engine: Engine,
    pipeline_name: str,
    *,
    code_sha: Optional[str] = None,
    data_as_of: Optional[str] = None,
    run_id: Optional[str] = None,
) -> PipelineRunTracker:
    """Create a ``PipelineRunTracker`` context manager for ``pipeline_name``."""
    return PipelineRunTracker(
        engine,
        pipeline_name,
        code_sha=code_sha,
        data_as_of=data_as_of,
        run_id=run_id,
    )
