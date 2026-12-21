"""Minimal Airbyte public-API client: find a connection by name, run a sync, wait for it."""

import logging
import time
from collections.abc import Callable

from lakehouse.airbyte.auth import Authenticator, authenticator_from_settings
from lakehouse.airbyte.models import Connection, Job
from lakehouse.airbyte.transport import JsonTransport, RequestsTransport
from lakehouse.settings import AirbyteSettings

log = logging.getLogger(__name__)


class AirbyteError(RuntimeError):
    """A sync failed, was cancelled, timed out, or its connection does not exist."""


class AirbyteClient:
    """Airbyte public API (``/api/public/v1``) with injected authentication and transport."""

    def __init__(
        self,
        base_url: str,
        auth: Authenticator,
        transport: JsonTransport,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        """Create a client.

        Args:
            base_url: Server base URL (no trailing slash).
            auth: Supplies authentication headers.
            transport: Sends the requests.
            sleep: Pause function (replaced in tests).
            clock: Monotonic clock (replaced in tests).
        """
        self._base = f"{base_url}/api/public/v1"
        self._auth = auth
        self._transport = transport
        self._sleep = sleep
        self._clock = clock

    @classmethod
    def from_settings(cls, settings: AirbyteSettings, transport: JsonTransport | None = None) -> "AirbyteClient":
        """Build a client whose authentication follows the settings.

        Args:
            settings: Airbyte settings (usually ``AirbyteSettings.from_env()``).
            transport: Transport to use; defaults to ``RequestsTransport``.

        Returns:
            The client.
        """
        transport = transport or RequestsTransport()
        return cls(settings.url, authenticator_from_settings(settings, transport), transport)

    def _call(self, method: str, path: str, body: dict[str, object] | None = None) -> dict[str, object]:
        return self._transport.request(method, f"{self._base}{path}", body, self._auth.headers())

    def connection_id(self, name: str) -> str:
        """Find a connection id by name.

        Args:
            name: Connection name; connections are registered by ``terraform/ingestion`` under the pipeline name.

        Returns:
            The connection id.

        Raises:
            AirbyteError: If no active connection has that name.
        """
        data = self._call("GET", "/connections?limit=500").get("data", [])
        for raw in data if isinstance(data, list) else []:
            conn = Connection.model_validate(raw)
            if conn.name == name and conn.status != "deprecated":
                return conn.connection_id
        raise AirbyteError(f"no Airbyte connection named {name!r}: run `make ingest-apply` (terraform/ingestion)")

    def start_sync(self, connection_id: str) -> Job:
        """Start a sync job.

        Args:
            connection_id: Connection to sync.

        Returns:
            The created job.
        """
        return Job.model_validate(self._call("POST", "/jobs", {"connectionId": connection_id, "jobType": "sync"}))

    def get_job(self, job_id: int) -> Job:
        """Fetch a job's current state.

        Args:
            job_id: Job id.

        Returns:
            The job.
        """
        return Job.model_validate(self._call("GET", f"/jobs/{job_id}"))

    def cancel_job(self, job_id: int) -> None:
        """Cancel a job; failures are logged, not raised (used on the error path).

        Args:
            job_id: Job id.
        """
        try:
            self._call("DELETE", f"/jobs/{job_id}")
        except RuntimeError:
            log.warning("could not cancel Airbyte job %s", job_id)

    def sync(self, name: str, timeout_s: float = 3600, poll_s: float = 10) -> Job:
        """Run the connection ``name`` and wait for it to finish.

        Args:
            name: Connection (pipeline) name.
            timeout_s: Give up after this many seconds.
            poll_s: Seconds between status checks.

        Returns:
            The succeeded job.

        Raises:
            AirbyteError: If the job fails, is cancelled or times out (a running job is cancelled on any error).
        """
        connection_id = self.connection_id(name)
        job = self.start_sync(connection_id)
        log.info("airbyte: started job %s for connection %s (%s)", job.job_id, name, connection_id)
        deadline = self._clock() + timeout_s
        try:
            while self._clock() < deadline:
                job = self.get_job(job.job_id)
                if job.status == "succeeded":
                    log.info("airbyte: job %s succeeded, %s rows", job.job_id, job.rows_synced)
                    return job
                if job.status in ("failed", "cancelled"):
                    raise AirbyteError(f"airbyte job {job.job_id} {job.status}: {job}")
                self._sleep(poll_s)
            raise AirbyteError(f"airbyte job {job.job_id} still {job.status} after {timeout_s}s")
        except BaseException:
            self.cancel_job(job.job_id)
            raise
