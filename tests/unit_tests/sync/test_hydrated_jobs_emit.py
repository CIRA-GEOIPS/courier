"""A job already complete in shared state must be emitted at startup.

``JobBuilderStateSync.start`` hydrates the Redis hash into the local groups,
but the hydration path never fires the merge callback -- that only runs on a
live ``job_updated`` message. So the one startup scan for ready jobs never
ran, and a job already complete in the hash just sat there.

It gets into the hash that way whenever a replica dies between
``push_job_update`` and ``push_job_deletion``. With no ``window_timeout_seconds``
there is no reaper either, so nothing looked at that group again until an
unrelated file arrived for it -- or until ``job.timeout`` discarded the job.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import pytest
import fakeredis
import redis

from courier.errors import StateSyncError
from courier.interfaces.job_builders import JobBuilder
from courier.types.datum import Datum, FrozenDatum
from courier.types.job import Job, JobGroup
from tests._helpers import with_payload


class _AlwaysReadyJob(Job):
    def ready(self) -> bool:
        return bool(self.files)


class _StubGroup(JobGroup):
    def __init__(self) -> None:
        super().__init__("grp", {})
        self.job = _AlwaysReadyJob

    def file_is_relevant(self, file: Datum | FrozenDatum) -> bool:
        return True

    def get_job_ids_from_file(self, file: Datum | FrozenDatum) -> list[str]:
        return ["bucket"]


@pytest.fixture
def service() -> MagicMock:
    svc = MagicMock()
    svc.config = MagicMock(log_level="DEBUG", loki_enabled=False, namespace="ns")
    svc.target_resolver.resolve.side_effect = lambda ident: f"JobReady-{ident}"
    return svc


def test_a_job_complete_in_the_hash_is_emitted_on_start(
    service: MagicMock,
) -> None:
    """Otherwise it waits for an unrelated file, or for job.timeout."""
    builder = JobBuilder(
        service,
        with_payload({"targets": ["dp-1"]}),
        identifier="jb-1",
    )
    group = _StubGroup()
    builder.job_groups = [group]

    sync = MagicMock(sync_failed=False)
    sync.try_claim_emit.return_value = True

    def _hydrate(job_groups: list[JobGroup], _locks: dict) -> None:
        """Stand in for load_remote_state: fills the group, fires nothing."""
        stranded = _AlwaysReadyJob("n", "stranded", {})
        stranded.add_file(FrozenDatum(file=Path("/data/a.nc"), hostname="h"))
        job_groups[0].jobs["stranded"] = stranded

    sync.start.side_effect = _hydrate
    builder._sync = sync

    builder.start()
    try:
        assert service.emit.call_count == 1
        published = Job.from_string(service.emit.call_args.kwargs["message"])
        assert len(published.files) == 1
        assert group.jobs == {}
        sync.push_job_deletion.assert_any_call("grp", "stranded")
    finally:
        builder.stop()


@pytest.mark.parametrize("failure", ["claim", "notification"])
def test_ready_job_survives_sync_failure(
    service: MagicMock,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    """Never delete an unpublished job during a sync failure."""
    builder = JobBuilder(
        service,
        with_payload(
            {
                "targets": ["dp-1"],
                "state_sync": {"kill_switch": True},
            }
        ),
        identifier="jb-1",
    )

    group = _StubGroup()
    builder.job_groups = [group]

    sync = builder._sync
    assert sync is not None

    client = fakeredis.FakeRedis(decode_responses=True)
    sync._client = client
    sync.set_failure_callback(builder._on_sync_failure)

    job = _AlwaysReadyJob("n", "stranded", {})
    job.add_file(FrozenDatum(file=Path("/data/a.nc"), hostname="h"))

    group.jobs[job.identifier] = job

    hash_key = sync._hash_key(group.name)
    client.hset(hash_key, job.identifier, str(job))

    def confirm_publish(**kwargs: object) -> None:
        # Recovery state must exist when the broker publish occurs.
        assert client.hexists(hash_key, job.identifier)

    service.emit.side_effect = confirm_publish

    operation = "set" if failure == "claim" else "publish"

    monkeypatch.setattr(
        client,
        operation,
        MagicMock(side_effect=redis.ConnectionError("Redis unavailable")),
    )

    with pytest.raises(StateSyncError):
        builder._emit_ready_jobs(group)

    assert sync.sync_failed
    assert builder._stop_event.is_set()

    if failure == "claim":
        service.emit.assert_not_called()
        assert client.hexists(hash_key, job.identifier)
    else:
        service.emit.assert_called_once()
        assert not client.hexists(hash_key, job.identifier)
