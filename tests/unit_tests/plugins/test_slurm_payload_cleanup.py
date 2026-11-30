"""Regression tests for Slurm prerequisite directory ownership."""

import shlex
import subprocess
import threading
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from courier.plugins.dispatchers import slurm_dispatcher as slurm


@pytest.fixture
def dispatcher(tmp_path, monkeypatch):
    """Use real lifecycle methods without starting a Courier service."""
    monkeypatch.setattr(slurm, "DISPATCHER_SLURM_JOBS_PENDING", MagicMock())
    instance = MagicMock()
    instance.config = SimpleNamespace(
        wait_for_completion=False,
        submission_timeout_seconds=60,
        polling_timeout_seconds=60,
        partition=None,
        account=None,
        qos=None,
    )
    instance._output_dir = tmp_path
    instance._slot_semaphore = threading.Semaphore(1)
    instance._reads_script.side_effect = slurm.SlurmDispatcher._reads_script
    for name in (
        "_release_rejected_script",
        "_schedule_payload_cleanup",
        "_await_job",
        "_unfinished_log",
    ):
        method = getattr(slurm.SlurmDispatcher, name)
        getattr(instance, name).side_effect = method.__get__(instance)
    instance._output_paths.return_value = (tmp_path / "job.out", tmp_path / "job.err")
    instance._submit.return_value = slurm._Submission(
        slurm._SlurmJobId("42", "cluster-a"),
        0,
        "",
    )
    return instance


@pytest.mark.parametrize("prerequisites", [False, True])
def test_materialized_prerequisites_flag(dispatcher, prerequisites):
    """Detect prerequisites before the script itself is written."""

    def materialize(_payload, directory):
        if prerequisites:
            (directory / "helper.txt").write_text("needed")

    def script(_job, _payload, *, directory, prefix):
        path = directory / f"{prefix}script.sh"
        path.write_text("#!/bin/sh\n")
        return path, {}

    dispatcher._materialize_prerequisite_files.side_effect = materialize
    dispatcher._materialize_script.side_effect = script
    dispatcher._build_sbatch_args.return_value = ["sbatch"]
    dispatcher._job_arguments.return_value = ["job.sh"]
    dispatcher._submits_batch_script.return_value = True
    job = SimpleNamespace(identifier="job-1")
    env = slurm.SlurmDispatcher.initialize_environment(dispatcher, job, object())
    assert env.has_prerequisites is prerequisites
    assert not env.reads_script_at_run


@pytest.mark.parametrize(
    ("wait", "prerequisites", "wrapped", "state", "code", "retained", "scheduled"),
    [
        (False, True, False, "COMPLETED", 0, True, True),
        (False, True, True, "COMPLETED", 0, True, True),
        (False, False, False, "COMPLETED", 0, False, False),
        (False, False, True, "COMPLETED", 0, True, False),
        (True, True, False, "COMPLETED", 0, False, False),
        (True, True, False, "FAILED", 0, False, False),
        (True, True, False, "PENDING", 0, True, False),
        (True, True, False, "NODE_FAIL", 0, True, False),
        (True, False, False, "COMPLETED", 0, False, False),
        (False, True, False, "PENDING", 1, False, False),
        (False, True, False, "PENDING", -1, True, False),
        (False, True, False, "PENDING", 0, True, True),
    ],
)
def test_payload_lifecycle(
    dispatcher,
    tmp_path,
    monkeypatch,
    wait,
    prerequisites,
    wrapped,
    state,
    code,
    retained,
    scheduled,
):
    """Keep the directory while a job can still read it."""
    directory = tmp_path / "payload with spaces 'quoted'"
    directory.mkdir()
    script = directory / "job.sh"
    script.write_text("#!/bin/sh\n")
    env = slurm.SlurmSubmission(
        command=["sbatch"],
        file=script,
        payload_dir=directory,
        reads_script_at_run=wrapped,
        has_prerequisites=prerequisites,
    )
    dispatcher.config.wait_for_completion = wait
    dispatcher._submit.return_value = slurm._Submission(
        slurm._SlurmJobId("42", "cluster-a") if code == 0 else None,
        code,
        "",
    )
    dispatcher._poll_status.return_value = slurm._SacctRecord(state, 0, 1.0)
    executor = MagicMock(
        return_value=SimpleNamespace(
            return_code=0,
            stdout="43;cluster-a\n",
            stderr="",
        )
    )
    monkeypatch.setattr(slurm, "execute_shell_script", executor)
    job = SimpleNamespace(identifier="job-1", correlation_id="test")
    slurm.SlurmDispatcher._execute_job(dispatcher, job, MagicMock(), env)
    assert env.keep_file is retained
    if scheduled:
        executor.assert_called_once()
        command = executor.call_args.args[0]
        assert "--dependency=afterany:42" in command
        assert "--clusters=cluster-a" in command
        assert shlex.split(command[-1]) == ["rm", "-rf", "--", str(directory)]
        assert script.exists()
        # Emulate Slurm executing the dependency after job termination.
        subprocess.run(["/bin/sh", "-c", command[-1]], check=True)
        assert not directory.exists()
    else:
        executor.assert_not_called()


def test_cleanup_submission_failure_retains_directory(
    dispatcher, tmp_path, monkeypatch
):
    """An unsuccessful cleanup submission must not release queued job files."""
    env = slurm.SlurmSubmission(
        command=["sbatch"],
        payload_dir=tmp_path,
        has_prerequisites=True,
    )
    monkeypatch.setattr(
        slurm,
        "execute_shell_script",
        MagicMock(
            return_value=SimpleNamespace(return_code=1, stdout="", stderr="rejected"),
        ),
    )
    job = SimpleNamespace(identifier="job-1", correlation_id="test")
    slurm.SlurmDispatcher._execute_job(dispatcher, job, MagicMock(), env)
    assert env.keep_file
    assert str(tmp_path) in dispatcher._logger.warning.call_args.args[0]
