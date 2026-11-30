from dataclasses import dataclass
import math
import os
from pathlib import Path
import shlex
import sys
from typing import Any

import pytest


@dataclass(frozen=True)
class SoakConfig:
    """Workload and acceptance criteria, configurable for a slower runner."""

    seconds: float
    rate: float = 2.0
    cycle_seconds: float = 60.0
    idle_seconds: float = 15.0
    burst_files: int = 20
    workers: int = 2
    job_timeout: float = 120.0
    max_pending: int = 500
    max_p95: float = 30.0
    max_rss_growth_mib: float = 64.0
    max_fd_growth: int = 8
    max_thread_growth: int = 4
    settle_seconds: float = 5.0
    sample_seconds: float = 10.0

    @classmethod
    def from_env(cls) -> SoakConfig:
        """Read COURIER_SOAK_<FIELD> overrides (including SECONDS)."""
        defaults = cls(seconds=3600.0)
        values = {}
        for name, default in vars(defaults).items():
            raw = os.getenv(f"COURIER_SOAK_{name.upper()}", str(default))
            values[name] = type(default)(raw)
        settings = cls(**values)
        for name, value in vars(settings).items():
            assert math.isfinite(value) and value > 0, f"Invalid soak setting: {name}"
        assert settings.idle_seconds < settings.cycle_seconds
        assert settings.burst_files <= settings.max_pending
        return settings


def _pipeline_config(
    broker_url: str,
    namespace: str,
    incoming: Path,
    completed: Path,
    workers: int,
) -> dict[str, Any]:
    # One line per execution, not one overwritten marker per job. O_APPEND is
    # important: a repeat execution must leave evidence even with two workers.
    script = (
        "set -eu\n"
        'name="${1##*/}"\n'
        f"output_dir={shlex.quote(str(completed))}\n"
        'printf "%s\\n" "$name" >> "$output_dir/$name.done"\n'
    )
    return {
        "apiVersion": "runcourier.dev/v1alpha1",
        "kind": "Service",
        "metadata": {
            "name": "pipeline-soak",
            "namespace": namespace,
            "description": "Long-running RabbitMQ pipeline soak test",
        },
        "spec": {
            "broker": {"transport": "url", "url": broker_url},
            "service_config": {
                "service_id": namespace,
                "prometheus_port": 0,
                "log_level": "INFO",
            },
            "run": [
                {
                    "watch-files": {
                        "kind": "data_monitor",
                        "name": "file_system_poller_watchdog",
                        "config": {"path": str(incoming)},
                    }
                },
                {
                    "build-jobs": {
                        "kind": "job_builder",
                        "name": "filter_and_group",
                        "config": {
                            "files_per_job": 1,
                            "min_files": 1,
                            "targets": ["run-jobs"],
                            "payload": {
                                "write-marker": {
                                    "kind": "payload",
                                    "name": "bash_payload",
                                    "config": {
                                        "script": script,
                                        "suffix_args": ["{{ files[0].file }}"],
                                    },
                                }
                            },
                        },
                    }
                },
                {
                    "run-jobs": {
                        "kind": "dispatcher",
                        "name": "local_dispatcher",
                        "config": {"max_workers": workers},
                    }
                },
            ],
        },
    }


@pytest.mark.soak
@pytest.mark.integration
@pytest.mark.rabbitmq
def test_pipeline_soak(tmp_path: Path) -> None:
    """Simulate full running pipeline."""
    if not os.getenv("COURIER_SOAK_SECONDS"):
        pytest.skip("Set COURIER_SOAK_SECONDS to opt in to a long-running test")

    broker_url = os.getenv("COURIER_TEST_AMQP_URL")

    assert broker_url, "COURIER_TEST_AMQP_URL is required for the soak test"
    if not sys.platform.startswith("linux"):
        pytest.skip("Resource sampling requires Linux /proc")
