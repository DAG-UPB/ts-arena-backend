"""The ELO_JOB_ENABLED flag and the ELO schedule, with the scheduler faked."""
from __future__ import annotations

import asyncio
import importlib
import logging

import pytest
from apscheduler import CoalescePolicy, ConflictPolicy

import app.core.config as config_module
import app.scheduler.jobs as jobs
import app.scheduler.scheduler as scheduler_module
from app.scheduler.scheduler import ChallengeScheduler

SCHEDULE_ID = "periodic_elo_ranking_calculation"


def _messages(caplog, min_level=logging.INFO):
    return [r.getMessage() for r in caplog.records if r.levelno >= min_level]


@pytest.fixture
def load_flag(monkeypatch):
    """Re-import the config under a given ELO_JOB_ENABLED and return the flag."""
    def load(value):
        if value is None:
            monkeypatch.delenv("ELO_JOB_ENABLED", raising=False)
        else:
            monkeypatch.setenv("ELO_JOB_ENABLED", value)
        return importlib.reload(config_module).Config.ELO_JOB_ENABLED

    yield load
    monkeypatch.undo()
    importlib.reload(config_module)


@pytest.mark.parametrize("value", [None, "", "0", "false", "no", "off", "2", "enabled"])
def test_flag_is_off_unless_set_to_a_true_value(load_flag, value):
    assert load_flag(value) is False


@pytest.mark.parametrize("value", ["1", "true", "TRUE", "Yes", " true "])
def test_flag_is_on_for_one_true_and_yes_in_any_case(load_flag, value):
    assert load_flag(value) is True


class _RecordingScheduler:
    def __init__(self, remove_error=None):
        self.remove_error = remove_error
        self.task = None
        self.schedule = None
        self.removed = []

    async def configure_task(self, func, **kwargs):
        self.task = (func, kwargs)

    async def add_schedule(self, **kwargs):
        self.schedule = kwargs

    async def remove_schedule(self, id):
        self.removed.append(id)
        if self.remove_error:
            raise self.remove_error


def _schedule(monkeypatch, inner, enabled):
    monkeypatch.setattr(scheduler_module.Config, "ELO_JOB_ENABLED", enabled)
    scheduler = ChallengeScheduler.__new__(ChallengeScheduler)
    scheduler.scheduler = inner
    scheduler.logger = logging.getLogger("test-scheduler")
    asyncio.run(scheduler.schedule_periodic_elo_calculation())


def test_disabled_schedules_nothing_and_removes_a_persisted_schedule(monkeypatch, caplog):
    inner = _RecordingScheduler()
    with caplog.at_level(logging.INFO, logger="test-scheduler"):
        _schedule(monkeypatch, inner, enabled=False)

    assert inner.task is None
    assert inner.schedule is None
    assert inner.removed == [SCHEDULE_ID]
    assert "ELO job disabled (ELO_JOB_ENABLED is off)" in _messages(caplog)


def test_a_failing_removal_is_logged_and_does_not_raise(monkeypatch, caplog):
    inner = _RecordingScheduler(remove_error=RuntimeError("data store down"))
    with caplog.at_level(logging.INFO, logger="test-scheduler"):
        _schedule(monkeypatch, inner, enabled=False)
    assert any("Failed to remove the ELO schedule" in m for m in _messages(caplog, logging.ERROR))


def test_enabled_runs_four_times_a_day_on_the_hour(monkeypatch):
    inner = _RecordingScheduler()
    _schedule(monkeypatch, inner, enabled=True)

    func, task_kwargs = inner.task
    assert func is jobs.periodic_elo_ranking_calculation_job
    assert task_kwargs == {"max_running_jobs": 1, "misfire_grace_time": 3600}
    schedule = inner.schedule
    assert schedule["func_or_task_id"] is jobs.periodic_elo_ranking_calculation_job
    assert schedule["id"] == SCHEDULE_ID
    assert (schedule["trigger"].hour, schedule["trigger"].minute) == ("0,6,12,18", "0")
    assert schedule["coalesce"] is CoalescePolicy.latest
    assert schedule["conflict_policy"] is ConflictPolicy.replace
    assert inner.removed == []
