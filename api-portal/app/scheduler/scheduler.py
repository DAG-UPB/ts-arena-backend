from __future__ import annotations
import asyncio
import logging
from datetime import datetime, timezone
from typing import Any, Optional
from apscheduler import AsyncScheduler, CoalescePolicy, ConflictPolicy
from apscheduler.datastores.sqlalchemy import SQLAlchemyDataStore
from apscheduler.triggers.date import DateTrigger
from apscheduler.triggers.cron import CronTrigger

from app.core.config import Config
from app.scheduler.schedule_validation import describe_overlaps, find_overlaps
from app.scheduler.running_jobs_repair import (
    clear_orphaned_counter,
    find_orphaned_counters,
    has_job_for_task,
    reconcile_running_job_counters,
)
from app.scheduler.stall_detection import find_overdue_schedules
from app.scheduler.schedule_selection import (
    ROUND_TASK_ID,
    in_environment,
    is_active,
    stale_round_schedule_ids,
)
from app.scheduler.jobs import (
    create_round_from_definition_job,
    prepare_round_context_data_job,
    periodic_challenge_scores_evaluation_job,
    periodic_forecast_scoring_job,
    periodic_elo_ranking_calculation_job,
    periodic_arena_score_calculation_job,
    periodic_participation_check_job,
    startup_elo_check_job
)
import yaml
from pathlib import Path

# How often the monitor re-checks for an orphaned running_jobs counter, and how many
# consecutive checks must agree before it is cleared. An orphaned counter is a permanent
# condition, so there is no need to check often; requiring two agreeing observations
# keeps a momentary read against a busy scheduler from ever triggering a repair.
# Worst case a mid-life leak is repaired ~2 intervals after it happens (backend-75).
ORPHANED_COUNTER_CHECK_INTERVAL_SECONDS = 300.0
ORPHANED_COUNTER_CONFIRMATIONS = 2

# A schedule left unacquired this long past its fire time, on two consecutive checks,
# means the scheduler loop is asleep and will not wake on its own (backend-118).
STALL_CHECK_INTERVAL_SECONDS = 300.0
STALL_GRACE_SECONDS = 300.0
STALL_CONFIRMATIONS = 2
# A stall that is back within this window is not fixed by restarting; restarting again
# would only cancel running jobs over and over.
STALL_RESTART_COOLDOWN_SECONDS = 3600.0
RESTART_RETRY_INTERVAL_SECONDS = 60.0

ARENA_SCORE_SCHEDULE_ID = "periodic_arena_score_calculation"
ELO_SCHEDULE_ID = "periodic_elo_ranking_calculation"


class ChallengeScheduler:
    """Wraps APScheduler v4 AsyncScheduler and challenge job scheduling with auto-recovery.

    Note: APScheduler v4 alpha has a known bug where exceptions (e.g. a KeyError
    in ``_running_jobs.remove``) can crash ``run_until_stopped`` internally.
    This wrapper detects that crash and respawns a fresh scheduler instance.
    """

    def __init__(
        self,
        database_url: str,
        *,
        logger: Optional[logging.Logger] = None,
        max_restart_attempts: int = 5,
        restart_delay: float = 5.0,
    ) -> None:
        self._database_url = database_url  # Store for recreation after crash
        self.scheduler = self._create_scheduler()
        self._started = False
        self.logger = logger or logging.getLogger("challenge-scheduler")
        self._monitor_task: Optional[asyncio.Task] = None
        self._scheduler_task: Optional[asyncio.Task] = None  # Tracks the runner task
        self._ready_event = asyncio.Event()  # Set when the runner has entered the scheduler context
        self._shutdown_event = asyncio.Event()
        self._max_restart_attempts = max_restart_attempts
        self._restart_delay = restart_delay
        self._restart_count = 0
        self._config_path: Optional[str] = None
        # {task_id: (observed_running_jobs, consecutive_observations)} — see
        # _check_for_orphaned_counters.
        self._orphan_watch: dict[str, tuple[int, int]] = {}
        self._stall_observations = 0
        self._last_stall_restart: Optional[float] = None
        self._restart_pending = False
        # Definition ids allowed to create rounds; None until a schedule file was loaded.
        self._round_definition_ids: Optional[set[int]] = None
        self._round_schedules_loaded = asyncio.Event()

    def _create_scheduler(self) -> AsyncScheduler:
        """Create a new AsyncScheduler instance with the configured data store."""
        data_store = SQLAlchemyDataStore(engine_or_url=self._database_url)
        return AsyncScheduler(data_store=data_store)

    async def start(self) -> None:
        """Start the scheduler with automatic recovery monitoring."""
        if not self._started:
            try:
                self._ready_event.clear()
                self._shutdown_event.clear()

                # Repair any running_jobs counter left orphaned by a previous run that
                # died between acquiring and releasing a job. Must happen before the
                # runner starts acquiring, so the recompute cannot race an acquisition.
                # A counter left standing here permanently starves its task of execution
                # slots and survives restarts untouched (backend-75).
                await reconcile_running_job_counters(self._database_url, self.logger)

                # Spawn the runner task. It owns the scheduler's async context
                # for its full lifetime; nobody else may enter/exit it.
                self._scheduler_task = asyncio.create_task(
                    self._run_scheduler_with_crash_handling(),
                    name="scheduler-runner"
                )

                # Wait until the runner has entered the scheduler's async context
                # so subsequent add_schedule calls have a working data store.
                await self._wait_until_ready()

                self._started = True
                self.logger.info("Scheduler started in background.")

                # Schedule the periodic challenge scores evaluation job (every 30 minutes)
                # Called after _started is set to True to avoid recursion
                await self.schedule_periodic_scores_evaluation()

                # Schedule the ELO ranking calculation job (4x daily)
                await self.schedule_periodic_elo_calculation()

                # Schedule the Arena Score calculation job when enabled (never raises)
                await self.schedule_periodic_arena_score_calculation()

                # Schedule the daily participation check (backend #92)
                await self.schedule_periodic_participation_check()

                # Schedule forecast scoring (never raises)
                await self.schedule_periodic_forecast_scoring()

                # Run startup ELO check in background (don't block startup!)
                # This allows the application to become healthy before calculation starts
                asyncio.create_task(
                    self._delayed_startup_elo_check(),
                    name="startup-elo-check"
                )

                # Start the monitoring task for auto-recovery
                if self._monitor_task is None or self._monitor_task.done():
                    self._monitor_task = asyncio.create_task(
                        self._monitor_scheduler(),
                        name="scheduler-monitor"
                    )
                    self.logger.info("Scheduler monitoring task started.")
            except Exception as e:
                self.logger.error(f"Failed to start scheduler: {e}", exc_info=True)
                self._started = False
                raise

    async def _wait_until_ready(self, timeout: float = 30.0) -> None:
        """Wait until the runner task has entered the scheduler's async context."""
        try:
            await asyncio.wait_for(self._ready_event.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            self.logger.error(
                f"Scheduler did not become ready within {timeout}s; "
                "the runner task likely failed during context entry."
            )
            # Surface the underlying error if the runner already crashed.
            if self._scheduler_task and self._scheduler_task.done():
                exc = self._scheduler_task.exception()
                if exc is not None:
                    raise exc
            raise

    async def _run_scheduler_with_crash_handling(self) -> None:
        """Run the scheduler entirely inside this task.

        Both ``__aenter__`` and ``__aexit__`` happen here, satisfying anyio's
        same-task cancel-scope rule. On crash, the exception propagates and the
        ``async with`` block tears down state in this task before the exception
        leaves it.
        """
        try:
            async with self.scheduler:
                # Signal readiness only after the context is fully entered so
                # callers can safely use add_schedule().
                self._ready_event.set()
                await self.scheduler.run_until_stopped()
        except asyncio.CancelledError:
            # Normal shutdown / restart path — let cancellation propagate.
            raise
        except Exception as e:
            self.logger.error(f"Scheduler run_until_stopped crashed: {e}", exc_info=True)
            raise  # Re-raise so the monitor sees the failure
        finally:
            # Clear readiness so future restarts wait for the new context entry.
            self._ready_event.clear()

    async def _delayed_startup_elo_check(self) -> None:
        """
        Run startup ELO check with a delay to avoid blocking application startup.
        
        This runs in a background task so the application can become healthy
        and respond to requests while ELO calculations run.
        """
        if not Config.ELO_JOB_ENABLED:
            return
        try:
            # Small delay to let the application fully start
            await asyncio.sleep(5)

            # This check runs the ELO service directly, not as a scheduler task, so
            # max_running_jobs does not serialise it against the scheduled ELO job. If a
            # fire is already queued or running, starting here would put two full ~2 h
            # runs on the same event loop, writing the same rows (backend-75). Let the
            # scheduler have it: the schedule's misfire_grace_time already covers the
            # catch-up case this check exists for.
            elo_task_id = f"{periodic_elo_ranking_calculation_job.__module__}:{periodic_elo_ranking_calculation_job.__qualname__}"
            if await has_job_for_task(self._database_url, elo_task_id, self.logger):
                self.logger.info(
                    "Skipping startup ELO check: the scheduled ELO job already has a "
                    "queued or running fire, which will produce today's rankings."
                )
                return

            self.logger.info("Starting background ELO check...")
            await startup_elo_check_job()
        except Exception as e:
            self.logger.error(f"Background ELO check failed: {e}", exc_info=True)
            # Don't re-raise - this is a background task

    async def shutdown(self) -> None:
        """Gracefully shutdown the scheduler and monitoring task."""
        self.logger.info("Initiating scheduler shutdown...")
        self._shutdown_event.set()

        # Cancel monitoring task first so it does not try to restart us mid-shutdown
        if self._monitor_task and not self._monitor_task.done():
            self._monitor_task.cancel()
            try:
                await asyncio.wait_for(asyncio.shield(self._monitor_task), timeout=3.0)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                self.logger.debug("Monitor task cancellation completed.")

        if self._started:
            self._started = False  # Prevent restart attempts during shutdown
            try:
                await self._stop_scheduler_task(graceful_timeout=5.0, hard_timeout=3.0)
            finally:
                self.logger.info("Scheduler shut down.")

    async def _stop_scheduler_task(
        self,
        *,
        graceful_timeout: float = 5.0,
        hard_timeout: float = 3.0,
    ) -> None:
        """Stop the runner task. Cleanup happens inside that task's ``async with``."""
        if not self._scheduler_task or self._scheduler_task.done():
            return

        # Try a graceful stop first: ask the scheduler to exit run_until_stopped,
        # then let the runner task's `async with` exit cleanly in its own task.
        try:
            await asyncio.wait_for(self.scheduler.stop(), timeout=graceful_timeout)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            pass
        except Exception as e:
            self.logger.warning(f"Error signalling scheduler stop: {e}")

        try:
            await asyncio.wait_for(self._scheduler_task, timeout=graceful_timeout)
            return
        except asyncio.TimeoutError:
            self.logger.warning("Scheduler runner did not stop gracefully; cancelling.")
        except (asyncio.CancelledError, Exception):
            # Task already crashed or was cancelled — that's fine, we're stopping.
            return

        # Force cancel and wait briefly. The cancel propagates into the runner
        # task where the `async with` performs cleanup.
        self._scheduler_task.cancel()
        try:
            await asyncio.wait_for(self._scheduler_task, timeout=hard_timeout)
        except (asyncio.TimeoutError, asyncio.CancelledError, Exception):
            pass

    async def load_recurring_schedules(self, config_path: str) -> None:
        """
        Loads recurring challenge creation schedules from a YAML file and registers cron jobs.
        Also syncs definitions to the database for the challenge definitions table.
        """
        self._config_path = config_path  # Store for potential restart
        try:
            await self._load_recurring_schedules(config_path)
        finally:
            self._round_schedules_loaded.set()

    async def _load_recurring_schedules(self, config_path: str) -> None:
        await self._ensure_started()
        path = Path(config_path)
        if not path.exists():
            self.logger.warning(f"Challenge schedule config not found: {config_path}")
            return

        try:
            with open(path, 'r') as f:
                data = yaml.safe_load(f) or {}
        except Exception as e:
            self.logger.exception(f"Error loading schedule config from {config_path}: {e}")
            return

        all_schedules = data.get("schedules", [])
        environment = Config.ARENA_ENVIRONMENT
        schedules = []
        for schedule_config in all_schedules:
            if in_environment(schedule_config, environment):
                schedules.append(schedule_config)
            else:
                self.logger.info(
                    f"Schedule '{schedule_config.get('id')}' is limited to "
                    f"{schedule_config.get('environments')}; skipped in environment "
                    f"'{environment or 'unset'}'."
                )
        wanted_ids = {
            s.get("id") for s in schedules if s.get("id") and s.get("cron") and is_active(s)
        }
        self.logger.info(
            f"Found {len(all_schedules)} recurring schedules in {config_path}, "
            f"{len(wanted_ids)} creating rounds here"
        )

        # Overlapping registration windows starve whichever challenge the model
        # uploader reaches second. Report loudly, but keep loading — a bad config
        # should not leave the platform with no rounds at all. The shipped config is
        # kept overlap-free by test_schedule_validation.py.
        try:
            overlaps = find_overlaps([s for s in schedules if is_active(s)])
            for message in describe_overlaps(overlaps):
                self.logger.error(f"Overlapping registration windows: {message}")
        except Exception as e:
            self.logger.exception(f"Could not validate registration windows: {e}")

        # Import here to avoid circular imports
        from app.database.connection import SessionLocal
        from app.services.challenge_service import ChallengeService

        startup_runs: list[tuple[str, int]] = []

        for schedule_config in schedules:
            schedule_id = schedule_config.get("id")
            cron_expression = schedule_config.get("cron")
            run_on_startup = schedule_config.get("run_on_startup", False)

            if not schedule_id or not cron_expression:
                self.logger.warning(f"Skipping invalid schedule entry: {schedule_config}")
                continue

            try:
                # Sync definition to database, also for inactive schedules: their
                # definition and history stay visible.
                definition_id = None
                async with SessionLocal() as session:
                    challenge_service = ChallengeService(session, scheduler=self)
                    definition_id = await challenge_service.sync_definition_from_yaml(schedule_id, schedule_config)

                if definition_id is None:
                    self.logger.error(f"Failed to sync definition for {schedule_id}")
                    continue

                if schedule_id not in wanted_ids:
                    self.logger.info(f"Schedule '{schedule_id}' is inactive; it creates no rounds.")
                    continue

                # conflict_policy=replace: the schedule persists in the SQLAlchemy data
                # store across restarts and add_schedule() defaults to do_nothing, so
                # without this an existing row keeps its original trigger forever — the
                # cron in the YAML would be silently ignored on every redeploy.
                await self.scheduler.add_schedule(
                    func_or_task_id=create_round_from_definition_job,
                    trigger=CronTrigger.from_crontab(cron_expression, timezone=timezone.utc),
                    id=schedule_id,
                    args=[definition_id],
                    coalesce=CoalescePolicy.latest,
                    misfire_grace_time=600,
                    conflict_policy=ConflictPolicy.replace,
                )
                self.logger.info(f"Upserted cron schedule '{schedule_id}' with cron '{cron_expression}'")

                if run_on_startup:
                    startup_runs.append((schedule_id, definition_id))

            except Exception as e:
                self.logger.exception(f"Failed to add or run schedule '{schedule_id}': {e}")

        await self._remove_stale_round_schedules(wanted_ids)
        self._round_definition_ids = await self._stored_round_definition_ids(wanted_ids)
        self._round_schedules_loaded.set()

        # After the allowed set is known, so the job's guard does not wait on this load.
        for schedule_id, definition_id in startup_runs:
            try:
                self.logger.info(f"Executing '{schedule_id}' on startup.")
                await create_round_from_definition_job(definition_id)
            except Exception as e:
                self.logger.exception(f"Failed to run schedule '{schedule_id}' on startup: {e}")

    async def _remove_stale_round_schedules(self, wanted_ids: set[str]) -> None:
        """Drop the cron job of every round schedule no longer wanted by the YAML."""
        try:
            existing = [(s.id, s.task_id) for s in await self.scheduler.get_schedules()]
        except Exception as e:
            self.logger.exception(f"Could not list schedules to remove stale ones: {e}")
            return
        for schedule_id in stale_round_schedule_ids(existing, wanted_ids):
            try:
                await self.scheduler.remove_schedule(schedule_id)
                self.logger.warning(
                    f"Removed cron schedule '{schedule_id}': not active in the schedule "
                    "config. Its definition and history stay."
                )
            except Exception as e:
                self.logger.exception(f"Failed to remove schedule '{schedule_id}': {e}")

    async def _stored_round_definition_ids(self, wanted_ids: set[str]) -> Optional[set[int]]:
        """Definition ids of the wanted round schedules as stored, i.e. what will fire.

        Read from the store rather than from this load, so a definition whose sync failed
        keeps its rounds. None (no guard) if the store cannot be read.
        """
        try:
            stored = await self.scheduler.get_schedules()
        except Exception as e:
            self.logger.exception(f"Could not list schedules for the round guard: {e}")
            return None
        return {
            s.args[0]
            for s in stored
            if s.task_id == ROUND_TASK_ID and s.id in wanted_ids and s.args
        }

    async def round_definition_allowed(self, definition_id: int, timeout: float = 120.0) -> bool:
        """False if a schedule file is loaded and does not let this definition create rounds."""
        try:
            await asyncio.wait_for(self._round_schedules_loaded.wait(), timeout=timeout)
        except asyncio.TimeoutError:
            self.logger.warning(
                f"Schedule config not loaded after {timeout:.0f}s; allowing definition "
                f"{definition_id}."
            )
            return True
        if self._round_definition_ids is None:
            return True
        return definition_id in self._round_definition_ids

    async def schedule_challenge_preparation(
        self,
        job_id: str,
        round_id: int,
        run_at: datetime
    ) -> None:
        """
        Schedules a one-time job to prepare challenge context data.
        """
        await self._ensure_started()
        
        try:
            # Ensure run_at is timezone-aware (UTC)
            if run_at.tzinfo is None:
                run_at = run_at.replace(tzinfo=timezone.utc)
            
            await self.scheduler.add_schedule(
                func_or_task_id=prepare_round_context_data_job,
                trigger=DateTrigger(run_at),
                id=job_id,
                args=[round_id],
                coalesce=CoalescePolicy.latest,
                misfire_grace_time=300,  # 5 minute grace period
            )
            self.logger.info(
                f"Scheduled challenge preparation job '{job_id}' "
                f"for challenge {round_id} at {run_at}"
            )
        except Exception as e:
            self.logger.exception(
                f"Failed to schedule preparation job for challenge {round_id}: {e}"
            )
            raise


    async def schedule_periodic_scores_evaluation(self) -> None:
        """
        Schedules the periodic challenge scores evaluation job.
        Runs at fixed times every 30 minutes (e.g., 12:00, 12:30, 13:00, etc.)
        to evaluate scores for active/completed challenges.

        Uses fixed minute intervals (0, 30) so the job always runs
        at the same times regardless of when the service starts.
        """
        # Note: _ensure_started() is not called here to avoid recursion
        # This method is only called from start() after the scheduler is already started

        try:
            # Run at fixed minute marks: :00, :30
            # This ensures consistent execution times (e.g., 12:00, 12:30, 13:00)
            # regardless of service restart time
            await self.scheduler.configure_task(
                periodic_challenge_scores_evaluation_job,
                max_running_jobs=1,
                misfire_grace_time=300,
            )
            # misfire_grace_time MUST be set on the SCHEDULE, not only the task:
            # APScheduler derives each queued job's start_deadline from the
            # schedule's misfire_grace_time, and add_schedule() does not inherit
            # the value configured on the task above. Without it, start_deadline
            # is NULL and stale fires queue indefinitely behind a stuck run until
            # the backlog starves all job acquisition (backend-48). At 300 s a
            # fire expires well inside the 30-min cadence, bounding the backlog.
            # conflict_policy=replace: the schedule persists in the SQLAlchemy data
            # store across restarts, and add_schedule defaults to do_nothing — so an
            # existing row (created before this fix, with a NULL misfire_grace_time)
            # would otherwise never pick up the value above. replace rewrites it.
            await self.scheduler.add_schedule(
                func_or_task_id=periodic_challenge_scores_evaluation_job,
                trigger=CronTrigger(minute="0,30"),
                id="periodic_challenge_scores_evaluation",
                coalesce=CoalescePolicy.latest,
                misfire_grace_time=300,
                conflict_policy=ConflictPolicy.replace,
            )
            self.logger.info(
                "Scheduled periodic challenge scores evaluation job "
                "(runs at :00, :30 of every hour)"
            )
        except Exception as e:
            self.logger.exception(f"Failed to schedule periodic scores evaluation job: {e}")
            raise

    async def schedule_periodic_elo_calculation(self) -> None:
        """
        Schedules the periodic ELO ranking calculation job while ELO_JOB_ENABLED is on.
        Runs 4x daily at 00:00, 06:00, 12:00, 18:00 UTC to calculate
        bootstrapped ELO ratings for all models. With the flag off, removes its schedule.
        """
        # Note: _ensure_started() is not called here to avoid recursion
        # This method is only called from start() after the scheduler is already started

        if not Config.ELO_JOB_ENABLED:
            try:
                # The data store keeps schedules across restarts, so drop one left from when the flag was on
                await self.scheduler.remove_schedule(ELO_SCHEDULE_ID)
                self.logger.info("ELO job disabled (ELO_JOB_ENABLED is off)")
            except Exception as e:
                self.logger.exception(f"Failed to remove the ELO schedule: {e}")
            return

        try:
            # Run 4x daily at fixed hours: 00:00, 06:00, 12:00, 18:00 UTC
            await self.scheduler.configure_task(
                periodic_elo_ranking_calculation_job,
                max_running_jobs=1,
                misfire_grace_time=3600,
            )
            # Set misfire_grace_time on the schedule (not only the task) so queued
            # fires get a non-NULL start_deadline and expire instead of piling up
            # behind a stuck run — same unbounded-backlog shape as the eval job,
            # just at a 6-hour cadence (backend-48). 3600 s stays well inside it.
            # replace: same persistent-store reason as the eval schedule — overwrite
            # the pre-existing NULL-misfire_grace_time row so the deadline takes hold.
            await self.scheduler.add_schedule(
                func_or_task_id=periodic_elo_ranking_calculation_job,
                trigger=CronTrigger(hour="0,6,12,18", minute="0"),
                id=ELO_SCHEDULE_ID,
                coalesce=CoalescePolicy.latest,
                misfire_grace_time=3600,
                conflict_policy=ConflictPolicy.replace,
            )
            self.logger.info(
                "Scheduled periodic ELO ranking calculation job "
                "(runs at 00:00, 06:00, 12:00, 18:00 UTC)"
            )
        except Exception as e:
            self.logger.exception(f"Failed to schedule periodic ELO calculation job: {e}")
            raise

    async def schedule_periodic_arena_score_calculation(self) -> None:
        """
        Runs the Arena Score job at :40 of 03, 09, 15 and 21 UTC while ARENA_SCORE_JOB_ENABLED
        is on; with the flag off, removes its schedule. Logs instead of raising.
        """
        try:
            if Config.ARENA_SCORE_JOB_ENABLED:
                await self.scheduler.configure_task(
                    periodic_arena_score_calculation_job,
                    max_running_jobs=1,
                    misfire_grace_time=3600,
                )
                # replace, so the persisted schedule picks up changes to this configuration
                await self.scheduler.add_schedule(
                    func_or_task_id=periodic_arena_score_calculation_job,
                    trigger=CronTrigger(hour="3,9,15,21", minute="40"),
                    id=ARENA_SCORE_SCHEDULE_ID,
                    coalesce=CoalescePolicy.latest,
                    misfire_grace_time=3600,
                    conflict_policy=ConflictPolicy.replace,
                )
                self.logger.info(
                    "Scheduled periodic Arena Score calculation job "
                    "(runs at 03:40, 09:40, 15:40, 21:40 UTC)"
                )
            else:
                # The data store keeps schedules across restarts, so drop one left from when the flag was on
                await self.scheduler.remove_schedule(ARENA_SCORE_SCHEDULE_ID)
                self.logger.info("Arena Score job disabled (ARENA_SCORE_JOB_ENABLED is off)")
        except Exception as e:
            self.logger.exception(f"Failed to schedule Arena Score job: {e}")

    async def schedule_periodic_participation_check(self) -> None:
        """
        Schedules the daily participation check (backend #92).

        Runs at 04:30 UTC, outside every definition's
        registration window (the earliest opens at 04:45), so the check never reads a
        round whose window is still filling up.
        """
        # Note: _ensure_started() is not called here to avoid recursion
        # This method is only called from start() after the scheduler is already started

        try:
            await self.scheduler.configure_task(
                periodic_participation_check_job,
                max_running_jobs=1,
                misfire_grace_time=3600,
            )
            # Same reasoning as the eval and ELO schedules: set misfire_grace_time on the
            # SCHEDULE so a queued fire gets a start_deadline and expires instead of
            # piling up, and conflict_policy=replace so an existing row in the persistent
            # data store picks up changes to this configuration (backend-48).
            await self.scheduler.add_schedule(
                func_or_task_id=periodic_participation_check_job,
                trigger=CronTrigger(hour="4", minute="30"),
                id="periodic_participation_check",
                coalesce=CoalescePolicy.latest,
                misfire_grace_time=3600,
                conflict_policy=ConflictPolicy.replace,
            )
            self.logger.info(
                "Scheduled daily participation check job (runs at 04:30 UTC)"
            )
        except Exception as e:
            self.logger.exception(f"Failed to schedule participation check job: {e}")
            raise

    async def schedule_periodic_forecast_scoring(self) -> None:
        """Runs at :15 and :45, between the arena scorer's runs. Logs instead of raising."""
        try:
            await self.scheduler.configure_task(
                periodic_forecast_scoring_job,
                max_running_jobs=1,
                misfire_grace_time=300,
            )
            # replace, so the persisted schedule picks up changes to this configuration
            await self.scheduler.add_schedule(
                func_or_task_id=periodic_forecast_scoring_job,
                trigger=CronTrigger(minute="15,45"),
                id="periodic_forecast_scoring",
                coalesce=CoalescePolicy.latest,
                misfire_grace_time=300,
                conflict_policy=ConflictPolicy.replace,
            )
            self.logger.info(
                "Scheduled periodic forecast scoring job (runs at :15, :45 of every hour)"
            )
        except Exception as e:
            self.logger.exception(f"Failed to schedule forecast scoring job: {e}")

    async def _ensure_started(self) -> None:
        if not self._started:
            await self.start()
    
    async def _monitor_scheduler(self) -> None:
        """
        Monitors the scheduler and automatically restarts it if it crashes.
        Runs in the background as a separate task.
        
        This now properly detects crashes by checking if the scheduler task has
        completed unexpectedly, rather than just checking scheduler.state.
        """
        self.logger.info("Scheduler monitoring started.")

        loop = asyncio.get_running_loop()
        next_orphan_check = loop.time() + ORPHANED_COUNTER_CHECK_INTERVAL_SECONDS
        next_stall_check = loop.time() + STALL_CHECK_INTERVAL_SECONDS
        next_restart_retry = loop.time()

        while not self._shutdown_event.is_set():
            try:
                # Wait a bit before checking
                await asyncio.sleep(10)

                if self._shutdown_event.is_set():
                    break

                # A slot counter can also be orphaned mid-life, with the process staying
                # up — that is how the ELO job stayed dead for ten days before anyone
                # noticed. Waiting for the next restart to repair it is not good enough
                # (backend-75).
                if self._started and loop.time() >= next_orphan_check:
                    next_orphan_check = (
                        loop.time() + ORPHANED_COUNTER_CHECK_INTERVAL_SECONDS
                    )
                    await self._check_for_orphaned_counters()

                # A failed restart leaves _started False, which every other branch
                # requires; without this the scheduler stays dead for good.
                if (
                    not self._started
                    and self._restart_pending
                    and loop.time() >= next_restart_retry
                ):
                    next_restart_retry = loop.time() + RESTART_RETRY_INTERVAL_SECONDS
                    if self._restart_count >= self._max_restart_attempts:
                        self._restart_count = 0
                    await self._attempt_restart()
                    continue

                if self._started and loop.time() >= next_stall_check:
                    next_stall_check = loop.time() + STALL_CHECK_INTERVAL_SECONDS
                    if await self._check_for_stall() and not self._shutdown_event.is_set():
                        if (
                            self._last_stall_restart is not None
                            and loop.time() - self._last_stall_restart
                            < STALL_RESTART_COOLDOWN_SECONDS
                        ):
                            self.logger.error(
                                "Scheduler still stalled after a restart within the "
                                "cooldown; not restarting again. Needs investigation."
                            )
                        else:
                            self._last_stall_restart = loop.time()
                            await self._attempt_restart()

                # Check if scheduler task has crashed (completed unexpectedly)
                if self._started and self._scheduler_task:
                    if self._scheduler_task.done():
                        # Scheduler task completed - this means it crashed
                        try:
                            # This will raise the exception that caused the crash
                            self._scheduler_task.result()
                            # If we get here, the task completed normally (shouldn't happen)
                            self.logger.warning("Scheduler task exited unexpectedly without error")
                        except asyncio.CancelledError:
                            # Task was cancelled, likely during shutdown
                            if not self._shutdown_event.is_set():
                                self.logger.warning("Scheduler task was cancelled unexpectedly")
                        except Exception as e:
                            self.logger.error(
                                f"Scheduler task crashed with error: {e}",
                                exc_info=True
                            )
                        
                        # Attempt restart if not shutting down
                        if not self._shutdown_event.is_set():
                            await self._attempt_restart()
                
            except asyncio.CancelledError:
                self.logger.info("Scheduler monitoring cancelled.")
                break
            except Exception as e:
                self.logger.error(f"Error in scheduler monitor: {e}", exc_info=True)
                await asyncio.sleep(5)
        
        self.logger.info("Scheduler monitoring stopped.")

    async def _check_for_orphaned_counters(self) -> None:
        """Clear a ``running_jobs`` counter that is standing with no acquired job.

        Acquisition writes ``jobs.acquired_by`` and increments ``tasks.running_jobs`` in
        one transaction, so a reader can never legitimately see the counter without the
        job row. The anomaly is nevertheless required on
        ``ORPHANED_COUNTER_CONFIRMATIONS`` consecutive checks, at the same counter value,
        before anything is written — and the write itself is a compare-and-swap, so a
        concurrent acquisition turns it into a no-op instead of a lost update.
        """
        orphaned = await find_orphaned_counters(self._database_url, self.logger)

        # Drop watch entries whose anomaly has gone away or changed value.
        self._orphan_watch = {
            task_id: (value, count)
            for task_id, (value, count) in self._orphan_watch.items()
            if orphaned.get(task_id) == value
        }

        for task_id, value in orphaned.items():
            _, seen = self._orphan_watch.get(task_id, (value, 0))
            seen += 1
            if seen < ORPHANED_COUNTER_CONFIRMATIONS:
                self._orphan_watch[task_id] = (value, seen)
                self.logger.warning(
                    f"Task '{task_id}' reports running_jobs={value} with no acquired "
                    f"job ({seen}/{ORPHANED_COUNTER_CONFIRMATIONS} observations). "
                    "Its fires cannot be executed while this holds."
                )
                continue

            self._orphan_watch.pop(task_id, None)
            await clear_orphaned_counter(
                self._database_url, task_id, value, self.logger
            )

    async def _check_for_stall(self) -> bool:
        """True once overdue, unacquired schedules are seen on consecutive checks."""
        overdue = await find_overdue_schedules(
            self._database_url,
            STALL_GRACE_SECONDS,
            identity=self.scheduler.identity,
            logger=self.logger,
        )
        if not overdue:
            self._stall_observations = 0
            return False

        self._stall_observations += 1
        if self._stall_observations < STALL_CONFIRMATIONS:
            self.logger.warning(
                f"{len(overdue)} schedule(s) overdue and unacquired ({', '.join(overdue)}); "
                f"{self._stall_observations}/{STALL_CONFIRMATIONS} observations."
            )
            return False

        self._stall_observations = 0
        self.logger.critical(
            f"Scheduler loop stalled: {len(overdue)} schedule(s) overdue and unacquired "
            f"({', '.join(overdue)}). Restarting the scheduler (backend-118)."
        )
        return True

    async def _attempt_restart(self) -> None:
        """Attempts to restart the scheduler after a crash.

        APScheduler v4 alpha requires creating a new AsyncScheduler instance
        after a crash because the internal state is corrupted. We also need
        to stay strictly within the same task for context entry/exit, which
        is why all the `async with` work happens inside the runner task.
        """
        if self._restart_count >= self._max_restart_attempts:
            self.logger.error(
                f"Maximum restart attempts ({self._max_restart_attempts}) reached. "
                "Retrying every minute."
            )
            self._started = False
            self._restart_pending = True
            return

        self._restart_count += 1
        self.logger.warning(
            f"Attempting scheduler restart {self._restart_count}/{self._max_restart_attempts}..."
        )

        try:
            self._started = False

            # Tear down the dead runner task. Its in-task `async with` handles
            # cleanup of the old scheduler's cancel scopes — we never touch
            # them from this (monitor) task.
            await self._stop_scheduler_task(graceful_timeout=3.0, hard_timeout=3.0)

            # Wait before restarting
            await asyncio.sleep(self._restart_delay)

            # Same reason as in start(): the crash may have discarded a scheduler
            # instance mid-job, leaking that task's slot counter. The dead runner is
            # already stopped, so nothing is acquiring and the recompute is safe.
            await reconcile_running_job_counters(self._database_url, self.logger)

            # Create a NEW scheduler instance (required after crash in v4 alpha)
            self.scheduler = self._create_scheduler()
            self.logger.info("Created new scheduler instance for restart.")

            # Spawn a fresh runner task that owns the new scheduler context.
            self._ready_event.clear()
            self._scheduler_task = asyncio.create_task(
                self._run_scheduler_with_crash_handling(),
                name="scheduler-runner"
            )

            await self._wait_until_ready()

            self._started = True
            self.logger.info("Scheduler restarted successfully.")

            # Reschedule periodic evaluation
            await self.schedule_periodic_scores_evaluation()

            # Reschedule forecast scoring (never raises)
            await self.schedule_periodic_forecast_scoring()

            # Reschedule ELO calculation
            await self.schedule_periodic_elo_calculation()

            # Reschedule Arena Score calculation (never raises)
            await self.schedule_periodic_arena_score_calculation()

            # Reload config if available
            if self._config_path:
                try:
                    await self.load_recurring_schedules(self._config_path)
                except Exception as e:
                    self.logger.error(f"Failed to reload schedules after restart: {e}")

            # Reset restart counter on successful restart
            self._restart_count = 0
            self._restart_pending = False

        except Exception as e:
            self.logger.error(
                f"Failed to restart scheduler (attempt {self._restart_count}): {e}",
                exc_info=True
            )
            # The monitor retries every RESTART_RETRY_INTERVAL_SECONDS
            self._restart_pending = True
