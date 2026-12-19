# Metronome

Cron scheduling that is safe to run on many instances: every scheduled slot runs **exactly once** across all your app instances, with overlap protection, timeouts, and run history.

It is an in-process scheduler, so there is no external service to operate. Use it for nightly cleanups, periodic syncs, reports, and to drive other packages in this set (Tally rollups, Loom recovery, Ferry recovery, Slate reminders and others register jobs with it).

## Install

```bash
dotnet add package abderrelmsd.Metronome
```

## Quick start

```csharp
services.AddMetronome(o => o.TickInterval = TimeSpan.FromSeconds(1));
services.AddMetronomePostgres(connectionString);        // shared store and advisory locks; omit for a single instance

services.AddScheduledJob<NightlyCleanup>();             // a class implementing IScheduledJob, created fresh for each run
services.AddScheduledJob("heartbeat", "*/5 * * * *", async (ctx, ct) => { /* ... */ },
    o => { o.TimeZone = TimeZoneInfo.FindSystemTimeZoneById("Europe/Paris"); o.Timeout = TimeSpan.FromMinutes(2); o.Misfire = MisfirePolicy.FireOnce; });
```

## Cron

Five fields, or six with seconds, plus macros such as `@hourly` and `@daily` (parsed with Cronos). Expressions are evaluated in each job's own time zone, so daylight-saving changes behave as that zone dictates.

## How "exactly once" works

Two layers together:
1. A **distributed lock** per job name (a Postgres session-level advisory lock in production, an in-process lock by default) stops a job from overlapping itself.
2. A **run record with a unique `(job, scheduled_for)` key** makes claiming a slot atomic. Whoever inserts first runs it; everyone else sees the conflict and skips.

Either layer alone is not enough: a lock alone would re-run a slot after it is released, and a unique key alone would allow long runs to overlap.

Slow runs are not replayed. If a run outlasts its interval, the skipped slot is dropped and scheduling resumes at the next slot. If the scheduler loop stalls, only the latest due slot runs.

## Misfires

Per job. `Skip` (default) ignores slots missed during downtime. `FireOnce` runs the latest missed slot exactly once at startup, based on the last recorded run.

## Job instances and lifetimes

A class job is created afresh in a new DI scope for every run, so scoped services (a `DbContext`, the tenant context) are safe. Delegate jobs are stateless and reused. Every job has a timeout (10 minutes by default); when it expires the token is cancelled and the run is recorded as `TimedOut`. On host shutdown, running jobs get `ShutdownGrace` to finish before being cancelled (`Abandoned`).

## Operating jobs

`IMetronome` gives operators: `ListJobsAsync` (schedule, next fire time, last run, paused), `GetRunsAsync` (paged history), `TriggerAsync` (manual run, still respects the lock and marked `IsManual`), and `SetPausedAsync` (pause or resume cluster-wide; the state lives in the store). Manual triggers ignore pause.

## History

Run history is operational, not an audit log. Runs are kept for `HistoryRetention` (14 days) and then hard-deleted; runs left `Running` by a dead instance are marked `Abandoned`. Permanent audit belongs in Chronicle. Scheduler errors, such as a broken store or lock, are logged and never stop the loop.

## Tenancy

Jobs are platform-level and not tenant-scoped. A job that works per tenant iterates the tenants itself, using Bedrock's tenant context.

## Configuration

Section `Metronome`.

| Option | Default | Meaning |
|---|---|---|
| `TickInterval` | `1 s` | How often the scheduler checks for due slots |
| `HistoryRetention` | `14 days` | How long run history is kept |
| `MaintenanceInterval` | `1 min` | How often history is purged and dead runs are swept |
| `ShutdownGrace` | `30 s` | Time running jobs get to finish on shutdown |
| `InstanceId` | generated | Identifies this instance in run records |

Per job: `TimeZone`, `Timeout` and `Misfire`.

## Testing note

The in-memory and Cronos logic is covered. The Postgres advisory-lock and job-store tests need Docker and are skipped without it.

## Depends on

Nothing else from this set of packages (uses Cronos and, for the Postgres store, Npgsql).
