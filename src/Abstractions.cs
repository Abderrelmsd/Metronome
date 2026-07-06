namespace Metronome;

/// <summary>A held lock. Dispose to release. For the Postgres lock, the lock also disappears if the holder's process (and so its connection) dies.</summary>
public interface ILockLease : IAsyncDisposable;

/// <summary>Cross-instance mutual exclusion by name.</summary>
public interface IDistributedLock
{
    /// <summary>Returns a lease if the lock was free, otherwise null (never waits).</summary>
    Task<ILockLease?> TryAcquireAsync(string key, CancellationToken cancellationToken = default);
}

/// <summary>Run history and job state shared by all instances. History is short-term operational visibility — not Chronicle-grade audit.</summary>
public interface IJobStore
{
    /// <summary>Atomically records that this instance starts the run for (job, scheduledFor). False if any instance already did — that is what stops duplicate executions of one fire.</summary>
    Task<JobRun?> TryStartRunAsync(string job, DateTimeOffset scheduledFor, DateTimeOffset startedAt, string instanceId, CancellationToken ct);

    Task FinishRunAsync(Guid runId, RunStatus status, DateTimeOffset finishedAt, string? error, CancellationToken ct);
    Task<IReadOnlyList<JobRun>> GetRunsAsync(string job, int take, CancellationToken ct);
    Task<JobRun?> GetLastRunAsync(string job, CancellationToken ct);

    /// <summary>Marks runs still "Running" since before <paramref name="cutoff"/> as abandoned (their instance died). Returns how many.</summary>
    Task<int> SweepAbandonedAsync(DateTimeOffset cutoff, CancellationToken ct);

    /// <summary>Retention: deletes finished runs older than <paramref name="cutoff"/>. Returns how many.</summary>
    Task<int> PurgeAsync(DateTimeOffset cutoff, CancellationToken ct);

    Task SetPausedAsync(string job, bool paused, CancellationToken ct);
    Task<bool> IsPausedAsync(string job, CancellationToken ct);
}

/// <summary>Operations API (Atrium surfaces this).</summary>
public interface IMetronome
{
    Task<IReadOnlyList<JobInfo>> ListJobsAsync(CancellationToken cancellationToken = default);
    Task<IReadOnlyList<JobRun>> GetRunsAsync(string jobName, int take = 20, CancellationToken cancellationToken = default);

    /// <summary>Runs the job now on this instance (still takes the lock, so it can't overlap a scheduled run). Returns the run, or null if it was already running elsewhere.</summary>
    Task<JobRun?> TriggerAsync(string jobName, CancellationToken cancellationToken = default);

    /// <summary>Paused jobs skip their scheduled fires on every instance until resumed.</summary>
    Task SetPausedAsync(string jobName, bool paused, CancellationToken cancellationToken = default);
}
