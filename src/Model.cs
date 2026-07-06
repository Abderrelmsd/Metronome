namespace Metronome;

public enum MisfirePolicy
{
    /// <summary>Fires missed during downtime are dropped; the job resumes at its next scheduled time (default).</summary>
    Skip,
    /// <summary>On start-up, if at least one fire was missed since the last recorded run, run once immediately for the latest missed slot.</summary>
    FireOnce,
}

public enum RunStatus { Running = 0, Succeeded = 1, Failed = 2, TimedOut = 3, Abandoned = 4 }

/// <summary>Passed to a job on every execution.</summary>
/// <param name="ScheduledFor">The cron slot this run belongs to (UTC). For manual runs, the trigger time.</param>
/// <param name="Services">A fresh DI scope for this run — jobs may use scoped services.</param>
public sealed record JobContext(string JobName, DateTimeOffset ScheduledFor, DateTimeOffset StartedAt, string InstanceId, bool IsManual, IServiceProvider Services);

/// <summary>A scheduled unit of work. Register with <c>AddScheduledJob&lt;T&gt;()</c>.</summary>
public interface IScheduledJob
{
    /// <summary>Unique, stable name: the key for locks, history and pausing. Letters, digits, '.', '-', '_' and ':'.</summary>
    string Name { get; }

    /// <summary>5-field cron (<c>m h dom mon dow</c>) or 6-field with leading seconds; <c>@hourly</c>, <c>@daily</c>, <c>@weekly</c>, <c>@monthly</c>, <c>@yearly</c> also work.</summary>
    string CronExpression { get; }

    /// <summary>Time zone the cron is evaluated in (DST-aware). Default UTC.</summary>
    TimeZoneInfo TimeZone => TimeZoneInfo.Utc;

    /// <summary>A run is cancelled and recorded as timed out after this long. Default 10 minutes.</summary>
    TimeSpan Timeout => TimeSpan.FromMinutes(10);

    MisfirePolicy Misfire => MisfirePolicy.Skip;

    Task ExecuteAsync(JobContext context, CancellationToken cancellationToken);
}

public sealed record JobRun(Guid Id, string JobName, DateTimeOffset ScheduledFor, DateTimeOffset StartedAt, DateTimeOffset? FinishedAt, RunStatus Status, string InstanceId, string? Error)
{
    public TimeSpan? Duration => FinishedAt - StartedAt;
}

public sealed record JobInfo(string Name, string CronExpression, string TimeZoneId, DateTimeOffset? NextFire, bool Paused, JobRun? LastRun);

public class MetronomeException(string message) : Exception(message);
public sealed class UnknownJobException(string name) : MetronomeException($"No job named '{name}' is registered.");
