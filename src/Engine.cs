using System.Collections.Concurrent;
using System.Text.RegularExpressions;
using Cronos;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Metronome;

public sealed class MetronomeOptions
{
    public const string SectionName = "Metronome";

    /// <summary>How often the scheduler checks for due jobs.</summary>
    public TimeSpan TickInterval { get; set; } = TimeSpan.FromSeconds(1);
    /// <summary>Run history older than this is deleted (short-term operational visibility, not permanent audit).</summary>
    public TimeSpan HistoryRetention { get; set; } = TimeSpan.FromDays(14);
    public TimeSpan MaintenanceInterval { get; set; } = TimeSpan.FromMinutes(1);
    /// <summary>On shutdown, wait this long for running jobs to finish before cancelling them.</summary>
    public TimeSpan ShutdownGrace { get; set; } = TimeSpan.FromSeconds(30);
    /// <summary>Identifies this instance in run history. Default: machine name + process id.</summary>
    public string? InstanceId { get; set; }
}

internal sealed record JobRegistration(Func<IServiceProvider, IScheduledJob> Create);

internal sealed partial class MetronomeEngine : IMetronome
{
    private sealed class State(IScheduledJob job, CronExpression cron)
    {
        public IScheduledJob Job { get; } = job;
        public CronExpression Cron { get; } = cron;
        public DateTimeOffset? NextFire;
    }

    private readonly Dictionary<string, State> _jobs = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<Task, byte> _running = new();
    private readonly IDistributedLock _lock;
    private readonly IJobStore _store;
    private readonly IServiceScopeFactory _scopes;
    private readonly MetronomeOptions _o;
    private readonly TimeProvider _time;
    private readonly ILogger<MetronomeEngine> _logger;
    private readonly string _instance;
    private bool _initialized;

    public MetronomeEngine(IEnumerable<JobRegistration> registrations, IServiceProvider sp, IDistributedLock @lock, IJobStore store, IServiceScopeFactory scopes,
        IOptions<MetronomeOptions> options, TimeProvider time, ILogger<MetronomeEngine> logger)
    {
        (_lock, _store, _scopes, _o, _time, _logger) = (@lock, store, scopes, options.Value, time, logger);
        _instance = _o.InstanceId ?? $"{Environment.MachineName}:{Environment.ProcessId}";

        using var scope = scopes.CreateScope();
        foreach (var reg in registrations)
        {
            var job = reg.Create(scope.ServiceProvider);
            if (!NameRegex().IsMatch(job.Name)) throw new MetronomeException($"Job name '{job.Name}' must be 1-100 chars of letters, digits, '.', '-', '_' or ':'.");
            if (_jobs.ContainsKey(job.Name)) throw new MetronomeException($"Duplicate job name '{job.Name}'.");
            _jobs[job.Name] = new State(job, ParseCron(job));
        }
    }

    [GeneratedRegex(@"^[A-Za-z0-9][A-Za-z0-9._\-:]{0,99}$")]
    private static partial Regex NameRegex();

    internal static CronExpression ParseCron(IScheduledJob job)
    {
        var expr = job.CronExpression?.Trim() ?? "";
        var fields = expr.Split((char[]?)null, StringSplitOptions.RemoveEmptyEntries).Length;
        try { return CronExpression.Parse(expr, fields == 6 ? CronFormat.IncludeSeconds : CronFormat.Standard); }
        catch (CronFormatException ex) { throw new MetronomeException($"Job '{job.Name}' has an invalid cron expression '{expr}': {ex.Message}"); }
    }

    public IReadOnlyCollection<string> JobNames => _jobs.Keys;

    // ---- lifecycle ---------------------------------------------------------------------------------------

    /// <summary>Computes each job's first fire time (and, for <see cref="MisfirePolicy.FireOnce"/>, the missed slot to catch up).</summary>
    public async Task InitializeAsync(CancellationToken ct = default)
    {
        var now = _time.GetUtcNow();
        foreach (var s in _jobs.Values)
        {
            s.NextFire = Next(s, now);
            if (s.Job.Misfire != MisfirePolicy.FireOnce) continue;

            var last = await _store.GetLastRunAsync(s.Job.Name, ct);
            if (last is null) continue;
            DateTimeOffset? missed = null, cursor = Next(s, last.ScheduledFor);
            while (cursor is { } c && c <= now) { missed = c; cursor = Next(s, c); }
            if (missed is not null) s.NextFire = missed; // fires on the next tick, for the latest missed slot only
        }
        _initialized = true;
    }

    /// <summary>Starts every job that is due. Runs execute in the background (see <see cref="WaitForIdleAsync"/>).</summary>
    public async Task TickAsync(CancellationToken ct = default)
    {
        if (!_initialized) await InitializeAsync(ct);
        var now = _time.GetUtcNow();
        foreach (var s in _jobs.Values)
        {
            if (s.NextFire is not { } due || due > now) continue;
            // if the loop stalled past several slots, only the latest due slot runs
            var slot = due;
            for (var n = Next(s, slot); n is { } nn && nn <= now; n = Next(s, nn)) slot = nn;
            s.NextFire = Next(s, now);
            Start(s, slot, manual: false, ct);
        }
    }

    public async Task WaitForIdleAsync()
    {
        while (_running.Keys.ToArray() is { Length: > 0 } tasks) await Task.WhenAll(tasks);
    }

    public async Task MaintainAsync(CancellationToken ct = default)
    {
        var now = _time.GetUtcNow();
        var longest = _jobs.Values.Select(s => s.Job.Timeout).DefaultIfEmpty(TimeSpan.FromMinutes(10)).Max();
        var abandoned = await _store.SweepAbandonedAsync(now - longest - TimeSpan.FromMinutes(5), ct);
        if (abandoned > 0) _logger.LogWarning("Marked {Count} job run(s) abandoned", abandoned);
        await _store.PurgeAsync(now - _o.HistoryRetention, ct);
    }

    // ---- execution ---------------------------------------------------------------------------------------

    private void Start(State s, DateTimeOffset scheduledFor, bool manual, CancellationToken ct)
    {
        var task = Task.Run(() => RunAsync(s, scheduledFor, manual, ct), CancellationToken.None);
        _running[task] = 0;
        task.ContinueWith(t => _running.TryRemove(t, out _), TaskScheduler.Default);
    }

    private async Task<JobRun?> RunAsync(State s, DateTimeOffset scheduledFor, bool manual, CancellationToken hostToken)
    {
        var name = s.Job.Name;
        try
        {
            if (!manual && await _store.IsPausedAsync(name, hostToken)) return null;

            await using var lease = await _lock.TryAcquireAsync("metronome:" + name, hostToken);
            if (lease is null) { _logger.LogDebug("Job {Job} is already running elsewhere; skipping {Slot:O}", name, scheduledFor); return null; }

            var started = _time.GetUtcNow();
            var run = await _store.TryStartRunAsync(name, scheduledFor, started, _instance, hostToken);
            if (run is null) { _logger.LogDebug("Job {Job} already ran for slot {Slot:O}", name, scheduledFor); return null; }

            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(hostToken);
            timeout.CancelAfter(s.Job.Timeout);
            RunStatus status; string? error = null;
            try
            {
                await using var scope = _scopes.CreateAsyncScope();
                var job = ResolveFresh(scope.ServiceProvider, s);
                await job.ExecuteAsync(new JobContext(name, scheduledFor, started, _instance, manual, scope.ServiceProvider), timeout.Token);
                status = RunStatus.Succeeded;
            }
            catch (OperationCanceledException) when (hostToken.IsCancellationRequested) { status = RunStatus.Abandoned; error = "The host was shutting down."; }
            catch (OperationCanceledException) when (timeout.IsCancellationRequested) { status = RunStatus.TimedOut; error = $"Cancelled after the {s.Job.Timeout} timeout."; }
            catch (Exception ex)
            {
                status = RunStatus.Failed; error = $"{ex.GetType().Name}: {ex.Message}";
                _logger.LogError(ex, "Job {Job} failed (slot {Slot:O})", name, scheduledFor);
            }

            var finished = _time.GetUtcNow();
            await _store.FinishRunAsync(run.Id, status, finished, error, CancellationToken.None);
            return run with { Status = status, FinishedAt = finished, Error = error };
        }
        catch (OperationCanceledException) { return null; }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Scheduler error while running job {Job}", name); // a broken store/lock must not kill the scheduler
            return null;
        }
    }

    // A job registered by type gets a fresh instance per run (so scoped dependencies work); delegate jobs are stateless and reused.
    private static IScheduledJob ResolveFresh(IServiceProvider scoped, State s)
        => s.Job is DelegateJob ? s.Job : (IScheduledJob)ActivatorUtilities.GetServiceOrCreateInstance(scoped, s.Job.GetType());

    private DateTimeOffset? Next(State s, DateTimeOffset from) => s.Cron.GetNextOccurrence(from, s.Job.TimeZone, inclusive: false);

    // ---- IMetronome ----------------------------------------------------------------------------------------

    public async Task<IReadOnlyList<JobInfo>> ListJobsAsync(CancellationToken ct = default)
    {
        var result = new List<JobInfo>();
        foreach (var s in _jobs.Values.OrderBy(j => j.Job.Name, StringComparer.Ordinal))
            result.Add(new JobInfo(s.Job.Name, s.Job.CronExpression, s.Job.TimeZone.Id, s.NextFire ?? Next(s, _time.GetUtcNow()), await _store.IsPausedAsync(s.Job.Name, ct), await _store.GetLastRunAsync(s.Job.Name, ct)));
        return result;
    }

    public Task<IReadOnlyList<JobRun>> GetRunsAsync(string jobName, int take = 20, CancellationToken ct = default)
        => _jobs.ContainsKey(jobName) ? _store.GetRunsAsync(jobName, Math.Clamp(take, 1, 500), ct) : throw new UnknownJobException(jobName);

    public Task<JobRun?> TriggerAsync(string jobName, CancellationToken ct = default)
        => _jobs.TryGetValue(jobName, out var s) ? RunAsync(s, _time.GetUtcNow(), manual: true, ct) : throw new UnknownJobException(jobName);

    public Task SetPausedAsync(string jobName, bool paused, CancellationToken ct = default)
        => _jobs.ContainsKey(jobName) ? _store.SetPausedAsync(jobName, paused, ct) : throw new UnknownJobException(jobName);
}

internal sealed class DelegateJob(string name, string cron, Func<JobContext, CancellationToken, Task> action, TimeZoneInfo? tz, TimeSpan? timeout, MisfirePolicy misfire) : IScheduledJob
{
    public string Name => name;
    public string CronExpression => cron;
    public TimeZoneInfo TimeZone => tz ?? TimeZoneInfo.Utc;
    public TimeSpan Timeout => timeout ?? TimeSpan.FromMinutes(10);
    public MisfirePolicy Misfire => misfire;
    public Task ExecuteAsync(JobContext context, CancellationToken cancellationToken) => action(context, cancellationToken);
}

/// <summary>Drives the engine: initialises, ticks on an interval, runs maintenance, and lets running jobs finish on shutdown.</summary>
internal sealed class MetronomeService(MetronomeEngine engine, IOptions<MetronomeOptions> options, TimeProvider time, ILogger<MetronomeService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var o = options.Value;
        try { await engine.InitializeAsync(stoppingToken); }
        catch (Exception ex) when (ex is not OperationCanceledException) { logger.LogError(ex, "Metronome could not initialise its schedule"); throw; }

        var lastMaintenance = time.GetUtcNow();
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await engine.TickAsync(stoppingToken);
                if (time.GetUtcNow() - lastMaintenance >= o.MaintenanceInterval) { await engine.MaintainAsync(stoppingToken); lastMaintenance = time.GetUtcNow(); }
                await Task.Delay(o.TickInterval, time, stoppingToken);
            }
            catch (OperationCanceledException) { break; }
            catch (Exception ex) { logger.LogError(ex, "Metronome tick failed"); await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken).ContinueWith(_ => { }); }
        }
    }

    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        await base.StopAsync(cancellationToken);
        var wait = engine.WaitForIdleAsync();
        await Task.WhenAny(wait, Task.Delay(options.Value.ShutdownGrace, CancellationToken.None));
    }
}
