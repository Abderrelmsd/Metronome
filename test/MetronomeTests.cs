using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Metronome.Tests;

public sealed class FakeTime(DateTimeOffset now) : TimeProvider
{
    public DateTimeOffset Now { get; set; } = now;
    public override DateTimeOffset GetUtcNow() => Now;
    public void Advance(TimeSpan by) => Now += by;
}

public sealed class Counter { public int N; public List<DateTimeOffset> Slots { get; } = []; public List<string> Instances { get; } = []; }

/// <summary>A class-based job with an injected dependency, to prove per-run DI resolution.</summary>
public sealed class CountingJob(Counter counter, Scoped scoped) : IScheduledJob
{
    public static readonly List<Guid> ScopeIds = [];
    public string Name => "counting";
    public string CronExpression => "* * * * *";
    public Task ExecuteAsync(JobContext ctx, CancellationToken ct) { Interlocked.Increment(ref counter.N); lock (ScopeIds) ScopeIds.Add(scoped.Id); return Task.CompletedTask; }
}

public sealed class Scoped { public Guid Id { get; } = Guid.NewGuid(); }

public sealed class Env : IAsyncDisposable
{
    public static readonly DateTimeOffset T0 = new(2026, 3, 15, 10, 2, 0, TimeSpan.Zero);
    public FakeTime Time { get; }
    public ServiceProvider Sp { get; }
    internal MetronomeEngine Engine => Sp.GetRequiredService<MetronomeEngine>();
    public Counter Counter => Sp.GetRequiredService<Counter>();
    public IMetronome Metronome => Sp.GetRequiredService<IMetronome>();
    public InMemoryJobStore Store => (InMemoryJobStore)Sp.GetRequiredService<IJobStore>();

    public Env(Action<IServiceCollection> jobs, string instance = "A", FakeTime? time = null, IJobStore? store = null, InProcessLock? @lock = null, Action<MetronomeOptions>? configure = null)
    {
        Time = time ?? new FakeTime(T0);
        var s = new ServiceCollection();
        s.AddLogging(b => b.SetMinimumLevel(LogLevel.None));
        s.AddSingleton<TimeProvider>(Time);
        s.AddSingleton<IJobStore>(store ?? new InMemoryJobStore());
        s.AddSingleton<IDistributedLock>(@lock ?? new InProcessLock());
        s.AddSingleton<Counter>();
        s.AddScoped<Scoped>();
        s.AddMetronome(o => { o.InstanceId = instance; configure?.Invoke(o); });
        jobs(s);
        Sp = s.BuildServiceProvider();
        // start the schedule at the current fake time, as the hosted service does at startup (before the tests move the clock)
        try { Engine.InitializeAsync().GetAwaiter().GetResult(); } catch (MetronomeException) { /* invalid registrations are asserted by the tests */ }
    }

    public async Task Tick() { await Engine.TickAsync(); await Engine.WaitForIdleAsync(); }
    public async ValueTask DisposeAsync() => await Sp.DisposeAsync();

    public static Action<IServiceCollection> Job(string name = "job", string cron = "*/5 * * * *", Func<JobContext, CancellationToken, Task>? body = null, Action<DelegateJobOptions>? cfg = null)
        => s => s.AddScheduledJob(name, cron, body ?? ((ctx, _) =>
        {
            var c = ctx.Services.GetRequiredService<Counter>();
            lock (c) { c.N++; c.Slots.Add(ctx.ScheduledFor); c.Instances.Add(ctx.InstanceId); }
            return Task.CompletedTask;
        }), cfg);
}

public class SchedulingTests
{
    [Fact]
    public async Task A_job_runs_at_its_cron_slot_exactly_once_and_not_before()
    {
        await using var env = new Env(Env.Job());                                     // */5, clock at 10:02
        await env.Tick();
        Assert.Equal(0, env.Counter.N);

        env.Time.Advance(TimeSpan.FromMinutes(3));                                    // 10:05
        await env.Tick(); await env.Tick();                                           // repeated ticks in the same slot
        Assert.Equal(1, env.Counter.N);
        Assert.Equal([new DateTimeOffset(2026, 3, 15, 10, 5, 0, TimeSpan.Zero)], env.Counter.Slots);

        env.Time.Advance(TimeSpan.FromMinutes(5));                                    // 10:10
        await env.Tick();
        Assert.Equal(2, env.Counter.N);
    }

    [Fact]
    public async Task A_stalled_scheduler_runs_only_the_latest_due_slot_not_every_missed_one()
    {
        await using var env = new Env(Env.Job("job", "* * * * *"));
        await env.Tick();
        env.Time.Advance(TimeSpan.FromMinutes(7));                                    // 7 slots elapsed with no tick
        await env.Tick();
        Assert.Equal(1, env.Counter.N);
        Assert.Equal(new DateTimeOffset(2026, 3, 15, 10, 9, 0, TimeSpan.Zero), env.Counter.Slots[0]);
    }

    [Fact]
    public async Task Six_field_cron_supports_seconds_and_macros_work()
    {
        await using var env = new Env(s => { Env.Job("secs", "*/10 * * * * *")(s); Env.Job("hourly", "@hourly")(s); });
        await env.Tick();
        env.Time.Advance(TimeSpan.FromSeconds(10)); await env.Tick();
        env.Time.Advance(TimeSpan.FromSeconds(10)); await env.Tick();
        Assert.Equal(2, env.Counter.Slots.Count(x => x.Second != 0 || x.Minute != 0));   // the seconds job fired twice
        env.Time.Now = new DateTimeOffset(2026, 3, 15, 11, 0, 0, TimeSpan.Zero); await env.Tick();
        Assert.Contains(env.Counter.Slots, s => s == new DateTimeOffset(2026, 3, 15, 11, 0, 0, TimeSpan.Zero));
    }

    [Fact]
    public async Task Cron_is_evaluated_in_the_jobs_time_zone_including_daylight_saving()
    {
        var paris = TimeZoneInfo.FindSystemTimeZoneById("Europe/Paris");
        foreach (var (start, expectedUtcHour) in new[] { (new DateTimeOffset(2026, 1, 15, 0, 0, 0, TimeSpan.Zero), 8), (new DateTimeOffset(2026, 7, 15, 0, 0, 0, TimeSpan.Zero), 7) })
        {
            await using var env = new Env(Env.Job("daily", "0 9 * * *", cfg: o => o.TimeZone = paris), time: new FakeTime(start));
            var next = (await env.Metronome.ListJobsAsync()).Single();
            await env.Engine.InitializeAsync();
            next = (await env.Metronome.ListJobsAsync()).Single();
            Assert.Equal(start.Date.AddHours(expectedUtcHour), next.NextFire!.Value.UtcDateTime);   // 09:00 Paris = 08:00Z in winter, 07:00Z in summer
            Assert.Equal("Europe/Paris", next.TimeZoneId);
        }
    }

    [Fact]
    public async Task Invalid_jobs_are_rejected_when_the_scheduler_is_built()
    {
        await using var bad = new Env(Env.Job("bad", "not a cron"));
        Assert.Throws<MetronomeException>(() => bad.Engine);
        await using var dup = new Env(s => { Env.Job("same")(s); Env.Job("same", "* * * * *")(s); });
        Assert.Throws<MetronomeException>(() => dup.Engine);
        await using var name = new Env(Env.Job("bad name!"));
        Assert.Throws<MetronomeException>(() => name.Engine);
    }
}

public class DistributedTests
{
    [Fact]
    public async Task Several_instances_ticking_at_once_run_each_slot_exactly_once()
    {
        var time = new FakeTime(Env.T0);
        var store = new InMemoryJobStore(); var @lock = new InProcessLock();
        var counter = new Counter();
        Action<IServiceCollection> job = s => s.AddScheduledJob("shared", "* * * * *", async (ctx, _) => { lock (counter) { counter.N++; counter.Instances.Add(ctx.InstanceId); } await Task.Delay(20); });
        await using var a = new Env(job, "A", time, store, @lock);
        await using var b = new Env(job, "B", time, store, @lock);
        await using var c = new Env(job, "C", time, store, @lock);

        for (var i = 0; i < 5; i++)
        {
            time.Advance(TimeSpan.FromMinutes(1));
            await Task.WhenAll(a.Engine.TickAsync(), b.Engine.TickAsync(), c.Engine.TickAsync());
            await Task.WhenAll(a.Engine.WaitForIdleAsync(), b.Engine.WaitForIdleAsync(), c.Engine.WaitForIdleAsync());
        }
        Assert.Equal(5, counter.N);                                                    // one execution per minute, across three instances
        var runs = await store.GetRunsAsync("shared", 20, default);
        Assert.Equal(5, runs.Count);
        Assert.Equal(5, runs.Select(r => r.ScheduledFor).Distinct().Count());
        Assert.All(runs, r => Assert.Equal(RunStatus.Succeeded, r.Status));
    }

    [Fact]
    public async Task A_run_that_outlasts_its_interval_does_not_overlap_itself_even_across_instances()
    {
        var time = new FakeTime(Env.T0);
        var store = new InMemoryJobStore(); var @lock = new InProcessLock();
        var gate = new TaskCompletionSource(); var started = 0; var concurrent = 0; var maxConcurrent = 0;
        Action<IServiceCollection> job = s => s.AddScheduledJob("slow", "* * * * *", async (_, _) =>
        {
            Interlocked.Increment(ref started);
            var now = Interlocked.Increment(ref concurrent); maxConcurrent = Math.Max(maxConcurrent, now);
            await gate.Task;
            Interlocked.Decrement(ref concurrent);
        });
        await using var a = new Env(job, "A", time, store, @lock);
        await using var b = new Env(job, "B", time, store, @lock);

        time.Advance(TimeSpan.FromMinutes(1));
        await a.Engine.TickAsync();                                                    // starts and blocks
        await Task.Delay(50);
        time.Advance(TimeSpan.FromMinutes(1));
        await a.Engine.TickAsync(); await b.Engine.TickAsync();                        // next slot arrives while the first is still running
        await Task.Delay(50);
        Assert.Equal(1, started);

        gate.SetResult();
        await a.Engine.WaitForIdleAsync(); await b.Engine.WaitForIdleAsync();
        time.Advance(TimeSpan.FromMinutes(1));
        await b.Engine.TickAsync(); await b.Engine.WaitForIdleAsync();
        Assert.Equal(2, started);                                                      // after it finished, the schedule continues (the skipped slot is not replayed)
        Assert.Equal(1, maxConcurrent);
    }

    [Fact]
    public async Task Jobs_run_in_parallel_with_each_other_but_not_with_themselves()
    {
        var time = new FakeTime(Env.T0);
        var overlap = 0; var inFlight = 0;
        var gate = new TaskCompletionSource();
        Action<IServiceCollection> jobs = s =>
        {
            s.AddScheduledJob("one", "* * * * *", async (_, _) => { Interlocked.Increment(ref inFlight); overlap = Math.Max(overlap, inFlight); await gate.Task; Interlocked.Decrement(ref inFlight); });
            s.AddScheduledJob("two", "* * * * *", async (_, _) => { Interlocked.Increment(ref inFlight); overlap = Math.Max(overlap, inFlight); await gate.Task; Interlocked.Decrement(ref inFlight); });
        };
        await using var env = new Env(jobs, time: time);
        time.Advance(TimeSpan.FromMinutes(1));
        await env.Engine.TickAsync();
        await Task.Delay(50);
        Assert.Equal(2, overlap);
        gate.SetResult(); await env.Engine.WaitForIdleAsync();
    }

    [Fact]
    public async Task Pausing_stops_scheduled_runs_on_every_instance_but_not_manual_triggers()
    {
        var time = new FakeTime(Env.T0);
        var store = new InMemoryJobStore(); var @lock = new InProcessLock();
        await using var a = new Env(Env.Job("j", "* * * * *"), "A", time, store, @lock);
        await using var b = new Env(Env.Job("j", "* * * * *"), "B", time, store, @lock);

        await a.Metronome.SetPausedAsync("j", true);
        time.Advance(TimeSpan.FromMinutes(1));
        await b.Tick();
        Assert.Equal(0, b.Counter.N);
        Assert.True((await b.Metronome.ListJobsAsync()).Single().Paused);

        Assert.NotNull(await b.Metronome.TriggerAsync("j"));                           // an operator can still run it by hand
        Assert.Equal(1, b.Counter.N);

        await a.Metronome.SetPausedAsync("j", false);
        time.Advance(TimeSpan.FromMinutes(1));
        await b.Tick();
        Assert.Equal(2, b.Counter.N);
    }
}

public class OutcomeTests
{
    [Fact]
    public async Task Failures_are_recorded_and_do_not_stop_later_runs()
    {
        var calls = 0;
        await using var env = new Env(Env.Job("flaky", "* * * * *", (_, _) => ++calls == 1 ? throw new InvalidOperationException("boom") : Task.CompletedTask));
        env.Time.Advance(TimeSpan.FromMinutes(1)); await env.Tick();
        env.Time.Advance(TimeSpan.FromMinutes(1)); await env.Tick();

        var runs = await env.Metronome.GetRunsAsync("flaky");
        Assert.Equal([RunStatus.Succeeded, RunStatus.Failed], runs.Select(r => r.Status));      // newest first
        Assert.Equal("InvalidOperationException: boom", runs[1].Error);
        Assert.All(runs, r => Assert.NotNull(r.FinishedAt));
    }

    [Fact]
    public async Task Runs_that_exceed_their_timeout_are_cancelled_and_recorded()
    {
        await using var env = new Env(Env.Job("slow", "* * * * *", async (_, ct) => await Task.Delay(TimeSpan.FromSeconds(30), ct), cfg: o => o.Timeout = TimeSpan.FromMilliseconds(100)));
        env.Time.Advance(TimeSpan.FromMinutes(1)); await env.Tick();
        var run = (await env.Metronome.GetRunsAsync("slow")).Single();
        Assert.Equal(RunStatus.TimedOut, run.Status);
        Assert.Contains("timeout", run.Error);
    }

    [Fact]
    public async Task Each_run_gets_a_fresh_di_scope_and_class_jobs_are_created_per_run()
    {
        CountingJob.ScopeIds.Clear();
        await using var env = new Env(s => s.AddScheduledJob<CountingJob>());
        for (var i = 0; i < 3; i++) { env.Time.Advance(TimeSpan.FromMinutes(1)); await env.Tick(); }
        Assert.Equal(3, env.Counter.N);
        Assert.Equal(3, CountingJob.ScopeIds.Distinct().Count());                     // scoped services differ per run
    }

    [Fact]
    public async Task Manual_triggers_run_now_and_are_marked_manual_and_respect_the_lock()
    {
        var gate = new TaskCompletionSource(); bool? manual = null;
        await using var env = new Env(Env.Job("j", "0 0 1 1 *", async (ctx, _) => { manual = ctx.IsManual; await gate.Task; }));
        var first = env.Metronome.TriggerAsync("j");
        await Task.Delay(50);
        Assert.Null(await env.Metronome.TriggerAsync("j"));                             // already running: lock held
        gate.SetResult();
        var run = await first;
        Assert.Equal((true, RunStatus.Succeeded), (manual, run!.Status));
        await Assert.ThrowsAsync<UnknownJobException>(() => env.Metronome.TriggerAsync("nope"));
        await Assert.ThrowsAsync<UnknownJobException>(() => env.Metronome.GetRunsAsync("nope"));
    }

    [Fact]
    public async Task Job_listing_shows_the_schedule_last_run_and_next_fire()
    {
        await using var env = new Env(Env.Job("a", "*/5 * * * *"));
        env.Time.Advance(TimeSpan.FromMinutes(3)); await env.Tick();                   // 10:05 run
        var info = (await env.Metronome.ListJobsAsync()).Single();
        Assert.Equal(("a", "*/5 * * * *", false), (info.Name, info.CronExpression, info.Paused));
        Assert.Equal(new DateTimeOffset(2026, 3, 15, 10, 10, 0, TimeSpan.Zero), info.NextFire);
        Assert.Equal(RunStatus.Succeeded, info.LastRun!.Status);
    }
}

public class MisfireAndMaintenanceTests
{
    [Fact]
    public async Task After_downtime_skip_drops_missed_fires_and_fire_once_catches_up_exactly_once()
    {
        var store = new InMemoryJobStore(); var @lock = new InProcessLock();
        var time = new FakeTime(Env.T0);
        await using (var first = new Env(Env.Job("j", "*/5 * * * *"), "A", time, store, @lock))
        {
            time.Advance(TimeSpan.FromMinutes(8)); await first.Tick();                  // ran the 10:05 slot, then the process goes away
        }

        time.Now = new DateTimeOffset(2026, 3, 15, 10, 33, 0, TimeSpan.Zero);          // back 25 minutes later: 10:10…10:30 were missed
        await using var skip = new Env(Env.Job("j", "*/5 * * * *"), "A2", time, store, @lock);
        await skip.Tick();
        Assert.Equal(0, skip.Counter.N);                                                // default policy: no catch-up

        await using var once = new Env(Env.Job("j", "*/5 * * * *", cfg: o => o.Misfire = MisfirePolicy.FireOnce), "A3", time, store, @lock);
        await once.Tick(); await once.Tick();
        Assert.Equal([new DateTimeOffset(2026, 3, 15, 10, 30, 0, TimeSpan.Zero)], once.Counter.Slots);   // one run, for the latest missed slot
    }

    [Fact]
    public async Task Maintenance_purges_old_history_and_marks_orphaned_runs_abandoned()
    {
        var store = new InMemoryJobStore();
        await using var env = new Env(Env.Job("j", "* * * * *", cfg: o => o.Timeout = TimeSpan.FromMinutes(1)), store: store, configure: o => o.HistoryRetention = TimeSpan.FromDays(7));
        env.Time.Advance(TimeSpan.FromMinutes(1)); await env.Tick();                    // an old, finished run

        env.Time.Advance(TimeSpan.FromDays(8));
        await store.TryStartRunAsync("j", env.Time.Now - TimeSpan.FromHours(1), env.Time.Now - TimeSpan.FromHours(1), "dead-instance", default);   // started an hour ago, never finished
        await env.Engine.MaintainAsync();

        var runs = await env.Metronome.GetRunsAsync("j");
        Assert.Single(runs);                                                            // the finished run aged out…
        Assert.Equal(RunStatus.Abandoned, runs[0].Status);                              // …the orphan was flagged (and stays visible until the next purge)
        env.Time.Advance(TimeSpan.FromDays(8)); await env.Engine.MaintainAsync();
        Assert.Empty(await env.Metronome.GetRunsAsync("j"));
    }

    [Fact]
    public async Task Broken_store_or_lock_cannot_kill_the_scheduler()
    {
        await using var env = new Env(Env.Job("j", "* * * * *"), store: new ThrowingStore());
        env.Time.Advance(TimeSpan.FromMinutes(1));
        await env.Tick();                                                               // logs, does not throw
        Assert.Equal(0, env.Counter.N);
    }

    private sealed class ThrowingStore : IJobStore
    {
        public Task<JobRun?> TryStartRunAsync(string job, DateTimeOffset scheduledFor, DateTimeOffset startedAt, string instanceId, CancellationToken ct) => throw new InvalidOperationException("db down");
        public Task FinishRunAsync(Guid runId, RunStatus status, DateTimeOffset finishedAt, string? error, CancellationToken ct) => throw new InvalidOperationException("db down");
        public Task<IReadOnlyList<JobRun>> GetRunsAsync(string job, int take, CancellationToken ct) => throw new InvalidOperationException("db down");
        public Task<JobRun?> GetLastRunAsync(string job, CancellationToken ct) => Task.FromResult<JobRun?>(null);
        public Task<int> SweepAbandonedAsync(DateTimeOffset cutoff, CancellationToken ct) => Task.FromResult(0);
        public Task<int> PurgeAsync(DateTimeOffset cutoff, CancellationToken ct) => Task.FromResult(0);
        public Task SetPausedAsync(string job, bool paused, CancellationToken ct) => Task.CompletedTask;
        public Task<bool> IsPausedAsync(string job, CancellationToken ct) => Task.FromResult(false);
    }
}

public class HostingTests
{
    [Fact]
    public async Task The_hosted_scheduler_fires_jobs_in_real_time_and_stops_cleanly()
    {
        var fired = 0;
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddMetronome(o => o.TickInterval = TimeSpan.FromMilliseconds(50));
        services.AddScheduledJob("every-second", "* * * * * *", (_, _) => { Interlocked.Increment(ref fired); return Task.CompletedTask; });
        await using var sp = services.BuildServiceProvider();
        var hosted = sp.GetServices<IHostedService>().Single();

        await hosted.StartAsync(default);
        var until = DateTime.UtcNow.AddSeconds(5);
        while (fired < 2 && DateTime.UtcNow < until) await Task.Delay(50);
        await hosted.StopAsync(default);

        Assert.True(fired >= 2, $"fired {fired} times");
        var after = fired;
        await Task.Delay(1200);
        Assert.Equal(after, fired);                                                     // stopped: nothing fires any more
    }
}
