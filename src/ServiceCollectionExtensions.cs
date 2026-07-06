using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Npgsql;

namespace Metronome;

public sealed class DelegateJobOptions
{
    public TimeZoneInfo? TimeZone { get; set; }
    public TimeSpan? Timeout { get; set; }
    public MisfirePolicy Misfire { get; set; }
}

public static class ServiceCollectionExtensions
{
    /// <summary>
    /// Registers the scheduler (a hosted service) with the in-process lock and in-memory history — correct for a single instance.
    /// For several instances call <see cref="AddMetronomePostgres"/> first (Postgres advisory locks + shared history).
    /// </summary>
    public static IServiceCollection AddMetronome(this IServiceCollection services, Action<MetronomeOptions>? configure = null)
    {
        var o = services.AddOptions<MetronomeOptions>();
        if (configure is not null) o.Configure(configure);
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<IDistributedLock, InProcessLock>();
        services.TryAddSingleton<IJobStore, InMemoryJobStore>();
        services.TryAddSingleton<MetronomeEngine>();
        services.TryAddSingleton<IMetronome>(sp => sp.GetRequiredService<MetronomeEngine>());
        services.AddHostedService<MetronomeService>();
        return services;
    }

    /// <summary>Distributed locking via Postgres advisory locks and shared run history. Run <see cref="PostgresJobStore.EnsureSchemaAsync"/> (or apply <see cref="PostgresJobStore.CreateSql"/>) once. Call before <see cref="AddMetronome"/>.</summary>
    public static IServiceCollection AddMetronomePostgres(this IServiceCollection services, NpgsqlDataSource dataSource)
    {
        services.RemoveAll<IDistributedLock>(); services.RemoveAll<IJobStore>();
        services.AddSingleton<IDistributedLock>(new PostgresAdvisoryLock(dataSource));
        services.AddSingleton(new PostgresJobStore(dataSource));
        services.AddSingleton<IJobStore>(sp => sp.GetRequiredService<PostgresJobStore>());
        return services;
    }

    /// <summary>Registers a job class (resolved with a fresh DI scope per run).</summary>
    public static IServiceCollection AddScheduledJob<T>(this IServiceCollection services) where T : class, IScheduledJob
    {
        services.TryAddTransient<T>();
        return services.AddSingleton(new JobRegistration(sp => ActivatorUtilities.GetServiceOrCreateInstance<T>(sp)));
    }

    /// <summary>Registers a job from a delegate: <c>AddScheduledJob("tally-rollup", "*/5 * * * *", (ctx, ct) => ...)</c>.</summary>
    public static IServiceCollection AddScheduledJob(this IServiceCollection services, string name, string cron, Func<JobContext, CancellationToken, Task> action, Action<DelegateJobOptions>? configure = null)
    {
        var o = new DelegateJobOptions();
        configure?.Invoke(o);
        return services.AddSingleton(new JobRegistration(_ => new DelegateJob(name, cron, action, o.TimeZone, o.Timeout, o.Misfire)));
    }
}
