using Npgsql;
using Testcontainers.PostgreSql;

namespace Metronome.Tests;

public sealed class PgFixture : IAsyncLifetime
{
    private PostgreSqlContainer? _c;
    public bool Available { get; private set; }
    // xUnit rejects a null skip reason even when the test runs, so it is never null.
    public string Reason { get; private set; } = "Docker/Postgres unavailable";
    public NpgsqlDataSource? DataSource { get; private set; }

    public async ValueTask InitializeAsync()
    {
        try
        {
            _c = new PostgreSqlBuilder("postgres:17-alpine").Build();
            await _c.StartAsync();
            DataSource = NpgsqlDataSource.Create(_c.GetConnectionString());
            await new PostgresJobStore(DataSource).EnsureSchemaAsync();
            Available = true;
        }
        catch (Exception ex) { Reason = "Docker/Postgres unavailable: " + ex.GetType().Name; }
    }

    public async ValueTask DisposeAsync()
    {
        if (DataSource is not null) await DataSource.DisposeAsync();
        if (_c is not null) await _c.DisposeAsync();
    }
}

public class PostgresTests(PgFixture pg) : IClassFixture<PgFixture>
{
    [Fact]
    public async Task Advisory_lock_is_exclusive_across_connections_and_released_on_dispose()
    {
        Assert.SkipUnless(pg.Available, pg.Reason);
        var a = new PostgresAdvisoryLock(pg.DataSource!); var b = new PostgresAdvisoryLock(pg.DataSource!);
        var key = "job-" + Guid.NewGuid().ToString("N");

        await using (var lease = await a.TryAcquireAsync(key))
        {
            Assert.NotNull(lease);
            Assert.Null(await b.TryAcquireAsync(key));                                  // another "instance" cannot take it
            Assert.NotNull(await b.TryAcquireAsync(key + "-other"));                    // different job is independent
        }
        await using var again = await b.TryAcquireAsync(key);
        Assert.NotNull(again);                                                          // free again after release
    }

    [Fact]
    public async Task Unique_run_records_make_a_fire_run_once_across_instances_and_state_persists()
    {
        Assert.SkipUnless(pg.Available, pg.Reason);
        var store = new PostgresJobStore(pg.DataSource!);
        var job = "j-" + Guid.NewGuid().ToString("N")[..8];
        var slot = new DateTimeOffset(2026, 3, 15, 10, 5, 0, TimeSpan.Zero);

        var first = await store.TryStartRunAsync(job, slot, slot, "A", default);
        var second = await store.TryStartRunAsync(job, slot, slot, "B", default);
        Assert.NotNull(first); Assert.Null(second);

        await store.FinishRunAsync(first!.Id, RunStatus.Succeeded, slot.AddSeconds(2), null, default);
        var last = await store.GetLastRunAsync(job, default);
        Assert.Equal((RunStatus.Succeeded, "A"), (last!.Status, last.InstanceId));

        Assert.False(await store.IsPausedAsync(job, default));
        await store.SetPausedAsync(job, true, default);
        Assert.True(await store.IsPausedAsync(job, default));

        await store.TryStartRunAsync(job, slot.AddMinutes(5), slot.AddMinutes(5), "A", default);   // orphan
        Assert.Equal(1, await store.SweepAbandonedAsync(slot.AddHours(1), default));
        Assert.True(await store.PurgeAsync(slot.AddDays(1), default) >= 2);
    }
}
