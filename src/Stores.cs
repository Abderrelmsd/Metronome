using Npgsql;

namespace Metronome;

/// <summary>In-memory history/state (single process, tests).</summary>
public sealed class InMemoryJobStore : IJobStore
{
    private readonly Lock _gate = new();
    private readonly List<JobRun> _runs = [];
    private readonly HashSet<string> _paused = [];

    public Task<JobRun?> TryStartRunAsync(string job, DateTimeOffset scheduledFor, DateTimeOffset startedAt, string instanceId, CancellationToken ct)
    {
        lock (_gate)
        {
            if (_runs.Any(r => r.JobName == job && r.ScheduledFor == scheduledFor)) return Task.FromResult<JobRun?>(null);
            var run = new JobRun(Guid.NewGuid(), job, scheduledFor, startedAt, null, RunStatus.Running, instanceId, null);
            _runs.Add(run);
            return Task.FromResult<JobRun?>(run);
        }
    }

    public Task FinishRunAsync(Guid runId, RunStatus status, DateTimeOffset finishedAt, string? error, CancellationToken ct)
    {
        lock (_gate)
        {
            var i = _runs.FindIndex(r => r.Id == runId);
            if (i >= 0) _runs[i] = _runs[i] with { Status = status, FinishedAt = finishedAt, Error = error };
        }
        return Task.CompletedTask;
    }

    public Task<IReadOnlyList<JobRun>> GetRunsAsync(string job, int take, CancellationToken ct)
    {
        lock (_gate) return Task.FromResult<IReadOnlyList<JobRun>>([.. _runs.Where(r => r.JobName == job).OrderByDescending(r => r.ScheduledFor).ThenByDescending(r => r.StartedAt).Take(take)]);
    }

    public Task<JobRun?> GetLastRunAsync(string job, CancellationToken ct)
    {
        lock (_gate) return Task.FromResult(_runs.Where(r => r.JobName == job).OrderByDescending(r => r.ScheduledFor).FirstOrDefault());
    }

    public Task<int> SweepAbandonedAsync(DateTimeOffset cutoff, CancellationToken ct)
    {
        lock (_gate)
        {
            var n = 0;
            for (var i = 0; i < _runs.Count; i++)
                if (_runs[i].Status == RunStatus.Running && _runs[i].StartedAt < cutoff) { _runs[i] = _runs[i] with { Status = RunStatus.Abandoned, FinishedAt = cutoff, Error = "The instance running this job stopped before it finished." }; n++; }
            return Task.FromResult(n);
        }
    }

    public Task<int> PurgeAsync(DateTimeOffset cutoff, CancellationToken ct)
    {
        lock (_gate) return Task.FromResult(_runs.RemoveAll(r => r.Status != RunStatus.Running && r.StartedAt < cutoff));
    }

    public Task SetPausedAsync(string job, bool paused, CancellationToken ct) { lock (_gate) { if (paused) _paused.Add(job); else _paused.Remove(job); } return Task.CompletedTask; }
    public Task<bool> IsPausedAsync(string job, CancellationToken ct) { lock (_gate) return Task.FromResult(_paused.Contains(job)); }
}

/// <summary>Postgres history/state shared by all instances. <c>UNIQUE (job, scheduled_for)</c> is what makes "once per fire" hold across instances.</summary>
public sealed class PostgresJobStore(NpgsqlDataSource dataSource) : IJobStore
{
    public const string CreateSql = """
        CREATE TABLE IF NOT EXISTS metronome_runs (
          id            uuid        PRIMARY KEY,
          job           text        NOT NULL,
          scheduled_for timestamptz NOT NULL,
          started_at    timestamptz NOT NULL,
          finished_at   timestamptz NULL,
          status        smallint    NOT NULL,   -- 0 running, 1 succeeded, 2 failed, 3 timed out, 4 abandoned
          instance      text        NOT NULL,
          error         text        NULL,
          UNIQUE (job, scheduled_for)
        );
        CREATE INDEX IF NOT EXISTS ix_metronome_runs_job ON metronome_runs (job, scheduled_for DESC);
        CREATE TABLE IF NOT EXISTS metronome_jobs (
          job       text    PRIMARY KEY,
          paused    boolean NOT NULL DEFAULT false,
          paused_at timestamptz NULL
        );
        """;

    public async Task EnsureSchemaAsync(CancellationToken ct = default)
    {
        await using var cmd = dataSource.CreateCommand(CreateSql);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<JobRun?> TryStartRunAsync(string job, DateTimeOffset scheduledFor, DateTimeOffset startedAt, string instanceId, CancellationToken ct)
    {
        var id = Guid.NewGuid();
        await using var cmd = dataSource.CreateCommand("INSERT INTO metronome_runs (id, job, scheduled_for, started_at, status, instance) VALUES (@id, @job, @sf, @st, 0, @inst) ON CONFLICT (job, scheduled_for) DO NOTHING");
        cmd.Parameters.AddWithValue("id", id); cmd.Parameters.AddWithValue("job", job); cmd.Parameters.AddWithValue("sf", scheduledFor);
        cmd.Parameters.AddWithValue("st", startedAt); cmd.Parameters.AddWithValue("inst", instanceId);
        return await cmd.ExecuteNonQueryAsync(ct) == 1 ? new JobRun(id, job, scheduledFor, startedAt, null, RunStatus.Running, instanceId, null) : null;
    }

    public async Task FinishRunAsync(Guid runId, RunStatus status, DateTimeOffset finishedAt, string? error, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand("UPDATE metronome_runs SET status = @s, finished_at = @f, error = @e WHERE id = @id");
        cmd.Parameters.AddWithValue("s", (short)status); cmd.Parameters.AddWithValue("f", finishedAt); cmd.Parameters.AddWithValue("e", (object?)error ?? DBNull.Value); cmd.Parameters.AddWithValue("id", runId);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<IReadOnlyList<JobRun>> GetRunsAsync(string job, int take, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand("SELECT id, job, scheduled_for, started_at, finished_at, status, instance, error FROM metronome_runs WHERE job = @job ORDER BY scheduled_for DESC, started_at DESC LIMIT @take");
        cmd.Parameters.AddWithValue("job", job); cmd.Parameters.AddWithValue("take", take);
        return await Read(cmd, ct);
    }

    public async Task<JobRun?> GetLastRunAsync(string job, CancellationToken ct) => (await GetRunsAsync(job, 1, ct)).FirstOrDefault();

    public async Task<int> SweepAbandonedAsync(DateTimeOffset cutoff, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand("UPDATE metronome_runs SET status = 4, finished_at = @c, error = 'The instance running this job stopped before it finished.' WHERE status = 0 AND started_at < @c");
        cmd.Parameters.AddWithValue("c", cutoff);
        return await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<int> PurgeAsync(DateTimeOffset cutoff, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand("DELETE FROM metronome_runs WHERE status <> 0 AND started_at < @c");
        cmd.Parameters.AddWithValue("c", cutoff);
        return await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task SetPausedAsync(string job, bool paused, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand("INSERT INTO metronome_jobs (job, paused, paused_at) VALUES (@j, @p, CASE WHEN @p THEN now() END) ON CONFLICT (job) DO UPDATE SET paused = @p, paused_at = CASE WHEN @p THEN now() END");
        cmd.Parameters.AddWithValue("j", job); cmd.Parameters.AddWithValue("p", paused);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<bool> IsPausedAsync(string job, CancellationToken ct)
    {
        await using var cmd = dataSource.CreateCommand("SELECT paused FROM metronome_jobs WHERE job = @j");
        cmd.Parameters.AddWithValue("j", job);
        return await cmd.ExecuteScalarAsync(ct) is true;
    }

    private static async Task<IReadOnlyList<JobRun>> Read(NpgsqlCommand cmd, CancellationToken ct)
    {
        var list = new List<JobRun>();
        await using var r = await cmd.ExecuteReaderAsync(ct);
        while (await r.ReadAsync(ct))
            list.Add(new JobRun(r.GetGuid(0), r.GetString(1), r.GetFieldValue<DateTimeOffset>(2), r.GetFieldValue<DateTimeOffset>(3), r.IsDBNull(4) ? null : r.GetFieldValue<DateTimeOffset>(4),
                (RunStatus)r.GetInt16(5), r.GetString(6), r.IsDBNull(7) ? null : r.GetString(7)));
        return list;
    }
}
