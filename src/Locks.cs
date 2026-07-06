using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using Npgsql;

namespace Metronome;

/// <summary>Single-process lock: correct for one instance, tests and development.</summary>
public sealed class InProcessLock : IDistributedLock
{
    private readonly ConcurrentDictionary<string, byte> _held = new();

    public Task<ILockLease?> TryAcquireAsync(string key, CancellationToken ct = default)
        => Task.FromResult<ILockLease?>(_held.TryAdd(key, 0) ? new Lease(() => _held.TryRemove(key, out _)) : null);

    private sealed class Lease(Action release) : ILockLease
    {
        private int _released;
        public ValueTask DisposeAsync() { if (Interlocked.Exchange(ref _released, 1) == 0) release(); return ValueTask.CompletedTask; }
    }
}

/// <summary>
/// Postgres session-level advisory locks (<c>pg_try_advisory_lock</c>) held on a dedicated connection for the duration of the run. No external scheduler and no TTL to tune:
/// if the process dies, its connection drops and Postgres releases the lock.
/// </summary>
public sealed class PostgresAdvisoryLock(NpgsqlDataSource dataSource) : IDistributedLock
{
    public async Task<ILockLease?> TryAcquireAsync(string key, CancellationToken ct = default)
    {
        var id = KeyToLong(key);
        var conn = await dataSource.OpenConnectionAsync(ct);
        try
        {
            await using var cmd = new NpgsqlCommand("SELECT pg_try_advisory_lock(@k)", conn);
            cmd.Parameters.AddWithValue("k", id);
            if ((bool)(await cmd.ExecuteScalarAsync(ct))!) return new Lease(conn, id);
        }
        catch { await conn.DisposeAsync(); throw; }
        await conn.DisposeAsync();
        return null;
    }

    /// <summary>Stable 64-bit key derived from the lock name.</summary>
    public static long KeyToLong(string key) => BitConverter.ToInt64(SHA256.HashData(Encoding.UTF8.GetBytes("metronome:" + key)), 0);

    private sealed class Lease(NpgsqlConnection conn, long key) : ILockLease
    {
        public async ValueTask DisposeAsync()
        {
            try
            {
                await using var cmd = new NpgsqlCommand("SELECT pg_advisory_unlock(@k)", conn);
                cmd.Parameters.AddWithValue("k", key);
                await cmd.ExecuteScalarAsync();
            }
            catch { /* the connection is going away either way, which also releases the lock */ }
            await conn.DisposeAsync();
        }
    }
}
