using Microsoft.Data.Sqlite;

namespace ResponseEngine.Storage;

/// <summary>
/// Một kết nối SQLite dùng chung, mọi truy cập đi qua khóa (lượng ghi rất nhỏ nên đủ nhanh).
/// WAL + synchronous=FULL: mỗi transaction được fsync trước khi trả về, crash hay mất điện
/// không làm mất dữ liệu đã commit.
/// </summary>
public sealed class Db : IDisposable
{
    private readonly SqliteConnection _conn;
    private readonly Lock _gate = new();
    private bool _disposed;

    public string FilePath { get; }

    public Db(string filePath)
    {
        FilePath = filePath;
        if (filePath != ":memory:")
            Directory.CreateDirectory(Path.GetDirectoryName(Path.GetFullPath(filePath))!);

        _conn = new SqliteConnection(new SqliteConnectionStringBuilder
        {
            DataSource = filePath,
            Pooling = false,
        }.ToString());
        _conn.Open();
        Execute("""
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = FULL;
            PRAGMA foreign_keys = ON;
            PRAGMA busy_timeout = 5000;
            """);
        Migrations.Apply(this);
    }

    public T Read<T>(Func<SqliteConnection, T> fn)
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            return fn(_conn);
        }
    }

    /// <summary>Chạy fn trong một transaction IMMEDIATE; commit khi fn trả về, rollback khi throw.</summary>
    public T Write<T>(Func<SqliteConnection, SqliteTransaction, T> fn)
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            using var tx = _conn.BeginTransaction(deferred: false);
            var result = fn(_conn, tx);
            tx.Commit();
            return result;
        }
    }

    public void Write(Action<SqliteConnection, SqliteTransaction> fn) =>
        Write<object?>((c, t) =>
        {
            fn(c, t);
            return null;
        });

    internal void Execute(string sql)
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            using var cmd = _conn.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }
    }

    public void Dispose()
    {
        lock (_gate)
        {
            if (_disposed) return;
            _disposed = true;
            _conn.Dispose();
        }
    }
}

internal static class SqlExtensions
{
    public static SqliteCommand Cmd(this SqliteConnection conn, SqliteTransaction? tx, string sql,
        params (string Name, object? Value)[] args)
    {
        var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        cmd.Transaction = tx;
        foreach (var (name, value) in args) cmd.Parameters.AddWithValue(name, value ?? DBNull.Value);
        return cmd;
    }

    public static string? GetStringOrNull(this SqliteDataReader r, string col)
    {
        var i = r.GetOrdinal(col);
        return r.IsDBNull(i) ? null : r.GetString(i);
    }

    public static long? GetInt64OrNull(this SqliteDataReader r, string col)
    {
        var i = r.GetOrdinal(col);
        return r.IsDBNull(i) ? null : r.GetInt64(i);
    }

    public static object? GetValueOrNull(this SqliteDataReader r, int i) => r.IsDBNull(i) ? null : r.GetValue(i);
}
