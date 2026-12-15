using EFCore.BulkExtensions.SqlAdapters;
using Microsoft.EntityFrameworkCore;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Xunit;

namespace EFCore.BulkExtensions.Tests;

// Regression tests for #1956: UpdateByProperties on a non-PK column that already has a unique constraint
// or a unique index must reuse it, not try to create one (CREATE INDEX CONCURRENTLY fails in a transaction).
public class PostgreSqlUniqueKeyTests
{
    [Fact]
    public void TableInfo_UsesPublicSchemaForNpgsqlModelWithoutDefaultSchema()
    {
        using var context = CreateContext("EFCoreBulkUniqueKeyTest");
        var bulkConfig = new BulkConfig { UpdateByProperties = [nameof(PgUniqueConstraintItem.Code)] };

        var tableInfo = TableInfo.CreateInstance(new BulkContext(context, SqlAdaptersMapping.DbServer(context)), typeof(PgUniqueConstraintItem),
            new List<PgUniqueConstraintItem>(), OperationType.InsertOrUpdate, bulkConfig);

        Assert.Equal("public", tableInfo.Schema);
    }

    [Fact]
    public async Task BulkInsertOrUpdateAsync_InTransaction_UsesExistingUniqueConstraint()
    {
        await UpsertTwiceAndAssertAsync<PgUniqueConstraintItem>(useTransaction: true);
    }

    [Fact]
    public async Task BulkInsertOrUpdateAsync_InTransaction_UsesExistingUniqueIndex()
    {
        await UpsertTwiceAndAssertAsync<PgUniqueIndexItem>(useTransaction: true);
    }

    // A unique index on (Code, Other) does not make Code unique, so the temporary index is still needed here.
    [Fact]
    public async Task BulkInsertOrUpdateAsync_CompositeUniqueIndexIsNotTakenAsUniqueKeyForOneOfItsColumns()
    {
        await UpsertTwiceAndAssertAsync<PgCompositeIndexItem>(useTransaction: false);
    }

    private static async Task UpsertTwiceAndAssertAsync<T>(bool useTransaction) where T : PgKeyItem, new()
    {
        using var context = CreateContext("EFCoreBulkUniqueKeyTest");
        await context.Database.EnsureDeletedAsync();
        await context.Database.EnsureCreatedAsync();
        var tableName = typeof(T).Name + "s";
        var indexCountSql = $"SELECT COUNT(*)::int AS \"Value\" FROM pg_indexes WHERE schemaname = 'public' AND tablename = '{tableName}'";
        var indexCountBefore = context.Database.SqlQueryRaw<int>(indexCountSql).AsEnumerable().Single();
        var bulkConfig = new BulkConfig { UpdateByProperties = [nameof(PgKeyItem.Code)] };

        var transaction = useTransaction ? await context.Database.BeginTransactionAsync() : null;
        await context.BulkInsertOrUpdateAsync([new T { Code = 1, Name = "one" }, new T { Code = 2, Name = "two" }], bulkConfig);
        await context.BulkInsertOrUpdateAsync([new T { Code = 2, Name = "two-updated" }, new T { Code = 3, Name = "three" }], bulkConfig);
        if (transaction != null)
        {
            await transaction.CommitAsync();
            await transaction.DisposeAsync();
        }

        var namesSql = $"SELECT \"Name\" AS \"Value\" FROM \"{tableName}\" ORDER BY \"Code\"";
        var names = context.Database.SqlQueryRaw<string>(namesSql).ToList();
        Assert.Equal(["one", "two-updated", "three"], names);
        Assert.Equal(indexCountBefore, context.Database.SqlQueryRaw<int>(indexCountSql).AsEnumerable().Single());
    }

    private static PgUniqueKeyContext CreateContext(string databaseName)
    {
        var options = new DbContextOptionsBuilder<PgUniqueKeyContext>()
            .UseNpgsql(ContextUtil.GetPostgreSqlConnectionString(databaseName))
            .Options;
        return new PgUniqueKeyContext(options);
    }
}

public class PgUniqueKeyContext(DbContextOptions<PgUniqueKeyContext> options) : DbContext(options)
{
    public DbSet<PgUniqueConstraintItem> PgUniqueConstraintItems { get; set; } = null!;
    public DbSet<PgUniqueIndexItem> PgUniqueIndexItems { get; set; } = null!;
    public DbSet<PgCompositeIndexItem> PgCompositeIndexItems { get; set; } = null!;

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<PgUniqueConstraintItem>().HasAlternateKey(e => e.Code); // UNIQUE constraint
        modelBuilder.Entity<PgUniqueIndexItem>().HasIndex(e => e.Code).IsUnique(); // unique index, no constraint
        modelBuilder.Entity<PgCompositeIndexItem>().HasIndex(e => new { e.Code, e.Other }).IsUnique();
    }
}

public abstract class PgKeyItem
{
    public int Id { get; set; }
    public int Code { get; set; }
    public string Name { get; set; } = null!;
}

public class PgUniqueConstraintItem : PgKeyItem { }

public class PgUniqueIndexItem : PgKeyItem { }

public class PgCompositeIndexItem : PgKeyItem
{
    public int Other { get; set; }
}
