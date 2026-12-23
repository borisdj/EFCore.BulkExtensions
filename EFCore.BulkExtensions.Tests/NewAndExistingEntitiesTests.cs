using EFCore.BulkExtensions.SqlAdapters;
using Microsoft.EntityFrameworkCore;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Xunit;

namespace EFCore.BulkExtensions.Tests;

public class NewAndExistingParent
{
    public int Id { get; set; }
    public string Name { get; set; } = null!;
    public string? Description { get; set; }
    public List<NewAndExistingChild> Children { get; set; } = new();
}

public class NewAndExistingChild
{
    public int Id { get; set; }
    public string Name { get; set; } = null!;
    public int ParentId { get; set; }
    public NewAndExistingParent Parent { get; set; } = null!;
}

public class NewAndExistingEntitiesContext : TestContextBase
{
    public NewAndExistingEntitiesContext(DbContextOptions options) : base(options)
    {
    }

    public DbSet<NewAndExistingParent> Parents { get; set; } = null!;

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        base.OnModelCreating(modelBuilder);

        modelBuilder.Entity<NewAndExistingParent>().Property(y => y.Name).HasMaxLength(50);
        modelBuilder.Entity<NewAndExistingParent>().HasIndex(y => y.Name).IsUnique();
        modelBuilder.Entity<NewAndExistingParent>().Property(y => y.Description).HasMaxLength(50);
        modelBuilder.Entity<NewAndExistingParent>().HasIndex(y => new { y.Name, y.Description });
    }
}

public class NewAndExistingEntitiesTests
{
    [Theory]
    [InlineData(SqlType.SqlServer, true)]
    [InlineData(SqlType.SqlServer, false)]
    [InlineData(SqlType.PostgreSql, true)]
    [InlineData(SqlType.PostgreSql, false)]
    [InlineData(SqlType.MySql, true)]
    [InlineData(SqlType.MySql, false)]
    public async Task BulkInsertOrUpdate_NewAndExistingEntities_SetsOutputIdentity(SqlType dbServer, bool isNewFirst)
    {
        using var db = await CreateDbContextAsync(dbServer);
        var parents = await GetNewAndExistingParentsAsync(db, isNewFirst);

        await db.BulkInsertOrUpdateAsync(parents, new BulkConfig { SetOutputIdentity = true });

        await AssertSavedAsync(db, parents);
    }

    [Theory]
    [InlineData(SqlType.SqlServer, true)]
    [InlineData(SqlType.SqlServer, false)]
    [InlineData(SqlType.PostgreSql, true)]
    [InlineData(SqlType.PostgreSql, false)]
    [InlineData(SqlType.MySql, true)]
    [InlineData(SqlType.MySql, false)]
    public async Task BulkInsertOrUpdate_NewAndExistingEntitiesWithUpdateByProperties_SetsOutputIdentity(SqlType dbServer, bool isNewFirst)
    {
        using var db = await CreateDbContextAsync(dbServer);
        var parents = await GetNewAndExistingParentsAsync(db, isNewFirst);
        parents.ForEach(y => y.Id = 0);

        await db.BulkInsertOrUpdateAsync(parents, new BulkConfig { SetOutputIdentity = true, UpdateByProperties = new() { nameof(NewAndExistingParent.Name) } });

        await AssertSavedAsync(db, parents);
    }

    [Theory]
    [InlineData(SqlType.SqlServer)]
    [InlineData(SqlType.PostgreSql)]
    [InlineData(SqlType.MySql)]
    public async Task BulkUpdate_WithUpdateByProperties_SetsOutputIdentity(SqlType dbServer)
    {
        using var db = await CreateDbContextAsync(dbServer);
        var parents = (await GetNewAndExistingParentsAsync(db, isNewFirst: true)).Where(y => y.Id != 0).ToList();
        parents.ForEach(y => y.Id = 0);

        await db.BulkUpdateAsync(parents, new BulkConfig { SetOutputIdentity = true, UpdateByProperties = new() { nameof(NewAndExistingParent.Name) } });

        await AssertSavedAsync(db, parents);
    }

    [Theory]
    [InlineData(SqlType.SqlServer)]
    [InlineData(SqlType.PostgreSql)]
    [InlineData(SqlType.MySql)]
    public async Task BulkInsertOrUpdate_SingleNewEntity_KeepsExistingOnes(SqlType dbServer)
    {
        using var db = await CreateDbContextAsync(dbServer);
        var parents = await GetNewAndExistingParentsAsync(db, isNewFirst: true);

        await db.BulkInsertOrUpdateAsync(parents.Where(y => y.Name == "New 1").ToList());

        Assert.Equal(new[] { "Changed", "New 1", "Unchanged" }, await db.Parents.Select(y => y.Name).OrderBy(y => y).ToListAsync());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task BulkInsertOrUpdateOrDelete_NewAndExistingEntities_SetsOutputIdentity(bool isNewFirst)
    {
        using var db = await CreateDbContextAsync(SqlType.SqlServer);
        db.Add(new NewAndExistingParent { Name = "Not in list" });
        await db.SaveChangesAsync();
        var parents = await GetNewAndExistingParentsAsync(db, isNewFirst);

        await db.BulkInsertOrUpdateOrDeleteAsync(parents, new BulkConfig { SetOutputIdentity = true });

        await AssertSavedAsync(db, parents);
    }

    [Theory]
    [InlineData("New 1")]
    [InlineData("Changed")]
    public async Task BulkInsertOrUpdateOrDelete_SingleEntity_SetsOutputIdentity(string name)
    {
        using var db = await CreateDbContextAsync(SqlType.SqlServer);
        db.Add(new NewAndExistingParent { Name = "Not in list" });
        await db.SaveChangesAsync();
        var parents = (await GetNewAndExistingParentsAsync(db, isNewFirst: true)).Where(y => y.Name == name).ToList();

        await db.BulkInsertOrUpdateOrDeleteAsync(parents, new BulkConfig { SetOutputIdentity = true });

        await AssertSavedAsync(db, parents);
    }

    [Theory]
    [InlineData(SqlType.SqlServer)]
    [InlineData(SqlType.PostgreSql)]
    [InlineData(SqlType.MySql)]
    public async Task BulkInsertOrUpdate_NewEntitiesWithIdSet_SetsOutputIdentity(SqlType dbServer)
    {
        using var db = await CreateDbContextAsync(dbServer);
        var parents = new List<NewAndExistingParent> { new() { Id = 5, Name = "New 1" }, new() { Id = 4, Name = "New 2" } };

        await db.BulkInsertOrUpdateAsync(parents, new BulkConfig { SetOutputIdentity = true });

        await AssertSavedAsync(db, parents);
    }

    [Theory]
    [InlineData(OperationType.InsertOrUpdate)]
    [InlineData(OperationType.InsertOrUpdateOrDelete)]
    public async Task BulkMerge_RemovedEntityWithIdLowerThanExisting_SetsOutputIdentity(OperationType operationType)
    {
        using var db = await CreateDbContextAsync(SqlType.SqlServer);
        var parents = await GetNewAndExistingParentsAsync(db, isNewFirst: false);
        parents.RemoveAll(y => y.Id == 0);
        var removed = new NewAndExistingParent { Name = "Removed" };
        var last = new NewAndExistingParent { Name = "Last" };
        db.AddRange(removed, last);
        await db.SaveChangesAsync();
        db.Remove(removed);
        await db.SaveChangesAsync();
        db.ChangeTracker.Clear();
        parents.Insert(0, removed);
        if (operationType == OperationType.InsertOrUpdate)
        {
            last.Description = "New description";
            parents.Add(last);
        }

        var config = new BulkConfig { SetOutputIdentity = true };
        await (operationType == OperationType.InsertOrUpdate ? db.BulkInsertOrUpdateAsync(parents, config) : db.BulkInsertOrUpdateOrDeleteAsync(parents, config));

        await AssertSavedAsync(db, parents);
    }

    [Theory]
    [InlineData(SqlType.SqlServer)]
    [InlineData(SqlType.PostgreSql)]
    [InlineData(SqlType.MySql)]
    public async Task BulkInsert_NotOrderedIds_SetsOutputIdentity(SqlType dbServer)
    {
        using var db = await CreateDbContextAsync(dbServer);
        var parents = new List<NewAndExistingParent> { new() { Id = 9, Name = "New 4" }, new() { Name = "New 3" }, new() { Id = 3, Name = "New 2" }, new() { Name = "New 1" } };

        await db.BulkInsertAsync(parents, new BulkConfig { SetOutputIdentity = true });

        await AssertSavedAsync(db, parents);
    }

    [Theory]
    [InlineData(SqlType.SqlServer)]
    [InlineData(SqlType.PostgreSql)]
    [InlineData(SqlType.MySql)]
    public async Task BulkInsertOrUpdate_NamesNotInOrder_SetsOutputIdentity(SqlType dbServer)
    {
        using var db = await CreateDbContextAsync(dbServer);
        var parents = new List<NewAndExistingParent> { new() { Name = "New 2" }, new() { Name = "New 3" }, new() { Name = "New 1" } };

        await db.BulkInsertOrUpdateAsync(parents, new BulkConfig { SetOutputIdentity = true });

        await AssertSavedAsync(db, parents);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task BulkInsert_ZeroIdInDb_InsertsAll(int numberOfNew)
    {
        using var db = await CreateDbContextAsync(SqlType.SqlServer);
        await InsertParentWithZeroIdAsync(db);
        var parents = new List<NewAndExistingParent> { new() { Id = 5, Name = "New 1" }, new() { Name = "New 2" } }.TakeLast(numberOfNew).ToList();

        await db.BulkInsertAsync(parents, new BulkConfig { SetOutputIdentity = true });

        await AssertParentsAsync(db, parents.Append(new() { Id = 0, Name = "Zero" }));
    }

    [Theory]
    [InlineData(SqlType.SqlServer, OperationType.Insert)]
    [InlineData(SqlType.SqlServer, OperationType.InsertOrUpdate)]
    [InlineData(SqlType.SqlServer, OperationType.InsertOrUpdateOrDelete)]
    [InlineData(SqlType.PostgreSql, OperationType.Insert)]
    [InlineData(SqlType.PostgreSql, OperationType.InsertOrUpdate)]
    [InlineData(SqlType.MySql, OperationType.Insert)]
    [InlineData(SqlType.MySql, OperationType.InsertOrUpdate)]
    public async Task NegativeIdInDb_IsNotMatchedWithNewEntities(SqlType dbServer, OperationType operationType)
    {
        using var db = await CreateDbContextAsync(dbServer);
        var negative = new NewAndExistingParent { Id = -1, Name = "Negative" };
        await db.BulkInsertAsync(new List<NewAndExistingParent> { negative }, new BulkConfig { SqlBulkCopyOptions = SqlBulkCopyOptions.KeepIdentity });
        var parents = new List<NewAndExistingParent> { new() { Name = "New 1" }, new() { Name = "New 2" } };
        var config = new BulkConfig { SetOutputIdentity = true };

        if (operationType == OperationType.Insert)
        {
            await db.BulkInsertAsync(parents, config);
            await AssertParentsAsync(db, parents.Append(negative));
            return;
        }

        await db.BulkInsertOrUpdateAsync(parents, config);
        await AssertParentsAsync(db, parents.Append(negative));

        negative.Name = "Changed";
        parents.AddRange(new[] { negative, new() { Name = "New 3" }, new() { Name = "New 4" } });
        await (operationType == OperationType.InsertOrUpdate ? db.BulkInsertOrUpdateAsync(parents, config) : db.BulkInsertOrUpdateOrDeleteAsync(parents, config));
        Assert.Equal(-1, negative.Id);
        await AssertParentsAsync(db, parents);
    }

    [Theory]
    [InlineData(SqlType.SqlServer)]
    [InlineData(SqlType.PostgreSql)]
    [InlineData(SqlType.MySql)]
    public async Task BulkInsert_WithoutOutput_HasNoNegativeId(SqlType dbServer)
    {
        using var db = await CreateDbContextAsync(dbServer);
        var parents = new List<NewAndExistingParent> { new() { Name = "New 1" }, new() { Id = 9, Name = "New 2" } };

        await db.BulkInsertAsync(parents);

        Assert.Equal(new[] { 0, 9 }, parents.Select(y => y.Id));
        Assert.Equal(2, await db.Parents.CountAsync(y => y.Id > 0));
    }

    [Fact]
    public async Task BulkInsertOrUpdate_Fails_HasNoNegativeId()
    {
        using var db = await CreateDbContextAsync(SqlType.SqlServer);
        var parents = new List<NewAndExistingParent> { new() { Name = "Same" }, new() { Name = "Same" } };

        await Assert.ThrowsAnyAsync<Exception>(() => db.BulkInsertOrUpdateAsync(parents, new BulkConfig { SetOutputIdentity = true }));

        Assert.All(parents, y => Assert.Equal(0, y.Id));
    }

    [Theory]
    [InlineData(SqlType.SqlServer, OperationType.Insert, false)]
    [InlineData(SqlType.SqlServer, OperationType.Insert, true)]
    [InlineData(SqlType.SqlServer, OperationType.InsertOrUpdate, false)]
    [InlineData(SqlType.SqlServer, OperationType.InsertOrUpdate, true)]
    [InlineData(SqlType.PostgreSql, OperationType.Insert, false)]
    [InlineData(SqlType.PostgreSql, OperationType.Insert, true)]
    [InlineData(SqlType.PostgreSql, OperationType.InsertOrUpdate, false)]
    [InlineData(SqlType.PostgreSql, OperationType.InsertOrUpdate, true)]
    public async Task KeepIdentity_ZeroId_IsKept(SqlType dbServer, OperationType operationType, bool setOutputIdentity)
    {
        using var db = await CreateDbContextAsync(dbServer);
        var config = new BulkConfig { SetOutputIdentity = setOutputIdentity, SqlBulkCopyOptions = SqlBulkCopyOptions.KeepIdentity };
        var parents = new List<NewAndExistingParent> { new() { Id = 0, Name = "Zero" }, new() { Id = 1, Name = "One" } };
        await db.BulkInsertAsync(parents, config);

        if (operationType == OperationType.InsertOrUpdate)
        {
            parents.ForEach(y => y.Description = "New description");
            parents.Add(new() { Id = 9, Name = "New 1" });
            await db.BulkInsertOrUpdateAsync(parents, config);
        }

        Assert.Equal(new[] { 0, 1, 9 }.Take(parents.Count), parents.Select(y => y.Id));
        await AssertParentsAsync(db, parents);
    }

    [Fact]
    public async Task BulkUpdate_ZeroId_UpdatesIt()
    {
        using var db = await CreateDbContextAsync(SqlType.SqlServer);
        await InsertParentWithZeroIdAsync(db);
        db.Add(new NewAndExistingParent { Name = "One" });
        await db.SaveChangesAsync();
        var parents = await db.Parents.AsNoTracking().ToListAsync();
        parents.ForEach(y => y.Description = "New description");

        await db.BulkUpdateAsync(parents);

        await AssertParentsAsync(db, parents);
    }

    [Theory]
    [InlineData(OperationType.Update)]
    [InlineData(OperationType.InsertOrUpdate)]
    public async Task BulkUpdateOrUpsert_SingleEntityWithZeroId_UpdatesIt(OperationType operationType)
    {
        using var db = await CreateDbContextAsync(SqlType.SqlServer);
        await InsertParentWithZeroIdAsync(db);
        var parents = new List<NewAndExistingParent> { new() { Id = 0, Name = "Changed" } };

        await (operationType == OperationType.Update ? db.BulkUpdateAsync(parents) : db.BulkInsertOrUpdateAsync(parents));

        var parent = Assert.Single(await db.Parents.AsNoTracking().ToListAsync());
        Assert.Equal((0, "Changed"), (parent.Id, parent.Name));
    }

    [Theory]
    [InlineData(SqlType.SqlServer, true)]
    [InlineData(SqlType.SqlServer, false)]
    [InlineData(SqlType.PostgreSql, true)]
    [InlineData(SqlType.PostgreSql, false)]
    [InlineData(SqlType.MySql, true)]
    [InlineData(SqlType.MySql, false)]
    public async Task BulkInsertOrUpdate_NewAndExistingEntitiesWithIncludeGraph_SavesChildrenOnTheirParent(SqlType dbServer, bool isNewFirst)
    {
        using var db = await CreateDbContextAsync(dbServer);
        var parents = await GetNewAndExistingParentsAsync(db, isNewFirst);
        parents.ForEach(y => y.Children.Add(new NewAndExistingChild { Name = $"Child of {y.Name}" }));

        await db.BulkInsertOrUpdateAsync(parents, new BulkConfig { IncludeGraph = true });

        var savedParents = await db.Parents.AsNoTracking().Include(y => y.Children).ToListAsync();
        Assert.Equal(parents.Count, savedParents.Count);
        Assert.All(savedParents, y => Assert.Equal($"Child of {y.Name}", Assert.Single(y.Children).Name));
    }

    private static Task InsertParentWithZeroIdAsync(NewAndExistingEntitiesContext db)
    {
        return db.Database.ExecuteSqlRawAsync("SET IDENTITY_INSERT Parents ON; INSERT INTO Parents (Id, Name) VALUES (0, 'Zero'); SET IDENTITY_INSERT Parents OFF;");
    }

    private static async Task AssertSavedAsync(NewAndExistingEntitiesContext db, List<NewAndExistingParent> parents)
    {
        Assert.All(parents, y => Assert.True(y.Id > 0));
        await AssertParentsAsync(db, parents);
    }

    private static async Task AssertParentsAsync(NewAndExistingEntitiesContext db, IEnumerable<NewAndExistingParent> parents)
    {
        var savedParents = await db.Parents.AsNoTracking().OrderBy(y => y.Id).ToListAsync();
        Assert.Equal(parents.OrderBy(y => y.Id).Select(y => (y.Id, y.Name, y.Description)), savedParents.Select(y => (y.Id, y.Name, y.Description)));
    }

    private static async Task<List<NewAndExistingParent>> GetNewAndExistingParentsAsync(NewAndExistingEntitiesContext db, bool isNewFirst)
    {
        var changed = new NewAndExistingParent { Name = "Changed" };
        var unchanged = new NewAndExistingParent { Name = "Unchanged" };
        db.AddRange(changed, unchanged);
        await db.SaveChangesAsync();
        db.ChangeTracker.Clear();
        changed.Description = "New description";

        var new1 = new NewAndExistingParent { Name = "New 1" };
        var new2 = new NewAndExistingParent { Name = "New 2" };
        return isNewFirst ? new() { new1, unchanged, new2, changed } : new() { unchanged, new1, changed, new2 };
    }

    private static async Task<NewAndExistingEntitiesContext> CreateDbContextAsync(SqlType dbServer)
    {
        var options = new ContextUtil(dbServer)
            .GetOptions<NewAndExistingEntitiesContext>(databaseName: $"{nameof(EFCoreBulkTest)}_NewAndExisting");

        var db = new NewAndExistingEntitiesContext(options);
        await db.Database.EnsureDeletedAsync();
        await db.Database.EnsureCreatedAsync();
        return db;
    }
}
