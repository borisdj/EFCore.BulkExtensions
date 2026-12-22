using EFCore.BulkExtensions.SqlAdapters;
using Microsoft.EntityFrameworkCore;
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

    private static async Task AssertSavedAsync(NewAndExistingEntitiesContext db, List<NewAndExistingParent> parents)
    {
        var savedParents = await db.Parents.AsNoTracking().OrderBy(y => y.Id).ToListAsync();
        Assert.All(savedParents, y => Assert.True(y.Id > 0));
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
