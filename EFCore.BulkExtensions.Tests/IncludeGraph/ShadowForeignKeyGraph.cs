using EFCore.BulkExtensions.SqlAdapters;
using Microsoft.EntityFrameworkCore;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Xunit;

namespace EFCore.BulkExtensions.Tests.IncludeGraph;

public class ShadowFkParent
{
    public int Id { get; set; }
    public string Name { get; set; } = null!;
    public List<ShadowFkChild> Children { get; set; } = new();
}

public class ShadowFkChild // Neither foreign key property nor navigation to the parent
{
    public int Id { get; set; }
    public string Name { get; set; } = null!;
}

public class ShadowForeignKeyGraphContext : TestContextBase
{
    public ShadowForeignKeyGraphContext(DbContextOptions options) : base(options)
    {
    }

    public DbSet<ShadowFkParent> Parents { get; set; } = null!;
}

public class ShadowForeignKeyGraph
{
    [Theory]
    [InlineData(SqlType.SqlServer)]
    [InlineData(SqlType.Sqlite)]
    public async Task BulkInsertOrUpdate_ChildWithoutNavigationToParent_SavesForeignKey(SqlType dbServer)
    {
        var options = new ContextUtil(dbServer)
            .GetOptions<ShadowForeignKeyGraphContext>(databaseName: $"{nameof(EFCoreBulkTest)}_ShadowForeignKeyGraph");
        using var db = new ShadowForeignKeyGraphContext(options);

        await db.Database.EnsureDeletedAsync();
        await db.Database.EnsureCreatedAsync();

        var parents = new List<ShadowFkParent>
        {
            new() { Name = "P1", Children = { new() { Name = "P1C1" }, new() { Name = "P1C2" } } },
            new() { Name = "P2", Children = { new() { Name = "P2C1" } } }
        };

        await db.BulkInsertOrUpdateAsync(parents, new BulkConfig { IncludeGraph = true });

        var savedParents = await db.Parents.AsNoTracking().Include(y => y.Children).OrderBy(y => y.Name).ToListAsync();
        Assert.Equal(new[] { "P1C1", "P1C2" }, savedParents[0].Children.Select(y => y.Name).OrderBy(y => y));
        Assert.Equal(new[] { "P2C1" }, savedParents[1].Children.Select(y => y.Name));
    }
}
