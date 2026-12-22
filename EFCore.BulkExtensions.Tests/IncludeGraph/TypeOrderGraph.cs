using EFCore.BulkExtensions.SqlAdapters;
using Microsoft.EntityFrameworkCore;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Xunit;

namespace EFCore.BulkExtensions.Tests.IncludeGraph;

public class TypeOrderBlog
{
    public int Id { get; set; }
    public string Name { get; set; } = null!;

    public int? OwnerId { get; set; }
    public TypeOrderOwner? Owner { get; set; }

    public int? PinnedPostId { get; set; }
    public TypeOrderPost? PinnedPost { get; set; }

    public List<TypeOrderPost> Posts { get; set; } = new();
}

public class TypeOrderOwner
{
    public int Id { get; set; }
    public string Name { get; set; } = null!;
}

public class TypeOrderPost
{
    public int Id { get; set; }
    public string Name { get; set; } = null!;

    public int BlogId { get; set; }
    public TypeOrderBlog Blog { get; set; } = null!;
}

public class TypeOrderGraphContext : TestContextBase
{
    public TypeOrderGraphContext(DbContextOptions options) : base(options)
    {
    }

    public DbSet<TypeOrderBlog> Blogs { get; set; } = null!;

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        base.OnModelCreating(modelBuilder);

        modelBuilder.Entity<TypeOrderBlog>(cfg =>
        {
            cfg.HasMany(y => y.Posts).WithOne(y => y.Blog).HasForeignKey(y => y.BlogId).OnDelete(DeleteBehavior.NoAction);
            cfg.HasOne(y => y.PinnedPost).WithMany().HasForeignKey(y => y.PinnedPostId).OnDelete(DeleteBehavior.NoAction);
        });
    }
}

public class TypeOrderGraph
{
    [Theory] // Issue 1780
    [InlineData(SqlType.SqlServer)]
    [InlineData(SqlType.PostgreSql)]
    [InlineData(SqlType.MySql)]
    [InlineData(SqlType.Sqlite)]
    public async Task BulkInsertOrUpdate_FirstEntityWithNullNavigation_SavesForeignKeyOfNextEntities(SqlType dbServer)
    {
        using var db = await CreateDbContextAsync(dbServer);

        var blogs = new List<TypeOrderBlog>
        {
            new() { Name = "B1" },
            new() { Name = "B2", Owner = new() { Name = "O2" } },
            new() { Name = "B3" },
            new() { Name = "B4", Owner = new() { Name = "O4" } }
        };

        await db.BulkInsertOrUpdateAsync(blogs, new BulkConfig { IncludeGraph = true });

        var savedBlogs = await db.Blogs.AsNoTracking().Include(y => y.Owner).OrderBy(y => y.Name).ToListAsync();
        Assert.Equal(new[] { null, "O2", null, "O4" }, savedBlogs.Select(y => y.Owner?.Name));
    }

    [Theory]
    [InlineData(SqlType.SqlServer)]
    [InlineData(SqlType.PostgreSql)]
    [InlineData(SqlType.MySql)]
    [InlineData(SqlType.Sqlite)]
    public async Task BulkInsertOrUpdate_TypesDependingOnEachOther_SavesRequiredForeignKey(SqlType dbServer)
    {
        using var db = await CreateDbContextAsync(dbServer);

        var post = new TypeOrderPost { Name = "P2" };
        var blogs = new List<TypeOrderBlog>
        {
            new() { Name = "B1" },
            new() { Name = "B2", Posts = { post }, PinnedPost = post }
        };

        await db.BulkInsertOrUpdateAsync(blogs, new BulkConfig { IncludeGraph = true });

        var savedBlogs = await db.Blogs.AsNoTracking().Include(y => y.Posts).OrderBy(y => y.Name).ToListAsync();
        Assert.Empty(savedBlogs[0].Posts);
        Assert.Equal("P2", Assert.Single(savedBlogs[1].Posts).Name);
    }

    private static async Task<TypeOrderGraphContext> CreateDbContextAsync(SqlType dbServer)
    {
        var options = new ContextUtil(dbServer)
            .GetOptions<TypeOrderGraphContext>(databaseName: $"{nameof(EFCoreBulkTest)}_TypeOrderGraph");

        var db = new TypeOrderGraphContext(options);
        await db.Database.EnsureDeletedAsync();
        await db.Database.EnsureCreatedAsync();
        return db;
    }
}
