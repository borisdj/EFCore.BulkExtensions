using EFCore.BulkExtensions.SqlAdapters;
using EFCore.BulkExtensions.Tests.IncludeGraph.Model;
using EFCore.BulkExtensions.Tests.ShadowProperties;
using Microsoft.EntityFrameworkCore;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Xunit;

namespace EFCore.BulkExtensions.Tests.IncludeGraph;

public class IncludeGraphTests
{
    private readonly WorkOrder WorkOrder1 = new ()
    {
        Description = "Fix belt",
        Asset = new Asset
        {
            Description = "MANU-1",
            Location = "WAREHOUSE-1"
        },
        WorkOrderSpares =
            {
                new WorkOrderSpare
                {
                    Description = "Bolt 5mm x5",
                    Quantity = 5,
                    Spare = new Spare
                    {
                        PartNumber = "MZD 5mm",
                        Barcode = "12345"
                    }
                },
                new WorkOrderSpare
                {
                    Description = "Bolt 10mm x5",
                    Quantity = 5,
                    Spare = new Spare
                    {
                        PartNumber = "MZD 10mm",
                        Barcode = "222655"
                    }
                }
            }
    };

    private readonly WorkOrder WorkOrder2 = new ()
    {
        Description = "Fix toilets",
        Asset = new Asset
        {
            Description = "FLUSHMASTER-1",
            Location = "GYM-BLOCK-3"
        },
        WorkOrderSpares =
        {
            new WorkOrderSpare
            {
                Description = "Plunger",
                Quantity = 2,
                Spare = new Spare
                {
                    PartNumber = "Poo'o'magic 531",
                    Barcode = "544532bbc"
                }
            },
            new WorkOrderSpare
            {
                Description = "Crepepele",
                Quantity = 1,
                Spare = new Spare
                {
                    PartNumber = "MZD f",
                    Barcode = "222655"
                }
            }
        }
    };

    [Theory]
    [InlineData(SqlType.SqlServer)]
    [InlineData(SqlType.Sqlite)]
    public async Task BulkInsertOrUpdate_EntityWithNestedObjectGraph_SavesGraphToDatabase(SqlType dbServer)
    {
        var options = new ContextUtil(dbServer)
            .GetOptions<GraphDbContext>(databaseName: $"{nameof(EFCoreBulkTest)}_Graph");

        using var db = new GraphDbContext(options);
        await db.Database.EnsureDeletedAsync();
        await db.Database.EnsureCreatedAsync();

        // To ensure there are no stack overflows with circular reference trees, we must test for that.
        // Set all navigation properties so the base navigation and its inverse both have values
        foreach (var wos in WorkOrder1.WorkOrderSpares)
        {
            wos.WorkOrder = WorkOrder1;
        }

        foreach (var wos in WorkOrder2.WorkOrderSpares)
        {
            wos.WorkOrder = WorkOrder2;
        }

        WorkOrder1.Asset.WorkOrders.Add(WorkOrder1);
        WorkOrder2.Asset.WorkOrders.Add(WorkOrder2);

        WorkOrder1.Asset.ParentAsset = WorkOrder2.Asset;
        WorkOrder2.Asset.ChildAssets.Add(WorkOrder1.Asset);

        var testData = GetTestData().ToList();
        var bulkConfig = new BulkConfig
        {
            IncludeGraph = true,
            CalculateStats = true,
        };
        await db.BulkInsertOrUpdateAsync(testData, bulkConfig);

        var workOrderQuery = db.WorkOrderSpares
            .Include(y => y.WorkOrder)
            .Include(y => y.WorkOrder.Asset)
            .Include(y => y.Spare);

        foreach (var wos in workOrderQuery)
        {
            Assert.NotNull(wos.WorkOrder);
            Assert.NotNull(wos.WorkOrder.Asset);
            Assert.NotNull(wos.Spare);
        }

        Assert.Equal(4, await db.WorkOrderSpares.CountAsync());

        if (dbServer == SqlType.Sqlite)
        {
            Assert.Null(bulkConfig.StatsInfo); // Sqlite does not calculate stats
        }
        else
        {
            Assert.NotNull(bulkConfig.StatsInfo);
            Assert.Equal(12, bulkConfig.StatsInfo.StatsNumberInserted);
        }
    }

    [Theory]
    [InlineData(SqlType.Sqlite, true)]
    [InlineData(SqlType.Sqlite, false)]
    public async Task BulkInsertOrUpdate_GraphWithNewAndExistingEntities_InsertsAndUpdates(SqlType dbServer, bool isAsync)
    {
        using var db = await CreateDbContextAsync(dbServer);
        var bulkConfig = new BulkConfig { IncludeGraph = true };

        await BulkInsertOrUpdateAsync(db, new List<WorkOrder> { WorkOrder1 }, bulkConfig, isAsync);

        WorkOrder1.Description = "Fix belt again";
        WorkOrder1.WorkOrderSpares.First().Quantity = 50;
        WorkOrder1.WorkOrderSpares.Add(new WorkOrderSpare
        {
            Description = "Nut 5mm x5",
            Quantity = 5,
            Spare = new Spare { PartNumber = "NUT 5mm", Barcode = "98765" }
        });
        await BulkInsertOrUpdateAsync(db, new List<WorkOrder> { WorkOrder2, WorkOrder1 }, bulkConfig, isAsync);

        Assert.Equal(2, await db.Assets.CountAsync());
        Assert.Equal(5, await db.Spares.CountAsync());

        var workOrders = await db.WorkOrders.AsNoTracking()
            .Include(y => y.Asset)
            .Include(y => y.WorkOrderSpares).ThenInclude(y => y.Spare)
            .ToListAsync();
        Assert.Equal(2, workOrders.Count);

        var workOrder1 = workOrders.Single(y => y.Id == WorkOrder1.Id);
        Assert.Equal("Fix belt again", workOrder1.Description);
        Assert.Equal("MANU-1", workOrder1.Asset.Description);
        Assert.Equal(new[] { ("MZD 10mm", 5m), ("MZD 5mm", 50m), ("NUT 5mm", 5m) },
                     workOrder1.WorkOrderSpares.Select(y => (y.Spare.PartNumber, y.Quantity)).OrderBy(y => y.PartNumber, StringComparer.Ordinal));

        var workOrder2 = workOrders.Single(y => y.Id == WorkOrder2.Id);
        Assert.Equal("FLUSHMASTER-1", workOrder2.Asset.Description);
        Assert.Equal(new[] { "MZD f", "Poo'o'magic 531" },
                     workOrder2.WorkOrderSpares.Select(y => y.Spare.PartNumber).OrderBy(y => y, StringComparer.Ordinal));
    }

    [Theory]
    [InlineData(SqlType.SqlServer, true)]
    [InlineData(SqlType.SqlServer, false)]
    [InlineData(SqlType.PostgreSql, true)]
    [InlineData(SqlType.PostgreSql, false)]
    [InlineData(SqlType.MySql, true)]
    [InlineData(SqlType.MySql, false)]
    [InlineData(SqlType.Sqlite, true)]
    [InlineData(SqlType.Sqlite, false)]
    public async Task BulkInsert_GraphWithSelfReference_SavesParentWithoutDuplicates(SqlType dbServer, bool isAsync)
    {
        using var db = await CreateDbContextAsync(dbServer);
        var bulkConfig = new BulkConfig { IncludeGraph = true };

        WorkOrder1.Asset.ParentAsset = WorkOrder2.Asset;
        WorkOrder2.Asset.ChildAssets.Add(WorkOrder1.Asset);

        if (isAsync)
        {
            await db.BulkInsertAsync(GetTestData().ToList(), bulkConfig);
        }
        else
        {
            db.BulkInsert(GetTestData().ToList(), bulkConfig);
        }

        var assets = await db.Assets.AsNoTracking().ToListAsync();
        Assert.Equal(2, assets.Count);
        Assert.Equal(WorkOrder2.Asset.Id, assets.Single(y => y.Id == WorkOrder1.Asset.Id).ParentAssetId);
        Assert.Null(assets.Single(y => y.Id == WorkOrder2.Asset.Id).ParentAssetId);
        Assert.Equal(4, await db.WorkOrderSpares.CountAsync());
    }

    private static async Task<GraphDbContext> CreateDbContextAsync(SqlType dbServer)
    {
        var options = new ContextUtil(dbServer)
            .GetOptions<GraphDbContext>(databaseName: $"{nameof(EFCoreBulkTest)}_Graph");

        var db = new GraphDbContext(options);
        await db.Database.EnsureDeletedAsync();
        await db.Database.EnsureCreatedAsync();
        return db;
    }

    private static async Task BulkInsertOrUpdateAsync(GraphDbContext db, List<WorkOrder> workOrders, BulkConfig bulkConfig, bool isAsync)
    {
        if (isAsync)
        {
            await db.BulkInsertOrUpdateAsync(workOrders, bulkConfig);
        }
        else
        {
            db.BulkInsertOrUpdate(workOrders, bulkConfig);
        }
    }

    private IEnumerable<WorkOrder> GetTestData()
    {
        yield return WorkOrder1;
        yield return WorkOrder2;
    }
}
