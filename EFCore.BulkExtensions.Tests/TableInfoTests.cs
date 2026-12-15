using System.Collections.Generic;
using EFCore.BulkExtensions.SqlAdapters;
using EFCore.BulkExtensions.SqlAdapters.SqlServer;
using Xunit;

namespace EFCore.BulkExtensions.Tests;

public class TableInfoTests
{
    [Theory]
    [InlineData(SqlType.SqlServer)]
    private void CreateTableInfo_For_Hidden_PrimaryKey_Does_Not_Throw(SqlType sqlType)
    {
        using var dbContext = new TestContext(sqlType);
        var context = BulkContext.Create(dbContext);
        var entities = new List<TrayType> { new TrayType() };
        var info = TableInfo.CreateInstance(context, null, entities, OperationType.Insert, new BulkConfig
        {
            SetOutputIdentity = true
        });

        Assert.NotNull(info);
    }

    [Fact]
    public void CreateTableInfo_With_PropertiesToInclude_And_Timestamp_Property_Uses_Only_Included_Columns()
    {
        using var dbContext = new TestContext(SqlType.SqlServer);
        var context = BulkContext.Create(dbContext);
        var entities = new List<File> { new File { FileId = 1, Description = "Info" } };
        var bulkConfig = new BulkConfig
        {
            PropertiesToInclude = new List<string> { nameof(File.Description) }
        };

        // File has a [Timestamp] property, which AutoExcludeTimestamp (on by default) must not turn into a PropertiesToExclude list
        var info = TableInfo.CreateInstance(context, null, entities, OperationType.Update, bulkConfig);
        string sql = SqlQueryBuilder.MergeTable<File>(context, info, OperationType.Update).sql;

        Assert.Equal(new[] { nameof(File.FileId), nameof(File.Description) }, info.PropertyColumnNamesDict.Keys);
        Assert.Null(bulkConfig.PropertiesToExclude);
        Assert.EndsWith("WHEN MATCHED AND EXISTS (SELECT S.[Description] EXCEPT SELECT T.[Description]) " +
                        "THEN UPDATE SET T.[Description] = S.[Description];", sql);
    }
}
