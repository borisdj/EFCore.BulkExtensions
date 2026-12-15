using EFCore.BulkExtensions.SqlAdapters.MySql;
using System.Collections.Generic;
using Xunit;

namespace EFCore.BulkExtensions.Tests;

public class SqlQueryBuilderMySqlTests
{
    [Theory]
    [InlineData(OperationType.InsertOrUpdate)]
    [InlineData(OperationType.Update)]
    public void MergeTableDoesNotUpdatePrimaryKeyTest(OperationType operationType)
    {
        TableInfo tableInfo = GetTestTableInfo();
        string actual = MySqlQueryBuilder.MergeTable<Item>(tableInfo, operationType);

        string expected = "INSERT INTO `Item` (`ItemId`, `Name`, `Description`) " +
                          "SELECT `ItemId`, `Name`, `Description` FROM `ItemTemp1234` AS EXCLUDED " +
                          "ON DUPLICATE KEY UPDATE `Name` = EXCLUDED.`Name`, `Description` = EXCLUDED.`Description`; ";
        Assert.Equal(expected, actual);
    }

    [Theory]
    [InlineData(OperationType.InsertOrUpdate)]
    [InlineData(OperationType.Update)]
    public void MergeTableWithUpdateListUpdatesOnlyAllowedColumnsTest(OperationType operationType)
    {
        TableInfo tableInfo = GetTestTableInfo();
        // the key stays in the dictionary when PropertiesToExcludeOnUpdate does not list it
        tableInfo.PropertyColumnNamesUpdateDict = new()
        {
            { nameof(Item.ItemId), nameof(Item.ItemId) },
            { nameof(Item.Name), nameof(Item.Name) }
        };
        string actual = MySqlQueryBuilder.MergeTable<Item>(tableInfo, operationType);

        string expected = "INSERT INTO `Item` (`ItemId`, `Name`, `Description`) " +
                          "SELECT `ItemId`, `Name`, `Description` FROM `ItemTemp1234` AS EXCLUDED " +
                          "ON DUPLICATE KEY UPDATE `Name` = EXCLUDED.`Name`; ";
        Assert.Equal(expected, actual);
    }

    [Fact]
    public void MergeTableInsertOrUpdateWithUpdateByPropertiesDoesNotUpdatePrimaryKeyTest()
    {
        TableInfo tableInfo = GetTestTableInfo();
        tableInfo.PrimaryKeysPropertyColumnNameDict = new() { { nameof(Item.Name), nameof(Item.Name) } };
        // only UpdateByProperties are left out by default, so the dictionary still holds the real primary key
        tableInfo.PropertyColumnNamesUpdateDict = new()
        {
            { nameof(Item.ItemId), nameof(Item.ItemId) },
            { nameof(Item.Description), nameof(Item.Description) }
        };
        string actual = MySqlQueryBuilder.MergeTable<Item>(tableInfo, OperationType.InsertOrUpdate);

        string expected = "INSERT INTO `Item` (`ItemId`, `Name`, `Description`) " +
                          "SELECT `ItemId`, `Name`, `Description` FROM `ItemTemp1234` AS EXCLUDED " +
                          "ON DUPLICATE KEY UPDATE `Description` = EXCLUDED.`Description`; ";
        Assert.Equal(expected, actual);
    }

    [Fact]
    public void MergeTableInsertOrUpdateWithInsertOnlyTest()
    {
        TableInfo tableInfo = GetTestTableInfo();
        tableInfo.BulkConfig.PropertiesToIncludeOnUpdate = [""];
        tableInfo.PropertyColumnNamesUpdateDict = new();
        string actual = MySqlQueryBuilder.MergeTable<Item>(tableInfo, OperationType.InsertOrUpdate);

        string expected = "INSERT IGNORE INTO `Item` (`ItemId`, `Name`, `Description`) " +
                          "SELECT `ItemId`, `Name`, `Description` FROM `ItemTemp1234` AS EXCLUDED ; ";
        Assert.Equal(expected, actual);
    }

    [Fact]
    public void MergeTableInsertOrUpdateWithOnlyKeyColumnsDoesNotIgnoreErrorsTest()
    {
        TableInfo tableInfo = GetTestTableInfo();
        tableInfo.PropertyColumnNamesDict = new() { { nameof(Item.ItemId), nameof(Item.ItemId) } };
        tableInfo.PropertyColumnNamesUpdateDict = new();
        string actual = MySqlQueryBuilder.MergeTable<Item>(tableInfo, OperationType.InsertOrUpdate);

        string expected = "INSERT INTO `Item` (`ItemId`) " +
                          "SELECT `ItemId` FROM `ItemTemp1234` AS EXCLUDED " +
                          "ON DUPLICATE KEY UPDATE `ItemId` = `Item`.`ItemId`; ";
        Assert.Equal(expected, actual);
    }

    [Theory]
    [InlineData(OperationType.InsertOrUpdate)]
    [InlineData(OperationType.Update)]
    public void MergeTableWithDefaultValuePropertyTest(OperationType operationType)
    {
        TableInfo tableInfo = GetTestTableInfo();
        // all entities hold the CLR default, so the column is omitted on insert, but must still be updated
        tableInfo.DefaultValueProperties = new HashSet<string> { nameof(Item.Description) };
        string actual = MySqlQueryBuilder.MergeTable<Item>(tableInfo, operationType);

        string expected = "INSERT INTO `Item` (`ItemId`, `Name`, `Description`) " +
                          "SELECT `ItemId`, `Name`, `Description` FROM `ItemTemp1234` AS EXCLUDED " +
                          "ON DUPLICATE KEY UPDATE `Name` = EXCLUDED.`Name`, `Description` = EXCLUDED.`Description`; ";
        Assert.Equal(expected, actual);
    }

    [Fact]
    public void MergeTableInsertWithIdentityOutputDoesNotUpdatePrimaryKeyTest()
    {
        TableInfo tableInfo = GetTestTableInfo();
        tableInfo.IdentityColumnName = nameof(Item.ItemId);
        tableInfo.BulkConfig.SetOutputIdentity = true;
        string actual = MySqlQueryBuilder.MergeTable<Item>(tableInfo, OperationType.Insert);

        Assert.StartsWith("INSERT INTO `Item` (`Name`, `Description`) " +
                          "SELECT `Name`, `Description` FROM `ItemTemp1234` AS EXCLUDED " +
                          "ON DUPLICATE KEY UPDATE `Name` = EXCLUDED.`Name`, `Description` = EXCLUDED.`Description`; ", actual);
    }

    private static TableInfo GetTestTableInfo()
    {
        var tableInfo = new TableInfo()
        {
            TableName = nameof(Item),
            TempTableName = nameof(Item) + "Temp1234",
            TempTableSufix = "Temp1234",
            PrimaryKeysPropertyColumnNameDict = new() { { nameof(Item.ItemId), nameof(Item.ItemId) } },
            EntityPKPropertyColumnNameDict = new() { { nameof(Item.ItemId), nameof(Item.ItemId) } },
            PropertyColumnNamesDict = new()
            {
                { nameof(Item.ItemId), nameof(Item.ItemId) },
                { nameof(Item.Name), nameof(Item.Name) },
                { nameof(Item.Description), nameof(Item.Description) }
            },
            // primary key is left out of the update by default
            PropertyColumnNamesUpdateDict = new()
            {
                { nameof(Item.Name), nameof(Item.Name) },
                { nameof(Item.Description), nameof(Item.Description) }
            },
            BulkConfig = new BulkConfig()
        };
        return tableInfo;
    }
}
