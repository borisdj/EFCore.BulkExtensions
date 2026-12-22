using System;
using System.Collections.Generic;
using System.Data;
using System.Data.Common;
using System.Linq;
using Microsoft.Data.Sqlite;

namespace EFCore.BulkExtensions.SqlAdapters.Sqlite;

/// <summary>
/// Contains a compilation of SQL queries used in EFCore.
/// </summary>
public class SqliteQueryBuilder : SqlQueryBuilder
{
    /// <summary>
    /// Generates SQL query to retrieve the last inserted row id
    /// </summary>
    public static string SelectLastInsertRowId()
    {
        return "SELECT last_insert_rowid();";
    }

    // In Sqlite if table has AutoIncrement then InsertOrUpdate is not supported in one call,
    // we can not simultaneously Insert without PK(being 0,0,...) and Update with PK(1,2,...), separate calls Insert, Update are required.
    // Exception is IncludeGraph, where PK being 0 is sent as NULL so that Sqlite generates it, and RETURNING gives back its value.
    /// <summary>
    /// Generates SQL query to insert data into table
    /// </summary>
    /// <param name="tableInfo"></param>
    /// <param name="operationType"></param>
    /// <param name="tableName"></param>
    public static string InsertIntoTable(TableInfo tableInfo, OperationType operationType, string? tableName = null)
    {
        tableName ??= tableInfo.InsertToTempTable ? tableInfo.TempTableName : tableInfo.TableName;

        var tempDict = tableInfo.PropertyColumnNamesDict;
        if (operationType == OperationType.Insert && tableInfo.PropertyColumnNamesDict.Any()) // Only OnInsert omit colums with Default values
        {
            tableInfo.PropertyColumnNamesDict = tableInfo.PropertyColumnNamesDict.Where(a => !tableInfo.DefaultValueProperties.Contains(a.Key)).ToDictionary(a => a.Key, a => a.Value);
        }

        List<string> columnsList = tableInfo.PropertyColumnNamesDict.Values.ToList();
        List<string> propertiesList = tableInfo.PropertyColumnNamesDict.Keys.ToList();

        bool returnsIdentity = ReturnsIdentity(tableInfo, operationType);
        bool keepIdentity = returnsIdentity || tableInfo.BulkConfig.SqlBulkCopyOptions.HasFlag(SqlBulkCopyOptions.KeepIdentity);
        var identityPropertyName = tableInfo.PropertyColumnNamesDict.SingleOrDefault(a => a.Value == tableInfo.IdentityColumnName).Key;
        if (tableInfo.HasIdentity && !keepIdentity && !tableInfo.InsertToTempTable)
        {
            columnsList = columnsList.Where(a => a != tableInfo.IdentityColumnName).ToList();
            propertiesList = propertiesList.Where(a => a != identityPropertyName).ToList();
        }

        var commaSeparatedColumns = SqlQueryBuilder.GetCommaSeparatedColumns(columnsList);
        var commaSeparatedColumnsParams = SqlQueryBuilder.GetCommaSeparatedColumns(propertiesList, "@");
        if (returnsIdentity)
        {
            commaSeparatedColumnsParams = commaSeparatedColumnsParams.Replace($"@[{identityPropertyName}]", $"NULLIF(@[{identityPropertyName}], 0)");
        }
        commaSeparatedColumnsParams = commaSeparatedColumnsParams.Replace("[", "").Replace("]", "").Replace(".", "_");

        var q = $"INSERT INTO [{tableName}] " +
                $"({commaSeparatedColumns}) " +
                $"VALUES ({commaSeparatedColumnsParams})";

        if (operationType == OperationType.InsertOrUpdate)
        {
            List<string> primaryKeys = tableInfo.PrimaryKeysPropertyColumnNameDict.Select(k => tableInfo.PropertyColumnNamesDict[k.Key]).ToList();
            var commaSeparatedPrimaryKeys = SqlQueryBuilder.GetCommaSeparatedColumns(primaryKeys);
            var updateColumnsList = columnsList.Where(a => !returnsIdentity || a != tableInfo.IdentityColumnName || primaryKeys.Contains(a)).ToList();
            var commaSeparatedColumnsEquals = SqlQueryBuilder.GetCommaSeparatedColumns(updateColumnsList, equalsTable: "", propertColumnsNamesDict: tableInfo.PropertyColumnNamesDict).Replace("]", "").Replace(" = .[", "] = @").Replace(".", "_");
            var commaANDSeparatedPrimaryKeys = SqlQueryBuilder.GetANDSeparatedColumns(primaryKeys, equalsTable: "@", propertColumnsNamesDict: tableInfo.PropertyColumnNamesDict).Replace("]", "").Replace(" = @[", "] = @").Replace(".", "_");

            q += $" ON CONFLICT({commaSeparatedPrimaryKeys}) DO UPDATE" +
                 $" SET {commaSeparatedColumnsEquals}" +
                 $" WHERE {commaANDSeparatedPrimaryKeys}";

            if (tableInfo.BulkConfig.OnConflictUpdateWhereSql != null)
            {
                q += $" AND {tableInfo.BulkConfig.OnConflictUpdateWhereSql($"[{tableName}]", "excluded")}";
            }
        }

        if (returnsIdentity)
        {
            q += $" RETURNING [{tableInfo.IdentityColumnName}]";
        }

        tableInfo.PropertyColumnNamesDict = tempDict;

        return q + ";";
    }

    internal static bool ReturnsIdentity(TableInfo tableInfo, OperationType operationType)
    {
        return operationType == OperationType.InsertOrUpdate && tableInfo.HasIdentity && tableInfo.BulkConfig.IncludeGraph;
    }

    /// <summary>
    /// Generates SQL query to update table record data
    /// </summary>
    /// <param name="tableInfo"></param>
    /// <param name="tableName"></param>
    public static string UpdateSetTable(TableInfo tableInfo, string? tableName = null)
    {
        tableName ??= tableInfo.TableName;
        List<string> columnsList = tableInfo.PropertyColumnNamesDict.Values.ToList();
        List<string> primaryKeys = tableInfo.PrimaryKeysPropertyColumnNameDict.Select(k => tableInfo.PropertyColumnNamesDict[k.Key]).ToList();
        var commaSeparatedColumns = SqlQueryBuilder.GetCommaSeparatedColumns(columnsList, equalsTable: "@", propertColumnsNamesDict: tableInfo.PropertyColumnNamesDict).Replace("]", "").Replace(" = @[", "] = @").Replace(".", "_"); ;
        var commaSeparatedPrimaryKeys = SqlQueryBuilder.GetANDSeparatedColumns(primaryKeys, equalsTable: "@", propertColumnsNamesDict: tableInfo.PropertyColumnNamesDict).Replace("]", "").Replace(" = @[", "] = @").Replace(".", "_"); ;

        var q = $"UPDATE [{tableName}] " +
                $"SET {commaSeparatedColumns} " +
                $"WHERE {commaSeparatedPrimaryKeys};";
        return q;
    }

    /// <summary>
    /// Generates SQL query to delete from table
    /// </summary>
    /// <param name="tableInfo"></param>
    /// <param name="tableName"></param>
    public static string DeleteFromTable(TableInfo tableInfo, string? tableName = null)
    {
        tableName ??= tableInfo.TableName;
        List<string> primaryKeys = tableInfo.PrimaryKeysPropertyColumnNameDict.Select(k => tableInfo.PropertyColumnNamesDict[k.Key]).ToList();
        var commaSeparatedPrimaryKeys = SqlQueryBuilder.GetANDSeparatedColumns(primaryKeys, equalsTable: "@", propertColumnsNamesDict: tableInfo.PropertyColumnNamesDict).Replace("]", "").Replace(" = @[", "] = @").Replace(".", "_");

        var q = $"DELETE FROM [{tableName}] " +
                $"WHERE {commaSeparatedPrimaryKeys};";
        return q;
    }

    /// <summary>
    /// Generates SQL query to create table copy
    /// </summary>
    /// <param name="existingTableName"></param>
    /// <param name="newTableName"></param>
    public static string CreateTableCopy(string existingTableName, string newTableName) // Used for BulkRead
    {
        var q = $"CREATE TABLE {newTableName} AS SELECT * FROM {existingTableName} WHERE 0;";
        return q;
    }

    /// <summary>
    /// Generates SQL query to drop table
    /// </summary>
    /// <param name="tableName"></param>
    public static string DropTable(string tableName)
    {
        string q = $"DROP TABLE IF EXISTS {tableName}";
        return q;
    }

    /// <inheritdoc/>
    public override DbParameter CreateParameter(string parameterName, object? parameterValue = null)
    {
        return new SqliteParameter();
    }

    /// <inheritdoc/>
    public override DbCommand CreateCommand()
    {
        return new SqliteCommand();
    }

    /// <inheritdoc/>
    public override DbType Dbtype()
    {
        throw new NotSupportedException();
    }

    /// <inheritdoc/>
    public override string RestructureForBatch(string sql, bool isDelete = false)
    {
        throw new NotSupportedException();
    }

    /// <inheritdoc/>
    public override void SetDbTypeParam(DbParameter parameter, DbType dbType)
    {
        throw new NotSupportedException();
    }
}
