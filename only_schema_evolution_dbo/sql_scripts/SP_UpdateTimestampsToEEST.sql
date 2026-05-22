/****** Object:  StoredProcedure [dbo].[sp_UpdateTimestampsToEEST]    Script Date: 25/11/2025 5:49:47 μμ ******/
DROP PROCEDURE [dbo].[sp_UpdateTimestampsToEEST]
GO

/****** Object:  StoredProcedure [dbo].[sp_UpdateTimestampsToEEST]    Script Date: 25/11/2025 5:49:47 μμ ******/
SET ANSI_NULLS ON
GO

SET QUOTED_IDENTIFIER ON
GO

CREATE PROCEDURE [dbo].[sp_UpdateTimestampsToEEST]
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @columns TABLE (Name NVARCHAR(100));
    INSERT INTO @columns VALUES ('InsertedAt'), ('LoadDate'), ('UpdatedAt');

    DECLARE @UpdateSql NVARCHAR(MAX) = '';

    DECLARE update_cur CURSOR FOR
    SELECT 
        t.name AS TableName, 
        c.name AS ColumnName
    FROM sys.columns c
    JOIN sys.tables t ON c.object_id = t.object_id
    JOIN sys.schemas s ON t.schema_id = s.schema_id
    JOIN @columns col ON col.Name COLLATE Greek_100_CI_AS = c.name COLLATE Greek_100_CI_AS
    WHERE s.name = 'raw';  -- filter to raw schema

    OPEN update_cur;

    DECLARE @table NVARCHAR(256), @column NVARCHAR(256);
    FETCH NEXT FROM update_cur INTO @table, @column;

    WHILE @@FETCH_STATUS = 0
    BEGIN
        SET @UpdateSql += '
        PRINT ''Updating [raw].[' + @table + '].[' + @column + '] to EEST'';
        UPDATE [raw].[' + @table + ']
        SET [' + @column + '] = 
            CAST([' + @column + '] AS DATETIMEOFFSET) 
            AT TIME ZONE ''UTC'' 
            AT TIME ZONE ''E. Europe Standard Time''
        WHERE [' + @column + '] IS NOT NULL;
        '

        FETCH NEXT FROM update_cur INTO @table, @column;
    END

    CLOSE update_cur;
    DEALLOCATE update_cur;

    DECLARE default_cur CURSOR FOR
    SELECT 
        t.name AS TableName, 
        c.name AS ColumnName
    FROM sys.columns c
    JOIN sys.tables t ON c.object_id = t.object_id
    JOIN sys.schemas s ON t.schema_id = s.schema_id
    JOIN @columns col ON col.Name COLLATE Greek_100_CI_AS = c.name COLLATE Greek_100_CI_AS
    WHERE s.name = 'raw'
    AND NOT EXISTS (
        SELECT 1 FROM sys.default_constraints d
        WHERE d.parent_object_id = c.object_id AND d.parent_column_id = c.column_id
    );

    OPEN default_cur;
    FETCH NEXT FROM default_cur INTO @table, @column;

    WHILE @@FETCH_STATUS = 0
    BEGIN
        DECLARE @constraintName NVARCHAR(200) = 'DF_raw_' + @table + '_' + @column;

        SET @UpdateSql += '
        PRINT ''Adding DEFAULT for [raw].[' + @table + '].[' + @column + ']'';
        ALTER TABLE [raw].[' + @table + '] ADD CONSTRAINT [' + @constraintName + '] 
        DEFAULT (CAST(SYSDATETIMEOFFSET() AT TIME ZONE ''UTC'' AT TIME ZONE ''E. Europe Standard Time'' AS DATETIME)) FOR [' + @column + '];
        '

        FETCH NEXT FROM default_cur INTO @table, @column;
    END

    CLOSE default_cur;
    DEALLOCATE default_cur;

    EXEC sp_executesql @UpdateSql;
END
GO


