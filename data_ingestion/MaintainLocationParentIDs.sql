-- =============================================
-- Description:  Automated Location Parent ID Maintenance
-- Version:      1.1
-- =============================================

-- Drop procedure if exists (for clean deployment)
IF OBJECT_ID('dbo.usp_MaintainLocationParentIDs', 'P') IS NOT NULL
    DROP PROCEDURE dbo.usp_MaintainLocationParentIDs;
GO

CREATE PROCEDURE dbo.usp_MaintainLocationParentIDs
    @DebugMode BIT = 0,  -- Set to 1 for detailed logging
    @ForceRefresh BIT = 0  -- Set to 1 to force full refresh
AS
BEGIN
    SET NOCOUNT ON;
    
    DECLARE @StartTime DATETIME = GETDATE();
    DECLARE @RowsAffected INT = 0;
    DECLARE @ErrorMessage NVARCHAR(4000);
    DECLARE @ErrorSeverity INT;
    DECLARE @ErrorState INT;

    BEGIN TRY
        -- Step 1: Ensure Location_Parent_ID column exists
        IF NOT EXISTS (
            SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS 
            WHERE TABLE_NAME = 'LOCATION' 
            AND COLUMN_NAME = 'Location_Parent_ID'
        )
        BEGIN
            ALTER TABLE dbo.LOCATION ADD Location_Parent_ID NVARCHAR(500) NULL;
        END

        -- Step 2: Update Location_Parent_ID based on lane relationships
        UPDATE loc
        SET Location_Parent_ID = parent.ParentIDs
        FROM dbo.LOCATION loc
        INNER JOIN (
            SELECT 
                Destination_Location_ID,
                STRING_AGG(CAST(Origin_Location_ID AS NVARCHAR(10)), '.') WITHIN GROUP (ORDER BY Origin_Location_ID) AS ParentIDs
            FROM dbo.LANE
            WHERE Origin_Location_ID IS NOT NULL 
                AND Destination_Location_ID IS NOT NULL
                AND Origin_Location_ID != Destination_Location_ID  -- Avoid circular references
            GROUP BY Destination_Location_ID
        ) parent ON loc.Location_ID = parent.Destination_Location_ID
        WHERE parent.ParentIDs IS NOT NULL
            AND (
                @ForceRefresh = 1 
                OR loc.Location_Parent_ID IS NULL 
                OR loc.Location_Parent_ID != parent.ParentIDs
            );

        SET @RowsAffected = @@ROWCOUNT;

        -- Step 3: Clear parent IDs for locations that no longer have lanes
        UPDATE loc
        SET Location_Parent_ID = NULL
        FROM dbo.LOCATION loc
        WHERE Location_Parent_ID IS NOT NULL
            AND NOT EXISTS (
                SELECT 1 
                FROM dbo.LANE l 
                WHERE l.Destination_Location_ID = loc.Location_ID
                    AND l.Origin_Location_ID IS NOT NULL
            );

        SET @RowsAffected = @RowsAffected + @@ROWCOUNT;

    END TRY
    BEGIN CATCH
        SELECT 
            @ErrorMessage = ERROR_MESSAGE(),
            @ErrorSeverity = ERROR_SEVERITY(),
            @ErrorState = ERROR_STATE();

        -- Re-raise the error
        RAISERROR (@ErrorMessage, @ErrorSeverity, @ErrorState);
    END CATCH
END;
GO

-- =============================================
-- Create trigger to automatically maintain Location_Parent_ID
-- =============================================
IF OBJECT_ID('dbo.trg_LANE_AfterChange', 'TR') IS NOT NULL
    DROP TRIGGER dbo.trg_LANE_AfterChange;
GO

CREATE TRIGGER dbo.trg_LANE_AfterChange
ON dbo.LANE
AFTER INSERT, UPDATE, DELETE
AS
BEGIN
    SET NOCOUNT ON;
    
    -- Only run maintenance if there are actual changes to location relationships
    IF EXISTS (
        SELECT 1 FROM inserted WHERE Origin_Location_ID IS NOT NULL AND Destination_Location_ID IS NOT NULL
        UNION
        SELECT 1 FROM deleted WHERE Origin_Location_ID IS NOT NULL AND Destination_Location_ID IS NOT NULL
    )
    BEGIN
        -- Use minimal logging for trigger execution
        EXEC dbo.usp_MaintainLocationParentIDs @DebugMode = 0, @ForceRefresh = 0;
    END
END;
GO

-- =============================================
-- Grant execute permissions
-- =============================================
GRANT EXECUTE ON dbo.usp_MaintainLocationParentIDs TO PUBLIC;
GO