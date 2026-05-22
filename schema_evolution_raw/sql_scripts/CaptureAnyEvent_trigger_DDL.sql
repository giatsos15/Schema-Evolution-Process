CREATE TRIGGER LogSchemaChange
ON DATABASE
FOR DDL_DATABASE_LEVEL_EVENTS
AS
BEGIN
    INSERT INTO dbo.DbAuditLog (UserName, ChangeDate, ChangedObject, ChangeType, ExecutedQuery)
    SELECT
        ORIGINAL_LOGIN(),
        GETDATE(),
        EVENTDATA().value('(/EVENT_INSTANCE/ObjectName)[1]', 'NVARCHAR(256)'),
        EVENTDATA().value('(/EVENT_INSTANCE/EventType)[1]', 'NVARCHAR(100)'),
        EVENTDATA().value('(/EVENT_INSTANCE/TSQLCommand/CommandText)[1]', 'NVARCHAR(MAX)')
END;