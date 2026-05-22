CREATE TABLE Schema_History (
    RecordID NVARCHAR(256) NOT NULL,
    TableName NVARCHAR(128) NOT NULL,
    VersionTS DATETIME2 NOT NULL,
    Data NVARCHAR(MAX) NOT NULL,
    IsCurrent BIT NOT NULL,
    SchemaVersion INT NOT NULL,
    PRIMARY KEY (TableName, RecordID, VersionTS)
);
CREATE INDEX idx_SchemaHistory_TableName_Current 
    ON Schema_History (TableName, IsCurrent);
