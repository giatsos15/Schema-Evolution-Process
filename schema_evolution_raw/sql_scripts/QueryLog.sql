CREATE TABLE DbAuditLog (
    AuditID INT PRIMARY KEY IDENTITY(1,1),  
    UserName NVARCHAR(255),                 
    ChangeDate DATETIME NOT NULL,           
    ChangedObject NVARCHAR(256),            
    ChangeType NVARCHAR(100),               
    ExecutedQuery NVARCHAR(MAX),            
    Notes TEXT                              
);