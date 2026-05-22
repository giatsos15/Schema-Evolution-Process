CREATE PROCEDURE dbo.usp_UpdateProductLocationSafetyStock
AS
BEGIN
    SET NOCOUNT ON;

    UPDATE pl
    SET pl.Safety_Stock = ior.Safety_Stock
    FROM dbo.Product_Location pl
    INNER JOIN dbo.Inventory_Optimization_Results ior
        ON pl.Product_ID = ior.Product_ID
        AND pl.Location_ID = ior.Location_ID;
END;
GO