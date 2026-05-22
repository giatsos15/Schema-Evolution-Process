WITH ParentTokens AS (
    SELECT
        l.Location_ID,
        s.value AS Parent_ID,
        ROW_NUMBER() OVER (PARTITION BY l.Location_ID ORDER BY (SELECT NULL)) AS Parent_Order
    FROM dbo.Location AS l
    CROSS APPLY STRING_SPLIT(l.Location_Parent_ID, '.') AS s
    WHERE l.Location_Parent_ID IS NOT NULL
      AND l.Location_Parent_ID <> ''
),

AllCandidateParents AS (
    SELECT
        pl.Product_Location_ID,
        pl.Product_ID,
        pl.Location_ID,
        pt.Parent_ID,
        pt.Parent_Order,
        ln.Lane_Priority_Rank,
        CASE WHEN ln.Lane_Priority_Rank = 'YES' THEN 1 ELSE 2 END AS Priority_Score
    FROM dbo.Product_Location AS pl
    JOIN ParentTokens AS pt ON pt.Location_ID = pl.Location_ID
    JOIN dbo.Lane AS ln ON ln.Origin_Location_ID = pt.Parent_ID
                       AND ln.Destination_Location_ID = pl.Location_ID
    WHERE ln.Lane_Priority_Rank IN ('YES','NO')
),

SelectedParents AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY Product_Location_ID
            ORDER BY Priority_Score, Parent_Order
        ) AS rn
    FROM AllCandidateParents
)

-- First, show ALL potential parents before selection
SELECT 'ALL_POTENTIAL_PARENTS' as Result_Type,
    acp.Product_Location_ID,
    acp.Product_ID,
    acp.Location_ID,
    l.Location_Parent_ID AS All_Parents_Dotted,
    acp.Parent_ID,
    acp.Parent_Order,
    acp.Lane_Priority_Rank,
    acp.Priority_Score
FROM AllCandidateParents acp
JOIN dbo.Location l ON l.Location_ID = acp.Location_ID

UNION ALL

-- Then show the final selected parents
SELECT 'FINAL_SELECTED' as Result_Type,
    pl.Product_Location_ID,
    pl.Product_ID,
    pl.Location_ID,
    l.Location_Parent_ID AS All_Parents_Dotted,
    sp.Parent_ID,
    sp.Parent_Order,
    sp.Lane_Priority_Rank,
    sp.Priority_Score
FROM dbo.Product_Location pl
LEFT JOIN dbo.Location l ON l.Location_ID = pl.Location_ID
LEFT JOIN SelectedParents sp ON sp.Product_Location_ID = pl.Product_Location_ID AND sp.rn = 1

ORDER BY Product_Location_ID, Result_Type DESC;