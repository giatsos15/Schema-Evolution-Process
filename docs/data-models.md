# Data Models — Schema Evolution Process

> Source of truth: `only_schema_evolution_dbo/schemas/schema_diagram.mmd`
> Last reviewed: 2026-05-22

---

## Complete Entity-Relationship Diagram

```mermaid
erDiagram
    PRODUCT {
        string Product_ID PK
        string Product_Name
        string Product_Group_ID
        string Product_Group_Name
        string Product_Subgroup_ID
        string Product_Subgroup_Name
        string Product_Type_ID
        string Product_Type_Name
        dec Lead_Time_Default
        string Lead_Time_Default_UoM
        dec Service_Level_Default
        string Supplementary_Materials
        string L1
        string L2
        string L3
        date Introduction_Date
        string Active_Status
        string Base_Unit
        string Criticality
        dec Forecast_Weight
    }

    LOCATION {
        string Location_ID PK
        string Location_Parent_ID FK
        string Location_Name1
        string Location_Name2
        string Location_Type
        string Address
        string State
        string Postal_Code
        string City
        string Region
        string General_Region
        string Country
        dec Latitude
        dec Longitude
        string Echelon
        string Responsible_Person_Name_General_Region
        string Responsible_Person_Name_Region
    }

    SUPPLIER {
        string Supplier_ID PK
        string Supplier_Name1
        string Supplier_Name2
        string Supplier_Name3
        string Supplier_Name4
        string Supplier_Group_ID
        string Supplier_Group_Name
        string Supplier_ESG_Compliance
        dec Supplier_Avg_Lead_Time
        string Supplier_Avg_Lead_Time_UoM
        string Supplier_Address
        string Supplier_State
        string Supplier_Country
        string Supplier_Postal_Code
        string Contact_Details
    }

    SUPPLIER_LANE {
        string Supplier_Lane_ID PK
        string Supplier_ID FK
        string To_Location_ID FK
    }

    PRODUCT_LOCATION {
        string Product_Location_ID PK
        string Product_ID FK
        string Location_ID FK
        dec Safety_Stock
        dec Reorder_Point
        dec Holding_Cost
        string Price_Control
        dec Moving_Price
        dec Standard_Price
        dec Price_Unit
        string Currency
        dec Total_Replenishment_Lead_Time
        dec Location_Processing_Time
        string Location_Processing_Time_UoM
    }

    LANE {
        string Lane_ID PK
        string Origin_Location_ID FK
        string Destination_Location_ID FK
        dec Transportation_Time
        string Transportation_Time_UoM
        int Lane_Priority_Rank
    }

    PRODUCT_LANE {
        string Product_Lane_ID PK
        string Product_ID FK
        string Product_Group_ID FK
        string Lane_ID FK
    }

    TENDER {
        string Tender_ID PK
        string Tender_Title
        string Tender_Type
        string Tender_Type_Description
        string Selection_Process
        string Tender_Extended_Description
        dec Budget
        dec Budget_With_Option
        int Invited_Parties_Count
        string Operational_Jurisdiction
        string Geographic_Jurisdiction
        string Sector
        date Publication_Date
        date Offer_Unsealing_Date
        date Technical_Evaluation_Date
        date Decision_Documentation_Date
        date Contractor_Documentation_Evaluation_Date
        int Delay_Days_Legal_Actions
        string Product_Group_ID
        string Pre_Selected_Supplier
        string Pre_Qualified_Vendors
        string Operational_Jurisdiction_Category
    }

    PURCHASE_REQUISITION {
        string PR_ID PK
        string PR_Type
        string PR_Description
        date PR_Creation_Date
        string Business_Process
        string Procurement_Group
        string Supervision_Area
        string Purchasing_Office
        string Amendment_Flag
    }

    PURCHASE_REQUISITION_ITEM {
        string Artificial_Key PK
        string PR_Item_ID
        string PR_ID FK
        string Product_ID
        string Location_ID
        dec PR_Item_Quantity
        dec PR_Item_Value
        string Deletion_Flag
        string Unit_Of_Measure
        dec Estimated_Unit_Price
        string Currency
    }

    TENDER_PURCHASE_REQUISITION_ITEM {
        string Tender_PR_Item_ID PK
        string Tender_ID FK
        string PR_Item_ID FK
        string PR_ID FK
    }

    PURCHASE_ORDER {
        string PO_ID PK
        string Supplier_ID
        date PO_Date
        dec PO_Value
        string Currency
        string Supplier_Contract_ID FK
        string PO_Lifecycle_Status
        string PO_Release_Status
    }

    PURCHASE_ORDER_ITEM {
        string PO_Item_ID PK
        string PO_ID FK
        string Product_ID
        string Location_ID
        int PO_Item_Quantity
        dec PO_Item_Value
        string Supplier_Contract_Item_ID
        string Currency
        dec Unit_Price
        string Unit_Of_Measure
    }

    SUPPLIER_CONTRACT {
        string Supplier_Contract_ID PK
        string Supplier_ID FK
        string Product_ID FK
        string Contract_Type
        string Contract_Subtype
        string Contract_Group
        string Contract_Subgroup
        date Start_Date
        date End_Date
        date Due_Date
        int Quantity
        string Penalties_Clauses
        string SLA
        dec Contract_Cost
        string Currency
        boolean Is_Auto_Renew
        date Last_Modified
        string Payment_Terms
    }

    SUPPLIER_CONTRACT_ITEM {
        string Supplier_Contract_Item_ID PK
        string Supplier_Contract_ID FK
        string Product_ID
    }

    SUPPLIER_SHIPMENTS {
        string Shipment_ID
        string Artificial_Key PK
        string Product_ID FK
        string Origin_Location_ID FK
        string Destination_Location_ID FK
        string Supplier_ID FK
        string Supplier_Contract_ID FK
        string Supplier_Contract_Item_ID FK
        string PO_ID FK
        string PO_Item_ID FK
        dec Quantity
        date Delivery_Date
        string Shipment_Mode
        dec Supplier_Shipment_Value
        string Movement_Type
    }

    DEMAND {
        string Demand_ID
        string Location_ID
        string Product_ID
        date Demand_Date
        string Movement_Type
        dec Quantity
        dec Inventory_Consumed_Value
        string Exclude_Flag
        string Exclude_Reason
    }

    INVENTORY {
        string Product_ID
        string Location_ID
        dec Current_Stock
        string Category
        dec Inventory_Value
        date Inventory_Snapshot_Timestamp
    }

    REPLENISHMENT_SHIPMENTS {
        string ReplShipment_ID
        string Product_ID
        string Location_ID
        dec Quantity
        date Delivery_Date
        dec Inventory_Transfer_Value
        string Movement_Type
    }

    FORECAST {
        string Forecast_ID PK
        string Product_ID FK
        string Location_ID FK
        string Horizon_Type
        date Forecast_Date
        dec Forecast_Quantity
        dec Forecast_Confidence_Level
        dec Standard_Error
        string Forecast_Model_Used
        string Forecast_Run_By
        date Forecast_Run_Date
    }

    INVENTORY_OPTIMIZATION_RESULTS {
        string Inventory_Optimization_Results_ID PK
        string Product_ID FK
        string Location_ID FK
        dec Safety_Stock
        dec Reorder_Point
        dec Optimal_Order_Quantity
        dec Cycle_Stock
        dec Service_Time
        date Last_Run_Date
        dec Supplier_Lead_Time
        string Supplier_Lead_Time_UoM
        dec Service_Level
        string Notes
    }

    SUPPLY_RESPONSE_RESULTS {
        string Supply_Response_Results_ID PK
        string Product_ID FK
        string Location_ID FK
        dec Opening_Stock
        dec Consumed_Stock
        dec Closing_Stock
        dec Negative_Stock
        dec Under_Min_Stock
        dec Over_Max_Stock
        date Period
        date Last_Run_Date
        string Notes
    }

    CUSTOMER {
        string Customer_ID PK
        string Customer_Name
        string Customer_Type
        string Customer_Subtype
        string Customer_Group
        string Customer_Subgroup
        string Customer_Classification
        string Location_ID FK
    }

    PRODUCT ||--o{ PRODUCT_LOCATION : "stocked at"
    LOCATION ||--o{ PRODUCT_LOCATION : "stocks"
    PRODUCT ||--o{ PRODUCT_LANE : "routed via"
    LANE ||--o{ PRODUCT_LANE : "used by"
    LOCATION ||--o{ LANE : "origin"
    LOCATION ||--o{ LANE : "destination"
    SUPPLIER ||--o{ SUPPLIER_LANE : "delivers via"
    LOCATION ||--o{ SUPPLIER_LANE : "receives at"
    SUPPLIER ||--o{ SUPPLIER_CONTRACT : "holds"
    PRODUCT ||--o{ SUPPLIER_CONTRACT : "covered by"
    SUPPLIER_CONTRACT ||--o{ SUPPLIER_CONTRACT_ITEM : "contains"
    SUPPLIER_CONTRACT ||--o{ PURCHASE_ORDER : "governs"
    PURCHASE_ORDER ||--o{ PURCHASE_ORDER_ITEM : "contains"
    PURCHASE_REQUISITION ||--o{ PURCHASE_REQUISITION_ITEM : "contains"
    TENDER ||--o{ TENDER_PURCHASE_REQUISITION_ITEM : "linked to"
    PURCHASE_REQUISITION_ITEM ||--o{ TENDER_PURCHASE_REQUISITION_ITEM : "linked to"
    SUPPLIER ||--o{ SUPPLIER_SHIPMENTS : "ships"
    PRODUCT ||--o{ SUPPLIER_SHIPMENTS : "shipped as"
    LOCATION ||--o{ SUPPLIER_SHIPMENTS : "origin"
    LOCATION ||--o{ SUPPLIER_SHIPMENTS : "destination"
    PRODUCT ||--o{ DEMAND : "demanded as"
    LOCATION ||--o{ DEMAND : "demanded at"
    PRODUCT ||--o{ INVENTORY : "inventoried as"
    LOCATION ||--o{ INVENTORY : "inventoried at"
    PRODUCT ||--o{ REPLENISHMENT_SHIPMENTS : "replenished as"
    LOCATION ||--o{ REPLENISHMENT_SHIPMENTS : "replenished at"
    PRODUCT ||--o{ FORECAST : "forecasted for"
    LOCATION ||--o{ FORECAST : "forecasted at"
    PRODUCT ||--o{ INVENTORY_OPTIMIZATION_RESULTS : "optimized for"
    LOCATION ||--o{ INVENTORY_OPTIMIZATION_RESULTS : "optimized at"
    PRODUCT ||--o{ SUPPLY_RESPONSE_RESULTS : "analyzed for"
    LOCATION ||--o{ SUPPLY_RESPONSE_RESULTS : "analyzed at"
    LOCATION ||--o{ CUSTOMER : "located at"
    LOCATION ||--o{ LOCATION : "parent of"
```

---

## Table Reference

### Master Data

#### `PRODUCT`
Core product catalogue. Includes hierarchy (Group → Subgroup → Type), lead times, service level defaults, active status, and ML-relevant fields (`Forecast_Weight`, `Criticality`). The `L1`/`L2`/`L3` fields capture custom hierarchy labels.

#### `LOCATION`
Network node representing warehouses, depots, stores, or distribution centres. Self-referencing `Location_Parent_ID` builds the full location hierarchy. Includes geographic coordinates, echelon level, and responsible persons per region.

#### `SUPPLIER`
Supplier master with ESG compliance flag, average lead time, address data, and contact information across four name fields.

#### `PRODUCT_LOCATION`
Junction table between `PRODUCT` and `LOCATION`. Stores all inventory policy parameters at the product-location level: safety stock, reorder point, holding cost, pricing controls, and replenishment lead times.

#### `SUPPLIER_LANE`
Links a supplier to the locations they can deliver to.

#### `LANE`
Defines a transport route between an origin and destination location, with transportation time, unit, and a priority rank among competing lanes.

#### `PRODUCT_LANE`
Associates products (and their product groups) with available lanes — used for routing logic.

---

### Procurement

#### `TENDER`
Full tender lifecycle record. Covers budget (with option), timeline milestones (publication → evaluation → decision), jurisdiction, sector, and pre-qualified vendor lists.

#### `PURCHASE_REQUISITION`
Internal demand request header — tracks procurement group, business process, supervision area, and amendment flags.

#### `PURCHASE_REQUISITION_ITEM`
Line-item detail of a purchase requisition: product, location, quantity, value, deletion flags, and estimated unit price. Uses an `Artificial_Key` as the stable PK.

#### `TENDER_PURCHASE_REQUISITION_ITEM`
Bridge entity linking a tender to specific purchase requisition items, capturing the many-to-many relationship between tenders and PR items.

#### `PURCHASE_ORDER`
Formal order issued to a supplier, governed by a `SUPPLIER_CONTRACT`, with full lifecycle and release status tracking.

#### `PURCHASE_ORDER_ITEM`
Line item within a purchase order: product, location, quantity, price, and link back to the governing contract item.

---

### Contracts

#### `SUPPLIER_CONTRACT`
Complete contract terms including type hierarchy (Type → Subtype → Group → Subgroup), dates, quantities, penalties, SLA, cost, currency, auto-renewal flag, and payment terms.

#### `SUPPLIER_CONTRACT_ITEM`
Product-level line items within a supplier contract, linking the contract to specific products.

---

### Transactional

#### `DEMAND`
Historical demand movements per product-location pair. Includes movement type and exclusion flags (`Exclude_Flag`, `Exclude_Reason`) used by the forecasting module to filter noisy data.

#### `INVENTORY`
Point-in-time inventory snapshots per product-location. Records current stock level, stock value, and category. `Inventory_Snapshot_Timestamp` marks the exact capture time.

#### `REPLENISHMENT_SHIPMENTS`
Inbound replenishment movements to locations, including quantity, delivery date, and inventory transfer value. Used as ground truth for supply planning.

#### `SUPPLIER_SHIPMENTS`
Detailed shipment records from supplier to destination. Linked back to purchase orders and supplier contracts. Uses an `Artificial_Key` as the stable PK alongside a natural `Shipment_ID`.

---

### Planning & Analytics

#### `FORECAST`
ML-generated demand forecasts per product-location-date. Stores confidence levels, standard error, the model used, the operator who ran the forecast, and the run timestamp.

#### `INVENTORY_OPTIMIZATION_RESULTS`
Output of inventory optimisation models: recommended safety stock, reorder point, EOQ (Economic Order Quantity), cycle stock, and service level targets. Includes supplier lead time used in the model run.

#### `SUPPLY_RESPONSE_RESULTS`
Supply simulation outputs per product-location-period: tracks opening/closing stock, consumed stock, and stock violations (negative stock, under-min, over-max). Used to audit supply plan feasibility.

#### `CUSTOMER`
Customer master linked to a location, with a four-level classification hierarchy (Type → Subtype → Group → Subgroup).

---

## Schema Governance Notes

- **Schema-as-code:** All structural changes start in the `.mmd` file — never directly in the database.
- **Backward compatibility:** `alter_columns.py` adds new columns as nullable ghost columns, preserving all existing data.
- **Audit trail:** Every schema change produces a `Differences_*.csv` and `Validation_Report_*.csv`, archived in Azure Blob Storage under `schemas/dbo/`.
- **No-data-before-validation rule:** The `ShortCircuitOperator` in Airflow prevents data loads from proceeding if schema validation detects incompatible changes.
- **First-run bootstrap:** If no baseline exists in Azure Blob, `run_the_two_schemas.py` treats the current Mermaid file as the initial state.
