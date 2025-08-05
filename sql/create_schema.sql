-- Azure Synapse Analytics Data Warehouse Schema
-- Enterprise data warehouse with dimensional modeling

-- Create schemas
CREATE SCHEMA staging;
CREATE SCHEMA dwh;
CREATE SCHEMA mart;

-- Create staging tables
CREATE TABLE staging.customer_raw (
    customer_id NVARCHAR(50),
    first_name NVARCHAR(100),
    last_name NVARCHAR(100),
    email NVARCHAR(255),
    phone NVARCHAR(20),
    address NVARCHAR(500),
    city NVARCHAR(100),
    state NVARCHAR(50),
    country NVARCHAR(50),
    postal_code NVARCHAR(20),
    created_date DATETIME2,
    modified_date DATETIME2,
    source_system NVARCHAR(50),
    load_date DATETIME2 DEFAULT GETDATE()
)
WITH (
    DISTRIBUTION = ROUND_ROBIN,
    CLUSTERED COLUMNSTORE INDEX
);

-- Create dimension tables
CREATE TABLE dwh.DimCustomer (
    CustomerKey INT IDENTITY(1,1) NOT NULL,
    CustomerID NVARCHAR(50) NOT NULL,
    FirstName NVARCHAR(100),
    LastName NVARCHAR(100),
    FullName AS (FirstName + ' ' + LastName),
    Email NVARCHAR(255),
    Phone NVARCHAR(20),
    AddressLine1 NVARCHAR(255),
    City NVARCHAR(100),
    StateProvince NVARCHAR(50),
    Country NVARCHAR(50),
    PostalCode NVARCHAR(20),
    CustomerSegment NVARCHAR(50),
    CustomerStatus NVARCHAR(20),
    EffectiveDate DATETIME2 NOT NULL,
    ExpiryDate DATETIME2 NOT NULL,
    IsCurrent BIT NOT NULL DEFAULT 1,
    CreatedDate DATETIME2 DEFAULT GETDATE(),
    ModifiedDate DATETIME2 DEFAULT GETDATE(),
    CONSTRAINT PK_DimCustomer PRIMARY KEY (CustomerKey)
)
WITH (
    DISTRIBUTION = REPLICATE,
    CLUSTERED COLUMNSTORE INDEX
);

CREATE TABLE dwh.DimProduct (
    ProductKey INT IDENTITY(1,1) NOT NULL,
    ProductID NVARCHAR(50) NOT NULL,
    ProductName NVARCHAR(255) NOT NULL,
    ProductDescription NVARCHAR(1000),
    Category NVARCHAR(100),
    SubCategory NVARCHAR(100),
    Brand NVARCHAR(100),
    UnitPrice DECIMAL(18,2),
    StandardCost DECIMAL(18,2),
    ProductStatus NVARCHAR(20),
    EffectiveDate DATETIME2 NOT NULL,
    ExpiryDate DATETIME2 NOT NULL,
    IsCurrent BIT NOT NULL DEFAULT 1,
    CreatedDate DATETIME2 DEFAULT GETDATE(),
    ModifiedDate DATETIME2 DEFAULT GETDATE(),
    CONSTRAINT PK_DimProduct PRIMARY KEY (ProductKey)
)
WITH (
    DISTRIBUTION = REPLICATE,
    CLUSTERED COLUMNSTORE INDEX
);

CREATE TABLE dwh.DimDate (
    DateKey INT NOT NULL,
    Date DATETIME2 NOT NULL,
    DayOfWeek INT,
    DayName NVARCHAR(10),
    DayOfMonth INT,
    DayOfYear INT,
    WeekOfYear INT,
    MonthName NVARCHAR(10),
    MonthOfYear INT,
    Quarter INT,
    QuarterName NVARCHAR(10),
    Year INT,
    IsWeekend BIT,
    IsHoliday BIT,
    FiscalYear INT,
    FiscalQuarter INT,
    CONSTRAINT PK_DimDate PRIMARY KEY (DateKey)
)
WITH (
    DISTRIBUTION = REPLICATE,
    CLUSTERED COLUMNSTORE INDEX
);

-- Create fact tables
CREATE TABLE dwh.FactSales (
    SalesKey BIGINT IDENTITY(1,1) NOT NULL,
    OrderID NVARCHAR(50) NOT NULL,
    OrderLineID NVARCHAR(50) NOT NULL,
    CustomerKey INT NOT NULL,
    ProductKey INT NOT NULL,
    OrderDateKey INT NOT NULL,
    ShipDateKey INT,
    Quantity INT NOT NULL,
    UnitPrice DECIMAL(18,2) NOT NULL,
    Discount DECIMAL(18,2) DEFAULT 0,
    TaxAmount DECIMAL(18,2) DEFAULT 0,
    LineTotal AS (Quantity * UnitPrice * (1 - Discount) + TaxAmount),
    OrderPriority NVARCHAR(20),
    ShipMode NVARCHAR(50),
    CreatedDate DATETIME2 DEFAULT GETDATE(),
    ModifiedDate DATETIME2 DEFAULT GETDATE(),
    CONSTRAINT PK_FactSales PRIMARY KEY (SalesKey),
    CONSTRAINT FK_FactSales_Customer FOREIGN KEY (CustomerKey) REFERENCES dwh.DimCustomer(CustomerKey),
    CONSTRAINT FK_FactSales_Product FOREIGN KEY (ProductKey) REFERENCES dwh.DimProduct(ProductKey),
    CONSTRAINT FK_FactSales_OrderDate FOREIGN KEY (OrderDateKey) REFERENCES dwh.DimDate(DateKey)
)
WITH (
    DISTRIBUTION = HASH(CustomerKey),
    CLUSTERED COLUMNSTORE INDEX,
    PARTITION (OrderDateKey RANGE RIGHT FOR VALUES (20200101, 20210101, 20220101, 20230101, 20240101, 20250101))
);

-- Create indexes for performance
CREATE NONCLUSTERED INDEX IX_DimCustomer_CustomerID ON dwh.DimCustomer (CustomerID);
CREATE NONCLUSTERED INDEX IX_DimProduct_ProductID ON dwh.DimProduct (ProductID);
CREATE NONCLUSTERED INDEX IX_FactSales_OrderDate ON dwh.FactSales (OrderDateKey);
CREATE NONCLUSTERED INDEX IX_FactSales_Customer ON dwh.FactSales (CustomerKey);
CREATE NONCLUSTERED INDEX IX_FactSales_Product ON dwh.FactSales (ProductKey);

-- Create views for reporting
CREATE VIEW mart.SalesAnalysis AS
SELECT 
    d.Year,
    d.Quarter,
    d.MonthName,
    c.CustomerSegment,
    p.Category,
    p.SubCategory,
    SUM(f.Quantity) AS TotalQuantity,
    SUM(f.LineTotal) AS TotalSales,
    AVG(f.UnitPrice) AS AvgUnitPrice,
    COUNT(DISTINCT f.OrderID) AS OrderCount,
    COUNT(DISTINCT f.CustomerKey) AS CustomerCount
FROM dwh.FactSales f
INNER JOIN dwh.DimCustomer c ON f.CustomerKey = c.CustomerKey
INNER JOIN dwh.DimProduct p ON f.ProductKey = p.ProductKey
INNER JOIN dwh.DimDate d ON f.OrderDateKey = d.DateKey
WHERE c.IsCurrent = 1 AND p.IsCurrent = 1
GROUP BY 
    d.Year, d.Quarter, d.MonthName,
    c.CustomerSegment, p.Category, p.SubCategory;

-- Create stored procedures for ETL
CREATE PROCEDURE dwh.LoadDimCustomer
AS
BEGIN
    -- SCD Type 2 implementation for customer dimension
    
    -- Insert new customers
    INSERT INTO dwh.DimCustomer (
        CustomerID, FirstName, LastName, Email, Phone,
        AddressLine1, City, StateProvince, Country, PostalCode,
        CustomerSegment, CustomerStatus, EffectiveDate, ExpiryDate, IsCurrent
    )
    SELECT 
        s.customer_id,
        s.first_name,
        s.last_name,
        s.email,
        s.phone,
        s.address,
        s.city,
        s.state,
        s.country,
        s.postal_code,
        CASE 
            WHEN s.customer_id LIKE 'PREM%' THEN 'Premium'
            WHEN s.customer_id LIKE 'STD%' THEN 'Standard'
            ELSE 'Basic'
        END,
        'Active',
        GETDATE(),
        '9999-12-31',
        1
    FROM staging.customer_raw s
    LEFT JOIN dwh.DimCustomer d ON s.customer_id = d.CustomerID AND d.IsCurrent = 1
    WHERE d.CustomerID IS NULL;
    
    -- Handle changed records (SCD Type 2)
    -- First, expire current records
    UPDATE dwh.DimCustomer
    SET ExpiryDate = GETDATE(), IsCurrent = 0, ModifiedDate = GETDATE()
    FROM dwh.DimCustomer d
    INNER JOIN staging.customer_raw s ON d.CustomerID = s.customer_id
    WHERE d.IsCurrent = 1
    AND (
        d.FirstName != s.first_name OR
        d.LastName != s.last_name OR
        d.Email != s.email OR
        d.Phone != s.phone OR
        d.AddressLine1 != s.address
    );
    
    -- Insert new versions
    INSERT INTO dwh.DimCustomer (
        CustomerID, FirstName, LastName, Email, Phone,
        AddressLine1, City, StateProvince, Country, PostalCode,
        CustomerSegment, CustomerStatus, EffectiveDate, ExpiryDate, IsCurrent
    )
    SELECT 
        s.customer_id,
        s.first_name,
        s.last_name,
        s.email,
        s.phone,
        s.address,
        s.city,
        s.state,
        s.country,
        s.postal_code,
        CASE 
            WHEN s.customer_id LIKE 'PREM%' THEN 'Premium'
            WHEN s.customer_id LIKE 'STD%' THEN 'Standard'
            ELSE 'Basic'
        END,
        'Active',
        GETDATE(),
        '9999-12-31',
        1
    FROM staging.customer_raw s
    INNER JOIN dwh.DimCustomer d ON s.customer_id = d.CustomerID
    WHERE d.IsCurrent = 0 AND d.ExpiryDate = CAST(GETDATE() AS DATE)
    AND (
        d.FirstName != s.first_name OR
        d.LastName != s.last_name OR
        d.Email != s.email OR
        d.Phone != s.phone OR
        d.AddressLine1 != s.address
    );
END;