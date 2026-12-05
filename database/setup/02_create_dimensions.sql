USE SmartParkingDB;
GO

-- 1. Zone Dimension
IF OBJECT_ID('dbo.dim_zone', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.dim_zone (
        parking_lot_section NVARCHAR(50) NOT NULL
    );
END;
GO

IF NOT EXISTS (SELECT 1 FROM dbo.dim_zone WHERE parking_lot_section = 'Zone A')
    INSERT INTO dbo.dim_zone VALUES ('Zone A');

IF NOT EXISTS (SELECT 1 FROM dbo.dim_zone WHERE parking_lot_section = 'Zone B')
    INSERT INTO dbo.dim_zone VALUES ('Zone B');

IF NOT EXISTS (SELECT 1 FROM dbo.dim_zone WHERE parking_lot_section = 'Zone C')
    INSERT INTO dbo.dim_zone VALUES ('Zone C');

IF NOT EXISTS (SELECT 1 FROM dbo.dim_zone WHERE parking_lot_section = 'Zone D')
    INSERT INTO dbo.dim_zone VALUES ('Zone D');
GO

-- 2. Vehicle Type Dimension
IF OBJECT_ID('dbo.dim_vehicle_type', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.dim_vehicle_type (
        vehicle_type NVARCHAR(50) NOT NULL
    );
END;
GO

IF NOT EXISTS (SELECT 1 FROM dbo.dim_vehicle_type WHERE vehicle_type = 'Car')
    INSERT INTO dbo.dim_vehicle_type VALUES ('Car');

IF NOT EXISTS (SELECT 1 FROM dbo.dim_vehicle_type WHERE vehicle_type = 'Electric Vehicle')
    INSERT INTO dbo.dim_vehicle_type VALUES ('Electric Vehicle');

IF NOT EXISTS (SELECT 1 FROM dbo.dim_vehicle_type WHERE vehicle_type = 'Motorcycle')
    INSERT INTO dbo.dim_vehicle_type VALUES ('Motorcycle');
GO

-- 3. Traffic Level Dimension
IF OBJECT_ID('dbo.dim_traffic_level', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.dim_traffic_level (
        nearby_traffic_level NVARCHAR(50) NOT NULL
    );
END;
GO

IF NOT EXISTS (SELECT 1 FROM dbo.dim_traffic_level WHERE nearby_traffic_level = 'High')
    INSERT INTO dbo.dim_traffic_level VALUES ('High');

IF NOT EXISTS (SELECT 1 FROM dbo.dim_traffic_level WHERE nearby_traffic_level = 'Low')
    INSERT INTO dbo.dim_traffic_level VALUES ('Low');

IF NOT EXISTS (SELECT 1 FROM dbo.dim_traffic_level WHERE nearby_traffic_level = 'Medium')
    INSERT INTO dbo.dim_traffic_level VALUES ('Medium');
GO

PRINT 'Dimension tables created and populated successfully.';
