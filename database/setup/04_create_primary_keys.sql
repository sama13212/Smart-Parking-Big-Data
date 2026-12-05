USE SmartParkingDB;
GO

-- Add identity columns required by the two audit tables
IF COL_LENGTH('dbo.data_quality_warnings', 'warning_id') IS NULL
    ALTER TABLE dbo.data_quality_warnings
    ADD warning_id INT IDENTITY(1,1) NOT NULL;
GO

IF COL_LENGTH('dbo.invalid_records', 'record_id') IS NULL
    ALTER TABLE dbo.invalid_records
    ADD record_id INT IDENTITY(1,1) NOT NULL;
GO

-- Event tables
IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE name = 'PK_parking_events_raw')
    ALTER TABLE dbo.parking_events_raw
    ADD CONSTRAINT PK_parking_events_raw PRIMARY KEY (event_id);
GO

IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE name = 'PK_parking_events_validated')
    ALTER TABLE dbo.parking_events_validated
    ADD CONSTRAINT PK_parking_events_validated PRIMARY KEY (event_id);
GO

-- Dimension tables
IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE name = 'PK_dim_zone')
    ALTER TABLE dbo.dim_zone
    ADD CONSTRAINT PK_dim_zone PRIMARY KEY (parking_lot_section);
GO

IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE name = 'PK_dim_vehicle_type')
    ALTER TABLE dbo.dim_vehicle_type
    ADD CONSTRAINT PK_dim_vehicle_type PRIMARY KEY (vehicle_type);
GO

IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE name = 'PK_dim_traffic_level')
    ALTER TABLE dbo.dim_traffic_level
    ADD CONSTRAINT PK_dim_traffic_level PRIMARY KEY (nearby_traffic_level);
GO

-- Analytical tables
IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE name = 'PK_zone_occupancy')
    ALTER TABLE dbo.zone_occupancy
    ADD CONSTRAINT PK_zone_occupancy PRIMARY KEY (parking_lot_section);
GO

IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE name = 'PK_duration_analysis')
    ALTER TABLE dbo.duration_analysis
    ADD CONSTRAINT PK_duration_analysis PRIMARY KEY (parking_lot_section);
GO

IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE name = 'PK_sensor_analysis')
    ALTER TABLE dbo.sensor_analysis
    ADD CONSTRAINT PK_sensor_analysis PRIMARY KEY (parking_lot_section);
GO

IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE name = 'PK_zone_correlation')
    ALTER TABLE dbo.zone_correlation
    ADD CONSTRAINT PK_zone_correlation PRIMARY KEY (parking_lot_section);
GO

IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE name = 'PK_traffic_proximity_by_zone')
    ALTER TABLE dbo.traffic_proximity_by_zone
    ADD CONSTRAINT PK_traffic_proximity_by_zone
    PRIMARY KEY (parking_lot_section, nearby_traffic_level);
GO

IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE name = 'PK_vehicle_distribution')
    ALTER TABLE dbo.vehicle_distribution
    ADD CONSTRAINT PK_vehicle_distribution PRIMARY KEY (vehicle_type);
GO

IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE name = 'PK_traffic_distribution')
    ALTER TABLE dbo.traffic_distribution
    ADD CONSTRAINT PK_traffic_distribution PRIMARY KEY (nearby_traffic_level);
GO

-- Audit tables
IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE name = 'PK_data_quality_warnings')
    ALTER TABLE dbo.data_quality_warnings
    ADD CONSTRAINT PK_data_quality_warnings PRIMARY KEY (warning_id);
GO

IF NOT EXISTS (SELECT 1 FROM sys.key_constraints WHERE name = 'PK_invalid_records')
    ALTER TABLE dbo.invalid_records
    ADD CONSTRAINT PK_invalid_records PRIMARY KEY (record_id);
GO

PRINT 'Primary keys created successfully.';
