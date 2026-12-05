USE SmartParkingDB;
GO

-- Traffic level columns
ALTER TABLE dbo.parking_events_raw
ALTER COLUMN nearby_traffic_level NVARCHAR(50) NOT NULL;
GO

ALTER TABLE dbo.parking_events_validated
ALTER COLUMN nearby_traffic_level NVARCHAR(50) NOT NULL;
GO

ALTER TABLE dbo.traffic_distribution
ALTER COLUMN nearby_traffic_level NVARCHAR(50) NOT NULL;
GO

ALTER TABLE dbo.traffic_proximity_by_zone
ALTER COLUMN nearby_traffic_level NVARCHAR(50) NOT NULL;
GO

-- Zone columns
ALTER TABLE dbo.zone_occupancy
ALTER COLUMN parking_lot_section NVARCHAR(50) NOT NULL;
GO

ALTER TABLE dbo.duration_analysis
ALTER COLUMN parking_lot_section NVARCHAR(50) NOT NULL;
GO

ALTER TABLE dbo.sensor_analysis
ALTER COLUMN parking_lot_section NVARCHAR(50) NOT NULL;
GO

ALTER TABLE dbo.zone_correlation
ALTER COLUMN parking_lot_section NVARCHAR(50) NOT NULL;
GO

ALTER TABLE dbo.traffic_proximity_by_zone
ALTER COLUMN parking_lot_section NVARCHAR(50) NOT NULL;
GO

-- Vehicle type columns
ALTER TABLE dbo.parking_events_raw
ALTER COLUMN vehicle_type NVARCHAR(50) NOT NULL;
GO

ALTER TABLE dbo.parking_events_validated
ALTER COLUMN vehicle_type NVARCHAR(50) NOT NULL;
GO

ALTER TABLE dbo.vehicle_distribution
ALTER COLUMN vehicle_type NVARCHAR(50) NOT NULL;
GO

PRINT 'Column types prepared successfully.';
