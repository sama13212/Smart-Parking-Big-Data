USE SmartParkingDB;
GO

-- Audit relationships
IF NOT EXISTS (SELECT 1 FROM sys.foreign_keys WHERE name = 'FK_warnings_raw_events')
    ALTER TABLE dbo.data_quality_warnings
    ADD CONSTRAINT FK_warnings_raw_events
    FOREIGN KEY (event_id) REFERENCES dbo.parking_events_raw(event_id);
GO

IF NOT EXISTS (SELECT 1 FROM sys.foreign_keys WHERE name = 'FK_invalid_records_raw_events')
    ALTER TABLE dbo.invalid_records
    ADD CONSTRAINT FK_invalid_records_raw_events
    FOREIGN KEY (event_id) REFERENCES dbo.parking_events_raw(event_id);
GO

-- Raw events relationships
IF NOT EXISTS (SELECT 1 FROM sys.foreign_keys WHERE name = 'FK_raw_vehicle_type')
    ALTER TABLE dbo.parking_events_raw
    ADD CONSTRAINT FK_raw_vehicle_type
    FOREIGN KEY (vehicle_type) REFERENCES dbo.dim_vehicle_type(vehicle_type);
GO

IF NOT EXISTS (SELECT 1 FROM sys.foreign_keys WHERE name = 'FK_raw_traffic_level')
    ALTER TABLE dbo.parking_events_raw
    ADD CONSTRAINT FK_raw_traffic_level
    FOREIGN KEY (nearby_traffic_level) REFERENCES dbo.dim_traffic_level(nearby_traffic_level);
GO

-- Validated events relationships
IF NOT EXISTS (SELECT 1 FROM sys.foreign_keys WHERE name = 'FK_validated_raw')
    ALTER TABLE dbo.parking_events_validated
    ADD CONSTRAINT FK_validated_raw
    FOREIGN KEY (event_id) REFERENCES dbo.parking_events_raw(event_id);
GO

IF NOT EXISTS (SELECT 1 FROM sys.foreign_keys WHERE name = 'FK_validated_traffic_level')
    ALTER TABLE dbo.parking_events_validated
    ADD CONSTRAINT FK_validated_traffic_level
    FOREIGN KEY (nearby_traffic_level) REFERENCES dbo.dim_traffic_level(nearby_traffic_level);
GO

IF NOT EXISTS (SELECT 1 FROM sys.foreign_keys WHERE name = 'FK_validated_vehicle_type')
    ALTER TABLE dbo.parking_events_validated
    ADD CONSTRAINT FK_validated_vehicle_type
    FOREIGN KEY (vehicle_type) REFERENCES dbo.dim_vehicle_type(vehicle_type);
GO

-- Zone-based analytical tables
IF NOT EXISTS (SELECT 1 FROM sys.foreign_keys WHERE name = 'FK_zone_occupancy_dim_zone')
    ALTER TABLE dbo.zone_occupancy
    ADD CONSTRAINT FK_zone_occupancy_dim_zone
    FOREIGN KEY (parking_lot_section) REFERENCES dbo.dim_zone(parking_lot_section);
GO

IF NOT EXISTS (SELECT 1 FROM sys.foreign_keys WHERE name = 'FK_duration_analysis_dim_zone')
    ALTER TABLE dbo.duration_analysis
    ADD CONSTRAINT FK_duration_analysis_dim_zone
    FOREIGN KEY (parking_lot_section) REFERENCES dbo.dim_zone(parking_lot_section);
GO

IF NOT EXISTS (SELECT 1 FROM sys.foreign_keys WHERE name = 'FK_sensor_analysis_dim_zone')
    ALTER TABLE dbo.sensor_analysis
    ADD CONSTRAINT FK_sensor_analysis_dim_zone
    FOREIGN KEY (parking_lot_section) REFERENCES dbo.dim_zone(parking_lot_section);
GO

IF NOT EXISTS (SELECT 1 FROM sys.foreign_keys WHERE name = 'FK_zone_correlation_dim_zone')
    ALTER TABLE dbo.zone_correlation
    ADD CONSTRAINT FK_zone_correlation_dim_zone
    FOREIGN KEY (parking_lot_section) REFERENCES dbo.dim_zone(parking_lot_section);
GO

-- Distribution tables
IF NOT EXISTS (SELECT 1 FROM sys.foreign_keys WHERE name = 'FK_vehicle_distribution_dim')
    ALTER TABLE dbo.vehicle_distribution
    ADD CONSTRAINT FK_vehicle_distribution_dim
    FOREIGN KEY (vehicle_type) REFERENCES dbo.dim_vehicle_type(vehicle_type);
GO

IF NOT EXISTS (SELECT 1 FROM sys.foreign_keys WHERE name = 'FK_traffic_distribution_dim')
    ALTER TABLE dbo.traffic_distribution
    ADD CONSTRAINT FK_traffic_distribution_dim
    FOREIGN KEY (nearby_traffic_level) REFERENCES dbo.dim_traffic_level(nearby_traffic_level);
GO

-- Traffic proximity relationships
IF NOT EXISTS (SELECT 1 FROM sys.foreign_keys WHERE name = 'FK_traffic_proximity_dim_zone')
    ALTER TABLE dbo.traffic_proximity_by_zone
    ADD CONSTRAINT FK_traffic_proximity_dim_zone
    FOREIGN KEY (parking_lot_section) REFERENCES dbo.dim_zone(parking_lot_section);
GO

IF NOT EXISTS (SELECT 1 FROM sys.foreign_keys WHERE name = 'FK_traffic_proximity_dim_traffic')
    ALTER TABLE dbo.traffic_proximity_by_zone
    ADD CONSTRAINT FK_traffic_proximity_dim_traffic
    FOREIGN KEY (nearby_traffic_level) REFERENCES dbo.dim_traffic_level(nearby_traffic_level);
GO

PRINT 'All 15 foreign keys created successfully.';
