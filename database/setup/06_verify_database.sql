USE SmartParkingDB;
GO

PRINT '===== TABLE COUNT =====';

SELECT COUNT(*) AS TotalUserTables
FROM sys.tables
WHERE is_ms_shipped = 0;
GO

PRINT '===== PRIMARY KEYS =====';

SELECT COUNT(*) AS TotalPrimaryKeys
FROM sys.key_constraints
WHERE type = 'PK';
GO

PRINT '===== FOREIGN KEYS =====';

SELECT COUNT(*) AS TotalForeignKeys
FROM sys.foreign_keys;
GO

PRINT '===== EVENT COUNTS =====';

SELECT
    (SELECT COUNT(*) FROM dbo.parking_events_raw) AS RawEvents,
    (SELECT COUNT(*) FROM dbo.parking_events_validated) AS ValidatedEvents,
    (SELECT COUNT(*) FROM dbo.data_quality_warnings) AS Warnings,
    (SELECT COUNT(*) FROM dbo.invalid_records) AS InvalidRecords;
GO

PRINT '===== DIMENSION COUNTS =====';

SELECT 'dim_zone' AS DimensionName, COUNT(*) AS TotalRows
FROM dbo.dim_zone
UNION ALL
SELECT 'dim_vehicle_type', COUNT(*)
FROM dbo.dim_vehicle_type
UNION ALL
SELECT 'dim_traffic_level', COUNT(*)
FROM dbo.dim_traffic_level;
GO

PRINT '===== FOREIGN KEY DETAILS =====';

SELECT
    name AS ForeignKeyName,
    OBJECT_NAME(parent_object_id) AS ChildTable,
    OBJECT_NAME(referenced_object_id) AS ParentTable
FROM sys.foreign_keys
ORDER BY name;
GO

PRINT '===== VERIFICATION COMPLETED =====';
