USE [master];
GO

IF DB_ID(N'SmartParkingDB') IS NULL
BEGIN
    CREATE DATABASE [SmartParkingDB];
    PRINT 'SmartParkingDB created successfully.';
END
ELSE
BEGIN
    PRINT 'SmartParkingDB already exists. No changes made.';
END
GO
