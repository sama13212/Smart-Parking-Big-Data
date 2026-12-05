# Smart Parking -- SQL Server Restore Guide

## Purpose

Use this guide to restore the `SmartParkingDB` database if it is
accidentally deleted or needs to be recovered from the saved backup.

This restores the SQL Server database only. It does not restart Kafka or
NiFi.

## Backup details

-   **Database:** `SmartParkingDB`
-   **Backup file:** `recovery\SmartParkingDB_2026-12-05.bak`
-   **Backup verification:** `RESTORE VERIFYONLY` completed
    successfully.
-   **SHA256:**
    `E279FB4AD4C0CEA40FBBE424967C3D92AEC5B730BB89304B02E51901D6546E8D`

Keep the `.bak` file safe. Do not edit it.

## Restore using SQL Server Management Studio (SSMS)

1.  Open **SQL Server Management Studio (SSMS)**.
2.  Connect to the SQL Server instance: `YOUR_SQL_SERVER_INSTANCE`.
3.  In Object Explorer, right-click **Databases**.
4.  Select **Restore Database...**.
5.  Under **Source**, select **Device**, then click the `...` button.
6.  Click **Add**, browse to the backup file, and select:
    `<PROJECT_FOLDER>\recovery\SmartParkingDB_2026-12-05.bak`
7.  Click **OK** to return to the Restore Database window.
8.  Under **Destination**, set the database name to `SmartParkingDB`.
9.  In the backup sets list, make sure the backup set is checked.
10. Open the **Files** page and check that the data and log file restore
    paths are valid on this SQL Server machine. If needed, change them
    to valid SQL Server data/log folders.
11. Open the **Options** page:
    -   If `SmartParkingDB` was deleted, the normal restore settings
        should be sufficient.
    -   If a database with that name already exists, do not overwrite it
        unless you intend to replace its current contents and have
        permission to do so. Only then select **Overwrite the existing
        database (WITH REPLACE)**.
12. Click **OK** to start the restore.
13. Wait for SSMS to report that the database was restored successfully.

## If SSMS cannot access the backup file

SQL Server may not have permission to read a file inside the Windows
user folder.

Copy the backup file to the SQL Server backup directory using PowerShell
opened as Administrator:

``` powershell
Copy-Item -LiteralPath "<PROJECT_FOLDER>\recovery\SmartParkingDB_2026-12-05.bak" -Destination "C:\Program Files\Microsoft SQL Server\MSSQL16.MSSQLSERVER01\MSSQL\Backup\SmartParkingDB_2026-12-05.bak"
```

Then select the copied file from that backup directory in SSMS.

## Verify the restored database

In SSMS, open a new query connected to the restored database and run:

``` sql
USE SmartParkingDB;
GO

SELECT name
FROM sys.tables
ORDER BY name;
GO

SELECT COUNT(*) AS RawEvents
FROM dbo.parking_events_raw;
GO

SELECT COUNT(*) AS ValidatedEvents
FROM dbo.parking_events_validated;
GO
```

The database should contain the project's tables, and the event counts
should match the state captured by the backup.

You can also run this integrity check from `master`:

``` sql
DBCC CHECKDB (N'SmartParkingDB') WITH NO_INFOMSGS;
GO
```

A successful `DBCC CHECKDB` with no reported errors indicates that SQL
Server found no database consistency errors.

## Important notes

-   The `.bak` file is the main recovery file for the SQL Server
    database.
-   Do not delete the `.bak` file after restoring; keep it as a recovery
    copy.
-   The backup is a snapshot from **December 5, 2026**. Changes made
    after that backup are not included.
-   Restoring this backup does not restore Kafka topics, NiFi flow
    state, Docker containers, or project source code. Those have
    separate backup folders/files.
-   Do not upload the `.bak` file or raw Kafka/NiFi backup folders to a
    public GitHub repository.
