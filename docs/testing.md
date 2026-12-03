# Running the live database tests

Unit tests need no database. Tests that talk to a real server skip unless their connection variable is set, so a plain
`dotnet test` stays offline.

## Provider connections

Set a connection string to run each provider's live tests, for example `DBACLIENTX_SQLSERVER_TEST_CONNECTION`,
`DBACLIENTX_POSTGRESQL_TEST_CONNECTION`, `DBACLIENTX_MYSQL_TEST_CONNECTION` and `DBACLIENTX_ORACLE_TEST_CONNECTION`.
CI runs PostgreSQL and MySQL in service containers.

Point every one of these variables at an isolated, disposable database. The table-copy, bulk and keyset tests create,
fill and drop tables, and the SQL Server suites below also damage or fill whole databases, so never use a database or
server that matters.

The SQL Server table-copy and table-transfer reliability tests read under snapshot isolation, so enable
`ALLOW_SNAPSHOT_ISOLATION` on the `DBACLIENTX_SQLSERVER_TEST_CONNECTION` database. The tests that check how a copy
refuses a source without snapshot isolation also need `DBACLIENTX_SQLSERVER_OTHER_TEST_CONNECTION`, pointing at a
second isolated database on the same server with `ALLOW_SNAPSHOT_ISOLATION` off.

## SQL Server export plans

The opt-in Windows localhost replay tests use uniquely named temporary databases. Set `DBACLIENTX_SQL_EXPORT_TEST_CONNECTION` to an integrated-security localhost connection and `DBACLIENTX_SQL_EXPORT_TEST_DIRECTORY` to an existing writable scratch directory, install `sqlcmd`, and select `Category=LiveSqlExport`. The executable is used only by the replay test.

## SQL Server backup, restore and recovery

To run the opt-in local recovery contracts, set `DBACLIENTX_SQL_BACKUP_TEST_CONNECTION`, `DBACLIENTX_SQL_BACKUP_TEST_DIRECTORY`, and `DBACLIENTX_SQL_BACKUP_TEST_RESTORE_DIRECTORY`, then select `Category=LiveSqlRecovery`. Supply directories writable by both the test process and SQL Server service; default instance directories can have service-only permissions. Tests create uniquely named databases and remove their own databases and files.

Two Windows localhost probes require separate opt-in flags. `DBACLIENTX_SQL_CORRUPTION_TEST=1` checks a healthy restored database, damages one of its own heap pages with the test-only native `DBCC WRITEPAGE` diagnostic command, and verifies bounded CHECKDB issues, message opt-in and physical-only results. This probe requires sysadmin permission and never accepts an existing database as its damage target.

`DBACLIENTX_SQL_LARGE_RECOVERY_TEST=1` qualifies a 10 GiB allocated data file through backup, native relocation preflight, restore, full CHECKDB and independent application read/write. Its local volume must have at least 32 GiB free before the probe starts because source and restored files coexist. The mostly empty allocation proves file-capacity handling; it does not measure populated-data throughput, concurrent workloads or rejection of insufficient server space. Both probes remove their own databases and files.

`DBACLIENTX_SQL_WORKLOAD_TEST=1` enables Windows localhost contracts for file growth after a full backup and transactional rollback when a dedicated data file reaches its configured `MAXSIZE`. The growth probe restores a pinned full/differential/log chain and verifies the final allocations and committed application value. The file-limit probe checks native page or object allocation failure, retention of an earlier commit, rollback, a subsequent write and full CHECKDB. A configured file limit does not simulate an exhausted server volume.

Add `DBACLIENTX_SQL_POPULATED_RECOVERY_TEST=1` to qualify 1,350,000 rows with more than 10 GiB of stored payload through backup, restore, full payload comparison and CHECKDB. Separate provider instances then stream all keys, bulk insert 10,000 rows and commit 64 application updates. The probe validates row counts, key totals, every payload and source/target isolation. Its configured local directory must have at least 48 GiB free for the source, backup and restored files. These are correctness and workload qualification probes; elapsed times do not establish portable throughput or a performance ranking. They leave volume exhaustion, capacity reservation and CHECKDB temporary-space requirements as separate qualification work.

## SQL Server session locks

Set `DBACLIENTX_SQLSERVER_SESSION_LOCK_TEST_CONNECTION` only to an isolated SQL
Server test database when running the locking and rollback integration tests.
