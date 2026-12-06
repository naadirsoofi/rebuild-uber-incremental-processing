-- Makes schema changes: creates the tables, sequence and procedures for the incremental processing rebuild.
-- incremental/db.py swaps the database name below when it builds a database with another name (the tests use one).
USE [RebuildIncrementalProcessing];
GO

-- Lets a consumer read under SNAPSHOT isolation, so the pulls can be compared under both kinds of READ.
ALTER DATABASE CURRENT SET ALLOW_SNAPSHOT_ISOLATION ON;
GO

-- The source dataset: one row per trip, upserted in batches. RowVer changes on every insert and update.
-- A delete is a tombstone (IsDeleted = 1), so incremental pulls can see it.
CREATE TABLE dbo.Trips (
    TripId       BIGINT      NOT NULL CONSTRAINT PK_Trips PRIMARY KEY,
    CityId       SMALLINT    NOT NULL,
    EventDate    DATE        NOT NULL,
    FareCents    INT         NOT NULL,
    Status       VARCHAR(10) NOT NULL,
    IsDeleted    BIT         NOT NULL,
    LastCommitId BIGINT      NOT NULL,
    RowVer       ROWVERSION  NOT NULL
);
CREATE UNIQUE INDEX IX_Trips_RowVer ON dbo.Trips (RowVer);
CREATE INDEX IX_Trips_LastCommitId ON dbo.Trips (LastCommitId);
GO

CREATE SEQUENCE dbo.CommitIds AS BIGINT START WITH 1;
GO

-- The commit timeline, like Hudi's. A batch writes its row here last, in the same transaction as its data,
-- so a rolled-back batch leaves no commit behind.
CREATE TABLE dbo.Commits (
    CommitId    BIGINT       NOT NULL CONSTRAINT PK_Commits PRIMARY KEY,
    WriterId    INT          NOT NULL,
    RowCnt      INT          NOT NULL,
    CommittedAt DATETIME2(3) NOT NULL,
    CommitRv    ROWVERSION   NOT NULL
);
CREATE UNIQUE INDEX IX_Commits_CommitRv ON dbo.Commits (CommitRv);
GO

-- Each downstream consumer and how far it has read. Watermark is a rowversion stored as a number.
-- None of the consumer tables has a rowversion column, so a consumer's own transaction never holds
-- MIN_ACTIVE_ROWVERSION() back.
CREATE TABLE dbo.Consumers (
    ConsumerName    VARCHAR(40) NOT NULL CONSTRAINT PK_Consumers PRIMARY KEY,
    Strategy        VARCHAR(10) NOT NULL CONSTRAINT CK_Consumers_Strategy CHECK (Strategy IN ('naive', 'minactive', 'timeline')),
    Watermark      BIGINT      NOT NULL CONSTRAINT DF_Consumers_Watermark DEFAULT 0,
    Pulls           INT         NOT NULL CONSTRAINT DF_Consumers_Pulls DEFAULT 0,
    ChangesApplied  BIGINT      NOT NULL CONSTRAINT DF_Consumers_ChangesApplied DEFAULT 0,
    GroupsRecomputed BIGINT     NOT NULL CONSTRAINT DF_Consumers_GroupsRecomputed DEFAULT 0
);
GO

-- Each consumer's copy of the trips it has pulled (deleted trips are removed).
CREATE TABLE dbo.Mirror (
    ConsumerName VARCHAR(40) NOT NULL,
    TripId       BIGINT      NOT NULL,
    CityId       SMALLINT    NOT NULL,
    EventDate    DATE        NOT NULL,
    FareCents    INT         NOT NULL,
    Status       VARCHAR(10) NOT NULL,
    LastCommitId BIGINT      NOT NULL,
    CONSTRAINT PK_Mirror PRIMARY KEY (ConsumerName, TripId)
);
CREATE INDEX IX_Mirror_Group ON dbo.Mirror (ConsumerName, CityId, EventDate) INCLUDE (FareCents, Status);
GO

-- Each consumer's derived dataset: trips and fares per city per day, kept current by recomputing
-- only the groups a pull touched.
CREATE TABLE dbo.DailyTotals (
    ConsumerName VARCHAR(40) NOT NULL,
    CityId       SMALLINT    NOT NULL,
    EventDate    DATE        NOT NULL,
    TripCnt      INT         NOT NULL,
    CompletedCnt INT         NOT NULL,
    FareCents    BIGINT      NOT NULL,
    CONSTRAINT PK_DailyTotals PRIMARY KEY (ConsumerName, CityId, EventDate)
);
GO

-- The same totals computed from scratch over the source, to check the incremental ones against.
CREATE VIEW dbo.DailyTotalsFull
AS
SELECT CityId,
       EventDate,
       COUNT(*)                                                    AS TripCnt,
       SUM(CASE WHEN Status = 'completed' THEN 1 ELSE 0 END)       AS CompletedCnt,
       SUM(CASE WHEN Status = 'completed' THEN CONVERT(BIGINT, FareCents) ELSE 0 END) AS FareCents
FROM dbo.Trips
WHERE IsDeleted = 0
GROUP BY CityId, EventDate;
GO

-- One write batch: upserts the rows and records the commit. The caller owns the transaction,
-- so it can commit or roll back (a failed batch, in Hudi's terms).
CREATE PROCEDURE dbo.WriteBatch
    @WriterId INT,
    @RowsJson NVARCHAR(MAX)
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    DECLARE @CommitId BIGINT = NEXT VALUE FOR dbo.CommitIds;
    DECLARE @RowCnt INT;

    MERGE dbo.Trips AS t
    USING (
        SELECT TripId, CityId, EventDate, FareCents, Status, IsDeleted
        FROM OPENJSON(@RowsJson)
            WITH (
                TripId    BIGINT      '$.id',
                CityId    SMALLINT    '$.city',
                EventDate DATE        '$.date',
                FareCents INT         '$.fare',
                Status    VARCHAR(10) '$.status',
                IsDeleted BIT         '$.deleted'
            )
    ) AS s
    ON t.TripId = s.TripId
    WHEN MATCHED THEN
        UPDATE SET CityId = s.CityId, EventDate = s.EventDate, FareCents = s.FareCents,
                   Status = s.Status, IsDeleted = s.IsDeleted, LastCommitId = @CommitId
    WHEN NOT MATCHED THEN
        INSERT (TripId, CityId, EventDate, FareCents, Status, IsDeleted, LastCommitId)
        VALUES (s.TripId, s.CityId, s.EventDate, s.FareCents, s.Status, s.IsDeleted, @CommitId);

    SET @RowCnt = @@ROWCOUNT;

    INSERT dbo.Commits (CommitId, WriterId, RowCnt, CommittedAt)
    VALUES (@CommitId, @WriterId, @RowCnt, SYSUTCDATETIME());

    SELECT @CommitId AS CommitId;
END;
GO

-- One incremental pull for one consumer, applied downstream in the caller's transaction:
-- picks the changes since the watermark, updates the mirror, recomputes the touched groups,
-- moves the watermark, and returns the changes so the caller can check them.
--
-- naive:     rows with RowVer above the highest RowVer seen so far.
-- minactive: rows with RowVer between the watermark and MIN_ACTIVE_ROWVERSION().
-- timeline:  whole commits whose commit row is between the watermark and MIN_ACTIVE_ROWVERSION().
CREATE PROCEDURE dbo.PullChanges
    @ConsumerName VARCHAR(40)
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    -- Every rowversion below this belongs to a transaction that has finished. It has to be taken before
    -- the first table read: under SNAPSHOT that read starts the snapshot, so all of it is in the snapshot.
    DECLARE @Bound BIGINT = CONVERT(BIGINT, MIN_ACTIVE_ROWVERSION());
    DECLARE @Strategy VARCHAR(10), @Watermark BIGINT, @NewWatermark BIGINT;

    SELECT @Strategy = Strategy, @Watermark = Watermark
    FROM dbo.Consumers WITH (UPDLOCK)
    WHERE ConsumerName = @ConsumerName;

    IF @Strategy IS NULL
        THROW 50001, 'Unknown consumer.', 1;

    CREATE TABLE #Changes (
        TripId       BIGINT      NOT NULL PRIMARY KEY,
        CityId       SMALLINT    NOT NULL,
        EventDate    DATE        NOT NULL,
        FareCents    INT         NOT NULL,
        Status       VARCHAR(10) NOT NULL,
        IsDeleted    BIT         NOT NULL,
        LastCommitId BIGINT      NOT NULL,
        RowVer       BIGINT      NOT NULL
    );

    IF @Strategy = 'naive'
    BEGIN
        INSERT #Changes (TripId, CityId, EventDate, FareCents, Status, IsDeleted, LastCommitId, RowVer)
        SELECT TripId, CityId, EventDate, FareCents, Status, IsDeleted, LastCommitId, CONVERT(BIGINT, RowVer)
        FROM dbo.Trips
        WHERE RowVer > CONVERT(BINARY(8), @Watermark);

        SELECT @NewWatermark = ISNULL(MAX(RowVer), @Watermark) FROM #Changes;
    END
    ELSE IF @Strategy = 'minactive'
    BEGIN
        INSERT #Changes (TripId, CityId, EventDate, FareCents, Status, IsDeleted, LastCommitId, RowVer)
        SELECT TripId, CityId, EventDate, FareCents, Status, IsDeleted, LastCommitId, CONVERT(BIGINT, RowVer)
        FROM dbo.Trips
        WHERE RowVer > CONVERT(BINARY(8), @Watermark)
          AND RowVer < CONVERT(BINARY(8), @Bound);

        SET @NewWatermark = @Bound - 1;
    END
    ELSE
    BEGIN
        INSERT #Changes (TripId, CityId, EventDate, FareCents, Status, IsDeleted, LastCommitId, RowVer)
        SELECT t.TripId, t.CityId, t.EventDate, t.FareCents, t.Status, t.IsDeleted, t.LastCommitId, CONVERT(BIGINT, t.RowVer)
        FROM dbo.Commits AS c
        JOIN dbo.Trips AS t ON t.LastCommitId = c.CommitId
        WHERE c.CommitRv > CONVERT(BINARY(8), @Watermark)
          AND c.CommitRv < CONVERT(BINARY(8), @Bound);

        SET @NewWatermark = @Bound - 1;
    END;

    -- Groups touched by this pull, before and after the change.
    CREATE TABLE #Groups (CityId SMALLINT NOT NULL, EventDate DATE NOT NULL, PRIMARY KEY (CityId, EventDate));

    INSERT #Groups (CityId, EventDate)
    SELECT CityId, EventDate FROM #Changes
    UNION
    SELECT m.CityId, m.EventDate
    FROM dbo.Mirror AS m
    JOIN #Changes AS c ON c.TripId = m.TripId
    WHERE m.ConsumerName = @ConsumerName;

    WITH Target AS (
        SELECT ConsumerName, TripId, CityId, EventDate, FareCents, Status, LastCommitId
        FROM dbo.Mirror
        WHERE ConsumerName = @ConsumerName
    )
    MERGE Target AS m
    USING #Changes AS c
    ON m.TripId = c.TripId
    WHEN MATCHED AND c.IsDeleted = 1 THEN
        DELETE
    WHEN MATCHED THEN
        UPDATE SET CityId = c.CityId, EventDate = c.EventDate, FareCents = c.FareCents,
                   Status = c.Status, LastCommitId = c.LastCommitId
    WHEN NOT MATCHED AND c.IsDeleted = 0 THEN
        INSERT (ConsumerName, TripId, CityId, EventDate, FareCents, Status, LastCommitId)
        VALUES (@ConsumerName, c.TripId, c.CityId, c.EventDate, c.FareCents, c.Status, c.LastCommitId);

    DELETE d
    FROM dbo.DailyTotals AS d
    JOIN #Groups AS g ON g.CityId = d.CityId AND g.EventDate = d.EventDate
    WHERE d.ConsumerName = @ConsumerName;

    INSERT dbo.DailyTotals (ConsumerName, CityId, EventDate, TripCnt, CompletedCnt, FareCents)
    SELECT @ConsumerName,
           m.CityId,
           m.EventDate,
           COUNT(*),
           SUM(CASE WHEN m.Status = 'completed' THEN 1 ELSE 0 END),
           SUM(CASE WHEN m.Status = 'completed' THEN CONVERT(BIGINT, m.FareCents) ELSE 0 END)
    FROM dbo.Mirror AS m
    JOIN #Groups AS g ON g.CityId = m.CityId AND g.EventDate = m.EventDate
    WHERE m.ConsumerName = @ConsumerName
    GROUP BY m.CityId, m.EventDate;

    UPDATE dbo.Consumers
    SET Watermark       = @NewWatermark,
        Pulls            = Pulls + 1,
        ChangesApplied   = ChangesApplied + (SELECT COUNT(*) FROM #Changes),
        GroupsRecomputed = GroupsRecomputed + (SELECT COUNT(*) FROM #Groups)
    WHERE ConsumerName = @ConsumerName;

    SELECT TripId, CityId, EventDate, FareCents, Status, IsDeleted, LastCommitId
    FROM #Changes;
END;
GO
