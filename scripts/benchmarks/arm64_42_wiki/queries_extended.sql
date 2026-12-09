-- DDL: Derived tables for Extended SQL Suite (Q54, Q55, Q56, Q59)
-- Execute once after loading hits (99,997,497 rows) on 4.0.18 before snapshotting.
-- DDL_START
CREATE TABLE IF NOT EXISTS hits_nullable (
    id BIGINT,
    c1 BIGINT NULL,
    c2 BIGINT NULL,
    c3 BIGINT NULL,
    c4 BIGINT NULL
) DUPLICATE KEY(id)
DISTRIBUTED BY HASH(id) BUCKETS 16
PROPERTIES ("replication_num" = "1");

INSERT INTO hits_nullable
SELECT
    WatchID AS id,
    IF(WatchID % 5 = 0, NULL, UserID) AS c1,
    IF(WatchID % 4 = 0, NULL, CounterID) AS c2,
    IF(WatchID % 3 = 0, NULL, RegionID) AS c3,
    IF(WatchID % 2 = 0, NULL, AdvEngineID) AS c4
FROM hits LIMIT 20000000;

CREATE TABLE IF NOT EXISTS hits_bitmap_agg (
    RegionID INT,
    bucket_id INT,
    user_bm BITMAP BITMAP_UNION
) AGGREGATE KEY(RegionID, bucket_id)
DISTRIBUTED BY HASH(RegionID) BUCKETS 16
PROPERTIES ("replication_num" = "1");

INSERT INTO hits_bitmap_agg
SELECT RegionID, ABS(CAST(UserID % 100 AS INT)) AS bucket_id, to_bitmap(ABS(UserID))
FROM hits LIMIT 20000000;

CREATE TABLE IF NOT EXISTS hits_json (
    WatchID BIGINT,
    payload_json VARCHAR(1024)
) DUPLICATE KEY(WatchID)
DISTRIBUTED BY HASH(WatchID) BUCKETS 16
PROPERTIES ("replication_num" = "1");

INSERT INTO hits_json
SELECT
    WatchID,
    CONCAT('{"region":', CAST(RegionID AS VARCHAR), ',"counter":', CAST(CounterID AS VARCHAR), ',"adv":', CAST(AdvEngineID AS VARCHAR), ',"url_len":', CAST(LENGTH(URL) AS VARCHAR), '}')
FROM hits LIMIT 10000000;

CREATE TABLE IF NOT EXISTS hits_user_dim (
    UserID BIGINT,
    user_tier INT
) DUPLICATE KEY(UserID)
DISTRIBUTED BY HASH(UserID) BUCKETS 16
PROPERTIES ("replication_num" = "1");

INSERT INTO hits_user_dim
SELECT DISTINCT UserID, CAST(ABS(UserID) % 4 AS INT) AS user_tier
FROM hits;

CREATE TABLE IF NOT EXISTS hits_csv_multibyte (
    watch_id BIGINT,
    counter_id INT,
    event_date VARCHAR(16),
    user_id BIGINT,
    region_id INT,
    adv_engine_id SMALLINT,
    is_refresh TINYINT,
    resolution_width SMALLINT,
    resolution_height SMALLINT,
    os_id SMALLINT,
    user_agent SMALLINT,
    url VARCHAR(1024),
    referer VARCHAR(1024),
    title VARCHAR(1024),
    search_phrase VARCHAR(1024)
) DUPLICATE KEY(watch_id)
DISTRIBUTED BY HASH(watch_id) BUCKETS 16
PROPERTIES ("replication_num" = "1");

CREATE TABLE IF NOT EXISTS hits_arrow_preview (
    watch_id BIGINT,
    counter_id INT,
    event_date VARCHAR(16),
    user_id BIGINT,
    region_id INT,
    adv_engine_id SMALLINT,
    is_refresh TINYINT,
    resolution_width SMALLINT,
    resolution_height SMALLINT,
    os_id SMALLINT,
    user_agent SMALLINT,
    url VARCHAR(1024),
    referer VARCHAR(1024),
    title VARCHAR(1024),
    search_phrase VARCHAR(1024)
) DUPLICATE KEY(watch_id)
DISTRIBUTED BY HASH(watch_id) BUCKETS 16
PROPERTIES ("replication_num" = "1");

CREATE TABLE IF NOT EXISTS hits_pk (
    CounterID INT NOT NULL,
    EventDate DATE NOT NULL,
    UserID BIGINT NOT NULL,
    EventTime DATETIME NOT NULL,
    WatchID BIGINT NOT NULL,
    RegionID INT,
    AdvEngineID SMALLINT,
    URL VARCHAR(1024),
    Title VARCHAR(1024)
) PRIMARY KEY(CounterID, EventDate, UserID, EventTime, WatchID)
DISTRIBUTED BY HASH(UserID) BUCKETS 16
PROPERTIES ("replication_num" = "1", "enable_persistent_index" = "true");
-- DDL_END

-- Q43: split_part forward SIMD search (Fork #4)
SELECT split_part(URL, '/', 3) AS domain, COUNT(*) AS c
FROM hits WHERE URL <> '' GROUP BY domain ORDER BY c DESC LIMIT 10;

-- Q44: substring_index reverse SIMD search (Fork #4)
SELECT substring_index(URL, '/', -1) AS path_tail, COUNT(*) AS c
FROM hits WHERE URL <> '' GROUP BY path_tail ORDER BY c DESC LIMIT 10;

-- Q45: String replace flat-buffer SIMD (Fork #5)
SELECT COUNT(*) FROM hits
WHERE replace(URL, 'http://', 'https://') LIKE 'https://yandex.ru/%';

-- Q46: ByteSet SIMD trim/ltrim/rtrim (#86254)
SELECT trim(Title) AS clean_title, COUNT(*) AS c
FROM hits WHERE Title <> '' GROUP BY clean_title ORDER BY c DESC LIMIT 10;

-- Q47: regexp_replace zero-copy BinaryColumn (#82029)
SELECT COUNT(*) FROM hits
WHERE regexp_replace(URL, '^https?://([^/]+).*', '\\1') = 'yandex.ru';

-- Q48: LIKE prefix & starts_with via offset_string_cmp (#86217, #86218)
SELECT COUNT(*) FROM hits
WHERE URL LIKE 'http://yandex.ru/%' AND starts_with(Referer, 'http://');

-- Q49: LIKE suffix & ends_with via offset_string_cmp (#86217, #86218)
SELECT COUNT(*) FROM hits
WHERE URL LIKE '%.html' OR ends_with(URL, '.php');

-- Q50: Storage-layer string equality predicate (#86219, #81383)
SELECT COUNT(*), SUM(AdvEngineID) FROM hits
WHERE URL = 'http://yandex.ru/' OR Referer = 'http://yandex.ru/';

-- Q51: Substring search LIKE '%pat%' & locate() (#82006)
SELECT COUNT(*) FROM hits
WHERE URL LIKE '%google%' AND locate('search', URL) > 0;

-- Q52: LENGTH() / CHAR_LENGTH() & offset-only empty predicate (#82018, Fork #3)
SELECT SUM(LENGTH(URL)), SUM(CHAR_LENGTH(Title)) FROM hits
WHERE URL <> '' AND LENGTH(Title) > 10;

-- Q53: HyperLogLog merge / NDV on ARM64 NEON (#86246)
SELECT RegionID, hll_cardinality(hll_union(hll_hash(URL))) AS est_urls
FROM hits GROUP BY RegionID ORDER BY est_urls DESC LIMIT 20;

-- Q54: FunctionHelper nullable union (#86246)
SELECT COUNT(*) FROM hits_nullable
WHERE (c1 + c2 + c3 + c4) IS NOT NULL;

-- Q55: CRoaring v5.3.2 bitmap union & intersection (#81294)
SELECT RegionID, bitmap_union_count(user_bm) AS uniq_users
FROM hits_bitmap_agg GROUP BY RegionID ORDER BY uniq_users DESC LIMIT 20;

-- Q56: simdjson v5.2.0 JSON extraction (#82542)
SELECT get_json_string(payload_json, '$.region') AS r, COUNT(*) AS c
FROM hits_json GROUP BY r ORDER BY c DESC LIMIT 20;

-- Q57: Full fixed-length column sort / SIMD 8-bit LSD radix sort (#81472)
SELECT UserID FROM (SELECT UserID FROM hits WHERE CounterID = 62 ORDER BY UserID) t
LIMIT 10 OFFSET 5000000;

-- Q58: DATE / DATETIME IF() 8-byte SIMD_muti_selector (#81467)
SELECT COUNT(*), MAX(IF(EventDate >= '2013-07-15', EventDate, DATE '2013-07-01'))
FROM hits;

-- Q59: Large-table Hash Join probe / SIMDGather prefetch (#82543)
SELECT COUNT(*), SUM(h.AdvEngineID)
FROM hits h JOIN hits_user_dim d ON h.UserID = d.UserID
WHERE d.user_tier = 1;

-- Q60: Top-N storage segment bounds pruning (#82637)
SELECT EventTime, UserID, URL FROM hits
ORDER BY EventTime DESC LIMIT 100;

-- Q61: QueryStatistics lock contention stress (#83907)
SELECT RegionID, COUNT(*) AS c, SUM(AdvEngineID) AS s
FROM hits WHERE CounterID = 62 GROUP BY RegionID ORDER BY c DESC LIMIT 10;

-- Q62: Base64 encode/decode throughput (#83433)
SELECT SUM(LENGTH(from_base64(to_base64(URL)))) FROM hits WHERE CounterID = 62;
