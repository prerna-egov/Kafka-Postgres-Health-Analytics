-- ==========================================================================
-- INVENTORY MARTS -- LOGIC
--
-- Gold layer for the DSS_HEALTH_INVENTORY tab of the
-- `provincial-health-dashboard-iccd` dashboard (viz ids 717-723 in
-- configs/egov-dss-dashboards/dashboard-analytics/MasterDashboardConfig.json).
-- Deliberately scoped to that one dashboard.
--
-- LOGIC only, mirroring the 07/08 split. The four target tables
-- (dm_stock_transactions, dm_stock_facility_points, dm_stock_reconciliation,
-- dm_user_sync) are defined in 07_mart_tables.sql as items 15-18 and must be
-- created BEFORE this file runs -- the views below write into them via
-- TO <table>.
--
-- Every silver source is ReplacingMergeTree, so every read uses FINAL.
--
-- THIS TAB IS A STRAIGHT PORT, unlike the Overview tab. All six ES indexes it
-- reads are raw Data.-prefixed event indexes, so each metric below translates
-- an existing query rather than inventing a definition.
--
-- Field mapping from the ES aggregations to silver:
--     Data.eventType            -> stock_entity.event_type       (RECEIVED / DISPATCHED)
--     Data.reason               -> stock_entity.reason           (note: NOT `transactionReason`)
--     Data.physicalCount        -> stock_entity.physical_count   (there is no `quantity` column on stock)
--     Data.facilityId / Name / Type
--                               -> stock_entity.facility_id / facility_name / facility_type
--     Data.transactingFacilityId / Name / Type
--                               -> stock_entity.transacting_facility_id / _name / _type
--     Data.additionalDetails.lat / .lng
--                               -> stock_campaign_field keys lat / lng (value_number)
--     Data.stockReconciliation.physicalCount
--                               -> stock_reconciliation_entity.physical_count
--     Data.role                 -> project_staff_entity.role / stock_entity.role
--     Data.userId               -> project_staff_entity.user_id
--     Data.syncedUserId         -> stock_entity.user_name  (see mv 4 below -- no user id on stock)
--     Data.boundaryHierarchy.*  -> level_one_code .. level_nine_code
--     Data.campaignNumber       -> campaign_number
--   Read from marts built earlier, not re-derived here:
--     Data.targetType / targetPerDay / overallTarget
--                               -> dm_targets_base (07 item 2), level selector
--     Data.quantity (project-task)
--                               -> dm_smc_administered_base.resource_quantity_sum (07 item 11)
--
-- BOUNDARY LEVELS. ES documents carry NAMED boundary fields; silver carries
-- the standard dense, left-packed level_one_code..level_nine_code block. For
-- the ICCD hierarchy those line up as:
--
--     level_one_code    -- Country
--     level_two_code    -- Province                 (the dashboard's fixed filter)
--     level_three_code  -- District                 (default bucket for every panel)
--     level_four_code   -- AdministrativeProvince   (drill 1)
--     level_five_code   -- Locality                 (drill 2)
--     level_six_code    -- Village                  (drill 3)
--
-- Documented here and NOT baked into column names: hierarchy depth is chosen
-- per campaign/hierarchy_type and varies. Marts bucket on CODES, not display
-- names. See airflow_dags/CLAUDE.md, "Boundary hierarchy flattening".
--
-- TARGETS COME FROM dm_targets_base (07 item 2), NOT from new logic.
-- The ES target queries filter `exists district` + `must_not exists
-- administrativeProvince` -- a LEVEL SELECTOR meaning "rows whose deepest
-- populated level is exactly district", which translates to node_level, NOT to
-- the root cut. Read it as:
--     FROM dm_targets_base
--     WHERE target_type = 'PRODUCT' AND node_level = 3 AND code = level_three_code
-- A target is declared at the hierarchy's lowest level and summed upward, so the
-- level-N row is already the complete subtree total; picking one level is what
-- stops the same target being counted once per level of depth.
-- is_target_type_root is CAMPAIGN-WIDE only -- see the "HOW TO READ A TARGET AT
-- A LEVEL" block on item 6 in 07.
--
-- HOW EACH PANEL IS SERVED. All queries carry level_two_code = <province> and
-- optionally campaign_number. Every chart on this tab is ALL-TIME
-- (dateRefField "") except 720 (Data.createdTime) and 721
-- (Data.lastModifiedTime) -- which is why marts 15-17 have no date grain.
--
--   717 warehouseManagerUserSyncICCD
--         FROM dm_user_sync WHERE role = 'WAREHOUSE_MANAGER'
--         rate = uniqExactMerge(users_synced_uniq)
--                / nullIf(uniqExactMerge(users_created_uniq), 0) * 100
--   718 daysInventoryStockLastsProvinceICCD
--         ALREADY SERVED by dm_stock_balance (14) -- the same chart id also
--         appears on the Overview tab. Nothing is built for it here:
--           sum(net_on_hand) / nullIf(sum(target_per_day), 0)
--   719 inventoryStockInHandProvinceICCD            (3 series)
--         Available Stock : sumIf(quantity_sum, event_type='RECEIVED')
--                         - sumIf(quantity_sum, event_type='DISPATCHED')  FROM 15
--         Overall Target  : dm_targets_base, PRODUCT, node_level=3 + code
--         Required Stock  : Overall Target
--                         - sumIf(resource_quantity_sum, delivered_to='INDIVIDUAL') FROM 11
--   720 inventoryTheoreticalVsManualStockDistrictICCD
--         Theoretical : RECEIVED - DISPATCHED  FROM 15
--         Manual      : sum(physical_count)    FROM 17   (latest per facility; see 07)
--   721 stockTransactionsBreakdownProvincialICCD    (6 series, GROUP BY level_three_code)
--         StockReceived : sumIf(quantity_sum, event_type='RECEIVED'   AND reason='RECEIVED')
--         StockIssued   : sumIf(quantity_sum, event_type='DISPATCHED' AND reason='')
--         StockReturned : sumIf(quantity_sum, event_type='RECEIVED'   AND reason='RETURNED')
--         StockLost     : sumIf(quantity_sum, event_type='DISPATCHED' AND reason IN ('LOST_IN_TRANSIT','LOST_IN_STORAGE'))
--         StockDamaged  : sumIf(quantity_sum, event_type='DISPATCHED' AND reason IN ('DAMAGED_IN_TRANSIT','DAMAGED_IN_STORAGE'))
--         Stock in Hand : RECEIVED - DISPATCHED
--   722 warehouseDistributionLatLong* (six charts)
--         points          : FROM 16, one row per facility (lat/long already averaged)
--         AvlRcvdDisp district  : FROM 15 GROUP BY level_three_code
--         AvlRcvdDisp facilities: FROM 15 GROUP BY facility_name
--         DaysStockLasts  : same expression as 718
--         StockStatus     : (RECEIVED-DISPATCHED from 15)
--                           - (target_population from dm_targets_base PRODUCT,
--                              node_level=3 AND code=level_three_code)
--                           + sumIf(resource_quantity_sum, is_delivered) FROM 11
--                           -- a stock-sufficiency gap; the ES config bakes the
--                           -- signs into its queries and sums the three series
--         WarNum          : uniqExact(facility_id) FROM 15
--                           WHERE facility_type != 'Monitor Local', GROUP BY level_three_code
--   723 InventorySummaryByDistrictICCD               (xtable)
--         Total Incoming Stock : sumIf(quantity_sum, event_type='RECEIVED')
--         Total Outgoing Stock : sumIf(quantity_sum, event_type='DISPATCHED')
--         Total Returned Stock : sumIf(quantity_sum, event_type='RECEIVED' AND reason='RETURNED')
--         Total Stock Balance  : RECEIVED - DISPATCHED
--         Stock Target To Receive / Days To Last : vs dm_targets_base PRODUCT,
--                                                  node_level=3 AND code=level_three_code
--         drill InventorySummaryByWarehouseICCD : identical, GROUP BY facility_name
--
-- KNOWN GAPS -- properties of the pipeline, not of this file:
--   * 717's denominator is empty until project_staff_entity.role is populated;
--     the numerator already works. Both sides are stored as components so the
--     rate starts resolving on its own, with no mart change.
--   * Target-dependent panels (719's required stock, 722's days-of-stock and
--     stock status, 723's target columns) are empty until dm_targets_base is
--     populated.
--   * Coordinates and resolved boundaries rarely co-occur on stock rows, so the
--     district-grain points query yields little; mart 16 is facility-grain for
--     that reason.
--   * Reconciliation rows seldom carry a resolved boundary, so 720's manual side
--     is sparse at district grain whatever the mart does.
--   * The ES 'Monitor Local' exclusion for the warehouse count is kept for
--     fidelity even where no such facility type exists.
-- ==========================================================================

SET allow_experimental_refreshable_materialized_view = 1;


-- 1. mv_dm_stock_transactions -> dm_stock_transactions
--
-- No WHERE clause at all: stock_entity has no is_deleted column, and every
-- event_type/reason combination is meaningful to some panel. The five named
-- series of panel 721 are read-time filters over this grain, not a filter
-- baked in here.
--
-- upper(event_type) is NOT applied on the way in -- event_type is stored
-- verbatim so the mart stays a faithful image of the source vocabulary, and
-- consumers match on it directly. (dm_stock_balance does normalize case,
-- because it collapses the column away and has to decide.)
--
-- transacting_facility_* (the other party) gives totals per distribution point.
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_dm_stock_transactions
REFRESH EVERY 80 YEAR
TO dm_stock_transactions
AS
SELECT
    tenant_id,
    campaign_number,
    hierarchy_type,
    level_one_code,
    level_two_code,
    level_three_code,
    level_four_code,
    level_five_code,
    level_six_code,
    level_seven_code,
    level_eight_code,
    level_nine_code,
    product_name,
    facility_id,
    facility_name,
    facility_type,
    transacting_facility_id,
    transacting_facility_name,
    transacting_facility_type,
    event_type,
    reason,
    -- ITN DSS: additionalDetails.stockEntryType / .status, read the same way as
    -- KPI 31 in 13_kpi_queries.sql.
    JSONExtractString(
        arrayFirst(field -> JSONExtractString(field, 'key') = 'stockEntryType',
                   JSONExtractArrayRaw(additional_fields, 'fields')),
        'value')                 AS stock_entry_type,
    JSONExtractString(
        arrayFirst(field -> JSONExtractString(field, 'key') = 'status',
                   JSONExtractArrayRaw(additional_fields, 'fields')),
        'value')                 AS stock_status,
    -- Sierra Leone ITN DSS (2026-12-07): the record answers an earlier issue when it carries
    -- originalIssueClientReferenceId, 0 for campaigns without the key (Gabon).
    toUInt8(JSONExtractString(
        arrayFirst(field -> JSONExtractString(field, 'key') = 'originalIssueClientReferenceId',
                   JSONExtractArrayRaw(additional_fields, 'fields')),
        'value') != '')          AS has_original_issue,
    user_name,
    role,
    joined_role,
    task_dates,                  -- Kibana Data.taskDates: the record's day (Dates filter)
    sum(toInt64(physical_count)) AS quantity_sum,
    toUInt64(count())            AS transaction_count,
    -- Sierra Leone: quantity the distribution point actually received (number or numeric text), 0 elsewhere.
    toInt64(sum(toFloat64OrZero(replaceAll(JSONExtractRaw(
        arrayFirst(field -> JSONExtractString(field, 'key') = 'actualQuantityReceived',
                   JSONExtractArrayRaw(additional_fields, 'fields')),
        'value'), '"', '')))) AS actual_quantity_received
FROM stock_entity FINAL
GROUP BY
    tenant_id,
    campaign_number,
    hierarchy_type,
    level_one_code,
    level_two_code,
    level_three_code,
    level_four_code,
    level_five_code,
    level_six_code,
    level_seven_code,
    level_eight_code,
    level_nine_code,
    product_name,
    facility_id,
    facility_name,
    facility_type,
    transacting_facility_id,
    transacting_facility_name,
    transacting_facility_type,
    event_type,
    reason,
    stock_entry_type,
    stock_status,
    has_original_issue,
    user_name,
    role,
    joined_role,
    task_dates;


-- 2. mv_dm_stock_facility_points -> dm_stock_facility_points
--
-- Only stock versions with BOTH a lat and a lng child row (stock_campaign_field,
-- joined on the version) count, mirroring the ES `exists` guards on
-- Data.additionalDetails.lat / .lng. Without that every facility lacking
-- coordinates would land at (0, 0) -- a real point in the Gulf of Guinea, and
-- a classic way to put phantom warehouses on a map.
--
-- avg() matches the ES `avg` aggregation. For a fixed warehouse every row
-- should carry the same coordinate, so this is de-duplication rather than a
-- genuine average; see the table comment in 07 for what happens if a
-- facility's rows disagree.
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_dm_stock_facility_points
REFRESH EVERY 80 YEAR
TO dm_stock_facility_points
AS
WITH
-- The stock row's coordinates, one row per stock version; only versions with
-- BOTH lat and lng as numbers (a null coordinate has no child row).
stock_coordinates AS (
    SELECT
        id,
        last_modified_time,
        anyIf(value_number, key = 'lat') AS lat,
        anyIf(value_number, key = 'lng') AS lng
    FROM stock_campaign_field FINAL
    WHERE key IN ('lat', 'lng') AND value_type = 'number'
    GROUP BY id, last_modified_time
    HAVING countIf(key = 'lat') = 1 AND countIf(key = 'lng') = 1
)
SELECT
    tenant_id,
    campaign_number,
    hierarchy_type,
    level_one_code,
    level_two_code,
    level_three_code,
    level_four_code,
    level_five_code,
    level_six_code,
    level_seven_code,
    level_eight_code,
    level_nine_code,
    facility_id,
    facility_name,
    facility_type,
    avg(coordinates.lat)                             AS latitude,
    avg(coordinates.lng)                             AS longitude,
    toUInt64(count())                                AS transaction_count
FROM stock_entity AS stock FINAL
INNER JOIN stock_coordinates AS coordinates
    ON  coordinates.id = stock.id
    AND coordinates.last_modified_time = stock.last_modified_time
GROUP BY
    tenant_id,
    campaign_number,
    hierarchy_type,
    level_one_code,
    level_two_code,
    level_three_code,
    level_four_code,
    level_five_code,
    level_six_code,
    level_seven_code,
    level_eight_code,
    level_nine_code,
    facility_id,
    facility_name,
    facility_type;


-- 3. mv_dm_stock_reconciliation -> dm_stock_reconciliation
--
-- argMax on client_last_modified_time takes the LATEST reconciliation per
-- (facility, product) rather than summing every one of them -- the deliberate
-- divergence from the ES config's double-count documented on the table in 07.
-- client_last_modified_time is the right clock here: it is this table's own
-- ReplacingMergeTree version column, and it is what the ES top_hits sorts on.
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_dm_stock_reconciliation
REFRESH EVERY 80 YEAR
TO dm_stock_reconciliation
AS
SELECT
    tenant_id,
    campaign_number,
    hierarchy_type,
    level_one_code,
    level_two_code,
    level_three_code,
    level_four_code,
    level_five_code,
    level_six_code,
    level_seven_code,
    level_eight_code,
    level_nine_code,
    facility_id,
    facility_name,
    product_name,
    toInt64(argMax(physical_count,   client_last_modified_time))   AS physical_count,
    toInt64(argMax(calculated_count, client_last_modified_time))   AS calculated_count,
    toDateTime(intDiv(max(client_last_modified_time), 1000))       AS reconciled_at,
    toUInt64(count())                                              AS reconciliation_count
FROM stock_reconciliation_entity FINAL
GROUP BY
    tenant_id,
    campaign_number,
    hierarchy_type,
    level_one_code,
    level_two_code,
    level_three_code,
    level_four_code,
    level_five_code,
    level_six_code,
    level_seven_code,
    level_eight_code,
    level_nine_code,
    facility_id,
    facility_name,
    product_name;

-- 4. mv_dm_stock_bales -> dm_stock_bales
--
-- Bale scanning per facility and user, for the Kibana ITN inventory page.
-- balesQuantity / actualBaleScans / manualBaleScans come from
-- stock_campaign_field, joined on the stock version; numbers may arrive typed
-- 'number' or as numeric strings.
-- Sierra Leone ITN DSS (2026-12-07): bales received are actualBalesReceived (a number); scanned bales are stored one
-- barcode per numbered key -- baleScannedStock1, baleScannedStock2, ... and baleScannedStockManual1, ... -- so the
-- scanned / manual totals (the DSS's balesScannedStock / baleScannedStockManual) are the COUNT of those keys.
-- Checked in silver 2026-12-07: Gabon carries none of these keys, so Gabon rows are the same as before.
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_dm_stock_bales
REFRESH EVERY 80 YEAR
TO dm_stock_bales
AS
WITH
stock_bale_fields AS (
    SELECT
        id,
        last_modified_time,
        toInt64(sumIf(if(value_type = 'number', value_number, toFloat64OrZero(value_string)), key = 'balesQuantity'))   AS bales_quantity,
        toInt64(sumIf(if(value_type = 'number', value_number, toFloat64OrZero(value_string)), key = 'actualBaleScans')) AS actual_bale_scans,
        toInt64(sumIf(if(value_type = 'number', value_number, toFloat64OrZero(value_string)), key = 'manualBaleScans')) AS manual_bale_scans,
        sumIf(if(value_type = 'number', value_number, toFloat64OrZero(value_string)), key = 'actualBalesReceived') AS actual_bales_received,
        sumIf(if(value_type = 'number', value_number, toFloat64OrZero(value_string)), key = 'balesQuantity')       AS bales_quantity_exact,
        toInt64(countIf(match(key, '^baleScannedStock[0-9]+$')))       AS bales_scanned_stock,
        toInt64(countIf(match(key, '^baleScannedStockManual[0-9]+$'))) AS bale_scanned_stock_manual
    FROM stock_campaign_field FINAL
    WHERE key IN ('balesQuantity', 'actualBaleScans', 'manualBaleScans', 'actualBalesReceived')
       OR match(key, '^baleScannedStock(Manual)?[0-9]+$')
    GROUP BY id, last_modified_time
)
SELECT
    stock.tenant_id        AS tenant_id,
    stock.campaign_number  AS campaign_number,
    stock.hierarchy_type   AS hierarchy_type,
    stock.level_one_code   AS level_one_code,
    stock.level_two_code   AS level_two_code,
    stock.level_three_code AS level_three_code,
    stock.level_four_code  AS level_four_code,
    stock.level_five_code  AS level_five_code,
    stock.level_six_code   AS level_six_code,
    stock.level_seven_code AS level_seven_code,
    stock.level_eight_code AS level_eight_code,
    stock.level_nine_code  AS level_nine_code,
    stock.facility_name    AS facility_name,
    stock.user_name        AS user_name,
    sum(bales.bales_quantity)    AS bales_quantity,
    sum(bales.actual_bale_scans) AS actual_bale_scans,
    sum(bales.manual_bale_scans) AS manual_bale_scans,
    toUInt64(count())            AS transaction_count,
    sum(bales.actual_bales_received)     AS actual_bales_received,
    sum(bales.bales_quantity_exact)      AS bales_quantity_exact,
    sum(bales.bales_scanned_stock)       AS bales_scanned_stock,
    sum(bales.bale_scanned_stock_manual) AS bale_scanned_stock_manual
FROM stock_entity AS stock FINAL
INNER JOIN stock_bale_fields AS bales
    ON  bales.id = stock.id
    AND bales.last_modified_time = stock.last_modified_time
GROUP BY
    tenant_id,
    campaign_number,
    hierarchy_type,
    level_one_code,
    level_two_code,
    level_three_code,
    level_four_code,
    level_five_code,
    level_six_code,
    level_seven_code,
    level_eight_code,
    level_nine_code,
    facility_name,
    user_name;
