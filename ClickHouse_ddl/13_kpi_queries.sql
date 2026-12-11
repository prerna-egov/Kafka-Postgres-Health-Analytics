-- ==========================================================================
-- KPI QUERIES -- "Exsisting KPI" sheet
--
-- One query per KPI defined in KPI/SMC_Campaign_KPI_Framework_updated.xlsx,
-- sheet `Exsisting KPI` (the misspelling is the sheet's own). Each is headed by
-- its sheet row number and KPI Name so it traces back to the source.
--
-- READ-ONLY. Nothing here creates or alters anything; these are the queries a
-- dashboard or BI tool issues against the gold marts in 07-12.
--
-- A KPI that appears on both the National and State Overview pages is written
-- ONCE, with a note giving the boundary column to swap. The marts carry the
-- full level_one_code..level_nine_code path on every row, so the same query
-- serves every level by changing one column:
--
--     National : no boundary predicate
--     State    : WHERE level_two_code   = :state
--     LGA      : GROUP BY level_three_code
--     Ward     : GROUP BY level_four_code      (and so on down the path)
--
-- THREE RULES THAT APPLY TO EVERY QUERY BELOW
--
--   1. Distinct measures are read with uniqExactMerge(<x>_uniq). NEVER
--      sum(<x>_count) -- the _count columns are that row's own value and
--      over-count on any roll-up.
--   2. Targets are read from dm_targets_base with a LEVEL SELECTOR
--      (node_level = N, plus the parent level codes for a cascade). A bare SUM
--      multiplies the total by the depth of the tree.
--   3. Age bands are read-time predicates on age (in MONTHS): 3-11, 12-59 and
--      3-59, where 3-59 is the UNION of the first two, not a third band.
--   4. "Administered" is administration_status IN ('ADMINISTRATION_SUCCESS',
--      'VISITED') with delivered_to = 'INDIVIDUAL' -- the same predicate as
--      mv_dm_campaign_coverage in 08, so these KPIs and that mart agree.
--
-- SPAQ1 / SPAQ2: the sheet names these as products, but product_name in silver
-- holds SP / AQ / Bednet variants, not a SPAQ1/SPAQ2 label. The AGE BAND is
-- used as the proxy throughout -- SPAQ1 = 3-11 months, SPAQ2 = 12-59 months.
-- Substitute a product predicate if a product mapping is introduced.
--
-- FLAGGED KPIs the current marts cannot answer are left as commented stubs in
-- place, each stating why and the smallest change that would unblock it. They
-- are not implemented speculatively.
-- ==========================================================================


-- ==========================================================================
-- PAGE: National   (also State Overview -- see the level note above)
-- ==========================================================================

-- r2 / r27  Total target children (3-59 months)
-- Campaign-wide target. The shallowest level the campaign has is its own
-- declared total; see mv_dm_campaign_coverage in 08 for why min(node_level)
-- rather than a fixed level.
SELECT sum(target_population) AS total_target_children
FROM (
    SELECT target_population, node_level,
           min(node_level) OVER (PARTITION BY tenant_id, campaign_number, target_type) AS root_level
    FROM dm_targets_base
    WHERE target_type = 'INDIVIDUAL'
      AND node_level > 0
      AND campaign_number = {campaign:String}
)
WHERE node_level = root_level;

-- FLAGGED  r6 / r10 / r31 / r35  Total target children (3-11) and (12-59)
--   dm_targets_base has no age dimension -- project_entity carries one
--   overall_target per target_type, not per age band. The 3-59 total above is
--   answerable; the per-band split is not.
--   UNBLOCK: an age-banded target in the source (microplan).

-- r3 / r28  Children administered SPAQ (3-59 months)
SELECT uniqExactMerge(administered_uniq) AS children_administered
FROM dm_smc_administered_base
WHERE administration_status IN ('ADMINISTRATION_SUCCESS', 'VISITED')
  AND delivered_to = 'INDIVIDUAL'
  AND age BETWEEN 3 AND 59
  AND campaign_number = {campaign:String};

-- r7 / r32  Children administered SPAQ1 (3-11 months)
SELECT uniqExactMerge(administered_uniq) AS children_administered_3_11
FROM dm_smc_administered_base
WHERE administration_status IN ('ADMINISTRATION_SUCCESS', 'VISITED')
  AND delivered_to = 'INDIVIDUAL'
  AND age BETWEEN 3 AND 11
  AND campaign_number = {campaign:String};

-- r11 / r36  Children administered SPAQ2 (12-59 months)
SELECT uniqExactMerge(administered_uniq) AS children_administered_12_59
FROM dm_smc_administered_base
WHERE administration_status IN ('ADMINISTRATION_SUCCESS', 'VISITED')
  AND delivered_to = 'INDIVIDUAL'
  AND age BETWEEN 12 AND 59
  AND campaign_number = {campaign:String};

-- r4 / r29  % Children administered SPAQ (3-59 months)
-- Administered / microplan target. NULL rather than 0 when there is no
-- denominator: no target means no rate, not 0%.
SELECT
    administered,
    target,
    round(administered / nullIf(target, 0) * 100, 2) AS pct_administered
FROM
(
    SELECT
        (SELECT uniqExactMerge(administered_uniq)
         FROM dm_smc_administered_base
         WHERE administration_status IN ('ADMINISTRATION_SUCCESS', 'VISITED')
           AND delivered_to = 'INDIVIDUAL'
           AND age BETWEEN 3 AND 59
           AND campaign_number = {campaign:String}) AS administered,
        (SELECT sum(target_population) FROM (
            SELECT target_population, node_level,
                   min(node_level) OVER (PARTITION BY tenant_id, campaign_number, target_type) AS root_level
            FROM dm_targets_base
            WHERE target_type = 'INDIVIDUAL' AND node_level > 0
              AND campaign_number = {campaign:String}
         ) WHERE node_level = root_level) AS target
);

-- FLAGGED  r8 / r12 / r33 / r37  % Children administered SPAQ1 / SPAQ2
--   Numerator is available (r7 / r11), denominator is not -- see the r6/r10
--   flag. Not expressible until targets carry an age band.

-- FLAGGED  r5 / r9 / r13 / r30 / r34 / r38  Total wasted SPAQ blisters
--   The sheet sources wastage from the CDD stock return form. stock_entity
--   .reason carries DAMAGED_IN_* and LOST_IN_* but no wastage category, and
--   there is no CDD-level return feed in silver.
--   UNBLOCK: a wastage reason on the stock source. DAMAGED/LOST are NOT a
--   substitute -- they describe storage and transit loss, not administration
--   wastage, and reporting one as the other would misstate the KPI.

-- FLAGGED  r14 / r15 / r39 / r40  Total redose (SPAQ1) and (SPAQ2)
--   project_task_entity.delivery_comments holds 'REDOSE', but
--   dm_smc_administered_base does not carry that column.
--   UNBLOCK: add delivery_comments (or an is_redose flag) to that mart's grain.

-- r16 / r41  Referred children
SELECT uniqExactMerge(referred_children_uniq) AS referred_children
FROM dm_referral_summary
WHERE campaign_number = {campaign:String};

-- r17 / r42  Total refusals  (consent not given)
SELECT uniqExactMerge(administered_uniq) AS total_refusals
FROM dm_smc_administered_base
WHERE administration_status = 'BENEFICIARY_REFUSED'
  AND campaign_number = {campaign:String};

-- r18 / r43  Ineligible children
SELECT uniqExactMerge(administered_uniq) AS ineligible_children
FROM dm_smc_administered_base
WHERE administration_status = 'INELIGIBLE'
  AND campaign_number = {campaign:String};

-- r19 / r44  Total users created
-- Drop the role predicate for all users; keep it for a single cadre.
-- dm_user_sync is a two-leg mart (src = CREATED | SYNCED); user_name is the
-- key present on both legs (see 14), so distinct users are uniqExactIf on it.
SELECT uniqExactIf(user_name, src = 'CREATED') AS total_users_created
FROM dm_user_sync
WHERE campaign_number = {campaign:String};

-- r20 / r45  Total users synced  (synced at least once)
SELECT uniqExactIf(user_name, src = 'SYNCED') AS total_users_synced
FROM dm_user_sync
WHERE campaign_number = {campaign:String};

-- r21 / r46  % of synced users
SELECT
    uniqExactIf(user_name, src = 'SYNCED')  AS synced,
    uniqExactIf(user_name, src = 'CREATED') AS created,
    round(synced / nullIf(created, 0) * 100, 2) AS pct_synced
FROM dm_user_sync
WHERE campaign_number = {campaign:String};

-- r22 / r53  Campaign summary  (by state, or by LGA on the State page)
-- One row per boundary. Swap level_two_code for level_three_code to get the
-- LGA cut. The "Total SPAQ wasted" column of this table is NOT included -- see
-- the r5 flag.
SELECT
    a.boundary                                                            AS boundary,
    t.target                                                              AS total_target,
    a.administered                                                        AS children_administered,
    round(a.administered / nullIf(t.target, 0) * 100, 2)                  AS pct_administered,
    a.refusals                                                            AS total_refusals,
    a.ineligible                                                          AS total_ineligible,
    r.referred                                                            AS total_referred
FROM
(
    SELECT
        level_two_code AS boundary,
        uniqExactMergeIf(administered_uniq, administration_status IN ('ADMINISTRATION_SUCCESS', 'VISITED') AND delivered_to = 'INDIVIDUAL') AS administered,
        uniqExactMergeIf(administered_uniq, administration_status = 'BENEFICIARY_REFUSED')  AS refusals,
        uniqExactMergeIf(administered_uniq, administration_status = 'INELIGIBLE')           AS ineligible
    FROM dm_smc_administered_base
    WHERE campaign_number = {campaign:String}
    GROUP BY boundary
) AS a
LEFT JOIN
(
    SELECT level_two_code AS boundary, sum(target_population) AS target
    FROM dm_targets_base
    WHERE target_type = 'INDIVIDUAL' AND node_level = 2
      AND campaign_number = {campaign:String}
    GROUP BY boundary
) AS t ON t.boundary = a.boundary
LEFT JOIN
(
    SELECT level_two_code AS boundary, uniqExactMerge(referred_children_uniq) AS referred
    FROM dm_referral_summary
    WHERE campaign_number = {campaign:String}
    GROUP BY boundary
) AS r ON r.boundary = a.boundary
ORDER BY children_administered DESC;


-- ==========================================================================
-- PAGE: Maps
-- ==========================================================================

-- FLAGGED  r24  SPAQ administered -- geo coordinates
-- FLAGGED  r25  SPAQ not administered -- coordinates by reason
--   project_task_entity carries latitude/longitude, but
--   dm_smc_administered_base does not: the mart is an aggregate and a point map
--   needs task-level rows.
--   UNBLOCK: either a point mart at task grain, or read silver directly -- the
--   same call already made for the complaints detail lists (see 09).


-- ==========================================================================
-- PAGE: State Overview   (rows 27-46 are the National set above)
-- ==========================================================================

-- r47 / r55  Coverage of SPAQ administered, by age group per LGA
-- Three series per boundary. 3-59 is the union of the two bands, not a third.
SELECT
    level_three_code AS lga,
    uniqExactMergeIf(administered_uniq, age BETWEEN  3 AND 11) AS age_3_11,
    uniqExactMergeIf(administered_uniq, age BETWEEN 12 AND 59) AS age_12_59,
    uniqExactMergeIf(administered_uniq, age BETWEEN  3 AND 59) AS age_3_59
FROM dm_smc_administered_base
WHERE administration_status IN ('ADMINISTRATION_SUCCESS', 'VISITED')
  AND delivered_to = 'INDIVIDUAL'
  AND campaign_number = {campaign:String}
GROUP BY lga
ORDER BY age_3_59 DESC;

-- FLAGGED  r56  Coverage of SPAQ by age  (% against microplan target by band)
--   Numerator available above; the per-band denominator is not. See r6/r10.

-- r48  Complaints by status
SELECT application_status, sum(complaint_count) AS complaints
FROM dm_complaints_base
WHERE application_status IN ('PENDING_ASSIGNMENT', 'RESOLVED', 'REJECTED')
  AND campaign_number = {campaign:String}
GROUP BY application_status
ORDER BY complaints DESC;

-- r49  Complaints by type
SELECT service_code AS complaint_type, sum(complaint_count) AS complaints
FROM dm_complaints_base
WHERE campaign_number = {campaign:String}
GROUP BY complaint_type
ORDER BY complaints DESC;

-- FLAGGED  r50  Checklists  (supervision checklists filled, per LGA)
--   service_task_entity is empty -- no checklist data in silver. Same reason
--   the Supervision tab and viz 716 were deferred.
--   UNBLOCK: populate the service-task feed.

-- r51  Stock Summary  (state facility level)
-- The sheet's balance is Received + Returned(Unused) - Issued. That exact form
-- is NOT available (see the Returned flag below); this returns the components
-- plus the dashboard's own RECEIVED - DISPATCHED balance.
SELECT
    sumIf(quantity_sum, event_type = 'RECEIVED'   AND reason = 'RECEIVED')  AS received,
    sumIf(quantity_sum, event_type = 'DISPATCHED' AND reason = '')          AS issued,
    sumIf(quantity_sum, event_type = 'RECEIVED'   AND reason = 'RETURNED')  AS returned,
    sumIf(quantity_sum, event_type = 'RECEIVED')
      - sumIf(quantity_sum, event_type = 'DISPATCHED')                      AS balance
FROM dm_stock_transactions
WHERE campaign_number = {campaign:String};

-- FLAGGED  r52  Summary of referred children  (fever, malaria-positive)
--   "Children referred due to fever" and "tested +ve for malaria" come from
--   checklist attributes (service_task_entity, empty) and referral reason
--   fields silver does not carry. Total referred and present-at-facility ARE
--   available -- see the Referral page.


-- ==========================================================================
-- PAGE: Administration
-- ==========================================================================

-- r55  SPAQ administered by age  -- see r47 above (same query, LGA grain).

-- FLAGGED  r57 / r58  Total redose (SPAQ1) / (SPAQ2), by reason for redose
--   Needs both the redose flag (see r14) AND a redose reason, which silver
--   does not carry at all.

-- FLAGGED  r59  SPAQ wasted  (SPAQ1, SPAQ2 and total, per LGA)
--   See the r5 flag -- no wastage category in the stock source.

-- r60  Total refusals  (households that did not provide consent)
-- NOTE: the sheet counts HOUSEHOLDS; dm_smc_administered_base is beneficiary
-- grain and carries no household id, so this counts refused BENEFICIARIES.
-- A household-level refusal count would need household_id on that mart.
SELECT
    level_three_code AS lga,
    uniqExactMerge(administered_uniq) AS refusals
FROM dm_smc_administered_base
WHERE administration_status = 'BENEFICIARY_REFUSED'
  AND campaign_number = {campaign:String}
GROUP BY lga
ORDER BY refusals DESC;

-- r61  Summary of SPAQ administered
-- Target group, total ineligible and % ineligible are available. The four
-- redose and wasted columns are NOT -- see the r14 and r5 flags.
SELECT
    level_three_code AS lga,
    uniqExactMergeIf(administered_uniq, administration_status IN ('ADMINISTRATION_SUCCESS', 'VISITED') AND delivered_to = 'INDIVIDUAL') AS target_group_administered,
    uniqExactMergeIf(administered_uniq, administration_status = 'INELIGIBLE') AS total_ineligible,
    round(
        uniqExactMergeIf(administered_uniq, administration_status = 'INELIGIBLE')
        / nullIf(uniqExactMerge(administered_uniq), 0) * 100, 2) AS pct_ineligible
FROM dm_smc_administered_base
WHERE campaign_number = {campaign:String}
GROUP BY lga
ORDER BY target_group_administered DESC;


-- ==========================================================================
-- PAGE: Inventory
-- ==========================================================================

-- FLAGGED (applies to r51 and r63-r68)  Returned (Unused) vs Returned (Partial)
--   stock_entity.reason carries a single 'RETURNED' with no unused/partial
--   split, so the sheet's balance formula Received + Returned(Unused) - Issued
--   cannot be computed as specified. The queries here return the components and
--   the RECEIVED - DISPATCHED balance the dashboard itself uses.
--   UNBLOCK: split the returned reason at source.

-- r63 / r64  Stock summary by LGA  (per product; SPAQ1/SPAQ2 via product_name)
SELECT
    level_three_code AS lga,
    product_name,
    sumIf(quantity_sum, event_type = 'RECEIVED'   AND reason = 'RECEIVED') AS received,
    sumIf(quantity_sum, event_type = 'DISPATCHED' AND reason = '')         AS issued,
    sumIf(quantity_sum, event_type = 'RECEIVED'   AND reason = 'RETURNED') AS returned,
    sumIf(quantity_sum, event_type = 'RECEIVED')
      - sumIf(quantity_sum, event_type = 'DISPATCHED')                     AS balance
FROM dm_stock_transactions
WHERE campaign_number = {campaign:String}
GROUP BY lga, product_name
ORDER BY lga, product_name;

-- r65 / r66  Stock summary by health facility
-- LGA / Ward / Health Facility, per product.
SELECT
    level_three_code AS lga,
    level_four_code  AS ward,
    facility_name    AS health_facility,
    product_name,
    sumIf(quantity_sum, event_type = 'RECEIVED'   AND reason = 'RECEIVED') AS received,
    sumIf(quantity_sum, event_type = 'DISPATCHED' AND reason = '')         AS issued,
    sumIf(quantity_sum, event_type = 'RECEIVED'   AND reason = 'RETURNED') AS returned,
    sumIf(quantity_sum, event_type = 'RECEIVED')
      - sumIf(quantity_sum, event_type = 'DISPATCHED')                     AS balance
FROM dm_stock_transactions
WHERE campaign_number = {campaign:String}
GROUP BY lga, ward, health_facility, product_name
ORDER BY lga, ward, health_facility, product_name;

-- FLAGGED  r67 / r68  Stock summary by CDD
--   dm_stock_transactions is keyed to facility, not user. stock_entity carries
--   user_name but the mart does not. "SPAQ consumed" (administered + redose)
--   additionally needs the redose flag -- see r14.
--   UNBLOCK: add user_name to dm_stock_transactions' grain.


-- ==========================================================================
-- PAGE: Supervision
-- ==========================================================================

-- FLAGGED  r70  Checklists submitted, per LGA
-- FLAGGED  r71  Checklist summary by health facility
-- FLAGGED  r72  Checklist summary by supervisor
--   All three read service_task_entity, which is empty. Note also that the
--   legacy ES configs for these compute a bare count with no denominator
--   despite being labelled a completion "rate" -- the intended denominator is
--   an open product question, not just a data gap.
--   UNBLOCK: populate the service-task feed, and define the denominator.


-- ==========================================================================
-- PAGE: Complaints
-- ==========================================================================

-- r74  Complaints by LGA
SELECT level_three_code AS lga, sum(complaint_count) AS complaints
FROM dm_complaints_base
WHERE application_status IN ('PENDING_ASSIGNMENT', 'RESOLVED', 'REJECTED')
  AND campaign_number = {campaign:String}
GROUP BY lga
ORDER BY complaints DESC;

-- r75  Complaints by status, per LGA  (stacked)
SELECT level_three_code AS lga, application_status, sum(complaint_count) AS complaints
FROM dm_complaints_base
WHERE application_status IN ('PENDING_ASSIGNMENT', 'RESOLVED', 'REJECTED')
  AND campaign_number = {campaign:String}
GROUP BY lga, application_status
ORDER BY lga, application_status;

-- r76  Complaints by type, per LGA  (stacked)
SELECT level_three_code AS lga, service_code AS complaint_type, sum(complaint_count) AS complaints
FROM dm_complaints_base
WHERE campaign_number = {campaign:String}
GROUP BY lga, complaint_type
ORDER BY lga, complaint_type;

-- r77  Average complaint resolution time (hours)
-- dm_complaints_resolution holds terminal complaints only, so no status filter
-- is needed or possible here -- that is the point of the separate mart.
SELECT
    level_three_code AS lga,
    sum(resolved_count) AS resolved_or_rejected,
    round(sum(resolved_duration_ms_sum) / nullIf(sum(resolved_count), 0) / 3600000, 2) AS avg_resolution_hours
FROM dm_complaints_resolution
WHERE campaign_number = {campaign:String}
GROUP BY lga
ORDER BY avg_resolution_hours DESC;

-- r78  Summary of complaint by status, per LGA
SELECT
    level_three_code AS lga,
    sumIf(complaint_count, application_status = 'PENDING_ASSIGNMENT') AS open,
    sumIf(complaint_count, application_status = 'RESOLVED')           AS resolved,
    sumIf(complaint_count, application_status = 'REJECTED')           AS rejected,
    open + resolved + rejected                                        AS registered
FROM dm_complaints_base
WHERE campaign_number = {campaign:String}
GROUP BY lga
ORDER BY registered DESC;

-- r79  Summary of open complaints, by time filed
SELECT
    level_three_code AS lga,
    age_bucket,
    sum(open_count) AS open_complaints
FROM dm_complaints_open_ageing
WHERE campaign_number = {campaign:String}
GROUP BY lga, age_bucket, age_bucket_order
ORDER BY lga, age_bucket_order;


-- ==========================================================================
-- PAGE: Sync
-- ==========================================================================

-- r81 / r82 / r83  CDDs created / synced / % synced
-- r84 / r85 / r86  Facility users, excluding CDDs
-- r87 / r88 / r89  Supervisors
-- One query, one row per role -- role is a grain column on dm_user_sync
-- precisely so these nine metric cards are one read rather than nine.
SELECT
    role,
    uniqExactIf(user_name, src = 'CREATED') AS created,
    uniqExactIf(user_name, src = 'SYNCED')  AS synced,
    round(synced / nullIf(created, 0) * 100, 2) AS pct_synced
FROM dm_user_sync
WHERE campaign_number = {campaign:String}
GROUP BY role
ORDER BY created DESC;

-- FLAGGED  r90  CDD sync by hours  (histogram, last 24h)
-- FLAGGED  r91  CDD sync per health facility  (per-CDD record counts)
--   dm_user_sync stores distinct-user aggregate states, not per-user sync
--   events, so an hourly histogram and a per-user record count are not
--   derivable from it. r91 also wants CDDs with zero records, which a mart
--   built from record tables cannot produce by construction.
--   UNBLOCK: a per-user sync fact (user, timestamp, records) plus the staff
--   roster as the outer side of the join.


-- ==========================================================================
-- PAGE: Referral
-- ==========================================================================

-- r93  Summary of referred children, per LGA
-- Total referred and total present at the health facility are available. The
-- fever and malaria-positive columns are NOT -- see the r52 flag.
--
-- NOTE the two measures are different units by design: referred is DISTINCT
-- children, present-at-facility is RECORDS. Their ratio can exceed 100% when
-- one child attends twice, which is why they are not reconciled in the mart.
SELECT
    level_three_code AS lga,
    uniqExactMerge(referred_children_uniq) AS children_referred,
    sum(hf_referral_records)               AS present_at_health_facility
FROM dm_referral_summary
WHERE campaign_number = {campaign:String}
GROUP BY lga
ORDER BY children_referred DESC;

-- FLAGGED  r94  Summary of referred children by health facility
--   dm_referral_summary is boundary-grained; the health-facility dimension is
--   not carried. The fever / malaria / ADRS columns are separately blocked.
--   UNBLOCK: add the facility id to that mart's grain.

-- FLAGGED  r95  Summary of referrals due to ADRS
--   Needs the adverse-drug-reaction categories (vomiting, abdominal pain, skin
--   reaction, weakness, other) from the health-facility referral form. Silver
--   carries the referral records but not those reason fields.


-- ==========================================================================
-- PAGE: CDD team performance
-- ==========================================================================

-- FLAGGED  r97  Average successful administration per CDD, per LGA
-- FLAGGED  r98  Aggregated summary report  (assigned target vs administered)
-- FLAGGED  r99  CDD team performance  (per-CDD assigned target vs administered)
--   All three divide by an ASSIGNED TARGET PER CDD. Targets exist per boundary
--   node, not per worker, so the denominator does not exist at this grain.
--   The numerator side is available: successful administrations per boundary
--   from dm_smc_administered_base, and staff counts per role from
--   dm_user_sync -- an administrations-per-head figure is computable, but it is
--   NOT the KPI as specified and is deliberately not presented as one.
--   UNBLOCK: a per-CDD target assignment in the source.


-- ============================================================================
-- SYNC KPI QUERIES
-- ============================================================================
-- Counts are NOT pre-aggregated in the marts: the user is in the grain and the
-- distinct count happens here. uniqExact() is therefore exact at any level --
-- campaign, LGA, health facility -- with no double counting.
--
-- NEVER use sum() on a user count from dm_user_sync. Summing distinct counts
-- across boundary cells over-reports: measured 9 synced distributors against a
-- true 3 on unified-dev.
--
-- Filter on campaign_number, never campaign_id -- campaign_id is hardcoded ''
-- by the transformation DAGs and matches nothing.
-- ============================================================================


-- 0. WHICH level_N_code IS THE HEALTH FACILITY?
-- Run this first per hierarchy_type; the answer drives which level column the
-- facility-grain reads below should group on. The mapping is NOT global -- a
-- health facility sits at a different depth per hierarchy.
-- NOTE: boundary_hierarchy_dim (06) is not deployed on the cluster and nothing
-- in this repo populates it yet, so this query fails / returns nothing there.
-- Until it is loaded, take the facility level from the known hierarchy.
SELECT hierarchy_type, level, boundary_type, parent_boundary_type
FROM boundary_hierarchy_dim FINAL
WHERE tenant_id = {tenant_id:String}
ORDER BY hierarchy_type, level;


-- ============================================================================
-- KPIs 1-9  metric cards
-- ============================================================================

-- 1/2/3  Total CDDs created | synced | % synced
SELECT uniqExactIf(user_name, src = 'CREATED') AS users_created,
       uniqExactIf(user_name, src = 'SYNCED')  AS users_synced,
       round(100 * uniqExactIf(user_name, src = 'SYNCED')
                 / nullIf(uniqExactIf(user_name, src = 'CREATED'), 0), 2) AS pct_synced
FROM analytics.dm_user_sync
WHERE campaign_number = {campaign_number:String}
  AND role = 'DISTRIBUTOR';

-- 4/5/6  Facility users (excludes CDDs by definition -- separate role)
SELECT uniqExactIf(user_name, src = 'CREATED') AS users_created,
       uniqExactIf(user_name, src = 'SYNCED')  AS users_synced,
       round(100 * uniqExactIf(user_name, src = 'SYNCED')
                 / nullIf(uniqExactIf(user_name, src = 'CREATED'), 0), 2) AS pct_synced
FROM analytics.dm_user_sync
WHERE campaign_number = {campaign_number:String}
  AND role = 'WAREHOUSE_MANAGER';

-- 7/8/9  Supervisors -- four roles, aggregated
SELECT uniqExactIf(user_name, src = 'CREATED') AS users_created,
       uniqExactIf(user_name, src = 'SYNCED')  AS users_synced,
       round(100 * uniqExactIf(user_name, src = 'SYNCED')
                 / nullIf(uniqExactIf(user_name, src = 'CREATED'), 0), 2) AS pct_synced
FROM analytics.dm_user_sync
WHERE campaign_number = {campaign_number:String}
  AND role IN ('NATIONAL_SUPERVISOR','PROVINCIAL_SUPERVISOR',
               'DISTRICT_SUPERVISOR','TEAM_SUPERVISOR');

-- All nine cards in one read, one row per cadre
SELECT role,
       uniqExactIf(user_name, src = 'CREATED') AS users_created,
       uniqExactIf(user_name, src = 'SYNCED')  AS users_synced,
       round(100 * uniqExactIf(user_name, src = 'SYNCED')
                 / nullIf(uniqExactIf(user_name, src = 'CREATED'), 0), 2) AS pct_synced
FROM analytics.dm_user_sync
WHERE campaign_number = {campaign_number:String}
GROUP BY role
ORDER BY users_created DESC;

-- Same, broken down by boundary. Substitute the level from query 0.
SELECT level_three_code AS boundary_code, role,
       uniqExactIf(user_name, src = 'CREATED') AS users_created,
       uniqExactIf(user_name, src = 'SYNCED')  AS users_synced
FROM analytics.dm_user_sync
WHERE campaign_number = {campaign_number:String}
  AND hierarchy_type  = {hierarchy_type:String}
GROUP BY boundary_code, role
ORDER BY boundary_code, role;


-- ============================================================================
-- KPI 10  CDD sync by hours (histogram, last 24h)
-- ============================================================================
SELECT synced_hour,
       uniqExact(user_name) AS cdds_synced,
       sum(records)         AS records_synced
FROM analytics.dm_cdd_sync_hourly
WHERE campaign_number = {campaign_number:String}
  AND role = 'DISTRIBUTOR'
  AND synced_hour >= now() - INTERVAL 24 HOUR
GROUP BY synced_hour
ORDER BY synced_hour;

-- Same histogram scoped to one boundary. Substitute the level from query 0.
SELECT synced_hour, uniqExact(user_name) AS cdds_synced, sum(records) AS records_synced
FROM analytics.dm_cdd_sync_hourly
WHERE campaign_number  = {campaign_number:String}
  AND role             = 'DISTRIBUTOR'
  AND hierarchy_type   = {hierarchy_type:String}
  AND level_three_code = {boundary_code:String}
  AND synced_hour >= now() - INTERVAL 24 HOUR
GROUP BY synced_hour
ORDER BY synced_hour;


-- ============================================================================
-- KPI 11  CDD sync per health facility
-- ============================================================================
SELECT
    maxIf(level_three_code, src = 'CREATED') AS health_facility,
    maxIf(name_of_user,     src = 'CREATED') AS cdd_name,
    sumIf(records,          src = 'SYNCED')  AS total_records_synced
FROM analytics.dm_user_sync
WHERE campaign_number = {campaign_number:String}
  AND hierarchy_type  = {hierarchy_type:String}
GROUP BY user_name
HAVING maxIf(role, src = 'CREATED') = 'DISTRIBUTOR'
ORDER BY health_facility, total_records_synced DESC, cdd_name;

SELECT count() AS synced_users_not_in_roster,
       sum(recs) AS orphan_records
FROM
(
    SELECT user_name,
           sumIf(records, src = 'SYNCED') AS recs,
           countIf(src = 'CREATED')       AS has_roster_row
    FROM analytics.dm_user_sync
    WHERE campaign_number = {campaign_number:String}
    GROUP BY user_name
)
WHERE has_roster_row = 0 AND recs > 0;

-- ============================================================================
-- REFERRAL KPIs
-- ============================================================================
-- Marts: dm_referral_by_facility | dm_referral_by_symptom | dm_hf_checklist_outcome
--
-- The checklist mart carries ALL checklists (no HF_RF filter), so every read
-- below pins checklist_name itself. That also means KPI 3 works the day
-- HF_RF_DRUG_SE data appears, with no mart change.
--
-- Substitute the health-facility level from boundary_hierarchy_dim (06); it is
-- not the same level_N_code for every hierarchy_type. level_three_code is used
-- below as the placeholder.
--
-- MEASURES COME FROM THREE DIFFERENT TABLES AND DO NOT RECONCILE:
--   children_referred        <- referral_entity      (CDD raised the referral)
--   children_present_at_hf   <- hf_referral_entity   (HF recorded an arrival)
--   tested_positive_malaria  <- service_task         (HF_RF_FEVER checklist)
-- Nothing links a specific referral to a specific HF arrival, so
-- present/referred can exceed 100%. This is inherited from the DSS charts.
--
-- CYCLE: cycle_index is now in every mart's grain. Omit it from a GROUP BY to
-- get campaign-to-date, or pin it for a single cycle. EXCEPT for
-- children_referred -- see the warning on KPI 1.
-- ============================================================================


-- ============================================================================
-- FOCUSED QUERIES BY MART
--
-- Separate, single-source queries for each supplementary mart instead of
-- complex UNIONs. Each query is optimized for its specific data source.
--
-- For dm_referral_summary (unified referral KPIs), use separate queries.
-- For dm_referral_by_facility (facility drill-downs), use KPI r94 below.
-- For dm_referral_by_symptom (symptom breakdowns), use KPI r52 / r95 below.
-- For dm_hf_checklist_outcome (supervision KPIs), use KPI r70 / r71 / r72 below.
-- ============================================================================


-- ============================================================================
-- dm_referral_by_facility QUERIES
-- ============================================================================

-- KPI r94: Summary of referred children by health facility
-- Grain: health facility (level_three_code), facility_name, facility_id
SELECT
    level_three_code,
    facility_id,
    facility_name,
    level_two_code AS lga_code,
    sum(children_referred) AS children_referred
FROM dm_referral_by_facility
WHERE campaign_number = {campaign_number:String}
  AND hierarchy_type  = {hierarchy_type:String}
GROUP BY level_three_code, facility_id, facility_name, level_two_code
ORDER BY children_referred DESC;


-- Facility-level referral trends by cycle
SELECT
    facility_id,
    facility_name,
    cycle_index,
    sum(children_referred) AS children_referred
FROM dm_referral_by_facility
WHERE campaign_number = {campaign_number:String}
  AND hierarchy_type  = {hierarchy_type:String}
GROUP BY facility_id, facility_name, cycle_index
ORDER BY facility_id, cycle_index;


-- ============================================================================
-- dm_referral_by_symptom QUERIES
-- ============================================================================

-- KPI r52: Children referred due to fever
SELECT
    level_three_code,
    sumIf(referrals, upper(symptom) IN ('FEVER', 'SICK,FEVER')) AS referred_due_to_fever,
    sum(referrals) AS total_referrals
FROM dm_referral_by_symptom
WHERE campaign_number = {campaign_number:String}
  AND hierarchy_type  = {hierarchy_type:String}
GROUP BY level_three_code
ORDER BY referred_due_to_fever DESC;


-- KPI r95: Summary of referrals due to ADRS (by health facility)
SELECT
    level_three_code,
    sumIf(referrals, startsWith(upper(symptom), 'DRUG_SE')) AS referred_due_to_adrs,
    sum(referrals) AS total_referrals
FROM dm_referral_by_symptom
WHERE campaign_number = {campaign_number:String}
  AND hierarchy_type  = {hierarchy_type:String}
GROUP BY level_three_code
ORDER BY referred_due_to_adrs DESC;


-- Symptom breakdown by boundary (LGA level)
SELECT
    level_two_code AS lga_code,
    symptom,
    sum(referrals) AS referral_count
FROM dm_referral_by_symptom
WHERE campaign_number = {campaign_number:String}
  AND hierarchy_type  = {hierarchy_type:String}
GROUP BY level_two_code, symptom
ORDER BY lga_code, referral_count DESC;


-- ============================================================================
-- dm_hf_checklist_outcome QUERIES
-- ============================================================================

-- KPI r70: Checklists submitted by type
SELECT
    checklist_name,
    level_two_code AS lga_code,
    sum(checklists) AS checklists_submitted
FROM dm_hf_checklist_outcome
WHERE campaign_number = {campaign_number:String}
  AND hierarchy_type  = {hierarchy_type:String}
GROUP BY checklist_name, level_two_code
ORDER BY checklist_name, checklists_submitted DESC;


-- KPI r71: Checklist summary by health facility
SELECT
    level_three_code,
    checklist_name,
    sum(checklists) AS checklists_submitted
FROM dm_hf_checklist_outcome
WHERE campaign_number = {campaign_number:String}
  AND hierarchy_type  = {hierarchy_type:String}
  AND role IN ('HEALTH_FACILITY_WORKER', 'HEALTH_FACILITY_SUPERVISOR')
GROUP BY level_three_code, checklist_name
ORDER BY level_three_code, checklists_submitted DESC;


-- KPI r72: Checklist summary by supervisor
SELECT
    role,
    checklist_name,
    sum(checklists) AS checklists_submitted
FROM dm_hf_checklist_outcome
WHERE campaign_number = {campaign_number:String}
  AND hierarchy_type  = {hierarchy_type:String}
GROUP BY role, checklist_name
ORDER BY checklist_name, checklists_submitted DESC;


-- KPI r809: Tested positive for malaria
SELECT
    level_three_code,
    sumIf(checklists, upper(value) = 'POSITIVE') AS tested_positive_malaria
FROM dm_hf_checklist_outcome
WHERE campaign_number = {campaign_number:String}
  AND hierarchy_type  = {hierarchy_type:String}
  AND checklist_name  = 'HF_RF_FEVER'
  AND role IN ('HEALTH_FACILITY_WORKER', 'HEALTH_FACILITY_SUPERVISOR')
  AND attribute_code  = 'malariaTest'
GROUP BY level_three_code
ORDER BY tested_positive_malaria DESC;


-- KPI r95 ADRS breakdown: Referrals due to ADRS by reaction type
-- Source: HF_RF_DRUG_SE checklist, attribute adverseReactions
-- The five reaction types: VOMITING, ABDOMINAL_PAIN, SKIN_REACTION, WEAKNESS, OTHER
-- (OTHER is a residual for reactions not in the named four)
SELECT
    level_three_code,
    sumIf(checklists, upper(value) = 'VOMITING')       AS vomiting,
    sumIf(checklists, upper(value) = 'ABDOMINAL_PAIN') AS abdominal_pain,
    sumIf(checklists, upper(value) = 'SKIN_REACTION')  AS skin_reaction,
    sumIf(checklists, upper(value) = 'WEAKNESS')       AS weakness,
    sum(checklists) - sumIf(checklists, upper(value) IN
        ('VOMITING', 'ABDOMINAL_PAIN', 'SKIN_REACTION', 'WEAKNESS')) AS other
FROM dm_hf_checklist_outcome
WHERE campaign_number = {campaign_number:String}
  AND hierarchy_type  = {hierarchy_type:String}
  AND checklist_name  = 'HF_RF_DRUG_SE'
GROUP BY level_three_code
ORDER BY (vomiting + abdominal_pain + skin_reaction + weakness + other) DESC;


-- ============================================================================
-- DIAGNOSTICS -- run these when a KPI reads zero
-- ============================================================================

-- Which checklists exist at all? HF_RF_FEVER / HF_RF_DRUG_SE absent => KPIs
-- 1.4, 2.5 and 3 are blocked by missing source data, not by the queries.
SELECT checklist_name, uniqExact(attribute_code) AS attribute_codes,
       sum(checklists) AS checklists
FROM dm_hf_checklist_outcome
GROUP BY checklist_name ORDER BY checklists DESC;

-- The symptom vocabulary actually present. The KPI literals are FEVER, SICK,
-- 'SICK,FEVER' and DRUG_SE_*; anything else is uncounted by KPI 2.
SELECT symptom, sum(referrals) AS referrals
FROM dm_referral_by_symptom
GROUP BY symptom ORDER BY referrals DESC;

-- Cycle coverage per mart. A blank cycle_index is its own bucket, so pinning a
-- cycle silently excludes those rows.
-- Wrapped so the ORDER BY applies to the whole UNION, not only its last branch.
SELECT *
FROM
(
    SELECT 'referral' AS mart, cycle_index, sum(children_referred) AS measure
    FROM analytics.mart_referral GROUP BY cycle_index
    UNION ALL
    SELECT 'hf_referral', cycle_index, sum(referrals)
    FROM analytics.mart_hf_referral GROUP BY cycle_index
    UNION ALL
    SELECT 'checklist', cycle_index, sum(checklists)
    FROM analytics.mart_hf_checklist_outcome GROUP BY cycle_index
)
ORDER BY mart, cycle_index;


-- ============================================================================
-- ITN CAMPAIGN DASHBOARD KPI QUERIES
-- ============================================================================
-- KPIs 1-49 of the ITN campaign dashboards, numbered as in the KPI doc
-- (https://claude.ai/artifact/KqTA7LAcrYyhrj36YV8mto). Parameters:
-- {campaign_number:String}, {province:String} (a level_two_code),
-- {product_name:String}, {from_date:Date}, {to_date:Date}. Queries cut by
-- district; the dashboard does the ratios.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- HOUSEHOLD REGISTRATION
-- ----------------------------------------------------------------------------
-- dm_household_registry: one row per household; event_date = last edit day;
-- deleted households are kept.

-- KPI 1  Households registered
-- dm_household_registry: count of households.
SELECT level_three_code AS district,
       uniqExact(household_id) AS households_registered
FROM dm_household_registry
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
GROUP BY district
ORDER BY district;

-- KPI 2  Household registration coverage %
-- households registered / household target.
SELECT district,
       registered.households_registered,
       target.household_target
FROM
(
    SELECT level_three_code AS district,
           uniqExact(household_id) AS households_registered
    FROM dm_household_registry
    WHERE campaign_number = {campaign_number:String}
      AND level_two_code  = {province:String}
    GROUP BY district
) AS registered
FULL OUTER JOIN
(
    SELECT level_three_code AS district,
           sum(target_population) AS household_target
    FROM dm_targets_base
    WHERE campaign_number = {campaign_number:String}
      AND target_type     = 'HOUSEHOLD'
      AND node_level      = 3
      AND level_two_code  = {province:String}
    GROUP BY district
) AS target USING (district)
ORDER BY district;

-- KPI 3  Population registered (people in registered households)
-- dm_household_registry: households and the people in them.
SELECT level_three_code AS district,
       uniqExact(household_id) AS households_registered,
       sum(member_count)       AS people_in_registered_households
FROM dm_household_registry
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
GROUP BY district
ORDER BY district;

-- KPI 4  Population registration coverage %
-- people in registered households / population target.
SELECT district,
       registered.people_in_registered_households,
       target.population_target
FROM
(
    SELECT level_three_code AS district,
           sum(member_count) AS people_in_registered_households
    FROM dm_household_registry
    WHERE campaign_number = {campaign_number:String}
      AND level_two_code  = {province:String}
    GROUP BY district
) AS registered
FULL OUTER JOIN
(
    SELECT level_three_code AS district,
           sum(target_population) AS population_target
    FROM dm_targets_base
    WHERE campaign_number = {campaign_number:String}
      AND target_type     = 'INDIVIDUAL'
      AND node_level      = 3
      AND level_two_code  = {province:String}
    GROUP BY district
) AS target USING (district)
ORDER BY district;

-- KPI 5  Average household size
-- people / households, both from the KPI 3 query.

-- KPI 6  Households registered per registrar (CDD)
-- dm_household_registry: households per registering user.
SELECT user_name,
       any(name_of_user) AS registrar_name,
       count()           AS households_registered
FROM dm_household_registry
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
GROUP BY user_name
ORDER BY households_registered DESC;

-- KPI 7  Households registered per day vs plan
-- households per day (the dashboard adds them up) vs target per day.
-- Actual: households registered each day (the dashboard adds them up)
SELECT event_date,
       uniqExact(household_id) AS households_registered
FROM dm_household_registry
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
GROUP BY event_date
ORDER BY event_date;

-- Plan: daily target and campaign dates
SELECT sum(target_per_day) AS households_target_per_day,
       min(start_date)     AS start_date,
       max(end_date)       AS end_date
FROM dm_targets_base
WHERE campaign_number = {campaign_number:String}
  AND target_type     = 'HOUSEHOLD'
  AND node_level      = 2
  AND level_two_code  = {province:String};

-- ----------------------------------------------------------------------------
-- TARGETS
-- ----------------------------------------------------------------------------
-- dm_targets_base: always filter ONE node_level. HOUSEHOLD / INDIVIDUAL /
-- PRODUCT = household / population / net target.

-- KPI 8-10 and 12  Household, population and net targets, and campaign dates
-- dm_targets_base: target per type at one level, plus campaign dates.
SELECT level_two_code AS province,
       target_type,
       sum(target_population) AS overall_target,
       sum(target_per_day)    AS target_per_day,
       min(start_date)        AS start_date,
       max(end_date)          AS end_date
FROM dm_targets_base
WHERE campaign_number = {campaign_number:String}
  AND node_level      = 2
  AND target_type IN ('HOUSEHOLD', 'INDIVIDUAL', 'PRODUCT')
GROUP BY province, target_type
ORDER BY province, target_type;

-- KPI 11  Target for a chosen date range
-- target per day x days in the range.
SELECT target_type,
       sum(target_per_day) AS target_per_day,
       dateDiff('day', {from_date:Date}, {to_date:Date}) + 1 AS days_in_range
FROM dm_targets_base
WHERE campaign_number = {campaign_number:String}
  AND node_level      = 2
  AND level_two_code  = {province:String}
  AND target_type IN ('HOUSEHOLD', 'INDIVIDUAL', 'PRODUCT')
GROUP BY target_type;

-- ----------------------------------------------------------------------------
-- NET DISTRIBUTION
-- ----------------------------------------------------------------------------
-- dm_itn_household_deliveries holds household tasks only; net deliveries are
-- the is_delivered rows.

-- KPI 13  Nets distributed
-- dm_itn_household_deliveries: nets on delivered household tasks.
SELECT level_three_code AS district,
       sum(quantity_sum) AS nets_distributed
FROM dm_itn_household_deliveries
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
  AND is_delivered
GROUP BY district
ORDER BY district;

-- KPI 14  Net distribution coverage %
-- nets distributed / net target.
SELECT district,
       given.nets_distributed,
       target.nets_target
FROM
(
    SELECT level_three_code AS district,
           sum(quantity_sum) AS nets_distributed
    FROM dm_itn_household_deliveries
    WHERE campaign_number = {campaign_number:String}
      AND level_two_code  = {province:String}
      AND is_delivered
    GROUP BY district
) AS given
FULL OUTER JOIN
(
    SELECT level_three_code AS district,
           sum(target_population) AS nets_target
    FROM dm_targets_base
    WHERE campaign_number = {campaign_number:String}
      AND target_type     = 'PRODUCT'
      AND node_level      = 3
      AND level_two_code  = {province:String}
    GROUP BY district
) AS target USING (district)
ORDER BY district;

-- KPI 15  Households that received nets
-- delivery records and distinct households; charts use either.
SELECT level_three_code AS district,
       sum(task_rows)                  AS delivery_records,
       uniqExactMerge(households_uniq) AS households_received_nets
FROM dm_itn_household_deliveries
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
  AND is_delivered
GROUP BY district
ORDER BY district;

-- KPI 16  Household distribution coverage %
-- households that received nets / household target.
SELECT district,
       reached.households_received_nets,
       target.household_target
FROM
(
    SELECT level_three_code AS district,
           uniqExactMerge(households_uniq) AS households_received_nets
    FROM dm_itn_household_deliveries
    WHERE campaign_number = {campaign_number:String}
      AND level_two_code  = {province:String}
      AND is_delivered
    GROUP BY district
) AS reached
FULL OUTER JOIN
(
    SELECT level_three_code AS district,
           sum(target_population) AS household_target
    FROM dm_targets_base
    WHERE campaign_number = {campaign_number:String}
      AND target_type     = 'HOUSEHOLD'
      AND node_level      = 3
      AND level_two_code  = {province:String}
    GROUP BY district
) AS target USING (district)
ORDER BY district;

-- KPI 17  Closed households (no delivery)
-- household tasks with status CLOSED_HOUSEHOLD.
SELECT level_three_code AS district,
       sum(task_rows) AS closed_households
FROM dm_itn_household_deliveries
WHERE campaign_number       = {campaign_number:String}
  AND level_two_code        = {province:String}
  AND administration_status = 'CLOSED_HOUSEHOLD'
GROUP BY district
ORDER BY district;

-- KPI 18  Daily progress vs daily target
-- per day: visits, nets, people covered, closed households vs daily targets.
-- Actual, per day (households_visited counts every household task).
SELECT event_date,
       sum(task_rows)                                               AS households_visited,
       sumIf(quantity_sum, is_delivered)                            AS nets_distributed,
       sumIf(member_count_sum, is_delivered)                        AS population_covered,
       sumIf(task_rows, administration_status = 'CLOSED_HOUSEHOLD') AS closed_households
FROM dm_itn_household_deliveries
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
GROUP BY event_date
ORDER BY event_date;

-- Daily targets
SELECT target_type,
       sum(target_per_day) AS target_per_day
FROM dm_targets_base
WHERE campaign_number = {campaign_number:String}
  AND node_level      = 2
  AND level_two_code  = {province:String}
  AND target_type IN ('HOUSEHOLD', 'INDIVIDUAL', 'PRODUCT')
GROUP BY target_type;

-- KPI 19  Nets distributed per day vs plan
-- nets and household deliveries per day vs target per day.
SELECT event_date,
       sum(quantity_sum) AS nets_distributed,
       sum(task_rows)    AS household_deliveries
FROM dm_itn_household_deliveries
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
  AND is_delivered
GROUP BY event_date
ORDER BY event_date;

-- KPI 20  People given nets one by one, per day vs plan
-- Not used for ITN campaigns: nets go to households, not individuals, so the
-- chart is empty. No ITN mart serves it.

-- ----------------------------------------------------------------------------
-- POPULATION COVERED
-- ----------------------------------------------------------------------------
-- member_count_sum counts a household once per delivered task.

-- KPI 21  Population covered (people in households that received nets)
-- member_count_sum on delivered household tasks.
SELECT level_three_code      AS district,
       sum(member_count_sum) AS population_covered
FROM dm_itn_household_deliveries
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
  AND is_delivered
GROUP BY district
ORDER BY district;

-- KPI 22  Population coverage %
-- population covered / population target.
SELECT district,
       covered.population_covered,
       target.population_target
FROM
(
    SELECT level_three_code      AS district,
           sum(member_count_sum) AS population_covered
    FROM dm_itn_household_deliveries
    WHERE campaign_number = {campaign_number:String}
      AND level_two_code  = {province:String}
      AND is_delivered
    GROUP BY district
) AS covered
FULL OUTER JOIN
(
    SELECT level_three_code AS district,
           sum(target_population) AS population_target
    FROM dm_targets_base
    WHERE campaign_number = {campaign_number:String}
      AND target_type     = 'INDIVIDUAL'
      AND node_level      = 3
      AND level_two_code  = {province:String}
    GROUP BY district
) AS target USING (district)
ORDER BY district;

-- KPI 23  Population covered, estimated as nets x 1.8
-- nets distributed x 1.8.
SELECT level_three_code AS district,
       sum(quantity_sum)       AS nets_distributed,
       sum(quantity_sum) * 1.8 AS population_covered_estimate
FROM dm_itn_household_deliveries
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
  AND is_delivered
GROUP BY district
ORDER BY district;

-- KPI 24  Uncovered population
-- population target - nets distributed x 1.8.
SELECT district,
       target.population_target,
       given.population_covered_estimate
FROM
(
    SELECT level_three_code AS district,
           sum(quantity_sum) * 1.8 AS population_covered_estimate
    FROM dm_itn_household_deliveries
    WHERE campaign_number = {campaign_number:String}
      AND level_two_code  = {province:String}
      AND is_delivered
    GROUP BY district
) AS given
FULL OUTER JOIN
(
    SELECT level_three_code AS district,
           sum(target_population) AS population_target
    FROM dm_targets_base
    WHERE campaign_number = {campaign_number:String}
      AND target_type     = 'INDIVIDUAL'
      AND node_level      = 3
      AND level_two_code  = {province:String}
    GROUP BY district
) AS target USING (district)
ORDER BY district;

-- ----------------------------------------------------------------------------
-- STOCK
-- ----------------------------------------------------------------------------
-- Stock marts hold all-time totals at the warehouse's boundary; always filter
-- product_name.

-- KPI 25-26  Stock received, dispatched and in hand
-- dm_stock_balance: received, dispatched, in hand = received - dispatched.
SELECT level_three_code AS district,
       sum(received_qty)   AS stock_received,
       sum(dispatched_qty) AS stock_dispatched,
       sum(net_on_hand)    AS stock_in_hand
FROM dm_stock_balance
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
  AND product_name    = {product_name:String}
GROUP BY district
ORDER BY district;

-- KPI 27  Stock by warehouse
-- dm_stock_transactions: received, dispatched and in hand per warehouse.
SELECT facility_name,
       sumIf(quantity_sum, upper(event_type) = 'RECEIVED')   AS stock_received,
       sumIf(quantity_sum, upper(event_type) = 'DISPATCHED') AS stock_dispatched,
       stock_received - stock_dispatched                     AS stock_in_hand
FROM dm_stock_transactions
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
  AND product_name    = {product_name:String}
GROUP BY facility_name
ORDER BY facility_name;

-- KPI 28  Days stock can last
-- stock in hand / net target per day.
SELECT district,
       stock.stock_in_hand,
       target.nets_target_per_day
FROM
(
    SELECT level_three_code AS district,
           sum(net_on_hand) AS stock_in_hand
    FROM dm_stock_balance
    WHERE campaign_number = {campaign_number:String}
      AND level_two_code  = {province:String}
      AND product_name    = {product_name:String}
    GROUP BY district
) AS stock
FULL OUTER JOIN
(
    SELECT level_three_code AS district,
           sum(target_per_day) AS nets_target_per_day
    FROM dm_targets_base
    WHERE campaign_number = {campaign_number:String}
      AND target_type     = 'PRODUCT'
      AND node_level      = 3
      AND level_two_code  = {province:String}
    GROUP BY district
) AS target USING (district)
ORDER BY district;

-- KPI 29  Required stock and stock status
-- required = net target - nets distributed; status = in hand - required.
SELECT district,
       stock.stock_in_hand,
       target.nets_target,
       given.nets_distributed
FROM
(
    SELECT level_three_code AS district,
           sum(net_on_hand) AS stock_in_hand
    FROM dm_stock_balance
    WHERE campaign_number = {campaign_number:String}
      AND level_two_code  = {province:String}
      AND product_name    = {product_name:String}
    GROUP BY district
) AS stock
FULL OUTER JOIN
(
    SELECT level_three_code AS district,
           sum(target_population) AS nets_target
    FROM dm_targets_base
    WHERE campaign_number = {campaign_number:String}
      AND target_type     = 'PRODUCT'
      AND node_level      = 3
      AND level_two_code  = {province:String}
    GROUP BY district
) AS target USING (district)
FULL OUTER JOIN
(
    SELECT level_three_code AS district,
           sum(quantity_sum) AS nets_distributed
    FROM dm_itn_household_deliveries
    WHERE campaign_number = {campaign_number:String}
      AND level_two_code  = {province:String}
      AND is_delivered
    GROUP BY district
) AS given USING (district)
ORDER BY district;

-- KPI 30  Number of warehouses
-- distinct facilities except 'Monitor Local' (add facility_type != 'STAFF' to drop staff).
SELECT level_three_code AS district,
       uniqExact(facility_id) AS warehouses
FROM dm_stock_transactions
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
  AND facility_type  != 'Monitor Local'
GROUP BY district
ORDER BY district;

-- KPI 31  Excess stock and loss stock
-- on hold: no mart yet; EXCESS / LESS entry types not seen on unified-dev.
SELECT district,
       sumIf(physical_count, stock_entry_type = 'EXCESS') AS excess_stock,
       sumIf(physical_count, stock_entry_type = 'LESS')   AS loss_stock
FROM
(
    SELECT level_three_code AS district,
           physical_count,
           JSONExtractString(
               arrayFirst(field -> JSONExtractString(field, 'key') = 'stockEntryType',
                          JSONExtractArrayRaw(additional_fields, 'fields')),
               'value') AS stock_entry_type
    FROM stock_entity FINAL
    WHERE campaign_number = {campaign_number:String}
      AND level_two_code  = {province:String}
)
GROUP BY district
ORDER BY district;

-- KPI 32  Excess % and loss %
-- KPI 31 / KPI 13; no query of its own.

-- KPI 33  State stock summary (received, issued, returned, balance)
-- receipts by store tier; balance = received - issued + returned.
SELECT level_two_code AS province,
       sumIf(quantity_sum, facility_type = 'Warehouse'    AND upper(event_type) = 'RECEIVED' AND reason != 'RETURNED') AS stock_received,
       sumIf(quantity_sum, facility_type = 'LGA Facility' AND upper(event_type) = 'RECEIVED' AND reason != 'RETURNED') AS stock_issued,
       sumIf(quantity_sum, facility_type = 'Warehouse'    AND upper(event_type) = 'RECEIVED' AND reason = 'RETURNED')  AS stock_returned
FROM dm_stock_transactions
WHERE campaign_number = {campaign_number:String}
GROUP BY province
ORDER BY province;

-- KPI 34  Warehouse map
-- dm_stock_facility_points: warehouse location and record count.
SELECT facility_name,
       facility_type,
       latitude,
       longitude,
       transaction_count
FROM dm_stock_facility_points
WHERE campaign_number = {campaign_number:String};

-- ----------------------------------------------------------------------------
-- USER SYNC
-- ----------------------------------------------------------------------------
-- dm_user_sync: CREATED = staff list, SYNCED = users who sent a record.

-- KPI 35-36  Users created and users synced, by role
-- dm_user_sync: distinct users per role, created and synced.
SELECT role,
       uniqExactIf(user_name, src = 'CREATED') AS users_created,
       uniqExactIf(user_name, src = 'SYNCED')  AS users_synced
FROM dm_user_sync
WHERE campaign_number = {campaign_number:String}
GROUP BY role
ORDER BY role;

-- KPI 37  User sync %
-- users synced / users created.
SELECT level_three_code AS district,
       uniqExactIf(user_name, src = 'CREATED') AS users_created,
       uniqExactIf(user_name, src = 'SYNCED')  AS users_synced
FROM dm_user_sync
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
GROUP BY district
ORDER BY district;

-- KPI 38  User sync summary with all six roles
-- dm_user_sync for the six roles, including LOCAL_MONITOR.
SELECT level_two_code AS province,
       uniqExactIf(user_name, src = 'CREATED') AS users_created,
       uniqExactIf(user_name, src = 'SYNCED')  AS users_synced
FROM dm_user_sync
WHERE campaign_number = {campaign_number:String}
  AND role IN ('DISTRIBUTOR', 'WAREHOUSE_MANAGER', 'LOCAL_MONITOR',
               'NATIONAL_SUPERVISOR', 'PROVINCIAL_SUPERVISOR', 'DISTRICT_SUPERVISOR')
GROUP BY province
ORDER BY province;

-- KPI 39  Active users in the last 3 hours, and last sync per user
-- dm_cdd_sync_hourly: active users, and latest sync per user.
-- Users active in the last 3 hours
SELECT uniqExact(user_name) AS users_active_last_3_hours
FROM dm_cdd_sync_hourly
WHERE campaign_number = {campaign_number:String}
  AND synced_hour >= toStartOfHour(now() - INTERVAL 3 HOUR);

-- Latest sync per user
SELECT user_name,
       role,
       max(synced_hour) AS last_synced_hour,
       sum(records)     AS records_synced
FROM dm_cdd_sync_hourly
WHERE campaign_number = {campaign_number:String}
GROUP BY user_name, role
ORDER BY last_synced_hour DESC;

-- KPI 40  Total records synced
-- task + stock + complaint records, from three marts.
SELECT
    (SELECT sum(task_rows)         FROM dm_itn_household_deliveries WHERE campaign_number = {campaign_number:String}) AS task_records,
    (SELECT sum(transaction_count) FROM dm_stock_transactions       WHERE campaign_number = {campaign_number:String}) AS stock_records,
    (SELECT sum(complaint_count)   FROM dm_complaints_base          WHERE campaign_number = {campaign_number:String}) AS complaint_records;

-- ----------------------------------------------------------------------------
-- COMPLAINTS
-- ----------------------------------------------------------------------------
-- application_status: PENDING_ASSIGNMENT (open), RESOLVED, REJECTED;
-- service_code = complaint type.

-- KPI 41  Complaints by status
-- dm_complaints_base: open, resolved, rejected.
SELECT level_three_code AS district,
       sumIf(complaint_count, application_status = 'PENDING_ASSIGNMENT') AS open,
       sumIf(complaint_count, application_status = 'RESOLVED')           AS resolved,
       sumIf(complaint_count, application_status = 'REJECTED')           AS rejected
FROM dm_complaints_base
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
GROUP BY district
ORDER BY district;

-- KPI 42  Complaints by type
-- complaints per service_code.
SELECT service_code AS complaint_type,
       sum(complaint_count) AS complaints
FROM dm_complaints_base
WHERE campaign_number     = {campaign_number:String}
  AND application_status != ''
GROUP BY complaint_type
ORDER BY complaints DESC;

-- KPI 43  Complaints by area and share of total
-- complaints per area and their share of all.
SELECT level_three_code AS district,
       sum(complaint_count)              AS complaints,
       sum(sum(complaint_count)) OVER () AS total_complaints
FROM dm_complaints_base
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
  AND application_status IN ('PENDING_ASSIGNMENT', 'RESOLVED', 'REJECTED')
GROUP BY district
ORDER BY complaints DESC;

-- KPI 44  Complaints per day
-- complaints per status per day.
SELECT event_date,
       sumIf(complaint_count, application_status = 'PENDING_ASSIGNMENT') AS open,
       sumIf(complaint_count, application_status = 'RESOLVED')           AS resolved,
       sumIf(complaint_count, application_status = 'REJECTED')           AS rejected
FROM dm_complaints_base
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
GROUP BY event_date
ORDER BY event_date;

-- KPI 45  Average time to close a complaint
-- dm_complaints_resolution: hours to close / closed complaints.
SELECT level_two_code AS province,
       sum(resolved_count)                     AS complaints_closed,
       sum(resolved_duration_ms_sum) / 3600000 AS total_hours_to_close
FROM dm_complaints_resolution
WHERE campaign_number = {campaign_number:String}
GROUP BY province
ORDER BY province;

-- KPI 46  Open complaints by age
-- dm_complaints_open_ageing: open complaints per age bucket (aged from filing).
SELECT level_three_code AS district,
       age_bucket,
       sum(open_count) AS open_complaints
FROM dm_complaints_open_ageing
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
GROUP BY district, age_bucket, age_bucket_order
ORDER BY district, age_bucket_order;

-- ----------------------------------------------------------------------------
-- MAPS
-- ----------------------------------------------------------------------------
-- Cells are geohash precision 5 (about 5 km); points at (0, 0) are skipped.

-- KPI 47  Households registered map
-- dm_household_registry: households per cell at the household's location.
SELECT geohashEncode(longitude, latitude, 5) AS map_cell,
       avg(latitude)                         AS centre_latitude,
       avg(longitude)                        AS centre_longitude,
       count()                               AS households_registered
FROM dm_household_registry
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
  AND NOT (latitude = 0 AND longitude = 0)
GROUP BY map_cell;

-- KPI 48  Households that received nets map
-- dm_household_task_locations: households per cell at their task location.
-- Households that received nets map (5 km cells)
SELECT geohashEncode(task_longitude, task_latitude, 5) AS map_cell,
       avg(task_latitude)                              AS centre_latitude,
       avg(task_longitude)                             AS centre_longitude,
       count()                                         AS households_received_nets
FROM dm_household_task_locations
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
  AND received_nets   = 1
GROUP BY map_cell;

-- Household point map: every household with a task, with member totals
SELECT geohashEncode(task_longitude, task_latitude, {precision:UInt8}) AS map_cell,
       avg(task_latitude)                                              AS centre_latitude,
       avg(task_longitude)                                             AS centre_longitude,
       count()                                                         AS households_visited,
       sum(member_count)                                               AS people_visited
FROM dm_household_task_locations
WHERE campaign_number = {campaign_number:String}
GROUP BY map_cell;

-- KPI 49  Households visited, map points by locality
-- dm_household_task_locations: average location and households per locality.
SELECT level_five_code      AS community,
       avg(task_latitude)   AS centre_latitude,
       avg(task_longitude)  AS centre_longitude,
       count()              AS households_visited
FROM dm_household_task_locations
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
GROUP BY community;


-- ============================================================================
-- ITN KPI QUERIES -- "ITN CAMPAIGN EXTENSION - net-distribution-specific KPIs"
-- ============================================================================
-- ITN 1-6 of the ITN extension sheet. Population covered and the maps are
-- dashboard KPIs 21-22 and 47-49 above. {state:String} is a level_two_code;
-- the dashboard does the ratios.
-- ============================================================================


-- ITN 1  Household enumeration coverage = households registered / household target
SELECT level_three_code         AS district,
       count()                  AS households_registered
FROM dm_household_registry
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {state:String}
GROUP BY district
ORDER BY district;

SELECT level_three_code       AS district,
       sum(target_population) AS target_households
FROM dm_targets_base
WHERE campaign_number = {campaign_number:String}
  AND target_type     = 'HOUSEHOLD'
  AND node_level      = 3
  AND level_two_code  = {state:String}
GROUP BY district
ORDER BY district;

-- ITN 1 per enumerator.
SELECT user_name,
       any(name_of_user) AS registrar_name,
       count()           AS households_registered
FROM dm_household_registry
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {state:String}
GROUP BY user_name
ORDER BY households_registered DESC;

-- ITN 2-4  Voucher funnel. Counts household registrations (a household
-- registered twice counts twice).
--   ITN 2  voucher_issued / registered
--   ITN 3  voucher_redeemed / voucher_issued
--   ITN 4  received_nets / registered
SELECT level_three_code                                                  AS district,
       sum(registrations)                                                AS households_registered,
       sumIf(registrations, has_voucher = 1)                             AS households_voucher_issued,
       sumIf(registrations, has_voucher = 1 AND received_nets = 1)       AS households_voucher_redeemed,
       sumIf(registrations, received_nets = 1)                           AS households_received_nets
FROM dm_itn_vouchers
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {state:String}
GROUP BY district
ORDER BY district;

-- ITN 3 trend, by registration day (there is no redemption date).
SELECT event_date                                                  AS day,
       sumIf(registrations, has_voucher = 1)                       AS households_voucher_issued,
       sumIf(registrations, has_voucher = 1 AND received_nets = 1) AS households_voucher_redeemed
FROM dm_itn_vouchers
WHERE campaign_number = {campaign_number:String}
GROUP BY day
ORDER BY day;

-- ITN 2 per enumerator.
SELECT user_name,
       any(name_of_user)                      AS registrar_name,
       sum(registrations)                     AS households_registered,
       sumIf(registrations, has_voucher = 1)  AS households_voucher_issued
FROM dm_itn_vouchers
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {state:String}
GROUP BY user_name
ORDER BY households_registered DESC;


-- FLAGGED  ITN 5  Distribution point functionality: no source has planned
-- points or their status. Stand-in: distributor users rostered vs active.
SELECT level_three_code                         AS district,
       uniqExactIf(user_name, src = 'CREATED')  AS distributors_rostered,
       uniqExactIf(user_name, src = 'SYNCED')   AS distributors_active
FROM dm_user_sync
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {state:String}
  AND role            = 'DISTRIBUTOR'
GROUP BY district
ORDER BY district;


-- ITN 6  Net leakage = (dispatched - distributed - returned) / dispatched.
-- Lost / damaged nets are shown apart.
-- STEP 1: dispatches per store type; pick the last-mile type (each hop is a dispatch).
SELECT facility_type,
       sumIf(quantity_sum, upper(event_type) = 'DISPATCHED' AND reason = '')              AS nets_dispatched,
       sumIf(quantity_sum, upper(event_type) = 'RECEIVED' AND upper(reason) = 'RETURNED') AS nets_returned
FROM dm_stock_transactions
WHERE campaign_number = {campaign_number:String}
  AND product_name    = {product_name:String}
GROUP BY facility_type
ORDER BY facility_type;

-- STEP 2a: stock side per district, last-mile stores only.
SELECT level_three_code AS district,
       sumIf(quantity_sum, upper(event_type) = 'DISPATCHED' AND reason = '')              AS nets_dispatched,
       sumIf(quantity_sum, upper(event_type) = 'RECEIVED' AND upper(reason) = 'RETURNED') AS nets_returned,
       sumIf(quantity_sum, upper(event_type) = 'DISPATCHED'
                           AND (upper(reason) LIKE 'LOST%' OR upper(reason) LIKE 'DAMAGED%')) AS nets_lost_or_damaged
FROM dm_stock_transactions
WHERE campaign_number = {campaign_number:String}
  AND product_name    = {product_name:String}
  AND facility_type   = {last_mile_facility_type:String}
  AND level_two_code  = {state:String}
GROUP BY district
ORDER BY district;

-- STEP 2b: nets handed to households per district.
SELECT level_three_code           AS district,
       sum(quantity_sum) AS nets_distributed
FROM dm_itn_household_deliveries
WHERE campaign_number = {campaign_number:String}
  AND product_name    = {product_name:String}
  AND level_two_code  = {state:String}
  AND is_delivered
GROUP BY district
ORDER BY district;

-- ITN 6 per store and distribution point (nets distributed can't be split by DP).
SELECT facility_name               AS store,
       transacting_facility_name   AS distribution_point,
       sumIf(quantity_sum, upper(event_type) = 'DISPATCHED' AND reason = '')              AS nets_dispatched,
       sumIf(quantity_sum, upper(event_type) = 'RECEIVED' AND upper(reason) = 'RETURNED') AS nets_returned,
       sumIf(quantity_sum, upper(event_type) = 'DISPATCHED'
                           AND (upper(reason) LIKE 'LOST%' OR upper(reason) LIKE 'DAMAGED%')) AS nets_lost_or_damaged
FROM dm_stock_transactions
WHERE campaign_number = {campaign_number:String}
  AND product_name    = {product_name:String}
  AND facility_type   = {last_mile_facility_type:String}
GROUP BY store, distribution_point
HAVING nets_dispatched + nets_returned + nets_lost_or_damaged > 0   -- drops the store's supplier
ORDER BY store, distribution_point;


-- ITN DIAGNOSTICS -- run these when an ITN KPI reads zero

-- Campaigns with vouchers (0 issued = the tag is not captured).
SELECT campaign_number,
       sum(registrations)                      AS households_registered,
       sumIf(registrations, has_voucher = 1)   AS households_voucher_issued,
       sumIf(registrations, received_nets = 1) AS households_received_nets
FROM dm_itn_vouchers
GROUP BY campaign_number
ORDER BY households_registered DESC;

-- Product names on each side of ITN 6 (must match, counted in nets).
SELECT 'stock' AS side, product_name, sum(quantity_sum) AS quantity
FROM dm_stock_transactions
WHERE campaign_number = {campaign_number:String}
GROUP BY product_name
UNION ALL
SELECT 'tasks', product_name, sum(quantity_sum)
FROM dm_itn_household_deliveries
WHERE campaign_number = {campaign_number:String}
  AND is_delivered
GROUP BY product_name;


-- ============================================================================
-- ITN DSS -- BEDNETS-ICCD DASHBOARD QUERIES
-- ============================================================================
-- Dashboards national- / provincial- / district-health-dashboard-bednets-iccd
-- in health-campaign-config branch PROD, egov-dss-dashboards/<tenant>/
-- dashboard-analytics. Three tenants were compared: bo (Borno), gabon and ko
-- (Kogi). The layout is identical; where chart logic differs, bo and gabon
-- agree and ko is the outlier (newer stock model, household coverage on
-- registered households). The queries below follow bo / gabon; ko variants
-- are noted where they differ (D9, D23, D38, D39, D40).
-- D-numbers below; each names the DSS chart id(s) it serves. Where an existing
-- KPI above already answers the chart it is referenced, not repeated.
--
-- BOUNDARY LEVELS. DSS keys -> mart columns (the ko keys; Gabon uses Pays /
-- Regions sanitaires / Departements sanitaires / Formations sanitaire /
-- Villages/quartiers / Spp/Sfd -- confirm the order with boundary_hierarchy_dim):
--   country -> level_one_code     state -> level_two_code     lga -> level_three_code
--   ward    -> level_four_code    community -> level_five_code
--   Distribution Hub -> level_six_code
-- Queries are written for the provincial board ({province} = a level_two_code,
-- rows per lga). The district board is the same query one level down: filter
-- level_three_code = {district:String} and group by level_four_code.
--
-- TARGETS. DSS "exists(<level>) AND NOT exists(<next level>)" is the target row
-- AT that level: dm_targets_base WHERE node_level = <N>. State = 2, lga = 3, ...
--
-- DSS QUIRKS, REPRODUCED ON PURPOSE (the live charts behave this way):
--   * "Households visited" cards and the R&D households charts count
--     REGISTERED households (household index), not household tasks.
--   * The population and nets CARDS sum every household task (no isDelivered
--     filter); the coverage-% cards and the R&D charts use delivered tasks only.
--   * The population HEATMAP (provincial), the district population charts, the
--     uncovered-population chart and the district actual-vs-planned population
--     line estimate people as nets x 1.8, not member_count.
--   * The provincial actual-vs-planned POPULATION line filters
--     deliveredTo = INDIVIDUAL, which is always empty in an ITN campaign. D21
--     uses the district variant (nets x 1.8) instead.
--   * Date ranges: tasks use event_date (task_dates); registrations use
--     registration_date (household.auditDetails.createdTime); complaints use
--     event_date (task_dates), where DSS uses lastModifiedTime -- small drift.
--   * DSS "users created" is value_count(userId) (staff rows); here it is
--     uniqExact(user_name), which does not double-count a user on two projects.
-- Parameters: {campaign_number:String}, {province:String}, {district:String},
-- {from_date:Date}, {to_date:Date}. Ratios are left to the dashboard.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- NATIONAL BOARD
-- ----------------------------------------------------------------------------

-- D1  nationalHouseholdsRegistered / nationalPopulationRegistered
--     (+ numerators of nationalHousehold/PopulationRegisteredCoverage)
SELECT uniqExact(household_id) AS households_registered,
       sum(member_count)       AS population_registered
FROM dm_household_registry
WHERE campaign_number = {campaign_number:String}
  AND level_two_code != ''
  AND registration_date BETWEEN {from_date:Date} AND {to_date:Date};

-- D2  nationalHouseholdTarget / nationalPopulationTarget / nationalITNTarget
--     (+ denominators of every national coverage %): targets at state level.
SELECT target_type,
       sum(target_population) AS target
FROM dm_targets_base
WHERE campaign_number = {campaign_number:String}
  AND node_level      = 2
  AND target_type IN ('HOUSEHOLD', 'INDIVIDUAL', 'PRODUCT')
GROUP BY target_type;

-- D3  nationalPopulationCoveredITNs (+ nationalPopulationCoverageDistribution numerator)
SELECT sum(member_count_sum) AS population_covered
FROM dm_itn_household_deliveries
WHERE campaign_number = {campaign_number:String}
  AND is_delivered
  AND level_two_code != ''
  AND event_date BETWEEN {from_date:Date} AND {to_date:Date};

-- D4  nationalUsersCreated / nationalUsersSynced / nationalUsersSyncedPercent (all roles)
SELECT uniqExactIf(user_name, src = 'CREATED') AS users_created,
       uniqExactIf(user_name, src = 'SYNCED')  AS users_synced
FROM dm_user_sync
WHERE campaign_number = {campaign_number:String}
  AND level_two_code != '';

-- D5  populationCoverageHeatMapNational / householdCoverageHeatMapNational, one row
--     per state; drills (...ProvinceBednetsICCDNational) = same at lga.
--     households_covered = delivered household task rows (DSS value_count(householdId)).
SELECT state,
       actual.population_covered, target.population_target,
       actual.households_covered, target.household_target
FROM
(
    SELECT level_two_code         AS state,
           sum(member_count_sum)  AS population_covered,
           sum(task_rows)         AS households_covered
    FROM dm_itn_household_deliveries
    WHERE campaign_number = {campaign_number:String}
      AND is_delivered
    GROUP BY state
) AS actual
FULL OUTER JOIN
(
    SELECT level_two_code AS state,
           sumIf(target_population, target_type = 'INDIVIDUAL') AS population_target,
           sumIf(target_population, target_type = 'HOUSEHOLD')  AS household_target
    FROM dm_targets_base
    WHERE campaign_number = {campaign_number:String}
      AND node_level      = 2
    GROUP BY state
) AS target USING (state)
ORDER BY state;

-- D6  nationalComplaintsByStatus = KPI 41 without the province filter, grouped by
--     application_status; nationalComplaintsByType = KPI 42.

-- D7  nationalSummaryByState
SELECT state,
       reg.households_registered, reg.people_in_registered,
       tgt.household_target, tgt.itn_target, tgt.start_date, tgt.end_date,
       dlv.households_redeemed, dlv.itns_distributed, dlv.people_in_redeemed,
       dps.total_dps, dps.active_dps
FROM
(
    SELECT level_two_code AS state,
           uniqExact(household_id) AS households_registered,
           sum(member_count)       AS people_in_registered
    FROM dm_household_registry
    WHERE campaign_number = {campaign_number:String}
    GROUP BY state
) AS reg
FULL OUTER JOIN
(
    SELECT level_two_code AS state,
           sumIf(target_population, target_type = 'HOUSEHOLD') AS household_target,
           sumIf(target_population, target_type = 'PRODUCT')   AS itn_target,
           minIf(start_date, target_type = 'HOUSEHOLD')        AS start_date,
           maxIf(end_date,   target_type = 'HOUSEHOLD')        AS end_date
    FROM dm_targets_base
    WHERE campaign_number = {campaign_number:String}
      AND node_level      = 2
    GROUP BY state
) AS tgt USING (state)
FULL OUTER JOIN
(
    SELECT level_two_code AS state,
           sum(task_rows)        AS households_redeemed,
           sum(quantity_sum)     AS itns_distributed,
           sum(member_count_sum) AS people_in_redeemed
    FROM dm_itn_household_deliveries
    WHERE campaign_number = {campaign_number:String}
      AND is_delivered
    GROUP BY state
) AS dlv USING (state)
FULL OUTER JOIN
(
    SELECT level_two_code AS state,
           uniqExactIf(user_name, src = 'CREATED') AS total_dps,
           uniqExactIf(user_name, src = 'SYNCED')  AS active_dps
    FROM dm_user_sync
    WHERE campaign_number = {campaign_number:String}
      AND role = 'DISTRIBUTOR'
    GROUP BY state
) AS dps USING (state)
ORDER BY state;

-- D8  householdPointMap: household task points (DSS clusters geotile cells
--     client-side; the Superset deck.gl layer does the same).
SELECT task_latitude, task_longitude, member_count, user_name, received_nets
FROM dm_household_task_locations
WHERE campaign_number = {campaign_number:String}
  AND event_date BETWEEN {from_date:Date} AND {to_date:Date};

-- ----------------------------------------------------------------------------
-- PROVINCIAL / DISTRICT BOARD -- OVERVIEW
-- ----------------------------------------------------------------------------

-- D9  householdVisitsWithinDateRange / totalVisits / householdVisitsTarget /
--     totalHouseholdCoverage. Visits = registered households (see quirks).
--     Coverage % = households that RECEIVED nets / household target (bo and
--     Gabon); ko instead divides households_visited_total by the target.
SELECT
    (SELECT uniqExactIf(household_id, event_date BETWEEN {from_date:Date} AND {to_date:Date})
     FROM dm_household_registry
     WHERE campaign_number = {campaign_number:String}
       AND level_two_code  = {province:String})             AS households_visited_in_range,
    (SELECT uniqExact(household_id)
     FROM dm_household_registry
     WHERE campaign_number = {campaign_number:String}
       AND level_two_code  = {province:String})             AS households_visited_total,
    (SELECT uniqExactMerge(households_uniq)
     FROM dm_itn_household_deliveries
     WHERE campaign_number = {campaign_number:String}
       AND level_two_code  = {province:String}
       AND is_delivered)                                    AS households_received_nets,   -- coverage-% numerator
    (SELECT sum(target_population)
     FROM dm_targets_base
     WHERE campaign_number = {campaign_number:String}
       AND target_type     = 'HOUSEHOLD'
       AND node_level      = 2
       AND level_two_code  = {province:String})             AS household_target;

-- D10 overviewPopulationCovered / overviewTotalPopulationCovered /
--     overviewPopulationTargeted / overviewPopulationCoverageAchieved
-- D11 distributionsByRange / totalDistributionsTillToday / bednetsTarget /
--     bednetsDistributionCoverage
SELECT
    sumIf(member_count_sum, event_date BETWEEN {from_date:Date} AND {to_date:Date}) AS population_covered_in_range,
    sum(member_count_sum)                                                          AS population_covered_total,
    sumIf(member_count_sum, is_delivered)                                          AS population_covered_delivered,   -- coverage-% numerator
    sumIf(quantity_sum, event_date BETWEEN {from_date:Date} AND {to_date:Date})    AS nets_in_range,
    sum(quantity_sum)                                                              AS nets_total,
    sumIf(quantity_sum, is_delivered)                                              AS nets_delivered                  -- coverage-% numerator
FROM dm_itn_household_deliveries
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String};
--     Targets: D2 with level_two_code = {province:String} (INDIVIDUAL, PRODUCT).

-- D12 totalExcessStock / totalLossStock / excessStockPercentage / lossStockPercentage
--     (supersedes KPI 31). Denominator = nets_total from D11.
SELECT sumIf(quantity_sum, stock_entry_type = 'EXCESS') AS excess_stock,
       sumIf(quantity_sum, stock_entry_type = 'LESS')   AS loss_stock
FROM dm_stock_transactions
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String};

-- D13 totalComplaintsRegistered (donut by status) = KPI 41 grouped by
--     application_status; drill complaintsByTypeDrilldown = KPI 42.

-- D14 householdsCoverageBarchartByDistrict (drills ByAP / ByLocality / ByVillage
--     = one level down each): household task rows vs household target, by lga.
SELECT district,
       actual.household_tasks, target.household_target
FROM
(
    SELECT level_three_code AS district,
           sum(task_rows)   AS household_tasks
    FROM dm_itn_household_deliveries
    WHERE campaign_number = {campaign_number:String}
      AND level_two_code  = {province:String}
      AND event_date BETWEEN {from_date:Date} AND {to_date:Date}
    GROUP BY district
) AS actual
FULL OUTER JOIN
(
    SELECT level_three_code AS district,
           sum(target_population) AS household_target
    FROM dm_targets_base
    WHERE campaign_number = {campaign_number:String}
      AND target_type     = 'HOUSEHOLD'
      AND node_level      = 3
      AND level_two_code  = {province:String}
    GROUP BY district
) AS target USING (district)
ORDER BY district;

-- D15 daysInventoryStockLasts (+ warehouseDistributionLatLongTableDaysStockLasts...)
--     = KPI 28: (received - dispatched) / target_per_day (PRODUCT, node_level 3).

-- ----------------------------------------------------------------------------
-- REGISTRATION & DELIVERY
-- ----------------------------------------------------------------------------

-- D16 userSyncSummaryProvince: the six roles, by state; the national-supervisor
--     count is added to the total (DSS AdditiveComputedField).
SELECT level_two_code AS state,
       uniqExactIf(user_name, src = 'CREATED') AS users_created,
       uniqExactIf(user_name, src = 'SYNCED')  AS users_synced
FROM dm_user_sync
WHERE campaign_number = {campaign_number:String}
  AND role IN ('DISTRIBUTOR', 'WAREHOUSE_MANAGER', 'LOCAL_MONITOR',
               'NATIONAL_SUPERVISOR', 'PROVINCIAL_SUPERVISOR', 'DISTRICT_SUPERVISOR')
GROUP BY state
ORDER BY state;
--     District board (userSyncSummaryDistrict): all roles, by lga = KPI 37.

-- D17 rdHouseholdsCoveredChart (+ ...Percent): registered households by lga vs
--     household target (node_level 3).
-- D18 rdPopulationChart (+ ...Percent): people in delivered households by lga vs
--     population target. District-board variants use nets x 1.8.
-- D19 rdBednetsDistributedChart (+ ...Percent): nets delivered by lga vs net target.
-- D20 householdsCoverageHeatMap / populationCoverageHeatMap / bednetsCoverageHeatMap
--     (provincial): same three pairs; the population heatmap uses nets x 1.8.
SELECT district,
       reg.households_registered,
       dlv.population_covered, dlv.population_estimated_from_nets, dlv.nets_delivered,
       tgt.household_target, tgt.population_target, tgt.net_target
FROM
(
    SELECT level_three_code AS district,
           uniqExact(household_id) AS households_registered
    FROM dm_household_registry
    WHERE campaign_number = {campaign_number:String}
      AND level_two_code  = {province:String}
    GROUP BY district
) AS reg
FULL OUTER JOIN
(
    SELECT level_three_code AS district,
           sum(member_count_sum)    AS population_covered,
           sum(quantity_sum) * 1.8  AS population_estimated_from_nets,
           sum(quantity_sum)        AS nets_delivered
    FROM dm_itn_household_deliveries
    WHERE campaign_number = {campaign_number:String}
      AND level_two_code  = {province:String}
      AND is_delivered
    GROUP BY district
) AS dlv USING (district)
FULL OUTER JOIN
(
    SELECT level_three_code AS district,
           sumIf(target_population, target_type = 'HOUSEHOLD')  AS household_target,
           sumIf(target_population, target_type = 'INDIVIDUAL') AS population_target,
           sumIf(target_population, target_type = 'PRODUCT')    AS net_target
    FROM dm_targets_base
    WHERE campaign_number = {campaign_number:String}
      AND node_level      = 3
      AND level_two_code  = {province:String}
    GROUP BY district
) AS tgt USING (district)
ORDER BY district;

-- D21 actualVsPlannedHousehold / Population / Bednets line graphs (cumulative).
--     Actual per day; planned = target_per_day per day from start_date, capped at
--     the overall target -- the dashboard accumulates both series.
SELECT day,
       sumIf(n, series = 'households') AS households_registered,
       sumIf(n, series = 'nets')       AS nets_delivered,
       sumIf(n, series = 'nets') * 1.8 AS population_estimated_from_nets
FROM
(
    SELECT registration_date AS day, 'households' AS series, toInt64(count()) AS n
    FROM dm_household_registry
    WHERE campaign_number = {campaign_number:String}
      AND level_two_code  = {province:String}
    GROUP BY day
    UNION ALL
    SELECT event_date, 'nets', sum(quantity_sum)
    FROM dm_itn_household_deliveries
    WHERE campaign_number = {campaign_number:String}
      AND level_two_code  = {province:String}
      AND is_delivered
    GROUP BY event_date
)
GROUP BY day
ORDER BY day;

SELECT target_type, start_date, end_date,
       sum(target_per_day)    AS target_per_day,
       sum(target_population) AS overall_target
FROM dm_targets_base
WHERE campaign_number = {campaign_number:String}
  AND node_level      = 2
  AND level_two_code  = {province:String}
  AND target_type IN ('HOUSEHOLD', 'INDIVIDUAL', 'PRODUCT')
GROUP BY target_type, start_date, end_date;

-- D22 rdUncoveredPopulation (drills down a level each): population target -
--     nets x 1.8, by lga. Both inputs are in D20.

-- D23 summaryByDistrict (drills summaryByAdministrativeProvince / ByLocality =
--     one level down). bo / Gabon: population registered from the registry,
--     population covered = people in delivered households. (ko instead shows
--     sum(member_count) over ALL household tasks as "population registered"
--     and has no population-covered column.)
SELECT district,
       reg.households_registered, reg.population_registered,
       dlv.households_covered, dlv.population_covered, dlv.itns_distributed, dlv.households_closed,
       tgt.household_target, tgt.population_target, tgt.itn_target
FROM
(
    SELECT level_three_code AS district,
           uniqExact(household_id) AS households_registered,
           sum(member_count)       AS population_registered
    FROM dm_household_registry
    WHERE campaign_number = {campaign_number:String}
      AND level_two_code  = {province:String}
      AND event_date BETWEEN {from_date:Date} AND {to_date:Date}
    GROUP BY district
) AS reg
FULL OUTER JOIN
(
    SELECT level_three_code AS district,
           sumIf(task_rows, is_delivered)                               AS households_covered,
           sumIf(member_count_sum, is_delivered)                        AS population_covered,
           sumIf(quantity_sum, is_delivered)                            AS itns_distributed,
           sumIf(task_rows, administration_status = 'CLOSED_HOUSEHOLD') AS households_closed
    FROM dm_itn_household_deliveries
    WHERE campaign_number = {campaign_number:String}
      AND level_two_code  = {province:String}
      AND event_date BETWEEN {from_date:Date} AND {to_date:Date}
    GROUP BY district
) AS dlv USING (district)
FULL OUTER JOIN
(
    SELECT level_three_code AS district,
           sumIf(target_population, target_type = 'HOUSEHOLD')  AS household_target,
           sumIf(target_population, target_type = 'INDIVIDUAL') AS population_target,
           sumIf(target_population, target_type = 'PRODUCT')    AS itn_target
    FROM dm_targets_base
    WHERE campaign_number = {campaign_number:String}
      AND node_level      = 3
      AND level_two_code  = {province:String}
    GROUP BY district
) AS tgt USING (district)
ORDER BY district;

-- D24 summaryByDistrictDay (+ summaryByAdministrativeProvinceDay): per day,
--     against the summed daily targets of the lgas in the province.
SELECT event_date,
       sum(task_rows)                                               AS households_visited,
       sumIf(member_count_sum, is_delivered)                        AS population_covered,
       sumIf(quantity_sum, is_delivered)                            AS itns_distributed,
       sumIf(task_rows, administration_status = 'CLOSED_HOUSEHOLD') AS households_closed
FROM dm_itn_household_deliveries
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
GROUP BY event_date
ORDER BY event_date;

SELECT target_type, sum(target_per_day) AS daily_target
FROM dm_targets_base
WHERE campaign_number = {campaign_number:String}
  AND node_level      = 3
  AND level_two_code  = {province:String}
  AND target_type IN ('HOUSEHOLD', 'INDIVIDUAL', 'PRODUCT')
GROUP BY target_type;

-- D25 householdsRegisteredMap / householdsRedeemedITNSMap (+ ...District):
--     KPI 47 with registration_date in range, and KPI 48 with event_date in range.

-- ----------------------------------------------------------------------------
-- COMPLAINTS
-- ----------------------------------------------------------------------------
-- D26 complaintsByDistrictTotal (drill ByAP)          = KPI 43 (complaints column)
-- D27 totalComplaintsRegisteredByType                 = KPI 42
-- D28 complaintsByStatusBreakdownProvincial           = KPI 41 grouped by level_two_code
-- D29 complaintsByTypeBreakdownProvincial: by state x service_code
SELECT level_two_code AS state,
       service_code,
       sum(complaint_count) AS complaints
FROM dm_complaints_base
WHERE campaign_number     = {campaign_number:String}
  AND application_status != ''
GROUP BY state, service_code
ORDER BY state, service_code;
-- D30 ComplaintsShareByDistrict (drills ByAP / ByLocality) = KPI 43
-- D31 averageResolutionTimeProvince (RESOLVED + REJECTED) = KPI 45
-- D32 complaintsByStatusSummaryProvince / ...District / ...AP = KPI 41 at that level;
--     complaintsByStatusSummaryDay = KPI 44
-- D33 openComplaintsSummaryByDistrict (drills ByAP / ByLocality) = KPI 46.
--     Same five buckets; the mart ages from filing, DSS from lastModifiedTime
--     (equal for complaints nobody has touched).

-- ----------------------------------------------------------------------------
-- INVENTORY
-- ----------------------------------------------------------------------------

-- D34 warehouseManagerUserSync, by state
SELECT level_two_code AS state,
       uniqExactIf(user_name, src = 'CREATED') AS warehouse_managers,
       uniqExactIf(user_name, src = 'SYNCED')  AS warehouse_managers_synced
FROM dm_user_sync
WHERE campaign_number = {campaign_number:String}
  AND role = 'WAREHOUSE_MANAGER'
GROUP BY state
ORDER BY state;

-- D35 inventoryStockUsedProvince: nets delivered by lga = D20 nets_delivered.

-- D36 inventoryStockInHandProvince (+ warehouseDistributionLatLongTableStockStatus...,
--     warehouseDistributionLatLongTableAvlRcvdDisp...): available = received -
--     dispatched; required = net target - nets delivered. Stock side:
SELECT level_three_code AS district,
       sumIf(quantity_sum, event_type = 'RECEIVED')   AS stock_received,
       sumIf(quantity_sum, event_type = 'DISPATCHED') AS stock_dispatched
FROM dm_stock_transactions
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
GROUP BY district
ORDER BY district;
--     Same by facility (...AvlRcvdDispFacilities): GROUP BY facility_name.
--     Target and delivered sides: D20 (net_target, nets_delivered).

-- D37 warehouseDistributionLatLongPoints = KPI 34;
--     warehouseDistributionLatLongTableWarNum = KPI 30.

-- D38 InventorySummaryByDistrict (district board; drill ByAp = one level down):
--     bo / Gabon definition -- incoming = RECEIVED, outgoing = DISPATCHED,
--     stock = incoming - outgoing, plus excess / loss; net target from D20.
SELECT level_three_code AS district,
       sumIf(quantity_sum, event_type = 'RECEIVED')     AS incoming,
       sumIf(quantity_sum, event_type = 'DISPATCHED')   AS outgoing,
       sumIf(quantity_sum, stock_entry_type = 'EXCESS') AS excess,
       sumIf(quantity_sum, stock_entry_type = 'LESS')   AS loss
FROM dm_stock_transactions
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
GROUP BY district
ORDER BY district;
--     InventorySummaryByWarehouse: the same columns GROUP BY facility_name.
--     ko variant (newer stock model, read from ko-stock-index-updated-v1):
--       incoming = DISPATCHED AND stock_status = 'ACCEPTED' into the level's
--       facility type, outgoing = stock_entry_type 'ISSUED', returned =
--       'RETURNED' + 'ACCEPTED', stock = incoming - outgoing + returned; and
--       ByWarehouse is per user_name over facility_type = 'STAFF' rows.

-- D39 InventorySummaryByState -> ByLga -> ByDh -> ByMdt: received / issued /
--     returned along the supply chain. Every hop is a DISPATCHED transaction,
--     stockEntryType ISSUED (down the chain) or RETURNED (up), between two
--     facility TIERS. Tier names are campaign configuration -- pass them in:
--                       {upstream}          {tier}              {downstream}
--       bo / Gabon State  Central Facility    Warehouse           LGA Facility
--                  LGA    Warehouse           LGA Facility        Distribution Hub
--                  DH     LGA Facility        Distribution Hub    STAFF
--                  MDT    Distribution Hub    STAFF               (none)
--       ko         State  Central Facility    State Facility      LGA Facility
--                  LGA    State Facility      LGA Facility        Health Facility
--                  DH     LGA Facility        Health Facility     STAFF
--     The row label is the tier facility. DSS shows boundary names at State /
--     LGA (and strips ' Warehouse' / ' DH' suffixes); group by level_two_code /
--     level_three_code instead if you prefer that. bo's State row also pins
--     facility names National_WH -> STATE_WH on the received leg.
SELECT multiIf(facility_type = {tier:String}, facility_name,
               transacting_facility_name)                                         AS tier_facility,
       sumIf(quantity_sum, facility_type = {upstream:String}
                           AND transacting_facility_type = {tier:String}
                           AND stock_entry_type = 'ISSUED'
                           AND stock_status = 'ACCEPTED')                          AS stock_received,
       sumIf(quantity_sum, facility_type = {tier:String}
                           AND transacting_facility_type = {downstream:String}
                           AND stock_entry_type = 'ISSUED'
                           AND stock_status IN ('ACCEPTED', 'IN_TRANSIT'))         AS stock_issued,
       sumIf(quantity_sum, facility_type = {downstream:String}
                           AND transacting_facility_type = {tier:String}
                           AND stock_entry_type = 'RETURNED'
                           AND stock_status = 'ACCEPTED')                          AS stock_returned,
       sumIf(quantity_sum, facility_type = {tier:String}
                           AND transacting_facility_type = {upstream:String}
                           AND stock_entry_type = 'RETURNED'
                           AND stock_status = 'ACCEPTED')                          AS stock_returned_upstream
FROM dm_stock_transactions
WHERE campaign_number = {campaign_number:String}
  AND event_type      = 'DISPATCHED'
  AND {tier:String} IN (facility_type, transacting_facility_type)
GROUP BY tier_facility
ORDER BY tier_facility;
--     Balance = received - issued + returned (DH also shows returned_upstream).
--     MDT: tier = 'STAFF', upstream = the DH type; received = issued to the
--     user, returned = returned by the user; balance = received - returned.

-- D40 excessLossStockState (drills Lga / Ward / Dh): D12 grouped by
--     level_two_code, level_three_code, level_four_code; the Dh drill is
--     facility_type = 'Distribution Hub' (ko: 'Health Facility') grouped by
--     facility_name.

-- D48 complaintsListBednetsICCD / openComplaintsListBednetsICCD (bo / Gabon;
--     not in ko). One row per complaint, read from silver -- a list cannot come
--     from a summary mart. CONTAINS PERSONAL DATA (complainant phone number,
--     supervisor contact): restrict the Superset chart to supervisor roles.
--     The open list is the same query with application_status = 'PENDING_ASSIGNMENT'.
SELECT service_request_id                                       AS complaint_id,
       fromUnixTimestamp64Milli(created_time)                   AS created_time,
       application_status                                       AS complaint_status,
       service_code                                             AS complaint_type,
       level_one_code                                           AS administrative_area,
       complainant_mobile_number                                AS complainant_phone_number,
       extract(service_additional_detail,
               'supervisorContactNumber"?\\s*[:=]\\s*"?([^",}]+)') AS supervisor_contact_number,
       description                                              AS details
FROM pgr_complaints_entity FINAL
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
ORDER BY created_time DESC;

-- ----------------------------------------------------------------------------
-- TEAM PERFORMANCE
-- ----------------------------------------------------------------------------
-- D41 userSyncSummaryProvinceICCD: D16 with role = 'DISTRIBUTOR' only.
-- D42 userSyncRateByDistrict (all roles, by lga)            = KPI 37.

-- D43 numberOfSuccessfulRegistrationsCDD / summaryReportByLGACDD: registrations by lga
SELECT level_three_code AS district,
       uniqExact(household_id) AS households_registered
FROM dm_household_registry
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
  AND registration_date BETWEEN {from_date:Date} AND {to_date:Date}
GROUP BY district
ORDER BY district;

-- D44 cddTeamPerformance: registrations per CDD
SELECT user_name,
       any(name_of_user)        AS cdd_name,
       uniqExact(household_id)  AS households_registered
FROM dm_household_registry
WHERE campaign_number = {campaign_number:String}
  AND level_two_code  = {province:String}
  AND registration_date BETWEEN {from_date:Date} AND {to_date:Date}
GROUP BY user_name
ORDER BY households_registered DESC;

-- D45 deliveryPerformanceByMdt (district board): per user. The per-MDT household
--     and population TARGETS are not available -- DSS reads them from
--     project-index rows carrying a userName, which project_entity does not have.
--     The two delivery comments are the literals in the live ko config.
SELECT user_name,
       sumIf(task_rows, is_delivered)                                   AS households_delivered,
       sumIf(quantity_sum, is_delivered)                                AS nets_delivered,
       sumIf(member_count_sum, is_delivered)                            AS population_covered,
       sumIf(task_rows, administration_status = 'CLOSED_HOUSEHOLD')     AS households_closed,
       sumIf(task_rows, delivery_comments = 'Insuficiência de redes')   AS households_rejected,
       sumIf(task_rows, delivery_comments = 'Orientação nacional')      AS households_relocated
FROM dm_itn_household_deliveries
WHERE campaign_number  = {campaign_number:String}
  AND level_three_code = {district:String}
GROUP BY user_name
ORDER BY user_name;

-- ----------------------------------------------------------------------------
-- USER ACTIVITY
-- ----------------------------------------------------------------------------

-- D46 overallUsersMetrics: users created, active in the last 3 hours, inactive
--     (= created - active), and records synced. Records = KPI 40 (task, stock,
--     complaint); ko also adds referral records, bo / gabon do not:
SELECT
    (SELECT uniqExactIf(user_name, src = 'CREATED') FROM dm_user_sync
     WHERE campaign_number = {campaign_number:String})                      AS users_created,
    (SELECT uniqExact(user_name) FROM dm_cdd_sync_hourly
     WHERE campaign_number = {campaign_number:String}
       AND synced_hour >= toStartOfHour(now() - INTERVAL 3 HOUR))           AS users_active_last_3h,
    (SELECT sum(hf_referral_records) FROM dm_referral_summary
     WHERE campaign_number = {campaign_number:String})                      AS referral_records;

-- D47 usersSummaryTable: one row per staff user with role, area, last sync,
--     records, and records in the last 3 hours.
SELECT staff.user_name, staff.name_of_user, staff.role, staff.state, staff.lga,
       sync.last_synced_hour, sync.records_total, sync.records_last_3h
FROM
(
    SELECT user_name,
           any(name_of_user)     AS name_of_user,
           any(role)             AS role,
           any(level_two_code)   AS state,
           any(level_three_code) AS lga
    FROM dm_user_sync
    WHERE campaign_number = {campaign_number:String}
      AND src = 'CREATED'
    GROUP BY user_name
) AS staff
LEFT JOIN
(
    SELECT user_name,
           max(synced_hour)                                                       AS last_synced_hour,
           sum(records)                                                           AS records_total,
           sumIf(records, synced_hour >= toStartOfHour(now() - INTERVAL 3 HOUR))  AS records_last_3h
    FROM dm_cdd_sync_hourly
    WHERE campaign_number = {campaign_number:String}
    GROUP BY user_name
) AS sync USING (user_name)
ORDER BY sync.last_synced_hour DESC;

-- ----------------------------------------------------------------------------
-- NOT BUILT, AND WHY -- broken or empty in the live ko DSS itself; do not chase
-- them when reconciling numbers.
--   No ChartApiConfig entry (blank tiles in DSS):
--     summaryByStockReceived / summaryByStockIssued / summaryByStockReturned
--     (district Inventory), stockPositionByDistrictBednetsICCD (custom report),
--     teamPerformanceSummary (Kibana screen).
--   Invalid JSON in its target query (the chart errors in DSS):
--     rdBednetsDistributedChartApPercentBednetsICCD -- built anyway as D19 one
--     level down (nets vs PRODUCT target).
--   Complaint drills at AP / Locality / Village level (present in bo and
--     gabon, missing from ko): the D26-D33 queries one level down.
--   ko-specific: two district charts hardcode productVariant
--     'PVAR-2026-02-06-000662'; use the campaign's own product instead.
--   ITN has no cycles: the generic `cycle` request filter is not modelled.
--   Coverage-card trend arrows ("x% than last period", 5 cards) are a dashboard
--   period comparison, not a query.
-- ----------------------------------------------------------------------------
