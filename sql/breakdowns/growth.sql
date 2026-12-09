WITH
/* get relevant dates for analysis */
patent_dates AS (
  SELECT
    COALESCE(
      family_id, "X-" || patent_id
    ) AS family_id,
    DATETIME_ADD(MIN(grant_date), INTERVAL 150 DAY) AS grant_date,
    MAX(EXTRACT(YEAR FROM CURRENT_DATE()) - EXTRACT(YEAR FROM dates.first_priority_date)) AS age
  FROM
    unified_patents.dates
  GROUP BY
    family_id
),

--get patent family counts
family_counts AS (
  SELECT
    COALESCE(
      family_id, "X-" || patent_id
    ) AS family_id,
    cluster_assignment.cluster_id,
    COUNT(DISTINCT family_id) OVER (PARTITION BY cluster_assignment.cluster_id) AS NPF_all_years,
    IF(patents_last_10_years.family_id IS NULL, 0, 1) AS last_ten_years
  FROM staging_patent_clusters.cluster_assignment
  LEFT JOIN staging_patent_clusters.patents_last_10_years USING (family_id)
),

file_years AS (
  SELECT
    family_id,
    age,
    grant_date,
    IF(
      grant_date > DATE_SUB(CURRENT_DATE(), INTERVAL 1 YEAR)
      AND grant_date <= CURRENT_DATE(), 1, 0
    ) AS added_y0_to_y1,
    IF(
      grant_date > DATE_SUB(CURRENT_DATE(), INTERVAL 2 YEAR)
      AND grant_date <= DATE_SUB(CURRENT_DATE(), INTERVAL 1 YEAR), 1, 0
    ) AS added_y1_to_y2,
    IF(
      grant_date > DATE_SUB(CURRENT_DATE(), INTERVAL 3 YEAR)
      AND grant_date <= DATE_SUB(CURRENT_DATE(), INTERVAL 2 YEAR), 1, 0
    ) AS added_y2_to_y3,
    IF(
      grant_date > DATE_SUB(CURRENT_DATE(), INTERVAL 4 YEAR)
      AND grant_date <= DATE_SUB(CURRENT_DATE(), INTERVAL 3 YEAR), 1, 0
    ) AS added_y3_to_y4,
    IF(
      grant_date > DATE_SUB(CURRENT_DATE(), INTERVAL 5 YEAR)
      AND grant_date <= DATE_SUB(CURRENT_DATE(), INTERVAL 4 YEAR), 1, 0
    ) AS added_y4_to_y5
  FROM patent_dates
  WHERE
    grant_date IS NOT NULL
),

marginal_increments AS (
  SELECT
    cluster_id,
    NPF_all_years,
    SUM(last_ten_years) AS NPF_last_10_year,
    AVG(IF(age < 1, 0, age)) AS age,
    -- families granted in each single one-year slice
    SUM(COALESCE(added_y0_to_y1, 0)) AS patents_y1,  -- last 12 months
    SUM(COALESCE(added_y1_to_y2, 0)) AS patents_y2,  -- 1-2 years ago
    SUM(COALESCE(added_y2_to_y3, 0)) AS patents_y3,  -- 2-3 years ago
    SUM(COALESCE(added_y3_to_y4, 0)) AS patents_y4,  -- 3-4 years ago
    SUM(COALESCE(added_y4_to_y5, 0)) AS patents_y5  -- cumulative, last 5 years
  FROM family_counts
  LEFT JOIN file_years
    USING (family_id)
  GROUP BY
    cluster_id, NPF_all_years
),

-- marginal growth rate each year
marginal_growth AS (
  SELECT
    cluster_id,
    -- adds 1 to denominator to prevent 0 divison
    -- adds k to the denominator, where k is a penalty for small clusters
    -- k is set equal to our minimum cluster size (50)
    (patents_y3 - patents_y4) / (patents_y4 + 1 + 50) AS marginal_growth_y3_to_y4,
    (patents_y2 - patents_y3) / (patents_y3 + 1 + 50) AS marginal_growth_y2_to_y3,
    (patents_y1 - patents_y2) / (patents_y2 + 1 + 50) AS marginal_growth_y1_to_y2
  FROM marginal_increments
),

-- year totals
cumulative_totals AS (
  SELECT
    cluster_id,
    patents_y1 + patents_y2 + patents_y3 + patents_y4 + patents_y5 AS total_patents_y1,
    patents_y2 + patents_y3 + patents_y4 + patents_y5 AS total_patents_y2,
    patents_y3 + patents_y4 + patents_y5 AS total_patents_y3,
    patents_y4 + patents_y5 AS total_patents_y4,
    patents_y5 AS total_patents_y5
  FROM marginal_increments
),

-- calculate growth rate
growth_measures AS (
  SELECT
    cluster_id,
    -- add 1 to prevent zero division
    (POWER((total_patents_y1 / (total_patents_y4 + 1)), (1 / 3)) - 1) AS growth_3yr,
    (1 / 3) * (marginal_growth_y1_to_y2 + marginal_growth_y2_to_y3 + marginal_growth_y3_to_y4) AS accelerative_growth_3yr --noqa
  FROM cumulative_totals
  INNER JOIN marginal_growth
    USING (cluster_id)
),

growth_percentiles AS (
  SELECT
    cluster_id,
    age,
    NPF_all_years,
    NPF_last_10_year,
    growth_3yr,
    accelerative_growth_3yr,
    PERCENT_RANK() OVER (ORDER BY growth_3yr) AS growth_3yr_p_rank,
    PERCENT_RANK() OVER (ORDER BY accelerative_growth_3yr) AS accelerative_growth_3yr_p_rank
  FROM growth_measures
  INNER JOIN marginal_growth
    USING (cluster_id)
  INNER JOIN marginal_increments
    USING (cluster_id)
)

SELECT
  *
FROM growth_percentiles
