WITH
-- get relevant dates for analysis 
patent_dates AS (
  SELECT
    COALESCE(family_id,
      "X-" || patent_id) AS family_id,
    MIN(grant_date) AS grant_date,
    MAX(EXTRACT(YEAR FROM CURRENT_DATE()) - EXTRACT(YEAR FROM dates.first_priority_date)) AS age
  FROM
    unified_patents.dates
  GROUP BY 
    family_id
), 
-- get patent family counts
family_counts AS (
  SELECT
    COALESCE(family_id,
      "X-" || patent_id) AS family_id,,
    cluster_assignment.cluster_id,
    COUNT(DISTINCT family_id) OVER (PARTITION BY cluster_assignment.cluster_id) AS NPF_all_years,
    IF(patents_last_10_years.family_id IS NULL, 0, 1) AS last_ten_years
  FROM {{ params.staging_dataset }}.cluster_assignment
  LEFT JOIN {{ params.staging_dataset }}.patents_last_10_years USING (family_id)
),
-- indicators for when family was filed
file_years AS (
  SELECT 
    family_id, 
    age,
    grant_date,
    -- patents filed within last 5 years 
    IF 
      (grant_date > DATETIME_SUB(CURRENT_DATE(), INTERVAL 5 YEAR), 1, 0) AS file_last_5, 
    -- patents filed within last 4 years
    IF
      (grant_date > DATETIME_SUB(CURRENT_DATE(), INTERVAL 4 YEAR), 1, 0) AS file_last_4, 
    -- patents filed within last 3 years
    IF 
      (grant_date > DATETIME_SUB(CURRENT_DATE(), INTERVAL 3 YEAR), 1, 0) AS file_last_3, 
    -- patents filed within last 2 years
    IF 
      (grant_date > DATETIME_SUB(CURRENT_DATE(), INTERVAL 2 YEAR), 1, 0) AS file_last_2, 
    -- patents filed within last year 
    IF 
      (grant_date > DATETIME_SUB(CURRENT_DATE(), INTERVAL 1 YEAR), 1, 0) AS file_last_1
  FROM patent_dates
  WHERE
    grant_date IS NOT NULL 
), 
-- cluster sizes by year
cluster_sizes AS (
  SELECT 
    cluster_id, 
    NPF_all_years, 
    SUM(last_ten_years) AS NPF_last_10_year,
    AVG(IF(age < 1, 0, age)) AS age,
    -- number of papers in cluster at year 5 (equal to the size of the cluster)
    -- years 4, 3, 2, 1 and will all be smaller, since they dont' include less papers 
    SUM(file_last_5) AS NPF_year_5, 
    SUM(file_last_4) AS NPF_year_4, 
    SUM(file_last_3) AS NPF_year_3, 
    SUM(file_last_2) AS NPF_year_2, 
    SUM(file_last_1) AS NPF_year_1
  FROM family_counts 
  LEFT JOIN file_years 
    USING(family_id)
  GROUP BY 
    cluster_id, NPF_all_years
), 
-- patents filed each year 
marginal_increments AS (
  SELECT 
    cluster_id, 
    -- added between year 4 and year 5
    NPF_year_5 - NPF_year_4 AS added_y4_to_y5, 
    -- added between year 3 and year 4 
    NPF_year_4 - NPF_year_3 AS added_y3_to_y4, 
    -- added between year 2 and year 3 
    NPF_year_3 - NPF_year_2 AS added_y2_to_y3,
    -- added between year 1 and year 2 
    NPF_year_2 - NPF_year_1 AS added_y1_to_y2
  FROM cluster_sizes
), 
  -- marginal growth rate each year
  marginal_growth AS (
    SELECT 
      cluster_id, 
      -- adds 1 to denominator to prevent 0 divison  
      -- adds k to the denominator, where k is a penalty for small clusters
      -- k is set equal to our minimum cluster size (10)
      (added_y4_to_y5 - added_y3_to_y4) / (added_y3_to_y4 + 1 + 10) AS marginal_growth_y5_to_y4, 
      (added_y3_to_y4 - added_y2_to_y3) / (added_y2_to_y3 + 1 + 10) AS marginal_growth_y4_to_y3, 
      (added_y2_to_y3 - added_y1_to_y2) / (added_y1_to_y2 + 1 + 10) AS marginal_growth_y3_to_y2
    FROM marginal_increments
  ), 
  -- calculate growth rate
  growth_measures AS (
    SELECT
      cluster_id, 
      -- add 1 to prevent zero division 
      (POWER((NPF_year_5 / (NPF_year_2 + 1)), (1/3)) - 1) AS growth_3yr, 
      (1/3) * (marginal_growth_y5_to_y4 + marginal_growth_y4_to_y3 + marginal_growth_y3_to_y2) AS accelerative_growth_3yr
    FROM cluster_sizes
    JOIN marginal_growth 
      USING(cluster_id)
  ), 
  growth_percentiles AS (
    SELECT 
      cluster_id,  
      age,
      NPF_all_years, 
      NPF_last_10_year,
      growth_3yr, 
      accelerative_growth_3yr,
      PERCENT_RANK() OVER(ORDER BY growth_3yr) AS growth_3yr_p_rank, 
      PERCENT_RANK() OVER(ORDER BY accelerative_growth_3yr) AS accelerative_growth_3yr_p_rank
    FROM growth_measures 
    JOIN marginal_increments 
      USING(cluster_id)
    JOIN cluster_sizes 
      USING(cluster_id)
  )
  SELECT 
    *
  FROM growth_percentiles
