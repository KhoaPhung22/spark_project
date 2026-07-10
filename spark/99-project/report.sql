-- ============================================================
-- Reports for the User Behaviour Analytics Project
-- All queries filter by "today" (UTC date)
-- ============================================================

-- 1. Top 10 product_id by view count today
SELECT 
    product_id, 
    COUNT(*) AS view_count
FROM fact_log f
JOIN dim_time t ON f.time_id = t.time_id
WHERE t.year = EXTRACT(YEAR FROM CURRENT_DATE)
  AND t.month = EXTRACT(MONTH FROM CURRENT_DATE)
  AND t.day = EXTRACT(DAY FROM CURRENT_DATE)
GROUP BY product_id
ORDER BY view_count DESC
LIMIT 10;

-- 2. Top 10 countries by view count today
SELECT 
    l.country, 
    COUNT(*) AS view_count
FROM fact_log f
JOIN dim_location l ON f.location_id = l.location_id
JOIN dim_time t ON f.time_id = t.time_id
WHERE t.year = EXTRACT(YEAR FROM CURRENT_DATE)
  AND t.month = EXTRACT(MONTH FROM CURRENT_DATE)
  AND t.day = EXTRACT(DAY FROM CURRENT_DATE)
  AND l.country IS NOT NULL AND l.country != ''
GROUP BY l.country
ORDER BY view_count DESC
LIMIT 10;

-- 3. Top 5 referrer_url by view count today
SELECT 
    referrer_url, 
    COUNT(*) AS view_count
FROM fact_log f
JOIN dim_time t ON f.time_id = t.time_id
WHERE t.year = EXTRACT(YEAR FROM CURRENT_DATE)
  AND t.month = EXTRACT(MONTH FROM CURRENT_DATE)
  AND t.day = EXTRACT(DAY FROM CURRENT_DATE)
  AND referrer_url IS NOT NULL
GROUP BY referrer_url
ORDER BY view_count DESC
LIMIT 5;

-- 4. For a specific country, list store_id and view count (descending)
-- Replace 'United States' with your chosen country
SELECT 
    s.store_id, 
    COUNT(*) AS view_count
FROM fact_log f
JOIN dim_location l ON f.location_id = l.location_id
JOIN dim_store s ON f.store_id = s.store_id
JOIN dim_time t ON f.time_id = t.time_id
WHERE l.country = 'United States'
  AND t.year = EXTRACT(YEAR FROM CURRENT_DATE)
  AND t.month = EXTRACT(MONTH FROM CURRENT_DATE)
  AND t.day = EXTRACT(DAY FROM CURRENT_DATE)
GROUP BY s.store_id
ORDER BY view_count DESC;

-- 5. Hourly view distribution for a specific product_id today
-- Replace '96672' with your chosen product_id
SELECT 
    t.hour,
    COUNT(*) AS view_count
FROM fact_log f
JOIN dim_time t ON f.time_id = t.time_id
WHERE f.product_id = '96672'
  AND t.year = EXTRACT(YEAR FROM CURRENT_DATE)
  AND t.month = EXTRACT(MONTH FROM CURRENT_DATE)
  AND t.day = EXTRACT(DAY FROM CURRENT_DATE)
GROUP BY t.hour
ORDER BY t.hour;

-- 6. Hourly view count by browser and OS
SELECT 
    t.hour,
    d.browser,
    d.os,
    COUNT(*) AS view_count
FROM fact_log f
JOIN dim_time t ON f.time_id = t.time_id
JOIN dim_device d ON f.device_id = d.device_id
WHERE t.year = EXTRACT(YEAR FROM CURRENT_DATE)
  AND t.month = EXTRACT(MONTH FROM CURRENT_DATE)
  AND t.day = EXTRACT(DAY FROM CURRENT_DATE)
GROUP BY t.hour, d.browser, d.os
ORDER BY t.hour, view_count DESC;