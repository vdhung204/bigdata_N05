USE air_quality;

SELECT event_id, date_start, date_end, duration_days, max_aqi,
       days_101_150, days_151_200, days_over_200, peak_date,
       peak_defining_parameter, peak_defining_site
FROM export_dashboard_aqi_events;
