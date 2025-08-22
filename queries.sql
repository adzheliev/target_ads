WITH
  now() AS now_ts,
  now_ts - INTERVAL 30 MINUTE AS window_start
SELECT
  campaign_id,
  round( ifNull(sum(clicks) / nullIf(sum(impressions), 0), 0), 6 ) AS ctr
FROM
(
  SELECT campaign_id, toStartOfMinute(ts) AS minute, count() AS impressions, 0 AS clicks
  FROM ads.raw_impressions
  WHERE ts >= window_start AND ts <= now_ts
  GROUP BY campaign_id, minute
  UNION ALL
  SELECT campaign_id, toStartOfMinute(ts) AS minute, 0 AS impressions, count() AS clicks
  FROM ads.raw_clicks
  WHERE ts >= window_start AND ts <= now_ts
  GROUP BY campaign_id, minute
)
GROUP BY campaign_id
ORDER BY ctr DESC
LIMIT 5;

SELECT
  ip,
  sum(clicks) AS total_clicks,
  max(ts) AS last_alert_at
FROM ads.fraud_alerts
WHERE ts >= now() - INTERVAL 24 HOUR
GROUP BY ip
ORDER BY total_clicks DESC, last_alert_at DESC;
