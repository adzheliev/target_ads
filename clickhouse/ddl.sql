CREATE DATABASE IF NOT EXISTS ads;

CREATE TABLE IF NOT EXISTS ads.raw_impressions
(
    req_id String,
    user_id UInt64,
    campaign_id UInt32,
    creative_id UInt32,
    ip String,
    ua String,
    ts DateTime('UTC')
)
ENGINE = MergeTree
ORDER BY (campaign_id, ts);

CREATE TABLE IF NOT EXISTS ads.raw_clicks
(
    req_id String,
    user_id UInt64,
    campaign_id UInt32,
    creative_id UInt32,
    ip String,
    ua String,
    ts DateTime('UTC')
)
ENGINE = MergeTree
ORDER BY (campaign_id, ts);

CREATE TABLE IF NOT EXISTS ads.fraud_alerts
(
    ts DateTime('UTC'),
    ip String,
    clicks UInt32,
    window_start DateTime('UTC'),
    window_end DateTime('UTC')
)
ENGINE = MergeTree
ORDER BY (ip, window_start);
