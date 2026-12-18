-- Business data only. Scheduling state and cron expressions belong to XXL-JOB Admin.
CREATE TABLE IF NOT EXISTS mg_account (
 id BIGINT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(96) NOT NULL, channel VARCHAR(30) NOT NULL,
 config_ref VARCHAR(64) NOT NULL, UNIQUE (name)
);
CREATE TABLE IF NOT EXISTS mg_template (
 id BIGINT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(96) NOT NULL, owner VARCHAR(96) NOT NULL,
 receiver_type VARCHAR(32) NOT NULL, category VARCHAR(24) NOT NULL, shield VARCHAR(24) NOT NULL,
 mode_name VARCHAR(24) NOT NULL, channel VARCHAR(30) NOT NULL, account_id BIGINT NOT NULL,
 subject VARCHAR(256) NOT NULL, body TEXT NOT NULL, status VARCHAR(24) NOT NULL, xxl_job_id INTEGER,
 audience_name VARCHAR(128), FOREIGN KEY (account_id) REFERENCES mg_account(id)
);
CREATE TABLE IF NOT EXISTS mg_audience (
 template_id BIGINT NOT NULL, row_no INTEGER NOT NULL, receiver VARCHAR(254) NOT NULL,
 variables TEXT NOT NULL, PRIMARY KEY(template_id,row_no),
 FOREIGN KEY (template_id) REFERENCES mg_template(id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS mg_delivery (
 message_id VARCHAR(64) PRIMARY KEY, template_id BIGINT NOT NULL, channel VARCHAR(30) NOT NULL,
 receiver VARCHAR(254) NOT NULL, stage VARCHAR(32) NOT NULL, at_ms BIGINT NOT NULL,
 due_ms BIGINT, payload TEXT, INDEX idx_mg_template_time (template_id,at_ms),
 INDEX idx_mg_receiver_time (receiver,at_ms), INDEX idx_mg_due (stage,due_ms)
);

-- A lease fences individual source scans; HTTP validators advance only with item writes.
CREATE TABLE IF NOT EXISTS rss_feed_state (
 source_id VARCHAR(48) PRIMARY KEY, url_hash CHAR(64) NOT NULL,
 etag VARCHAR(512), last_modified VARCHAR(128), lease_token CHAR(36), lease_until BIGINT,
 last_attempt_ms BIGINT, last_success_ms BIGINT, last_status VARCHAR(32) NOT NULL,
 last_inserted INTEGER NOT NULL DEFAULT 0, last_duplicate INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS rss_feed_item (
 source_id VARCHAR(48) NOT NULL, item_hash CHAR(64) NOT NULL,
 title VARCHAR(512) NOT NULL, link TEXT, summary TEXT, published_ms BIGINT, collected_ms BIGINT NOT NULL,
 PRIMARY KEY(source_id,item_hash), FOREIGN KEY(source_id) REFERENCES rss_feed_state(source_id),
 INDEX idx_feed_collected(source_id,collected_ms,item_hash)
);

-- Immutable membership of each dispatched template run, not an independent schedule.
CREATE TABLE IF NOT EXISTS mg_dispatch_run (
 template_id BIGINT NOT NULL, run_key VARCHAR(80) NOT NULL, created_ms BIGINT NOT NULL,
 row_count INTEGER NOT NULL, PRIMARY KEY(template_id,run_key), INDEX idx_mg_runs(template_id,created_ms)
);
CREATE TABLE IF NOT EXISTS mg_dispatch_member (
 template_id BIGINT NOT NULL, run_key VARCHAR(80) NOT NULL, row_no INTEGER NOT NULL,
 message_id VARCHAR(64) NOT NULL UNIQUE, attempts INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(template_id,run_key,row_no),
 FOREIGN KEY(template_id,run_key) REFERENCES mg_dispatch_run(template_id,run_key),
 FOREIGN KEY(message_id) REFERENCES mg_delivery(message_id)
);
-- Independent claim age: an old DEFERRED record must not be stale just as it is released.
CREATE TABLE IF NOT EXISTS mg_submit_claim (
 message_id VARCHAR(64) PRIMARY KEY, claimed_ms BIGINT NOT NULL, INDEX idx_mg_claim_time(claimed_ms),
 FOREIGN KEY(message_id) REFERENCES mg_delivery(message_id)
);

-- RSS subscriptions and transactional delivery outbox. No cron state is stored here.
CREATE TABLE IF NOT EXISTS rss_subscription (
 id BIGINT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(96) NOT NULL, source_id VARCHAR(48) NOT NULL,
 keyword_text VARCHAR(128) NOT NULL, mode_name VARCHAR(16) NOT NULL, channel VARCHAR(16) NOT NULL,
 receiver VARCHAR(254) NOT NULL, quiet BOOLEAN NOT NULL, enabled BOOLEAN NOT NULL, deleted BOOLEAN NOT NULL,
 target_key CHAR(64) UNIQUE, INDEX idx_rss_sub_source(source_id,deleted,enabled)
);
CREATE TABLE IF NOT EXISTS rss_digest_member (
 subscription_id BIGINT NOT NULL, item_hash CHAR(64) NOT NULL, bucket_date DATE NOT NULL,
 title VARCHAR(512) NOT NULL, link TEXT, collected_ms BIGINT NOT NULL,
 PRIMARY KEY(subscription_id,item_hash), INDEX idx_rss_digest_due(bucket_date,subscription_id),
 FOREIGN KEY(subscription_id) REFERENCES rss_subscription(id)
);
CREATE TABLE IF NOT EXISTS rss_outbox (
 message_id CHAR(64) PRIMARY KEY, subscription_id BIGINT NOT NULL, business_key VARCHAR(80) NOT NULL,
 mode_name VARCHAR(16) NOT NULL, channel VARCHAR(16) NOT NULL, receiver VARCHAR(254) NOT NULL,
 payload TEXT NOT NULL, state VARCHAR(24) NOT NULL, item_count INTEGER NOT NULL,
 created_ms BIGINT NOT NULL, due_ms BIGINT NOT NULL, started_ms BIGINT, attempts INTEGER NOT NULL,
 UNIQUE(subscription_id,business_key), INDEX idx_rss_outbox_due(channel,state,due_ms,message_id),
 FOREIGN KEY(subscription_id) REFERENCES rss_subscription(id)
);
CREATE TABLE IF NOT EXISTS rss_sub_guard (source_id VARCHAR(48) PRIMARY KEY);
