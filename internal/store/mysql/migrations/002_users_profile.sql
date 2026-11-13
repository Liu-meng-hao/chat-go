-- 把账号表扩展为可展示、可统计的用户资料表。回滚：
-- ALTER TABLE users DROP COLUMN nickname, DROP COLUMN avatar_url, DROP COLUMN bio,
--   DROP COLUMN status, DROP COLUMN total_messages, DROP COLUMN total_online_seconds,
--   DROP COLUMN last_login_at, DROP COLUMN last_seen_at;
ALTER TABLE users
  ADD COLUMN nickname            VARCHAR(32)      NOT NULL DEFAULT '' COMMENT '展示名，空则回退 username' AFTER username,
  ADD COLUMN avatar_url          VARCHAR(255)     NOT NULL DEFAULT '' COMMENT '头像地址' AFTER nickname,
  ADD COLUMN bio                 VARCHAR(200)     NOT NULL DEFAULT '' COMMENT '个性签名' AFTER avatar_url,
  ADD COLUMN status              TINYINT UNSIGNED NOT NULL DEFAULT 0  COMMENT '0正常 1禁言 2封禁' AFTER bio,
  ADD COLUMN total_messages      BIGINT UNSIGNED  NOT NULL DEFAULT 0  COMMENT '累计有效消息数' AFTER status,
  ADD COLUMN total_online_seconds BIGINT UNSIGNED NOT NULL DEFAULT 0  COMMENT '累计在线秒数' AFTER total_messages,
  ADD COLUMN last_login_at       DATETIME         NULL COMMENT '最近登录' AFTER total_online_seconds,
  ADD COLUMN last_seen_at        DATETIME         NULL COMMENT '最近活跃' AFTER last_login_at;

-- 存量用户回填展示名，避免排行榜里一排空字符串。回滚：UPDATE users SET nickname = '';
UPDATE users SET nickname = username WHERE nickname = '';
