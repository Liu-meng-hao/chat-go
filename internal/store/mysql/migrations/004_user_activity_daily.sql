-- 按天聚合的活跃度明细，用于日榜审计与总榜重建。回滚：DROP TABLE user_activity_daily;
CREATE TABLE IF NOT EXISTS user_activity_daily (
  user_id        BIGINT UNSIGNED NOT NULL,
  day            DATE            NOT NULL,
  messages       INT UNSIGNED    NOT NULL DEFAULT 0,
  online_seconds INT UNSIGNED    NOT NULL DEFAULT 0,
  login_bonus    TINYINT UNSIGNED NOT NULL DEFAULT 0 COMMENT '当日首登次数(0/1)',
  -- 分数由组成项推导，杜绝“Redis 算了 100、MySQL 记成 97”的漂移。
  score          INT UNSIGNED GENERATED ALWAYS AS
                 (messages * 3 + online_seconds DIV 60 + login_bonus * 5) STORED,
  PRIMARY KEY (user_id, day),
  KEY idx_day_score (day, score)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
