-- 每次登录一条会话，退出时结算时长。回滚：DROP TABLE user_sessions;
CREATE TABLE IF NOT EXISTS user_sessions (
  id           BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  user_id      BIGINT UNSIGNED NOT NULL,
  login_at     DATETIME        NOT NULL,
  logout_at    DATETIME        NULL,
  duration_sec INT UNSIGNED    NOT NULL DEFAULT 0,
  client_ip    VARCHAR(45)     NOT NULL DEFAULT '' COMMENT '兼容 IPv6',
  close_reason TINYINT UNSIGNED NOT NULL DEFAULT 0 COMMENT '0正常退出 1网络断开 2被顶下线 3服务停机',
  PRIMARY KEY (id),
  KEY idx_user_login (user_id, login_at),
  KEY idx_open (logout_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
