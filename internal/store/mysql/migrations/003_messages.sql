-- 聊天消息事实表。msg_id 由服务端生成并作为幂等键（队列至少一次投递的兜底）。
-- 回滚：DROP TABLE messages;
CREATE TABLE IF NOT EXISTS messages (
  id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  msg_id      CHAR(26)        NOT NULL COMMENT 'ULID，时间有序，全局唯一',
  sender_id   BIGINT UNSIGNED NOT NULL,
  sender_name VARCHAR(32)     NOT NULL COMMENT '发送时的昵称快照，避免展示时 join',
  content     VARCHAR(1024)   NOT NULL,
  kind        TINYINT UNSIGNED NOT NULL DEFAULT 0 COMMENT '0聊天 1系统 2离线补发',
  created_at  DATETIME(3)     NOT NULL,
  PRIMARY KEY (id),
  UNIQUE KEY uk_msg_id (msg_id),
  KEY idx_created (created_at),
  KEY idx_sender_created (sender_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
