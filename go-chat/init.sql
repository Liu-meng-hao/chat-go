-- /**
--  * @description 聊天室账号表的结构快照。
--  * @reason 供 MySQL 容器首次初始化时执行（挂载至 /docker-entrypoint-initdb.d），
--            免去手工建表；服务端启动时另有 CREATE TABLE IF NOT EXISTS 兜底，两者互不冲突。
--  * @note 口令字段只存 bcrypt 哈希，任何情况下都不得写入明文密码。
--  */
CREATE TABLE IF NOT EXISTS users (
  id            BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
  username      VARCHAR(32)     NOT NULL,
  password_hash VARCHAR(72)     NOT NULL,
  created_at    TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP,
  updated_at    TIMESTAMP       NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (id),
  -- 单行注释：唯一索引是并发注册的最终裁决者，禁止用应用层“先查后插”替代。
  UNIQUE KEY uk_username (username)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
