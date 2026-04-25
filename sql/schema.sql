-- Schema for im-server + im-consumer
--
-- Usage:
--   mysql -h 127.0.0.1 -P 3308 -u root -p im_db < sql/schema.sql

CREATE DATABASE IF NOT EXISTS im_db
    DEFAULT CHARACTER SET utf8mb4
    DEFAULT COLLATE utf8mb4_unicode_ci;

USE im_db;

-- ---- users ---------------------------------------------------------------
CREATE TABLE IF NOT EXISTS t_user (
    uid        BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    username   VARCHAR(64)  NOT NULL,
    password   VARCHAR(128) NOT NULL COMMENT 'plain for demo; use bcrypt in prod',
    status     TINYINT      NOT NULL DEFAULT 1 COMMENT '1=active, 0=disabled',
    created_at DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (uid),
    UNIQUE KEY uk_username (username)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ---- group metadata (minimal) --------------------------------------------
CREATE TABLE IF NOT EXISTS t_group (
    gid         BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    name        VARCHAR(128) NOT NULL,
    owner_uid   BIGINT UNSIGNED NOT NULL,
    created_at  DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (gid),
    KEY idx_owner (owner_uid)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS t_group_member (
    gid       BIGINT UNSIGNED NOT NULL,
    uid       BIGINT UNSIGNED NOT NULL,
    joined_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (gid, uid),
    KEY idx_uid (uid)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ---- persisted messages (written by im-consumer) -------------------------
-- Format mirrors Kafka event produced by ChatHandler::publishEvent.
-- peer_id = toUid for single chat, groupId for group chat.
CREATE TABLE IF NOT EXISTS t_message (
    msg_id    BIGINT UNSIGNED NOT NULL,
    kind      ENUM('single','group') NOT NULL,
    from_uid  BIGINT UNSIGNED NOT NULL,
    peer_id   BIGINT UNSIGNED NOT NULL,
    epoch_ms  BIGINT NOT NULL,
    content   TEXT NOT NULL,
    PRIMARY KEY (msg_id),
    KEY idx_peer_time (peer_id, epoch_ms),
    KEY idx_from      (from_uid)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ---- read receipts (written by im-consumer on MsgRead events) ------------
-- Composite PK (msg_id, reader_uid) makes duplicate Kafka deliveries a no-op
-- via INSERT IGNORE.  idx_reader supports "which messages has user X read?"
-- lookups for rendering unread counts.
CREATE TABLE IF NOT EXISTS t_message_read (
    msg_id     BIGINT UNSIGNED NOT NULL,
    reader_uid BIGINT UNSIGNED NOT NULL,
    read_at_ms BIGINT NOT NULL,
    PRIMARY KEY (msg_id, reader_uid),
    KEY idx_reader (reader_uid, read_at_ms)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- ---- seed a couple of demo users -----------------------------------------
INSERT IGNORE INTO t_user (uid, username, password) VALUES
    (1, 'alice', 'pwd'),
    (2, 'bob',   'pwd'),
    (3, 'carol', 'pwd');
