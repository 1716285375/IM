-- Seed a fixed set of 5000 bench accounts used by scripts/bench_chat.py.
--
-- Usage:
--   mysql -h 127.0.0.1 -P 3308 -u root -p im_db < sql/seed_bench.sql
--
-- The UID range is pinned (10001..15000) so repeat runs are idempotent and
-- the bench script can address peers by ordinal without a lookup round
-- trip.  The password is intentionally trivial — this is a load-shape
-- benchmark, not a credential-security one.  Re-running is safe: the
-- INSERT IGNORE skips rows that are already present.

USE im_db;

DELIMITER //

DROP PROCEDURE IF EXISTS seed_bench//

CREATE PROCEDURE seed_bench(IN n INT)
BEGIN
    DECLARE i INT DEFAULT 1;
    -- Wrap the whole loop in one transaction so 5000 inserts become
    -- one disk-flush instead of 5000.  Cuts seed time from minutes to
    -- seconds on laptop-grade MySQL.
    START TRANSACTION;
    WHILE i <= n DO
        INSERT IGNORE INTO t_user (uid, username, password)
        VALUES (10000 + i,
                CONCAT('bench_', LPAD(i, 5, '0')),
                'pwd');
        SET i = i + 1;
    END WHILE;
    COMMIT;
END//

DELIMITER ;

CALL seed_bench(5000);
DROP PROCEDURE seed_bench;

-- Sanity check — should print 5000 (or more, if the table already had
-- other users).
SELECT COUNT(*) AS bench_user_count
  FROM t_user
 WHERE uid BETWEEN 10001 AND 15000;
