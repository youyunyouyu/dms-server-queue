-- 任务历史表：每次任务终态一行，供按 task_id 追溯成功/最终失败。
-- 由运维人工执行，应用账号只需本表的 SELECT/INSERT/UPDATE/DELETE 权限，不需要 DDL 权限。
-- 设计说明见 docs/adr/0002-task-history-mysql.md。

CREATE TABLE IF NOT EXISTS queue_task_history (
    id             BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    task_id        VARCHAR(64)     NOT NULL                COMMENT 'Asynq 任务 ID，全局唯一',
    task_type      VARCHAR(64)     NOT NULL                COMMENT '任务类型，如 system:ping',
    queue          VARCHAR(64)     NOT NULL                COMMENT '执行队列名称',
    producer_id    VARCHAR(64)     NOT NULL DEFAULT ''     COMMENT '投递方标识',
    correlation_id VARCHAR(128)    NOT NULL DEFAULT ''     COMMENT '关联 ID，用于串联投递与执行日志',
    retry_count    INT             NOT NULL DEFAULT 0      COMMENT '终态时的重试次数',
    status         VARCHAR(16)     NOT NULL                COMMENT '终态：succeeded / failed',
    started_at     DATETIME(3)     NOT NULL                COMMENT '开始执行时间（UTC）',
    completed_at   DATETIME(3)     NOT NULL                COMMENT '完成时间（UTC）',
    duration_ms    BIGINT          NOT NULL DEFAULT 0      COMMENT '执行耗时（毫秒）',
    data           JSON            NULL                    COMMENT '业务载荷原文；超过 64KB 时置 NULL',
    data_truncated TINYINT(1)      NOT NULL DEFAULT 0      COMMENT 'data 是否因超过 64KB 被置空',
    created_at     DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '首次写入时间',
    updated_at     DATETIME(3)     NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '最后覆盖时间',
    PRIMARY KEY (id),
    UNIQUE KEY uk_queue_task_history_task_id (task_id),
    KEY idx_queue_task_history_completed_at (completed_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci COMMENT='任务终态历史（每次终态一行）';
