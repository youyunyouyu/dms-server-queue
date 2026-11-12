-- 任务历史表补充最终失败原因列（故事 2：最终失败终态写入与失败分类）。
-- 由运维人工执行，应用账号只需本表的 SELECT/INSERT/UPDATE/DELETE 权限，不需要 DDL 权限。
-- 设计说明见 docs/adr/0002-task-history-mysql.md 与 docs/development/decisions.md（D-019）。

ALTER TABLE queue_task_history
    ADD COLUMN error_message VARCHAR(1024) NULL COMMENT '最终失败原因（截断脱敏）' AFTER data_truncated;
