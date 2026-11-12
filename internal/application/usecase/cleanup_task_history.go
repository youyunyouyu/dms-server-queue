package usecase

import (
	"context"
	"time"

	"dms-server-queue/internal/application/port"
)

// CleanupTaskHistory 编排任务历史的周期性批量清理。
// 保留窗口、清理周期与批量大小属于业务编排策略，数据库只提供「删除早于 cutoff 的一批」能力。
// 清理是旁路维护动作：任何错误只输出 WARN，不退出 Worker，也不影响任务执行与历史写入。
type CleanupTaskHistory struct {
	store     port.TaskHistoryMaintenance
	retention time.Duration
	interval  time.Duration
	batchSize int
	logger    port.Logger
}

// NewCleanupTaskHistory 创建清理用例；参数由配置层校验（均须为正数）。
func NewCleanupTaskHistory(store port.TaskHistoryMaintenance, retention, interval time.Duration, batchSize int, logger port.Logger) *CleanupTaskHistory {
	return &CleanupTaskHistory{
		store:     store,
		retention: retention,
		interval:  interval,
		batchSize: batchSize,
		logger:    logger,
	}
}

// Run 启动即执行一次清理，之后按 interval 周期执行，直到 ctx 取消。
// 调用方（Composition Root）负责在进程退出前等待本方法返回。
func (uc *CleanupTaskHistory) Run(ctx context.Context) {
	uc.CleanupOnce(ctx)

	ticker := time.NewTicker(uc.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			uc.CleanupOnce(ctx)
		}
	}
}

// CleanupOnce 执行一轮清理：按 completed_at 索引分批删除过期记录，直到不足一批或 ctx 取消。
// 每批前检查 ctx 取消，保证进程关闭时能在当前批结束后尽快退出；
// 任何一批失败都输出 WARN 并结束本轮，等下一个周期重试，不向上返回错误。
func (uc *CleanupTaskHistory) CleanupOnce(ctx context.Context) {
	cutoff := time.Now().Add(-uc.retention)
	deletedTotal := 0

	for {
		// 每批前检查取消，避免进程退出时继续删除。
		if err := ctx.Err(); err != nil {
			uc.logger.Info("task history cleanup cancelled",
				port.F("deleted", deletedTotal),
				port.F("retention", uc.retention.String()),
			)
			return
		}

		deleted, err := uc.store.DeleteExpired(ctx, cutoff, uc.batchSize)
		if err != nil {
			// 进程关闭导致 ctx 取消时，DELETE 会以 context.Canceled 失败；
			// 这是预期退出而不是 MySQL 故障，按取消记录 INFO，避免误导运维。
			if ctx.Err() != nil {
				uc.logger.Info("task history cleanup cancelled",
					port.F("deleted", deletedTotal),
					port.F("retention", uc.retention.String()),
				)
				return
			}
			uc.logger.Warn("task history cleanup failed",
				port.F("batch_size", uc.batchSize),
				port.F("deleted", deletedTotal),
				port.F("retention", uc.retention.String()),
				port.F("error", err),
			)
			return
		}
		deletedTotal += deleted

		// 不足一批说明已经删完（或本轮没有过期记录），结束本轮。
		if deleted < uc.batchSize {
			break
		}
	}

	uc.logger.Info("task history cleanup finished",
		port.F("deleted", deletedTotal),
		port.F("retention", uc.retention.String()),
		port.F("batch_size", uc.batchSize),
	)
}
