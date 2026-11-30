package storage

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"time"

	"github.com/axllent/mailpit/config"
	"github.com/axllent/mailpit/internal/logger"
	"github.com/axllent/mailpit/server/websockets"
	"github.com/leporo/sqlf"
)

const (
	// minReclaimFreePages is the minimum number of freelist pages that must be pending before
	// space is reclaimed, so a handful of small deletions does not trigger work every minute.
	minReclaimFreePages = 64
	// incrementalVacuumBatch is the number of freelist pages moved to the end of the database
	// file in a single incremental_vacuum call.
	incrementalVacuumBatch = 256
	// incrementalVacuumMaxDuration bounds how long each minute's reclamation holds the single
	// database connection, so the API stays responsive while messages keep arriving.
	incrementalVacuumMaxDuration = 200 * time.Millisecond
)

// Database cron runs every minute
func dbCron(ctx context.Context) {
	if config.DisableAutoVACUUM {
		if sqlDriver == "rqlite" {
			logger.Log().Warn("[db] disable-auto-vacuum has no effect as rqlite handles vacuuming automatically")
		} else {
			logger.Log().Infof("[db] auto-VACUUM is disabled")
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(60 * time.Second):
		}

		// prune first so the reclamation below can reuse the pages this frees
		pruneMessages()

		// reclamation runs on every tick regardless of recent writes: the database is written to
		// every minute, so an idle-based gate would never open
		reclaimDeletedSpace()
	}
}

// configureIncrementalAutoVacuum switches a SQLite database to incremental auto-vacuum mode. In this
// mode deleted pages are tracked on a freelist and PRAGMA incremental_vacuum reclaims them in small
// batches, so space can be returned while the database keeps being written to, instead of rewriting
// the whole file with a full VACUUM.
func configureIncrementalAutoVacuum() error {
	if sqlDriver != "sqlite" || config.DisableAutoVACUUM {
		return nil
	}

	mode, err := pragmaInt("PRAGMA auto_vacuum")
	if err != nil {
		return fmt.Errorf("read auto_vacuum: %w", err)
	}

	// 2 = INCREMENTAL; the mode is persistent, so this is a one-off conversion
	if mode == 2 {
		return nil
	}

	if _, err := db.Exec("PRAGMA auto_vacuum=INCREMENTAL"); err != nil {
		return fmt.Errorf("enable incremental auto_vacuum: %w", err)
	}

	// the new mode only takes effect once the database is rebuilt. This one-off VACUUM runs during
	// startup, before the HTTP and SMTP servers start accepting connections.
	logger.Log().Info("[db] converting database to incremental auto-vacuum mode")

	start := time.Now()
	if _, err := db.Exec("VACUUM"); err != nil {
		return fmt.Errorf("convert database to incremental auto_vacuum: %w", err)
	}

	logger.Log().Infof("[db] database converted to incremental auto-vacuum in %s", time.Since(start))

	return nil
}

// pragmaInt returns the single integer value of a PRAGMA query.
func pragmaInt(query string) (int64, error) {
	var value int64
	if err := db.QueryRow(query).Scan(&value); err != nil {
		return 0, err
	}

	return value, nil
}

// reclaimDeletedSpace returns freelist pages to the operating system in bounded batches. It runs every
// minute while the database is being written to: each run is time-boxed so the API is never blocked for
// long, and pages left over are reclaimed on the following ticks. A PASSIVE checkpoint folds WAL frames
// back into the database on every tick; once the freelist is fully drained a TRUNCATE checkpoint shrinks
// the WAL file as well.
func reclaimDeletedSpace() {
	if sqlDriver != "sqlite" || config.DisableAutoVACUUM {
		return
	}

	// a PASSIVE checkpoint does not wait for readers or writers, which keeps the WAL file converging
	// while messages keep arriving
	if !config.DisableWAL {
		if _, err := db.Exec("PRAGMA wal_checkpoint(PASSIVE)"); err != nil {
			logger.Log().Errorf("[db] WAL checkpoint: %s", err.Error())
		}
	}

	freePages, err := pragmaInt("PRAGMA freelist_count")
	if err != nil {
		logger.Log().Errorf("[db] read freelist_count: %s", err.Error())
		return
	}

	if freePages < minReclaimFreePages {
		return
	}

	pageSize, err := pragmaInt("PRAGMA page_size")
	if err != nil {
		logger.Log().Errorf("[db] read page_size: %s", err.Error())
		return
	}

	logger.Log().Infof("[db] reclaiming %d freelist page(s) (~%d bytes) from deleted messages", freePages, freePages*pageSize)

	deadline := time.Now().Add(incrementalVacuumMaxDuration)
	reclaimed := int64(0)

	// once reclamation has started it continues until the freelist is empty across as many ticks as
	// it takes, so a remainder below minReclaimFreePages cannot get stuck forever
	for {
		freePages, err = pragmaInt("PRAGMA freelist_count")
		if err != nil {
			logger.Log().Errorf("[db] read freelist_count: %s", err.Error())
			return
		}

		if freePages == 0 {
			break
		}

		if _, err := db.Exec(fmt.Sprintf("PRAGMA incremental_vacuum(%d)", incrementalVacuumBatch)); err != nil {
			logger.Log().Errorf("[db] incremental_vacuum: %s", err.Error())
			return
		}

		reclaimed += min(int64(incrementalVacuumBatch), freePages)

		// hand the connection back so the API can be served; the next cron tick carries on
		if time.Now().After(deadline) {
			logger.Log().Debugf("[db] reclaimed %d freelist page(s) this run, continuing next minute", reclaimed)
			return
		}
	}

	// all reclaimable space is back in the file, so truncate the WAL file too
	if !config.DisableWAL {
		if _, err := db.Exec("PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
			logger.Log().Errorf("[db] WAL truncate checkpoint: %s", err.Error())
		}
	}

	if err := SettingPut("DeletedSize", "0"); err != nil {
		logger.Log().Errorf("[db] %s", err.Error())
	}

	logger.Log().Infof("[db] reclaimed %d freelist page(s), database space fully recovered", reclaimed)
}

// PruneMessages will auto-delete the oldest messages if messages > config.MaxMessages.
// Set config.MaxMessages to 0 to disable.
// maxAgeCutoff returns the Unix timestamp (in milliseconds) before which messages are
// older than the given number of hours. ok is false when hours is not positive, or is
// too large to represent as a time.Duration: an overflowed duration can put the cutoff
// in the future, which would delete every message.
func maxAgeCutoff(now time.Time, hours int) (ts int64, ok bool) {
	if hours <= 0 || int64(hours) > math.MaxInt64/int64(time.Hour) {
		return 0, false
	}

	return now.Add(-time.Duration(hours) * time.Hour).UnixMilli(), true
}

func pruneMessages() {
	if config.MaxMessages < 1 && config.MaxAgeInHours == 0 {
		return
	}

	start := time.Now()

	ids := []string{}
	idsSeen := make(map[string]bool)
	var prunedSize uint64
	var size float64 // use float64 for rqlite compatibility

	// prune using `--max` if set
	if config.MaxMessages > 0 && CountTotal() > uint64(config.MaxMessages) {
		offset := config.MaxMessages
		if config.DemoMode {
			offset = 500
		}
		q := sqlf.Select("ID, Size").
			From(tenant("mailbox")).
			OrderBy("Created DESC").
			Limit(5000).
			Offset(offset)

		if err := q.QueryAndClose(
			context.TODO(), db, func(row *sql.Rows) {
				var id string

				if err := row.Scan(&id, &size); err != nil {
					logger.Log().Errorf("[db] %s", err.Error())
					return
				}
				ids = append(ids, id)
				idsSeen[id] = true
				prunedSize = prunedSize + uint64(size)

			},
		); err != nil {
			logger.Log().Errorf("[db] %s", err.Error())
			return
		}
	}

	// prune using `--max-age` if set
	ts, maxAgeOK := maxAgeCutoff(time.Now(), config.MaxAgeInHours)
	if config.MaxAgeInHours > 0 && !maxAgeOK {
		logger.Log().Errorf("[db] max-age of %d hours is out of range, skipping age-based pruning", config.MaxAgeInHours)
	}
	if maxAgeOK {
		q := sqlf.Select("ID, Size").
			From(tenant("mailbox")).
			Where("Created < ?", ts).
			Limit(5000)

		if err := q.QueryAndClose(context.TODO(), db, func(row *sql.Rows) {
			var id string

			if err := row.Scan(&id, &size); err != nil {
				logger.Log().Errorf("[db] %s", err.Error())
				return
			}

			if _, exists := idsSeen[id]; !exists {
				ids = append(ids, id)
				idsSeen[id] = true
				prunedSize = prunedSize + uint64(size)
			}

		}); err != nil {
			logger.Log().Errorf("[db] %s", err.Error())
			return
		}
	}

	if len(ids) == 0 {
		return
	}

	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		logger.Log().Errorf("[db] %s", err.Error())
		return
	}

	// roll back if it fails
	defer func() { _ = tx.Rollback() }()

	// the IDs are deleted in parts, as a statement can only have so many placeholders
	for _, chunk := range chunkBy(ids, maxSQLVariables) {
		args := idArgs(chunk)

		for _, table := range []string{"mailbox_data", "message_tags", "mailbox"} {
			if _, err = tx.Exec(`DELETE FROM `+tenant(table)+` WHERE ID IN `+inPlaceholders(len(chunk)), args...); err != nil { // #nosec
				logger.Log().Errorf("[db] %s", err.Error())
				return
			}
		}
	}

	if err = tx.Commit(); err != nil {
		logger.Log().Errorf("[db] %s", err.Error())
	} else {
		for _, id := range ids {
			invalidateEnvelopeCache(id)
		}
	}

	if err := pruneUnusedTags(); err != nil {
		logger.Log().Errorf("[db] %s", err.Error())
	}

	addDeletedSize(prunedSize)
	dbLastAction.touch()

	elapsed := time.Since(start)
	logger.Log().Debugf("[db] auto-pruned %d messages in %s", len(ids), elapsed)

	logMessagesDeleted(len(ids))

	if config.DemoMode {
		reclaimDeletedSpace()
	}

	websockets.Broadcast("prune", nil)
}
