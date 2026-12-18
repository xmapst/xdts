package p2p

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"

	"xdts.io/mysql/internal/credential"
	"xdts.io/mysql/internal/store"
	"xdts.io/mysql/internal/transport"
)

type inboxRow struct {
	Sequence   uint64 `gorm:"primaryKey;autoIncrement"`
	ID         string `gorm:"size:64;not null;uniqueIndex"`
	Queue      string `gorm:"size:180;not null;index"`
	Size       int64  `gorm:"not null"`
	Body       []byte `gorm:"type:longblob;not null"`
	Path       string `gorm:"size:512;not null"`
	Digest     string `gorm:"size:64;not null"`
	Claim      string `gorm:"size:64;not null"`
	ClaimUntil int64  `gorm:"not null"`
	Encrypted  bool
	Fence      string `gorm:"size:64;not null"`
}

// TableName maps the row to xdts_p2p_inbox.
func (inboxRow) TableName() string { return "xdts_p2p_inbox" }

type inboxReceiptRow struct {
	ID string `gorm:"primaryKey;size:64"`
}

// TableName maps the row to xdts_p2p_inbox_receipt.
func (inboxReceiptRow) TableName() string { return "xdts_p2p_inbox_receipt" }

// sharedInboxReceiptRow adds an acceptance timestamp only on a shared MySQL Node.
type sharedInboxReceiptRow struct {
	ID         string `gorm:"primaryKey;size:64"`
	AcceptedAt int64  `gorm:"not null;default:0;index"`
}

func (sharedInboxReceiptRow) TableName() string { return (inboxReceiptRow{}).TableName() }

type localCursorRow struct {
	Pipeline string `gorm:"primaryKey;size:128"`
	Sequence uint64 `gorm:"not null"`
}

// TableName maps the row to xdts_p2p_local_cursor.
func (localCursorRow) TableName() string { return "xdts_p2p_local_cursor" }

type inbox struct {
	key        *credential.Box
	db         database
	close      func() error
	initialize func(context.Context, func(*gorm.DB) error) error
	payloadDir string
	filesGate  chan struct{}
	// quota is what deliveries in flight have reserved.
	quota inboxQuota
	// accepted schedules periodic receipt cleanup.
	accepted atomic.Uint64
}

var errAlreadyProcessed = errors.New("P2P delivery was already processed")

type localDatabase struct{ db *gorm.DB }

// WithORM runs an operation against the local inbox database with the supplied context.
func (d localDatabase) WithORM(ctx context.Context, operation func(*gorm.DB) error) error {
	return operation(d.db.WithContext(ctx))
}

// Transaction runs an inbox operation in a database transaction.
func (d localDatabase) Transaction(ctx context.Context, operation func(*gorm.DB) error) error {
	return d.db.WithContext(ctx).Transaction(operation)
}

// put returns only after the inbox transaction commits. Successful processing
// receipts remain independently of payloads, so a lost RPC reply is harmless.
func (i *inbox) put(ctx context.Context, queue, id string, body []byte) error {
	return i.putReader(ctx, queue, id, int64(len(body)), digest(body), bytes.NewReader(body))
}

// putReader reserves quota before streaming a payload to an immutable file. SQLite indexes the
// file after fsync. Duplicate deliveries need no additional space. An over-quota body is
// checked and rejected without being stored.
func (i *inbox) putReader(ctx context.Context, queue, id string, size int64, expected string, reader io.Reader) error {
	known, err := i.known(ctx, id)
	if err != nil {
		return err
	}
	if known {
		return skip(ctx, reader, size, expected)
	}
	release, err := i.reserve(ctx, queue, size)
	if errors.Is(err, transport.ErrNack) {
		if err := skip(ctx, reader, size, expected); err != nil {
			return err
		}
		return transport.ErrNack
	}
	if err != nil {
		return err
	}
	defer release()
	row := inboxRow{ID: id, Queue: queue, Size: size, Digest: expected, Body: []byte{}}
	if i.payloadDir == "" {
		body, err := io.ReadAll(io.LimitReader(reader, size+1))
		if err != nil || int64(len(body)) != size || digest(body) != expected {
			return errInvalid
		}
		row.Body = body
		if i.key != nil {
			row.Body = i.key.Seal("inbox/"+queue+"/"+id, body)
			row.Encrypted = true
		}
	} else {
		file, err := os.CreateTemp(i.payloadDir, ".incoming-*.part")
		if err != nil {
			return err
		}
		defer func() { _ = file.Close(); _ = os.Remove(file.Name()) }()
		if isControlQueue(queue) && i.key != nil {
			plain, err := io.ReadAll(io.LimitReader(reader, size+1))
			if err != nil || int64(len(plain)) != size || digest(plain) != expected {
				return errInvalid
			}
			if _, err = file.Write(i.key.Seal("inbox/"+queue+"/"+id, plain)); err != nil {
				return err
			}
			row.Encrypted = true
		} else {
			hash := sha256.New()
			count, err := io.CopyBuffer(io.MultiWriter(file, hash), io.LimitReader(reader, size+1), make([]byte, 1<<20))
			if err != nil || count != size || hex.EncodeToString(hash.Sum(nil)) != expected || ctx.Err() != nil {
				return errInvalid
			}
		}
		if err := file.Sync(); err != nil {
			return err
		}
		if err := file.Close(); err != nil {
			return err
		}
		if err := i.lockFiles(ctx); err != nil {
			return err
		}
		defer i.unlockFiles()
		row.Path = filepath.Join(i.payloadDir, id)
		if err := os.Rename(file.Name(), row.Path); err != nil {
			return err
		}
		if err := syncDirectory(i.payloadDir); err != nil {
			return err
		}
	}
	err = i.putRecord(ctx, row)
	if errors.Is(err, errAlreadyProcessed) {
		if row.Path != "" {
			_ = os.Remove(row.Path)
		}
		return nil
	}
	if err != nil && row.Path != "" {
		// A failed commit may have succeeded remotely. Reconcile under the same
		// file gate before removing; uncertain files are reclaimed by safe GC.
		bounded, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		var count int64
		lookupErr := i.db.WithORM(bounded, func(tx *gorm.DB) error { return tx.Model(&inboxRow{}).Where("id = ?", row.ID).Count(&count).Error })
		cancel()
		if lookupErr == nil && count == 0 {
			_ = os.Remove(row.Path)
		}
	}
	return err
}

func (i *inbox) putRecord(ctx context.Context, row inboxRow) error {
	return i.db.Transaction(ctx, func(tx *gorm.DB) error {
		var receipt inboxReceiptRow
		err := tx.First(&receipt, "id = ?", row.ID).Error
		if err == nil {
			return errAlreadyProcessed
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		var existing inboxRow
		err = tx.First(&existing, "id = ?", row.ID).Error
		if err == nil {
			return nil
		}
		if !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		// The reservation made before the body was read has kept the others out of this room;
		// what is stored is what counts here, and this is the check that the room is there.
		fit, err := i.fits(tx, row.Queue, row.Size, 0, 0)
		if err != nil {
			return err
		}
		if !fit {
			return transport.ErrNack
		}
		return tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&row).Error
	})
}

// take claims the next delivery. Ordered consumers wait for the head row or reclaim their own
// outstanding claim. Unordered consumers can skip rows held by other workers.
// A pipeline dispatcher skips only rows already handed to its own workers.
// Its cursor is local to one lease and resets on every consumer restart.
func (i *inbox) take(ctx context.Context, queue string, ordered bool, fence string, after uint64) (inboxRow, bool, error) {
	var row inboxRow
	claimed := false
	reclaimed := false
	err := i.db.Transaction(ctx, func(tx *gorm.DB) error {
		now, err := databaseNow(tx)
		if err != nil {
			return err
		}
		next := tx.Select("sequence", "id", "queue", "claim_until", "fence").Where("queue = ? AND sequence > ?", queue, after)
		if !ordered {
			next = next.Where("claim_until <= ?", now)
		}
		err = next.Order("sequence").First(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		live := row.ClaimUntil > now
		if ordered && live && row.Fence != fence {
			return nil
		}
		reclaimed = ordered && live
		token, err := newSecret()
		if err != nil {
			return err
		}
		guard, arguments := "sequence = ? AND claim_until <= ?", []any{row.Sequence, now}
		if ordered {
			guard, arguments = "sequence = ? AND (claim_until <= ? OR fence = ?)", []any{row.Sequence, now, fence}
		}
		result := tx.Model(&inboxRow{}).Where(guard, arguments...).Updates(map[string]any{"claim": token, "claim_until": now + 120_000, "fence": fence})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return nil
		}
		if err := tx.First(&row, "sequence = ?", row.Sequence).Error; err != nil {
			return err
		}
		claimed = true
		return nil
	})
	if err == nil && claimed && reclaimed {
		slog.Warn("p2p unfinished delivery reclaimed", slog.String("queue", queue), slog.Uint64("sequence", row.Sequence))
	}
	if err == nil && claimed && row.Path != "" {
		body, reason, readErr := i.loadPayload(row)
		if readErr != nil {
			_ = i.finish(ctx, row, false)
			return row, false, readErr
		}
		if reason != "" {
			return i.rejectPayload(ctx, row, reason)
		}
		row.Body = body
	} else if err == nil && claimed && row.Encrypted {
		body, openErr := i.decryptPayload(row, row.Body)
		if openErr != nil {
			_ = i.finish(ctx, row, false)
			return row, false, openErr
		}
		if int64(len(body)) != row.Size || digest(body) != row.Digest {
			return i.rejectPayload(ctx, row, "payload failed its integrity check")
		}
		row.Body = body
	}
	return row, claimed, err
}

// loadPayload reads a claimed row's payload file back and checks it against the size
// and digest recorded when it was stored. A reason is returned for a payload that can
// never be read back correctly: a record that does not describe a file of the payload
// directory, a file that is gone, or one whose contents differ. An error is returned
// for a read that failed and may succeed later.
func (i *inbox) loadPayload(row inboxRow) ([]byte, string, error) {
	if row.Path != filepath.Join(i.payloadDir, row.ID) || row.Size <= 0 || row.Size > int64(transport.MaxMessageSize) {
		return nil, "payload record is invalid", nil
	}
	file, err := os.Open(row.Path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, "payload file is missing", nil
	}
	if err != nil {
		return nil, "", err
	}
	limit := row.Size + 1
	if row.Encrypted {
		limit += 28
	}
	body, err := io.ReadAll(io.LimitReader(file, limit))
	_ = file.Close()
	if err != nil {
		return nil, "", err
	}
	if row.Encrypted {
		body, err = i.decryptPayload(row, body)
		if err != nil {
			return nil, "", err
		}
	}
	if int64(len(body)) != row.Size || digest(body) != row.Digest {
		return nil, "payload failed its integrity check", nil
	}
	return body, "", nil
}

func (i *inbox) decryptPayload(row inboxRow, body []byte) ([]byte, error) {
	if i.key == nil {
		return nil, credential.ErrAuthentication
	}
	return i.key.Open("inbox/"+row.Queue+"/"+row.ID, body)
}

// rejectPayload discards a claimed row whose payload can never be read back. The row
// cannot be delivered and, as the head of its queue, would hold back every row behind
// it for ever, with a consumer polling it in vain. Its message is lost, which is why
// the removal is logged.
func (i *inbox) rejectPayload(ctx context.Context, row inboxRow, reason string) (inboxRow, bool, error) {
	slog.Error("p2p delivery payload rejected", slog.String("queue", row.Queue), slog.Uint64("sequence", row.Sequence), slog.String("reason", reason))
	if err := i.discard(ctx, row); err != nil {
		_ = i.finish(ctx, row, false)
		return row, false, err
	}
	return row, false, nil
}

// rowOutcome describes how to settle a claimed inbox delivery.
type rowOutcome int

const (
	// rowReleased returns the row to its queue, to be delivered again.
	rowReleased rowOutcome = iota
	// rowAccepted removes the row and records a receipt of it, so that a delivery of
	// the same id that arrives later is not processed again.
	rowAccepted
	// rowDiscarded removes the row without a receipt.
	rowDiscarded
)

// finish records the outcome of a delivery: an accepted row is removed and receipted,
// and the claim of a row that was not accepted is released.
func (i *inbox) finish(ctx context.Context, row inboxRow, accepted bool) error {
	if accepted {
		return i.conclude(ctx, row, rowAccepted)
	}
	return i.conclude(ctx, row, rowReleased)
}

// discard removes a rejected delivery without issuing an acceptance receipt.
func (i *inbox) discard(ctx context.Context, row inboxRow) error {
	return i.conclude(ctx, row, rowDiscarded)
}

func (i *inbox) conclude(ctx context.Context, row inboxRow, outcome rowOutcome) error {
	if row.Path != "" {
		if err := i.lockFiles(ctx); err != nil {
			return err
		}
		defer i.unlockFiles()
	}
	err := i.db.Transaction(ctx, func(tx *gorm.DB) error {
		if outcome == rowReleased {
			return tx.Model(&inboxRow{}).Where("sequence = ? AND claim = ?", row.Sequence, row.Claim).Updates(map[string]any{"claim": "", "claim_until": 0}).Error
		}
		result := tx.Where("sequence = ? AND claim = ?", row.Sequence, row.Claim).Delete(&inboxRow{})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != 1 {
			return transport.ErrLeaseLost
		}
		if outcome == rowDiscarded {
			return nil
		}
		return i.recordReceipt(tx, row.ID)
	})
	if err != nil || outcome == rowReleased || row.Path == "" {
		return err
	}
	if row.Path != filepath.Join(i.payloadDir, row.ID) {
		if outcome == rowDiscarded {
			// A record that does not describe a file of ours has no file of ours to remove.
			return nil
		}
		return errInvalid
	}
	_ = os.Remove(row.Path)
	return nil
}

func (i *inbox) recordReceipt(tx *gorm.DB, id string) error {
	if i.initialize != nil {
		now, err := databaseNow(tx)
		if err != nil {
			return err
		}
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&sharedInboxReceiptRow{ID: id, AcceptedAt: now}).Error; err != nil {
			return err
		}
		if i.accepted.Add(1)%inboxSweepEvery == 0 {
			return sweepSharedInboxReceipts(tx, now)
		}
		return nil
	}
	if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&inboxReceiptRow{ID: id}).Error; err != nil {
		return err
	}
	return i.sweepInboxReceipts(tx)
}

func (i *inbox) releaseForeignClaims(ctx context.Context, queue, fence string) error {
	return i.db.WithORM(ctx, func(tx *gorm.DB) error {
		return tx.Model(&inboxRow{}).Where("queue = ? AND fence <> ?", queue, fence).Updates(map[string]any{"claim": "", "claim_until": 0}).Error
	})
}

func (i *inbox) lockFiles(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case i.filesGate <- struct{}{}:
		return nil
	}
}

func (i *inbox) unlockFiles() { <-i.filesGate }

// gcPayloadFiles runs only while finalization and removal are excluded. During
// normal operation incoming files belong to active streams; after startup's
// exclusive SQLite open, abandoned incoming files can also be removed.
func (i *inbox) gcPayloadFiles(ctx context.Context, startup bool) error {
	if i.payloadDir == "" {
		return nil
	}
	if err := i.lockFiles(ctx); err != nil {
		return err
	}
	defer i.unlockFiles()
	entries, err := os.ReadDir(i.payloadDir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		name := entry.Name()
		if entry.IsDir() {
			continue
		}
		if startup && strings.HasPrefix(name, ".incoming-") && strings.HasSuffix(name, ".part") {
			if err := os.Remove(filepath.Join(i.payloadDir, name)); err != nil {
				return err
			}
			continue
		}
		if len(name) != 64 {
			continue
		}
		if _, err := hex.DecodeString(name); err != nil {
			continue
		}
		var count int64
		if err := i.db.WithORM(ctx, func(tx *gorm.DB) error {
			return tx.Model(&inboxRow{}).Where("id = ? AND path = ?", name, filepath.Join(i.payloadDir, name)).Count(&count).Error
		}); err != nil {
			return err
		}
		if count == 0 {
			if err := os.Remove(filepath.Join(i.payloadDir, name)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}
	return nil
}

func (i *inbox) cursors(ctx context.Context) (map[string]uint64, error) {
	values := map[string]uint64{}
	err := i.db.WithORM(ctx, func(tx *gorm.DB) error {
		var rows []localCursorRow
		if err := tx.Find(&rows).Error; err != nil {
			return err
		}
		for _, row := range rows {
			values[row.Pipeline] = row.Sequence
		}
		return nil
	})
	return values, err
}

func (i *inbox) saveCursor(ctx context.Context, pipeline string, sequence uint64) error {
	return i.db.WithORM(ctx, func(tx *gorm.DB) error { return tx.Save(&localCursorRow{Pipeline: pipeline, Sequence: sequence}).Error })
}

func (i *inbox) count(ctx context.Context, queue string) (int, error) {
	var count int64
	err := i.db.WithORM(ctx, func(tx *gorm.DB) error { return tx.Model(&inboxRow{}).Where("queue = ?", queue).Count(&count).Error })
	return int(count), err
}

func openInbox(path, keyFile string) (*inbox, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, errors.New("create P2P inbox directory failed")
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, errors.New("prepare P2P inbox failed")
	}
	_ = file.Close()
	escaped := strings.NewReplacer("?", "%3f", "#", "%23").Replace(path)
	dsn := "file:" + escaped + "?_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=busy_timeout(5000)&_pragma=locking_mode(EXCLUSIVE)"
	db, err := gorm.Open(sqlite.Open(dsn), &gorm.Config{SkipDefaultTransaction: true, Logger: logger.Discard})
	if err != nil {
		return nil, errors.New("open P2P inbox failed")
	}
	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}
	sqlDB.SetMaxOpenConns(1)
	sqlDB.SetMaxIdleConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.WithContext(ctx).AutoMigrate(&inboxRow{}, &inboxReceiptRow{}, &localCursorRow{}); err != nil {
		_ = sqlDB.Close()
		return nil, errors.New("prepare P2P inbox tables failed")
	}
	if err := db.WithContext(ctx).Model(&inboxRow{}).Where("claim_until <> 0").Updates(map[string]any{"claim": "", "claim_until": 0}).Error; err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	payloadDir := path + ".payloads"
	if err := os.MkdirAll(payloadDir, 0o700); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	key, err := credential.Local(keyFile, path+".xdts-key")
	if err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	box := &inbox{key: key, db: localDatabase{db: db}, close: sqlDB.Close, payloadDir: payloadDir, filesGate: make(chan struct{}, 1)}
	if err := box.gcPayloadFiles(ctx, true); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	return box, nil
}

func openSharedInbox(db *store.NodeMySQL, key *credential.Box) (*inbox, error) {
	ctx, cancel := context.WithTimeout(db.Context(), 20*time.Second)
	defer cancel()
	if err := db.Initialize(ctx, func(tx *gorm.DB) error {
		return tx.Set("gorm:table_options", "ENGINE=InnoDB").AutoMigrate(&inboxRow{}, &sharedInboxReceiptRow{}, &localCursorRow{})
	}); err != nil {
		return nil, err
	}
	if err := db.WithORM(ctx, func(tx *gorm.DB) error {
		return tx.Model(&inboxRow{}).Where("claim_until <> 0").Updates(map[string]any{"claim": "", "claim_until": 0}).Error
	}); err != nil {
		return nil, err
	}
	box := &inbox{key: key, db: db, close: func() error { return nil }, initialize: db.Initialize}
	// Frequent promotions must not keep sending the next sweep further away.
	box.accepted.Store(inboxSweepEvery - 1)
	return box, nil
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}
