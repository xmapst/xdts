package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
	"xdts.io/mysql/internal/credential"
)

// sqliteHeader is the magic string every SQLite database file starts with.
const sqliteHeader = "SQLite format 3\x00"

// sqlitePragmas are applied to every pooled connection when it is opened.
var sqlitePragmas = []string{
	"foreign_keys=ON",
	"synchronous=FULL",
	"journal_mode=WAL",
	"journal_size_limit=104857600",
	"busy_timeout=5000",
	"cache_size=-131072",
	"mmap_size=536870912",
	"temp_store=MEMORY",
	"locking_mode=EXCLUSIVE",
}

// snapshotRow is one saved snapshot: either the inline payload or a manifest of
// chunks kept in snapshotChunk rows.
type snapshotRow struct {
	ID      string `gorm:"column:id;primaryKey"`
	Version int    `gorm:"column:version;not null"`
	Payload []byte `gorm:"column:payload"`
	Size    int64  `gorm:"column:size;not null;default:0"`
	Chunks  int    `gorm:"column:chunks;not null;default:0"`
	Hash    []byte `gorm:"column:hash"`
}

// TableName maps the row to runtime.
func (snapshotRow) TableName() string { return "runtime" }

// snapshotChunk is one slice of a snapshot larger than inlineSnapshotLimit.
type snapshotChunk struct {
	ID      string `gorm:"column:id;primaryKey"`
	Payload []byte `gorm:"column:payload;not null"`
}

// TableName maps the row to runtime_chunks.
func (snapshotChunk) TableName() string { return "runtime_chunks" }

// Runtime keeps encoded state independently of its callers.
type Runtime struct {
	key     *credential.Box
	orm     *gorm.DB
	barrier barrierGate
	shared  *NodeMySQL
}

// SQLite uses the local private database for runtime state.
type SQLite struct{ *Runtime }

// Load decodes a saved snapshot into value and reports whether key exists.
func (s *Runtime) Load(key string, value any) (bool, error) {
	if err := validateKey(key); err != nil {
		return false, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var payload []byte
	var found bool
	err := s.transaction(ctx, func(tx *gorm.DB) error {
		var err error
		payload, found, err = readSnapshot(tx, key)
		return err
	})
	if err != nil {
		return false, fmt.Errorf("read runtime snapshot: %w", err)
	}
	if !found {
		return false, nil
	}
	payload, err = s.key.Open("runtime/data/"+key, payload)
	if err != nil {
		return false, err
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.UseNumber()
	if err := decoder.Decode(value); err != nil {
		return false, errors.New("decode runtime snapshot failed")
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return false, errors.New("runtime snapshot contains trailing data")
	}
	return true, nil
}

// Save atomically persists the encoded snapshot, including any body chunks.
func (s *Runtime) Save(key string, value any) error {
	return s.Apply([]Item{{Key: key, Value: value}})
}

// Apply atomically saves or deletes every item in one transaction.
func (s *Runtime) Apply(items []Item) error {
	payloads := make([][]byte, len(items))
	for i, item := range items {
		if err := validateKey(item.Key); err != nil {
			return err
		}
		if item.Delete {
			continue
		}
		payload, err := json.Marshal(item.Value)
		if err != nil {
			return errors.New("encode runtime snapshot failed")
		}
		if len(payload) > maxSnapshotSize {
			return errors.New("runtime snapshot exceeds 256 MiB limit")
		}
		payloads[i] = s.key.Seal("runtime/data/"+item.Key, payload)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := s.transaction(ctx, func(tx *gorm.DB) error {
		for i, item := range items {
			var err error
			if item.Delete {
				err = deleteSnapshot(tx, item.Key)
			} else {
				err = writeSnapshot(tx, item.Key, payloads[i])
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("persist runtime snapshot batch: %w", err)
	}
	return nil
}

// Delete atomically removes a snapshot and its chunks; a missing key succeeds.
func (s *Runtime) Delete(key string) error {
	if err := validateKey(key); err != nil {
		return err
	}
	return s.Apply([]Item{{Key: key, Delete: true}})
}

// Keys lists snapshot identities for an offline, bounded-document conversion.
func (s *Runtime) Keys(prefix string) ([]string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var keys []string
	err := s.withORM(ctx, func(db *gorm.DB) error {
		return db.Model(&snapshotRow{}).Where("substr(id, 1, ?) = ?", len(prefix), prefix).Order("id").Pluck("id", &keys).Error
	})
	return keys, err
}

// KeysInRange reads an ordered page from the primary-key index.
func (s *Runtime) KeysInRange(ctx context.Context, start, end string, limit int) ([]string, error) {
	if err := validateKey(start); err != nil {
		return nil, err
	}
	if err := validateKey(end); err != nil {
		return nil, err
	}
	if limit <= 0 || start >= end {
		return nil, errors.New("invalid runtime key range")
	}
	var keys []string
	err := s.withORM(ctx, func(db *gorm.DB) error {
		return db.Model(&snapshotRow{}).Where("id >= ? AND id < ?", start, end).Order("id").Limit(limit).Pluck("id", &keys).Error
	})
	return keys, err
}

// Close releases the runtime database.
func (s *Runtime) Close() error {
	if s.shared != nil {
		return nil // The Node service owns the shared database and its lease.
	}
	sqlDB, err := s.orm.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}

func (s *Runtime) transaction(ctx context.Context, operation func(*gorm.DB) error) error {
	if s.shared != nil {
		return s.shared.Transaction(ctx, operation)
	}
	return s.orm.WithContext(ctx).Transaction(operation)
}

func (s *Runtime) withORM(ctx context.Context, operation func(*gorm.DB) error) error {
	if s.shared != nil {
		return s.shared.WithORM(ctx, operation)
	}
	return operation(s.orm.WithContext(ctx))
}

func validateKey(key string) error {
	if strings.TrimSpace(key) == "" || len(key) > 512 {
		return errors.New("runtime snapshot key must contain 1 to 512 bytes")
	}
	return nil
}

var (
	_ Interface      = (*SQLite)(nil)
	_ Transactor     = (*SQLite)(nil)
	_ KeyRangeLister = (*SQLite)(nil)
	_ Deleter        = (*SQLite)(nil)
)

// NewSQLite opens a private pure-Go SQLite database and prepares its tables.
func NewSQLite(path string) (*SQLite, error) {
	return NewSQLiteWithKeyFile(path, "")
}

// NewSQLiteWithKeyFile uses an existing encryption key when keyFile is set.
func NewSQLiteWithKeyFile(path, keyFile string) (*SQLite, error) {
	if strings.TrimSpace(path) == "" {
		return nil, errors.New("storage path is required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("create storage directory: %w", err)
	}
	if err := prepareStorageFile(path); err != nil {
		return nil, err
	}
	orm, err := gorm.Open(sqlite.Open(sqliteDSN(path)), &gorm.Config{
		SkipDefaultTransaction: true, DisableAutomaticPing: true, Logger: logger.Discard,
	})
	if err != nil {
		return nil, fmt.Errorf("open runtime store: %w", err)
	}
	sqlDB, err := orm.DB()
	if err != nil {
		return nil, fmt.Errorf("open runtime store: %w", err)
	}
	// The owner serializes access; one connection also rules out SQLITE_BUSY
	// when a read transaction would upgrade to a write.
	sqlDB.SetMaxOpenConns(1)
	sqlDB.SetMaxIdleConns(1)
	sqlDB.SetConnMaxLifetime(0)
	if err := orm.AutoMigrate(&snapshotRow{}, &snapshotChunk{}, &barrierRow{}); err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("prepare runtime store: %w", err)
	}
	if err := migrateRuntime(orm); err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("migrate runtime store: %w", err)
	}
	key, err := credential.Local(keyFile, path+".xdts-key")
	if err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	s := &SQLite{Runtime: &Runtime{orm: orm, key: key}}
	if err = orm.Transaction(s.encryptRuntime); err != nil {
		_ = sqlDB.Close()
		return nil, err
	}
	return s, nil
}

// prepareStorageFile creates a private database file or verifies its SQLite header.
func prepareStorageFile(path string) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("prepare storage file: %w", err)
	}
	defer file.Close()
	header := make([]byte, len(sqliteHeader))
	n, err := io.ReadFull(file, header)
	switch {
	case errors.Is(err, io.EOF):
		return nil // New or empty file.
	case err != nil && !errors.Is(err, io.ErrUnexpectedEOF):
		return fmt.Errorf("read storage file: %w", err)
	case n < len(header) || string(header) != sqliteHeader:
		return errors.New("storage file is not a SQLite database")
	}
	return nil
}

func sqliteDSN(path string) string {
	query := url.Values{}
	for _, pragma := range sqlitePragmas {
		query.Add("_pragma", pragma)
	}
	opaque := strings.NewReplacer("?", "%3f", "#", "%23").Replace(path)
	return "file:" + opaque + "?" + query.Encode()
}
