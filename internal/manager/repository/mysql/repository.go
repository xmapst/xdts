package mysql

import (
	"context"
	"errors"
	"reflect"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/schema"

	"xdts.io/mysql/internal/credential"
	statemodel "xdts.io/mysql/internal/manager/state"
	"xdts.io/mysql/internal/store"
)

const managerMetaTable = "xdts_manager_meta"

// database supplies database handles and transaction scopes. The
// manager actor owns the repository and its private committed row cache.
type database interface {
	WithORM(context.Context, func(*gorm.DB) error) error
	Transaction(context.Context, func(*gorm.DB) error) error
	Close() error
}

// Repository persists manager domains in typed tables. One Manager owner invokes
// every method synchronously. Committed rows are independent copies; preloaded
// borrows its state only inside the current callback, and cacheOwner records
// pointer identity without allowing another goroutine to read that state.
type Repository struct {
	key           *credential.Box
	db            database
	committed     map[string]map[string]Row
	active        *Repository
	boundTx       *gorm.DB
	preloaded     *statemodel.State
	cacheOwner    *statemodel.State
	instanceID    string
	cacheVersion  uint64
	loaded        bool
	shared        bool
	found         bool
	writeOccurred bool
	cacheValid    bool
	metricCache   *metricEncodingCache
}

func (r *Repository) initializeSchema() error {
	schema.RegisterSerializer("xdts_uuid", uuidSerializer{})
	schema.RegisterSerializer("xdts_json", jsonSerializer{})
	if _, err := r.rowRegistry(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	migrate := r.db.WithORM
	if locking, ok := r.db.(schemaLocker); ok {
		migrate = locking.WithSchemaLock
	}
	if err := migrate(ctx, func(orm *gorm.DB) error {
		models := append(r.rowModels(), &managerLockRow{}, &keyCheck{})
		models = append(models, historyModels()...)
		if err := orm.Set("gorm:table_options", "ENGINE=InnoDB").AutoMigrate(models...); err != nil {
			return err
		}
		return orm.Transaction(r.migrateSecrets)
	}); err != nil {
		if errors.Is(err, store.ErrOwnershipLost) {
			return store.ErrOwnershipLost
		}
		return errors.New("initialize manager domain tables failed")
	}
	return nil
}

// CheckOwnership validates the repository's database ownership.
func (r *Repository) CheckOwnership(ctx context.Context) error {
	if checker, ok := r.db.(store.OwnershipChecker); ok {
		return checker.CheckOwnership(ctx)
	}
	return nil
}

// Load reads persisted manager state into value and reports whether it exists.
func (r *Repository) Load(key string, value any) (bool, error) {
	if r.active != nil {
		return r.active.Load(key, value)
	}
	if r.shared && r.boundTx == nil {
		return false, errors.New("shared manager reads require an atomic state scope")
	}
	if key != "manager" {
		return false, errors.New("manager repository only supports the manager key")
	}
	destination, ok := value.(*statemodel.State)
	if !ok || destination == nil {
		return false, errors.New("manager repository requires a manager state destination")
	}
	if r.preloaded != nil {
		*destination = *r.preloaded.DeepCopy()
		return r.found, nil
	}
	schemas, err := r.rowRegistry()
	if err != nil {
		return false, err
	}
	var rows []Row
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	err = r.transaction(ctx, func(tx *gorm.DB) error {
		for _, model := range schemas {
			values := reflect.New(reflect.SliceOf(reflect.TypeOf(model).Elem()))
			if err := tx.Order("sequence ASC").Order("record_key ASC").Find(values.Interface()).Error; err != nil {
				return err
			}
			for i := 0; i < values.Elem().Len(); i++ {
				row, ok := values.Elem().Index(i).Addr().Interface().(Row)
				if !ok {
					return errors.New("invalid manager domain model")
				}
				rows = append(rows, row)
			}
		}
		meta := false
		for _, row := range rows {
			if row.TableName() == managerMetaTable {
				meta = true
				break
			}
		}
		if meta {
			return nil
		}
		if len(rows) != 0 {
			return errors.New("manager domain tables contain orphan records")
		}
		var count int64
		if err := tx.Raw("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = ?", "xdts_runtime_snapshots").Scan(&count).Error; err != nil {
			return err
		}
		if count == 0 {
			return nil
		}
		// Reject a retired manager archive before an empty typed database can
		// be initialized as a new cluster. Its payload is never loaded.
		if err := tx.Table("xdts_runtime_snapshots").Where("key_name = ?", []byte("manager")).Count(&count).Error; err != nil {
			return err
		}
		if count != 0 {
			return errors.New("retired manager snapshot storage is not supported")
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, store.ErrOwnershipLost) {
			return false, store.ErrOwnershipLost
		}
		return false, errors.New("read manager domain transaction failed")
	}
	if len(rows) == 0 {
		r.committed = make(map[string]map[string]Row)
		r.loaded = true
		return false, nil
	}
	for _, row := range rows {
		if err := r.transformSecrets(row, false); err != nil {
			return false, err
		}
	}
	baseline, err := copyCommittedRows(rows)
	if err != nil {
		return false, errors.New("manager domain records are invalid")
	}
	state, err := decodeRows(rows)
	if err != nil {
		return false, errors.New("decode manager domain records failed")
	}
	r.committed = baseline
	r.loaded = true
	*destination = state
	return true, nil
}

// Save persists manager state while retaining independent committed row copies.
func (r *Repository) Save(key string, value any) error {
	if r.active != nil {
		return r.active.Save(key, value)
	}
	if r.shared && r.boundTx == nil {
		return errors.New("shared manager writes require an atomic state scope")
	}
	if key != "manager" {
		return errors.New("manager repository only supports the manager key")
	}
	var state statemodel.State
	switch value := value.(type) {
	case statemodel.State:
		state = value
	case *statemodel.State:
		if value == nil {
			return errors.New("manager repository requires a manager state")
		}
		state = *value
	default:
		return errors.New("manager repository requires a manager state")
	}
	if !r.loaded {
		var previous statemodel.State
		if _, err := r.Load("manager", &previous); err != nil {
			return err
		}
	}
	encoded, err := encodeBorrowedRows(state, r.metricCache)
	if err != nil {
		return errors.New("encode manager domain records failed")
	}
	plan, err := r.planRowChanges(encoded)
	if err != nil {
		return errors.New("prepare manager domain changes failed")
	}
	if plan.empty() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := r.withORM(ctx, func(*gorm.DB) error { return nil }); err != nil {
			return errors.New("verify manager database ownership failed")
		}
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := r.transaction(ctx, func(tx *gorm.DB) error {
		if err := plan.apply(tx, r); err != nil {
			return err
		}
		return r.mirrorHistory(tx, plan)
	}); err != nil {
		if errors.Is(err, store.ErrOwnershipLost) {
			return store.ErrOwnershipLost
		}
		return errors.New("write manager domain transaction failed")
	}
	r.committed = plan.next
	r.writeOccurred = true
	r.found = true
	return nil
}

func (r *Repository) withORM(ctx context.Context, operation func(*gorm.DB) error) error {
	if r.boundTx != nil {
		return operation(r.boundTx)
	}
	return r.db.WithORM(ctx, operation)
}

func (r *Repository) transaction(ctx context.Context, operation func(*gorm.DB) error) error {
	if r.boundTx != nil {
		return operation(r.boundTx)
	}
	return r.db.Transaction(ctx, operation)
}

// Close releases the underlying database handle.
func (r *Repository) Close() error { return r.db.Close() }

func (r *Repository) rowRegistry() ([]Row, error) {
	models := r.rowModels()
	result := make([]Row, 0, len(models))
	tables := make(map[string]bool, len(models))
	for _, model := range models {
		row, ok := model.(Row)
		if !ok || reflect.ValueOf(model).Kind() != reflect.Pointer || reflect.ValueOf(model).IsNil() || row.TableName() == "" || tables[row.TableName()] {
			return nil, errors.New("invalid manager domain model registry")
		}
		tables[row.TableName()] = true
		result = append(result, row)
	}
	if !tables[managerMetaTable] {
		return nil, errors.New("manager domain metadata model is missing")
	}
	return result, nil
}

// New opens the shared database and initializes manager domain tables.
func New(dsn string, key *credential.Box) (*Repository, error) {
	db, err := store.OpenSharedMySQL(dsn)
	if err != nil {
		return nil, err
	}
	repository, err := newRepository(db, key)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return repository, nil
}

func newRepository(db database, key *credential.Box) (*Repository, error) {
	if db == nil {
		return nil, errors.New("manager repository database is required")
	}
	_, shared := db.(schemaLocker)
	repository := &Repository{key: key, db: db, committed: make(map[string]map[string]Row), shared: shared, metricCache: newMetricEncodingCache()}
	if err := repository.initializeSchema(); err != nil {
		return nil, err
	}
	return repository, nil
}
