package bqdb

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/bigquery/storage/apiv1/storagepb"
	"cloud.google.com/go/bigquery/storage/managedwriter"
	"cloud.google.com/go/bigquery/storage/managedwriter/adapt"
	"github.com/go-yaaf/yaaf-common/config"
	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	defaultBatchSize    = 5000
	defaultBatchTimeout = 30 * time.Second
	defaultSQLTimeout   = 2 * time.Minute
	minWaitTimeout      = 2 * time.Second
	maxWaitTimeout      = 30 * time.Second
)

var (
	_ database.IDatabase = (*BqDatabase)(nil)

	appendRetryBackoff = []time.Duration{
		100 * time.Millisecond,
		300 * time.Millisecond,
		800 * time.Millisecond,
		1500 * time.Millisecond,
	}
)

type tableStream struct {
	stream    *managedwriter.ManagedStream
	bqSchema  bigquery.Schema
	msgDesc   protoreflect.MessageDescriptor
	tableFQN  string // projects/{p}/datasets/{d}/tables/{t}
	createdAt time.Time
}

// BqDatabase implements database.IDatabase for Google BigQuery.
type BqDatabase struct {
	client *bigquery.Client
	projectId,
	dataSet string
	tablePrefix   string
	sharedClients bool

	// SWA client + per-table streams (lazy-init and cached).
	streamMu    sync.RWMutex
	mw          *managedwriter.Client
	streamCache map[string]*tableStream // key: tableName
}

// --- Storage Write API error decoding helpers ---

// decodeAppendError unwraps gRPC status details to extract row-level errors.
func decodeAppendError(err error) string {
	if err == nil {
		return ""
	}
	st, ok := status.FromError(err)
	if !ok {
		return err.Error()
	}
	var b strings.Builder
	fmt.Fprintf(&b, "SWA error: %s\n", st.Message())

	sample := 0
	const maxSample = 25 // keep output short but useful

	for _, d := range st.Details() {
		switch t := d.(type) {
		case *storagepb.RowError:
			if sample < maxSample {
				fmt.Fprintf(&b, "  row %d: %s (code=%v)\n", t.GetIndex(), t.GetMessage(), t.GetCode())
				sample++
			}
		case *storagepb.StorageError:
			fmt.Fprintf(&b, "  storage: %s (entity=%v, code=%v)\n", t.GetErrorMessage(), t.GetEntity(), t.GetCode())
		case *errdetails.BadRequest:
			for _, v := range t.GetFieldViolations() {
				if sample < maxSample {
					fmt.Fprintf(&b, "  bad_request field=%s: %s\n", v.GetField(), v.GetDescription())
					sample++
				}
			}
		default:
			fmt.Fprintf(&b, "  detail: %T\n", t)
		}
	}

	return strings.TrimRight(b.String(), "\n")
}

func formatAppendError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return fmt.Errorf("%s: %w", decodeAppendError(err), err)
	}
	return err
}

func isRetryableAppendError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	st, ok := status.FromError(err)
	if !ok {
		return true
	}
	switch st.Code() {
	case codes.InvalidArgument,
		codes.PermissionDenied,
		codes.Unauthenticated,
		codes.NotFound,
		codes.FailedPrecondition,
		codes.AlreadyExists,
		codes.OutOfRange,
		codes.Unimplemented:
		return false
	default:
		return true
	}
}

func isTerminalStreamError(err error) bool {
	if errors.Is(err, io.EOF) {
		return true
	}
	st, ok := status.FromError(err)
	return ok && st.Code() == codes.NotFound
}

// NewBqDatabase creates a new BigQuery database connection using a URI.
//
// The URI must follow the format: "bq://projectId:datasetName".
// It delegates to NewBqDatabaseContext with context.Background().
func NewBqDatabase(uri string) (*BqDatabase, error) {
	return NewBqDatabaseContext(context.Background(), uri)
}

// NewBqDatabaseContext creates a new BigQuery database connection using a URI
// and the supplied context for client initialization.
//
// The URI must follow the format: "bq://projectId:datasetName".
// Returns a BqDatabase instance implementing database.IDatabase or an error if
// the URI is invalid or client initialization fails.
func NewBqDatabaseContext(ctx context.Context, uri string) (*BqDatabase, error) {
	const schemaPrefix = "bq://"
	if !strings.HasPrefix(uri, schemaPrefix) {
		return nil, fmt.Errorf("invalid URI: must start with %q", schemaPrefix)
	}
	trimmed := strings.TrimPrefix(uri, schemaPrefix)
	projectID, dataset, ok := strings.Cut(trimmed, ":")
	if !ok || projectID == "" || dataset == "" || strings.Contains(dataset, ":") {
		return nil, fmt.Errorf("invalid URI format: expected bq://<project>:<dataset>")
	}
	if err := validateProjectID(projectID); err != nil {
		return nil, fmt.Errorf("invalid URI: %w", err)
	}
	if err := validateDatasetID(dataset); err != nil {
		return nil, fmt.Errorf("invalid URI: %w", err)
	}

	ctx = normalizeContext(ctx)

	bqClient, err := bigquery.NewClient(ctx, projectID)
	if err != nil {
		return nil, fmt.Errorf("bigquery.NewClient: %w", err)
	}

	mwClient, err := managedwriter.NewClient(ctx, projectID)
	if err != nil {
		_ = bqClient.Close()
		return nil, fmt.Errorf("managedwriter.NewClient: %w", err)
	}

	return &BqDatabase{
		client:      bqClient,
		projectId:   projectID,
		dataSet:     dataset,
		tablePrefix: fmt.Sprintf("%s.%s", projectID, dataset),
		mw:          mwClient,
		streamCache: make(map[string]*tableStream),
	}, nil
}

// Close releases all cached Storage Write API streams owned by this instance.
// For non-cloned instances it also closes the underlying managedwriter and BigQuery clients.
func (db *BqDatabase) Close() error {
	var errs []error

	db.streamMu.Lock()
	streams := make([]*managedwriter.ManagedStream, 0, len(db.streamCache))
	for _, ts := range db.streamCache {
		if ts != nil && ts.stream != nil {
			streams = append(streams, ts.stream)
		}
	}
	clear(db.streamCache)
	db.streamMu.Unlock()

	for _, s := range streams {
		if err := s.Close(); err != nil {
			errs = append(errs, err)
		}
	}

	if !db.sharedClients {
		if db.mw != nil {
			if err := db.mw.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if db.client != nil {
			if err := db.client.Close(); err != nil {
				errs = append(errs, err)
			}
		}
	}

	return errors.Join(errs...)
}

// Ping tests BigQuery connectivity (no-op for BigQuery).
func (db *BqDatabase) Ping(ctx context.Context, retries uint, intervalInSeconds uint) error {
	return nil
}

// CloneDatabase returns a lightweight copy sharing the underlying BigQuery and
// managedwriter clients with an independent stream cache. Closing a clone only
// closes streams created through that clone.
func (db *BqDatabase) CloneDatabase() (database.IDatabase, error) {
	prefix := db.tablePrefix
	if prefix == "" && db.projectId != "" && db.dataSet != "" {
		prefix = fmt.Sprintf("%s.%s", db.projectId, db.dataSet)
	}
	return &BqDatabase{
		client:        db.client,
		projectId:     db.projectId,
		dataSet:       db.dataSet,
		tablePrefix:   prefix,
		mw:            db.mw,
		sharedClients: true,
		streamCache:   make(map[string]*tableStream),
	}, nil
}

// CRUD Operations (unsupported in BigQuery) -----------------------------------

// Get fetches a single entity by ID (not supported in BigQuery).
func (db *BqDatabase) Get(ctx context.Context, factory entity.EntityFactory, entityID string, keys ...string) (entity.Entity, error) {
	return nil, fmt.Errorf("get operation is not supported in BigQuery")
}

// List fetches multiple entities by IDs (not supported in BigQuery).
func (db *BqDatabase) List(ctx context.Context, factory entity.EntityFactory, entityIDs []string, keys ...string) ([]entity.Entity, error) {
	return nil, fmt.Errorf("list operation is not supported in BigQuery")
}

// Exists checks if an entity exists by ID (not supported in BigQuery).
func (db *BqDatabase) Exists(ctx context.Context, factory entity.EntityFactory, entityID string, keys ...string) (bool, error) {
	return false, fmt.Errorf("exists operation is not supported in BigQuery")
}

// Insert inserts a new entity (not supported in BigQuery; use BulkInsert).
func (db *BqDatabase) Insert(ctx context.Context, ent entity.Entity) (entity.Entity, error) {
	return nil, fmt.Errorf("insert operation is not supported in BigQuery")
}

// Update updates an existing entity (not supported in BigQuery).
func (db *BqDatabase) Update(ctx context.Context, ent entity.Entity) (entity.Entity, error) {
	return nil, fmt.Errorf("update operation is not supported in BigQuery")
}

// Upsert inserts or updates an entity (not supported in BigQuery).
func (db *BqDatabase) Upsert(ctx context.Context, ent entity.Entity) (entity.Entity, error) {
	return nil, fmt.Errorf("upsert operation is not supported in BigQuery")
}

// Delete deletes an entity by ID (not supported in BigQuery; use ExecuteSQL).
func (db *BqDatabase) Delete(ctx context.Context, factory entity.EntityFactory, entityID string, keys ...string) error {
	return fmt.Errorf("delete operation is not supported in BigQuery")
}

// Bulk Operations -------------------------------------------------------------

type entityTableGroup struct {
	table    string
	entities []entity.Entity
}

// groupEntitiesByTable groups entities by TABLE() while preserving first-seen table order.
// When all entities target the same table it avoids allocating a map or copying slices.
func groupEntitiesByTable(entities []entity.Entity) ([]entityTableGroup, error) {
	if len(entities) == 0 {
		return nil, nil
	}
	if entities[0] == nil {
		return nil, fmt.Errorf("entity at index 0 is nil")
	}
	firstTable := entities[0].TABLE()
	allSame := true
	for i := 1; i < len(entities); i++ {
		if entities[i] == nil {
			return nil, fmt.Errorf("entity at index %d is nil", i)
		}
		if entities[i].TABLE() != firstTable {
			allSame = false
		}
	}
	if allSame {
		return []entityTableGroup{{table: firstTable, entities: entities}}, nil
	}

	idxByTable := make(map[string]int)
	groups := make([]entityTableGroup, 0, 2)
	for _, e := range entities {
		tbl := e.TABLE()
		idx, ok := idxByTable[tbl]
		if !ok {
			idx = len(groups)
			idxByTable[tbl] = idx
			groups = append(groups, entityTableGroup{table: tbl})
		}
		groups[idx].entities = append(groups[idx].entities, e)
	}
	return groups, nil
}

// BulkInsert inserts entities into BigQuery using the Storage Write API.
// Entities targeting different tables are automatically grouped per destination table.
func (db *BqDatabase) BulkInsert(ctx context.Context, entities []entity.Entity) (int64, error) {
	if len(entities) == 0 {
		return 0, nil
	}
	if db.client == nil || db.mw == nil {
		return 0, fmt.Errorf("bigquery database client is not initialized")
	}
	ctx = normalizeContext(ctx)

	groups, err := groupEntitiesByTable(entities)
	if err != nil {
		return 0, fmt.Errorf("bulk insert: %w", err)
	}

	cfg := config.Get()
	batchSize := cfg.BigQueryBatchSize()
	if batchSize <= 0 {
		batchSize = defaultBatchSize
	}
	timeout := time.Duration(cfg.BigQueryBatchTimeoutSec()) * time.Second
	if timeout <= 0 {
		timeout = defaultBatchTimeout
	}

	var totalInserted int64
	for _, g := range groups {
		for start := 0; start < len(g.entities); start += batchSize {
			if err := ctx.Err(); err != nil {
				return totalInserted, err
			}
			end := min(start+batchSize, len(g.entities))
			batch := g.entities[start:end]

			batchCtx, cancel := context.WithTimeout(ctx, timeout)
			n, err := db.bulkInsertInternal(batchCtx, g.table, batch)
			cancel()

			if err != nil {
				return totalInserted, formatAppendError(err)
			}
			totalInserted += int64(n)
		}
	}

	return totalInserted, nil
}

func (db *BqDatabase) bulkInsertInternal(ctx context.Context, table string, batch []entity.Entity) (int, error) {
	if len(batch) == 0 {
		return 0, nil
	}

	ts, err := db.getOrInitStream(ctx, table)
	if err != nil {
		return 0, err
	}

	// Single-pass reflection -> dynamicpb -> protobuf wire encoding.
	encoded := make([][]byte, len(batch))
	for i, e := range batch {
		m, err := entityToProto(ts.msgDesc, e)
		if err != nil {
			return 0, fmt.Errorf("entityToProto: %w", err)
		}
		b, err := proto.Marshal(m)
		if err != nil {
			return 0, fmt.Errorf("proto.Marshal: %w", err)
		}
		encoded[i] = b
	}

	buildWaitCtx := func() (context.Context, context.CancelFunc) {
		waitDur := maxWaitTimeout
		if dl, ok := ctx.Deadline(); ok {
			waitDur = max(min(time.Until(dl)+2*time.Second, maxWaitTimeout), minWaitTimeout)
		}
		return context.WithTimeout(context.WithoutCancel(ctx), waitDur)
	}

	var lastErr error
	for attempt := 0; attempt <= len(appendRetryBackoff); attempt++ {
		res, err := ts.stream.AppendRows(ctx, encoded)
		if err == nil {
			waitCtx, cancel := buildWaitCtx()
			_, gerr := res.GetResult(waitCtx)
			cancel()
			if gerr == nil {
				return len(encoded), nil
			}
			err = gerr
		}

		lastErr = err
		if isTerminalStreamError(err) {
			db.evictStream(table, ts)
		}
		if !isRetryableAppendError(err) || ctx.Err() != nil {
			break
		}
		if attempt < len(appendRetryBackoff) {
			timer := time.NewTimer(appendRetryBackoff[attempt])
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return 0, fmt.Errorf("AppendRows/GetResult canceled: %w", ctx.Err())
			}
		}
	}

	return 0, fmt.Errorf("AppendRows/GetResult failed: %w", lastErr)
}

func (db *BqDatabase) evictStream(tableName string, target *tableStream) {
	db.streamMu.Lock()
	cur, ok := db.streamCache[tableName]
	if ok && cur == target {
		delete(db.streamCache, tableName)
		db.streamMu.Unlock()
		if cur.stream != nil {
			_ = cur.stream.Close()
		}
		return
	}
	db.streamMu.Unlock()
}

// BulkUpdate updates multiple entities (not supported in BigQuery).
func (db *BqDatabase) BulkUpdate(ctx context.Context, entities []entity.Entity) (int64, error) {
	return 0, fmt.Errorf("bulk update operation is not supported in BigQuery")
}

// BulkUpsert upserts multiple entities (not supported in BigQuery).
func (db *BqDatabase) BulkUpsert(ctx context.Context, entities []entity.Entity) (int64, error) {
	return 0, fmt.Errorf("bulk upsert operation is not supported in BigQuery")
}

// BulkDelete deletes multiple entities by ID (not supported in BigQuery).
func (db *BqDatabase) BulkDelete(ctx context.Context, factory entity.EntityFactory, entityIDs []string, keys ...string) (int64, error) {
	return 0, fmt.Errorf("bulk delete operation is not supported in BigQuery")
}

// SetField updates a single entity field (not supported in BigQuery).
func (db *BqDatabase) SetField(ctx context.Context, factory entity.EntityFactory, entityID string, field string, value any, keys ...string) error {
	return fmt.Errorf("set field operation is not supported in BigQuery")
}

// SetFields updates multiple entity fields (not supported in BigQuery).
func (db *BqDatabase) SetFields(ctx context.Context, factory entity.EntityFactory, entityID string, fields map[string]any, keys ...string) error {
	return fmt.Errorf("set fields operation is not supported in BigQuery")
}

// BulkSetFields updates a field across multiple entities (not supported in BigQuery).
func (db *BqDatabase) BulkSetFields(ctx context.Context, factory entity.EntityFactory, field string, values map[string]any, keys ...string) (int64, error) {
	return 0, fmt.Errorf("bulk set fields operation is not supported in BigQuery")
}

// DropTable is a no-op for BigQuery.
func (db *BqDatabase) DropTable(ctx context.Context, table string) error {
	return nil
}

// Query Operations ------------------------------------------------------------

func (db *BqDatabase) newQuery(factory entity.EntityFactory) *bqDatabaseQuery {
	prefix := db.tablePrefix
	if prefix == "" && db.projectId != "" && db.dataSet != "" {
		prefix = fmt.Sprintf("%s.%s", db.projectId, db.dataSet)
	}
	var fieldInfo analyticFieldsMap
	if factory != nil {
		fieldInfo = buildAnalyticFieldsMap(factory())
	} else {
		fieldInfo = make(analyticFieldsMap)
	}
	return &bqDatabaseQuery{
		client:      db.client,
		factory:     factory,
		tablePrefix: prefix,
		bqFieldInfo: fieldInfo,
	}
}

// Query returns a database.IQuery builder for the given entity factory.
func (db *BqDatabase) Query(factory entity.EntityFactory) database.IQuery {
	return db.newQuery(factory)
}

// AdvancedQuery returns a database.IAdvancedQuery builder for analytic queries.
func (db *BqDatabase) AdvancedQuery(factory entity.EntityFactory) database.IAdvancedQuery {
	return db.newQuery(factory)
}

// DDL Operations --------------------------------------------------------------

// PurgeTable is not supported in BigQuery.
func (db *BqDatabase) PurgeTable(ctx context.Context, table string) error {
	return fmt.Errorf("purge table is not supported in BigQuery")
}

// ExecuteDDL creates one flow data table and its materialized views for a given shard.
// It expects ddl to contain:
//   - "shardKey": exactly one element (the stream/shard id)
//   - "name": base object names; name[0] is the flow table base name, name[i>0] are MV base names
//   - "sql": DDL templates aligned 1:1 with "name". sql[0] must contain exactly one %s for the table FQN;
//     each MV sql[i>0] must contain exactly two %s: first for the MV FQN, second for the base table FQN.
//
// Physical object names are formed as "<base>-<shardKey>" and FQNs as `project.dataset.object`.
func (db *BqDatabase) ExecuteDDL(ctx context.Context, ddl map[string][]string) error {
	if db.client == nil {
		return fmt.Errorf("bigquery client is not initialized")
	}

	shardVals := ddl["shardKey"]
	if len(shardVals) != 1 || shardVals[0] == "" {
		return fmt.Errorf(`ExecuteDDL: "shardKey" must contain exactly one non-empty value`)
	}
	shardKey := shardVals[0]
	if err := validateTableName(shardKey); err != nil {
		return fmt.Errorf("ExecuteDDL: invalid shardKey: %w", err)
	}

	names := ddl["name"]
	if len(names) == 0 {
		return fmt.Errorf(`ExecuteDDL: "name" must be present and non-empty`)
	}
	sqls := ddl["sql"]
	if len(sqls) == 0 {
		return fmt.Errorf(`ExecuteDDL: "sql" must be present and non-empty`)
	}
	if len(names) != len(sqls) {
		return fmt.Errorf(`ExecuteDDL: len("name") (%d) != len("sql") (%d)`, len(names), len(sqls))
	}

	physNames := make([]string, len(names))
	for i, base := range names {
		if err := validateTableName(base); err != nil {
			return fmt.Errorf("ExecuteDDL: invalid object name[%d]: %w", i, err)
		}
		phys := fmt.Sprintf("%s-%s", base, shardKey)
		if err := validateTableName(phys); err != nil {
			return fmt.Errorf("ExecuteDDL: invalid physical name %q: %w", phys, err)
		}
		physNames[i] = phys
	}

	if count := strings.Count(sqls[0], "%s"); count != 1 {
		return fmt.Errorf("ExecuteDDL: table sql template must contain exactly 1 %%s placeholder, got %d", count)
	}
	for i := 1; i < len(sqls); i++ {
		if count := strings.Count(sqls[i], "%s"); count != 2 {
			return fmt.Errorf("ExecuteDDL: materialized view sql template[%d] must contain exactly 2 %%s placeholders, got %d", i, count)
		}
	}

	quoteFQN := func(obj string) string {
		return quoteIdent(fmt.Sprintf("%s.%s.%s", db.projectId, db.dataSet, obj))
	}

	runDDL := func(c context.Context, stmt string) error {
		q := db.client.Query(stmt)
		job, err := q.Run(c)
		if err != nil {
			return err
		}
		st, err := job.Wait(c)
		if err != nil {
			return err
		}
		return st.Err()
	}

	ctx = normalizeContext(ctx)
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		ctx, cancel = context.WithTimeout(ctx, defaultSQLTimeout)
		defer cancel()
	}

	tableFQN := quoteFQN(physNames[0])
	stmt := fmt.Sprintf(sqls[0], tableFQN)
	if err := withBackoff(ctx, 3, 500*time.Millisecond, func(c context.Context) error {
		return runDDL(c, stmt)
	}); err != nil {
		return fmt.Errorf("ExecuteDDL: creating table %s failed: %w", tableFQN, err)
	}

	for i := 1; i < len(physNames); i++ {
		mvFQN := quoteFQN(physNames[i])
		mvStmt := fmt.Sprintf(sqls[i], mvFQN, tableFQN)
		if err := withBackoff(ctx, 3, 500*time.Millisecond, func(c context.Context) error {
			return runDDL(c, mvStmt)
		}); err != nil {
			return fmt.Errorf("ExecuteDDL: creating MV %s failed: %w", mvFQN, err)
		}
	}
	return nil
}

// replaceTablePlaceholder replaces all occurrences of `{table_name}` and {table_name}
// with the quoted fully qualified table name.
func replaceTablePlaceholder(sql, quotedFQN string) string {
	sql = strings.ReplaceAll(sql, "`{table_name}`", quotedFQN)
	return strings.ReplaceAll(sql, "{table_name}", quotedFQN)
}

func bindQueryParameters(args []any) ([]bigquery.QueryParameter, error) {
	if len(args) <= 1 {
		return nil, nil
	}
	params := make([]bigquery.QueryParameter, 0, len(args)-1)
	for i := 1; i < len(args); i++ {
		if qp, ok := args[i].(bigquery.QueryParameter); ok {
			params = append(params, qp)
			continue
		}
		norm, err := normalizeQueryParamValue(args[i])
		if err != nil {
			return nil, fmt.Errorf("invalid parameter %d: %w", i, err)
		}
		params = append(params, bigquery.QueryParameter{
			Name:  fmt.Sprintf("param%d", i),
			Value: norm,
		})
	}
	return params, nil
}

func (db *BqDatabase) resolveSQLTable(args []any) (string, error) {
	if len(args) == 0 {
		return "", fmt.Errorf("missing required table name argument")
	}
	tbl, ok := args[0].(string)
	if !ok {
		return "", fmt.Errorf("table name argument must be a string, got %T", args[0])
	}
	if err := validateTableName(tbl); err != nil {
		return "", err
	}
	return quoteIdent(fmt.Sprintf("%s.%s.%s", db.projectId, db.dataSet, tbl)), nil
}

// ExecuteSQL executes a DML SQL statement on BigQuery and returns the number of affected rows.
// The first element of args must be the target table name, which replaces all occurrences of
// `{table_name}` with the quoted fully qualified table name `project.dataset.table`.
// Additional args are bound as query parameters (@param1, @param2, ...), or passed through
// directly when already of type bigquery.QueryParameter.
func (db *BqDatabase) ExecuteSQL(ctx context.Context, sql string, args ...any) (int64, error) {
	if db.client == nil {
		return 0, fmt.Errorf("bigquery client is not initialized")
	}
	tableFQN, err := db.resolveSQLTable(args)
	if err != nil {
		return 0, fmt.Errorf("ExecuteSQL: %w", err)
	}
	params, err := bindQueryParameters(args)
	if err != nil {
		return 0, fmt.Errorf("ExecuteSQL: %w", err)
	}

	sql = replaceTablePlaceholder(sql, tableFQN)

	ctx = normalizeContext(ctx)
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		ctx, cancel = context.WithTimeout(ctx, defaultSQLTimeout)
		defer cancel()
	}

	query := db.client.Query(sql)
	query.Parameters = params
	job, err := query.Run(ctx)
	if err != nil {
		return 0, fmt.Errorf("failed to run query: %w", err)
	}

	jobStatus, err := job.Wait(ctx)
	if err != nil {
		return 0, fmt.Errorf("query execution failed: %w", err)
	}
	if err := jobStatus.Err(); err != nil {
		return 0, fmt.Errorf("query execution completed with error: %w", err)
	}

	stats := jobStatus.Statistics
	if stats == nil {
		jobStatus, err = job.Status(ctx)
		if err != nil {
			return 0, fmt.Errorf("failed to retrieve job status: %w", err)
		}
		stats = jobStatus.Statistics
	}
	if stats == nil {
		return 0, fmt.Errorf("job status did not include statistics")
	}

	queryStats, ok := stats.Details.(*bigquery.QueryStatistics)
	if !ok || queryStats == nil {
		return 0, fmt.Errorf("unexpected job statistics type, failed to extract affected rows")
	}
	return queryStats.NumDMLAffectedRows, nil
}

// ExecuteQuery executes a native SQL query on BigQuery and returns the results as entity.Json rows.
// The first element of args must be the target table name, replacing all occurrences of `{table_name}`.
// Additional args are bound as query parameters (@param1, @param2, ...), or passed through
// directly when already of type bigquery.QueryParameter.
func (db *BqDatabase) ExecuteQuery(ctx context.Context, source, sql string, args ...any) (results []entity.Json, err error) {
	if db.client == nil {
		return nil, fmt.Errorf("bigquery client is not initialized")
	}
	tableFQN, err := db.resolveSQLTable(args)
	if err != nil {
		return nil, fmt.Errorf("ExecuteQuery: %w", err)
	}
	params, err := bindQueryParameters(args)
	if err != nil {
		return nil, fmt.Errorf("ExecuteQuery: %w", err)
	}

	sql = replaceTablePlaceholder(sql, tableFQN)

	ctx = normalizeContext(ctx)
	query := db.client.Query(sql)
	query.Parameters = params

	it, err := query.Read(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to execute query: %w", err)
	}

	for {
		var row map[string]bigquery.Value
		err := it.Next(&row)
		if errors.Is(err, iteratorDoneError()) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("error reading query result: %w", err)
		}

		converted := make(entity.Json, len(row))
		for k, v := range row {
			converted[k] = v
		}
		results = append(results, converted)
	}

	return results, nil
}

func (db *BqDatabase) getOrInitStream(ctx context.Context, tableName string) (*tableStream, error) {
	if err := validateTableName(tableName); err != nil {
		return nil, err
	}
	if db.client == nil || db.mw == nil {
		return nil, fmt.Errorf("bigquery database client is not initialized")
	}

	db.streamMu.RLock()
	if ts, ok := db.streamCache[tableName]; ok {
		db.streamMu.RUnlock()
		return ts, nil
	}
	db.streamMu.RUnlock()

	tbl := db.client.Dataset(db.dataSet).Table(tableName)
	md, err := tbl.Metadata(ctx)
	if err != nil {
		return nil, fmt.Errorf("table metadata for %s: %w", tableName, err)
	}

	storageSchema, err := adapt.BQSchemaToStorageTableSchema(md.Schema)
	if err != nil {
		return nil, fmt.Errorf("BQSchemaToStorageTableSchema: %w", err)
	}

	scope := protoIdentSafe(fmt.Sprintf("%s_%s_%s", db.projectId, db.dataSet, tableName))
	desc, err := adapt.StorageSchemaToProto3Descriptor(storageSchema, scope)
	if err != nil {
		return nil, fmt.Errorf("StorageSchemaToProto3Descriptor: %w", err)
	}
	msgDesc, ok := desc.(protoreflect.MessageDescriptor)
	if !ok {
		return nil, fmt.Errorf("schema descriptor for %s is not a message", tableName)
	}
	descriptorProto, err := adapt.NormalizeDescriptor(msgDesc)
	if err != nil {
		return nil, fmt.Errorf("NormalizeDescriptor: %w", err)
	}

	// Create the stream with a long-lived context, not the per-batch context,
	// so the cached stream is not canceled after the first batch completes.
	dest := fmt.Sprintf("projects/%s/datasets/%s/tables/%s", db.projectId, db.dataSet, tableName)
	stream, err := db.mw.NewManagedStream(
		context.Background(),
		managedwriter.WithDestinationTable(dest),
		managedwriter.WithSchemaDescriptor(descriptorProto),
	)
	if err != nil {
		return nil, fmt.Errorf("NewManagedStream(%s): %w", dest, err)
	}

	ts := &tableStream{
		stream:    stream,
		bqSchema:  md.Schema,
		msgDesc:   msgDesc,
		tableFQN:  dest,
		createdAt: time.Now(),
	}

	db.streamMu.Lock()
	if db.streamCache == nil {
		db.streamCache = make(map[string]*tableStream)
	}
	if cur := db.streamCache[tableName]; cur == nil {
		db.streamCache[tableName] = ts
	} else {
		_ = stream.Close()
		ts = cur
	}
	db.streamMu.Unlock()

	return ts, nil
}
