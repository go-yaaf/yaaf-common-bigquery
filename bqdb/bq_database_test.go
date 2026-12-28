package bqdb

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/bigquery/storage/apiv1/storagepb"
	"github.com/go-yaaf/yaaf-common/entity"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type testFlowEntity struct {
	entity.BaseEntity
	TableName string  `json:"-"`
	DeviceID  string  `json:"device_id" bq:"device_id"`
	StartTime int64   `json:"start_time" bq:"start_time" castTo:"timestamp"`
	SrcIP     string  `json:"src_ip" bq:"src_ip"`
	DstPort   int     `json:"dst_port" bq:"dst_port"`
	Bytes     int64   `json:"bytes" bq:"bytes"`
	Alerted   bool    `json:"alerted" bq:"alerted"`
	Score     float64 `json:"score,omitempty" bq:"score,nullable"`
	Ignored   string  `json:"-"`
}

func (e *testFlowEntity) TABLE() string {
	if e.TableName != "" {
		return e.TableName
	}
	return "flow-data-1"
}

func (e *testFlowEntity) KEY() string { return e.TABLE() }

func newTestFlowFactory(table string) entity.EntityFactory {
	return func() entity.Entity {
		return &testFlowEntity{TableName: table}
	}
}

func TestNewBqDatabaseValidation(t *testing.T) {
	cases := []struct {
		name string
		uri  string
	}{
		{"missing prefix", "project:dataset"},
		{"empty trimmed", "bq://"},
		{"missing dataset", "bq://my-project:"},
		{"missing project", "bq://:my_dataset"},
		{"extra colon", "bq://proj:ds:extra"},
		{"project backtick injection", "bq://proj`evil:ds"},
		{"project space", "bq://my proj:ds"},
		{"dataset dash", "bq://proj:my-dataset"},
		{"dataset backtick injection", "bq://proj:ds`; DROP TABLE x; --"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, err := NewBqDatabase(tc.uri)
			if err == nil {
				_ = db.Close()
				t.Fatalf("expected error for URI %q, got nil", tc.uri)
			}
			// Also verify NewBqDatabaseContext handles nil context and rejects invalid URIs.
			//nolint:staticcheck // intentionally testing nil context fallback
			db, err = NewBqDatabaseContext(nil, tc.uri)
			if err == nil {
				_ = db.Close()
				t.Fatalf("expected error from NewBqDatabaseContext for URI %q, got nil", tc.uri)
			}
		})
	}
}

func TestDecodeAndFormatAppendError(t *testing.T) {
	if got := decodeAppendError(nil); got != "" {
		t.Fatalf("expected empty string for nil error, got %q", got)
	}
	if got := formatAppendError(nil); got != nil {
		t.Fatalf("expected nil for nil error, got %v", got)
	}

	plain := errors.New("plain error")
	if got := decodeAppendError(plain); got != "plain error" {
		t.Fatalf("unexpected plain error decoding: %q", got)
	}
	if !errors.Is(formatAppendError(plain), plain) {
		t.Fatalf("expected formatAppendError to preserve plain error identity")
	}

	baseSt := status.New(codes.InvalidArgument, "append failed")
	detailedSt, err := baseSt.WithDetails(
		&storagepb.RowError{Index: 3, Message: "bad timestamp"},
		&storagepb.StorageError{ErrorMessage: "schema mismatch", Entity: "tbl"},
		&errdetails.BadRequest{
			FieldViolations: []*errdetails.BadRequest_FieldViolation{
				{Field: "start_time", Description: "invalid format"},
			},
		},
	)
	if err != nil {
		t.Fatalf("WithDetails failed: %v", err)
	}

	stErr := detailedSt.Err()
	decoded := decodeAppendError(stErr)
	for _, want := range []string{"SWA error: append failed", "row 3: bad timestamp", "schema mismatch", "bad_request field=start_time: invalid format"} {
		if !strings.Contains(decoded, want) {
			t.Errorf("decoded error %q missing %q", decoded, want)
		}
	}

	wrapped := formatAppendError(stErr)
	if !errors.Is(wrapped, stErr) {
		t.Fatalf("expected wrapped error to satisfy errors.Is for original gRPC status error")
	}
	if !strings.Contains(wrapped.Error(), "row 3: bad timestamp") {
		t.Fatalf("expected wrapped error message to include decoded details, got %q", wrapped.Error())
	}
}

func TestIsRetryableAndTerminalAppendErrors(t *testing.T) {
	if isRetryableAppendError(nil) {
		t.Fatal("nil error should not be retryable")
	}
	if isRetryableAppendError(context.Canceled) {
		t.Fatal("context.Canceled should not be retryable")
	}
	if isRetryableAppendError(context.DeadlineExceeded) {
		t.Fatal("context.DeadlineExceeded should not be retryable")
	}

	nonRetryable := []codes.Code{
		codes.InvalidArgument,
		codes.PermissionDenied,
		codes.Unauthenticated,
		codes.NotFound,
		codes.FailedPrecondition,
		codes.AlreadyExists,
		codes.OutOfRange,
		codes.Unimplemented,
	}
	for _, code := range nonRetryable {
		if isRetryableAppendError(status.Error(code, "fatal")) {
			t.Errorf("code %v should not be retryable", code)
		}
	}

	for _, code := range []codes.Code{codes.Unavailable, codes.ResourceExhausted, codes.Internal, codes.Aborted} {
		if !isRetryableAppendError(status.Error(code, "transient")) {
			t.Errorf("code %v should be retryable", code)
		}
	}

	if !isRetryableAppendError(errors.New("network blip")) {
		t.Fatal("generic error should be retryable")
	}

	if !isTerminalStreamError(io.EOF) {
		t.Fatal("io.EOF should be terminal")
	}
	if !isTerminalStreamError(status.Error(codes.NotFound, "stream gone")) {
		t.Fatal("codes.NotFound should be terminal")
	}
	if isTerminalStreamError(status.Error(codes.Unavailable, "retry me")) {
		t.Fatal("codes.Unavailable should not be terminal")
	}
}

func TestCloneDatabaseAndCloseConcurrency(t *testing.T) {
	db := &BqDatabase{
		projectId:   "my-proj",
		dataSet:     "my_ds",
		tablePrefix: "my-proj.my_ds",
		streamCache: make(map[string]*tableStream),
	}

	cloned, err := db.CloneDatabase()
	if err != nil {
		t.Fatalf("CloneDatabase failed: %v", err)
	}
	c := cloned.(*BqDatabase)
	if c.projectId != db.projectId || c.dataSet != db.dataSet || c.tablePrefix != db.tablePrefix {
		t.Fatalf("clone missing fields: %+v", c)
	}
	if !c.sharedClients {
		t.Fatal("clone must set sharedClients=true")
	}
	if c.streamCache == nil {
		t.Fatal("clone must initialize streamCache")
	}

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cl, err := db.CloneDatabase()
			if err != nil {
				t.Errorf("CloneDatabase error: %v", err)
				return
			}
			_ = cl.Query(newTestFlowFactory("tbl"))
			_ = cl.AdvancedQuery(newTestFlowFactory("tbl"))
			if err := cl.Close(); err != nil {
				t.Errorf("clone Close error: %v", err)
			}
		}()
	}
	wg.Wait()

	if err := db.Close(); err != nil {
		t.Fatalf("db.Close failed: %v", err)
	}
}

func TestGroupEntitiesByTable(t *testing.T) {
	if groups, err := groupEntitiesByTable(nil); err != nil || groups != nil {
		t.Fatalf("expected nil, nil for empty input; got %v, %v", groups, err)
	}

	if _, err := groupEntitiesByTable([]entity.Entity{nil}); err == nil {
		t.Fatal("expected error for nil entity at index 0")
	}

	same := []entity.Entity{
		&testFlowEntity{TableName: "t1", DeviceID: "a"},
		&testFlowEntity{TableName: "t1", DeviceID: "b"},
	}
	groups, err := groupEntitiesByTable(same)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(groups) != 1 || groups[0].table != "t1" || len(groups[0].entities) != 2 {
		t.Fatalf("unexpected groups for same table: %+v", groups)
	}

	mixed := []entity.Entity{
		&testFlowEntity{TableName: "t1", DeviceID: "a"},
		&testFlowEntity{TableName: "t2", DeviceID: "b"},
		&testFlowEntity{TableName: "t1", DeviceID: "c"},
		&testFlowEntity{TableName: "t3", DeviceID: "d"},
	}
	groups, err = groupEntitiesByTable(mixed)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(groups) != 3 {
		t.Fatalf("expected 3 groups, got %d", len(groups))
	}
	if groups[0].table != "t1" || len(groups[0].entities) != 2 {
		t.Fatalf("unexpected group 0: %+v", groups[0])
	}
	if groups[1].table != "t2" || len(groups[1].entities) != 1 {
		t.Fatalf("unexpected group 1: %+v", groups[1])
	}
	if groups[2].table != "t3" || len(groups[2].entities) != 1 {
		t.Fatalf("unexpected group 2: %+v", groups[2])
	}
}

func TestReplaceTablePlaceholder(t *testing.T) {
	fqn := "`proj.ds.tbl`"
	if got := replaceTablePlaceholder("SELECT * FROM `{table_name}` WHERE x = 1", fqn); got != "SELECT * FROM `proj.ds.tbl` WHERE x = 1" {
		t.Fatalf("unexpected backtick replacement: %q", got)
	}
	if got := replaceTablePlaceholder("SELECT * FROM {table_name} WHERE x = 1", fqn); got != "SELECT * FROM `proj.ds.tbl` WHERE x = 1" {
		t.Fatalf("unexpected bare replacement: %q", got)
	}
	got := replaceTablePlaceholder("SELECT * FROM `{table_name}` a JOIN {table_name} b ON a.id = b.id", fqn)
	want := "SELECT * FROM `proj.ds.tbl` a JOIN `proj.ds.tbl` b ON a.id = b.id"
	if got != want {
		t.Fatalf("unexpected multi replacement:\ngot:  %q\nwant: %q", got, want)
	}
}

func TestBindQueryParameters(t *testing.T) {
	if params, err := bindQueryParameters(nil); err != nil || params != nil {
		t.Fatalf("expected (nil, nil) for nil args, got (%v, %v)", params, err)
	}
	if params, err := bindQueryParameters([]any{"tbl"}); err != nil || params != nil {
		t.Fatalf("expected (nil, nil) for table-only args, got (%v, %v)", params, err)
	}

	explicit := bigquery.QueryParameter{Name: "status", Value: "inactive"}
	params, err := bindQueryParameters([]any{"tbl", "10.0.0.1", entity.Timestamp(1234), explicit})
	if err != nil {
		t.Fatalf("bindQueryParameters failed: %v", err)
	}
	if len(params) != 3 {
		t.Fatalf("expected 3 params, got %d", len(params))
	}
	if params[0].Name != "param1" || params[0].Value != "10.0.0.1" {
		t.Errorf("unexpected param 0: %+v", params[0])
	}
	if params[1].Name != "param2" || params[1].Value != int64(1234) {
		t.Errorf("unexpected param 1: %+v", params[1])
	}
	if params[2] != explicit {
		t.Errorf("unexpected param 2: %+v, want %+v", params[2], explicit)
	}

	if _, err := bindQueryParameters([]any{"tbl", nil}); err == nil {
		t.Fatal("expected error for nil query parameter")
	}
	if _, err := bindQueryParameters([]any{"tbl", struct{}{}}); err == nil {
		t.Fatal("expected error for unsupported query parameter type")
	}
}

func TestExecuteMethodsValidationNoPanic(t *testing.T) {
	db := &BqDatabase{
		client:      &bigquery.Client{},
		projectId:   "proj",
		dataSet:     "ds",
		tablePrefix: "proj.ds",
		streamCache: make(map[string]*tableStream),
	}
	ctx := t.Context()

	if _, err := db.ExecuteSQL(ctx, "DELETE FROM {table_name}"); err == nil {
		t.Fatal("expected error for missing table arg in ExecuteSQL")
	}
	if _, err := db.ExecuteSQL(ctx, "DELETE FROM {table_name}", 123); err == nil {
		t.Fatal("expected error for non-string table arg in ExecuteSQL")
	}
	if _, err := db.ExecuteSQL(ctx, "DELETE FROM {table_name}", "tbl`; DROP TABLE x; --"); err == nil {
		t.Fatal("expected error for invalid table name in ExecuteSQL")
	}

	if _, err := db.ExecuteQuery(ctx, "", "SELECT * FROM {table_name}"); err == nil {
		t.Fatal("expected error for missing table arg in ExecuteQuery")
	}
	if _, err := db.ExecuteQuery(ctx, "", "SELECT * FROM {table_name}", "bad`tbl"); err == nil {
		t.Fatal("expected error for invalid table name in ExecuteQuery")
	}

	ddlCases := []map[string][]string{
		{},
		{"shardKey": {"bad`shard"}, "name": {"t"}, "sql": {"CREATE TABLE %s (x INT64)"}},
		{"shardKey": {"s1"}, "name": {"t"}, "sql": {"CREATE TABLE no_placeholder (x INT64)"}},
		{"shardKey": {"s1"}, "name": {"t", "mv"}, "sql": {"CREATE TABLE %s (x INT64)", "CREATE MV %s (x INT64)"}},
		{"shardKey": {"s1"}, "name": {"t"}, "sql": {"CREATE TABLE %s (x INT64)", "extra"}},
		{"shardKey": {"s1"}, "name": {"bad name"}, "sql": {"CREATE TABLE %s (x INT64)"}},
	}
	for i, ddl := range ddlCases {
		if err := db.ExecuteDDL(ctx, ddl); err == nil {
			t.Errorf("case %d: expected ExecuteDDL error for %v", i, ddl)
		}
	}
}

func TestUnsupportedMethodsReturnErrors(t *testing.T) {
	db := &BqDatabase{streamCache: make(map[string]*tableStream)}
	ctx := t.Context()
	f := newTestFlowFactory("t")
	e := f()

	if err := db.Ping(ctx, 1, 1); err != nil {
		t.Fatalf("Ping should be no-op, got %v", err)
	}
	if err := db.DropTable(ctx, "t"); err != nil {
		t.Fatalf("DropTable should be no-op, got %v", err)
	}
	if _, err := db.Get(ctx, f, "1"); err == nil {
		t.Error("expected Get error")
	}
	if _, err := db.List(ctx, f, []string{"1"}); err == nil {
		t.Error("expected List error")
	}
	if _, err := db.Exists(ctx, f, "1"); err == nil {
		t.Error("expected Exists error")
	}
	if _, err := db.Insert(ctx, e); err == nil {
		t.Error("expected Insert error")
	}
	if _, err := db.Update(ctx, e); err == nil {
		t.Error("expected Update error")
	}
	if _, err := db.Upsert(ctx, e); err == nil {
		t.Error("expected Upsert error")
	}
	if err := db.Delete(ctx, f, "1"); err == nil {
		t.Error("expected Delete error")
	}
	if _, err := db.BulkUpdate(ctx, []entity.Entity{e}); err == nil {
		t.Error("expected BulkUpdate error")
	}
	if _, err := db.BulkUpsert(ctx, []entity.Entity{e}); err == nil {
		t.Error("expected BulkUpsert error")
	}
	if _, err := db.BulkDelete(ctx, f, []string{"1"}); err == nil {
		t.Error("expected BulkDelete error")
	}
	if err := db.SetField(ctx, f, "1", "f", 1); err == nil {
		t.Error("expected SetField error")
	}
	if err := db.SetFields(ctx, f, "1", map[string]any{"f": 1}); err == nil {
		t.Error("expected SetFields error")
	}
	if _, err := db.BulkSetFields(ctx, f, "f", map[string]any{"1": 1}); err == nil {
		t.Error("expected BulkSetFields error")
	}
	if err := db.PurgeTable(ctx, "t"); err == nil {
		t.Error("expected PurgeTable error")
	}
	if n, err := db.BulkInsert(ctx, nil); err != nil || n != 0 {
		t.Errorf("empty BulkInsert expected (0, nil), got (%d, %v)", n, err)
	}
	if _, err := db.BulkInsert(ctx, []entity.Entity{e}); err == nil {
		t.Error("expected BulkInsert error on uninitialized client")
	}
}
