package bqdb

import (
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
)

func newTestQuery(table string) *bqDatabaseQuery {
	db := &BqDatabase{
		projectId:   "proj",
		dataSet:     "ds",
		tablePrefix: "proj.ds",
		streamCache: make(map[string]*tableStream),
	}
	return db.newQuery(newTestFlowFactory(table))
}

func TestBuildStatementParameterizedAndInjectionSafe(t *testing.T) {
	q := newTestQuery("flow-data-1")
	injection := "8.8.8.8' OR 1=1 --"
	q.Filter(database.F("src_ip").Eq(injection)).
		Filter(database.F("dst_port").In([]int{80, 443})).
		Filter(database.F("device_id").NotIn("dev-1", "dev-2")).
		Filter(database.F("alerted").IsTrue()).
		Range("start_time", entity.Timestamp(1000), entity.Timestamp(2000)).
		Sort("bytes-").
		Sort("src_ip+").
		Page(2).
		Limit(50)

	sql, params, err := q.buildStatement()
	if err != nil {
		t.Fatalf("buildStatement failed: %v", err)
	}
	if strings.Contains(sql, injection) {
		t.Fatalf("SQL injection payload was interpolated into query: %s", sql)
	}
	if !strings.Contains(sql, "`src_ip` = @p0") {
		t.Errorf("expected parameterized src_ip predicate, got %s", sql)
	}
	if !strings.Contains(sql, "`dst_port` IN (@p1, @p2)") {
		t.Errorf("expected parameterized IN predicate, got %s", sql)
	}
	if !strings.Contains(sql, "`device_id` NOT IN (@p3, @p4)") {
		t.Errorf("expected parameterized NOT IN predicate, got %s", sql)
	}
	if !strings.Contains(sql, "`alerted` = TRUE") {
		t.Errorf("expected boolean TRUE predicate, got %s", sql)
	}
	if !strings.Contains(sql, "`start_time` BETWEEN TIMESTAMP_MILLIS(@p5) AND TIMESTAMP_MILLIS(@p6)") {
		t.Errorf("expected parameterized timestamp BETWEEN predicate, got %s", sql)
	}
	if !strings.Contains(sql, "ORDER BY `src_ip` ASC, `bytes` DESC") {
		t.Errorf("expected ORDER BY clause, got %s", sql)
	}
	if !strings.Contains(sql, "LIMIT 50 OFFSET 50") {
		t.Errorf("expected LIMIT/OFFSET clause, got %s", sql)
	}
	if len(params) != 7 {
		t.Fatalf("expected 7 parameters, got %d: %+v", len(params), params)
	}
	if params[0].Value != injection {
		t.Errorf("param 0 mismatch: got %v", params[0].Value)
	}
	if params[5].Value != int64(1000) || params[6].Value != int64(2000) {
		t.Errorf("timestamp params mismatch: got %v, %v", params[5].Value, params[6].Value)
	}
}

func TestBuildFilterEdgeCases(t *testing.T) {
	t.Run("unknown field returns error", func(t *testing.T) {
		q := newTestQuery("flow-data-1")
		q.Filter(database.F("nonexistent").Eq("x"))
		if _, _, err := q.buildStatement(); err == nil {
			t.Fatal("expected error for unknown filter field")
		}
	})

	t.Run("unsupported operator returns error", func(t *testing.T) {
		q := newTestQuery("flow-data-1")
		q.Filter(database.F("bytes").WithFlag(1))
		if _, _, err := q.buildStatement(); err == nil {
			t.Fatal("expected error for unsupported operator")
		}
	})

	t.Run("invalid sort field returns error", func(t *testing.T) {
		q := newTestQuery("flow-data-1")
		q.Sort("bytes; DROP TABLE x")
		if _, _, err := q.buildStatement(); err == nil {
			t.Fatal("expected error for invalid sort field")
		}
	})

	t.Run("invalid table name returns error", func(t *testing.T) {
		q := newTestQuery("bad`table")
		if _, _, err := q.buildStatement(); err == nil {
			t.Fatal("expected error for invalid table name")
		}
	})

	t.Run("match any creates parenthesized OR group", func(t *testing.T) {
		q := newTestQuery("flow-data-1")
		q.MatchAny(
			database.F("src_ip").Eq("10.0.0.1"),
			database.F("dst_port").Gt(1024),
		)
		sql, params, err := q.buildStatement()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !strings.Contains(sql, "WHERE (`src_ip` = @p0 OR `dst_port` > @p1)") {
			t.Fatalf("unexpected OR SQL: %s", sql)
		}
		if len(params) != 2 {
			t.Fatalf("expected 2 params, got %d", len(params))
		}
	})

	t.Run("empty analytic query returns error instead of panic", func(t *testing.T) {
		q := newTestQuery("flow-data-1")
		if _, _, err := q.buildStatementAnalytic(); err == nil {
			t.Fatal("expected error for empty analytic query")
		}
	})

	t.Run("nil value in list filter returns error", func(t *testing.T) {
		q := newTestQuery("flow-data-1")
		q.Filter(database.F("src_ip").In("10.0.0.1", nil))
		if _, _, err := q.buildStatement(); err == nil {
			t.Fatal("expected error for nil list value")
		}
	})
}

func TestBuildStatementAnalytic(t *testing.T) {
	q := newTestQuery("flow-data-1")
	q.Sum("bytes").
		CountUnique("device_id").
		GroupBy("start_time", entity.TimePeriodCodes.HOUR)
	q.Filter(database.F("alerted").IsFalse())

	sql, params, err := q.buildStatementAnalytic()
	if err != nil {
		t.Fatalf("buildStatementAnalytic failed: %v", err)
	}
	if !strings.Contains(sql, "SUM(`bytes`) AS `bytes`") {
		t.Errorf("missing SUM clause in %s", sql)
	}
	if !strings.Contains(sql, "COUNT(DISTINCT `device_id`) AS `device_id`") {
		t.Errorf("missing COUNT(DISTINCT) clause in %s", sql)
	}
	if !strings.Contains(sql, "TIMESTAMP_TRUNC(`start_time`, HOUR) AS `start_time`") {
		t.Errorf("missing TIMESTAMP_TRUNC clause in %s", sql)
	}
	if !strings.Contains(sql, "WHERE `alerted` = FALSE") {
		t.Errorf("missing WHERE clause in %s", sql)
	}
	if !strings.Contains(sql, "GROUP BY `start_time`") {
		t.Errorf("missing GROUP BY clause in %s", sql)
	}
	if len(params) != 0 {
		t.Errorf("expected 0 params, got %d", len(params))
	}
}

func TestBuildCountStatement(t *testing.T) {
	q := newTestQuery("flow-data-1")
	q.Filter(database.F("dst_port").Eq(443))

	sql, params, err := q.buildCountStatement("", database.COUNT)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(sql, "SELECT COUNT(*) AS aggr FROM `proj.ds.flow-data-1` WHERE `dst_port` = @p0") {
		t.Fatalf("unexpected count SQL: %s", sql)
	}
	if len(params) != 1 || params[0].Value != int64(443) {
		t.Fatalf("unexpected params: %+v", params)
	}

	sql, _, err = q.buildCountStatement("bytes", database.SUM)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(sql, "SELECT CAST(SUM(`bytes`) AS FLOAT64) AS aggr") {
		t.Fatalf("unexpected sum SQL: %s", sql)
	}

	if _, _, err := q.buildCountStatement("bytes", database.AggFunc("DROP")); err == nil {
		t.Fatal("expected error for unsupported agg function")
	}
	if _, _, err := q.buildCountStatement("bad`col", database.SUM); err == nil {
		t.Fatal("expected error for invalid column name")
	}
}

func TestMapToStructAndConcurrency(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	type sampleRow struct {
		ID      int64     `json:"id"`
		Count   uint32    `json:"count,omitempty"`
		Name    string    `json:"name"`
		Score   float64   `json:"score"`
		Active  bool      `json:"active"`
		Created time.Time `json:"created"`
		Skipped string    `json:"-"`
		TSMs    int64     `json:"ts_ms"`
	}

	row := map[string]bigquery.Value{
		"id":      int64(42),
		"count":   int64(7),
		"name":    "sensor-1",
		"score":   float64(9.5),
		"active":  true,
		"created": now,
		"ts_ms":   now,
		"-":       "must-not-set",
	}

	var got sampleRow
	if err := mapToStruct(row, &got); err != nil {
		t.Fatalf("mapToStruct failed: %v", err)
	}
	want := sampleRow{
		ID:      42,
		Count:   7,
		Name:    "sensor-1",
		Score:   9.5,
		Active:  true,
		Created: now,
		TSMs:    now.UnixMilli(),
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}

	if err := mapToStruct(row, nil); err == nil {
		t.Error("expected error for nil output")
	}
	if err := mapToStruct(row, got); err == nil {
		t.Error("expected error for non-pointer output")
	}
	var nilPtr *sampleRow
	if err := mapToStruct(row, nilPtr); err == nil {
		t.Error("expected error for nil pointer output")
	}

	// Verify concurrent reads/caching under -race.
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var dst sampleRow
			if err := mapToStruct(row, &dst); err != nil {
				t.Errorf("concurrent mapToStruct failed: %v", err)
			}
		}()
	}
	wg.Wait()
}
