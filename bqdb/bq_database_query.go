package bqdb

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
	"google.golang.org/api/iterator"
)

var _ database.IAdvancedQuery = (*bqDatabaseQuery)(nil)

func iteratorDoneError() error {
	return iterator.Done
}

type countEntry struct {
	bqTag         string
	dbColumnAlias string
	isUnique      bool
}

type groupByEntry struct {
	bqTag         string
	dbColumnAlias string
	timePeriod    entity.TimePeriodCode
}

type structFieldMapping struct {
	index   int
	jsonTag string
}

var (
	timeType            = reflect.TypeOf(time.Time{})
	structFieldMapCache sync.Map // reflect.Type -> []structFieldMapping
)

// bqDatabaseQuery builds and executes queries against BigQuery.
type bqDatabaseQuery struct {
	client           *bigquery.Client
	lastSqlStatement string
	tablePrefix      string

	factory  entity.EntityFactory
	aggFuncs []string
	groupBys []groupByEntry
	counts   []countEntry
	buildErr error

	allFilters  [][]database.QueryFilter               // List of lists of AND filters
	anyFilters  [][]database.QueryFilter               // List of lists of OR filters
	ascOrders   []string                               // Fields for ASC order
	descOrders  []string                               // Fields for DESC order
	callbacks   []func(in entity.Entity) entity.Entity // Entity transformation callbacks
	page        int                                    // Page number (for pagination)
	limit       int                                    // Page size (for pagination)
	rangeField  string                                 // Field name for range filter (timestamp)
	rangeFrom   entity.Timestamp                       // Start timestamp for range filter
	rangeTo     entity.Timestamp                       // End timestamp for range filter
	bqFieldInfo analyticFieldsMap
}

// Apply adds a callback to apply on each result entity in the query.
func (s *bqDatabaseQuery) Apply(cb func(in entity.Entity) entity.Entity) database.IQuery {
	if cb != nil {
		s.callbacks = append(s.callbacks, cb)
	}
	return s
}

// Filter adds a single field filter.
func (s *bqDatabaseQuery) Filter(filter database.QueryFilter) database.IQuery {
	if filter.IsActive() {
		s.allFilters = append(s.allFilters, []database.QueryFilter{filter})
	}
	return s
}

// Range adds a time frame filter on a specific time field.
func (s *bqDatabaseQuery) Range(field string, from entity.Timestamp, to entity.Timestamp) database.IQuery {
	s.rangeField = field
	s.rangeFrom = from
	s.rangeTo = to
	return s
}

// MatchAll adds filters that must all be satisfied (AND).
func (s *bqDatabaseQuery) MatchAll(filters ...database.QueryFilter) database.IQuery {
	list := make([]database.QueryFilter, 0, len(filters))
	for _, filter := range filters {
		if filter.IsActive() {
			list = append(list, filter)
		}
	}
	if len(list) > 0 {
		s.allFilters = append(s.allFilters, list)
	}
	return s
}

// MatchAny adds filters where any can be satisfied (OR).
func (s *bqDatabaseQuery) MatchAny(filters ...database.QueryFilter) database.IQuery {
	list := make([]database.QueryFilter, 0, len(filters))
	for _, filter := range filters {
		if filter.IsActive() {
			list = append(list, filter)
		}
	}
	if len(list) > 0 {
		s.anyFilters = append(s.anyFilters, list)
	}
	return s
}

// Sort adds a sort order by field in the form "field_name" / "field_name+" (ASC)
// or "field_name-" (DESC).
func (s *bqDatabaseQuery) Sort(sort string) database.IQuery {
	if sort == "" {
		return s
	}
	if strings.HasSuffix(sort, "-") {
		s.descOrders = append(s.descOrders, sort[:len(sort)-1])
	} else if strings.HasSuffix(sort, "+") {
		s.ascOrders = append(s.ascOrders, sort[:len(sort)-1])
	} else {
		s.ascOrders = append(s.ascOrders, sort)
	}
	return s
}

// Page sets the page number for pagination.
func (s *bqDatabaseQuery) Page(page int) database.IQuery {
	s.page = page
	return s
}

// Limit sets the page size limit for pagination.
func (s *bqDatabaseQuery) Limit(limit int) database.IQuery {
	s.limit = limit
	return s
}

// List is not supported in BigQuery.
func (s *bqDatabaseQuery) List(ctx context.Context, entityIDs []string, keys ...string) ([]entity.Entity, error) {
	return nil, fmt.Errorf("list by IDs is not supported in BigQuery")
}

// Find executes the query based on the criteria, order, and pagination.
func (s *bqDatabaseQuery) Find(ctx context.Context, keys ...string) (out []entity.Entity, total int64, err error) {
	if s.client == nil {
		return nil, 0, fmt.Errorf("bigquery client is not initialized")
	}
	if s.factory == nil {
		return nil, 0, fmt.Errorf("entity factory is nil")
	}
	ctx = normalizeContext(ctx)

	queryString, params, err := s.buildStatement()
	if err != nil {
		return nil, 0, err
	}
	s.lastSqlStatement = queryString

	query := s.client.Query(queryString)
	query.Parameters = params
	it, err := query.Read(ctx)
	if err != nil {
		return nil, 0, fmt.Errorf("query execution failed: %w", err)
	}

	for {
		var row map[string]bigquery.Value
		err := it.Next(&row)
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, 0, fmt.Errorf("error reading query result: %w", err)
		}

		ent := s.factory()
		if err := mapToStruct(row, ent); err != nil {
			return nil, 0, fmt.Errorf("mapping row to entity: %w", err)
		}
		if transformed := s.processCallbacks(ent); transformed != nil {
			out = append(out, transformed)
		}
	}

	total, err = s.Count(ctx, keys...)
	s.lastSqlStatement = queryString
	return out, total, err
}

// Select is not implemented for BigQuery.
func (s *bqDatabaseQuery) Select(ctx context.Context, fields ...string) ([]entity.Json, error) {
	return nil, fmt.Errorf("select is not implemented for BigQuery")
}

// Count executes the query based on the criteria and returns the count of matching rows.
func (s *bqDatabaseQuery) Count(ctx context.Context, keys ...string) (int64, error) {
	if s.client == nil {
		return 0, fmt.Errorf("bigquery client is not initialized")
	}
	ctx = normalizeContext(ctx)

	queryString, params, err := s.buildCountStatement("", database.COUNT)
	if err != nil {
		return 0, err
	}
	s.lastSqlStatement = queryString

	query := s.client.Query(queryString)
	query.Parameters = params
	it, err := query.Read(ctx)
	if err != nil {
		return 0, fmt.Errorf("count query execution failed: %w", err)
	}

	var count int64
	for {
		var row []bigquery.Value
		err := it.Next(&row)
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return 0, fmt.Errorf("error reading count result: %w", err)
		}
		if len(row) > 0 && row[0] != nil {
			v, ok := row[0].(int64)
			if !ok {
				return 0, fmt.Errorf("unexpected count value type %T", row[0])
			}
			count = v
		}
	}

	return count, nil
}

// Aggregation executes an aggregation function (count, avg, sum, min, max) on the field.
func (s *bqDatabaseQuery) Aggregation(ctx context.Context, field string, function database.AggFunc, keys ...string) (float64, error) {
	if s.client == nil {
		return 0, fmt.Errorf("bigquery client is not initialized")
	}
	ctx = normalizeContext(ctx)

	queryString, params, err := s.buildCountStatement(field, function)
	if err != nil {
		return 0, err
	}
	s.lastSqlStatement = queryString

	query := s.client.Query(queryString)
	query.Parameters = params
	it, err := query.Read(ctx)
	if err != nil {
		return 0, fmt.Errorf("aggregation query execution failed: %w", err)
	}

	var result float64
	for {
		var row []bigquery.Value
		err := it.Next(&row)
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return 0, fmt.Errorf("error reading aggregation result: %w", err)
		}
		if len(row) > 0 {
			v, err := toFloat64Value(row[0])
			if err != nil {
				return 0, err
			}
			result = v
		}
	}

	return result, nil
}

// GroupAggregation performs a group-by aggregation on a specified field using the
// provided aggregation function (SUM, COUNT, AVG, MIN, MAX).
func (s *bqDatabaseQuery) GroupAggregation(ctx context.Context, field string, function database.AggFunc, keys ...string) (map[any]entity.Tuple[int64, float64], float64, error) {
	if s.client == nil {
		return nil, 0, fmt.Errorf("bigquery client is not initialized")
	}
	if s.buildErr != nil {
		return nil, 0, s.buildErr
	}
	sqlFunc, ok := resolveAggFunc(function)
	if !ok {
		return nil, 0, fmt.Errorf("function %s not supported", function)
	}

	groupField := field
	if len(keys) > 0 {
		groupField = keys[0]
	}
	if err := validateColumnName(groupField); err != nil {
		return nil, 0, fmt.Errorf("invalid group field: %w", err)
	}

	selectExpr := "*"
	if sqlFunc != "COUNT" {
		if err := validateColumnName(field); err != nil {
			return nil, 0, fmt.Errorf("invalid aggregation field: %w", err)
		}
		selectExpr = fmt.Sprintf("CAST(%s AS FLOAT64)", quoteIdent(field))
	}

	tableName, err := s.tableName()
	if err != nil {
		return nil, 0, err
	}

	pb := &paramBuilder{}
	where, err := s.buildCriteria(pb)
	if err != nil {
		return nil, 0, err
	}

	sql := fmt.Sprintf("SELECT %s(%s) AS value, %s AS groupField FROM %s", sqlFunc, selectExpr, quoteIdent(groupField), quoteIdent(tableName))
	if where != "" {
		sql += " " + where
	}
	sql += " GROUP BY groupField"
	s.lastSqlStatement = sql

	ctx = normalizeContext(ctx)
	query := s.client.Query(sql)
	query.Parameters = pb.params
	it, err := query.Read(ctx)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to execute query: %w", err)
	}

	result := make(map[any]entity.Tuple[int64, float64])
	var total float64
	for {
		var row map[string]bigquery.Value
		err := it.Next(&row)
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, 0, fmt.Errorf("error reading query result: %w", err)
		}

		aggValue, err := toFloat64Value(row["value"])
		if err != nil {
			return nil, 0, err
		}
		groupValue := row["groupField"]
		result[groupValue] = entity.Tuple[int64, float64]{Key: 1, Value: aggValue}
		total += aggValue
	}

	return result, total, nil
}

// GroupCount executes the query grouped by field and returns the count per group.
func (s *bqDatabaseQuery) GroupCount(ctx context.Context, field string, keys ...string) (map[any]int64, int64, error) {
	if s.client == nil {
		return nil, 0, fmt.Errorf("bigquery client is not initialized")
	}
	if s.buildErr != nil {
		return nil, 0, s.buildErr
	}
	if err := validateColumnName(field); err != nil {
		return nil, 0, fmt.Errorf("invalid group field: %w", err)
	}

	tableName, err := s.tableName()
	if err != nil {
		return nil, 0, err
	}

	pb := &paramBuilder{}
	where, err := s.buildCriteria(pb)
	if err != nil {
		return nil, 0, err
	}

	sql := fmt.Sprintf("SELECT COUNT(*) AS cnt, %s AS groupField FROM %s", quoteIdent(field), quoteIdent(tableName))
	if where != "" {
		sql += " " + where
	}
	sql += " GROUP BY groupField"
	s.lastSqlStatement = sql

	ctx = normalizeContext(ctx)
	query := s.client.Query(sql)
	query.Parameters = pb.params
	it, err := query.Read(ctx)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to execute query: %w", err)
	}

	result := make(map[any]int64)
	var total int64
	for {
		var row map[string]bigquery.Value
		err := it.Next(&row)
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, 0, fmt.Errorf("error reading query result: %w", err)
		}

		countValue, ok := row["cnt"].(int64)
		if !ok {
			return nil, 0, fmt.Errorf("unexpected value type %T for count result", row["cnt"])
		}
		result[row["groupField"]] = countValue
		total += countValue
	}

	return result, total, nil
}

// Histogram returns time series data points based on the time field.
// Supported intervals: Minute, Hour, Day, Week, Month.
func (s *bqDatabaseQuery) Histogram(ctx context.Context, field string, function database.AggFunc, timeField string, interval time.Duration, keys ...string) (map[entity.Timestamp]entity.Tuple[int64, float64], float64, error) {
	if s.client == nil {
		return nil, 0, fmt.Errorf("bigquery client is not initialized")
	}
	if s.buildErr != nil {
		return nil, 0, s.buildErr
	}
	sqlFunc, ok := resolveAggFunc(function)
	if !ok {
		return nil, 0, fmt.Errorf("function %s not supported", function)
	}
	if err := validateColumnName(timeField); err != nil {
		return nil, 0, fmt.Errorf("invalid time field: %w", err)
	}

	selectExpr := "*"
	if sqlFunc != "COUNT" {
		if err := validateColumnName(field); err != nil {
			return nil, 0, fmt.Errorf("invalid aggregation field: %w", err)
		}
		selectExpr = fmt.Sprintf("CAST(%s AS FLOAT64)", quoteIdent(field))
	}

	tableName, err := s.tableName()
	if err != nil {
		return nil, 0, err
	}

	pb := &paramBuilder{}
	where, err := s.buildCriteria(pb)
	if err != nil {
		return nil, 0, err
	}

	intervalFormat := s.calculateDatePart(interval)
	sql := fmt.Sprintf(
		"SELECT %s(%s) AS value, DATE_TRUNC(TIMESTAMP_MILLIS(%s), %s) AS timeGroup FROM %s",
		sqlFunc, selectExpr, quoteIdent(timeField), intervalFormat, quoteIdent(tableName),
	)
	if where != "" {
		sql += " " + where
	}
	sql += " GROUP BY timeGroup ORDER BY timeGroup"
	s.lastSqlStatement = sql

	ctx = normalizeContext(ctx)
	query := s.client.Query(sql)
	query.Parameters = pb.params
	it, err := query.Read(ctx)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to execute query: %w", err)
	}

	result := make(map[entity.Timestamp]entity.Tuple[int64, float64])
	var total float64
	for {
		var row map[string]bigquery.Value
		err := it.Next(&row)
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, 0, fmt.Errorf("error reading query result: %w", err)
		}

		timeGroup, ok := row["timeGroup"].(time.Time)
		if !ok {
			return nil, 0, fmt.Errorf("unexpected value type %T for time group", row["timeGroup"])
		}
		aggValue, err := toFloat64Value(row["value"])
		if err != nil {
			return nil, 0, err
		}
		ts := entity.Timestamp(timeGroup.UnixMilli())
		result[ts] = entity.Tuple[int64, float64]{Key: 1, Value: aggValue}
		total += aggValue
	}

	return result, total, nil
}

// Histogram2D returns two-dimensional time series data points based on the time field
// and an additional dimension. Supported functions: count, avg, sum, min, max.
func (s *bqDatabaseQuery) Histogram2D(ctx context.Context, field string, function database.AggFunc, dim string, timeField string, interval time.Duration, keys ...string) (map[entity.Timestamp]map[any]entity.Tuple[int64, float64], float64, error) {
	if s.client == nil {
		return nil, 0, fmt.Errorf("bigquery client is not initialized")
	}
	if s.buildErr != nil {
		return nil, 0, s.buildErr
	}
	sqlFunc, ok := resolveAggFunc(function)
	if !ok {
		return nil, 0, fmt.Errorf("function %s not supported", function)
	}
	if err := validateColumnName(dim); err != nil {
		return nil, 0, fmt.Errorf("invalid dimension field: %w", err)
	}
	if err := validateColumnName(timeField); err != nil {
		return nil, 0, fmt.Errorf("invalid time field: %w", err)
	}

	selectExpr := "*"
	if sqlFunc != "COUNT" {
		if err := validateColumnName(field); err != nil {
			return nil, 0, fmt.Errorf("invalid aggregation field: %w", err)
		}
		selectExpr = fmt.Sprintf("CAST(%s AS FLOAT64)", quoteIdent(field))
	}

	tableName, err := s.tableName()
	if err != nil {
		return nil, 0, err
	}

	pb := &paramBuilder{}
	where, err := s.buildCriteria(pb)
	if err != nil {
		return nil, 0, err
	}

	intervalFormat := s.calculateDatePart(interval)
	sql := fmt.Sprintf(
		"SELECT %s(%s) AS value, DATE_TRUNC(TIMESTAMP_MILLIS(%s), %s) AS timeGroup, %s AS dimension FROM %s",
		sqlFunc, selectExpr, quoteIdent(timeField), intervalFormat, quoteIdent(dim), quoteIdent(tableName),
	)
	if where != "" {
		sql += " " + where
	}
	sql += " GROUP BY timeGroup, dimension ORDER BY timeGroup"
	s.lastSqlStatement = sql

	ctx = normalizeContext(ctx)
	query := s.client.Query(sql)
	query.Parameters = pb.params
	it, err := query.Read(ctx)
	if err != nil {
		return nil, 0, fmt.Errorf("failed to execute query: %w", err)
	}

	result := make(map[entity.Timestamp]map[any]entity.Tuple[int64, float64])
	var total float64
	for {
		var row map[string]bigquery.Value
		err := it.Next(&row)
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, 0, fmt.Errorf("error reading query result: %w", err)
		}

		timeGroup, ok := row["timeGroup"].(time.Time)
		if !ok {
			return nil, 0, fmt.Errorf("unexpected value type %T for time group", row["timeGroup"])
		}
		aggValue, err := toFloat64Value(row["value"])
		if err != nil {
			return nil, 0, err
		}
		ts := entity.Timestamp(timeGroup.UnixMilli())
		inner, exists := result[ts]
		if !exists {
			inner = make(map[any]entity.Tuple[int64, float64])
			result[ts] = inner
		}
		inner[row["dimension"]] = entity.Tuple[int64, float64]{Key: 1, Value: aggValue}
		total += aggValue
	}

	return result, total, nil
}

// ToString returns the string representation of the last executed query.
func (s *bqDatabaseQuery) ToString() string {
	return s.lastSqlStatement
}

// FindSingle is not implemented in BigQuery.
func (s *bqDatabaseQuery) FindSingle(ctx context.Context, keys ...string) (entity.Entity, error) {
	return nil, fmt.Errorf("FindSingle is not implemented in BigQuery")
}

// GetMap is not implemented in BigQuery.
func (s *bqDatabaseQuery) GetMap(ctx context.Context, keys ...string) (map[string]entity.Entity, error) {
	return nil, fmt.Errorf("GetMap is not implemented in BigQuery")
}

// GetIDs is not implemented in BigQuery.
func (s *bqDatabaseQuery) GetIDs(ctx context.Context, keys ...string) ([]string, error) {
	return nil, fmt.Errorf("GetIDs is not implemented in BigQuery")
}

// Delete is not supported in BigQuery.
func (s *bqDatabaseQuery) Delete(ctx context.Context, keys ...string) (int64, error) {
	return 0, fmt.Errorf("delete operation is not supported in BigQuery")
}

// SetField is not supported in BigQuery.
func (s *bqDatabaseQuery) SetField(ctx context.Context, field string, value any, keys ...string) (int64, error) {
	return 0, fmt.Errorf("SetField operation is not supported in BigQuery")
}

// SetFields is not supported in BigQuery.
func (s *bqDatabaseQuery) SetFields(ctx context.Context, fields map[string]any, keys ...string) (int64, error) {
	return 0, fmt.Errorf("SetFields operation is not supported in BigQuery")
}

func getStructFieldMappings(typ reflect.Type) []structFieldMapping {
	if cached, ok := structFieldMapCache.Load(typ); ok {
		return cached.([]structFieldMapping)
	}

	mappings := make([]structFieldMapping, 0, typ.NumField())
	for i := 0; i < typ.NumField(); i++ {
		sf := typ.Field(i)
		jsonTag := parseTagName(sf.Tag.Get("json"))
		if jsonTag == "" {
			continue
		}
		mappings = append(mappings, structFieldMapping{
			index:   i,
			jsonTag: jsonTag,
		})
	}

	structFieldMapCache.Store(typ, mappings)
	return mappings
}

// mapToStruct populates a struct pointer from a BigQuery row map using cached JSON tag mappings.
func mapToStruct(m map[string]bigquery.Value, output any) error {
	if output == nil {
		return fmt.Errorf("output target is nil")
	}
	rv := reflect.ValueOf(output)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return fmt.Errorf("output target must be a non-nil pointer to struct, got %T", output)
	}
	val := rv.Elem()
	if val.Kind() != reflect.Struct {
		return fmt.Errorf("output target must point to a struct, got %s", val.Kind())
	}

	mappings := getStructFieldMappings(val.Type())
	for _, fm := range mappings {
		mapValue, exists := m[fm.jsonTag]
		if !exists || mapValue == nil {
			continue
		}
		field := val.Field(fm.index)
		if !field.CanSet() {
			continue
		}

		switch field.Kind() {
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			switch v := mapValue.(type) {
			case int64:
				field.SetInt(v)
			case int:
				field.SetInt(int64(v))
			case string:
				if iv, err := strconv.ParseInt(v, 10, 64); err == nil {
					field.SetInt(iv)
				}
			case time.Time:
				field.SetInt(v.UTC().UnixMilli())
			}

		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
			switch v := mapValue.(type) {
			case int64:
				if v >= 0 {
					field.SetUint(uint64(v))
				}
			case uint64:
				field.SetUint(v)
			case string:
				if uv, err := strconv.ParseUint(v, 10, 64); err == nil {
					field.SetUint(uv)
				}
			}

		case reflect.String:
			if v, ok := mapValue.(string); ok {
				field.SetString(v)
			}

		case reflect.Float32, reflect.Float64:
			switch v := mapValue.(type) {
			case float64:
				field.SetFloat(v)
			case float32:
				field.SetFloat(float64(v))
			case int64:
				field.SetFloat(float64(v))
			}

		case reflect.Bool:
			if v, ok := mapValue.(bool); ok {
				field.SetBool(v)
			}

		case reflect.Struct:
			if field.Type() == timeType {
				switch v := mapValue.(type) {
				case time.Time:
					field.Set(reflect.ValueOf(v))
				case string:
					if parsedTime, err := time.Parse(time.RFC3339, v); err == nil {
						field.Set(reflect.ValueOf(parsedTime))
					}
				case int64:
					field.Set(reflect.ValueOf(time.Unix(v, 0)))
				case float64:
					field.Set(reflect.ValueOf(time.Unix(int64(v), 0)))
				}
			}
		}
	}

	return nil
}
