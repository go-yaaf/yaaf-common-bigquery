package bqdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var aggFunctions = map[database.AggFunc]string{
	database.COUNT: "COUNT",
	database.SUM:   "SUM",
	database.AVG:   "AVG",
	database.MIN:   "MIN",
	database.MAX:   "MAX",
}

// analyticFieldMapEntry holds reflected metadata for a single BigQuery-mapped struct field.
type analyticFieldMapEntry struct {
	goType  reflect.Kind
	dbType  string
	jsonTag string
}

// analyticFieldsMap maps BigQuery tag names to their reflected field metadata.
type analyticFieldsMap map[string]analyticFieldMapEntry

type protoStructField struct {
	index   int
	colName string
	castTo  string
}

var (
	analyticFieldsCache    sync.Map // reflect.Type -> analyticFieldsMap
	protoStructFieldsCache sync.Map // reflect.Type -> []protoStructField
)

func normalizeContext(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return ctx
}

// parseTagName returns the name portion of a struct tag (stripping ",options"),
// or "" if the tag is empty or "-".
func parseTagName(tag string) string {
	tag = strings.TrimSpace(tag)
	if tag == "" {
		return ""
	}
	if name, _, ok := strings.Cut(tag, ","); ok {
		tag = strings.TrimSpace(name)
	}
	if tag == "-" {
		return ""
	}
	return tag
}

func validateProjectID(s string) error {
	if s == "" || len(s) > 256 {
		return fmt.Errorf("invalid project ID %q", s)
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := (c >= 'A' && c <= 'Z') ||
			(c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') ||
			c == '.' || c == '_' || c == ':' || c == '-'
		if !ok {
			return fmt.Errorf("invalid project ID %q: contains disallowed character %q", s, c)
		}
	}
	return nil
}

func validateDatasetID(s string) error {
	if s == "" || len(s) > 1024 {
		return fmt.Errorf("invalid dataset ID %q", s)
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := (c >= 'A' && c <= 'Z') ||
			(c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') ||
			c == '_'
		if !ok {
			return fmt.Errorf("invalid dataset ID %q: contains disallowed character %q", s, c)
		}
	}
	return nil
}

func validateTableName(s string) error {
	if s == "" || len(s) > 1024 {
		return fmt.Errorf("invalid table name %q", s)
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		ok := (c >= 'A' && c <= 'Z') ||
			(c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') ||
			c == '_' || c == '-'
		if !ok {
			return fmt.Errorf("invalid table name %q: contains disallowed character %q", s, c)
		}
	}
	return nil
}

func validateColumnName(s string) error {
	if s == "" || len(s) > 300 {
		return fmt.Errorf("invalid column name %q", s)
	}
	c0 := s[0]
	if !((c0 >= 'A' && c0 <= 'Z') || (c0 >= 'a' && c0 <= 'z') || c0 == '_') {
		return fmt.Errorf("invalid column name %q: must start with letter or underscore", s)
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		ok := (c >= 'A' && c <= 'Z') ||
			(c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') ||
			c == '_'
		if !ok {
			return fmt.Errorf("invalid column name %q: contains disallowed character %q", s, c)
		}
	}
	return nil
}

func quoteIdent(s string) string {
	return "`" + s + "`"
}

type paramBuilder struct {
	params []bigquery.QueryParameter
}

func (p *paramBuilder) add(val any) (string, error) {
	norm, err := normalizeQueryParamValue(val)
	if err != nil {
		return "", err
	}
	name := fmt.Sprintf("p%d", len(p.params))
	p.params = append(p.params, bigquery.QueryParameter{
		Name:  name,
		Value: norm,
	})
	return "@" + name, nil
}

// normalizeQueryParamValue converts Go values (including named scalar types like
// entity.Timestamp and pointers) into primitive types supported by BigQuery query parameters.
func normalizeQueryParamValue(val any) (any, error) {
	if val == nil {
		return nil, fmt.Errorf("query parameter value cannot be nil")
	}

	rv := reflect.ValueOf(val)
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil, fmt.Errorf("query parameter value cannot be a nil pointer")
		}
		rv = rv.Elem()
	}

	iface := rv.Interface()
	switch x := iface.(type) {
	case time.Time:
		return x, nil
	case []byte:
		return x, nil
	}

	switch rv.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return rv.Int(), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		u := rv.Uint()
		if u > math.MaxInt64 {
			return nil, fmt.Errorf("unsigned integer parameter %d overflows int64", u)
		}
		return int64(u), nil
	case reflect.Float32, reflect.Float64:
		return rv.Float(), nil
	case reflect.String:
		return rv.String(), nil
	case reflect.Bool:
		return rv.Bool(), nil
	default:
		return nil, fmt.Errorf("unsupported query parameter type %T", val)
	}
}

func (s *bqDatabaseQuery) tableName() (string, error) {
	if s.factory == nil {
		return "", fmt.Errorf("entity factory is nil")
	}
	ent := s.factory()
	if ent == nil {
		return "", fmt.Errorf("entity factory returned nil")
	}
	tbl := ent.TABLE()
	if err := validateTableName(tbl); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s.%s", s.tablePrefix, tbl), nil
}

// buildStatement builds the SQL SELECT statement and parameters based on filters, sorting, and pagination.
func (s *bqDatabaseQuery) buildStatement() (string, []bigquery.QueryParameter, error) {
	if s.buildErr != nil {
		return "", nil, s.buildErr
	}
	tblName, err := s.tableName()
	if err != nil {
		return "", nil, err
	}

	pb := &paramBuilder{}
	where, err := s.buildCriteria(pb)
	if err != nil {
		return "", nil, err
	}
	order, err := s.buildOrder()
	if err != nil {
		return "", nil, err
	}
	limit := s.buildLimit()

	var b strings.Builder
	b.WriteString("SELECT * FROM ")
	b.WriteString(quoteIdent(tblName))
	if where != "" {
		b.WriteByte(' ')
		b.WriteString(where)
	}
	if order != "" {
		b.WriteByte(' ')
		b.WriteString(order)
	}
	if limit != "" {
		b.WriteByte(' ')
		b.WriteString(limit)
	}
	return b.String(), pb.params, nil
}

// buildStatementAnalytic builds the SQL query string and parameters for an analytic query.
func (s *bqDatabaseQuery) buildStatementAnalytic() (string, []bigquery.QueryParameter, error) {
	if s.buildErr != nil {
		return "", nil, s.buildErr
	}
	tblName, err := s.tableName()
	if err != nil {
		return "", nil, err
	}

	pb := &paramBuilder{}
	where, err := s.buildCriteria(pb)
	if err != nil {
		return "", nil, err
	}
	order, err := s.buildOrder()
	if err != nil {
		return "", nil, err
	}
	limit := s.buildLimit()

	countParts, err := s.buildCountPart()
	if err != nil {
		return "", nil, err
	}

	selectParts := make([]string, 0, len(s.aggFuncs)+len(countParts)+len(s.groupBys))
	selectParts = append(selectParts, s.aggFuncs...)
	selectParts = append(selectParts, countParts...)

	groupBy := make([]string, 0, len(s.groupBys))
	for _, gb := range s.groupBys {
		if err := validateColumnName(gb.dbColumnAlias); err != nil {
			return "", nil, err
		}
		fn, err := getBQTimePeriodSQLOrOriginalFieldName(gb.bqTag, gb.timePeriod)
		if err != nil {
			return "", nil, err
		}
		alias := quoteIdent(gb.dbColumnAlias)
		selectParts = append(selectParts, fmt.Sprintf("%s AS %s", fn, alias))
		groupBy = append(groupBy, alias)
	}

	if len(selectParts) == 0 {
		return "", nil, fmt.Errorf("analytic query requires at least one aggregation, count, or group-by field")
	}

	var b strings.Builder
	b.WriteString("SELECT ")
	b.WriteString(strings.Join(selectParts, ", "))
	b.WriteString(" FROM ")
	b.WriteString(quoteIdent(tblName))
	if where != "" {
		b.WriteByte(' ')
		b.WriteString(where)
	}
	if len(groupBy) > 0 {
		b.WriteString(" GROUP BY ")
		b.WriteString(strings.Join(groupBy, ", "))
	}
	if order != "" {
		b.WriteByte(' ')
		b.WriteString(order)
	}
	if limit != "" {
		b.WriteByte(' ')
		b.WriteString(limit)
	}
	return b.String(), pb.params, nil
}

// buildOrder builds the ORDER BY clause based on the query sort fields.
func (s *bqDatabaseQuery) buildOrder() (string, error) {
	total := len(s.ascOrders) + len(s.descOrders)
	if total == 0 {
		return "", nil
	}

	resolveField := func(bqTag string) string {
		if v, ok := s.bqFieldInfo[bqTag]; ok && v.jsonTag != "" {
			return v.jsonTag
		}
		return bqTag
	}

	fields := make([]string, 0, total)
	for _, field := range s.ascOrders {
		col := resolveField(field)
		if err := validateColumnName(col); err != nil {
			return "", fmt.Errorf("invalid order field: %w", err)
		}
		fields = append(fields, quoteIdent(col)+" ASC")
	}
	for _, field := range s.descOrders {
		col := resolveField(field)
		if err := validateColumnName(col); err != nil {
			return "", fmt.Errorf("invalid order field: %w", err)
		}
		fields = append(fields, quoteIdent(col)+" DESC")
	}
	return "ORDER BY " + strings.Join(fields, ", "), nil
}

// buildLimit builds the LIMIT / OFFSET clause for pagination.
func (s *bqDatabaseQuery) buildLimit() string {
	if s.limit <= 0 {
		return ""
	}
	if s.page < 2 {
		return fmt.Sprintf("LIMIT %d", s.limit)
	}
	offset := (s.page - 1) * s.limit
	return fmt.Sprintf("LIMIT %d OFFSET %d", s.limit, offset)
}

// buildCriteria builds the parameterized WHERE clause based on the query filters.
func (s *bqDatabaseQuery) buildCriteria(pb *paramBuilder) (string, error) {
	extraRange := 0
	if s.rangeField != "" {
		extraRange = 1
	}
	parts := make([]string, 0, len(s.allFilters)+len(s.anyFilters)+extraRange)

	for _, list := range s.allFilters {
		for _, fq := range list {
			part, err := s.buildFilter(fq, pb)
			if err != nil {
				return "", err
			}
			if part != "" {
				parts = append(parts, part)
			}
		}
	}

	for _, list := range s.anyFilters {
		orParts := make([]string, 0, len(list))
		for _, fq := range list {
			part, err := s.buildFilter(fq, pb)
			if err != nil {
				return "", err
			}
			if part != "" {
				orParts = append(orParts, part)
			}
		}
		if len(orParts) > 0 {
			parts = append(parts, "("+strings.Join(orParts, " OR ")+")")
		}
	}

	if s.rangeField != "" {
		rangeFilter := database.F(s.rangeField).Between(s.rangeFrom, s.rangeTo)
		part, err := s.buildFilter(rangeFilter, pb)
		if err != nil {
			return "", err
		}
		if part != "" {
			parts = append(parts, part)
		}
	}

	if len(parts) == 0 {
		return "", nil
	}
	return "WHERE " + strings.Join(parts, " AND "), nil
}

// buildCountStatement builds a parameterized SQL count or aggregation statement.
func (s *bqDatabaseQuery) buildCountStatement(field string, function database.AggFunc) (string, []bigquery.QueryParameter, error) {
	if s.buildErr != nil {
		return "", nil, s.buildErr
	}
	sqlFunc, ok := resolveAggFunc(function)
	if !ok {
		return "", nil, fmt.Errorf("function %s not supported", function)
	}

	tblName, err := s.tableName()
	if err != nil {
		return "", nil, err
	}

	pb := &paramBuilder{}
	where, err := s.buildCriteria(pb)
	if err != nil {
		return "", nil, err
	}

	var b strings.Builder
	if sqlFunc == "COUNT" {
		b.WriteString("SELECT COUNT(*) AS aggr FROM ")
		b.WriteString(quoteIdent(tblName))
	} else {
		if err := validateColumnName(field); err != nil {
			return "", nil, err
		}
		b.WriteString("SELECT CAST(")
		b.WriteString(sqlFunc)
		b.WriteByte('(')
		b.WriteString(quoteIdent(field))
		b.WriteString(") AS FLOAT64) AS aggr FROM ")
		b.WriteString(quoteIdent(tblName))
	}
	if where != "" {
		b.WriteByte(' ')
		b.WriteString(where)
	}
	return b.String(), pb.params, nil
}

// buildFilter builds a single parameterized predicate for the WHERE clause.
func (s *bqDatabaseQuery) buildFilter(qf database.QueryFilter, pb *paramBuilder) (string, error) {
	fieldName := qf.GetField()
	fieldType, exists := s.bqFieldInfo[fieldName]
	if !exists {
		return "", fmt.Errorf("unknown filter field %q", fieldName)
	}
	if err := validateColumnName(fieldName); err != nil {
		return "", err
	}
	col := quoteIdent(fieldName)
	operator := qf.GetOperator()

	// Unary operators require no values.
	switch operator {
	case database.Empty:
		return col + " IS NULL", nil
	case database.True:
		return col + " = TRUE", nil
	case database.False:
		return col + " = FALSE", nil
	}

	values := qf.GetValues()
	if len(values) == 0 {
		return "", nil
	}

	formatParam := func(value any) (string, error) {
		return formatFilterParam(value, fieldType, pb)
	}

	switch operator {
	case database.Eq:
		p, err := formatParam(values[0])
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s = %s", col, p), nil
	case database.Neq:
		p, err := formatParam(values[0])
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s != %s", col, p), nil
	case database.Like:
		p, err := formatParam(values[0])
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s LIKE %s", col, p), nil
	case database.NotLike:
		p, err := formatParam(values[0])
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s NOT LIKE %s", col, p), nil
	case database.Gt:
		p, err := formatParam(values[0])
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s > %s", col, p), nil
	case database.Lt:
		p, err := formatParam(values[0])
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s < %s", col, p), nil
	case database.Gte:
		p, err := formatParam(values[0])
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s >= %s", col, p), nil
	case database.Lte:
		p, err := formatParam(values[0])
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s <= %s", col, p), nil
	case database.Between:
		if len(values) < 2 {
			return "", fmt.Errorf("BETWEEN filter on %q requires 2 values, got %d", fieldName, len(values))
		}
		p1, err := formatParam(values[0])
		if err != nil {
			return "", err
		}
		p2, err := formatParam(values[1])
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s BETWEEN %s AND %s", col, p1, p2), nil
	case database.In:
		list, err := s.buildListForFilter(qf, fieldType, pb)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s IN (%s)", col, list), nil
	case database.NotIn:
		list, err := s.buildListForFilter(qf, fieldType, pb)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s NOT IN (%s)", col, list), nil
	default:
		return "", fmt.Errorf("unsupported query operator %q", operator)
	}
}

func formatFilterParam(value any, fieldType analyticFieldMapEntry, pb *paramBuilder) (string, error) {
	if fieldType.dbType == "timestamp" {
		ms, ok := getMillis(value)
		if !ok {
			return "", fmt.Errorf("invalid timestamp filter value %T", value)
		}
		param, err := pb.add(ms)
		if err != nil {
			return "", err
		}
		return "TIMESTAMP_MILLIS(" + param + ")", nil
	}
	return pb.add(value)
}

// buildListForFilter flattens scalar and slice values into a comma-separated list of named parameters.
func (s *bqDatabaseQuery) buildListForFilter(qf database.QueryFilter, fieldType analyticFieldMapEntry, pb *paramBuilder) (string, error) {
	values := qf.GetValues()
	placeholders := make([]string, 0, len(values))

	for _, val := range values {
		if val == nil {
			return "", fmt.Errorf("list filter on %q contains nil value", qf.GetField())
		}
		rv := reflect.ValueOf(val)
		if rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() != reflect.Uint8 {
			for i := 0; i < rv.Len(); i++ {
				p, err := formatFilterParam(rv.Index(i).Interface(), fieldType, pb)
				if err != nil {
					return "", err
				}
				placeholders = append(placeholders, p)
			}
		} else {
			p, err := formatFilterParam(val, fieldType, pb)
			if err != nil {
				return "", err
			}
			placeholders = append(placeholders, p)
		}
	}

	if len(placeholders) == 0 {
		return "", fmt.Errorf("list filter on %q has no values", qf.GetField())
	}
	return strings.Join(placeholders, ", "), nil
}

// buildCountPart builds the COUNT expressions for analytic SELECT clauses.
func (s *bqDatabaseQuery) buildCountPart() ([]string, error) {
	parts := make([]string, 0, len(s.counts))
	for _, entry := range s.counts {
		if entry.isUnique {
			fi, exists := s.bqFieldInfo[entry.bqTag]
			if !exists {
				continue
			}
			alias := s.resolveDbColumnAlias(fi, entry.bqTag+"_count")
			if err := validateColumnName(entry.bqTag); err != nil {
				return nil, err
			}
			if err := validateColumnName(alias); err != nil {
				return nil, err
			}
			parts = append(parts, fmt.Sprintf("COUNT(DISTINCT %s) AS %s", quoteIdent(entry.bqTag), quoteIdent(alias)))
		} else {
			if err := validateColumnName(entry.dbColumnAlias); err != nil {
				return nil, err
			}
			parts = append(parts, fmt.Sprintf("COUNT(*) AS %s", quoteIdent(entry.dbColumnAlias)))
		}
	}
	return parts, nil
}

func (s *bqDatabaseQuery) resolveDbColumnAlias(afm analyticFieldMapEntry, defaultAlias string) string {
	if afm.jsonTag != "" {
		return afm.jsonTag
	}
	return defaultAlias
}

// processCallbacks transforms the entity through the chain of callbacks.
func (s *bqDatabaseQuery) processCallbacks(in entity.Entity) entity.Entity {
	if len(s.callbacks) == 0 {
		return in
	}
	out := in
	for _, cb := range s.callbacks {
		out = cb(out)
		if out == nil {
			return nil
		}
	}
	return out
}

// calculateDatePart converts a Go time.Duration into a valid BigQuery DATE_TRUNC interval part.
func (s *bqDatabaseQuery) calculateDatePart(interval time.Duration) string {
	switch interval {
	case time.Minute:
		return "MINUTE"
	case time.Hour:
		return "HOUR"
	case time.Hour * 24:
		return "DAY"
	case time.Hour * 24 * 7:
		return "WEEK"
	case time.Hour * 24 * 30:
		return "MONTH"
	default:
		return "DAY"
	}
}

func resolveAggFunc(f database.AggFunc) (string, bool) {
	sqlFunc, ok := aggFunctions[database.AggFunc(strings.ToLower(string(f)))]
	return sqlFunc, ok
}

func toFloat64Value(v bigquery.Value) (float64, error) {
	if v == nil {
		return 0, nil
	}
	switch x := v.(type) {
	case float64:
		return x, nil
	case int64:
		return float64(x), nil
	case int:
		return float64(x), nil
	case float32:
		return float64(x), nil
	default:
		return 0, fmt.Errorf("unexpected value type %T for numeric result", v)
	}
}

// buildAnalyticFieldsMap builds (and caches per struct type) a map of BigQuery tag names
// to their reflected field metadata.
func buildAnalyticFieldsMap(e entity.Entity) analyticFieldsMap {
	if e == nil {
		return make(analyticFieldsMap)
	}
	t := reflect.TypeOf(e)
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() != reflect.Struct {
		return make(analyticFieldsMap)
	}

	if cached, ok := analyticFieldsCache.Load(t); ok {
		return cached.(analyticFieldsMap)
	}

	fieldMap := make(analyticFieldsMap, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		field := t.Field(i)
		bqTag := parseTagName(field.Tag.Get("bigquery"))
		if bqTag == "" {
			bqTag = parseTagName(field.Tag.Get("bq"))
			if bqTag == "" {
				continue
			}
		}
		jsonTag := parseTagName(field.Tag.Get("json"))
		bqCastTo := strings.TrimSpace(field.Tag.Get("castTo"))
		fieldMap[bqTag] = analyticFieldMapEntry{
			dbType:  bqCastTo,
			goType:  field.Type.Kind(),
			jsonTag: jsonTag,
		}
	}

	analyticFieldsCache.Store(t, fieldMap)
	return fieldMap
}

// getBQTimePeriodSQLOrOriginalFieldName returns the BigQuery TIMESTAMP_TRUNC expression
// for the given period code, or the quoted column name when no bucketing applies.
func getBQTimePeriodSQLOrOriginalFieldName(fieldName string, period entity.TimePeriodCode) (string, error) {
	if err := validateColumnName(fieldName); err != nil {
		return "", err
	}
	col := quoteIdent(fieldName)

	var part string
	switch period {
	case entity.TimePeriodCodes.MINUTE:
		part = "MINUTE"
	case entity.TimePeriodCodes.HOUR:
		part = "HOUR"
	case entity.TimePeriodCodes.DAY:
		part = "DAY"
	case entity.TimePeriodCodes.WEEK:
		part = "WEEK(MONDAY)"
	case entity.TimePeriodCodes.MONTH:
		part = "MONTH"
	default:
		return col, nil
	}
	return fmt.Sprintf("TIMESTAMP_TRUNC(%s, %s)", col, part), nil
}

func getProtoStructFields(rt reflect.Type) []protoStructField {
	if cached, ok := protoStructFieldsCache.Load(rt); ok {
		return cached.([]protoStructField)
	}

	plan := make([]protoStructField, 0, rt.NumField())
	for i := 0; i < rt.NumField(); i++ {
		sf := rt.Field(i)
		if sf.PkgPath != "" {
			continue // unexported
		}
		if raw := strings.TrimSpace(sf.Tag.Get("bigquery")); raw == "-" {
			continue
		}
		plan = append(plan, protoStructField{
			index:   i,
			colName: resolveProtoColumnName(sf),
			castTo:  strings.ToLower(strings.TrimSpace(sf.Tag.Get("castTo"))),
		})
	}

	protoStructFieldsCache.Store(rt, plan)
	return plan
}

// entityToProto builds a dynamic protobuf message according to msgDesc using reflection over the entity.
// Field-name precedence: bigquery -> bq -> json -> snake_case(FieldName).
// Supports: scalars, google.protobuf.Timestamp, and explicit casting via struct tag `castTo:"timestamp"`.
func entityToProto(msgDesc protoreflect.MessageDescriptor, e entity.Entity) (*dynamicpb.Message, error) {
	if e == nil {
		return nil, fmt.Errorf("nil entity")
	}
	rv := reflect.ValueOf(e)
	for rv.Kind() == reflect.Pointer {
		if rv.IsNil() {
			return nil, fmt.Errorf("nil entity pointer")
		}
		rv = rv.Elem()
	}
	if rv.Kind() != reflect.Struct {
		return nil, fmt.Errorf("entityToProto expects struct, got %s", rv.Kind())
	}

	dm := dynamicpb.NewMessage(msgDesc)
	fields := msgDesc.Fields()
	plan := getProtoStructFields(rv.Type())

	for _, pf := range plan {
		fd := fields.ByName(protoreflect.Name(pf.colName))
		if fd == nil {
			continue // not in descriptor
		}

		fv := rv.Field(pf.index)
		if fv.Kind() == reflect.Pointer && fv.IsNil() {
			continue // NULL
		}

		switch pf.castTo {
		case "timestamp":
			handled, err := setTimestampByCast(dm, fd, fv.Interface())
			if err != nil {
				return nil, fmt.Errorf("field %s: %w", pf.colName, err)
			}
			if handled {
				continue
			}

		case "int64":
			iv, err := toInt64(fv.Interface())
			if err != nil {
				return nil, fmt.Errorf("field %s: %w", pf.colName, err)
			}
			switch fd.Kind() {
			case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
				dm.Set(fd, protoreflect.ValueOfInt64(iv))
				continue
			case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
				if iv < 0 {
					return nil, fmt.Errorf("field %s: negative value %d for uint64", pf.colName, iv)
				}
				dm.Set(fd, protoreflect.ValueOfUint64(uint64(iv)))
				continue
			}

		case "string":
			if fd.Kind() == protoreflect.StringKind {
				dm.Set(fd, protoreflect.ValueOfString(toString(fv.Interface())))
				continue
			}

		case "boolean", "bool":
			b, err := toBool(fv.Interface())
			if err != nil {
				return nil, fmt.Errorf("field %s: %w", pf.colName, err)
			}
			if fd.Kind() == protoreflect.BoolKind {
				dm.Set(fd, protoreflect.ValueOfBool(b))
				continue
			}
		}

		// Wrapper-aware timestamp (if descriptor is google.protobuf.Timestamp)
		if fd.Kind() == protoreflect.MessageKind && string(fd.Message().FullName()) == "google.protobuf.Timestamp" {
			ms, ok := getMillis(fv.Interface())
			if !ok {
				continue
			}
			sec, nanos := msToSecNanos(ms)
			ts := timestamppb.New(time.Unix(sec, int64(nanos)).UTC())
			if err := ts.CheckValid(); err != nil {
				return nil, fmt.Errorf("field %s: invalid timestamp from ms=%d: %w", pf.colName, ms, err)
			}
			dm.Set(fd, protoreflect.ValueOfMessage(ts.ProtoReflect()))
			continue
		}

		// Generic scalar/bytes mapping
		val, ok, err := reflectToProtoValue(fd, fv)
		if err != nil {
			return nil, fmt.Errorf("field %s: %w", pf.colName, err)
		}
		if ok {
			dm.Set(fd, val)
		}
	}

	return dm, nil
}

// setTimestampByCast writes a TIMESTAMP value from epoch-milliseconds based on the field descriptor encoding.
// Returns handled=true if the descriptor is a TIMESTAMP (any supported encoding) and value was set or skipped as NULL.
func setTimestampByCast(dm *dynamicpb.Message, fd protoreflect.FieldDescriptor, src any) (bool, error) {
	ms, ok := getMillis(src)
	if !ok {
		return true, nil // treat as NULL/absent
	}

	switch fd.Kind() {
	case protoreflect.MessageKind:
		if string(fd.Message().FullName()) != "google.protobuf.Timestamp" {
			return false, nil
		}
		sec, nanos := msToSecNanos(ms)
		ts := timestamppb.New(time.Unix(sec, int64(nanos)).UTC())
		if err := ts.CheckValid(); err != nil {
			return true, fmt.Errorf("invalid timestamp ms=%d: %w", ms, err)
		}
		dm.Set(fd, protoreflect.ValueOfMessage(ts.ProtoReflect()))
		return true, nil

	case protoreflect.DoubleKind, protoreflect.FloatKind:
		sec, nanos := msToSecNanos(ms)
		secs := float64(sec) + float64(nanos)/1e9
		if fd.Kind() == protoreflect.FloatKind {
			dm.Set(fd, protoreflect.ValueOfFloat32(float32(secs)))
		} else {
			dm.Set(fd, protoreflect.ValueOfFloat64(secs))
		}
		return true, nil

	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		us, err := msToMicrosInt64(ms)
		if err != nil {
			return true, err
		}
		dm.Set(fd, protoreflect.ValueOfInt64(us))
		return true, nil
	}

	return false, nil
}

func msToMicrosInt64(ms int64) (int64, error) {
	if ms > math.MaxInt64/1000 || ms < math.MinInt64/1000 {
		return 0, fmt.Errorf("timestamp overflows int64 microseconds: %d ms", ms)
	}
	return ms * 1000, nil
}

// resolveProtoColumnName picks the outgoing column/field name by tag precedence.
func resolveProtoColumnName(sf reflect.StructField) string {
	if t := parseTagName(sf.Tag.Get("bigquery")); t != "" {
		return t
	}
	if t := parseTagName(sf.Tag.Get("bq")); t != "" {
		return t
	}
	if j := parseTagName(sf.Tag.Get("json")); j != "" {
		return j
	}
	return toSnakeCase(sf.Name)
}

// toSnakeCase converts CamelCase -> snake_case.
func toSnakeCase(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 4)
	for i, r := range s {
		if i > 0 && r >= 'A' && r <= 'Z' {
			b.WriteByte('_')
		}
		b.WriteRune(r)
	}
	return strings.ToLower(b.String())
}

// reflectToProtoValue converts a reflect.Value into a protoreflect.Value according to fd.
// ok=false means "skip" (e.g., nil ptr).
func reflectToProtoValue(fd protoreflect.FieldDescriptor, fv reflect.Value) (protoreflect.Value, bool, error) {
	for fv.Kind() == reflect.Pointer {
		if fv.IsNil() {
			return protoreflect.Value{}, false, nil
		}
		fv = fv.Elem()
	}

	switch fd.Kind() {
	case protoreflect.BoolKind:
		b, err := toBool(fv.Interface())
		if err != nil {
			return protoreflect.Value{}, false, err
		}
		return protoreflect.ValueOfBool(b), true, nil

	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		i, err := toInt64(fv.Interface())
		if err != nil {
			return protoreflect.Value{}, false, err
		}
		if i < math.MinInt32 || i > math.MaxInt32 {
			return protoreflect.Value{}, false, fmt.Errorf("value %d out of int32 range", i)
		}
		return protoreflect.ValueOfInt32(int32(i)), true, nil

	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		i, err := toInt64(fv.Interface())
		if err != nil {
			return protoreflect.Value{}, false, err
		}
		return protoreflect.ValueOfInt64(i), true, nil

	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		i, err := toInt64(fv.Interface())
		if err != nil {
			return protoreflect.Value{}, false, err
		}
		if i < 0 || i > math.MaxUint32 {
			return protoreflect.Value{}, false, fmt.Errorf("value %d out of uint32 range", i)
		}
		return protoreflect.ValueOfUint32(uint32(i)), true, nil

	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		if fv.Kind() == reflect.Uint64 || fv.Kind() == reflect.Uint {
			return protoreflect.ValueOfUint64(fv.Uint()), true, nil
		}
		i, err := toInt64(fv.Interface())
		if err != nil {
			return protoreflect.Value{}, false, err
		}
		if i < 0 {
			return protoreflect.Value{}, false, fmt.Errorf("negative value %d for uint64", i)
		}
		return protoreflect.ValueOfUint64(uint64(i)), true, nil

	case protoreflect.DoubleKind, protoreflect.FloatKind:
		if fv.Kind() == reflect.Struct && fv.Type().PkgPath() == "time" && fv.Type().Name() == "Time" {
			tt := fv.Interface().(time.Time).UTC()
			secs := float64(tt.UnixNano()) / 1e9
			if fd.Kind() == protoreflect.FloatKind {
				return protoreflect.ValueOfFloat32(float32(secs)), true, nil
			}
			return protoreflect.ValueOfFloat64(secs), true, nil
		}
		if isIntLike(fv.Kind()) {
			if ms, ok := getMillis(fv.Interface()); ok {
				sec, nanos := msToSecNanos(ms)
				secs := float64(sec) + float64(nanos)/1e9
				if fd.Kind() == protoreflect.FloatKind {
					return protoreflect.ValueOfFloat32(float32(secs)), true, nil
				}
				return protoreflect.ValueOfFloat64(secs), true, nil
			}
		}
		f, err := toFloat64(fv.Interface())
		if err != nil {
			return protoreflect.Value{}, false, err
		}
		if fd.Kind() == protoreflect.FloatKind {
			return protoreflect.ValueOfFloat32(float32(f)), true, nil
		}
		return protoreflect.ValueOfFloat64(f), true, nil

	case protoreflect.StringKind:
		return protoreflect.ValueOfString(toString(fv.Interface())), true, nil

	case protoreflect.BytesKind:
		switch fv.Kind() {
		case reflect.Slice:
			if fv.Type().Elem().Kind() == reflect.Uint8 {
				return protoreflect.ValueOfBytes(fv.Bytes()), true, nil
			}
		case reflect.String:
			return protoreflect.ValueOfBytes([]byte(fv.String())), true, nil
		}
		return protoreflect.Value{}, false, fmt.Errorf("bytes: unsupported source kind %s", fv.Kind())

	case protoreflect.MessageKind:
		return protoreflect.Value{}, false, fmt.Errorf("unsupported message type: %s", fd.Message().FullName())

	default:
		return protoreflect.Value{}, false, fmt.Errorf("unsupported proto kind: %s", fd.Kind())
	}
}

// protoIdentSafe converts an arbitrary string into a valid protobuf identifier:
// [A-Za-z_][A-Za-z0-9_]*
func protoIdentSafe(s string) string {
	if s == "" {
		return "p_"
	}
	out := make([]rune, 0, len(s)+2)
	for i, r := range s {
		ok := (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || r == '_' || (i > 0 && r >= '0' && r <= '9')
		if ok {
			out = append(out, r)
		} else {
			out = append(out, '_')
		}
	}
	first := out[0]
	if !((first >= 'A' && first <= 'Z') || (first >= 'a' && first <= 'z') || first == '_') {
		return "p_" + string(out)
	}
	return string(out)
}

func isIntLike(k reflect.Kind) bool {
	switch k {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return true
	default:
		return false
	}
}

func toInt64(v any) (int64, error) {
	if v == nil {
		return 0, fmt.Errorf("cannot convert nil to int64")
	}
	switch x := v.(type) {
	case int64:
		return x, nil
	case int:
		return int64(x), nil
	case int32:
		return int64(x), nil
	case int16:
		return int64(x), nil
	case int8:
		return int64(x), nil
	case uint64:
		if x > math.MaxInt64 {
			return 0, fmt.Errorf("uint64 value %d out of int64 range", x)
		}
		return int64(x), nil
	case uint:
		if uint64(x) > math.MaxInt64 {
			return 0, fmt.Errorf("uint value %d out of int64 range", x)
		}
		return int64(x), nil
	case uint32:
		return int64(x), nil
	case uint16:
		return int64(x), nil
	case uint8:
		return int64(x), nil
	case float64:
		// float64(math.MaxInt64) rounds up to 2^63, so use strict upper bound >=.
		if math.IsNaN(x) || math.IsInf(x, 0) || x < math.MinInt64 || x >= float64(math.MaxInt64) {
			return 0, fmt.Errorf("float64 value %v out of int64 range", x)
		}
		return int64(x), nil
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) || f < math.MinInt64 || f >= float64(math.MaxInt64) {
			return 0, fmt.Errorf("float32 value %v out of int64 range", x)
		}
		return int64(f), nil
	case json.Number:
		i, err := strconv.ParseInt(string(x), 10, 64)
		if err != nil {
			f, e := strconv.ParseFloat(string(x), 64)
			if e != nil {
				return 0, err
			}
			if math.IsNaN(f) || math.IsInf(f, 0) || f < math.MinInt64 || f >= float64(math.MaxInt64) {
				return 0, fmt.Errorf("json.Number %q out of int64 range", x)
			}
			return int64(f), nil
		}
		return i, nil
	case string:
		if x == "" {
			return 0, fmt.Errorf("empty string")
		}
		i, err := strconv.ParseInt(x, 10, 64)
		if err != nil {
			return 0, err
		}
		return i, nil
	}

	// Fallback for named scalar types (e.g., entity.Timestamp).
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return rv.Int(), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		u := rv.Uint()
		if u > math.MaxInt64 {
			return 0, fmt.Errorf("value %d out of int64 range", u)
		}
		return int64(u), nil
	case reflect.Float32, reflect.Float64:
		return toInt64(rv.Float())
	case reflect.String:
		return toInt64(rv.String())
	default:
		return 0, fmt.Errorf("cannot convert %T to int64", v)
	}
}

func toFloat64(v any) (float64, error) {
	if v == nil {
		return 0, fmt.Errorf("cannot convert nil to float64")
	}
	switch x := v.(type) {
	case float64:
		return x, nil
	case float32:
		return float64(x), nil
	case int64:
		return float64(x), nil
	case int:
		return float64(x), nil
	case int32:
		return float64(x), nil
	case int16:
		return float64(x), nil
	case int8:
		return float64(x), nil
	case uint64:
		return float64(x), nil
	case uint:
		return float64(x), nil
	case uint32:
		return float64(x), nil
	case uint16:
		return float64(x), nil
	case uint8:
		return float64(x), nil
	case json.Number:
		return strconv.ParseFloat(string(x), 64)
	case string:
		return strconv.ParseFloat(x, 64)
	}

	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Float32, reflect.Float64:
		return rv.Float(), nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return float64(rv.Int()), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return float64(rv.Uint()), nil
	case reflect.String:
		return strconv.ParseFloat(rv.String(), 64)
	default:
		return 0, fmt.Errorf("cannot convert %T to float64", v)
	}
}

func toBool(v any) (bool, error) {
	if v == nil {
		return false, fmt.Errorf("cannot convert nil to bool")
	}
	switch x := v.(type) {
	case bool:
		return x, nil
	case string:
		switch strings.ToLower(strings.TrimSpace(x)) {
		case "true", "1", "t", "yes", "y":
			return true, nil
		case "false", "0", "f", "no", "n":
			return false, nil
		}
		return false, fmt.Errorf("invalid bool string %q", x)
	case float64:
		return x != 0, nil
	case float32:
		return x != 0, nil
	case int64:
		return x != 0, nil
	case int:
		return x != 0, nil
	case int32:
		return x != 0, nil
	case int16:
		return x != 0, nil
	case int8:
		return x != 0, nil
	case uint64:
		return x != 0, nil
	case uint:
		return x != 0, nil
	case uint32:
		return x != 0, nil
	case uint16:
		return x != 0, nil
	case uint8:
		return x != 0, nil
	default:
		return false, fmt.Errorf("cannot convert %T to bool", v)
	}
}

func toString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return fmt.Sprint(v)
	}
}

// msToSecNanos converts signed epoch milliseconds to (seconds, non-negative nanos)
// using Euclidean division so pre-1970 timestamps remain valid.
func msToSecNanos(ms int64) (sec int64, nanos int32) {
	sec = ms / 1000
	remMs := ms % 1000
	if remMs < 0 {
		remMs += 1000
		sec--
	}
	nanos = int32(remMs * 1_000_000)
	return sec, nanos
}

// getMillis extracts signed epoch milliseconds from common numeric/time forms.
func getMillis(v any) (int64, bool) {
	if v == nil {
		return 0, false
	}
	switch x := v.(type) {
	case int64:
		return x, true
	case *int64:
		if x == nil {
			return 0, false
		}
		return *x, true
	case entity.Timestamp:
		return int64(x), true
	case *entity.Timestamp:
		if x == nil {
			return 0, false
		}
		return int64(*x), true
	case uint64:
		if x > math.MaxInt64 {
			return 0, false
		}
		return int64(x), true
	case *uint64:
		if x == nil || *x > math.MaxInt64 {
			return 0, false
		}
		return int64(*x), true
	case int:
		return int64(x), true
	case int32:
		return int64(x), true
	case uint:
		if uint64(x) > math.MaxInt64 {
			return 0, false
		}
		return int64(x), true
	case uint32:
		return int64(x), true
	case time.Time:
		if x.IsZero() {
			return 0, false
		}
		return x.UnixMilli(), true
	case *time.Time:
		if x == nil || x.IsZero() {
			return 0, false
		}
		return x.UnixMilli(), true
	default:
		i, err := toInt64(v)
		if err != nil {
			return 0, false
		}
		return i, true
	}
}

// withBackoff executes fn with simple exponential backoff on transient failures.
// Treats context errors as final and stops timers promptly on cancellation.
func withBackoff(ctx context.Context, attempts int, baseDelay time.Duration, fn func(context.Context) error) error {
	if attempts <= 0 {
		attempts = 1
	}
	delay := baseDelay
	for try := 1; try <= attempts; try++ {
		err := fn(ctx)
		if err == nil {
			return nil
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || try == attempts {
			return err
		}
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
			delay *= 2
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
	return nil
}
