package bqdb

import (
	"context"
	"errors"
	"fmt"

	"cloud.google.com/go/bigquery"
	"github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
	"google.golang.org/api/iterator"
)

func (s *bqDatabaseQuery) recordBuildErr(err error) {
	if s.buildErr == nil {
		s.buildErr = err
	}
}

// Sum adds a SUM aggregation on the mapped BigQuery field.
func (s *bqDatabaseQuery) Sum(bqTag string) database.IAnalyticQuery {
	if fi, exists := s.bqFieldInfo[bqTag]; exists {
		if err := validateColumnName(bqTag); err != nil {
			s.recordBuildErr(err)
			return s
		}
		if err := validateColumnName(fi.jsonTag); err != nil {
			s.recordBuildErr(err)
			return s
		}
		s.aggFuncs = append(s.aggFuncs, fmt.Sprintf("SUM(%s) AS %s", quoteIdent(bqTag), quoteIdent(fi.jsonTag)))
	}
	return s
}

// Min adds a MIN aggregation on the mapped BigQuery field.
func (s *bqDatabaseQuery) Min(bqTag string) database.IAnalyticQuery {
	if fi, exists := s.bqFieldInfo[bqTag]; exists {
		if err := validateColumnName(bqTag); err != nil {
			s.recordBuildErr(err)
			return s
		}
		if err := validateColumnName(fi.jsonTag); err != nil {
			s.recordBuildErr(err)
			return s
		}
		s.aggFuncs = append(s.aggFuncs, fmt.Sprintf("MIN(%s) AS %s", quoteIdent(bqTag), quoteIdent(fi.jsonTag)))
	}
	return s
}

// Max adds a MAX aggregation on the mapped BigQuery field.
func (s *bqDatabaseQuery) Max(bqTag string) database.IAnalyticQuery {
	if fi, exists := s.bqFieldInfo[bqTag]; exists {
		if err := validateColumnName(bqTag); err != nil {
			s.recordBuildErr(err)
			return s
		}
		if err := validateColumnName(fi.jsonTag); err != nil {
			s.recordBuildErr(err)
			return s
		}
		s.aggFuncs = append(s.aggFuncs, fmt.Sprintf("MAX(%s) AS %s", quoteIdent(bqTag), quoteIdent(fi.jsonTag)))
	}
	return s
}

// Avg adds an AVG aggregation on the mapped BigQuery field.
func (s *bqDatabaseQuery) Avg(bqTag string) database.IAnalyticQuery {
	if fi, exists := s.bqFieldInfo[bqTag]; exists {
		alias := s.resolveDbColumnAlias(fi, bqTag+"_avg")
		if err := validateColumnName(bqTag); err != nil {
			s.recordBuildErr(err)
			return s
		}
		if err := validateColumnName(alias); err != nil {
			s.recordBuildErr(err)
			return s
		}
		s.aggFuncs = append(s.aggFuncs, fmt.Sprintf("AVG(%s) AS %s", quoteIdent(bqTag), quoteIdent(alias)))
	}
	return s
}

// CountAll adds a COUNT(*) aggregation aliased to the mapped field.
func (s *bqDatabaseQuery) CountAll(bqTag string) database.IAnalyticQuery {
	if fi, exists := s.bqFieldInfo[bqTag]; exists {
		alias := s.resolveDbColumnAlias(fi, "count")
		if err := validateColumnName(alias); err != nil {
			s.recordBuildErr(err)
			return s
		}
		s.counts = append(s.counts, countEntry{
			bqTag:         "*",
			dbColumnAlias: alias,
			isUnique:      false,
		})
	}
	return s
}

// CountUnique adds a COUNT(DISTINCT field) aggregation on the mapped BigQuery field.
func (s *bqDatabaseQuery) CountUnique(bqTag string) database.IAnalyticQuery {
	if fi, exists := s.bqFieldInfo[bqTag]; exists {
		alias := s.resolveDbColumnAlias(fi, bqTag+"_count")
		if err := validateColumnName(bqTag); err != nil {
			s.recordBuildErr(err)
			return s
		}
		if err := validateColumnName(alias); err != nil {
			s.recordBuildErr(err)
			return s
		}
		s.counts = append(s.counts, countEntry{
			bqTag:         bqTag,
			dbColumnAlias: alias,
			isUnique:      true,
		})
	}
	return s
}

// GroupBy adds a GROUP BY clause on the mapped BigQuery field, optionally bucketed by time period.
func (s *bqDatabaseQuery) GroupBy(bqTag string, period entity.TimePeriodCode) database.IAnalyticQuery {
	if fi, exists := s.bqFieldInfo[bqTag]; exists {
		alias := s.resolveDbColumnAlias(fi, bqTag+"_grouped")
		if err := validateColumnName(bqTag); err != nil {
			s.recordBuildErr(err)
			return s
		}
		if err := validateColumnName(alias); err != nil {
			s.recordBuildErr(err)
			return s
		}
		s.groupBys = append(s.groupBys, groupByEntry{
			bqTag:         bqTag,
			dbColumnAlias: alias,
			timePeriod:    period,
		})
	}
	return s
}

// Compute executes the analytic query and returns the mapped result entities.
func (s *bqDatabaseQuery) Compute(ctx context.Context) (out []entity.Entity, err error) {
	if s.client == nil {
		return nil, fmt.Errorf("bigquery client is not initialized")
	}
	if s.factory == nil {
		return nil, fmt.Errorf("entity factory is nil")
	}
	ctx = normalizeContext(ctx)

	queryString, params, err := s.buildStatementAnalytic()
	if err != nil {
		return nil, err
	}
	s.lastSqlStatement = queryString

	query := s.client.Query(queryString)
	query.Parameters = params
	it, err := query.Read(ctx)
	if err != nil {
		return nil, fmt.Errorf("query execution failed: %w", err)
	}

	for {
		var row map[string]bigquery.Value
		err := it.Next(&row)
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("error reading query result: %w", err)
		}

		ent := s.factory()
		if err := mapToStruct(row, ent); err != nil {
			return nil, fmt.Errorf("mapping row to entity: %w", err)
		}
		if ent = s.processCallbacks(ent); ent != nil {
			out = append(out, ent)
		}
	}

	return out, nil
}
