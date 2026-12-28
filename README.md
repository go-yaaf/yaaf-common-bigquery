# Go-YAAF Google BigQuery Middleware

![Project status](https://img.shields.io/badge/version-1.3-green.svg)
[![Build](https://github.com/go-yaaf/yaaf-common-bigquery/actions/workflows/build.yml/badge.svg)](https://github.com/go-yaaf/yaaf-common-bigquery/actions/workflows/build.yml)
[![Coverage Status](https://coveralls.io/repos/go-yaaf/yaaf-common-bigquery/badge.svg?branch=main&service=github)](https://coveralls.io/github/go-yaaf/yaaf-common-bigquery?branch=main)
[![Go Report Card](https://goreportcard.com/badge/github.com/go-yaaf/yaaf-common-bigquery)](https://goreportcard.com/report/github.com/go-yaaf/yaaf-common-bigquery)
[![GoDoc](https://godoc.org/github.com/go-yaaf/yaaf-common-bigquery?status.svg)](https://pkg.go.dev/github.com/go-yaaf/yaaf-common-bigquery)
![License](https://img.shields.io/dub/l/vibe-d.svg)

## Overview
This library is a BigQuery adapter for the `go-yaaf/yaaf-common` (`v1.3.x`) database interface. It provides a fluent, context-aware API for querying, bulk ingestion via the BigQuery Storage Write API, and schema management on Google BigQuery.

## Features

- **Context-Aware API**: All execution methods accept `context.Context` for cancellation and timeouts (matching `yaaf-common v1.3.1`).
- **Fluent Parameterized Query Builder**: Construct BigQuery SQL queries safely using named query parameters and strict identifier validation.
- **Rich Filtering**: Supports `Eq`, `Neq`, `Like`, `NotLike`, `In`, `NotIn`, `Gt`, `Gte`, `Lt`, `Lte`, `Range`, `IsEmpty`, `IsTrue`, and `IsFalse`.
- **Powerful Aggregations**: Perform `Count`, `Sum`, `Avg`, `Max`, `Min`, `GroupCount`, `GroupAggregation`, `Histogram`, and `Histogram2D`.
- **Bulk Operations**: Efficiently insert large volumes of data using `BulkInsert` backed by cached Storage Write API managed streams.
- **Raw SQL Execution**: Run parameterized DML (`ExecuteSQL`) and `SELECT` (`ExecuteQuery`) statements with `{table_name}` substitution.
- **DDL Execution**: Execute validated Data Definition Language (DDL) statements to create tables and materialized views.

## Installation

```bash
go get github.com/go-yaaf/yaaf-common-bigquery
```

## Getting Started

Create a BigQuery database instance using `bqdb.NewBqDatabase` or `bqdb.NewBqDatabaseContext`. The URI format is `bq://project-id:dataset-id`.

```go
package main

import (
	"context"
	"log"

	"github.com/go-yaaf/yaaf-common-bigquery/bqdb"
)

func main() {
	ctx := context.Background()
	uri := "bq://your-project-id:your-dataset-id"

	db, err := bqdb.NewBqDatabaseContext(ctx, uri)
	if err != nil {
		log.Fatalf("failed to connect to BigQuery: %v", err)
	}
	defer db.Close()

	// Alternatively, use bqdb.NewBqDatabase(uri) which uses context.Background().
}
```

## Querying Data

### Basic Query with Filters

```go
flowRecords, _, err := db.Query(NewFlowRecordEntity("your-stream-id")).
	Filter(database.F("dst_ip").Eq("8.8.8.8")).
	Limit(100).
	Page(0).
	Find(ctx)
if err != nil {
	log.Fatalf("query failed: %v", err)
}
```

### Advanced Filtering

Sort order uses a single string argument: `"field"` or `"field+"` for ascending, and `"field-"` for descending.

```go
flowRecords, _, err := db.Query(NewFlowRecordEntity("your-stream-id")).
	Filter(database.F("src_ip").Like("10.245.137.%")).
	Filter(database.F("dst_ip").NotIn("1.1.1.1", "8.8.8.8")).
	Filter(database.F("protocol").In("TCP", "UDP")).
	Range("start_time", fromTimestamp, toTimestamp).
	Sort("bytes_to_srv").
	Limit(1000).
	Page(0).
	Find(ctx)
```

## Aggregations

### Simple Aggregations

```go
// Count records matching the filters
count, err := db.Query(NewFlowRecordEntity("your-stream-id")).
	Filter(database.F("src_ip").Like("10.245.137.%")).
	Count(ctx)

// Calculate the sum of 'bytes_to_srv'
totalBytes, err := db.Query(NewFlowRecordEntity("your-stream-id")).
	Filter(database.F("src_ip").Like("10.245.137.%")).
	Aggregation(ctx, "bytes_to_srv", database.SUM)
```

### Group-By Aggregations

```go
// Group by 'src_ip' and count records in each group
counts, total, err := db.Query(NewFlowRecordEntity("your-stream-id")).
	Filter(database.F("src_ip").Like("10.245.137.%")).
	GroupCount(ctx, "src_ip")

// Group by 'src_ip' and calculate the sum of 'bytes_to_srv' for each group
result, totalSum, err := db.Query(NewFlowRecordEntity("your-stream-id")).
	Filter(database.F("src_ip").Like("10.245.137.%")).
	GroupAggregation(ctx, "bytes_to_srv", database.SUM, "src_ip")
```

## Bulk Insert

```go
insertedCount, err := db.BulkInsert(ctx, entities)
if err != nil {
	log.Fatalf("bulk insert failed: %v", err)
}
log.Printf("successfully inserted %d records", insertedCount)
```

## Executing Raw SQL

Both `ExecuteSQL` and `ExecuteQuery` replace all occurrences of `{table_name}` (or `` `{table_name}` ``) with the validated, quoted fully qualified table name `` `project.dataset.table` ``. Additional arguments are bound positionally as `@param1`, `@param2`, ..., or passed through directly when already of type `bigquery.QueryParameter`.

### DML Statements

```go
sql := "DELETE FROM {table_name} WHERE status = @param1"
affectedRows, err := db.ExecuteSQL(ctx, sql, "your-table-name", "inactive")

// Or with explicit named parameters:
sql = "DELETE FROM {table_name} WHERE status = @status"
affectedRows, err = db.ExecuteSQL(ctx, sql, "your-table-name", bigquery.QueryParameter{
	Name:  "status",
	Value: "inactive",
})
```

### SELECT Statements

```go
sql := "SELECT src_ip, COUNT(*) AS count FROM {table_name} WHERE protocol = @param1 GROUP BY src_ip"
results, err := db.ExecuteQuery(ctx, "", sql, "your-table-name", "TCP")
```

## Executing DDL

`ExecuteDDL` expects `"shardKey"` (1 element), `"name"` (base table name followed by optional materialized view names), and `"sql"` (templates aligned 1:1 with `"name"`).

```go
createTableSQL := `
CREATE TABLE IF NOT EXISTS %s (
  id INT64 NOT NULL,
  name STRING,
  timestamp TIMESTAMP
)
`
ddl := map[string][]string{
	"shardKey": {"my-shard"},
	"name":     {"my-table"},
	"sql":      {createTableSQL},
}

if err := db.ExecuteDDL(ctx, ddl); err != nil {
	log.Fatalf("DDL execution failed: %v", err)
}
```

## Running Tests

Offline unit tests in `bqdb/` run without BigQuery credentials. Integration tests in `test/` require a BigQuery project/dataset (defaulting to `bq://shieldiot-staging:pulseiot`, overridable via `BQ_TEST_URI`) and are skipped when `CI` is set.

```bash
# Run unit tests with race detection (skipping live BigQuery integration tests)
CI=true go test -race ./...

# Run live integration tests against a target dataset
BQ_TEST_URI="bq://your-project-id:your-dataset-id" go test -race ./test
```
