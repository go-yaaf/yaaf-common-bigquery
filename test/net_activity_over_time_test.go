package test

import (
	"encoding/json"
	"fmt"
	"os"
	"testing"

	bigquerydb "github.com/go-yaaf/yaaf-common-bigquery/bqdb"
	. "github.com/go-yaaf/yaaf-common/database"
	"github.com/go-yaaf/yaaf-common/entity"
)

type NewtworkActivityOverTime struct {
	entity.BaseAnalyticEntity
	StreamId     string `json:"-"`
	TimePoint    int64  `json:"timestamp" bq:"start_time"`
	NumOfDevices int64  `json:"value"     bq:"device_id"`
}

func (f *NewtworkActivityOverTime) KEY() string {
	return f.StreamId
}

func (f *NewtworkActivityOverTime) TABLE() string {
	return fmt.Sprintf("flow-data-%s", f.KEY())
}

func NewNetworkActivityOverTime(shardKey string) entity.EntityFactory {
	return func() entity.Entity {
		shardKey := shardKey
		return &NewtworkActivityOverTime{
			StreamId: shardKey,
		}
	}
}
func TestNetworkActivityOverTime(t *testing.T) {
	if os.Getenv("CI") != "" {
		t.Skip("Skipping testing in CI environment")
	}
	shardKey := "etecnic-1"
	factory := NewNetworkActivityOverTime(shardKey)

	bqdb, err := bigquerydb.NewBqDatabase(testBqURI())

	if err != nil {
		t.Fatalf("NewBqDatabase failed: %v", err)
	}
	defer bqdb.Close()

	qa := bqdb.AdvancedQuery(factory)
	qa.Filter(F("start_time").Between(1742083200000, 1742774400000)).
		Sort("timestamp-")

	entities, err := qa.GroupBy("start_time", entity.TimePeriodCodes.HOUR).
		CountUnique("device_id").
		Compute(t.Context())

	if err != nil {
		t.Fatal(err)
	}

	// Marshal to JSON
	jsonData, err := json.MarshalIndent(entities, "", "  ")
	if err != nil {
		t.Fatal(err)
	}

	// Print the result
	fmt.Println(string(jsonData))
}
