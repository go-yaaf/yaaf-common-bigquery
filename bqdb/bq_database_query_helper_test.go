package bqdb

import (
	"context"
	"errors"
	"math"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-yaaf/yaaf-common/entity"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestIdentifierValidators(t *testing.T) {
	if err := validateProjectID("my-gcp-project.com:123"); err != nil {
		t.Fatalf("valid project ID rejected: %v", err)
	}
	if err := validateProjectID("bad`proj"); err == nil {
		t.Fatal("invalid project ID accepted")
	}

	if err := validateDatasetID("analytics_2026"); err != nil {
		t.Fatalf("valid dataset ID rejected: %v", err)
	}
	if err := validateDatasetID("bad-ds"); err == nil {
		t.Fatal("invalid dataset ID accepted")
	}

	if err := validateTableName("flow-data-shard_1"); err != nil {
		t.Fatalf("valid table name rejected: %v", err)
	}
	if err := validateTableName("bad table"); err == nil {
		t.Fatal("invalid table name accepted")
	}

	if err := validateColumnName("_bytes_to_srv2"); err != nil {
		t.Fatalf("valid column name rejected: %v", err)
	}
	if err := validateColumnName("1bad"); err == nil {
		t.Fatal("column starting with digit accepted")
	}
	if err := validateColumnName("col`; --"); err == nil {
		t.Fatal("malicious column name accepted")
	}
}

func TestToSnakeCaseAndProtoIdentSafe(t *testing.T) {
	if got := toSnakeCase("SrcIP"); got != "src_i_p" {
		t.Fatalf("unexpected snake case: %q", got)
	}
	if got := protoIdentSafe(""); got != "p_" {
		t.Fatalf("unexpected empty proto ident: %q", got)
	}
	if got := protoIdentSafe("123-proj.ds"); got != "_23_proj_ds" {
		t.Fatalf("unexpected proto ident: %q", got)
	}
}

func TestNumericAndTimeConversions(t *testing.T) {
	if _, err := toInt64(float64(math.MaxInt64)); err == nil {
		t.Fatal("expected overflow error for float64(math.MaxInt64)")
	}
	if got, err := toInt64(entity.Timestamp(123456)); err != nil || got != 123456 {
		t.Fatalf("entity.Timestamp conversion failed: %d, %v", got, err)
	}
	if got, err := toInt64(uint64(math.MaxInt64) + 1); err == nil {
		t.Fatalf("expected overflow for uint64 > MaxInt64, got %d", got)
	}
	if got, err := toFloat64Value(nil); err != nil || got != 0 {
		t.Fatalf("nil bigquery value should yield 0, got %v, %v", got, err)
	}
	if got, err := toFloat64Value(int64(7)); err != nil || got != 7 {
		t.Fatalf("int64 bigquery value should yield 7, got %v, %v", got, err)
	}

	// Pre-1970 Euclidean division: -1500 ms -> -2s + 500_000_000ns.
	sec, nanos := msToSecNanos(-1500)
	if sec != -2 || nanos != 500_000_000 {
		t.Fatalf("msToSecNanos(-1500) = (%d, %d), want (-2, 500000000)", sec, nanos)
	}

	if _, err := msToMicrosInt64(math.MaxInt64/1000 + 1); err == nil {
		t.Fatal("expected overflow error for msToMicrosInt64")
	}
	if _, err := msToMicrosInt64(math.MinInt64/1000 - 1); err == nil {
		t.Fatal("expected underflow error for msToMicrosInt64")
	}
}

func makeTestMessageDescriptor(t *testing.T) protoreflect.MessageDescriptor {
	t.Helper()
	tsFile := timestamppb.File_google_protobuf_timestamp_proto
	tsFullName := ".google.protobuf.Timestamp"

	fdp := &descriptorpb.FileDescriptorProto{
		Name:       strPtr("test_flow.proto"),
		Syntax:     strPtr("proto3"),
		Dependency: []string{tsFile.Path()},
		MessageType: []*descriptorpb.DescriptorProto{
			{
				Name: strPtr("FlowMsg"),
				Field: []*descriptorpb.FieldDescriptorProto{
					{Name: strPtr("src_ip"), Number: int32Ptr(1), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()},
					{Name: strPtr("dst_port"), Number: int32Ptr(2), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_UINT32.Enum()},
					{Name: strPtr("bytes"), Number: int32Ptr(3), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum()},
					{Name: strPtr("alerted"), Number: int32Ptr(4), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_BOOL.Enum()},
					{Name: strPtr("ts_micros"), Number: int32Ptr(5), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_INT64.Enum()},
					{Name: strPtr("ts_proto"), Number: int32Ptr(6), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: strPtr(tsFullName)},
				},
			},
		},
	}

	files, err := protodesc.NewFiles(&descriptorpb.FileDescriptorSet{
		File: []*descriptorpb.FileDescriptorProto{
			protodesc.ToFileDescriptorProto(tsFile),
			fdp,
		},
	})
	if err != nil {
		t.Fatalf("protodesc.NewFiles failed: %v", err)
	}
	desc, err := files.FindDescriptorByName("FlowMsg")
	if err != nil {
		t.Fatalf("FindDescriptorByName failed: %v", err)
	}
	return desc.(protoreflect.MessageDescriptor)
}

func strPtr(s string) *string { return &s }
func int32Ptr(i int32) *int32 { return &i }

type protoTestEntity struct {
	entity.BaseEntity
	SrcIP    string  `bigquery:"src_ip,nullable"`
	DstPort  int     `bigquery:"dst_port"`
	Bytes    int64   `bq:"bytes,omitempty"`
	Alerted  bool    `json:"alerted,omitempty"`
	TSMicros int64   `bigquery:"ts_micros" castTo:"timestamp"`
	TSProto  int64   `bigquery:"ts_proto" castTo:"timestamp"`
	SkipMe   *string `bigquery:"-"`
}

func (e *protoTestEntity) TABLE() string { return "flow-test" }
func (e *protoTestEntity) KEY() string   { return "flow-test" }

func TestEntityToProto(t *testing.T) {
	md := makeTestMessageDescriptor(t)
	ent := &protoTestEntity{
		SrcIP:    "10.0.0.1",
		DstPort:  443,
		Bytes:    1024,
		Alerted:  true,
		TSMicros: 1700000000123,
		TSProto:  1700000000456,
	}

	dm, err := entityToProto(md, ent)
	if err != nil {
		t.Fatalf("entityToProto failed: %v", err)
	}
	fields := md.Fields()
	if got := dm.Get(fields.ByName("src_ip")).String(); got != "10.0.0.1" {
		t.Errorf("src_ip = %q, want 10.0.0.1", got)
	}
	if got := dm.Get(fields.ByName("dst_port")).Uint(); got != 443 {
		t.Errorf("dst_port = %d, want 443", got)
	}
	if got := dm.Get(fields.ByName("bytes")).Int(); got != 1024 {
		t.Errorf("bytes = %d, want 1024", got)
	}
	if got := dm.Get(fields.ByName("alerted")).Bool(); !got {
		t.Errorf("alerted = false, want true")
	}
	if got := dm.Get(fields.ByName("ts_micros")).Int(); got != 1700000000123000 {
		t.Errorf("ts_micros = %d, want 1700000000123000", got)
	}
	tsMsg := dm.Get(fields.ByName("ts_proto")).Message()
	if got := tsMsg.Get(tsMsg.Descriptor().Fields().ByName("seconds")).Int(); got != 1700000000 {
		t.Errorf("ts_proto.seconds = %d, want 1700000000", got)
	}

	// Negative value into uint32 field must fail rather than wrap around.
	bad := &protoTestEntity{DstPort: -1}
	if _, err := entityToProto(md, bad); err == nil {
		t.Fatal("expected error for negative uint32 value")
	}
}

func TestWithBackoff(t *testing.T) {
	var calls atomic.Int32
	err := withBackoff(t.Context(), 3, time.Millisecond, func(ctx context.Context) error {
		if calls.Add(1) < 3 {
			return errors.New("transient")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("expected eventual success, got %v", err)
	}
	if calls.Load() != 3 {
		t.Fatalf("expected 3 attempts, got %d", calls.Load())
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err = withBackoff(ctx, 3, time.Second, func(ctx context.Context) error {
		return errors.New("transient")
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}
