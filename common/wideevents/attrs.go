package wideevents

import (
	"encoding/json"
	"fmt"
	"strings"

	"go.opentelemetry.io/otel/attribute"
)

// stringSliceAttr records a []string as a native OTEL slice attribute.
func stringSliceAttr(key string, values []string) attribute.KeyValue {
	vals := make([]attribute.Value, len(values))
	for i, v := range values {
		vals[i] = attribute.StringValue(v)
	}
	return attribute.Slice(key, vals...)
}

// stringMapAttr records a map[string]string as a native OTEL map attribute.
func stringMapAttr(key string, m map[string]string) attribute.KeyValue {
	kvs := make([]attribute.KeyValue, 0, len(m))
	for k, v := range m {
		kvs = append(kvs, attribute.String(k, v))
	}
	return attribute.Map(key, kvs...)
}

// jsonAttr records v as a compact JSON string under key rather than a nested structure, so the
// logging / ingestion layer keeps one low-cardinality field (e.g. details) instead of flattening
// into a dynamic key per leaf path. Used for composite fields (maps/slices/whole objects).
func jsonAttr(key string, v any) attribute.KeyValue {
	if b, err := json.Marshal(v); err == nil {
		return attribute.String(key, string(b))
	}
	return attribute.String(key, fmt.Sprintf("%v", v))
}

// errorMessage returns err's message, cut to a size that is safe to store in one field.
func errorMessage(err error) string {
	msg := err.Error()
	return strings.ToValidUTF8(msg[:min(len(msg), 512)], "")
}
