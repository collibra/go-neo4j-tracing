package neo4j_tracing

import (
	"errors"
	"fmt"
	"testing"

	"github.com/neo4j/neo4j-go-driver/v6/neo4j"
	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
)

func Test_spanName(t *testing.T) {
	type args struct {
		operation string
	}

	tests := []struct {
		name string
		args args
		want string
	}{
		{
			name: "simple operation",
			args: args{operation: "Query"},
			want: "neo4j.Query",
		},
		{
			name: "empty operation",
			args: args{operation: ""},
			want: "neo4j.",
		},
		{
			name: "operation with spaces",
			args: args{operation: "Begin Transaction"},
			want: "neo4j.Begin Transaction",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := spanName(tt.args.operation); got != tt.want {
				t.Errorf("spanName() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestSetClientSpanAttributes_omitsEmptyNamespaceAndServerAddress(t *testing.T) {
	spanRecorder, tracer := newRecordingTracer(t)
	_, span := tracer.Start(t.Context(), "test")

	setClientSpanAttributes(span, "Run", "", "")
	span.End()

	ended := spanRecorder.Ended()[0]
	assert.ElementsMatch(t, []attribute.KeyValue{semconv.DBSystemNameNeo4j, semconv.DBOperationName("Run")}, ended.Attributes())
}

func TestEndSpan_recordsNeo4jStatusCodeAsErrorTypeAndResponseStatusCode(t *testing.T) {
	spanRecorder, tracer := newRecordingTracer(t)
	_, span := tracer.Start(t.Context(), "test")
	neo4jError := &neo4j.Neo4jError{Code: "Neo.ClientError.Statement.SyntaxError", Msg: "invalid"}

	endSpan(span, fmt.Errorf("running query: %w", neo4jError))

	ended := spanRecorder.Ended()[0]
	assert.Contains(t, ended.Attributes(), semconv.ErrorTypeKey.String("Neo.ClientError.Statement.SyntaxError"))
	assert.Contains(t, ended.Attributes(), semconv.DBResponseStatusCode("Neo.ClientError.Statement.SyntaxError"))
	assert.Equal(t, codes.Error, ended.Status().Code)
}

func TestEndSpan_recordsGoErrorTypeWithoutResponseStatusCode(t *testing.T) {
	spanRecorder, tracer := newRecordingTracer(t)
	_, span := tracer.Start(t.Context(), "test")

	endSpan(span, errors.New("boom"))

	ended := spanRecorder.Ended()[0]
	assert.Contains(t, ended.Attributes(), semconv.ErrorTypeKey.String("*errors.errorString"))
	assertNoAttribute(t, ended, semconv.DBResponseStatusCodeKey)
}

func TestEndSpan_addsNoErrorAttributesOnSuccess(t *testing.T) {
	spanRecorder, tracer := newRecordingTracer(t)
	_, span := tracer.Start(t.Context(), "test")

	endSpan(span, nil)

	ended := spanRecorder.Ended()[0]
	assertNoAttribute(t, ended, semconv.ErrorTypeKey)
	assert.Equal(t, codes.Unset, ended.Status().Code)
}
