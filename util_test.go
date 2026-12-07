package neo4j_tracing

import (
	"errors"
	"fmt"
	"testing"

	"github.com/neo4j/neo4j-go-driver/v6/neo4j"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"go.opentelemetry.io/otel/trace"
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

const testServerAddress = "db.example"

func recordedSpans(t *testing.T) (*tracetest.SpanRecorder, trace.Tracer) {
	t.Helper()

	spanRecorder := tracetest.NewSpanRecorder()

	return spanRecorder, sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spanRecorder)).Tracer(tracerName)
}

func spanNamed(t *testing.T, spanRecorder *tracetest.SpanRecorder, name string) sdktrace.ReadOnlySpan {
	t.Helper()

	for _, span := range spanRecorder.Ended() {
		if span.Name() == name {
			return span
		}
	}

	require.FailNow(t, "span not found", name)

	return nil
}

func assertClientSpanAttributes(t *testing.T, span sdktrace.ReadOnlySpan, operation, dbNamespace string) {
	t.Helper()

	assert.Contains(t, span.Attributes(), semconv.DBSystemNameNeo4j)
	assert.Contains(t, span.Attributes(), semconv.DBOperationName(operation))
	assert.Contains(t, span.Attributes(), semconv.ServerAddress(testServerAddress))

	if dbNamespace == "" {
		assertNoAttribute(t, span, semconv.DBNamespaceKey)

		return
	}

	assert.Contains(t, span.Attributes(), semconv.DBNamespace(dbNamespace))
}

func assertNoAttribute(t *testing.T, span sdktrace.ReadOnlySpan, key attribute.Key) {
	t.Helper()

	for _, keyValue := range span.Attributes() {
		assert.NotEqual(t, key, keyValue.Key)
	}
}

func TestSetClientSpanAttributes_omitsEmptyNamespaceAndServerAddress(t *testing.T) {
	spanRecorder, tracer := recordedSpans(t)
	_, span := tracer.Start(t.Context(), "test")

	setClientSpanAttributes(span, "Run", "", "")
	span.End()

	ended := spanRecorder.Ended()[0]
	assert.ElementsMatch(t, []attribute.KeyValue{semconv.DBSystemNameNeo4j, semconv.DBOperationName("Run")}, ended.Attributes())
}

func TestEndSpan_recordsNeo4jStatusCodeAsErrorTypeAndResponseStatusCode(t *testing.T) {
	spanRecorder, tracer := recordedSpans(t)
	_, span := tracer.Start(t.Context(), "test")
	neo4jError := &neo4j.Neo4jError{Code: "Neo.ClientError.Statement.SyntaxError", Msg: "invalid"}

	endSpan(span, fmt.Errorf("running query: %w", neo4jError))

	ended := spanRecorder.Ended()[0]
	assert.Contains(t, ended.Attributes(), semconv.ErrorTypeKey.String("Neo.ClientError.Statement.SyntaxError"))
	assert.Contains(t, ended.Attributes(), semconv.DBResponseStatusCode("Neo.ClientError.Statement.SyntaxError"))
	assert.Equal(t, codes.Error, ended.Status().Code)
}

func TestEndSpan_recordsGoErrorTypeWithoutResponseStatusCode(t *testing.T) {
	spanRecorder, tracer := recordedSpans(t)
	_, span := tracer.Start(t.Context(), "test")

	endSpan(span, errors.New("boom"))

	ended := spanRecorder.Ended()[0]
	assert.Contains(t, ended.Attributes(), semconv.ErrorTypeKey.String("*errors.errorString"))
	assertNoAttribute(t, ended, semconv.DBResponseStatusCodeKey)
}

func TestEndSpan_addsNoErrorAttributesOnSuccess(t *testing.T) {
	spanRecorder, tracer := recordedSpans(t)
	_, span := tracer.Start(t.Context(), "test")

	endSpan(span, nil)

	ended := spanRecorder.Ended()[0]
	assertNoAttribute(t, ended, semconv.ErrorTypeKey)
	assert.Equal(t, codes.Unset, ended.Status().Code)
}

func TestSpans_carrySemanticConventionAttributes(t *testing.T) {
	t.Run("driver operations", func(t *testing.T) {
		spanRecorder, tracer := recordedSpans(t)
		driverTracer := &DriverTracer{Driver: &mockDriver{}, tracer: tracer, serverAddress: testServerAddress}

		require.NoError(t, driverTracer.VerifyConnectivity(t.Context()))

		assertClientSpanAttributes(t, spanNamed(t, spanRecorder, "neo4j.VerifyConnectivity"), "VerifyConnectivity", "")
	})

	t.Run("session run", func(t *testing.T) {
		spanRecorder, tracer := recordedSpans(t)
		sessionTracer := &SessionTracer{
			Session: &mockSession{}, tracer: tracer, serverAddress: testServerAddress,
			attributes: SessionAttributes{DatabaseName: "orders"},
		}

		_, err := sessionTracer.Run(t.Context(), "RETURN 1", nil)
		require.NoError(t, err)

		span := spanNamed(t, spanRecorder, "neo4j.Run")
		assertClientSpanAttributes(t, span, "Run", "orders")
		assert.Contains(t, span.Attributes(), semconv.DBQueryText("RETURN 1"))
	})

	t.Run("session execute", func(t *testing.T) {
		spanRecorder, tracer := recordedSpans(t)
		sessionTracer := &SessionTracer{
			Session: &mockSession{}, tracer: tracer, serverAddress: testServerAddress,
			attributes: SessionAttributes{DatabaseName: "orders"},
		}

		_, err := sessionTracer.ExecuteRead(t.Context(), func(neo4j.ManagedTransaction) (any, error) { return nil, nil })
		require.NoError(t, err)

		assertClientSpanAttributes(t, spanNamed(t, spanRecorder, "neo4j.ExecuteRead"), "ExecuteRead", "orders")
	})

	t.Run("begin transaction, run, commit and rollback", func(t *testing.T) {
		spanRecorder, tracer := recordedSpans(t)
		sessionTracer := &SessionTracer{
			Session: &mockSession{}, tracer: tracer, serverAddress: testServerAddress,
			attributes: SessionAttributes{DatabaseName: "orders"},
		}

		transaction, err := sessionTracer.BeginTransaction(t.Context())
		require.NoError(t, err)

		_, err = transaction.Run(t.Context(), "RETURN 1", nil)
		require.NoError(t, err)
		require.NoError(t, transaction.Commit(t.Context()))
		require.NoError(t, transaction.Rollback(t.Context()))

		for _, operation := range []string{"BeginTransaction", "Run", "Commit", "Rollback"} {
			assertClientSpanAttributes(t, spanNamed(t, spanRecorder, "neo4j."+operation), operation, "orders")
		}
	})

	t.Run("managed transaction run", func(t *testing.T) {
		spanRecorder, tracer := recordedSpans(t)
		transactionTracer := NewManagedTransactionTracer(t.Context(), &mockManagedTransaction{}, tracer,
			WithTransactionDBNamespace("orders"), WithTransactionServerAddress(testServerAddress))

		_, err := transactionTracer.Run(t.Context(), "RETURN 1", nil)
		require.NoError(t, err)

		assertClientSpanAttributes(t, spanNamed(t, spanRecorder, "neo4j.Run"), "Run", "orders")
	})
}
