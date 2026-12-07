package neo4j_tracing

import (
	"errors"

	"github.com/neo4j/neo4j-go-driver/v6/neo4j"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"go.opentelemetry.io/otel/trace"
)

const tracerName = "github.com/collibra/go-neo4j-tracing"
const serviceID = "neo4j"

func spanName(operation string) string {
	return serviceID + "." + operation
}

func setClientSpanAttributes(span trace.Span, operation, dbNamespace, serverAddress string) {
	if !span.IsRecording() {
		return
	}

	span.SetAttributes(append(baseAttributes(dbNamespace, serverAddress), semconv.DBOperationName(operation))...)
}

func endSpan(span trace.Span, err error) {
	if err != nil && span.IsRecording() {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		span.SetAttributes(errorAttributes(err)...)
	}

	span.End()
}

// errorAttributes uses the Neo4j status code for both attributes because the semantic conventions
// require error.type to match db.response.status_code when a status code is available.
func errorAttributes(err error) []attribute.KeyValue {
	if code, isNeo4jError := neo4jStatusCode(err); isNeo4jError {
		return []attribute.KeyValue{semconv.ErrorTypeKey.String(code), semconv.DBResponseStatusCode(code)}
	}

	return []attribute.KeyValue{semconv.ErrorType(err)}
}

// neo4jStatusCode reports the status code of the last server error behind a retry-exhausted
// transaction, because that error is the reason the retries stopped.
func neo4jStatusCode(err error) (string, bool) {
	if executionLimit, isRetryExhausted := errors.AsType[*neo4j.TransactionExecutionLimit](err); isRetryExhausted && len(executionLimit.Errors) > 0 {
		return neo4jStatusCode(executionLimit.Errors[len(executionLimit.Errors)-1])
	}

	if neo4jError, isNeo4jError := errors.AsType[*neo4j.Neo4jError](err); isNeo4jError {
		return neo4jError.Code, true
	}

	return "", false
}
