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

	attrs := make([]attribute.KeyValue, 0, 4)
	attrs = append(attrs, semconv.DBSystemNameNeo4j, semconv.DBOperationName(operation))

	if dbNamespace != "" {
		attrs = append(attrs, semconv.DBNamespace(dbNamespace))
	}

	if serverAddress != "" {
		attrs = append(attrs, semconv.ServerAddress(serverAddress))
	}

	span.SetAttributes(attrs...)
}

func endSpan(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		span.SetAttributes(errorAttributes(err)...)
	}

	span.End()
}

func errorAttributes(err error) []attribute.KeyValue {
	attrs := []attribute.KeyValue{attribute.String(attrErrorType, errorType(err))}

	if code, isNeo4jError := neo4jStatusCode(err); isNeo4jError {
		attrs = append(attrs, semconv.DBResponseStatusCode(code))
	}

	return attrs
}

// errorType prefers the Neo4j status code (for example Neo.ClientError.Statement.SyntaxError)
// because it is a small, stable set, unlike Go error type names.
func errorType(err error) string {
	if err == nil {
		return ""
	}

	if code, isNeo4jError := neo4jStatusCode(err); isNeo4jError {
		return code
	}

	return semconv.ErrorType(err).Value.AsString()
}

func neo4jStatusCode(err error) (string, bool) {
	var neo4jError *neo4j.Neo4jError
	if errors.As(err, &neo4jError) {
		return neo4jError.Code, true
	}

	return "", false
}
