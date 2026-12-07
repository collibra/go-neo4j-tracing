package neo4j_tracing

import (
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const tracerName = "github.com/collibra/go-neo4j-tracing"
const serviceID = "neo4j"

func spanName(operation string) string {
	return serviceID + "." + operation
}

func endSpan(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}

	span.End()
}
