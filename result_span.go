package neo4j_tracing

import (
	"net"
	"strconv"

	"github.com/neo4j/neo4j-go-driver/v6/neo4j"
	"go.opentelemetry.io/otel/attribute"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"go.opentelemetry.io/otel/trace"
)

const (
	resultAbandonedAttrKey            = "db.neo4j.result.abandoned"
	queryTypeAttrKey                  = "db.neo4j.query.type"
	availableAfterAttrKey             = "db.neo4j.result.available_after_ms"
	consumedAfterAttrKey              = "db.neo4j.result.consumed_after_ms"
	notificationEventName             = "neo4j.notification"
	notificationStatusAttrKey         = "db.neo4j.notification.status"
	notificationSeverityAttrKey       = "db.neo4j.notification.severity"
	notificationClassificationAttrKey = "db.neo4j.notification.classification"
	notificationDescriptionAttrKey    = "db.neo4j.notification.description"
)

func (r *ResultTracer) isQuerySpanRecording() bool {
	return r.querySpan != nil && r.querySpan.IsRecording()
}

func (r *ResultTracer) endQuerySpan(summary neo4j.ResultSummary, err error) {
	if r.isFinished {
		return
	}

	r.isFinished = true

	if r.querySpan == nil {
		return
	}

	if err == nil && r.querySpan.IsRecording() {
		r.querySpan.SetAttributes(semconv.DBResponseReturnedRows(r.rowCount))
		setSummaryAttributes(r.querySpan, summary)
	}

	endSpan(r.querySpan, err)
}

// abandon ends the query span of a result the caller had not read to the end when the next query started or the owner closed.
func (r *ResultTracer) abandon() {
	if r.isFinished {
		return
	}

	r.isFinished = true

	if r.querySpan == nil {
		return
	}

	if r.querySpan.IsRecording() {
		r.querySpan.SetAttributes(attribute.Bool(resultAbandonedAttrKey, true), semconv.DBResponseReturnedRows(r.rowCount))
	}

	r.querySpan.End()
}

func setSummaryAttributes(span trace.Span, summary neo4j.ResultSummary) {
	if summary == nil {
		return
	}

	var attrs []attribute.KeyValue

	if queryType := summary.QueryType().String(); queryType != "" {
		attrs = append(attrs, attribute.String(queryTypeAttrKey, queryType))
	}

	if availableAfter := summary.ResultAvailableAfter(); availableAfter >= 0 {
		attrs = append(attrs, attribute.Int64(availableAfterAttrKey, availableAfter.Milliseconds()))
	}

	if consumedAfter := summary.ResultConsumedAfter(); consumedAfter >= 0 {
		attrs = append(attrs, attribute.Int64(consumedAfterAttrKey, consumedAfter.Milliseconds()))
	}

	if database := summary.Database(); database != nil && database.Name() != "" {
		attrs = append(attrs, semconv.DBNamespace(database.Name()))
	}

	if server := summary.Server(); server != nil {
		attrs = append(attrs, serverAttributes(server.Address())...)
	}

	span.SetAttributes(attrs...)

	for _, status := range summary.GqlStatusObjects() {
		if status.IsNotification() {
			span.AddEvent(notificationEventName, trace.WithAttributes(
				attribute.String(notificationStatusAttrKey, status.GqlStatus()),
				attribute.String(notificationSeverityAttrKey, status.RawSeverity()),
				attribute.String(notificationClassificationAttrKey, status.RawClassification()),
				attribute.String(notificationDescriptionAttrKey, status.StatusDescription()),
			))
		}
	}
}

func serverAttributes(address string) []attribute.KeyValue {
	if address == "" {
		return nil
	}

	host, portText, err := net.SplitHostPort(address)
	if err != nil {
		return []attribute.KeyValue{semconv.ServerAddress(address)}
	}

	port, err := strconv.Atoi(portText)
	if err != nil {
		return []attribute.KeyValue{semconv.ServerAddress(host)}
	}

	return []attribute.KeyValue{semconv.ServerAddress(host), semconv.ServerPort(port)}
}

// latestResult holds the newest result of a session or transaction. The driver buffers the previous
// result when the next query starts, so its span is ended then instead of being kept for as long as the owner lives.
type latestResult struct {
	result *ResultTracer
}

func (l *latestResult) replaceWith(next *ResultTracer) {
	l.abandon()
	l.result = next
}

func (l *latestResult) abandon() {
	if l.result == nil {
		return
	}

	l.result.abandon()
	l.result = nil
}
