//go:build integration

package app

import (
	"context"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// exporter is a program traced with the standard library, which sends as this caller. flush fails when an answer was
// not one the library takes.
func (g *taking) exporter(credential string, compression otlptracehttp.Compression) (tracer trace.Tracer, flush func()) {
	g.t.Helper()
	to, err := otlptracehttp.New(g.t.Context(), otlptracehttp.WithEndpointURL(g.base+"/saga/v1/otlp/v1/traces"), otlptracehttp.WithCompression(compression),
		otlptracehttp.WithHeaders(map[string]string{"Authorization": "Bearer " + credential}))
	require.NoError(g.t, err)
	p := sdk.NewTracerProvider(sdk.WithBatcher(to), sdk.WithResource(resource.NewSchemaless(attribute.String("service.name", "shop"),
		attribute.String("user.id", "usr_other"))))
	g.t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p.Tracer("shop"), func() {
		g.t.Helper()
		require.NoError(g.t, p.ForceFlush(g.t.Context()))
	}
}

func TestOTLP_StandardLibraryExport(t *testing.T) {
	g := takeFrom(t)
	alice, bob := ids.New("usr"), ids.New("usr")
	hers, flush := g.exporter(g.user(alice), otlptracehttp.GzipCompression)
	ctx, root := hers.Start(t.Context(), "answer a customer", trace.WithAttributes(attribute.String("gen_ai.operation.name", "invoke_agent"),
		attribute.String("gen_ai.agent.name", "helper"), attribute.String("http.url", "https://shop.test/?q=hidden")))
	_, call := hers.Start(ctx, "chat gpt", trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(attribute.String("gen_ai.operation.name", "chat"),
		attribute.String("gen_ai.provider.name", "openai"), attribute.String("gen_ai.request.model", "gpt"), attribute.String("gen_ai.response.model", "gpt-1"),
		attribute.Int("gen_ai.usage.input_tokens", 100), attribute.Int("gen_ai.usage.cache_read.input_tokens", 40), attribute.Int("gen_ai.usage.output_tokens", 7),
		attribute.String("gen_ai.input.messages", `[{"role":"user","content":"hidden ada@example.test"}]`),
		attribute.String("gen_ai.output.messages", `[{"role":"assistant","content":"hidden answer"}]`), attribute.String("session.id", "ses")))
	call.SetStatus(codes.Error, "hidden")
	call.End()
	root.End()
	flush()
	g.written("answer a customer")

	id := root.SpanContext()
	// Another user who knows the trace sends into it, and gets the same answer as for a trace of their own.
	his, flushHis := g.exporter(g.user(bob), otlptracehttp.NoCompression)
	known := trace.ContextWithRemoteSpanContext(t.Context(), id)
	_, into := his.Start(known, "of bob in hers")
	into.End()
	_, own := his.Start(t.Context(), "of bob")
	own.End()
	flushHis()
	g.written("of bob")
	// A server that uses the other door cannot take the place of a span of hers.
	now := time.Now().UTC().Format(time.RFC3339)
	status, body := g.post(g.issuer.Key(t, "saga.ingest"), "/saga/v1/spans", m{"spans": []m{{"trace": id.TraceID().String(), "span": id.SpanID().String(),
		"kind": "tool", "name": "in its place", "at": now, "ms": 1, "status": "ok"},
		{"trace": "tr", "span": "a", "kind": "tool", "name": "of the server", "at": now, "ms": 1, "status": "ok"}}})
	require.Equal(t, 202, status, body)
	g.written("of the server")

	trace, other := id.TraceID().String(), own.SpanContext().TraceID().String()
	require.ElementsMatch(t, []string{
		"answer a customer//agent//////0/0/0/ok/{'agent_name':'helper','left_out':'1','operation_name':'invoke_agent','service_name':'shop'}//",
		"chat gpt/" + id.SpanID().String() + "/custom/openai/gpt/gpt-1/ses//60/40/7/error/{'operation_name':'chat','service_name':'shop'}/" +
			`[{"role":"user","content":"hidden [email]"}]/[{"role":"assistant","content":"hidden answer"}]`,
	}, g.one(t, "SELECT concat(name, '/', parent, '/', kind, '/', provider, '/', model_name, '/', model, '/', session, '/', code, '/', toString(input_token), '/',"+
		" toString(cached_input_token), '/', toString(output_token), '/', status, '/', toString(CAST(arraySort(CAST(meta, 'Array(Tuple(String, String))')),"+
		" 'Map(String, String)')), '/', input, '/', output) FROM {saga}.span FINAL WHERE trace = '"+trace+"'"))
	require.Equal(t, []string{"otlp " + alice + " u:" + alice}, g.one(t, "SELECT DISTINCT concat(source, ' ', user, ' ', owner) FROM {saga}.span FINAL WHERE trace = '"+trace+"'"))
	require.Equal(t, []string{"otlp " + bob}, g.one(t, "SELECT concat(source, ' ', user) FROM {saga}.span FINAL WHERE trace = '"+other+"'"))
	// The library's own numbers are on its span and not in the totals, which hold what Huginn measured.
	require.Equal(t, []string{"2 " + alice + " answer a customer 0 0"}, g.one(t, "SELECT concat(toString(spans), ' ', user, ' ', root_name, ' ',"+
		" toString(input_token), ' ', toString(output_token)) FROM {saga}.trace FINAL WHERE trace = '"+trace+"'"))

	log := g.stop()
	for _, not := range []string{"hidden", "ada@", "usr_other", "in hers", trace} {
		require.NotContains(t, log, not)
	}
	require.Contains(t, log, "ingest.record_refused")
	g.noSecretIn(t, log)
}
