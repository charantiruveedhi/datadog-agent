// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2016-present Datadog, Inc.

package stats

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/otel/metric/noop"
	semconv "go.opentelemetry.io/otel/semconv/v1.17.0"

	"github.com/DataDog/datadog-agent/pkg/opentelemetry-mapping-go/otlp/attributes"
	"github.com/DataDog/datadog-agent/pkg/trace/config"
	corestats "github.com/DataDog/datadog-agent/pkg/trace/stats"
)

// TestNativeOTelPathWithRealisticAttributes builds OTel spans with Iterable-like
// resource/span attributes (collector.type, kube_*, peer.db.system, HTTP, Redis)
// and verifies NativeSpans produce the same flushed APM stats shape as expected
// service/operation/resource/peer tags.
func TestNativeOTelPathWithRealisticAttributes(t *testing.T) {
	set := componenttest.NewNopTelemetrySettings()
	set.MeterProvider = noop.NewMeterProvider()
	attributesTranslator, err := attributes.NewTranslator(set)
	require.NoError(t, err)

	conf := config.New()
	conf.Hostname = "i-stg-host"
	conf.DefaultEnv = "stg"
	conf.OTLPReceiver.AttributesTranslator = attributesTranslator
	conf.ComputeStatsBySpanKind = true
	conf.PeerTagsAggregation = true
	conf.Features["enable_otlp_compute_top_level_by_span_kind"] = struct{}{}
	// Keep OperationAndResourceNameV2 disabled to match Iterable daemonset gate.
	conf.Features["disable_operation_and_resource_name_logic_v2"] = struct{}{}

	start := time.Now().Add(-time.Second)
	end := time.Now()

	traces := ptrace.NewTraces()

	// Server root span — scrolls-like HTTP request
	rs0 := traces.ResourceSpans().AppendEmpty()
	res0 := rs0.Resource().Attributes()
	res0.PutStr(string(semconv.ServiceNameKey), "scrolls")
	res0.PutStr("deployment.environment", "stg")
	res0.PutStr("collector.type", "daemonset")
	res0.PutStr("kube_cluster_name", "us-stg")
	res0.PutStr("k8s.cluster.name", "us-stg")
	res0.PutStr("cloud.region", "us-west-2")
	res0.PutStr("team", "user-data-infra")
	res0.PutStr(string(semconv.HostNameKey), "ip-10-20-14-81.us-west-2.compute.internal")
	ss0 := rs0.ScopeSpans().AppendEmpty()
	ss0.Scope().SetName("io.opentelemetry.netty-4.1")
	s0 := ss0.Spans().AppendEmpty()
	s0.SetTraceID(testTraceID)
	s0.SetSpanID(testSpanID1)
	s0.SetName("GET")
	s0.SetKind(ptrace.SpanKindServer)
	s0.SetStartTimestamp(pcommon.NewTimestampFromTime(start))
	s0.SetEndTimestamp(pcommon.NewTimestampFromTime(end))
	s0.Attributes().PutStr(string(semconv.HTTPMethodKey), "GET")
	s0.Attributes().PutStr(string(semconv.HTTPRouteKey), "/api/scrolls/{id}")
	s0.Attributes().PutInt(string(semconv.HTTPStatusCodeKey), 200)

	// Client Redis child — peer tags for aggregation
	rs1 := traces.ResourceSpans().AppendEmpty()
	res1 := rs1.Resource().Attributes()
	res1.PutStr(string(semconv.ServiceNameKey), "scrolls")
	res1.PutStr("deployment.environment", "stg")
	res1.PutStr("collector.type", "daemonset")
	res1.PutStr("kube_cluster_name", "us-stg")
	ss1 := rs1.ScopeSpans().AppendEmpty()
	ss1.Scope().SetName("io.opentelemetry.lettuce-5.1")
	s1 := ss1.Spans().AppendEmpty()
	s1.SetTraceID(testTraceID)
	s1.SetSpanID(testSpanID2)
	s1.SetParentSpanID(testSpanID1)
	s1.SetName("GET")
	s1.SetKind(ptrace.SpanKindClient)
	s1.SetStartTimestamp(pcommon.NewTimestampFromTime(start))
	s1.SetEndTimestamp(pcommon.NewTimestampFromTime(end))
	s1.Attributes().PutStr(string(semconv.DBSystemKey), "redis")
	s1.Attributes().PutStr(string(semconv.DBStatementKey), "GET uuid-mappings")
	s1.Attributes().PutStr(string(semconv.NetPeerNameKey), "uuid-mappings-0001-001.uuid-mappings.zyswcf.usw2.cache.amazonaws.com")
	s1.Attributes().PutInt(string(semconv.NetPeerPortKey), 6379)

	inputs := OTLPTracesToConcentratorInputs(traces, conf, nil, conf.ConfiguredPeerTags())
	require.NotEmpty(t, inputs)

	var nativeCount int
	for _, in := range inputs {
		assert.Empty(t, in.Traces, "should use NativeSpans path, not pb.Span Traces")
		nativeCount += len(in.NativeSpans)
		for _, ns := range in.NativeSpans {
			require.NotNil(t, ns.StatSpan)
			assert.Equal(t, "stg", ns.Env)
		}
	}
	require.Equal(t, 2, nativeCount, "server + client spans should both produce stats")

	concentrator := newTestConcentratorWithCfg(time.Now(), conf)
	for _, in := range inputs {
		concentrator.Add(in)
	}
	statsPayload := concentrator.Flush(true)
	require.NotNil(t, statsPayload)
	require.NotEmpty(t, statsPayload.Stats)

	foundServer, foundClient := false, false
	for _, payload := range statsPayload.Stats {
		assert.Equal(t, "stg", payload.Env)
		for _, bucket := range payload.Stats {
			for _, st := range bucket.Stats {
				t.Logf("stat service=%s name=%s resource=%s kind=%s peer=%v", st.Service, st.Name, st.Resource, st.SpanKind, st.PeerTags)
				switch {
				case st.SpanKind == "server":
					foundServer = true
					assert.Equal(t, "scrolls", st.Service)
					assert.NotEmpty(t, st.Name)
					assert.NotEmpty(t, st.Resource)
				case st.SpanKind == "client":
					foundClient = true
					assert.Equal(t, "scrolls", st.Service)
					assert.NotEmpty(t, st.Name)
					assert.NotEmpty(t, st.PeerTags, "client redis span should carry peer tags")
				}
			}
		}
	}
	assert.True(t, foundServer, "expected server span stats")
	assert.True(t, foundClient, "expected client/redis span stats with peer tags")
}

// TestNativeSpansPreferOverTraces ensures Concentrator.Add uses NativeSpans when set.
func TestNativeSpansPreferOverTraces(t *testing.T) {
	conf := config.New()
	conf.Hostname = "host"
	conf.DefaultEnv = "stg"
	conf.ComputeStatsBySpanKind = true

	sc := corestats.NewSpanConcentrator(&corestats.SpanConcentratorConfig{
		ComputeStatsBySpanKind: true,
		BucketInterval:         conf.BucketInterval.Nanoseconds(),
	}, time.Now())

	statSpan, ok := sc.NewStatSpanFromNative(corestats.NativeStatSpanInput{
		Service:    "api-bulkupdate",
		Resource:   "POST /bulkUpdate",
		Name:       "servlet.request",
		Type:       "web",
		SpanKind:   "server",
		IsTopLevel: true,
		Start:      time.Now().Add(-time.Millisecond).UnixNano(),
		Duration:   int64(time.Millisecond),
	})
	require.True(t, ok)

	concentrator := newTestConcentratorWithCfg(time.Now(), conf)
	concentrator.Add(corestats.Input{
		NativeSpans: []corestats.NativeOTelSpan{{
			StatSpan: statSpan,
			Env:      "stg",
			Hostname: "host",
			Weight:   1,
			IsRoot:   true,
		}},
	})
	payload := concentrator.Flush(true)
	require.NotEmpty(t, payload.Stats)
	require.NotEmpty(t, payload.Stats[0].Stats)
	require.NotEmpty(t, payload.Stats[0].Stats[0].Stats)
	assert.Equal(t, "api-bulkupdate", payload.Stats[0].Stats[0].Stats[0].Service)
	assert.Equal(t, "POST /bulkUpdate", payload.Stats[0].Stats[0].Stats[0].Resource)
}
