// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2016-present Datadog, Inc.

package stats

import (
	"slices"
	"time"

	"github.com/DataDog/datadog-agent/pkg/obfuscate"
	"github.com/DataDog/datadog-agent/pkg/trace/log"
	"github.com/DataDog/datadog-agent/pkg/trace/transform"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/DataDog/datadog-agent/pkg/trace/config"
	"github.com/DataDog/datadog-agent/pkg/trace/traceutil"
)

// chunkKey is used to group spans that share aggregation metadata (env/host/version/cid).
type chunkKey struct {
	traceIDUInt64 uint64
	env           string
	version       string
	hostname      string
	cid           string
}

// OTLPTracesToConcentratorInputs converts eligible OTLP spans to Concentrator.Input.
// The converted Inputs only have the minimal number of fields for APM stats calculation and are only meant
// to be used in Concentrator.Add(). Do not use them for other purposes.
func OTLPTracesToConcentratorInputs(
	traces ptrace.Traces,
	conf *config.AgentConfig,
	containerTagKeys []string,
	peerTagKeys []string,
) []Input {
	return OTLPTracesToConcentratorInputsWithObfuscation(traces, conf, containerTagKeys, peerTagKeys, nil)
}

// OTLPTracesToConcentratorInputsWithObfuscation converts eligible OTLP spans to Concentrator Input.
// The converted Inputs only have the minimal number of fields for APM stats calculation and are only meant
// to be used in Concentrator.Add(). Do not use them for other purposes.
//
// OB-2985: builds StatSpans directly from OTel pdata via NewStatSpanFromOTel (NativeSpans on Input),
// avoiding per-span pb.Span Meta/Metrics map allocations that previously dominated GC CPU.
func OTLPTracesToConcentratorInputsWithObfuscation(
	traces ptrace.Traces,
	conf *config.AgentConfig,
	containerTagKeys []string,
	peerTagKeys []string,
	obfuscator *obfuscate.Obfuscator,
) []Input {
	spanByID, resByID, scopeByID := traceutil.IndexOTelSpans(traces)
	topLevelByKind := conf.HasFeature("enable_otlp_compute_top_level_by_span_kind")
	topLevelSpans := traceutil.GetTopLevelOTelSpans(spanByID, resByID, topLevelByKind)
	ignoreResNames := make(map[string]struct{})
	for _, resName := range conf.Ignore["resource"] {
		ignoreResNames[resName] = struct{}{}
	}

	// Temporary SpanConcentrator used only for NewStatSpanFromOTel eligibility checks.
	// Must match Concentrator's ComputeStatsBySpanKind so filtering is identical to the
	// old OtelSpanToDDSpanMinimal → NewStatSpanFromPB path.
	sc := NewSpanConcentrator(&SpanConcentratorConfig{
		ComputeStatsBySpanKind: conf.ComputeStatsBySpanKind,
		BucketInterval:         conf.BucketInterval.Nanoseconds(),
	}, time.Now())

	type nativeChunk struct {
		spans []NativeOTelSpan
	}
	chunks := make(map[chunkKey]*nativeChunk)
	containerTagsByID := make(map[string][]string)

	for spanID, otelspan := range spanByID {
		otelres := resByID[spanID]
		var resourceName string
		if transform.OperationAndResourceNameV2Enabled(conf) {
			resourceName = traceutil.GetOTelResourceV2(otelspan, otelres)
		} else {
			resourceName = traceutil.GetOTelResourceV1(otelspan, otelres)
		}
		if _, exists := ignoreResNames[resourceName]; exists {
			continue
		}

		env := transform.GetOTelEnv(otelspan, otelres, conf.OTLPReceiver.IgnoreMissingDatadogFields)
		hostname := transform.GetOTelHostname(otelspan, otelres, conf.OTLPReceiver.AttributesTranslator, conf.Hostname, conf.OTLPReceiver.IgnoreMissingDatadogFields)
		version := transform.GetOTelVersion(otelspan, otelres, conf.OTLPReceiver.IgnoreMissingDatadogFields)
		cid := transform.GetOTelContainerID(otelspan, otelres, conf.OTLPReceiver.IgnoreMissingDatadogFields)
		var ctags []string
		if cid != "" {
			ctags = traceutil.GetOTelContainerTags(otelres.Attributes(), containerTagKeys)
			if conf.ContainerTags != nil {
				tags, err := conf.ContainerTags(cid)
				if err != nil {
					log.Debugf("Failed to get container tags for container %q: %v", cid, err)
				} else {
					log.Tracef("Getting container tags for ID %q: %v", cid, tags)
					ctags = append(ctags, tags...)
				}
			}
			if ctags != nil {
				// Make sure container tags are sorted per APM stats intake requirement
				if !slices.IsSorted(ctags) {
					slices.Sort(ctags)
				}
				containerTagsByID[cid] = ctags
			}
		}

		_, isTop := topLevelSpans[spanID]
		statSpan, ok := sc.NewStatSpanFromOTel(otelspan, otelres, scopeByID[spanID], isTop, topLevelByKind, conf, peerTagKeys)
		if !ok {
			continue
		}
		if obfuscator != nil {
			obfuscateStatSpanForConcentrator(obfuscator, statSpan, conf, otelspan, otelres)
		}

		ckey := chunkKey{
			traceIDUInt64: traceutil.OTelTraceIDToUint64(otelspan.TraceID()),
			env:           env,
			version:       version,
			hostname:      hostname,
			cid:           cid,
		}
		chunk, ok := chunks[ckey]
		if !ok {
			chunk = &nativeChunk{}
			chunks[ckey] = chunk
		}
		chunk.spans = append(chunk.spans, NativeOTelSpan{
			StatSpan: statSpan,
			Env:      env,
			Hostname: hostname,
			Version:  version,
			Weight:   1, // OTel minimal path never copies _sample_rate into Metrics; weight is always 1
		})
	}

	inputs := make([]Input, 0, len(chunks))
	for ckey, chunk := range chunks {
		inputs = append(inputs, Input{
			NativeSpans:   chunk.spans,
			ContainerID:   ckey.cid,
			ContainerTags: containerTagsByID[ckey.cid],
		})
	}
	return inputs
}

// obfuscateStatSpanForConcentrator obfuscates the StatSpan resource string for stats aggregation.
// Unlike obfuscateSpanForConcentrator, this does not allocate a pb.Span Meta map.
func obfuscateStatSpanForConcentrator(o *obfuscate.Obfuscator, s *StatSpan, conf *config.AgentConfig, otelspan ptrace.Span, otelres pcommon.Resource) {
	switch s.typ {
	case "sql", "cassandra":
		if s.resource == "" {
			return
		}
		dbms := traceutil.GetOTelAttrFromEitherMap(otelspan.Attributes(), otelres.Attributes(), true, transform.TagDBMS)
		oq, err := o.ObfuscateSQLStringForDBMS(s.resource, dbms)
		if err != nil {
			log.Debugf("Error parsing SQL query: %v. Resource: %q", err, s.resource)
			s.resource = transform.TextNonParsable
			return
		}
		s.resource = oq.Query
	case "redis":
		s.resource = o.QuantizeRedisString(s.resource)
		// Meta-level redis.raw_command obfuscation is skipped: it does not affect APM stats aggregation.
		_ = conf
	}
}

// newTestObfuscator creates a new obfuscator for testing
func newTestObfuscator(conf *config.AgentConfig) *obfuscate.Obfuscator {
	oconf := conf.Obfuscation.Export(conf)
	oconf.Redis.Enabled = true
	o := obfuscate.NewObfuscator(oconf)
	return o
}
