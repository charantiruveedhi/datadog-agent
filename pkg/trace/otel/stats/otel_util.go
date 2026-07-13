// Unless explicitly stated otherwise all files in this repository are licensed
// under the Apache License Version 2.0.
// This product includes software developed at Datadog (https://www.datadoghq.com/).
// Copyright 2016-present Datadog, Inc.

// Package stats provides statistical utilities for the trace package.
package stats

import (
	"slices"
	"time"

	"github.com/DataDog/datadog-agent/pkg/obfuscate"
	"github.com/DataDog/datadog-agent/pkg/trace/config"
	"github.com/DataDog/datadog-agent/pkg/trace/log"
	"github.com/DataDog/datadog-agent/pkg/trace/semantics"
	"github.com/DataDog/datadog-agent/pkg/trace/stats"
	"github.com/DataDog/datadog-agent/pkg/trace/transform"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// chunkKey is used to group TraceChunks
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
) []stats.Input {
	return OTLPTracesToConcentratorInputsWithObfuscation(traces, conf, containerTagKeys, peerTagKeys, nil)
}

// OTLPTracesToConcentratorInputsWithObfuscation converts eligible OTLP spans to Concentrator Input.
// The converted Inputs only have the minimal number of fields for APM stats calculation and are only meant
// to be used in Concentrator.Add(). Do not use them for other purposes.
//
// OB-2985: builds StatSpans directly from OTel pdata via NewStatSpanFromNative (NativeSpans on Input),
// avoiding per-span pb.Span Meta/Metrics map allocations that previously dominated GC CPU.
func OTLPTracesToConcentratorInputsWithObfuscation(
	traces ptrace.Traces,
	conf *config.AgentConfig,
	containerTagKeys []string,
	peerTagKeys []string,
	obfuscator *obfuscate.Obfuscator,
) []stats.Input {
	spanByID, resByID, scopeByID := transform.IndexOTelSpans(traces)
	topLevelByKind := conf.HasFeature("enable_otlp_compute_top_level_by_span_kind")
	topLevelSpans := transform.GetTopLevelOTelSpans(spanByID, resByID, topLevelByKind)
	ignoreResNames := make(map[string]struct{})
	for _, resName := range conf.Ignore["resource"] {
		ignoreResNames[resName] = struct{}{}
	}

	sc := stats.NewSpanConcentrator(&stats.SpanConcentratorConfig{
		ComputeStatsBySpanKind: conf.ComputeStatsBySpanKind,
		BucketInterval:         conf.BucketInterval.Nanoseconds(),
	}, time.Now())

	additionalKeys := conf.ConfiguredSpanDerivedPrimaryTagKeys()

	type nativeChunk struct {
		spans []stats.NativeOTelSpan
	}
	chunks := make(map[chunkKey]*nativeChunk)
	containerTagsByID := make(map[string][]string)

	for spanID, otelspan := range spanByID {
		otelres := resByID[spanID]
		lib := scopeByID[spanID]
		spanAccessor := semantics.NewOTelSpanAccessor(otelspan.Attributes(), otelres.Attributes())

		var resourceName string
		if transform.OperationAndResourceNameV2Enabled(conf) {
			resourceName = transform.GetOTelResourceV2WithAccessor(otelspan, spanAccessor)
		} else {
			resourceName = transform.GetOTelResourceV1(otelspan, otelres)
		}
		if _, exists := ignoreResNames[resourceName]; exists {
			continue
		}

		env := transform.GetOTelEnv(otelspan, otelres)
		hostname := transform.GetOTelHostname(otelspan, otelres, conf.OTLPReceiver.AttributesTranslator, conf.Hostname)
		version := transform.GetOTelVersion(otelspan, otelres)
		var cid string
		if conf.HasFeature("enable_otlp_container_tags_v2") {
			cid = transform.GetOTelContainerID(otelspan, otelres)
		} else {
			cid = transform.GetOTelContainerOrPodID(otelspan, otelres)
		}
		var ctags []string
		if cid != "" {
			ctags = transform.GetOTelContainerTags(otelres.Attributes(), containerTagKeys)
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
				if !slices.IsSorted(ctags) {
					slices.Sort(ctags)
				}
				containerTagsByID[cid] = ctags
			}
		}

		_, isTop := topLevelSpans[spanID]
		native, ok := buildNativeStatSpan(sc, otelspan, otelres, lib, spanAccessor, isTop, topLevelByKind, conf, peerTagKeys, additionalKeys, obfuscator)
		if !ok {
			continue
		}

		ckey := chunkKey{
			traceIDUInt64: transform.OTelTraceIDToUint64(otelspan.TraceID()),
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
		chunk.spans = append(chunk.spans, stats.NativeOTelSpan{
			StatSpan:    native.statSpan,
			Env:         env,
			Hostname:    hostname,
			Version:     version,
			Weight:      1, // OTel minimal path never copies _sample_rate into Metrics
			BaseService: native.baseService,
			IsRoot:      otelspan.ParentSpanID() == pcommon.NewSpanIDEmpty(),
		})
	}

	inputs := make([]stats.Input, 0, len(chunks))
	for ckey, chunk := range chunks {
		inputs = append(inputs, stats.Input{
			NativeSpans:   chunk.spans,
			ContainerID:   ckey.cid,
			ContainerTags: containerTagsByID[ckey.cid],
		})
	}
	return inputs
}

type nativeBuildResult struct {
	statSpan    *stats.StatSpan
	baseService string
}

func buildNativeStatSpan(
	sc *stats.SpanConcentrator,
	otelspan ptrace.Span,
	otelres pcommon.Resource,
	lib pcommon.InstrumentationScope,
	spanAccessor semantics.Accessor,
	isTopLevel, topLevelByKind bool,
	conf *config.AgentConfig,
	peerTagKeys []string,
	additionalKeys []string,
	obfuscator *obfuscate.Obfuscator,
) (nativeBuildResult, bool) {
	spanKind := otelspan.Kind()
	sattr := otelspan.Attributes()
	rattr := otelres.Attributes()
	reg := semantics.DefaultRegistry()

	service := transform.GetOTelServiceWithAccessor(spanAccessor, true)
	var name, resource string
	if transform.OperationAndResourceNameV2Enabled(conf) {
		name = transform.GetOTelOperationNameV2WithAccessor(otelspan, spanAccessor)
		resource = transform.GetOTelResourceV2WithAccessor(otelspan, spanAccessor)
	} else {
		name = transform.GetOTelOperationNameV1(otelspan, otelres, lib, conf.OTLPReceiver.SpanNameAsResourceName, conf.OTLPReceiver.SpanNameRemappings, true)
		resource = transform.GetOTelResourceV1(otelspan, otelres)
	}

	var typ string
	if !conf.HasFeature("disable_receive_resource_spans_v2") {
		typ = transform.GetOTelSpanTypeWithAccessor(otelspan, spanAccessor)
	} else {
		typ = transform.LookupSemanticStringFromDualMaps(rattr, sattr, semantics.ConceptSpanType, true)
		if typ == "" {
			typ = transform.SpanKind2Type(otelspan, otelres)
		}
	}

	if obfuscator != nil {
		resource = obfuscateResourceString(obfuscator, typ, resource, conf, otelspan, otelres)
	}

	spanKindName := transform.OTelSpanKindName(spanKind)

	var errFlag int32
	if otelspan.Status().Code() == ptrace.StatusCodeError {
		errFlag = 1
	}

	var statusCode uint32
	if code, ok := semantics.LookupInt64(reg, spanAccessor, semantics.ConceptHTTPStatusCode); ok && code >= 0 {
		statusCode = uint32(code)
	}
	grpcStatusCode := semantics.LookupString(reg, spanAccessor, semantics.ConceptGRPCStatusCode)

	measured := false
	if v, ok := semantics.LookupInt64(reg, spanAccessor, semantics.ConceptDDMeasured); ok && v == 1 {
		measured = true
	} else if topLevelByKind && (spanKind == ptrace.SpanKindClient || spanKind == ptrace.SpanKindProducer) {
		measured = true
	}

	baseService := semantics.LookupString(reg, spanAccessor, semantics.ConceptDDBaseService)
	serviceSource := transform.GetOTelAttrFromEitherMap(sattr, rattr, false, "_dd.svc_src")

	peerVals := make(map[string]string, len(peerTagKeys))
	for _, peerTagKey := range peerTagKeys {
		if peerTagVal := transform.GetOTelAttrFromEitherMap(sattr, rattr, false, peerTagKey); peerTagVal != "" {
			peerVals[peerTagKey] = peerTagVal
		}
	}
	additionalVals := make(map[string]string, len(additionalKeys))
	for _, k := range additionalKeys {
		if v := transform.GetOTelAttrFromEitherMap(sattr, rattr, false, k); v != "" {
			additionalVals[k] = v
		}
	}

	statSpan, ok := sc.NewStatSpanFromNative(stats.NativeStatSpanInput{
		Service:                   service,
		Resource:                  resource,
		Name:                      name,
		Type:                      typ,
		ParentID:                  transform.OTelSpanIDToUint64(otelspan.ParentSpanID()),
		Start:                     int64(otelspan.StartTimestamp()),
		Duration:                  int64(otelspan.EndTimestamp()) - int64(otelspan.StartTimestamp()),
		Error:                     errFlag,
		SpanKind:                  spanKindName,
		ServiceSource:             serviceSource,
		StatusCode:                statusCode,
		GRPCStatusCode:            grpcStatusCode,
		IsTopLevel:                isTopLevel,
		Measured:                  measured,
		BaseService:               baseService,
		PeerTagKeys:               peerTagKeys,
		PeerTagValues:             peerVals,
		AdditionalMetricTagKeys:   additionalKeys,
		AdditionalMetricTagValues: additionalVals,
	})
	if !ok {
		return nativeBuildResult{}, false
	}
	return nativeBuildResult{statSpan: statSpan, baseService: baseService}, true
}

func obfuscateResourceString(o *obfuscate.Obfuscator, typ, resource string, conf *config.AgentConfig, otelspan ptrace.Span, otelres pcommon.Resource) string {
	switch typ {
	case "sql", "cassandra":
		if resource == "" {
			return resource
		}
		dbms := transform.GetOTelAttrFromEitherMap(otelspan.Attributes(), otelres.Attributes(), true, "db.system")
		oq, err := o.ObfuscateSQLStringForDBMS(resource, dbms)
		if err != nil {
			log.Debugf("Error parsing SQL query: %v. Resource: %q", err, resource)
			return transform.TextNonParsable
		}
		return oq.Query
	case "redis":
		resource = o.QuantizeRedisString(resource)
		_ = conf
		return resource
	default:
		return resource
	}
}

// newTestObfuscator creates a new obfuscator for testing
func newTestObfuscator(conf *config.AgentConfig) *obfuscate.Obfuscator {
	oconf := conf.Obfuscation.Export(conf)
	oconf.Redis.Enabled = true
	o := obfuscate.NewObfuscator(oconf)
	return o
}
