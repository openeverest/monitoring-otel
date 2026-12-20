// Copyright (C) 2026 The OpenEverest Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller

import (
	"context"
	"fmt"
	"slices"

	"sigs.k8s.io/controller-runtime/pkg/client"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
)

type logStreamSelection struct {
	streams                  []corev1alpha1.LogStream
	unacceptedSensitiveTypes []string
}

func selectLogStreams(
	ctx context.Context,
	c client.Client,
	in *corev1alpha1.Instance,
	sources *corev1alpha1.MonitoringSources,
	params instanceParameters,
) (logStreamSelection, error) {
	selection := logStreamSelection{}
	if !params.consumes(SignalLogs) || len(sources.Logs) == 0 {
		return selection, nil
	}

	provider := &corev1alpha1.Provider{}
	if err := c.Get(ctx, client.ObjectKey{Name: in.Spec.ProviderRef.Name}, provider); err != nil {
		return selection, fmt.Errorf("get Provider %q: %w", in.Spec.ProviderRef.Name, err)
	}
	for _, stream := range sources.Logs {
		declared, err := declaredLogTypes(in, provider, stream.Component)
		if err != nil {
			return selection, err
		}
		sensitive, err := sensitiveTypes(stream, declared)
		if err != nil {
			return selection, err
		}
		accepted := true
		for _, typ := range sensitive {
			if !params.acceptsSensitiveLogType(typ) {
				accepted = false
				selection.unacceptedSensitiveTypes = append(selection.unacceptedSensitiveTypes, typ)
			}
		}
		if accepted {
			selection.streams = append(selection.streams, stream)
		}
	}
	slices.Sort(selection.unacceptedSensitiveTypes)
	selection.unacceptedSensitiveTypes = slices.Compact(selection.unacceptedSensitiveTypes)
	return selection, nil
}

func declaredLogTypes(in *corev1alpha1.Instance, provider *corev1alpha1.Provider, component string) ([]corev1alpha1.MonitoringLogType, error) {
	componentType := in.Spec.Components[component].Type
	if componentType == "" {
		componentType = provider.Spec.Components[component].Type
	}
	declared := provider.Spec.Monitoring
	if componentType == "" || declared == nil {
		return nil, fmt.Errorf("component %q has no provider monitoring log declaration", component)
	}
	logs := declared.ComponentTypes[componentType].Logs
	if logs == nil {
		return nil, fmt.Errorf("component %q type %q declares no logs", component, componentType)
	}
	return logs.Types, nil
}

func sensitiveTypes(stream corev1alpha1.LogStream, declared []corev1alpha1.MonitoringLogType) ([]string, error) {
	var sensitive []string
	for _, typ := range stream.Types {
		i := slices.IndexFunc(declared, func(candidate corev1alpha1.MonitoringLogType) bool {
			return candidate.Type == typ
		})
		if i < 0 {
			return nil, fmt.Errorf("component %q publishes undeclared log type %q", stream.Component, typ)
		}
		if declared[i].Sensitive {
			sensitive = append(sensitive, typ)
		}
	}
	return sensitive, nil
}
