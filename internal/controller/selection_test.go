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
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	monitoringv1alpha1 "github.com/openeverest/openeverest/v2/api/monitoring/v1alpha1"
)

func TestDecodeInstanceParameters(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		raw     string
		consume []string
		wantErr string
	}{
		{name: "defaults to both signals", raw: `{}`, consume: []string{SignalMetrics, SignalLogs}},
		{name: "logs only", raw: `{"signals":["logs"],"acceptSensitiveLogTypes":["audit"]}`, consume: []string{SignalLogs}},
		{name: "empty signals uses defaults", raw: `{"signals":[]}`, consume: []string{SignalMetrics, SignalLogs}},
		{name: "unknown signal", raw: `{"signals":["traces"]}`, wantErr: `signal "traces"`},
		{name: "duplicate signal", raw: `{"signals":["logs","logs"]}`, wantErr: "duplicates"},
		{name: "invalid type", raw: `{"acceptSensitiveLogTypes":["Not Audit"]}`, wantErr: "invalid"},
		{name: "duplicate type", raw: `{"acceptSensitiveLogTypes":["audit","audit"]}`, wantErr: "duplicates"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := decodeInstanceParameters(&runtime.RawExtension{Raw: []byte(tt.raw)})
			if tt.wantErr != "" {
				assert.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			for _, signal := range []string{SignalMetrics, SignalLogs} {
				assert.Equal(t, contains(tt.consume, signal), got.consumes(signal))
			}
		})
	}
}

func TestSelectLogStreamsRequiresSensitiveTypeAcceptance(t *testing.T) {
	t.Parallel()
	instance := testInstance()
	stream := mariaDBLogStream("mariadb/server", "audit")
	instance.Status.Monitoring.Sources.Logs = []corev1alpha1.LogStream{stream}

	tests := []struct {
		name       string
		raw        string
		want       int
		unaccepted []string
	}{
		{name: "normal safe default unchanged", raw: "", want: 1},
		{name: "sensitive stream is fail closed", raw: `{}`, want: 0, unaccepted: []string{"audit"}},
		{name: "whole stream accepted explicitly", raw: `{"acceptSensitiveLogTypes":["audit"]}`, want: 1},
		{name: "logs signal disabled", raw: `{"signals":["metrics"],"acceptSensitiveLogTypes":["audit"]}`, want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			in := instance.DeepCopy()
			if tt.name == "normal safe default unchanged" {
				in.Status.Monitoring.Sources.Logs[0].Types = []string{"mariadb/server"}
			}
			c := newFakeClient(t, nil, loggingProvider(), in)
			params, err := decodeInstanceParameters(&runtime.RawExtension{Raw: []byte(tt.raw)})
			require.NoError(t, err)
			selection, err := selectLogStreams(t.Context(), c, in, in.Status.Monitoring.Sources, params)
			require.NoError(t, err)
			assert.Len(t, selection.streams, tt.want)
			assert.Equal(t, tt.unaccepted, selection.unacceptedSensitiveTypes)
		})
	}
}

func TestBindingCanSelectLogsOnly(t *testing.T) {
	t.Parallel()
	in := testInstance(engineEndpoint())
	in.Status.Monitoring.Sources.Logs = []corev1alpha1.LogStream{mariaDBLogStream("mariadb/server")}
	binding := acceptedBinding()
	binding.Spec.Parameters = &runtime.RawExtension{Raw: []byte(`{"signals":["logs"]}`)}
	c := newFakeClient(t, nil, testClass(), testDestination(""), in, loggingProvider(), binding)

	res := reconcileBinding(t, c)
	assert.Zero(t, res)
	assert.Empty(t, livePodMonitors(t, c))
	configured := bindingCondition(t, c, monitoringv1alpha1.MonitoringBindingConditionConfigured)
	require.NotNil(t, configured)
	assert.Equal(t, metav1.ConditionTrue, configured.Status)
	assert.Equal(t, "1 log stream", configured.Message)
}

func TestBindingReportsUnacceptedSensitiveLogs(t *testing.T) {
	t.Parallel()
	in := testInstance()
	in.Status.Monitoring.Sources.Logs = []corev1alpha1.LogStream{mariaDBLogStream("mariadb/server", "audit")}
	binding := acceptedBinding()
	binding.Spec.Parameters = &runtime.RawExtension{Raw: []byte(`{"signals":["logs"]}`)}
	c := newFakeClient(t, nil, testClass(), testDestination(""), in, loggingProvider(), binding)

	reconcileBinding(t, c)
	configured := bindingCondition(t, c, monitoringv1alpha1.MonitoringBindingConditionConfigured)
	require.NotNil(t, configured)
	assert.Equal(t, metav1.ConditionFalse, configured.Status)
	assert.Equal(t, string(monitoringv1alpha1.ReasonEndpointNotServing), configured.Reason)
	assert.Contains(t, configured.Message, "accept sensitive log types to collect: audit")
}

func loggingProvider() *corev1alpha1.Provider {
	return &corev1alpha1.Provider{
		ObjectMeta: metav1.ObjectMeta{Name: "percona-xtradb-cluster"},
		Spec: corev1alpha1.ProviderSpec{
			Components: map[string]corev1alpha1.Component{"engine": {Type: "mariadb"}},
			Monitoring: &corev1alpha1.ProviderMonitoring{ComponentTypes: map[string]corev1alpha1.MonitoringComponentType{
				"mariadb": {
					Logs: &corev1alpha1.MonitoringComponentLogs{
						Source: corev1alpha1.LogsSourceNative,
						Types: []corev1alpha1.MonitoringLogType{
							{Type: "mariadb/server"},
							{Type: "audit", Sensitive: true},
						},
					},
				},
			}},
		},
	}
}

func mariaDBLogStream(types ...string) corev1alpha1.LogStream {
	return corev1alpha1.LogStream{
		Component:   "engine",
		Kind:        "mariadb",
		PodSelector: map[string]string{monitoringv1alpha1.BindingInstanceLabel: "orders"},
		Container:   "mariadb",
		Types:       types,
		Format:      corev1alpha1.LogFormatText,
	}
}

func contains(values []string, value string) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}
