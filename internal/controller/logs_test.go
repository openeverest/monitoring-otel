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
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
)

func TestLogCollectorForPublishedStream(t *testing.T) {
	t.Parallel()
	dst := testDestination(`{"endpoint":"http://metrics.example"}`)
	dst.UID = "destination-uid"
	source := publishedLogSource{
		Namespace: testNamespace,
		Identity:  testIdentity(),
		Stream: corev1alpha1.LogStream{
			Component: "engine",
			Kind:      "mariadb",
			PodSelector: map[string]string{
				"core.openeverest.io/instance": "orders",
				"app.kubernetes.io/name":       "mariadb",
			},
			Container:      "mariadb",
			Types:          []string{"mariadb/server"},
			Format:         corev1alpha1.LogFormatText,
			MultilineStart: `^\d{4}-\d{2}-\d{2}`,
		},
	}

	u := logCollectorFor(dst, []publishedLogSource{source}, collectorOptions{Image: "otelcol:logs"})

	assert.Equal(t, "daemonset", nested(t, u.Object, "spec", "mode"))
	assert.Equal(t, "oe-otlp-logs-collector", nested(t, u.Object, "spec", "serviceAccount"))
	assert.Equal(t, "otelcol:logs", nested(t, u.Object, "spec", "image"))
	_, hasEnv, err := unstructured.NestedFieldNoCopy(u.Object, "spec", "env")
	require.NoError(t, err)
	assert.False(t, hasEnv, "node agents do not receive destination credentials")

	volumes, found, err := unstructured.NestedSlice(u.Object, "spec", "volumes")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "/var/log/pods", nested(t, asMap(t, volumes[0]), "hostPath", "path"))
	assert.Equal(t, "/var/lib/opentelemetry/logs/oe-otlp-logs",
		nested(t, asMap(t, volumes[1]), "hostPath", "path"))

	receiver := asMap(t, nested(t, u.Object, "spec", "config", "receivers", "filelog/0"))
	assert.Equal(t, []any{"/var/log/pods/team-a_*/mariadb/*.log"}, receiver["include"])
	assert.Equal(t, "file_storage/logs", receiver["storage"])
	operators := asSlice(t, receiver["operators"])
	assert.Equal(t, `body matches "^\\d{4}-\\d{2}-\\d{2}"`,
		nested(t, asMap(t, operators[6]), "is_first_entry"))

	exporter := asMap(t, nested(t, u.Object, "spec", "config", "exporters", "otlp/internal"))
	assert.Equal(t, "oe-otlp-collector.team-a.svc:4317", exporter["endpoint"])
	assert.Equal(t, map[string]any{"insecure": true}, exporter["tls"])

	filter := asSlice(t, nested(t, u.Object, "spec", "config", "processors", "filter/logs/0", "logs", "log_record"))
	require.Len(t, filter, 1)
	assert.Contains(t, filter[0], `resource.attributes["k8s.container.name"] == "mariadb"`)
	assert.Contains(t, filter[0], `resource.attributes["openeverest.pod_label.`)

	transform := asSlice(t, nested(t, u.Object, "spec", "config", "processors", "transform/logs/0", "log_statements"))
	statements := asSlice(t, nested(t, asMap(t, transform[0]), "statements"))
	joined := strings.Join(toStrings(t, statements), "\n")
	assert.Contains(t, joined, `set(resource.attributes["openeverest_component"], "engine")`)
	assert.Contains(t, joined, `set(resource.attributes["openeverest_instance"], "orders")`)
	assert.Contains(t, joined, `set(resource.attributes["openeverest_log_types"], "mariadb/server")`)
	assert.Contains(t, joined, `delete_key(resource.attributes, "openeverest.pod_label.0")`)
}

func TestLogAgentRBACIsOwnedByDestination(t *testing.T) {
	t.Parallel()
	dst := testDestination("")
	dst.UID = "uid"

	sa := logAgentServiceAccountObject(dst)
	rb := logAgentRoleBinding(dst, "monitoring-otel-log-agent")

	assert.Equal(t, "oe-otlp-logs-collector", sa.Name)
	assert.Equal(t, testNamespace, sa.Namespace)
	assert.True(t, metav1.IsControlledBy(sa, dst))
	assert.True(t, metav1.IsControlledBy(rb, dst))
	assert.Equal(t, "monitoring-otel-log-agent", rb.RoleRef.Name)
	assert.Equal(t, sa.Name, rb.Subjects[0].Name)
	assert.Equal(t, testNamespace, rb.Subjects[0].Namespace)
}

func asMap(t *testing.T, value any) map[string]any {
	t.Helper()
	m, ok := value.(map[string]any)
	require.True(t, ok)
	return m
}

func asSlice(t *testing.T, value any) []any {
	t.Helper()
	s, ok := value.([]any)
	require.True(t, ok)
	return s
}

func toStrings(t *testing.T, values []any) []string {
	t.Helper()
	out := make([]string, 0, len(values))
	for _, value := range values {
		s, ok := value.(string)
		require.True(t, ok)
		out = append(out, s)
	}
	return out
}
