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
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	monitoringv1alpha1 "github.com/openeverest/openeverest/v2/api/monitoring/v1alpha1"
)

const (
	podLogsMountPath = "/var/log/pods"
	offsetMountPath  = "/var/lib/opentelemetry/logs"
)

type publishedLogSource struct {
	Namespace string                          `json:"namespace"`
	Identity  corev1alpha1.MonitoringIdentity `json:"identity"`
	Stream    corev1alpha1.LogStream          `json:"stream"`
}

func logCollectorName(destination string) string {
	return collectorName(destination) + "-logs"
}

func logAgentServiceAccount(destination string) string {
	return logCollectorName(destination) + "-collector"
}

// logCollectorFor renders one DaemonSet collector per destination. It reads
// only the destination namespace's pod logs and forwards them over an
// in-cluster OTLP connection to the destination's StatefulSet collector. The
// node agent never receives destination credentials.
func logCollectorFor(dst *monitoringv1alpha1.MonitoringDestination, sources []publishedLogSource, opts collectorOptions) *unstructured.Unstructured {
	spec := map[string]any{
		"mode":           "daemonset",
		"serviceAccount": logAgentServiceAccount(dst.Name),
		"resources": map[string]any{
			"requests": map[string]any{"cpu": "25m", keyMemory: "64Mi"},
			"limits":   map[string]any{keyMemory: "256Mi"},
		},
		keyConfig: logCollectorConfig(dst, sources),
		// Reading containerd's CRI log files on LKE and most distributions
		// requires root. The collector still cannot write the host path.
		keyPodSecurityContext: map[string]any{
			"runAsUser":      int64(0),
			keyRunAsNonRoot:  false,
			"seccompProfile": map[string]any{keyType: "RuntimeDefault"},
		},
		keySecurityContext: map[string]any{
			"allowPrivilegeEscalation": false,
			"readOnlyRootFilesystem":   true,
			keyRunAsNonRoot:            false,
			"runAsUser":                int64(0),
			"capabilities":             map[string]any{"drop": []any{"ALL"}},
		},
		"volumes": []any{
			map[string]any{
				"name": "pod-logs",
				"hostPath": map[string]any{
					keyPath: podLogsMountPath,
					keyType: "Directory",
				},
			},
			map[string]any{
				"name": "log-offsets",
				"hostPath": map[string]any{
					keyPath: "/var/lib/opentelemetry/logs/" + logCollectorName(dst.Name),
					keyType: "DirectoryOrCreate",
				},
			},
		},
		"volumeMounts": []any{
			map[string]any{"name": "pod-logs", keyMountPath: podLogsMountPath, "readOnly": true},
			map[string]any{"name": "log-offsets", keyMountPath: offsetMountPath},
		},
	}
	if opts.Image != "" {
		spec["image"] = opts.Image
	}
	u := &unstructured.Unstructured{Object: map[string]any{"spec": spec}}
	u.SetAPIVersion(collectorAPIVersion)
	u.SetKind(collectorKind)
	u.SetName(logCollectorName(dst.Name))
	u.SetNamespace(dst.Namespace)
	u.SetLabels(map[string]string{
		monitoringv1alpha1.BindingDestinationLabel: dst.Name,
		monitoringv1alpha1.BindingClassLabel:       dst.Spec.ClassRef.Name,
	})
	u.SetOwnerReferences([]metav1.OwnerReference{destinationOwner(dst)})
	return u
}

func logCollectorConfig(dst *monitoringv1alpha1.MonitoringDestination, sources []publishedLogSource) map[string]any {
	labelKeys := logLabelKeys(sources)
	receivers := map[string]any{}
	processors := map[string]any{
		keyMemoryLimiter: map[string]any{"check_interval": "1s", "limit_percentage": int64(80), "spike_limit_percentage": int64(20)},
		"k8sattributes":  logKubernetesAttributes(dst.Namespace, labelKeys),
		keyBatch:         map[string]any{},
	}
	pipelines := map[string]any{}
	for i, source := range sources {
		receiverName := fmt.Sprintf("filelog/%d", i)
		filterName := fmt.Sprintf("filter/logs/%d", i)
		transformName := fmt.Sprintf("transform/logs/%d", i)
		receivers[receiverName] = filelogReceiver(dst.Namespace, source.Stream)
		processors[filterName] = map[string]any{
			"error_mode": "ignore",
			keyLogs: map[string]any{
				"log_record": []any{"not (" + logSourceCondition(source, labelKeys) + ")"},
			},
		}
		processors[transformName] = logIdentityTransform(source, labelKeys)
		pipelines[fmt.Sprintf("logs/%d", i)] = map[string]any{
			keyReceivers:  []any{receiverName},
			keyProcessors: []any{keyMemoryLimiter, "k8sattributes", filterName, transformName, keyBatch},
			keyExporters:  []any{"otlp/internal"},
		}
	}
	return map[string]any{
		keyExtensions: map[string]any{
			keyFileStorageLogs: map[string]any{"directory": offsetMountPath},
		},
		keyReceivers:  receivers,
		keyProcessors: processors,
		keyExporters: map[string]any{
			"otlp/internal": map[string]any{
				"endpoint": fmt.Sprintf("%s-collector.%s.svc:%d", collectorName(dst.Name), dst.Namespace, internalOTLPPort),
				"tls":      map[string]any{"insecure": true},
			},
		},
		"service": map[string]any{
			keyExtensions: []any{keyFileStorageLogs},
			"pipelines":   pipelines,
		},
	}
}

func filelogReceiver(namespace string, stream corev1alpha1.LogStream) map[string]any {
	operators := []any{
		map[string]any{keyType: "container"},
		map[string]any{
			keyType:      "regex_parser",
			"regex":      `^/var/log/pods/(?P<namespace>[^_]+)_(?P<pod>[^_]+)_(?P<uid>[^/]+)/(?P<container>[^/]+)/`,
			"parse_from": `attributes["log.file.path"]`,
		},
		map[string]any{keyType: keyMove, keyFrom: "attributes.namespace", "to": `resource["k8s.namespace.name"]`},
		map[string]any{keyType: keyMove, keyFrom: "attributes.pod", "to": `resource["k8s.pod.name"]`},
		map[string]any{keyType: keyMove, keyFrom: "attributes.uid", "to": `resource["k8s.pod.uid"]`},
		map[string]any{keyType: keyMove, keyFrom: "attributes.container", "to": `resource["k8s.container.name"]`},
	}
	if stream.MultilineStart != "" {
		operators = append(operators, map[string]any{
			keyType:             "recombine",
			"combine_field":     "body",
			"is_first_entry":    "body matches " + strconv.Quote(stream.MultilineStart),
			"source_identifier": `attributes["log.file.path"]`,
		})
	}
	return map[string]any{
		"include":           []any{fmt.Sprintf("%s/%s_*/%s/*.log", podLogsMountPath, namespace, stream.Container)},
		"include_file_path": true,
		"start_at":          "beginning",
		"storage":           keyFileStorageLogs,
		"operators":         operators,
	}
}

func logLabelKeys(sources []publishedLogSource) []string {
	keys := map[string]struct{}{}
	for _, source := range sources {
		for key := range source.Stream.PodSelector {
			keys[key] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(keys))
}

func logKubernetesAttributes(namespace string, labelKeys []string) map[string]any {
	labels := make([]any, 0, len(labelKeys))
	for i, key := range labelKeys {
		labels = append(labels, map[string]any{
			"tag_name": fmt.Sprintf("openeverest.pod_label.%d", i),
			keyKey:     key,
			keyFrom:    "pod",
		})
	}
	return map[string]any{
		"filter": map[string]any{keyNamespace: namespace},
		"extract": map[string]any{
			keyMetadata: []any{"k8s.pod.name", "k8s.namespace.name", "k8s.pod.uid"},
			"labels":    labels,
		},
		"pod_association": []any{
			map[string]any{"sources": []any{
				map[string]any{keyFrom: "resource_attribute", "name": "k8s.pod.uid"},
			}},
		},
	}
}

func logSourceCondition(source publishedLogSource, labelKeys []string) string {
	conditions := make([]string, 0, 2+len(source.Stream.PodSelector))
	conditions = append(conditions,
		`resource.attributes["k8s.namespace.name"] == `+strconv.Quote(source.Namespace),
		`resource.attributes["k8s.container.name"] == `+strconv.Quote(source.Stream.Container),
	)
	for key, value := range source.Stream.PodSelector {
		i := slices.Index(labelKeys, key)
		conditions = append(conditions, fmt.Sprintf(`resource.attributes["openeverest.pod_label.%d"] == %s`, i, strconv.Quote(value)))
	}
	sort.Strings(conditions)
	return strings.Join(conditions, " and ")
}

func logIdentityTransform(source publishedLogSource, labelKeys []string) map[string]any {
	values := map[string]string{
		"openeverest_component": source.Stream.Component,
		"openeverest_kind":      source.Stream.Kind,
		"openeverest_log_types": strings.Join(source.Stream.Types, ","),
	}
	maps.Copy(values, source.Identity.Labels)
	statements := make([]any, 0, len(values))
	for _, key := range slices.Sorted(maps.Keys(values)) {
		statements = append(statements, fmt.Sprintf(
			`set(resource.attributes[%s], %s)`,
			strconv.Quote(key), strconv.Quote(values[key]),
		))
	}
	for i := range labelKeys {
		statements = append(statements, fmt.Sprintf(
			`delete_key(resource.attributes, "openeverest.pod_label.%d")`, i,
		))
	}
	return map[string]any{
		"log_statements": []any{
			map[string]any{"context": "log", "statements": statements},
		},
	}
}

func logAgentServiceAccountObject(dst *monitoringv1alpha1.MonitoringDestination) *corev1.ServiceAccount {
	return &corev1.ServiceAccount{
		TypeMeta: metav1.TypeMeta{APIVersion: corev1.SchemeGroupVersion.String(), Kind: "ServiceAccount"},
		ObjectMeta: metav1.ObjectMeta{
			Name:            logAgentServiceAccount(dst.Name),
			Namespace:       dst.Namespace,
			Labels:          map[string]string{monitoringv1alpha1.BindingDestinationLabel: dst.Name},
			OwnerReferences: []metav1.OwnerReference{destinationOwner(dst)},
		},
	}
}

func logAgentRoleBinding(dst *monitoringv1alpha1.MonitoringDestination, clusterRole string) *rbacv1.RoleBinding {
	return &rbacv1.RoleBinding{
		TypeMeta: metav1.TypeMeta{APIVersion: rbacv1.SchemeGroupVersion.String(), Kind: roleBindingKind},
		ObjectMeta: metav1.ObjectMeta{
			Name:            logAgentServiceAccount(dst.Name),
			Namespace:       dst.Namespace,
			Labels:          map[string]string{monitoringv1alpha1.BindingDestinationLabel: dst.Name},
			OwnerReferences: []metav1.OwnerReference{destinationOwner(dst)},
		},
		RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: clusterRole},
		Subjects: []rbacv1.Subject{{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      logAgentServiceAccount(dst.Name),
			Namespace: dst.Namespace,
		}},
	}
}
