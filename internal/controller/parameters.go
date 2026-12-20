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
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"

	"github.com/prometheus/common/model"
	"k8s.io/apimachinery/pkg/runtime"
)

// Protocol is the OTLP transport a destination receives on.
type Protocol string

// OTLP transports.
const (
	ProtocolGRPC Protocol = "grpc"
	ProtocolHTTP Protocol = "http/protobuf"
)

const (
	schemeHTTP  = "http"
	schemeHTTPS = "https"
)

// Monitoring signals an Instance entry can select.
const (
	SignalMetrics = "metrics"
	SignalLogs    = "logs"
)

var logTypePattern = regexp.MustCompile(`^([a-z0-9.-]+/)?[a-z0-9]([a-z0-9._-]*[a-z0-9])?$`) //nolint:gochecknoglobals

// Authentication modes of the class, besides the core-reserved Anonymous.
// Each names the credentials keys of its Secret.
const (
	AuthModeBasicAuth   = "BasicAuth"
	AuthModeBearerToken = "BearerToken"
	AuthModeAPIKey      = "APIKey"

	CredentialKeyUsername = "username"
	CredentialKeyPassword = "password"
	CredentialKeyToken    = "token"
	CredentialKeyAPIKey   = "apiKey"
)

// destinationParameters is MonitoringDestination.spec.parameters for an
// opentelemetry class.
type destinationParameters struct {
	// Endpoint is the OTLP receiver URL. For grpc it is the server address
	// (https://otlp.example.com:4317); for http/protobuf it is the base URL
	// the exporter appends /v1/metrics to.
	Endpoint string `json:"endpoint"`
	// LogsEndpoint is the OTLP receiver base URL for logs. Empty uses Endpoint.
	LogsEndpoint string `json:"logsEndpoint,omitempty"`
	// Protocol is grpc (default) or http/protobuf.
	Protocol Protocol `json:"protocol,omitempty"`
	// LogsProtocol is the transport for LogsEndpoint. Empty uses Protocol.
	LogsProtocol Protocol `json:"logsProtocol,omitempty"`
	// Headers are extra, non-secret request headers (e.g. a tenant id).
	Headers map[string]string `json:"headers,omitempty"`
	// LogsHeaders are extra, non-secret request headers for the logs endpoint.
	// Empty uses Headers.
	LogsHeaders map[string]string `json:"logsHeaders,omitempty"`
	// APIKeyHeader is the header the APIKey credential is sent in
	// (e.g. x-honeycomb-team, DD-API-KEY).
	APIKeyHeader string `json:"apiKeyHeader,omitempty"`
	// Compression is gzip (default), zstd or none.
	Compression string `json:"compression,omitempty"`
	// Interval is the scrape interval; empty uses 30s.
	Interval string `json:"interval,omitempty"`
}

// instanceParameters is MonitoringDestination.spec.parameters on one
// Instance entry. Omitting signals preserves the default of both signals.
type instanceParameters struct {
	Signals []string `json:"signals,omitempty"`
	// AcceptSensitiveLogTypes explicitly opts this entry into whole streams
	// containing sensitive types. Record-level filtering is not implied.
	AcceptSensitiveLogTypes []string `json:"acceptSensitiveLogTypes,omitempty"`
}

func decodeInstanceParameters(raw *runtime.RawExtension) (instanceParameters, error) {
	p := instanceParameters{}
	if raw != nil && len(raw.Raw) > 0 {
		if err := json.Unmarshal(raw.Raw, &p); err != nil {
			return p, fmt.Errorf("decode instance parameters: %w", err)
		}
	}
	for _, signal := range p.Signals {
		if signal != SignalMetrics && signal != SignalLogs {
			return p, fmt.Errorf("signal %q is not metrics or logs", signal)
		}
	}
	for _, typ := range p.AcceptSensitiveLogTypes {
		if !logTypePattern.MatchString(typ) {
			return p, fmt.Errorf("sensitive log type %q is invalid", typ)
		}
	}
	switch {
	case hasDuplicate(p.Signals):
		return p, errors.New("signals contains duplicates")
	case hasDuplicate(p.AcceptSensitiveLogTypes):
		return p, errors.New("acceptSensitiveLogTypes contains duplicates")
	}
	return p, nil
}

func (p instanceParameters) consumes(signal string) bool {
	return len(p.Signals) == 0 || slices.Contains(p.Signals, signal)
}

func (p instanceParameters) acceptsSensitiveLogType(typ string) bool {
	return slices.Contains(p.AcceptSensitiveLogTypes, typ)
}

func hasDuplicate(values []string) bool {
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		if _, ok := seen[value]; ok {
			return true
		}
		seen[value] = struct{}{}
	}
	return false
}

func decodeParameters(raw *runtime.RawExtension) (destinationParameters, error) {
	p := destinationParameters{}
	if raw != nil && len(raw.Raw) > 0 {
		if err := json.Unmarshal(raw.Raw, &p); err != nil {
			return p, fmt.Errorf("decode parameters: %w", err)
		}
	}
	if p.Protocol == "" {
		p.Protocol = ProtocolGRPC
	}
	return p, p.validate()
}

func (p destinationParameters) validate() error {
	if p.Protocol != ProtocolGRPC && p.Protocol != ProtocolHTTP {
		return fmt.Errorf("protocol %q is not grpc or http/protobuf", p.Protocol)
	}
	if p.LogsProtocol != "" && p.LogsProtocol != ProtocolGRPC && p.LogsProtocol != ProtocolHTTP {
		return fmt.Errorf("logsProtocol %q is not grpc or http/protobuf", p.LogsProtocol)
	}
	if p.Endpoint == "" {
		return errors.New("endpoint is required")
	}
	if err := validateEndpoint("endpoint", p.Endpoint, p.Protocol); err != nil {
		return err
	}
	if p.LogsEndpoint != "" {
		if err := validateEndpoint("logsEndpoint", p.LogsEndpoint, p.effectiveLogsProtocol()); err != nil {
			return err
		}
	}
	if !slices.Contains([]string{"", "gzip", "zstd", "none"}, p.Compression) {
		return fmt.Errorf("compression %q is not gzip, zstd or none", p.Compression)
	}
	if err := validateHeaders("headers", p.Headers); err != nil {
		return err
	}
	if err := validateHeaders("logsHeaders", p.LogsHeaders); err != nil {
		return err
	}
	if p.Interval != "" {
		if _, err := model.ParseDuration(p.Interval); err != nil {
			return fmt.Errorf("interval %q is not a Prometheus duration such as 30s or 1m", p.Interval)
		}
	}
	return nil
}

func validateEndpoint(name, endpoint string, protocol Protocol) error {
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != schemeHTTP && u.Scheme != schemeHTTPS) || u.Host == "" {
		return fmt.Errorf("%s %q is not an http:// or https:// URL", name, endpoint)
	}
	if protocol == ProtocolGRPC && (u.Path != "" && u.Path != "/" || u.RawQuery != "" || u.Fragment != "") {
		return fmt.Errorf("%s %q includes a path, query or fragment that grpc endpoints do not support", name, endpoint)
	}
	return nil
}

func validateHeaders(name string, headers map[string]string) error {
	for _, k := range slices.Sorted(maps.Keys(headers)) {
		if http.CanonicalHeaderKey(k) == "Authorization" {
			return fmt.Errorf("%s: Authorization comes from the authentication mode, not from parameters", name)
		}
	}
	return nil
}

// insecureTransport reports whether the endpoint is plaintext.
func (p destinationParameters) insecureTransport() bool {
	return endpointIsInsecure(p.Endpoint)
}

func (p destinationParameters) logsInsecureTransport() bool {
	return endpointIsInsecure(p.effectiveLogsEndpoint())
}

func (p destinationParameters) effectiveLogsEndpoint() string {
	if p.LogsEndpoint != "" {
		return p.LogsEndpoint
	}
	return p.Endpoint
}

func (p destinationParameters) effectiveLogsProtocol() Protocol {
	if p.LogsProtocol != "" {
		return p.LogsProtocol
	}
	return p.Protocol
}

func (p destinationParameters) effectiveLogsHeaders() map[string]string {
	if p.LogsHeaders != nil {
		return p.LogsHeaders
	}
	return p.Headers
}

func endpointIsInsecure(endpoint string) bool {
	u, err := url.Parse(endpoint)
	return err == nil && u.Scheme == schemeHTTP
}
