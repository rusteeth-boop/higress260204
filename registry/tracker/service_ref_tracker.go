// Copyright (c) 2022 Alibaba Group Holding Ltd.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package tracker

import (
	"strings"
	"sync"

	"istio.io/pkg/log"
)

// ServiceRef represents a reference to a service in a registry
type ServiceRef struct {
	ServiceName  string // e.g., "providers:com.example.Service:1.0.0:"
	RegistryKey  string // e.g., "zookeeper/my-zk"
	RegistryType string // e.g., "zookeeper"
}

// SubscribeCallback is called when a service needs to be subscribed
type SubscribeCallback func(serviceName, registryKey string)

// UnsubscribeCallback is called when a service can be unsubscribed
type UnsubscribeCallback func(serviceName, registryKey string)

// ServiceRefTracker tracks service references from routes
type ServiceRefTracker struct {
	mutex sync.RWMutex

	// serviceName -> set of route keys (namespace/name)
	serviceRefs map[string]map[string]bool

	// routeKey -> list of services referenced
	routeServices map[string][]ServiceRef

	onSubscribe   SubscribeCallback
	onUnsubscribe UnsubscribeCallback
}

// NewServiceRefTracker creates a new tracker
func NewServiceRefTracker(onSubscribe SubscribeCallback, onUnsubscribe UnsubscribeCallback) *ServiceRefTracker {
	return &ServiceRefTracker{
		serviceRefs:   make(map[string]map[string]bool),
		routeServices: make(map[string][]ServiceRef),
		onSubscribe:   onSubscribe,
		onUnsubscribe: onUnsubscribe,
	}
}

// UpdateRouteReferences updates the service references for a route
func (t *ServiceRefTracker) UpdateRouteReferences(routeKey string, newServices []ServiceRef) {
	t.mutex.Lock()
	defer t.mutex.Unlock()

	// Get old services for this route
	oldServices := t.routeServices[routeKey]

	// Build sets for comparison
	oldSet := make(map[string]ServiceRef)
	for _, svc := range oldServices {
		oldSet[svc.ServiceName] = svc
	}

	newSet := make(map[string]ServiceRef)
	for _, svc := range newServices {
		newSet[svc.ServiceName] = svc
	}

	// Find services to subscribe (in new but not in old)
	for serviceName, ref := range newSet {
		if _, exists := oldSet[serviceName]; !exists {
			// New service reference
			if t.serviceRefs[serviceName] == nil {
				t.serviceRefs[serviceName] = make(map[string]bool)
			}

			wasEmpty := len(t.serviceRefs[serviceName]) == 0
			t.serviceRefs[serviceName][routeKey] = true

			// First reference to this service - subscribe
			if wasEmpty && t.onSubscribe != nil {
				log.Infof("[ServiceRefTracker] First reference to service %s from route %s, subscribing", serviceName, routeKey)
				t.onSubscribe(serviceName, ref.RegistryKey)
			}
		}
	}

	// Find services to unsubscribe (in old but not in new)
	for serviceName, ref := range oldSet {
		if _, exists := newSet[serviceName]; !exists {
			// Removed service reference
			if refs, ok := t.serviceRefs[serviceName]; ok {
				delete(refs, routeKey)

				// Last reference removed - unsubscribe
				if len(refs) == 0 && t.onUnsubscribe != nil {
					log.Infof("[ServiceRefTracker] Last reference to service %s removed, unsubscribing", serviceName)
					t.onUnsubscribe(serviceName, ref.RegistryKey)
					delete(t.serviceRefs, serviceName)
				}
			}
		}
	}

	// Update route services
	if len(newServices) > 0 {
		t.routeServices[routeKey] = newServices
	} else {
		delete(t.routeServices, routeKey)
	}
}

// DeleteRoute removes all references from a route
func (t *ServiceRefTracker) DeleteRoute(routeKey string) {
	t.UpdateRouteReferences(routeKey, nil)
}

// GetServiceRefCount returns the reference count for a service
func (t *ServiceRefTracker) GetServiceRefCount(serviceName string) int {
	t.mutex.RLock()
	defer t.mutex.RUnlock()

	if refs, ok := t.serviceRefs[serviceName]; ok {
		return len(refs)
	}
	return 0
}

// GetAllReferencedServices returns all currently referenced services
func (t *ServiceRefTracker) GetAllReferencedServices() []string {
	t.mutex.RLock()
	defer t.mutex.RUnlock()

	services := make([]string, 0, len(t.serviceRefs))
	for svc := range t.serviceRefs {
		services = append(services, svc)
	}
	return services
}

// ParseDubboDestination parses a destination string to extract Dubbo service info
// Format: "providers:{interface}:{version}:{group}.{registryType}-{registryName}"
// Example: "providers:com.vdian.ms.mock.HelloService:1.0.0:.zk-daily"
func ParseDubboDestination(destination string) *ServiceRef {
	if !strings.HasPrefix(destination, "providers:") {
		return nil
	}

	// Find the registry suffix (e.g., ".zk-daily" or ".nacos")
	lastDot := strings.LastIndex(destination, ".")
	if lastDot == -1 {
		return nil
	}

	registrySuffix := destination[lastDot+1:]
	servicePart := destination[:lastDot]

	// Determine registry type from suffix
	registryType := ""
	registryKey := ""
	if strings.HasPrefix(registrySuffix, "zk") || strings.Contains(registrySuffix, "zookeeper") {
		registryType = "zookeeper"
		registryKey = "zookeeper/" + registrySuffix
	} else if strings.Contains(registrySuffix, "nacos") {
		registryType = "nacos"
		registryKey = "nacos/" + registrySuffix
	} else {
		// Try to infer from the suffix pattern
		// Common patterns: zk-xxx, nacos-xxx, etc.
		if strings.HasPrefix(registrySuffix, "zk-") {
			registryType = "zookeeper"
			registryKey = "zookeeper/" + strings.TrimPrefix(registrySuffix, "zk-")
		} else {
			// Default to treating it as a registry name
			registryType = "zookeeper"
			registryKey = "zookeeper/" + registrySuffix
		}
	}

	return &ServiceRef{
		ServiceName:  servicePart,
		RegistryKey:  registryKey,
		RegistryType: registryType,
	}
}
