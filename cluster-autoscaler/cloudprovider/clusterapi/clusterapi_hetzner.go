/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package clusterapi

import (
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	klog "k8s.io/klog/v2"
)

const (
	hcloudMachineKind = "HCloudMachine"

	// hcloudServerCreateFailedMessage is the start of the message the Cluster API Provider Hetzner
	// sets on the HCloudMachine when Hetzner rejects a server create with resource_unavailable or
	// invalid_input. It does not retry these errors.
	hcloudServerCreateFailedMessage = "Server creation failed with an irrecoverable error"

	// infrastructureReadyCondition is the Machine condition to which Cluster API copies the Ready
	// condition of the infrastructure machine, including its message.
	infrastructureReadyCondition = "InfrastructureReady"
)

// hcloudServerCreateFailed returns true when the Machine references an HCloudMachine that failed
// to create its server and will not try again.
//
// We match the message of the InfrastructureReady condition, because its reason is the same
// (NotReady) for every problem of the HCloudMachine. A v1beta2 Machine has the condition in
// status.conditions, a v1beta1 Machine in status.v1beta2.conditions. This stops working when the
// Cluster API Provider Hetzner changes the message text.
func hcloudServerCreateFailed(machine *unstructured.Unstructured) bool {
	kind, _, _ := unstructured.NestedString(machine.UnstructuredContent(), "spec", "infrastructureRef", "kind")
	if kind != hcloudMachineKind {
		return false
	}

	for _, path := range [][]string{
		{"status", "conditions"},
		{"status", "v1beta2", "conditions"},
	} {
		conditions, found, err := unstructured.NestedSlice(machine.UnstructuredContent(), path...)
		if err != nil || !found {
			continue
		}
		for _, c := range conditions {
			condition, ok := c.(map[string]interface{})
			if !ok {
				continue
			}
			message, _ := condition["message"].(string)
			if condition["type"] == infrastructureReadyCondition &&
				condition["status"] == "False" &&
				strings.Contains(message, hcloudServerCreateFailedMessage) {
				klog.V(4).Infof("HCloudMachine of machine %q failed to create its server: %s", machine.GetName(), message)
				return true
			}
		}
	}
	return false
}
