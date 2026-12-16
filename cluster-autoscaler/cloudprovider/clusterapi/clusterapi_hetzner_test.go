/*
Copyright The Kubernetes Authors.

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
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/autoscaler/cluster-autoscaler/cloudprovider"
)

// failedInfrastructureReady is the InfrastructureReady condition that Cluster API sets on the
// Machine when the HCloudMachine failed to create its server. The message is the summary of the
// HCloudMachine Ready condition.
func failedInfrastructureReady() map[string]interface{} {
	return map[string]interface{}{
		"type":   "InfrastructureReady",
		"status": "False",
		"reason": "NotReady",
		"message": "* ServerCreated: Server creation failed with an irrecoverable error: server type cx33 " +
			"unavailable (resource_unavailable). If the requested resources (server type or location) become " +
			"available again, delete the Machine to trigger a new creation attempt.",
	}
}

func TestHCloudServerCreateFailed(t *testing.T) {
	for _, tc := range []struct {
		name       string
		kind       string
		status     map[string]interface{}
		wantFailed bool
	}{
		{
			name:       "v1beta2 Machine with the condition in status.conditions",
			kind:       "HCloudMachine",
			status:     map[string]interface{}{"conditions": []interface{}{failedInfrastructureReady()}},
			wantFailed: true,
		},
		{
			name: "v1beta1 Machine with the condition in status.v1beta2.conditions",
			kind: "HCloudMachine",
			status: map[string]interface{}{"v1beta2": map[string]interface{}{
				"conditions": []interface{}{failedInfrastructureReady()},
			}},
			wantFailed: true,
		},
		{
			name: "another problem of the HCloudMachine",
			kind: "HCloudMachine",
			status: map[string]interface{}{"conditions": []interface{}{map[string]interface{}{
				"type": "InfrastructureReady", "status": "False", "reason": "NotReady",
				"message": "* ServerCreated: failed to create HCloud server: rate limit exceeded",
			}}},
		},
		{
			name: "infrastructure ready",
			kind: "HCloudMachine",
			status: map[string]interface{}{"conditions": []interface{}{map[string]interface{}{
				"type": "InfrastructureReady", "status": "True", "reason": "Ready",
			}}},
		},
		{
			name:   "other infrastructure kind",
			kind:   "DockerMachine",
			status: map[string]interface{}{"conditions": []interface{}{failedInfrastructureReady()}},
		},
		{
			name:   "no conditions",
			kind:   "HCloudMachine",
			status: map[string]interface{}{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			machine := &unstructured.Unstructured{Object: map[string]interface{}{
				"spec":   map[string]interface{}{"infrastructureRef": map[string]interface{}{"kind": tc.kind}},
				"status": tc.status,
			}}
			if failed := hcloudServerCreateFailed(machine); failed != tc.wantFailed {
				t.Fatalf("expected failed=%v, got %v", tc.wantFailed, failed)
			}
		})
	}
}

func TestNodeGroupWithFailedHCloudMachine(t *testing.T) {
	test := func(t *testing.T, condition map[string]interface{}, wantFailed bool) {
		controller := NewTestMachineController(t)
		defer controller.Stop()

		testConfig := NewTestConfigBuilder().ForMachineDeployment().WithNodeCount(3).WithAnnotations(map[string]string{
			nodeGroupMinSizeAnnotationKey: "1",
			nodeGroupMaxSizeAnnotationKey: "10",
		}).Build()
		if err := controller.AddTestConfigs(testConfig); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		// Turn one Machine into a Machine whose server was never created.
		machine := testConfig.machines[0].DeepCopy()
		unstructured.RemoveNestedField(machine.Object, "spec", "providerID")
		unstructured.RemoveNestedField(machine.Object, "status", "nodeRef")
		if err := unstructured.SetNestedField(machine.Object, "HCloudMachine", "spec", "infrastructureRef", "kind"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if err := unstructured.SetNestedSlice(machine.Object, []interface{}{condition}, "status", "conditions"); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if err := controller.UpdateResource(controller.machineInformer, controller.machineResource, machine); err != nil {
			t.Fatalf("unexpected error updating machine: %v", err)
		}

		nodegroups, err := controller.nodeGroups()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if l := len(nodegroups); l != 1 {
			t.Fatalf("expected 1 nodegroup, got %d", l)
		}
		instances, err := nodegroups[0].Nodes()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		failedID := createFailedMachineNormalizedProviderID(machine.GetNamespace(), machine.GetName())
		pendingID := createPendingMachineProviderID(machine.GetNamespace(), machine.GetName())
		var instance *cloudprovider.Instance
		for i := range instances {
			if instances[i].Id == failedID || instances[i].Id == pendingID {
				instance = &instances[i]
			}
		}
		if instance == nil {
			t.Fatalf("expected an instance for machine %q, got %v", machine.GetName(), instances)
		}

		if !wantFailed {
			if instance.Id != pendingID {
				t.Fatalf("expected pending instance %q, got %q", pendingID, instance.Id)
			}
			if instance.Status == nil || instance.Status.ErrorInfo != nil {
				t.Fatalf("expected a creating instance without an error, got %+v", instance.Status)
			}
			return
		}

		if instance.Id != failedID {
			t.Fatalf("expected failed instance %q, got %q", failedID, instance.Id)
		}
		if instance.Status == nil || instance.Status.State != cloudprovider.InstanceCreating {
			t.Fatalf("expected a creating instance, got %+v", instance.Status)
		}
		if instance.Status.ErrorInfo == nil || instance.Status.ErrorInfo.ErrorCode != "ProvisioningFailed" {
			t.Fatalf("expected error code ProvisioningFailed, got %+v", instance.Status.ErrorInfo)
		}
	}

	t.Run("server create failed and is not retried", func(t *testing.T) {
		test(t, failedInfrastructureReady(), true)
	})
	t.Run("server create still retried", func(t *testing.T) {
		test(t, map[string]interface{}{
			"type": "InfrastructureReady", "status": "False", "reason": "NotReady",
			"message": "* ServerCreated: failed to create HCloud server: rate limit exceeded",
		}, false)
	})
}

func TestDeleteFailedHCloudMachinesKeepsMinSize(t *testing.T) {
	for _, tc := range []struct {
		name         string
		minSize      string
		withReady    bool
		firstMarked  bool
		wantReplicas int
		wantMarked   int
		wantErr      bool
	}{
		{name: "all failed machines fit above min size", minSize: "2", wantReplicas: 2, wantMarked: 2},
		{name: "only one failed machine fits above min size", minSize: "3", wantReplicas: 3, wantMarked: 1},
		{name: "at min size", minSize: "4", wantReplicas: 4, wantErr: true},
		{name: "a machine marked by an earlier call does not use up the room above min size", minSize: "3", firstMarked: true, wantReplicas: 3, wantMarked: 2},
		{name: "a ready machine in the request is never dropped silently", minSize: "3", withReady: true, wantReplicas: 4, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			controller := NewTestMachineController(t)
			defer controller.Stop()

			testConfig := NewTestConfigBuilder().ForMachineDeployment().WithNodeCount(4).WithAnnotations(map[string]string{
				nodeGroupMinSizeAnnotationKey: tc.minSize,
				nodeGroupMaxSizeAnnotationKey: "10",
			}).Build()
			if err := controller.AddTestConfigs(testConfig); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			var nodes []*corev1.Node
			for i, m := range testConfig.machines[:2] {
				machine := m.DeepCopy()
				if i == 0 && tc.firstMarked {
					machine.SetAnnotations(map[string]string{machineDeleteAnnotationKey: time.Now().String()})
				}
				unstructured.RemoveNestedField(machine.Object, "spec", "providerID")
				unstructured.RemoveNestedField(machine.Object, "status", "nodeRef")
				if err := unstructured.SetNestedField(machine.Object, "HCloudMachine", "spec", "infrastructureRef", "kind"); err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if err := unstructured.SetNestedSlice(machine.Object, []interface{}{failedInfrastructureReady()}, "status", "conditions"); err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if err := controller.UpdateResource(controller.machineInformer, controller.machineResource, machine); err != nil {
					t.Fatalf("unexpected error updating machine: %v", err)
				}
				nodes = append(nodes, &corev1.Node{Spec: corev1.NodeSpec{
					ProviderID: createFailedMachineNormalizedProviderID(machine.GetNamespace(), machine.GetName()),
				}})
			}
			if tc.withReady {
				nodes[1] = testConfig.nodes[2]
			}

			nodegroups, err := controller.nodeGroups()
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if l := len(nodegroups); l != 1 {
				t.Fatalf("expected 1 nodegroup, got %d", l)
			}

			if err := nodegroups[0].DeleteNodes(nodes); (err != nil) != tc.wantErr {
				t.Fatalf("expected error=%v, got %v", tc.wantErr, err)
			}

			replicas, err := nodegroups[0].(*nodegroup).scalableResource.Replicas()
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if replicas != tc.wantReplicas {
				t.Errorf("expected %d replicas, got %d", tc.wantReplicas, replicas)
			}

			marked := 0
			for i, m := range testConfig.machines {
				machine, err := controller.managementClient.Resource(controller.machineResource).Namespace(m.GetNamespace()).Get(context.TODO(), m.GetName(), metav1.GetOptions{})
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if _, found := machine.GetAnnotations()[machineDeleteAnnotationKey]; found {
					marked++
					if i >= 2 {
						t.Errorf("ready machine %q is marked for deletion", machine.GetName())
					}
				}
			}
			if marked != tc.wantMarked {
				t.Errorf("expected %d machines marked for deletion, got %d", tc.wantMarked, marked)
			}
		})
	}
}

func TestDeleteFailedHCloudMachineKeepsReadyMachines(t *testing.T) {
	for _, tc := range []struct {
		name         string
		rollingOut   bool
		wantReplicas int
		wantErr      bool
	}{
		{name: "the machine is not deleted between the calls", wantReplicas: 9},
		{name: "rollout in progress", rollingOut: true, wantReplicas: 10, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			controller := NewTestMachineController(t)
			defer controller.Stop()

			testConfig := NewTestConfigBuilder().ForMachineDeployment().WithNodeCount(10).WithAnnotations(map[string]string{
				nodeGroupMinSizeAnnotationKey: "1",
				nodeGroupMaxSizeAnnotationKey: "10",
			}).Build()
			testConfig.machineSet.SetAnnotations(map[string]string{machineDeploymentRevisionAnnotation: "2"})
			testConfig.machineSet.SetLabels(map[string]string{machineDeploymentNameLabel: testConfig.machineDeployment.GetName()})
			if err := controller.AddTestConfigs(testConfig); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if tc.rollingOut {
				oldMachineSet := testConfig.machineSet.DeepCopy()
				oldMachineSet.SetName("old-revision")
				oldMachineSet.SetUID("old-revision")
				oldMachineSet.SetAnnotations(map[string]string{machineDeploymentRevisionAnnotation: "1"})
				if err := controller.CreateResource(controller.machineSetInformer, controller.machineSetResource, oldMachineSet); err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
			}

			machine := testConfig.machines[0].DeepCopy()
			unstructured.RemoveNestedField(machine.Object, "spec", "providerID")
			unstructured.RemoveNestedField(machine.Object, "status", "nodeRef")
			if err := unstructured.SetNestedField(machine.Object, "HCloudMachine", "spec", "infrastructureRef", "kind"); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if err := unstructured.SetNestedSlice(machine.Object, []interface{}{failedInfrastructureReady()}, "status", "conditions"); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if err := controller.UpdateResource(controller.machineInformer, controller.machineResource, machine); err != nil {
				t.Fatalf("unexpected error updating machine: %v", err)
			}
			node := &corev1.Node{Spec: corev1.NodeSpec{
				ProviderID: createFailedMachineNormalizedProviderID(machine.GetNamespace(), machine.GetName()),
			}}

			for i := 0; i < 3; i++ {
				nodegroups, err := controller.nodeGroups()
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if err := nodegroups[0].DeleteNodes([]*corev1.Node{node}); (err != nil) != tc.wantErr {
					t.Fatalf("call %d: expected error=%v, got %v", i+1, tc.wantErr, err)
				}
				// Wait until the informer has the annotation set by the first call.
				if err := wait.PollUntilContextTimeout(context.Background(), 10*time.Millisecond, 5*time.Second, true, func(context.Context) (bool, error) {
					cached, err := controller.findMachine(machine.GetNamespace() + "/" + machine.GetName())
					if err != nil || cached == nil {
						return false, err
					}
					_, marked := cached.GetAnnotations()[machineDeleteAnnotationKey]
					return marked != tc.wantErr, nil
				}); err != nil {
					t.Fatalf("call %d: unexpected deletion mark on the machine: %v", i+1, err)
				}
				replicas, err := nodegroups[0].(*nodegroup).scalableResource.Replicas()
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if replicas != tc.wantReplicas {
					t.Fatalf("call %d: expected %d replicas, got %d", i+1, tc.wantReplicas, replicas)
				}
			}
		})
	}
}

// During a rollout, Cluster API takes a lower replica count from the old MachineSets, so
// DecreaseTargetSize would remove a running node instead of the failed Machine of the new MachineSet.
func TestDecreaseTargetSizeKeepsRunningNodesDuringRollout(t *testing.T) {
	for _, tc := range []struct {
		name         string
		rollingOut   bool
		wantReplicas int
		wantErr      bool
	}{
		{name: "no rollout", wantReplicas: 2},
		{name: "rollout with maxUnavailable 1", rollingOut: true, wantReplicas: 3, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			controller := NewTestMachineController(t)
			defer controller.Stop()

			testConfig := NewTestConfigBuilder().ForMachineDeployment().WithNodeCount(3).WithAnnotations(map[string]string{
				nodeGroupMinSizeAnnotationKey: "1",
				nodeGroupMaxSizeAnnotationKey: "10",
			}).Build()
			testConfig.machineSet.SetAnnotations(map[string]string{machineDeploymentRevisionAnnotation: "2"})
			testConfig.machineSet.SetLabels(map[string]string{machineDeploymentNameLabel: testConfig.machineDeployment.GetName()})
			if err := controller.AddTestConfigs(testConfig); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			// Cluster API removed one old node first. The two old Machines still run, and the new
			// Machine that replaces the removed node failed.
			oldMachineSet := testConfig.machineSet.DeepCopy()
			oldMachineSet.SetName("old-revision")
			oldMachineSet.SetUID("old-revision")
			oldMachineSet.SetAnnotations(map[string]string{machineDeploymentRevisionAnnotation: "1"})
			if err := unstructured.SetNestedField(oldMachineSet.Object, int64(2), "spec", "replicas"); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.rollingOut {
				if err := controller.CreateResource(controller.machineSetInformer, controller.machineSetResource, oldMachineSet); err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
			}

			for i, m := range testConfig.machines {
				machine := m.DeepCopy()
				if i == 0 {
					unstructured.RemoveNestedField(machine.Object, "spec", "providerID")
					unstructured.RemoveNestedField(machine.Object, "status", "nodeRef")
					if err := unstructured.SetNestedField(machine.Object, "HCloudMachine", "spec", "infrastructureRef", "kind"); err != nil {
						t.Fatalf("unexpected error: %v", err)
					}
					if err := unstructured.SetNestedSlice(machine.Object, []interface{}{failedInfrastructureReady()}, "status", "conditions"); err != nil {
						t.Fatalf("unexpected error: %v", err)
					}
				} else if tc.rollingOut {
					owner := machine.GetOwnerReferences()[0]
					owner.Name = oldMachineSet.GetName()
					owner.UID = oldMachineSet.GetUID()
					machine.SetOwnerReferences([]metav1.OwnerReference{owner})
				}
				if err := controller.UpdateResource(controller.machineInformer, controller.machineResource, machine); err != nil {
					t.Fatalf("unexpected error updating machine: %v", err)
				}
			}

			nodegroups, err := controller.nodeGroups()
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if l := len(nodegroups); l != 1 {
				t.Fatalf("expected 1 nodegroup, got %d", l)
			}
			ng := nodegroups[0].(*nodegroup)
			if rollingOut, err := ng.IsMachineDeploymentAndRollingOut(); err != nil || rollingOut != tc.rollingOut {
				t.Fatalf("expected rollingOut=%v, got %v (err %v)", tc.rollingOut, rollingOut, err)
			}

			// fixNodeGroupSize asks for this decrease after max-node-provision-time, because the
			// target size is 3 and only 2 nodes are registered.
			if err := ng.DecreaseTargetSize(-1); (err != nil) != tc.wantErr {
				t.Errorf("expected error=%v, got %v", tc.wantErr, err)
			}

			replicas, err := ng.scalableResource.Replicas()
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if replicas != tc.wantReplicas {
				t.Errorf("expected %d replicas, got %d", tc.wantReplicas, replicas)
			}
		})
	}
}
