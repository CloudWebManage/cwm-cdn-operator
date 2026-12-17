package controller

import (
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"testing"
)

func TestTLSRolloutReadiness(t *testing.T) {
	n := int32(1)
	d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Generation: 2}, Spec: appsv1.DeploymentSpec{Replicas: &n}, Status: appsv1.DeploymentStatus{ReadyReplicas: 1, AvailableReplicas: 1, Replicas: 1, UpdatedReplicas: 1, ObservedGeneration: 1}}
	if isDeploymentReady(d) {
		t.Fatal("old observed generation accepted")
	}
	d.Status.ObservedGeneration = 2
	d.Status.UpdatedReplicas = 0
	if isDeploymentReady(d) {
		t.Fatal("old ready pod accepted")
	}
	d.Status.UpdatedReplicas = 1
	if !isDeploymentReady(d) {
		t.Fatal("completed rollout rejected")
	}
	d.Status.TerminatingReplicas = &n
	if isDeploymentReady(d) {
		t.Fatal("old pods still draining with the previous policy accepted")
	}
	zero := int32(0)
	d.Status.TerminatingReplicas = &zero
	if !isDeploymentReady(d) {
		t.Fatal("fully drained rollout rejected")
	}
	d.Status.Replicas = 2
	if isDeploymentReady(d) {
		t.Fatal("old replicas still serving accepted")
	}
}
