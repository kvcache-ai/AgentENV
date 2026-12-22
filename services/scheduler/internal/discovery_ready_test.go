package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"agentenv/services/shared/config"

	"go.uber.org/zap"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

// Issue ④ (#341 maintainer review): the discovery ready signal must not fire
// before the registry actually holds the discovered nodes. Leader election
// waits on this signal; if it fires early, an early acquisition captures an
// empty registry and recovers nothing.

func discoveryReadyFixture() *discoveryv1.EndpointSlice {
	serving := true
	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "agentenv-nodes-abc",
			Namespace: "default",
			Labels:    map[string]string{discoveryv1.LabelServiceName: "agentenv-nodes"},
		},
		Ports: []discoveryv1.EndpointPort{{Port: ptrInt32(8000)}},
		Endpoints: []discoveryv1.Endpoint{{
			Addresses:  []string{"10.0.0.9"},
			Conditions: discoveryv1.EndpointConditions{Serving: &serving},
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", Name: "node-a"},
		}},
	}
}

func ptrInt32(v int32) *int32 { return &v }

func TestDiscoveryPublishesPodAffinityLabelUpdates(t *testing.T) {
	slice := discoveryReadyFixture()
	slice.Endpoints[0].TargetRef.UID = "node-a-uid"
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "node-a", Namespace: "default", UID: "node-a-uid",
		Labels: map[string]string{"pool": "gpu"},
	}}
	client := fake.NewSimpleClientset(slice, pod)
	registry := NewAtomicNodeRegistry(nil, defaultObservedReportTTL)
	ready := make(chan struct{})
	discovery, err := newKubernetesDiscoveryWithClient(
		nil, config.SchedulerDiscoveryKubernetesConfig{
			Namespace: "default", ServiceName: "agentenv-nodes", Port: 8000,
			IgnorePodSelector: "ignore=true", NoSchedulePodSelector: "draining=true",
		}, []string{"pool"}, registry, client, ready,
	)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- discovery.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("discovery did not become ready")
	}
	for _, action := range client.Actions() {
		if action.GetResource().Resource == "nodes" {
			t.Fatal("Pod affinity must not require Node permissions")
		}
	}
	gpu := map[string]string{"pool": "gpu"}
	cpu := map[string]string{"pool": "cpu"}
	if nodes := registry.SchedulingCandidates(gpu); len(nodes) != 1 || nodes[0].ID != pod.Name {
		t.Fatalf("ready before initial labels were published: %v", nodes)
	}

	pods := client.CoreV1().Pods(pod.Namespace)
	for _, tc := range []struct {
		labels map[string]string
		active int
		total  int
		cpu    int
	}{
		{map[string]string{"pool": "cpu"}, 1, 1, 1},
		{map[string]string{"pool": "cpu", "draining": "true"}, 0, 1, 0},
		{map[string]string{"pool": "cpu", "draining": "true", "ignore": "true"}, 0, 0, 0},
		{map[string]string{"pool": "cpu"}, 1, 1, 1},
		{nil, 1, 1, 0},
		{map[string]string{"pool": "cpu"}, 1, 1, 1},
	} {
		pod.Labels = tc.labels
		if _, err := pods.Update(ctx, pod, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		err := wait.PollUntilContextTimeout(ctx, 10*time.Millisecond, time.Second, true, func(context.Context) (bool, error) {
			return len(registry.Snapshot(false)) == tc.active &&
				len(registry.Snapshot(true)) == tc.total &&
				len(registry.SchedulingCandidates(cpu)) == tc.cpu &&
				len(registry.SchedulingCandidates(gpu)) == 0, nil
		})
		if err != nil {
			t.Fatalf("registry did not reflect labels %v: %v", tc.labels, err)
		}
	}
	if err := pods.Delete(ctx, pod.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := wait.PollUntilContextTimeout(ctx, 10*time.Millisecond, time.Second, true, func(context.Context) (bool, error) {
		return len(registry.SchedulingCandidates(cpu)) == 0, nil
	}); err != nil {
		t.Fatal("deleted Pod still supplies affinity labels")
	}
	// An EndpointSlice can briefly retain the reference to a deleted Pod.
	replacement := pod.DeepCopy()
	replacement.UID = "replacement-uid"
	if _, err := pods.Create(ctx, replacement, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := wait.PollUntilContextTimeout(ctx, 10*time.Millisecond, time.Second, true, func(context.Context) (bool, error) {
		_, exists, err := discovery.affinityPodInformer.GetStore().GetByKey(pod.Namespace + "/" + pod.Name)
		return exists, err
	}); err != nil {
		t.Fatal(err)
	}
	discovery.syncFromStore()
	if nodes := registry.SchedulingCandidates(cpu); len(nodes) != 0 {
		t.Fatalf("stale EndpointSlice reference acquired replacement labels: %v", nodes)
	}
}

func TestDiscoveryPublishesNodeAffinityLabelUpdates(t *testing.T) {
	slice := discoveryReadyFixture()
	slice.Endpoints[0].TargetRef.UID = "pod-uid"
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: "node-a", Namespace: "default", UID: "pod-uid",
			Labels: map[string]string{"pool": "pod-only"},
		},
		Spec: corev1.PodSpec{NodeName: "worker-a"},
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name: "worker-a", Labels: map[string]string{"pool": "gpu", "unconfigured": "value", "ignore": "true"},
	}}
	client := fake.NewSimpleClientset(slice, pod, node)
	registry := NewAtomicNodeRegistry(nil, defaultObservedReportTTL)
	ready := make(chan struct{})
	discovery, err := newKubernetesDiscoveryWithClient(nil, config.SchedulerDiscoveryKubernetesConfig{
		Namespace: "default", ServiceName: "agentenv-nodes", Port: 8000,
		AffinityLabelSource: "node", IgnorePodSelector: "ignore=true", NoSchedulePodSelector: "draining=true",
	}, []string{"pool"}, registry, client, ready)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- discovery.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("discovery did not become ready")
	}
	if got := registry.SchedulingCandidates(map[string]string{"pool": "gpu"}); len(got) != 1 {
		t.Fatalf("ready before Node labels were published: %v", got)
	}
	if got := registry.SchedulingCandidates(map[string]string{"unconfigured": "value"}); len(got) != 0 {
		t.Fatalf("unconfigured Node label was published: %v", got)
	}
	waitForLabels := func(want map[string]string) {
		t.Helper()
		if err := wait.PollUntilContextTimeout(ctx, 10*time.Millisecond, time.Second, true, func(context.Context) (bool, error) {
			for _, value := range []string{"gpu", "cpu", "", "pod-only"} {
				nodes := registry.SchedulingCandidates(map[string]string{"pool": value})
				if want != nil && want["pool"] == value {
					if len(nodes) != 1 || nodes[0].ID != pod.Name {
						return false, nil
					}
				} else if len(nodes) != 0 {
					return false, nil
				}
			}
			return true, nil
		}); err != nil {
			t.Fatalf("registry did not reflect Node labels %v: %v", want, err)
		}
	}
	nodes := client.CoreV1().Nodes()
	for _, nodeLabels := range []map[string]string{{"pool": "cpu"}, nil, {"pool": ""}, {"pool": "gpu"}} {
		node.Labels = nodeLabels
		if _, err := nodes.Update(ctx, node, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		waitForLabels(nodeLabels)
	}
	if err := nodes.Delete(ctx, node.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	waitForLabels(nil)
	if _, err := nodes.Create(ctx, node, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	waitForLabels(node.Labels)

	// Drain selectors still come from the Pod when affinity comes from the Node.
	pods := client.CoreV1().Pods(pod.Namespace)
	pod.Labels["draining"] = "true"
	if _, err := pods.Update(ctx, pod, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	waitForLabels(nil)
	if len(registry.Snapshot(true)) != 1 {
		t.Fatal("draining Pod should remain discoverable")
	}
	if err := pods.Delete(ctx, pod.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	// A rollout creates a new Pod with no manually applied labels.
	pod.Name, pod.UID, pod.Labels = "node-b", "replacement-uid", nil
	if _, err := pods.Create(ctx, pod, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	slice.Endpoints[0].TargetRef.Name = pod.Name
	slice.Endpoints[0].TargetRef.UID = pod.UID
	if _, err := client.DiscoveryV1().EndpointSlices(slice.Namespace).Update(ctx, slice, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	waitForLabels(node.Labels)
}

func TestDiscoveryWaitsForNodeAffinityCache(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client := fake.NewSimpleClientset(discoveryReadyFixture())
	listStarted, releaseList := make(chan struct{}, 1), make(chan struct{})
	client.PrependReactor("list", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
		select {
		case listStarted <- struct{}{}:
		default:
		}
		select {
		case <-releaseList:
			return false, nil, nil
		default:
			return true, nil, errors.New("Node list is not yet available")
		}
	})
	registry := NewAtomicNodeRegistry(nil, defaultObservedReportTTL)
	ready := make(chan struct{})
	discovery, err := newKubernetesDiscoveryWithClient(nil, config.SchedulerDiscoveryKubernetesConfig{
		Namespace: "default", ServiceName: "agentenv-nodes", Port: 8000, AffinityLabelSource: "node",
	}, []string{"pool"}, registry, client, ready)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- discovery.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	select {
	case <-listStarted:
	case <-ctx.Done():
		t.Fatal("discovery did not request Nodes")
	}
	// Even with EndpointSlices cached, discovery cannot publish a partial registry.
	if err := wait.PollUntilContextTimeout(ctx, 10*time.Millisecond, time.Second, true, func(context.Context) (bool, error) {
		return discovery.endpointSliceInformer.HasSynced(), nil
	}); err != nil {
		t.Fatal(err)
	}
	discovery.syncFromStore()
	if got := registry.Snapshot(false); len(got) != 0 {
		t.Fatalf("registry published before Node cache synced: %v", got)
	}
	select {
	case <-ready:
		t.Fatal("ready fired before Node cache synced")
	default:
	}
	close(releaseList)
	select {
	case <-ready:
	case <-ctx.Done():
		t.Fatal("discovery did not become ready after Node cache synced")
	}
}

// Hold the registry's write lock so syncFromStore's Set is blocked. With the
// bug (close before syncFromStore), ready still fires in that window — a
// deterministic red. With the fix (close after syncFromStore), ready cannot
// fire while Set is blocked; it fires only after we release the lock, with
// the registry already populated.
func TestDiscoveryReadyFiresAfterRegistryPopulated(t *testing.T) {
	clientset := fake.NewSimpleClientset(discoveryReadyFixture())
	registry := NewAtomicNodeRegistry(nil, 30*time.Second)
	ready := make(chan struct{})

	d, err := newKubernetesDiscoveryWithClient(
		zap.NewNop(),
		config.SchedulerDiscoveryKubernetesConfig{
			Namespace:   "default",
			ServiceName: "agentenv-nodes",
			Port:        8000,
		},
		nil,
		registry,
		clientset,
		ready,
	)
	if err != nil {
		t.Fatalf("build discovery: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	registry.mu.Lock()
	go func() { _ = d.Run(ctx) }()

	select {
	case <-ready:
		registry.mu.Unlock()
		t.Fatal("ready fired while the registry was still unpopulated (Set blocked by the test lock)")
	case <-time.After(5 * time.Second):
		// Correct behavior: ready cannot fire until syncFromStore completes.
		registry.mu.Unlock()
	}

	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("ready never fired after releasing the lock")
	}
	if got := len(registry.Snapshot(false)); got == 0 {
		t.Fatal("ready fired but the registry is empty")
	}
}
