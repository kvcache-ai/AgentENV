package scheduler

import (
	"context"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"time"

	"agentenv/services/shared/config"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"

	"go.uber.org/zap"
)

const kubernetesDiscoveryCacheSyncTimeout = 30 * time.Second

type KubernetesDiscovery struct {
	ready                 chan<- struct{}
	logger                *zap.Logger
	config                config.SchedulerDiscoveryKubernetesConfig
	registry              *AtomicNodeRegistry
	endpointSliceInformer cache.SharedIndexInformer
	ignorePodInformer     cache.SharedIndexInformer
	noSchedulePodInformer cache.SharedIndexInformer
	affinityPodInformer   cache.SharedIndexInformer
	affinityNodeInformer  cache.SharedIndexInformer
	health                *informerHealth
	healthCallback        func(bool)
	affinityLabelKeys     []string
	ignorePodSelector     labels.Selector
	noSchedulePodSelector labels.Selector
	syncMu                sync.Mutex
}

// NewKubernetesDiscovery builds discovery. When ready is non-nil, it is
// closed once the initial informer cache sync completes (the first time the
// registry actually reflects the cluster); leader election waits on it so an
// early acquisition cannot capture an empty registry (#341 review).
// Discovery owns the close: pass nil whenever startup does not wait, or the
// post-sync close panics as "close of closed channel" (#341 review,
// guozy18).
func NewKubernetesDiscovery(
	logger *zap.Logger,
	cfg config.SchedulerDiscoveryKubernetesConfig,
	affinityLabelKeys []string,
	registry *AtomicNodeRegistry,
	ready chan<- struct{},
) (*KubernetesDiscovery, error) {
	restConfig, err := rest.InClusterConfig()
	if err != nil {
		return nil, fmt.Errorf("load in-cluster kubernetes config: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(restConfig)
	if err != nil {
		return nil, fmt.Errorf("build kubernetes client: %w", err)
	}
	return newKubernetesDiscoveryWithClient(logger, cfg, affinityLabelKeys, registry, clientset, ready)
}

// newKubernetesDiscoveryWithClient is the test seam: same wiring, but with
// the clientset injected instead of built from in-cluster config.
func newKubernetesDiscoveryWithClient(
	logger *zap.Logger,
	cfg config.SchedulerDiscoveryKubernetesConfig,
	affinityLabelKeys []string,
	registry *AtomicNodeRegistry,
	clientset kubernetes.Interface,
	ready chan<- struct{},
) (*KubernetesDiscovery, error) {
	if logger == nil {
		logger = zap.NewNop()
	}
	if registry == nil {
		return nil, fmt.Errorf("registry is required")
	}

	ignorePodSelector, err := parseOptionalPodSelector(cfg.IgnorePodSelector, "ignore_pod_selector")
	if err != nil {
		return nil, err
	}
	noSchedulePodSelector, err := parseOptionalPodSelector(cfg.NoSchedulePodSelector, "no_schedule_pod_selector")
	if err != nil {
		return nil, err
	}

	health := newInformerHealth(time.Now)
	endpointSliceInformer := cache.NewSharedIndexInformer(
		health.wrap("endpointslices", &cache.ListWatch{
			ListFunc: func(options metav1.ListOptions) (runtime.Object, error) {
				options.LabelSelector = discoveryv1.LabelServiceName + "=" + cfg.ServiceName
				return clientset.DiscoveryV1().EndpointSlices(cfg.Namespace).List(context.TODO(), options)
			},
			WatchFunc: func(options metav1.ListOptions) (watch.Interface, error) {
				options.LabelSelector = discoveryv1.LabelServiceName + "=" + cfg.ServiceName
				return clientset.DiscoveryV1().EndpointSlices(cfg.Namespace).Watch(context.TODO(), options)
			},
		}),
		&discoveryv1.EndpointSlice{},
		0,
		cache.Indexers{},
	)

	discovery := &KubernetesDiscovery{
		ready:                 ready,
		logger:                logger,
		config:                cfg,
		registry:              registry,
		endpointSliceInformer: endpointSliceInformer,
		health:                health,
		affinityLabelKeys:     affinityLabelKeys,
		ignorePodSelector:     ignorePodSelector,
		noSchedulePodSelector: noSchedulePodSelector,
	}
	if len(affinityLabelKeys) != 0 {
		discovery.affinityPodInformer = newPodSelectorInformer(clientset, cfg.Namespace, "", health, "affinity-pods")
		discovery.affinityPodInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
			AddFunc:    func(_ interface{}) { discovery.syncFromStore() },
			DeleteFunc: func(_ interface{}) { discovery.syncFromStore() },
			UpdateFunc: func(oldObj, newObj interface{}) {
				oldPod, newPod := oldObj.(*corev1.Pod), newObj.(*corev1.Pod)
				if oldPod.UID != newPod.UID || oldPod.Spec.NodeName != newPod.Spec.NodeName || !maps.Equal(oldPod.Labels, newPod.Labels) {
					discovery.syncFromStore()
				}
			},
		})
		if cfg.AffinityLabelSource == "node" {
			discovery.affinityNodeInformer = newNodeInformer(clientset, health, "affinity-nodes")
			discovery.affinityNodeInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
				AddFunc:    func(_ interface{}) { discovery.syncFromStore() },
				DeleteFunc: func(_ interface{}) { discovery.syncFromStore() },
				UpdateFunc: func(oldObj, newObj interface{}) {
					oldNode, newNode := oldObj.(*corev1.Node), newObj.(*corev1.Node)
					if !maps.Equal(oldNode.Labels, newNode.Labels) {
						discovery.syncFromStore()
					}
				},
			})
		}
	} else {
		if ignorePodSelector != nil {
			discovery.ignorePodInformer = newPodSelectorInformer(clientset, cfg.Namespace, cfg.IgnorePodSelector, health, "ignore-pods")
		}
		if noSchedulePodSelector != nil {
			discovery.noSchedulePodInformer = newPodSelectorInformer(clientset, cfg.Namespace, cfg.NoSchedulePodSelector, health, "no-schedule-pods")
		}
	}
	addSyncEventHandler(endpointSliceInformer, discovery.syncFromStore)
	addSyncEventHandler(discovery.ignorePodInformer, discovery.syncFromStore)
	addSyncEventHandler(discovery.noSchedulePodInformer, discovery.syncFromStore)

	return discovery, nil
}

func parseOptionalPodSelector(raw string, field string) (labels.Selector, error) {
	selector := strings.TrimSpace(raw)
	if selector == "" {
		return nil, nil
	}
	parsed, err := labels.Parse(selector)
	if err != nil {
		return nil, fmt.Errorf("scheduler.discovery.kubernetes.%s is invalid: %w", field, err)
	}
	return parsed, nil
}

func newNodeInformer(
	clientset kubernetes.Interface,
	health *informerHealth,
	name string,
) cache.SharedIndexInformer {
	return cache.NewSharedIndexInformer(
		health.wrap(name, &cache.ListWatch{
			ListFunc: func(options metav1.ListOptions) (runtime.Object, error) {
				return clientset.CoreV1().Nodes().List(context.TODO(), options)
			},
			WatchFunc: func(options metav1.ListOptions) (watch.Interface, error) {
				return clientset.CoreV1().Nodes().Watch(context.TODO(), options)
			},
		}),
		&corev1.Node{},
		0,
		cache.Indexers{},
	)
}

func newPodSelectorInformer(
	clientset kubernetes.Interface,
	namespace string,
	selector string,
	health *informerHealth,
	name string,
) cache.SharedIndexInformer {
	return cache.NewSharedIndexInformer(
		health.wrap(name, &cache.ListWatch{
			ListFunc: func(options metav1.ListOptions) (runtime.Object, error) {
				options.LabelSelector = selector
				return clientset.CoreV1().Pods(namespace).List(context.TODO(), options)
			},
			WatchFunc: func(options metav1.ListOptions) (watch.Interface, error) {
				options.LabelSelector = selector
				return clientset.CoreV1().Pods(namespace).Watch(context.TODO(), options)
			},
		}),
		&corev1.Pod{},
		0,
		cache.Indexers{},
	)
}

func addSyncEventHandler(informer cache.SharedIndexInformer, sync func()) {
	if informer == nil {
		return
	}
	informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(_ interface{}) {
			sync()
		},
		UpdateFunc: func(_, _ interface{}) {
			sync()
		},
		DeleteFunc: func(_ interface{}) {
			sync()
		},
	})
}

func (d *KubernetesDiscovery) SetHealthCallback(callback func(bool)) {
	d.healthCallback = callback
}

func (d *KubernetesDiscovery) reportHealth(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	if d.healthCallback != nil {
		d.healthCallback(d.health.Healthy())
	}
}

func (d *KubernetesDiscovery) Run(ctx context.Context) error {
	d.reportHealth(ctx)
	informerCtx, stopInformers := context.WithCancel(ctx)
	defer stopInformers()
	var cacheSyncs []cache.InformerSynced
	for _, informer := range d.informers() {
		if informer != nil {
			go informer.Run(informerCtx.Done())
			cacheSyncs = append(cacheSyncs, informer.HasSynced)
		}
	}

	syncCtx, cancelSync := context.WithTimeout(ctx, kubernetesDiscoveryCacheSyncTimeout)
	defer cancelSync()
	if !cache.WaitForCacheSync(syncCtx.Done(), cacheSyncs...) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := syncCtx.Err(); err != nil {
			return fmt.Errorf("kubernetes discovery cache sync timed out after %s", kubernetesDiscoveryCacheSyncTimeout)
		}
	}
	d.syncFromStore()

	// Publish discovery freshness before signaling election readiness, so a
	// newly acquired leader does not briefly report itself ready ahead of the
	// first fresh discovery report.
	d.reportHealth(ctx)
	// Signal only after the registry reflects the cluster: closing before
	// syncFromStore lets the election gate fire with an empty registry
	// (#341 maintainer review, issue ④).
	if d.ready != nil {
		close(d.ready)
	}

	if d.healthCallback != nil {
		ticker := time.NewTicker(kubernetesDiscoveryHealthCheckPeriod)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-ticker.C:
				d.reportHealth(ctx)
			}
		}
	}

	<-ctx.Done()
	return ctx.Err()
}

func (d *KubernetesDiscovery) syncFromStore() {
	d.syncMu.Lock()
	defer d.syncMu.Unlock()
	if !d.cacheSynced() {
		return
	}

	objects := d.endpointSliceInformer.GetStore().List()
	var labelsByID map[string]map[string]string
	var classify classifyEndpoint
	if d.affinityPodInformer != nil {
		labelsByID = make(map[string]map[string]string)
		classify = func(ref *corev1.ObjectReference) (ignore, noSchedule bool) {
			pod := d.podForEndpoint(ref)
			if pod == nil {
				delete(labelsByID, ref.Name)
				return false, false
			}
			podLabels := labels.Set(pod.Labels)
			if d.ignorePodSelector != nil && d.ignorePodSelector.Matches(podLabels) {
				return true, false
			}
			labelsByID[ref.Name] = d.affinityLabelsForPod(pod)
			return false, d.noSchedulePodSelector != nil && d.noSchedulePodSelector.Matches(podLabels)
		}
	}
	active, lingering := nodesFromEndpointSliceObjects(objects, d.config, classify)
	if classify == nil {
		active, lingering = d.filterNodesByPodLabels(active, lingering)
	}
	d.registry.SetWithLabels(active, lingering, labelsByID)

	d.logger.Debug("scheduler refreshed kubernetes-discovered nodes",
		zap.String("namespace", d.config.Namespace),
		zap.String("service_name", d.config.ServiceName),
		zap.Int("active_count", len(active)),
		zap.Int("lingering_count", len(lingering)),
	)
}

func (d *KubernetesDiscovery) cacheSynced() bool {
	if d.endpointSliceInformer == nil {
		return false
	}
	for _, informer := range d.informers() {
		if informer != nil && !informer.HasSynced() {
			return false
		}
	}
	return true
}

func (d *KubernetesDiscovery) informers() [5]cache.SharedIndexInformer {
	return [5]cache.SharedIndexInformer{
		d.endpointSliceInformer, d.ignorePodInformer, d.noSchedulePodInformer, d.affinityPodInformer, d.affinityNodeInformer,
	}
}

func (d *KubernetesDiscovery) affinityLabelsForPod(pod *corev1.Pod) map[string]string {
	if d.affinityNodeInformer == nil {
		return selectLabelKeys(pod.Labels, d.affinityLabelKeys)
	}
	obj, _, err := d.affinityNodeInformer.GetStore().GetByKey(pod.Spec.NodeName)
	node, ok := obj.(*corev1.Node)
	if err != nil || !ok {
		return nil
	}
	return selectLabelKeys(node.Labels, d.affinityLabelKeys)
}

func (d *KubernetesDiscovery) podForEndpoint(ref *corev1.ObjectReference) *corev1.Pod {
	if ref.Kind != "Pod" || (ref.Namespace != "" && ref.Namespace != d.config.Namespace) {
		return nil
	}
	obj, _, err := d.affinityPodInformer.GetStore().GetByKey(d.config.Namespace + "/" + ref.Name)
	pod, ok := obj.(*corev1.Pod)
	if err != nil || !ok || (ref.UID != "" && ref.UID != pod.UID) {
		return nil
	}
	return pod
}

type classifyEndpoint func(ref *corev1.ObjectReference) (ignore, noSchedule bool)

func nodesFromEndpointSliceObjects(objects []interface{}, cfg config.SchedulerDiscoveryKubernetesConfig, classify classifyEndpoint) ([]Node, []Node) {
	slices := make([]*discoveryv1.EndpointSlice, 0, len(objects))
	for _, object := range objects {
		slice, ok := object.(*discoveryv1.EndpointSlice)
		if !ok || slice == nil {
			continue
		}
		slices = append(slices, slice)
	}
	return collectEndpointSliceNodes(slices, cfg, classify)
}

func collectEndpointSliceNodes(slices []*discoveryv1.EndpointSlice, cfg config.SchedulerDiscoveryKubernetesConfig, classify classifyEndpoint) (active []Node, lingering []Node) {
	if len(slices) == 0 {
		return nil, nil
	}

	scheme := strings.TrimSpace(cfg.Scheme)
	if scheme == "" {
		scheme = "http"
	}

	activeByID := make(map[string]Node)
	lingeringByID := make(map[string]Node)
	for _, slice := range slices {
		if slice == nil {
			continue
		}
		if !hasMatchingEndpointPort(slice.Ports, cfg.Port) {
			continue
		}
		for _, endpoint := range slice.Endpoints {
			node, lingering, ok := nodeFromEndpoint(endpoint, cfg.Port, scheme)
			if !ok {
				continue
			}
			if classify != nil {
				ignore, noSchedule := classify(endpoint.TargetRef)
				if ignore {
					continue
				}
				lingering = lingering || noSchedule
			}
			if lingering {
				lingeringByID[node.ID] = node
			} else {
				activeByID[node.ID] = node
			}
		}
	}

	active = mapsValues(activeByID)
	lingering = mapsValues(lingeringByID)
	return
}

func mapsValues(m map[string]Node) []Node {
	nodes := make([]Node, 0, len(m))
	for _, node := range m {
		nodes = append(nodes, node)
	}
	return nodes
}

func hasMatchingEndpointPort(ports []discoveryv1.EndpointPort, port int32) bool {
	for _, candidate := range ports {
		if candidate.Port != nil && *candidate.Port == port {
			return true
		}
	}
	return false
}

func (d *KubernetesDiscovery) filterNodesByPodLabels(active []Node, lingering []Node) ([]Node, []Node) {
	if d.ignorePodInformer == nil && d.noSchedulePodInformer == nil {
		return active, lingering
	}

	activeByID := nodesByID(active)
	lingeringByID := nodesByID(lingering)
	for _, node := range append(append([]Node{}, active...), lingering...) {
		if node.ID == "" {
			continue
		}

		key := d.config.Namespace + "/" + node.ID
		if objectExistsInStore(d.ignorePodInformer, key) {
			delete(activeByID, node.ID)
			delete(lingeringByID, node.ID)
			continue
		}
		if objectExistsInStore(d.noSchedulePodInformer, key) {
			delete(activeByID, node.ID)
			lingeringByID[node.ID] = node
		}
	}

	return mapsValues(activeByID), mapsValues(lingeringByID)
}

func nodesByID(nodes []Node) map[string]Node {
	byID := make(map[string]Node, len(nodes))
	for _, node := range nodes {
		byID[node.ID] = node
	}
	return byID
}

func objectExistsInStore(informer cache.SharedIndexInformer, key string) bool {
	if informer == nil {
		return false
	}
	object, exists, err := informer.GetStore().GetByKey(key)
	return err == nil && exists && object != nil
}

// nodeFromEndpoint converts an EndpointSlice endpoint into a Node.
// It uses the Serving condition (not Ready) to decide whether the endpoint
// is usable, and Terminating to distinguish active from lingering nodes.
func nodeFromEndpoint(endpoint discoveryv1.Endpoint, port int32, scheme string) (node Node, lingering bool, ok bool) {
	serving := endpoint.Conditions.Serving != nil && *endpoint.Conditions.Serving
	if !serving {
		return Node{}, false, false
	}

	if endpoint.TargetRef == nil || endpoint.TargetRef.Name == "" {
		return Node{}, false, false
	}

	address, addrOK := selectRoutableEndpointAddress(endpoint.Addresses)
	if !addrOK {
		return Node{}, false, false
	}

	terminating := endpoint.Conditions.Terminating != nil && *endpoint.Conditions.Terminating

	hostPort := net.JoinHostPort(address, strconv.Itoa(int(port)))
	return Node{
		ID:       endpoint.TargetRef.Name,
		Endpoint: fmt.Sprintf("%s://%s", scheme, hostPort),
	}, terminating, true
}

func selectRoutableEndpointAddress(addresses []string) (string, bool) {
	for _, candidate := range addresses {
		address := strings.TrimSpace(candidate)
		if address == "" {
			continue
		}
		if _, err := netip.ParseAddr(address); err != nil {
			continue
		}
		return address, true
	}
	return "", false
}
