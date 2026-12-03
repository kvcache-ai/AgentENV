package scheduler

import (
	"encoding/json"
	"slices"

	schedulerv1 "agentenv/services/api/proto"

	lru "github.com/hashicorp/golang-lru/v2"
)

const maxAffinityRoundRobinGroups = 1024

// WithAffinityStrict rejects scheduling when no eligible node matches the requested affinity labels.
func WithAffinityStrict(strict bool) ServiceOption {
	return func(s *Service) {
		s.affinityStrict = strict
	}
}

type labelAffinity struct {
	keys             []string
	roundRobinGroups *lru.Cache[string, *RoundRobinStrategy]
}

// WithAffinityLabelKeys prefers eligible nodes matching configured metadata keys.
func WithAffinityLabelKeys(keys []string) ServiceOption {
	return func(s *Service) {
		if len(keys) == 0 {
			return
		}
		affinity := &labelAffinity{keys: slices.Clone(keys)}
		if _, ok := s.strategy.(*RoundRobinStrategy); ok {
			// The fixed positive capacity is valid for the LRU constructor.
			affinity.roundRobinGroups, _ = lru.New[string, *RoundRobinStrategy](maxAffinityRoundRobinGroups)
		}
		s.affinity = affinity
	}
}

func (a *labelAffinity) preferredLabels(hint *schedulerv1.ScheduleRequestHint) map[string]string {
	var metadata map[string]string
	switch kind := hint.GetKind().(type) {
	case *schedulerv1.ScheduleRequestHint_NewSandbox:
		metadata = kind.NewSandbox.GetMetadata()
	case *schedulerv1.ScheduleRequestHint_NewColdSandbox:
		metadata = kind.NewColdSandbox.GetMetadata()
	default:
		return nil
	}
	return selectLabelKeys(metadata, a.keys)
}

func selectLabelKeys(labels map[string]string, keys []string) map[string]string {
	var selected map[string]string
	for _, key := range keys {
		if value, exists := labels[key]; exists {
			if selected == nil {
				selected = make(map[string]string)
			}
			selected[key] = value
		}
	}
	return selected
}

func (a *labelAffinity) strategyForLabels(strategy Strategy, labels map[string]string) Strategy {
	if a.roundRobinGroups == nil {
		return strategy
	}
	// JSON sorts map keys and keeps keys and values unambiguous.
	encoded, _ := json.Marshal(labels)
	key := string(encoded)
	if group, ok := a.roundRobinGroups.Get(key); ok {
		return group
	}
	group := &RoundRobinStrategy{}
	if previous, found, _ := a.roundRobinGroups.PeekOrAdd(key, group); found {
		return previous
	}
	return group
}
