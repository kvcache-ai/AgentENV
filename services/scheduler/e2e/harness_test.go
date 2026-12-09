//go:build e2e

// Scheduler HA failover e2e tests (#259, review requirement R3).
// Runs against a Kind cluster with: scheduler x3 (leader election on,
// Redis bindings) and stub nodes (admin /nodes + heartbeats). The workflow
// builds and loads the images and applies services/scheduler/e2e/k8s.
package e2e

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	schedulerv1 "agentenv/services/api/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

var schedAddr = envOr("E2E_SCHED_ADDR", "127.0.0.1:19090")

func envOr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func kube(t *testing.T, args ...string) string {
	t.Helper()
	out, err := exec.Command("kubectl", args...).CombinedOutput()
	if err != nil {
		t.Fatalf("kubectl %s failed: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func dial(t *testing.T) schedulerv1.SchedulerClient {
	t.Helper()
	conn, err := grpc.NewClient(schedAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial %s: %v", schedAddr, err)
	}
	t.Cleanup(func() { conn.Close() })
	return schedulerv1.NewSchedulerClient(conn)
}

func eventually(t *testing.T, timeout time.Duration, what string, cond func() (bool, error)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ok, err := cond()
		if err == nil && ok {
			return
		}
		lastErr = err
		time.Sleep(300 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s (last error: %v)", what, lastErr)
}

func leaderIdentity(t *testing.T) string {
	t.Helper()
	out := kube(t, "get", "lease", "agentenv-scheduler", "-o", "jsonpath={.spec.holderIdentity}")
	return strings.TrimSpace(out)
}

var currentForward *exec.Cmd

// forwardLeader port-forwards to the current leader POD. kubectl port-forward
// to a Service can select a standby with no gRPC listener, so these tests
// target the leader pod directly and re-resolve it after every failover. Any
// previous forward is killed first, since the pod it targeted may have been
// deleted mid-test.
func forwardLeader(t *testing.T) {
	t.Helper()
	if currentForward != nil {
		_ = currentForward.Process.Kill()
		_ = currentForward.Wait()
		currentForward = nil
	}
	leader := leaderIdentity(t)
	eventually(t, 30*time.Second, "elected leader becomes ready", func() (bool, error) {
		leader = leaderIdentity(t)
		if leader == "" {
			return false, nil
		}
		for _, endpoint := range schedulerEndpoints(t) {
			if endpoint == leader {
				return true, nil
			}
		}
		return false, nil
	})
	cmd := exec.Command("kubectl", "port-forward", "pod/"+leader, "19090:9090")
	if err := cmd.Start(); err != nil {
		t.Fatalf("port-forward to leader %s: %v", leader, err)
	}
	currentForward = cmd
	t.Cleanup(func() {
		if currentForward == cmd {
			_ = cmd.Process.Kill()
			currentForward = nil
		}
	})
	// Probe the port with a real TCP dial: grpc.NewClient is lazy and would
	// report ready long before kubectl has the tunnel up.
	waitForTCPPort(t, "127.0.0.1:19090", "port-forward to leader "+leader)
}

// waitForTCPPort blocks until a local port-forward accepts TCP connections.
func waitForTCPPort(t *testing.T, addr, what string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
		if err == nil {
			conn.Close()
			return
		}
		time.Sleep(300 * time.Millisecond)
	}
	t.Fatalf("%s never came up", what)
}

func schedulerEndpoints(t *testing.T) []string {
	t.Helper()
	// Filter in Go instead of a JSONPath predicate: a rollout can briefly
	// publish endpoints: null, which is a valid transient, not a fatal error.
	out := kube(t, "get", "endpointslice", "-l", "kubernetes.io/service-name=agentenv-scheduler",
		"-o", "jsonpath={range .items[*].endpoints[*]}{.conditions.ready}{\" \"}{.targetRef.name}{\"\\n\"}{end}")
	var names []string
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == "true" && strings.HasPrefix(fields[1], "agentenv-scheduler-") {
			names = append(names, fields[1])
		}
	}
	return names
}

// Check pod IPs directly so Service readiness cannot hide a listening standby.
func TestOnlyLeaderAcceptsSchedulerConnections(t *testing.T) {
	var leader string
	var pods [][2]string
	eventually(t, 60*time.Second, "three running scheduler pods with a ready leader", func() (bool, error) {
		leader = leaderIdentity(t)
		if leader == "" {
			return false, nil
		}
		leaderReady := false
		for _, ep := range schedulerEndpoints(t) {
			if ep == leader {
				leaderReady = true
				break
			}
		}
		if !leaderReady {
			return false, nil
		}
		out := kube(t, "get", "pods", "-l", "app=agentenv-scheduler", "--field-selector=status.phase=Running",
			"-o", `jsonpath={range .items[*]}{.metadata.name}{"\t"}{.status.podIP}{"\t"}{.metadata.deletionTimestamp}{"\n"}{end}`)
		pods = pods[:0]
		for _, row := range strings.Split(out, "\n") {
			fields := strings.Fields(row)
			if len(fields) == 2 && net.ParseIP(fields[1]) != nil {
				pods = append(pods, [2]string{fields[0], fields[1]})
			}
		}
		if len(pods) != 3 {
			return false, nil
		}
		for _, pod := range pods {
			out, err := exec.Command("kubectl", "exec", "deploy/redis", "--",
				"wget", "-q", "-T", "2", "-O", "/dev/null",
				"http://"+net.JoinHostPort(pod[1], "9091")+"/livez").CombinedOutput()
			if err != nil {
				return false, fmt.Errorf("livez on %s (%s): %v: %s", pod[0], pod[1], err, strings.TrimSpace(string(out)))
			}
		}
		return true, nil
	})

	var leaders, standbys int
	for _, pod := range pods {
		name, ip := pod[0], pod[1]
		code := kube(t, "exec", "deploy/redis", "--", "sh", "-c", `nc -z -w 2 "$1" 9090; echo $?`, "probe", ip)
		if name == leader {
			leaders++
			if code != "0" {
				t.Fatalf("leader %s: nc exited %s", name, code)
			}
		} else {
			standbys++
			if code != "1" {
				t.Fatalf("standby %s: nc exited %s, want 1", name, code)
			}
		}
	}
	if leaders != 1 || standbys != 2 {
		t.Fatalf("expected 1 leader and 2 standbys, got %d and %d", leaders, standbys)
	}
}

// T1: kill the leader pod — a standby must take over within the lease
// budget, pre-existing bindings keep resolving through Redis, and
// scheduling resumes on freshly observed nodes.
func TestFailoverLeaderKill(t *testing.T) {
	forwardLeader(t)
	client := dial(t)
	ctx := context.Background()

	seedNode := firstDiscoveredNode(t, client)
	if _, err := client.RecordAssignment(ctx, &schedulerv1.RecordAssignmentRequest{
		SandboxId: "sbx-e2e-1",
		Node:      seedNode,
	}); err != nil {
		t.Fatalf("seed binding failed: %v", err)
	}
	// A real node reports an assigned sandbox in its next heartbeat, and
	// the roster is authoritative in ReconcileNode; mirror that here or the
	// first post-failover heartbeat deletes the binding as stale (run
	// 40444698982). assignOnStub heartbeats synchronously before returning.
	assignOnStub(t, seedNode.GetNodeId(), "sbx-e2e-1")

	// Continuous lookup during the failover: must never fail with NotFound.
	lookupErrs := make(chan error, 1)
	stop := make(chan struct{})
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			_, err := client.LookupNode(ctx, &schedulerv1.LookupNodeRequest{SandboxId: "sbx-e2e-1"})
			if err != nil {
				if s, ok := status.FromError(err); ok && strings.Contains(s.Message(), "not found") {
					lookupErrs <- fmt.Errorf("lookup returned not found mid-failover: %v", err)
					return
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
	}()
	defer close(stop)

	victim := leaderIdentity(t)
	t.Logf("killing leader pod %s", victim)
	kube(t, "delete", "pod", victim, "--force", "--grace-period=0")

	eventually(t, 60*time.Second, "a new leader", func() (bool, error) {
		cur := leaderIdentity(t)
		return cur != "" && cur != victim, nil
	})
	eventually(t, 60*time.Second, "endpoints converge on one leader", func() (bool, error) {
		return len(schedulerEndpoints(t)) == 1, nil
	})

	select {
	case err := <-lookupErrs:
		t.Fatal(err)
	case <-time.After(2 * time.Second):
	}

	// The forward targeted the killed pod; re-forward and re-dial.
	forwardLeader(t)
	client = dial(t)
	eventually(t, 60*time.Second, "scheduling works again on the new leader", func() (bool, error) {
		_, err := client.Schedule(ctx, &schedulerv1.ScheduleRequest{})
		return err == nil, nil
	})
}

// T2: freeze the leader (SIGSTOP = API partition equivalent) — the standby
// must take over, and the frozen ex-leader must exit on resume instead of
// serving as a second primary.
func TestPartitionFrozenLeader(t *testing.T) {
	victim := leaderIdentity(t)
	// restartCount is cumulative over the pod's life; compare against the
	// baseline, never zero (see TestDemotedLeaderDelayedWrite).
	restartsAtStart := kube(t, "get", "pod", victim, "-o", "jsonpath={.status.containerStatuses[0].restartCount}")
	t.Logf("freezing leader process in pod %s (SIGSTOP = cannot renew)", victim)
	out, err := exec.Command("kubectl", "debug", "-q", victim, "--image=busybox:1.36",
		"--", "sh", "-c", "kill -STOP $(pidof scheduler)").CombinedOutput()
	if err != nil {
		t.Fatalf("freeze leader via debug container failed: %v\n%s", err, out)
	}

	eventually(t, 60*time.Second, "standby takes over while old leader frozen", func() (bool, error) {
		cur := leaderIdentity(t)
		return cur != "" && cur != victim, nil
	})

	// The Lease flips before readiness does, so zero endpoints is the
	// correct transient — wait for the new leader's probe to flip SERVING.
	eventually(t, 60*time.Second, "exactly one ready endpoint while old leader frozen", func() (bool, error) {
		eps := schedulerEndpoints(t)
		if len(eps) > 1 {
			return false, fmt.Errorf("more than one ready endpoint: %v", eps)
		}
		return len(eps) == 1, nil
	})

	out, err = exec.Command("kubectl", "debug", "-q", victim, "--image=busybox:1.36",
		"--", "sh", "-c", "kill -CONT $(pidof scheduler)").CombinedOutput()
	if err != nil {
		t.Fatalf("resume leader via debug container failed: %v\n%s", err, out)
	}
	// With egress restored, the ex-leader's renew failure has already fired
	// OnStoppedLeading: it force-stops and its pod restarts as standby.
	eventually(t, 90*time.Second, "frozen ex-leader exits (pod restarts)", func() (bool, error) {
		out := kube(t, "get", "pod", victim, "-o", "jsonpath={.status.containerStatuses[0].restartCount}")
		return out != restartsAtStart, nil
	})
	eventually(t, 60*time.Second, "still exactly one leader after resume", func() (bool, error) {
		return len(schedulerEndpoints(t)) == 1, nil
	})
}

// T3: with node heartbeats paused AND the admin pull failing, scheduling
// right after takeover must return Unavailable (never fall back to
// unobserved nodes); once both resume, the pull-driven rebuild makes
// scheduling work again.
func TestTakeoverSchedulingSemantics(t *testing.T) {
	forwardLeader(t)
	client := dial(t)
	ctx := context.Background()

	// Zero fresh observations requires both channels down: heartbeats alone
	// are not enough, since sync-node-snapshots rebuilds via the admin pull.
	stubPost(t, "control/pause", "")
	stubPost(t, "control/admin-pause", "")
	victim := leaderIdentity(t)
	kube(t, "delete", "pod", victim, "--force", "--grace-period=0")

	eventually(t, 60*time.Second, "new leader", func() (bool, error) {
		cur := leaderIdentity(t)
		return cur != "" && cur != victim, nil
	})

	// The forward targeted the killed pod; re-forward and re-dial.
	forwardLeader(t)
	client = dial(t)

	// No fresh observations from either channel: Unavailable, not a guess.
	if _, err := client.Schedule(ctx, &schedulerv1.ScheduleRequest{}); err == nil {
		t.Fatal("schedule must fail with Unavailable before fresh observations, not guess capacity")
	}

	stubPost(t, "control/resume", "")
	stubPost(t, "control/admin-resume", "")
	eventually(t, 60*time.Second, "scheduling recovers once pull and heartbeats resume", func() (bool, error) {
		_, err := client.Schedule(ctx, &schedulerv1.ScheduleRequest{})
		return err == nil, nil
	})
}

// T4 (guozy's R3 delayed-write case, yingdi-shan's review ⑤): a
// demoted-but-ALIVE leader must stop serving. Cut the leader off from the
// API server (iptables REJECT from an ephemeral netadmin container — Kind's
// kindnet ignores NetworkPolicy) and probe the timing invariant directly
// (lease_duration 15s, renew_deadline 10s, retry_period 2s):
//
//   - after the last successful renew at T, wait.Until waits retry_period
//     (2s) and then polls for up to renew_deadline (10s):
//     OnStoppedLeading fires and the process force-stops by ~T+12s;
//   - the standby acquires no earlier than T + lease_duration (~T+15s;
//     the Lease stores whole seconds and expiry uses the observer's own
//     clock, so no synchronized clocks are needed), after the old leader
//     has stopped — no overlap. Config validation enforces
//     lease_duration (whole seconds) > renew_deadline + retry_period so
//     the ordering holds for any accepted triple (#341 maintainer review;
//     the holder watch that used to fail the gate closed faster is
//     removed, a self-invalidating gate follows on
//     feat/scheduler-elect-loop).
//
// Writes the victim serves right after isolation are LEGAL — it is still
// the single writer until OnStoppedLeading — so the probe keeps polling
// through early successes and accepts "not the leader" or a broken
// connection (the process force-stopped) as the stop signal. A
// freeze/resume (SIGSTOP/SIGCONT) cannot probe this: on resume the renew
// timer fires immediately, so the process exits within milliseconds —
// before any probe can reach it (run 38496719364).
func TestDemotedLeaderDelayedWrite(t *testing.T) {
	ctx := context.Background()

	victim := leaderIdentity(t)
	apiIP := kube(t, "get", "svc", "kubernetes", "-n", "default", "-o", "jsonpath={.spec.clusterIP}")
	t.Logf("isolating leader %s from the API server (%s)", victim, apiIP)

	iptables := func(action string) error {
		// --attach=true is load-bearing: without it kubectl debug returns
		// once the ephemeral container is CREATED, and the rule only takes
		// effect when the image finishes pulling and the container runs
		// (~8s of netshoot pull on a cold node — runs 38498840011,
		// 38500409403). Attached, the call returns after the rule exists.
		out, err := exec.Command("kubectl", "debug", "-q", "--attach=true", victim,
			"--image=nicolaka/netshoot:latest", "--profile=netadmin",
			"--", "iptables", action, "OUTPUT", "-p", "tcp", "-d", apiIP,
			"-j", "REJECT", "--reject-with", "tcp-reset").CombinedOutput()
		if err != nil {
			return fmt.Errorf("iptables %s on %s: %v\n%s", action, victim, err, out)
		}
		return nil
	}
	if err := iptables("-A"); err != nil {
		t.Fatalf("add API-isolation rule: %v", err)
	}
	// restartCount is cumulative over the pod's life and earlier tests (and
	// deploy-time crashloops) legitimately restart containers — compare
	// against the baseline, never against zero (run 38498840011: the victim
	// already had 2 restarts and the probe short-circuited every poll).
	restartsAtStart := kube(t, "get", "pod", victim, "-o", "jsonpath={.status.containerStatuses[0].restartCount}")
	t.Cleanup(func() {
		// The rule lives in the pod's network namespace and survives the
		// container restart below; remove it so the pod rejoins the election.
		if err := iptables("-D"); err != nil {
			t.Logf("cleanup: remove API-isolation rule: %v", err)
		}
	})

	// Talk to the demoted leader directly; the Service only routes to the
	// ready leader.
	demotedCmd := exec.Command("kubectl", "port-forward", "pod/"+victim, "19091:9090")
	if err := demotedCmd.Start(); err != nil {
		t.Fatalf("port-forward to demoted leader: %v", err)
	}
	defer func() { _ = demotedCmd.Process.Kill() }()
	waitForTCPPort(t, "127.0.0.1:19091", "port-forward to demoted leader "+victim)
	demotedConn, err := grpc.NewClient("127.0.0.1:19091", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial demoted leader: %v", err)
	}
	defer demotedConn.Close()
	demoted := schedulerv1.NewSchedulerClient(demotedConn)

	// The victim stops serving writes within renew_deadline of its last
	// successful renew (~10s), either with a gated "not the leader" or by
	// force-stopping (which kills the port-forward). Early successes are
	// legal single-writer serves, not a dual-leader window — keep polling.
	eventually(t, 15*time.Second, "demoted leader stops serving the delayed write", func() (bool, error) {
		_, err := demoted.RecordAssignment(ctx, &schedulerv1.RecordAssignmentRequest{
			SandboxId: "sbx-e2e-t4",
			Node:      &schedulerv1.Node{NodeId: "node-a"},
		})
		if err == nil {
			return false, nil
		}
		msg := err.Error()
		return strings.Contains(msg, "not the leader") ||
			strings.Contains(msg, "connect") ||
			strings.Contains(msg, "EOF"), nil
	})

	// The standby takes over once the lease expires.
	eventually(t, 60*time.Second, "standby takes over", func() (bool, error) {
		cur := leaderIdentity(t)
		return cur != "" && cur != victim, nil
	})

	// The new leader serves the same write fine.
	forwardLeader(t)
	client := dial(t)
	if _, err := client.RecordAssignment(ctx, &schedulerv1.RecordAssignmentRequest{
		SandboxId: "sbx-e2e-t4",
		Node:      firstDiscoveredNode(t, client),
	}); err != nil {
		t.Fatalf("write through the new leader failed: %v", err)
	}

	// Past the renew deadline the ex-leader force-stops and restarts as
	// standby; the cluster converges back to one serving leader.
	eventually(t, 90*time.Second, "API-blind ex-leader exits (container restarts)", func() (bool, error) {
		out := kube(t, "get", "pod", victim, "-o", "jsonpath={.status.containerStatuses[0].restartCount}")
		return out != restartsAtStart, nil
	})
	eventually(t, 60*time.Second, "still exactly one leader after the ex-leader rejoins", func() (bool, error) {
		return len(schedulerEndpoints(t)) == 1, nil
	})
}

// T5 (guozy18 rolling-update deadlock): an image update must replace every
// old replica and finish with the Lease held by a pod running the new image.
// Leader-only readiness means exactly one of the three pods is ever Ready,
// so the rolling controller's scale-down condition (available pods >
// desired - maxUnavailable) is satisfiable only with maxUnavailable: 100%.
// With any smaller budget the rollout hangs at three old pods plus one
// surged, unready standby; this test hangs at the first wait if the
// strategy on the e2e Deployment is removed.
func TestRollingImageUpdate(t *testing.T) {
	ctx := context.Background()
	const newImage = "agentenv-scheduler:e2e-v2"

	if imageOf(t, leaderIdentity(t)) == newImage {
		t.Skip("cluster already running the e2e-v2 image")
	}

	t.Log("triggering rolling image update to", newImage)
	kube(t, "set", "image", "deployment/agentenv-scheduler", "scheduler="+newImage)

	// Worst case the Lease passes old-standby -> old-standby as old pods are
	// removed, so the rollout can ride a few failover windows (~15s each).
	eventually(t, 3*time.Minute, "every scheduler pod runs the new image", func() (bool, error) {
		images := schedulerPodImages(t)
		if len(images) != 3 {
			return false, nil
		}
		for pod, image := range images {
			if image != newImage {
				return false, fmt.Errorf("pod %s still on %s", pod, image)
			}
		}
		return true, nil
	})

	eventually(t, 60*time.Second, "the elected leader runs the new image", func() (bool, error) {
		holder := leaderIdentity(t)
		if holder == "" {
			return false, nil
		}
		return imageOf(t, holder) == newImage, nil
	})
	eventually(t, 60*time.Second, "exactly one ready endpoint after rollout", func() (bool, error) {
		return len(schedulerEndpoints(t)) == 1, nil
	})

	forwardLeader(t)
	client := dial(t)
	eventually(t, 30*time.Second, "writes work on the new-version leader", func() (bool, error) {
		_, err := client.RecordAssignment(ctx, &schedulerv1.RecordAssignmentRequest{
			SandboxId: "sbx-e2e-t5",
			Node:      firstDiscoveredNode(t, client),
		})
		return err == nil, nil
	})
}

// schedulerPodImages maps live (non-terminating) scheduler pod names to
// their scheduler-container image. The raw jsonpath appends a third field
// for pods carrying a deletionTimestamp; those rows are dropped here.
func schedulerPodImages(t *testing.T) map[string]string {
	t.Helper()
	out := kube(t, "get", "pods", "-l", "app=agentenv-scheduler",
		"-o", "jsonpath={range .items[*]}{.metadata.name}{' '}{.spec.containers[0].image}{' '}{.metadata.deletionTimestamp}{'\\n'}{end}")
	images := make(map[string]string)
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 {
			images[fields[0]] = fields[1]
		}
	}
	return images
}

// imageOf returns the scheduler-container image of one pod. It returns ""
// while the pod is gone: between leader deletion and a new acquisition the
// Lease still names the old holder, so callers poll this during a gap.
func imageOf(t *testing.T, pod string) string {
	t.Helper()
	out, err := exec.Command("kubectl", "get", "pod", pod,
		"-o", "jsonpath={.spec.containers[0].image}").CombinedOutput()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// firstDiscoveredNode resolves a node through the scheduler's own discovery,
// so RecordAssignment passes the service's known-node validation.
func firstDiscoveredNode(t *testing.T, client schedulerv1.SchedulerClient) *schedulerv1.Node {
	t.Helper()
	resp, err := client.ListNodes(context.Background(), &schedulerv1.ListNodesRequest{})
	if err != nil || len(resp.GetNodes()) == 0 {
		t.Fatalf("ListNodes must return discovered stub nodes: %v", err)
	}
	return resp.GetNodes()[0]
}

// assignOnStub tells one stub node to include sandboxID in its heartbeat
// roster; the stub sends the roster heartbeat synchronously, so on return
// the binding has been reconciled roster-backed and survives a failover.
// The call rides an ephemeral busybox debug container (the stub image is
// distroless, so kubectl exec into the container itself is not possible).
func assignOnStub(t *testing.T, nodeID, sandboxID string) {
	t.Helper()
	out, err := exec.Command("kubectl", "debug", "-q", "pod/"+nodeID, "--image=busybox:1.36",
		"--", "wget", "-q", "-O", "-",
		"--post-data", `{"sandboxID":"`+sandboxID+`"}`,
		"http://127.0.0.1:8000/control/assign").CombinedOutput()
	if err != nil {
		t.Fatalf("assign %s on stub %s failed: %v\n%s", sandboxID, nodeID, err, out)
	}
}

// stubPost hits every stub's control plane through an ephemeral busybox
// debug container (the stub image is distroless, so kubectl exec into the
// container itself is not possible).
func stubPost(t *testing.T, path, body string) {
	t.Helper()
	pods := kube(t, "get", "pods", "-l", "app=stubnode", "-o", "jsonpath={.items[*].metadata.name}")
	for _, pod := range strings.Fields(pods) {
		// Attached debug returns after wget has run, not just after the container is created.
		out, err := exec.Command("kubectl", "debug", "-q", "--attach=true", pod, "--image=busybox:1.36",
			"--", "wget", "-q", "-O", "-", "--post-data", body, "http://127.0.0.1:8000/"+path).CombinedOutput()
		if err != nil {
			t.Fatalf("stub control %s on %s failed: %v\n%s", path, pod, err, out)
		}
	}
}
