package main

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestParseOptions(t *testing.T) {
	opts, err := parseOptions([]string{"-n", "apps", "-f", "--since=90s", "--tail=20", "-l", "app=api", "--include", "api-.*/main"}, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	if opts.namespace != "apps" || !opts.follow || opts.since != 90*time.Second || opts.tail != 20 || opts.selector != "app=api" {
		t.Fatalf("unexpected options: %#v", opts)
	}
	if !opts.filters.match("api-0", "main") || opts.filters.match("worker-0", "main") {
		t.Fatal("include filter did not match expected pod/container names")
	}
}

func TestParseOptionsNodeFlag(t *testing.T) {
	opts, err := parseOptions([]string{"-node", "ubuntu1", "-t", "100"}, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	if opts.node != "ubuntu1" || opts.namespace != "" || opts.tail != 100 {
		t.Fatalf("unexpected options: %#v", opts)
	}
}

func TestParseOptionsRequiresNamespaceOrNode(t *testing.T) {
	_, err := parseOptions([]string{"--since=1h"}, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "--namespace or --node") {
		t.Fatalf("expected namespace/node error, got %v", err)
	}
}

func TestLogTargets(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "api-0"},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{{Name: "init"}},
			Containers:     []corev1.Container{{Name: "main"}, {Name: "sidecar"}},
		},
		Status: corev1.PodStatus{
			InitContainerStatuses: []corev1.ContainerStatus{{
				Name:         "init",
				RestartCount: 0,
				State:        corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{}},
			}},
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name:         "main",
					RestartCount: 2,
					State:        corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
				},
				{
					Name:  "sidecar",
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{}},
				},
			},
		},
	}

	targets := logTargets(pod, "")
	if len(targets) != 2 {
		t.Fatalf("expected init and main targets, got %#v", targets)
	}
	if targets[0] != (logTarget{name: "init"}) || targets[1] != (logTarget{name: "main", restart: 2}) {
		t.Fatalf("unexpected targets: %#v", targets)
	}

	targets = logTargets(pod, "main")
	if len(targets) != 1 || targets[0].name != "main" {
		t.Fatalf("container filter failed: %#v", targets)
	}
}

func TestStartPodDedupesByRestartCount(t *testing.T) {
	ctx := context.Background()
	runner := &streamRunner{
		opts:    options{},
		out:     &lockedWriter{w: io.Discard},
		errOut:  &lockedWriter{w: io.Discard},
		started: make(map[streamKey]struct{}),
		openLog: func(context.Context, string, string, string) (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader("")), nil
		},
	}
	pod := runningPod("api-0", "main", 0)

	runner.startPod(ctx, pod)
	runner.startPod(ctx, pod)
	if len(runner.started) != 1 {
		t.Fatalf("expected one claimed stream, got %d", len(runner.started))
	}

	pod.Status.ContainerStatuses[0].RestartCount = 1
	runner.startPod(ctx, pod)
	if len(runner.started) != 2 {
		t.Fatalf("expected restart to claim a new stream, got %d", len(runner.started))
	}
	if err := runner.wait(); err != nil {
		t.Fatal(err)
	}
}

func TestActiveStreamStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	opened := make(chan struct{})
	runner := &streamRunner{
		opts:    options{},
		out:     &lockedWriter{w: io.Discard},
		errOut:  &lockedWriter{w: io.Discard},
		started: make(map[streamKey]struct{}),
		openLog: func(ctx context.Context, _, _, _ string) (io.ReadCloser, error) {
			close(opened)
			return contextReadCloser{ctx: ctx}, nil
		},
	}

	runner.startPod(ctx, runningPod("api-0", "main", 0))
	<-opened
	cancel()

	done := make(chan error, 1)
	go func() { done <- runner.wait() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("stream did not stop after context cancellation")
	}
}

func TestPodLogOptions(t *testing.T) {
	opts := options{follow: true, since: 1500 * time.Millisecond, tail: 10, timestamps: true, previous: true}
	logs := opts.podLogOptions("main")
	if !logs.Follow || !logs.Timestamps || !logs.Previous || logs.Container != "main" {
		t.Fatalf("unexpected pod log options: %#v", logs)
	}
	if logs.SinceSeconds == nil || *logs.SinceSeconds != 2 {
		t.Fatalf("expected rounded since seconds, got %#v", logs.SinceSeconds)
	}
	if logs.TailLines == nil || *logs.TailLines != 10 {
		t.Fatalf("expected tail lines, got %#v", logs.TailLines)
	}
}

func TestPodListOptions(t *testing.T) {
	got := options{selector: "app=api"}.podListOptions()
	if got.LabelSelector != "app=api" || got.FieldSelector != "" {
		t.Fatalf("namespace-only: unexpected list options: %#v", got)
	}

	got = options{node: "ubuntu1"}.podListOptions()
	if got.FieldSelector != "spec.nodeName=ubuntu1" || got.LabelSelector != "" {
		t.Fatalf("node-only: unexpected list options: %#v", got)
	}

	got = options{namespace: "apps", node: "ubuntu1", selector: "app=api"}.podListOptions()
	if got.LabelSelector != "app=api" || got.FieldSelector != "spec.nodeName=ubuntu1" {
		t.Fatalf("namespace+node: unexpected list options: %#v", got)
	}
}

func TestLinePrefix(t *testing.T) {
	scoped := options{namespace: "apps"}.linePrefix("apps", "api-0", "main")
	if scoped != "[api-0/main] " {
		t.Fatalf("namespace-scoped prefix: got %q", scoped)
	}

	allNamespaces := options{node: "ubuntu1"}.linePrefix("kube-system", "coredns-0", "coredns")
	if allNamespaces != "[kube-system/coredns-0/coredns] " {
		t.Fatalf("all-namespaces prefix: got %q", allNamespaces)
	}
}

func TestTargetDescription(t *testing.T) {
	cases := []struct {
		opts options
		want string
	}{
		{options{namespace: "apps"}, `namespace "apps"`},
		{options{node: "ubuntu1"}, `node "ubuntu1"`},
		{options{namespace: "apps", node: "ubuntu1"}, `namespace "apps" on node "ubuntu1"`},
	}
	for _, tc := range cases {
		if got := tc.opts.targetDescription(); got != tc.want {
			t.Fatalf("targetDescription(%#v) = %q, want %q", tc.opts, got, tc.want)
		}
	}
}

func runningPod(name, container string, restart int32) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: container}}},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
			Name:         container,
			RestartCount: restart,
			State:        corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}}},
	}
}

type contextReadCloser struct {
	ctx context.Context
}

func (r contextReadCloser) Read([]byte) (int, error) {
	<-r.ctx.Done()
	return 0, r.ctx.Err()
}

func (r contextReadCloser) Close() error {
	return nil
}

func TestCopyLinesPrefixesCompleteAndPartialLines(t *testing.T) {
	var out bytes.Buffer
	err := copyLines(strings.NewReader("one\ntwo"), &lockedWriter{w: &out}, "[pod/main] ")
	if err != nil {
		t.Fatal(err)
	}
	want := "[pod/main] one\n[pod/main] two"
	if out.String() != want {
		t.Fatalf("got %q, want %q", out.String(), want)
	}
}
