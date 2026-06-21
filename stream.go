package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
)

type filters struct {
	include *regexp.Regexp
	exclude *regexp.Regexp
}

func newFilters(include, exclude string) (filters, error) {
	var out filters
	var err error
	if include != "" {
		out.include, err = regexp.Compile(include)
		if err != nil {
			return filters{}, fmt.Errorf("compile --include: %w", err)
		}
	}
	if exclude != "" {
		out.exclude, err = regexp.Compile(exclude)
		if err != nil {
			return filters{}, fmt.Errorf("compile --exclude: %w", err)
		}
	}
	return out, nil
}

func (f filters) match(pod, container string) bool {
	name := pod + "/" + container
	if f.include != nil && !f.include.MatchString(name) {
		return false
	}
	return f.exclude == nil || !f.exclude.MatchString(name)
}

func streamLogs(ctx context.Context, pods typedcorev1.PodsGetter, opts options, out, errOut io.Writer) error {
	streamCtx, cancelStreams := context.WithCancel(ctx)
	defer cancelStreams()

	podClient := pods.Pods(opts.namespace)

	runner := &streamRunner{
		opts:    opts,
		out:     &lockedWriter{w: out},
		errOut:  &lockedWriter{w: errOut},
		started: make(map[streamKey]struct{}),
		openLog: func(ctx context.Context, namespace, pod, container string) (io.ReadCloser, error) {
			return pods.Pods(namespace).GetLogs(pod, opts.podLogOptions(container)).Stream(ctx)
		},
	}

	list, err := podClient.List(streamCtx, opts.podListOptions())
	if err != nil {
		return fmt.Errorf("list pods in %s: %w", opts.targetDescription(), err)
	}
	for i := range list.Items {
		runner.startPod(streamCtx, &list.Items[i])
	}
	if !opts.follow {
		return runner.wait()
	}

	resourceVersion := list.ResourceVersion
	for streamCtx.Err() == nil {
		watchOpts := opts.podListOptions()
		watchOpts.ResourceVersion = resourceVersion
		watchOpts.AllowWatchBookmarks = true
		watcher, err := podClient.Watch(streamCtx, watchOpts)
		if err != nil {
			cancelStreams()
			_ = runner.wait()
			return fmt.Errorf("watch pods in %s: %w", opts.targetDescription(), err)
		}

		err = runner.watch(streamCtx, watcher, &resourceVersion)
		if streamCtx.Err() != nil {
			cancelStreams()
			_ = runner.wait()
			return nil
		}
		if err != nil {
			runner.errOut.write("", fmt.Sprintf("tailns: %v; relisting pods\n", err))
		}

		list, err = podClient.List(streamCtx, opts.podListOptions())
		if err != nil {
			cancelStreams()
			_ = runner.wait()
			return fmt.Errorf("list pods in %s: %w", opts.targetDescription(), err)
		}
		for i := range list.Items {
			runner.startPod(streamCtx, &list.Items[i])
		}
		resourceVersion = list.ResourceVersion
	}

	cancelStreams()
	_ = runner.wait()
	return nil
}

type streamRunner struct {
	opts    options
	out     *lockedWriter
	errOut  *lockedWriter
	started map[streamKey]struct{}
	openLog logOpener
	wg      sync.WaitGroup
	errMu   sync.Mutex
	errs    []error
}

type logOpener func(context.Context, string, string, string) (io.ReadCloser, error)

type streamKey struct {
	uid       types.UID
	pod       string
	container string
	restart   int32
}

func (r *streamRunner) startPod(ctx context.Context, pod *corev1.Pod) {
	for _, target := range logTargets(pod, r.opts.container) {
		if !r.opts.filters.match(pod.Name, target.name) {
			continue
		}
		key := streamKey{uid: pod.UID, pod: pod.Name, container: target.name, restart: target.restart}
		if _, ok := r.started[key]; ok {
			continue
		}
		r.started[key] = struct{}{}
		r.wg.Go(func() {
			if err := r.stream(ctx, pod.Namespace, pod.Name, target.name); err != nil && ctx.Err() == nil {
				r.report(err)
			}
		})
	}
}

func (r *streamRunner) watch(ctx context.Context, watcher watch.Interface, resourceVersion *string) error {
	defer watcher.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case event, ok := <-watcher.ResultChan():
			if !ok {
				return errors.New("pod watch closed")
			}
			if accessor, err := meta.Accessor(event.Object); err == nil && accessor.GetResourceVersion() != "" {
				*resourceVersion = accessor.GetResourceVersion()
			}
			switch event.Type {
			case watch.Added, watch.Modified:
				pod, ok := event.Object.(*corev1.Pod)
				if ok {
					r.startPod(ctx, pod)
				}
			case watch.Deleted, watch.Bookmark:
			case watch.Error:
				return fmt.Errorf("pod watch error: %v", event.Object)
			}
		}
	}
}

func (r *streamRunner) report(err error) {
	r.errOut.write("", fmt.Sprintf("tailns: %v\n", err))
	if r.opts.follow {
		return
	}
	r.errMu.Lock()
	defer r.errMu.Unlock()
	r.errs = append(r.errs, err)
}

func (r *streamRunner) wait() error {
	r.wg.Wait()
	r.errMu.Lock()
	defer r.errMu.Unlock()
	if len(r.errs) > 0 {
		return fmt.Errorf("%d log stream(s) failed", len(r.errs))
	}
	return nil
}

func (r *streamRunner) stream(ctx context.Context, namespace, pod, container string) error {
	stream, err := r.openLog(ctx, namespace, pod, container)
	if err != nil {
		return fmt.Errorf("open %s/%s logs: %w", pod, container, err)
	}
	defer func() { _ = stream.Close() }()

	prefix := ""
	if r.opts.prefix {
		prefix = r.opts.linePrefix(namespace, pod, container)
	}
	if err := copyLines(stream, r.out, prefix); err != nil {
		return fmt.Errorf("copy %s/%s logs: %w", pod, container, err)
	}
	return nil
}

type logTarget struct {
	name    string
	restart int32
}

func logTargets(pod *corev1.Pod, only string) []logTarget {
	restarts := make(map[string]int32, len(pod.Status.InitContainerStatuses)+len(pod.Status.ContainerStatuses)+len(pod.Status.EphemeralContainerStatuses))
	addStatus := func(status corev1.ContainerStatus) {
		if status.State.Running == nil && status.State.Terminated == nil {
			return
		}
		restarts[status.Name] = status.RestartCount
	}
	for _, status := range pod.Status.InitContainerStatuses {
		addStatus(status)
	}
	for _, status := range pod.Status.ContainerStatuses {
		addStatus(status)
	}
	for _, status := range pod.Status.EphemeralContainerStatuses {
		addStatus(status)
	}

	names := make([]string, 0, len(pod.Spec.InitContainers)+len(pod.Spec.Containers)+len(pod.Spec.EphemeralContainers))
	for _, container := range pod.Spec.InitContainers {
		names = append(names, container.Name)
	}
	for _, container := range pod.Spec.Containers {
		names = append(names, container.Name)
	}
	for _, container := range pod.Spec.EphemeralContainers {
		names = append(names, container.Name)
	}

	targets := make([]logTarget, 0, len(names))
	for _, name := range unique(names) {
		if only != "" && name != only {
			continue
		}
		restart, ok := restarts[name]
		if ok {
			targets = append(targets, logTarget{name: name, restart: restart})
		}
	}
	return targets
}

func unique[T comparable](values []T) []T {
	seen := make(map[T]struct{}, len(values))
	out := values[:0]
	for _, value := range values {
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}

func (opts options) podListOptions() metav1.ListOptions {
	listOpts := metav1.ListOptions{LabelSelector: opts.selector}
	if opts.node != "" {
		listOpts.FieldSelector = "spec.nodeName=" + opts.node
	}
	return listOpts
}

func (opts options) targetDescription() string {
	switch {
	case opts.namespace != "" && opts.node != "":
		return fmt.Sprintf("namespace %q on node %q", opts.namespace, opts.node)
	case opts.node != "":
		return fmt.Sprintf("node %q", opts.node)
	default:
		return fmt.Sprintf("namespace %q", opts.namespace)
	}
}

func (opts options) linePrefix(namespace, pod, container string) string {
	if opts.namespace == "" {
		return fmt.Sprintf("[%s/%s/%s] ", namespace, pod, container)
	}
	return fmt.Sprintf("[%s/%s] ", pod, container)
}

func (opts options) podLogOptions(container string) *corev1.PodLogOptions {
	logs := &corev1.PodLogOptions{
		Container:  container,
		Follow:     opts.follow,
		Timestamps: opts.timestamps,
		Previous:   opts.previous,
	}
	if opts.since > 0 {
		seconds := int64((opts.since + time.Second - 1) / time.Second)
		logs.SinceSeconds = &seconds
	}
	if opts.tail >= 0 {
		logs.TailLines = &opts.tail
	}
	return logs
}

type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (w *lockedWriter) write(prefix, line string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if prefix != "" {
		_, _ = fmt.Fprint(w.w, prefix)
	}
	_, _ = fmt.Fprint(w.w, line)
}

func copyLines(src io.Reader, out *lockedWriter, prefix string) error {
	reader := bufio.NewReader(src)
	for {
		line, err := reader.ReadString('\n')
		if len(line) > 0 {
			out.write(prefix, line)
		}
		if err == nil {
			continue
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		return err
	}
}
