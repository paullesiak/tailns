package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

type options struct {
	namespace   string
	node        string
	follow      bool
	since       time.Duration
	tail        int64
	timestamps  bool
	previous    bool
	container   string
	selector    string
	kubeconfig  string
	kubeContext string
	prefix      bool
	filters     filters
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	if err := runCLI(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintf(os.Stderr, "tailns: %v\n", err)
		os.Exit(1)
	}
}

func runCLI(ctx context.Context, args []string, out, errOut io.Writer) error {
	opts, err := parseOptions(args, errOut)
	if err != nil {
		return err
	}

	config, err := restConfig(opts)
	if err != nil {
		return err
	}

	clientset, err := kubernetes.NewForConfig(config)
	if err != nil {
		return fmt.Errorf("create kubernetes client: %w", err)
	}

	return streamLogs(ctx, clientset.CoreV1(), opts, out, errOut)
}

func parseOptions(args []string, errOut io.Writer) (options, error) {
	var opts options
	opts.tail = -1
	opts.prefix = true

	var since, include, exclude string
	fs := flag.NewFlagSet("tailns", flag.ContinueOnError)
	fs.SetOutput(errOut)
	fs.StringVar(&opts.namespace, "ns", "", "namespace")
	fs.StringVar(&opts.namespace, "namespace", "", "namespace")
	fs.StringVar(&opts.node, "n", "", "node name (stream all pods scheduled on this node)")
	fs.StringVar(&opts.node, "node", "", "node name (stream all pods scheduled on this node)")
	fs.BoolVar(&opts.follow, "f", false, "follow log output")
	fs.BoolVar(&opts.follow, "follow", false, "follow log output")
	fs.StringVar(&since, "since", "", "show logs newer than a duration, such as 10m or 1h")
	fs.Int64Var(&opts.tail, "t", -1, "number of lines to show from the end of each log")
	fs.Int64Var(&opts.tail, "tail", -1, "number of lines to show from the end of each log")
	fs.BoolVar(&opts.timestamps, "timestamps", false, "include timestamps from the Kubernetes log API")
	fs.BoolVar(&opts.previous, "previous", false, "show previous terminated container logs")
	fs.StringVar(&opts.container, "c", "", "only stream this container name")
	fs.StringVar(&opts.container, "container", "", "only stream this container name")
	fs.StringVar(&opts.selector, "l", "", "pod label selector")
	fs.StringVar(&opts.selector, "selector", "", "pod label selector")
	fs.StringVar(&opts.kubeconfig, "kubeconfig", "", "path to kubeconfig")
	fs.StringVar(&opts.kubeContext, "context", "", "kubeconfig context")
	fs.BoolVar(&opts.prefix, "prefix", true, "prefix each line with pod/container")
	fs.StringVar(&include, "include", "", "regex matched against pod/container")
	fs.StringVar(&exclude, "exclude", "", "regex matched against pod/container")
	fs.Usage = func() {
		_, _ = fmt.Fprintln(fs.Output(), "usage: tailns (-ns namespace | -n node) [-f] [--since=1h] [--selector app=api]")
		fs.PrintDefaults()
	}

	if err := fs.Parse(args); err != nil {
		return options{}, err
	}
	if fs.NArg() > 0 {
		return options{}, fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	if opts.namespace == "" && opts.node == "" {
		return options{}, errors.New("either --namespace or --node is required")
	}
	if since != "" {
		duration, err := time.ParseDuration(since)
		if err != nil {
			return options{}, fmt.Errorf("parse --since: %w", err)
		}
		if duration < 0 {
			return options{}, errors.New("--since must not be negative")
		}
		opts.since = duration
	}
	if opts.tail < -1 {
		return options{}, errors.New("--tail must be -1 or greater")
	}

	compiled, err := newFilters(include, exclude)
	if err != nil {
		return options{}, err
	}
	opts.filters = compiled
	return opts, nil
}

func restConfig(opts options) (*rest.Config, error) {
	rules := clientcmd.NewDefaultClientConfigLoadingRules()
	if opts.kubeconfig != "" {
		rules.ExplicitPath = opts.kubeconfig
	}
	overrides := &clientcmd.ConfigOverrides{CurrentContext: opts.kubeContext}
	config, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(rules, overrides).ClientConfig()
	if err == nil {
		return config, nil
	}
	if opts.kubeconfig == "" && opts.kubeContext == "" {
		if inCluster, inClusterErr := rest.InClusterConfig(); inClusterErr == nil {
			return inCluster, nil
		}
	}
	return nil, fmt.Errorf("load kubeconfig: %w", err)
}
