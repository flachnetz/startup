package startup_kube

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"reflect"
	"time"

	sl "github.com/flachnetz/startup/v2/startup_logging"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	apiWatch "k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/watch"
)

// ConfigMapValues contain strings and []byte values.
type ConfigMapValues map[string]any

// FetchConfigMapValues fetches the current state of a configmap
func FetchConfigMapValues(ctx context.Context, cs *kubernetes.Clientset, namespace, name string) (ConfigMapValues, error) {
	cm, err := cs.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("read configmap %q.%q: %w", namespace, name, err)
	}

	return configmapToValues(cm), nil
}

type ConfigMapUpdate func(ConfigMapValues) error

// ObserveConfigMap observes a specific ConfigMap. If the ConfigMap already exists, the callback
// is invoked immediately. Otherwise, the callback is invoked when the ConfigMap is created.
// The callback is invoked with nil when the ConfigMap is deleted.
//
// ObserveConfigMap blocks until ctx is cancelled or an unrecoverable error occurs. When the
// underlying watch closes (for example on 410 Gone after an expired resourceVersion), it relists
// the ConfigMap, emits any missed change, and restarts the watcher.
func ObserveConfigMap(ctx context.Context, cs *kubernetes.Clientset, namespace, name string, callback ConfigMapUpdate) error {
	fieldSelector := fields.OneTermEqualSelector("metadata.name", name)
	listWatcher := cache.NewListWatchFromClient(cs.CoreV1().RESTClient(), "configmaps", namespace, fieldSelector)
	return observeConfigMap(ctx, listWatcher, namespace, name, time.Second, callback)
}

// configMapObserver holds the state observeConfigMap keeps across relists.
type configMapObserver struct {
	listWatcher cache.ListerWatcherWithContext
	log         *slog.Logger
	namespace   string
	name        string
	callback    ConfigMapUpdate

	previousValue ConfigMapValues

	baseBackoff time.Duration
	maxBackoff  time.Duration
	backoff     time.Duration
}

func observeConfigMap(
	ctx context.Context,
	listWatcher cache.ListerWatcherWithContext,
	namespace, name string,
	baseBackoff time.Duration,
	callback ConfigMapUpdate,
) error {
	o := &configMapObserver{
		listWatcher: listWatcher,
		log:         sl.LoggerOf(ctx),
		namespace:   namespace,
		name:        name,
		callback:    callback,
		baseBackoff: baseBackoff,
		maxBackoff:  30 * baseBackoff,
		backoff:     baseBackoff,
	}

	if cancelled(ctx) {
		return nil
	}

	retryWatcher, err := o.start(ctx)
	if err != nil {
		return err
	}

	for retryWatcher != nil {
		watchStart := time.Now()
		sawEvent, err := consumeWatchEvents(ctx, o.log, retryWatcher, namespace, name, o.emitIfChanged)
		if err != nil {
			return err
		}

		if cancelled(ctx) {
			return nil
		}

		retryWatcher, err = o.restart(ctx, sawEvent, watchStart)
		if err != nil {
			return err
		}
	}

	return nil
}

// start lists the ConfigMap, emits its value and creates the watcher. Every failure is returned.
func (o *configMapObserver) start(ctx context.Context) (*watch.RetryWatcher, error) {
	values, resourceVersion, err := o.list(ctx)
	if err != nil {
		return nil, fmt.Errorf("initial list: %w", err)
	}

	if err := o.emitIfChanged(values); err != nil {
		return nil, fmt.Errorf("initial callback: %w", err)
	}

	retryWatcher, err := watch.NewRetryWatcherWithContext(ctx, resourceVersion, o.listWatcher)
	if err != nil {
		return nil, fmt.Errorf("create watcher: %w", err)
	}

	return retryWatcher, nil
}

// restart resets the backoff when the closed watcher saw an event or ran for at least maxBackoff,
// waits for the backoff, then relists the ConfigMap, emits a missed change and creates a new
// watcher. List and watcher failures are retried with a growing backoff; a callback failure is
// returned. The watcher is nil when ctx is cancelled.
func (o *configMapObserver) restart(ctx context.Context, sawEvent bool, watchStart time.Time) (*watch.RetryWatcher, error) {
	if sawEvent || time.Since(watchStart) >= o.maxBackoff {
		o.backoff = o.baseBackoff
	}

	o.log.WarnContext(ctx, "ConfigMap watcher closed, relisting",
		slog.String("namespace", o.namespace),
		slog.String("name", o.name),
		slog.Duration("backoff", o.backoff))

	for o.sleepBackoff(ctx) {
		values, resourceVersion, err := o.list(ctx)
		if err != nil {
			o.warnRetry(ctx, "Failed to relist configmap, retrying", err)
			continue
		}

		if err := o.emitIfChanged(values); err != nil {
			return nil, fmt.Errorf("run callback: %w", err)
		}

		retryWatcher, err := watch.NewRetryWatcherWithContext(ctx, resourceVersion, o.listWatcher)
		if err != nil {
			o.warnRetry(ctx, "Failed to restart configmap watcher, retrying", err)
			continue
		}

		return retryWatcher, nil
	}

	return nil, nil
}

// list returns the ConfigMap's values (nil when it does not exist) and the list's resourceVersion.
func (o *configMapObserver) list(ctx context.Context) (ConfigMapValues, string, error) {
	obj, err := o.listWatcher.ListWithContext(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, "", err
	}

	list, ok := obj.(*v1.ConfigMapList)
	if !ok {
		return nil, "", fmt.Errorf("unexpected list object type %T", obj)
	}

	if len(list.Items) == 0 {
		return nil, list.ResourceVersion, nil
	}

	return configmapToValues(&list.Items[0]), list.ResourceVersion, nil
}

func (o *configMapObserver) emitIfChanged(values ConfigMapValues) error {
	if reflect.DeepEqual(values, o.previousValue) {
		return nil
	}

	o.previousValue = values
	return o.callback(values)
}

// sleepBackoff waits for the current backoff and doubles it up to maxBackoff. It returns false
// when ctx is cancelled first.
func (o *configMapObserver) sleepBackoff(ctx context.Context) bool {
	t := time.NewTimer(o.backoff)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		o.backoff = min(o.backoff*2, o.maxBackoff)
		return true
	}
}

// warnRetry logs a failure that is retried after the backoff. A failure caused by the
// cancellation of ctx is not logged, as nothing is retried after it.
func (o *configMapObserver) warnRetry(ctx context.Context, msg string, err error) {
	if cancelled(ctx) {
		return
	}

	o.log.WarnContext(ctx, msg,
		slog.String("namespace", o.namespace),
		slog.String("name", o.name),
		slog.Duration("backoff", o.backoff),
		sl.Error(err))
}

func cancelled(ctx context.Context) bool {
	select {
	case <-ctx.Done():
		return true
	default:
		return false
	}
}

func consumeWatchEvents(
	ctx context.Context,
	log *slog.Logger,
	retryWatcher *watch.RetryWatcher,
	namespace, name string,
	emitIfChanged func(ConfigMapValues) error,
) (bool, error) {
	defer retryWatcher.Stop()

	sawEvent := false
	for event := range retryWatcher.ResultChan() {
		log.DebugContext(ctx, "Got event", slog.String("type", string(event.Type)))

		if event.Type == apiWatch.Error {
			log.WarnContext(ctx, "Ignoring error while observing configmap",
				slog.String("namespace", namespace),
				slog.String("name", name),
				slog.Any("object", event.Object))
			continue
		}

		cm, ok := event.Object.(*v1.ConfigMap)
		if !ok {
			continue
		}

		sawEvent = true
		var err error
		switch event.Type {
		case apiWatch.Added, apiWatch.Modified:
			err = emitIfChanged(configmapToValues(cm))
		case apiWatch.Deleted:
			err = emitIfChanged(nil)
		}

		if err != nil {
			return sawEvent, fmt.Errorf("run callback: %w", err)
		}
	}

	return sawEvent, nil
}

func WriteConfigMap(ctx context.Context, cs *kubernetes.Clientset, writer, namespace, name string, data ConfigMapValues) error {
	cm, err := valuesToConfigMap(name, namespace, data)
	if err != nil {
		return fmt.Errorf("serialize configmap: %w", err)
	}

	payload, err := json.Marshal(cm)
	if err != nil {
		return fmt.Errorf("serialize configmap to json: %w", err)
	}

	_, err = cs.CoreV1().ConfigMaps(namespace).Patch(
		ctx,
		name,
		types.ApplyPatchType,
		payload,
		metav1.PatchOptions{
			FieldManager: writer,
			Force:        new(true),
		},
	)

	return err
}

func valuesToConfigMap(name string, namespace string, data ConfigMapValues) (*v1.ConfigMap, error) {
	cm := &v1.ConfigMap{
		Kind:       "ConfigMap",
		APIVersion: "v1",
		Name:       name,
		Namespace:  namespace,
		Data:       make(map[string]string),
		BinaryData: make(map[string][]byte),
	}

	for key, value := range data {
		switch value := value.(type) {
		case string:
			cm.Data[key] = value

		case []byte:
			cm.BinaryData[key] = value

		default:
			return nil, fmt.Errorf("unsupported type: %T", value)
		}
	}

	return cm, nil
}

func configmapToValues(cm *v1.ConfigMap) ConfigMapValues {
	if cm == nil {
		return nil
	}

	result := make(ConfigMapValues, len(cm.Data)+len(cm.BinaryData))

	for key, value := range cm.Data {
		result[key] = value
	}

	for key, value := range cm.BinaryData {
		result[key] = value
	}
	return result
}
