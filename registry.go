package waypoint

// registry.go maps names to Go functions, and converts arguments and results
// to and from JSON so they can be stored in the database.

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"
)

var (
	stdContextType = reflect.TypeFor[context.Context]()
	wfContextType  = reflect.TypeFor[Context]()
	errorType      = reflect.TypeFor[error]()
)

// nameOf gives the stored name of a workflow or activity: the function's
// package and name, such as "demo.ChargeCard". A string is used as is.
func nameOf(fn any) string {
	if s, ok := fn.(string); ok {
		return s
	}
	v := reflect.ValueOf(fn)
	if v.Kind() != reflect.Func {
		panic(fmt.Sprintf("waypoint: expected a function or a name, got %T", fn))
	}
	full := runtime.FuncForPC(v.Pointer()).Name() // e.g. github.com/you/app/demo.ChargeCard
	if i := strings.LastIndex(full, "/"); i >= 0 {
		full = full[i+1:]
	}
	return full
}

// checkSignature makes sure fn looks like func(first, args...) (T, error) or
// func(first, args...) error.
func checkSignature(fn any, first reflect.Type, what string) (reflect.Value, error) {
	v := reflect.ValueOf(fn)
	if v.Kind() != reflect.Func {
		return v, fmt.Errorf("waypoint: %s must be a function, got %T", what, fn)
	}
	t := v.Type()
	if t.IsVariadic() {
		return v, fmt.Errorf("waypoint: %s %s must not be variadic", what, nameOf(fn))
	}
	if t.NumIn() < 1 || t.In(0) != first {
		return v, fmt.Errorf("waypoint: %s %s must take %s as its first parameter", what, nameOf(fn), first)
	}
	switch {
	case t.NumOut() == 1 && t.Out(0) == errorType:
	case t.NumOut() == 2 && t.Out(1) == errorType:
	default:
		return v, fmt.Errorf("waypoint: %s %s must return (T, error) or error", what, nameOf(fn))
	}
	return v, nil
}

// encodeArgs stores arguments as a JSON array.
func encodeArgs(args []any) (json.RawMessage, error) {
	if args == nil {
		args = []any{}
	}
	return json.Marshal(args)
}

// decodeArgs turns a stored JSON array back into typed values for fn's
// parameters after the first (the context).
func decodeArgs(fnType reflect.Type, raw json.RawMessage) ([]reflect.Value, error) {
	var items []json.RawMessage
	if len(raw) > 0 && string(raw) != "null" {
		if err := json.Unmarshal(raw, &items); err != nil {
			return nil, fmt.Errorf("arguments are not a JSON array: %w", err)
		}
	}
	want := fnType.NumIn() - 1
	if len(items) != want {
		return nil, fmt.Errorf("got %d argument(s), the function takes %d", len(items), want)
	}
	values := make([]reflect.Value, want)
	for i := range want {
		ptr := reflect.New(fnType.In(i + 1))
		if err := json.Unmarshal(items[i], ptr.Interface()); err != nil {
			return nil, fmt.Errorf("argument %d: %w", i+1, err)
		}
		values[i] = ptr.Elem()
	}
	return values, nil
}

// callFunc calls fn and returns its result as JSON, or its error.
func callFunc(fn reflect.Value, ctx any, args []reflect.Value) (json.RawMessage, error) {
	in := append([]reflect.Value{reflect.ValueOf(ctx)}, args...)
	out := fn.Call(in)
	if errV := out[len(out)-1]; !errV.IsNil() {
		return nil, errV.Interface().(error)
	}
	if len(out) == 1 {
		return json.RawMessage("null"), nil
	}
	b, err := json.Marshal(out[0].Interface())
	if err != nil {
		return nil, fmt.Errorf("encode result: %w", err)
	}
	return b, nil
}

type activityDef struct {
	fn   reflect.Value
	opts ActivityOptions
}

type registry struct {
	mu         sync.RWMutex
	workflows  map[string]reflect.Value
	activities map[string]activityDef
}

func newRegistry() *registry {
	return &registry{workflows: map[string]reflect.Value{}, activities: map[string]activityDef{}}
}

func (r *registry) addWorkflow(fn any) {
	v, err := checkSignature(fn, wfContextType, "workflow")
	if err != nil {
		panic(err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.workflows[nameOf(fn)] = v
}

func (r *registry) addActivity(fn any, opts ActivityOptions) {
	v, err := checkSignature(fn, stdContextType, "activity")
	if err != nil {
		panic(err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.activities[nameOf(fn)] = activityDef{fn: v, opts: opts.normalized()}
}

func (r *registry) workflow(name string) (reflect.Value, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	v, ok := r.workflows[name]
	return v, ok
}

func (r *registry) activity(name string) (activityDef, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	d, ok := r.activities[name]
	return d, ok
}

// activityOptions gives the options saved with a newly scheduled activity.
func (r *registry) activityOptions(name string) ActivityOptions {
	if d, ok := r.activity(name); ok {
		return d.opts
	}
	return ActivityOptions{}.normalized()
}
