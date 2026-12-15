package main

import (
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	_ "go.temporal.io/server/api/adminservice/v1" // registers AdminService descriptors
	_ "go.temporal.io/server/api/batch/v1"        // registers nestedPackages
	_ "go.temporal.io/server/api/deployment/v1"   // registers nestedPackages
	_ "go.temporal.io/server/api/persistence/v1"  // registers persistence task infos
	_ "go.temporal.io/server/api/schedule/v1"     // registers nestedPackages
	"go.temporal.io/server/chasm"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

const (
	adminServiceName = "temporal.server.api.adminservice.v1.AdminService"
	publicPkgPrefix  = "temporal.api."

	payloadName  = "temporal.api.common.v1.Payload"
	payloadsName = "temporal.api.common.v1.Payloads"
	failureName  = "temporal.api.failure.v1.Failure"
	anyName      = "google.protobuf.Any"
	dataBlobName = "temporal.api.common.v1.DataBlob"

	// archetypeIDField names the field that holds the CHASM archetype of an execution.
	archetypeIDField protoreflect.Name = "archetype_id"
	// archetypeNameField names the field of an AdminService request that holds the archetype's
	// name, which the server uses when archetype_id is 0.
	archetypeNameField protoreflect.Name = "archetype"
	// namespaceIDField names the field that holds the ID of the namespace a message belongs to.
	namespaceIDField protoreflect.Name = "namespace_id"
)

// taskInfoRoots are the persistence task infos that AddTasksRequest.Task blobs decode to.
var taskInfoRoots = []protoreflect.FullName{
	"temporal.server.api.persistence.v1.TransferTaskInfo",
	"temporal.server.api.persistence.v1.TimerTaskInfo",
	"temporal.server.api.persistence.v1.ReplicationTaskInfo",
	"temporal.server.api.persistence.v1.VisibilityTaskInfo",
	"temporal.server.api.persistence.v1.ArchivalTaskInfo",
	"temporal.server.api.persistence.v1.OutboundTaskInfo",
}

// hookRoots are internal messages that hand-written hooks pass to the generated walker.
var hookRoots = []protoreflect.FullName{
	// visitChasmNodes visits each node's metadata, which can hold payloads.
	"temporal.server.api.persistence.v1.ChasmNodeMetadata",
}

// anyRoots are internal messages the server packs into google.protobuf.Any fields the walk
// reaches. visitAny sends an Any holding a type without a case to Opaque, so each needs a case.
var anyRoots = []protoreflect.FullName{
	// NexusOperation.parent_data and NexusCancellation.parent_data, packed by the workflow
	// library in chasm/lib/workflow/nexus_events.go.
	"temporal.server.chasm.lib.workflow.proto.v1.NexusOperationParentData",
	"temporal.server.chasm.lib.workflow.proto.v1.NexusCancellationParentData",
}

// nestedPackages are the server packages whose messages the server's own system workflows (the
// batcher, scheduler, and worker deployment workflows) pass to each other as payloads: inputs,
// signals, queries, updates, and activity arguments and results. AdminService traffic carries
// them encoded inside payloads, so nothing in the walk reaches them, but a caller that decodes such
// a payload needs Visit to accept it. Every message of these packages that holds something to
// visit gets a case.
var nestedPackages = []protoreflect.FullName{
	"temporal.server.api.batch.v1",
	"temporal.server.api.deployment.v1",
	"temporal.server.api.schedule.v1",
}

// messageOverrides are internal messages whose generated case calls a hand-written hook instead of
// visiting fields.
var messageOverrides = map[protoreflect.FullName]string{
	"temporal.server.api.adminservice.v1.AddTasksRequest.Task": "visitAddTasksTask",
	"temporal.server.api.persistence.v1.ChasmTaskInfo":         "visitChasmTaskInfo",
}

// fieldOverrides are fields that are passed whole to a hand-written hook.
var fieldOverrides = map[protoreflect.FullName]string{
	"temporal.server.api.persistence.v1.WorkflowMutableState.chasm_nodes":                 "visitChasmNodes",
	"temporal.server.api.persistence.v1.WorkflowMutableStateMutation.updated_chasm_nodes": "visitChasmNodes",
}

// walkConfig holds the routing tables used by buildWalk. Tests swap in modified copies. Every
// entry must name a descriptor the walk reaches, so a renamed or removed field fails generation
// instead of silently dropping out of the visit.
type walkConfig struct {
	blobs            map[protoreflect.FullName]blobRoute
	opaqueBytes      []protoreflect.FullName
	ignoredBytes     map[protoreflect.FullName]string
	fieldOverrides   map[protoreflect.FullName]string
	messageOverrides map[protoreflect.FullName]string
	hookRoots        []protoreflect.FullName
	anyRoots         []protoreflect.FullName
	nestedPackages   []protoreflect.FullName
}

func defaultWalkConfig() walkConfig {
	return walkConfig{
		blobs:            blobRoutes,
		opaqueBytes:      opaqueBytes,
		ignoredBytes:     ignoredBytes,
		fieldOverrides:   fieldOverrides,
		messageOverrides: messageOverrides,
		hookRoots:        hookRoots,
		anyRoots:         anyRoots,
		nestedPackages:   nestedPackages,
	}
}

// fieldAction is what the generated walker does with one field.
type fieldAction int

const (
	actionPayload    fieldAction = iota + 1 // visitPayloadInPlace
	actionPublic                            // visitPublic
	actionAny                               // visitAny
	actionInternal                          // visit
	actionEventBatch                        // visitEventBatch
	actionOpaqueBlob                        // opaque on DataBlob.data
	actionOpaqueRaw                         // opaque on a bytes field
	actionHook                              // a field override hook
)

type walkField struct {
	desc   protoreflect.FieldDescriptor
	action fieldAction
	// hook is the field override hook for actionHook.
	hook string
	// searchAttributes is set for a map of payloads named search_attributes. Its visit is
	// skipped when the payload options set SkipSearchAttributes.
	searchAttributes bool
}

// searchAttributesField names internal map<string, Payload> fields that hold search attributes.
const searchAttributesField protoreflect.Name = "search_attributes"

// walkMessage is an internal message the generated walker has a case for.
type walkMessage struct {
	desc protoreflect.MessageDescriptor
	// hook, if set, is a message override: the case calls it and fields is empty.
	hook   string
	fields []walkField
	// archetype is set if md has an archetype_id field. Its case records the archetype in the
	// context so CHASM nodes below it can be typed.
	archetype bool
	// namespace is set if md has a namespace_id field. Its case records the namespace ID in the
	// context so payload visitors below it can read it.
	namespace bool
}

// archetypeField reports whether md has a field named archetypeIDField, which must be a uint32.
func archetypeField(md protoreflect.MessageDescriptor) (bool, error) {
	return singularField(md, archetypeIDField, protoreflect.Uint32Kind)
}

// namespaceField reports whether md has a field named namespaceIDField, which must be a string.
func namespaceField(md protoreflect.MessageDescriptor) (bool, error) {
	return singularField(md, namespaceIDField, protoreflect.StringKind)
}

// singularField reports whether md has a field with the given name, which must be a singular
// field of the given kind.
func singularField(md protoreflect.MessageDescriptor, name protoreflect.Name, kind protoreflect.Kind) (bool, error) {
	fd := md.Fields().ByName(name)
	if fd == nil {
		return false, nil
	}
	if fd.Kind() != kind || fd.IsList() || fd.IsMap() {
		return false, fmt.Errorf("%s is not a singular %s field", fd.FullName(), kind)
	}
	return true, nil
}

// adminServiceMethods returns every AdminService method.
func adminServiceMethods() (protoreflect.MethodDescriptors, error) {
	d, err := protoregistry.GlobalFiles.FindDescriptorByName(adminServiceName)
	if err != nil {
		return nil, fmt.Errorf("finding %s: %w", adminServiceName, err)
	}
	sd, ok := d.(protoreflect.ServiceDescriptor)
	if !ok {
		return nil, fmt.Errorf("%s is a %T, not a service", adminServiceName, d)
	}
	return sd.Methods(), nil
}

// adminServiceRoots returns the request and response messages of every AdminService method.
func adminServiceRoots() ([]protoreflect.MessageDescriptor, error) {
	methods, err := adminServiceMethods()
	if err != nil {
		return nil, err
	}
	var roots []protoreflect.MessageDescriptor
	for i := range methods.Len() {
		roots = append(roots, methods.Get(i).Input(), methods.Get(i).Output())
	}
	return roots, nil
}

// adminServiceRequests returns the request message of every AdminService method, sorted by name
// and without duplicates.
func adminServiceRequests() ([]protoreflect.MessageDescriptor, error) {
	methods, err := adminServiceMethods()
	if err != nil {
		return nil, err
	}
	byName := map[protoreflect.FullName]protoreflect.MessageDescriptor{}
	for i := range methods.Len() {
		in := methods.Get(i).Input()
		byName[in.FullName()] = in
	}
	names := slices.Sorted(maps.Keys(byName))
	out := make([]protoreflect.MessageDescriptor, 0, len(names))
	for _, name := range names {
		out = append(out, byName[name])
	}
	return out, nil
}

// walkRoots returns the messages the generated walker must accept, apart from the hook roots
// buildWalk adds from its config: AdminService requests and responses, the CHASM data and task
// types in the registry, and the persistence task infos.
func walkRoots(registry *chasm.Registry) ([]protoreflect.MessageDescriptor, error) {
	roots, err := adminServiceRoots()
	if err != nil {
		return nil, err
	}

	c, err := collectChasm(registry)
	if err != nil {
		return nil, err
	}
	add := func(t reflect.Type) {
		if t == nil {
			return
		}
		m, ok := reflect.Zero(t).Interface().(proto.Message)
		if !ok {
			return
		}
		roots = append(roots, m.ProtoReflect().Descriptor())
	}
	for _, pc := range c.components {
		add(pc.dataType)
		for _, pf := range pc.fields {
			add(pf.dataType)
		}
	}
	for _, pt := range c.tasks {
		add(pt.dataType)
	}

	infos, err := findMessages(taskInfoRoots)
	if err != nil {
		return nil, err
	}
	return append(roots, infos...), nil
}

// findMessages looks up each of names, which must be messages.
func findMessages(names []protoreflect.FullName) ([]protoreflect.MessageDescriptor, error) {
	out := make([]protoreflect.MessageDescriptor, 0, len(names))
	for _, name := range names {
		d, err := protoregistry.GlobalFiles.FindDescriptorByName(name)
		if err != nil {
			return nil, fmt.Errorf("finding %s: %w", name, err)
		}
		md, ok := d.(protoreflect.MessageDescriptor)
		if !ok {
			return nil, fmt.Errorf("%s is a %T, not a message", name, d)
		}
		out = append(out, md)
	}
	return out, nil
}

// packageMessages returns every registered message of each of pkgs, in name order. A package
// with no registered messages is an error, since its messages would silently drop out of the walk.
func packageMessages(pkgs []protoreflect.FullName) ([]protoreflect.MessageDescriptor, error) {
	found := map[protoreflect.FullName][]protoreflect.MessageDescriptor{}
	for _, pkg := range pkgs {
		found[pkg] = nil
	}
	protoregistry.GlobalTypes.RangeMessages(func(mt protoreflect.MessageType) bool {
		md := mt.Descriptor()
		if msgs, ok := found[md.ParentFile().Package()]; ok {
			found[md.ParentFile().Package()] = append(msgs, md)
		}
		return true
	})

	var out []protoreflect.MessageDescriptor
	var errs []error
	for _, pkg := range pkgs {
		if len(found[pkg]) == 0 {
			errs = append(errs, fmt.Errorf("nested package %s has no registered messages", pkg))
		}
		out = append(out, found[pkg]...)
	}
	slices.SortFunc(out, func(a, b protoreflect.MessageDescriptor) int {
		return strings.Compare(string(a.FullName()), string(b.FullName()))
	})
	return out, errors.Join(errs...)
}

// findField looks up name, which must be a field.
func findField(name protoreflect.FullName) (protoreflect.FieldDescriptor, error) {
	d, err := protoregistry.GlobalFiles.FindDescriptorByName(name)
	if err != nil {
		return nil, fmt.Errorf("finding %s: %w", name, err)
	}
	fd, ok := d.(protoreflect.FieldDescriptor)
	if !ok {
		return nil, fmt.Errorf("%s is a %T, not a field", name, d)
	}
	return fd, nil
}

func isPublic(md protoreflect.MessageDescriptor) bool {
	return strings.HasPrefix(string(md.FullName()), publicPkgPrefix) || md.FullName() == anyName
}

// fieldMessage returns the message type of a message, repeated message, or map-of-message field,
// or nil if the field (or map value) is not a message.
func fieldMessage(fd protoreflect.FieldDescriptor) protoreflect.MessageDescriptor {
	if fd.IsMap() {
		fd = fd.MapValue()
	}
	return fd.Message()
}

// buildWalk computes the internal messages the generated walker has cases for, and what each
// case does with each field. Every root, and every hook and Any root in cfg, gets a case, even
// one with nothing to visit, so Visit accepts all of them. Other internal messages, including the
// messages of cfg.nestedPackages, get a case if they transitively contain a target.
func buildWalk(roots []protoreflect.MessageDescriptor, cfg walkConfig) ([]walkMessage, error) {
	extra, err := findMessages(slices.Concat(cfg.hookRoots, cfg.anyRoots))
	if err != nil {
		return nil, err
	}
	roots = slices.Concat(roots, extra)
	nested, err := packageMessages(cfg.nestedPackages)
	if err != nil {
		return nil, err
	}

	pl := &planner{cfg: cfg, opaqueRaw: map[protoreflect.FullName]bool{}}
	for _, name := range cfg.opaqueBytes {
		pl.opaqueRaw[name] = true
	}
	reached := pl.reachMessages(slices.Concat(roots, nested))
	if err := pl.checkTables(reached); err != nil {
		return nil, err
	}
	pl.bearing = pl.computeBearing(reached)

	isRoot := map[protoreflect.FullName]bool{}
	for _, r := range roots {
		isRoot[r.FullName()] = true
	}
	var names []protoreflect.FullName
	for name, md := range reached {
		if !isPublic(md) && (isRoot[name] || pl.bearing[name]) {
			names = append(names, name)
		}
	}
	slices.Sort(names)

	out := make([]walkMessage, 0, len(names))
	for _, name := range names {
		wm, err := pl.planMessage(reached[name])
		if err != nil {
			return nil, err
		}
		out = append(out, wm)
	}
	return out, nil
}

// planner holds the state that the steps of buildWalk share.
type planner struct {
	cfg walkConfig
	// opaqueRaw is cfg.opaqueBytes as a set.
	opaqueRaw map[protoreflect.FullName]bool
	// bearing is the set of messages that hold something the walker visits.
	bearing map[protoreflect.FullName]bool
}

// reachMessages collects every message reachable from roots, keyed by full name. Override
// messages and override fields are handled by hand-written hooks, so the walk does not descend
// into them.
func (pl *planner) reachMessages(roots []protoreflect.MessageDescriptor) map[protoreflect.FullName]protoreflect.MessageDescriptor {
	reached := map[protoreflect.FullName]protoreflect.MessageDescriptor{}
	var queue []protoreflect.MessageDescriptor
	enqueue := func(md protoreflect.MessageDescriptor) {
		if _, ok := reached[md.FullName()]; !ok {
			reached[md.FullName()] = md
			queue = append(queue, md)
		}
	}
	for _, r := range roots {
		enqueue(r)
	}
	for len(queue) > 0 {
		md := queue[0]
		queue = queue[1:]
		if _, ok := pl.cfg.messageOverrides[md.FullName()]; ok {
			continue
		}
		fields := md.Fields()
		for i := range fields.Len() {
			fd := fields.Get(i)
			if _, ok := pl.cfg.fieldOverrides[fd.FullName()]; ok {
				continue
			}
			if m := fieldMessage(fd); m != nil {
				enqueue(m)
			}
		}
	}
	return reached
}

// checkTables fails if a bytes field the generated walker reaches is in neither opaqueBytes nor
// ignoredBytes, or if a table entry names a descriptor that doesn't exist or isn't reached. A
// field counts as reached if the generated walker plans its message, or, for override routes, if
// its message is handed whole to a hand-written hook. Every problem found is reported.
func (pl *planner) checkTables(reached map[protoreflect.FullName]protoreflect.MessageDescriptor) error {
	tc := &tableChecker{pl: pl, reached: reached, hooked: map[protoreflect.FullName]bool{}}
	tc.checkOverrides()
	tc.checkRoutes()
	tc.checkBytesClassified()
	return errors.Join(tc.errs...)
}

// tableChecker collects the problems checkTables finds.
type tableChecker struct {
	pl      *planner
	reached map[protoreflect.FullName]protoreflect.MessageDescriptor
	// hooked holds the messages hand-written hooks receive whole. checkOverrides fills it.
	hooked map[protoreflect.FullName]bool
	errs   []error
}

func (tc *tableChecker) fail(format string, args ...any) {
	tc.errs = append(tc.errs, fmt.Errorf(format, args...))
}

// walked reports whether the generated walker plans md's fields.
func (tc *tableChecker) walked(md protoreflect.MessageDescriptor) bool {
	_, ok := tc.reached[md.FullName()]
	_, override := tc.pl.cfg.messageOverrides[md.FullName()]
	return ok && !override && !isPublic(md)
}

// field looks up a table entry and checks that the walk reaches it. It returns nil after
// recording a problem.
func (tc *tableChecker) field(table string, name protoreflect.FullName, allowHooked bool) protoreflect.FieldDescriptor {
	fd, err := findField(name)
	if err != nil {
		tc.fail("%s entry: %w", table, err)
		return nil
	}
	md := fd.ContainingMessage()
	if tc.walked(md) || (allowHooked && tc.hooked[md.FullName()]) {
		return fd
	}
	tc.fail("%s entry %s is not reached by the walk", table, name)
	return nil
}

// checkOverrides checks the override tables and records the messages they hand to hooks.
func (tc *tableChecker) checkOverrides() {
	cfg := tc.pl.cfg
	for _, name := range slices.Sorted(maps.Keys(cfg.messageOverrides)) {
		tc.hooked[name] = true
		if _, err := findMessages([]protoreflect.FullName{name}); err != nil {
			tc.fail("messageOverrides entry: %w", err)
		} else if _, ok := tc.reached[name]; !ok {
			tc.fail("messageOverrides entry %s is not reached by the walk", name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(cfg.fieldOverrides)) {
		if fd := tc.field("fieldOverrides", name, false); fd != nil {
			if m := fieldMessage(fd); m != nil {
				tc.hooked[m.FullName()] = true
			}
		}
	}
}

// checkRoutes checks the blob and bytes tables. Override blob routes may name a field of a
// message a hook receives whole; every other entry must be walked.
func (tc *tableChecker) checkRoutes() {
	cfg := tc.pl.cfg
	for _, name := range slices.Sorted(maps.Keys(cfg.blobs)) {
		fd := tc.field("blobRoutes", name, cfg.blobs[name] == routeOverride)
		if fd != nil && (fd.Message() == nil || fd.Message().FullName() != dataBlobName) {
			tc.fail("blobRoutes entry %s is not a DataBlob field", name)
		}
	}
	for _, name := range slices.Sorted(slices.Values(cfg.opaqueBytes)) {
		fd := tc.field("opaqueBytes", name, false)
		if fd != nil && (fd.Kind() != protoreflect.BytesKind || fd.IsList() || fd.IsMap()) {
			tc.fail("opaqueBytes entry %s is not a singular bytes field", name)
		}
	}
	for _, name := range slices.Sorted(maps.Keys(cfg.ignoredBytes)) {
		fd := tc.field("ignoredBytes", name, false)
		if fd == nil {
			continue
		}
		if fd.Kind() != protoreflect.BytesKind || fd.IsMap() {
			tc.fail("ignoredBytes entry %s is not a bytes field", name)
		}
		if tc.pl.opaqueRaw[name] {
			tc.fail("%s is in both opaqueBytes and ignoredBytes", name)
		}
		if cfg.ignoredBytes[name] == "" {
			tc.fail("ignoredBytes entry %s has no reason", name)
		}
	}
}

// checkBytesClassified requires every bytes field the generated walker reaches to be in
// opaqueBytes or ignoredBytes, so that a new field holding encoded state can't skip Opaque.
func (tc *tableChecker) checkBytesClassified() {
	cfg := tc.pl.cfg
	for _, name := range slices.Sorted(maps.Keys(tc.reached)) {
		md := tc.reached[name]
		if !tc.walked(md) {
			continue
		}
		fields := md.Fields()
		for i := range fields.Len() {
			fd := fields.Get(i)
			if !isBytesValued(fd) {
				continue
			}
			_, override := cfg.fieldOverrides[fd.FullName()]
			_, ignored := cfg.ignoredBytes[fd.FullName()]
			if !override && !ignored && !tc.pl.opaqueRaw[fd.FullName()] {
				tc.fail("unclassified bytes field %s: add it to opaqueBytes or ignoredBytes in "+
					"cmd/tools/genproxy/blobs.go", fd.FullName())
			}
		}
	}
}

// isBytesValued reports whether fd is a bytes field, a repeated bytes field, or a map with bytes
// values.
func isBytesValued(fd protoreflect.FieldDescriptor) bool {
	if fd.IsMap() {
		return fd.MapValue().Kind() == protoreflect.BytesKind
	}
	return fd.Kind() == protoreflect.BytesKind
}

// computeBearing returns the set of messages that hold something the walker visits. It is
// computed as a fixed point so recursive messages settle correctly.
func (pl *planner) computeBearing(reached map[protoreflect.FullName]protoreflect.MessageDescriptor) map[protoreflect.FullName]bool {
	bearing := map[protoreflect.FullName]bool{
		payloadName:  true,
		payloadsName: true,
		failureName:  true,
		anyName:      true,
	}
	for name := range pl.cfg.messageOverrides {
		bearing[name] = true
	}
	for changed := true; changed; {
		changed = false
		for name, md := range reached {
			if !bearing[name] && pl.messageBears(md, bearing) {
				bearing[name] = true
				changed = true
			}
		}
	}
	return bearing
}

// planMessage decides what the case for md does.
func (pl *planner) planMessage(md protoreflect.MessageDescriptor) (walkMessage, error) {
	archetype, err := archetypeField(md)
	if err != nil {
		return walkMessage{}, err
	}
	namespace, err := namespaceField(md)
	if err != nil {
		return walkMessage{}, err
	}
	if hook, ok := pl.cfg.messageOverrides[md.FullName()]; ok {
		return walkMessage{desc: md, hook: hook, archetype: archetype, namespace: namespace}, nil
	}
	wm := walkMessage{desc: md, archetype: archetype, namespace: namespace}
	fields := md.Fields()
	for i := range fields.Len() {
		wf, ok, err := pl.planField(fields.Get(i))
		if err != nil {
			return walkMessage{}, err
		}
		if ok {
			wm.fields = append(wm.fields, wf)
		}
	}
	return wm, nil
}

// messageBears reports whether an internal or public message holds a target, given the current
// bearing set. DataBlobs, opaque bytes and override fields only count inside internal messages;
// public messages are handed to api-go, which only knows payloads, failures and Anys.
func (pl *planner) messageBears(md protoreflect.MessageDescriptor, bearing map[protoreflect.FullName]bool) bool {
	public := isPublic(md)
	fields := md.Fields()
	for i := range fields.Len() {
		fd := fields.Get(i)
		if !public {
			if _, ok := pl.cfg.fieldOverrides[fd.FullName()]; ok {
				return true
			}
			if pl.opaqueRaw[fd.FullName()] {
				return true
			}
		}
		m := fieldMessage(fd)
		if m == nil {
			continue
		}
		if bearing[m.FullName()] {
			return true
		}
		if !public && m.FullName() == dataBlobName && pl.cfg.blobs[fd.FullName()] != routeSkip {
			return true
		}
	}
	return false
}

// planField decides what the walker does with fd. ok is false if the field holds nothing to visit.
func (pl *planner) planField(fd protoreflect.FieldDescriptor) (walkField, bool, error) {
	if hook, ok := pl.cfg.fieldOverrides[fd.FullName()]; ok {
		return walkField{desc: fd, action: actionHook, hook: hook}, true, nil
	}
	if pl.opaqueRaw[fd.FullName()] {
		// checkTables has checked that it is a singular bytes field.
		return walkField{desc: fd, action: actionOpaqueRaw}, true, nil
	}

	m := fieldMessage(fd)
	if m == nil {
		return walkField{}, false, nil
	}
	switch m.FullName() {
	case dataBlobName:
		route, ok := pl.cfg.blobs[fd.FullName()]
		if !ok {
			return walkField{}, false, fmt.Errorf(
				"unrouted DataBlob field %s: add it to cmd/tools/genproxy/blobs.go", fd.FullName())
		}
		switch route {
		case routeEventBatch:
			return walkField{desc: fd, action: actionEventBatch}, true, nil
		case routeOpaque:
			return walkField{desc: fd, action: actionOpaqueBlob}, true, nil
		case routeOverride:
			return walkField{}, false, fmt.Errorf(
				"DataBlob field %s is routed to an override hook but was reached outside it", fd.FullName())
		case routeSkip:
			return walkField{}, false, nil
		default:
			return walkField{}, false, fmt.Errorf("DataBlob field %s has unknown route %d", fd.FullName(), route)
		}
	case payloadName:
		sa := fd.IsMap() && fd.Name() == searchAttributesField
		return walkField{desc: fd, action: actionPayload, searchAttributes: sa}, true, nil
	case payloadsName, failureName:
		return walkField{desc: fd, action: actionPublic}, true, nil
	case anyName:
		return walkField{desc: fd, action: actionAny}, true, nil
	default:
		if !pl.bearing[m.FullName()] {
			return walkField{}, false, nil
		}
		if isPublic(m) {
			return walkField{desc: fd, action: actionPublic}, true, nil
		}
		return walkField{desc: fd, action: actionInternal}, true, nil
	}
}
