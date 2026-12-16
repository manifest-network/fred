package docker

// AST pins over the held-deletion types (ENG-1117). Two invariants would be
// P1-class if broken, and Go cannot keep the fields of a same-package type
// private, so these rules keep them structural instead of conventional:
//
//  1. What admission counts for a hold is backed by a footprint parsed from
//     a quota row: a hold is built only by newXFSDeleteHold, from an outcome
//     whose footprint only the classifier sets, from the bound in a
//     tombstone's name (rule 4), which was sized from an xfsProjectQuotaRow
//     that only a successful parseXfsReportRow marks parsed. No other code
//     writes the parsed bits or a hold's footprint.
//     The row also records its resource, so an inode row cannot size a
//     footprint in blocks; only parseXfsReportRow writes it.
//  2. The anchor detach (project 0, PROJINHERIT cleared) is reachable only
//     from the condemned-volume type: condemnedXFSVolume is built only in
//     emptyCondemnedXFSDirectory, from a condemnedXFSRoot (rule 4), after the
//     deletion's authority and the directory were attested; DetachCondemnedAnchor is
//     called only from its detachAnchor, which only its removeOptions lends,
//     which only its removeEntry passes to fstree.
//  3. Only a starting Backend defers first-time deletions to its hold
//     executor: Backend.Start is the only caller of the coordinator's
//     deferVolumeDeletesUntilExecutorRuns, the coordinator's constructor is
//     the only caller of a manager's DeferDeletesUntilExecutorRuns, and only
//     the XFS manager's DeferDeletesUntilExecutorRuns builds a deferral that
//     defers anything. A manager no Backend is starting therefore deletes
//     inline and never waits for an executor that does not exist.
//  4. A tombstone is counted at a bound that was read, and cleaned up only
//     as itself. Its name's bound comes from one reading of its own project's
//     quota row (xfsTombstoneBound, built only by sizeXFSTombstone) or, for
//     one found on disk, from the startup scan, the only reader of a name
//     from text. The steps that detach a root, remove content and clear
//     limits take a condemnedXFSRoot, built only after the deletion's
//     authority and its directory were attested, and are called only from
//     the cleanup.
//
// The older single-constructor rules (cause, outcome, hold record), the only
// callers of the cleanup attempt, the allowlisted holdable sites, and the
// only caller of the live-volume subtree removal (removeManagedVolumeSubtree,
// which wraps fstree.RemoveBeneath inside a tenant's live volume) are pinned
// here too. A literal's elided type cannot be resolved without type
// checking, so the parsed bits are pinned by their unique field names
// instead, which also catches an elided literal. Each rule has a violating
// fixture below, and each production scan must see the rule's allowed use.

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type deleteHoldPin struct {
	name    string
	match   func(ast.Node) bool
	allowed []string // function keys ("Recv.Method" or "Func"); nil allows none
}

func typedLiteral(typeName string) func(ast.Node) bool {
	return func(node ast.Node) bool {
		literal, ok := node.(*ast.CompositeLit)
		if !ok || len(literal.Elts) == 0 {
			return false // a zero value carries no reason, phase, bit or authority
		}
		ident, ok := literal.Type.(*ast.Ident)
		return ok && ident.Name == typeName
	}
}

// A literal may omit its element type in a slice, array or map. Ban
// aggregates, aliases and explicit conversions involving these witnesses
// outside the owners. A keyed-field check alone misses []T{{digest}}.
func indirectFitConstruction(name string) func(ast.Node) bool {
	return func(node ast.Node) bool {
		var typ ast.Expr
		switch n := node.(type) {
		case *ast.CompositeLit:
			if _, direct := n.Type.(*ast.Ident); direct || n.Type == nil {
				return false
			}
			typ = n.Type
		case *ast.TypeSpec:
			// A field containing an existing witness does not construct
			// one. Preserve the alias, conversion and aggregate checks
			// below, including named slice and map declarations.
			if _, holder := n.Type.(*ast.StructType); holder && !n.Assign.IsValid() {
				return false
			}
			typ = n.Type
		case *ast.CallExpr:
			typ = n.Fun
		default:
			return false
		}
		found := false
		ast.Inspect(typ, func(part ast.Node) bool {
			if ident, ok := part.(*ast.Ident); ok && ident.Name == name {
				found = true
			}
			return !found
		})
		return found
	}
}

// An unkeyed literal of an identical anonymous struct is assignable
// to a named type. Reserve the underlying field spellings as well as
// the named constructors. This also catches a shadow type declaration.
func fitRepresentation(names ...string) func(ast.Node) bool {
	return func(node ast.Node) bool {
		st, ok := node.(*ast.StructType)
		if !ok {
			return false
		}
		for _, f := range st.Fields.List {
			for _, id := range f.Names {
				if slices.Contains(names, id.Name) {
					return true
				}
			}
		}
		return false
	}
}

func keyedField(field string) func(ast.Node) bool {
	return func(node ast.Node) bool {
		kv, ok := node.(*ast.KeyValueExpr)
		if !ok {
			return false
		}
		key, ok := kv.Key.(*ast.Ident)
		return ok && key.Name == field
	}
}

// assignedField includes aliases of the field obtained by taking its
// address or slicing an array. Walk through nested fields, parentheses
// and subscripts so partial writes still count against the witness.
func assignedField(field string) func(ast.Node) bool {
	writes := func(expr ast.Expr) bool {
		for expr != nil {
			switch x := ast.Unparen(expr).(type) {
			case *ast.IndexExpr:
				expr = x.X
			case *ast.StarExpr:
				expr = x.X
			case *ast.SelectorExpr:
				if x.Sel.Name == field {
					return true
				}
				expr = x.X
			default:
				return false
			}
		}
		return false
	}
	return func(node ast.Node) bool {
		switch n := node.(type) {
		case *ast.UnaryExpr:
			return n.Op == token.AND && writes(n.X)
		case *ast.SliceExpr:
			return writes(n.X)
		case *ast.AssignStmt:
			return slices.ContainsFunc(n.Lhs, writes)
		case *ast.RangeStmt:
			return writes(n.Key) || writes(n.Value)
		case *ast.IncDecStmt:
			return writes(n.X)
		}
		return false
	}
}

// writtenIdent matches name used as a value written somewhere: a composite
// literal field, an assignment, or a declaration. Comparisons and case
// labels only read it.
func writtenIdent(name string) func(ast.Node) bool {
	is := func(expr ast.Expr) bool {
		ident, ok := expr.(*ast.Ident)
		return ok && ident.Name == name
	}
	return func(node ast.Node) bool {
		switch n := node.(type) {
		case *ast.KeyValueExpr:
			return is(n.Value)
		case *ast.AssignStmt:
			return slices.ContainsFunc(n.Rhs, is)
		case *ast.ValueSpec:
			return slices.ContainsFunc(n.Values, is)
		}
		return false
	}
}

func selectorNamed(name string) func(ast.Node) bool {
	return func(node ast.Node) bool {
		selector, ok := node.(*ast.SelectorExpr)
		return ok && selector.Sel.Name == name
	}
}

func callOf(name string) func(ast.Node) bool {
	return func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return false
		}
		ident, ok := call.Fun.(*ast.Ident)
		return ok && ident.Name == name
	}
}

var deleteHoldPins = []deleteHoldPin{
	{"hold cause literal", typedLiteral("xfsDeleteHoldCause"), []string{"holdable"}},
	{"cleanup outcome literal", typedLiteral("tombstoneCleanupOutcome"), []string{"classifyXFSTombstoneCleanup"}},
	{"hold record literal", typedLiteral("xfsDeleteHold"), []string{"newXFSDeleteHold"}},
	// A footprint is sized from a parsed quota row, or from the bound in a
	// tombstone's name. That bound has a source of its own: a new tombstone's
	// is one reading of its project's quota row (xfsTombstoneBound, built
	// only by sizeXFSTombstone), and an existing tombstone's is read back
	// only by the startup scan, from the volume root. Nothing else writes the
	// two fields of a name that make it a tombstone, or reads a name from text.
	{"residual footprint literal", typedLiteral("residualFootprintMB"),
		[]string{"residualFootprintFromRow", "residualFootprintFromTombstone"}},
	{"footprint parsed-row bit set", keyedField("fromParsedRow"), []string{"residualFootprintFromRow"}},
	{"footprint parsed-row bit assigned", assignedField("fromParsedRow"), nil},
	{"footprint tombstone-name bit set", keyedField("fromTombstoneName"),
		[]string{"residualFootprintFromTombstone"}},
	{"footprint tombstone-name bit assigned", assignedField("fromTombstoneName"), nil},
	{"tombstone bound literal", typedLiteral("xfsTombstoneBound"), []string{"xfsVolumeManager.sizeXFSTombstone"}},
	{"tombstone bound project set", keyedField("sizedProjID"), []string{"xfsVolumeManager.sizeXFSTombstone"}},
	{"tombstone bound size set", keyedField("sizedMB"), []string{"xfsVolumeManager.sizeXFSTombstone"}},
	{"tombstone bound project assigned", assignedField("sizedProjID"), nil},
	{"tombstone bound size assigned", assignedField("sizedMB"), nil},
	{"tombstone name bound set", keyedField("boundMB"), nil},
	{"tombstone name bound assigned", assignedField("boundMB"), []string{"parseXFSTombstoneName"}},
	{"tombstone name read from text", callOf("parseXFSTombstoneName"),
		[]string{"newXFSTombstoneName", "xfsVolumeManager.loadProjectIDs", "xfsTombstoneName.valid"}},
	// A name is a tombstone's only as the parser returned it. Only the parser
	// builds one and records the text it parsed, and valid() compares every
	// field with a fresh parse of that text. A zero value, a literal without
	// its bound, and a name changed after it was parsed all fail it, also
	// when the entry was changed to agree with the other changed fields:
	// passing would take a write to the recorded text, which these rules
	// allow only in the parser.
	{"tombstone name literal", typedLiteral("xfsTombstoneName"), []string{"parseXFSTombstoneName"}},
	{"tombstone name witness set", keyedField("parsedEntry"), nil},
	{"tombstone name witness assigned", assignedField("parsedEntry"), []string{"parseXFSTombstoneName"}},
	{"quota row literal", typedLiteral("xfsProjectQuotaRow"), []string{"parseXfsReportRow"}},
	{"quota row parsed bit set", keyedField("parsedFromReport"), []string{"parseXfsReportRow"}},
	{"quota row parsed bit assigned", assignedField("parsedFromReport"), nil},
	{"quota row resource set", keyedField("quotaResource"), []string{"parseXfsReportRow"}},
	{"quota row resource assigned", assignedField("quotaResource"), nil},
	// A raw observation cannot establish whole-set fit. As for the quota
	// rows, guard keyed/elided composites and subsequent assignments too.
	{"volume representation", fitRepresentation("retainedInstanceName", "durableBindings", "durableService", "serviceIndex", "bookedDiskBytes", "bookedInodes", "shrinkingDisk"), []string{"type migrationVolume"}},
	{"layout representation", fitRepresentation("layoutDigest", "copyMigrationVolumes"), []string{"type migrationLayout"}},
	{"stopped representation", fitRepresentation("stoppedLayout"), []string{"type stoppedVolumeFit"}},
	{"received representation", fitRepresentation("receivedLayout"), []string{"type receivedVolumeFit"}},
	{"migration retainedInstanceName mutation", assignedField("retainedInstanceName"), nil},
	{"migration durableService mutation", assignedField("durableService"), nil},
	{"migration serviceIndex mutation", assignedField("serviceIndex"), nil},
	{"migration bookedDiskBytes mutation", assignedField("bookedDiskBytes"), nil},
	{"migration bookedInodes mutation", assignedField("bookedInodes"), nil},
	{"migration shrinkingDisk mutation", assignedField("shrinkingDisk"), nil},
	{"migration volume literal", typedLiteral("migrationVolume"), []string{"planMigrationVolumes"}},
	{"migration volume bindings", keyedField("durableBindings"), []string{"planMigrationVolumes"}},
	{"migration volume bindings assigned", assignedField("durableBindings"), nil},
	{"migration layout", typedLiteral("migrationLayout"), []string{"planMigrationVolumes"}},
	{"indirect migration volume", indirectFitConstruction("migrationVolume"), nil},
	{"indirect migration layout", indirectFitConstruction("migrationLayout"), nil},
	{"indirect stopped fit", indirectFitConstruction("stoppedVolumeFit"), nil},
	{"indirect received fit", indirectFitConstruction("receivedVolumeFit"), nil},
	{"migration layout snapshot", keyedField("copyMigrationVolumes"), []string{"planMigrationVolumes"}},
	{"migration layout snapshot assigned", assignedField("copyMigrationVolumes"), nil},
	{"migration layout digest", keyedField("layoutDigest"), []string{"planMigrationVolumes"}},
	{"migration layout digest assigned", assignedField("layoutDigest"), nil},
	{"stopped fit", typedLiteral("stoppedVolumeFit"), []string{"migrationLayout.measureStopped"}},
	{"stopped layout", keyedField("stoppedLayout"), []string{"migrationLayout.measureStopped"}},
	{"stopped layout assigned", assignedField("stoppedLayout"), nil},
	{"received fit", typedLiteral("receivedVolumeFit"), []string{"migrationLayout.measureReceived"}},
	{"received layout", keyedField("receivedLayout"), []string{"migrationLayout.measureReceived"}},
	{"received layout assigned", assignedField("receivedLayout"), nil},
	{"live subtree removal", callOf("removeManagedVolumeSubtree"), []string{"launchVolume.removeWritablePaths"}},
	{"hold footprint set", keyedField("footprint"), []string{"newXFSDeleteHold", "classifyXFSTombstoneCleanup"}},
	{"hold footprint assigned", assignedField("footprint"), nil},
	{"condemned volume literal", typedLiteral("condemnedXFSVolume"),
		[]string{"xfsVolumeManager.emptyCondemnedXFSDirectory"}},
	{"tombstone root detach call", selectorNamed("DetachTombstoneRoot"),
		[]string{"xfsVolumeManager.detachXFSTombstoneRoot"}},
	// The steps that destroy take an opened tombstone only as a
	// condemnedXFSRoot, which is built only after the deletion's record and
	// the directory were attested, and are called only from the cleanup.
	{"condemned root literal", typedLiteral("condemnedXFSRoot"),
		[]string{"xfsVolumeManager.openXFSTombstone"}},
	{"condemned root directory set", keyedField("condemnedDir"),
		[]string{"xfsVolumeManager.openXFSTombstone"}},
	{"condemned root identity set", keyedField("condemnedInfo"),
		[]string{"xfsVolumeManager.openXFSTombstone"}},
	{"condemned root directory assigned", assignedField("condemnedDir"), nil},
	{"condemned root identity assigned", assignedField("condemnedInfo"), nil},
	{"tombstone opened", selectorNamed("openXFSTombstone"), []string{"xfsVolumeManager.runXFSTombstoneCleanup"}},
	{"tombstone root detached", selectorNamed("detachXFSTombstoneRoot"),
		[]string{"xfsVolumeManager.runXFSTombstoneCleanup"}},
	{"condemned directory emptied", selectorNamed("emptyCondemnedXFSDirectory"),
		[]string{"xfsVolumeManager.runXFSTombstoneCleanup"}},
	{"quota limits cleared", selectorNamed("proveZeroUsageAndClearXFSLimits"),
		[]string{"xfsVolumeManager.runXFSTombstoneCleanup"}},
	{"deletion committed by rename", selectorNamed("destroyByRename"), []string{"xfsVolumeManager.destroyWithin"}},
	{"tombstone rename committed", callOf("commitXFSTombstoneRename"), []string{"xfsVolumeManager.destroyByRename"}},
	{"anchor detach call", selectorNamed("DetachCondemnedAnchor"), []string{"condemnedXFSVolume.detachAnchor"}},
	{"anchor detach lent", selectorNamed("detachAnchor"), []string{"condemnedXFSVolume.removeOptions"}},
	{"cut options built", selectorNamed("removeOptions"), []string{"condemnedXFSVolume.removeEntry"}},
	{"condemned removal", selectorNamed("removeEntry"), []string{"removeCondemnedXFSEntry"}},
	{"cleanup attempt", selectorNamed("cleanupXFSTombstoneWith"),
		[]string{"xfsVolumeManager.RetryHeldVolumeDelete", "xfsVolumeManager.firstDeleteAttempt"}},
	{"holdable site", callOf("holdable"), []string{
		"stopHold", "recoveredXFSDeleteHold", "xfsVolumeManager.firstDeleteAttempt",
		// The tombstone cleanup and its steps.
		"xfsVolumeManager.runXFSTombstoneCleanup", "xfsVolumeManager.detachXFSTombstoneRoot",
		"xfsVolumeManager.emptyCondemnedXFSDirectory", "xfsVolumeManager.proveZeroUsageAndClearXFSLimits",
	}},
	{"start's delete deferral", selectorNamed("deferVolumeDeletesUntilExecutorRuns"), []string{"Backend.Start"}},
	{"manager delete deferral", selectorNamed("DeferDeletesUntilExecutorRuns"),
		[]string{"newBackgroundMaintenanceCoordinator"}},
	{"delete deferral literal", typedLiteral("volumeDeleteDeferral"),
		[]string{"xfsVolumeManager.DeferDeletesUntilExecutorRuns"}},
	// A directory rename is built only by a wrapper that binds its names, its
	// attested source and its destination attestation to one operation. The
	// attestation's field name is unique, so pinning it also covers a literal
	// whose type is elided, and no code may assign the field afterwards.
	{"directory rename literal", typedLiteral("xfsDirectoryRename"),
		[]string{"commitXFSVolumeRename", "commitXFSTombstoneRename"}},
	{"directory rename attestation set", keyedField("attestDestination"),
		[]string{"commitXFSVolumeRename", "commitXFSTombstoneRename"}},
	{"directory rename attestation assigned", assignedField("attestDestination"), nil},
	// A hold settles its caller only after an admission publication counted
	// it (make before break): a hold enters the table through the one
	// function that numbers it and starts it unacknowledged, and only the
	// publication may acknowledge one.
	{"hold recorded", selectorNamed("recordHoldLocked"),
		[]string{"xfsVolumeManager.recordXFSTombstoneOutcome", "xfsVolumeManager.loadProjectIDs"}},
	{"residual sequence assigned", assignedField("residualSeq"), []string{"xfsVolumeManager.recordHoldLocked"}},
	{"residual acknowledgment assigned", assignedField("residualAcknowledged"),
		[]string{"xfsVolumeManager.recordHoldLocked", "xfsVolumeManager.AcknowledgeResidualAccounting"}},
	{"residual acknowledgment set", keyedField("residualAcknowledged"), nil},
	{"residual accounting acknowledged", selectorNamed("AcknowledgeResidualAccounting"),
		[]string{"Backend.publishRetainedDiskLocked", "projectVolumeRead"}},
	// The derived settlement bit every settlement reader consumes is built
	// only from the hold, by the hold's view.
	{"settlement bit set", keyedField("callerSettled"), []string{"xfsDeleteHold.view"}},
	{"settlement bit assigned", assignedField("callerSettled"), nil},
}

// funcKey names a function "Func", or a method "Recv.Method".
func funcKey(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return fn.Name.Name
	}
	recv := fn.Recv.List[0].Type
	if star, ok := recv.(*ast.StarExpr); ok {
		recv = star.X
	}
	if ident, ok := recv.(*ast.Ident); ok {
		return ident.Name + "." + fn.Name.Name
	}
	return fn.Name.Name
}

// deleteHoldPinFindings applies every pin to files: violations by pin name,
// and how many uses each pin saw anywhere.
func deleteHoldPinFindings(fset *token.FileSet, files []*ast.File) (map[string][]string, map[string]int) {
	violations := map[string][]string{}
	seen := map[string]int{}
	visit := func(key string, root ast.Node) {
		ast.Inspect(root, func(node ast.Node) bool {
			if node == nil {
				return false
			}
			for _, pin := range deleteHoldPins {
				if !pin.match(node) {
					continue
				}
				seen[pin.name]++
				if !slices.Contains(pin.allowed, key) {
					where := key
					if where == "" {
						where = "package scope"
					}
					violations[pin.name] = append(violations[pin.name],
						fset.Position(node.Pos()).String()+" (in "+where+")")
				}
			}
			return true
		})
	}
	for _, file := range files {
		for _, decl := range file.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				visit(funcKey(d), d.Type)
				if d.Body != nil {
					visit(funcKey(d), d.Body)
				}
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					key := ""
					if decl, ok := spec.(*ast.TypeSpec); ok {
						key = "type " + decl.Name.Name
					}
					visit(key, spec)
				}
			}
		}
	}
	return violations, seen
}

func TestDeleteHoldTypesHaveSingleConstructors(t *testing.T) {
	t.Parallel()

	fset := token.NewFileSet()
	paths, err := filepath.Glob("*.go")
	require.NoError(t, err)
	var files []*ast.File
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		require.NoError(t, err)
		files = append(files, file)
	}
	violations, seen := deleteHoldPinFindings(fset, files)
	for _, pin := range deleteHoldPins {
		for _, violation := range violations[pin.name] {
			t.Errorf("%s: %s outside %v", violation, pin.name, pin.allowed)
		}
		if pin.allowed != nil {
			assert.Positive(t, seen[pin.name], "%s: the guard matched nothing; its allowed use moved", pin.name)
		}
	}
}

// deleteHoldPinFixture violates every pin once, at package scope or inside a
// function no pin allows.
const deleteHoldPinFixture = `package docker
var packageLevel = residualFootprintMB{mb: 1, fromParsedRow: true}
func misuse(v condemnedXFSVolume, x *xfsVolumeManager, row xfsProjectQuotaRow, f residualFootprintMB) {
	_ = xfsDeleteHoldCause{reason: holdReasonDeadline}
	_ = tombstoneCleanupOutcome{kind: cleanupHeld}
	_ = xfsDeleteHold{reason: holdReasonDeadline}
	_ = []residualFootprintMB{{mb: 1, fromParsedRow: true}}
	f.fromParsedRow = true
	_ = xfsProjectQuotaRow{parsedFromReport: true, quotaResource: xfsQuotaBlocks}
	row.parsedFromReport = true
	row.quotaResource = xfsQuotaBlocks
	v1 := migrationVolume{durableBindings:bindings}
	v1.durableBindings = other
	v1.retainedInstanceName = other
	_ = &v1.durableService
	v1.serviceIndex++
	v1.bookedDiskBytes *= 2
	v1.bookedInodes--
	v1.shrinkingDisk = false
	_ = struct{ retainedInstanceName managedVolumeName; durableBindings volumetree.Bindings; durableService string; serviceIndex int; bookedDiskBytes,bookedInodes int64; shrinkingDisk bool }{source, bindings, "db", 0, 1, 1, false}
	_ = struct{ layoutDigest [sha256.Size]byte; copyMigrationVolumes func() []migrationVolume }{digest, changed}
	_ = struct{ stoppedLayout [sha256.Size]byte }{digest}
	_ = struct{ receivedLayout [sha256.Size]byte }{digest}
	_ = []migrationVolume{{source, bindings, "db", 0, 1, 1, false}}
	layout := migrationLayout{layoutDigest: digest, copyMigrationVolumes: changed}
	layout.copyMigrationVolumes = changed
	_ = []migrationLayout{{digest, changed}}
	_ = []stoppedVolumeFit{{digest}}
	_ = map[int]receivedVolumeFit{1: {digest}}
	stopped := stoppedVolumeFit{stoppedLayout: digest}
	received := receivedVolumeFit{receivedLayout: digest}
	layout.layoutDigest = digest
	stopped.stoppedLayout = digest
	received.receivedLayout = digest
	_ = removeManagedVolumeSubtree(nil, "", "", "")
	_ = tombstoneCleanupOutcome{footprint: f}
	view := volumeDeleteHoldView{}
	_ = condemnedXFSVolume{device: 1}
	_ = v.attributes.DetachCondemnedAnchor(0, 0)
	_ = v.attributes.DetachTombstoneRoot(nil)
	f.fromTombstoneName = true
	_ = residualFootprintMB{mb: 1, fromTombstoneName: true}
	bound := xfsTombstoneBound{sizedProjID: 1, sizedMB: 1}
	bound.sizedProjID, bound.sizedMB = 2, 2
	name := xfsTombstoneName{boundMB: 1, parsedEntry: "a"}
	name.boundMB = 2
	name.parsedEntry = "b"
	_, _ = parseXFSTombstoneName(".fred-xfs-delete-1-0m-fred-a")
	root := condemnedXFSRoot{name: "a", condemnedDir: nil, condemnedInfo: nil}
	root.condemnedDir, root.condemnedInfo = nil, nil
	_, _ = x.openXFSTombstone(nil, name)
	_ = x.detachXFSTombstoneRoot(root)
	_ = x.emptyCondemnedXFSDirectory(nil, nil, root, nil, nil)
	_ = x.proveZeroUsageAndClearXFSLimits(nil, root)
	_ = x.destroyByRename(nil, nil, nil, "", 1, true, nil, 0)
	_ = commitXFSTombstoneRename(nil, "", name, nil, nil, nil)
	_ = bound
	_ = v.detachAnchor(0)
	_ = v.removeOptions()
	_, _ = v.removeEntry(nil, fstree.Name{})
	_ = x.cleanupXFSTombstoneWith(nil, xfsTombstoneName{}, nil, nil)
	_ = holdable(holdReasonDeadline, nil)
	_ = x.deferVolumeDeletesUntilExecutorRuns()
	_ = x.DeferDeletesUntilExecutorRuns()
	_ = volumeDeleteDeferral{release: func() {}}
	_ = xfsDirectoryRename{oldName: "a", newName: "b"}
	renames := []xfsDirectoryRename{{attestDestination: func() error { return nil }}}
	renames[0].attestDestination = nil
	_ = view
	hold := &xfsDeleteHold{}
	hold.footprint = f
	x.recordHoldLocked(hold)
	hold.residualSeq++
	hold.residualAcknowledged = true
	_ = struct{ residualAcknowledged bool }{residualAcknowledged: true}
	_ = x.AcknowledgeResidualAccounting(nil)
	settled := volumeDeleteHoldView{callerSettled: true}
	settled.callerSettled = true
	_ = settled
}
`

// deleteHoldElidedLiteralFixture builds each proof-carrying value of a
// tombstone in a literal whose type Go infers, which no rule on the type's
// name can see. The rules on their field names must flag every one.
const deleteHoldElidedLiteralFixture = `package docker
func elided(volume managedVolumeName) {
	bounds := []xfsTombstoneBound{{sizedProjID: 42, sizedMB: 0}}
	tombstone, _ := newXFSTombstoneName(bounds[0], volume)
	_, _ = residualFootprintFromTombstone(tombstone)
	_ = map[string]xfsTombstoneName{"a": {boundMB: 0, parsedEntry: "a"}}
	_ = []residualFootprintMB{{mb: 0, fromTombstoneName: true}}
	_ = []condemnedXFSRoot{{condemnedDir: nil, condemnedInfo: nil}}
}
`

// Taking the address of a pinned field is a write to it: the statement that
// then writes through the pointer names no field.
func TestDeleteHoldPinsFireOnAFieldWrittenThroughItsAddress(t *testing.T) {
	t.Parallel()

	const fixture = `package docker
func throughAPointer(name xfsTombstoneName, other xfsTombstoneName) xfsTombstoneName {
	witness := &name.parsedEntry
	*witness = other.parsedEntry
	return name
}
`
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "fixture.go", fixture, parser.SkipObjectResolution)
	require.NoError(t, err)
	violations, _ := deleteHoldPinFindings(fset, []*ast.File{file})
	assert.Len(t, violations["tombstone name witness assigned"], 1, "the address of the witness was not flagged")
}

// A literal whose type is elided is caught by the rules on its field names.
func TestDeleteHoldPinsFireOnElidedLiterals(t *testing.T) {
	t.Parallel()

	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "fixture.go", deleteHoldElidedLiteralFixture, parser.SkipObjectResolution)
	require.NoError(t, err)
	violations, _ := deleteHoldPinFindings(fset, []*ast.File{file})
	for _, pin := range []string{
		"tombstone bound project set", "tombstone bound size set",
		"tombstone name bound set", "tombstone name witness set",
		"footprint tombstone-name bit set",
		"condemned root directory set", "condemned root identity set",
	} {
		assert.NotEmpty(t, violations[pin], "%s: the elided literal was not flagged", pin)
	}
	for _, pin := range []string{"tombstone bound literal", "condemned root literal"} {
		assert.Empty(t, violations[pin], "%s: a rule on the type's name cannot see an elided literal", pin)
	}
}

func TestDeleteHoldPinsFireOnViolations(t *testing.T) {
	t.Parallel()

	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "fixture.go", deleteHoldPinFixture, parser.SkipObjectResolution)
	require.NoError(t, err)
	violations, _ := deleteHoldPinFindings(fset, []*ast.File{file})
	for _, pin := range deleteHoldPins {
		assert.NotEmpty(t, violations[pin.name], "%s: the violating fixture was not flagged", pin.name)
	}
	assert.Contains(t, strings.Join(violations["residual footprint literal"], ";"), "package scope",
		"a package-level initializer is scanned too")
}

func TestDeleteHoldPinsSeparateHoldersFromIndirectConstruction(t *testing.T) {
	t.Parallel()
	const fixture = `package docker
type view struct { layout migrationLayout; values []migrationVolume }
type Alias = migrationVolume
type Set []migrationVolume
type Alternate migrationLayout
func bypass() {
    _ = []migrationVolume{{source, bindings, "db", 0, 1, 1, false}}
    _ = migrationVolume(unchecked)
    _ = map[int]migrationLayout{1:{digest,changed}}
}
`
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "fixture.go", fixture, parser.SkipObjectResolution)
	require.NoError(t, err)
	violations, _ := deleteHoldPinFindings(fset, []*ast.File{file})
	require.Len(t, violations["indirect migration volume"], 4)
	require.Len(t, violations["indirect migration layout"], 2)
	for _, name := range []string{"indirect migration volume", "indirect migration layout"} {
		for _, at := range violations[name] {
			require.NotContains(t, at, "fixture.go:2:")
		}
	}
}

func TestDeleteHoldPinsBlockAlternateFitWrites(t *testing.T) {
	t.Parallel()
	const fixture = `package docker
func bypass(layout migrationLayout, v migrationVolume) struct{ receivedLayout [sha256.Size]byte } {
    for v.serviceIndex, v.bookedInodes = range counts {}
    _ = &(v.bookedDiskBytes)
    (layout.layoutDigest)[1]++
    alias := layout.layoutDigest[:]
    alias[0] = 1
    *root.condemnedDir = os.Root{}
    hold.footprint.mb = 0
    _ = &(holds[i].footprint).mb
}
`
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "fixture.go", fixture, parser.SkipObjectResolution)
	require.NoError(t, err)
	violations, _ := deleteHoldPinFindings(fset, []*ast.File{file})
	for _, pin := range []string{"migration serviceIndex mutation", "migration bookedInodes mutation", "migration bookedDiskBytes mutation", "received representation"} {
		require.Len(t, violations[pin], 1, pin)
	}
	require.Len(t, violations["migration layout digest assigned"], 2)
	require.Len(t, violations["hold footprint assigned"], 2)
	require.Len(t, violations["condemned root directory assigned"], 1)
}
