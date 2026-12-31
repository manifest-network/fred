package testutil

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The type checker separates phases across packages. Inside a package pin
// the private fields, journal writers and their uses (including references
// passed as function values). Fixture violations below keep the scan live.
type migrationBoundary struct {
	dir       string
	allowed   map[string][]string
	violation string
}

var migrationBoundaries = []migrationBoundary{
	// The deployment lint rule admits whole files. Within placement, only
	// the initial call and the recovery path may reach restore dispatch.
	// The two Restore field reads count panics. The transport is invoked
	// through backend.InvokeRestore. A hold can be lifted only in projection.
	{dir: "internal/provisioner/placement",
		allowed: map[string][]string{
			"Restore":          {"exactBackend", "invokeRestore"},
			"InvokeRestore":    {"invokeRestore"},
			"invokeRestore":    {"invokeRestore", "RestoreCoordinator.execute", "AttemptRecoveryCoordinator.redeliverRestore"},
			"attestRestore":    {"OperationCoordinator.attestRestore", "RestoreCoordinator.execute", "AttemptRecoveryCoordinator.redeliverRestore"},
			"redeliverRestore": {"AttemptRecoveryCoordinator.redeliverRestore", "AttemptRecoveryCoordinator.Recover"},
			"restoreRetry{}":   {"AttemptRecoveryCoordinator.Recover"},
			"placementLocked":  {"quarantineReaffirmation.placementLocked", "Store.projectInventory", "Store.projectRetiredOwnerLocked"},
		},
		violation: `package placement
var bypass = invokeRestore
func (other) execute(){
    _ = client.Restore
    _ = transport.InvokeRestore
    _ = coordinator.attestRestore
    _ = recovery.redeliverRestore
    _ = restoreRetry{}
    _ = proof.placementLocked
}`,
	},
	{dir: "internal/backend/internal/volumetree",
		allowed: map[string][]string{
			"Bindings{}":    {"Parse"},
			"declaredPaths": {"type Bindings", "Parse", "Bindings.Targets", "Bindings.Roots", "Bindings.Locate"},
		},
		violation: `package volumetree
func bypass(){
    _=Bindings{declaredPaths: []string{"_wp"}}
    other.declaredPaths[0]=".fred-project-id"
}`,
	},
	{
		dir: "internal/backend/shared/internal/worker",
		allowed: map[string][]string{
			"CapturedInodes":       {"StageRoot.CapturedInodes"},
			"ReaderClaim{}":        {"Idle.ReserveRecheck"},
			"CheckedReaderClaim{}": {"ReaderClaim.CheckReaderAttempt"},
			"readerCheck{}":        {"localReader.confirmReader"},
			"readerCheck":          {"type readerCheck", "type ReaderAttempt", "type CheckedReaderClaim", "localReader.confirmReader"},
			"pendingReaderCheck":   {"type ReaderAttempt", "localReader.confirmReader", "ReaderClaim.CheckReaderAttempt"},
			"answeredReaderCheck":  {"type CheckedReaderClaim", "localReader.confirmReader", "ReaderClaim.CheckReaderAttempt"},
			"checkEnded":           {"type readerCheck", "localReader.confirmReader", "ReaderClaim.CheckReaderAttempt"},
			"readerActive":         {"ReaderClaim.readerActive", "ReaderClaim.CheckReaderAttempt", "localReader.readerCurrent"},
			"confirmReader":        {"localReader.confirmReader", "localReader.readerCurrent"},
			"ReaderAttempt{}":      {"localReader.confirmReader"},
			"LocalMatch{}":         {"ReaderClaim.Recheck"},
			"readerReservation{}":  {"Idle.ReserveRecheck"},
			"readerAttempt{}":      {"birthSlot.reserveRecheck"},
			"localReader{}":        {"ReaderClaim.Recheck"},
			"pairedReader{}":       {"birthSlot.inspectDelivery"},
			"recheckedTree{}":      {"treeAnchor.recheckReceived"},
			"recheckResult{}":      {"resultPipe.collectRecheck"},
			"reservation":          {"type ReaderClaim", "Idle.ReserveRecheck", "ReaderClaim.Recheck", "ReaderClaim.CheckReaderAttempt", "ReaderClaim.CheckLocalMatch", "ReaderClaim.readerActive"},
			"checkingReader":       {"type readerCheck", "localReader.confirmReader", "ReaderClaim.CheckReaderAttempt"},
			"matchedReader":        {"type LocalMatch", "ReaderClaim.Recheck", "ReaderClaim.CheckLocalMatch"},
			"readerLease":          {"type readerReservation", "Idle.ReserveRecheck", "birthSlot.reserveRecheck", "ReaderClaim.Recheck", "ReaderClaim.CheckLocalMatch", "ReaderClaim.readerActive", "localReader.readerLive", "localReader.prepareRecheck", "readerAttempt.ownsReaderLocked"},
			"readerDevice":         {"type readerReservation", "Idle.ReserveRecheck", "birthSlot.reserveRecheck", "ReaderClaim.Recheck", "ReaderClaim.CheckLocalMatch", "ReaderClaim.CheckReaderAttempt"},
			"readerStamp":          {"type readerReservation", "Idle.ReserveRecheck", "birthSlot.reserveRecheck", "ReaderClaim.CheckLocalMatch", "ReaderClaim.CheckReaderAttempt", "localReader.readerCreationLocked", "birthSlot.recheckMember", "ReaderClaim.readerActive"},
			"activeRecord":         {"type readerReservation", "Idle.ReserveRecheck", "birthSlot.reserveRecheck", "ReaderClaim.Recheck", "ReaderClaim.CheckLocalMatch", "ReaderClaim.CheckReaderAttempt", "localReader.prepareRecheck", "birthSlot.recheckMember"},
			"spentReader":          {"type readerReservation", "birthSlot.reserveRecheck", "readerAttempt.ownsReaderLocked"},
			"originalReader":       {"type readerAttempt", "birthSlot.reserveRecheck", "readerAttempt.ownsReaderLocked", "localReader.readerLive", "localReader.readerCreationLocked", "localReader.prepareRecheck", "birthSlot.recheckMember"},
			"readerBirth":          {"type readerAttempt", "birthSlot.reserveRecheck", "readerAttempt.ownsReaderLocked", "ReaderClaim.readerActive", "localReader.readerCreationLocked"},
			"issuedRecheck":        {"type readerAttempt", "birthSlot.reserveRecheck", "readerAttempt.ownsReaderLocked", "localReader.readerCreationLocked", "localReader.prepareRecheck", "birthSlot.recheckMember"},
			"activeAttempt":        {"type localReader", "ReaderClaim.Recheck", "localReader.readerLive", "localReader.readerCurrent", "localReader.readerCreationLocked", "localReader.prepareRecheck", "birthSlot.recheckMember", "localReader.confirmReader"},
			"readerAnchor":         {"type localReader", "ReaderClaim.Recheck", "localReader.readerCurrent", "localReader.prepareRecheck"},

			"readerInvocation":     {"type readerAttempt", "birthSlot.reserveRecheck", "localReader.readerLive", "ReaderClaim.readerActive", "ReaderClaim.CheckLocalMatch"},
			"latestReader":         {"type lease", "lease.release", "borrow.begin", "birthSlot.reserveRecheck", "readerAttempt.ownsReaderLocked"},
			"readerProof":          {"type localReader", "ReaderClaim.Recheck", "localReader.readerCurrent"},
			"readerOwner":          {"type localReader", "ReaderClaim.Recheck", "localReader.confirmReader"},
			"readerMarker":         {"type localReader", "ReaderClaim.Recheck", "localReader.readerCurrent"},
			"observedRecheck":      {"type recheckedTree", "treeAnchor.recheckReceived", "recheckedTree.publishRecheck"},
			"recordedDigest":       {"type recheckResult", "birthSlot.recheckMember", "resultPipe.collectRecheck"},
			"CheckReaderClaim":     {"type readerCustody", "localReader.confirmReader"},
			"ReserveRecheck":       {"Idle.ReserveRecheck"},
			"CheckLocalMatch":      {"ReaderClaim.CheckLocalMatch"},
			"CheckReaderAttempt":   {"ReaderClaim.CheckReaderAttempt"},
			"Recheck":              {"ReaderClaim.Recheck", "RunRecoveryReader", "recheckedTree.publishRecheck"},
			"reserveRecheck":       {"birthSlot.reserveRecheck", "ReaderClaim.Recheck"},
			"recheckMember":        {"birthSlot.recheckMember", "ReaderClaim.Recheck"},
			"CheckReaderPins":      {"Device.CheckReaderPins"},
			"anchorRecheck":        {"Device.anchorRecheck", "Device.CheckReaderPins", "ReaderClaim.Recheck"},
			"ownsReaderLocked":     {"readerAttempt.ownsReaderLocked", "localReader.readerCreationLocked", "ReaderClaim.readerActive", "ReaderClaim.CheckLocalMatch"},
			"prepareRecheck":       {"localReader.prepareRecheck", "birthSlot.recheckMember"},
			"encodeReaderRecord":   {"ReaderRecord.encodeReaderRecord", "Idle.ReserveRecheck", "localReader.prepareRecheck"},
			"configureReader":      {"readerCommand.configureReader", "birthSlot.prepareReader", "localReader.prepareRecheck"},
			"checkSpawnLocked":     {"birthLease.checkSpawnLocked", "birthLease.checkCreationLocked", "localReader.readerCreationLocked"},
			"lockedRelease":        {"lease.lockedRelease", "LaunchClaim.releaseFor", "localReader.prepareRecheck"},
			"waitVacant":           {"birthSlot.waitVacant", "birthSlot.afterChild", "birthSlot.runReader"},
			"runReader":            {"birthSlot.runReader", "birthSlot.inspectDelivery", "birthSlot.recheckMember"},
			"readFrozenBytes":      {"readFrozenBytes", "readFrozenDescription", "readRecheck"},
			"publishRecheck":       {"recheckedTree.publishRecheck", "RunRecoveryReader"},
			"collectRecheck":       {"resultPipe.collectRecheck", "birthSlot.recheckMember"},
			"readerCurrent":        {"localReader.readerCurrent", "type readerAuthority", "pairedReader.readerCurrent", "birthSlot.runReader", "birthSlot.inspectDelivery", "birthSlot.recheckMember"},
			"readerLive":           {"localReader.readerLive", "type readerAuthority", "pairedReader.readerLive", "birthSlot.runReader", "localReader.readerCurrent", "pairedReader.readerCurrent", "birthSlot.recheckMember"},
			"readerCreationLocked": {"localReader.readerCreationLocked", "type readerAuthority", "pairedReader.readerCreationLocked", "birthSlot.runReader"},

			"checkCreationLocked":       {"birthLease.checkCreationLocked", "birthSlot.startLoader", "pairedReader.readerCreationLocked"},
			"relayMu":                   {"type loanState", "loanState.reserveRelay", "loanState.hasRelay"},
			"reserveRelay":              {"loanState.reserveRelay", "reportInbox.attachSender", "rootDelivery.attachReceiver"},
			"hasRelay":                  {"loanState.hasRelay", "deliveredStage.sealVerification", "LaunchClaim.CheckExportReturn"},
			"SenderDeadline":            {"loaderCommand.publicationDeadline"},
			"completedLocked":           {"launchBinding.completedLocked", "LaunchClaim.returnDomain", "LaunchClaim.importDomain"},
			"ReceiveImport":             {"LaunchClaim.ReceiveImport"},
			"ImportReturn{}":            {"LaunchClaim.ReceiveImport"},
			"returnedImport":            {"type ImportReturn", "LaunchClaim.ReceiveImport", "LaunchClaim.CheckImportReturn", "LaunchClaim.importDomain"},
			"returnedStage":             {"type ImportReturn", "LaunchClaim.ReceiveImport", "LaunchClaim.importDomain"},
			"comparedImport{}":          {"birthSlot.runImport"},
			"importCommand":             {"type comparedImport", "birthSlot.runImport", "comparedImport.checkComparedStage", "LaunchClaim.importDomain"},
			"importReader":              {"type comparedImport", "birthSlot.runImport", "comparedImport.checkComparedStage", "LaunchClaim.importDomain"},
			"importNotice":              {"type comparedImport", "birthSlot.runImport", "LaunchClaim.importDomain"},
			"importComparison":          {"type comparedImport", "birthSlot.runImport", "comparedImport.checkComparedStage", "LaunchClaim.importDomain"},
			"importCaller":              {"type comparedImport", "birthSlot.runImport", "LaunchClaim.importDomain"},
			"importUntil":               {"type comparedImport", "birthSlot.runImport", "LaunchClaim.importDomain"},
			"importDomain":              {"LaunchClaim.importDomain", "LaunchClaim.CheckImportReturn"},
			"checkComparedStage":        {"comparedImport.checkComparedStage", "LaunchClaim.CheckImportReturn"},
			"CheckImportReturn":         {"LaunchClaim.CheckImportReturn", "LaunchClaim.ReceiveImport"},
			"CheckedImport{}":           {"LaunchClaim.CheckImportReturn"},
			"returnedReader":            {"type CheckedImport", "LaunchClaim.CheckImportReturn", "CheckedImport.CheckReturnedImportDomain"},
			"CheckReturnedImportDomain": {"CheckedImport.CheckReturnedImportDomain", "LaunchClaim.CheckImportReturn"},
			"BindRelease":               {"Domain.BindRelease"},
			"ReleasePins{}":             {},
			"domainRelease{}":           {"Domain.BindRelease"},
			"boundRelease":              {"type assignment", "Domain.BindRelease", "lease.lockedRelease"},
			"releaseRoot":               {"type domainRelease", "Domain.BindRelease", "domainRelease.installFor"},
			"releasePins":               {"type domainRelease", "Domain.BindRelease", "domainRelease.installFor"},
			"installFor":                {"Domain.BindRelease", "domainRelease.installFor", "lease.lockedRelease"},
			"releaseFor":                {"LaunchClaim.releaseFor", "LaunchClaim.SendExport", "LaunchClaim.ReceiveImport"},
			"trustedReleaseRoot":        {"trustedReleaseRoot", "Domain.BindRelease", "loaderRelease.pinLoader", "loaderInstall.inheritBundle"},
			"SenderSHA256":              {"type ReleasePins", "Domain.BindRelease", "domainRelease.installFor"},
			"ReceiverSHA256":            {"type ReleasePins", "Domain.BindRelease", "domainRelease.installFor"},
			"LoaderSHA256":              {"type ReleasePins", "Domain.BindRelease", "domainRelease.installFor"},
			"ServiceUID":                {"type ReleasePins", "domainRelease.installFor"},
			"ServiceGID":                {"type ReleasePins", "domainRelease.installFor"},
			"packetFor":                 {"treeAnchor.packetFor", "treeAnchor.prepareLoan", "treeAnchor.matchesAttachment", "CaptureSource", "LaunchClaim.SendExport"},
			"matchesAttachment":         {"treeAnchor.matchesAttachment", "pinnedSource.checkSourceLoan", "StageRoot.PhaseAt", "comparedImport.checkComparedStage"},
			"CaptureSource":             {"CaptureSource"},
			"SourceRoot{}":              {"CaptureSource"},
			"pinnedSource{}":            {"CaptureSource"},
			"sourcePins":                {"type SourceRoot", "CaptureSource", "SourceRoot.CheckSource", "LaunchClaim.SendExport", "LaunchClaim.returnDomain"},
			"sourceAnchor":              {"type pinnedSource", "CaptureSource", "pinnedSource.checkSourceLoan", "pinnedSource.checkSourceHandles", "LaunchClaim.SendExport"},
			"sourceReference":           {"type pinnedSource", "CaptureSource", "pinnedSource.checkSourceHandles"},
			"sourceScope":               {"type pinnedSource", "CaptureSource", "pinnedSource.checkSourceLoan", "LaunchClaim.SendExport", "LaunchClaim.returnDomain"},
			"CheckSource":               {"SourceRoot.CheckSource", "claimedExportCustody.CheckExportClaim"},
			"CheckedExport{}":           {"LaunchClaim.CheckExportReturn"},
			"returnedDomain":            {"type CheckedExport", "LaunchClaim.CheckExportReturn", "CheckedExport.CheckReturnedDomain"},
			"CheckReturnedDomain":       {"LaunchClaim.CheckExportReturn", "CheckedExport.CheckReturnedDomain"},
			"returnDomain":              {"LaunchClaim.CheckExportReturn", "LaunchClaim.returnDomain"},
			"checkSourceLoan":           {"SourceRoot.CheckSource", "pinnedSource.checkSourceLoan", "LaunchClaim.CheckExportReturn"},
			"returnedSource":            {"type ExportReturn", "LaunchClaim.SendExport", "LaunchClaim.CheckExportReturn", "LaunchClaim.returnDomain"},
			"SendExport":                {"LaunchClaim.SendExport"},
			"CheckExportReturn":         {"LaunchClaim.SendExport", "LaunchClaim.CheckExportReturn"},
			"ExportReturn{}":            {"LaunchClaim.SendExport"},
			"publishedExport{}":         {"birthSlot.runExport"},
			"returnedExport":            {"type ExportReturn", "LaunchClaim.SendExport", "LaunchClaim.CheckExportReturn", "LaunchClaim.returnDomain"},
			"exportCommand":             {"type publishedExport", "birthSlot.runExport", "LaunchClaim.CheckExportReturn", "LaunchClaim.returnDomain"},
			"exportNotice":              {"type publishedExport", "birthSlot.runExport", "LaunchClaim.returnDomain"},
			"exportCaller":              {"type publishedExport", "birthSlot.runExport", "LaunchClaim.returnDomain"},
			"exportUntil":               {"type publishedExport", "birthSlot.runExport", "LaunchClaim.returnDomain"},
			"CheckSendingAttempt":       {"LaunchClaim.CheckSendingAttempt"},
			"CheckBorrow":               {"LaunchClaim.CheckBorrow", "LaunchClaim.SendExport", "LaunchClaim.ReceiveImport"},
			"StageRoot{}":               {"CaptureStage"},
			"stagedPins":                {"type StageRoot", "CaptureStage", "StageRoot.PhaseAt", "LaunchClaim.importDomain", "LaunchClaim.ReceiveImport", "comparedImport.checkComparedStage", "StageRoot.CapturedInodes"},
			"pinnedStage{}":             {"CaptureStage"},
			"pinnedScope":               {"type pinnedStage", "CaptureStage", "StageRoot.PhaseAt", "LaunchClaim.importDomain", "LaunchClaim.ReceiveImport"},
			"initialTree":               {"type pinnedStage", "CaptureStage", "StageRoot.PhaseAt", "comparedImport.checkComparedStage", "pinnedStage.stageHandles", "LaunchClaim.ReceiveImport", "StageRoot.CapturedInodes"},
			"markerReference":           {"type pinnedStage", "CaptureStage", "pinnedStage.stageHandles"},
			"readReference":             {"readReference", "CaptureStage", "pinnedStage.stageHandles", "CaptureSource", "pinnedSource.checkSourceHandles", "Domain.BindRelease", "localReader.readerCurrent", "Device.anchorRecheck"},
			"CaptureStage":              {"CaptureStage"},
			"PhaseAt":                   {"StageRoot.PhaseAt", "comparedImport.checkComparedStage", "claimedImportCustody.CheckImportClaim"},
			"stageHandles":              {"pinnedStage.stageHandles", "StageRoot.PhaseAt", "LaunchClaim.ReceiveImport"},
			"sameStageIdentity":         {"sameStageIdentity", "pinnedStage.stageHandles", "comparedImport.checkComparedStage"},
			"emptyStagePinned":          {"treeAnchor.emptyStagePinned", "CaptureStage", "LaunchClaim.ReceiveImport"},
			"expectedStage":             {"type claimedImportCustody", "LaunchClaim.ReceiveImport", "claimedImportCustody.CheckImportClaim"},
			"LaunchClaim{}":             {"Idle.ReserveLaunch"},
			"launchBinding{}":           {"Idle.ReserveLaunch"},
			"ReserveLaunch":             {"Idle.ReserveLaunch"},
			"LaunchAttempt{}":           {"senderWiring.holdsClaim", "receiverWiring.holdsClaim", "comparedImport.checkComparedStage"},
			"claimBinding":              {"type LaunchClaim", "Idle.ReserveLaunch", "LaunchClaim.CheckAttempt", "LaunchClaim.CheckBorrow", "LaunchClaim.checkCustodyAttempt", "LaunchClaim.returnDomain", "LaunchClaim.releaseFor", "LaunchClaim.importDomain"},
			"claimLease":                {"type launchBinding", "Idle.ReserveLaunch", "LaunchClaim.CheckAttempt", "LaunchClaim.CheckBorrow", "LaunchClaim.checkCustodyAttempt", "LaunchClaim.returnDomain", "LaunchClaim.releaseFor", "launchBinding.completedLocked", "LaunchClaim.importDomain"},
			"boundCommand":              {"type launchBinding", "LaunchClaim.CheckAttempt", "LaunchClaim.CheckBorrow", "launchBinding.ownsCommandLocked", "LaunchClaim.checkCustodyAttempt"},
			"checkingCommand":           {"type LaunchAttempt", "LaunchClaim.CheckAttempt", "senderWiring.holdsClaim", "receiverWiring.holdsClaim", "StageRoot.PhaseAt", "LaunchClaim.CheckSendingAttempt", "SourceRoot.CheckSource", "LaunchClaim.checkCustodyAttempt", "comparedImport.checkComparedStage"},
			"CheckAttempt":              {"LaunchClaim.CheckAttempt", "LaunchClaim.CheckSendingAttempt"},
			"boundClaim":                {"type loaderCommand", "LaunchClaim.CheckAttempt", "launchBinding.ownsCommandLocked", "LaunchClaim.checkCustodyAttempt"},
			"liveAttemptLocked":         {"loaderCommand.liveAttemptLocked", "LaunchClaim.CheckAttempt", "LaunchClaim.checkCustodyAttempt"},
			"ownsCommandLocked":         {"launchBinding.ownsCommandLocked", "LaunchClaim.CheckAttempt", "LaunchClaim.checkCustodyAttempt", "launchBinding.completedLocked"},
			"claimedExportCustody{}":    {"LaunchClaim.SendExport"},
			"claimedImportCustody{}":    {"LaunchClaim.ReceiveImport"},
			"checkCustodyAttempt":       {"LaunchClaim.checkCustodyAttempt", "claimedExportCustody.CheckExportClaim", "claimedImportCustody.CheckImportClaim"},
			"expectedClaim":             {"type claimedExportCustody", "LaunchClaim.SendExport", "claimedExportCustody.CheckExportClaim", "type claimedImportCustody", "LaunchClaim.ReceiveImport", "claimedImportCustody.CheckImportClaim"},
			"innerOwner":                {"type claimedExportCustody", "LaunchClaim.SendExport", "claimedExportCustody.CheckExportClaim", "type claimedImportCustody", "LaunchClaim.ReceiveImport", "claimedImportCustody.CheckImportClaim"},
			"expectedSource":            {"type claimedExportCustody", "LaunchClaim.SendExport", "claimedExportCustody.CheckExportClaim"},
			"checkSourceHandles":        {"pinnedSource.checkSourceHandles", "pinnedSource.checkSourceLoan", "LaunchClaim.SendExport"},

			"issuedReader":         {"type birthLease", "birthSlot.reserveReader", "launchBinding.completedLocked", "birthSlot.runImport", "birthLease.checkCreationLocked", "birthSlot.reserveCommand", "birthSlot.reserveRecheck", "readerAttempt.ownsReaderLocked"},
			"readerCommand{}":      {"birthSlot.reserveReader", "birthSlot.reserveRecheck"},
			"readerExec":           {"type readerCommand", "birthSlot.prepareReader", "readerCommand.closeReaderFiles", "birthLease.checkCreationLocked", "birthSlot.runReader", "localReader.prepareRecheck", "localReader.readerCreationLocked", "readerCommand.configureReader"},
			"readerLoan":           {"type readerCommand", "birthSlot.prepareReader", "readerCommand.discardReader", "birthSlot.inspectDelivery", "comparedImport.checkComparedStage", "birthSlot.recheckMember", "birthSlot.runReader", "localReader.prepareRecheck"},
			"readerOutput":         {"type readerCommand", "readerCommand.discardReader", "birthSlot.inspectDelivery", "birthSlot.recheckMember", "readerCommand.configureReader"},
			"readerInput":          {"type readerCommand", "birthSlot.prepareReader", "birthSlot.inspectDelivery", "birthSlot.recheckMember", "localReader.prepareRecheck"},
			"readerPIDFD":          {"type readerCommand", "birthSlot.reserveReader", "birthLease.checkCreationLocked", "birthSlot.reserveRecheck", "birthSlot.runReader", "localReader.readerCreationLocked", "readerCommand.configureReader"},
			"readerHandle":         {"type readerCommand", "readerCommand.discardReader", "birthSlot.runReader"},
			"inReaderWindow":       {"deliveredStage.inReaderWindow", "birthSlot.prepareReader", "birthSlot.inspectDelivery", "birthSlot.runImport", "pairedReader.readerLive"},
			"CheckReaderWindow":    {"deliveredStage.inReaderWindow", "LaunchClaim.importDomain"},
			"CheckSenderWindow":    {"LaunchClaim.returnDomain"},
			"reserveReader":        {"birthSlot.reserveReader", "birthSlot.prepareReader"},
			"prepareReader":        {"birthSlot.prepareReader", "birthSlot.inspectDelivery"},
			"closeReaderFiles":     {"readerCommand.closeReaderFiles", "readerCommand.discardReader", "birthSlot.runReader"},
			"discardReader":        {"readerCommand.discardReader", "birthSlot.inspectDelivery", "birthSlot.recheckMember", "readerCommand.configureReader"},
			"Kill":                 {"birthSlot.runReader"},
			"inspectDelivery":      {"birthSlot.inspectDelivery", "birthSlot.runImport"},
			"RunStageReader":       {"RunStageReader"},
			"RunRecoveryReader":    {"RunRecoveryReader"},
			"readerStage":          {"type readerStage", "openReaderStage"},
			"readerStage{}":        {"openReaderStage"},
			"openReaderStage":      {"RunStageReader", "RunRecoveryReader", "openReaderStage"},
			"readerSpace":          {"type readerStage", "RunStageReader", "RunRecoveryReader", "openReaderStage"},
			"readerTree":           {"type readerStage", "RunStageReader", "RunRecoveryReader", "openReaderStage"},
			"readerTransfer":       {"type readerStage", "RunStageReader", "RunRecoveryReader", "openReaderStage"},
			"recheckInput":         {"type recheckInput", "recheckInput.encodeRecheck", "readRecheck", "ReaderRecord.encodeReaderRecord"},
			"recheckInput{}":       {"readRecheck", "ReaderRecord.encodeReaderRecord"},
			"encodeRecheck":        {"recheckInput.encodeRecheck", "readRecheck", "ReaderRecord.encodeReaderRecord"},
			"readRecheck":          {"readRecheck", "RunRecoveryReader"},
			"recheckVersion":       {"declaration recheckVersion", "declaration recheckSize", "recheckInput.encodeRecheck", "readRecheck"},
			"recheckSize":          {"declaration recheckSize", "recheckInput.encodeRecheck", "readRecheck"},
			"recheckResultVersion": {"declaration recheckResultVersion", "writeReaderPacket", "resultPipe.readReaderPacket", "recheckedTree.publishRecheck", "resultPipe.collectRecheck"},
			"writeReaderPacket":    {"writeReaderPacket", "measuredTree.publishMeasurement", "recheckedTree.publishRecheck"},
			"readReaderPacket":     {"resultPipe.readReaderPacket", "resultPipe.collectResult", "resultPipe.collectRecheck"},
			"recheckClaim":         {"type recheckInput", "recheckInput.encodeRecheck", "readRecheck", "ReaderRecord.encodeReaderRecord"},
			"recheckRoot":          {"type recheckInput", "recheckInput.encodeRecheck", "readRecheck", "RunRecoveryReader", "ReaderRecord.encodeReaderRecord"},
			"recheckMarker":        {"type recheckInput", "recheckInput.encodeRecheck", "readRecheck", "RunRecoveryReader", "ReaderRecord.encodeReaderRecord"},
			"recheckTree":          {"type recheckInput", "recheckInput.encodeRecheck", "readRecheck", "RunRecoveryReader", "ReaderRecord.encodeReaderRecord"},
			"inheritedReader":      {"inheritedReader", "openReaderStage"},
			"readerRights":         {"declaration readerRights", "inheritedReader"},
			"nullDevice":           {"nullDevice", "nullSlot", "inheritedReader"},
			"measureReceived":      {"treeAnchor.measureReceived", "RunStageReader"},
			"localDigest":          {"type measuredTree", "treeAnchor.measureReceived", "measuredTree.publishMeasurement"},
			"publishMeasurement":   {"measuredTree.publishMeasurement", "RunStageReader"},
			"resultVersion":        {"writeReaderPacket", "measuredTree.publishMeasurement", "resultPipe.collectResult", "resultPipe.readReaderPacket", "declaration resultVersion", "declaration resultLength"},
			"resultLength":         {"writeReaderPacket", "resultPipe.readReaderPacket", "declaration resultLength"},
			"newResultPipe":        {"newResultPipe", "readerCommand.configureReader"},
			"Pipe2":                {"newResultPipe"},
			"Pipe":                 {},
			"resultRead":           {"type resultPipe", "newResultPipe", "resultPipe.closeResult", "resultPipe.readReaderPacket"},
			"closeResult":          {"resultPipe.closeResult", "resultPipe.readReaderPacket", "readerCommand.discardReader"},
			"collectResult":        {"resultPipe.collectResult", "birthSlot.inspectDelivery"},
			"reportedDigest":       {"type readerResult", "birthSlot.inspectDelivery", "resultPipe.collectResult"},
			"measuredTree{}":       {"treeAnchor.measureReceived"},
			"resultPipe{}":         {"newResultPipe"},
			"readerResult{}":       {"resultPipe.collectResult"},

			"verificationReserved":      {"type loanState", "deliveredStage.sealVerification", "StageRoot.PhaseAt", "pinnedSource.checkSourceLoan", "comparedImport.checkComparedStage"},
			"populatedAnchor":           {"loanState.populatedAnchor", "deliveredStage.sealVerification"},
			"sealVerification":          {"deliveredStage.sealVerification", "birthSlot.prepareReader"},
			"freezeDescription":         {"freezeDescription", "stoppedObservation.sealReport", "deliveredStage.sealVerification", "localReader.prepareRecheck"},
			"readFrozenDescription":     {"readFrozenDescription", "readSealedReport", "readExpectation"},
			"readExpectation":           {"readExpectation", "RunStageReader"},
			"inputAnchor":               {"type verificationInput", "deliveredStage.sealVerification", "birthSlot.prepareReader"},
			"inputScope":                {"type verificationInput", "deliveredStage.sealVerification", "birthSlot.prepareReader"},
			"inputFile":                 {"type verificationInput", "deliveredStage.sealVerification", "birthSlot.prepareReader"},
			"inputDigest":               {"type verificationInput", "deliveredStage.sealVerification", "birthSlot.prepareReader"},
			"requiredTree":              {"type verificationExpectation", "readExpectation", "treeAnchor.measureReceived"},
			"verificationInput{}":       {"deliveredStage.sealVerification"},
			"verificationExpectation{}": {"readExpectation"},

			"creationSpent":       {"type loaderCommand", "birthSlot.spendCreation", "birthSlot.reserveReader", "loaderCommand.liveAttemptLocked", "launchBinding.completedLocked", "birthLease.checkCreationLocked"},
			"childHandle":         {"type loaderCommand", "birthSlot.startLoader", "loaderCommand.discardCommand"},
			"sourceOwner":         {"type senderWiring", "reportInbox.attachSender", "senderWiring.holdsClaim"},
			"stageOwner":          {"type receiverWiring", "rootDelivery.attachReceiver", "receiverWiring.holdsClaim"},
			"sendingLink":         {"type senderWiring", "reportInbox.attachSender", "senderWiring.holdsClaim"},
			"CheckExportClaim":    {"type exportCustody", "senderWiring.holdsClaim", "claimedExportCustody.CheckExportClaim"},
			"CheckImportClaim":    {"type importCustody", "receiverWiring.holdsClaim", "claimedImportCustody.CheckImportClaim"},
			"CheckSenderStart":    {"senderWiring.beforeCreation"},
			"CheckReceiverStart":  {"receiverWiring.beforeCreation"},
			"CheckSenderLoan":     {"sendingWorker.beforeSubmission"},
			"CheckReceiverLoan":   {"receivingWorker.beforeSubmission"},
			"holdsClaim":          {"type pendingLoader", "type boundLoader", "senderWiring.holdsClaim", "receiverWiring.holdsClaim", "sendingWorker.holdsClaim", "receivingWorker.holdsClaim", "birthSlot.startLoader", "startedLoader.lendRoot", "pairedReader.readerCurrent"},
			"beforeCreation":      {"type pendingLoader", "senderWiring.beforeCreation", "receiverWiring.beforeCreation", "birthSlot.startLoader"},
			"beforeSubmission":    {"type boundLoader", "sendingWorker.beforeSubmission", "receivingWorker.beforeSubmission", "startedLoader.lendRoot"},
			"confirmScope":        {"loaderCommand.confirmScope", "senderWiring.beforeCreation", "receiverWiring.beforeCreation", "sendingWorker.beforeSubmission", "receivingWorker.beforeSubmission"},
			"spendCreation":       {"birthSlot.spendCreation", "birthSlot.startLoader"},
			"liveDeadline":        {"liveDeadline", "claimedExportCustody.CheckExportClaim", "claimedImportCustody.CheckImportClaim", "birthSlot.startLoader", "startedLoader.lendRoot", "birthSlot.afterChild", "deliveredStage.inReaderWindow", "ReaderClaim.Recheck", "birthSlot.waitVacant", "localReader.readerLive", "birthSlot.reserveRecheck", "ReaderClaim.readerActive", "ReaderClaim.CheckLocalMatch"},
			"startedLoader{}":     {"birthSlot.startLoader"},
			"startedPlan":         {"type startedLoader", "birthSlot.startLoader", "startedLoader.lendRoot"},
			"exactChild":          {"type startedLoader", "birthSlot.startLoader", "startedLoader.lendRoot"},
			"startLoader":         {"birthSlot.startLoader", "birthSlot.runExport", "birthSlot.runImport"},
			"lendRoot":            {"startedLoader.lendRoot", "birthSlot.runExport", "birthSlot.runImport"},
			"runExport":           {"birthSlot.runExport", "LaunchClaim.SendExport"},
			"runImport":           {"birthSlot.runImport", "LaunchClaim.ReceiveImport"},
			"publicationDeadline": {"loaderCommand.publicationDeadline", "birthSlot.runExport"},
			"ExportContext":       {"birthSlot.runExport"},
			"ImportContext":       {"birthSlot.runImport"},
			"afterChild":          {"birthSlot.afterChild", "birthSlot.runExport", "birthSlot.runImport"},
			"vacantBirthLocked":   {"birthLease.vacantBirthLocked", "birthSlot.vacantBirth", "birthSlot.reserveCommand", "birthSlot.reserveReader", "birthLease.checkCreationLocked", "birthSlot.reserveRecheck", "localReader.readerCreationLocked"},
			"pinOriginal":         {"loanState.pinOriginal", "rootDelivery.pinnedXFS", "rootDelivery.submitLoan", "birthSlot.inspectDelivery", "pinnedSource.checkSourceLoan", "comparedImport.checkComparedStage", "birthSlot.recheckMember"},
			"pinnedXFS":           {"rootDelivery.pinnedXFS", "birthSlot.prepareCommand", "birthSlot.startLoader", "startedLoader.lendRoot", "birthSlot.runReader"},
			"loaderInstall{}":     {"domainRelease.installFor"},
			"loaderCommand{}":     {"birthSlot.reserveCommand"},
			"releaseDir":          {"type loaderInstall", "loaderInstall.installedFor", "birthSlot.prepareCommand", "loaderInstall.inheritBundle", "domainRelease.installFor", "readerCommand.configureReader"},
			"staticRelease":       {"type loaderInstall", "loaderInstall.installedFor", "birthSlot.prepareCommand", "domainRelease.installFor", "readerCommand.configureReader"},
			"qualifiedImage":      {"type loaderInstall", "loaderInstall.installedFor", "birthSlot.prepareCommand", "domainRelease.installFor"},
			"serviceUID":          {"type loaderInstall", "loaderInstall.installedFor", "birthSlot.prepareCommand", "domainRelease.installFor", "readerCommand.configureReader"},
			"serviceGID":          {"type loaderInstall", "loaderInstall.installedFor", "birthSlot.prepareCommand", "domainRelease.installFor", "readerCommand.configureReader"},
			"issuedCommand":       {"type birthLease", "birthSlot.reserveCommand", "birthSlot.spendCreation", "birthSlot.reserveReader", "loaderCommand.liveAttemptLocked", "launchBinding.completedLocked", "birthLease.checkCreationLocked", "birthSlot.reserveRecheck", "readerAttempt.ownsReaderLocked"},
			"commandBirth":        {"type loaderCommand", "birthSlot.reserveCommand", "birthSlot.spendCreation", "startedLoader.lendRoot", "birthSlot.reserveReader", "birthSlot.afterChild", "LaunchClaim.CheckAttempt", "loaderCommand.liveAttemptLocked", "LaunchClaim.CheckSendingAttempt", "LaunchClaim.checkCustodyAttempt", "launchBinding.completedLocked", "birthLease.checkCreationLocked"},
			"commandStamp":        {"type loaderCommand", "birthSlot.reserveCommand", "birthSlot.prepareCommand", "birthSlot.afterChild", "startedLoader.lendRoot", "birthSlot.reserveReader", "birthSlot.inspectDelivery", "LaunchClaim.CheckAttempt", "loaderCommand.liveAttemptLocked", "launchBinding.completedLocked", "birthLease.checkCreationLocked"},
			"privateCommand":      {"type loaderCommand", "birthSlot.prepareCommand", "loaderCommand.closeInheritance", "birthSlot.runImport", "birthSlot.startLoader", "senderWiring.holdsClaim", "receiverWiring.holdsClaim", "senderWiring.beforeCreation", "receiverWiring.beforeCreation", "sendingWorker.beforeSubmission", "receivingWorker.beforeSubmission", "deliveredStage.sealVerification", "deliveredStage.inReaderWindow", "birthSlot.reserveReader", "loaderCommand.publicationDeadline", "LaunchClaim.returnDomain", "LaunchClaim.importDomain", "birthLease.checkCreationLocked"},
			"parentPIDFD":         {"type loaderCommand", "birthSlot.reserveCommand", "birthSlot.prepareCommand", "birthSlot.startLoader", "birthLease.checkCreationLocked"},
			"commandLoan":         {"type loaderCommand", "birthSlot.prepareCommand", "loaderCommand.discardCommand", "birthSlot.runImport", "birthSlot.startLoader", "loaderCommand.confirmScope", "senderWiring.holdsClaim", "receiverWiring.holdsClaim", "startedLoader.lendRoot", "deliveredStage.sealVerification", "deliveredStage.inReaderWindow", "StageRoot.PhaseAt", "SourceRoot.CheckSource", "LaunchClaim.CheckExportReturn", "comparedImport.checkComparedStage"},
			"commandInbox":        {"type loaderCommand", "birthSlot.prepareCommand", "loaderCommand.discardCommand", "birthSlot.runExport", "senderWiring.holdsClaim"},
			"installedFor":        {"loaderInstall.installedFor", "birthSlot.prepareCommand", "birthSlot.prepareReader", "domainRelease.installFor"},
			"inheritBundle":       {"loaderInstall.inheritBundle", "birthSlot.prepareCommand"},
			"reserveCommand":      {"birthSlot.reserveCommand", "birthSlot.prepareCommand"},
			"prepareCommand":      {"birthSlot.prepareCommand", "birthSlot.runExport", "birthSlot.runImport"},
			"closeInheritance":    {"loaderCommand.closeInheritance", "loaderCommand.discardCommand", "birthSlot.startLoader"},
			"discardCommand":      {"loaderCommand.discardCommand", "birthSlot.prepareCommand", "birthSlot.runExport", "birthSlot.runImport"},
			"Wait":                {"birthSlot.runReader"},
			"WaitDelay":           {},
			"Args":                {},
			"Env":                 {"birthSlot.prepareCommand", "readerCommand.configureReader"},
			"Dir":                 {"birthSlot.prepareCommand", "readerCommand.configureReader"},
			"UseCgroupFD":         {"birthSlot.prepareCommand", "birthLease.checkSpawnLocked", "readerCommand.configureReader"},
			"PidFD":               {"birthSlot.prepareCommand", "birthLease.checkSpawnLocked", "readerCommand.configureReader"},
			"CgroupFD":            {"birthSlot.prepareCommand", "birthLease.checkSpawnLocked", "readerCommand.configureReader"},
			"Cloneflags":          {"birthSlot.prepareCommand", "readerCommand.configureReader"},
			"Pdeathsig":           {"birthSlot.prepareCommand", "readerCommand.configureReader"},
			"AmbientCaps":         {"birthSlot.prepareCommand", "readerCommand.configureReader"},
			"Credential":          {"birthSlot.prepareCommand", "readerCommand.configureReader"},
			"SysProcAttr":         {"birthSlot.prepareCommand", "birthLease.checkSpawnLocked", "readerCommand.configureReader"},
			"senderWiring{}":      {"reportInbox.attachSender"},
			"receiverWiring{}":    {"rootDelivery.attachReceiver"},
			"sendingWorker{}":     {"senderWiring.bindOutput"},
			"receivingWorker{}":   {"receiverWiring.bindInput"},
			"deliveredStage{}":    {"receivingWorker.acceptReport"},
			"loanEndpoint":        {"type loanState", "treeAnchor.prepareLoan", "loanState.reserveRelay"},
			"relayReserved":       {"type loanState", "loanState.reserveRelay", "loanState.hasRelay"},
			"reportOutlet":        {"type reportState", "rootDelivery.prepareReport", "loanState.reserveRelay"},
			"outputPipes":         {"type senderWiring", "reportInbox.attachSender", "senderWiring.discardSender", "senderWiring.bindOutput", "senderWiring.beforeCreation"},
			"inputPipes":          {"type receiverWiring", "rootDelivery.attachReceiver", "receiverWiring.discardReceiver", "receiverWiring.bindInput", "receiverWiring.beforeCreation"},
			"localInbox":          {"type senderWiring", "reportInbox.attachSender", "sendingWorker.publishReport", "senderWiring.holdsClaim"},
			"receivingLink":       {"type receiverWiring", "rootDelivery.attachReceiver", "receivingWorker.acceptReport", "receiverWiring.holdsClaim", "deliveredStage.sealVerification", "deliveredStage.inReaderWindow"},
			"receivingLoader":     {"type receiverWiring", "rootDelivery.attachReceiver", "receivingWorker.acceptReport", "receiverWiring.holdsClaim", "deliveredStage.sealVerification", "deliveredStage.inReaderWindow"},
			"receivingLoan":       {"type receiverWiring", "rootDelivery.attachReceiver", "receivingWorker.acceptReport", "receiverWiring.holdsClaim", "deliveredStage.sealVerification", "deliveredStage.inReaderWindow"},
			"senderSetup":         {"type sendingWorker", "senderWiring.bindOutput", "sendingWorker.publishReport", "sendingWorker.holdsClaim"},
			"receiverSetup":       {"type receivingWorker", "receiverWiring.bindInput", "receivingWorker.acceptReport", "receivingWorker.holdsClaim"},
			"boundOutput":         {"type sendingWorker", "senderWiring.bindOutput", "sendingWorker.publishReport", "sendingWorker.beforeSubmission"},
			"boundInput":          {"type receivingWorker", "receiverWiring.bindInput", "receivingWorker.acceptReport", "receivingWorker.beforeSubmission"},
			"destinationRun":      {"type deliveredStage", "receivingWorker.acceptReport", "deliveredStage.sealVerification", "deliveredStage.inReaderWindow", "pairedReader.readerCurrent"},
			"authenticatedReport": {"type deliveredStage", "receivingWorker.acceptReport", "deliveredStage.sealVerification", "deliveredStage.inReaderWindow", "birthSlot.runImport"},
			"ExtraFiles":          {"birthSlot.prepareCommand", "loaderCommand.closeInheritance", "readerCommand.closeReaderFiles", "loanState.reserveRelay", "readerCommand.configureReader"},
			"DiscardSender":       {"senderWiring.discardSender"},
			"DiscardReceiver":     {"receiverWiring.discardReceiver"},
			"AbandonPublication":  {"sendingWorker.publishReport"},
			"ConfirmExport":       {"reportInbox.attachSender", "birthSlot.runExport", "LaunchClaim.SendExport"},
			"ConfirmImport":       {"rootDelivery.attachReceiver", "birthSlot.runImport", "LaunchClaim.ReceiveImport"},
			"attachSender":        {"reportInbox.attachSender", "birthSlot.runExport"},
			"attachReceiver":      {"rootDelivery.attachReceiver", "birthSlot.runImport"},
			"publishReport":       {"sendingWorker.publishReport", "birthSlot.runExport"},
			"acceptReport":        {"receivingWorker.acceptReport", "birthSlot.runImport"},
			"bindOutput":          {"senderWiring.bindOutput", "birthSlot.runExport"},
			"bindInput":           {"receiverWiring.bindInput", "birthSlot.runImport"},
			"discardSender":       {"senderWiring.discardSender", "birthSlot.runExport"},
			"discardReceiver":     {"receiverWiring.discardReceiver", "birthSlot.runImport"},
			"PrepareSender":       {"reportInbox.attachSender"},
			"PrepareReceiver":     {"rootDelivery.attachReceiver"},
			"BindSender":          {"senderWiring.bindOutput"},
			"BindReceiver":        {"receiverWiring.bindInput"},
			"JoinSender":          {"sendingWorker.publishReport"},
			"JoinReceiver":        {"receivingWorker.acceptReport"},
			"PublishDescription":  {"sendingWorker.publishReport"},
			"ReadDelivery":        {"receivingWorker.acceptReport", "deliveredStage.sealVerification"},
			"birthSlot{}":         {"Exclusive.withBirth"},
			"birthLease{}":        {"Exclusive.withBirth"},
			"loaderProcess{}":     {"birthSlot.startLoader", "birthSlot.runReader"},
			"bornUnder":           {"type loaderProcess", "birthSlot.occupiedBirth", "birthSlot.startLoader", "birthSlot.runReader"},
			"birth":               {"type borrow", "lease.checkLocked", "borrow.finish", "Exclusive.withBirth", "birthLease.currentBirthLocked", "launchBinding.completedLocked", "loaderCommand.liveAttemptLocked"},
			"retiring":            {"type borrow", "borrow.finish", "lease.boundLocked", "loaderCommand.liveAttemptLocked"},
			"birthOwner":          {"type birthLease", "Exclusive.withBirth", "birthLease.finishBirth", "birthLease.currentBirthLocked", "birthSlot.vacantBirth", "birthSlot.occupiedBirth", "birthSlot.reserveCommand", "birthLease.vacantBirthLocked", "birthSlot.spendCreation", "birthSlot.reserveReader", "LaunchClaim.CheckAttempt", "loaderCommand.liveAttemptLocked", "LaunchClaim.CheckSendingAttempt", "LaunchClaim.checkCustodyAttempt", "launchBinding.completedLocked", "birthSlot.startLoader", "birthLease.checkSpawnLocked", "birthSlot.reserveRecheck", "birthSlot.runReader", "readerAttempt.ownsReaderLocked"},
			"retainedBirth":       {"type birthSlot", "Exclusive.withBirth", "birthSlot.vacantBirth", "birthSlot.occupiedBirth", "birthSlot.reserveCommand", "birthSlot.spendCreation", "birthSlot.startLoader", "startedLoader.lendRoot", "birthSlot.reserveReader", "birthSlot.afterChild", "birthSlot.runImport", "birthSlot.reserveRecheck", "birthSlot.runReader"},
			"birthPeer":           {"type birthLease", "Exclusive.withBirth", "birthLease.currentBirthLocked", "birthSlot.reserveCommand", "LaunchClaim.CheckAttempt", "launchBinding.completedLocked", "birthSlot.reserveRecheck"},
			"birthDevice":         {"type birthLease", "Exclusive.withBirth", "birthLease.currentBirthLocked", "birthSlot.reserveCommand", "LaunchClaim.CheckAttempt", "launchBinding.completedLocked", "birthSlot.reserveRecheck"},
			"returned":            {"type birthLease", "Exclusive.withBirth", "birthLease.finishBirth", "birthLease.currentBirthLocked", "borrow.finish", "launchBinding.completedLocked", "loaderCommand.liveAttemptLocked"},
			"withBirth":           {"Exclusive.withBirth", "LaunchClaim.SendExport", "LaunchClaim.ReceiveImport", "ReaderClaim.Recheck"},
			"finishBirth":         {"Exclusive.withBirth", "birthLease.finishBirth"},
			"boundLocked":         {"lease.boundLocked", "lease.checkLocked", "birthLease.currentBirthLocked", "launchBinding.completedLocked"},
			"currentBirthLocked":  {"birthLease.currentBirthLocked", "birthLease.vacantBirthLocked", "birthSlot.occupiedBirth", "birthSlot.spendCreation", "LaunchClaim.CheckAttempt", "ReaderClaim.readerActive"},
			"leafDomain":          {"leafDomain", "birthLease.currentBirthLocked", "launchBinding.completedLocked", "lease.checkLocked"},
			"vacantBirth":         {"birthSlot.vacantBirth", "birthSlot.prepareCommand", "birthSlot.inspectDelivery", "birthSlot.recheckMember", "birthSlot.waitVacant"},
			"occupiedBirth":       {"birthSlot.occupiedBirth", "startedLoader.lendRoot", "birthSlot.runReader"},
			"loaderPID":           {"type loaderProcess", "birthSlot.occupiedBirth", "loaderProcess.liveLoader", "birthSlot.startLoader", "birthSlot.runReader"},
			"loaderPIDFD":         {"type loaderProcess", "birthSlot.occupiedBirth", "loaderProcess.liveLoader", "birthSlot.startLoader", "birthSlot.runReader"},
			"liveLoader":          {"birthSlot.occupiedBirth", "loaderProcess.liveLoader"},
			"processNumber":       {"processNumber", "loaderProcess.liveLoader"},
			"Waitid":              {"loaderProcess.liveLoader"},
			"loaderRelease{}":     {"domainRelease.installFor"},
			"pinnedLoader{}":      {"loaderRelease.copyLoader"},
			"loaderSHA256":        {"type loaderRelease", "loaderRelease.pinLoader", "loaderRelease.matchesLoader", "loaderInstall.installedFor", "domainRelease.installFor"},
			"executableFile":      {"type pinnedLoader", "loaderRelease.copyLoader", "pinnedLoader.closeLoader", "birthSlot.prepareCommand", "readerCommand.configureReader"},
			"pinLoader":           {"loaderRelease.pinLoader", "birthSlot.prepareCommand", "readerCommand.configureReader"},
			"copyLoader":          {"loaderRelease.pinLoader", "loaderRelease.copyLoader"},
			"closeLoader":         {"pinnedLoader.closeLoader"},
			"loaderMemory":        {"loaderMemory", "loaderRelease.copyLoader"},
			"loaderEntry":         {"loaderEntry", "loaderRelease.pinLoader"},
			"matchesLoader":       {"loaderRelease.matchesLoader", "loaderRelease.copyLoader"},
			"MFD_EXEC":            {"loaderMemory"},
			"F_SEAL_EXEC":         {"loaderMemory"},
			"loaderByteSeals":     {"declaration loaderByteSeals", "loaderRelease.copyLoader", "inheritedReader"},
			"RunRsyncLoader":      {"RunRsyncLoader"},
			"inheritedLoader":     {"RunRsyncLoader", "inheritedLoader"},
			"loaderSocket":        {"inheritedLoader", "loaderSocket", "inheritedReader"},
			"onlyLoaderSlots":     {"inheritedLoader", "onlyLoaderSlots", "inheritedReader"},

			"inspectedVolume{}": {"loaderSpace.inspectVolume"},
			"forMount":          {"type inspectedVolume", "loaderSpace.inspectVolume", "loaderSpace.mountVolume"},
			"inspectionResult":  {"type isolatedThread", "loaderSpace.inspectVolume", "loaderSpace.mountVolume"},
			"inspectVolume":     {"loaderSpace.inspectVolume", "RunRsyncLoader"},
			"onlyMarker":        {"loaderSpace.inspectVolume", "treeAnchor.onlyMarker", "treeAnchor.emptyStagePinned"},
			"GetsockoptInt":     {"stoppedObservation.sendReport", "loaderSocket", "treeAnchor.prepareLoan"},

			"submittedRoot{}":  {"rootDelivery.submitLoan"},
			"submittedLoan":    {"type submittedRoot", "rootDelivery.submitLoan", "reportInbox.collectReport", "sendingWorker.publishReport", "receivingWorker.acceptReport", "birthSlot.runReader"},
			"reportInbox{}":    {"rootDelivery.prepareReport"},
			"reportState{}":    {"rootDelivery.prepareReport"},
			"reportReserved":   {"type loanState", "rootDelivery.prepareReport", "LaunchClaim.CheckExportReturn"},
			"reportCommand":    {"type reportState", "rootDelivery.prepareReport", "reportInbox.collectReport", "reportInbox.attachSender", "sendingWorker.publishReport", "senderWiring.holdsClaim", "loanState.reserveRelay"},
			"reportSocket":     {"type reportState", "rootDelivery.prepareReport", "reportState.receiveReport", "reportInbox.abandonReport", "reportInbox.collectReport"},
			"reportSpent":      {"type reportState", "reportInbox.abandonReport", "reportInbox.collectReport", "reportInbox.attachSender", "senderWiring.holdsClaim", "loanState.reserveRelay"},
			"reportLoan":       {"type reportState", "rootDelivery.prepareReport", "reportInbox.collectReport", "reportState.receiveReport", "reportInbox.attachSender", "sendingWorker.publishReport", "senderWiring.holdsClaim", "loanState.reserveRelay"},
			"pendingReport":    {"type reportInbox", "rootDelivery.prepareReport", "reportInbox.abandonReport", "reportInbox.collectReport", "reportInbox.attachSender", "sendingWorker.publishReport", "senderWiring.holdsClaim"},
			"prepareReport":    {"rootDelivery.prepareReport", "birthSlot.prepareCommand"},
			"abandonReport":    {"reportInbox.abandonReport", "loaderCommand.discardCommand"},
			"collectReport":    {"reportInbox.collectReport", "sendingWorker.publishReport"},
			"Poll":             {"reportEnded", "loaderProcess.liveLoader"},
			"reportEnded":      {"reportState.receiveReport", "reportEnded"},
			"receiveReport":    {"reportState.receiveReport", "reportInbox.collectReport"},
			"sealReport":       {"stoppedObservation.sealReport", "stoppedObservation.sendReport"},
			"sendReport":       {"stoppedObservation.sendReport", "loaderSpace.inspectVolume"},
			"readSealedReport": {"readSealedReport", "reportInbox.collectReport"},
			"MemfdCreate":      {"freezeDescription", "loaderMemory"},
			"F_ADD_SEALS":      {"freezeDescription", "loaderRelease.copyLoader"},
			"F_GET_SEALS":      {"loaderRelease.copyLoader", "inheritedReader", "readFrozenBytes"},
			"Fchmod":           {"freezeDescription", "loaderMemory", "loaderRelease.copyLoader", "runtimeDraft.runtimeFile"},
			"ProcessState":     {"rootDelivery.prepareReport", "reportInbox.collectReport", "birthSlot.reserveReader", "loanState.reserveRelay", "birthLease.checkSpawnLocked"},
			"Process":          {"rootDelivery.prepareReport", "reportInbox.collectReport", "birthSlot.startLoader", "loanState.reserveRelay", "birthLease.checkSpawnLocked", "birthSlot.runReader"},

			"privateRuntime{}":        {"loaderSpace.buildRuntime"},
			"runtimeTarget{}":         {"RunRsyncLoader", "domainRelease.installFor"},
			"runtimeDraft{}":          {"loaderSpace.runtimeMount"},
			"imageOwner":              {"type privateRuntime", "loaderSpace.buildRuntime", "privateRuntime.belongsTo"},
			"imageRole":               {"type privateRuntime", "type runtimeTarget", "runtimeTarget.runtimeHash", "loaderSpace.buildRuntime", "privateRuntime.belongsTo", "RunRsyncLoader", "loaderInstall.installedFor", "domainRelease.installFor"},
			"imageRoot":               {"type privateRuntime", "loaderSpace.buildRuntime", "privateRuntime.belongsTo", "loaderSpace.mountVolume", "RunRsyncLoader"},
			"imageDigest":             {"type runtimeTarget", "runtimeTarget.runtimeHash", "loaderSpace.buildRuntime", "RunRsyncLoader", "loaderInstall.installedFor", "birthSlot.prepareCommand", "domainRelease.installFor"},
			"imageSpent":              {"type isolatedThread", "loaderSpace.buildRuntime", "loaderSpace.runtimeMount", "privateRuntime.belongsTo"},
			"draftMount":              {"type runtimeDraft", "loaderSpace.runtimeMount", "loaderSpace.buildRuntime", "runtimeDraft.freezeRuntime", "runtimeDraft.populateRuntime", "runtimeDraft.runtimeFile"},
			"belongsTo":               {"privateRuntime.belongsTo", "loaderSpace.acceptVolume", "loaderSpace.mountVolume", "loaderSpace.inspectVolume"},
			"runtimeHash":             {"runtimeTarget.runtimeHash", "loaderSpace.buildRuntime"},
			"buildRuntime":            {"loaderSpace.buildRuntime", "RunRsyncLoader"},
			"runtimeMount":            {"loaderSpace.runtimeMount", "loaderSpace.buildRuntime"},
			"populateRuntime":         {"runtimeDraft.populateRuntime", "loaderSpace.buildRuntime"},
			"Fchmodat":                {"runtimeDraft.populateRuntime"},
			"runtimeRestricted":       {"runtimeRestricted", "runtimeDraft.freezeRuntime", "loaderSpace.mountVolume"},
			"runtimeCharge":           {"runtimeCharge", "runtimeDraft.populateRuntime"},
			"freezeRuntime":           {"runtimeDraft.freezeRuntime", "loaderSpace.buildRuntime"},
			"runtimeFile":             {"runtimeDraft.runtimeFile", "runtimeDraft.populateRuntime", "runtimeDraft.copyAsset"},
			"runtimePath":             {"runtimePath", "runtimeDraft.populateRuntime"},
			"copyAsset":               {"runtimeDraft.copyAsset", "runtimeDraft.populateRuntime"},
			"Fsopen":                  {"loaderSpace.runtimeMount"},
			"Fsmount":                 {"loaderSpace.runtimeMount"},
			"FsconfigSetString":       {"loaderSpace.runtimeMount"},
			"FsconfigCreate":          {"loaderSpace.runtimeMount"},
			"Mkdirat":                 {"runtimeDraft.populateRuntime"},
			"Fchownat":                {"runtimeDraft.populateRuntime"},
			"Fchown":                  {"runtimeDraft.runtimeFile"},
			"execSpent":               {"type isolatedThread", "filteredView.execRsync"},
			"execRsync":               {"filteredView.execRsync", "RunRsyncLoader"},
			"rsyncArguments":          {"treeSide.rsyncArguments", "filteredView.execRsync"},
			"ForkExec":                {},
			"SYS_EXECVE":              {"workerProgram"},
			"SYS_EXECVEAT":            {},
			"filteredView{}":          {"sealedView.restrictSyscalls"},
			"filteredStreams":         {"type filteredView", "sealedView.restrictSyscalls", "filteredView.filteredOnThread", "filteredView.execRsync"},
			"filterSpent":             {"type isolatedThread", "sealedView.restrictSyscalls"},
			"filterInstalled":         {"type isolatedThread", "sealedView.restrictSyscalls", "filteredView.filteredOnThread"},
			"workerProgram":           {"workerProgram", "sealedView.restrictSyscalls"},
			"restrictSyscalls":        {"sealedView.restrictSyscalls", "RunRsyncLoader"},
			"filteredOnThread":        {"sealedView.restrictSyscalls", "filteredView.filteredOnThread", "filteredView.execRsync"},
			"SockFprog":               {"sealedView.restrictSyscalls"},
			"SockFilter":              {"workerProgram"},
			"SYS_SECCOMP":             {"sealedView.restrictSyscalls"},
			"SECCOMP_SET_MODE_FILTER": {"sealedView.restrictSyscalls"},
			"SECCOMP_RET_ALLOW":       {"workerProgram"},
			"SECCOMP_RET_ERRNO":       {"workerProgram"},
			"sealedView{}":            {"reducedView.sealStreams"},
			"pipeIdentity{}":          {"reducedView.sealStreams", "sealedView.sealedStreams", "pipeSlot", "inheritedLoader", "inheritedReader"},
			"sealedInput":             {"type sealedView", "reducedView.sealStreams", "sealedView.sealedStreams"},
			"sealedOutput":            {"type sealedView", "reducedView.sealStreams", "sealedView.sealedStreams"},
			"sealedThread":            {"type sealedView", "reducedView.sealStreams", "sealedView.sealedStreams", "sealedView.restrictSyscalls", "filteredView.filteredOnThread", "filteredView.execRsync"},
			"pipeDevice":              {"type pipeIdentity", "pipeSlot"},
			"pipeInode":               {"type pipeIdentity", "pipeSlot"},
			"sealSpent":               {"type isolatedThread", "reducedView.sealStreams", "sealedView.sealedStreams"},
			"sealStreams":             {"reducedView.sealStreams", "RunRsyncLoader"},
			"sealedStreams":           {"sealedView.sealedStreams", "reducedView.sealStreams", "sealedView.restrictSyscalls", "filteredView.filteredOnThread"},
			"pipeSlot":                {"pipeSlot", "reducedView.sealStreams", "sealedView.sealedStreams", "inheritedLoader", "inheritedReader"},
			"nullSlot":                {"nullSlot", "reducedView.sealStreams", "sealedView.sealedStreams", "inheritedLoader", "inheritedReader"},
			"streamMode":              {"streamMode", "pipeSlot", "nullDevice"},
			"vacantSlot":              {"vacantSlot", "reducedView.sealStreams", "sealedView.sealedStreams"},
			"CloseRange":              {"reducedView.sealStreams"},
			"Dup3":                    {"reducedView.sealStreams"},
			"Dup2":                    {},
			"Dup":                     {},
			"SetNonblock":             {"newResultPipe", "writeReaderPacket"},
			"ambientIncludes":         {"ambientIncludes", "mountedView.reducePrivileges", "isolatedThread.readReducedRights", "inheritedReader"},
			"reducedView{}":           {"mountedView.reducePrivileges"},
			"reducedThread":           {"type reducedView", "mountedView.reducePrivileges", "reducedView.sealStreams"},
			"SyscallNoError":          {},
			"RawSyscallNoError":       {},
			"rightsReduced":           {"type isolatedThread", "mountedView.reducePrivileges", "isolatedThread.restrictedRights"},
			"readReducedRights":       {"mountedView.reducePrivileges", "isolatedThread.readReducedRights", "isolatedThread.restrictedRights"},
			"reductionSpent":          {"type isolatedThread", "mountedView.reducePrivileges", "isolatedThread.readReducedRights"},
			"reducePrivileges":        {"mountedView.reducePrivileges", "RunRsyncLoader"},
			"restrictedRights":        {"isolatedThread.restrictedRights", "reducedView.sealStreams", "sealedView.sealedStreams"},
			"callingRights":           {"callingRights", "mountedView.reducePrivileges", "isolatedThread.readReducedRights", "loaderSpace.buildRuntime", "inheritedLoader", "inheritedReader"},
			"serviceCredential":       {"serviceCredential", "mountedView.reducePrivileges", "isolatedThread.readReducedRights", "loaderSpace.buildRuntime", "inheritedLoader", "inheritedReader"},
			"bootstrapFor":            {"capabilitySets.bootstrapFor", "mountedView.reducePrivileges", "loaderSpace.buildRuntime", "inheritedLoader"},
			"stillMounted":            {"isolatedThread.stillMounted", "mountedView.reducePrivileges", "isolatedThread.readReducedRights"},
			"dataRights":              {"capabilitySets.bootstrapFor", "treeSide.dataRights", "mountedView.reducePrivileges", "isolatedThread.readReducedRights", "runtimeTarget.runtimeHash", "loaderInstall.installedFor"},
			"Readlink":                {"enterLoaderSpace"},
			"Prctl":                   {"mountedView.reducePrivileges", "openReaderStage"},
			"PrctlRetInt":             {"isolatedThread.readReducedRights", "ambientIncludes", "filteredView.filteredOnThread", "openReaderStage"},
			"Capset":                  {"mountedView.reducePrivileges"},
			"Capget":                  {"callingRights"},
			"Setuid":                  {},
			"Setgid":                  {},
			"Setgroups":               {},
			"Setreuid":                {},
			"Setregid":                {},
			"Seteuid":                 {},
			"Setegid":                 {},
			"AllThreadsSyscall":       {},
			"AllThreadsSyscall6":      {},
			"SetfsuidRetUid":          {"matchingFilesystemIDs"},
			"SetfsgidRetGid":          {"matchingFilesystemIDs"},
			"matchingFilesystemIDs":   {"matchingFilesystemIDs", "mountedView.reducePrivileges"},
			"viewMounted":             {"type isolatedThread", "loaderSpace.mountVolume", "isolatedThread.stillMounted"},
			"Setresuid":               {},
			"Setresgid":               {},
			"Setfsuid":                {},
			"Setfsgid":                {},
			"Syscall":                 {},
			"Syscall6":                {},
			"RawSyscall":              {"sealedView.restrictSyscalls"},
			"RawSyscall6":             {},
			"loaderEntered":           {"declaration loaderEntered", "enterLoaderSpace"},
			"loaderNSDevice":          {"type isolatedThread", "enterLoaderSpace", "loaderSpace.onLoaderThread", "loaderSpace.unshareMounts", "privateMounts.attachClone"},
			"loaderSpace{}":           {"enterLoaderSpace"},
			"isolatedThread{}":        {"enterLoaderSpace"},
			"loaderVolume{}":          {"loaderSpace.acceptVolume"},
			"acceptedRoot{}":          {"loaderSpace.acceptVolume"},
			"mountedView{}":           {"loaderSpace.mountVolume"},
			"privateMounts{}":         {"loaderSpace.unshareMounts"},
			"loaderThread":            {"type loaderSpace", "enterLoaderSpace", "loaderSpace.onLoaderThread", "loaderSpace.acceptVolume", "loaderSpace.mountVolume", "loaderSpace.unshareMounts", "loaderSpace.buildRuntime", "loaderSpace.runtimeMount", "privateRuntime.belongsTo", "loaderSpace.inspectVolume"},
			"loaderTID":               {"type isolatedThread", "enterLoaderSpace", "loaderSpace.onLoaderThread", "privateMounts.attachClone", "isolatedThread.stillMounted"},
			"loaderMount":             {"type isolatedThread", "enterLoaderSpace", "loaderSpace.onLoaderThread", "loaderSpace.unshareMounts", "privateMounts.attachClone"},
			"receivedRoot":            {"type isolatedThread", "loaderSpace.acceptVolume", "loaderSpace.mountVolume", "isolatedThread.stillMounted", "mountedView.reducePrivileges", "isolatedThread.readReducedRights", "reducedView.sealStreams", "sealedView.sealedStreams", "sealedView.restrictSyscalls", "filteredView.execRsync", "loaderSpace.inspectVolume"},
			"volumeSpent":             {"type isolatedThread", "loaderSpace.acceptVolume", "loaderSpace.buildRuntime", "loaderSpace.inspectVolume"},
			"viewSpent":               {"type isolatedThread", "loaderSpace.acceptVolume", "loaderSpace.mountVolume", "loaderSpace.unshareMounts", "privateMounts.attachClone", "isolatedThread.stillMounted", "loaderSpace.buildRuntime", "loaderSpace.inspectVolume"},
			"loaderAnchor":            {"type acceptedRoot", "loaderSpace.acceptVolume", "loaderSpace.mountVolume", "privateMounts.hidePrivate", "loaderSpace.inspectVolume", "RunRsyncLoader"},
			"loaderTransfer":          {"type acceptedRoot", "loaderSpace.acceptVolume", "loaderSpace.mountVolume", "isolatedThread.stillMounted", "loaderSpace.inspectVolume"},
			"loaderCommitment":        {"type acceptedRoot", "loaderSpace.acceptVolume", "loaderSpace.mountVolume", "privateMounts.hidePrivate", "mountedView.reducePrivileges", "isolatedThread.readReducedRights", "reducedView.sealStreams", "sealedView.sealedStreams", "sealedView.restrictSyscalls", "filteredView.execRsync", "loaderSpace.inspectVolume"},
			"acceptedRoot":            {"type acceptedRoot", "type loaderVolume", "type isolatedThread", "loaderSpace.acceptVolume", "loaderSpace.mountVolume", "loaderSpace.inspectVolume"},
			"viewThread":              {"type mountedView", "loaderSpace.mountVolume", "mountedView.reducePrivileges"},
			"mountThread":             {"type privateMounts", "loaderSpace.unshareMounts", "privateMounts.attachClone"},
			"privateMount":            {"type privateMounts", "loaderSpace.unshareMounts", "privateMounts.attachClone"},
			"enterLoaderSpace":        {"enterLoaderSpace", "RunRsyncLoader", "openReaderStage"},
			"acceptVolume":            {"loaderSpace.acceptVolume", "RunRsyncLoader"},
			"mountVolume":             {"loaderSpace.mountVolume", "RunRsyncLoader"},
			"onLoaderThread":          {"loaderSpace.onLoaderThread", "loaderSpace.acceptVolume", "loaderSpace.unshareMounts", "loaderSpace.mountVolume", "loaderSpace.buildRuntime", "loaderSpace.runtimeMount", "loaderSpace.inspectVolume", "RunStageReader", "openReaderStage", "RunRecoveryReader"},
			"unshareMounts":           {"loaderSpace.unshareMounts", "loaderSpace.mountVolume"},
			"attachClone":             {"privateMounts.attachClone", "privateMounts.attachMask", "loaderSpace.mountVolume"},
			"attachMask":              {"privateMounts.attachMask", "privateMounts.hidePrivate"},
			"hidePrivate":             {"privateMounts.hidePrivate", "loaderSpace.mountVolume"},
			"cloneRestricted":         {"cloneRestricted", "privateMounts.attachMask", "loaderSpace.mountVolume"},
			"blankDirectory":          {"blankDirectory", "privateMounts.hidePrivate"},
			"duplicateMount":          {"duplicateMount", "loaderSpace.mountVolume", "runtimeDraft.populateRuntime", "loaderSpace.inspectVolume", "loaderRelease.pinLoader", "loaderInstall.inheritBundle", "rootDelivery.pinnedXFS", "loanState.populatedAnchor", "treeAnchor.emptyStagePinned"},
			"mountEntry":              {"mountEntry", "privateMounts.hidePrivate", "loaderSpace.mountVolume"},
			"LockOSThread":            {"enterLoaderSpace", "birthSlot.runExport", "birthSlot.runImport", "birthSlot.recheckMember"},
			"UnlockOSThread":          {"birthSlot.runExport", "birthSlot.runImport", "birthSlot.recheckMember"},
			"Unshare":                 {"enterLoaderSpace", "loaderSpace.unshareMounts"},
			"Mount":                   {"loaderSpace.unshareMounts"},
			"OpenTree":                {"cloneRestricted"},
			"MountSetattr":            {"cloneRestricted", "runtimeDraft.freezeRuntime"},
			"MoveMount":               {"privateMounts.attachClone"},
			"Fchdir":                  {"loaderSpace.mountVolume"},
			"PivotRoot":               {"loaderSpace.mountVolume"},
			"Unmount":                 {"loaderSpace.mountVolume"},
			"Chdir":                   {"loaderSpace.mountVolume"},
			"Setns":                   {},
			"Chroot":                  {},
			"Exec":                    {"filteredView.execRsync"},
			"Start":                   {"birthSlot.startLoader", "birthSlot.runReader"},
			"StartProcess":            {},
			"Command":                 {},
			"CommandContext":          {"birthSlot.prepareCommand", "birthSlot.prepareReader", "localReader.prepareRecheck"},
			"Run":                     {},
			"treeAnchor{}":            {"rootPacket.pinPacket", "CaptureStage", "CaptureSource", "Device.anchorRecheck"},
			"rootPacket{}":            {"treeAnchor.packetFor"},
			"rootDelivery{}":          {"treeAnchor.prepareLoan"},
			"loanState{}":             {"treeAnchor.prepareLoan"},
			"rootExpectation{}":       {"treeAnchor.prepareLoan", "RunRsyncLoader", "openReaderStage"},
			"pendingLoan":             {"type rootDelivery", "treeAnchor.prepareLoan", "rootDelivery.abandonLoan", "rootDelivery.submitLoan", "rootDelivery.prepareReport", "rootDelivery.attachReceiver", "birthSlot.prepareCommand", "rootDelivery.pinnedXFS", "loaderCommand.confirmScope", "senderWiring.holdsClaim", "receiverWiring.holdsClaim", "startedLoader.lendRoot", "deliveredStage.sealVerification", "deliveredStage.inReaderWindow", "birthSlot.prepareReader", "birthSlot.inspectDelivery", "StageRoot.PhaseAt", "SourceRoot.CheckSource", "LaunchClaim.CheckExportReturn", "comparedImport.checkComparedStage", "birthSlot.recheckMember", "birthSlot.runReader", "localReader.prepareRecheck"},
			"loanSocket":              {"type loanState", "treeAnchor.prepareLoan", "rootDelivery.abandonLoan", "rootDelivery.submitLoan"},
			"loanAnchor":              {"type loanState", "treeAnchor.prepareLoan", "loanState.pinOriginal", "loanState.populatedAnchor", "treeAnchor.matchesAttachment"},
			"loanPacket":              {"type loanState", "treeAnchor.prepareLoan", "rootDelivery.submitLoan", "reportInbox.collectReport", "reportInbox.attachSender", "rootDelivery.attachReceiver", "sendingWorker.publishReport", "receivingWorker.acceptReport", "loanState.pinOriginal", "loaderCommand.confirmScope", "senderWiring.holdsClaim", "receiverWiring.holdsClaim", "deliveredStage.sealVerification", "loanState.populatedAnchor", "deliveredStage.inReaderWindow", "birthSlot.inspectDelivery", "treeAnchor.matchesAttachment", "loanState.reserveRelay"},
			"loanExpected":            {"type loanState", "treeAnchor.prepareLoan", "rootDelivery.submitLoan", "rootDelivery.prepareReport", "reportState.receiveReport", "birthSlot.prepareCommand", "startedLoader.lendRoot", "loanState.populatedAnchor", "birthSlot.prepareReader", "birthSlot.inspectDelivery", "birthSlot.recheckMember", "birthSlot.runReader", "localReader.prepareRecheck"},
			"loanSpent":               {"type loanState", "rootDelivery.abandonLoan", "rootDelivery.submitLoan", "rootDelivery.prepareReport", "loanState.reserveRelay", "rootDelivery.pinnedXFS", "deliveredStage.sealVerification", "loanState.populatedAnchor", "StageRoot.PhaseAt", "SourceRoot.CheckSource", "LaunchClaim.CheckExportReturn", "comparedImport.checkComparedStage"},
			"loanRole":                {"type rootExpectation", "treeAnchor.prepareLoan", "rootDelivery.submitLoan", "receiveLoan", "loaderSpace.acceptVolume", "rootDelivery.prepareReport", "stoppedObservation.sendReport", "loaderSpace.inspectVolume", "loaderSpace.mountVolume", "privateMounts.hidePrivate", "mountedView.reducePrivileges", "isolatedThread.readReducedRights", "reducedView.sealStreams", "sealedView.sealedStreams", "sealedView.restrictSyscalls", "filteredView.execRsync", "RunRsyncLoader", "loanState.populatedAnchor", "openReaderStage", "resultPipe.readReaderPacket"},
			"loanDigest":              {"type rootExpectation", "treeAnchor.prepareLoan", "rootDelivery.submitLoan", "receiveLoan", "stoppedObservation.sendReport", "reportState.receiveReport", "RunRsyncLoader", "birthSlot.prepareCommand", "loanState.populatedAnchor", "openReaderStage", "resultPipe.readReaderPacket", "birthSlot.prepareReader", "localReader.prepareRecheck"},
			"prepareLoan":             {"treeAnchor.prepareLoan", "birthSlot.prepareCommand", "birthSlot.prepareReader", "localReader.prepareRecheck"},
			"pinPacket":               {"rootPacket.pinPacket", "loanState.pinOriginal", "receiveLoan", "loanState.populatedAnchor", "CaptureSource", "LaunchClaim.SendExport"},
			"submitLoan":              {"rootDelivery.submitLoan", "startedLoader.lendRoot", "birthSlot.runReader"},
			"abandonLoan":             {"rootDelivery.abandonLoan", "loaderCommand.discardCommand", "readerCommand.discardReader"},
			"validatePacket":          {"rootPacket.validatePacket", "treeAnchor.prepareLoan", "rootPacket.pinPacket"},
			"takeLoanDescriptor":      {"takeLoanDescriptor", "receiveLoan", "reportState.receiveReport"},
			"receiveLoan":             {"receiveLoan", "loaderSpace.acceptVolume", "openReaderStage"},
			"SO_SNDBUF":               {"treeAnchor.prepareLoan"},
			"SetsockoptInt":           {"treeAnchor.prepareLoan", "reportEnded"},
			"Socketpair":              {"treeAnchor.prepareLoan", "rootDelivery.prepareReport"},
			"Recvmsg":                 {"receiveLoan", "reportState.receiveReport", "reportEnded"},
			"SendmsgN":                {"rootDelivery.submitLoan", "stoppedObservation.sendReport"},
			"Sendmsg":                 {},
			"UnixRights":              {"rootDelivery.submitLoan", "stoppedObservation.sendReport"},
			"ParseUnixRights":         {"takeLoanDescriptor"},
			"FcntlInt":                {"takeLoanDescriptor", "duplicateMount", "streamMode", "vacantSlot", "freezeDescription", "loaderSocket", "loaderRelease.copyLoader", "inheritedReader", "resultPipe.readReaderPacket", "readReference", "onlyLoaderSlots", "readFrozenBytes"},
			"NewFile":                 {"treeAnchor.prepareLoan", "takeLoanDescriptor", "openGroup", "identify", "readControl", "treeAnchor.checkRoot", "blankDirectory", "loaderSpace.runtimeMount", "runtimeDraft.populateRuntime", "runtimeDraft.runtimeFile", "runtimeDraft.copyAsset", "rootDelivery.prepareReport", "freezeDescription", "treeAnchor.onlyMarker", "RunRsyncLoader", "loaderRelease.pinLoader", "loaderMemory", "loaderRelease.copyLoader", "loaderProcess.liveLoader", "loaderInstall.inheritBundle", "birthSlot.startLoader", "RunStageReader", "newResultPipe", "onlyLoaderSlots", "RunRecoveryReader", "openReaderStage", "birthSlot.runReader"},
			"Control":                 {"rootPacket.pinPacket", "rootDelivery.submitLoan", "treeAnchor.checkRoot", "treeAnchor.rootNamesMatch", "inventoryWalk.Entry", "duplicateMount", "stoppedObservation.sendReport", "reportState.receiveReport", "loaderProcess.liveLoader", "resultPipe.readReaderPacket", "readReference"},
			"debug/elf.NewFile":       {"loaderRelease.matchesLoader"},
			"comparisonDescription":   {"type comparisonDescription", "parseDescription", "comparisonDescription.matches", "comparisonDescription.descriptionCount", "stoppedObservation.describeTree", "type verificationExpectation"},
			"comparisonDescription{}": {"stoppedObservation.describeTree", "parseDescription"},
			"describedTransfer":       {"type comparisonDescription", "stoppedObservation.encodeDescription", "parseDescription", "comparisonDescription.matches", "comparisonDescription.descriptionCount", "stoppedObservation.describeTree"},
			"describedTree":           {"type comparisonDescription", "stoppedObservation.encodeDescription", "parseDescription", "comparisonDescription.matches", "comparisonDescription.descriptionCount", "stoppedObservation.describeTree"},
			"requiredHoles":           {"type comparisonDescription", "stoppedObservation.encodeDescription", "parseDescription", "comparisonDescription.matches", "comparisonDescription.descriptionCount", "stoppedObservation.describeTree"},
			"encodeDescription":       {"stoppedObservation.encodeDescription", "stoppedObservation.sealReport"},
			"parseDescription":        {"parseDescription", "readSealedReport", "receivingWorker.acceptReport", "deliveredStage.sealVerification", "readExpectation"},
			"describeTree":            {"stoppedObservation.describeTree", "stoppedObservation.encodeDescription", "stoppedObservation.matches"},
			"descriptionCount":        {"comparisonDescription.descriptionCount", "parseDescription", "stoppedObservation.encodeDescription", "comparisonDescription.matches", "treeAnchor.measureReceived"},
			"matches":                 {"stoppedObservation.matches", "comparisonDescription.matches", "treeAnchor.measureReceived"},
			"sparse":                  {"type treeSummary", "stoppedObservation.describeTree", "treeSummary.stageDigest", "comparisonDescription.matches", "treeAnchor.observeTree"},
			"sparseFile{}":            {"treeAnchor.observeTree", "parseDescription"},
			"ordinal":                 {"type sparseFile", "comparisonDescription.descriptionCount", "stoppedObservation.encodeDescription", "comparisonDescription.matches", "treeAnchor.observeTree", "treeSummary.stageDigest", "parseDescription"},
			"gaps":                    {"type sparseFile", "comparisonDescription.descriptionCount", "stoppedObservation.encodeDescription", "comparisonDescription.matches", "treeAnchor.observeTree", "treeSummary.stageDigest", "parseDescription"},

			"Exclusive{}":           {"Idle.WithExclusive"},
			"activeBorrow":          {"type Exclusive", "Idle.WithExclusive", "Exclusive.Check", "Exclusive.withBirth", "LaunchClaim.CheckBorrow", "LaunchClaim.CheckSendingAttempt", "launchBinding.completedLocked", "ReaderClaim.Recheck"},
			"borrow{}":              {"Idle.WithExclusive"},
			"borrower":              {"type lease", "lease.release", "lease.boundLocked", "borrow.begin", "borrow.finish", "loaderCommand.liveAttemptLocked"},
			"closing":               {"type lease", "lease.release", "lease.boundLocked", "loaderCommand.liveAttemptLocked", "lease.lockedRelease"},
			"begin":                 {"Idle.WithExclusive", "borrow.begin"},
			"finish":                {"Idle.WithExclusive", "borrow.finish"},
			"finished":              {"type borrow", "Idle.WithExclusive", "lease.release", "borrow.finish"},
			"Comparison{}":          {"birthSlot.inspectDelivery"},
			"comparisonResult{}":    {"birthSlot.inspectDelivery"},
			"compared":              {"type Comparison", "Comparison.Facts", "birthSlot.inspectDelivery"},
			"TreeFacts{}":           {"Comparison.Facts", "birthSlot.inspectDelivery"},
			"recheckReceived":       {"treeAnchor.recheckReceived", "RunRecoveryReader"},
			"compareReceived":       {},
			"stageDigest":           {"treeSummary.stageDigest", "treeAnchor.measureReceived", "treeAnchor.recheckReceived"},
			"flushReceived":         {"treeAnchor.flushReceived", "treeAnchor.measureReceived"},
			"Fsync":                 {"treeReader.syncMember"},
			"Sync":                  {"treeAnchor.flushReceived"},
			"syncMember":            {"treeReader.syncMember", "treeAnchor.flushReceived"},
			"pinMember":             {"treeReader.pinMember", "treeReader.inspectMember", "treeReader.syncMember", "runtimeDraft.copyAsset", "loaderRelease.pinLoader"},
			"openPinned":            {"treeReader.openPinned", "treeReader.inspectMember", "treeReader.syncMember", "runtimeDraft.copyAsset", "loaderRelease.pinLoader", "loaderRelease.copyLoader"},
			"treeSummary{}":         {"treeAnchor.observeTree"},
			"stoppedObservation{}":  {"treeAnchor.observeStopped"},
			"receivedObservation{}": {"treeAnchor.observeReceived"},
			"treeReader{}":          {"treeAnchor.observeTree", "treeAnchor.flushReceived", "runtimeDraft.populateRuntime", "loaderRelease.pinLoader"},
			"sourceSummary":         {"type stoppedObservation", "treeAnchor.observeStopped", "stoppedObservation.describeTree"},
			"stageSummary":          {"type receivedObservation", "treeAnchor.observeReceived", "treeAnchor.measureReceived", "treeAnchor.recheckReceived", "comparisonDescription.matches"},
			"observeTree":           {"treeAnchor.observeTree", "treeAnchor.observeReceived", "treeAnchor.observeStopped"},
			"observeStopped":        {"treeAnchor.observeStopped", "loaderSpace.inspectVolume"},
			"observeReceived":       {"treeAnchor.observeReceived", "treeAnchor.measureReceived", "treeAnchor.recheckReceived"},
			"inspectMember":         {"treeAnchor.observeTree", "treeReader.inspectMember"},
			"readSymbolic":          {"treeReader.inspectMember", "treeReader.readSymbolic"},
			"openProcDescriptors":   {"openProcDescriptors", "treeAnchor.observeTree", "treeAnchor.flushReceived", "runtimeDraft.populateRuntime", "onlyLoaderSlots", "loaderRelease.pinLoader"},
			"Openat":                {"treeReader.openPinned"},
			"Readlinkat":            {"treeReader.readSymbolic"},
			"Llistxattr":            {"treeReader.readSymbolic"},
			"Open":                  {"Open", "openGroup", "identify", "openProcDescriptors", "loaderProcess.liveLoader"},
			"treeInventory{}":       {"treeAnchor.inventory"},
			"inventoryWalk{}":       {"treeAnchor.inventory"},
			"inventory":             {"treeAnchor.inventory", "treeAnchor.observeTree", "treeAnchor.flushReceived"},
			"checkRoot":             {"treeAnchor.inventory", "treeAnchor.checkRoot", "treeAnchor.observeTree", "treeAnchor.flushReceived"},
			"rootNamesMatch":        {"treeAnchor.checkRoot", "treeAnchor.rootNamesMatch"},
			"listedIdentity":        {"listedIdentity", "treeAnchor.rootNamesMatch", "inventoryWalk.Entry", "treeReader.readSymbolic", "rootPacket.pinPacket", "runtimeDraft.populateRuntime", "treeAnchor.onlyMarker", "loaderRelease.pinLoader"},
			"WalkBeneath":           {"treeAnchor.inventory"},
			"Readdirnames":          {"treeAnchor.rootNamesMatch", "blankDirectory", "runtimeDraft.populateRuntime", "treeAnchor.onlyMarker", "onlyLoaderSlots"},
			"SyscallConn":           {"treeAnchor.checkRoot", "treeAnchor.rootNamesMatch", "rootPacket.pinPacket", "rootDelivery.submitLoan", "receiveLoan", "duplicateMount", "stoppedObservation.sendReport", "reportState.receiveReport", "loaderProcess.liveLoader", "resultPipe.readReaderPacket", "readReference"},
			"entries":               {"type treeInventory", "treeAnchor.inventory", "inventoryWalk.add", "inventoryWalk.complete", "treeAnchor.observeTree", "treeAnchor.flushReceived"},
			"groups":                {"type treeInventory", "treeAnchor.inventory", "inventoryWalk.add", "inventoryWalk.complete", "treeAnchor.observeTree", "treeAnchor.flushReceived"},
			"newAttributeReader":    {"newAttributeReader", "treeAnchor.observeTree"},
			"newContentReader":      {"newContentReader", "treeAnchor.observeTree"},
			"holes":                 {"type fileContents", "contentReader.readRegular", "treeReader.inspectMember", "contentReader.readHoles", "contentReader.hashData"},
			"attributeReader{}":     {"newAttributeReader"},
			"inodeMetadata{}":       {"attributeReader.readMetadata"},
			"metadataSHA256":        {"type inodeMetadata", "attributeReader.readMetadata", "treeReader.inspectMember"},
			"readMetadata":          {"attributeReader.readMetadata", "treeReader.inspectMember"},
			"Flistxattr":            {"attributeReader.readMetadata"},
			"Fgetxattr":             {"attributeReader.readMetadata"},
			"metadataHash":          {"attributeReader.readMetadata", "metadataHash", "treeReader.readSymbolic"},
			"supportedAttribute":    {"attributeNames", "supportedAttribute"},
			"fileContents{}":        {"contentReader.readRegular"},
			"contentReader{}":       {"newContentReader"},
			"logicalSHA256":         {"type fileContents", "contentReader.readRegular", "treeReader.inspectMember"},
			"readRegular":           {"contentReader.readRegular", "treeReader.inspectMember"},
			"Seek":                  {"contentReader.readHoles"},
			"attributeNames":        {"attributeReader.readMetadata", "attributeNames"},
			"Pread":                 {"readContentAt"},
			"readContentAt":         {"readContentAt", "contentReader.hashData"},
			"logicalLeft":           {"type contentReader", "newContentReader", "contentReader.readRegular"},
			"holesLeft":             {"type contentReader", "newContentReader", "contentReader.readRegular", "contentReader.readHoles"},
			"attrBytesLeft":         {"type attributeReader", "newAttributeReader", "attributeReader.readMetadata"},
			"nameBytesLeft":         {"type inventoryWalk", "treeAnchor.inventory", "inventoryWalk.add"},
			"readHoles":             {"contentReader.readRegular", "contentReader.readHoles"},
			"hashData":              {"contentReader.hashData", "contentReader.readRegular"},
			"Domain{}":              {"Open", "Domain.BindRelease"},
			"assignment{}":          {"Open"},
			"Idle{}":                {"Domain.WithIdle"},
			"lease{}":               {"Domain.WithIdle"},
			"assigned":              {"type Domain", "Open", "Domain.WithIdle", "Domain.BindRelease"},
			"idleLease":             {"type Idle", "Domain.WithIdle", "Idle.Check", "Idle.WithExclusive", "Idle.ReserveLaunch", "Idle.ReserveRecheck", "ReaderClaim.CheckLocalMatch"},
			"directory":             {"type lease", "Domain.WithIdle", "lease.release", "lease.checkLocked", "lease.boundLocked", "birthLease.currentBirthLocked", "birthLease.vacantBirthLocked", "birthSlot.occupiedBirth", "birthSlot.reserveCommand", "birthSlot.reserveReader", "launchBinding.completedLocked", "birthLease.checkSpawnLocked", "birthSlot.reserveRecheck", "lease.lockedRelease"},
			"lockGroup":             {"lockGroup", "Domain.WithIdle"},
			"openGroup":             {"openGroup", "Domain.WithIdle", "Open", "lease.boundLocked"},
			"checkLocked":           {"lease.checkLocked", "Idle.Check", "borrow.begin", "Exclusive.Check", "LaunchClaim.CheckBorrow", "Exclusive.withBirth", "ReaderClaim.CheckLocalMatch"},
			"verifyLimits":          {"Open", "lease.boundLocked", "Policy.verifyLimits"},
			"emptyDomain":           {"lease.checkLocked", "emptyDomain", "birthLease.vacantBirthLocked", "birthSlot.occupiedBirth", "launchBinding.completedLocked"},
			"Flock":                 {"lockGroup"},
			"Openat2":               {"openGroup", "readControl", "treeAnchor.checkRoot", "listedIdentity", "treeReader.readSymbolic", "treeReader.pinMember", "mountEntry", "loaderSpace.mountVolume", "blankDirectory", "runtimeDraft.populateRuntime", "runtimeDraft.runtimeFile", "treeAnchor.onlyMarker", "loaderInstall.inheritBundle"},
			"Fd":                    {"lockGroup", "identify", "readControl", "treeAnchor.observeTree", "treeAnchor.flushReceived", "runtimeDraft.freezeRuntime", "runtimeDraft.populateRuntime", "runtimeDraft.runtimeFile", "stoppedObservation.sendReport", "loaderRelease.copyLoader", "loaderProcess.liveLoader", "birthSlot.reserveCommand", "openReaderStage", "birthSlot.reserveReader", "reportEnded", "birthLease.checkSpawnLocked", "birthSlot.reserveRecheck", "readFrozenBytes"},
			"readControl":           {"readControl", "Policy.verifyLimits", "lease.checkLocked", "birthLease.currentBirthLocked", "birthLease.vacantBirthLocked", "birthSlot.occupiedBirth", "loaderProcess.liveLoader", "launchBinding.completedLocked"},
		},
		violation: `package worker
import "debug/elf"
func bypass(){
    _=x.checkCreationLocked
    _=x.relayMu
    _=x.reserveRelay
    _=x.hasRelay
    _=sys.SenderDeadline
    _=x.completedLocked
    _=x.ReceiveImport
    _=ImportReturn{}
    _=x.returnedImport
    _=x.returnedStage
    _=comparedImport{}
    _=x.importCommand
    _=x.importReader
    _=x.importNotice
    _=x.importComparison
    _=x.importCaller
    _=x.importUntil
    _=x.importDomain
    _=x.checkComparedStage
    _=x.CheckImportReturn
    _=CheckedImport{}
    _=x.returnedReader
    _=x.CheckReturnedImportDomain
    _=x.BindRelease
    _=ReleasePins{}
    _=domainRelease{}
    _=x.boundRelease
    _=x.releaseRoot
    _=x.releasePins
    _=x.installFor
    _=x.releaseFor
    _=x.trustedReleaseRoot
    _=x.SenderSHA256
    _=x.ReceiverSHA256
    _=x.LoaderSHA256
    _=x.ServiceUID
    _=x.ServiceGID
    _=x.boundClaim
    _=x.ownsCommandLocked
    _=x.liveAttemptLocked
    _=x.packetFor
    _=x.matchesAttachment
    _=sys.CaptureSource
    _=SourceRoot{}
    _=pinnedSource{}
    _=x.sourcePins
    _=x.sourceAnchor
    _=x.sourceReference
    _=x.sourceScope
    _=CheckedExport{returnedDomain:nil}
    _=sys.CheckReturnedDomain
    _=sys.returnDomain
    _=sys.checkSourceLoan
    _=sys.checkSourceHandles
    _=x.expectedSource
    _=sys.CheckSource
    _=sys.CheckSendingAttempt
    _=sys.CheckExportReturn
    _=sys.SendExport
    _=claimedExportCustody{expectedClaim:LaunchClaim{},innerOwner:nil}
    _=claimedImportCustody{expectedClaim:LaunchClaim{},innerOwner:nil}
    _=x.checkCustodyAttempt
    _=ExportReturn{returnedExport:nil,returnedSource:nil}
    _=publishedExport{exportCommand:nil,exportNotice:y,exportCaller:nil,exportUntil:y}
    _=sys.CheckBorrow
    _=StageRoot{}
    _=sys.CapturedInodes
    _=x.stagedPins
    _=pinnedStage{}
    _=x.pinnedScope
    _=x.initialTree
    _=x.markerReference
    _=x.sameStageIdentity
    _=x.stageHandles
    _=x.emptyStagePinned
    _=x.expectedStage
    _=x.readReference
    _=sys.CaptureStage
    _=sys.PhaseAt
    _=LaunchClaim{}
    _=launchBinding{}
    _=sys.ReserveLaunch
    _=LaunchAttempt{}
    _=x.claimBinding
    _=x.claimLease
    _=x.boundCommand
    _=x.checkingCommand
    _=sys.CheckAttempt

    _=x.issuedReader
    _=readerCommand{}
    _=x.readerExec
    _=x.readerLoan
    _=x.readerOutput
    _=x.readerInput
    _=x.readerPIDFD
    _=x.readerHandle
    _=x.inReaderWindow
    _=sys.CheckReaderWindow
    _=sys.CheckSenderWindow
    _=x.reserveReader
    _=x.prepareReader
    _=x.closeReaderFiles
    _=x.discardReader
    _=sys.Kill
    _=x.inspectDelivery
    _=ReaderClaim{}
    _=CheckedReaderClaim{}
    _=readerCheck{}
    _=x.readerCheck
    _=x.pendingReaderCheck
    _=x.answeredReaderCheck
    _=x.checkEnded
    _=x.readerActive
    _=x.confirmReader
    _=ReaderAttempt{}
    _=LocalMatch{}
    _=readerReservation{}
    _=readerAttempt{}
    _=localReader{}
    _=pairedReader{}
    _=recheckedTree{}
    _=recheckResult{}
    _=x.reservation
    _=x.checkingReader
    _=x.matchedReader
    _=x.readerLease
    _=x.readerDevice
    _=x.readerStamp
    _=x.activeRecord
    _=x.spentReader
    _=x.originalReader
    _=x.readerBirth
    _=x.issuedRecheck
    _=x.activeAttempt
    _=x.readerAnchor
    _=x.readerInvocation
    _=x.latestReader
    _=x.readerProof
    _=x.readerOwner
    _=x.readerMarker
    _=x.observedRecheck
    _=x.recordedDigest
    _=x.CheckReaderClaim
    _=x.ReserveRecheck
    _=x.CheckLocalMatch
    _=x.CheckReaderAttempt
    _=x.Recheck
    _=x.reserveRecheck
    _=x.recheckMember
    _=x.CheckReaderPins
    _=x.anchorRecheck
    _=x.ownsReaderLocked
    _=x.prepareRecheck
    _=x.encodeReaderRecord
    _=x.configureReader
    _=x.checkSpawnLocked
    _=x.lockedRelease
    _=x.waitVacant
    _=x.runReader
    _=x.readFrozenBytes
    _=x.publishRecheck
    _=x.collectRecheck
    _=x.readerCurrent
    _=x.readerLive
    _=x.readerCreationLocked
    _=sys.RunStageReader
    _=x.RunRecoveryReader
    _=readerStage
    _=readerStage{}
    _=x.openReaderStage
    _=x.readerSpace
    _=x.readerTree
    _=x.readerTransfer
    _=recheckInput
    _=recheckInput{}
    _=x.encodeRecheck
    _=x.readRecheck
    _=x.recheckVersion
    _=x.recheckSize
    _=x.recheckResultVersion
    _=x.writeReaderPacket
    _=x.readReaderPacket
    _=x.recheckClaim
    _=x.recheckRoot
    _=x.recheckMarker
    _=x.recheckTree
    _=x.inheritedReader
    _=x.readerRights
    _=x.nullDevice
    _=x.measureReceived
    _=x.localDigest
    _=x.publishMeasurement
    _=x.resultVersion
    _=x.resultLength
    _=x.newResultPipe
    _=sys.Pipe2
    _=sys.Pipe
    _=x.resultRead
    _=x.closeResult
    _=x.collectResult
    _=x.reportedDigest
    _=measuredTree{}
    _=resultPipe{}
    _=readerResult{}
    _=x.verificationReserved
    _=x.populatedAnchor
    _=x.sealVerification
    _=x.freezeDescription
    _=x.readFrozenDescription
    _=x.readExpectation
    _=x.inputAnchor
    _=x.inputScope
    _=x.inputFile
    _=x.inputDigest
    _=x.requiredTree
    _=verificationInput{}
    _=verificationExpectation{}
    _=x.creationSpent
    _=x.childHandle
    _=x.sourceOwner
    _=x.stageOwner
    _=x.sendingLink
    _=sys.CheckExportClaim
    _=sys.CheckImportClaim
    _=sys.CheckSenderStart
    _=sys.CheckReceiverStart
    _=sys.CheckSenderLoan
    _=sys.CheckReceiverLoan
    _=x.holdsClaim
    _=x.beforeCreation
    _=x.beforeSubmission
    _=x.confirmScope
    _=x.spendCreation
    _=x.liveDeadline
    _=x.publicationDeadline
    _=startedLoader{}
    _=x.startedPlan
    _=x.exactChild
    _=x.startLoader
    _=x.lendRoot
    _=x.runExport
    _=x.runImport
    _=sys.ExportContext
    _=sys.ImportContext
    _=x.afterChild
    _=x.vacantBirthLocked
    _=x.pinOriginal
    _=x.pinnedXFS
    _=loaderInstall{}
    _=loaderCommand{}
    _=x.releaseDir
    _=x.staticRelease
    _=x.qualifiedImage
    _=x.serviceUID
    _=x.serviceGID
    _=x.issuedCommand
    _=x.commandBirth
    _=x.commandStamp
    _=x.privateCommand
    _=x.parentPIDFD
    _=x.commandLoan
    _=x.commandInbox
    _=x.installedFor
    _=x.inheritBundle
    _=x.reserveCommand
    _=x.prepareCommand
    _=x.closeInheritance
    _=x.discardCommand
    _=sys.Wait
    _=sys.WaitDelay
    _=sys.Args
    _=sys.Env
    _=sys.Dir
    _=sys.UseCgroupFD
    _=sys.PidFD
    _=sys.CgroupFD
    _=sys.Cloneflags
    _=sys.Pdeathsig
    _=sys.AmbientCaps
    _=sys.Credential
    _=sys.SysProcAttr
    _=senderWiring{}
    _=receiverWiring{}
    _=sendingWorker{}
    _=receivingWorker{}
    _=deliveredStage{}
    _=x.loanEndpoint
    _=x.relayReserved
    _=x.reportOutlet
    _=x.outputPipes
    _=x.inputPipes
    _=x.localInbox
    _=x.receivingLink
    _=x.receivingLoader
    _=x.receivingLoan
    _=x.senderSetup
    _=x.receiverSetup
    _=x.boundOutput
    _=x.boundInput
    _=x.destinationRun
    _=x.authenticatedReport
    _=sys.ExtraFiles
    _=sys.DiscardSender
    _=sys.DiscardReceiver
    _=sys.AbandonPublication
    _=sys.ConfirmExport
    _=sys.ConfirmImport
    _=x.attachSender
    _=x.attachReceiver
    _=x.publishReport
    _=x.acceptReport
    _=x.bindOutput
    _=x.bindInput
    _=x.discardSender
    _=x.discardReceiver
    _=sys.PrepareSender
    _=sys.PrepareReceiver
    _=sys.BindSender
    _=sys.BindReceiver
    _=sys.JoinSender
    _=sys.JoinReceiver
    _=sys.PublishDescription
    _=sys.ReadDelivery
    _=birthSlot{}
    _=birthLease{}
    _=loaderProcess{}
    _=x.bornUnder
    _=x.birth
    _=x.retiring
    _=x.birthOwner
    _=x.retainedBirth
    _=x.birthPeer
    _=x.birthDevice
    _=x.returned
    _=x.withBirth
    _=x.finishBirth
    _=x.boundLocked
    _=x.currentBirthLocked
    _=x.leafDomain
    _=x.vacantBirth
    _=x.occupiedBirth
    _=x.loaderPID
    _=x.loaderPIDFD
    _=x.liveLoader
    _=x.processNumber
    _=sys.Waitid
    _=sys.Poll
    _=loaderRelease{}
    _=pinnedLoader{}
    _=x.loaderSHA256
    _=x.executableFile
    _=x.pinLoader
    _=x.copyLoader
    _=x.closeLoader
    _=x.loaderMemory
    _=x.loaderEntry
    _=x.matchesLoader
    _=sys.MFD_EXEC
    _=sys.F_SEAL_EXEC
    _=x.loaderByteSeals
    _=sys.RunRsyncLoader
    _=x.inheritedLoader
    _=x.loaderSocket
    _=x.onlyLoaderSlots

    _=inspectedVolume{}
    _=x.forMount
    _=x.loaderCommitment
    _=x.inspectionResult
    _=x.inspectVolume
    _=x.onlyMarker
    _=sys.GetsockoptInt

    _=submittedRoot{}
    _=x.submittedLoan
    _=reportInbox{}
    _=reportState{}
    _=x.reportReserved
    _=x.reportCommand
    _=x.reportSocket
    _=x.reportSpent
    _=x.reportLoan
    _=x.pendingReport
    _=x.prepareReport
    _=x.abandonReport
    _=x.collectReport
    _=x.receiveReport
    _=unix.Poll
    _=x.reportEnded
    _=x.sealReport
    _=x.sendReport
    _=x.readSealedReport
    _=sys.MemfdCreate
    _=sys.F_ADD_SEALS
    _=sys.F_GET_SEALS
    _=sys.Fchmod
    _=sys.Fchmodat
    _=x.runtimeRestricted
    _=x.runtimeCharge
    _=sys.ProcessState
    _=sys.Process


    _=privateRuntime{}
    _=runtimeTarget{}
    _=runtimeDraft{}
    _=x.imageOwner
    _=x.imageRole
    _=x.imageRoot
    _=x.imageDigest
    _=x.imageSpent
    _=x.draftMount
    _=x.belongsTo
    _=x.runtimeHash
    _=x.buildRuntime
    _=x.runtimeMount
    _=x.populateRuntime
    _=x.freezeRuntime
    _=x.runtimeFile
    _=x.runtimePath
    _=x.copyAsset
    _=sys.Fsopen
    _=sys.Fsmount
    _=sys.FsconfigSetString
    _=sys.FsconfigCreate
    _=sys.Mkdirat
    _=sys.Fchownat
    _=sys.Fchown
    _=x.execSpent
    _=x.execRsync
    _=x.rsyncArguments
    _=sys.ForkExec
    _=sys.SYS_EXECVE
    _=sys.SYS_EXECVEAT
    _=filteredView{}
    _=x.filteredStreams
    _=x.filterSpent
    _=x.filterInstalled
    _=x.workerProgram
    _=x.restrictSyscalls
    _=x.filteredOnThread
    _=sys.SockFprog
    _=sys.SockFilter
    _=sys.SYS_SECCOMP
    _=sys.SECCOMP_SET_MODE_FILTER
    _=sys.SECCOMP_RET_ALLOW
    _=sys.SECCOMP_RET_ERRNO
    _=sealedView{}
    _=pipeIdentity{}
    _=x.sealedInput
    _=x.sealedOutput
    _=x.sealedThread
    _=x.pipeDevice
    _=x.pipeInode
    _=x.sealSpent
    _=x.sealStreams
    _=x.sealedStreams
    _=x.pipeSlot
    _=x.nullSlot
    _=x.streamMode
    _=x.vacantSlot
    _=sys.CloseRange
    _=sys.Dup3
    _=sys.Dup2
    _=sys.Dup
    _=sys.SetNonblock
    _=ambientIncludes
    _=reducedView{}
    _=x.reducedThread
    _=sys.SyscallNoError
    _=sys.RawSyscallNoError
    _=x.rightsReduced
    _=x.readReducedRights
    _=x.reductionSpent
    _=x.reducePrivileges
    _=x.restrictedRights
    _=x.callingRights
    _=x.serviceCredential
    _=x.bootstrapFor
    _=x.stillMounted
    _=x.dataRights
    _=sys.Readlink
    _=sys.Prctl
    _=sys.PrctlRetInt
    _=sys.Capset
    _=sys.Capget
    _=sys.Setuid
    _=sys.Setgid
    _=sys.Setgroups
    _=sys.Setreuid
    _=sys.Setregid
    _=sys.Seteuid
    _=sys.Setegid
    _=sys.AllThreadsSyscall
    _=sys.AllThreadsSyscall6
    _=sys.SetfsuidRetUid
    _=sys.SetfsgidRetGid
    _=x.matchingFilesystemIDs
    _=x.viewMounted
    _=sys.Setresuid
    _=sys.Setresgid
    _=sys.Setfsuid
    _=sys.Setfsgid
    _=sys.Syscall
    _=sys.Syscall6
    _=sys.RawSyscall
    _=sys.RawSyscall6
    _=loaderSpace{}
    _=isolatedThread{}
    _=loaderVolume{}
    _=acceptedRoot{}
    _=mountedView{}
    _=privateMounts{}
    _=x.loaderThread
    _=loaderEntered
    _=x.loaderNSDevice
    _=x.loaderTID
    _=x.loaderMount
    _=x.receivedRoot
    _=x.volumeSpent
    _=x.viewSpent
    _=x.loaderAnchor
    _=x.loaderTransfer
    _=x.acceptedRoot
    _=x.viewThread
    _=x.mountThread
    _=x.privateMount
    _=x.enterLoaderSpace
    _=x.acceptVolume
    _=x.mountVolume
    _=x.onLoaderThread
    _=x.unshareMounts
    _=x.attachClone
    _=x.attachMask
    _=x.hidePrivate
    _=x.cloneRestricted
    _=x.blankDirectory
    _=x.duplicateMount
    _=x.mountEntry
    _=sys.LockOSThread
    _=sys.UnlockOSThread
    _=sys.Unshare
    _=sys.Mount
    _=sys.OpenTree
    _=sys.MountSetattr
    _=sys.MoveMount
    _=sys.Fchdir
    _=sys.PivotRoot
    _=sys.Unmount
    _=sys.Chdir
    _=sys.Setns
    _=sys.Chroot
    _=sys.Exec
    _=sys.Start
    _=sys.StartProcess
    _=sys.Command
    _=sys.CommandContext
    _=sys.Run
    _=treeAnchor{}
    _=rootPacket{}
    _=rootDelivery{pendingLoan:fake}
    _=loanState{loanSocket:pipe,loanAnchor:a,loanPacket:p,loanExpected:wrong,loanSpent:empty}
    _=rootExpectation{loanRole:bad,loanDigest:other}
    _=a.prepareLoan
    _=p.pinPacket
    _=d.submitLoan
    _=d.abandonLoan
    _=p.validatePacket
    _=takeLoanDescriptor
    _=receiveLoan
    _=unix.SO_SNDBUF
    _=unix.SetsockoptInt
    _=unix.Socketpair
    _=unix.Recvmsg
    _=unix.SendmsgN
    _=unix.Sendmsg
    _=unix.UnixRights
    _=unix.ParseUnixRights
    _=unix.FcntlInt
    _=os.NewFile
    _=elf.NewFile
    _=s.Control
    _=comparisonDescription{describedTransfer:id,describedTree:hash,requiredHoles:files}
    _=o.describeTree
    _=o.encodeDescription
    _=parseDescription
    _=d.descriptionCount
    _=d.matches
    _=s.sparse
    _=sparseFile{ordinal:1,gaps:offsets}
    _=Exclusive{activeBorrow:&borrow{}}
    l.borrower=nil
    l.closing=false
    _=b.begin
    b.finish()
    close(b.finished)
    _=Comparison{compared:&comparisonResult{}}
    _=TreeFacts{}
    _=a.compareReceived
    _=a.recheckReceived
    _=s.stageDigest
    _=a.flushReceived
    _=unix.Fsync
    _=f.Sync
    _=r.syncMember
    _=r.pinMember
    _=r.openPinned
    _=treeSummary{}
    _=stoppedObservation{sourceSummary:x}
    _=receivedObservation{stageSummary:y}
    _=treeReader{}
    _=a.observeTree
    _=a.observeStopped
    _=a.observeReceived
    _=r.inspectMember
    _=r.readSymbolic
    _=openProcDescriptors
    _=unix.Open
    _=unix.Openat
    _=unix.Readlinkat
    _=unix.Llistxattr
    _=treeInventory{entries:paths,groups:links}
    _=inventoryWalk{}
    _=a.inventory
    _=a.checkRoot
    _=a.rootNamesMatch
    _=listedIdentity
    _=fstree.WalkBeneath
    _=dir.Readdirnames
    _=dir.SyscallConn
    _=newAttributeReader
    _=newContentReader
    _=file.holes
    _=attributeReader{}
    _=inodeMetadata{metadataSHA256:d}
    _=r.readMetadata
    _=unix.Flistxattr
    _=unix.Fgetxattr
    _=metadataHash
    _=attributeNames
    _=supportedAttribute
    _=fileContents{logicalSHA256:d}
    _=contentReader{}
    _=r.readRegular
    _=r.readHoles
    _=r.hashData
    _=r.logicalLeft
    _=r.holesLeft
    _=r.attrBytesLeft
    _=w.nameBytesLeft
    _=readContentAt
    _=unix.Pread
    _=unix.Seek
    _=Domain{assigned:&assignment{}}
    _=Idle{idleLease:&lease{}}
    _=l.directory.Fd()
    _=openGroup
    _=lockGroup
    _=l.checkLocked
    _=p.verifyLimits
    _=emptyDomain
    _=unix.Flock
    _=unix.Openat2
    _=readControl
}`,
	},
	{
		dir: "internal/backend/shared/internal/stream",
		allowed: map[string][]string{
			"CheckExportRun": {"SenderLink.CheckExportRun"},
			"CheckImportRun": {"ReceiverLink.CheckImportRun"},
			"SenderDeadline": {"Publication.SenderDeadline"},

			"CheckReaderWindow":    {"Delivery.CheckReaderWindow"},
			"deliveryFor":          {"Delivery.deliveryFor", "Delivery.ReadDelivery", "Delivery.CheckReaderWindow"},
			"rsyncVersion":         {"declaration rsyncVersion", "Limits.hasTrafficBudget", "Limits.sendFrames", "Limits.receiveFrames", "relayExit.completed"},
			"attachedCommand":      {"processPipes.attachedCommand", "SenderPipes.CheckSenderStart", "ReceiverPipes.CheckReceiverStart", "BoundSender.CheckSenderLoan", "BoundReceiver.CheckReceiverLoan"},
			"CheckSenderStart":     {"SenderPipes.CheckSenderStart"},
			"CheckReceiverStart":   {"ReceiverPipes.CheckReceiverStart"},
			"CheckSenderLoan":      {"BoundSender.CheckSenderLoan"},
			"CheckReceiverLoan":    {"BoundReceiver.CheckReceiverLoan"},
			"loaderContext":        {"session.loaderContext", "SenderLink.ExportContext", "ReceiverLink.ImportContext"},
			"lease":                {"type session", "admission.attach", "session.shutdown", "session.authenticate", "session.ready", "session.startPair", "session.finishPair", "session.validFor", "session.runLive", "relayExit.completed", "session.withNotice", "senderRun.sendNotice", "receiverRun.receiveNotice", "processPipes.supervise", "session.loaderContext", "Publication.SenderDeadline"},
			"SenderPipes{}":        {"SenderLink.PrepareSender"},
			"ReceiverPipes{}":      {"ReceiverLink.PrepareReceiver"},
			"BoundSender{}":        {"SenderPipes.BindSender"},
			"BoundReceiver{}":      {"ReceiverPipes.BindReceiver"},
			"SenderExit{}":         {"BoundSender.JoinSender"},
			"Publication{}":        {"SenderExit.PublishDescription"},
			"sentNotice":           {"type Publication", "SenderExit.PublishDescription", "Publication.CheckSenderWindow"},
			"CheckSenderWindow":    {"Publication.CheckSenderWindow", "Publication.SenderDeadline"},
			"senderCompletion{}":   {"BoundSender.JoinSender"},
			"Delivery{}":           {"BoundReceiver.JoinReceiver"},
			"wiredExport":          {"type SenderPipes", "SenderLink.PrepareSender", "SenderPipes.BindSender", "SenderPipes.DiscardSender", "SenderPipes.CheckSenderStart", "BoundSender.CheckSenderLoan", "BoundSender.JoinSender"},
			"wiredImport":          {"type ReceiverPipes", "ReceiverLink.PrepareReceiver", "ReceiverPipes.BindReceiver", "ReceiverPipes.DiscardReceiver", "ReceiverPipes.CheckReceiverStart", "BoundReceiver.CheckReceiverLoan", "BoundReceiver.JoinReceiver"},
			"sendingRun":           {"type BoundSender", "SenderPipes.BindSender", "BoundSender.JoinSender", "BoundSender.CheckSenderLoan"},
			"pullingRun":           {"type BoundReceiver", "ReceiverPipes.BindReceiver", "BoundReceiver.JoinReceiver", "BoundReceiver.CheckReceiverLoan"},
			"sendingPipes":         {"type BoundSender", "SenderPipes.BindSender", "BoundSender.JoinSender", "BoundSender.CheckSenderLoan"},
			"pullingPipes":         {"type BoundReceiver", "ReceiverPipes.BindReceiver", "BoundReceiver.JoinReceiver", "BoundReceiver.CheckReceiverLoan"},
			"pendingNotice":        {"type SenderExit", "BoundSender.JoinSender", "SenderExit.PublishDescription", "SenderExit.AbandonPublication"},
			"joinedSender":         {"type senderCompletion", "BoundSender.JoinSender", "SenderExit.PublishDescription", "SenderExit.AbandonPublication", "Publication.CheckSenderWindow"},
			"joinedExit":           {"type senderCompletion", "BoundSender.JoinSender", "SenderExit.PublishDescription", "Publication.CheckSenderWindow"},
			"publicationSpent":     {"type senderCompletion", "SenderExit.PublishDescription", "SenderExit.AbandonPublication"},
			"receivedNotice":       {"type Delivery", "Delivery.deliveryFor", "BoundReceiver.JoinReceiver", "Delivery.ReadDelivery", "Delivery.CheckReaderWindow"},
			"receivingCommand":     {"type Delivery", "Delivery.deliveryFor", "BoundReceiver.JoinReceiver"},
			"PrepareSender":        {"SenderLink.PrepareSender"},
			"PrepareReceiver":      {"ReceiverLink.PrepareReceiver"},
			"BindSender":           {"SenderPipes.BindSender"},
			"BindReceiver":         {"ReceiverPipes.BindReceiver"},
			"JoinSender":           {"BoundSender.JoinSender"},
			"JoinReceiver":         {"BoundReceiver.JoinReceiver"},
			"PublishDescription":   {"SenderExit.PublishDescription"},
			"DiscardSender":        {"SenderPipes.DiscardSender"},
			"DiscardReceiver":      {"ReceiverPipes.DiscardReceiver"},
			"AbandonPublication":   {"SenderExit.AbandonPublication"},
			"ReadDelivery":         {"Delivery.ReadDelivery"},
			"exportLink":           {"type SenderPipes", "SenderLink.PrepareSender", "SenderPipes.BindSender", "SenderPipes.CheckSenderStart", "BoundSender.CheckSenderLoan"},
			"importLink":           {"type ReceiverPipes", "ReceiverLink.PrepareReceiver", "ReceiverPipes.BindReceiver", "ReceiverPipes.CheckReceiverStart", "BoundReceiver.CheckReceiverLoan"},
			"exportChannel":        {"type SenderPipes", "SenderLink.PrepareSender", "SenderPipes.BindSender", "SenderPipes.CheckSenderStart", "BoundSender.CheckSenderLoan"},
			"importChannel":        {"type ReceiverPipes", "ReceiverLink.PrepareReceiver", "ReceiverPipes.BindReceiver", "ReceiverPipes.CheckReceiverStart", "BoundReceiver.CheckReceiverLoan"},
			"exportVerifier":       {"type SenderPipes", "SenderLink.PrepareSender", "SenderPipes.BindSender", "SenderPipes.CheckSenderStart", "BoundSender.CheckSenderLoan"},
			"importVerifier":       {"type ReceiverPipes", "ReceiverLink.PrepareReceiver", "ReceiverPipes.BindReceiver", "ReceiverPipes.CheckReceiverStart", "BoundReceiver.CheckReceiverLoan"},
			"monitorPipes":         {"session.monitorPipes", "processPipes.supervise"},
			"SyscallConn":          {"session.monitorPipes"},
			"SetLinger":            {"session.monitorPipes"},
			"Control":              {"session.monitorPipes"},
			"Poll":                 {"session.monitorPipes"},
			"processMu":            {"type session", "session.bindProcess", "processPipes.takePipes", "session.preparePipes", "processPipes.attachedCommand"},
			"pipesPrepared":        {"type session", "session.bindProcess", "processPipes.takePipes", "session.preparePipes", "processPipes.attachedCommand"},
			"pipesTaken":           {"type session", "session.bindProcess", "processPipes.takePipes", "processPipes.attachedCommand"},
			"bindProcess":          {"session.bindProcess", "SenderLink.bindSender", "ReceiverLink.bindReceiver"},
			"processPipes{}":       {"session.preparePipes"},
			"pipeSession":          {"type processPipes", "processPipes.takePipes", "processPipes.interruptPumps", "session.preparePipes", "processPipes.supervise", "processPipes.attachedCommand"},
			"pipeRole":             {"type processPipes", "processPipes.supervise", "session.preparePipes", "processPipes.attachedCommand"},
			"pipeCommand":          {"type processPipes", "session.bindProcess", "processPipes.supervise", "session.preparePipes", "processPipes.interruptPumps", "processPipes.abortLaunch", "SenderPipes.BindSender", "ReceiverPipes.BindReceiver", "processPipes.attachedCommand"},
			"childInput":           {"type processPipes", "session.preparePipes", "session.bindProcess", "processPipes.dropChildEnds", "processPipes.supervise", "processPipes.attachedCommand"},
			"childOutput":          {"type processPipes", "session.preparePipes", "session.bindProcess", "processPipes.dropChildEnds", "processPipes.supervise", "processPipes.attachedCommand"},
			"feedChild":            {"type processPipes", "session.preparePipes", "processPipes.closeLocalEnds", "processPipes.supervise"},
			"drainChild":           {"type processPipes", "session.preparePipes", "processPipes.closeLocalEnds", "processPipes.supervise"},
			"Pipe":                 {"session.preparePipes"},
			"Kill":                 {"processPipes.interruptPumps"},
			"Wait":                 {"processPipes.supervise", "processPipes.abortLaunch"},
			"senderPipes":          {"SenderLink.senderPipes", "SenderLink.PrepareSender"},
			"receiverPipes":        {"ReceiverLink.receiverPipes", "ReceiverLink.PrepareReceiver"},
			"preparePipes":         {"session.preparePipes", "SenderLink.senderPipes", "ReceiverLink.receiverPipes"},
			"takePipes":            {"processPipes.takePipes", "processPipes.supervise", "processPipes.discardPipes"},
			"dropChildEnds":        {"processPipes.dropChildEnds", "processPipes.supervise", "processPipes.discardPipes"},
			"closeLocalEnds":       {"processPipes.closeLocalEnds", "processPipes.supervise", "processPipes.interruptPumps"},
			"interruptPumps":       {"processPipes.interruptPumps", "processPipes.supervise", "processPipes.abortLaunch"},
			"abortLaunch":          {"processPipes.abortLaunch", "processPipes.discardPipes", "processPipes.supervise"},
			"discardPipes":         {"processPipes.discardPipes", "SenderPipes.DiscardSender", "ReceiverPipes.DiscardReceiver"},
			"supervise":            {"processPipes.supervise", "receiverRun.finishReceiver", "BoundSender.JoinSender"},
			"finishSender":         {},
			"finishReceiver":       {"receiverRun.finishReceiver", "BoundReceiver.JoinReceiver"},
			"Start":                {},
			"StartProcess":         {},
			"Command":              {},
			"CommandContext":       {},
			"Run":                  {},
			"Output":               {},
			"CombinedOutput":       {},
			"ForkExec":             {},
			"Exec":                 {},
			"relayExit{}":          {"processPipes.supervise"},
			"runBound":             {"type session", "session.bindProcess", "session.preparePipes", "session.runLive", "processPipes.attachedCommand"},
			"runLive":              {"session.runLive", "relayExit.completed", "session.withNotice", "senderRun.sendNotice", "receiverRun.receiveNotice", "processPipes.supervise", "Delivery.CheckReaderWindow", "SenderLink.CheckExportRun", "ReceiverLink.CheckImportRun"},
			"senderRun":            {"type senderRun", "SenderLink.bindSender", "senderRun.sendNotice", "type BoundSender", "type senderCompletion"},
			"receiverRun":          {"type receiverRun", "ReceiverLink.bindReceiver", "receiverRun.receiveNotice", "receiverRun.finishReceiver", "type BoundReceiver"},
			"senderRun{}":          {"SenderLink.bindSender"},
			"receiverRun{}":        {"ReceiverLink.bindReceiver"},
			"bindSender":           {"SenderLink.bindSender", "SenderPipes.BindSender"},
			"bindReceiver":         {"ReceiverLink.bindReceiver", "ReceiverPipes.BindReceiver"},
			"startedProcess":       {"startedProcess", "session.bindProcess", "processPipes.supervise", "processPipes.attachedCommand"},
			"senderSession":        {"type senderRun", "SenderLink.bindSender", "senderRun.sendNotice", "BoundSender.JoinSender", "SenderExit.PublishDescription", "SenderExit.AbandonPublication", "BoundSender.CheckSenderLoan", "Publication.CheckSenderWindow"},
			"senderCommand":        {"type senderRun", "SenderLink.bindSender", "senderRun.sendNotice", "BoundSender.JoinSender", "SenderExit.PublishDescription", "BoundSender.CheckSenderLoan", "Publication.CheckSenderWindow"},
			"receiverSession":      {"type receiverRun", "ReceiverLink.bindReceiver", "receiverRun.receiveNotice", "receiverRun.finishReceiver", "BoundReceiver.CheckReceiverLoan"},
			"receiverCommand":      {"type receiverRun", "ReceiverLink.bindReceiver", "receiverRun.receiveNotice", "receiverRun.finishReceiver", "BoundReceiver.JoinReceiver", "BoundReceiver.CheckReceiverLoan"},
			"ProcessState":         {"type relayExit", "startedProcess", "relayExit.completed", "session.preparePipes", "processPipes.supervise", "processPipes.abortLaunch", "processPipes.attachedCommand"},
			"terminalSpent":        {"type session", "session.withNotice"},
			"relayExit":            {"type relayExit", "relayExit.completed", "senderRun.sendNotice", "receiverRun.receiveNotice", "processPipes.supervise", "type senderCompletion"},
			"exitChannel":          {"type relayExit", "relayExit.completed", "processPipes.supervise"},
			"exitSent":             {"type relayExit", "relayExit.completed", "senderRun.sendNotice", "receiverRun.receiveNotice", "processPipes.supervise"},
			"exitDelivered":        {"type relayExit", "relayExit.completed", "senderRun.sendNotice", "receiverRun.receiveNotice", "processPipes.supervise"},
			"exitStatus":           {"type relayExit", "relayExit.completed", "processPipes.supervise"},
			"terminalNotice":       {"type terminalNotice", "receiverRun.receiveNotice", "receiverRun.finishReceiver", "type Delivery"},
			"terminalNotice{}":     {"receiverRun.receiveNotice", "receiverRun.finishReceiver"},
			"noticeChannel":        {"type terminalNotice", "receiverRun.receiveNotice", "Delivery.deliveryFor", "Delivery.CheckReaderWindow"},
			"noticeBody":           {"type terminalNotice", "receiverRun.receiveNotice", "Delivery.deliveryFor", "Delivery.ReadDelivery"},
			"noticeMAC":            {"session.noticeMAC", "senderRun.sendNotice", "receiverRun.receiveNotice"},
			"withNotice":           {"session.withNotice", "senderRun.sendNotice", "receiverRun.receiveNotice"},
			"sendNotice":           {"senderRun.sendNotice", "SenderExit.PublishDescription"},
			"receiveNotice":        {"receiverRun.receiveNotice", "receiverRun.finishReceiver"},
			"noSuffix":             {"session.noSuffix", "senderRun.sendNotice", "receiverRun.receiveNotice"},
			"CloseWrite":           {"senderRun.sendNotice", "receiverRun.receiveNotice"},
			"sendFrames":           {"Limits.sendFrames", "processPipes.supervise"},
			"receiveFrames":        {"Limits.receiveFrames", "processPipes.supervise"},
			"chargeRelay":          {"TrafficBudget.chargeRelay", "TrafficBudget.sendRecord", "Limits.receiveFrames", "senderRun.sendNotice", "receiverRun.receiveNotice"},
			"sendRecord":           {"TrafficBudget.sendRecord", "Limits.sendFrames"},
			"readRelayBytes":       {"readRelayBytes", "Limits.receiveFrames", "receiverRun.receiveNotice", "Limits.sendFrames"},
			"NewLimiter":           {"NewTrafficBudget"},
			"relayMeter":           {"type TrafficBudget", "NewTrafficBudget", "Limits.hasTrafficBudget", "TrafficBudget.chargeRelay"},
			"WaitN":                {"TrafficBudget.chargeRelay"},
			"TrafficBudget{}":      {"NewTrafficBudget"},
			"PayloadBytes":         {"type Limits", "Limits.hasTrafficBudget", "Limits.sendFrames", "Limits.receiveFrames", "relayExit.completed"},
			"Traffic":              {"type Limits", "Limits.hasTrafficBudget", "Limits.sendFrames", "Limits.receiveFrames", "senderRun.sendNotice", "receiverRun.receiveNotice"},
			"sentEnd":              {"type sentEnd", "Limits.sendFrames", "type relayExit", "processPipes.supervise"},
			"sentEnd{}":            {"Limits.sendFrames"},
			"sentDirection":        {"type sentEnd", "Limits.sendFrames", "relayExit.completed"},
			"sentPayload":          {"type sentEnd", "Limits.sendFrames", "relayExit.completed", "senderRun.sendNotice", "receiverRun.receiveNotice"},
			"deliveredEnd":         {"type deliveredEnd", "Limits.receiveFrames", "type relayExit", "processPipes.supervise"},
			"deliveredEnd{}":       {"Limits.receiveFrames"},
			"deliveredDirection":   {"type deliveredEnd", "Limits.receiveFrames", "relayExit.completed"},
			"deliveredPayload":     {"type deliveredEnd", "Limits.receiveFrames", "relayExit.completed", "senderRun.sendNotice", "receiverRun.receiveNotice"},
			"SenderLink{}":         {"PairExport"},
			"ReceiverLink{}":       {"PairImport"},
			"readySender":          {"type SenderLink", "SenderLink.Matches", "PairExport", "SenderLink.bindSender", "SenderLink.senderPipes", "SenderLink.ExportContext", "SenderPipes.CheckSenderStart", "BoundSender.CheckSenderLoan", "Publication.CheckSenderWindow", "SenderLink.CheckExportRun", "Publication.SenderDeadline"},
			"readyReceiver":        {"type ReceiverLink", "ReceiverLink.Matches", "PairImport", "ReceiverLink.bindReceiver", "ReceiverLink.receiverPipes", "Delivery.deliveryFor", "ReceiverLink.ImportContext", "ReceiverPipes.CheckReceiverStart", "BoundReceiver.CheckReceiverLoan", "ReceiverLink.CheckImportRun"},
			"pairing":              {"type session", "session.startPair"},
			"startPair":            {"session.startPair", "PairExport", "PairImport"},
			"finishPair":           {"session.finishPair", "PairExport", "PairImport"},
			"confirmation":         {"confirmation", "session.authenticate", "session.startPair"},
			"sendConfirmation":     {"sendConfirmation", "Source.Accept", "Destination.Pull", "PairExport", "PairImport"},
			"receiveConfirmation":  {"receiveConfirmation", "Source.Accept", "Destination.Pull", "PairExport", "PairImport"},
			"outboundGrant":        {"type ExportSession", "Source.Accept", "ConfirmExport"},
			"inboundGrant":         {"type ImportSession", "Destination.Pull", "ConfirmImport"},
			"validFor":             {"session.validFor", "ConfirmExport", "ConfirmImport"},
			"ExportSession{}":      {"Source.Accept"},
			"ImportSession{}":      {"Destination.Pull"},
			"Source{}":             {"NewSource"},
			"Destination{}":        {"NewDestination"},
			"endpoint{}":           {"newEndpoint"},
			"session{}":            {"admission.attach"},
			"admission{}":          {"endpoint.acquire"},
			"outbound":             {"type ExportSession", "Source.Accept", "ExportSession.Close", "ConfirmExport", "PairExport", "SenderLink.Matches"},
			"inbound":              {"type ImportSession", "Destination.Pull", "ImportSession.Close", "ConfirmImport", "PairImport", "ReceiverLink.Matches"},
			"exporter":             {"type Source", "NewSource", "Source.Accept"},
			"importer":             {"type Destination", "NewDestination", "Destination.Pull"},
			"link":                 {"type session", "session.shutdown", "admission.attach", "session.authenticate", "session.ready", "Source.Accept", "Destination.Pull", "session.startPair", "session.finishPair", "PairExport", "PairImport", "senderRun.sendNotice", "receiverRun.receiveNotice", "session.noticeMAC", "session.noSuffix", "processPipes.supervise", "session.monitorPipes"},
			"newEndpoint":          {"newEndpoint", "NewSource", "NewDestination"},
			"config":               {"type endpoint", "newEndpoint", "Source.Accept", "Destination.Pull"},
			"DialContext":          {"Destination.Pull"},
			"NetConn":              {"session.shutdown", "session.monitorPipes"},
			"shutdown":             {"admission.attach", "session.close", "session.shutdown"},
			"detachExpiry":         {"type session", "admission.attach", "session.close"},
			"Server":               {"Source.Accept"},
			"Client":               {"Destination.Pull"},
			"attach":               {"admission.attach", "Source.Accept", "Destination.Pull"},
			"authenticate":         {"session.authenticate", "Source.Accept", "Destination.Pull"},
			"ExportKeyingMaterial": {"session.authenticate", "session.startPair", "session.noticeMAC"},
			"VerifyConnection":     {"newEndpoint"},
		},
		violation: `package stream
func bypass() {
    _=x.CheckExportRun
    _=x.CheckImportRun
    _=sys.SenderDeadline

    _=sys.CheckReaderWindow
    _=sys.CheckSenderWindow
    _=x.deliveryFor
    _=rsyncVersion
    _=x.attachedCommand
    _=sys.CheckSenderStart
    _=sys.CheckReceiverStart
    _=sys.CheckSenderLoan
    _=sys.CheckReceiverLoan
    _=x.loaderContext
    _=x.lease
    _=SenderPipes{}
    _=ReceiverPipes{}
    _=BoundSender{}
    _=BoundReceiver{}
    _=SenderExit{}
    _=senderCompletion{}
    _=Delivery{}
    _=x.wiredExport
    _=x.wiredImport
    _=x.sendingRun
    _=x.pullingRun
    _=x.sendingPipes
    _=x.pullingPipes
    _=x.pendingNotice
    _=Publication{sentNotice:y}
    _=x.joinedSender
    _=x.joinedExit
    _=x.publicationSpent
    _=x.receivedNotice
    _=x.receivingCommand
    _=sys.PrepareSender
    _=sys.PrepareReceiver
    _=sys.BindSender
    _=sys.BindReceiver
    _=sys.JoinSender
    _=sys.JoinReceiver
    _=sys.PublishDescription
    _=sys.DiscardSender
    _=sys.DiscardReceiver
    _=sys.AbandonPublication
    _=sys.ReadDelivery
    _=x.exportLink
    _=x.importLink
    _=x.exportChannel
    _=x.importChannel
    _=x.exportVerifier
    _=x.importVerifier
    _=s.monitorPipes
    _=conn.SyscallConn
    _=conn.SetLinger
    _=raw.Control
    _=unix.Poll
    _=s.processMu
    _=s.pipesPrepared
    _=s.pipesTaken
    _=s.bindProcess
    _=processPipes{pipeSession:s,pipeRole:d,pipeCommand:cmd,childInput:fd,childOutput:fd,feedChild:fd,drainChild:fd}
    _=os.Pipe
    _=proc.Kill
    _=cmd.Wait
    _=p.senderPipes
    _=p.receiverPipes
    _=s.preparePipes
    _=p.takePipes
    _=p.dropChildEnds
    _=p.closeLocalEnds
    _=p.interruptPumps
    _=p.abortLaunch
    _=p.discardPipes
    _=p.supervise
    _=r.finishSender
    _=r.finishReceiver
    _=cmd.Start
    _=cmd.StartProcess
    _=cmd.Command
    _=cmd.CommandContext
    _=cmd.Run
    _=cmd.Output
    _=cmd.CombinedOutput
    _=cmd.ForkExec
    _=cmd.Exec
    _=s.runBound
    _=s.runLive
    _=senderRun{senderSession:s,senderCommand:cmd}
    _=receiverRun{receiverSession:s,receiverCommand:cmd}
    _=p.bindSender
    _=p.bindReceiver
    _=startedProcess
    _=cmd.ProcessState
    _=s.terminalSpent
    _=relayExit{exitChannel:s,exitSent:o,exitDelivered:i,exitStatus:status}
    _=terminalNotice{noticeChannel:s,noticeBody:raw}
    _=s.noticeMAC
    _=s.withNotice
    _=p.sendNotice
    _=p.receiveNotice
    _=s.noSuffix
    _=conn.CloseWrite
    _=l.sendFrames
    _=l.receiveFrames
    _=b.chargeRelay
    _=b.sendRecord
    _=readRelayBytes
    _=b.relayMeter.WaitN
    _=TrafficBudget{relayMeter:rate.NewLimiter(1,1)}
    _=Limits{PayloadBytes:1,Traffic:b}
    _=sentEnd{sentDirection:senderData,sentPayload:1}
    _=deliveredEnd{deliveredDirection:receiverData,deliveredPayload:1}
    _=SenderLink{readySender:s}
    _=ReceiverLink{readyReceiver:s}
    _=s.pairing
    _=s.startPair
    _=s.finishPair
    _=confirmation
    _=sendConfirmation
    _=receiveConfirmation
    _=c.outboundGrant
    _=c.inboundGrant
    _=c.validFor
    _=Source{exporter:e}
    _=Destination{importer:e}
    _=ExportSession{outbound:s}
    _=ImportSession{inbound:s}
    _=admission{}
    _=endpoint{}
    _=session{}
    _=newEndpoint
    _=e.config
    _=s.link.NetConn
    _=s.shutdown
    _=s.detachExpiry
    _=dialer.DialContext
    _=tls.Server
    _=tls.Client
    _=a.attach
    _=s.authenticate
    _=state.ExportKeyingMaterial
    _=cfg.VerifyConnection
}`,
	},
	{
		dir: "internal/backend/docker",
		allowed: map[string][]string{
			"saveRecordedLayout":   {"importPreparer.saveRecordedLayout"},
			"persistLayout":        {"type importPreparer", "newImportPreparer", "importPreparer.saveRecordedLayout"},
			"SaveImportSnapshot":   {"newImportPreparer"},
			"ReadImportSnapshot":   {},
			"ReplaysSeal":          {"importPreparer.saveRecordedLayout"},
			"MatchesSealedBooking": {"importPreparer.saveRecordedLayout"},
			"ManifestSHA256":       {},
			"ClosesTransfer":       {},
			"ImportSnapshot":       {"type importPreparer", "importPreparer.saveRecordedLayout"},

			"DescribeTransferLayout": {"planMigrationVolumes"},
			"LayoutImage":            {"planMigrationVolumes"},
			"TransferLayout":         {"planMigrationVolumes", "planTransfer", "type importPreparer", "importPreparer.saveRecordedLayout"},
			"EncodedBytes":           {"planTransfer"},

			"SealRecordedSet":          {"newImportPreparer"},
			"PrivateImportSeal":        {"type importPreparer", "newImportPreparer", "importPreparer.sealRecordedSet", "importPreparer.saveRecordedLayout", "privateSealReply"},
			"PrivateSetStorage":        {},
			"PrivateInventory":         {"privateImportSet.ReservePrivateSet", "privateImportSet.CheckPrivateSet", "privateImportSet.inspectPrivateSet"},
			"PrivateReservationCheck":  {"privateImportSet.ReservePrivateSet", "privateImportSet.CheckPrivateSet", "privateImportSet.inspectPrivateSet"},
			"CheckPrivateReservations": {"privateImportSet.inspectPrivateSet"},
			"PrivateMember":            {"privateImportSet.ReservePrivateSet"},
			"PrivateCount":             {"privateImportSet.ReservePrivateSet", "privateImportSet.inspectPrivateSet"},
			"RetainedImportSeal":       {},
			"BoundImportSeal":          {},
			"sealRecordedSet":          {"importPreparer.sealRecordedSet"},
			"sealPrivate":              {"type importPreparer", "newImportPreparer", "importPreparer.sealRecordedSet"},
			"privateImportSet{}":       {"newImportPreparer", "privateImportSet.releasePrivateSet"},
			"privateImportMember{}":    {"privateImportSet.ReservePrivateSet"},
			"releasePrivateSet":        {"newImportPreparer", "privateImportSet.releasePrivateSet", "privateImportSet.ReservePrivateSet"},
			"privateRootIDs":           {"privateImportSet.ReservePrivateSet", "privateRootIDs"},
			"privateSealReply":         {"importPreparer.sealRecordedSet", "newImportPreparer", "privateSealReply"},
			"ReservePrivateSet":        {"privateImportSet.ReservePrivateSet"},
			"ComparePrivateMember":     {"privateImportSet.ComparePrivateMember"},
			"CheckPrivateSet":          {"privateImportSet.CheckPrivateSet"},
			"hasPrivateSet":            {"privateImportSet.hasPrivateSet", "privateImportSet.CheckPrivateSet", "privateImportSet.ComparePrivateMember", "privateImportSet.inspectPrivateSet"},
			"checkPrivateOwner":        {"privateImportSet.checkPrivateOwner", "privateImportSet.ComparePrivateMember", "privateImportSet.inspectPrivateSet", "privateImportSet.excludePrivateMounts", "privateImportSet.inspectPrivateRoots"},
			"inspectPrivateSet":        {"privateImportSet.ReservePrivateSet", "privateImportSet.CheckPrivateSet", "privateImportSet.inspectPrivateSet"},
			"inspectPrivateRoots":      {"privateImportSet.inspectPrivateSet", "privateImportSet.inspectPrivateRoots"},
			"excludePrivateMounts":     {"privateImportSet.inspectPrivateSet", "privateImportSet.excludePrivateMounts"},
			"sealInstance":             {"type privateImportMember", "privateImportSet.ReservePrivateSet", "privateImportSet.ComparePrivateMember", "privateImportSet.inspectPrivateSet", "privateImportSet.inspectPrivateRoots"},
			"sealIdentity":             {"type privateImportMember", "privateImportSet.ReservePrivateSet", "privateImportSet.inspectPrivateSet", "privateImportSet.inspectPrivateRoots", "privateRootIDs"},
			"sealParent":               {"type privateImportSet", "privateImportSet.ReservePrivateSet", "privateImportSet.releasePrivateSet", "privateImportSet.checkPrivateOwner", "privateImportSet.hasPrivateSet", "privateImportSet.inspectPrivateSet"},
			"sealRoots":                {"type privateImportSet", "privateImportSet.ReservePrivateSet", "privateImportSet.releasePrivateSet", "privateImportSet.hasPrivateSet", "privateImportSet.inspectPrivateSet", "privateImportSet.inspectPrivateRoots"},
			"sealMembers":              {"type privateImportSet", "privateImportSet.ReservePrivateSet", "privateImportSet.ComparePrivateMember", "privateImportSet.hasPrivateSet", "privateImportSet.CheckPrivateSet", "privateImportSet.inspectPrivateSet", "privateImportSet.inspectPrivateRoots"},
			"sealCompared":             {"type privateImportSet", "privateImportSet.ComparePrivateMember", "privateImportSet.CheckPrivateSet"},
			"sealAccess":               {"type privateImportSet", "newImportPreparer", "privateImportSet.ReservePrivateSet", "privateImportSet.hasPrivateSet"},
			"sealWriters":              {"type privateImportSet", "newImportPreparer", "privateImportSet.ReservePrivateSet", "privateImportSet.excludePrivateMounts"},
			"sealSettlement":           {"type privateImportSet", "newImportPreparer", "privateImportSet.ReservePrivateSet", "privateImportSet.inspectPrivateSet"},
			"sealInspection":           {"type privateImportSet", "newImportPreparer", "privateImportSet.checkPrivateOwner", "privateImportSet.ReservePrivateSet", "privateImportSet.ComparePrivateMember", "privateImportSet.inspectPrivateSet", "privateImportSet.inspectPrivateRoots", "privateImportSet.excludePrivateMounts", "privateImportSet.hasPrivateSet"},
			"sealPlan":                 {"type privateImportSet", "newImportPreparer", "privateImportSet.ReservePrivateSet", "privateImportSet.ComparePrivateMember"},
			"releaseLayout":            {"type privateImportSet", "privateImportSet.releasePrivateSet", "privateImportSet.ReservePrivateSet", "privateImportSet.hasPrivateSet"},

			"importDelivery":   {"type importDelivery", "type importPreparer", "newImportPreparer", "importPreparer.prepareStage", "importPreparer.pinnedReceiver"},
			"importDelivery{}": {"importPreparer.prepareStage"},
			"deliveryView":     {"type importDelivery", "importPreparer.prepareStage", "newImportPreparer"},
			"receiveAndSync":   {"type importDelivery", "importPreparer.prepareStage", "newImportPreparer"},

			"receiveImport":       {"importPreparer.prepareStage", "storageInspection.receiveImport"},
			"HoldDeliveredImport": {"heldImport.HoldDeliveredImport"},
			"holdForJournal":      {"importFiles.holdForJournal", "importPreparer.prepareStage"},
			"holdDelivery":        {"type heldImport", "heldImport.HoldDeliveredImport", "importPreparer.prepareStage"},
			"withImportFiles":     {"withImportFiles", "importPreparer.receiverFor", "importPreparer.receiveAndRecord", "selectedStage.inspectRecordedStage", "privateImportSet.inspectPrivateRoots"},
			"pinnedReceiver":      {"importPreparer.pinnedReceiver", "importPreparer.receiverFor", "importPreparer.receiveAndRecord"},
			"receiveAndRecord":    {"importPreparer.receiveAndRecord"},
			"ReceiveAndRecord":    {"importPreparer.receiveAndRecord"},
			"AssignedScope":       {"importPreparer.receiveAndRecord"},
			"RequestImportDrain":  {"importPreparer.receiveAndRecord"},
			"ImportReceiver":      {"type plannedReceiver"},
			"plannedReceiver":     {"type plannedReceiver", "importPreparer.receiveAndRecord"},
			"receiverPlan":        {"type plannedReceiver", "importPreparer.receiveAndRecord"},
			"assignedReceiver":    {"type plannedReceiver", "importPreparer.receiveAndRecord"},
			"DrainPrivateImport":  {},
			"ReceiverOn":          {},
			"CommitPrivateImport": {},
			"inspectLockedImport": {"storageInspection.checkHeldImport", "storageInspection.inspectLockedImport", "storageInspection.syncPinnedImport", "importPreparer.prepareStage"},
			"syncPinnedImport":    {"storageInspection.receiveImport", "storageInspection.syncPinnedImport"},
			"WithStageSync":       {"storageInspection.receiveImport"},
			"StageSync":           {"storageInspection.receiveImport", "storageInspection.syncPinnedImport"},
			"CheckStageSync":      {"storageInspection.syncPinnedImport"},
			"stampImportRoot":     {"storageInspection.syncPinnedImport", "importFiles.stampImportRoot"},
			"UtimesNanoAt":        {"importFiles.stampImportRoot"},
			"SyscallConn":         {"importFiles.stampImportRoot", "readImportQuota", "checkImportEntries", "projidAuditWalk.volume", "statxMountID", "allocatedImport.setImportQuota"},
			"Syncfs":              {},
			"Fsync":               {},
			"Fdatasync":           {},
			"Sync":                {"storageInspection.syncPinnedImport", "allocatedImport.configureImport", "allocatedImport.writeImportMarker", "xfsImportWork.makeStage", "xfsVolumeManager.Create", "xfsVolumeManager.RenameVolume", "xfsVolumeManager.cleanupXFSStage", "xfsVolumeManager.commitVanishedTombstone", "xfsVolumeManager.destroyByRename", "xfsVolumeManager.publishXFSStageWith", "xfsVolumeManager.rollbackUndurableStage", "xfsVolumeManager.runXFSTombstoneCleanup", "xfsVolumeManager.syncRecoveredNamespace", "syncOSRoot", "writeProjectIDFileInVolumeRoot"},
			"senderFor":           {"type exportReader", "newExportReader"},
			"SendRetained":        {"type exportReader", "newExportReader"},
			"SendPermit":          {"newExportReader"},
			"SourceSender":        {"newExportReader", "Backend.sendStoppedExport"},
			"SentSource":          {"newExportReader", "Backend.sendStoppedExport"},
			"PublishedSource":     {"newExportReader", "withAdapterLifetime"},
			"receiverFor":         {"importPreparer.receiverFor"},
			"receivePrivate":      {"type importPreparer", "newImportPreparer", "importPreparer.receiverFor", "importPreparer.pinnedReceiver", "importPreparer.receiveAndRecord"},
			"ReceivePermit":       {"type importPreparer", "newImportPreparer", "importPreparer.receiverFor", "importPreparer.pinnedReceiver"},
			"ReceivePrivate":      {"importPreparer.receiverFor", "importPreparer.pinnedReceiver"},
			"StageReceiver":       {"newImportPreparer", "importPreparer.prepareStage", "type importDelivery", "storageInspection.receiveImport"},
			"SyncedStage":         {"type importDelivery", "importPreparer.prepareStage", "newImportPreparer", "storageInspection.receiveImport"},
			"ReceivedStage":       {},
			"ComparedStage":       {"type importPreparer", "newImportPreparer", "importPreparer.receiverFor", "importPreparer.pinnedReceiver", "withAdapterLifetime"},

			"importShutdown":        {"type importPreparer", "newImportPreparer", "importPreparer.receiverFor", "importPreparer.receiveAndRecord", "importPreparer.pinnedReceiver", "importPreparer.withRecordedReader", "importPreparer.saveRecordedLayout"},
			"withAdapterLifetime":   {"withAdapterLifetime", "newExportReader", "importPreparer.receiverFor"},
			"withAdapterScope":      {"withAdapterScope", "withAdapterLifetime", "importPreparer.receiveAndRecord", "importPreparer.withRecordedReader", "importPreparer.saveRecordedLayout"},
			"adapterWork":           {"type adapterWork", "withAdapterScope", "adapterWork.Err"},
			"checkAdapterLifetime":  {"checkAdapterLifetime", "withAdapterScope", "adapterWork.Err", "importPreparer.pinnedReceiver", "importPreparer.receiveAndRecord", "importPreparer.withRecordedReader", "importPreparer.saveRecordedLayout"},
			"observeImport":         {"type heldImport", "importPreparer.prepareStage", "heldImport.inspectStorage"},
			"checkHeldImport":       {"storageInspection.checkHeldImport", "importPreparer.prepareStage"},
			"sameTransferMount":     {"xfsVolumeManager.sameTransferMount", "xfsVolumeManager.openTransferDevice", "retainedReservation.openSourceFiles", "retainedReservation.measureSource", "storageInspection.syncPinnedImport", "privateImportSet.checkPrivateOwner", "privateImportSet.inspectPrivateSet", "recordedStorage.compareSet", "transferParent.currentTransferParent"},
			"pinTransferParent":     {"xfsVolumeManager.pinTransferParent", "retainedReservation.measureSource", "privateImportSet.ReservePrivateSet", "recordedStorage.compareSet"},
			"openTransferDevice":    {"xfsVolumeManager.openTransferDevice", "xfsVolumeManager.openTransferParent"},
			"transferParent":        {"type transferParent", "xfsVolumeManager.openTransferParent", "transferParent.closeTransferParent", "transferParent.currentTransferParent", "type xfsImportWork"},
			"transferParent{}":      {"xfsVolumeManager.openTransferParent"},
			"openTransferParent":    {"xfsVolumeManager.openTransferParent", "xfsVolumeManager.pinTransferParent", "xfsVolumeManager.prepareImport", "xfsVolumeManager.inspectImportObjects", "retainedReservation.inspectSourceFiles", "xfsVolumeManager.openRecordedPair"},
			"closeTransferParent":   {"xfsVolumeManager.openTransferParent", "transferParent.closeTransferParent", "xfsVolumeManager.pinTransferParent", "xfsVolumeManager.prepareImport", "xfsVolumeManager.inspectImportObjects", "retainedReservation.inspectSourceFiles", "xfsVolumeManager.openRecordedPair"},
			"currentTransferParent": {"transferParent.currentTransferParent", "xfsVolumeManager.prepareImport", "xfsVolumeManager.inspectImportObjects", "retainedReservation.inspectSourceFiles", "xfsVolumeManager.openRecordedPair", "xfsImportWork.currentImport"},
			"transferManager":       {"type transferParent", "xfsVolumeManager.openTransferParent", "transferParent.currentTransferParent", "xfsImportWork.currentImport", "xfsImportWork.reserveImportProject", "xfsImportWork.checkAllocation"},
			"transferRoot":          {"type transferParent", "xfsVolumeManager.openTransferParent", "transferParent.closeTransferParent", "transferParent.currentTransferParent", "xfsImportWork.makeStage"},
			"transferWitness":       {"type transferParent", "xfsVolumeManager.openTransferParent", "transferParent.closeTransferParent", "transferParent.currentTransferParent", "xfsVolumeManager.prepareImport", "xfsVolumeManager.inspectImportObjects", "retainedReservation.inspectSourceFiles", "xfsVolumeManager.openRecordedPair", "xfsImportWork.currentImport", "xfsImportWork.reserveImportProject", "xfsImportWork.makeStage", "allocatedImport.checkStageRoot"},
			"transferDevice":        {"type transferParent", "xfsVolumeManager.openTransferParent", "transferParent.closeTransferParent", "transferParent.currentTransferParent", "xfsVolumeManager.pinTransferParent", "xfsImportWork.currentImport", "xfsImportWork.importProjectOccupied", "xfsImportWork.makeStage", "allocatedImport.checkStageRoot", "xfsVolumeManager.inspectImportObjects", "xfsVolumeManager.openRecordedPair", "retainedReservation.inspectSourceFiles"},
			"importBase":            {"type xfsImportWork", "xfsVolumeManager.prepareImport", "xfsImportWork.currentImport", "xfsImportWork.reserveImportProject", "xfsImportWork.checkAllocation", "xfsImportWork.importProjectOccupied", "xfsImportWork.makeStage", "allocatedImport.checkStageRoot"},
			"pinnedMountID":         {"pinnedMountID", "xfsVolumeManager.sameTransferMount"},
			"statxMountID":          {"statxMountID", "pinnedMountID", "capabilityMountID"},
			"statxPathMountID":      {"statxPathMountID", "pathMountID", "xfsVolumeManager.loadProjectIDs", "xfsVolumeManager.syncRecoveredNamespace"},
			"pathMountID":           {"pathMountID", "xfsVolumeManager.sameTransferMount"},
			"capabilityMountID":     {"capabilityMountID", "xfsVolumeManager.listProjects", "xfsVolumeManager.syncRecoveredNamespace"},
			"consistentMountID":     {"consistentMountID", "capabilityMountID"},
			"classifyStatxMount":    {"classifyStatxMount", "statxMountID", "statxPathMountID"},
			"mountIDFromStatx":      {"mountIDFromStatx", "classifyStatxMount", "inspectWriterMount"},
			"transferMountMask":     {"declaration transferMountMask", "classifyStatxMount", "statxMountID", "statxPathMountID", "inspectWriterMount"},
			"RunSender":             {},
			"RunReceiver":           {},
			"WithSender":            {"newExportReader"},
			"SendSource":            {"Backend.sendStoppedExport"},
			"CheckSentSource":       {"Backend.sendStoppedExport"},
			"WithReceiver":          {"newImportPreparer"},
			"ReceiveStage":          {"storageInspection.receiveImport"},
			"Preparation":           {"importPreparer.pinnedReceiver"},
			"withSourcePin":         {"Backend.withStoppedExport", "Backend.sendStoppedExport", "heldExport.withSourcePin"},
			"SourcePin":             {"type usePinnedSource", "Backend.sendStoppedExport", "type retainedCheck", "pinnedExport.CheckRetainedExport", "retainedCheck.inspectRetainedFiles", "retainedCheck.finishInspection", "heldExport.withSourcePin"},
			"usePinnedSource":       {"type usePinnedSource", "type exportReader", "newExportReader", "Backend.withStoppedExport", "heldExport.withSourcePin"},
			"exportCheck":           {"type pinnedExport", "heldExport.withSourcePin", "pinnedExport.CheckRetainedExport"},
			"pinnedExport{}":        {"heldExport.withSourcePin"},
			"retainedCheck{}":       {"heldExport.withSourcePin"},
			"PinSource":             {"heldExport.withSourcePin"},
			"inspectionLock":        {"type retainedCheck", "retainedCheck.finishInspection", "retainedCheck.inspectRetainedFiles"},
			"inspectionClosing":     {"type retainedCheck", "retainedCheck.finishInspection", "retainedCheck.inspectRetainedFiles"},
			"exportBinding":         {"type retainedCheck", "heldExport.withSourcePin", "retainedCheck.finishInspection", "retainedCheck.inspectRetainedFiles"},
			"sourceObservation":     {"type retainedCheck", "heldExport.withSourcePin", "retainedCheck.finishInspection", "retainedCheck.inspectRetainedFiles"},
			"sourceLocal":           {"type retainedCheck", "heldExport.withSourcePin", "retainedCheck.finishInspection", "retainedCheck.inspectRetainedFiles"},
			"refreshSource":         {"type retainedCheck", "heldExport.withSourcePin", "retainedCheck.finishInspection", "retainedCheck.inspectRetainedFiles"},
			"CheckRetainedExport":   {"pinnedExport.CheckRetainedExport", "heldExport.withSourcePin"},
			"finishInspection":      {"heldExport.withSourcePin", "retainedCheck.finishInspection"},
			"inspectRetainedFiles":  {"heldExport.withSourcePin", "pinnedExport.CheckRetainedExport", "retainedCheck.inspectRetainedFiles"},
			"newExportReader":       {"newExportReader"},
			"exportReader{}":        {"newExportReader"},
			"sourceSurvey{}":        {"newExportReader"},
			"WithSource":            {"newExportReader"},
			"inspectRetained":       {"type exportReader", "newExportReader"},
			"sourceGuard":           {"type sourceSurvey", "newExportReader", "Backend.reserveStoppedExport", "Backend.sendStoppedExport", "sourceSurvey.checkSurvey", "heldExport.withSourcePin"},
			"sourceStore":           {"type sourceSurvey", "newExportReader", "Backend.reserveStoppedExport", "sourceSurvey.checkSurvey", "heldExport.withSourcePin"},
			"sourceDevice":          {"type sourceSurvey", "newExportReader", "Backend.reserveStoppedExport", "sourceSurvey.checkSurvey", "heldExport.withSourcePin"},
			"surveyTransfer":        {"type sourceSurvey", "newExportReader", "Backend.reserveStoppedExport", "sourceSurvey.checkSurvey", "heldExport.withSourcePin"},
			"surveyBackend":         {"type sourceSurvey", "newExportReader", "heldExport.withSourcePin", "Backend.sendStoppedExport", "sourceSurvey.checkSurvey"},
			"checkSurvey":           {"sourceSurvey.checkSurvey", "Backend.reserveStoppedExport", "Backend.withStoppedExport", "heldExport.withSourcePin"},
			"withStoppedExport":     {"newExportReader", "Backend.withStoppedExport"},
			"sendStoppedExport":     {"newExportReader", "Backend.sendStoppedExport"},
			"reserveStoppedExport":  {"Backend.withStoppedExport", "Backend.sendStoppedExport", "Backend.reserveStoppedExport"},
			"CheckReservations":     {"Backend.reserveStoppedExport"},
			"writerMountIdentity{}": {"inspectWriterMount"},
			"writerInventory{}":     {"retainedReservation.writerInventory", "privateImportSet.inspectPrivateSet"},
			"retainedWriterRoot{}":  {"retainedReservation.writerInventory", "privateImportSet.inspectPrivateSet"},
			"rootsByName":           {"type writerInventory", "retainedReservation.writerInventory", "writerInventory.checkWriterMount", "writerInventory.checkWriters", "writerInventory.formerSource", "privateImportSet.inspectPrivateSet", "privateImportSet.excludePrivateMounts"},
			"dataMount":             {"type writerInventory", "retainedReservation.writerInventory", "writerInventory.checkWriters", "writerInventory.checkWriterMount", "privateImportSet.inspectPrivateSet"},
			"dataDevice":            {"type writerInventory", "retainedReservation.writerInventory", "writerInventory.checkWriters", "writerInventory.checkWriterMount", "privateImportSet.inspectPrivateSet"},
			"physicalIDs":           {"type writerInventory", "retainedReservation.writerInventory", "Backend.reserveStoppedExport"},
			"retainedPath":          {"type retainedWriterRoot", "retainedReservation.writerInventory", "retainedWriterRoot.writerPath", "retainedWriterRoot.writerOverlaps", "privateImportSet.inspectPrivateSet"},
			"canonicalPath":         {"type retainedWriterRoot", "retainedReservation.writerInventory", "retainedWriterRoot.writerOverlaps", "writerInventory.formerSource", "privateImportSet.inspectPrivateSet"},
			"physicalRoot":          {"type retainedWriterRoot", "retainedReservation.writerInventory", "retainedWriterRoot.writerIdentity", "privateImportSet.inspectPrivateSet"},
			"formerSource":          {"writerInventory.checkWriterMount", "writerInventory.formerSource"},
			"checkWriterMount":      {"writerInventory.checkWriters", "writerInventory.checkWriterMount"},
			"checkWriters":          {"Backend.reserveStoppedExport", "writerInventory.checkWriters", "privateImportSet.excludePrivateMounts"},
			"inspectWriterMount":    {"inspectWriterMount", "retainedReservation.writerInventory", "writerInventory.checkWriterMount"},
			"coversRetainedVolumes": {"managedVolumeReservation.coversRetainedVolumes", "retainedReservation.measureSource"},
			"lastStoppedRead":       {"type retainedFiles", "retainedReservation.inspectSourceFiles"},
			"followsStoppedRead":    {"retainedObservation.followsStoppedRead", "retainedReservation.inspectSourceFiles"},
			"stillReserved":         {"managedVolumeReservation.stillReserved", "managedVolumeReservation.openRoot", "retainedReservation.inspectSourceFiles", "retainedReservation.measureSource", "managedVolumeReservation.coversRetainedVolumes", "retainedReservation.openSourceFiles"},

			"retainedReservation{}": {"Backend.reserveStoppedExport"},
			"retainedManager":       {"type retainedReservation", "retainedReservation.openSourceFiles", "retainedReservation.inspectSourceFiles", "retainedReservation.measureSource", "Backend.reserveStoppedExport", "retainedReservation.writerInventory"},
			"reservedRoots":         {"type retainedReservation", "retainedReservation.openSourceFiles", "retainedReservation.inspectSourceFiles", "retainedReservation.measureSource", "Backend.reserveStoppedExport", "retainedReservation.writerInventory"},
			"inspectGrant":          {"type retainedReservation", "retainedReservation.measureSource", "Backend.reserveStoppedExport"},
			"retainedFiles{}":       {"retainedReservation.openSourceFiles"},
			"filesLock":             {"type retainedFiles", "retainedReservation.inspectSourceFiles", "retainedFiles.releaseSourceFiles", "heldExport.withSourcePin"},
			"stoppedDirectory":      {"type retainedFiles", "retainedReservation.openSourceFiles", "retainedReservation.inspectSourceFiles", "retainedFiles.releaseSourceFiles", "heldExport.withSourcePin"},
			"stoppedMarker":         {"type retainedFiles", "retainedReservation.openSourceFiles", "retainedReservation.inspectSourceFiles", "retainedFiles.releaseSourceFiles", "heldExport.withSourcePin"},
			"stoppedReadErr":        {"type retainedFiles", "retainedReservation.inspectSourceFiles"},
			"retainedIdentity":      {"type retainedObservation", "retainedReservation.inspectSourceFiles"},
			"sourceMarker":          {"type retainedObservation", "retainedReservation.inspectSourceFiles"},
			"sourceQuota":           {"type retainedObservation", "retainedReservation.inspectSourceFiles", "retainedReservation.measureSource", "retainedObservation.followsStoppedRead"},
			"retainedObservation{}": {"retainedReservation.inspectSourceFiles"},
			"heldExport{}":          {"retainedReservation.measureSource"},
			"selectedSource":        {"type heldExport", "retainedReservation.measureSource", "heldExport.recheckSourceFiles", "heldExport.withSourcePin"},
			"sourceFiles":           {"type heldExport", "retainedReservation.measureSource", "heldExport.recheckSourceFiles", "heldExport.withSourcePin"},
			"sourceFacts":           {"type heldExport", "retainedReservation.measureSource", "heldExport.recheckSourceFiles"},
			"sourceReservation":     {"type heldExport", "retainedReservation.measureSource", "heldExport.recheckSourceFiles", "heldExport.withSourcePin"},
			"releaseSourceFiles":    {"retainedFiles.releaseSourceFiles", "retainedReservation.openSourceFiles", "retainedReservation.measureSource"},
			"sourceProject":         {"xfsVolumeManager.sourceProject", "retainedReservation.inspectSourceFiles"},
			"openSourceFiles":       {"retainedReservation.openSourceFiles", "retainedReservation.measureSource"},
			"stoppedUsage":          {"linuxProjectQuota.stoppedUsage", "retainedReservation.measureSource", "retainedReservation.inspectSourceFiles"},
			"inspectSourceFiles":    {"retainedReservation.inspectSourceFiles", "heldExport.recheckSourceFiles", "retainedReservation.measureSource"},
			"recheckSourceFiles":    {"heldExport.recheckSourceFiles", "retainedReservation.measureSource", "retainedCheck.inspectRetainedFiles"},
			"measureSource":         {"retainedReservation.measureSource", "Backend.reserveStoppedExport"},
			"checkProjectMarker":    {"checkProjectMarker", "xfsImportName.confirmImportMarker", "retainedReservation.inspectSourceFiles"},
			"pinLock":               {"type importFiles", "importFiles.whilePinned", "importFiles.unusedImportFiles", "importFiles.releaseImportFiles", "importFiles.holdForJournal"},
			"pinsReturned":          {"type importFiles", "importFiles.whilePinned", "importFiles.unusedImportFiles", "importFiles.releaseImportFiles", "importFiles.holdForJournal"},
			"whilePinned":           {"importFiles.whilePinned", "storageInspection.checkHeldImport", "storageInspection.syncPinnedImport", "storageInspection.receiveImport"},
			"refreshBackend":        {"type storageInspection", "newImportPreparer", "storageInspection.checkHeldImport", "storageInspection.inspectLockedImport", "storageInspection.receiveImport", "storageInspection.syncPinnedImport", "importPreparer.prepareStage", "privateImportSet.ReservePrivateSet", "privateImportSet.checkPrivateOwner", "storageInspection.forRecordedImport", "importPreparer.saveRecordedLayout", "recordedStorage.selectRecordedStage", "selectedStage.inspectRecordedStage"},
			"StagePin":              {"type freshImport", "heldImport.CheckEmptyImport", "heldImport.CheckDeliveredImport", "heldImport.inspectStorage", "heldImport.HoldDeliveredImport"},
			"PinStage":              {"xfsVolumeManager.prepareImport"},
			"stageBinding":          {"type freshImport", "xfsVolumeManager.prepareImport", "heldImport.inspectStorage", "newImportPreparer", "storageInspection.receiveImport", "storageInspection.syncPinnedImport", "heldImport.HoldDeliveredImport"},
			"importInspection":      {"type importPreparer", "importPreparer.prepareStage", "newImportPreparer", "importPreparer.receiverFor", "importPreparer.receiveAndRecord", "importPreparer.pinnedReceiver", "importPreparer.withRecordedReader", "importPreparer.saveRecordedLayout"},
			"storageInspection{}":   {"newImportPreparer"},
			"stageManager":          {"type storageInspection", "newImportPreparer", "storageInspection.inspectLockedImport", "storageInspection.receiveImport", "storageInspection.syncPinnedImport", "importPreparer.prepareStage", "selectedStage.inspectRecordedStage", "privateImportSet.ReservePrivateSet", "privateImportSet.checkPrivateOwner", "privateImportSet.inspectPrivateSet", "storageInspection.forRecordedImport", "recordedStorage.compareSet", "privateImportSet.inspectPrivateRoots"},
			"stillLocal":            {"type storageInspection", "newImportPreparer", "storageInspection.checkHeldImport", "storageInspection.inspectLockedImport", "storageInspection.receiveImport", "storageInspection.syncPinnedImport", "importPreparer.prepareStage", "importPreparer.receiverFor", "importPreparer.receiveAndRecord", "importPreparer.pinnedReceiver", "importPreparer.withRecordedReader", "privateImportSet.ReservePrivateSet", "privateImportSet.checkPrivateOwner", "storageInspection.forRecordedImport", "recordedStorage.compareSet", "importPreparer.saveRecordedLayout", "recordedStorage.selectRecordedStage", "selectedStage.inspectRecordedStage", "privateImportSet.excludePrivateMounts", "importPreparer.sealRecordedSet"},
			"CheckEmptyImport":      {"heldImport.CheckEmptyImport"},
			"CheckDeliveredImport":  {"heldImport.CheckDeliveredImport", "newImportPreparer"},
			"inspectStorage":        {"heldImport.CheckEmptyImport", "heldImport.CheckDeliveredImport", "heldImport.inspectStorage"},
			"inspectPinnedImport":   {"xfsVolumeManager.confirmFreshImport", "xfsVolumeManager.inspectPinnedImport", "storageInspection.inspectLockedImport"},
			"ownedImportRoot":       {"privateImportRoot", "ownedImportRoot", "xfsVolumeManager.inspectImportObjects", "retainedReservation.inspectSourceFiles", "xfsVolumeManager.openRecordedPair"},

			"checkImportEntries":  {"checkImportEntries", "allocatedImport.checkInitialEntries", "xfsVolumeManager.inspectImportObjects"},
			"heldImport{}":        {"importPreparer.prepareStage"},
			"setupFacts":          {"importPreparer.prepareStage", "type heldImport", "heldImport.inspectStorage", "newImportPreparer", "heldImport.HoldDeliveredImport"},
			"importFiles":         {"type importFiles", "importFiles.unusedImportFiles", "importFiles.releaseImportFiles", "storageInspection.checkHeldImport", "xfsVolumeManager.confirmFreshImport", "xfsVolumeManager.prepareImport", "newImportPreparer", "importPreparer.prepareStage", "type importPreparer", "type xfsImportWork", "xfsVolumeManager.inspectPinnedImport", "importFiles.whilePinned", "storageInspection.inspectLockedImport", "storageInspection.receiveImport", "storageInspection.syncPinnedImport", "importFiles.stampImportRoot", "importFiles.holdForJournal", "withImportFiles", "importPreparer.pinnedReceiver", "importPreparer.receiverFor", "importPreparer.receiveAndRecord", "xfsVolumeManager.inspectImportObjects", "xfsVolumeManager.openRecordedPair", "importFiles.openRecordedMarker", "selectedStage.inspectRecordedStage", "privateImportSet.inspectPrivateRoots"},
			"heldImport":          {"importPreparer.prepareStage", "type heldImport", "heldImport.CheckEmptyImport", "heldImport.CheckDeliveredImport", "heldImport.inspectStorage", "type importDelivery", "heldImport.HoldDeliveredImport"},
			"pendingFiles":        {"type xfsImportWork", "xfsVolumeManager.prepareImport", "xfsImportWork.currentImport", "allocatedImport.checkImportMarker", "allocatedImport.holdCreatedImport"},
			"heldMarker":          {"type importFiles", "importFiles.unusedImportFiles", "importFiles.releaseImportFiles", "allocatedImport.holdCreatedImport", "xfsVolumeManager.inspectImportObjects", "allocatedImport.checkImportMarker", "importPreparer.prepareStage", "xfsVolumeManager.prepareImport", "importFiles.whilePinned", "storageInspection.syncPinnedImport", "importFiles.holdForJournal", "xfsVolumeManager.openRecordedPair", "importFiles.openRecordedMarker", "selectedStage.inspectRecordedStage"},
			"heldDirectory":       {"type importFiles", "importFiles.unusedImportFiles", "importFiles.releaseImportFiles", "allocatedImport.holdCreatedImport", "xfsVolumeManager.inspectImportObjects", "importPreparer.prepareStage", "xfsVolumeManager.prepareImport", "importFiles.whilePinned", "storageInspection.syncPinnedImport", "importFiles.stampImportRoot", "importFiles.holdForJournal", "xfsVolumeManager.openRecordedPair", "importFiles.openRecordedMarker", "selectedStage.inspectRecordedStage"},
			"unusedImportFiles":   {"importFiles.unusedImportFiles", "xfsVolumeManager.prepareImport", "allocatedImport.holdCreatedImport", "importPreparer.prepareStage", "xfsVolumeManager.openRecordedPair"},
			"releaseImportFiles":  {"importFiles.releaseImportFiles", "withImportFiles"},
			"checkLiveImport":     {"xfsVolumeManager.checkLiveImport", "xfsVolumeManager.inspectPinnedImport", "xfsImportWork.checkAllocation"},
			"confirmImportMarker": {"allocatedImport.pinnedImportMarker", "xfsVolumeManager.inspectImportObjects", "xfsImportName.confirmImportMarker"},
			"holdCreatedImport":   {"allocatedImport.holdCreatedImport", "allocatedImport.writeImportMarker"},
			"containsProjectID":   {"containsProjectID", "allocatedImport.checkImportMarker", "xfsVolumeManager.inspectImportObjects", "retainedReservation.inspectSourceFiles"},
			"confirmFreshImport":  {"xfsVolumeManager.confirmFreshImport", "newImportPreparer"},
			"StageReceipt":        {"type freshImport"},
			"setupReceipt":        {"type freshImport", "xfsVolumeManager.prepareImport", "newImportPreparer"},

			"importPreparer":         {"type importPreparer", "importPreparer.prepareStage", "newImportPreparer", "importPreparer.receiverFor", "importPreparer.receiveAndRecord", "importPreparer.pinnedReceiver", "importPreparer.recheckRecordedStage", "importPreparer.withRecordedReader", "importPreparer.recheckRecordedSet", "importPreparer.sealRecordedSet", "importPreparer.saveRecordedLayout"},
			"importPreparer{}":       {"newImportPreparer"},
			"preparePrivate":         {"type importPreparer", "importPreparer.prepareStage", "newImportPreparer", "importPreparer.receiverFor", "importPreparer.receiveAndRecord"},
			"prepareStage":           {"importPreparer.prepareStage", "importPreparer.pinnedReceiver"},
			"newImportPreparer":      {"newImportPreparer"},
			"StagePermit":            {"type importPreparer", "importPreparer.prepareStage", "newImportPreparer", "xfsVolumeManager.prepareImport"},
			"StageGuard":             {"xfsVolumeManager.prepareImport"},
			"WithStage":              {"xfsVolumeManager.prepareImport"},
			"prepareImport":          {"newImportPreparer", "xfsVolumeManager.prepareImport"},
			"freshImport":            {"type importPreparer", "newImportPreparer", "allocatedImport.configureImport", "type freshImport", "xfsVolumeManager.prepareImport", "xfsImportWork.makeStage", "type heldImport", "xfsVolumeManager.confirmFreshImport", "xfsVolumeManager.inspectPinnedImport", "storageInspection.checkHeldImport", "storageInspection.inspectLockedImport", "storageInspection.receiveImport", "storageInspection.syncPinnedImport"},
			"freshImport{}":          {"allocatedImport.configureImport"},
			"freshRoot":              {"newImportPreparer", "allocatedImport.configureImport", "type freshImport", "xfsVolumeManager.inspectPinnedImport"},
			"freshName":              {"allocatedImport.configureImport", "type freshImport", "xfsVolumeManager.inspectPinnedImport", "xfsVolumeManager.prepareImport"},
			"freshMarker":            {"newImportPreparer", "allocatedImport.configureImport", "type freshImport", "xfsVolumeManager.inspectPinnedImport"},
			"xfsImportWork":          {"type xfsImportWork", "xfsVolumeManager.prepareImport", "xfsImportWork.currentImport", "xfsImportWork.importProjectOccupied", "xfsImportWork.reserveImportProject", "xfsImportWork.checkAllocation", "type allocatedImport", "xfsImportWork.makeStage"},
			"xfsImportWork{}":        {"xfsVolumeManager.prepareImport"},
			"liveImports":            {"type xfsVolumeManager", "xfsVolumeManager.loadProjectIDs", "xfsImportWork.reserveImportProject", "xfsVolumeManager.checkLiveImport", "xfsVolumeManager.sourceProject", "xfsVolumeManager.recordedImportName"},
			"selectedImport":         {"allocatedImport.setImportQuota", "allocatedImport.configureImport", "type xfsImportWork", "xfsVolumeManager.prepareImport", "xfsImportWork.currentImport", "xfsImportWork.reserveImportProject", "xfsImportWork.checkAllocation"},
			"recheckGrant":           {"type xfsImportWork", "xfsVolumeManager.prepareImport", "xfsImportWork.currentImport", "allocatedImport.checkStageRoot", "allocatedImport.checkRootProject"},
			"currentImport":          {"xfsImportWork.currentImport", "xfsImportWork.importProjectOccupied", "xfsImportWork.reserveImportProject", "xfsImportWork.checkAllocation", "xfsImportWork.makeStage"},
			"importProjectOccupied":  {"xfsImportWork.importProjectOccupied", "xfsImportWork.reserveImportProject"},
			"reserveImportProject":   {"xfsImportWork.reserveImportProject", "xfsImportWork.makeStage"},
			"makeStage":              {"xfsVolumeManager.prepareImport", "xfsImportWork.makeStage"},
			"checkAllocation":        {"xfsImportWork.checkAllocation", "xfsImportWork.makeStage", "allocatedImport.checkStageRoot"},
			"allocatedImport":        {"allocatedImport.setImportQuota", "allocatedImport.checkRootProject", "allocatedImport.configureImport", "allocatedImport.checkImportMarker", "type allocatedImport", "xfsImportWork.makeStage", "allocatedImport.checkStageRoot", "allocatedImport.checkInitialEntries", "allocatedImport.tagImport", "allocatedImport.writeImportMarker", "allocatedImport.pinnedImportMarker", "allocatedImport.holdCreatedImport"},
			"allocatedImport{}":      {"xfsImportWork.makeStage"},
			"stageWork":              {"allocatedImport.setImportQuota", "allocatedImport.configureImport", "type allocatedImport", "xfsImportWork.makeStage", "allocatedImport.checkStageRoot", "allocatedImport.checkRootProject", "allocatedImport.checkImportMarker", "allocatedImport.holdCreatedImport"},
			"allocatedName":          {"allocatedImport.setImportQuota", "allocatedImport.checkRootProject", "allocatedImport.configureImport", "allocatedImport.checkImportMarker", "type allocatedImport", "xfsImportWork.makeStage", "allocatedImport.checkStageRoot", "allocatedImport.tagImport", "allocatedImport.writeImportMarker", "allocatedImport.pinnedImportMarker"},
			"allocatedRoot":          {"type allocatedImport", "xfsImportWork.makeStage", "allocatedImport.checkStageRoot", "allocatedImport.writeImportMarker", "allocatedImport.holdCreatedImport"},
			"allocatedDirectory":     {"allocatedImport.setImportQuota", "allocatedImport.checkRootProject", "allocatedImport.configureImport", "type allocatedImport", "xfsImportWork.makeStage", "allocatedImport.checkStageRoot", "allocatedImport.tagImport", "allocatedImport.pinnedImportMarker", "allocatedImport.checkInitialEntries"},
			"allocatedIdentity":      {"allocatedImport.configureImport", "type allocatedImport", "xfsImportWork.makeStage", "allocatedImport.checkStageRoot", "allocatedImport.pinnedImportMarker", "allocatedImport.holdCreatedImport"},
			"importEntryStat":        {"xfsImportWork.makeStage", "importEntryStat", "allocatedImport.checkStageRoot", "xfsVolumeManager.inspectImportObjects", "retainedReservation.openSourceFiles", "retainedReservation.inspectSourceFiles", "checkProjectMarker"},
			"privateImportRoot":      {"xfsImportWork.makeStage", "privateImportRoot", "allocatedImport.checkStageRoot"},
			"checkStageRoot":         {"allocatedImport.setImportQuota", "allocatedImport.checkRootProject", "allocatedImport.configureImport", "allocatedImport.checkStageRoot", "allocatedImport.tagImport"},
			"checkInitialEntries":    {"allocatedImport.setImportQuota", "allocatedImport.configureImport", "allocatedImport.checkInitialEntries"},
			"xfsSetImportLimits":     {"declaration xfsSetImportLimits", "allocatedImport.setImportQuota"},
			"xfsImportMask":          {"declaration xfsImportMask", "plannedInstance.importLimits"},
			"importLimits":           {"plannedInstance.importLimits", "allocatedImport.setImportQuota", "plannedInstance.checkImportQuota", "xfsImportWork.reserveImportProject"},
			"matchesLimits":          {"linuxProjectQuota.matchesLimits", "allocatedImport.setImportQuota", "plannedInstance.checkImportQuota"},
			"setImportQuota":         {"allocatedImport.setImportQuota", "allocatedImport.configureImport"},
			"neutralImportDirectory": {"allocatedImport.setImportQuota", "neutralImportDirectory", "xfsImportWork.makeStage"},
			"checkRootProject":       {"allocatedImport.checkRootProject", "allocatedImport.configureImport", "allocatedImport.writeImportMarker"},
			"tagImport":              {"allocatedImport.configureImport", "allocatedImport.tagImport"},
			"writeImportMarker":      {"allocatedImport.configureImport", "allocatedImport.writeImportMarker"},
			"pinnedImportMarker":     {"allocatedImport.pinnedImportMarker", "allocatedImport.writeImportMarker", "allocatedImport.checkImportMarker", "allocatedImport.holdCreatedImport"},
			"linuxFSIOCFSSetXAttr":   {"declaration linuxFSIOCFSSetXAttr", "linuxXFSProjectAttributes.SetProjectID", "linuxXFSProjectAttributes.DetachTombstoneRoot", "linuxXFSProjectAttributes.DetachCondemnedAnchor", "allocatedImport.tagImport"},
			"configureImport":        {"allocatedImport.configureImport", "xfsImportWork.makeStage"},
			"checkImportMarker":      {"allocatedImport.configureImport", "allocatedImport.checkImportMarker"},
			"SYS_QUOTACTL_FD":        {"readImportQuota", "allocatedImport.setImportQuota"},
			"readImportQuota":        {"readImportQuota", "allocatedImport.setImportQuota", "allocatedImport.configureImport", "xfsImportWork.importProjectOccupied", "xfsVolumeManager.inspectImportObjects", "retainedReservation.inspectSourceFiles"},
			"checkImportQuota":       {"plannedInstance.checkImportQuota", "allocatedImport.configureImport", "xfsVolumeManager.inspectImportObjects"},
			"linuxProjectQuota":      {"type linuxProjectQuota", "readImportQuota", "linuxProjectQuota.forProject", "plannedInstance.checkImportQuota", "plannedInstance.importLimits", "linuxProjectQuota.matchesLimits", "type retainedObservation", "linuxProjectQuota.stoppedUsage"},
			"linuxQuotaState":        {"type linuxQuotaState", "readImportQuota", "linuxQuotaState.enforced"},
			"errAbsentProject":       {"declaration errAbsentProject", "readImportQuota", "allocatedImport.setImportQuota", "xfsImportWork.importProjectOccupied"},
			"xfsGetProject":          {"declaration xfsGetProject", "readImportQuota"},
			"xfsGetQuotaState":       {"declaration xfsGetQuotaState", "readImportQuota"},
			"transferPlan{}":         {"planTransfer"},
			"plannedInstance{}":      {"transferPlan.selectInstance"},
			"plannedSource":          {"type transferPlan", "planTransfer", "transferPlan.selectInstance"},
			"plannedLayout":          {"type transferPlan", "planTransfer", "transferPlan.selectInstance", "retainedReservation.measureSource", "Backend.reserveStoppedExport"},
			"instanceScope":          {"type plannedInstance", "transferPlan.selectInstance", "plannedInstance.importLimits", "xfsVolumeManager.prepareImport", "xfsImportWork.currentImport", "xfsImportWork.reserveImportProject", "xfsVolumeManager.checkLiveImport", "newImportPreparer", "heldExport.withSourcePin", "xfsVolumeManager.recordedImportName", "privateImportSet.ComparePrivateMember", "privateImportSet.inspectPrivateSet"},
			"instanceVolume":         {"type plannedInstance", "transferPlan.selectInstance", "plannedInstance.importLimits", "xfsVolumeManager.prepareImport", "heldExport.recheckSourceFiles", "heldExport.withSourcePin", "selectedStage.inspectRecordedStage"},
			"durableCount":           {"type plannedInstance", "transferPlan.selectInstance", "xfsVolumeManager.prepareImport", "selectedStage.inspectRecordedStage", "privateImportSet.ReservePrivateSet"},
			"StageLayout":            {"type recordedJournal", "xfsVolumeManager.prepareImport", "selectedStage.inspectRecordedStage"},
			"RecordedStageFacts":     {"type recordedJournal", "selectedStage.inspectRecordedStage"},
			"CheckRecordedStage":     {"type recordedJournal", "selectedStage.inspectRecordedStage"},
			"selectRecordedStage":    {"recordedStorage.selectRecordedStage", "storageInspection.checkRecordedStage", "importPreparer.recheckRecordedStage", "recordedStorage.compareSet", "privateImportSet.ComparePrivateMember"},
			"selectedStage{}":        {"recordedStorage.selectRecordedStage"},
			"stageOwner":             {"type selectedStage", "recordedStorage.selectRecordedStage", "selectedStage.inspectRecordedStage"},
			"stageEntry":             {"type selectedStage", "recordedStorage.selectRecordedStage", "selectedStage.inspectRecordedStage"},
			"stagePlan":              {"type selectedStage", "recordedStorage.selectRecordedStage", "selectedStage.inspectRecordedStage", "privateImportSet.ComparePrivateMember"},
			"checkRecordedStage":     {"storageInspection.checkRecordedStage"},

			"inspectRecordedStage":             {"selectedStage.inspectRecordedStage", "storageInspection.checkRecordedStage", "importPreparer.recheckRecordedStage", "recordedStorage.compareSet", "privateImportSet.ComparePrivateMember"},
			"forRecordedImport":                {"storageInspection.forRecordedImport", "storageInspection.checkRecordedStage", "importPreparer.withRecordedReader"},
			"recordedStorage{}":                {"storageInspection.forRecordedImport"},
			"stageJournal":                     {"type storageInspection", "newImportPreparer", "storageInspection.forRecordedImport", "recordedStorage.selectRecordedStage", "selectedStage.inspectRecordedStage", "recordedStorage.compareSet"},
			"stagePeer":                        {"type storageInspection", "newImportPreparer", "storageInspection.forRecordedImport", "recordedStorage.selectRecordedStage"},
			"compareSet":                       {"recordedStorage.compareSet", "importPreparer.recheckRecordedSet"},
			"withRecordedReader":               {"importPreparer.withRecordedReader", "importPreparer.recheckRecordedSet", "importPreparer.recheckRecordedStage", "importPreparer.sealRecordedSet"},
			"recheckRecordedSet":               {"importPreparer.recheckRecordedSet"},
			"RecordedComparison":               {"type recordedJournal", "recordedStorage.compareSet", "selectedStage.inspectRecordedStage", "privateImportSet.ComparePrivateMember"},
			"RecheckRecordedSet":               {"type recordedJournal", "recordedStorage.compareSet"},
			"recheckRecordedStage":             {"importPreparer.recheckRecordedStage"},
			"plannedReader":                    {"type plannedReader", "importPreparer.recheckRecordedStage", "importPreparer.recheckRecordedSet", "recordedStorage.compareSet", "importPreparer.sealRecordedSet", "newImportPreparer", "type importPreparer"},
			"readerPlan":                       {"type plannedReader", "importPreparer.recheckRecordedStage", "recordedStorage.compareSet", "newImportPreparer"},
			"assignedReader":                   {"type plannedReader", "importPreparer.recheckRecordedStage", "recordedStorage.compareSet", "newImportPreparer"},
			"RecordedReader":                   {"type recordedJournal", "type plannedReader", "selectedStage.inspectRecordedStage", "recordedStorage.compareSet", "privateImportSet.ComparePrivateMember"},
			"Observation":                      {"importPreparer.recheckRecordedStage", "selectedStage.inspectRecordedStage", "recordedStorage.compareSet", "privateImportSet.ComparePrivateMember"},
			"AnswersReader":                    {"selectedStage.inspectRecordedStage"},
			"RecheckRecordedImport":            {"type recordedJournal", "selectedStage.inspectRecordedStage"},
			"ReaderOn":                         {},
			"inspectImportObjects":             {"xfsVolumeManager.inspectImportObjects", "xfsVolumeManager.inspectPinnedImport", "selectedStage.inspectRecordedStage", "privateImportSet.inspectPrivateRoots"},
			"indexedImportLocked":              {"xfsVolumeManager.indexedImportLocked", "xfsVolumeManager.recordedImportName", "xfsVolumeManager.checkLiveImport"},
			"recordedImportName":               {"xfsVolumeManager.recordedImportName", "xfsVolumeManager.openRecordedPair", "selectedStage.inspectRecordedStage", "privateImportSet.ReservePrivateSet"},
			"openRecordedPair":                 {"selectedStage.inspectRecordedStage", "xfsVolumeManager.openRecordedPair", "privateImportSet.inspectPrivateRoots"},
			"openRecordedMarker":               {"importFiles.openRecordedMarker", "xfsVolumeManager.openRecordedPair"},
			"importIdentity{}":                 {"xfsVolumeManager.inspectPinnedImport", "xfsVolumeManager.openRecordedPair", "privateImportSet.ReservePrivateSet"},
			"directoryName":                    {"type importIdentity", "xfsVolumeManager.inspectPinnedImport", "xfsVolumeManager.inspectImportObjects", "selectedStage.inspectRecordedStage", "xfsVolumeManager.openRecordedPair", "privateImportSet.ReservePrivateSet", "privateImportSet.inspectPrivateSet", "privateRootIDs"},
			"directoryID":                      {"type importIdentity", "xfsVolumeManager.inspectPinnedImport", "xfsVolumeManager.inspectImportObjects", "selectedStage.inspectRecordedStage", "xfsVolumeManager.openRecordedPair", "privateImportSet.ReservePrivateSet", "privateImportSet.inspectPrivateSet", "privateImportSet.inspectPrivateRoots", "privateRootIDs"},
			"importMarkerInode":                {"type importIdentity", "xfsVolumeManager.inspectPinnedImport", "xfsVolumeManager.inspectImportObjects", "selectedStage.inspectRecordedStage", "xfsVolumeManager.openRecordedPair", "privateImportSet.ReservePrivateSet", "privateRootIDs"},
			"RecordedImport":                   {"type selectedStage", "recordedStorage.selectRecordedStage", "type recordedJournal", "storageInspection.checkRecordedStage"},
			"RecordedRetainedImport":           {},
			"RecordedBoundImport":              {},
			"ReconcileRetainedReader":          {},
			"ReconcileBoundReader":             {},
			"CheckRecordedImport":              {"type recordedJournal", "recordedStorage.selectRecordedStage"},
			"PrivateImportReceipt":             {},
			"DrainedImport":                    {},
			"ValidateTransfer":                 {"planTransfer"},
			"selectInstance":                   {"transferPlan.selectInstance", "retainedReservation.measureSource", "newExportReader", "importPreparer.receiveAndRecord", "importPreparer.pinnedReceiver", "recordedStorage.selectRecordedStage", "privateImportSet.ReservePrivateSet"},
			"planTransfer":                     {"planTransfer"},
			"InodesPerSKU":                     {"Config.MigrationSizingResolver", "planMigrationVolumes"},
			"planMigrationVolumes":             {"planMigrationVolumes", "planTransfer"},
			"scannedVolumeMount":               {"type xfsVolumeManager", "xfsVolumeManager.loadProjectIDs", "xfsVolumeManager.syncRecoveredNamespace", "xfsVolumeManager.sameTransferMount", "xfsImportWork.currentImport", "xfsImportWork.reserveImportProject", "xfsVolumeManager.sourceProject", "retainedReservation.writerInventory", "newExportReader", "storageInspection.syncPinnedImport", "privateImportSet.inspectPrivateSet", "xfsVolumeManager.openTransferDevice"},
			"scannedVolumeRoot":                {"type xfsVolumeManager", "xfsVolumeManager.loadProjectIDs", "xfsVolumeManager.syncRecoveredNamespace", "xfsImportWork.currentImport", "xfsImportWork.reserveImportProject", "xfsVolumeManager.sourceProject", "retainedReservation.writerInventory", "newExportReader", "storageInspection.syncPinnedImport", "privateImportSet.ReservePrivateSet", "privateImportSet.inspectPrivateSet", "xfsVolumeManager.openTransferDevice"},
			"scanXFSImports":                   {"xfsVolumeManager.loadProjectIDs", "scanXFSImports"},
			"parseXFSImportName":               {"parseXFSImportName", "scanXFSImports", "newXFSImportName"},
			"newXFSImportName":                 {"newXFSImportName", "xfsImportWork.reserveImportProject", "xfsVolumeManager.indexedImportLocked"},
			"xfsImportPrefix":                  {"declaration xfsImportPrefix", "newXFSImportName", "parseXFSImportName", "scanXFSImports", "importAllocation"},
			importNamespaceLiteral:             {"declaration xfsImportPrefix"},
			"xfsImportName{}":                  {"parseXFSImportName", "xfsVolumeManager.recordedImportName"},
			"importEntry":                      {"type xfsImportName", "parseXFSImportName", "xfsImportName.value", "xfsImportWork.makeStage", "allocatedImport.checkStageRoot", "xfsVolumeManager.inspectImportObjects"},
			"importID":                         {"type xfsImportName", "parseXFSImportName", "scanXFSImports", "allocatedImport.setImportQuota", "allocatedImport.checkRootProject", "allocatedImport.configureImport", "allocatedImport.checkImportMarker", "xfsVolumeManager.checkLiveImport", "allocatedImport.tagImport", "allocatedImport.writeImportMarker", "xfsImportName.confirmImportMarker", "xfsVolumeManager.inspectImportObjects", "xfsVolumeManager.sourceProject", "xfsVolumeManager.prepareImport", "xfsVolumeManager.indexedImportLocked", "selectedStage.inspectRecordedStage", "privateImportSet.ReservePrivateSet"},
			"attemptHash":                      {"type xfsImportName", "parseXFSImportName", "scanXFSImports", "xfsVolumeManager.checkLiveImport", "xfsVolumeManager.indexedImportLocked", "xfsVolumeManager.recordedImportName"},
			"importAllocation":                 {"importAllocation", "scanXFSImports", "xfsImportWork.reserveImportProject", "xfsVolumeManager.indexedImportLocked"},
			"importNames":                      {"type xfsVolumeManager", "xfsVolumeManager.loadProjectIDs", "xfsVolumeManager.RequireNoInterruptedVolumeMutations", "xfsVolumeManager.RequireNoUnheldVolumeMutations", "xfsImportWork.currentImport", "xfsImportWork.reserveImportProject", "xfsVolumeManager.indexedImportLocked", "xfsVolumeManager.sourceProject", "xfsVolumeManager.recordedImportName"},
			"syncRecoveredNamespace":           {"xfsVolumeManager.RecoverInterruptedVolumeMutations", "xfsVolumeManager.syncRecoveredNamespace"},
			"ProveRetention":                   {"Backend.classifyClosePhysical"},
			"ProtectedVolumeNames":             {"Backend.retainProtectedVolumes", "storageMutations.requireProtectedRename", "storageMutations.requireProtectedDestroy"},
			"retainProtectedVolumes":           {"Backend.retainProtectedVolumes", "Backend.doClosePhysical"},
			"requireProtectedDestroy":          {"storageMutations.requireProtectedDestroy", "storageMutations.destroyVolume"},
			"requireProtectedRename":           {"storageMutations.requireProtectedRename", "storageMutations.renameVolume"},
			"resolveResourceProfilesForConfig": {"resolveResourceProfilesForConfig", "Backend.resolveResourceProfiles", "Config.MigrationSizingResolver"},
		},
		violation: `package docker
func repriceOnRestart() {
    var _ importDelivery
    _=x.SealRecordedSet
    _=x.PrivateImportSeal
    _=x.PrivateSetStorage
    _=x.PrivateInventory
    _=x.PrivateReservationCheck
    _=x.inspectPrivateRoots
    _=x.CheckPrivateReservations
    _=x.PrivateMember
    _=x.PrivateCount
    _=x.RetainedImportSeal
    _=x.BoundImportSeal
    _=x.sealRecordedSet
    _=x.sealPrivate
    _=privateImportSet{}
    _=privateImportMember{}
    _=x.privateSealReply
    _=x.privateRootIDs
    _=x.releasePrivateSet
    _=x.ReservePrivateSet
    _=x.ComparePrivateMember
    _=x.CheckPrivateSet
    _=x.hasPrivateSet
    _=x.checkPrivateOwner
    _=x.inspectPrivateSet
    _=x.excludePrivateMounts
    _=x.sealInstance
    _=x.sealIdentity
    _=x.sealParent
    _=x.sealRoots
    _=x.sealMembers
    _=x.sealCompared
    _=x.sealAccess
    _=x.sealWriters
    _=x.sealSettlement
    _=x.sealInspection
    _=x.sealPlan
    _=x.releaseLayout
    _=x.DescribeTransferLayout
    _=x.LayoutImage
    _=x.TransferLayout
    _=x.EncodedBytes
    _=x.saveRecordedLayout
    _=x.persistLayout
    _=x.SaveImportSnapshot
    _=x.ReadImportSnapshot
    _=x.ReplaysSeal
    _=x.MatchesSealedBooking
    _=x.ManifestSHA256
    _=x.ClosesTransfer
    _=x.ImportSnapshot
    _=importDelivery{}
    _=x.deliveryView
    _=x.receiveAndSync
    _=x.SyncedStage
    _=x.receiveImport
    _=x.inspectLockedImport
    _=x.syncPinnedImport
    _=x.WithStageSync
    _=x.StageSync
    _=x.CheckStageSync
    _=x.stampImportRoot
    _=x.UtimesNanoAt
    _=x.SyscallConn
    _=x.Syncfs
    _=x.Fsync
    _=x.Fdatasync
    _=x.Sync
    _=x.senderFor
    _=x.SendRetained
    _=x.SendPermit
    _=x.SourceSender
    _=x.SentSource
    _=x.PublishedSource
    _=x.receiverFor
    _=x.importShutdown
    _=x.withAdapterLifetime
    _=x.withAdapterScope
    _=x.adapterWork
    _=x.checkAdapterLifetime
    _=x.receivePrivate
    _=x.ReceivePermit
    _=x.ReceivePrivate
    _=x.StageReceiver
    _=x.ReceivedStage
    _=x.ComparedStage
    _=x.observeImport
    _=x.checkHeldImport
    _=transferParent{}
    _=x.openTransferDevice
    _=x.openTransferParent
    _=x.closeTransferParent
    _=x.currentTransferParent
    _=x.transferManager
    _=x.transferRoot
    _=x.transferWitness
    _=x.transferDevice
    _=x.importBase
    _=x.sameTransferMount
    _=x.pinTransferParent
    _=x.pinnedMountID
    _=statxMountID
    _=statxPathMountID
    _=pathMountID
    _=capabilityMountID
    _=consistentMountID
    _=classifyStatxMount
    _=mountIDFromStatx
    _=transferMountMask
    _=x.RunSender
    _=x.RunReceiver
    _=x.WithSender
    _=x.SendSource
    _=x.CheckSentSource
    _=x.WithReceiver
    _=x.ReceiveStage
    _=x.Preparation
    _=x.withSourcePin
    var _ sys.SourcePin
    var _ usePinnedSource
    _=x.exportCheck
    _=pinnedExport{}
    _=retainedCheck{}
    _=sys.PinSource
    _=x.inspectionLock
    _=x.inspectionClosing
    _=x.exportBinding
    _=x.sourceObservation
    _=x.sourceLocal
    _=x.refreshSource
    _=sys.CheckRetainedExport
    _=x.finishInspection
    _=x.inspectRetainedFiles
    _=x.newExportReader
    _=exportReader{}
    _=sourceSurvey{}
    _=sys.WithSource
    _=x.inspectRetained
    _=x.sourceGuard
    _=x.sourceStore
    _=x.sourceDevice
    _=x.surveyTransfer
    _=x.surveyBackend
    _=x.checkSurvey
    _=x.withStoppedExport
    _=x.sendStoppedExport
    _=x.reserveStoppedExport
    _=sys.CheckReservations
    _=writerMountIdentity{}
    _=writerInventory{}
    _=retainedWriterRoot{}
    _=x.rootsByName
    _=x.dataMount
    _=x.dataDevice
    _=x.physicalIDs
    _=x.retainedPath
    _=x.canonicalPath
    _=x.physicalRoot
    _=x.checkWriters
    _=x.checkWriterMount
    _=x.formerSource
    _=x.inspectWriterMount
    _=x.coversRetainedVolumes
    _=x.lastStoppedRead
    _=x.followsStoppedRead
    _=x.stillReserved


    _=retainedReservation{}
    _=x.retainedManager
    _=x.reservedRoots
    _=x.inspectGrant
    _=retainedFiles{}
    _=x.filesLock
    _=x.stoppedDirectory
    _=x.stoppedReadErr
    _=x.stoppedMarker
    _=x.retainedIdentity
    _=x.sourceMarker
    _=x.sourceQuota
    _=retainedObservation{}
    _=heldExport{}
    _=x.selectedSource
    _=x.sourceFiles
    _=x.sourceFacts
    _=x.sourceReservation
    _=x.releaseSourceFiles
    _=x.sourceProject
    _=x.openSourceFiles
    _=x.stoppedUsage
    _=x.inspectSourceFiles
    _=x.recheckSourceFiles
    _=x.measureSource
    _=x.checkProjectMarker
    _=x.pinLock
    _=x.pinsReturned
    _=x.whilePinned
    _=x.refreshBackend
    _=sys.StagePin
    _=sys.PinStage
    _=x.stageBinding
    _=x.importInspection
    _=storageInspection{}
    _=x.stageManager
    _=x.stillLocal
    _=sys.CheckEmptyImport
    _=sys.HoldDeliveredImport
    _=sys.holdForJournal
    _=sys.holdDelivery
    _=sys.withImportFiles
    _=sys.pinnedReceiver
    _=sys.receiveAndRecord
    _=sys.ReceiveAndRecord
    _=sys.AssignedScope
    _=sys.RequestImportDrain
    _=sys.ImportReceiver
    _=sys.plannedReceiver
    _=sys.assignedReceiver
    _=sys.receiverPlan
    _=sys.DrainPrivateImport
    _=sys.ReceiverOn
    _=sys.CommitPrivateImport
    _=sys.CheckDeliveredImport
    _=x.inspectStorage
    _=x.inspectPinnedImport
    _=x.ownedImportRoot
    var _ heldImport
    _=x.checkImportEntries
    _=heldImport{}
    _=x.setupFacts
    _=x.importFiles
    _=x.pendingFiles
    _=x.heldMarker
    _=x.heldDirectory
    _=x.unusedImportFiles
    _=x.releaseImportFiles
    _=x.checkLiveImport
    _=x.confirmImportMarker
    _=x.holdCreatedImport
    _=x.containsProjectID
    _=x.confirmFreshImport
    _=sys.StageReceipt
    _=x.setupReceipt

    _=x.importPreparer
    _=importPreparer{}
    _=x.preparePrivate
    _=x.prepareStage
    _=x.newImportPreparer
    _=x.StagePermit
    _=x.StageGuard
    _=x.WithStage
    _=x.prepareImport
    _=x.freshImport
    _=freshImport{}
    _=x.freshRoot
    _=x.freshName
    _=x.freshMarker
    _=x.xfsImportWork
    _=xfsImportWork{}
    _=x.liveImports
    _=x.selectedImport
    _=x.recheckGrant
    _=x.currentImport
    _=x.importProjectOccupied
    _=x.reserveImportProject
    _=x.makeStage
    _=x.checkAllocation
    _=x.allocatedImport
    _=allocatedImport{}
    _=x.stageWork
    _=x.allocatedName
    _=x.allocatedRoot
    _=x.allocatedDirectory
    _=x.allocatedIdentity
    _=x.importEntryStat
    _=x.privateImportRoot
    _=x.checkStageRoot
    _=x.checkInitialEntries
    _=x.xfsSetImportLimits
    _=x.xfsImportMask
    _=x.importLimits
    _=x.matchesLimits
    _=x.setImportQuota
    _=x.neutralImportDirectory
    _=x.checkRootProject
    _=x.tagImport
    _=x.writeImportMarker
    _=x.pinnedImportMarker
    _=x.linuxFSIOCFSSetXAttr
    _=x.configureImport
    _=x.checkImportMarker
    _=unix.SYS_QUOTACTL_FD
    _=readImportQuota
    _=v.checkImportQuota
    _=linuxProjectQuota{}
    _=linuxQuotaState{}
    _=errAbsentProject
    _=xfsGetProject
    _=xfsGetQuotaState
    _=transferPlan{}
    _=plannedInstance{}
    _=p.plannedSource
    _=p.plannedLayout
    _=p.instanceScope
    _=p.instanceVolume
    _=x.durableCount
    _=x.StageLayout
    _=x.RecordedStageFacts
    _=x.CheckRecordedStage
    _=x.selectRecordedStage
    _=selectedStage{}
    _=x.stageOwner
    _=x.stageEntry
    _=x.stagePlan
    _=x.checkRecordedStage
    _=x.inspectRecordedStage
    _=x.forRecordedImport
    _=recordedStorage{}
    _=x.stageJournal
    _=x.stagePeer
    _=x.compareSet
    _=x.plannedReader
    _=x.readerPlan
    _=x.assignedReader
    _=x.withRecordedReader
    _=x.recheckRecordedSet
    _=x.RecordedComparison
    _=x.RecheckRecordedSet
    _=x.recheckRecordedStage
    _=x.RecordedReader
    _=x.Observation
    _=x.AnswersReader
    _=x.RecheckRecordedImport
    _=x.ReaderOn
    _=x.inspectImportObjects
    _=x.indexedImportLocked
    _=x.recordedImportName
    _=x.openRecordedPair
    _=x.openRecordedMarker
    _=importIdentity{}
    _=x.directoryName
    _=x.directoryID
    _=x.importMarkerInode
    _=x.RecordedImport
    _=x.RecordedRetainedImport
    _=x.RecordedBoundImport
    _=x.ReconcileRetainedReader
    _=x.ReconcileBoundReader
    _=x.CheckRecordedImport
    _=x.PrivateImportReceipt
    _=x.DrainedImport
    _=q.ValidateTransfer
    _=p.selectInstance
    _=planTransfer
    _=planMigrationVolumes
    _=sizing.InodesPerSKU
    _=x.scannedVolumeRoot
    _=x.scannedVolumeMount
    _=scanXFSImports
    _=parseXFSImportName
    _=newXFSImportName
    _=xfsImportPrefix
    _=".fred-xfs-import-"
    _=xfsImportName{}
    _=n.importEntry
    _=n.importID
    _=n.attemptHash
    _=importAllocation
    _=x.importNames
    _=x.syncRecoveredNamespace
    _=resolveResourceProfilesForConfig
    _=settlement.ProveRetention
    _=settlement.ProtectedVolumeNames
    _=b.retainProtectedVolumes
    _=mutations.requireProtectedDestroy
    _=mutations.requireProtectedRename
}`,
	},
	{
		dir: "internal/migration",
		allowed: map[string][]string{
			"CloseExports{}":                  {"Verifier.VerifyCloseExports"},
			"closeExports":                    {"type CloseExports", "Verifier.VerifyCloseExports", "Authority.CloseExports"},
			"DrainExport{}":                   {"Verifier.VerifyDrainExport"},
			"DrainImport{}":                   {"Verifier.VerifyDrainImport"},
			"drainExport":                     {"type DrainExport", "Verifier.VerifyDrainExport", "Authority.DrainExport"},
			"drainImport":                     {"type DrainImport", "Verifier.VerifyDrainImport", "Authority.DrainImport"},
			"RetireExport{}":                  {"Verifier.VerifyRetireExport"},
			"RetireImport{}":                  {"Verifier.VerifyRetireImport"},
			"retireExport":                    {"type RetireExport", "Verifier.VerifyRetireExport", "Authority.RetireExport"},
			"retireImport":                    {"type RetireImport", "Verifier.VerifyRetireImport", "Authority.RetireImport"},
			"ImportGrant{}":                   {"Verifier.VerifyImport"},
			"ExportGrant{}":                   {"Verifier.VerifyExport"},
			"authenticatedTransfer":           {"type authenticatedTransfer", "type ImportGrant", "type ExportGrant", "type RetireExport", "type RetireImport", "Verifier.verifyTransfer", "Authority.acceptTransfer", "type DrainExport", "type DrainImport", "type CloseExports"},
			"verifyTransfer":                  {"Verifier.verifyTransfer", "Verifier.VerifyExport", "Verifier.VerifyImport", "Verifier.VerifyRetireExport", "Verifier.VerifyRetireImport", "Verifier.VerifyDrainExport", "Verifier.VerifyDrainImport", "Verifier.VerifyCloseExports"},
			"authorizeExport":                 {"type ExportGrant", "Verifier.VerifyExport", "Authority.Export"},
			"authorizeImport":                 {"type ImportGrant", "Verifier.VerifyImport", "Authority.Import"},
			"BindDestination{}":               {"Verifier.VerifyBindDestination"},
			"bindDestinationIssuer":           {"type BindDestination", "Verifier.VerifyBindDestination", "Authority.BindDestination"},
			"bindDestinationExpiry":           {"type BindDestination", "Verifier.VerifyBindDestination", "Authority.BindDestination"},
			"destinationStop":                 {"type BindDestination", "Verifier.VerifyBindDestination", "Authority.BindDestination"},
			"authenticatedRunningDestination": {"type authenticatedRunningDestination", "type ReserveRunningDestination", "type AbortRunningDestination", "Verifier.verifyRunningDestination", "Authority.acceptRunningDestination"},
			"verifyRunningDestination":        {"Verifier.verifyRunningDestination", "Verifier.VerifyReserveRunningDestination", "Verifier.VerifyAbortRunningDestination"},
			"reserveLive":                     {"type ReserveRunningDestination", "Verifier.VerifyReserveRunningDestination", "Authority.ReserveRunningDestination"},
			"cancelLive":                      {"type AbortRunningDestination", "Verifier.VerifyAbortRunningDestination", "Authority.AbortRunningDestination"},
			"ReserveRunningDestination{}":     {"Verifier.VerifyReserveRunningDestination"},
			"AbortRunningDestination{}":       {"Verifier.VerifyAbortRunningDestination"},
			"BindStopped{}":                   {"Verifier.VerifyBindStopped"},
			"bindStoppedIssuer":               {"type BindStopped", "Verifier.VerifyBindStopped", "Authority.BindStopped"},
			"bindStoppedExpiry":               {"type BindStopped", "Verifier.VerifyBindStopped", "Authority.BindStopped"},
			"stoppedSource":                   {"type BindStopped", "Verifier.VerifyBindStopped", "Authority.BindStopped"},
			"authenticatedSource":             {"Verifier.verifySource", "Authority.accept", "type PinRetained", "type AbortSource", "type authenticatedSource"},
			"pin":                             {"type PinRetained", "Verifier.VerifyPin", "Authority.Pin"},
			"abort":                           {"type AbortSource", "Verifier.VerifyAbortSource", "Authority.Abort"},
			"verifySource":                    {"Verifier.verifySource", "Verifier.VerifyPin", "Verifier.VerifyAbortSource"},
			"authenticatedDestination":        {"type authenticatedDestination", "type ReserveDestination", "type AbortDestination", "Verifier.verifyDestination", "Authority.acceptDestination"},
			"verifyDestination":               {"Verifier.verifyDestination", "Verifier.VerifyReserve", "Verifier.VerifyAbortDestination"},
			"verifyEnvelope":                  {"Verifier.verifyEnvelope", "Verifier.verifySource", "Verifier.verifyDestination", "Verifier.verifyRunning", "Verifier.verifyClose", "Verifier.VerifyBindStopped", "Verifier.verifyRunningDestination", "Verifier.VerifyBindDestination", "Verifier.verifyTransfer"},
			"reserve":                         {"type ReserveDestination", "Verifier.VerifyReserve", "Authority.Reserve"},
			"authenticatedRunning":            {"type authenticatedRunning", "type PinRunning", "type AbortRunning", "Verifier.verifyRunning", "Authority.acceptRunning"},
			"authenticatedClose":              {"type authenticatedClose", "type ArmClose", "type ExcludeClose", "Verifier.verifyClose", "Authority.acceptClose"},
			"verifyRunning":                   {"Verifier.verifyRunning", "Verifier.VerifyPinRunning", "Verifier.VerifyAbortRunning"},
			"verifyClose":                     {"Verifier.verifyClose", "Verifier.VerifyArmClose", "Verifier.VerifyExcludeClose"},
			"protectRunning":                  {"type PinRunning", "Verifier.VerifyPinRunning", "Authority.PinRunning"},
			"cancelRunning":                   {"type AbortRunning", "Verifier.VerifyAbortRunning", "Authority.AbortRunning"},
			"armClose":                        {"type ArmClose", "Verifier.VerifyArmClose", "Authority.ArmClose"},
			"excludeClose":                    {"type ExcludeClose", "Verifier.VerifyExcludeClose", "Authority.ExcludeClose"},
			"cancelBooking":                   {"type AbortDestination", "Verifier.VerifyAbortDestination", "Authority.AbortDestination"},
		},
		violation: `package migration
func bypass(v Verifier,a AbortSource) {
    _=CloseExports{closeExports:DrainExport{}.drainExport}
    _=DrainExport{drainExport:RetireExport{}.retireExport}
    _=DrainImport{drainImport:DrainExport{}.drainExport}
    p:=PinRetained{pin:a.abort}
    _=authenticatedSource{}
    _=ExportGrant{authorizeExport:ImportGrant{}.authorizeImport}
    _=ImportGrant{authenticatedTransfer{}}
    _=RetireExport{retireExport:ExportGrant{}.authorizeExport}
    _=RetireImport{retireImport:RetireExport{}.retireExport}
    _=v.verifyTransfer
    _=BindDestination{destinationStop:fake,bindDestinationIssuer:i,bindDestinationExpiry:later}
    _=BindDestination{i,fake,later}
    _=authenticatedRunningDestination{}
    _=v.verifyRunningDestination
    _=ReserveRunningDestination{reserveLive:AbortRunningDestination{}.cancelLive}
    _=BindStopped{bindStoppedIssuer:fake,bindStoppedExpiry:later,stoppedSource:source}
    _=BindStopped{fake,source,later}
    _=v.verifySource
    _=p
    _=v.verifyDestination
    _=v.verifyEnvelope
    _=authenticatedRunning{}
    _=authenticatedClose{}
    _=v.verifyRunning
    _=v.verifyClose
    _=PinRunning{protectRunning:AbortRunning{}.cancelRunning}
    _=ExcludeClose{excludeClose:ArmClose{}.armClose}
    _=authenticatedDestination{}
    _=ReserveDestination{reserve:AbortDestination{}.cancelBooking}
}`,
	},
	{
		dir: "internal/backend/shared",
		allowed: map[string][]string{
			"workerExportClosed":   {"declaration workerExportClosed", "epochCheckpoint.closeExportSet", "epochCheckpoint.workerSettled", "epochCheckpoint.next", "epochCheckpoint.retireUnused", "epochJournal.validWorker", "epochJournal.requirePreviousWorker", "migrationSourceRecord.requireExportAdvance", "CloseSettlement.CloseExports"},
			"requireExportAdvance": {"migrationSourceRecord.requireExportAdvance", "migrationSourceRecord.encodeExportEpoch"},
			"closeExportSet":       {"epochCheckpoint.closeExportSet", "CloseSettlement.CloseExports"},
			"ClosedExportSet{}":    {"CloseSettlement.CloseExports"},
			"ClosesTransfer":       {"ClosedExportSet.ClosesTransfer"},
			"transferPosition":     {"type transferPosition", "epochCheckpoint.transferPosition", "transferPosition.matchesTransfer", "type ClosedExportSet", "type PrivateImportSeal", "epochCheckpoint.closeExportSet", "destinationRecord.privateSeal", "CloseSettlement.CloseExports"},
			"matchesTransfer":      {"transferPosition.matchesTransfer", "epochCheckpoint.closeExportSet", "ClosedExportSet.ClosesTransfer", "ImportSnapshot.ManifestSHA256"},
			"sealPosition":         {"type PrivateImportSeal", "destinationRecord.privateSeal", "ImportSnapshot.ManifestSHA256", "ImportSnapshot.MatchesSealedBooking"},
			"issuedSnapshot":       {"ImportSnapshot.issuedSnapshot", "ImportSnapshot.MatchesSealedBooking", "ImportSnapshot.ManifestSHA256", "ImportSnapshot.ReplaysSeal"},
			"MatchesSealedBooking": {"ImportSnapshot.MatchesSealedBooking"},
			"ManifestSHA256":       {"ImportSnapshot.ManifestSHA256"},
			"closingStore":         {"type ClosedExportSet", "CloseSettlement.CloseExports", "ClosedExportSet.ClosesTransfer"},
			"closingChecksum":      {"type ClosedExportSet", "CloseSettlement.CloseExports", "ClosedExportSet.ClosesTransfer"},
			"finalExport":          {"type ClosedExportSet", "CloseSettlement.CloseExports", "ClosedExportSet.ClosesTransfer"},
			"CloseExports":         {"CloseSettlement.CloseExports"},
			"CapturedInodes":       {"StageGuard.PinStage"},
			"earlierMembers":       {"type importLaunch", "workerGuard.claimImport", "importLaunch.checkStageBorrow", "preparedImport.withImportOwner", "StageGuard.PinStage", "PairedImport.RunReceiver"},
			"sameMembers":          {"RetentionStore.importClaimAt", "receivedPrefix.sameMembers"},
			"distinctStage":        {"receivedPrefix.distinctStage", "StageGuard.PinStage", "PairedImport.RunReceiver"},
			"destinationFrozen":    {"declaration destinationFrozen", "destinationRecord.hasPrivateSeal", "destinationRecord.validate", "destinationRecord.encodeSnapshot", "destinationRecord.encodeImportEpoch", "RetentionStore.BindRunningDestination", "RetentionStore.SaveImportSnapshot", "RetentionStore.ReadImportSnapshot"},
			"hasPrivateSeal":       {"destinationRecord.active", "destinationRecord.validate", "destinationRecord.decodeImportEpoch", "destinationRecord.bindingCohort", "destinationRecord.recordedAt", "destinationRecord.completeReaderSet", "destinationRecord.privateSeal", "destinationRecord.encodeImportEpoch", "destinationRecord.hasPrivateSeal", "RetentionStore.abortBooking"},
			"FrozenLayout":         {"type destinationRecord", "destinationRecord.validate", "destinationRecord.encodeImportEpoch", "destinationRecord.growth", "destinationRecord.validateSnapshot", "destinationRecord.encodeSnapshot", "RetentionStore.ReadImportSnapshot", "RetentionStore.SaveImportSnapshot"},
			"snapshotting":         {"type destinationRecord", "destinationRecord.encodeImportEpoch", "destinationRecord.encodeSnapshot", "RetentionStore.SaveImportSnapshot"},
			"validateSnapshot":     {"destinationRecord.validateSnapshot", "destinationRecord.validate", "RetentionStore.SaveImportSnapshot"},
			"encodeSnapshot":       {"destinationRecord.encodeSnapshot", "destinationRecord.encodeImportEpoch"},
			"matchesMembers":       {"transferLayoutV2.matchesMembers", "destinationRecord.validateSnapshot"},
			"ImportSnapshot{}":     {"RetentionStore.ReadImportSnapshot"},
			"snapshotSeal":         {"type ImportSnapshot", "RetentionStore.ReadImportSnapshot", "ImportSnapshot.ManifestSHA256", "ImportSnapshot.ReplaysSeal", "ImportSnapshot.issuedSnapshot", "ImportSnapshot.MatchesSealedBooking"},
			"ReplaysSeal":          {"ImportSnapshot.ReplaysSeal"},
			"snapshotManifest":     {"type ImportSnapshot", "RetentionStore.ReadImportSnapshot", "ImportSnapshot.ManifestSHA256", "ImportSnapshot.issuedSnapshot"},
			"SaveImportSnapshot":   {"RetentionStore.SaveImportSnapshot"},
			"ReadImportSnapshot":   {"RetentionStore.ReadImportSnapshot", "RetentionStore.SaveImportSnapshot"},

			"transferLayoutV2{}":     {"DescribeTransferLayout"},
			"TransferLayout{}":       {"DescribeTransferLayout"},
			"layoutBody":             {"type TransferLayout", "DescribeTransferLayout", "TransferLayout.Digest", "TransferLayout.EncodedBytes", "RetentionStore.SaveImportSnapshot"},
			"DescribeTransferLayout": {"DescribeTransferLayout"},

			"PrivateInventory{}":        {"RetentionStore.privateInventory"},
			"privatePrefix{}":           {"RetentionStore.privateInventory"},
			"inventoryPrefix":           {"type PrivateInventory", "PrivateInventory.PrivateCount", "PrivateInventory.PrivateMember", "RetentionStore.privateInventory", "CloseSettlement.CheckPrivateReservations"},
			"PrivateReservationCheck{}": {"CloseSettlement.CheckPrivateReservations"},
			"checkedInventory":          {"type PrivateReservationCheck", "CloseSettlement.CheckPrivateReservations", "RetentionStore.SealRecordedSet"},
			"checkedDevice":             {"type PrivateReservationCheck", "CloseSettlement.CheckPrivateReservations", "RetentionStore.SealRecordedSet"},
			"checkReservedRoots":        {"CloseSettlement.checkReservedRoots", "CloseSettlement.CheckPrivateReservations", "ExportGuard.CheckReservations"},
			"inventoryCheckpoint":       {"type PrivateInventory", "RetentionStore.privateInventory", "CloseSettlement.CheckPrivateReservations", "RetentionStore.SealRecordedSet"},
			"inventoryMembers":          {"type privatePrefix", "PrivateInventory.PrivateCount", "PrivateInventory.PrivateMember", "RetentionStore.privateInventory", "CloseSettlement.CheckPrivateReservations"},
			"PrivateMember":             {"PrivateInventory.PrivateMember"},
			"PrivateCount":              {"PrivateInventory.PrivateCount", "PrivateInventory.PrivateMember", "CloseSettlement.CheckPrivateReservations"},
			"ReservePrivateSet":         {"type PrivateSetStorage", "RetentionStore.SealRecordedSet"},
			"privateInventory":          {"RetentionStore.privateInventory", "RetentionStore.SealRecordedSet"},
			"CheckPrivateReservations":  {"CloseSettlement.CheckPrivateReservations"},
			"PrivateSetStorage":         {"type PrivateSetStorage", "RetentionStore.SealRecordedSet"},

			"sealTransition{}":      {"RetentionStore.compareRecordedSet", "destinationRecord.encodeImportEpoch", "destinationRecord.encodeSnapshot"},
			"sealing":               {"type destinationRecord", "RetentionStore.SealRecordedSet", "destinationRecord.encodeImportEpoch", "destinationRecord.encodePrivateSeal", "destinationRecord.encodeSnapshot"},
			"startRevision":         {"type sealTransition", "RetentionStore.compareRecordedSet", "sealTransition.matchesPass"},
			"priorCheckpoint":       {"type sealTransition", "RetentionStore.compareRecordedSet", "sealTransition.matchesPass", "RetentionStore.SealRecordedSet"},
			"destinationSealed":     {"declaration destinationSealed", "destinationRecord.encodeImportEpoch", "destinationRecord.encodePrivateSeal", "RetentionStore.BindRunningDestination", "RetentionStore.SealRecordedSet", "destinationRecord.hasPrivateSeal", "destinationRecord.encodeSnapshot", "RetentionStore.ReadImportSnapshot", "RetentionStore.SaveImportSnapshot"},
			"completeImportPrefix":  {"destinationRecord.completeImportPrefix", "destinationRecord.completeReaderSet", "destinationRecord.validatedSealOrigin", "sealTransition.matchesPass", "destinationRecord.validateSnapshot"},
			"validatedSealOrigin":   {"destinationRecord.validatedSealOrigin", "destinationRecord.validate", "RetentionStore.SaveImportSnapshot"},
			"matchesPass":           {"sealTransition.matchesPass", "destinationRecord.encodePrivateSeal", "RetentionStore.SealRecordedSet"},
			"replaceImportOwner":    {"destinationRecord.replaceImportOwner", "destinationRecord.encodePrivateSeal", "destinationRecord.encodeReaderChange", "destinationRecord.encodeSnapshot"},
			"encodePrivateSeal":     {"destinationRecord.encodePrivateSeal", "destinationRecord.encodeImportEpoch"},
			"bindingCohort":         {"destinationRecord.bindingCohort", "RetentionStore.BindRunningDestination", "RetentionStore.DestinationBinding", "RetentionStore.BoundImportSeal"},
			"compareRecordedSet":    {"RetentionStore.compareRecordedSet", "RetentionStore.RecheckRecordedSet", "RetentionStore.SealRecordedSet"},
			"privateSeal":           {"destinationRecord.privateSeal", "RetentionStore.SealRecordedSet", "RetentionStore.RetainedImportSeal", "RetentionStore.BoundImportSeal", "RetentionStore.ReadImportSnapshot", "RetentionStore.SaveImportSnapshot"},
			"PrivateImportSeal{}":   {"destinationRecord.privateSeal", "RetentionStore.RetainedImportSeal", "RetentionStore.BoundImportSeal", "destinationRecord.encodeImportEpoch"},
			"sealStore":             {"type PrivateImportSeal", "destinationRecord.privateSeal", "destinationRecord.encodeSnapshot", "RetentionStore.ReadImportSnapshot", "RetentionStore.SaveImportSnapshot", "ImportSnapshot.issuedSnapshot", "ImportSnapshot.MatchesSealedBooking"},
			"sealKey":               {"type PrivateImportSeal", "destinationRecord.privateSeal", "destinationRecord.encodeSnapshot", "RetentionStore.ReadImportSnapshot", "RetentionStore.SaveImportSnapshot", "ImportSnapshot.MatchesSealedBooking"},
			"sealFence":             {"type PrivateImportSeal", "destinationRecord.privateSeal", "destinationRecord.encodeSnapshot", "RetentionStore.ReadImportSnapshot", "RetentionStore.SaveImportSnapshot", "ImportSnapshot.MatchesSealedBooking"},
			"sealCheckpoint":        {"type PrivateImportSeal", "destinationRecord.privateSeal", "RetentionStore.SealRecordedSet", "destinationRecord.encodeSnapshot", "RetentionStore.SaveImportSnapshot", "ImportSnapshot.issuedSnapshot", "ImportSnapshot.MatchesSealedBooking"},
			"CheckPrivateSet":       {"type PrivateSetStorage", "RetentionStore.SealRecordedSet"},
			"ComparePrivateMember":  {"type PrivateSetStorage", "RetentionStore.SealRecordedSet"},
			"SealRecordedSet":       {"RetentionStore.SealRecordedSet"},
			"RetainedImportSeal":    {"RetentionStore.RetainedImportSeal"},
			"BoundImportSeal":       {"RetentionStore.BoundImportSeal"},
			"RecordedComparison{}":  {"RetentionStore.RecheckRecordedImport"},
			"comparedReading":       {"type RecordedComparison", "RetentionStore.RecheckRecordedImport", "RecordedComparison.AnswersReader"},
			"readerSequence{}":      {"RetentionStore.compareRecordedSet"},
			"sequenceOwner":         {"type readerSequence", "RetentionStore.compareRecordedSet"},
			"sequenceRevision":      {"type readerSequence", "RetentionStore.compareRecordedSet"},
			"recordedSequence":      {"type RecordedReader", "RetentionStore.compareRecordedSet", "RetentionStore.SealRecordedSet"},
			"completeReaderSet":     {"destinationRecord.completeReaderSet", "RetentionStore.compareRecordedSet", "destinationRecord.startReaderSet"},
			"startReaderSet":        {"destinationRecord.startReaderSet", "RetentionStore.compareRecordedSet", "RetentionStore.privateInventory"},
			"RecheckRecordedSet":    {"RetentionStore.RecheckRecordedSet"},
			"RecordedReader{}":      {"RecordedImport.ReaderOn"},
			"activeReader{}":        {"workerGuard.startRecordedCheck"},
			"readerObservation":     {"type RecordedReader", "RecordedImport.ReaderOn", "RecordedReader.Observation", "RetentionStore.RecheckRecordedImport", "RetentionStore.compareRecordedSet", "RetentionStore.SealRecordedSet"},
			"recheckGroup":          {"type RecordedReader", "RecordedImport.ReaderOn", "RetentionStore.RecheckRecordedImport"},
			"recheckDevice":         {"type RecordedReader", "RecordedImport.ReaderOn", "RetentionStore.RecheckRecordedImport"},
			"assignment":            {"type activeReader", "workerGuard.startRecordedCheck", "activeReader.currentReader", "activeReader.inspectReader", "activeReader.compareRecorded", "activeReader.CheckReaderClaim", "activeReader.verifyLocalMatch"},
			"committedReader":       {"type activeReader", "workerGuard.startRecordedCheck", "activeReader.currentReader", "activeReader.compareRecorded", "activeReader.CheckReaderClaim", "activeReader.verifyLocalMatch"},
			"localClaim":            {"type activeReader", "workerGuard.startRecordedCheck", "activeReader.CheckReaderClaim", "activeReader.compareRecorded", "activeReader.verifyLocalMatch"},
			"localRecord":           {"type activeReader", "workerGuard.startRecordedCheck", "activeReader.CheckReaderClaim", "activeReader.currentReader", "activeReader.verifyLocalMatch"},
			"inspectRecorded":       {"type activeReader", "workerGuard.startRecordedCheck", "activeReader.inspectReader"},
			"ReaderOn":              {"RecordedImport.ReaderOn"},
			"Observation":           {"RecordedReader.Observation"},
			"AnswersReader":         {"RecordedComparison.AnswersReader", "RetentionStore.compareRecordedSet"},
			"startRecordedCheck":    {"workerGuard.startRecordedCheck", "RetentionStore.RecheckRecordedImport"},
			"currentReader":         {"activeReader.currentReader", "activeReader.inspectReader"},
			"inspectReader":         {"activeReader.inspectReader", "activeReader.CheckReaderClaim", "activeReader.compareRecorded"},
			"verifyLocalMatch":      {"activeReader.verifyLocalMatch", "activeReader.compareRecorded"},
			"readerRefusal{}":       {"activeReader.CheckReaderClaim"},
			"inspectionErr":         {"type readerRefusal", "activeReader.CheckReaderClaim", "activeReader.compareRecorded"},
			"checkReaderStamp":      {"workerGuard.checkReaderStamp", "workerGuard.startRecordedCheck", "activeReader.verifyLocalMatch"},
			"compareRecorded":       {"activeReader.compareRecorded", "RetentionStore.RecheckRecordedImport"},
			"CheckReaderPins":       {"RetentionStore.RecheckRecordedImport"},
			"RecheckRecordedImport": {"RetentionStore.RecheckRecordedImport"},

			"StageSync{}":                     {"ReceivedStage.WithStageSync"},
			"syncLoan":                        {"type StageSync", "StageSync.CheckStageSync", "ReceivedStage.WithStageSync"},
			"stageSyncLoan{}":                 {"ReceivedStage.WithStageSync"},
			"loanLock":                        {"type stageSyncLoan", "StageSync.CheckStageSync", "stageSyncLoan.retireSyncLoan"},
			"loanClosing":                     {"type stageSyncLoan", "StageSync.CheckStageSync", "stageSyncLoan.retireSyncLoan"},
			"checkCompared":                   {"type stageSyncLoan", "StageSync.CheckStageSync", "stageSyncLoan.retireSyncLoan", "ReceivedStage.WithStageSync"},
			"retireSyncLoan":                  {"ReceivedStage.WithStageSync", "stageSyncLoan.retireSyncLoan"},
			"CheckStageSync":                  {"StageSync.CheckStageSync", "ReceivedStage.WithStageSync"},
			"WithStageSync":                   {"ReceivedStage.WithStageSync"},
			"stageSyncWindow{}":               {"ReceivePermit.WithReceiver"},
			"syncWindow":                      {"type receiveOpening", "ReceivePermit.WithReceiver", "ReceivedStage.WithStageSync"},
			"windowLock":                      {"type stageSyncWindow", "stageSyncWindow.closeSyncWindow", "ReceivedStage.WithStageSync"},
			"windowClosing":                   {"type stageSyncWindow", "ReceivedStage.WithStageSync", "stageSyncWindow.closeSyncWindow"},
			"windowPin":                       {"type stageSyncWindow", "ReceivedStage.WithStageSync", "stageSyncWindow.closeSyncWindow", "ReceivePermit.WithReceiver"},
			"syncAttempted":                   {"type stageSyncWindow", "ReceivedStage.WithStageSync"},
			"issuedSync":                      {"type stageSyncWindow", "stageSyncWindow.closeSyncWindow", "ReceivedStage.WithStageSync"},
			"closeSyncWindow":                 {"ReceivePermit.WithReceiver", "stageSyncWindow.closeSyncWindow"},
			"checkSyncOwner":                  {"ReceivedStage.WithStageSync", "ReceivedStage.checkSyncOwner"},
			"receivedStep":                    {"type ReceivedStage", "StageReceiver.ReceiveStage", "ReceivedStage.WithStageSync", "ReceivedStage.checkSyncOwner"},
			"RunSender":                       {"PairedExport.RunSender"},
			"RunReceiver":                     {"PairedImport.RunReceiver", "ImportReceiver.ReceiveAndRecord"},
			"workerLifetime":                  {"type workerLifetime", "type workerGuard", "withinWorkerDomain"},
			"workerLifetime{}":                {"withinWorkerDomain"},
			"checkStorageWork":                {"workerGuard.checkStorageWork", "sourceOpening.checkSourceContext", "attachedImport.checkAttachment", "importLaunch.attachStorage"},
			"domainContext":                   {"type workerGuard", "withinWorkerDomain", "workerGuard.storageWork", "workerGuard.checkStorageContext", "workerGuard.checkReaderEntry", "workerGuard.readerGroup"},
			"checkStorageContext":             {"workerGuard.checkStorageContext", "workerGuard.storageWork", "StagePermit.WithStage", "importLaunch.checkStageBorrow", "ExportPermit.borrowSource", "workerGuard.checkStorageWork", "ReceivePermit.WithReceiver", "activeReader.compareRecorded", "activeReader.currentReader", "activeReader.verifyLocalMatch", "workerGuard.startRecordedCheck", "workerGuard.checkReaderEntry", "workerGuard.readerGroup", "workerGuard.finishReaderWait", "workerGuard.checkReaderStamp"},
			"storageWork":                     {"workerGuard.storageWork", "SendPermit.WithSender", "ReceivePermit.WithReceiver"},
			"ReconcileExportWorker":           {"CloseSettlement.ReconcileExportWorker"},
			"drainExport":                     {"workerGuard.drainExport", "CloseSettlement.DrainExport", "CloseSettlement.ReconcileExportWorker"},
			"withinWorkerDomain":              {"withinWorkerDomain", "PairedExport.RunSender", "PairedImport.RunReceiver", "RetentionStore.DrainPrivateImport", "RetentionStore.reconcileReader", "RetentionStore.RecheckRecordedImport", "CloseSettlement.ReconcileExportWorker"},
			"claimExport":                     {"workerGuard.claimExport", "PairedExport.RunSender"},
			"claimImport":                     {"workerGuard.claimImport", "PairedImport.RunReceiver"},
			"ExportContext":                   {"PairedExport.RunSender"},
			"ImportContext":                   {"PairedImport.RunReceiver"},
			"CheckExportRun":                  {"PairedExport.RunSender"},
			"CheckImportRun":                  {"PairedImport.RunReceiver"},
			"checkAdapterReturn":              {"checkAdapterReturn", "PairedExport.RunSender", "PairedImport.RunReceiver", "ReceivedStage.checkSyncOwner", "ReceivePermit.WithReceiver"},
			"PublishedSource{}":               {"SendPermit.WithSender"},
			"publishedFor":                    {"type PublishedSource", "SendPermit.WithSender", "PairedExport.RunSender"},
			"publishedUntil":                  {"type PublishedSource", "SendPermit.WithSender", "PairedExport.RunSender"},
			"checkReturnDeadline":             {"checkReturnDeadline", "checkAdapterReturn", "ReceivePermit.WithReceiver"},
			"receivedUntil":                   {"type ReceivedStage", "StageReceiver.ReceiveStage", "ReceivePermit.WithReceiver", "ReceivedStage.checkSyncOwner"},
			"HoldDeliveredImport":             {"type stageStorage", "ReceivePermit.WithReceiver"},
			"AssignedScope":                   {"ImportReceiver.AssignedScope"},
			"ImportReceiver":                  {"type ImportReceiver", "PairedImport.ReceiverOn", "ImportReceiver.AssignedScope", "ImportReceiver.ReceiveAndRecord"},
			"RequestImportDrain":              {"type RequestImportDrain", "ImportReceiver.ReceiveAndRecord"},
			"ImportReceiver{}":                {"PairedImport.ReceiverOn"},
			"ReceiverOn":                      {"PairedImport.ReceiverOn"},
			"ReceiveAndRecord":                {"ImportReceiver.ReceiveAndRecord"},
			"receivePair":                     {"type ImportReceiver", "PairedImport.ReceiverOn", "ImportReceiver.AssignedScope", "ImportReceiver.ReceiveAndRecord"},
			"receiveGroup":                    {"type ImportReceiver", "PairedImport.ReceiverOn", "ImportReceiver.ReceiveAndRecord"},
			"receiveDevice":                   {"type ImportReceiver", "PairedImport.ReceiverOn", "ImportReceiver.ReceiveAndRecord"},
			"CommitPrivateImport":             {"RetentionStore.CommitPrivateImport", "ImportReceiver.ReceiveAndRecord"},
			"holdReceipt":                     {"type ComparedStage", "ReceivePermit.WithReceiver", "RetentionStore.CommitPrivateImport"},
			"receiptComparison":               {"type PrivateImportReceipt", "PairedImport.RunReceiver", "RetentionStore.CommitPrivateImport"},
			"comparedSetup":                   {"type ComparedStage", "ReceivePermit.WithReceiver", "PairedImport.RunReceiver"},
			"setupLayout":                     {"type setupBinding", "StageGuard.PinStage", "ReceivePermit.WithReceiver"},
			"comparedLayout":                  {"type ComparedStage", "ReceivePermit.WithReceiver", "PairedImport.RunReceiver", "RetentionStore.CommitPrivateImport"},
			"layoutLimit":                     {"type importLaunch", "workerGuard.claimImport", "StageGuard.PinStage", "PairedImport.RunReceiver"},
			"coversInstance":                  {"StageLayout.coversInstance", "StageGuard.PinStage", "PairedImport.RunReceiver"},
			"CheckRecordedStage":              {"RetentionStore.CheckRecordedStage"},
			"RecordedStageFacts{}":            {"RetentionStore.CheckRecordedStage", "PrivateInventory.PrivateMember"},
			"readerHold":                      {"type readerHold", "type epochCheckpoint", "type pendingReader", "readerHold.valid", "epochCheckpoint.epochSettled", "epochJournal.validWorker", "epochJournal.writeEpoch", "epochJournal.reconcileWorker", "destinationRecord.encodeImportEpoch", "destinationRecord.validReaderRevision", "destinationRecord.recordMember", "destinationRecord.readerAt", "workerGuard.readerGroup", "workerGuard.claimRecordedReader", "workerGuard.retireRecordedReader", "workerGuard.checkReaderStamp"},
			"ReaderRevision":                  {"type receivedPrefix", "destinationRecord.preserveReceived", "destinationRecord.validReaderRevision", "destinationRecord.encodeReaderChange", "destinationRecord.readerAt", "workerGuard.claimRecordedReader", "workerGuard.retireRecordedReader", "RetentionStore.compareRecordedSet", "destinationRecord.completeReaderSet", "destinationRecord.validatedSealOrigin", "sealTransition.matchesPass", "receivedPrefix.sameMembers", "destinationRecord.startReaderSet"},
			"Reading":                         {"type epochCheckpoint", "epochCheckpoint.epochSettled", "epochJournal.validWorker", "epochJournal.writeEpoch", "epochJournal.reconcileWorker", "destinationRecord.encodeImportEpoch", "destinationRecord.validReaderRevision", "destinationRecord.encodeReaderChange", "destinationRecord.recordMember", "destinationRecord.readerAt", "workerGuard.claimRecordedReader", "workerGuard.retireRecordedReader"},
			"DeviceMajor":                     {"type readerHold", "readerHold.valid", "workerGuard.readerGroup", "RetentionStore.reconcileReader"},
			"DeviceMinor":                     {"type readerHold", "workerGuard.readerGroup", "RetentionStore.reconcileReader"},
			"GroupSHA256":                     {"type readerHold", "readerHold.valid", "workerGuard.readerGroup", "activeReader.CheckReaderClaim", "workerGuard.checkReaderStamp"},
			"Ordinal":                         {"type readerHold", "readerHold.valid", "workerGuard.readerGroup", "destinationRecord.validReaderRevision", "destinationRecord.readerAt"},
			"workerSettled":                   {"epochCheckpoint.workerSettled", "epochCheckpoint.epochSettled", "epochJournal.validWorker", "destinationRecord.validReaderRevision", "destinationRecord.encodeReaderChange"},
			"epochBody":                       {"epochJournal.epochBody", "epochJournal.writeEpoch", "destinationRecord.replaceImportOwner"},
			"encodeReaderChange":              {"destinationRecord.encodeReaderChange", "destinationRecord.encodeImportEpoch"},
			"validReaderRevision":             {"destinationRecord.validReaderRevision", "destinationRecord.validateReceived", "destinationRecord.encodeReaderChange", "destinationRecord.readerAt", "destinationRecord.completeImportPrefix"},
			"pendingReader":                   {"type pendingReader", "destinationRecord.readerAt", "workerGuard.claimRecordedReader", "workerGuard.retireRecordedReader", "type activeReader"},
			"pendingReader{}":                 {"destinationRecord.readerAt"},
			"pendingStore":                    {"type pendingReader", "destinationRecord.readerAt", "workerGuard.retireRecordedReader", "activeReader.currentReader"},
			"pendingScope":                    {"type pendingReader", "destinationRecord.readerAt", "workerGuard.claimRecordedReader", "workerGuard.retireRecordedReader", "RetentionStore.reconcileReader", "activeReader.compareRecorded", "activeReader.currentReader", "workerGuard.startRecordedCheck"},
			"pendingHold":                     {"type pendingReader", "destinationRecord.readerAt", "workerGuard.claimRecordedReader", "workerGuard.retireRecordedReader", "RetentionStore.reconcileReader", "activeReader.CheckReaderClaim", "activeReader.verifyLocalMatch", "workerGuard.startRecordedCheck"},
			"pendingRevision":                 {"type pendingReader", "destinationRecord.readerAt", "workerGuard.claimRecordedReader"},
			"pendingChecksum":                 {"type pendingReader", "destinationRecord.readerAt", "workerGuard.startRecordedCheck"},
			"readerAt":                        {"destinationRecord.readerAt", "workerGuard.claimRecordedReader", "workerGuard.retireRecordedReader", "RetentionStore.reconcileReader", "activeReader.currentReader"},
			"checkReaderEntry":                {"workerGuard.checkReaderEntry", "workerGuard.finishReaderWait", "workerGuard.claimRecordedReader", "workerGuard.retireRecordedReader"},
			"finishReaderWait":                {"workerGuard.finishReaderWait", "workerGuard.claimRecordedReader", "workerGuard.retireRecordedReader", "activeReader.currentReader", "activeReader.inspectReader"},
			"readerGroup":                     {"workerGuard.readerGroup", "workerGuard.claimRecordedReader", "workerGuard.retireRecordedReader"},
			"claimRecordedReader":             {"workerGuard.claimRecordedReader", "workerGuard.startRecordedCheck"},
			"retireRecordedReader":            {"workerGuard.retireRecordedReader", "RetentionStore.reconcileReader", "activeReader.compareRecorded"},
			"RecordedImport{}":                {"destinationRecord.recordedAt"},
			"recordedStore":                   {"type RecordedImport", "destinationRecord.recordedAt", "RetentionStore.CheckRecordedImport", "workerGuard.claimRecordedReader", "RetentionStore.RecheckRecordedImport", "RetentionStore.compareRecordedSet", "RetentionStore.SealRecordedSet", "CloseSettlement.CheckPrivateReservations", "RetentionStore.privateInventory"},
			"recordedScope":                   {"type RecordedImport", "destinationRecord.recordedAt", "RetentionStore.CheckRecordedImport", "workerGuard.claimRecordedReader", "RetentionStore.compareRecordedSet", "RetentionStore.SealRecordedSet", "CloseSettlement.CheckPrivateReservations", "PrivateInventory.PrivateMember", "RetentionStore.privateInventory"},
			"recordedMember":                  {"type RecordedImport", "destinationRecord.recordedAt", "RetentionStore.CheckRecordedStage", "RetentionStore.RecheckRecordedImport", "workerGuard.startRecordedCheck", "CloseSettlement.CheckPrivateReservations", "PrivateInventory.PrivateMember"},
			"recordedDurable":                 {"type RecordedImport", "destinationRecord.recordedAt", "RetentionStore.CheckRecordedStage", "RetentionStore.RecheckRecordedImport", "CloseSettlement.CheckPrivateReservations", "PrivateInventory.PrivateMember"},
			"recordedChecksum":                {"type RecordedImport", "destinationRecord.recordedAt", "CloseSettlement.CheckPrivateReservations", "RetentionStore.privateInventory"},
			"recordedOwner":                   {"RetentionStore.recordedOwner", "RetentionStore.retainedRecordedOwner", "RetentionStore.boundRecordedOwner", "RetentionStore.CheckRecordedImport", "workerGuard.claimRecordedReader", "activeReader.currentReader", "RetentionStore.compareRecordedSet", "RetentionStore.SealRecordedSet", "RetentionStore.RetainedImportSeal", "RetentionStore.BoundImportSeal", "CloseSettlement.CheckPrivateReservations", "RetentionStore.privateInventory", "RetentionStore.ReadImportSnapshot"},
			"recordedAt":                      {"destinationRecord.recordedAt", "RetentionStore.RecordedRetainedImport", "RetentionStore.RecordedBoundImport", "RetentionStore.CheckRecordedImport", "workerGuard.claimRecordedReader", "RetentionStore.compareRecordedSet", "RetentionStore.privateInventory"},
			"RecordedRetainedImport":          {"RetentionStore.RecordedRetainedImport"},
			"RecordedBoundImport":             {"RetentionStore.RecordedBoundImport"},
			"retainedRecordedOwner":           {"RetentionStore.retainedRecordedOwner", "RetentionStore.RecordedRetainedImport", "RetentionStore.ReconcileRetainedReader"},
			"boundRecordedOwner":              {"RetentionStore.boundRecordedOwner", "RetentionStore.RecordedBoundImport", "RetentionStore.ReconcileBoundReader"},
			"ReconcileRetainedReader":         {"RetentionStore.ReconcileRetainedReader"},
			"ReconcileBoundReader":            {"RetentionStore.ReconcileBoundReader"},
			"reconcileReader":                 {"RetentionStore.reconcileReader", "RetentionStore.ReconcileRetainedReader", "RetentionStore.ReconcileBoundReader"},
			"CheckRecordedImport":             {"RetentionStore.CheckRecordedImport", "RetentionStore.CheckRecordedStage", "RetentionStore.RecheckRecordedImport"},
			"PrivateImportReceipt{}":          {"PairedImport.RunReceiver"},
			"receiptDevice":                   {"type PrivateImportReceipt", "PairedImport.RunReceiver", "RetentionStore.DrainPrivateImport"},
			"DrainedImport{}":                 {"RetentionStore.DrainPrivateImport"},
			"inspectedImport{}":               {"RetentionStore.CommitPrivateImport"},
			"inspectedDrain":                  {"type inspectedImport", "RetentionStore.recordPrivateImport", "RetentionStore.CommitPrivateImport"},
			"inspectionContext":               {"type inspectedImport", "RetentionStore.recordPrivateImport", "RetentionStore.CommitPrivateImport"},
			"recordPrivateImport":             {"RetentionStore.recordPrivateImport", "RetentionStore.CommitPrivateImport"},
			"recordMember":                    {"destinationRecord.recordMember", "RetentionStore.recordPrivateImport"},
			"drainedReceipt":                  {"type DrainedImport", "RetentionStore.DrainPrivateImport", "RetentionStore.recordPrivateImport", "RetentionStore.CommitPrivateImport"},
			"DrainPrivateImport":              {"RetentionStore.DrainPrivateImport", "ImportReceiver.ReceiveAndRecord"},
			"receiptStore":                    {"type PrivateImportReceipt", "PairedImport.RunReceiver", "RetentionStore.DrainPrivateImport", "RetentionStore.receiptOwner", "RetentionStore.recordPrivateImport", "RetentionStore.CommitPrivateImport", "ImportReceiver.ReceiveAndRecord"},
			"receiptScope":                    {"type PrivateImportReceipt", "PairedImport.RunReceiver", "RetentionStore.DrainPrivateImport", "RetentionStore.receiptOwner", "RetentionStore.recordPrivateImport", "destinationRecord.recordMember", "ImportReceiver.ReceiveAndRecord"},
			"receiptDomain":                   {"type PrivateImportReceipt", "PairedImport.RunReceiver", "RetentionStore.DrainPrivateImport", "destinationRecord.recordMember"},
			"receiptDurable":                  {"type PrivateImportReceipt", "PairedImport.RunReceiver", "destinationRecord.recordMember", "RetentionStore.CommitPrivateImport"},
			"receiptMember":                   {"type PrivateImportReceipt", "PairedImport.RunReceiver", "destinationRecord.recordMember", "RetentionStore.CommitPrivateImport"},
			"receiptOwner":                    {"RetentionStore.receiptOwner", "RetentionStore.DrainPrivateImport", "RetentionStore.recordPrivateImport"},
			"receivedMember{}":                {"PairedImport.RunReceiver"},
			"comparedUntil":                   {"type ComparedStage", "ReceivePermit.WithReceiver", "PairedImport.RunReceiver"},
			"Facts":                           {"PairedImport.RunReceiver"},
			"receivingStep{}":                 {"StageReceiver.ReceiveStage"},
			"stepOwner":                       {"type receivingStep", "receivingStep.CheckImportClaim", "StageReceiver.ReceiveStage"},
			"stepContext":                     {"type receivingStep", "receivingStep.CheckImportClaim", "StageReceiver.ReceiveStage"},
			"borrowSource":                    {"ExportPermit.WithSource", "SendPermit.WithSender", "ExportPermit.borrowSource"},
			"sendPermit":                      {"exportLaunch.sendPermit", "PairedExport.RunSender"},
			"SendPermit{}":                    {"exportLaunch.sendPermit"},
			"sourcePermit":                    {"type SendPermit", "exportLaunch.sendPermit", "SendPermit.WithSender", "PairedExport.RunSender"},
			"SourceSender{}":                  {"SendPermit.WithSender"},
			"sendingOpening":                  {"type SourceSender", "SendPermit.WithSender", "SourceSender.SendSource"},
			"SentSource{}":                    {"SourceSender.SendSource"},
			"sentOpening":                     {"type SentSource", "SourceSender.SendSource", "ExportGuard.CheckSentSource"},
			"sentDomain":                      {"type SentSource", "SourceSender.SendSource", "ExportGuard.CheckSentSource"},
			"WithSender":                      {"SendPermit.WithSender"},
			"SendSource":                      {"SourceSender.SendSource"},
			"CheckSentSource":                 {"SendPermit.WithSender", "ExportGuard.CheckSentSource"},
			"SendExport":                      {"SourceSender.SendSource"},
			"sourceWork":                      {"type sourceOpening", "ExportPermit.borrowSource", "SendPermit.WithSender", "SourceSender.SendSource", "sourceOpening.checkSourceContext", "ExportPermit.attachSource", "attachedExport.checkExportReturn"},
			"checkSourceContext":              {"sourceOpening.checkSourceContext", "ExportGuard.Check", "SendPermit.WithSender", "ExportPermit.attachSource", "attachedExport.CheckExportClaim", "attachedExport.checkExportReturn", "sourceBinding.attachedOpening", "sourceBinding.checkReturnedOwner", "sourceOpening.confirmSender"},
			"stopSend":                        {"type sourceOpening", "SendPermit.WithSender", "sourceOpening.retireSend"},
			"sendState":                       {"type sourceOpening", "sourceOpening.beginSend", "sourceOpening.retireSend"},
			"sendStarted":                     {"type sourceOpening", "sourceOpening.beginSend"},
			"sendRetiring":                    {"type sourceOpening", "sourceOpening.beginSend", "sourceOpening.retireSend"},
			"sendDone":                        {"type sourceOpening", "sourceOpening.beginSend", "sourceOpening.retireSend"},
			"beginSend":                       {"sourceOpening.beginSend", "SourceSender.SendSource"},
			"retireSend":                      {"sourceOpening.retireSend", "SendPermit.WithSender"},
			"confirmSender":                   {"sourceOpening.confirmSender", "sourceBinding.checkReturnedOwner", "ExportGuard.CheckSentSource"},
			"receivePermit":                   {"importLaunch.receivePermit", "PairedImport.RunReceiver"},
			"ReceivePermit{}":                 {"importLaunch.receivePermit"},
			"setupPermit":                     {"type ReceivePermit", "importLaunch.receivePermit", "ReceivePermit.Preparation", "ReceivePermit.WithReceiver", "PairedImport.RunReceiver"},
			"Preparation":                     {"ReceivePermit.Preparation"},
			"StageReceiver{}":                 {"ReceivePermit.WithReceiver"},
			"receivingOpening":                {"type StageReceiver", "ReceivePermit.WithReceiver", "StageReceiver.ReceiveStage"},
			"receiveOpening{}":                {"ReceivePermit.WithReceiver"},
			"receiveContext":                  {"type receiveOpening", "ReceivePermit.WithReceiver", "StageReceiver.ReceiveStage", "ReceivedStage.checkSyncOwner"},
			"stopReceive":                     {"type receiveOpening", "ReceivePermit.WithReceiver", "StageReceiver.ReceiveStage", "receiveOpening.retireReceive"},
			"receiverBorrow":                  {"type receiveOpening", "ReceivePermit.WithReceiver", "StageReceiver.ReceiveStage"},
			"receiverOwner":                   {"type receiveOpening", "ReceivePermit.WithReceiver", "StageReceiver.ReceiveStage", "ReceivedStage.checkSyncOwner"},
			"receiveState":                    {"type receiveOpening", "receiveOpening.beginReceive", "receiveOpening.retireReceive"},
			"receiveStarted":                  {"type receiveOpening", "receiveOpening.beginReceive"},
			"receiveRetiring":                 {"type receiveOpening", "receiveOpening.beginReceive", "receiveOpening.retireReceive"},
			"receiveDone":                     {"type receiveOpening", "receiveOpening.beginReceive", "receiveOpening.retireReceive"},
			"beginReceive":                    {"receiveOpening.beginReceive", "StageReceiver.ReceiveStage"},
			"retireReceive":                   {"receiveOpening.retireReceive", "ReceivePermit.WithReceiver"},
			"SyncedStage{}":                   {"ReceivedStage.WithStageSync"},
			"syncResult":                      {"type SyncedStage", "ReceivedStage.WithStageSync", "ReceivePermit.WithReceiver"},
			"ReceivedStage{}":                 {"StageReceiver.ReceiveStage"},
			"receivedOpening":                 {"type ReceivedStage", "ReceivePermit.WithReceiver", "StageReceiver.ReceiveStage", "ReceivedStage.WithStageSync", "ReceivedStage.checkSyncOwner"},
			"receivedDomain":                  {"type ReceivedStage", "ReceivePermit.WithReceiver", "StageReceiver.ReceiveStage", "ReceivedStage.checkSyncOwner"},
			"receivedWork":                    {"type ReceivedStage", "ReceivePermit.WithReceiver", "StageReceiver.ReceiveStage", "ReceivedStage.checkSyncOwner"},
			"ComparedStage{}":                 {"ReceivePermit.WithReceiver"},
			"localComparison":                 {"type ComparedStage", "ReceivePermit.WithReceiver", "PairedImport.RunReceiver", "RetentionStore.CommitPrivateImport"},
			"WithReceiver":                    {"ReceivePermit.WithReceiver"},
			"ReceiveStage":                    {"StageReceiver.ReceiveStage"},
			"ReceiveImport":                   {"StageReceiver.ReceiveStage"},
			"checkStageBorrow":                {"StageGuard.Check", "importLaunch.checkStageBorrow", "ReceivePermit.WithReceiver"},
			"confirmReader":                   {"preparedImport.confirmReader", "attachedImport.checkReturnedImportOwner", "ReceivePermit.WithReceiver", "ReceivedStage.checkSyncOwner"},
			"withImportOwner":                 {"preparedImport.checkImportJournal", "preparedImport.withImportOwner", "preparedImport.confirmReader", "PairedImport.RunReceiver"},
			"checkImportReturn":               {"attachedImport.checkImportReturn", "StageReceiver.ReceiveStage"},
			"checkReturnedImportOwner":        {"attachedImport.checkImportReturn", "attachedImport.checkReturnedImportOwner"},
			"Comparison":                      {"type ComparedStage", "preparedImport.confirmReader", "type PrivateImportReceipt", "RetentionStore.CommitPrivateImport"},
			"ImportReturn":                    {"attachedImport.checkReturnedImportOwner", "attachedImport.checkImportReturn"},
			"CheckedImport":                   {"attachedImport.checkImportReturn", "attachedImport.checkReturnedImportOwner", "type ReceivedStage", "preparedImport.confirmReader"},
			"CheckReturnedImportDomain":       {"preparedImport.confirmReader"},
			"CheckImportReturn":               {"attachedImport.checkReturnedImportOwner"},
			"BindRelease":                     {},
			"ReleasePins":                     {},
			"sourcePinSpent":                  {"type sourceOpening", "ExportGuard.PinSource", "sourceBinding.attachedOpening"},
			"SourcePin{}":                     {"ExportGuard.PinSource"},
			"sourceBinding{}":                 {"ExportGuard.PinSource"},
			"PinSource":                       {"ExportGuard.PinSource"},
			"CaptureSource":                   {"ExportGuard.PinSource"},
			"SourceRoot":                      {"type sourceBinding"},
			"pinnedRead":                      {"type SourcePin", "ExportGuard.PinSource", "ExportPermit.attachSource", "attachedExport.CheckExportClaim", "attachedExport.checkExportReturn", "SourceSender.SendSource"},
			"readOrigin":                      {"type sourceBinding", "ExportGuard.PinSource", "ExportPermit.attachSource", "sourceBinding.attachedOpening", "attachedExport.checkExportReturn", "SourceSender.SendSource"},
			"readTree":                        {"type sourceBinding", "ExportGuard.PinSource", "attachedExport.CheckExportClaim", "sourceBinding.checkReturnedOwner", "SourceSender.SendSource"},
			"readStore":                       {"type sourceBinding", "ExportGuard.PinSource", "ExportPermit.attachSource", "sourceBinding.attachedOpening", "SourceSender.SendSource"},
			"readDevice":                      {"type sourceBinding", "ExportGuard.PinSource", "ExportPermit.attachSource", "sourceBinding.attachedOpening"},
			"readAttached":                    {"type sourceBinding", "ExportPermit.attachSource", "sourceBinding.attachedOpening"},
			"attachedExport{}":                {"ExportPermit.attachSource"},
			"attachSource":                    {"ExportPermit.attachSource", "SourceSender.SendSource"},
			"boundRead":                       {"type attachedExport", "ExportPermit.attachSource", "attachedExport.CheckExportClaim", "attachedExport.checkExportReturn"},
			"retainedStorage":                 {"type attachedExport", "ExportPermit.attachSource", "attachedExport.CheckExportClaim", "attachedExport.checkExportReturn"},
			"CheckRetainedExport":             {"type sourceStorage", "ExportPermit.attachSource", "attachedExport.CheckExportClaim", "attachedExport.checkExportReturn"},
			"checkExportJournal":              {"exportLaunch.checkExportJournal", "attachedExport.CheckExportClaim"},
			"CheckSendingAttempt":             {"exportLaunch.checkExportJournal"},
			"CheckExportReturn":               {"sourceBinding.checkReturnedOwner"},
			"CheckReturnedDomain":             {"sourceOpening.confirmSender"},
			"CheckedExport":                   {"attachedExport.checkExportReturn", "sourceBinding.checkReturnedOwner", "type SentSource", "sourceOpening.confirmSender"},
			"ExportReturn":                    {"sourceBinding.checkReturnedOwner", "attachedExport.checkExportReturn"},
			"checkExportReturn":               {"attachedExport.checkExportReturn", "SourceSender.SendSource"},
			"checkReturnedOwner":              {"sourceBinding.checkReturnedOwner", "attachedExport.checkExportReturn"},
			"attachedOpening":                 {"sourceBinding.attachedOpening", "sourceBinding.checkReturnedOwner", "attachedExport.CheckExportClaim"},
			"CheckSource":                     {"attachedExport.CheckExportClaim"},
			"CheckReservations":               {"ExportGuard.CheckReservations"},
			"reservedSourceIDs":               {"reservedSourceIDs", "ExportGuard.CheckReservations"},
			"errExportLockBusy":               {"declaration errExportLockBusy", "exportLaunch.withExportOwner", "ExportPermit.borrowSource"},
			"withExportOwner":                 {"exportLaunch.withExportOwner", "exportLaunch.checkExportJournal", "ExportGuard.Check", "sourceOpening.confirmSender", "PairedExport.RunSender"},
			"CheckBorrow":                     {"ExportGuard.Check", "importLaunch.checkStageBorrow"},
			"sourceOpenSpent":                 {"type exportLaunch", "workerGuard.claimExport", "exportLaunch.exportPermit", "exportLaunch.matchesSource", "ExportPermit.borrowSource", "sourceBinding.attachedOpening"},
			"ExportPermit{}":                  {"exportLaunch.exportPermit", "SourceSender.SendSource"},
			"exportPermit":                    {"exportLaunch.exportPermit", "exportLaunch.sendPermit"},
			"claimedExport":                   {"type ExportPermit", "exportLaunch.exportPermit", "ExportPermit.borrowSource", "ExportPermit.attachSource", "SourceSender.SendSource", "PairedExport.RunSender", "SendPermit.WithSender"},
			"matchesSource":                   {"exportLaunch.matchesSource", "ExportPermit.borrowSource", "ExportGuard.Check", "sourceBinding.attachedOpening"},
			"activeSource":                    {"type ExportGuard", "ExportPermit.borrowSource", "ExportGuard.Check", "ExportGuard.CheckReservations", "ExportGuard.PinSource", "ExportPermit.attachSource", "ExportGuard.CheckSentSource", "SendPermit.WithSender"},
			"sourceOpening{}":                 {"ExportPermit.borrowSource"},
			"ExportGuard{}":                   {"ExportPermit.borrowSource", "ExportPermit.attachSource"},
			"WithSource":                      {"ExportPermit.WithSource"},
			"pinSpent":                        {"type preparationScope", "StageGuard.PinStage"},
			"setupOrigin":                     {"type setupBinding", "StageGuard.PinStage", "importLaunch.attachStorage", "ReceivePermit.WithReceiver"},
			"setupTree":                       {"type setupBinding", "StageGuard.PinStage", "importLaunch.attachStorage"},
			"setupAttached":                   {"type setupBinding", "importLaunch.attachStorage"},
			"pinnedSetup":                     {"type StagePin", "StageGuard.PinStage", "importLaunch.attachStorage", "ReceivePermit.WithReceiver"},
			"StagePin{}":                      {"StageGuard.PinStage"},
			"setupBinding{}":                  {"StageGuard.PinStage"},
			"CaptureStage":                    {"StageGuard.PinStage"},
			"PinStage":                        {"StageGuard.PinStage"},
			"attachedImport{}":                {"importLaunch.attachStorage"},
			"attachStorage":                   {"importLaunch.attachStorage", "ReceivePermit.WithReceiver"},
			"checkImportJournal":              {"preparedImport.checkImportJournal", "attachedImport.CheckImportClaim"},
			"journalOwner":                    {"type attachedImport", "importLaunch.attachStorage", "attachedImport.CheckImportClaim", "attachedImport.checkReturnedImportOwner", "ReceivePermit.WithReceiver", "StageReceiver.ReceiveStage", "attachedImport.checkAttachment", "ReceivedStage.checkSyncOwner"},
			"attachedTree":                    {"type attachedImport", "importLaunch.attachStorage", "attachedImport.CheckImportClaim", "attachedImport.checkReturnedImportOwner", "StageReceiver.ReceiveStage"},
			"attachmentCaller":                {"type attachedImport", "importLaunch.attachStorage", "attachedImport.checkAttachment"},
			"checkAttachment":                 {"attachedImport.checkAttachment", "attachedImport.CheckImportClaim", "attachedImport.checkReturnedImportOwner", "ReceivePermit.WithReceiver", "StageReceiver.ReceiveStage", "ReceivedStage.checkSyncOwner"},
			"checkStorage":                    {"type attachedImport", "importLaunch.attachStorage", "attachedImport.CheckImportClaim", "attachedImport.checkImportReturn"},
			"PhaseAt":                         {"attachedImport.CheckImportClaim"},
			"CheckEmptyImport":                {"type stageStorage", "importLaunch.attachStorage"},
			"CheckDeliveredImport":            {"type stageStorage", "importLaunch.attachStorage"},
			"StageRoot":                       {"type attachedImport", "type setupBinding"},
			"claimedWorkerDomain{}":           {"epochCheckpoint.requireWorkerClaim"},
			"expectedDomain":                  {"type claimedWorkerDomain", "epochCheckpoint.requireWorkerClaim", "claimedWorkerDomain.requireDomain"},
			"requireWorkerClaim":              {"epochCheckpoint.requireWorkerClaim", "RetentionStore.importClaimAt", "exportLaunch.withExportOwner"},
			"requireDomain":                   {"claimedWorkerDomain.requireDomain", "exportLaunch.checkExportJournal", "preparedImport.checkImportJournal", "importLaunch.checkStageBorrow", "ExportGuard.Check", "sourceOpening.confirmSender", "preparedImport.confirmReader", "PairedExport.RunSender", "PairedImport.RunReceiver", "RetentionStore.DrainPrivateImport", "destinationRecord.recordMember"},
			"importClaimAt":                   {"RetentionStore.importClaimAt", "importLaunch.checkStageBorrow", "preparedImport.withImportOwner"},
			"completedSetup":                  {"type StageReceipt", "StagePermit.WithStage", "importLaunch.afterSetup", "importLaunch.attachStorage", "ReceivePermit.WithReceiver", "PairedImport.RunReceiver"},
			"StageReceipt{}":                  {"StagePermit.WithStage"},
			"preparedImport{}":                {"importLaunch.afterSetup"},
			"afterSetup":                      {"importLaunch.afterSetup", "importLaunch.attachStorage", "ReceivePermit.WithReceiver", "PairedImport.RunReceiver"},
			"preparedLaunch":                  {"type preparedImport", "preparedImport.checkImportJournal", "importLaunch.afterSetup", "preparedImport.withImportOwner", "attachedImport.checkReturnedImportOwner", "StageReceiver.ReceiveStage", "preparedImport.confirmReader", "attachedImport.checkAttachment"},
			"executionClaim":                  {"type exportLaunch", "type importLaunch", "workerGuard.claimExport", "workerGuard.claimImport", "exportLaunch.checkExportJournal", "preparedImport.checkImportJournal", "ExportGuard.Check", "importLaunch.checkStageBorrow", "sourceBinding.checkReturnedOwner", "attachedImport.checkReturnedImportOwner", "SourceSender.SendSource", "StageReceiver.ReceiveStage"},
			"ReserveLaunch":                   {"workerGuard.claimExport", "workerGuard.claimImport"},
			"ReaderClaim":                     {"type activeReader"},
			"ReaderAttempt":                   {"activeReader.CheckReaderClaim"},
			"CheckedReaderClaim":              {"activeReader.CheckReaderClaim"},
			"ReaderRecord":                    {"type activeReader", "workerGuard.startRecordedCheck"},
			"LocalMatch":                      {"activeReader.compareRecorded", "activeReader.verifyLocalMatch"},
			"ReserveRecheck":                  {"workerGuard.startRecordedCheck"},
			"Recheck":                         {"activeReader.compareRecorded"},
			"CheckLocalMatch":                 {"activeReader.verifyLocalMatch"},
			"CheckReaderAttempt":              {"activeReader.CheckReaderClaim"},
			"CheckReaderClaim":                {"activeReader.CheckReaderClaim"},
			"CheckAttempt":                    {"preparedImport.checkImportJournal"},
			"LaunchAttempt":                   {"exportLaunch.checkExportJournal", "preparedImport.checkImportJournal", "attachedImport.CheckImportClaim", "attachedExport.CheckExportClaim", "receivingStep.CheckImportClaim"},
			"LaunchClaim":                     {"type exportLaunch", "type importLaunch", "workerGuard.claimExport", "workerGuard.claimImport"},
			"CheckExportClaim":                {"attachedExport.CheckExportClaim"},
			"CheckImportClaim":                {"attachedImport.CheckImportClaim", "receivingStep.CheckImportClaim"},
			"StagePermit{}":                   {"importLaunch.stagePermit"},
			"StageGuard{}":                    {"StagePermit.WithStage"},
			"preparationScope{}":              {"StagePermit.WithStage"},
			"preparationSpent":                {"type importLaunch", "importLaunch.stagePermit", "workerGuard.claimImport", "StagePermit.WithStage", "importLaunch.matchesStage", "importLaunch.afterSetup"},
			"stagePermit":                     {"importLaunch.stagePermit", "importLaunch.receivePermit"},
			"claimedImport":                   {"type StagePermit", "importLaunch.stagePermit", "StagePermit.WithStage", "ReceivePermit.WithReceiver", "PairedImport.RunReceiver"},
			"activePreparation":               {"type StageGuard", "StagePermit.WithStage", "StageGuard.Check", "StageGuard.PinStage"},
			"WithExclusive":                   {"StagePermit.WithStage", "ExportPermit.borrowSource", "ReceivePermit.WithReceiver", "activeReader.compareRecorded"},
			"matchesStage":                    {"importLaunch.matchesStage", "StagePermit.WithStage", "StageGuard.Check"},
			"WithStage":                       {"StagePermit.WithStage"},
			"receivedPrefix":                  {"type destinationRecord", "type receivedPrefix", "receivedPrefix.encodedSize", "destinationRecord.recordMember", "receivedPrefix.sameMembers", "receivedPrefix.distinctStage", "workerGuard.claimImport", "RetentionStore.importClaimAt", "type importLaunch"},
			"receivedMember":                  {"type receivedPrefix", "type receivedMember", "type PrivateImportReceipt", "PairedImport.RunReceiver", "type RecordedImport"},
			"Received":                        {"type destinationRecord", "destinationRecord.growth", "destinationRecord.nextInstance", "destinationRecord.validateReceived", "destinationRecord.preserveReceived", "workerGuard.claimImport", "destinationRecord.recordMember", "destinationRecord.recordedAt", "destinationRecord.validReaderRevision", "destinationRecord.encodeReaderChange", "destinationRecord.readerAt", "workerGuard.claimRecordedReader", "workerGuard.retireRecordedReader", "RetentionStore.compareRecordedSet", "destinationRecord.completeReaderSet", "destinationRecord.completeImportPrefix", "destinationRecord.validatedSealOrigin", "sealTransition.matchesPass", "RetentionStore.privateInventory", "destinationRecord.validateSnapshot", "RetentionStore.importClaimAt", "destinationRecord.startReaderSet"},
			"workerReceived":                  {"declaration workerReceived", "epochJournal.validWorker", "epochJournal.requirePreviousWorker", "epochJournal.reconcileWorker", "epochCheckpoint.importMarker", "destinationRecord.preserveReceived", "destinationRecord.validateReceived", "destinationRecord.recordMember", "epochCheckpoint.workerSettled", "destinationRecord.completeImportPrefix"},
			"workerCleared":                   {"declaration workerCleared", "epochJournal.validWorker", "epochJournal.requirePreviousWorker", "epochJournal.reconcileWorker", "epochCheckpoint.importMarker", "epochCheckpoint.workerSettled"},
			"destinationCleared":              {"declaration destinationCleared", "epochCheckpoint.importMarker", "destinationRecord.decodeImportEpoch"},
			"destinationReceived":             {"declaration destinationReceived", "epochCheckpoint.importMarker", "destinationRecord.decodeImportEpoch"},
			"preserveReceived":                {"destinationRecord.preserveReceived", "destinationRecord.encodeImportEpoch"},
			"checkImportInstance":             {"destinationRecord.checkImportInstance", "RetentionStore.inspectImport", "RetentionStore.admitImport", "ImportAttempt.Current", "workerGuard.claimImport", "RetentionStore.importClaimAt"},
			"validateReceived":                {"destinationRecord.validate", "destinationRecord.validateReceived", "destinationRecord.recordMember"},
			"ImportSet":                       {"type destinationPayload", "destinationRecord.growth", "destinationRecord.bindImportSet", "destinationRecord.describedImport", "destinationRecord.validateImportSet", "destinationRecord.validateReceived", "destinationRecord.validateSnapshot", "RetentionStore.SaveImportSnapshot"},
			"importSetBinding{}":              {"destinationRecord.bindImportSet"},
			"bindImportSet":                   {"destinationRecord.bindImportSet", "RetentionStore.retireImport", "RetentionStore.admitImport"},
			"describedImport":                 {"destinationRecord.describedImport", "destinationRecord.validateImportSet", "destinationRecord.recordMember", "destinationRecord.recordedAt", "destinationRecord.readerAt", "RetentionStore.DrainPrivateImport"},
			"WithIdle":                        {"withinWorkerDomain"},
			"validWorker":                     {"epochJournal.validWorker", "epochJournal.requirePreviousWorker", "epochJournal.reconcileWorker", "epochJournal.readEpoch", "epochJournal.epochBody", "epochCheckpoint.closeExportSet"},
			"importMarker":                    {"epochCheckpoint.importMarker", "destinationRecord.decodeImportEpoch", "destinationRecord.encodeImportEpoch", "destinationRecord.encodeReaderChange"},
			"afterWorker":                     {"epochJournal.afterWorker", "epochJournal.reconcileWorker"},
			"checkWorker":                     {"workerGuard.checkWorker", "epochJournal.reconcileWorker", "PairedExport.RunSender", "PairedImport.RunReceiver", "RetentionStore.DrainPrivateImport", "workerGuard.readerGroup"},
			"spendLaunch":                     {"epochCheckpoint.spendLaunch", "workerGuard.claimExport", "workerGuard.claimImport"},
			"DomainSHA256":                    {"type epochCheckpoint", "epochJournal.requirePreviousWorker", "epochJournal.validWorker", "epochCheckpoint.spendLaunch", "epochJournal.afterWorker", "epochCheckpoint.requireWorkerClaim", "RetentionStore.DrainPrivateImport", "destinationRecord.recordMember", "epochJournal.reconcileWorker"},
			"workerClaimed":                   {"declaration workerClaimed", "epochJournal.requirePreviousWorker", "epochJournal.validWorker", "epochCheckpoint.spendLaunch", "epochJournal.afterWorker", "epochJournal.reconcileWorker", "epochCheckpoint.importMarker", "epochCheckpoint.requireWorkerClaim", "RetentionStore.DrainPrivateImport"},
			"workerDirty":                     {"declaration workerDirty", "epochJournal.requirePreviousWorker", "epochJournal.validWorker", "epochJournal.afterWorker", "epochJournal.reconcileWorker", "epochCheckpoint.importMarker", "destinationRecord.preserveReceived", "RetentionStore.DrainPrivateImport", "destinationRecord.recordMember"},
			"destinationWorking":              {"declaration destinationWorking", "epochCheckpoint.importMarker", "destinationRecord.decodeImportEpoch"},
			"destinationDirty":                {"declaration destinationDirty", "epochCheckpoint.importMarker", "destinationRecord.decodeImportEpoch"},
			"workerGuard{}":                   {"CloseSettlement.DrainExport", "RetentionStore.DrainBoundImport", "RetentionStore.DrainRetainedImport", "withinWorkerDomain", "epochJournal.reconcileWorker"},
			"exportLaunch{}":                  {"workerGuard.claimExport"},
			"importLaunch{}":                  {"workerGuard.claimImport"},
			"sendingPair":                     {"type exportLaunch", "workerGuard.claimExport", "exportLaunch.withExportOwner", "exportLaunch.matchesSource", "ExportGuard.Check", "ExportGuard.CheckReservations", "sourceBinding.checkReturnedOwner", "SourceSender.SendSource", "sourceOpening.confirmSender"},
			"pullingPair":                     {"type importLaunch", "workerGuard.claimImport", "importLaunch.matchesStage", "importLaunch.checkStageBorrow", "preparedImport.withImportOwner", "attachedImport.checkReturnedImportOwner", "ReceivePermit.WithReceiver", "StageReceiver.ReceiveStage", "preparedImport.confirmReader"},
			"launchGuard":                     {"type exportLaunch", "type importLaunch", "workerGuard.claimExport", "workerGuard.claimImport", "importLaunch.matchesStage", "StagePermit.WithStage", "importLaunch.checkStageBorrow", "exportLaunch.checkExportJournal", "preparedImport.checkImportJournal", "exportLaunch.matchesSource", "ExportPermit.borrowSource", "ExportGuard.Check", "sourceBinding.checkReturnedOwner", "attachedImport.checkReturnedImportOwner", "SendPermit.WithSender", "SourceSender.SendSource", "ReceivePermit.WithReceiver", "StageReceiver.ReceiveStage", "sourceOpening.checkSourceContext", "attachedImport.checkAttachment", "importLaunch.attachStorage"},
			"idleGroup":                       {"type workerGuard", "workerGuard.checkWorker", "withinWorkerDomain", "StagePermit.WithStage", "workerGuard.claimExport", "workerGuard.claimImport", "ExportPermit.borrowSource", "ReceivePermit.WithReceiver", "activeReader.compareRecorded", "activeReader.verifyLocalMatch", "workerGuard.startRecordedCheck"},
			"volumeDevice":                    {"type workerGuard", "workerGuard.checkWorker", "withinWorkerDomain", "importLaunch.matchesStage", "StagePermit.WithStage", "importLaunch.checkStageBorrow", "exportLaunch.checkExportJournal", "preparedImport.checkImportJournal", "workerGuard.claimExport", "workerGuard.claimImport", "exportLaunch.matchesSource", "ExportPermit.borrowSource", "ExportGuard.Check", "sourceBinding.checkReturnedOwner", "attachedImport.checkReturnedImportOwner", "SourceSender.SendSource", "ReceivePermit.WithReceiver", "StageReceiver.ReceiveStage", "workerGuard.readerGroup", "activeReader.CheckReaderClaim", "activeReader.compareRecorded", "activeReader.verifyLocalMatch", "workerGuard.startRecordedCheck"},
			"workerDrained":                   {"declaration workerDrained", "epochJournal.reconcileWorker", "epochJournal.requirePreviousWorker", "epochJournal.validWorker", "epochJournal.afterWorker", "epochCheckpoint.importMarker", "epochCheckpoint.workerSettled", "epochCheckpoint.closeExportSet"},
			"destinationDrained":              {"declaration destinationDrained", "destinationRecord.decodeImportEpoch", "epochCheckpoint.importMarker"},
			"reconcileWorker":                 {"epochJournal.reconcileWorker", "workerGuard.drainExport", "RetentionStore.drainImport"},
			"drainImport":                     {"workerGuard.drainBoundImport", "workerGuard.drainRetainedImport", "RetentionStore.drainImport", "RetentionStore.DrainPrivateImport"},
			"requirePreviousWorker":           {"epochJournal.requirePreviousWorker", "epochJournal.writeEpoch"},
			"epochSettled":                    {"epochCheckpoint.epochSettled", "epochCheckpoint.next", "epochCheckpoint.retireUnused", "epochJournal.dropUnused", "destinationRecord.recordedAt", "destinationRecord.completeReaderSet", "destinationRecord.completeImportPrefix", "CloseSettlement.CheckPrivateReservations", "migrationSourceRecord.requireExportAdvance"},
			"PairedExport{}":                  {"ExportAttempt.Pair"},
			"PairedImport{}":                  {"ImportAttempt.Pair"},
			"exportAttemptReceipt":            {"type PairedExport", "ExportAttempt.Pair", "PairedExport.Current", "workerGuard.claimExport", "exportLaunch.withExportOwner", "exportLaunch.matchesSource", "ExportGuard.Check", "ExportGuard.CheckReservations", "SourceSender.SendSource", "PairedExport.RunSender"},
			"importAttemptReceipt":            {"type PairedImport", "ImportAttempt.Pair", "PairedImport.Current", "workerGuard.claimImport", "importLaunch.matchesStage", "importLaunch.checkStageBorrow", "preparedImport.withImportOwner", "ReceivePermit.WithReceiver", "StageReceiver.ReceiveStage", "PairedImport.RunReceiver"},
			"senderLink":                      {"type PairedExport", "ExportAttempt.Pair", "PairedExport.Current", "exportLaunch.withExportOwner", "exportLaunch.matchesSource", "ExportGuard.Check", "sourceBinding.checkReturnedOwner", "SourceSender.SendSource", "sourceOpening.confirmSender", "PairedExport.RunSender"},
			"receiverLink":                    {"type PairedImport", "ImportAttempt.Pair", "PairedImport.Current", "importLaunch.matchesStage", "preparedImport.withImportOwner", "attachedImport.checkReturnedImportOwner", "StageReceiver.ReceiveStage", "preparedImport.confirmReader", "PairedImport.RunReceiver"},
			"PairExport":                      {"ExportAttempt.Pair"},
			"PairImport":                      {"ImportAttempt.Pair"},
			"ExportAttempt{}":                 {"CloseSettlement.AdmitExport"},
			"ImportAttempt{}":                 {"RetentionStore.AdmitBoundImport", "RetentionStore.AdmitRetainedImport"},
			"exportAttempt":                   {"type exportAttempt", "type ExportAttempt", "CloseSettlement.AdmitExport"},
			"importAttempt":                   {"type importAttempt", "type ImportAttempt", "RetentionStore.AdmitBoundImport", "RetentionStore.AdmitRetainedImport"},
			"sending":                         {"type ExportAttempt", "CloseSettlement.AdmitExport", "ExportAttempt.Current", "ExportAttempt.Pair", "PairedExport.Current", "workerGuard.claimExport", "exportLaunch.withExportOwner", "exportLaunch.matchesSource", "ExportGuard.Check", "ExportGuard.CheckReservations", "SourceSender.SendSource", "PairedExport.RunSender"},
			"pulling":                         {"type ImportAttempt", "RetentionStore.AdmitBoundImport", "RetentionStore.AdmitRetainedImport", "ImportAttempt.Current", "ImportAttempt.Pair", "PairedImport.Current", "workerGuard.claimImport", "importLaunch.matchesStage", "importLaunch.checkStageBorrow", "preparedImport.withImportOwner", "ReceivePermit.WithReceiver", "StageReceiver.ReceiveStage", "PairedImport.RunReceiver"},
			"admitWorker":                     {"CloseSettlement.AdmitExport", "RetentionStore.admitImport", "epochCheckpoint.admitWorker"},
			"admitImport":                     {"RetentionStore.AdmitBoundImport", "RetentionStore.AdmitRetainedImport", "RetentionStore.admitImport"},
			"requireWorker":                   {"ExportAttempt.Current", "ImportAttempt.Current", "epochCheckpoint.requireWorker", "epochCheckpoint.spendLaunch"},
			"ConfirmImport":                   {"RetentionStore.admitImport", "ImportAttempt.Current", "workerGuard.claimImport", "importLaunch.checkStageBorrow"},
			"ConfirmExport":                   {"CloseSettlement.AdmitExport", "ExportAttempt.Current", "workerGuard.claimExport", "ExportGuard.Check"},
			"workerAdmitted":                  {"declaration workerAdmitted", "epochCheckpoint.admitWorker", "epochCheckpoint.requireWorker", "epochJournal.reconcileWorker", "epochJournal.requirePreviousWorker", "epochJournal.writeEpoch", "epochJournal.validWorker", "migrationSourceRecord.encodeExportEpoch"},
			"workerUnused":                    {"declaration workerUnused", "epochJournal.writeEpoch", "epochJournal.validWorker", "destinationRecord.validateReceived", "epochCheckpoint.workerSettled", "destinationRecord.completeImportPrefix", "epochJournal.requirePreviousWorker", "migrationSourceRecord.encodeExportEpoch", "epochCheckpoint.closeExportSet"},
			"workerPhase":                     {"type workerPhase", "declaration workerClaimed", "declaration workerDirty", "declaration workerDrained", "declaration workerUnused", "declaration workerAdmitted", "declaration workerReceived", "declaration workerCleared", "type epochCheckpoint", "declaration workerExportClosed"},
			"ExportSHA256":                    {"type migrationSourceRecord", "migrationSourceRecord.decodeExportEpoch", "migrationSourceRecord.encodeExportEpoch"},
			"exportCommitment":                {"epochCheckpoint.exportCommitment", "migrationSourceRecord.decodeExportEpoch", "migrationSourceRecord.encodeExportEpoch"},
			"exportEpochs":                    {"declaration exportEpochs", "validateRetentionRootBuckets", "migrationSourceRecord.encodeExportEpoch", "migrationSourceRecord.decodeExportEpoch", "validateMigrationSources", "epochCheckpoint.exportCommitment", "epochJournal.validWorker", "epochJournal.afterWorker", "workerGuard.drainExport", "epochJournal.reconcileWorker", "epochCheckpoint.closeExportSet"},
			"importEpochs":                    {"declaration importEpochs", "validateRetentionRootBuckets", "destinationRecord.encodeImportEpoch", "destinationRecord.decodeImportEpoch", "inspectDestinations", "epochJournal.validWorker", "epochJournal.afterWorker", "epochJournal.reconcileWorker", "RetentionStore.drainImport", "destinationRecord.replaceImportOwner", "destinationRecord.completeReaderSet", "RetentionStore.SealRecordedSet", "RetentionStore.SaveImportSnapshot"},
			"epochJournal":                    {"type epochJournal", "declaration exportEpochs", "declaration importEpochs", "epochJournal.readEpoch", "epochJournal.writeEpoch", "epochJournal.dropUnused", "epochJournal.requireEpochOwners", "epochJournal.checksum", "epochJournal.validWorker", "epochJournal.requirePreviousWorker", "epochJournal.afterWorker", "epochJournal.reconcileWorker", "epochJournal.epochBody"},
			"epochCheckpoint{}":               {"epochCheckpoint.admitWorker", "epochCheckpoint.retireUnused", "migrationSourceRecord.pinIdentity", "epochJournal.reconcileWorker", "epochCheckpoint.spendLaunch", "epochJournal.afterWorker", "epochCheckpoint.closeExportSet"},
			"writeEpoch":                      {"epochJournal.writeEpoch", "migrationSourceRecord.encodeExportEpoch", "destinationRecord.encodeImportEpoch"},
			"dropUnused":                      {"epochJournal.dropUnused", "migrationSourceRecord.encodeExportEpoch", "destinationRecord.encodeImportEpoch"},
			"encodeExportEpoch":               {"migrationSourceRecord.encodeExportEpoch", "writeMigrationSource"},
			"encodeImportEpoch":               {"destinationRecord.encodeImportEpoch", "ResourcePool.writeDestination"},
			"exportCheckpoint":                {"type migrationSourceRecord", "migrationSourceRecord.pinIdentity", "migrationSourceRecord.encodeExportEpoch", "migrationSourceRecord.decodeExportEpoch", "CloseSettlement.InspectExport", "CloseSettlement.RetireExport", "CloseSettlement.AdmitExport", "ExportAttempt.Current", "workerGuard.drainExport", "workerGuard.claimExport", "exportLaunch.withExportOwner", "migrationSourceRecord.requireExportAdvance", "CloseSettlement.CloseExports"},
			"importCheckpoint":                {"type destinationRecord", "destinationRecord.decodeImportEpoch", "destinationRecord.encodeImportEpoch", "RetentionStore.inspectImport", "RetentionStore.retireImport", "readDestination", "RetentionStore.admitImport", "ImportAttempt.Current", "RetentionStore.drainImport", "workerGuard.claimImport", "destinationRecord.validateImportSet", "destinationRecord.describedImport", "destinationRecord.validateReceived", "destinationRecord.preserveReceived", "RetentionStore.importClaimAt", "RetentionStore.DrainPrivateImport", "destinationRecord.recordMember", "destinationRecord.recordedAt", "destinationRecord.validReaderRevision", "destinationRecord.encodeReaderChange", "destinationRecord.readerAt", "workerGuard.claimRecordedReader", "workerGuard.retireRecordedReader", "destinationRecord.completeReaderSet", "RetentionStore.compareRecordedSet", "destinationRecord.completeImportPrefix", "destinationRecord.replaceImportOwner", "destinationRecord.encodePrivateSeal", "destinationRecord.privateSeal", "sealTransition.matchesPass", "RetentionStore.SealRecordedSet", "CloseSettlement.CheckPrivateReservations", "destinationRecord.encodeSnapshot", "RetentionStore.SaveImportSnapshot"},
			"retireUnused":                    {"epochCheckpoint.retireUnused", "CloseSettlement.RetireExport", "RetentionStore.retireImport"},
			"retireImport":                    {"RetentionStore.RetireBoundImport", "RetentionStore.RetireRetainedImport", "RetentionStore.retireImport"},
			"exportOwner":                     {"RetainedSourcePin.exportOwner", "CloseSettlement.RetireExport", "CloseSettlement.InspectExport", "CloseSettlement.AdmitExport", "ExportAttempt.Current", "workerGuard.drainExport", "workerGuard.claimExport", "exportLaunch.withExportOwner", "CloseSettlement.CloseExports"},
			"importOwner":                     {"RetentionStore.importOwner", "RetentionStore.RetireBoundImport", "RetentionStore.RetireRetainedImport", "RetentionStore.AdmitBoundImport", "RetentionStore.AdmitRetainedImport", "ImportAttempt.Current", "workerGuard.drainBoundImport", "workerGuard.drainRetainedImport", "workerGuard.claimImport", "RetentionStore.importClaimAt", "RetentionStore.receiptOwner", "RetentionStore.recordedOwner", "workerGuard.claimRecordedReader", "workerGuard.retireRecordedReader", "RetentionStore.SealRecordedSet", "RetentionStore.SaveImportSnapshot"},
			"checkExportScope":                {"RetainedSourcePin.checkExportScope", "CloseSettlement.InspectExport", "CloseSettlement.RetireExport", "CloseSettlement.AdmitExport", "ExportAttempt.Current", "workerGuard.drainExport", "workerGuard.claimExport", "exportLaunch.withExportOwner", "CloseSettlement.CloseExports"},
			"checkImportScope":                {"destinationRecord.checkImportScope", "RetentionStore.retireImport", "RetentionStore.drainImport", "destinationRecord.describedImport", "destinationRecord.checkImportInstance"},
			"RetainedSourcePin{}":             {"RetentionStore.pinRetainedSource", "CloseSettlement.PinRetainedSource", "CloseSettlement.BindStoppedSource"},
			"stopBinding":                     {"type RetainedSourcePin", "CloseSettlement.BindStoppedSource", "CloseSettlement.currentExportLocked", "RetainedSourcePin.checkExportScope"},
			"currentExportLocked":             {"CloseSettlement.currentExportLocked", "CloseSettlement.ObserveExportSource", "CloseSettlement.InspectExport", "CloseSettlement.RetireExport", "CloseSettlement.AdmitExport", "ExportAttempt.Current", "workerGuard.drainExport", "workerGuard.claimExport", "exportLaunch.withExportOwner", "CloseSettlement.CloseExports"},
			"inspectImport":                   {"RetentionStore.InspectRetainedImport", "RetentionStore.InspectBoundImport", "RetentionStore.inspectImport"},
			"closedRunningReceipt{}":          {"CloseSettlement.closedRunningOwner"},
			"armedCloseReceipt{}":             {"CloseSettlement.requireArmedReceipt"},
			"closedRunningOwner":              {"CloseSettlement.closedRunningOwner", "CloseSettlement.requireArmedReceipt", "CloseSettlement.AbortRunningSource"},
			"requireArmedReceipt":             {"CloseSettlement.requireArmedReceipt", "CloseSettlement.BindStoppedSource", "CloseSettlement.ObserveStoppedSource", "CloseSettlement.currentExportLocked"},
			"stoppedRecord":                   {"armedCloseReceipt.stoppedRecord", "CloseSettlement.BindStoppedSource", "CloseSettlement.ObserveStoppedSource", "CloseSettlement.currentExportLocked"},
			"abortClosedRunning":              {"RetentionStore.abortClosedRunning", "CloseSettlement.AbortRunningSource"},
			"readSourceMetadata":              {"readSourceMetadata", "writeMigrationSource", "readMigrationSource", "migrationSourceRecord.verifyOrigin", "migrationSourceRecord.requireOriginalReceipt", "migrationSourceRecord.requireExportAdvance"},
			"closeProtection{}":               {"runningRecord.protection", "RetentionStore.proveActiveLocked", "closeProtection.required"},
			"advanceProtectedClose":           {"advanceProtectedClose", "applyLeaseMutationTx"},
			"newClosePhysicalSubject":         {"newClosePhysicalSubject", "CloseSettlement.startCloseGeneration", "CloseSettlement.inspectStartedClose"},
			"recordProtectedClose":            {"CloseSettlement.recordProtectedClose", "CloseSettlement.RecordRetention"},
			"proveCloseRetentionLocked":       {"RetentionStore.proveCloseRetentionLocked", "RetentionStore.requireActiveProofLocked", "RetentionStore.proveActiveLocked", "CloseSettlement.ProveRetention"},
			"closeInventory":                  {"type CloseSettlement", "BindCloseSubstrateExecutor", "CloseSettlement.completeTerminal"},
			"completeTerminal":                {"CloseSettlement.CompleteClose", "CloseSettlement.completeTerminal"},
			"commitTerminalLocked":            {"CloseSettlement.completeTerminal", "CloseSettlement.commitTerminalLocked"},
			"resolveCloseIntentLocked":        {"CallbackStore.resolveCloseIntentLocked", "CloseSettlement.commitTerminalLocked"},
			"newCompleteCloseLeaseMutation":   {"CallbackStore.resolveCloseIntentLocked", "newCompleteCloseLeaseMutation"},
			"closeProtectionFor":              {"CloseSettlement.closeProtectionFor", "CloseSettlement.RecordRetention", "CloseSettlement.ProveRetention", "CloseSettlement.commitTerminalLocked", "newClosePhysicalSubject", "CloseSettlement.ProtectedVolumeNames"},
			"pinRetainedSource":               {"CloseSettlement.PinRetainedSource", "RetentionStore.pinRetainedSource"},
			"writeMigrationSource":            {"writeMigrationSource", "RetentionStore.pinRetainedSource", "CloseSettlement.AbortRetainedSource", "CloseSettlement.recordProtectedClose", "CloseSettlement.BindStoppedSource", "RetentionStore.abortClosedRunning", "CloseSettlement.RetireExport", "CloseSettlement.AdmitExport", "workerGuard.drainExport", "workerGuard.claimExport", "CloseSettlement.CloseExports"},
			"sourceClaim":                     {"type RetainedSourcePin", "RetainedSourcePin.Fence", "RetentionStore.pinRetainedSource", "RetentionStore.PinnedSource", "CloseSettlement.BindStoppedSource", "CloseSettlement.ObserveExportSource", "CloseSettlement.InspectExport", "CloseSettlement.currentExportLocked", "RetainedSourcePin.checkExportScope", "RetainedSourcePin.exportOwner", "CloseSettlement.RetireExport", "CloseSettlement.AdmitExport", "ExportAttempt.Current", "workerGuard.drainExport", "workerGuard.claimExport", "exportLaunch.withExportOwner", "CloseSettlement.ReconcileExportWorker", "CloseSettlement.CloseExports"},
			"migrationAuthority":              {"type RetentionStore", "newRetentionStore", "CloseSettlement.PinRetainedSource", "RetentionStore.pinRetainedSource", "CloseSettlement.AbortRetainedSource", "RetentionStore.ReserveDestination", "RetentionStore.AbortDestination", "CloseSettlement.PinRunningSource", "CloseSettlement.ArmRunningClose", "CloseSettlement.AbortRunningSource", "CloseSettlement.ExcludeRunningClose", "CloseSettlement.BindStoppedSource", "RetentionStore.abortClosedRunning", "RetentionStore.ReserveRunningDestination", "RetentionStore.AbortRunningDestination", "RetentionStore.BindRunningDestination", "CloseSettlement.InspectExport", "RetentionStore.inspectImport", "CloseSettlement.RetireExport", "RetentionStore.retireImport", "CloseSettlement.AdmitExport", "RetentionStore.admitImport", "ExportAttempt.Current", "ImportAttempt.Current", "ExportAttempt.Pair", "ImportAttempt.Pair", "workerGuard.drainExport", "RetentionStore.drainImport", "workerGuard.claimExport", "workerGuard.claimImport", "importLaunch.checkStageBorrow", "ExportGuard.Check", "SourceSender.SendSource", "StageReceiver.ReceiveStage", "PairedExport.RunSender", "PairedImport.RunReceiver", "RetentionStore.DrainPrivateImport", "CloseSettlement.ReconcileExportWorker", "CloseSettlement.CloseExports"},
			"runningSource":                   {"type RunningSourcePin", "CloseSettlement.PinRunningSource", "CloseSettlement.ArmRunningClose"},
			"runningFence":                    {"type RunningSourcePin", "RunningSourcePin.Fence", "CloseSettlement.PinRunningSource", "CloseSettlement.ArmRunningClose"},
			"runningConfig":                   {"type RetentionStore", "newRetentionStore", "CloseSettlement.PinRunningSource"},
			"sourceCommands":                  {"type RetentionStore", "CloseSettlement.lockMigrationSource", "CloseSettlement.verifySourceCapacity", "CloseSettlement.recordProtectedClose", "exportLaunch.withExportOwner"},
			"writeRunningRequest":             {"writeRunningRequest", "CloseSettlement.PinRunningSource", "CloseSettlement.ArmRunningClose", "CloseSettlement.AbortRunningSource", "CloseSettlement.ExcludeRunningClose", "advanceProtectedClose"},
			"runningBuckets":                  {"runningBuckets", "readRunningRequest", "runningOwner", "inspectRunningJournal", "RunningSourceConfig.admit", "CloseSettlement.verifyRunningSources", "CloseSettlement.checkSourceCapacity"},
			"runningRequestsBucket":           {"declaration runningRequestsBucket", "runningBuckets", "runningRecord.validate", "writeRunningRequest", "validateCallbackRootBuckets", "validateCallbackStoreBeforeBinding"},
			"runningOwnersBucket":             {"declaration runningOwnersBucket", "runningBuckets", "writeRunningRequest", "validateCallbackRootBuckets", "validateCallbackStoreBeforeBinding", "inspectCallbackStoreReadOnlyFile"},
			"sourceSlot":                      {"type sourceSlot", "CloseSettlement.sourceSlotFor", "RetentionStore.pinRetainedSource", "sourceSlot.matches", "sourceSlot.allocateSourceFence"},
			"sourceSlot{}":                    {"CloseSettlement.sourceSlotFor"},
			"slotSequence":                    {"type sourceSlot", "CloseSettlement.sourceSlotFor", "sourceSlot.allocateSourceFence"},
			"migrationSourcesBucket":          {"declaration migrationSourcesBucket", "validateRetentionRootBuckets", "RetentionStore.pinRetainedSource", "CloseSettlement.AbortRetainedSource", "readSourceMetadata", "validateMigrationSources", "CloseSettlement.checkSourceCapacity", "sourceSlot.allocateSourceFence", "CloseSettlement.recordProtectedClose", "CloseSettlement.BindStoppedSource", "RetentionStore.abortClosedRunning", "CloseSettlement.RetireExport", "CloseSettlement.AdmitExport", "workerGuard.drainExport", "workerGuard.claimExport", "CloseSettlement.CloseExports"},
			"sourceStore":                     {"type sourceSlot", "CloseSettlement.sourceSlotFor", "sourceSlot.matches"},
			"slotKey":                         {"type sourceSlot", "CloseSettlement.sourceSlotFor", "sourceSlot.matches", "sourceSlot.allocateSourceFence"},
			"sourceSlotFor":                   {"CloseSettlement.sourceSlotFor", "CloseSettlement.PinRetainedSource", "CloseSettlement.AbortRetainedSource", "CloseSettlement.PinRunningSource", "CloseSettlement.recordProtectedClose"},
			"allocateSourceFence":             {"sourceSlot.allocateSourceFence", "RetentionStore.pinRetainedSource", "CloseSettlement.AbortRetainedSource", "CloseSettlement.recordProtectedClose"},
			"runningSlotMarker":               {"declaration runningSlotMarker", "validateLeaseMutationUUIDSlotsContextTx", "readRunningRequest", "writeRunningRequest", "runningOwner"},
			"runningOwner":                    {"runningOwner", "validateLeaseMutationUUIDSlotsContextTx", "applyLeaseMutationTx", "inspectRunningJournal", "RunningSourceConfig.admit", "CloseSettlement.verifyRunningLease", "CloseSettlement.PinRunningSource", "CloseSettlement.checkSourceCapacity", "CloseSettlement.protectedLease", "CloseSettlement.closeProtectionFor"},
			"DestinationReservation{}":        {"RetentionStore.ReserveDestination"},
			"RunningDestinationReservation{}": {"RetentionStore.ReserveRunningDestination"},
			"BoundDestination{}":              {"RetentionStore.BindRunningDestination"},
			"liveBookingFence":                {"type RunningDestinationReservation", "RetentionStore.ReserveRunningDestination", "RetentionStore.ReservedRunningDestination", "RetentionStore.BindRunningDestination", "RetentionStore.DestinationBinding", "RunningDestinationReservation.Fence", "RetentionStore.InspectBoundImport", "RetentionStore.RetireBoundImport", "RetentionStore.AdmitBoundImport", "workerGuard.drainBoundImport", "RetentionStore.boundRecordedOwner", "RetentionStore.BoundImportSeal"},
			"liveBookingKey":                  {"type RunningDestinationReservation", "RetentionStore.ReserveRunningDestination", "RetentionStore.ReservedRunningDestination", "RetentionStore.BindRunningDestination", "RetentionStore.DestinationBinding", "RetentionStore.InspectBoundImport", "RetentionStore.RetireBoundImport", "RetentionStore.AdmitBoundImport", "workerGuard.drainBoundImport", "RetentionStore.boundRecordedOwner", "RetentionStore.BoundImportSeal"},
			"boundReservation":                {"type BoundDestination", "RetentionStore.BindRunningDestination", "RetentionStore.DestinationBinding", "RetentionStore.InspectBoundImport", "RetentionStore.RetireBoundImport", "RetentionStore.AdmitBoundImport", "workerGuard.drainBoundImport", "RetentionStore.boundRecordedOwner", "RetentionStore.BoundImportSeal"},
			"boundCohort":                     {"type BoundDestination", "RetentionStore.BindRunningDestination", "RetentionStore.DestinationBinding", "RetentionStore.InspectBoundImport", "RetentionStore.RetireBoundImport", "RetentionStore.AdmitBoundImport", "workerGuard.drainBoundImport", "RetentionStore.boundRecordedOwner", "RetentionStore.BoundImportSeal"},
			"changeDestination":               {"RetentionStore.changeDestination", "RetentionStore.ReserveDestination", "RetentionStore.AbortDestination", "RetentionStore.ReserveRunningDestination", "RetentionStore.AbortRunningDestination", "RetentionStore.BindRunningDestination", "RetentionStore.RetireBoundImport", "RetentionStore.RetireRetainedImport", "RetentionStore.AdmitBoundImport", "RetentionStore.AdmitRetainedImport", "workerGuard.drainBoundImport", "workerGuard.drainRetainedImport", "workerGuard.claimImport", "RetentionStore.DrainPrivateImport", "RetentionStore.recordPrivateImport", "workerGuard.claimRecordedReader", "workerGuard.retireRecordedReader", "RetentionStore.SealRecordedSet", "RetentionStore.SaveImportSnapshot"},
			"reserveBooking":                  {"RetentionStore.reserveBooking", "RetentionStore.ReserveDestination", "RetentionStore.ReserveRunningDestination"},
			"abortBooking":                    {"RetentionStore.abortBooking", "RetentionStore.AbortDestination", "RetentionStore.AbortRunningDestination"},
			"newDestinationRecord":            {"newDestinationRecord", "RetentionStore.reserveBooking", "RetentionStore.abortBooking"},
			"stoppedExtension{}":              {"RetentionStore.BindRunningDestination"},
			"heldDestination":                 {"RetentionStore.heldDestination", "RetentionStore.ReservedDestination", "RetentionStore.ReservedRunningDestination", "RetentionStore.DestinationBinding", "RetentionStore.InspectRetainedImport", "RetentionStore.InspectBoundImport"},
			"writeDestination":                {"ResourcePool.writeDestination", "RetentionStore.changeDestination"},
			"migrationDestinationsBucket":     {"declaration migrationDestinationsBucket", "validateRetentionRootBuckets", "newDestinationRecord", "RetentionStore.currentDestination", "destinationRecord.validate", "readDestination", "inspectDestinations", "ResourcePool.writeDestination"},
			"bookingKey":                      {"type DestinationReservation", "RetentionStore.ReserveDestination", "RetentionStore.ReservedDestination", "RetentionStore.InspectRetainedImport", "RetentionStore.RetireRetainedImport", "RetentionStore.AdmitRetainedImport", "workerGuard.drainRetainedImport", "RetentionStore.retainedRecordedOwner", "RetentionStore.RetainedImportSeal"},
			"bookingFence":                    {"type DestinationReservation", "DestinationReservation.Fence", "RetentionStore.ReserveDestination", "RetentionStore.ReservedDestination", "RetentionStore.InspectRetainedImport", "RetentionStore.RetireRetainedImport", "RetentionStore.AdmitRetainedImport", "workerGuard.drainRetainedImport", "RetentionStore.retainedRecordedOwner", "RetentionStore.RetainedImportSeal"},
			"destinationConfig":               {"type RetentionStore", "newRetentionStore", "RetentionStore.QuoteDestination", "RetentionStore.destinationPool", "RetentionStore.currentDestination", "RetentionStore.reserveBooking", "RetentionStore.recoverDestinations", "RetentionStore.receiptOwner", "workerGuard.claimRecordedReader", "workerGuard.retireRecordedReader", "RetentionStore.SealRecordedSet", "RetentionStore.SaveImportSnapshot"},
			"destinations": {
				"type ResourcePool", "RetentionStore.recoverDestinations", "RetentionStore.currentDestination", "RetentionStore.changeDestination",
				"ResourcePool.writeDestination", "ResourcePool.tryAllocateProfileLocked", "ResourcePool.availableCPULocked", "ResourcePool.availableMemoryLocked", "ResourcePool.availableDiskLocked",
				"ResourcePool.Stats", "ResourcePool.reset", "ResourcePool.accountingBlockedLocked", "ResourcePool.tenantWithDestinationsLocked", "ResourcePool.allowDestinationLocked",
				"OperationSettlement.ReserveProvisionResources", "ResourcePool.publishResourceSnapshotLocked",
			},
		},
		violation: `package shared
func bypass(store *RetentionStore) {
    _=PrivateInventory{}
    _=PrivateReservationCheck{}
    _=privatePrefix{}
    _=x.inventoryPrefix
    _=x.checkedInventory
    _=x.checkedDevice
    _=x.checkReservedRoots
    _=x.startReaderSet
    _=x.inventoryCheckpoint
    _=x.inventoryMembers
    _=x.PrivateMember
    _=x.PrivateCount
    _=x.ReservePrivateSet
    _=x.privateInventory
    _=x.CheckPrivateReservations
    _=x.PrivateSetStorage
    _=transferLayoutV2{}
    _=TransferLayout{}
    _=x.layoutBody
    _=x.DescribeTransferLayout
    _=x.destinationFrozen
    _=workerExportClosed
    _=x.requireExportAdvance
    _=x.closeExportSet
    _=ClosedExportSet{}
    _=x.closingStore
    _=x.closingChecksum
    _=x.finalExport
    _=x.transferPosition
    _=x.matchesTransfer
    _=x.sealPosition
    _=x.issuedSnapshot
    _=x.CloseExports
    _=x.hasPrivateSeal
    _=x.FrozenLayout
    _=x.snapshotting
    _=x.validateSnapshot
    _=x.encodeSnapshot
    _=x.matchesMembers
    _=ImportSnapshot{}
    _=x.snapshotSeal
    _=x.ReplaysSeal
    _=x.MatchesSealedBooking
    _=x.ManifestSHA256
    _=x.ClosesTransfer
    _=x.snapshotManifest
    _=x.SaveImportSnapshot
    _=x.ReadImportSnapshot
    _=sealTransition{}
    _=x.sealing
    _=x.startRevision
    _=x.priorCheckpoint
    _=destinationSealed
    _=x.completeImportPrefix
    _=x.validatedSealOrigin
    _=x.matchesPass
    _=x.replaceImportOwner
    _=x.encodePrivateSeal
    _=x.bindingCohort
    _=x.compareRecordedSet
    _=x.privateSeal
    _=PrivateImportSeal{}
    _=x.sealStore
    _=x.sealKey
    _=x.sealFence
    _=x.sealCheckpoint
    _=x.CheckPrivateSet
    _=x.ComparePrivateMember
    _=x.SealRecordedSet
    _=x.RetainedImportSeal
    _=x.BoundImportSeal
    _=RecordedComparison{}
    _=x.comparedReading
    _=readerSequence{}
    _=x.sequenceOwner
    _=x.sequenceRevision
    _=x.recordedSequence
    _=x.completeReaderSet
    _=x.RecheckRecordedSet
    _=RecordedReader{}
    _=activeReader{}
    _=x.readerObservation
    _=x.recheckGroup
    _=x.recheckDevice
    _=x.assignment
    _=x.committedReader
    _=x.localClaim
    _=x.localRecord
    _=x.inspectRecorded
    _=x.ReaderOn
    _=x.Observation
    _=x.AnswersReader
    _=x.startRecordedCheck
    _=x.currentReader
    _=x.inspectReader
    _=x.verifyLocalMatch
    _=readerRefusal{}
    _=x.inspectionErr
    _=x.checkReaderStamp
    _=x.compareRecorded
    _=x.CheckReaderPins
    _=x.RecheckRecordedImport
    _=workerLifetime{}
    _=x.checkStorageWork
    _=x.domainContext
    _=x.checkStorageContext
    _=x.storageWork
    _=StageSync{}
    _=x.syncLoan
    _=stageSyncLoan{}
    _=x.loanLock
    _=x.loanClosing
    _=x.checkCompared
    _=x.retireSyncLoan
    _=x.CheckStageSync
    _=x.WithStageSync
    _=stageSyncWindow{}
    _=x.syncWindow
    _=x.windowLock
    _=x.windowClosing
    _=x.windowPin
    _=x.syncAttempted
    _=x.issuedSync
    _=x.closeSyncWindow
    _=x.checkSyncOwner
    _=x.receivedStep
    _=x.RunSender
    _=x.RunReceiver
    _=x.withinWorkerDomain
    _=x.ReconcileExportWorker
    _=x.drainExport
    _=x.claimExport
    _=x.claimImport
    _=x.ExportContext
    _=x.ImportContext
    _=x.CheckExportRun
    _=x.CheckImportRun
    _=x.checkAdapterReturn
    _=x.checkReturnDeadline
    _=PublishedSource{}
    _=x.publishedFor
    _=x.publishedUntil
    _=x.receivedUntil
    _=x.HoldDeliveredImport
    _=x.AssignedScope
    _=RequestImportDrain
    _=ImportReceiver
    _=ImportReceiver{}
    _=x.ReceiverOn
    _=x.ReceiveAndRecord
    _=x.receivePair
    _=x.receiveGroup
    _=x.receiveDevice
    _=x.CommitPrivateImport
    _=x.holdReceipt
    _=x.receiptComparison
    _=x.comparedSetup
    _=x.setupLayout
    _=x.comparedLayout
    _=x.layoutLimit
    _=x.earlierMembers
    _=x.CapturedInodes
    _=x.sameMembers
    _=x.distinctStage
    _=x.coversInstance
    _=x.CheckRecordedStage
    _=RecordedStageFacts{}
    _=readerHold{}
    _=x.ReaderRevision
    _=x.Reading
    _=x.DeviceMajor
    _=x.DeviceMinor
    _=x.GroupSHA256
    _=x.Ordinal
    _=x.workerSettled
    _=x.epochBody
    _=x.encodeReaderChange
    _=x.validReaderRevision
    _=pendingReader{}
    _=x.pendingStore
    _=x.pendingScope
    _=x.pendingHold
    _=x.pendingRevision
    _=x.pendingChecksum
    _=x.readerAt
    _=x.checkReaderEntry
    _=x.finishReaderWait
    _=x.readerGroup
    _=x.claimRecordedReader
    _=x.retireRecordedReader
    _=RecordedImport{}
    _=x.recordedStore
    _=x.recordedScope
    _=x.recordedMember
    _=x.recordedDurable
    _=x.recordedChecksum
    _=x.recordedOwner
    _=x.recordedAt
    _=x.RecordedRetainedImport
    _=x.RecordedBoundImport
    _=x.retainedRecordedOwner
    _=x.boundRecordedOwner
    _=x.ReconcileRetainedReader
    _=x.ReconcileBoundReader
    _=x.reconcileReader
    _=x.CheckRecordedImport
    _=PrivateImportReceipt{}
    _=x.receiptDevice
    _=DrainedImport{}
    _=inspectedImport{}
    _=x.inspectedDrain
    _=x.inspectionContext
    _=x.recordPrivateImport
    _=x.recordMember
    _=x.drainedReceipt
    _=x.DrainPrivateImport
    _=x.receiptOwner
    _=x.receiptStore
    _=x.receiptScope
    _=x.receiptDomain
    _=x.receiptDurable
    _=x.receiptMember
    _=receivedMember{}
    _=x.comparedUntil
    _=x.Facts
    _=receivingStep{}
    _=x.stepOwner
    _=x.stepContext
    _=x.borrowSource
    _=x.sendPermit
    _=SendPermit{}
    _=x.sourcePermit
    _=SourceSender{}
    _=x.sendingOpening
    _=SentSource{}
    _=x.sentOpening
    _=x.sentDomain
    _=x.WithSender
    _=x.SendSource
    _=x.CheckSentSource
    _=x.SendExport
    _=x.sourceWork
    _=x.checkSourceContext
    _=x.stopSend
    _=x.sendState
    _=x.sendStarted
    _=x.sendRetiring
    _=x.sendDone
    _=x.beginSend
    _=x.retireSend
    _=x.confirmSender
    _=x.receivePermit
    _=ReceivePermit{}
    _=x.setupPermit
    _=x.Preparation
    _=StageReceiver{}
    _=x.receivingOpening
    _=receiveOpening{}
    _=x.receiveContext
    _=x.stopReceive
    _=x.receiverBorrow
    _=x.receiverOwner
    _=x.receiveState
    _=x.receiveStarted
    _=x.receiveRetiring
    _=x.receiveDone
    _=x.beginReceive
    _=x.retireReceive
    _=SyncedStage{}
    _=x.syncResult
    _=ReceivedStage{}
    _=x.receivedOpening
    _=x.receivedDomain
    _=x.receivedWork
    _=ComparedStage{}
    _=x.localComparison
    _=x.WithReceiver
    _=x.ReceiveStage
    _=x.ReceiveImport
    _=x.checkStageBorrow
    _=x.confirmReader
    _=x.withImportOwner
    _=x.checkImportReturn
    _=x.checkReturnedImportOwner
    _=x.Comparison
    _=worker.ImportReturn{}
    _=worker.CheckedImport{}
    _=x.CheckReturnedImportDomain
    _=x.CheckImportReturn
    _=x.BindRelease
    _=worker.ReleasePins{}
    _=x.sourcePinSpent
    _=SourcePin{}
    _=sourceBinding{}
    _=sys.PinSource
    _=sys.CaptureSource
    var _ sys.SourceRoot
    _=x.pinnedRead
    _=x.readOrigin
    _=x.readTree
    _=x.readStore
    _=x.readDevice
    _=x.readAttached
    _=attachedExport{}
    _=x.attachSource
    _=x.boundRead
    _=x.retainedStorage
    _=sys.CheckRetainedExport
    _=x.checkExportJournal
    _=x.checkReturnedOwner
    _=x.attachedOpening
    _=x.checkExportReturn
    _=sys.CheckReturnedDomain
    _=worker.ExportReturn{}
    _=worker.CheckedExport{}
    _=sys.CheckSendingAttempt
    _=sys.CheckExportReturn
    _=sys.CheckSource
    _=sys.CheckReservations
    _=x.reservedSourceIDs
    _=x.withExportOwner
    _=sys.CheckBorrow
    _=errExportLockBusy
    _=x.sourceOpenSpent
    _=ExportPermit{}
    _=x.exportPermit
    _=x.claimedExport
    _=x.matchesSource
    _=x.activeSource
    _=sourceOpening{}
    _=ExportGuard{}
    _=sys.WithSource
    _=x.pinSpent
    _=x.setupOrigin
    _=x.setupTree
    _=x.setupAttached
    _=x.pinnedSetup
    _=StagePin{}
    _=setupBinding{}
    _=sys.CaptureStage
    _=sys.PinStage
    _=attachedImport{}
    _=x.attachStorage
    _=x.checkImportJournal
    _=x.journalOwner
    _=x.attachedTree
    _=x.attachmentCaller
    _=x.checkAttachment
    _=x.checkStorage
    _=sys.PhaseAt
    _=sys.CheckEmptyImport
    _=sys.CheckDeliveredImport
    _=sys.StageRoot
    _=claimedWorkerDomain{}
    _=x.expectedDomain
    _=x.requireWorkerClaim
    _=x.requireDomain
    _=x.importClaimAt
    _=x.completedSetup
    _=StageReceipt{}
    _=preparedImport{}
    _=x.afterSetup
    _=x.preparedLaunch
    _=x.executionClaim
    _=sys.ReaderClaim
    _=sys.ReaderAttempt
    _=sys.CheckedReaderClaim
    _=sys.ReaderRecord
    _=sys.LocalMatch
    _=sys.ReserveRecheck
    _=sys.Recheck
    _=sys.CheckLocalMatch
    _=sys.CheckReaderAttempt
    _=sys.CheckReaderClaim
    _=sys.ReserveLaunch
    _=sys.CheckAttempt
    _=sys.LaunchAttempt
    _=sys.LaunchClaim
    _=sys.CheckExportClaim
    _=sys.CheckImportClaim
    _=StagePermit{claimedImport:&l}
    _=StageGuard{activePreparation:&preparationScope{}}
    l.preparationSpent=nil
    _=l.stagePermit
    _=l.matchesStage
    _=i.WithExclusive
    _=p.WithStage
    r.Received=&receivedPrefix{Members:[]receivedMember{{Epoch:1}}}
    _=workerReceived
    _=workerCleared
    _=destinationReceived
    _=destinationCleared
    _=r.preserveReceived
    _=r.checkImportInstance
    _=r.validateReceived
    _=importSetBinding{}
    _=r.Booking.ImportSet
    _=r.bindImportSet
    _=r.describedImport
    _=d.WithIdle
    _=j.validWorker
    _=e.importMarker
    _=j.afterWorker
    _=g.checkWorker
    _=e.spendLaunch
    _=e.DomainSHA256
    _=workerClaimed
    _=workerDirty
    _=destinationWorking
    _=destinationDirty
    _=workerGuard{idleGroup:i,volumeDevice:v}
    _=exportLaunch{sendingPair:p,launchGuard:g}
    _=importLaunch{pullingPair:p,launchGuard:g}
    _=workerDrained
    _=destinationDrained
    _=e.reconcileWorker
    _=e.requirePreviousWorker
    _=e.epochSettled
    _=s.drainImport
    _=PairedExport{exportAttemptReceipt:a,senderLink:l}
    _=PairedImport{importAttemptReceipt:b,receiverLink:m}
    _=stream.PairExport
    _=stream.PairImport
    _=workerPhase("arbitrary")
    _=workerAdmitted
    _=workerUnused
    _=ExportAttempt{sending:&exportAttempt{}}
    _=ImportAttempt{pulling:&importAttempt{}}
    _=e.admitWorker
    _=store.admitImport
    _=e.requireWorker
    _=stream.ConfirmExport
    _=stream.ConfirmImport
    _=r.ExportSHA256
    _=e.exportCommitment
    _=exportEpochs
    _=importEpochs
    _=epochJournal("other")
    _=r.encodeExportEpoch
    _=r.encodeImportEpoch
    _=j.writeEpoch
    _=j.dropUnused
    r.exportCheckpoint=epochCheckpoint{}
    r.importCheckpoint=epochCheckpoint{}
    _=p.checkExportScope
    _=r.checkImportScope
    _=store.retireImport
    _=checkpoint.retireUnused
    _=store.importOwner
    _=pin.exportOwner
    store.migrationAuthority = myAuthority
    _=closeProtection{}
    _=RetainedSourcePin{store,claim,stopBinding}
    _=store.inspectImport
    _=CloseSettlement{}.currentExportLocked
    _=closedRunningReceipt{store,rec}
    _=armedCloseReceipt{receipt}
    _=s.closedRunningOwner
    _=s.requireArmedReceipt
    _=r.stoppedRecord
    _=store.abortClosedRunning
    _=readSourceMetadata
    _=advanceProtectedClose
    _=newClosePhysicalSubject
    _=CloseSettlement{}.recordProtectedClose
    _=CloseSettlement{}.closeProtectionFor
    _=store.proveCloseRetentionLocked
    _=CloseSettlement{}.closeInventory
    _=CloseSettlement{}.completeTerminal
    _=CloseSettlement{}.commitTerminalLocked
    _=CallbackStore{}.resolveCloseIntentLocked
    _=newCompleteCloseLeaseMutation
    _=store.pinRetainedSource
    _=writeMigrationSource
    _=RetainedSourcePin{sourceClaim:record}
    _=RunningDestinationReservation{liveBookingKey:"stolen",liveBookingFence:1}
    _=BoundDestination{boundReservation:fake,boundCohort:stolen}
    _=store.changeDestination
    _=store.reserveBooking
    _=store.abortBooking
    _=store.heldDestination
    _=newDestinationRecord
    _=stoppedExtension{}
    _=DestinationReservation{bookingKey:"stolen",bookingFence:1}
    _=store.destinationConfig.Pool.writeDestination
    store.destinationConfig.Pool.destinations=destinationLedger{}
    _=migrationDestinationsBucket
    _=RunningSourcePin{runningSource:fake,runningFence:5}
    store.runningConfig=RunningSourceConfig{}
    store.sourceCommands.Unlock()
    _=writeRunningRequest
    _=runningOwner
    _=runningBuckets
    _=runningRequestsBucket
    _=runningOwnersBucket
    _=runningSlotMarker
    _=sourceSlot{sourceStore:store,slotKey:"fake"}.allocateSourceFence
    _=CloseSettlement{}.sourceSlotFor
    slot:=sourceSlot{store,"fake",0}
    slot.slotSequence=0
    _=migrationSourcesBucket
}`,
	},
}

const importNamespaceLiteral = ".fred-xfs-import-"

// debug/elf.NewFile parses a reader. os.NewFile takes ownership of an
// FD. Only grant the parser exception for an explicit import selector.
// Reject dot imports or a second binding of a parser name in this file.
// No local variable may impersonate the package through shadowing.
func loaderParserReferences(file *ast.File) (map[*ast.Ident]bool, bool) {
	names := map[string]bool{}
	for _, spec := range file.Imports {
		path, err := strconv.Unquote(spec.Path.Value)
		if err != nil || path != "debug/elf" {
			continue
		}
		name := "elf"
		if spec.Name != nil {
			name = spec.Name.Name
		}
		switch name {
		case "_":
			continue
		case ".":
			return nil, false
		}
		names[name] = true
	}
	if len(names) == 0 {
		return nil, true
	}
	refs := map[*ast.Ident]bool{}
	clearName := true
	ast.PreorderStack(file, nil, func(n ast.Node, stack []ast.Node) bool {
		id, ok := n.(*ast.Ident)
		if !ok || !names[id.Name] {
			return true
		}
		switch parent := stack[len(stack)-1].(type) {
		case *ast.ImportSpec:
		case *ast.SelectorExpr:
			if parent.X == id && parent.Sel.Name == "NewFile" {
				refs[parent.Sel] = true
			}
		default:
			clearName = false
		}
		return true
	})
	if !clearName {
		return nil, false
	}
	return refs, true
}

func TestMigrationLoaderFileAuthority(t *testing.T) {
	for _, tc := range []struct {
		code string
		want bool
	}{
		{`import "debug/elf"
func (r loaderRelease) matchesLoader(){ _ = elf.NewFile }`, true},
		{`import parser "debug/elf"
func (r loaderRelease) matchesLoader(){ _ = parser.NewFile }`, true},
		{`import "os"
func (r loaderRelease) matchesLoader(){ _ = os.NewFile }`, false},
		{`import elf "os"
func (r loaderRelease) matchesLoader(){ _ = elf.NewFile }`, false},
		{`import . "os"
func (r loaderRelease) matchesLoader(){ _ = NewFile }`, false},
		{`import "debug/elf"
func (r loaderRelease) copyLoader(){ _ = elf.NewFile }`, false},
		{`import . "debug/elf"
func (r loaderRelease) copyLoader(){ _ = NewFile }`, false},
		{`import _ "debug/elf"
import "os"
func (r loaderRelease) copyLoader(){ _ = os.NewFile }`, true},
		{`import "debug/elf"
func (elf loaderRelease) matchesLoader(){ _ = elf.NewFile }`, false},
		{`import "debug/elf"
func (r loaderRelease) matchesLoader(elf other){ _ = elf.NewFile }`, false},
		{`import parser "debug/elf"
func (r loaderRelease) matchesLoader(){ parser := other{}; _ = parser.NewFile }`, false},
		{`import parser "debug/elf"
func (r loaderRelease) copyLoader(parser other){ _ = parser.NewFile }`, false},
	} {
		file, err := parser.ParseFile(token.NewFileSet(), "file.go", "package worker\n"+tc.code, parser.SkipObjectResolution)
		require.NoError(t, err)
		var got []bool
		for _, b := range migrationBoundaries {
			if b.dir == "internal/backend/shared/internal/worker" {
				b.scan(file, func(_ string, name string, allowed bool) {
					if name == "NewFile" || name == "debug/elf.NewFile" {
						got = append(got, allowed)
					}
				})
			}
		}
		require.NotEmpty(t, got, tc.code)
		for _, allowed := range got {
			require.Equal(t, tc.want, allowed, tc.code)
		}
	}
}

func (b migrationBoundary) scan(file *ast.File, visit func(string, string, bool)) {
	var parsers map[*ast.Ident]bool
	unambiguous := true
	if _, guard := b.allowed["debug/elf.NewFile"]; guard {
		parsers, unambiguous = loaderParserReferences(file)
		if !unambiguous {
			visit("ambiguous debug/elf import", "debug/elf.NewFile", false)
		}
	}
	for _, decl := range file.Decls {
		inspect := func(site string, node ast.Node) {
			ast.Inspect(node, func(n ast.Node) bool {
				// Keyed fields alone do not catch positional construction.
				if lit, ok := n.(*ast.CompositeLit); ok {
					if id, ok := lit.Type.(*ast.Ident); ok {
						name := id.Name + "{}"
						if allowed, guarded := b.allowed[name]; guarded {
							visit(site, name, slices.Contains(allowed, site))
						}
					}
				}
				// Also catch a copied path prefix, including raw and escaped
				// string literals. This is a tripwire, not constant evaluation.
				if lit, ok := n.(*ast.BasicLit); ok && lit.Kind == token.STRING {
					if allowed, guarded := b.allowed[importNamespaceLiteral]; guarded {
						if value, err := strconv.Unquote(lit.Value); err == nil && strings.Contains(value, importNamespaceLiteral) {
							visit(site, importNamespaceLiteral, slices.Contains(allowed, site))
						}
					}
				}
				if ident, ok := n.(*ast.Ident); ok {
					name := ident.Name
					if parsers[ident] {
						name = "debug/elf.NewFile"
					}
					if allowed, guarded := b.allowed[name]; guarded {
						// With an ambiguous import even a site allowed to call
						// os.NewFile cannot prove which NewFile it selected.
						knownSelector := name != "NewFile" || unambiguous
						visit(site, name, knownSelector && slices.Contains(allowed, site))
					}
				}
				return true
			})
		}
		switch d := decl.(type) {
		case *ast.FuncDecl:
			inspect(functionKey(d), d)
		case *ast.GenDecl:
			for _, spec := range d.Specs {
				site := "package scope"
				switch spec := spec.(type) {
				case *ast.TypeSpec:
					site = "type " + spec.Name.Name
				case *ast.ValueSpec:
					// Allowing all package-level code would also permit
					// an alias, closure or method value in an initializer.
					if len(spec.Names) == 1 {
						site = "declaration " + spec.Names[0].Name
					}
				}
				inspect(site, spec)
			}
		}
	}
}

// Exercise the toolchain's access check, independent of identifier names.
// The normal package tests compile the same import inside backend/shared.
func TestMigrationTransportRequiresOwner(t *testing.T) {
	for _, pkg := range []string{"stream", "worker"} {
		cmd := exec.CommandContext(t.Context(), "go", "list", "-mod=readonly", "./internal/testutil/testdata/foreign"+pkg)
		cmd.Dir = repoRoot(t)
		body, err := cmd.CombinedOutput()
		require.Error(t, err)
		require.Contains(t, string(body), "use of internal package github.com/manifest-network/fred/internal/backend/shared/internal/"+pkg+" not allowed")
	}
}

// The compiler excludes all callers outside shared. Inside it only
// the stream and worker packages may touch a process relay, and their
// own scans pin each entry point to an exact owner. Include subpackages.
func TestMigrationRelayNeedsWorker(t *testing.T) {
	const stream = "internal/backend/shared/internal/stream"
	const worker = "internal/backend/shared/internal/worker"
	names := []string{"PrepareSender", "PrepareReceiver", "DiscardSender", "DiscardReceiver", "AbandonPublication", "BindSender", "BindReceiver", "JoinSender", "JoinReceiver", "PublishDescription", "ReadDelivery", "CheckReaderWindow", "CheckSenderWindow", "SenderDeadline"}
	requireMigrationOwners(t, stream, worker, names)
	requireMigrationOwners(t, "internal/backend/shared", worker, []string{"SendExport", "ReceiveImport"})
}

func requireMigrationOwners(t *testing.T, owner, worker string, names []string) {
	t.Helper()
	b := migrationBoundary{allowed: map[string][]string{}}
	for _, name := range names {
		b.allowed[name] = nil
		for _, dir := range []string{owner, worker} {
			pinned := false
			for _, guard := range migrationBoundaries {
				if guard.dir == dir {
					_, pinned = guard.allowed[name]
				}
			}
			require.True(t, pinned, "%s must pin %s", dir, name)
		}
	}
	root := repoRoot(t)
	walkGoFiles(t, filepath.Join(root, "internal/backend/shared"), root, func(rel string, file *ast.File, _ *token.FileSet) {
		dir := filepath.ToSlash(filepath.Dir(rel))
		if dir == owner || dir == worker {
			return
		}
		b.scan(file, func(site, name string, _ bool) {
			t.Errorf("%s %s reaches process relay %s", rel, site, name)
		})
	})
	for _, name := range names {
		file, err := parser.ParseFile(token.NewFileSet(), "bypass.go", "package shared\nvar alias = x."+name, parser.SkipObjectResolution)
		require.NoError(t, err)
		var caught []string
		b.scan(file, func(_ string, n string, ok bool) {
			if !ok {
				caught = append(caught, n)
			}
		})
		require.Equal(t, []string{name}, caught)
	}
}

// Even code in shared can only use the launch owner. The nested command
// alone obtains an invocation, and only in its main function. Count
// identifiers to catch package aliases, dot imports and function values.
func TestMigrationLoaderRequiresDisposableCommand(t *testing.T) {
	root := repoRoot(t)
	cmd := exec.CommandContext(t.Context(), "go", "list", "-mod=readonly", "./internal/backend/shared/testdata/foreignloader")
	cmd.Dir = root
	cmd.Env = append(cmd.Environ(), "GOOS=linux")
	body, err := cmd.CombinedOutput()
	require.Error(t, err)
	require.Contains(t, string(body), "use of internal package github.com/manifest-network/fred/internal/backend/shared/internal/worker/internal/bootstrap not allowed")

	const base = "internal/backend/shared/internal/worker/"
	const entry = base + "cmd/fred-rsync-loader/main_linux.go"
	const loader = base + "loader_linux.go"
	const reader = base + "reader_linux.go"
	const verification = base + "internal/bootstrap/verification_linux.go"
	const invocation = base + "internal/bootstrap/invocation_linux.go"
	references := func(file *ast.File, path string) (map[string]int, int) {
		b := migrationBoundary{allowed: map[string][]string{"RunRsyncLoader": {"main"}, "RunStageReader": {"main"}, "RunRecoveryReader": {"main"}}}
		// The bootstrap package is internal to worker. Other packages
		// under shared have unrelated methods named Current.
		if strings.HasPrefix(path, base) {
			b.allowed["Current"] = []string{"main"}
			b.allowed["CurrentVerification"] = []string{"main"}
			b.allowed["CurrentRecheck"] = []string{"main"}
		}
		calls := map[string]int{}
		violations := 0
		b.scan(file, func(site, name string, allowed bool) {
			if site == name && ((path == loader && name == "RunRsyncLoader") || (path == invocation && name == "Current") ||
				(path == reader && (name == "RunStageReader" || name == "RunRecoveryReader")) ||
				(path == verification && (name == "CurrentVerification" || name == "CurrentRecheck"))) {
				return
			}
			if allowed && path == entry {
				calls[name]++
			} else {
				violations++
			}
		})
		return calls, violations
	}
	foundEntry := false
	walkGoFiles(t, filepath.Join(root, "internal/backend/shared"), root, func(rel string, file *ast.File, _ *token.FileSet) {
		calls, violations := references(file, rel)
		require.Zero(t, violations, rel)
		if rel == entry {
			foundEntry = true
			require.Equal(t, map[string]int{"RunRsyncLoader": 1, "Current": 1, "RunStageReader": 1, "CurrentVerification": 1, "RunRecoveryReader": 1, "CurrentRecheck": 1}, calls)
		}
	})
	require.True(t, foundEntry)
	for _, misuse := range []struct{ path, code string }{
		{entry, "var alias = worker.RunRsyncLoader"},
		{"internal/backend/shared/other.go", "func main(){ worker.RunRsyncLoader(bootstrap.Current()) }"},
		{entry, "func other(){ _ = RunRsyncLoader }"},
		{entry, "var current = bootstrap.Current"},
		{loader, "func other(){ _ = bootstrap.Current() }"},
		{base + "other.go", "func main(){ _ = Current() }"},
		{entry, "var alias = worker.RunRecoveryReader"},
		{"internal/backend/shared/other.go", "func main(){ worker.RunRecoveryReader(bootstrap.CurrentRecheck()) }"},
		{entry, "func other(){ _ = RunRecoveryReader }"},
		{entry, "var current = bootstrap.CurrentRecheck"},
		{reader, "func other(){ _ = bootstrap.CurrentRecheck() }"},
		{base + "other.go", "func main(){ _ = CurrentRecheck() }"},
		{entry, "var alias = worker.RunStageReader"},
		{"internal/backend/shared/other.go", "func main(){ worker.RunStageReader(bootstrap.CurrentVerification()) }"},
		{entry, "func other(){ _ = RunStageReader }"},
		{entry, "var current = bootstrap.CurrentVerification"},
		{reader, "func other(){ _ = bootstrap.CurrentVerification() }"},
		{base + "other.go", "func main(){ _ = CurrentVerification() }"},
	} {
		file, err := parser.ParseFile(token.NewFileSet(), "bypass.go", "package main\n"+misuse.code, parser.SkipObjectResolution)
		require.NoError(t, err)
		_, violations := references(file, misuse.path)
		require.Equal(t, 1, violations, misuse.code)
	}
}

// Package discovery must still work for developer tools on macOS.
// Neither a worker launcher nor a storage writer may be selected there.
// This checks build constraints, without requiring a macOS toolchain.
func TestMigrationPlatformBoundaries(t *testing.T) {
	for _, target := range []string{"linux", "darwin"} {
		cmd := exec.CommandContext(t.Context(), "go", "list", "-mod=readonly", "-f", `{{.Name}} {{join .GoFiles " "}} {{join .TestGoFiles " "}} {{join .XTestGoFiles " "}}`,
			"./internal/backend/docker", "./internal/backend/shared", "./internal/backend/shared/internal/stream", "./internal/backend/shared/internal/worker")
		cmd.Dir = repoRoot(t)
		cmd.Env = append(cmd.Environ(), "GOOS="+target, "GOARCH=arm64", "CGO_ENABLED=0")
		body, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", body)
		picked := strings.Fields(string(body))
		if target == "darwin" {
			var worker []string
			for line := range strings.SplitSeq(string(body), "\n") {
				fields := strings.Fields(line)
				if len(fields) > 0 && fields[0] == "worker" {
					worker = append(worker, fields[1:]...)
				}
			}
			require.Equal(t, []string{"doc.go"}, worker)
		}

		for _, name := range []string{"storage_mutation_guard_import_linux.go", "migration_worker_linux.go", "migration_preparation_linux.go", "monitor_linux.go",
			"migration_worker_linux_test.go", "migration_preparation_linux_test.go", "pump_linux_test.go"} {
			require.Equal(t, target == "linux", slices.Contains(picked, name), "%s %s", target, name)
		}
		for _, name := range []string{"migration_worker_nonlinux.go", "monitor_nonlinux.go",
			"migration_worker_nonlinux_test.go", "monitor_nonlinux_test.go"} {
			require.Equal(t, target != "linux", slices.Contains(picked, name), "%s %s", target, name)
		}
	}
}

func TestMigrationAuthority(t *testing.T) {
	root := repoRoot(t)
	for _, boundary := range migrationBoundaries {
		used := map[string]map[string]bool{}
		walkGoFiles(t, filepath.Join(root, boundary.dir), root, func(rel string, file *ast.File, _ *token.FileSet) {
			if filepath.ToSlash(filepath.Dir(rel)) != boundary.dir {
				return
			}
			boundary.scan(file, func(site, name string, allowed bool) {
				if !allowed {
					t.Errorf("%s %s reaches migration authority %s", rel, site, name)
				}
				if used[name] == nil {
					used[name] = map[string]bool{}
				}
				used[name][site] = true
			})
		})
		file, err := parser.ParseFile(token.NewFileSet(), "misuse.go", boundary.violation, parser.SkipObjectResolution)
		require.NoError(t, err)
		caught := map[string]bool{}
		boundary.scan(file, func(_ string, name string, allowed bool) {
			if !allowed {
				caught[name] = true
			}
		})
		for name, owners := range boundary.allowed {
			// Some operations have no legitimate owner in this package.
			// Keep a negative fixture even before the first producer exists.
			if len(owners) == 0 {
				require.Empty(t, used[name], "forbidden production use of %s", name)
			} else {
				// An obsolete owner still permits future access at that site.
				for _, owner := range owners {
					if !used[name][owner] {
						t.Errorf("%s: unused authority %s for %s", boundary.dir, name, owner)
					}
				}
			}
			require.True(t, caught[name], "guard missed a deliberate bypass of %s", name)
		}
	}
}

func TestMigrationNamespaceRejectsPackageAliases(t *testing.T) {
	var docker migrationBoundary
	for _, b := range migrationBoundaries {
		if b.dir == "internal/backend/docker" {
			docker = b
			break
		}
	}
	require.NotEmpty(t, docker.allowed)
	for _, tc := range []struct{ code, name string }{
		{"const xfsImportPrefix = \".fred-xfs-import-\"\nconst alias = xfsImportPrefix", "xfsImportPrefix"},
		{"var a,b = true,xfsImportPrefix", "xfsImportPrefix"},
		{"var next = func() string { return xfsImportPrefix }", "xfsImportPrefix"},
		{"var parse = parseXFSImportName", "parseXFSImportName"},
		{"const linuxFSIOCFSSetXAttr = 1\nconst move = linuxFSIOCFSSetXAttr", "linuxFSIOCFSSetXAttr"},
		{"var call = func() uintptr { return linuxFSIOCFSSetXAttr }", "linuxFSIOCFSSetXAttr"},
		{"var a,b = true,linuxFSIOCFSSetXAttr", "linuxFSIOCFSSetXAttr"},
		{"const literal = `tmp/.fred-xfs-import-45`", importNamespaceLiteral},
		{"const escaped = \"\\x2efred-xfs-import-\"", importNamespaceLiteral},
	} {
		file, err := parser.ParseFile(token.NewFileSet(), "misuse.go", "package docker\n"+tc.code, parser.SkipObjectResolution)
		require.NoError(t, err)
		var rejected []string
		docker.scan(file, func(_ string, name string, allowed bool) {
			if !allowed {
				rejected = append(rejected, name)
			}
		})
		require.Equal(t, []string{tc.name}, rejected, tc.code)
	}
}
