package main

// Required release coverage remains the same as the prior verifier.

var executables = []string{
	"bridge/mautrix-whatsapp-call-bridge",
	"go-runtime/worker/mautrix-whatsapp-call-worker",
}

var payload = []string{
	"go-runtime/worker/Dockerfile",
	"go-runtime/compose.go-worker.yml",
	"go-runtime/compose.initial-go.yml",
	"bridge/Dockerfile",
	"go-runtime/README.md",
	"licenses/AGPL-3.0.txt",
	"licenses/LIVEKIT-GO-LICENSE.txt",
	"licenses/MAUTRIX-LICENSE-EXCEPTIONS.txt",
	"licenses/MEOWCALLER-MIT.txt",
	"licenses/OPUS-BSD.txt",
	"BUILD-RECORD.json",
}

var checks = []string{
	"TestGoGroupInviteRevalidatesExactCallerAndDropsRetiredGeneration",
	"TestFreshGoPreparationRejectsFallbackAndForeignReplayBeforeAnyIssuance",
	"TestGoGroupInviteRefusesUnscopedAndChangedDevice",
	"TestGoDirectVideoMutesWithoutStoppingNegotiatedCameraUntilWithdrawal",
	"TestProductionFrameDeadlineStillRetiresTheCodec",
	"TestMigratedBackupBindingRefusesMissingAndChangedNativeRecovery",
	"TestMigrationWorkflowOnlyPublishesEnabledConfigAfterValidatedNativeFallback",
	"TestProvisioningOverlayKeepsNativeCredentialsOutOfCallServices",
	"TestBootstrapNewGoDeviceCommitsProfileWithoutFallback",
	"TestGoDeviceKeyMaintenanceStaggersAndStopsWithRetiredProfile",
	"TestGoCutoverWaitsForWorkerAndRestoresNativeOnAnyMutationFailure",
	"TestAuthorizedRoomBackupReconcilesLostReplyWithoutAnotherWrite",
	"TestGoCutoverReadinessIsNotGenericServiceHealth",
	"TestGoCutoverOverlayChangesOnlyTheSelectedConnectorSocket",
	"TestCompiledWorkerWireCheckPreservesDisabledHealthAndBoundedAdmission",
	"TestSharedWorkerSocketRequiresPinnedGroupAndNonWritableDirectoryChain",
	"TestCutoverRequiresExactSharedReplayDirectoryAndRetainsOldCallBarriers",
	"TestMigrationReadsOnlyMatchingNativeRecoveryAndNoNativeToken",
	"TestScopedMigrationIssuanceStoresOneFreshDeviceWithoutReadingOrReplacingFallbackToken",
	"TestNewGroupObserverRecognizesOnlyTheExactPreviouslyOwnedChildWithdrawal",
	"TestGroupWireRequestsANewerEpochOnlyAfterExactRetirementWitness",
	"TestGoGroupUplinkOpensOnlyAfterPriorVideoStopOnWire",
	"TestGoGroupWhatsAppVideoPublishesOnlyTheAcceptedParticipantAndRole",
	"TestScopeSupportsAllSlotsAndRejectsStaleCompletionsAfterRejoin",
}

var parityChecks = []string{
	"TestAggregateGatewayResumesMediaAndInvitesOnSameCall",
	"TestCallLinkRecoveryRequiresExactReservationAndFreshAudienceCheck",
	"TestProviderPickupDoesNotCommitAfterAbsoluteDeadline",
	"TestRepeatedRecoveryCutsOverNewGatewayQueuesWithoutDuplicateAnswer",
	"TestPairStagesBothInterruptedTargetsBeforeSelectingEither",
	"TestPairStageLeavesHealthyReceiveRoomUntouched",
	"TestPeerManifestAbsenceRequiresCurrentMatrixProofAndNeverRevivesOldSID",
	"TestPeerReappearanceWaitsOnlyForAuthenticatedAbsence",
	"TestIndependentGroupSlotRejoinUnderGatewayTraffic",
	"TestIndependentGroupHumanRecoveryRetiresProviderAudioAndVideoBeforeResuming",
	"TestIndependentGroupHumanOnlyRetriesAnExactPhysicalReappearance",
	"TestIndependentGroupControllerTransportKeepsTheExactOriginalKeyAudience",
	"TestIndependentGroupControllerStopsOldProviderLanesBeforePhysicalRejoin",
	"TestGroupControllerReplacementPreservesOnlyOriginalOwnedMembershipAfterEpochRetires",
	"TestIndependentGroupChildrenReplaceDistinctSlotsDuringOneOutage",
	"TestGroupRecoveryBoundsConcurrentChildAttemptsAndCleansUpWaiters",
	"TestProfiledGroupRecoveryKeepsOrderedControlsDuringTransportGap",
	"TestGroupControlJournalCannotStoreAControlFromAnotherBinding",
	"TestGroupPublisherSuspensionCannotOvertakeOrderedControl",
}
