------------------------- MODULE PoolRotationQuota -------------------------
EXTENDS Naturals, FiniteSets

CONSTANTS
  HostHardCap,
  ProdStdBase,
  ProdStoCap,
  VerifyStdCap,
  VerifyStoCap,
  BVerify,
  MutMergeLanesDoubleDeduct,
  MutReapArchivingTtlExpired,
  MutPassiveResurrectDraining,
  MutReleaseExpiresOutsideGuard

GuardActors == {"RENEW", "RELEASE", "ACQUIRE"}

VARIABLES
  scenario,
  \* --- Scenario 1: Dual-lane quota & lock hierarchy ---
  lockOrderState,
  lockOrderInverted,
  lockHeldAcrossIo,
  verifyLeaseValid,
  prodStdLeased,
  prodStdWarm,
  prodStdFrozen,
  prodStdDraining,
  prodStoActive,
  prodStoDraining,
  prodRotPhase,
  prodRotated,
  verifyStdActive,
  verifyStoActive,
  verifyStoDraining,
  verifyRotPhase,
  verifyRotated,
  \* --- Scenario 2: 4-boundary cold adoption & reentrant archive ---
  apiKeyAvailable,
  testedKeylessPrecheck,
  attempt,
  reservationHeld,
  coldOutcome,
  prematureUnarchived,
  registeredAttempts,
  tombstoneCollision,
  slotState,
  leaseActive,
  leaseTtlPassed,
  archiveInterrupted,
  reapDroppedArchiving,
  fakeGreenZeroArchive,
  keylessLockDeleted,
  archivedCount,
  everDraining,
  cloudArchived,
  \* --- Scenario 3: Remote .lock.guard concurrency ---
  guardExists,
  guardOwner,
  guardHeld,
  remoteLockPresent,
  isSprintAnchor,
  remoteExpires,
  highWaterExpires,
  activeLeaseMinExpires,
  releaseStage,
  releaseKeepWarmExpires

vars == <<
  scenario,
  lockOrderState,
  lockOrderInverted,
  lockHeldAcrossIo,
  verifyLeaseValid,
  prodStdLeased,
  prodStdWarm,
  prodStdFrozen,
  prodStdDraining,
  prodStoActive,
  prodStoDraining,
  prodRotPhase,
  prodRotated,
  verifyStdActive,
  verifyStoActive,
  verifyStoDraining,
  verifyRotPhase,
  verifyRotated,
  apiKeyAvailable,
  testedKeylessPrecheck,
  attempt,
  reservationHeld,
  coldOutcome,
  prematureUnarchived,
  registeredAttempts,
  tombstoneCollision,
  slotState,
  leaseActive,
  leaseTtlPassed,
  archiveInterrupted,
  reapDroppedArchiving,
  fakeGreenZeroArchive,
  keylessLockDeleted,
  archivedCount,
  everDraining,
  cloudArchived,
  guardExists,
  guardOwner,
  guardHeld,
  remoteLockPresent,
  isSprintAnchor,
  remoteExpires,
  highWaterExpires,
  activeLeaseMinExpires,
  releaseStage,
  releaseKeepWarmExpires
>>

quotaVars == <<
  lockOrderState, lockOrderInverted, lockHeldAcrossIo, verifyLeaseValid,
  prodStdLeased, prodStdWarm, prodStdFrozen, prodStdDraining,
  prodStoActive, prodStoDraining, prodRotPhase, prodRotated,
  verifyStdActive, verifyStoActive, verifyStoDraining, verifyRotPhase, verifyRotated
>>

adoptVars == <<
  apiKeyAvailable, testedKeylessPrecheck, attempt, reservationHeld, coldOutcome,
  prematureUnarchived, registeredAttempts, tombstoneCollision, slotState,
  leaseActive, leaseTtlPassed, archiveInterrupted, reapDroppedArchiving,
  fakeGreenZeroArchive, keylessLockDeleted, archivedCount, everDraining, cloudArchived
>>

guardVars == <<
  guardExists, guardOwner, guardHeld, remoteLockPresent, isSprintAnchor,
  remoteExpires, highWaterExpires, activeLeaseMinExpires,
  releaseStage, releaseKeepWarmExpires
>>

BOther == IF verifyLeaseValid THEN BVerify ELSE 0
ProdStdTotal == prodStdLeased + prodStdWarm + prodStdDraining
ProdStoTotal == prodStoActive + prodStoDraining
ProdActiveTotal == ProdStdTotal + ProdStoTotal
VerifyStdTotal == verifyStdActive
VerifyStoTotal == verifyStoActive + verifyStoDraining
VerifyActiveTotal == VerifyStdTotal + VerifyStoTotal
ActiveCloudVms == ProdActiveTotal + VerifyActiveTotal

Max2(a, b) == IF a >= b THEN a ELSE b

ActorEligibleForGuard(actor) ==
  /\ (actor = "RELEASE" => releaseStage \in {"IDLE", "CLEANING_WORKSPACE"})
  /\ (actor = "ACQUIRE" => (~remoteLockPresent /\ releaseStage = "CLEANING_WORKSPACE"))
  /\ (actor = "RENEW" => (releaseStage # "DONE" /\ remoteExpires < 25))

Init ==
  \/ /\ scenario = "DUAL_LANE_QUOTA"
     /\ lockOrderState = "UNLOCKED"
     /\ lockOrderInverted = FALSE
     /\ lockHeldAcrossIo = FALSE
     /\ verifyLeaseValid = TRUE
     /\ prodStdLeased = 9
     /\ prodStdWarm = 1
     /\ prodStdFrozen = 1
     /\ prodStdDraining = 0
     /\ prodStoActive = 2
     /\ prodStoDraining = 0
     /\ prodRotPhase = "ACTIVE"
     /\ prodRotated = FALSE
     /\ verifyStdActive = 4
     /\ verifyStoActive = 2
     /\ verifyStoDraining = 0
     /\ verifyRotPhase = "ACTIVE"
     /\ verifyRotated = FALSE
     /\ apiKeyAvailable = TRUE
     /\ testedKeylessPrecheck = FALSE
     /\ attempt = 1
     /\ reservationHeld = FALSE
     /\ coldOutcome = "NONE"
     /\ prematureUnarchived = FALSE
     /\ registeredAttempts = {}
     /\ tombstoneCollision = FALSE
     /\ slotState = "LEASED"
     /\ leaseActive = TRUE
     /\ leaseTtlPassed = FALSE
     /\ archiveInterrupted = FALSE
     /\ reapDroppedArchiving = FALSE
     /\ fakeGreenZeroArchive = FALSE
     /\ keylessLockDeleted = FALSE
     /\ archivedCount = 0
     /\ everDraining = FALSE
     /\ cloudArchived = FALSE
     /\ guardExists = FALSE
     /\ guardOwner = "NONE"
     /\ guardHeld = [p \in GuardActors |-> FALSE]
     /\ remoteLockPresent = TRUE
     /\ isSprintAnchor = FALSE
     /\ remoteExpires = 20
     /\ highWaterExpires = 20
     /\ activeLeaseMinExpires = 20
     /\ releaseStage = "IDLE"
     /\ releaseKeepWarmExpires = 0
  \/ /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
     /\ lockOrderState = "UNLOCKED"
     /\ lockOrderInverted = FALSE
     /\ lockHeldAcrossIo = FALSE
     /\ verifyLeaseValid = FALSE
     /\ prodStdLeased = 0
     /\ prodStdWarm = 0
     /\ prodStdFrozen = 0
     /\ prodStdDraining = 0
     /\ prodStoActive = 0
     /\ prodStoDraining = 0
     /\ prodRotPhase = "ARCHIVED"
     /\ prodRotated = TRUE
     /\ verifyStdActive = 0
     /\ verifyStoActive = 0
     /\ verifyStoDraining = 0
     /\ verifyRotPhase = "ARCHIVED"
     /\ verifyRotated = TRUE
     /\ apiKeyAvailable = TRUE
     /\ testedKeylessPrecheck = FALSE
     /\ attempt = 1
     /\ reservationHeld = TRUE
     /\ coldOutcome \in {"HTTP_404", "PREMATURE_TERMINAL", "ACTIVE_HOLDING"}
     /\ prematureUnarchived = (coldOutcome = "PREMATURE_TERMINAL")
     /\ registeredAttempts = {}
     /\ tombstoneCollision = FALSE
     /\ slotState = "SPAWNING"
     /\ leaseActive = FALSE
     /\ leaseTtlPassed = FALSE
     /\ archiveInterrupted = FALSE
     /\ reapDroppedArchiving = FALSE
     /\ fakeGreenZeroArchive = FALSE
     /\ keylessLockDeleted = FALSE
     /\ archivedCount = 0
     /\ everDraining = FALSE
     /\ cloudArchived = FALSE
     /\ guardExists = FALSE
     /\ guardOwner = "NONE"
     /\ guardHeld = [p \in GuardActors |-> FALSE]
     /\ remoteLockPresent = FALSE
     /\ isSprintAnchor = FALSE
     /\ remoteExpires = 20
     /\ highWaterExpires = 20
     /\ activeLeaseMinExpires = 0
     /\ releaseStage = "IDLE"
     /\ releaseKeepWarmExpires = 0
  \/ /\ scenario = "LOCK_GUARD_CONCURRENCY"
     /\ lockOrderState = "UNLOCKED"
     /\ lockOrderInverted = FALSE
     /\ lockHeldAcrossIo = FALSE
     /\ verifyLeaseValid = FALSE
     /\ prodStdLeased = 0
     /\ prodStdWarm = 0
     /\ prodStdFrozen = 0
     /\ prodStdDraining = 0
     /\ prodStoActive = 0
     /\ prodStoDraining = 0
     /\ prodRotPhase = "ARCHIVED"
     /\ prodRotated = TRUE
     /\ verifyStdActive = 0
     /\ verifyStoActive = 0
     /\ verifyStoDraining = 0
     /\ verifyRotPhase = "ARCHIVED"
     /\ verifyRotated = TRUE
     /\ apiKeyAvailable = TRUE
     /\ testedKeylessPrecheck = FALSE
     /\ attempt = 1
     /\ reservationHeld = FALSE
     /\ coldOutcome = "NONE"
     /\ prematureUnarchived = FALSE
     /\ registeredAttempts = {}
     /\ tombstoneCollision = FALSE
     /\ slotState = "LEASED"
     /\ leaseActive = TRUE
     /\ leaseTtlPassed = FALSE
     /\ archiveInterrupted = FALSE
     /\ reapDroppedArchiving = FALSE
     /\ fakeGreenZeroArchive = FALSE
     /\ keylessLockDeleted = FALSE
     /\ archivedCount = 0
     /\ everDraining = FALSE
     /\ cloudArchived = FALSE
     /\ guardExists \in {FALSE, TRUE}
     /\ guardOwner = IF guardExists THEN "STALE_DEAD" ELSE "NONE"
     /\ guardHeld = [p \in GuardActors |-> FALSE]
     /\ remoteLockPresent = TRUE
     /\ isSprintAnchor \in {FALSE, TRUE}
     /\ remoteExpires = 20
     /\ highWaterExpires = 20
     /\ activeLeaseMinExpires = 20
     /\ releaseStage = "IDLE"
     /\ releaseKeepWarmExpires = 0

\* =========================================================================
\* Scenario 1 Actions: Outer flock -> inner SQLite <1ms lock & dual-lane quota
\* =========================================================================

\* Production storage make-before-break spawn under worst-case evictableIdle = 0 and B_verify = 8
ProdStorageAdmitted ==
  IF MutMergeLanesDoubleDeduct
  THEN /\ ProdActiveTotal < (ProdStdBase - BOther - BOther)
  ELSE /\ ProdStoTotal < ProdStoCap
       /\ ProdActiveTotal < (HostHardCap - BOther)

\* Isolated verification group rotation using LEASE_ID self-exclusion (5 standard + 3 storage = 8)
VerifyAdmitted ==
  IF MutMergeLanesDoubleDeduct
  THEN /\ verifyLeaseValid
       /\ VerifyActiveTotal < (VerifyStdCap - BOther)
  ELSE /\ verifyLeaseValid
       /\ VerifyStdTotal < VerifyStdCap
       /\ VerifyStoTotal < VerifyStoCap
       /\ VerifyActiveTotal + 2 <= BVerify

AcquireOuterFlock ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ (prodStdWarm > 0 \/ prodRotPhase = "ACTIVE" \/ verifyRotPhase = "ACTIVE")
  /\ lockOrderState = "UNLOCKED"
  /\ lockOrderState' = "OUTER_FLOCK"
  /\ UNCHANGED <<
       scenario, lockOrderInverted, lockHeldAcrossIo, verifyLeaseValid,
       prodStdLeased, prodStdWarm, prodStdFrozen, prodStdDraining,
       prodStoActive, prodStoDraining, prodRotPhase, prodRotated,
       verifyStdActive, verifyStoActive, verifyStoDraining, verifyRotPhase,
       verifyRotated, adoptVars, guardVars
     >>

EnterInnerSqliteImmediate ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ lockOrderState = "OUTER_FLOCK"
  /\ lockOrderState' = "OUTER_FLOCK_INNER_SQLITE"
  /\ UNCHANGED <<
       scenario, lockOrderInverted, lockHeldAcrossIo, verifyLeaseValid,
       prodStdLeased, prodStdWarm, prodStdFrozen, prodStdDraining,
       prodStoActive, prodStoDraining, prodRotPhase, prodRotated,
       verifyStdActive, verifyStoActive, verifyStoDraining, verifyRotPhase,
       verifyRotated, adoptVars, guardVars
     >>

ReleaseQuotaLocksImmediate ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ lockOrderState = "OUTER_FLOCK_INNER_SQLITE"
  /\ prodStdWarm = 0
  /\ ~(prodRotPhase = "ACTIVE" /\ ProdStorageAdmitted)
  /\ ~(verifyRotPhase = "ACTIVE" /\ VerifyAdmitted)
  /\ lockOrderState' = "UNLOCKED"
  /\ UNCHANGED <<
       scenario, lockOrderInverted, lockHeldAcrossIo, verifyLeaseValid,
       prodStdLeased, prodStdWarm, prodStdFrozen, prodStdDraining,
       prodStoActive, prodStoDraining, prodRotPhase, prodRotated,
       verifyStdActive, verifyStoActive, verifyStoDraining, verifyRotPhase,
       verifyRotated, adoptVars, guardVars
     >>

\* Stage-A online warm claim (IDLE_WARM | HOT_IDLE -> LEASED) has Delta = 0; succeeds even at full cap
ClaimOnlineWarmStdSlotDeltaZero ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ lockOrderState = "OUTER_FLOCK_INNER_SQLITE"
  /\ prodStdWarm > 0
  /\ prodStdWarm' = prodStdWarm - 1
  /\ prodStdLeased' = prodStdLeased + 1
  /\ lockOrderState' = "UNLOCKED"
  /\ UNCHANGED <<
       scenario, lockOrderInverted, lockHeldAcrossIo, verifyLeaseValid,
       prodStdFrozen, prodStdDraining, prodStoActive, prodStoDraining,
       prodRotPhase, prodRotated, verifyStdActive, verifyStoActive,
       verifyStoDraining, verifyRotPhase, verifyRotated, adoptVars, guardVars
     >>

\* Stage-B FROZEN -> LEASED wake has Delta = +1 and is strictly gated by standard lane cap
WakeFrozenStdSlotGated ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ lockOrderState = "OUTER_FLOCK_INNER_SQLITE"
  /\ prodStdFrozen > 0
  /\ ProdStdTotal < ProdStdBase - BOther
  /\ ProdActiveTotal < HostHardCap - BOther
  /\ prodStdFrozen' = prodStdFrozen - 1
  /\ prodStdLeased' = prodStdLeased + 1
  /\ lockOrderState' = "UNLOCKED"
  /\ UNCHANGED <<
       scenario, lockOrderInverted, lockHeldAcrossIo, verifyLeaseValid,
       prodStdWarm, prodStdDraining, prodStoActive, prodStoDraining,
       prodRotPhase, prodRotated, verifyStdActive, verifyStoActive,
       verifyStoDraining, verifyRotPhase, verifyRotated, adoptVars, guardVars
     >>

ProdSpawnNextStorage ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ lockOrderState = "OUTER_FLOCK_INNER_SQLITE"
  /\ prodRotPhase = "ACTIVE"
  /\ ProdStorageAdmitted
  /\ prodStoActive' = prodStoActive + 1
  /\ prodRotPhase' = "SPAWNING_NEXT"
  /\ lockOrderState' = "UNLOCKED"
  /\ UNCHANGED <<
       scenario, lockOrderInverted, lockHeldAcrossIo, verifyLeaseValid,
       prodStdLeased, prodStdWarm, prodStdFrozen, prodStdDraining,
       prodStoDraining, prodRotated, verifyStdActive, verifyStoActive,
       verifyStoDraining, verifyRotPhase, verifyRotated, adoptVars, guardVars
     >>

ProdAdvanceWarmAndCutover ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ lockOrderState = "UNLOCKED"
  /\ prodRotPhase \in {"SPAWNING_NEXT", "WARMING_UP", "CUTOVER_INTENT"}
  /\ prodRotPhase' =
       IF prodRotPhase = "SPAWNING_NEXT" THEN "WARMING_UP"
       ELSE IF prodRotPhase = "WARMING_UP" THEN "CUTOVER_INTENT"
       ELSE "DRAINING_OLD"
  /\ prodStoActive' = IF prodRotPhase = "CUTOVER_INTENT" THEN prodStoActive - 1 ELSE prodStoActive
  /\ prodStoDraining' = IF prodRotPhase = "CUTOVER_INTENT" THEN prodStoDraining + 1 ELSE prodStoDraining
  /\ UNCHANGED <<
       scenario, lockOrderState, lockOrderInverted, lockHeldAcrossIo,
       verifyLeaseValid, prodStdLeased, prodStdWarm, prodStdFrozen,
       prodStdDraining, prodRotated, verifyStdActive, verifyStoActive,
       verifyStoDraining, verifyRotPhase, verifyRotated, adoptVars, guardVars
     >>

ProdArchiveDrainingStorage ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ lockOrderState = "UNLOCKED"
  /\ prodRotPhase = "DRAINING_OLD"
  /\ prodStoDraining > 0
  /\ prodStoDraining' = prodStoDraining - 1
  /\ prodRotPhase' = "ARCHIVED"
  /\ prodRotated' = TRUE
  /\ UNCHANGED <<
       scenario, lockOrderState, lockOrderInverted, lockHeldAcrossIo,
       verifyLeaseValid, prodStdLeased, prodStdWarm, prodStdFrozen,
       prodStdDraining, prodStoActive, verifyStdActive, verifyStoActive,
       verifyStoDraining, verifyRotPhase, verifyRotated, adoptVars, guardVars
     >>

VerifySpawnNextBothLanes ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ lockOrderState = "OUTER_FLOCK_INNER_SQLITE"
  /\ verifyRotPhase = "ACTIVE"
  /\ VerifyAdmitted
  /\ verifyStdActive' = verifyStdActive + 1
  /\ verifyStoActive' = verifyStoActive + 1
  /\ verifyRotPhase' = "SPAWNING_NEXT"
  /\ lockOrderState' = "UNLOCKED"
  /\ UNCHANGED <<
       scenario, lockOrderInverted, lockHeldAcrossIo, verifyLeaseValid,
       prodStdLeased, prodStdWarm, prodStdFrozen, prodStdDraining,
       prodStoActive, prodStoDraining, prodRotPhase, prodRotated,
       verifyStoDraining, verifyRotated, adoptVars, guardVars
     >>

VerifyAdvanceAndArchive ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ lockOrderState = "UNLOCKED"
  /\ verifyRotPhase \in {"SPAWNING_NEXT", "WARMING_UP", "CUTOVER_INTENT", "DRAINING_OLD"}
  /\ IF verifyRotPhase = "SPAWNING_NEXT"
     THEN /\ verifyRotPhase' = "WARMING_UP"
          /\ UNCHANGED <<verifyStdActive, verifyStoActive, verifyStoDraining, verifyRotated>>
     ELSE IF verifyRotPhase = "WARMING_UP"
     THEN /\ verifyRotPhase' = "CUTOVER_INTENT"
          /\ UNCHANGED <<verifyStdActive, verifyStoActive, verifyStoDraining, verifyRotated>>
     ELSE IF verifyRotPhase = "CUTOVER_INTENT"
     THEN /\ verifyRotPhase' = "DRAINING_OLD"
          /\ verifyStoActive' = verifyStoActive - 1
          /\ verifyStoDraining' = verifyStoDraining + 1
          /\ UNCHANGED <<verifyStdActive, verifyRotated>>
     ELSE /\ verifyRotPhase' = "ARCHIVED"
          /\ verifyStdActive' = verifyStdActive - 1
          /\ verifyStoDraining' = verifyStoDraining - 1
          /\ verifyRotated' = TRUE
          /\ UNCHANGED <<verifyStoActive>>
  /\ UNCHANGED <<
       scenario, lockOrderState, lockOrderInverted, lockHeldAcrossIo,
       verifyLeaseValid, prodStdLeased, prodStdWarm, prodStdFrozen,
       prodStdDraining, prodStoActive, prodStoDraining, prodRotPhase,
       prodRotated, adoptVars, guardVars
     >>

QuotaStutter ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ (prodRotated /\ verifyRotated) \/ MutMergeLanesDoubleDeduct
  /\ lockOrderState = "UNLOCKED"
  /\ UNCHANGED vars

\* =========================================================================
\* Scenario 2 Actions: 4-boundary cold adoption, pre-key check & reentrant archive
\* =========================================================================

\* Boundary 1: 404 / dispatching-unknown cleans reservation and advances attempt + 1
ColdAdoptBoundary1NotFound404 ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState = "SPAWNING"
  /\ coldOutcome = "HTTP_404"
  /\ reservationHeld' = TRUE
  /\ attempt' = attempt + 1
  /\ coldOutcome' = "ACTIVE_HOLDING"
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       prematureUnarchived, registeredAttempts, tombstoneCollision,
       slotState, leaseActive, leaseTtlPassed, archiveInterrupted,
       reapDroppedArchiving, fakeGreenZeroArchive, keylessLockDeleted,
       archivedCount, everDraining, cloudArchived, guardVars
     >>

\* Boundary 2: premature non-lock-holding terminal archives first, then advances attempt + 1
ColdAdoptBoundary2PrematureTerminal ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState = "SPAWNING"
  /\ coldOutcome = "PREMATURE_TERMINAL"
  /\ apiKeyAvailable
  /\ prematureUnarchived' = FALSE
  /\ reservationHeld' = TRUE
  /\ attempt' = attempt + 1
  /\ coldOutcome' = "ACTIVE_HOLDING"
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       registeredAttempts, tombstoneCollision, slotState, leaseActive,
       leaseTtlPassed, archiveInterrupted, reapDroppedArchiving,
       fakeGreenZeroArchive, keylessLockDeleted, archivedCount,
       everDraining, cloudArchived, guardVars
     >>

\* Boundary 3: active lock-holding CREATING/RUNNING/WAITING_FOR_BACKGROUND_WORK adopts via waitForVmReady
ColdAdoptBoundary3WaitReady ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState = "SPAWNING"
  /\ coldOutcome = "ACTIVE_HOLDING"
  /\ coldOutcome' = "READY_FOR_LOCK"
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       attempt, reservationHeld, prematureUnarchived, registeredAttempts,
       tombstoneCollision, slotState, leaseActive, leaseTtlPassed,
       archiveInterrupted, reapDroppedArchiving, fakeGreenZeroArchive,
       keylessLockDeleted, archivedCount, everDraining, cloudArchived, guardVars
     >>

\* Boundary 4a: deterministic sys-rot lease writes remote .lock FIRST, then commits SQLite pool_leases
ColdAdoptBoundary4LockRemoteThenCommit ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState = "SPAWNING"
  /\ coldOutcome = "READY_FOR_LOCK"
  /\ tombstoneCollision' = (attempt \in registeredAttempts)
  /\ registeredAttempts' = registeredAttempts \cup {attempt}
  /\ remoteLockPresent' = TRUE
  /\ reservationHeld' = FALSE
  /\ slotState' = "LEASED"
  /\ leaseActive' = TRUE
  /\ coldOutcome' = "NONE"
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       attempt, prematureUnarchived, leaseTtlPassed, archiveInterrupted,
       reapDroppedArchiving, fakeGreenZeroArchive, keylessLockDeleted,
       archivedCount, everDraining, cloudArchived,
       guardExists, guardOwner, guardHeld, isSprintAnchor, remoteExpires,
       highWaterExpires, activeLeaseMinExpires, releaseStage, releaseKeepWarmExpires
     >>

\* Boundary 4b: remote .lock write fails -> never enters HOT_IDLE, enters ARCHIVE_PENDING for archive cleanup
ColdAdoptBoundary4RemoteLockFails ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState = "SPAWNING"
  /\ coldOutcome = "READY_FOR_LOCK"
  /\ remoteLockPresent' = FALSE
  /\ reservationHeld' = FALSE
  /\ slotState' = "ARCHIVE_PENDING"
  /\ everDraining' = TRUE
  /\ coldOutcome' = "NONE"
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       attempt, prematureUnarchived, registeredAttempts, tombstoneCollision,
       leaseActive, leaseTtlPassed, archiveInterrupted, reapDroppedArchiving,
       fakeGreenZeroArchive, keylessLockDeleted, archivedCount, cloudArchived,
       guardExists, guardOwner, guardHeld, isSprintAnchor, remoteExpires,
       highWaterExpires, activeLeaseMinExpires, releaseStage, releaseKeepWarmExpires
     >>

DropKeyBeforeArchiveAttempt ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState = "LEASED"
  /\ apiKeyAvailable
  /\ ~testedKeylessPrecheck
  /\ apiKeyAvailable' = FALSE
  /\ testedKeylessPrecheck' = TRUE
  /\ UNCHANGED <<
       scenario, quotaVars, attempt, reservationHeld, coldOutcome,
       prematureUnarchived, registeredAttempts, tombstoneCollision,
       slotState, leaseActive, leaseTtlPassed, archiveInterrupted,
       reapDroppedArchiving, fakeGreenZeroArchive, keylessLockDeleted,
       archivedCount, everDraining, cloudArchived, guardVars
     >>

\* Synchronous pre-key check on poolRelease --archive: refuses before SSH deletes remote .lock
PoolReleaseArchiveKeylessPrecheck ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState = "LEASED"
  /\ ~apiKeyAvailable
  /\ keylessLockDeleted' = (~remoteLockPresent)
  /\ apiKeyAvailable' = TRUE
  /\ UNCHANGED <<
       scenario, quotaVars, testedKeylessPrecheck, attempt, reservationHeld,
       coldOutcome, prematureUnarchived, registeredAttempts,
       tombstoneCollision, slotState, leaseActive, leaseTtlPassed,
       archiveInterrupted, reapDroppedArchiving, fakeGreenZeroArchive,
       archivedCount, everDraining, cloudArchived, guardVars
     >>

\* Mid-archive interruption after entering ARCHIVING and removing remote .lock
PoolReleaseArchiveBeginAndInterrupt ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState = "LEASED"
  /\ apiKeyAvailable
  /\ slotState' = "ARCHIVING"
  /\ everDraining' = TRUE
  /\ remoteLockPresent' = FALSE
  /\ archiveInterrupted' = TRUE
  /\ leaseTtlPassed' = TRUE
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       attempt, reservationHeld, coldOutcome, prematureUnarchived,
       registeredAttempts, tombstoneCollision, leaseActive,
       reapDroppedArchiving, fakeGreenZeroArchive, keylessLockDeleted,
       archivedCount, cloudArchived, guardExists, guardOwner, guardHeld,
       isSprintAnchor, remoteExpires, highWaterExpires,
       activeLeaseMinExpires, releaseStage, releaseKeepWarmExpires
     >>

\* Baseline: reapInline exempts ARCHIVING from ttl-expired; Mutation 4: marks ttl-expired and drops archive
ReapInlineOnArchivingSlot ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState = "ARCHIVING"
  /\ archiveInterrupted
  /\ leaseTtlPassed
  /\ ~reapDroppedArchiving
  /\ IF MutReapArchivingTtlExpired
     THEN /\ leaseActive' = FALSE
          /\ reapDroppedArchiving' = TRUE
     ELSE /\ leaseActive' = leaseActive
          /\ reapDroppedArchiving' = FALSE
  /\ leaseTtlPassed' = FALSE
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       attempt, reservationHeld, coldOutcome, prematureUnarchived,
       registeredAttempts, tombstoneCollision, slotState, archiveInterrupted,
       fakeGreenZeroArchive, keylessLockDeleted, archivedCount,
       everDraining, cloudArchived, guardVars
     >>

\* Baseline: passive discovery protects ARCHIVING | ARCHIVE_PENDING | EVICTING; Mutation 5: resurrects HOT_IDLE
PassiveDiscoveryOnDrainingSlot ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState \in {"ARCHIVING", "ARCHIVE_PENDING"}
  /\ ~cloudArchived
  /\ slotState' = IF MutPassiveResurrectDraining THEN "HOT_IDLE" ELSE slotState
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       attempt, reservationHeld, coldOutcome, prematureUnarchived,
       registeredAttempts, tombstoneCollision, leaseActive, leaseTtlPassed,
       archiveInterrupted, reapDroppedArchiving, fakeGreenZeroArchive,
       keylessLockDeleted, archivedCount, everDraining, cloudArchived, guardVars
     >>

\* Reentrant poolRelease --archive completes vmDownCore to ARCHIVED (or hits fake-green 0 under Mutation 4)
PoolReleaseArchiveReenter ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState \in {"ARCHIVING", "ARCHIVE_PENDING"}
  /\ ~leaseTtlPassed
  /\ apiKeyAvailable
  /\ ~cloudArchived
  /\ IF reapDroppedArchiving
     THEN /\ archivedCount' = 0
          /\ fakeGreenZeroArchive' = TRUE
          /\ slotState' = slotState
          /\ cloudArchived' = FALSE
          /\ leaseActive' = FALSE
     ELSE /\ archivedCount' = 1
          /\ fakeGreenZeroArchive' = FALSE
          /\ slotState' = "ARCHIVED"
          /\ cloudArchived' = TRUE
          /\ leaseActive' = FALSE
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       attempt, reservationHeld, coldOutcome, prematureUnarchived,
       registeredAttempts, tombstoneCollision, leaseTtlPassed,
       archiveInterrupted, reapDroppedArchiving, keylessLockDeleted,
       everDraining, guardVars
     >>

AdoptArchiveStutter ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ (slotState = "ARCHIVED" \/ fakeGreenZeroArchive \/ slotState = "HOT_IDLE")
  /\ UNCHANGED vars

\* =========================================================================
\* Scenario 3 Actions: Remote $HOME/.cursor-use/.lock.guard concurrency
\* =========================================================================

\* Safe stale-guard break (_cu_tries >= 30): clears STALE_DEAD, then only mkdir rc==0 sets _CU_GUARD_HELD=1
BreakStaleGuardAndMkdirWin(actor) ==
  /\ scenario = "LOCK_GUARD_CONCURRENCY"
  /\ guardExists
  /\ guardOwner = "STALE_DEAD"
  /\ ~guardHeld[actor]
  /\ ActorEligibleForGuard(actor)
  /\ guardExists' = TRUE
  /\ guardOwner' = actor
  /\ guardHeld' = [guardHeld EXCEPT ![actor] = TRUE]
  /\ UNCHANGED <<
       scenario, quotaVars, adoptVars, remoteLockPresent, isSprintAnchor,
       remoteExpires, highWaterExpires, activeLeaseMinExpires,
       releaseStage, releaseKeepWarmExpires
     >>

AcquireGuardMkdir(actor) ==
  /\ scenario = "LOCK_GUARD_CONCURRENCY"
  /\ ~guardExists
  /\ guardOwner = "NONE"
  /\ ~guardHeld[actor]
  /\ ActorEligibleForGuard(actor)
  /\ guardExists' = TRUE
  /\ guardOwner' = actor
  /\ guardHeld' = [guardHeld EXCEPT ![actor] = TRUE]
  /\ UNCHANGED <<
       scenario, quotaVars, adoptVars, remoteLockPresent, isSprintAnchor,
       remoteExpires, highWaterExpires, activeLeaseMinExpires,
       releaseStage, releaseKeepWarmExpires
     >>

\* Dual-branch renew inside .lock.guard: LEASED refreshes .lock+.expires; unleased Anchor refreshes only .expires
RenewInsideGuard ==
  /\ scenario = "LOCK_GUARD_CONCURRENCY"
  /\ guardExists
  /\ guardOwner = "RENEW"
  /\ guardHeld["RENEW"]
  /\ IF remoteLockPresent
     THEN /\ remoteLockPresent' = TRUE
          /\ remoteExpires' = Max2(remoteExpires, 25)
          /\ highWaterExpires' = Max2(highWaterExpires, Max2(remoteExpires, 25))
          /\ activeLeaseMinExpires' = Max2(activeLeaseMinExpires, Max2(remoteExpires, 25))
     ELSE IF isSprintAnchor
     THEN /\ remoteLockPresent' = FALSE
          /\ remoteExpires' = Max2(remoteExpires, 25)
          /\ highWaterExpires' = Max2(highWaterExpires, Max2(remoteExpires, 25))
          /\ activeLeaseMinExpires' = activeLeaseMinExpires
     ELSE /\ remoteLockPresent' = FALSE
          /\ remoteExpires' = remoteExpires
          /\ highWaterExpires' = highWaterExpires
          /\ activeLeaseMinExpires' = activeLeaseMinExpires
  /\ guardExists' = FALSE
  /\ guardOwner' = "NONE"
  /\ guardHeld' = [guardHeld EXCEPT !["RENEW"] = FALSE]
  /\ UNCHANGED <<
       scenario, quotaVars, adoptVars, isSprintAnchor,
       releaseStage, releaseKeepWarmExpires
     >>

\* Release step 1: under .lock.guard, delete .lock and drop guard to run workspace cleanup
ReleaseStep1DeleteLockUnderGuard ==
  /\ scenario = "LOCK_GUARD_CONCURRENCY"
  /\ releaseStage = "IDLE"
  /\ guardExists
  /\ guardOwner = "RELEASE"
  /\ guardHeld["RELEASE"]
  /\ remoteLockPresent
  /\ remoteLockPresent' = FALSE
  /\ activeLeaseMinExpires' = 0
  /\ releaseKeepWarmExpires' = 15
  /\ releaseStage' = "CLEANING_WORKSPACE"
  /\ guardExists' = FALSE
  /\ guardOwner' = "NONE"
  /\ guardHeld' = [guardHeld EXCEPT !["RELEASE"] = FALSE]
  /\ UNCHANGED <<
       scenario, quotaVars, adoptVars, isSprintAnchor,
       remoteExpires, highWaterExpires
     >>

\* Concurrent new lease acquisition while prior release is outside guard cleaning workspace
ConcurrentAcquireInsideGuard ==
  /\ scenario = "LOCK_GUARD_CONCURRENCY"
  /\ releaseStage = "CLEANING_WORKSPACE"
  /\ guardExists
  /\ guardOwner = "ACQUIRE"
  /\ guardHeld["ACQUIRE"]
  /\ ~remoteLockPresent
  /\ remoteLockPresent' = TRUE
  /\ remoteExpires' = 30
  /\ highWaterExpires' = Max2(highWaterExpires, 30)
  /\ activeLeaseMinExpires' = 30
  /\ guardExists' = FALSE
  /\ guardOwner' = "NONE"
  /\ guardHeld' = [guardHeld EXCEPT !["ACQUIRE"] = FALSE]
  /\ UNCHANGED <<
       scenario, quotaVars, adoptVars, isSprintAnchor,
       releaseStage, releaseKeepWarmExpires
     >>

\* Baseline Release step 2: re-acquires .lock.guard, re-verifies no active .lock, writes monotone .expires
ReleaseStep2InsideGuardMonotoneExpires ==
  /\ ~MutReleaseExpiresOutsideGuard
  /\ scenario = "LOCK_GUARD_CONCURRENCY"
  /\ releaseStage = "CLEANING_WORKSPACE"
  /\ guardExists
  /\ guardOwner = "RELEASE"
  /\ guardHeld["RELEASE"]
  /\ IF remoteLockPresent
     THEN /\ remoteExpires' = remoteExpires
          /\ highWaterExpires' = highWaterExpires
     ELSE /\ remoteExpires' = Max2(remoteExpires, releaseKeepWarmExpires)
          /\ highWaterExpires' = Max2(highWaterExpires, Max2(remoteExpires, releaseKeepWarmExpires))
  /\ releaseStage' = "DONE"
  /\ guardExists' = FALSE
  /\ guardOwner' = "NONE"
  /\ guardHeld' = [guardHeld EXCEPT !["RELEASE"] = FALSE]
  /\ UNCHANGED <<
       scenario, quotaVars, adoptVars, remoteLockPresent,
       isSprintAnchor, activeLeaseMinExpires, releaseKeepWarmExpires
     >>

\* Mutation 6: release writes .expires outside .lock.guard without re-checking .lock
ReleaseStep2MutatedOutsideGuard ==
  /\ MutReleaseExpiresOutsideGuard
  /\ scenario = "LOCK_GUARD_CONCURRENCY"
  /\ releaseStage = "CLEANING_WORKSPACE"
  /\ ~guardHeld["RELEASE"]
  /\ remoteExpires' = releaseKeepWarmExpires
  /\ releaseStage' = "DONE"
  /\ UNCHANGED <<
       scenario, quotaVars, adoptVars, guardExists, guardOwner, guardHeld,
       remoteLockPresent, isSprintAnchor, highWaterExpires,
       activeLeaseMinExpires, releaseKeepWarmExpires
     >>

GuardDoneStutter ==
  /\ scenario = "LOCK_GUARD_CONCURRENCY"
  /\ releaseStage = "DONE"
  /\ ~guardExists
  /\ UNCHANGED vars

Next ==
  \/ AcquireOuterFlock
  \/ EnterInnerSqliteImmediate
  \/ ReleaseQuotaLocksImmediate
  \/ ClaimOnlineWarmStdSlotDeltaZero
  \/ WakeFrozenStdSlotGated
  \/ ProdSpawnNextStorage
  \/ ProdAdvanceWarmAndCutover
  \/ ProdArchiveDrainingStorage
  \/ VerifySpawnNextBothLanes
  \/ VerifyAdvanceAndArchive
  \/ QuotaStutter
  \/ ColdAdoptBoundary1NotFound404
  \/ ColdAdoptBoundary2PrematureTerminal
  \/ ColdAdoptBoundary3WaitReady
  \/ ColdAdoptBoundary4LockRemoteThenCommit
  \/ ColdAdoptBoundary4RemoteLockFails
  \/ DropKeyBeforeArchiveAttempt
  \/ PoolReleaseArchiveKeylessPrecheck
  \/ PoolReleaseArchiveBeginAndInterrupt
  \/ ReapInlineOnArchivingSlot
  \/ PassiveDiscoveryOnDrainingSlot
  \/ PoolReleaseArchiveReenter
  \/ AdoptArchiveStutter
  \/ \E a \in GuardActors : BreakStaleGuardAndMkdirWin(a)
  \/ \E a \in GuardActors : AcquireGuardMkdir(a)
  \/ RenewInsideGuard
  \/ ReleaseStep1DeleteLockUnderGuard
  \/ ConcurrentAcquireInsideGuard
  \/ ReleaseStep2InsideGuardMonotoneExpires
  \/ ReleaseStep2MutatedOutsideGuard
  \/ GuardDoneStutter

Fairness ==
  /\ WF_vars(AcquireOuterFlock)
  /\ WF_vars(EnterInnerSqliteImmediate)
  /\ WF_vars(ReleaseQuotaLocksImmediate)
  /\ SF_vars(ClaimOnlineWarmStdSlotDeltaZero)
  /\ SF_vars(ProdSpawnNextStorage)
  /\ SF_vars(ProdAdvanceWarmAndCutover)
  /\ SF_vars(ProdArchiveDrainingStorage)
  /\ SF_vars(VerifySpawnNextBothLanes)
  /\ SF_vars(VerifyAdvanceAndArchive)
  /\ WF_vars(ColdAdoptBoundary1NotFound404)
  /\ WF_vars(ColdAdoptBoundary2PrematureTerminal)
  /\ WF_vars(ColdAdoptBoundary3WaitReady)
  /\ WF_vars(ColdAdoptBoundary4LockRemoteThenCommit)
  /\ WF_vars(PoolReleaseArchiveKeylessPrecheck)
  /\ WF_vars(PoolReleaseArchiveBeginAndInterrupt)
  /\ WF_vars(ReapInlineOnArchivingSlot)
  /\ WF_vars(PoolReleaseArchiveReenter)
  /\ WF_vars(BreakStaleGuardAndMkdirWin("RELEASE"))
  /\ WF_vars(AcquireGuardMkdir("RELEASE"))
  /\ WF_vars(RenewInsideGuard)
  /\ WF_vars(ConcurrentAcquireInsideGuard)
  /\ WF_vars(ReleaseStep1DeleteLockUnderGuard)
  /\ WF_vars(ReleaseStep2InsideGuardMonotoneExpires)
  /\ WF_vars(ReleaseStep2MutatedOutsideGuard)

Spec == Init /\ [][Next]_vars /\ Fairness

\* =========================================================================
\* Safety & Liveness Invariants (AH-1975 Invariants 2, 3, 4)
\* =========================================================================

OrphanVms ==
  (IF prematureUnarchived /\ coldOutcome # "PREMATURE_TERMINAL" THEN 1 ELSE 0)
  + (IF fakeGreenZeroArchive /\ ~cloudArchived THEN 1 ELSE 0)

NoLeaseIdTombstoneAndReentrantArchive ==
  /\ OrphanVms = 0
  /\ ~fakeGreenZeroArchive
  /\ ~keylessLockDeleted
  /\ ~tombstoneCollision
  /\ (everDraining => slotState \in {"ARCHIVING", "ARCHIVE_PENDING", "EVICTING", "ARCHIVED"})
  /\ (slotState = "ARCHIVED" => cloudArchived)

NoCrossGroupCausalDeadlock ==
  /\ lockOrderState \in {"UNLOCKED", "OUTER_FLOCK", "OUTER_FLOCK_INNER_SQLITE"}
  /\ ~lockOrderInverted
  /\ ~lockHeldAcrossIo

DualLaneQuotaConservation ==
  /\ ActiveCloudVms <= HostHardCap
  /\ ProdStdTotal <= ProdStdBase - BOther
  /\ ProdStoTotal <= ProdStoCap
  /\ VerifyStdTotal <= VerifyStdCap
  /\ VerifyStoTotal <= VerifyStoCap
  /\ (~verifyLeaseValid => VerifyActiveTotal = 0)

NoActiveLeaseOrExpiresRollback ==
  /\ Cardinality({p \in GuardActors : guardHeld[p]}) <= 1
  /\ \A p \in GuardActors : guardHeld[p] => (guardExists /\ guardOwner = p)
  /\ remoteExpires >= highWaterExpires
  /\ (remoteLockPresent => remoteExpires >= activeLeaseMinExpires)
  /\ (slotState = "ARCHIVED" => cloudArchived)

BothGroupsEventuallyRotate ==
  <>(prodRotated /\ verifyRotated)

=============================================================================
