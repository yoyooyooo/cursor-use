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
QuotaCallers == {"PROD_STD", "PROD_STO", "VERIFY"}
MaxAttempt == 3

VARIABLES
  scenario,
  \* --- Scenario 1: Dual-lane quota & lock hierarchy ---
  outerFlockOwner,
  innerSqliteOwner,
  verifyLeaseValid,
  expiredVerifyProbePending,
  frozenBlockedProbeTested,
  prodStdLeased,
  prodStdWarm,
  prodStdFrozen,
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
  leaseCommitted,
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
  actorStep,
  remoteLockPresent,
  isSprintAnchor,
  remoteExpires,
  highWaterExpires,
  activeLeaseMinExpires,
  releaseStage,
  releaseKeepWarmExpires

vars == <<
  scenario,
  outerFlockOwner,
  innerSqliteOwner,
  verifyLeaseValid,
  expiredVerifyProbePending,
  frozenBlockedProbeTested,
  prodStdLeased,
  prodStdWarm,
  prodStdFrozen,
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
  leaseCommitted,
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
  actorStep,
  remoteLockPresent,
  isSprintAnchor,
  remoteExpires,
  highWaterExpires,
  activeLeaseMinExpires,
  releaseStage,
  releaseKeepWarmExpires
>>

quotaVars == <<
  outerFlockOwner, innerSqliteOwner, verifyLeaseValid,
  expiredVerifyProbePending, frozenBlockedProbeTested,
  prodStdLeased, prodStdWarm, prodStdFrozen,
  prodStoActive, prodStoDraining, prodRotPhase, prodRotated,
  verifyStdActive, verifyStoActive, verifyStoDraining, verifyRotPhase, verifyRotated
>>

adoptVars == <<
  apiKeyAvailable, testedKeylessPrecheck, attempt, reservationHeld, coldOutcome,
  prematureUnarchived, registeredAttempts, tombstoneCollision, slotState,
  leaseCommitted, leaseActive, leaseTtlPassed, archiveInterrupted, reapDroppedArchiving,
  fakeGreenZeroArchive, keylessLockDeleted, archivedCount, everDraining, cloudArchived
>>

guardVars == <<
  guardExists, guardOwner, guardHeld, actorStep, remoteLockPresent, isSprintAnchor,
  remoteExpires, highWaterExpires, activeLeaseMinExpires,
  releaseStage, releaseKeepWarmExpires
>>

guardVarsWithoutLock == <<
  guardExists, guardOwner, guardHeld, actorStep, isSprintAnchor,
  remoteExpires, highWaterExpires, activeLeaseMinExpires,
  releaseStage, releaseKeepWarmExpires
>>

BOther == IF verifyLeaseValid THEN BVerify ELSE 0
ProdStdTotal == prodStdLeased + prodStdWarm
ProdStoTotal == prodStoActive + prodStoDraining
ProdActiveTotal == ProdStdTotal + ProdStoTotal
VerifyStdTotal == verifyStdActive
VerifyStoTotal == verifyStoActive + verifyStoDraining
VerifyActiveTotal == VerifyStdTotal + VerifyStoTotal
ActiveCloudVms == ProdActiveTotal + VerifyActiveTotal

Max2(a, b) == IF a >= b THEN a ELSE b

ActorEligibleForGuard(actor) ==
  /\ (actor = "RELEASE" =>
        IF MutReleaseExpiresOutsideGuard
        THEN releaseStage = "IDLE"
        ELSE releaseStage \in {"IDLE", "CLEANING_WORKSPACE"})
  /\ (actor = "ACQUIRE" => (~remoteLockPresent /\ releaseStage = "CLEANING_WORKSPACE"))
  /\ (actor = "RENEW" => (releaseStage # "DONE" /\ remoteExpires < 25))

TypeOK ==
  /\ scenario \in {"DUAL_LANE_QUOTA", "COLD_ADOPT_AND_ARCHIVE", "LOCK_GUARD_CONCURRENCY"}
  /\ outerFlockOwner \in ({"NONE"} \cup QuotaCallers)
  /\ innerSqliteOwner \in ({"NONE"} \cup QuotaCallers)
  /\ verifyLeaseValid \in BOOLEAN
  /\ expiredVerifyProbePending \in BOOLEAN
  /\ frozenBlockedProbeTested \in BOOLEAN
  /\ prodStdLeased \in 0..ProdStdBase
  /\ prodStdWarm \in 0..1
  /\ prodStdFrozen \in 0..1
  /\ prodStoActive \in 0..ProdStoCap
  /\ prodStoDraining \in 0..1
  /\ prodRotPhase \in {"ACTIVE", "SPAWNING_NEXT", "WARMING_UP", "CUTOVER_INTENT", "DRAINING_OLD", "ARCHIVED"}
  /\ prodRotated \in BOOLEAN
  /\ verifyStdActive \in 0..VerifyStdCap
  /\ verifyStoActive \in 0..VerifyStoCap
  /\ verifyStoDraining \in 0..1
  /\ verifyRotPhase \in {"ACTIVE", "SPAWNING_NEXT", "WARMING_UP", "CUTOVER_INTENT", "DRAINING_OLD", "ARCHIVED"}
  /\ verifyRotated \in BOOLEAN
  /\ apiKeyAvailable \in BOOLEAN
  /\ testedKeylessPrecheck \in BOOLEAN
  /\ attempt \in 1..MaxAttempt
  /\ reservationHeld \in BOOLEAN
  /\ coldOutcome \in {"NONE", "HTTP_404", "PREMATURE_TERMINAL", "ACTIVE_HOLDING", "READY_FOR_LOCK"}
  /\ prematureUnarchived \in BOOLEAN
  /\ registeredAttempts \subseteq (1..MaxAttempt)
  /\ tombstoneCollision \in BOOLEAN
  /\ slotState \in {"SPAWNING", "LEASED", "HOT_IDLE", "ARCHIVING", "ARCHIVE_PENDING", "EVICTING", "ARCHIVED"}
  /\ leaseCommitted \in BOOLEAN
  /\ leaseActive \in BOOLEAN
  /\ leaseTtlPassed \in BOOLEAN
  /\ archiveInterrupted \in BOOLEAN
  /\ reapDroppedArchiving \in BOOLEAN
  /\ fakeGreenZeroArchive \in BOOLEAN
  /\ keylessLockDeleted \in BOOLEAN
  /\ archivedCount \in 0..1
  /\ everDraining \in BOOLEAN
  /\ cloudArchived \in BOOLEAN
  /\ guardExists \in BOOLEAN
  /\ guardOwner \in ({"NONE", "STALE_DEAD"} \cup GuardActors)
  /\ guardHeld \in [GuardActors -> BOOLEAN]
  /\ actorStep \in [GuardActors -> {"IDLE", "SAW_STALE", "READY_MKDIR", "IN_CS", "MKDIR_FAILED"}]
  /\ remoteLockPresent \in BOOLEAN
  /\ isSprintAnchor \in BOOLEAN
  /\ remoteExpires \in 0..30
  /\ highWaterExpires \in 0..30
  /\ activeLeaseMinExpires \in 0..30
  /\ releaseStage \in {"IDLE", "CLEANING_WORKSPACE", "DONE"}
  /\ releaseKeepWarmExpires \in 0..30

Init ==
  \/ /\ scenario = "DUAL_LANE_QUOTA"
     /\ outerFlockOwner = "NONE"
     /\ innerSqliteOwner = "NONE"
     /\ verifyLeaseValid = TRUE
     /\ expiredVerifyProbePending = FALSE
     /\ frozenBlockedProbeTested = FALSE
     /\ prodStdLeased = 9
     /\ prodStdWarm = 1
     /\ prodStdFrozen = 1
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
     /\ leaseCommitted = TRUE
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
     /\ actorStep = [p \in GuardActors |-> "IDLE"]
     /\ remoteLockPresent = TRUE
     /\ isSprintAnchor = FALSE
     /\ remoteExpires = 20
     /\ highWaterExpires = 20
     /\ activeLeaseMinExpires = 20
     /\ releaseStage = "IDLE"
     /\ releaseKeepWarmExpires = 0
  \/ /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
     /\ outerFlockOwner = "NONE"
     /\ innerSqliteOwner = "NONE"
     /\ verifyLeaseValid = FALSE
     /\ expiredVerifyProbePending = FALSE
     /\ frozenBlockedProbeTested = TRUE
     /\ prodStdLeased = 0
     /\ prodStdWarm = 0
     /\ prodStdFrozen = 0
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
     /\ leaseCommitted = FALSE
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
     /\ actorStep = [p \in GuardActors |-> "IDLE"]
     /\ remoteLockPresent = FALSE
     /\ isSprintAnchor = FALSE
     /\ remoteExpires = 20
     /\ highWaterExpires = 20
     /\ activeLeaseMinExpires = 0
     /\ releaseStage = "IDLE"
     /\ releaseKeepWarmExpires = 0
  \/ /\ scenario = "LOCK_GUARD_CONCURRENCY"
     /\ outerFlockOwner = "NONE"
     /\ innerSqliteOwner = "NONE"
     /\ verifyLeaseValid = FALSE
     /\ expiredVerifyProbePending = FALSE
     /\ frozenBlockedProbeTested = TRUE
     /\ prodStdLeased = 0
     /\ prodStdWarm = 0
     /\ prodStdFrozen = 0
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
     /\ leaseCommitted = TRUE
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
     /\ actorStep = [p \in GuardActors |-> "IDLE"]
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

FrozenWakeAdmitted ==
  /\ prodStdFrozen > 0
  /\ ProdStdTotal < ProdStdBase - BOther
  /\ ProdActiveTotal < HostHardCap - BOther

QuotaCallerHasWork(caller) ==
  \/ (caller = "PROD_STD" /\ (
        prodStdWarm > 0
        \/ FrozenWakeAdmitted
        \/ (prodStdFrozen > 0 /\ prodStdWarm = 0 /\ ~FrozenWakeAdmitted /\ ~frozenBlockedProbeTested)))
  \/ (caller = "PROD_STO" /\ prodRotPhase = "ACTIVE")
  \/ (caller = "VERIFY" /\ (verifyRotPhase = "ACTIVE" \/ expiredVerifyProbePending))

AcquireOuterFlock(caller) ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ outerFlockOwner = "NONE"
  /\ innerSqliteOwner = "NONE"
  /\ QuotaCallerHasWork(caller)
  /\ outerFlockOwner' = caller
  /\ UNCHANGED <<
       scenario, innerSqliteOwner, verifyLeaseValid,
       expiredVerifyProbePending, frozenBlockedProbeTested,
       prodStdLeased, prodStdWarm, prodStdFrozen,
       prodStoActive, prodStoDraining, prodRotPhase, prodRotated,
       verifyStdActive, verifyStoActive, verifyStoDraining, verifyRotPhase,
       verifyRotated, adoptVars, guardVars
     >>

EnterInnerSqliteImmediate(caller) ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ outerFlockOwner = caller
  /\ innerSqliteOwner = "NONE"
  /\ innerSqliteOwner' = caller
  /\ UNCHANGED <<
       scenario, outerFlockOwner, verifyLeaseValid,
       expiredVerifyProbePending, frozenBlockedProbeTested,
       prodStdLeased, prodStdWarm, prodStdFrozen,
       prodStoActive, prodStoDraining, prodRotPhase, prodRotated,
       verifyStdActive, verifyStoActive, verifyStoDraining, verifyRotPhase,
       verifyRotated, adoptVars, guardVars
     >>

\* Releases <1ms outer flock + inner SQLite immediately when an admission check is denied
\* (e.g., standard FROZEN wake blocked at 10/10 cap, expired LEASE_ID Fail-Closed, or M1 deadlock).
ReleaseQuotaLocksImmediate ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ innerSqliteOwner # "NONE"
  /\ outerFlockOwner = innerSqliteOwner
  /\ (innerSqliteOwner = "PROD_STD" => (prodStdWarm = 0 /\ ~FrozenWakeAdmitted))
  /\ (innerSqliteOwner = "PROD_STO" => ~(prodRotPhase = "ACTIVE" /\ ProdStorageAdmitted))
  /\ (innerSqliteOwner = "VERIFY" => ~((verifyRotPhase = "ACTIVE" \/ expiredVerifyProbePending) /\ VerifyAdmitted))
  /\ frozenBlockedProbeTested' =
       IF innerSqliteOwner = "PROD_STD" THEN TRUE ELSE frozenBlockedProbeTested
  /\ expiredVerifyProbePending' =
       IF innerSqliteOwner = "VERIFY" THEN FALSE ELSE expiredVerifyProbePending
  /\ innerSqliteOwner' = "NONE"
  /\ outerFlockOwner' = "NONE"
  /\ UNCHANGED <<
       scenario, verifyLeaseValid,
       prodStdLeased, prodStdWarm, prodStdFrozen,
       prodStoActive, prodStoDraining, prodRotPhase, prodRotated,
       verifyStdActive, verifyStoActive, verifyStoDraining, verifyRotPhase,
       verifyRotated, adoptVars, guardVars
     >>

\* Stage-A online warm claim (IDLE_WARM | HOT_IDLE -> LEASED) has Delta = 0; succeeds even at full cap
ClaimOnlineWarmStdSlotDeltaZero ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ outerFlockOwner = "PROD_STD"
  /\ innerSqliteOwner = "PROD_STD"
  /\ prodStdWarm > 0
  /\ prodStdWarm' = prodStdWarm - 1
  /\ prodStdLeased' = prodStdLeased + 1
  /\ innerSqliteOwner' = "NONE"
  /\ outerFlockOwner' = "NONE"
  /\ UNCHANGED <<
       scenario, verifyLeaseValid, expiredVerifyProbePending, frozenBlockedProbeTested,
       prodStdFrozen, prodStoActive, prodStoDraining,
       prodRotPhase, prodRotated, verifyStdActive, verifyStoActive,
       verifyStoDraining, verifyRotPhase, verifyRotated, adoptVars, guardVars
     >>

\* Stage-B FROZEN -> LEASED wake has Delta = +1 and is strictly gated by standard lane cap
WakeFrozenStdSlotGated ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ outerFlockOwner = "PROD_STD"
  /\ innerSqliteOwner = "PROD_STD"
  /\ FrozenWakeAdmitted
  /\ prodStdFrozen' = prodStdFrozen - 1
  /\ prodStdLeased' = prodStdLeased + 1
  /\ innerSqliteOwner' = "NONE"
  /\ outerFlockOwner' = "NONE"
  /\ UNCHANGED <<
       scenario, verifyLeaseValid, expiredVerifyProbePending, frozenBlockedProbeTested,
       prodStdWarm, prodStoActive, prodStoDraining,
       prodRotPhase, prodRotated, verifyStdActive, verifyStoActive,
       verifyStoDraining, verifyRotPhase, verifyRotated, adoptVars, guardVars
     >>

ProdSpawnNextStorage ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ outerFlockOwner = "PROD_STO"
  /\ innerSqliteOwner = "PROD_STO"
  /\ prodRotPhase = "ACTIVE"
  /\ ProdStorageAdmitted
  /\ prodStoActive' = prodStoActive + 1
  /\ prodRotPhase' = "SPAWNING_NEXT"
  /\ innerSqliteOwner' = "NONE"
  /\ outerFlockOwner' = "NONE"
  /\ UNCHANGED <<
       scenario, verifyLeaseValid, expiredVerifyProbePending, frozenBlockedProbeTested,
       prodStdLeased, prodStdWarm, prodStdFrozen,
       prodStoDraining, prodRotated, verifyStdActive, verifyStoActive,
       verifyStoDraining, verifyRotPhase, verifyRotated, adoptVars, guardVars
     >>

ProdAdvanceWarmAndCutover ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ outerFlockOwner # "PROD_STO"
  /\ innerSqliteOwner # "PROD_STO"
  /\ prodRotPhase \in {"SPAWNING_NEXT", "WARMING_UP", "CUTOVER_INTENT"}
  /\ prodRotPhase' =
       IF prodRotPhase = "SPAWNING_NEXT" THEN "WARMING_UP"
       ELSE IF prodRotPhase = "WARMING_UP" THEN "CUTOVER_INTENT"
       ELSE "DRAINING_OLD"
  /\ prodStoActive' = IF prodRotPhase = "CUTOVER_INTENT" THEN prodStoActive - 1 ELSE prodStoActive
  /\ prodStoDraining' = IF prodRotPhase = "CUTOVER_INTENT" THEN prodStoDraining + 1 ELSE prodStoDraining
  /\ UNCHANGED <<
       scenario, outerFlockOwner, innerSqliteOwner,
       expiredVerifyProbePending, frozenBlockedProbeTested,
       verifyLeaseValid, prodStdLeased, prodStdWarm, prodStdFrozen,
       prodRotated, verifyStdActive, verifyStoActive,
       verifyStoDraining, verifyRotPhase, verifyRotated, adoptVars, guardVars
     >>

ProdArchiveDrainingStorage ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ outerFlockOwner # "PROD_STO"
  /\ innerSqliteOwner # "PROD_STO"
  /\ prodRotPhase = "DRAINING_OLD"
  /\ prodStoDraining > 0
  /\ prodStoDraining' = prodStoDraining - 1
  /\ prodRotPhase' = "ARCHIVED"
  /\ prodRotated' = TRUE
  /\ UNCHANGED <<
       scenario, outerFlockOwner, innerSqliteOwner,
       expiredVerifyProbePending, frozenBlockedProbeTested,
       verifyLeaseValid, prodStdLeased, prodStdWarm, prodStdFrozen,
       prodStoActive, verifyStdActive, verifyStoActive,
       verifyStoDraining, verifyRotPhase, verifyRotated, adoptVars, guardVars
     >>

VerifySpawnNextBothLanes ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ outerFlockOwner = "VERIFY"
  /\ innerSqliteOwner = "VERIFY"
  /\ (verifyRotPhase = "ACTIVE" \/ expiredVerifyProbePending)
  /\ VerifyAdmitted
  /\ verifyStdActive' = verifyStdActive + 1
  /\ verifyStoActive' = verifyStoActive + 1
  /\ verifyRotPhase' = IF verifyRotPhase = "ACTIVE" THEN "SPAWNING_NEXT" ELSE verifyRotPhase
  /\ expiredVerifyProbePending' = FALSE
  /\ innerSqliteOwner' = "NONE"
  /\ outerFlockOwner' = "NONE"
  /\ UNCHANGED <<
       scenario, verifyLeaseValid, frozenBlockedProbeTested,
       prodStdLeased, prodStdWarm, prodStdFrozen,
       prodStoActive, prodStoDraining, prodRotPhase, prodRotated,
       verifyStoDraining, verifyRotated, adoptVars, guardVars
     >>

VerifyAdvanceAndArchive ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ outerFlockOwner # "VERIFY"
  /\ innerSqliteOwner # "VERIFY"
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
       scenario, outerFlockOwner, innerSqliteOwner,
       expiredVerifyProbePending, frozenBlockedProbeTested,
       verifyLeaseValid, prodStdLeased, prodStdWarm, prodStdFrozen,
       prodStoActive, prodStoDraining, prodRotPhase,
       prodRotated, adoptVars, guardVars
     >>

\* Once isolated verification group finishes rotating, its host LEASE_ID closes/expires:
\* B_other drops from 8 to 0 (unblocking WakeFrozenStdSlotGated on Prod) and arms a post-expiry
\* Fail-Closed probe verifying ~verifyLeaseValid rejects any further Verify spawn with 0 active VMs.
VerifyExpireHostQuotaLease ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ outerFlockOwner = "NONE"
  /\ innerSqliteOwner = "NONE"
  /\ verifyRotated
  /\ verifyRotPhase = "ARCHIVED"
  /\ verifyLeaseValid
  /\ verifyLeaseValid' = FALSE
  /\ verifyStdActive' = 0
  /\ verifyStoActive' = 0
  /\ verifyStoDraining' = 0
  /\ expiredVerifyProbePending' = TRUE
  /\ UNCHANGED <<
       scenario, outerFlockOwner, innerSqliteOwner, frozenBlockedProbeTested,
       prodStdLeased, prodStdWarm, prodStdFrozen, prodStoActive, prodStoDraining,
       prodRotPhase, prodRotated, verifyRotPhase, verifyRotated, adoptVars, guardVars
     >>

QuotaStutter ==
  /\ scenario = "DUAL_LANE_QUOTA"
  /\ outerFlockOwner = "NONE"
  /\ innerSqliteOwner = "NONE"
  /\ (
       (prodRotated /\ verifyRotated /\ ~verifyLeaseValid /\ ~expiredVerifyProbePending /\ prodStdFrozen = 0)
       \/ MutMergeLanesDoubleDeduct
     )
  /\ UNCHANGED vars

\* =========================================================================
\* Scenario 2 Actions: 4-boundary cold adoption, pre-key check & reentrant archive
\* =========================================================================

\* Boundary 1: 404 / dispatching-unknown tombstones consumed attempt, cleans reservation, and advances attempt + 1
ColdAdoptBoundary1NotFound404 ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState = "SPAWNING"
  /\ coldOutcome = "HTTP_404"
  /\ attempt < MaxAttempt
  /\ registeredAttempts' = registeredAttempts \cup {attempt}
  /\ reservationHeld' = TRUE
  /\ attempt' = attempt + 1
  /\ coldOutcome' = "ACTIVE_HOLDING"
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       prematureUnarchived, tombstoneCollision, slotState,
       leaseCommitted, leaseActive, leaseTtlPassed, archiveInterrupted,
       reapDroppedArchiving, fakeGreenZeroArchive, keylessLockDeleted,
       archivedCount, everDraining, cloudArchived, guardVars
     >>

\* Boundary 2: premature non-lock-holding terminal archives first, tombstones attempt, then advances attempt + 1
ColdAdoptBoundary2PrematureTerminal ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState = "SPAWNING"
  /\ coldOutcome = "PREMATURE_TERMINAL"
  /\ apiKeyAvailable
  /\ attempt < MaxAttempt
  /\ prematureUnarchived' = FALSE
  /\ registeredAttempts' = registeredAttempts \cup {attempt}
  /\ reservationHeld' = TRUE
  /\ attempt' = attempt + 1
  /\ coldOutcome' = "ACTIVE_HOLDING"
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       tombstoneCollision, slotState, leaseCommitted, leaseActive,
       leaseTtlPassed, archiveInterrupted, reapDroppedArchiving,
       fakeGreenZeroArchive, keylessLockDeleted, archivedCount,
       everDraining, cloudArchived, guardVars
     >>

\* Boundary 3: active lock-holding CREATING/RUNNING/WAITING_FOR_BACKGROUND_WORK adopts via waitForVmReady
ColdAdoptBoundary3WaitReady ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState = "SPAWNING"
  /\ coldOutcome = "ACTIVE_HOLDING"
  /\ tombstoneCollision' = (tombstoneCollision \/ (attempt \in registeredAttempts))
  /\ coldOutcome' = "READY_FOR_LOCK"
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       attempt, reservationHeld, prematureUnarchived, registeredAttempts,
       slotState, leaseCommitted, leaseActive, leaseTtlPassed,
       archiveInterrupted, reapDroppedArchiving, fakeGreenZeroArchive,
       keylessLockDeleted, archivedCount, everDraining, cloudArchived, guardVars
     >>

\* Boundary 4a: deterministic sys-rot lease writes remote .lock FIRST, then commits SQLite pool_leases
ColdAdoptBoundary4LockRemoteThenCommit ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState = "SPAWNING"
  /\ coldOutcome = "READY_FOR_LOCK"
  /\ tombstoneCollision' = (tombstoneCollision \/ (attempt \in registeredAttempts))
  /\ registeredAttempts' = registeredAttempts \cup {attempt}
  /\ remoteLockPresent' = TRUE
  /\ reservationHeld' = FALSE
  /\ slotState' = "LEASED"
  /\ leaseCommitted' = TRUE
  /\ leaseActive' = TRUE
  /\ coldOutcome' = "NONE"
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       attempt, prematureUnarchived, leaseTtlPassed, archiveInterrupted,
       reapDroppedArchiving, fakeGreenZeroArchive, keylessLockDeleted,
       archivedCount, everDraining, cloudArchived, guardVarsWithoutLock
     >>

\* Boundary 4b: remote .lock write fails -> tombstones attempt, never enters HOT_IDLE, enters ARCHIVE_PENDING
ColdAdoptBoundary4RemoteLockFails ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState = "SPAWNING"
  /\ coldOutcome = "READY_FOR_LOCK"
  /\ attempt < MaxAttempt
  /\ tombstoneCollision' = (tombstoneCollision \/ (attempt \in registeredAttempts))
  /\ registeredAttempts' = registeredAttempts \cup {attempt}
  /\ remoteLockPresent' = FALSE
  /\ reservationHeld' = FALSE
  /\ slotState' = "ARCHIVE_PENDING"
  /\ everDraining' = TRUE
  /\ coldOutcome' = "NONE"
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       attempt, prematureUnarchived, leaseCommitted, leaseActive, leaseTtlPassed,
       archiveInterrupted, reapDroppedArchiving, fakeGreenZeroArchive,
       keylessLockDeleted, archivedCount, cloudArchived, guardVarsWithoutLock
     >>

\* Once a Boundary-4b ARCHIVE_PENDING slot completes cloud archive teardown, spawn retry must increment attempt + 1
RetryColdSpawnAfterFailedLockArchive ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState = "ARCHIVED"
  /\ cloudArchived
  /\ ~leaseCommitted
  /\ attempt < MaxAttempt
  /\ attempt' = attempt + 1
  /\ slotState' = "SPAWNING"
  /\ reservationHeld' = TRUE
  /\ coldOutcome' = "ACTIVE_HOLDING"
  /\ everDraining' = FALSE
  /\ cloudArchived' = FALSE
  /\ archivedCount' = 0
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       prematureUnarchived, registeredAttempts, tombstoneCollision,
       leaseCommitted, leaseActive, leaseTtlPassed, archiveInterrupted,
       reapDroppedArchiving, fakeGreenZeroArchive, keylessLockDeleted, guardVars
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
       slotState, leaseCommitted, leaseActive, leaseTtlPassed, archiveInterrupted,
       reapDroppedArchiving, fakeGreenZeroArchive, keylessLockDeleted,
       archivedCount, everDraining, cloudArchived, guardVars
     >>

\* Synchronous pre-key check on poolRelease --archive: refuses before SSH deletes remote .lock
PoolReleaseArchiveKeylessPrecheck ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState = "LEASED"
  /\ ~apiKeyAvailable
  /\ keylessLockDeleted' = (keylessLockDeleted \/ ~remoteLockPresent)
  /\ apiKeyAvailable' = TRUE
  /\ UNCHANGED <<
       scenario, quotaVars, testedKeylessPrecheck, attempt, reservationHeld,
       coldOutcome, prematureUnarchived, registeredAttempts,
       tombstoneCollision, slotState, leaseCommitted, leaseActive, leaseTtlPassed,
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
  /\ keylessLockDeleted' = (keylessLockDeleted \/ ~apiKeyAvailable)
  /\ remoteLockPresent' = FALSE
  /\ archiveInterrupted' = TRUE
  /\ leaseTtlPassed' = TRUE
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       attempt, reservationHeld, coldOutcome, prematureUnarchived,
       registeredAttempts, tombstoneCollision, leaseCommitted, leaseActive,
       reapDroppedArchiving, fakeGreenZeroArchive,
       archivedCount, cloudArchived, guardVarsWithoutLock
     >>

\* Slot eviction path into EVICTING draining state (verifying passive discovery immunity on EVICTING too)
BeginSlotEvictionDrain ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState = "LEASED"
  /\ apiKeyAvailable
  /\ slotState' = "EVICTING"
  /\ everDraining' = TRUE
  /\ keylessLockDeleted' = (keylessLockDeleted \/ ~apiKeyAvailable)
  /\ remoteLockPresent' = FALSE
  /\ leaseActive' = FALSE
  /\ leaseTtlPassed' = FALSE
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       attempt, reservationHeld, coldOutcome, prematureUnarchived,
       registeredAttempts, tombstoneCollision, leaseCommitted,
       archiveInterrupted, reapDroppedArchiving, fakeGreenZeroArchive,
       archivedCount, cloudArchived, guardVarsWithoutLock
     >>

\* Baseline: reapInline exempts ARCHIVING from ttl-expired; Mutation 4: marks ttl-expired and drops archive
ReapInlineOnArchivingSlot ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState = "ARCHIVING"
  /\ archiveInterrupted
  /\ leaseTtlPassed
  /\ ~reapDroppedArchiving
  /\ leaseActive' = (~MutReapArchivingTtlExpired /\ leaseActive)
  /\ reapDroppedArchiving' = MutReapArchivingTtlExpired
  /\ leaseTtlPassed' = FALSE
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       attempt, reservationHeld, coldOutcome, prematureUnarchived,
       registeredAttempts, tombstoneCollision, slotState, leaseCommitted, archiveInterrupted,
       fakeGreenZeroArchive, keylessLockDeleted, archivedCount,
       everDraining, cloudArchived, guardVars
     >>

\* Baseline: passive discovery protects ARCHIVING | ARCHIVE_PENDING | EVICTING; Mutation 5: resurrects HOT_IDLE
PassiveDiscoveryOnDrainingSlot ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState \in {"ARCHIVING", "ARCHIVE_PENDING", "EVICTING"}
  /\ ~cloudArchived
  /\ slotState' = IF MutPassiveResurrectDraining THEN "HOT_IDLE" ELSE slotState
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       attempt, reservationHeld, coldOutcome, prematureUnarchived,
       registeredAttempts, tombstoneCollision, leaseCommitted, leaseActive, leaseTtlPassed,
       archiveInterrupted, reapDroppedArchiving, fakeGreenZeroArchive,
       keylessLockDeleted, archivedCount, everDraining, cloudArchived, guardVars
     >>

\* Reentrant teardown completes vmDownCore to ARCHIVED across ARCHIVING | ARCHIVE_PENDING | EVICTING
PoolReleaseArchiveReenter ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ slotState \in {"ARCHIVING", "ARCHIVE_PENDING", "EVICTING"}
  /\ ~leaseTtlPassed
  /\ apiKeyAvailable
  /\ ~cloudArchived
  /\ archivedCount' = IF reapDroppedArchiving THEN 0 ELSE 1
  /\ fakeGreenZeroArchive' = reapDroppedArchiving
  /\ slotState' = IF reapDroppedArchiving THEN slotState ELSE "ARCHIVED"
  /\ cloudArchived' = ~reapDroppedArchiving
  /\ leaseActive' = FALSE
  /\ UNCHANGED <<
       scenario, quotaVars, apiKeyAvailable, testedKeylessPrecheck,
       attempt, reservationHeld, coldOutcome, prematureUnarchived,
       registeredAttempts, tombstoneCollision, leaseCommitted, leaseTtlPassed,
       archiveInterrupted, reapDroppedArchiving, keylessLockDeleted,
       everDraining, guardVars
     >>

AdoptArchiveStutter ==
  /\ scenario = "COLD_ADOPT_AND_ARCHIVE"
  /\ ((slotState = "ARCHIVED" /\ leaseCommitted) \/ fakeGreenZeroArchive \/ slotState = "HOT_IDLE")
  /\ UNCHANGED vars

\* =========================================================================
\* Scenario 3 Actions: Remote $HOME/.cursor-use/.lock.guard concurrency
\* =========================================================================

\* Step 1 of stale-guard recovery (_cu_tries >= 30): multiple contenders may concurrently observe STALE_DEAD
DetectStaleGuardTimeout(actor) ==
  /\ scenario = "LOCK_GUARD_CONCURRENCY"
  /\ guardExists
  /\ guardOwner = "STALE_DEAD"
  /\ actorStep[actor] = "IDLE"
  /\ ~guardHeld[actor]
  /\ ActorEligibleForGuard(actor)
  /\ actorStep' = [actorStep EXCEPT ![actor] = "SAW_STALE"]
  /\ UNCHANGED <<
       scenario, quotaVars, adoptVars, guardExists, guardOwner, guardHeld,
       remoteLockPresent, isSprintAnchor, remoteExpires, highWaterExpires,
       activeLeaseMinExpires, releaseStage, releaseKeepWarmExpires
     >>

\* Step 2 of stale-guard recovery: clears STALE_DEAD directory without setting _CU_GUARD_HELD yet
BreakStaleGuardClearDir(actor) ==
  /\ scenario = "LOCK_GUARD_CONCURRENCY"
  /\ actorStep[actor] = "SAW_STALE"
  /\ ~guardHeld[actor]
  /\ guardExists' = IF guardOwner = "STALE_DEAD" THEN FALSE ELSE guardExists
  /\ guardOwner' = IF guardOwner = "STALE_DEAD" THEN "NONE" ELSE guardOwner
  /\ actorStep' = [actorStep EXCEPT ![actor] = "READY_MKDIR"]
  /\ UNCHANGED <<
       scenario, quotaVars, adoptVars, guardHeld, remoteLockPresent, isSprintAnchor,
       remoteExpires, highWaterExpires, activeLeaseMinExpires,
       releaseStage, releaseKeepWarmExpires
     >>

\* Competing mkdir returns rc == 0: sole transition allowed to set _CU_GUARD_HELD = TRUE (guardHeld[actor])
AcquireGuardMkdirWin(actor) ==
  /\ scenario = "LOCK_GUARD_CONCURRENCY"
  /\ ~guardExists
  /\ guardOwner = "NONE"
  /\ actorStep[actor] \in {"IDLE", "READY_MKDIR"}
  /\ ~guardHeld[actor]
  /\ ActorEligibleForGuard(actor)
  /\ guardExists' = TRUE
  /\ guardOwner' = actor
  /\ guardHeld' = [guardHeld EXCEPT ![actor] = TRUE]
  /\ actorStep' = [actorStep EXCEPT ![actor] = "IN_CS"]
  /\ UNCHANGED <<
       scenario, quotaVars, adoptVars, remoteLockPresent, isSprintAnchor,
       remoteExpires, highWaterExpires, activeLeaseMinExpires,
       releaseStage, releaseKeepWarmExpires
     >>

\* Competing mkdir returns rc != 0 (EEXIST) while peer holds .lock.guard: _CU_GUARD_HELD stays FALSE
AcquireGuardMkdirFail(actor) ==
  /\ scenario = "LOCK_GUARD_CONCURRENCY"
  /\ guardExists
  /\ guardOwner # "STALE_DEAD"
  /\ guardOwner # actor
  /\ actorStep[actor] \in {"IDLE", "READY_MKDIR"}
  /\ ~guardHeld[actor]
  /\ ActorEligibleForGuard(actor)
  /\ guardHeld' = [guardHeld EXCEPT ![actor] = FALSE]
  /\ actorStep' = [actorStep EXCEPT ![actor] = "MKDIR_FAILED"]
  /\ UNCHANGED <<
       scenario, quotaVars, adoptVars, guardExists, guardOwner,
       remoteLockPresent, isSprintAnchor, remoteExpires, highWaterExpires,
       activeLeaseMinExpires, releaseStage, releaseKeepWarmExpires
     >>

\* EXIT/INT/TERM trap on failed/aborted contender: strictly gated by guardHeld[actor] (_CU_GUARD_HELD=1)
\* so a losing contender never rmdir's the live .lock.guard owned by the winner in IN_CS.
ExitTrapAfterFailedMkdir(actor) ==
  /\ scenario = "LOCK_GUARD_CONCURRENCY"
  /\ (
       actorStep[actor] = "MKDIR_FAILED"
       \/ (actorStep[actor] \in {"SAW_STALE", "READY_MKDIR"} /\ ~ActorEligibleForGuard(actor))
     )
  /\ guardExists' = IF guardHeld[actor] THEN FALSE ELSE guardExists
  /\ guardOwner' = IF guardHeld[actor] THEN "NONE" ELSE guardOwner
  /\ guardHeld' = [guardHeld EXCEPT ![actor] = FALSE]
  /\ actorStep' = [actorStep EXCEPT ![actor] = "IDLE"]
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
  /\ actorStep["RENEW"] = "IN_CS"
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
  /\ actorStep' = [actorStep EXCEPT !["RENEW"] = "IDLE"]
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
  /\ actorStep["RELEASE"] = "IN_CS"
  /\ remoteLockPresent
  /\ remoteLockPresent' = FALSE
  /\ activeLeaseMinExpires' = 0
  /\ releaseKeepWarmExpires' = 15
  /\ releaseStage' = "CLEANING_WORKSPACE"
  /\ guardExists' = FALSE
  /\ guardOwner' = "NONE"
  /\ guardHeld' = [guardHeld EXCEPT !["RELEASE"] = FALSE]
  /\ actorStep' = [actorStep EXCEPT !["RELEASE"] = "IDLE"]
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
  /\ actorStep["ACQUIRE"] = "IN_CS"
  /\ ~remoteLockPresent
  /\ remoteLockPresent' = TRUE
  /\ remoteExpires' = 30
  /\ highWaterExpires' = Max2(highWaterExpires, 30)
  /\ activeLeaseMinExpires' = 30
  /\ guardExists' = FALSE
  /\ guardOwner' = "NONE"
  /\ guardHeld' = [guardHeld EXCEPT !["ACQUIRE"] = FALSE]
  /\ actorStep' = [actorStep EXCEPT !["ACQUIRE"] = "IDLE"]
  /\ UNCHANGED <<
       scenario, quotaVars, adoptVars, isSprintAnchor,
       releaseStage, releaseKeepWarmExpires
     >>

\* Baseline Release step 2: re-acquires .lock.guard, re-verifies no active .lock, writes monotone .expires;
\* Mutation 6 writes .expires outside .lock.guard without re-checking .lock.
ReleaseStep2FinalizeExpires ==
  /\ scenario = "LOCK_GUARD_CONCURRENCY"
  /\ releaseStage = "CLEANING_WORKSPACE"
  /\ IF MutReleaseExpiresOutsideGuard
     THEN /\ ~guardHeld["RELEASE"]
          /\ actorStep["RELEASE"] = "IDLE"
     ELSE /\ guardExists
          /\ guardOwner = "RELEASE"
          /\ guardHeld["RELEASE"]
          /\ actorStep["RELEASE"] = "IN_CS"
  /\ remoteExpires' =
       IF MutReleaseExpiresOutsideGuard
       THEN releaseKeepWarmExpires
       ELSE IF remoteLockPresent
            THEN remoteExpires
            ELSE Max2(remoteExpires, releaseKeepWarmExpires)
  /\ highWaterExpires' =
       IF MutReleaseExpiresOutsideGuard \/ remoteLockPresent
       THEN highWaterExpires
       ELSE Max2(highWaterExpires, Max2(remoteExpires, releaseKeepWarmExpires))
  /\ releaseStage' = "DONE"
  /\ guardExists' = IF MutReleaseExpiresOutsideGuard THEN guardExists ELSE FALSE
  /\ guardOwner' = IF MutReleaseExpiresOutsideGuard THEN guardOwner ELSE "NONE"
  /\ guardHeld' =
       IF MutReleaseExpiresOutsideGuard
       THEN guardHeld
       ELSE [guardHeld EXCEPT !["RELEASE"] = FALSE]
  /\ actorStep' =
       IF MutReleaseExpiresOutsideGuard
       THEN actorStep
       ELSE [actorStep EXCEPT !["RELEASE"] = "IDLE"]
  /\ UNCHANGED <<
       scenario, quotaVars, adoptVars, remoteLockPresent,
       isSprintAnchor, activeLeaseMinExpires, releaseKeepWarmExpires
     >>

GuardDoneStutter ==
  /\ scenario = "LOCK_GUARD_CONCURRENCY"
  /\ releaseStage = "DONE"
  /\ ~guardExists
  /\ \A a \in GuardActors : actorStep[a] = "IDLE"
  /\ UNCHANGED vars

Next ==
  \/ \E c \in QuotaCallers : AcquireOuterFlock(c)
  \/ \E c \in QuotaCallers : EnterInnerSqliteImmediate(c)
  \/ ReleaseQuotaLocksImmediate
  \/ ClaimOnlineWarmStdSlotDeltaZero
  \/ WakeFrozenStdSlotGated
  \/ ProdSpawnNextStorage
  \/ ProdAdvanceWarmAndCutover
  \/ ProdArchiveDrainingStorage
  \/ VerifySpawnNextBothLanes
  \/ VerifyAdvanceAndArchive
  \/ VerifyExpireHostQuotaLease
  \/ QuotaStutter
  \/ ColdAdoptBoundary1NotFound404
  \/ ColdAdoptBoundary2PrematureTerminal
  \/ ColdAdoptBoundary3WaitReady
  \/ ColdAdoptBoundary4LockRemoteThenCommit
  \/ ColdAdoptBoundary4RemoteLockFails
  \/ RetryColdSpawnAfterFailedLockArchive
  \/ DropKeyBeforeArchiveAttempt
  \/ PoolReleaseArchiveKeylessPrecheck
  \/ PoolReleaseArchiveBeginAndInterrupt
  \/ BeginSlotEvictionDrain
  \/ ReapInlineOnArchivingSlot
  \/ PassiveDiscoveryOnDrainingSlot
  \/ PoolReleaseArchiveReenter
  \/ AdoptArchiveStutter
  \/ \E a \in GuardActors : DetectStaleGuardTimeout(a)
  \/ \E a \in GuardActors : BreakStaleGuardClearDir(a)
  \/ \E a \in GuardActors : AcquireGuardMkdirWin(a)
  \/ \E a \in GuardActors : AcquireGuardMkdirFail(a)
  \/ \E a \in GuardActors : ExitTrapAfterFailedMkdir(a)
  \/ RenewInsideGuard
  \/ ReleaseStep1DeleteLockUnderGuard
  \/ ConcurrentAcquireInsideGuard
  \/ ReleaseStep2FinalizeExpires
  \/ GuardDoneStutter

Fairness ==
  /\ \A c \in QuotaCallers : WF_vars(AcquireOuterFlock(c))
  /\ \A c \in QuotaCallers : WF_vars(EnterInnerSqliteImmediate(c))
  /\ WF_vars(ReleaseQuotaLocksImmediate)
  /\ SF_vars(ClaimOnlineWarmStdSlotDeltaZero)
  /\ WF_vars(WakeFrozenStdSlotGated)
  /\ SF_vars(ProdSpawnNextStorage)
  /\ SF_vars(ProdAdvanceWarmAndCutover)
  /\ SF_vars(ProdArchiveDrainingStorage)
  /\ SF_vars(VerifySpawnNextBothLanes)
  /\ SF_vars(VerifyAdvanceAndArchive)
  /\ WF_vars(VerifyExpireHostQuotaLease)
  /\ WF_vars(ColdAdoptBoundary1NotFound404)
  /\ WF_vars(ColdAdoptBoundary2PrematureTerminal)
  /\ WF_vars(ColdAdoptBoundary3WaitReady)
  /\ WF_vars(ColdAdoptBoundary4LockRemoteThenCommit)
  /\ WF_vars(RetryColdSpawnAfterFailedLockArchive)
  /\ WF_vars(PoolReleaseArchiveKeylessPrecheck)
  /\ WF_vars(PoolReleaseArchiveBeginAndInterrupt)
  /\ WF_vars(BeginSlotEvictionDrain)
  /\ WF_vars(ReapInlineOnArchivingSlot)
  /\ WF_vars(PoolReleaseArchiveReenter)
  /\ \A a \in GuardActors : WF_vars(BreakStaleGuardClearDir(a))
  /\ \A a \in GuardActors : WF_vars(ExitTrapAfterFailedMkdir(a))
  /\ WF_vars(DetectStaleGuardTimeout("RELEASE"))
  /\ WF_vars(AcquireGuardMkdirWin("RELEASE"))
  /\ WF_vars(RenewInsideGuard)
  /\ WF_vars(ConcurrentAcquireInsideGuard)
  /\ WF_vars(ReleaseStep1DeleteLockUnderGuard)
  /\ WF_vars(ReleaseStep2FinalizeExpires)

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
  /\ TypeOK
  /\ (innerSqliteOwner # "NONE" => outerFlockOwner = innerSqliteOwner)
  /\ (prodRotPhase \in {"SPAWNING_NEXT", "WARMING_UP", "CUTOVER_INTENT", "DRAINING_OLD"}
        => (outerFlockOwner # "PROD_STO" /\ innerSqliteOwner # "PROD_STO"))
  /\ (verifyRotPhase \in {"SPAWNING_NEXT", "WARMING_UP", "CUTOVER_INTENT", "DRAINING_OLD"}
        => (outerFlockOwner # "VERIFY" /\ innerSqliteOwner # "VERIFY"))

DualLaneQuotaConservation ==
  /\ ActiveCloudVms <= HostHardCap
  /\ ProdStdTotal <= ProdStdBase - BOther
  /\ ProdStoTotal <= ProdStoCap
  /\ VerifyStdTotal <= VerifyStdCap
  /\ VerifyStoTotal <= VerifyStoCap
  /\ (~verifyLeaseValid => VerifyActiveTotal = 0)

NoActiveLeaseOrExpiresRollback ==
  /\ Cardinality({p \in GuardActors : guardHeld[p]}) <= 1
  /\ \A p \in GuardActors : guardHeld[p] => (guardExists /\ guardOwner = p /\ actorStep[p] = "IN_CS")
  /\ \A p \in GuardActors : (actorStep[p] = "MKDIR_FAILED") => ~guardHeld[p]
  /\ remoteExpires >= highWaterExpires
  /\ (remoteLockPresent => remoteExpires >= activeLeaseMinExpires)
  /\ (slotState = "ARCHIVED" => cloudArchived)

BothGroupsEventuallyRotate ==
  <>(prodRotated /\ verifyRotated)

=============================================================================
