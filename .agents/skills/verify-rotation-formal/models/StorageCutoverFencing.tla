----------------------- MODULE StorageCutoverFencing -----------------------
EXTENDS Naturals

CONSTANTS
  MaxLsn,
  TSyncDegrade,
  TFence,
  ClockSkew,
  MutWatchdogMissSetsid,
  MutRollbackSkipClearOrSetLocal

FenceWindow == TFence + ClockSkew

VARIABLES
  phase,
  epoch,
  apiKeyAvailable,
  syncStandby,
  degradeTimer,
  globalReadOnly,
  appRwLogin,
  postmasterAlive,
  clientBackends,
  detachedSetsidBackend,
  primaryLsn,
  committedLsn,
  finalLsn,
  shadowHealth,
  shadowAppliedLsn,
  shadowPromoted,
  shadowWritable,
  promotionKind,
  cloudArchivedOld,
  watchdogTimer,
  oldHostQuiesceAudited,
  oldDiskWritesAfterPromote,
  syncRepDeadlocked,
  readOnlyTxFault,
  hasStandbySignal,
  hasResidualAutoConf

vars == <<
  phase,
  epoch,
  apiKeyAvailable,
  syncStandby,
  degradeTimer,
  globalReadOnly,
  appRwLogin,
  postmasterAlive,
  clientBackends,
  detachedSetsidBackend,
  primaryLsn,
  committedLsn,
  finalLsn,
  shadowHealth,
  shadowAppliedLsn,
  shadowPromoted,
  shadowWritable,
  promotionKind,
  cloudArchivedOld,
  watchdogTimer,
  oldHostQuiesceAudited,
  oldDiskWritesAfterPromote,
  syncRepDeadlocked,
  readOnlyTxFault,
  hasStandbySignal,
  hasResidualAutoConf
>>

TypeOK ==
  /\ phase \in {
       "STEADY",
       "STEPDOWN_RO_RELOADED",
       "CUTOVER_INTENT",
       "ROLLBACK_RO_RESET",
       "ROLLBACK_STUCK",
       "UNPLANNED_FROZEN",
       "COLD_STAGE",
       "COLD_SCRUBBED",
       "PROMOTED"
     }
  /\ epoch \in 1..2
  /\ apiKeyAvailable \in BOOLEAN
  /\ syncStandby \in BOOLEAN
  /\ degradeTimer \in 0..TSyncDegrade
  /\ globalReadOnly \in BOOLEAN
  /\ appRwLogin \in BOOLEAN
  /\ postmasterAlive \in BOOLEAN
  /\ clientBackends \in 0..1
  /\ detachedSetsidBackend \in BOOLEAN
  /\ primaryLsn \in 0..MaxLsn
  /\ committedLsn \in 0..MaxLsn
  /\ finalLsn \in 0..MaxLsn
  /\ shadowHealth \in {"ALIVE", "DISCONNECTED", "DEAD"}
  /\ shadowAppliedLsn \in 0..MaxLsn
  /\ shadowPromoted \in BOOLEAN
  /\ shadowWritable \in BOOLEAN
  /\ promotionKind \in {"NONE", "PLANNED", "UNPLANNED", "COLD_BOOTSTRAP"}
  /\ cloudArchivedOld \in BOOLEAN
  /\ watchdogTimer \in 0..FenceWindow
  /\ oldHostQuiesceAudited \in BOOLEAN
  /\ oldDiskWritesAfterPromote \in 0..1
  /\ syncRepDeadlocked \in BOOLEAN
  /\ readOnlyTxFault \in BOOLEAN
  /\ hasStandbySignal \in BOOLEAN
  /\ hasResidualAutoConf \in BOOLEAN

Init ==
  /\ phase = "STEADY"
  /\ epoch = 1
  /\ apiKeyAvailable = TRUE
  /\ syncStandby = TRUE
  /\ degradeTimer = 0
  /\ globalReadOnly = FALSE
  /\ appRwLogin = TRUE
  /\ postmasterAlive = TRUE
  /\ clientBackends = 0
  /\ detachedSetsidBackend = FALSE
  /\ primaryLsn = 0
  /\ committedLsn = 0
  /\ finalLsn = 0
  /\ shadowHealth = "ALIVE"
  /\ shadowAppliedLsn = 0
  /\ shadowPromoted = FALSE
  /\ shadowWritable = FALSE
  /\ promotionKind = "NONE"
  /\ cloudArchivedOld = FALSE
  /\ watchdogTimer = 0
  /\ oldHostQuiesceAudited = FALSE
  /\ oldDiskWritesAfterPromote = 0
  /\ syncRepDeadlocked = FALSE
  /\ readOnlyTxFault = FALSE
  /\ hasStandbySignal = FALSE
  /\ hasResidualAutoConf = FALSE

\* --- Steady-state semi-sync writes, setsid() backends, and bounded async degradation ---

SteadySemiSyncWrite ==
  /\ phase = "STEADY"
  /\ postmasterAlive
  /\ ~globalReadOnly
  /\ appRwLogin
  /\ syncStandby
  /\ shadowHealth = "ALIVE"
  /\ primaryLsn < MaxLsn
  /\ primaryLsn' = primaryLsn + 1
  /\ committedLsn' = primaryLsn + 1
  /\ shadowAppliedLsn' = primaryLsn + 1
  /\ UNCHANGED <<
       phase, epoch, apiKeyAvailable, syncStandby, degradeTimer,
       globalReadOnly, appRwLogin, postmasterAlive, clientBackends,
       detachedSetsidBackend, finalLsn, shadowHealth, shadowPromoted,
       shadowWritable, promotionKind, cloudArchivedOld, watchdogTimer,
       oldHostQuiesceAudited, oldDiskWritesAfterPromote, syncRepDeadlocked, readOnlyTxFault,
       hasStandbySignal, hasResidualAutoConf
     >>

StartInFlightSetsidWrite ==
  /\ phase = "STEADY"
  /\ postmasterAlive
  /\ ~globalReadOnly
  /\ appRwLogin
  /\ clientBackends = 0
  /\ ~detachedSetsidBackend
  /\ clientBackends' = 1
  /\ detachedSetsidBackend' = TRUE
  /\ UNCHANGED <<
       phase, epoch, apiKeyAvailable, syncStandby, degradeTimer,
       globalReadOnly, appRwLogin, postmasterAlive, primaryLsn,
       committedLsn, finalLsn, shadowHealth, shadowAppliedLsn,
       shadowPromoted, shadowWritable, promotionKind, cloudArchivedOld,
       watchdogTimer, oldHostQuiesceAudited, oldDiskWritesAfterPromote, syncRepDeadlocked,
       readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

FinishInFlightSetsidWrite ==
  /\ phase = "STEADY"
  /\ postmasterAlive
  /\ ~globalReadOnly
  /\ appRwLogin
  /\ detachedSetsidBackend
  /\ primaryLsn < MaxLsn
  /\ (~syncStandby \/ shadowHealth = "ALIVE")
  /\ primaryLsn' = primaryLsn + 1
  /\ committedLsn' = primaryLsn + 1
  /\ shadowAppliedLsn' =
       IF (shadowHealth = "ALIVE" /\ syncStandby) THEN primaryLsn + 1 ELSE shadowAppliedLsn
  /\ clientBackends' = 0
  /\ detachedSetsidBackend' = FALSE
  /\ UNCHANGED <<
       phase, epoch, apiKeyAvailable, syncStandby, degradeTimer,
       globalReadOnly, appRwLogin, postmasterAlive, finalLsn,
       shadowHealth, shadowPromoted, shadowWritable, promotionKind,
       cloudArchivedOld, watchdogTimer, oldHostQuiesceAudited, oldDiskWritesAfterPromote,
       syncRepDeadlocked, readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

ShadowDisconnectInSteady ==
  /\ phase = "STEADY"
  /\ shadowHealth = "ALIVE"
  /\ shadowHealth' = "DISCONNECTED"
  /\ degradeTimer' = 0
  /\ UNCHANGED <<
       phase, epoch, apiKeyAvailable, syncStandby, globalReadOnly,
       appRwLogin, postmasterAlive, clientBackends, detachedSetsidBackend,
       primaryLsn, committedLsn, finalLsn, shadowAppliedLsn,
       shadowPromoted, shadowWritable, promotionKind, cloudArchivedOld,
       watchdogTimer, oldHostQuiesceAudited, oldDiskWritesAfterPromote, syncRepDeadlocked,
       readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

TickSyncDegradeTimer ==
  /\ phase = "STEADY"
  /\ shadowHealth # "ALIVE"
  /\ syncStandby
  /\ degradeTimer < TSyncDegrade
  /\ degradeTimer' = degradeTimer + 1
  /\ UNCHANGED <<
       phase, epoch, apiKeyAvailable, syncStandby, globalReadOnly,
       appRwLogin, postmasterAlive, clientBackends, detachedSetsidBackend,
       primaryLsn, committedLsn, finalLsn, shadowHealth, shadowAppliedLsn,
       shadowPromoted, shadowWritable, promotionKind, cloudArchivedOld,
       watchdogTimer, oldHostQuiesceAudited, oldDiskWritesAfterPromote, syncRepDeadlocked,
       readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

StandaloneDegradeSemiSyncToAsync ==
  /\ phase = "STEADY"
  /\ shadowHealth # "ALIVE"
  /\ syncStandby
  /\ degradeTimer = TSyncDegrade
  /\ syncStandby' = FALSE
  /\ UNCHANGED <<
       phase, epoch, apiKeyAvailable, degradeTimer, globalReadOnly,
       appRwLogin, postmasterAlive, clientBackends, detachedSetsidBackend,
       primaryLsn, committedLsn, finalLsn, shadowHealth, shadowAppliedLsn,
       shadowPromoted, shadowWritable, promotionKind, cloudArchivedOld,
       watchdogTimer, oldHostQuiesceAudited, oldDiskWritesAfterPromote, syncRepDeadlocked,
       readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

SteadyAsyncWrite ==
  /\ phase = "STEADY"
  /\ postmasterAlive
  /\ ~globalReadOnly
  /\ appRwLogin
  /\ ~syncStandby
  /\ primaryLsn < MaxLsn
  /\ primaryLsn' = primaryLsn + 1
  /\ committedLsn' = primaryLsn + 1
  /\ UNCHANGED <<
       phase, epoch, apiKeyAvailable, syncStandby, degradeTimer,
       globalReadOnly, appRwLogin, postmasterAlive, clientBackends,
       detachedSetsidBackend, finalLsn, shadowHealth, shadowAppliedLsn,
       shadowPromoted, shadowWritable, promotionKind, cloudArchivedOld,
       watchdogTimer, oldHostQuiesceAudited, oldDiskWritesAfterPromote, syncRepDeadlocked,
       readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

ShadowReconnectStream ==
  /\ phase = "STEADY"
  /\ shadowHealth = "DISCONNECTED"
  /\ shadowHealth' = "ALIVE"
  /\ degradeTimer' = 0
  /\ UNCHANGED <<
       phase, epoch, apiKeyAvailable, syncStandby, globalReadOnly, appRwLogin,
       postmasterAlive, clientBackends, detachedSetsidBackend, primaryLsn,
       committedLsn, finalLsn, shadowAppliedLsn, shadowPromoted, shadowWritable,
       promotionKind, cloudArchivedOld, watchdogTimer, oldHostQuiesceAudited,
       oldDiskWritesAfterPromote, syncRepDeadlocked, readOnlyTxFault,
       hasStandbySignal, hasResidualAutoConf
     >>

ShadowCatchupAndRestoreSemiSync ==
  /\ phase = "STEADY"
  /\ shadowHealth = "ALIVE"
  /\ (~syncStandby \/ shadowAppliedLsn < primaryLsn)
  /\ shadowAppliedLsn' = primaryLsn
  /\ syncStandby' = TRUE
  /\ degradeTimer' = 0
  /\ UNCHANGED <<
       phase, epoch, apiKeyAvailable, globalReadOnly, appRwLogin, shadowHealth,
       postmasterAlive, clientBackends, detachedSetsidBackend,
       primaryLsn, committedLsn, finalLsn, shadowPromoted, shadowWritable,
       promotionKind, cloudArchivedOld, watchdogTimer, oldHostQuiesceAudited,
       oldDiskWritesAfterPromote, syncRepDeadlocked, readOnlyTxFault,
       hasStandbySignal, hasResidualAutoConf
     >>

ToggleApiKeyOutage ==
  /\ phase \in {"STEADY", "STEPDOWN_RO_RELOADED", "CUTOVER_INTENT"}
  /\ apiKeyAvailable
  /\ apiKeyAvailable' = FALSE
  /\ UNCHANGED <<
       phase, epoch, syncStandby, degradeTimer, globalReadOnly, appRwLogin,
       postmasterAlive, clientBackends, detachedSetsidBackend, primaryLsn,
       committedLsn, finalLsn, shadowHealth, shadowAppliedLsn,
       shadowPromoted, shadowWritable, promotionKind, cloudArchivedOld,
       watchdogTimer, oldHostQuiesceAudited, oldDiskWritesAfterPromote, syncRepDeadlocked,
       readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

RestoreApiKey ==
  /\ phase = "UNPLANNED_FROZEN"
  /\ ~apiKeyAvailable
  /\ apiKeyAvailable' = TRUE
  /\ UNCHANGED <<
       phase, epoch, syncStandby, degradeTimer, globalReadOnly, appRwLogin,
       postmasterAlive, clientBackends, detachedSetsidBackend, primaryLsn,
       committedLsn, finalLsn, shadowHealth, shadowAppliedLsn,
       shadowPromoted, shadowWritable, promotionKind, cloudArchivedOld,
       watchdogTimer, oldHostQuiesceAudited, oldDiskWritesAfterPromote, syncRepDeadlocked,
       readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

\* --- Planned Step-Down -> CUTOVER_INTENT -> Keyless Promotion or Safe Rollback ---

StepDown1ClearSyncAndReloadRo ==
  /\ phase = "STEADY"
  /\ shadowHealth = "ALIVE"
  /\ syncStandby' = FALSE
  /\ globalReadOnly' = TRUE
  /\ phase' = "STEPDOWN_RO_RELOADED"
  /\ UNCHANGED <<
       epoch, apiKeyAvailable, degradeTimer, appRwLogin, postmasterAlive,
       clientBackends, detachedSetsidBackend, primaryLsn, committedLsn,
       finalLsn, shadowHealth, shadowAppliedLsn, shadowPromoted,
       shadowWritable, promotionKind, cloudArchivedOld, watchdogTimer,
       oldHostQuiesceAudited, oldDiskWritesAfterPromote, syncRepDeadlocked, readOnlyTxFault,
       hasStandbySignal, hasResidualAutoConf
     >>

\* Pre-existing BEGIN READ WRITE setsid() session started before reload can commit locally
\* once StepDown1 cleared synchronous_standby_names, leaving finalLsn > shadowAppliedLsn.
InFlightCommitDuringStepDownRo ==
  /\ phase = "STEPDOWN_RO_RELOADED"
  /\ postmasterAlive
  /\ globalReadOnly
  /\ ~syncStandby
  /\ detachedSetsidBackend
  /\ primaryLsn < MaxLsn
  /\ primaryLsn' = primaryLsn + 1
  /\ committedLsn' = primaryLsn + 1
  /\ clientBackends' = 0
  /\ detachedSetsidBackend' = FALSE
  /\ UNCHANGED <<
       phase, epoch, apiKeyAvailable, syncStandby, degradeTimer,
       globalReadOnly, appRwLogin, postmasterAlive, finalLsn, shadowHealth,
       shadowAppliedLsn, shadowPromoted, shadowWritable, promotionKind,
       cloudArchivedOld, watchdogTimer, oldHostQuiesceAudited,
       oldDiskWritesAfterPromote, syncRepDeadlocked, readOnlyTxFault,
       hasStandbySignal, hasResidualAutoConf
     >>

StepDown2LocalTxNologinAndDrain ==
  /\ phase = "STEPDOWN_RO_RELOADED"
  /\ globalReadOnly
  /\ ~syncStandby
  /\ appRwLogin' = FALSE
  /\ clientBackends' = 0
  /\ detachedSetsidBackend' = FALSE
  /\ finalLsn' = primaryLsn
  /\ phase' = "CUTOVER_INTENT"
  /\ UNCHANGED <<
       epoch, apiKeyAvailable, syncStandby, degradeTimer, globalReadOnly,
       postmasterAlive, primaryLsn, committedLsn, shadowHealth,
       shadowAppliedLsn, shadowPromoted, shadowWritable, promotionKind,
       cloudArchivedOld, watchdogTimer, oldHostQuiesceAudited, oldDiskWritesAfterPromote,
       syncRepDeadlocked, readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

\* Models restart recovery into CUTOVER_INTENT where postgresql.auto.conf still had standby names set
CrashRestartIntoCutoverIntentWithResidualSync ==
  /\ phase = "CUTOVER_INTENT"
  /\ ~syncStandby
  /\ syncStandby' = TRUE
  /\ UNCHANGED <<
       phase, epoch, apiKeyAvailable, degradeTimer, globalReadOnly,
       appRwLogin, postmasterAlive, clientBackends, detachedSetsidBackend,
       primaryLsn, committedLsn, finalLsn, shadowHealth, shadowAppliedLsn,
       shadowPromoted, shadowWritable, promotionKind, cloudArchivedOld,
       watchdogTimer, oldHostQuiesceAudited, oldDiskWritesAfterPromote, syncRepDeadlocked,
       readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

ShadowCatchupToFinalLsn ==
  /\ phase = "CUTOVER_INTENT"
  /\ shadowHealth = "ALIVE"
  /\ shadowAppliedLsn < finalLsn
  /\ shadowAppliedLsn' = finalLsn
  /\ UNCHANGED <<
       phase, epoch, apiKeyAvailable, syncStandby, degradeTimer,
       globalReadOnly, appRwLogin, postmasterAlive, clientBackends,
       detachedSetsidBackend, primaryLsn, committedLsn, finalLsn,
       shadowHealth, shadowPromoted, shadowWritable, promotionKind,
       cloudArchivedOld, watchdogTimer, oldHostQuiesceAudited, oldDiskWritesAfterPromote,
       syncRepDeadlocked, readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

\* Keyless forward progress from CUTOVER_INTENT once Shadow catches up to finalLsn
CutoverKeylessPromoteShadow ==
  /\ phase = "CUTOVER_INTENT"
  /\ shadowHealth = "ALIVE"
  /\ shadowAppliedLsn >= finalLsn
  /\ epoch' = 2
  /\ shadowPromoted' = TRUE
  /\ shadowWritable' = TRUE
  /\ promotionKind' = "PLANNED"
  /\ phase' = "PROMOTED"
  /\ UNCHANGED <<
       apiKeyAvailable, syncStandby, degradeTimer, globalReadOnly,
       appRwLogin, postmasterAlive, clientBackends, detachedSetsidBackend,
       primaryLsn, committedLsn, finalLsn, shadowHealth, shadowAppliedLsn,
       cloudArchivedOld, watchdogTimer, oldHostQuiesceAudited, oldDiskWritesAfterPromote,
       syncRepDeadlocked, readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

ShadowDieDuringCutoverIntent ==
  /\ phase = "CUTOVER_INTENT"
  /\ shadowHealth = "ALIVE"
  /\ shadowHealth' = "DEAD"
  /\ UNCHANGED <<
       phase, epoch, apiKeyAvailable, syncStandby, degradeTimer,
       globalReadOnly, appRwLogin, postmasterAlive, clientBackends,
       detachedSetsidBackend, primaryLsn, committedLsn, finalLsn,
       shadowAppliedLsn, shadowPromoted, shadowWritable, promotionKind,
       cloudArchivedOld, watchdogTimer, oldHostQuiesceAudited, oldDiskWritesAfterPromote,
       syncRepDeadlocked, readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

\* Baseline clears synchronous_standby_names and resets default_transaction_read_only;
\* Mutation 3 skips standalone clear/reset before attempting ALTER ROLE app_rw LOGIN.
Rollback1ClearSyncAndResetRo ==
  /\ phase = "CUTOVER_INTENT"
  /\ shadowHealth = "DEAD"
  /\ syncStandby' = (MutRollbackSkipClearOrSetLocal /\ syncStandby)
  /\ globalReadOnly' = (MutRollbackSkipClearOrSetLocal /\ globalReadOnly)
  /\ phase' = "ROLLBACK_RO_RESET"
  /\ UNCHANGED <<
       epoch, apiKeyAvailable, degradeTimer, appRwLogin, postmasterAlive,
       clientBackends, detachedSetsidBackend, primaryLsn, committedLsn,
       finalLsn, shadowHealth, shadowAppliedLsn, shadowPromoted,
       shadowWritable, promotionKind, cloudArchivedOld, watchdogTimer,
       oldHostQuiesceAudited, oldDiskWritesAfterPromote, syncRepDeadlocked,
       readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

Rollback2UnlockLoginWithSetLocal ==
  /\ phase = "ROLLBACK_RO_RESET"
  /\ syncRepDeadlocked' = (syncStandby /\ shadowHealth = "DEAD")
  /\ readOnlyTxFault' = globalReadOnly
  /\ appRwLogin' = (~(syncStandby /\ shadowHealth = "DEAD") /\ ~globalReadOnly)
  /\ phase' =
       IF ((syncStandby /\ shadowHealth = "DEAD") \/ globalReadOnly)
       THEN "ROLLBACK_STUCK"
       ELSE "STEADY"
  /\ UNCHANGED <<
       epoch, apiKeyAvailable, syncStandby, degradeTimer, globalReadOnly,
       postmasterAlive, clientBackends, detachedSetsidBackend,
       primaryLsn, committedLsn, finalLsn, shadowHealth, shadowAppliedLsn,
       shadowPromoted, shadowWritable, promotionKind, cloudArchivedOld,
       watchdogTimer, oldHostQuiesceAudited, oldDiskWritesAfterPromote,
       hasStandbySignal, hasResidualAutoConf
     >>

\* --- Unplanned Freeze Fault in Semi-Sync Steady State + postgres UID kill(-1, SIGKILL) ---

PrimaryFreezeInSemiSyncSteady ==
  /\ phase = "STEADY"
  /\ shadowHealth = "ALIVE"
  /\ syncStandby
  /\ shadowAppliedLsn = committedLsn
  /\ phase' = "UNPLANNED_FROZEN"
  /\ watchdogTimer' = 0
  /\ UNCHANGED <<
       epoch, apiKeyAvailable, syncStandby, degradeTimer, globalReadOnly,
       appRwLogin, postmasterAlive, clientBackends, detachedSetsidBackend,
       primaryLsn, committedLsn, finalLsn, shadowHealth, shadowAppliedLsn,
       shadowPromoted, shadowWritable, promotionKind, cloudArchivedOld,
       oldHostQuiesceAudited, oldDiskWritesAfterPromote, syncRepDeadlocked, readOnlyTxFault,
       hasStandbySignal, hasResidualAutoConf
     >>

\* Unplanned failover strictly requires CURSOR_API_KEY to confirm archiveAgent first
ArchiveFrozenPrimaryWithKey ==
  /\ phase = "UNPLANNED_FROZEN"
  /\ apiKeyAvailable
  /\ ~cloudArchivedOld
  /\ cloudArchivedOld' = TRUE
  /\ UNCHANGED <<
       phase, epoch, apiKeyAvailable, syncStandby, degradeTimer,
       globalReadOnly, appRwLogin, postmasterAlive, clientBackends,
       detachedSetsidBackend, primaryLsn, committedLsn, finalLsn,
       shadowHealth, shadowAppliedLsn, shadowPromoted, shadowWritable,
       promotionKind, watchdogTimer, oldHostQuiesceAudited, oldDiskWritesAfterPromote,
       syncRepDeadlocked, readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

WatchdogTickToFence ==
  /\ phase = "UNPLANNED_FROZEN"
  /\ watchdogTimer < TFence
  /\ watchdogTimer' = watchdogTimer + 1
  /\ UNCHANGED <<
       phase, epoch, apiKeyAvailable, syncStandby, degradeTimer,
       globalReadOnly, appRwLogin, postmasterAlive, clientBackends,
       detachedSetsidBackend, primaryLsn, committedLsn, finalLsn,
       shadowHealth, shadowAppliedLsn, shadowPromoted, shadowWritable,
       promotionKind, cloudArchivedOld, oldHostQuiesceAudited, oldDiskWritesAfterPromote,
       syncRepDeadlocked, readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

\* Baseline: setresgid/setresuid to dedicated postgres UID + kill(-1, SIGKILL) kills postmaster AND setsid() backends
\* Mutation 2: killpg on postmaster leaves setsid()-detached active write backend alive
WatchdogExecuteSelfFence ==
  /\ phase = "UNPLANNED_FROZEN"
  /\ watchdogTimer = TFence
  /\ postmasterAlive
  /\ postmasterAlive' = FALSE
  /\ clientBackends' = IF MutWatchdogMissSetsid THEN clientBackends ELSE 0
  /\ detachedSetsidBackend' = (MutWatchdogMissSetsid /\ detachedSetsidBackend)
  /\ UNCHANGED <<
       phase, epoch, apiKeyAvailable, syncStandby, degradeTimer,
       globalReadOnly, appRwLogin, primaryLsn, committedLsn, finalLsn,
       shadowHealth, shadowAppliedLsn, shadowPromoted, shadowWritable,
       promotionKind, cloudArchivedOld, watchdogTimer, oldHostQuiesceAudited,
       oldDiskWritesAfterPromote, syncRepDeadlocked, readOnlyTxFault,
       hasStandbySignal, hasResidualAutoConf
     >>

WatchdogCrossClockSkew ==
  /\ phase = "UNPLANNED_FROZEN"
  /\ ~postmasterAlive
  /\ watchdogTimer >= TFence
  /\ watchdogTimer < FenceWindow
  /\ watchdogTimer' = watchdogTimer + 1
  /\ UNCHANGED <<
       phase, epoch, apiKeyAvailable, syncStandby, degradeTimer,
       globalReadOnly, appRwLogin, postmasterAlive, clientBackends,
       detachedSetsidBackend, primaryLsn, committedLsn, finalLsn,
       shadowHealth, shadowAppliedLsn, shadowPromoted, shadowWritable,
       promotionKind, cloudArchivedOld, oldHostQuiesceAudited, oldDiskWritesAfterPromote,
       syncRepDeadlocked, readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

UnplannedPromoteShadow ==
  /\ phase = "UNPLANNED_FROZEN"
  /\ apiKeyAvailable
  /\ cloudArchivedOld
  /\ ~postmasterAlive
  /\ watchdogTimer = FenceWindow
  /\ shadowHealth = "ALIVE"
  /\ epoch' = 2
  /\ shadowPromoted' = TRUE
  /\ shadowWritable' = TRUE
  /\ promotionKind' = "UNPLANNED"
  /\ phase' = "PROMOTED"
  /\ UNCHANGED <<
       apiKeyAvailable, syncStandby, degradeTimer, globalReadOnly,
       appRwLogin, postmasterAlive, clientBackends, detachedSetsidBackend,
       primaryLsn, committedLsn, finalLsn, shadowHealth, shadowAppliedLsn,
       cloudArchivedOld, watchdogTimer, oldHostQuiesceAudited, oldDiskWritesAfterPromote,
       syncRepDeadlocked, readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

\* Post-promotion quiesce audit on retiring leg: confirms zero surviving setsid() writer,
\* or detects late split-brain flush when Mutation 2 missed setsid() backends.
VerifyOldPrimaryQuiescedPostPromote ==
  /\ phase = "PROMOTED"
  /\ shadowWritable
  /\ ~oldHostQuiesceAudited
  /\ oldHostQuiesceAudited' = TRUE
  /\ oldDiskWritesAfterPromote' = IF detachedSetsidBackend THEN 1 ELSE 0
  /\ UNCHANGED <<
       phase, epoch, apiKeyAvailable, syncStandby, degradeTimer,
       globalReadOnly, appRwLogin, postmasterAlive, clientBackends,
       detachedSetsidBackend, primaryLsn, committedLsn, finalLsn,
       shadowHealth, shadowAppliedLsn, shadowPromoted, shadowWritable,
       promotionKind, cloudArchivedOld, watchdogTimer, syncRepDeadlocked,
       readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

\* --- Tier-3 Cold Bootstrap (scrub standby/recovery signals & auto.conf before mv -T) ---

DualLegCatastrophicLoss ==
  /\ phase = "STEADY"
  /\ shadowHealth # "ALIVE"
  /\ ~syncStandby
  /\ phase' = "COLD_STAGE"
  /\ postmasterAlive' = FALSE
  /\ appRwLogin' = FALSE
  /\ clientBackends' = 0
  /\ detachedSetsidBackend' = FALSE
  /\ hasStandbySignal' = TRUE
  /\ hasResidualAutoConf' = TRUE
  /\ UNCHANGED <<
       epoch, apiKeyAvailable, syncStandby, degradeTimer, globalReadOnly,
       primaryLsn, committedLsn, finalLsn, shadowHealth, shadowAppliedLsn,
       shadowPromoted, shadowWritable, promotionKind, cloudArchivedOld,
       watchdogTimer, oldHostQuiesceAudited, oldDiskWritesAfterPromote,
       syncRepDeadlocked, readOnlyTxFault
     >>

ColdBootstrapScrubSignalsAndAutoConf ==
  /\ phase = "COLD_STAGE"
  /\ hasStandbySignal' = FALSE
  /\ hasResidualAutoConf' = FALSE
  /\ phase' = "COLD_SCRUBBED"
  /\ UNCHANGED <<
       epoch, apiKeyAvailable, syncStandby, degradeTimer, globalReadOnly,
       appRwLogin, postmasterAlive, clientBackends, detachedSetsidBackend,
       primaryLsn, committedLsn, finalLsn, shadowHealth, shadowAppliedLsn,
       shadowPromoted, shadowWritable, promotionKind, cloudArchivedOld,
       watchdogTimer, oldHostQuiesceAudited, oldDiskWritesAfterPromote,
       syncRepDeadlocked, readOnlyTxFault
     >>

ColdBootstrapAtomicMvAndOpenLogin ==
  /\ phase = "COLD_SCRUBBED"
  /\ ~hasStandbySignal
  /\ ~hasResidualAutoConf
  /\ epoch' = 2
  /\ shadowPromoted' = TRUE
  /\ shadowWritable' = TRUE
  /\ promotionKind' = "COLD_BOOTSTRAP"
  /\ phase' = "PROMOTED"
  /\ UNCHANGED <<
       apiKeyAvailable, syncStandby, degradeTimer, globalReadOnly,
       appRwLogin, postmasterAlive, clientBackends, detachedSetsidBackend,
       primaryLsn, committedLsn, finalLsn, shadowHealth, shadowAppliedLsn,
       cloudArchivedOld, watchdogTimer, oldHostQuiesceAudited, oldDiskWritesAfterPromote,
       syncRepDeadlocked, readOnlyTxFault, hasStandbySignal, hasResidualAutoConf
     >>

TerminalStutter ==
  /\ (phase = "PROMOTED" /\ oldHostQuiesceAudited) \/ phase = "ROLLBACK_STUCK"
  /\ UNCHANGED vars

Next ==
  \/ SteadySemiSyncWrite
  \/ StartInFlightSetsidWrite
  \/ FinishInFlightSetsidWrite
  \/ ShadowDisconnectInSteady
  \/ TickSyncDegradeTimer
  \/ StandaloneDegradeSemiSyncToAsync
  \/ SteadyAsyncWrite
  \/ ShadowReconnectStream
  \/ ShadowCatchupAndRestoreSemiSync
  \/ ToggleApiKeyOutage
  \/ RestoreApiKey
  \/ StepDown1ClearSyncAndReloadRo
  \/ InFlightCommitDuringStepDownRo
  \/ StepDown2LocalTxNologinAndDrain
  \/ CrashRestartIntoCutoverIntentWithResidualSync
  \/ ShadowCatchupToFinalLsn
  \/ CutoverKeylessPromoteShadow
  \/ ShadowDieDuringCutoverIntent
  \/ Rollback1ClearSyncAndResetRo
  \/ Rollback2UnlockLoginWithSetLocal
  \/ PrimaryFreezeInSemiSyncSteady
  \/ ArchiveFrozenPrimaryWithKey
  \/ WatchdogTickToFence
  \/ WatchdogExecuteSelfFence
  \/ WatchdogCrossClockSkew
  \/ UnplannedPromoteShadow
  \/ VerifyOldPrimaryQuiescedPostPromote
  \/ DualLegCatastrophicLoss
  \/ ColdBootstrapScrubSignalsAndAutoConf
  \/ ColdBootstrapAtomicMvAndOpenLogin
  \/ TerminalStutter

Fairness ==
  /\ WF_vars(TickSyncDegradeTimer)
  /\ WF_vars(StandaloneDegradeSemiSyncToAsync)
  /\ WF_vars(RestoreApiKey)
  /\ WF_vars(StepDown2LocalTxNologinAndDrain)
  /\ WF_vars(ShadowCatchupToFinalLsn)
  /\ WF_vars(CutoverKeylessPromoteShadow)
  /\ WF_vars(Rollback1ClearSyncAndResetRo)
  /\ WF_vars(Rollback2UnlockLoginWithSetLocal)
  /\ WF_vars(ArchiveFrozenPrimaryWithKey)
  /\ WF_vars(WatchdogTickToFence)
  /\ WF_vars(WatchdogExecuteSelfFence)
  /\ WF_vars(WatchdogCrossClockSkew)
  /\ WF_vars(UnplannedPromoteShadow)
  /\ WF_vars(VerifyOldPrimaryQuiescedPostPromote)
  /\ WF_vars(ColdBootstrapScrubSignalsAndAutoConf)
  /\ WF_vars(ColdBootstrapAtomicMvAndOpenLogin)

Spec == Init /\ [][Next]_vars /\ Fairness

\* --- Safety & Liveness Invariants ---

OldPrimaryAcceptingWrites ==
  /\ phase = "STEADY"
  /\ postmasterAlive
  /\ ~globalReadOnly
  /\ appRwLogin

CommittedDataLoss ==
  IF shadowPromoted /\ promotionKind \in {"PLANNED", "UNPLANNED"} /\ shadowAppliedLsn < committedLsn
  THEN 1
  ELSE 0

SplitBrainWrite ==
  IF (OldPrimaryAcceptingWrites /\ shadowWritable) \/ (oldDiskWritesAfterPromote > 0)
  THEN 1
  ELSE 0

NoSplitBrainAndZeroCommittedLoss ==
  /\ TypeOK
  /\ CommittedDataLoss = 0
  /\ SplitBrainWrite = 0
  /\ (promotionKind = "PLANNED" =>
        /\ shadowAppliedLsn >= finalLsn
        /\ finalLsn >= committedLsn
        /\ clientBackends = 0
        /\ ~detachedSetsidBackend)
  /\ (promotionKind = "UNPLANNED" =>
        /\ cloudArchivedOld
        /\ watchdogTimer >= FenceWindow
        /\ ~postmasterAlive)

TwoPhaseCutoverSafety ==
  /\ ~syncRepDeadlocked
  /\ ~readOnlyTxFault
  /\ (promotionKind = "COLD_BOOTSTRAP" => (~hasStandbySignal /\ ~hasResidualAutoConf))

WritablePrimaryExists ==
  \/ (OldPrimaryAcceptingWrites /\ (~syncStandby \/ shadowHealth = "ALIVE"))
  \/ (shadowPromoted /\ shadowWritable)

TwoPhaseCutoverAndBootstrapWritable ==
  /\ []TwoPhaseCutoverSafety
  /\ [](~WritablePrimaryExists => <>WritablePrimaryExists)
  /\ <>WritablePrimaryExists

=============================================================================
