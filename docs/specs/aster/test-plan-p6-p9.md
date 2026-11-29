# ASTER — Test plan Pha 6–9 (danh mục tối thiểu)

Thiết kế: [tech-design-p6-p9.md](tech-design-p6-p9.md). Các quy tắc ở `tech-design.md` §8.4 và `tech-design-p4-p5.md` §6.5 tiếp tục áp dụng.

## 0. Quy tắc tất định (bắt buộc, `qa-verifier` chặn nếu vi phạm)
1. **Không dùng `Task.Delay` hay `Thread.Sleep` làm oracle.** Muốn chờ thì dùng `TaskCompletionSource(RunContinuationsAsynchronously)` cộng `WaitAsync(10s)` làm lưới an toàn. Thời gian trong tiến trình (retry, timer InMemory, timeout request, cleanup, statistics) đi qua `FakeTimeProvider.Advance`.
2. Khi cần chứng minh "không xảy ra" (không hot-loop, không giao lại, không retry), dùng **sentinel** trên endpoint limit = 1 hoặc partition đơn: gửi sentinel sau message cần kiểm, chờ sentinel xử lý xong rồi mới assert counter.
3. Delay của broker thật (TTL RabbitMQ): chọn interval tối thiểu 1 s. Oracle là message tới (TCS), kèm assert `elapsed ≥ interval − 100 ms` đo bằng `Stopwatch`. Không assert cận trên (chỉ có lưới 30 s).
4. Dùng container thật: RabbitMQ `rabbitmq:4.1-management`, SQL `mcr.microsoft.com/mssql/server:2022-CU20-ubuntu-22.04`, Kafka `confluentinc/cp-kafka:7.9.0` (KRaft). Mỗi loại một container cho mỗi process qua collection fixture. Test nào phá broker phải dùng container riêng trong collection `DisableParallelization`. Tài nguyên (DB, queue, topic, group) có hậu tố GUID.
5. Thiếu Docker thì integration ghi **Not run**, không skip âm thầm. Fixture ném `SkipException` có lý do "Docker unavailable" và báo cáo QA tách mức bằng chứng riêng.
6. Mọi test integration chạy trên cả 3 TFM, tuần tự theo TFM trong CI.
7. Test privacy dùng sentinel `ASTER-SECRET-SENTINEL` trong payload, header user, `TenantId`, password/SASL/connection string. Assert sentinel không xuất hiện trong: log capture, exception `.Message`/`ToString()`, span attributes/events, metric tags.

## 1. Pha 6 — Unit (`Aster.Messaging.Tests`)
- `ExponentialBackoffRetryPolicy_*`: chuỗi delay với jitter seam = 0.5 (không có jitter), 0 và 1 (biên). Kẹp MaxDelay. `failedAttempt >= MaxAttempts` thì trả null.
- `IntervalRedeliveryPolicy_*`: index, hết interval thì null.
- `RetryOptions_Validation_*` / `RedeliveryOptions_Validation_*`: kiểm từng biên (MaxAttempts 0/11, MaxDelay > 30 s, interval < 1 s, > 24 h, không tăng dần, có phần lẻ ms, > 10 phần tử, đặt cả `Retry` lẫn `RetryPolicy`). Mọi lỗi được gom vào một `MessagingConfigurationException`.
- `DefaultErrorClassifier_PermanentSet` (theory trên đủ 11 kiểu, `AggregateException` mọi inner permanent, có inner transient), `_UnknownIsTransient`, `_ClassifierThrows_TreatedPermanent_Logged`.
- Consume pipeline với InMemory + FakeTimeProvider:
  - `NoRetryConfigured_BehaviorUnchanged_DeadLetterOnFirstFailure`.
  - `Transient_RetriedUpToMaxAttempts_ThenDeadLettered` (counter = 3, oracle dead-letter).
  - `Retry_EachAttemptNewScope` (id của scoped service khác nhau ở mỗi lần thử).
  - `Retry_DelayHonoured_ViaFakeTime` (chưa `Advance` thì lần 2 chưa chạy, xác nhận bằng sentinel trên một endpoint khác).
  - `Permanent_NotRetried`.
  - `Rejected_NotRetried_NotRedelivered`.
  - `StopDuringRetryWait_Abandons_NotDeadLettered`.
  - `AttemptTimeout_TreatedTransient_Retried`.
  - `SimulatedCrash_NotRetried`.
  - `DeliveryInfo_ExposesAttemptAndRedeliveryCount`.
  - `SameMessageIdAcrossAttempts`.
- Redelivery InMemory:
  - `Redelivery_AfterInterval_RedeliveryCountIncrements` (Advance 2 s rồi 5 s).
  - `Redelivery_Exhausted_DeadLettered_ReasonRetriesExhausted` (observer).
  - `Redelivery_SchedulerThrows_DeadLettered_RedeliveryFailed`.
  - `Redelivery_PolicyReturnsDelayNotInIntervals_TreatedAsNull_LoggedError`.
  - `Redelivery_StopCancelsPendingTimers`.
  - `Redelivery_OnTransportWithoutCapability_FailsAtStart` (transport giả).
- Observer: `Observer_CalledInOrder_ExceptionSwallowed_TimeoutBounded`, `_ContextHasNoExceptionMessage`.
- `IDeadLetterAdmin`: `Inspect_InMemory_Snapshot_NoBody`, `Requeue_InMemory_MovesOldestN_ResetsRedeliveryCount`, `_UnknownEndpoint_ArgumentException`, `_UnknownTransport_ArgumentException`, `_TransportWithoutAdmin_Unsupported`, `_BeforeStart_InvalidOperation`.
- Capability record: các member mới có giá trị mặc định false/null. InMemory khai báo `DelayedRedelivery`, `TemporaryEndpoints`, `MessagingSystem`.
- Telemetry (`Aster.Messaging.OpenTelemetry.Tests` + `ActivityListener`/`MeterListener` trong unit, `[Collection("Activity")]`):
  - `PublishConsume_SpanParentChild_TraceContextPropagated`.
  - `Process_InvalidTraceParent_RootSpan`.
  - `Retry_AddsEvent_NotNewTrace`.
  - `Metrics_TagKeys_SubsetOfAllowList` (meta, chạy mọi kịch bản).
  - `Spans_NoForbiddenAttributes_NoSentinel`.
  - `TelemetryDisabled_NoActivities`.
  - `OTelExtension_AddsBothSourcesAndMeters` (in-memory exporter).
- `LogPrivacyTests_Runtime` (sentinel).
- Health (`Aster.Messaging.HealthChecks` unit, InMemory + probe giả): `BusNotStarted_Unhealthy`, `TransportFaulted_Unhealthy`, `TransportRecovering_Degraded`, `NoProbe_Healthy`, `Outbox_BacklogThresholds_Degraded`, `Outbox_StatsThrows_FailureStatus_NoMessage`, `Data_NoHostOrUri`.
- Cleanup (unit với store giả + FakeTimeProvider): `Disabled_ByDefault_NoStoreCalls`, `Loops_UntilPartialBatch_OrMaxBatches`, `WarnsWhenInboxRetentionBelowRedeliveryHorizon`, `MissingSagaCleanupStore_WhenRetentionSet_FailsStart`.

## 2. Pha 6 — Integration
**RabbitMQ** (`Aster.Messaging.Transport.RabbitMQ.IntegrationTests`):
- `Redelivery_RetryQueues_DeclaredWithExactArgs` (dùng management API hoặc `QueueDeclarePassive` + so args qua HTTP API của container).
- `Redelivery_MainQueueArgs_Unchanged_ByteForByte`.
- `Redelivery_ProvisionTwice_No406`.
- `Redelivery_TwoIntervals_MessageReturnsAfterTtl_CountIncrements_SameMessageId`.
- `Redelivery_Exhausted_ToDeadLetterQueue`.
- `Redelivery_CrashAfterScheduleBeforeAck_Duplicate` (hook `AfterHandlerBeforeAck` kết hợp SimulatedCrash).
- `Redelivery_SchedulePublishFails_DeadLetteredByBroker_NoLoss`.
- `Redelivery_RedeliveryCountHeaderMalformed_Rejected`.
- `NoHotLoop_HandlerAlwaysThrows_DeliveryCountStaysOne` (sentinel).
- `Dlq_Inspect_ReturnsMetadata_NoBody_MessageCountPreserved`.
- `Dlq_Requeue_MovesToEndpoint_HeadersStripped`.
- `ChannelLevelRefusal_PublishWithoutWritePermission_MessagingException_NotUnavailable` (tạo user `configure=.*`, `write=^$` qua `rabbitmqctl`) (#1).
- `ChannelLevelRefusal_OutboxDispatcher_DeadLettersAfterMaxAttempts` (#1, trong suite SQL).
- `ConnectionLevelClose_StillTransportUnavailable` (hồi quy).
- `Health_Probe_ReflectsConnectionLossAndRecovery` (`close_all_connections`, container riêng).
- `Telemetry_EndToEnd_TraceThroughBroker`.
- `LogPrivacy_RabbitMq`.

**SQL Server** (`…Persistence.SqlServer.IntegrationTests`):
- `Retry_WithInbox_EachAttemptRollsBack_FinalCommitOnce`.
- `Retry_InboxDuplicateAfterRedelivery_Acked`.
- `Cleanup_HostedService_Enabled_DeletesOnlyEligible_NeverPendingLeasedDeadLettered`.
- `Cleanup_TwoReplicasConcurrently_Safe`.
- `OutboxStatistics_CountsAndOldestAge`.
- `DatabaseTarget_LocalhostVsDot_Passes_NoProbeNeeded` (#6).
- `DatabaseTarget_DifferentAliasSameServer_ProbePasses` (#6, dùng IP container và hostname container).
- `DatabaseTarget_DifferentDatabase_Fails_NoNamesInError` (#6).
- `DatabaseTarget_ProbeUnreachable_FailsClosed_NoNames` (#6).
- `Dispatcher_Telemetry_OutboxSpanLinksOriginalTrace`.

## 3. Pha 7 — Kafka (`Aster.Messaging.Transport.Kafka.IntegrationTests`)
- `KafkaTransportContractTests : TransportContractTests` có whitelist ở §3.8. Meta-test `ContractSuite_SkippedTests_MatchWhitelist` và `ForbiddenSkips_NotSkipped`.
- Thay thế bắt buộc:
  - `Kafka_ConcurrencyLimit_KeyedAcrossPartitions` (topic 4 partition, key khác nhau, chờ `inFlight == N`).
  - `Kafka_Stop_QueuedNotStarted_RedeliveredAfterRestart`.
- Riêng Kafka:
  - `Ordering_SamePartitionKey_PreservedWithConcurrency4`.
  - `Send_UnknownTopic_RoutedFalse_NoProduce` (kiểm metadata, topic không bị tạo ra).
  - `Publish_NoSubscriber_Succeeds`.
  - `DeadLetter_TopicHasReasonHeaders_OffsetCommittedOnlyAfterDlqAck` (hook `BeforeDeadLetterProduce` chặn, sau đó kiểm committed offset qua AdminClient `ListConsumerGroupOffsets`).
  - `DeadLetterProduceFails_NoHandlerReinvocation_NoOffsetCommit`.
  - `CrashBeforeCommit_Redelivered_InboxSuppresses` (kết hợp SQL, nằm trong suite E2E).
  - `Rebalance_SecondConsumerJoins_NoUnfinishedOffsetCommitted`.
  - `BrokerRestart_PublishConsumeResume` (container riêng).
  - `InitialConnect_BrokerDown_BlockRetriesUntilUp` (port cố định, `OnConnectAttempt` ≥ 2).
  - `BackgroundMode_PublishUnavailableUntilConnected`.
  - `Capabilities_RedeliveryConfigured_FailsAtStart`, `_PrefetchSet_Unsupported`, `_DurableFalse_Unsupported`, `_RequestClient_Unsupported`.
  - `MaxPayload_ExceedsBudget_RejectedBeforeProduce`.
  - `Header_DuplicateKeyOnWire_Rejected`.
  - `ClientProperties_ForbiddenKey_ConfigError` (theory, đủ danh sách).
  - `Security_SaslPlainOverPlaintext_RequiresOptIn`.
  - `Secrets_NotInLogsOrExceptions` (SASL password sentinel với broker SASL_PLAINTEXT được cấu hình trong container riêng. Nếu cấu hình SASL trong container không ổn định thì chỉ test config/log ở mức unit và ghi rõ trong báo cáo).
  - `Dlq_Inspect_NonDestructive`, `Dlq_Requeue_EachAtMostOncePerCommit`.
  - `Health_Probe`.
- Unit Kafka (không cần broker): topology naming và validation (`aster.` prefix, `.dead-letter`, > 249), header mapping round-trip, map mã lỗi sang exception (bảng §3.4).

## 4. Pha 8
**Request/reply** (InMemory unit + RabbitMQ integration):
- `GetResponse_Roundtrip`.
- `Timeout_RequestTimeoutException_PendingRemoved` (FakeTime với InMemory).
- `Cancelled_OCE_PendingRemoved`.
- `LateResponse_DiscardedCounted_Acked`.
- `UnroutableDestination_UnroutableMessageException`.
- `Respond_WithoutReplyTo_Throws`.
- `Respond_ForeignReplyTo_Throws_NothingSent`.
- `Respond_Twice_Throws`.
- `ResponseContractMismatch_Faults`.
- `PendingLimit_Exceeded_Throws`.
- `ReplyEndpoint_NotInTopology`.
- RabbitMQ `ReplyQueue_ExclusiveAutoDelete_RemovedOnStop`.
- `Concurrent1000Requests_AllCorrelatedCorrectly`.

**Scheduling** (SQL):
- `NotBefore_NotClaimedBeforeTime_ClaimedAfter`. Dùng `NotBefore = DB now + 2 s`, poll `Claim` cho tới khi có kết quả, assert thời điểm claim ≥ NotBefore theo giờ DB.
- `NotBefore_Past_ImmediatelyClaimable`.
- `NotBefore_TooFar_ArgumentOutOfRange`.
- `CancelScheduled_AllPending_Deleted`.
- `CancelScheduled_Leased_False`.
- `CancelScheduled_RaceWithClaim_ExactlyOneWins` (8 vòng song song).
- `Replay_DeadLetteredOnly_ResetsAttempts`.
- `GetDeadLettered_OrderedOldestFirst`.

**Saga** (unit InMemory store + SQL integration):
- `Start_CreatesInstance_InitialState`.
- `Transition_PersistedAndLoaded`.
- `Complete_SetsCompleted_LateEventPolicyApplied`.
- `UnexpectedEvent_FaultDeadLetters_IgnoreAcks`.
- `InvalidCorrelation_Rejected`.
- `HandlerThrows_StateNotSaved`.
- `ConcurrentEventsSameCorrelation_NoLostUpdate` (SQL: 2 endpoint worker, rowversion, `Retry.MaxAttempts = 5`, assert đủ cả hai hiệu ứng).
- `ConcurrentStarts_ExactlyOneInstance`.
- `SagaWithInboxAndOutbox_SingleTransaction_RollbackAll` (lỗi sau `SaveChanges` của store, trước commit).
- `DataTooLarge_Permanent`.
- Validation config: event không có handler, handler không có event, không có event `StartsSaga`, saga thiếu store hoặc có 2 store, inbox khác DbContext.
- `Migration_AddSagaStates_SchemaAndIndexes` (3 TFM), `CleanupCompletedSagas`.

**Replay tooling:** sample commands smoke (`Sample_OutboxReplayCommand_InMemoryMode`).

## 5. Hiệu năng & generator
### 5.1 Mediator hot path (unit, giữ toàn bộ suite hiện có)
- `Behavior_CallsNextTwice_InnerPipelineRunsTwice`.
- `Behavior_CallsNextConcurrently_BothComplete`.
- `Behavior_ShortCircuit_HandlerNotResolved`.
- `Behavior_StoresNextAndCallsAfterCompletion_StillCorrectRequest` (không rò dữ liệu giữa hai request).
- `SeventeenBehaviors_OrderPreserved` (đi qua đường frame fallback).
- `Send_NullRequest_FaultedTask_NotSyncThrow`.
- `Send_CancelledToken_CanceledTask`.
- `Handler_SyncThrow_FaultedTask`.
- `WrapperBuiltOncePerKey_ConcurrentFirstCalls`.
- Benchmark trước/sau ghi vào báo cáo. Allocation không assert trong unit test (theo ruling Pha 0–3).

### 5.2 Mapping inline
- Chạy **toàn bộ** suite `Aster.Mapping.Tests` hai lần qua fixture `InlineNestedMaps = true/false` (theory tham số hoá bằng base class). Kết quả và exception (type + message) phải trùng nhau.
- `Recursive_SelfReferencing_NotInlined_DepthErrorUnchanged`, `MutualRecursion_NotInlined`, `NodeBudgetExceeded_FallsBackToSlot`, `CompileCounter_Unchanged_AfterBuild_InlineOn`, `Depth_ExceededThroughInlinedChain_SameMessage`.

### 5.3 Generator snapshot và diagnostic (`*.SourceGenerator.Tests`, net10.0)
- Harness: `CSharpGeneratorDriver` + `Microsoft.CodeAnalysis.CSharp` 4.14.0, compilation tham chiếu `Aster.Mediator`/`Aster.Mapping` thật. Snapshot là file `Snapshots/<Test>.verified.cs`, so sánh chuỗi sau khi chuẩn hoá `\r\n`. Khi snapshot khác, test ghi ra `.received.cs` và fail. Cập nhật snapshot là thao tác thủ công, phải được review.
- Mỗi diagnostic ID (ASTER1001–1004, ASTER2001–2010) có ít nhất một test dương (ID, severity, vị trí) và một test âm (không báo nhầm).
- Kiểm tính incremental: chạy driver hai lần với một edit không liên quan, assert `IncrementalStepRunReason` của các output là `Cached`/`Unchanged`, tức pipeline không tạo lại output.
- Code sinh ra compile không cảnh báo khi `TreatWarningsAsErrors` và nullable bật, ở `LangVersion` 10 và 12.
- Mediator: assembly không có handler thì không sinh module. Có handler nested private thì sinh ASTER1002 và không có attribute. Closed generic request/notification. Project tham chiếu generator nhưng không tham chiếu Aster.Mediator thì báo ASTER1004.
- Mapping: mọi quy tắc của bảng §3.4/§8.2 đều có snapshot ít nhất một lần (numeric, enum, nullable, collection gồm 7 kiểu đích, ctor, `init`, `required`, nested, map-into).

### 5.4 Parity (`Aster.Generators.ParityTests`, 3 TFM)
- Fixture model dùng chung (một assembly test có handler/map). Hai đường chạy song song:
  - Runtime: `UseGeneratedRegistrations = false`, mapping qua `CreateMap` với cấu hình tương đương.
  - Generated: module được dùng thật. Assert bằng internal counter: không gọi `GetTypes()`, không gọi `MakeGenericType` cho dispatcher.
- Mediator: `Parity_RequestHandlerSet`, `Parity_NotificationOrder` (gồm nested type, tên chỉ khác hoa/thường, closed generic), `Parity_BehaviorOrder`, `Parity_Exceptions` (thiếu handler, mismatch response, trùng handler xuyên assembly).
- Mapping: với mỗi fixture so `Map` runtime và generated bằng deep-equality, đồng thời so type + message của exception (null→non-null, enum không khai báo, string→enum sai, vượt depth/vòng). Gồm cả map generated lồng trong map runtime và ngược lại.
- Benchmark: `[GlobalSetup]` của Comparison assert parity kết quả. Smoke `dotnet run -c Release --project tests/Benchmarks/Aster.Benchmarks.Comparison -- --filter * --job dry` chạy trong CI.

## 6. Pha 9
- `PublicApi_UnshippedEmpty_WhenNotPreview` (architecture).
- `GeneratorPackages_NoLibFolder_AnalyzerPath` (đọc `.nupkg` sau `dotnet pack`).
- `ComparisonPackages_OnlyInComparisonProject`.
- `NetStandard20_OnlyRoslynComponents`.
- `Packages_HaveReadmeLicenseRepositorySymbols` (nuspec).
- Local: `eng/scripts/sbom.ps1` tạo được `manifest.spdx.json` hợp lệ (parse JSON, có `spdxVersion: SPDX-2.2`, mỗi nupkg đều có mặt). `docfx build --warningsAsErrors` thành công. `actionlint` chạy trên `.github/workflows/*.yml` nếu có tool, không có thì ghi **Not run**.
- Workflow static test (architecture/unit, đọc YAML dưới dạng text):
  - Không có chuỗi giống secret: regex key/token, không có `password:` mang giá trị literal.
  - `release.yml` chỉ có `workflow_dispatch`.
  - Job `publish` có `environment: nuget-release` và `if` kiểm `dry_run`.
  - Bước ký thật có `if: false`.

## R1. Bổ sung sau phản biện vòng 1 (bắt buộc; ghi đè chỗ mâu thuẫn ở trên)
Nguồn thiết kế: tech-design §R1. Cột "Owner" là lane trong tasks-p6-p9.md.

| Nhóm | Test (tên chốt) | Owner |
|---|---|---|
| B1 | `Dlq_Requeue_EndpointWithoutRedelivery_Delivered`, `Dlq_Requeue_Returned_NotAcked_RemainsInDlq` (xoá queue endpoint trước khi requeue ⇒ return), `Dlq_Inspect_Returned_NackRequeue_CountUnchanged` | w2-rabbitmq |
| B2 | `Respond_ThenCommitFails_NoResponseSent` (InMemory + SQL inbox, `BeforeCommit` ném), `Respond_AttemptFailsThenRetrySucceeds_ExactlyOneResponseSent`, `Respond_ReplyQueueGone_RequestAcked_FailureCounted`, `Respond_SendFails_WarningLogged_NotDeadLettered`, `Respond_ValidationError_ThrownToConsumer` | w3-runtime-adv (InMemory/SQL), w3-runtime-adv RabbitMQ IT file `RequestReplyTests.cs` |
| B3 | `RequestReply_AfterCloseAllConnections_Works(autoRecovery: true)`, `RequestReply_AutoRecoveryFalse_ConnectionLost_FailsFast_TransportUnavailable(autoRecovery: false)`, `ReplyConsumerDetached_HealthDegraded` (hook `BeforeReplyEndpointRedeclare` chặn) — Category=Disruptive | w3-runtime-adv |
| B4 | `SyncBehavior_SetsAsyncLocal_NotVisibleToCaller`, `Activity_Current_RestoredAfterSend`, `Publish_HandlerSetsAsyncLocal_NotVisibleToCaller` | w1-mediator |
| B5 | `RetryBudget_StaticExceeded_ConfigError`, `RetryBudget_CustomPolicy_StopsAtBudget_ViaFakeTime`, `InboxWithRetryingStrategy_MaxAttemptsGt1_Warns3005` (SQL, `EnableRetryOnFailure`), `Stop_DuringScheduleRedelivery_Abandons_NotDeadLettered` (NIT1), `Retry_Attempt2_DeserializesFreshInstance` (NIT2) | w1-runtime, w2-persistence |
| B6 | `DeadLetter_CopyTooLarge_ReducedCopy_BodyDroppedHeader_OffsetStored` (topic DLQ `max.message.bytes` nhỏ hơn message), `DeadLetter_ReducedCopyUnauthorized_PartitionBlocked_HealthUnhealthy` (fake port trả `TopicAuthorizationFailed` — unit), `DeadLetter_TransientProduceError_BackoffThenFullCopy` (fake), `ClassifyDeadLetterProduce_Table` (theory toàn bảng R1.5) | w3-kafka |
| B7 | `Metrics_TagValues_Bounded_UnderForgedTypes` (200 envelope với `MessageType` ngẫu nhiên ⇒ mọi giá trị tag ∈ topology ∪ registry ∪ {`_unknown`,`_other`,`_OTHER`,`aster.reply`} ∪ enum hằng), `Metrics_TagValues_RequestReply_UsesAsterReply`, `Metrics_ErrorType_UserDynamicException_Other`, `Spans_TraceStateOver512_NotPropagated`, `Baggage_NotReadNotWritten` | w1-runtime (core), w3-runtime-adv (request/reply) |
| B8 | `Saga_SameCorrelationDifferentTenant_Rejected` (InMemory + SQL), `Saga_NullTenantBothSides_Accepted`, `Saga_TenantNotLogged` | w3-runtime-adv, w3-saga-store |
| B9 | `Differential_PrimitiveMatrix_AllowedSetAndValuesEqual` (sinh tự động: {bool,char,sbyte,byte,short,ushort,int,uint,long,ulong,float,double,decimal,nint,nuint,string, enum A, enum B} × cùng tập, mỗi cặp ×{T,T?}×{T,T?}; với mỗi cặp: runtime `BuildMapper` lỗi ⇔ generator có ASTER2002; khi hợp lệ so giá trị trên {min,max,0,1,−1 (nếu có),null}), `EnumAlias_FirstDeclaredWins_BothPaths`, `NameMatch_NonAscii_ExactOnly_BothPaths` (İ/ı/i/I, ß, ﬁ), `NameMatch_AsciiCaseInsensitive_BothPaths` | w1-mapping |
| NIT5/11/12 | `Dlq_Inspect_AssignWatermark_NoGroupCreated`, `AdminGroup_UsesPrefix`, `StoreOffset_IgnoredAfterRevoke_Epoch` (unit fake), `Send_TopicCheck_NegativeCacheOneSecond_ViaFakeTime` (unit), `PrefixNull_Warns2412` | w3-kafka |
| NIT6 | `OutboxStatistics_QueryPlan_NoScan` (SQL, `SET STATISTICS XML ON`, backlog 50k) | w2-persistence |
| NIT7 | `RetentionWarning_IncludesReplayHorizon` | w2-persistence |
| NIT8 | `ReplyHeaders_MovedToTransportMessage_NotInEnvelopeHeaders` (InMemory, RabbitMQ) | w2-inmemory, w2-rabbitmq |
| NIT10 | `ClientProperties_ForbiddenKey_ConfigError` theory cập nhật đủ danh sách R1.5 | w3-kafka |
| NIT13 | `SagaEndpoint_DefaultMaxAttempts5`, `SagaEfWithoutInbox_Warns3404`, `Saga_UpdatedAtUtc_SetOnInsertAndUpdate` | w3-runtime-adv, w3-saga-store |
| NIT14 | `RequestOptions_TimeoutOutOfRange_Throws` | w3-runtime-adv |
| NIT15 | `GeneratedMap_StaleFingerprint_ConfigError` (fixture: sửa kiểu sau khi sinh — mô phỏng bằng fingerprint giả), `GeneratedMap_MaxDepth_IMapperUsesConfiguration_DirectUsesAttribute` | w1-mapping |
| NIT16 | `IncrementalModels_ContainNoSymbolsOrCompilation` (reflection trên mọi type model, đệ quy field) — cả hai generator | w1-mediator, w1-mapping |
| NIT17/18 | `Workflow_Release_VersionOnlyViaEnv_SemVerValidated`, `Workflow_NoSecretsInherit`, `Workflow_SinglePackJob_PublishVerifiesSha256AndSbom`, `PublicApi_UnshippedEmpty_OnlyWhenReleaseBuild`, `Sbom_OnlySrcPackages` (script check) | w4-release (đề xuất), Coordinator (áp test) |
| Q1.1 | `DocLint_NoExactlyOnceClaims`, `DocPresence_RequiredDocsExist` | Coordinator W0 (khung, ban đầu chỉ quét file hiện có) + w4-docs |
| Q1.3 | `Privacy_Sentinel_NotIn_ExceptionToString_LogScopes_ActivityNameTagsEvents` (runtime), `Privacy_Sentinel_NotIn_OutboxLastError_ViaAdmin` (SQL), `Privacy_Sentinel_NotIn_DeadLetterInfo` (InMemory/RabbitMQ/Kafka) | w1-runtime, w2-persistence, w2-rabbitmq, w3-kafka |
| Q1.6 | `KafkaLogFilter_DropsSecretBearingLines` (unit, `LogMessage` tổng hợp chứa `sasl.password=…`), `KafkaErrorMapper_ToException_NoReasonText` (unit), `SaslPlaintextClient_PlaintextBroker_FailsWithoutLeakingPassword` (IT, broker PLAINTEXT; nếu librdkafka không phát lỗi xác định ⇒ ghi Not run) | w3-kafka |
| Q2.1 | `Retry_DelayHonoured_ViaFakeTime` viết lại: chờ `OnRetryDelayArmed` ⇒ assert chưa có attempt 2 ⇒ `Advance(delay − 1ms)` ⇒ vẫn chưa ⇒ `Advance(1ms)` ⇒ attempt 2; `Redelivery_InMemory_TimerArmedThenAdvance`; `Timeout_vs_Response_Race(responseFirst: true/false)` qua `BeforeCompletePending` | w1-runtime, w2-inmemory, w3-runtime-adv |
| Q2.3 | Unit `PartitionWorker_StateMachine_*` (fake ports + FakeTime: idle→processing→paused→blocked, epoch), IT `Rebalance_TwoPartitionsInFlight_RevokeWaits_NoUnfinishedOffsetCommitted` (2 partition, mỗi partition 1 message giữ bằng TCS, transport thứ hai cùng group join ⇒ fail nếu không quan sát `OnRebalance(revoked)` trong 60s), `CrashBeforeCommit_SecondTransportSameGroup_Redelivered` (`SkipFinalCommit=true`), `Provision_WaitsForPartitionLeaders` | w3-kafka |
| Q2.4 | `NotBefore_SetsNextAttemptAtUtc_FromTimeProvider` (unit EF in-memory model, không SQL), SQL `NotBefore_PlusOneDay_NotClaimable_ThenBackdated_Claimable` (UPDATE `NextAttemptAtUtc = SYSUTCDATETIME()`), smoke duy nhất có chờ thật `NotBefore_Smoke_TwoSeconds` (Category=Slow); `CancelScheduled_vs_Claim_ExplicitInterleaving` (tx A giữ UPDLOCK trên delivery qua `UPDATE … SET Status=1` chưa commit; cancel trên connection B với `LOCK_TIMEOUT` ⇒ chờ ⇒ A commit ⇒ cancel trả false; và thứ tự ngược ⇒ claim không thấy hàng), `CancelScheduled_Stress50_Barrier_ExactlyOneOutcome`, `CancelAndCleanup_MultiReplica_DeadlockRetried_NoUnhandled` (3 replica × 200 vòng), `ExecuteWithDeadlockRetry_ExhaustsAfter3_MessagingException` (fake 1205); `Cleanup_StatusAgeMatrix_ExactRemainingSet` (seed SQL trực tiếp: Status {0,1,2,3} × age {cutoff−1ms, cutoff, cutoff+1ms} × message có 1 và 3 delivery trộn trạng thái + inbox + saga completed/không) | w2-persistence (Q2.4 trừ saga rows ⇒ w3-saga-store mở rộng) |
| Q2.5 | `Saga_ConcurrentUpdate_BarrierAfterLoad_ExactlyOneConflict_BothApplied` (hook `AfterLoad(1)` barrier 2 bên, `OnConcurrencyConflict` đếm = 1), `Saga_SecondStartWithoutInStates_EventNotAllowed_DeadLettered` | w3-runtime-adv (InMemory), w3-saga-store (SQL) |
| Q3 | `ModuleName_StableSha256_ByteIdenticalAcrossRuns`, `Snapshots_NormalizeGeneratedCodeVersion`, `Snapshots_CompileZeroDiagnostics(LangVersion 10/12/latest)`, `Incremental_UnrelatedEdit_CachedOrUnchanged`, `Incremental_RelevantEdit_Modified` (theo tracking name), `Parity_NotificationOrder_RuntimeFullNameSort` (fixture generic đóng, nested, global namespace, `Ahandler`/`AHandler`), `PackageSmoke_Floor_Sdk9_0_300_And_Ceiling_Sdk11` (`eng/scripts/package-smoke.ps1`: pack ⇒ feed thư mục ⇒ project consumer `TreatWarningsAsErrors` build + run, SDK chọn bằng `global.json` tạm), counter theo instance hoặc `[Collection("Counters")]` tuần tự | w1-mediator, w1-mapping; package-smoke script ⇒ w4-release |
| Q4 | `MediatorAllocationBudgetTests.TwoBehaviors_DeltaWithinBudget` (≤202 B/op, x64 net10, tuần tự), `Comparison_GlobalSetup_ParityAndFairnessAsserted`, spike `Comparison_DryJob_RestoresUnderAudit` (W0) | w1-mediator, w4-bench, Coordinator W0 |
| Q5 | CI/script kiểm: integration chạy tuần tự theo project/TFM, Disruptive tách job, teardown xoá topic (`KafkaFixture_Teardown_DeletesTopics`) | Coordinator, w3-kafka |
| Q6 | `FrozenPhase35Tests_Unchanged` (Architecture: SHA-256 của các file test Pha 3–5 so `eng/frozen-tests.sha256`; chỉ cho thêm file mới; cập nhật checksum cần Decision Log) | Coordinator W0 |
| QA-P2 | `Kafka_Spans_HaveSystemConsumerGroupPartitionTags`, `Sample_SqlPath_ReplayCommands` (SQL + InMemory transport) | w3-kafka, w3-saga-store |

## 7. Báo cáo QA (7 mức)
Báo riêng cho từng mức: Compile, UnitTests, ArchitectureTests, SQL/Migration (Testcontainers), Broker (RabbitMQ, Kafka), HTTP/Hub (N/A, thư viện), Manual (SBOM/docfx/actionlint). Mỗi mức ghi rõ pass/fail/skip/Not run cho từng TFM.
