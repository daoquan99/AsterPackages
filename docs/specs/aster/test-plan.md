# ASTER: Test plan tối thiểu (tiêu chí chấp nhận của lane)

Đây là danh sách nhỏ nhất phải có. Builder được thêm test, không được bớt. Tên test chỉ là gợi ý, nhưng hành vi mỗi tên mô tả phải có test tương ứng. Quy tắc viết test async ở [tech-design §8.4](tech-design.md).

## Mediator (`tests/Unit/Aster.Mediator.Tests`)

### Thứ tự và đăng ký behavior
- `Send_WhenTwoBehaviors_FirstRegisteredIsOutermost`
- `Send_MixedOpenAndClosedBehaviors_FollowRegistrationCallOrder`
- `Send_OpenBehaviorWithUnsatisfiableConstraint_IsSkippedForThatRequest`
- `AddBehavior_SameTypeTwice_RunsOnce`
- `AddOpenBehavior_NonOpenGeneric_ThrowsArgumentException`
- `AddBehavior_TypeNotImplementingPipeline_ThrowsArgumentException`

### Đăng ký mediator
- `AddAsterMediator_TwoHandlersForSameRequest_ThrowsNamingBothHandlersAndRequest`
- `AddAsterMediator_CalledTwice_Throws`
- `AddAsterMediator_NullServicesOrConfigure_Throws`
- `AddAsterMediator_SingletonMediatorLifetime_ThrowsArgumentException`

### Scan handler
- `Scan_SameAssemblyTwice_RegistersHandlersOnce`
- `Scan_SkipsAbstractAndOpenGenericHandlers`

### Send: tham số và kết quả
- `Send_NullRequest_ThrowsArgumentNull`
- `Publish_NullNotification_ThrowsArgumentNull`
- `Send_NoHandler_ThrowsInvalidOperationWithRequestFullName`
- `Send_HandlerThrows_SameExceptionInstanceNotWrapped`
- `Send_ResponseTypeMismatch_ThrowsInvalidOperation`: request `IRequest<string>` gọi qua `Send<object>`
- `Send_NoResponseRequest_ReturnsUnit`
- `Unit_EqualsGetHashCodeToString`

### Send: cancellation và scope
- `Send_PreCancelledToken_ThrowsBeforeAnyBehaviorOrHandler`
- `Send_CancellationToken_FlowsToHandlerAndEveryBehavior`
- `Send_ScopedDependency_DifferentScopesGetDifferentInstances`

### Send: cache dispatch
- `Send_RepeatedCalls_WrapperBuiltOncePerRequestType`: đếm counter sau lần 1, gọi 1000 lần, counter không đổi.
- `Send_CalledConcurrently_BuildsWrapperExactlyOnce`

### Publish
- `Publish_Sequential_InvokesInDeterministicOrder`
- `Publish_Sequential_FirstFailureStopsRemainingHandlers`
- `Publish_Parallel_AggregatesAllFailures`
- `Publish_Parallel_AllHandlersInvokedEvenWhenOneThrowsSynchronously`
- `Publish_NoHandlers_Completes`
- `Publish_CancellationToken_FlowsToHandlers`
- `Mediator_ISenderIPublisherIMediator_ResolveSameInstanceWithinScope`

## Mapping (`tests/Unit/Aster.Mapping.Tests`)

### Cấu hình và build
- `BuildMapper_MultipleErrors_AllReportedInOneException`
- `BuildMapper_UnmappedDestinationMember_ErrorMessageMatchesFormat`
- `BuildMapper_CalledTwice_Throws`
- `CreateMap_Duplicate_ReportsConfigError`
- `ForMember_DuplicateMember_ReportsConfigError`
- `ForMember_NestedMemberExpression_ThrowsArgumentExceptionImmediately`
- `Ignore_RequiredCtorParameterOrRequiredMember_ReportsConfigError`

### Constructor
- `Ctor_NoParameterless_PicksLongestSatisfiableCtor`
- `Ctor_ParamsMatchCaseInsensitive`
- `Ctor_NoSatisfiableCtor_ReportsConfigError`
- `Ctor_AssignedProperty_NotAssignedTwice`

### Khớp tên theo convention
- `Convention_ExactMatchPreferred_CaseInsensitiveFallback`
- `Convention_TwoSourceMembersDifferOnlyByCase_ReportsAmbiguous`

### Chuyển đổi số
- `Numeric_LosslessAllowList_Allowed`: Theory phủ bảng ở §8.2.
- `Numeric_LossyOrNarrowing_ReportsConfigError`: gồm `int→float`, `long→double`, `double→decimal`, `decimal→double`, `long→int`, `int→byte`, `nint→long`.

### Nullable
- `Nullable_ToNonNullable_NullThrowsMappingException`
- `Nullable_ValueToNullable_Assigns`

### Enum
- `Enum_ByName_MissingNameInTarget_ReportsConfigError`
- `Enum_UndefinedValue_ThrowsMappingException_MessageWithoutValue`
- `Enum_Flags_ReportsConfigError`
- `Enum_ToString_UsesName`
- `StringToEnum_ExactNameOnly`: phải từ chối `"User,Admin"`, `" Admin"`, `"admin"`, `"2"`. Message không chứa input và không có inner exception.
- `Enum_ToNumeric_ReportsConfigError`
- `Number_ToString_ReportsConfigError`

### Collection
- `Collection_NullSource_NullDestination`
- `Collection_NullElement_ToReferenceType_Null`
- `Collection_NullElement_ToNonNullableValueType_ThrowsMappingException`
- `Collection_AllTargetShapes`: array, `List`, `IList`, `ICollection`, `IEnumerable`, `IReadOnlyList`, `IReadOnlyCollection`.
- `Collection_CreatesNewInstance_NotSameReference`
- `Collection_String_IsNotTreatedAsCollection`
- `Collection_SourceEnumeratedOnce`

### Nested và độ sâu
- `Nested_NullComplexMember_NullDestination`
- `Nested_NoMapOrConverter_ReportsConfigError`
- `Nested_RecursiveType_MapsFiniteTree`
- `Nested_CyclicGraph_ThrowsMappingException_NoStackOverflow`
- `MaxDepth_Exceeded_ThrowsMappingException`
- `MaxDepth_LessThanOne_Throws`

### Converter và cùng kiểu
- `Converter_PreferredOverSameTypeAssign_TopLevelAndMember`
- `Converter_FuncAndInterfaceOverloads`
- `SameType_NoMap_AssignsReference_NotDeepCopy`

### ReverseMap
- `ReverseMap_SimpleMembers_Works`
- `ReverseMap_ComplexMapFrom_ReportsAmbiguous`
- `ReverseMap_ValidatedIndependently`

### Runtime Map
- `Map_NullSource_AllOverloads_ThrowArgumentNull`
- `Map_NullDestination_ThrowsArgumentNull`
- `MapObject_UsesExactRuntimeType_NotPolymorphic`
- `Map_NoConfig_ThrowsMappingExceptionWithTypeNames`
- `Map_IntoExistingDestination_PreservesIgnoredMembers`
- `Map_IntoExistingDestination_CtorOnlyMember_Throws`

### Thread-safety và DI
- `Mapper_ConcurrentUse_ThreadSafe`
- `Mapper_NoRecompileAfterBuild`: counter compile không đổi sau 1000 lần map.
- `AddAsterMapping_RegistersSingleton_AndThrowsConfigErrorsEagerly`

## Messaging (`tests/Unit/Aster.Messaging.Tests`)

### Attribute và contract registry
- `AsterMessage_InvalidNames_Throw`: rỗng, có chữ hoa, `a..b`, `-a`, `a-`, dài 257. Dài 256 thì hợp lệ.
- `AsterMessage_VersionZeroOrNegative_Throws`
- `Registry_TwoTypesSameNameVersion_ReportsConfigError`
- `Registry_TryGetByName_UnknownVersion_False`
- `MessageContractId_ToString_IsNameSlashV`

### Envelope
- `Envelope_RoundTrip_PreservesAllMetadata`
- `Envelope_HeadersCopiedNotAliased`
- `Envelope_NullHeaderKeyOrValue_Throws`
- `Envelope_LimitsAndControlChars_ThrowOnPublish`
- `Envelope_CreatedAtUtc_FromTimeProvider`
- `Envelope_TraceParent_OnlyWhenW3C`: thuộc `[Collection("Activity")]`.
- `Envelope_MessageId_Is32CharHexN`
- `#if NET9_0_OR_GREATER`: `MessageId_IsVersion7`

### Validate cấu hình tĩnh
- Mỗi lỗi liệt kê ở §4.3 và §8.3 cần một test riêng.
- `Validation_MultipleErrors_AllInOneException`
- `AddAsterMessaging_Twice_Throws`
- `OneTransport_BecomesDefault`
- `TwoTransports_NoDefault_Throws`
- `TwoTransports_EndpointWithoutExplicitTransport_Throws`
- `TransportNames_DuplicateCaseInsensitive_Throws`

### Tên endpoint và topology
- `EndpointName_Conventions`: Theory gồm `OrderCreatedConsumer→order-created`, `HTTPRequestV2Consumer→http-request-v2`, `Consumer→consumer`.
- `ConfigureEndpoint_OverridesNameAndTransport`
- `Topology_IsInspectable`
- `Consumer_ImplementingTwoIConsumer_BindsBothContractIdsToOneEndpoint`

### Capability khi start
- `Start_DurableOnNonDurableTransport_ThrowsAndStopsTransportOnce`
- `Start_PrefetchOnNonPrefetchTransport_Throws`
- `Start_ConcurrencyAboveOneOnNonConcurrentTransport_Throws`
- `Start_ConcurrencyOne_OnNonConcurrentTransport_Allowed`
- `Start_BodyLimitAboveTransportMaxPayload_Throws`

### Publish và Send
- `Publish_BeforeStart_ThrowsInvalidOperation`
- `Publish_AfterStop_ThrowsInvalidOperation`
- `Publish_TypeWithoutAttribute_ThrowsArgumentException`
- `Publish_SameContractIdDifferentClrType_ThrowsArgumentException`
- `Publish_BodyOverLimit_ThrowsBeforeTransport`: body bằng đúng limit thì vẫn qua.
- `Send_Unroutable_ThrowsUnroutable`
- `Publish_NoSubscribers_Completes`
- `Publish_ConfirmedFalse_ThrowsMessagingException`
- `GetPublishEndpoint_UnknownTransport_ThrowsArgumentException`

### Consume: từ chối message không hợp lệ
- `Consume_ContentTypeMismatch_Rejected`
- `Consume_ContentTypeWithCharsetUtf8_Accepted`
- `Consume_UnknownContractId_Rejected`
- `Consume_ContractInRegistryButNotBoundToEndpoint_Rejected`
- `Consume_WireTypeNameNeverResolvesClrType`: `MessageType = "System.Diagnostics.Process"`.
- `Consume_OversizedBody_Rejected`
- `Consume_JsonNullBody_Rejected`
- `Consume_MalformedJson_Rejected_NoInnerException_NoPayloadInMessage`
- `Consume_EnvelopeLimitsViolated_Rejected`

### Consume: scope và ngữ cảnh
- `Consume_NewScopePerMessage_AndScopeDisposed`
- `Consume_ScopeDisposedAfterConsumerFailure`
- `Consume_ContextPublish_InheritsCorrelation_CausationIsMessageId`
- `Consume_ContextPublish_CallerCausationNotOverridden`
- `Consume_ContextPublish_DefaultTokenUsesConsumeToken`
- `Consume_ConsumerThrows_DeadLetteredConsumerFaulted_NoPayloadInLogs`

### Vòng đời
- `Stop_WaitsForInFlight_ThenStopsTransport`
- `Stop_CancelledToken_CancelsInFlightAndAbandons`
- `Stop_WhileConsumerRepublishesIntoFullQueue_Completes`: bài test chống deadlock.
- `Start_Twice_Throws`
- `Dispose_Twice_Safe`

## Transport contract suite (`tests/Contract/Aster.Messaging.Transport.ContractTests`)

Suite viết dưới dạng lớp abstract `TransportContractTests`. `InMemoryTransportContractTests` kế thừa lớp này.

### Gửi, nhận và định tuyến
- `PublishConsume_RoundTrip`
- `Headers_And_EnvelopeMetadata_Preserved`
- `Publish_FanOut_OnlyBoundEndpoints_EachGetsOwnBodyCopy`
- `Send_TargetsExactlyOneEndpoint`
- `Send_UnknownEndpoint_RoutedFalse`
- `Body_MutatedByCallerAfterEnqueue_DoesNotChangeQueuedMessage`

### Ack, dead-letter và cancellation
- `Ack_Success_NotRedelivered`: kiểm bằng sentinel.
- `HandlerThrows_DeadLetteredOnce_NoHotLoop`: kiểm bằng sentinel.
- `DeadLetter_ReasonAndExceptionType_NoExceptionMessage`
- `HandlerCancelledOnStop_Abandoned_NotDeadLettered`
- `DeliveryCount_IsOne`: với Pha 3, delivery trùng không áp dụng cho InMemory.

### Đồng thời, thứ tự và backpressure
- `ConcurrencyLimit_N_ReachesAndNeverExceedsN`
- `Ordering_Limit1_PreservesFifo`
- `Queue_Full_PublishWaits_ResumesAfterConsume`
- `Queue_Full_PublishWaits_CancellationUnblocks`

### Vòng đời và provision
- `Provision_Idempotent_SameSet_NoDuplicateBindings`
- `Provision_SameNameDifferentSet_Throws`
- `UseBeforeStart_Throws`
- `Start_Twice_Throws`
- `Stop_Idempotent`
- `Dispose_WhileInFlight_DoesNotHang`
- `PublishRacingStop_EitherDeliveredOrThrows_NeverSilentLoss`

### Dead-letter store và cấu hình
- `GetDeadLetters_Snapshot_CapacityBounded_UnknownEndpointEmpty`
- `QueueCapacity_SetAfterStart_Throws`
- `Capabilities_InMemory_MatchDocumentedValues`
