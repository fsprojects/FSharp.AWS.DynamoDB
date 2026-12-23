### 1.0.0-alpha
* **Breaking** All async methods now return `Task` instead of `Async`, `CancellationToken` params have been added to support cancellation [#65](https://github.com/fsprojects/FSharp.AWS.DynamoDB/issues/65)
* **Breaking** `QueryAsync`, `ScanAsync`, `QueryProjectedAsync` and `ScanProjectedAsync` now return an `IAsyncEnumerable` [#14](https://github.com/fsprojects/FSharp.AWS.DynamoDB/issues/14)
* **Breaking** Paginated queries and scans take and return an opaque string `ContinuationToken` instead of `exclusiveStartKey`/`LastEvaluatedKey`; `IndexKey` has been removed.
* **Breaking** Removed obsolete table creation/initialization methods (`TableContext.Create`, `TableContext.CreateAsync`, `UpdateProvisionedThroughput`, `UpdateProvisionedThroughputAsync` and `VerifyTableAsync`)
* **Breaking** Removed `metricsCollector`/`WithMetricsCollector` - consumed capacity is now published via the `FSharp.AWS.DynamoDB` OpenTelemetry meter
* **Breaking** Removed `AWSCredentials.FromEnvironmentVariables` and `AWSCredentials.FromCredentialsStore` extensions - use the [SDK credentials](https://docs.aws.amazon.com/sdk-for-net/v4/developer-guide/creds-assign.html) options instead
* Fixed expressions on map keys or nested fields containing special characters (eg `.` or `:`) or DynamoDB reserved words [#63](https://github.com/fsprojects/FSharp.AWS.DynamoDB/issues/63)
* Added support for `defaultArg` within update arithmetic and list appends, eg `{ r with Count = Some(defaultArg r.Count 0L + 1L) }` becomes `SET #Count = if_not_exists(#Count, :0) + :1` [#56](https://github.com/fsprojects/FSharp.AWS.DynamoDB/pull/56)
* **Breaking** Arithmetic and list appends in update expressions now treat a missing non-optional attribute as its default value (eg `r.Count + 1L` on a missing `Count` gives `1L`); mark the property `[<NoDefaultValue>]` to keep DynamoDB's strict behaviour
* Added `TimeToLive` attribute for declaring a table's Time To Live property; `DateTimeOffset` values are stored as epoch seconds, and tables are configured by `VerifyOrCreateTableAsync` [#35](https://github.com/fsprojects/FSharp.AWS.DynamoDB/issues/35)
* As part of the above, `DateTimeOffset` properties now also read values stored as epoch seconds

### 0.13.2-beta
* Bump AWS DynamoDbv2 version to avoid [this data corruption bug](https://github.com/aws/aws-sdk-net/issues/4502) (thanks @njlr) [#89](https://github.com/fsprojects/FSharp.AWS.DynamoDB/pull/89)
* Fixed a bug where some projected queries fetch the full item (thanks @jfjonsson) [#90](https://github.com/fsprojects/FSharp.AWS.DynamoDB/issues/90)

### 0.13.1-beta
* Fixed what looks like a decade-old encoding bug with Number Sets (thanks @njlr) [#87](https://github.com/fsprojects/FSharp.AWS.DynamoDB/pull/87)
* Added some additional null checks for AWSSDKv4 (thanks again @njlr) [#88](https://github.com/fsprojects/FSharp.AWS.DynamoDB/pull/88)

### 0.13.0-beta
* Updated `AWSSDK.DynamoDBv2` dependency to `4.0.10.4` [#86](https://github.com/fsprojects/FSharp.AWS.DynamoDB/pull/86).
* (breaking) NOTE [the underlying dependency change may trigger breaking changes to your application](https://docs.aws.amazon.com/sdk-for-net/v4/developer-guide/net-dg-v4.html) that can impact your application either as compile-time errors (if your system has low-level calls not using this library), or runtime exceptions (if you have external logic that falls foul of the V4 SDK changed `List`/`Dictionary` behavior)

### 0.12.3-beta
* Removed erroneous `Dotnet.Reproduciblebuilds` dependency [#75](https://github.com/fsprojects/FSharp.AWS.DynamoDB/pull/75)

### 0.12.2-beta
* (breaking) Revised multi-table transaction API (thanks @bartelink)

### 0.12.1-beta
* Added support for `defaultArg` in update expressions on the same attribute, allowing SET if_not_exists semantics (eg { record with OptionalValue = Some (defaultArg record.OptionalValue "Default") })
* Allow empty strings in non-key attributes (thanks @purkhusid)
* Support multi-table transactions (thanks @purkhusid)

### 0.12.0-beta
* Added support for `Array.contains` and `List.contains` to compare an attribute against multiple values (thanks @faldor20)
* Added `AllowMultiple = true` for `GlobalSecondaryIndex*` Attributes to allow indices to share an attribute
* Modified index selection priority to better handle string `BeginsWith` queries on inverse GSIs (thanks @matti-avilabs)
* Added `ReturnValuesOnConditionCheckFailure.ALL_OLD` to include the item values in the `ConditionCheckFailedException` (thanks for the suggestion @bartelink)
* (breaking) Removed [obsolete](https://learn.microsoft.com/en-us/dotnet/core/compatibility/serialization/5.0/binaryformatter-serialization-obsolete) `BinaryFormatterAttribute`

### 0.11.2-beta
* Added optional `?consistentRead` parameter to Get requests (thanks @matti-avilabs)
* Fixed `TransactWriteItems`: updated validation to reflect [increased limit of 100 items in service](https://aws.amazon.com/about-aws/whats-new/2022/09/amazon-dynamodb-supports-100-actions-per-transaction/)

### 0.11.1-beta
* Updated internal `TypeShape` dependency to 10.0.0
* Updated internal `AwaitTaskCorrect` implementation to align with [canonical version](http://www.fssnip.net/7Rc/title/AsyncAwaitTaskCorrect) [#49](https://github.com/fsprojects/FSharp.AWS.DynamoDB/pull/49) 
* Added SourceLink info (using `DotNet.ReproducibleBuilds`)
* Fixed `TableContext.UpdateTableIfRequiredAsync`: Guard against `NullReferenceException` when `StreamSpecification` is `null`
* (breaking) Changed `TableContext.UpdateTableIfRequiredAsync`/`VerifyOrCreateTableAsync` to yield `TableDescription` (in order to surface ARNs)

### 0.11.0-beta
* Added `Precondition.CheckFailed`
* Added `TableContext.TransactWriteItems`, `TransactWrite` DU, `TransactWriteItemsRequest.TransactionCanceledConditionalCheckFailed`

### 0.10.1-beta
* Fixed accidentally removed/renamed legacy factory methods (`TableContext.Create`/`TableContext.CreateAsync`) 

### 0.10.0-beta
* Added `TableContext` constructor (replaces `TableContext.Create(verifyTable = false)`)
* Added `TableContext.VerifyOrCreateTableAsync` (replaces `TableContext.VerifyTableAsync(createIfNotExists = true)`)
* Added `TableContext.UpdateTableIfRequiredAsync` (conditional `UpdateTableAsync` to establish specified `throughput` or `streaming` only if required. Replaces `UpdateProvisionedThroughputAsync`)
* Added `TableContext.Scripting.Initialize` (two overloads, replacing `TableContext.Create()` and `TableContext.Create(createIfNotExists = true)`)
* Added `Throughput.OnDemand` mode (sets `BillingMode` to `PAY_PER_REQUEST`, to go with the existing support for configuring `PROVISIONED` and a `ProvisionedThroughput`)
* Added ability to configure DynamoDB streaming (via a `Streaming` DU) to `VerifyOrCreateTableAsync` and `UpdateTableIfRequiredAsync` 
* Obsoleted `TableContext.Create` (replace with `TableContext.Scripting.Initialize`, `TableContext.VerifyOrCreateTableAsync`, `TableContext.VerifyTableAsync`)
* Obsoleted `TableContext.UpdateProvisionedThroughputAsync` (replace with `TableContext.UpdateTableIfRequiredAsync`)
* (breaking) Obsoleted `TableContext.VerifyTableAsync` optional argument to create a Table (replace with `VerifyOrCreateTableAsync`)
* (breaking) Changed `TableKeySchemata.CreateCreateTableRequest` to `ApplyToCreateTableRequest` (with minor signature change)
* (breaking; reverted in `0.10.1`) Removed `TableContext.CreateAsync` (replace with `TableContext.VerifyTableAsync` or `VerifyOrCreateTableAsync`)

### 0.9.4-beta
* Moved Sync-over-Async versions of `TableContext` operations into `namespace FSharp.AWS.DynamoDB.Scripting`
* Added `WithMetricsCollector()` copy method to allow separating metrics by context (e.g. by request)
* Ensured metrics are reported even for failed requests
* Added `TryGetItemAsync` (same as `GetItemAsync`, but returns `None`, instead of throwing, if an item is not present)
* Switched test framework to Xunit, assertions to Unquote, runner to `dotnet test` 

### 0.9.3-beta
* Added `RequestMetrics` record type
* Added an optional `metricsCollector` parameter to `TableContext.Create` to receive operation metrics

### 0.9.2-beta
* Pinned FSharp.Core to 4.7.2, properly this time I hope

### 0.9.1-beta
* Pinned FSharp.Core to 4.7.2

### 0.9.0-beta
* Added `ScanPaginated*` and `QueryPaginated*` methods to `TableContext` to support paginating queries (implements #27)
* Added `IndexKey` type to support additional key fields in LastEvaluatedKey for queries (ie on LSI & GSI indices)
* **Breaking** renamed one of the method parameters from `filterExpr` to `filterCondition` for consistency

### 0.8.2-beta
* Replace attribute name validation with something that sticks closer to the [AWS naming rules](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/HowItWorks.NamingRulesDataTypes.html) - fixes #29
* Update project to net50 & bumped dependencies

### 0.8.1-beta
* Replace deprecated AWS ProfileManager usage
* Bumped test project netcoreapp version to 3.1
* Fixed 'Invalid UpdateExpression' exception for precomputed `Map.remove` operations (#20)

### 0.8.0-beta
* Move to netstandard2.0.

### 0.7.0-beta
* Add sparse GSI Support.

### 0.6.0-beta
* Preserve original offsets when persisting DateTimeOffset fields.

### 0.5.0-beta
* Move converter generation to TypeShape.
* Target latest unquote release.

### 0.4.1-beta
* Fix packaging issue.

### 0.4.0-beta
* Implement credential helper methods.

### 0.3.1-beta
* Minor bugfixes.

### 0.3.0-beta
* Implement secondary indices.

### 0.2.1-beta
* Projection expressions bugfixes and improvements.

### 0.2.0-beta
* Implement projection expressions.
* Minor API improvements.
* Minor bugfixes.

### 0.1.1-beta
* Expose ProvisionedThroughput type to local namespace.

### 0.1.0-beta
* Rename to FSharp.AWS.DynamoDB.
* Add update provision throughput methods.

### 0.0.25-alpha
* Improvements to Enumeration representations.
* Add checks for comparison compatibility in condition expressions.

### 0.0.24-alpha
* Bugfix.

### 0.0.23-alpha
* Add parametric support in attribute ids and key lookups.

### 0.0.22-alpha
* Add support for Array/List.isEmpty and Option.isSome/isNone in conditional expressions.

### 0.0.21-alpha
* Bugfix.

### 0.0.20-alpha
* Fix floating point parsing issue.

### 0.0.19-alpha
* Bugfixes.

### 0.0.18-alpha
* Fix API issue.

### 0.0.17-alpha
* Improve exception message in case where table item is not found.

### 0.0.16-alpha
* Tweak ConstanHashKey methods in RecordTemplate.

### 0.0.15-alpha
* Implement GetHashKeyCondition method.

### 0.0.14-alpha
* Implement update expression combiners.

### 0.0.13-alpha
* Implement update expression combiners.

### 0.0.12-alpha
* Make scan filter condition optional.

### 0.0.11-alpha
* Implement conditional combinators.

### 0.0.10-alpha
* Add support for condition expressions in delete operations.

### 0.0.9-alpha
* Add support for attribute existential primitives.

### 0.0.8-alpha
* Implement string representation attribute.

### 0.0.7-alpha
* Support list consing in update expressions.

### 0.0.6-alpha
* TableContext API refinements.

### 0.0.5-alpha
* Implement parametric expressions.

### 0.0.4-alpha
* Bugfix.

### 0.0.3-alpha
* Revisions in TableContext API.
* Support MemoryStream field types.
* Implement DefaultRangeKeyAttribute.

### 0.0.2-alpha
* Improve PropertySerializer API.

### 0.0.1-alpha
* Initial release.
