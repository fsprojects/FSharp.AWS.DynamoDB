# FSharp.AWS.DynamoDB

![](https://github.com/fsprojects/FSharp.AWS.DynamoDB/workflows/Build/badge.svg) [![NuGet Badge](https://img.shields.io/nuget/vpre/FSharp.AWS.DynamoDB)](https://www.nuget.org/packages/FSharp.AWS.DynamoDB)

`FSharp.AWS.DynamoDB` is an F# wrapper over the standard `AWSSDK.DynamoDBv2` library that
represents Table Items as F# records, enabling one to perform updates, queries and scans
using F# quotation expressions.

The API draws heavily on the corresponding [FSharp.Azure.Storage](https://github.com/fsprojects/FSharp.Azure.Storage)
wrapper for Azure table storage.

## Introduction

Table items can be represented using F# records:

```fsharp
open FSharp.AWS.DynamoDB

type WorkItemInfo =
    {
        [<HashKey>]
        ProcessId : int64
        [<RangeKey>]
        WorkItemId : int64

        Name : string
        UUID : Guid
        Dependencies : Set<string>
        Started : DateTimeOffset option
    }
```

We can now perform table operations on DynamoDB like so:

```fsharp
open Amazon.DynamoDBv2
open FSharp.AWS.DynamoDB.Scripting // Expose non-Async methods, e.g. PutItem/GetItem

let client : IAmazonDynamoDB = ``your DynamoDB client instance``
let table = TableContext.Initialize<WorkItemInfo>(client, tableName = "workItems", Throughput.OnDemand)

let workItem = { ProcessId = 0L; WorkItemId = 1L; Name = "Test"; UUID = guid(); Dependencies = set [ "mscorlib" ]; Started = None; SubProcesses = [ "one"; "two" ] }

let key : TableKey = table.PutItem(workItem)
let workItem' = table.GetItem(key)
```

Queries and scans can be performed using quoted predicates:

```fsharp
let qResults = table.Query(keyCondition = <@ fun r -> r.ProcessId = 0 @>, 
                           filterCondition = <@ fun r -> r.Name = "test" @>)
                            
let sResults = table.Scan <@ fun r -> r.Started.Value >= DateTimeOffset.Now - TimeSpan.FromMinutes 1.  @>
```

`QueryAsync` and `ScanAsync` (and their `Projected` variants) return an `IAsyncEnumerable`, requesting pages lazily as the results are enumerated.
Enumerating the same stream again re-runs the request. Use [FSharp.Control.TaskSeq](https://github.com/fsprojects/FSharp.Control.TaskSeq) to consume them:

```fsharp
open FSharp.Control

task {
    // Items are processed as each page arrives; for bounded results, collect them with TaskSeq.toArrayAsync
    for item in table.ScanAsync(<@ fun r -> Option.isSome r.Started @>) do
        printfn "%s" item.Name
}
```

Values can be updated using quoted update expressions:

```fsharp
let updated = table.UpdateItem(<@ fun r -> { r with Started = Some DateTimeOffset.Now } @>, 
                               preCondition = <@ fun r -> r.DateTimeOffset = None @>)
```

Or they can be updated using [the `SET`, `ADD`, `REMOVE` and `DELETE` operations of the UpdateOp` DSL](./src/FSharp.AWS.DynamoDB/Types.fs#263),
which is closer to the underlying DynamoDB API:

```fsharp
let updated = table.UpdateItem <@ fun r -> SET r.Name "newName" &&& ADD r.Dependencies ["MBrace.Core.dll"] @>
```

Preconditions that are not upheld are signalled via an `Exception` by the underlying AWS SDK. These can be trapped using the supplied exception filter:

```fsharp
try let! updated = table.UpdateItemAsync(<@ fun r -> { r with Started = Some DateTimeOffset.Now } @>,
                                         preCondition = <@ fun r -> r.DateTimeOffset = None @>)
    return Some updated
with Precondition.CheckFailed ->
    return None 
```

## Supported Field Types

`FSharp.AWS.DynamoDB` supports the following field types:
* Numerical types, enumerations and strings.
* Array, Nullable, Guid, DateTimeOffset and TimeSpan.
* F# lists
* F# sets with elements of type number, string or `byte[]`.
* F# maps with key of type string.
* F# records and unions (recursive types not supported, nested ones are).

## Supported operators in Query Expressions

Query expressions support the following F# operators in their predicates:
* `Array.length`, `List.length`, `Set.count` and `Map.Count`.
* `String.StartsWith` and `String.Contains`.
* `Set.contains` and `Map.containsKey` **NOTE**: Only works for checking if a single value is contained in a set in the table.
    eg: Valid:```table.Query(<@ fun r -> r.Dependencies |> Set.contains "mscorlib" @>)```
  Invalid ```table.Query(<@ fun r -> set ["Test";"Other"] |> Set.contains r.Name @>)```
* `Array.contains`,`List.contains` 
* `Array.isEmpty` and `List.isEmpty`.
* `Option.isSome`, `Option.isNone`, `Option.Value` and `Option.get`.
* `fst` and `snd` for tuple records.

## Supported operators in Update Expressions

Update expressions support the following F# value constructors:
* `(+)` and `(-)` in numerical and set types.
* `Array.append` and `List.append` (or `@`).
* List consing (`::`).
* `defaultArg` on optional fields.
* `Set.add` and `Set.remove`.
* `Map.add` and `Map.remove`.
* `Option.Value` and `Option.get`.
* `fst` and `snd` for tuple records.

## Example: Representing an atomic counter as an Item in a DynamoDB Table 

```fsharp
type private CounterEntry = { [<HashKey>] Id : Guid ; Value : int64 }

type Counter private (table : TableContext<CounterEntry>, key : TableKey) =
    
    member _.Value = async {
        let! current = table.GetItemAsync(key)
        return current.Value
    }
    
    member _.Incr() = async { 
        let! updated = table.UpdateItemAsync(key, <@ fun e -> { e with Value = e.Value + 1L } @>)
        return updated.Value
    }

    static member Create(client : IAmazonDynamoDB, tableName : string) = async {
        let table = TableContext<CounterEntry>(client, tableName)
        let throughput = ProvisionedThroughput(readCapacityUnits = 10L, writeCapacityUnits = 10L)        
        let! _desc = table.VerifyOrCreateTableAsync(Throughput.Provisioned throughput)
        let initialEntry = { Id = Guid.NewGuid() ; Value = 0L }
        let! key = table.PutItemAsync(initialEntry)
        return Counter(table, key)
    }
```

_NOTE: It's advised to split single time initialization/verification of table creation from the application logic, see [`Script.fsx`](src/FSharp.AWS.DynamoDB/Script.fsx#99) for further details_.

## Projection Expressions

Projection expressions can be used to fetch a subset of table attributes, which can be useful when performing large queries:

```fsharp
table.QueryProjected(<@ fun r -> r.HashKey = "Foo" @>, <@ fun r -> r.HashKey, r.Values.Nested.[0] @>)
```

the resulting value is a tuple of the specified attributes. Tuples can be of any arity but must contain non-conflicting document paths.

## Secondary Indices

[Global Secondary Indices](http://docs.aws.amazon.com/amazondynamodb/latest/developerguide/GSI.html) can be defined using the `GlobalSecondaryHashKey` and `GlobalSecondaryRangeKey` attributes:
```fsharp
type Record =
    {
        [<HashKey>] HashKey : string
        ...
        [<GlobalSecondaryHashKey(indexName = "Index")>] GSIH : string
        [<GlobalSecondaryRangeKey(indexName = "Index")>] GSIR : string
    }
```

Queries can now be performed on the `GSIH` and `GSIR` fields as if they were regular `HashKey` and `RangeKey` Attributes.

_NOTE: Global secondary indices are created using the same provisioned throughput as for the primary keys_.

[Local Secondary Indices](http://docs.aws.amazon.com/amazondynamodb/latest/developerguide/LSI.html) can be defined using the `LocalSecondaryIndex` attribute:
```fsharp
type Record =
    {
        [<HashKey>] HashKey : string
        [<RangeKey>] RangeKey : Guid
        ...
        [<LocalSecondaryIndex>] LSI : double
    }
```

Queries can now be performed using `LSI` as a secondary `RangeKey`.

NB: Due to API restrictions, the secondary index support in `FSharp.AWS.DynamoDB` always [projects](https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_Projection.html) `ALL` table attributes.
_NOTE: A key impact of this is that it induces larger write and storage costs (each write hits two copies of everything) although it does minimize read latency due to extra 'fetch' operations - see [the LSI documentation](http://docs.aws.amazon.com/amazondynamodb/latest/developerguide/LSI.html) for details._

### Pagination

Pagination is supported on both scans & queries:
```fsharp
let firstPage = table.ScanPaginated(limit = 100)
printfn "First 100 results = %A" firstPage.Records
match firstPage.ContinuationToken with
| Some token ->
    let nextPage = table.ScanPaginated(limit = 100, continuationToken = token)
    printfn "Next 100 results = %A" nextPage.Records
| None -> ()
```
The token is not encrypted; key values it contains can be extracted by client code.

## Time To Live

Mark a property with `TimeToLive` to have DynamoDB delete items some time after it passes:
```fsharp
type Session =
    { [<HashKey>]
      Id: string
      [<TimeToLive>]
      Expires: DateTimeOffset option }
```
The property must be a top-level `DateTimeOffset`, `int64` (epoch seconds) or an option of either; `None` means the item never expires.
`DateTimeOffset` values are stored as epoch seconds, so they are read back truncated to the second and in UTC.
Values previously stored as strings are still read, so `TimeToLive` can be added to or removed from an existing property,
although items only expire once rewritten with the new representation.

`VerifyOrCreateTableAsync` enables Time To Live on the table if it is disabled, and `VerifyTableAsync` checks it is enabled on the right attribute.
These checks only run for records with a `TimeToLive` property, and need the `dynamodb:DescribeTimeToLive` and `dynamodb:UpdateTimeToLive` permissions.

DynamoDB deletes expired items in the background, typically within a few days, so reads may still return them - you can add a filter if needed.
Comparisons on a missing attribute are false, so include the `None` case if you need to return items that never expire:
```fsharp
let now = DateTimeOffset.UtcNow
table.ScanAsync(filterCondition = <@ fun s -> s.Expires = None || s.Expires > Some now @>)
```

## Notes on value representation

Due to restrictions of DynamoDB, it may sometimes be the case that objects are not persisted faithfully.
For example, consider the following record definition:

```fsharp
type Record = 
    {         
        [<HashKey>]
        HashKey : Guid

        Optional : int option option
        Lists : int list list
    }
    
let item = { HashKey = Guid.NewGuid() ; Optional = Some None ; Lists = [[1;2];[];[3;4]] }
let key = table.PutItem item
```

Subsequently recovering the given key will result in the following value:

```fsharp
> table.GetItem key
val it : Record = {HashKey = 8d4f0678-6def-4bc9-a0ff-577a53c1337c;
                   Optional = None;
                   Lists = [[1;2]; [3;4]];}
```

## Precomputing DynamoDB Expressions

It is possible to precompute a DynamoDB expression as follows:

```fsharp
let precomputedConditional = table.Template.PrecomputeConditionalExpr <@ fun w -> w.Name <> "test" && w.Dependencies.Contains "mscorlib" @>
```

This precomputed conditional can now be used in place of the original expression in the `FSharp.AWS.DynamoDB` API:

```fsharp
let results = table.Scan precomputedConditional
```

`FSharp.AWS.DynamoDB` also supports precomputation of parametric expressions:

```fsharp
let startedBefore = table.Template.PrecomputeConditionalExpr <@ fun time w -> w.StartTime.Value <= time @>
table.Scan(startedBefore (DateTimeOffset.Now - TimeSpan.FromDays 1.))
```

(See [`Script.fsx`](src/FSharp.AWS.DynamoDB/Script.fsx) for example timings showing the relative efficiency.)

## `Transaction`

`FSharp.AWS.DynamoDB` supports DynamoDB transactions via the `Transaction` class.

The supported individual operations are:
- `Check`: `ConditionCheck` - potentially veto the batch if the ([precompiled](#Precomputing-DynamoDB-Expressions)) `condition` is not fulfilled by the item identified by `key`
- `Put`: `PutItem`-equivalent operation that upserts a supplied `item` (with an `option`al `precondition`)
- `Update`: `UpdateItem`-equivalent operation that applies a specified `updater` expression to an item with a specified `key` (with an `option`al `precondition`)
- `Delete`: `DeleteItem`-equivalent operation that deletes the item with a specified `key` (with an `option`al `precondition`)

```fsharp
let compile = table.Template.PrecomputeConditionalExpr
let doesntExistCondition = compile <@ fun t -> NOT_EXISTS t.Value @>
let existsCondition = compile <@ fun t -> EXISTS t.Value @>
let key = TableKey.Combined(hashKey, rangeKey)

let transaction = table.CreateTransaction()

transaction.Check(table, key, doesntExistCondition)
transaction.Put(table, item2, None)
transaction.Put(table, item3, Some existsCondition)
transaction.Delete(table, table.Template.ExtractKey item5, None)

do! transaction.TransactWriteItems()
```

Failed preconditions (or `Check`s) are signalled as per the underlying API: via a `TransactionCanceledException`.
Use `Transaction.TransactionCanceledConditionalCheckFailed` to trap such conditions:

```fsharp
try do! transaction.TransactWriteItems()
        return Some result
with Transaction.TransactionCanceledConditionalCheckFailed -> return None 
```

See [`TransactWriteItems tests`](./tests/FSharp.AWS.DynamoDB.Tests/SimpleTableOperationTests.fs#156) for more details and examples.

It generally costs [double or more the Write Capacity Units charges compared to using precondition expressions](https://zaccharles.medium.com/calculating-a-dynamodb-items-size-and-consumed-capacity-d1728942eb7c)
on individual operations.

## Observability

Tracing is provided by the AWS SDK's own OpenTelemetry instrumentation (`OpenTelemetry.Instrumentation.AWS`). The SDK doesn’t provide consumed capacity metrics, so these are published by this library as a custom histogram `aws.dynamodb.consumed_capacity`.

The histogram is tagged with:

- `db.collection.name`: the table
- `db.operation.name`: the DynamoDB operation (eg `GetItem`)
- `aws.dynamodb.capacity_type`: `read` or `write`

Bucket boundaries default to powers of 2 from 0.5 to 1024 capacity units, which can be overridden with an OpenTelemetry view.

OpenTelemetry can be configured using:

```fsharp
services
    .AddOpenTelemetry()
    .WithMetrics(fun metrics ->
        metrics
            .AddMeter("FSharp.AWS.DynamoDB") // For the consumed_capacity histoigram
            .AddOtlpExporter(fun options -> options.Endpoint <- Uri "http://your-otlp-endpoint:4317")
        |> ignore)
    .WithTracing(fun tracing ->
        tracing
            .AddAWSInstrumentation() // Adds spans for each DynamoDB call
            .AddOtlpExporter(fun options -> options.Endpoint <- Uri "http://your-otlp-endpoint:4317")
        |> ignore)
|> ignore
```

## Read consistency

DynamoDB follows an [eventually consistent model](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/HowItWorks.ReadConsistency.html) by default.
As a consequence, data returned from a read operation might not reflect the changes of the most recently performed write operation if they are made in quick succession.
To circumvent this limitation and enforce strongly consistent reads, DynamoDB provides a `ConsistentRead` parameter for read operations.
You can enable this by supplying the `consistentRead` parameter on the respective `TableContext` methods, e.g. for `GetItem`:

```fsharp
async {
    let! key : TableKey = table.PutItemAsync(workItem)
    let! workItem = table.GetItemAsync(key, consistentRead = true)
}
```

**Note:** strongly consistent reads are more likely to fail, have higher latency, and use more read capacity than eventually consistent reads.

## Building & Running Tests

To build using the dotnet SDK:

`dotnet tool restore`
`dotnet build`

Tests are run using dynamodb-local on port 8000. Using the docker image is recommended:

`docker run -p 8000:8000 amazon/dynamodb-local`

then

`dotnet test -c Release`

## Maintainer(s)

- [@samritchie](https://github.com/samritchie)

The default maintainer account for projects under "fsprojects" is [@fsprojectsgit](https://github.com/fsprojectsgit) - F# Community Project Incubation Space (repo management)
