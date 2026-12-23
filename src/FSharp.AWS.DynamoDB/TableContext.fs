namespace FSharp.AWS.DynamoDB

open System.Collections.Generic
open System.Net
open System.Threading
open System.Threading.Tasks

open Microsoft.FSharp.Quotations

open Amazon.DynamoDBv2
open Amazon.DynamoDBv2.Model

open FSharp.AWS.DynamoDB.ExprCommon

/// Exception raised by DynamoDB in case where write preconditions are not satisfied
type ConditionalCheckFailedException = Amazon.DynamoDBv2.Model.ConditionalCheckFailedException

/// Exception raised by DynamoDB in case where resources are not found
type ResourceNotFoundException = Amazon.DynamoDBv2.Model.ResourceNotFoundException

/// Represents the provisioned throughput for a Table or Global Secondary Index
type ProvisionedThroughput = Amazon.DynamoDBv2.Model.ProvisionedThroughput

/// Represents the throughput configuration for a Table
[<RequireQualifiedAccess>]
[<NoComparison>]
type Throughput =
    | Provisioned of ProvisionedThroughput
    | OnDemand

module internal Throughput =
    let applyToCreateRequest (req: CreateTableRequest) =
        function
        | Throughput.Provisioned t ->
            req.BillingMode <- BillingMode.PROVISIONED
            req.ProvisionedThroughput <- t
            if req.GlobalSecondaryIndexes <> null then
                for gsi in req.GlobalSecondaryIndexes do
                    gsi.ProvisionedThroughput <- t
        | Throughput.OnDemand -> req.BillingMode <- BillingMode.PAY_PER_REQUEST
    let requiresUpdate (desc: TableDescription) =
        function
        | Throughput.Provisioned t ->
            let current = desc.ProvisionedThroughput
            match desc.BillingModeSummary with
            | null -> false // can happen if initial create did not explicitly specify a BillingMode when creating
            | bms -> bms.BillingMode <> BillingMode.PROVISIONED
            || t.ReadCapacityUnits <> current.ReadCapacityUnits
            || t.WriteCapacityUnits <> current.WriteCapacityUnits
        | Throughput.OnDemand ->
            match desc.BillingModeSummary with
            | null -> true // CreateTable without setting BillingMode is equivalent to it being BullingMode.PROVISIONED
            | bms -> bms.BillingMode <> BillingMode.PAY_PER_REQUEST
    let applyToUpdateRequest (req: UpdateTableRequest) =
        function
        | Throughput.Provisioned t ->
            req.BillingMode <- BillingMode.PROVISIONED
            req.ProvisionedThroughput <- t
        | Throughput.OnDemand -> req.BillingMode <- BillingMode.PAY_PER_REQUEST

/// Represents the streaming configuration for a Table
[<RequireQualifiedAccess; NoComparison>]
type Streaming =
    | Enabled of StreamViewType
    | Disabled

module internal Streaming =
    let private (|Spec|) =
        function
        | Streaming.Enabled svt -> StreamSpecification(StreamEnabled = true, StreamViewType = svt)
        | Streaming.Disabled -> StreamSpecification(StreamEnabled = false)
    let applyToCreateRequest (req: CreateTableRequest) (Spec spec) = req.StreamSpecification <- spec
    let private isStreamEnabled (x: StreamSpecification) = isTrue x.StreamEnabled
    let requiresUpdate (desc: TableDescription) =
        function
        | Streaming.Disabled ->
            match desc.StreamSpecification with
            | null -> false
            | s -> isStreamEnabled s
        | Streaming.Enabled svt ->
            match desc.StreamSpecification with
            | null -> true
            | s -> not (isStreamEnabled s) || s.StreamViewType <> svt
    let applyToUpdateRequest (req: UpdateTableRequest) (Spec spec) = req.StreamSpecification <- spec

module internal CreateTableRequest =

    let create (tableName, template: RecordTemplate<'TRecord>) throughput streaming customize =
        let req = CreateTableRequest(TableName = tableName)
        template.Info.Schemata.ApplyToCreateTableRequest req // NOTE needs to precede the throughput application as that walks the GSIs list
        throughput |> Option.iter (Throughput.applyToCreateRequest req) // NOTE needs to succeed Schemata.ApplyToCreateTableRequest
        streaming |> Option.iter (Streaming.applyToCreateRequest req)
        customize |> Option.iter (fun c -> c req)
        req

    let execute (client: IAmazonDynamoDB) (request: CreateTableRequest) (ct: CancellationToken) : Task<CreateTableResponse> = task {
        return! client.CreateTableAsync(request, ct)
    }

module internal UpdateTableRequest =

    let create tableName = UpdateTableRequest(TableName = tableName)

    let apply throughput streaming request =
        throughput |> Option.iter (Throughput.applyToUpdateRequest request)
        streaming |> Option.iter (Streaming.applyToUpdateRequest request)

    // Yields a request only if throughput, streaming or customize determine the update is warranted
    let createIfRequired tableName tableDescription throughput streaming customize : UpdateTableRequest option =
        let request = create tableName
        let tc = throughput |> Option.filter (Throughput.requiresUpdate tableDescription)
        let sc = streaming |> Option.filter (Streaming.requiresUpdate tableDescription)
        match tc, sc, customize with
        | None, None, None -> None
        | Some _ as tc, sc, None
        | tc, (Some _ as sc), None ->
            apply tc sc request
            Some request
        | tc, sc, Some customize ->
            apply tc sc request
            if customize request then Some request else None

    let execute (client: IAmazonDynamoDB) (request: UpdateTableRequest) (ct: CancellationToken) : Task<TableDescription> = task {
        let! response = client.UpdateTableAsync(request, ct)
        return response.TableDescription
    }

module internal Provisioning =

    let tryDescribe (client: IAmazonDynamoDB, tableName: string, ct: CancellationToken) : Task<TableDescription option> = task {
        let! td = client.DescribeTableAsync(tableName, ct)
        return
            match td.Table with
            | t when t.TableStatus = TableStatus.ACTIVE -> Some t
            | _ -> None
    }

    let private waitForActive (client: IAmazonDynamoDB, tableName: string, ct: CancellationToken) : Task<TableDescription> =
        let rec wait () = task {
            match! tryDescribe (client, tableName, ct) with
            | Some t -> return t
            | None ->
                do! Task.Delay(1000)
                // wait indefinitely if table is in transition state
                return! wait ()
        }
        wait ()

    let (|Conflict|_|) (e: exn) =
        match e with
        | :? AmazonDynamoDBException as e when e.StatusCode = HttpStatusCode.Conflict -> Some()
        | :? ResourceInUseException -> Some()
        | _ -> None

    let private checkOrCreate
        (client, tableName)
        validateDescription
        maybeMakeCreateTableRequest
        (ct: CancellationToken)
        : Task<TableDescription> =
        let rec aux retries = task {
            try
                let! desc = waitForActive (client, tableName, ct)
                validateDescription desc
                return desc
            with
            | :? ResourceNotFoundException when Option.isSome maybeMakeCreateTableRequest ->
                let req = maybeMakeCreateTableRequest.Value()
                try
                    do! CreateTableRequest.execute client req ct |> Task.Ignore
                    return! aux retries
                with Conflict when retries > 0 ->
                    do! Task.Delay 2000
                    return! aux (retries - 1)

            | Conflict when retries > 0 ->
                do! Task.Delay 2000
                return! aux (retries - 1)
        }
        aux 9 // up to 9 retries, i.e. 10 attempts before we let exception propagate

    let private validateDescription (tableName, template: RecordTemplate<'TRecord>) desc =
        let existingSchema = TableKeySchemata.OfTableDescription desc
        if existingSchema <> template.Info.Schemata then
            sprintf
                "table '%s' exists with key schema %A, which is incompatible with record '%O'."
                tableName
                existingSchema
                typeof<'TRecord>
            |> invalidOp

    let private run (client, tableName, template) maybeMakeCreateRequest (ct: CancellationToken) : Task<TableDescription> =
        let validate = validateDescription (tableName, template)
        checkOrCreate (client, tableName) validate maybeMakeCreateRequest ct

    // TTL is configured separately from the table, and only checked when the record declares it so no extra IAM permissions are otherwise needed
    let private ensureTimeToLive (client: IAmazonDynamoDB, tableName, template: RecordTemplate<'TRecord>) enableIfDisabled (ct: CancellationToken) = task {
        match template.TimeToLiveAttributeName with
        | None -> ()
        | Some attributeName ->
            let! response = client.DescribeTimeToLiveAsync(DescribeTimeToLiveRequest(TableName = tableName), ct)
            let desc = response.TimeToLiveDescription
            let status = desc.TimeToLiveStatus
            let isConfigured =
                desc.AttributeName = attributeName && (status = TimeToLiveStatus.ENABLED || status = TimeToLiveStatus.ENABLING)
            if isConfigured then
                ()
            elif enableIfDisabled && status = TimeToLiveStatus.DISABLED then
                let spec = TimeToLiveSpecification(AttributeName = attributeName, Enabled = true)
                let! _ = client.UpdateTimeToLiveAsync(UpdateTimeToLiveRequest(TableName = tableName, TimeToLiveSpecification = spec), ct)
                ()
            else
                sprintf
                    "table '%s' has Time To Live %O on attribute '%s', but record '%O' expects it enabled on '%s'."
                    tableName
                    status
                    desc.AttributeName
                    typeof<'TRecord>
                    attributeName
                |> invalidOp
    }

    let verifyOrCreate (client, tableName, template) throughput streaming customize (ct: CancellationToken) : Task<TableDescription> = task {
        let generateCreateRequest () = CreateTableRequest.create (tableName, template) throughput streaming customize
        let! desc = run (client, tableName, template) (Some generateCreateRequest) ct
        do! ensureTimeToLive (client, tableName, template) true ct
        return desc
    }

    let validateOnly (client, tableName, template) (ct: CancellationToken) : Task<unit> = task {
        let! _ = run (client, tableName, template) None ct
        do! ensureTimeToLive (client, tableName, template) false ct
    }

/// Scan/query limit type (internal only)
type private LimitType =
    | All
    | Default
    | Count of int

    member x.GetCount() =
        match x with
        | Count l -> Some l
        | _ -> None
    member x.IsDownloadIncomplete(count: int) =
        match x with
        | Count l -> count < l
        | All -> true
        | Default -> false
    static member DefaultOrCount(l: int option) = l |> Option.map Count |> Option.defaultValue Default

/// Opaque encoding of DynamoDB's LastEvaluatedKey
module internal ContinuationToken =
    open System
    open System.IO

    // Token encoding version, bump if the encoding changes
    [<Literal>]
    let private Version = "1."

    /// Key attributes can only be strings, numbers or binary
    type KeyAttribute =
        | S of string
        | N of string
        | B of byte[]

    type DecodeError =
        | Malformed
        | UnsupportedVersion
        | WrongKeySchema

    let private ofAttributeValue name (av: AttributeValue) =
        if av.IsSSet then S av.S
        elif av.IsNSet then N av.N
        elif av.IsBSet then B(av.B.ToArray())
        else invalidOp $"Unsupported type for key attribute '{name}'."

    let private toAttributeValue =
        function
        | S s -> AttributeValue(S = s)
        | N n -> AttributeValue(N = n)
        | B b -> AttributeValue(B = new MemoryStream(b))

    let write (attrs: (string * KeyAttribute) list) : byte[] =
        use ms = new MemoryStream()
        use w = new BinaryWriter(ms)
        w.Write attrs.Length
        for name, attr in attrs do
            w.Write name
            match attr with
            | S s ->
                w.Write 'S'B
                w.Write s
            | N n ->
                w.Write 'N'B
                w.Write n
            | B b ->
                w.Write 'B'B
                w.Write b.Length
                w.Write b
        w.Flush()
        ms.ToArray()

    let read (bytes: byte[]) : (string * KeyAttribute) list option =
        use r = new BinaryReader(new MemoryStream(bytes))
        let remaining () = r.BaseStream.Length - r.BaseStream.Position
        let readAttribute () =
            match r.ReadByte() with
            | 'S'B -> Some(S(r.ReadString()))
            | 'N'B -> Some(N(r.ReadString()))
            | 'B'B ->
                // ReadBytes allocates the requested length up front, so bound it by what's actually there
                let length = r.ReadInt32()
                if length >= 0 && int64 length <= remaining () then Some(B(r.ReadBytes length)) else None
            | _ -> None
        let rec loop count acc =
            if count = 0 then
                Some(List.rev acc)
            else
                let name = r.ReadString()
                match readAttribute () with
                | Some attr -> loop (count - 1) ((name, attr) :: acc)
                | None -> None
        try
            match r.ReadInt32() with
            | count when count < 0 -> None
            | count -> loop count [] |> Option.filter (fun _ -> remaining () = 0L)
        with
        | :? IOException
        | :? FormatException -> None

    module private Base64Url =
        let encode (bytes: byte[]) = Convert.ToBase64String(bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_')

        let tryDecode (text: string) =
            let base64 = text.Replace('-', '+').Replace('_', '/')
            try
                Some(Convert.FromBase64String(base64 + String('=', (4 - base64.Length % 4) % 4)))
            with :? FormatException ->
                None

    let private keyAttributeNames (schemas: TableKeySchema list) =
        schemas
        |> List.collect (fun s -> s.HashKey.AttributeName :: (s.RangeKey |> Option.map _.AttributeName |> Option.toList))
        |> set

    let encode (key: Dictionary<string, AttributeValue>) : string =
        let attrs = [ for KeyValue(name, av) in key |> Seq.sortBy _.Key -> name, ofAttributeValue name av ]
        Version + Base64Url.encode (write attrs)

    // Base64url has no '.', so a digit prefix ending in one can only be another version's token
    let private hasVersionPrefix (token: string) =
        let dot = token.IndexOf '.'
        dot > 0 && token |> Seq.take dot |> Seq.forall Char.IsDigit

    /// Decodes a token, checking it holds exactly the key attributes of the table and index being read
    let tryDecode (expectedSchemas: TableKeySchema list) (token: string) : Result<Dictionary<string, AttributeValue>, DecodeError> =
        if isNull token then
            Error Malformed
        elif not (token.StartsWith(Version, StringComparison.Ordinal)) then
            Error(if hasVersionPrefix token then UnsupportedVersion else Malformed)
        else
            match token.Substring Version.Length |> Base64Url.tryDecode |> Option.bind read with
            | None -> Error Malformed
            // Sorted list comparison so duplicate names don't collapse as they would in a set
            | Some attrs when List.sort (List.map fst attrs) <> Set.toList (keyAttributeNames expectedSchemas) -> Error WrongKeySchema
            | Some attrs ->
                let key = Dictionary()
                for name, attr in attrs do
                    key[name] <- toAttributeValue attr
                Ok key

    let decode (expectedSchemas: TableKeySchema list) (token: string) : Dictionary<string, AttributeValue> =
        match tryDecode expectedSchemas token with
        | Ok key -> key
        | Error error ->
            let reason =
                match error with
                | Malformed -> "is malformed"
                | UnsupportedVersion -> "is from an incompatible library version"
                | WrongKeySchema -> "is from a different table or index"
            invalidArg "continuationToken" $"Continuation token {reason}."

/// Helpers for identifying Failed Precondition check outcomes emanating from <c>PutItem</c>, <c>UpdateItem</c> or <c>DeleteItem</c>
module Precondition =
    /// <summary>Exception filter to identify whether an individual (non-transactional) <c>PutItem</c>, <c>UpdateItem</c> or <c>DeleteItem</c> call's <c>precondition</c> check failing.</summary>
    let (|CheckFailed|_|): exn -> unit option =
        function
        | :? ConditionalCheckFailedException -> Some()
        | _ -> None


/// DynamoDB client object for performing table operations in the context of given F# record representations
[<Sealed; AutoSerializable(false)>]
type TableContext<'TRecord> internal (client: IAmazonDynamoDB, tableName: string, template: RecordTemplate<'TRecord>) =

    let returnConsumedCapacity () =
        if Meter.isEnabled () then
            ReturnConsumedCapacity.TOTAL
        else
            ReturnConsumedCapacity.NONE

    let tryGetItemAsync (key: TableKey) (consistentRead: bool option) (proj: ProjectionExpr.ProjectionExpr option) (ct: CancellationToken) = task {
        let kav = template.ToAttributeValues(key)
        let request = GetItemRequest(tableName, kav, ReturnConsumedCapacity = returnConsumedCapacity ())
        match proj with
        | None -> ()
        | Some proj ->
            let writer = AttributeWriter(Dictionary(), null)
            request.ProjectionExpression <- proj.Write writer
            request.ExpressionAttributeNames <- writer.Names

        match consistentRead with
        | None -> ()
        | Some c -> request.ConsistentRead <- c

        let! response = client.GetItemAsync(request, ct)
        if response.ConsumedCapacity <> null then
            Meter.recordConsumedCapacity "GetItem" response.ConsumedCapacity

        if response.IsItemSet then
            return Some response.Item
        else
            return None
    }

    let batchGetItemsAsync
        (keys: seq<TableKey>)
        (consistentRead: bool option)
        (projExpr: ProjectionExpr.ProjectionExpr option)
        (ct: CancellationToken)
        =
        task {
            let consistentRead = defaultArg consistentRead false
            let kna = KeysAndAttributes(AttributesToGet = ResizeArray(), Keys = ResizeArray())
            kna.AttributesToGet.AddRange(template.Info.Properties |> Seq.map _.Name)
            kna.Keys.AddRange(keys |> Seq.map template.ToAttributeValues)
            kna.ConsistentRead <- consistentRead
            match projExpr with
            | None -> ()
            | Some projExpr ->
                let writer = AttributeWriter(Dictionary(), null)
                kna.ProjectionExpression <- projExpr.Write writer
                kna.ExpressionAttributeNames <- writer.Names

            let request = BatchGetItemRequest(ReturnConsumedCapacity = returnConsumedCapacity (), RequestItems = Dictionary())
            request.RequestItems[tableName] <- kna

            let! response = client.BatchGetItemAsync(request, ct)

            if response.ConsumedCapacity <> null then
                response.ConsumedCapacity |> Seq.iter (Meter.recordConsumedCapacity "BatchGetItem")

            return
                if response.Responses = null then
                    ResizeArray()
                else
                    response.Responses[tableName]
        }

    let validateKeyCondition (keyCondition: ConditionalExpr.ConditionalExpression) =
        if not keyCondition.IsKeyConditionCompatible then
            invalidArg
                "keyCondition"
                """key conditions must satisfy the following constraints:
* Must only reference HashKey & RangeKey attributes.
* Must reference HashKey attribute exactly once.
* Must reference RangeKey attribute at most once.
* HashKey comparison must be equality comparison only.
* Must not contain OR and NOT clauses.
* Must not contain nested operands.
"""

    // DynamoDB rejects a Limit below 1, so fail at the call rather than with a service validation error
    let validateLimit (limit: int option) =
        match limit with
        | Some l when l < 1 -> raise <| System.ArgumentOutOfRangeException("limit", l, "limit must be at least 1.")
        | _ -> ()

    let continuationKey (lastEvaluatedKey: Dictionary<string, AttributeValue>) =
        if lastEvaluatedKey <> null && lastEvaluatedKey.Count > 0 then
            Some lastEvaluatedKey
        else
            None

    /// Executes a single Query request, returning its items and the key to continue from
    let queryPage
        (keyCondition: ConditionalExpr.ConditionalExpression)
        (filterCondition: ConditionalExpr.ConditionalExpression option)
        (projectionExpr: ProjectionExpr.ProjectionExpr option)
        (consistentRead: bool option)
        (scanIndexForward: bool option)
        (exclusiveStartKey: Dictionary<string, AttributeValue> option)
        (limit: int option)
        (ct: CancellationToken)
        =
        task {
            let request = QueryRequest(tableName, ReturnConsumedCapacity = returnConsumedCapacity ())
            keyCondition.IndexName |> Option.iter (fun name -> request.IndexName <- name)
            let writer = AttributeWriter()
            request.KeyConditionExpression <- keyCondition.Write writer

            match filterCondition with
            | None -> ()
            | Some fc -> request.FilterExpression <- fc.Write writer

            match projectionExpr with
            | None -> ()
            | Some pe -> request.ProjectionExpression <- pe.Write writer

            limit |> Option.iter (fun l -> request.Limit <- l)
            consistentRead |> Option.iter (fun cr -> request.ConsistentRead <- cr)
            scanIndexForward |> Option.iter (fun sif -> request.ScanIndexForward <- sif)
            exclusiveStartKey |> Option.iter (fun k -> request.ExclusiveStartKey <- k)

            request.ExpressionAttributeNames <- writer.Names
            request.ExpressionAttributeValues <- writer.Values

            let! response = client.QueryAsync(request, ct)

            if response.ConsumedCapacity <> null then
                Meter.recordConsumedCapacity "Query" response.ConsumedCapacity

            let items = if response.Items <> null then response.Items.ToArray() else [||]
            return items, continuationKey response.LastEvaluatedKey
        }

    /// Executes a single Scan request, returning its items and the key to continue from
    let scanPage
        (filterCondition: ConditionalExpr.ConditionalExpression option)
        (projectionExpr: ProjectionExpr.ProjectionExpr option)
        (consistentRead: bool option)
        (exclusiveStartKey: Dictionary<string, AttributeValue> option)
        (limit: int option)
        (ct: CancellationToken)
        =
        task {
            let request = ScanRequest(tableName, ReturnConsumedCapacity = returnConsumedCapacity ())
            let writer = AttributeWriter()

            match filterCondition with
            | None -> ()
            | Some fc -> request.FilterExpression <- fc.Write writer

            match projectionExpr with
            | None -> ()
            | Some pe -> request.ProjectionExpression <- pe.Write writer

            limit |> Option.iter (fun l -> request.Limit <- l)
            consistentRead |> Option.iter (fun cr -> request.ConsistentRead <- cr)
            exclusiveStartKey |> Option.iter (fun k -> request.ExclusiveStartKey <- k)

            request.ExpressionAttributeNames <- writer.Names
            request.ExpressionAttributeValues <- writer.Values

            let! response = client.ScanAsync(request, ct)

            if response.ConsumedCapacity <> null then
                Meter.recordConsumedCapacity "Scan" response.ConsumedCapacity

            let items = if response.Items <> null then response.Items.ToArray() else [||]
            return items, continuationKey response.LastEvaluatedKey
        }

    /// Follows pages until the limit is satisfied, returning the items and the key to continue from
    let downloadPages fetchPage (limit: LimitType) (exclusiveStartKey: Dictionary<string, AttributeValue> option) (ct: CancellationToken) =
        let downloaded = ResizeArray<_>()
        let rec aux start = task {
            let! items, next = fetchPage start (limit.GetCount() |> Option.map (fun l -> l - downloaded.Count)) ct
            downloaded.AddRange items
            match next with
            | Some _ when limit.IsDownloadIncomplete downloaded.Count -> return! aux next
            | _ -> return downloaded, next
        }
        aux exclusiveStartKey

    let queryPaginatedAsync
        (keyCondition: ConditionalExpr.ConditionalExpression)
        (filterCondition: ConditionalExpr.ConditionalExpression option)
        (projectionExpr: ProjectionExpr.ProjectionExpr option)
        (limit: LimitType)
        (continuationToken: string option)
        (consistentRead: bool option)
        (scanIndexForward: bool option)
        (ct: CancellationToken)
        =
        validateKeyCondition keyCondition
        validateLimit (limit.GetCount())
        let fetchPage = queryPage keyCondition filterCondition projectionExpr consistentRead scanIndexForward
        let start = continuationToken |> Option.map (ContinuationToken.decode [ template.PrimaryKey; keyCondition.KeyCondition.Value ])
        task {
            let! downloaded, next = downloadPages fetchPage limit start ct
            return downloaded, next |> Option.map ContinuationToken.encode
        }

    let scanPaginatedAsync
        (filterCondition: ConditionalExpr.ConditionalExpression option)
        (projectionExpr: ProjectionExpr.ProjectionExpr option)
        (limit: LimitType)
        (continuationToken: string option)
        (consistentRead: bool option)
        (ct: CancellationToken)
        =
        validateLimit (limit.GetCount())
        let fetchPage = scanPage filterCondition projectionExpr consistentRead
        let start = continuationToken |> Option.map (ContinuationToken.decode [ template.PrimaryKey ])
        task {
            let! downloaded, next = downloadPages fetchPage limit start ct
            return downloaded, next |> Option.map ContinuationToken.encode
        }

    let queryStream
        (keyCondition: ConditionalExpr.ConditionalExpression)
        (filterCondition: ConditionalExpr.ConditionalExpression option)
        (projectionExpr: ProjectionExpr.ProjectionExpr option)
        (limit: int option)
        (consistentRead: bool option)
        (scanIndexForward: bool option)
        (unpickle: Dictionary<string, AttributeValue> -> 'T)
        (ct: CancellationToken)
        : IAsyncEnumerable<'T> =
        validateKeyCondition keyCondition
        validateLimit limit
        let fetchPage = queryPage keyCondition filterCondition projectionExpr consistentRead scanIndexForward
        AsyncEnumerable.ofPages limit ct (fun start remaining ct -> task {
            let! items, next = fetchPage start remaining ct
            return Array.map unpickle items, next
        })

    let scanStream
        (filterCondition: ConditionalExpr.ConditionalExpression option)
        (projectionExpr: ProjectionExpr.ProjectionExpr option)
        (limit: int option)
        (consistentRead: bool option)
        (unpickle: Dictionary<string, AttributeValue> -> 'T)
        (ct: CancellationToken)
        : IAsyncEnumerable<'T> =
        validateLimit limit
        let fetchPage = scanPage filterCondition projectionExpr consistentRead
        AsyncEnumerable.ofPages limit ct (fun start remaining ct -> task {
            let! items, next = fetchPage start remaining ct
            return Array.map unpickle items, next
        })

    /// DynamoDB client instance used for the table operations
    member _.Client = client
    /// DynamoDB table name targeted by the context
    member _.TableName = tableName
    /// Primary Key schema used by the current record/table
    member _.PrimaryKey = template.PrimaryKey
    /// Global Secondary indices specified by the table
    member _.GlobalSecondaryIndices = template.GlobalSecondaryIndices
    /// Local Secondary indices specified by the table
    member _.LocalSecondaryIndices = template.LocalSecondaryIndices
    /// Name of the attribute declared as the table's Time To Live, if any
    member _.TimeToLiveAttributeName = template.TimeToLiveAttributeName
    /// Record-induced table template
    member _.Template = template

    /// <summary>
    ///     Creates a DynamoDB client instance for given F# record and table name.<br/>
    ///     For creating, provisioning or verification, see <c>VerifyOrCreateTableAsync</c> and <c>VerifyTableAsync</c>.
    /// </summary>
    /// <param name="client">DynamoDB client instance.</param>
    /// <param name="tableName">Table name to target.</param>
    new(client: IAmazonDynamoDB, tableName: string) =
        if not <| isValidTableName tableName then
            invalidArg "tableName" "unsupported DynamoDB table name."
        TableContext<'TRecord>(client, tableName, RecordTemplate.Define<'TRecord>())


    /// Creates a new table context instance that uses
    /// a new F# record type. The new F# record type
    /// must define a compatible key schema.
    member _.WithRecordType<'TRecord2>() : TableContext<'TRecord2> =
        let rd = RecordTemplate.Define<'TRecord2>()
        if template.PrimaryKey <> rd.PrimaryKey then
            invalidArg (string typeof<'TRecord2>) "incompatible key schema."

        new TableContext<'TRecord2>(client, tableName, rd)


    /// <summary>Asynchronously puts a record item in the table.</summary>
    /// <param name="item">Item to be written.</param>
    /// <param name="precondition">Precondition to satisfy where item already exists. Use <c>Precondition.CheckFailed</c> to identify Precondition Check failures.</param>
    /// <param name="ct">Task cancellation token.</param>
    member _.PutItemAsync(item: 'TRecord, ?precondition: ConditionExpression<'TRecord>, ?ct: CancellationToken) : Task<TableKey> = task {
        let attrValues = template.ToAttributeValues(item)
        let request =
            PutItemRequest(tableName, attrValues, ReturnValues = ReturnValue.NONE, ReturnConsumedCapacity = returnConsumedCapacity ())
        match precondition with
        | Some pc ->
            let writer = AttributeWriter()
            request.ConditionExpression <- pc.Conditional.Write writer
            request.ExpressionAttributeNames <- writer.Names
            request.ExpressionAttributeValues <- writer.Values
            request.ReturnValuesOnConditionCheckFailure <- ReturnValuesOnConditionCheckFailure.ALL_OLD
        | _ -> ()

        let! response =
            client.PutItemAsync(request, defaultArg ct CancellationToken.None)
        if response.ConsumedCapacity <> null then
            Meter.recordConsumedCapacity "PutItem" response.ConsumedCapacity

        return template.ExtractKey item
    }

    /// <summary>Asynchronously puts a record item in the table.</summary>
    /// <param name="item">Item to be written.</param>
    /// <param name="precondition">Precondition to satisfy where item already exists. Use <c>Precondition.CheckFailed</c> to identify Precondition Check failures.</param>
    /// <param name="ct">Task cancellation token.</param>
    member t.PutItemAsync(item: 'TRecord, precondition: Expr<'TRecord -> bool>, ?ct: CancellationToken) =
        t.PutItemAsync(item, template.PrecomputeConditionalExpr precondition, ?ct = ct)

    /// <summary>
    ///     Asynchronously puts a collection of items to the table as a batch write operation.
    ///     At most 25 items can be written in a single batch write operation.
    /// </summary>
    /// <returns>Any unprocessed items due to throttling.</returns>
    /// <param name="items">Items to be written.</param>
    /// <param name="ct">Task cancellation token.</param>
    member _.BatchPutItemsAsync(items: seq<'TRecord>, ?ct: CancellationToken) : Task<'TRecord[]> = task {
        let mkWriteRequest (item: 'TRecord) =
            let attrValues = template.ToAttributeValues(item)
            let pr = PutRequest(attrValues)
            WriteRequest(pr)

        let items = Seq.toArray items
        if items.Length > 25 then
            invalidArg "items" "item length must be less than or equal to 25."
        let writeRequests = items |> Seq.map mkWriteRequest |> rlist
        let pbr = BatchWriteItemRequest(ReturnConsumedCapacity = returnConsumedCapacity (), RequestItems = Dictionary())
        pbr.RequestItems[tableName] <- writeRequests

        let! response =
            client.BatchWriteItemAsync(pbr, defaultArg ct CancellationToken.None)

        let unprocessed =
            [| if response.UnprocessedItems <> null then
                   match response.UnprocessedItems.TryGetValue tableName with
                   | true, reqs ->
                       for r in reqs do
                           if r.PutRequest <> null then
                               yield r.PutRequest.Item
                   | false, _ -> () |]

        if response.ConsumedCapacity <> null then
            response.ConsumedCapacity |> Seq.iter (Meter.recordConsumedCapacity "BatchWriteItem")

        return unprocessed |> Array.map template.OfAttributeValues
    }


    /// <summary>Asynchronously updates item with supplied key using provided update expression.</summary>
    /// <param name="key">Key of item to be updated.</param>
    /// <param name="updater">Table update expression.</param>
    /// <param name="precondition">Specifies a precondition expression that any existing item should satisfy. Use <c>Precondition.CheckFailed</c> to identify Precondition Check failures.</param>
    /// <param name="returnLatest">Specifies the operation should return the latest (true) or older (false) version of the item. Defaults to latest.</param>
    /// <param name="ct">Task cancellation token.</param>
    member _.UpdateItemAsync
        (
            key: TableKey,
            updater: UpdateExpression<'TRecord>,
            ?precondition: ConditionExpression<'TRecord>,
            ?returnLatest: bool,
            ?ct: CancellationToken
        ) : Task<'TRecord> =
        task {
            let kav = template.ToAttributeValues(key)
            let request = UpdateItemRequest(Key = kav, TableName = tableName, ReturnConsumedCapacity = returnConsumedCapacity ())
            request.ReturnValues <-
                if defaultArg returnLatest true then
                    ReturnValue.ALL_NEW
                else
                    ReturnValue.ALL_OLD

            let writer = AttributeWriter()
            request.UpdateExpression <- updater.UpdateOps.Write writer

            match precondition with
            | Some pc ->
                request.ConditionExpression <- pc.Conditional.Write writer
                request.ReturnValuesOnConditionCheckFailure <- ReturnValuesOnConditionCheckFailure.ALL_OLD
            | _ -> ()

            request.ExpressionAttributeNames <- writer.Names
            request.ExpressionAttributeValues <- writer.Values
            let! response =
                client.UpdateItemAsync(request, defaultArg ct CancellationToken.None)

            if response.ConsumedCapacity <> null then
                Meter.recordConsumedCapacity "UpdateItem" response.ConsumedCapacity

            return template.OfAttributeValues response.Attributes
        }

    /// <summary>Asynchronously updates item with supplied key using provided record update expression.</summary>
    /// <param name="key">Key of item to be updated.</param>
    /// <param name="updateExpr">Table update expression.</param>
    /// <param name="precondition">Specifies a precondition expression that any existing item should satisfy. Use <c>Precondition.CheckFailed</c> to identify Precondition Check failures.</param>
    /// <param name="returnLatest">Specifies the operation should return the latest (true) or older (false) version of the item. Defaults to latest.</param>
    /// <param name="ct">Task cancellation token.</param>
    member t.UpdateItemAsync
        (
            key: TableKey,
            updateExpr: Expr<'TRecord -> 'TRecord>,
            ?precondition: Expr<'TRecord -> bool>,
            ?returnLatest: bool,
            ?ct: CancellationToken
        ) =
        let updater = template.PrecomputeUpdateExpr updateExpr
        let precondition = precondition |> Option.map template.PrecomputeConditionalExpr
        t.UpdateItemAsync(key, updater, ?returnLatest = returnLatest, ?precondition = precondition, ?ct = ct)

    /// <summary>Asynchronously updates item with supplied key using provided update operation expression.</summary>
    /// <param name="key">Key of item to be updated.</param>
    /// <param name="updateExpr">Table update expression.</param>
    /// <param name="precondition">Specifies a precondition expression that any existing item should satisfy. Use <c>Precondition.CheckFailed</c> to identify Precondition Check failures.</param>
    /// <param name="returnLatest">Specifies the operation should return the latest (true) or older (false) version of the item. Defaults to latest.</param>
    /// <param name="ct">Task cancellation token.</param>
    member t.UpdateItemAsync
        (
            key: TableKey,
            updateExpr: Expr<'TRecord -> UpdateOp>,
            ?precondition: Expr<'TRecord -> bool>,
            ?returnLatest: bool,
            ?ct: CancellationToken
        ) =
        let updater = template.PrecomputeUpdateExpr updateExpr
        let precondition = precondition |> Option.map template.PrecomputeConditionalExpr
        t.UpdateItemAsync(key, updater, ?returnLatest = returnLatest, ?precondition = precondition, ?ct = ct)


    /// <summary>
    ///     Asynchronously attempts to fetch item with given key from table. Returns None if no item with that key is present.
    /// </summary>
    /// <param name="key">Key of item to be fetched.</param>
    /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
    /// <param name="ct">Task cancellation token.</param>
    member _.TryGetItemAsync(key: TableKey, ?consistentRead: bool, ?ct: CancellationToken) : Task<'TRecord option> = task {
        let! response = tryGetItemAsync key consistentRead None (defaultArg ct CancellationToken.None)
        return response |> Option.map template.OfAttributeValues
    }

    /// <summary>
    ///     Asynchronously checks whether item of supplied key exists in table.
    /// </summary>
    /// <param name="key">Key to be checked.</param>
    /// <param name="ct">Task cancellation token.</param>
    /// <returns>True if item with given key exists, false otherwise.</returns>
    member _.ContainsKeyAsync(key: TableKey, ?ct: CancellationToken) : Task<bool> = task {
        let kav = template.ToAttributeValues(key)
        let request =
            GetItemRequest(tableName, kav, ReturnConsumedCapacity = returnConsumedCapacity (), ExpressionAttributeNames = Dictionary())
        request.ExpressionAttributeNames.Add("#HKEY", template.PrimaryKey.HashKey.AttributeName)
        request.ProjectionExpression <- "#HKEY"
        let! response =
            client.GetItemAsync(request, defaultArg ct CancellationToken.None)

        if response.ConsumedCapacity <> null then
            Meter.recordConsumedCapacity "GetItem" response.ConsumedCapacity

        return response.IsItemSet
    }


    /// <summary>
    ///     Asynchronously fetches item of given key from table.
    ///     Uses supplied projection expression to narrow downloaded attributes.
    ///     Projection type must be a tuple of zero or more non-conflicting properties.
    /// </summary>
    /// <param name="key">Key of item to be fetched.</param>
    /// <param name="projection">Projection expression to be applied to item.</param>
    /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
    /// <param name="ct">Task cancellation token.</param>
    member _.TryGetItemProjectedAsync
        (
            key: TableKey,
            projection: ProjectionExpression<'TRecord, 'TProjection>,
            ?consistentRead: bool,
            ?ct: CancellationToken
        ) : Task<'TProjection option> =
        task {
            let! item = tryGetItemAsync key consistentRead (Some projection.ProjectionExpr) (defaultArg ct CancellationToken.None)
            return item |> Option.map projection.UnPickle
        }

    /// <summary>
    ///     Asynchronously fetches item of given key from table.
    ///     Uses supplied projection expression to narrow downloaded attributes.
    ///     Projection type must be a tuple of zero or more non-conflicting properties.
    /// </summary>
    /// <param name="key">Key of item to be fetched.</param>
    /// <param name="projection">Projection expression to be applied to item.</param>
    /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
    /// <param name="ct">Task cancellation token.</param>
    member t.TryGetItemProjectedAsync
        (
            key: TableKey,
            projection: Expr<'TRecord -> 'TProjection>,
            ?consistentRead: bool,
            ?ct: CancellationToken
        ) : Task<'TProjection option> =
        t.TryGetItemProjectedAsync(key, (template.PrecomputeProjectionExpr projection), ?consistentRead = consistentRead, ?ct = ct)

    /// <summary>
    ///     Asynchronously performs a batch fetch of items with supplied keys.
    /// </summary>
    /// <param name="keys">Keys of items to be fetched.</param>
    /// <param name="consistentRead">Perform consistent read. Defaults to false.</param>
    /// <param name="ct">Task cancellation token.</param>
    member _.BatchGetItemsAsync(keys: seq<TableKey>, ?consistentRead: bool, ?ct: CancellationToken) : Task<'TRecord[]> = task {
        let! response = batchGetItemsAsync keys consistentRead None (defaultArg ct CancellationToken.None)
        return response |> Seq.map template.OfAttributeValues |> Seq.toArray
    }


    /// <summary>
    ///     Asynchronously performs a batch fetch of items with supplied keys.
    /// </summary>
    /// <param name="keys">Keys of items to be fetched.</param>
    /// <param name="projection">Projection expression to be applied to item.</param>
    /// <param name="consistentRead">Perform consistent read. Defaults to false.</param>
    /// <param name="ct">Task cancellation token.</param>
    member _.BatchGetItemsProjectedAsync<'TProjection>
        (
            keys: seq<TableKey>,
            projection: ProjectionExpression<'TRecord, 'TProjection>,
            ?consistentRead: bool,
            ?ct: CancellationToken
        ) : Task<'TProjection[]> =
        task {
            let! response = batchGetItemsAsync keys consistentRead (Some projection.ProjectionExpr) (defaultArg ct CancellationToken.None)
            return response |> Seq.map projection.UnPickle |> Seq.toArray
        }

    /// <summary>
    ///     Asynchronously performs a batch fetch of items with supplied keys.
    /// </summary>
    /// <param name="keys">Keys of items to be fetched.</param>
    /// <param name="projection">Projection expression to be applied to item.</param>
    /// <param name="consistentRead">Perform consistent read. Defaults to false.</param>
    /// <param name="ct">Task cancellation token.</param>
    member t.BatchGetItemsProjectedAsync<'TProjection>
        (
            keys: seq<TableKey>,
            projection: Expr<'TRecord -> 'TProjection>,
            ?consistentRead: bool,
            ?ct: CancellationToken
        ) : Task<'TProjection[]> =
        t.BatchGetItemsProjectedAsync(keys, template.PrecomputeProjectionExpr projection, ?consistentRead = consistentRead, ?ct = ct)


    /// <summary>Asynchronously deletes item of given key from table.</summary>
    /// <returns>The deleted item, or None if the item didn’t exist.</returns>
    /// <param name="key">Key of item to be deleted.</param>
    /// <param name="precondition">Specifies a precondition expression that existing item should satisfy. Use <c>Precondition.CheckFailed</c> to identify Precondition Check failures.</param>
    /// <param name="ct">Task cancellation token.</param>
    member _.DeleteItemAsync(key: TableKey, ?precondition: ConditionExpression<'TRecord>, ?ct: CancellationToken) : Task<'TRecord option> = task {
        let kav = template.ToAttributeValues key
        let request = DeleteItemRequest(tableName, kav, ReturnValues = ReturnValue.ALL_OLD, ReturnConsumedCapacity = returnConsumedCapacity ())
        match precondition with
        | Some pc ->
            let writer = AttributeWriter()
            request.ConditionExpression <- pc.Conditional.Write writer
            request.ExpressionAttributeNames <- writer.Names
            request.ExpressionAttributeValues <- writer.Values

            request.ReturnValuesOnConditionCheckFailure <- ReturnValuesOnConditionCheckFailure.ALL_OLD
        | None -> ()

        let! response =
            client.DeleteItemAsync(request, defaultArg ct CancellationToken.None)
        if response.ConsumedCapacity <> null then
            Meter.recordConsumedCapacity "DeleteItem" response.ConsumedCapacity

        if response.Attributes = null || response.Attributes.Count = 0 then
            return None
        else
            return template.OfAttributeValues response.Attributes |> Some
    }

    /// <summary>Asynchronously deletes item of given key from table.</summary>
    /// <returns>The deleted item, or None if the item didn’t exist.</returns>
    /// <param name="key">Key of item to be deleted.</param>
    /// <param name="precondition">Specifies a precondition expression that existing item should satisfy. Use <c>Precondition.CheckFailed</c> to identify Precondition Check failures.</param>
    /// <param name="ct">Task cancellation token.</param>
    member t.DeleteItemAsync(key: TableKey, precondition: Expr<'TRecord -> bool>, ?ct: CancellationToken) : Task<'TRecord option> =
        t.DeleteItemAsync(key, template.PrecomputeConditionalExpr precondition, ?ct = ct)


    /// <summary>
    ///     Asynchronously performs batch delete operation on items of given keys.
    /// </summary>
    /// <returns>Any unprocessed keys due to throttling.</returns>
    /// <param name="keys">Keys of items to be deleted.</param>
    /// <param name="ct">Task cancellation token.</param>
    member _.BatchDeleteItemsAsync(keys: seq<TableKey>, ?ct: CancellationToken) = task {
        let mkDeleteRequest (key: TableKey) =
            let kav = template.ToAttributeValues(key)
            let pr = DeleteRequest(kav)
            WriteRequest(pr)

        let keys = Seq.toArray keys
        if keys.Length > 25 then
            invalidArg "items" "key length must be less than or equal to 25."
        let request = BatchWriteItemRequest(ReturnConsumedCapacity = returnConsumedCapacity (), RequestItems = Dictionary())
        let deleteRequests = keys |> Seq.map mkDeleteRequest |> rlist
        request.RequestItems[tableName] <- deleteRequests

        let! response =
            client.BatchWriteItemAsync(request, defaultArg ct CancellationToken.None)
        let unprocessed =
            [| if response.UnprocessedItems <> null then
                   match response.UnprocessedItems.TryGetValue tableName with
                   | true, reqs ->
                       for req in reqs do
                           if req.DeleteRequest <> null then
                               yield req.DeleteRequest.Key
                   | false, _ -> () |]

        if response.ConsumedCapacity <> null then
            response.ConsumedCapacity |> Seq.iter (Meter.recordConsumedCapacity "BatchWriteItem")

        return unprocessed |> Array.map template.ExtractKey
    }

    /// <summary>
    ///     Lazily queries the table with given condition expressions, returning matching items as an asynchronous stream.
    ///     Pages are requested as the stream is enumerated; each enumeration re-runs the query.
    /// </summary>
    /// <param name="keyCondition">Key condition expression.</param>
    /// <param name="filterCondition">Filter condition expression.</param>
    /// <param name="limit">Maximum number of items to return.</param>
    /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
    /// <param name="scanIndexForward">Specifies the order in which to evaluate results. Either ascending (true) or descending (false).</param>
    /// <param name="ct">Cancellation token; a token supplied when enumerating (eg via <c>WithCancellation</c>) is also honoured.</param>
    member _.QueryAsync
        (
            keyCondition: ConditionExpression<'TRecord>,
            ?filterCondition: ConditionExpression<'TRecord>,
            ?limit: int,
            ?consistentRead: bool,
            ?scanIndexForward: bool,
            ?ct: CancellationToken
        ) : IAsyncEnumerable<'TRecord> =
        let filterCondition = filterCondition |> Option.map (fun fc -> fc.Conditional)
        queryStream
            keyCondition.Conditional
            filterCondition
            None
            limit
            consistentRead
            scanIndexForward
            template.OfAttributeValues
            (defaultArg ct CancellationToken.None)

    /// <summary>
    ///     Lazily queries the table with given condition expressions, returning matching items as an asynchronous stream.
    ///     Pages are requested as the stream is enumerated; each enumeration re-runs the query.
    /// </summary>
    /// <param name="keyCondition">Key condition expression.</param>
    /// <param name="filterCondition">Filter condition expression.</param>
    /// <param name="limit">Maximum number of items to return.</param>
    /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
    /// <param name="scanIndexForward">Specifies the order in which to evaluate results. Either ascending (true) or descending (false).</param>
    /// <param name="ct">Cancellation token; a token supplied when enumerating (eg via <c>WithCancellation</c>) is also honoured.</param>
    member t.QueryAsync
        (
            keyCondition: Expr<'TRecord -> bool>,
            ?filterCondition: Expr<'TRecord -> bool>,
            ?limit: int,
            ?consistentRead: bool,
            ?scanIndexForward: bool,
            ?ct: CancellationToken
        ) : IAsyncEnumerable<'TRecord> =

        let kc = template.PrecomputeConditionalExpr keyCondition
        let fc = filterCondition |> Option.map template.PrecomputeConditionalExpr
        t.QueryAsync(
            kc,
            ?filterCondition = fc,
            ?limit = limit,
            ?consistentRead = consistentRead,
            ?scanIndexForward = scanIndexForward,
            ?ct = ct
        )


    /// <summary>
    ///     Lazily queries the table with given condition expressions, returning matching items as an asynchronous stream.
    ///     Pages are requested as the stream is enumerated; each enumeration re-runs the query.
    ///     Uses supplied projection expression to narrow downloaded attributes.
    ///     Projection type must be a tuple of zero or more non-conflicting properties.
    /// </summary>
    /// <param name="keyCondition">Key condition expression.</param>
    /// <param name="projection">Projection expression.</param>
    /// <param name="filterCondition">Filter condition expression.</param>
    /// <param name="limit">Maximum number of items to return.</param>
    /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
    /// <param name="scanIndexForward">Specifies the order in which to evaluate results. Either ascending (true) or descending (false).</param>
    /// <param name="ct">Cancellation token; a token supplied when enumerating (eg via <c>WithCancellation</c>) is also honoured.</param>
    member _.QueryProjectedAsync<'TProjection>
        (
            keyCondition: ConditionExpression<'TRecord>,
            projection: ProjectionExpression<'TRecord, 'TProjection>,
            ?filterCondition: ConditionExpression<'TRecord>,
            ?limit: int,
            ?consistentRead: bool,
            ?scanIndexForward: bool,
            ?ct: CancellationToken
        ) : IAsyncEnumerable<'TProjection> =
        let filterCondition = filterCondition |> Option.map (fun fc -> fc.Conditional)
        queryStream
            keyCondition.Conditional
            filterCondition
            (Some projection.ProjectionExpr)
            limit
            consistentRead
            scanIndexForward
            projection.UnPickle
            (defaultArg ct CancellationToken.None)

    /// <summary>
    ///     Lazily queries the table with given condition expressions, returning matching items as an asynchronous stream.
    ///     Pages are requested as the stream is enumerated; each enumeration re-runs the query.
    ///     Uses supplied projection expression to narrow downloaded attributes.
    ///     Projection type must be a tuple of zero or more non-conflicting properties.
    /// </summary>
    /// <param name="keyCondition">Key condition expression.</param>
    /// <param name="projection">Projection expression.</param>
    /// <param name="filterCondition">Filter condition expression.</param>
    /// <param name="limit">Maximum number of items to return.</param>
    /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
    /// <param name="scanIndexForward">Specifies the order in which to evaluate results. Either ascending (true) or descending (false).</param>
    /// <param name="ct">Cancellation token; a token supplied when enumerating (eg via <c>WithCancellation</c>) is also honoured.</param>
    member t.QueryProjectedAsync<'TProjection>
        (
            keyCondition: Expr<'TRecord -> bool>,
            projection: Expr<'TRecord -> 'TProjection>,
            ?filterCondition: Expr<'TRecord -> bool>,
            ?limit: int,
            ?consistentRead: bool,
            ?scanIndexForward: bool,
            ?ct: CancellationToken
        ) : IAsyncEnumerable<'TProjection> =

        let filterCondition = filterCondition |> Option.map template.PrecomputeConditionalExpr
        t.QueryProjectedAsync(
            template.PrecomputeConditionalExpr keyCondition,
            template.PrecomputeProjectionExpr projection,
            ?filterCondition = filterCondition,
            ?limit = limit,
            ?consistentRead = consistentRead,
            ?scanIndexForward = scanIndexForward,
            ?ct = ct
        )


    /// <summary>
    ///     Asynchronously queries table with given condition expressions.
    /// </summary>
    /// <param name="keyCondition">Key condition expression.</param>
    /// <param name="filterCondition">Filter condition expression.</param>
    /// <param name="limit">Maximum number of items per page - DynamoDB default is used if not specified.</param>
    /// <param name="continuationToken">ContinuationToken from the previous page.</param>
    /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
    /// <param name="scanIndexForward">Specifies the order in which to evaluate results. Either ascending (true) or descending (false).</param>
    /// <param name="ct">Task cancellation token.</param>
    member _.QueryPaginatedAsync
        (
            keyCondition: ConditionExpression<'TRecord>,
            ?filterCondition: ConditionExpression<'TRecord>,
            ?limit: int,
            ?continuationToken: string,
            ?consistentRead: bool,
            ?scanIndexForward: bool,
            ?ct: CancellationToken
        ) : Task<PaginatedResult<'TRecord>> =
        task {

            let filterCondition = filterCondition |> Option.map (fun fc -> fc.Conditional)
            let! downloaded, continuationToken =
                queryPaginatedAsync
                    keyCondition.Conditional
                    filterCondition
                    None
                    (LimitType.DefaultOrCount limit)
                    continuationToken
                    consistentRead
                    scanIndexForward
                    (defaultArg ct CancellationToken.None)
            return
                { Records = downloaded |> Seq.map template.OfAttributeValues |> Seq.toArray
                  ContinuationToken = continuationToken }
        }

    /// <summary>
    ///     Asynchronously queries table with given condition expressions.
    /// </summary>
    /// <param name="keyCondition">Key condition expression.</param>
    /// <param name="filterCondition">Filter condition expression.</param>
    /// <param name="limit">Maximum number of items per page - DynamoDB default is used if not specified.</param>
    /// <param name="continuationToken">ContinuationToken from the previous page.</param>
    /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
    /// <param name="scanIndexForward">Specifies the order in which to evaluate results. Either ascending (true) or descending (false).</param>
    /// <param name="ct">Task cancellation token.</param>
    member t.QueryPaginatedAsync
        (
            keyCondition: Expr<'TRecord -> bool>,
            ?filterCondition: Expr<'TRecord -> bool>,
            ?limit: int,
            ?continuationToken: string,
            ?consistentRead: bool,
            ?scanIndexForward: bool,
            ?ct: CancellationToken
        ) : Task<PaginatedResult<'TRecord>> =
        let kc = template.PrecomputeConditionalExpr keyCondition
        let fc = filterCondition |> Option.map template.PrecomputeConditionalExpr
        t.QueryPaginatedAsync(
            kc,
            ?filterCondition = fc,
            ?limit = limit,
            ?continuationToken = continuationToken,
            ?consistentRead = consistentRead,
            ?scanIndexForward = scanIndexForward,
            ?ct = ct
        )


    /// <summary>
    ///     Asynchronously queries table with given condition expressions.
    ///     Uses supplied projection expression to narrow downloaded attributes.
    ///     Projection type must be a tuple of zero or more non-conflicting properties.
    /// </summary>
    /// <param name="keyCondition">Key condition expression.</param>
    /// <param name="projection">Projection expression.</param>
    /// <param name="filterCondition">Filter condition expression.</param>
    /// <param name="limit">Maximum number of items per page - DynamoDB default is used if not specified.</param>
    /// <param name="continuationToken">ContinuationToken from the previous page.</param>
    /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
    /// <param name="scanIndexForward">Specifies the order in which to evaluate results. Either ascending (true) or descending (false).</param>
    /// <param name="ct">Task cancellation token.</param>
    member _.QueryProjectedPaginatedAsync<'TProjection>
        (
            keyCondition: ConditionExpression<'TRecord>,
            projection: ProjectionExpression<'TRecord, 'TProjection>,
            ?filterCondition: ConditionExpression<'TRecord>,
            ?limit: int,
            ?continuationToken: string,
            ?consistentRead: bool,
            ?scanIndexForward: bool,
            ?ct: CancellationToken
        ) : Task<PaginatedResult<'TProjection>> =
        task {

            let filterCondition = filterCondition |> Option.map (fun fc -> fc.Conditional)
            let! downloaded, continuationToken =
                queryPaginatedAsync
                    keyCondition.Conditional
                    filterCondition
                    (Some projection.ProjectionExpr)
                    (LimitType.DefaultOrCount limit)
                    continuationToken
                    consistentRead
                    scanIndexForward
                    (defaultArg ct CancellationToken.None)
            return
                { Records = downloaded |> Seq.map projection.UnPickle |> Seq.toArray
                  ContinuationToken = continuationToken }
        }
    /// <summary>
    ///     Asynchronously queries table with given condition expressions.
    ///     Uses supplied projection expression to narrow downloaded attributes.
    ///     Projection type must be a tuple of zero or more non-conflicting properties.
    /// </summary>
    /// <param name="keyCondition">Key condition expression.</param>
    /// <param name="projection">Projection expression.</param>
    /// <param name="filterCondition">Filter condition expression.</param>
    /// <param name="limit">Maximum number of items per page - DynamoDB default is used if not specified.</param>
    /// <param name="continuationToken">ContinuationToken from the previous page.</param>
    /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
    /// <param name="scanIndexForward">Specifies the order in which to evaluate results. Either ascending (true) or descending (false).</param>
    /// <param name="ct">Task cancellation token.</param>
    member t.QueryProjectedPaginatedAsync<'TProjection>
        (
            keyCondition: Expr<'TRecord -> bool>,
            projection: Expr<'TRecord -> 'TProjection>,
            ?filterCondition: Expr<'TRecord -> bool>,
            ?limit: int,
            ?continuationToken: string,
            ?consistentRead: bool,
            ?scanIndexForward: bool,
            ?ct: CancellationToken
        ) : Task<PaginatedResult<'TProjection>> =
        let filterCondition = filterCondition |> Option.map template.PrecomputeConditionalExpr
        t.QueryProjectedPaginatedAsync(
            template.PrecomputeConditionalExpr keyCondition,
            template.PrecomputeProjectionExpr projection,
            ?filterCondition = filterCondition,
            ?limit = limit,
            ?continuationToken = continuationToken,
            ?consistentRead = consistentRead,
            ?scanIndexForward = scanIndexForward,
            ?ct = ct
        )


    /// <summary>
    ///     Lazily scans the table with given condition expressions, returning matching items as an asynchronous stream.
    ///     Pages are requested as the stream is enumerated; each enumeration re-runs the scan.
    /// </summary>
    /// <param name="filterCondition">Filter condition expression.</param>
    /// <param name="limit">Maximum number of items to return.</param>
    /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
    /// <param name="ct">Cancellation token; a token supplied when enumerating (eg via <c>WithCancellation</c>) is also honoured.</param>
    member _.ScanAsync
        (
            ?filterCondition: ConditionExpression<'TRecord>,
            ?limit: int,
            ?consistentRead: bool,
            ?ct: CancellationToken
        ) : IAsyncEnumerable<'TRecord> =
        let filterCondition = filterCondition |> Option.map (fun fc -> fc.Conditional)
        scanStream filterCondition None limit consistentRead template.OfAttributeValues (defaultArg ct CancellationToken.None)

    /// <summary>
    ///     Lazily scans the table with given condition expressions, returning matching items as an asynchronous stream.
    ///     Pages are requested as the stream is enumerated; each enumeration re-runs the scan.
    /// </summary>
    /// <param name="filterCondition">Filter condition expression.</param>
    /// <param name="limit">Maximum number of items to return.</param>
    /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
    /// <param name="ct">Cancellation token; a token supplied when enumerating (eg via <c>WithCancellation</c>) is also honoured.</param>
    member t.ScanAsync
        (
            filterCondition: Expr<'TRecord -> bool>,
            ?limit: int,
            ?consistentRead: bool,
            ?ct: CancellationToken
        ) : IAsyncEnumerable<'TRecord> =
        let cond = template.PrecomputeConditionalExpr filterCondition
        t.ScanAsync(cond, ?limit = limit, ?consistentRead = consistentRead, ?ct = ct)


    /// <summary>
    ///     Lazily scans the table with given condition expressions, returning matching items as an asynchronous stream.
    ///     Pages are requested as the stream is enumerated; each enumeration re-runs the scan.
    ///     Uses supplied projection expression to narrow downloaded attributes.
    ///     Projection type must be a tuple of zero or more non-conflicting properties.
    /// </summary>
    /// <param name="projection">Projection expression.</param>
    /// <param name="filterCondition">Filter condition expression.</param>
    /// <param name="limit">Maximum number of items to return.</param>
    /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
    /// <param name="ct">Cancellation token; a token supplied when enumerating (eg via <c>WithCancellation</c>) is also honoured.</param>
    member _.ScanProjectedAsync<'TProjection>
        (
            projection: ProjectionExpression<'TRecord, 'TProjection>,
            ?filterCondition: ConditionExpression<'TRecord>,
            ?limit: int,
            ?consistentRead: bool,
            ?ct: CancellationToken
        ) : IAsyncEnumerable<'TProjection> =
        let filterCondition = filterCondition |> Option.map (fun fc -> fc.Conditional)
        scanStream filterCondition (Some projection.ProjectionExpr) limit consistentRead projection.UnPickle (defaultArg ct CancellationToken.None)


    /// <summary>
    ///     Lazily scans the table with given condition expressions, returning matching items as an asynchronous stream.
    ///     Pages are requested as the stream is enumerated; each enumeration re-runs the scan.
    ///     Uses supplied projection expression to narrow downloaded attributes.
    ///     Projection type must be a tuple of zero or more non-conflicting properties.
    /// </summary>
    /// <param name="projection">Projection expression.</param>
    /// <param name="filterCondition">Filter condition expression.</param>
    /// <param name="limit">Maximum number of items to return.</param>
    /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
    /// <param name="ct">Cancellation token; a token supplied when enumerating (eg via <c>WithCancellation</c>) is also honoured.</param>
    member t.ScanProjectedAsync<'TProjection>
        (
            projection: Expr<'TRecord -> 'TProjection>,
            ?filterCondition: Expr<'TRecord -> bool>,
            ?limit: int,
            ?consistentRead: bool,
            ?ct: CancellationToken
        ) : IAsyncEnumerable<'TProjection> =
        let filterCondition = filterCondition |> Option.map template.PrecomputeConditionalExpr
        t.ScanProjectedAsync(
            template.PrecomputeProjectionExpr projection,
            ?filterCondition = filterCondition,
            ?limit = limit,
            ?consistentRead = consistentRead,
            ?ct = ct
        )


    /// <summary>
    ///     Asynchronously scans table with given condition expressions.
    /// </summary>
    /// <param name="filterCondition">Filter condition expression.</param>
    /// <param name="limit">Maximum number of items per page - DynamoDB default is used if not specified.</param>
    /// <param name="continuationToken">ContinuationToken from the previous page.</param>
    /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
    /// <param name="ct">Task cancellation token.</param>
    member _.ScanPaginatedAsync
        (
            ?filterCondition: ConditionExpression<'TRecord>,
            ?limit: int,
            ?continuationToken: string,
            ?consistentRead: bool,
            ?ct: CancellationToken
        ) : Task<PaginatedResult<'TRecord>> =
        task {
            let filterCondition = filterCondition |> Option.map (fun fc -> fc.Conditional)
            let! downloaded, continuationToken =
                scanPaginatedAsync
                    filterCondition
                    None
                    (LimitType.DefaultOrCount limit)
                    continuationToken
                    consistentRead
                    (defaultArg ct CancellationToken.None)
            return
                { Records = downloaded |> Seq.map template.OfAttributeValues |> Seq.toArray
                  ContinuationToken = continuationToken }
        }

    /// <summary>
    ///     Asynchronously scans table with given condition expressions.
    /// </summary>
    /// <param name="filterCondition">Filter condition expression.</param>
    /// <param name="limit">Maximum number of items per page - DynamoDB default is used if not specified.</param>
    /// <param name="continuationToken">ContinuationToken from the previous page.</param>
    /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
    /// <param name="ct">Task cancellation token.</param>
    member t.ScanPaginatedAsync
        (
            filterCondition: Expr<'TRecord -> bool>,
            ?limit: int,
            ?continuationToken: string,
            ?consistentRead: bool,
            ?ct: CancellationToken
        ) : Task<PaginatedResult<'TRecord>> =
        let cond = template.PrecomputeConditionalExpr filterCondition
        t.ScanPaginatedAsync(cond, ?limit = limit, ?continuationToken = continuationToken, ?consistentRead = consistentRead, ?ct = ct)

    /// <summary>
    ///     Asynchronously scans table with given condition expressions.
    ///     Uses supplied projection expression to narrow downloaded attributes.
    ///     Projection type must be a tuple of zero or more non-conflicting properties.
    /// </summary>
    /// <param name="projection">Projection expression.</param>
    /// <param name="filterCondition">Filter condition expression.</param>
    /// <param name="limit">Maximum number of items per page - DynamoDB default is used if not specified.</param>
    /// <param name="continuationToken">ContinuationToken from the previous page.</param>
    /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
    /// <param name="ct">Task cancellation token.</param>
    member _.ScanProjectedPaginatedAsync<'TProjection>
        (
            projection: ProjectionExpression<'TRecord, 'TProjection>,
            ?filterCondition: ConditionExpression<'TRecord>,
            ?limit: int,
            ?continuationToken: string,
            ?consistentRead: bool,
            ?ct: CancellationToken
        ) : Task<PaginatedResult<'TProjection>> =
        task {
            let filterCondition = filterCondition |> Option.map (fun fc -> fc.Conditional)
            let! downloaded, continuationToken =
                scanPaginatedAsync
                    filterCondition
                    (Some projection.ProjectionExpr)
                    (LimitType.DefaultOrCount limit)
                    continuationToken
                    consistentRead
                    (defaultArg ct CancellationToken.None)
            return
                { Records = downloaded |> Seq.map projection.UnPickle |> Seq.toArray
                  ContinuationToken = continuationToken }
        }
    /// <summary>
    ///     Asynchronously scans table with given condition expressions.
    ///     Uses supplied projection expression to narrow downloaded attributes.
    ///     Projection type must be a tuple of zero or more non-conflicting properties.
    /// </summary>
    /// <param name="projection">Projection expression.</param>
    /// <param name="filterCondition">Filter condition expression.</param>
    /// <param name="limit">Maximum number of items per page - DynamoDB default is used if not specified.</param>
    /// <param name="continuationToken">ContinuationToken from the previous page.</param>
    /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
    /// <param name="ct">Task cancellation token.</param>
    member t.ScanProjectedPaginatedAsync<'TProjection>
        (
            projection: Expr<'TRecord -> 'TProjection>,
            ?filterCondition: Expr<'TRecord -> bool>,
            ?limit: int,
            ?continuationToken: string,
            ?consistentRead: bool,
            ?ct: CancellationToken
        ) : Task<PaginatedResult<'TProjection>> =
        let filterCondition = filterCondition |> Option.map template.PrecomputeConditionalExpr
        t.ScanProjectedPaginatedAsync(
            template.PrecomputeProjectionExpr projection,
            ?filterCondition = filterCondition,
            ?limit = limit,
            ?continuationToken = continuationToken,
            ?consistentRead = consistentRead,
            ?ct = ct
        )


    /// <summary>
    /// Asynchronously verifies that the table exists and is compatible with record key schema, throwing if it is incompatible.<br/>
    /// If the table is not present, it is created, with the specified <c>throughput</c> (and optionally <c>streaming</c>) configuration.<br/>
    /// See also <c>VerifyTableAsync</c>, which only verifies the Table is present and correct.<br/>
    /// See also <c>UpdateTableIfRequiredAsync</c>, which will adjust throughput and streaming if they are not as specified.
    /// </summary>
    /// <param name="throughput">Throughput configuration to use for the table.</param>
    /// <param name="streaming">Optional streaming configuration to apply for the table. Default: Disabled..</param>
    /// <param name="customize">Callback to post-process the <c>CreateTableRequest</c>.</param>
    /// <param name="ct">Task cancellation token.</param>
    member _.VerifyOrCreateTableAsync(throughput: Throughput, ?streaming, ?customize, ?ct: CancellationToken) : Task<TableDescription> =
        Provisioning.verifyOrCreate
            (client, tableName, template)
            (Some throughput)
            streaming
            customize
            (defaultArg ct CancellationToken.None)

    /// <summary>
    /// Asynchronously verify that the table exists and is compatible with record key schema, or throw.<br/>
    /// See also <c>VerifyOrCreateTableAsync</c>, which performs the same check, but can create or re-provision the Table if required.
    /// </summary>
    /// <param name="ct">Task cancellation token.</param>
    member _.VerifyTableAsync(?ct: CancellationToken) : Task<unit> =
        Provisioning.validateOnly (client, tableName, template) (defaultArg ct CancellationToken.None)

    /// <summary>
    /// Adjusts the Table's configuration via <c>UpdateTable</c> if the <c>throughput</c> or <c>streaming</c> are not as specified.<br/>
    /// NOTE: The underlying API can throw if a change is currently in progress; see the DynamoDB <a href="https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_UpdateTable.html"><c>UpdateTable</c> API documentation</a>.<br/>
    /// NOTE: Throws <c>InvalidOperationException</c> if the table is not yet <c>Active</c>. It is recommended to ensure the Table is prepared via <c>VerifyTableAsync</c> or <c>VerifyOrCreateTableAsync</c> to guard against the potential for this state.
    /// </summary>
    /// <param name="throughput">Throughput configuration to use for the table. Always applied via either <c>CreateTable</c> or <c>UpdateTable</c>.</param>
    /// <param name="streaming">Optional streaming configuration to apply for the table. Default (if creating): Disabled. Default: (if existing) do not change.</param>
    /// <param name="custom">Callback to post-process the <c>UpdateTableRequest</c>. <c>UpdateTable</c> is inhibited if it returns <c>false</c> and no other configuration requires a change.</param>
    /// <param name="currentTableDescription">Current table configuration, if known. Retrieved via <c>DescribeTable</c> if not supplied.</param>
    /// <param name="ct">Task cancellation token.</param>
    member _.UpdateTableIfRequiredAsync
        (
            ?throughput: Throughput,
            ?streaming,
            ?custom,
            ?currentTableDescription,
            ?ct: CancellationToken
        ) : Task<TableDescription> =
        task {
            let! tableDescription = task {
                match currentTableDescription with
                | Some d -> return d
                | None ->
                    match! Provisioning.tryDescribe (client, tableName, defaultArg ct CancellationToken.None) with
                    | Some d -> return d
                    | None ->
                        return
                            invalidOp
                                "Table is not currently Active. Please use VerifyTableAsync or VerifyOrCreateTableAsync to guard against this state."
            }
            match UpdateTableRequest.createIfRequired tableName tableDescription throughput streaming custom with
            | None -> return tableDescription
            | Some request -> return! UpdateTableRequest.execute client request (defaultArg ct CancellationToken.None)
        }

    /// <summary>Creates a new `Transaction`, using the DynamoDB client configured for this `TableContext`</summary>
    member _.CreateTransaction() = Transaction(client)

/// <summary>
///    Represents a transactional set of operations to be applied atomically to an arbitrary number of DynamoDB tables.
/// </summary>
/// <param name="client">DynamoDB client instance</param>
/// <param name="metricsCollector">Function to receive request metrics.</param>
and Transaction(client: IAmazonDynamoDB) =
    let transactionItems = ResizeArray<TransactWriteItem>()

    let returnConsumedCapacity () =
        if Meter.isEnabled () then
            ReturnConsumedCapacity.TOTAL
        else
            ReturnConsumedCapacity.NONE

    /// <summary>
    ///    Adds a Put operation to the transaction.
    /// </summary>
    /// <param name="tableContext">Table context to operate on.</param>
    /// <param name="item">Item to be put.</param>
    /// <param name="precondition">Optional precondition expression.</param>
    member _.Put<'TRecord>(tableContext: TableContext<'TRecord>, item: 'TRecord, ?precondition: ConditionExpression<'TRecord>) =
        let req = Put(TableName = tableContext.TableName, Item = tableContext.Template.ToAttributeValues item)
        match precondition with
        | None -> ()
        | Some cond ->
            let writer = AttributeWriter()
            req.ConditionExpression <- cond.Conditional.Write writer
            req.ExpressionAttributeNames <- writer.Names
            req.ExpressionAttributeValues <- writer.Values
        transactionItems.Add(TransactWriteItem(Put = req))

    /// <summary>
    ///   Adds a ConditionCheck operation to the transaction.
    /// </summary>
    /// <param name="tableContext">Table context to operate on.</param>
    /// <param name="key">Key of item to check.</param>
    /// <param name="condition">Condition to check.</param>
    member _.Check(tableContext: TableContext<'TRecord>, key: TableKey, condition: ConditionExpression<'TRecord>) =
        let req = ConditionCheck(TableName = tableContext.TableName, Key = tableContext.Template.ToAttributeValues key)
        let writer = AttributeWriter()
        req.ConditionExpression <- condition.Conditional.Write writer
        req.ExpressionAttributeNames <- writer.Names
        req.ExpressionAttributeValues <- writer.Values
        transactionItems.Add(TransactWriteItem(ConditionCheck = req))

    /// <summary>
    ///   Adds an Update operation to the transaction.
    /// </summary>
    /// <param name="tableContext">Table context to operate on.</param>
    /// <param name="key">Key of item to update.</param>
    /// <param name="updater">Update expression.</param>
    /// <param name="precondition">Optional precondition expression.</param>
    member _.Update
        (
            tableContext: TableContext<'TRecord>,
            key: TableKey,
            updater: UpdateExpression<'TRecord>,
            ?precondition: ConditionExpression<'TRecord>

        ) =
        let req = Update(TableName = tableContext.TableName, Key = tableContext.Template.ToAttributeValues key)
        let writer = AttributeWriter()
        req.UpdateExpression <- updater.UpdateOps.Write writer
        precondition |> Option.iter (fun cond -> req.ConditionExpression <- cond.Conditional.Write writer)

        req.ExpressionAttributeNames <- writer.Names
        req.ExpressionAttributeValues <- writer.Values
        transactionItems.Add(TransactWriteItem(Update = req))

    /// <summary>
    ///  Adds a Delete operation to the transaction.
    /// </summary>
    /// <param name="tableContext">Table context to operate on.</param>
    /// <param name="key">Key of item to delete.</param>
    /// <param name="precondition">Optional precondition expression.</param>
    member _.Delete(tableContext: TableContext<'TRecord>, key: TableKey, ?precondition: ConditionExpression<'TRecord>) =
        let req = Delete(TableName = tableContext.TableName, Key = tableContext.Template.ToAttributeValues key)
        match precondition with
        | None -> ()
        | Some cond ->
            let writer = AttributeWriter()
            req.ConditionExpression <- cond.Conditional.Write writer
            req.ExpressionAttributeNames <- writer.Names
            req.ExpressionAttributeValues <- writer.Values
        transactionItems.Add(TransactWriteItem(Delete = req))

    /// <summary>
    ///     Atomically applies a set of 1-100 operations to the table.<br/>
    ///     NOTE requests are charged at twice the normal rate in Write Capacity Units.
    ///     See the DynamoDB <a href="https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_TransactWriteItems.html"><c>TransactWriteItems</c> API documentation</a> for full details of semantics and charges.<br/>
    /// </summary>
    /// <param name="clientRequestToken">The <c>ClientRequestToken</c> to supply as an idempotency key (10 minute window).</param>
    /// <param name="ct">Task cancellation token.</param>
    member _.TransactWriteItems(?clientRequestToken, ?ct: CancellationToken) : Task<unit> = task {
        if transactionItems.Count = 0 || transactionItems.Count > 100 then
            raise
            <| System.ArgumentOutOfRangeException(nameof transactionItems, "must be between 1 and 100 items.")
        let req = TransactWriteItemsRequest(ReturnConsumedCapacity = returnConsumedCapacity (), TransactItems = transactionItems)
        clientRequestToken |> Option.iter (fun x -> req.ClientRequestToken <- x)

        let! response =
            client.TransactWriteItemsAsync(req, defaultArg ct CancellationToken.None)

        if response.ConsumedCapacity <> null then
            response.ConsumedCapacity |> Seq.iter (fun c -> Meter.recordConsumedCapacity "TransactWriteItems" c)
    }

/// <summary>
/// Sync-over-Async helpers that can be opted-into when working in scripting scenarios.
/// For normal usage, the <c>Async</c> versions of any given API is recommended, in order to ensure one
/// implements correct handling of the intrinsic asynchronous nature of the underlying interface
/// </summary>
module Scripting =

    /// Factory methods for scripting scenarios
    type TableContext internal () =

        /// <summary>
        /// Creates a DynamoDB client instance for the specified F# record type, client and table name.<br/>
        /// Validates the table exists, and has the correct schema as per <c>VerifyTableAsync</c>.<br/>
        /// See other overload for <c>VerifyOrCreateTableAsync</c> semantics.
        /// </summary>
        /// <param name="client">DynamoDB client instance.</param>
        /// <param name="tableName">Table name to target.</param>
        static member Initialize<'TRecord>(client: IAmazonDynamoDB, tableName: string) : TableContext<'TRecord> =
            let context = TableContext<'TRecord>(client, tableName)
            context.VerifyTableAsync() |> Task.RunSynchronously
            context

        /// Creates a DynamoDB client instance for the specified F# record type, client and table name.<br/>
        /// Either validates the table exists and has the correct schema, or creates a fresh one, as per <c>VerifyOrCreateTableAsync</c>.<br/>
        /// See other overload for <c>VerifyTableAsync</c> semantics.
        /// <param name="client">DynamoDB client instance.</param>
        /// <param name="tableName">Table name to target.</param>
        /// <param name="throughput">Throughput to configure if the Table does not yet exist.</param>
        static member Initialize<'TRecord>(client: IAmazonDynamoDB, tableName: string, throughput) : TableContext<'TRecord> =
            let context = TableContext<'TRecord>(client, tableName)
            context.VerifyOrCreateTableAsync(throughput) |> Task.RunSynchronously |> ignore
            context

    type TableContext<'TRecord> with

        /// <summary>
        ///     Puts a record item in the table.
        /// </summary>
        /// <param name="item">Item to be written.</param>
        /// <param name="precondition">Precondition to satisfy where item already exists. Use <c>Precondition.CheckFailed</c> to identify Precondition Check failures.</param>
        member t.PutItem(item: 'TRecord, ?precondition: ConditionExpression<'TRecord>) =
            t.PutItemAsync(item, ?precondition = precondition) |> Task.RunSynchronously

        /// <summary>
        ///     Puts a record item in the table.
        /// </summary>
        /// <param name="item">Item to be written.</param>
        /// <param name="precondition">Precondition to satisfy where item already exists. Use <c>Precondition.CheckFailed</c> to identify Precondition Check failures.</param>
        member t.PutItem(item: 'TRecord, precondition: Expr<'TRecord -> bool>) = t.PutItemAsync(item, precondition) |> Task.RunSynchronously


        /// <summary>
        ///     Puts a collection of items to the table as a batch write operation.
        ///     At most 25 items can be written in a single batch write operation.
        /// </summary>
        /// <returns>Any unprocessed items due to throttling.</returns>
        /// <param name="items">Items to be written.</param>
        member t.BatchPutItems(items: seq<'TRecord>) = t.BatchPutItemsAsync(items) |> Task.RunSynchronously


        /// <summary>
        ///     Updates item with supplied key using provided update expression.
        /// </summary>
        /// <param name="key">Key of item to be updated.</param>
        /// <param name="updater">Table update expression.</param>
        /// <param name="precondition">Precondition to satisfy where item already exists. Use <c>Precondition.CheckFailed</c> to identify Precondition Check failures.</param>
        /// <param name="returnLatest">Specifies the operation should return the latest (true) or older (false) version of the item. Defaults to latest.</param>
        member t.UpdateItem
            (
                key: TableKey,
                updater: UpdateExpression<'TRecord>,
                ?precondition: ConditionExpression<'TRecord>,
                ?returnLatest: bool
            ) =
            t.UpdateItemAsync(key, updater, ?precondition = precondition, ?returnLatest = returnLatest)
            |> Task.RunSynchronously

        /// <summary>
        ///     Updates item with supplied key using provided record update expression.
        /// </summary>
        /// <param name="key">Key of item to be updated.</param>
        /// <param name="updater">Table update expression.</param>
        /// <param name="precondition">Precondition to satisfy where item already exists. Use <c>Precondition.CheckFailed</c> to identify Precondition Check failures.</param>
        /// <param name="returnLatest">Specifies the operation should return the latest (true) or older (false) version of the item. Defaults to latest.</param>
        member t.UpdateItem
            (
                key: TableKey,
                updater: Expr<'TRecord -> 'TRecord>,
                ?precondition: Expr<'TRecord -> bool>,
                ?returnLatest: bool
            ) =
            t.UpdateItemAsync(key, updater, ?precondition = precondition, ?returnLatest = returnLatest)
            |> Task.RunSynchronously

        /// <summary>
        ///     Updates item with supplied key using provided record update operation.
        /// </summary>
        /// <param name="key">Key of item to be updated.</param>
        /// <param name="updater">Table update expression.</param>
        /// <param name="precondition">Precondition to satisfy where item already exists. Use <c>Precondition.CheckFailed</c> to identify Precondition Check failures.</param>
        /// <param name="returnLatest">Specifies the operation should return the latest (true) or older (false) version of the item. Defaults to latest.</param>
        member t.UpdateItem
            (
                key: TableKey,
                updater: Expr<'TRecord -> UpdateOp>,
                ?precondition: Expr<'TRecord -> bool>,
                ?returnLatest: bool
            ) =
            t.UpdateItemAsync(key, updater, ?precondition = precondition, ?returnLatest = returnLatest)
            |> Task.RunSynchronously


        /// <summary>
        ///     Checks whether item of supplied key exists in table.
        /// </summary>
        /// <param name="key">Key to be checked.</param>
        member t.ContainsKey(key: TableKey) = t.ContainsKeyAsync(key) |> Task.RunSynchronously

        /// <summary>
        ///     Fetches item of given key from table.
        /// </summary>
        /// <param name="key">Key of item to be fetched.</param>
        member r.TryGetItem(key: TableKey) = r.TryGetItemAsync(key) |> Task.RunSynchronously

        /// <summary>
        ///     Fetches item of given key from table.
        ///     Uses supplied projection expression to narrow downloaded attributes.
        ///     Projection type must be a tuple of zero or more non-conflicting properties.
        /// </summary>
        /// <param name="key">Key of item to be fetched.</param>
        /// <param name="projection">Projection expression to be applied to item.</param>
        member t.TryGetItemProjected(key: TableKey, projection: ProjectionExpression<'TRecord, 'TProjection>) : 'TProjection option =
            t.TryGetItemProjectedAsync(key, projection) |> Task.RunSynchronously

        /// <summary>
        ///     Fetches item of given key from table.
        ///     Uses supplied projection expression to narrow downloaded attributes.
        ///     Projection type must be a tuple of zero or more non-conflicting properties.
        /// </summary>
        /// <param name="key">Key of item to be fetched.</param>
        /// <param name="projection">Projection expression to be applied to item.</param>
        member t.TryGetItemProjected(key: TableKey, projection: Expr<'TRecord -> 'TProjection>) : 'TProjection option =
            t.TryGetItemProjected(key, t.Template.PrecomputeProjectionExpr projection)


        /// <summary>
        ///     Performs a batch fetch of items with supplied keys.
        /// </summary>
        /// <param name="keys">Keys of items to be fetched.</param>
        /// <param name="consistentRead">Perform consistent read. Defaults to false.</param>
        member t.BatchGetItems(keys: seq<TableKey>, ?consistentRead: bool) =
            t.BatchGetItemsAsync(keys, ?consistentRead = consistentRead) |> Task.RunSynchronously


        /// <summary>
        ///     Asynchronously performs a batch fetch of items with supplied keys.
        /// </summary>
        /// <param name="keys">Keys of items to be fetched.</param>
        /// <param name="projection">Projection expression to be applied to item.</param>
        /// <param name="consistentRead">Perform consistent read. Defaults to false.</param>
        member t.BatchGetItemsProjected<'TProjection>
            (
                keys: seq<TableKey>,
                projection: ProjectionExpression<'TRecord, 'TProjection>,
                ?consistentRead: bool
            ) : 'TProjection[] =
            t.BatchGetItemsProjectedAsync(keys, projection, ?consistentRead = consistentRead)
            |> Task.RunSynchronously


        /// <summary>
        ///     Asynchronously performs a batch fetch of items with supplied keys.
        /// </summary>
        /// <param name="keys">Keys of items to be fetched.</param>
        /// <param name="projection">Projection expression to be applied to item.</param>
        /// <param name="consistentRead">Perform consistent read. Defaults to false.</param>
        member t.BatchGetItemsProjected<'TProjection>
            (
                keys: seq<TableKey>,
                projection: Expr<'TRecord -> 'TProjection>,
                ?consistentRead: bool
            ) : 'TProjection[] =
            t.BatchGetItemsProjectedAsync(keys, projection, ?consistentRead = consistentRead)
            |> Task.RunSynchronously

        /// <summary>Deletes item of given key from table.</summary>
        /// <param name="key">Key of item to be deleted.</param>
        /// <param name="precondition">Precondition to satisfy where item exists. Use <c>Precondition.CheckFailed</c> to identify Precondition Check failures.</param>
        member t.DeleteItem(key: TableKey, ?precondition: ConditionExpression<'TRecord>) =
            t.DeleteItemAsync(key, ?precondition = precondition) |> Task.RunSynchronously

        /// <summary>
        ///     Deletes item of given key from table.
        /// </summary>
        /// <param name="key">Key of item to be deleted.</param>
        /// <param name="precondition">Precondition to satisfy where item exists. Use <c>Precondition.CheckFailed</c> to identify Precondition Check failures.</param>
        member t.DeleteItem(key: TableKey, precondition: Expr<'TRecord -> bool>) =
            t.DeleteItemAsync(key, precondition) |> Task.RunSynchronously


        /// <summary>
        ///     Performs batch delete operation on items of given keys.
        /// </summary>
        /// <returns>Any unprocessed keys due to throttling.</returns>
        /// <param name="keys">Keys of items to be deleted.</param>
        member t.BatchDeleteItems(keys: seq<TableKey>) = t.BatchDeleteItemsAsync(keys) |> Task.RunSynchronously


        /// <summary>
        ///     Queries table with given condition expressions.
        /// </summary>
        /// <param name="keyCondition">Key condition expression.</param>
        /// <param name="filterCondition">Filter condition expression.</param>
        /// <param name="limit">Maximum number of items to evaluate.</param>
        /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
        /// <param name="scanIndexForward">Specifies the order in which to evaluate results. Either ascending (true) or descending (false).</param>
        member t.Query
            (
                keyCondition: ConditionExpression<'TRecord>,
                ?filterCondition: ConditionExpression<'TRecord>,
                ?limit: int,
                ?consistentRead: bool,
                ?scanIndexForward: bool
            ) : 'TRecord[] =
            t.QueryAsync(
                keyCondition,
                ?filterCondition = filterCondition,
                ?limit = limit,
                ?consistentRead = consistentRead,
                ?scanIndexForward = scanIndexForward
            )
            |> AsyncEnumerable.toArrayAsync
            |> Task.RunSynchronously

        /// <summary>
        ///     Queries table with given condition expressions.
        /// </summary>
        /// <param name="keyCondition">Key condition expression.</param>
        /// <param name="filterCondition">Filter condition expression.</param>
        /// <param name="limit">Maximum number of items to evaluate.</param>
        /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
        /// <param name="scanIndexForward">Specifies the order in which to evaluate results. Either ascending (true) or descending (false).</param>
        member t.Query
            (
                keyCondition: Expr<'TRecord -> bool>,
                ?filterCondition: Expr<'TRecord -> bool>,
                ?limit: int,
                ?consistentRead: bool,
                ?scanIndexForward: bool
            ) : 'TRecord[] =
            t.QueryAsync(
                keyCondition,
                ?filterCondition = filterCondition,
                ?limit = limit,
                ?consistentRead = consistentRead,
                ?scanIndexForward = scanIndexForward
            )
            |> AsyncEnumerable.toArrayAsync
            |> Task.RunSynchronously


        /// <summary>
        ///     Queries table with given condition expressions.
        ///     Uses supplied projection expression to narrow downloaded attributes.
        ///     Projection type must be a tuple of zero or more non-conflicting properties.
        /// </summary>
        /// <param name="keyCondition">Key condition expression.</param>
        /// <param name="projection">Projection expression.</param>
        /// <param name="filterCondition">Filter condition expression.</param>
        /// <param name="limit">Maximum number of items to evaluate.</param>
        /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
        /// <param name="scanIndexForward">Specifies the order in which to evaluate results. Either ascending (true) or descending (false).</param>
        member t.QueryProjected<'TProjection>
            (
                keyCondition: ConditionExpression<'TRecord>,
                projection: ProjectionExpression<'TRecord, 'TProjection>,
                ?filterCondition: ConditionExpression<'TRecord>,
                ?limit: int,
                ?consistentRead: bool,
                ?scanIndexForward: bool
            ) : 'TProjection[] =
            t.QueryProjectedAsync(
                keyCondition,
                projection,
                ?filterCondition = filterCondition,
                ?limit = limit,
                ?consistentRead = consistentRead,
                ?scanIndexForward = scanIndexForward
            )
            |> AsyncEnumerable.toArrayAsync
            |> Task.RunSynchronously

        /// <summary>
        ///     Queries table with given condition expressions.
        ///     Uses supplied projection expression to narrow downloaded attributes.
        ///     Projection type must be a tuple of zero or more non-conflicting properties.
        /// </summary>
        /// <param name="keyCondition">Key condition expression.</param>
        /// <param name="projection">Projection expression.</param>
        /// <param name="filterCondition">Filter condition expression.</param>
        /// <param name="limit">Maximum number of items to evaluate.</param>
        /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
        /// <param name="scanIndexForward">Specifies the order in which to evaluate results. Either ascending (true) or descending (false).</param>
        member t.QueryProjected<'TProjection>
            (
                keyCondition: Expr<'TRecord -> bool>,
                projection: Expr<'TRecord -> 'TProjection>,
                ?filterCondition: Expr<'TRecord -> bool>,
                ?limit: int,
                ?consistentRead: bool,
                ?scanIndexForward: bool
            ) : 'TProjection[] =
            t.QueryProjectedAsync(
                keyCondition,
                projection,
                ?filterCondition = filterCondition,
                ?limit = limit,
                ?consistentRead = consistentRead,
                ?scanIndexForward = scanIndexForward
            )
            |> AsyncEnumerable.toArrayAsync
            |> Task.RunSynchronously


        /// <summary>
        ///     Queries table with given condition expressions.
        /// </summary>
        /// <param name="keyCondition">Key condition expression.</param>
        /// <param name="filterCondition">Filter condition expression.</param>
        /// <param name="limit">Maximum number of items per page - DynamoDB default is used if not specified.</param>
        /// <param name="continuationToken">ContinuationToken from the previous page.</param>
        /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
        /// <param name="scanIndexForward">Specifies the order in which to evaluate results. Either ascending (true) or descending (false).</param>
        member t.QueryPaginated
            (
                keyCondition: ConditionExpression<'TRecord>,
                ?filterCondition: ConditionExpression<'TRecord>,
                ?limit: int,
                ?continuationToken: string,
                ?consistentRead: bool,
                ?scanIndexForward: bool
            ) : PaginatedResult<'TRecord> =
            t.QueryPaginatedAsync(
                keyCondition,
                ?filterCondition = filterCondition,
                ?limit = limit,
                ?continuationToken = continuationToken,
                ?consistentRead = consistentRead,
                ?scanIndexForward = scanIndexForward
            )
            |> Task.RunSynchronously

        /// <summary>
        ///     Queries table with given condition expressions.
        /// </summary>
        /// <param name="keyCondition">Key condition expression.</param>
        /// <param name="filterCondition">Filter condition expression.</param>
        /// <param name="limit">Maximum number of items per page - DynamoDB default is used if not specified.</param>
        /// <param name="continuationToken">ContinuationToken from the previous page.</param>
        /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
        /// <param name="scanIndexForward">Specifies the order in which to evaluate results. Either ascending (true) or descending (false).</param>
        member t.QueryPaginated
            (
                keyCondition: Expr<'TRecord -> bool>,
                ?filterCondition: Expr<'TRecord -> bool>,
                ?limit: int,
                ?continuationToken: string,
                ?consistentRead: bool,
                ?scanIndexForward: bool
            ) : PaginatedResult<'TRecord> =
            t.QueryPaginatedAsync(
                keyCondition,
                ?filterCondition = filterCondition,
                ?limit = limit,
                ?continuationToken = continuationToken,
                ?consistentRead = consistentRead,
                ?scanIndexForward = scanIndexForward
            )
            |> Task.RunSynchronously


        /// <summary>
        ///     Queries table with given condition expressions.
        ///     Uses supplied projection expression to narrow downloaded attributes.
        ///     Projection type must be a tuple of zero or more non-conflicting properties.
        /// </summary>
        /// <param name="keyCondition">Key condition expression.</param>
        /// <param name="projection">Projection expression.</param>
        /// <param name="filterCondition">Filter condition expression.</param>
        /// <param name="limit">Maximum number of items per page - DynamoDB default is used if not specified.</param>
        /// <param name="continuationToken">ContinuationToken from the previous page.</param>
        /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
        /// <param name="scanIndexForward">Specifies the order in which to evaluate results. Either ascending (true) or descending (false).</param>
        member t.QueryProjectedPaginated<'TProjection>
            (
                keyCondition: ConditionExpression<'TRecord>,
                projection: ProjectionExpression<'TRecord, 'TProjection>,
                ?filterCondition: ConditionExpression<'TRecord>,
                ?limit: int,
                ?continuationToken: string,
                ?consistentRead: bool,
                ?scanIndexForward: bool
            ) : PaginatedResult<'TProjection> =
            t.QueryProjectedPaginatedAsync(
                keyCondition,
                projection,
                ?filterCondition = filterCondition,
                ?limit = limit,
                ?continuationToken = continuationToken,
                ?consistentRead = consistentRead,
                ?scanIndexForward = scanIndexForward
            )
            |> Task.RunSynchronously

        /// <summary>
        ///     Queries table with given condition expressions.
        ///     Uses supplied projection expression to narrow downloaded attributes.
        ///     Projection type must be a tuple of zero or more non-conflicting properties.
        /// </summary>
        /// <param name="keyCondition">Key condition expression.</param>
        /// <param name="projection">Projection expression.</param>
        /// <param name="filterCondition">Filter condition expression.</param>
        /// <param name="limit">Maximum number of items per page - DynamoDB default is used if not specified.</param>
        /// <param name="continuationToken">ContinuationToken from the previous page.</param>
        /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
        /// <param name="scanIndexForward">Specifies the order in which to evaluate results. Either ascending (true) or descending (false).</param>
        member t.QueryProjectedPaginated<'TProjection>
            (
                keyCondition: Expr<'TRecord -> bool>,
                projection: Expr<'TRecord -> 'TProjection>,
                ?filterCondition: Expr<'TRecord -> bool>,
                ?limit: int,
                ?continuationToken: string,
                ?consistentRead: bool,
                ?scanIndexForward: bool
            ) : PaginatedResult<'TProjection> =
            t.QueryProjectedPaginatedAsync(
                keyCondition,
                projection,
                ?filterCondition = filterCondition,
                ?limit = limit,
                ?continuationToken = continuationToken,
                ?consistentRead = consistentRead,
                ?scanIndexForward = scanIndexForward
            )
            |> Task.RunSynchronously


        /// <summary>
        ///     Scans table with given condition expressions.
        /// </summary>
        /// <param name="filterCondition">Filter condition expression.</param>
        /// <param name="limit">Maximum number of items to evaluate.</param>
        /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
        member t.Scan(?filterCondition: ConditionExpression<'TRecord>, ?limit: int, ?consistentRead: bool) : 'TRecord[] =
            t.ScanAsync(?filterCondition = filterCondition, ?limit = limit, ?consistentRead = consistentRead)
            |> AsyncEnumerable.toArrayAsync
            |> Task.RunSynchronously

        /// <summary>
        ///     Scans table with given condition expressions.
        /// </summary>
        /// <param name="filterCondition">Filter condition expression.</param>
        /// <param name="limit">Maximum number of items to evaluate.</param>
        /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
        member t.Scan(filterCondition: Expr<'TRecord -> bool>, ?limit: int, ?consistentRead: bool) : 'TRecord[] =
            t.ScanAsync(filterCondition, ?limit = limit, ?consistentRead = consistentRead)
            |> AsyncEnumerable.toArrayAsync
            |> Task.RunSynchronously


        /// <summary>
        ///     Scans table with given condition expressions.
        ///     Uses supplied projection expression to narrow downloaded attributes.
        ///     Projection type must be a tuple of zero or more non-conflicting properties.
        /// </summary>
        /// <param name="projection">Projection expression.</param>
        /// <param name="filterCondition">Filter condition expression.</param>
        /// <param name="limit">Maximum number of items to evaluate.</param>
        /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
        member t.ScanProjected<'TProjection>
            (
                projection: ProjectionExpression<'TRecord, 'TProjection>,
                ?filterCondition: ConditionExpression<'TRecord>,
                ?limit: int,
                ?consistentRead: bool
            ) : 'TProjection[] =
            t.ScanProjectedAsync(projection, ?filterCondition = filterCondition, ?limit = limit, ?consistentRead = consistentRead)
            |> AsyncEnumerable.toArrayAsync
            |> Task.RunSynchronously

        /// <summary>
        ///     Scans table with given condition expressions.
        ///     Uses supplied projection expression to narrow downloaded attributes.
        ///     Projection type must be a tuple of zero or more non-conflicting properties.
        /// </summary>
        /// <param name="projection">Projection expression.</param>
        /// <param name="filterCondition">Filter condition expression.</param>
        /// <param name="limit">Maximum number of items to evaluate.</param>
        /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
        member t.ScanProjected<'TProjection>
            (
                projection: Expr<'TRecord -> 'TProjection>,
                ?filterCondition: Expr<'TRecord -> bool>,
                ?limit: int,
                ?consistentRead: bool
            ) : 'TProjection[] =
            t.ScanProjectedAsync(projection, ?filterCondition = filterCondition, ?limit = limit, ?consistentRead = consistentRead)
            |> AsyncEnumerable.toArrayAsync
            |> Task.RunSynchronously

        /// <summary>
        ///     Scans table with given condition expressions.
        /// </summary>
        /// <param name="filterCondition">Filter condition expression.</param>
        /// <param name="limit">Maximum number of items per page - DynamoDB default is used if not specified.</param>
        /// <param name="continuationToken">ContinuationToken from the previous page.</param>
        /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
        member t.ScanPaginated
            (
                ?filterCondition: ConditionExpression<'TRecord>,
                ?limit: int,
                ?continuationToken: string,
                ?consistentRead: bool
            ) : PaginatedResult<'TRecord> =
            t.ScanPaginatedAsync(
                ?filterCondition = filterCondition,
                ?limit = limit,
                ?continuationToken = continuationToken,
                ?consistentRead = consistentRead
            )
            |> Task.RunSynchronously


        /// <summary>
        ///     Scans table with given condition expressions.
        /// </summary>
        /// <param name="filterCondition">Filter condition expression.</param>
        /// <param name="limit">Maximum number of items per page - DynamoDB default is used if not specified.</param>
        /// <param name="continuationToken">ContinuationToken from the previous page.</param>
        /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
        member t.ScanPaginated
            (
                filterCondition: Expr<'TRecord -> bool>,
                ?limit: int,
                ?continuationToken: string,
                ?consistentRead: bool
            ) : PaginatedResult<'TRecord> =
            t.ScanPaginatedAsync(filterCondition, ?limit = limit, ?continuationToken = continuationToken, ?consistentRead = consistentRead)
            |> Task.RunSynchronously


        /// <summary>
        ///     Scans table with given condition expressions.
        ///     Uses supplied projection expression to narrow downloaded attributes.
        ///     Projection type must be a tuple of zero or more non-conflicting properties.
        /// </summary>
        /// <param name="projection">Projection expression.</param>
        /// <param name="filterCondition">Filter condition expression.</param>
        /// <param name="limit">Maximum number of items per page - DynamoDB default is used if not specified.</param>
        /// <param name="continuationToken">ContinuationToken from the previous page.</param>
        /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
        member t.ScanProjectedPaginated<'TProjection>
            (
                projection: ProjectionExpression<'TRecord, 'TProjection>,
                ?filterCondition: ConditionExpression<'TRecord>,
                ?limit: int,
                ?continuationToken: string,
                ?consistentRead: bool
            ) : PaginatedResult<'TProjection> =
            t.ScanProjectedPaginatedAsync(
                projection,
                ?filterCondition = filterCondition,
                ?limit = limit,
                ?continuationToken = continuationToken,
                ?consistentRead = consistentRead
            )
            |> Task.RunSynchronously

        /// <summary>
        ///     Scans table with given condition expressions.
        ///     Uses supplied projection expression to narrow downloaded attributes.
        ///     Projection type must be a tuple of zero or more non-conflicting properties.
        /// </summary>
        /// <param name="projection">Projection expression.</param>
        /// <param name="filterCondition">Filter condition expression.</param>
        /// <param name="limit">Maximum number of items per page - DynamoDB default is used if not specified.</param>
        /// <param name="continuationToken">ContinuationToken from the previous page.</param>
        /// <param name="consistentRead">Specify whether to perform consistent read operation.</param>
        member t.ScanProjectedPaginated<'TProjection>
            (
                projection: Expr<'TRecord -> 'TProjection>,
                ?filterCondition: Expr<'TRecord -> bool>,
                ?limit: int,
                ?continuationToken: string,
                ?consistentRead: bool
            ) : PaginatedResult<'TProjection> =
            t.ScanProjectedPaginatedAsync(
                projection,
                ?filterCondition = filterCondition,
                ?limit = limit,
                ?continuationToken = continuationToken,
                ?consistentRead = consistentRead
            )
            |> Task.RunSynchronously

        /// <summary>
        /// Adjusts the Table's configuration via <c>UpdateTable</c> if the <c>throughput</c> or <c>streaming</c> are not as specified.<br/>
        /// See <c>UpdateTableIfRequiredAsync</c> for details.
        /// </summary>
        /// <param name="throughput">Throughput configuration to use for the table.</param>
        /// <param name="streaming">Optional streaming configuration to apply for the table. Default: do not change.</param>
        /// <param name="custom">Callback to post-process the <c>UpdateTableRequest</c>. <c>UpdateTable</c> is inhibited if it returns <c>false</c> and no other configuration requires a change.</param>
        /// <param name="currentTableDescription">Current table configuration, if known. Retrieved via <c>DescribeTable</c> if not supplied.</param>
        member t.UpdateTableIfRequired(?throughput: Throughput, ?streaming, ?custom, ?currentTableDescription) : TableDescription =
            t.UpdateTableIfRequiredAsync(
                ?throughput = throughput,
                ?streaming = streaming,
                ?custom = custom,
                ?currentTableDescription = currentTableDescription
            )
            |> Task.RunSynchronously


/// Helpers for working with <c>Transaction</c>
module Transaction =
    /// <summary>Exception filter to identify whether a <c>TransactWriteItems</c> call has failed due to
    /// one or more of the supplied <c>precondition</c> checks failing.</summary>
    let (|TransactionCanceledConditionalCheckFailed|_|): exn -> unit option =
        function
        | :? TransactionCanceledException as e when e.CancellationReasons.Exists(fun x -> x.Code = "ConditionalCheckFailed") -> Some()
        | _ -> None
