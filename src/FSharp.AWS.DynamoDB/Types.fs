namespace FSharp.AWS.DynamoDB

open System

open Amazon.DynamoDBv2

/// Declares that the carrying property contains the HashKey
/// for the record instance. Property type must be of type
/// string, number or byte array.
[<Sealed; AttributeUsage(AttributeTargets.Property, AllowMultiple = false)>]
type HashKeyAttribute() =
    inherit Attribute()

/// Declares that the carrying property contains the RangeKey
/// for the record instance. Property type must be of type
/// string, number or byte array.
[<Sealed; AttributeUsage(AttributeTargets.Property, AllowMultiple = false)>]
type RangeKeyAttribute() =
    inherit Attribute()

/// Declares that the carrying property should contain the HashKey
/// for a global secondary index.
[<Sealed; AttributeUsage(AttributeTargets.Property, AllowMultiple = true)>]
type GlobalSecondaryHashKeyAttribute(indexName: string) =
    inherit Attribute()
    member _.IndexName = indexName

/// Declares that the carrying property should contain the RangeKey
/// for a global secondary index.
[<Sealed; AttributeUsage(AttributeTargets.Property, AllowMultiple = true)>]
type GlobalSecondaryRangeKeyAttribute(indexName: string) =
    inherit Attribute()
    member _.IndexName = indexName

/// Declares the carrying property as local secondary index
/// in the table schema.
[<Sealed; AttributeUsage(AttributeTargets.Property, AllowMultiple = false)>]
type LocalSecondaryIndexAttribute private (indexName: string option) =
    inherit Attribute()
    new() = LocalSecondaryIndexAttribute(None)
    new(indexName: string) = LocalSecondaryIndexAttribute(Some indexName)
    member internal _.IndexName = indexName

/// Declares a constant HashKey attribute for the given record.
/// Records carrying this attribute should specify a RangeKey field.
[<Sealed; AttributeUsage(AttributeTargets.Class, AllowMultiple = false)>]
type ConstantHashKeyAttribute(name: string, hashkey: obj) =
    inherit Attribute()
    do
        if name = null then
            nullArg (nameof name)
        if hashkey = null then
            nullArg (nameof hashkey)

    member _.Name = name
    member _.HashKey = hashkey
    member _.HashKeyType = hashkey.GetType()

/// Declares a constant RangeKey attribute for the given record.
/// Records carrying this attribute should specify a HashKey field.
[<Sealed; AttributeUsage(AttributeTargets.Class, AllowMultiple = false)>]
type ConstantRangeKeyAttribute(name: string, rangeKey: obj) =
    inherit Attribute()
    do
        if name = null then
            nullArg (nameof name)
        if rangeKey = null then
            nullArg (nameof rangeKey)

    member _.Name = name
    member _.RangeKey = rangeKey
    member _.HashKeyType = rangeKey.GetType()

/// Declares that annotated property should be represented
/// as string in the DynamoDB table. Only applies to
[<Sealed; AttributeUsage(AttributeTargets.Property, AllowMultiple = false)>]
type StringRepresentationAttribute() =
    inherit Attribute()

/// Specify a custom DynamoDB attribute name for the given record field.
[<AttributeUsage(AttributeTargets.Property, AllowMultiple = false)>]
type CustomNameAttribute(name: string) =
    inherit Attribute()
    do
        if name = null then
            nullArg (nameof name)
    member _.Name = name

/// Specifies that record deserialization should fail if not corresponding attribute
/// was fetched from the table.
[<AttributeUsage(AttributeTargets.Property ||| AttributeTargets.Class)>]
type NoDefaultValueAttribute() =
    inherit Attribute()

/// Declares the property as the table's Time To Live attribute; items are deleted by DynamoDB some time after it passes.
/// Must be a top-level DateTimeOffset, int64 (epoch seconds) or an option of either. DateTimeOffset values are
/// stored as epoch seconds (losing sub-second precision and offset), and values stored as ISO strings are still read.
[<Sealed; AttributeUsage(AttributeTargets.Property, AllowMultiple = false)>]
type TimeToLiveAttribute() =
    inherit Attribute()

/// Declares that the given property should be serialized using the given
/// Serialization/Deserialization methods before being uploaded to the table.
type internal IPropertySerializer =
    abstract PickleType: Type
    abstract Serialize: value: 'T -> obj
    abstract Deserialize: pickle: obj -> 'T

/// Declares that the given property should be serialized using the given
/// Serialization/Deserialization methods before being uploaded to the table.
[<AbstractClass; AttributeUsage(AttributeTargets.Property, AllowMultiple = false)>]
type PropertySerializerAttribute<'PickleType>() =
    inherit Attribute()
    /// Serializes a value to the given pickle type
    abstract Serialize: 'T -> 'PickleType
    /// Deserializes a value from the given pickle type
    abstract Deserialize: 'PickleType -> 'T

    interface IPropertySerializer with
        member _.PickleType = typeof<'PickleType>
        member x.Serialize value = x.Serialize value :> obj
        member x.Deserialize pickle = x.Deserialize(pickle :?> 'PickleType)

/// Metadata on a table key attribute
[<NoComparison>]
type KeyAttributeSchema = { AttributeName: string; KeyType: ScalarAttributeType }

/// Identifies type of DynamoDB table key schema
type KeySchemaType =
    | PrimaryKey
    | GlobalSecondaryIndex of indexName: string
    | LocalSecondaryIndex of indexName: string

    member kst.IndexName =
        match kst with
        | GlobalSecondaryIndex name
        | LocalSecondaryIndex name -> Some name
        | PrimaryKey -> None

/// DynamoDB table key schema description
[<NoComparison>]
type TableKeySchema =
    { HashKey: KeyAttributeSchema
      RangeKey: KeyAttributeSchema option
      Type: KeySchemaType }

/// Table entry key identifier
[<Struct; CustomEquality; NoComparison; StructuredFormatDisplay("{Format}")>]
type TableKey private (hashKey: obj, rangeKey: obj) =
    member _.HashKey = hashKey
    member _.RangeKey = rangeKey
    member _.IsRangeKeySpecified = rangeKey <> null
    member _.IsHashKeySpecified = hashKey <> null
    member private _.Format =
        match rangeKey with
        | null -> sprintf "{ HashKey = %A }" hashKey
        | rk ->
            match hashKey with
            | null -> sprintf "{ RangeKey = %A }" rk
            | hk -> sprintf "{ HashKey = %A ; RangeKey = %A }" hk rk

    override tk.ToString() = tk.Format

    override tk.Equals o =
        match o with
        | :? TableKey as tk' -> hashKey = tk'.HashKey && rangeKey = tk'.RangeKey
        | _ -> false

    override tk.GetHashCode() = hash2 hashKey rangeKey

    /// Defines a table key using provided HashKey
    static member Hash<'HashKey>(hashKey: 'HashKey) =
        if obj.ReferenceEquals(hashKey, null) then
            nullArg (nameof hashKey)
        TableKey(hashKey, null)

    /// Defines a table key using provided RangeKey
    static member Range<'RangeKey>(rangeKey: 'RangeKey) =
        if obj.ReferenceEquals(rangeKey, null) then
            nullArg (nameof rangeKey)
        TableKey(null, rangeKey)

    /// Defines a table key using combined HashKey and RangeKey
    static member Combined<'HashKey, 'RangeKey>(hashKey: 'HashKey, rangeKey: 'RangeKey) =
        if obj.ReferenceEquals(hashKey, null) then
            nullArg (nameof hashKey)
        TableKey(hashKey, rangeKey)

/// Pagination result type
type PaginatedResult<'TRecord> =
    { Records: 'TRecord[]
      /// Opaque token to pass to the next paginated call to continue from this page; None when there are no more pages
      ContinuationToken: string option }

    interface System.Collections.IEnumerable with
        member x.GetEnumerator() = x.Records.GetEnumerator()
    interface System.Collections.Generic.IEnumerable<'TRecord> with
        member x.GetEnumerator() = (x.Records :> System.Collections.Generic.IEnumerable<'TRecord>).GetEnumerator()


#nowarn "1182"

/// Conditional expression special operators
[<AutoOpen>]
module ConditionalOperators =

    /// Decides whether parameter lies within given range
    let BETWEEN (x: 'T) (lower: 'T) (upper: 'T) : bool = lower <= x && x <= upper

    /// Checks whether a record attribute exists in DynamoDB
    let EXISTS (attr: 'T) : bool = invalidOp "EXISTS predicate reserved for quoted condition expressions."

    /// Checks whether a record attribute does not exist in DynamoDB
    let NOT_EXISTS (attr: 'T) : bool = invalidOp "NOT_EXISTS predicate reserved for quoted condition expressions."

/// Update expression special operators
[<AutoOpen>]
module UpdateOperators =

    /// Table Update operation placeholder type
    type UpdateOp =
        /// Combines two update operations into one
        static member (&&&)(left: UpdateOp, right: UpdateOp) : UpdateOp =
            invalidOp "Update combiner reserved for quoted update expressions."

    /// Assigns a record attribute path to given value
    let SET (path: 'T) (value: 'T) : UpdateOp = invalidOp "SET operation reserved for quoted update expressions."

    /// Removes a record attribute path from entry
    let REMOVE (path: 'T) : UpdateOp = invalidOp "REMOVE operation reserved for quoted update expressions."

    /// Adds given set of values to set attribute path
    let ADD (path: Set<'T>) (values: seq<'T>) : UpdateOp = invalidOp "ADD operation reserved for quoted update expressions."

    /// Deletes given set of values to set attribute path
    let DELETE (path: Set<'T>) (values: seq<'T>) : UpdateOp = invalidOp "DELETE operation reserved for quoted update expressions."
