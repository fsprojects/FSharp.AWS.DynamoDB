namespace FSharp.AWS.DynamoDB

module internal Meter =
    open System.Diagnostics.Metrics
    open System.Collections.Generic

    let private meter = new Meter "FSharp.AWS.DynamoDB"

    // instrument is internal for test access
    let internal consumedCapacity =
        meter.CreateHistogram<float>(
            "aws.dynamodb.consumed_capacity",
            unit = "{capacity_unit}",
            description = "Capacity units consumed by the DynamoDB operation, tagged by capacity type (read or write)",
            tags = [ KeyValuePair("db.system.name", "aws.dynamodb" :> obj) ],
            // Default boundaries suit milliseconds, so almost every capacity value would land in the first bucket
            advice = InstrumentAdvice<float>(HistogramBucketBoundaries = [| 0.5; 1.0; 2.0; 4.0; 8.0; 16.0; 32.0; 64.0; 128.0; 256.0; 512.0; 1024.0 |])
        )

    /// True when a listener is subscribed, so consumed capacity is only requested from DynamoDB when it will be recorded
    let isEnabled () = consumedCapacity.Enabled

    // Every operation this library issues consumes only reads or only writes
    let private capacityTypeOf (operation: string) =
        match operation with
        | "GetItem"
        | "BatchGetItem"
        | "Query"
        | "Scan" -> "read"
        | _ -> "write"

    let private record (tableName: string) (operation: string) (capacityType: string) (units: float) =
        consumedCapacity.Record(
            units,
            KeyValuePair("db.collection.name", tableName :> obj),
            KeyValuePair("db.operation.name", operation :> obj),
            KeyValuePair("aws.dynamodb.capacity_type", capacityType :> obj)
        )

    let recordConsumedCapacity (operation: string) (capacity: Amazon.DynamoDBv2.Model.ConsumedCapacity) =
        if capacity <> null then
            let read, write, total = capacity.ReadCapacityUnits, capacity.WriteCapacityUnits, capacity.CapacityUnits
            let hasRead, hasWrite = read.HasValue && read.Value > 0.0, write.HasValue && write.Value > 0.0
            // Use DynamoDB's read/write split when given (DynamoDB Local never sends it), else attribute the total by operation
            if hasRead || hasWrite then
                if hasRead then
                    record capacity.TableName operation "read" read.Value
                if hasWrite then
                    record capacity.TableName operation "write" write.Value
            elif total.HasValue then
                record capacity.TableName operation (capacityTypeOf operation) total.Value
