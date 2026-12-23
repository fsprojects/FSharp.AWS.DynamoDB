namespace FSharp.AWS.DynamoDB.Tests

open System
open System.Collections.Generic

open Amazon.DynamoDBv2
open Amazon.DynamoDBv2.Model
open FSharp.Control
open Swensen.Unquote
open Xunit

open FSharp.AWS.DynamoDB
open FSharp.AWS.DynamoDB.Scripting

[<AutoOpen>]
module TimeToLiveTypes =

    type TtlRecord =
        { [<HashKey>]
          Id: string
          [<TimeToLive>]
          Expires: DateTimeOffset option
          Created: DateTimeOffset }

    /// Same shape as TtlRecord, without the TimeToLive attribute
    type NoTtlRecord =
        { [<HashKey>]
          Id: string
          Expires: DateTimeOffset option
          Created: DateTimeOffset }

    type OtherTtlRecord =
        { [<HashKey>]
          Id: string
          [<TimeToLive>]
          Gone: int64 }

    type TwoTtlRecord =
        { [<HashKey>]
          Id: string
          [<TimeToLive>]
          A: int64
          [<TimeToLive>]
          B: int64 }

    type StringTtlRecord =
        { [<HashKey>]
          Id: string
          [<TimeToLive>]
          Expires: string }

    type KeyTtlRecord =
        { [<HashKey; TimeToLive>]
          Id: int64 }

type ``TimeToLive Tests``(fixture: TableFixture) =

    // Epoch seconds can't hold sub-second precision or the offset
    let truncate (d: DateTimeOffset) = DateTimeOffset.FromUnixTimeSeconds(d.ToUnixTimeSeconds())

    let table = fixture.CreateEmpty<TtlRecord>()

    [<Fact>]
    let ``TimeToLive attribute name is exposed`` () =
        test <@ Some "Expires" = table.TimeToLiveAttributeName @>
        test <@ None = RecordTemplate.Define<NoTtlRecord>().TimeToLiveAttributeName @>

    [<Fact>]
    let ``Invalid TimeToLive declarations are rejected`` () =
        fun () -> RecordTemplate.Define<TwoTtlRecord>()
        |> shouldFailwith<_, ArgumentException>
        fun () -> RecordTemplate.Define<StringTtlRecord>()
        |> shouldFailwith<_, ArgumentException>
        fun () -> RecordTemplate.Define<KeyTtlRecord>()
        |> shouldFailwith<_, ArgumentException>

    [<Fact>]
    let ``TimeToLive DateTimeOffset is stored as epoch seconds`` () =
        let expires = DateTimeOffset(2030, 1, 2, 3, 4, 5, TimeSpan.FromHours 10.)
        let attrs = table.Template.ToAttributeValues { TtlRecord.Id = guid (); Expires = Some expires; Created = expires }
        let epochSeconds = string (expires.ToUnixTimeSeconds())
        test <@ epochSeconds = attrs["Expires"].N @>
        // Other DateTimeOffset fields keep the ISO string representation
        test <@ attrs["Created"].S <> null @>
        let none = table.Template.ToAttributeValues { TtlRecord.Id = guid (); Expires = None; Created = expires }
        test <@ not (none.ContainsKey "Expires") @>

    [<Fact>]
    let ``Adding or removing TimeToLive does not break reading existing items`` () =
        let expires = DateTimeOffset(2030, 1, 2, 3, 4, 5, TimeSpan.Zero)
        let isoItem = RecordTemplate.Define<NoTtlRecord>().ToAttributeValues { NoTtlRecord.Id = "a"; Expires = Some expires; Created = expires }
        let asTtl = table.Template.OfAttributeValues isoItem
        test <@ Some expires = asTtl.Expires @>
        let epochItem = table.Template.ToAttributeValues { TtlRecord.Id = "a"; Expires = Some expires; Created = expires }
        let asPlain = RecordTemplate.Define<NoTtlRecord>().OfAttributeValues epochItem
        test <@ Some expires = asPlain.Expires @>

    [<Fact>]
    let ``TimeToLive round-trips to the second and supports comparisons`` () =
        let expires = DateTimeOffset.UtcNow.AddDays 1.
        let item = { TtlRecord.Id = guid (); Expires = Some expires; Created = expires }
        let key = table.PutItem item
        let item' = table.TryGetItem key
        test <@ Some(truncate expires) = (item' |> Option.bind _.Expires) @>
        let later = expires.AddHours 1.
        table.PutItem(item, <@ fun (r: TtlRecord) -> r.Expires < Some later @>) =! key
        fun () -> table.PutItem(item, <@ fun (r: TtlRecord) -> r.Expires > Some later @>)
        |> shouldFailwith<_, ConditionalCheckFailedException>

    [<Fact>]
    let ``TimeToLive condition values are serialised as epoch seconds`` () =
        let now = DateTimeOffset(2030, 1, 2, 3, 4, 5, TimeSpan.FromHours 10.)
        let expected = [ sprintf "{ N = %d }" (now.ToUnixTimeSeconds()) ]
        let numbers (c: ConditionExpression<TtlRecord>) = c.Values |> List.map snd
        let literal = numbers (table.Template.PrecomputeConditionalExpr <@ fun (r: TtlRecord) -> r.Expires > Some now @>)
        test <@ expected = literal @>
        let parametric = numbers (table.Template.PrecomputeConditionalExpr <@ fun t (r: TtlRecord) -> r.Expires > t @> (Some now))
        test <@ expected = parametric @>

    [<Fact>]
    let ``TimeToLive supports filtering`` () = task {
        let now = DateTimeOffset.UtcNow
        let mk (offset: float) = { TtlRecord.Id = guid (); Expires = Some(now.AddHours offset); Created = now }
        let live, expired, unset = mk 1., mk -1., { mk 0. with Expires = None }
        for item in [ live; expired; unset ] do
            let! _ = table.PutItemAsync item
            ()
        let scanIds (filter: Quotations.Expr<TtlRecord -> bool>) = task {
            let! results = table.ScanAsync(filterCondition = filter) |> TaskSeq.toArrayAsync
            return results |> Array.map (fun (r: TtlRecord) -> r.Id) |> Set.ofArray
        }
        let! expiring = scanIds <@ fun (r: TtlRecord) -> r.Expires > Some now @>
        test <@ expiring.Contains live.Id && not (expiring.Contains expired.Id) && not (expiring.Contains unset.Id) @>
        // Comparisons on a missing attribute are false, so items without a TTL need an explicit None case
        let! unexpired = scanIds <@ fun (r: TtlRecord) -> r.Expires = None || r.Expires > Some now @>
        test <@ unexpired.Contains live.Id && not (unexpired.Contains expired.Id) && unexpired.Contains unset.Id @>
    }

    [<Fact>]
    let ``Table creation enables TimeToLive`` () =
        let response = fixture.Client.DescribeTimeToLiveAsync(DescribeTimeToLiveRequest(TableName = fixture.TableName)).Result
        let desc = response.TimeToLiveDescription
        test <@ "Expires" = desc.AttributeName @>
        test <@ desc.TimeToLiveStatus = TimeToLiveStatus.ENABLED || desc.TimeToLiveStatus = TimeToLiveStatus.ENABLING @>

    [<Fact>]
    let ``Verification checks the TimeToLive attribute`` () = task {
        do! TableContext<TtlRecord>(fixture.Client, fixture.TableName).VerifyTableAsync()
        // Records without TimeToLive don't check it
        do! TableContext<NoTtlRecord>(fixture.Client, fixture.TableName).VerifyTableAsync()
        do! raisesAsync<unit, InvalidOperationException> (fun () -> TableContext<OtherTtlRecord>(fixture.Client, fixture.TableName).VerifyTableAsync())
    }

    interface IClassFixture<TableFixture>
