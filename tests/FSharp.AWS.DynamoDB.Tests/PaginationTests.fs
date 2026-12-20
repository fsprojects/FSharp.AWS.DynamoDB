namespace FSharp.AWS.DynamoDB.Tests

open System
open System.Collections.Generic
open System.IO

open Amazon.DynamoDBv2
open Amazon.DynamoDBv2.Model
open Swensen.Unquote
open Xunit

open FSharp.AWS.DynamoDB
open FSharp.AWS.DynamoDB.Scripting

[<AutoOpen>]
module PaginationTests =

    type PaginationRecord =
        { [<HashKey>]
          HashKey: string
          [<RangeKey>]
          RangeKey: string

          [<LocalSecondaryIndex>]
          LocalSecondaryRangeKey: string

          [<GlobalSecondaryHashKey("GSI")>]
          SecondaryHashKey: string
          [<GlobalSecondaryRangeKey("GSI")>]
          SecondaryRangeKey: string

          LocalAttribute: int }


type ``Pagination Tests``(fixture: TableFixture) =

    let rand = let r = Random.Shared in fun () -> int64 <| r.Next()
    let mkItem (hk: string) (gshk: string) : PaginationRecord =
        { HashKey = hk
          RangeKey = guid ()
          LocalSecondaryRangeKey = guid ()
          SecondaryHashKey = gshk
          SecondaryRangeKey = guid ()
          LocalAttribute = int (rand () % 2L) }

    let table = fixture.CreateEmpty<PaginationRecord>()

    [<Fact>]
    let ``Paginated Query on Primary Key`` () =
        let hk = guid ()
        let gsk = guid ()
        let items = seq { for _ in 0..9 -> mkItem hk gsk } |> Seq.toArray |> Array.sortBy (fun r -> r.RangeKey)
        for item in items do
            table.PutItem item =! TableKey.Combined(item.HashKey, item.RangeKey)
        let res1 = table.QueryPaginated(<@ fun r -> r.HashKey = hk @>, limit = 5)
        let res2 = table.QueryPaginated(<@ fun r -> r.HashKey = hk @>, limit = 5, ?continuationToken = res1.ContinuationToken)
        let res3 = table.QueryPaginated(<@ fun r -> r.HashKey = hk @>, limit = 5, ?continuationToken = res2.ContinuationToken)
        test <@ None <> res1.ContinuationToken && None <> res2.ContinuationToken && None = res3.ContinuationToken @>
        test <@ items = Array.append res1.Records res2.Records && Array.isEmpty res3.Records @>

    [<Fact>]
    let ``Paginated Query on LSI`` () =
        let hk = guid ()
        let gsk = guid ()
        let items =
            seq { for _ in 0..9 -> mkItem hk gsk }
            |> Seq.toArray
            |> Array.sortBy (fun r -> r.LocalSecondaryRangeKey)
        for item in items do
            table.PutItem item =! TableKey.Combined(item.HashKey, item.RangeKey)
        let res1 = table.QueryPaginated(<@ fun r -> r.HashKey = hk && r.LocalSecondaryRangeKey > "0" @>, limit = 5)
        let res2 =
            table.QueryPaginated(
                <@ fun r -> r.HashKey = hk && r.LocalSecondaryRangeKey > "0" @>,
                limit = 5,
                ?continuationToken = res1.ContinuationToken
            )
        let res3 =
            table.QueryPaginated(
                <@ fun r -> r.HashKey = hk && r.LocalSecondaryRangeKey > "0" @>,
                limit = 5,
                ?continuationToken = res2.ContinuationToken
            )
        test <@ None <> res1.ContinuationToken && None <> res2.ContinuationToken && None = res3.ContinuationToken @>
        test <@ items = Array.append res1.Records res2.Records && Array.isEmpty res3.Records @>

    [<Fact>]
    let ``Paginated Query on GSI`` () =
        let hk = guid ()
        let gsk = guid ()
        let items = seq { for _ in 0..9 -> mkItem hk gsk } |> Seq.toArray |> Array.sortBy (fun r -> r.SecondaryRangeKey)
        for item in items do
            table.PutItem item =! TableKey.Combined(item.HashKey, item.RangeKey)
        let res1 = table.QueryPaginated(<@ fun r -> r.SecondaryHashKey = gsk @>, limit = 5)
        let res2 = table.QueryPaginated(<@ fun r -> r.SecondaryHashKey = gsk @>, limit = 5, ?continuationToken = res1.ContinuationToken)
        let res3 = table.QueryPaginated(<@ fun r -> r.SecondaryHashKey = gsk @>, limit = 5, ?continuationToken = res2.ContinuationToken)
        test <@ None <> res1.ContinuationToken && None <> res2.ContinuationToken && None = res3.ContinuationToken @>
        test <@ items = Array.append res1.Records res2.Records && Array.isEmpty res3.Records @>

    [<Fact>]
    let ``Paginated Query with filter`` () =
        let hk = guid ()
        let gsk = guid ()
        let items = seq { for _ in 0..49 -> mkItem hk gsk } |> Seq.toArray |> Array.sortBy (fun r -> r.RangeKey)
        for item in items do
            table.PutItem item =! TableKey.Combined(item.HashKey, item.RangeKey)
        let res = table.QueryPaginated(<@ fun r -> r.HashKey = hk @>, filterCondition = <@ fun r -> r.LocalAttribute = 0 @>, limit = 5)
        test <@ items |> Array.filter (fun r -> r.LocalAttribute = 0) |> Array.take 5 = res.Records @>

    [<Fact>]
    let ``Paginated Scan follows continuation tokens to the end`` () =
        let hk = guid ()
        let items = Array.init 10 (fun _ -> mkItem hk (guid ()))
        for item in items do
            table.PutItem item |> ignore
        let rec scanAll token acc =
            let page = table.ScanPaginated(<@ fun r -> r.HashKey = hk @>, limit = 5, ?continuationToken = token)
            let acc = Array.append acc page.Records
            match page.ContinuationToken with
            | Some _ as next -> scanAll next acc
            | None -> acc
        let scanned = scanAll None [||]
        test <@ set items = set scanned @>

    [<Fact>]
    let ``Continuation token from a different index is rejected`` () =
        let hk = guid ()
        let gsk = guid ()
        for _ in 0..9 do
            table.PutItem(mkItem hk gsk) |> ignore
        let gsiToken = (table.QueryPaginated(<@ fun r -> r.SecondaryHashKey = gsk @>, limit = 5)).ContinuationToken.Value
        shouldFailwith<_, ArgumentException> (fun () ->
            table.QueryPaginated(<@ fun r -> r.HashKey = hk @>, limit = 5, continuationToken = gsiToken))

    [<Fact>]
    let ``Malformed continuation token is rejected`` () =
        shouldFailwith<_, ArgumentException> (fun () -> table.ScanPaginated(limit = 5, continuationToken = "1.not-a-token"))

    [<Fact>]
    let ``Continuation tokens round-trip string, number and binary keys`` () =
        let primary =
            { HashKey = { AttributeName = "H"; KeyType = ScalarAttributeType.S }
              RangeKey = Some { AttributeName = "R"; KeyType = ScalarAttributeType.N }
              Type = PrimaryKey }
        let gsi =
            { HashKey = { AttributeName = "G"; KeyType = ScalarAttributeType.B }
              RangeKey = None
              Type = GlobalSecondaryIndex "GSI" }
        let key =
            Dictionary(
                [ KeyValuePair("H", AttributeValue(S = "hash"))
                  KeyValuePair("R", AttributeValue(N = "-42.5"))
                  KeyValuePair("G", AttributeValue(B = new MemoryStream([| 0uy; 1uy; 255uy |]))) ]
            )
        let decoded = ContinuationToken.encode key |> ContinuationToken.decode [ primary; gsi ]
        test <@ decoded["H"].S = "hash" && decoded["R"].N = "-42.5" && decoded["G"].B.ToArray() = [| 0uy; 1uy; 255uy |] @>
        // The same token is not valid for a read without the GSI
        shouldFailwith<_, ArgumentException> (fun () -> ContinuationToken.encode key |> ContinuationToken.decode [ primary ])

    [<Fact>]
    let ``Limit below 1 is rejected`` () =
        shouldFailwith<_, ArgumentOutOfRangeException> (fun () -> table.QueryPaginated(<@ fun r -> r.HashKey = "hk" @>, limit = 0))
        shouldFailwith<_, ArgumentOutOfRangeException> (fun () -> table.ScanPaginated(limit = -1))

    interface IClassFixture<TableFixture>
