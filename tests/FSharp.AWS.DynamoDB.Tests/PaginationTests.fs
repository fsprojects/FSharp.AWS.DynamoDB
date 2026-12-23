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
    let ``Continuation token codec round-trips arbitrary attributes`` () =
        // DynamoDB strings are UTF-8, so exclude nulls and lone surrogates that can't survive encoding
        let isValid (s: string) = not (isNull s) && Text.Encoding.UTF8.GetString(Text.Encoding.UTF8.GetBytes s) = s
        let roundTrip (attrs: (string * Choice<string, string, byte[]>) list) =
            let attrs =
                attrs
                |> List.choose (fun (name, attr) ->
                    match attr with
                    | Choice1Of3 s when isValid name && isValid s -> Some(name, ContinuationToken.S s)
                    | Choice2Of3 n when isValid name && isValid n -> Some(name, ContinuationToken.N n)
                    | Choice3Of3 b when isValid name && not (isNull b) -> Some(name, ContinuationToken.B b)
                    | _ -> None)
            ContinuationToken.read (ContinuationToken.write attrs) = Some attrs
        FsCheck.Check.One(FsCheck.Config.QuickThrowOnFailure.WithMaxTest(500), roundTrip)

    [<Fact>]
    let ``Continuation token decode reports why a token is rejected`` () =
        let primary =
            { HashKey = { AttributeName = "H"; KeyType = ScalarAttributeType.S }
              RangeKey = None
              Type = PrimaryKey }
        let tokenOf (bytes: byte[]) = "1." + Convert.ToBase64String(bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_')
        let valid = ContinuationToken.encode (Dictionary([ KeyValuePair("H", AttributeValue(S = "hash")) ]))
        let otherKey = ContinuationToken.encode (Dictionary([ KeyValuePair("X", AttributeValue(S = "hash")) ]))
        // Count 1, name "H", binary type with a length far beyond the payload
        let hugeBinary = ContinuationToken.write [ ("H", ContinuationToken.B [||]) ] |> Array.take 7 |> fun b -> Array.append b [| 0xFFuy; 0xFFuy; 0xFFuy; 0x7Fuy |]
        let decode = ContinuationToken.tryDecode [ primary ]
        test <@ Result.isOk (decode valid) @>
        test <@ decode null = Error ContinuationToken.Malformed @>
        test <@ decode "garbage" = Error ContinuationToken.Malformed @>
        test <@ decode "1.!!!" = Error ContinuationToken.Malformed @>
        test <@ decode (valid.Substring(0, valid.Length - 2)) = Error ContinuationToken.Malformed @>
        test <@ decode (tokenOf hugeBinary) = Error ContinuationToken.Malformed @>
        test <@ decode ("2." + valid.Substring 2) = Error ContinuationToken.UnsupportedVersion @>
        test <@ decode otherKey = Error ContinuationToken.WrongKeySchema @>

    [<Fact>]
    let ``Limit below 1 is rejected`` () =
        shouldFailwith<_, ArgumentOutOfRangeException> (fun () -> table.QueryPaginated(<@ fun r -> r.HashKey = "hk" @>, limit = 0))
        shouldFailwith<_, ArgumentOutOfRangeException> (fun () -> table.ScanPaginated(limit = -1))

    interface IClassFixture<TableFixture>
