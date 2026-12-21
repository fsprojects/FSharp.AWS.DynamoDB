namespace FSharp.AWS.DynamoDB.Tests

open System
open System.Threading.Tasks

open Microsoft.FSharp.Quotations

open Swensen.Unquote
open Xunit
open FSharp.Control

open FSharp.AWS.DynamoDB
open FSharp.AWS.DynamoDB.Scripting

[<AutoOpen>]
module ProjectionExprTypes =

    [<Flags>]
    type Enum =
        | A = 1
        | B = 2
        | C = 4

    type Nested = { NV: string; NE: Enum }

    type Union =
        | UA of int64
        | UB of string

    type ProjectionExprRecord =
        { [<HashKey>]
          HashKey: string
          [<RangeKey>]
          RangeKey: string

          Value: int64

          String: string

          Tuple: int64 * int64

          Nested: Nested

          NestedList: Nested list

          TimeSpan: TimeSpan

          DateTimeOffset: DateTimeOffset

          Guid: Guid

          Bool: bool

          Bytes: byte[]

          Ref: string ref

          Union: Union

          Unions: Union list

          Optional: string option

          List: int64 list

          Map: Map<string, int64>

          IntSet: Set<int64>

          StringSet: Set<string>

          ByteSet: Set<byte[]> }

    type R = ProjectionExprRecord

type ``Projection Expression Tests``(fixture: TableFixture) =

    static let rand = let r = Random.Shared in fun () -> int64 <| r.Next()

    let bytes () = Guid.NewGuid().ToByteArray()
    let mkItem () =
        { HashKey = guid ()
          RangeKey = guid ()
          String = guid ()
          Value = rand ()
          Tuple = rand (), rand ()
          TimeSpan = TimeSpan.FromTicks(rand ())
          DateTimeOffset = DateTimeOffset.Now
          Guid = Guid.NewGuid()
          Bool = false
          Optional = Some(guid ())
          Ref = ref (guid ())
          Bytes = Guid.NewGuid().ToByteArray()
          Nested = { NV = guid (); NE = enum<Enum> (int (rand ()) % 3) }
          NestedList = [ { NV = guid (); NE = enum<Enum> (int (rand ()) % 3) } ]
          Map = seq { for _ in 0L .. rand () % 5L -> "K" + guid (), rand () } |> Map.ofSeq
          IntSet = seq { for _ in 0L .. rand () % 5L -> rand () } |> Set.ofSeq
          StringSet = seq { for _ in 0L .. rand () % 5L -> guid () } |> Set.ofSeq
          ByteSet = seq { for _ in 0L .. rand () % 5L -> bytes () } |> Set.ofSeq
          List = [ for _ in 0L .. rand () % 5L -> rand () ]
          Union = if rand () % 2L = 0L then UA(rand ()) else UB(guid ())
          Unions = [ for _ in 0L .. rand () % 5L -> if rand () % 2L = 0L then UA(rand ()) else UB(guid ()) ] }

    let table = fixture.CreateEmpty<ProjectionExprRecord>()

    [<Fact>]
    let ``Should fail on invalid projections`` () =
        let testProj (p: Expr<R -> 'T>) =
            fun () -> proj p
            |> shouldFailwith<_, ArgumentException>

        testProj <@ fun _ -> 1 @>
        testProj <@ fun _ -> Guid.Empty @>
        testProj <@ fun r -> not r.Bool @>
        testProj <@ fun r -> r.List[0] + 1L @>

    [<Fact>]
    let ``Should fail on conflicting projections`` () =
        let testProj (p: Expr<R -> 'T>) =
            fun () -> proj p
            |> shouldFailwith<_, ArgumentException>

        testProj <@ fun r -> r.Bool, r.Bool @>
        testProj <@ fun r -> r.NestedList[0].NE, r.NestedList[0] @>

    [<Fact>]
    let ``Null value projection`` () =
        let item = mkItem ()
        let key = table.PutItem(item)
        table.TryGetItemProjected(key, <@ fun _ -> () @>) |> ignore
        table.TryGetItemProjected(key, <@ ignore @>)

    [<Fact>]
    let ``Single value projection`` () =
        let item = mkItem ()
        let key = table.PutItem(item)
        let guid = table.TryGetItemProjected(key, <@ fun r -> r.Guid @>)
        test <@ Some item.Guid = guid @>

    [<Fact>]
    let ``Map projection with special characters or reserved words in key`` () =
        let k = "a.b:c_d-e+" + guid ()
        let item = { mkItem () with Map = Map.ofList [ k, 42L; "Size", 7L ] }
        let key = table.PutItem item
        let result = table.TryGetItemProjected(key, <@ fun r -> r.Map[k], r.Map["Size"] @>)
        test <@ Some(42L, 7L) = result @>

    [<Fact>]
    let ``Map projection`` () =
        let item = mkItem ()
        let key = table.PutItem(item)
        let map = table.TryGetItemProjected(key, <@ fun r -> r.Map @>)
        test <@ item.Map = (map |> Option.defaultValue Map.empty) @>

    [<Fact>]
    let ``Option-None projection`` () =
        let item = { mkItem () with Optional = None }
        let key = table.PutItem(item)
        let opt = table.TryGetItemProjected(key, <@ fun r -> r.Optional @>)
        test <@ None = (opt |> Option.get) @>

    [<Fact>]
    let ``Option-Some projection`` () =
        let item = { mkItem () with Optional = Some "test" }
        let key = table.PutItem(item)
        let opt = table.TryGetItemProjected(key, <@ fun r -> r.Optional @>)
        test <@ item.Optional = (opt |> Option.get) @> // TODO: Should TryGetItemProjected flatten the optional?

    [<Fact>]
    let ``Multi-value projection`` () =
        let item = mkItem ()
        let key = table.PutItem(item)
        let result = table.TryGetItemProjected(key, <@ fun r -> r.Bool, r.ByteSet, r.Bytes @>)
        test <@ Some(item.Bool, item.ByteSet, item.Bytes) = result @>

    [<Fact>]
    let ``Nested value projection 1`` () =
        let item = { mkItem () with Map = Map.ofList [ "Nested", 42L ] }
        let key = table.PutItem(item)
        let result = table.TryGetItemProjected(key, <@ fun r -> r.Nested.NV, r.NestedList[0].NV, r.Map["Nested"] @>)
        test <@ Some(item.Nested.NV, item.NestedList[0].NV, item.Map["Nested"]) = result @>

    [<Fact>]
    let ``Nested value projection 2`` () =
        let item = { mkItem () with List = [ 1L; 2L; 3L ] }
        let key = table.PutItem(item)
        let result = table.TryGetItemProjected(key, <@ fun r -> r.List[0], r.List[1] @>)
        test <@ Some(item.List[0], item.List[1]) = result @>

    [<Fact>]
    let ``Projected query`` () = task {
        let hKey = guid ()

        let! _ =
            seq { for i in 1..200 -> { mkItem () with HashKey = hKey; RangeKey = string i } }
            |> Seq.splitInto 25
            |> Seq.map table.BatchPutItemsAsync
            |> Task.WhenAll

        let! results = table.QueryProjectedAsync(<@ fun r -> r.HashKey = hKey @>, <@ fun r -> r.RangeKey @>) |> TaskSeq.toArrayAsync
        test <@ set [ 1..200 ] = (results |> Seq.map int |> set) @>
    }

    [<Fact>]
    let ``Projected scan`` () = task {
        let hKey = guid ()

        let! _ =
            seq { for i in 1..200 -> { mkItem () with HashKey = hKey; RangeKey = string i } }
            |> Seq.splitInto 25
            |> Seq.map table.BatchPutItemsAsync
            |> Task.WhenAll

        let! results = table.ScanProjectedAsync(<@ fun r -> r.RangeKey @>, filterCondition = <@ fun r -> r.HashKey = hKey @>) |> TaskSeq.toArrayAsync
        test <@ set [ 1..200 ] = (results |> Seq.map int |> set) @>
    }

    interface IClassFixture<TableFixture>
