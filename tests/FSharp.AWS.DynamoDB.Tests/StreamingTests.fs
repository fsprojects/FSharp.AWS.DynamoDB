namespace FSharp.AWS.DynamoDB.Tests

open System
open System.Threading

open Swensen.Unquote
open Xunit
open FSharp.Control

open FSharp.AWS.DynamoDB
open FSharp.AWS.DynamoDB.Scripting

[<AutoOpen>]
module StreamingTests =

    type StreamingRecord =
        { [<HashKey>]
          HashKey: string
          [<RangeKey>]
          RangeKey: int

          Value: int }

type ``Streaming Tests``(fixture: TableFixture) =

    let table = fixture.CreateEmpty<StreamingRecord>()

    let putItems count =
        let hk = guid ()
        let items = [| for i in 0 .. count - 1 -> { HashKey = hk; RangeKey = i; Value = i % 2 } |]
        table.BatchPutItems items =! [||]
        hk, items

    [<Fact>]
    let ``Query streams every matching item`` () = task {
        let hk, items = putItems 10
        let! results = table.QueryAsync(<@ fun r -> r.HashKey = hk @>) |> TaskSeq.toArrayAsync
        test <@ items = results @>
    }

    [<Fact>]
    let ``Query stops at the limit`` () = task {
        let hk, items = putItems 10
        let! results = table.QueryAsync(<@ fun r -> r.HashKey = hk @>, limit = 4) |> TaskSeq.toArrayAsync
        test <@ items[..3] = results @>
    }

    [<Fact>]
    let ``Query follows filtered pages until the limit is reached`` () = task {
        let hk, items = putItems 10
        // Each request evaluates at most the remaining limit, so the filter forces several pages
        let! results =
            table.QueryAsync(<@ fun r -> r.HashKey = hk @>, filterCondition = <@ fun r -> r.Value = 1 @>, limit = 3)
            |> TaskSeq.toArrayAsync
        test <@ (items |> Array.filter (fun r -> r.Value = 1) |> Array.truncate 3) = results @>
    }

    [<Fact>]
    let ``Scan streams with a filter and limit`` () = task {
        let hk, _ = putItems 10
        let! results =
            table.ScanAsync(<@ fun r -> r.HashKey = hk && r.Value = 0 @>, limit = 2)
            |> TaskSeq.toArrayAsync
        test <@ 2 = results.Length && results |> Array.forall (fun r -> r.HashKey = hk && r.Value = 0) @>
    }

    [<Fact>]
    let ``Streams are lazy and each enumeration re-runs the query`` () = task {
        let hk, items = putItems 3
        let stream = table.QueryAsync(<@ fun r -> r.HashKey = hk @>)
        let! first = TaskSeq.toArrayAsync stream
        let extra = { HashKey = hk; RangeKey = 3; Value = 1 }
        table.PutItem extra |> ignore
        let! second = TaskSeq.toArrayAsync stream
        test <@ items = first && Array.append items [| extra |] = second @>
    }

    [<Fact>]
    let ``Method cancellation token is honoured`` () = task {
        let hk, _ = putItems 3
        use cts = new CancellationTokenSource()
        cts.Cancel()
        let stream = table.QueryAsync(<@ fun r -> r.HashKey = hk @>, ct = cts.Token)
        do! raisesAsync<_, OperationCanceledException> (fun () -> TaskSeq.toArrayAsync stream)
    }

    [<Fact>]
    let ``Enumeration cancellation token is honoured`` () = task {
        let hk, _ = putItems 3
        use cts = new CancellationTokenSource()
        cts.Cancel()
        // Equivalent to WithCancellation / await foreach in C#
        let enumerator = table.QueryAsync(<@ fun r -> r.HashKey = hk @>).GetAsyncEnumerator(cts.Token)
        do! raisesAsync<_, OperationCanceledException> (fun () -> enumerator.MoveNextAsync().AsTask())
    }

    [<Fact>]
    let ``Invalid key condition fails when called, not when enumerated`` () =
        shouldFailwith<_, ArgumentException> (fun () -> table.QueryAsync(<@ fun r -> r.Value = 0 @>))

    [<Fact>]
    let ``Limit below 1 is rejected when called`` () =
        shouldFailwith<_, ArgumentOutOfRangeException> (fun () -> table.QueryAsync(<@ fun r -> r.HashKey = "hk" @>, limit = 0))
        shouldFailwith<_, ArgumentOutOfRangeException> (fun () -> table.ScanAsync(limit = 0))

    interface IClassFixture<TableFixture>
