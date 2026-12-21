namespace FSharp.AWS.DynamoDB

open System
open System.Collections.Generic
open System.Reflection
open System.Threading.Tasks
open System.Text

open Microsoft.FSharp.Quotations
open Microsoft.FSharp.Quotations.Patterns
open Microsoft.FSharp.Quotations.DerivedPatterns

[<AutoOpen>]
module internal Utils =

    let inline rlist (ts: seq<'T>) = ResizeArray<_>(ts)

    // Calling members directly on a Nullable returned by a property forces a defensive copy (FS0052); a parameter doesn't
    let inline isTrue (n: Nullable<bool>) = n.GetValueOrDefault false
    let inline hasValue (n: Nullable<'T>) = n.HasValue

    let inline keyVal k v = KeyValuePair<_, _>(k, v)

    let inline cdict (kvs: seq<KeyValuePair<'K, 'V>>) =
        let d = new Dictionary<'K, 'V>()
        for kv in kvs do
            d.Add(kv.Key, kv.Value)
        d

    /// taken from mscorlib's Tuple.GetHashCode() implementation
    let inline combineHash (h1: int) (h2: int) = ((h1 <<< 5) + h1) ^^^ h2

    /// pair hashcode generation without tuple allocation
    let inline hash2 (t: 'T) (s: 'S) = combineHash (hash t) (hash s)

    /// triple hashcode generation without tuple allocation
    let inline hash3 (t: 'T) (s: 'S) (u: 'U) = combineHash (combineHash (hash t) (hash s)) (hash u)

    /// quadruple hashcode generation without tuple allocation
    let inline hash4 (t: 'T) (s: 'S) (u: 'U) (v: 'V) = combineHash (combineHash (combineHash (hash t) (hash s)) (hash u)) (hash v)

    let inline mkString (builder: (string -> unit) -> unit) : string =
        let sb = StringBuilder()
        builder (fun s -> sb.Append s |> ignore)
        sb.ToString()

    let tryGetAttribute<'Attribute when 'Attribute :> Attribute> (attrs: seq<Attribute>) : 'Attribute option =
        attrs
        |> Seq.tryPick (function
            | :? 'Attribute as a -> Some a
            | _ -> None)

    let getAttributes<'Attribute when 'Attribute :> Attribute> (attrs: seq<Attribute>) : 'Attribute[] =
        attrs
        |> Seq.choose (function
            | :? 'Attribute as a -> Some a
            | _ -> None)
        |> Seq.toArray

    let containsAttribute<'Attribute when 'Attribute :> Attribute> (attrs: seq<Attribute>) : bool =
        attrs |> Seq.exists (fun a -> a :? 'Attribute)

    [<RequireQualifiedAccess>]
    module List =
        let rec last (ts: 'T list) =
            match ts with
            | [] -> invalidArg "ts" "list is empty"
            | [ t ] -> t
            | _ :: tail -> last tail

    type MemberInfo with

        member m.TryGetAttribute<'Attribute when 'Attribute :> Attribute>() : 'Attribute option =
            m.GetCustomAttributes(true) |> Seq.map unbox<Attribute> |> tryGetAttribute

        member m.GetAttributes<'Attribute when 'Attribute :> Attribute>() : 'Attribute[] =
            m.GetCustomAttributes(true) |> Seq.map unbox<Attribute> |> getAttributes

        member m.ContainsAttribute<'Attribute when 'Attribute :> Attribute>() : bool =
            m.GetCustomAttributes(true) |> Seq.map unbox<Attribute> |> containsAttribute

    type MethodInfo with

        /// Gets the underlying method definition
        /// including the supplied declaring type and method type arguments
        member m.GetUnderlyingMethodDefinition() : MethodInfo * Type[] * Type[] =
            let dt = m.DeclaringType
            if dt.IsGenericType then
                let gt = dt.GetGenericTypeDefinition()
                let gas = dt.GetGenericArguments()
                let mas = m.GetGenericArguments()

                let bindingFlags =
                    BindingFlags.Public
                    ||| BindingFlags.NonPublic
                    ||| BindingFlags.Static
                    ||| BindingFlags.Instance
                    ||| BindingFlags.FlattenHierarchy

                let m =
                    gt.GetMethods(bindingFlags)
                    |> Array.find (fun m' -> m.Name = m'.Name && m.MetadataToken = m'.MetadataToken)

                m, gas, mas

            elif m.IsGenericMethod then
                let mas = m.GetGenericArguments()
                m.GetGenericMethodDefinition(), [||], mas

            else
                m, [||], [||]

    type PropertyInfo with

        member p.GetUnderlyingProperty() : PropertyInfo * Type[] =
            let dt = p.DeclaringType
            if dt.IsGenericType then
                let gt = dt.GetGenericTypeDefinition()
                let gas = dt.GetGenericArguments()

                let bindingFlags =
                    BindingFlags.Public
                    ||| BindingFlags.NonPublic
                    ||| BindingFlags.Static
                    ||| BindingFlags.Instance
                    ||| BindingFlags.FlattenHierarchy

                let gp = gt.GetProperty(p.Name, bindingFlags)

                gp, gas
            else
                p, [||]

    type Expr with

        member e.IsClosed = e.GetFreeVars() |> Seq.isEmpty
        member e.Substitute(v: Var, sub: Expr) = e.Substitute(fun w -> if v = w then Some sub else None)

    /// Variations of DerivedPatterns.SpecificCall which correctly
    /// recognizes methods of generic types
    /// See also https://github.com/fsharp/fsharp/issues/546
    let (|SpecificCall2|_|) (pattern: Expr) =
        match pattern with
        | Lambdas(_, Call(_, mI, _))
        | Call(_, mI, _) ->
            let gm, _, _ = mI.GetUnderlyingMethodDefinition()

            fun (input: Expr) ->
                match input with
                | Call(obj, mI', args) ->
                    let gm', ta, ma = mI'.GetUnderlyingMethodDefinition()
                    if gm = gm' then
                        Some(obj, Array.toList ta, Array.toList ma, args)
                    else
                        None
                | _ -> None

        | _ -> invalidArg "pattern" "supplied pattern is not a method call"

    let (|SpecificProperty|_|) (pattern: Expr) =
        match pattern with
        | Lambdas(_, PropertyGet(_, pI, _))
        | PropertyGet(_, pI, _) ->
            let gp, _ = pI.GetUnderlyingProperty()

            fun (input: Expr) ->
                match input with
                | PropertyGet(obj, pI', args) ->
                    let gp', ta = pI'.GetUnderlyingProperty()
                    if gp' = gp then Some(obj, Array.toList ta, args) else None
                | _ -> None

        | _ -> invalidArg "pattern" "supplied pattern is not a property getter"

    let (|IndexGet|_|) (e: Expr) =
        match e with
        | SpecificCall2 <@ LanguagePrimitives.IntrinsicFunctions.GetArray @> (None, _, [ t ], [ obj; index ]) -> Some(obj, t, index)
        | PropertyGet(Some obj, prop, [ index ]) when prop.Name = "Item" -> Some(obj, prop.PropertyType, index)
        | _ -> None

    let (|PipeLeft|_|) (e: Expr) =
        match e with
        | SpecificCall2 <@ (<|) @> (None, _, _, [ func; arg ]) ->
            let rec unwind (body: Expr) =
                match body with
                | Let(x, value, body) -> unwind (body.Substitute(x, value))
                | Lambda(v, body) -> Some <| body.Substitute(v, arg)
                | _ -> None

            unwind func
        | _ -> None

    let (|PipeRight|_|) (e: Expr) =
        match e with
        | SpecificCall2 <@ (|>) @> (None, _, _, [ left; right ]) ->
            let rec unwind (body: Expr) =
                match body with
                | Let(x, value, body) -> unwind (body.Substitute(x, value))
                | Lambda(x, body) -> Some <| body.Substitute(x, left)
                | _ -> None

            unwind right
        | _ -> None

    let (|ConsList|_|) (e: Expr) =
        match e with
        | NewUnionCase(uci, [ h; t ]) ->
            let dt = uci.DeclaringType
            if dt.IsGenericType && dt.GetGenericTypeDefinition() = typedefof<_ list> then
                Some(h, t)
            else
                None
        | _ -> None

    let (|OptionSome|_|) (e: Expr) =
        match e with
        | NewUnionCase(uci, [ v ]) ->
            let dt = uci.DeclaringType
            if dt.IsGenericType && dt.GetGenericTypeDefinition() = typedefof<_ option> && uci.Name = (nameof Some) then
                Some v
            else
                None
        | _ -> None

    type Task with

        /// <summary>
        ///   Ignores the result of the given task, returning a `Task<unit>`.
        /// </summary>
        static member Ignore(t: Task<'T>) = task {
            let! _ = t
            return ()
        }

        /// <summary>
        ///   Synchronously runs the given task, unwrapping AggregateException if possible.
        /// </summary>
        static member RunSynchronously(t: Task<'T>) : 'T =
            try
                t.Wait()
                t.Result
            with :? AggregateException as aggEx ->
                if aggEx.InnerExceptions.Count = 1 then
                    raise aggEx.InnerExceptions[0]
                else
                    raise aggEx


    [<RequireQualifiedAccess>]
    module Seq =
        let joinBy (pred: 'T -> 'S -> bool) (ts: seq<'T>) (ss: seq<'S>) : seq<'T * 'S> = seq {
            for t in ts do
                for s in ss do
                    if pred t s then
                        yield (t, s)
        }

    [<RequireQualifiedAccess>]
    module ResizeArray =
        let mapToArray f (list: ResizeArray<_>) =
            let newList = Array.zeroCreate list.Count
            for i in 0 .. list.Count - 1 do
                newList.[i] <- f list.[i]
            newList

    [<RequireQualifiedAccess>]
    module AsyncEnumerable =
        open System.Threading

        /// Fetches a page given the continuation key and remaining item limit, returning its items and the next key
        type internal FetchPage<'Key, 'T> = 'Key option -> int option -> CancellationToken -> Task<'T[] * 'Key option>

        type private Cursor<'Key> =
            | Start
            | Next of 'Key
            | Done

        type private PageEnumerator<'Key, 'T>(fetch: FetchPage<'Key, 'T>, limit: int option, ct: CancellationToken, onDispose: unit -> unit) =
            let mutable items = Seq.empty<'T>.GetEnumerator()
            let mutable cursor = Start
            let mutable remaining = limit

            // ValueNone means the current page is exhausted and another must be fetched
            let tryNext () =
                ct.ThrowIfCancellationRequested()
                if items.MoveNext() then
                    ValueSome true
                else
                    match cursor with
                    | Done -> ValueSome false
                    | _ -> ValueNone

            // Loops past empty pages, which DynamoDB returns when a filter excludes every evaluated item
            let fetchNext () = task {
                let mutable result = ValueNone
                while result.IsNone do
                    let start =
                        match cursor with
                        | Next key -> Some key
                        | _ -> None
                    let! page, next = fetch start remaining ct
                    // Fetch is asked for at most the remaining count, but truncate so the limit never relies on it
                    let page =
                        match remaining with
                        | Some r when page.Length > r -> Array.truncate r page
                        | _ -> page
                    remaining <- remaining |> Option.map (fun r -> r - page.Length)
                    cursor <-
                        match next with
                        | Some key when remaining <> Some 0 -> Next key
                        | _ -> Done
                    items <- (page :> seq<'T>).GetEnumerator()
                    result <- tryNext ()
                return result.Value
            }

            interface IAsyncEnumerator<'T> with
                member _.Current = items.Current
                // Items already buffered complete synchronously, so only page fetches allocate a Task
                member _.MoveNextAsync() =
                    match tryNext () with
                    | ValueSome r -> ValueTask<bool> r
                    | ValueNone -> ValueTask<bool>(fetchNext ())
                member _.DisposeAsync() =
                    onDispose ()
                    ValueTask()

        /// Lazily follows pages until there is no continuation key or the item limit is reached.
        /// Each enumeration starts again from the first page.
        let ofPages (limit: int option) (ct: CancellationToken) (fetch: FetchPage<'Key, 'T>) : IAsyncEnumerable<'T> =
            { new IAsyncEnumerable<'T> with
                member _.GetAsyncEnumerator(enumeratorCt) =
                    // Honour both the method's token and one supplied when enumerating (eg via WithCancellation)
                    if not enumeratorCt.CanBeCanceled || enumeratorCt = ct then
                        new PageEnumerator<_, _>(fetch, limit, ct, ignore)
                    elif not ct.CanBeCanceled then
                        new PageEnumerator<_, _>(fetch, limit, enumeratorCt, ignore)
                    else
                        let linked = CancellationTokenSource.CreateLinkedTokenSource(ct, enumeratorCt)
                        new PageEnumerator<_, _>(fetch, limit, linked.Token, linked.Dispose) }

        /// Materialises a stream; only for enumerators that dispose synchronously, such as those from ofPages
        let toArrayAsync (source: IAsyncEnumerable<'T>) : Task<'T[]> = task {
            let results = ResizeArray<'T>()
            let e = source.GetAsyncEnumerator()
            try
                let mutable more = true
                while more do
                    let! hasNext = e.MoveNextAsync()
                    if hasNext then results.Add e.Current else more <- false
            finally
                e.DisposeAsync() |> ignore
            return results.ToArray()
        }
