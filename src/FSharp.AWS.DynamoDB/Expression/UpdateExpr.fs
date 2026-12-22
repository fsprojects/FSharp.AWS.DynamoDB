module internal FSharp.AWS.DynamoDB.UpdateExpr

open System
open System.Collections.Generic

open Amazon.DynamoDBv2.Model

open Microsoft.FSharp.Quotations
open Microsoft.FSharp.Quotations.Patterns

open Swensen.Unquote

open FSharp.AWS.DynamoDB.ExprCommon

//
//  Converts an F# quotation into an appropriate DynamoDB update expression.
//  This section is responsible for converting two types of expressions:
//
//  1. Record update expressions
//
//  Converts expressions of the form <@ fun r -> { r with A = r.A + 1 ; B = "new value" } @>
//  This is a more 'functional' approach but offers a much more limited degree of control
//  compared to the actual DynamoDB capabilities
//
//  2. Update operation expressions
//
//  Converts expressions of the form <@ fun r -> SET r.A.B[0] 2 &&& REMOVE r.T &&& ADD r.D [1] @>
//  This is a more 'imperative' approach that fully exposes the underlying DynamoDB update API.
//
//  see http://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Expressions.Modifying.html

/// DynamoDB update opration
[<NoComparison>]
type UpdateOperation =
    | Skip
    | Set of AttributeId * UpdateValue
    | Remove of AttributeId
    | Add of AttributeId * Operand
    | Delete of AttributeId * Operand

    member uo.Attribute =
        match uo with
        | Skip -> invalidOp "no attribute contained in skip op"
        | Set(attr, _) -> attr
        | Remove attr -> attr
        | Add(attr, _) -> attr
        | Delete(attr, _) -> attr

    member uo.Id =
        match uo with
        | Skip -> 0
        | Set _ -> 1
        | Remove _ -> 2
        | Add _ -> 3
        | Delete _ -> 4


/// Update value used for SET operations
and [<NoComparison>] UpdateValue =
    | Operand of SetOperand
    | Op_Addition of SetOperand * SetOperand
    | Op_Subtraction of SetOperand * SetOperand
    | List_Append of SetOperand * SetOperand

/// Operand of a SET value; kept apart from Operand as if_not_exists is invalid in ADD/DELETE,
/// and holds a plain Operand so it can't nest
and [<NoComparison>] SetOperand =
    | Op of Operand
    | IfNotExists of AttributeId * Operand

/// Update value operand
and [<NoComparison>] Operand =
    | Attribute of AttributeId
    | Value of AttributeValueEqWrapper
    | Param of index: int * Pickler
    | Undefined

/// Intermediate representation of update expressions
[<NoComparison; NoEquality>]
type IntermediateUpdateExprs =
    {
        /// Record variable identifier used by predicate
        RVar: Var
        /// Number of parameters in update expression
        NParams: int
        /// Parameter variable recognizer
        ParamRecognizer: Expr -> int option
        /// Record conversion info
        RecordInfo: RecordTableInfo
        /// Collection of SET assignments that require further conversions
        Assignments: (QuotedAttribute * Expr)[]
        /// Already extracted update operations
        UpdateOps: UpdateOperation[]
    }

/// Update operations pars
[<NoComparison>]
type UpdateOperations =
    {
        /// Update operations, sorted by type
        UpdateOps: UpdateOperation[]
        /// Number of external parameters in update operation
        NParams: int
    }

    member __.IsParametericExpr = __.NParams > 0

/// Empty lists and maps pickle to nothing, but if_not_exists needs an explicit default
let private tryEmptyValue (pickler: Pickler) =
    match pickler.PickleType with
    | PickleType.List -> Some(Value(wrap (AttributeValue(L = ResizeArray()))))
    | PickleType.Map -> Some(Value(wrap (AttributeValue(M = Dictionary()))))
    | _ -> None

type SetOperand with

    static member EIfNotExists (pickler: Pickler) (attr: AttributeId) (op: Operand) =
        match op, tryEmptyValue pickler with
        | Undefined, Some empty -> IfNotExists(attr, empty)
        | Undefined, None -> invalidArg "expr" (sprintf "default value for '%s' has no DynamoDB representation." attr.Name)
        | _ -> IfNotExists(attr, op)

    /// Reads give a missing property its default value, so arithmetic and appends treat it the same way
    static member OfDefaultedProperty (rp: PropertyMetadata) (attr: AttributeId) =
        let pickler = rp.Pickler
        if rp.NoDefaultValue || pickler.PicklerType = PicklerType.Serialized then
            Op(Attribute attr)
        else
            match pickler.PickleUntyped pickler.DefaultValueUntyped with
            | Some av -> IfNotExists(attr, Value(wrap av))
            | None ->
                match tryEmptyValue pickler with
                | Some empty -> IfNotExists(attr, empty)
                | None -> Op(Attribute attr)

type UpdateValue with

    static member EOp_Addition (left: SetOperand) (right: SetOperand) =
        match left, right with
        | Op Undefined, _ -> Operand right
        | _, Op Undefined -> Operand left
        | _ -> Op_Addition(left, right)

    static member EOp_Subtraction (left: SetOperand) (right: SetOperand) =
        match left, right with
        | Op Undefined, _ -> Operand right
        | _, Op Undefined -> Operand left
        | _ -> Op_Subtraction(left, right)

    static member EList_Append (left: SetOperand) (right: SetOperand) =
        match left, right with
        | Op Undefined, _ -> Operand right
        | _, Op Undefined -> Operand left
        | _ -> List_Append(left, right)

type UpdateOperation with

    static member EAdd attrId op =
        match op with
        | Undefined -> Skip
        | _ -> Add(attrId, op)

    static member EDelete attrId op =
        match op with
        | Undefined -> Skip
        | _ -> Delete(attrId, op)

    static member ESet attrId uv =
        match uv with
        | Operand(Op Undefined) -> Remove attrId
        | _ -> Set(attrId, uv)

/// Extracts update expressions from a quoted record update predicate
let extractRecordExprUpdaters (recordInfo: RecordTableInfo) (expr: Expr) : IntermediateUpdateExprs =
    if not expr.IsClosed then
        invalidArg "expr" "supplied update expression contains free variables."
    let invalidExpr () = invalidArg "expr" "Supplied expression is not a valid update expression."

    let nParams, pRecognizer, expr' = extractExprParams recordInfo expr

    match expr' with
    | Lambda(r, body) when r.Type = recordInfo.Type ->
        let rec stripBindings (bindings: Map<Var, Expr>) (expr: Expr) =
            match expr with
            | Let(v, body, cont) -> stripBindings (Map.add v body bindings) cont
            | NewRecord(_, assignments) -> bindings, assignments
            | _ -> invalidExpr ()

        let bindings, assignments = stripBindings Map.empty body

        let tryExtractValueExpr (i: int) (assignment: Expr) =
            let rp = recordInfo.Properties[i]
            match assignment with
            | PropertyGet(Some(Var y), prop, []) when r = y && rp.PropertyInfo = prop -> None
            | Var v when bindings.ContainsKey v -> Some(Root(rp, recordInfo.GetPropertySchemata rp.Name), bindings[v])
            | e -> Some(Root(rp, recordInfo.GetPropertySchemata rp.Name), e)

        let assignmentExprs = assignments |> Seq.mapi tryExtractValueExpr |> Seq.choose id |> Seq.toArray

        { RVar = r
          NParams = nParams
          ParamRecognizer = pRecognizer
          Assignments = assignmentExprs
          RecordInfo = recordInfo
          UpdateOps = [||] }

    | _ -> invalidExpr ()


/// Extracts update expressions from a quoted update operation predicate
let extractOpExprUpdaters (recordInfo: RecordTableInfo) (expr: Expr) : IntermediateUpdateExprs =
    if not expr.IsClosed then
        invalidArg "expr" "supplied update expression contains free variables."
    let invalidExpr () = invalidArg "expr" "Supplied expression is not a valid update expression."

    let nParams, (|PVar|_|), expr' = extractExprParams recordInfo expr

    let rec getOperand (pickler: Pickler) (expr: Expr) =
        match expr with
        | Coerce(e, _) -> getOperand pickler e
        | PVar i -> Param(i, pickler)
        | _ when expr.IsClosed ->
            match expr |> evalRaw |> pickler.PickleCoerced with
            | None -> Undefined
            | Some av -> Value(wrap av)

        | _ -> invalidExpr ()

    match expr' with
    | Lambda(r, body) when r.Type = recordInfo.Type ->
        let (|AttributeGet|_|) (e: Expr) = QuotedAttribute.TryExtract (|PVar|_|) r recordInfo e
        let attrs = ResizeArray<QuotedAttribute>()
        let assignments = ResizeArray<QuotedAttribute * Expr>()
        let updateOps = ResizeArray<UpdateOperation>()
        let rec extract e =
            match e with
            | SpecificCall2 <@ (&&&) @> (None, _, _, [ l; r ]) ->
                extract l
                extract r

            | SpecificCall2 <@ SET @> (None, _, _, [ AttributeGet attr; value ]) ->
                attrs.Add attr
                assignments.Add(attr, value)

            | SpecificCall2 <@ REMOVE @> (None, _, _, [ AttributeGet attr ]) ->
                attrs.Add attr
                updateOps.Add(Remove attr.Id)

            | SpecificCall2 <@ ADD @> (None, _, _, [ AttributeGet attr; value ]) ->
                let op = getOperand attr.Pickler value
                attrs.Add attr
                updateOps.Add(Add(attr.Id, op))

            | SpecificCall2 <@ DELETE @> (None, _, _, [ AttributeGet attr; value ]) ->
                let op = getOperand attr.Pickler value
                attrs.Add attr
                updateOps.Add(Delete(attr.Id, op))

            | _ -> invalidExpr ()

        do extract body

        match attrs |> Seq.map _.Id |> tryFindConflictingPaths with
        | Some(p1, p2) ->
            let msg = sprintf "found conflicting paths '%s' and '%s' being accessed in update expression." p1 p2
            invalidArg "expr" msg

        | None -> ()

        let assignments = assignments.ToArray()
        let updateOps = updateOps.ToArray()

        { RVar = r
          NParams = nParams
          ParamRecognizer = (|PVar|_|)
          RecordInfo = recordInfo
          Assignments = assignments
          UpdateOps = updateOps }

    | _ -> invalidExpr ()

/// Completes conversion from intermediate update expression to final update operations
let extractUpdateOps (exprs: IntermediateUpdateExprs) =
    let invalidExpr () = invalidArg "expr" "Supplied expression is not a valid update expression."
    let (|PVar|_|) = exprs.ParamRecognizer
    let (|AttributeGet|_|) (e: Expr) = QuotedAttribute.TryExtract (|PVar|_|) exprs.RVar exprs.RecordInfo e

    let getValue (pickler: Pickler) (expr: Expr) =
        match expr |> evalRaw |> pickler.PickleCoerced with
        | None -> Undefined
        | Some av -> Value(wrap av)

    let rec extractOperand (pickler: Pickler) (expr: Expr) =
        match expr with
        | _ when expr.IsClosed -> getValue pickler expr
        | PipeRight e
        | PipeLeft e -> extractOperand pickler e
        | AttributeGet attr -> Attribute attr.Id
        | PVar i -> Param(i, pickler)
        | _ -> invalidExpr ()

    let extractNestedField (expr: Expr) =
        let op = extractOperand (Pickler.resolveUntyped expr.Type) expr
        match op with
        | Param(i, _) -> FParam i
        | Value av when av.AttributeValue.S <> null -> FField av.AttributeValue.S
        | Value av when av.AttributeValue.N <> null -> FIndex(int av.AttributeValue.N)
        | _ -> invalidExpr ()

    let rec extractSetOperand (defaulted: bool) (pickler: Pickler) (expr: Expr) =
        match expr with
        | PipeRight e
        | PipeLeft e -> extractSetOperand defaulted pickler e
        | SpecificCall2 <@ defaultArg @> (None, _, _, [ AttributeGet attr; operand ])
        | SpecificCall2 <@ defaultArg @> (None, _, _, [ OptionSome(AttributeGet attr); operand ]) ->
            SetOperand.EIfNotExists attr.Pickler attr.Id (extractOperand attr.Pickler operand)
        // Record properties only; a missing map key or list element has no default when read either
        | AttributeGet(Root(rp, _) | Nested(rp, _) as attr) when defaulted -> SetOperand.OfDefaultedProperty rp attr.Id
        | _ -> Op(extractOperand pickler expr)

    let rec extractUpdateValue (pickler: Pickler) (expr: Expr) =
        match expr with
        | PipeRight e
        | PipeLeft e -> extractUpdateValue pickler e
        // Some v pickles as v, so eg Some(defaultArg r.A 0 + 1) can be written as the inner expression
        | OptionSome e when not expr.IsClosed -> extractUpdateValue pickler e
        | SpecificCall2 <@ (+) @> (None, _, _, [ left; right ]) when pickler.PickleType = PickleType.Number ->
            UpdateValue.EOp_Addition (extractSetOperand true pickler left) (extractSetOperand true pickler right)

        | SpecificCall2 <@ (-) @> (None, _, _, [ left; right ]) when pickler.PickleType = PickleType.Number ->
            UpdateValue.EOp_Subtraction (extractSetOperand true pickler left) (extractSetOperand true pickler right)

        | SpecificCall2 <@ Array.append @> (None, _, _, [ left; right ])
        | SpecificCall2 <@ (@) @> (None, _, _, [ left; right ])
        | SpecificCall2 <@ List.append @> (None, _, _, [ left; right ]) ->
            UpdateValue.EList_Append (extractSetOperand true pickler left) (extractSetOperand true pickler right)

        | ConsList(head, tail) -> UpdateValue.EList_Append (extractSetOperand true pickler head) (extractSetOperand true pickler tail)

        | _ -> Operand(extractSetOperand false pickler expr)

    let rec extractUpdateOp (parent: QuotedAttribute) (expr: Expr) : UpdateOperation =
        match expr with
        | PipeRight e
        | PipeLeft e -> extractUpdateOp parent e
        | SpecificCall2 <@ Set.add @> (None, _, _, [ elem; AttributeGet attr ]) when parent = attr ->
            UpdateOperation.EAdd attr.Id (extractOperand parent.Pickler elem)

        | SpecificCall2 <@ fun (s: Set<_>) e -> s.Add e @> (Some(AttributeGet attr), _, _, [ elem ]) when attr = parent ->
            UpdateOperation.EAdd attr.Id (extractOperand parent.Pickler elem)

        | SpecificCall2 <@ Set.remove @> (None, _, _, [ elem; AttributeGet attr ]) when attr = parent ->
            UpdateOperation.EDelete attr.Id (extractOperand parent.Pickler elem)

        | SpecificCall2 <@ fun (s: Set<_>) e -> s.Remove e @> (Some(AttributeGet attr), _, _, [ elem ]) when attr = parent ->
            UpdateOperation.EDelete attr.Id (extractOperand parent.Pickler elem)

        | SpecificCall2 <@ (+) @> (None, _, _, ([ AttributeGet attr; other ] | [ other; AttributeGet attr ])) when
            attr = parent && not attr.Pickler.IsScalar
            ->
            UpdateOperation.EAdd attr.Id (extractOperand parent.Pickler other)

        | SpecificCall2 <@ (-) @> (None, _, _, [ AttributeGet attr; other ]) when attr = parent && not attr.Pickler.IsScalar ->
            UpdateOperation.EDelete attr.Id (extractOperand parent.Pickler other)

        | SpecificCall2 <@ Map.add @> (None, _, _, [ keyE; value; AttributeGet attr ]) when attr = parent ->
            let nf = extractNestedField keyE
            let attr = attr.Id.Append(nf)
            let ep = getElemPickler parent.Pickler
            UpdateOperation.ESet attr (extractUpdateValue ep value)

        | SpecificCall2 <@ Map.remove @> (None, _, _, [ keyE; AttributeGet attr ]) when attr = parent ->
            let nf = extractNestedField keyE
            let attr = attr.Id.Append(nf)
            Remove attr

        | e -> UpdateOperation.ESet parent.Id (extractUpdateValue parent.Pickler e)

    let updateOps =
        exprs.Assignments
        |> Seq.map (fun (rp, e) -> extractUpdateOp rp e)
        |> Seq.append exprs.UpdateOps
        |> Seq.filter (function
            | Skip -> false
            | _ -> true)
        |> Seq.map (fun uop ->
            if uop.Attribute.IsHashKey && uop.Attribute.IsPrimaryKey then
                invalidArg "expr" "update expression cannot update hash key."
            if uop.Attribute.IsRangeKey && uop.Attribute.IsPrimaryKey then
                invalidArg "expr" "update expression cannot update range key."
            uop)
        |> Seq.sortBy (fun uop -> uop.Id, uop.Attribute.Name)
        |> Seq.toArray

    if updateOps.Length = 0 then
        invalidArg "expr" "No update clauses found in expression"

    { UpdateOps = updateOps; NParams = exprs.NParams }

/// applies a set of input values to parametric update operations
let applyParams (uops: UpdateOperations) (inputValues: obj[]) =
    let applyAttr (attr: AttributeId) = attr.Apply inputValues
    let applyOperand (op: Operand) =
        match op with
        | Param(i, pickler) ->
            match pickler.PickleCoerced inputValues[i] with
            | Some av -> Value(wrap av)
            | None -> Undefined

        | Attribute attr -> Attribute(applyAttr attr)
        | _ -> op

    let applySetOperand (op: SetOperand) =
        match op with
        | Op op -> Op(applyOperand op)
        // A parameter may only turn out to have no representation once applied
        | IfNotExists(attr, (Param(_, pickler) as op)) -> SetOperand.EIfNotExists pickler (applyAttr attr) (applyOperand op)
        | IfNotExists(attr, op) -> IfNotExists(applyAttr attr, applyOperand op)

    let applyUpdateValue (uv: UpdateValue) =
        match uv with
        | Operand op -> Operand(applySetOperand op)
        | Op_Addition(l, r) -> UpdateValue.EOp_Addition (applySetOperand l) (applySetOperand r)
        | Op_Subtraction(l, r) -> UpdateValue.EOp_Subtraction (applySetOperand l) (applySetOperand r)
        | List_Append(l, r) -> UpdateValue.EList_Append (applySetOperand l) (applySetOperand r)

    let applyUpdateOp uop =
        match uop with
        | Skip -> uop
        | Remove(attr) -> Remove(applyAttr attr)
        | Set(attr, uv) -> UpdateOperation.ESet (applyAttr attr) (applyUpdateValue uv)
        | Add(attr, op) -> UpdateOperation.EAdd (applyAttr attr) (applyOperand op)
        | Delete(attr, op) -> UpdateOperation.EDelete (applyAttr attr) (applyOperand op)

    let updateOps' =
        uops.UpdateOps
        |> Seq.map applyUpdateOp
        |> Seq.filter (function
            | Skip -> false
            | _ -> true)
        |> Seq.sortBy (fun uop -> uop.Id, uop.Attribute.Name)
        |> Seq.toArray

    { UpdateOps = updateOps'; NParams = 0 }

/// prints a set of update operations to string recognizable by the DynamoDB APIs
let writeUpdateExpression (writer: AttributeWriter) (uops: UpdateOperations) =

    let sb = System.Text.StringBuilder()
    let inline (!) (s: string) = sb.Append s |> ignore

    let inline writeAttr attr = !(writer.WriteAttribute attr)
    let inline writeVal v = !(writer.WriteValue(unwrap v))

    let writeOp op =
        match op with
        | Attribute attr -> writeAttr attr
        | Value v -> writeVal v
        | Undefined -> invalidOp "internal error: attempting to reference undefined value in update expression."
        | Param _ -> invalidOp "internal error: attempting to reference parametric value in update expression."

    let writeSetOp op =
        match op with
        | Op op -> writeOp op
        | IfNotExists(attr, op) ->
            ! "if_not_exists("
            writeAttr attr
            ! ", "
            writeOp op
            ! ")"

    let writeUV value =
        match value with
        | Operand op -> writeSetOp op
        | Op_Addition(l, r) ->
            writeSetOp l
            ! " + "
            writeSetOp r
        | Op_Subtraction(l, r) ->
            writeSetOp l
            ! " - "
            writeSetOp r
        | List_Append(l, r) ->
            ! "list_append("
            writeSetOp l
            ! ", "
            writeSetOp r
            ! ")"

    let isFirstGp =
        let mutable lastId = -1
        fun (uo: UpdateOperation) ->
            if lastId = -1 then
                lastId <- uo.Id
                true
            elif lastId <> uo.Id then
                lastId <- uo.Id
                ! " "
                true
            else
                false

    for uop in uops.UpdateOps do
        match uop with
        | Skip -> ()
        | Set(attr, uv) ->
            if isFirstGp uop then ! "SET " else ! ", "
            writeAttr attr
            ! " = "
            writeUV uv

        | Remove attr ->
            if isFirstGp uop then ! "REMOVE " else ! ", "
            writeAttr attr

        | Add(attr, op) ->
            if isFirstGp uop then ! "ADD " else ! ", "
            writeAttr attr
            ! " "
            writeOp op

        | Delete(attr, op) ->
            if isFirstGp uop then ! "DELETE " else ! ", "
            writeAttr attr
            ! " "
            writeOp op

    sb.ToString()


type UpdateOperations with

    member uops.Apply([<ParamArray>] parameters: obj[]) = applyParams uops parameters

    member uops.Write(writer: AttributeWriter) = writeUpdateExpression writer uops

    member uops.GetDebugData() =
        let aw = AttributeWriter()
        let expr = writeUpdateExpression aw uops
        let names = aw.Names |> Seq.map (fun kv -> kv.Key, kv.Value) |> Seq.toList
        let values = aw.Values |> Seq.map (fun kv -> kv.Key, kv.Value.Print()) |> Seq.toList
        expr, names, values

    static member ExtractUpdateExpr (recordInfo: RecordTableInfo) (expr: Expr) =
        let iexprs = extractRecordExprUpdaters recordInfo expr
        extractUpdateOps iexprs

    static member ExtractOpExpr (recordInfo: RecordTableInfo) (expr: Expr) =
        let iexprs = extractOpExprUpdaters recordInfo expr
        extractUpdateOps iexprs
