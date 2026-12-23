#!/usr/bin/env -S dotnet fsi
#r "nuget: Fake.Core.Target"

// Boilerplate
System.Environment.GetCommandLineArgs()
|> Array.skip 2 // skip fsi.exe; build.fsx
|> Array.toList
|> Fake.Core.Context.FakeExecutionContext.Create false __SOURCE_FILE__
|> Fake.Core.Context.RuntimeContext.Fake
|> Fake.Core.Context.setExecutionContext

// --------------------------------------------------------------------------------------
// FAKE build script
// --------------------------------------------------------------------------------------
#r "nuget: Fake.Core.Target"
#r "nuget: Fake.Core.Process"
#r "nuget: Fake.DotNet.Cli"
#r "nuget: Fake.Core.ReleaseNotes"
#r "nuget: Fake.Tools.Git"
#r "nuget: Fake.Core.Environment"
#r "nuget: Fake.IO.FileSystem"
#r "nuget: MSBuild.StructuredLogger, Version=2.2.243"

open Fake.Core
open Fake.DotNet
open Fake.Tools
open Fake.IO
open Fake.IO.FileSystemOperators
open Fake.IO.Globbing.Operators
open Fake.Core.TargetOperators

// --------------------------------------------------------------------------------------
// Information about the project to be used at NuGet
// --------------------------------------------------------------------------------------

let project = "FSharp.AWS.DynamoDB"

let gitOwner = "fsprojects"
let gitName = "FSharp.AWS.DynamoDB"
let gitHome = "https://github.com/" + gitOwner
let sleetSource = "codesplice"

// --------------------------------------------------------------------------------------
// Build variables
// --------------------------------------------------------------------------------------

let buildDir = "./build/"
let nugetDir = "./out/"


System.Environment.CurrentDirectory <- __SOURCE_DIRECTORY__
let release = ReleaseNotes.parse (System.IO.File.ReadAllLines "RELEASE_NOTES.md")

// --------------------------------------------------------------------------------------
// Helpers
// --------------------------------------------------------------------------------------
let isNullOrWhiteSpace = System.String.IsNullOrWhiteSpace

let exec cmd args dir =
    let proc =
        CreateProcess.fromRawCommandLine cmd args
        |> CreateProcess.ensureExitCodeWithMessage (sprintf "Error while running '%s' with args: %s" cmd args)
    (if isNullOrWhiteSpace dir then
         proc
     else
         proc |> CreateProcess.withWorkingDirectory dir)
    |> Proc.run
    |> ignore

let DoNothing = ignore
// --------------------------------------------------------------------------------------
// Build Targets
// --------------------------------------------------------------------------------------

Target.create "Clean" (fun _ -> Shell.cleanDirs [ buildDir; nugetDir ])

Target.create "Restore" (fun _ -> DotNet.restore id ""
//exec "dotnet" "restore" "."
)

Target.create "Build" (fun _ ->
    DotNet.build
        (fun p ->
            { p with
                MSBuildParams = { p.MSBuildParams with Properties = [ ("Version", release.NugetVersion) ] } })
        ""
    exec "dotnet" "restore" ".")

Target.create "Test" (fun _ -> exec "dotnet" $"test --configuration Release -p:Version={release.NugetVersion} --project tests/FSharp.AWS.DynamoDB.Tests" ".")

// TODO: FSharp.Formatting docs
Target.create "Docs" DoNothing

// --------------------------------------------------------------------------------------
// Release Targets
// --------------------------------------------------------------------------------------
Target.create "BuildRelease" (fun _ ->
    DotNet.build
        (fun p ->
            { p with
                Configuration = DotNet.BuildConfiguration.Release
                OutputPath = Some buildDir
                MSBuildParams =
                    { p.MSBuildParams with
                        Properties = [ ("Version", release.NugetVersion); ("PackageReleaseNotes", String.concat "\n" release.Notes) ] } })
        "FSharp.AWS.DynamoDB.sln")


Target.create "Pack" (fun _ ->
    DotNet.pack
        (fun p ->
            { p with
                Configuration = DotNet.BuildConfiguration.Release
                OutputPath = Some nugetDir
                MSBuildParams =
                    { p.MSBuildParams with
                        Properties =
                            [ ("Version", release.NugetVersion)
                              ("PackageReleaseNotes", String.concat "\n" release.Notes) ] } })
        "FSharp.AWS.DynamoDB.sln")

// Tags the release; .github/workflows/publish.yml then publishes to nuget.org and GitHub
Target.create "Release" (fun _ ->
    let remote =
        Git.CommandHelper.getGitResult "" "remote -v"
        |> Seq.filter (fun (s: string) -> s.EndsWith("(push)"))
        |> Seq.tryFind (fun (s: string) -> s.Contains(gitOwner + "/" + gitName))
        |> function
            | None -> gitHome + "/" + gitName
            | Some(s: string) -> s.Split().[0]

    if not (Git.Information.isCleanWorkingCopy "") then
        Git.Staging.stageAll ""
        Git.Commit.exec "" (sprintf "Bump version to %s" release.NugetVersion)
    Git.Branches.pushBranch "" remote (Git.Information.getBranchName "")

    Git.Branches.tag "" release.NugetVersion
    Git.Branches.pushTag "" remote release.NugetVersion)

Target.create "PushInternal" (fun _ ->
    CreateProcess.fromRawCommand "dotnet" [ "sleet"; "push"; nugetDir; "--source"; sleetSource; "--force" ]
    |> CreateProcess.ensureExitCodeWithMessage "Error while running 'sleet push'"
    |> Proc.run
    |> ignore)

// --------------------------------------------------------------------------------------
// Build order
// --------------------------------------------------------------------------------------
Target.create "Default" DoNothing
Target.create "ReleaseInternal" DoNothing

"Clean" ==> "Restore" ==> "Build" ==> "Test" ==> "Default"

"Clean" ==> "Restore" ==> "BuildRelease" ==> "Docs"

"Default" ==> "Pack" ==> "PushInternal" ==> "ReleaseInternal"

"Default" ==> "Release"

Target.runOrDefaultWithArguments "Default"
