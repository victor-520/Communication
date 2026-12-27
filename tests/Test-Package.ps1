param([string]$Output = 'artifacts/P7/packages', [string]$Tag)
$ErrorActionPreference = 'Stop'
$project = ([xml](Get-Content src/Communication.Sockets/Communication.Sockets.csproj -Raw)).Project
$version = $project.SelectSingleNode('PropertyGroup/Version').InnerText
$id = 'Communication.Sockets'
if ($version -cnotmatch '^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$' -or ($Tag -and $Tag -cne "v$version")) {
    throw "Version mismatch: $Tag / $version"
}
$hashes = foreach ($suffix in 'nupkg','snupkg') {
    $name = "$id.$version.$suffix"
    $path = (Resolve-Path "$Output/$name").Path
    $zip = [IO.Compression.ZipFile]::OpenRead($path)
    try {
        $reader = [IO.StreamReader]::new($zip.GetEntry("$id.nuspec").Open())
        try { $meta = ([xml]$reader.ReadToEnd()).package.metadata } finally { $reader.Dispose() }
        if ($meta.id -cne $id -or $meta.version -cne $version -or ($suffix -eq 'nupkg' -and ($meta.authors -cne 'victor' -or $meta.license.InnerText -cne 'LICENSE' -or $meta.readme -cne 'README.md')) -or
            $meta.repository.url -cne 'https://github.com/victor-520/Communication' -or
            $meta.SelectNodes('.//*[local-name()="dependency"]').Count) { throw "Invalid metadata: $name" }
        $expected = @("$id.nuspec","_rels/.rels","[Content_Types].xml")
        if ($suffix -eq 'nupkg') { $expected += 'README.md','LICENSE' }
        foreach ($tfm in 'net472','net8.0') {
            $lib = "lib/$tfm/$id"
            if ($suffix -eq 'nupkg') { $expected += "$lib.dll","$lib.xml" }
            else { $expected += "$lib.pdb" }
        }
        $entries = $zip.Entries | Where-Object FullName -NotMatch '^package/services/metadata/core-properties/(nuget|[a-f0-9]+)\.psmdcp$'
        $diff = Compare-Object $expected $entries.FullName -CaseSensitive
        if ($diff) { throw ($diff | Out-String) }
        foreach ($entry in $entries) {
            if (!$entry.Length) { throw $entry.FullName }
            if ($entry.Name.EndsWith('.dll')) {
                $stream = $entry.Open()
                try { $hash = (Get-FileHash -InputStream $stream).Hash } finally { $stream.Dispose() }
                $tfm = $entry.FullName.Split('/')[1]
                $dll = "artifacts/P7/build/bin/$id/release_$tfm/$id.dll"
                if ($hash -ne (Get-FileHash $dll).Hash -or
                    [Diagnostics.FileVersionInfo]::GetVersionInfo((Resolve-Path $dll).Path).FileVersion -ne "$version.0") {
                    throw "DLL mismatch: $tfm"
                }
            }
        }
    } finally { $zip.Dispose() }
    "$((Get-FileHash $path).Hash.ToLowerInvariant())  $name"
}
[IO.File]::WriteAllText((Join-Path (Resolve-Path $Output) SHA256SUMS), ($hashes -join "`n") + "`n")
$hashes

# Compile each README example against this package in an isolated local feed.
$examples = [regex]::Matches((Get-Content README.md -Raw), '(?s)```csharp\s+(.*?)```')
if ($examples.Count -ne 3) { throw 'Expected three C# examples' }
$feed = (Resolve-Path $Output).Path
$root = Join-Path $PWD "artifacts/P7/examples/$((Get-FileHash "$feed/$id.$version.nupkg").Hash)"
foreach ($i in 0..2) {
    $dir = New-Item -ItemType Directory -Force -Path "$root/$i"
    $examples[$i].Groups[1].Value | Set-Content "$dir/example.txt"
    @"
<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <OutputType>Exe</OutputType>
    <TargetFramework>net8.0</TargetFramework>
  </PropertyGroup>
  <ItemGroup>
    <Compile Include="example.txt" />
    <PackageReference Include="$id" Version="[$version]" />
  </ItemGroup>
</Project>
"@ | Set-Content "$dir/example.csproj"
    dotnet build "$dir/example.csproj" -c Release --source $feed -p:RestorePackagesPath="$root/cache" -p:NuGetAudit=false -m:1
    if ($LASTEXITCODE) { throw "README example $i failed" }
}
if ((Get-FileHash "$root/cache/communication.sockets/$version/communication.sockets.$version.nupkg").Hash -ne
    (Get-FileHash "$feed/$id.$version.nupkg").Hash) { throw 'Restored package mismatch' }
