param(
    [string]$Jdk = $env:JAVA_HOME,
    [switch]$SemAcl
)
$ErrorActionPreference = 'Stop'
Push-Location $PSScriptRoot
try {
    if ($Jdk) {
        $env:JAVA_HOME = $Jdk
        $env:PATH = "$(Join-Path $Jdk 'bin');$env:PATH"
    }
    $maven = (Get-Command mvn -ErrorAction Stop).Source
    & $maven --no-transfer-progress test-compile dependency:build-classpath `
        '-Dmdep.outputFile=target/test-classpath.txt'
    if ($LASTEXITCODE -ne 0) { throw 'Maven não compilou o projeto ou não resolveu as dependências.' }

    New-Item -ItemType Directory -Path target\test-data -Force | Out-Null
    $classpath = "target\test-classes;target\classes;" +
        (Get-Content target\test-classpath.txt -Raw).Trim()
    $options = @("-Djava.io.tmpdir=$((Resolve-Path target\test-data).Path)")
    if ($SemAcl) { $options += '-Dtpf.tests.semAcl=true' }
    & java @options -cp $classpath tpf.ArquivoTests
    if ($LASTEXITCODE -ne 0) { throw 'Os testes falharam.' }
} finally { Pop-Location }
