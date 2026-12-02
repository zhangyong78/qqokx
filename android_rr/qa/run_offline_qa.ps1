$ErrorActionPreference = 'Stop'
$qaDir = $PSScriptRoot
$appDir = Split-Path $qaDir -Parent
$repoDir = Split-Path $appDir -Parent
$jdkDir = Join-Path $repoDir '.tmp_android\jdk\jdk-17.0.21.1+2'
$androidJar = Join-Path $repoDir '.tmp_android\sdk\platforms\android-35\android.jar'
$classesDir = Join-Path $env:TEMP 'qqokx_android_rr_qa_classes'
$testClassesDir = Join-Path $env:TEMP 'qqokx_android_rr_qa_test_classes'
$jvmTestDir = Join-Path $qaDir 'jvm'
$java = Join-Path $jdkDir 'bin\java.exe'
$javac = Join-Path $jdkDir 'bin\javac.exe'

if (-not (Test-Path $javac)) { throw "Missing local JDK: $jdkDir" }
if (-not (Test-Path $androidJar)) { throw "Missing Android SDK jar: $androidJar" }
New-Item -ItemType Directory -Force -Path $classesDir,$testClassesDir | Out-Null

# Compile every production Java class against the actual Android 35 API.
& $javac -encoding UTF-8 -source 8 -target 8 -cp $androidJar -d $classesDir `
    (Join-Path $appDir 'app\src\main\java\com\qqokx\rr\MainActivity.java') `
    (Join-Path $appDir 'app\src\main\java\com\qqokx\rr\NativeOkxClient.java') `
    (Join-Path $appDir 'app\src\main\java\com\qqokx\rr\RrOrder.java') `
    (Join-Path $appDir 'app\src\main\java\com\qqokx\rr\SecureCredentialStore.java')
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

# Exercise the actual pure-Java production order helper with the small JSON test implementation.
$jsonSources = Get-ChildItem (Join-Path $jvmTestDir 'org\json') -Filter '*.java' | ForEach-Object FullName
& $javac -encoding UTF-8 -d $testClassesDir `
    (Join-Path $appDir 'app\src\main\java\com\qqokx\rr\RrOrder.java') `
    $jsonSources (Join-Path $jvmTestDir 'com\qqokx\rr\RrOrderHarness.java')
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
& $java -cp $testClassesDir com.qqokx.rr.RrOrderHarness
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

node --test (Join-Path $qaDir 'native_order_contract_test.js') (Join-Path $qaDir 'ui_regression_test.js')
exit $LASTEXITCODE
