$env:TMP = "C:\Users\womon\AppData\Local\Temp"
$env:TEMP = $env:TMP
$env:CC = "C:\Program Files\Microsoft Visual Studio\18\Community\VC\Tools\Llvm\x64\bin\clang-cl.exe"
$env:CXX = $env:CC
Set-Location "C:\Users\womon\Documents\deepseek-harness\default-workspace\toasty"
cargo test -p tests --test sqlite 2>&1 | Select-Object -Last 10
