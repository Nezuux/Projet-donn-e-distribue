$ErrorActionPreference = "Stop"
$cpu = Get-CimInstance Win32_Processor | Select-Object -First 1 -ExpandProperty Name
$ram = [math]::Round((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory / 1GB, 1)
$os = (Get-CimInstance Win32_OperatingSystem).Caption
$javaOutput = & java -version 2>&1
$java = ($javaOutput | Out-String).Trim().Split([Environment]::NewLine)[0]
$docker = (& docker --version).ToString()
$python = (& python --version).ToString()

@{
  cpu = $cpu
  ram_gb = $ram
  os = $os
  java = $java
  docker = $docker
  python = $python
  date = (Get-Date).ToString("s")
} | ConvertTo-Json -Depth 3 | Set-Content benchmarks/hardware.json
