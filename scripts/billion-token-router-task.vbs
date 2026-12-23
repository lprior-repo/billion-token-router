Option Explicit
Dim shell, binary
Set shell = CreateObject("WScript.Shell")
binary = shell.ExpandEnvironmentStrings("%USERPROFILE%\.local\bin\billion-token-router.exe")
WScript.Quit shell.Run("""" & binary & """ --serve --no-local", 0, True)
