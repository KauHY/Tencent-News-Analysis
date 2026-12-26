@echo off
setlocal

set "JAVA_HOME=D:\Software Install\JDK"
set "MAVEN_CMD=D:\Software Install\IntelliJ IDEA 2025.3.3\plugins\maven\lib\maven3\bin\mvn.cmd"

if not exist "%JAVA_HOME%\bin\java.exe" (
    echo Java was not found at "%JAVA_HOME%\bin\java.exe". 1>&2
    exit /b 1
)
if not exist "%MAVEN_CMD%" (
    echo Maven was not found at "%MAVEN_CMD%". 1>&2
    exit /b 1
)

pushd "%~dp0.." || exit /b 1
call "%MAVEN_CMD%" -f "flink-job\pom.xml" package
set "BUILD_EXIT_CODE=%ERRORLEVEL%"
popd
exit /b %BUILD_EXIT_CODE%
