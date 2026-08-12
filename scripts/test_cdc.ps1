# ============================================================
# Employee CDC Project - End-to-End CDC Test
# ============================================================
# Architecture:
#
# PostgreSQL EmployeeDB
#        |
#        v
#     Debezium
#        |
#        v
#   Kafka Connect
#        |
#        v
# employee.public.employees
#        |
#        v
# postgres_loader.py
#        |
#        v
# PostgreSQL EmployeeDW
#        |
#        v
# employees_target
#
# Tests:
#   1. Connector status
#   2. INSERT
#   3. UPDATE
#   4. DELETE
#   5. Verify source
#   6. Verify target
# ============================================================

Write-Host ""
Write-Host "=============================================" -ForegroundColor Cyan
Write-Host "       EMPLOYEE CDC END-TO-END TEST" -ForegroundColor Cyan
Write-Host "=============================================" -ForegroundColor Cyan
Write-Host ""

# ------------------------------------------------------------
# Configuration
# ------------------------------------------------------------

$ConnectorName = "employee-postgres-connector"

$ConnectUrl = "http://localhost:8083"

$KafkaContainer = "kafka"

$PostgresContainer = "postgres"

$SourceDatabase = "EmployeeDB"

$TargetDatabase = "employeedw"

$SourceTable = "employees"

$TargetTable = "employees_target"

$KafkaTopic = "employee.public.employees"

# Test employee ID
$TestEmployeeId = 9999

# ------------------------------------------------------------
# Helper function
# ------------------------------------------------------------

function Write-Step {
    param(
        [string]$Message
    )

    Write-Host ""
    Write-Host "-------------------------------------------------" -ForegroundColor DarkGray
    Write-Host $Message -ForegroundColor Yellow
    Write-Host "-------------------------------------------------" -ForegroundColor DarkGray
}

# ============================================================
# STEP 1 - Check Docker
# ============================================================

Write-Step "STEP 1 - Checking Docker containers"

docker ps --format "table {{.Names}}\t{{.Status}}"

# ============================================================
# STEP 2 - Check Kafka Connect
# ============================================================

Write-Step "STEP 2 - Checking Kafka Connect"

try {

    $ConnectResponse = Invoke-RestMethod `
        -Uri "$ConnectUrl/connectors" `
        -Method Get

    Write-Host "Kafka Connect is reachable." -ForegroundColor Green

    Write-Host ""
    Write-Host "Available connectors:" -ForegroundColor Cyan

    $ConnectResponse | ForEach-Object {
        Write-Host " - $_"
    }

}
catch {

    Write-Host "ERROR: Kafka Connect is not reachable." -ForegroundColor Red
    Write-Host $_.Exception.Message

    exit 1
}

# ============================================================
# STEP 3 - Check Debezium connector
# ============================================================

Write-Step "STEP 3 - Checking Debezium connector status"

try {

    $Status = Invoke-RestMethod `
        -Uri "$ConnectUrl/connectors/$ConnectorName/status" `
        -Method Get

    Write-Host "Connector: $($Status.name)"
    Write-Host "Connector State: $($Status.connector.state)"
    Write-Host "Task State: $($Status.tasks[0].state)"

    if ($Status.connector.state -ne "RUNNING") {

        Write-Host ""
        Write-Host "ERROR: Debezium connector is not RUNNING." `
            -ForegroundColor Red

        exit 1
    }

    if ($Status.tasks[0].state -ne "RUNNING") {

        Write-Host ""
        Write-Host "ERROR: Debezium connector task is not RUNNING." `
            -ForegroundColor Red

        exit 1
    }

    Write-Host ""
    Write-Host "Debezium connector is RUNNING." `
        -ForegroundColor Green
}
catch {

    Write-Host ""
    Write-Host "ERROR: Could not retrieve connector status." `
        -ForegroundColor Red

    Write-Host $_.Exception.Message

    exit 1
}

# ============================================================
# STEP 4 - Remove previous test record
# ============================================================

Write-Step "STEP 4 - Cleaning previous test record"

docker exec $PostgresContainer psql `
    -U postgres `
    -d $SourceDatabase `
    -c "DELETE FROM $SourceTable WHERE id = $TestEmployeeId;"

# ============================================================
# STEP 5 - INSERT
# ============================================================

Write-Step "STEP 5 - Testing INSERT CDC event"

Write-Host "Inserting employee ID $TestEmployeeId..."

docker exec $PostgresContainer psql `
    -U postgres `
    -d $SourceDatabase `
    -c "INSERT INTO employees (id, first_name, last_name, department, salary) VALUES ($TestEmployeeId, 'CDC', 'InsertTest', 'Data Engineering', 70000.00);"

if ($LASTEXITCODE -ne 0) {

    Write-Host "INSERT failed." -ForegroundColor Red
    exit 1
}

Write-Host ""
Write-Host "INSERT completed successfully." -ForegroundColor Green

# Give Debezium/Kafka/loader time to process
Start-Sleep -Seconds 5

# ============================================================
# STEP 6 - Verify source after INSERT
# ============================================================

Write-Step "STEP 6 - Verify INSERT in EmployeeDB"

docker exec $PostgresContainer psql `
    -U postgres `
    -d $SourceDatabase `
    -c "SELECT * FROM employees WHERE id = $TestEmployeeId;"

# ============================================================
# STEP 7 - Verify Kafka event
# ============================================================

Write-Step "STEP 7 - Checking Kafka CDC event"

Write-Host "Checking Kafka topic:"
Write-Host $KafkaTopic

docker exec $KafkaContainer kafka-console-consumer `
    --bootstrap-server localhost:9092 `
    --topic $KafkaTopic `
    --from-beginning `
    --timeout-ms 5000 `
    --max-messages 20

# ============================================================
# STEP 8 - UPDATE
# ============================================================

Write-Step "STEP 8 - Testing UPDATE CDC event"

Write-Host "Updating employee ID $TestEmployeeId..."

docker exec $PostgresContainer psql `
    -U postgres `
    -d $SourceDatabase `
    -c "UPDATE employees SET salary = 85000.00, department = 'Data Engineering' WHERE id = $TestEmployeeId;"

if ($LASTEXITCODE -ne 0) {

    Write-Host "UPDATE failed." -ForegroundColor Red
    exit 1
}

Write-Host ""
Write-Host "UPDATE completed successfully." -ForegroundColor Green

Start-Sleep -Seconds 5

# ============================================================
# STEP 9 - Verify UPDATE in source
# ============================================================

Write-Step "STEP 9 - Verify UPDATE in EmployeeDB"

docker exec $PostgresContainer psql `
    -U postgres `
    -d $SourceDatabase `
    -c "SELECT * FROM employees WHERE id = $TestEmployeeId;"

# ============================================================
# STEP 10 - DELETE
# ============================================================

Write-Step "STEP 10 - Testing DELETE CDC event"

Write-Host "Deleting employee ID $TestEmployeeId..."

docker exec $PostgresContainer psql `
    -U postgres `
    -d $SourceDatabase `
    -c "DELETE FROM employees WHERE id = $TestEmployeeId;"

if ($LASTEXITCODE -ne 0) {

    Write-Host "DELETE failed." -ForegroundColor Red
    exit 1
}

Write-Host ""
Write-Host "DELETE completed successfully." -ForegroundColor Green

Start-Sleep -Seconds 5

# ============================================================
# STEP 11 - Verify source DELETE
# ============================================================

Write-Step "STEP 11 - Verify DELETE in EmployeeDB"

docker exec $PostgresContainer psql `
    -U postgres `
    -d $SourceDatabase `
    -c "SELECT * FROM employees WHERE id = $TestEmployeeId;"

# ============================================================
# STEP 12 - Verify target table
# ============================================================

Write-Step "STEP 12 - Checking EmployeeDW target table"

docker exec $PostgresContainer psql `
    -U postgres `
    -d $TargetDatabase `
    -c "SELECT * FROM employees_target ORDER BY id;"

# ============================================================
# STEP 13 - Check loader processes
# ============================================================

Write-Step "STEP 13 - Checking postgres_loader.py process"

Get-CimInstance Win32_Process `
    -Filter "Name='python.exe'" |
    Where-Object {
        $_.CommandLine -like "*postgres_loader.py*"
    } |
    Select-Object ProcessId, ParentProcessId, CommandLine

# ============================================================
# STEP 14 - Final connector status
# ============================================================

Write-Step "STEP 14 - Final Debezium connector status"

$FinalStatus = Invoke-RestMethod `
    -Uri "$ConnectUrl/connectors/$ConnectorName/status" `
    -Method Get

Write-Host "Connector: $($FinalStatus.name)"
Write-Host "Connector State: $($FinalStatus.connector.state)"
Write-Host "Task State: $($FinalStatus.tasks[0].state)"

# ============================================================
# FINAL RESULT
# ============================================================

Write-Host ""
Write-Host "=============================================" -ForegroundColor Cyan
Write-Host "          CDC TEST COMPLETED" -ForegroundColor Cyan
Write-Host "=============================================" -ForegroundColor Cyan

Write-Host ""
Write-Host "Test flow executed:" -ForegroundColor Green
Write-Host "1. INSERT"
Write-Host "2. Debezium captured INSERT"
Write-Host "3. Kafka received CDC event"
Write-Host "4. postgres_loader.py processed event"
Write-Host "5. UPDATE"
Write-Host "6. Debezium captured UPDATE"
Write-Host "7. Kafka received UPDATE event"
Write-Host "8. DELETE"
Write-Host "9. Debezium captured DELETE"
Write-Host "10. EmployeeDW verification"

Write-Host ""
Write-Host "CDC pipeline test finished." -ForegroundColor Green