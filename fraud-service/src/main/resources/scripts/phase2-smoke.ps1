$ErrorActionPreference = "Stop"
$from = [guid]::NewGuid().ToString(); $to = [guid]::NewGuid().ToString()

# 1. seed two accounts (payment-service has no create-account endpoint yet)
docker exec payguard-postgres psql -U payguard -d payguard -c "INSERT INTO accounts (id, owner_id, currency, balance) VALUES ('$from','smoke-from','INR',10000000),('$to','smoke-to','INR',0);"

function Send-Transfers($count) {
  1..$count | ForEach-Object {
    $body = @{ fromAccountId = $from; toAccountId = $to; amount = 1000; currency = "INR" } | ConvertTo-Json
    Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/v1/transfers -ContentType "application/json" `
      -Headers @{ "Idempotency-Key" = [guid]::NewGuid().ToString() } -Body $body | Out-Null
  }
}

# 2. E1: six rapid transfers should raise a VELOCITY alert within about 10 s
Send-Transfers 6
for ($i = 0; $i -lt 30; $i++) {
  $r = Invoke-RestMethod "http://localhost:8081/api/v1/alerts?accountId=$from"
  if ($r.totalElements -ge 1) { break }
  Start-Sleep 1
}
$r.items | Format-Table ruleCode, severity, status
docker exec payguard-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:19092 --topic fraud.alerts.raised --from-beginning --timeout-ms 5000 | Select-String $from

# 3. E2 (broker outage): transfers must still succeed while Kafka is down, and arrive after it returns
$from = [guid]::NewGuid().ToString(); $to = [guid]::NewGuid().ToString()
docker exec payguard-postgres psql -U payguard -d payguard -c "INSERT INTO accounts (id, owner_id, currency, balance) VALUES ('$from','smoke2-from','INR',10000000),('$to','smoke2-to','INR',0);"
docker stop payguard-kafka
Send-Transfers 6            # must succeed: the payment path does not depend on Kafka
docker start payguard-kafka
for ($i = 0; $i -lt 90; $i++) {
  $r = Invoke-RestMethod "http://localhost:8081/api/v1/alerts?accountId=$from"
  if ($r.totalElements -ge 1) { break }
  Start-Sleep 1
}
"E2 alerts after broker recovery: $($r.totalElements)"