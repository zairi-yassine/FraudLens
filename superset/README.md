# Superset dashboard — FraudLens Batch Analytics

Exported dashboard (6 charts, 6 datasets) committed so it survives
`docker compose down -v` and a fresh clone. The database password is
**not** stored here: `export/databases/PostgreSQL.yaml` contains the
`${POSTGRES_PASSWORD}` placeholder, substituted at import time.

## Restore after a fresh `docker compose up`

From the repo root, in PowerShell:

```powershell
# 1. Inject the real password into a temporary copy and zip it
$pw = (Select-String -Path .env -Pattern '^POSTGRES_PASSWORD=(.*)$').Matches[0].Groups[1].Value
Copy-Item superset/export superset/export_tmp -Recurse
(Get-Content superset/export_tmp/databases/PostgreSQL.yaml) -replace '\$\{POSTGRES_PASSWORD\}', $pw |
  Set-Content superset/export_tmp/databases/PostgreSQL.yaml
Compress-Archive -Path superset/export_tmp/* -DestinationPath superset/dashboard.zip -Force

# 2. Import into the running Superset container
docker compose cp superset/dashboard.zip superset:/tmp/dashboard.zip
docker compose exec superset superset import-dashboards -p /tmp/dashboard.zip -u admin

# 3. Clean up the copy that contains the password
Remove-Item superset/export_tmp -Recurse -Force
Remove-Item superset/dashboard.zip -Force
```

Then open http://localhost:8088 — the **FraudLens - Batch Analytics**
dashboard is back, with Top Pays Fraudes, Répartition par Canal,
Évolution Temporelle, Impact des Refus, Fraudes Haut Risque and
Top 10 Clients Fraudes.

## Re-export after editing the dashboard

Superset UI → Dashboards → ⋯ → Export, unzip, and replace the YAML
files under `export/`, re-applying the `${POSTGRES_PASSWORD}`
placeholder in `export/databases/PostgreSQL.yaml` before committing.
