$out = Split-Path -Parent $MyInvocation.MyCommand.Path
$views = @(
  "vw_kpi_totais",
  "vw_aplicacoes_mes",
  "vw_aplicacoes_vacina",
  "vw_aplicacoes_local",
  "vw_cobertura_departamento",
  "vw_aplicacoes_regiao",
  "vw_aplicacoes_cidade"
)

foreach ($v in $views) {
  docker exec vacinas-postgres-dw psql -U powerbi_vacinas -d vacinas_dw -c "\copy (SELECT * FROM $v) TO '/tmp/$v.csv' WITH CSV HEADER"
  docker cp "vacinas-postgres-dw:/tmp/$v.csv" (Join-Path $out "$v.csv")
  Write-Host "ok $v"
}
