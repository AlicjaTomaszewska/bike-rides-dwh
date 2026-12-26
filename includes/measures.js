// Single definition of every measure exposed by the semantic layer.
// Expressions assume the business-named columns of semantic.przejazdy.

const measures = {
  liczba_przejazdow: "COUNT(*)",
  laczny_czas_h: "ROUND(SUM(czas_przejazdu_min) / 60, 1)",
  sredni_czas_min: "ROUND(AVG(czas_przejazdu_min), 2)",
  mediana_czasu_min: "ROUND(APPROX_QUANTILES(czas_przejazdu_min, 100)[OFFSET(50)], 2)",
  p90_czasu_min: "ROUND(APPROX_QUANTILES(czas_przejazdu_min, 100)[OFFSET(90)], 2)",
  sredni_dystans_km: "ROUND(AVG(dystans_km_w_linii_prostej), 3)",
  udzial_krotkich_proc: "ROUND(100 * COUNTIF(czas_przejazdu_min < 5) / COUNT(*), 2)",
  udzial_dlugich_proc: "ROUND(100 * COUNTIF(czas_przejazdu_min >= 60) / COUNT(*), 2)",
  udzial_okreznych_proc: "ROUND(100 * COUNTIF(czy_przejazd_okrezny) / COUNT(*), 2)",
  liczba_dni: "COUNT(DISTINCT data_rozpoczecia)",
};

function select(...names) {
  return names.map((n) => `${measures[n]} AS ${n}`).join(",\n  ");
}

module.exports = { ...measures, select };
