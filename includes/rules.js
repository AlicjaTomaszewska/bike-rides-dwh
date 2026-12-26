// Business rules shared by silver, gold and semantic.

const MIN_RIDER_AGE = 16;
const MAX_RIDER_AGE = 90;
const MAX_TRIP_SECONDS = 24 * 3600;
const DURATION_MISMATCH_TOLERANCE_SECONDS = 120;
const NO_DATA = "Brak danych";

function ageGroup(ageExpr) {
  return `CASE
    WHEN ${ageExpr} IS NULL THEN '${NO_DATA}'
    WHEN ${ageExpr} < 25 THEN '16-24'
    WHEN ${ageExpr} < 35 THEN '25-34'
    WHEN ${ageExpr} < 45 THEN '35-44'
    WHEN ${ageExpr} < 55 THEN '45-54'
    WHEN ${ageExpr} < 65 THEN '55-64'
    ELSE '65+'
  END`;
}

function ageGroupOrder(groupExpr) {
  return `CASE ${groupExpr}
    WHEN '16-24' THEN 1 WHEN '25-34' THEN 2 WHEN '35-44' THEN 3
    WHEN '45-54' THEN 4 WHEN '55-64' THEN 5 WHEN '65+' THEN 6 ELSE 99
  END`;
}

function userTypeLabel(expr) {
  return `CASE ${expr}
    WHEN 'Subscriber' THEN 'Abonent'
    WHEN 'Customer' THEN 'Klient okazjonalny'
    WHEN 'Dependent' THEN 'Użytkownik zależny'
    ELSE ${expr}
  END`;
}

function genderLabel(expr) {
  return `CASE ${expr} WHEN 'Male' THEN 'Mężczyzna' WHEN 'Female' THEN 'Kobieta' ELSE '${NO_DATA}' END`;
}

const REJECT_REASONS = {
  MISSING_TRIP_ID: "Brak identyfikatora przejazdu",
  DUPLICATE_TRIP_ID: "Zduplikowany identyfikator przejazdu",
  MISSING_TIMESTAMP: "Brak lub błędna data rozpoczęcia/zakończenia",
  MISSING_STATION: "Brak stacji początkowej lub końcowej",
  MISSING_BIKE: "Brak identyfikatora roweru",
  MISSING_USER_TYPE: "Brak typu użytkownika",
  END_BEFORE_START: "Zakończenie wcześniejsze niż rozpoczęcie",
  DURATION_OVER_24H: "Czas przejazdu powyżej 24 h",
};

const WARNINGS = {
  is_birth_year_invalid: "Nieprawdopodobny rok urodzenia (wyzerowany)",
  is_duration_mismatch: "Czas trwania niezgodny ze źródłem",
  is_missing_coordinates: "Brak współrzędnych stacji",
};

function labelCase(expr, mapping) {
  const whens = Object.entries(mapping)
    .map(([code, label]) => `WHEN '${code}' THEN '${label}'`)
    .join(" ");
  return `CASE ${expr} ${whens} ELSE ${expr} END`;
}

function durationBucket(minutesExpr) {
  return `CASE
    WHEN ${minutesExpr} < 5 THEN '< 5 min'
    WHEN ${minutesExpr} < 10 THEN '5-10 min'
    WHEN ${minutesExpr} < 20 THEN '10-20 min'
    WHEN ${minutesExpr} < 30 THEN '20-30 min'
    WHEN ${minutesExpr} < 60 THEN '30-60 min'
    WHEN ${minutesExpr} < 120 THEN '1-2 h'
    ELSE '> 2 h'
  END`;
}

function durationBucketOrder(minutesExpr) {
  return `CASE
    WHEN ${minutesExpr} < 5 THEN 1 WHEN ${minutesExpr} < 10 THEN 2 WHEN ${minutesExpr} < 20 THEN 3
    WHEN ${minutesExpr} < 30 THEN 4 WHEN ${minutesExpr} < 60 THEN 5 WHEN ${minutesExpr} < 120 THEN 6
    ELSE 7
  END`;
}

module.exports = {
  MIN_RIDER_AGE,
  MAX_RIDER_AGE,
  MAX_TRIP_SECONDS,
  DURATION_MISMATCH_TOLERANCE_SECONDS,
  NO_DATA,
  ageGroup,
  ageGroupOrder,
  userTypeLabel,
  genderLabel,
  REJECT_REASONS,
  WARNINGS,
  labelCase,
  durationBucket,
  durationBucketOrder,
};
