// Deterministic surrogate keys: the same business key always yields the same INT64,
// so facts can be keyed without lookups and keys survive full refreshes.
function hashKey(entity, columns) {
  const parts = columns.map((c) => `IFNULL(CAST(${c} AS STRING), '~')`).join(", '|', ");
  return `FARM_FINGERPRINT(CONCAT('${entity}', '|', ${parts}))`;
}

const stationKey = (stationId) => hashKey("station", [stationId]);
const bikeKey = (bikeId) => hashKey("bike", [bikeId]);
const riderProfileKey = (userType, gender, ageGroup) =>
  hashKey("rider_profile", [userType, gender, ageGroup]);
const dateKey = (dateExpr) => `CAST(FORMAT_DATE('%Y%m%d', ${dateExpr}) AS INT64)`;

module.exports = { hashKey, stationKey, bikeKey, riderProfileKey, dateKey };
