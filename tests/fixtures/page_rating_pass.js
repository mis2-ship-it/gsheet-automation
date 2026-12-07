function ratingPass(r, platform) {
  if (r[5] !== platform) return false;
  if (S.type !== "all" && r[3] !== +S.type) return false;
  if (S.brand !== "all" && r[2] !== +S.brand) return false;
  if (S.region !== "all" && r[4] !== +S.region) return false;
  if (S.store !== "all" && r[1] !== +S.store) return false;
  return true;
}
