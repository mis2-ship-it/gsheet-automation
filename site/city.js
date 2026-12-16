/* City, for the city tables. The map is data/store_city.csv (Store Name, City), written from the Region_Help_Sheet of
   POS_Master_Dashboard by sync_city.py. FB_CITY.cityOf(store name) gives the city, or "Unmapped" for a store not in the file.
   Loaded once; the page is drawn again when the file arrives. */
(function () {
  if (window.FB_CITY) return;
  const CITY = { map: null, loading: false, error: null };
  const norm = s => String(s == null ? "" : s).trim().toLowerCase().replace(/\s+/g, " ");
  function load() {
    if (CITY.map || CITY.loading) return;
    CITY.loading = true;
    fetch("data/store_city.csv", { credentials: "same-origin", cache: "no-store" })
      .then(res => {
        if (!res.ok) throw new Error(`the store city file is not in this login's data (${res.status})`);
        return res.text();
      })
      .then(text => {
        const m = new Map();
        for (const line of text.split(/\r?\n/).slice(1)) {
          const i = line.indexOf(",");
          if (i < 0) continue;
          const name = line.slice(0, i).trim(), city = line.slice(i + 1).trim();
          if (name && city && !m.has(norm(name))) m.set(norm(name), city);
        }
        CITY.map = m;
      })
      .catch(err => { CITY.error = String((err && err.message) || err); })
      .then(() => {
        CITY.loading = false;
        if (typeof render === "function") render();
      });
  }
  load();
  window.FB_CITY = {
    cityOf: name => (CITY.map ? CITY.map.get(norm(name)) || "Unmapped" : "Unmapped"),
    cities: () => (CITY.map ? [...new Set(CITY.map.values())].sort() : []),
    state: () => CITY,
    reload: load
  };
})();
