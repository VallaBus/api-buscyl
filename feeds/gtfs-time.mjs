// GTFS counts a service day from noon minus 12 h, not from midnight: they differ
// on the two days a year when clocks change. Keep in step with exportar.py.
const clock = new Intl.DateTimeFormat('en-GB', { timeZone: 'Europe/Madrid', hour: '2-digit', hourCycle: 'h23' });
const localDate = new Intl.DateTimeFormat('en-CA', { timeZone: 'Europe/Madrid', year: 'numeric', month: '2-digit', day: '2-digit' });
const starts = new Map();

// Instant, in ms, where GTFS seconds are zero for that ISO date.
export function serviceStart(date) {
  if (!starts.has(date)) {
    // 11:00 UTC is always after any clock change of that date, like local noon.
    const offsetHours = Number(clock.format(new Date(`${date}T11:00:00Z`))) - 11;
    if (starts.size >= 100) starts.clear();
    starts.set(date, Date.parse(`${date}T00:00:00Z`) - offsetHours * 3600000);
  }
  return starts.get(date);
}
// In October, a trip leaving in the first hour of the day is before the start of
// its service day, so GTFS needs it on the previous one. A departure on an earlier
// day is an error, as in service_for of exportar.py.
export function gtfsService(date, departure) {
  if (!Number.isFinite(departure) || localDate.format(departure) < date) throw new Error('GTFS departure before its service day');
  const compact = date.replaceAll('-', '');
  if (departure >= serviceStart(date)) return { id: compact, date: compact, start: serviceStart(date) };
  const previous = new Date(Date.parse(`${date}T00:00:00Z`) - 86400000).toISOString().slice(0, 10);
  return { id: `${compact}-previous`, date: previous.replaceAll('-', ''), start: serviceStart(previous) };
}
