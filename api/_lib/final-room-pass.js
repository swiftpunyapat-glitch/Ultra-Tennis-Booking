export const FINAL_ROOM_PASS = Object.freeze({
  packageType: 'ultra_final_5',
  packageName: 'แพ็ก 5 ชั่วโมง',
  price: 1499,
  totalMinutes: 300,
  ownerRole: 'customer',
  validityDays: null, // One calendar month, not a fixed number of days.
});

const BANGKOK_OFFSET_MS = 7 * 60 * 60 * 1000;
const SALE_END_MS = Date.parse('2027-01-01T00:00:00+07:00');
const LAST_PLAY_MS = Date.parse('2027-01-31T23:59:59.999+07:00');

export function finalRoomPassIsOnSale(nowMs = Date.now()) {
  return nowMs < SALE_END_MS;
}

export function finalRoomPassExpiry(purchasedAtMs) {
  const bangkokDate = new Date(purchasedAtMs + BANGKOK_OFFSET_MS);
  const year = bangkokDate.getUTCFullYear();
  const nextMonth = bangkokDate.getUTCMonth() + 1;
  const lastDayOfNextMonth = new Date(Date.UTC(year, nextMonth + 1, 0)).getUTCDate();
  const day = Math.min(bangkokDate.getUTCDate(), lastDayOfNextMonth);
  const endOfDay = Date.UTC(year, nextMonth, day + 1) - BANGKOK_OFFSET_MS - 1;
  return Math.min(endOfDay, LAST_PLAY_MS);
}

export function finalRoomPassCoversBooking(pkg, date, time, durationMinutes) {
  const start = Date.parse(`${date}T${time}:00+07:00`);
  const validFrom = pkg.validFrom?.toMillis?.() ?? 0;
  const expires = pkg.validUntil?.toMillis?.() ?? 0;
  const lastMinuteEnd = start + durationMinutes * 60_000 - 1;
  return start >= validFrom && lastMinuteEnd <= Math.min(expires, LAST_PLAY_MS);
}
