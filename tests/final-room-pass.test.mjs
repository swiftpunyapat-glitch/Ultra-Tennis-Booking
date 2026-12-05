import { beforeAll, beforeEach, afterEach, expect, test, vi } from 'vitest';
import { Timestamp } from 'firebase-admin/firestore';
import { FINAL_ROOM_PASS, finalRoomPassExpiry, finalRoomPassIsOnSale } from '../api/_lib/final-room-pass.js';

vi.mock('firebase-admin/auth', async (importOriginal) => ({
  ...await importOriginal(),
  getAuth: () => ({ verifyIdToken: async token => {
    if (token !== 'test-token') throw new Error('Invalid token');
    return { uid: 'test-buyer' };
  } }),
}));
vi.mock('../api/_lib/admin-auth.js', async (importOriginal) => ({
  ...await importOriginal(),
  verifySession: () => ({ name: 'Test Owner', role: 'owner', branches: ['ladprao1'] }),
}));
vi.mock('../api/_lib/notify.js', () => ({
  sendAndLog: vi.fn(async () => ({ ok: true })),
  loadActiveAdmins: vi.fn(async () => []),
  loadNotificationFlags: vi.fn(async () => ({})),
}));

const TIME = '2026-12-05T10:00:00+07:00';
const TEST_ORDER = {
  action: 'create_pass_purchase', packageType: FINAL_ROOM_PASS.packageType,
  customerName: 'Test Buyer', customerPhone: '0800000000', idToken: 'test-token',
};
let db, booking, admin, entitlementTypeForPackage, validatePassAndBuildUpdate;

beforeAll(async () => {
  if (!process.env.FIRESTORE_EMULATOR_HOST?.startsWith('127.0.0.1:')) throw new Error('Use a local Firestore emulator');
  db = (await import('../api/_lib/firebase-admin.js')).getAdminDb();
  ({ default: booking, entitlementTypeForPackage, validatePassAndBuildUpdate } = await import('../api/booking.js'));
  ({ default: admin } = await import('../api/admin-user-action.js'));
});

beforeEach(async () => {
  vi.setSystemTime(new Date(TIME));
  await db.collection('system_settings').doc('features').set({ useServerPassBooking: true });
});
afterEach(() => vi.useRealTimers());

async function call(handler, body) {
  const res = {
    status(code) { this.code = code; return this; },
    json(payload) { this.payload = payload; return this; },
    setHeader() {},
  };
  await handler({ method: 'POST', body, headers: {}, socket: {} }, res);
  return res;
}

test('lists only the 1,499 baht pack and rejects new legacy orders', async () => {
  const catalog = await call(booking, { action: 'pass_catalog' });
  expect(catalog.payload).toEqual({ ok: true, enabled: true, passes: [
    { packageType: FINAL_ROOM_PASS.packageType, packageName: FINAL_ROOM_PASS.packageName, price: 1499 },
  ] });
  expect((await call(booking, { ...TEST_ORDER, packageType: 'ultra_pass_10' })).code).toBe(409);
  expect((await call(booking, { ...TEST_ORDER, idToken: null })).code).toBe(403);

  const order = await call(booking, { ...TEST_ORDER, lineUserId: 'unverified-id', price: 1 });
  expect(order.code).toBe(200);
  const stored = (await db.collection('pass_purchases').doc(order.payload.purchase.id).get()).data();
  expect(stored).toMatchObject({ lineUserId: 'test-buyer', price: 1499, status: 'pending_payment' });
});

test('closes the shop at Bangkok midnight and honors the existing kill switch', async () => {
  expect(finalRoomPassIsOnSale(Date.parse('2026-12-31T23:59:59.999+07:00'))).toBe(true);
  vi.setSystemTime(new Date('2027-01-01T00:00:00+07:00'));
  expect((await call(booking, { action: 'pass_catalog' })).payload).toMatchObject({ enabled: false, passes: [] });
  expect((await call(booking, TEST_ORDER)).code).toBe(409);
  vi.setSystemTime(new Date(TIME));
  await db.collection('system_settings').doc('features').set({ useServerPassBooking: false });
  expect((await call(booking, { action: 'pass_catalog' })).payload).toMatchObject({ enabled: false, passes: [] });
  expect((await call(booking, TEST_ORDER)).code).toBe(403);
});

test('issues 300 minutes from the first submitted payment and still approves old pending purchases', async () => {
  vi.setSystemTime(new Date('2026-12-13T12:00:00+07:00'));
  for (const [packageType, price, totalMinutes] of [[FINAL_ROOM_PASS.packageType, 1499, 300], ['ultra_pass_10', 3100, 600]]) {
    const purchase = await db.collection('pass_purchases').add({
      packageType, price, lineUserId: 'test-buyer', paymentStatus: 'pending_review',
      firstPaymentSubmittedAt: Timestamp.fromDate(new Date(TIME)),
      slipUploadedAt: Timestamp.fromDate(new Date('2026-12-12T12:00:00+07:00')),
    });
    const result = await call(admin, { action: 'approve_pass_purchase', purchaseId: purchase.id });
    expect(result.code).toBe(200);
    const issued = (await db.collection('customer_packages').doc(result.payload.packageId).get()).data();
    expect(issued).toMatchObject({ packageType, price, remainingMinutes: totalMinutes });
    if (packageType === FINAL_ROOM_PASS.packageType) {
      expect(issued.validUntil.toMillis()).toBe(Date.parse('2027-01-05T23:59:59.999+07:00'));
    }
    expect((await call(admin, { action: 'approve_pass_purchase', purchaseId: purchase.id })).code).toBe(409);
  }
});

test('accepts the final January slot, rejects dates after expiration, and leaves legacy redemption intact', () => {
  const validUntil = Timestamp.fromMillis(finalRoomPassExpiry(Date.parse('2026-12-31T20:00:00+07:00')));
  expect(validUntil.toMillis()).toBe(Date.parse('2027-01-31T23:59:59.999+07:00'));
  const pkg = { packageType: FINAL_ROOM_PASS.packageType, lineUserId: 'test-buyer', status: 'active', remainingMinutes: 300, validUntil };
  const ctx = {
    entitlementType: entitlementTypeForPackage(pkg.packageType),
    uid: pkg.lineUserId, pkg, dateISO: '2027-01-31', startTime: '23:00', durationMinutes: 60, nowMs: Date.parse(TIME),
  };
  expect(validatePassAndBuildUpdate(ctx)).toEqual({ remainingMinutes: 240 });
  expect(() => validatePassAndBuildUpdate({ ...ctx, dateISO: '2027-02-01' })).toThrow('FINAL_PASS_OUTSIDE_VALIDITY');
  expect(validatePassAndBuildUpdate({ ...ctx, dateISO: '2027-02-01', pkg: { ...pkg, packageType: 'ultra_pass_10' } })).toEqual({ remainingMinutes: 240 });
});
